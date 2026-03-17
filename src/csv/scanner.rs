use arrayvec::ArrayVec;
use memchr::{memchr, memchr_iter};

use super::error::CsvError;
use super::parser::parse_u16_ascii;
use super::row::RowRef;

/// Streaming row scanner that also computes worker routing keys.
///
/// Why scanner and parser are separate: routing only needs the client field, so we
/// can defer full parsing until a row reaches its destination worker.
pub struct RoutedRowScanner<'a> {
    bytes: &'a [u8],
    cursor: usize,
}

impl<'a> RoutedRowScanner<'a> {
    /// Build a scanner over an immutable input byte buffer.
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, cursor: 0 }
    }

    #[inline]
    /// Return the next non-header row and its worker index.
    ///
    /// Assumption: `worker_mask` is `workers - 1` where `workers` is a power of two.
    /// This lets us route with a fast bitmask (`client & worker_mask`).
    pub fn next_routed_row(
        &mut self,
        worker_mask: u16,
    ) -> Result<Option<(usize, RowRef)>, CsvError> {
        loop {
            let Some((mut row_ref, commas)) = self.next_row_ref() else {
                return Ok(None);
            };

            let row = row_ref.as_slice(self.bytes)?;
            // Headers and blank lines are skipped here so workers only see data rows.
            if row.is_empty() || row.starts_with(b"ty") || row.starts_with(b"\"ty") {
                continue;
            }

            let (client, worker_idx) = route_row_for_worker(row, worker_mask, &commas)?;
            row_ref.client = client;
            return Ok(Some((worker_idx as usize, row_ref)));
        }
    }

    #[inline]
    fn next_row_ref(&mut self) -> Option<(RowRef, ArrayVec<usize, 2>)> {
        if self.cursor >= self.bytes.len() {
            return None;
        }

        let mut i = self.cursor;
        while i < self.bytes.len() && self.bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let start = i;
        let mut commas: ArrayVec<usize, 2> = ArrayVec::new();

        // Fast path for the common case: unquoted rows.
        if let Some(newline_rel) = memchr(b'\n', &self.bytes[start..]) {
            let newline = start + newline_rel;
            if memchr(b'"', &self.bytes[start..newline]).is_none() {
                for comma in memchr_iter(b',', &self.bytes[start..newline]).take(2) {
                    commas.push(comma);
                }

                let mut end = newline;
                if end > start && self.bytes[end - 1] == b'\r' {
                    end -= 1;
                }
                self.cursor = newline + 1;
                return Some((
                    RowRef {
                        start,
                        end,
                        client: 0,
                    },
                    commas,
                ));
            }
        } else if memchr(b'"', &self.bytes[start..]).is_none() {
            self.cursor = self.bytes.len();
            let mut end = self.bytes.len();
            while end > start && self.bytes[end - 1].is_ascii_whitespace() {
                end -= 1;
            }

            for comma in memchr_iter(b',', &self.bytes[start..end]).take(2) {
                commas.push(comma);
            }
            return Some((
                RowRef {
                    start,
                    end,
                    client: 0,
                },
                commas,
            ));
        }

        let mut in_quotes = false;
        let mut pending_quote = false;

        while i < self.bytes.len() {
            let b = self.bytes[i];

            if pending_quote {
                pending_quote = false;
                if b == b'"' {
                    i += 1;
                    continue;
                }
                in_quotes = false;
            }

            match b {
                b'"' => {
                    if in_quotes {
                        pending_quote = true;
                    } else {
                        in_quotes = true;
                    }
                }
                b'\n' if !in_quotes => {
                    let mut end = i;
                    if end > start && self.bytes[end - 1] == b'\r' {
                        end -= 1;
                    }
                    self.cursor = i + 1;
                    return Some((
                        RowRef {
                            start,
                            end,
                            client: 0,
                        },
                        commas,
                    ));
                }
                b',' if !in_quotes && commas.len() < 2 => {
                    commas.push(i - start);
                }
                _ => {}
            }
            i += 1;
        }

        self.cursor = self.bytes.len();
        let mut end = self.bytes.len();
        while end > start && self.bytes[end - 1].is_ascii_whitespace() {
            end -= 1;
        }
        Some((
            RowRef {
                start,
                end,
                client: 0,
            },
            commas,
        ))
    }
}

#[inline]
fn route_row_for_worker(
    row: &[u8],
    worker_mask: u16,
    commas: &ArrayVec<usize, 2>,
) -> Result<(u16, u16), CsvError> {
    let client_field = read_second_field(row, commas)?;
    let client = parse_u16_ascii(client_field).ok_or(CsvError::InvalidClient)?;
    // Keep all rows for one client on the same worker so account mutation stays
    // single-threaded per client without locks.
    Ok((client, client & worker_mask))
}

#[inline]
fn read_second_field<'a>(row: &'a [u8], commas: &ArrayVec<usize, 2>) -> Result<&'a [u8], CsvError> {
    if commas.len() < 2 {
        return Err(CsvError::MissingRequiredFields);
    }
    let mut start = commas[0] + 1;
    let mut end = commas[1];

    // Remove pre quote whitespace
    while start < end && row[start].is_ascii_whitespace() {
        start += 1;
    }
    // Remove quote
    if start < end && row[start] == b'"' {
        start += 1;
    }
    // Remove post quote whitespace
    while start < end && row[start].is_ascii_whitespace() {
        start += 1;
    }

    // Remove pre-quote whitespace from end
    while end > start && row[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    // Remove quote from end
    if end > start && row[end - 1] == b'"' {
        end -= 1;
    }
    // Remove post-quote whitespace from end
    while end > start && row[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    if start > end {
        return Err(CsvError::InvalidRowReferenceBounds);
    }
    Ok(&row[start..end])
}

#[cfg(test)]
mod tests {
    use super::RoutedRowScanner;

    #[test]
    fn next_routed_row_skips_header_and_empty_rows() {
        let bytes = b"type,client,tx,amount\n\n deposit , 1,1,1.0\nwithdrawal,2,2,0.5\n";
        let mut scanner = RoutedRowScanner::new(bytes);

        let first = scanner
            .next_routed_row(1)
            .expect("routing should succeed")
            .expect("first data row should exist");
        let second = scanner
            .next_routed_row(1)
            .expect("routing should succeed")
            .expect("second data row should exist");
        let done = scanner.next_routed_row(3).expect("routing should succeed");

        assert_eq!(first.0, 1);
        assert_eq!(second.0, 0);
        assert!(done.is_none());
    }

    #[test]
    fn next_row_ref_keeps_newline_inside_quoted_cells() {
        let bytes = b"deposit,\"12\n34\",1,1.0\nwithdrawal,2,2,1.0\n";
        let mut scanner = RoutedRowScanner::new(bytes);

        let first = scanner.next_row_ref().expect("first row must exist");
        let second = scanner.next_row_ref().expect("second row must exist");
        let done = scanner.next_row_ref();

        assert_eq!(
            first.0.as_slice(bytes).expect("valid bounds"),
            b"deposit,\"12\n34\",1,1.0"
        );
        assert_eq!(
            second.0.as_slice(bytes).expect("valid bounds"),
            b"withdrawal,2,2,1.0"
        );
        assert!(done.is_none());
    }

    #[test]
    fn next_routed_row_errors_on_invalid_client() {
        let bytes = b"deposit,abc,1,1.0\n";
        let mut scanner = RoutedRowScanner::new(bytes);

        let err = scanner
            .next_routed_row(3)
            .expect_err("client must be numeric");
        assert_eq!(err.to_string(), "invalid client");
    }

    #[test]
    fn next_routed_row_accepts_quoted_first_field() {
        let bytes = b"\"deposit\",1,1,1.0\n";
        let mut scanner = RoutedRowScanner::new(bytes);

        let first = scanner
            .next_routed_row(3)
            .expect("routing should succeed")
            .expect("first data row should exist");
        let done = scanner.next_routed_row(3).expect("routing should succeed");

        assert_eq!(first.0, 1);
        assert!(done.is_none());
    }

    #[test]
    fn next_routed_row_treats_ty_prefix_rows_as_headers() {
        let bytes = b"typhoon,1,1,1.0\ndeposit,2,2,1.0\n";
        let mut scanner = RoutedRowScanner::new(bytes);

        let first = scanner
            .next_routed_row(3)
            .expect("routing should succeed")
            .expect("data row should exist");
        let done = scanner.next_routed_row(3).expect("routing should succeed");

        assert_eq!(first.0, 2);
        assert!(done.is_none());
    }
}
