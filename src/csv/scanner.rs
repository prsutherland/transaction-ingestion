use std::error::Error;

use super::parser::{parse_u16_ascii, trim_ascii};
use super::row::RowRef;

pub struct RoutedRowScanner<'a> {
    bytes: &'a [u8],
    cursor: usize,
}

impl<'a> RoutedRowScanner<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, cursor: 0 }
    }

    #[inline]
    pub fn next_routed_row(
        &mut self,
        workers: u16,
    ) -> Result<Option<(usize, RowRef)>, Box<dyn Error>> {
        loop {
            let Some(row_ref) = self.next_row_ref() else {
                return Ok(None);
            };

            let row = row_ref.as_slice(self.bytes)?;
            if row.is_empty() {
                continue;
            }

            match route_row_for_worker(
                row,
                workers,
            )? {
                None => continue,
                Some(worker_idx) => return Ok(Some((worker_idx as usize, row_ref))),
            }
        }
    }

    #[inline]
    fn next_row_ref(&mut self) -> Option<RowRef> {
        if self.cursor >= self.bytes.len() {
            return None;
        }

        let start = self.cursor;
        let mut i = self.cursor;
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
                    return Some(RowRef { start, end });
                }
                _ => {}
            }
            i += 1;
        }

        self.cursor = self.bytes.len();
        let mut end = self.bytes.len();
        if end > start && self.bytes[end - 1] == b'\r' {
            end -= 1;
        }
        Some(RowRef { start, end })
    }
}

#[inline]
fn route_row_for_worker(
    row: &[u8],
    workers: u16,
) -> Result<Option<u16>, Box<dyn Error>> {
    let (tx_type_field, client_field) = read_first_two_fields(row)?;
    if tx_type_field.starts_with(b"ty") {
        return Ok(None);
    }

    let client = parse_u16_ascii(client_field).ok_or("invalid client")?;
    Ok(Some(client % workers))
}

#[inline]
fn read_first_two_fields(
    row: &[u8],
) -> Result<(&[u8], &[u8]), Box<dyn Error>> {
    let mut field_starts = [0usize, 0usize];
    let mut field_ends = [0usize, 0usize];
    let mut field_idx = 0usize;
    let mut field_start = 0usize;
    let mut pending_quote = false;
    let mut in_quotes = false;

    for (idx, b) in row.iter().enumerate() {
        if pending_quote {
            pending_quote = false;
            if *b == b'"' {
                continue;
            }
            in_quotes = false;
        }

        match *b {
            b'"' => {
                if in_quotes {
                    pending_quote = true;
                } else {
                    in_quotes = true;
                }
            }
            b',' if !in_quotes => {
                if field_idx < 2 {
                    field_starts[field_idx] = field_start;
                    field_ends[field_idx] = idx;
                    field_idx += 1;
                    if field_idx == 2 {
                        break;
                    }
                }
                field_start = idx + 1;
            }
            _ => {}
        }
    }

    if field_idx < 2 {
        return Err("missing required fields".into());
    }

    let first = strip_outer_quotes(trim_ascii(&row[field_starts[0]..field_ends[0]]));
    let second = strip_outer_quotes(trim_ascii(&row[field_starts[1]..field_ends[1]]));
    Ok((first, second))
}

#[inline]
fn strip_outer_quotes(field: &[u8]) -> &[u8] {
    if field.len() >= 2 && field[0] == b'"' && field[field.len() - 1] == b'"' {
        &field[1..field.len() - 1]
    } else {
        field
    }
}

#[cfg(test)]
mod tests {
    use super::RoutedRowScanner;

    #[test]
    fn next_routed_row_skips_header_and_empty_rows() {
        let bytes = b"type,client,tx,amount\n\n deposit , 1,1,1.0\nwithdrawal,2,2,0.5\n";
        let mut scanner = RoutedRowScanner::new(bytes);

        let first = scanner
            .next_routed_row(2)
            .expect("routing should succeed")
            .expect("first data row should exist");
        let second = scanner
            .next_routed_row(2)
            .expect("routing should succeed")
            .expect("second data row should exist");
        let done = scanner.next_routed_row(2).expect("routing should succeed");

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
            first.as_slice(bytes).expect("valid bounds"),
            b"deposit,\"12\n34\",1,1.0"
        );
        assert_eq!(
            second.as_slice(bytes).expect("valid bounds"),
            b"withdrawal,2,2,1.0"
        );
        assert!(done.is_none());
    }

    #[test]
    fn next_routed_row_errors_on_invalid_client() {
        let bytes = b"deposit,abc,1,1.0\n";
        let mut scanner = RoutedRowScanner::new(bytes);

        let err = scanner.next_routed_row(4).expect_err("client must be numeric");
        assert_eq!(err.to_string(), "invalid client");
    }
}
