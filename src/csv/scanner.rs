use smallvec::SmallVec;
use std::error::Error;

use super::parser::{parse_u16_ascii, trim_ascii};
use super::row::RowRef;

pub struct RoutedRowScanner<'a> {
    bytes: &'a [u8],
    cursor: usize,
    beginning_quotes: SmallVec<[isize; 8]>,
    ending_quotes: SmallVec<[usize; 8]>,
}

impl<'a> RoutedRowScanner<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        let mut beginning_quotes = SmallVec::<[isize; 8]>::with_capacity(4);
        beginning_quotes.push(-1);
        Self {
            bytes,
            cursor: 0,
            beginning_quotes,
            ending_quotes: SmallVec::<[usize; 8]>::with_capacity(4),
        }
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
                &mut self.beginning_quotes,
                &mut self.ending_quotes,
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
    beginning_quotes: &mut SmallVec<[isize; 8]>,
    ending_quotes: &mut SmallVec<[usize; 8]>,
) -> Result<Option<u16>, Box<dyn Error>> {
    collect_field_bounds(row, beginning_quotes, ending_quotes)?;

    if beginning_quotes.len() < 2 {
        return Err("missing required fields".into());
    }

    let mut quotes = beginning_quotes
        .iter()
        .zip(ending_quotes.iter())
        .map(|(start, end)| trim_ascii(&row[(*start + 1) as usize..*end]));
    let tx_type_field = quotes.next().unwrap();
    if tx_type_field.starts_with(b"ty") {
        return Ok(None);
    }

    let client = parse_u16_ascii(quotes.next().unwrap()).ok_or("invalid client")?;
    Ok(Some(client % workers))
}

#[inline]
fn collect_field_bounds(
    row: &[u8],
    beginning_quotes: &mut SmallVec<[isize; 8]>,
    ending_quotes: &mut SmallVec<[usize; 8]>,
) -> Result<(), Box<dyn Error>> {
    beginning_quotes.clear();
    beginning_quotes.push(-1);
    ending_quotes.clear();

    let mut pending_quote = false;
    let mut in_quotes = false;
    let mut cell_had_quotes = false;

    for (idx, b) in row.iter().enumerate() {
        if pending_quote {
            pending_quote = false;
            if *b == b'"' {
                continue;
            }
            in_quotes = false;
            ending_quotes.push(idx.saturating_sub(1));
        }

        match *b {
            b'"' => {
                if in_quotes {
                    pending_quote = true;
                } else {
                    in_quotes = true;
                    *beginning_quotes.last_mut().unwrap() = idx as isize;
                    cell_had_quotes = true;
                }
            }
            b',' if !in_quotes => {
                beginning_quotes.push(idx as isize);
                if !cell_had_quotes {
                    ending_quotes.push(idx);
                }
                cell_had_quotes = false;
            }
            _ => {}
        }
    }

    if pending_quote {
        ending_quotes.push(row.len().saturating_sub(1));
        pending_quote = false;
        in_quotes = false;
    }

    if in_quotes || pending_quote {
        return Err("mismatched quotes".into());
    }

    if ending_quotes.len() + 1 == beginning_quotes.len() {
        ending_quotes.push(row.len());
    }
    if beginning_quotes.len() != ending_quotes.len() {
        return Err("mismatched quotes".into());
    }

    Ok(())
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
