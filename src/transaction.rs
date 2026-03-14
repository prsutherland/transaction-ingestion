use rust_decimal::Decimal;
use std::io::BufRead;
use std::{error::Error, str};

use smallvec::SmallVec;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionType {
    Deposit,
    Withdrawal,
    Dispute,
    Resolve,
    Chargeback,
    HeaderRow,
}

#[derive(Debug)]
pub struct TransactionRecord {
    pub client: u16,
    pub tx: u32,
    pub tx_type: TransactionType,
    pub amount: Option<Decimal>,
}

pub struct CsvTransactionReader<R: BufRead> {
    reader: R,
    current_row: Vec<u8>,
}

impl<R: BufRead> CsvTransactionReader<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            current_row: Vec::with_capacity(8 * 1024),
        }
    }

    /// Reads and parses a single CSV record in one pass.
    /// Returns:
    /// - Ok(false): clean EOF
    /// - Ok(true): row parsed into `record`
    #[inline]
    pub fn next_for_thread_into(
        &mut self,
        workers: u16,
        thread_idx: u16,
        record: &mut TransactionRecord,
    ) -> Result<bool, Box<dyn Error>> {
        self.current_row.clear();
        
        // State for parsing quotes to determine if newline is end of record
        let mut pending_quote = false;
        let mut in_quotes = false;
        let mut cell_had_quotes = false;
        let mut beginning_quotes = SmallVec::<[isize; 8]>::with_capacity(4);
        beginning_quotes.push(-1);
        let mut ending_quotes = SmallVec::<[usize; 8]>::with_capacity(4);

        loop {
            // Read until we find a newline or EOF
            let chunk = self.reader.fill_buf()?;
            if chunk.is_empty() {
                break; // EOF mid-record; finalize below
            }
            let chunk_len = chunk.len();
            let mut handled_row = false;
            let mut consume_len = 0usize;
            let mut return_result: Option<Result<bool, Box<dyn Error>>> = None;
            for (idx, b) in chunk.iter().enumerate() {
                if pending_quote {
                    pending_quote = false;
                    if *b == b'"' {
                        continue;
                    } else {
                        in_quotes = false;
                        ending_quotes.push(idx - 1);
                    }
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
                    b'\n' if !in_quotes => {
                        self.current_row.extend_from_slice(&chunk[..idx]);

                        if self.current_row.last() == Some(&b'\r') {
                            self.current_row.pop();
                        }

                        // Reset flags for next line
                        pending_quote = false;
                        in_quotes = false;
                        cell_had_quotes = false;

                        // Check if this is a header row
                        if self.current_row.starts_with(b"ty") {
                            // Don't need parse indexes
                            beginning_quotes.clear();
                            beginning_quotes.push(-1);
                            ending_quotes.clear();
                            
                            // Clear current row and continue to next line
                            self.current_row.clear();
                            handled_row = true;
                            consume_len = idx + 1;
                            break;
                        } else {
                            let result = finalize_row_for_thread_into(
                                self.current_row.as_slice(),
                                workers,
                                thread_idx,
                                record,
                                &mut beginning_quotes,
                                &mut ending_quotes,
                            );
                            beginning_quotes.clear();
                            beginning_quotes.push(-1);
                            ending_quotes.clear();
                            self.current_row.clear();
                            consume_len = idx + 1;

                            if let Ok(false) = result {
                                // Ignore this row because it doesn't match our thread
                                handled_row = true;
                                break;
                            }

                            return_result = Some(result);
                            break;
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

            if handled_row {
                self.reader.consume(consume_len);
                continue;
            }
            if let Some(result) = return_result {
                self.reader.consume(consume_len);
                return result;
            }
            self.current_row.extend_from_slice(chunk);
            self.reader.consume(chunk_len);
        }

        // EOF finalization (no trailing newline)
        if self.current_row.last() == Some(&b'\r') {
            self.current_row.pop();
        }
        if self.current_row.is_empty() {
            Ok(false)
        } else {
            finalize_row_for_thread_into(
                self.current_row.as_slice(),
                workers,
                thread_idx,
                record,
                &mut beginning_quotes,
                &mut ending_quotes,
            )
        }
    }

}

#[inline]
fn finalize_row_for_thread_into(
    row: &[u8],
    workers: u16,
    thread_idx: u16,
    record: &mut TransactionRecord,
    beginning_quotes: &mut SmallVec<[isize; 8]>,
    ending_quotes: &mut SmallVec<[usize; 8]>,
) -> Result<bool, Box<dyn Error>> {
    if beginning_quotes.len() < 3 {
        return Err("missing required fields".into());
    } else if beginning_quotes.len() > 4 {
        return Err("too many fields".into());
    }

    if ending_quotes.len() + 1 == beginning_quotes.len() {
        ending_quotes.push(row.len());
    }
    if beginning_quotes.len() != ending_quotes.len() {
        return Err("mismatched quotes".into());
    }

    let mut quotes = beginning_quotes
        .iter()
        .zip(ending_quotes.iter())
        .map(|(start, end)| trim_ascii(&row[(*start + 1) as usize..*end]));
    let tx_type_field = quotes.next().unwrap();

    record.client = parse_u16_ascii(quotes.next().unwrap()).ok_or("invalid client")?;
    if record.client % workers != thread_idx {
        return Ok(false);
    }

    record.tx_type = parse_tx_type(tx_type_field)?;
    record.tx = parse_u32_ascii(quotes.next().unwrap()).ok_or("invalid tx")?;
    record.amount = parse_amount(quotes.next().unwrap_or(b""))?;

    Ok(true)
}


#[inline]
fn parse_tx_type(bytes: &[u8]) -> Result<TransactionType, Box<dyn Error>> {
    match &bytes[..2] {
        b"de" => Ok(TransactionType::Deposit),
        b"wi" => Ok(TransactionType::Withdrawal),
        b"di" => Ok(TransactionType::Dispute),
        b"re" => Ok(TransactionType::Resolve),
        b"ch" => Ok(TransactionType::Chargeback),
        b"ty" => Ok(TransactionType::HeaderRow),
        _ => Err("invalid type".into()),
    }
}

#[inline]
fn parse_amount(bytes: &[u8]) -> Result<Option<Decimal>, Box<dyn Error>> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let mut total: i64 = 0;
    let mut scale: i32 = -1;
    for b in bytes {
        match b {
            b'.' => {
                scale = 0;
            },
            b'0'..=b'9' => {
                if scale >= 0 {
                    scale += 1;
                    if scale > 4 {
                        return Err("invalid amount".into());
                    }
                }
                total = total * 10 + (b - b'0') as i64;
            }
            _ => {
                return Err("invalid amount".into());
            }
        }
    }
    Ok(Some(Decimal::new(total, scale as u32)))
}

#[inline]
fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let mut start = 0usize;
    let mut end = bytes.len();

    while start < end && bytes[start].is_ascii_whitespace() {
        start += 1;
    }
    while end > start && bytes[end - 1].is_ascii_whitespace() {
        end -= 1;
    }

    &bytes[start..end]
}

#[inline]
fn parse_u16_ascii(bytes: &[u8]) -> Option<u16> {
    if bytes.is_empty() {
        return None;
    }
    let mut n: u32 = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        n = n * 10 + (b - b'0') as u32;
        if n > u16::MAX as u32 {
            return None;
        }
    }
    Some(n as u16)
}

#[inline]
fn parse_u32_ascii(bytes: &[u8]) -> Option<u32> {
    if bytes.is_empty() {
        return None;
    }
    let mut n: u64 = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        n = (n * 10) + (b - b'0') as u64;
        if n > u32::MAX as u64 {
            return None;
        }
    }
    Some(n as u32)
}

#[cfg(test)]
mod tests {
    use super::{CsvTransactionReader, TransactionRecord, TransactionType};
    use std::io::Cursor;

    #[test]
    fn parses_full_client_id_for_routing() {
        let input = b"type,client,tx,amount\ndeposit,123,1,1.0\n";
        let mut reader = CsvTransactionReader::new(Cursor::new(input.as_slice()));

        let mut record = blank_record();
        let parsed = reader
            .next_for_thread_into(1, 0, &mut record)
            .expect("reader should parse first data row");

        assert!(parsed);
        assert_eq!(record.client, 123);
    }

    #[test]
    fn invalid_client_is_rejected_on_matching_thread() {
        let input = b"type,client,tx,amount\ndeposit,a123,1,1.0\n";
        let mut reader = CsvTransactionReader::new(Cursor::new(input.as_slice()));

        let mut record = blank_record();
        let err = reader
            .next_for_thread_into(1, 0, &mut record)
            .expect_err("invalid client should fail parse");
        assert_eq!(err.to_string(), "invalid client");
    }

    #[test]
    fn falls_back_to_quoted_path_when_quote_appears() {
        let input = b"type,client,tx,amount\n\"de,posit\",12,1,1.0\n";
        let mut reader = CsvTransactionReader::new(Cursor::new(input.as_slice()));

        let mut record = blank_record();
        let err = reader
            .next_for_thread_into(1, 0, &mut record)
            .expect_err("row should fail transaction parse");

        assert_eq!(err.to_string(), "invalid type");
    }

    #[test]
    fn skips_non_matching_modulo_without_parsing() {
        let input = b"type,client,tx,amount\ndeposit,1,abc,1.0\ndeposit,2,2,1.0\n";
        let mut reader = CsvTransactionReader::new(Cursor::new(input.as_slice()));

        let mut record = blank_record();
        let parsed = reader
            .next_for_thread_into(2, 0, &mut record)
            .expect("reader should skip non-matching row and continue");

        assert!(parsed);
        assert_eq!(record.client, 2);
    }

    fn blank_record() -> TransactionRecord {
        TransactionRecord {
            client: 0,
            tx: 0,
            tx_type: TransactionType::Deposit,
            amount: None,
        }
    }
}
