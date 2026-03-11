use rust_decimal::Decimal;
use std::io::BufRead;
use std::{error::Error, str};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionType {
    Deposit,
    Withdrawal,
    Dispute,
    Resolve,
    Chargeback,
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
    row_idx: usize,
}

impl<R: BufRead> CsvTransactionReader<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            current_row: Vec::with_capacity(8 * 1024),
            row_idx: 0,
        }
    }

    pub fn next_for_thread_into(
        &mut self,
        workers: usize,
        thread_idx: usize,
        record: &mut TransactionRecord,
    ) -> Result<Option<()>, Box<dyn Error>> {
        loop {
            let Some((row_idx, row)) = self.next_row()? else {
                return Ok(None);
            };

            match parse_row_for_thread_into(row, workers, thread_idx, record) {
                Ok(true) => return Ok(Some(())),
                Ok(false) => continue,
                Err(e) => {
                    if row_idx == 1 && is_header_row(row) {
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    /// Reads next CSV record, returns full row bytes.
    /// Row bytes exclude trailing '\n' and optional preceding '\r'.
    /// Ok(None) at clean EOF.
    fn next_row(&mut self) -> Result<Option<(usize, &[u8])>, Box<dyn Error>> {
        self.current_row.clear();
        self.row_idx += 1;
        let row_idx = self.row_idx;

        // State for parsing quotes to determine if newline is end of record
        let mut pending_quote = false;
        let mut in_quotes = false;

        loop {
            // Read until we find a newline or EOF
            let chunk = self.reader.fill_buf()?;
            if chunk.is_empty() {
                break; // EOF mid-record; finalize below
            }
            let chunk_len = chunk.len();
            for (idx, b) in chunk.iter().enumerate() {
                if pending_quote {
                    pending_quote = false;
                    if *b == b'"' {
                        self.current_row.push(*b);
                        continue;
                    } else {
                        in_quotes = false;
                    }
                }

                match *b {
                    b'"' => {
                        if in_quotes {
                            pending_quote = true;
                        } else {
                            in_quotes = true;
                        }
                    }
                    b'\n' if !in_quotes => {
                        self.reader.consume(idx + 1);

                        if self.current_row.last() == Some(&b'\r') {
                            self.current_row.pop();
                        }

                        return Ok(Some((row_idx, self.current_row.as_slice())));
                    }
                    _ => {}
                }

                self.current_row.push(*b);
            }

            self.reader.consume(chunk_len);
        }

        // EOF finalization (no trailing newline)
        if self.current_row.last() == Some(&b'\r') {
            self.current_row.pop();
        }
        if self.current_row.is_empty() {
            Ok(None)
        } else {
            Ok(Some((row_idx, self.current_row.as_slice())))
        }
    }
}

fn parse_row_for_thread_into(
    row: &[u8],
    workers: usize,
    thread_idx: usize,
    record: &mut TransactionRecord,
) -> Result<bool, Box<dyn Error>> {
    let mut comma_positions = [usize::MAX; 3];
    let mut comma_count = 0usize;
    let mut in_quotes = false;
    let mut pending_quote = false;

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
                if comma_count >= comma_positions.len() {
                    return Err("too many fields".into());
                }
                comma_positions[comma_count] = idx;
                comma_count += 1;
            }
            _ => {}
        }
    }

    if comma_count < 2 {
        return Err("missing required fields".into());
    }

    let c1 = comma_positions[0];
    let c2 = comma_positions[1];
    let c3 = if comma_count >= 3 {
        Some(comma_positions[2])
    } else {
        None
    };

    let tx_type_field = trim_ascii(&row[..c1]);
    let client_field = trim_ascii(&row[c1 + 1..c2]);
    let tx_field = trim_ascii(match c3 {
        Some(i) => &row[c2 + 1..i],
        None => &row[c2 + 1..],
    });
    let amount_field = c3.map(|i| trim_ascii(&row[i + 1..]));

    let client = parse_u16_ascii(client_field).ok_or("invalid client")?;
    if (client as usize) % workers != thread_idx {
        return Ok(false);
    }

    let tx_type = parse_tx_type(tx_type_field)?;
    let tx = parse_u32_ascii(tx_field).ok_or("invalid tx")?;
    let amount = parse_amount(amount_field)?;

    record.client = client;
    record.tx = tx;
    record.tx_type = tx_type;
    record.amount = amount;
    Ok(true)
}

#[inline]
fn is_header_row(row: &[u8]) -> bool {
    let mut in_quotes = false;
    let mut pending_quote = false;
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
            b',' if !in_quotes => return trim_ascii(&row[..idx]) == b"type",
            _ => {}
        }
    }
    false
}

/// Parse a transaction record directly from a CSV row byte slice into an
/// existing record instance.
///
/// Reusing the output record avoids repeated `TransactionRecord` construction
/// in router worker hot loops.
pub fn parse_transaction_row_bytes_into(
    row: &[u8],
    record: &mut TransactionRecord,
) -> Result<(), Box<dyn Error>> {
    let mut fields: [&[u8]; 4] = [&[]; 4];
    let mut start = 0usize;
    let mut field_idx = 0usize;

    for (i, b) in row.iter().enumerate() {
        if *b == b',' {
            if field_idx >= 4 {
                return Err("too many fields".into());
            }
            fields[field_idx] = trim_ascii(&row[start..i]);
            field_idx += 1;
            start = i + 1;
        }
    }

    if field_idx >= 4 {
        return Err("too many fields".into());
    }
    fields[field_idx] = trim_ascii(&row[start..]);
    field_idx += 1;

    if field_idx < 3 {
        return Err("missing required fields".into());
    }

    let tx_type = parse_tx_type(fields[0])?;
    let client = parse_u16_ascii(fields[1]).ok_or("invalid client")?;
    let tx = parse_u32_ascii(fields[2]).ok_or("invalid tx")?;
    let amount = if field_idx >= 4 {
        parse_amount(Some(fields[3]))?
    } else {
        parse_amount(None)?
    };

    record.client = client;
    record.tx = tx;
    record.tx_type = tx_type;
    record.amount = amount;

    Ok(())
}

fn parse_tx_type(bytes: &[u8]) -> Result<TransactionType, Box<dyn Error>> {
    match bytes {
        b"deposit" => Ok(TransactionType::Deposit),
        b"withdrawal" => Ok(TransactionType::Withdrawal),
        b"dispute" => Ok(TransactionType::Dispute),
        b"resolve" => Ok(TransactionType::Resolve),
        b"chargeback" => Ok(TransactionType::Chargeback),
        _ => Err("invalid type".into()),
    }
}

fn parse_amount(bytes: Option<&[u8]>) -> Result<Option<Decimal>, Box<dyn Error>> {
    match bytes {
        None | Some(b"") => Ok(None),
        Some(bytes) => to_decimal(str::from_utf8(bytes)?),
    }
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

fn to_decimal(raw: &str) -> Result<Option<Decimal>, Box<dyn Error>> {
    let decimal = Decimal::from_str_exact(raw)?;
    // We reject invalid scale and negative amounts at parse time so downstream account
    // logic can assume already-sanitized money values.
    if decimal.scale() <= 4 && !decimal.is_sign_negative() {
        Ok(Some(decimal))
    } else {
        Err("invalid amount".into())
    }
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

        assert_eq!(parsed, Some(()));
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

        assert_eq!(parsed, Some(()));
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
