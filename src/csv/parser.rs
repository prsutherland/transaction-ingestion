use arrayvec::ArrayVec;
use rust_decimal::Decimal;

use crate::{
    csv::error::CsvError,
    csv::row::RowRef,
    transaction::{TransactionRecord, TransactionType},
};

#[inline]
/// Parse one routed CSV row into a reusable transaction buffer.
///
/// Why parse "into" an existing record: workers mutate a single `TransactionRecord`
/// per loop iteration to keep allocation pressure low.
///
/// Assumption: rows use the challenge schema (`type, client, tx, amount`) where
/// `amount` may be empty for non-funding transaction kinds.
pub fn parse_row_ref_into(
    bytes: &[u8],
    row_ref: &RowRef,
    record: &mut TransactionRecord,
) -> Result<(), CsvError> {
    let row = row_ref.as_slice(bytes)?;
    let mut beginning_quotes: ArrayVec<isize, 8> = ArrayVec::new();
    beginning_quotes.push(-1);
    let mut ending_quotes: ArrayVec<usize, 8> = ArrayVec::new();

    collect_field_bounds(row, &mut beginning_quotes, &mut ending_quotes)?;

    if beginning_quotes.len() < 3 {
        return Err(CsvError::MissingRequiredFields);
    } else if beginning_quotes.len() > 4 {
        return Err(CsvError::TooManyFields);
    }

    let mut quotes = beginning_quotes
        .iter()
        .zip(ending_quotes.iter())
        .map(|(start, end)| trim_ascii(&row[(*start + 1) as usize..*end]));
    let tx_type_field = quotes.next().unwrap();

    let _ = quotes.next(); // Skip client field
    record.client = row_ref.client;
    record.tx_type = parse_tx_type(tx_type_field)?;
    record.tx = parse_u32_ascii(quotes.next().unwrap()).ok_or(CsvError::InvalidTx)?;
    record.amount = parse_amount(quotes.next().unwrap_or(b""))?;

    Ok(())
}

#[inline]
fn collect_field_bounds(
    row: &[u8],
    beginning_quotes: &mut ArrayVec<isize, 8>,
    ending_quotes: &mut ArrayVec<usize, 8>,
) -> Result<(), CsvError> {
    // We track per-field start/end boundaries instead of splitting the row.
    // This keeps parsing zero-copy and correctly handles commas embedded in quotes.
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
            if ending_quotes.try_push(idx.saturating_sub(1)).is_err() {
                return Err(CsvError::TooManyFields);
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
            b',' if !in_quotes => {
                if beginning_quotes.try_push(idx as isize).is_err() {
                    return Err(CsvError::TooManyFields);
                }
                if !cell_had_quotes && ending_quotes.try_push(idx).is_err() {
                    return Err(CsvError::TooManyFields);
                }
                cell_had_quotes = false;
            }
            _ => {}
        }
    }

    if pending_quote {
        if ending_quotes.try_push(row.len().saturating_sub(1)).is_err() {
            return Err(CsvError::TooManyFields);
        }
        pending_quote = false;
        in_quotes = false;
    }

    if in_quotes || pending_quote {
        return Err(CsvError::MismatchedQuotes);
    }

    if ending_quotes.len() + 1 == beginning_quotes.len()
        && ending_quotes.try_push(row.len()).is_err()
    {
        return Err(CsvError::TooManyFields);
    }
    if beginning_quotes.len() != ending_quotes.len() {
        return Err(CsvError::MismatchedQuotes);
    }

    Ok(())
}

#[inline]
fn parse_tx_type(bytes: &[u8]) -> Result<TransactionType, CsvError> {
    // Two-byte prefixes intentionally trade strictness for speed.
    // The pipeline assumes canonical labels, and tests lock in this behavior.
    if bytes.len() < 2 {
        return Err(CsvError::InvalidType);
    }
    match &bytes[..2] {
        b"de" => Ok(TransactionType::Deposit),
        b"wi" => Ok(TransactionType::Withdrawal),
        b"di" => Ok(TransactionType::Dispute),
        b"re" => Ok(TransactionType::Resolve),
        b"ch" => Ok(TransactionType::Chargeback),
        _ => Err(CsvError::InvalidType),
    }
}

#[inline]
fn parse_amount(bytes: &[u8]) -> Result<Option<Decimal>, CsvError> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let mut total: i64 = 0;
    let mut scale: u32 = 0;
    let mut seen_dot = false;
    let mut seen_digit = false;

    for &b in bytes {
        match b {
            b'.' => {
                if seen_dot {
                    return Err(CsvError::InvalidAmount);
                }
                seen_dot = true;
            }
            b'0'..=b'9' => {
                seen_digit = true;
                total = total
                    .checked_mul(10)
                    .and_then(|n| n.checked_add((b - b'0') as i64))
                    .ok_or(CsvError::InvalidAmount)?;
                if seen_dot {
                    scale += 1;
                    if scale > 4 {
                        return Err(CsvError::InvalidAmount);
                    }
                }
            }
            _ => return Err(CsvError::InvalidAmount),
        }
    }

    if !seen_digit {
        return Err(CsvError::InvalidAmount);
    }

    Ok(Some(Decimal::new(total, scale)))
}

#[inline]
/// Trim ASCII whitespace around a field without allocating.
pub fn trim_ascii(bytes: &[u8]) -> &[u8] {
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
/// Parse an unsigned 16-bit integer from ASCII bytes.
///
/// This parser is used in routing and avoids UTF-8 conversion to keep early-stage
/// validation cheap.
pub fn parse_u16_ascii(bytes: &[u8]) -> Option<u16> {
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
    use super::{parse_row_ref_into, parse_u16_ascii, trim_ascii};
    use crate::{
        csv::row::RowRef,
        transaction::{TransactionRecord, TransactionType},
    };
    use rust_decimal::Decimal;

    fn blank_record() -> TransactionRecord {
        TransactionRecord {
            client: 0,
            tx: 0,
            tx_type: TransactionType::Deposit,
            amount: None,
        }
    }

    #[test]
    fn parse_row_ref_into_parses_trimmed_fields() {
        let bytes = b" deposit , 123 , 42 , 10.5000 ";
        let row_ref = RowRef {
            start: 0,
            end: bytes.len(),
            client: 0,
        };
        let mut record = blank_record();

        parse_row_ref_into(bytes, &row_ref, &mut record).expect("row should parse");

        assert_eq!(record.client, 123);
        assert_eq!(record.tx, 42);
        assert_eq!(record.tx_type, TransactionType::Deposit);
        assert_eq!(
            record.amount,
            Some(Decimal::from_str_exact("10.5000").expect("valid decimal"))
        );
    }

    #[test]
    fn parse_row_ref_into_rejects_invalid_client() {
        let bytes = b"deposit,a123,42,1.0";
        let row_ref = RowRef {
            start: 0,
            end: bytes.len(),
            client: 0,
        };
        let mut record = blank_record();

        let err = parse_row_ref_into(bytes, &row_ref, &mut record).expect_err("must fail");
        assert_eq!(err.to_string(), "invalid client");
    }

    #[test]
    fn parse_row_ref_into_accepts_prefixed_type_tokens() {
        let bytes = b"deposit_extra,1,42,1.0";
        let row_ref = RowRef {
            start: 0,
            end: bytes.len(),
            client: 0,
        };
        let mut record = blank_record();

        parse_row_ref_into(bytes, &row_ref, &mut record).expect("row should parse");
        assert_eq!(record.tx_type, TransactionType::Deposit);
    }

    #[test]
    fn parse_row_ref_into_rejects_too_many_fields() {
        let bytes = b"deposit,1,2,3.0,extra";
        let row_ref = RowRef {
            start: 0,
            end: bytes.len(),
            client: 0,
        };
        let mut record = blank_record();

        let err = parse_row_ref_into(bytes, &row_ref, &mut record).expect_err("must fail");
        assert_eq!(err.to_string(), "too many fields");
    }

    #[test]
    fn parse_row_ref_into_rejects_invalid_amount_precision() {
        let bytes = b"deposit,1,2,1.23456";
        let row_ref = RowRef {
            start: 0,
            end: bytes.len(),
            client: 0,
        };
        let mut record = blank_record();

        let err = parse_row_ref_into(bytes, &row_ref, &mut record).expect_err("must fail");
        assert_eq!(err.to_string(), "invalid amount");
    }

    #[test]
    fn parse_row_ref_into_rejects_amount_with_multiple_decimal_points() {
        let bytes = b"deposit,1,2,1.2.3";
        let row_ref = RowRef {
            start: 0,
            end: bytes.len(),
            client: 0,
        };
        let mut record = blank_record();

        let err = parse_row_ref_into(bytes, &row_ref, &mut record).expect_err("must fail");
        assert_eq!(err.to_string(), "invalid amount");
    }

    #[test]
    fn parse_row_ref_into_rejects_amount_without_digits() {
        let malformed_rows: [&[u8]; 3] = [b"deposit,1,2,.", b"deposit,1,2,..", b"deposit,1,2,...."];
        for bytes in malformed_rows {
            let row_ref = RowRef {
                start: 0,
                end: bytes.len(),
                client: 0,
            };
            let mut record = blank_record();

            let err = parse_row_ref_into(bytes, &row_ref, &mut record).expect_err("must fail");
            assert_eq!(err.to_string(), "invalid amount");
        }
    }

    #[test]
    fn parse_row_ref_into_rejects_mismatched_quotes() {
        let bytes = b"deposit,\"1,2,3.0";
        let row_ref = RowRef {
            start: 0,
            end: bytes.len(),
            client: 0,
        };
        let mut record = blank_record();

        let err = parse_row_ref_into(bytes, &row_ref, &mut record).expect_err("must fail");
        assert_eq!(err.to_string(), "mismatched quotes");
    }

    #[test]
    fn parse_u16_ascii_rejects_overflow() {
        assert_eq!(parse_u16_ascii(b"65535"), Some(65535));
        assert_eq!(parse_u16_ascii(b"65536"), None);
    }

    #[test]
    fn trim_ascii_trims_both_ends() {
        assert_eq!(trim_ascii(b"  abc\t"), b"abc");
        assert_eq!(trim_ascii(b"\n\r"), b"");
    }
}
