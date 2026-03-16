use rust_decimal::Decimal;
use smallvec::SmallVec;
use std::error::Error;

use crate::{
    csv::row::RowRef,
    transaction::{TransactionRecord, TransactionType},
};

#[inline]
pub fn parse_row_ref_into(
    bytes: &[u8],
    row_ref: RowRef,
    record: &mut TransactionRecord,
) -> Result<(), Box<dyn Error>> {
    let row = row_ref.as_slice(bytes)?;
    let mut beginning_quotes: SmallVec<[isize; 8]> = smallvec![-1];
    let mut ending_quotes: SmallVec<[usize; 8]> = smallvec![];

    collect_field_bounds(row, &mut beginning_quotes, &mut ending_quotes)?;

    if beginning_quotes.len() < 3 {
        return Err("missing required fields".into());
    } else if beginning_quotes.len() > 4 {
        return Err("too many fields".into());
    }

    let mut quotes = beginning_quotes
        .iter()
        .zip(ending_quotes.iter())
        .map(|(start, end)| trim_ascii(&row[(*start + 1) as usize..*end]));
    let tx_type_field = quotes.next().unwrap();

    record.client = parse_u16_ascii(quotes.next().unwrap()).ok_or("invalid client")?;
    record.tx_type = parse_tx_type(tx_type_field)?;
    record.tx = parse_u32_ascii(quotes.next().unwrap()).ok_or("invalid tx")?;
    record.amount = parse_amount(quotes.next().unwrap_or(b""))?;

    Ok(())
}

// #[inline]
// fn finalize_row_for_thread_into(
//     row: &[u8],
//     workers: u16,
//     thread_idx: u16,
//     record: &mut TransactionRecord,
//     beginning_quotes: &mut SmallVec<[isize; 8]>,
//     ending_quotes: &mut SmallVec<[usize; 8]>,
// ) -> Result<bool, Box<dyn Error>> {
//     collect_field_bounds(row, beginning_quotes, ending_quotes)?;
//     if beginning_quotes.len() < 3 {
//         return Err("missing required fields".into());
//     } else if beginning_quotes.len() > 4 {
//         return Err("too many fields".into());
//     }

//     let mut quotes = beginning_quotes
//         .iter()
//         .zip(ending_quotes.iter())
//         .map(|(start, end)| trim_ascii(&row[(*start + 1) as usize..*end]));
//     let tx_type_field = quotes.next().unwrap();

//     record.client = parse_u16_ascii(quotes.next().unwrap()).ok_or("invalid client")?;
//     if record.client % workers != thread_idx {
//         return Ok(false);
//     }

//     record.tx_type = parse_tx_type(tx_type_field)?;
//     record.tx = parse_u32_ascii(quotes.next().unwrap()).ok_or("invalid tx")?;
//     record.amount = parse_amount(quotes.next().unwrap_or(b""))?;

//     Ok(true)
// }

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

#[inline]
fn parse_tx_type(bytes: &[u8]) -> Result<TransactionType, Box<dyn Error>> {
    if bytes.len() < 2 {
        return Err("invalid type".into());
    }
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
            }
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
