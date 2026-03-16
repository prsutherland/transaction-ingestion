use rust_decimal::Decimal;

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
