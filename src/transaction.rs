use rust_decimal::Decimal;

#[derive(Debug, PartialEq)]
pub enum TransactionType {
    Deposit,
    Withdrawal,
    Dispute,
    Resolve,
    Chargeback,
    HeaderRow,
}

pub struct TransactionRecord {
    pub client: u16,
    pub tx: u32,
    pub tx_type: TransactionType,
    pub amount: Option<Decimal>,
}
