use rust_decimal::Decimal;

/// Canonical transaction kinds accepted by the ingestion engine.
///
/// The parser collapses textual CSV values into this enum early so later
/// stages can branch on a compact representation rather than repeatedly
/// handling strings.
#[derive(Debug, PartialEq)]
pub enum TransactionType {
    Deposit,
    Withdrawal,
    Dispute,
    Resolve,
    Chargeback,
}

/// Parsed transaction payload shared between parser and engine.
///
/// This is mutable because workers parse rows in a tight loop and overwrite a
/// single buffer to reduce per-row allocations.
///
/// Assumption: `amount` is `None` for lifecycle operations that do not carry
/// money values (aka disputes/resolves/chargebacks).
pub struct TransactionRecord {
    pub client: u16,
    pub tx: u32,
    pub tx_type: TransactionType,
    pub amount: Option<Decimal>,
}
