use std::fmt::{self, Display, Formatter};

/// Domain-level failures emitted by account and engine policy checks.
///
/// These variants intentionally encode business rule violations (not
/// I/O/parsing faults) so callers can distinguish malformed input from
/// rejected operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineError {
    NegativeAmount,
    AccountLocked,
    DuplicateTransaction,
    InsufficientFunds,
    AlreadyDisputed,
    NotDisputed,
    AlreadyChargedBack,
    NotDeposit,
    TransactionNotFound,
    AmountRequired,
}

impl Display for EngineError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::NegativeAmount => "amount cannot be negative",
            Self::AccountLocked => "account is locked",
            Self::DuplicateTransaction => "transaction already exists",
            Self::InsufficientFunds => "insufficient funds",
            Self::AlreadyDisputed => "transaction already disputed",
            Self::NotDisputed => "transaction not disputed",
            Self::AlreadyChargedBack => "transaction already charged back",
            Self::NotDeposit => "transaction is not a deposit",
            Self::TransactionNotFound => "transaction not found",
            Self::AmountRequired => "amount is required",
        };
        f.write_str(message)
    }
}

impl std::error::Error for EngineError {}
