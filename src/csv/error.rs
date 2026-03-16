use std::fmt::{self, Display, Formatter};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CsvError {
    InvalidRowReferenceBounds,
    MissingRequiredFields,
    TooManyFields,
    InvalidClient,
    InvalidTx,
    MismatchedQuotes,
    InvalidType,
    InvalidAmount,
}

impl Display for CsvError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidRowReferenceBounds => "invalid row reference bounds",
            Self::MissingRequiredFields => "missing required fields",
            Self::TooManyFields => "too many fields",
            Self::InvalidClient => "invalid client",
            Self::InvalidTx => "invalid tx",
            Self::MismatchedQuotes => "mismatched quotes",
            Self::InvalidType => "invalid type",
            Self::InvalidAmount => "invalid amount",
        };
        f.write_str(message)
    }
}

impl std::error::Error for CsvError {}
