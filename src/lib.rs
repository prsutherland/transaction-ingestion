//! Transaction ingestion library entry points.
//!
//! The crate separates parsing/routing from account mutation so ingestion can stay
//! throughput-oriented while the accounting rules remain centralized and testable.
pub mod account;
pub mod csv;
pub mod engine;
pub mod error;
pub mod router;
pub mod transaction;

use std::{env, error::Error, path::PathBuf};

/// Resolve the input CSV path from CLI args.
///
/// Why this exists: keeping argument parsing in the library allows benchmarks and
/// integration tests to reuse the same path-resolution behavior as `main`.
///
/// Assumption: the first non-program argument is the input path.
pub fn input_path() -> Result<PathBuf, Box<dyn Error>> {
    let mut args = env::args().skip(1);
    if let Some(path) = args.next() {
        return Ok(PathBuf::from(path));
    }
    Err("no input path provided".into())
}
