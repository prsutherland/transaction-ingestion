//! CSV ingestion primitives used by the router pipeline.
//!
//! Why these pieces are split:
//! - `scanner` finds row boundaries and routing keys quickly.
//! - `parser` performs full field validation only on rows a worker consumes.
//! - `row` stores compact row references for cross-thread handoff.
pub mod error;
pub mod parser;
pub mod row;
pub mod scanner;
