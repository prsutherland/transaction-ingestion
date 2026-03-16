use std::error::Error;
use transaction_ingestion::{input_path, router};

fn main() -> Result<(), Box<dyn Error>> {
    let path = input_path()?;
    router::run(path.as_path(), 4)?;
    Ok(())
}
