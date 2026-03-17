# transaction-ingestion

Streaming transaction ingestion engine for deposits, withdrawals, disputes,
resolves, and chargebacks.

## What It Does

- Ingests CSV transactions from a file path.
- Applies account mutations in arrival order.
- Supports dispute lifecycle transitions on deposit transactions.
- Emits final account balances as CSV:
  - `client`
  - `available`
  - `held`
  - `total`
  - `locked`

## Running

```bash
cargo run -- path/to/input.csv
```

## Testing And Benchmarks

```bash
cargo test
cargo bench
```

Integration tests use fixtures from `test_inputs`.

## Architectural Decisions

### 0) Work is divided between a reader thread and N worker threads

- The transactions are routed to individual worker threads based on the modulo
of the client id.
- To avoid overhead, CSV rows are sent to worker threads in batches
- A ring buffer and worker thread spin locks are used to reduce multi-threaded
  coordination costs

### 1) Parse Fast Path For Hot Loop

The runtime path in `router` uses `RoutedRowScanner::next_routed_row` over
`csv::ByteRecord` instead of serde-per-row decode.

Why:
- Ingest throughput is dominated by parse + apply.
- Hand-rolled parsing reduces per-row overhead and improves benchmarked
  throughput in this codebase.
- Minimal parsing can be done in the CSV reader thread and full parse can be
  delegated to the worker threads.


### 2) Ledger + State Model Per Account

Each account keeps:
- aggregate balances (`available`, `held`, `locked`)
- a per-transaction ledger (`transactions`) with dispute state

Why:
- Disputes are keyed to historical transactions, so aggregate balances alone
  are insufficient.
- Storing transaction-level state makes dispute/resolve/chargeback transitions
  explicit and auditable.
- Withdrawals are not disputable, but need to be kept to flag duplicate
  transactions.

### 3) Exact Decimal Arithmetic

`rust_decimal` is used for all money values.

Why:
- Binary floating-point is unsafe for financial reconciliation.
- Decimal arithmetic preserves expected financial precision and reporting
  consistency.
- Using integers multiplied by 10_000 does not offer a meaningful speedup.

### 4) Fail-Open Ingestion

Invalid input rows are logged to `stderr` and skipped; ingestion continues.

Why:
- Batch financial feeds often contain a minority of malformed lines.
- Stopping on first bad record increases operational risk and replay cost for
  otherwise valid batches.

### 5) Anti-Ghost Account Creation

`Engine::process_transaction` lazily creates accounts, but removes newly
created accounts if the first operation fails.

Why:
- Prevents empty/phantom accounts from appearing in output due to invalid
  dispute/resolve/chargeback events.
- Keeps outputs semantically aligned with successful account activity.

## Design Assumptions And Invariants

- Transaction ids (`tx`) are unique per account across all transaction kinds.
- Dispute/resolve/chargeback only apply to deposit transactions.
- A locked account rejects new deposits/withdrawals.
- Dispute lifecycle operations are still allowed on locked accounts so
  historical cases can be finalized.
- Transaction type parsing uses only the first two letters for throughput 
  (`de`, `wi`, `di`, `re`, `ch`, `ty`).
  - Any extra suffix after the first two letters is ignored for type dispatch.
  - Example: `deposit_extra` is treated as `deposit`.
  - Rows whose first field begins with `ty` are treated as header rows and
    skipped.
- Column headers and column order are fixed to "type, client, tx, amount"
- Output row order is not guaranteed (accounts are stored in a `HashMap`).
- Withdrawls and deposits with a zero amount are allowed.

## Project Layout

- `src/main.rs`: CLI entrypoint
- `src/router.rs`: Manages worker threads and does initial read of CSV
- `src/engine.rs`: transaction dispatch and account registry
- `src/account.rs`: account state machine and dispute lifecycle
- `src/transaction.rs`: transaction model and parsing
- `src/error.rs`: Domain-level errors.
- `src/csv/parser.rs`: Read a transaction from a CSV row
- `src/csv/scanner.rs`: Determine rows and corresponding client ids
- `src/csv/row.rs`: Lightweight "slice" information to pass from reader to
  worker threads.
- `src/csv/error.rs`: Parsing related errors.
- `tests/main_all_inputs.rs`: binary-level integration tests
- `benches/`: Criterion throughput benchmarks
- `benches/upper_bound_bench.rs`: Shows theoretical maximum performance

## Future Considerations

### Online / streaming

To convert from file reading to reading from TCP a few minor changes need to
be made.

- Remove spin lock - this will slow down throughput but will avoid burning CPU
  while waiting for data
- Convert `crate::router::run_reader_without_output` to operate on chunks
  instead of `read_to_end`
- If handling multiple streams, collect chunks into a single sequence and
  handle acceptable windows to determine ordering between streams for the same
  account.

### Memory usage vs persistance

To avoid holding all transactions in memory, the internals of `Engine` can
be replaced with database queries. This is largely why most transaction
handling tests are on `Engine` and not `Account`.

I prototyped this with in memory DuckDB and found performance dropped to
~600 rows/second. An OLAP database was likely the wrong choice and an OLTP
database would be more performant.

A more performant approach would likely be to organize multiple servers in a
ring and all incoming transactions are routed to the right nodes. Each node
would agressively cache what it could in RAM in the existing `Engine` data
structure. Only when a dispute/resolve/chargeback occurs would it query on
disk data.
