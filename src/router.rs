use crossbeam_channel::{Receiver, Sender, bounded};
use std::{
    error::Error,
    fs::File,
    io::{self, BufRead, BufReader},
    mem,
    path::Path,
    thread,
};

use crate::csv::parser::parse_row_ref_into;
use crate::csv::row::{ROUTER_BATCH_SIZE, RowBatch};
use crate::csv::scanner::RoutedRowScanner;
use crate::engine::Engine;
use crate::transaction::{TransactionRecord, TransactionType};

pub fn run(path: &Path, workers: usize) -> Result<(), Box<dyn Error>> {
    assert!(workers > 0);
    let file = File::open(path)?;
    let reader = BufReader::with_capacity(1 << 20, file);
    run_reader_inner(reader, workers as u16, true)
}

pub fn run_reader_without_output<R: BufRead>(
    reader: R,
    workers: usize,
) -> Result<(), Box<dyn Error>> {
    run_reader_inner(reader, workers as u16, false)
}

fn run_reader_inner<R: BufRead>(
    reader: R,
    workers: u16,
    write_output: bool,
) -> Result<(), Box<dyn Error>> {
    assert!(workers > 0);
    let mut raw = Vec::with_capacity(1 << 20);
    let mut reader = reader;
    reader.read_to_end(&mut raw)?;
    run_bytes_inner(raw, workers, write_output)
}

fn run_bytes_inner(raw: Vec<u8>, workers: u16, write_output: bool) -> Result<(), Box<dyn Error>> {
    let (done_tx, done_rx) = bounded::<()>(workers as usize);
    let mut dump_txs: Vec<Sender<()>> = Vec::with_capacity(workers as usize);
    let mut work_txs: Vec<Sender<RowBatch>> = Vec::with_capacity(workers as usize);
    let mut work_rxs: Vec<Receiver<RowBatch>> = Vec::with_capacity(workers as usize);
    for _ in 0..workers {
        // Used in SPSC mode (single parser producer / single worker consumer).
        let (work_tx, work_rx) = bounded::<RowBatch>(ROUTER_BATCH_SIZE);
        work_txs.push(work_tx);
        work_rxs.push(work_rx);
    }

    thread::scope(|scope| {
        let shared = raw.as_slice();
        for work_rx in work_rxs {
            let worker_done_tx = done_tx.clone();
            let (dump_tx, dump_rx) = bounded::<()>(1);
            dump_txs.push(dump_tx);
            scope
                .spawn(move || worker_loop(shared, work_rx, write_output, worker_done_tx, dump_rx));
        }
        drop(done_tx);

        let mut scanner = RoutedRowScanner::new(shared);
        let mut batches: Vec<RowBatch> = vec![RowBatch::new(); workers as usize];
        loop {
            let routed = scanner.next_routed_row(workers);
            match routed {
                Ok(Some((worker_idx, row_ref))) => {
                    let batch = &mut batches[worker_idx];
                    batch.push(row_ref);
                    if batch.is_full() {
                        let full_batch = mem::take(batch);
                        work_txs[worker_idx]
                            .send(full_batch)
                            .expect("worker hung up before ingest completion");
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    eprintln!("error reading/parsing transaction stream: {}", e);
                }
            }
        }

        for (worker_idx, batch) in batches.iter_mut().enumerate() {
            if !batch.is_empty() {
                let tail_batch = mem::take(batch);
                work_txs[worker_idx]
                    .send(tail_batch)
                    .expect("worker hung up before ingest completion");
            }
        }
        drop(work_txs);

        for _ in 0..workers {
            done_rx.recv().expect("worker hung up before completion");
        }

        if write_output {
            println!("client,available,held,total,locked");
        }

        for tx in dump_txs {
            tx.send(()).expect("worker hung up before dump signal");
        }

        Ok::<(), Box<dyn Error>>(())
    })?;

    Ok(())
}

#[inline]
fn worker_loop(
    bytes: &[u8],
    work_rx: Receiver<RowBatch>,
    write_output: bool,
    done_tx: Sender<()>,
    dump_rx: Receiver<()>,
) {
    let mut engine = Engine::new();
    let mut record = TransactionRecord {
        client: 0,
        tx: 0,
        tx_type: TransactionType::Deposit,
        amount: None,
    };

    for batch in work_rx {
        for row_ref in batch.iter() {
            if let Err(e) = parse_row_ref_into(bytes, row_ref, &mut record) {
                eprintln!("error parsing routed transaction row: {}", e);
                continue;
            }

            if let Err(e) = engine.process_transaction(&record) {
                eprintln!(
                    "error processing account={} transaction={}: {}",
                    record.client, record.tx, e
                );
            }
        }
    }

    done_tx
        .send(())
        .expect("controller hung up before completion");
    dump_rx
        .recv()
        .expect("controller hung up before dump signal");

    if write_output {
        engine.to_csv(&mut io::stdout()).unwrap();
    }
}
