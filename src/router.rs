use crossbeam_channel::{Receiver, Sender, TryRecvError, bounded};
use memmap2::{Advice, MmapOptions};
use rtrb::{Consumer, Producer, PushError, RingBuffer};
use std::{error::Error, fs::File, hint, io::BufRead, mem, path::Path, thread};

use crate::{
    csv::{parser::parse_row_ref_into, row::RowBatch, scanner::RoutedRowScanner},
    engine::Engine,
    transaction::{TransactionRecord, TransactionType},
};

/// Capacity of per-worker lock-free queues between router and workers.
///
/// Assumption: this depth is large enough to smooth short bursts without adding
/// excessive memory footprint per worker.
const ROUTER_QUEUE_DEPTH: usize = 64;
type WorkItem = Option<Box<RowBatch>>;

/// Run ingestion from a file path and print account output to stdout.
///
/// Why this API exists: it is the CLI-facing path that combines mmap-based input
/// and CSV emission in one call.
pub fn run(path: &Path, workers: usize) -> Result<(), Box<dyn Error>> {
    run_path_inner(path, validated_worker_count(workers)?, true)
}

/// Run ingestion from a file path without writing output.
///
/// This is used by benchmarks to isolate ingest/compute cost from stdout overhead.
pub fn run_path_without_output(path: &Path, workers: usize) -> Result<(), Box<dyn Error>> {
    run_path_inner(path, validated_worker_count(workers)?, false)
}

/// Run ingestion from any buffered reader without writing output.
///
/// Why reader support matters: tests can feed in-memory fixtures and exercise the
/// same pipeline without filesystem dependencies.
pub fn run_reader_without_output<R: BufRead>(
    reader: R,
    workers: usize,
) -> Result<(), Box<dyn Error>> {
    run_reader_inner(reader, validated_worker_count(workers)?, false)
}

/// Run ingestion from a raw byte slice without writing output.
///
/// This is the lowest-overhead entry point for microbenchmarks.
pub fn run_bytes_without_output(bytes: &[u8], workers: usize) -> Result<(), Box<dyn Error>> {
    run_slice_inner(bytes, validated_worker_count(workers)?, false)
}

fn validated_worker_count(workers: usize) -> Result<u16, Box<dyn Error>> {
    // Routing uses a bitmask (`client & (workers - 1)`), so worker count must be
    // a power-of-two to keep distribution correct and lock-free.
    let workers = u16::try_from(workers).map_err(|_| "worker count exceeds u16 range")?;
    if !workers.is_power_of_two() {
        return Err("workers must be a non-zero power of two".into());
    }
    Ok(workers)
}

fn run_reader_inner<R: BufRead>(
    reader: R,
    workers: u16,
    write_output: bool,
) -> Result<(), Box<dyn Error>> {
    let mut raw = Vec::with_capacity(1 << 20);
    let mut reader = reader;
    reader.read_to_end(&mut raw)?;
    run_slice_inner(raw.as_slice(), workers, write_output)
}

fn run_path_inner(path: &Path, workers: u16, write_output: bool) -> Result<(), Box<dyn Error>> {
    let file = File::open(path)?;
    // SAFETY: file is opened read-only and the mapping lives for the duration of this function
    let map = unsafe { MmapOptions::new().map(&file)? };
    let _ = map.advise(Advice::Sequential);
    let _ = map.advise(Advice::WillNeed);
    run_slice_inner(map.as_ref(), workers, write_output)
}

fn run_slice_inner(raw: &[u8], workers: u16, write_output: bool) -> Result<(), Box<dyn Error>> {
    debug_assert!(workers > 0 && workers.is_power_of_two());

    let mut work_txs: Vec<Producer<WorkItem>> = Vec::with_capacity(workers as usize);
    let mut work_rxs: Vec<Consumer<WorkItem>> = Vec::with_capacity(workers as usize);
    let (recycle_tx, recycle_rx) =
        bounded::<Box<RowBatch>>(workers as usize * (ROUTER_QUEUE_DEPTH + 2));
    let worker_mask = workers - 1;
    for _ in 0..workers {
        let (work_tx, work_rx) = RingBuffer::<WorkItem>::new(ROUTER_QUEUE_DEPTH);
        work_txs.push(work_tx);
        work_rxs.push(work_rx);
    }

    thread::scope(|scope| {
        let shared = raw;
        let mut handles = Vec::with_capacity(workers as usize);
        for work_rx in work_rxs {
            let worker_recycle_tx = recycle_tx.clone();
            let handle = scope.spawn(move || worker_loop(shared, work_rx, worker_recycle_tx));
            handles.push(handle);
        }
        drop(recycle_tx);

        let mut scanner = RoutedRowScanner::new(shared);
        let mut batches: Vec<Box<RowBatch>> = (0..workers)
            .map(|_| take_recycled_or_new(&recycle_rx))
            .collect();
        loop {
            let routed = scanner.next_routed_row(worker_mask);
            match routed {
                Ok(Some((worker_idx, row_ref))) => {
                    let batch = &mut batches[worker_idx];
                    batch.push(row_ref);
                    if batch.is_full() {
                        let full_batch = mem::replace(batch, take_recycled_or_new(&recycle_rx));
                        push_work_item(&mut work_txs[worker_idx], Some(full_batch));
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    // Policy: malformed rows are logged and skipped so one bad record
                    // does not terminate the whole ingestion stream.
                    eprintln!("error reading/parsing transaction stream: {}", e);
                }
            }
        }

        for (worker_idx, batch) in batches.iter_mut().enumerate() {
            if !batch.is_empty() {
                let tail_batch = mem::replace(batch, take_recycled_or_new(&recycle_rx));
                push_work_item(&mut work_txs[worker_idx], Some(tail_batch));
            }
        }
        for tx in &mut work_txs {
            push_work_item(tx, None);
        }
        drop(work_txs);

        if write_output {
            println!("client,available,held,total,locked");
            for handle in handles {
                let engine = handle.join().expect("worker thread panicked");
                engine.to_csv(&mut std::io::stdout())?;
            }
        } else {
            for handle in handles {
                let _ = handle.join().expect("worker thread panicked");
            }
        }

        Ok::<(), Box<dyn Error>>(())
    })?;

    Ok(())
}

#[inline]
fn worker_loop(
    bytes: &[u8],
    mut work_rx: Consumer<WorkItem>,
    recycle_tx: Sender<Box<RowBatch>>,
) -> Engine {
    let mut engine = Engine::new();
    // Reuse one transaction buffer per worker to avoid per-row allocations.
    let mut record = TransactionRecord {
        client: 0,
        tx: 0,
        tx_type: TransactionType::Deposit,
        amount: None,
    };

    loop {
        match work_rx.pop() {
            Ok(Some(mut batch)) => {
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

                batch.clear();
                if recycle_tx.send(batch).is_err() {
                    break;
                }
            }
            Ok(None) => break,
            Err(_) => {
                hint::spin_loop();
            }
        }
    }

    engine
}

#[inline]
fn take_recycled_or_new(recycle_rx: &Receiver<Box<RowBatch>>) -> Box<RowBatch> {
    match recycle_rx.try_recv() {
        Ok(batch) => batch,
        Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => Box::new(RowBatch::new()),
    }
}

#[inline]
fn push_work_item(tx: &mut Producer<WorkItem>, mut item: WorkItem) {
    loop {
        match tx.push(item) {
            Ok(()) => break,
            Err(PushError::Full(returned)) => {
                item = returned;
                hint::spin_loop();
            }
        }
    }
}
