use crossbeam_channel::{Receiver, Sender, TryRecvError, bounded};
use memmap2::{Advice, MmapOptions};
use rtrb::{Consumer, Producer, PushError, RingBuffer};
use std::{error::Error, fs::File, hint, io::BufRead, mem, path::Path, thread};

use crate::{
    csv::{parser::parse_row_ref_into, row::RowBatch, scanner::RoutedRowScanner},
    engine::Engine,
    transaction::{TransactionRecord, TransactionType},
};

const ROUTER_QUEUE_DEPTH: usize = 64;
type WorkItem = Option<Box<RowBatch>>;

pub fn run(path: &Path, workers: usize) -> Result<(), Box<dyn Error>> {
    run_path_inner(path, workers as u16, true)
}

pub fn run_path_without_output(path: &Path, workers: usize) -> Result<(), Box<dyn Error>> {
    run_path_inner(path, workers as u16, false)
}

pub fn run_reader_without_output<R: BufRead>(
    reader: R,
    workers: usize,
) -> Result<(), Box<dyn Error>> {
    run_reader_inner(reader, workers as u16, false)
}

pub fn run_bytes_without_output(bytes: &[u8], workers: usize) -> Result<(), Box<dyn Error>> {
    run_slice_inner(bytes, workers as u16, false)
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
    run_slice_inner(raw.as_slice(), workers, write_output)
}

fn run_path_inner(path: &Path, workers: u16, write_output: bool) -> Result<(), Box<dyn Error>> {
    assert!(workers > 0);
    let file = File::open(path)?;
    let map = unsafe { MmapOptions::new().map(&file)? };
    let _ = map.advise(Advice::Sequential);
    let _ = map.advise(Advice::WillNeed);
    run_slice_inner(map.as_ref(), workers, write_output)
}

fn run_slice_inner(raw: &[u8], workers: u16, write_output: bool) -> Result<(), Box<dyn Error>> {
    let mut work_txs: Vec<Producer<WorkItem>> = Vec::with_capacity(workers as usize);
    let mut work_rxs: Vec<Consumer<WorkItem>> = Vec::with_capacity(workers as usize);
    let (recycle_tx, recycle_rx) =
        bounded::<Box<RowBatch>>(workers as usize * (ROUTER_QUEUE_DEPTH + 2));

    if !workers.is_power_of_two() {
        return Err("workers must be a power of two".into());
    }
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
