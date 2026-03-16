use std::{
    fs::File,
    io::{BufReader, Read, Write},
    path::PathBuf,
};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use memmap2::{Advice, MmapOptions};
use transaction_ingestion::csv::scanner::RoutedRowScanner;

fn build_csv_input(iterations: u32) -> Vec<u8> {
    let mut csv_input = String::from("type,client,tx,amount\n");
    for i in 0..iterations {
        let deposit_tx_id = (i * 2) + 1;
        csv_input.push_str(&format!("deposit,1,{deposit_tx_id},1.0000\n"));
        csv_input.push_str(&format!("withdrawal,1,{},0.1000\n", deposit_tx_id + 1));
    }
    csv_input.into_bytes()
}

fn write_bench_file(iterations: u32) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "transaction-ingestion-file-load-bench-{iterations}.csv"
    ));
    let bytes = build_csv_input(iterations);
    let mut file = File::create(&path).expect("failed to create benchmark CSV");
    file.write_all(&bytes)
        .expect("failed to write benchmark CSV");
    path
}

#[inline]
fn scan_bytes(bytes: &[u8]) -> usize {
    let mut scanner = RoutedRowScanner::new(bytes);
    let mut total = 0usize;
    while scanner
        .next_routed_row(1)
        .expect("failed to scan row")
        .is_some()
    {
        total += 1;
    }
    total
}

fn load_and_scan_read_to_end(path: &PathBuf) -> usize {
    let file = File::open(path).expect("failed to open benchmark file");
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut raw = Vec::new();
    reader
        .read_to_end(&mut raw)
        .expect("failed to read benchmark file");
    scan_bytes(&raw)
}

fn load_and_scan_mmap(path: &PathBuf) -> usize {
    let file = File::open(path).expect("failed to open benchmark file");
    let map = unsafe {
        MmapOptions::new()
            .map(&file)
            .expect("failed to mmap benchmark file")
    };
    let _ = map.advise(Advice::Sequential);
    let _ = map.advise(Advice::WillNeed);
    scan_bytes(map.as_ref())
}

fn bench_file_load_and_scan(c: &mut Criterion) {
    let mut group = c.benchmark_group("file_load_and_scan_throughput");
    let iterations = 100_000u32;
    group.throughput(Throughput::Elements((iterations * 2) as u64));
    let path = write_bench_file(iterations);

    group.bench_with_input(
        BenchmarkId::new("read_to_end_and_scan", iterations),
        &iterations,
        |b, _| {
            b.iter(|| load_and_scan_read_to_end(&path));
        },
    );

    group.bench_with_input(
        BenchmarkId::new("mmap_madvise_and_scan", iterations),
        &iterations,
        |b, _| {
            b.iter(|| load_and_scan_mmap(&path));
        },
    );

    group.finish();
}

criterion_group!(benches, bench_file_load_and_scan);
criterion_main!(benches);
