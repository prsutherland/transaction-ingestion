use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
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

fn bench_csv_scanner_throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("csv_scanner_throughput");
    let iterations = 100_000u32;
    group.throughput(Throughput::Elements((iterations * 2) as u64));

    let csv_input = build_csv_input(iterations);

    group.bench_with_input(
        BenchmarkId::new("scanner_only", iterations),
        &iterations,
        |b, _| {
            b.iter(|| {
                let mut scanner = RoutedRowScanner::new(&csv_input);
                let mut total = 0;
                while scanner
                    .next_routed_row(1)
                    .expect("failed to scan row")
                    .is_some()
                {
                    total += 1;
                }
                black_box(total)
            });
        },
    );

    group.finish();
}

criterion_group!(benches, bench_csv_scanner_throughput);
criterion_main!(benches);
