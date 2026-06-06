//! # latency_percentiles
//!
//! Per-operation latency distribution using HDR Histogram.
//!
//! A single histogram accumulates across all Criterion samples per payload size
//! and prints once at the end. Uses `iter_custom` so store creation and warmup
//! are outside the timed region, and each iteration uses a fresh store to
//! prevent indefinite /dev/shm accumulation.
//!
//! Percentiles reported: p50, p90, p99, p99.9, max, stddev
//!
//! Run:
//!   cargo bench --bench latency_percentiles

use criterion::{criterion_group, criterion_main, Criterion};
use hdrhistogram::Histogram;
use stable_fragmented_buffer::{Config, OverflowHandle, PinnedBlobStore, SharedBackend};
use std::sync::Arc;
use std::time::{Duration, Instant};

const CHUNK_SIZE: usize = 32 * 1024 * 1024;
const WARMUP_OPS: usize = 1_000;
const SAMPLE_OPS: usize = 10_000;

fn ns(tag: &str) -> String {
    format!("lp_{}", tag)
}

fn cleanup(namespace: &str) {
    SharedBackend::cleanup_namespace(namespace).ok();
}

fn new_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 10_000_000_000, 3).expect("histogram init failed")
}

fn print_histogram(label: &str, hist: &Histogram<u64>) {
    println!(
        "  {:<30} p50={:>7.1}µs  p90={:>7.1}µs  p99={:>7.1}µs  p99.9={:>7.1}µs  max={:>7.1}µs  stddev={:.1}µs",
        label,
        hist.value_at_quantile(0.500) as f64 / 1_000.0,
        hist.value_at_quantile(0.900) as f64 / 1_000.0,
        hist.value_at_quantile(0.990) as f64 / 1_000.0,
        hist.value_at_quantile(0.999) as f64 / 1_000.0,
        hist.max() as f64 / 1_000.0,
        hist.stdev() / 1_000.0,
    );
}

// ── append_shared latency ─────────────────────────────────────────────────

fn latency_append_shared(c: &mut Criterion) {
    let payload_sizes = [64usize, 4_096, 65_536];
    let mut group = c.benchmark_group("latency/append_shared");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(15));

    for &size in &payload_sizes {
        let data = vec![0xABu8; size];
        let mut hist = new_histogram();

        group.bench_function(format!("{}B", size), |b| {
            b.iter_custom(|iters| {
                let namespace = ns(&format!("app_{}", size));
                cleanup(&namespace);
                let store = Arc::new(
                    PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed"),
                );

                for _ in 0..WARMUP_OPS {
                    let _ = store.append_shared(&data).unwrap();
                }

                let mut total = Duration::ZERO;
                let ops = iters.min(SAMPLE_OPS as u64);
                for _ in 0..ops {
                    let t0 = Instant::now();
                    let h = store.append_shared(&data).unwrap();
                    let elapsed = t0.elapsed();
                    total += elapsed;
                    criterion::black_box(h);
                    hist.record(elapsed.as_nanos().min(10_000_000_000) as u64).unwrap();
                }

                drop(store);
                cleanup(&namespace);
                total
            });
        });

        println!();
        print_histogram(&format!("append_shared ({}B)", size), &hist);
    }

    group.finish();
}

// ── resolve latency ───────────────────────────────────────────────────────

fn latency_resolve(c: &mut Criterion) {
    let payload_sizes = [64usize, 4_096, 65_536];
    let mut group = c.benchmark_group("latency/resolve");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(10));

    for &size in &payload_sizes {
        let data = vec![0xBBu8; size];
        let mut hist = new_histogram();

        group.bench_function(format!("{}B_hot", size), |b| {
            b.iter_custom(|iters| {
                let namespace = ns(&format!("res_{}", size));
                cleanup(&namespace);
                let store = Arc::new(
                    PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed"),
                );

                let handle: OverflowHandle = store.append_shared(&data).unwrap();

                for _ in 0..WARMUP_OPS {
                    let _ = store.resolve(&handle);
                }

                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let t0 = Instant::now();
                    let r = store.resolve(&handle);
                    let elapsed = t0.elapsed();
                    total += elapsed;
                    criterion::black_box(r);
                    hist.record(elapsed.as_nanos().min(10_000_000_000) as u64).unwrap();
                }

                drop(store);
                cleanup(&namespace);
                total
            });
        });

        println!();
        print_histogram(&format!("resolve ({}B, hot)", size), &hist);
    }

    group.finish();
}

// ── acknowledge latency ───────────────────────────────────────────────────

fn latency_acknowledge(c: &mut Criterion) {
    let data = vec![0u8; 4_096];
    let mut group = c.benchmark_group("latency/acknowledge_shared");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(10));

    let mut hist = new_histogram();

    group.bench_function("4KB", |b| {
        b.iter_custom(|iters| {
            let namespace = ns("ack");
            cleanup(&namespace);
            let store = Arc::new(
                PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                    .expect("new_shared failed"),
            );

            // Cap pre-allocation to prevent runaway /dev/shm usage when Criterion
            // passes large iters for fast ops like ack (nanosecond-class latency).
            let n = (iters.min(10_000) + WARMUP_OPS as u64) as usize;
            let handles: Vec<OverflowHandle> = (0..n)
                .map(|_| store.append_shared(&data).unwrap())
                .collect();

            for h in handles.iter().take(WARMUP_OPS) {
                let _ = store.acknowledge_shared(h);
            }

            let mut total = Duration::ZERO;
            for h in handles.iter().skip(WARMUP_OPS) {
                let t0 = Instant::now();
                let r = store.acknowledge_shared(h);
                let elapsed = t0.elapsed();
                total += elapsed;
                criterion::black_box(r);
                hist.record(elapsed.as_nanos().min(10_000_000_000) as u64).unwrap();
            }

            drop(store);
            cleanup(&namespace);
            total
        });
    });

    println!();
    print_histogram("acknowledge_shared (4KB)", &hist);
    group.finish();
}

// ── end-to-end round-trip: append → resolve ───────────────────────────────

fn latency_roundtrip(c: &mut Criterion) {
    let data = vec![0xCCu8; 4_096];
    let mut group = c.benchmark_group("latency/roundtrip_append_resolve");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(15));

    let mut hist = new_histogram();

    group.bench_function("4KB", |b| {
        b.iter_custom(|iters| {
            let namespace = ns("rtt");
            cleanup(&namespace);
            let store = Arc::new(
                PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                    .expect("new_shared failed"),
            );

            for _ in 0..WARMUP_OPS {
                let h = store.append_shared(&data).unwrap();
                let _ = store.resolve(&h);
            }

            let mut total = Duration::ZERO;
            let ops = iters.min(SAMPLE_OPS as u64);
            for _ in 0..ops {
                let t0 = Instant::now();
                let handle = store.append_shared(&data).unwrap();
                let result = store.resolve(&handle);
                let elapsed = t0.elapsed();
                total += elapsed;
                criterion::black_box((handle, result));
                hist.record(elapsed.as_nanos().min(10_000_000_000) as u64).unwrap();
            }

            drop(store);
            cleanup(&namespace);
            total
        });
    });

    println!();
    print_histogram("roundtrip append+resolve (4KB)", &hist);
    group.finish();
}

criterion_group!(
    benches,
    latency_append_shared,
    latency_resolve,
    latency_acknowledge,
    latency_roundtrip,
);
criterion_main!(benches);
