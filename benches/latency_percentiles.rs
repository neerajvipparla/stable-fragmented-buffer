//! # latency_percentiles
//!
//! Per-operation latency distribution using HDR Histogram.
//!
//! A single histogram accumulates across all Criterion samples per payload size
//! and prints once at the end. Uses `iter_custom` with chunk recycling so that:
//!   1. All `iters` requested by Criterion are actually run (no capping).
//!   2. `/dev/shm` stays bounded at ~1 chunk regardless of iteration count.
//!
//! Percentiles reported: p50, p90, p99, p99.9, max, stddev
//!
//! Run:
//!   cargo bench --bench latency_percentiles

use criterion::{criterion_group, criterion_main, Criterion};
use hdrhistogram::Histogram;
use stable_fragmented_buffer::{Config, OverflowHandle, PinnedBlobStore, SharedBackend};
use std::time::{Duration, Instant};

const CHUNK_SIZE: usize = 32 * 1024 * 1024;
const WARMUP_OPS: usize = 1_000;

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
        let msgs_per_chunk = (CHUNK_SIZE - 128) / size;
        let mut hist = new_histogram();

        group.bench_function(format!("{}B", size), |b| {
            b.iter_custom(|total_iters| {
                // Chunk-recycle: recreate the store every msgs_per_chunk appends so
                // /dev/shm stays at ~1 chunk while running all total_iters ops.
                let mut elapsed = Duration::ZERO;
                let mut iters_done = 0u64;

                while iters_done < total_iters {
                    let namespace = ns(&format!("app_{}", size));
                    cleanup(&namespace);
                    let store =
                        PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                            .expect("new_shared failed");

                    let batch = (msgs_per_chunk as u64).min(total_iters - iters_done);
                    for _ in 0..batch {
                        let t0 = Instant::now();
                        let h = store.append_shared(&data).unwrap();
                        let op = t0.elapsed();
                        elapsed += op;
                        criterion::black_box(h);
                        hist.record(op.as_nanos().min(10_000_000_000) as u64).unwrap();
                        iters_done += 1;
                    }

                    drop(store);
                    cleanup(&namespace);
                }

                elapsed
            });
        });

        println!();
        print_histogram(&format!("append_shared ({}B)", size), &hist);
    }

    group.finish();
}

// ── resolve latency ───────────────────────────────────────────────────────
//
// Resolve reads the same handle in a tight loop — no /dev/shm accumulation,
// so no chunk recycling needed. Runs all iters correctly.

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
                let store =
                    PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed");

                let handle: OverflowHandle = store.append_shared(&data).unwrap();

                for _ in 0..WARMUP_OPS {
                    let _ = store.resolve(&handle);
                }

                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let t0 = Instant::now();
                    let r = store.resolve(&handle);
                    let op = t0.elapsed();
                    total += op;
                    criterion::black_box(r);
                    hist.record(op.as_nanos().min(10_000_000_000) as u64).unwrap();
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
    const ACK_PAYLOAD: usize = 4_096;
    let data = vec![0u8; ACK_PAYLOAD];
    let msgs_per_chunk = (CHUNK_SIZE - 128) / ACK_PAYLOAD;

    let mut group = c.benchmark_group("latency/acknowledge_shared");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(10));

    let mut hist = new_histogram();

    group.bench_function("4KB", |b| {
        b.iter_custom(|total_iters| {
            // Pre-write one chunk's worth of handles, time acking them, then recycle.
            // /dev/shm stays at ~1 chunk; all total_iters acks are measured.
            let mut elapsed = Duration::ZERO;
            let mut iters_done = 0u64;

            while iters_done < total_iters {
                let namespace = ns("ack");
                cleanup(&namespace);
                let store =
                    PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed");

                let batch = (msgs_per_chunk as u64).min(total_iters - iters_done);
                let handles: Vec<OverflowHandle> = (0..batch)
                    .map(|_| store.append_shared(&data).unwrap())
                    .collect();

                for h in &handles {
                    let t0 = Instant::now();
                    let r = store.acknowledge_shared(h);
                    let op = t0.elapsed();
                    elapsed += op;
                    criterion::black_box(r);
                    hist.record(op.as_nanos().min(10_000_000_000) as u64).unwrap();
                    iters_done += 1;
                }

                drop(store);
                cleanup(&namespace);
            }

            elapsed
        });
    });

    println!();
    print_histogram("acknowledge_shared (4KB)", &hist);
    group.finish();
}

// ── end-to-end round-trip: append → resolve ───────────────────────────────

fn latency_roundtrip(c: &mut Criterion) {
    const RT_PAYLOAD: usize = 4_096;
    let data = vec![0xCCu8; RT_PAYLOAD];
    let msgs_per_chunk = (CHUNK_SIZE - 128) / RT_PAYLOAD;

    let mut group = c.benchmark_group("latency/roundtrip_append_resolve");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(15));

    let mut hist = new_histogram();

    group.bench_function("4KB", |b| {
        b.iter_custom(|total_iters| {
            let mut elapsed = Duration::ZERO;
            let mut iters_done = 0u64;

            while iters_done < total_iters {
                let namespace = ns("rtt");
                cleanup(&namespace);
                let store =
                    PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed");

                let batch = (msgs_per_chunk as u64).min(total_iters - iters_done);
                for _ in 0..batch {
                    let t0 = Instant::now();
                    let handle = store.append_shared(&data).unwrap();
                    let result = store.resolve(&handle);
                    let op = t0.elapsed();
                    elapsed += op;
                    criterion::black_box((handle, result));
                    hist.record(op.as_nanos().min(10_000_000_000) as u64).unwrap();
                    iters_done += 1;
                }

                drop(store);
                cleanup(&namespace);
            }

            elapsed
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
