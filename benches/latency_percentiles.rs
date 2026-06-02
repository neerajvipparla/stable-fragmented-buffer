//! # latency_percentiles
//!
//! Per-operation latency distribution using HDR Histogram.
//!
//! Unlike throughput benches (which measure aggregate rate), this benchmark
//! records the nanosecond cost of each individual call and produces:
//!   - p50 (median) — typical latency
//!   - p90           — 90th percentile
//!   - p99           — 99th percentile (tail)
//!   - p99.9         — 99.9th percentile (worst-case spikes)
//!   - max           — single worst observation
//!   - stddev        — jitter measurement
//!
//! HDR Histogram is O(1) per record with 3 significant figures of precision,
//! which is the same technique used by Disruptor, Chronicle Queue, and
//! Aeron's latency reporters.
//!
//! This bench runs OUTSIDE Criterion's measurement loop — it manages its own
//! sample collection for full control. Criterion is used only for the harness.
//!
//! Run:
//!   cargo bench --bench latency_percentiles

use criterion::{criterion_group, criterion_main, Criterion};
use hdrhistogram::Histogram;
use stable_fragmented_buffer::{Config, OverflowHandle, PinnedBlobStore, SharedBackend};
use std::sync::Arc;
use std::time::Instant;

const CHUNK_SIZE: usize = 32 * 1024 * 1024;
const WARMUP_OPS: usize = 10_000;
const SAMPLE_OPS: usize = 100_000;

fn ns(tag: &str) -> String {
    format!("lp_{}", tag)
}

fn cleanup(namespace: &str) {
    SharedBackend::cleanup_namespace(namespace).ok();
}

// HDR Histogram: 1 ns – 10 s range, 3 significant figures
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

    // We use a single Criterion iteration to run our own measurement loop.
    // This avoids Criterion's iteration overhead interfering with ns-precision timing.
    group.bench_function("hdr_histogram", |b| {
        b.iter(|| {
            for &size in &payload_sizes {
                let data = vec![0xABu8; size];
                let namespace = ns(&format!("app_{}", size));
                cleanup(&namespace);
                let store = Arc::new(
                    PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed"),
                );

                // Warm up: pre-touch mmap pages, fill branch predictor
                for _ in 0..WARMUP_OPS {
                    let _ = store.append_shared(&data).unwrap();
                }

                let mut hist = new_histogram();

                for _ in 0..SAMPLE_OPS {
                    let t0 = Instant::now();
                    let handle = store.append_shared(&data).unwrap();
                    let elapsed_ns = t0.elapsed().as_nanos() as u64;
                    criterion::black_box(handle);

                    // Saturate at histogram max to avoid panics on OS scheduler spikes
                    hist.record(elapsed_ns.min(10_000_000_000)).unwrap();
                }

                println!();
                print_histogram(
                    &format!("append_shared ({}B)", size),
                    &hist,
                );

                drop(store);
                cleanup(&namespace);
            }
        })
    });

    group.finish();
}

// ── resolve latency ───────────────────────────────────────────────────────

fn latency_resolve(c: &mut Criterion) {
    let payload_sizes = [64usize, 4_096, 65_536];

    let mut group = c.benchmark_group("latency/resolve");

    group.bench_function("hdr_histogram", |b| {
        b.iter(|| {
            for &size in &payload_sizes {
                let data = vec![0xBBu8; size];
                let namespace = ns(&format!("res_{}", size));
                cleanup(&namespace);
                let store = Arc::new(
                    PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed"),
                );

                // Pre-write one handle — we resolve the same one repeatedly (hot cache)
                let handle: OverflowHandle = store.append_shared(&data).unwrap();

                // Warm up
                for _ in 0..WARMUP_OPS {
                    let _ = store.resolve(&handle);
                }

                let mut hist = new_histogram();

                for _ in 0..SAMPLE_OPS {
                    let t0 = Instant::now();
                    let result = store.resolve(&handle);
                    let elapsed_ns = t0.elapsed().as_nanos() as u64;
                    criterion::black_box(result);
                    hist.record(elapsed_ns.min(10_000_000_000)).unwrap();
                }

                print_histogram(
                    &format!("resolve ({}B, hot)", size),
                    &hist,
                );

                drop(store);
                cleanup(&namespace);
            }
        })
    });

    group.finish();
}

// ── acknowledge latency ───────────────────────────────────────────────────

fn latency_acknowledge(c: &mut Criterion) {
    let data = vec![0u8; 4_096];
    let mut group = c.benchmark_group("latency/acknowledge_shared");

    group.bench_function("hdr_histogram", |b| {
        b.iter(|| {
            let namespace = ns("ack");
            cleanup(&namespace);
            let store = Arc::new(
                PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                    .expect("new_shared failed"),
            );

            // Pre-write handles to ack
            let handles: Vec<OverflowHandle> = (0..SAMPLE_OPS + WARMUP_OPS)
                .map(|_| store.append_shared(&data).unwrap())
                .collect();

            // Warm up
            for h in handles.iter().take(WARMUP_OPS) {
                let _ = store.acknowledge_shared(h);
            }

            let mut hist = new_histogram();

            for h in handles.iter().skip(WARMUP_OPS) {
                let t0 = Instant::now();
                let result = store.acknowledge_shared(h);
                let elapsed_ns = t0.elapsed().as_nanos() as u64;
                criterion::black_box(result);
                hist.record(elapsed_ns.min(10_000_000_000)).unwrap();
            }

            print_histogram("acknowledge_shared (4KB)", &hist);

            drop(store);
            cleanup(&namespace);
        })
    });

    group.finish();
}

// ── end-to-end round-trip: append → resolve latency ──────────────────────
//
// Measures the wall-clock time from writing a handle to reading it back.
// This is the metric that matters for latency-sensitive consumers.

fn latency_roundtrip(c: &mut Criterion) {
    let data = vec![0xCCu8; 4_096];
    let mut group = c.benchmark_group("latency/roundtrip_append_resolve");

    group.bench_function("hdr_histogram_4kb", |b| {
        b.iter(|| {
            let namespace = ns("rtt");
            cleanup(&namespace);
            let store = Arc::new(
                PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                    .expect("new_shared failed"),
            );

            // Warm up
            for _ in 0..WARMUP_OPS {
                let h = store.append_shared(&data).unwrap();
                let _ = store.resolve(&h);
            }

            let mut hist = new_histogram();

            for _ in 0..SAMPLE_OPS {
                let t0 = Instant::now();
                let handle = store.append_shared(&data).unwrap();
                let result = store.resolve(&handle);
                let elapsed_ns = t0.elapsed().as_nanos() as u64;
                criterion::black_box((handle, result));
                hist.record(elapsed_ns.min(10_000_000_000)).unwrap();
            }

            println!();
            print_histogram("roundtrip append+resolve (4KB)", &hist);

            drop(store);
            cleanup(&namespace);
        })
    });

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
