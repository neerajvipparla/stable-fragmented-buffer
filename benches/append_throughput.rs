//! # append_throughput
//!
//! Measures raw write throughput for `append_shared` across:
//!   - Payload sizes: 64 B, 512 B, 4 KB, 64 KB, 512 KB, 1 MB
//!   - Config presets: default, performance, memory_efficient
//!
//! Criterion reports GB/s (via `Throughput::Bytes`) and generates
//! HTML comparison charts under `target/criterion/append_throughput/`.
//!
//! Run:
//!   cargo bench --bench append_throughput
//!   cargo bench --bench append_throughput -- --save-baseline main
//!   cargo bench --bench append_throughput -- --baseline main

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use stable_fragmented_buffer::{Config, PinnedBlobStore, SharedBackend};
use std::sync::Arc;
use std::time::Duration;

// ── Payload sizes to sweep ────────────────────────────────────────────────

const PAYLOAD_SIZES: &[usize] = &[
    64,          // 64 B   – tiny control messages
    512,         // 512 B  – small metadata
    4_096,       // 4 KB   – typical frame / packet
    65_536,      // 64 KB  – medium blob
    524_288,     // 512 KB – large frame
    1_048_576,   // 1 MB   – overflow-tier payload
];

// ── Shared-memory chunk size: 32 MB (production default) ─────────────────

const CHUNK_SIZE: usize = 32 * 1024 * 1024;

// ── Namespace helpers ─────────────────────────────────────────────────────

fn ns(tag: &str) -> String {
    format!("ab_{}", tag)
}

fn cleanup(namespace: &str) {
    SharedBackend::cleanup_namespace(namespace).ok();
}

// ── Benchmark: append_shared sweep over payload sizes ────────────────────

fn bench_append_default(c: &mut Criterion) {
    let config = Config::default();
    let mut group = c.benchmark_group("append_shared/default");

    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(8));
    group.sample_size(150);

    for &size in PAYLOAD_SIZES {
        // Skip payloads larger than one chunk's usable capacity
        if size >= CHUNK_SIZE - 64 {
            continue;
        }

        let data = vec![0xABu8; size];
        group.throughput(Throughput::Bytes(size as u64));

        group.bench_with_input(
            BenchmarkId::from_parameter(size),
            &data,
            |b, data| {
                let namespace = ns(&format!("def_{}", size));
                cleanup(&namespace);
                let store = Arc::new(
                    PinnedBlobStore::new_shared(config.clone(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed"),
                );

                b.iter(|| {
                    // Only the append is timed.
                    // black_box prevents the compiler from optimising away the result.
                    criterion::black_box(store.append_shared(data).unwrap())
                });

                drop(store);
                cleanup(&namespace);
            },
        );
    }

    group.finish();
}

fn bench_append_performance(c: &mut Criterion) {
    let config = Config::performance();
    let mut group = c.benchmark_group("append_shared/performance");

    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(8));
    group.sample_size(150);

    for &size in PAYLOAD_SIZES {
        if size >= CHUNK_SIZE - 64 {
            continue;
        }

        let data = vec![0xABu8; size];
        group.throughput(Throughput::Bytes(size as u64));

        group.bench_with_input(
            BenchmarkId::from_parameter(size),
            &data,
            |b, data| {
                let namespace = ns(&format!("perf_{}", size));
                cleanup(&namespace);
                let store = Arc::new(
                    PinnedBlobStore::new_shared(config.clone(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed"),
                );

                b.iter(|| criterion::black_box(store.append_shared(data).unwrap()));

                drop(store);
                cleanup(&namespace);
            },
        );
    }

    group.finish();
}

fn bench_append_memory_efficient(c: &mut Criterion) {
    let config = Config::memory_efficient();
    let mut group = c.benchmark_group("append_shared/memory_efficient");

    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(8));
    group.sample_size(150);

    for &size in PAYLOAD_SIZES {
        if size >= CHUNK_SIZE - 64 {
            continue;
        }

        let data = vec![0xABu8; size];
        group.throughput(Throughput::Bytes(size as u64));

        group.bench_with_input(
            BenchmarkId::from_parameter(size),
            &data,
            |b, data| {
                let namespace = ns(&format!("mem_{}", size));
                cleanup(&namespace);
                let store = Arc::new(
                    PinnedBlobStore::new_shared(config.clone(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed"),
                );

                b.iter(|| criterion::black_box(store.append_shared(data).unwrap()));

                drop(store);
                cleanup(&namespace);
            },
        );
    }

    group.finish();
}

// ── Benchmark: chunk overflow cost (first write to a fresh chunk) ─────────
//
// Tests the amortised "slow path": what happens when a write causes
// write_head to advance to a pre-fetched (or freshly allocated) chunk.
// We use a tiny 128 KB chunk so we can trigger overflow cheaply.

fn bench_chunk_overflow(c: &mut Criterion) {
    const SMALL_CHUNK: usize = 128 * 1024; // 128 KB — overflows quickly
    const PAYLOAD: usize = 4_096;           // 4 KB payload

    let mut group = c.benchmark_group("append_shared/chunk_overflow");
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(5));
    group.sample_size(50); // Fewer samples — each iter creates a new chunk
    group.throughput(Throughput::Bytes(PAYLOAD as u64));

    let data = vec![0xCDu8; PAYLOAD];

    group.bench_function("128kb_chunk_4kb_payload", |b| {
        let namespace = ns("overflow");
        cleanup(&namespace);
        let store = Arc::new(
            PinnedBlobStore::new_shared(Config::default(), &namespace, SMALL_CHUNK)
                .expect("new_shared failed"),
        );

        b.iter(|| {
            // Fills the chunk rapidly, triggers chunk advance every ~31 iterations
            criterion::black_box(store.append_shared(&data).unwrap())
        });

        drop(store);
        cleanup(&namespace);
    });

    group.finish();
}

// ── Benchmark: heap-mode append (for comparison baseline) ────────────────

fn bench_append_heap(c: &mut Criterion) {
    let mut group = c.benchmark_group("append_heap/baseline");
    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(6));
    group.sample_size(200);

    for &size in &[64usize, 4_096, 65_536] {
        let data = vec![0u8; size];
        group.throughput(Throughput::Bytes(size as u64));

        group.bench_with_input(
            BenchmarkId::from_parameter(size),
            &data,
            |b, data| {
                let store =
                    PinnedBlobStore::new(Config::default()).expect("new failed");
                b.iter(|| criterion::black_box(store.append(data).unwrap()));
            },
        );
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_append_default,
    bench_append_performance,
    bench_append_memory_efficient,
    bench_chunk_overflow,
    bench_append_heap,
);
criterion_main!(benches);
