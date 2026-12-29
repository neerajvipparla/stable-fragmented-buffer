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
use std::time::{Duration, Instant};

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
        if size >= CHUNK_SIZE - 384 {
            continue;
        }

        let data = vec![0xABu8; size];
        group.throughput(Throughput::Bytes(size as u64));

        // msgs that fit in one chunk (384-byte header)
        let msgs_per_chunk = (CHUNK_SIZE - 384) / size;

        group.bench_with_input(
            BenchmarkId::from_parameter(size),
            &data,
            |b, data| {
                // iter_custom: recreate the store every chunk-worth of appends so
                // /dev/shm usage stays bounded at ~1 chunk regardless of iters.
                b.iter_custom(|total_iters| {
                    let mut elapsed = Duration::ZERO;
                    let mut iters_done = 0u64;

                    while iters_done < total_iters {
                        let namespace = ns(&format!("def_{}", size));
                        cleanup(&namespace);
                        let store =
                            PinnedBlobStore::new_shared(config.clone(), &namespace, CHUNK_SIZE)
                                .expect("new_shared failed");

                        let batch = (msgs_per_chunk as u64).min(total_iters - iters_done);
                        for _ in 0..batch {
                            let t0 = Instant::now();
                            criterion::black_box(store.append_shared(data).unwrap());
                            elapsed += t0.elapsed();
                            iters_done += 1;
                        }

                        drop(store);
                        cleanup(&namespace);
                    }

                    elapsed
                });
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
        if size >= CHUNK_SIZE - 384 {
            continue;
        }

        let data = vec![0xABu8; size];
        group.throughput(Throughput::Bytes(size as u64));

        let msgs_per_chunk = (CHUNK_SIZE - 384) / size;

        group.bench_with_input(
            BenchmarkId::from_parameter(size),
            &data,
            |b, data| {
                b.iter_custom(|total_iters| {
                    let mut elapsed = Duration::ZERO;
                    let mut iters_done = 0u64;

                    while iters_done < total_iters {
                        let namespace = ns(&format!("perf_{}", size));
                        cleanup(&namespace);
                        let store =
                            PinnedBlobStore::new_shared(config.clone(), &namespace, CHUNK_SIZE)
                                .expect("new_shared failed");

                        let batch = (msgs_per_chunk as u64).min(total_iters - iters_done);
                        for _ in 0..batch {
                            let t0 = Instant::now();
                            criterion::black_box(store.append_shared(data).unwrap());
                            elapsed += t0.elapsed();
                            iters_done += 1;
                        }

                        drop(store);
                        cleanup(&namespace);
                    }

                    elapsed
                });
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
        if size >= CHUNK_SIZE - 384 {
            continue;
        }

        let data = vec![0xABu8; size];
        group.throughput(Throughput::Bytes(size as u64));

        let msgs_per_chunk = (CHUNK_SIZE - 384) / size;

        group.bench_with_input(
            BenchmarkId::from_parameter(size),
            &data,
            |b, data| {
                b.iter_custom(|total_iters| {
                    let mut elapsed = Duration::ZERO;
                    let mut iters_done = 0u64;

                    while iters_done < total_iters {
                        let namespace = ns(&format!("mem_{}", size));
                        cleanup(&namespace);
                        let store =
                            PinnedBlobStore::new_shared(config.clone(), &namespace, CHUNK_SIZE)
                                .expect("new_shared failed");

                        let batch = (msgs_per_chunk as u64).min(total_iters - iters_done);
                        for _ in 0..batch {
                            let t0 = Instant::now();
                            criterion::black_box(store.append_shared(data).unwrap());
                            elapsed += t0.elapsed();
                            iters_done += 1;
                        }

                        drop(store);
                        cleanup(&namespace);
                    }

                    elapsed
                });
            },
        );
    }

    group.finish();
}

// ── Benchmark: chunk overflow cost (amortised over one chunk's lifetime) ───
//
// Tests the amortised "slow path": what happens when a write causes
// write_head to advance to a pre-fetched (or freshly allocated) chunk.
// We use a tiny 128 KB chunk so we can trigger overflow cheaply.
//
// Uses iter_custom so we fully control timing: the store is recreated
// every msgs_per_chunk+1 appends, keeping /dev/shm usage bounded while
// amortising the shm_open + mmap cost of chunk allocation across all
// measured iterations.

fn bench_chunk_overflow(c: &mut Criterion) {
    const SMALL_CHUNK: usize = 128 * 1024; // 128 KB — overflows quickly
    const PAYLOAD: usize = 4_096;          // 4 KB payload

    let mut group = c.benchmark_group("append_shared/chunk_overflow");
    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(8));
    group.sample_size(50);
    group.throughput(Throughput::Bytes(PAYLOAD as u64));

    let data = vec![0xCDu8; PAYLOAD];
    // Usable bytes per chunk = total - 384-byte header
    let msgs_per_chunk = (SMALL_CHUNK - 384) / PAYLOAD; // ~31 for 128KB/4KB

    group.bench_function("128kb_chunk_4kb_payload", |b| {
        b.iter_custom(|total_iters| {
            // iter_custom: we return the total wall-clock time for total_iters
            // measured appends. We rebuild the store every chunk to prevent
            // /dev/shm exhaustion.
            let namespace = ns("overflow");
            let mut elapsed = Duration::ZERO;
            let mut iters_done = 0u64;

            while iters_done < total_iters {
                // Store construction is NOT timed.
                cleanup(&namespace);
                let store =
                    PinnedBlobStore::new_shared(Config::default(), &namespace, SMALL_CHUNK)
                        .expect("new_shared failed in iter_custom");

                // Append one full chunk's worth (+1 to include the overflow hop),
                // or however many iters are remaining — whichever is smaller.
                let batch = (msgs_per_chunk as u64 + 1).min(total_iters - iters_done);
                for _ in 0..batch {
                    let t0 = Instant::now();
                    criterion::black_box(store.append_shared(&data).unwrap());
                    elapsed += t0.elapsed();
                    iters_done += 1;
                }

                // store.drop() calls shm_unlink on all chunks — no explicit cleanup needed.
                drop(store);
            }

            cleanup(&namespace); // belt-and-suspenders
            elapsed
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_append_default,
    bench_append_performance,
    bench_append_memory_efficient,
    bench_chunk_overflow,
);
criterion_main!(benches);
