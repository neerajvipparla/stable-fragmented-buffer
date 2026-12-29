//! # cleanup_throughput
//!
//! Measures the cost of `cleanup_shared()` (which calls
//! `SharedBackend::cleanup_chunks(ttl_ms, decay_ms)`) under different
//! conditions:
//!
//!   1. **No eligible chunks** — all chunks are active (baseline / best case)
//!   2. **All chunks eligible** — every chunk is fully acked and decayed
//!   3. **Mixed 50/50** — half active, half eligible (realistic steady state)
//!   4. **TTL-expired** — chunks expire by TTL, not ack (crash recovery path)
//!
//! Key questions answered:
//!   - What is the per-chunk overhead of the sweep?
//!   - Does `cleanup_shared` spike latency for concurrent appenders?
//!   - Is the O(c) sweep cost worth running every 100ms?
//!
//! Run:
//!   cargo bench --bench cleanup_throughput

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use stable_fragmented_buffer::{Config, PinnedBlobStore, SharedBackend};
use std::sync::Arc;
use std::time::Duration;

const CHUNK_SIZE: usize = 512 * 1024; // 512 KB — small so we can create many fast
const PAYLOAD_SIZE: usize = 4_096;    // 4 KB messages

fn ns(tag: &str) -> String {
    format!("cl_{}", tag)
}

fn cleanup(namespace: &str) {
    SharedBackend::cleanup_namespace(namespace).ok();
}

// ── Helper: fill N complete chunks (each chunk gets at least 1 message) ──

fn fill_n_chunks(store: &PinnedBlobStore, n_chunks: usize) -> Vec<stable_fragmented_buffer::OverflowHandle> {
    let data = vec![0xABu8; PAYLOAD_SIZE];
    let msgs_per_chunk = (CHUNK_SIZE - 384) / PAYLOAD_SIZE; // usable capacity / payload
    let total_msgs = n_chunks * msgs_per_chunk;

    (0..total_msgs)
        .map(|_| store.append_shared(&data).expect("fill append failed"))
        .collect()
}

// ── Benchmark 1: cleanup with NO eligible chunks (active-only baseline) ───

fn bench_cleanup_no_eligible(c: &mut Criterion) {
    let chunk_counts = [1usize, 4, 16, 64];
    let mut group = c.benchmark_group("cleanup/no_eligible_chunks");

    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(6));
    group.sample_size(100);

    for &chunks in &chunk_counts {
        // Throughput = number of chunks swept per cleanup call
        group.throughput(Throughput::Elements(chunks as u64));

        group.bench_with_input(
            BenchmarkId::new("chunks", chunks),
            &chunks,
            |b, &chunks| {
                let namespace = ns(&format!("noe{}", chunks));
                cleanup(&namespace);
                let store = Arc::new(
                    PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed"),
                );

                // Fill chunks but DON'T acknowledge — nothing is eligible
                let _handles = fill_n_chunks(&store, chunks);

                b.iter(|| {
                    // Should sweep all chunks and free zero — measures sweep overhead
                    criterion::black_box(store.cleanup_shared())
                });

                drop(store);
                cleanup(&namespace);
            },
        );
    }

    group.finish();
}

// ── Benchmark 2: cleanup with ALL chunks eligible (acked + decayed) ───────

fn bench_cleanup_all_eligible(c: &mut Criterion) {
    let chunk_counts = [1usize, 4, 16, 32];
    let mut group = c.benchmark_group("cleanup/all_eligible_chunks");

    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(8));
    // Low sample size: each iteration re-creates chunks (shm_open × N)
    group.sample_size(30);

    for &chunks in &chunk_counts {
        group.throughput(Throughput::Elements(chunks as u64));

        group.bench_with_input(
            BenchmarkId::new("chunks", chunks),
            &chunks,
            |b, &chunks| {
                // Use a very short decay timeout so cleanup fires immediately
                let config = Config {
                    decay_timeout_ms: 0, // Instant decay
                    ..Config::default()
                };

                b.iter(|| {
                    let namespace = ns(&format!("ale{}", chunks));
                    cleanup(&namespace);
                    let store = Arc::new(
                        PinnedBlobStore::new_shared(config.clone(), &namespace, CHUNK_SIZE)
                            .expect("new_shared failed"),
                    );

                    // Fill all chunks
                    let handles = fill_n_chunks(&store, chunks);

                    // Acknowledge every entry — all chunks become eligible
                    for h in &handles {
                        store.acknowledge_shared(h);
                    }

                    // Now cleanup should free all non-active chunks
                    let freed = criterion::black_box(store.cleanup_shared());
                    debug_assert!(freed > 0 || chunks <= 1, "expected freed chunks > 0");

                    drop(store);
                    cleanup(&namespace);
                    freed
                });
            },
        );
    }

    group.finish();
}

// ── Benchmark 3: cleanup cost while concurrent appends are happening ──────
//
// Measures whether the RwLock in `cleanup_chunks` causes spikes in
// concurrent `append_shared` latency. Uses a background appender thread.

fn bench_cleanup_under_load(c: &mut Criterion) {
    let mut group = c.benchmark_group("cleanup/under_concurrent_append_load");
    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(8));
    group.sample_size(50);

    group.bench_function("4_chunks_with_bg_appender", |b| {
        let namespace = ns("load");
        cleanup(&namespace);

        let config = Config {
            decay_timeout_ms: 0,
            ..Config::default()
        };
        let store = Arc::new(
            PinnedBlobStore::new_shared(config, &namespace, CHUNK_SIZE)
                .expect("new_shared failed"),
        );

        // Background appender: continuously writes 4KB messages
        let bg_store = Arc::clone(&store);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let bg_stop = Arc::clone(&stop);
        let bg_thread = std::thread::spawn(move || {
            let data = vec![0u8; PAYLOAD_SIZE];
            while !bg_stop.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = bg_store.append_shared(&data);
            }
        });

        b.iter(|| {
            // Time a cleanup call while the background thread is appending
            criterion::black_box(store.cleanup_shared())
        });

        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        bg_thread.join().unwrap();
        drop(store);
        cleanup(&namespace);
    });

    group.finish();
}

// ── Benchmark 4: TTL-expiry path (crash recovery) ────────────────────────
//
// Tests cleanup_shared() when chunks expire by TTL rather than ack.
// Uses a 1ms TTL to make chunks expire immediately.

fn bench_cleanup_ttl_expiry(c: &mut Criterion) {
    let chunk_counts = [1usize, 4, 16];
    let mut group = c.benchmark_group("cleanup/ttl_expiry_path");

    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(6));
    group.sample_size(30);

    for &chunks in &chunk_counts {
        group.throughput(Throughput::Elements(chunks as u64));

        group.bench_with_input(
            BenchmarkId::new("chunks", chunks),
            &chunks,
            |b, &chunks| {
                b.iter(|| {
                    let config = Config {
                        default_ttl_ms: Some(1),   // 1ms TTL — expires almost immediately
                        decay_timeout_ms: 0,
                        ..Config::default()
                    };

                    let namespace = ns(&format!("ttl{}", chunks));
                    cleanup(&namespace);
                    let store = Arc::new(
                        PinnedBlobStore::new_shared(config, &namespace, CHUNK_SIZE)
                            .expect("new_shared failed"),
                    );

                    // Fill chunks WITHOUT acknowledging — TTL path only
                    let _handles = fill_n_chunks(&store, chunks);

                    // Wait for TTL to expire
                    std::thread::sleep(Duration::from_millis(5));

                    let freed = criterion::black_box(store.cleanup_shared());

                    drop(store);
                    cleanup(&namespace);
                    freed
                });
            },
        );
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_cleanup_no_eligible,
    bench_cleanup_all_eligible,
    bench_cleanup_under_load,
    bench_cleanup_ttl_expiry,
);
criterion_main!(benches);
