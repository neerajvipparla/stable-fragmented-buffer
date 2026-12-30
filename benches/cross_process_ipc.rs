//! # cross_process_ipc
//!
//! Benchmarks the cross-process attacher patterns missing from the existing
//! resolve_throughput suite, which only measured already-mapped chunks.
//!
//! ## Benchmarks
//!
//! 1. **cold_chunk_discovery** — attacher resolves handles from chunks that
//!    were allocated *after* the attacher was created. Each new chunk ID hits
//!    `get_or_map_chunk` slow path: `shm_open` + `mmap` + BTreeMap write-lock.
//!    This is the production hot path: producers keep writing, consumers
//!    periodically discover new chunks.
//!
//! 2. **attach_init_cost** — time to call `attach_shared()` against a namespace
//!    with N pre-existing chunks (N × `shm_open` + `mmap` on startup).
//!    Models consumer process startup cost.
//!
//! ## Note on cross-process simulation
//!
//! These benchmarks simulate attacher patterns within a single OS process by
//! controlling which chunks are mapped at attach time. True cross-process IPC
//! (separate address spaces, OS scheduler involvement) requires a subprocess
//! harness not implemented here.
//!
//! Run:
//!   cargo bench --bench cross_process_ipc

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use stable_fragmented_buffer::{Config, PinnedBlobStore, SharedBackend};
use std::sync::Arc;
use std::time::{Duration, Instant};

const SMALL_CHUNK: usize = 512 * 1024; // 512 KB — small so we fill chunks fast in setup
const PAYLOAD: usize = 4_096;

fn ns(tag: &str) -> String {
    format!("xp_{}", tag)
}

fn cleanup(namespace: &str) {
    SharedBackend::cleanup_namespace(namespace).ok();
}

fn msgs_per_chunk() -> usize {
    (SMALL_CHUNK - 384) / PAYLOAD
}

// ── Benchmark 1: cold chunk discovery latency ─────────────────────────────
//
// Setup per iteration:
//   1. Creator fills N_WARM chunks
//   2. Attacher created — eagerly maps those N_WARM chunks
//   3. Creator fills N_COLD additional chunks (attacher unaware)
//   4. TIME: attacher resolves all handles from the N_COLD cold chunks
//      → each distinct chunk ID triggers shm_open + mmap + write-lock

fn bench_cold_chunk_discovery(c: &mut Criterion) {
    const N_WARM: usize = 2;
    const N_COLD: usize = 4;

    let mut group = c.benchmark_group("cross_process/cold_chunk_discovery");
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(10));
    group.sample_size(30);
    group.throughput(Throughput::Elements(N_COLD as u64));

    group.bench_function("2warm_4cold_512kb_chunks", |b| {
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;

            for _ in 0..iters {
                let namespace = ns("cold");
                cleanup(&namespace);

                let creator = Arc::new(
                    PinnedBlobStore::new_shared(Config::default(), &namespace, SMALL_CHUNK)
                        .expect("creator failed"),
                );
                let data = vec![0xABu8; PAYLOAD];

                // Fill N_WARM chunks — attacher maps these at attach time
                for _ in 0..(N_WARM * msgs_per_chunk()) {
                    creator.append_shared(&data).unwrap();
                }

                // Attacher created — eagerly maps only the N_WARM existing chunks
                let attacher = Arc::new(
                    PinnedBlobStore::attach_shared(Config::default(), &namespace)
                        .expect("attach failed"),
                );

                // Producer fills N_COLD more chunks after attacher exists
                let cold_handles: Vec<_> = (0..(N_COLD * msgs_per_chunk()))
                    .map(|_| creator.append_shared(&data).unwrap())
                    .collect();

                // TIME: attacher resolves handles from chunks it has not yet mapped.
                // First resolve per new chunk_id hits shm_open + mmap + BTreeMap write-lock.
                let t0 = Instant::now();
                for h in &cold_handles {
                    criterion::black_box(attacher.resolve(h));
                }
                total += t0.elapsed();

                drop(attacher);
                drop(creator);
                cleanup(&namespace);
            }

            total
        });
    });

    group.finish();
}

// ── Benchmark 2: attach() initialization cost ────────────────────────────
//
// Models consumer process startup: how long does attach_shared() take when
// the namespace already has N live chunks? Each chunk requires shm_open + mmap.

fn bench_attach_init_cost(c: &mut Criterion) {
    let chunk_counts = [1usize, 4, 8, 16];

    let mut group = c.benchmark_group("cross_process/attach_init_cost");
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(8));
    group.sample_size(30);

    for &n in &chunk_counts {
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("chunks", n), &n, |b, &n| {
            let namespace = ns(&format!("init{}", n));
            cleanup(&namespace);

            // Pre-populate N chunks
            let creator = Arc::new(
                PinnedBlobStore::new_shared(Config::default(), &namespace, SMALL_CHUNK)
                    .expect("creator failed"),
            );
            let data = vec![0xABu8; PAYLOAD];
            for _ in 0..(n * msgs_per_chunk()) {
                creator.append_shared(&data).unwrap();
            }

            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    // TIME: the attach call that maps all N pre-existing chunks
                    let t0 = Instant::now();
                    let attacher =
                        PinnedBlobStore::attach_shared(Config::default(), &namespace)
                            .expect("attach failed");
                    total += t0.elapsed();
                    criterion::black_box(attacher);
                }
                total
            });

            drop(creator);
            cleanup(&namespace);
        });
    }

    group.finish();
}

criterion_group!(benches, bench_cold_chunk_discovery, bench_attach_init_cost);
criterion_main!(benches);
