//! # resolve_throughput
//!
//! Measures read throughput for `resolve()` across payload sizes.
//!
//! This isolates the memcpy + generation-check cost of reading data
//! back out of the mmap region — independent of write contention.
//!
//! Key questions answered:
//!   - How does resolve scale with payload size? (should be ~memory bandwidth)
//!   - Does the post-copy generation recheck add measurable overhead?
//!   - Hot-cache vs cold-cache resolve performance difference
//!
//! Run:
//!   cargo bench --bench resolve_throughput

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use stable_fragmented_buffer::{Config, OverflowHandle, PinnedBlobStore, SharedBackend};
use std::sync::Arc;
use std::time::Duration;

const CHUNK_SIZE: usize = 32 * 1024 * 1024;

const PAYLOAD_SIZES: &[usize] = &[
    64,
    512,
    4_096,
    65_536,
    524_288,
    1_048_576,
];

fn ns(tag: &str) -> String {
    format!("rv_{}", tag)
}

fn cleanup(namespace: &str) {
    SharedBackend::cleanup_namespace(namespace).ok();
}

// ── Hot-cache resolve: handle points to data still warm in CPU cache ──────
//
// Pre-writes one handle, then resolves it in a tight loop.
// Models a producer-consumer where the consumer is very fast.

fn bench_resolve_hot(c: &mut Criterion) {
    let mut group = c.benchmark_group("resolve/hot_cache");
    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(8));
    group.sample_size(200);

    for &size in PAYLOAD_SIZES {
        if size >= CHUNK_SIZE - 384 {
            continue;
        }

        let data = vec![0xABu8; size];
        group.throughput(Throughput::Bytes(size as u64));

        group.bench_with_input(
            BenchmarkId::from_parameter(size),
            &data,
            |b, data| {
                let namespace = ns(&format!("hot_{}", size));
                cleanup(&namespace);
                let store = Arc::new(
                    PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed"),
                );

                // Write once, resolve many times (hot cache scenario)
                let handle: OverflowHandle = store.append_shared(data).unwrap();

                b.iter(|| {
                    criterion::black_box(store.resolve(&handle))
                });

                drop(store);
                cleanup(&namespace);
            },
        );
    }

    group.finish();
}

// ── Cold-cache resolve: different handle each iteration ───────────────────
//
// Pre-writes N handles, then resolves them in round-robin.
// Each resolve hits a different cache line / page, modelling
// a high-fan-out scenario (many producers, one consumer sweeping).

fn bench_resolve_cold(c: &mut Criterion) {
    const PREFILL: usize = 256; // Write 256 messages before measuring

    let mut group = c.benchmark_group("resolve/cold_cache");
    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(8));
    group.sample_size(100);

    for &size in &[4_096usize, 65_536, 524_288] {
        if size >= CHUNK_SIZE - 384 {
            continue;
        }

        let data = vec![0xBBu8; size];
        group.throughput(Throughput::Bytes(size as u64));

        group.bench_with_input(
            BenchmarkId::from_parameter(size),
            &data,
            |b, data| {
                let namespace = ns(&format!("cold_{}", size));
                cleanup(&namespace);
                let store = Arc::new(
                    PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                        .expect("new_shared failed"),
                );

                // Pre-fill many handles scattered across the chunk
                let handles: Vec<OverflowHandle> = (0..PREFILL)
                    .map(|_| store.append_shared(data).unwrap())
                    .collect();

                let mut idx = 0usize;
                b.iter(|| {
                    // Round-robin through handles to maximise cache pressure
                    let handle = &handles[idx % handles.len()];
                    idx = idx.wrapping_add(1);
                    criterion::black_box(store.resolve(handle))
                });

                drop(store);
                cleanup(&namespace);
            },
        );
    }

    group.finish();
}

// ── Cross-attach resolve: attacher process model ──────────────────────────
//
// Simulates a consumer that called `attach_shared` rather than `new_shared`.
// The attacher doesn't own the chunks — tests that the lazy chunk-mapping
// path (`get_or_map_chunk`) doesn't add overhead once chunks are warm.

// ── Warm attacher resolve: chunk already mapped at attach time ────────────
//
// Both creator and attacher are in the same process (simulating the attacher
// pattern). The chunk is eagerly mapped by attach() before b.iter() starts,
// so every resolve hits the BTreeMap fast path. This measures steady-state
// resolve with no chunk-discovery overhead.
//
// For cold chunk discovery latency, see benches/cross_process_ipc.rs.

fn bench_resolve_attacher_warm(c: &mut Criterion) {
    let mut group = c.benchmark_group("resolve/attacher_warm");
    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(6));
    group.sample_size(100);

    let size = 4_096;
    let data = vec![0xCCu8; size];
    group.throughput(Throughput::Bytes(size as u64));

    group.bench_function("4kb_warm_already_mapped", |b| {
        let namespace = ns("attacher");
        cleanup(&namespace);

        let creator = Arc::new(
            PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                .expect("creator failed"),
        );

        let handle = creator.append_shared(&data).unwrap();

        // Attacher maps the chunk eagerly in attach() — all resolves are warm
        let attacher = Arc::new(
            PinnedBlobStore::attach_shared(Config::default(), &namespace)
                .expect("attach failed"),
        );

        b.iter(|| criterion::black_box(attacher.resolve(&handle)));

        drop(attacher);
        drop(creator);
        cleanup(&namespace);
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_resolve_hot,
    bench_resolve_cold,
    bench_resolve_attacher_warm,
);
criterion_main!(benches);
