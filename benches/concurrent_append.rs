//! # concurrent_append
//!
//! Stress-tests the CAS loop in `append_shared` under real thread contention.
//!
//! Sweeps over thread counts [1, 2, 4, 8, 16] to reveal:
//!   - Whether throughput scales with threads (ideal is linear)
//!   - The contention cliff where CAS retries dominate
//!   - The effective saturation point for your hardware
//!
//! Uses `iter_custom` so each Criterion iteration creates a fresh store and
//! cleans up afterwards — prevents indefinite /dev/shm accumulation when the
//! bench runs thousands of iterations.
//!
//! Run:
//!   cargo bench --bench concurrent_append

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use stable_fragmented_buffer::{Config, PinnedBlobStore, SharedBackend};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

const CHUNK_SIZE: usize = 32 * 1024 * 1024;
const PAYLOAD_SIZE: usize = 4_096;
const OPS_PER_THREAD: usize = 500;

const THREAD_COUNTS: &[usize] = &[1, 2, 4, 8, 16];

fn ns(tag: &str) -> String {
    format!("ca_{}", tag)
}

fn cleanup(namespace: &str) {
    SharedBackend::cleanup_namespace(namespace).ok();
}

// ── Concurrent append: N producers, same store, synchronized start ────────

fn bench_concurrent_producers(c: &mut Criterion) {
    let data = vec![0xABu8; PAYLOAD_SIZE];
    let mut group = c.benchmark_group("concurrent_append");

    group.warm_up_time(Duration::from_secs(3));
    group.measurement_time(Duration::from_secs(10));
    group.sample_size(50);

    for &threads in THREAD_COUNTS {
        let total_bytes = (threads * OPS_PER_THREAD * PAYLOAD_SIZE) as u64;
        group.throughput(Throughput::Bytes(total_bytes));

        group.bench_with_input(
            BenchmarkId::new("threads", threads),
            &threads,
            |b, &threads| {
                let data = Arc::new(data.clone());

                b.iter_custom(|iters| {
                    let mut total = Duration::ZERO;

                    for _ in 0..iters {
                        // Setup (not timed): fresh store per iteration avoids /dev/shm accumulation
                        let namespace = ns(&format!("t{}", threads));
                        cleanup(&namespace);
                        let store = Arc::new(
                            PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                                .expect("new_shared failed"),
                        );

                        let barrier = Arc::new(Barrier::new(threads + 1));
                        let thread_handles: Vec<_> = (0..threads)
                            .map(|_| {
                                let store = Arc::clone(&store);
                                let data = Arc::clone(&data);
                                let barrier = Arc::clone(&barrier);
                                std::thread::spawn(move || {
                                    barrier.wait();
                                    for _ in 0..OPS_PER_THREAD {
                                        criterion::black_box(
                                            store.append_shared(&data).unwrap(),
                                        );
                                    }
                                })
                            })
                            .collect();

                        // Timed: barrier release → all threads complete
                        let t0 = Instant::now();
                        barrier.wait();
                        for h in thread_handles {
                            h.join().unwrap();
                        }
                        total += t0.elapsed();

                        // Teardown (not timed)
                        drop(store);
                        cleanup(&namespace);
                    }

                    total
                });
            },
        );
    }

    group.finish();
}

// ── Mixed concurrent: N producers + 1 reader, contention on CAS + map ────

fn bench_concurrent_producer_consumer(c: &mut Criterion) {
    let data = vec![0xCDu8; PAYLOAD_SIZE];
    let mut group = c.benchmark_group("concurrent_append_with_reader");

    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(8));
    group.sample_size(30);

    for &producers in &[1usize, 2, 4, 8] {
        let total_bytes = (producers * OPS_PER_THREAD * PAYLOAD_SIZE) as u64;
        group.throughput(Throughput::Bytes(total_bytes));

        group.bench_with_input(
            BenchmarkId::new("producers", producers),
            &producers,
            |b, &producers| {
                let data = Arc::new(data.clone());

                b.iter_custom(|iters| {
                    let mut total = Duration::ZERO;

                    for _ in 0..iters {
                        let namespace = ns(&format!("pc{}", producers));
                        cleanup(&namespace);
                        let store = Arc::new(
                            PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                                .expect("new_shared failed"),
                        );

                        // Pre-write handles for the reader
                        let pre_handles: Vec<_> = (0..64)
                            .map(|_| store.append_shared(&data).unwrap())
                            .collect();
                        let pre_handles = Arc::new(pre_handles);

                        let barrier = Arc::new(Barrier::new(producers + 2));

                        let producer_handles: Vec<_> = (0..producers)
                            .map(|_| {
                                let store = Arc::clone(&store);
                                let data = Arc::clone(&data);
                                let barrier = Arc::clone(&barrier);
                                std::thread::spawn(move || {
                                    barrier.wait();
                                    for _ in 0..OPS_PER_THREAD {
                                        criterion::black_box(
                                            store.append_shared(&data).unwrap(),
                                        );
                                    }
                                })
                            })
                            .collect();

                        let reader_store = Arc::clone(&store);
                        let reader_handles = Arc::clone(&pre_handles);
                        let reader_barrier = Arc::clone(&barrier);
                        let reader = std::thread::spawn(move || {
                            reader_barrier.wait();
                            let mut idx = 0usize;
                            for _ in 0..(producers * OPS_PER_THREAD) {
                                let h = &reader_handles[idx % reader_handles.len()];
                                idx = idx.wrapping_add(1);
                                criterion::black_box(reader_store.resolve(h));
                            }
                        });

                        let t0 = Instant::now();
                        barrier.wait();
                        for h in producer_handles { h.join().unwrap(); }
                        reader.join().unwrap();
                        total += t0.elapsed();

                        drop(store);
                        cleanup(&namespace);
                    }

                    total
                });
            },
        );
    }

    group.finish();
}

// ── Acknowledge contention: N threads acking the same chunk ──────────────

fn bench_concurrent_acknowledge(c: &mut Criterion) {
    const ACK_OPS: usize = 2000;
    let data = vec![0u8; PAYLOAD_SIZE];
    let mut group = c.benchmark_group("concurrent_acknowledge");

    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(6));
    group.sample_size(50);

    for &threads in &[1usize, 2, 4, 8] {
        group.throughput(Throughput::Elements((threads * ACK_OPS) as u64));

        group.bench_with_input(
            BenchmarkId::new("threads", threads),
            &threads,
            |b, &threads| {
                let data = Arc::new(data.clone());

                b.iter_custom(|iters| {
                    let mut total = Duration::ZERO;

                    for _ in 0..iters {
                        let namespace = ns(&format!("ack{}", threads));
                        cleanup(&namespace);
                        let store = Arc::new(
                            PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                                .expect("new_shared failed"),
                        );

                        let handles: Vec<_> = (0..threads * ACK_OPS)
                            .map(|_| store.append_shared(&data).unwrap())
                            .collect();
                        let handles = Arc::new(handles);

                        let barrier = Arc::new(Barrier::new(threads + 1));
                        let chunk_size = ACK_OPS;

                        let thread_handles: Vec<_> = (0..threads)
                            .map(|tid| {
                                let store = Arc::clone(&store);
                                let handles = Arc::clone(&handles);
                                let barrier = Arc::clone(&barrier);
                                std::thread::spawn(move || {
                                    barrier.wait();
                                    let start = tid * chunk_size;
                                    for i in start..start + chunk_size {
                                        criterion::black_box(
                                            store.acknowledge_shared(&handles[i % handles.len()]),
                                        );
                                    }
                                })
                            })
                            .collect();

                        let t0 = Instant::now();
                        barrier.wait();
                        for h in thread_handles { h.join().unwrap(); }
                        total += t0.elapsed();

                        drop(store);
                        cleanup(&namespace);
                    }

                    total
                });
            },
        );
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_concurrent_producers,
    bench_concurrent_producer_consumer,
    bench_concurrent_acknowledge,
);
criterion_main!(benches);
