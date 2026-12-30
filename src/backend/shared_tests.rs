//! Tests for the shared-memory backend (`SharedBackend`).
//!
//! Covers:
//! - Basic CRUD: create, append, resolve, acknowledge
//! - Chunk overflow and multi-chunk allocation
//! - Cross-process attach and resolve
//! - Backpressure via `max_chunks`
//! - Input validation (chunk size, namespace)
//! - Crash recovery via `cleanup_namespace()`
//! - Concurrent stress: parallel appends, parallel resolve, full lifecycle

use super::*;
use std::sync::Arc;

/// Generate a unique namespace per test to avoid cross-test interference.
/// Uses a global atomic counter so parallel tests never collide.
fn test_namespace() -> String {
    use std::sync::atomic::{AtomicU32, Ordering};
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let ns = format!("st{}", id);
    // Left over if an earlier run was killed.
    SharedBackend::cleanup_namespace(&ns).unwrap();
    ns
}

// ── Basic CRUD ───────────────────────────────────────────────────────────

#[test]
fn test_create_and_append() {
    let ns = test_namespace();
    let backend = SharedBackend::create(&ns, 4096, None).unwrap();

    let data = b"Hello, shared world!";
    let handle = backend.append(data).unwrap();

    assert_eq!(handle.page_id, 0);
    assert_eq!(handle.size, data.len() as u32);

    let resolved = backend.resolve(&handle, Some(30_000)).unwrap();
    assert_eq!(resolved, data);
} // Drop auto-unlinks shm files

#[test]
fn test_attach_and_resolve() {
    let ns = test_namespace();

    let backend_a = SharedBackend::create(&ns, 4096, None).unwrap();
    let data = b"cross-process payload";
    let handle = backend_a.append(data).unwrap();

    let backend_b = SharedBackend::attach(&ns, None).unwrap();
    let resolved = backend_b.resolve(&handle, Some(30_000)).unwrap();
    assert_eq!(resolved, data);

    drop(backend_b); // attacher drops first (no unlink)
} // creator drops, unlinks shm

#[test]
fn bulk_mapping_sweeps_the_cache_only_once() {
    let ns = test_namespace();
    let owner = SharedBackend::create(&ns, HEADER + 64, None).unwrap();
    for _ in 1..32 {
        owner.store.allocate(false).unwrap();
    }
    let reader = SharedBackend::attach(&ns, None).unwrap();
    assert_eq!(mapped(&reader), 32);
    assert_eq!(reader.store.cache_sweeps.load(Ordering::Relaxed), 1);

    for _ in 0..8 {
        owner.store.allocate(false).unwrap();
    }
    assert_eq!(reader.stats().live_chunks, 40);
    assert_eq!(mapped(&reader), 40);
    assert_eq!(reader.store.cache_sweeps.load(Ordering::Relaxed), 2);
}

#[test]
fn test_acknowledge() {
    let ns = test_namespace();
    let backend = SharedBackend::create(&ns, 4096, None).unwrap();

    let handle = backend.append(b"ack test").unwrap();
    assert!(backend.acknowledge(&handle));
}

// ── Chunk overflow ───────────────────────────────────────────────────────

#[test]
fn test_chunk_overflow_to_next() {
    let ns = test_namespace();
    let chunk_size = CHUNK_HEADER_SIZE + 128; // Only 128 bytes of data space
    let backend = SharedBackend::create(&ns, chunk_size, None).unwrap();

    let data = vec![0xABu8; 100];
    let h1 = backend.append(&data).unwrap();
    assert_eq!(h1.page_id, 0);

    // This should overflow to chunk 1
    let h2 = backend.append(&data).unwrap();
    assert_eq!(h2.page_id, 1);

    assert_eq!(backend.resolve(&h1, Some(30_000)).unwrap(), data.as_slice());
    assert_eq!(backend.resolve(&h2, Some(30_000)).unwrap(), data.as_slice());
}

// ── Backpressure ─────────────────────────────────────────────────────────

#[test]
fn test_max_chunks_backpressure() {
    let ns = test_namespace();
    let chunk_size = CHUNK_HEADER_SIZE + 64; // 64 bytes of data space
                                             // Allow max 2 chunks (chunk 0 + chunk 1)
    let backend = SharedBackend::create(&ns, chunk_size, Some(2)).unwrap();

    // Fill chunk 0
    let _h1 = backend.append(&[0xAAu8; 60]).unwrap();
    // Overflow to chunk 1
    let _h2 = backend.append(&[0xBBu8; 60]).unwrap();
    // Chunk 1 full — should fail because max_chunks=2
    let result = backend.append(&[0xCCu8; 60]);
    assert!(result.is_err());
}

// ── Validation ───────────────────────────────────────────────────────────

#[test]
fn test_chunk_size_validation() {
    let ns = test_namespace();
    // Too small
    assert!(SharedBackend::create(&ns, 32, None).is_err());
    // Zero
    assert!(SharedBackend::create(&ns, 0, None).is_err());
    // Exactly header size (no data space)
    assert!(SharedBackend::create(&ns, CHUNK_HEADER_SIZE, None).is_err());
}

// ── Crash recovery ───────────────────────────────────────────────────────

#[test]
fn test_cleanup_namespace() {
    let ns = test_namespace();

    // Create and populate, then drop normally so files are cleaned up
    {
        let backend = SharedBackend::create(&ns, 4096, None).unwrap();
        backend.append(b"some data").unwrap();
    }

    // Re-create to simulate orphaned files (Drop ran, files are gone,
    // but we create fresh ones and then clean them via cleanup_namespace)
    {
        let backend = SharedBackend::create(&ns, 4096, None).unwrap();
        backend.append(b"orphaned data").unwrap();
        // Manually unmap chunks without unlinking shm files
        // to simulate a crash where Drop doesn't run.
        backend.store.chunks.write().clear();
        // Now call cleanup_namespace while the ctrl file still exists
        SharedBackend::cleanup_namespace(&ns).unwrap();
    }
    // Files cleaned by cleanup_namespace above; Drop will try to unlink
    // again but that's a harmless no-op.

    // Creating a new one with the same namespace should work
    let _backend = SharedBackend::create(&ns, 4096, None).unwrap();
}

// ── Concurrent stress tests ──────────────────────────────────────────────

#[test]
fn test_concurrent_append() {
    let ns = test_namespace();
    let backend = Arc::new(SharedBackend::create(&ns, 8192, None).unwrap());

    let num_threads = 4;
    let writes_per_thread = 50;
    let mut join_handles = Vec::new();

    for t in 0..num_threads {
        let b = Arc::clone(&backend);
        join_handles.push(std::thread::spawn(move || {
            let mut handles = Vec::new();
            for i in 0..writes_per_thread {
                let payload = format!("t{}-msg{}", t, i);
                let h = b
                    .append(payload.as_bytes())
                    .expect("concurrent append failed");
                handles.push((h, payload));
            }
            handles
        }));
    }

    let all_results: Vec<_> = join_handles
        .into_iter()
        .flat_map(|jh| jh.join().unwrap())
        .collect();

    assert_eq!(all_results.len(), num_threads * writes_per_thread);

    // Verify all entries resolve correctly
    for (handle, expected) in &all_results {
        let data = backend
            .resolve(handle, Some(30_000))
            .expect("concurrent resolve failed");
        assert_eq!(data, expected.as_bytes(), "data corruption detected");
    }
}

#[test]
fn test_concurrent_append_and_resolve() {
    let ns = test_namespace();
    let backend = Arc::new(SharedBackend::create(&ns, 8192, None).unwrap());

    // Phase 1: pre-populate some data
    let mut seed_handles = Vec::new();
    for i in 0..20 {
        let payload = format!("seed-{}", i);
        let h = backend.append(payload.as_bytes()).unwrap();
        seed_handles.push((h, payload));
    }

    let seed_handles = Arc::new(seed_handles);
    let mut join_handles = Vec::new();

    // Spawn writers
    for t in 0..2 {
        let b = Arc::clone(&backend);
        join_handles.push(std::thread::spawn(move || {
            for i in 0..50 {
                let payload = format!("writer{}-{}", t, i);
                b.append(payload.as_bytes()).expect("writer append failed");
            }
        }));
    }

    // Spawn readers (resolving seed handles)
    for _ in 0..2 {
        let b = Arc::clone(&backend);
        let seeds = Arc::clone(&seed_handles);
        join_handles.push(std::thread::spawn(move || {
            for (handle, expected) in seeds.iter() {
                let data = b
                    .resolve(handle, Some(30_000))
                    .expect("reader resolve failed during concurrent writes");
                assert_eq!(data, expected.as_bytes());
            }
        }));
    }

    for jh in join_handles {
        jh.join().unwrap();
    }
}

#[test]
fn test_concurrent_lifecycle() {
    let ns = test_namespace();
    let backend = Arc::new(SharedBackend::create(&ns, 4096, None).unwrap());

    let num_threads = 4;
    let writes_per_thread = 30;

    // Phase 1: concurrent writes
    let mut join_handles = Vec::new();
    for t in 0..num_threads {
        let b = Arc::clone(&backend);
        join_handles.push(std::thread::spawn(move || {
            let mut handles = Vec::new();
            for i in 0..writes_per_thread {
                let payload = format!("lc{}-{}", t, i);
                let h = b.append(payload.as_bytes()).unwrap();
                handles.push(h);
            }
            handles
        }));
    }

    let all_handles: Vec<_> = join_handles
        .into_iter()
        .flat_map(|jh| jh.join().unwrap())
        .collect();

    // Phase 2: concurrent acknowledge
    let all_handles = Arc::new(all_handles);
    let mut ack_threads = Vec::new();
    let chunk_size = all_handles.len() / num_threads;
    for t in 0..num_threads {
        let b = Arc::clone(&backend);
        let handles = Arc::clone(&all_handles);
        ack_threads.push(std::thread::spawn(move || {
            let start = t * chunk_size;
            let end = if t == num_threads - 1 {
                handles.len()
            } else {
                start + chunk_size
            };
            for h in &handles[start..end] {
                b.acknowledge(h);
            }
        }));
    }

    for jh in ack_threads {
        jh.join().unwrap();
    }

    // Phase 3: cleanup (with 0ms decay for immediate recycling)
    let recycled = backend.cleanup_chunks(Some(30_000), 0);

    // Should have recycled some non-active chunks
    assert!(
        recycled > 0 || all_handles.iter().all(|h| h.page_id == 0),
        "Expected chunks to be recycled (recycled={}, but not all on chunk 0)",
        recycled
    );
}

// ── CAS shard pool ───────────────────────────────────────────────────────

#[test]
fn test_multishard_writes_all_resolve() {
    let ns = test_namespace();
    SharedBackend::cleanup_namespace(&ns).ok();

    let backend = Arc::new(SharedBackend::create(&ns, 32 * 1024 * 1024, None).unwrap());

    // 16 threads — exercises all 8 shards (≈2 threads per shard)
    let thread_handles: Vec<_> = (0..16u8)
        .map(|i| {
            let backend = Arc::clone(&backend);
            let data = vec![i; 4096];
            std::thread::spawn(move || {
                (0..100)
                    .map(|_| backend.append(&data).unwrap())
                    .collect::<Vec<_>>()
            })
        })
        .collect();

    let all_handles: Vec<_> = thread_handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();

    assert_eq!(all_handles.len(), 1600, "expected 16 × 100 handles");

    // All handles must resolve — data must be readable from any chunk
    for handle in &all_handles {
        assert!(
            backend.resolve(handle, Some(30_000)).is_some(),
            "handle failed to resolve: {:?}",
            handle
        );
    }
}

// ── Version mismatch ─────────────────────────────────────────────────────

#[test]
fn test_version_mismatch_rejected() {
    let ns = test_namespace();
    SharedBackend::cleanup_namespace(&ns).ok();

    // Create a valid store — keep it alive so shm files are not unlinked on drop
    let backend = SharedBackend::create(&ns, 1024 * 1024, None).unwrap();

    // Change the version while the creator is live
    backend.store.ctrl.version.store(999, Ordering::SeqCst);

    let result = SharedBackend::attach(&ns, None);
    assert!(matches!(result, Err(BlobError::IncompatibleVersion)));

    drop(backend); // unlinks shm files
    SharedBackend::cleanup_namespace(&ns).ok();
}

// ── Helpers for the crash and limit tests ────────────────────────────────

const HEADER: usize = CHUNK_HEADER_SIZE;

fn persistent(max_chunks: Option<u32>, store_id: u64) -> SharedOptions {
    SharedOptions {
        max_chunks,
        store_id,
        unlink_on_drop: false,
    }
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let start = std::time::Instant::now();
    while !done() {
        assert!(start.elapsed().as_secs() < 10, "timed out waiting for {what}");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// Run `f` on another thread, and fail instead of hanging if it takes too long.
fn with_timeout<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || tx.send(f()));
    rx.recv_timeout(std::time::Duration::from_secs(30))
        .expect("timed out or panicked")
}

fn exists(name: &str) -> bool {
    Mapping::open(name, 1).is_ok()
}

fn mapped(backend: &SharedBackend) -> usize {
    backend.store.chunks.read().len()
}

// ── 8.1: accounting, sealing, shard heads ────────────────────────────────

#[test]
fn chunk_is_not_freed_while_a_writer_is_copying() {
    let b = SharedBackend::create(&test_namespace(), HEADER + 128, None).unwrap();
    let done = b.append_on(0, &[1; 40]).unwrap();

    // A second writer has reserved space and is still copying.
    let chunk = b.store.chunk(done.page_id).unwrap().unwrap();
    let unfinished = chunk.reserve(8).unwrap();

    // Move on, so that the chunk is sealed, and read everything that was finished.
    b.append_on(0, &[2; 100]).unwrap();
    assert!(chunk.usage().sealed());
    b.acknowledge(&done);
    assert_eq!(b.cleanup_chunks(None, 0), 0, "freed under a writer");

    // The writer finishes, and its entry is read like any other.
    let offset = chunk.write(unfinished, &[3; 8]);
    let late = OverflowHandle::new(chunk.id, offset, 8, chunk.generation);
    assert_eq!(b.resolve(&late, None).unwrap(), [3; 8]);
    b.acknowledge(&late);
    assert_eq!(b.cleanup_chunks(None, 0), 1);
}

#[test]
fn ttl_and_late_writer_cannot_both_win() {
    for expire_first in [true, false] {
        let b = SharedBackend::create(&test_namespace(), HEADER + 128, None).unwrap();
        let chunk = b.store.chunk(0).unwrap().unwrap();
        let reservation = chunk.reserve(8).unwrap();
        chunk.sealed_at(1);
        chunk.seal();
        if expire_first {
            assert_eq!(b.cleanup_chunks(Some(1000), 0), 1);
        }

        let offset = chunk.write(reservation, &[3; 8]);
        let handle = OverflowHandle::new(chunk.id, offset, 8, chunk.generation);
        assert_eq!(chunk.finish_write(handle.timestamp), !expire_first);
        if !expire_first {
            assert_eq!(b.cleanup_chunks(Some(1000), 0), 0);
            assert_eq!(b.resolve(&handle, None).unwrap(), [3; 8]);
            assert!(chunk.expire(handle.timestamp + 1001, 1000));
        }
    }
}

#[test]
fn stale_head_cannot_append_before_directory_publication() {
    let ns = test_namespace();
    let b = SharedBackend::create(&ns, HEADER + 128, None).unwrap();
    let index = b.store.prepare_allocation(now_ms()).unwrap();
    let lock = b.store.lock_for_creation().unwrap();
    b.store.claim_slot(&lock, index, 17, 2).unwrap();
    let name = b.chunk_object_name(17);
    let pending = Chunk::create(&name, HEADER + 128, 17, 2, false, Some(lock)).unwrap();
    pending.publish(index);
    b.store.ctrl.shard_heads[0].store(17, Ordering::SeqCst);

    let writer = SharedBackend::attach(&ns, None).unwrap();
    let h = writer.append_on(0, b"published").unwrap();
    assert_ne!(h.page_id, 17);
    assert_eq!(pending.usage().entries(), 0);
    assert!(!writer.store.chunks.read().contains_key(&17));
    assert!(b.store.settle_slots(now_ms() + 60_000));
    assert!(!exists(&name));
    assert_eq!(b.resolve(&h, None).unwrap(), b"published");
}

#[test]
fn shard_pointing_at_an_unusable_chunk_moves_on() {
    let ns = test_namespace();
    let b = SharedBackend::create(&ns, HEADER + 1024, None).unwrap();
    let head = &b.store.ctrl.shard_heads[3];

    // Missing: this ID was never allocated.
    head.store(77, Ordering::SeqCst);
    let h = b.append_on(3, b"missing").unwrap();
    assert_eq!(b.resolve(&h, None).unwrap(), b"missing");
    assert_ne!(h.page_id, 77);

    // Sealed: there is room, but it must never be reopened.
    let sealed = b.store.chunk(h.page_id).unwrap().unwrap();
    sealed.seal();
    let h = b.append_on(3, b"sealed").unwrap();
    assert_ne!(h.page_id, sealed.id);

    // Not ready: the object exists, but its creator hasn't published it.
    let _raw = Chunk::create(&b.chunk_object_name(500), HEADER + 1024, 500, 1, false, None).unwrap();
    head.store(500, Ordering::SeqCst);
    let h = b.append_on(3, b"not ready").unwrap();
    assert_ne!(h.page_id, 500);
    shm::unlink(&b.chunk_object_name(500));

    // Freed, with the chunk still mapped here.
    b.append_on(3, &[0; 1024]).unwrap(); // moves on
    b.acknowledge(&h);
    assert!(b.cleanup_chunks(None, 0) >= 1);
    head.store(h.page_id, Ordering::SeqCst);
    let again = b.append_on(3, b"freed").unwrap();
    assert_eq!(b.resolve(&again, None).unwrap(), b"freed");
}

#[test]
fn sealing_a_chunk_that_other_shards_use_moves_them_on() {
    let b = SharedBackend::create(&test_namespace(), HEADER + 1000, None).unwrap();
    let h0 = b.append_on(0, &[0; 100]).unwrap();
    let h1 = b.append_on(1, &[1; 100]).unwrap();
    assert_eq!(h0.page_id, h1.page_id, "shards start on the same chunk");

    // Shard 0 leaves for a message that doesn't fit. Shard 1's next one would fit.
    let big = b.append_on(0, &[2; 900]).unwrap();
    assert_ne!(big.page_id, h0.page_id);
    let h2 = b.append_on(1, &[3; 100]).unwrap();
    assert_ne!(h2.page_id, h0.page_id, "wrote to a sealed chunk");

    b.acknowledge(&h0);
    assert_eq!(b.cleanup_chunks(None, 0), 0);
    b.acknowledge(&h1);
    assert_eq!(b.cleanup_chunks(None, 0), 1);
    assert_eq!(b.resolve(&h2, None).unwrap(), [3; 100]);
}

#[test]
fn chunk_left_open_by_a_dead_writer_is_sealed_and_freed() {
    let b = SharedBackend::create(&test_namespace(), HEADER + 128, None).unwrap();
    let h = b.append_on(0, &[1; 40]).unwrap();
    // The writer moved its shard to a new chunk, and died before sealing the old one.
    let next = b.store.allocate(false).unwrap();
    b.store.ctrl.shard_heads[0].store(next.id, Ordering::SeqCst);

    assert_eq!(b.cleanup_chunks(None, 0), 0, "still unread");
    assert_eq!(b.stale_chunks(0).len(), 1);
    b.acknowledge(&h);
    assert_eq!(b.cleanup_chunks(None, 0), 1);
}

// ── 8.5: the limit counts chunks that exist now ──────────────────────────

#[test]
fn limit_allows_unbounded_data_over_time() {
    let ns = test_namespace();
    let producer = SharedBackend::create(&ns, HEADER + 1000, Some(2)).unwrap();
    let consumer = SharedBackend::attach(&ns, None).unwrap();
    for i in 0..500u32 {
        let h = producer.append(&[i as u8; 400]).unwrap_or_else(|e| {
            producer.debug_chunks();
            panic!("append {i}: {e}")
        });
        assert_eq!(consumer.resolve(&h, None).unwrap(), [i as u8; 400]);
        assert!(consumer.acknowledge(&h));
        if i % 2 == 0 {
            consumer.cleanup_chunks(None, 0);
        }
        assert!(producer.chunk_count() <= 2);
        assert!(mapped(&producer) <= 4 && mapped(&consumer) <= 4);
    }
}

#[test]
fn allocation_releases_unlinked_mappings_before_reserving_space() {
    let ns = test_namespace();
    let producer = SharedBackend::create(&ns, HEADER + 100, Some(2)).unwrap();
    let first = producer.append_on(0, &[1; 60]).unwrap();
    producer.append_on(0, &[2; 60]).unwrap();
    producer.worker.stop();
    producer.worker.jobs.lock().prefault.clear();
    let cached = Arc::downgrade(&producer.store.chunk(first.page_id).unwrap().unwrap());
    let consumer = SharedBackend::attach(&ns, None).unwrap();
    assert!(consumer.acknowledge(&first));
    assert_eq!(consumer.cleanup_chunks(None, 0), 1);
    assert!(cached.upgrade().is_some());

    assert!(producer.store.prepare_allocation(now_ms()).is_some());
    assert!(cached.upgrade().is_none());
    assert_eq!(mapped(&producer), 1);
}

#[test]
fn appends_at_the_limit_reclaim_read_chunks_without_a_cleanup_thread() {
    let b = SharedBackend::create(&test_namespace(), HEADER + 1000, Some(2)).unwrap();
    for i in 0..100 {
        let h = b.append(&[7; 600]).unwrap_or_else(|e| panic!("append {i}: {e}"));
        b.acknowledge(&h);
    }
}

#[test]
fn limit_applies_to_processes_that_only_attached() {
    let ns = test_namespace();
    let _creator = SharedBackend::create(&ns, HEADER + 64, Some(2)).unwrap();
    let b = SharedBackend::attach(&ns, None).unwrap();
    b.append(&[1; 60]).unwrap();
    b.append(&[2; 60]).unwrap();
    assert!(matches!(b.append(&[3; 60]), Err(BlobError::OutOfMemory)));

    // Senders keep retrying. That must not use up chunk IDs.
    let ids = b.store.ctrl.next_seq.load(Ordering::SeqCst);
    for _ in 0..50 {
        assert!(b.append(&[3; 60]).is_err());
    }
    assert_eq!(b.store.ctrl.next_seq.load(Ordering::SeqCst), ids);
}

#[test]
fn own_limit_is_stricter_only_for_this_process() {
    let ns = test_namespace();
    let creator = SharedBackend::create(&ns, HEADER + 64, Some(3)).unwrap();
    let strict = SharedBackend::attach(&ns, Some(1)).unwrap();
    strict.append(&[1; 60]).unwrap();
    assert!(strict.append(&[1; 60]).is_err());
    creator.append(&[1; 60]).unwrap();
    creator.append(&[1; 60]).unwrap();
    assert!(creator.append(&[1; 60]).is_err());
}

#[test]
fn slots_of_processes_that_died_midway_are_recovered() {
    let ns = test_namespace();
    let b = SharedBackend::create(&ns, HEADER + 64, Some(3)).unwrap();
    let long_ago = now_ms() - 60_000;
    let ctrl = &b.store.ctrl;
    b.append(&[1; 60]).unwrap();

    // One died while allocating chunk 100, another while freeing chunk 101.
    for id in [100, 101] {
        Chunk::create(&b.chunk_object_name(id), HEADER + 64, id, 1, false, None)
            .unwrap()
            .publish((id - 99) as usize);
    }
    b.worker.stop(); // no prefetching while we edit the directory
    b.store.ctrl.slots_used.store(3, Ordering::SeqCst);
    for i in 1..3 {
        if let Slot::Ready { id, .. } = ctrl.slot(i) {
            b.store.unlink_chunk(id);
        }
    }
    let dead = Slot::Allocating {
        id: 100,
        generation: 1,
    };
    ctrl.allocation_ms[1].store(long_ago, Ordering::SeqCst);
    ctrl.slots[1].store(dead.pack(), Ordering::SeqCst);
    ctrl.slots[2].store(Slot::Freeing { id: 101, generation: 1 }.pack(), Ordering::SeqCst);
    assert_eq!(b.chunk_count(), 3);

    b.append(&[2; 60]).unwrap();
    b.append(&[3; 60]).unwrap();
    assert!(b.append(&[4; 60]).is_err());
    assert!(!exists(&b.chunk_object_name(100)) && !exists(&b.chunk_object_name(101)));

    // Had the allocator only been slow, it would now find that it lost its slot.
    assert!(!ctrl.swap_slot(1, dead, Slot::Ready { id: 100, generation: 1 }));
}

#[test]
fn wrapped_id_never_publishes_a_tentative_claim() {
    let ns = test_namespace();
    let b = SharedBackend::create(&ns, HEADER + 64, Some(2)).unwrap();
    let h = b.append(b"live").unwrap();
    let index = b.store.prepare_allocation(now_ms()).unwrap();
    let lock = b.store.lock_for_creation().unwrap();
    assert!(b.store.claim_slot(&lock, index, h.page_id, 2).is_none());
    assert_eq!(b.store.ctrl.slot(index), Slot::Free);
    drop(lock);

    b.store.settle_slots(now_ms() + 60_000);
    let reader = SharedBackend::attach(&ns, None).unwrap();
    assert_eq!(reader.resolve(&h, None).unwrap(), b"live");
}

#[test]
fn week_old_allocation_is_recovered_on_reopen() {
    let ns = test_namespace();
    let b = SharedBackend::create_with(&ns, HEADER + 64, 1.0, persistent(Some(2), 0)).unwrap();
    let index = b.store.prepare_allocation(now_ms()).unwrap();
    let lock = b.store.lock_for_creation().unwrap();
    b.store.claim_slot(&lock, index, 42, 1).unwrap();
    drop(lock);
    let since = &b.store.ctrl.allocation_ms[index];
    since.store(now_ms() + 1000, Ordering::SeqCst);
    assert!(!b.store.settle_slots(now_ms()));
    since.store(now_ms() - 7 * 86_400_000, Ordering::SeqCst);
    drop(b);

    let reopened = SharedBackend::attach(&ns, None).unwrap();
    reopened.append(&[1; 60]).unwrap();
    reopened.append(&[2; 60]).unwrap();
    assert_eq!(reopened.stats().entries, 2);
    SharedBackend::cleanup_namespace(&ns).unwrap();
}

#[test]
fn a_running_allocation_is_left_alone() {
    let b = SharedBackend::create(&test_namespace(), HEADER + 64, Some(2)).unwrap();
    let busy = Slot::Allocating {
        id: 9,
        generation: 1,
    };
    b.store.ctrl.allocation_ms[1].store(now_ms(), Ordering::SeqCst);
    b.store.ctrl.slots_used.store(2, Ordering::SeqCst);
    assert!(b.store.ctrl.swap_slot(1, Slot::Free, busy));
    b.append(&[1; 60]).unwrap();
    assert!(b.append(&[1; 60]).is_err());
    b.cleanup_chunks(None, 0);
    assert_eq!(b.store.ctrl.slot(1), busy);
}

/// At the limit, only idle shards' open chunks are left, and none has room.
#[test]
fn full_store_of_open_chunks_can_still_drain() {
    let b = SharedBackend::create(&test_namespace(), HEADER + 1000, Some(2)).unwrap();
    b.append_on(0, &[0; 600]).unwrap();
    let second = b.store.allocate(false).unwrap();
    b.store.ctrl.shard_heads[1].store(second.id, Ordering::SeqCst);
    b.append_on(1, &[1; 500]).unwrap();

    // Shard 2 can't get in, but a small message still can.
    assert!(b.append_on(2, &[2; 700]).is_err());
    b.append_on(2, &[2; 100]).unwrap();

    // Nobody will ever acknowledge the first message. It can be found and freed.
    let stale = b.stale_chunks(0);
    assert_eq!(stale.len(), 1);
    assert!(b.free_chunk(stale[0]));
    b.append_on(2, &[2; 700]).unwrap();
}

/// An idle shard's open chunk holds an entry whose reader died. It must not take up
/// part of the limit forever, even while the other chunks do drain.
#[test]
fn idle_open_chunk_with_a_lost_entry_is_sealed_at_the_limit() {
    let b = SharedBackend::create(&test_namespace(), HEADER + 1000, Some(2)).unwrap();
    b.append_on(0, &[0; 100]).unwrap();
    wait_until("shard 1 to get both chunks", || {
        let sent = [1, 2].map(|n| b.append_on(1, &[n; 1000]));
        sent.iter().flatten().for_each(|h| {
            b.acknowledge(h);
        });
        b.stale_chunks(0).into_iter().for_each(|c| {
            b.free_chunk(c);
        });
        sent.iter().all(|s| s.is_ok())
    });
}

#[test]
fn fully_read_open_chunk_makes_room_for_a_larger_message() {
    let b = SharedBackend::create(&test_namespace(), HEADER + 1000, Some(1)).unwrap();
    let h = b.append_on(0, &[0; 600]).unwrap();
    assert!(b.append_on(0, &[1; 700]).is_err());
    b.acknowledge(&h);
    let h = b.append_on(1, &[1; 700]).unwrap();
    assert_eq!(b.resolve(&h, None).unwrap(), [1; 700]);
}

#[test]
fn stale_retirement_and_recovery_cannot_touch_a_reused_slot() {
    let ns = test_namespace();
    let b = SharedBackend::create(&ns, HEADER + 64, Some(1)).unwrap();
    let old = b.store.chunk(0).unwrap().unwrap();
    old.seal();
    let stale = Slot::Freeing { id: old.id, generation: old.generation };
    assert!(b.store.retire(0, &old));
    b.store.ctrl.next_seq.store(b.store.id_modulus, Ordering::SeqCst);
    let h = b.append(b"replacement").unwrap();
    assert_eq!((h.page_id, h.generation), (0, 2));

    assert!(!b.store.retire(0, &old));
    assert!(!b.store.discard(0, stale));
    assert_eq!(b.stats().sealed_chunks, 0);
    let reader = SharedBackend::attach(&ns, None).unwrap();
    assert_eq!(reader.resolve(&h, None).unwrap(), b"replacement");
}

#[test]
fn chunk_ids_wrap_around_with_a_new_generation() {
    let ns = test_namespace();
    // No prefetch: it could take an ID before the test sets the sequence.
    let b = SharedBackend::create_with(&ns, HEADER + 64, 1.0, persistent(None, 0)).unwrap();
    let old = b.append(&[1; 60]).unwrap();
    assert_eq!((old.page_id, old.generation), (0, 1));

    // Chunk 0 still exists, so the next ID to use after the last one is 1.
    let last = b.store.id_modulus - 1;
    b.store.ctrl.next_seq.store(last, Ordering::SeqCst);
    let h1 = b.append(&[2; 60]).unwrap();
    let h2 = b.append(&[3; 60]).unwrap();
    assert_eq!(u64::from(h1.page_id), last);
    assert_ne!(h2.page_id, 0);
    assert_eq!(b.resolve(&old, None).unwrap(), [1; 60]);

    // Once it is gone, ID 0 comes back, and the old handle doesn't match it.
    b.acknowledge(&old);
    assert_eq!(b.cleanup_chunks(None, 0), 1);
    b.worker.stop();
    b.store
        .ctrl
        .next_seq
        .store(b.store.id_modulus, Ordering::SeqCst);
    let new = b.store.allocate(false).unwrap();
    assert_eq!((new.id, new.generation), (0, 2));
    assert!(b.resolve(&old, None).is_none());
    assert!(!b.acknowledge(&old));
    drop(b);
    SharedBackend::cleanup_namespace(&ns).unwrap();
}

#[test]
fn id_range_fits_the_longest_object_name() {
    assert_eq!(id_modulus("dmxp_ovf"), Some(u64::from(u32::MAX)));
    #[cfg(target_os = "macos")]
    {
        assert_eq!(id_modulus(&"n".repeat(19)), Some(100_000));
        assert_eq!(id_modulus(&"n".repeat(20)), None);
        let ns = "n".repeat(19);
        SharedBackend::cleanup_namespace(&ns).unwrap();
        let b = SharedBackend::create(&ns, HEADER + 64, None).unwrap();
        b.store.ctrl.next_seq.store(99_999, Ordering::SeqCst);
        b.append(&[1; 60]).unwrap();
        assert_eq!(b.append(&[1; 60]).unwrap().page_id, 99_999);
    }
}

// ── 8.6: creating and opening ────────────────────────────────────────────

#[test]
fn create_never_touches_an_existing_store() {
    let ns = test_namespace();
    let a = SharedBackend::create(&ns, 4096, None).unwrap();
    let h = a.append(b"keep me").unwrap();

    let again = SharedBackend::create(&ns, 8192, None);
    assert!(matches!(again, Err(BlobError::AlreadyExists)));
    let b = SharedBackend::attach(&ns, None).unwrap();
    assert_eq!(b.resolve(&h, None).unwrap(), b"keep me");
}

#[test]
fn half_made_store_cannot_be_opened() {
    let ns = test_namespace();
    let open = || SharedBackend::attach(&ns, None);
    assert!(matches!(open(), Err(BlobError::NotFound)));

    // Zeroed control file.
    let raw = CtrlFile::new(Mapping::create(&ctrl_name(&ns), CtrlFile::SIZE).unwrap()).unwrap();
    assert!(matches!(open(), Err(BlobError::NotReady)));
    // Both partial observations are possible before READY.
    raw.magic.store(CTRL_MAGIC, Ordering::SeqCst);
    assert!(matches!(open(), Err(BlobError::NotReady)));
    raw.magic.store(0, Ordering::SeqCst);
    raw.version.store(CTRL_VERSION, Ordering::SeqCst);
    assert!(matches!(open(), Err(BlobError::NotReady)));
    // Everything written except the final marker.
    raw.magic.store(CTRL_MAGIC, Ordering::SeqCst);
    raw.version.store(CTRL_VERSION, Ordering::SeqCst);
    assert!(matches!(open(), Err(BlobError::NotReady)));
    let create = SharedBackend::create(&ns, 4096, None);
    assert!(matches!(create, Err(BlobError::AlreadyExists)));

    SharedBackend::cleanup_namespace(&ns).unwrap();
    SharedBackend::create(&ns, 4096, None).unwrap();
}

#[test]
fn preliminary_v4_is_refused_and_can_be_cleaned_up() {
    let ns = test_namespace();
    let old_size = std::mem::offset_of!(Ctrl, allocation_ms);
    let ctrl = Mapping::create(&ctrl_name(&ns), old_size).unwrap();
    let name = legacy_chunk_name(&ns, 13);
    Mapping::create(&name, HEADER + 64).unwrap();
    // SAFETY: these aligned fields belong to the original v4 prefix.
    unsafe {
        ctrl.as_ptr().cast::<u64>().write(CTRL_MAGIC);
        ctrl.as_ptr().add(8).cast::<u32>().write(4);
        ctrl.as_ptr().add(16).cast::<u32>().write(1);
        ctrl.as_ptr().add(512).cast::<u64>().write(2 << 62 | 13);
    }
    assert!(matches!(SharedBackend::attach(&ns, None), Err(BlobError::IncompatibleVersion)));
    assert!(exists(&name));
    SharedBackend::cleanup_namespace(&ns).unwrap();
    assert!(!exists(&name));
}

#[test]
fn version_3_store_is_refused_untouched_and_can_be_deleted() {
    let ns = test_namespace();
    let ctrl = Mapping::create(&ctrl_name(&ns), 128).unwrap();
    // SAFETY: 128 bytes are mapped, and all writes are aligned and in bounds.
    unsafe {
        ctrl.as_ptr().cast::<u64>().write(CTRL_MAGIC);
        ctrl.as_ptr().add(8).cast::<u32>().write(3);
        ctrl.as_ptr().add(20).cast::<u32>().write(2); // chunk_count
    }
    for id in 0..2 {
        Mapping::create(&legacy_chunk_name(&ns, id), 4096).unwrap();
    }
    let open = SharedBackend::attach(&ns, None);
    assert!(matches!(open, Err(BlobError::IncompatibleVersion)));
    assert!(exists(&legacy_chunk_name(&ns, 0)) && exists(&legacy_chunk_name(&ns, 1)));

    SharedBackend::cleanup_namespace(&ns).unwrap();
    assert!(!exists(&legacy_chunk_name(&ns, 0)) && !exists(&legacy_chunk_name(&ns, 1)));
    SharedBackend::create(&ns, 4096, None).unwrap();
}

#[test]
fn legacy_stores_with_long_names_can_be_removed() {
    // Version 3 allowed up to 200 bytes; on macOS 23 is the longest that can hold data.
    let prefix = test_namespace();
    for len in [20, 23] {
        let ns = format!("{prefix:x<len$}");
        SharedBackend::cleanup_namespace(&ns).unwrap();
        let ctrl = Mapping::create(&ctrl_name(&ns), 128).unwrap();
        // SAFETY: aligned fields of a fresh version 3 control file.
        unsafe {
            ctrl.as_ptr().cast::<u64>().write(CTRL_MAGIC);
            ctrl.as_ptr().add(8).cast::<u32>().write(3);
            ctrl.as_ptr().add(20).cast::<u32>().write(1); // chunk_count
        }
        Mapping::create(&legacy_chunk_name(&ns, 0), 4096).unwrap();

        SharedBackend::cleanup_namespace(&ns).unwrap();
        assert!(!exists(&legacy_chunk_name(&ns, 0)) && !exists(&ctrl_name(&ns)));
    }
    // Longer than any name the platform can create: nothing to remove.
    SharedBackend::cleanup_namespace(&"x".repeat(200)).unwrap();
    for bad in ["", "a/b", &"x".repeat(201)] {
        assert!(SharedBackend::cleanup_namespace(bad).is_err());
    }
}

#[test]
fn legacy_chunks_with_high_ids_are_removed() {
    // Version 3 never reused IDs, so a long-running store's live chunks can have any.
    let ns = test_namespace();
    let ctrl = Mapping::create(&ctrl_name(&ns), 128).unwrap();
    let high = (1 << 20) + 2;
    // SAFETY: aligned fields of a fresh version 3 control file.
    unsafe {
        ctrl.as_ptr().cast::<u64>().write(CTRL_MAGIC);
        ctrl.as_ptr().add(8).cast::<u32>().write(3);
        ctrl.as_ptr().add(20).cast::<u32>().write(high + 1);
    }
    let name = legacy_chunk_name(&ns, high);
    Mapping::create(&name, 4096).unwrap();

    SharedBackend::cleanup_namespace(&ns).unwrap();
    let left = exists(&name);
    shm::unlink(&name);
    assert!(!left);
}

#[test]
fn forked_processes_get_different_instances() {
    // Both children start with a copy of whatever the parent has already set up.
    random_u64().unwrap();
    let _ = std::collections::HashMap::<u8, u8>::new();
    let value_in_child = || {
        let mut fds = [0; 2];
        let mut bytes = [0u8; 8];
        // SAFETY: `fds` has room for both ends. The child only reads a device,
        // writes to the pipe and exits.
        unsafe {
            assert_eq!(libc::pipe(fds.as_mut_ptr()), 0);
            let child = libc::fork();
            if child == 0 {
                let value = random_u64().unwrap_or(0).to_ne_bytes();
                libc::write(fds[1], value.as_ptr().cast(), 8);
                libc::_exit(0);
            }
            assert!(child > 0);
            libc::close(fds[1]);
            assert_eq!(libc::read(fds[0], bytes.as_mut_ptr().cast(), 8), 8);
            libc::close(fds[0]);
            libc::waitpid(child, std::ptr::null_mut(), 0);
        }
        u64::from_ne_bytes(bytes)
    };
    assert_ne!(value_in_child(), value_in_child());
}

#[test]
fn newer_store_is_incompatible_whatever_its_state() {
    let ns = test_namespace();
    let _b = SharedBackend::create(&ns, 4096, None).unwrap();
    let raw = CtrlFile::new(Mapping::open(&ctrl_name(&ns), CtrlFile::SIZE).unwrap()).unwrap();
    raw.version.store(CTRL_VERSION + 1, Ordering::SeqCst);
    for state in [0, CTRL_READY + 1, CTRL_READY] {
        raw.state.store(state, Ordering::SeqCst);
        // `NotReady` would invite the caller to delete it.
        let open = SharedBackend::attach(&ns, None);
        assert!(matches!(open, Err(BlobError::IncompatibleVersion)), "state {state:#x}");
    }
}

#[test]
fn cleanup_refuses_a_newer_store() {
    let ns = test_namespace();
    let b = SharedBackend::create_with(&ns, 4096, 0.8, persistent(None, 0)).unwrap();
    let handle = b.append(&[7; 100]).unwrap();
    let chunk = b.chunk_object_name(handle.page_id);
    let state = b.store.ctrl.state.load(Ordering::SeqCst);
    for version in [CTRL_VERSION + 1, u32::MAX] {
        b.store.ctrl.version.store(version, Ordering::SeqCst);
        let result = SharedBackend::cleanup_namespace(&ns);
        assert!(matches!(result, Err(BlobError::IncompatibleVersion)), "{version}: {result:?}");
        assert!(exists(&ctrl_name(&ns)) && exists(&chunk));
        assert_eq!(b.store.ctrl.state.load(Ordering::SeqCst), state);
        assert_eq!(b.resolve(&handle, None).unwrap(), [7; 100]);
    }
    b.store.ctrl.version.store(CTRL_VERSION, Ordering::SeqCst);
    SharedBackend::cleanup_namespace(&ns).unwrap();
    assert!(!exists(&ctrl_name(&ns)) && !exists(&chunk));

    // It may also have a smaller control file than ours.
    let small = Mapping::create(&ctrl_name(&ns), 128).unwrap();
    // SAFETY: aligned fields of a fresh 128-byte mapping.
    unsafe {
        small.as_ptr().cast::<u64>().write(CTRL_MAGIC);
        small.as_ptr().add(8).cast::<u32>().write(CTRL_VERSION + 1);
    }
    let result = SharedBackend::cleanup_namespace(&ns);
    let kept = exists(&ctrl_name(&ns));
    shm::unlink(&ctrl_name(&ns));
    NamespaceLock::acquire(&ns).unwrap().remove();
    assert!(matches!(result, Err(BlobError::IncompatibleVersion)) && kept);
}

#[test]
fn store_id_is_checked() {
    let ns = test_namespace();
    let _a = SharedBackend::create_with(
        &ns,
        4096,
        0.8,
        SharedOptions {
            store_id: 42,
            unlink_on_drop: true,
            ..Default::default()
        },
    )
    .unwrap();
    let open = |id| SharedBackend::open_with(&ns, 0.8, persistent(None, id));
    assert_eq!(open(42).unwrap().store_id(), 42);
    assert!(open(0).is_ok(), "0 skips the check");
    assert!(matches!(open(43), Err(BlobError::StoreIdMismatch)));
}

#[test]
fn store_outlives_its_creator_unless_asked_otherwise() {
    let ns = test_namespace();
    let a = SharedBackend::create_with(&ns, 4096, 0.8, persistent(None, 1)).unwrap();
    let h = a.append(b"still here").unwrap();
    drop(a);

    let b = SharedBackend::attach(&ns, None).unwrap();
    assert_eq!(b.resolve(&h, None).unwrap(), b"still here");
    let name = b.chunk_object_name(h.page_id);
    assert!(exists(&name));
    drop(b);
    SharedBackend::cleanup_namespace(&ns).unwrap();
    assert!(!exists(&name));

    // With unlink_on_drop, a store that has since taken over the name is spared.
    let old = SharedBackend::create(&ns, 4096, None).unwrap();
    SharedBackend::cleanup_namespace(&ns).unwrap();
    let new = SharedBackend::create(&ns, 4096, None).unwrap();
    let h = new.append(b"mine").unwrap();
    drop(old);
    let c = SharedBackend::attach(&ns, None).unwrap();
    assert_eq!(c.resolve(&h, None).unwrap(), b"mine");
}

#[test]
fn retired_store_cannot_unlink_replacement_chunks() {
    let ns = test_namespace();
    let old = SharedBackend::create(&ns, HEADER + 100, None).unwrap();
    let first = old.append_on(0, &[1; 60]).unwrap();
    let second = old.append_on(0, &[2; 60]).unwrap();
    old.append_on(0, &[3; 60]).unwrap();
    SharedBackend::cleanup_namespace(&ns).unwrap();

    let new = SharedBackend::create(&ns, HEADER + 100, None).unwrap();
    let a = new.append_on(0, &[4; 60]).unwrap();
    let b = new.append_on(0, &[5; 60]).unwrap();
    assert_eq!((a.page_id, b.page_id), (first.page_id, second.page_id));
    assert!(old.free_chunk(ChunkRef { id: first.page_id, generation: first.generation }));
    assert!(old.acknowledge(&second));
    assert_eq!(old.cleanup_chunks(None, 0), 1);

    let reader = SharedBackend::attach(&ns, None).unwrap();
    assert_eq!(reader.resolve(&a, None).unwrap(), [4; 60]);
    assert_eq!(reader.resolve(&b, None).unwrap(), [5; 60]);
}

#[test]
fn deletion_cancels_pending_creation_and_publication() {
    let ns = test_namespace();
    let b = SharedBackend::create(&ns, HEADER + 64, None).unwrap();
    let ctrl = &b.store.ctrl;
    let slot = b.store.prepare_allocation(now_ms()).unwrap();
    let claim = Slot::Allocating { id: 1, generation: 1 };
    let lock = b.store.lock_for_creation().unwrap();
    assert!(ctrl.swap_slot(slot, Slot::Free, claim));
    let name = b.chunk_object_name(1);
    let pending = Chunk::create(&name, HEADER + 64, 1, 1, false, Some(lock)).unwrap();

    SharedBackend::cleanup_namespace(&ns).unwrap();
    let _new = SharedBackend::create(&ns, HEADER + 64, None).unwrap();
    pending.publish(slot);
    assert!(!ctrl.swap_slot(slot, claim, Slot::Ready { id: 1, generation: 1 }));
    assert!(!exists(&name));
    assert!(matches!(b.store.lock_for_creation(), Err(BlobError::NotFound)));
}

#[test]
fn deleted_store_gets_no_new_chunks() {
    let ns = test_namespace();
    let b = SharedBackend::create(&ns, HEADER + 64, None).unwrap();
    let h = b.append(&[1; 40]).unwrap();
    SharedBackend::cleanup_namespace(&ns).unwrap();
    assert_eq!(b.resolve(&h, None).unwrap(), [1; 40]);
    assert!(matches!(b.append(&[1; 60]), Err(BlobError::NotFound)));
    assert!((0..5).all(|id| !exists(&b.chunk_object_name(id))));
}

#[test]
fn undersized_chunk_object_is_not_mapped() {
    let ns = test_namespace();
    let b = SharedBackend::create(&ns, 1024 * 1024, None).unwrap();
    let _small = Mapping::create(&b.chunk_object_name(50), 4096).unwrap();
    let handle = OverflowHandle::new(50, 900_000, 1000, 1);
    assert!(b.resolve(&handle, None).is_none());
    assert!(!b.acknowledge(&handle));
    shm::unlink(&b.chunk_object_name(50));
}

#[test]
fn corrupt_handles_are_rejected() {
    let b = SharedBackend::create(&test_namespace(), 4096, None).unwrap();
    let good = b.append(b"x").unwrap();
    for (offset, size) in [(0, u32::MAX), (u32::MAX, 1), (u32::MAX, u32::MAX), (4000, 1)] {
        let bad = OverflowHandle {
            offset,
            size,
            ..good
        };
        assert!(b.resolve(&bad, None).is_none());
    }
    let no_chunk = OverflowHandle {
        page_id: NO_CHUNK,
        ..good
    };
    assert!(b.resolve(&no_chunk, None).is_none());
}

// ── 8.2 / 8.4: expiry and prefetching ────────────────────────────────────

#[test]
fn decay_starts_at_the_later_of_seal_and_final_ack() {
    for ack_first in [true, false] {
        let b = SharedBackend::create(&test_namespace(), HEADER + 128, None).unwrap();
        let h = b.append_on(0, &[1; 80]).unwrap();
        if ack_first {
            assert!(b.acknowledge(&h));
        }
        b.append_on(0, &[2; 80]).unwrap();
        if !ack_first {
            assert!(b.acknowledge(&h));
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(b.cleanup_chunks(None, 10), 1, "first sweep after decay");
    }
}

#[test]
fn without_a_ttl_unread_data_never_expires() {
    let b = SharedBackend::create(&test_namespace(), HEADER + 64, None).unwrap();
    let mut h = b.append_on(0, &[1; 60]).unwrap();
    // Make both the handle and the chunk look decades old.
    h.timestamp = 1;
    let chunk = b.store.chunk(h.page_id).unwrap().unwrap();
    chunk.sealed_at(1);
    b.append_on(0, &[2; 60]).unwrap();

    assert_eq!(b.cleanup_chunks(None, 0), 0);
    assert_eq!(b.resolve(&h, None).unwrap(), [1; 60]);
    assert!(b.resolve(&h, Some(30_000)).is_none());
    assert_eq!(b.cleanup_chunks(Some(30_000), 0), 1);
}

#[test]
fn prefetch_threshold_is_honoured_on_create_and_open() {
    for open in [false, true] {
        for (threshold, prefetches) in [(0.3, true), (1.0, false), (f32::NAN, false)] {
            let ns = test_namespace();
            let options = SharedOptions {
                unlink_on_drop: true,
                ..Default::default()
            };
            let creator_threshold = if open { 1.0 } else { threshold };
            let creator =
                SharedBackend::create_with(&ns, HEADER + 100, creator_threshold, options).unwrap();
            let opened =
                SharedBackend::open_with(&ns, threshold, SharedOptions::default()).unwrap();
            let b = if open { &opened } else { &creator };

            b.append(&[1; 20]).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(20));
            assert_eq!(b.chunk_count(), 1, "below the threshold");
            b.append(&[1; 20]).unwrap();
            if prefetches {
                wait_until("prefetch", || b.chunk_count() == 2);
            } else {
                b.append(&[1; 60]).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(20));
                assert_eq!(b.chunk_count(), 1);
            }
        }
    }
}

#[test]
fn shared_prefault_never_touches_the_pages() {
    // Writers may be copying into a published chunk, so even a read would race.
    // With access removed, any touch by us kills the child; kernel hints don't.
    let name = test_namespace();
    let len = shm::page_size() * 4;
    let map = Mapping::create(&name, len).unwrap();
    shm::unlink(&name);
    let mut status = 0;
    // SAFETY: the child changes and prefaults only its own copy of the mapping,
    // then exits.
    unsafe {
        let child = libc::fork();
        if child == 0 {
            if libc::mprotect(map.as_ptr().cast(), len, libc::PROT_NONE) != 0 {
                libc::_exit(1);
            }
            map.prefault_shared();
            libc::_exit(0);
        }
        assert!(child > 0);
        assert_eq!(libc::waitpid(child, &mut status, 0), child);
    }
    assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0, "status {status}");
}

#[test]
fn append_does_not_wait_for_the_prefetch() {
    let b = Arc::new(SharedBackend::create(&test_namespace(), HEADER + 100, None).unwrap());
    b.append_on(0, &[1; 10]).unwrap();
    // Prefetching needs this lock, so an append that prefetched itself would hang.
    let guard = b.store.advance_lock.lock();
    let b2 = Arc::clone(&b);
    with_timeout(move || b2.append_on(0, &[1; 85]).unwrap());
    assert_eq!(b.chunk_count(), 1);
    drop(guard);
    wait_until("prefetch", || b.chunk_count() == 2);
}

#[test]
fn chunks_prefetched_by_a_dead_process_are_used_or_trimmed() {
    let ns = test_namespace();
    let dead = SharedBackend::create_with(&ns, HEADER + 100, 0.8, persistent(Some(4), 0)).unwrap();
    for _ in 0..3 {
        dead.store.allocate(true).unwrap();
    }
    drop(dead); // doesn't clean up, just like a crash
    let b = SharedBackend::attach(&ns, None).unwrap();
    assert_eq!(b.chunk_count(), 4);
    let h = b.append(&[1; 100]).unwrap();
    b.append(&[1; 100]).unwrap();
    assert_eq!(h.page_id, 0);
    assert_eq!(b.chunk_count(), 4, "allocated despite having spares");

    std::thread::sleep(std::time::Duration::from_millis(SPARE_MIN_AGE_MS + 50));
    assert_eq!(b.cleanup_chunks(None, 0), 1);
    assert_eq!(b.chunk_count(), 3, "two in use and one spare");
    SharedBackend::cleanup_namespace(&ns).unwrap();
}

// ── 8.3: stale chunks ────────────────────────────────────────────────────

#[test]
fn stale_chunk_can_be_freed_once_and_disappears_everywhere() {
    let ns = test_namespace();
    let a = SharedBackend::create(&ns, HEADER + 100, None).unwrap();
    let b = SharedBackend::attach(&ns, None).unwrap();
    let lost = a.append_on(0, &[1; 70]).unwrap();
    assert!(b.resolve(&lost, None).is_some());
    let chunk = ChunkRef {
        id: lost.page_id,
        generation: lost.generation,
    };
    assert!(a.stale_chunks(0).is_empty());
    assert!(!a.free_chunk(chunk), "still open");

    a.append_on(0, &[2; 70]).unwrap();
    assert!(a.stale_chunks(60_000).is_empty(), "too young");
    assert_eq!(b.stale_chunks(0), [chunk]);
    let wrong = ChunkRef {
        generation: chunk.generation + 1,
        ..chunk
    };
    assert!(!b.free_chunk(wrong));

    // A read in progress in the other process still gets the right bytes.
    let reading = b.store.chunk(chunk.id).unwrap().unwrap();
    assert!(a.free_chunk(chunk));
    assert!(!a.free_chunk(chunk) && !b.free_chunk(chunk));
    assert_eq!(reading.read(lost.offset, lost.size).unwrap(), [1; 70]);
    drop(reading);

    assert!(b.resolve(&lost, None).is_none());
    assert!(!b.acknowledge(&lost));
    b.cleanup_chunks(None, 0);
    assert!(!b.store.chunks.read().contains_key(&chunk.id), "still mapped");
}

#[test]
fn lifetime_totals_survive_each_retirement_crash_point() {
    for completed_stores in 0..=2 {
        let ns = test_namespace();
        let b = SharedBackend::create(&ns, HEADER + 100, None).unwrap();
        let h = b.append_on(0, &[0; 60]).unwrap();
        b.append_on(0, &[1; 50]).unwrap();
        assert!(b.acknowledge(&h));
        assert_eq!(b.cleanup_chunks(None, 0), 1);

        let (index, chunk) = b.store.ready_chunks().next().unwrap();
        chunk.seal();
        let ctrl = &b.store.ctrl;
        let lock = NamespaceLock::acquire(&ns).unwrap();
        assert!(ctrl.begin_retirement(&lock, index, &chunk));
        if completed_stores >= 1 {
            ctrl.freed_entries.store(2, Ordering::SeqCst);
        }
        if completed_stores == 2 {
            ctrl.freed_bytes.store(110, Ordering::SeqCst);
        }
        drop(lock); // crash before clearing the pending transfer
        let other = SharedBackend::attach(&ns, None).unwrap();
        for _ in 0..3 {
            let stats = other.stats();
            assert_eq!((stats.total_entries, stats.total_bytes), (2, 110));
            other.cleanup_chunks(None, 0);
        }
        assert_eq!(other.chunk_count(), 0);
        assert_eq!(ctrl.freed_entries.load(Ordering::Acquire), 2);
        assert_eq!(ctrl.freed_bytes.load(Ordering::Acquire), 110);
    }
}

#[test]
fn stats_cover_every_user_and_freed_chunks() {
    let ns = test_namespace();
    let a = SharedBackend::create(&ns, HEADER + 100, Some(9)).unwrap();
    let b = SharedBackend::attach(&ns, None).unwrap();
    let h = a.append_on(0, &[1; 70]).unwrap();
    b.append_on(0, &[1; 50]).unwrap();
    a.acknowledge(&h);

    let stats = b.stats();
    assert_eq!(stats, a.stats());
    assert_eq!((stats.live_chunks, stats.sealed_chunks), (2, 1));
    assert_eq!((stats.entries, stats.unacked_entries), (2, 1));
    assert_eq!((stats.used_bytes, stats.capacity_bytes), (120, 200));
    assert_eq!(stats.max_chunks, Some(9));

    assert_eq!(b.cleanup_chunks(None, 0), 1);
    let stats = a.stats();
    assert_eq!((stats.live_chunks, stats.entries), (1, 1));
    assert_eq!((stats.total_entries, stats.total_bytes), (2, 120));
}

// ── Stress ───────────────────────────────────────────────────────────────

/// Producers and consumers with separate mappings, plus constant cleanup, in a store
/// far smaller than the data that passes through. Every message must arrive intact.
#[test]
fn stress_with_limit_loses_nothing() {
    with_timeout(|| {
        const PRODUCERS: u32 = 4;
        const MESSAGES: u32 = 3000;
        let ns = test_namespace();
        let owner = Arc::new(SharedBackend::create(&ns, HEADER + 4000, Some(3)).unwrap());
        let (tx, rx) = std::sync::mpsc::sync_channel::<(OverflowHandle, u32)>(64);
        let rx = Arc::new(Mutex::new(rx));
        let mut threads = Vec::new();

        for p in 0..PRODUCERS {
            let b = SharedBackend::attach(&ns, None).unwrap();
            let tx = tx.clone();
            threads.push(std::thread::spawn(move || {
                for i in 0..MESSAGES {
                    let n = p * MESSAGES + i;
                    let data = vec![n as u8; 1 + (n as usize * 37) % 1500];
                    let handle = loop {
                        match b.append(&data) {
                            Ok(h) => break h,
                            Err(BlobError::OutOfMemory) => std::thread::yield_now(),
                            Err(e) => panic!("{e}"),
                        }
                    };
                    tx.send((handle, n)).unwrap();
                }
            }));
        }
        drop(tx);
        let mut consumers = Vec::new();
        for _ in 0..3 {
            let b = SharedBackend::attach(&ns, None).unwrap();
            let rx = Arc::clone(&rx);
            consumers.push(std::thread::spawn(move || {
                let mut received = 0;
                loop {
                    let next = rx.lock().recv();
                    let Ok((h, n)) = next else { return received };
                    let data = b.resolve(&h, None).expect("message lost");
                    assert_eq!(data.len(), 1 + (n as usize * 37) % 1500);
                    assert!(data.iter().all(|&x| x == n as u8), "message corrupted");
                    assert!(b.acknowledge(&h));
                    received += 1;
                    if n % 16 == 0 {
                        b.cleanup_chunks(None, 0);
                    }
                }
            }));
        }
        for t in threads {
            t.join().unwrap();
        }
        let received: u32 = consumers.into_iter().map(|c| c.join().unwrap()).sum();
        assert_eq!(received, PRODUCERS * MESSAGES);
        let stats = owner.stats();
        assert_eq!(stats.total_entries, u64::from(received));
        assert_eq!(stats.unacked_entries, 0);
        assert!(stats.live_chunks <= 3);
    });
}

#[test]
fn a_writer_overtaken_by_free_chunk_does_not_report_success() {
    let b = SharedBackend::create(&test_namespace(), HEADER + 128, None).unwrap();
    let chunk = b.store.chunk(0).unwrap().unwrap();
    // A writer that is descheduled before or while it copies.
    let reservation = chunk.reserve(8).unwrap();
    chunk.seal();
    assert_eq!(b.stale_chunks(0).len(), 1);
    assert!(b.free_chunk(b.stale_chunks(0)[0]));
    chunk.write(reservation, &[3; 8]);
    assert!(!chunk.finish_write(now_ms()), "handed out a handle to a freed chunk");
}

// ── Namespace lock ───────────────────────────────────────────────────────

#[test]
fn a_signal_does_not_end_the_wait_for_the_lock() {
    extern "C" fn ignore(_: libc::c_int) {}
    let ns = test_namespace();
    let held = NamespaceLock::acquire(&ns).unwrap();
    // SAFETY: an all-zero sigaction is valid: no flags (so no SA_RESTART) and an empty
    // mask. The handler does nothing.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = ignore as extern "C" fn(libc::c_int) as usize;
        assert_eq!(libc::sigaction(libc::SIGUSR2, &action, std::ptr::null_mut()), 0);
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let name = ns.clone();
    let waiter = std::thread::spawn(move || {
        // SAFETY: no preconditions.
        tx.send(unsafe { libc::pthread_self() } as usize).unwrap();
        NamespaceLock::acquire(&name).map(drop)
    });
    let thread = rx.recv().unwrap() as libc::pthread_t;
    for _ in 0..10 {
        std::thread::sleep(std::time::Duration::from_millis(10));
        // SAFETY: the thread can't finish while we hold the lock, and isn't joined yet.
        // If it wrongly gave up, its ID stays valid until the join.
        unsafe { libc::pthread_kill(thread, libc::SIGUSR2) };
    }
    drop(held);
    waiter.join().unwrap().unwrap();
    NamespaceLock::acquire(&ns).unwrap().remove();
}

/// Fork a child that only sleeps. It is killed when the value is dropped.
struct SleepingChild(libc::pid_t);

impl SleepingChild {
    fn fork() -> Self {
        // SAFETY: the child makes only async-signal-safe calls.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0);
        if pid == 0 {
            // SAFETY: no preconditions.
            unsafe {
                libc::sleep(30);
                libc::_exit(0);
            }
        }
        Self(pid)
    }
}

impl Drop for SleepingChild {
    fn drop(&mut self) {
        // SAFETY: the process is our child and hasn't been waited for.
        unsafe {
            libc::kill(self.0, libc::SIGKILL);
            libc::waitpid(self.0, std::ptr::null_mut(), 0);
        }
    }
}

#[test]
fn a_forked_child_does_not_keep_the_lock() {
    let ns = test_namespace();
    let options = persistent(None, 0);
    let b = SharedBackend::create_with(&ns, HEADER + 64, 1.0, options).unwrap();
    let lock = NamespaceLock::acquire(&ns).unwrap();
    let _child = SleepingChild::fork();
    // The child's exit from the lock must not release ours.
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(LockFile::new(&ns).lock_briefly().is_err());
    drop(lock);
    let b = with_timeout(move || {
        for _ in 0..4 {
            b.append(&[1; 60]).unwrap();
        }
        b
    });
    assert_eq!(b.chunk_count(), 4);
    SharedBackend::cleanup_namespace(&ns).unwrap();
}

#[test]
fn killing_the_holder_frees_the_lock_despite_its_child() {
    let ns = test_namespace();
    // Everything that is set up once, before forking.
    drop(NamespaceLock::acquire(&ns).unwrap());
    // The child is forked while the lock is held, or while its file is only kept open.
    for held_at_fork in [true, false] {
        let mut pipe = [0; 2];
        // SAFETY: `pipe` has room for two descriptors.
        assert_eq!(unsafe { libc::pipe(pipe.as_mut_ptr()) }, 0);
        // SAFETY: the child takes the lock, forks, reports the grandchild and dies. It uses
        // no lock of this process, and the C library keeps malloc usable after a fork.
        let holder = unsafe { libc::fork() };
        assert!(holder >= 0);
        if holder == 0 {
            let file = LockFile::new(&ns);
            let mut lock = file.lock().ok();
            if !held_at_fork {
                lock = None;
            }
            // SAFETY: as above.
            unsafe {
                let mut sleeper = libc::fork();
                if sleeper == 0 {
                    libc::sleep(30);
                    libc::_exit(0);
                }
                if lock.is_none() {
                    lock = file.lock().ok();
                }
                if lock.is_none() {
                    libc::kill(sleeper, libc::SIGKILL);
                    sleeper = -1;
                }
                libc::write(pipe[1], (&sleeper as *const libc::pid_t).cast(), 4);
                libc::kill(libc::getpid(), libc::SIGKILL);
            }
        }
        let mut sleeper: libc::pid_t = 0;
        // SAFETY: valid buffer; `holder` is our child.
        unsafe {
            assert_eq!(libc::read(pipe[0], (&mut sleeper as *mut libc::pid_t).cast(), 4), 4);
            libc::waitpid(holder, std::ptr::null_mut(), 0);
            libc::close(pipe[0]);
            libc::close(pipe[1]);
        }
        assert!(sleeper > 0, "the holder couldn't take the lock or fork");
        let result = NamespaceLock::acquire(&ns).map(NamespaceLock::remove);
        // SAFETY: the grandchild still sleeps, so the ID is its own.
        unsafe { libc::kill(sleeper, libc::SIGKILL) };
        assert!(result.is_ok(), "held_at_fork: {held_at_fork}");
    }
}

#[test]
fn an_inherited_store_takes_its_own_lock() {
    let ns = test_namespace();
    let file = LockFile::new(&ns);
    // The mutex is locked at the fork, and in the child nobody would ever unlock it.
    let held = file.lock().unwrap();
    // SAFETY: as in `killing_the_holder_frees_the_lock_despite_its_child`.
    let child = unsafe { libc::fork() };
    assert!(child >= 0);
    if child == 0 {
        let code = i32::from(file.lock().is_err());
        // SAFETY: no preconditions.
        unsafe { libc::_exit(code) };
    }
    std::thread::sleep(std::time::Duration::from_millis(50));
    drop(held);
    let mut status = 0;
    // SAFETY: `child` is our child.
    assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
    assert_eq!(status, 0);
    file.lock().unwrap().remove();
}

#[test]
fn a_frozen_lock_holder_is_an_error_not_a_hang() {
    let ns = test_namespace();
    let b = SharedBackend::create_with(&ns, HEADER + 64, 1.0, persistent(None, 0)).unwrap();
    let h = b.append_on(0, &[1; 60]).unwrap();
    assert!(b.acknowledge(&h));
    b.store.chunk(h.page_id).unwrap().unwrap().seal();
    let frozen = NamespaceLock::acquire(&ns).unwrap();
    let b = with_timeout(move || {
        match b.append_on(0, &[2; 60]) {
            Err(BlobError::Io(e)) => assert_eq!(e.kind(), std::io::ErrorKind::TimedOut),
            other => panic!("{other:?}"),
        }
        assert_eq!(b.cleanup_chunks(None, 0), 0);
        b
    });
    drop(frozen);
    b.append_on(0, &[2; 60]).unwrap();
    assert_eq!(b.cleanup_chunks(None, 0), 1);
    SharedBackend::cleanup_namespace(&ns).unwrap();
}
