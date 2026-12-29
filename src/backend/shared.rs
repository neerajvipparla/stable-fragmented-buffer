//! Shared-memory backend: a blob store that many processes use at once.
//!
//! A store named `ns` is a control file (`/{ns}_ctrl`) and up to 16,384 data chunks
//! (named by store instance and ID), all POSIX shared memory. Processes use atomics for data access
//! and a kernel file lock for namespace changes. No process has a special role once the store exists, and
//! any of them can be killed at any instant without harming the others.
//!
//! # Life of a chunk
//!
//! 1. **Allocated.** A process claims a slot in the control file's directory, creates
//!    the object, and publishes it as ready.
//! 2. **Open.** One or more shards point at it. Appends reserve space with one CAS.
//! 3. **Sealed.** When a shard moves on, it seals the chunk, for good. Other shards
//!    may still point at it; the seal is in the word they CAS, so their next append
//!    fails there and moves on too.
//! 4. **Freed.** Once a sealed chunk is fully acknowledged (or its TTL passed, or
//!    [`SharedBackend::free_chunk`] was called) its name is unlinked and the slot
//!    becomes available. Processes that still map it can safely finish reading; they
//!    unmap it at their next cleanup, or when they next map a chunk.
//!
//! IDs aren't reused while they could be confused: (id, generation) is unique for the
//! life of the store.

mod layout;
mod lock;
mod shm;

pub(crate) use layout::CHUNK_HEADER_SIZE;

use crate::types::{
    now_ms, BlobError, ChunkRef, OverflowHandle, Result, SharedOptions, SharedStats,
};
use layout::{
    Chunk, Ctrl, CtrlFile, Slot, CTRL_CLOSED, CTRL_MAGIC, CTRL_READY, CTRL_VERSION, DIR_SLOTS,
    MAX_GENERATION, NO_CHUNK, N_SHARDS,
};
use parking_lot::{Condvar, Mutex, RwLock};
use lock::{LockFile, NamespaceLock};
use shm::{Mapping, ShmError};
use std::collections::BTreeMap;
use std::io::Read;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;

/// Default chunk size: 32 MB.
pub const DEFAULT_CHUNK_SIZE: usize = 32 * 1024 * 1024;

/// Minimum chunk size: the header and at least one byte of data.
const MIN_CHUNK_SIZE: usize = CHUNK_HEADER_SIZE + 1;

/// How long an unfinished allocation may hold its directory slot before others take
/// it back: this, plus time to reserve the chunk at 100 MB/s. Too short only wastes work.
const ALLOC_TIMEOUT_MS: u64 = 5_000;

/// An unused spare chunk is kept at least this long before cleanup trims it.
const SPARE_MIN_AGE_MS: u64 = 1_000;

/// At the limit, a chunk that nobody has written to for this long can be sealed early.
const IDLE_MS: u64 = 1_000;

/// Fewest decimal digits a chunk ID must have available in an object name.
const MIN_ID_DIGITS: usize = 5;

/// The shard this thread writes to. Mixes in the process ID, because thread IDs
/// start from the same number in every process.
fn thread_shard() -> usize {
    use std::hash::{DefaultHasher, Hash, Hasher};
    thread_local! {
        static SHARD: usize = {
            let mut h = DefaultHasher::new();
            std::process::id().hash(&mut h);
            std::thread::current().id().hash(&mut h);
            h.finish() as usize % N_SHARDS
        };
    }
    // During thread teardown the value may be gone; any shard works.
    SHARD.try_with(|s| *s).unwrap_or(0)
}

/// A random, non-zero number. Not `RandomState`: forked processes share its keys,
/// and two stores with one instance would delete each other's chunks.
fn random_u64() -> std::io::Result<u64> {
    let mut bytes = [0; 8];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(u64::from_ne_bytes(bytes).max(1))
}

// ── Names ─────────────────────────────────────────────────────────────────

fn ctrl_name(namespace: &str) -> String {
    format!("{namespace}_ctrl")
}

fn legacy_chunk_name(namespace: &str, id: u32) -> String {
    format!("{namespace}_data_{id}")
}

impl Ctrl {
    /// Independent of the public namespace, so stale mappings can never open or
    /// unlink the replacement store's objects. Fits even on macOS.
    fn chunk_name(&self, id: u32) -> String {
        let instance = self.instance.load(Ordering::Relaxed);
        format!("sfb{instance:016x}-{id:08x}")
    }
}

/// Chunk IDs run from 0 to this, then start again with the next generation. It is
/// kept compatible with the original v4 namespace limits.
///
/// `None` if the namespace leaves too little room.
fn id_modulus(namespace: &str) -> Option<u64> {
    let digits = shm::MAX_NAME.checked_sub("/_data_".len() + namespace.len())?;
    match digits {
        0..MIN_ID_DIGITS => None,
        5..=9 => Some(10u64.pow(digits as u32)),
        _ => Some(u64::from(NO_CHUNK)), // every u32 except NO_CHUNK
    }
}

fn validate_namespace(namespace: &str) -> Result<u64> {
    if namespace.is_empty() || namespace.contains(['/', '\0']) {
        return Err(BlobError::InvalidHandle);
    }
    id_modulus(namespace).ok_or(BlobError::InvalidHandle)
}

/// What version 3 accepted, so that every store it could make can still be removed.
fn validate_legacy_namespace(namespace: &str) -> Result<()> {
    if namespace.is_empty() || namespace.len() > 200 || namespace.contains(['/', '\0']) {
        return Err(BlobError::InvalidHandle);
    }
    Ok(())
}

/// The size must leave room for data, and offsets must fit in a `u32`.
fn validate_chunk_size(chunk_size: usize) -> Result<()> {
    if chunk_size < MIN_CHUNK_SIZE {
        return Err(BlobError::DataTooLarge {
            size: chunk_size,
            max: MIN_CHUNK_SIZE,
        });
    }
    if chunk_size > u32::MAX as usize {
        return Err(BlobError::DataTooLarge {
            size: chunk_size,
            max: u32::MAX as usize,
        });
    }
    Ok(())
}

// ── Store state shared with the background thread ─────────────────────────

struct Store {
    ctrl: CtrlFile,
    namespace: String,
    lock_file: LockFile,
    chunk_size: usize,
    id_modulus: u64,
    /// This process's own limit, if stricter than the store's.
    own_limit: Option<u32>,
    /// Chunks mapped here, by ID.
    chunks: RwLock<BTreeMap<u32, Arc<Chunk>>>,
    #[cfg(test)]
    cache_sweeps: AtomicU32,
    /// Held while finding or creating a chunk, so that threads of this process that
    /// overflow together don't each allocate one.
    advance_lock: Mutex<()>,
}

impl Store {
    fn capacity(&self) -> u32 {
        (self.chunk_size - CHUNK_HEADER_SIZE) as u32
    }

    fn slot_limit(&self) -> usize {
        match self.ctrl.max_chunks.load(Ordering::Relaxed) {
            0 => DIR_SLOTS,
            n => (n as usize).min(DIR_SLOTS),
        }
    }

    fn unlink_chunk(&self, id: u32) {
        shm::unlink(&self.ctrl.chunk_name(id));
    }

    // ── Mapping ───────────────────────────────────────────────────────

    /// Chunk `id`, mapping it if needed. `Ok(None)` if it doesn't exist (any more)
    /// or isn't ready.
    #[inline]
    fn chunk(&self, id: u32) -> Result<Option<Arc<Chunk>>> {
        self.chunk_with(id, || self.unmap_freed())
    }

    fn chunk_with(&self, id: u32, on_miss: impl FnOnce()) -> Result<Option<Arc<Chunk>>> {
        if let Some(chunk) = self.chunks.read().get(&id) {
            if !chunk.is_freed() {
                return Ok(Some(Arc::clone(chunk)));
            }
        }
        if id == NO_CHUNK {
            return Ok(None);
        }
        on_miss();
        let Some(chunk) = Chunk::open(&self.ctrl.chunk_name(id), self.chunk_size, id)?
        else {
            return Ok(None);
        };
        // Check only on a cache miss. No mapping enters the cache before
        // directory publication, and published chunks can only be sealed.
        if !chunk.published_in(&self.ctrl) {
            return Ok(None);
        }
        let mut chunks = self.chunks.write();
        if let Some(existing) = chunks.get(&id) {
            if !existing.is_freed() {
                return Ok(Some(Arc::clone(existing)));
            }
        }
        let chunk = Arc::new(chunk);
        chunks.insert(id, Arc::clone(&chunk));
        Ok(Some(chunk))
    }

    /// Unmap chunks that any process has freed. Their memory is only returned to the
    /// system once nobody maps them.
    fn unmap_freed(&self) {
        #[cfg(test)]
        self.cache_sweeps.fetch_add(1, Ordering::Relaxed);
        if !self.chunks.read().values().any(|c| c.is_freed()) {
            return;
        }
        let mut freed = Vec::new();
        self.chunks.write().retain(|_, chunk| {
            let keep = !chunk.is_freed();
            if !keep {
                freed.push(Arc::clone(chunk));
            }
            keep
        });
        // `freed` drops here, after the lock: unmapping can be slow.
    }

    /// Ready chunks, with their slot index.
    fn ready_chunks(&self) -> impl Iterator<Item = (usize, Arc<Chunk>)> + '_ {
        // Sweep lazily on the first miss, never once per object in the scan.
        let mut sweep = Some(|| self.unmap_freed());
        self.ctrl.occupied().filter_map(move |(i, slot)| match slot {
            Slot::Ready { id, generation } => {
                let chunk = self.chunk_with(id, || {
                    if let Some(run) = sweep.take() {
                        run();
                    }
                }).ok()??;
                (chunk.generation == generation).then_some((i, chunk))
            }
            _ => None,
        })
    }

    // ── Append ────────────────────────────────────────────────────────

    /// Give `shard` a chunk with room for `len` bytes, replacing `head`.
    fn advance(&self, shard: usize, head: u32, full: Option<Arc<Chunk>>, len: u32) -> Result<Arc<Chunk>> {
        let next = self.next_chunk(head == NO_CHUNK, len)?;
        // Seal only once there is somewhere to go, so that at the limit smaller
        // messages can still use the space that is left.
        if let Some(full) = full {
            full.seal();
        }
        // If this fails, a process sharing the shard moved it already. Either is fine.
        let _ = self.ctrl.shard_heads[shard].compare_exchange(
            head,
            next.id,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        Ok(next)
    }

    /// Find or make a chunk with room for `len` bytes.
    fn next_chunk(&self, first_use: bool, len: u32) -> Result<Arc<Chunk>> {
        // Shards start out sharing a chunk, so a quiet store stays small.
        if first_use {
            if let Some(chunk) = self.open_head(len) {
                return Ok(chunk);
            }
        }
        // Each round that doesn't return has freed a chunk; others may take its place.
        for _ in 0..8 {
            if let Some(chunk) = self.spare() {
                return Ok(chunk);
            }
            match self.allocate(false) {
                Err(BlobError::OutOfMemory) => {}
                other => return other,
            }
            if let Some(chunk) = self.open_head(len) {
                return Ok(chunk);
            }
            if !self.reclaim(len) {
                break;
            }
        }
        self.ensure_something_drains(len);
        Err(BlobError::OutOfMemory)
    }

    /// The emptiest chunk some shard is writing to that has room for `len` bytes.
    fn open_head(&self, len: u32) -> Option<Arc<Chunk>> {
        self.ctrl
            .shard_heads
            .iter()
            .filter_map(|h| self.chunk(h.load(Ordering::Acquire)).ok()?)
            .filter(|c| c.has_room(len))
            .min_by_key(|c| c.usage().used())
    }

    /// A ready chunk nobody has used yet: prefetched by any process, dead or alive.
    fn spare(&self) -> Option<Arc<Chunk>> {
        self.ready_chunks()
            .map(|(_, c)| c)
            .find(|c| is_unused(c) && !self.ctrl.is_head(c.id))
    }

    /// At the limit: free chunks that are fully read, without waiting for the decay
    /// timeout. That includes open ones without room for `len`, which would otherwise
    /// stay forever if their shard is idle. Returns whether anything was freed.
    fn reclaim(&self, len: u32) -> bool {
        let now = now_ms();
        let mut freed = self.settle_slots(now);
        for (index, chunk) in self.ready_chunks() {
            let usage = chunk.usage();
            if chunk.acked() < usage.entries() {
                continue;
            }
            if !usage.sealed() {
                if usage.entries() == 0 || chunk.has_room(len) {
                    continue;
                }
                // A write may slip in before the seal; the count it returns is final.
                if chunk.acked() < chunk.seal().entries() {
                    continue;
                }
            }
            freed |= self.retire(index, &chunk);
        }
        freed
    }

    /// Only sealed chunks can be freed, but a chunk stays open while its shard is idle.
    /// If one also holds an entry that nobody will ever acknowledge, it would take up
    /// part of the limit forever. So when the store is full, seal open chunks without
    /// room for `len` bytes that nobody writes to; or if nothing at all is sealed,
    /// the fullest one right away.
    fn ensure_something_drains(&self, len: u32) {
        let now = now_ms();
        let mut any_sealed = false;
        let mut fullest: Option<Arc<Chunk>> = None;
        for (_, chunk) in self.ready_chunks() {
            let usage = chunk.usage();
            if usage.sealed() {
                any_sealed = true;
            } else if !chunk.has_room(len) {
                if chunk.idle_ms(now) >= IDLE_MS {
                    chunk.seal();
                    any_sealed = true;
                } else if fullest
                    .as_ref()
                    .is_none_or(|f| f.usage().used() < usage.used())
                {
                    fullest = Some(chunk);
                }
            }
        }
        if let (false, Some(chunk)) = (any_sealed, fullest) {
            chunk.seal();
        }
    }

    // ── Allocate ──────────────────────────────────────────────────────

    /// Create a chunk and publish it. `OutOfMemory` if the limit is reached or the
    /// system has no memory left.
    fn allocate(&self, prefault: bool) -> Result<Arc<Chunk>> {
        // Repeats only when another process got in the way, so failing them all is
        // practically impossible.
        for _ in 0..64 {
            if self.ctrl.state.load(Ordering::Acquire) == CTRL_CLOSED {
                return Err(BlobError::NotFound);
            }
            let now = now_ms();
            // Check before taking an ID: senders retrying at the limit would use them up.
            let index = self.prepare_allocation(now).ok_or(BlobError::OutOfMemory)?;
            let lock = self.lock_for_creation()?;
            let seq = self.ctrl.next_seq.fetch_add(1, Ordering::Relaxed);
            let id = (seq % self.id_modulus) as u32;
            let generation = seq / self.id_modulus + 1;
            // Never truncate a generation into a previously used identity.
            if generation > MAX_GENERATION {
                return Err(BlobError::OutOfMemory);
            }
            let generation = generation as u32;
            let Some(claim) = self.claim_slot(&lock, index, id, generation) else {
                continue;
            };

            let name = self.ctrl.chunk_name(id);
            let created = Chunk::create(&name, self.chunk_size, id, generation, prefault, Some(lock));
            let chunk = match created {
                Ok(chunk) => Arc::new(chunk),
                Err(ShmError::Exists) => {
                    self.ctrl.swap_slot(index, claim, Slot::Free);
                    continue;
                }
                Err(e) => {
                    self.discard(index, claim);
                    return Err(e.into());
                }
            };
            chunk.publish(index);
            if self.ctrl.swap_slot(index, claim, Slot::Ready { id, generation }) {
                if self.ctrl.state.load(Ordering::Acquire) == CTRL_CLOSED {
                    return Err(BlobError::NotFound);
                }
                self.chunks.write().insert(id, Arc::clone(&chunk));
                return Ok(chunk);
            }
            // Recovery owns unlink. This name may already have been reused.
            chunk.mark_freed();
        }
        Err(BlobError::OutOfMemory)
    }

    /// Only publish a recoverable claim after checking for ID wrap. The
    /// namespace lock excludes other claimants until the name exists.
    fn claim_slot(
        &self,
        _lock: &NamespaceLock,
        index: usize,
        id: u32,
        generation: u32,
    ) -> Option<Slot> {
        if self.ctrl.slot(index) != Slot::Free
            || self.ctrl.occupied().any(|(_, s)| s.id() == Some(id))
        {
            return None;
        }
        let claim = Slot::Allocating { id, generation };
        self.ctrl.allocation_ms[index].store(now_ms(), Ordering::Relaxed);
        self.ctrl.swap_slot(index, Slot::Free, claim).then_some(claim)
    }

    fn lock_for_creation(&self) -> Result<NamespaceLock<'_>> {
        let lock = self.lock_file.lock()?;
        if self.ctrl.state.load(Ordering::Acquire) == CTRL_CLOSED {
            return Err(BlobError::NotFound);
        }
        Ok(lock)
    }

    /// A directory slot that is free right now, or `None` if the limit is reached.
    fn prepare_allocation(&self, now: u64) -> Option<usize> {
        let find = || {
            if let Some(own) = self.own_limit {
                if self.ctrl.occupied().count() >= own as usize {
                    return None;
                }
            }
            (0..self.slot_limit()).find(|&i| self.ctrl.slot(i) == Slot::Free)
        };
        let index = find().or_else(|| self.settle_slots(now).then(find).flatten())?;
        // Before the slot is claimed, so that scans never miss a claimed one.
        self.ctrl
            .slots_used
            .fetch_max(index as u32 + 1, Ordering::AcqRel);
        // Other processes may have unlinked chunks that only our cache keeps
        // alive. Release their backing pages before reserving more on tmpfs.
        self.unmap_freed();
        Some(index)
    }

    // ── Free ──────────────────────────────────────────────────────────

    /// Free a sealed chunk. False if someone else already did.
    fn retire(&self, index: usize, chunk: &Chunk) -> bool {
        let (id, generation) = (chunk.id, chunk.generation);
        let Ok(lock) = self.lock_file.lock_briefly() else { return false };
        if !self.ctrl.begin_retirement(&lock, index, chunk) {
            return false;
        }
        self.ctrl.settle_totals(&lock);
        self.finish_free(&lock, index, id, generation)
    }

    /// Complete a `Freeing` slot. Every step can be repeated, so it doesn't matter
    /// whether the process that started it is dead or just slower than us.
    fn finish_free(
        &self,
        _lock: &NamespaceLock,
        index: usize,
        id: u32,
        generation: u32,
    ) -> bool {
        // Keep the lock from this check through unlink. A paused helper must
        // never operate on a new allocation with the same name.
        if self.ctrl.slot(index) != (Slot::Freeing { id, generation }) {
            return false;
        }
        // Mark before unlinking: afterwards, only existing mappings can see the mark.
        // Recovery also handles unpublished objects. Never add them to the cache.
        let cached = self.chunks.read().get(&id).cloned();
        if let Some(chunk) = cached.filter(|c| c.generation == generation) {
            chunk.mark_freed();
        } else {
            match Chunk::open(&self.ctrl.chunk_name(id), self.chunk_size, id) {
                Ok(Some(chunk)) if chunk.generation == generation => chunk.mark_freed(),
                Ok(None) => {}
                _ => return false,
            }
        }
        self.unlink_chunk(id);
        self.ctrl
            .swap_slot(index, Slot::Freeing { id, generation }, Slot::Free);
        let mapped = self.chunks.write().remove(&id);
        drop(mapped); // unmap outside the cache lock
        true
    }

    /// Cancel an unfinished allocation, recover a free, or remove a missing
    /// object. Always revalidate the exact observation after acquiring the lock.
    fn discard(&self, index: usize, observed: Slot) -> bool {
        let Ok(lock) = self.lock_file.lock_briefly() else { return false };
        self.ctrl.settle_totals(&lock);
        let (id, generation) = match observed {
            Slot::Free => return false,
            Slot::Freeing { id, generation } => (id, generation),
            Slot::Ready { id, generation } | Slot::Allocating { id, generation } => {
                if !self.ctrl.swap_slot(index, observed, Slot::Freeing { id, generation }) {
                    return false;
                }
                (id, generation)
            }
        };
        self.finish_free(&lock, index, id, generation)
    }

    /// Finish what dead processes left half done in the directory. Returns whether a
    /// slot became free.
    fn settle_slots(&self, now: u64) -> bool {
        let timeout = ALLOC_TIMEOUT_MS + self.chunk_size as u64 / 100_000;
        let mut settled = false;
        for (index, slot) in self.ctrl.occupied() {
            match slot {
                Slot::Freeing { .. } => settled |= self.discard(index, slot),
                Slot::Allocating { .. }
                    if now.saturating_sub(self.ctrl.allocation_ms[index].load(Ordering::Relaxed))
                        > timeout =>
                {
                    settled |= self.discard(index, slot);
                }
                _ => {}
            }
        }
        settled
    }

    fn cleanup(&self, ttl_ms: Option<u64>, decay_timeout_ms: u64) -> usize {
        let now = now_ms();
        self.settle_slots(now);
        self.unmap_freed();

        let mut freed = 0;
        let mut have_spare = false;
        for (index, slot) in self.ctrl.occupied() {
            let Slot::Ready { id, generation } = slot else { continue };
            // Already swept before walking this directory.
            let chunk = match self.chunk_with(id, || {}) {
                Ok(Some(chunk)) if chunk.generation == generation => chunk,
                Ok(Some(_)) => continue,
                Ok(None) => {
                    // Its object is gone (deleted by hand?), so the data is lost already.
                    self.discard(index, slot);
                    continue;
                }
                Err(_) => continue, // couldn't look; try again next time
            };

            let mut usage = chunk.usage();
            if !usage.sealed() {
                if self.ctrl.is_head(id) {
                    continue; // being written to
                }
                if usage.entries() == 0 {
                    // Keep one spare. More pile up if processes prefetch and die.
                    let idle = now.saturating_sub(chunk.created_at());
                    if !have_spare || idle < decay_timeout_ms.max(SPARE_MIN_AGE_MS) {
                        have_spare = true;
                        continue;
                    }
                }
                // Used, but no shard points at it: a writer died while moving on.
                usage = chunk.seal();
            }

            let drained = chunk.acked() >= usage.entries()
                && (usage.entries() == 0
                    || now.saturating_sub(chunk.empty_since()) >= decay_timeout_ms);
            let expired = ttl_ms.is_some_and(|ttl| chunk.expire(now, ttl));
            if (drained || expired) && self.retire(index, &chunk) {
                freed += 1;
            }
        }
        freed
    }

    /// Make sure a spare chunk is ready before a writer needs one.
    fn prefetch(&self) {
        let _guard = self.advance_lock.lock();
        if self.spare().is_none() {
            // At the limit there is nothing to prefetch; the writer will deal with it.
            let _ = self.allocate(true);
        }
    }

    fn delete_if_current(&self) {
        if self.ctrl.state.load(Ordering::Acquire) == CTRL_CLOSED {
            return;
        }
        let Ok(lock) = self.lock_file.lock() else { return };
        if self.is_current() {
            unlink_all_chunks(&self.ctrl);
            shm::unlink(&ctrl_name(&self.namespace));
            lock.remove();
        }
    }

    /// Whether the store under our name is still this one.
    fn is_current(&self) -> bool {
        let Ok(map) = Mapping::open(&ctrl_name(&self.namespace), CtrlFile::SIZE) else {
            return false;
        };
        CtrlFile::new(map).is_some_and(|c| {
            c.instance.load(Ordering::Relaxed) == self.ctrl.instance.load(Ordering::Relaxed)
        })
    }
}

fn is_unused(chunk: &Chunk) -> bool {
    let usage = chunk.usage();
    usage.entries() == 0 && !usage.sealed()
}

// ── Background thread ─────────────────────────────────────────────────────

/// Prefetches and prefaults chunks away from the send path. The thread starts when
/// it is first needed, and stops with the backend.
struct Worker {
    jobs: Mutex<Jobs>,
    wake: Condvar,
}

#[derive(Default)]
struct Jobs {
    prefetch: bool,
    prefault: Vec<Arc<Chunk>>,
    stop: bool,
    /// The thread, and the process it runs in: a forked child doesn't inherit it.
    thread: Option<(u32, JoinHandle<()>)>,
}

impl Worker {
    fn new() -> Self {
        Self {
            jobs: Mutex::new(Jobs::default()),
            wake: Condvar::new(),
        }
    }

    /// Add work. If no thread can be started the work is dropped: it only saves time.
    fn request(self: &Arc<Self>, store: &Arc<Store>, add: impl FnOnce(&mut Jobs)) {
        let mut jobs = self.jobs.lock();
        let pid = std::process::id();
        if jobs.thread.as_ref().is_none_or(|(p, _)| *p != pid) {
            let (worker, store) = (Arc::clone(self), Arc::clone(store));
            let spawned = std::thread::Builder::new()
                .name("sfb-prefetch".into())
                .spawn(move || worker.run(&store));
            match spawned {
                Ok(handle) => jobs.thread = Some((pid, handle)),
                Err(_) => return,
            }
        }
        add(&mut jobs);
        self.wake.notify_one();
    }

    fn run(&self, store: &Store) {
        loop {
            let (prefetch, prefault) = {
                let mut jobs = self.jobs.lock();
                while !jobs.stop && !jobs.prefetch && jobs.prefault.is_empty() {
                    self.wake.wait(&mut jobs);
                }
                if jobs.stop {
                    return;
                }
                (
                    std::mem::take(&mut jobs.prefetch),
                    std::mem::take(&mut jobs.prefault),
                )
            };
            // In use already, so first.
            for chunk in prefault {
                chunk.prefault_shared();
            }
            if prefetch {
                store.prefetch();
            }
        }
    }

    fn stop(&self) {
        let thread = {
            let mut jobs = self.jobs.lock();
            jobs.stop = true;
            jobs.thread.take()
        };
        self.wake.notify_one();
        if let Some((pid, handle)) = thread {
            if pid == std::process::id() {
                let _ = handle.join();
            }
        }
    }
}

// ── SharedBackend ─────────────────────────────────────────────────────────

/// A blob store in shared memory. See the [module docs](self).
pub struct SharedBackend {
    store: Arc<Store>,
    worker: Arc<Worker>,
    /// Prefetch once a chunk has this many bytes in use.
    prefetch_at: Option<u32>,
    /// Delete the store on drop, if this is still the process that opened it.
    unlink_on_drop_in: Option<u32>,
}

impl SharedBackend {
    // ── Construction ──────────────────────────────────────────────────

    /// Create a store that is deleted when this value is dropped.
    /// Shorthand for [`create_with`](Self::create_with).
    pub fn create(namespace: &str, chunk_size: usize, max_chunks: Option<u32>) -> Result<Self> {
        let options = SharedOptions {
            max_chunks,
            store_id: 0,
            unlink_on_drop: true,
        };
        Self::create_with(namespace, chunk_size, 0.8, options)
    }

    /// Open an existing store. Shorthand for [`open_with`](Self::open_with).
    pub fn attach(namespace: &str, max_chunks: Option<u32>) -> Result<Self> {
        let options = SharedOptions {
            max_chunks,
            store_id: 0,
            unlink_on_drop: false,
        };
        Self::open_with(namespace, 0.8, options)
    }

    /// Create a store, and its first chunk.
    ///
    /// `AlreadyExists` if anything with this name exists, even a half-made store: an
    /// existing one is never modified. To replace it, call
    /// [`cleanup_namespace`](Self::cleanup_namespace) first.
    pub fn create_with(
        namespace: &str,
        chunk_size: usize,
        prefetch_threshold: f32,
        options: SharedOptions,
    ) -> Result<Self> {
        let id_modulus = validate_namespace(namespace)?;
        validate_chunk_size(chunk_size)?;
        if options.max_chunks == Some(0) {
            return Err(BlobError::OutOfMemory);
        }
        // Before anything exists, so that failing leaves nothing behind.
        let instance = random_u64()?;
        let lock = NamespaceLock::acquire(namespace)?;
        let map = Mapping::create(&ctrl_name(namespace), CtrlFile::SIZE)?;
        // Can't be `None`: it was just created with this size.
        let ctrl = CtrlFile::new(map).ok_or(BlobError::NotReady)?;
        // Relaxed: nobody reads any of this before READY.
        ctrl.magic.store(CTRL_MAGIC, Ordering::Relaxed);
        ctrl.version.store(CTRL_VERSION, Ordering::Relaxed);
        ctrl.chunk_size.store(chunk_size as u32, Ordering::Relaxed);
        ctrl.max_chunks
            .store(options.max_chunks.unwrap_or(0), Ordering::Relaxed);
        ctrl.store_id.store(options.store_id, Ordering::Relaxed);
        ctrl.instance.store(instance, Ordering::Relaxed);
        for head in &ctrl.shard_heads {
            head.store(NO_CHUNK, Ordering::Relaxed);
        }

        let backend = Self::new(
            ctrl,
            namespace,
            id_modulus,
            chunk_size,
            prefetch_threshold,
            &options,
        );
        drop(lock);
        match backend.store.allocate(false) {
            Ok(chunk) => backend.request(|jobs| jobs.prefault.push(chunk)),
            Err(e) => {
                backend.store.delete_if_current();
                return Err(e);
            }
        }
        // Release, and last: whoever sees READY sees a complete store.
        backend.store.ctrl.state
            .compare_exchange(0, CTRL_READY, Ordering::Release, Ordering::Relaxed)
            .map_err(|_| BlobError::NotFound)?;
        Ok(backend)
    }

    /// Open an existing store.
    ///
    /// - `NotFound`: there is none.
    /// - `NotReady`: its creator hasn't finished, or died before it could.
    /// - `IncompatibleVersion`: it has another layout. It is left untouched.
    /// - `StoreIdMismatch`: `options.store_id` is non-zero and differs from the store's.
    ///
    /// The store's own chunk limit always applies. `options.max_chunks` can only make
    /// it stricter for this process.
    pub fn open_with(
        namespace: &str,
        prefetch_threshold: f32,
        options: SharedOptions,
    ) -> Result<Self> {
        let id_modulus = validate_namespace(namespace)?;
        let ctrl = Self::open_ctrl(namespace)?;
        let store_id = ctrl.store_id.load(Ordering::Relaxed);
        if options.store_id != 0 && options.store_id != store_id {
            return Err(BlobError::StoreIdMismatch);
        }
        let chunk_size = ctrl.chunk_size.load(Ordering::Relaxed) as usize;
        validate_chunk_size(chunk_size)?;

        let backend = Self::new(
            ctrl,
            namespace,
            id_modulus,
            chunk_size,
            prefetch_threshold,
            &options,
        );
        // Map what exists now, so that first reads don't have to.
        backend.store.ready_chunks().for_each(drop);
        Ok(backend)
    }

    fn open_ctrl(namespace: &str) -> Result<CtrlFile> {
        let map = Mapping::open(&ctrl_name(namespace), 128)?;
        if map.len() < CtrlFile::SIZE {
            // Older layouts do not have our state word.
            return match read_magic_and_version(&map) {
                (0, 0) => Err(BlobError::NotReady),
                _ => Err(BlobError::IncompatibleVersion),
            };
        }
        let ctrl = CtrlFile::new(map).ok_or(BlobError::IncompatibleVersion)?;
        // Acquire before interpreting either field. The creator initializes
        // them separately and publishes both with its final release.
        if ctrl.state.load(Ordering::Acquire) != CTRL_READY {
            // A newer layout may keep its state differently. Callers delete what is
            // `NotReady`, so say that only of a store that could be ours.
            let newer = ctrl.magic.load(Ordering::Relaxed) == CTRL_MAGIC
                && !matches!(ctrl.version.load(Ordering::Relaxed), 0 | CTRL_VERSION);
            return Err(if newer {
                BlobError::IncompatibleVersion
            } else {
                BlobError::NotReady
            });
        }
        if ctrl.magic.load(Ordering::Relaxed) != CTRL_MAGIC
            || ctrl.version.load(Ordering::Relaxed) != CTRL_VERSION
        {
            return Err(BlobError::IncompatibleVersion);
        }
        Ok(ctrl)
    }

    fn new(
        ctrl: CtrlFile,
        namespace: &str,
        id_modulus: u64,
        chunk_size: usize,
        prefetch_threshold: f32,
        options: &SharedOptions,
    ) -> Self {
        let store = Store {
            ctrl,
            namespace: namespace.to_string(),
            lock_file: LockFile::new(namespace),
            chunk_size,
            id_modulus,
            own_limit: options.max_chunks,
            chunks: RwLock::new(BTreeMap::new()),
            #[cfg(test)]
            cache_sweeps: AtomicU32::new(0),
            advance_lock: Mutex::new(()),
        };
        // Written so that NaN disables it too.
        let prefetch_at = (prefetch_threshold < 1.0)
            .then(|| (f64::from(store.capacity()) * f64::from(prefetch_threshold)) as u32);
        Self {
            store: Arc::new(store),
            worker: Arc::new(Worker::new()),
            prefetch_at,
            unlink_on_drop_in: options.unlink_on_drop.then(std::process::id),
        }
    }

    /// Delete a store of this or an older version, whatever its state, even while it is in
    /// use. Fails with `IncompatibleVersion`, changing nothing, if its version is newer.
    ///
    /// Processes that have it open keep the chunks they have mapped, but can't add
    /// new ones. Does nothing if there is no such store.
    pub fn cleanup_namespace(namespace: &str) -> Result<()> {
        validate_legacy_namespace(namespace)?;
        let lock = NamespaceLock::acquire(namespace)?;
        let map = match Mapping::open(&ctrl_name(namespace), 128) {
            Ok(map) => Some(map),
            Err(ShmError::NotFound) => {
                lock.remove();
                return Ok(());
            }
            Err(ShmError::TooSmall) => None,
            // Too long for this platform, so no store can have this name.
            Err(ShmError::Os(e)) if e.raw_os_error() == Some(libc::ENAMETOOLONG) => {
                lock.remove();
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        };
        if let Some(map) = map {
            match read_magic_and_version(&map) {
                // We don't know where a newer layout lists its chunks, and without the
                // control file nobody could find them.
                (CTRL_MAGIC, version) if version > CTRL_VERSION => {
                    return Err(BlobError::IncompatibleVersion);
                }
                (CTRL_MAGIC, CTRL_VERSION) => {
                    if map.len() < CtrlFile::SIZE {
                        unlink_preliminary_v4(&map, namespace);
                    } else if let Some(ctrl) = CtrlFile::new(map) {
                        unlink_all_chunks(&ctrl);
                    }
                }
                (CTRL_MAGIC, 1..=3) => {
                    // SAFETY: at least 128 bytes are mapped; these versions keep an
                    // AtomicU32 with the number of chunk IDs at offset 20.
                    let count = unsafe { &*map.as_ptr().add(20).cast::<AtomicU32>() }
                        .load(Ordering::Acquire);
                    // All of them: version 3 never reused IDs, and without the control
                    // file the rest could not be found. Slow only for huge counts.
                    for id in 0..count {
                        shm::unlink(&legacy_chunk_name(namespace, id));
                    }
                }
                _ => {}
            }
        }
        // Last, so that if we die before this the next caller can finish the job.
        shm::unlink(&ctrl_name(namespace));
        lock.remove();
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn chunk_object_name(&self, id: u32) -> String {
        self.store.ctrl.chunk_name(id)
    }

    fn request(&self, add: impl FnOnce(&mut Jobs)) {
        self.worker.request(&self.store, add);
    }

    // ── Data ──────────────────────────────────────────────────────────

    /// Store `data` and return a handle that any process with this store can resolve.
    ///
    /// `OutOfMemory` if the chunk limit is reached and nothing can be reclaimed; try
    /// again once consumers have acknowledged more. Normally one CAS and a copy.
    pub fn append(&self, data: &[u8]) -> Result<OverflowHandle> {
        self.append_on(thread_shard(), data)
    }

    fn append_on(&self, shard: usize, data: &[u8]) -> Result<OverflowHandle> {
        if data.is_empty() || data.len() > self.data_capacity() {
            return Err(BlobError::DataTooLarge {
                size: data.len(),
                max: self.data_capacity(),
            });
        }
        let len = data.len() as u32; // fits: capacity does
        let head_cell = &self.store.ctrl.shard_heads[shard];

        // Every pass either succeeds or finds a chunk that had room a moment ago.
        loop {
            let head = head_cell.load(Ordering::Acquire);
            let mut full = None;
            if let Some(chunk) = self.store.chunk(head)? {
                if let Some(handle) = self.append_to(&chunk, data, len) {
                    return Ok(handle);
                }
                full = Some(chunk);
            }

            let next = {
                let _guard = self.store.advance_lock.lock();
                if head_cell.load(Ordering::Acquire) != head {
                    continue; // another thread moved this shard while we waited
                }
                self.store.advance(shard, head, full, len)?
            };
            // A chunk this process made on demand isn't faulted in yet.
            if next.usage().entries() == 0 {
                self.request(|jobs| jobs.prefault.push(next));
            }
        }
    }

    #[inline]
    fn append_to(&self, chunk: &Chunk, data: &[u8], len: u32) -> Option<OverflowHandle> {
        let after = chunk.reserve(len)?;
        let offset = chunk.write(after, data);
        // Exactly one append per chunk crosses the threshold.
        if let Some(at) = self.prefetch_at {
            if after.used() >= at && (offset < at || offset == 0) {
                self.request(|jobs| jobs.prefetch = true);
            }
        }
        let handle = OverflowHandle::new(chunk.id, offset, len, chunk.generation);
        chunk.finish_write(handle.timestamp).then_some(handle)
    }

    /// Copy out the data behind a handle.
    ///
    /// `None` if the chunk was freed, the handle is invalid, or it is older than
    /// `ttl_ms` (`None` = never expires).
    pub fn resolve(&self, handle: &OverflowHandle, ttl_ms: Option<u64>) -> Option<Vec<u8>> {
        if ttl_ms.is_some_and(|ttl| handle.is_expired(ttl)) {
            return None;
        }
        let chunk = self.chunk_of(handle.page_id, handle.generation)?;
        // If the chunk is freed while we copy, the bytes stay valid: `chunk` keeps the
        // memory mapped, and it is never used for anything else.
        chunk.read(handle.offset, handle.size)
    }

    /// Record that an entry has been consumed. Call it exactly once per entry: chunks
    /// count acknowledgements, so a duplicate can free one that is still in use.
    pub fn acknowledge(&self, handle: &OverflowHandle) -> bool {
        match self.chunk_of(handle.page_id, handle.generation) {
            Some(chunk) => {
                chunk.ack();
                true
            }
            None => false,
        }
    }

    fn chunk_of(&self, id: u32, generation: u32) -> Option<Arc<Chunk>> {
        let chunk = self.store.chunk(id).ok()??;
        (chunk.generation == generation).then_some(chunk)
    }

    // ── Maintenance ───────────────────────────────────────────────────

    /// Free sealed chunks that have been fully acknowledged for `decay_timeout_ms`, or
    /// that were sealed more than `ttl_ms` ago (`None` = never expire). Also finishes
    /// work that dead processes left behind, and unmaps chunks that others freed.
    ///
    /// Safe to call at any time from any number of processes. Returns the number of
    /// chunks freed.
    pub fn cleanup_chunks(&self, ttl_ms: Option<u64>, decay_timeout_ms: u64) -> usize {
        self.store.cleanup(ttl_ms, decay_timeout_ms)
    }

    /// Chunks sealed at least `min_age_ms` ago that still have unacknowledged entries.
    ///
    /// If nothing refers to such a chunk any more (a consumer crashed, say), pass it
    /// to [`free_chunk`](Self::free_chunk).
    pub fn stale_chunks(&self, min_age_ms: u64) -> Vec<ChunkRef> {
        let now = now_ms();
        self.store
            .ready_chunks()
            .filter(|(_, c)| {
                let usage = c.usage();
                usage.sealed()
                    && c.acked() < usage.entries()
                    && now.saturating_sub(c.sealed_at(now)) >= min_age_ms
            })
            .map(|(_, c)| ChunkRef {
                id: c.id,
                generation: c.generation,
            })
            .collect()
    }

    /// Free a sealed chunk, whether or not its entries were acknowledged. Reads that
    /// are in progress, here or in other processes, still complete correctly. Appends
    /// that are still copying their data move to another chunk.
    ///
    /// False if it is already gone or not sealed, or if another process holds the store's
    /// lock for too long; then try again.
    pub fn free_chunk(&self, chunk: ChunkRef) -> bool {
        self.store
            .ready_chunks()
            .find(|(_, c)| c.id == chunk.id && c.generation == chunk.generation)
            .is_some_and(|(index, c)| {
                c.usage().sealed() && {
                    c.refuse_late_writes();
                    self.store.retire(index, &c)
                }
            })
    }

    // ── Introspection ─────────────────────────────────────────────────

    /// Number of chunks that exist now, across all processes.
    pub fn chunk_count(&self) -> usize {
        self.store.ctrl.occupied().count()
    }

    /// Largest payload one append can store: a chunk minus its header.
    pub fn data_capacity(&self) -> usize {
        self.store.capacity() as usize
    }

    /// The ID given when the store was created.
    pub fn store_id(&self) -> u64 {
        self.store.ctrl.store_id.load(Ordering::Relaxed)
    }

    /// Statistics read from shared memory, so they cover every process.
    pub fn stats(&self) -> SharedStats {
        let ctrl: &Ctrl = &self.store.ctrl;
        let (total_entries, total_bytes) = ctrl.freed_totals();
        let mut stats = SharedStats {
            chunk_size: self.store.chunk_size,
            max_chunks: Some(ctrl.max_chunks.load(Ordering::Relaxed)).filter(|&n| n != 0),
            live_chunks: self.chunk_count() as u32,
            total_entries,
            total_bytes,
            ..SharedStats::default()
        };
        for (_, chunk) in self.store.ready_chunks() {
            // Before the usage: acknowledgements must not appear to exceed entries.
            let acked = chunk.acked();
            let usage = chunk.usage();
            stats.sealed_chunks += u32::from(usage.sealed());
            stats.capacity_bytes += u64::from(self.store.capacity());
            stats.used_bytes += u64::from(usage.used());
            stats.entries += u64::from(usage.entries());
            stats.unacked_entries += u64::from(usage.entries().saturating_sub(acked));
        }
        stats.total_entries += stats.entries;
        stats.total_bytes += stats.used_bytes;
        stats
    }

    /// Print all chunks to stderr.
    pub fn debug_chunks(&self) {
        let heads: Vec<u32> = self
            .store
            .ctrl
            .shard_heads
            .iter()
            .map(|h| h.load(Ordering::Acquire))
            .collect();
        eprintln!("  [DEBUG] shards={heads:?}, chunks={}", self.chunk_count());
        for (_, chunk) in self.store.ready_chunks() {
            let usage = chunk.usage();
            eprintln!(
                "    chunk[{}]: gen={} entries={} acked={} used={}/{} sealed={} {}",
                chunk.id,
                chunk.generation,
                usage.entries(),
                chunk.acked(),
                usage.used(),
                self.data_capacity(),
                usage.sealed(),
                if heads.contains(&chunk.id) {
                    "<-- ACTIVE"
                } else {
                    ""
                }
            );
        }
    }
}

fn read_magic_and_version(map: &Mapping) -> (u64, u32) {
    debug_assert!(map.len() >= 128);
    let p = map.as_ptr();
    // SAFETY: callers map at least 128 bytes, page-aligned. Every version keeps these
    // two fields at offsets 0 and 8, and any bit pattern is valid.
    unsafe {
        (
            (*p.cast::<AtomicU64>()).load(Ordering::Acquire),
            (*p.add(8).cast::<AtomicU32>()).load(Ordering::Acquire),
        )
    }
}

/// Earlier builds of v4 ended immediately after the directory and used
/// namespace-based names. Never cast their smaller mapping to the new Ctrl.
fn unlink_preliminary_v4(map: &Mapping, namespace: &str) {
    let slots = std::mem::offset_of!(Ctrl, slots);
    if map.len() < slots + DIR_SLOTS * 8 {
        return;
    }
    // SAFETY: the common prefix and all 8-byte slots fit and are aligned.
    unsafe {
        let state = map.as_ptr().add(std::mem::offset_of!(Ctrl, state));
        (*state.cast::<AtomicU32>()).store(CTRL_CLOSED, Ordering::Release);
        let directory = map.as_ptr().add(slots).cast::<AtomicU64>();
        for index in 0..DIR_SLOTS {
            let word = (*directory.add(index)).load(Ordering::Acquire);
            if word >> 62 != 0 {
                shm::unlink(&legacy_chunk_name(namespace, word as u32));
            }
        }
    }
}

/// Unlink every chunk of a store, and stop processes that still have it open from
/// adding more.
fn unlink_all_chunks(ctrl: &Ctrl) {
    ctrl.state.store(CTRL_CLOSED, Ordering::Release);
    for (index, slot) in ctrl.occupied() {
        if let Slot::Allocating { id, generation } = slot {
            // Cancel publication before unlinking. If the CAS lost, the
            // allocator already published and we still own deletion.
            ctrl.swap_slot(index, slot, Slot::Freeing { id, generation });
        }
        if let Some(id) = slot.id() {
            shm::unlink(&ctrl.chunk_name(id));
        }
    }
}

impl std::fmt::Debug for SharedBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedBackend")
            .field("namespace", &self.store.namespace)
            .field("stats", &self.stats())
            .finish()
    }
}

impl Drop for SharedBackend {
    fn drop(&mut self) {
        // First, so that nothing is allocated while or after we unlink.
        self.worker.stop();
        // A forked child must not delete its parent's store, and nobody may delete a
        // newer store that took over the name.
        if self.unlink_on_drop_in == Some(std::process::id()) {
            self.store.delete_if_current();
        }
    }
}

#[cfg(test)]
#[path = "shared_tests.rs"]
mod tests;
