//! Shared-memory layout, version 4: the control file and the chunk header.
//!
//! Every field is an atomic, because any process may read it at any time.
//! Groups of fields with different writers are 128 bytes apart: that is a cache
//! line on Apple silicon, and an adjacent-line prefetch pair on x86.

use super::lock::NamespaceLock;
use super::shm::{Mapping, ShmError};
use crate::types::now_ms;
use std::mem::{offset_of, size_of};
use std::ptr;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

pub(super) const CTRL_MAGIC: u64 = 0x444D_5850_5F4F_5646; // "DMXP_OVF"
pub(super) const CTRL_VERSION: u32 = 4;
const CHUNK_MAGIC: u64 = 0x5346_425F_4348_4E34; // "SFB_CHN4"

/// Number of independent write shards.
pub(super) const N_SHARDS: usize = 8;
/// Most chunks that can exist at once.
pub(super) const DIR_SLOTS: usize = 16 * 1024;
/// "No chunk" in a shard head. Never used as a chunk ID.
pub(super) const NO_CHUNK: u32 = u32::MAX;

// ── Control file ──────────────────────────────────────────────────────────

// 0 = being created.
// Distinct from the preliminary v4 marker (1): old clients cannot safely
// participate in the revised directory and naming protocol.
pub(super) const CTRL_READY: u32 = 0x5346_4204;
/// The store was deleted. Processes still attached must not add chunks to it.
pub(super) const CTRL_CLOSED: u32 = 2;

#[repr(C)]
pub(super) struct Ctrl {
    // Written once by the creator.
    pub magic: AtomicU64,
    pub version: AtomicU32,
    pub chunk_size: AtomicU32,
    /// `CTRL_*`. READY is stored last, after everything else in here.
    pub state: AtomicU32,
    /// 0 = no limit.
    pub max_chunks: AtomicU32,
    pub store_id: AtomicU64,
    /// Random; tells this store from a later one with the same name.
    pub instance: AtomicU64,
    _pad0: [u64; 11],

    // Written when chunks come and go.
    /// Number of chunk IDs handed out so far.
    pub next_seq: AtomicU64,
    /// Directory slots at or above this index were never used.
    pub slots_used: AtomicU32,
    _pad1: u32,
    /// Totals from chunks already freed, so statistics cover the store's whole life.
    pub freed_entries: AtomicU64,
    pub freed_bytes: AtomicU64,
    /// One retirement at a time holds the namespace lock. Before its CAS
    /// record the absolute totals that should replace the counters if it wins.
    pending_index: AtomicU64, // slot + 1, zero if no transfer is pending
    pending_free: AtomicU64,
    pending_entries: AtomicU64,
    pending_bytes: AtomicU64,
    _pad2: [u64; 8],

    /// The chunk each shard writes to, or `NO_CHUNK`. Only a hint: writers check
    /// the chunk itself, so a wrong value costs a retry and nothing else.
    pub shard_heads: [AtomicU32; N_SHARDS],
    _pad3: [u64; 28],

    /// Every chunk that exists owns one slot (see [`Slot`]). A limit of N chunks
    /// means only the first N slots may be used, so there is no separate count
    /// that a crash could leave wrong.
    pub slots: [AtomicU64; DIR_SLOTS],
    /// Published before the allocation claim under the namespace lock.
    pub allocation_ms: [AtomicU64; DIR_SLOTS],
}

const _: () = {
    assert!(offset_of!(Ctrl, next_seq) == 128);
    assert!(offset_of!(Ctrl, shard_heads) == 256);
    assert!(offset_of!(Ctrl, slots) == 512);
    assert!(size_of::<Ctrl>() == 512 + DIR_SLOTS * 16);
};

/// The mapped control file.
pub(super) struct CtrlFile(Mapping);

impl CtrlFile {
    pub(super) const SIZE: usize = size_of::<Ctrl>();

    /// `map` must be a control file of this version; `None` if it is too small.
    pub(super) fn new(map: Mapping) -> Option<Self> {
        (map.len() >= Self::SIZE).then_some(Self(map))
    }
}

impl std::ops::Deref for CtrlFile {
    type Target = Ctrl;
    fn deref(&self) -> &Ctrl {
        // SAFETY: `new` checked the size, mappings are page-aligned, and every field
        // is an atomic (or padding), for which any bit pattern is valid.
        unsafe { &*self.0.as_ptr().cast::<Ctrl>() }
    }
}

/// One directory slot, packed into a word so each step of a chunk's life is one CAS:
/// `Free → Allocating → Ready → Freeing → Free`.
///
/// Any process can finish another's work. `Freeing` can be completed at once,
/// because every step of it can be repeated. `Allocating` is taken back after a
/// timeout; if the allocator was merely slow, its own CAS to `Ready` fails and it
/// discards the chunk, so a wrong guess is harmless.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Slot {
    Free,
    Allocating { id: u32, generation: u32 },
    Ready { id: u32, generation: u32 },
    Freeing { id: u32, generation: u32 },
}

pub(super) const MAX_GENERATION: u64 = (1 << 30) - 1;

impl Slot {
    pub(super) fn pack(self) -> u64 {
        let (state, id, generation) = match self {
            Slot::Free => return 0,
            Slot::Allocating { id, generation } => (1, id, generation),
            Slot::Ready { id, generation } => (2, id, generation),
            Slot::Freeing { id, generation } => (3, id, generation),
        };
        state << 62 | u64::from(generation) << 32 | u64::from(id)
    }

    pub(super) fn unpack(word: u64) -> Self {
        let id = word as u32;
        let generation = (word >> 32 & MAX_GENERATION) as u32;
        match word >> 62 {
            0 => Slot::Free,
            1 => Slot::Allocating { id, generation },
            2 => Slot::Ready { id, generation },
            _ => Slot::Freeing { id, generation },
        }
    }

    pub(super) fn id(self) -> Option<u32> {
        match self {
            Slot::Free => None,
            Slot::Allocating { id, .. } | Slot::Ready { id, .. } | Slot::Freeing { id, .. } => Some(id),
        }
    }
}

impl Ctrl {
    pub(super) fn slot(&self, index: usize) -> Slot {
        // Acquire: seeing Ready means seeing the initialised chunk behind it.
        Slot::unpack(self.slots[index].load(Ordering::Acquire))
    }

    pub(super) fn swap_slot(&self, index: usize, from: Slot, to: Slot) -> bool {
        // Release publishes whatever the transition promises (chunk ready, name removed).
        self.slots[index]
            .compare_exchange(
                from.pack(),
                to.pack(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// The directory CAS commits the prepared totals. Readers can use them
    /// immediately, even if the retiring process never runs again.
    pub(super) fn freed_totals(&self) -> (u64, u64) {
        let index = self.pending_index.load(Ordering::Acquire).wrapping_sub(1);
        if index < DIR_SLOTS as u64
            && self.slots[index as usize].load(Ordering::Acquire)
                == self.pending_free.load(Ordering::Relaxed)
        {
            return (
                self.pending_entries.load(Ordering::Relaxed),
                self.pending_bytes.load(Ordering::Relaxed),
            );
        }
        (
            self.freed_entries.load(Ordering::Relaxed),
            self.freed_bytes.load(Ordering::Relaxed),
        )
    }

    /// Replay is idempotent even after a crash between the two stores.
    /// Must precede any reuse of the journal or the freeing slot.
    pub(super) fn settle_totals(&self, _lock: &NamespaceLock) {
        if self.pending_index.load(Ordering::Acquire) != 0 {
            let (entries, bytes) = self.freed_totals();
            self.freed_entries.store(entries, Ordering::Relaxed);
            self.freed_bytes.store(bytes, Ordering::Relaxed);
            self.pending_index.store(0, Ordering::Release);
        }
    }

    pub(super) fn begin_retirement(
        &self,
        lock: &NamespaceLock,
        index: usize,
        chunk: &Chunk,
    ) -> bool {
        self.settle_totals(lock);
        let (id, generation) = (chunk.id, chunk.generation);
        let ready = Slot::Ready { id, generation };
        if self.slot(index) != ready {
            return false;
        }
        let freeing = Slot::Freeing { id, generation };
        let usage = chunk.usage();
        let (entries, bytes) = self.freed_totals();
        self.pending_entries.store(entries + u64::from(usage.entries()), Ordering::Relaxed);
        self.pending_bytes.store(bytes + u64::from(usage.used()), Ordering::Relaxed);
        self.pending_free.store(freeing.pack(), Ordering::Relaxed);
        self.pending_index.store(index as u64 + 1, Ordering::Release);
        self.swap_slot(index, ready, freeing)
    }

    /// Slots in use, with their index.
    pub(super) fn occupied(&self) -> impl Iterator<Item = (usize, Slot)> + '_ {
        let n = (self.slots_used.load(Ordering::Acquire) as usize).min(DIR_SLOTS);
        (0..n)
            .map(|i| (i, self.slot(i)))
            .filter(|(_, s)| *s != Slot::Free)
    }

    pub(super) fn is_head(&self, id: u32) -> bool {
        self.shard_heads
            .iter()
            .any(|h| h.load(Ordering::Acquire) == id)
    }
}

// ── Chunk ─────────────────────────────────────────────────────────────────

const CHUNK_READY: u32 = 1;
const CHUNK_FREED: u32 = 2;

#[repr(C)]
struct ChunkHeader {
    // Read by everyone, written a handful of times in the chunk's life.
    magic: AtomicU64,
    /// `CHUNK_*`. READY is stored last during setup.
    state: AtomicU32,
    id: AtomicU32,
    generation: AtomicU32,
    slot: AtomicU32,
    created_at: AtomicU64,
    /// When the chunk was sealed (ms); 0 = not stamped yet.
    sealed_at: AtomicU64,
    /// When both sealed and fully acknowledged (ms); 0 = not yet.
    empty_since: AtomicU64,
    /// The usage word when [`Chunk::idle_ms`] last saw it change, and that time.
    idle_usage: AtomicU64,
    idle_since: AtomicU64,
    /// Latest handle completed after sealing, or MAX once the chunk is to be freed.
    late_write: AtomicU64,
    _pad1: [u64; 7],

    /// Written by producers: see [`Usage`].
    usage: AtomicU64,
    _pad2: [u64; 15],

    /// Low half: acknowledgements. High half: final entry count at seal.
    acked: AtomicU64,
    _pad3: [u64; 15],
}

pub(crate) const CHUNK_HEADER_SIZE: usize = size_of::<ChunkHeader>();

const _: () = {
    assert!(offset_of!(ChunkHeader, usage) == 128);
    assert!(offset_of!(ChunkHeader, acked) == 256);
    assert!(CHUNK_HEADER_SIZE == 384);
};

/// Bytes used (32 bits), entries (31) and the sealed flag (1), in one atomic.
///
/// Reserving space and counting the entry are therefore one step. An entry whose
/// data is still being copied is already counted and can't have been acknowledged,
/// so its chunk never looks fully read. Once sealed, the word never changes again.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Usage(u64);

const SEALED: u64 = 1 << 63;
const MAX_ENTRIES: u32 = (1 << 31) - 1;

impl Usage {
    pub(super) fn used(self) -> u32 {
        self.0 as u32
    }
    pub(super) fn entries(self) -> u32 {
        (self.0 >> 32) as u32 & MAX_ENTRIES
    }
    pub(super) fn sealed(self) -> bool {
        self.0 & SEALED != 0
    }
    /// The word after one more entry of `len` bytes, if it is allowed and fits.
    fn plus(self, len: u32, capacity: u32) -> Option<Self> {
        let used = self.used().checked_add(len)?;
        if self.sealed() || used > capacity || self.entries() == MAX_ENTRIES {
            return None;
        }
        Some(Self(
            u64::from(self.entries() + 1) << 32 | u64::from(used),
        ))
    }
}

/// One mapped data chunk. The memory stays valid while this exists, even after
/// another process frees the chunk, and is never reused for other data.
pub(super) struct Chunk {
    map: Mapping,
    pub(super) id: u32,
    pub(super) generation: u32,
    capacity: u32,
}

impl Chunk {
    /// Create chunk `id`, optionally faulting in its memory first. It isn't usable
    /// until [`publish`](Self::publish).
    pub(super) fn create(
        name: &str,
        size: usize,
        id: u32,
        generation: u32,
        prefault: bool,
        lock: Option<NamespaceLock<'_>>,
    ) -> Result<Self, ShmError> {
        let map = Mapping::create_locked(name, size, lock)?;
        if prefault {
            map.prefault_exclusive(); // may write zeros, so before the header
        }
        let chunk = Self {
            map,
            id,
            generation,
            capacity: (size - CHUNK_HEADER_SIZE) as u32,
        };
        let h = chunk.header();
        // The object starts zeroed. Nobody reads these until READY is published.
        h.id.store(id, Ordering::Relaxed);
        h.generation.store(generation, Ordering::Relaxed);
        h.created_at.store(now_ms(), Ordering::Relaxed);
        h.magic.store(CHUNK_MAGIC, Ordering::Relaxed);
        Ok(chunk)
    }

    /// Map chunk `id`. `Ok(None)` if the object isn't a ready chunk with that ID.
    pub(super) fn open(name: &str, size: usize, id: u32) -> Result<Option<Self>, ShmError> {
        let map = match Mapping::open(name, size) {
            Ok(map) => map,
            Err(ShmError::NotFound | ShmError::TooSmall) => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut chunk = Self {
            map,
            id,
            generation: 0,
            capacity: (size - CHUNK_HEADER_SIZE) as u32,
        };
        let h = chunk.header();
        // The Acquire load of READY makes the fields read after it valid.
        if h.state.load(Ordering::Acquire) != CHUNK_READY
            || h.magic.load(Ordering::Relaxed) != CHUNK_MAGIC
            || h.id.load(Ordering::Relaxed) != id
        {
            return Ok(None);
        }
        chunk.generation = h.generation.load(Ordering::Relaxed);
        Ok(Some(chunk))
    }

    fn header(&self) -> &ChunkHeader {
        // SAFETY: both constructors map at least CHUNK_HEADER_SIZE bytes, mappings are
        // page-aligned, and every field is an atomic or padding.
        unsafe { &*self.map.as_ptr().cast::<ChunkHeader>() }
    }

    /// Mark the chunk ready. Release: whoever sees READY sees the header.
    pub(super) fn publish(&self, index: usize) {
        self.header().slot.store(index as u32, Ordering::Relaxed);
        self.header().state.store(CHUNK_READY, Ordering::Release);
    }

    /// The header is initialized before the directory CAS. A stale shard
    /// can find the object by name during that window, even after ID wrap.
    pub(super) fn published_in(&self, ctrl: &Ctrl) -> bool {
        let index = self.header().slot.load(Ordering::Relaxed) as usize;
        index < DIR_SLOTS
            && ctrl.slot(index) == (Slot::Ready { id: self.id, generation: self.generation })
    }

    pub(super) fn mark_freed(&self) {
        self.header().state.store(CHUNK_FREED, Ordering::Release);
    }

    pub(super) fn is_freed(&self) -> bool {
        self.header().state.load(Ordering::Acquire) != CHUNK_READY
    }

    pub(super) fn prefault_shared(&self) {
        self.map.prefault_shared();
    }

    /// Reserve `len` bytes and count one entry. `None` if sealed or without room.
    pub(super) fn reserve(&self, len: u32) -> Option<Usage> {
        let word = &self.header().usage;
        let mut current = Usage(word.load(Ordering::Relaxed));
        loop {
            let next = current.plus(len, self.capacity)?;
            // Relaxed is enough: the reservation only hands out a byte range. The data
            // is published by whatever channel carries the handle, and cleanup relies
            // on this word's own modification order plus `acked`.
            match word.compare_exchange_weak(
                current.0,
                next.0,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(next),
                Err(actual) => {
                    current = Usage(actual);
                    std::hint::spin_loop();
                }
            }
        }
    }

    /// Copy `data` into the range that `reserve(data.len())` returned `after` for.
    /// Returns the offset.
    pub(super) fn write(&self, after: Usage, data: &[u8]) -> u32 {
        let offset = after.used() - data.len() as u32;
        // SAFETY: `reserve` checked that the range ends within capacity, and gave it to
        // this caller alone.
        unsafe {
            ptr::copy_nonoverlapping(
                data.as_ptr(),
                self.map
                    .as_ptr()
                    .add(CHUNK_HEADER_SIZE + offset as usize),
                data.len(),
            );
        }
        offset
    }

    /// Copy out `len` bytes at `offset`, or `None` if out of bounds.
    pub(super) fn read(&self, offset: u32, len: u32) -> Option<Vec<u8>> {
        if offset.checked_add(len)? > self.capacity {
            return None;
        }
        let len = len as usize;
        let mut out = Vec::with_capacity(len);
        // SAFETY: the source range is inside the mapping (checked above), and `out` has
        // room for `len` bytes, all initialised by the copy before `set_len`. The bytes
        // were written before the handle was handed over and never change.
        unsafe {
            ptr::copy_nonoverlapping(
                self.map
                    .as_ptr()
                    .add(CHUNK_HEADER_SIZE + offset as usize),
                out.as_mut_ptr(),
                len,
            );
            out.set_len(len);
        }
        Some(out)
    }

    pub(super) fn usage(&self) -> Usage {
        Usage(self.header().usage.load(Ordering::Acquire))
    }

    pub(super) fn has_room(&self, len: u32) -> bool {
        self.usage().plus(len, self.capacity).is_some()
    }

    /// Stop further writes for good, and return the now-final usage.
    ///
    /// Always safe, even while other shards still point here: the flag is in the
    /// word they CAS to reserve space, so their next append fails and moves on.
    pub(super) fn seal(&self) -> Usage {
        let h = self.header();
        let before = h.usage.fetch_or(SEALED, Ordering::AcqRel);
        // A time sampled before the seal might predate completed writes.
        self.sealed_at(now_ms());
        let final_usage = Usage(before | SEALED);
        // Whichever happens last (seal or final ack) sees the other in
        // this word's modification order and starts decay.
        let count = final_usage.entries();
        let acked = h.acked.fetch_or(u64::from(count) << 32, Ordering::AcqRel) as u32;
        if acked == count {
            self.empty_since();
        }
        final_usage
    }

    /// Usually the seal will be later than the handle. A writer overtaken by
    /// sealing must extend the TTL or discard its reservation and retry. The
    /// same atomic decides both, even if cleanup paused just before retiring.
    #[inline]
    pub(super) fn finish_write(&self, timestamp: u64) -> bool {
        !self.usage().sealed()
            || self.header().late_write.fetch_max(timestamp, Ordering::AcqRel) != u64::MAX
    }

    /// Make every `finish_write` from now on fail, because the chunk is about to be freed.
    pub(super) fn refuse_late_writes(&self) {
        self.header().late_write.store(u64::MAX, Ordering::Release);
    }

    pub(super) fn expire(&self, now: u64, ttl: u64) -> bool {
        let late = &self.header().late_write;
        let last = late.load(Ordering::Acquire);
        if last == u64::MAX {
            return true; // the expiring process may have died
        }
        let sealed = self.sealed_at(now_ms());
        now.saturating_sub(sealed.max(last)) > ttl
            && late.compare_exchange(last, u64::MAX, Ordering::AcqRel, Ordering::Acquire).is_ok()
    }

    /// When a sealed chunk was sealed. Stamps it if the sealer died before doing so.
    pub(super) fn sealed_at(&self, now: u64) -> u64 {
        stamp(&self.header().sealed_at, now)
    }

    /// Cleanup can supply a missing stamp if the final reader or sealer died.
    pub(super) fn empty_since(&self) -> u64 {
        let cell = &self.header().empty_since;
        match cell.load(Ordering::Acquire) {
            0 => stamp(cell, now_ms()),
            since => since,
        }
    }

    /// How long the chunk has gone without a write, as far as calls to this function
    /// could tell: the first call after a write returns 0.
    pub(super) fn idle_ms(&self, now: u64) -> u64 {
        let h = self.header();
        let usage = self.usage().0;
        // Racing callers can only make each other see too short a time.
        if h.idle_usage.load(Ordering::Acquire) != usage {
            h.idle_since.store(now, Ordering::Relaxed);
            h.idle_usage.store(usage, Ordering::Release);
            return 0;
        }
        now.saturating_sub(h.idle_since.load(Ordering::Relaxed))
    }

    pub(super) fn created_at(&self) -> u64 {
        self.header().created_at.load(Ordering::Relaxed)
    }

    pub(super) fn ack(&self) {
        // Release: the reader's copy happens before anyone sees the chunk as fully read.
        let before = self.header().acked.fetch_add(1, Ordering::Release);
        if (before as u32).wrapping_add(1) == (before >> 32) as u32 {
            self.empty_since();
        }
    }

    pub(super) fn acked(&self) -> u32 {
        self.header().acked.load(Ordering::Acquire) as u32
    }
}

/// Set `cell` to `now` if it is still 0, and return its value.
fn stamp(cell: &AtomicU64, now: u64) -> u64 {
    match cell.compare_exchange(0, now, Ordering::AcqRel, Ordering::Acquire) {
        Ok(_) => now,
        Err(existing) => existing,
    }
}
