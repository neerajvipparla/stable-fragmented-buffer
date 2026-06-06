# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
cargo build                   # Debug build
cargo build --release         # Release build
cargo test                    # Run all tests (35 unit + 2 doc-tests)
cargo test lifecycle -- --nocapture  # Run lifecycle tests with print traces
cargo test --release          # Run tests with optimizations
cargo clippy                  # Lint
cargo fmt                     # Format
cargo fmt --check             # Check formatting

# Run benchmarks
cargo run --example shared_lifecycle_benchmark --release
cargo run --example statistical_benchmark --release
```

## Architecture

`stable-fragmented-buffer` is a high-performance, in-memory blob store that guarantees **pointer stability**: once data is written, its memory address never moves. This is achieved by chaining fixed-size pages/chunks rather than reallocating.

### Module Layout

```
src/
├── backend/
│   ├── mod.rs              # StorageBackend trait (pluggable storage interface)
│   ├── segmented.rs        # SegmentedBackend — BTreeMap<u32, Page> heap pages
│   ├── shared.rs           # SharedBackend — /dev/shm cross-process IPC (primary)
│   └── shared_tests.rs     # SharedBackend unit tests (10 tests)
├── types/
│   ├── mod.rs              # Module docs + re-exports
│   ├── types.rs            # BlobHandle, Config, BlobError, now_ms()
│   └── overflow_handle.rs  # OverflowHandle (24B, #[repr(C)], cross-process)
├── page/
│   ├── mod.rs              # Module docs
│   ├── page.rs             # Page struct (heap page with CAS append)
│   └── store.rs            # PinnedBlobStore (public API facade)
├── lifecycle/
│   ├── mod.rs              # BlobStoreLifecycleExt trait + module docs
│   ├── lifecycle.rs        # LifecycleManager (background cleanup thread)
│   └── lifecycle_tests.rs  # Lifecycle tests (17 tests)
├── profiling/
│   └── mod.rs              # Profiler (lock-free atomic counters)
└── lib.rs                  # Crate root + re-exports + 3 integration tests
```

### Layers

**Public API** — `PinnedBlobStore` in `src/page/store.rs`
- Heap mode: `append(&[u8]) -> BlobHandle`, `get(&BlobHandle) -> Option<Vec<u8>>`
- Shared mode: `append_shared(&[u8]) -> OverflowHandle`, `resolve(&OverflowHandle) -> Option<Vec<u8>>`
- `new_shared(config, namespace, chunk_size)` / `attach_shared(config, namespace)` — create or join a cross-process arena
- `new_shared_with_limit(config, namespace, chunk_size, max_chunks)` — with backpressure

**SharedBackend** (`src/backend/shared.rs`) — the production backend:
- Files in `/dev/shm`: one 128-byte control file + N data chunks (default 32 MB each)
- All synchronization via atomics embedded in the mmap region (no OS IPC)
- 8-shard write pool: each OS thread deterministically maps to one of 8 `shard_head` AtomicU32s, reducing CAS contention 8× under concurrent writes
- Proactive prefetch: pre-allocates next chunk when active chunk hits 80% usage (configurable)
- mmap page pre-faulting: newly allocated chunks are pre-faulted in a background thread, eliminating kernel page-fault latency spikes for large writes
- Backpressure via `max_chunks` limit
- Crash recovery via `SharedBackend::cleanup_namespace(namespace)`

**LifecycleManager** (`src/lifecycle/lifecycle.rs`) — background cleanup thread:
- **Scale-up (prefetch)**: next chunk pre-allocated at 80% capacity (configurable)
- **Scale-down (ack + decay)**: chunks freed after all entries acknowledged + `decay_timeout_ms` elapsed
- **TTL expiry**: chunks freed when `now - first_write_ts > default_ttl_ms`, even without acks (handles consumer crashes)
- Freed chunks are unlinked from `/dev/shm` (real memory reclamation, not just header reset)

**Profiler** (`src/profiling/mod.rs`) — lock-free metrics via atomics (Relaxed writes, Acquire reads)

### Key Types

- `OverflowHandle` — 24-byte `#[repr(C)]` cross-process reference: `page_id`, `offset`, `size`, `generation`, `timestamp`. Serializable via `as_bytes()`/`from_bytes()`.
- `BlobHandle` — 32-byte heap-mode reference: `page_id`, `offset`, `size`, `timestamp`, `generation`, `end_page_id`, `total_size`
- `Config` — tunable: `page_size` (1MB), `prefetch_threshold` (0.8), `decay_timeout_ms` (5000), `default_ttl_ms` (30000)
- `BlobError` — `HandleExpired`, `InvalidHandle`, `OutOfMemory`, `DataTooLarge`, `PageFull`

### Shared Backend Memory Layout

**Control file** (`/dev/shm/{ns}_ctrl`, 128 bytes, version 3):
- Offsets 0-7: magic (8B)
- Offsets 8-11: version (4B) — current: 3
- Offsets 12-15: chunk_size (4B)
- Offsets 16-19: shard_heads[0] (AtomicU32) — active chunk for shard 0
- Offsets 20-23: chunk_count (AtomicU32)
- Offsets 24-27: generation (AtomicU32)
- Offsets 28-55: shard_heads[1..7] (7 × AtomicU32) — active chunks for shards 1–7
- Offsets 56-127: reserved

All shard_heads initialize to `u32::MAX` (unassigned). A shard claims `chunk_count - 1` on its first write. When a shard's chunk fills, only that shard advances its head.

**Chunk header** (first 128 bytes of each `/dev/shm/{ns}_data_N`, version 2):

*Cache line 0 — write path (bytes 0–63):*
- Offset 0: used (AtomicU32) — bytes reserved via CAS
- Offset 4: generation (AtomicU32)
- Offset 8: entry_count (AtomicU32) — incremented per append
- Offset 12: _pad (4B) — align next field
- Offset 16: first_write_ts (AtomicU64) — stamped on first append, used for TTL expiry
- Offsets 24-63: reserved

*Cache line 1 — ack path (bytes 64–127):*
- Offset 64: ack_count (AtomicU32) — own cache line, no false sharing with writers
- Offset 68: _pad (4B) — align next field
- Offset 72: empty_since (AtomicU64) — set when ack_count reaches entry_count
- Offsets 80-127: reserved

Data region starts at byte 128.

### Concurrency Model

- Space reservation within chunks: lock-free CAS loop on `used` (`AtomicU32`)
- Shard selection: `thread_id_hash() % 8` — O(1), no allocation, deterministic across processes
- Per-shard active chunk: 8 independent `shard_head` AtomicU32s in the control file (version 3)
- Chunk ID allocation: CAS loop on `chunk_count` (shared across shards, prevents duplicate IDs)
- Write-path / ack-path isolation: `used`/`entry_count` on cache line 0; `ack_count`/`empty_since` on cache line 1 (eliminates false sharing)
- Chunk map: `parking_lot::RwLock<BTreeMap<u32, Arc<SharedChunk>>>`
- Generation counters (`AtomicU32`): prevent ABA problems on recycled chunks
- `resolve()` returns `Vec<u8>` (owned copy) + post-copy generation recheck to prevent data corruption from concurrent cleanup

### Lifecycle Cleanup Flow

A non-active chunk is freed when **either**:
1. All entries acknowledged (`ack_count >= entry_count`) AND decay timeout elapsed, **or**
2. TTL expired (`now - first_write_ts > ttl_ms`) regardless of ack state

Freed chunks are removed from the in-memory map AND unlinked from `/dev/shm` (real tmpfs memory reclamation).

### Capacity Limits

- Max chunks: `u32::MAX - 1` (~4 billion), or `max_chunks` config
- Max chunk size: `u32::MAX` (4 GB), stored as u32 in control file
- Max single append: `chunk_size - 128` bytes (shared mode does not span chunks; 128-byte header)
- Default: 32 MB chunks = ~33 million bytes per append
- Practical limit: `/dev/shm` size (typically 50% of RAM on Linux)

### Tests

- 35 unit tests: 3 integration (lib.rs), 3 types, 12 shared backend, 17 lifecycle
- 2 doc-tests
- Shared backend tests include: version mismatch rejection, multishard write correctness
- Lifecycle tests cover: ack cleanup, partial ack safety, decay timeout, TTL expiry, prefetch, shm file unlink, background thread, concurrent safety
- Run `cargo test lifecycle -- --nocapture` for traced output showing each step

### Version History

| Version | Changes |
|---|---|
| v1 | Initial layout: 64B chunk header, single `write_head` |
| v2 | Chunk header split to 128B: `ack_count` on own cache line (eliminates write/ack false sharing) |
| v3 | Control file: 8 shard heads replace single `write_head` (reduces CAS contention 8×) |

Run `SharedBackend::cleanup_namespace(ns)` before upgrading between versions.
