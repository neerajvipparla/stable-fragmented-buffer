> **Historical note.** An old work plan. It does not describe the current code; see [README.md](../../README.md).

# shm-perf-fixes — Implementation Phases

Fixes six issues found in the initial benchmark run against the `/dev/shm` shared-memory path.
Heap mode (`SegmentedBackend`) is out of scope — DMXP no longer uses it.

## Design Decisions (locked)

| Decision | Choice | Rationale |
|---|---|---|
| Implementation order | bench → config → cache align → prefault → CAS sharding | Bench fixes first give clean signal; sharding last validates against stable baseline |
| Header layout break | Clean break: bump `CTRL_VERSION` 1 → 2, return error if mismatch | No migration code; callers run `cleanup_namespace` before upgrade |
| CAS shard count | 8 shards, `thread_id_hash() % 8` | Covers the observed 8T cliff; fits in 32B of reserved control file area |
| Pre-fault strategy | Page-stride touch in spawned thread after allocation; `MADV_POPULATE_WRITE` on Linux | Cross-platform; pre-fault runs before the new chunk is needed |
| Latency bench | `iter_custom` + single persistent histogram, print once | Eliminates 100-histogram flood; fixes "Unable to complete 100 samples" warning |
| Heap baseline bench | Remove entirely | Heap mode unused by DMXP; 32% CV makes it a bad reference |
| Config `page_size` | Keep field, add `// heap-mode only` doc | Removing changes heap-mode behavior for anyone using presets |

---

## Phase 1.0: Benchmark cleanup

- **What:** Two changes to `benches/`:
  1. Delete `bench_append_heap` function and its `criterion_group` entry from `benches/append_throughput.rs`
  2. Rewrite `latency_percentiles.rs` — all four bench functions (`latency_append_shared`, `latency_resolve`, `latency_acknowledge`, `latency_roundtrip`) restructured to use `iter_custom` with a single `Histogram<u64>` allocated outside the timed region, accumulating all ops across Criterion iterations, printed once after the loop ends
- **Data structures:** `Histogram<u64>` (hdrhistogram crate, already a dependency) allocated once per bench function, not per iteration
- **Files:** `benches/append_throughput.rs`, `benches/latency_percentiles.rs`
- **Inputs:** None
- **Done when:**
  - `cargo bench --bench append_throughput` produces no `append_heap` group
  - `cargo bench --bench latency_percentiles` prints exactly one HDR table per payload size per bench group, no repeated lines
  - No "Unable to complete 100 samples" warning
  - CV on latency measurements drops below 10% across runs
- **Status:** [ ]

---

## Phase 2.0: Config preset redesign (shared-mode only)

- **What:** Fix `Config::performance()` and `Config::memory_efficient()` in `src/types/types.rs` so they are meaningful for the `/dev/shm` path. The only shared-mode-relevant fields are `prefetch_threshold`, `decay_timeout_ms`, and `default_ttl_ms`. `page_size` is heap-only and gets a doc comment.
- **New values:**

  | Field | default | performance | memory_efficient |
  |---|---|---|---|
  | `page_size` | 1 MB | 1 MB (heap-only, unchanged) | 512 KB (heap-only, unchanged) |
  | `prefetch_threshold` | 0.80 | **0.70** — pre-allocate next chunk sooner, reduce stall risk | **0.95** — allocate only when nearly full |
  | `decay_timeout_ms` | 5000 | **2000** — reclaim `/dev/shm` faster | **500** — aggressive cleanup |
  | `default_ttl_ms` | 30000 | 30000 | 30000 |

- **Data structures:** `Config` struct (no layout change, only field values)
- **Files:** `src/types/types.rs`
- **Inputs:** Phase 1.0 complete (need clean bench signal to validate the change)
- **Done when:**
  - `cargo bench --bench append_throughput -- --baseline main` shows `performance` config at or below `default` latency for all payload sizes
  - `memory_efficient` remains fastest for large payloads (expected — higher threshold = less prefetch background noise)
  - `cargo test` passes (all 33 tests green)
- **Status:** [ ]

---

## Phase 3.0: Chunk header cache-line alignment

- **What:** Separate the write-path fields (`used`, `entry_count`) from the ack-path field (`ack_count`) onto distinct 64-byte cache lines in `SharedChunk`'s header. This eliminates the false-sharing that causes 2-thread ack efficiency to collapse to 19%.
- **Current layout** (all in cache line 0, bytes 0–63):
  ```
  0:  used            AtomicU32  (4B) — CAS'd by every writer
  4:  generation      AtomicU32  (4B)
  8:  entry_count     AtomicU32  (4B) — incremented by every writer
  12: ack_count       AtomicU32  (4B) — fetch_add by every consumer ← false share
  16: empty_since     AtomicU64  (8B)
  24: first_write_ts  AtomicU64  (8B)
  32: [reserved]      32B
  data at byte 64
  ```
- **New layout:**
  ```
  Cache line 0 — write path (bytes 0–63):
    0:  used            AtomicU32  (4B)
    4:  generation      AtomicU32  (4B)
    8:  entry_count     AtomicU32  (4B)
   12:  first_write_ts  AtomicU64  (8B)  ← moved here (written on first append)
   20:  [pad]           44B
  Cache line 1 — ack path (bytes 64–127):
   64:  ack_count       AtomicU32  (4B)  ← own cache line, no false share
   68:  empty_since     AtomicU64  (8B)
   76:  [pad]           52B
  Data region starts at byte 128
  ```
- **Version bump:** `CTRL_VERSION` 1 → 2 in `shared.rs`. `validate()` returns `Err` if version mismatches. All existing `/dev/shm` files from version 1 are incompatible — caller must run `cleanup_namespace` before first use.
- **Cascading changes:**
  - `SharedChunk::data_capacity()` → subtract 128 (not 64) from chunk size
  - `SharedChunk::data_ptr()` → offset 128
  - All accessor `fn` offsets for `ack_count` and `empty_since` update to line 1 positions
  - `CLAUDE.md` chunk header diagram updated
- **Files:** `src/backend/shared.rs`, `CLAUDE.md`
- **Inputs:** Phase 2.0 complete
- **Done when:**
  - `cargo test` passes
  - `cargo bench --bench concurrent_append` shows ack 2T efficiency ≥ 60% (up from 19%)
  - No version-1 files left in `/dev/shm` (CI/local cleanup required before run)
- **Status:** [ ]

---

## Phase 4.0: mmap page pre-faulting (64KB+ latency tail)

- **What:** After `allocate_next_chunk` maps a new chunk, spawn a detached thread to pre-fault all pages in the data region before any writer reaches that chunk. This eliminates the kernel page-fault spikes that cause p99.9=250µs and max=16ms on 64KB+ appends.
- **Mechanism:**
  ```
  after mmap succeeds in allocate_next_chunk:
    let ptr = data region start (byte 128 of chunk)
    let len = chunk data capacity
    std::thread::spawn(move || prefault(ptr, len));
  ```
  ```rust
  fn prefault(ptr: *mut u8, len: usize) {
      #[cfg(target_os = "linux")]
      {
          // MADV_POPULATE_WRITE = 23, kernel pre-faults all pages for write
          unsafe { libc::madvise(ptr as *mut _, len, 23 /* MADV_POPULATE_WRITE */); }
          return;
      }
      // Fallback: write one byte per page to trigger fault inline
      let mut i = 0usize;
      while i < len {
          unsafe { (ptr.add(i) as *mut u8).write_volatile(0) };
          i += 4096;
      }
  }
  ```
- **Safety:** The spawned thread holds no `Arc`/reference to `SharedBackend`. It only needs the raw pointer (which is valid for the lifetime of the mmap region — mmap lives until `munmap` on drop, which cannot happen while the chunk is active). Document the safety invariant with a `// SAFETY:` comment.
- **Files:** `src/backend/shared.rs`
- **Inputs:** Phase 3.0 complete (data region now starts at byte 128)
- **Done when:**
  - `cargo bench --bench latency_percentiles` shows `append_shared (65536B)` p99.9 < 50µs (down from 250µs)
  - max < 1ms (down from 16ms)
  - No regression in p50 for any payload size
- **Status:** [ ]

---

## Phase 5.0: CAS shard pool (concurrent write scaling)

- **What:** Replace the single `write_head: AtomicU32` in the control file with 8 independent shard heads. Writers pick `shard = thread_id_hash() % 8`. Each shard has its own active chunk. CAS contention on `used` within a chunk is reduced 8×.
- **Control file layout change** (within existing 128 bytes — no size increase):
  ```
  Current (version 2 after Phase 3):
    16: write_head   AtomicU32  (4B) — single active chunk
    20: chunk_count  AtomicU32  (4B)
    24: generation   AtomicU32  (4B)
    28: [reserved]   100B

  New (version 3):
    16: shard_heads[0]  AtomicU32  (4B) — was write_head, shard 0
    20: chunk_count     AtomicU32  (4B) — unchanged
    24: generation      AtomicU32  (4B) — unchanged
    28: shard_heads[1]  AtomicU32  (4B) — shards 1–7 in reserved area
    32: shard_heads[2]  AtomicU32  (4B)
    36: shard_heads[3]  AtomicU32  (4B)
    40: shard_heads[4]  AtomicU32  (4B)
    44: shard_heads[5]  AtomicU32  (4B)
    48: shard_heads[6]  AtomicU32  (4B)
    52: shard_heads[7]  AtomicU32  (4B)
    56: [reserved]      72B
  ```
- **Version bump:** `CTRL_VERSION` 2 → 3. `validate()` returns `Err` on mismatch.
- **Write path change in `append()`:**
  ```
  // Before:
  let page_id = self.ctrl.write_head().load(Acquire);

  // After:
  let shard = thread_shard();   // thread_id hash % 8, O(1), no alloc
  let page_id = self.ctrl.shard_head(shard).load(Acquire);
  ```
  When a shard's chunk is full, that shard advances its own head via CAS on `chunk_count` (existing allocation path — unchanged). Other shards continue writing to their own chunks unaffected.
- **`cleanup_chunks` change:** Must skip all 8 shard-active chunks, not just `write_head`. Replace `if id == write_head` guard with `if active_shards.contains(&id)`.
- **`thread_shard()` implementation:**
  ```rust
  fn thread_shard() -> usize {
      use std::collections::hash_map::DefaultHasher;
      use std::hash::{Hash, Hasher};
      let mut h = DefaultHasher::new();
      std::thread::current().id().hash(&mut h);
      (h.finish() as usize) % N_SHARDS
  }
  ```
- **`N_SHARDS` constant:** `const N_SHARDS: usize = 8;` in `shared.rs`. Change one constant to rescale.
- **Files:** `src/backend/shared.rs`, `CLAUDE.md`
- **Inputs:** Phase 4.0 complete (stable latency baseline to validate against)
- **Done when:**
  - `cargo bench --bench concurrent_append` shows:
    - 4T throughput ≥ 25 GiB/s (up from 9.66 GiB/s — 2.5× improvement)
    - 8T throughput ≥ 35 GiB/s (up from 4.48 GiB/s — 7× improvement)
    - 16T throughput ≥ 35 GiB/s (no further cliff)
  - `cargo test` passes all 33 tests
  - Attach + resolve still work across creator/attacher (version 3 on both sides)
- **Status:** [ ]

---

## Phase 5.1: Update `CLAUDE.md` architecture docs

- **Trigger:** Phase 5.0 changes control file layout, chunk header layout, and write path
- **What:** Update `CLAUDE.md` sections: "Shared Backend Memory Layout", "Concurrency Model", "Capacity Limits"
- **Done when:** All layout tables in `CLAUDE.md` match version-3 control file and version-2 chunk header
- **Status:** [ ]
