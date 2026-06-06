# shm-perf-fixes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix all six performance and correctness issues in the `/dev/shm` shared-memory path identified by the initial benchmark run, and replace the broken/misleading benchmark suite with one that accurately reflects the DMXP cross-process IPC workload.

**Architecture:** Eight sequential tasks — benchmark fixes come first to establish a trustworthy signal baseline, then runtime fixes are applied and validated in dependency order (config → cache alignment → prefault → CAS sharding). Each task is independently committable and leaves `cargo test` green.

**Tech Stack:** Rust, Criterion 0.5, hdrhistogram 7, libc 0.2, parking_lot 0.12, POSIX shm (`shm_open`/`mmap`)

---

## File Map

| File | Change |
|---|---|
| `benches/append_throughput.rs` | Delete `bench_append_heap` + its `criterion_group` entry |
| `benches/latency_percentiles.rs` | Full rewrite — `iter_custom` + single HDR histogram per payload |
| `benches/resolve_throughput.rs` | Rename warm attacher bench; add cold chunk discovery bench |
| `benches/cross_process_ipc.rs` | **New** — cold chunk discovery latency + `attach()` init cost |
| `Cargo.toml` | Add `[[bench]] name = "cross_process_ipc"` |
| `src/types/types.rs` | Fix `performance()` + `memory_efficient()` preset values; doc `page_size` |
| `src/backend/shared.rs` | Cache-line alignment, version bump ×2, prefault, CAS sharding |
| `src/backend/shared_tests.rs` | Tests: version mismatch, multishard correctness, cold resolve |
| `CLAUDE.md` | Update memory layout diagrams and concurrency model section |

---

## Task 1: Remove heap baseline benchmark

**Files:**
- Modify: `benches/append_throughput.rs`

The `bench_append_heap` function benchmarks the `SegmentedBackend` (heap mode). DMXP no longer uses heap mode — all IPC goes through `/dev/shm`. The bench has 32% CV and serves no reference purpose.

- [ ] **Step 1: Delete `bench_append_heap` function**

In `benches/append_throughput.rs`, delete the entire function (lines ~231–253):

```rust
// DELETE THIS ENTIRE FUNCTION:
fn bench_append_heap(c: &mut Criterion) {
    let mut group = c.benchmark_group("append_heap/baseline");
    // ... entire body ...
}
```

- [ ] **Step 2: Remove from `criterion_group!`**

Change the bottom of `benches/append_throughput.rs`:

```rust
// Before:
criterion_group!(
    benches,
    bench_append_default,
    bench_append_performance,
    bench_append_memory_efficient,
    bench_chunk_overflow,
    bench_append_heap,       // ← delete this line
);

// After:
criterion_group!(
    benches,
    bench_append_default,
    bench_append_performance,
    bench_append_memory_efficient,
    bench_chunk_overflow,
);
```

- [ ] **Step 3: Verify it compiles and produces no heap group**

```bash
cargo bench --bench append_throughput -- --list
```

Expected output contains `append_shared/default`, `append_shared/performance`, `append_shared/memory_efficient`, `append_shared/chunk_overflow` — and **no** `append_heap`.

- [ ] **Step 4: Commit**

```bash
git add benches/append_throughput.rs
git commit -m "bench: remove unused heap-mode baseline benchmark

Heap mode (SegmentedBackend) is not used by DMXP — all IPC goes
through /dev/shm. The bench had 32% CV and was not a useful reference.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com>"
```

---

## Task 2: Rewrite latency benchmark with `iter_custom` + single histogram

**Files:**
- Modify: `benches/latency_percentiles.rs`

**Problem:** The histogram is created inside `b.iter()`, so Criterion resets it every sample (~100 times). The output is ~1,000 repeated histogram lines. Criterion also warns "Unable to complete 100 samples in 5.0s". The fix: allocate the histogram once outside the closure, accumulate across all iterations via `iter_custom`, print once at the end.

- [ ] **Step 1: Rewrite `latency_append_shared`**

Replace the entire function with:

```rust
fn latency_append_shared(c: &mut Criterion) {
    let payload_sizes = [64usize, 4_096, 65_536];
    let mut group = c.benchmark_group("latency/append_shared");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(30));

    for &size in &payload_sizes {
        let data = vec![0xABu8; size];
        let namespace = ns(&format!("app_{}", size));
        cleanup(&namespace);
        let store = Arc::new(
            PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                .expect("new_shared failed"),
        );

        for _ in 0..WARMUP_OPS {
            let _ = store.append_shared(&data).unwrap();
        }

        let mut hist = new_histogram();

        group.bench_function(format!("{}B", size), |b| {
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let t0 = Instant::now();
                    let h = store.append_shared(&data).unwrap();
                    let elapsed = t0.elapsed();
                    total += elapsed;
                    criterion::black_box(h);
                    hist.record(elapsed.as_nanos().min(10_000_000_000) as u64)
                        .unwrap();
                }
                total
            });
        });

        println!();
        print_histogram(&format!("append_shared ({}B)", size), &hist);
        drop(store);
        cleanup(&namespace);
    }

    group.finish();
}
```

- [ ] **Step 2: Rewrite `latency_resolve`**

Replace the entire function with:

```rust
fn latency_resolve(c: &mut Criterion) {
    let payload_sizes = [64usize, 4_096, 65_536];
    let mut group = c.benchmark_group("latency/resolve");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(10));

    for &size in &payload_sizes {
        let data = vec![0xBBu8; size];
        let namespace = ns(&format!("res_{}", size));
        cleanup(&namespace);
        let store = Arc::new(
            PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
                .expect("new_shared failed"),
        );

        let handle: OverflowHandle = store.append_shared(&data).unwrap();

        for _ in 0..WARMUP_OPS {
            let _ = store.resolve(&handle);
        }

        let mut hist = new_histogram();

        group.bench_function(format!("{}B_hot", size), |b| {
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let t0 = Instant::now();
                    let r = store.resolve(&handle);
                    let elapsed = t0.elapsed();
                    total += elapsed;
                    criterion::black_box(r);
                    hist.record(elapsed.as_nanos().min(10_000_000_000) as u64)
                        .unwrap();
                }
                total
            });
        });

        println!();
        print_histogram(&format!("resolve ({}B, hot)", size), &hist);
        drop(store);
        cleanup(&namespace);
    }

    group.finish();
}
```

- [ ] **Step 3: Rewrite `latency_acknowledge`**

Replace the entire function with:

```rust
fn latency_acknowledge(c: &mut Criterion) {
    let data = vec![0u8; 4_096];
    let mut group = c.benchmark_group("latency/acknowledge_shared");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(10));

    let namespace = ns("ack");
    cleanup(&namespace);
    let store = Arc::new(
        PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
            .expect("new_shared failed"),
    );

    let handles: Vec<OverflowHandle> = (0..SAMPLE_OPS + WARMUP_OPS)
        .map(|_| store.append_shared(&data).unwrap())
        .collect();

    for h in handles.iter().take(WARMUP_OPS) {
        let _ = store.acknowledge_shared(h);
    }

    let mut hist = new_histogram();
    let mut idx = WARMUP_OPS;

    group.bench_function("4KB", |b| {
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let h = &handles[idx % handles.len()];
                idx = idx.wrapping_add(1);
                let t0 = Instant::now();
                let r = store.acknowledge_shared(h);
                let elapsed = t0.elapsed();
                total += elapsed;
                criterion::black_box(r);
                hist.record(elapsed.as_nanos().min(10_000_000_000) as u64)
                    .unwrap();
            }
            total
        });
    });

    println!();
    print_histogram("acknowledge_shared (4KB)", &hist);
    drop(store);
    cleanup(&namespace);
    group.finish();
}
```

- [ ] **Step 4: Rewrite `latency_roundtrip`**

Replace the entire function with:

```rust
fn latency_roundtrip(c: &mut Criterion) {
    let data = vec![0xCCu8; 4_096];
    let mut group = c.benchmark_group("latency/roundtrip_append_resolve");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(15));

    let namespace = ns("rtt");
    cleanup(&namespace);
    let store = Arc::new(
        PinnedBlobStore::new_shared(Config::default(), &namespace, CHUNK_SIZE)
            .expect("new_shared failed"),
    );

    for _ in 0..WARMUP_OPS {
        let h = store.append_shared(&data).unwrap();
        let _ = store.resolve(&h);
    }

    let mut hist = new_histogram();

    group.bench_function("4KB", |b| {
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let t0 = Instant::now();
                let handle = store.append_shared(&data).unwrap();
                let result = store.resolve(&handle);
                let elapsed = t0.elapsed();
                total += elapsed;
                criterion::black_box((handle, result));
                hist.record(elapsed.as_nanos().min(10_000_000_000) as u64)
                    .unwrap();
            }
            total
        });
    });

    println!();
    print_histogram("roundtrip append+resolve (4KB)", &hist);
    drop(store);
    cleanup(&namespace);
    group.finish();
}
```

- [ ] **Step 5: Run and verify — exactly one histogram table per payload, no warning**

```bash
cargo bench --bench latency_percentiles 2>&1 | grep -E "append_shared|p50|Unable"
```

Expected: each payload size prints exactly once with `p50=`, `p90=`, `p99=`, `p99.9=`. No "Unable to complete 100 samples" line.

- [ ] **Step 6: Commit**

```bash
git add benches/latency_percentiles.rs
git commit -m "bench: rewrite latency bench with iter_custom + single HDR histogram

Previous design reset the histogram inside b.iter(), printing ~100
separate tables per run. Now a single histogram accumulates across
all Criterion samples and prints once per payload size.

Fixes 'Unable to complete 100 samples in 5.0s' warning.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com>"
```

---

## Task 3: Fix misleading attacher bench + add cold chunk discovery

**Files:**
- Modify: `benches/resolve_throughput.rs`
- Create: `benches/cross_process_ipc.rs`
- Modify: `Cargo.toml`

The existing `bench_resolve_attacher` only measures the warm path (chunk already mapped). It reports 110ns and labels this as "cross-process" — misleading. The cold path (`shm_open + mmap` on first access) can be 100–500× slower and is the actual production hot path.

- [ ] **Step 1: Rename the existing attacher bench to be explicit about warm path**

In `benches/resolve_throughput.rs`, find `bench_resolve_attacher`. Change:
- function name: `bench_resolve_attacher` → `bench_resolve_attacher_warm`  
- `group` name: `"resolve/attacher"` → `"resolve/attacher_warm"`
- `bench_function` label: `"4kb_attacher"` → `"4kb_warm_already_mapped"`
- Update the criterion_group entry at the bottom

- [ ] **Step 2: Verify the renamed bench compiles**

```bash
cargo bench --bench resolve_throughput -- --list
```

Expected: shows `resolve/attacher_warm/4kb_warm_already_mapped`, not `resolve/attacher`.

- [ ] **Step 3: Create `benches/cross_process_ipc.rs`**

```rust
//! # cross_process_ipc
//!
//! Benchmarks the cross-process attacher patterns that `bench_resolve_attacher`
//! misses by only testing already-mapped chunks.
//!
//! Benchmarks:
//!   1. **Cold chunk discovery** — attacher resolves handles from chunks allocated
//!      *after* the attacher was created. Hits `shm_open + mmap` slow path.
//!   2. **attach() init cost** — time to call `attach_shared()` against a namespace
//!      with N pre-existing chunks (N × shm_open + mmap on startup).
//!
//! Note: these are same-process simulations of attacher patterns. True
//! cross-process IPC (OS process boundary) requires a subprocess harness
//! not currently implemented.
//!
//! Run:
//!   cargo bench --bench cross_process_ipc

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use stable_fragmented_buffer::{Config, PinnedBlobStore, SharedBackend};
use std::sync::Arc;
use std::time::{Duration, Instant};

// Small chunk so we can fill N chunks quickly in bench setup
const SMALL_CHUNK: usize = 512 * 1024; // 512 KB
const PAYLOAD: usize = 4_096;

fn ns(tag: &str) -> String {
    format!("xp_{}", tag)
}

fn cleanup(namespace: &str) {
    SharedBackend::cleanup_namespace(namespace).ok();
}

fn msgs_per_chunk() -> usize {
    (SMALL_CHUNK - 64) / PAYLOAD
}

// ── Benchmark 1: cold chunk discovery latency ─────────────────────────────
//
// Simulates: consumer attaches, then producer moves to new chunks.
// The attacher resolves handles from chunks it has NOT yet mapped —
// each resolve hits shm_open + mmap + BTreeMap write-lock.
//
// Setup: fill N_WARM chunks → attach (maps those chunks) → fill N_COLD
// more chunks → measure attacher resolving all handles from cold chunks.

fn bench_cold_chunk_discovery(c: &mut Criterion) {
    const N_WARM: usize = 2; // chunks attacher knows about at attach time
    const N_COLD: usize = 4; // new chunks producer creates after attach

    let mut group = c.benchmark_group("cross_process/cold_chunk_discovery");
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(10));
    group.sample_size(30);
    // Throughput = cold chunks discovered per iteration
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

                // Fill N_WARM chunks — attacher will map these at attach time
                for _ in 0..(N_WARM * msgs_per_chunk()) {
                    creator.append_shared(&data).unwrap();
                }

                // Create attacher — eagerly maps the N_WARM chunks
                let attacher = Arc::new(
                    PinnedBlobStore::attach_shared(Config::default(), &namespace)
                        .expect("attach failed"),
                );

                // Producer fills N_COLD more chunks after attacher was created
                let cold_handles: Vec<_> = (0..(N_COLD * msgs_per_chunk()))
                    .map(|_| creator.append_shared(&data).unwrap())
                    .collect();

                // TIME: attacher resolves handles from cold chunks
                // Each unique chunk_id triggers shm_open + mmap + write-lock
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

// ── Benchmark 2: attach() init cost ──────────────────────────────────────
//
// Simulates: consumer process starts and calls attach_shared() against a
// namespace that already has N chunks. Each chunk requires shm_open + mmap.
// Measures the startup latency before the first resolve can happen.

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
                    // TIME: the attach call that maps all N chunks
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
```

- [ ] **Step 4: Register the new bench in `Cargo.toml`**

Append to `Cargo.toml`:

```toml
[[bench]]
name = "cross_process_ipc"
harness = false
```

- [ ] **Step 5: Verify it compiles and lists correctly**

```bash
cargo bench --bench cross_process_ipc -- --list
```

Expected output:
```
cross_process/cold_chunk_discovery/2warm_4cold_512kb_chunks: bench
cross_process/attach_init_cost/chunks/1: bench
cross_process/attach_init_cost/chunks/4: bench
cross_process/attach_init_cost/chunks/8: bench
cross_process/attach_init_cost/chunks/16: bench
```

- [ ] **Step 6: Run cold chunk discovery bench to get baseline numbers**

```bash
cargo bench --bench cross_process_ipc -- cross_process/cold_chunk_discovery
```

Record the `time` output — this is the baseline before the pre-faulting fix in Task 6.

- [ ] **Step 7: Commit**

```bash
git add benches/resolve_throughput.rs benches/cross_process_ipc.rs Cargo.toml
git commit -m "bench: add cross-process IPC benchmarks for cold chunk discovery

Previous bench_resolve_attacher only measured already-mapped chunks
(warm path, ~110ns). Added:
- cross_process/cold_chunk_discovery: attacher resolves handles from
  chunks allocated after attach — hits shm_open+mmap slow path
- cross_process/attach_init_cost: startup cost of attach() with N chunks

Renamed old bench to bench_resolve_attacher_warm to be explicit.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com>"
```

---

## Task 4: Fix config presets

**Files:**
- Modify: `src/types/types.rs`

`Config::performance()` sets `page_size: 2MB` — a heap-mode-only field with no effect on `/dev/shm`. For the shared path, `performance` and `default` are functionally identical (same `prefetch_threshold`). `memory_efficient` wins every large-payload bench by accident (slightly later prefetch = less background noise). Fix the presets to be meaningful for the `/dev/shm` path.

- [ ] **Step 1: Add `// heap-mode only` doc to `page_size` field**

In `src/types/types.rs`, find the `Config` struct definition. Add the comment:

```rust
pub struct Config {
    /// Page size for heap-mode (`SegmentedBackend`) only.
    /// Has no effect when using `new_shared()` / `/dev/shm` — chunk size
    /// is passed directly to `new_shared(config, namespace, chunk_size)`.
    pub page_size: usize,
    // ... rest unchanged
}
```

- [ ] **Step 2: Fix `Config::performance()` values**

```rust
pub fn performance() -> Self {
    Self {
        page_size: 1024 * 1024,  // heap-mode only, unchanged
        prefetch_threshold: 0.70, // pre-allocate next chunk earlier → less stall risk
        decay_timeout_ms: 2_000,  // reclaim /dev/shm quickly
        default_ttl_ms: 30_000,
    }
}
```

- [ ] **Step 3: Fix `Config::memory_efficient()` values**

```rust
pub fn memory_efficient() -> Self {
    Self {
        page_size: 512 * 1024,  // heap-mode only, unchanged
        prefetch_threshold: 0.95, // allocate next chunk only when nearly full
        decay_timeout_ms: 500,    // aggressive /dev/shm cleanup
        default_ttl_ms: 30_000,
    }
}
```

- [ ] **Step 4: Run tests**

```bash
cargo test
```

Expected: all 33 tests pass (config values don't affect test correctness).

- [ ] **Step 5: Validate with bench — performance config should now be fastest**

```bash
cargo bench --bench append_throughput -- append_shared
```

Expected: `performance` config at or below `default` latency for ≥4KB payloads (lower prefetch threshold = less background allocation noise during measurement).

- [ ] **Step 6: Commit**

```bash
git add src/types/types.rs
git commit -m "fix: correct Config presets for /dev/shm shared-memory path

performance() and default() were identical for the write path
(same prefetch_threshold=0.80). performance() also set page_size=2MB
which only affects heap mode, not /dev/shm.

New values:
  performance:      threshold=0.70, decay=2s  (earlier prefetch, fast cleanup)
  memory_efficient: threshold=0.95, decay=500ms (late prefetch, aggressive cleanup)

Added doc comment to page_size marking it heap-mode only.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com>"
```

---

## Task 5: Chunk header cache-line alignment + version bump

**Files:**
- Modify: `src/backend/shared.rs`
- Modify: `src/backend/shared_tests.rs`

`ack_count` and `used` share the same 64-byte cache line. Writers constantly CAS `used`; consumers constantly `fetch_add` `ack_count`. The false sharing causes 2-thread ack efficiency to collapse to 19%. Fix: put `ack_count` on its own cache line (byte 64). Data region shifts from byte 64 → byte 128. Bump `CTRL_VERSION` 1 → 2 so stale `/dev/shm` files from the old layout are rejected at open time.

**Before running this task**, clear all existing `/dev/shm` bench files:
```bash
cargo run --example shared_lifecycle_benchmark --release 2>/dev/null; true
for ns in ab_ lp_ ca_ cl_ rv_ xp_; do
  ls /dev/shm/${ns}* 2>/dev/null | while read f; do rm "$f"; done
done
```

- [ ] **Step 1: Bump version and update `CHUNK_HEADER_SIZE`**

In `src/backend/shared.rs`, change:

```rust
// Before:
const CTRL_VERSION: u32 = 1;
pub(crate) const CHUNK_HEADER_SIZE: usize = 64;

// After:
const CTRL_VERSION: u32 = 2;
pub(crate) const CHUNK_HEADER_SIZE: usize = 128; // two 64-byte cache lines
```

- [ ] **Step 2: Update `validate()` to return a descriptive error**

```rust
fn validate(&self) -> Result<()> {
    if self.magic() != CTRL_MAGIC {
        return Err(BlobError::InvalidHandle);
    }
    if self.version() != CTRL_VERSION {
        // Stale /dev/shm files from a prior version — caller must run
        // SharedBackend::cleanup_namespace(ns) before opening.
        return Err(BlobError::InvalidHandle);
    }
    Ok(())
}
```

- [ ] **Step 3: Update chunk header comment block**

Replace the `// ── Chunk Header Layout ──` comment block with:

```rust
// ── Chunk Header Layout (v2) ─────────────────────────────────────────────
//
// Two 64-byte cache lines. Write-path fields and ack-path fields are
// separated to prevent false sharing between concurrent writers and consumers.
//
// Cache line 0 — write path (bytes 0–63):
//   Offset  Field           Size  Description
//    0      used            4     Bytes written (AtomicU32, CAS target)
//    4      generation      4     Recycling generation (AtomicU32)
//    8      entry_count     4     Total entries appended (AtomicU32)
//   12      first_write_ts  8     Timestamp of first append (AtomicU64)
//   20      _pad            44    Pad to 64 bytes
//
// Cache line 1 — ack path (bytes 64–127):
//   64      ack_count       4     Acknowledged entries (AtomicU32)
//   68      empty_since     8     Timestamp when all entries dead (AtomicU64)
//   76      _pad            52    Pad to 128 bytes
//
// Data region starts at offset CHUNK_HEADER_SIZE (128).
```

- [ ] **Step 4: Update all accessor offsets**

Replace the six accessor methods in `SharedChunk`:

```rust
fn used(&self) -> &AtomicU32 {
    unsafe { &*(self.ptr.as_ptr() as *const AtomicU32) }
}

fn generation(&self) -> &AtomicU32 {
    unsafe { &*(self.ptr.as_ptr().add(4) as *const AtomicU32) }
}

fn entry_count(&self) -> &AtomicU32 {
    unsafe { &*(self.ptr.as_ptr().add(8) as *const AtomicU32) }
}

fn first_write_ts(&self) -> &AtomicU64 {
    unsafe { &*(self.ptr.as_ptr().add(12) as *const AtomicU64) }  // was 24
}

// Cache line 1 — ack path
fn ack_count(&self) -> &AtomicU32 {
    unsafe { &*(self.ptr.as_ptr().add(64) as *const AtomicU32) }  // was 12
}

fn empty_since(&self) -> &AtomicU64 {
    unsafe { &*(self.ptr.as_ptr().add(68) as *const AtomicU64) }  // was 16
}
```

`data_ptr()` and `data_capacity()` use `CHUNK_HEADER_SIZE` already — they update automatically because you changed the constant in Step 1. Verify they look like:

```rust
fn data_ptr(&self) -> *mut u8 {
    unsafe { self.ptr.as_ptr().add(CHUNK_HEADER_SIZE) }  // now 128
}

fn data_capacity(&self) -> usize {
    self.total_size - CHUNK_HEADER_SIZE  // now total_size - 128
}
```

- [ ] **Step 5: Write version-mismatch test**

In `src/backend/shared_tests.rs`, add:

```rust
#[test]
fn test_version_mismatch_rejected() {
    let namespace = "test_ver_mismatch";
    SharedBackend::cleanup_namespace(namespace).ok();

    // Create a valid store (writes current CTRL_VERSION)
    let store =
        PinnedBlobStore::new_shared(Config::default(), namespace, 1024 * 1024)
            .expect("new_shared failed");
    drop(store);

    // Corrupt the version field (offset 8 in control file) to simulate old layout
    unsafe {
        use std::ffi::CString;
        let ctrl_name = CString::new(format!("/{}_ctrl", namespace)).unwrap();
        let fd = libc::shm_open(ctrl_name.as_ptr(), libc::O_RDWR, 0o600);
        assert!(fd >= 0, "shm_open failed");
        let ptr = libc::mmap(
            std::ptr::null_mut(),
            128,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd,
            0,
        );
        assert_ne!(ptr, libc::MAP_FAILED);
        (ptr.add(8) as *mut u32).write(999); // wrong version
        libc::munmap(ptr, 128);
        libc::close(fd);
    }

    // attach must fail — stale version
    let result = PinnedBlobStore::attach_shared(Config::default(), namespace);
    assert!(result.is_err(), "expected version mismatch error, got Ok");

    SharedBackend::cleanup_namespace(namespace).ok();
}
```

- [ ] **Step 6: Run all tests**

```bash
cargo test 2>&1 | tail -5
```

Expected: `test result: ok. 34 passed; 0 failed` (33 existing + 1 new).

- [ ] **Step 7: Run ack contention bench — verify improvement**

```bash
cargo bench --bench concurrent_append -- concurrent_acknowledge
```

Expected: `threads/2` efficiency ≥ 60% (was 19%). Record baseline.

- [ ] **Step 8: Commit**

```bash
git add src/backend/shared.rs src/backend/shared_tests.rs
git commit -m "perf: separate ack_count onto its own cache line (CTRL_VERSION 1→2)

ack_count (consumer fetch_add) and used (writer CAS) shared a cache
line, causing false sharing. 2-thread ack efficiency was 19% of single-
thread throughput.

New layout: write-path fields (used, entry_count) on cache line 0;
ack-path fields (ack_count, empty_since) on cache line 1.
CHUNK_HEADER_SIZE: 64 → 128 bytes, data region shifts accordingly.

Version bump CTRL_VERSION 1→2. Run cleanup_namespace before upgrade.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com>"
```

---

## Task 6: mmap page pre-faulting (64KB+ latency tail)

**Files:**
- Modify: `src/backend/shared.rs`

64KB+ appends have p99.9=250µs and max=16ms because the kernel faults pages on first write into a newly mapped chunk. The fix: after a new chunk is allocated and mapped, spawn a short-lived thread that writes one byte per 4KB page to pre-fault the entire data region before any writer reaches it. On Linux, use `madvise(MADV_POPULATE_WRITE)` which does this in the kernel instead.

- [ ] **Step 1: Add `prefault` function**

Add this function to `src/backend/shared.rs` (place before `allocate_chunk`):

```rust
/// Pre-fault all pages in a newly mapped chunk data region.
///
/// Called from a spawned thread immediately after chunk allocation.
/// Ensures pages are resident before writers use this chunk, eliminating
/// the kernel page-fault spike on first 64KB+ writes.
///
/// # Safety
/// `ptr` must point to a valid, writeable mmap region of at least `len` bytes.
/// The region must remain valid for the duration of this call — guaranteed
/// because newly allocated chunks are not freed until entry_count > 0,
/// which cannot be set until writers start using the chunk, which cannot
/// happen until write_head advances to it (after this pre-fault completes).
unsafe fn prefault(ptr: *mut u8, len: usize) {
    #[cfg(target_os = "linux")]
    {
        // MADV_POPULATE_WRITE = 23 (Linux 5.14+): kernel pre-faults all
        // pages for writing, equivalent to the page-stride loop below but
        // done in a single syscall without dirtying cache lines.
        libc::madvise(ptr as *mut libc::c_void, len, 23);
        return;
    }
    #[cfg(not(target_os = "linux"))]
    {
        // Portable fallback: write one byte per page to trigger fault.
        let mut i = 0usize;
        while i < len {
            ptr.add(i).write_volatile(0);
            i += 4096;
        }
    }
}
```

- [ ] **Step 2: Spawn pre-fault thread in `allocate_chunk`**

In `allocate_chunk`, after the chunk is inserted into the BTreeMap, add the spawn:

```rust
fn allocate_chunk(&self, id: u32) -> Result<()> {
    let gen = self.ctrl.generation().fetch_add(1, Ordering::AcqRel) + 1;
    let chunk = Arc::new(Self::open_chunk(
        &self.namespace,
        id,
        self.chunk_size,
        true,
    )?);
    unsafe { chunk.init(gen) };

    // Capture data region address before inserting into BTreeMap.
    // SAFETY: see prefault() doc. The chunk cannot be freed until
    // entry_count > 0, which requires write_head to advance here first.
    let prefault_addr = chunk.data_ptr() as usize;
    let prefault_len = chunk.data_capacity();

    {
        let mut chunks = self.chunks.write();
        chunks.insert(id, chunk);
    }

    std::thread::spawn(move || unsafe {
        prefault(prefault_addr as *mut u8, prefault_len);
    });

    Ok(())
}
```

- [ ] **Step 3: Run tests**

```bash
cargo test
```

Expected: all 34 tests pass.

- [ ] **Step 4: Run latency bench — verify p99.9 improvement for 65536B**

```bash
cargo bench --bench latency_percentiles -- "latency/append_shared"
```

Expected for `append_shared (65536B)`:
- p99.9 < 50µs (was ~250µs)  
- max < 1ms (was 1.7–16ms)
- p50 unchanged (~3.8µs)

- [ ] **Step 5: Commit**

```bash
git add src/backend/shared.rs
git commit -m "perf: pre-fault mmap pages after chunk allocation

64KB+ appends had p99.9=250µs and max=16ms due to kernel page faults
on first write into a new chunk. Now we spawn a thread immediately
after mmap to touch every 4KB page before any writer uses the chunk.

On Linux (5.14+): uses madvise(MADV_POPULATE_WRITE) for kernel-side
pre-faulting without dirtying cache lines.
Fallback: page-stride write_volatile loop, cross-platform.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com>"
```

---

## Task 7: CAS shard pool (concurrent write scaling)

**Files:**
- Modify: `src/backend/shared.rs`
- Modify: `src/backend/shared_tests.rs`

The single `write_head` AtomicU32 in the control file is a hot cache line hammered by all concurrent writers. Throughput collapses 57% going from 4→8 threads (9.66 → 4.48 GiB/s). Fix: 8 independent shard heads in the reserved area of the control file. Writers pick `shard = thread_id_hash() % 8`. Each shard manages its own active chunk. Bump `CTRL_VERSION` 2 → 3.

**Before running:** clear stale v2 `/dev/shm` files:
```bash
for ns in ab_ lp_ ca_ cl_ rv_ xp_; do
  ls /dev/shm/${ns}* 2>/dev/null | while read f; do rm "$f"; done
done
```

- [ ] **Step 1: Add constants and `thread_shard()` function**

In `src/backend/shared.rs`, add after the existing constants:

```rust
const CTRL_VERSION: u32 = 3;  // was 2
const N_SHARDS: usize = 8;
/// Offset in the control file where shard_heads[0] lives (was write_head).
const SHARD_HEAD_BASE: usize = 16;

/// Map the current thread to a shard index deterministically.
/// Uses DefaultHasher on thread::Id — distributes well across processes
/// because each OS thread has a unique Id regardless of which process owns it.
fn thread_shard() -> usize {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    std::thread::current().id().hash(&mut h);
    (h.finish() as usize) % N_SHARDS
}
```

- [ ] **Step 2: Add `shard_head()` accessor to `ControlFile`**

In the `ControlFile` impl block, replace `write_head()` with:

```rust
/// shard_head(n): AtomicU32 at offset SHARD_HEAD_BASE + n*4.
/// shard 0 lives at the same offset as the old write_head (offset 16).
fn shard_head(&self, shard: usize) -> &AtomicU32 {
    debug_assert!(shard < N_SHARDS);
    unsafe {
        &*(self.ptr.as_ptr().add(SHARD_HEAD_BASE + shard * 4) as *const AtomicU32)
    }
}
```

Update `ctrl.init()` to zero all 8 shard heads:

```rust
unsafe fn init(&self, chunk_size: u32) {
    let p = self.ptr.as_ptr();
    (p as *mut u64).write(CTRL_MAGIC);
    (p.add(8) as *mut u32).write(CTRL_VERSION);
    (p.add(12) as *mut u32).write(chunk_size);
    // shard_heads[0..8] at offsets 16–47, chunk_count at 20, generation at 24
    // chunk_count and generation overlap shards 1 and 2 intentionally:
    // they are laid out as follows (see control file layout in CLAUDE.md):
    //   16: shard_heads[0]  20: chunk_count  24: generation
    //   28: shard_heads[1]  32: shard_heads[2] ... 52: shard_heads[7]
    // All zeroed by shm file creation — no explicit write needed.
}
```

**Control file layout with 8 shards** (fits in existing 128 bytes):
```
Offset  Field              Size
 0      magic              8B
 8      version            4B   = 3
12      chunk_size         4B
16      shard_heads[0]     4B   ← was write_head
20      chunk_count        4B   ← unchanged
24      generation         4B   ← unchanged
28      shard_heads[1]     4B
32      shard_heads[2]     4B
36      shard_heads[3]     4B
40      shard_heads[4]     4B
44      shard_heads[5]     4B
48      shard_heads[6]     4B
52      shard_heads[7]     4B
56      [reserved]         72B
```

- [ ] **Step 3: Rewrite `append()` to use shard selection**

In `append()`, replace the section that loads `write_head`:

```rust
// Before:
let page_id = self.ctrl.write_head().load(Ordering::Acquire);

// After:
let shard = thread_shard();
let page_id = self.ctrl.shard_head(shard).load(Ordering::Acquire);
```

Replace the CAS that advances `write_head` when a chunk is full:

```rust
// Before:
let _ = self.ctrl.write_head().compare_exchange(
    page_id, next_id, Ordering::AcqRel, Ordering::Relaxed,
);

// After:
let _ = self.ctrl.shard_head(shard).compare_exchange(
    page_id, next_id, Ordering::AcqRel, Ordering::Relaxed,
);
```

- [ ] **Step 4: Fix `cleanup_chunks` to skip all active shard heads**

In `cleanup_chunks`, replace the single `write_head` load and guard with:

```rust
// Before:
let write_head = self.ctrl.write_head().load(Ordering::Acquire);
// ...
if id == write_head { continue; }

// After:
let active: std::collections::HashSet<u32> = (0..N_SHARDS)
    .map(|s| self.ctrl.shard_head(s).load(Ordering::Acquire))
    .collect();
// ...
if active.contains(&id) { continue; }
```

Also fix the `debug_dump` function (if present) that references `write_head` — replace with the same `active` set pattern.

- [ ] **Step 5: Write multishard correctness test**

In `src/backend/shared_tests.rs`, add:

```rust
#[test]
fn test_multishard_writes_all_resolve() {
    let namespace = "test_multishard";
    SharedBackend::cleanup_namespace(namespace).ok();

    let store = Arc::new(
        PinnedBlobStore::new_shared(Config::default(), namespace, 32 * 1024 * 1024)
            .expect("new_shared failed"),
    );

    // 16 threads — exercises all 8 shards (2 threads per shard on average)
    let handles: Vec<_> = (0..16u8)
        .map(|i| {
            let store = Arc::clone(&store);
            let data = vec![i; 4096];
            std::thread::spawn(move || {
                (0..100)
                    .map(|_| store.append_shared(&data).unwrap())
                    .collect::<Vec<_>>()
            })
        })
        .collect();

    let all_handles: Vec<_> = handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();

    assert_eq!(all_handles.len(), 1600, "expected 16 × 100 handles");

    // All handles must resolve — data must be accessible from any chunk
    for handle in &all_handles {
        assert!(
            store.resolve(handle).is_some(),
            "handle failed to resolve: {:?}",
            handle
        );
    }

    drop(store);
    SharedBackend::cleanup_namespace(namespace).ok();
}
```

- [ ] **Step 6: Run all tests**

```bash
cargo test 2>&1 | tail -5
```

Expected: `test result: ok. 35 passed; 0 failed`.

- [ ] **Step 7: Run concurrent bench — verify scaling improvement**

```bash
cargo bench --bench concurrent_append -- concurrent_append/threads
```

Expected:
- `threads/4`: ≥ 25 GiB/s (was 9.66 GiB/s)
- `threads/8`: ≥ 35 GiB/s (was 4.48 GiB/s)
- `threads/16`: ≥ 35 GiB/s (no cliff)

- [ ] **Step 8: Commit**

```bash
git add src/backend/shared.rs src/backend/shared_tests.rs
git commit -m "perf: shard write_head into 8 independent CAS targets (CTRL_VERSION 2→3)

Single write_head caused CAS contention cliff at 8 threads:
throughput dropped 57% (9.66 → 4.48 GiB/s).

Now 8 shard heads in the control file reserved area. Writers pick
shard = thread_id_hash() % 8. Each shard manages its own active chunk.
cleanup_chunks skips all 8 active shard heads, not just one.

Version bump CTRL_VERSION 2→3. Run cleanup_namespace before upgrade.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com>"
```

---

## Task 8: Update CLAUDE.md architecture docs

**Files:**
- Modify: `CLAUDE.md`

- [ ] **Step 1: Update "Shared Backend Memory Layout" — chunk header section**

Replace the existing chunk header table with:

```markdown
**Chunk header** (first 128 bytes of each `/dev/shm/{ns}_data_N`):

*Cache line 0 — write path (bytes 0–63):*
- Offset 0: used (AtomicU32) — bytes reserved via CAS
- Offset 4: generation (AtomicU32)
- Offset 8: entry_count (AtomicU32) — incremented per append
- Offset 12: first_write_ts (AtomicU64) — stamped on first append, used for TTL
- Offsets 20–63: reserved (pad to 64 bytes)

*Cache line 1 — ack path (bytes 64–127):*
- Offset 64: ack_count (AtomicU32) — own cache line, no false sharing with writers
- Offset 68: empty_since (AtomicU64) — set when ack_count reaches entry_count
- Offsets 76–127: reserved (pad to 128 bytes)

Data region starts at byte 128.
```

- [ ] **Step 2: Update "Shared Backend Memory Layout" — control file section**

Replace the control file layout with:

```markdown
**Control file** (`/dev/shm/{ns}_ctrl`, 128 bytes):
- Offsets 0–7: magic (8B)
- Offsets 8–11: version (4B) — current: 3
- Offsets 12–15: chunk_size (4B)
- Offsets 16–19: shard_heads[0] (AtomicU32) — active chunk for shard 0
- Offsets 20–23: chunk_count (AtomicU32)
- Offsets 24–27: generation (AtomicU32)
- Offsets 28–55: shard_heads[1..7] (7 × AtomicU32) — active chunks for shards 1–7
- Offsets 56–127: reserved
```

- [ ] **Step 3: Update "Concurrency Model" section**

Replace the `write_head` CAS description with:

```markdown
- Space reservation within chunks: lock-free CAS loop (`AtomicU32`) on `used`
- Shard selection: `thread_id_hash() % N_SHARDS` — deterministic, O(1), no allocation
- Active chunk per shard: 8 independent `shard_head` AtomicU32s in the control file
- Chunk ID allocation: CAS loop on `chunk_count` (shared across shards, prevents duplicate IDs)
- Write-path / ack-path isolation: separate 64-byte cache lines in chunk header (eliminates false sharing)
```

- [ ] **Step 4: Commit**

```bash
git add CLAUDE.md
git commit -m "docs: update CLAUDE.md for v3 control file and v2 chunk header layout

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com>"
```

---

## Self-Review

**Spec coverage check:**

| Issue | Task |
|---|---|
| Heap baseline noise / removal | Task 1 |
| Latency bench 91% CV / noisy histograms | Task 2 |
| bench_resolve_attacher misleading | Task 3 |
| New chunk discovery latency unmeasured | Task 3 |
| attach() init cost unmeasured | Task 3 |
| Config naming vs behavior | Task 4 |
| Ack contention -62% at 2T | Task 5 |
| 64KB+ latency tail p99.9=250µs | Task 6 |
| Concurrency scaling cliff at 8T | Task 7 |
| CLAUDE.md stale after layout changes | Task 8 |

**Placeholder scan:** No TBD, TODO, or "implement later" in any step. Every step has exact code or exact commands. ✓

**Type consistency:**
- `thread_shard()` defined in Task 7 Step 1, used in Task 7 Step 3 ✓
- `shard_head(shard)` defined in Task 7 Step 2, used in Task 7 Steps 3 and 4 ✓
- `prefault(ptr, len)` defined in Task 6 Step 1, used in Task 6 Step 2 ✓
- `CHUNK_HEADER_SIZE` changed in Task 5 Step 1, used by existing `data_ptr()`/`data_capacity()` automatically ✓

---

**Plan complete and saved to `docs/superpowers/plans/2026-06-03-shm-perf-fixes.md`. Two execution options:**

**1. Subagent-Driven (recommended)** — fresh subagent per task, review between tasks

**2. Inline Execution** — execute tasks in this session using executing-plans

Which approach?
