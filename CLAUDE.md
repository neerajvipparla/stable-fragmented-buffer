# CLAUDE.md

Guidance for Claude Code in this repository.

## Commands

```bash
cargo build
cargo test                        # unit, multi-process and doc tests
cargo test -- --test-threads=1    # if shared-memory tests interfere
cargo check --lib --target x86_64-unknown-linux-gnu   # type-check Linux from macOS
cargo bench --bench append_throughput
```

## Architecture

A blob store with **pointer stability**: written data never moves, because fixed-size
pages or chunks are chained. `README.md` describes the behaviour and limits;
`stable_fragmented_buffer_docs.md` lists the shared-mode calls.

DMXP-MPMC, a sibling repository, builds against this crate by path (as `sfb`). Check it after
changing the public API.

```
src/
├── page/store.rs           # PinnedBlobStore: public API (heap and shared mode)
├── backend/segmented.rs    # heap pages
├── backend/shared.rs       # SharedBackend: the cross-process store
├── backend/shared/layout.rs # control file and chunk header
├── backend/shared/shm.rs   # shm objects, mappings
├── backend/shared/lock.rs  # namespace lock: an flock that forked children don't keep
├── lifecycle/              # background cleanup thread
├── types/                  # handles, Config, SharedOptions, errors
└── profiling/              # heap-mode counters
tests/multi_process.rs      # SIGKILL and cross-process tests
```

## Shared layout, version 4

- **Control file** `/{ns}_ctrl`: magic, version, state (stored last), limits, store ID,
  random instance; chunk ID sequence; freed totals; 8 shard heads; a 16,384-slot
  directory and allocation timestamps.
- **Chunks** `/sfb{instance}-{id}`: a 384-byte header, then data. The `usage` word holds
  the used bytes, entry count and seal bit, so one CAS reserves space or fails.

## Invariants

- Any process may die at any instant. Every multi-step change must be finishable by
  another process (directory slot: `Free → Allocating → Ready → Freeing → Free`).
- `(id, generation)` is never reused within a store; transitions compare both.
- Objects are created and unlinked under the namespace lock. Its holder never waits for
  anything but the kernel, and nobody waits for it without a limit.
- A chunk accepts writes only once the directory shows it `Ready`.
- A sealed chunk never reopens. Only sealed chunks are freed.
- On Linux, memory is reserved before the object gets its size.
- Never read or write payload pages of a published chunk except through a reservation
  or a handle (prefaulting uses kernel hints only).
- Shared-memory contents and handles are untrusted: no panics, check bounds.
- Changing the layout means bumping `CTRL_VERSION`. `magic` stays at offset 0 and
  `version` at offset 8.
