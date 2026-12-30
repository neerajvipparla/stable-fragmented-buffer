# stable-fragmented-buffer

A high-performance, in-memory blob storage system for Rust with **pointer stability** and **cross-process shared memory** support.

Unlike `Vec`, which reallocates and moves data on growth, this library chains fixed-size memory chunks — once data is written, its address never changes.

## Features

- **Pointer stability**: data never moves after it is written
- **Cross-process**: POSIX shared memory (`shm_open` + `mmap`), Linux and macOS
- **Fast appends**: normally one CAS and a copy
- **Crash safe**: any process can be killed at any instant without harming the others
- **Cleanup**: acknowledged chunks are freed after a grace period; an optional TTL covers lost consumers
- **Backpressure**: a chunk limit shared by all processes

## Quick start (shared mode)

```rust
use stable_fragmented_buffer::{BlobStoreLifecycleExt, Config, PinnedBlobStore};
use std::{sync::Arc, time::Duration};

// Creator: deletes the store on drop.
let store = Arc::new(PinnedBlobStore::new_shared(Config::default(), "myapp", 32 << 20)?);
store.start_cleanup(Duration::from_millis(100));

let handle = store.append_shared(b"hello world")?; // 24-byte handle, not a pointer

// Any process: receive the handle (ring buffer, pipe, ...), then
let reader = PinnedBlobStore::attach_shared(Config::default(), "myapp")?;
if let Some(data) = reader.resolve(&handle) {
    assert_eq!(data, b"hello world");
    reader.acknowledge_shared(&handle); // exactly once per entry
}
```

`create_shared` and `open_shared` take `SharedOptions`:

- `max_chunks`: limit on chunks that exist at once. Stored in the store at creation
  (`None` = 16,384); on open it can only be stricter for that process.
- `store_id`: your own ID, checked on open unless 0.
- `unlink_on_drop`: delete the store when this handle is dropped.

Creating never modifies an existing store: it returns `AlreadyExists`.

## Chunks

A chunk is **open** (accepting appends), then **sealed** (never written again), then
**freed** (its name is unlinked; processes that still map it can finish reading).
A sealed chunk is freed when one of these happens:

1. every entry was acknowledged, `decay_timeout_ms` ago;
2. it was sealed more than `default_ttl_ms` ago (`None` = never);
3. you call `free_chunk`, for example on one returned by `stale_chunks`.

At the limit, `append_shared` first reclaims fully read chunks, then returns
`OutOfMemory`; retry once consumers have acknowledged more. `shared_stats()` covers
all processes, and `max_payload()` is the largest single append.

## Recovery and upgrading

Processes that are killed leave nothing that others can't finish or reclaim. The store
itself outlives its processes until deleted:

- `open_shared` returns `NotReady` while the creator is running, or if it died. Make
  sure no creator is running (use your own lock), then clean up and create again.
- `IncompatibleVersion`: another layout version. It is left untouched.
- `SharedBackend::cleanup_namespace(ns)` deletes a store of this or an older version,
  even in use, and refuses a newer one with `IncompatibleVersion`. Run it before upgrading
  from version 3.

## Names and limits

| Item | Limit |
|---|---|
| Objects | `/{ns}_ctrl`, `/sfb{instance}-{id}` |
| Namespace on macOS | 19 bytes; 14 or fewer for the full chunk ID range |
| Chunk size | up to 4 GB, including a 384-byte header |
| One append | at most one chunk: `chunk_size - 384` bytes |
| Chunks at once | 16,384 |
| Control file | 256 KB |

On Linux, memory is reserved when a chunk is created, so a full `/dev/shm` is an
`OutOfMemory` error rather than a later crash. `SFB_HUGEPAGES=1` opts into huge pages.
A per-namespace file lock serializes creating and deleting objects; appends don't take it
unless they need a new chunk. The file is `.sfb-{hash}.lock`, in `/dev/shm` on Linux and
in `Library/Application Support/stable-fragmented-buffer` under the user's home directory
(from the user database, not `$HOME`) on macOS. If its holder is frozen, for example by
`SIGSTOP`, calls that need it fail with an `Io` error of kind `TimedOut` after 5 seconds;
freeing a chunk gives up after 0.1 seconds and is tried again later.

## Configuration

| Preset | Prefetch at | Decay | TTL |
|---|---|---|---|
| `Config::default()` | 80% | 5 s | 30 s |
| `Config::performance()` | 70% | 2 s | 30 s |
| `Config::memory_efficient()` | 95% | 0.5 s | 30 s |

`page_size` applies to heap mode only (`append` / `get`); chunk size is an argument.

## Development

```bash
cargo test
cargo bench --bench append_throughput
```
