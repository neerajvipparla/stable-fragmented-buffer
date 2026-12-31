# `stable-fragmented-buffer`: dependency guide for DMXP-MPMC

A shared-memory blob store for payloads too large for a ring-buffer slot. Behaviour,
limits and configuration are in [README.md](README.md), the design in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md); this page is the API.
Layout version 4. Linux and macOS.

The crate is not on crates.io yet, so depend on a clone by path:

```toml
[dependencies]
# `sfb` is the name DMXP uses for it.
sfb = { package = "stable-fragmented-buffer", path = "../stable-fragmented-buffer" }
```

## `PinnedBlobStore`, shared mode

```rust
create_shared(Config, namespace, chunk_size, SharedOptions) -> Result<Self>
open_shared(Config, namespace, SharedOptions) -> Result<Self>
new_shared(Config, namespace, chunk_size) -> Result<Self>        // deletes on drop
new_shared_with_limit(Config, namespace, chunk_size, Option<u32>) -> Result<Self>
attach_shared(Config, namespace) -> Result<Self>

append_shared(&[u8]) -> Result<OverflowHandle>
resolve(&OverflowHandle) -> Option<Vec<u8>>      // uses config.default_ttl_ms
acknowledge_shared(&OverflowHandle) -> bool      // exactly once per entry
cleanup_shared() -> usize                        // chunks freed
max_payload() -> usize
shared_stats() -> SharedStats
stale_chunks(min_age_ms) -> Vec<ChunkRef>        // sealed, still unacknowledged
free_chunk(ChunkRef) -> bool
debug_chunks()
```

`SharedOptions { max_chunks: Option<u32>, store_id: u64, unlink_on_drop: bool }` has `Default`.

`SharedBackend` offers the same without `PinnedBlobStore`: `create`, `attach`,
`create_with`, `open_with`, `append`, `resolve(&handle, Option<u64>)`, `acknowledge`,
`cleanup_chunks(Option<u64>, decay_ms)`, and the static `cleanup_namespace(namespace)`.

## `OverflowHandle` (24 bytes, `#[repr(C)]`)

`page_id: u32` (chunk ID), `offset: u32`, `size: u32`, `generation: u32`,
`timestamp: u64`. `(page_id, generation)` matches `ChunkRef`. Use `as_bytes()` and
`from_bytes()` to carry it in a slot.

## Errors

| `BlobError` | Meaning |
|---|---|
| `OutOfMemory` | chunk limit reached (or `max_chunks` of 0) or no shared memory; retry after acknowledgements |
| `DataTooLarge` | payload empty or larger than a chunk, or bad chunk size |
| `AlreadyExists` | create found a store, even a half-made one |
| `NotFound` | no such store, or it was deleted |
| `NotReady` | its creator is still running or died |
| `IncompatibleVersion` | another layout; left untouched |
| `StoreIdMismatch` | `store_id` differs |
| `InvalidHandle` | bad namespace, or not in shared mode |
| `Io` | any other system error; `TimedOut` if a frozen process holds the store's lock |

## Startup pattern

Creating and deleting must be coordinated by the caller: hold your own lock, try
`open_shared`, and on `NotFound` call `create_shared`. On `NotReady`, with the lock held
so that no creator is running, call `cleanup_namespace` and create again. Persistent
stores use `unlink_on_drop: false`.
