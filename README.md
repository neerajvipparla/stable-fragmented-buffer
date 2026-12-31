# stable-fragmented-buffer

[![CI](https://github.com/neerajvipparla/stable-fragmented-buffer/actions/workflows/ci.yml/badge.svg)](https://github.com/neerajvipparla/stable-fragmented-buffer/actions/workflows/ci.yml)
[![Licence](https://img.shields.io/badge/licence-MIT%20OR%20Apache--2.0-blue)](#licence)

A Rust store for byte blobs in shared memory: one process appends bytes and gets a 24-byte
handle, and any other process on the machine uses the handle to read them.

It is a store, not a queue. It does not tell anyone that data has arrived: you send the handle
to the reader yourself, over a pipe, socket, queue or whatever you already have.

<img src="docs/diagrams/overview.svg" width="100%" alt="The writer process appends bytes into a chunk in shared memory and sends the 24-byte handle to the reader process over its own channel. The reader copies the bytes out. The store is a control file, with settings, counters, eight shard heads and a directory of 16,384 slots, plus chunks. Each process has its own mappings, and a lock file is held to create or free chunks.">

It is a beta: the API and the shared-memory layout can change between versions, and all
processes that share a store must use the same version.

## Install

The crate is not on crates.io yet. Clone it next to your project:

```sh
git clone https://github.com/neerajvipparla/stable-fragmented-buffer
```

and add it to your `Cargo.toml` by path:

```toml
[dependencies]
stable-fragmented-buffer = { path = "../stable-fragmented-buffer" }
```

It needs Rust 1.82 or newer. Shared mode works on Linux and macOS.

## Quick start

A writer and a reader process. This program starts itself a second time as the reader and
sends it the handle over a pipe.

```rust
use stable_fragmented_buffer::{BlobStoreLifecycleExt, Config, OverflowHandle, PinnedBlobStore};
use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::{sync::Arc, time::Duration};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::args().nth(1).as_deref() == Some("read") {
        // Reader process: receive the 24 bytes and copy the data out.
        let mut bytes = [0; 24];
        std::io::stdin().read_exact(&mut bytes)?;
        let handle = OverflowHandle::from_bytes(&bytes).ok_or("bad handle")?;

        let store = PinnedBlobStore::attach_shared(Config::default(), "sfbdemo")?;
        let data = store.resolve(&handle).ok_or("freed or expired")?; // a Vec<u8> copy
        println!("read {} bytes", data.len());
        store.acknowledge_shared(&handle); // exactly once per entry
        return Ok(());
    }

    // Writer process. The store is deleted when `store` is dropped.
    let store = Arc::new(PinnedBlobStore::new_shared(Config::default(), "sfbdemo", 32 << 20)?);
    store.start_cleanup(Duration::from_millis(100));
    let handle = store.append_shared(&vec![7; 1_000_000])?;

    // The handle travels over your own channel.
    let mut reader = Command::new(std::env::current_exe()?)
        .arg("read")
        .stdin(Stdio::piped())
        .spawn()?;
    reader.stdin.take().unwrap().write_all(handle.as_bytes())?;
    assert!(reader.wait()?.success());
    Ok(())
}
```

It prints `read 1000000 bytes`.

## When to use it

Use it to hand large buffers between trusted processes on one machine, when you already have a
way to tell the other side about them.
[DMXP](https://github.com/neerajvipparla/DMXP-MPMC), a queue in shared memory, uses it for
messages that are too large for a queue slot.

Do not use it:

- as a queue: there is no order, waiting or notification;
- as a database: nothing survives a reboot;
- between processes that do not trust each other: every process with the store open can write
  to all of it.

## How it works

The store is a set of fixed-size **chunks**. An append reserves a range in a chunk with one
compare-and-swap and copies the bytes there; written data is never moved. A chunk that has no
room is **sealed**, and writing goes on in another chunk. Space is given back a whole chunk at
a time.

<img src="docs/diagrams/chunk-lifecycle.svg" width="100%" alt="A chunk is open until a writer that moves on, a writer at the chunk limit, or cleanup seals it. A sealed chunk is freed when cleanup finds it fully acknowledged for the decay timeout or older than the TTL, when a writer at the limit finds it fully acknowledged, or when you call free_chunk. Acknowledging only counts.">

`acknowledge_shared` frees nothing by itself. Some process has to run cleanup: call
`cleanup_shared()`, or `start_cleanup` for a background thread. Acknowledgements are only
counted, so acknowledging one entry twice can free a chunk that another reader still needs.

`resolve` returns a copy, or `None` if the handle expired or the chunk is gone. The handle also
carries no checksum. Send it over a channel that orders memory between the two processes (a
pipe, a socket, or atomics with `Release` and `Acquire`), so that the reader sees the bytes
written before it.

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) shows the append path, the read checks and the
shared layout.

## Guarantees and crashes

- A process that is killed does not block the others. Any process can undo a chunk creation or
  finish a removal that a dead one left half done, and the kernel releases its file lock.
- A writer or reader that dies can leave an entry that nobody will acknowledge. Its chunk is
  then freed, once sealed, only by the TTL or by `free_chunk`; with `default_ttl_ms: None`, look for such
  chunks with `stale_chunks`.
- The store outlives its processes until it is deleted. A killed creator does not run its
  drop, so the store stays.
- `open_shared` returns `NotReady` while the creator is setting the store up, or if it died
  doing so. Make sure no creator is running (with your own lock), then clean up and create
  again.
- `IncompatibleVersion` means another layout version. The store is left untouched.
  `SharedBackend::cleanup_namespace(ns)` deletes a store of this or an older version, even in
  use, and refuses a newer one. Run it before upgrading from layout version 3.

## Limits

| Item | Limit |
|---|---|
| Users | processes of the same user (objects have mode `0600`) |
| One append | not empty, at most one chunk: `chunk_size - 384` bytes (`max_payload()`) |
| Chunk size | 385 bytes to 4 GB, including a 384-byte header |
| Chunks at once | 16,384, or your `max_chunks` |
| Control file | 256.5 KiB |
| Objects | `/{ns}_ctrl`, `/sfb{instance}-{id}` |
| Namespace on macOS | 19 bytes; 14 or fewer for the full chunk ID range |

At the chunk limit, or when the system has no shared memory left, `append_shared` first frees
chunks that are already fully acknowledged, then returns `OutOfMemory`. Retry after consumers
have acknowledged more.

On Linux, memory is reserved when a chunk is created, so a full `/dev/shm` is an `OutOfMemory`
error rather than a later crash. `SFB_HUGEPAGES=1` asks Linux for huge pages.

Creating and deleting objects takes a file lock per namespace; appending into a chunk that has
room does not. The file is `.sfb-{hash}.lock`, in `/dev/shm` on Linux and in
`Library/Application Support/stable-fragmented-buffer` under the user's home directory (from
the user database, not `$HOME`) on macOS. If its holder is frozen, for example by `SIGSTOP`,
calls that need it fail with an `Io` error of kind `TimedOut` after 5 seconds. Freeing a chunk
gives up after 0.1 seconds and is tried again later.

## Options and configuration

`create_shared` and `open_shared` take `SharedOptions`:

- `max_chunks`: limit on chunks that exist at once. Stored in the store at creation
  (`None` = 16,384); on open it can only be stricter for that process.
- `store_id`: your own ID, checked on open unless 0.
- `unlink_on_drop`: delete the store when this handle is dropped. `new_shared` sets it,
  `attach_shared` does not.

Creating never modifies an existing store: it returns `AlreadyExists`.

| Preset | Prefetch a spare chunk at | Decay | TTL |
|---|---|---|---|
| `Config::default()` | 80% full | 5 s | 30 s |
| `Config::performance()` | 70% full | 2 s | 30 s |
| `Config::memory_efficient()` | 95% full | 0.5 s | 30 s |

Decay and TTL are not stored in the store: each process applies its own `Config`. The TTL does
two things. `resolve` refuses a handle older than it, and cleanup frees a chunk that was sealed
longer ago than it, acknowledged or not. Set `default_ttl_ms: None` if data must stay until it
is acknowledged.

The chunk size is an argument of `new_shared` and `create_shared`; `page_size` is for heap mode
only.

## Heap mode

A separate, single-process mode: `append`, `get` and `acknowledge` keep data in pages of the
process's own memory. Nothing of it is shared, and it has no control file, chunks or
`OverflowHandle`.

```rust
use stable_fragmented_buffer::PinnedBlobStore;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = PinnedBlobStore::with_defaults()?;
    let handle = store.append(b"hello")?;
    assert_eq!(store.get(&handle).ok_or("gone")?, b"hello");
    store.acknowledge(&handle);
    Ok(())
}
```

`get` returns a copy too. An append larger than `page_size` (1 MiB by default) spans several
pages; `acknowledge` marks only the first of them, so the others are freed by the TTL.

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): how the shared store is laid out and works.
- [stable_fragmented_buffer_docs.md](stable_fragmented_buffer_docs.md): shared-mode calls and
  errors.
- [docs/phases/shm-perf-fixes.md](docs/phases/shm-perf-fixes.md): why it is fast, and the
  benchmarks you can run.
- [CHANGELOG.md](CHANGELOG.md)

## Development

```sh
cargo test
cargo bench --bench append_throughput
```

## Licence

[MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your choice.
