# How the shared store works

Layout version 4. This page covers shared mode only; heap mode shares none of it. The
[README](../README.md) says how to use the store, [shm-perf-fixes.md](phases/shm-perf-fixes.md)
why it is fast. The code is in [shared.rs](../src/backend/shared.rs) and
[shared/](../src/backend/shared).

## The parts

<img src="diagrams/overview.svg" width="100%" alt="The writer process appends bytes into a chunk in shared memory and sends the 24-byte handle to the reader process over its own channel. The reader copies the bytes out. The store is a control file, with settings, counters, eight shard heads and a directory of 16,384 slots, plus chunks. Each process has its own mappings, and a lock file is held to create or free chunks.">

A store named `ns` is a control file, `/{ns}_ctrl`, and chunks named `/sfb{instance}-{id}`.
`instance` is a random number chosen when the store is created, so a process that still has an
old store open cannot reach the chunks of its replacement. No process has a special role once
the store exists.

| Shared by all processes | Per process |
|---|---|
| control file, chunks, lock file | mappings of the control file and chunks, the `max_chunks` it asked for on open, its `Config`, one background thread per store |

| Control file offset | Contents |
|---|---|
| 0 | magic, version, chunk size, state, chunk limit, store ID, instance |
| 128 | next chunk ID, directory slots used, totals of freed chunks |
| 256 | 8 shard heads: the chunk each shard writes to |
| 512 | directory: 16,384 slots, then the time each was claimed |

| Chunk offset | Contents | Written by |
|---|---|---|
| 0 | identity, state, times | rarely |
| 128 | `usage`: bytes used, entries, seal | writers |
| 256 | `acked`: acknowledgements, and the final entry count once sealed | readers, the sealer |
| 384 | data | writers, each in its own range |

## Appending and reading

<img src="diagrams/append.svg" width="100%" alt="A writer picks one of eight shards, reserves space and counts the entry with one compare-and-swap on the chunk's usage word, copies the bytes and makes the handle. Without room it takes a spare chunk, makes one, shares an open one or frees fully read chunks, and otherwise returns OutOfMemory. A reader checks the TTL, the chunk and its generation, and the bounds, then copies.">

- The 8 shards start out sharing one chunk, so a quiet store stays small.
- The compare-and-swap on `usage` is the only step that orders writers with each other. The
  entry is counted before its bytes are written, so a chunk with a copy still going on never
  looks fully read.
- The compare-and-swap does not publish the data. The channel that carries the handle does, so
  it must order memory between processes.
- A writer whose chunk was sealed while it copied records the handle's time in the chunk, which
  extends the chunk's TTL. If the chunk is already marked to be freed, the writer moves on.
- `resolve` accepts a chunk it maps for the first time only if the directory lists it as ready.
  It does not check that a handle's offset and size are those of a real entry.

## The life of a chunk

<img src="diagrams/chunk-lifecycle.svg" width="100%" alt="A chunk is open until a writer that moves on, a writer at the chunk limit, or cleanup seals it. A sealed chunk is freed when cleanup finds it fully acknowledged for the decay timeout or older than the TTL, when a writer at the limit finds it fully acknowledged, or when you call free_chunk. Acknowledging only counts.">

- Only sealed chunks are freed, apart from deleting the whole store. A sealed chunk never
  reopens.
- A quiet shard can keep its chunk open for good: cleanup leaves a chunk open while a shard
  points at it.
- `(id, generation)` is never used twice in a store, so an old handle cannot reach a newer
  chunk.

## Crashes

Every chunk owns one directory slot, and a slot changes with one compare-and-swap:
`Free → Allocating → Ready → Freeing → Free`.

| A process died while | What others do |
|---|---|
| creating a chunk (`Allocating`) | take the slot back after 5 s plus 10 ms per MB of chunk size |
| freeing a chunk (`Freeing`) | finish it at once; every step can be repeated |
| holding the file lock | take it: the kernel released it |
| moving a shard to a new chunk | cleanup seals the chunk that no shard points at |
| copying into a chunk, or before acknowledging | nothing by itself: the entry stays unacknowledged until the TTL or `free_chunk` |
| creating the store | `open_shared` returns `NotReady`; delete it with `cleanup_namespace` |

Creating a chunk's name and removing it happen under the file lock. Sizing and mapping a new
chunk happen outside it.
