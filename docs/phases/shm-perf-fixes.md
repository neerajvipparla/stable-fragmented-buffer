# How the shared store stays fast

The design of the shared-memory store (layout version 4) as far as it concerns speed, and the
reasons for it. The [README](../../README.md) describes how to use the store, and
[ARCHITECTURE.md](../ARCHITECTURE.md) shows the whole design in diagrams. The code is in
[shared.rs](../../src/backend/shared.rs) and [shared/](../../src/backend/shared).

This page began as a work plan. All of it was done, but parts of the result differ from the plan;
[the last section](#what-changed-from-the-plan) lists them.

## Goals

- An append is normally one atomic operation and a copy, without a lock.
- Threads and processes that write at the same time do not slow each other down more than needed.
- Making a new chunk happens before a writer needs it.
- None of this may make the store unsafe when a process is killed.

## Appending

`SharedBackend::append`:

1. Pick a shard, and from it the chunk to write to.
2. Reserve space: one compare-and-swap on the chunk's `usage` word.
3. Copy the data in.
4. Make the 24-byte handle and return it. If the chunk was sealed during the copy and is
   already marked to be freed, move to another chunk and copy again.

If the chunk has no room, the shard moves to another one: a spare, a new one, or one that another
shard is using. The full chunk is then sealed and never written again.

### Shards

There are 8 shards. A thread always uses the same one, chosen from its process ID and thread ID,
so up to 8 chunks are written to at once and writers rarely touch the same word.

- Shards share one chunk at first, so a store with little traffic stays small.
- The shard table is only a hint. The seal is part of the word that writers change, so a writer
  with an outdated entry fails there and tries again.

### One word for space and count

`usage` holds the bytes used (32 bits), the number of entries (31) and the seal (1). Reserving
space and counting the entry are one step, so a chunk with a copy still going on never looks
fully read. A writer that is killed cannot leave the two numbers different.

### Cache lines

Fields that different sides write are 128 bytes apart. That is a cache line on Apple silicon, and
the pair of lines that x86 fetches together.

| Offset in the chunk | Fields | Written by |
|---|---|---|
| 0 | identity, state, times | hardly anyone |
| 128 | `usage` | senders |
| 256 | `acked` | receivers |
| 384 | data | |

The control file is laid out the same way: fixed settings at 0, chunk counts at 128, the shard
table at 256, and the directory of chunks at 512.

## Preparing chunks early

Creating a 32 MB chunk and touching its pages for the first time is slow, so a background thread
does it. Each process has one per store, and starts it when it is first needed.

- **Prefetch**: the append that crosses the threshold (80% full by default) asks for a spare
  chunk. Any process can use it, even if the one that made it is dead.
- **Prefault**: the thread asks the system to provide the pages before they are used.

| | Linux | macOS |
|---|---|---|
| Memory of a new chunk | reserved at once with `fallocate`, so a full `/dev/shm` is an error and not a crash | provided on first use |
| Prefault a spare chunk | `MADV_POPULATE_WRITE`, or one write per page before Linux 5.14 | one write per page |
| Prefault a chunk in use | `MADV_POPULATE_WRITE`, or the hint `MADV_WILLNEED` | the hint `MADV_WILLNEED` |

A chunk in use is never touched by the prefault itself, because senders may be writing to it.

`SFB_HUGEPAGES=1` asks Linux for huge pages. It is off by default and needs
`/sys/kernel/mm/transparent_hugepage/shmem_enabled` set to `advise` or `always`.

## Freeing

- Receivers only add to `acked`. A chunk is freed as a whole once it is sealed and everything in
  it was acknowledged, so there is no search for free space.
- A drained chunk is kept for `decay_timeout_ms` before it is freed, unless a writer needs room.
- One unused spare is kept.
- Creating and freeing chunks takes a file lock per store. Appending doesn't, unless it needs a
  new chunk.

## Settings

| Preset | Prefetch at | Free after | Expiry |
|---|---|---|---|
| `Config::default()` | 80% | 5 s | 30 s |
| `Config::performance()` | 70% | 2 s | 30 s |
| `Config::memory_efficient()` | 95% | 0.5 s | 30 s |

DMXP uses the default without expiry.

## Measuring

| Command | What it measures |
|---|---|
| `cargo bench --bench append_throughput` | appending, by size and preset |
| `cargo bench --bench concurrent_append` | several writers and readers at once |
| `cargo bench --bench latency_percentiles` | the slowest appends and reads |
| `cargo bench --bench resolve_throughput` | reading |
| `cargo bench --bench cleanup_throughput` | freeing chunks |
| `cargo bench --bench cross_process_ipc` | finding a new chunk, and opening a store |

The plan had target numbers. They were never checked against version 4, so they are not repeated
here. There are no results from a Linux server yet.

## What changed from the plan

| Plan | Now | Why |
|---|---|---|
| Layout version 3 | Version 4, with a directory of chunks | A crash could leave the count of chunks wrong. Now each chunk owns a directory entry, and any process can finish what a dead one began. |
| Fields 64 bytes apart, 128-byte chunk header | 128 bytes apart, 384-byte header | Apple silicon has 128-byte cache lines. |
| Bytes used and entries counted separately | One word | A chunk could look fully read during a copy. |
| A new thread to prefault each chunk, writing to every page | One background thread, which never writes to a chunk in use | The writes could overlap with a sender's data. |
| Shard chosen from the thread ID | From the process ID and thread ID | Thread IDs start at the same number in every process, so all would have used the same shard. |
| Chunks named by store and number | Named by a random store instance and number | A process with an old store open could reach the chunks of its replacement. |
