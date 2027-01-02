# Changelog

## Unreleased

- The background threads no longer take signals meant for the program. On Linux, a Ctrl-C could reach
  one of them instead of the main thread.

## 0.1.0 (2026-12-30)

First public beta. The API and the shared-memory layout may still change.

- Append-only store for large messages, in process memory or POSIX shared memory (Linux and macOS).
- Data keeps its address once written; a small handle passed to another process resolves to it.
- Acknowledged chunks are freed after a grace period, with an optional TTL for lost consumers.
- A chunk limit shared by all processes gives backpressure.
