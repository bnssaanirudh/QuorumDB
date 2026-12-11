# ADR-0002: Synchronous WAL Durability & Poison-on-Error Policy

- **Status:** Accepted (Gate M0)
- **Date:** 2026-12-11

## Context
An uncertain `write()` or `sync_all()` on the WAL leaves disk state ambiguous relative to the in-memory `MemTable`.

## Decision
1. Every `put` and `delete` writes a CRC32C-framed WAL record and completes `File::sync_all()` before updating the `MemTable`.
2. Any write/sync failure transitions the `Engine` handle to a poisoned state, rejecting subsequent reads/writes until `Engine::open()` performs full recovery.

## Consequences
- Strict single-write latency is bounded by filesystem `fsync` cost.
- No speculative in-memory state can diverge from acknowledged disk durability.
