# QuorumDB Phase 1 Architecture (`v0.1.0`)

**Scope:** Single-node durable LSM key-value storage engine (`quorum-core`, `quorum-cli`, `quorum-bench`).  
**Excluded in Phase 1:** Raft replication, MVCC/snapshots, multi-key transactions, networking, Kubernetes, and frontend UI.

## Component Overview

```mermaid
flowchart TD
  CLI[quorum CLI] --> E[Engine API - mutex serialized]
  E --> W[WAL framed record + sync_all]
  W --> M[Ordered BTreeMap MemTable]
  E --> R[Read path: newest visible sequence]
  M --> R
  S[Immutable sorted SSTables] --> R
  M --> F[Flush to temp SSTable + sync_all]
  F --> P[Atomic rename + dir sync + MANIFEST publish]
  P --> S
  S --> C[Manual full compaction]
  C --> P
  P --> T[Retire covered WAL and old SSTables]
  W --> REC[Startup validation and WAL replay]
  P --> REC
  REC --> M
```

## Public Rust API (`quorum-core`)

- `Engine::open(path, options)`
- `put(key, value)` / `get(key) -> Result<Option<Vec<u8>>>` / `delete(key)`
- `scan(start_inclusive, end_exclusive, limit) -> Result<Vec<KeyValue>>`
- `flush()` / `compact()` / `stats()` / `verify()` / `close()`

## Dependency Rationale

| Crate | Purpose | Justification |
|---|---|---|
| `crc32c` | Hardware/software CRC32C checksums | Fast integrity checks on WAL frames, SSTable blocks, and manifest |
| `fs2` | Advisory exclusive directory lock | Prevents concurrent process opens on the same DB directory |
| `thiserror` | Typed `EngineError` enum | Clean error propagation without hidden panics |
| `serde` / `serde_json` | CLI JSON output & benchmark schemas | Minimal structured serialization for tooling/telemetry |
| `clap` | `quorum` CLI parser | Standard Rust CLI ergonomics matching Section 8 command syntax |
| `tracing` | Structured diagnostics | Diagnostics without logging secret/value payloads by default |
| `tempfile` / `proptest` | Dev-only test harnesses | Temporary crash directories and property-based randomized history tests |
