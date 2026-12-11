# QuorumDB (`v0.1.0-rc1` — Phase 1 Release Candidate)

Durable single-node LSM key-value storage engine in Rust.

**Readiness:** Phase 1 Gates `M0`–`M5` implemented and verified on WSL2 Linux (`ext4`); **not production-certified** (single-node local engine; Raft, MVCC, multi-key transactions, and networking belong to Phase 2+).

## Phase 1 Features Implemented

- **Storage Core (`crates/quorum-core`):**
  - Exclusive advisory directory lock (`LOCK` via `fs2`).
  - Little-endian, bounded, CRC32C-checksummed WAL (`wal-<gen>.log`) with `write_all` + `sync_all` + directory `sync_all` before in-memory apply, poison-on-error semantics, and fail-closed corruption detection (only structurally plausible incomplete EOF tail frames are truncated).
  - Ordered `BTreeMap` memtable with tombstone deletion (`Delete` never conflated with empty `Put`).
  - Immutable sorted SSTables (`sst-<id>.sst`, `"QSST"` v1) with CRC32C-checksummed data blocks, sparse block index, 44-byte footer, point lookups, and bounded range scans.
  - Checksummed `MANIFEST` (`"QMAN"` v1) with atomic temp-file `sync_all` -> `rename` -> `sync_dir` publication and WAL generation rotation.
  - Manual full compaction (`Engine::compact`) merging active SSTables by newest sequence while preserving tombstones by default.
  - `#![forbid(unsafe_code)]` across all three workspace crates.
- **CLI (`quorum` in `crates/quorum-cli`):** `init`, `put`, `get`, `delete`, `scan`, `flush`, `compact`, `verify`, `stats`, `--db <path>`, `--json`, `--encoding <utf8|hex|base64>`, documented exit codes (`0`, `2`, `3`, `4`, `5`).
- **Real-Data & Benchmark Harness (`crates/quorum-bench` + `scripts/`):**
  - `scripts/fetch_sec_edgar.py` + `quorum-bench ingest-sec` (1,000 real SEC EDGAR metadata records verified against `BTreeMap` oracle).
  - `scripts/fetch_twitter_trace.py` + `quorum-bench replay-trace` (real `twitter/cache-trace` `cluster026` production-derived trace replay).
  - `quorum-bench bench` for multi-repetition `p50`/`p95`/`p99` latency, throughput, peak RSS, and storage amplification.

## Quickstart (Linux Reference Platform)

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features --locked
cargo build --release --workspace --locked

./target/release/quorum --db ./demo-db init
./target/release/quorum --db ./demo-db put example hello
./target/release/quorum --db ./demo-db get example
./target/release/quorum --db ./demo-db flush
./target/release/quorum --db ./demo-db compact
./target/release/quorum --db ./demo-db verify
./target/release/quorum --db ./demo-db stats --json
```

## Documentation

- [Phase 1 Execution Plan](docs/spec/QuorumDB_Phase1_Antigravity_Plan.md)
- [Architecture & Dependencies](docs/architecture.md)
- [Disk Format Specification](docs/disk-format.md)
- [Durability, Crash Ordering & Test Matrix](docs/durability.md)
- [Threat Model](docs/threat-model.md)
- [Data Sources & Provenance](docs/data-sources.md)
- [Benchmark Method](docs/benchmark-method.md)
- [Operations Runbook](docs/runbook.md)
- [Security Policy](SECURITY.md)
