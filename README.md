# QuorumDB (`v0.2.0-dev` — Phase 1 + Phase 2–4 Implementation)

Replicated transactional key-value database and deterministic fault-space exploration toolkit in Rust.

## Workspace Crates & Components

- **`crates/quorum-core`** — Durable single-node LSM storage engine (`LOCK`, CRC32C WAL `"QWAL"` v1 with atomic `Batch` frames, `BTreeMap` memtable, sorted SSTables `"QSST"` v1 with streaming `SstRangeIter` and cached handle, atomic `MANIFEST` `"QMAN"` v1, streaming k-way compaction), deterministic `env` traits, fixed 3-node Raft consensus (`ReadIndex` quorum-barrier reads), and `TxnEngine` (`RequestId` + SHA-256 `PayloadHash` atomic outcome table).
- **`crates/quorum-cli`** (`quorum`) — Single-node CLI (`init`, `put`, `get`, `delete`, `scan`, `flush`, `compact`, `verify`, `stats`) with `--encoding utf8|hex|base64`, `--json`, and documented exit codes (`0`, `2`, `3`, `4`, `5`).
- **`crates/quorum-server`** (`quorum-server`) — Networked 3-node Raft + `TxnEngine` TCP server with optional token auth, HTTP `/health` and `/metrics`, and `SnapshotExport` / `SnapshotRestore`.
- **`crates/quorum-sim`** (`quorum-sim`) — Deterministic discrete-event cluster simulator, independent ledger oracle, trace minimizer, and equal-budget mutant fault-discovery campaign implementing Eq. `1.1` ($\sigma(h), p(h) \propto (1 + n_{\sigma(h)})^{-1/2}$).
- **`crates/quorum-bench`** (`quorum-bench`) — SEC EDGAR ingestion, Twitter `cluster026` trace replay, and multi-repetition benchmark runner.
- **`sdk/python/quorumdb`** — Python client SDK with automatic failover retry and `RequestId` outcome resolution.

## Quickstart (Linux Reference Platform)

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features --locked
cargo build --release --workspace --locked

# Phase 1 single-node demo
bash scripts/run_demo.sh

# Phase 2B live 3-node cluster + Python SDK leader-kill failover E2E
python3 scripts/test_python_sdk_cluster.py

# Phase 4 equal-budget mutant fault-discovery campaign
./target/release/quorum-sim campaign --seeds 15 --budget-events 8400 --report artifacts/p4_fault_discovery_report.json
```

## Remaining External / Unverified Items

- **GitHub Remote CI:** `.github/workflows/ci.yml` and `release.yml` have not been pushed to a remote repository yet.
- **External Baselines:** No `rocksdb` or `etcd` binaries are installed locally in WSL2; comparative throughput against RocksDB/`etcd` remains unmeasured.
- **Bare-Metal Linux SSD:** Benchmarks ran on WSL2 `ext4` (VHDX-backed host cache).
