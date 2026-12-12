# QuorumDB (`v0.2.0` — Phase 1 + Phase 2–4 Implementation)

Replicated transactional key-value database and deterministic fault-space exploration toolkit in Rust.

## Workspace Crates & Components

- **`crates/quorum-core`** — Durable single-node LSM storage engine (`LOCK`, CRC32C WAL `"QWAL"` v1 with atomic `Batch` frames, `BTreeMap` memtable, sorted SSTables `"QSST"` v1 with streaming `SstRangeIter` and cached handle, atomic `MANIFEST` `"QMAN"` v1, streaming k-way compaction), deterministic `env` traits, fixed 3-node Raft consensus (`ReadIndex` quorum-barrier reads), and `TxnEngine` (`RequestId` + SHA-256 `PayloadHash` atomic outcome table).
- **`crates/quorum-cli`** (`quorum`) — Single-node CLI (`init`, `put`, `get`, `delete`, `scan`, `flush`, `compact`, `verify`, `stats`) with `--encoding utf8|hex|base64`, `--json`, and documented exit codes (`0`, `2`, `3`, `4`, `5`).
- **`crates/quorum-server`** (`quorum-server`) — Networked 3-node Raft + `TxnEngine` TCP server with persistent peer/client TCP connections, token auth, HTTP `/health` & `/metrics`, and `SnapshotExport` / `SnapshotRestore`.
- **`crates/quorum-sim`** (`quorum-sim`) — Deterministic discrete-event cluster simulator, independent ledger oracle, trace minimizer, and equal-budget mutant fault-discovery campaign implementing Eq. `1.1` ($\sigma(h), p(h) \propto (1 + n_{\sigma(h)})^{-1/2}$).
- **`crates/quorum-bench`** (`quorum-bench`) — SEC EDGAR ingestion, Twitter `cluster026` trace replay (up to 1M ops), and multi-repetition benchmark runner.
- **`sdk/python/quorumdb`** — Python client SDK with persistent keep-alive sockets, leader endpoint caching, automatic failover retry, and `RequestId` outcome resolution.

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

# Live SEC EDGAR 3-node failover + cross-cluster snapshot restore demo
python3 scripts/run_full_v2_demo.py

# Matched baselines (RocksDB 9.11.2 & etcd 3.7.4)
python3 scripts/bench_etcd_cluster.py

# Interactive Web Console & Flagship Landing Page (reads artifacts/*.json)
python3 scripts/serve_ui.py --port 8080
# Open http://127.0.0.1:8080/

# Phase 4 equal-budget 30-seed mutant fault-discovery campaign
./target/release/quorum-sim campaign --seeds 30 --budget-events 8400 --report artifacts/p4_fault_discovery_30seeds.json
```

## Verification & Scope Notes

- **Verified Locally on WSL2 Ubuntu (`ext4`):** Clean-clone build/test (`29/29` workspace tests), `RocksDB 9.11.2` (`sync=true`) comparison, `etcd 3.7.4` 3-node replicated comparison, live SEC EDGAR failover & snapshot restore, 1M Twitter trace replay, and 30-seed simulator campaign (see [docs/release-report.md](docs/release-report.md)).
- **GitHub Remote CI:** [.github/workflows/ci.yml](.github/workflows/ci.yml) and [.github/workflows/release.yml](.github/workflows/release.yml) have not been pushed to a remote repository yet.
- **Bare-Metal Linux SSD:** Local benchmarks ran on WSL2 `ext4` (VHDX-backed host cache) rather than bare-metal NVMe hardware.
