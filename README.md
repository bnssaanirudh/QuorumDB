# QuorumDB (`v0.3.0` — Self-Hosted Developer Edition)

A distributed, crash-safe, linearizable key-value database engineered in **100% safe Rust** (`#![forbid(unsafe_code)]`) from scratch — featuring a custom LSM storage engine, custom Raft consensus with segmented append-only persistence, streaming snapshot compaction/installation, offline cluster disaster recovery, Rustls TLS/mTLS + RBAC security, deterministic fault-space exploration, an Axum REST/SSE API gateway (`quorum-gateway`), **QuorumDB Studio** (React + TypeScript + React Flow), `quorum-client`, `quorum cluster` CLI, and Python/TypeScript SDKs.

> **Engineering Scope:** Built as an original systems engineering database implementation (not wrapping RocksDB, SQLite, or an external Raft library). Tested extensively on WSL2 Linux ext4 with matched C++ `RocksDB 9.11.2`, `etcd 3.7.4`, SEC EDGAR filings, and Twitter cache traces. See [docs/limitations.md](docs/limitations.md) for explicit scope boundaries.

---

## Architecture Overview

```text
Client / Python SDK (TCP or TLS/mTLS + Bearer RBAC)
        │
        ▼
[ quorum-server ] ──► RaftNode<SegmentedRaftStore> ──► Peer mTLS + SAN (quorumdb-node-<id>)
        │                   ├── Hard State: raft_hard_state.bin ("QRHS" v1)
        │                   ├── Segmented Log: raft-seg-*.log ("QRSD" / "QRLG" v1)
        │                   ├── Raft Manifest: raft_manifest.bin ("QRRM" v1)
        │                   └── Snapshots: snap-*.qsnap ("QSNP" v1)
        ▼
[ TxnEngine + Engine ] ──► Atomic WAL Batch ("QWAL" v1, u:* + o:* + s:applied_raft)
                              └── Sorted SSTables ("QSST" v1) + Manifest ("QMAN" v1)
```

Full diagrams & specifications: [docs/architecture.md](docs/architecture.md) · [docs/raft-persistence.md](docs/raft-persistence.md) · [docs/snapshot-protocol.md](docs/snapshot-protocol.md) · [docs/security.md](docs/security.md)

---

## Quickstart & Reproducible Demonstrations (Linux Reference Platform)

### 1. Build & Verify All Tests (`--locked`)
```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features --locked
cargo build --release --workspace --locked
```

### 2. Reproducible 3-Node Secured Cluster + Failover Demo
```sh
# Generate local CA, node mTLS SAN certs, and randomized RBAC tokens (excluded from Git)
python3 scripts/gen_dev_certs.py --out-dir infra/certs --env-out infra/.env --nodes 3

# Run automated 3-node failover + mTLS/RBAC Python SDK verification
python3 scripts/test_python_sdk_cluster.py
```

### 3. Live SEC EDGAR Failover & Safe Offline Disaster Recovery
```sh
# Ingest SEC EDGAR records into Cluster A, kill leader, resolve RequestId,
# compact to QSNP, bootstrap Cluster B via `quorum restore-cluster`, verify convergence
python3 scripts/run_full_v2_demo.py
```

### 4. Matched Benchmarks (`RocksDB 9.11.2`, `etcd 3.7.4`) & Sustained Fault Campaign
```sh
g++ -O3 -std=c++17 benchmarks/rocksdb_baseline.cpp -lrocksdb -o target/rocksdb_baseline
python3 scripts/run_v030_campaigns.py
```

### 5. Self-Hosted Developer Edition (`QuorumDB Studio` + Gateway + 3-Node mTLS Cluster)
```sh
# Local native launcher (starts 3 mTLS quorum-server nodes + Axum quorum-gateway + Studio UI)
python3 scripts/dev_edition.py --gateway-port 8090
# Open http://127.0.0.1:8090/studio/ (Studio) or http://127.0.0.1:8090/ (Product Website & Docs)

# Or via Docker Compose overlay (after generating certs via scripts/gen_dev_certs.py):
docker compose --env-file infra/.env -f infra/docker-compose.yml -f infra/docker-compose.developer-edition.yml up -d
```
Prometheus scrape config and Grafana dashboard JSON live in [infra/observability/](infra/observability/prometheus.yml), and OpenAPI 3.1 contract in [docs/openapi.yaml](docs/openapi.yaml).

---

## Key Verified Evidence (`v0.3.0`)

- **Correctness, Security & Studio Verification (`54/54` Rust workspace tests + `0` `cargo audit` warnings across 164 crates):** Deterministic failpoints across storage/Raft boundaries, real subprocess `SIGKILL` tests, `proptest` segmented log recovery (`>68 MiB` log size bypassing the old `64 MiB` limit), Wing & Gong linearizability checker (`e03_linearizability_history`), targeted 5-node Figure 8 mutant check (`CommitFromPreviousTermDirectly`), 3-node mTLS/RBAC impersonation rejection (`g05_tls_and_rbac`), multi-chunk `InstallSnapshot` heartbeat-resilience unit test + live `>= 4 MiB` (`>16-chunk`) cluster catch-up + automatic LSM SSTable compaction & Prometheus RPC/latency/election metrics (`b06_snapshots_and_recovery`), live Axum gateway E2E (`gateway_e2e`), `@quorumdb/client` TypeScript SDK (`4/4` Vitest), Python SDK (`4/4` unit + live mTLS cluster failover), `QuorumDB Studio` (`3/3` Vitest + live Google Chrome Playwright E2E incl. reload CSRF & real leader `SIGKILL` failover), and GitHub Actions CI `docker-verify` + Release packaging.
- **Write Amplification Reduction:** `622.42x` (`47.8 MB` written) -> `1.125x` (`86.4 KB` written, `1.2 ms`) across 300 sequential Raft appends (`m4_raft_persistence`).
- **Sustained Multi-Failover + Compaction (`I06`):** An initial `3,601.37 s` (1-hour) campaign (`245,399` ledger commits, `0` conservation/Wing & Gong/ledger oracle violations, **1** `rest_oracle_mismatches`, `passed: false`, [sustained_1h_reliability_v030.json](artifacts/correctness/sustained_1h_reliability_v030.json)) uncovered two bugs: unhandled `TimeoutError` in `http_json` and a multi-chunk `InstallSnapshot` heartbeat livelock where `caught_up: false` hit `10/19` rounds starting at round 5 (`5, 6, 7, 9, 12, 13, 15, 17, 18, 19`). After fixing both in `crates/quorum-core/src/raft.rs` and `scripts/run_1h_reliability.py`, a post-fix `90.79 s` multi-failover verification (`6,478` ledger commits, `1,155` REST puts/gets, `34` compactions, `2` `~1.23 MB` snapshot installs, `3/3` caught-up failover recoveries, `0` oracle/conservation mismatches, [sustained_reliability_postfix_v030.json](artifacts/correctness/sustained_reliability_postfix_v030.json)) + multi-chunk `InstallSnapshot` heartbeat unit test passed (note: a full post-fix 1-hour >25 MiB re-run was not repeated after the patch).
- **Matched Replicated Baseline (`etcd 3.7.4`, 300ms timeout):** `4,398 writes/s` & `4,755 reads/s` @ 4 clients (`307.6–316.6 ms` failover) vs `etcd` `2,391 writes/s` & `2,990 reads/s` (`1,508–1,510 ms` failover); mTLS + RBAC sample (`rw50_50` 128B): `2,133 ops/s` (`p50 0.39 ms`) @ `c=1`, `2,457 ops/s` (`p50 4.61 ms`) @ `c=16` ([benchmark-results.md](docs/benchmark-results.md)).
- **Single-Node Trade-Off (`RocksDB 9.11.2`, `sync=true`):** RocksDB leads on pure point reads (`710.7k` vs `513.5k ops/s`) and ~6–8× compressed disk size; QuorumDB achieves `1–3 µs` p99 local WAL write latency.

---

## Engineering Portfolio & Documentation Map (`Track J & Track M`)

- **Full Documentation Suite:** [architecture.md](docs/architecture.md) · [storage-engine.md](docs/storage-engine.md) · [raft-consensus.md](docs/raft-consensus.md) · [raft-persistence.md](docs/raft-persistence.md) · [transaction-semantics.md](docs/transaction-semantics.md) · [snapshot-protocol.md](docs/snapshot-protocol.md) · [disaster-recovery.md](docs/disaster-recovery.md) · [durability.md](docs/durability.md) · [consistency-model.md](docs/consistency-model.md) · [threat-model.md](docs/threat-model.md) · [security.md](docs/security.md) · [deployment.md](docs/deployment.md) · [benchmark-method.md](docs/benchmark-method.md) · [benchmark-results.md](docs/benchmark-results.md) · [fault-testing.md](docs/fault-testing.md) · [runbook.md](docs/runbook.md) · [limitations.md](docs/limitations.md) · [release-report-v030.md](docs/release-report-v030.md)
- **Interview & Code Navigation:** [docs/interview-guide.md](docs/interview-guide.md) · [docs/source-navigation.md](docs/source-navigation.md)
- **Suggested Accurate Resume Bullets (Honest & Verified):**
  - *Engineered a crash-safe, linearizable distributed key-value database in `#![forbid(unsafe_code)]` Rust from scratch (custom LSM storage engine with CRC32C WAL/SSTables/atomic Manifests and custom Raft consensus with `ReadIndex` barriers and `RequestId` idempotency).*
  - *Redesigned Raft persistence from whole-log JSON rewrites to segmented append-only `QRHS`/`QRLG`/`QRRM` logs and streaming `QSNP` snapshot compaction + chunked `InstallSnapshot`, cutting sequential write amplification from `622.4x` to `1.125x` and recovering logs `>68 MiB`.*
  - *Hardened cluster security and operations with Rustls TLS/mTLS (X.509 SAN node-ID binding), 4-role RBAC, offline cluster disaster recovery (`restore-cluster`), Wing & Gong linearizability verification, and matched multi-client benchmarks against RocksDB 9.11.2 and etcd 3.7.4.*
