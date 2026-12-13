# QuorumDB (`v0.3.0-rc1`)

A distributed, crash-safe, linearizable key-value database engineered in **100% safe Rust** (`#![forbid(unsafe_code)]`) from scratch — featuring a custom LSM storage engine, custom Raft consensus with segmented append-only persistence, streaming snapshot compaction/installation, offline cluster disaster recovery, Rustls TLS/mTLS + RBAC security, and deterministic fault-space exploration.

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

### 5. Live Cluster Control Plane & Observability
```sh
python3 scripts/serve_ui.py --port 8080 --cluster-endpoints 127.0.0.1:7101=127.0.0.1:9101,127.0.0.1:7102=127.0.0.1:9102,127.0.0.1:7103=127.0.0.1:9103
# Open http://127.0.0.1:8080/
```
Prometheus scrape config and Grafana dashboard JSON live in [infra/observability/](infra/observability/prometheus.yml).

---

## Key Verified Evidence (`v0.3.0-rc1`)

- **Correctness & Fault Verification (`50/50` Rust workspace tests passing):** Deterministic failpoints across storage/Raft boundaries, real subprocess `SIGKILL` tests, `proptest` segmented log recovery (`>68 MiB` log size bypassing the old `64 MiB` limit), Wing & Gong linearizability checker (`e03_linearizability_history`), targeted 5-node Figure 8 mutant check (`CommitFromPreviousTermDirectly`), and 3-node mTLS/RBAC impersonation rejection (`g05_tls_and_rbac`).
- **Write Amplification Reduction:** `622.42x` (`47.8 MB` written) -> `1.125x` (`86.4 KB` written, `1.0 ms`) across 300 sequential Raft appends (`m4_raft_persistence`).
- **Sustained Multi-Failover + Compaction (`I06`):** `9,224` acknowledged writes over `20.0 s` across 2 live leader kills and restarts with `233` compactions, `2` `InstallSnapshot` catches, `<13 KiB` max retained Raft log, and `0` missing keys ([sustained_reliability_v030.json](artifacts/correctness/sustained_reliability_v030.json)).
- **Matched Replicated Baseline (`etcd 3.7.4`, 300ms timeout):** `4,398 writes/s` & `4,755 reads/s` @ 4 clients (`310.8–316.6 ms` failover) vs `etcd` `2,391 writes/s` & `2,990 reads/s` (`1,508–1,510 ms` failover); mTLS + RBAC sample (`rw50_50` 128B): `2,133 ops/s` (`p50 0.39 ms`) @ `c=1`, `2,457 ops/s` (`p50 4.61 ms`) @ `c=16` ([benchmark-results.md](docs/benchmark-results.md)).
- **Single-Node Trade-Off (`RocksDB 9.11.2`, `sync=true`):** RocksDB leads on pure point reads (`710.7k` vs `513.5k ops/s`) and ~6–8× compressed disk size; QuorumDB achieves `1–3 µs` p99 local WAL write latency.

---

## Engineering Portfolio & Documentation Map (`Track J & Track M`)

- **Full Documentation Suite:** [architecture.md](docs/architecture.md) · [storage-engine.md](docs/storage-engine.md) · [raft-consensus.md](docs/raft-consensus.md) · [raft-persistence.md](docs/raft-persistence.md) · [transaction-semantics.md](docs/transaction-semantics.md) · [snapshot-protocol.md](docs/snapshot-protocol.md) · [disaster-recovery.md](docs/disaster-recovery.md) · [durability.md](docs/durability.md) · [consistency-model.md](docs/consistency-model.md) · [threat-model.md](docs/threat-model.md) · [security.md](docs/security.md) · [deployment.md](docs/deployment.md) · [benchmark-method.md](docs/benchmark-method.md) · [benchmark-results.md](docs/benchmark-results.md) · [fault-testing.md](docs/fault-testing.md) · [runbook.md](docs/runbook.md) · [limitations.md](docs/limitations.md) · [release-report-v030.md](docs/release-report-v030.md)
- **Interview & Code Navigation:** [docs/interview-guide.md](docs/interview-guide.md) · [docs/source-navigation.md](docs/source-navigation.md)
- **Suggested Accurate Resume Bullets (Honest & Verified):**
  - *Engineered a crash-safe, linearizable distributed key-value database in `#![forbid(unsafe_code)]` Rust from scratch (custom LSM storage engine with CRC32C WAL/SSTables/atomic Manifests and custom Raft consensus with `ReadIndex` barriers and `RequestId` idempotency).*
  - *Redesigned Raft persistence from whole-log JSON rewrites to segmented append-only `QRHS`/`QRLG`/`QRRM` logs and streaming `QSNP` snapshot compaction + chunked `InstallSnapshot`, cutting sequential write amplification from `622.4x` to `1.125x` and recovering logs `>68 MiB`.*
  - *Hardened cluster security and operations with Rustls TLS/mTLS (X.509 SAN node-ID binding), 4-role RBAC, offline cluster disaster recovery (`restore-cluster`), Wing & Gong linearizability verification, and matched multi-client benchmarks against RocksDB 9.11.2 and etcd 3.7.4.*
