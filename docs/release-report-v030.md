# QuorumDB v0.3.0-rc1 Engineering Release Report

**Target Release:** `v0.3.0-rc1` (advancing from `v0.2.0` commit `bf2462cf6e4099cd601520dc89654704571ad04d`)  
**Reference Verification Platform:** WSL2 Ubuntu Linux (`6.6.87.2-microsoft-standard-WSL2`), `ext4`, `rustc 1.100.1`, Python `3.14.4`, `13th Gen Intel(R) Core(TM) i5-1335U`, `RocksDB 9.11.2`, `etcd 3.7.4`

## 1. Release Verification Summary

All Rust, Python SDK, and live control-plane verification steps are executed automatically by `scripts/package_and_verify_v030.py` and recorded into `artifacts/release/v030_rc1_verification.json`:

| Verification Gate | Command | Outcome | Artifact |
|---|---|---|---|
| **Formatting & Strict Clippy** | `cargo fmt --all -- --check` & `cargo clippy --workspace --all-targets --all-features -- -D warnings` | PASS (0 warnings) | `artifacts/release/v030_rc1_verification.json` |
| **Segmented Raft Persistence & Migration** | `cargo test -p quorum-core --test m4_raft_persistence --locked` | PASS (10/10) | `artifacts/persistence/raft_persistence_v030.json` |
| **Snapshots, Compaction & InstallSnapshot** | `cargo test -p quorum-server --test b06_snapshots_and_recovery --locked` | PASS (3/3) | `artifacts/snapshots/snapshot_and_export_v030.json` |
| **Disaster Recovery & Linearizable Export** | `cargo test -p quorum-server --test c03_d03_recovery_and_export --locked` | PASS (2/2) | `artifacts/snapshots/snapshot_and_export_v030.json` |
| **Linearizability Checker & Fault Sim** | `cargo test -p quorum-server --test e03_linearizability_history --locked` & `cargo test -p quorum-sim --locked` | PASS (1/1 & 4/4) | `artifacts/correctness/linearizability_history_v030.json` |
| **Static Membership (1, 3, 5)** | `cargo test -p quorum-server --test f04_static_membership --locked` | PASS (2/2) | `artifacts/consensus/consensus_and_membership_v030.json` |
| **Rustls TLS/mTLS & RBAC** | `cargo test -p quorum-server --test g05_tls_and_rbac --locked` | PASS (1/1) | `artifacts/security/security_verification_v030.json` |
| **Full Workspace Suite** | `cargo test --workspace --all-features --locked` | PASS (50/50) | `artifacts/release/v030_rc1_verification.json` |
| **Python SDK Failover + mTLS/RBAC E2E** | `python3 scripts/test_python_sdk_cluster.py` | PASS | `artifacts/security/security_verification_v030.json` |
| **Live Control Plane & Prometheus** | `python3 scripts/test_live_control_plane.py` | PASS | `artifacts/deployment/deployment_verification_v030.json` |
| **Sustained Multi-Failover Reliability (`I06`)** | `scripts/run_v030_campaigns.py` | PASS (9,224 writes, 0 lost) | `artifacts/correctness/sustained_reliability_v030.json` |
| **Docker Compose Static Config** | `docker compose --env-file infra/.env.example -f infra/docker-compose.yml config --quiet` | PASS (exit 0) | `artifacts/deployment/deployment_verification_v030.json` |
| **Live Docker Daemon Runtime (`H03`)** | `docker ps` | **BLOCKED locally** (Docker Desktop Engine pipe offline; validated in CI) | `artifacts/deployment/deployment_verification_v030.json` |

## 2. Key Architectural Changes Since v0.2.0

1. Replaced whole-log JSON rewriting (`64 MiB` cap, `622.42x` write amplification on 300 entries) with segmented append-only `SegmentedRaftStore` (`QRHS` + `QRLG` + `QRRM` -> `1.125x` write amplification; `>68 MiB` log recovery verified).
2. Added durable `s:applied_raft` markers atomic with WAL `Batch` application, policy-driven Raft log compaction (`--raft-compact-entries`, `--raft-compact-bytes`), `QSNP` v1 streaming snapshots, and chunked `InstallSnapshot` catch-up.
3. Separated cluster-wide offline disaster recovery (`quorum restore-cluster`) from Raft replication and enforced quorum `ReadIndex` + `ImmutableSnapshotView` streaming on `SnapshotExportStream`.
4. Generalized from fixed 3-node clusters to validated `{1, 3, 5}` static membership (`"QRMB"`) with DNS peer endpoint resolution (`id=host:port`).
5. Implemented Rustls TLS/mTLS (`quorumdb-node-<id>` SAN verification), RBAC (`ReadOnly`, `ReadWrite`, `Admin`, `PeerRaft`), HTTP `/metrics` Bearer auth, Prometheus exposition headers, Grafana dashboard JSON, and live Web UI telemetry proxy.

## 3. Verified Real-World & Baseline Results Summary

- **SEC EDGAR (`1,000` filings):** `4.30 ms`, `1,007` keys, `oracle_match = true` ([sec_edgar_v030.json](../artifacts/benchmarks/sec_edgar_v030.json)).
- **Twitter Trace (`1,000,000` ops):** `0.5079 s` (`1,968,919.28 ops/s`), `oracle_match = true` ([twitter_1m_v030.json](../artifacts/benchmarks/twitter_1m_v030.json)).
- **Replicated vs `etcd 3.7.4` (matched 300ms timeout, pooled connections):** QuorumDB `4,398 writes/s` & `4,755 reads/s` @ `c=4` (`310.8–316.6 ms` failover) vs `etcd` `2,391 writes/s` & `2,990 reads/s` @ `c=4` (`1,508–1,510 ms` failover); mTLS + RBAC sample (`rw50_50` 128B): `2,133 ops/s` (`p50=0.39 ms`) @ `c=1` and `2,457 ops/s` (`p50=4.61 ms`) @ `c=16` ([replicated_vs_etcd_v030.json](../artifacts/benchmarks/replicated_vs_etcd_v030.json)).
- **Storage vs `RocksDB 9.11.2` (`sync=true`):** RocksDB leads on pure point reads (`710.7k` vs `513.5k ops/s`) and on-disk footprint (~6–8× smaller due to compression); QuorumDB leads on uncompressed local WAL write latency (`1–3 µs p99`).

## 4. Remaining Limitations

See [docs/limitations.md](limitations.md) for full disclosure of static-membership boundaries, non-MVCC transactions, HTTP `/metrics` transport, WSL2 virtual disk caveats, local Docker daemon unavailability, and CI-only `rustsec/audit-check`.
