# QuorumDB v0.3.0 Engineering Release Report (Self-Hosted Developer Edition)

**Release Version:** `v0.3.0` (advancing from `v0.2.0` commit `bf2462cf6e4099cd601520dc89654704571ad04d`)  
**Reference Verification Platform:** WSL2 Ubuntu Linux (`6.6.87.2-microsoft-standard-WSL2`), `ext4`, `rustc 1.100.1`, Python `3.14.4`, `13th Gen Intel(R) Core(TM) i5-1335U`, `RocksDB 9.11.2`, `etcd 3.7.4`

## 1. Release Verification Summary

All Rust, Python SDK, Axum Gateway, and Studio verification steps are executed automatically by `scripts/package_and_verify_v030.py` and recorded into `artifacts/release/v030_verification.json`:

| Verification Gate | Command | Outcome | Artifact |
|---|---|---|---|
| **Formatting & Strict Clippy** | `cargo fmt --all -- --check` & `cargo clippy --workspace --all-targets --all-features -- -D warnings` | PASS (0 warnings) | `artifacts/release/v030_verification.json` |
| **Segmented Raft Persistence & Migration** | `cargo test -p quorum-core --test m4_raft_persistence --locked` | PASS (10/10) | `artifacts/persistence/raft_persistence_v030.json` |
| **Snapshots, Compaction & InstallSnapshot** | `cargo test -p quorum-server --test b06_snapshots_and_recovery --locked` | PASS (5/5, incl. `>= 4 MiB` `>16-chunk` live catch-up & LSM auto-compaction/Prometheus counters) | `artifacts/snapshots/snapshot_and_export_v030.json` |
| **Disaster Recovery & Linearizable Export** | `cargo test -p quorum-server --test c03_d03_recovery_and_export --locked` | PASS (2/2) | `artifacts/snapshots/snapshot_and_export_v030.json` |
| **Linearizability Checker & Fault Sim** | `cargo test -p quorum-server --test e03_linearizability_history --locked` & `cargo test -p quorum-sim --locked` | PASS (1/1 & 4/4) | `artifacts/correctness/linearizability_history_v030.json` |
| **Static Membership (1, 3, 5)** | `cargo test -p quorum-server --test f04_static_membership --locked` | PASS (2/2) | `artifacts/consensus/consensus_and_membership_v030.json` |
| **Rustls TLS/mTLS & RBAC** | `cargo test -p quorum-server --test g05_tls_and_rbac --locked` | PASS (1/1) | `artifacts/security/security_verification_v030.json` |
| **Axum REST/SSE Gateway E2E** | `cargo test -p quorum-gateway --locked` | PASS (1/1) | `artifacts/security/security_verification_v030.json` |
| **Full Workspace Suite** | `cargo test --workspace --all-features --locked` | PASS (54/54) | `artifacts/release/v030_verification.json` |
| **RustSec Dependency Audit** | `cargo audit --deny warnings` | PASS (0 warnings across 164 deps) | `artifacts/security/security_verification_v030.json` |
| **Python SDK Unit + mTLS Failover** | `python3 -m unittest discover -s sdk/python/tests -v` & `python3 scripts/test_python_sdk_cluster.py` | PASS (4/4 & live E2E) | `artifacts/security/security_verification_v030.json` |
| **TypeScript SDK (`@quorumdb/client`)** | `cd sdk/typescript && npm run typecheck && npm run build && npm test` | PASS (4/4 Vitest) | CI & local build |
| **QuorumDB Studio UI + Live Browser E2E** | `cd studio-src && npm test && npm run build && npx playwright test` | PASS (3/3 Vitest, 1/1 Chrome E2E incl. reload CSRF + live leader kill failover) | `artifacts/studio_*.png` |
| **Developer Edition & Live Control Plane** | `python3 scripts/test_live_control_plane.py` & `python3 scripts/test_studio_and_dev_edition.py` | PASS | `artifacts/deployment/deployment_verification_v030.json` |
| **Cluster CLI (`quorum cluster`)** | `quorum cluster {health,put,get,scan,delete}` vs 3-node mTLS | PASS | Local mTLS E2E run |
| **Initial 1-Hour Fault Campaign (`I06`)** | `scripts/run_1h_reliability.py` (`3,601.37 s`, pre-fix) | **FAILED (`passed: false`) — CAUGHT 2 BUGS** (`245,399` commits, `0` conservation/WG/ledger oracle failures, **1** `rest_oracle_mismatches` on `TimeoutError`; `10/19` rounds `caught_up: false` starting at round 5 [`5,6,7,9,12,13,15,17,18,19`]) | `artifacts/correctness/sustained_1h_reliability_v030.json` |
| **Post-Fix Sustained Verification (`I06`)** | `scripts/run_1h_reliability.py --duration-sec 90` + `b06` `>= 4 MiB` multi-chunk live test + `raft.rs` unit test | PASS (`90.79 s`, `6,478` commits, `34` compactions, `3/3` caught-up recover, `0` mismatches; plus `>= 4 MiB` `>16-chunk` live write catch-up; note: full 1h `>25 MiB` run not repeated post-patch) | `artifacts/correctness/sustained_reliability_postfix_v030.json` |
| **Docker Compose Static Config** | `docker compose --env-file infra/.env.example -f infra/docker-compose.yml config --quiet` | PASS (CI) | `artifacts/deployment/deployment_verification_v030.json` |
| **Live Docker Daemon Runtime (`H03`)** | `ci.yml` `docker-verify` (`ubuntu-latest`) | **PASS in CI** (`run 49131952480`, live 3-node mTLS + gateway failover); **BLOCKED locally** (Docker Desktop offline) | `artifacts/deployment/deployment_verification_v030.json` |

## 2. Key Architectural Changes Since v0.2.0

1. Replaced whole-log JSON rewriting (`64 MiB` cap, `622.42x` write amplification on 300 entries) with segmented append-only `SegmentedRaftStore` (`QRHS` + `QRLG` + `QRRM` -> `1.125x` write amplification; `>68 MiB` log recovery verified).
2. Added durable `s:applied_raft` markers atomic with WAL `Batch` application, policy-driven Raft log compaction (`--raft-compact-entries`, `--raft-compact-bytes`), `QSNP` v1 streaming snapshots, chunked `InstallSnapshot` catch-up, and `SnapshotTransferProgress` heartbeat throttling (`2,000 ms`) eliminating multi-chunk `InstallSnapshot` livelock under `100 ms` heartbeat ticks.
3. Separated cluster-wide offline disaster recovery (`quorum restore-cluster`) from Raft replication and enforced quorum `ReadIndex` + `ImmutableSnapshotView` streaming on `SnapshotExportStream`.
4. Generalized from fixed 3-node clusters to validated `{1, 3, 5}` static membership (`"QRMB"`) with DNS peer endpoint resolution (`id=host:port`).
5. Implemented Rustls TLS/mTLS (`quorumdb-node-<id>` SAN verification), RBAC (`ReadOnly`, `ReadWrite`, `Admin`, `PeerRaft`), HTTP `/metrics` Bearer auth, automatic LSM WAL flush + SSTable compaction (`--lsm-wal-flush-bytes`, `--lsm-compact-sstables`), operational Prometheus RPC/commit-latency/election/LSM counters, and Grafana dashboard JSON.
6. Built the **QuorumDB Studio & Developer Platform**: `quorum-client` shared crate, Axum 0.8.9 REST/SSE API gateway (`quorum-gateway` with HttpOnly/SameSite-Strict cookies, 256-bit `X-CSRF-Token`, SSRF-guarded diagnostics, native non-SQL `/v1/command` engine, OpenAPI spec), React + TypeScript + React Flow Studio (`/studio/`), `quorum cluster` CLI, `@quorumdb/client` TypeScript SDK, packaged Python SDK, and `scripts/dev_edition.py`.

## 3. Verified Real-World & Baseline Results Summary

- **SEC EDGAR (`1,000` filings):** `4.30 ms`, `1,007` keys, `oracle_match = true` ([sec_edgar_v030.json](../artifacts/benchmarks/sec_edgar_v030.json)).
- **Twitter Trace (`1,000,000` ops):** `0.5079 s` (`1,968,919.28 ops/s`), `oracle_match = true` ([twitter_1m_v030.json](../artifacts/benchmarks/twitter_1m_v030.json)).
- **Replicated vs `etcd 3.7.4` (matched 300ms timeout, pooled connections):** QuorumDB `4,398 writes/s` & `4,755 reads/s` @ `c=4` (`307.6–316.6 ms` failover) vs `etcd` `2,391 writes/s` & `2,990 reads/s` @ `c=4` (`1,508–1,510 ms` failover); mTLS + RBAC sample (`rw50_50` 128B): `2,133 ops/s` (`p50=0.39 ms`) @ `c=1` and `2,457 ops/s` (`p50=4.61 ms`) @ `c=16` ([replicated_vs_etcd_v030.json](../artifacts/benchmarks/replicated_vs_etcd_v030.json)).
- **Storage vs `RocksDB 9.11.2` (`sync=true`):** RocksDB leads on pure point reads (`710.7k` vs `513.5k ops/s`) and on-disk footprint (~6–8× smaller due to compression); QuorumDB leads on uncompressed local WAL write latency (`1–3 µs p99`).

## 4. Remaining Limitations

See [docs/limitations.md](limitations.md) for full disclosure of static-membership boundaries, non-MVCC transactions, HTTP `/metrics` transport, WSL2 virtual disk caveats, local Docker daemon unavailability, and CI-only `rustsec/audit-check`.
