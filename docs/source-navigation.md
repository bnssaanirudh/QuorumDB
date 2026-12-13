# QuorumDB Source Code Navigation Guide (`Track M`)

Quick map from architectural subsystems to exact implementation and verification files.

| Subsystem | Implementation Files | Primary Tests / Evidence |
|---|---|---|
| **LSM Storage (`QWAL`, `QSST`, `QMAN`)** | `crates/quorum-core/src/{engine,wal,sstable,memtable,manifest,lock}.rs` | `m1_wal_recovery.rs`, `m2_sstable_manifest.rs`, `m3_compaction_crash_lab.rs` |
| **Raft State Machine** | `crates/quorum-core/src/{raft,env}.rs` | `p2_raft_safety.rs` |
| **Segmented Raft Persistence (`QRHS`, `QRLG`, `QRRM`, `QRFT`)** | `crates/quorum-core/src/raft_storage/{mod,hard_state,segment,record,manifest,recovery,migration}.rs` | `m4_raft_persistence.rs` |
| **Snapshots & Compaction (`QSNP`)** | `crates/quorum-core/src/raft_storage/snapshot.rs`, `engine.rs` (`CompactionGate`), `node.rs` | `b06_snapshots_and_recovery.rs` |
| **Offline Disaster Recovery** | `crates/quorum-core/src/raft_storage/disaster_recovery.rs`, `crates/quorum-cli/src/main.rs` | `c03_d03_recovery_and_export.rs`, `dr_live_demo_v030.json` |
| **Transactions & Idempotency (`QRBC`, `s:applied_raft`)** | `crates/quorum-core/src/txn.rs` | `p2_txn_batch_idempotency.rs` |
| **Server Networking, Membership, TLS & RBAC** | `crates/quorum-server/src/{node,membership,security,protocol,main}.rs` | `cluster_failover.rs`, `f04_static_membership.rs`, `g05_tls_and_rbac.rs` |
| **HTTP REST Gateway & OpenAPI** | `crates/quorum-gateway/src/{lib,client,http,main}.rs`, `docs/openapi.yaml` | `crates/quorum-gateway/tests/gateway_e2e.rs` |
| **Simulator, Oracle & History Checker** | `crates/quorum-sim/src/{sim,oracle,history_checker,explorer,main}.rs` | `sim_determinism_and_mutants.rs`, `e03_linearizability_history.rs` |
| **Python Client SDK** | `sdk/python/quorumdb/__init__.py` | `scripts/test_python_sdk_cluster.py`, `scripts/test_studio_and_dev_edition.py` |
| **Benchmarks & Reliability Campaigns** | `crates/quorum-bench/src/main.rs`, `benchmarks/rocksdb_baseline.cpp`, `scripts/{run_v030_campaigns,run_1h_reliability}.py` | `artifacts/benchmarks/*.json`, `artifacts/correctness/sustained_*_v030.json` |
| **QuorumDB Studio, Control Plane & Observability** | `studio/*`, `scripts/{dev_edition,serve_ui}.py`, `web/*`, `infra/observability/*` | `scripts/test_studio_and_dev_edition.py`, `scripts/test_live_control_plane.py` |
| **Deployment & Certificates** | `infra/{Dockerfile,docker-compose.yml,docker-compose.dev.yml,docker-compose.developer-edition.yml,.env.example}`, `scripts/gen_dev_certs.py` | `.github/workflows/ci.yml` (`docker-verify` live compose failover) |
