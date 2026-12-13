# Known Limitations & Scope Boundaries (`v0.3.0-rc1`)

QuorumDB v0.3.0 is an engineering showcase and research distributed database. Review every explicit boundary below before considering operational use:

1. **Static Cluster Membership Only (`{1, 3, 5}`):** Dynamic live membership changes (joint consensus / `AddServer` / `RemoveServer`) are **not implemented**. Changing cluster membership size requires offline disaster recovery via `quorum restore-cluster`.
2. **No Multi-Statement SQL / Interactive MVCC Transactions:** Multi-key atomicity exists solely within single `BatchCommit` arrays; cross-RPC `BEGIN`/`COMMIT` snapshot isolation and serializability are not supported.
3. **Bounded `RequestId` Deduplication:** Idempotency outcome records (`o:<req_id>`) expire after `retention_window_ms` (default `60,000 ms`); retries after expiration are treated as new requests rather than unbounded exactly-once guarantees.
4. **No Byzantine Fault Tolerance:** Replicas assume crash-recovery failure semantics and valid cluster CA + SAN credentials.
5. **Single-Tenant Namespace Keyspace:** RBAC enforces coarse operation roles (`ReadOnly`, `ReadWrite`, `Admin`, `PeerRaft`), **not** per-namespace multi-tenant ACL isolation.
6. **HTTP `/metrics` & Web Control Plane Transport:** TCP Raft/client RPCs use Rustls TLS/mTLS, whereas the node `/metrics` endpoint and local `scripts/serve_ui.py` speak HTTP/1.1 protected by Admin Bearer auth and localhost binding (terminate TLS externally if exposed beyond localhost/private network).
7. **Benchmark Environment:** Measured numbers were collected on single-host WSL2 Ubuntu (`ext4` on Windows VHDX), not distributed physical NVMe nodes across real datacenter RTT links. Furthermore, `quorum-bench` compares uncompressed QuorumDB SSTables against compressed RocksDB 9.11.2, and `etcd` runs over its HTTP/1.1 JSON v3 gateway rather than Go gRPC.
8. **Docker Daemon Verification Scope:** Multi-stage `infra/Dockerfile`, hardened `infra/docker-compose.yml`, and `infra/docker-compose.dev.yml` were written and validated via `docker compose config --quiet` (exit `0`), while live container startup in this environment is blocked because Docker Desktop Engine daemon was not running locally (covered in `.github/workflows/ci.yml`).
9. **Local Dependency Advisory Scanner:** `cargo-audit` binary was not installed locally in WSL2; dependency vulnerability checks run via `rustsec/audit-check@v2` in GitHub Actions CI.
