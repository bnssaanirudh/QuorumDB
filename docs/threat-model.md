# Distributed Threat Model (Track G)

This document expands QuorumDB's Phase 1 single-node storage threat model to the networked replicated cluster (`quorum-server` + `sdk/python`).

## Trust Boundaries

```text
[Client Host / SDK] --(TLS 1.2/1.3 + optional mTLS + RBAC Bearer Token)--> [quorum-server TCP RPC]
[Operator / Prometheus] --(HTTP + Bearer Admin Token)--> [quorum-server HTTP /metrics]
[Peer Node A] <--(Mandatory Mutual TLS + SAN "quorumdb-node-<id>" + Peer Token)--> [Peer Node B]
```

## Threats & Mitigations

| Threat | Mitigation Implemented in v0.3.0 | Residual Risk / Boundary |
|---|---|---|
| **Network eavesdropping / MITM** | Rustls (`ring`) TLS encryption for client connections and mandatory mTLS for peer connections (`--tls-ca`, `--tls-cert`, `--tls-key`). | Cleartext mode exists strictly for explicit local development when TLS flags are omitted; HTTP `/metrics` listener itself serves plaintext HTTP protected by Admin Bearer token unless fronted by a TLS reverse proxy. |
| **Unauthorized clients** | Constant-time Bearer token validation (`ct_eq`) + optional `--require-client-mtls`. | Bearer tokens grant access to whoever holds them over the lifetime of the server process; no dynamic token revocation. |
| **Peer impersonation (Node ID spoofing)** | Peer Raft RPCs verify **both** valid CA-signed client certificate AND X.509 SAN DNS binding to `quorumdb-node-<from_node>` (`verify_peer_cert_node_id`), plus `PeerRaft` token (`--peer-token`). | Compromising a node's private key allows impersonating that specific `node_id`. |
| **Privilege escalation / unauthorized admin ops** | Distinct RBAC roles (`ReadOnly`, `ReadWrite`, `Admin`, `PeerRaft`): `RO` cannot write/export; `RW` cannot export/scrape `/metrics`; `Peer` token cannot invoke client ops. | Multi-tenant namespace ACLs (per-token namespace isolation) are **not** implemented; do not treat RBAC roles as multi-tenant isolation. |
| **Malformed frames / memory exhaustion** | `MAX_FRAME_BYTES = 8 MiB` enforced before buffer allocation; JSON parse errors cleanly drop connection; `MAX_ACTIVE_CLIENT_THREADS = 256` & `MAX_ACTIVE_METRICS_THREADS = 64` bound thread/connection exhaustion. | No per-IP rate limiting or dynamic connection banlist. |
| **Credential disclosure** | Custom `Debug` impls on `ServerConfig`, `RbacConfig`, and `TlsSettings` redact keys/tokens; `/health` unauthenticated fallback emits only `{"status":"ok"}`; local cert generation is excluded from Git. | Operators must supply tokens via environment variables or protected secret files rather than world-readable CLI history. |
| **Snapshot tampering & replay** | `QSNP` v1 carries header+stream CRC32C and full SHA-256 digest checked on both `InstallSnapshot` and `restore-cluster`. | Replay of an old valid snapshot by a compromised Admin or filesystem attacker is guarded on live peers via stale-index rejection (`last_included_index <= applied_index`). |
| **Byzantine / compromised leader** | **Out of scope.** Raft assumes crash-recovery nodes; QuorumDB does **not** claim Byzantine fault tolerance. | A compromised majority or rogue node with valid mTLS + SAN credentials can violate safety. |
