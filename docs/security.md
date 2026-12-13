# Security Architecture & Hardening (`crates/quorum-server/src/security.rs`)

QuorumDB uses maintained Rust cryptography (`rustls` v0.23 with `ring`, `rustls-webpki`, and `rustls-pki-types` native PEM parsing — eliminating `rustls-pemfile`) with zero custom cryptographic primitives.

## Transport Security (`TlsSettings`)

- **Flags / Environment Variables:**
  - `--tls-ca` / `QUORUM_TLS_CA`
  - `--tls-cert` / `QUORUM_TLS_CERT`
  - `--tls-key` / `QUORUM_TLS_KEY`
  - `--require-client-mtls` / `QUORUM_REQUIRE_CLIENT_MTLS`
- **Client Connections:** Encrypted with TLS 1.2/1.3 (`with_safe_default_protocol_versions()`). When `--require-client-mtls` is enabled, handshakes without a valid CA-signed client certificate fail immediately.
- **Peer Raft Connections:** Whenever TLS is enabled on the cluster, peer connections **always require mTLS** and verify the presented leaf certificate's X.509 Subject Alternative Name matches `quorumdb-node-<from_node>` (`peer_san_dns_name`). Attempts by `node1` to send Raft RPCs claiming `from_node: 2` fail authentication even with a valid `PeerRaft` token (`g05_tls_and_rbac`).
- **Python SDK (`sdk/python/quorumdb`):** Accepts `tls_ca_file`, `tls_cert_file`, `tls_key_file`, and `tls_server_hostname`, enforcing `ssl.CERT_REQUIRED` (`TLS >= 1.2`) and propagating `ssl.SSLError` immediately without masking invalid CA failures behind retries.

## Role-Based Authorization (`RbacConfig`)

| Token Flag / Env | Granted Permissions | Denied Operations |
|---|---|---|
| `--ro-token` / `QUORUM_RO_TOKENS` | `Get`, `Scan` (linearizable prefix read), `TxnStatus`, `ClusterStatus`, full `/health` | `BatchCommit`, `SnapshotExport*`, `SnapshotRestore`, `/metrics`, `Raft` RPCs |
| `--rw-token` / `QUORUM_RW_TOKENS` | All `RO` permissions + `BatchCommit` | `SnapshotExport*`, `SnapshotRestore`, `/metrics`, `Raft` RPCs |
| `--admin-token` / `QUORUM_ADMIN_TOKENS` | All `RW` permissions + `SnapshotExport*`, `SnapshotRestore` (1-node only), HTTP `/metrics` | `Raft` internal peer RPCs |
| `--peer-token` / `QUORUM_PEER_TOKEN` | Internal `Raft` peer RPCs (`from_node` + SAN check) | All client & admin RPCs (`Get`, `BatchCommit`, `SnapshotExport*`, `/metrics`) |
| `--auth-token` / `QUORUM_AUTH_TOKEN` | Legacy compatibility token: grants `RW + Admin + Peer` when granular role lists are absent | Rejected against wrong token |

All token comparisons use constant-time byte equality (`ct_eq`). Secret fields and key paths are redacted in `Debug` output.

## Resource & Hardening Bounds

- `MAX_FRAME_BYTES = 8 MiB` checked before allocating frame buffers.
- `MAX_ACTIVE_CLIENT_THREADS = 256` and `MAX_ACTIVE_METRICS_THREADS = 64` cap concurrent socket threads.
- Stream read/write timeouts (`3s` client/TLS handshake, bounded peer timeouts via `PeerPool` `sync_channel(64)`).
- Dependency check: `.github/workflows/ci.yml` and `.github/workflows/release.yml` execute `cargo audit --deny warnings` via `taiki-e/install-action@cargo-audit`.
- Gateway upstream security: `quorum-gateway` connects to cluster nodes over mTLS + X.509 SAN validation and forwards caller Bearer tokens unmodified so server-side RBAC remains authoritative.
