# ADR 0005: Rustls TLS/mTLS (`ring`) with Peer SAN Binding & RBAC

- **Status:** Accepted (v0.3.0)
- **Context:** v0.2.0 relied on a single shared plaintext bearer token (`--auth-token`) for all operations and unencrypted TCP for Raft peer RPCs.
- **Decision:** Adopt pure-Rust/ASM `rustls` v0.23 (`ring` provider, avoiding CMake/NASM build toolchain dependencies) for client TLS and mandatory peer mTLS (`security.rs`), binding peer node identities (`from_node`) to X.509 SAN DNS names (`quorumdb-node-<id>`), and separating roles (`ReadOnly`, `ReadWrite`, `Admin`, `PeerRaft`).
- **Consequences:** Eliminates unauthenticated peer spoofing and enforces role least-privilege across TCP RPCs and HTTP `/metrics`, while trading off post-quantum hybrid key exchange support (`aws-lc-rs`) for build portability.
