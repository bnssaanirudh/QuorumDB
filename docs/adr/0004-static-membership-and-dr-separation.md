# ADR 0004: Static `{1, 3, 5}` Membership & Offline Cluster Disaster Recovery

- **Status:** Accepted (v0.3.0)
- **Context:** Unverified dynamic peer-list edits or local `SnapshotRestore` calls on active clustered nodes can cause split quorums or silent divergence.
- **Decision:** Validate and persist static membership (`cluster_size` $\in \{1, 3, 5\}$, unique IDs/endpoints, compatible `"QRMB"` restarts) via `crates/quorum-server/src/membership.rs`. Block local `SnapshotRestore` whenever `!peers.is_empty()` and require controlled offline cluster bootstrap (`quorum restore-cluster`) from a SHA-256-verified `"QSNP"` file for total-loss recovery (`disaster_recovery.rs`).
- **Consequences:** Rejects incompatible topologies on startup and removes a class of single-node divergence footguns; live cluster resizing awaits a dedicated joint-consensus protocol in a future release.
