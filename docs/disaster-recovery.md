# Disaster Recovery & Snapshot Restoration Modes

QuorumDB enforces a strict separation between three snapshot mechanisms that must never be conflated:

| Mode | Mechanism | Target State Requirement | Consistency / Availability Contract |
|---|---|---|---|
| **1. Raft Consensus Snapshot** | Automatic `InstallSnapshot` RPC (`QSNP` chunks) | Live lagging cluster follower | Replicated state catch-up governed by Raft terms and majority quorums. |
| **2. Offline Disaster Recovery** | `quorum --db <dir> restore-cluster --snapshot <file.qsnap> --cluster-id <id>` | Brand-new / empty node directories across all replacement cluster nodes | Bootstraps deterministic LSM + Raft state from an authenticated, verified `QSNP` snapshot cleanly; rejects live or non-empty dirs. |
| **3. Online Data Export** | `SnapshotExport` / `SnapshotExportStream` RPC | Active Raft leader with quorum `ReadIndex` barrier | Read-only linearizable snapshot stream; mutating writes are excluded from local `SnapshotRestore` on clustered members (`!peers.is_empty()`). |

## Why Local `SnapshotRestore` Is Blocked on Clustered Nodes

In v0.2.0, `WireRequest::SnapshotRestore` could overwrite a single node's storage engine directly. Replacing state on one active Raft peer bypasses Raft log matching and breaks consensus convergence. In v0.3.0:

- `quorum-server` **rejects** `WireRequest::SnapshotRestore` with `forbidden` whenever `peers` is non-empty (`!peers.is_empty()`). Only standalone (`cluster_size == 1`) instances permit `SnapshotRestore`.
- Multi-node recovery from catastrophic majority loss uses **controlled offline restoration** via `bootstrap_node_from_qsnap` (`quorum restore-cluster`).

## Offline Cluster Bootstrap Procedure (`quorum restore-cluster`)

`crates/quorum-core/src/raft_storage/disaster_recovery.rs` verifies every precondition before staging:

1. **Empty Target Precondition:** Refuses non-empty `--db` directories (even hidden marker files).
2. **Cluster & Format Validation:** Verifies `"QSNP"` v1 magic, format version (`1`), `state_machine_version` (`1`), and exact match between `SnapshotMeta.cluster_id` and `--cluster-id`.
3. **Full Integrity & Namespace Check:** Streams through the file in bounded memory, verifying `crc32c`, full `sha256_digest`, sorted strict non-duplicate keys (`key <= prev_key` fails closed), and allowed internal prefixes (`u:*`, `o:*`, `s:applied_raft` only).
4. **Staging & Atomic Publication:** Constructs the restored LSM `Engine` (`write_sstable_fallible` + `QMAN`), aligned `s:applied_raft`, and initialized `SegmentedRaftStore` metadata (`QRHS`, `QRRM` anchored at `last_included_index`/`last_included_term`) in a staging directory; on any failure, removes staging cleanly without partial state.

Verified in `crates/quorum-server/tests/c03_d03_recovery_and_export.rs` and live in `artifacts/snapshots/dr_live_demo_v030.json` (Cluster A -> `restore-cluster` -> 3-node Cluster B -> immediate leader kill failover -> preserved `RequestId` resolution -> subsequent writes).
