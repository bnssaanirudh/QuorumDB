# Snapshot, Log Compaction & InstallSnapshot Protocol

QuorumDB v0.3.0 separates internal Raft consensus snapshots from operator-initiated disaster recovery and read-only exports. All snapshot files use the streaming binary **`"QSNP"` v1** format (`crates/quorum-core/src/raft_storage/snapshot.rs`).

## `QSNP` v1 On-Disk Layout

- **Fixed Header:** `magic ("QSNP", 4B)` | `format_version (u16=1)` | `state_machine_version (u16=1)` | `last_included_index (u64)` | `last_included_term (u64)` | `persisted_applied_index (u64)` | `meta_json_len (u32 <= 64 KiB)` | `SnapshotMeta` JSON
- **Entry Stream (bounded memory):** Repeated `[key_len u32 | key | val_len u32 | val]` records terminated by `EOF_MARKER (u32::MAX)`
- **Trailing Integrity Seal:** `crc32c (u32)` + `sha256_digest` verified against canonical SHA-256 of metadata + sorted `(key, value)` stream

`SnapshotMeta` records `snapshot_id`, `cluster_id`, `state_machine_version`, `last_included_index`, `last_included_term`, `persisted_applied_index`, `entry_count`, `sha256_digest`, `file_name`, and `byte_len`.

## Snapshot Creation & Log Reclamation

```mermaid
flowchart TD
    Policy["Compaction Policy Trigger\n(retained_entries >= limit OR retained_bytes >= limit)"] --> Barrier["Wait last_applied >= commit_index"]
    Barrier --> Gate["Acquire Engine CompactionGate -> ImmutableSnapshotView"]
    Gate --> Stream["Stream sorted Engine entries -> tmp QSNP + compute SHA-256"]
    Stream --> Verify["FSYNC tmp QSNP -> atomic rename -> update QRRM active_snapshot"]
    Verify --> Reclaim["Reclaim covered QRLG segments strictly <= last_included_index\n(keep 1 retained_prior_snapshot)"]
```

Required Raft log segments are **never** unlinked before the corresponding `.qsnap` file and updated `QRRM` manifest are durably synced on disk.

## Chunked `InstallSnapshot` RPC Flow

When a follower lags behind the leader's `first_retained_index` (covered history was already compacted), the leader streams bounded chunks (`MAX_SNAPSHOT_CHUNK_BYTES = 256 KiB`) rather than loading the snapshot into RAM:

1. Leader sends `RaftRpc::InstallSnapshot { term, leader_id, meta, offset, data, done }` cleanly using a persistent `PeerPool` worker queue (`sync_channel(64)`).
2. Follower verifies `term >= current_term`, `meta.validate()`, cluster identity, and rejects stale snapshots (`meta.last_included_index <= local_snapshot_or_applied_index`).
3. Follower stages chunks sequentially in `SnapshotInstallStaging`, ignores/handles duplicate chunk offsets idempotently, and verifies full `sha256_digest` upon `done == true`.
4. Upon valid digest verification, follower runs `Engine::install_snapshot_from_qsnap` (building an SSTable fallibly via `write_sstable_fallible` + atomic `QMAN` swap), advances `RaftNode::complete_snapshot_install`, and resumes normal `AppendEntries` replication seamlessly.

## Configurable Compaction Policies (`quorum-server`)

- `--raft-compact-entries` (default `10000`)
- `--raft-compact-bytes` (default `8388608` / `8 MiB`)
- `--max-segment-bytes` (default `16777216` / `16 MiB`)

Live compaction/install metrics exported at `/metrics`: `quorum_compactions_total`, `quorum_compaction_last_ms`, `quorum_compaction_last_snapshot_bytes`, `quorum_snapshots_installed_total`, `quorum_install_snapshot_last_ms`, `quorum_raft_first_index`.
