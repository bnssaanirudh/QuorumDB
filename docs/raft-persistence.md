# Segmented Append-Only Raft Persistence (`crates/quorum-core/src/raft_storage`)

Prior to v0.3.0, QuorumDB serialized the entire Raft log into a single checksummed `raft_state.json` file on every append (`64 MiB` cap, $O(N^2)$ write amplification on sequential appends). Track A replaced this with `SegmentedRaftStore`.

## Subsystem Architecture

```text
crates/quorum-core/src/raft_storage/
  mod.rs               # RaftLogStore trait & SegmentedRaftStore coordinator
  hard_state.rs        # QRHS v1 atomic hard state (term, voted_for)
  segment.rs           # QRLG v1 append-only segments + QRSD descriptor header
  record.rs            # Bounded CRC32C binary log entry frames
  manifest.rs          # QRRM v1 atomic manifest (segments, compacted boundary, snapshots)
  recovery.rs          # Startup scan, torn tail cleanup, failpoints
  migration.rs         # Explicit restartable v0.2.0 QRFT -> segmented migration
  snapshot.rs          # QSNP v1 streaming snapshot files
  disaster_recovery.rs # Offline cluster bootstrap from verified QSNP
```

## File Formats & Separation of Concerns

1. **Exclusive Lock (`RAFT.LOCK`)**: `DirLock::acquire_named(dir, "RAFT.LOCK")` prevents concurrent writers from modifying Raft persistence.
2. **Hard State (`raft_hard_state.bin`, `"QRHS"` v1)**:
   - Stores `current_term`, `voted_for`, and CRC32C checksum via atomic write-temp + `sync_all()` + `rename()` + `sync_dir()`.
   - Updated strictly before acknowledging votes or advancing terms, decoupled cleanly from bulk log payload writes.
3. **Append-Only Segments (`raft-seg-<id>.log`, `"QRSD"` descriptor + `"QRLG"` v1 records)**:
   - Each entry record encodes `[magic "QRLG" (4B) | version u16 | flags u16 | index u64 | term u64 | cmd_len u32 | cmd bytes | crc32c u32]` (`crates/quorum-core/src/raft_storage/record.rs`).
   - Configurable rotation threshold (`max_segment_bytes`, default `16 MiB` CLI / `ServerConfig`) prevents unbounded single-file growth.
   - Sparse in-memory index (`index_map: Vec<EntryLocation>`) tracks segment/offset locations without holding historical command bytes in RAM; historical slices are fetched on demand via bounded `read_range(start, max_entries, max_bytes)`.
   - Conflict suffix truncation uses crash-safe **replacement-segment construction** + atomic `QRRM` manifest publication rather than blind in-place truncation.
4. **Raft Manifest (`raft_manifest.bin`, `"QRRM"` v1)**:
   - Atomically publishes `format_version`, `cluster_id`, `first_retained_index`, `next_segment_id`, `segments`, `snapshot`, and `retained_prior_snapshot`.

## Crash-Recovery & Truncation State Diagram

```mermaid
stateDiagram-v2
    [*] --> AcquireLock: Open RAFT.LOCK
    AcquireLock --> CheckV020: Legacy raft_state.json present?
    CheckV020 --> MigrateQRFT: Yes & no QRRM manifest -> validate CRC & migrate -> .v020.bak
    CheckV020 --> LoadManifest: No -> load QRRM raft_manifest.bin
    MigrateQRFT --> LoadManifest
    LoadManifest --> VerifySegments: Scan QRSD headers & QRLG records
    VerifySegments --> TrimTail: Torn final record -> truncate tail cleanly & sync
    VerifySegments --> FailClosed: Interior CRC mismatch / bad header -> return Corruption error
    TrimTail --> Ready
    VerifySegments --> Ready: All segments valid
```

## Measured Write Amplification Improvement

Tested in `crates/quorum-core/tests/m4_raft_persistence.rs::write_amplification_measurement_before_and_after_segmented_store` across 300 sequential appends (`logical_B = 76,800`):

- **v0.2.0 `PersistentRaftState` (legacy JSON rewrite):** `47,801,937` bytes written (`622.42x` write amplification, ~`1.3 s` in `artifacts/persistence/raft_persistence_v030.json`)
- **v0.3.0 `SegmentedRaftStore`:** `86,400` bytes written (`1.125x` write amplification, `1.0 ms`)
- Logs exceeding the old `64 MiB` cap (`>68 MiB` verified in `large_log_exceeding_64_mib_remains_recoverable_and_bounded_in_memory`) recover cleanly without memory bloat.

## v0.2.0 Migration Path

On startup, if `raft_state.json` (`"QRFT"` v1) exists without `raft_manifest.bin`, `migration.rs` verifies the legacy CRC32C checksum, converts term/vote/entries into `QRHS` + `QRLG` segments + `QRRM` manifest cleanly, preserves `raft_state.json.v020.bak`, and refuses to silently reinterpret corrupt data. Interrupted migrations are restartable idempotently.
