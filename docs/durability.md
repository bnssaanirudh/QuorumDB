# QuorumDB Phase 1 Durability & Crash-Ordering Model

## Platform Assumptions
- Target durability reference platform: **Linux filesystem** with POSIX `fsync(2)` (`File::sync_all`) and atomic same-filesystem `rename(2)` semantics.
- Single local process owns the directory via exclusive advisory `LOCK`.
- **Not claimed:** Protection against lying disk controllers, silent storage media bitrot beyond detection, network filesystems (NFS/SMB), or unverified Windows power-loss semantics. Process `SIGKILL` tests validate crash-recovery ordering, not physical power-loss hardware behavior.

## Write & Poisoning Semantics
1. Validate key (`1..=4096 B`) and value (`<= 1 MiB`) bounds.
2. Serialize WAL frame and write to `wal-<gen>.log`.
3. Call `sync_all()` on the WAL file (and sync parent directory upon new WAL file creation).
4. **Only after `sync_all()` succeeds**, apply `(key, seq, value/tombstone)` to the in-memory `MemTable` and acknowledge `Ok(())`.
5. If write or `sync_all()` fails, mark `Engine` **poisoned**, reject all further mutations with `EngineError::Poisoned`, and require `Engine::open()` recovery.

## Flush, WAL Rotation & Manifest Crash Ordering

```mermaid
sequenceDiagram
  participant E as Engine (Locked)
  participant W as WAL (gen N -> N+1)
  participant S as SSTable (tmp -> sst-id)
  participant M as MANIFEST (tmp -> MANIFEST)
  participant D as Parent Dir

  E->>S: Write tmp.sst + validate + sync_all()
  E->>S: rename(tmp.sst, sst-id.sst)
  E->>D: sync_all() on directory
  E->>W: Create wal-(N+1).log + sync_all() + dir sync
  Note over E,W: Old wal-N.log retained until MANIFEST is durable
  E->>M: Write tmp.manifest (checkpoint_seq, wal=N+1, sstables) + sync_all()
  E->>M: rename(tmp.manifest, MANIFEST)
  E->>D: sync_all() on directory
  Note over E,M: Crash before rename = old MANIFEST + wal-N intact
  Note over E,M: Crash after rename = new MANIFEST + sst-id + wal-(N+1) intact
  E->>W: Safely unlink covered wal-N.log / retired SSTables
```

## Phase 1 Test Matrix (`M0`–`M5`)

| Gate | Suite / Scenario | Verification Target |
|---|---|---|
| `M0` | `m0_compile_smoke` | Workspace build, API bounds, explicit `NotImplemented` |
| `M1` | WAL unit & boundary tests | Every byte tail truncation, interior bit-flip, bad magic/version, lock conflict, injectable short-write/sync failure |
| `M1` | Process kill + reference map | `BTreeMap` oracle parity across `SIGKILL` restarts |
| `M2` | SSTable & flush crash matrix | Overlapping tables, tombstones, range scans, corrupt index/missing table, crash at every sync/rename step |
| `M3` | Compaction & crash lab | Manual full compaction, failpoints, `>= 1,000` seeded random histories + `>= 10` subprocess kills per crash boundary |
| `M4` | CLI & real-data verification | `quorum` CLI commands, SEC EDGAR (`<= 1,000` metadata records), bounded Twitter cache-trace replay |
| `M5` | Benchmarks & clean-clone CI | Same-hardware benchmark suite, RocksDB adapter (if available), dependency audit, tagged release archive |
