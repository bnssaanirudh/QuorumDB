# QuorumDB Storage Engine (`quorum-core`)

QuorumDB implements a custom Log-Structured Merge-tree (LSM) storage engine inside `crates/quorum-core/src/` under `#![forbid(unsafe_code)]`, without wrapping RocksDB, SQLite, or any third-party embedded engine.

## Core Components

1. **Exclusive Directory Lock (`lock.rs`)**: Uses OS advisory file locking (`fs2`) on `LOCK` so two writers cannot mutate the same engine directory simultaneously.
2. **Write-Ahead Log (`wal.rs`, format `"QWAL"` v1)**:
   - Every committed single `put`, `delete`, or atomic multi-op `Batch` (`WAL_BATCH_OP_TAG`) is checksummed with **CRC32C** and flushed with `sync_all()` before visibility in the MemTable.
   - Startup recovery (`recover_wal_file`) validates magic/version and bounds (`MAX_KEY_BYTES = 4096`, `MAX_VALUE_BYTES = 1 MiB`) before allocating.
   - An incomplete trailing frame is truncated cleanly at EOF (`VerifyReport::truncated_tail_bytes`), while any interior frame corruption or header mismatch fails closed (`EngineError::Corruption`).
   - Any short write or `sync_all()` failure poisons the `Engine` instance immediately so unacknowledged writes cannot leak into reads.
3. **In-Memory MemTable (`memtable.rs`)**: An ordered `BTreeMap<Vec<u8>, MemValue>` storing latest `Value(bytes)` or `Tombstone` entries tagged with monotonically increasing `SequenceNumber` values.
4. **Immutable Sorted String Tables (`sstable.rs`, format `"QSST"` v1)**:
   - When `memtable` reaches `memtable_soft_limit_bytes` (or on `flush()`), sorted entries are written into `~4 KiB` data blocks, each protected by a trailing CRC32C checksum, followed by a sparse index block and a 44-byte CRC32C-checked footer.
   - `SstReader` caches its open file handle and validates block/index checksums lazily per read; `SstRangeIter` iterates range scans block-by-block without reading whole SSTables into RAM.
5. **Atomic Manifest (`manifest.rs`, format `"QMAN"` v1)**:
   - Tracks `checkpoint_sequence`, `active_wal_generation`, `next_sstable_id`, and `active_sstables` (sorted newest-to-oldest).
   - Updated atomically via write temp file -> `sync_all()` -> `rename()` -> `sync_dir()`.
6. **Streaming Compaction & Immutable Snapshot Gate (`engine.rs`)**:
   - `Engine::compact` executes a streaming k-way merge (`BinaryHeap`) across SSTables so compaction memory does not grow linearly with dataset size.
   - Tombstones are retained across intermediate merges and dropped only at bottommost compaction when no older tables remain beneath them, preventing deleted-key resurrection.
   - `CompactionGate` allows Raft snapshots and linearizable `SnapshotExport` calls to acquire an `ImmutableSnapshotView` pinned against concurrent SSTable deletion until streaming completes.

## On-Disk Engine Layout

```text
<data_dir>/
  LOCK                  # Exclusive Engine lock
  MANIFEST              # QMAN v1 atomic metadata
  wal-00000001.log      # Active append-only QWAL v1 WAL
  sst-00000001.sst      # Immutable sorted 4 KiB block SSTables (QSST v1)
  sst-00000002.sst
  tmp.*                 # Uncommitted temp files removed cleanly on recovery
```
