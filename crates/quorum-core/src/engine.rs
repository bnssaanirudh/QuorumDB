use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet};
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};

use crate::error::{EngineError, Result};
use crate::lock::DirLock;
use crate::manifest::{
    load_manifest_if_exists, publish_manifest_with_hook, ManifestData, ManifestTableRef,
    MANIFEST_FILE_NAME,
};
use crate::memtable::{MemTable, MemValue};
use crate::sstable::{
    sst_file_name, write_sstable, write_sstable_fallible, SstEntry, SstReader, MAX_BLOCK_BYTES,
};
use crate::types::{
    validate_key, validate_options, validate_value, EngineOptions, EngineStats, KeyValue,
    SequenceNumber, VerifyReport, WriteOp, MAX_SCAN_LIMIT,
};
use crate::wal::{
    encode_frame, list_wal_files, recover_wal_file, sync_dir, wal_file_name, RealWalFile, WalOp,
    WalRecord, WalSink,
};

/// Named test-only crash/error injection boundaries covering WAL, flush, manifest,
/// rotation, compaction, and old-file retirement (Section 5 M2/M3).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failpoint {
    WalAppend,
    WalSync,
    TempTableWrite,
    TempTableSync,
    TableRename,
    TableDirSync,
    WalRotation,
    ManifestWrite,
    ManifestRename,
    ManifestDirSync,
    OldFileDeletion,
}

impl Failpoint {
    pub const ALL: [Self; 11] = [
        Self::WalAppend,
        Self::WalSync,
        Self::TempTableWrite,
        Self::TempTableSync,
        Self::TableRename,
        Self::TableDirSync,
        Self::WalRotation,
        Self::ManifestWrite,
        Self::ManifestRename,
        Self::ManifestDirSync,
        Self::OldFileDeletion,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::WalAppend => "WalAppend",
            Self::WalSync => "WalSync",
            Self::TempTableWrite => "TempTableWrite",
            Self::TempTableSync => "TempTableSync",
            Self::TableRename => "TableRename",
            Self::TableDirSync => "TableDirSync",
            Self::WalRotation => "WalRotation",
            Self::ManifestWrite => "ManifestWrite",
            Self::ManifestRename => "ManifestRename",
            Self::ManifestDirSync => "ManifestDirSync",
            Self::OldFileDeletion => "OldFileDeletion",
        }
    }
}

/// Legacy M2 alias kept for test compatibility.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushFailpoint {
    AfterTempSstWriteBeforeRename,
    AfterSstRenameBeforeDirSync,
    AfterSstDirSyncBeforeNewWal,
    AfterNewWalCreateBeforeManifest,
    AfterManifestPublishBeforeOldWalDelete,
}

pub type FailpointHook = Arc<dyn Fn(Failpoint) -> Result<()> + Send + Sync>;

struct EngineInner {
    dir: PathBuf,
    options: EngineOptions,
    _lock: DirLock,
    manifest: ManifestData,
    manifest_exists: bool,
    sstables: Vec<SstReader>,
    wal: Box<dyn WalSink>,
    wal_generation: u64,
    wal_bytes: u64,
    wal_path: PathBuf,
    last_sequence: SequenceNumber,
    truncated_tail_bytes_on_open: u64,
    memtable: MemTable,
    poisoned: bool,
    failpoint_hook: Option<FailpointHook>,
}

impl std::fmt::Debug for EngineInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineInner")
            .field("dir", &self.dir)
            .field("wal_generation", &self.wal_generation)
            .field("wal_bytes", &self.wal_bytes)
            .field("last_sequence", &self.last_sequence)
            .field("sstable_count", &self.sstables.len())
            .field("poisoned", &self.poisoned)
            .finish()
    }
}

#[derive(Debug, Default)]
struct CompactionGate {
    state: Mutex<(bool, bool)>, // (compact_active, snapshot_active)
    cv: Condvar,
}

impl CompactionGate {
    fn lock_compaction(&self) -> CompactionGateGuard<'_> {
        let mut g = self.state.lock().expect("compaction gate lock");
        while g.0 || g.1 {
            g = self.cv.wait(g).expect("compaction gate lock");
        }
        g.0 = true;
        CompactionGateGuard {
            gate: self,
            is_snapshot: false,
        }
    }

    fn lock_snapshot_owned(gate: Arc<Self>) -> SnapshotGateGuard {
        let mut g = gate.state.lock().expect("compaction gate lock");
        while g.0 {
            g = gate.cv.wait(g).expect("compaction gate lock");
        }
        g.1 = true;
        drop(g);
        SnapshotGateGuard { gate }
    }
}

#[derive(Debug)]
struct CompactionGateGuard<'a> {
    gate: &'a CompactionGate,
    is_snapshot: bool,
}

impl Drop for CompactionGateGuard<'_> {
    fn drop(&mut self) {
        let mut g = self.gate.state.lock().expect("compaction gate lock");
        if self.is_snapshot {
            g.1 = false;
        } else {
            g.0 = false;
        }
        self.gate.cv.notify_all();
    }
}

#[derive(Debug)]
struct SnapshotGateGuard {
    gate: Arc<CompactionGate>,
}

impl Drop for SnapshotGateGuard {
    fn drop(&mut self) {
        let mut g = self.gate.state.lock().expect("compaction gate lock");
        g.1 = false;
        self.gate.cv.notify_all();
    }
}

/// Point-in-time immutable SSTable snapshot view pinning compaction until streaming completes.
#[derive(Debug)]
pub struct ImmutableSnapshotView {
    _gate_guard: SnapshotGateGuard,
    captured_seq: SequenceNumber,
    sst_refs: Vec<(u64, PathBuf)>,
}

impl ImmutableSnapshotView {
    pub fn captured_seq(&self) -> SequenceNumber {
        self.captured_seq
    }

    pub fn stream_entries<F>(&self, chunk_size: usize, mut on_batch: F) -> Result<()>
    where
        F: FnMut(&[(Vec<u8>, Vec<u8>)]) -> Result<()>,
    {
        let mut readers = Vec::with_capacity(self.sst_refs.len());
        for (id, path) in &self.sst_refs {
            readers.push(SstReader::open(*id, path)?);
        }
        let iters: Vec<Box<dyn Iterator<Item = Result<SstEntry>> + '_>> = readers
            .iter()
            .map(|r| {
                Box::new(r.iter_range(b"", None)) as Box<dyn Iterator<Item = Result<SstEntry>> + '_>
            })
            .collect();
        let merge = StreamingMergeIter::new(iters)?;
        let cap = chunk_size.max(1);
        let mut batch = Vec::with_capacity(cap);
        for item in merge {
            let (key, val) = item?;
            if let MemValue::Put { value, .. } = val {
                batch.push((key, value));
                if batch.len() >= cap {
                    on_batch(&batch)?;
                    batch.clear();
                }
            }
        }
        if !batch.is_empty() {
            on_batch(&batch)?;
        }
        Ok(())
    }
}

/// Thread-safe serialized handle to a single-node QuorumDB directory.
#[derive(Debug)]
pub struct Engine {
    compaction_gate: Arc<CompactionGate>,
    inner: Mutex<EngineInner>,
}

impl Engine {
    /// Open or initialize a database directory under an exclusive advisory lock.
    ///
    /// Loads `MANIFEST` (if present), validates and opens all active SSTables,
    /// replays covered/active WAL records above `checkpoint_sequence`, truncates
    /// any incomplete trailing WAL frame under lock, and cleans empty orphan WALs.
    pub fn open(path: impl AsRef<Path>, options: EngineOptions) -> Result<Self> {
        validate_options(&options, MAX_BLOCK_BYTES)?;
        let dir = path.as_ref().to_path_buf();
        if !dir.exists() {
            if !options.create_if_missing {
                return Err(EngineError::Io {
                    op: "open missing database directory",
                    source: std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!("database directory does not exist: {}", dir.display()),
                    ),
                });
            }
            std::fs::create_dir_all(&dir).map_err(|source| EngineError::Io {
                op: "create database directory",
                source,
            })?;
            sync_dir(&dir)?;
            if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
                let _ = sync_dir(parent);
            }
        } else if !options.create_if_missing {
            let has_manifest = dir.join(MANIFEST_FILE_NAME).exists();
            let has_wal = !list_wal_files(&dir)?.is_empty();
            if !has_manifest && !has_wal {
                return Err(EngineError::Io {
                    op: "open uninitialized directory with create_if_missing=false",
                    source: std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!("no MANIFEST or WAL in {}", dir.display()),
                    ),
                });
            }
        }

        let lock = DirLock::acquire(&dir)?;

        let loaded_manifest = load_manifest_if_exists(&dir)?;
        let manifest_exists = loaded_manifest.is_some();
        let manifest = loaded_manifest.unwrap_or_default();

        let mut sstables = Vec::with_capacity(manifest.active_sstables.len());
        for tbl_ref in &manifest.active_sstables {
            let sst_path = dir.join(sst_file_name(tbl_ref.id));
            let reader = SstReader::open(tbl_ref.id, &sst_path)?;
            if reader.min_seq() != tbl_ref.min_seq
                || reader.max_seq() != tbl_ref.max_seq
                || reader.file_bytes() != tbl_ref.file_bytes
            {
                return Err(EngineError::Corruption {
                    file: sst_file_name(tbl_ref.id),
                    offset: 0,
                    detail: format!(
                        "manifest metadata (seq {}..={}, {} B) disagrees with SSTable (seq {}..={}, {} B)",
                        tbl_ref.min_seq,
                        tbl_ref.max_seq,
                        tbl_ref.file_bytes,
                        reader.min_seq(),
                        reader.max_seq(),
                        reader.file_bytes()
                    ),
                });
            }
            sstables.push(reader);
        }

        let wal_files = list_wal_files(&dir)?;
        let mut memtable = MemTable::new();
        let mut last_sequence = manifest.checkpoint_sequence;
        let mut wal_bytes = 0u64;
        let mut truncated_tail_bytes = 0u64;

        let active_gen = manifest.active_wal_generation;
        let active_wal_path = dir.join(wal_file_name(active_gen));

        let mut active_wal_exists = false;
        let mut extra_wals = Vec::new();
        for (gen_id, path) in wal_files {
            if gen_id < active_gen {
                continue;
            }
            if gen_id == active_gen {
                active_wal_exists = true;
            } else {
                extra_wals.push((gen_id, path));
            }
        }

        if !active_wal_exists {
            if manifest_exists || !options.create_if_missing {
                return Err(EngineError::Io {
                    op: "open active WAL referenced by state",
                    source: std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!("missing active WAL {}", active_wal_path.display()),
                    ),
                });
            }
            create_empty_wal(&dir, &active_wal_path)?;
        } else {
            let decoded = recover_wal_file(&active_wal_path, true)?;
            truncated_tail_bytes += decoded.truncated_tail_bytes;
            if decoded.truncated_tail_bytes > 0 {
                tracing::warn!(
                    file = %active_wal_path.display(),
                    truncated_bytes = decoded.truncated_tail_bytes,
                    "truncated incomplete trailing WAL frame during recovery"
                );
            }
            for rec in decoded.records {
                if rec.sequence <= manifest.checkpoint_sequence {
                    return Err(EngineError::Corruption {
                        file: wal_file_name(active_gen),
                        offset: 0,
                        detail: format!(
                            "active WAL sequence {} <= manifest checkpoint_sequence {}",
                            rec.sequence, manifest.checkpoint_sequence
                        ),
                    });
                }
                if rec.sequence <= last_sequence {
                    return Err(EngineError::Corruption {
                        file: wal_file_name(active_gen),
                        offset: 0,
                        detail: format!(
                            "WAL sequence {} not strictly greater than {}",
                            rec.sequence, last_sequence
                        ),
                    });
                }
                last_sequence = rec.sequence;
                apply_wal_op(&mut memtable, rec.sequence, rec.op);
            }
            wal_bytes = decoded.valid_bytes;
        }

        // Remove any 0-byte newer WAL left behind by a crash before MANIFEST rename.
        for (gen_id, path) in extra_wals {
            let decoded = recover_wal_file(&path, true)?;
            if decoded.records.is_empty() && decoded.valid_bytes == 0 {
                let _ = std::fs::remove_file(&path);
            } else {
                return Err(EngineError::Corruption {
                    file: wal_file_name(gen_id),
                    offset: 0,
                    detail:
                        "unexpected non-empty WAL generation above manifest active_wal_generation"
                            .to_string(),
                });
            }
        }

        let wal = Box::new(RealWalFile::open_append(&active_wal_path)?);
        Ok(Self {
            compaction_gate: Arc::new(CompactionGate::default()),
            inner: Mutex::new(EngineInner {
                dir,
                options,
                _lock: lock,
                manifest,
                manifest_exists,
                sstables,
                wal,
                wal_generation: active_gen,
                wal_bytes,
                wal_path: active_wal_path,
                last_sequence,
                truncated_tail_bytes_on_open: truncated_tail_bytes,
                memtable,
                poisoned: false,
                failpoint_hook: None,
            }),
        })
    }

    #[cfg(test)]
    pub(crate) fn open_with_wal_sink_for_test(
        path: impl AsRef<Path>,
        options: EngineOptions,
        wal: Box<dyn WalSink>,
    ) -> Result<Self> {
        let mut engine = Self::open(path, options)?;
        engine
            .inner
            .get_mut()
            .expect("fresh mutex cannot be poisoned")
            .wal = wal;
        Ok(engine)
    }

    /// Install a test-only failpoint hook for deterministic fault or crash-boundary testing.
    #[doc(hidden)]
    pub fn set_failpoint_hook_for_test(&self, hook: Option<FailpointHook>) -> Result<()> {
        let mut guard = self.lock_unpoisoned()?;
        guard.failpoint_hook = hook;
        Ok(())
    }

    /// Persist a key-value pair via WAL append + `sync_all` before updating memory.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        validate_key(key)?;
        validate_value(value)?;
        self.apply_mutation(WalOp::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        })
        .map(|_| ())
    }

    /// Read the newest visible value across memtable and SSTables (newest to oldest).
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        validate_key(key)?;
        let guard = self.lock_unpoisoned()?;

        if let Some(entry) = guard.memtable.get(key) {
            return Ok(match entry {
                MemValue::Put { value, .. } => Some(value.clone()),
                MemValue::Delete { .. } => None,
            });
        }

        for sst in guard.sstables.iter().rev() {
            if let Some(entry) = sst.get(key)? {
                return Ok(match entry {
                    MemValue::Put { value, .. } => Some(value),
                    MemValue::Delete { .. } => None,
                });
            }
        }

        Ok(None)
    }

    /// Persist a tombstone record via WAL append + `sync_all` before updating memory.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        validate_key(key)?;
        self.apply_mutation(WalOp::Delete { key: key.to_vec() })
            .map(|_| ())
    }

    /// Persist a deterministic atomic batch of writes/deletes in a single WAL record (Phase 2B).
    pub fn apply_batch(&self, ops: Vec<WriteOp>) -> Result<SequenceNumber> {
        self.apply_mutation(WalOp::Batch(ops))
    }

    /// Bounded lexicographic range scan over `[start_inclusive, end_exclusive)`.
    pub fn scan(
        &self,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<KeyValue>> {
        if !start_inclusive.is_empty() {
            validate_key(start_inclusive)?;
        }
        self.scan_inner(Some(start_inclusive), false, end_exclusive, limit)
    }

    /// Paginated range scan strictly after `after_exclusive` within `[.., end_exclusive)`.
    pub fn scan_after(
        &self,
        after_exclusive: Option<&[u8]>,
        end_exclusive: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<KeyValue>> {
        if let Some(after) = after_exclusive {
            validate_key(after)?;
        }
        self.scan_inner(after_exclusive, true, end_exclusive, limit)
    }

    fn scan_inner(
        &self,
        lower: Option<&[u8]>,
        strictly_after: bool,
        end_exclusive: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<KeyValue>> {
        let start_inclusive = lower.unwrap_or(b"");
        if let Some(end) = end_exclusive {
            validate_key(end)?;
            if !start_inclusive.is_empty() && start_inclusive >= end {
                return Ok(Vec::new());
            }
        }
        if limit == 0 || limit > MAX_SCAN_LIMIT {
            return Err(EngineError::InvalidInput(format!(
                "scan limit {limit} must be in 1..={MAX_SCAN_LIMIT}"
            )));
        }

        let guard = self.lock_unpoisoned()?;
        let mut iters: Vec<Box<dyn Iterator<Item = Result<SstEntry>> + '_>> =
            Vec::with_capacity(1 + guard.sstables.len());

        let mem_iter = guard
            .memtable
            .iter()
            .filter(move |(k, _)| {
                let lb_ok = if strictly_after {
                    lower.is_none_or(|a| k.as_slice() > a)
                } else {
                    k.as_slice() >= start_inclusive
                };
                lb_ok && end_exclusive.is_none_or(|end| k.as_slice() < end)
            })
            .map(|(k, v)| {
                Ok(SstEntry {
                    key: k.clone(),
                    value: v.clone(),
                })
            });
        iters.push(Box::new(mem_iter));

        for sst in &guard.sstables {
            iters.push(Box::new(sst.iter_range(start_inclusive, end_exclusive)));
        }

        let merge = StreamingMergeIter::new(iters)?;
        let mut out = Vec::with_capacity(limit.min(1024));
        for item in merge {
            let (key, val) = item?;
            if strictly_after {
                if let Some(a) = lower {
                    if key.as_slice() <= a {
                        continue;
                    }
                }
            }
            if let MemValue::Put { value, .. } = val {
                out.push(KeyValue { key, value });
                if out.len() >= limit {
                    break;
                }
            }
        }
        Ok(out)
    }

    /// Flush memtable cleanly inside compaction gate and capture immutable SSTable handles
    /// for coherent, lock-free streaming snapshot creation without holding the write lock.
    pub fn capture_immutable_snapshot_view(&self) -> Result<ImmutableSnapshotView> {
        let gate_guard = CompactionGate::lock_snapshot_owned(Arc::clone(&self.compaction_gate));

        let (captured_seq, sst_refs): (SequenceNumber, Vec<(u64, PathBuf)>) = {
            let mut guard = self.lock_unpoisoned()?;
            if !guard.memtable.is_empty() {
                Self::flush_guard(&mut guard, None)?;
            }
            let seq = guard.last_sequence;
            let refs = guard
                .sstables
                .iter()
                .map(|s| (s.id(), guard.dir.join(sst_file_name(s.id()))))
                .collect();
            (seq, refs)
        };

        Ok(ImmutableSnapshotView {
            _gate_guard: gate_guard,
            captured_seq,
            sst_refs,
        })
    }

    /// Flush live memtable cleanly, capture immutable SSTables at a coherent checkpoint sequence,
    /// and stream sorted `(key, value)` entries in bounded batches without holding the write lock.
    pub fn stream_consistent_entries<F>(
        &self,
        chunk_size: usize,
        on_batch: F,
    ) -> Result<SequenceNumber>
    where
        F: FnMut(&[(Vec<u8>, Vec<u8>)]) -> Result<()>,
    {
        let view = self.capture_immutable_snapshot_view()?;
        let seq = view.captured_seq();
        view.stream_entries(chunk_size, on_batch)?;
        Ok(seq)
    }

    /// Atomically replace local LSM storage contents with a verified `QSNP` snapshot file.
    pub fn install_snapshot_from_qsnap(
        &self,
        snap_path: &Path,
    ) -> Result<(crate::raft_storage::snapshot::SnapshotMeta, SequenceNumber)> {
        use crate::raft_storage::snapshot::SnapshotEntryIter;

        let _compaction_guard = self.compaction_gate.lock_compaction();
        let mut guard = self.lock_unpoisoned()?;

        let assign_seq = guard.last_sequence.saturating_add(1).max(1);
        let (snap_meta, entry_iter) = SnapshotEntryIter::open_verified(snap_path, assign_seq)?;

        let new_sst_id = guard.manifest.next_sstable_id;
        let new_wal_gen = guard
            .wal_generation
            .checked_add(1)
            .ok_or_else(|| EngineError::InvalidInput("WAL generation overflow".to_string()))?;

        let (active_sstables, new_readers, next_sst_id) = if snap_meta.entry_count > 0 {
            let tmp_sst_path = guard.dir.join(format!("tmp.sst.{new_sst_id:08}"));
            let final_sst_path = guard.dir.join(sst_file_name(new_sst_id));
            let _ = std::fs::remove_file(&tmp_sst_path);
            let meta = write_sstable_fallible(
                &tmp_sst_path,
                new_sst_id,
                entry_iter,
                guard.options.sstable_block_bytes,
            )
            .inspect_err(|_| {
                let _ = std::fs::remove_file(&tmp_sst_path);
            })?;
            std::fs::rename(&tmp_sst_path, &final_sst_path).map_err(|source| EngineError::Io {
                op: "rename installed snapshot SSTable",
                source,
            })?;
            sync_dir(&guard.dir)?;
            let reader = SstReader::open(new_sst_id, &final_sst_path)?;
            (
                vec![ManifestTableRef {
                    id: meta.id,
                    min_seq: meta.min_seq,
                    max_seq: meta.max_seq,
                    entry_count: meta.entry_count,
                    file_bytes: meta.file_bytes,
                }],
                vec![reader],
                new_sst_id + 1,
            )
        } else {
            (Vec::new(), Vec::new(), new_sst_id)
        };

        let new_wal_path = guard.dir.join(wal_file_name(new_wal_gen));
        create_empty_wal(&guard.dir, &new_wal_path)?;
        let new_wal = RealWalFile::open_append(&new_wal_path)?;

        let new_manifest = ManifestData {
            checkpoint_sequence: assign_seq,
            active_wal_generation: new_wal_gen,
            next_sstable_id: next_sst_id,
            active_sstables,
        };
        publish_manifest_with_hooks(&mut guard, &new_manifest)?;

        let old_sst_paths: Vec<PathBuf> = guard
            .sstables
            .iter()
            .map(|s| guard.dir.join(sst_file_name(s.id())))
            .collect();
        let old_wal_path = guard.wal_path.clone();

        guard.manifest = new_manifest;
        guard.manifest_exists = true;
        guard.sstables = new_readers;
        guard.wal = Box::new(new_wal);
        guard.wal_generation = new_wal_gen;
        guard.wal_path = new_wal_path;
        guard.wal_bytes = 0;
        guard.last_sequence = assign_seq;
        guard.truncated_tail_bytes_on_open = 0;
        guard.memtable.clear();

        for p in old_sst_paths {
            let _ = std::fs::remove_file(p);
        }
        let _ = std::fs::remove_file(old_wal_path);
        let _ = sync_dir(&guard.dir);
        Ok((snap_meta, assign_seq))
    }

    /// Freeze memtable, write immutable SSTable, rotate WAL, and publish `MANIFEST` durably.
    pub fn flush(&self) -> Result<()> {
        self.flush_internal(None)
    }

    /// Legacy M2 test helper mapping `FlushFailpoint` onto unified `Failpoint` hooks.
    #[doc(hidden)]
    pub fn flush_with_failpoint_for_test(&self, failpoint: FlushFailpoint) -> Result<()> {
        self.flush_internal(Some(failpoint))
    }

    fn flush_internal(&self, legacy_fp: Option<FlushFailpoint>) -> Result<()> {
        let mut guard = self.lock_unpoisoned()?;
        Self::flush_guard(&mut guard, legacy_fp)
    }

    fn flush_guard(guard: &mut EngineInner, legacy_fp: Option<FlushFailpoint>) -> Result<()> {
        if guard.memtable.is_empty() {
            return Ok(());
        }

        let new_sst_id = guard.manifest.next_sstable_id;
        let new_wal_gen = guard.wal_generation.checked_add(1).ok_or_else(|| {
            EngineError::InvalidInput("WAL generation overflow at u64::MAX".to_string())
        })?;

        let tmp_sst_path = guard.dir.join(format!("tmp.sst.{new_sst_id:08}"));
        let final_sst_path = guard.dir.join(sst_file_name(new_sst_id));
        let _ = std::fs::remove_file(&tmp_sst_path);

        fire_hook(guard, Failpoint::TempTableWrite)?;
        let meta = match write_sstable(
            &tmp_sst_path,
            new_sst_id,
            guard.memtable.iter(),
            guard.options.sstable_block_bytes,
        ) {
            Ok(meta) => meta,
            Err(err) => {
                guard.poisoned = true;
                return Err(err);
            }
        };

        fire_hook(guard, Failpoint::TempTableSync)?;
        if legacy_fp == Some(FlushFailpoint::AfterTempSstWriteBeforeRename) {
            return poison_failpoint(guard, "AfterTempSstWriteBeforeRename");
        }

        fire_hook(guard, Failpoint::TableRename)?;
        if let Err(source) = std::fs::rename(&tmp_sst_path, &final_sst_path) {
            guard.poisoned = true;
            return Err(EngineError::Io {
                op: "rename temp SSTable",
                source,
            });
        }

        if legacy_fp == Some(FlushFailpoint::AfterSstRenameBeforeDirSync) {
            return poison_failpoint(guard, "AfterSstRenameBeforeDirSync");
        }

        fire_hook(guard, Failpoint::TableDirSync)?;
        if let Err(err) = sync_dir(&guard.dir) {
            guard.poisoned = true;
            return Err(err);
        }

        if legacy_fp == Some(FlushFailpoint::AfterSstDirSyncBeforeNewWal) {
            return poison_failpoint(guard, "AfterSstDirSyncBeforeNewWal");
        }

        fire_hook(guard, Failpoint::WalRotation)?;
        let new_wal_path = guard.dir.join(wal_file_name(new_wal_gen));
        if let Err(err) = create_empty_wal(&guard.dir, &new_wal_path) {
            guard.poisoned = true;
            return Err(err);
        }

        if legacy_fp == Some(FlushFailpoint::AfterNewWalCreateBeforeManifest) {
            return poison_failpoint(guard, "AfterNewWalCreateBeforeManifest");
        }

        let mut new_manifest = guard.manifest.clone();
        new_manifest.checkpoint_sequence = guard.last_sequence;
        new_manifest.active_wal_generation = new_wal_gen;
        new_manifest.next_sstable_id = new_sst_id.checked_add(1).ok_or_else(|| {
            EngineError::InvalidInput("SSTable ID overflow at u64::MAX".to_string())
        })?;
        new_manifest.active_sstables.push(ManifestTableRef {
            id: meta.id,
            min_seq: meta.min_seq,
            max_seq: meta.max_seq,
            entry_count: meta.entry_count,
            file_bytes: meta.file_bytes,
        });

        // Open and validate the newly written SSTable and WAL before publishing MANIFEST.
        let reader = match SstReader::open(new_sst_id, &final_sst_path) {
            Ok(r) => r,
            Err(err) => {
                guard.poisoned = true;
                return Err(err);
            }
        };
        let new_wal = match RealWalFile::open_append(&new_wal_path) {
            Ok(w) => w,
            Err(err) => {
                guard.poisoned = true;
                return Err(err);
            }
        };

        publish_manifest_with_hooks(guard, &new_manifest)?;

        let old_wal_path = guard.wal_path.clone();
        guard.manifest = new_manifest;
        guard.manifest_exists = true;
        guard.sstables.push(reader);
        guard.wal = Box::new(new_wal);
        guard.wal_generation = new_wal_gen;
        guard.wal_path = new_wal_path;
        guard.wal_bytes = 0;
        guard.truncated_tail_bytes_on_open = 0;
        guard.memtable.clear();

        fire_hook(guard, Failpoint::OldFileDeletion)?;
        if legacy_fp == Some(FlushFailpoint::AfterManifestPublishBeforeOldWalDelete) {
            return poison_failpoint(guard, "AfterManifestPublishBeforeOldWalDelete");
        }

        let _ = std::fs::remove_file(&old_wal_path);
        let _ = sync_dir(&guard.dir);
        Ok(())
    }

    /// Manually merge all active SSTables into one sorted SSTable, keeping newest sequence
    /// per key and preserving tombstones by default (Section 3 & 5 M3).
    pub fn compact(&self) -> Result<()> {
        let _compaction_guard = self.compaction_gate.lock_compaction();
        let mut guard = self.lock_unpoisoned()?;
        if guard.sstables.len() < 2 {
            return Ok(());
        }

        let new_sst_id = guard.manifest.next_sstable_id;
        let tmp_sst_path = guard.dir.join(format!("tmp.sst.{new_sst_id:08}"));
        let final_sst_path = guard.dir.join(sst_file_name(new_sst_id));
        let _ = std::fs::remove_file(&tmp_sst_path);

        fire_hook(&mut guard, Failpoint::TempTableWrite)?;
        // Stream sorted entries across all active SSTables without buffering the full DB in RAM,
        // keeping highest sequence per key and preserving tombstones by default.
        let meta_res = {
            let iters: Vec<Box<dyn Iterator<Item = Result<SstEntry>> + '_>> = guard
                .sstables
                .iter()
                .map(|sst| {
                    Box::new(sst.iter_range(b"", None))
                        as Box<dyn Iterator<Item = Result<SstEntry>> + '_>
                })
                .collect();
            StreamingMergeIter::new(iters).and_then(|merge| {
                write_sstable_fallible(
                    &tmp_sst_path,
                    new_sst_id,
                    merge,
                    guard.options.sstable_block_bytes,
                )
            })
        };
        let meta = match meta_res {
            Ok(meta) => meta,
            Err(err) => {
                guard.poisoned = true;
                return Err(err);
            }
        };

        fire_hook(&mut guard, Failpoint::TempTableSync)?;

        fire_hook(&mut guard, Failpoint::TableRename)?;
        if let Err(source) = std::fs::rename(&tmp_sst_path, &final_sst_path) {
            guard.poisoned = true;
            return Err(EngineError::Io {
                op: "rename compacted SSTable",
                source,
            });
        }

        fire_hook(&mut guard, Failpoint::TableDirSync)?;
        if let Err(err) = sync_dir(&guard.dir) {
            guard.poisoned = true;
            return Err(err);
        }

        let mut new_manifest = guard.manifest.clone();
        new_manifest.next_sstable_id = new_sst_id.checked_add(1).ok_or_else(|| {
            EngineError::InvalidInput("SSTable ID overflow at u64::MAX".to_string())
        })?;
        new_manifest.active_sstables = vec![ManifestTableRef {
            id: meta.id,
            min_seq: meta.min_seq,
            max_seq: meta.max_seq,
            entry_count: meta.entry_count,
            file_bytes: meta.file_bytes,
        }];

        // Open and validate the compacted SSTable before publishing MANIFEST.
        let reader = match SstReader::open(new_sst_id, &final_sst_path) {
            Ok(r) => r,
            Err(err) => {
                guard.poisoned = true;
                return Err(err);
            }
        };

        publish_manifest_with_hooks(&mut guard, &new_manifest)?;

        let old_sst_paths: Vec<PathBuf> = guard
            .sstables
            .iter()
            .map(|s| guard.dir.join(sst_file_name(s.id())))
            .collect();

        guard.manifest = new_manifest;
        guard.manifest_exists = true;
        guard.sstables = vec![reader];

        fire_hook(&mut guard, Failpoint::OldFileDeletion)?;
        for old_path in old_sst_paths {
            let _ = std::fs::remove_file(old_path);
        }
        let _ = sync_dir(&guard.dir);
        Ok(())
    }

    /// Return current engine statistics.
    pub fn stats(&self) -> Result<EngineStats> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| EngineError::Poisoned("engine mutex poisoned".to_string()))?;
        let sstable_bytes: u64 = guard.sstables.iter().map(SstReader::file_bytes).sum();
        Ok(EngineStats {
            last_sequence: guard.last_sequence,
            checkpoint_sequence: guard.manifest.checkpoint_sequence,
            memtable_entries: guard.memtable.len(),
            memtable_bytes: guard.memtable.approx_bytes(),
            sstable_count: guard.sstables.len(),
            wal_generation: guard.wal_generation,
            wal_bytes: guard.wal_bytes,
            sstable_bytes,
            poisoned: guard.poisoned,
        })
    }

    /// Verify manifest, active WAL, and all referenced SSTables without mutating committed data.
    pub fn verify(&self) -> Result<VerifyReport> {
        let guard = self.lock_unpoisoned()?;

        let on_disk_manifest = load_manifest_if_exists(&guard.dir)?;
        if guard.manifest_exists && on_disk_manifest.as_ref() != Some(&guard.manifest) {
            return Err(EngineError::Corruption {
                file: MANIFEST_FILE_NAME.to_string(),
                offset: 0,
                detail: "on-disk MANIFEST does not match active engine state".to_string(),
            });
        }

        let decoded = recover_wal_file(&guard.wal_path, false)?;
        for (idx, sst) in guard.sstables.iter().enumerate() {
            let count = sst.verify_all_blocks()?;
            if let Some(tbl_ref) = guard.manifest.active_sstables.get(idx) {
                if count != tbl_ref.entry_count {
                    return Err(EngineError::Corruption {
                        file: sst_file_name(sst.id()),
                        offset: 0,
                        detail: format!(
                            "SSTable entry count {count} disagrees with manifest {}",
                            tbl_ref.entry_count
                        ),
                    });
                }
            }
        }

        let referenced_ssts: HashSet<String> = guard
            .sstables
            .iter()
            .map(|s| sst_file_name(s.id()))
            .collect();
        let active_wal_name = wal_file_name(guard.wal_generation);
        let orphan_files = find_orphan_files(&guard.dir, &referenced_ssts, &active_wal_name)?;

        Ok(VerifyReport {
            ok: decoded.truncated_tail_bytes == 0,
            manifest_version: if guard.manifest_exists { 1 } else { 0 },
            wal_records_checked: decoded.records.len() as u64,
            sstables_checked: guard.sstables.len(),
            truncated_tail_bytes: guard
                .truncated_tail_bytes_on_open
                .saturating_add(decoded.truncated_tail_bytes),
            orphan_files,
        })
    }

    /// Close handle and release directory lock; not a substitute for per-write WAL durability.
    pub fn close(self) -> Result<()> {
        Ok(())
    }

    fn apply_mutation(&self, op: WalOp) -> Result<SequenceNumber> {
        let mut guard = self.lock_unpoisoned()?;
        let next_seq = guard.last_sequence.checked_add(1).ok_or_else(|| {
            EngineError::InvalidInput("sequence number overflow at u64::MAX".to_string())
        })?;

        let record = WalRecord {
            sequence: next_seq,
            op,
        };
        let frame = encode_frame(&record)?;

        fire_hook(&mut guard, Failpoint::WalAppend)?;
        if let Err(source) = guard.wal.write_all_bytes(&frame) {
            guard.poisoned = true;
            return Err(EngineError::Io {
                op: "write WAL frame",
                source,
            });
        }

        fire_hook(&mut guard, Failpoint::WalSync)?;
        if let Err(source) = guard.wal.sync_all_data() {
            guard.poisoned = true;
            return Err(EngineError::Io {
                op: "sync WAL frame",
                source,
            });
        }

        guard.last_sequence = next_seq;
        guard.wal_bytes = guard.wal_bytes.saturating_add(frame.len() as u64);
        apply_wal_op(&mut guard.memtable, next_seq, record.op);
        Ok(next_seq)
    }

    fn lock_unpoisoned(&self) -> Result<std::sync::MutexGuard<'_, EngineInner>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| EngineError::Poisoned("engine mutex poisoned".to_string()))?;
        if guard.poisoned {
            return Err(EngineError::Poisoned(
                "prior append or sync failure invalidated this handle; reopen to recover"
                    .to_string(),
            ));
        }
        Ok(guard)
    }
}

fn fire_hook(guard: &mut EngineInner, fp: Failpoint) -> Result<()> {
    if let Some(hook) = guard.failpoint_hook.clone() {
        if let Err(err) = hook(fp) {
            guard.poisoned = true;
            return Err(err);
        }
    }
    Ok(())
}

fn poison_failpoint(guard: &mut EngineInner, name: &str) -> Result<()> {
    guard.poisoned = true;
    Err(EngineError::Io {
        op: "injected test failpoint",
        source: std::io::Error::other(name),
    })
}

fn publish_manifest_with_hooks(guard: &mut EngineInner, data: &ManifestData) -> Result<()> {
    fire_hook(guard, Failpoint::ManifestWrite)?;
    let hook_opt = guard.failpoint_hook.clone();
    if let Err(err) = publish_manifest_with_hook(&guard.dir, data, |stage| {
        if let Some(hook) = &hook_opt {
            match stage {
                "rename" => hook(Failpoint::ManifestRename),
                "dir_sync" => hook(Failpoint::ManifestDirSync),
                _ => Ok(()),
            }
        } else {
            Ok(())
        }
    }) {
        guard.poisoned = true;
        return Err(err);
    }
    Ok(())
}

fn create_empty_wal(dir: &Path, wal_path: &Path) -> Result<()> {
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(wal_path)
        .map_err(|source| EngineError::Io {
            op: "create WAL",
            source,
        })?;
    file.sync_all().map_err(|source| EngineError::Io {
        op: "sync WAL",
        source,
    })?;
    sync_dir(dir)
}

fn apply_wal_op(memtable: &mut MemTable, seq: SequenceNumber, op: WalOp) {
    match op {
        WalOp::Put { key, value } => {
            memtable.apply(
                key,
                MemValue::Put {
                    sequence: seq,
                    value,
                },
            );
        }
        WalOp::Delete { key } => {
            memtable.apply(key, MemValue::Delete { sequence: seq });
        }
        WalOp::Batch(ops) => {
            for sub in ops {
                match sub {
                    WriteOp::Put { key, value } => {
                        memtable.apply(
                            key,
                            MemValue::Put {
                                sequence: seq,
                                value,
                            },
                        );
                    }
                    WriteOp::Delete { key } => {
                        memtable.apply(key, MemValue::Delete { sequence: seq });
                    }
                }
            }
        }
    }
}

#[derive(Eq, PartialEq)]
struct MergeCursor {
    key: Vec<u8>,
    rev_seq: Reverse<SequenceNumber>,
    src_idx: usize,
    value: MemValue,
}

impl Ord for MergeCursor {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.rev_seq.cmp(&self.rev_seq))
            .then_with(|| self.src_idx.cmp(&other.src_idx))
    }
}

impl PartialOrd for MergeCursor {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Streaming k-way merge iterator emitting each unique key once with its highest sequence.
struct StreamingMergeIter<'a> {
    iters: Vec<Box<dyn Iterator<Item = Result<SstEntry>> + 'a>>,
    heap: BinaryHeap<MergeCursor>,
    last_seen_key: Option<Vec<u8>>,
    failed: bool,
}

impl<'a> StreamingMergeIter<'a> {
    fn new(mut iters: Vec<Box<dyn Iterator<Item = Result<SstEntry>> + 'a>>) -> Result<Self> {
        let mut heap = BinaryHeap::with_capacity(iters.len());
        for (src_idx, iter) in iters.iter_mut().enumerate() {
            if let Some(first_res) = iter.next() {
                let first = first_res?;
                heap.push(MergeCursor {
                    key: first.key,
                    rev_seq: Reverse(first.value.sequence()),
                    src_idx,
                    value: first.value,
                });
            }
        }
        Ok(Self {
            iters,
            heap,
            last_seen_key: None,
            failed: false,
        })
    }
}

impl Iterator for StreamingMergeIter<'_> {
    type Item = Result<(Vec<u8>, MemValue)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        while let Some(cur) = self.heap.pop() {
            if let Some(next_res) = self.iters[cur.src_idx].next() {
                match next_res {
                    Ok(next_entry) => self.heap.push(MergeCursor {
                        key: next_entry.key,
                        rev_seq: Reverse(next_entry.value.sequence()),
                        src_idx: cur.src_idx,
                        value: next_entry.value,
                    }),
                    Err(err) => {
                        self.failed = true;
                        return Some(Err(err));
                    }
                }
            }

            if self.last_seen_key.as_ref().is_some_and(|k| k == &cur.key) {
                continue;
            }
            self.last_seen_key = Some(cur.key.clone());
            return Some(Ok((cur.key, cur.value)));
        }
        None
    }
}

fn find_orphan_files(
    dir: &Path,
    referenced_ssts: &HashSet<String>,
    active_wal_name: &str,
) -> Result<Vec<String>> {
    let mut orphans = Vec::new();
    let entries = std::fs::read_dir(dir).map_err(|source| EngineError::Io {
        op: "scan directory for orphan files",
        source,
    })?;
    for entry_res in entries {
        let entry = entry_res.map_err(|source| EngineError::Io {
            op: "iterate directory entries",
            source,
        })?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let is_orphan = name.starts_with("tmp.")
            || (name.starts_with("sst-")
                && name.ends_with(".sst")
                && !referenced_ssts.contains(name))
            || (name.starts_with("wal-") && name.ends_with(".log") && name != active_wal_name);
        if is_orphan {
            orphans.push(name.to_string());
        }
    }
    orphans.sort();
    Ok(orphans)
}

#[cfg(test)]
mod tests {
    use std::io;
    use tempfile::tempdir;

    use super::*;

    #[derive(Debug)]
    struct FaultyWalSink {
        fail_write: bool,
        fail_sync: bool,
        inner: RealWalFile,
    }

    impl WalSink for FaultyWalSink {
        fn write_all_bytes(&mut self, buf: &[u8]) -> io::Result<()> {
            if self.fail_write {
                let half = buf.len() / 2;
                let _ = self.inner.write_all_bytes(&buf[..half]);
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "injected short write",
                ));
            }
            self.inner.write_all_bytes(buf)
        }

        fn sync_all_data(&mut self) -> io::Result<()> {
            if self.fail_sync {
                return Err(io::Error::other("injected sync_all error"));
            }
            self.inner.sync_all_data()
        }
    }

    #[test]
    fn short_write_poisons_engine_and_reopen_truncates_partial_tail() {
        let dir = tempdir().unwrap();
        {
            let setup = Engine::open(dir.path(), EngineOptions::default()).unwrap();
            setup.put(b"k1", b"v1").unwrap();
            setup.close().unwrap();
        }

        let wal_path = dir.path().join(wal_file_name(1));
        let sink = FaultyWalSink {
            fail_write: true,
            fail_sync: false,
            inner: RealWalFile::open_append(&wal_path).unwrap(),
        };

        let engine = Engine::open_with_wal_sink_for_test(
            dir.path(),
            EngineOptions::default(),
            Box::new(sink),
        )
        .unwrap();

        let err = engine.put(b"k2", b"v2").unwrap_err();
        assert!(matches!(err, EngineError::Io { .. }));
        assert!(engine.stats().unwrap().poisoned);
        assert!(matches!(engine.get(b"k1"), Err(EngineError::Poisoned(_))));
        assert!(matches!(
            engine.put(b"k3", b"v3"),
            Err(EngineError::Poisoned(_))
        ));
        engine.close().unwrap();

        let reopened = Engine::open(dir.path(), EngineOptions::default()).unwrap();
        assert_eq!(reopened.get(b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(reopened.get(b"k2").unwrap(), None);
        assert!(reopened.verify().unwrap().truncated_tail_bytes > 0);
    }

    #[test]
    fn sync_failure_poisons_engine_without_exposing_unacknowledged_write() {
        let dir = tempdir().unwrap();
        {
            let setup = Engine::open(dir.path(), EngineOptions::default()).unwrap();
            setup.put(b"k1", b"v1").unwrap();
            setup.close().unwrap();
        }

        let wal_path = dir.path().join(wal_file_name(1));
        let sink = FaultyWalSink {
            fail_write: false,
            fail_sync: true,
            inner: RealWalFile::open_append(&wal_path).unwrap(),
        };

        let engine = Engine::open_with_wal_sink_for_test(
            dir.path(),
            EngineOptions::default(),
            Box::new(sink),
        )
        .unwrap();

        let err = engine.put(b"k2", b"v2").unwrap_err();
        assert!(matches!(err, EngineError::Io { .. }));
        assert!(engine.stats().unwrap().poisoned);
        assert!(matches!(
            engine.delete(b"k1"),
            Err(EngineError::Poisoned(_))
        ));
    }
}
