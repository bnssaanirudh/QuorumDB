//! Segmented append-only persistent Raft storage (`raft_storage`).
//!
//! Architecture:
//! - Hard state (`current_term`, `voted_for`, `cluster_id`) lives in `raft_hard_state.bin` (`QRHS` v1),
//!   updated atomically without rewriting the log.
//! - Log entries live in binary CRC32C-checksummed segment files (`raft-seg-XXXXXXXX.log`, `QRSD`/`QRLG` v1)
//!   with configurable segment rotation and bounded range reads directly from disk offsets.
//! - Manifest (`raft_manifest.bin`, `QRRM` v1) tracks segment boundaries, `first_retained_index`,
//!   and `SnapshotMeta` anchors atomically.
//! - Legacy v0.2.0 `raft_state.json` (`QRFT`) databases migrate safely via `migration::migrate_v020_if_needed`.

pub mod disaster_recovery;
pub mod hard_state;
pub mod manifest;
pub mod migration;
pub mod record;
pub mod recovery;
pub mod segment;
pub mod snapshot;

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::error::{EngineError, Result};
use crate::lock::DirLock;
use crate::raft::{LogIndex, NodeId, RaftLogEntry, Term};
use crate::wal::sync_dir;

use self::hard_state::RaftHardState;
use self::manifest::{RaftManifest, SegmentMeta};
use self::migration::{migrate_v020_if_needed, MigrationReport};
use self::record::{encode_record, read_record, RecordReadOutcome, RAFT_SEGMENT_HEADER_LEN};
use self::recovery::recover_raft_storage;
use self::segment::{
    create_segment_file, write_sealed_replacement_segment, EntryLocation, OpenSegment,
};
use self::snapshot::SnapshotMeta;

pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 16 * 1024 * 1024;
pub const MIN_SEGMENT_BYTES: u64 = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncPolicy {
    /// Sync every hard-state update and every appended log batch (`sync_all`) before returning.
    Always,
    /// Write to OS page cache immediately; only force `sync_all` on rotation/truncation/snapshot/explicit `sync()`.
    Periodic,
}

#[derive(Debug, Clone)]
pub struct RaftStorageOptions {
    pub cluster_id: String,
    pub max_segment_bytes: u64,
    pub sync_policy: SyncPolicy,
    pub entry_cache_entries: usize,
    pub acquire_lock: bool,
}

impl Default for RaftStorageOptions {
    fn default() -> Self {
        Self {
            cluster_id: "quorumdb-default".to_string(),
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            sync_policy: SyncPolicy::Always,
            entry_cache_entries: 256,
            acquire_lock: true,
        }
    }
}

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftStorageFailpoint {
    HardStateWrite,
    HardStateSync,
    HardStateRename,
    SegmentWrite,
    SegmentSync,
    SegmentRotateTemp,
    SegmentRotateRename,
    SegmentRotateManifest,
    TruncateTempSegment,
    TruncateManifestPublish,
    TruncateDeleteOld,
    ManifestWrite,
    ManifestSync,
    ManifestRename,
    ManifestDirSync,
}

pub type RaftStorageFailpointHook = Arc<dyn Fn(RaftStorageFailpoint) -> Result<()> + Send + Sync>;

pub(crate) fn trigger_failpoint(
    hook: Option<&RaftStorageFailpointHook>,
    fp: RaftStorageFailpoint,
) -> Result<()> {
    if let Some(h) = hook {
        h(fp)?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RaftStorageStats {
    pub first_retained_index: LogIndex,
    pub last_index: LogIndex,
    pub last_term: Term,
    pub segment_count: usize,
    pub total_segment_bytes: u64,
    pub logical_command_bytes_written: u64,
    pub physical_log_bytes_written: u64,
    pub physical_hard_state_bytes_written: u64,
    pub manifest_publishes: u64,
    pub log_fsyncs: u64,
    pub hard_state_fsyncs: u64,
    pub truncated_tail_bytes_on_open: u64,
    pub removed_orphan_files_on_open: usize,
    pub cache_hits: u64,
    pub disk_reads: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftVerifyReport {
    pub ok: bool,
    pub segments_verified: usize,
    pub entries_verified: usize,
    pub first_retained_index: LogIndex,
    pub last_index: LogIndex,
    pub snapshot_verified: bool,
}

/// Core storage interface decoupled from consensus logic (`RaftNode`).
pub trait RaftLogStore: Send + Sync + std::fmt::Debug {
    fn current_term(&self) -> Term;
    fn voted_for(&self) -> Option<NodeId>;
    fn set_hard_state(&mut self, current_term: Term, voted_for: Option<NodeId>) -> Result<()>;

    fn first_index(&self) -> LogIndex;
    fn last_log_index(&self) -> LogIndex;
    fn last_log_term(&self) -> Term;
    fn term_at(&self, index: LogIndex) -> Option<Term>;

    fn snapshot_meta(&self) -> Option<&SnapshotMeta>;
    fn read_entry(&mut self, index: LogIndex) -> Result<Option<RaftLogEntry>>;
    fn read_range(
        &mut self,
        start_index: LogIndex,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<Vec<RaftLogEntry>>;

    fn append_entries(&mut self, entries: &[RaftLogEntry]) -> Result<()>;
    fn truncate_from(&mut self, conflict_index: LogIndex) -> Result<()>;

    fn compact_to(&mut self, snapshot: SnapshotMeta) -> Result<usize>;
    fn install_snapshot_anchor(&mut self, snapshot: SnapshotMeta) -> Result<()>;
    fn sync(&mut self) -> Result<()>;
}

#[derive(Debug)]
struct EntryCache {
    cap: usize,
    items: VecDeque<RaftLogEntry>,
}

impl EntryCache {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            items: VecDeque::with_capacity(cap.min(256)),
        }
    }

    fn get(&self, index: LogIndex) -> Option<&RaftLogEntry> {
        self.items.iter().rev().find(|e| e.index == index)
    }

    fn insert(&mut self, entry: RaftLogEntry) {
        if self.cap == 0 {
            return;
        }
        if let Some(pos) = self.items.iter().position(|e| e.index == entry.index) {
            self.items.remove(pos);
        } else if self.items.len() >= self.cap {
            self.items.pop_front();
        }
        self.items.push_back(entry);
    }

    fn truncate_from(&mut self, conflict_index: LogIndex) {
        self.items.retain(|e| e.index < conflict_index);
    }

    fn clear_below(&mut self, first_retained: LogIndex) {
        self.items.retain(|e| e.index >= first_retained);
    }
}

/// Persistent segmented append-only Raft log + atomic hard state store.
pub struct SegmentedRaftStore {
    dir: PathBuf,
    opts: RaftStorageOptions,
    _lock: Option<DirLock>,
    hard_state: RaftHardState,
    manifest: RaftManifest,
    segments: Vec<OpenSegment>,
    /// Sparse location metadata `(index, term, segment_id, offset, total_len)` — never holds command bytes.
    index_map: Vec<EntryLocation>,
    cache: Mutex<EntryCache>,
    stats: Mutex<RaftStorageStats>,
    failpoint: Option<RaftStorageFailpointHook>,
    migration_report: Option<MigrationReport>,
    poisoned: Option<String>,
}

impl std::fmt::Debug for SegmentedRaftStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentedRaftStore")
            .field("dir", &self.dir)
            .field("cluster_id", &self.hard_state.cluster_id)
            .field("current_term", &self.hard_state.current_term)
            .field("voted_for", &self.hard_state.voted_for)
            .field("first_retained_index", &self.manifest.first_retained_index)
            .field("segment_count", &self.segments.len())
            .field("poisoned", &self.poisoned)
            .finish()
    }
}

impl SegmentedRaftStore {
    pub fn open(dir: impl AsRef<Path>, opts: RaftStorageOptions) -> Result<Self> {
        let dir = dir.as_ref();
        validate_opts(&opts)?;
        std::fs::create_dir_all(dir).map_err(|source| EngineError::Io {
            op: "create raft storage dir",
            source,
        })?;
        let lock = if opts.acquire_lock {
            Some(DirLock::acquire_named(dir, "RAFT.LOCK")?)
        } else {
            None
        };
        let migration = migrate_v020_if_needed(dir, &opts)?;
        let mut store = Self::open_recovered(dir, opts, lock)?;
        if migration.migrated {
            store.migration_report = Some(migration);
        }
        Ok(store)
    }

    pub(crate) fn open_without_migration(
        dir: impl AsRef<Path>,
        opts: RaftStorageOptions,
    ) -> Result<Self> {
        let mut opts_no_lock = opts;
        opts_no_lock.acquire_lock = false;
        validate_opts(&opts_no_lock)?;
        Self::open_recovered(dir.as_ref(), opts_no_lock, None)
    }

    fn open_recovered(dir: &Path, opts: RaftStorageOptions, lock: Option<DirLock>) -> Result<Self> {
        let recovered = recover_raft_storage(dir, &opts)?;
        let total_seg_bytes: u64 = recovered.segments.iter().map(|s| s.meta.byte_len).sum();
        let last_idx = recovered.entries.last().map_or_else(
            || recovered.manifest.first_retained_index.saturating_sub(1),
            |e| e.index,
        );
        let last_term = recovered.entries.last().map_or_else(
            || {
                recovered
                    .manifest
                    .snapshot
                    .as_ref()
                    .map_or(0, |s| s.last_included_term)
            },
            |e| e.term,
        );

        let stats = RaftStorageStats {
            first_retained_index: recovered.manifest.first_retained_index,
            last_index: last_idx,
            last_term,
            segment_count: recovered.segments.len(),
            total_segment_bytes: total_seg_bytes,
            truncated_tail_bytes_on_open: recovered.truncated_tail_bytes,
            removed_orphan_files_on_open: recovered.removed_orphan_files,
            ..Default::default()
        };

        Ok(Self {
            dir: dir.to_path_buf(),
            opts: opts.clone(),
            _lock: lock,
            hard_state: recovered.hard_state,
            manifest: recovered.manifest,
            segments: recovered.segments,
            index_map: recovered.entries,
            cache: Mutex::new(EntryCache::new(opts.entry_cache_entries)),
            stats: Mutex::new(stats),
            failpoint: None,
            migration_report: None,
            poisoned: None,
        })
    }

    #[doc(hidden)]
    pub fn set_failpoint_hook(&mut self, hook: Option<RaftStorageFailpointHook>) {
        self.failpoint = hook;
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn cluster_id(&self) -> &str {
        &self.hard_state.cluster_id
    }

    pub fn migration_report(&self) -> Option<&MigrationReport> {
        self.migration_report.as_ref()
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    pub fn segments_meta(&self) -> &[SegmentMeta] {
        &self.manifest.segments
    }

    pub fn stats(&self) -> RaftStorageStats {
        let mut s = self.stats.lock().expect("stats lock").clone();
        s.first_retained_index = self.manifest.first_retained_index;
        s.last_index = self.last_log_index();
        s.last_term = self.last_log_term();
        s.segment_count = self.segments.len();
        s.total_segment_bytes = self.segments.iter().map(|seg| seg.meta.byte_len).sum();
        s
    }

    pub fn verify(&self) -> Result<RaftVerifyReport> {
        let mut expected_idx = self.manifest.first_retained_index;
        let mut prev_term = self
            .manifest
            .snapshot
            .as_ref()
            .map_or(0, |s| s.last_included_term);
        let mut entries_verified = 0usize;

        let snapshot_verified = if let Some(ref snap) = self.manifest.snapshot {
            let meta = snapshot::verify_snapshot_file(&self.dir.join(&snap.file_name))?;
            if meta.sha256_digest != snap.sha256_digest
                || meta.last_included_index != snap.last_included_index
                || meta.last_included_term != snap.last_included_term
            {
                return Err(EngineError::Corruption {
                    file: snap.file_name.clone(),
                    offset: 0,
                    detail: "snapshot verification mismatch".to_string(),
                });
            }
            true
        } else {
            false
        };

        for seg in &self.segments {
            let mut file = std::fs::File::open(&seg.path).map_err(|source| EngineError::Io {
                op: "open segment for verification",
                source,
            })?;
            let file_len = file
                .metadata()
                .map_err(|source| EngineError::Io {
                    op: "stat segment for verification",
                    source,
                })?
                .len();
            let mut off = RAFT_SEGMENT_HEADER_LEN as u64;
            loop {
                match read_record(&mut file, off, file_len, &seg.meta.file_name)? {
                    RecordReadOutcome::Ok { entry, total_len } => {
                        if entry.index != expected_idx || entry.term < prev_term {
                            return Err(EngineError::Corruption {
                                file: seg.meta.file_name.clone(),
                                offset: off,
                                detail: format!(
                                    "verify order violation at index {} (expected {expected_idx}, term {} < {prev_term})",
                                    entry.index, entry.term
                                ),
                            });
                        }
                        expected_idx += 1;
                        prev_term = entry.term;
                        off += total_len;
                        entries_verified += 1;
                    }
                    RecordReadOutcome::Eof => break,
                    RecordReadOutcome::TornTail(torn) => {
                        return Err(EngineError::Corruption {
                            file: seg.meta.file_name.clone(),
                            offset: torn,
                            detail: "verify found torn record at EOF".to_string(),
                        });
                    }
                }
            }
        }

        Ok(RaftVerifyReport {
            ok: true,
            segments_verified: self.segments.len(),
            entries_verified,
            first_retained_index: self.manifest.first_retained_index,
            last_index: expected_idx.saturating_sub(1),
            snapshot_verified,
        })
    }

    pub fn get_entry(&self, index: LogIndex) -> Result<Option<RaftLogEntry>> {
        self.ensure_unpoisoned()?;
        let Some(loc) = self.locate(index) else {
            return Ok(None);
        };
        if let Some(cached) = self.cache.lock().expect("cache lock").get(index).cloned() {
            self.stats.lock().expect("stats lock").cache_hits += 1;
            return Ok(Some(cached));
        }
        let seg = self
            .segments
            .iter()
            .find(|s| s.meta.segment_id == loc.segment_id)
            .ok_or_else(|| EngineError::Corruption {
                file: "raft_manifest.bin".to_string(),
                offset: 0,
                detail: format!("missing segment {} for index {index}", loc.segment_id),
            })?;
        let mut f = std::fs::File::open(&seg.path).map_err(|source| EngineError::Io {
            op: "open raft segment for indexed read",
            source,
        })?;
        let entry = record::read_entry_at(&mut f, loc.offset, loc.total_len, &seg.meta.file_name)?;
        if entry.index != index || entry.term != loc.term {
            return Err(EngineError::Corruption {
                file: seg.meta.file_name.clone(),
                offset: loc.offset,
                detail: format!("indexed read mismatch at {index}"),
            });
        }
        self.stats.lock().expect("stats lock").disk_reads += 1;
        self.cache.lock().expect("cache lock").insert(entry.clone());
        Ok(Some(entry))
    }

    fn ensure_unpoisoned(&self) -> Result<()> {
        if let Some(ref reason) = self.poisoned {
            return Err(EngineError::Poisoned(reason.clone()));
        }
        Ok(())
    }

    fn poison_on_err<T>(&mut self, res: Result<T>) -> Result<T> {
        if let Err(ref e) = res {
            self.poisoned = Some(e.to_string());
        }
        res
    }

    fn locate(&self, index: LogIndex) -> Option<EntryLocation> {
        if index < self.manifest.first_retained_index {
            return None;
        }
        let pos = usize::try_from(index - self.manifest.first_retained_index).ok()?;
        self.index_map.get(pos).copied()
    }

    fn publish_manifest(&mut self) -> Result<()> {
        self.manifest.segments = self.segments.iter().map(|s| s.meta.clone()).collect();
        self.manifest
            .save_atomic(&self.dir, self.failpoint.as_ref())?;
        self.stats.lock().expect("stats lock").manifest_publishes += 1;
        Ok(())
    }

    fn ensure_active_segment_for_next(
        &mut self,
        next_index: LogIndex,
        next_record_len: u64,
    ) -> Result<()> {
        let need_new = match self.segments.last() {
            None => true,
            Some(last) if last.meta.sealed => true,
            Some(last) => {
                last.meta.byte_len > RAFT_SEGMENT_HEADER_LEN as u64
                    && last.meta.byte_len.saturating_add(next_record_len)
                        > self.opts.max_segment_bytes
            }
        };
        if !need_new {
            return Ok(());
        }

        if let Some(prev) = self.segments.last_mut() {
            if prev.write_file.is_some() {
                prev.sync(self.failpoint.as_ref())?;
                prev.seal();
            }
        }

        let new_id = self.manifest.next_segment_id;
        self.manifest.next_segment_id = new_id
            .checked_add(1)
            .ok_or_else(|| EngineError::InvalidInput("raft segment_id overflow".to_string()))?;

        let new_seg = create_segment_file(
            &self.dir,
            new_id,
            next_index,
            false,
            self.failpoint.as_ref(),
        )?;
        self.segments.push(new_seg);
        let res = trigger_failpoint(
            self.failpoint.as_ref(),
            RaftStorageFailpoint::SegmentRotateManifest,
        );
        self.poison_on_err(res)?;
        let pub_res = self.publish_manifest();
        self.poison_on_err(pub_res)
    }
}

impl RaftLogStore for SegmentedRaftStore {
    fn current_term(&self) -> Term {
        self.hard_state.current_term
    }

    fn voted_for(&self) -> Option<NodeId> {
        self.hard_state.voted_for
    }

    fn set_hard_state(&mut self, current_term: Term, voted_for: Option<NodeId>) -> Result<()> {
        self.ensure_unpoisoned()?;
        let next = RaftHardState {
            format_version: hard_state::HARD_STATE_VERSION,
            cluster_id: self.hard_state.cluster_id.clone(),
            current_term,
            voted_for,
        };
        let encoded_len = next.encode()?.len() as u64;
        let res = next.save_atomic(&self.dir, self.failpoint.as_ref());
        self.poison_on_err(res)?;
        self.hard_state = next;
        let mut st = self.stats.lock().expect("stats lock");
        st.physical_hard_state_bytes_written += encoded_len;
        st.hard_state_fsyncs += 1;
        Ok(())
    }

    fn first_index(&self) -> LogIndex {
        self.manifest.first_retained_index
    }

    fn last_log_index(&self) -> LogIndex {
        self.index_map.last().map_or_else(
            || self.manifest.first_retained_index.saturating_sub(1),
            |e| e.index,
        )
    }

    fn last_log_term(&self) -> Term {
        self.index_map.last().map_or_else(
            || {
                self.manifest
                    .snapshot
                    .as_ref()
                    .map_or(0, |s| s.last_included_term)
            },
            |e| e.term,
        )
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        if let Some(loc) = self.locate(index) {
            return Some(loc.term);
        }
        if let Some(ref snap) = self.manifest.snapshot {
            if index == snap.last_included_index {
                return Some(snap.last_included_term);
            }
        }
        None
    }

    fn snapshot_meta(&self) -> Option<&SnapshotMeta> {
        self.manifest.snapshot.as_ref()
    }

    fn read_entry(&mut self, index: LogIndex) -> Result<Option<RaftLogEntry>> {
        self.get_entry(index)
    }

    fn read_range(
        &mut self,
        start_index: LogIndex,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<Vec<RaftLogEntry>> {
        self.ensure_unpoisoned()?;
        if max_entries == 0 || start_index < self.manifest.first_retained_index {
            return Ok(Vec::new());
        }
        let last = self.last_log_index();
        if start_index > last {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut acc_bytes = 0usize;
        let mut idx = start_index;
        while idx <= last && out.len() < max_entries {
            let Some(entry) = self.get_entry(idx)? else {
                break;
            };
            let entry_wire = 32 + entry.command.len();
            if !out.is_empty() && acc_bytes.saturating_add(entry_wire) > max_bytes {
                break;
            }
            acc_bytes = acc_bytes.saturating_add(entry_wire);
            out.push(entry);
            idx += 1;
        }
        Ok(out)
    }

    fn append_entries(&mut self, entries: &[RaftLogEntry]) -> Result<()> {
        self.ensure_unpoisoned()?;
        if entries.is_empty() {
            return Ok(());
        }
        let mut prev_term = self.last_log_term();
        let mut encoded_list = Vec::with_capacity(entries.len());
        let mut logical_bytes = 0u64;
        for (expected_idx, entry) in (self.last_log_index() + 1..).zip(entries.iter()) {
            if entry.index != expected_idx {
                return Err(EngineError::InvalidInput(format!(
                    "non-contiguous append index {}, expected {expected_idx}",
                    entry.index
                )));
            }
            if entry.term < prev_term {
                return Err(EngineError::InvalidInput(format!(
                    "decreasing raft term {} < {prev_term} at index {}",
                    entry.term, entry.index
                )));
            }
            let enc = encode_record(entry)?;
            logical_bytes += entry.command.len() as u64;
            encoded_list.push((entry, enc));
            prev_term = entry.term;
        }

        let always_sync = self.opts.sync_policy == SyncPolicy::Always;
        let mut physical_bytes = 0u64;
        let mut sync_calls = 0u64;

        // Group consecutive entries fitting in the same active segment to minimize fsync calls.
        let mut i = 0;
        while i < encoded_list.len() {
            let (first_entry, first_enc) = &encoded_list[i];
            let res =
                self.ensure_active_segment_for_next(first_entry.index, first_enc.len() as u64);
            self.poison_on_err(res)?;

            let seg_idx = self.segments.len() - 1;
            let mut batch_buf = Vec::new();
            let mut staged_locs = Vec::new();
            let start_offset = self.segments[seg_idx].meta.byte_len;
            let seg_id = self.segments[seg_idx].meta.segment_id;

            while i < encoded_list.len() {
                let (e, enc) = &encoded_list[i];
                let projected = start_offset + (batch_buf.len() as u64) + (enc.len() as u64);
                if (!batch_buf.is_empty() || start_offset > RAFT_SEGMENT_HEADER_LEN as u64)
                    && projected > self.opts.max_segment_bytes
                {
                    break;
                }
                let rec_off = start_offset + batch_buf.len() as u64;
                batch_buf.extend_from_slice(enc);
                staged_locs.push((
                    (*e).clone(),
                    EntryLocation {
                        index: e.index,
                        term: e.term,
                        segment_id: seg_id,
                        offset: rec_off,
                        total_len: enc.len() as u64,
                    },
                ));
                i += 1;
            }

            let write_res = self.segments[seg_idx].append_encoded(
                &batch_buf,
                always_sync,
                self.failpoint.as_ref(),
            );
            self.poison_on_err(write_res)?;

            physical_bytes += batch_buf.len() as u64;
            if always_sync {
                sync_calls += 1;
            }
            self.segments[seg_idx].meta.byte_len += batch_buf.len() as u64;
            if let Some((_, last_loc)) = staged_locs.last() {
                self.segments[seg_idx].meta.last_index = last_loc.index;
            }
            let mut cache = self.cache.lock().expect("cache lock");
            for (e, loc) in staged_locs {
                self.index_map.push(loc);
                cache.insert(e);
            }
        }

        let mut st = self.stats.lock().expect("stats lock");
        st.logical_command_bytes_written += logical_bytes;
        st.physical_log_bytes_written += physical_bytes;
        st.log_fsyncs += sync_calls;
        Ok(())
    }

    fn truncate_from(&mut self, conflict_index: LogIndex) -> Result<()> {
        self.ensure_unpoisoned()?;
        if conflict_index < self.manifest.first_retained_index {
            return Err(EngineError::InvalidInput(format!(
                "cannot truncate compacted index {conflict_index} < first_retained_index {}",
                self.manifest.first_retained_index
            )));
        }
        let last = self.last_log_index();
        if conflict_index > last {
            return Ok(());
        }

        let split_seg_pos = self
            .segments
            .iter()
            .position(|s| {
                s.meta.first_index <= conflict_index
                    && (s.meta.last_index >= conflict_index || s.meta.first_index == conflict_index)
            })
            .ok_or_else(|| EngineError::Corruption {
                file: "raft_manifest.bin".to_string(),
                offset: 0,
                detail: format!("no segment covers truncation conflict_index {conflict_index}"),
            })?;

        let mut old_paths_to_remove: Vec<PathBuf> = self.segments[split_seg_pos..]
            .iter()
            .map(|s| s.path.clone())
            .collect();

        if conflict_index == self.segments[split_seg_pos].meta.first_index {
            // Clean segment boundary cut: drop `split_seg_pos..` via atomic manifest publish first.
            let mut new_segs: Vec<OpenSegment> = self.segments.drain(..split_seg_pos).collect();
            self.segments.clear();
            for s in &mut new_segs {
                s.seal();
            }
            let new_metas: Vec<SegmentMeta> = new_segs.iter().map(|s| s.meta.clone()).collect();
            self.manifest.segments = new_metas;
            let fp_res = trigger_failpoint(
                self.failpoint.as_ref(),
                RaftStorageFailpoint::TruncateManifestPublish,
            );
            self.poison_on_err(fp_res)?;
            let pub_res = self
                .manifest
                .save_atomic(&self.dir, self.failpoint.as_ref());
            self.poison_on_err(pub_res)?;
            self.segments = new_segs;
        } else {
            // Split interior of `split_seg_pos`: stream kept prefix `[seg.first_index .. conflict_index)`
            // into a fresh sealed replacement segment before publishing manifest.
            let seg_first = self.segments[split_seg_pos].meta.first_index;
            let mut kept_entries = Vec::with_capacity((conflict_index - seg_first) as usize);
            for idx in seg_first..conflict_index {
                let e = self
                    .get_entry(idx)?
                    .ok_or_else(|| EngineError::Corruption {
                        file: self.segments[split_seg_pos].meta.file_name.clone(),
                        offset: 0,
                        detail: format!("missing retained entry {idx} during truncation"),
                    })?;
                kept_entries.push(e);
            }
            let repl_id = self.manifest.next_segment_id;
            self.manifest.next_segment_id += 1;
            let repl_seg = write_sealed_replacement_segment(
                &self.dir,
                repl_id,
                seg_first,
                &kept_entries,
                self.failpoint.as_ref(),
            )?;

            let mut new_segs: Vec<OpenSegment> = self.segments.drain(..split_seg_pos).collect();
            self.segments.clear();
            for s in &mut new_segs {
                s.seal();
            }
            new_segs.push(repl_seg);
            self.manifest.segments = new_segs.iter().map(|s| s.meta.clone()).collect();
            let fp_res = trigger_failpoint(
                self.failpoint.as_ref(),
                RaftStorageFailpoint::TruncateManifestPublish,
            );
            self.poison_on_err(fp_res)?;
            let pub_res = self
                .manifest
                .save_atomic(&self.dir, self.failpoint.as_ref());
            self.poison_on_err(pub_res)?;
            self.segments = new_segs;

            // Rebuild EntryLocation rows for the replacement segment accurately.
            let keep_count = (seg_first - self.manifest.first_retained_index) as usize;
            self.index_map.truncate(keep_count);
            let repl_meta = self
                .segments
                .last()
                .expect("replacement present")
                .meta
                .clone();
            let mut file = std::fs::File::open(self.segments.last().unwrap().path.clone())
                .map_err(|source| EngineError::Io {
                    op: "index replacement segment",
                    source,
                })?;
            let mut off = RAFT_SEGMENT_HEADER_LEN as u64;
            for entry in &kept_entries {
                match read_record(&mut file, off, repl_meta.byte_len, &repl_meta.file_name)? {
                    RecordReadOutcome::Ok { total_len, .. } => {
                        self.index_map.push(EntryLocation {
                            index: entry.index,
                            term: entry.term,
                            segment_id: repl_meta.segment_id,
                            offset: off,
                            total_len,
                        });
                        off += total_len;
                    }
                    _ => {
                        return Err(EngineError::Corruption {
                            file: repl_meta.file_name,
                            offset: off,
                            detail: "unexpected EOF indexing replacement segment".to_string(),
                        });
                    }
                }
            }
        }

        if conflict_index
            == self
                .segments
                .last()
                .map_or(u64::MAX, |s| s.meta.last_index + 1)
        {
            // Segment boundary path already dropped everything >= conflict_index.
        }
        let keep_idx_len = (conflict_index - self.manifest.first_retained_index) as usize;
        self.index_map.truncate(keep_idx_len);
        self.cache
            .lock()
            .expect("cache lock")
            .truncate_from(conflict_index);

        if let Err(e) = trigger_failpoint(
            self.failpoint.as_ref(),
            RaftStorageFailpoint::TruncateDeleteOld,
        ) {
            self.poisoned = Some(e.to_string());
            return Err(e);
        }
        for path in old_paths_to_remove.drain(..) {
            let _ = std::fs::remove_file(path);
        }
        sync_dir(&self.dir)?;
        self.stats.lock().expect("stats lock").manifest_publishes += 1;
        Ok(())
    }

    fn compact_to(&mut self, snapshot: SnapshotMeta) -> Result<usize> {
        self.ensure_unpoisoned()?;
        snapshot.validate()?;
        if snapshot.cluster_id != self.hard_state.cluster_id {
            return Err(EngineError::InvalidInput(
                "snapshot cluster_id does not match store".to_string(),
            ));
        }
        let snap_idx = snapshot.last_included_index;
        if snap_idx < self.manifest.first_retained_index {
            return Ok(0);
        }
        if snap_idx > self.last_log_index() {
            return Err(EngineError::InvalidInput(format!(
                "cannot compact snapshot index {snap_idx} past last_log_index {}",
                self.last_log_index()
            )));
        }

        // Only safely reclaim sealed segments whose entire range <= snap_idx (never partial delete).
        // If `snap_idx` lands inside the active tail, we still retain segments starting <= snap_idx
        // unless we rewrite the suffix; for clean segment compaction, reclaim strictly covered
        // sealed segments with `meta.last_index <= snap_idx` OR if entire log <= snap_idx reclaim all!
        let new_first = snap_idx + 1;
        let mut reclaim_count = 0usize;
        for seg in &self.segments {
            if seg.meta.last_index <= snap_idx
                && (seg.meta.sealed || snap_idx == self.last_log_index())
            {
                reclaim_count += 1;
            } else {
                break;
            }
        }

        let expired_prior_snap = self.manifest.retained_prior_snapshot.take();
        let old_snap_file = self.manifest.snapshot.as_ref().map(|s| s.file_name.clone());
        let dropped: Vec<OpenSegment> = self.segments.drain(..reclaim_count).collect();
        let actual_first = self
            .segments
            .first()
            .map_or(new_first, |s| s.meta.first_index);
        self.manifest.first_retained_index = actual_first;
        // Retain 1 prior snapshot file across one rotation so in-flight peer chunk readers do not hit ENOENT.
        self.manifest.retained_prior_snapshot =
            old_snap_file.filter(|prev| prev != &snapshot.file_name);
        self.manifest.snapshot = Some(snapshot);

        // Rebuild retained index_map slice cleanly starting at `actual_first`.
        if let Some(first_pos) = self.index_map.iter().position(|e| e.index == actual_first) {
            self.index_map.drain(..first_pos);
        } else {
            self.index_map.clear();
        }
        self.cache
            .lock()
            .expect("cache lock")
            .clear_below(actual_first);

        let pub_res = self.publish_manifest();
        self.poison_on_err(pub_res)?;

        for seg in dropped {
            let _ = std::fs::remove_file(seg.path);
        }
        if let Some(stale_snap) = expired_prior_snap {
            let still_used = self
                .manifest
                .snapshot
                .as_ref()
                .is_some_and(|cur| cur.file_name == stale_snap)
                || self.manifest.retained_prior_snapshot.as_deref() == Some(stale_snap.as_str());
            if !still_used {
                let _ = std::fs::remove_file(self.dir.join(stale_snap));
            }
        }
        sync_dir(&self.dir)?;
        Ok(reclaim_count)
    }

    fn install_snapshot_anchor(&mut self, snapshot: SnapshotMeta) -> Result<()> {
        self.ensure_unpoisoned()?;
        snapshot.validate()?;
        if snapshot.cluster_id != self.hard_state.cluster_id {
            return Err(EngineError::InvalidInput(
                "installed snapshot cluster_id mismatch".to_string(),
            ));
        }
        if let Some(cur) = &self.manifest.snapshot {
            if snapshot.last_included_index <= cur.last_included_index {
                return Ok(());
            }
        }
        let expired_prior = self.manifest.retained_prior_snapshot.take();
        let old_snap_file = self.manifest.snapshot.as_ref().map(|s| s.file_name.clone());
        let drop_segs: Vec<OpenSegment> = std::mem::take(&mut self.segments);
        self.index_map.clear();
        self.cache.lock().expect("cache lock").items.clear();

        self.manifest.first_retained_index = snapshot.last_included_index + 1;
        self.manifest.snapshot = Some(snapshot);

        let pub_res = self.publish_manifest();
        self.poison_on_err(pub_res)?;

        for seg in drop_segs {
            let _ = std::fs::remove_file(seg.path);
        }
        for stale in [old_snap_file, expired_prior].into_iter().flatten() {
            if self
                .manifest
                .snapshot
                .as_ref()
                .is_none_or(|cur| cur.file_name != stale)
            {
                let _ = std::fs::remove_file(self.dir.join(stale));
            }
        }
        sync_dir(&self.dir)?;
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        self.ensure_unpoisoned()?;
        if let Some(last) = self.segments.last_mut() {
            let res = last.sync(self.failpoint.as_ref());
            self.poison_on_err(res)?;
            self.stats.lock().expect("stats lock").log_fsyncs += 1;
        }
        Ok(())
    }
}

fn validate_opts(opts: &RaftStorageOptions) -> Result<()> {
    if opts.cluster_id.is_empty() || opts.cluster_id.len() > hard_state::MAX_CLUSTER_ID_BYTES {
        return Err(EngineError::InvalidInput(format!(
            "cluster_id length must be in 1..={}",
            hard_state::MAX_CLUSTER_ID_BYTES
        )));
    }
    if opts.max_segment_bytes < MIN_SEGMENT_BYTES {
        return Err(EngineError::InvalidInput(format!(
            "max_segment_bytes {} must be >= {MIN_SEGMENT_BYTES}",
            opts.max_segment_bytes
        )));
    }
    Ok(())
}
