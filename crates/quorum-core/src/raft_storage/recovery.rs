//! Crash recovery and verification for segmented Raft storage.

use std::collections::HashSet;
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};

use crate::error::{EngineError, Result};
use crate::raft::LogIndex;
use crate::wal::sync_dir;

use super::hard_state::RaftHardState;
use super::manifest::RaftManifest;
use super::record::{read_record, RecordReadOutcome, RAFT_SEGMENT_HEADER_LEN};
use super::segment::{EntryLocation, OpenSegment};
use super::snapshot::verify_snapshot_file;
use super::RaftStorageOptions;

#[derive(Debug)]
pub struct RecoveredRaftStorage {
    pub hard_state: RaftHardState,
    pub manifest: RaftManifest,
    pub segments: Vec<OpenSegment>,
    pub entries: Vec<EntryLocation>,
    pub truncated_tail_bytes: u64,
    pub removed_orphan_files: usize,
}

pub fn list_segment_files(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut out = Vec::new();
    let rd = std::fs::read_dir(dir).map_err(|source| EngineError::Io {
        op: "read raft storage dir",
        source,
    })?;
    for item in rd {
        let item = item.map_err(|source| EngineError::Io {
            op: "iterate raft storage dir",
            source,
        })?;
        let name_os = item.file_name();
        let Some(name) = name_os.to_str() else {
            continue;
        };
        if let Some(id) = parse_segment_file_id(name) {
            out.push((id, item.path()));
        }
    }
    out.sort_by_key(|(id, _)| *id);
    Ok(out)
}

pub fn parse_segment_file_id(name: &str) -> Option<u64> {
    let inner = name.strip_prefix("raft-seg-")?.strip_suffix(".log")?;
    if inner.len() != 8 || !inner.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    inner.parse::<u64>().ok()
}

pub fn cleanup_temp_raft_files(dir: &Path) -> Result<usize> {
    let mut removed = 0usize;
    let rd = std::fs::read_dir(dir).map_err(|source| EngineError::Io {
        op: "read dir for temp cleanup",
        source,
    })?;
    for item in rd {
        let item = item.map_err(|source| EngineError::Io {
            op: "iter dir for temp cleanup",
            source,
        })?;
        let name_os = item.file_name();
        let Some(name) = name_os.to_str() else {
            continue;
        };
        if (name.starts_with("tmp.raft")
            || name.starts_with("tmp.snap-")
            || name.starts_with("tmp.install-"))
            && std::fs::remove_file(item.path()).is_ok()
        {
            removed += 1;
        }
    }
    if removed > 0 {
        sync_dir(dir)?;
    }
    Ok(removed)
}

pub fn recover_raft_storage(dir: &Path, opts: &RaftStorageOptions) -> Result<RecoveredRaftStorage> {
    let mut removed_orphans = cleanup_temp_raft_files(dir)?;

    let hard_state = match RaftHardState::load_if_exists(dir)? {
        Some(hs) => {
            if hs.cluster_id != opts.cluster_id {
                return Err(EngineError::InvalidInput(format!(
                    "cluster_id mismatch in raft_hard_state: expected '{}', found '{}'",
                    opts.cluster_id, hs.cluster_id
                )));
            }
            hs
        }
        None => RaftHardState::with_cluster(opts.cluster_id.clone())?,
    };

    let mut manifest = match RaftManifest::load_if_exists(dir)? {
        Some(m) => {
            if m.cluster_id != opts.cluster_id {
                return Err(EngineError::InvalidInput(format!(
                    "cluster_id mismatch in raft_manifest: expected '{}', found '{}'",
                    opts.cluster_id, m.cluster_id
                )));
            }
            m
        }
        None => RaftManifest::empty(opts.cluster_id.clone()),
    };

    if let Some(ref snap) = manifest.snapshot {
        snap.validate()?;
        if snap.cluster_id != opts.cluster_id {
            return Err(EngineError::InvalidInput(format!(
                "snapshot cluster_id mismatch: expected '{}', found '{}'",
                opts.cluster_id, snap.cluster_id
            )));
        }
        let snap_path = dir.join(&snap.file_name);
        let verified_meta = verify_snapshot_file(&snap_path)?;
        if verified_meta.sha256_digest != snap.sha256_digest
            || verified_meta.last_included_index != snap.last_included_index
            || verified_meta.last_included_term != snap.last_included_term
        {
            return Err(EngineError::Corruption {
                file: snap.file_name.clone(),
                offset: 0,
                detail: "snapshot file metadata disagrees with raft_manifest snapshot anchor"
                    .to_string(),
            });
        }
        if manifest.first_retained_index == 0
            || manifest.first_retained_index > snap.last_included_index + 1
        {
            return Err(EngineError::Corruption {
                file: "raft_manifest.bin".to_string(),
                offset: 0,
                detail: format!(
                    "first_retained_index {} incompatible with snapshot.last_included_index {}",
                    manifest.first_retained_index, snap.last_included_index
                ),
            });
        }
        if manifest.segments.is_empty()
            && manifest.first_retained_index != snap.last_included_index + 1
        {
            return Err(EngineError::Corruption {
                file: "raft_manifest.bin".to_string(),
                offset: 0,
                detail: format!(
                    "empty segment list with first_retained_index {} != snapshot.last_included_index + 1 ({})",
                    manifest.first_retained_index,
                    snap.last_included_index + 1
                ),
            });
        }
    }

    let mut segments = Vec::with_capacity(manifest.segments.len());
    let mut entries = Vec::new();
    let mut expected_index: LogIndex = manifest.first_retained_index;
    let mut prev_term = manifest
        .snapshot
        .as_ref()
        .map_or(0, |s| s.last_included_term);
    let mut truncated_tail_bytes = 0u64;

    let seg_count = manifest.segments.len();
    for (idx_in_list, meta) in manifest.segments.iter_mut().enumerate() {
        let is_last = idx_in_list + 1 == seg_count;
        if meta.first_index != expected_index {
            return Err(EngineError::Corruption {
                file: meta.file_name.clone(),
                offset: 0,
                detail: format!(
                    "segment first_index {} != expected {expected_index}",
                    meta.first_index
                ),
            });
        }

        let path = dir.join(&meta.file_name);
        let writable = is_last && !meta.sealed;
        let mut open_seg = OpenSegment::open_for_recovery(path.clone(), meta.clone(), writable)?;
        let mut file_len = open_seg
            .read_file
            .metadata()
            .map_err(|source| EngineError::Io {
                op: "stat raft segment",
                source,
            })?
            .len();

        if open_seg.meta.sealed && file_len != open_seg.meta.byte_len {
            return Err(EngineError::Corruption {
                file: open_seg.meta.file_name.clone(),
                offset: 0,
                detail: format!(
                    "sealed segment length {} differs from manifest byte_len {}",
                    file_len, open_seg.meta.byte_len
                ),
            });
        }

        let mut offset = RAFT_SEGMENT_HEADER_LEN as u64;
        let mut seg_last_index = meta.first_index.saturating_sub(1);
        loop {
            match read_record(&mut open_seg.read_file, offset, file_len, &meta.file_name)? {
                RecordReadOutcome::Ok { entry, total_len } => {
                    if entry.index != expected_index {
                        return Err(EngineError::Corruption {
                            file: meta.file_name.clone(),
                            offset,
                            detail: format!(
                                "non-contiguous raft entry index {}, expected {expected_index}",
                                entry.index
                            ),
                        });
                    }
                    if entry.term < prev_term {
                        return Err(EngineError::Corruption {
                            file: meta.file_name.clone(),
                            offset,
                            detail: format!(
                                "decreasing raft term {} < {prev_term} at index {}",
                                entry.term, entry.index
                            ),
                        });
                    }
                    entries.push(EntryLocation {
                        index: entry.index,
                        term: entry.term,
                        segment_id: meta.segment_id,
                        offset,
                        total_len,
                    });
                    seg_last_index = entry.index;
                    expected_index =
                        expected_index
                            .checked_add(1)
                            .ok_or_else(|| EngineError::Corruption {
                                file: meta.file_name.clone(),
                                offset,
                                detail: "raft log index overflow".to_string(),
                            })?;
                    prev_term = entry.term;
                    offset += total_len;
                }
                RecordReadOutcome::Eof => break,
                RecordReadOutcome::TornTail(torn_off) => {
                    if !is_last || open_seg.meta.sealed {
                        return Err(EngineError::Corruption {
                            file: meta.file_name.clone(),
                            offset: torn_off,
                            detail: "unexpected truncated record inside sealed raft segment"
                                .to_string(),
                        });
                    }
                    let tail_len = file_len - torn_off;
                    let wf = open_seg
                        .write_file
                        .as_mut()
                        .ok_or_else(|| EngineError::Io {
                            op: "truncate active raft segment",
                            source: std::io::Error::other("missing write handle"),
                        })?;
                    wf.set_len(torn_off).map_err(|source| EngineError::Io {
                        op: "truncate torn raft tail",
                        source,
                    })?;
                    wf.sync_all().map_err(|source| EngineError::Io {
                        op: "sync truncated raft segment",
                        source,
                    })?;
                    truncated_tail_bytes += tail_len;
                    file_len = torn_off;
                    offset = torn_off;
                    break;
                }
            }
        }

        if open_seg.meta.sealed && seg_last_index != open_seg.meta.last_index {
            return Err(EngineError::Corruption {
                file: meta.file_name.clone(),
                offset: 0,
                detail: format!(
                    "sealed segment actual last_index {seg_last_index} != manifest {}",
                    open_seg.meta.last_index
                ),
            });
        }

        open_seg.meta.last_index = seg_last_index;
        open_seg.meta.byte_len = offset;
        meta.last_index = seg_last_index;
        meta.byte_len = offset;
        let _ = file_len;
        segments.push(open_seg);
    }

    // Reclaim any unreferenced segment files left behind by interrupted truncation or rotation.
    let referenced: HashSet<String> = manifest
        .segments
        .iter()
        .map(|s| s.file_name.clone())
        .collect();
    for (_id, seg_path) in list_segment_files(dir)? {
        if let Some(fname) = seg_path.file_name().and_then(|s| s.to_str()) {
            if !referenced.contains(fname) {
                // Ensure it is truly stale/unreferenced before removal.
                let _f = OpenOptions::new().read(true).open(&seg_path);
                if std::fs::remove_file(&seg_path).is_ok() {
                    removed_orphans += 1;
                }
            }
        }
    }
    if removed_orphans > 0 {
        sync_dir(dir)?;
    }

    Ok(RecoveredRaftStorage {
        hard_state,
        manifest,
        segments,
        entries,
        truncated_tail_bytes,
        removed_orphan_files: removed_orphans,
    })
}
