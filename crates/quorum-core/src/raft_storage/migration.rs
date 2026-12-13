//! Crash-safe, restartable migration from v0.2.0 `raft_state.json` (`QRFT`)
//! to Track A v0.3.0 segmented Raft persistence (`QRHS` + `QRSD`/`QRLG` + `QRRM`).

use std::path::Path;

use crate::error::{EngineError, Result};
use crate::raft::{PersistentRaftState, RAFT_STATE_FILE};
use crate::wal::sync_dir;

use super::hard_state::{RaftHardState, RAFT_HARD_STATE_FILE};
use super::manifest::{RaftManifest, RAFT_MANIFEST_FILE};
use super::recovery::{cleanup_temp_raft_files, list_segment_files, recover_raft_storage};
use super::{RaftLogStore, RaftStorageOptions, SegmentedRaftStore};

pub const LEGACY_RAFT_BACKUP_FILE: &str = "raft_state.json.v020.bak";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationReport {
    pub migrated: bool,
    pub entries_migrated: usize,
    pub current_term: u64,
    pub voted_for: Option<u64>,
    pub segments_created: usize,
    pub backup_path: Option<String>,
}

/// Migrate a legacy v0.2.0 `raft_state.json` store to segmented Raft persistence.
///
/// Safety guarantees:
/// - Validates full `QRFT` CRC32C and log continuity (`index == 1..=N`, non-decreasing terms)
///   before writing any segmented artifact.
/// - Never deletes or overwrites `raft_state.json` until segmented store recovery & parity
///   checks pass; preserves `raft_state.json.v020.bak`.
/// - Idempotent/restartable across crashes at any migration boundary.
pub fn migrate_v020_if_needed(dir: &Path, opts: &RaftStorageOptions) -> Result<MigrationReport> {
    let legacy_path = dir.join(RAFT_STATE_FILE);
    if !legacy_path.exists() {
        return Ok(MigrationReport {
            migrated: false,
            entries_migrated: 0,
            current_term: 0,
            voted_for: None,
            segments_created: 0,
            backup_path: None,
        });
    }

    let legacy_state =
        PersistentRaftState::load_if_exists(dir)?.ok_or_else(|| EngineError::Io {
            op: "load legacy raft_state.json",
            source: std::io::Error::new(std::io::ErrorKind::NotFound, "missing raft_state.json"),
        })?;
    validate_legacy_state(&legacy_state)?;

    let manifest_exists = dir.join(RAFT_MANIFEST_FILE).exists();
    let hard_state_exists = dir.join(RAFT_HARD_STATE_FILE).exists();

    if manifest_exists && hard_state_exists {
        // Crash occurred after manifest/hard_state publication before backup rename.
        // Verify recovered store is consistent and covers legacy state cleanly before finalizing backup.
        let recovered = recover_raft_storage(dir, opts)?;
        if recovered.hard_state.current_term < legacy_state.current_term
            || recovered.entries.len() < legacy_state.log.len()
        {
            return Err(EngineError::Corruption {
                file: RAFT_MANIFEST_FILE.to_string(),
                offset: 0,
                detail: "interrupted migration target holds older state than raft_state.json"
                    .to_string(),
            });
        }
        let backup = finalize_legacy_backup(dir, &legacy_path)?;
        return Ok(MigrationReport {
            migrated: true,
            entries_migrated: legacy_state.log.len(),
            current_term: recovered.hard_state.current_term,
            voted_for: recovered.hard_state.voted_for,
            segments_created: recovered.segments.len(),
            backup_path: Some(backup),
        });
    }

    // Prior incomplete attempt before manifest publish: clean partial new-format files
    // cleanly while keeping `raft_state.json` completely untouched.
    cleanup_temp_raft_files(dir)?;
    for (_id, seg_path) in list_segment_files(dir)? {
        let _ = std::fs::remove_file(seg_path);
    }
    if manifest_exists {
        let _ = std::fs::remove_file(dir.join(RAFT_MANIFEST_FILE));
    }
    if hard_state_exists {
        let _ = std::fs::remove_file(dir.join(RAFT_HARD_STATE_FILE));
    }

    let hs = RaftHardState {
        format_version: super::hard_state::HARD_STATE_VERSION,
        cluster_id: opts.cluster_id.clone(),
        current_term: legacy_state.current_term,
        voted_for: legacy_state.voted_for,
    };
    hs.save_atomic(dir, None)?;

    let empty_manifest = RaftManifest::empty(opts.cluster_id.clone());
    empty_manifest.save_atomic(dir, None)?;

    let seg_count;
    {
        let mut store = SegmentedRaftStore::open_without_migration(dir, opts.clone())?;
        if !legacy_state.log.is_empty() {
            store.append_entries(&legacy_state.log)?;
        }
    }

    // Re-open cleanly & verify parity before retiring legacy file to .v020.bak.
    {
        let store = SegmentedRaftStore::open_without_migration(dir, opts.clone())?;
        let verify = store.verify()?;
        if !verify.ok
            || store.current_term() != legacy_state.current_term
            || store.voted_for() != legacy_state.voted_for
            || store.last_log_index() != legacy_state.last_log_index()
            || store.last_log_term() != legacy_state.last_log_term()
        {
            return Err(EngineError::Corruption {
                file: RAFT_STATE_FILE.to_string(),
                offset: 0,
                detail:
                    "migrated segmented store failed parity check against v0.2.0 raft_state.json"
                        .to_string(),
            });
        }
        for expected in &legacy_state.log {
            let actual =
                store
                    .get_entry(expected.index)?
                    .ok_or_else(|| EngineError::Corruption {
                        file: RAFT_MANIFEST_FILE.to_string(),
                        offset: 0,
                        detail: format!("migrated store missing index {}", expected.index),
                    })?;
            if actual != *expected {
                return Err(EngineError::Corruption {
                    file: RAFT_MANIFEST_FILE.to_string(),
                    offset: 0,
                    detail: format!("migrated entry mismatch at index {}", expected.index),
                });
            }
        }
        seg_count = store.segment_count();
    }

    let backup = finalize_legacy_backup(dir, &legacy_path)?;
    Ok(MigrationReport {
        migrated: true,
        entries_migrated: legacy_state.log.len(),
        current_term: legacy_state.current_term,
        voted_for: legacy_state.voted_for,
        segments_created: seg_count,
        backup_path: Some(backup),
    })
}

fn validate_legacy_state(state: &PersistentRaftState) -> Result<()> {
    let mut prev_term = 0u64;
    for (pos, entry) in state.log.iter().enumerate() {
        let expected_idx = (pos as u64) + 1;
        if entry.index != expected_idx {
            return Err(EngineError::Corruption {
                file: RAFT_STATE_FILE.to_string(),
                offset: 0,
                detail: format!(
                    "legacy raft_state log entry at slot {pos} has index {}, expected {expected_idx}",
                    entry.index
                ),
            });
        }
        if entry.term < prev_term || entry.term > state.current_term {
            return Err(EngineError::Corruption {
                file: RAFT_STATE_FILE.to_string(),
                offset: 0,
                detail: format!(
                    "legacy raft_state entry {} has invalid term {} (prev={prev_term}, current_term={})",
                    entry.index, entry.term, state.current_term
                ),
            });
        }
        prev_term = entry.term;
    }
    Ok(())
}

fn finalize_legacy_backup(dir: &Path, legacy_path: &Path) -> Result<String> {
    let backup_path = dir.join(LEGACY_RAFT_BACKUP_FILE);
    std::fs::rename(legacy_path, &backup_path).map_err(|source| EngineError::Io {
        op: "rename legacy raft_state.json to backup",
        source,
    })?;
    sync_dir(dir)?;
    Ok(backup_path.display().to_string())
}
