//! Controlled offline cluster-wide disaster-recovery bootstrap from verified `QSNP` snapshots.
//!
//! Distinguishes disaster-recovery cluster bootstrap from:
//! 1. In-cluster Raft `InstallSnapshot` RPC catch-up (`raft_storage::snapshot`), and
//! 2. Application-level exports (`WireRequest::SnapshotExport`).

use std::path::Path;

use crate::error::{EngineError, Result};
use crate::raft::LogIndex;
use crate::txn::{AppliedRaftState, APPLIED_RAFT_KEY};
use crate::types::{EngineOptions, MAX_KEY_BYTES, MAX_VALUE_BYTES};
use crate::wal::sync_dir;
use crate::Engine;

use super::hard_state::{RaftHardState, HARD_STATE_VERSION};
use super::manifest::{RaftManifest, RAFT_MANIFEST_VERSION};
use super::snapshot::{verify_snapshot_file, SnapshotMeta, STATE_MACHINE_VERSION};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisasterRecoveryReport {
    pub data_dir: String,
    pub cluster_id: String,
    pub snapshot_id: String,
    pub last_included_index: LogIndex,
    pub last_included_term: u64,
    pub entry_count: u64,
    pub sha256_digest: String,
}

/// Bootstrap an empty cluster member data directory offline from a verified `QSNP` snapshot file.
///
/// Guarantees:
/// - Rejects nonempty / already-initialized target directories (fails closed).
/// - Verifies full `QSNP` CRC32C, format/state-machine versions, `cluster_id`, and SHA-256.
/// - Validates allowed keyspaces (`u:`, `o:`, `s:applied_raft`) and rejects duplicate keys.
/// - Builds restored LSM + Raft state in a staging directory and atomically activates on success,
///   cleaning up staging files cleanly on any failure or disk-full error.
pub fn bootstrap_node_from_qsnap(
    target_dir: impl AsRef<Path>,
    snapshot_path: impl AsRef<Path>,
    expected_cluster_id: &str,
) -> Result<DisasterRecoveryReport> {
    let target_dir = target_dir.as_ref();
    let snapshot_path = snapshot_path.as_ref();

    if expected_cluster_id.is_empty() || expected_cluster_id.len() > 128 {
        return Err(EngineError::InvalidInput(
            "expected_cluster_id length must be in 1..=128".to_string(),
        ));
    }

    let meta = verify_snapshot_file(snapshot_path)?;
    if meta.cluster_id != expected_cluster_id {
        return Err(EngineError::InvalidInput(format!(
            "snapshot cluster_id '{}' does not match target cluster_id '{expected_cluster_id}'",
            meta.cluster_id
        )));
    }
    if meta.state_machine_version != STATE_MACHINE_VERSION {
        return Err(EngineError::UnsupportedFormat {
            file: meta.file_name.clone(),
            found: u32::from(meta.state_machine_version),
        });
    }

    ensure_clean_target_dir(target_dir)?;

    let parent = target_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(|source| EngineError::Io {
        op: "create parent dir for disaster recovery",
        source,
    })?;

    let stage_name = format!(
        "tmp.qdb-restore-{}-{}",
        std::process::id(),
        target_dir
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("node")
    );
    let stage_dir = parent.join(stage_name);
    let _ = std::fs::remove_dir_all(&stage_dir);

    let res = stage_and_populate(&stage_dir, snapshot_path, &meta);
    if let Err(e) = res {
        let _ = std::fs::remove_dir_all(&stage_dir);
        return Err(e);
    }

    // If an empty `target_dir` already existed, remove it atomically right before renaming staging.
    if target_dir.exists() {
        if let Err(source) = std::fs::remove_dir(target_dir) {
            let _ = std::fs::remove_dir_all(&stage_dir);
            return Err(EngineError::Io {
                op: "remove empty target_dir before atomic restore publish",
                source,
            });
        }
    }
    if let Err(source) = std::fs::rename(&stage_dir, target_dir) {
        let _ = std::fs::remove_dir_all(&stage_dir);
        return Err(EngineError::Io {
            op: "publish staged disaster recovery directory",
            source,
        });
    }
    let _ = sync_dir(parent);
    sync_dir(target_dir)?;

    Ok(DisasterRecoveryReport {
        data_dir: target_dir.display().to_string(),
        cluster_id: meta.cluster_id,
        snapshot_id: meta.snapshot_id,
        last_included_index: meta.last_included_index,
        last_included_term: meta.last_included_term,
        entry_count: meta.entry_count,
        sha256_digest: meta.sha256_digest,
    })
}

fn ensure_clean_target_dir(target_dir: &Path) -> Result<()> {
    if !target_dir.exists() {
        return Ok(());
    }
    let mut rd = std::fs::read_dir(target_dir).map_err(|source| EngineError::Io {
        op: "inspect target disaster recovery dir",
        source,
    })?;
    if let Some(first) = rd.next() {
        let entry = first.map_err(|source| EngineError::Io {
            op: "read target disaster recovery entry",
            source,
        })?;
        return Err(EngineError::InvalidInput(format!(
            "target cluster directory {} is not empty (contains {}); offline restore requires an empty directory",
            target_dir.display(),
            entry.file_name().to_string_lossy()
        )));
    }
    Ok(())
}

fn stage_and_populate(stage_dir: &Path, src_snap: &Path, meta: &SnapshotMeta) -> Result<()> {
    std::fs::create_dir_all(stage_dir).map_err(|source| EngineError::Io {
        op: "create staging dir for restore",
        source,
    })?;

    // Validate all snapshot keys strictly for allowed namespaces and uniqueness in O(1) RAM.
    let mut prev_key: Option<Vec<u8>> = None;
    super::snapshot::stream_snapshot_entries(src_snap, 1024, |batch| {
        for (k, v) in batch {
            if k.is_empty() || k.len() > MAX_KEY_BYTES || v.len() > MAX_VALUE_BYTES {
                return Err(EngineError::Corruption {
                    file: meta.file_name.clone(),
                    offset: 0,
                    detail: "snapshot entry exceeds key/value limits".to_string(),
                });
            }
            if !(k.starts_with(b"u:") || k.starts_with(b"o:") || k.as_slice() == APPLIED_RAFT_KEY) {
                return Err(EngineError::Corruption {
                    file: meta.file_name.clone(),
                    offset: 0,
                    detail: format!(
                        "snapshot contains invalid internal namespace key '{}'",
                        String::from_utf8_lossy(&k)
                    ),
                });
            }
            if let Some(ref prev) = prev_key {
                if prev == &k {
                    return Err(EngineError::Corruption {
                        file: meta.file_name.clone(),
                        offset: 0,
                        detail: "snapshot contains duplicate key".to_string(),
                    });
                }
                if prev > &k {
                    return Err(EngineError::Corruption {
                        file: meta.file_name.clone(),
                        offset: 0,
                        detail: "snapshot keys are not strictly sorted".to_string(),
                    });
                }
            }
            prev_key = Some(k);
        }
        Ok(())
    })?;

    let staged_snap_path = stage_dir.join(&meta.file_name);
    std::fs::copy(src_snap, &staged_snap_path).map_err(|source| EngineError::Io {
        op: "copy verified snapshot into staging dir",
        source,
    })?;
    {
        let f = std::fs::File::open(&staged_snap_path).map_err(|source| EngineError::Io {
            op: "open staged snapshot for sync",
            source,
        })?;
        f.sync_all().map_err(|source| EngineError::Io {
            op: "sync staged snapshot",
            source,
        })?;
    }

    {
        let eng = Engine::open(stage_dir, EngineOptions::default())?;
        eng.install_snapshot_from_qsnap(&staged_snap_path)?;
        // Ensure s:applied_raft reflects the restored snapshot index/term cleanly.
        let marker = AppliedRaftState {
            last_applied_index: meta.last_included_index,
            last_applied_term: meta.last_included_term,
        };
        let marker_bytes =
            serde_json::to_vec(&marker).map_err(|e| EngineError::InvalidInput(e.to_string()))?;
        eng.apply_batch(vec![crate::types::WriteOp::Put {
            key: APPLIED_RAFT_KEY.to_vec(),
            value: marker_bytes,
        }])?;
        eng.flush()?;
        eng.close()?;
    }

    let hs = RaftHardState {
        format_version: HARD_STATE_VERSION,
        cluster_id: meta.cluster_id.clone(),
        current_term: meta.last_included_term,
        voted_for: None,
    };
    hs.save_atomic(stage_dir, None)?;

    let manifest = RaftManifest {
        format_version: RAFT_MANIFEST_VERSION,
        cluster_id: meta.cluster_id.clone(),
        first_retained_index: meta.last_included_index + 1,
        next_segment_id: 1,
        segments: Vec::new(),
        snapshot: Some(meta.clone()),
        retained_prior_snapshot: None,
    };
    manifest.save_atomic(stage_dir, None)?;
    Ok(())
}
