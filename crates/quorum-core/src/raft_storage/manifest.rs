//! Atomic Raft storage manifest (`raft_manifest.bin`, `"QRRM"` v1).

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::{EngineError, Result};
use crate::raft::LogIndex;
use crate::wal::sync_dir;

use super::snapshot::SnapshotMeta;
use super::{trigger_failpoint, RaftStorageFailpoint, RaftStorageFailpointHook};

pub const RAFT_MANIFEST_FILE: &str = "raft_manifest.bin";
pub const TMP_RAFT_MANIFEST_FILE: &str = "tmp.raft_manifest";
pub const RAFT_MANIFEST_MAGIC: [u8; 4] = *b"QRRM";
pub const RAFT_MANIFEST_VERSION: u16 = 1;
pub const MAX_RAFT_MANIFEST_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentMeta {
    pub segment_id: u64,
    pub file_name: String,
    pub first_index: LogIndex,
    /// Inclusive last index sealed in this segment (`first_index - 1` when newly allocated/active empty).
    pub last_index: LogIndex,
    pub sealed: bool,
    pub byte_len: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftManifest {
    pub format_version: u16,
    pub cluster_id: String,
    pub first_retained_index: LogIndex,
    pub next_segment_id: u64,
    pub segments: Vec<SegmentMeta>,
    pub snapshot: Option<SnapshotMeta>,
    #[serde(default)]
    pub retained_prior_snapshot: Option<String>,
}

impl RaftManifest {
    pub fn empty(cluster_id: impl Into<String>) -> Self {
        Self {
            format_version: RAFT_MANIFEST_VERSION,
            cluster_id: cluster_id.into(),
            first_retained_index: 1,
            next_segment_id: 1,
            segments: Vec::new(),
            snapshot: None,
            retained_prior_snapshot: None,
        }
    }

    pub fn save_atomic(
        &self,
        dir: &Path,
        failpoint: Option<&RaftStorageFailpointHook>,
    ) -> Result<()> {
        let payload =
            serde_json::to_vec(self).map_err(|e| EngineError::InvalidInput(e.to_string()))?;
        if payload.len() > MAX_RAFT_MANIFEST_BYTES {
            return Err(EngineError::InvalidInput(format!(
                "raft_manifest size {} exceeds limit {MAX_RAFT_MANIFEST_BYTES}",
                payload.len()
            )));
        }
        let len_u32 = u32::try_from(payload.len())
            .map_err(|_| EngineError::InvalidInput("raft_manifest exceeds u32".to_string()))?;

        let mut buf = Vec::with_capacity(12 + payload.len() + 4);
        buf.extend_from_slice(&RAFT_MANIFEST_MAGIC);
        buf.extend_from_slice(&RAFT_MANIFEST_VERSION.to_le_bytes());
        buf.extend_from_slice(&0u16.to_le_bytes());
        buf.extend_from_slice(&len_u32.to_le_bytes());
        buf.extend_from_slice(&payload);
        let crc = crc32c::crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());

        let tmp = dir.join(TMP_RAFT_MANIFEST_FILE);
        let dst = dir.join(RAFT_MANIFEST_FILE);

        trigger_failpoint(failpoint, RaftStorageFailpoint::ManifestWrite)?;
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|source| EngineError::Io {
                op: "create tmp.raft_manifest",
                source,
            })?;
        f.write_all(&buf).map_err(|source| EngineError::Io {
            op: "write tmp.raft_manifest",
            source,
        })?;
        trigger_failpoint(failpoint, RaftStorageFailpoint::ManifestSync)?;
        f.sync_all().map_err(|source| EngineError::Io {
            op: "sync tmp.raft_manifest",
            source,
        })?;
        drop(f);

        trigger_failpoint(failpoint, RaftStorageFailpoint::ManifestRename)?;
        std::fs::rename(&tmp, &dst).map_err(|source| EngineError::Io {
            op: "rename tmp.raft_manifest",
            source,
        })?;
        trigger_failpoint(failpoint, RaftStorageFailpoint::ManifestDirSync)?;
        sync_dir(dir)
    }

    pub fn load_if_exists(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(RAFT_MANIFEST_FILE);
        if !path.exists() {
            return Ok(None);
        }
        let mut f = File::open(&path).map_err(|source| EngineError::Io {
            op: "open raft_manifest.bin",
            source,
        })?;
        let mut bytes = Vec::new();
        f.read_to_end(&mut bytes)
            .map_err(|source| EngineError::Io {
                op: "read raft_manifest.bin",
                source,
            })?;
        if bytes.len() < 16 || bytes[0..4] != RAFT_MANIFEST_MAGIC {
            return Err(EngineError::Corruption {
                file: RAFT_MANIFEST_FILE.to_string(),
                offset: 0,
                detail: "invalid raft_manifest magic/header".to_string(),
            });
        }
        let version = u16::from_le_bytes(bytes[4..6].try_into().expect("2B"));
        if version != RAFT_MANIFEST_VERSION {
            return Err(EngineError::UnsupportedFormat {
                file: RAFT_MANIFEST_FILE.to_string(),
                found: u32::from(version),
            });
        }
        let flags = u16::from_le_bytes(bytes[6..8].try_into().expect("2B"));
        if flags != 0 {
            return Err(EngineError::Corruption {
                file: RAFT_MANIFEST_FILE.to_string(),
                offset: 6,
                detail: format!("unexpected raft_manifest flags {flags}"),
            });
        }
        let len = u32::from_le_bytes(bytes[8..12].try_into().expect("4B")) as usize;
        if len > MAX_RAFT_MANIFEST_BYTES || 12 + len + 4 != bytes.len() {
            return Err(EngineError::Corruption {
                file: RAFT_MANIFEST_FILE.to_string(),
                offset: 8,
                detail: "invalid raft_manifest payload length".to_string(),
            });
        }
        let crc_pos = 12 + len;
        let expected_crc = u32::from_le_bytes(bytes[crc_pos..crc_pos + 4].try_into().expect("4B"));
        if crc32c::crc32c(&bytes[..crc_pos]) != expected_crc {
            return Err(EngineError::Corruption {
                file: RAFT_MANIFEST_FILE.to_string(),
                offset: crc_pos as u64,
                detail: "raft_manifest CRC32C mismatch".to_string(),
            });
        }
        let manifest: Self =
            serde_json::from_slice(&bytes[12..crc_pos]).map_err(|e| EngineError::Corruption {
                file: RAFT_MANIFEST_FILE.to_string(),
                offset: 12,
                detail: format!("invalid raft_manifest JSON: {e}"),
            })?;
        if manifest.format_version != RAFT_MANIFEST_VERSION {
            return Err(EngineError::UnsupportedFormat {
                file: RAFT_MANIFEST_FILE.to_string(),
                found: u32::from(manifest.format_version),
            });
        }
        Ok(Some(manifest))
    }
}
