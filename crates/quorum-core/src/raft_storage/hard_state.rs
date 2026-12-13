//! Separated atomic persistence for Raft hard state (`current_term`, `voted_for`, `cluster_id`).

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;

use crate::error::{EngineError, Result};
use crate::raft::{NodeId, Term};
use crate::wal::sync_dir;

use super::{trigger_failpoint, RaftStorageFailpoint, RaftStorageFailpointHook};

pub const RAFT_HARD_STATE_FILE: &str = "raft_hard_state.bin";
pub const TMP_HARD_STATE_FILE: &str = "tmp.raft_hard_state";
pub const HARD_STATE_MAGIC: [u8; 4] = *b"QRHS";
pub const HARD_STATE_VERSION: u16 = 1;
pub const MAX_CLUSTER_ID_BYTES: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftHardState {
    pub format_version: u16,
    pub cluster_id: String,
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
}

impl Default for RaftHardState {
    fn default() -> Self {
        Self {
            format_version: HARD_STATE_VERSION,
            cluster_id: "quorumdb-default".to_string(),
            current_term: 0,
            voted_for: None,
        }
    }
}

impl RaftHardState {
    pub fn with_cluster(cluster_id: impl Into<String>) -> Result<Self> {
        let cluster_id = cluster_id.into();
        if cluster_id.is_empty() || cluster_id.len() > MAX_CLUSTER_ID_BYTES {
            return Err(EngineError::InvalidInput(format!(
                "cluster_id length must be in 1..={MAX_CLUSTER_ID_BYTES}"
            )));
        }
        Ok(Self {
            format_version: HARD_STATE_VERSION,
            cluster_id,
            current_term: 0,
            voted_for: None,
        })
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        if self.cluster_id.is_empty() || self.cluster_id.len() > MAX_CLUSTER_ID_BYTES {
            return Err(EngineError::InvalidInput(format!(
                "cluster_id length must be in 1..={MAX_CLUSTER_ID_BYTES}"
            )));
        }
        let cid_len = u16::try_from(self.cluster_id.len())
            .map_err(|_| EngineError::InvalidInput("cluster_id exceeds u16".to_string()))?;
        let mut buf = Vec::with_capacity(27 + self.cluster_id.len() + 4);
        buf.extend_from_slice(&HARD_STATE_MAGIC);
        buf.extend_from_slice(&self.format_version.to_le_bytes());
        buf.extend_from_slice(&0u16.to_le_bytes());
        buf.extend_from_slice(&self.current_term.to_le_bytes());
        match self.voted_for {
            Some(v) => {
                buf.push(1);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            None => {
                buf.push(0);
                buf.extend_from_slice(&0u64.to_le_bytes());
            }
        }
        buf.extend_from_slice(&cid_len.to_le_bytes());
        buf.extend_from_slice(self.cluster_id.as_bytes());
        let crc = crc32c::crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        Ok(buf)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        // Header (8B) + current_term (8B) + has_vote (1B) + voted_for (8B) + cid_len (2B) + crc (4B) = 31B minimum
        if bytes.len() < 31 {
            return Err(EngineError::Corruption {
                file: RAFT_HARD_STATE_FILE.to_string(),
                offset: 0,
                detail: format!("hard state truncated ({} bytes < 31)", bytes.len()),
            });
        }
        if bytes[0..4] != HARD_STATE_MAGIC {
            return Err(EngineError::Corruption {
                file: RAFT_HARD_STATE_FILE.to_string(),
                offset: 0,
                detail: "invalid raft hard state magic".to_string(),
            });
        }
        let version = u16::from_le_bytes(bytes[4..6].try_into().expect("2B"));
        if version != HARD_STATE_VERSION {
            return Err(EngineError::UnsupportedFormat {
                file: RAFT_HARD_STATE_FILE.to_string(),
                found: u32::from(version),
            });
        }
        let flags = u16::from_le_bytes(bytes[6..8].try_into().expect("2B"));
        if flags != 0 {
            return Err(EngineError::Corruption {
                file: RAFT_HARD_STATE_FILE.to_string(),
                offset: 6,
                detail: format!("unexpected hard state flags {flags}"),
            });
        }
        let current_term = Term::from_le_bytes(bytes[8..16].try_into().expect("8B"));
        let has_vote = bytes[16];
        let voted_raw = NodeId::from_le_bytes(bytes[17..25].try_into().expect("8B"));
        let voted_for = match has_vote {
            0 => None,
            1 => Some(voted_raw),
            other => {
                return Err(EngineError::Corruption {
                    file: RAFT_HARD_STATE_FILE.to_string(),
                    offset: 16,
                    detail: format!("invalid has_vote tag {other}"),
                });
            }
        };
        let cid_len = u16::from_le_bytes(bytes[25..27].try_into().expect("2B")) as usize;
        if cid_len == 0 || cid_len > MAX_CLUSTER_ID_BYTES || 27 + cid_len + 4 != bytes.len() {
            return Err(EngineError::Corruption {
                file: RAFT_HARD_STATE_FILE.to_string(),
                offset: 25,
                detail: "invalid cluster_id length in hard state".to_string(),
            });
        }
        let crc_pos = 27 + cid_len;
        let expected_crc = u32::from_le_bytes(bytes[crc_pos..crc_pos + 4].try_into().expect("4B"));
        if crc32c::crc32c(&bytes[..crc_pos]) != expected_crc {
            return Err(EngineError::Corruption {
                file: RAFT_HARD_STATE_FILE.to_string(),
                offset: crc_pos as u64,
                detail: "raft hard state CRC32C mismatch".to_string(),
            });
        }
        let cluster_id = String::from_utf8(bytes[27..crc_pos].to_vec()).map_err(|_| {
            EngineError::Corruption {
                file: RAFT_HARD_STATE_FILE.to_string(),
                offset: 27,
                detail: "non-UTF-8 cluster_id in hard state".to_string(),
            }
        })?;
        Ok(Self {
            format_version: version,
            cluster_id,
            current_term,
            voted_for,
        })
    }

    pub fn save_atomic(
        &self,
        dir: &Path,
        failpoint: Option<&RaftStorageFailpointHook>,
    ) -> Result<()> {
        let encoded = self.encode()?;
        let tmp = dir.join(TMP_HARD_STATE_FILE);
        let dst = dir.join(RAFT_HARD_STATE_FILE);

        trigger_failpoint(failpoint, RaftStorageFailpoint::HardStateWrite)?;
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|source| EngineError::Io {
                op: "create tmp.raft_hard_state",
                source,
            })?;
        f.write_all(&encoded).map_err(|source| EngineError::Io {
            op: "write tmp.raft_hard_state",
            source,
        })?;
        trigger_failpoint(failpoint, RaftStorageFailpoint::HardStateSync)?;
        f.sync_all().map_err(|source| EngineError::Io {
            op: "sync tmp.raft_hard_state",
            source,
        })?;
        drop(f);

        trigger_failpoint(failpoint, RaftStorageFailpoint::HardStateRename)?;
        std::fs::rename(&tmp, &dst).map_err(|source| EngineError::Io {
            op: "rename tmp.raft_hard_state",
            source,
        })?;
        sync_dir(dir)
    }

    pub fn load_if_exists(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(RAFT_HARD_STATE_FILE);
        if !path.exists() {
            return Ok(None);
        }
        let mut file = File::open(&path).map_err(|source| EngineError::Io {
            op: "open raft_hard_state",
            source,
        })?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|source| EngineError::Io {
                op: "read raft_hard_state",
                source,
            })?;
        Self::decode(&bytes).map(Some)
    }
}
