use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::{EngineError, Result};
use crate::types::SequenceNumber;
use crate::wal::sync_dir;

pub const MANIFEST_FILE_NAME: &str = "MANIFEST";
pub const MANIFEST_MAGIC: [u8; 4] = *b"QMAN";
pub const MANIFEST_VERSION: u32 = 1;
pub const MAX_MANIFEST_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestTableRef {
    pub id: u64,
    pub min_seq: SequenceNumber,
    pub max_seq: SequenceNumber,
    pub entry_count: u64,
    pub file_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestData {
    pub checkpoint_sequence: SequenceNumber,
    pub active_wal_generation: u64,
    pub next_sstable_id: u64,
    /// Ordered oldest-to-newest.
    pub active_sstables: Vec<ManifestTableRef>,
}

impl Default for ManifestData {
    fn default() -> Self {
        Self {
            checkpoint_sequence: 0,
            active_wal_generation: 1,
            next_sstable_id: 1,
            active_sstables: Vec::new(),
        }
    }
}

pub fn encode_manifest(data: &ManifestData) -> Result<Vec<u8>> {
    let payload = serde_json::to_vec(data).map_err(|e| EngineError::InvalidInput(e.to_string()))?;
    if payload.len() > MAX_MANIFEST_PAYLOAD_BYTES {
        return Err(EngineError::InvalidInput(
            "manifest payload exceeds maximum bound".to_string(),
        ));
    }

    let mut buf = Vec::with_capacity(12 + payload.len() + 4);
    buf.extend_from_slice(&MANIFEST_MAGIC);
    buf.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(&payload);
    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    Ok(buf)
}

pub fn decode_manifest(bytes: &[u8]) -> Result<ManifestData> {
    if bytes.len() < 16 {
        return Err(EngineError::Corruption {
            file: MANIFEST_FILE_NAME.to_string(),
            offset: 0,
            detail: "manifest smaller than minimum 16-byte envelope".to_string(),
        });
    }
    if bytes[0..4] != MANIFEST_MAGIC {
        return Err(EngineError::Corruption {
            file: MANIFEST_FILE_NAME.to_string(),
            offset: 0,
            detail: "invalid manifest magic bytes".to_string(),
        });
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().expect("4 bytes"));
    if version != MANIFEST_VERSION {
        return Err(EngineError::UnsupportedFormat {
            file: MANIFEST_FILE_NAME.to_string(),
            found: version,
        });
    }
    let payload_len = u32::from_le_bytes(bytes[8..12].try_into().expect("4 bytes")) as usize;
    if payload_len > MAX_MANIFEST_PAYLOAD_BYTES || 12 + payload_len + 4 != bytes.len() {
        return Err(EngineError::Corruption {
            file: MANIFEST_FILE_NAME.to_string(),
            offset: 8,
            detail: format!("invalid manifest payload_len {payload_len}"),
        });
    }

    let crc_offset = 12 + payload_len;
    let expected_crc = u32::from_le_bytes(
        bytes[crc_offset..crc_offset + 4]
            .try_into()
            .expect("4 bytes"),
    );
    let actual_crc = crc32c::crc32c(&bytes[..crc_offset]);
    if actual_crc != expected_crc {
        return Err(EngineError::Corruption {
            file: MANIFEST_FILE_NAME.to_string(),
            offset: crc_offset as u64,
            detail: "manifest CRC32C mismatch".to_string(),
        });
    }

    let data: ManifestData =
        serde_json::from_slice(&bytes[12..crc_offset]).map_err(|e| EngineError::Corruption {
            file: MANIFEST_FILE_NAME.to_string(),
            offset: 12,
            detail: format!("invalid manifest JSON: {e}"),
        })?;
    if data.active_wal_generation == 0 || data.next_sstable_id == 0 {
        return Err(EngineError::Corruption {
            file: MANIFEST_FILE_NAME.to_string(),
            offset: 12,
            detail: "manifest wal generation or next_sstable_id must be >= 1".to_string(),
        });
    }
    Ok(data)
}

/// Load `MANIFEST` if present, or return `None` when no manifest has been published yet.
pub fn load_manifest_if_exists(dir: &Path) -> Result<Option<ManifestData>> {
    let path = dir.join(MANIFEST_FILE_NAME);
    if !path.exists() {
        return Ok(None);
    }
    let mut file = File::open(&path).map_err(|source| EngineError::Io {
        op: "open MANIFEST",
        source,
    })?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|source| EngineError::Io {
            op: "read MANIFEST",
            source,
        })?;
    decode_manifest(&bytes).map(Some)
}

/// Write temp manifest, `sync_all`, atomic `rename` to `MANIFEST`, and `sync_dir`.
pub fn publish_manifest(dir: &Path, data: &ManifestData) -> Result<()> {
    publish_manifest_with_hook(dir, data, |_| Ok(()))
}

/// Publish `MANIFEST` atomically while invoking `on_stage` at rename/dir-sync boundaries.
pub fn publish_manifest_with_hook<F>(dir: &Path, data: &ManifestData, on_stage: F) -> Result<()>
where
    F: Fn(&'static str) -> Result<()>,
{
    let encoded = encode_manifest(data)?;
    let tmp_path = dir.join("tmp.MANIFEST");
    let final_path = dir.join(MANIFEST_FILE_NAME);

    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp_path)
        .map_err(|source| EngineError::Io {
            op: "create tmp.MANIFEST",
            source,
        })?;
    file.write_all(&encoded).map_err(|source| EngineError::Io {
        op: "write tmp.MANIFEST",
        source,
    })?;
    file.sync_all().map_err(|source| EngineError::Io {
        op: "sync tmp.MANIFEST",
        source,
    })?;
    drop(file);

    on_stage("rename")?;
    std::fs::rename(&tmp_path, &final_path).map_err(|source| EngineError::Io {
        op: "rename tmp.MANIFEST",
        source,
    })?;

    on_stage("dir_sync")?;
    sync_dir(dir)
}
