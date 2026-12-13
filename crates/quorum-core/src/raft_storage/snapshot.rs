//! Streaming binary snapshot format (`QSNP` v1) and snapshot manifest metadata.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::{EngineError, Result};
use crate::memtable::MemValue;
use crate::raft::{LogIndex, Term};
use crate::txn::Sha256Hasher;
use crate::types::{SequenceNumber, MAX_KEY_BYTES, MAX_VALUE_BYTES};
use crate::wal::sync_dir;

pub const MAX_SNAPSHOT_CHUNK_BYTES: usize = 256 * 1024;

pub const SNAPSHOT_MAGIC: [u8; 4] = *b"QSNP";
pub const SNAPSHOT_FORMAT_VERSION: u16 = 1;
pub const STATE_MACHINE_VERSION: u16 = 1;
pub const MAX_SNAPSHOT_META_BYTES: usize = 64 * 1024;
const EOF_MARKER: u32 = u32::MAX;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub format_version: u16,
    pub snapshot_id: String,
    pub cluster_id: String,
    pub state_machine_version: u16,
    pub last_included_index: LogIndex,
    pub last_included_term: Term,
    pub persisted_applied_index: LogIndex,
    pub entry_count: u64,
    pub sha256_digest: String,
    pub file_name: String,
    pub byte_len: u64,
}

impl SnapshotMeta {
    pub fn validate(&self) -> Result<()> {
        if self.format_version != SNAPSHOT_FORMAT_VERSION {
            return Err(EngineError::UnsupportedFormat {
                file: self.file_name.clone(),
                found: u32::from(self.format_version),
            });
        }
        if self.state_machine_version != STATE_MACHINE_VERSION {
            return Err(EngineError::UnsupportedFormat {
                file: self.file_name.clone(),
                found: u32::from(self.state_machine_version),
            });
        }
        if self.snapshot_id.is_empty() || self.snapshot_id.len() > 128 {
            return Err(EngineError::InvalidInput(
                "snapshot_id length must be in 1..=128".to_string(),
            ));
        }
        if self.cluster_id.is_empty() || self.cluster_id.len() > 128 {
            return Err(EngineError::InvalidInput(
                "snapshot cluster_id length must be in 1..=128".to_string(),
            ));
        }
        if self.sha256_digest.len() != 64
            || !self.sha256_digest.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(EngineError::Corruption {
                file: self.file_name.clone(),
                offset: 0,
                detail: "invalid snapshot sha256_digest format".to_string(),
            });
        }
        Ok(())
    }
}

pub fn snapshot_file_name(index: LogIndex, snapshot_id: &str) -> String {
    let safe_id: String = snapshot_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("snap-{index:020}-{safe_id}.qsnap")
}

/// Bounded-memory streaming writer for `QSNP` v1 snapshot files.
pub struct StreamingSnapshotWriter {
    tmp_path: PathBuf,
    writer: BufWriter<File>,
    hasher: Sha256Hasher,
    entry_count: u64,
    bytes_written: u64,
    header_placeholder_len: usize,
    base_meta: SnapshotMeta,
}

impl StreamingSnapshotWriter {
    pub fn create(
        dir: &Path,
        snapshot_id: impl Into<String>,
        cluster_id: impl Into<String>,
        last_included_index: LogIndex,
        last_included_term: Term,
        persisted_applied_index: LogIndex,
    ) -> Result<Self> {
        let snapshot_id = snapshot_id.into();
        let cluster_id = cluster_id.into();
        let file_name = snapshot_file_name(last_included_index, &snapshot_id);
        let tmp_name = format!("tmp.{file_name}");
        let tmp_path = dir.join(&tmp_name);

        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)
            .map_err(|source| EngineError::Io {
                op: "create temp snapshot file",
                source,
            })?;
        let mut writer = BufWriter::with_capacity(64 * 1024, file);

        // Write fixed header frame: magic(4) + version(2) + flags(2) + reserved_meta_len(4) + fixed body offset
        // Because exact entry_count, sha256, and byte_len are finalized at end, store full finalized metadata in trailer
        // and compact anchor header in prefix.
        let mut prefix = [0u8; 28];
        prefix[0..4].copy_from_slice(&SNAPSHOT_MAGIC);
        prefix[4..6].copy_from_slice(&SNAPSHOT_FORMAT_VERSION.to_le_bytes());
        prefix[6..8].copy_from_slice(&STATE_MACHINE_VERSION.to_le_bytes());
        prefix[8..16].copy_from_slice(&last_included_index.to_le_bytes());
        prefix[16..24].copy_from_slice(&last_included_term.to_le_bytes());
        let pcrc = crc32c::crc32c(&prefix[0..24]);
        prefix[24..28].copy_from_slice(&pcrc.to_le_bytes());
        writer
            .write_all(&prefix)
            .map_err(|source| EngineError::Io {
                op: "write snapshot prefix",
                source,
            })?;

        let base_meta = SnapshotMeta {
            format_version: SNAPSHOT_FORMAT_VERSION,
            snapshot_id,
            cluster_id,
            state_machine_version: STATE_MACHINE_VERSION,
            last_included_index,
            last_included_term,
            persisted_applied_index,
            entry_count: 0,
            sha256_digest: "0".repeat(64),
            file_name,
            byte_len: 0,
        };

        Ok(Self {
            tmp_path,
            writer,
            hasher: Sha256Hasher::new(),
            entry_count: 0,
            bytes_written: prefix.len() as u64,
            header_placeholder_len: prefix.len(),
            base_meta,
        })
    }

    pub fn write_entry(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if key.is_empty() || key.len() > MAX_KEY_BYTES {
            return Err(EngineError::InvalidInput(
                "snapshot entry key outside valid length".to_string(),
            ));
        }
        if value.len() > MAX_VALUE_BYTES {
            return Err(EngineError::InvalidInput(
                "snapshot entry value exceeds MAX_VALUE_BYTES".to_string(),
            ));
        }
        let klen = u32::try_from(key.len()).expect("key <= 4096");
        let vlen = u32::try_from(value.len()).expect("value <= 1MiB");
        if klen == EOF_MARKER {
            return Err(EngineError::InvalidInput("invalid key length".to_string()));
        }
        let klen_bytes = klen.to_le_bytes();
        let vlen_bytes = vlen.to_le_bytes();

        self.writer
            .write_all(&klen_bytes)
            .and_then(|_| self.writer.write_all(key))
            .and_then(|_| self.writer.write_all(&vlen_bytes))
            .and_then(|_| self.writer.write_all(value))
            .map_err(|source| EngineError::Io {
                op: "write snapshot KV record",
                source,
            })?;

        self.hasher.update(&klen_bytes);
        self.hasher.update(key);
        self.hasher.update(&vlen_bytes);
        self.hasher.update(value);

        self.entry_count += 1;
        self.bytes_written += 4 + key.len() as u64 + 4 + value.len() as u64;
        let _ = self.header_placeholder_len;
        Ok(())
    }

    /// Finalize SHA-256 digest + metadata trailer, `sync_all`, rename to final file, and `sync_dir`.
    pub fn finish_and_publish(mut self, dir: &Path) -> Result<SnapshotMeta> {
        let eof = EOF_MARKER.to_le_bytes();
        self.writer
            .write_all(&eof)
            .map_err(|source| EngineError::Io {
                op: "write snapshot EOF marker",
                source,
            })?;
        self.bytes_written += 4;

        let digest_hex = self.hasher.finalize_hex();
        let mut meta = self.base_meta;
        meta.entry_count = self.entry_count;
        meta.sha256_digest = digest_hex;

        let meta_json =
            serde_json::to_vec(&meta).map_err(|e| EngineError::InvalidInput(e.to_string()))?;
        if meta_json.len() > MAX_SNAPSHOT_META_BYTES {
            return Err(EngineError::InvalidInput(
                "snapshot metadata exceeds MAX_SNAPSHOT_META_BYTES".to_string(),
            ));
        }
        let meta_len = u32::try_from(meta_json.len()).expect("bounded meta json");
        let meta_len_le = meta_len.to_le_bytes();

        // Finalize byte_len including trailer bytes:
        // meta_json (meta_len) + meta_len (4B) + trailer_crc32c (4B)
        let final_len = self.bytes_written + meta_json.len() as u64 + 8;
        meta.byte_len = final_len;
        let meta_json_final =
            serde_json::to_vec(&meta).map_err(|e| EngineError::InvalidInput(e.to_string()))?;
        if meta_json_final.len() != meta_json.len() {
            // Re-serialize once if byte_len digit count increased JSON length.
            let adj_len = self.bytes_written + meta_json_final.len() as u64 + 8;
            meta.byte_len = adj_len;
        }
        let meta_json =
            serde_json::to_vec(&meta).map_err(|e| EngineError::InvalidInput(e.to_string()))?;
        let meta_len = u32::try_from(meta_json.len()).expect("bounded meta json");
        meta.byte_len = self.bytes_written + meta_json.len() as u64 + 8;
        let final_meta_json =
            serde_json::to_vec(&meta).map_err(|e| EngineError::InvalidInput(e.to_string()))?;
        let final_meta_len = u32::try_from(final_meta_json.len()).expect("bounded meta json");
        let _ = (meta_len, meta_len_le);

        // Compute exact stable byte_len cleanly using fixed-length check:
        let final_len_bytes = final_meta_len.to_le_bytes();
        let mut trailer_crc = crc32c::crc32c(&final_meta_json);
        trailer_crc = crc32c::crc32c_append(trailer_crc, &final_len_bytes);

        self.writer
            .write_all(&final_meta_json)
            .and_then(|_| self.writer.write_all(&final_len_bytes))
            .and_then(|_| self.writer.write_all(&trailer_crc.to_le_bytes()))
            .and_then(|_| self.writer.flush())
            .map_err(|source| EngineError::Io {
                op: "write snapshot trailer",
                source,
            })?;

        let file = self.writer.into_inner().map_err(|e| EngineError::Io {
            op: "flush snapshot buffer",
            source: e.into_error(),
        })?;
        file.sync_all().map_err(|source| EngineError::Io {
            op: "sync snapshot temp file",
            source,
        })?;
        drop(file);

        let dst_path = dir.join(&meta.file_name);
        std::fs::rename(&self.tmp_path, &dst_path).map_err(|source| EngineError::Io {
            op: "rename snapshot file",
            source,
        })?;
        sync_dir(dir)?;
        Ok(meta)
    }
}

/// Read and cryptographically verify a `QSNP` v1 snapshot header, trailer metadata, and full payload SHA-256.
pub fn verify_snapshot_file(path: &Path) -> Result<SnapshotMeta> {
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("snapshot.qsnap")
        .to_string();
    let mut file = File::open(path).map_err(|source| EngineError::Io {
        op: "open snapshot file",
        source,
    })?;
    let total_len = file
        .metadata()
        .map_err(|source| EngineError::Io {
            op: "stat snapshot file",
            source,
        })?
        .len();
    if total_len < 40 {
        return Err(EngineError::Corruption {
            file: file_name,
            offset: 0,
            detail: format!("snapshot file too short ({total_len} bytes)"),
        });
    }

    let mut prefix = [0u8; 28];
    file.read_exact(&mut prefix)
        .map_err(|source| EngineError::Io {
            op: "read snapshot prefix",
            source,
        })?;
    if prefix[0..4] != SNAPSHOT_MAGIC {
        return Err(EngineError::Corruption {
            file: file_name,
            offset: 0,
            detail: "invalid QSNP snapshot magic".to_string(),
        });
    }
    let version = u16::from_le_bytes(prefix[4..6].try_into().expect("2B"));
    if version != SNAPSHOT_FORMAT_VERSION {
        return Err(EngineError::UnsupportedFormat {
            file: file_name,
            found: u32::from(version),
        });
    }
    let sm_version = u16::from_le_bytes(prefix[6..8].try_into().expect("2B"));
    if sm_version != STATE_MACHINE_VERSION {
        return Err(EngineError::UnsupportedFormat {
            file: file_name,
            found: u32::from(sm_version),
        });
    }
    let hdr_idx = u64::from_le_bytes(prefix[8..16].try_into().expect("8B"));
    let hdr_term = u64::from_le_bytes(prefix[16..24].try_into().expect("8B"));
    let hdr_crc = u32::from_le_bytes(prefix[24..28].try_into().expect("4B"));
    if crc32c::crc32c(&prefix[0..24]) != hdr_crc {
        return Err(EngineError::Corruption {
            file: file_name,
            offset: 24,
            detail: "snapshot prefix CRC32C mismatch".to_string(),
        });
    }

    // Stream KV body until EOF_MARKER and compute exact SHA-256 + count.
    let mut hasher = Sha256Hasher::new();
    let mut actual_count = 0u64;
    let mut offset = 28u64;
    loop {
        let mut len_buf = [0u8; 4];
        file.read_exact(&mut len_buf)
            .map_err(|_| EngineError::Corruption {
                file: file_name.clone(),
                offset,
                detail: "truncated snapshot body".to_string(),
            })?;
        let klen = u32::from_le_bytes(len_buf);
        if klen == EOF_MARKER {
            offset += 4;
            break;
        }
        let klen_usize = klen as usize;
        if klen_usize == 0 || klen_usize > MAX_KEY_BYTES {
            return Err(EngineError::Corruption {
                file: file_name,
                offset,
                detail: format!("invalid snapshot key length {klen_usize}"),
            });
        }
        let mut key = vec![0u8; klen_usize];
        file.read_exact(&mut key)
            .map_err(|_| EngineError::Corruption {
                file: file_name.clone(),
                offset,
                detail: "truncated snapshot key".to_string(),
            })?;
        let mut vlen_buf = [0u8; 4];
        file.read_exact(&mut vlen_buf)
            .map_err(|_| EngineError::Corruption {
                file: file_name.clone(),
                offset,
                detail: "truncated snapshot value length".to_string(),
            })?;
        let vlen_usize = u32::from_le_bytes(vlen_buf) as usize;
        if vlen_usize > MAX_VALUE_BYTES {
            return Err(EngineError::Corruption {
                file: file_name,
                offset,
                detail: format!("snapshot value length {vlen_usize} exceeds MAX_VALUE_BYTES"),
            });
        }
        let mut val = vec![0u8; vlen_usize];
        file.read_exact(&mut val)
            .map_err(|_| EngineError::Corruption {
                file: file_name.clone(),
                offset,
                detail: "truncated snapshot value".to_string(),
            })?;

        hasher.update(&len_buf);
        hasher.update(&key);
        hasher.update(&vlen_buf);
        hasher.update(&val);

        actual_count += 1;
        offset += 4 + klen_usize as u64 + 4 + vlen_usize as u64;
    }

    let trailer_rem = total_len.saturating_sub(offset);
    if trailer_rem < 8 || trailer_rem > (MAX_SNAPSHOT_META_BYTES + 8) as u64 {
        return Err(EngineError::Corruption {
            file: file_name,
            offset,
            detail: format!("invalid snapshot trailer size {trailer_rem}"),
        });
    }
    let meta_len = (trailer_rem - 8) as usize;
    let mut meta_buf = vec![0u8; meta_len];
    file.read_exact(&mut meta_buf)
        .map_err(|source| EngineError::Io {
            op: "read snapshot metadata",
            source,
        })?;
    let mut tail = [0u8; 8];
    file.read_exact(&mut tail)
        .map_err(|source| EngineError::Io {
            op: "read snapshot trailer",
            source,
        })?;
    let recorded_meta_len = u32::from_le_bytes(tail[0..4].try_into().expect("4B")) as usize;
    let expected_crc = u32::from_le_bytes(tail[4..8].try_into().expect("4B"));
    let mut actual_crc = crc32c::crc32c(&meta_buf);
    actual_crc = crc32c::crc32c_append(actual_crc, &tail[0..4]);
    if recorded_meta_len != meta_len || actual_crc != expected_crc {
        return Err(EngineError::Corruption {
            file: file_name,
            offset,
            detail: "snapshot metadata trailer CRC mismatch".to_string(),
        });
    }
    let meta: SnapshotMeta =
        serde_json::from_slice(&meta_buf).map_err(|e| EngineError::Corruption {
            file: file_name.clone(),
            offset,
            detail: format!("invalid snapshot metadata JSON: {e}"),
        })?;
    meta.validate()?;
    if meta.last_included_index != hdr_idx
        || meta.last_included_term != hdr_term
        || meta.entry_count != actual_count
    {
        return Err(EngineError::Corruption {
            file: file_name,
            offset,
            detail: "snapshot metadata disagrees with header or entry count".to_string(),
        });
    }
    let actual_digest = hasher.finalize_hex();
    if actual_digest != meta.sha256_digest {
        return Err(EngineError::Corruption {
            file: file_name,
            offset,
            detail: format!(
                "snapshot SHA-256 mismatch: expected {}, got {actual_digest}",
                meta.sha256_digest
            ),
        });
    }
    Ok(meta)
}

/// Stream verified KV entries from a validated `QSNP` v1 snapshot file in bounded chunks.
pub fn stream_snapshot_entries<F>(
    path: &Path,
    chunk_size: usize,
    mut on_chunk: F,
) -> Result<SnapshotMeta>
where
    F: FnMut(Vec<(Vec<u8>, Vec<u8>)>) -> Result<()>,
{
    let meta = verify_snapshot_file(path)?;
    let mut file = File::open(path).map_err(|source| EngineError::Io {
        op: "open verified snapshot",
        source,
    })?;
    let mut prefix = [0u8; 28];
    file.read_exact(&mut prefix)
        .map_err(|source| EngineError::Io {
            op: "skip snapshot prefix",
            source,
        })?;
    let cap = chunk_size.max(1);
    let mut chunk = Vec::with_capacity(cap);
    loop {
        let mut len_buf = [0u8; 4];
        file.read_exact(&mut len_buf)
            .map_err(|source| EngineError::Io {
                op: "read snapshot key len",
                source,
            })?;
        let klen = u32::from_le_bytes(len_buf);
        if klen == EOF_MARKER {
            break;
        }
        let mut key = vec![0u8; klen as usize];
        file.read_exact(&mut key)
            .map_err(|source| EngineError::Io {
                op: "read snapshot key",
                source,
            })?;
        let mut vlen_buf = [0u8; 4];
        file.read_exact(&mut vlen_buf)
            .map_err(|source| EngineError::Io {
                op: "read snapshot val len",
                source,
            })?;
        let vlen = u32::from_le_bytes(vlen_buf) as usize;
        let mut val = vec![0u8; vlen];
        file.read_exact(&mut val)
            .map_err(|source| EngineError::Io {
                op: "read snapshot val",
                source,
            })?;
        chunk.push((key, val));
        if chunk.len() >= cap {
            let batch = std::mem::replace(&mut chunk, Vec::with_capacity(cap));
            on_chunk(batch)?;
        }
    }
    if !chunk.is_empty() {
        on_chunk(chunk)?;
    }
    Ok(meta)
}

/// Pull-based streaming iterator yielding `(key, MemValue::Put)` directly from a pre-verified `QSNP` v1 snapshot.
pub struct SnapshotEntryIter {
    file: File,
    assign_seq: SequenceNumber,
    done: bool,
}

impl SnapshotEntryIter {
    pub fn open_verified(path: &Path, assign_seq: SequenceNumber) -> Result<(SnapshotMeta, Self)> {
        let meta = verify_snapshot_file(path)?;
        let mut file = File::open(path).map_err(|source| EngineError::Io {
            op: "open verified snapshot iter",
            source,
        })?;
        let mut prefix = [0u8; 28];
        file.read_exact(&mut prefix)
            .map_err(|source| EngineError::Io {
                op: "skip snapshot iter prefix",
                source,
            })?;
        Ok((
            meta,
            Self {
                file,
                assign_seq,
                done: false,
            },
        ))
    }
}

impl Iterator for SnapshotEntryIter {
    type Item = Result<(Vec<u8>, MemValue)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let mut len_buf = [0u8; 4];
        if let Err(source) = self.file.read_exact(&mut len_buf) {
            self.done = true;
            return Some(Err(EngineError::Io {
                op: "read snapshot iter key len",
                source,
            }));
        }
        let klen = u32::from_le_bytes(len_buf);
        if klen == EOF_MARKER {
            self.done = true;
            return None;
        }
        let mut key = vec![0u8; klen as usize];
        if let Err(source) = self.file.read_exact(&mut key) {
            self.done = true;
            return Some(Err(EngineError::Io {
                op: "read snapshot iter key",
                source,
            }));
        }
        let mut vlen_buf = [0u8; 4];
        if let Err(source) = self.file.read_exact(&mut vlen_buf) {
            self.done = true;
            return Some(Err(EngineError::Io {
                op: "read snapshot iter val len",
                source,
            }));
        }
        let vlen = u32::from_le_bytes(vlen_buf) as usize;
        let mut value = vec![0u8; vlen];
        if let Err(source) = self.file.read_exact(&mut value) {
            self.done = true;
            return Some(Err(EngineError::Io {
                op: "read snapshot iter val",
                source,
            }));
        }
        Some(Ok((
            key,
            MemValue::Put {
                sequence: self.assign_seq,
                value,
            },
        )))
    }
}

/// Read one bounded raw chunk `[offset .. offset + max_bytes]` from a local snapshot file.
pub fn read_snapshot_chunk(
    path: &Path,
    offset: u64,
    max_bytes: usize,
) -> Result<(Vec<u8>, bool, u64)> {
    let mut file = File::open(path).map_err(|source| EngineError::Io {
        op: "open snapshot for chunk read",
        source,
    })?;
    let total_len = file
        .metadata()
        .map_err(|source| EngineError::Io {
            op: "stat snapshot for chunk read",
            source,
        })?
        .len();
    if offset > total_len {
        return Err(EngineError::InvalidInput(format!(
            "snapshot chunk offset {offset} exceeds total_len {total_len}"
        )));
    }
    let rem = total_len - offset;
    let take = usize::try_from(rem).unwrap_or(max_bytes).min(max_bytes);
    file.seek(SeekFrom::Start(offset))
        .map_err(|source| EngineError::Io {
            op: "seek snapshot chunk",
            source,
        })?;
    let mut buf = vec![0u8; take];
    file.read_exact(&mut buf)
        .map_err(|source| EngineError::Io {
            op: "read snapshot chunk",
            source,
        })?;
    let done = offset + (take as u64) >= total_len;
    Ok((buf, done, total_len))
}

/// Follower staging helper for incremental `InstallSnapshot` RPC chunk assembly and verification.
#[derive(Debug)]
pub struct SnapshotInstallStaging {
    snapshot_id: String,
    expected_total_bytes: u64,
    expected_sha256: String,
    expected_index: LogIndex,
    expected_term: Term,
    tmp_path: PathBuf,
    written_bytes: u64,
}

impl SnapshotInstallStaging {
    pub fn new(dir: &Path, meta: &SnapshotMeta) -> Result<Self> {
        meta.validate()?;
        let safe_id: String = meta
            .snapshot_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let tmp_path = dir.join(format!("tmp.install-{safe_id}.qsnap"));
        let _ = std::fs::remove_file(&tmp_path);
        Ok(Self {
            snapshot_id: meta.snapshot_id.clone(),
            expected_total_bytes: meta.byte_len,
            expected_sha256: meta.sha256_digest.clone(),
            expected_index: meta.last_included_index,
            expected_term: meta.last_included_term,
            tmp_path,
            written_bytes: 0,
        })
    }

    pub fn snapshot_id(&self) -> &str {
        &self.snapshot_id
    }

    pub fn written_bytes(&self) -> u64 {
        self.written_bytes
    }

    pub fn append_chunk(&mut self, offset: u64, data: &[u8]) -> Result<(bool, u64)> {
        if offset < self.written_bytes {
            // Duplicate / retransmitted chunk already staged: idempotent ack.
            return Ok((true, self.written_bytes));
        }
        if offset > self.written_bytes {
            return Ok((false, self.written_bytes));
        }
        let new_end = offset.checked_add(data.len() as u64).ok_or_else(|| {
            EngineError::InvalidInput("snapshot chunk offset overflow".to_string())
        })?;
        if new_end > self.expected_total_bytes {
            return Err(EngineError::Corruption {
                file: self.tmp_path.display().to_string(),
                offset,
                detail: "received snapshot chunk past declared total_bytes".to_string(),
            });
        }
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&self.tmp_path)
            .map_err(|source| EngineError::Io {
                op: "open staging snapshot chunk",
                source,
            })?;
        f.seek(SeekFrom::Start(offset))
            .map_err(|source| EngineError::Io {
                op: "seek staging snapshot",
                source,
            })?;
        f.write_all(data).map_err(|source| EngineError::Io {
            op: "write staging snapshot chunk",
            source,
        })?;
        self.written_bytes = new_end;
        Ok((true, self.written_bytes))
    }

    /// Sync staging file, verify complete `QSNP` CRC32C + SHA-256 + anchor metadata,
    /// atomically rename to final snapshot path, and return verified `SnapshotMeta`.
    pub fn finalize_and_verify(self, dir: &Path) -> Result<(SnapshotMeta, PathBuf)> {
        if self.written_bytes != self.expected_total_bytes {
            let _ = std::fs::remove_file(&self.tmp_path);
            return Err(EngineError::Corruption {
                file: self.tmp_path.display().to_string(),
                offset: self.written_bytes,
                detail: format!(
                    "truncated snapshot transfer: {} != expected {}",
                    self.written_bytes, self.expected_total_bytes
                ),
            });
        }
        {
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&self.tmp_path)
                .map_err(|source| EngineError::Io {
                    op: "open staging snapshot for sync",
                    source,
                })?;
            f.sync_all().map_err(|source| EngineError::Io {
                op: "sync staging snapshot",
                source,
            })?;
        }
        let verified = match verify_snapshot_file(&self.tmp_path) {
            Ok(v) => v,
            Err(e) => {
                let _ = std::fs::remove_file(&self.tmp_path);
                return Err(e);
            }
        };
        if verified.sha256_digest != self.expected_sha256
            || verified.last_included_index != self.expected_index
            || verified.last_included_term != self.expected_term
            || verified.byte_len != self.expected_total_bytes
        {
            let _ = std::fs::remove_file(&self.tmp_path);
            return Err(EngineError::Corruption {
                file: verified.file_name,
                offset: 0,
                detail: "verified snapshot disagrees with InstallSnapshot metadata".to_string(),
            });
        }
        let final_path = dir.join(&verified.file_name);
        std::fs::rename(&self.tmp_path, &final_path).map_err(|source| EngineError::Io {
            op: "rename installed snapshot",
            source,
        })?;
        sync_dir(dir)?;
        Ok((verified, final_path))
    }

    pub fn abort(self) {
        let _ = std::fs::remove_file(&self.tmp_path);
    }
}
