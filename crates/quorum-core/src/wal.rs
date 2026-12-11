use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::{EngineError, Result};
use crate::types::{SequenceNumber, MAX_KEY_BYTES, MAX_VALUE_BYTES};

pub const WAL_MAGIC: [u8; 4] = *b"QWAL";
pub const WAL_VERSION: u16 = 1;
pub const WAL_PREFIX_LEN: usize = 10; // magic (4) + version (2) + record_len (4)
pub const WAL_BODY_HEADER_LEN: usize = 17; // seq (8) + op_tag (1) + key_len (4) + val_len (4)
pub const WAL_CRC_LEN: usize = 4;
pub const MIN_RECORD_LEN: usize = WAL_BODY_HEADER_LEN + 1;
pub const MAX_RECORD_LEN: usize = WAL_BODY_HEADER_LEN + MAX_KEY_BYTES + MAX_VALUE_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OpTag {
    Put = 1,
    Delete = 2,
}

impl OpTag {
    fn from_byte(b: u8) -> Option<Self> {
        match b {
            1 => Some(Self::Put),
            2 => Some(Self::Delete),
            _ => None,
        }
    }

    pub fn from_byte_public(b: u8) -> Option<Self> {
        Self::from_byte(b)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    pub sequence: SequenceNumber,
    pub op: WalOp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedWal {
    pub records: Vec<WalRecord>,
    pub valid_bytes: u64,
    pub truncated_tail_bytes: u64,
}

/// Low-level WAL sink abstraction so tests can inject short writes or sync failures
/// while production always uses [`RealWalFile`].
pub trait WalSink: Send + std::fmt::Debug {
    fn write_all_bytes(&mut self, buf: &[u8]) -> std::io::Result<()>;
    fn sync_all_data(&mut self) -> std::io::Result<()>;
}

#[derive(Debug)]
pub struct RealWalFile {
    file: File,
}

impl RealWalFile {
    pub fn open_append(path: &Path) -> Result<Self> {
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)
            .map_err(|source| EngineError::Io {
                op: "open WAL for append",
                source,
            })?;
        file.seek(SeekFrom::End(0))
            .map_err(|source| EngineError::Io {
                op: "seek WAL end",
                source,
            })?;
        Ok(Self { file })
    }
}

impl WalSink for RealWalFile {
    fn write_all_bytes(&mut self, buf: &[u8]) -> std::io::Result<()> {
        self.file.write_all(buf)
    }

    fn sync_all_data(&mut self) -> std::io::Result<()> {
        self.file.sync_all()
    }
}

pub fn wal_file_name(generation: u64) -> String {
    format!("wal-{generation:08}.log")
}

/// Sync a directory entry so newly created files (such as `wal-00000001.log`) are durable.
/// On non-Unix targets (e.g. Windows), directory handle sync is unsupported and is a no-op
/// because Linux is the Phase 1 durability reference platform.
#[cfg(unix)]
pub fn sync_dir(dir: &Path) -> Result<()> {
    let dir_file = File::open(dir).map_err(|source| EngineError::Io {
        op: "open directory for sync",
        source,
    })?;
    dir_file.sync_all().map_err(|source| EngineError::Io {
        op: "sync directory",
        source,
    })
}

#[cfg(not(unix))]
pub fn sync_dir(_dir: &Path) -> Result<()> {
    Ok(())
}

/// Encode a single [`WalRecord`] into its bounded, little-endian, CRC32C-protected frame.
pub fn encode_frame(record: &WalRecord) -> Result<Vec<u8>> {
    let (op_tag, key, value): (u8, &[u8], &[u8]) = match &record.op {
        WalOp::Put { key, value } => (OpTag::Put as u8, key.as_slice(), value.as_slice()),
        WalOp::Delete { key } => (OpTag::Delete as u8, key.as_slice(), &[]),
    };

    if record.sequence == 0 {
        return Err(EngineError::InvalidInput(
            "WAL sequence number must be >= 1".to_string(),
        ));
    }
    if key.is_empty() || key.len() > MAX_KEY_BYTES {
        return Err(EngineError::InvalidInput(format!(
            "WAL key length {} out of bounds",
            key.len()
        )));
    }
    if value.len() > MAX_VALUE_BYTES {
        return Err(EngineError::InvalidInput(format!(
            "WAL value length {} out of bounds",
            value.len()
        )));
    }

    let record_len = WAL_BODY_HEADER_LEN + key.len() + value.len();
    let total_len = WAL_PREFIX_LEN + record_len + WAL_CRC_LEN;
    let mut buf = Vec::with_capacity(total_len);

    buf.extend_from_slice(&WAL_MAGIC);
    buf.extend_from_slice(&WAL_VERSION.to_le_bytes());
    buf.extend_from_slice(&(record_len as u32).to_le_bytes());
    buf.extend_from_slice(&record.sequence.to_le_bytes());
    buf.push(op_tag);
    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
    buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(value);

    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    debug_assert_eq!(buf.len(), total_len);
    Ok(buf)
}

/// Decode a WAL byte buffer sequentially.
///
/// - Structurally plausible incomplete trailing frames at EOF are reported via
///   `truncated_tail_bytes` so startup can truncate them under exclusive lock.
/// - Complete frames with bad CRC, unsupported versions, impossible lengths/tags,
///   or non-monotonic sequence numbers fail closed with an error.
pub fn decode_wal_bytes(file_name: &str, bytes: &[u8]) -> Result<DecodedWal> {
    let mut records = Vec::new();
    let mut offset: usize = 0;
    let mut prev_seq: SequenceNumber = 0;

    while offset < bytes.len() {
        let remaining = bytes.len() - offset;
        let frame = &bytes[offset..];

        // Check magic bytes even in a partial prefix (< 10 B).
        let magic_check_len = remaining.min(4);
        if frame[..magic_check_len] != WAL_MAGIC[..magic_check_len] {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: offset as u64,
                detail: "invalid WAL magic bytes".to_string(),
            });
        }
        if remaining < 6 {
            if remaining == 5 && frame[4] != (WAL_VERSION as u8) {
                return Err(EngineError::UnsupportedFormat {
                    file: file_name.to_string(),
                    found: frame[4] as u32,
                });
            }
            return Ok(DecodedWal {
                records,
                valid_bytes: offset as u64,
                truncated_tail_bytes: remaining as u64,
            });
        }

        let version = u16::from_le_bytes([frame[4], frame[5]]);
        if version != WAL_VERSION {
            return Err(EngineError::UnsupportedFormat {
                file: file_name.to_string(),
                found: version as u32,
            });
        }

        if remaining < WAL_PREFIX_LEN {
            return Ok(DecodedWal {
                records,
                valid_bytes: offset as u64,
                truncated_tail_bytes: remaining as u64,
            });
        }

        let record_len = u32::from_le_bytes([frame[6], frame[7], frame[8], frame[9]]) as usize;
        if !(MIN_RECORD_LEN..=MAX_RECORD_LEN).contains(&record_len) {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: offset as u64,
                detail: format!("record_len {record_len} out of valid bounds"),
            });
        }

        let total_len = WAL_PREFIX_LEN + record_len + WAL_CRC_LEN;

        // Validate partial body header fields if already present before EOF.
        if remaining >= 18 {
            let seq = u64::from_le_bytes(frame[10..18].try_into().expect("8 bytes"));
            if seq == 0 || seq <= prev_seq {
                return Err(EngineError::Corruption {
                    file: file_name.to_string(),
                    offset: offset as u64,
                    detail: format!("non-monotonic sequence {seq} (previous {prev_seq})"),
                });
            }
        }
        if remaining >= 19 && OpTag::from_byte(frame[18]).is_none() {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: offset as u64,
                detail: format!("invalid operation tag {}", frame[18]),
            });
        }
        if remaining >= 27 {
            let key_len = u32::from_le_bytes(frame[19..23].try_into().expect("4 bytes")) as usize;
            let val_len = u32::from_le_bytes(frame[23..27].try_into().expect("4 bytes")) as usize;
            let op_tag = OpTag::from_byte(frame[18]).expect("checked above");
            if key_len == 0 || key_len > MAX_KEY_BYTES || val_len > MAX_VALUE_BYTES {
                return Err(EngineError::Corruption {
                    file: file_name.to_string(),
                    offset: offset as u64,
                    detail: format!("impossible key_len={key_len} or val_len={val_len}"),
                });
            }
            if op_tag == OpTag::Delete && val_len != 0 {
                return Err(EngineError::Corruption {
                    file: file_name.to_string(),
                    offset: offset as u64,
                    detail: format!("delete record must have val_len=0, found {val_len}"),
                });
            }
            let expected_record_len = WAL_BODY_HEADER_LEN
                .checked_add(key_len)
                .and_then(|v| v.checked_add(val_len));
            if expected_record_len != Some(record_len) {
                return Err(EngineError::Corruption {
                    file: file_name.to_string(),
                    offset: offset as u64,
                    detail: format!(
                        "inconsistent lengths: record_len={record_len}, key_len={key_len}, val_len={val_len}"
                    ),
                });
            }
        }

        if remaining < total_len {
            // Structurally plausible incomplete final WAL frame at EOF.
            return Ok(DecodedWal {
                records,
                valid_bytes: offset as u64,
                truncated_tail_bytes: remaining as u64,
            });
        }

        // Complete frame: verify CRC32C and fail closed on mismatch.
        let crc_start = WAL_PREFIX_LEN + record_len;
        let expected_crc = u32::from_le_bytes(
            frame[crc_start..crc_start + WAL_CRC_LEN]
                .try_into()
                .expect("4 bytes"),
        );
        let actual_crc = crc32c::crc32c(&frame[..crc_start]);
        if actual_crc != expected_crc {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: offset as u64,
                detail: format!(
                    "CRC32C mismatch (expected {expected_crc:#010x}, actual {actual_crc:#010x})"
                ),
            });
        }

        let seq = u64::from_le_bytes(frame[10..18].try_into().expect("8 bytes"));
        let op_tag = OpTag::from_byte(frame[18]).expect("checked above");
        let key_len = u32::from_le_bytes(frame[19..23].try_into().expect("4 bytes")) as usize;
        let val_len = u32::from_le_bytes(frame[23..27].try_into().expect("4 bytes")) as usize;
        let key_start = 27;
        let val_start = key_start + key_len;
        let key = frame[key_start..val_start].to_vec();
        let op = match op_tag {
            OpTag::Put => WalOp::Put {
                key,
                value: frame[val_start..val_start + val_len].to_vec(),
            },
            OpTag::Delete => WalOp::Delete { key },
        };

        records.push(WalRecord { sequence: seq, op });
        prev_seq = seq;
        offset += total_len;
    }

    Ok(DecodedWal {
        records,
        valid_bytes: offset as u64,
        truncated_tail_bytes: 0,
    })
}

/// Read, validate, and optionally truncate an incomplete trailing WAL frame under lock.
pub fn recover_wal_file(path: &Path, truncate_tail: bool) -> Result<DecodedWal> {
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("wal.log")
        .to_string();

    let mut file = OpenOptions::new()
        .read(true)
        .write(truncate_tail)
        .open(path)
        .map_err(|source| EngineError::Io {
            op: "open WAL for recovery",
            source,
        })?;

    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|source| EngineError::Io {
            op: "read WAL",
            source,
        })?;

    let decoded = decode_wal_bytes(&file_name, &bytes)?;
    if truncate_tail && decoded.truncated_tail_bytes > 0 {
        file.set_len(decoded.valid_bytes)
            .map_err(|source| EngineError::Io {
                op: "truncate incomplete WAL tail",
                source,
            })?;
        file.sync_all().map_err(|source| EngineError::Io {
            op: "sync truncated WAL",
            source,
        })?;
    }

    Ok(decoded)
}

/// Locate all `wal-<gen>.log` files sorted in ascending generation order.
pub fn list_wal_files(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let entries = std::fs::read_dir(dir).map_err(|source| EngineError::Io {
        op: "read database directory",
        source,
    })?;

    let mut files: Vec<(u64, PathBuf)> = Vec::new();
    for entry_res in entries {
        let entry = entry_res.map_err(|source| EngineError::Io {
            op: "iterate database directory",
            source,
        })?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if let Some(rest) = name_str
            .strip_prefix("wal-")
            .and_then(|s| s.strip_suffix(".log"))
        {
            if rest.len() == 8 && rest.bytes().all(|b| b.is_ascii_digit()) {
                if let Ok(gen_id) = rest.parse::<u64>() {
                    files.push((gen_id, entry.path()));
                }
            }
        }
    }
    files.sort_by_key(|(gen_id, _)| *gen_id);
    Ok(files)
}

/// Locate the active WAL generation file in `dir`, or return `None` if none exists.
pub fn find_latest_wal(dir: &Path) -> Result<Option<(u64, PathBuf)>> {
    Ok(list_wal_files(dir)?.into_iter().last())
}
