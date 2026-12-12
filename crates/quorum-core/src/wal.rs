use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::{EngineError, Result};
use crate::types::{
    validate_key, validate_value, SequenceNumber, WriteOp, MAX_BATCH_OPS, MAX_KEY_BYTES,
    MAX_VALUE_BYTES,
};

pub const WAL_MAGIC: [u8; 4] = *b"QWAL";
pub const WAL_VERSION: u16 = 1;
pub const WAL_PREFIX_LEN: usize = 10; // magic (4) + version (2) + record_len (4)
pub const WAL_BODY_HEADER_LEN: usize = 17; // seq (8) + op_tag (1) + key_len (4) + val_len (4)
pub const WAL_BATCH_HEADER_LEN: usize = 13; // seq (8) + op_tag (1) + batch_count (4)
pub const WAL_CRC_LEN: usize = 4;
pub const MIN_RECORD_LEN: usize = WAL_BODY_HEADER_LEN + 1;
pub const MAX_RECORD_LEN: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OpTag {
    Put = 1,
    Delete = 2,
    Batch = 3,
}

impl OpTag {
    fn from_byte(b: u8) -> Option<Self> {
        match b {
            1 => Some(Self::Put),
            2 => Some(Self::Delete),
            3 => Some(Self::Batch),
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
    Batch(Vec<WriteOp>),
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
    if record.sequence == 0 {
        return Err(EngineError::InvalidInput(
            "WAL sequence number must be >= 1".to_string(),
        ));
    }

    let mut body = Vec::new();
    body.extend_from_slice(&record.sequence.to_le_bytes());

    match &record.op {
        WalOp::Put { key, value } => {
            validate_key(key)?;
            validate_value(value)?;
            body.push(OpTag::Put as u8);
            body.extend_from_slice(&(key.len() as u32).to_le_bytes());
            body.extend_from_slice(&(value.len() as u32).to_le_bytes());
            body.extend_from_slice(key);
            body.extend_from_slice(value);
        }
        WalOp::Delete { key } => {
            validate_key(key)?;
            body.push(OpTag::Delete as u8);
            body.extend_from_slice(&(key.len() as u32).to_le_bytes());
            body.extend_from_slice(&0u32.to_le_bytes());
            body.extend_from_slice(key);
        }
        WalOp::Batch(ops) => {
            if ops.is_empty() || ops.len() > MAX_BATCH_OPS {
                return Err(EngineError::InvalidInput(format!(
                    "WAL batch size {} must be in 1..={MAX_BATCH_OPS}",
                    ops.len()
                )));
            }
            body.push(OpTag::Batch as u8);
            body.extend_from_slice(&(ops.len() as u32).to_le_bytes());
            for op in ops {
                match op {
                    WriteOp::Put { key, value } => {
                        validate_key(key)?;
                        validate_value(value)?;
                        body.push(OpTag::Put as u8);
                        body.extend_from_slice(&(key.len() as u32).to_le_bytes());
                        body.extend_from_slice(&(value.len() as u32).to_le_bytes());
                        body.extend_from_slice(key);
                        body.extend_from_slice(value);
                    }
                    WriteOp::Delete { key } => {
                        validate_key(key)?;
                        body.push(OpTag::Delete as u8);
                        body.extend_from_slice(&(key.len() as u32).to_le_bytes());
                        body.extend_from_slice(&0u32.to_le_bytes());
                        body.extend_from_slice(key);
                    }
                }
            }
        }
    }

    if body.len() > MAX_RECORD_LEN {
        return Err(EngineError::InvalidInput(format!(
            "WAL record {} bytes exceeds MAX_RECORD_LEN {}",
            body.len(),
            MAX_RECORD_LEN
        )));
    }

    let total_len = WAL_PREFIX_LEN + body.len() + WAL_CRC_LEN;
    let mut buf = Vec::with_capacity(total_len);
    buf.extend_from_slice(&WAL_MAGIC);
    buf.extend_from_slice(&WAL_VERSION.to_le_bytes());
    buf.extend_from_slice(&(body.len() as u32).to_le_bytes());
    buf.extend_from_slice(&body);
    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    debug_assert_eq!(buf.len(), total_len);
    Ok(buf)
}

/// Decode a WAL byte buffer sequentially.
pub fn decode_wal_bytes(file_name: &str, bytes: &[u8]) -> Result<DecodedWal> {
    let mut records = Vec::new();
    let mut offset: usize = 0;
    let mut prev_seq: SequenceNumber = 0;

    while offset < bytes.len() {
        let remaining = bytes.len() - offset;
        let frame = &bytes[offset..];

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
        let slice = &frame[..remaining.min(total_len)];
        match decode_single_frame_or_tail(file_name, offset as u64, prev_seq, slice)? {
            Some(rec) => {
                prev_seq = rec.sequence;
                records.push(rec);
                offset += total_len;
            }
            None => {
                return Ok(DecodedWal {
                    records,
                    valid_bytes: offset as u64,
                    truncated_tail_bytes: remaining as u64,
                });
            }
        }
    }

    Ok(DecodedWal {
        records,
        valid_bytes: offset as u64,
        truncated_tail_bytes: 0,
    })
}

/// Stream, validate, and optionally truncate an incomplete trailing WAL frame under lock
/// without loading the entire WAL file into a single contiguous buffer.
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

    let file_len = file
        .metadata()
        .map_err(|source| EngineError::Io {
            op: "stat WAL",
            source,
        })?
        .len();

    let mut records = Vec::new();
    let mut offset: u64 = 0;
    let mut prev_seq: SequenceNumber = 0;
    let mut truncated_tail_bytes: u64 = 0;

    while offset < file_len {
        let remaining = (file_len - offset) as usize;
        let prefix_read = remaining.min(WAL_PREFIX_LEN);
        let mut prefix = [0u8; WAL_PREFIX_LEN];
        file.read_exact(&mut prefix[..prefix_read])
            .map_err(|source| EngineError::Io {
                op: "read WAL prefix",
                source,
            })?;

        let magic_check_len = prefix_read.min(4);
        if prefix[..magic_check_len] != WAL_MAGIC[..magic_check_len] {
            return Err(EngineError::Corruption {
                file: file_name,
                offset,
                detail: "invalid WAL magic bytes".to_string(),
            });
        }
        if prefix_read < 6 {
            if prefix_read == 5 && prefix[4] != (WAL_VERSION as u8) {
                return Err(EngineError::UnsupportedFormat {
                    file: file_name,
                    found: prefix[4] as u32,
                });
            }
            truncated_tail_bytes = remaining as u64;
            break;
        }
        let version = u16::from_le_bytes([prefix[4], prefix[5]]);
        if version != WAL_VERSION {
            return Err(EngineError::UnsupportedFormat {
                file: file_name,
                found: version as u32,
            });
        }
        if prefix_read < WAL_PREFIX_LEN {
            truncated_tail_bytes = remaining as u64;
            break;
        }

        let record_len = u32::from_le_bytes([prefix[6], prefix[7], prefix[8], prefix[9]]) as usize;
        if !(MIN_RECORD_LEN..=MAX_RECORD_LEN).contains(&record_len) {
            return Err(EngineError::Corruption {
                file: file_name,
                offset,
                detail: format!("record_len {record_len} out of valid bounds"),
            });
        }

        let total_len = WAL_PREFIX_LEN + record_len + WAL_CRC_LEN;
        let to_read = remaining.min(total_len) - WAL_PREFIX_LEN;
        let mut frame = Vec::with_capacity(WAL_PREFIX_LEN + to_read);
        frame.extend_from_slice(&prefix);
        frame.resize(WAL_PREFIX_LEN + to_read, 0);
        file.read_exact(&mut frame[WAL_PREFIX_LEN..])
            .map_err(|source| EngineError::Io {
                op: "read WAL frame body",
                source,
            })?;

        match decode_single_frame_or_tail(&file_name, offset, prev_seq, &frame)? {
            Some(rec) => {
                prev_seq = rec.sequence;
                records.push(rec);
                offset += total_len as u64;
            }
            None => {
                truncated_tail_bytes = remaining as u64;
                break;
            }
        }
    }

    if truncate_tail && truncated_tail_bytes > 0 {
        file.set_len(offset).map_err(|source| EngineError::Io {
            op: "truncate incomplete WAL tail",
            source,
        })?;
        file.sync_all().map_err(|source| EngineError::Io {
            op: "sync truncated WAL",
            source,
        })?;
    }

    Ok(DecodedWal {
        records,
        valid_bytes: offset,
        truncated_tail_bytes,
    })
}

fn decode_single_frame_or_tail(
    file_name: &str,
    offset: u64,
    prev_seq: SequenceNumber,
    frame: &[u8],
) -> Result<Option<WalRecord>> {
    let remaining = frame.len();
    let record_len = u32::from_le_bytes([frame[6], frame[7], frame[8], frame[9]]) as usize;
    let total_len = WAL_PREFIX_LEN + record_len + WAL_CRC_LEN;

    if remaining >= 18 {
        let seq = u64::from_le_bytes(frame[10..18].try_into().expect("8 bytes"));
        if seq == 0 || seq <= prev_seq {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset,
                detail: format!("non-monotonic sequence {seq} (previous {prev_seq})"),
            });
        }
    }
    if remaining >= 19 {
        let Some(tag) = OpTag::from_byte(frame[18]) else {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset,
                detail: format!("invalid operation tag {}", frame[18]),
            });
        };
        match tag {
            OpTag::Put | OpTag::Delete if remaining >= 27 => {
                let key_len =
                    u32::from_le_bytes(frame[19..23].try_into().expect("4 bytes")) as usize;
                let val_len =
                    u32::from_le_bytes(frame[23..27].try_into().expect("4 bytes")) as usize;
                if key_len == 0 || key_len > MAX_KEY_BYTES || val_len > MAX_VALUE_BYTES {
                    return Err(EngineError::Corruption {
                        file: file_name.to_string(),
                        offset,
                        detail: format!("impossible key_len={key_len} or val_len={val_len}"),
                    });
                }
                if tag == OpTag::Delete && val_len != 0 {
                    return Err(EngineError::Corruption {
                        file: file_name.to_string(),
                        offset,
                        detail: format!("delete record must have val_len=0, found {val_len}"),
                    });
                }
                let expected_record_len = WAL_BODY_HEADER_LEN
                    .checked_add(key_len)
                    .and_then(|v| v.checked_add(val_len));
                if expected_record_len != Some(record_len) {
                    return Err(EngineError::Corruption {
                        file: file_name.to_string(),
                        offset,
                        detail: format!(
                            "inconsistent lengths: record_len={record_len}, key_len={key_len}, val_len={val_len}"
                        ),
                    });
                }
            }
            OpTag::Batch if remaining >= 23 => {
                let count = u32::from_le_bytes(frame[19..23].try_into().expect("4 bytes")) as usize;
                if count == 0 || count > MAX_BATCH_OPS {
                    return Err(EngineError::Corruption {
                        file: file_name.to_string(),
                        offset,
                        detail: format!("impossible batch count {count}"),
                    });
                }
            }
            _ => {}
        }
    }

    if remaining < total_len {
        return Ok(None);
    }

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
            offset,
            detail: format!(
                "CRC32C mismatch (expected {expected_crc:#010x}, actual {actual_crc:#010x})"
            ),
        });
    }

    let seq = u64::from_le_bytes(frame[10..18].try_into().expect("8 bytes"));
    let tag = OpTag::from_byte(frame[18]).expect("checked above");
    let op = match tag {
        OpTag::Put => {
            let key_len = u32::from_le_bytes(frame[19..23].try_into().expect("4 bytes")) as usize;
            let val_len = u32::from_le_bytes(frame[23..27].try_into().expect("4 bytes")) as usize;
            let key = frame[27..27 + key_len].to_vec();
            let value = frame[27 + key_len..27 + key_len + val_len].to_vec();
            WalOp::Put { key, value }
        }
        OpTag::Delete => {
            let key_len = u32::from_le_bytes(frame[19..23].try_into().expect("4 bytes")) as usize;
            WalOp::Delete {
                key: frame[27..27 + key_len].to_vec(),
            }
        }
        OpTag::Batch => {
            let count = u32::from_le_bytes(frame[19..23].try_into().expect("4 bytes")) as usize;
            let mut pos = WAL_PREFIX_LEN + WAL_BATCH_HEADER_LEN;
            let mut ops = Vec::with_capacity(count);
            for _ in 0..count {
                if pos + 9 > crc_start {
                    return Err(EngineError::Corruption {
                        file: file_name.to_string(),
                        offset,
                        detail: "truncated batch sub-op header".to_string(),
                    });
                }
                let sub_tag =
                    OpTag::from_byte(frame[pos]).ok_or_else(|| EngineError::Corruption {
                        file: file_name.to_string(),
                        offset,
                        detail: format!("invalid batch sub-op tag {}", frame[pos]),
                    })?;
                let klen = u32::from_le_bytes(frame[pos + 1..pos + 5].try_into().expect("4 bytes"))
                    as usize;
                let vlen = u32::from_le_bytes(frame[pos + 5..pos + 9].try_into().expect("4 bytes"))
                    as usize;
                pos += 9;
                if klen == 0
                    || klen > MAX_KEY_BYTES
                    || vlen > MAX_VALUE_BYTES
                    || pos + klen + vlen > crc_start
                {
                    return Err(EngineError::Corruption {
                        file: file_name.to_string(),
                        offset,
                        detail: "batch sub-op out of bounds".to_string(),
                    });
                }
                let key = frame[pos..pos + klen].to_vec();
                pos += klen;
                match sub_tag {
                    OpTag::Put => {
                        let value = frame[pos..pos + vlen].to_vec();
                        pos += vlen;
                        ops.push(WriteOp::Put { key, value });
                    }
                    OpTag::Delete => {
                        if vlen != 0 {
                            return Err(EngineError::Corruption {
                                file: file_name.to_string(),
                                offset,
                                detail: "batch delete sub-op has nonzero value".to_string(),
                            });
                        }
                        ops.push(WriteOp::Delete { key });
                    }
                    OpTag::Batch => {
                        return Err(EngineError::Corruption {
                            file: file_name.to_string(),
                            offset,
                            detail: "nested batch op forbidden".to_string(),
                        });
                    }
                }
            }
            if pos != crc_start {
                return Err(EngineError::Corruption {
                    file: file_name.to_string(),
                    offset,
                    detail: "trailing bytes inside batch WAL frame".to_string(),
                });
            }
            WalOp::Batch(ops)
        }
    };

    Ok(Some(WalRecord { sequence: seq, op }))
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
