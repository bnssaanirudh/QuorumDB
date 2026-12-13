//! Binary record and segment-header framing for segmented Raft log storage.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};

use crate::error::{EngineError, Result};
use crate::raft::{LogIndex, RaftLogEntry, Term};

pub const RAFT_SEGMENT_HEADER_MAGIC: [u8; 4] = *b"QRSD";
pub const RAFT_SEGMENT_VERSION: u16 = 1;
pub const RAFT_SEGMENT_HEADER_LEN: usize = 28;

pub const RAFT_LOG_RECORD_MAGIC: [u8; 4] = *b"QRLG";
pub const RAFT_LOG_RECORD_VERSION: u16 = 1;
pub const RAFT_LOG_RECORD_HEADER_LEN: usize = 28;
pub const RAFT_LOG_RECORD_OVERHEAD: usize = RAFT_LOG_RECORD_HEADER_LEN + 4;
pub const MAX_RAFT_COMMAND_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentHeader {
    pub version: u16,
    pub flags: u16,
    pub segment_id: u64,
    pub first_index: LogIndex,
}

impl SegmentHeader {
    pub fn encode(&self) -> [u8; RAFT_SEGMENT_HEADER_LEN] {
        let mut buf = [0u8; RAFT_SEGMENT_HEADER_LEN];
        buf[0..4].copy_from_slice(&RAFT_SEGMENT_HEADER_MAGIC);
        buf[4..6].copy_from_slice(&self.version.to_le_bytes());
        buf[6..8].copy_from_slice(&self.flags.to_le_bytes());
        buf[8..16].copy_from_slice(&self.segment_id.to_le_bytes());
        buf[16..24].copy_from_slice(&self.first_index.to_le_bytes());
        let crc = crc32c::crc32c(&buf[0..24]);
        buf[24..28].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode(buf: &[u8; RAFT_SEGMENT_HEADER_LEN], file_name: &str) -> Result<Self> {
        if buf[0..4] != RAFT_SEGMENT_HEADER_MAGIC {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: 0,
                detail: "invalid raft segment header magic".to_string(),
            });
        }
        let version = u16::from_le_bytes(buf[4..6].try_into().expect("2B"));
        if version != RAFT_SEGMENT_VERSION {
            return Err(EngineError::UnsupportedFormat {
                file: file_name.to_string(),
                found: u32::from(version),
            });
        }
        let flags = u16::from_le_bytes(buf[6..8].try_into().expect("2B"));
        if flags != 0 {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: 6,
                detail: format!("unexpected raft segment header flags {flags}"),
            });
        }
        let segment_id = u64::from_le_bytes(buf[8..16].try_into().expect("8B"));
        let first_index = u64::from_le_bytes(buf[16..24].try_into().expect("8B"));
        let expected_crc = u32::from_le_bytes(buf[24..28].try_into().expect("4B"));
        if crc32c::crc32c(&buf[0..24]) != expected_crc {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: 24,
                detail: "raft segment header CRC32C mismatch".to_string(),
            });
        }
        if first_index == 0 {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: 16,
                detail: "raft segment header first_index must be >= 1".to_string(),
            });
        }
        Ok(Self {
            version,
            flags,
            segment_id,
            first_index,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordReadOutcome {
    Ok { entry: RaftLogEntry, total_len: u64 },
    Eof,
    TornTail(u64),
}

pub fn encode_record(entry: &RaftLogEntry) -> Result<Vec<u8>> {
    if entry.index == 0 {
        return Err(EngineError::InvalidInput(
            "raft log entry index must be >= 1".to_string(),
        ));
    }
    if entry.command.len() > MAX_RAFT_COMMAND_BYTES {
        return Err(EngineError::InvalidInput(format!(
            "raft command length {} exceeds MAX_RAFT_COMMAND_BYTES ({MAX_RAFT_COMMAND_BYTES})",
            entry.command.len()
        )));
    }
    let cmd_len = u32::try_from(entry.command.len())
        .map_err(|_| EngineError::InvalidInput("raft command exceeds u32".to_string()))?;
    let mut out = Vec::with_capacity(RAFT_LOG_RECORD_OVERHEAD + entry.command.len());
    out.extend_from_slice(&RAFT_LOG_RECORD_MAGIC);
    out.extend_from_slice(&RAFT_LOG_RECORD_VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&entry.index.to_le_bytes());
    out.extend_from_slice(&entry.term.to_le_bytes());
    out.extend_from_slice(&cmd_len.to_le_bytes());
    out.extend_from_slice(&entry.command);
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

/// Decode one record from `file` at `offset` within known `file_len`.
///
/// Only incomplete EOF tail slices return `RecordReadOutcome::TornTail(offset)`.
/// Any header violation, unsupported version, or CRC mismatch on a complete frame fails closed.
pub fn read_record(
    file: &mut File,
    offset: u64,
    file_len: u64,
    file_name: &str,
) -> Result<RecordReadOutcome> {
    if offset >= file_len {
        return Ok(RecordReadOutcome::Eof);
    }
    let remaining = file_len - offset;
    if remaining < RAFT_LOG_RECORD_HEADER_LEN as u64 {
        return Ok(RecordReadOutcome::TornTail(offset));
    }

    file.seek(SeekFrom::Start(offset))
        .map_err(|source| EngineError::Io {
            op: "seek raft record header",
            source,
        })?;
    let mut hdr = [0u8; RAFT_LOG_RECORD_HEADER_LEN];
    file.read_exact(&mut hdr)
        .map_err(|source| EngineError::Io {
            op: "read raft record header",
            source,
        })?;

    if hdr[0..4] != RAFT_LOG_RECORD_MAGIC {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset,
            detail: "invalid raft log record magic".to_string(),
        });
    }
    let version = u16::from_le_bytes(hdr[4..6].try_into().expect("2B"));
    if version != RAFT_LOG_RECORD_VERSION {
        return Err(EngineError::UnsupportedFormat {
            file: file_name.to_string(),
            found: u32::from(version),
        });
    }
    let flags = u16::from_le_bytes(hdr[6..8].try_into().expect("2B"));
    if flags != 0 {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset: offset + 6,
            detail: format!("unexpected raft log record flags {flags}"),
        });
    }
    let index = LogIndex::from_le_bytes(hdr[8..16].try_into().expect("8B"));
    let term = Term::from_le_bytes(hdr[16..24].try_into().expect("8B"));
    let cmd_len = u32::from_le_bytes(hdr[24..28].try_into().expect("4B")) as usize;

    if index == 0 {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset: offset + 8,
            detail: "raft log record index cannot be 0".to_string(),
        });
    }
    if cmd_len > MAX_RAFT_COMMAND_BYTES {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset: offset + 24,
            detail: format!(
                "raft log command length {cmd_len} exceeds max {MAX_RAFT_COMMAND_BYTES}"
            ),
        });
    }

    let total_len = (RAFT_LOG_RECORD_OVERHEAD + cmd_len) as u64;
    if remaining < total_len {
        return Ok(RecordReadOutcome::TornTail(offset));
    }

    let mut rest = vec![0u8; cmd_len + 4];
    file.read_exact(&mut rest)
        .map_err(|source| EngineError::Io {
            op: "read raft record payload",
            source,
        })?;
    let expected_crc = u32::from_le_bytes(rest[cmd_len..cmd_len + 4].try_into().expect("4B"));
    let mut crc = crc32c::crc32c(&hdr);
    crc = crc32c::crc32c_append(crc, &rest[..cmd_len]);
    if crc != expected_crc {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset,
            detail: format!("raft log record CRC32C mismatch at index {index}"),
        });
    }
    rest.truncate(cmd_len);

    Ok(RecordReadOutcome::Ok {
        entry: RaftLogEntry {
            index,
            term,
            command: rest,
        },
        total_len,
    })
}

/// Bounded indexed read of a single record whose offset and total frame length are already indexed.
pub fn read_entry_at(
    file: &mut File,
    offset: u64,
    total_len: u64,
    file_name: &str,
) -> Result<RaftLogEntry> {
    if total_len < RAFT_LOG_RECORD_OVERHEAD as u64 {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset,
            detail: format!("indexed raft record length {total_len} below overhead"),
        });
    }
    let total_usize = usize::try_from(total_len).map_err(|_| EngineError::Corruption {
        file: file_name.to_string(),
        offset,
        detail: "indexed raft record length overflow".to_string(),
    })?;
    if total_usize > RAFT_LOG_RECORD_OVERHEAD + MAX_RAFT_COMMAND_BYTES {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset,
            detail: "indexed raft record length exceeds maximum".to_string(),
        });
    }
    file.seek(SeekFrom::Start(offset))
        .map_err(|source| EngineError::Io {
            op: "seek indexed raft record",
            source,
        })?;
    let mut frame = vec![0u8; total_usize];
    file.read_exact(&mut frame)
        .map_err(|source| EngineError::Io {
            op: "read indexed raft record",
            source,
        })?;

    if frame[0..4] != RAFT_LOG_RECORD_MAGIC {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset,
            detail: "invalid indexed raft log record magic".to_string(),
        });
    }
    let version = u16::from_le_bytes(frame[4..6].try_into().expect("2B"));
    if version != RAFT_LOG_RECORD_VERSION {
        return Err(EngineError::UnsupportedFormat {
            file: file_name.to_string(),
            found: u32::from(version),
        });
    }
    let flags = u16::from_le_bytes(frame[6..8].try_into().expect("2B"));
    if flags != 0 {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset: offset + 6,
            detail: format!("unexpected raft log flags {flags}"),
        });
    }
    let index = LogIndex::from_le_bytes(frame[8..16].try_into().expect("8B"));
    let term = Term::from_le_bytes(frame[16..24].try_into().expect("8B"));
    let cmd_len = u32::from_le_bytes(frame[24..28].try_into().expect("4B")) as usize;
    if RAFT_LOG_RECORD_OVERHEAD + cmd_len != total_usize {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset,
            detail: "indexed raft record length mismatch".to_string(),
        });
    }
    let crc_off = RAFT_LOG_RECORD_HEADER_LEN + cmd_len;
    let expected_crc = u32::from_le_bytes(frame[crc_off..crc_off + 4].try_into().expect("4B"));
    if crc32c::crc32c(&frame[..crc_off]) != expected_crc {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset,
            detail: format!("indexed raft record CRC32C mismatch at index {index}"),
        });
    }
    Ok(RaftLogEntry {
        index,
        term,
        command: frame[RAFT_LOG_RECORD_HEADER_LEN..crc_off].to_vec(),
    })
}
