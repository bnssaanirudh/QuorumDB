//! Segment file helpers and sparse index structures for Raft log persistence.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::{EngineError, Result};
use crate::raft::{LogIndex, RaftLogEntry, Term};
use crate::wal::sync_dir;

use super::manifest::SegmentMeta;
use super::record::{
    encode_record, read_entry_at, SegmentHeader, RAFT_SEGMENT_HEADER_LEN, RAFT_SEGMENT_VERSION,
};
use super::{trigger_failpoint, RaftStorageFailpoint, RaftStorageFailpointHook};

pub fn segment_file_name(segment_id: u64) -> String {
    format!("raft-seg-{segment_id:08}.log")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryLocation {
    pub index: LogIndex,
    pub term: Term,
    pub segment_id: u64,
    pub offset: u64,
    pub total_len: u64,
}

#[derive(Debug)]
pub struct OpenSegment {
    pub meta: SegmentMeta,
    pub path: PathBuf,
    pub read_file: File,
    pub write_file: Option<File>,
}

impl OpenSegment {
    pub fn open_for_recovery(path: PathBuf, meta: SegmentMeta, writable: bool) -> Result<Self> {
        let mut read_file = File::open(&path).map_err(|source| EngineError::Io {
            op: "open raft segment for read",
            source,
        })?;
        let mut hdr_buf = [0u8; RAFT_SEGMENT_HEADER_LEN];
        read_file
            .read_exact(&mut hdr_buf)
            .map_err(|_| EngineError::Corruption {
                file: meta.file_name.clone(),
                offset: 0,
                detail: "truncated raft segment header".to_string(),
            })?;
        let hdr = SegmentHeader::decode(&hdr_buf, &meta.file_name)?;
        if hdr.segment_id != meta.segment_id || hdr.first_index != meta.first_index {
            return Err(EngineError::Corruption {
                file: meta.file_name.clone(),
                offset: 8,
                detail: format!(
                    "segment header (id={}, first={}) disagrees with manifest (id={}, first={})",
                    hdr.segment_id, hdr.first_index, meta.segment_id, meta.first_index
                ),
            });
        }
        let write_file = if writable {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .map_err(|source| EngineError::Io {
                    op: "open raft segment for append",
                    source,
                })?;
            f.seek(SeekFrom::End(0)).map_err(|source| EngineError::Io {
                op: "seek raft segment end",
                source,
            })?;
            Some(f)
        } else {
            None
        };
        Ok(Self {
            meta,
            path,
            read_file,
            write_file,
        })
    }

    pub fn read_entry(&mut self, loc: &EntryLocation) -> Result<RaftLogEntry> {
        read_entry_at(
            &mut self.read_file,
            loc.offset,
            loc.total_len,
            &self.meta.file_name,
        )
    }

    pub fn append_encoded(
        &mut self,
        encoded: &[u8],
        do_sync: bool,
        failpoint: Option<&RaftStorageFailpointHook>,
    ) -> Result<()> {
        let wf = self.write_file.as_mut().ok_or_else(|| {
            EngineError::InvalidInput(format!(
                "segment {} is sealed/read-only",
                self.meta.file_name
            ))
        })?;
        wf.seek(SeekFrom::Start(self.meta.byte_len))
            .map_err(|source| EngineError::Io {
                op: "seek raft segment append offset",
                source,
            })?;
        trigger_failpoint(failpoint, RaftStorageFailpoint::SegmentWrite)?;
        wf.write_all(encoded).map_err(|source| EngineError::Io {
            op: "write raft segment record",
            source,
        })?;
        if do_sync {
            trigger_failpoint(failpoint, RaftStorageFailpoint::SegmentSync)?;
            wf.sync_all().map_err(|source| EngineError::Io {
                op: "sync raft segment",
                source,
            })?;
        }
        Ok(())
    }

    pub fn sync(&mut self, failpoint: Option<&RaftStorageFailpointHook>) -> Result<()> {
        if let Some(wf) = self.write_file.as_mut() {
            trigger_failpoint(failpoint, RaftStorageFailpoint::SegmentSync)?;
            wf.sync_all().map_err(|source| EngineError::Io {
                op: "sync raft segment",
                source,
            })?;
        }
        Ok(())
    }

    pub fn seal(&mut self) {
        self.write_file = None;
        self.meta.sealed = true;
    }
}

/// Create a fresh segment file atomically (`tmp` -> write header -> `sync_all` -> `rename` -> `sync_dir`).
pub fn create_segment_file(
    dir: &Path,
    segment_id: u64,
    first_index: LogIndex,
    sealed: bool,
    failpoint: Option<&RaftStorageFailpointHook>,
) -> Result<OpenSegment> {
    let file_name = segment_file_name(segment_id);
    let tmp_name = format!("tmp.{file_name}");
    let tmp_path = dir.join(&tmp_name);
    let dst_path = dir.join(&file_name);

    let hdr = SegmentHeader {
        version: RAFT_SEGMENT_VERSION,
        flags: 0,
        segment_id,
        first_index,
    }
    .encode();

    trigger_failpoint(failpoint, RaftStorageFailpoint::SegmentRotateTemp)?;
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp_path)
        .map_err(|source| EngineError::Io {
            op: "create temp raft segment",
            source,
        })?;
    f.write_all(&hdr).map_err(|source| EngineError::Io {
        op: "write temp raft segment header",
        source,
    })?;
    f.sync_all().map_err(|source| EngineError::Io {
        op: "sync temp raft segment",
        source,
    })?;
    drop(f);

    trigger_failpoint(failpoint, RaftStorageFailpoint::SegmentRotateRename)?;
    std::fs::rename(&tmp_path, &dst_path).map_err(|source| EngineError::Io {
        op: "rename raft segment",
        source,
    })?;
    sync_dir(dir)?;

    let meta = SegmentMeta {
        segment_id,
        file_name,
        first_index,
        last_index: first_index.saturating_sub(1),
        sealed,
        byte_len: RAFT_SEGMENT_HEADER_LEN as u64,
    };
    OpenSegment::open_for_recovery(dst_path, meta, !sealed)
}

/// Write a sealed replacement segment containing `entries` atomically (`tmp` -> `sync_all` -> `rename` -> `sync_dir`).
pub fn write_sealed_replacement_segment(
    dir: &Path,
    segment_id: u64,
    first_index: LogIndex,
    entries: &[RaftLogEntry],
    failpoint: Option<&RaftStorageFailpointHook>,
) -> Result<OpenSegment> {
    let file_name = segment_file_name(segment_id);
    let tmp_name = format!("tmp.{file_name}");
    let tmp_path = dir.join(&tmp_name);
    let dst_path = dir.join(&file_name);

    let hdr = SegmentHeader {
        version: RAFT_SEGMENT_VERSION,
        flags: 0,
        segment_id,
        first_index,
    }
    .encode();

    trigger_failpoint(failpoint, RaftStorageFailpoint::TruncateTempSegment)?;
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp_path)
        .map_err(|source| EngineError::Io {
            op: "create replacement raft segment",
            source,
        })?;
    f.write_all(&hdr).map_err(|source| EngineError::Io {
        op: "write replacement raft segment header",
        source,
    })?;

    let mut byte_len = RAFT_SEGMENT_HEADER_LEN as u64;
    let mut last_index = first_index.saturating_sub(1);
    for entry in entries {
        let enc = encode_record(entry)?;
        f.write_all(&enc).map_err(|source| EngineError::Io {
            op: "write replacement raft record",
            source,
        })?;
        byte_len += enc.len() as u64;
        last_index = entry.index;
    }
    f.sync_all().map_err(|source| EngineError::Io {
        op: "sync replacement raft segment",
        source,
    })?;
    drop(f);

    std::fs::rename(&tmp_path, &dst_path).map_err(|source| EngineError::Io {
        op: "rename replacement raft segment",
        source,
    })?;
    sync_dir(dir)?;

    let meta = SegmentMeta {
        segment_id,
        file_name,
        first_index,
        last_index,
        sealed: true,
        byte_len,
    };
    OpenSegment::open_for_recovery(dst_path, meta, false)
}
