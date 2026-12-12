use std::borrow::Borrow;
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::error::{EngineError, Result};
use crate::memtable::MemValue;
use crate::types::{validate_key, validate_value, SequenceNumber, MAX_KEY_BYTES, MAX_VALUE_BYTES};
use crate::wal::OpTag;

pub const SST_MAGIC: [u8; 4] = *b"QSST";
pub const SST_VERSION: u16 = 1;
pub const SST_FOOTER_LEN: usize = 44;
pub const MAX_INDEX_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_BLOCK_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstEntry {
    pub key: Vec<u8>,
    pub value: MemValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
    pub first_key: Vec<u8>,
    pub block_offset: u64,
    pub block_len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstMetadata {
    pub id: u64,
    pub min_seq: SequenceNumber,
    pub max_seq: SequenceNumber,
    pub entry_count: u64,
    pub file_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct SstReader {
    id: u64,
    file_name: String,
    file: Arc<Mutex<File>>,
    min_seq: SequenceNumber,
    max_seq: SequenceNumber,
    file_bytes: u64,
    index: Vec<IndexEntry>,
}

pub fn sst_file_name(id: u64) -> String {
    format!("sst-{id:08}.sst")
}

/// Write a sorted iterator of `(key, MemValue)` entries into an SSTable file at `path`.
/// Caller is responsible for staging as a temp file, calling `sync_all`, renaming, and syncing dir.
pub fn write_sstable<'a, I>(
    path: &Path,
    id: u64,
    entries: I,
    target_block_bytes: usize,
) -> Result<SstMetadata>
where
    I: IntoIterator<Item = (&'a Vec<u8>, &'a MemValue)>,
{
    write_sstable_fallible(
        path,
        id,
        entries.into_iter().map(|(k, v)| Ok((k.as_slice(), v))),
        target_block_bytes,
    )
}

/// Streaming SSTable writer accepting fallible `(key, MemValue)` items (used by streaming compaction).
pub fn write_sstable_fallible<I, K, V>(
    path: &Path,
    id: u64,
    entries: I,
    target_block_bytes: usize,
) -> Result<SstMetadata>
where
    I: IntoIterator<Item = Result<(K, V)>>,
    K: AsRef<[u8]>,
    V: Borrow<MemValue>,
{
    let target_block = target_block_bytes.max(128);
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(path)
        .map_err(|source| EngineError::Io {
            op: "create temp SSTable",
            source,
        })?;

    let mut index: Vec<IndexEntry> = Vec::new();
    let mut block_buf: Vec<u8> = Vec::new();
    let mut block_first_key: Option<Vec<u8>> = None;
    let mut offset: u64 = 0;
    let mut min_seq: SequenceNumber = u64::MAX;
    let mut max_seq: SequenceNumber = 0;
    let mut entry_count: u64 = 0;
    let mut prev_key: Option<Vec<u8>> = None;

    for item in entries {
        let (key_ref, val_ref) = item?;
        let key = key_ref.as_ref();
        let val = val_ref.borrow();
        validate_key(key)?;
        if let MemValue::Put { value, .. } = val {
            validate_value(value)?;
        }
        let seq = val.sequence();
        if seq == 0 {
            return Err(EngineError::InvalidInput(
                "SSTable entry sequence must be >= 1".to_string(),
            ));
        }

        if let Some(prev) = &prev_key {
            if key <= prev.as_slice() {
                return Err(EngineError::InvalidInput(
                    "SSTable keys must be strictly sorted and unique".to_string(),
                ));
            }
        }
        prev_key = Some(key.to_vec());

        min_seq = min_seq.min(seq);
        max_seq = max_seq.max(seq);
        entry_count += 1;

        let (op_tag, value_slice): (u8, &[u8]) = match val {
            MemValue::Put { value, .. } => (OpTag::Put as u8, value.as_slice()),
            MemValue::Delete { .. } => (OpTag::Delete as u8, &[]),
        };

        let encoded_len = 8 + 1 + 4 + 4 + key.len() + value_slice.len();
        if encoded_len + 4 > MAX_BLOCK_BYTES {
            return Err(EngineError::InvalidInput(format!(
                "SSTable entry {} bytes exceeds MAX_BLOCK_BYTES {}",
                encoded_len + 4,
                MAX_BLOCK_BYTES
            )));
        }
        if !block_buf.is_empty() && block_buf.len() + encoded_len + 4 > target_block {
            flush_data_block(
                &mut file,
                &mut offset,
                &mut block_buf,
                &mut block_first_key,
                &mut index,
            )?;
        }

        if block_first_key.is_none() {
            block_first_key = Some(key.to_vec());
        }
        block_buf.extend_from_slice(&seq.to_le_bytes());
        block_buf.push(op_tag);
        block_buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
        block_buf.extend_from_slice(&(value_slice.len() as u32).to_le_bytes());
        block_buf.extend_from_slice(key);
        block_buf.extend_from_slice(value_slice);
    }

    if entry_count == 0 {
        return Err(EngineError::InvalidInput(
            "cannot write empty SSTable".to_string(),
        ));
    }

    if !block_buf.is_empty() {
        flush_data_block(
            &mut file,
            &mut offset,
            &mut block_buf,
            &mut block_first_key,
            &mut index,
        )?;
    }

    // Write sparse index block.
    let index_offset = offset;
    let mut index_buf = Vec::new();
    index_buf.extend_from_slice(&(index.len() as u32).to_le_bytes());
    for entry in &index {
        index_buf.extend_from_slice(&(entry.first_key.len() as u32).to_le_bytes());
        index_buf.extend_from_slice(&entry.first_key);
        index_buf.extend_from_slice(&entry.block_offset.to_le_bytes());
        index_buf.extend_from_slice(&entry.block_len.to_le_bytes());
    }
    let index_crc = crc32c::crc32c(&index_buf);
    index_buf.extend_from_slice(&index_crc.to_le_bytes());
    let index_len = index_buf.len() as u64;
    if index_len > MAX_INDEX_BYTES as u64 {
        return Err(EngineError::InvalidInput(format!(
            "SSTable sparse index {} bytes exceeds MAX_INDEX_BYTES {}",
            index_len, MAX_INDEX_BYTES
        )));
    }

    file.write_all(&index_buf)
        .map_err(|source| EngineError::Io {
            op: "write SSTable index",
            source,
        })?;
    offset += index_len;

    // Write fixed 44-byte footer.
    let mut footer = Vec::with_capacity(SST_FOOTER_LEN);
    footer.extend_from_slice(&SST_MAGIC);
    footer.extend_from_slice(&SST_VERSION.to_le_bytes());
    footer.extend_from_slice(&0u16.to_le_bytes()); // flags
    footer.extend_from_slice(&index_offset.to_le_bytes());
    footer.extend_from_slice(&index_len.to_le_bytes());
    footer.extend_from_slice(&min_seq.to_le_bytes());
    footer.extend_from_slice(&max_seq.to_le_bytes());
    let footer_crc = crc32c::crc32c(&footer);
    footer.extend_from_slice(&footer_crc.to_le_bytes());
    debug_assert_eq!(footer.len(), SST_FOOTER_LEN);

    file.write_all(&footer).map_err(|source| EngineError::Io {
        op: "write SSTable footer",
        source,
    })?;
    let file_bytes = offset + SST_FOOTER_LEN as u64;

    file.sync_all().map_err(|source| EngineError::Io {
        op: "sync temp SSTable",
        source,
    })?;

    Ok(SstMetadata {
        id,
        min_seq,
        max_seq,
        entry_count,
        file_bytes,
    })
}

fn flush_data_block(
    file: &mut File,
    offset: &mut u64,
    block_buf: &mut Vec<u8>,
    first_key: &mut Option<Vec<u8>>,
    index: &mut Vec<IndexEntry>,
) -> Result<()> {
    let crc = crc32c::crc32c(block_buf);
    block_buf.extend_from_slice(&crc.to_le_bytes());
    if block_buf.len() > MAX_BLOCK_BYTES {
        return Err(EngineError::InvalidInput(format!(
            "SSTable block {} bytes exceeds MAX_BLOCK_BYTES {}",
            block_buf.len(),
            MAX_BLOCK_BYTES
        )));
    }
    let block_len = u32::try_from(block_buf.len())
        .map_err(|_| EngineError::InvalidInput("SSTable block exceeds u32".to_string()))?;

    file.write_all(block_buf)
        .map_err(|source| EngineError::Io {
            op: "write SSTable data block",
            source,
        })?;

    index.push(IndexEntry {
        first_key: first_key.take().expect("block has at least one key"),
        block_offset: *offset,
        block_len,
    });
    *offset += block_len as u64;
    block_buf.clear();
    Ok(())
}

impl SstReader {
    /// Open and validate an SSTable's footer and sparse block index.
    pub fn open(id: u64, path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file_name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("sst.sst")
            .to_string();

        let mut file = File::open(&path).map_err(|source| EngineError::Io {
            op: "open SSTable",
            source,
        })?;
        let file_bytes = file
            .metadata()
            .map_err(|source| EngineError::Io {
                op: "stat SSTable",
                source,
            })?
            .len();

        if file_bytes < SST_FOOTER_LEN as u64 {
            return Err(EngineError::Corruption {
                file: file_name,
                offset: 0,
                detail: format!("SSTable smaller than {SST_FOOTER_LEN}-byte footer"),
            });
        }

        let footer_offset = file_bytes - SST_FOOTER_LEN as u64;
        file.seek(SeekFrom::Start(footer_offset))
            .map_err(|source| EngineError::Io {
                op: "seek SSTable footer",
                source,
            })?;
        let mut footer = [0u8; SST_FOOTER_LEN];
        file.read_exact(&mut footer)
            .map_err(|source| EngineError::Io {
                op: "read SSTable footer",
                source,
            })?;

        if footer[0..4] != SST_MAGIC {
            return Err(EngineError::Corruption {
                file: file_name,
                offset: footer_offset,
                detail: "invalid SSTable footer magic".to_string(),
            });
        }

        let version = u16::from_le_bytes([footer[4], footer[5]]);
        if version != SST_VERSION {
            return Err(EngineError::UnsupportedFormat {
                file: file_name,
                found: version as u32,
            });
        }

        let expected_footer_crc = u32::from_le_bytes(footer[40..44].try_into().expect("4 bytes"));
        let actual_footer_crc = crc32c::crc32c(&footer[0..40]);
        if actual_footer_crc != expected_footer_crc {
            return Err(EngineError::Corruption {
                file: file_name,
                offset: footer_offset,
                detail: "SSTable footer CRC32C mismatch".to_string(),
            });
        }

        let flags = u16::from_le_bytes([footer[6], footer[7]]);
        if flags != 0 {
            return Err(EngineError::Corruption {
                file: file_name,
                offset: footer_offset + 6,
                detail: format!("unexpected SSTable flags {flags}"),
            });
        }

        let index_offset = u64::from_le_bytes(footer[8..16].try_into().expect("8 bytes"));
        let index_len = u64::from_le_bytes(footer[16..24].try_into().expect("8 bytes"));
        let min_seq = u64::from_le_bytes(footer[24..32].try_into().expect("8 bytes"));
        let max_seq = u64::from_le_bytes(footer[32..40].try_into().expect("8 bytes"));

        if index_len < 8
            || index_len > MAX_INDEX_BYTES as u64
            || index_offset.checked_add(index_len) != Some(footer_offset)
        {
            return Err(EngineError::Corruption {
                file: file_name,
                offset: footer_offset + 8,
                detail: format!(
                    "invalid index range offset={index_offset} len={index_len} footer={footer_offset}"
                ),
            });
        }
        if min_seq == 0 || min_seq > max_seq {
            return Err(EngineError::Corruption {
                file: file_name,
                offset: footer_offset + 24,
                detail: format!("invalid SSTable sequence range {min_seq}..={max_seq}"),
            });
        }

        file.seek(SeekFrom::Start(index_offset))
            .map_err(|source| EngineError::Io {
                op: "seek SSTable index",
                source,
            })?;
        let mut index_buf = vec![0u8; index_len as usize];
        file.read_exact(&mut index_buf)
            .map_err(|source| EngineError::Io {
                op: "read SSTable index",
                source,
            })?;

        let crc_pos = index_buf.len() - 4;
        let expected_idx_crc =
            u32::from_le_bytes(index_buf[crc_pos..].try_into().expect("4 bytes"));
        let actual_idx_crc = crc32c::crc32c(&index_buf[..crc_pos]);
        if actual_idx_crc != expected_idx_crc {
            return Err(EngineError::Corruption {
                file: file_name,
                offset: index_offset,
                detail: "SSTable sparse index CRC32C mismatch".to_string(),
            });
        }

        let index = decode_index(&file_name, index_offset, &index_buf[..crc_pos])?;

        Ok(Self {
            id,
            file_name,
            file: Arc::new(Mutex::new(file)),
            min_seq,
            max_seq,
            file_bytes,
            index,
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn min_seq(&self) -> SequenceNumber {
        self.min_seq
    }

    pub fn max_seq(&self) -> SequenceNumber {
        self.max_seq
    }

    pub fn file_bytes(&self) -> u64 {
        self.file_bytes
    }

    /// Point lookup using binary search over the sparse block index.
    pub fn get(&self, key: &[u8]) -> Result<Option<MemValue>> {
        if self.index.is_empty() || key < self.index[0].first_key.as_slice() {
            return Ok(None);
        }
        let pos = self
            .index
            .partition_point(|entry| entry.first_key.as_slice() <= key);
        let block_idx = pos.saturating_sub(1);
        let entries = self.read_block(block_idx)?;
        for entry in entries {
            if entry.key.as_slice() == key {
                return Ok(Some(entry.value));
            }
            if entry.key.as_slice() > key {
                break;
            }
        }
        Ok(None)
    }

    /// Lazy block-by-block range iterator over `[start_inclusive, end_exclusive)`.
    pub fn iter_range<'a>(
        &'a self,
        start_inclusive: &'a [u8],
        end_exclusive: Option<&'a [u8]>,
    ) -> SstRangeIter<'a> {
        let start_block = if self.index.is_empty() || start_inclusive.is_empty() {
            0
        } else {
            self.index
                .partition_point(|entry| entry.first_key.as_slice() <= start_inclusive)
                .saturating_sub(1)
        };
        SstRangeIter {
            reader: self,
            next_block: start_block,
            buffer: VecDeque::new(),
            start_inclusive,
            end_exclusive,
            done: self.index.is_empty(),
        }
    }

    /// Read all entries from blocks whose key span may intersect `[start_inclusive, end_exclusive)`.
    pub fn scan_range(
        &self,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
    ) -> Result<Vec<SstEntry>> {
        self.iter_range(start_inclusive, end_exclusive).collect()
    }

    /// Verify every data block's CRC32C, strict key ordering, and sequence bounds.
    pub fn verify_all_blocks(&self) -> Result<u64> {
        let mut count = 0u64;
        let mut prev_key: Option<Vec<u8>> = None;
        for idx in 0..self.index.len() {
            let entries = self.read_block(idx)?;
            if entries.is_empty() {
                return Err(EngineError::Corruption {
                    file: self.file_name.clone(),
                    offset: self.index[idx].block_offset,
                    detail: "empty SSTable data block".to_string(),
                });
            }
            if entries[0].key != self.index[idx].first_key {
                return Err(EngineError::Corruption {
                    file: self.file_name.clone(),
                    offset: self.index[idx].block_offset,
                    detail: "block first key does not match sparse index".to_string(),
                });
            }
            for entry in entries {
                if let Some(prev) = &prev_key {
                    if entry.key <= *prev {
                        return Err(EngineError::Corruption {
                            file: self.file_name.clone(),
                            offset: self.index[idx].block_offset,
                            detail: "SSTable keys out of strict ascending order".to_string(),
                        });
                    }
                }
                let seq = entry.value.sequence();
                if seq < self.min_seq || seq > self.max_seq {
                    return Err(EngineError::Corruption {
                        file: self.file_name.clone(),
                        offset: self.index[idx].block_offset,
                        detail: format!("entry sequence {seq} outside footer bounds"),
                    });
                }
                prev_key = Some(entry.key);
                count += 1;
            }
        }
        Ok(count)
    }

    fn read_block(&self, idx: usize) -> Result<Vec<SstEntry>> {
        let entry = &self.index[idx];
        let mut buf = vec![0u8; entry.block_len as usize];
        {
            let mut file = self
                .file
                .lock()
                .map_err(|_| EngineError::Poisoned("SSTable file mutex poisoned".to_string()))?;
            file.seek(SeekFrom::Start(entry.block_offset))
                .map_err(|source| EngineError::Io {
                    op: "seek SSTable block",
                    source,
                })?;
            file.read_exact(&mut buf)
                .map_err(|source| EngineError::Io {
                    op: "read SSTable block",
                    source,
                })?;
        }

        let crc_pos = buf.len() - 4;
        let expected_crc = u32::from_le_bytes(buf[crc_pos..].try_into().expect("4 bytes"));
        let actual_crc = crc32c::crc32c(&buf[..crc_pos]);
        if actual_crc != expected_crc {
            return Err(EngineError::Corruption {
                file: self.file_name.clone(),
                offset: entry.block_offset,
                detail: "SSTable data block CRC32C mismatch".to_string(),
            });
        }

        decode_block_entries(&self.file_name, entry.block_offset, &buf[..crc_pos])
    }
}

/// Streaming block-by-block iterator over an SSTable range.
pub struct SstRangeIter<'a> {
    reader: &'a SstReader,
    next_block: usize,
    buffer: VecDeque<SstEntry>,
    start_inclusive: &'a [u8],
    end_exclusive: Option<&'a [u8]>,
    done: bool,
}

impl Iterator for SstRangeIter<'_> {
    type Item = Result<SstEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(entry) = self.buffer.pop_front() {
                if entry.key.as_slice() < self.start_inclusive {
                    continue;
                }
                if let Some(end) = self.end_exclusive {
                    if entry.key.as_slice() >= end {
                        self.done = true;
                        self.buffer.clear();
                        return None;
                    }
                }
                return Some(Ok(entry));
            }

            if self.done || self.next_block >= self.reader.index.len() {
                self.done = true;
                return None;
            }
            if let Some(end) = self.end_exclusive {
                if self.reader.index[self.next_block].first_key.as_slice() >= end {
                    self.done = true;
                    return None;
                }
            }

            match self.reader.read_block(self.next_block) {
                Ok(entries) => {
                    self.next_block += 1;
                    self.buffer = entries.into();
                }
                Err(err) => {
                    self.done = true;
                    return Some(Err(err));
                }
            }
        }
    }
}

fn decode_index(file_name: &str, index_offset: u64, data: &[u8]) -> Result<Vec<IndexEntry>> {
    if data.len() < 4 {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset: index_offset,
            detail: "truncated SSTable index count".to_string(),
        });
    }
    let count = u32::from_le_bytes(data[0..4].try_into().expect("4 bytes")) as usize;
    if count == 0 {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset: index_offset,
            detail: "SSTable index has zero entries".to_string(),
        });
    }
    // Minimum size of each index entry is 4 + 1 + 8 + 4 = 17 bytes.
    if count.saturating_mul(17) > data.len() - 4 {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset: index_offset,
            detail: "impossible SSTable index entry count".to_string(),
        });
    }

    let mut pos = 4usize;
    let mut entries = Vec::with_capacity(count);
    let mut prev_first_key: Option<Vec<u8>> = None;
    let mut expected_next_offset = 0u64;

    for _ in 0..count {
        if pos + 4 > data.len() {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: index_offset + pos as u64,
                detail: "truncated index key length".to_string(),
            });
        }
        let key_len = u32::from_le_bytes(data[pos..pos + 4].try_into().expect("4 bytes")) as usize;
        pos += 4;
        if key_len == 0 || key_len > MAX_KEY_BYTES || pos + key_len + 12 > data.len() {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: index_offset + pos as u64,
                detail: "invalid index entry bounds".to_string(),
            });
        }
        let first_key = data[pos..pos + key_len].to_vec();
        pos += key_len;
        let block_offset = u64::from_le_bytes(data[pos..pos + 8].try_into().expect("8 bytes"));
        pos += 8;
        let block_len = u32::from_le_bytes(data[pos..pos + 4].try_into().expect("4 bytes"));
        pos += 4;

        if (block_len as usize) < 22 || (block_len as usize) > MAX_BLOCK_BYTES {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: index_offset + pos as u64,
                detail: format!("invalid block_len {block_len}"),
            });
        }
        if block_offset != expected_next_offset
            || block_offset
                .checked_add(block_len as u64)
                .is_none_or(|end| end > index_offset)
        {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: index_offset + pos as u64,
                detail: format!(
                    "non-contiguous or out-of-bounds block offset={block_offset} len={block_len}"
                ),
            });
        }
        if let Some(prev) = &prev_first_key {
            if first_key <= *prev {
                return Err(EngineError::Corruption {
                    file: file_name.to_string(),
                    offset: index_offset + pos as u64,
                    detail: "index keys are not strictly increasing".to_string(),
                });
            }
        }
        prev_first_key = Some(first_key.clone());
        expected_next_offset = block_offset + block_len as u64;
        entries.push(IndexEntry {
            first_key,
            block_offset,
            block_len,
        });
    }

    if pos != data.len() {
        return Err(EngineError::Corruption {
            file: file_name.to_string(),
            offset: index_offset + pos as u64,
            detail: "trailing bytes inside SSTable index".to_string(),
        });
    }
    Ok(entries)
}

fn decode_block_entries(file_name: &str, block_offset: u64, data: &[u8]) -> Result<Vec<SstEntry>> {
    let mut entries = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() {
        if pos + 17 > data.len() {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: block_offset + pos as u64,
                detail: "truncated SSTable entry header".to_string(),
            });
        }
        let seq = u64::from_le_bytes(data[pos..pos + 8].try_into().expect("8 bytes"));
        let op_tag = data[pos + 8];
        let key_len =
            u32::from_le_bytes(data[pos + 9..pos + 13].try_into().expect("4 bytes")) as usize;
        let val_len =
            u32::from_le_bytes(data[pos + 13..pos + 17].try_into().expect("4 bytes")) as usize;
        pos += 17;

        let Some(tag) = OpTag::from_byte_public(op_tag) else {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: block_offset + pos as u64,
                detail: format!("invalid SSTable op_tag {op_tag}"),
            });
        };
        if seq == 0
            || key_len == 0
            || key_len > MAX_KEY_BYTES
            || val_len > MAX_VALUE_BYTES
            || (tag == OpTag::Delete && val_len != 0)
            || pos + key_len + val_len > data.len()
        {
            return Err(EngineError::Corruption {
                file: file_name.to_string(),
                offset: block_offset + pos as u64,
                detail: "invalid SSTable entry bounds".to_string(),
            });
        }

        let key = data[pos..pos + key_len].to_vec();
        pos += key_len;
        let value = match tag {
            OpTag::Put => MemValue::Put {
                sequence: seq,
                value: data[pos..pos + val_len].to_vec(),
            },
            OpTag::Delete => MemValue::Delete { sequence: seq },
            OpTag::Batch => {
                return Err(EngineError::Corruption {
                    file: file_name.to_string(),
                    offset: block_offset + pos as u64,
                    detail: "unexpected WAL Batch tag inside SSTable block".to_string(),
                });
            }
        };
        pos += val_len;
        entries.push(SstEntry { key, value });
    }
    Ok(entries)
}
