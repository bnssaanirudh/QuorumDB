use serde::{Deserialize, Serialize};

use crate::error::{EngineError, Result};

/// Maximum allowed key size in bytes (4 KiB; Section 3).
pub const MAX_KEY_BYTES: usize = 4 * 1024;

/// Maximum allowed value size in bytes (1 MiB; Section 3).
pub const MAX_VALUE_BYTES: usize = 1024 * 1024;

/// Default scan limit helper constant; callers may request up to [`MAX_SCAN_LIMIT`].
pub const DEFAULT_SCAN_LIMIT: usize = 10_000;

/// Maximum entries allowed in a single bounded `scan` call.
pub const MAX_SCAN_LIMIT: usize = 1_000_000;

/// Maximum operations inside one atomic write batch (Section 1.1).
pub const MAX_BATCH_OPS: usize = 256;

/// Monotonic mutation sequence number persisted across database reopens.
pub type SequenceNumber = u64;

/// Single key mutation inside an atomic batch (Phase 2B).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

/// Single key-value entry returned by bounded scans.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyValue {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

/// Configuration options for opening a QuorumDB directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineOptions {
    /// Create the database directory and initial state if absent.
    pub create_if_missing: bool,
    /// Memtable soft byte budget before recommending/triggering flush.
    pub memtable_soft_limit_bytes: usize,
    /// Target SSTable data block size in bytes.
    pub sstable_block_bytes: usize,
}

impl Default for EngineOptions {
    fn default() -> Self {
        Self {
            create_if_missing: true,
            memtable_soft_limit_bytes: 4 * 1024 * 1024,
            sstable_block_bytes: 4096,
        }
    }
}

/// Validate `EngineOptions` bounds before opening or writing tables.
pub fn validate_options(options: &EngineOptions, max_block_bytes: usize) -> Result<()> {
    if options.sstable_block_bytes < 128 || options.sstable_block_bytes > max_block_bytes {
        return Err(EngineError::InvalidInput(format!(
            "sstable_block_bytes {} must be in 128..={max_block_bytes}",
            options.sstable_block_bytes
        )));
    }
    Ok(())
}

/// Observable engine telemetry returned by `Engine::stats()`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineStats {
    pub last_sequence: SequenceNumber,
    pub checkpoint_sequence: SequenceNumber,
    pub memtable_entries: usize,
    pub memtable_bytes: usize,
    pub sstable_count: usize,
    pub wal_generation: u64,
    pub wal_bytes: u64,
    pub sstable_bytes: u64,
    pub poisoned: bool,
}

/// Integrity verification summary returned by `Engine::verify()`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyReport {
    pub ok: bool,
    pub manifest_version: u32,
    pub wal_records_checked: u64,
    pub sstables_checked: usize,
    pub truncated_tail_bytes: u64,
    pub orphan_files: Vec<String>,
}

/// Enforce Phase 1 key bounds: non-empty and <= 4 KiB.
pub fn validate_key(key: &[u8]) -> Result<()> {
    if key.is_empty() {
        return Err(EngineError::InvalidInput(
            "key must not be empty".to_string(),
        ));
    }
    if key.len() > MAX_KEY_BYTES {
        return Err(EngineError::InvalidInput(format!(
            "key length {} exceeds maximum {} bytes",
            key.len(),
            MAX_KEY_BYTES
        )));
    }
    Ok(())
}

/// Enforce Phase 1 value bounds: <= 1 MiB (empty values are valid).
pub fn validate_value(value: &[u8]) -> Result<()> {
    if value.len() > MAX_VALUE_BYTES {
        return Err(EngineError::InvalidInput(format!(
            "value length {} exceeds maximum {} bytes",
            value.len(),
            MAX_VALUE_BYTES
        )));
    }
    Ok(())
}
