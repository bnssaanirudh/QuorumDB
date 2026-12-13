//! QuorumDB Phase 1 core storage engine (`v0.1.0`).
//!
//! Gate M3 implements the full single-node durable LSM storage path:
//! - Bounded, versioned, CRC32C-checksummed WAL encoder/decoder (`wal`)
//! - Ordered `BTreeMap` memtable (`memtable`)
//! - Immutable sorted SSTables with sparse index and checksummed blocks (`sstable`)
//! - Checksummed manifest and durable flush/WAL-rotation protocol (`manifest`)
//! - Manual full compaction preserving tombstones (`engine::Engine::compact`)
//! - Advisory exclusive directory lock (`lock`)

#![forbid(unsafe_code)]

pub mod engine;
pub mod env;
pub mod error;
pub mod lock;
pub mod manifest;
pub mod memtable;
pub mod raft;
pub mod raft_storage;
pub mod sstable;
pub mod txn;
pub mod types;
pub mod wal;

pub use engine::Engine;
pub use error::{EngineError, Result};
pub use types::{
    EngineOptions, EngineStats, KeyValue, SequenceNumber, VerifyReport, MAX_KEY_BYTES,
    MAX_VALUE_BYTES,
};
