use thiserror::Error;

/// Canonical result alias for `quorum-core` operations.
pub type Result<T> = std::result::Result<T, EngineError>;

/// Typed failure categories specified in Phase 1 Architecture (Section 3).
#[derive(Debug, Error)]
pub enum EngineError {
    #[error("invalid input: {0}")]
    InvalidInput(String),

    #[error("database directory is locked by another process")]
    BusyLock,

    #[error("I/O error during {op}: {source}")]
    Io {
        op: &'static str,
        #[source]
        source: std::io::Error,
    },

    #[error("storage corruption in {file} at offset {offset}: {detail}")]
    Corruption {
        file: String,
        offset: u64,
        detail: String,
    },

    #[error("unsupported disk format version {found} in {file}")]
    UnsupportedFormat { file: String, found: u32 },

    #[error("engine instance is poisoned due to prior uncertain write/sync failure: {0}")]
    Poisoned(String),

    #[error("not leader; current hint: {0:?}")]
    NotLeader(Option<u64>),

    #[error("quorum unavailable")]
    QuorumUnavailable,

    #[error("payload hash mismatch for existing request_id")]
    PayloadMismatch,

    #[error("feature not implemented in current milestone: {0}")]
    NotImplemented(&'static str),
}
