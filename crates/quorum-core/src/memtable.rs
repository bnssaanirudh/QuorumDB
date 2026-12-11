use std::collections::BTreeMap;

use crate::types::SequenceNumber;

/// In-memory entry distinguishing live values from tombstones (Section 3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemValue {
    Put {
        sequence: SequenceNumber,
        value: Vec<u8>,
    },
    Delete {
        sequence: SequenceNumber,
    },
}

impl MemValue {
    pub fn sequence(&self) -> SequenceNumber {
        match self {
            Self::Put { sequence, .. } | Self::Delete { sequence } => *sequence,
        }
    }

    fn byte_size(&self) -> usize {
        match self {
            Self::Put { value, .. } => value.len(),
            Self::Delete { .. } => 0,
        }
    }
}

/// Ordered in-memory table backed by `BTreeMap` with lexicographic raw-byte ordering.
#[derive(Debug, Default)]
pub struct MemTable {
    entries: BTreeMap<Vec<u8>, MemValue>,
    approx_bytes: usize,
}

impl MemTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply a Put or Delete only if `sequence` is strictly newer than any existing entry.
    pub fn apply(&mut self, key: Vec<u8>, entry: MemValue) {
        let key_len = key.len();
        let new_val_len = entry.byte_size();
        if let Some(prev) = self.entries.get(&key) {
            if entry.sequence() <= prev.sequence() {
                return;
            }
            self.approx_bytes = self
                .approx_bytes
                .saturating_sub(prev.byte_size())
                .saturating_add(new_val_len);
            self.entries.insert(key, entry);
        } else {
            self.approx_bytes = self
                .approx_bytes
                .saturating_add(key_len)
                .saturating_add(new_val_len);
            self.entries.insert(key, entry);
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<&MemValue> {
        self.entries.get(key)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn approx_bytes(&self) -> usize {
        self.approx_bytes
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Vec<u8>, &MemValue)> {
        self.entries.iter()
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.approx_bytes = 0;
    }
}
