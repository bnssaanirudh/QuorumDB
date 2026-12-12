//! Atomic multi-key batch execution and bounded request-ID outcome resolution
//! (Section 1.8, 1.14, 1.16, Fig. 1.6).
//!
//! User keys are stored under prefix `u:<namespace>:<key>` and recorded request
//! outcomes under prefix `o:<request_id>` within the **same** atomic `Engine::apply_batch`
//! WAL frame, ensuring data effects and recorded outcomes are atomic under crash recovery.

use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::engine::Engine;
use crate::error::{EngineError, Result};
use crate::types::{KeyValue, SequenceNumber, WriteOp, MAX_BATCH_OPS};

const USER_PREFIX: &[u8] = b"u:";
const OUTCOME_PREFIX: &[u8] = b"o:";

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RequestId(pub String);

/// 256-bit SHA-256 payload digest encoded as lowercase hex.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PayloadHash(pub String);

impl PayloadHash {
    pub fn compute_for_ops(namespace: &str, ops: &[WriteOp]) -> Result<Self> {
        let canonical = serde_json::to_vec(&(namespace, ops))
            .map_err(|e| EngineError::InvalidInput(e.to_string()))?;
        Ok(Self(sha256_hex(&canonical)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxnRequest {
    pub namespace: String,
    pub request_id: RequestId,
    pub payload_hash: PayloadHash,
    pub operations: Vec<WriteOp>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RequestStatus {
    Pending,
    Committed { applied_sequence: SequenceNumber },
    Rejected { reason: String },
    UnknownOrExpired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StoredOutcome {
    payload_hash: PayloadHash,
    applied_sequence: SequenceNumber,
    recorded_at_ms: u64,
}

/// Transactional state machine backed directly by [`Engine`] atomic WAL batches.
#[derive(Debug)]
pub struct TxnEngine {
    engine: Engine,
    retention_window_ms: u64,
    apply_lock: Mutex<()>,
}

impl TxnEngine {
    pub fn new(engine: Engine, retention_window_ms: u64) -> Self {
        Self {
            engine,
            retention_window_ms,
            apply_lock: Mutex::new(()),
        }
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// Apply a committed transaction atomically with its outcome record (`apply_committed`, Sec. 1.16).
    ///
    /// - Replaying the same `request_id` + matching `payload_hash` returns the original stored outcome
    ///   without applying a second database effect (even across crashes/reopens).
    /// - Replaying the same `request_id` with a different `payload_hash` returns `PayloadMismatch`.
    pub fn apply_committed(&self, req: &TxnRequest, now_ms: u64) -> Result<RequestStatus> {
        if req.request_id.0.is_empty() || req.request_id.0.len() > 256 {
            return Err(EngineError::InvalidInput(
                "request_id length must be in 1..=256".to_string(),
            ));
        }
        validate_namespace(&req.namespace)?;
        if req.operations.is_empty() || req.operations.len() >= MAX_BATCH_OPS {
            // Reserve 1 slot in the batch for the atomic outcome record.
            return Err(EngineError::InvalidInput(format!(
                "transaction operations count {} must be in 1..={}",
                req.operations.len(),
                MAX_BATCH_OPS - 1
            )));
        }
        let expected_hash = PayloadHash::compute_for_ops(&req.namespace, &req.operations)?;
        if expected_hash != req.payload_hash {
            return Err(EngineError::PayloadMismatch);
        }

        let _guard = self.apply_lock.lock().map_err(|_| {
            EngineError::InvalidInput("transaction engine mutex poisoned".to_string())
        })?;

        let outcome_key = outcome_key_for(&req.request_id);
        if let Some(existing_bytes) = self.engine.get(&outcome_key)? {
            let stored: StoredOutcome =
                serde_json::from_slice(&existing_bytes).map_err(|e| EngineError::Corruption {
                    file: "outcome_table".to_string(),
                    offset: 0,
                    detail: format!("corrupt stored outcome: {e}"),
                })?;
            if stored.payload_hash != req.payload_hash {
                return Err(EngineError::PayloadMismatch);
            }
            if now_ms.saturating_sub(stored.recorded_at_ms) > self.retention_window_ms {
                return Ok(RequestStatus::UnknownOrExpired);
            }
            return Ok(RequestStatus::Committed {
                applied_sequence: stored.applied_sequence,
            });
        }

        // Build single atomic batch combining user effects + outcome index record.
        let mut batch = Vec::with_capacity(req.operations.len() + 1);
        for op in &req.operations {
            match op {
                WriteOp::Put { key, value } => {
                    batch.push(WriteOp::Put {
                        key: namespaced_key(&req.namespace, key),
                        value: value.clone(),
                    });
                }
                WriteOp::Delete { key } => {
                    batch.push(WriteOp::Delete {
                        key: namespaced_key(&req.namespace, key),
                    });
                }
            }
        }

        let tentative_seq = self.engine.stats()?.last_sequence + 1;
        let stored = StoredOutcome {
            payload_hash: req.payload_hash.clone(),
            applied_sequence: tentative_seq,
            recorded_at_ms: now_ms,
        };
        let outcome_bytes =
            serde_json::to_vec(&stored).map_err(|e| EngineError::InvalidInput(e.to_string()))?;
        batch.push(WriteOp::Put {
            key: outcome_key,
            value: outcome_bytes,
        });

        let applied_sequence = self.engine.apply_batch(batch)?;
        Ok(RequestStatus::Committed { applied_sequence })
    }

    /// Resolve a client request ID within the declared retention contract (Fig. 1.6).
    pub fn resolve_status(
        &self,
        request_id: &RequestId,
        payload_hash: &PayloadHash,
        now_ms: u64,
    ) -> Result<RequestStatus> {
        let outcome_key = outcome_key_for(request_id);
        let Some(bytes) = self.engine.get(&outcome_key)? else {
            return Ok(RequestStatus::UnknownOrExpired);
        };
        let stored: StoredOutcome =
            serde_json::from_slice(&bytes).map_err(|e| EngineError::Corruption {
                file: "outcome_table".to_string(),
                offset: 0,
                detail: format!("corrupt stored outcome: {e}"),
            })?;
        if stored.payload_hash != *payload_hash {
            return Err(EngineError::PayloadMismatch);
        }
        if now_ms.saturating_sub(stored.recorded_at_ms) > self.retention_window_ms {
            return Ok(RequestStatus::UnknownOrExpired);
        }
        Ok(RequestStatus::Committed {
            applied_sequence: stored.applied_sequence,
        })
    }

    pub fn get(&self, namespace: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        validate_namespace(namespace)?;
        self.engine.get(&namespaced_key(namespace, key))
    }

    pub fn scan_namespace(&self, namespace: &str, limit: usize) -> Result<Vec<KeyValue>> {
        validate_namespace(namespace)?;
        let prefix = format!("u:{namespace}:");
        let mut end = prefix.as_bytes().to_vec();
        // Exclusive upper bound for prefix scan.
        if let Some(last) = end.last_mut() {
            *last = last.saturating_add(1);
        }
        let rows = self.engine.scan(prefix.as_bytes(), Some(&end), limit)?;
        Ok(rows
            .into_iter()
            .filter_map(|kv| {
                kv.key.strip_prefix(prefix.as_bytes()).map(|k| KeyValue {
                    key: k.to_vec(),
                    value: kv.value,
                })
            })
            .collect())
    }
}

fn validate_namespace(namespace: &str) -> Result<()> {
    if namespace.is_empty() || namespace.contains(':') || namespace.len() > 128 {
        return Err(EngineError::InvalidInput(
            "namespace must be non-empty, <= 128 bytes, and contain no ':'".to_string(),
        ));
    }
    Ok(())
}

fn namespaced_key(namespace: &str, key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(USER_PREFIX.len() + namespace.len() + 1 + key.len());
    out.extend_from_slice(USER_PREFIX);
    out.extend_from_slice(namespace.as_bytes());
    out.push(b':');
    out.extend_from_slice(key);
    out
}

fn outcome_key_for(request_id: &RequestId) -> Vec<u8> {
    let mut out = Vec::with_capacity(OUTCOME_PREFIX.len() + request_id.0.len());
    out.extend_from_slice(OUTCOME_PREFIX);
    out.extend_from_slice(request_id.0.as_bytes());
    out
}

/// Pure-Rust FIPS 180-4 SHA-256 hex digest (zero extra external crate dependencies).
pub fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64) * 8;
    let mut padded = data.to_vec();
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().expect("4 bytes"));
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = String::with_capacity(64);
    for word in h {
        use std::fmt::Write;
        let _ = write!(&mut out, "{word:08x}");
    }
    out
}
