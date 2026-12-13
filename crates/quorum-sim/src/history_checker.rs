//! Independent Wing & Gong / Porcupine-style concurrent linearizability history checker.
//!
//! This verifier intentionally shares zero consensus or storage code with `quorum_core::RaftNode`
//! or `quorum_core::TxnEngine`. It models an abstract sequential key-value + idempotency map
//! specification over recorded real-time invocation `[invoke_ns, return_ns]` intervals.

use std::collections::{BTreeMap, HashSet};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum HistoryWrite {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum HistoryOp {
    Get {
        namespace: String,
        key: Vec<u8>,
    },
    Batch {
        namespace: String,
        request_id: String,
        payload_hash: String,
        writes: Vec<HistoryWrite>,
    },
    TxnStatus {
        request_id: String,
        payload_hash: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum HistoryOutcome {
    Value(Option<Vec<u8>>),
    Committed,
    RejectedPayloadMismatch,
    ExpiredOrUnknown,
    /// Client timed out / lost connection: operation may have linearized ONCE in `[invoke_ns, MAX]`
    /// or may never have taken effect.
    TimeoutAmbiguous,
    /// Server explicitly rejected operation prior to commit (e.g., NotLeader / Unauthorized).
    ErrorNotApplied,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryEvent {
    pub id: usize,
    pub client_id: usize,
    pub invoke_ns: u64,
    pub return_ns: u64,
    pub op: HistoryOp,
    pub outcome: HistoryOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearizabilityResult {
    pub ok: bool,
    pub total_events: usize,
    pub linearized_order: Vec<usize>,
    pub states_explored: usize,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct SeqModel {
    kv: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Maps request_id -> payload_hash of first durable commit.
    outcomes: BTreeMap<String, String>,
}

impl SeqModel {
    fn apply_if_valid(&self, op: &HistoryOp, outcome: &HistoryOutcome) -> Option<Self> {
        match (op, outcome) {
            (HistoryOp::Get { namespace, key }, HistoryOutcome::Value(observed)) => {
                let full_k = scoped_key(namespace, key);
                if self.kv.get(&full_k).cloned() == *observed {
                    Some(self.clone())
                } else {
                    None
                }
            }
            (
                HistoryOp::Batch {
                    namespace,
                    request_id,
                    payload_hash,
                    writes,
                },
                HistoryOutcome::Committed | HistoryOutcome::TimeoutAmbiguous,
            ) => {
                if let Some(prev_hash) = self.outcomes.get(request_id) {
                    if prev_hash == payload_hash {
                        // Idempotent retry: returns Committed without re-applying mutations!
                        Some(self.clone())
                    } else {
                        None
                    }
                } else {
                    let mut next = self.clone();
                    next.outcomes
                        .insert(request_id.clone(), payload_hash.clone());
                    for w in writes {
                        match w {
                            HistoryWrite::Put { key, value } => {
                                next.kv.insert(scoped_key(namespace, key), value.clone());
                            }
                            HistoryWrite::Delete { key } => {
                                next.kv.remove(&scoped_key(namespace, key));
                            }
                        }
                    }
                    Some(next)
                }
            }
            (
                HistoryOp::Batch {
                    request_id,
                    payload_hash,
                    ..
                },
                HistoryOutcome::RejectedPayloadMismatch,
            ) => {
                if self
                    .outcomes
                    .get(request_id)
                    .is_some_and(|prev| prev != payload_hash)
                {
                    Some(self.clone())
                } else {
                    None
                }
            }
            (
                HistoryOp::TxnStatus {
                    request_id,
                    payload_hash,
                },
                HistoryOutcome::Committed,
            ) => {
                if self.outcomes.get(request_id) == Some(payload_hash) {
                    Some(self.clone())
                } else {
                    None
                }
            }
            (
                HistoryOp::TxnStatus {
                    request_id,
                    payload_hash,
                },
                HistoryOutcome::RejectedPayloadMismatch,
            ) => {
                if self
                    .outcomes
                    .get(request_id)
                    .is_some_and(|prev| prev != payload_hash)
                {
                    Some(self.clone())
                } else {
                    None
                }
            }
            (HistoryOp::TxnStatus { request_id, .. }, HistoryOutcome::ExpiredOrUnknown) => {
                if !self.outcomes.contains_key(request_id) {
                    Some(self.clone())
                } else {
                    None
                }
            }
            (_, HistoryOutcome::ErrorNotApplied) => Some(self.clone()),
            _ => None,
        }
    }
}

fn scoped_key(namespace: &str, key: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(2 + namespace.len() + 1 + key.len());
    k.extend_from_slice(b"u:");
    k.extend_from_slice(namespace.as_bytes());
    k.push(b':');
    k.extend_from_slice(key);
    k
}

/// Verify whether a recorded concurrent history satisfies strict linearizability.
///
/// Limitations documented for honesty:
/// - Performs bounded DFS with memoization over concurrent overlap windows (`max_states = 200_000`).
/// - Assumes recorded `invoke_ns <= return_ns` comes from a single observer monotonic clock.
pub fn check_linearizable(events: &[HistoryEvent]) -> LinearizabilityResult {
    for ev in events {
        if ev.invoke_ns > ev.return_ns {
            return LinearizabilityResult {
                ok: false,
                total_events: events.len(),
                linearized_order: Vec::new(),
                states_explored: 0,
                error: Some(format!(
                    "malformed event {} has invoke_ns {} > return_ns {}",
                    ev.id, ev.invoke_ns, ev.return_ns
                )),
            };
        }
    }

    // Drop explicit ErrorNotApplied calls from linearization search (they never took effect).
    let active: Vec<HistoryEvent> = events
        .iter()
        .filter(|e| e.outcome != HistoryOutcome::ErrorNotApplied)
        .cloned()
        .collect();

    if active.is_empty() {
        return LinearizabilityResult {
            ok: true,
            total_events: events.len(),
            linearized_order: Vec::new(),
            states_explored: 1,
            error: None,
        };
    }

    let mut applied = vec![false; active.len()];
    let mut order = Vec::with_capacity(active.len());
    let mut visited: HashSet<(Vec<bool>, SeqModel)> = HashSet::new();
    let mut states_explored = 0usize;
    let max_states = 200_000usize;

    let ok = dfs_linearize(
        &active,
        &SeqModel::default(),
        &mut applied,
        &mut order,
        &mut visited,
        &mut states_explored,
        max_states,
    );

    if ok {
        LinearizabilityResult {
            ok: true,
            total_events: events.len(),
            linearized_order: order,
            states_explored,
            error: None,
        }
    } else {
        let reason = if states_explored >= max_states {
            format!("linearizability search exceeded state cap {max_states}")
        } else {
            "no valid real-time sequential linearization exists for recorded history".to_string()
        };
        LinearizabilityResult {
            ok: false,
            total_events: events.len(),
            linearized_order: Vec::new(),
            states_explored,
            error: Some(reason),
        }
    }
}

fn dfs_linearize(
    events: &[HistoryEvent],
    model: &SeqModel,
    applied: &mut [bool],
    order: &mut Vec<usize>,
    visited: &mut HashSet<(Vec<bool>, SeqModel)>,
    states_explored: &mut usize,
    max_states: usize,
) -> bool {
    *states_explored += 1;
    if *states_explored >= max_states {
        return false;
    }

    // All definitely-completed operations must be applied; ambiguous timeouts MAY remain unapplied.
    let mut all_required_done = true;
    let mut earliest_required_return = u64::MAX;
    for (idx, ev) in events.iter().enumerate() {
        if !applied[idx] && ev.outcome != HistoryOutcome::TimeoutAmbiguous {
            all_required_done = false;
            if ev.return_ns < earliest_required_return {
                earliest_required_return = ev.return_ns;
            }
        }
    }
    if all_required_done {
        return true;
    }

    let memo_key = (applied.to_vec(), model.clone());
    if !visited.insert(memo_key) {
        return false;
    }

    // Real-time constraint: candidate `j` may execute next ONLY if `j.invoke_ns <= earliest_required_return`
    // (no unapplied definitely-completed operation returned strictly before `j` was even invoked).
    for (idx, ev) in events.iter().enumerate() {
        if applied[idx] {
            continue;
        }
        if ev.invoke_ns > earliest_required_return {
            continue;
        }
        if let Some(next_model) = model.apply_if_valid(&ev.op, &ev.outcome) {
            applied[idx] = true;
            order.push(ev.id);
            if dfs_linearize(
                events,
                &next_model,
                applied,
                order,
                visited,
                states_explored,
                max_states,
            ) {
                return true;
            }
            order.pop();
            applied[idx] = false;
        }
    }
    false
}
