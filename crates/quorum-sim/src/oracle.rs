use std::collections::BTreeMap;

use quorum_core::raft::{LogIndex, NodeId, Term};
use serde::{Deserialize, Serialize};

/// Independent sequential oracle tracking ledger conservation & client outcomes.
#[derive(Debug, Clone, Default)]
pub struct LedgerOracle {
    /// Two ledger keys ("A", "B") initialized to 100 each => conservation sum == 200.
    pub a: i64,
    pub b: i64,
    /// Map from `request_id` -> committed `(delta, applied_index)`.
    pub committed_requests: BTreeMap<String, i64>,
    /// Requests proposed/in-flight whose response may have been lost.
    pub pending_requests: BTreeMap<String, i64>,
    /// Leaders observed per term (must be at most 1).
    pub leaders_by_term: BTreeMap<Term, NodeId>,
    /// Committed log entries per index (index -> (term, command)).
    pub committed_log: BTreeMap<LogIndex, (Term, Vec<u8>)>,
}

impl LedgerOracle {
    pub fn new() -> Self {
        Self {
            a: 100,
            b: 100,
            ..Self::default()
        }
    }

    pub fn check_conservation(&self, observed_a: i64, observed_b: i64) -> Option<String> {
        if observed_a + observed_b != 200 {
            return Some(format!(
                "conservation violated: A={observed_a} + B={observed_b} != 200"
            ));
        }
        None
    }

    pub fn record_leader(&mut self, term: Term, node_id: NodeId) -> Option<String> {
        if let Some(&prev) = self.leaders_by_term.get(&term) {
            if prev != node_id {
                return Some(format!(
                    "election safety violated: term {term} had leaders {prev} and {node_id}"
                ));
            }
        } else {
            self.leaders_by_term.insert(term, node_id);
        }
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvariantViolation {
    pub kind: String,
    pub detail: String,
    pub step: usize,
}
