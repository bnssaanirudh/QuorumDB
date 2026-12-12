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
    /// Highest linearizable ReadIndex confirmed so far (monotonicity check).
    pub max_read_index: LogIndex,
}

#[derive(Debug, Clone, Deserialize)]
struct OracleTransferCmd {
    request_id: String,
    delta: i64,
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

    /// Compute the deterministic ledger state `(A, B)` for all committed entries `1..=up_to`.
    pub fn expected_state_up_to(&self, up_to: LogIndex) -> (i64, i64) {
        let mut a = 100i64;
        let mut b = 100i64;
        let mut seen = std::collections::HashSet::new();
        for (&idx, (_, cmd_bytes)) in &self.committed_log {
            if idx > up_to {
                break;
            }
            if cmd_bytes.is_empty() {
                continue;
            }
            if let Ok(cmd) = serde_json::from_slice::<OracleTransferCmd>(cmd_bytes) {
                if seen.insert(cmd.request_id) {
                    a -= cmd.delta;
                    b += cmd.delta;
                }
            }
        }
        (a, b)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvariantViolation {
    pub kind: String,
    pub detail: String,
    pub step: usize,
}
