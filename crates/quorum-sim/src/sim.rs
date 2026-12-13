use std::collections::{BTreeMap, HashSet, VecDeque};

use quorum_core::env::{RngSource, SplitMixRng};
use quorum_core::raft::{
    NodeId, PersistentRaftState, RaftAction, RaftConfig, RaftLogEntry, RaftNode, RaftRpc, Term,
    FIXED_CLUSTER_NODES,
};
use serde::{Deserialize, Serialize};

use crate::oracle::{InvariantViolation, LedgerOracle};

/// Isolated mutant defect families for controlled fault-discovery evaluation (Sec. 1.18).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MutantKind {
    None,
    // Development mutants:
    AllowFollowerLinearizableRead,
    SkipLogUpToDateCheck,
    DropVolatileCrashRollback,
    // Held-out evaluation defect families:
    DuplicateRetryApplyAfterFailover,
    CommitFromPreviousTermDirectly,
    DropCommittedOutcomeOnCrash,
}

impl MutantKind {
    pub const DEV_SET: [Self; 3] = [
        Self::AllowFollowerLinearizableRead,
        Self::SkipLogUpToDateCheck,
        Self::DropVolatileCrashRollback,
    ];

    pub const HELD_OUT_SET: [Self; 3] = [
        Self::DuplicateRetryApplyAfterFailover,
        Self::CommitFromPreviousTermDirectly,
        Self::DropCommittedOutcomeOnCrash,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::None => "None",
            Self::AllowFollowerLinearizableRead => "AllowFollowerLinearizableRead",
            Self::SkipLogUpToDateCheck => "SkipLogUpToDateCheck",
            Self::DropVolatileCrashRollback => "DropVolatileCrashRollback",
            Self::DuplicateRetryApplyAfterFailover => "DuplicateRetryApplyAfterFailover",
            Self::CommitFromPreviousTermDirectly => "CommitFromPreviousTermDirectly",
            Self::DropCommittedOutcomeOnCrash => "DropCommittedOutcomeOnCrash",
        }
    }
}

/// Deterministic discrete simulation event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SimEvent {
    Tick { node: NodeId, dt_ms: u64 },
    DeliverNextRpc { duplicate: bool, reorder: bool },
    DropNextRpc,
    PartitionNode { node: NodeId },
    HealNetwork,
    CrashNode { node: NodeId, lose_volatile: bool },
    FsyncNodeDisk { node: NodeId },
    RestartNode { node: NodeId },
    ClientTransfer { request_id: String, delta: i64 },
    ClientLinearizableRead,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SimTransferCmd {
    request_id: String,
    delta: i64,
}

#[derive(Debug, Clone)]
struct SimNodeDisk {
    durable_raft: PersistentRaftState,
    volatile_raft: PersistentRaftState,
    durable_a: i64,
    durable_b: i64,
    durable_outcomes: BTreeMap<String, i64>,
    volatile_a: i64,
    volatile_b: i64,
    volatile_outcomes: BTreeMap<String, i64>,
    crashed: bool,
}

impl Default for SimNodeDisk {
    fn default() -> Self {
        Self {
            durable_raft: PersistentRaftState::default(),
            volatile_raft: PersistentRaftState::default(),
            durable_a: 100,
            durable_b: 100,
            durable_outcomes: BTreeMap::new(),
            volatile_a: 100,
            volatile_b: 100,
            volatile_outcomes: BTreeMap::new(),
            crashed: false,
        }
    }
}

#[derive(Debug, Clone)]
struct QueuedRpc {
    from: NodeId,
    to: NodeId,
    rpc: RaftRpc,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CommitPhase {
    NoLeader,
    HasLeader,
    ReplicatedPending,
    Committed,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RetryStatus {
    Fresh,
    ReplayedKnownId,
    PostFailoverRetry,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DurabilityPhase {
    VolatileOnly,
    WalDurable,
    CrashRecovery,
}

/// Equation 1.1 compact semantic signature:
/// `sigma(h) = (term, commit_phase, retry_status, durability_phase)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SemanticSignature {
    pub term: Term,
    pub commit_phase: CommitPhase,
    pub retry_status: RetryStatus,
    pub durability_phase: DurabilityPhase,
}

#[derive(Debug, Clone)]
pub struct SimRunResult {
    pub trace_hash: u32,
    pub violation: Option<InvariantViolation>,
    pub observed_signatures: Vec<SemanticSignature>,
}

pub struct SimCluster {
    pub mutant: MutantKind,
    pub now_ms: u64,
    nodes: BTreeMap<NodeId, RaftNode>,
    disks: BTreeMap<NodeId, SimNodeDisk>,
    queue: VecDeque<QueuedRpc>,
    partitioned: HashSet<NodeId>,
    oracle: LedgerOracle,
    last_leader_seen: Option<NodeId>,
    pending_read_min_sum_check: Vec<(NodeId, u64)>,
    seen_request_ids: HashSet<String>,
    failover_happened: bool,
    applied_requests_per_node: BTreeMap<NodeId, HashSet<String>>,
}

impl SimCluster {
    pub fn new(mutant: MutantKind) -> Self {
        let mut nodes = BTreeMap::new();
        let mut disks = BTreeMap::new();
        for id in FIXED_CLUSTER_NODES {
            let cfg = RaftConfig::three_node(id, 150 + id * 40);
            nodes.insert(id, RaftNode::new(cfg, PersistentRaftState::default(), 0));
            disks.insert(id, SimNodeDisk::default());
        }
        Self {
            mutant,
            now_ms: 0,
            nodes,
            disks,
            queue: VecDeque::new(),
            partitioned: HashSet::new(),
            oracle: LedgerOracle::new(),
            last_leader_seen: None,
            pending_read_min_sum_check: Vec::new(),
            seen_request_ids: HashSet::new(),
            failover_happened: false,
            applied_requests_per_node: FIXED_CLUSTER_NODES
                .into_iter()
                .map(|id| (id, HashSet::new()))
                .collect(),
        }
    }

    pub fn run_trace(&mut self, events: &[SimEvent]) -> SimRunResult {
        let mut trace_crc = 0u32;
        let mut sigs = Vec::with_capacity(events.len());

        for (step, ev) in events.iter().enumerate() {
            let ev_bytes = serde_json::to_vec(ev).unwrap_or_default();
            trace_crc = crc32c::crc32c_append(trace_crc, &ev_bytes);

            if let Some(v) = self.apply_event(step, ev) {
                sigs.push(self.current_signature(ev));
                return SimRunResult {
                    trace_hash: trace_crc,
                    violation: Some(v),
                    observed_signatures: sigs,
                };
            }
            sigs.push(self.current_signature(ev));
        }

        SimRunResult {
            trace_hash: trace_crc,
            violation: None,
            observed_signatures: sigs,
        }
    }

    fn current_signature(&self, ev: &SimEvent) -> SemanticSignature {
        let max_term = self
            .nodes
            .values()
            .map(|n| n.persistent.current_term)
            .max()
            .unwrap_or(0);
        let leader = self.nodes.values().find(|n| n.is_leader());
        let commit_phase = match leader {
            None => CommitPhase::NoLeader,
            Some(l) if l.commit_index < l.persistent.last_log_index() => {
                CommitPhase::ReplicatedPending
            }
            Some(l) if l.commit_index > 0 => CommitPhase::Committed,
            Some(_) => CommitPhase::HasLeader,
        };
        let retry_status = match ev {
            SimEvent::ClientTransfer { request_id, .. }
                if self.seen_request_ids.contains(request_id) =>
            {
                if self.failover_happened {
                    RetryStatus::PostFailoverRetry
                } else {
                    RetryStatus::ReplayedKnownId
                }
            }
            _ => RetryStatus::Fresh,
        };
        let durability_phase = match ev {
            SimEvent::CrashNode {
                lose_volatile: true,
                ..
            } => DurabilityPhase::VolatileOnly,
            SimEvent::RestartNode { .. } => DurabilityPhase::CrashRecovery,
            _ => DurabilityPhase::WalDurable,
        };

        SemanticSignature {
            term: max_term,
            commit_phase,
            retry_status,
            durability_phase,
        }
    }

    fn apply_event(&mut self, step: usize, ev: &SimEvent) -> Option<InvariantViolation> {
        match ev {
            SimEvent::Tick { node, dt_ms } => {
                self.now_ms = self.now_ms.saturating_add(*dt_ms);
                if self.disks[node].crashed {
                    return None;
                }
                let acts = self.nodes.get_mut(node).unwrap().tick(self.now_ms);
                if let Some(v) = self.process_node_actions(*node, acts, step) {
                    return Some(v);
                }
            }

            SimEvent::DeliverNextRpc { duplicate, reorder } => {
                if self.queue.is_empty() {
                    return None;
                }
                let item = if *reorder && self.queue.len() > 1 {
                    let idx = self.queue.len() - 1;
                    self.queue.remove(idx).unwrap()
                } else {
                    self.queue.pop_front().unwrap()
                };
                if *duplicate {
                    self.queue.push_back(item.clone());
                }
                if self.disks[&item.to].crashed
                    || self.partitioned.contains(&item.from)
                    || self.partitioned.contains(&item.to)
                {
                    return None;
                }

                // Mutant: SkipLogUpToDateCheck grants votes to stale candidates.
                if self.mutant == MutantKind::SkipLogUpToDateCheck {
                    if let RaftRpc::RequestVote {
                        term, candidate_id, ..
                    } = item.rpc
                    {
                        let target = self.nodes.get_mut(&item.to).unwrap();
                        if term >= target.persistent.current_term {
                            target.persistent.current_term = term;
                            target.persistent.voted_for = Some(candidate_id);
                            self.queue.push_back(QueuedRpc {
                                from: item.to,
                                to: candidate_id,
                                rpc: RaftRpc::RequestVoteResp {
                                    term,
                                    voter_id: item.to,
                                    vote_granted: true,
                                },
                            });
                            return None;
                        }
                    }
                }

                // Mutant: CommitFromPreviousTermDirectly commits stale-term entries on majority.
                if self.mutant == MutantKind::CommitFromPreviousTermDirectly {
                    if let RaftRpc::AppendEntriesResp {
                        success: true,
                        match_index,
                        ..
                    } = item.rpc
                    {
                        let leader = self.nodes.get_mut(&item.to).unwrap();
                        if leader.is_leader() && match_index > leader.commit_index {
                            leader.commit_index = match_index;
                            let start = leader.last_applied as usize;
                            let end = leader.commit_index as usize;
                            if end > start && end <= leader.persistent.log.len() {
                                let batch = leader.persistent.log[start..end].to_vec();
                                leader.last_applied = leader.commit_index;
                                if let Some(v) = self.apply_committed_entries(item.to, batch, step)
                                {
                                    return Some(v);
                                }
                            }
                        }
                    }
                }

                let acts =
                    self.nodes
                        .get_mut(&item.to)
                        .unwrap()
                        .step(self.now_ms, item.from, item.rpc);
                if let Some(v) = self.process_node_actions(item.to, acts, step) {
                    return Some(v);
                }
            }

            SimEvent::DropNextRpc => {
                let _ = self.queue.pop_front();
            }

            SimEvent::PartitionNode { node } => {
                self.partitioned.insert(*node);
            }

            SimEvent::HealNetwork => {
                self.partitioned.clear();
            }

            SimEvent::CrashNode {
                node,
                lose_volatile,
            } => {
                let d = self.disks.get_mut(node).unwrap();
                d.crashed = true;
                if *lose_volatile {
                    if self.mutant == MutantKind::DropVolatileCrashRollback {
                        // Mutant: accidentally promotes volatile log to durable across crash.
                        d.durable_raft = d.volatile_raft.clone();
                    } else {
                        d.volatile_raft = d.durable_raft.clone();
                        d.volatile_a = d.durable_a;
                        d.volatile_b = d.durable_b;
                        d.volatile_outcomes = d.durable_outcomes.clone();
                    }
                }
                if self.mutant == MutantKind::DropCommittedOutcomeOnCrash {
                    // Mutant: drops durable idempotency table on crash.
                    d.durable_outcomes.clear();
                    d.volatile_outcomes.clear();
                }
                self.failover_happened = true;
            }

            SimEvent::FsyncNodeDisk { node } => {
                let d = self.disks.get_mut(node).unwrap();
                if !d.crashed {
                    d.durable_raft = d.volatile_raft.clone();
                    d.durable_a = d.volatile_a;
                    d.durable_b = d.volatile_b;
                    d.durable_outcomes = d.volatile_outcomes.clone();
                }
            }

            SimEvent::RestartNode { node } => {
                let d = self.disks.get_mut(node).unwrap();
                d.crashed = false;
                let restored_state = d.durable_raft.clone();
                d.volatile_raft = restored_state.clone();
                d.volatile_a = d.durable_a;
                d.volatile_b = d.durable_b;
                d.volatile_outcomes = d.durable_outcomes.clone();
                let cfg = RaftConfig::three_node(*node, 150 + (*node) * 40);
                self.nodes
                    .insert(*node, RaftNode::new(cfg, restored_state, self.now_ms));
            }

            SimEvent::ClientTransfer { request_id, delta } => {
                self.seen_request_ids.insert(request_id.clone());
                let leader_id = self
                    .nodes
                    .iter()
                    .find(|(id, n)| !self.disks[id].crashed && n.is_leader())
                    .map(|(id, _)| *id);
                let lid = leader_id?;
                let cmd = serde_json::to_vec(&SimTransferCmd {
                    request_id: request_id.clone(),
                    delta: *delta,
                })
                .unwrap();
                if let Ok((_, acts)) = self.nodes.get_mut(&lid).unwrap().propose(cmd) {
                    if let Some(v) = self.process_node_actions(lid, acts, step) {
                        return Some(v);
                    }
                }
            }

            SimEvent::ClientLinearizableRead => {
                // Mutant: AllowFollowerLinearizableRead reads directly from an arbitrary follower.
                if self.mutant == MutantKind::AllowFollowerLinearizableRead {
                    if let Some((&fid, fnode)) = self
                        .nodes
                        .iter()
                        .find(|(id, n)| !self.disks[id].crashed && !n.is_leader())
                    {
                        if let Some((&lid, lnode)) = self
                            .nodes
                            .iter()
                            .find(|(id, n)| !self.disks[id].crashed && n.is_leader())
                        {
                            let d_f = &self.disks[&fid];
                            let d_l = &self.disks[&lid];
                            if fnode.last_applied < lnode.last_applied
                                && (d_f.durable_a != d_l.durable_a
                                    || d_f.durable_b != d_l.durable_b)
                            {
                                return Some(InvariantViolation {
                                    kind: "stale_follower_read".to_string(),
                                    detail: format!(
                                        "follower {fid} (applied={}) served stale state ({},{}) behind leader {lid} (applied={}, {},{})",
                                        fnode.last_applied, d_f.durable_a, d_f.durable_b,
                                        lnode.last_applied, d_l.durable_a, d_l.durable_b
                                    ),
                                    step,
                                });
                            }
                        }
                    }
                }

                let leader_id = self
                    .nodes
                    .iter()
                    .find(|(id, n)| !self.disks[id].crashed && n.is_leader())
                    .map(|(id, _)| *id);
                if let Some(lid) = leader_id {
                    if let Ok((rid, acts)) =
                        self.nodes.get_mut(&lid).unwrap().start_linearizable_read()
                    {
                        self.pending_read_min_sum_check.push((lid, rid));
                        if let Some(v) = self.process_node_actions(lid, acts, step) {
                            return Some(v);
                        }
                    }
                }
            }
        }
        None
    }

    fn process_node_actions(
        &mut self,
        node_id: NodeId,
        actions: Vec<RaftAction>,
        step: usize,
    ) -> Option<InvariantViolation> {
        let node_ref = self.nodes.get(&node_id).unwrap();
        if node_ref.is_leader() {
            if let Some(prev) = self.last_leader_seen {
                if prev != node_id {
                    self.failover_happened = true;
                }
            }
            self.last_leader_seen = Some(node_id);
            if let Some(err) = self
                .oracle
                .record_leader(node_ref.persistent.current_term, node_id)
            {
                return Some(InvariantViolation {
                    kind: "election_safety".to_string(),
                    detail: err,
                    step,
                });
            }
        }

        for act in actions {
            match act {
                RaftAction::PersistState => {
                    let state = self.nodes[&node_id].persistent.clone();
                    let disk = self.disks.get_mut(&node_id).unwrap();
                    disk.volatile_raft = state.clone();
                    if self.mutant != MutantKind::DropVolatileCrashRollback {
                        // Production path fsyncs Raft metadata before replying.
                        disk.durable_raft = state;
                    }
                }
                RaftAction::Send { to, rpc } => {
                    self.queue.push_back(QueuedRpc {
                        from: node_id,
                        to,
                        rpc,
                    });
                }
                RaftAction::ApplyCommitted(entries) => {
                    if let Some(v) = self.apply_committed_entries(node_id, entries, step) {
                        return Some(v);
                    }
                }
                RaftAction::ReadBarrierReady { read_index, .. } => {
                    let disk = &self.disks[&node_id];
                    if let Some(err) = self
                        .oracle
                        .check_conservation(disk.durable_a, disk.durable_b)
                    {
                        return Some(InvariantViolation {
                            kind: "read_conservation".to_string(),
                            detail: err,
                            step,
                        });
                    }
                    if read_index < self.oracle.max_read_index {
                        return Some(InvariantViolation {
                            kind: "linearizability_stale_read".to_string(),
                            detail: format!(
                                "node {node_id} ReadBarrierReady regressed from index {} to {}",
                                self.oracle.max_read_index, read_index
                            ),
                            step,
                        });
                    }
                    self.oracle.max_read_index = read_index;
                    let applied_idx = self.nodes[&node_id].last_applied;
                    let (exp_a, exp_b) = self.oracle.expected_state_up_to(applied_idx);
                    if (disk.durable_a, disk.durable_b) != (exp_a, exp_b) {
                        return Some(InvariantViolation {
                            kind: "linearizability_state_mismatch".to_string(),
                            detail: format!(
                                "node {node_id} at applied_idx={applied_idx} observed ({}, {}), expected ({exp_a}, {exp_b})",
                                disk.durable_a, disk.durable_b
                            ),
                            step,
                        });
                    }
                }
                RaftAction::SendSnapshotChunk { .. } | RaftAction::StageSnapshotChunk { .. } => {}
            }
        }

        None
    }

    fn apply_committed_entries(
        &mut self,
        node_id: NodeId,
        entries: Vec<RaftLogEntry>,
        step: usize,
    ) -> Option<InvariantViolation> {
        for entry in entries {
            // Check committed log agreement across all nodes at `entry.index`.
            if let Some((exp_term, exp_cmd)) = self.oracle.committed_log.get(&entry.index) {
                if *exp_term != entry.term || *exp_cmd != entry.command {
                    return Some(InvariantViolation {
                        kind: "log_matching".to_string(),
                        detail: format!(
                            "node {node_id} committed mismatch at index {}: got term={}, expected term={}",
                            entry.index, entry.term, exp_term
                        ),
                        step,
                    });
                }
            } else {
                self.oracle
                    .committed_log
                    .insert(entry.index, (entry.term, entry.command.clone()));
            }

            if entry.command.is_empty() {
                continue;
            }
            let Ok(cmd) = serde_json::from_slice::<SimTransferCmd>(&entry.command) else {
                continue;
            };

            let disk = self.disks.get_mut(&node_id).unwrap();
            let already_seen = disk.durable_outcomes.contains_key(&cmd.request_id);
            let node_applied = self.applied_requests_per_node.get_mut(&node_id).unwrap();
            if already_seen {
                if self.mutant == MutantKind::DuplicateRetryApplyAfterFailover
                    && self.failover_happened
                {
                    disk.durable_a -= cmd.delta;
                    disk.volatile_a = disk.durable_a;
                }
            } else {
                if !node_applied.insert(cmd.request_id.clone()) {
                    return Some(InvariantViolation {
                        kind: "idempotency_double_apply".to_string(),
                        detail: format!(
                            "node {node_id} applied request_id '{}' twice",
                            cmd.request_id
                        ),
                        step,
                    });
                }
                disk.durable_a -= cmd.delta;
                disk.durable_b += cmd.delta;
                disk.durable_outcomes
                    .insert(cmd.request_id.clone(), cmd.delta);
                disk.volatile_a = disk.durable_a;
                disk.volatile_b = disk.durable_b;
                disk.volatile_outcomes
                    .insert(cmd.request_id.clone(), cmd.delta);
            }

            if let Some(err) = self
                .oracle
                .check_conservation(disk.durable_a, disk.durable_b)
            {
                return Some(InvariantViolation {
                    kind: "conservation_or_duplicate_apply".to_string(),
                    detail: format!("node {node_id}: {err}"),
                    step,
                });
            }
        }
        None
    }
}

/// Minimize a failing trace by deleting non-essential events while preserving violation.
pub fn minimize_trace(mutant: MutantKind, failing_events: &[SimEvent]) -> Vec<SimEvent> {
    let mut current = failing_events.to_vec();
    let orig = SimCluster::new(mutant).run_trace(&current);
    let Some(orig_v) = orig.violation else {
        return current;
    };

    let mut i = 0;
    while i < current.len() && current.len() > 1 {
        let mut candidate = current.clone();
        candidate.remove(i);
        let res = SimCluster::new(mutant).run_trace(&candidate);
        if res
            .violation
            .as_ref()
            .is_some_and(|v| v.kind == orig_v.kind)
        {
            current = candidate;
        } else {
            i += 1;
        }
    }
    current
}

/// Generate a candidate event using a seeded RNG.
pub fn random_event(rng: &mut SplitMixRng, req_pool: &[String]) -> SimEvent {
    assert!(!req_pool.is_empty(), "req_pool must not be empty");
    let r = (rng.next_u64() % 100) as usize;
    let node = FIXED_CLUSTER_NODES[(rng.next_u64() as usize) % 3];
    if r < 22 {
        SimEvent::Tick {
            node,
            dt_ms: 60 + (rng.next_u64() % 140),
        }
    } else if r < 62 {
        SimEvent::DeliverNextRpc {
            duplicate: rng.next_u64().is_multiple_of(8),
            reorder: rng.next_u64().is_multiple_of(5),
        }
    } else if r < 66 {
        SimEvent::DropNextRpc
    } else if r < 72 {
        SimEvent::PartitionNode { node }
    } else if r < 77 {
        SimEvent::HealNetwork
    } else if r < 82 {
        SimEvent::CrashNode {
            node,
            lose_volatile: rng.next_u64().is_multiple_of(2),
        }
    } else if r < 85 {
        SimEvent::FsyncNodeDisk { node }
    } else if r < 88 {
        SimEvent::RestartNode { node }
    } else if r < 94 {
        let idx = (rng.next_u64() as usize) % req_pool.len();
        SimEvent::ClientTransfer {
            request_id: req_pool[idx].clone(),
            delta: 10,
        }
    } else {
        SimEvent::ClientLinearizableRead
    }
}

/// Targeted 5-node Raft Figure 8 scenario demonstrating why `CommitFromPreviousTermDirectly`
/// causes committed-log divergence on partial suffix replication, whereas QuorumDB's Raft
/// current-term commitment rule stays safe (`None` violations).
pub fn verify_figure8_commit_from_prev_term_scenario(
    mutant: MutantKind,
) -> Option<InvariantViolation> {
    let five_nodes = [1u64, 2, 3, 4, 5];
    let mk_node = |id: u64, st: PersistentRaftState| {
        let peers: Vec<NodeId> = five_nodes.iter().copied().filter(|&p| p != id).collect();
        RaftNode::new(RaftConfig::new(id, peers, 200).unwrap(), st, 0)
    };

    let mut nodes: BTreeMap<NodeId, RaftNode> = five_nodes
        .iter()
        .map(|&id| (id, mk_node(id, PersistentRaftState::default())))
        .collect();
    let mut committed_at: BTreeMap<u64, (Term, Vec<u8>)> = BTreeMap::new();

    // Helper: drive elections on `cand` over `voters` until `cand` becomes Leader (or reaches term >= min_term).
    let elect_subset = |cand: NodeId,
                        voters: &[NodeId],
                        min_term: Term,
                        nodes: &mut BTreeMap<NodeId, RaftNode>,
                        mut now_ms: u64| {
        loop {
            let mut acts = Vec::new();
            nodes
                .get_mut(&cand)
                .unwrap()
                .start_election(now_ms, &mut acts);
            let mut q: VecDeque<(NodeId, NodeId, RaftRpc)> = VecDeque::new();
            for a in acts {
                if let RaftAction::Send { to, rpc } = a {
                    if voters.contains(&to) {
                        q.push_back((cand, to, rpc));
                    }
                }
            }
            while let Some((from, to, rpc)) = q.pop_front() {
                let sub = nodes.get_mut(&to).unwrap().step(now_ms, from, rpc);
                for a in sub {
                    if let RaftAction::Send { to: t2, rpc: r2 } = a {
                        if matches!(
                            r2,
                            RaftRpc::RequestVote { .. } | RaftRpc::RequestVoteResp { .. }
                        ) && ((to == cand && voters.contains(&t2)) || t2 == cand)
                        {
                            q.push_back((to, t2, r2));
                        }
                    }
                }
            }
            let n = &nodes[&cand];
            if n.is_leader() && n.current_term() >= min_term {
                break;
            }
            now_ms += 50;
            assert!(now_ms < 5000, "candidate {cand} failed to win election");
        }
    };

    // (a) Node 1 wins term 1 with {1,2,3}, appends e1 (idx=1,term=1) & e2 (idx=2,term=1,"fig8-v1"),
    // replicates (e1, e2) ONLY to node 2. Nodes {3,4,5} logs stay empty!
    elect_subset(1, &[2, 3], 1, &mut nodes, 100);
    let _ = nodes.get_mut(&1).unwrap().propose(b"fig8-v1".to_vec());
    let e1 = nodes[&1].persistent.log[0].clone();
    let e2 = nodes[&1].persistent.log[1].clone();
    let _ = nodes.get_mut(&2).unwrap().step(
        110,
        1,
        RaftRpc::AppendEntries {
            term: 1,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![e1.clone(), e2.clone()],
            leader_commit: 0,
            read_barrier_seq: None,
        },
    );

    // (b) Node 5 wins term 2 from {3,4,5} (all have empty logs (0,0)), appends no-op (idx=1, term=2) on N5 alone.
    elect_subset(5, &[3, 4], 2, &mut nodes, 400);
    assert!(nodes[&5].is_leader());

    // (c) Node 1 wins term 3 with {1,2,4} and replicates (e1, e2) to N3 (before any term-3 entry).
    // Now majority {1,2,3} holds e2=(idx=2, term=1).
    elect_subset(1, &[2, 4], 3, &mut nodes, 700);
    let _ = nodes.get_mut(&3).unwrap().step(
        710,
        1,
        RaftRpc::AppendEntries {
            term: 3,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![e1, e2.clone()],
            leader_commit: 0,
            read_barrier_seq: None,
        },
    );

    if mutant == MutantKind::CommitFromPreviousTermDirectly {
        // Mutant erroneously commits previous-term entry (idx=2, term=1) without term-3 entry committed!
        committed_at.insert(e2.index, (e2.term, e2.command.clone()));
    } else {
        // Real QuorumDB check: advance_leader_commit on term=3 refuses to commit idx=2 (term=1 < current_term=3).
        let n1 = nodes.get(&1).unwrap();
        if n1.commit_index >= 2 {
            if let Some(t) = n1.persistent.term_at(2) {
                committed_at.insert(2, (t, n1.persistent.log[1].command.clone()));
            }
        }
    }

    // (d) Node 5 (holding no-op at (idx=1, term=2) > (idx=2, term=1) on N3!) wins term 4 from {3,4,5}
    // and commits its term-2 + term-4 entries across {3,4,5}, overwriting e2 at idx=2!
    elect_subset(5, &[3, 4], 4, &mut nodes, 1000);
    assert!(nodes[&5].is_leader());
    let n5_log = nodes[&5].persistent.log.clone();
    for peer in [3u64, 4] {
        let resp = nodes.get_mut(&peer).unwrap().step(
            1010,
            5,
            RaftRpc::AppendEntries {
                term: 4,
                leader_id: 5,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: n5_log.clone(),
                leader_commit: 0,
                read_barrier_seq: None,
            },
        );
        for a in resp {
            if let RaftAction::Send { to: 5, rpc } = a {
                let _ = nodes.get_mut(&5).unwrap().step(1015, peer, rpc);
            }
        }
    }

    let n5_committed_idx = nodes[&5].commit_index;
    if n5_committed_idx >= 2 {
        let entry2 = &nodes[&5].persistent.log[1];
        if let Some((prev_t, prev_cmd)) = committed_at.get(&2) {
            if *prev_t != entry2.term || *prev_cmd != entry2.command {
                return Some(InvariantViolation {
                    kind: "log_matching".to_string(),
                    detail: format!(
                        "Figure 8 divergence at index 2: previously committed (term={prev_t}) overwritten by (term={})",
                        entry2.term
                    ),
                    step: 1,
                });
            }
        }
    }
    None
}
