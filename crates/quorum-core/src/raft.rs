//! Fixed three-node Raft consensus state machine (Section 1.11, 1.16).
//!
//! Enforces:
//! - Fixed membership `[1, 2, 3]` (majority quorum = `2`)
//! - Log up-to-date rule in `RequestVote`
//! - Current-term commitment rule (`log[n].term == current_term`)
//! - Conservative quorum-barrier linearizable read (`ReadIndex` heartbeat round)
//! - CRC32C-checksummed atomic persistence of `(current_term, voted_for, log)`

use std::collections::{BTreeMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::{EngineError, Result};
use crate::types::SequenceNumber;
use crate::wal::sync_dir;

pub type NodeId = u64;
pub type Term = u64;
pub type LogIndex = u64;

pub const FIXED_CLUSTER_NODES: [NodeId; 3] = [1, 2, 3];
pub const RAFT_STATE_FILE: &str = "raft_state.json";
const RAFT_MAGIC: [u8; 4] = *b"QRFT";
pub const MAX_RAFT_STATE_BYTES: usize = 64 * 1024 * 1024;

pub const fn majority_quorum(cluster_size: usize) -> usize {
    (cluster_size / 2) + 1
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftLogEntry {
    pub index: LogIndex,
    pub term: Term,
    pub command: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PersistentRaftState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Vec<RaftLogEntry>,
}

impl PersistentRaftState {
    pub fn last_log_index(&self) -> LogIndex {
        self.log.last().map_or(0, |e| e.index)
    }

    pub fn last_log_term(&self) -> Term {
        self.log.last().map_or(0, |e| e.term)
    }

    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        self.log
            .get(usize::try_from(index - 1).ok()?)
            .map(|e| e.term)
    }

    /// Persist Raft metadata + log atomically via temp file + `sync_all` + `rename` + `sync_dir`.
    pub fn save_atomic(&self, dir: &Path) -> Result<()> {
        let payload =
            serde_json::to_vec(self).map_err(|e| EngineError::InvalidInput(e.to_string()))?;
        if payload.len() > MAX_RAFT_STATE_BYTES {
            return Err(EngineError::InvalidInput(format!(
                "raft_state payload size {} exceeds limit {MAX_RAFT_STATE_BYTES}",
                payload.len()
            )));
        }
        let payload_len_u32 = u32::try_from(payload.len()).map_err(|_| {
            EngineError::InvalidInput("raft_state payload exceeds u32 length".to_string())
        })?;
        let mut buf = Vec::with_capacity(8 + payload.len() + 4);
        buf.extend_from_slice(&RAFT_MAGIC);
        buf.extend_from_slice(&payload_len_u32.to_le_bytes());
        buf.extend_from_slice(&payload);
        let crc = crc32c::crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());

        let tmp = dir.join("tmp.raft_state");
        let dst = dir.join(RAFT_STATE_FILE);
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|source| EngineError::Io {
                op: "create tmp.raft_state",
                source,
            })?;
        file.write_all(&buf).map_err(|source| EngineError::Io {
            op: "write tmp.raft_state",
            source,
        })?;
        file.sync_all().map_err(|source| EngineError::Io {
            op: "sync tmp.raft_state",
            source,
        })?;
        drop(file);

        std::fs::rename(&tmp, &dst).map_err(|source| EngineError::Io {
            op: "rename tmp.raft_state",
            source,
        })?;
        sync_dir(dir)
    }

    pub fn load_if_exists(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(RAFT_STATE_FILE);
        if !path.exists() {
            return Ok(None);
        }
        let mut file = File::open(&path).map_err(|source| EngineError::Io {
            op: "open raft_state",
            source,
        })?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|source| EngineError::Io {
                op: "read raft_state",
                source,
            })?;
        if bytes.len() < 12 || bytes[0..4] != RAFT_MAGIC {
            return Err(EngineError::Corruption {
                file: RAFT_STATE_FILE.to_string(),
                offset: 0,
                detail: "invalid raft_state magic/header".to_string(),
            });
        }
        let len = u32::from_le_bytes(bytes[4..8].try_into().expect("4 bytes")) as usize;
        if len > MAX_RAFT_STATE_BYTES || 8 + len + 4 != bytes.len() {
            return Err(EngineError::Corruption {
                file: RAFT_STATE_FILE.to_string(),
                offset: 4,
                detail: "invalid raft_state payload length".to_string(),
            });
        }
        let crc_pos = 8 + len;
        let expected_crc =
            u32::from_le_bytes(bytes[crc_pos..crc_pos + 4].try_into().expect("4 bytes"));
        if crc32c::crc32c(&bytes[..crc_pos]) != expected_crc {
            return Err(EngineError::Corruption {
                file: RAFT_STATE_FILE.to_string(),
                offset: crc_pos as u64,
                detail: "raft_state CRC32C mismatch".to_string(),
            });
        }
        let state: Self =
            serde_json::from_slice(&bytes[8..crc_pos]).map_err(|e| EngineError::Corruption {
                file: RAFT_STATE_FILE.to_string(),
                offset: 8,
                detail: format!("invalid raft_state JSON: {e}"),
            })?;
        Ok(Some(state))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftRpc {
    RequestVote {
        term: Term,
        candidate_id: NodeId,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    RequestVoteResp {
        term: Term,
        voter_id: NodeId,
        vote_granted: bool,
    },
    AppendEntries {
        term: Term,
        leader_id: NodeId,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<RaftLogEntry>,
        leader_commit: LogIndex,
        read_barrier_seq: Option<u64>,
    },
    AppendEntriesResp {
        term: Term,
        follower_id: NodeId,
        success: bool,
        match_index: LogIndex,
        read_barrier_seq: Option<u64>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftAction {
    PersistState,
    Send {
        to: NodeId,
        rpc: RaftRpc,
    },
    ApplyCommitted(Vec<RaftLogEntry>),
    /// Emitted once a quorum heartbeat confirms linearizable read visibility at `read_index`.
    ReadBarrierReady {
        read_id: u64,
        read_index: LogIndex,
    },
}

#[derive(Debug, Clone)]
pub struct RaftConfig {
    pub node_id: NodeId,
    pub peers: Vec<NodeId>,
    pub election_timeout_ms: u64,
    pub heartbeat_interval_ms: u64,
}

impl RaftConfig {
    pub fn three_node(node_id: NodeId, election_timeout_ms: u64) -> Self {
        let peers = FIXED_CLUSTER_NODES
            .iter()
            .copied()
            .filter(|&id| id != node_id)
            .collect();
        Self {
            node_id,
            peers,
            election_timeout_ms,
            heartbeat_interval_ms: (election_timeout_ms / 3).max(20),
        }
    }
}

#[derive(Debug, Clone)]
struct PendingReadBarrier {
    read_index: LogIndex,
    term: Term,
    created_at_ms: u64,
    acks: HashSet<NodeId>,
}

/// Deterministic Raft node state machine decoupled from transport & threads.
#[derive(Debug, Clone)]
pub struct RaftNode {
    pub cfg: RaftConfig,
    pub persistent: PersistentRaftState,
    pub role: Role,
    pub leader_hint: Option<NodeId>,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    next_index: BTreeMap<NodeId, LogIndex>,
    match_index: BTreeMap<NodeId, LogIndex>,
    votes_received: HashSet<NodeId>,
    last_contact_ms: u64,
    last_heartbeat_ms: u64,
    next_read_barrier_seq: u64,
    pending_reads: BTreeMap<u64, PendingReadBarrier>,
    /// Tracks whether this leader has committed at least one entry in `current_term`
    /// before serving linearizable ReadIndex barriers.
    committed_in_current_term: bool,
}

impl RaftNode {
    pub fn new(cfg: RaftConfig, persistent: PersistentRaftState, now_ms: u64) -> Self {
        Self {
            cfg,
            persistent,
            role: Role::Follower,
            leader_hint: None,
            commit_index: 0,
            last_applied: 0,
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            votes_received: HashSet::new(),
            last_contact_ms: now_ms,
            last_heartbeat_ms: now_ms,
            next_read_barrier_seq: 1,
            pending_reads: BTreeMap::new(),
            committed_in_current_term: false,
        }
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn quorum_size(&self) -> usize {
        majority_quorum(1 + self.cfg.peers.len())
    }

    /// Advance logical timers; triggers election or leader heartbeats.
    pub fn tick(&mut self, now_ms: u64) -> Vec<RaftAction> {
        let mut actions = Vec::new();
        match self.role {
            Role::Follower | Role::Candidate => {
                if now_ms.saturating_sub(self.last_contact_ms) >= self.cfg.election_timeout_ms {
                    self.start_election(now_ms, &mut actions);
                }
            }
            Role::Leader => {
                let stale_window = self.cfg.election_timeout_ms.saturating_mul(8).max(10_000);
                self.pending_reads
                    .retain(|_, b| now_ms.saturating_sub(b.created_at_ms) <= stale_window);
                if now_ms.saturating_sub(self.last_heartbeat_ms) >= self.cfg.heartbeat_interval_ms {
                    self.last_heartbeat_ms = now_ms;
                    self.broadcast_append_entries(None, &mut actions);
                }
            }
        }
        actions
    }

    /// Force an immediate election (used in tests/deterministic ticks).
    pub fn start_election(&mut self, now_ms: u64, actions: &mut Vec<RaftAction>) {
        self.role = Role::Candidate;
        self.persistent.current_term = self
            .persistent
            .current_term
            .checked_add(1)
            .expect("raft term overflow");
        self.persistent.voted_for = Some(self.cfg.node_id);
        self.leader_hint = None;
        self.committed_in_current_term = false;
        self.pending_reads.clear();
        self.votes_received.clear();
        self.votes_received.insert(self.cfg.node_id);
        self.last_contact_ms = now_ms;
        actions.push(RaftAction::PersistState);

        let last_log_index = self.persistent.last_log_index();
        let last_log_term = self.persistent.last_log_term();
        let term = self.persistent.current_term;
        for &peer in &self.cfg.peers {
            actions.push(RaftAction::Send {
                to: peer,
                rpc: RaftRpc::RequestVote {
                    term,
                    candidate_id: self.cfg.node_id,
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    /// Propose a replicated command on the leader; returns assigned `LogIndex` or `NotLeader`.
    pub fn propose(&mut self, command: Vec<u8>) -> Result<(LogIndex, Vec<RaftAction>)> {
        if self.role != Role::Leader {
            return Err(EngineError::NotLeader(self.leader_hint));
        }
        let next_idx = self.persistent.last_log_index() + 1;
        let entry = RaftLogEntry {
            index: next_idx,
            term: self.persistent.current_term,
            command,
        };
        self.persistent.log.push(entry);
        let mut actions = vec![RaftAction::PersistState];
        self.broadcast_append_entries(None, &mut actions);
        Ok((next_idx, actions))
    }

    /// Begin a conservative quorum-barrier linearizable read (`ReadIndex`).
    ///
    /// Fails with `NotLeader` on followers/candidates, or `QuorumUnavailable` if the
    /// leader has not yet committed an entry (e.g., its leader no-op) in `current_term`.
    pub fn start_linearizable_read(&mut self) -> Result<(SequenceNumber, Vec<RaftAction>)> {
        if self.role != Role::Leader {
            return Err(EngineError::NotLeader(self.leader_hint));
        }
        if !self.committed_in_current_term {
            return Err(EngineError::QuorumUnavailable);
        }

        let seq = self.next_read_barrier_seq;
        self.next_read_barrier_seq += 1;
        let mut acks = HashSet::new();
        acks.insert(self.cfg.node_id);
        self.pending_reads.insert(
            seq,
            PendingReadBarrier {
                read_index: self.commit_index,
                term: self.persistent.current_term,
                created_at_ms: self.last_heartbeat_ms,
                acks,
            },
        );
        let mut actions = Vec::new();
        self.broadcast_append_entries(Some(seq), &mut actions);
        Ok((seq, actions))
    }

    /// Process an incoming Raft RPC from `from_peer`.
    pub fn step(&mut self, now_ms: u64, from_peer: NodeId, rpc: RaftRpc) -> Vec<RaftAction> {
        let mut actions = Vec::new();
        if !self.cfg.peers.contains(&from_peer) {
            return actions;
        }
        match rpc {
            RaftRpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                if !self.cfg.peers.contains(&candidate_id) {
                    return actions;
                }
                if term > self.persistent.current_term {
                    self.become_follower(term, None, &mut actions);
                }
                let up_to_date = (last_log_term, last_log_index)
                    >= (
                        self.persistent.last_log_term(),
                        self.persistent.last_log_index(),
                    );
                let can_vote = term == self.persistent.current_term
                    && (self.persistent.voted_for.is_none()
                        || self.persistent.voted_for == Some(candidate_id))
                    && up_to_date;

                if can_vote {
                    self.persistent.voted_for = Some(candidate_id);
                    self.last_contact_ms = now_ms;
                    actions.push(RaftAction::PersistState);
                }
                actions.push(RaftAction::Send {
                    to: candidate_id,
                    rpc: RaftRpc::RequestVoteResp {
                        term: self.persistent.current_term,
                        voter_id: self.cfg.node_id,
                        vote_granted: can_vote,
                    },
                });
            }

            RaftRpc::RequestVoteResp {
                term,
                voter_id,
                vote_granted,
            } => {
                if !self.cfg.peers.contains(&voter_id) {
                    return actions;
                }
                if term > self.persistent.current_term {
                    self.become_follower(term, None, &mut actions);
                    return actions;
                }
                if self.role == Role::Candidate
                    && term == self.persistent.current_term
                    && vote_granted
                {
                    self.votes_received.insert(voter_id);
                    if self.votes_received.len() >= self.quorum_size() {
                        self.become_leader(now_ms, &mut actions);
                    }
                }
            }

            RaftRpc::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_barrier_seq,
            } => {
                if !self.cfg.peers.contains(&leader_id) {
                    return actions;
                }
                if term < self.persistent.current_term {
                    actions.push(RaftAction::Send {
                        to: leader_id,
                        rpc: RaftRpc::AppendEntriesResp {
                            term: self.persistent.current_term,
                            follower_id: self.cfg.node_id,
                            success: false,
                            match_index: 0,
                            read_barrier_seq,
                        },
                    });
                    return actions;
                }

                if term > self.persistent.current_term || self.role != Role::Follower {
                    self.become_follower(term, Some(leader_id), &mut actions);
                } else {
                    self.leader_hint = Some(leader_id);
                }
                self.last_contact_ms = now_ms;

                let prev_matches = self.persistent.term_at(prev_log_index) == Some(prev_log_term);
                if !prev_matches {
                    actions.push(RaftAction::Send {
                        to: leader_id,
                        rpc: RaftRpc::AppendEntriesResp {
                            term: self.persistent.current_term,
                            follower_id: self.cfg.node_id,
                            success: false,
                            match_index: 0,
                            read_barrier_seq,
                        },
                    });
                    return actions;
                }

                // Validate contiguous indices starting at `prev_log_index + 1` and
                // ensure no conflicting overwrite of already-committed entries.
                let mut valid_entries = true;
                let mut expected_idx = prev_log_index.checked_add(1);
                for entry in &entries {
                    let Some(exp) = expected_idx else {
                        valid_entries = false;
                        break;
                    };
                    if entry.index == 0 || entry.index != exp {
                        valid_entries = false;
                        break;
                    }
                    if entry.index <= self.commit_index {
                        if let Some(existing) = self.persistent.log.get((entry.index - 1) as usize)
                        {
                            if existing.term != entry.term {
                                valid_entries = false;
                                break;
                            }
                        } else {
                            valid_entries = false;
                            break;
                        }
                    }
                    expected_idx = exp.checked_add(1);
                }
                if !valid_entries {
                    actions.push(RaftAction::Send {
                        to: leader_id,
                        rpc: RaftRpc::AppendEntriesResp {
                            term: self.persistent.current_term,
                            follower_id: self.cfg.node_id,
                            success: false,
                            match_index: 0,
                            read_barrier_seq,
                        },
                    });
                    return actions;
                }

                let last_new_entry_index = prev_log_index + entries.len() as u64;
                let mut mutated = false;
                for entry in entries {
                    let idx_zero = (entry.index - 1) as usize;
                    if let Some(existing) = self.persistent.log.get(idx_zero) {
                        if existing.term != entry.term {
                            // Truncate conflicting uncommitted suffix and append.
                            self.persistent.log.truncate(idx_zero);
                            self.persistent.log.push(entry);
                            mutated = true;
                        }
                    } else {
                        self.persistent.log.push(entry);
                        mutated = true;
                    }
                }
                if mutated {
                    actions.push(RaftAction::PersistState);
                }

                if leader_commit > self.commit_index {
                    self.commit_index = leader_commit
                        .min(last_new_entry_index)
                        .min(self.persistent.last_log_index());
                    self.emit_applies(&mut actions);
                }

                actions.push(RaftAction::Send {
                    to: leader_id,
                    rpc: RaftRpc::AppendEntriesResp {
                        term: self.persistent.current_term,
                        follower_id: self.cfg.node_id,
                        success: true,
                        match_index: last_new_entry_index,
                        read_barrier_seq,
                    },
                });
            }

            RaftRpc::AppendEntriesResp {
                term,
                follower_id,
                success,
                match_index,
                read_barrier_seq,
            } => {
                if !self.cfg.peers.contains(&follower_id) {
                    return actions;
                }
                if term > self.persistent.current_term {
                    self.become_follower(term, None, &mut actions);
                    return actions;
                }
                if self.role != Role::Leader || term != self.persistent.current_term {
                    return actions;
                }

                if success {
                    let cur_match = self.match_index.get(&follower_id).copied().unwrap_or(0);
                    if match_index > cur_match {
                        self.match_index.insert(follower_id, match_index);
                        self.next_index.insert(follower_id, match_index + 1);
                    }
                    self.advance_leader_commit(&mut actions);

                    if let Some(rseq) = read_barrier_seq {
                        let quorum = self.quorum_size();
                        let cur_term = self.persistent.current_term;
                        let mut ready_idx = None;
                        if let Some(barrier) = self.pending_reads.get_mut(&rseq) {
                            if barrier.term == cur_term {
                                barrier.acks.insert(follower_id);
                                if barrier.acks.len() >= quorum
                                    && self.last_applied >= barrier.read_index
                                {
                                    ready_idx = Some(barrier.read_index);
                                }
                            }
                        }
                        if let Some(read_index) = ready_idx {
                            self.pending_reads.remove(&rseq);
                            actions.push(RaftAction::ReadBarrierReady {
                                read_id: rseq,
                                read_index,
                            });
                        }
                    }
                } else {
                    let ni = self.next_index.entry(follower_id).or_insert(1);
                    if *ni > 1 {
                        *ni -= 1;
                    }
                    self.send_append_to_peer(follower_id, None, &mut actions);
                }
            }
        }
        actions
    }

    fn become_follower(
        &mut self,
        term: Term,
        leader: Option<NodeId>,
        actions: &mut Vec<RaftAction>,
    ) {
        let higher_term = term > self.persistent.current_term;
        self.role = Role::Follower;
        if higher_term {
            self.persistent.current_term = term;
            self.persistent.voted_for = None;
        }
        self.leader_hint = leader;
        self.votes_received.clear();
        self.pending_reads.clear();
        self.committed_in_current_term = false;
        if higher_term {
            actions.push(RaftAction::PersistState);
        }
    }

    fn become_leader(&mut self, now_ms: u64, actions: &mut Vec<RaftAction>) {
        self.role = Role::Leader;
        self.leader_hint = Some(self.cfg.node_id);
        self.last_heartbeat_ms = now_ms;
        self.committed_in_current_term = false;
        self.pending_reads.clear();

        let next_idx = self.persistent.last_log_index() + 1;
        for &peer in &self.cfg.peers {
            self.next_index.insert(peer, next_idx);
            self.match_index.insert(peer, 0);
        }

        // Append empty no-op entry in current_term so ReadIndex & prior-term entries commit safely.
        self.persistent.log.push(RaftLogEntry {
            index: next_idx,
            term: self.persistent.current_term,
            command: Vec::new(),
        });
        actions.push(RaftAction::PersistState);
        self.broadcast_append_entries(None, actions);
    }

    fn broadcast_append_entries(
        &self,
        read_barrier_seq: Option<u64>,
        actions: &mut Vec<RaftAction>,
    ) {
        for &peer in &self.cfg.peers {
            self.send_append_to_peer(peer, read_barrier_seq, actions);
        }
    }

    fn send_append_to_peer(
        &self,
        peer: NodeId,
        read_barrier_seq: Option<u64>,
        actions: &mut Vec<RaftAction>,
    ) {
        let next_idx = self.next_index.get(&peer).copied().unwrap_or(1);
        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = self.persistent.term_at(prev_log_index).unwrap_or(0);
        let start = (next_idx.saturating_sub(1)) as usize;
        let entries = if start < self.persistent.log.len() {
            self.persistent.log[start..].to_vec()
        } else {
            Vec::new()
        };
        actions.push(RaftAction::Send {
            to: peer,
            rpc: RaftRpc::AppendEntries {
                term: self.persistent.current_term,
                leader_id: self.cfg.node_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
                read_barrier_seq,
            },
        });
    }

    fn advance_leader_commit(&mut self, actions: &mut Vec<RaftAction>) {
        let last_idx = self.persistent.last_log_index();
        let quorum = self.quorum_size();
        for n in (self.commit_index + 1)..=last_idx {
            if self.persistent.term_at(n) != Some(self.persistent.current_term) {
                // Raft Figure 8 rule: never commit entries from previous terms directly.
                continue;
            }
            let mut replicated = 1usize; // leader itself
            for &peer in &self.cfg.peers {
                if self.match_index.get(&peer).copied().unwrap_or(0) >= n {
                    replicated += 1;
                }
            }
            if replicated >= quorum {
                self.commit_index = n;
                self.committed_in_current_term = true;
            }
        }
        self.emit_applies(actions);
    }

    fn emit_applies(&mut self, actions: &mut Vec<RaftAction>) {
        if self.commit_index > self.last_applied {
            let start = self.last_applied as usize;
            let end = self.commit_index as usize;
            let batch = self.persistent.log[start..end].to_vec();
            self.last_applied = self.commit_index;
            if !batch.is_empty() {
                actions.push(RaftAction::ApplyCommitted(batch));
            }
        }
    }
}
