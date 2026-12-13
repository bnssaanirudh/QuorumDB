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
use crate::raft_storage::snapshot::SnapshotMeta;
use crate::raft_storage::RaftLogStore;
use crate::types::SequenceNumber;
use crate::wal::sync_dir;

pub type NodeId = u64;
pub type Term = u64;
pub type LogIndex = u64;

pub const FIXED_CLUSTER_NODES: [NodeId; 3] = [1, 2, 3];
pub const RAFT_STATE_FILE: &str = "raft_state.json";
const RAFT_MAGIC: [u8; 4] = *b"QRFT";
pub const MAX_RAFT_STATE_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_APPEND_ENTRIES_PER_RPC: usize = 256;
pub const MAX_APPEND_BATCH_BYTES: usize = 2 * 1024 * 1024;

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

impl RaftLogStore for PersistentRaftState {
    fn current_term(&self) -> Term {
        self.current_term
    }

    fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }

    fn set_hard_state(&mut self, current_term: Term, voted_for: Option<NodeId>) -> Result<()> {
        self.current_term = current_term;
        self.voted_for = voted_for;
        Ok(())
    }

    fn first_index(&self) -> LogIndex {
        self.log.first().map_or(1, |e| e.index)
    }

    fn last_log_index(&self) -> LogIndex {
        self.log.last().map_or(0, |e| e.index)
    }

    fn last_log_term(&self) -> Term {
        self.log.last().map_or(0, |e| e.term)
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        PersistentRaftState::term_at(self, index)
    }

    fn snapshot_meta(&self) -> Option<&SnapshotMeta> {
        None
    }

    fn read_entry(&mut self, index: LogIndex) -> Result<Option<RaftLogEntry>> {
        if index == 0 {
            return Ok(None);
        }
        Ok(self
            .log
            .get(usize::try_from(index - 1).ok().unwrap_or(usize::MAX))
            .cloned())
    }

    fn read_range(
        &mut self,
        start_index: LogIndex,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<Vec<RaftLogEntry>> {
        if start_index == 0 || max_entries == 0 {
            return Ok(Vec::new());
        }
        let start = (start_index - 1) as usize;
        if start >= self.log.len() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut acc = 0usize;
        for entry in &self.log[start..] {
            if out.len() >= max_entries {
                break;
            }
            let wire = 32 + entry.command.len();
            if !out.is_empty() && acc.saturating_add(wire) > max_bytes {
                break;
            }
            acc = acc.saturating_add(wire);
            out.push(entry.clone());
        }
        Ok(out)
    }

    fn append_entries(&mut self, entries: &[RaftLogEntry]) -> Result<()> {
        for entry in entries {
            let expected = self.last_log_index() + 1;
            if entry.index != expected {
                return Err(EngineError::InvalidInput(format!(
                    "non-contiguous append index {}, expected {expected}",
                    entry.index
                )));
            }
            self.log.push(entry.clone());
        }
        Ok(())
    }

    fn truncate_from(&mut self, conflict_index: LogIndex) -> Result<()> {
        if conflict_index == 0 {
            return Err(EngineError::InvalidInput(
                "cannot truncate from index 0".to_string(),
            ));
        }
        let idx_zero = (conflict_index - 1) as usize;
        if idx_zero < self.log.len() {
            self.log.truncate(idx_zero);
        }
        Ok(())
    }

    fn compact_to(&mut self, _snapshot: SnapshotMeta) -> Result<usize> {
        Err(EngineError::NotImplemented(
            "compaction requires SegmentedRaftStore",
        ))
    }

    fn install_snapshot_anchor(&mut self, _snapshot: SnapshotMeta) -> Result<()> {
        Err(EngineError::NotImplemented(
            "snapshot anchor requires SegmentedRaftStore",
        ))
    }

    fn sync(&mut self) -> Result<()> {
        Ok(())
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
    InstallSnapshot {
        term: Term,
        leader_id: NodeId,
        meta: SnapshotMeta,
        offset: u64,
        data: Vec<u8>,
        done: bool,
    },
    InstallSnapshotResp {
        term: Term,
        follower_id: NodeId,
        snapshot_id: String,
        last_included_index: LogIndex,
        accepted: bool,
        next_offset: u64,
        installed: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftAction {
    PersistState,
    Send {
        to: NodeId,
        rpc: RaftRpc,
    },
    /// Leader should read bounded chunk at `offset` from local `meta.file_name` and transmit `InstallSnapshot`.
    SendSnapshotChunk {
        to: NodeId,
        term: Term,
        meta: SnapshotMeta,
        offset: u64,
    },
    /// Follower should stage & verify incoming `InstallSnapshot` chunk, then install atomically if `done`.
    StageSnapshotChunk {
        leader_id: NodeId,
        term: Term,
        meta: SnapshotMeta,
        offset: u64,
        data: Vec<u8>,
        done: bool,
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
    /// Construct and validate a static Raft cluster configuration (`1`, `3`, `5`, ... nodes).
    pub fn new(node_id: NodeId, mut peers: Vec<NodeId>, election_timeout_ms: u64) -> Result<Self> {
        if node_id == 0 {
            return Err(EngineError::InvalidInput(
                "raft node_id must be >= 1".to_string(),
            ));
        }
        if election_timeout_ms < 20 {
            return Err(EngineError::InvalidInput(
                "election_timeout_ms must be >= 20".to_string(),
            ));
        }
        peers.sort_unstable();
        let before = peers.len();
        peers.dedup();
        if peers.len() != before {
            return Err(EngineError::InvalidInput(
                "duplicate peer ID in RaftConfig".to_string(),
            ));
        }
        if peers.contains(&node_id) {
            return Err(EngineError::InvalidInput(format!(
                "peers list must not contain self node_id {node_id}"
            )));
        }
        Ok(Self {
            node_id,
            peers,
            election_timeout_ms,
            heartbeat_interval_ms: (election_timeout_ms / 3).max(20),
        })
    }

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

#[derive(Debug, Clone)]
struct SnapshotTransferProgress {
    snapshot_id: String,
    next_offset: u64,
    last_sent_ms: u64,
}

/// Deterministic Raft node state machine decoupled from transport & threads.
#[derive(Debug, Clone)]
pub struct RaftNode<S: RaftLogStore = PersistentRaftState> {
    pub cfg: RaftConfig,
    pub persistent: S,
    pub role: Role,
    pub leader_hint: Option<NodeId>,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    next_index: BTreeMap<NodeId, LogIndex>,
    match_index: BTreeMap<NodeId, LogIndex>,
    snapshot_transfers: BTreeMap<NodeId, SnapshotTransferProgress>,
    votes_received: HashSet<NodeId>,
    last_contact_ms: u64,
    last_heartbeat_ms: u64,
    last_now_ms: u64,
    next_read_barrier_seq: u64,
    pending_reads: BTreeMap<u64, PendingReadBarrier>,
    /// Tracks whether this leader has committed at least one entry in `current_term`
    /// before serving linearizable ReadIndex barriers.
    committed_in_current_term: bool,
    storage_error: Option<String>,
}

impl<S: RaftLogStore> RaftNode<S> {
    pub fn new(cfg: RaftConfig, persistent: S, now_ms: u64) -> Self {
        Self {
            cfg,
            persistent,
            role: Role::Follower,
            leader_hint: None,
            commit_index: 0,
            last_applied: 0,
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            snapshot_transfers: BTreeMap::new(),
            votes_received: HashSet::new(),
            last_contact_ms: now_ms,
            last_heartbeat_ms: now_ms,
            last_now_ms: now_ms,
            next_read_barrier_seq: 1,
            pending_reads: BTreeMap::new(),
            committed_in_current_term: false,
            storage_error: None,
        }
    }

    /// Initialize node on restart with previously persisted durable applied index.
    pub fn with_applied_index(
        cfg: RaftConfig,
        persistent: S,
        persisted_applied: LogIndex,
        now_ms: u64,
    ) -> Result<Self> {
        let last_idx = persistent.last_log_index();
        if persisted_applied > last_idx {
            return Err(EngineError::Corruption {
                file: "s:applied_raft".to_string(),
                offset: 0,
                detail: format!(
                    "persisted applied_index {persisted_applied} exceeds Raft log last_index {last_idx}"
                ),
            });
        }
        if let Some(snap) = persistent.snapshot_meta() {
            if persisted_applied < snap.last_included_index {
                return Err(EngineError::Corruption {
                    file: "s:applied_raft".to_string(),
                    offset: 0,
                    detail: format!(
                        "persisted applied_index {persisted_applied} < snapshot last_included_index {}",
                        snap.last_included_index
                    ),
                });
            }
        }
        let mut node = Self::new(cfg, persistent, now_ms);
        node.commit_index = persisted_applied;
        node.last_applied = persisted_applied;
        Ok(node)
    }

    /// Record a completed snapshot & reclaim covered Raft log segments.
    pub fn compact_log_with_snapshot(&mut self, meta: SnapshotMeta) -> Result<usize> {
        if meta.last_included_index > self.last_applied {
            return Err(EngineError::InvalidInput(format!(
                "cannot compact snapshot at {} ahead of last_applied {}",
                meta.last_included_index, self.last_applied
            )));
        }
        self.persistent.compact_to(meta)
    }

    /// Update Raft consensus state after follower finishes staging, verifying, and installing
    /// a `QSNP` snapshot into the local state machine.
    pub fn complete_snapshot_install(&mut self, meta: &SnapshotMeta) -> Result<()> {
        if self.persistent.current_term() < meta.last_included_term {
            self.persistent
                .set_hard_state(meta.last_included_term, None)?;
        }
        self.persistent.install_snapshot_anchor(meta.clone())?;
        if self.commit_index < meta.last_included_index {
            self.commit_index = meta.last_included_index;
        }
        if self.last_applied < meta.last_included_index {
            self.last_applied = meta.last_included_index;
        }
        Ok(())
    }

    pub fn current_term(&self) -> Term {
        self.persistent.current_term()
    }

    pub fn voted_for(&self) -> Option<NodeId> {
        self.persistent.voted_for()
    }

    pub fn storage_error(&self) -> Option<&str> {
        self.storage_error.as_deref()
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn quorum_size(&self) -> usize {
        majority_quorum(1 + self.cfg.peers.len())
    }

    /// Advance logical timers; triggers election or leader heartbeats.
    pub fn tick(&mut self, now_ms: u64) -> Vec<RaftAction> {
        match self.try_tick(now_ms) {
            Ok(actions) => actions,
            Err(e) => {
                self.storage_error = Some(e.to_string());
                Vec::new()
            }
        }
    }

    pub fn try_tick(&mut self, now_ms: u64) -> Result<Vec<RaftAction>> {
        if let Some(ref err) = self.storage_error {
            return Err(EngineError::Poisoned(err.clone()));
        }
        self.last_now_ms = self.last_now_ms.max(now_ms);
        let mut actions = Vec::new();
        match self.role {
            Role::Follower | Role::Candidate => {
                if now_ms.saturating_sub(self.last_contact_ms) >= self.cfg.election_timeout_ms {
                    self.try_start_election(now_ms, &mut actions)?;
                }
            }
            Role::Leader => {
                let stale_window = self.cfg.election_timeout_ms.saturating_mul(8).max(10_000);
                self.pending_reads
                    .retain(|_, b| now_ms.saturating_sub(b.created_at_ms) <= stale_window);
                if now_ms.saturating_sub(self.last_heartbeat_ms) >= self.cfg.heartbeat_interval_ms {
                    self.last_heartbeat_ms = now_ms;
                    self.broadcast_append_entries(None, &mut actions)?;
                }
            }
        }
        Ok(actions)
    }

    /// Force an immediate election (used in tests/deterministic ticks).
    pub fn start_election(&mut self, now_ms: u64, actions: &mut Vec<RaftAction>) {
        if let Err(e) = self.try_start_election(now_ms, actions) {
            actions.clear();
            self.storage_error = Some(e.to_string());
        }
    }

    pub fn try_start_election(&mut self, now_ms: u64, actions: &mut Vec<RaftAction>) -> Result<()> {
        if let Some(ref err) = self.storage_error {
            return Err(EngineError::Poisoned(err.clone()));
        }
        let next_term = self
            .persistent
            .current_term()
            .checked_add(1)
            .expect("raft term overflow");
        self.persistent
            .set_hard_state(next_term, Some(self.cfg.node_id))?;

        self.role = Role::Candidate;
        self.leader_hint = None;
        self.committed_in_current_term = false;
        self.pending_reads.clear();
        self.votes_received.clear();
        self.votes_received.insert(self.cfg.node_id);
        self.last_contact_ms = now_ms;
        actions.push(RaftAction::PersistState);

        let last_log_index = self.persistent.last_log_index();
        let last_log_term = self.persistent.last_log_term();
        let term = self.persistent.current_term();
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
        if self.votes_received.len() >= self.quorum_size() {
            self.become_leader(now_ms, actions)?;
        }
        Ok(())
    }

    /// Propose a replicated command on the leader; returns assigned `LogIndex` or `NotLeader`.
    pub fn propose(&mut self, command: Vec<u8>) -> Result<(LogIndex, Vec<RaftAction>)> {
        if let Some(ref err) = self.storage_error {
            return Err(EngineError::Poisoned(err.clone()));
        }
        if self.role != Role::Leader {
            return Err(EngineError::NotLeader(self.leader_hint));
        }
        let next_idx = self.persistent.last_log_index() + 1;
        let entry = RaftLogEntry {
            index: next_idx,
            term: self.persistent.current_term(),
            command,
        };
        self.persistent.append_entries(&[entry])?;
        let mut actions = vec![RaftAction::PersistState];
        if self.quorum_size() == 1 {
            self.advance_leader_commit(&mut actions)?;
        } else {
            self.broadcast_append_entries(None, &mut actions)?;
        }
        Ok((next_idx, actions))
    }

    /// Begin a conservative quorum-barrier linearizable read (`ReadIndex`).
    ///
    /// Fails with `NotLeader` on followers/candidates, or `QuorumUnavailable` if the
    /// leader has not yet committed an entry (e.g., its leader no-op) in `current_term`.
    pub fn start_linearizable_read(&mut self) -> Result<(SequenceNumber, Vec<RaftAction>)> {
        if let Some(ref err) = self.storage_error {
            return Err(EngineError::Poisoned(err.clone()));
        }
        if self.role != Role::Leader {
            return Err(EngineError::NotLeader(self.leader_hint));
        }
        if !self.committed_in_current_term {
            return Err(EngineError::QuorumUnavailable);
        }

        let seq = self.next_read_barrier_seq;
        self.next_read_barrier_seq += 1;
        let read_index = self.commit_index;
        let mut actions = Vec::new();
        if self.quorum_size() == 1 && self.last_applied >= read_index {
            actions.push(RaftAction::ReadBarrierReady {
                read_id: seq,
                read_index,
            });
            return Ok((seq, actions));
        }
        let mut acks = HashSet::new();
        acks.insert(self.cfg.node_id);
        self.pending_reads.insert(
            seq,
            PendingReadBarrier {
                read_index,
                term: self.persistent.current_term(),
                created_at_ms: self.last_heartbeat_ms,
                acks,
            },
        );
        self.broadcast_append_entries(Some(seq), &mut actions)?;
        Ok((seq, actions))
    }

    /// Process an incoming Raft RPC from `from_peer`.
    pub fn step(&mut self, now_ms: u64, from_peer: NodeId, rpc: RaftRpc) -> Vec<RaftAction> {
        match self.try_step(now_ms, from_peer, rpc) {
            Ok(actions) => actions,
            Err(e) => {
                self.storage_error = Some(e.to_string());
                Vec::new()
            }
        }
    }

    pub fn try_step(
        &mut self,
        now_ms: u64,
        from_peer: NodeId,
        rpc: RaftRpc,
    ) -> Result<Vec<RaftAction>> {
        if let Some(ref err) = self.storage_error {
            return Err(EngineError::Poisoned(err.clone()));
        }
        self.last_now_ms = self.last_now_ms.max(now_ms);
        let mut actions = Vec::new();
        if !self.cfg.peers.contains(&from_peer) {
            return Ok(actions);
        }
        match rpc {
            RaftRpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                if !self.cfg.peers.contains(&candidate_id) {
                    return Ok(actions);
                }
                if term > self.persistent.current_term() {
                    self.become_follower(term, None, &mut actions)?;
                }
                let up_to_date = (last_log_term, last_log_index)
                    >= (
                        self.persistent.last_log_term(),
                        self.persistent.last_log_index(),
                    );
                let cur_term = self.persistent.current_term();
                let cur_vote = self.persistent.voted_for();
                let can_vote = term == cur_term
                    && (cur_vote.is_none() || cur_vote == Some(candidate_id))
                    && up_to_date;

                if can_vote {
                    self.persistent
                        .set_hard_state(cur_term, Some(candidate_id))?;
                    self.last_contact_ms = now_ms;
                    actions.push(RaftAction::PersistState);
                }
                actions.push(RaftAction::Send {
                    to: candidate_id,
                    rpc: RaftRpc::RequestVoteResp {
                        term: self.persistent.current_term(),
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
                    return Ok(actions);
                }
                if term > self.persistent.current_term() {
                    self.become_follower(term, None, &mut actions)?;
                    return Ok(actions);
                }
                if self.role == Role::Candidate
                    && term == self.persistent.current_term()
                    && vote_granted
                {
                    self.votes_received.insert(voter_id);
                    if self.votes_received.len() >= self.quorum_size() {
                        self.become_leader(now_ms, &mut actions)?;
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
                    return Ok(actions);
                }
                if term < self.persistent.current_term() {
                    actions.push(RaftAction::Send {
                        to: leader_id,
                        rpc: RaftRpc::AppendEntriesResp {
                            term: self.persistent.current_term(),
                            follower_id: self.cfg.node_id,
                            success: false,
                            match_index: 0,
                            read_barrier_seq,
                        },
                    });
                    return Ok(actions);
                }

                if term > self.persistent.current_term() || self.role != Role::Follower {
                    self.become_follower(term, Some(leader_id), &mut actions)?;
                } else {
                    self.leader_hint = Some(leader_id);
                }
                self.last_contact_ms = now_ms;

                let prev_matches = self.persistent.term_at(prev_log_index) == Some(prev_log_term);
                if !prev_matches {
                    actions.push(RaftAction::Send {
                        to: leader_id,
                        rpc: RaftRpc::AppendEntriesResp {
                            term: self.persistent.current_term(),
                            follower_id: self.cfg.node_id,
                            success: false,
                            match_index: 0,
                            read_barrier_seq,
                        },
                    });
                    return Ok(actions);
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
                    if entry.index <= self.commit_index
                        && self.persistent.term_at(entry.index) != Some(entry.term)
                    {
                        valid_entries = false;
                        break;
                    }
                    expected_idx = exp.checked_add(1);
                }
                if !valid_entries {
                    actions.push(RaftAction::Send {
                        to: leader_id,
                        rpc: RaftRpc::AppendEntriesResp {
                            term: self.persistent.current_term(),
                            follower_id: self.cfg.node_id,
                            success: false,
                            match_index: 0,
                            read_barrier_seq,
                        },
                    });
                    return Ok(actions);
                }

                let last_new_entry_index = prev_log_index + entries.len() as u64;
                let mut first_append_pos = entries.len();
                let mut conflict_idx: Option<LogIndex> = None;
                for (pos, entry) in entries.iter().enumerate() {
                    if let Some(existing_term) = self.persistent.term_at(entry.index) {
                        if existing_term != entry.term {
                            conflict_idx = Some(entry.index);
                            first_append_pos = pos;
                            break;
                        }
                    } else {
                        first_append_pos = pos;
                        break;
                    }
                }

                let mut mutated = false;
                if let Some(c_idx) = conflict_idx {
                    self.persistent.truncate_from(c_idx)?;
                    mutated = true;
                }
                if first_append_pos < entries.len() {
                    self.persistent
                        .append_entries(&entries[first_append_pos..])?;
                    mutated = true;
                }
                if mutated {
                    actions.push(RaftAction::PersistState);
                }

                if leader_commit > self.commit_index {
                    self.commit_index = leader_commit
                        .min(last_new_entry_index)
                        .min(self.persistent.last_log_index());
                    self.emit_applies(&mut actions)?;
                }

                actions.push(RaftAction::Send {
                    to: leader_id,
                    rpc: RaftRpc::AppendEntriesResp {
                        term: self.persistent.current_term(),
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
                    return Ok(actions);
                }
                if term > self.persistent.current_term() {
                    self.become_follower(term, None, &mut actions)?;
                    return Ok(actions);
                }
                if self.role != Role::Leader || term != self.persistent.current_term() {
                    return Ok(actions);
                }

                if success {
                    let cur_match = self.match_index.get(&follower_id).copied().unwrap_or(0);
                    if match_index > cur_match {
                        self.match_index.insert(follower_id, match_index);
                        self.next_index.insert(follower_id, match_index + 1);
                    }
                    self.advance_leader_commit(&mut actions)?;

                    if let Some(rseq) = read_barrier_seq {
                        let quorum = self.quorum_size();
                        let cur_term = self.persistent.current_term();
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
                    self.send_append_to_peer(follower_id, None, &mut actions)?;
                }
            }

            RaftRpc::InstallSnapshot {
                term,
                leader_id,
                meta,
                offset,
                data,
                done,
            } => {
                if !self.cfg.peers.contains(&leader_id) {
                    return Ok(actions);
                }
                if term < self.persistent.current_term() {
                    actions.push(RaftAction::Send {
                        to: leader_id,
                        rpc: RaftRpc::InstallSnapshotResp {
                            term: self.persistent.current_term(),
                            follower_id: self.cfg.node_id,
                            snapshot_id: meta.snapshot_id,
                            last_included_index: meta.last_included_index,
                            accepted: false,
                            next_offset: 0,
                            installed: false,
                        },
                    });
                    return Ok(actions);
                }

                if term > self.persistent.current_term() || self.role != Role::Follower {
                    self.become_follower(term, Some(leader_id), &mut actions)?;
                } else {
                    self.leader_hint = Some(leader_id);
                }
                self.last_contact_ms = now_ms;

                // Reject stale snapshots that do not advance past commit_index/last_applied.
                if meta.last_included_index <= self.commit_index
                    || meta.last_included_index <= self.last_applied
                {
                    actions.push(RaftAction::Send {
                        to: leader_id,
                        rpc: RaftRpc::InstallSnapshotResp {
                            term: self.persistent.current_term(),
                            follower_id: self.cfg.node_id,
                            snapshot_id: meta.snapshot_id,
                            last_included_index: meta.last_included_index,
                            accepted: true,
                            next_offset: meta.byte_len,
                            installed: true,
                        },
                    });
                    return Ok(actions);
                }

                actions.push(RaftAction::StageSnapshotChunk {
                    leader_id,
                    term: self.persistent.current_term(),
                    meta,
                    offset,
                    data,
                    done,
                });
            }

            RaftRpc::InstallSnapshotResp {
                term,
                follower_id,
                snapshot_id,
                last_included_index,
                accepted,
                next_offset,
                installed,
            } => {
                if !self.cfg.peers.contains(&follower_id) {
                    return Ok(actions);
                }
                if term > self.persistent.current_term() {
                    self.become_follower(term, None, &mut actions)?;
                    return Ok(actions);
                }
                if self.role != Role::Leader || term != self.persistent.current_term() {
                    return Ok(actions);
                }

                if installed {
                    self.snapshot_transfers.remove(&follower_id);
                    let cur_match = self.match_index.get(&follower_id).copied().unwrap_or(0);
                    if last_included_index > cur_match {
                        self.match_index.insert(follower_id, last_included_index);
                    }
                    let ni = self.next_index.entry(follower_id).or_insert(1);
                    if *ni <= last_included_index {
                        *ni = last_included_index + 1;
                    }
                    self.send_append_to_peer(follower_id, None, &mut actions)?;
                } else if let Some(snap) = self.persistent.snapshot_meta().cloned() {
                    if snap.snapshot_id == snapshot_id {
                        let req_offset = if accepted { next_offset } else { 0 };
                        if req_offset < snap.byte_len {
                            self.snapshot_transfers.insert(
                                follower_id,
                                SnapshotTransferProgress {
                                    snapshot_id: snap.snapshot_id.clone(),
                                    next_offset: req_offset,
                                    last_sent_ms: self.last_now_ms,
                                },
                            );
                            actions.push(RaftAction::SendSnapshotChunk {
                                to: follower_id,
                                term: self.persistent.current_term(),
                                meta: snap,
                                offset: req_offset,
                            });
                        }
                    } else if !matches!(
                        self.snapshot_transfers.get(&follower_id),
                        Some(tr) if tr.snapshot_id == snap.snapshot_id
                    ) {
                        // A newer compaction snapshot replaced `snapshot_id`; only restart if we are not already transferring the newer snapshot.
                        self.snapshot_transfers.insert(
                            follower_id,
                            SnapshotTransferProgress {
                                snapshot_id: snap.snapshot_id.clone(),
                                next_offset: 0,
                                last_sent_ms: self.last_now_ms,
                            },
                        );
                        actions.push(RaftAction::SendSnapshotChunk {
                            to: follower_id,
                            term: self.persistent.current_term(),
                            meta: snap,
                            offset: 0,
                        });
                    }
                }
            }
        }
        Ok(actions)
    }

    fn become_follower(
        &mut self,
        term: Term,
        leader: Option<NodeId>,
        actions: &mut Vec<RaftAction>,
    ) -> Result<()> {
        let higher_term = term > self.persistent.current_term();
        self.role = Role::Follower;
        if higher_term {
            self.persistent.set_hard_state(term, None)?;
        }
        self.leader_hint = leader;
        self.votes_received.clear();
        self.pending_reads.clear();
        self.snapshot_transfers.clear();
        self.committed_in_current_term = false;
        if higher_term {
            actions.push(RaftAction::PersistState);
        }
        Ok(())
    }

    fn become_leader(&mut self, now_ms: u64, actions: &mut Vec<RaftAction>) -> Result<()> {
        self.role = Role::Leader;
        self.leader_hint = Some(self.cfg.node_id);
        self.last_heartbeat_ms = now_ms;
        self.last_now_ms = self.last_now_ms.max(now_ms);
        self.committed_in_current_term = false;
        self.pending_reads.clear();
        self.snapshot_transfers.clear();

        let next_idx = self.persistent.last_log_index() + 1;
        for &peer in &self.cfg.peers {
            self.next_index.insert(peer, next_idx);
            self.match_index.insert(peer, 0);
        }

        // Append empty no-op entry in current_term so ReadIndex & prior-term entries commit safely.
        self.persistent.append_entries(&[RaftLogEntry {
            index: next_idx,
            term: self.persistent.current_term(),
            command: Vec::new(),
        }])?;
        actions.push(RaftAction::PersistState);
        if self.quorum_size() == 1 {
            self.advance_leader_commit(actions)?;
        } else {
            self.broadcast_append_entries(None, actions)?;
        }
        Ok(())
    }

    fn broadcast_append_entries(
        &mut self,
        read_barrier_seq: Option<u64>,
        actions: &mut Vec<RaftAction>,
    ) -> Result<()> {
        let peers = self.cfg.peers.clone();
        for peer in peers {
            self.send_append_to_peer(peer, read_barrier_seq, actions)?;
        }
        Ok(())
    }

    fn send_append_to_peer(
        &mut self,
        peer: NodeId,
        read_barrier_seq: Option<u64>,
        actions: &mut Vec<RaftAction>,
    ) -> Result<()> {
        let next_idx = self.next_index.get(&peer).copied().unwrap_or(1);
        let first_retained = self.persistent.first_index();
        if next_idx < first_retained {
            if let Some(snap) = self.persistent.snapshot_meta().cloned() {
                if let Some(tr) = self.snapshot_transfers.get(&peer) {
                    if tr.snapshot_id == snap.snapshot_id
                        && self.last_now_ms.saturating_sub(tr.last_sent_ms) < 2_000
                    {
                        // Do not reset an active multi-chunk InstallSnapshot transfer back to offset 0 on heartbeat ticks.
                        return Ok(());
                    }
                }
                let resume_offset = match self.snapshot_transfers.get(&peer) {
                    Some(tr) if tr.snapshot_id == snap.snapshot_id => tr.next_offset,
                    _ => 0,
                };
                self.snapshot_transfers.insert(
                    peer,
                    SnapshotTransferProgress {
                        snapshot_id: snap.snapshot_id.clone(),
                        next_offset: resume_offset,
                        last_sent_ms: self.last_now_ms,
                    },
                );
                actions.push(RaftAction::SendSnapshotChunk {
                    to: peer,
                    term: self.persistent.current_term(),
                    meta: snap,
                    offset: resume_offset,
                });
                return Ok(());
            }
        }
        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = self.persistent.term_at(prev_log_index).unwrap_or(0);
        let entries = self.persistent.read_range(
            next_idx,
            MAX_APPEND_ENTRIES_PER_RPC,
            MAX_APPEND_BATCH_BYTES,
        )?;
        actions.push(RaftAction::Send {
            to: peer,
            rpc: RaftRpc::AppendEntries {
                term: self.persistent.current_term(),
                leader_id: self.cfg.node_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
                read_barrier_seq,
            },
        });
        Ok(())
    }

    fn advance_leader_commit(&mut self, actions: &mut Vec<RaftAction>) -> Result<()> {
        let last_idx = self.persistent.last_log_index();
        let quorum = self.quorum_size();
        let cur_term = self.persistent.current_term();
        for n in (self.commit_index + 1)..=last_idx {
            if self.persistent.term_at(n) != Some(cur_term) {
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
        self.emit_applies(actions)
    }

    fn emit_applies(&mut self, actions: &mut Vec<RaftAction>) -> Result<()> {
        if self.commit_index > self.last_applied {
            let start = self.last_applied + 1;
            let count = (self.commit_index - self.last_applied) as usize;
            let batch = self.persistent.read_range(start, count, usize::MAX)?;
            if let Some(last) = batch.last() {
                self.last_applied = last.index;
                actions.push(RaftAction::ApplyCommitted(batch));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft_storage::{RaftStorageOptions, SegmentedRaftStore};
    use tempfile::tempdir;

    #[test]
    fn heartbeat_ticks_do_not_reset_active_multi_chunk_snapshot_transfer() {
        let dir = tempdir().unwrap();
        let store = SegmentedRaftStore::open(dir.path(), RaftStorageOptions::default()).unwrap();
        let mut leader = RaftNode::new(RaftConfig::three_node(1, 300), store, 0);
        // Win election in term 1
        let mut a = Vec::new();
        leader.start_election(300, &mut a);
        let a2 = leader.step(
            310,
            2,
            RaftRpc::RequestVoteResp {
                term: 1,
                voter_id: 2,
                vote_granted: true,
            },
        );
        assert!(leader.is_leader());
        let _ = a2;

        // Compact leader log up to index 5 with a multi-chunk 1 MiB snapshot.
        let mut entries = Vec::new();
        for i in 2..=5 {
            entries.push(RaftLogEntry {
                index: i,
                term: 1,
                command: vec![1, 2, 3],
            });
        }
        leader.persistent.append_entries(&entries).unwrap();
        leader.match_index.insert(2, 5);
        leader.next_index.insert(2, 6);
        let mut actions = Vec::new();
        leader.advance_leader_commit(&mut actions).unwrap();

        let snap = SnapshotMeta {
            format_version: 1,
            snapshot_id: "snap-big".to_string(),
            cluster_id: "quorumdb-default".to_string(),
            state_machine_version: 1,
            last_included_index: 5,
            last_included_term: 1,
            persisted_applied_index: 5,
            entry_count: 5,
            byte_len: 1_048_576,
            sha256_digest: "0".repeat(64),
            file_name: "snap-5.qsnap".to_string(),
        };
        leader.compact_log_with_snapshot(snap.clone()).unwrap();

        // Peer 3 still has next_index = 2 < first_retained = 6 -> tick starts chunk at offset 0.
        let t1 = leader.tick(500);
        let has_offset_0 = t1.iter().any(|act| {
            matches!(
                act,
                RaftAction::SendSnapshotChunk {
                    to: 3,
                    offset: 0,
                    ..
                }
            )
        });
        assert!(has_offset_0);

        // Follower 3 acknowledges chunk 0, advancing next_offset to 262144.
        let resp_acts = leader.step(
            520,
            3,
            RaftRpc::InstallSnapshotResp {
                term: 1,
                follower_id: 3,
                snapshot_id: "snap-big".to_string(),
                last_included_index: 5,
                accepted: true,
                next_offset: 262_144,
                installed: false,
            },
        );
        assert!(resp_acts.iter().any(|act| matches!(
            act,
            RaftAction::SendSnapshotChunk {
                to: 3,
                offset: 262_144,
                ..
            }
        )));

        // Subsequent 100ms heartbeat ticks (< 2000ms) MUST NOT emit offset: 0!
        for ts in [650u64, 800, 950, 1100] {
            let hb = leader.tick(ts);
            assert!(
                !hb.iter().any(|act| matches!(
                    act,
                    RaftAction::SendSnapshotChunk {
                        to: 3,
                        offset: 0,
                        ..
                    }
                )),
                "heartbeat at {ts}ms reset InstallSnapshot back to offset 0!"
            );
        }
    }
}
