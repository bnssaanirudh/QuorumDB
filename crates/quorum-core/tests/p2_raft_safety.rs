use std::collections::{BTreeMap, VecDeque};

use quorum_core::raft::{PersistentRaftState, RaftAction, RaftConfig, RaftNode, Role};
use quorum_core::EngineError;
use tempfile::tempdir;

struct MiniNet {
    nodes: BTreeMap<u64, RaftNode>,
    queue: VecDeque<(u64, u64, quorum_core::raft::RaftRpc)>,
    blocked_links: Vec<(u64, u64)>,
    applied: BTreeMap<u64, Vec<Vec<u8>>>,
    ready_reads: BTreeMap<u64, Vec<(u64, u64)>>,
}

impl MiniNet {
    fn new_three_node() -> Self {
        let mut nodes = BTreeMap::new();
        let mut applied = BTreeMap::new();
        let mut ready_reads = BTreeMap::new();
        for id in [1u64, 2, 3] {
            let cfg = RaftConfig::three_node(id, 150 + id * 30);
            nodes.insert(id, RaftNode::new(cfg, PersistentRaftState::default(), 0));
            applied.insert(id, Vec::new());
            ready_reads.insert(id, Vec::new());
        }
        Self {
            nodes,
            queue: VecDeque::new(),
            blocked_links: Vec::new(),
            applied,
            ready_reads,
        }
    }

    fn isolate(&mut self, isolated: u64) {
        self.blocked_links.clear();
        for peer in [1u64, 2, 3] {
            if peer != isolated {
                self.blocked_links.push((isolated, peer));
                self.blocked_links.push((peer, isolated));
            }
        }
    }

    fn heal(&mut self) {
        self.blocked_links.clear();
    }

    fn enqueue_actions(&mut self, from: u64, actions: Vec<RaftAction>) {
        for act in actions {
            match act {
                RaftAction::Send { to, rpc } => {
                    if !self.blocked_links.contains(&(from, to)) {
                        self.queue.push_back((from, to, rpc));
                    }
                }
                RaftAction::ApplyCommitted(entries) => {
                    let log = self.applied.get_mut(&from).unwrap();
                    for e in entries {
                        if !e.command.is_empty() {
                            log.push(e.command);
                        }
                    }
                }
                RaftAction::ReadBarrierReady {
                    read_id,
                    read_index,
                } => {
                    self.ready_reads
                        .get_mut(&from)
                        .unwrap()
                        .push((read_id, read_index));
                }
                RaftAction::PersistState
                | RaftAction::SendSnapshotChunk { .. }
                | RaftAction::StageSnapshotChunk { .. } => {}
            }
        }
    }

    fn drain(&mut self, now_ms: u64) {
        while let Some((from, to, rpc)) = self.queue.pop_front() {
            let actions = self.nodes.get_mut(&to).unwrap().step(now_ms, from, rpc);
            self.enqueue_actions(to, actions);
        }
    }
}

#[test]
fn election_majority_replication_partition_failover_and_read_barrier() {
    let mut net = MiniNet::new_three_node();

    // Node 1 triggers election and wins quorum in term 1.
    let mut acts = Vec::new();
    net.nodes
        .get_mut(&1)
        .unwrap()
        .start_election(200, &mut acts);
    net.enqueue_actions(1, acts);
    net.drain(200);

    assert!(net.nodes[&1].is_leader());
    assert_eq!(net.nodes[&2].role, Role::Follower);
    assert_eq!(net.nodes[&3].role, Role::Follower);

    // Propose command on leader 1 -> commits across majority.
    let (_idx, prop_acts) = net
        .nodes
        .get_mut(&1)
        .unwrap()
        .propose(b"cmd-1".to_vec())
        .unwrap();
    net.enqueue_actions(1, prop_acts);
    net.drain(210);
    assert_eq!(net.applied[&1], vec![b"cmd-1".to_vec()]);

    // Followers must reject linearizable read requests explicitly.
    assert!(matches!(
        net.nodes.get_mut(&2).unwrap().start_linearizable_read(),
        Err(EngineError::NotLeader(Some(1)))
    ));

    // Linearizable read barrier succeeds when majority responds.
    let (r1, r_acts) = net
        .nodes
        .get_mut(&1)
        .unwrap()
        .start_linearizable_read()
        .unwrap();
    net.enqueue_actions(1, r_acts);
    net.drain(220);
    assert_eq!(net.ready_reads[&1].len(), 1);
    assert_eq!(net.ready_reads[&1][0].0, r1);

    // Isolate old leader 1: its read barrier cannot complete without majority!
    net.isolate(1);
    let (_r2, r2_acts) = net
        .nodes
        .get_mut(&1)
        .unwrap()
        .start_linearizable_read()
        .unwrap();
    net.enqueue_actions(1, r2_acts);
    net.drain(230);
    assert_eq!(net.ready_reads[&1].len(), 1); // Blocked in minority!

    // Meanwhile majority {2, 3} elects node 2 in term 2 and commits cmd-2.
    let mut e2 = Vec::new();
    net.nodes.get_mut(&2).unwrap().start_election(500, &mut e2);
    net.enqueue_actions(2, e2);
    net.drain(500);
    assert!(net.nodes[&2].is_leader());

    let (_idx2, p2_acts) = net
        .nodes
        .get_mut(&2)
        .unwrap()
        .propose(b"cmd-2".to_vec())
        .unwrap();
    net.enqueue_actions(2, p2_acts);
    net.drain(510);
    assert_eq!(net.applied[&2], vec![b"cmd-1".to_vec(), b"cmd-2".to_vec()]);

    // Node 1 proposes while partitioned (uncommitted); upon heal it steps down & truncates suffix.
    let (_uncommitted, stale_acts) = net
        .nodes
        .get_mut(&1)
        .unwrap()
        .propose(b"stale-uncommitted".to_vec())
        .unwrap();
    net.enqueue_actions(1, stale_acts);
    net.drain(520);

    net.heal();
    let hb_acts = net.nodes.get_mut(&2).unwrap().tick(600);
    net.enqueue_actions(2, hb_acts);
    net.drain(600);

    assert_eq!(net.nodes[&1].role, Role::Follower);
    assert_eq!(net.nodes[&1].persistent.current_term, 2);
    assert_eq!(net.applied[&1], vec![b"cmd-1".to_vec(), b"cmd-2".to_vec()]);
}

#[test]
fn persistent_raft_state_crc_and_atomic_roundtrip() {
    let dir = tempdir().unwrap();
    let state = PersistentRaftState {
        current_term: 4,
        voted_for: Some(2),
        log: vec![quorum_core::raft::RaftLogEntry {
            index: 1,
            term: 4,
            command: b"x".to_vec(),
        }],
    };
    state.save_atomic(dir.path()).unwrap();
    assert_eq!(
        PersistentRaftState::load_if_exists(dir.path()).unwrap(),
        Some(state)
    );

    // Corrupt checksum fails closed.
    let path = dir.path().join(quorum_core::raft::RAFT_STATE_FILE);
    let mut raw = std::fs::read(&path).unwrap();
    let last = raw.len() - 1;
    raw[last] ^= 0xFF;
    std::fs::write(&path, &raw).unwrap();
    assert!(matches!(
        PersistentRaftState::load_if_exists(dir.path()),
        Err(EngineError::Corruption { .. })
    ));
}

#[test]
fn raft_preserves_vote_on_same_term_and_rejects_malformed_append() {
    use quorum_core::raft::{RaftConfig, RaftLogEntry, RaftNode, RaftRpc};

    let mut node = RaftNode::new(
        RaftConfig::three_node(1, 200),
        PersistentRaftState::default(),
        0,
    );
    let mut acts = Vec::new();
    node.start_election(10, &mut acts);
    assert_eq!(node.persistent.current_term, 1);
    assert_eq!(node.persistent.voted_for, Some(1));

    // AppendEntries in same term 1 transitions candidate->follower, MUST keep voted_for=Some(1).
    let ae_acts = node.step(
        20,
        2,
        RaftRpc::AppendEntries {
            term: 1,
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![RaftLogEntry {
                index: 1,
                term: 1,
                command: b"a".to_vec(),
            }],
            leader_commit: 0,
            read_barrier_seq: None,
        },
    );
    assert!(!ae_acts.is_empty());
    assert_eq!(node.persistent.voted_for, Some(1));

    // RequestVote from node 3 in same term 1 must be denied.
    let rv_acts = node.step(
        25,
        3,
        RaftRpc::RequestVote {
            term: 1,
            candidate_id: 3,
            last_log_index: 5,
            last_log_term: 1,
        },
    );
    assert!(matches!(
        rv_acts.last(),
        Some(RaftAction::Send {
            rpc: RaftRpc::RequestVoteResp {
                vote_granted: false,
                ..
            },
            ..
        })
    ));

    // Push an uncommitted second entry locally, then receive empty heartbeat with leader_commit=5:
    // commit_index must remain capped at last_new_entry_index (=1), not jump to 2.
    node.persistent.log.push(RaftLogEntry {
        index: 2,
        term: 1,
        command: b"uncommitted".to_vec(),
    });
    let hb_acts = node.step(
        30,
        2,
        RaftRpc::AppendEntries {
            term: 1,
            leader_id: 2,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: vec![],
            leader_commit: 5,
            read_barrier_seq: None,
        },
    );
    assert_eq!(node.commit_index, 1);
    assert!(matches!(
        hb_acts.last(),
        Some(RaftAction::Send {
            rpc: RaftRpc::AppendEntriesResp {
                success: true,
                match_index: 1,
                ..
            },
            ..
        })
    ));

    // Non-contiguous entry index in AppendEntries must be rejected.
    let bad_acts = node.step(
        35,
        2,
        RaftRpc::AppendEntries {
            term: 1,
            leader_id: 2,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: vec![RaftLogEntry {
                index: 3,
                term: 1,
                command: b"gap".to_vec(),
            }],
            leader_commit: 1,
            read_barrier_seq: None,
        },
    );
    assert!(matches!(
        bad_acts.last(),
        Some(RaftAction::Send {
            rpc: RaftRpc::AppendEntriesResp { success: false, .. },
            ..
        })
    ));

    // Unknown peer RPC is ignored.
    assert!(node
        .step(
            40,
            99,
            RaftRpc::RequestVote {
                term: 99,
                candidate_id: 99,
                last_log_index: 99,
                last_log_term: 99,
            }
        )
        .is_empty());
}
