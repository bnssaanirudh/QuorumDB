use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use quorum_core::env::{Clock, SystemClock};
use quorum_core::raft::{
    LogIndex, NodeId, PersistentRaftState, RaftAction, RaftConfig, RaftLogEntry, RaftNode,
};
use quorum_core::txn::{RequestStatus, TxnEngine, TxnRequest};
use quorum_core::types::WriteOp;
use quorum_core::{Engine, EngineError, EngineOptions};

use crate::protocol::{read_frame, write_frame, WireRequest, WireResponse, WIRE_PROTOCOL_VERSION};

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub node_id: NodeId,
    pub listen_addr: SocketAddr,
    pub metrics_addr: Option<SocketAddr>,
    pub peers: HashMap<NodeId, SocketAddr>,
    pub data_dir: PathBuf,
    pub election_timeout_ms: u64,
    pub retention_window_ms: u64,
    pub auth_token: Option<String>,
}

struct NodeShared {
    cfg: ServerConfig,
    raft: RaftNode,
    txn: TxnEngine,
    committed_outcomes: HashMap<LogIndex, Result<RequestStatus, String>>,
    ready_reads: HashMap<u64, LogIndex>,
}

/// Running handle to a replicated QuorumDB server node.
pub struct ServerHandle {
    node_id: NodeId,
    listen_addr: SocketAddr,
    metrics_addr: Option<SocketAddr>,
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl ServerHandle {
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub fn listen_addr(&self) -> SocketAddr {
        self.listen_addr
    }

    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_addr
    }

    pub fn shutdown(self) {
        self.stop.store(true, Ordering::SeqCst);
        // Nudge listener accept loops so threads exit promptly.
        let _ = TcpStream::connect_timeout(&self.listen_addr, Duration::from_millis(50));
        if let Some(m) = self.metrics_addr {
            let _ = TcpStream::connect_timeout(&m, Duration::from_millis(50));
        }
        for h in self.threads {
            let _ = h.join();
        }
    }
}

pub fn start_node(cfg: ServerConfig) -> Result<ServerHandle, String> {
    std::fs::create_dir_all(&cfg.data_dir).map_err(|e| e.to_string())?;
    let engine =
        Engine::open(&cfg.data_dir, EngineOptions::default()).map_err(|e| e.to_string())?;
    let txn = TxnEngine::new(engine, cfg.retention_window_ms);

    let persistent =
        PersistentRaftState::load_if_exists(&cfg.data_dir).map_err(|e| e.to_string())?;
    let persistent = persistent.unwrap_or_default();
    let now = SystemClock.now_ms();
    let raft_cfg = RaftConfig::three_node(cfg.node_id, cfg.election_timeout_ms);
    let raft = RaftNode::new(raft_cfg, persistent, now);

    let listener = TcpListener::bind(cfg.listen_addr).map_err(|e| e.to_string())?;
    listener.set_nonblocking(true).map_err(|e| e.to_string())?;
    let actual_listen = listener.local_addr().map_err(|e| e.to_string())?;

    let metrics_listener = match cfg.metrics_addr {
        Some(addr) => {
            let l = TcpListener::bind(addr).map_err(|e| e.to_string())?;
            l.set_nonblocking(true).map_err(|e| e.to_string())?;
            let a = l.local_addr().map_err(|e| e.to_string())?;
            Some((l, a))
        }
        None => None,
    };
    let actual_metrics = metrics_listener.as_ref().map(|(_, a)| *a);

    let shared = Arc::new((
        Mutex::new(NodeShared {
            cfg: cfg.clone(),
            raft,
            txn,
            committed_outcomes: HashMap::new(),
            ready_reads: HashMap::new(),
        }),
        Condvar::new(),
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let mut threads = Vec::new();

    // Tick thread driving Raft elections & heartbeats.
    {
        let shared_c = Arc::clone(&shared);
        let stop_c = Arc::clone(&stop);
        let peers = cfg.peers.clone();
        let node_id = cfg.node_id;
        threads.push(std::thread::spawn(move || {
            while !stop_c.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(25));
                if stop_c.load(Ordering::SeqCst) {
                    break;
                }
                let outbound = {
                    let (lock, cv) = &*shared_c;
                    let mut guard = lock.lock().expect("node lock");
                    let actions = guard.raft.tick(SystemClock.now_ms());
                    process_actions(&mut guard, actions, cv)
                };
                dispatch_outbound(node_id, &peers, outbound);
            }
        }));
    }

    // Main framed TCP listener thread.
    {
        let shared_c = Arc::clone(&shared);
        let stop_c = Arc::clone(&stop);
        threads.push(std::thread::spawn(move || {
            while !stop_c.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let s_c = Arc::clone(&shared_c);
                        std::thread::spawn(move || {
                            handle_tcp_client(stream, s_c);
                        });
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        }));
    }

    // Optional HTTP/1.1 /health + /metrics listener.
    if let Some((mlistener, _)) = metrics_listener {
        let shared_c = Arc::clone(&shared);
        let stop_c = Arc::clone(&stop);
        threads.push(std::thread::spawn(move || {
            while !stop_c.load(Ordering::SeqCst) {
                match mlistener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let mut req_buf = [0u8; 1024];
                        let n = stream.read(&mut req_buf).unwrap_or(0);
                        let req_str = String::from_utf8_lossy(&req_buf[..n]);
                        let (body, ctype) = if req_str.starts_with("GET /metrics") {
                            let (lock, _) = &*shared_c;
                            let g = lock.lock().expect("node lock");
                            let st = g.txn.engine().stats().unwrap_or_default();
                            let body = format!(
                                "quorum_raft_term {}\nquorum_commit_index {}\nquorum_last_applied {}\nquorum_wal_bytes {}\nquorum_sstable_count {}\n",
                                g.raft.persistent.current_term,
                                g.raft.commit_index,
                                g.raft.last_applied,
                                st.wal_bytes,
                                st.sstable_count
                            );
                            (body, "text/plain; version=0.0.4")
                        } else {
                            let (lock, _) = &*shared_c;
                            let g = lock.lock().expect("node lock");
                            let body = serde_json::json!({
                                "status": "ok",
                                "node_id": g.cfg.node_id,
                                "role": g.raft.role,
                                "term": g.raft.persistent.current_term,
                                "leader_hint": g.raft.leader_hint,
                            })
                            .to_string();
                            (body, "application/json")
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes());
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        }));
    }

    Ok(ServerHandle {
        node_id: cfg.node_id,
        listen_addr: actual_listen,
        metrics_addr: actual_metrics,
        stop,
        threads,
    })
}

fn process_actions(
    guard: &mut NodeShared,
    actions: Vec<RaftAction>,
    cv: &Condvar,
) -> Vec<(NodeId, quorum_core::raft::RaftRpc)> {
    let mut outbound = Vec::new();
    let now_ms = SystemClock.now_ms();
    for act in actions {
        match act {
            RaftAction::PersistState => {
                let _ = guard.raft.persistent.save_atomic(&guard.cfg.data_dir);
            }
            RaftAction::Send { to, rpc } => {
                outbound.push((to, rpc));
            }
            RaftAction::ApplyCommitted(entries) => {
                apply_committed_entries(guard, entries, now_ms);
                cv.notify_all();
            }
            RaftAction::ReadBarrierReady {
                read_id,
                read_index,
            } => {
                guard.ready_reads.insert(read_id, read_index);
                cv.notify_all();
            }
        }
    }
    outbound
}

fn apply_committed_entries(guard: &mut NodeShared, entries: Vec<RaftLogEntry>, now_ms: u64) {
    for entry in entries {
        if entry.command.is_empty() {
            continue;
        }
        let outcome = match serde_json::from_slice::<TxnRequest>(&entry.command) {
            Ok(req) => guard
                .txn
                .apply_committed(&req, now_ms)
                .map_err(|e| e.to_string()),
            Err(e) => Err(format!("invalid replicated command: {e}")),
        };
        guard.committed_outcomes.insert(entry.index, outcome);
    }
}

fn dispatch_outbound(
    from_node: NodeId,
    peers: &HashMap<NodeId, SocketAddr>,
    outbound: Vec<(NodeId, quorum_core::raft::RaftRpc)>,
) {
    for (to, rpc) in outbound {
        let Some(&addr) = peers.get(&to) else {
            continue;
        };
        let msg = WireRequest::Raft { from_node, rpc };
        std::thread::spawn(move || {
            if let Ok(mut stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(250)) {
                let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
                if write_frame(&mut stream, &msg).is_ok() {
                    let _: std::io::Result<WireResponse> = read_frame(&mut stream);
                }
            }
        });
    }
}

fn check_auth(cfg: &ServerConfig, token: &Option<String>) -> Result<(), String> {
    match &cfg.auth_token {
        Some(expected) if token.as_ref() != Some(expected) => Err("unauthorized".to_string()),
        _ => Ok(()),
    }
}

fn handle_tcp_client(mut stream: TcpStream, shared: Arc<(Mutex<NodeShared>, Condvar)>) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    let Ok(req) = read_frame::<WireRequest>(&mut stream) else {
        return;
    };

    let resp = match req {
        WireRequest::Raft { from_node, rpc } => {
            let (lock, cv) = &*shared;
            let (node_id, peers, outbound) = {
                let mut g = lock.lock().expect("node lock");
                let actions = g.raft.step(SystemClock.now_ms(), from_node, rpc);
                let out = process_actions(&mut g, actions, cv);
                (g.cfg.node_id, g.cfg.peers.clone(), out)
            };
            dispatch_outbound(node_id, &peers, outbound);
            WireResponse::Ack
        }

        WireRequest::ClusterStatus { auth_token } => {
            let (lock, _) = &*shared;
            let g = lock.lock().expect("node lock");
            if let Err(err) = check_auth(&g.cfg, &auth_token) {
                WireResponse::Simple {
                    ok: false,
                    error: Some(err),
                }
            } else {
                let st = g.txn.engine().stats().unwrap_or_default();
                WireResponse::ClusterStatus {
                    node_id: g.cfg.node_id,
                    role: g.raft.role,
                    term: g.raft.persistent.current_term,
                    commit_index: g.raft.commit_index,
                    last_applied: g.raft.last_applied,
                    leader_hint: g.raft.leader_hint,
                    wal_bytes: st.wal_bytes,
                    sstable_count: st.sstable_count,
                }
            }
        }

        WireRequest::TxnStatus {
            protocol_version,
            request_id,
            payload_hash,
            auth_token,
        } => {
            let (lock, _) = &*shared;
            let g = lock.lock().expect("node lock");
            if protocol_version != WIRE_PROTOCOL_VERSION {
                WireResponse::Txn {
                    ok: false,
                    status: None,
                    leader_hint: g.raft.leader_hint,
                    error: Some("unsupported protocol version".to_string()),
                }
            } else if let Err(err) = check_auth(&g.cfg, &auth_token) {
                WireResponse::Txn {
                    ok: false,
                    status: None,
                    leader_hint: None,
                    error: Some(err),
                }
            } else if !g.raft.is_leader() {
                WireResponse::Txn {
                    ok: false,
                    status: None,
                    leader_hint: g.raft.leader_hint,
                    error: Some("not_leader".to_string()),
                }
            } else {
                match g
                    .txn
                    .resolve_status(&request_id, &payload_hash, SystemClock.now_ms())
                {
                    Ok(status) => WireResponse::Txn {
                        ok: true,
                        status: Some(status),
                        leader_hint: g.raft.leader_hint,
                        error: None,
                    },
                    Err(err) => WireResponse::Txn {
                        ok: false,
                        status: None,
                        leader_hint: g.raft.leader_hint,
                        error: Some(err.to_string()),
                    },
                }
            }
        }

        WireRequest::Get {
            protocol_version,
            namespace,
            key,
            auth_token,
        } => handle_linearizable_get(&shared, protocol_version, namespace, key, auth_token),

        WireRequest::BatchCommit {
            protocol_version,
            namespace,
            request_id,
            payload_hash,
            operations,
            auth_token,
        } => handle_batch_commit(
            &shared,
            protocol_version,
            TxnRequest {
                namespace,
                request_id,
                payload_hash,
                operations,
            },
            auth_token,
        ),

        WireRequest::SnapshotExport { auth_token } => {
            let (lock, _) = &*shared;
            let g = lock.lock().expect("node lock");
            if let Err(err) = check_auth(&g.cfg, &auth_token) {
                WireResponse::SnapshotExport {
                    ok: false,
                    entries: Vec::new(),
                    digest: String::new(),
                    error: Some(err),
                }
            } else {
                match g.txn.engine().scan(b"", None, 1_000_000) {
                    Ok(items) => {
                        let pairs: Vec<(Vec<u8>, Vec<u8>)> =
                            items.into_iter().map(|kv| (kv.key, kv.value)).collect();
                        let digest = snapshot_digest(&pairs);
                        WireResponse::SnapshotExport {
                            ok: true,
                            entries: pairs,
                            digest,
                            error: None,
                        }
                    }
                    Err(e) => WireResponse::SnapshotExport {
                        ok: false,
                        entries: Vec::new(),
                        digest: String::new(),
                        error: Some(e.to_string()),
                    },
                }
            }
        }

        WireRequest::SnapshotRestore {
            entries,
            expected_digest,
            auth_token,
        } => {
            let (lock, _) = &*shared;
            let g = lock.lock().expect("node lock");
            if let Err(err) = check_auth(&g.cfg, &auth_token) {
                WireResponse::Simple {
                    ok: false,
                    error: Some(err),
                }
            } else if snapshot_digest(&entries) != expected_digest {
                WireResponse::Simple {
                    ok: false,
                    error: Some("snapshot digest mismatch".to_string()),
                }
            } else {
                let mut res = Ok(());
                for chunk in entries.chunks(128) {
                    let ops: Vec<WriteOp> = chunk
                        .iter()
                        .map(|(k, v)| WriteOp::Put {
                            key: k.clone(),
                            value: v.clone(),
                        })
                        .collect();
                    if let Err(e) = g.txn.engine().apply_batch(ops) {
                        res = Err(e.to_string());
                        break;
                    }
                }
                if res.is_ok() {
                    let _ = g.txn.engine().flush();
                }
                WireResponse::Simple {
                    ok: res.is_ok(),
                    error: res.err(),
                }
            }
        }
    };

    let _ = write_frame(&mut stream, &resp);
}

fn handle_linearizable_get(
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    protocol_version: u16,
    namespace: String,
    key: Vec<u8>,
    auth_token: Option<String>,
) -> WireResponse {
    if protocol_version != WIRE_PROTOCOL_VERSION {
        return WireResponse::Get {
            ok: false,
            value: None,
            leader_hint: None,
            error: Some("unsupported protocol version".to_string()),
        };
    }

    let (lock, cv) = &**shared;
    let (read_id, node_id, peers, outbound) = {
        let mut g = lock.lock().expect("node lock");
        if let Err(err) = check_auth(&g.cfg, &auth_token) {
            return WireResponse::Get {
                ok: false,
                value: None,
                leader_hint: None,
                error: Some(err),
            };
        }
        match g.raft.start_linearizable_read() {
            Ok((rid, actions)) => {
                let out = process_actions(&mut g, actions, cv);
                (rid, g.cfg.node_id, g.cfg.peers.clone(), out)
            }
            Err(EngineError::NotLeader(hint)) => {
                return WireResponse::Get {
                    ok: false,
                    value: None,
                    leader_hint: hint,
                    error: Some("not_leader".to_string()),
                };
            }
            Err(err) => {
                return WireResponse::Get {
                    ok: false,
                    value: None,
                    leader_hint: g.raft.leader_hint,
                    error: Some(err.to_string()),
                };
            }
        }
    };
    dispatch_outbound(node_id, &peers, outbound);

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut g = lock.lock().expect("node lock");
    loop {
        if g.ready_reads.remove(&read_id).is_some() {
            return match g.txn.get(&namespace, &key) {
                Ok(v) => WireResponse::Get {
                    ok: true,
                    value: v,
                    leader_hint: g.raft.leader_hint,
                    error: None,
                },
                Err(e) => WireResponse::Get {
                    ok: false,
                    value: None,
                    leader_hint: g.raft.leader_hint,
                    error: Some(e.to_string()),
                },
            };
        }
        if !g.raft.is_leader() {
            return WireResponse::Get {
                ok: false,
                value: None,
                leader_hint: g.raft.leader_hint,
                error: Some("not_leader".to_string()),
            };
        }
        let now = Instant::now();
        if now >= deadline {
            return WireResponse::Get {
                ok: false,
                value: None,
                leader_hint: g.raft.leader_hint,
                error: Some("quorum_timeout".to_string()),
            };
        }
        let (next_g, _) = cv
            .wait_timeout(g, deadline.duration_since(now))
            .expect("node lock");
        g = next_g;
    }
}

fn handle_batch_commit(
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    protocol_version: u16,
    req: TxnRequest,
    auth_token: Option<String>,
) -> WireResponse {
    if protocol_version != WIRE_PROTOCOL_VERSION {
        return WireResponse::Txn {
            ok: false,
            status: None,
            leader_hint: None,
            error: Some("unsupported protocol version".to_string()),
        };
    }

    let (lock, cv) = &**shared;
    let (log_idx, node_id, peers, outbound) = {
        let mut g = lock.lock().expect("node lock");
        if let Err(err) = check_auth(&g.cfg, &auth_token) {
            return WireResponse::Txn {
                ok: false,
                status: None,
                leader_hint: None,
                error: Some(err),
            };
        }
        if !g.raft.is_leader() {
            return WireResponse::Txn {
                ok: false,
                status: None,
                leader_hint: g.raft.leader_hint,
                error: Some("not_leader".to_string()),
            };
        }
        // Fast idempotency check for already-committed request IDs within retention.
        match g
            .txn
            .resolve_status(&req.request_id, &req.payload_hash, SystemClock.now_ms())
        {
            Ok(RequestStatus::Committed { applied_sequence }) => {
                return WireResponse::Txn {
                    ok: true,
                    status: Some(RequestStatus::Committed { applied_sequence }),
                    leader_hint: g.raft.leader_hint,
                    error: None,
                };
            }
            Err(err) => {
                return WireResponse::Txn {
                    ok: false,
                    status: None,
                    leader_hint: g.raft.leader_hint,
                    error: Some(err.to_string()),
                };
            }
            Ok(_) => {}
        }

        let cmd = match serde_json::to_vec(&req) {
            Ok(b) => b,
            Err(e) => {
                return WireResponse::Txn {
                    ok: false,
                    status: None,
                    leader_hint: g.raft.leader_hint,
                    error: Some(e.to_string()),
                };
            }
        };
        match g.raft.propose(cmd) {
            Ok((idx, actions)) => {
                let out = process_actions(&mut g, actions, cv);
                (idx, g.cfg.node_id, g.cfg.peers.clone(), out)
            }
            Err(err) => {
                return WireResponse::Txn {
                    ok: false,
                    status: None,
                    leader_hint: g.raft.leader_hint,
                    error: Some(err.to_string()),
                };
            }
        }
    };
    dispatch_outbound(node_id, &peers, outbound);

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut g = lock.lock().expect("node lock");
    loop {
        if let Some(outcome) = g.committed_outcomes.remove(&log_idx) {
            return match outcome {
                Ok(status) => WireResponse::Txn {
                    ok: true,
                    status: Some(status),
                    leader_hint: g.raft.leader_hint,
                    error: None,
                },
                Err(err) => WireResponse::Txn {
                    ok: false,
                    status: None,
                    leader_hint: g.raft.leader_hint,
                    error: Some(err),
                },
            };
        }
        if !g.raft.is_leader() {
            return WireResponse::Txn {
                ok: false,
                status: None,
                leader_hint: g.raft.leader_hint,
                error: Some("not_leader".to_string()),
            };
        }
        let now = Instant::now();
        if now >= deadline {
            return WireResponse::Txn {
                ok: false,
                status: None,
                leader_hint: g.raft.leader_hint,
                error: Some("commit_timeout".to_string()),
            };
        }
        let (next_g, _) = cv
            .wait_timeout(g, deadline.duration_since(now))
            .expect("node lock");
        g = next_g;
    }
}

fn snapshot_digest(entries: &[(Vec<u8>, Vec<u8>)]) -> String {
    let sorted: BTreeMap<&[u8], &[u8]> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let mut crc = 0u32;
    for (k, v) in sorted {
        crc = crc32c::crc32c_append(crc, &(k.len() as u32).to_le_bytes());
        crc = crc32c::crc32c_append(crc, k);
        crc = crc32c::crc32c_append(crc, &(v.len() as u32).to_le_bytes());
        crc = crc32c::crc32c_append(crc, v);
    }
    format!("{crc:08x}:{}", entries.len())
}
