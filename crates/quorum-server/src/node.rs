use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use quorum_core::env::{Clock, MonotonicClock, SystemClock};
use quorum_core::raft::{
    LogIndex, NodeId, PersistentRaftState, RaftAction, RaftConfig, RaftLogEntry, RaftNode, Term,
};
use quorum_core::txn::{RequestId, RequestStatus, TxnEngine, TxnRequest};
use quorum_core::types::{WriteOp, MAX_KEY_BYTES, MAX_SCAN_LIMIT, MAX_VALUE_BYTES};
use quorum_core::{Engine, EngineError, EngineOptions};
use serde::{Deserialize, Serialize};

use crate::protocol::{read_frame, write_frame, WireRequest, WireResponse, WIRE_PROTOCOL_VERSION};

const MAX_ACTIVE_CLIENT_THREADS: usize = 256;
const MAX_ACTIVE_METRICS_THREADS: usize = 64;
const MAX_CACHED_OUTCOMES: usize = 4096;
const MAX_CACHED_READ_BARRIERS: usize = 4096;

type PeerPool = Arc<HashMap<NodeId, Mutex<Option<TcpStream>>>>;

#[derive(Debug, Clone, Serialize, Deserialize)]
enum ReplicatedCommand {
    Batch {
        request: TxnRequest,
        proposed_at_ms: u64,
    },
}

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
    waiting_proposals: HashMap<LogIndex, (Term, RequestId)>,
    committed_outcomes: HashMap<(LogIndex, Term, RequestId), Result<RequestStatus, String>>,
    ready_reads: HashMap<u64, LogIndex>,
    fatal_error: Option<String>,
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
    let now = MonotonicClock.now_ms();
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
            waiting_proposals: HashMap::new(),
            committed_outcomes: HashMap::new(),
            ready_reads: HashMap::new(),
            fatal_error: None,
        }),
        Condvar::new(),
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let active_clients = Arc::new(AtomicUsize::new(0));
    let active_metrics = Arc::new(AtomicUsize::new(0));
    let peer_pool: PeerPool = Arc::new(
        cfg.peers
            .keys()
            .map(|&pid| (pid, Mutex::new(None)))
            .collect(),
    );
    let mut threads = Vec::new();

    // Tick thread driving Raft elections & heartbeats.
    {
        let shared_c = Arc::clone(&shared);
        let stop_c = Arc::clone(&stop);
        let peers = cfg.peers.clone();
        let pool_c = Arc::clone(&peer_pool);
        let node_id = cfg.node_id;
        let auth_token = cfg.auth_token.clone();
        threads.push(std::thread::spawn(move || {
            while !stop_c.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(25));
                if stop_c.load(Ordering::SeqCst) {
                    break;
                }
                let outbound = {
                    let (lock, cv) = &*shared_c;
                    let mut guard = lock.lock().expect("node lock");
                    if guard.fatal_error.is_some() {
                        continue;
                    }
                    let actions = guard.raft.tick(MonotonicClock.now_ms());
                    process_actions(&mut guard, actions, cv)
                };
                dispatch_outbound(node_id, &auth_token, &peers, &pool_c, outbound);
            }
        }));
    }

    // Main framed TCP listener thread.
    {
        let shared_c = Arc::clone(&shared);
        let stop_c = Arc::clone(&stop);
        let pool_c = Arc::clone(&peer_pool);
        let active_c = Arc::clone(&active_clients);
        threads.push(std::thread::spawn(move || {
            while !stop_c.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        if active_c.load(Ordering::Acquire) >= MAX_ACTIVE_CLIENT_THREADS {
                            drop(stream);
                            continue;
                        }
                        let s_c = Arc::clone(&shared_c);
                        let st_c = Arc::clone(&stop_c);
                        let p_c = Arc::clone(&pool_c);
                        let act_c = Arc::clone(&active_c);
                        act_c.fetch_add(1, Ordering::AcqRel);
                        std::thread::spawn(move || {
                            handle_tcp_client(stream, s_c, p_c, st_c);
                            act_c.fetch_sub(1, Ordering::AcqRel);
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
        let metrics_c = Arc::clone(&active_metrics);
        threads.push(std::thread::spawn(move || {
            while !stop_c.load(Ordering::SeqCst) {
                match mlistener.accept() {
                    Ok((mut stream, _)) => {
                        if metrics_c.load(Ordering::Acquire) >= MAX_ACTIVE_METRICS_THREADS {
                            drop(stream);
                            continue;
                        }
                        let s_c = Arc::clone(&shared_c);
                        let mc = Arc::clone(&metrics_c);
                        mc.fetch_add(1, Ordering::AcqRel);
                        std::thread::spawn(move || {
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                            let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
                            let mut req_buf = [0u8; 1024];
                            let n = stream.read(&mut req_buf).unwrap_or(0);
                            let req_str = String::from_utf8_lossy(&req_buf[..n]);
                            let (status_line, body, ctype) = {
                                let (lock, _) = &*s_c;
                                let g = lock.lock().expect("node lock");
                                if let Some(ref fatal) = g.fatal_error {
                                    (
                                        "503 Service Unavailable",
                                        serde_json::json!({
                                            "status": "halted",
                                            "node_id": g.cfg.node_id,
                                            "error": fatal,
                                        })
                                        .to_string(),
                                        "application/json",
                                    )
                                } else if req_str.starts_with("GET /metrics") {
                                    let st = g.txn.engine().stats().unwrap_or_default();
                                    let body = format!(
                                        "quorum_raft_term {}\nquorum_commit_index {}\nquorum_last_applied {}\nquorum_wal_bytes {}\nquorum_sstable_count {}\n",
                                        g.raft.persistent.current_term,
                                        g.raft.commit_index,
                                        g.raft.last_applied,
                                        st.wal_bytes,
                                        st.sstable_count
                                    );
                                    ("200 OK", body, "text/plain; version=0.0.4")
                                } else {
                                    let body = serde_json::json!({
                                        "status": "ok",
                                        "node_id": g.cfg.node_id,
                                        "role": g.raft.role,
                                        "term": g.raft.persistent.current_term,
                                        "leader_hint": g.raft.leader_hint,
                                    })
                                    .to_string();
                                    ("200 OK", body, "application/json")
                                }
                            };
                            let resp = format!(
                                "HTTP/1.1 {status_line}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes());
                            mc.fetch_sub(1, Ordering::AcqRel);
                        });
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
    let fallback_now_ms = SystemClock.now_ms();
    for act in actions {
        if guard.fatal_error.is_some() {
            outbound.clear();
            cv.notify_all();
            return outbound;
        }
        match act {
            RaftAction::PersistState => {
                if let Err(e) = guard.raft.persistent.save_atomic(&guard.cfg.data_dir) {
                    guard.fatal_error = Some(format!("raft state persistence failed: {e}"));
                    eprintln!("[node {}] FATAL persist error: {e}", guard.cfg.node_id);
                    outbound.clear();
                    cv.notify_all();
                    return outbound;
                }
            }
            RaftAction::Send { to, rpc } => {
                outbound.push((to, rpc));
            }
            RaftAction::ApplyCommitted(entries) => {
                apply_committed_entries(guard, entries, fallback_now_ms);
                cv.notify_all();
                if guard.fatal_error.is_some() {
                    outbound.clear();
                    return outbound;
                }
            }
            RaftAction::ReadBarrierReady {
                read_id,
                read_index,
            } => {
                if guard.ready_reads.len() >= MAX_CACHED_READ_BARRIERS {
                    guard.ready_reads.clear();
                }
                guard.ready_reads.insert(read_id, read_index);
                cv.notify_all();
            }
        }
    }
    outbound
}

fn apply_committed_entries(
    guard: &mut NodeShared,
    entries: Vec<RaftLogEntry>,
    fallback_now_ms: u64,
) {
    for entry in entries {
        if entry.command.is_empty() {
            continue;
        }
        let decoded: std::result::Result<(TxnRequest, u64), String> =
            if let Ok(ReplicatedCommand::Batch {
                request,
                proposed_at_ms,
            }) = serde_json::from_slice::<ReplicatedCommand>(&entry.command)
            {
                Ok((request, proposed_at_ms))
            } else if let Ok(req) = serde_json::from_slice::<TxnRequest>(&entry.command) {
                Ok((req, fallback_now_ms))
            } else {
                Err("invalid replicated command encoding".to_string())
            };

        match decoded {
            Ok((req, ts_ms)) => {
                let res = guard.txn.apply_committed(&req, ts_ms);
                let outcome = match res {
                    Ok(status) => Ok(status),
                    Err(err @ (EngineError::InvalidInput(_) | EngineError::PayloadMismatch)) => {
                        Err(err.to_string())
                    }
                    Err(fatal) => {
                        guard.fatal_error = Some(format!(
                            "committed log apply failed at index {}: {fatal}",
                            entry.index
                        ));
                        eprintln!(
                            "[node {}] FATAL apply error at index {}: {fatal}",
                            guard.cfg.node_id, entry.index
                        );
                        return;
                    }
                };
                if guard.waiting_proposals.remove(&entry.index)
                    == Some((entry.term, req.request_id.clone()))
                {
                    if guard.committed_outcomes.len() >= MAX_CACHED_OUTCOMES {
                        guard.committed_outcomes.clear();
                    }
                    guard
                        .committed_outcomes
                        .insert((entry.index, entry.term, req.request_id), outcome);
                }
            }
            Err(err) => {
                guard.fatal_error = Some(format!(
                    "corrupt replicated command at index {}: {err}",
                    entry.index
                ));
                return;
            }
        }
    }
}

fn send_raft_rpc(addr: SocketAddr, slot: &Mutex<Option<TcpStream>>, msg: &WireRequest) {
    let mut guard = slot.lock().expect("peer conn lock");
    let mut cached = guard.take();
    for attempt in 0..2 {
        let mut stream = if let Some(s) = cached.take() {
            s
        } else {
            let Ok(s) = TcpStream::connect_timeout(&addr, Duration::from_millis(250)) else {
                return;
            };
            let _ = s.set_nodelay(true);
            let _ = s.set_read_timeout(Some(Duration::from_millis(500)));
            let _ = s.set_write_timeout(Some(Duration::from_millis(500)));
            s
        };
        if write_frame(&mut stream, msg).is_ok() && read_frame::<WireResponse>(&mut stream).is_ok()
        {
            *guard = Some(stream);
            return;
        }
        if attempt == 1 {
            return;
        }
    }
}

fn dispatch_outbound(
    from_node: NodeId,
    auth_token: &Option<String>,
    peers: &HashMap<NodeId, SocketAddr>,
    peer_pool: &PeerPool,
    outbound: Vec<(NodeId, quorum_core::raft::RaftRpc)>,
) {
    for (to, rpc) in outbound {
        let Some(&addr) = peers.get(&to) else {
            continue;
        };
        let pool_c = Arc::clone(peer_pool);
        let msg = WireRequest::Raft {
            from_node,
            rpc,
            auth_token: auth_token.clone(),
        };
        std::thread::spawn(move || {
            if let Some(slot) = pool_c.get(&to) {
                send_raft_rpc(addr, slot, &msg);
            }
        });
    }
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn check_auth(cfg: &ServerConfig, token: &Option<String>) -> Result<(), String> {
    match &cfg.auth_token {
        Some(expected) => match token {
            Some(provided) if ct_eq(provided.as_bytes(), expected.as_bytes()) => Ok(()),
            _ => Err("unauthorized".to_string()),
        },
        None => Ok(()),
    }
}

fn handle_tcp_client(
    mut stream: TcpStream,
    shared: Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: PeerPool,
    stop: Arc<AtomicBool>,
) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    let mut idle_rounds = 0u32;
    while !stop.load(Ordering::Acquire) {
        let req = match read_frame::<WireRequest>(&mut stream) {
            Ok(r) => {
                idle_rounds = 0;
                r
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                idle_rounds += 1;
                if idle_rounds >= 120 {
                    break;
                }
                continue;
            }
            Err(_) => break,
        };

        let resp = match req {
            WireRequest::Raft {
                from_node,
                rpc,
                auth_token,
            } => {
                let (lock, cv) = &*shared;
                let action_res = {
                    let mut g = lock.lock().expect("node lock");
                    if let Err(err) = check_auth(&g.cfg, &auth_token) {
                        Err(err)
                    } else if let Some(ref fatal) = g.fatal_error {
                        Err(format!("node_halted: {fatal}"))
                    } else {
                        let actions = g.raft.step(MonotonicClock.now_ms(), from_node, rpc);
                        let out = process_actions(&mut g, actions, cv);
                        Ok((
                            g.cfg.node_id,
                            g.cfg.auth_token.clone(),
                            g.cfg.peers.clone(),
                            out,
                        ))
                    }
                };
                match action_res {
                    Ok((node_id, token, peers, outbound)) => {
                        dispatch_outbound(node_id, &token, &peers, &peer_pool, outbound);
                        WireResponse::Ack
                    }
                    Err(err) => WireResponse::Simple {
                        ok: false,
                        error: Some(err),
                    },
                }
            }

            WireRequest::ClusterStatus { auth_token } => {
                let (lock, _) = &*shared;
                let g = lock.lock().expect("node lock");
                if let Err(err) = check_auth(&g.cfg, &auth_token) {
                    WireResponse::Simple {
                        ok: false,
                        error: Some(err),
                    }
                } else if let Some(ref fatal) = g.fatal_error {
                    WireResponse::Simple {
                        ok: false,
                        error: Some(format!("node_halted: {fatal}")),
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
            } => handle_txn_status(
                &shared,
                &peer_pool,
                protocol_version,
                request_id,
                payload_hash,
                auth_token,
            ),

            WireRequest::Get {
                protocol_version,
                namespace,
                key,
                auth_token,
            } => handle_linearizable_get(
                &shared,
                &peer_pool,
                protocol_version,
                namespace,
                key,
                auth_token,
            ),

            WireRequest::BatchCommit {
                protocol_version,
                namespace,
                request_id,
                payload_hash,
                operations,
                auth_token,
            } => handle_batch_commit(
                &shared,
                &peer_pool,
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
                } else if let Some(ref fatal) = g.fatal_error {
                    WireResponse::SnapshotExport {
                        ok: false,
                        entries: Vec::new(),
                        digest: String::new(),
                        error: Some(format!("node_halted: {fatal}")),
                    }
                } else {
                    match g.txn.engine().scan(b"", None, MAX_SCAN_LIMIT) {
                        Ok(items) => {
                            if items.len() >= MAX_SCAN_LIMIT {
                                WireResponse::SnapshotExport {
                                    ok: false,
                                    entries: Vec::new(),
                                    digest: String::new(),
                                    error: Some(format!(
                                        "snapshot exceeds MAX_SCAN_LIMIT ({MAX_SCAN_LIMIT})"
                                    )),
                                }
                            } else {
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
                let mut g = lock.lock().expect("node lock");
                if let Err(err) = check_auth(&g.cfg, &auth_token) {
                    WireResponse::Simple {
                        ok: false,
                        error: Some(err),
                    }
                } else if let Some(ref fatal) = g.fatal_error {
                    WireResponse::Simple {
                        ok: false,
                        error: Some(format!("node_halted: {fatal}")),
                    }
                } else if g
                    .txn
                    .engine()
                    .stats()
                    .map_or(true, |st| st.last_sequence > 0)
                {
                    WireResponse::Simple {
                        ok: false,
                        error: Some(
                            "snapshot restore requires a clean empty engine (last_sequence == 0)"
                                .to_string(),
                        ),
                    }
                } else if !entries.iter().all(|(k, v)| {
                    !k.is_empty()
                        && k.len() <= MAX_KEY_BYTES
                        && v.len() <= MAX_VALUE_BYTES
                        && (k.starts_with(b"u:") || k.starts_with(b"o:"))
                }) {
                    WireResponse::Simple {
                        ok: false,
                        error: Some(
                            "snapshot contains invalid or unauthorized keyspace entry".to_string(),
                        ),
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
                    if let Err(ref e) = res {
                        g.fatal_error = Some(format!("partial snapshot restore failed: {e}"));
                    } else if let Err(e) = g.txn.engine().flush() {
                        let msg = format!("snapshot restore flush failed: {e}");
                        g.fatal_error = Some(msg.clone());
                        res = Err(msg);
                    }
                    WireResponse::Simple {
                        ok: res.is_ok(),
                        error: res.err(),
                    }
                }
            }
        };

        if write_frame(&mut stream, &resp).is_err() {
            break;
        }
    }
}

fn with_read_barrier<T, F>(
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: &PeerPool,
    protocol_version: u16,
    auth_token: Option<String>,
    op: F,
) -> std::result::Result<(T, Option<NodeId>), (Option<NodeId>, String)>
where
    F: FnOnce(&NodeShared) -> std::result::Result<T, String>,
{
    let (lock, cv) = &**shared;
    let (read_id, node_id, token, peers, outbound) = {
        let mut g = lock.lock().expect("node lock");
        if let Err(err) = check_auth(&g.cfg, &auth_token) {
            return Err((None, err));
        }
        if let Some(ref fatal) = g.fatal_error {
            return Err((g.raft.leader_hint, format!("node_halted: {fatal}")));
        }
        if protocol_version != WIRE_PROTOCOL_VERSION {
            return Err((
                g.raft.leader_hint,
                "unsupported protocol version".to_string(),
            ));
        }
        match g.raft.start_linearizable_read() {
            Ok((rid, actions)) => {
                let out = process_actions(&mut g, actions, cv);
                (
                    rid,
                    g.cfg.node_id,
                    g.cfg.auth_token.clone(),
                    g.cfg.peers.clone(),
                    out,
                )
            }
            Err(EngineError::NotLeader(hint)) => {
                return Err((hint, "not_leader".to_string()));
            }
            Err(err) => {
                return Err((g.raft.leader_hint, err.to_string()));
            }
        }
    };
    dispatch_outbound(node_id, &token, &peers, peer_pool, outbound);

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut g = lock.lock().expect("node lock");
    loop {
        if let Some(fatal) = g.fatal_error.clone() {
            g.ready_reads.remove(&read_id);
            return Err((g.raft.leader_hint, format!("node_halted: {fatal}")));
        }
        if g.ready_reads.remove(&read_id).is_some() {
            let hint = g.raft.leader_hint;
            return op(&g).map(|val| (val, hint)).map_err(|e| (hint, e));
        }
        if !g.raft.is_leader() {
            g.ready_reads.remove(&read_id);
            return Err((g.raft.leader_hint, "not_leader".to_string()));
        }
        let now = Instant::now();
        if now >= deadline {
            g.ready_reads.remove(&read_id);
            return Err((g.raft.leader_hint, "quorum_timeout".to_string()));
        }
        let (next_g, _) = cv
            .wait_timeout(g, deadline.duration_since(now))
            .expect("node lock");
        g = next_g;
    }
}

fn handle_txn_status(
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: &PeerPool,
    protocol_version: u16,
    request_id: RequestId,
    payload_hash: quorum_core::txn::PayloadHash,
    auth_token: Option<String>,
) -> WireResponse {
    match with_read_barrier(shared, peer_pool, protocol_version, auth_token, |g| {
        g.txn
            .resolve_status(&request_id, &payload_hash, SystemClock.now_ms())
            .map_err(|e| e.to_string())
    }) {
        Ok((status, leader_hint)) => WireResponse::Txn {
            ok: true,
            status: Some(status),
            leader_hint,
            error: None,
        },
        Err((leader_hint, err)) => WireResponse::Txn {
            ok: false,
            status: None,
            leader_hint,
            error: Some(err),
        },
    }
}

fn handle_linearizable_get(
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: &PeerPool,
    protocol_version: u16,
    namespace: String,
    key: Vec<u8>,
    auth_token: Option<String>,
) -> WireResponse {
    match with_read_barrier(shared, peer_pool, protocol_version, auth_token, |g| {
        g.txn.get(&namespace, &key).map_err(|e| e.to_string())
    }) {
        Ok((val, leader_hint)) => WireResponse::Get {
            ok: true,
            value: val,
            leader_hint,
            error: None,
        },
        Err((leader_hint, err)) => WireResponse::Get {
            ok: false,
            value: None,
            leader_hint,
            error: Some(err),
        },
    }
}

fn handle_batch_commit(
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: &PeerPool,
    protocol_version: u16,
    req: TxnRequest,
    auth_token: Option<String>,
) -> WireResponse {
    let (lock, cv) = &**shared;
    let req_id = req.request_id.clone();
    let (log_idx, proposed_term, node_id, token, peers, outbound) = {
        let mut g = lock.lock().expect("node lock");
        if let Err(err) = check_auth(&g.cfg, &auth_token) {
            return WireResponse::Txn {
                ok: false,
                status: None,
                leader_hint: None,
                error: Some(err),
            };
        }
        if let Some(ref fatal) = g.fatal_error {
            return WireResponse::Txn {
                ok: false,
                status: None,
                leader_hint: g.raft.leader_hint,
                error: Some(format!("node_halted: {fatal}")),
            };
        }
        if protocol_version != WIRE_PROTOCOL_VERSION {
            return WireResponse::Txn {
                ok: false,
                status: None,
                leader_hint: g.raft.leader_hint,
                error: Some("unsupported protocol version".to_string()),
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

        let cmd = match serde_json::to_vec(&ReplicatedCommand::Batch {
            request: req,
            proposed_at_ms: SystemClock.now_ms(),
        }) {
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
        let p_term = g.raft.persistent.current_term;
        match g.raft.propose(cmd) {
            Ok((idx, actions)) => {
                g.waiting_proposals.insert(idx, (p_term, req_id.clone()));
                let out = process_actions(&mut g, actions, cv);
                (
                    idx,
                    p_term,
                    g.cfg.node_id,
                    g.cfg.auth_token.clone(),
                    g.cfg.peers.clone(),
                    out,
                )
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
    dispatch_outbound(node_id, &token, &peers, peer_pool, outbound);

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut g = lock.lock().expect("node lock");
    loop {
        if let Some(fatal) = g.fatal_error.clone() {
            g.waiting_proposals.remove(&log_idx);
            g.committed_outcomes
                .remove(&(log_idx, proposed_term, req_id));
            return WireResponse::Txn {
                ok: false,
                status: None,
                leader_hint: g.raft.leader_hint,
                error: Some(format!("node_halted: {fatal}")),
            };
        }
        if let Some(outcome) =
            g.committed_outcomes
                .remove(&(log_idx, proposed_term, req_id.clone()))
        {
            g.waiting_proposals.remove(&log_idx);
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
        if !g.raft.is_leader() || g.raft.persistent.current_term != proposed_term {
            g.waiting_proposals.remove(&log_idx);
            g.committed_outcomes
                .remove(&(log_idx, proposed_term, req_id));
            return WireResponse::Txn {
                ok: false,
                status: None,
                leader_hint: g.raft.leader_hint,
                error: Some("not_leader".to_string()),
            };
        }
        let now = Instant::now();
        if now >= deadline {
            g.waiting_proposals.remove(&log_idx);
            g.committed_outcomes
                .remove(&(log_idx, proposed_term, req_id));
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
