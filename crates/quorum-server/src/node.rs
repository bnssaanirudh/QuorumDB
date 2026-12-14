use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use quorum_core::env::{Clock, MonotonicClock, SystemClock};
use quorum_core::raft::{
    LogIndex, NodeId, RaftAction, RaftConfig, RaftLogEntry, RaftNode, RaftRpc, Term,
};
use quorum_core::raft_storage::snapshot::{
    read_snapshot_chunk, SnapshotInstallStaging, SnapshotMeta, StreamingSnapshotWriter,
    MAX_SNAPSHOT_CHUNK_BYTES,
};
use quorum_core::raft_storage::{RaftLogStore, RaftStorageOptions, SegmentedRaftStore};
use quorum_core::txn::{
    RequestId, RequestStatus, Sha256Hasher, TxnEngine, TxnRequest, MAX_RAFT_TXN_OPS,
};
use quorum_core::types::{WriteOp, MAX_KEY_BYTES, MAX_SCAN_LIMIT, MAX_VALUE_BYTES};
use quorum_core::{Engine, EngineError, EngineOptions};
use serde::{Deserialize, Serialize};

use crate::membership::{validate_and_persist_membership, PeerEndpoint};
use crate::protocol::{
    read_frame, read_frame_or_idle, write_frame, ExportManifest, WireRequest, WireResponse,
    WIRE_PROTOCOL_VERSION,
};
use crate::security::{AuthOperation, NodeStream, RbacConfig, TlsMaterial, TlsSettings};

const MAX_ACTIVE_CLIENT_THREADS: usize = 256;
const MAX_ACTIVE_METRICS_THREADS: usize = 64;
const MAX_CACHED_OUTCOMES: usize = 4096;
const MAX_CACHED_READ_BARRIERS: usize = 4096;
const PEER_SEND_QUEUE_CAP: usize = 64;

#[derive(Debug, Clone)]
enum OutboundTask {
    Rpc {
        to: NodeId,
        rpc: RaftRpc,
    },
    SnapshotChunk {
        to: NodeId,
        term: Term,
        meta: SnapshotMeta,
        offset: u64,
    },
}

type PeerPool = Arc<HashMap<NodeId, SyncSender<OutboundTask>>>;

#[derive(Debug, Clone, Serialize, Deserialize)]
enum ReplicatedCommand {
    Batch {
        request: TxnRequest,
        proposed_at_ms: u64,
    },
}

const COMPACT_CMD_MAGIC: [u8; 4] = *b"QRBC";

fn encode_replicated_batch(request: &TxnRequest, proposed_at_ms: u64) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(&COMPACT_CMD_MAGIC);
    out.extend_from_slice(&proposed_at_ms.to_le_bytes());

    let ns = request.namespace.as_bytes();
    out.extend_from_slice(&(ns.len() as u16).to_le_bytes());
    out.extend_from_slice(ns);

    let req_id = request.request_id.0.as_bytes();
    out.extend_from_slice(&(req_id.len() as u16).to_le_bytes());
    out.extend_from_slice(req_id);

    let ph = request.payload_hash.0.as_bytes();
    out.extend_from_slice(&(ph.len() as u16).to_le_bytes());
    out.extend_from_slice(ph);

    out.extend_from_slice(&(request.operations.len() as u32).to_le_bytes());
    for op in &request.operations {
        match op {
            WriteOp::Put { key, value } => {
                out.push(1u8);
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                out.extend_from_slice(key);
                out.extend_from_slice(&(value.len() as u32).to_le_bytes());
                out.extend_from_slice(value);
            }
            WriteOp::Delete { key } => {
                out.push(2u8);
                out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                out.extend_from_slice(key);
            }
        }
    }
    Ok(out)
}

fn take_slice<'a>(buf: &'a [u8], c: &mut usize, n: usize) -> Result<&'a [u8], String> {
    let end = c.checked_add(n).ok_or_else(|| "overflow".to_string())?;
    if end > buf.len() {
        return Err("truncated compact replicated command".to_string());
    }
    let slice = &buf[*c..end];
    *c = end;
    Ok(slice)
}

fn decode_replicated_command(
    raw: &[u8],
    fallback_now_ms: u64,
) -> Result<(TxnRequest, u64), String> {
    if raw.len() >= 4 && raw[0..4] == COMPACT_CMD_MAGIC {
        let mut cur = 4usize;
        let proposed_at_ms =
            u64::from_le_bytes(take_slice(raw, &mut cur, 8)?.try_into().expect("8B"));
        let ns_len =
            u16::from_le_bytes(take_slice(raw, &mut cur, 2)?.try_into().expect("2B")) as usize;
        let namespace = String::from_utf8(take_slice(raw, &mut cur, ns_len)?.to_vec())
            .map_err(|_| "non-utf8 namespace".to_string())?;
        let rid_len =
            u16::from_le_bytes(take_slice(raw, &mut cur, 2)?.try_into().expect("2B")) as usize;
        let req_id_str = String::from_utf8(take_slice(raw, &mut cur, rid_len)?.to_vec())
            .map_err(|_| "non-utf8 request_id".to_string())?;
        let ph_len =
            u16::from_le_bytes(take_slice(raw, &mut cur, 2)?.try_into().expect("2B")) as usize;
        let ph_str = String::from_utf8(take_slice(raw, &mut cur, ph_len)?.to_vec())
            .map_err(|_| "non-utf8 payload_hash".to_string())?;
        let op_count =
            u32::from_le_bytes(take_slice(raw, &mut cur, 4)?.try_into().expect("4B")) as usize;
        if op_count > MAX_RAFT_TXN_OPS {
            return Err("compact command op_count exceeds limit".to_string());
        }
        let mut operations = Vec::with_capacity(op_count);
        for _ in 0..op_count {
            let tag = take_slice(raw, &mut cur, 1)?[0];
            let klen =
                u32::from_le_bytes(take_slice(raw, &mut cur, 4)?.try_into().expect("4B")) as usize;
            let key = take_slice(raw, &mut cur, klen)?.to_vec();
            match tag {
                1 => {
                    let vlen =
                        u32::from_le_bytes(take_slice(raw, &mut cur, 4)?.try_into().expect("4B"))
                            as usize;
                    let value = take_slice(raw, &mut cur, vlen)?.to_vec();
                    operations.push(WriteOp::Put { key, value });
                }
                2 => operations.push(WriteOp::Delete { key }),
                other => return Err(format!("unknown compact op tag {other}")),
            }
        }
        return Ok((
            TxnRequest {
                namespace,
                request_id: RequestId(req_id_str),
                payload_hash: quorum_core::txn::PayloadHash(ph_str),
                operations,
            },
            proposed_at_ms,
        ));
    }

    if let Ok(ReplicatedCommand::Batch {
        request,
        proposed_at_ms,
    }) = serde_json::from_slice::<ReplicatedCommand>(raw)
    {
        Ok((request, proposed_at_ms))
    } else if let Ok(req) = serde_json::from_slice::<TxnRequest>(raw) {
        Ok((req, fallback_now_ms))
    } else {
        Err("invalid replicated command encoding".to_string())
    }
}

#[derive(Clone)]
pub struct ServerConfig {
    pub node_id: NodeId,
    pub listen_addr: SocketAddr,
    pub metrics_addr: Option<SocketAddr>,
    pub peers: HashMap<NodeId, SocketAddr>,
    /// Optional hostname:port peer endpoints (merged with `peers`, supporting DNS names in containers).
    pub peer_endpoints: HashMap<NodeId, String>,
    pub data_dir: PathBuf,
    pub election_timeout_ms: u64,
    pub retention_window_ms: u64,
    pub auth_token: Option<String>,
    pub rbac: RbacConfig,
    pub tls: Option<TlsSettings>,
    pub cluster_id: String,
    pub max_segment_bytes: u64,
    pub raft_compaction_threshold_entries: u64,
    pub raft_compaction_threshold_bytes: u64,
    pub lsm_compaction_threshold_sstables: usize,
    pub lsm_wal_flush_bytes: u64,
}

impl std::fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerConfig")
            .field("node_id", &self.node_id)
            .field("listen_addr", &self.listen_addr)
            .field("metrics_addr", &self.metrics_addr)
            .field(
                "peer_count",
                &(self.peers.len().max(self.peer_endpoints.len())),
            )
            .field("data_dir", &self.data_dir)
            .field("cluster_id", &self.cluster_id)
            .field("auth_token_set", &self.auth_token.is_some())
            .field("rbac", &self.rbac)
            .field("tls", &self.tls)
            .finish()
    }
}

impl ServerConfig {
    fn resolved_rbac(&self) -> RbacConfig {
        let mut r = self.rbac.clone();
        if r.legacy_shared_token.is_none() {
            r.legacy_shared_token = self.auth_token.clone();
        }
        r
    }

    fn resolved_peer_endpoints(&self) -> Result<HashMap<NodeId, PeerEndpoint>, String> {
        let mut map = HashMap::new();
        for (&id, &addr) in &self.peers {
            map.insert(id, PeerEndpoint::from_socket_addr(id, addr));
        }
        for (&id, raw) in &self.peer_endpoints {
            map.insert(id, PeerEndpoint::from_raw(id, raw.clone())?);
        }
        Ok(map)
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            node_id: 1,
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            metrics_addr: None,
            peers: HashMap::new(),
            peer_endpoints: HashMap::new(),
            data_dir: PathBuf::from("./demo-db"),
            election_timeout_ms: 300,
            retention_window_ms: 60_000,
            auth_token: None,
            rbac: RbacConfig::default(),
            tls: None,
            cluster_id: "quorumdb-default".to_string(),
            max_segment_bytes: 16 * 1024 * 1024,
            raft_compaction_threshold_entries: 10_000,
            raft_compaction_threshold_bytes: 8 * 1024 * 1024,
            lsm_compaction_threshold_sstables: 8,
            lsm_wal_flush_bytes: 4 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Default)]
struct OperationalMetrics {
    rpc_requests_total: AtomicU64,
    rpc_errors_total: AtomicU64,
    write_commits_total: AtomicU64,
    write_commit_latency_sum_ms: AtomicU64,
    write_commit_latency_max_ms: AtomicU64,
    raft_elections_total: AtomicU64,
    lsm_compactions_total: AtomicU64,
    last_lsm_compaction_ms: AtomicU64,
}

impl OperationalMetrics {
    fn record_write_commit(&self, latency_ms: u64) {
        self.write_commits_total.fetch_add(1, Ordering::Relaxed);
        self.write_commit_latency_sum_ms
            .fetch_add(latency_ms, Ordering::Relaxed);
        let mut cur = self.write_commit_latency_max_ms.load(Ordering::Relaxed);
        while latency_ms > cur {
            match self.write_commit_latency_max_ms.compare_exchange_weak(
                cur,
                latency_ms,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

#[derive(Debug, Default, Clone)]
struct CompactionMetrics {
    compactions_total: u64,
    last_compaction_ms: u64,
    last_snapshot_bytes: u64,
    snapshots_installed_total: u64,
    last_install_snapshot_ms: u64,
    compacting: bool,
}

struct NodeShared {
    cfg: ServerConfig,
    rbac: RbacConfig,
    tls_enabled: bool,
    require_client_mtls: bool,
    raft: RaftNode<SegmentedRaftStore>,
    txn: TxnEngine,
    waiting_proposals: HashMap<LogIndex, (Term, RequestId)>,
    committed_outcomes: BTreeMap<(LogIndex, Term, RequestId), Result<RequestStatus, String>>,
    ready_reads: BTreeMap<u64, LogIndex>,
    snapshot_staging: Option<SnapshotInstallStaging>,
    next_snapshot_seq: u64,
    compaction_metrics: CompactionMetrics,
    op_metrics: Arc<OperationalMetrics>,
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
    let peer_map = cfg.resolved_peer_endpoints()?;
    let membership =
        validate_and_persist_membership(&cfg.data_dir, &cfg.cluster_id, cfg.node_id, &peer_map)
            .map_err(|e| e.to_string())?;
    let tls_material = match &cfg.tls {
        Some(t) => Some(TlsMaterial::load(t)?),
        None => None,
    };
    let rbac = cfg.resolved_rbac();

    let engine =
        Engine::open(&cfg.data_dir, EngineOptions::default()).map_err(|e| e.to_string())?;
    let txn = TxnEngine::new(engine, cfg.retention_window_ms);

    let peer_ids: Vec<NodeId> = membership
        .member_ids
        .iter()
        .copied()
        .filter(|&id| id != cfg.node_id)
        .collect();
    let raft_cfg = RaftConfig::new(cfg.node_id, peer_ids, cfg.election_timeout_ms)
        .map_err(|e| e.to_string())?;
    let storage_opts = RaftStorageOptions {
        cluster_id: cfg.cluster_id.clone(),
        max_segment_bytes: cfg.max_segment_bytes,
        ..Default::default()
    };
    let persistent =
        SegmentedRaftStore::open(&cfg.data_dir, storage_opts).map_err(|e| e.to_string())?;
    let mut persisted_applied = txn
        .applied_raft_state()
        .map_err(|e| e.to_string())?
        .map_or(0, |s| s.last_applied_index);
    // Recover if an earlier InstallSnapshot persisted its Raft manifest anchor right before crashing
    // ahead of `install_snapshot_from_qsnap`.
    if let Some(snap) = persistent.snapshot_meta().cloned() {
        if persisted_applied < snap.last_included_index {
            let snap_path = cfg.data_dir.join(&snap.file_name);
            let verified = quorum_core::raft_storage::snapshot::verify_snapshot_file(&snap_path)
                .map_err(|e| format!("recover pending snapshot install: {e}"))?;
            if verified.snapshot_id != snap.snapshot_id
                || verified.last_included_index != snap.last_included_index
                || verified.sha256_digest != snap.sha256_digest
            {
                return Err("pending snapshot metadata mismatch on startup recovery".to_string());
            }
            txn.engine()
                .install_snapshot_from_qsnap(&snap_path)
                .map_err(|e| format!("recover pending snapshot state machine: {e}"))?;
            persisted_applied = txn
                .applied_raft_state()
                .map_err(|e| e.to_string())?
                .map_or(0, |s| s.last_applied_index);
        }
    }
    let now = MonotonicClock.now_ms();
    let raft = RaftNode::with_applied_index(raft_cfg, persistent, persisted_applied, now)
        .map_err(|e| e.to_string())?;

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

    let tls_enabled = tls_material.is_some();
    let require_client_mtls = tls_material.as_ref().is_some_and(|t| t.require_client_mtls);

    let shared = Arc::new((
        Mutex::new(NodeShared {
            cfg: cfg.clone(),
            rbac: rbac.clone(),
            tls_enabled,
            require_client_mtls,
            raft,
            txn,
            waiting_proposals: HashMap::new(),
            committed_outcomes: BTreeMap::new(),
            ready_reads: BTreeMap::new(),
            snapshot_staging: None,
            next_snapshot_seq: 1,
            compaction_metrics: CompactionMetrics::default(),
            op_metrics: Arc::new(OperationalMetrics::default()),
            fatal_error: None,
        }),
        Condvar::new(),
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let active_clients = Arc::new(AtomicUsize::new(0));
    let active_metrics = Arc::new(AtomicUsize::new(0));

    let mut threads = Vec::new();
    let mut peer_senders = HashMap::new();
    let peer_token = rbac.peer_outbound_token();
    for (pid, endpoint) in peer_map {
        let (tx, rx) = mpsc::sync_channel::<OutboundTask>(PEER_SEND_QUEUE_CAP);
        peer_senders.insert(pid, tx);
        let stop_p = Arc::clone(&stop);
        let from_node = cfg.node_id;
        let auth_token = peer_token.clone();
        let data_dir = cfg.data_dir.clone();
        let tls_c = tls_material.clone();
        threads.push(std::thread::spawn(move || {
            peer_sender_loop(
                from_node,
                pid,
                endpoint,
                &auth_token,
                &data_dir,
                tls_c.as_ref(),
                rx,
                stop_p,
            );
        }));
    }
    let peer_pool: PeerPool = Arc::new(peer_senders);

    // Tick thread driving Raft elections, heartbeats & policy-driven snapshot compaction.
    {
        let shared_c = Arc::clone(&shared);
        let stop_c = Arc::clone(&stop);
        let pool_c = Arc::clone(&peer_pool);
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
                    let prev_role = guard.raft.role;
                    let prev_term = guard.raft.current_term();
                    match guard.raft.try_tick(MonotonicClock.now_ms()) {
                        Ok(actions) => {
                            let became_candidate = guard.raft.role
                                == quorum_core::raft::Role::Candidate
                                && (prev_role != quorum_core::raft::Role::Candidate
                                    || guard.raft.current_term() > prev_term);
                            let single_node_self_elected = guard.raft.cfg.peers.is_empty()
                                && guard.raft.role == quorum_core::raft::Role::Leader
                                && guard.raft.current_term() > prev_term;
                            if became_candidate || single_node_self_elected {
                                guard
                                    .op_metrics
                                    .raft_elections_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            process_actions(&mut guard, actions, cv)
                        }
                        Err(e) => {
                            guard.fatal_error = Some(format!("raft tick persistence failed: {e}"));
                            eprintln!("[node {}] FATAL tick error: {e}", guard.cfg.node_id);
                            cv.notify_all();
                            Vec::new()
                        }
                    }
                };
                dispatch_outbound(&pool_c, outbound);
                maybe_run_raft_compaction(&shared_c);
                maybe_run_lsm_maintenance(&shared_c);
            }
        }));
    }

    // Main framed TCP listener thread.
    {
        let shared_c = Arc::clone(&shared);
        let stop_c = Arc::clone(&stop);
        let pool_c = Arc::clone(&peer_pool);
        let active_c = Arc::clone(&active_clients);
        let tls_c = tls_material.clone();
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
                        let tls_conn = tls_c.clone();
                        act_c.fetch_add(1, Ordering::AcqRel);
                        std::thread::spawn(move || {
                            handle_tcp_client(stream, tls_conn.as_ref(), s_c, p_c, st_c);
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
                            let mut req_bytes = Vec::with_capacity(512);
                            let mut chunk = [0u8; 1024];
                            while req_bytes.len() < 8192 {
                                match stream.read(&mut chunk) {
                                    Ok(0) => break,
                                    Ok(n) => {
                                        req_bytes.extend_from_slice(&chunk[..n]);
                                        if req_bytes.windows(4).any(|w| w == b"\r\n\r\n") {
                                            break;
                                        }
                                    }
                                    Err(_) => break,
                                }
                            }
                            let req_str = String::from_utf8_lossy(&req_bytes);
                            let first_line = req_str.lines().next().unwrap_or("");
                            let bearer = extract_http_bearer(&req_str);
                            let (status_line, body, ctype) = {
                                let (lock, _) = &*s_c;
                                let g = lock.lock().expect("node lock");
                                let is_metrics = first_line.starts_with("GET /metrics ")
                                    || first_line.starts_with("GET /metrics?");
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
                                } else if is_metrics {
                                    if let Err(err) =
                                        g.rbac.authorize(AuthOperation::Admin, &bearer, None, false)
                                    {
                                        let code = if err.starts_with("forbidden") {
                                            "403 Forbidden"
                                        } else {
                                            "401 Unauthorized"
                                        };
                                        (
                                            code,
                                            serde_json::json!({ "error": err }).to_string(),
                                            "application/json",
                                        )
                                    } else {
                                        let st = g.txn.engine().stats().unwrap_or_default();
                                        let r_st = g.raft.persistent.stats();
                                        let snap_idx = g
                                            .raft
                                            .persistent
                                            .snapshot_meta()
                                            .map_or(0, |s| s.last_included_index);
                                        let is_leader = u8::from(g.raft.role == quorum_core::raft::Role::Leader);
                                        let body = format!(
                                            concat!(
                                                "# HELP quorum_node_is_leader 1 if this node currently holds Raft leadership, else 0.\n",
                                                "# TYPE quorum_node_is_leader gauge\n",
                                                "quorum_node_is_leader {}\n",
                                                "# HELP quorum_raft_term Current persistent Raft term.\n",
                                                "# TYPE quorum_raft_term gauge\n",
                                                "quorum_raft_term {}\n",
                                                "# HELP quorum_commit_index Highest Raft log index known committed.\n",
                                                "# TYPE quorum_commit_index gauge\n",
                                                "quorum_commit_index {}\n",
                                                "# HELP quorum_last_applied Highest Raft log index applied to the state machine.\n",
                                                "# TYPE quorum_last_applied gauge\n",
                                                "quorum_last_applied {}\n",
                                                "# HELP quorum_raft_first_index First retained Raft log index after compaction.\n",
                                                "# TYPE quorum_raft_first_index gauge\n",
                                                "quorum_raft_first_index {}\n",
                                                "# TYPE quorum_raft_segments gauge\n",
                                                "quorum_raft_segments {}\n",
                                                "# TYPE quorum_raft_log_bytes gauge\n",
                                                "quorum_raft_log_bytes {}\n",
                                                "# TYPE quorum_snapshot_last_index gauge\n",
                                                "quorum_snapshot_last_index {}\n",
                                                "# TYPE quorum_compactions_total counter\n",
                                                "quorum_compactions_total {}\n",
                                                "# TYPE quorum_compaction_last_ms gauge\n",
                                                "quorum_compaction_last_ms {}\n",
                                                "# TYPE quorum_compaction_last_snapshot_bytes gauge\n",
                                                "quorum_compaction_last_snapshot_bytes {}\n",
                                                "# TYPE quorum_snapshots_installed_total counter\n",
                                                "quorum_snapshots_installed_total {}\n",
                                                "# TYPE quorum_install_snapshot_last_ms gauge\n",
                                                "quorum_install_snapshot_last_ms {}\n",
                                                "# TYPE quorum_wal_bytes gauge\n",
                                                "quorum_wal_bytes {}\n",
                                                "# TYPE quorum_sstable_count gauge\n",
                                                "quorum_sstable_count {}\n",
                                                "# TYPE quorum_lsm_compactions_total counter\n",
                                                "quorum_lsm_compactions_total {}\n",
                                                "# TYPE quorum_lsm_compaction_last_ms gauge\n",
                                                "quorum_lsm_compaction_last_ms {}\n",
                                                "# TYPE quorum_rpc_requests_total counter\n",
                                                "quorum_rpc_requests_total {}\n",
                                                "# TYPE quorum_rpc_errors_total counter\n",
                                                "quorum_rpc_errors_total {}\n",
                                                "# TYPE quorum_write_commits_total counter\n",
                                                "quorum_write_commits_total {}\n",
                                                "# TYPE quorum_write_commit_latency_sum_ms counter\n",
                                                "quorum_write_commit_latency_sum_ms {}\n",
                                                "# TYPE quorum_write_commit_latency_max_ms gauge\n",
                                                "quorum_write_commit_latency_max_ms {}\n",
                                                "# TYPE quorum_raft_elections_total counter\n",
                                                "quorum_raft_elections_total {}\n"
                                            ),
                                            is_leader,
                                            g.raft.current_term(),
                                            g.raft.commit_index,
                                            g.raft.last_applied,
                                            r_st.first_retained_index,
                                            r_st.segment_count,
                                            r_st.total_segment_bytes,
                                            snap_idx,
                                            g.compaction_metrics.compactions_total,
                                            g.compaction_metrics.last_compaction_ms,
                                            g.compaction_metrics.last_snapshot_bytes,
                                            g.compaction_metrics.snapshots_installed_total,
                                            g.compaction_metrics.last_install_snapshot_ms,
                                            st.wal_bytes,
                                            st.sstable_count,
                                            g.op_metrics.lsm_compactions_total.load(Ordering::Relaxed),
                                            g.op_metrics.last_lsm_compaction_ms.load(Ordering::Relaxed),
                                            g.op_metrics.rpc_requests_total.load(Ordering::Relaxed),
                                            g.op_metrics.rpc_errors_total.load(Ordering::Relaxed),
                                            g.op_metrics.write_commits_total.load(Ordering::Relaxed),
                                            g.op_metrics.write_commit_latency_sum_ms.load(Ordering::Relaxed),
                                            g.op_metrics.write_commit_latency_max_ms.load(Ordering::Relaxed),
                                            g.op_metrics.raft_elections_total.load(Ordering::Relaxed),
                                        );
                                        ("200 OK", body, "text/plain; version=0.0.4")
                                    }
                                } else if g.rbac.is_auth_enabled()
                                    && g.rbac
                                        .authorize(AuthOperation::Read, &bearer, None, false)
                                        .is_err()
                                {
                                    // Unauthenticated /health still acts as a liveness probe without leaking term/leader topology.
                                    (
                                        "200 OK",
                                        serde_json::json!({ "status": "ok" }).to_string(),
                                        "application/json",
                                    )
                                } else {
                                    let body = serde_json::json!({
                                        "status": "ok",
                                        "node_id": g.cfg.node_id,
                                        "cluster_id": g.cfg.cluster_id,
                                        "role": g.raft.role,
                                        "term": g.raft.current_term(),
                                        "commit_index": g.raft.commit_index,
                                        "last_applied": g.raft.last_applied,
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
) -> Vec<OutboundTask> {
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
                if let Err(e) = guard.raft.persistent.sync() {
                    guard.fatal_error = Some(format!("raft state persistence failed: {e}"));
                    eprintln!("[node {}] FATAL persist error: {e}", guard.cfg.node_id);
                    outbound.clear();
                    cv.notify_all();
                    return outbound;
                }
            }
            RaftAction::Send { to, rpc } => {
                outbound.push(OutboundTask::Rpc { to, rpc });
            }
            RaftAction::SendSnapshotChunk {
                to,
                term,
                meta,
                offset,
            } => {
                outbound.push(OutboundTask::SnapshotChunk {
                    to,
                    term,
                    meta,
                    offset,
                });
            }
            RaftAction::StageSnapshotChunk {
                leader_id,
                term,
                meta,
                offset,
                data,
                done,
            } => {
                let t0 = Instant::now();
                let need_new = guard
                    .snapshot_staging
                    .as_ref()
                    .is_none_or(|s| s.snapshot_id() != meta.snapshot_id);
                if need_new {
                    if let Some(prev) = guard.snapshot_staging.take() {
                        prev.abort();
                    }
                    match SnapshotInstallStaging::new(&guard.cfg.data_dir, &meta) {
                        Ok(s) => guard.snapshot_staging = Some(s),
                        Err(e) => {
                            eprintln!(
                                "[node {}] rejected snapshot header {}: {e}",
                                guard.cfg.node_id, meta.snapshot_id
                            );
                            outbound.push(OutboundTask::Rpc {
                                to: leader_id,
                                rpc: RaftRpc::InstallSnapshotResp {
                                    term,
                                    follower_id: guard.cfg.node_id,
                                    snapshot_id: meta.snapshot_id,
                                    last_included_index: meta.last_included_index,
                                    accepted: false,
                                    next_offset: 0,
                                    installed: false,
                                },
                            });
                            continue;
                        }
                    }
                }
                let append_res = guard
                    .snapshot_staging
                    .as_mut()
                    .expect("staging initialized")
                    .append_chunk(offset, &data);
                let (accepted, next_offset) = match append_res {
                    Ok(v) => v,
                    Err(e) => {
                        if let Some(st) = guard.snapshot_staging.take() {
                            st.abort();
                        }
                        eprintln!(
                            "[node {}] snapshot chunk stage failed: {e}",
                            guard.cfg.node_id
                        );
                        outbound.push(OutboundTask::Rpc {
                            to: leader_id,
                            rpc: RaftRpc::InstallSnapshotResp {
                                term,
                                follower_id: guard.cfg.node_id,
                                snapshot_id: meta.snapshot_id,
                                last_included_index: meta.last_included_index,
                                accepted: false,
                                next_offset: 0,
                                installed: false,
                            },
                        });
                        continue;
                    }
                };
                if !done || !accepted {
                    outbound.push(OutboundTask::Rpc {
                        to: leader_id,
                        rpc: RaftRpc::InstallSnapshotResp {
                            term,
                            follower_id: guard.cfg.node_id,
                            snapshot_id: meta.snapshot_id,
                            last_included_index: meta.last_included_index,
                            accepted,
                            next_offset,
                            installed: false,
                        },
                    });
                    continue;
                }

                // Final chunk arrived cleanly: verify full SHA-256, publish Raft snapshot anchor first
                // (recoverable idempotently on restart via `start_node` if crash precedes engine swap),
                // then install atomic SSTables + s:applied_raft.
                let staging = guard.snapshot_staging.take().expect("staging initialized");
                let data_dir = guard.cfg.data_dir.clone();
                match staging.finalize_and_verify(&data_dir) {
                    Ok((verified_meta, snap_path)) => {
                        if let Err(e) = guard.raft.complete_snapshot_install(&verified_meta) {
                            guard.fatal_error =
                                Some(format!("snapshot raft anchor install failed: {e}"));
                            outbound.clear();
                            cv.notify_all();
                            return outbound;
                        }
                        if let Err(e) = guard.txn.engine().install_snapshot_from_qsnap(&snap_path) {
                            guard.fatal_error =
                                Some(format!("snapshot state-machine install failed: {e}"));
                            outbound.clear();
                            cv.notify_all();
                            return outbound;
                        }
                        guard.compaction_metrics.snapshots_installed_total += 1;
                        guard.compaction_metrics.last_install_snapshot_ms =
                            t0.elapsed().as_millis() as u64;
                        guard.compaction_metrics.last_snapshot_bytes = verified_meta.byte_len;
                        cv.notify_all();
                        outbound.push(OutboundTask::Rpc {
                            to: leader_id,
                            rpc: RaftRpc::InstallSnapshotResp {
                                term,
                                follower_id: guard.cfg.node_id,
                                snapshot_id: verified_meta.snapshot_id,
                                last_included_index: verified_meta.last_included_index,
                                accepted: true,
                                next_offset: verified_meta.byte_len,
                                installed: true,
                            },
                        });
                    }
                    Err(e) => {
                        eprintln!(
                            "[node {}] corrupt snapshot rejected ({}): {e}",
                            guard.cfg.node_id, meta.snapshot_id
                        );
                        outbound.push(OutboundTask::Rpc {
                            to: leader_id,
                            rpc: RaftRpc::InstallSnapshotResp {
                                term,
                                follower_id: guard.cfg.node_id,
                                snapshot_id: meta.snapshot_id,
                                last_included_index: meta.last_included_index,
                                accepted: false,
                                next_offset: 0,
                                installed: false,
                            },
                        });
                    }
                }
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
                while guard.ready_reads.len() >= MAX_CACHED_READ_BARRIERS {
                    guard.ready_reads.pop_first();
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
            if let Err(fatal) = guard.txn.advance_applied_marker(entry.index, entry.term) {
                guard.fatal_error = Some(format!(
                    "committed no-op apply marker failed at index {}: {fatal}",
                    entry.index
                ));
                return;
            }
            continue;
        }
        let decoded = decode_replicated_command(&entry.command, fallback_now_ms);

        match decoded {
            Ok((req, ts_ms)) => {
                let res = guard
                    .txn
                    .apply_committed_raft(&req, ts_ms, entry.index, entry.term);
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
                    while guard.committed_outcomes.len() >= MAX_CACHED_OUTCOMES {
                        guard.committed_outcomes.pop_first();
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

#[allow(clippy::too_many_arguments)]
fn peer_sender_loop(
    from_node: NodeId,
    to_node: NodeId,
    mut endpoint: PeerEndpoint,
    auth_token: &Option<String>,
    data_dir: &Path,
    tls: Option<&TlsMaterial>,
    rx: mpsc::Receiver<OutboundTask>,
    stop: Arc<AtomicBool>,
) {
    let mut cached_stream: Option<NodeStream> = None;
    while !stop.load(Ordering::Acquire) {
        let task = match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(t) => t,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        };
        let wire_msg = match task {
            OutboundTask::Rpc { rpc, .. } => WireRequest::Raft {
                from_node,
                rpc,
                auth_token: auth_token.clone(),
            },
            OutboundTask::SnapshotChunk {
                term, meta, offset, ..
            } => {
                let snap_path = data_dir.join(&meta.file_name);
                match read_snapshot_chunk(&snap_path, offset, MAX_SNAPSHOT_CHUNK_BYTES) {
                    Ok((data, done, _total)) => WireRequest::Raft {
                        from_node,
                        rpc: RaftRpc::InstallSnapshot {
                            term,
                            leader_id: from_node,
                            meta,
                            offset,
                            data,
                            done,
                        },
                        auth_token: auth_token.clone(),
                    },
                    Err(e)
                        if e.to_string().contains("No such file or directory")
                            || matches!(
                                e,
                                EngineError::Io { ref source, .. }
                                if source.kind() == std::io::ErrorKind::NotFound
                            ) =>
                    {
                        // Snapshot file was already superseded by a newer compaction; next tick refreshes meta.
                        continue;
                    }
                    Err(e) => {
                        eprintln!("[node {from_node}] snapshot chunk read error: {e}");
                        continue;
                    }
                }
            }
        };
        send_raft_rpc(to_node, &mut endpoint, tls, &mut cached_stream, &wire_msg);
    }
}

fn send_raft_rpc(
    to_node: NodeId,
    endpoint: &mut PeerEndpoint,
    tls: Option<&TlsMaterial>,
    cached: &mut Option<NodeStream>,
    msg: &WireRequest,
) {
    let rw_timeout = if matches!(
        msg,
        WireRequest::Raft {
            rpc: RaftRpc::InstallSnapshot { done: true, .. },
            ..
        }
    ) {
        Duration::from_millis(4000)
    } else {
        Duration::from_millis(1000)
    };
    for attempt in 0..2 {
        let mut stream = if let Some(s) = cached.take() {
            s
        } else {
            let Ok(addr) = endpoint.resolve() else {
                return;
            };
            let Ok(raw) = TcpStream::connect_timeout(&addr, Duration::from_millis(250)) else {
                return;
            };
            let _ = raw.set_nodelay(true);
            let _ = raw.set_read_timeout(Some(rw_timeout));
            let _ = raw.set_write_timeout(Some(rw_timeout));
            match tls {
                Some(mat) => match NodeStream::connect_peer_tls(raw, to_node, mat) {
                    Ok(s) => s,
                    Err(_) => return,
                },
                None => NodeStream::Plain(raw),
            }
        };
        stream.set_timeouts(Some(rw_timeout), Some(rw_timeout));
        if write_frame(&mut stream, msg).is_ok()
            && read_frame::<_, WireResponse>(&mut stream).is_ok()
        {
            *cached = Some(stream);
            return;
        }
        if attempt == 1 {
            return;
        }
    }
}

fn dispatch_outbound(peer_pool: &PeerPool, outbound: Vec<OutboundTask>) {
    for task in outbound {
        let to = match &task {
            OutboundTask::Rpc { to, .. } | OutboundTask::SnapshotChunk { to, .. } => *to,
        };
        if let Some(tx) = peer_pool.get(&to) {
            if let Err(TrySendError::Full(_)) = tx.try_send(task) {
                // Bounded backpressure: Raft retries heartbeats/chunks cleanly on next tick.
            }
        }
    }
}

fn maybe_run_raft_compaction(shared: &Arc<(Mutex<NodeShared>, Condvar)>) {
    let (lock, _) = &**shared;
    let setup = {
        let mut g = lock.lock().expect("node lock");
        if g.fatal_error.is_some() || g.compaction_metrics.compacting {
            return;
        }
        let ent_thresh = g.cfg.raft_compaction_threshold_entries;
        let byte_thresh = g.cfg.raft_compaction_threshold_bytes;
        if ent_thresh == 0 && byte_thresh == 0 {
            return;
        }
        let first_idx = g.raft.persistent.first_index();
        let applied_idx = g.raft.last_applied;
        if applied_idx < first_idx || applied_idx != g.raft.commit_index {
            return;
        }
        let retained_entries = applied_idx.saturating_sub(first_idx - 1);
        let retained_bytes = g.raft.persistent.stats().total_segment_bytes;
        let trigger_ent = ent_thresh > 0 && retained_entries >= ent_thresh;
        let trigger_bytes = byte_thresh > 0 && retained_bytes >= byte_thresh;
        if !trigger_ent && !trigger_bytes {
            return;
        }
        let Some(applied_term) = g.raft.persistent.term_at(applied_idx) else {
            return;
        };
        let view = match g.txn.engine().capture_immutable_snapshot_view() {
            Ok(v) => v,
            Err(e) => {
                eprintln!("[node {}] snapshot capture view error: {e}", g.cfg.node_id);
                return;
            }
        };
        let seq = g.next_snapshot_seq;
        g.next_snapshot_seq += 1;
        let snap_id = format!("n{}-idx{applied_idx}-t{applied_term}-{seq}", g.cfg.node_id);
        let data_dir = g.cfg.data_dir.clone();
        let cluster_id = g.cfg.cluster_id.clone();
        g.compaction_metrics.compacting = true;
        (
            view,
            data_dir,
            cluster_id,
            snap_id,
            applied_idx,
            applied_term,
        )
    };

    let (view, data_dir, cluster_id, snap_id, applied_idx, applied_term) = setup;
    let t0 = Instant::now();
    let res = (|| -> quorum_core::Result<SnapshotMeta> {
        let mut writer = StreamingSnapshotWriter::create(
            &data_dir,
            snap_id,
            cluster_id,
            applied_idx,
            applied_term,
            applied_idx,
        )?;
        view.stream_entries(4096, |chunk| {
            for (k, v) in chunk {
                writer.write_entry(k, v)?;
            }
            Ok(())
        })?;
        writer.finish_and_publish(&data_dir)
    })();
    drop(view);

    let mut g = lock.lock().expect("node lock");
    g.compaction_metrics.compacting = false;
    match res {
        Ok(meta) => {
            let byte_len = meta.byte_len;
            match g.raft.compact_log_with_snapshot(meta) {
                Ok(_) => {
                    g.compaction_metrics.compactions_total += 1;
                    g.compaction_metrics.last_compaction_ms = t0.elapsed().as_millis() as u64;
                    g.compaction_metrics.last_snapshot_bytes = byte_len;
                }
                Err(e) => {
                    eprintln!("[node {}] raft compact publish failed: {e}", g.cfg.node_id);
                }
            }
        }
        Err(e) => {
            eprintln!(
                "[node {}] raft snapshot creation failed: {e}",
                g.cfg.node_id
            );
        }
    }
}

fn maybe_run_lsm_maintenance(shared: &Arc<(Mutex<NodeShared>, Condvar)>) {
    let (lock, _) = &**shared;
    let g = lock.lock().expect("node lock");
    if g.fatal_error.is_some() || g.compaction_metrics.compacting {
        return;
    }
    let Ok(mut st) = g.txn.engine().stats() else {
        return;
    };
    let wal_thresh = g.cfg.lsm_wal_flush_bytes;
    if wal_thresh > 0 && st.wal_bytes >= wal_thresh {
        if let Err(e) = g.txn.engine().flush() {
            eprintln!("[node {}] lsm wal auto-flush failed: {e}", g.cfg.node_id);
        } else if let Ok(updated) = g.txn.engine().stats() {
            st = updated;
        }
    }
    let sst_thresh = g.cfg.lsm_compaction_threshold_sstables;
    if sst_thresh >= 2 && st.sstable_count >= sst_thresh {
        let t_lsm = Instant::now();
        if let Err(e) = g.txn.engine().compact() {
            eprintln!("[node {}] lsm auto-compact failed: {e}", g.cfg.node_id);
        } else {
            g.op_metrics
                .lsm_compactions_total
                .fetch_add(1, Ordering::Relaxed);
            g.op_metrics
                .last_lsm_compaction_ms
                .store(t_lsm.elapsed().as_millis() as u64, Ordering::Relaxed);
        }
    }
}

fn extract_http_bearer(req_str: &str) -> Option<String> {
    for line in req_str.lines().skip(1) {
        if line.trim().is_empty() {
            break;
        }
        if let Some((name, val)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("authorization") {
                let v = val.trim();
                if let Some(tok) = v
                    .strip_prefix("Bearer ")
                    .or_else(|| v.strip_prefix("bearer "))
                {
                    return Some(tok.trim().to_string());
                }
            }
        }
    }
    None
}

fn rpc_sender_id(rpc: &RaftRpc) -> NodeId {
    match rpc {
        RaftRpc::RequestVote { candidate_id, .. } => *candidate_id,
        RaftRpc::RequestVoteResp { voter_id, .. } => *voter_id,
        RaftRpc::AppendEntries { leader_id, .. } => *leader_id,
        RaftRpc::AppendEntriesResp { follower_id, .. } => *follower_id,
        RaftRpc::InstallSnapshot { leader_id, .. } => *leader_id,
        RaftRpc::InstallSnapshotResp { follower_id, .. } => *follower_id,
    }
}

fn authorize_request(
    g: &NodeShared,
    op: AuthOperation,
    token: &Option<String>,
    peer_leaf: Option<&rustls::pki_types::CertificateDer<'_>>,
) -> Result<(), String> {
    if !matches!(op, AuthOperation::PeerRaft(_))
        && g.tls_enabled
        && g.require_client_mtls
        && peer_leaf.is_none()
    {
        return Err("client mTLS certificate required".to_string());
    }
    g.rbac.authorize(op, token, peer_leaf, g.tls_enabled)
}

fn handle_tcp_client(
    raw_stream: TcpStream,
    tls: Option<&TlsMaterial>,
    shared: Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: PeerPool,
    stop: Arc<AtomicBool>,
) {
    let _ = raw_stream.set_nonblocking(false);
    let _ = raw_stream.set_nodelay(true);
    let mut stream = match NodeStream::wrap_accepted(raw_stream, tls) {
        Ok(s) => s,
        Err(_) => return,
    };
    stream.set_timeouts(
        Some(Duration::from_millis(500)),
        Some(Duration::from_secs(5)),
    );
    let peer_leaf = stream.verified_peer_leaf().cloned();
    let op_metrics = { Arc::clone(&shared.0.lock().expect("node lock").op_metrics) };

    let mut idle_rounds = 0u32;
    while !stop.load(Ordering::Acquire) {
        let req = match read_frame_or_idle::<_, WireRequest>(&mut stream) {
            Ok(Some(r)) => {
                idle_rounds = 0;
                r
            }
            Ok(None) => {
                idle_rounds += 1;
                if idle_rounds >= 120 {
                    break;
                }
                continue;
            }
            Err(_) => break,
        };

        let is_client_rpc = !matches!(req, WireRequest::Raft { .. });
        let resp = match req {
            WireRequest::Raft {
                from_node,
                rpc,
                auth_token,
            } => {
                let (lock, cv) = &*shared;
                let action_res = {
                    let mut g = lock.lock().expect("node lock");
                    if let Err(err) = authorize_request(
                        &g,
                        AuthOperation::PeerRaft(from_node),
                        &auth_token,
                        peer_leaf.as_ref(),
                    ) {
                        Err(err)
                    } else if rpc_sender_id(&rpc) != from_node {
                        Err("peer sender_id disagrees with from_node".to_string())
                    } else if let Some(ref fatal) = g.fatal_error {
                        Err(format!("node_halted: {fatal}"))
                    } else {
                        match g.raft.try_step(MonotonicClock.now_ms(), from_node, rpc) {
                            Ok(actions) => Ok(process_actions(&mut g, actions, cv)),
                            Err(e) => {
                                let msg = format!("raft persistence step error: {e}");
                                g.fatal_error = Some(msg.clone());
                                cv.notify_all();
                                Err(msg)
                            }
                        }
                    }
                };
                match action_res {
                    Ok(outbound) => {
                        dispatch_outbound(&peer_pool, outbound);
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
                if let Err(err) =
                    authorize_request(&g, AuthOperation::Read, &auth_token, peer_leaf.as_ref())
                {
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
                        term: g.raft.current_term(),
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
                peer_leaf.as_ref(),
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
                peer_leaf.as_ref(),
            ),

            WireRequest::Scan {
                protocol_version,
                namespace,
                prefix,
                start_after,
                limit,
                auth_token,
            } => handle_linearizable_scan(
                &shared,
                &peer_pool,
                protocol_version,
                namespace,
                prefix,
                start_after,
                limit,
                auth_token,
                peer_leaf.as_ref(),
            ),

            WireRequest::WhoAmI {
                protocol_version,
                auth_token,
            } => {
                let (lock, _) = &*shared;
                let g = lock.lock().expect("node lock");
                if protocol_version != WIRE_PROTOCOL_VERSION {
                    WireResponse::WhoAmI {
                        ok: false,
                        role: None,
                        cluster_id: None,
                        error: Some("unsupported protocol version".to_string()),
                    }
                } else {
                    match g.rbac.inspect_role(&auth_token) {
                        Ok(role) => WireResponse::WhoAmI {
                            ok: true,
                            role: Some(role.to_string()),
                            cluster_id: Some(g.cfg.cluster_id.clone()),
                            error: None,
                        },
                        Err(e) => WireResponse::WhoAmI {
                            ok: false,
                            role: None,
                            cluster_id: None,
                            error: Some(e),
                        },
                    }
                }
            }

            WireRequest::ListNamespaces {
                protocol_version,
                max_scan,
                auth_token,
            } => handle_list_namespaces(
                &shared,
                &peer_pool,
                protocol_version,
                max_scan,
                auth_token,
                peer_leaf.as_ref(),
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
                peer_leaf.as_ref(),
            ),

            WireRequest::SnapshotExport { auth_token } => handle_linearizable_snapshot_export(
                &shared,
                &peer_pool,
                auth_token,
                peer_leaf.as_ref(),
            ),

            WireRequest::SnapshotExportStream {
                auth_token,
                chunk_entries,
            } => handle_linearizable_snapshot_export_stream(
                &mut stream,
                &shared,
                &peer_pool,
                auth_token,
                peer_leaf.as_ref(),
                chunk_entries.unwrap_or(1024),
            ),

            WireRequest::SnapshotRestore {
                entries,
                expected_digest,
                auth_token,
            } => {
                let (lock, _) = &*shared;
                let mut g = lock.lock().expect("node lock");
                if let Err(err) =
                    authorize_request(&g, AuthOperation::Admin, &auth_token, peer_leaf.as_ref())
                {
                    WireResponse::Simple {
                        ok: false,
                        error: Some(err),
                    }
                } else if !g.cfg.peers.is_empty()
                    || !g.cfg.peer_endpoints.is_empty()
                    || !g.raft.cfg.peers.is_empty()
                {
                    WireResponse::Simple {
                        ok: false,
                        error: Some(
                            "local SnapshotRestore is forbidden on active cluster members; use `quorum restore-cluster` for controlled offline recovery"
                                .to_string(),
                        ),
                    }
                } else if let Some(ref fatal) = g.fatal_error {
                    WireResponse::Simple {
                        ok: false,
                        error: Some(format!("node_halted: {fatal}")),
                    }
                } else if g.raft.persistent.last_log_index() > 0 || g.raft.current_term() > 0 {
                    WireResponse::Simple {
                        ok: false,
                        error: Some(
                            "snapshot restore requires clean uninitialized Raft state (term=0, log empty)"
                                .to_string(),
                        ),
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
                } else if has_duplicate_keys(&entries) {
                    WireResponse::Simple {
                        ok: false,
                        error: Some("snapshot contains duplicate key entries".to_string()),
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

        if is_client_rpc {
            op_metrics
                .rpc_requests_total
                .fetch_add(1, Ordering::Relaxed);
            if response_has_error(&resp) {
                op_metrics.rpc_errors_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        if write_frame(&mut stream, &resp).is_err() {
            break;
        }
    }
}

fn response_has_error(resp: &WireResponse) -> bool {
    match resp {
        WireResponse::Simple { ok, .. }
        | WireResponse::Get { ok, .. }
        | WireResponse::Txn { ok, .. }
        | WireResponse::Scan { ok, .. }
        | WireResponse::SnapshotExport { ok, .. }
        | WireResponse::SnapshotExportChunk { ok, .. }
        | WireResponse::WhoAmI { ok, .. }
        | WireResponse::Namespaces { ok, .. } => !ok,
        WireResponse::ClusterStatus { .. } | WireResponse::Ack => false,
    }
}

fn with_read_barrier<T, F>(
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: &PeerPool,
    protocol_version: u16,
    auth_op: AuthOperation,
    auth_token: Option<String>,
    peer_leaf: Option<&rustls::pki_types::CertificateDer<'_>>,
    op: F,
) -> std::result::Result<(T, Option<NodeId>), (Option<NodeId>, String)>
where
    F: FnOnce(&NodeShared) -> std::result::Result<T, String>,
{
    let (lock, cv) = &**shared;
    let (read_id, outbound) = {
        let mut g = lock.lock().expect("node lock");
        if let Err(err) = authorize_request(&g, auth_op, &auth_token, peer_leaf) {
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
            Ok((rid, actions)) => (rid, process_actions(&mut g, actions, cv)),
            Err(EngineError::NotLeader(hint)) => {
                return Err((hint, "not_leader".to_string()));
            }
            Err(err) => {
                return Err((g.raft.leader_hint, err.to_string()));
            }
        }
    };
    dispatch_outbound(peer_pool, outbound);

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
    peer_leaf: Option<&rustls::pki_types::CertificateDer<'_>>,
) -> WireResponse {
    match with_read_barrier(
        shared,
        peer_pool,
        protocol_version,
        AuthOperation::Read,
        auth_token,
        peer_leaf,
        |g| {
            g.txn
                .resolve_status(&request_id, &payload_hash, SystemClock.now_ms())
                .map_err(|e| e.to_string())
        },
    ) {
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
    peer_leaf: Option<&rustls::pki_types::CertificateDer<'_>>,
) -> WireResponse {
    match with_read_barrier(
        shared,
        peer_pool,
        protocol_version,
        AuthOperation::Read,
        auth_token,
        peer_leaf,
        |g| g.txn.get(&namespace, &key).map_err(|e| e.to_string()),
    ) {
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

#[allow(clippy::too_many_arguments)]
fn handle_linearizable_scan(
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: &PeerPool,
    protocol_version: u16,
    namespace: String,
    prefix: Vec<u8>,
    start_after: Option<Vec<u8>>,
    limit: usize,
    auth_token: Option<String>,
    peer_leaf: Option<&rustls::pki_types::CertificateDer<'_>>,
) -> WireResponse {
    match with_read_barrier(
        shared,
        peer_pool,
        protocol_version,
        AuthOperation::Read,
        auth_token,
        peer_leaf,
        |g| {
            let (rows, mut has_more) = g
                .txn
                .scan_prefix_paginated(&namespace, &prefix, start_after.as_deref(), limit)
                .map_err(|e| e.to_string())?;
            let mut out = Vec::with_capacity(rows.len());
            let mut total_bytes = 0usize;
            const MAX_SCAN_RESPONSE_BYTES: usize = 3 * 1024 * 1024;
            for kv in rows {
                let sz = kv.key.len() + kv.value.len();
                if !out.is_empty() && total_bytes.saturating_add(sz) > MAX_SCAN_RESPONSE_BYTES {
                    has_more = true;
                    break;
                }
                total_bytes = total_bytes.saturating_add(sz);
                out.push((kv.key, kv.value));
            }
            Ok((out, has_more))
        },
    ) {
        Ok(((entries, has_more), leader_hint)) => WireResponse::Scan {
            ok: true,
            entries,
            has_more,
            leader_hint,
            error: None,
        },
        Err((leader_hint, err)) => WireResponse::Scan {
            ok: false,
            entries: Vec::new(),
            has_more: false,
            leader_hint,
            error: Some(err),
        },
    }
}

fn handle_list_namespaces(
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: &PeerPool,
    protocol_version: u16,
    max_scan: usize,
    auth_token: Option<String>,
    peer_leaf: Option<&rustls::pki_types::CertificateDer<'_>>,
) -> WireResponse {
    match with_read_barrier(
        shared,
        peer_pool,
        protocol_version,
        AuthOperation::Read,
        auth_token,
        peer_leaf,
        |g| g.txn.list_namespaces(max_scan).map_err(|e| e.to_string()),
    ) {
        Ok(((namespaces, truncated), _)) => WireResponse::Namespaces {
            ok: true,
            namespaces,
            truncated,
            error: None,
        },
        Err((_, err)) => WireResponse::Namespaces {
            ok: false,
            namespaces: Vec::new(),
            truncated: false,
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
    peer_leaf: Option<&rustls::pki_types::CertificateDer<'_>>,
) -> WireResponse {
    let t_start = Instant::now();
    let (lock, cv) = &**shared;
    let req_id = req.request_id.clone();
    let (log_idx, proposed_term, outbound) = {
        let mut g = lock.lock().expect("node lock");
        if let Err(err) = authorize_request(&g, AuthOperation::Write, &auth_token, peer_leaf) {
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
        if let Err(err) = g.txn.validate_request(&req, MAX_RAFT_TXN_OPS) {
            return WireResponse::Txn {
                ok: false,
                status: None,
                leader_hint: g.raft.leader_hint,
                error: Some(err.to_string()),
            };
        }
        // Fast idempotency check for previously recorded request IDs (committed or expired).
        match g
            .txn
            .check_existing_outcome(&req.request_id, &req.payload_hash, SystemClock.now_ms())
        {
            Ok(Some(status)) => {
                return WireResponse::Txn {
                    ok: true,
                    status: Some(status),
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
            Ok(None) => {}
        }

        let cmd = match encode_replicated_batch(&req, SystemClock.now_ms()) {
            Ok(b) => b,
            Err(e) => {
                return WireResponse::Txn {
                    ok: false,
                    status: None,
                    leader_hint: g.raft.leader_hint,
                    error: Some(e),
                };
            }
        };
        let p_term = g.raft.current_term();
        match g.raft.propose(cmd) {
            Ok((idx, actions)) => {
                g.waiting_proposals.insert(idx, (p_term, req_id.clone()));
                (idx, p_term, process_actions(&mut g, actions, cv))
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
    dispatch_outbound(peer_pool, outbound);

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
                Ok(status) => {
                    if matches!(status, RequestStatus::Committed { .. }) {
                        g.op_metrics
                            .record_write_commit(t_start.elapsed().as_millis() as u64);
                    }
                    WireResponse::Txn {
                        ok: true,
                        status: Some(status),
                        leader_hint: g.raft.leader_hint,
                        error: None,
                    }
                }
                Err(err) => WireResponse::Txn {
                    ok: false,
                    status: None,
                    leader_hint: g.raft.leader_hint,
                    error: Some(err),
                },
            };
        }
        if !g.raft.is_leader() || g.raft.current_term() != proposed_term {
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

fn has_duplicate_keys(entries: &[(Vec<u8>, Vec<u8>)]) -> bool {
    let mut seen = std::collections::HashSet::with_capacity(entries.len());
    for (k, _) in entries {
        if !seen.insert(k.as_slice()) {
            return true;
        }
    }
    false
}

fn handle_linearizable_snapshot_export(
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: &PeerPool,
    auth_token: Option<String>,
    peer_leaf: Option<&rustls::pki_types::CertificateDer<'_>>,
) -> WireResponse {
    let captured = with_read_barrier(
        shared,
        peer_pool,
        WIRE_PROTOCOL_VERSION,
        AuthOperation::Admin,
        auth_token,
        peer_leaf,
        |g| {
            g.txn
                .engine()
                .capture_immutable_snapshot_view()
                .map_err(|e| e.to_string())
        },
    );
    let (view, _) = match captured {
        Ok(v) => v,
        Err((_hint, err)) => {
            return WireResponse::SnapshotExport {
                ok: false,
                entries: Vec::new(),
                digest: String::new(),
                error: Some(err),
            };
        }
    };

    let mut pairs = Vec::new();
    let mut exceeded = false;
    if let Err(e) = view.stream_entries(2048, |chunk| {
        for (k, v) in chunk {
            if k.starts_with(b"u:") || k.starts_with(b"o:") {
                if pairs.len() >= MAX_SCAN_LIMIT {
                    exceeded = true;
                    return Err(EngineError::InvalidInput(format!(
                        "snapshot exceeds MAX_SCAN_LIMIT ({MAX_SCAN_LIMIT}); use SnapshotExportStream"
                    )));
                }
                pairs.push((k.clone(), v.clone()));
            }
        }
        Ok(())
    }) {
        return WireResponse::SnapshotExport {
            ok: false,
            entries: Vec::new(),
            digest: String::new(),
            error: Some(e.to_string()),
        };
    }
    if exceeded {
        return WireResponse::SnapshotExport {
            ok: false,
            entries: Vec::new(),
            digest: String::new(),
            error: Some(format!(
                "snapshot exceeds MAX_SCAN_LIMIT ({MAX_SCAN_LIMIT}); use SnapshotExportStream"
            )),
        };
    }
    let digest = snapshot_digest(&pairs);
    WireResponse::SnapshotExport {
        ok: true,
        entries: pairs,
        digest,
        error: None,
    }
}

fn handle_linearizable_snapshot_export_stream(
    stream: &mut NodeStream,
    shared: &Arc<(Mutex<NodeShared>, Condvar)>,
    peer_pool: &PeerPool,
    auth_token: Option<String>,
    peer_leaf: Option<&rustls::pki_types::CertificateDer<'_>>,
    chunk_entries: usize,
) -> WireResponse {
    let barrier = with_read_barrier(
        shared,
        peer_pool,
        WIRE_PROTOCOL_VERSION,
        AuthOperation::Admin,
        auth_token,
        peer_leaf,
        |g| {
            let view = g
                .txn
                .engine()
                .capture_immutable_snapshot_view()
                .map_err(|e| e.to_string())?;
            Ok((
                view,
                g.cfg.cluster_id.clone(),
                g.cfg.node_id,
                g.raft.current_term(),
                g.raft.commit_index,
            ))
        },
    );
    let ((view, cluster_id, leader_node_id, raft_term, read_index), _) = match barrier {
        Ok(v) => v,
        Err((_hint, err)) => {
            return WireResponse::SnapshotExportChunk {
                ok: false,
                chunk_seq: 0,
                entries: Vec::new(),
                manifest: None,
                done: true,
                error: Some(err),
            };
        }
    };

    let chunk_cap = chunk_entries.clamp(1, 2048);
    let mut seq = 0u64;
    let mut entry_count = 0u64;
    let mut crc = 0u32;
    let mut hasher = Sha256Hasher::new();

    let mut cur_chunk: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(chunk_cap);
    let mut cur_bytes = 0usize;
    let max_chunk_payload_bytes = 1024 * 1024; // stay safely under 8 MiB MAX_FRAME_BYTES

    let stream_res = view.stream_entries(chunk_cap, |batch| {
        for (k, v) in batch {
            if !(k.starts_with(b"u:") || k.starts_with(b"o:")) {
                continue;
            }
            let klen_b = (k.len() as u32).to_le_bytes();
            let vlen_b = (v.len() as u32).to_le_bytes();
            crc = crc32c::crc32c_append(crc, &klen_b);
            crc = crc32c::crc32c_append(crc, k);
            crc = crc32c::crc32c_append(crc, &vlen_b);
            crc = crc32c::crc32c_append(crc, v);

            hasher.update(&klen_b);
            hasher.update(k);
            hasher.update(&vlen_b);
            hasher.update(v);
            entry_count += 1;

            let item_bytes = k.len() + v.len() + 32;
            if !cur_chunk.is_empty()
                && (cur_chunk.len() >= chunk_cap
                    || cur_bytes + item_bytes > max_chunk_payload_bytes)
            {
                let out_entries = std::mem::replace(&mut cur_chunk, Vec::with_capacity(chunk_cap));
                cur_bytes = 0;
                seq += 1;
                let frame = WireResponse::SnapshotExportChunk {
                    ok: true,
                    chunk_seq: seq,
                    entries: out_entries,
                    manifest: None,
                    done: false,
                    error: None,
                };
                write_frame(stream, &frame).map_err(|source| EngineError::Io {
                    op: "write streaming export chunk",
                    source,
                })?;
            }
            cur_bytes += item_bytes;
            cur_chunk.push((k.clone(), v.clone()));
        }
        Ok(())
    });

    if let Err(e) = stream_res {
        return WireResponse::SnapshotExportChunk {
            ok: false,
            chunk_seq: seq,
            entries: Vec::new(),
            manifest: None,
            done: true,
            error: Some(e.to_string()),
        };
    }

    if !cur_chunk.is_empty() {
        seq += 1;
        let frame = WireResponse::SnapshotExportChunk {
            ok: true,
            chunk_seq: seq,
            entries: cur_chunk,
            manifest: None,
            done: false,
            error: None,
        };
        if let Err(e) = write_frame(stream, &frame) {
            return WireResponse::SnapshotExportChunk {
                ok: false,
                chunk_seq: seq,
                entries: Vec::new(),
                manifest: None,
                done: true,
                error: Some(e.to_string()),
            };
        }
    }

    let manifest = ExportManifest {
        cluster_id,
        leader_node_id,
        raft_term,
        read_index,
        entry_count,
        sha256_digest: hasher.finalize_hex(),
        crc32c_digest: format!("{crc:08x}:{entry_count}"),
    };
    WireResponse::SnapshotExportChunk {
        ok: true,
        chunk_seq: seq + 1,
        entries: Vec::new(),
        manifest: Some(manifest),
        done: true,
        error: None,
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
