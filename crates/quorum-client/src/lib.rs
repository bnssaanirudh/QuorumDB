#![forbid(unsafe_code)]
//! Dedicated safe-Rust distributed QuorumDB client crate (`Track O03`), separated from local LSM disk storage.

pub mod command;
pub mod diagnostics;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use quorum_core::raft::{LogIndex, NodeId, Role, Term};
use quorum_core::txn::{PayloadHash, RequestId, RequestStatus};
use quorum_core::types::WriteOp;
use quorum_server::protocol::{
    read_frame, write_frame, ExportManifest, WireRequest, WireResponse, WIRE_PROTOCOL_VERSION,
};
use quorum_server::security::{load_certs, load_private_key};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};

pub type ExportStreamPayload = (ExportManifest, Vec<(Vec<u8>, Vec<u8>)>);
pub type ScanPagePayload = (Vec<(Vec<u8>, Vec<u8>)>, bool, Option<NodeId>);
pub type GatewayRpcError = ClientError;

#[derive(Debug, Clone)]
pub struct NodeTarget {
    pub rpc_addr: String,
    pub metrics_addr: Option<String>,
}

impl NodeTarget {
    pub fn new(rpc_addr: impl Into<String>) -> Self {
        Self {
            rpc_addr: rpc_addr.into(),
            metrics_addr: None,
        }
    }
}

#[derive(Clone)]
pub struct UpstreamTlsConfig {
    pub ca_cert: PathBuf,
    pub client_cert: Option<PathBuf>,
    pub client_key: Option<PathBuf>,
    pub server_name_override: Option<String>,
}

#[derive(Debug)]
pub enum ClientError {
    Auth(String),
    BadRequest(String),
    Unavailable(String),
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::Auth(s) | ClientError::BadRequest(s) | ClientError::Unavailable(s) => {
                f.write_str(s)
            }
        }
    }
}

impl std::error::Error for ClientError {}

#[derive(Debug, Clone, serde::Serialize)]
pub struct NodeStatusSnapshot {
    pub endpoint: String,
    pub connected: bool,
    pub node_id: Option<NodeId>,
    pub role: Option<Role>,
    pub term: Option<Term>,
    pub commit_index: Option<LogIndex>,
    pub last_applied: Option<LogIndex>,
    pub leader_hint: Option<NodeId>,
    pub wal_bytes: Option<u64>,
    pub sstable_count: Option<usize>,
    pub metrics: Option<HashMap<String, u64>>,
    pub error: Option<String>,
}

pub struct ClusterClient {
    targets: Vec<NodeTarget>,
    preferred_idx: Mutex<Option<usize>>,
    tls_cfg: Option<Arc<ClientConfig>>,
    tls_server_name_override: Option<String>,
    timeout: Duration,
}

impl ClusterClient {
    pub fn new(
        targets: Vec<NodeTarget>,
        tls: Option<UpstreamTlsConfig>,
        timeout: Duration,
    ) -> Result<Self, String> {
        if targets.is_empty() {
            return Err("at least one upstream node target is required".to_string());
        }
        let (tls_cfg, server_override) = build_tls_client_config(tls)?;
        Ok(Self {
            targets,
            preferred_idx: Mutex::new(None),
            tls_cfg,
            tls_server_name_override: server_override,
            timeout,
        })
    }

    pub fn targets(&self) -> &[NodeTarget] {
        &self.targets
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    pub(crate) fn tls_config(&self) -> Option<Arc<ClientConfig>> {
        self.tls_cfg.clone()
    }

    pub(crate) fn connect_rpc(&self, raw_addr: &str) -> Result<UpstreamStream, String> {
        connect_raw_rpc(
            raw_addr,
            self.tls_cfg.as_ref(),
            self.tls_server_name_override.as_deref(),
            self.timeout,
        )
    }

    pub fn rpc_one(&self, raw_addr: &str, req: &WireRequest) -> Result<WireResponse, String> {
        let mut s = self.connect_rpc(raw_addr)?;
        write_frame(&mut s, req).map_err(|e| format!("write {raw_addr}: {e}"))?;
        read_frame(&mut s).map_err(|e| format!("read {raw_addr}: {e}"))
    }

    fn ordered_indices(&self) -> Vec<usize> {
        let pref = *self.preferred_idx.lock().expect("pref lock");
        let mut out = Vec::with_capacity(self.targets.len());
        if let Some(p) = pref {
            if p < self.targets.len() {
                out.push(p);
            }
        }
        for i in 0..self.targets.len() {
            if Some(i) != pref {
                out.push(i);
            }
        }
        out
    }

    pub fn rpc_leader(&self, req: &WireRequest) -> Result<WireResponse, ClientError> {
        let mut last_err = "no reachable upstream nodes".to_string();
        for attempt in 0..4 {
            for idx in self.ordered_indices() {
                let target = &self.targets[idx];
                match self.rpc_one(&target.rpc_addr, req) {
                    Ok(resp) => {
                        if let Some(err_str) = response_error(&resp) {
                            let lower = err_str.to_ascii_lowercase();
                            if lower.contains("unauthorized") || lower.contains("forbidden") {
                                return Err(ClientError::Auth(err_str.to_string()));
                            }
                            if matches!(
                                lower.as_str(),
                                "not_leader"
                                    | "quorum unavailable"
                                    | "quorum_timeout"
                                    | "commit_timeout"
                            ) {
                                *self.preferred_idx.lock().expect("pref lock") = None;
                                last_err = err_str.to_string();
                                continue;
                            }
                            return Err(ClientError::BadRequest(err_str.to_string()));
                        }
                        *self.preferred_idx.lock().expect("pref lock") = Some(idx);
                        return Ok(resp);
                    }
                    Err(e) => {
                        *self.preferred_idx.lock().expect("pref lock") = None;
                        last_err = e;
                    }
                }
            }
            if attempt < 3 {
                std::thread::sleep(Duration::from_millis(80));
            }
        }
        Err(ClientError::Unavailable(last_err))
    }

    pub fn who_am_i(
        &self,
        auth_token: Option<&str>,
    ) -> Result<(String, Option<String>), ClientError> {
        let req = WireRequest::WhoAmI {
            protocol_version: WIRE_PROTOCOL_VERSION,
            auth_token: auth_token.map(str::to_string),
        };
        let mut last_err = "no reachable upstream nodes".to_string();
        for idx in self.ordered_indices() {
            let target = &self.targets[idx];
            match self.rpc_one(&target.rpc_addr, &req) {
                Ok(WireResponse::WhoAmI {
                    ok: true,
                    role: Some(role),
                    cluster_id,
                    ..
                }) => return Ok((role, cluster_id)),
                Ok(WireResponse::WhoAmI {
                    ok: false, error, ..
                }) => {
                    let msg = error.unwrap_or_else(|| "unauthorized".to_string());
                    let lower = msg.to_ascii_lowercase();
                    if lower.contains("unauthorized") || lower.contains("forbidden") {
                        return Err(ClientError::Auth(msg));
                    }
                    return Err(ClientError::BadRequest(msg));
                }
                Ok(other) => last_err = format!("unexpected WhoAmI response: {other:?}"),
                Err(e) => last_err = e,
            }
        }
        Err(ClientError::Unavailable(last_err))
    }

    pub fn list_namespaces(
        &self,
        max_scan: usize,
        auth_token: Option<&str>,
    ) -> Result<(Vec<String>, bool), ClientError> {
        let req = WireRequest::ListNamespaces {
            protocol_version: WIRE_PROTOCOL_VERSION,
            max_scan,
            auth_token: auth_token.map(str::to_string),
        };
        match self.rpc_leader(&req)? {
            WireResponse::Namespaces {
                ok: true,
                namespaces,
                truncated,
                ..
            } => Ok((namespaces, truncated)),
            other => Err(ClientError::Unavailable(format!(
                "unexpected namespaces response: {other:?}"
            ))),
        }
    }

    pub fn get(
        &self,
        namespace: &str,
        key: &[u8],
        auth_token: Option<&str>,
    ) -> Result<(Option<Vec<u8>>, Option<NodeId>), ClientError> {
        let req = WireRequest::Get {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: namespace.to_string(),
            key: key.to_vec(),
            auth_token: auth_token.map(str::to_string),
        };
        match self.rpc_leader(&req)? {
            WireResponse::Get {
                ok: true,
                value,
                leader_hint,
                ..
            } => Ok((value, leader_hint)),
            other => Err(ClientError::Unavailable(format!(
                "unexpected get response: {other:?}"
            ))),
        }
    }

    pub fn scan(
        &self,
        namespace: &str,
        prefix: Vec<u8>,
        start_after: Option<Vec<u8>>,
        limit: usize,
        auth_token: Option<&str>,
    ) -> Result<ScanPagePayload, ClientError> {
        let req = WireRequest::Scan {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: namespace.to_string(),
            prefix,
            start_after,
            limit,
            auth_token: auth_token.map(str::to_string),
        };
        match self.rpc_leader(&req)? {
            WireResponse::Scan {
                ok: true,
                entries,
                has_more,
                leader_hint,
                ..
            } => Ok((entries, has_more, leader_hint)),
            other => Err(ClientError::Unavailable(format!(
                "unexpected scan response: {other:?}"
            ))),
        }
    }

    pub fn resolve_txn(
        &self,
        request_id: &str,
        payload_hash: &str,
        auth_token: Option<&str>,
    ) -> Result<(Option<RequestStatus>, Option<NodeId>), ClientError> {
        let req = WireRequest::TxnStatus {
            protocol_version: WIRE_PROTOCOL_VERSION,
            request_id: RequestId(request_id.to_string()),
            payload_hash: PayloadHash(payload_hash.to_string()),
            auth_token: auth_token.map(str::to_string),
        };
        match self.rpc_leader(&req)? {
            WireResponse::Txn {
                ok: true,
                status,
                leader_hint,
                ..
            } => Ok((status, leader_hint)),
            other => Err(ClientError::Unavailable(format!(
                "unexpected txn response: {other:?}"
            ))),
        }
    }

    pub fn cluster_status(&self, auth_token: Option<&str>) -> Vec<NodeStatusSnapshot> {
        let mut out = Vec::with_capacity(self.targets.len());
        for t in &self.targets {
            let req = WireRequest::ClusterStatus {
                auth_token: auth_token.map(str::to_string),
            };
            let metrics = t
                .metrics_addr
                .as_deref()
                .and_then(|ma| scrape_http_metrics(ma, auth_token, self.timeout));
            match self.rpc_one(&t.rpc_addr, &req) {
                Ok(WireResponse::ClusterStatus {
                    node_id,
                    role,
                    term,
                    commit_index,
                    last_applied,
                    leader_hint,
                    wal_bytes,
                    sstable_count,
                }) => out.push(NodeStatusSnapshot {
                    endpoint: t.rpc_addr.clone(),
                    connected: true,
                    node_id: Some(node_id),
                    role: Some(role),
                    term: Some(term),
                    commit_index: Some(commit_index),
                    last_applied: Some(last_applied),
                    leader_hint,
                    wal_bytes: Some(wal_bytes),
                    sstable_count: Some(sstable_count),
                    metrics,
                    error: None,
                }),
                Ok(WireResponse::Simple { error, .. }) => out.push(NodeStatusSnapshot {
                    endpoint: t.rpc_addr.clone(),
                    connected: false,
                    node_id: None,
                    role: None,
                    term: None,
                    commit_index: None,
                    last_applied: None,
                    leader_hint: None,
                    wal_bytes: None,
                    sstable_count: None,
                    metrics,
                    error,
                }),
                Ok(other) => out.push(NodeStatusSnapshot {
                    endpoint: t.rpc_addr.clone(),
                    connected: false,
                    node_id: None,
                    role: None,
                    term: None,
                    commit_index: None,
                    last_applied: None,
                    leader_hint: None,
                    wal_bytes: None,
                    sstable_count: None,
                    metrics,
                    error: Some(format!("unexpected response: {other:?}")),
                }),
                Err(e) => out.push(NodeStatusSnapshot {
                    endpoint: t.rpc_addr.clone(),
                    connected: false,
                    node_id: None,
                    role: None,
                    term: None,
                    commit_index: None,
                    last_applied: None,
                    leader_hint: None,
                    wal_bytes: None,
                    sstable_count: None,
                    metrics,
                    error: Some(e),
                }),
            }
        }
        out
    }

    pub fn snapshot_export_stream(
        &self,
        auth_token: Option<&str>,
    ) -> Result<ExportStreamPayload, ClientError> {
        let mut last_err = "no leader reachable".to_string();
        for idx in self.ordered_indices() {
            let target = &self.targets[idx];
            let mut s = match self.connect_rpc(&target.rpc_addr) {
                Ok(s) => s,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            let req = WireRequest::SnapshotExportStream {
                auth_token: auth_token.map(str::to_string),
                chunk_entries: Some(128),
            };
            if let Err(e) = write_frame(&mut s, &req) {
                last_err = e.to_string();
                continue;
            }
            let mut entries = Vec::new();
            loop {
                match read_frame::<_, WireResponse>(&mut s) {
                    Ok(WireResponse::SnapshotExportChunk {
                        ok: true,
                        entries: chunk,
                        manifest,
                        done,
                        ..
                    }) => {
                        entries.extend(chunk);
                        if done {
                            *self.preferred_idx.lock().expect("pref lock") = Some(idx);
                            let m = manifest.ok_or_else(|| {
                                ClientError::Unavailable("missing ExportManifest".to_string())
                            })?;
                            return Ok((m, entries));
                        }
                    }
                    Ok(WireResponse::SnapshotExportChunk {
                        ok: false, error, ..
                    })
                    | Ok(WireResponse::Simple {
                        ok: false, error, ..
                    }) => {
                        let msg = error.unwrap_or_else(|| "export failed".to_string());
                        let lower = msg.to_ascii_lowercase();
                        if lower.contains("unauthorized") || lower.contains("forbidden") {
                            return Err(ClientError::Auth(msg));
                        }
                        last_err = msg;
                        break;
                    }
                    Ok(other) => {
                        last_err = format!("unexpected export response: {other:?}");
                        break;
                    }
                    Err(e) => {
                        last_err = e.to_string();
                        break;
                    }
                }
            }
        }
        Err(ClientError::Unavailable(last_err))
    }

    pub fn batch_commit(
        &self,
        namespace: &str,
        request_id: Option<String>,
        ops: Vec<WriteOp>,
        auth_token: Option<&str>,
    ) -> Result<(String, String, RequestStatus), ClientError> {
        let rid = request_id.unwrap_or_else(gen_request_id);
        let phash = PayloadHash::compute_for_ops(namespace, &ops)
            .map_err(|e| ClientError::BadRequest(e.to_string()))?;
        let req = WireRequest::BatchCommit {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: namespace.to_string(),
            request_id: RequestId(rid.clone()),
            payload_hash: phash.clone(),
            operations: ops,
            auth_token: auth_token.map(str::to_string),
        };
        match self.rpc_leader(&req)? {
            WireResponse::Txn {
                ok: true,
                status: Some(st),
                ..
            } => Ok((rid, phash.0, st)),
            other => Err(ClientError::Unavailable(format!(
                "unexpected commit response: {other:?}"
            ))),
        }
    }
}

pub(crate) fn build_tls_client_config(
    tls: Option<UpstreamTlsConfig>,
) -> Result<(Option<Arc<ClientConfig>>, Option<String>), String> {
    match tls {
        None => Ok((None, None)),
        Some(t) => {
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let mut roots = RootCertStore::empty();
            for cert in load_certs(&t.ca_cert)? {
                roots
                    .add(cert)
                    .map_err(|e| format!("invalid upstream CA cert: {e}"))?;
            }
            let builder = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| format!("tls versions: {e}"))?
                .with_root_certificates(roots);
            let cfg = match (t.client_cert, t.client_key) {
                (Some(cp), Some(kp)) => builder
                    .with_client_auth_cert(load_certs(&cp)?, load_private_key(&kp)?)
                    .map_err(|e| format!("client mTLS cert: {e}"))?,
                (None, None) => builder.with_no_client_auth(),
                _ => {
                    return Err("upstream mTLS requires both tls_cert and tls_key".to_string());
                }
            };
            Ok((Some(Arc::new(cfg)), t.server_name_override))
        }
    }
}

pub(crate) fn connect_raw_rpc(
    raw_addr: &str,
    tls_cfg: Option<&Arc<ClientConfig>>,
    tls_server_name_override: Option<&str>,
    timeout: Duration,
) -> Result<UpstreamStream, String> {
    let sock_addr: SocketAddr = raw_addr
        .to_socket_addrs()
        .map_err(|e| format!("resolve {raw_addr}: {e}"))?
        .next()
        .ok_or_else(|| format!("no address for {raw_addr}"))?;
    connect_raw_rpc_addr(
        sock_addr,
        raw_addr,
        tls_cfg,
        tls_server_name_override,
        timeout,
    )
}

pub(crate) fn connect_raw_rpc_addr(
    sock_addr: SocketAddr,
    raw_addr: &str,
    tls_cfg: Option<&Arc<ClientConfig>>,
    tls_server_name_override: Option<&str>,
    timeout: Duration,
) -> Result<UpstreamStream, String> {
    let stream = TcpStream::connect_timeout(&sock_addr, timeout)
        .map_err(|e| format!("connect {raw_addr}: {e}"))?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    let _ = stream.set_nodelay(true);

    let Some(cfg) = tls_cfg else {
        return Ok(UpstreamStream::Plain(stream));
    };
    let host_part = tls_server_name_override
        .map(str::to_string)
        .unwrap_or_else(|| {
            raw_addr
                .rsplit_once(':')
                .map_or(raw_addr, |(h, _)| h)
                .to_string()
        });
    let sname = ServerName::try_from(host_part.clone())
        .map_err(|_| format!("invalid TLS server name '{host_part}'"))?;
    let conn = ClientConnection::new(Arc::clone(cfg), sname)
        .map_err(|e| format!("tls client init: {e}"))?;
    Ok(UpstreamStream::Tls(Box::new(StreamOwned::new(
        conn, stream,
    ))))
}

pub fn gen_request_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("gw-{nanos:x}-{seq}")
}

fn response_error(resp: &WireResponse) -> Option<&str> {
    match resp {
        WireResponse::Get {
            ok: false, error, ..
        }
        | WireResponse::Scan {
            ok: false, error, ..
        }
        | WireResponse::Txn {
            ok: false, error, ..
        }
        | WireResponse::SnapshotExport {
            ok: false, error, ..
        }
        | WireResponse::SnapshotExportChunk {
            ok: false, error, ..
        }
        | WireResponse::WhoAmI {
            ok: false, error, ..
        }
        | WireResponse::Namespaces {
            ok: false, error, ..
        }
        | WireResponse::Simple { ok: false, error } => error.as_deref().or(Some("rejected")),
        _ => None,
    }
}

fn scrape_http_metrics(
    addr: &str,
    auth_token: Option<&str>,
    timeout: Duration,
) -> Option<HashMap<String, u64>> {
    let sock_addr = addr.to_socket_addrs().ok()?.next()?;
    let mut s = TcpStream::connect_timeout(&sock_addr, timeout).ok()?;
    let _ = s.set_read_timeout(Some(timeout));
    let _ = s.set_write_timeout(Some(timeout));
    let req = match auth_token {
        Some(t) => format!(
            "GET /metrics HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {t}\r\nConnection: close\r\n\r\n"
        ),
        None => "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".to_string(),
    };
    s.write_all(req.as_bytes()).ok()?;
    let mut raw = String::new();
    let _ = s.read_to_string(&mut raw);
    let (head, body) = raw.split_once("\r\n\r\n")?;
    if !head.starts_with("HTTP/1.1 200") {
        return None;
    }
    let mut map = HashMap::new();
    for line in body.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        if let (Some(k), Some(v)) = (parts.next(), parts.next()) {
            if let Ok(val) = v.parse::<u64>() {
                map.insert(k.to_string(), val);
            }
        }
    }
    Some(map)
}

pub(crate) enum UpstreamStream {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl Read for UpstreamStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            UpstreamStream::Plain(s) => s.read(buf),
            UpstreamStream::Tls(s) => s.read(buf),
        }
    }
}

impl Write for UpstreamStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            UpstreamStream::Plain(s) => s.write(buf),
            UpstreamStream::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            UpstreamStream::Plain(s) => s.flush(),
            UpstreamStream::Tls(s) => s.flush(),
        }
    }
}
