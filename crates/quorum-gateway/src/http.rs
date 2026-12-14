//! Axum HTTP/1.1 & SSE REST Gateway, Session Auth + CSRF, SSRF Diagnostics, and Studio Host.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use quorum_client::command::execute_native_command;
use quorum_client::diagnostics::run_diagnostics;
use quorum_client::{ClientError, ClusterClient, UpstreamTlsConfig};
use quorum_core::raft::Role;
use quorum_core::types::WriteOp;
use ring::rand::{SecureRandom, SystemRandom};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::oneshot;
use tower_http::cors::{Any, CorsLayer};

const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const SESSION_TTL_SECS: u64 = 8 * 3600;
const MAX_SESSIONS: usize = 4096;
const MAX_AUDIT_EVENTS: usize = 500;
const MAX_SSE_STREAMS: usize = 64;
const MAX_RATE_BUCKETS: usize = 10_000;
const RATE_LIMIT_PER_SEC: u32 = 600;

#[derive(Clone)]
pub struct GatewayConfig {
    pub listen_addr: SocketAddr,
    pub studio_dir: Option<PathBuf>,
    pub web_dir: Option<PathBuf>,
    pub artifacts_dir: Option<PathBuf>,
    pub upstream_tls: Option<UpstreamTlsConfig>,
    pub cors_origin: Option<String>,
}

impl GatewayConfig {
    pub fn simple(
        listen_addr: SocketAddr,
        studio_dir: Option<PathBuf>,
        cors_origin: Option<String>,
    ) -> Self {
        Self {
            listen_addr,
            studio_dir,
            web_dir: None,
            artifacts_dir: None,
            upstream_tls: None,
            cors_origin,
        }
    }
}

#[derive(Clone)]
struct SessionRecord {
    token: String,
    role: String,
    csrf_token: String,
    expires_at_ms: u64,
}

#[derive(Clone, serde::Serialize)]
struct AuditEvent {
    ts_ms: u64,
    correlation_id: String,
    action: String,
    actor_role: String,
    outcome: String,
    detail: String,
}

struct RateBucket {
    window_start_sec: u64,
    count: u32,
}

#[derive(Clone)]
struct AppState {
    client: Arc<ClusterClient>,
    upstream_tls: Option<UpstreamTlsConfig>,
    studio_root: Option<PathBuf>,
    web_root: Option<PathBuf>,
    artifacts_root: Option<PathBuf>,
    sessions: Arc<RwLock<HashMap<String, SessionRecord>>>,
    audit_log: Arc<RwLock<VecDeque<AuditEvent>>>,
    rate_limits: Arc<RwLock<HashMap<IpAddr, RateBucket>>>,
    active_sse_streams: Arc<AtomicUsize>,
    rng: Arc<SystemRandom>,
}

pub struct GatewayHandle {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handle: Option<std::thread::JoinHandle<()>>,
}

impl GatewayHandle {
    pub fn listen_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(jh) = self.join_handle.take() {
            let _ = jh.join();
        }
    }
}

impl Drop for GatewayHandle {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(jh) = self.join_handle.take() {
            let _ = jh.join();
        }
    }
}

pub fn start_gateway(
    cfg: GatewayConfig,
    client: Arc<ClusterClient>,
) -> Result<GatewayHandle, String> {
    let std_listener = TcpListener::bind(cfg.listen_addr).map_err(|e| e.to_string())?;
    std_listener
        .set_nonblocking(true)
        .map_err(|e| e.to_string())?;
    let actual_addr = std_listener.local_addr().map_err(|e| e.to_string())?;

    let state = AppState {
        client,
        upstream_tls: cfg.upstream_tls,
        studio_root: cfg.studio_dir.and_then(|p| std::fs::canonicalize(p).ok()),
        web_root: cfg.web_dir.and_then(|p| std::fs::canonicalize(p).ok()),
        artifacts_root: cfg
            .artifacts_dir
            .and_then(|p| std::fs::canonicalize(p).ok()),
        sessions: Arc::new(RwLock::new(HashMap::new())),
        audit_log: Arc::new(RwLock::new(VecDeque::with_capacity(MAX_AUDIT_EVENTS))),
        rate_limits: Arc::new(RwLock::new(HashMap::new())),
        active_sse_streams: Arc::new(AtomicUsize::new(0)),
        rng: Arc::new(SystemRandom::new()),
    };

    let mut cors = CorsLayer::new()
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::HeaderName::from_static("idempotency-key"),
            header::HeaderName::from_static("x-quorum-token"),
            header::HeaderName::from_static("x-csrf-token"),
        ]);
    if let Some(ref orig) = cfg.cors_origin {
        if orig == "*" {
            cors = cors.allow_origin(Any);
        } else if let Ok(hv) = HeaderValue::from_str(orig) {
            cors = cors.allow_origin(hv).allow_credentials(true);
        }
    }

    let app = Router::new()
        .route("/v1/health", get(handle_health))
        .route("/v1/auth/session", post(handle_login).delete(handle_logout))
        .route("/v1/auth/me", get(handle_auth_me))
        .route("/v1/connections/diagnose", post(handle_diagnose))
        .route("/v1/clusters", get(handle_clusters_list))
        .route("/v1/clusters/default/status", get(handle_cluster_status))
        .route("/v1/clusters/default/nodes", get(handle_cluster_status))
        .route("/v1/clusters/default/metrics", get(handle_cluster_status))
        .route("/v1/cluster/status", get(handle_cluster_status))
        .route("/v1/cluster/metrics", get(handle_cluster_status))
        .route("/v1/events/stream", get(handle_events_sse))
        .route("/v1/namespaces", get(handle_namespaces))
        .route("/v1/records/get", post(handle_records_get))
        .route("/v1/records/put", post(handle_records_put))
        .route("/v1/records/delete", post(handle_records_delete))
        .route("/v1/records/scan", post(handle_records_scan))
        .route("/v1/transactions/batch", post(handle_transactions_batch))
        .route("/v1/requests/resolve", get(handle_requests_resolve))
        .route("/v1/command", post(handle_command))
        .route("/v1/kv/{ns}", get(handle_kv_scan))
        .route("/v1/kv/{ns}/batch", post(handle_kv_batch))
        .route(
            "/v1/kv/{ns}/{key}",
            get(handle_kv_get)
                .put(handle_kv_put)
                .delete(handle_kv_delete),
        )
        .route("/v1/txn/{id}", get(handle_txn_resolve))
        .route("/v1/snapshots", get(handle_snapshots_info))
        .route("/v1/snapshots/export", post(handle_snapshot_export))
        .route("/v1/storage/forensics", get(handle_storage_forensics))
        .route("/v1/audit", get(handle_audit))
        .route("/v1/evidence", get(handle_evidence))
        .route("/v1/openapi.json", get(handle_openapi))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            rate_limit_middleware,
        ))
        .route("/studio", get(handle_studio_index))
        .route("/studio/", get(handle_studio_index))
        .route("/studio/{*path}", get(handle_studio_asset))
        .route("/", get(handle_web_index))
        .route("/{*path}", get(handle_web_asset))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(cors)
        .with_state(state);

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let join_handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("tokio gateway runtime");
        rt.block_on(async move {
            let listener =
                tokio::net::TcpListener::from_std(std_listener).expect("tokio tcp listener");
            let svc = app.into_make_service_with_connect_info::<SocketAddr>();
            let _ = axum::serve(listener, svc)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await;
        });
    });

    Ok(GatewayHandle {
        addr: actual_addr,
        shutdown_tx: Some(shutdown_tx),
        join_handle: Some(join_handle),
    })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn next_corr_id() -> String {
    static SEQ: AtomicU64 = AtomicU64::new(1);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    format!("req-{:x}-{n}", now_ms())
}

fn random_hex_32(rng: &SystemRandom) -> String {
    let mut buf = [0u8; 32];
    let _ = rng.fill(&mut buf);
    let mut out = String::with_capacity(64);
    for b in buf {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

async fn rate_limit_middleware(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    req: Request<Body>,
    next: Next,
) -> Response {
    if req.uri().path().starts_with("/v1/") {
        if let Err(resp) = check_rate_limit(&st, peer) {
            return resp;
        }
    }
    next.run(req).await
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

async fn ensure_valid_caller_auth(
    st: &AppState,
    caller: &CallerAuth,
    corr: &str,
) -> Result<(String, Option<String>), Response> {
    let cli = Arc::clone(&st.client);
    let tok = caller.token.clone();
    match tokio::task::spawn_blocking(move || cli.who_am_i(tok.as_deref())).await {
        Ok(Ok(info)) => Ok(info),
        Ok(Err(err)) => Err(map_client_error(err, corr)),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string(), "request_correlation_id": corr })),
        )
            .into_response()),
    }
}

fn check_rate_limit(state: &AppState, peer: SocketAddr) -> Result<(), Response> {
    let now_sec = now_ms() / 1000;
    let mut map = state.rate_limits.write().expect("rate lock");
    if map.len() >= MAX_RATE_BUCKETS {
        map.retain(|_, v| v.window_start_sec == now_sec);
    }
    let bucket = map.entry(peer.ip()).or_insert(RateBucket {
        window_start_sec: now_sec,
        count: 0,
    });
    if bucket.window_start_sec != now_sec {
        bucket.window_start_sec = now_sec;
        bucket.count = 0;
    }
    bucket.count = bucket.count.saturating_add(1);
    if bucket.count > RATE_LIMIT_PER_SEC {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "ok": false, "error": "rate limit exceeded" })),
        )
            .into_response());
    }
    Ok(())
}

enum AuthMode {
    Bearer,
    Cookie,
    Anonymous,
}

struct CallerAuth {
    token: Option<String>,
    role: String,
    mode: AuthMode,
    csrf_token: Option<String>,
}

fn resolve_caller(
    state: &AppState,
    headers: &HeaderMap,
    is_mutation: bool,
) -> Result<CallerAuth, Response> {
    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(tok) = auth.strip_prefix("Bearer ") {
            let trimmed = tok.trim();
            if !trimmed.is_empty() {
                return Ok(CallerAuth {
                    token: Some(trimmed.to_string()),
                    role: "Bearer".to_string(),
                    mode: AuthMode::Bearer,
                    csrf_token: None,
                });
            }
        }
    }
    if let Some(tok) = headers.get("x-quorum-token").and_then(|v| v.to_str().ok()) {
        let trimmed = tok.trim();
        if !trimmed.is_empty() {
            return Ok(CallerAuth {
                token: Some(trimmed.to_string()),
                role: "Bearer".to_string(),
                mode: AuthMode::Bearer,
                csrf_token: None,
            });
        }
    }
    if let Some(cookie_hdr) = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()) {
        for part in cookie_hdr.split(';') {
            let trimmed = part.trim();
            if let Some(sid) = trimmed.strip_prefix("qdb_session=") {
                let mut map = state.sessions.write().expect("sessions lock");
                if let Some(rec) = map.get(sid).cloned() {
                    if rec.expires_at_ms > now_ms() {
                        if is_mutation {
                            let csrf_hdr = headers
                                .get("x-csrf-token")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            if !ct_eq(csrf_hdr.as_bytes(), rec.csrf_token.as_bytes()) {
                                return Err((
                                    StatusCode::FORBIDDEN,
                                    Json(json!({ "ok": false, "error": "invalid or missing X-CSRF-Token" })),
                                )
                                    .into_response());
                            }
                        }
                        return Ok(CallerAuth {
                            token: Some(rec.token),
                            role: rec.role,
                            mode: AuthMode::Cookie,
                            csrf_token: Some(rec.csrf_token),
                        });
                    }
                    map.remove(sid);
                }
            }
        }
    }

    Ok(CallerAuth {
        token: None,
        role: "Anonymous".to_string(),
        mode: AuthMode::Anonymous,
        csrf_token: None,
    })
}

fn push_audit(state: &AppState, corr: &str, action: &str, role: &str, outcome: &str, detail: &str) {
    let mut q = state.audit_log.write().expect("audit lock");
    if q.len() >= MAX_AUDIT_EVENTS {
        q.pop_back();
    }
    q.push_front(AuditEvent {
        ts_ms: now_ms(),
        correlation_id: corr.to_string(),
        action: action.to_string(),
        actor_role: role.to_string(),
        outcome: outcome.to_string(),
        detail: detail.to_string(),
    });
}

fn map_client_error(err: ClientError, corr: &str) -> Response {
    let (status, code) = match &err {
        ClientError::Auth(e) => {
            if e.to_ascii_lowercase().starts_with("forbidden") {
                (StatusCode::FORBIDDEN, "FORBIDDEN")
            } else {
                (StatusCode::UNAUTHORIZED, "UNAUTHORIZED")
            }
        }
        ClientError::BadRequest(_) => (StatusCode::BAD_REQUEST, "BAD_REQUEST"),
        ClientError::Unavailable(_) => (StatusCode::SERVICE_UNAVAILABLE, "UNAVAILABLE"),
    };
    (
        status,
        [(
            header::HeaderName::from_static("x-request-id"),
            HeaderValue::from_str(corr).unwrap_or_else(|_| HeaderValue::from_static("req")),
        )],
        Json(json!({
            "ok": false,
            "error": err.to_string(),
            "code": code,
            "request_correlation_id": corr,
        })),
    )
        .into_response()
}

fn json_ok(mut val: Value, corr: &str) -> Response {
    if let Some(obj) = val.as_object_mut() {
        obj.entry("request_correlation_id".to_string())
            .or_insert_with(|| Value::String(corr.to_string()));
    }
    (
        StatusCode::OK,
        [
            (
                header::HeaderName::from_static("x-request-id"),
                HeaderValue::from_str(corr).unwrap_or_else(|_| HeaderValue::from_static("req")),
            ),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
        ],
        Json(val),
    )
        .into_response()
}

#[derive(Deserialize)]
struct LoginReq {
    token: String,
}

async fn handle_login(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Json(body): Json<LoginReq>,
) -> Response {
    if let Err(r) = check_rate_limit(&st, peer) {
        return r;
    }
    let corr = next_corr_id();
    let tok = body.token.trim().to_string();
    let cli = Arc::clone(&st.client);
    let res = tokio::task::spawn_blocking(move || cli.who_am_i(Some(&tok))).await;
    match res {
        Ok(Ok((role, cluster_id))) => {
            let sid = random_hex_32(&st.rng);
            let csrf = random_hex_32(&st.rng);
            let expires = now_ms() + SESSION_TTL_SECS * 1000;
            {
                let mut map = st.sessions.write().expect("sessions lock");
                if map.len() >= MAX_SESSIONS {
                    let now = now_ms();
                    map.retain(|_, v| v.expires_at_ms > now);
                }
                if map.len() >= MAX_SESSIONS {
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({ "ok": false, "error": "active session capacity reached" })),
                    )
                        .into_response();
                }
                map.insert(
                    sid.clone(),
                    SessionRecord {
                        token: body.token.trim().to_string(),
                        role: role.clone(),
                        csrf_token: csrf.clone(),
                        expires_at_ms: expires,
                    },
                );
            }
            push_audit(
                &st,
                &corr,
                "auth.login",
                &role,
                "ok",
                "cookie session issued",
            );
            let cookie = format!(
                "qdb_session={sid}; HttpOnly; SameSite=Strict; Path=/; Max-Age={SESSION_TTL_SECS}"
            );
            let Ok(hv) = HeaderValue::from_str(&cookie) else {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "ok": false, "error": "invalid session cookie header" })),
                )
                    .into_response();
            };
            (
                StatusCode::OK,
                [(header::SET_COOKIE, hv)],
                Json(json!({
                    "ok": true,
                    "authenticated": true,
                    "role": role,
                    "cluster_id": cluster_id,
                    "auth_mode": "cookie",
                    "csrf_token": csrf,
                    "expires_at": expires,
                    "request_correlation_id": corr,
                })),
            )
                .into_response()
        }
        Ok(Err(err)) => {
            push_audit(
                &st,
                &corr,
                "auth.login",
                "Anonymous",
                "denied",
                &err.to_string(),
            );
            map_client_error(err, &corr)
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
            .into_response(),
    }
}

async fn handle_logout(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let corr = next_corr_id();
    let cookie_sids: Vec<String> = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .map(|h| {
            h.split(';')
                .filter_map(|p| p.trim().strip_prefix("qdb_session=").map(str::to_string))
                .collect()
        })
        .unwrap_or_default();

    if !cookie_sids.is_empty() {
        let csrf_hdr = headers
            .get("x-csrf-token")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let mut sessions = st.sessions.write().expect("sessions lock");
        let mut verified = false;
        for sid in &cookie_sids {
            if let Some(rec) = sessions.get(sid) {
                if rec.expires_at_ms > now_ms()
                    && ct_eq(csrf_hdr.as_bytes(), rec.csrf_token.as_bytes())
                {
                    verified = true;
                }
            }
        }
        if !verified {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "ok": false, "error": "invalid or missing X-CSRF-Token" })),
            )
                .into_response();
        }
        for sid in &cookie_sids {
            sessions.remove(sid);
        }
    } else if let Err(r) = resolve_caller(&st, &headers, true) {
        return r;
    }
    push_audit(
        &st,
        &corr,
        "auth.logout",
        "Session",
        "ok",
        "session cleared",
    );
    (
        StatusCode::OK,
        [(
            header::SET_COOKIE,
            HeaderValue::from_static("qdb_session=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0"),
        )],
        Json(json!({ "ok": true, "authenticated": false })),
    )
        .into_response()
}

async fn handle_auth_me(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let cli = Arc::clone(&st.client);
    let tok = caller.token.clone();
    let mode_str = match caller.mode {
        AuthMode::Cookie => "cookie",
        AuthMode::Bearer => "bearer",
        AuthMode::Anonymous => "unauthenticated",
    };
    match tokio::task::spawn_blocking(move || cli.who_am_i(tok.as_deref())).await {
        Ok(Ok((role, cluster_id))) => json_ok(
            json!({
                "ok": true,
                "authenticated": true,
                "role": role,
                "cluster_id": cluster_id,
                "auth_mode": mode_str,
                "csrf_token": caller.csrf_token,
                "cluster_reachable": true,
            }),
            &corr,
        ),
        Ok(Err(_)) => json_ok(
            json!({
                "ok": true,
                "authenticated": false,
                "role": "Anonymous",
                "auth_mode": "unauthenticated",
                "cluster_reachable": true,
            }),
            &corr,
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
            .into_response(),
    }
}

async fn handle_health(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    if ensure_valid_caller_auth(&st, &caller, &corr).await.is_err() {
        // Minimal liveness without exposing internal peer endpoints or errors to unauthenticated callers.
        return (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "status": "ok",
                "authenticated": false,
                "request_correlation_id": corr,
            })),
        )
            .into_response();
    }
    let cli = Arc::clone(&st.client);
    let nodes = tokio::task::spawn_blocking(move || cli.cluster_status(caller.token.as_deref()))
        .await
        .unwrap_or_default();
    let up = nodes.iter().filter(|n| n.connected).count();
    let leader_id = nodes
        .iter()
        .find(|n| n.role == Some(Role::Leader))
        .and_then(|n| n.node_id);
    let max_term = nodes.iter().filter_map(|n| n.term).max().unwrap_or(0);
    let status_str = if up > 0 && leader_id.is_some() {
        "ok"
    } else {
        "degraded"
    };
    let code = if up > 0 {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        code,
        Json(json!({
            "ok": up > 0,
            "status": status_str,
            "cluster_reachable": up > 0,
            "reachable_nodes": up,
            "configured_nodes": nodes.len(),
            "leader_id": leader_id,
            "term": max_term,
            "nodes": nodes,
            "request_correlation_id": corr,
        })),
    )
        .into_response()
}

fn build_cluster_status_json(cli: &ClusterClient, tok: Option<&str>) -> Value {
    let nodes = cli.cluster_status(tok);
    let up = nodes.iter().filter(|n| n.connected).count();
    let leader_id = nodes
        .iter()
        .find(|n| n.role == Some(Role::Leader))
        .and_then(|n| n.node_id);
    let max_term = nodes.iter().filter_map(|n| n.term).max().unwrap_or(0);
    let leader_commit = nodes
        .iter()
        .filter_map(|n| n.commit_index)
        .max()
        .unwrap_or(0);
    let enriched: Vec<Value> = nodes
        .into_iter()
        .map(|n| {
            let lag = n
                .last_applied
                .map(|a| leader_commit.saturating_sub(a))
                .unwrap_or(0);
            json!({
                "endpoint": n.endpoint,
                "connected": n.connected,
                "node_id": n.node_id,
                "role": n.role,
                "term": n.term,
                "commit_index": n.commit_index,
                "last_applied": n.last_applied,
                "replication_lag": lag,
                "leader_hint": n.leader_hint,
                "wal_bytes": n.wal_bytes,
                "sstable_count": n.sstable_count,
                "metrics": n.metrics,
                "error": n.error,
            })
        })
        .collect();
    let majority = enriched.len() / 2 + 1;
    json!({
        "ok": true,
        "leader_id": leader_id,
        "term": max_term,
        "sample_ts_ms": now_ms(),
        "quorum_available": !enriched.is_empty() && up >= majority && leader_id.is_some(),
        "reachable_nodes": up,
        "configured_nodes": enriched.len(),
        "nodes": enriched,
    })
}

async fn handle_clusters_list(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let cli = Arc::clone(&st.client);
    let payload = tokio::task::spawn_blocking(move || {
        build_cluster_status_json(&cli, caller.token.as_deref())
    })
    .await
    .unwrap_or_else(|_| json!({ "ok": false }));
    json_ok(
        json!({
            "ok": true,
            "clusters": [
                {
                    "id": "default",
                    "mode": "self_hosted",
                    "status": payload,
                }
            ]
        }),
        &corr,
    )
}

async fn handle_cluster_status(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = check_rate_limit(&st, peer) {
        return r;
    }
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let cli = Arc::clone(&st.client);
    let payload = tokio::task::spawn_blocking(move || {
        build_cluster_status_json(&cli, caller.token.as_deref())
    })
    .await
    .unwrap_or_else(|_| json!({ "ok": false }));
    json_ok(payload, &corr)
}

async fn handle_events_sse(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    if let Err(resp) = ensure_valid_caller_auth(&st, &caller, &corr).await {
        return resp;
    }
    let prev = st.active_sse_streams.fetch_add(1, Ordering::AcqRel);
    if prev >= MAX_SSE_STREAMS {
        st.active_sse_streams.fetch_sub(1, Ordering::AcqRel);
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "ok": false, "error": "too many active SSE telemetry streams", "request_correlation_id": corr })),
        )
            .into_response();
    }
    let stream = async_stream_telemetry(
        Arc::clone(&st.client),
        caller.token,
        Arc::clone(&st.active_sse_streams),
    );
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

fn async_stream_telemetry(
    cli: Arc<ClusterClient>,
    tok: Option<String>,
    counter: Arc<AtomicUsize>,
) -> impl futures_core::Stream<Item = Result<Event, Infallible>> {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(8);
    tokio::spawn(async move {
        loop {
            let cli_c = Arc::clone(&cli);
            let tok_c = tok.clone();
            let payload = tokio::task::spawn_blocking(move || {
                build_cluster_status_json(&cli_c, tok_c.as_deref())
            })
            .await
            .unwrap_or_else(|_| json!({ "ok": false, "nodes": [] }));
            let ev = Event::default()
                .event("telemetry")
                .data(payload.to_string());
            if tx.send(Ok(ev)).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    ReceiverStream { rx, counter }
}

struct ReceiverStream {
    rx: tokio::sync::mpsc::Receiver<Result<Event, Infallible>>,
    counter: Arc<AtomicUsize>,
}

impl Drop for ReceiverStream {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

impl futures_core::Stream for ReceiverStream {
    type Item = Result<Event, Infallible>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

#[derive(Deserialize)]
struct DiagnoseReq {
    #[serde(default)]
    endpoints: Vec<String>,
    timeout_ms: Option<u64>,
}

async fn handle_diagnose(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<DiagnoseReq>,
) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    if let Err(resp) = ensure_valid_caller_auth(&st, &caller, &corr).await {
        return resp;
    }
    let cli = Arc::clone(&st.client);
    let tls = st.upstream_tls.clone();
    let timeout = Duration::from_millis(body.timeout_ms.unwrap_or(2500).clamp(250, 10_000));
    match tokio::task::spawn_blocking(move || {
        run_diagnostics(
            &cli,
            &body.endpoints,
            caller.token.as_deref(),
            tls.as_ref(),
            timeout,
        )
    })
    .await
    {
        Ok(report) => json_ok(serde_json::to_value(report).unwrap_or_default(), &corr),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string(), "request_correlation_id": corr })),
        )
            .into_response(),
    }
}

async fn handle_namespaces(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let cli = Arc::clone(&st.client);
    match tokio::task::spawn_blocking(move || cli.list_namespaces(2000, caller.token.as_deref()))
        .await
    {
        Ok(Ok((namespaces, truncated))) => json_ok(
            json!({ "ok": true, "namespaces": namespaces, "truncated": truncated }),
            &corr,
        ),
        Ok(Err(e)) => map_client_error(e, &corr),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct ScanQuery {
    prefix: Option<String>,
    prefix_b64: Option<String>,
    cursor: Option<String>,
    cursor_b64: Option<String>,
    limit: Option<usize>,
}

async fn handle_kv_scan(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    AxumPath(ns): AxumPath<String>,
    Query(q): Query<ScanQuery>,
) -> Response {
    if let Err(r) = check_rate_limit(&st, peer) {
        return r;
    }
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let prefix = if let Some(pb64) = q.prefix_b64 {
        match b64_decode(&pb64) {
            Ok(b) => b,
            Err(e) => return map_client_error(ClientError::BadRequest(e), &corr),
        }
    } else {
        q.prefix.map(String::into_bytes).unwrap_or_default()
    };
    let cursor = if let Some(cb64) = q.cursor_b64 {
        match b64_decode(&cb64) {
            Ok(b) => Some(b),
            Err(e) => return map_client_error(ClientError::BadRequest(e), &corr),
        }
    } else {
        q.cursor.map(String::into_bytes)
    };
    let limit = q.limit.unwrap_or(50).clamp(1, 500);
    exec_scan(&st, &ns, prefix, cursor, limit, caller.token, &corr).await
}

async fn exec_scan(
    st: &AppState,
    ns: &str,
    prefix: Vec<u8>,
    cursor: Option<Vec<u8>>,
    limit: usize,
    tok: Option<String>,
    corr: &str,
) -> Response {
    let cli = Arc::clone(&st.client);
    let ns_s = ns.to_string();
    match tokio::task::spawn_blocking(move || {
        cli.scan(&ns_s, prefix, cursor, limit, tok.as_deref())
    })
    .await
    {
        Ok(Ok((entries, has_more, leader_hint))) => {
            let next_cursor_b64 = if has_more {
                entries.last().map(|(k, _)| b64_encode(k))
            } else {
                None
            };
            let rows: Vec<Value> = entries
                .iter()
                .map(|(k, v)| {
                    json!({
                        "key_utf8": String::from_utf8(k.clone()).ok(),
                        "key_b64": b64_encode(k),
                        "value_utf8": String::from_utf8(v.clone()).ok(),
                        "value_b64": b64_encode(v),
                        "value_bytes": v.len(),
                    })
                })
                .collect();
            json_ok(
                json!({
                    "ok": true,
                    "namespace": ns,
                    "count": rows.len(),
                    "has_more": has_more,
                    "next_cursor_b64": next_cursor_b64,
                    "leader_hint": leader_hint,
                    "entries": rows,
                }),
                corr,
            )
        }
        Ok(Err(e)) => map_client_error(e, corr),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn handle_kv_get(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    AxumPath((ns, key)): AxumPath<(String, String)>,
) -> Response {
    if let Err(r) = check_rate_limit(&st, peer) {
        return r;
    }
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    exec_get(&st, &ns, &key, caller.token, &corr).await
}

async fn exec_get(st: &AppState, ns: &str, key: &str, tok: Option<String>, corr: &str) -> Response {
    let cli = Arc::clone(&st.client);
    let ns_s = ns.to_string();
    let k_bytes = key.as_bytes().to_vec();
    match tokio::task::spawn_blocking(move || cli.get(&ns_s, &k_bytes, tok.as_deref())).await {
        Ok(Ok((Some(v), leader_hint))) => json_ok(
            json!({
                "ok": true,
                "found": true,
                "namespace": ns,
                "key": key,
                "value_utf8": String::from_utf8(v.clone()).ok(),
                "value_b64": b64_encode(&v),
                "value_bytes": v.len(),
                "leader_hint": leader_hint,
            }),
            corr,
        ),
        Ok(Ok((None, _))) => (
            StatusCode::NOT_FOUND,
            Json(json!({
                "ok": true,
                "found": false,
                "namespace": ns,
                "key": key,
                "request_correlation_id": corr,
            })),
        )
            .into_response(),
        Ok(Err(e)) => map_client_error(e, corr),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct PutPayload {
    value: Option<String>,
    value_b64: Option<String>,
    request_id: Option<String>,
}

async fn handle_kv_put(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    AxumPath((ns, key)): AxumPath<(String, String)>,
    body_bytes: axum::body::Bytes,
) -> Response {
    if let Err(r) = check_rate_limit(&st, peer) {
        return r;
    }
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (val_bytes, body_rid) = if let Ok(p) = serde_json::from_slice::<PutPayload>(&body_bytes) {
        if let Some(b64) = p.value_b64 {
            match b64_decode(&b64) {
                Ok(v) => (v, p.request_id),
                Err(e) => return map_client_error(ClientError::BadRequest(e), &corr),
            }
        } else if let Some(v) = p.value {
            (v.into_bytes(), p.request_id)
        } else {
            (body_bytes.to_vec(), p.request_id)
        }
    } else {
        (body_bytes.to_vec(), None)
    };
    let rid = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or(body_rid);
    exec_put(&st, &ns, &key, val_bytes, rid, caller, &corr).await
}

async fn exec_put(
    st: &AppState,
    ns: &str,
    key: &str,
    val_bytes: Vec<u8>,
    rid: Option<String>,
    caller: CallerAuth,
    corr: &str,
) -> Response {
    let t0 = Instant::now();
    let cli = Arc::clone(&st.client);
    let ns_s = ns.to_string();
    let ops = vec![WriteOp::Put {
        key: key.as_bytes().to_vec(),
        value: val_bytes,
    }];
    let tok = caller.token.clone();
    match tokio::task::spawn_blocking(move || cli.batch_commit(&ns_s, rid, ops, tok.as_deref()))
        .await
    {
        Ok(Ok((req_id, phash, status))) => {
            push_audit(
                st,
                corr,
                "record.put",
                &caller.role,
                "ok",
                &format!("{ns}/{key}"),
            );
            json_ok(
                json!({
                    "ok": true,
                    "namespace": ns,
                    "key": key,
                    "request_id": req_id,
                    "payload_hash": phash,
                    "status": status,
                    "latency_ms": t0.elapsed().as_millis() as u64,
                }),
                corr,
            )
        }
        Ok(Err(e)) => {
            push_audit(
                st,
                corr,
                "record.put",
                &caller.role,
                "denied",
                &e.to_string(),
            );
            map_client_error(e, corr)
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn handle_kv_delete(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    AxumPath((ns, key)): AxumPath<(String, String)>,
) -> Response {
    if let Err(r) = check_rate_limit(&st, peer) {
        return r;
    }
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let rid = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    exec_delete(&st, &ns, &key, rid, caller, &corr).await
}

async fn exec_delete(
    st: &AppState,
    ns: &str,
    key: &str,
    rid: Option<String>,
    caller: CallerAuth,
    corr: &str,
) -> Response {
    let t0 = Instant::now();
    let cli = Arc::clone(&st.client);
    let ns_s = ns.to_string();
    let ops = vec![WriteOp::Delete {
        key: key.as_bytes().to_vec(),
    }];
    let tok = caller.token.clone();
    match tokio::task::spawn_blocking(move || cli.batch_commit(&ns_s, rid, ops, tok.as_deref()))
        .await
    {
        Ok(Ok((req_id, phash, status))) => {
            push_audit(
                st,
                corr,
                "record.delete",
                &caller.role,
                "ok",
                &format!("{ns}/{key}"),
            );
            json_ok(
                json!({
                    "ok": true,
                    "namespace": ns,
                    "key": key,
                    "request_id": req_id,
                    "payload_hash": phash,
                    "status": status,
                    "latency_ms": t0.elapsed().as_millis() as u64,
                }),
                corr,
            )
        }
        Ok(Err(e)) => map_client_error(e, corr),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct BatchOpJson {
    op: String,
    key: String,
    value: Option<String>,
    value_b64: Option<String>,
}

#[derive(Deserialize)]
struct BatchReqJson {
    namespace: Option<String>,
    request_id: Option<String>,
    ops: Vec<BatchOpJson>,
}

async fn handle_kv_batch(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    AxumPath(ns): AxumPath<String>,
    Json(body): Json<BatchReqJson>,
) -> Response {
    if let Err(r) = check_rate_limit(&st, peer) {
        return r;
    }
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    exec_batch(&st, &ns, body, headers, caller, &corr).await
}

async fn handle_transactions_batch(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<BatchReqJson>,
) -> Response {
    if let Err(r) = check_rate_limit(&st, peer) {
        return r;
    }
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let ns = body
        .namespace
        .clone()
        .unwrap_or_else(|| "default".to_string());
    exec_batch(&st, &ns, body, headers, caller, &corr).await
}

async fn exec_batch(
    st: &AppState,
    ns: &str,
    body: BatchReqJson,
    headers: HeaderMap,
    caller: CallerAuth,
    corr: &str,
) -> Response {
    let mut ops = Vec::with_capacity(body.ops.len());
    for item in body.ops {
        match item.op.as_str() {
            "put" => {
                let val = if let Some(b64) = item.value_b64 {
                    match b64_decode(&b64) {
                        Ok(v) => v,
                        Err(e) => return map_client_error(ClientError::BadRequest(e), corr),
                    }
                } else {
                    item.value.unwrap_or_default().into_bytes()
                };
                ops.push(WriteOp::Put {
                    key: item.key.into_bytes(),
                    value: val,
                });
            }
            "delete" => ops.push(WriteOp::Delete {
                key: item.key.into_bytes(),
            }),
            other => {
                return map_client_error(
                    ClientError::BadRequest(format!("unsupported batch op '{other}'")),
                    corr,
                )
            }
        }
    }
    let rid = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or(body.request_id);
    let t0 = Instant::now();
    let cli = Arc::clone(&st.client);
    let ns_s = ns.to_string();
    let op_cnt = ops.len();
    let tok = caller.token.clone();
    match tokio::task::spawn_blocking(move || cli.batch_commit(&ns_s, rid, ops, tok.as_deref()))
        .await
    {
        Ok(Ok((req_id, phash, status))) => {
            push_audit(
                st,
                corr,
                "txn.batch",
                &caller.role,
                "ok",
                &format!("{ns} ({op_cnt} ops)"),
            );
            json_ok(
                json!({
                    "ok": true,
                    "namespace": ns,
                    "request_id": req_id,
                    "payload_hash": phash,
                    "status": status,
                    "latency_ms": t0.elapsed().as_millis() as u64,
                }),
                corr,
            )
        }
        Ok(Err(e)) => {
            push_audit(
                st,
                corr,
                "txn.batch",
                &caller.role,
                "denied",
                &e.to_string(),
            );
            map_client_error(e, corr)
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct RecordGetReq {
    namespace: String,
    key: String,
}
#[derive(Deserialize)]
struct RecordPutReq {
    namespace: String,
    key: String,
    value: Option<String>,
    value_b64: Option<String>,
    request_id: Option<String>,
}
#[derive(Deserialize)]
struct RecordScanReq {
    namespace: String,
    prefix: Option<String>,
    cursor_b64: Option<String>,
    limit: Option<usize>,
}

async fn handle_records_get(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(b): Json<RecordGetReq>,
) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    exec_get(&st, &b.namespace, &b.key, caller.token, &corr).await
}

async fn handle_records_put(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(b): Json<RecordPutReq>,
) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let val = if let Some(b64) = b.value_b64 {
        match b64_decode(&b64) {
            Ok(v) => v,
            Err(e) => return map_client_error(ClientError::BadRequest(e), &corr),
        }
    } else {
        b.value.unwrap_or_default().into_bytes()
    };
    exec_put(&st, &b.namespace, &b.key, val, b.request_id, caller, &corr).await
}

async fn handle_records_delete(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(b): Json<RecordGetReq>,
) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    exec_delete(&st, &b.namespace, &b.key, None, caller, &corr).await
}

async fn handle_records_scan(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(b): Json<RecordScanReq>,
) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let cursor = match b.cursor_b64 {
        Some(c) => match b64_decode(&c) {
            Ok(bytes) => Some(bytes),
            Err(e) => return map_client_error(ClientError::BadRequest(e), &corr),
        },
        None => None,
    };
    exec_scan(
        &st,
        &b.namespace,
        b.prefix.map(String::into_bytes).unwrap_or_default(),
        cursor,
        b.limit.unwrap_or(50).clamp(1, 500),
        caller.token,
        &corr,
    )
    .await
}

#[derive(Deserialize)]
struct ResolveQuery {
    request_id: Option<String>,
    payload_hash: Option<String>,
}

async fn handle_requests_resolve(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ResolveQuery>,
) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (Some(rid), Some(phash)) = (q.request_id, q.payload_hash) else {
        return map_client_error(
            ClientError::BadRequest(
                "request_id and payload_hash query parameters are required".to_string(),
            ),
            &corr,
        );
    };
    exec_resolve(&st, &rid, &phash, caller.token, &corr).await
}

async fn handle_txn_resolve(
    State(st): State<AppState>,
    headers: HeaderMap,
    AxumPath(rid): AxumPath<String>,
    Query(q): Query<ResolveQuery>,
) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let Some(phash) = q.payload_hash else {
        return map_client_error(
            ClientError::BadRequest("missing payload_hash query parameter".to_string()),
            &corr,
        );
    };
    exec_resolve(&st, &rid, &phash, caller.token, &corr).await
}

async fn exec_resolve(
    st: &AppState,
    rid: &str,
    phash: &str,
    tok: Option<String>,
    corr: &str,
) -> Response {
    let cli = Arc::clone(&st.client);
    let rid_s = rid.to_string();
    let ph_s = phash.to_string();
    match tokio::task::spawn_blocking(move || cli.resolve_txn(&rid_s, &ph_s, tok.as_deref())).await
    {
        Ok(Ok((status, leader_hint))) => json_ok(
            json!({
                "ok": true,
                "request_id": rid,
                "payload_hash": phash,
                "status": status,
                "leader_hint": leader_hint,
                "resolved_at_ms": now_ms(),
                "retention_note": "Persisted o:<request_id> outcomes expire after retention_window_ms (default 60,000 ms).",
            }),
            corr,
        ),
        Ok(Err(e)) => map_client_error(e, corr),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct CommandReq {
    command: String,
    namespace: Option<String>,
}

async fn handle_command(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<CommandReq>,
) -> Response {
    if let Err(r) = check_rate_limit(&st, peer) {
        return r;
    }
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let cli = Arc::clone(&st.client);
    let ns = body.namespace.unwrap_or_else(|| "default".to_string());
    let cmd = body.command;
    let tok = caller.token.clone();
    match tokio::task::spawn_blocking(move || {
        execute_native_command(&cli, &ns, &cmd, tok.as_deref())
    })
    .await
    {
        Ok(Ok(val)) => json_ok(val, &corr),
        Ok(Err(e)) => map_client_error(e, &corr),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn handle_snapshots_info(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let cli = Arc::clone(&st.client);
    let status = tokio::task::spawn_blocking(move || {
        build_cluster_status_json(&cli, caller.token.as_deref())
    })
    .await
    .unwrap_or_default();
    json_ok(
        json!({
            "ok": true,
            "mode_note": "Consensus snapshots are produced by policy compaction; linearizable exports run via POST /v1/snapshots/export (Admin).",
            "cluster": status,
        }),
        &corr,
    )
}

async fn handle_snapshot_export(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, true) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let cli = Arc::clone(&st.client);
    let tok = caller.token.clone();
    match tokio::task::spawn_blocking(move || cli.snapshot_export_stream(tok.as_deref())).await {
        Ok(Ok((manifest, entries))) => {
            push_audit(
                &st,
                &corr,
                "snapshot.export",
                &caller.role,
                "ok",
                &format!("read_index={}", manifest.read_index),
            );
            let preview: Vec<Value> = entries
                .iter()
                .take(50)
                .map(|(k, v)| {
                    json!({
                        "key_utf8": String::from_utf8_lossy(k),
                        "key_b64": b64_encode(k),
                        "value_bytes": v.len(),
                    })
                })
                .collect();
            json_ok(
                json!({
                    "ok": true,
                    "manifest": manifest,
                    "exported_entries_total": entries.len(),
                    "preview_entries": preview,
                }),
                &corr,
            )
        }
        Ok(Err(e)) => {
            push_audit(
                &st,
                &corr,
                "snapshot.export",
                &caller.role,
                "denied",
                &e.to_string(),
            );
            map_client_error(e, &corr)
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn handle_storage_forensics(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    if let Err(resp) = ensure_valid_caller_auth(&st, &caller, &corr).await {
        return resp;
    }
    let cli = Arc::clone(&st.client);
    let payload = tokio::task::spawn_blocking(move || {
        build_cluster_status_json(&cli, caller.token.as_deref())
    })
    .await
    .unwrap_or_default();
    json_ok(
        json!({
            "ok": true,
            "redacted": true,
            "cluster": payload,
        }),
        &corr,
    )
}

async fn handle_audit(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let corr = next_corr_id();
    let caller = match resolve_caller(&st, &headers, false) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let cli = Arc::clone(&st.client);
    let tok = caller.token.clone();
    match tokio::task::spawn_blocking(move || cli.who_am_i(tok.as_deref())).await {
        Ok(Ok((role, _))) => {
            if !matches!(role.as_str(), "Admin" | "LegacyFull" | "OpenAccess") {
                return map_client_error(
                    ClientError::Auth("forbidden: insufficient role permissions".to_string()),
                    &corr,
                );
            }
            let events: Vec<AuditEvent> = st
                .audit_log
                .read()
                .expect("audit lock")
                .iter()
                .cloned()
                .collect();
            json_ok(json!({ "ok": true, "events": events }), &corr)
        }
        Ok(Err(e)) => map_client_error(e, &corr),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn handle_evidence(State(st): State<AppState>) -> Response {
    let corr = next_corr_id();
    let Some(ref root) = st.artifacts_root else {
        return json_ok(json!({ "ok": true, "available": false, "data": {} }), &corr);
    };
    let read_json = |rel: &str| -> Value {
        let p = root.join(rel);
        std::fs::read_to_string(p)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .unwrap_or(Value::Null)
    };
    let manifest = read_json("manifests/campaign_manifest_v030.json");
    let rel1h = read_json("correctness/sustained_1h_reliability_v030.json");
    let rel_postfix = read_json("correctness/sustained_reliability_postfix_v030.json");
    let rel20s = read_json("correctness/sustained_reliability_v030.json");
    let bench_etcd = read_json("benchmarks/replicated_vs_etcd_v030.json");
    let bench_rocks = read_json("benchmarks/storage_vs_rocksdb_v030.json");
    let sec_edgar = read_json("benchmarks/sec_edgar_v030.json");
    let twitter_1m = read_json("benchmarks/twitter_1m_v030.json");
    let dr_live = read_json("snapshots/dr_live_demo_v030.json");
    let sim = read_json("fault_campaigns/sim_fault_campaign_v030.json");
    let release_report = root
        .parent()
        .map(|p| p.join("docs/release-report-v030.md"))
        .and_then(|p| std::fs::read_to_string(p).ok())
        .filter(|s| s.len() <= 256 * 1024);
    let available =
        !manifest.is_null() || !rel1h.is_null() || !rel_postfix.is_null() || !bench_etcd.is_null();
    json_ok(
        json!({
            "ok": true,
            "available": available,
            "data": {
                "campaign_manifest": manifest,
                "sustained_1h_reliability": rel1h,
                "sustained_reliability_postfix": rel_postfix,
                "sustained_reliability": rel20s,
                "replicated_vs_etcd": bench_etcd,
                "storage_vs_rocksdb": bench_rocks,
                "sec_edgar": sec_edgar,
                "twitter_1m": twitter_1m,
                "dr_live_demo": dr_live,
                "sim_fault_campaign": sim,
                "release_report_markdown": release_report,
            }
        }),
        &corr,
    )
}

async fn handle_openapi() -> Json<Value> {
    Json(json!({
        "openapi": "3.1.0",
        "info": {
            "title": "QuorumDB Axum REST & SSE Gateway API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "Authenticated HTTP/1.1 & SSE REST Gateway for QuorumDB clusters"
        },
        "paths": {
            "/v1/health": { "get": { "summary": "Cluster health & quorum status" } },
            "/v1/auth/session": {
                "post": { "summary": "Exchange RBAC bearer token for HttpOnly cookie session + CSRF token" },
                "delete": { "summary": "Invalidate active session cookie" }
            },
            "/v1/auth/me": { "get": { "summary": "Verify active session role" } },
            "/v1/connections/diagnose": { "post": { "summary": "SSRF-guarded DNS, TCP, TLS SAN, Auth, and Quorum diagnostics" } },
            "/v1/clusters/default/status": { "get": { "summary": "Per-node Raft status & Prometheus metrics" } },
            "/v1/events/stream": { "get": { "summary": "Server-Sent Events (SSE) live cluster telemetry stream" } },
            "/v1/namespaces": { "get": { "summary": "Bounded namespace discovery" } },
            "/v1/kv/{namespace}": { "get": { "summary": "Linearizable paginated prefix scan" } },
            "/v1/kv/{namespace}/{key}": {
                "get": { "summary": "Linearizable ReadIndex point lookup" },
                "put": { "summary": "Idempotent replicated write" },
                "delete": { "summary": "Idempotent replicated delete" }
            },
            "/v1/kv/{namespace}/batch": { "post": { "summary": "Atomic multi-key replicated write batch" } },
            "/v1/records/get": { "post": { "summary": "Canonical point read" } },
            "/v1/records/put": { "post": { "summary": "Canonical point write" } },
            "/v1/records/delete": { "post": { "summary": "Canonical delete" } },
            "/v1/records/scan": { "post": { "summary": "Canonical paginated scan" } },
            "/v1/transactions/batch": { "post": { "summary": "Canonical atomic batch" } },
            "/v1/requests/resolve": { "get": { "summary": "Resolve RequestId idempotency outcome" } },
            "/v1/command": { "post": { "summary": "Native non-SQL Command Workbench executor" } },
            "/v1/snapshots/export": { "post": { "summary": "Admin linearizable streaming snapshot export" } },
            "/v1/storage/forensics": { "get": { "summary": "Redacted Raft & LSM storage telemetry" } },
            "/v1/audit": { "get": { "summary": "Admin gateway security audit events" } },
            "/v1/evidence": { "get": { "summary": "Recorded artifacts summary (or unavailable)" } }
        }
    }))
}

async fn handle_studio_index(State(st): State<AppState>) -> Response {
    serve_file_from_root(st.studio_root.as_deref(), "index.html", true)
}

async fn handle_studio_asset(
    State(st): State<AppState>,
    AxumPath(path): AxumPath<String>,
) -> Response {
    serve_file_from_root(st.studio_root.as_deref(), &path, true)
}

async fn handle_web_index(State(st): State<AppState>) -> Response {
    if st.web_root.is_some() {
        return serve_file_from_root(st.web_root.as_deref(), "index.html", false);
    }
    axum::response::Redirect::temporary("/studio/").into_response()
}

async fn handle_web_asset(
    State(st): State<AppState>,
    AxumPath(path): AxumPath<String>,
) -> Response {
    serve_file_from_root(st.web_root.as_deref(), &path, false)
}

fn serve_file_from_root(root: Option<&Path>, rel_raw: &str, spa_fallback: bool) -> Response {
    let Some(root_dir) = root else {
        return (StatusCode::NOT_FOUND, "static root not configured").into_response();
    };
    let rel = rel_raw.trim_start_matches('/');
    let rel = if rel.is_empty() { "index.html" } else { rel };
    let candidate = root_dir.join(rel);
    let canon = match std::fs::canonicalize(&candidate) {
        Ok(c) if c.starts_with(root_dir) && c.is_file() => c,
        _ if spa_fallback && !rel.contains("..") => {
            match std::fs::canonicalize(root_dir.join("index.html")) {
                Ok(c) if c.starts_with(root_dir) && c.is_file() => c,
                _ => return (StatusCode::NOT_FOUND, "not found").into_response(),
            }
        }
        _ => return (StatusCode::NOT_FOUND, "not found").into_response(),
    };
    let Ok(bytes) = std::fs::read(&canon) else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "read error").into_response();
    };
    let ctype = match canon.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "application/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json") => "application/json; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("jpg") | Some("jpeg") => "image/jpeg",
        _ => "application/octet-stream",
    };
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, HeaderValue::from_static(ctype)),
            (
                header::HeaderName::from_static("x-content-type-options"),
                HeaderValue::from_static("nosniff"),
            ),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
        ],
        bytes,
    )
        .into_response()
}

fn b64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn b64_decode(s: &str) -> Result<Vec<u8>, String> {
    fn val(b: u8) -> Result<u32, String> {
        match b {
            b'A'..=b'Z' => Ok((b - b'A') as u32),
            b'a'..=b'z' => Ok((b - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((b - b'0' + 52) as u32),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err("invalid base64 byte".to_string()),
        }
    }
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err("invalid base64 length".to_string());
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for chunk in bytes.as_chunks::<4>().0 {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        if chunk[2] == b'=' && chunk[3] == b'=' {
            let v = (a << 18) | (b << 12);
            out.push((v >> 16) as u8);
        } else if chunk[3] == b'=' {
            let c = val(chunk[2])?;
            let v = (a << 18) | (b << 12) | (c << 6);
            out.push((v >> 16) as u8);
            out.push(((v >> 8) & 0xFF) as u8);
        } else {
            let c = val(chunk[2])?;
            let d = val(chunk[3])?;
            let v = (a << 18) | (b << 12) | (c << 6) | d;
            out.push((v >> 16) as u8);
            out.push(((v >> 8) & 0xFF) as u8);
            out.push((v & 0xFF) as u8);
        }
    }
    Ok(out)
}
