#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use quorum_server::node::{start_node, ServerConfig};
use quorum_server::security::{RbacConfig, TlsSettings};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "quorum-server",
    version,
    about = "QuorumDB replicated Raft node server"
)]
struct Args {
    #[arg(long)]
    node_id: u64,
    #[arg(long)]
    listen: SocketAddr,
    #[arg(long)]
    metrics_addr: Option<SocketAddr>,
    /// Peer endpoints formatted as `id=host:port` (repeatable, IP or DNS).
    #[arg(long = "peer")]
    peers: Vec<String>,
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 300)]
    election_timeout_ms: u64,
    #[arg(long, default_value_t = 60_000)]
    retention_window_ms: u64,
    #[arg(long)]
    auth_token: Option<String>,
    /// Repeatable read-only bearer token (or comma-separated via QUORUM_RO_TOKENS).
    #[arg(long = "ro-token")]
    ro_tokens: Vec<String>,
    /// Repeatable read-write bearer token (or comma-separated via QUORUM_RW_TOKENS).
    #[arg(long = "rw-token")]
    rw_tokens: Vec<String>,
    /// Repeatable admin bearer token (or comma-separated via QUORUM_ADMIN_TOKENS).
    #[arg(long = "admin-token")]
    admin_tokens: Vec<String>,
    /// Internal Raft peer bearer token (or via QUORUM_PEER_TOKEN).
    #[arg(long)]
    peer_token: Option<String>,
    /// Path to PEM CA certificate bundle for TLS/mTLS verification.
    #[arg(long)]
    tls_ca: Option<PathBuf>,
    /// Path to node PEM certificate chain (with SAN `quorumdb-node-<id>` for peer mTLS).
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    /// Path to node PEM private key.
    #[arg(long)]
    tls_key: Option<PathBuf>,
    /// Require client TLS certificates (mTLS) on client connections as well as peer connections.
    #[arg(long, default_value_t = false)]
    require_client_mtls: bool,
    #[arg(long, default_value = "quorumdb-default")]
    cluster_id: String,
    #[arg(long, default_value_t = 16 * 1024 * 1024)]
    max_segment_bytes: u64,
    #[arg(long, default_value_t = 10_000)]
    raft_compact_entries: u64,
    #[arg(long, default_value_t = 8 * 1024 * 1024)]
    raft_compact_bytes: u64,
    /// Trigger automatic LSM SSTable compaction when active SSTable count reaches this threshold (0 = disable).
    #[arg(long, default_value_t = 8)]
    lsm_compact_sstables: usize,
    /// Flush LSM memtable to SSTable automatically when WAL exceeds this many bytes (0 = disable).
    #[arg(long, default_value_t = 4 * 1024 * 1024)]
    lsm_wal_flush_bytes: u64,
}

fn env_csv_list(name: &str) -> Vec<String> {
    std::env::var(name)
        .ok()
        .map(|s| {
            s.split(',')
                .map(|part| part.trim().to_string())
                .filter(|part| !part.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn env_opt(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let args = Args::parse();
    let mut peer_endpoints = HashMap::new();
    for raw in &args.peers {
        let Some((id_s, addr_s)) = raw.split_once('=') else {
            eprintln!("invalid --peer '{raw}', expected id=host:port");
            return ExitCode::from(2);
        };
        let Ok(id) = id_s.parse::<u64>() else {
            eprintln!("invalid peer id in '{raw}'");
            return ExitCode::from(2);
        };
        let Some((host_s, port_s)) = addr_s.rsplit_once(':') else {
            eprintln!("invalid peer addr '{addr_s}', expected host:port");
            return ExitCode::from(2);
        };
        if host_s.is_empty() || port_s.parse::<u16>().is_err() {
            eprintln!("invalid peer host/port in '{raw}'");
            return ExitCode::from(2);
        }
        peer_endpoints.insert(id, addr_s.to_string());
    }

    let tls_ca = args
        .tls_ca
        .or_else(|| env_opt("QUORUM_TLS_CA").map(PathBuf::from));
    let tls_cert = args
        .tls_cert
        .or_else(|| env_opt("QUORUM_TLS_CERT").map(PathBuf::from));
    let tls_key = args
        .tls_key
        .or_else(|| env_opt("QUORUM_TLS_KEY").map(PathBuf::from));
    let tls = match (tls_ca, tls_cert, tls_key) {
        (None, None, None) => None,
        (Some(ca), Some(cert), Some(key)) => Some(TlsSettings {
            ca_cert_path: ca,
            node_cert_path: cert,
            node_key_path: key,
            require_client_mtls: args.require_client_mtls
                || env_opt("QUORUM_REQUIRE_CLIENT_MTLS")
                    .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "TRUE")),
        }),
        _ => {
            eprintln!("TLS requires all three of --tls-ca, --tls-cert, and --tls-key");
            return ExitCode::from(2);
        }
    };

    let mut ro_tokens = args.ro_tokens;
    if ro_tokens.is_empty() {
        ro_tokens = env_csv_list("QUORUM_RO_TOKENS");
    }
    let mut rw_tokens = args.rw_tokens;
    if rw_tokens.is_empty() {
        rw_tokens = env_csv_list("QUORUM_RW_TOKENS");
    }
    let mut admin_tokens = args.admin_tokens;
    if admin_tokens.is_empty() {
        admin_tokens = env_csv_list("QUORUM_ADMIN_TOKENS");
    }
    let auth_token = args.auth_token.or_else(|| env_opt("QUORUM_AUTH_TOKEN"));
    let peer_token = args.peer_token.or_else(|| env_opt("QUORUM_PEER_TOKEN"));

    let cfg = ServerConfig {
        node_id: args.node_id,
        listen_addr: args.listen,
        metrics_addr: args.metrics_addr,
        peers: HashMap::new(),
        peer_endpoints,
        data_dir: args.data_dir,
        election_timeout_ms: args.election_timeout_ms,
        retention_window_ms: args.retention_window_ms,
        auth_token: auth_token.clone(),
        rbac: RbacConfig {
            legacy_shared_token: auth_token,
            read_only_tokens: ro_tokens,
            read_write_tokens: rw_tokens,
            admin_tokens,
            peer_token,
        },
        tls,
        cluster_id: args.cluster_id,
        max_segment_bytes: args.max_segment_bytes,
        raft_compaction_threshold_entries: args.raft_compact_entries,
        raft_compaction_threshold_bytes: args.raft_compact_bytes,
        lsm_compaction_threshold_sstables: args.lsm_compact_sstables,
        lsm_wal_flush_bytes: args.lsm_wal_flush_bytes,
    };

    let handle = match start_node(cfg) {
        Ok(h) => h,
        Err(e) => {
            eprintln!("failed to start node: {e}");
            return ExitCode::FAILURE;
        }
    };

    println!(
        "quorum-server node {} listening on {} (metrics={:?})",
        handle.node_id(),
        handle.listen_addr(),
        handle.metrics_addr()
    );
    // Run until terminated.
    loop {
        std::thread::park();
    }
}
