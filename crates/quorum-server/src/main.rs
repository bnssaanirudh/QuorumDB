#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use quorum_server::node::{start_node, ServerConfig};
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
    /// Peer endpoints formatted as `id=host:port` (repeatable).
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
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let args = Args::parse();
    let mut peer_map = HashMap::new();
    for raw in &args.peers {
        let Some((id_s, addr_s)) = raw.split_once('=') else {
            eprintln!("invalid --peer '{raw}', expected id=host:port");
            return ExitCode::from(2);
        };
        let Ok(id) = id_s.parse::<u64>() else {
            eprintln!("invalid peer id in '{raw}'");
            return ExitCode::from(2);
        };
        let Ok(addr) = addr_s.parse::<SocketAddr>() else {
            eprintln!("invalid peer addr in '{raw}'");
            return ExitCode::from(2);
        };
        peer_map.insert(id, addr);
    }

    let cfg = ServerConfig {
        node_id: args.node_id,
        listen_addr: args.listen,
        metrics_addr: args.metrics_addr,
        peers: peer_map,
        data_dir: args.data_dir,
        election_timeout_ms: args.election_timeout_ms,
        retention_window_ms: args.retention_window_ms,
        auth_token: args.auth_token,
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
