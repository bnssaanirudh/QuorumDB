#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use quorum_client::{ClusterClient, NodeTarget, UpstreamTlsConfig};
use quorum_gateway::http::{start_gateway, GatewayConfig};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "quorum-gateway",
    version,
    about = "QuorumDB Axum HTTP REST/SSE Gateway & Studio host"
)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:8090")]
    listen: SocketAddr,
    /// Upstream quorum-server endpoints: `rpc_host:rpc_port[=metrics_host:metrics_port]` (repeatable).
    #[arg(long = "upstream", required = true)]
    upstreams: Vec<String>,
    /// Directory containing QuorumDB Studio compiled static files.
    #[arg(long, default_value = "studio")]
    studio_dir: PathBuf,
    /// Optional directory containing QuorumDB Public Website & Labs static files.
    #[arg(long, default_value = "web")]
    web_dir: PathBuf,
    /// Optional directory containing verified `artifacts/` JSON summaries for the Evidence Center.
    #[arg(long, default_value = "artifacts")]
    artifacts_dir: PathBuf,
    /// Optional CORS Allow-Origin header (e.g. `http://127.0.0.1:8090`).
    #[arg(long)]
    cors_origin: Option<String>,
    /// Upstream CA PEM bundle if quorum-server nodes enforce TLS/mTLS.
    #[arg(long)]
    tls_ca: Option<PathBuf>,
    /// Client certificate PEM if quorum-server nodes require client mTLS.
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    /// Client private key PEM for upstream mTLS.
    #[arg(long)]
    tls_key: Option<PathBuf>,
    /// Optional TLS SNI hostname override (useful when dialing 127.0.0.1 or service names).
    #[arg(long)]
    tls_server_name: Option<String>,
}

fn parse_target(raw: &str) -> Result<NodeTarget, String> {
    if let Some((rpc, met)) = raw.split_once('=') {
        Ok(NodeTarget {
            rpc_addr: rpc.trim().to_string(),
            metrics_addr: Some(met.trim().to_string()),
        })
    } else {
        Ok(NodeTarget {
            rpc_addr: raw.trim().to_string(),
            metrics_addr: None,
        })
    }
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let args = Args::parse();
    let mut targets = Vec::with_capacity(args.upstreams.len());
    for raw in &args.upstreams {
        match parse_target(raw) {
            Ok(t) => targets.push(t),
            Err(e) => {
                eprintln!("invalid --upstream '{raw}': {e}");
                return ExitCode::from(2);
            }
        }
    }

    let tls = args.tls_ca.map(|ca| UpstreamTlsConfig {
        ca_cert: ca,
        client_cert: args.tls_cert,
        client_key: args.tls_key,
        server_name_override: args.tls_server_name,
    });

    let client = match ClusterClient::new(targets, tls.clone(), Duration::from_secs(3)) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            eprintln!("failed to initialize upstream cluster client: {e}");
            return ExitCode::FAILURE;
        }
    };

    let cfg = GatewayConfig {
        listen_addr: args.listen,
        studio_dir: Some(args.studio_dir),
        web_dir: Some(args.web_dir),
        artifacts_dir: Some(args.artifacts_dir),
        upstream_tls: tls,
        cors_origin: args.cors_origin,
    };

    let handle = match start_gateway(cfg, client) {
        Ok(h) => h,
        Err(e) => {
            eprintln!("failed to start quorum-gateway: {e}");
            return ExitCode::FAILURE;
        }
    };
    println!(
        "quorum-gateway listening on http://{} (Studio at /studio/, API at /v1/)",
        handle.listen_addr()
    );

    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}
