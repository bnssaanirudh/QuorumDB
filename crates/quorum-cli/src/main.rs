#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use quorum_client::{ClusterClient, NodeTarget, UpstreamTlsConfig};
use quorum_core::raft_storage::disaster_recovery::bootstrap_node_from_qsnap;
use quorum_core::types::WriteOp;
use quorum_core::{Engine, EngineError, EngineOptions};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum DataEncoding {
    Utf8,
    Hex,
    Base64,
}

#[derive(Debug, Parser)]
#[command(
    name = "quorum",
    version,
    about = "QuorumDB single-node LSM engine CLI",
    after_help = "Exit codes:\n  0  Success\n  2  Invalid input / encoding / bounds\n  3  Database directory locked by another process\n  4  Storage corruption or unsupported format version\n  5  I/O, poisoned engine, or unimplemented operation"
)]
struct Cli {
    /// Path to the QuorumDB directory.
    #[arg(long, global = true, default_value = "./demo-db")]
    db: PathBuf,

    /// Emit machine-readable JSON output.
    #[arg(long, global = true)]
    json: bool,

    /// Input/output encoding for keys and values (utf8, hex, base64).
    #[arg(long, global = true, value_enum, default_value_t = DataEncoding::Utf8)]
    encoding: DataEncoding,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Initialize a new QuorumDB directory.
    Init,
    /// Write a key-value pair durably.
    Put { key: String, value: String },
    /// Read a key.
    Get { key: String },
    /// Delete a key using a durable tombstone.
    Delete { key: String },
    /// Scan a lexicographic key range.
    Scan {
        #[arg(long, default_value = "")]
        start: String,
        #[arg(long)]
        end: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// Flush the memtable to an immutable SSTable.
    Flush,
    /// Compact active SSTables manually.
    Compact,
    /// Verify manifest, WAL, and SSTable integrity.
    Verify,
    /// Display engine statistics.
    Stats,
    /// Controlled offline disaster recovery: bootstrap an empty node dir from a verified QSNP snapshot.
    RestoreCluster {
        /// Path to verified QSNP snapshot file.
        #[arg(long)]
        snapshot: PathBuf,
        /// Target cluster identifier matching snapshot metadata.
        #[arg(long)]
        cluster_id: String,
    },
    /// Distributed QuorumDB cluster operations over TCP or Rustls mTLS (`quorum-client`).
    Cluster {
        /// Comma-separated cluster node RPC endpoints (`host:port`).
        #[arg(long, default_value = "127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103")]
        endpoints: String,
        #[arg(long, default_value = "default")]
        namespace: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        #[arg(long)]
        tls_key: Option<PathBuf>,
        #[command(subcommand)]
        sub: ClusterSubcommand,
    },
}

#[derive(Debug, Subcommand)]
enum ClusterSubcommand {
    /// Inspect distributed cluster health, leader, term, and replication status.
    Health,
    /// Linearizable ReadIndex lookup from cluster leader.
    Get { key: String },
    /// Replicated idempotent write committed via Raft majority quorum.
    Put {
        key: String,
        value: String,
        #[arg(long)]
        request_id: Option<String>,
    },
    /// Replicated tombstone delete committed via Raft majority quorum.
    Delete {
        key: String,
        #[arg(long)]
        request_id: Option<String>,
    },
    /// Linearizable paginated prefix scan.
    Scan {
        #[arg(long, default_value = "")]
        prefix: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Resolve RequestId outcome using SHA-256 payload digest.
    Resolve {
        request_id: String,
        payload_hash: String,
    },
}

fn decode_arg(raw: &str, enc: DataEncoding) -> Result<Vec<u8>, EngineError> {
    match enc {
        DataEncoding::Utf8 => Ok(raw.as_bytes().to_vec()),
        DataEncoding::Hex => decode_hex(raw),
        DataEncoding::Base64 => decode_base64(raw),
    }
}

fn encode_out(bytes: &[u8], enc: DataEncoding) -> String {
    match enc {
        DataEncoding::Utf8 => String::from_utf8_lossy(bytes).into_owned(),
        DataEncoding::Hex => encode_hex(bytes),
        DataEncoding::Base64 => encode_base64(bytes),
    }
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn decode_hex(s: &str) -> Result<Vec<u8>, EngineError> {
    if !s.len().is_multiple_of(2) {
        return Err(EngineError::InvalidInput(
            "hex input must have an even number of characters".to_string(),
        ));
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for pair in s.as_bytes().as_chunks::<2>().0 {
        let hi = (pair[0] as char)
            .to_digit(16)
            .ok_or_else(|| EngineError::InvalidInput("invalid hex digit".to_string()))?;
        let lo = (pair[1] as char)
            .to_digit(16)
            .ok_or_else(|| EngineError::InvalidInput("invalid hex digit".to_string()))?;
        out.push(((hi << 4) | lo) as u8);
    }
    Ok(out)
}

fn encode_base64(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((triple >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(triple & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn decode_base64(s: &str) -> Result<Vec<u8>, EngineError> {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if !bytes.len().is_multiple_of(4) {
        return Err(EngineError::InvalidInput(
            "base64 input length must be a multiple of 4".to_string(),
        ));
    }
    let val = |c: u8| -> Result<u32, EngineError> {
        match c {
            b'A'..=b'Z' => Ok((c - b'A') as u32),
            b'a'..=b'z' => Ok((c - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((c - b'0' + 52) as u32),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(EngineError::InvalidInput(
                "invalid base64 character".to_string(),
            )),
        }
    };

    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    let num_chunks = bytes.len() / 4;
    for (idx, chunk) in bytes.as_chunks::<4>().0.iter().enumerate() {
        let is_last = idx + 1 == num_chunks;
        let pad2 = chunk[2] == b'=' && chunk[3] == b'=';
        let pad1 = chunk[2] != b'=' && chunk[3] == b'=';
        if (chunk[2] == b'=' || chunk[3] == b'=') && !is_last {
            return Err(EngineError::InvalidInput(
                "invalid base64 padding position".to_string(),
            ));
        }
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        if pad2 {
            let v = (a << 18) | (b << 12);
            out.push((v >> 16) as u8);
        } else if pad1 {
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

fn run(cli: Cli) -> Result<(), EngineError> {
    if let Command::RestoreCluster {
        snapshot,
        cluster_id,
    } = cli.command
    {
        let rep = bootstrap_node_from_qsnap(&cli.db, &snapshot, &cluster_id)?;
        if cli.json {
            println!(
                "{}",
                serde_json::json!({
                    "ok": true,
                    "data_dir": rep.data_dir,
                    "cluster_id": rep.cluster_id,
                    "snapshot_id": rep.snapshot_id,
                    "last_included_index": rep.last_included_index,
                    "last_included_term": rep.last_included_term,
                    "entry_count": rep.entry_count,
                    "sha256_digest": rep.sha256_digest,
                })
            );
        } else {
            println!(
                "Restored node dir {} (cluster={}, snap={}, index={}, entries={})",
                rep.data_dir,
                rep.cluster_id,
                rep.snapshot_id,
                rep.last_included_index,
                rep.entry_count
            );
        }
        return Ok(());
    }

    if let Command::Cluster {
        endpoints,
        namespace,
        token,
        tls_ca,
        tls_cert,
        tls_key,
        sub,
    } = cli.command
    {
        let resolved_tok = token.or_else(|| std::env::var("QUORUM_TOKEN").ok());
        return run_cluster_cmd(
            &endpoints,
            &namespace,
            resolved_tok.as_deref(),
            tls_ca,
            tls_cert,
            tls_key,
            sub,
            cli.json,
        );
    }

    let enc = cli.encoding;
    if matches!(cli.command, Command::Init)
        && (cli.db.join("MANIFEST").exists() || cli.db.join("wal-00000001.log").exists())
    {
        return Err(EngineError::InvalidInput(format!(
            "database already initialized at {}",
            cli.db.display()
        )));
    }
    let opts = EngineOptions {
        create_if_missing: matches!(cli.command, Command::Init),
        ..EngineOptions::default()
    };
    let engine = Engine::open(&cli.db, opts)?;

    match cli.command {
        Command::Init => {
            engine.close()?;
            if cli.json {
                println!("{}", serde_json::json!({ "ok": true, "db": cli.db }));
            } else {
                println!("Initialized QuorumDB at {}", cli.db.display());
            }
        }
        Command::Put { key, value } => {
            let k = decode_arg(&key, enc)?;
            let v = decode_arg(&value, enc)?;
            engine.put(&k, &v)?;
            if cli.json {
                println!("{}", serde_json::json!({ "ok": true }));
            }
        }
        Command::Get { key } => {
            let k = decode_arg(&key, enc)?;
            let val = engine.get(&k)?;
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({
                        "found": val.is_some(),
                        "encoding": format!("{enc:?}").to_lowercase(),
                        "value": val.as_deref().map(|b| encode_out(b, enc)),
                    })
                );
            } else if let Some(bytes) = val {
                println!("{}", encode_out(&bytes, enc));
            }
        }
        Command::Delete { key } => {
            let k = decode_arg(&key, enc)?;
            engine.delete(&k)?;
            if cli.json {
                println!("{}", serde_json::json!({ "ok": true }));
            }
        }
        Command::Scan { start, end, limit } => {
            let s = if start.is_empty() {
                Vec::new()
            } else {
                decode_arg(&start, enc)?
            };
            let e = match end {
                Some(ref raw) => Some(decode_arg(raw, enc)?),
                None => None,
            };
            let items = engine.scan(&s, e.as_deref(), limit)?;
            if cli.json {
                let rows: Vec<_> = items
                    .iter()
                    .map(|kv| {
                        serde_json::json!({
                            "key": encode_out(&kv.key, enc),
                            "value": encode_out(&kv.value, enc),
                        })
                    })
                    .collect();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&rows).unwrap_or_default()
                );
            } else {
                for kv in items {
                    println!(
                        "{} => {}",
                        encode_out(&kv.key, enc),
                        encode_out(&kv.value, enc)
                    );
                }
            }
        }
        Command::Flush => {
            engine.flush()?;
            if cli.json {
                println!("{}", serde_json::json!({ "ok": true }));
            }
        }
        Command::Compact => {
            engine.compact()?;
            if cli.json {
                println!("{}", serde_json::json!({ "ok": true }));
            }
        }
        Command::Verify => {
            let report = engine.verify()?;
            println!(
                "{}",
                serde_json::to_string_pretty(&report).unwrap_or_default()
            );
            if !report.ok {
                return Err(EngineError::Corruption {
                    file: "database".to_string(),
                    offset: 0,
                    detail: "verification reported truncated tail or inconsistency".to_string(),
                });
            }
        }
        Command::Stats => {
            let stats = engine.stats()?;
            println!(
                "{}",
                serde_json::to_string_pretty(&stats).unwrap_or_default()
            );
        }
        Command::RestoreCluster { .. } | Command::Cluster { .. } => {
            unreachable!("handled prior to Engine::open")
        }
    }
    Ok(())
}

fn map_cli_rpc_err(err: quorum_client::ClientError) -> EngineError {
    match err {
        quorum_client::ClientError::BadRequest(s) => EngineError::InvalidInput(s),
        quorum_client::ClientError::Auth(s) | quorum_client::ClientError::Unavailable(s) => {
            EngineError::Io {
                op: "cluster_rpc",
                source: std::io::Error::other(s),
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_cluster_cmd(
    endpoints: &str,
    namespace: &str,
    token: Option<&str>,
    tls_ca: Option<PathBuf>,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    sub: ClusterSubcommand,
    json_out: bool,
) -> Result<(), EngineError> {
    let targets: Vec<NodeTarget> = endpoints
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(NodeTarget::new)
        .collect();
    let tls = tls_ca.map(|ca| UpstreamTlsConfig {
        ca_cert: ca,
        client_cert: tls_cert,
        client_key: tls_key,
        server_name_override: None,
    });
    let client = ClusterClient::new(targets, tls, Duration::from_secs(3))
        .map_err(EngineError::InvalidInput)?;

    match sub {
        ClusterSubcommand::Health => {
            let status = client.cluster_status(token);
            if json_out {
                println!("{}", serde_json::json!({ "ok": true, "nodes": status }));
            } else {
                for n in status {
                    println!(
                        "{} connected={} node={:?} role={:?} term={:?} commit={:?} applied={:?}",
                        n.endpoint,
                        n.connected,
                        n.node_id,
                        n.role,
                        n.term,
                        n.commit_index,
                        n.last_applied
                    );
                }
            }
        }
        ClusterSubcommand::Get { key } => {
            let (val, leader) = client
                .get(namespace, key.as_bytes(), token)
                .map_err(map_cli_rpc_err)?;
            if json_out {
                println!(
                    "{}",
                    serde_json::json!({
                        "ok": true,
                        "found": val.is_some(),
                        "value_utf8": val.as_ref().and_then(|v| String::from_utf8(v.clone()).ok()),
                        "leader_hint": leader,
                    })
                );
            } else if let Some(v) = val {
                println!("{}", String::from_utf8_lossy(&v));
            }
        }
        ClusterSubcommand::Put {
            key,
            value,
            request_id,
        } => {
            let (rid, phash, st) = client
                .batch_commit(
                    namespace,
                    request_id,
                    vec![WriteOp::Put {
                        key: key.into_bytes(),
                        value: value.into_bytes(),
                    }],
                    token,
                )
                .map_err(map_cli_rpc_err)?;
            if json_out {
                println!(
                    "{}",
                    serde_json::json!({ "ok": true, "request_id": rid, "payload_hash": phash, "status": st })
                );
            } else {
                println!("committed request_id={rid} payload_hash={phash} status={st:?}");
            }
        }
        ClusterSubcommand::Delete { key, request_id } => {
            let (rid, phash, st) = client
                .batch_commit(
                    namespace,
                    request_id,
                    vec![WriteOp::Delete {
                        key: key.into_bytes(),
                    }],
                    token,
                )
                .map_err(map_cli_rpc_err)?;
            if json_out {
                println!(
                    "{}",
                    serde_json::json!({ "ok": true, "request_id": rid, "payload_hash": phash, "status": st })
                );
            } else {
                println!("deleted request_id={rid} status={st:?}");
            }
        }
        ClusterSubcommand::Scan { prefix, limit } => {
            let (rows, has_more, _) = client
                .scan(namespace, prefix.into_bytes(), None, limit, token)
                .map_err(map_cli_rpc_err)?;
            if json_out {
                let items: Vec<serde_json::Value> = rows
                    .into_iter()
                    .map(|(k, v)| {
                        serde_json::json!({
                            "key": String::from_utf8_lossy(&k),
                            "value": String::from_utf8_lossy(&v),
                        })
                    })
                    .collect();
                println!(
                    "{}",
                    serde_json::json!({ "ok": true, "has_more": has_more, "entries": items })
                );
            } else {
                for (k, v) in rows {
                    println!(
                        "{} = {}",
                        String::from_utf8_lossy(&k),
                        String::from_utf8_lossy(&v)
                    );
                }
            }
        }
        ClusterSubcommand::Resolve {
            request_id,
            payload_hash,
        } => {
            let (st, leader) = client
                .resolve_txn(&request_id, &payload_hash, token)
                .map_err(map_cli_rpc_err)?;
            if json_out {
                println!(
                    "{}",
                    serde_json::json!({ "ok": true, "request_id": request_id, "status": st, "leader_hint": leader })
                );
            } else {
                println!("status={st:?} leader={leader:?}");
            }
        }
    }
    Ok(())
}

fn error_exit_code(err: &EngineError) -> ExitCode {
    match err {
        EngineError::InvalidInput(_) | EngineError::PayloadMismatch => ExitCode::from(2),
        EngineError::BusyLock => ExitCode::from(3),
        EngineError::Corruption { .. } | EngineError::UnsupportedFormat { .. } => ExitCode::from(4),
        EngineError::Io { .. }
        | EngineError::Poisoned(_)
        | EngineError::NotLeader(_)
        | EngineError::QuorumUnavailable
        | EngineError::NotImplemented(_) => ExitCode::from(5),
    }
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    let json = cli.json;
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let code = error_exit_code(&err);
            if json {
                eprintln!(
                    "{}",
                    serde_json::json!({ "ok": false, "error": err.to_string() })
                );
            } else {
                eprintln!("error: {err}");
            }
            code
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_and_base64_roundtrip() {
        let raw = vec![0x00, 0x01, 0x7f, 0x80, 0xff, b'a'];
        let h = encode_hex(&raw);
        assert_eq!(decode_hex(&h).unwrap(), raw);
        let b64 = encode_base64(&raw);
        assert_eq!(decode_base64(&b64).unwrap(), raw);
        assert_eq!(decode_base64(&encode_base64(b"x")).unwrap(), b"x");
        assert_eq!(decode_base64(&encode_base64(b"xy")).unwrap(), b"xy");
        assert!(decode_hex("abc").is_err());
        assert!(decode_base64("not_b64!").is_err());
    }
}
