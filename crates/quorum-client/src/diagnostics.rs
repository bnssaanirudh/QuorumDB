//! SSRF-guarded cluster connection diagnostics (Track C02 & D03).

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::time::{Duration, Instant};

use quorum_core::raft::Role;
use quorum_server::protocol::{
    read_frame, write_frame, WireRequest, WireResponse, WIRE_PROTOCOL_VERSION,
};

use crate::{connect_raw_rpc_addr, ClusterClient, UpstreamTlsConfig};

#[derive(Debug, Clone, serde::Serialize)]
pub struct DiagnosticCheck {
    pub step: String,
    pub ok: bool,
    pub detail: String,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct DiagnoseReport {
    pub ok: bool,
    pub leader_id: Option<u64>,
    pub cluster_id: Option<String>,
    pub quorum_available: bool,
    pub checks: Vec<DiagnosticCheck>,
}

fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_unspecified()
                || v4.is_multicast()
                || v4.is_link_local() // Blocks 169.254.0.0/16 cloud metadata
                || v4.is_broadcast()
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_forbidden_ip(IpAddr::V4(v4));
            }
            v6.is_unspecified() || v6.is_multicast() || v6.is_unicast_link_local()
            // Blocks fe80::/10 link-local
        }
    }
}

pub fn validate_target_ssrf(
    endpoint: &str,
    configured_endpoints: &HashSet<String>,
) -> Result<SocketAddr, String> {
    let resolved: Vec<SocketAddr> = endpoint
        .to_socket_addrs()
        .map_err(|e| format!("DNS resolution failed for '{endpoint}': {e}"))?
        .collect();
    if resolved.is_empty() {
        return Err(format!("'{endpoint}' resolved to zero addresses"));
    }
    if configured_endpoints.contains(endpoint) {
        // Still validate against link-local metadata, fe80::/10 & unspecified even if resolved dynamically.
        for sa in &resolved {
            if is_forbidden_ip(sa.ip()) {
                return Err(format!(
                    "target IP {} blocked by SSRF security policy",
                    sa.ip()
                ));
            }
        }
        return Ok(resolved[0]);
    }

    // Outside configured upstreams, allow loopback-only destinations to prevent SSRF probing.
    for sa in &resolved {
        if is_forbidden_ip(sa.ip()) || !sa.ip().is_loopback() {
            return Err(format!(
                "endpoint '{endpoint}' rejected: non-configured diagnostics restricted to loopback"
            ));
        }
    }
    Ok(resolved[0])
}

pub fn run_diagnostics(
    client: &ClusterClient,
    requested_endpoints: &[String],
    auth_token: Option<&str>,
    tls: Option<&UpstreamTlsConfig>,
    timeout: Duration,
) -> DiagnoseReport {
    let mut checks = Vec::new();
    let configured: HashSet<String> = client
        .targets()
        .iter()
        .map(|t| t.rpc_addr.clone())
        .collect();

    let targets: Vec<String> = if requested_endpoints.is_empty() {
        client
            .targets()
            .iter()
            .map(|t| t.rpc_addr.clone())
            .collect()
    } else {
        requested_endpoints.to_vec()
    };

    let mut reachable_count = 0usize;
    let mut leader_id = None;
    let mut cluster_id = None;
    let mut auth_checked = false;

    for ep in &targets {
        let t0 = Instant::now();
        let validated_addr = match validate_target_ssrf(ep, &configured) {
            Ok(sa) => sa,
            Err(err) => {
                checks.push(DiagnosticCheck {
                    step: format!("SSRF & DNS ({ep})"),
                    ok: false,
                    detail: err,
                    duration_ms: t0.elapsed().as_millis() as u64,
                });
                continue;
            }
        };
        checks.push(DiagnosticCheck {
            step: format!("DNS & Policy ({ep})"),
            ok: true,
            detail: "Allowed & resolved".to_string(),
            duration_ms: t0.elapsed().as_millis() as u64,
        });

        let t1 = Instant::now();
        let tls_cfg = client.tls_config();
        let sname = tls.and_then(|t| t.server_name_override.as_deref());
        let mut stream =
            match connect_raw_rpc_addr(validated_addr, ep, tls_cfg.as_ref(), sname, timeout) {
                Ok(s) => {
                    checks.push(DiagnosticCheck {
                        step: format!("TCP/TLS Handshake ({ep})"),
                        ok: true,
                        detail: if tls_cfg.is_some() {
                            "Verified TLS/mTLS connection".to_string()
                        } else {
                            "Connected (plaintext mode)".to_string()
                        },
                        duration_ms: t1.elapsed().as_millis() as u64,
                    });
                    s
                }
                Err(e) => {
                    checks.push(DiagnosticCheck {
                        step: format!("TCP/TLS Handshake ({ep})"),
                        ok: false,
                        detail: e,
                        duration_ms: t1.elapsed().as_millis() as u64,
                    });
                    continue;
                }
            };

        // Never transmit caller RBAC bearer tokens to non-configured endpoints!
        let scoped_token = configured.contains(ep).then_some(auth_token).flatten();

        // Check Auth + Cluster ID once via WhoAmI, and ClusterStatus on node
        if !auth_checked {
            let ta = Instant::now();
            let who_req = WireRequest::WhoAmI {
                protocol_version: WIRE_PROTOCOL_VERSION,
                auth_token: scoped_token.map(str::to_string),
            };
            if write_frame(&mut stream, &who_req).is_ok() {
                if let Ok(WireResponse::WhoAmI {
                    ok,
                    role,
                    cluster_id: cid,
                    error,
                }) = read_frame(&mut stream)
                {
                    auth_checked = true;
                    cluster_id = cid.clone();
                    checks.push(DiagnosticCheck {
                        step: "Auth & Protocol Version".to_string(),
                        ok,
                        detail: if ok {
                            format!(
                                "Protocol v{WIRE_PROTOCOL_VERSION}, Role={}, ClusterId={}",
                                role.unwrap_or_default(),
                                cid.unwrap_or_default()
                            )
                        } else {
                            error.unwrap_or_else(|| "unauthorized".to_string())
                        },
                        duration_ms: ta.elapsed().as_millis() as u64,
                    });
                }
            }
        }

        let ts = Instant::now();
        let st_req = WireRequest::ClusterStatus {
            auth_token: scoped_token.map(str::to_string),
        };
        if write_frame(&mut stream, &st_req).is_ok() {
            match read_frame::<_, WireResponse>(&mut stream) {
                Ok(WireResponse::ClusterStatus {
                    node_id,
                    role,
                    term,
                    commit_index,
                    ..
                }) => {
                    reachable_count += 1;
                    if role == Role::Leader {
                        leader_id = Some(node_id);
                    }
                    checks.push(DiagnosticCheck {
                        step: format!("Node Probe ({ep})"),
                        ok: true,
                        detail: format!(
                            "node-{node_id} role={role:?} term={term} commit={commit_index}"
                        ),
                        duration_ms: ts.elapsed().as_millis() as u64,
                    });
                }
                Ok(WireResponse::Simple { error, .. }) => {
                    checks.push(DiagnosticCheck {
                        step: format!("Node Probe ({ep})"),
                        ok: false,
                        detail: error.unwrap_or_else(|| "rejected".to_string()),
                        duration_ms: ts.elapsed().as_millis() as u64,
                    });
                }
                Ok(other) => {
                    checks.push(DiagnosticCheck {
                        step: format!("Node Probe ({ep})"),
                        ok: false,
                        detail: format!("unexpected response: {other:?}"),
                        duration_ms: ts.elapsed().as_millis() as u64,
                    });
                }
                Err(e) => {
                    checks.push(DiagnosticCheck {
                        step: format!("Node Probe ({ep})"),
                        ok: false,
                        detail: e.to_string(),
                        duration_ms: ts.elapsed().as_millis() as u64,
                    });
                }
            }
        }
    }

    let majority = targets.len() / 2 + 1;
    let quorum_available =
        !targets.is_empty() && reachable_count >= majority && leader_id.is_some();
    checks.push(DiagnosticCheck {
        step: "Quorum & Leader Availability".to_string(),
        ok: quorum_available,
        detail: format!(
            "Reachable {reachable_count}/{} (need {majority}), Leader={:?}",
            targets.len(),
            leader_id
        ),
        duration_ms: 0,
    });

    DiagnoseReport {
        ok: quorum_available,
        leader_id,
        cluster_id,
        quorum_available,
        checks,
    }
}
