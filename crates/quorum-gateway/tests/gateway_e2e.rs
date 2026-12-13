use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use quorum_core::raft::Role;
use quorum_gateway::client::{ClusterClient, NodeTarget, UpstreamTlsConfig};
use quorum_gateway::http::{start_gateway, GatewayConfig};
use quorum_server::node::{start_node, ServerConfig, ServerHandle};
use quorum_server::security::{peer_san_dns_name, RbacConfig, TlsSettings};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose,
};
use serde_json::Value;
use tempfile::tempdir;

fn free_addrs<const N: usize>() -> [SocketAddr; N] {
    let listeners: Vec<TcpListener> = (0..N)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    listeners
        .into_iter()
        .map(|l| l.local_addr().unwrap())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap()
}

fn http_call_full(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
    extra_headers: &[(&str, &str)],
) -> (u16, String, String) {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n");
    if let Some(t) = token {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    for (k, v) in extra_headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if let Some(b) = body {
        req.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{b}",
            b.len()
        ));
    } else {
        req.push_str("\r\n");
    }
    s.write_all(req.as_bytes()).unwrap();
    let mut raw = String::new();
    s.read_to_string(&mut raw).unwrap();
    let (head, resp_body) = raw.split_once("\r\n\r\n").unwrap();
    let status = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    (status, head.to_string(), resp_body.to_string())
}

fn http_call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
    extra_headers: &[(&str, &str)],
) -> (u16, String) {
    let (s, _, b) = http_call_full(addr, method, path, token, body, extra_headers);
    (s, b)
}

fn write_cert(
    dir: &Path,
    stem: &str,
    ca: &Certificate,
    ca_key: &KeyPair,
    sans: Vec<String>,
) -> (std::path::PathBuf, std::path::PathBuf) {
    let key = KeyPair::generate().unwrap();
    let mut p = CertificateParams::new(sans).unwrap();
    p.is_ca = IsCa::NoCa;
    p.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    p.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    p.not_before = rcgen::date_time_ymd(2025, 1, 1);
    p.not_after = rcgen::date_time_ymd(2030, 1, 1);
    let cert = p.signed_by(&key, ca, ca_key).unwrap();
    let cp = dir.join(format!("{stem}.crt.pem"));
    let kp = dir.join(format!("{stem}.key.pem"));
    std::fs::write(&cp, cert.pem()).unwrap();
    std::fs::write(&kp, key.serialize_pem()).unwrap();
    (cp, kp)
}

#[test]
fn gateway_rest_explorer_rbac_mtls_and_failover_e2e() {
    let tmp = tempdir().unwrap();
    let certs = tmp.path().join("certs");
    let studio = tmp.path().join("studio");
    std::fs::create_dir_all(&certs).unwrap();
    std::fs::create_dir_all(&studio).unwrap();
    std::fs::write(studio.join("index.html"), "<html>QuorumDB Studio</html>").unwrap();

    let ca_key = KeyPair::generate().unwrap();
    let mut ca_p = CertificateParams::new(vec!["gw-test-ca".to_string()]).unwrap();
    ca_p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_p.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_p.not_before = rcgen::date_time_ymd(2025, 1, 1);
    ca_p.not_after = rcgen::date_time_ymd(2030, 1, 1);
    let ca_cert = ca_p.self_signed(&ca_key).unwrap();
    let ca_path = certs.join("ca.crt.pem");
    std::fs::write(&ca_path, ca_cert.pem()).unwrap();

    let all = free_addrs::<7>();
    let rpc = [all[0], all[1], all[2]];
    let met = [all[3], all[4], all[5]];
    let gw_addr = all[6];

    let rbac = RbacConfig {
        legacy_shared_token: None,
        read_only_tokens: vec!["ro-gw".to_string()],
        read_write_tokens: vec!["rw-gw".to_string()],
        admin_tokens: vec!["adm-gw".to_string()],
        peer_token: Some("peer-gw".to_string()),
    };

    let mut nodes: HashMap<u64, ServerHandle> = HashMap::new();
    for nid in [1u64, 2, 3] {
        let (nc, nk) = write_cert(
            &certs,
            &format!("n{nid}"),
            &ca_cert,
            &ca_key,
            vec![
                peer_san_dns_name(nid),
                "localhost".to_string(),
                "127.0.0.1".to_string(),
            ],
        );
        let mut peers = HashMap::new();
        for pid in [1u64, 2, 3] {
            if pid != nid {
                peers.insert(pid, rpc[(pid - 1) as usize]);
            }
        }
        nodes.insert(
            nid,
            start_node(ServerConfig {
                node_id: nid,
                listen_addr: rpc[(nid - 1) as usize],
                metrics_addr: Some(met[(nid - 1) as usize]),
                peers,
                data_dir: tmp.path().join(format!("n{nid}")),
                election_timeout_ms: 160 + nid * 50,
                rbac: rbac.clone(),
                tls: Some(TlsSettings {
                    ca_cert_path: ca_path.clone(),
                    node_cert_path: nc,
                    node_key_path: nk,
                    require_client_mtls: true,
                }),
                cluster_id: "gw-cluster".to_string(),
                ..Default::default()
            })
            .unwrap(),
        );
    }

    let (gc, gk) = write_cert(
        &certs,
        "gw-client",
        &ca_cert,
        &ca_key,
        vec!["quorumdb-client".to_string(), "127.0.0.1".to_string()],
    );

    let targets: Vec<NodeTarget> = (0..3)
        .map(|i| NodeTarget {
            rpc_addr: rpc[i].to_string(),
            metrics_addr: Some(met[i].to_string()),
        })
        .collect();
    let cli = Arc::new(
        ClusterClient::new(
            targets,
            Some(UpstreamTlsConfig {
                ca_cert: ca_path,
                client_cert: Some(gc),
                client_key: Some(gk),
                server_name_override: Some("127.0.0.1".to_string()),
            }),
            Duration::from_secs(3),
        )
        .unwrap(),
    );
    let gw = start_gateway(
        GatewayConfig::simple(gw_addr, Some(studio), Some("*".to_string())),
        cli,
    )
    .unwrap();
    let gw_listen = gw.listen_addr();

    // Wait for leader via REST /v1/health.
    let mut leader1: Option<u64> = None;
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        let (code, body) = http_call(gw_listen, "GET", "/v1/health", Some("ro-gw"), None, &[]);
        if code == 200 {
            let v: Value = serde_json::from_str(&body).unwrap();
            if let Some(lid) = v["leader_id"].as_u64() {
                leader1 = Some(lid);
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let l1 = leader1.expect("gateway sees elected leader");

    // Static Studio & path traversal protection.
    let (sc, sb) = http_call(gw_listen, "GET", "/studio/", None, None, &[]);
    assert_eq!(sc, 200);
    assert!(sb.contains("QuorumDB Studio"));
    let (tc, _) = http_call(
        gw_listen,
        "GET",
        "/studio/../../Cargo.toml",
        None,
        None,
        &[],
    );
    assert!(tc == 403 || tc == 404);

    // Cookie session auth + CSRF enforcement + Role verification.
    let (c_login, h_login, b_login) = http_call_full(
        gw_listen,
        "POST",
        "/v1/auth/session",
        None,
        Some(r#"{"token":"rw-gw"}"#),
        &[],
    );
    assert_eq!(c_login, 200, "{b_login}");
    let v_login: Value = serde_json::from_str(&b_login).unwrap();
    assert_eq!(v_login["role"], "ReadWrite");
    let csrf_tok = v_login["csrf_token"].as_str().unwrap().to_string();
    let cookie_line = h_login
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("set-cookie:"))
        .unwrap();
    assert!(cookie_line.contains("HttpOnly"));
    let cookie_kv = cookie_line
        .split_once(':')
        .unwrap()
        .1
        .split(';')
        .next()
        .unwrap()
        .trim()
        .to_string();

    // Missing X-CSRF-Token on cookie-authenticated mutation MUST return 403.
    let (c_nocsrf, _) = http_call(
        gw_listen,
        "PUT",
        "/v1/kv/app/csrf_check",
        None,
        Some(r#"{"value":"no"}"#),
        &[("Cookie", &cookie_kv)],
    );
    assert_eq!(c_nocsrf, 403);

    // Valid Cookie + X-CSRF-Token succeeds.
    let (c_csrf, _) = http_call(
        gw_listen,
        "PUT",
        "/v1/kv/app/csrf_check",
        None,
        Some(r#"{"value":"ok"}"#),
        &[("Cookie", &cookie_kv), ("X-CSRF-Token", &csrf_tok)],
    );
    assert_eq!(c_csrf, 200);

    // Adversarial security checks: anonymous endpoints must not expose topology or run diagnostics/SSE;
    // Cookie + dummy Bearer on logout must still require X-CSRF-Token.
    let (c_anon_diag, _) = http_call(
        gw_listen,
        "POST",
        "/v1/connections/diagnose",
        None,
        Some(r#"{"endpoints":["127.0.0.1:80"]}"#),
        &[],
    );
    assert_eq!(c_anon_diag, 401);
    let (c_anon_sse, _) = http_call(gw_listen, "GET", "/v1/events/stream", None, None, &[]);
    assert_eq!(c_anon_sse, 401);
    let (c_anon_for, _) = http_call(gw_listen, "GET", "/v1/storage/forensics", None, None, &[]);
    assert_eq!(c_anon_for, 401);
    let (c_anon_h, b_anon_h) = http_call(gw_listen, "GET", "/v1/health", None, None, &[]);
    assert_eq!(c_anon_h, 200);
    assert!(!b_anon_h.contains("\"nodes\""));
    let (c_logout_bypass, _) = http_call(
        gw_listen,
        "DELETE",
        "/v1/auth/session",
        Some("dummy-bearer"),
        None,
        &[("Cookie", &cookie_kv)],
    );
    assert_eq!(c_logout_bypass, 403);

    // SSRF Protection on /v1/connections/diagnose.
    let (c_ssrf, b_ssrf) = http_call(
        gw_listen,
        "POST",
        "/v1/connections/diagnose",
        Some("ro-gw"),
        Some(r#"{"endpoints":["169.254.169.254:80"]}"#),
        &[],
    );
    assert_eq!(c_ssrf, 200);
    assert_eq!(serde_json::from_str::<Value>(&b_ssrf).unwrap()["ok"], false);

    // Native Query Workbench (/v1/command) + Namespace discovery (/v1/namespaces).
    let (c_cmd, b_cmd) = http_call(
        gw_listen,
        "POST",
        "/v1/command",
        Some("rw-gw"),
        Some(r#"{"namespace":"app","command":"PUT cmd:1 \"hello-native\""}"#),
        &[],
    );
    assert_eq!(c_cmd, 200, "{b_cmd}");
    let (c_ns, b_ns) = http_call(gw_listen, "GET", "/v1/namespaces", Some("ro-gw"), None, &[]);
    assert_eq!(c_ns, 200, "{b_ns}");
    assert!(b_ns.contains("\"app\""));

    // Admin audit trail: RO denied (403), Admin allowed (200).
    let (c_aud_ro, _) = http_call(gw_listen, "GET", "/v1/audit", Some("ro-gw"), None, &[]);
    assert_eq!(c_aud_ro, 403);
    let (c_aud_adm, b_aud_adm) =
        http_call(gw_listen, "GET", "/v1/audit", Some("adm-gw"), None, &[]);
    assert_eq!(c_aud_adm, 200, "{b_aud_adm}");

    // RBAC over REST: RO denied PUT, RW succeeds PUT + idempotency + batch + scan pagination.
    let (c_ro, _) = http_call(
        gw_listen,
        "PUT",
        "/v1/kv/app/user:1",
        Some("ro-gw"),
        Some(r#"{"value":"alice"}"#),
        &[],
    );
    assert_eq!(c_ro, 403);

    let (c_put, b_put) = http_call(
        gw_listen,
        "PUT",
        "/v1/kv/app/user:1",
        Some("rw-gw"),
        Some(r#"{"value":"alice"}"#),
        &[("Idempotency-Key", "rest-tx-1")],
    );
    assert_eq!(c_put, 200, "{b_put}");
    let v_put: Value = serde_json::from_str(&b_put).unwrap();
    let phash = v_put["payload_hash"].as_str().unwrap();

    let (c_batch, _) = http_call(
        gw_listen,
        "POST",
        "/v1/kv/app/batch",
        Some("rw-gw"),
        Some(
            r#"{"ops":[{"op":"put","key":"user:2","value":"bob"},{"op":"put","key":"user:3","value":"carol"},{"op":"put","key":"other:1","value":"z"}]}"#,
        ),
        &[],
    );
    assert_eq!(c_batch, 200);

    // Paginated Data Explorer scan (`prefix=user:&limit=2` -> 2 items + cursor -> 1 item).
    let (c_s1, b_s1) = http_call(
        gw_listen,
        "GET",
        "/v1/kv/app?prefix=user:&limit=2",
        Some("ro-gw"),
        None,
        &[],
    );
    assert_eq!(c_s1, 200, "{b_s1}");
    let vs1: Value = serde_json::from_str(&b_s1).unwrap();
    assert_eq!(vs1["count"], 2);
    assert_eq!(vs1["has_more"], true);
    let cursor = vs1["next_cursor_b64"].as_str().unwrap();

    let (c_s2, b_s2) = http_call(
        gw_listen,
        "GET",
        &format!("/v1/kv/app?prefix=user:&limit=2&cursor_b64={cursor}"),
        Some("ro-gw"),
        None,
        &[],
    );
    assert_eq!(c_s2, 200, "{b_s2}");
    let vs2: Value = serde_json::from_str(&b_s2).unwrap();
    assert_eq!(vs2["count"], 1);
    assert_eq!(vs2["has_more"], false);
    assert_eq!(vs2["entries"][0]["value_utf8"], "carol");

    // TxnStatus via REST.
    let (c_tx, b_tx) = http_call(
        gw_listen,
        "GET",
        &format!("/v1/txn/rest-tx-1?payload_hash={phash}"),
        Some("ro-gw"),
        None,
        &[],
    );
    assert_eq!(c_tx, 200, "{b_tx}");

    // Snapshot export requires Admin role (RW rejected, Admin allowed).
    let (c_rw_exp, _) = http_call(
        gw_listen,
        "POST",
        "/v1/snapshots/export",
        Some("rw-gw"),
        Some("{}"),
        &[],
    );
    assert_eq!(c_rw_exp, 403);
    let (c_adm_exp, b_adm_exp) = http_call(
        gw_listen,
        "POST",
        "/v1/snapshots/export",
        Some("adm-gw"),
        Some("{}"),
        &[],
    );
    assert_eq!(c_adm_exp, 200, "{b_adm_exp}");

    // Kill leader -> gateway retries & serves GET + DELETE seamlessly across failover!
    nodes.remove(&l1).unwrap().shutdown();
    std::thread::sleep(Duration::from_millis(600));
    let (c_get, b_get) = http_call(
        gw_listen,
        "GET",
        "/v1/kv/app/user:1",
        Some("ro-gw"),
        None,
        &[],
    );
    assert_eq!(c_get, 200, "{b_get}");
    assert_eq!(
        serde_json::from_str::<Value>(&b_get).unwrap()["value_utf8"],
        "alice"
    );

    let (c_del, _) = http_call(
        gw_listen,
        "DELETE",
        "/v1/kv/app/user:1",
        Some("rw-gw"),
        None,
        &[],
    );
    assert_eq!(c_del, 200);
    let (c_gone, _) = http_call(
        gw_listen,
        "GET",
        "/v1/kv/app/user:1",
        Some("ro-gw"),
        None,
        &[],
    );
    assert_eq!(c_gone, 404);

    // Check /v1/cluster/status role reporting.
    let (c_st, b_st) = http_call(
        gw_listen,
        "GET",
        "/v1/cluster/status",
        Some("adm-gw"),
        None,
        &[],
    );
    assert_eq!(c_st, 200);
    let vst: Value = serde_json::from_str(&b_st).unwrap();
    let live_leaders = vst["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|n| n["role"].as_str() == Some("Leader"))
        .count();
    assert_eq!(live_leaders, 1);
    let _ = Role::Leader;

    gw.shutdown();
    for (_, h) in nodes {
        h.shutdown();
    }
}
