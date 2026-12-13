use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use quorum_core::raft::{RaftRpc, Role};
use quorum_core::txn::{PayloadHash, RequestId};
use quorum_core::types::WriteOp;
use quorum_server::node::{start_node, ServerConfig, ServerHandle};
use quorum_server::protocol::{
    read_frame, write_frame, WireRequest, WireResponse, MAX_FRAME_BYTES, WIRE_PROTOCOL_VERSION,
};
use quorum_server::security::{load_certs, peer_san_dns_name, RbacConfig, TlsSettings};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose,
};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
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

struct GeneratedCa {
    cert: Certificate,
    key: KeyPair,
    pem: String,
}

fn make_ca(cn: &str) -> GeneratedCa {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(vec![cn.to_string()]).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    params.not_before = rcgen::date_time_ymd(2025, 1, 1);
    params.not_after = rcgen::date_time_ymd(2030, 1, 1);
    let cert = params.self_signed(&key).unwrap();
    let pem = cert.pem();
    GeneratedCa { cert, key, pem }
}

fn write_signed_cert(
    dir: &Path,
    stem: &str,
    ca: &GeneratedCa,
    sans: Vec<String>,
    expired: bool,
) -> (PathBuf, PathBuf) {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(sans).unwrap();
    params.is_ca = IsCa::NoCa;
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    if expired {
        params.not_before = rcgen::date_time_ymd(2020, 1, 1);
        params.not_after = rcgen::date_time_ymd(2021, 1, 1);
    } else {
        params.not_before = rcgen::date_time_ymd(2025, 1, 1);
        params.not_after = rcgen::date_time_ymd(2030, 1, 1);
    }
    let cert = params.signed_by(&key, &ca.cert, &ca.key).unwrap();
    let cert_path = dir.join(format!("{stem}.crt.pem"));
    let key_path = dir.join(format!("{stem}.key.pem"));
    std::fs::write(&cert_path, cert.pem()).unwrap();
    std::fs::write(&key_path, key.serialize_pem()).unwrap();
    (cert_path, key_path)
}

fn build_client_tls_config(
    ca_path: &Path,
    client_cert: Option<(&Path, &Path)>,
) -> Arc<ClientConfig> {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut roots = RootCertStore::empty();
    for c in load_certs(ca_path).unwrap() {
        roots.add(c).unwrap();
    }
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let cfg = match client_cert {
        Some((cert_p, key_p)) => {
            let certs = load_certs(cert_p).unwrap();
            let key = quorum_server::security::load_private_key(key_p).unwrap();
            builder.with_client_auth_cert(certs, key).unwrap()
        }
        None => builder.with_no_client_auth(),
    };
    Arc::new(cfg)
}

fn tls_rpc(
    addr: SocketAddr,
    tls_cfg: &Arc<ClientConfig>,
    server_name: &str,
    req: &WireRequest,
) -> Result<WireResponse, String> {
    let raw = TcpStream::connect_timeout(&addr, Duration::from_secs(2))
        .map_err(|e| format!("connect: {e}"))?;
    raw.set_read_timeout(Some(Duration::from_secs(4))).unwrap();
    raw.set_write_timeout(Some(Duration::from_secs(4))).unwrap();
    let sname = ServerName::try_from(server_name.to_string()).unwrap();
    let conn =
        ClientConnection::new(Arc::clone(tls_cfg), sname).map_err(|e| format!("tls init: {e}"))?;
    let mut stream = StreamOwned::new(conn, raw);
    write_frame(&mut stream, req).map_err(|e| format!("write: {e}"))?;
    read_frame(&mut stream).map_err(|e| format!("read: {e}"))
}

fn wait_for_leader_tls(
    addrs: &[SocketAddr],
    tls_cfg: &Arc<ClientConfig>,
    token: &str,
) -> (u64, SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        for &addr in addrs {
            if let Ok(WireResponse::ClusterStatus {
                node_id,
                role: Role::Leader,
                ..
            }) = tls_rpc(
                addr,
                tls_cfg,
                "127.0.0.1",
                &WireRequest::ClusterStatus {
                    auth_token: Some(token.to_string()),
                },
            ) {
                return (node_id, addr);
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("no TLS Raft leader elected within 8s");
}

#[test]
fn mtls_rbac_peer_identity_binding_and_failover_enforcement() {
    let tmp = tempdir().unwrap();
    let cert_dir = tmp.path().join("certs");
    std::fs::create_dir_all(&cert_dir).unwrap();

    let ca = make_ca("quorumdb-test-ca");
    let ca_path = cert_dir.join("ca.crt.pem");
    std::fs::write(&ca_path, &ca.pem).unwrap();

    let rogue_ca = make_ca("rogue-ca");
    let rogue_ca_path = cert_dir.join("rogue-ca.crt.pem");
    std::fs::write(&rogue_ca_path, &rogue_ca.pem).unwrap();

    let all_addrs: [SocketAddr; 6] = free_addrs();
    let addrs = [all_addrs[0], all_addrs[1], all_addrs[2]];
    let maddrs = [all_addrs[3], all_addrs[4], all_addrs[5]];

    let mut node_certs = HashMap::new();
    for nid in [1u64, 2, 3] {
        node_certs.insert(
            nid,
            write_signed_cert(
                &cert_dir,
                &format!("node{nid}"),
                &ca,
                vec![
                    peer_san_dns_name(nid),
                    "localhost".to_string(),
                    "127.0.0.1".to_string(),
                ],
                false,
            ),
        );
    }

    let (client_cert, client_key) = write_signed_cert(
        &cert_dir,
        "client",
        &ca,
        vec!["quorumdb-client".to_string(), "127.0.0.1".to_string()],
        false,
    );
    let (rogue_cert, rogue_key) = write_signed_cert(
        &cert_dir,
        "rogue-client",
        &rogue_ca,
        vec!["quorumdb-client".to_string(), "127.0.0.1".to_string()],
        false,
    );
    let (expired_cert, expired_key) = write_signed_cert(
        &cert_dir,
        "expired-client",
        &ca,
        vec!["quorumdb-client".to_string(), "127.0.0.1".to_string()],
        true,
    );

    let rbac = RbacConfig {
        legacy_shared_token: None,
        read_only_tokens: vec!["ro-tok".to_string()],
        read_write_tokens: vec!["rw-tok".to_string()],
        admin_tokens: vec!["adm-tok".to_string()],
        peer_token: Some("peer-tok".to_string()),
    };

    let mut nodes: HashMap<u64, ServerHandle> = HashMap::new();
    for nid in [1u64, 2, 3] {
        let mut peers = HashMap::new();
        for pid in [1u64, 2, 3] {
            if pid != nid {
                peers.insert(pid, addrs[(pid - 1) as usize]);
            }
        }
        let (nc, nk) = node_certs.get(&nid).unwrap();
        nodes.insert(
            nid,
            start_node(ServerConfig {
                node_id: nid,
                listen_addr: addrs[(nid - 1) as usize],
                metrics_addr: Some(maddrs[(nid - 1) as usize]),
                peers,
                data_dir: tmp.path().join(format!("n{nid}")),
                election_timeout_ms: 150 + nid * 50,
                retention_window_ms: 120_000,
                auth_token: None,
                rbac: rbac.clone(),
                tls: Some(TlsSettings {
                    ca_cert_path: ca_path.clone(),
                    node_cert_path: nc.clone(),
                    node_key_path: nk.clone(),
                    require_client_mtls: true,
                }),
                cluster_id: "tls-cluster".to_string(),
                ..Default::default()
            })
            .unwrap(),
        );
    }

    let valid_client_tls = build_client_tls_config(&ca_path, Some((&client_cert, &client_key)));
    let (leader1, leader1_addr) = wait_for_leader_tls(&addrs, &valid_client_tls, "ro-tok");

    // 1. RW token commits, RO token reads; RO token rejected on writes; RW token rejected on admin export.
    let ops = vec![WriteOp::Put {
        key: b"acct:1".to_vec(),
        value: b"500".to_vec(),
    }];
    let hash = PayloadHash::compute_for_ops("bank", &ops).unwrap();

    let ro_write = tls_rpc(
        leader1_addr,
        &valid_client_tls,
        "127.0.0.1",
        &WireRequest::BatchCommit {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "bank".to_string(),
            request_id: RequestId("g05-ro-fail".to_string()),
            payload_hash: hash.clone(),
            operations: ops.clone(),
            auth_token: Some("ro-tok".to_string()),
        },
    )
    .unwrap();
    assert!(
        matches!(ro_write, WireResponse::Txn { ok: false, .. }),
        "{ro_write:?}"
    );

    let rw_write = tls_rpc(
        leader1_addr,
        &valid_client_tls,
        "127.0.0.1",
        &WireRequest::BatchCommit {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "bank".to_string(),
            request_id: RequestId("g05-rw-ok".to_string()),
            payload_hash: hash,
            operations: ops,
            auth_token: Some("rw-tok".to_string()),
        },
    )
    .unwrap();
    assert!(
        matches!(rw_write, WireResponse::Txn { ok: true, .. }),
        "{rw_write:?}"
    );

    let ro_read = tls_rpc(
        leader1_addr,
        &valid_client_tls,
        "127.0.0.1",
        &WireRequest::Get {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "bank".to_string(),
            key: b"acct:1".to_vec(),
            auth_token: Some("ro-tok".to_string()),
        },
    )
    .unwrap();
    assert!(
        matches!(ro_read, WireResponse::Get { ok: true, value: Some(ref v), .. } if v == b"500"),
        "{ro_read:?}"
    );

    let rw_admin = tls_rpc(
        leader1_addr,
        &valid_client_tls,
        "127.0.0.1",
        &WireRequest::SnapshotExport {
            auth_token: Some("rw-tok".to_string()),
        },
    )
    .unwrap();
    assert!(
        matches!(rw_admin, WireResponse::SnapshotExport { ok: false, .. }),
        "{rw_admin:?}"
    );

    let adm_export = tls_rpc(
        leader1_addr,
        &valid_client_tls,
        "127.0.0.1",
        &WireRequest::SnapshotExport {
            auth_token: Some("adm-tok".to_string()),
        },
    )
    .unwrap();
    assert!(
        matches!(adm_export, WireResponse::SnapshotExport { ok: true, .. }),
        "{adm_export:?}"
    );

    // Peer token MUST NOT be accepted for client Get/BatchCommit.
    let peer_as_client = tls_rpc(
        leader1_addr,
        &valid_client_tls,
        "127.0.0.1",
        &WireRequest::Get {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "bank".to_string(),
            key: b"acct:1".to_vec(),
            auth_token: Some("peer-tok".to_string()),
        },
    )
    .unwrap();
    assert!(
        matches!(peer_as_client, WireResponse::Get { ok: false, .. }),
        "{peer_as_client:?}"
    );

    // 2. Peer SAN impersonation blocked: connect with node-1's cert and claim `from_node: 2`.
    let (n1c, n1k) = node_certs.get(&1).unwrap();
    let n1_tls = build_client_tls_config(&ca_path, Some((n1c, n1k)));
    let target_peer = if leader1 == 1 { 2 } else { leader1 };
    let target_addr = addrs[(target_peer - 1) as usize];
    let impersonate = tls_rpc(
        target_addr,
        &n1_tls,
        &peer_san_dns_name(target_peer),
        &WireRequest::Raft {
            from_node: 2,
            rpc: RaftRpc::RequestVote {
                term: 999,
                candidate_id: 2,
                last_log_index: 0,
                last_log_term: 0,
            },
            auth_token: Some("peer-tok".to_string()),
        },
    )
    .unwrap();
    assert!(
        matches!(impersonate, WireResponse::Simple { ok: false, .. }),
        "{impersonate:?}"
    );

    // 3. Reject missing client cert, rogue CA client cert, expired cert, and wrong server CA.
    let no_cert_tls = build_client_tls_config(&ca_path, None);
    assert!(tls_rpc(
        leader1_addr,
        &no_cert_tls,
        "127.0.0.1",
        &WireRequest::ClusterStatus {
            auth_token: Some("ro-tok".to_string())
        }
    )
    .is_err());

    let rogue_client_tls = build_client_tls_config(&ca_path, Some((&rogue_cert, &rogue_key)));
    assert!(tls_rpc(
        leader1_addr,
        &rogue_client_tls,
        "127.0.0.1",
        &WireRequest::ClusterStatus {
            auth_token: Some("ro-tok".to_string())
        }
    )
    .is_err());

    let expired_client_tls = build_client_tls_config(&ca_path, Some((&expired_cert, &expired_key)));
    assert!(tls_rpc(
        leader1_addr,
        &expired_client_tls,
        "127.0.0.1",
        &WireRequest::ClusterStatus {
            auth_token: Some("ro-tok".to_string())
        }
    )
    .is_err());

    let wrong_server_ca_tls =
        build_client_tls_config(&rogue_ca_path, Some((&client_cert, &client_key)));
    assert!(tls_rpc(
        leader1_addr,
        &wrong_server_ca_tls,
        "127.0.0.1",
        &WireRequest::ClusterStatus {
            auth_token: Some("ro-tok".to_string())
        }
    )
    .is_err());

    // 4. HTTP /metrics enforces Admin token (unauth & RO rejected, Admin allowed).
    let maddr = maddrs[(leader1 - 1) as usize];
    let http_get = |token: Option<&str>| -> String {
        let mut s = TcpStream::connect_timeout(&maddr, Duration::from_secs(1)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let req = match token {
            Some(t) => format!(
                "GET /metrics HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {t}\r\nConnection: close\r\n\r\n"
            ),
            None => "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".to_string(),
        };
        s.write_all(req.as_bytes()).unwrap();
        let mut raw = String::new();
        let _ = s.read_to_string(&mut raw);
        raw
    };
    assert!(http_get(None).starts_with("HTTP/1.1 401"));
    assert!(http_get(Some("ro-tok")).starts_with("HTTP/1.1 403"));
    let ok_metrics = http_get(Some("adm-tok"));
    assert!(ok_metrics.starts_with("HTTP/1.1 200"));
    assert!(ok_metrics.contains("quorum_raft_term"));

    // 5. Malformed & oversized frames over TLS and raw plaintext junk against TLS listener do not crash node.
    {
        let mut raw = TcpStream::connect_timeout(&leader1_addr, Duration::from_secs(1)).unwrap();
        let _ = raw.write_all(&(MAX_FRAME_BYTES as u32 + 128).to_le_bytes());
        let _ = raw.write_all(b"not-tls-or-valid");
    }
    {
        let sock = TcpStream::connect_timeout(&leader1_addr, Duration::from_secs(1)).unwrap();
        let sname = ServerName::try_from("127.0.0.1".to_string()).unwrap();
        let conn = ClientConnection::new(Arc::clone(&valid_client_tls), sname).unwrap();
        let mut stream = StreamOwned::new(conn, sock);
        let garbage = b"{not valid json";
        let _ = stream.write_all(&(garbage.len() as u32).to_le_bytes());
        let _ = stream.write_all(garbage);
        let _ = stream.flush();
    }
    // Partial-frame read timeout MUST drop stalled socket cleanly instead of desyncing subsequent framing.
    {
        let sock = TcpStream::connect_timeout(&leader1_addr, Duration::from_secs(1)).unwrap();
        let sname = ServerName::try_from("127.0.0.1".to_string()).unwrap();
        let conn = ClientConnection::new(Arc::clone(&valid_client_tls), sname).unwrap();
        let mut stream = StreamOwned::new(conn, sock);
        // Header claims 64 bytes, only send 5 bytes and stall >500ms server read timeout.
        stream.write_all(&64u32.to_le_bytes()).unwrap();
        stream.write_all(b"12345").unwrap();
        stream.flush().unwrap();
        std::thread::sleep(Duration::from_millis(650));
        // Server must close connection rather than looping into read_frame and parsing payload bytes as header.
        let _ = stream.write_all(&[0x41u8; 59]);
        let _ = stream.flush();
        let follow = read_frame::<_, WireResponse>(&mut stream);
        assert!(
            follow.is_err(),
            "partial-frame timeout connection must close: {follow:?}"
        );
    }

    // 6. Failover under full mTLS + RBAC keeps committed state intact.
    nodes.remove(&leader1).unwrap().shutdown();
    let remaining: Vec<SocketAddr> = [1u64, 2, 3]
        .into_iter()
        .filter(|&id| id != leader1)
        .map(|id| addrs[(id - 1) as usize])
        .collect();
    let (_leader2, leader2_addr) = wait_for_leader_tls(&remaining, &valid_client_tls, "ro-tok");
    let post_failover_read = tls_rpc(
        leader2_addr,
        &valid_client_tls,
        "127.0.0.1",
        &WireRequest::Get {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "bank".to_string(),
            key: b"acct:1".to_vec(),
            auth_token: Some("ro-tok".to_string()),
        },
    )
    .unwrap();
    assert!(
        matches!(post_failover_read, WireResponse::Get { ok: true, value: Some(ref v), .. } if v == b"500"),
        "{post_failover_read:?}"
    );
}
