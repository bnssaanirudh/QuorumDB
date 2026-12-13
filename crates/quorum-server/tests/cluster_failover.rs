use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::{Duration, Instant};

use quorum_core::raft::Role;
use quorum_core::txn::{PayloadHash, RequestId, RequestStatus};
use quorum_core::types::WriteOp;
use quorum_server::node::{start_node, ServerConfig, ServerHandle};
use quorum_server::protocol::{
    read_frame, write_frame, WireRequest, WireResponse, WIRE_PROTOCOL_VERSION,
};
use tempfile::tempdir;

fn free_addr() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}

fn rpc(addr: SocketAddr, req: &WireRequest) -> WireResponse {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    write_frame(&mut stream, req).unwrap();
    read_frame(&mut stream).unwrap()
}

fn wait_for_leader(addrs: &[SocketAddr], auth_token: Option<&str>) -> (u64, SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        for &addr in addrs {
            if let Ok(mut s) = TcpStream::connect_timeout(&addr, Duration::from_millis(100)) {
                let _ = s.set_read_timeout(Some(Duration::from_millis(300)));
                let req = WireRequest::ClusterStatus {
                    auth_token: auth_token.map(str::to_string),
                };
                if write_frame(&mut s, &req).is_ok() {
                    if let Ok(WireResponse::ClusterStatus {
                        node_id,
                        role: Role::Leader,
                        ..
                    }) = read_frame(&mut s)
                    {
                        return (node_id, addr);
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(40));
    }
    panic!("no Raft leader elected within 5s");
}

#[test]
fn three_node_cluster_failover_idempotent_retry_and_snapshot_restore() {
    let tmp = tempdir().unwrap();
    let a1 = free_addr();
    let a2 = free_addr();
    let a3 = free_addr();
    let addrs = [a1, a2, a3];

    let mut nodes: HashMap<u64, ServerHandle> = HashMap::new();
    for (id, &addr) in [(1u64, &a1), (2u64, &a2), (3u64, &a3)] {
        let mut peers = HashMap::new();
        if id != 1 {
            peers.insert(1, a1);
        }
        if id != 2 {
            peers.insert(2, a2);
        }
        if id != 3 {
            peers.insert(3, a3);
        }
        let h = start_node(ServerConfig {
            node_id: id,
            listen_addr: addr,
            metrics_addr: None,
            peers,
            data_dir: tmp.path().join(format!("n{id}")),
            election_timeout_ms: 150 + id * 60,
            retention_window_ms: 60_000,
            auth_token: Some("secret-ns-token".to_string()),
            ..Default::default()
        })
        .unwrap();
        nodes.insert(id, h);
    }

    // Wait for initial leader election (< 5s).
    let (leader_id, leader_addr) = wait_for_leader(&addrs, Some("secret-ns-token"));

    // Reject unauthenticated client request.
    let unauth = rpc(
        leader_addr,
        &WireRequest::Get {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "ledger".to_string(),
            key: b"A".to_vec(),
            auth_token: None,
        },
    );
    assert!(matches!(unauth, WireResponse::Get { ok: false, .. }));

    // Commit atomic transfer A=90, B=110 with RequestId("tx-100").
    let ops = vec![
        WriteOp::Put {
            key: b"A".to_vec(),
            value: b"90".to_vec(),
        },
        WriteOp::Put {
            key: b"B".to_vec(),
            value: b"110".to_vec(),
        },
    ];
    let payload_hash = PayloadHash::compute_for_ops("ledger", &ops).unwrap();
    let commit_resp = rpc(
        leader_addr,
        &WireRequest::BatchCommit {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "ledger".to_string(),
            request_id: RequestId("tx-100".to_string()),
            payload_hash: payload_hash.clone(),
            operations: ops.clone(),
            auth_token: Some("secret-ns-token".to_string()),
        },
    );
    assert!(matches!(
        commit_resp,
        WireResponse::Txn {
            ok: true,
            status: Some(RequestStatus::Committed { .. }),
            ..
        }
    ));

    // Kill the current leader, wait for a new leader among the surviving two nodes (< 5s).
    nodes.remove(&leader_id).unwrap().shutdown();
    let remaining_addrs: Vec<SocketAddr> = nodes.values().map(ServerHandle::listen_addr).collect();
    let (new_leader_id, new_leader_addr) =
        wait_for_leader(&remaining_addrs, Some("secret-ns-token"));
    assert_ne!(new_leader_id, leader_id);

    // Retry same RequestId("tx-100") on the new leader -> resolves original Committed outcome!
    let retry_resp = rpc(
        new_leader_addr,
        &WireRequest::BatchCommit {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "ledger".to_string(),
            request_id: RequestId("tx-100".to_string()),
            payload_hash: payload_hash.clone(),
            operations: ops,
            auth_token: Some("secret-ns-token".to_string()),
        },
    );
    assert!(matches!(
        retry_resp,
        WireResponse::Txn {
            ok: true,
            status: Some(RequestStatus::Committed { .. }),
            ..
        }
    ));

    // Linearizable read on new leader observes A=90.
    let get_resp = rpc(
        new_leader_addr,
        &WireRequest::Get {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "ledger".to_string(),
            key: b"A".to_vec(),
            auth_token: Some("secret-ns-token".to_string()),
        },
    );
    assert!(matches!(
        get_resp,
        WireResponse::Get {
            ok: true,
            value: Some(ref v),
            ..
        } if v == b"90"
    ));

    // Export snapshot and restore into a fresh node.
    let snap = rpc(
        new_leader_addr,
        &WireRequest::SnapshotExport {
            auth_token: Some("secret-ns-token".to_string()),
        },
    );
    let (entries, digest) = match snap {
        WireResponse::SnapshotExport {
            ok: true,
            entries,
            digest,
            ..
        } => (entries, digest),
        other => panic!("unexpected snapshot response: {other:?}"),
    };

    let restore_addr = free_addr();
    let restore_node = start_node(ServerConfig {
        node_id: 1,
        listen_addr: restore_addr,
        metrics_addr: None,
        peers: HashMap::new(),
        data_dir: tmp.path().join("restored"),
        election_timeout_ms: 200,
        retention_window_ms: 60_000,
        auth_token: Some("secret-ns-token".to_string()),
        ..Default::default()
    })
    .unwrap();

    let restore_resp = rpc(
        restore_addr,
        &WireRequest::SnapshotRestore {
            entries: entries.clone(),
            expected_digest: digest.clone(),
            auth_token: Some("secret-ns-token".to_string()),
        },
    );
    assert!(matches!(
        restore_resp,
        WireResponse::Simple { ok: true, .. }
    ));

    let _ = wait_for_leader(&[restore_addr], Some("secret-ns-token"));
    let verify_snap = rpc(
        restore_addr,
        &WireRequest::SnapshotExport {
            auth_token: Some("secret-ns-token".to_string()),
        },
    );
    assert!(matches!(
        verify_snap,
        WireResponse::SnapshotExport {
            ok: true,
            digest: ref d,
            ..
        } if d == &digest
    ));

    // Verify SnapshotRestore rejects non-empty engine (P0-7).
    let non_empty_restore = rpc(
        restore_addr,
        &WireRequest::SnapshotRestore {
            entries,
            expected_digest: digest,
            auth_token: Some("secret-ns-token".to_string()),
        },
    );
    assert!(matches!(
        non_empty_restore,
        WireResponse::Simple { ok: false, .. }
    ));

    // Verify unauthenticated Raft RPC is rejected and unauth bad protocol_version hides leader_hint.
    let unauth_raft = rpc(
        new_leader_addr,
        &WireRequest::Raft {
            from_node: 1,
            rpc: quorum_core::raft::RaftRpc::RequestVote {
                term: 99,
                candidate_id: 1,
                last_log_index: 0,
                last_log_term: 0,
            },
            auth_token: None,
        },
    );
    assert!(matches!(
        unauth_raft,
        WireResponse::Simple {
            ok: false,
            error: Some(ref e),
        } if e == "unauthorized"
    ));

    let unauth_status = rpc(
        new_leader_addr,
        &WireRequest::TxnStatus {
            protocol_version: 999,
            request_id: RequestId("tx-100".to_string()),
            payload_hash,
            auth_token: None,
        },
    );
    assert!(matches!(
        unauth_status,
        WireResponse::Txn {
            ok: false,
            leader_hint: None,
            error: Some(ref e),
            ..
        } if e == "unauthorized"
    ));

    restore_node.shutdown();
    for (_, h) in nodes {
        h.shutdown();
    }
}
