use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::{Duration, Instant};

use quorum_core::raft::Role;
use quorum_core::txn::{PayloadHash, RequestId};
use quorum_core::types::WriteOp;
use quorum_server::node::{start_node, ServerConfig, ServerHandle};
use quorum_server::protocol::{
    read_frame, write_frame, WireRequest, WireResponse, WIRE_PROTOCOL_VERSION,
};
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

fn rpc(addr: SocketAddr, req: &WireRequest) -> WireResponse {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    write_frame(&mut stream, req).unwrap();
    read_frame(&mut stream).unwrap()
}

fn wait_for_leader(addrs: &[SocketAddr], auth: Option<&str>) -> (u64, SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        for &addr in addrs {
            if let Ok(mut s) = TcpStream::connect_timeout(&addr, Duration::from_millis(100)) {
                let _ = s.set_read_timeout(Some(Duration::from_millis(300)));
                let req = WireRequest::ClusterStatus {
                    auth_token: auth.map(str::to_string),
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
    panic!("no leader elected within 8s");
}

fn try_commit(
    addr: SocketAddr,
    req_id: &str,
    key: &[u8],
    val: &[u8],
    auth: Option<&str>,
) -> WireResponse {
    let ops = vec![WriteOp::Put {
        key: key.to_vec(),
        value: val.to_vec(),
    }];
    let hash = PayloadHash::compute_for_ops("app", &ops).unwrap();
    rpc(
        addr,
        &WireRequest::BatchCommit {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "app".to_string(),
            request_id: RequestId(req_id.to_string()),
            payload_hash: hash,
            operations: ops,
            auth_token: auth.map(str::to_string),
        },
    )
}

#[test]
fn five_node_cluster_tolerates_two_failures_and_rejects_minority() {
    let tmp = tempdir().unwrap();
    let addrs: [SocketAddr; 5] = free_addrs();
    let specs = [
        (1u64, addrs[0]),
        (2u64, addrs[1]),
        (3u64, addrs[2]),
        (4u64, addrs[3]),
        (5u64, addrs[4]),
    ];

    let mut nodes: HashMap<u64, ServerHandle> = HashMap::new();
    for &(id, addr) in &specs {
        let mut peers = HashMap::new();
        for &(pid, pa) in &specs {
            if pid != id {
                peers.insert(pid, pa);
            }
        }
        let h = start_node(ServerConfig {
            node_id: id,
            listen_addr: addr,
            peers,
            data_dir: tmp.path().join(format!("n{id}")),
            election_timeout_ms: 160 + id * 45,
            retention_window_ms: 120_000,
            auth_token: Some("tok-f04".to_string()),
            cluster_id: "five-node-cluster".to_string(),
            ..Default::default()
        })
        .unwrap();
        nodes.insert(id, h);
    }

    // Commit on healthy 5-node cluster.
    let (leader1, leader1_addr) = wait_for_leader(&addrs, Some("tok-f04"));
    let r1 = try_commit(leader1_addr, "tx-5-0", b"k0", b"v0", Some("tok-f04"));
    assert!(matches!(r1, WireResponse::Txn { ok: true, .. }), "{r1:?}");

    // Kill two non-leader followers (3 of 5 nodes live -> majority quorum still works).
    let followers: Vec<u64> = (1..=5).filter(|&id| id != leader1).collect();
    nodes.remove(&followers[0]).unwrap().shutdown();
    nodes.remove(&followers[1]).unwrap().shutdown();
    let three_live_addrs: Vec<SocketAddr> = [leader1, followers[2], followers[3]]
        .iter()
        .map(|&id| addrs[(id - 1) as usize])
        .collect();

    let mut committed_3_of_5 = false;
    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline {
        for &a in &three_live_addrs {
            if let WireResponse::Txn { ok: true, .. } =
                try_commit(a, "tx-3of5", b"k1", b"v1", Some("tok-f04"))
            {
                committed_3_of_5 = true;
                break;
            }
        }
        if committed_3_of_5 {
            break;
        }
        std::thread::sleep(Duration::from_millis(60));
    }
    assert!(committed_3_of_5, "3 of 5 live nodes failed to reach quorum");

    // Kill a third follower (only 2 of 5 live -> minority MUST NOT commit writes).
    nodes.remove(&followers[2]).unwrap().shutdown();
    let two_live_addrs = [
        addrs[(leader1 - 1) as usize],
        addrs[(followers[3] - 1) as usize],
    ];
    std::thread::sleep(Duration::from_millis(250));
    for &a in &two_live_addrs {
        let resp = try_commit(a, "tx-2of5-minority", b"k_bad", b"bad", Some("tok-f04"));
        assert!(
            matches!(resp, WireResponse::Txn { ok: false, .. }),
            "2-of-5 minority unexpectedly committed: {resp:?}"
        );
    }

    // Restart one stopped follower (back to 3 of 5 live) -> cluster recovers & catches up.
    let restart_id = followers[0];
    let mut restart_peers = HashMap::new();
    for &(pid, pa) in &specs {
        if pid != restart_id {
            restart_peers.insert(pid, pa);
        }
    }
    nodes.insert(
        restart_id,
        start_node(ServerConfig {
            node_id: restart_id,
            listen_addr: addrs[(restart_id - 1) as usize],
            peers: restart_peers,
            data_dir: tmp.path().join(format!("n{restart_id}")),
            election_timeout_ms: 160 + restart_id * 45,
            retention_window_ms: 120_000,
            auth_token: Some("tok-f04".to_string()),
            cluster_id: "five-node-cluster".to_string(),
            ..Default::default()
        })
        .unwrap(),
    );

    let recovered_addrs = [
        two_live_addrs[0],
        two_live_addrs[1],
        addrs[(restart_id - 1) as usize],
    ];
    let (_new_leader, new_leader_addr) = wait_for_leader(&recovered_addrs, Some("tok-f04"));
    let mut recovered_commit = false;
    let rec_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < rec_deadline {
        if let WireResponse::Txn { ok: true, .. } = try_commit(
            new_leader_addr,
            "tx-recovered-3of5",
            b"k2",
            b"v2",
            Some("tok-f04"),
        ) {
            recovered_commit = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(60));
    }
    assert!(
        recovered_commit,
        "cluster failed to recover after returning to 3/5 nodes"
    );
}

#[test]
fn static_membership_rejects_invalid_sizes_duplicates_and_incompatible_restarts() {
    let tmp = tempdir().unwrap();

    // Reject 2-node cluster.
    let [a1, a2, p2, p3, bad3, bad4] = free_addrs::<6>();
    let err2 = start_node(ServerConfig {
        node_id: 1,
        listen_addr: a1,
        peers: HashMap::from([(2, a2)]),
        data_dir: tmp.path().join("bad2"),
        cluster_id: "c2".to_string(),
        ..Default::default()
    })
    .map(|_| ())
    .unwrap_err();
    assert!(err2.contains("unsupported static cluster size"), "{err2}");

    // Reject 4-node cluster.
    let err4 = start_node(ServerConfig {
        node_id: 1,
        listen_addr: a1,
        peers: HashMap::from([(2, a2), (3, bad3), (4, bad4)]),
        data_dir: tmp.path().join("bad4"),
        cluster_id: "c4".to_string(),
        ..Default::default()
    })
    .map(|_| ())
    .unwrap_err();
    assert!(err4.contains("unsupported static cluster size"), "{err4}");

    // Reject node_id=0 and self-id inside peers.
    let err0 = start_node(ServerConfig {
        node_id: 0,
        listen_addr: a1,
        data_dir: tmp.path().join("bad0"),
        cluster_id: "c0".to_string(),
        ..Default::default()
    })
    .map(|_| ())
    .unwrap_err();
    assert!(err0.contains("node_id"), "{err0}");

    // Reject self-id inside peers map.
    let err_self = start_node(ServerConfig {
        node_id: 1,
        listen_addr: a1,
        peers: HashMap::from([(1, a2), (2, bad3)]),
        data_dir: tmp.path().join("badself"),
        cluster_id: "cself".to_string(),
        ..Default::default()
    })
    .map(|_| ())
    .unwrap_err();
    assert!(
        err_self.contains("self node_id") || err_self.contains("peer"),
        "{err_self}"
    );

    // Reject duplicate endpoint across peers.
    let dup_addr = bad4;
    let err_dup = start_node(ServerConfig {
        node_id: 1,
        listen_addr: a1,
        peers: HashMap::from([(2, dup_addr), (3, dup_addr)]),
        data_dir: tmp.path().join("baddup"),
        cluster_id: "cdup".to_string(),
        ..Default::default()
    })
    .map(|_| ())
    .unwrap_err();
    assert!(err_dup.contains("duplicate peer address"), "{err_dup}");

    // Start valid 3-node member using DNS hostname endpoint `localhost:<port>`, stop, then restart with altered peer.
    let h = start_node(ServerConfig {
        node_id: 1,
        listen_addr: a1,
        peer_endpoints: HashMap::from([
            (2, format!("localhost:{}", p2.port())),
            (3, format!("127.0.0.1:{}", p3.port())),
        ]),
        data_dir: tmp.path().join("n1_dns"),
        cluster_id: "dns-cluster".to_string(),
        ..Default::default()
    })
    .unwrap();
    h.shutdown();

    // Restart with incompatible cluster_id.
    let err_cid = start_node(ServerConfig {
        node_id: 1,
        listen_addr: a1,
        peer_endpoints: HashMap::from([
            (2, format!("localhost:{}", p2.port())),
            (3, format!("127.0.0.1:{}", p3.port())),
        ]),
        data_dir: tmp.path().join("n1_dns"),
        cluster_id: "wrong-cluster".to_string(),
        ..Default::default()
    })
    .map(|_| ())
    .unwrap_err();
    assert!(
        err_cid.contains("incompatible cluster membership"),
        "{err_cid}"
    );

    // Restart with incompatible peer set (peer 3 moved to node 4).
    let err_peers = start_node(ServerConfig {
        node_id: 1,
        listen_addr: a1,
        peer_endpoints: HashMap::from([
            (2, format!("localhost:{}", p2.port())),
            (4, format!("127.0.0.1:{}", p3.port())),
        ]),
        data_dir: tmp.path().join("n1_dns"),
        cluster_id: "dns-cluster".to_string(),
        ..Default::default()
    })
    .map(|_| ())
    .unwrap_err();
    assert!(
        err_peers.contains("incompatible cluster membership"),
        "{err_peers}"
    );
}
