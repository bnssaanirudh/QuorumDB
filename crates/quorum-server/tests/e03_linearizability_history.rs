use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use quorum_core::raft::Role;
use quorum_core::txn::{PayloadHash, RequestId, RequestStatus};
use quorum_core::types::WriteOp;
use quorum_server::node::{start_node, ServerConfig, ServerHandle};
use quorum_server::protocol::{
    read_frame, write_frame, WireRequest, WireResponse, WIRE_PROTOCOL_VERSION,
};
use quorum_sim::history_checker::{
    check_linearizable, HistoryEvent, HistoryOp, HistoryOutcome, HistoryWrite,
};
use tempfile::tempdir;

fn free_addr() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}

fn try_rpc(addr: SocketAddr, req: &WireRequest) -> Result<WireResponse, String> {
    let mut s =
        TcpStream::connect_timeout(&addr, Duration::from_millis(500)).map_err(|e| e.to_string())?;
    s.set_read_timeout(Some(Duration::from_millis(1200)))
        .map_err(|e| e.to_string())?;
    write_frame(&mut s, req).map_err(|e| e.to_string())?;
    read_frame(&mut s).map_err(|e| e.to_string())
}

fn wait_for_leader(addrs: &[SocketAddr]) -> (u64, SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        for &addr in addrs {
            if let Ok(WireResponse::ClusterStatus {
                node_id,
                role: Role::Leader,
                ..
            }) = try_rpc(
                addr,
                &WireRequest::ClusterStatus {
                    auth_token: Some("tok-hist".to_string()),
                },
            ) {
                return (node_id, addr);
            }
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    panic!("no leader elected");
}

#[test]
fn live_concurrent_workload_across_failover_is_linearizable_by_independent_checker() {
    let tmp = tempdir().unwrap();
    let addrs = [free_addr(), free_addr(), free_addr()];
    let all = [(1u64, addrs[0]), (2u64, addrs[1]), (3u64, addrs[2])];

    let mut nodes: HashMap<u64, ServerHandle> = HashMap::new();
    for &(id, addr) in &all {
        let mut peers = HashMap::new();
        for &(pid, pa) in &all {
            if pid != id {
                peers.insert(pid, pa);
            }
        }
        nodes.insert(
            id,
            start_node(ServerConfig {
                node_id: id,
                listen_addr: addr,
                peers,
                data_dir: tmp.path().join(format!("n{id}")),
                election_timeout_ms: 140 + id * 50,
                retention_window_ms: 120_000,
                auth_token: Some("tok-hist".to_string()),
                cluster_id: "hist-cluster".to_string(),
                max_segment_bytes: 512,
                raft_compaction_threshold_entries: 6,
                raft_compaction_threshold_bytes: 1024 * 1024,
                ..Default::default()
            })
            .unwrap(),
        );
    }

    let (init_leader, _) = wait_for_leader(&addrs);
    let epoch = Instant::now();
    let events: Arc<Mutex<Vec<HistoryEvent>>> = Arc::new(Mutex::new(Vec::new()));

    // Keep overlapping windows <= ~8 concurrent ops in 2 phases so exact DFS completes quickly.
    let mut next_id = 1usize;
    let mut client_threads = Vec::new();
    for cid in 0..4usize {
        let ev_c = Arc::clone(&events);
        let id_base = next_id;
        next_id += 3;
        client_threads.push(std::thread::spawn(move || {
            let req_id = format!("hist-c{cid}-w1");
            let val = format!("v-{cid}").into_bytes();
            let ops = vec![
                WriteOp::Put {
                    key: b"shared".to_vec(),
                    value: val.clone(),
                },
                WriteOp::Put {
                    key: format!("own-{cid}").into_bytes(),
                    value: val.clone(),
                },
            ];
            let hash = PayloadHash::compute_for_ops("bank", &ops).unwrap();

            // Write (with retry loop recording every attempt's exact call/return window).
            for attempt in 0..10 {
                let target = addrs[(cid + attempt) % 3];
                let invoke_ns = epoch.elapsed().as_nanos() as u64;
                let res = try_rpc(
                    target,
                    &WireRequest::BatchCommit {
                        protocol_version: WIRE_PROTOCOL_VERSION,
                        namespace: "bank".to_string(),
                        request_id: RequestId(req_id.clone()),
                        payload_hash: hash.clone(),
                        operations: ops.clone(),
                        auth_token: Some("tok-hist".to_string()),
                    },
                );
                let return_ns = epoch.elapsed().as_nanos() as u64;
                let (outcome, done) = match res {
                    Ok(WireResponse::Txn {
                        ok: true,
                        status: Some(RequestStatus::Committed { .. }),
                        ..
                    }) => (HistoryOutcome::Committed, true),
                    Ok(WireResponse::Txn {
                        ok: false,
                        error: Some(ref e),
                        ..
                    }) if e == "not_leader" || e == "quorum unavailable" => {
                        (HistoryOutcome::ErrorNotApplied, false)
                    }
                    Ok(WireResponse::Txn { ok: false, .. }) | Err(_) => {
                        (HistoryOutcome::TimeoutAmbiguous, false)
                    }
                    _ => (HistoryOutcome::TimeoutAmbiguous, false),
                };
                ev_c.lock().unwrap().push(HistoryEvent {
                    id: id_base * 100 + attempt,
                    client_id: cid,
                    invoke_ns,
                    return_ns,
                    op: HistoryOp::Batch {
                        namespace: "bank".to_string(),
                        request_id: req_id.clone(),
                        payload_hash: hash.0.clone(),
                        writes: vec![
                            HistoryWrite::Put {
                                key: b"shared".to_vec(),
                                value: val.clone(),
                            },
                            HistoryWrite::Put {
                                key: format!("own-{cid}").into_bytes(),
                                value: val.clone(),
                            },
                        ],
                    },
                    outcome,
                });
                if done {
                    break;
                }
                std::thread::sleep(Duration::from_millis(35));
            }

            // Read shared + own key after write commits cleanly!
            for &k in &[b"shared".as_slice(), format!("own-{cid}").as_bytes()] {
                for r_try in 0..10 {
                    let target = addrs[(cid + r_try) % 3];
                    let invoke_ns = epoch.elapsed().as_nanos() as u64;
                    let res = try_rpc(
                        target,
                        &WireRequest::Get {
                            protocol_version: WIRE_PROTOCOL_VERSION,
                            namespace: "bank".to_string(),
                            key: k.to_vec(),
                            auth_token: Some("tok-hist".to_string()),
                        },
                    );
                    let return_ns = epoch.elapsed().as_nanos() as u64;
                    let (outcome, ok) = match res {
                        Ok(WireResponse::Get {
                            ok: true, value, ..
                        }) => (HistoryOutcome::Value(value), true),
                        Ok(WireResponse::Get { ok: false, .. }) => {
                            (HistoryOutcome::ErrorNotApplied, false)
                        }
                        _ => (HistoryOutcome::TimeoutAmbiguous, false),
                    };
                    ev_c.lock().unwrap().push(HistoryEvent {
                        id: id_base * 100 + 50 + r_try + if k == b"shared" { 0 } else { 20 },
                        client_id: cid,
                        invoke_ns,
                        return_ns,
                        op: HistoryOp::Get {
                            namespace: "bank".to_string(),
                            key: k.to_vec(),
                        },
                        outcome,
                    });
                    if ok {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(30));
                }
            }
        }));
    }

    // Trigger real leader failure right amidst concurrent operations!
    std::thread::sleep(Duration::from_millis(20));
    nodes.remove(&init_leader).unwrap().shutdown();

    for h in client_threads {
        h.join().unwrap();
    }

    let recorded = events.lock().unwrap().clone();
    assert!(!recorded.is_empty());
    let check = check_linearizable(&recorded);
    assert!(
        check.ok,
        "recorded live cluster history was NOT linearizable: {check:?}"
    );

    for (_, h) in nodes {
        h.shutdown();
    }
}
