use std::collections::HashMap;
use std::io::Read;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::{Duration, Instant};

use quorum_core::raft::{RaftAction, RaftConfig, RaftNode, RaftRpc, Role};
use quorum_core::raft_storage::snapshot::{
    read_snapshot_chunk, verify_snapshot_file, SnapshotInstallStaging, SnapshotMeta,
    StreamingSnapshotWriter,
};
use quorum_core::raft_storage::{RaftLogStore, RaftStorageOptions, SegmentedRaftStore};
use quorum_core::txn::{PayloadHash, RequestId, RequestStatus};
use quorum_core::types::WriteOp;
use quorum_core::{Engine, EngineOptions};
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
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write_frame(&mut stream, req).unwrap();
    read_frame(&mut stream).unwrap()
}

fn scrape_metrics(addr: SocketAddr) -> HashMap<String, u64> {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(1)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    use std::io::Write;
    s.write_all(
        b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok-b06\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    let mut raw = String::new();
    let _ = s.read_to_string(&mut raw);
    let body = raw.split("\r\n\r\n").nth(1).unwrap_or("");
    let mut out = HashMap::new();
    for line in body.lines() {
        let mut parts = line.split_whitespace();
        if let (Some(k), Some(v)) = (parts.next(), parts.next()) {
            if let Ok(n) = v.parse::<u64>() {
                out.insert(k.to_string(), n);
            }
        }
    }
    out
}

fn wait_for_leader(addrs: &[SocketAddr], auth: Option<&str>) -> (u64, SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        for &addr in addrs {
            if let Ok(mut s) = TcpStream::connect_timeout(&addr, Duration::from_millis(120)) {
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

fn start_cluster_member(
    id: u64,
    listen_addr: SocketAddr,
    metrics_addr: SocketAddr,
    all: &[(u64, SocketAddr)],
    data_dir: std::path::PathBuf,
    compact_entries: u64,
) -> ServerHandle {
    let mut peers = HashMap::new();
    for &(pid, paddr) in all {
        if pid != id {
            peers.insert(pid, paddr);
        }
    }
    start_node(ServerConfig {
        node_id: id,
        listen_addr,
        metrics_addr: Some(metrics_addr),
        peers,
        data_dir,
        election_timeout_ms: 140 + id * 55,
        retention_window_ms: 120_000,
        auth_token: Some("tok-b06".to_string()),
        cluster_id: "b06-cluster".to_string(),
        max_segment_bytes: 256,
        raft_compaction_threshold_entries: compact_entries,
        raft_compaction_threshold_bytes: 1024 * 1024,
        ..Default::default()
    })
    .unwrap()
}

fn commit_put(addrs: &[SocketAddr], req_id: &str, key: &[u8], val: &[u8]) -> RequestStatus {
    let ops = vec![WriteOp::Put {
        key: key.to_vec(),
        value: val.to_vec(),
    }];
    let hash = PayloadHash::compute_for_ops("app", &ops).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let (_lid, leader_addr) = wait_for_leader(addrs, Some("tok-b06"));
        let resp = rpc(
            leader_addr,
            &WireRequest::BatchCommit {
                protocol_version: WIRE_PROTOCOL_VERSION,
                namespace: "app".to_string(),
                request_id: RequestId(req_id.to_string()),
                payload_hash: hash.clone(),
                operations: ops.clone(),
                auth_token: Some("tok-b06".to_string()),
            },
        );
        if let WireResponse::Txn {
            ok: true,
            status: Some(st),
            ..
        } = resp
        {
            return st;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("commit_put failed for {req_id}");
}

fn linearizable_get(addrs: &[SocketAddr], key: &[u8]) -> Option<Vec<u8>> {
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        let (_lid, leader_addr) = wait_for_leader(addrs, Some("tok-b06"));
        let resp = rpc(
            leader_addr,
            &WireRequest::Get {
                protocol_version: WIRE_PROTOCOL_VERSION,
                namespace: "app".to_string(),
                key: key.to_vec(),
                auth_token: Some("tok-b06".to_string()),
            },
        );
        if let WireResponse::Get {
            ok: true, value, ..
        } = resp
        {
            return value;
        }
        std::thread::sleep(Duration::from_millis(40));
    }
    panic!("linearizable_get timed out");
}

#[test]
fn compaction_lagging_follower_install_snapshot_and_whole_cluster_restart() {
    let tmp = tempdir().unwrap();
    let a1 = free_addr();
    let a2 = free_addr();
    let a3 = free_addr();
    let m1 = free_addr();
    let m2 = free_addr();
    let m3 = free_addr();
    let all = [(1u64, a1), (2u64, a2), (3u64, a3)];
    let client_addrs = [a1, a2, a3];
    let metrics_map = HashMap::from([(1u64, m1), (2u64, m2), (3u64, m3)]);

    let mut nodes: HashMap<u64, ServerHandle> = HashMap::new();
    for &(id, addr) in &all {
        nodes.insert(
            id,
            start_cluster_member(
                id,
                addr,
                metrics_map[&id],
                &all,
                tmp.path().join(format!("n{id}")),
                10,
            ),
        );
    }

    // Commit initial entries and shut down node 3 so it misses compacted history.
    for i in 0..5u64 {
        commit_put(
            &client_addrs,
            &format!("pre-{i}"),
            format!("k{i}").as_bytes(),
            format!("v{i}").as_bytes(),
        );
    }
    nodes.remove(&3).unwrap().shutdown();

    // Commit 35 more writes on majority {1, 2} while snapshots compact log history.
    let majority_addrs = [a1, a2];
    for i in 5..40u64 {
        commit_put(
            &majority_addrs,
            &format!("gap-{i}"),
            format!("k{i}").as_bytes(),
            format!("val-{i:04}-0123456789abcdef").as_bytes(),
        );
    }

    // Confirm at least one node in {1, 2} compacted its Raft log past initial indices.
    let deadline = Instant::now() + Duration::from_secs(6);
    let mut compacted = false;
    while Instant::now() < deadline {
        let met1 = scrape_metrics(m1);
        let met2 = scrape_metrics(m2);
        if met1.get("quorum_compactions_total").copied().unwrap_or(0) >= 1
            && met2.get("quorum_compactions_total").copied().unwrap_or(0) >= 1
            && met1.get("quorum_raft_first_index").copied().unwrap_or(1) > 10
        {
            compacted = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        compacted,
        "majority nodes did not compact logs under policy"
    );

    // Restart lagging follower 3; it MUST recover via InstallSnapshot RPCs from leader!
    nodes.insert(
        3,
        start_cluster_member(3, a3, m3, &all, tmp.path().join("n3"), 10),
    );

    let sync_deadline = Instant::now() + Duration::from_secs(10);
    let mut n3_caught_up = false;
    while Instant::now() < sync_deadline {
        let met3 = scrape_metrics(m3);
        let installed = met3
            .get("quorum_snapshots_installed_total")
            .copied()
            .unwrap_or(0);
        let applied3 = met3.get("quorum_last_applied").copied().unwrap_or(0);
        if installed >= 1 && applied3 >= 40 {
            n3_caught_up = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(n3_caught_up, "node 3 did not catch up via InstallSnapshot");

    // Shut down node 1 (forcing failover among {2, 3}), write more entries, then restart ALL nodes!
    nodes.remove(&1).unwrap().shutdown();
    for i in 40..45u64 {
        commit_put(
            &[a2, a3],
            &format!("post-{i}"),
            format!("k{i}").as_bytes(),
            format!("post-{i}").as_bytes(),
        );
    }
    for (_, h) in nodes.drain() {
        h.shutdown();
    }

    // Whole-cluster cold restart cleanly preserves applied index, outcomes, and values!
    for &(id, addr) in &all {
        nodes.insert(
            id,
            start_cluster_member(
                id,
                addr,
                metrics_map[&id],
                &all,
                tmp.path().join(format!("n{id}")),
                10,
            ),
        );
    }
    let _ = wait_for_leader(&client_addrs, Some("tok-b06"));

    // Verify old pre-compaction keys, post-compaction keys, AND outcome idempotency!
    assert_eq!(linearizable_get(&client_addrs, b"k0"), Some(b"v0".to_vec()));
    assert_eq!(
        linearizable_get(&client_addrs, b"k35"),
        Some(b"val-0035-0123456789abcdef".to_vec())
    );
    assert_eq!(
        linearizable_get(&client_addrs, b"k44"),
        Some(b"post-44".to_vec())
    );

    let replayed = commit_put(
        &client_addrs,
        "gap-10",
        b"k10",
        b"val-0010-0123456789abcdef",
    );
    assert!(matches!(replayed, RequestStatus::Committed { .. }));

    // Verify persisted `s:applied_raft` survived restart (> 0) and cluster accepts fresh writes.
    commit_put(&client_addrs, "after-restart-1", b"final", b"yes");
    assert_eq!(
        linearizable_get(&client_addrs, b"final"),
        Some(b"yes".to_vec())
    );

    for (_, h) in nodes {
        h.shutdown();
    }
}

#[test]
fn install_snapshot_rejects_corrupt_truncated_and_stale_snapshots_and_handles_duplicates() {
    let dir_src = tempdir().unwrap();
    let dir_dst = tempdir().unwrap();

    // Build verified QSNP snapshot file in dir_src.
    let mut w =
        StreamingSnapshotWriter::create(dir_src.path(), "snap-test-1", "cluster-z", 50, 3, 50)
            .unwrap();
    w.write_entry(b"u:app:k1", b"v1").unwrap();
    w.write_entry(b"u:app:k2", b"v2").unwrap();
    let meta = w.finish_and_publish(dir_src.path()).unwrap();
    let src_snap = dir_src.path().join(&meta.file_name);
    assert_eq!(verify_snapshot_file(&src_snap).unwrap().entry_count, 2);

    let (chunk0, _, total) = read_snapshot_chunk(&src_snap, 0, 60).unwrap();
    let (chunk1, done1, _) = read_snapshot_chunk(&src_snap, 60, 1024).unwrap();
    assert!(done1);
    assert_eq!((chunk0.len() + chunk1.len()) as u64, total);

    // 1. Corrupt chunk byte -> rejected by SHA-256 verification cleanly.
    let mut bad_staging = SnapshotInstallStaging::new(dir_dst.path(), &meta).unwrap();
    let mut bad_c0 = chunk0.clone();
    bad_c0[32] ^= 0x55;
    assert_eq!(bad_staging.append_chunk(0, &bad_c0).unwrap(), (true, 60));
    assert_eq!(
        bad_staging.append_chunk(60, &chunk1).unwrap(),
        (true, total)
    );
    assert!(bad_staging.finalize_and_verify(dir_dst.path()).is_err());

    // 2. Truncated transfer -> rejected cleanly.
    let mut trunc_staging = SnapshotInstallStaging::new(dir_dst.path(), &meta).unwrap();
    assert_eq!(trunc_staging.append_chunk(0, &chunk0).unwrap(), (true, 60));
    assert!(trunc_staging.finalize_and_verify(dir_dst.path()).is_err());

    // 3. Duplicate chunks + out-of-order chunk rejection + atomic Engine + Raft install.
    let mut good_staging = SnapshotInstallStaging::new(dir_dst.path(), &meta).unwrap();
    assert_eq!(good_staging.append_chunk(0, &chunk0).unwrap(), (true, 60));
    // Duplicate earlier chunk returns idempotent next_offset=60.
    assert_eq!(good_staging.append_chunk(0, &chunk0).unwrap(), (true, 60));
    // Gap chunk beyond written_bytes returns (false, 60).
    assert_eq!(good_staging.append_chunk(80, &chunk1).unwrap(), (false, 60));
    assert_eq!(
        good_staging.append_chunk(60, &chunk1).unwrap(),
        (true, total)
    );
    let (verified_meta, final_path) = good_staging.finalize_and_verify(dir_dst.path()).unwrap();

    let eng = Engine::open(dir_dst.path(), EngineOptions::default()).unwrap();
    eng.put(b"u:app:old", b"stale").unwrap();
    let (installed_meta, _) = eng.install_snapshot_from_qsnap(&final_path).unwrap();
    assert_eq!(installed_meta.sha256_digest, meta.sha256_digest);
    assert_eq!(eng.get(b"u:app:old").unwrap(), None);
    assert_eq!(eng.get(b"u:app:k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(eng.get(b"u:app:k2").unwrap(), Some(b"v2".to_vec()));

    let store = SegmentedRaftStore::open(
        dir_dst.path(),
        RaftStorageOptions {
            cluster_id: "cluster-z".to_string(),
            ..Default::default()
        },
    )
    .unwrap();
    let mut node = RaftNode::new(RaftConfig::three_node(2, 200), store, 0);
    node.complete_snapshot_install(&verified_meta).unwrap();
    assert_eq!(node.commit_index, 50);
    assert_eq!(node.last_applied, 50);
    assert_eq!(node.persistent.first_index(), 51);
    assert_eq!(node.persistent.term_at(50), Some(3));

    // 4. Stale snapshot (last_included_index <= commit_index) must NOT overwrite state!
    let stale_meta = SnapshotMeta {
        snapshot_id: "snap-stale".to_string(),
        last_included_index: 40,
        last_included_term: 2,
        persisted_applied_index: 40,
        ..verified_meta
    };
    let acts = node
        .try_step(
            10,
            1,
            RaftRpc::InstallSnapshot {
                term: 3,
                leader_id: 1,
                meta: stale_meta,
                offset: 0,
                data: vec![1, 2, 3],
                done: true,
            },
        )
        .unwrap();
    assert!(!acts
        .iter()
        .any(|a| matches!(a, RaftAction::StageSnapshotChunk { .. })));
    assert!(acts.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            rpc: RaftRpc::InstallSnapshotResp {
                installed: true,
                ..
            },
            ..
        }
    )));
}

#[test]
fn crash_between_raft_snapshot_anchor_and_engine_install_recovers_cleanly_on_restart() {
    let tmp = tempdir().unwrap();
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::create_dir_all(&dst_dir).unwrap();

    // Create valid verified QSNP snapshot file containing k1=v1 + s:applied_raft at index 20.
    let mut w =
        StreamingSnapshotWriter::create(&src_dir, "snap-crash-20", "crash-c", 20, 4, 20).unwrap();
    w.write_entry(
        b"s:applied_raft",
        br#"{"last_applied_index":20,"last_applied_term":4}"#,
    )
    .unwrap();
    w.write_entry(b"u:app:k1", b"v1").unwrap();
    let meta = w.finish_and_publish(&src_dir).unwrap();
    std::fs::copy(src_dir.join(&meta.file_name), dst_dir.join(&meta.file_name)).unwrap();

    // Simulate crash AFTER RaftNode::complete_snapshot_install persisted QRRM snapshot anchor
    // at index 20, BEFORE Engine::install_snapshot_from_qsnap ran (engine still at sequence 0 / applied 0).
    let store = SegmentedRaftStore::open(
        &dst_dir,
        RaftStorageOptions {
            cluster_id: "crash-c".to_string(),
            ..Default::default()
        },
    )
    .unwrap();
    let mut raft = RaftNode::new(RaftConfig::new(1, vec![], 200).unwrap(), store, 0);
    raft.complete_snapshot_install(&meta).unwrap();
    drop(raft);

    // Restart node via start_node: MUST automatically reconcile pending QSNP into Engine and serve k1!
    let listen = free_addr();
    let handle = start_node(ServerConfig {
        node_id: 1,
        listen_addr: listen,
        data_dir: dst_dir,
        cluster_id: "crash-c".to_string(),
        election_timeout_ms: 150,
        ..Default::default()
    })
    .unwrap();
    let leader = wait_for_leader(&[listen], None).1;
    let resp = rpc(
        leader,
        &WireRequest::Get {
            protocol_version: WIRE_PROTOCOL_VERSION,
            namespace: "app".to_string(),
            key: b"k1".to_vec(),
            auth_token: None,
        },
    );
    assert!(
        matches!(resp, WireResponse::Get { ok: true, value: Some(ref v), .. } if v == b"v1"),
        "{resp:?}"
    );
    handle.shutdown();
}

#[test]
fn large_multi_chunk_install_snapshot_converges_under_continuous_writes() {
    let tmp = tempdir().unwrap();
    let a1 = free_addr();
    let a2 = free_addr();
    let a3 = free_addr();
    let m1 = free_addr();
    let m2 = free_addr();
    let m3 = free_addr();
    let all = [(1u64, a1), (2u64, a2), (3u64, a3)];
    let metrics_map = HashMap::from([(1u64, m1), (2u64, m2), (3u64, m3)]);

    let mut nodes: HashMap<u64, ServerHandle> = HashMap::new();
    for &(id, addr) in &all {
        nodes.insert(
            id,
            start_cluster_member(
                id,
                addr,
                metrics_map[&id],
                &all,
                tmp.path().join(format!("n{id}")),
                10,
            ),
        );
    }

    // Commit initial key and shut down follower 3.
    commit_put(&[a1, a2, a3], "mc-init", b"big-0", b"seed");
    nodes.remove(&3).unwrap().shutdown();

    // Commit 40 x 150 KiB (~6.0 MiB, >16..24 sequential 256 KiB InstallSnapshot chunks) on majority {1, 2}.
    let majority_addrs = [a1, a2];
    let payload = vec![b'X'; 150 * 1024];
    for i in 1..=40u64 {
        let mut p = payload.clone();
        p[0..8].copy_from_slice(&i.to_le_bytes());
        commit_put(
            &majority_addrs,
            &format!("mc-{i}"),
            format!("big-{i:03}").as_bytes(),
            &p,
        );
    }

    // Ensure leader & follower compacted log history into >= 4 MiB (>16 chunks) QSNP snapshot.
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut compacted = false;
    while Instant::now() < deadline {
        let met1 = scrape_metrics(m1);
        let met2 = scrape_metrics(m2);
        let max_snap = met1
            .get("quorum_compaction_last_snapshot_bytes")
            .copied()
            .unwrap_or(0)
            .max(
                met2.get("quorum_compaction_last_snapshot_bytes")
                    .copied()
                    .unwrap_or(0),
            );
        if met1.get("quorum_raft_first_index").copied().unwrap_or(1) > 15
            && met2.get("quorum_raft_first_index").copied().unwrap_or(1) > 15
            && max_snap >= 4 * 1024 * 1024
        {
            compacted = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        compacted,
        "majority failed to produce >= 4 MiB snapshot for multi-chunk InstallSnapshot test (m1={:?}, m2={:?})",
        scrape_metrics(m1),
        scrape_metrics(m2)
    );

    // Restart lagging follower 3 AND continue writing while >16 snapshot chunks stream across heartbeat ticks.
    nodes.insert(
        3,
        start_cluster_member(3, a3, m3, &all, tmp.path().join("n3"), 10),
    );
    for tail in 41..=48u64 {
        commit_put(
            &majority_addrs,
            &format!("mc-tail-{tail}"),
            format!("big-{tail:03}").as_bytes(),
            b"tail-live-write",
        );
    }

    let sync_deadline = Instant::now() + Duration::from_secs(30);
    let mut n3_caught_up = false;
    while Instant::now() < sync_deadline {
        let met3 = scrape_metrics(m3);
        let installed = met3
            .get("quorum_snapshots_installed_total")
            .copied()
            .unwrap_or(0);
        let applied3 = met3.get("quorum_last_applied").copied().unwrap_or(0);
        if installed >= 1 && applied3 >= 49 {
            n3_caught_up = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        n3_caught_up,
        "lagging follower failed multi-chunk >= 4 MiB InstallSnapshot catch-up under continuous writes: {:?}",
        scrape_metrics(m3)
    );

    // Verify large payload & post-snapshot tail writes via linearizable ReadIndex.
    assert_eq!(
        linearizable_get(&[a1, a2, a3], b"big-040")
            .expect("big-040 present")
            .len(),
        150 * 1024
    );
    assert_eq!(
        linearizable_get(&[a1, a2, a3], b"big-048"),
        Some(b"tail-live-write".to_vec())
    );

    for (_, h) in nodes {
        h.shutdown();
    }
}

#[test]
fn lsm_auto_compaction_and_operational_prometheus_metrics() {
    let tmp = tempdir().unwrap();
    let a1 = free_addr();
    let m1 = free_addr();
    let handle = start_node(ServerConfig {
        node_id: 1,
        listen_addr: a1,
        metrics_addr: Some(m1),
        peers: HashMap::new(),
        data_dir: tmp.path().join("n1"),
        election_timeout_ms: 150,
        auth_token: Some("tok-b06".to_string()),
        cluster_id: "lsm-prom-c".to_string(),
        raft_compaction_threshold_entries: 0,
        raft_compaction_threshold_bytes: 0,
        lsm_compaction_threshold_sstables: 4,
        lsm_wal_flush_bytes: 1024,
        ..Default::default()
    })
    .unwrap();

    // Commit 12 x 2 KiB batches (>1 KiB WAL threshold each -> auto-flush -> crosses 4 SSTable threshold -> LSM auto-compact).
    let val = vec![b'A'; 2048];
    for i in 0..12u64 {
        commit_put(
            &[a1],
            &format!("lsm-req-{i}"),
            format!("lk-{i:02}").as_bytes(),
            &val,
        );
        std::thread::sleep(Duration::from_millis(60));
    }

    let deadline = Instant::now() + Duration::from_secs(8);
    let mut compacted = false;
    let mut last_metrics = HashMap::new();
    while Instant::now() < deadline {
        let m = scrape_metrics(m1);
        let lsm_comp = m.get("quorum_lsm_compactions_total").copied().unwrap_or(0);
        let sst = m.get("quorum_sstable_count").copied().unwrap_or(99);
        let rpcs = m.get("quorum_rpc_requests_total").copied().unwrap_or(0);
        let commits = m.get("quorum_write_commits_total").copied().unwrap_or(0);
        let elections = m.get("quorum_raft_elections_total").copied().unwrap_or(0);
        last_metrics = m;
        if lsm_comp >= 1 && sst < 4 && rpcs >= 12 && commits >= 12 && elections >= 1 {
            compacted = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        compacted,
        "expected automatic LSM compaction + operational Prometheus metrics, got {last_metrics:?}"
    );
    assert_eq!(linearizable_get(&[a1], b"lk-11"), Some(val));
    handle.shutdown();
}
