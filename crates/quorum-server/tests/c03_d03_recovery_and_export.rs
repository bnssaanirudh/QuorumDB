use std::collections::{BTreeMap, HashMap};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use quorum_core::raft::Role;
use quorum_core::raft_storage::disaster_recovery::bootstrap_node_from_qsnap;
use quorum_core::raft_storage::snapshot::{verify_snapshot_file, StreamingSnapshotWriter};
use quorum_core::txn::{PayloadHash, RequestId, RequestStatus};
use quorum_core::types::WriteOp;
use quorum_server::node::{start_node, ServerConfig, ServerHandle};
use quorum_server::protocol::{
    read_frame, write_frame, ExportManifest, WireRequest, WireResponse, WIRE_PROTOCOL_VERSION,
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
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write_frame(&mut s, req).unwrap();
    read_frame(&mut s).unwrap()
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
    panic!("no Raft leader elected within 8s");
}

fn start_member(
    id: u64,
    listen: SocketAddr,
    all: &[(u64, SocketAddr)],
    dir: PathBuf,
    cluster_id: &str,
) -> ServerHandle {
    let mut peers = HashMap::new();
    for &(pid, paddr) in all {
        if pid != id {
            peers.insert(pid, paddr);
        }
    }
    start_node(ServerConfig {
        node_id: id,
        listen_addr: listen,
        peers,
        data_dir: dir,
        election_timeout_ms: 140 + id * 50,
        retention_window_ms: 300_000,
        auth_token: Some("tok-cd".to_string()),
        cluster_id: cluster_id.to_string(),
        ..Default::default()
    })
    .unwrap()
}

fn commit_batch(addrs: &[SocketAddr], req_id: &str, ops: Vec<WriteOp>) -> RequestStatus {
    let hash = PayloadHash::compute_for_ops("ledger", &ops).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let (_lid, leader_addr) = wait_for_leader(addrs, Some("tok-cd"));
        let resp = rpc(
            leader_addr,
            &WireRequest::BatchCommit {
                protocol_version: WIRE_PROTOCOL_VERSION,
                namespace: "ledger".to_string(),
                request_id: RequestId(req_id.to_string()),
                payload_hash: hash.clone(),
                operations: ops.clone(),
                auth_token: Some("tok-cd".to_string()),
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
        std::thread::sleep(Duration::from_millis(40));
    }
    panic!("commit_batch failed for {req_id}");
}

type ExportStreamData = (BTreeMap<Vec<u8>, Vec<u8>>, ExportManifest);

fn read_export_stream(addr: SocketAddr, chunk_entries: usize) -> Result<ExportStreamData, String> {
    let mut s =
        TcpStream::connect_timeout(&addr, Duration::from_secs(2)).map_err(|e| e.to_string())?;
    s.set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| e.to_string())?;
    write_frame(
        &mut s,
        &WireRequest::SnapshotExportStream {
            auth_token: Some("tok-cd".to_string()),
            chunk_entries: Some(chunk_entries),
        },
    )
    .map_err(|e| e.to_string())?;

    let mut out = BTreeMap::new();
    loop {
        let frame: WireResponse = read_frame(&mut s).map_err(|e| e.to_string())?;
        match frame {
            WireResponse::SnapshotExportChunk {
                ok: false, error, ..
            } => return Err(error.unwrap_or_else(|| "export failed".to_string())),
            WireResponse::SnapshotExportChunk {
                ok: true,
                entries,
                manifest,
                done,
                ..
            } => {
                for (k, v) in entries {
                    out.insert(k, v);
                }
                if done {
                    return Ok((out, manifest.expect("done chunk carries manifest")));
                }
            }
            other => return Err(format!("unexpected export response: {other:?}")),
        }
    }
}

#[test]
fn disaster_recovery_three_node_cluster_survives_failover_writes_and_rejects_bad_inputs() {
    let tmp = tempdir().unwrap();

    // 1. Capture a real compacted QSNP snapshot from cluster A (with compacted requests + state).
    let a_addrs: [SocketAddr; 3] = free_addrs();
    let a_all = [(1u64, a_addrs[0]), (2u64, a_addrs[1]), (3u64, a_addrs[2])];
    let mut cluster_a: HashMap<u64, ServerHandle> = HashMap::new();
    for &(id, addr) in &a_all {
        let mut peers = HashMap::new();
        for &(pid, pa) in &a_all {
            if pid != id {
                peers.insert(pid, pa);
            }
        }
        cluster_a.insert(
            id,
            start_node(ServerConfig {
                node_id: id,
                listen_addr: addr,
                peers,
                data_dir: tmp.path().join(format!("a{id}")),
                election_timeout_ms: 140 + id * 50,
                retention_window_ms: 300_000,
                auth_token: Some("tok-cd".to_string()),
                cluster_id: "dr-cluster".to_string(),
                max_segment_bytes: 256,
                raft_compaction_threshold_entries: 6,
                raft_compaction_threshold_bytes: 1024 * 1024,
                ..Default::default()
            })
            .unwrap(),
        );
    }

    let req_ops = vec![
        WriteOp::Put {
            key: b"A".to_vec(),
            value: b"90".to_vec(),
        },
        WriteOp::Put {
            key: b"B".to_vec(),
            value: b"110".to_vec(),
        },
    ];
    let req_hash = PayloadHash::compute_for_ops("ledger", &req_ops).unwrap();
    commit_batch(&a_addrs, "dr-tx-1", req_ops.clone());
    for i in 2..12u64 {
        commit_batch(
            &a_addrs,
            &format!("dr-tx-{i}"),
            vec![WriteOp::Put {
                key: format!("k{i}").into_bytes(),
                value: format!("val-{i}").into_bytes(),
            }],
        );
    }

    // Active clustered node MUST reject local WireRequest::SnapshotRestore!
    let (_lid, a_leader_addr) = wait_for_leader(&a_addrs, Some("tok-cd"));
    let local_restore_err = rpc(
        a_leader_addr,
        &WireRequest::SnapshotRestore {
            entries: vec![(b"u:app:x".to_vec(), b"1".to_vec())],
            expected_digest: "deadbeef:1".to_string(),
            auth_token: Some("tok-cd".to_string()),
        },
    );
    assert!(matches!(
        local_restore_err,
        WireResponse::Simple {
            ok: false,
            error: Some(ref e),
        } if e.contains("forbidden")
    ));

    // Active clustered node configured ONLY via `peer_endpoints` (CLI `--peer` path, `term=0`)
    // MUST also reject local WireRequest::SnapshotRestore!
    let cli_addrs: [SocketAddr; 3] = free_addrs();
    let cli_node = start_node(ServerConfig {
        node_id: 1,
        listen_addr: cli_addrs[0],
        peer_endpoints: HashMap::from([
            (2, cli_addrs[1].to_string()),
            (3, cli_addrs[2].to_string()),
        ]),
        data_dir: tmp.path().join("cli_fresh"),
        cluster_id: "cli-cluster".to_string(),
        auth_token: Some("tok-cd".to_string()),
        election_timeout_ms: 5000,
        ..Default::default()
    })
    .unwrap();
    let cli_restore_err = rpc(
        cli_addrs[0],
        &WireRequest::SnapshotRestore {
            entries: vec![(b"u:app:x".to_vec(), b"1".to_vec())],
            expected_digest: "deadbeef:1".to_string(),
            auth_token: Some("tok-cd".to_string()),
        },
    );
    assert!(matches!(
        cli_restore_err,
        WireResponse::Simple {
            ok: false,
            error: Some(ref e),
        } if e.contains("forbidden")
    ));
    cli_node.shutdown();

    // Find generated QSNP file on disk from node 1/2/3 before stopping Cluster A.
    let mut snap_file: Option<PathBuf> = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while snap_file.is_none() && Instant::now() < deadline {
        for id in [1, 2, 3] {
            if let Ok(rd) = fs::read_dir(tmp.path().join(format!("a{id}"))) {
                for ent in rd.flatten() {
                    let p = ent.path();
                    if p.extension().and_then(|e| e.to_str()) == Some("qsnap")
                        && verify_snapshot_file(&p).is_ok()
                    {
                        snap_file = Some(p);
                        break;
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(40));
    }
    let snap_path = snap_file.expect("Cluster A should produce verified QSNP file");
    for (_, h) in cluster_a {
        h.shutdown();
    }

    // 2. Test Disaster Recovery rejection preconditions before bootstrapping Cluster B:
    // Nonempty directory rejected.
    let nonempty = tmp.path().join("nonempty");
    fs::create_dir_all(&nonempty).unwrap();
    fs::write(nonempty.join("marker.txt"), b"hi").unwrap();
    assert!(bootstrap_node_from_qsnap(&nonempty, &snap_path, "dr-cluster").is_err());

    // Wrong cluster_id rejected.
    assert!(
        bootstrap_node_from_qsnap(tmp.path().join("wrong_cid"), &snap_path, "other-cluster")
            .is_err()
    );

    // Corrupt QSNP digest rejected cleanly without leaving partial target dir.
    let bad_snap = tmp.path().join("bad_digest.qsnap");
    fs::copy(&snap_path, &bad_snap).unwrap();
    {
        let mut f = OpenOptions::new().write(true).open(&bad_snap).unwrap();
        use std::io::{Seek, SeekFrom};
        f.seek(SeekFrom::Start(30)).unwrap();
        f.write_all(&[0xFF]).unwrap();
    }
    let bad_target = tmp.path().join("bad_target");
    assert!(bootstrap_node_from_qsnap(&bad_target, &bad_snap, "dr-cluster").is_err());
    assert!(!bad_target.exists(), "failed restore must clean up cleanly");

    // Duplicate key in snapshot rejected cleanly.
    let dup_dir = tmp.path().join("dup_src");
    fs::create_dir_all(&dup_dir).unwrap();
    let mut dw = StreamingSnapshotWriter::create(&dup_dir, "dup-1", "dr-cluster", 5, 1, 5).unwrap();
    dw.write_entry(b"u:app:k", b"1").unwrap();
    dw.write_entry(b"u:app:k", b"2").unwrap();
    let dmeta = dw.finish_and_publish(&dup_dir).unwrap();
    assert!(bootstrap_node_from_qsnap(
        tmp.path().join("dup_dst"),
        dup_dir.join(dmeta.file_name),
        "dr-cluster"
    )
    .is_err());

    // Invalid internal namespace (`x:evil`) rejected cleanly.
    let ns_dir = tmp.path().join("ns_src");
    fs::create_dir_all(&ns_dir).unwrap();
    let mut nw = StreamingSnapshotWriter::create(&ns_dir, "ns-1", "dr-cluster", 5, 1, 5).unwrap();
    nw.write_entry(b"x:evil:k", b"1").unwrap();
    let nmeta = nw.finish_and_publish(&ns_dir).unwrap();
    assert!(bootstrap_node_from_qsnap(
        tmp.path().join("ns_dst"),
        ns_dir.join(nmeta.file_name),
        "dr-cluster"
    )
    .is_err());

    // Unsupported QSNP format version rejected cleanly.
    let ver_snap = tmp.path().join("bad_ver.qsnap");
    fs::copy(&snap_path, &ver_snap).unwrap();
    {
        let mut f = OpenOptions::new().write(true).open(&ver_snap).unwrap();
        use std::io::{Seek, SeekFrom};
        f.seek(SeekFrom::Start(4)).unwrap();
        f.write_all(&99u16.to_le_bytes()).unwrap();
    }
    assert!(
        bootstrap_node_from_qsnap(tmp.path().join("ver_dst"), &ver_snap, "dr-cluster").is_err()
    );

    // 3. Cleanly bootstrap a brand new 3-node Cluster B from the verified snapshot!
    let b_addrs: [SocketAddr; 3] = free_addrs();
    let b_all = [(1u64, b_addrs[0]), (2u64, b_addrs[1]), (3u64, b_addrs[2])];
    let mut cluster_b: HashMap<u64, ServerHandle> = HashMap::new();
    for &(id, addr) in &b_all {
        let node_dir = tmp.path().join(format!("b{id}"));
        let rep = bootstrap_node_from_qsnap(&node_dir, &snap_path, "dr-cluster").unwrap();
        assert_eq!(rep.cluster_id, "dr-cluster");
        cluster_b.insert(id, start_member(id, addr, &b_all, node_dir, "dr-cluster"));
    }

    let (b_leader_1, b_laddr_1) = wait_for_leader(&b_addrs, Some("tok-cd"));

    // Request-ID resolution preserved across disaster recovery restoration!
    let st_resp = rpc(
        b_laddr_1,
        &WireRequest::TxnStatus {
            protocol_version: WIRE_PROTOCOL_VERSION,
            request_id: RequestId("dr-tx-1".to_string()),
            payload_hash: req_hash.clone(),
            auth_token: Some("tok-cd".to_string()),
        },
    );
    assert!(matches!(
        st_resp,
        WireResponse::Txn {
            ok: true,
            status: Some(RequestStatus::Committed { .. }),
            ..
        }
    ));

    // Kill restored leader IMMEDIATELY -> force failover -> write new batch -> verify convergence!
    cluster_b.remove(&b_leader_1).unwrap().shutdown();
    let rem_b: Vec<SocketAddr> = b_all
        .iter()
        .filter(|(id, _)| *id != b_leader_1)
        .map(|(_, a)| *a)
        .collect();
    let (_b_leader_2, b_laddr_2) = wait_for_leader(&rem_b, Some("tok-cd"));

    commit_batch(
        &rem_b,
        "after-dr-failover-1",
        vec![WriteOp::Put {
            key: b"A".to_vec(),
            value: b"42".to_vec(),
        }],
    );

    let (exported, manifest) = read_export_stream(b_laddr_2, 64).unwrap();
    assert_eq!(
        exported.get(b"u:ledger:A".as_slice()),
        Some(&b"42".to_vec())
    );
    assert_eq!(
        exported.get(b"u:ledger:B".as_slice()),
        Some(&b"110".to_vec())
    );
    assert_eq!(exported.len() as u64, manifest.entry_count);

    for (_, h) in cluster_b {
        h.shutdown();
    }
}

#[test]
fn linearizable_export_enforces_quorum_streams_large_payloads_and_handles_concurrent_writes() {
    let tmp = tempdir().unwrap();
    let addrs: [SocketAddr; 3] = free_addrs();
    let all = [(1u64, addrs[0]), (2u64, addrs[1]), (3u64, addrs[2])];

    let mut nodes: HashMap<u64, ServerHandle> = HashMap::new();
    for &(id, addr) in &all {
        nodes.insert(
            id,
            start_member(id, addr, &all, tmp.path().join(format!("e{id}")), "exp-c"),
        );
    }

    let (leader_id, _) = wait_for_leader(&addrs, Some("tok-cd"));
    let follower_addr = all
        .iter()
        .find(|(id, _)| *id != leader_id)
        .map(|(_, a)| *a)
        .unwrap();

    // 1. Export from follower MUST fail cleanly with not_leader!
    let f_export = rpc(
        follower_addr,
        &WireRequest::SnapshotExport {
            auth_token: Some("tok-cd".to_string()),
        },
    );
    assert!(matches!(
        f_export,
        WireResponse::SnapshotExport {
            ok: false,
            error: Some(ref e),
            ..
        } if e == "not_leader"
    ));

    // 2. Write > 9 MiB total payload (> MAX_FRAME_BYTES 8 MiB!) and stream export cleanly!
    let big_val = vec![0x42u8; 256 * 1024]; // 256 KiB per key
    for i in 0..38u64 {
        commit_batch(
            &addrs,
            &format!("big-{i}"),
            vec![WriteOp::Put {
                key: format!("big_{i:02}").into_bytes(),
                value: big_val.clone(),
            }],
        );
    }

    // Refresh current leader after heavy writes before streaming export (> 8 MiB frame limit!).
    let (_cur_lid, cur_laddr) = wait_for_leader(&addrs, Some("tok-cd"));
    let (stream_map, manifest) = read_export_stream(cur_laddr, 4).unwrap();
    assert!(manifest.entry_count >= 38);
    assert_eq!(
        stream_map
            .get(b"u:ledger:big_00".as_slice())
            .map(|v| v.len()),
        Some(256 * 1024)
    );
    assert_eq!(
        stream_map
            .get(b"u:ledger:big_37".as_slice())
            .map(|v| v.len()),
        Some(256 * 1024)
    );

    // 3. Coherent atomic batch invariant under concurrent writes during SnapshotExportStream:
    // Every concurrent batch writes both ("pair_a", i) and ("pair_b", i) with the same counter.
    let stop_writers = Arc::new(AtomicBool::new(false));
    let stop_c = Arc::clone(&stop_writers);
    let writer_addrs = addrs;
    let writer_thread = std::thread::spawn(move || {
        for i in 1..=25u64 {
            if stop_c.load(Ordering::Acquire) {
                break;
            }
            let val = format!("gen-{i:04}").into_bytes();
            let _ = commit_batch(
                &writer_addrs,
                &format!("pair-{i}"),
                vec![
                    WriteOp::Put {
                        key: b"pair_a".to_vec(),
                        value: val.clone(),
                    },
                    WriteOp::Put {
                        key: b"pair_b".to_vec(),
                        value: val,
                    },
                ],
            );
        }
    });

    for _ in 0..5 {
        let (_lid, laddr) = wait_for_leader(&addrs, Some("tok-cd"));
        if let Ok((map, _m)) = read_export_stream(laddr, 2) {
            let va = map.get(b"u:ledger:pair_a".as_slice()).cloned();
            let vb = map.get(b"u:ledger:pair_b".as_slice()).cloned();
            assert_eq!(va, vb, "export observed torn multi-key batch!");
        }
    }
    stop_writers.store(true, Ordering::Release);
    let _ = writer_thread.join();

    // 4. Client disconnection mid-stream leaves server healthy.
    {
        let (_lid, laddr) = wait_for_leader(&addrs, Some("tok-cd"));
        let mut raw_stream = TcpStream::connect_timeout(&laddr, Duration::from_secs(2)).unwrap();
        write_frame(
            &mut raw_stream,
            &WireRequest::SnapshotExportStream {
                auth_token: Some("tok-cd".to_string()),
                chunk_entries: Some(1),
            },
        )
        .unwrap();
        // Drop immediately without reading chunks!
    }
    std::thread::sleep(Duration::from_millis(80));
    commit_batch(
        &addrs,
        "after-disconnect",
        vec![WriteOp::Put {
            key: b"alive".to_vec(),
            value: b"ok".to_vec(),
        }],
    );

    // 5. Partition / lose quorum (shut down both followers) -> former isolated leader MUST reject export!
    let (cur_leader, cur_laddr) = wait_for_leader(&addrs, Some("tok-cd"));
    for id in [1u64, 2, 3] {
        if id != cur_leader {
            nodes.remove(&id).unwrap().shutdown();
        }
    }
    let no_quorum_export = read_export_stream(cur_laddr, 8);
    assert!(
        no_quorum_export.is_err(),
        "isolated former leader without quorum MUST reject SnapshotExportStream"
    );

    for (_, h) in nodes {
        h.shutdown();
    }
}
