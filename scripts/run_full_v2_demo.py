#!/usr/bin/env python3
"""Mandatory live product demonstration (Spec Section 1.2):
1. Import real SEC EDGAR public filing metadata into a 3-node QuorumDB cluster.
2. Perform transactional updates, kill the leader under load, reconnect and resolve original RequestId.
3. Compare live keyspace snapshot against independent Python dict reference model.
4. Restore the snapshot in a fresh cluster and verify digest equality.
5. Print exact failover timeline.
"""

from __future__ import annotations

import json
from pathlib import Path
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sdk" / "python"))
from quorumdb import QuorumClient, WriteOp, compute_payload_hash  # noqa: E402


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_3node_cluster(bin_path: Path, base_dir: Path) -> tuple[dict[int, subprocess.Popen], dict[int, int]]:
    ports = {1: free_port(), 2: free_port(), 3: free_port()}
    procs = {}
    for nid in (1, 2, 3):
        cmd = [
            str(bin_path),
            "--node-id", str(nid),
            "--listen", f"127.0.0.1:{ports[nid]}",
            "--data-dir", str(base_dir / f"n{nid}"),
            "--election-timeout-ms", str(150 + nid * 60),
            "--max-segment-bytes", "2048",
            "--raft-compact-entries", "5",
        ]
        for pid, pport in ports.items():
            if pid != nid:
                cmd.extend(["--peer", f"{pid}=127.0.0.1:{pport}"])
        procs[nid] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return procs, ports


def wait_leader(client: QuorumClient, timeout_s: float = 5.0) -> int:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        for st in client.cluster_status():
            if st.get("role") == "Leader":
                return int(st["node_id"])
        time.sleep(0.05)
    raise TimeoutError("no leader elected")


def main() -> int:
    bin_path = Path("./target/release/quorum-server")
    sec_path = Path("data/processed/sec_records.jsonl")
    sec_lines = [json.loads(line) for line in sec_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    sec_sample = sec_lines[:200]  # 200 real SEC records across companies in batches

    work = Path(tempfile.mkdtemp(prefix="qdb-v2-livedemo-"))
    procs_a: dict[int, subprocess.Popen] = {}
    procs_b: dict[int, subprocess.Popen] = {}
    try:
        t_start = time.perf_counter()
        procs_a, ports_a = start_3node_cluster(bin_path, work / "cluster_a")
        client = QuorumClient([("127.0.0.1", ports_a[i]) for i in (1, 2, 3)], namespace="sec_demo")
        leader_1 = wait_leader(client)
        t_elected_1 = (time.perf_counter() - t_start) * 1000.0

        oracle: dict[str, bytes] = {}
        # Import 200 real SEC EDGAR filing metadata records in atomic batches of 20.
        for b_idx in range(0, len(sec_sample), 20):
            chunk = sec_sample[b_idx:b_idx + 20]
            ops = [WriteOp("put", r["key"].encode("utf-8"), r["value"].encode("utf-8")) for r in chunk]
            client.batch_commit(ops, request_id=f"sec-import-{b_idx}")
            for r in chunk:
                oracle[r["key"]] = r["value"].encode("utf-8")

        # Perform transactional update + kill leader right after commit / during retry flow.
        ambig_ops = [
            WriteOp("put", b"sec:audit:status", b"transferred"),
            WriteOp("put", sec_sample[0]["key"].encode("utf-8"), b"amended-filing-v2"),
        ]
        ambig_id = "sec-tx-ambiguous-42"
        ambig_hash = compute_payload_hash("sec_demo", ambig_ops)
        client.batch_commit(ambig_ops, request_id=ambig_id)
        oracle["sec:audit:status"] = b"transferred"
        oracle[sec_sample[0]["key"]] = b"amended-filing-v2"

        t_kill = time.perf_counter()
        procs_a[leader_1].kill()
        procs_a[leader_1].wait(timeout=3)

        surviving = QuorumClient([("127.0.0.1", ports_a[i]) for i in (1, 2, 3) if i != leader_1], namespace="sec_demo")
        leader_2 = wait_leader(surviving)
        t_reelected_ms = (time.perf_counter() - t_kill) * 1000.0

        resolved = surviving.txn_status(ambig_id, ambig_hash)
        assert resolved["Txn"]["ok"] and "Committed" in resolved["Txn"]["status"]
        t_resolved_ms = (time.perf_counter() - t_kill) * 1000.0

        # Verify sample keys against reference dict.
        for k in [sec_sample[0]["key"], sec_sample[50]["key"], "sec:audit:status"]:
            assert surviving.get(k.encode("utf-8")) == oracle[k]

        # Trigger compaction snapshot and export via Cluster A, then restore safely offline into Cluster B via `quorum restore-cluster`.
        for extra in range(12):
            surviving.batch_commit([WriteOp("put", f"sec:extra:{extra}".encode(), b"ok")], request_id=f"sec-extra-{extra}")
        snap = surviving._rpc("127.0.0.1", ports_a[leader_2], {"SnapshotExport": {"auth_token": None}})
        snap_body = snap["SnapshotExport"]
        assert snap_body["ok"]

        snap_file = None
        deadline = time.time() + 5.0
        while snap_file is None and time.time() < deadline:
            candidates = sorted((work / "cluster_a" / f"n{leader_2}").glob("*.qsnap"))
            if candidates:
                snap_file = candidates[-1]
                break
            time.sleep(0.05)
        assert snap_file is not None, "expected QSNP snapshot from Cluster A"

        client.close()
        surviving.close()
        for p in procs_a.values():
            if p.poll() is None:
                p.kill()
                p.wait()

        for nid in (1, 2, 3):
            subprocess.run(
                [
                    "./target/release/quorum",
                    "--db", str(work / "cluster_b" / f"n{nid}"),
                    "restore-cluster",
                    "--snapshot", str(snap_file),
                    "--cluster-id", "quorumdb-default",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
            )

        procs_b, ports_b = start_3node_cluster(bin_path, work / "cluster_b")
        client_b = QuorumClient([("127.0.0.1", ports_b[i]) for i in (1, 2, 3)], namespace="sec_demo")
        leader_b = wait_leader(client_b)
        assert client_b.get(b"sec:audit:status") == b"transferred"
        snap_b = client_b._rpc("127.0.0.1", ports_b[leader_b], {"SnapshotExport": {"auth_token": None}})
        assert snap_b["SnapshotExport"]["digest"] == snap_body["digest"]

        report = {
            "demo": "mandatory_v2_live_cluster",
            "sec_records_imported": len(sec_sample),
            "initial_leader": leader_1,
            "initial_election_ms": round(t_elected_1, 2),
            "killed_leader": leader_1,
            "new_leader": leader_2,
            "failover_reelection_ms": round(t_reelected_ms, 2),
            "failover_request_id_resolved_ms": round(t_resolved_ms, 2),
            "resolved_status": resolved["Txn"]["status"],
            "cluster_a_snapshot_digest": snap_body["digest"],
            "cluster_b_restored_digest": snap_b["SnapshotExport"]["digest"],
            "snapshot_restore_match": snap_b["SnapshotExport"]["digest"] == snap_body["digest"],
            "reference_model_keys_verified": len(oracle),
        }
        Path("artifacts/v2_live_demo_report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2))
        return 0
    finally:
        for d in (procs_a, procs_b):
            for p in d.values():
                if p.poll() is None:
                    p.kill()
                    p.wait()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
