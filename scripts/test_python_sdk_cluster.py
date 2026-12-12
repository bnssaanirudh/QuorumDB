#!/usr/bin/env python3
"""Live 3-node quorum-server + Python SDK failover and /metrics verification."""

from __future__ import annotations

import json
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sdk" / "python"))
from quorumdb import QuorumClient, WriteOp, compute_payload_hash  # noqa: E402


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def main() -> int:
    bin_path = Path("./target/release/quorum-server")
    if not bin_path.exists():
        raise FileNotFoundError(f"missing release binary {bin_path}")

    work = Path(tempfile.mkdtemp(prefix="quorum-py-e2e-"))
    procs: dict[int, subprocess.Popen] = {}
    try:
        ports = {1: free_port(), 2: free_port(), 3: free_port()}
        mports = {1: free_port(), 2: free_port(), 3: free_port()}

        for nid in (1, 2, 3):
            cmd = [
                str(bin_path),
                "--node-id", str(nid),
                "--listen", f"127.0.0.1:{ports[nid]}",
                "--metrics-addr", f"127.0.0.1:{mports[nid]}",
                "--data-dir", str(work / f"n{nid}"),
                "--election-timeout-ms", str(150 + nid * 60),
            ]
            for pid, pport in ports.items():
                if pid != nid:
                    cmd.extend(["--peer", f"{pid}=127.0.0.1:{pport}"])
            procs[nid] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        client = QuorumClient([("127.0.0.1", ports[i]) for i in (1, 2, 3)], namespace="ledger")

        # Wait for leader election (< 5s).
        leader_id = None
        deadline = time.time() + 5.0
        while time.time() < deadline:
            statuses = client.cluster_status()
            for st in statuses:
                if st.get("role") == "Leader":
                    leader_id = st["node_id"]
                    break
            if leader_id is not None:
                break
            time.sleep(0.05)
        assert leader_id is not None, "no leader elected within 5s"

        ops = [WriteOp("put", b"A", b"90"), WriteOp("put", b"B", b"110")]
        req_id = "sdk-failover-tx-42"
        phash = compute_payload_hash("ledger", ops)

        first = client.batch_commit(ops, request_id=req_id)
        assert first["Txn"]["ok"] is True

        # Abruptly kill leader and resolve same RequestId via Python SDK on surviving quorum.
        procs[leader_id].kill()
        procs[leader_id].wait(timeout=3)

        time.sleep(0.6)
        resolved = client.txn_status(req_id, phash)
        assert resolved["Txn"]["ok"] is True
        assert "Committed" in resolved["Txn"]["status"]

        val_a = client.get(b"A")
        assert val_a == b"90", f"expected b'90', got {val_a!r}"

        # Verify HTTP /health and /metrics on a surviving node.
        surviving = [nid for nid in (1, 2, 3) if nid != leader_id][0]
        with urllib.request.urlopen(f"http://127.0.0.1:{mports[surviving]}/health", timeout=2) as r:
            health = json.loads(r.read().decode("utf-8"))
        with urllib.request.urlopen(f"http://127.0.0.1:{mports[surviving]}/metrics", timeout=2) as r:
            metrics_text = r.read().decode("utf-8")
        assert "quorum_raft_term" in metrics_text

        print(json.dumps({
            "e2e_python_sdk": "ok",
            "killed_leader": leader_id,
            "resolved_status": resolved["Txn"]["status"],
            "read_A": val_a.decode("utf-8"),
            "health_sample": health,
        }, indent=2))
        return 0
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
