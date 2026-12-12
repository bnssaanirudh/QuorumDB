#!/usr/bin/env python3
"""Controlled 3-node replicated comparison: QuorumDB vs etcd (v3.x) on localhost."""

from __future__ import annotations

import json
from pathlib import Path
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sdk" / "python"))
from quorumdb import QuorumClient, WriteOp  # noqa: E402


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def bench_quorumdb_3node(ops: int = 200) -> dict:
    bin_path = Path("./target/release/quorum-server")
    work = Path(tempfile.mkdtemp(prefix="qdb-3node-bench-"))
    procs: dict[int, subprocess.Popen] = {}
    try:
        ports = {1: free_port(), 2: free_port(), 3: free_port()}
        for nid in (1, 2, 3):
            cmd = [
                str(bin_path),
                "--node-id", str(nid),
                "--listen", f"127.0.0.1:{ports[nid]}",
                "--data-dir", str(work / f"n{nid}"),
                "--election-timeout-ms", str(150 + nid * 60),
            ]
            for pid, pport in ports.items():
                if pid != nid:
                    cmd.extend(["--peer", f"{pid}=127.0.0.1:{pport}"])
            procs[nid] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        client = QuorumClient([("127.0.0.1", ports[i]) for i in (1, 2, 3)], namespace="bench")
        leader_id = None
        deadline = time.time() + 5.0
        while time.time() < deadline:
            for st in client.cluster_status():
                if st.get("role") == "Leader":
                    leader_id = st["node_id"]
                    break
            if leader_id is not None:
                break
            time.sleep(0.05)
        assert leader_id is not None, "quorumdb leader timeout"

        # Warm quorum write throughput + latency.
        write_lat_ms = []
        t0 = time.perf_counter()
        for i in range(ops):
            w0 = time.perf_counter()
            client.batch_commit([WriteOp("put", f"k:{i:06}".encode(), b"v" * 128)], request_id=f"qb-{i}")
            write_lat_ms.append((time.perf_counter() - w0) * 1000.0)
        write_s = time.perf_counter() - t0

        read_lat_ms = []
        r0_all = time.perf_counter()
        for i in range(ops):
            r0 = time.perf_counter()
            v = client.get(f"k:{i:06}".encode())
            assert v is not None
            read_lat_ms.append((time.perf_counter() - r0) * 1000.0)
        read_s = time.perf_counter() - r0_all

        # Failover timing: kill leader, measure time until surviving nodes elect new leader & commit.
        f0 = time.perf_counter()
        procs[leader_id].kill()
        procs[leader_id].wait(timeout=3)
        surviving = QuorumClient([("127.0.0.1", ports[i]) for i in (1, 2, 3) if i != leader_id], namespace="bench")
        surviving.batch_commit([WriteOp("put", b"post-failover", b"ok")], request_id="qb-failover")
        failover_ms = (time.perf_counter() - f0) * 1000.0
        client.close()
        surviving.close()

        write_lat_ms.sort()
        read_lat_ms.sort()
        return {
            "system": "quorumdb_3node_tcp",
            "ops": ops,
            "write_ops_per_sec": round(ops / write_s, 2),
            "write_p50_ms": round(statistics.median(write_lat_ms), 3),
            "write_p95_ms": round(write_lat_ms[int(0.95 * (ops - 1))], 3),
            "read_ops_per_sec": round(ops / read_s, 2),
            "read_p50_ms": round(statistics.median(read_lat_ms), 3),
            "read_p95_ms": round(read_lat_ms[int(0.95 * (ops - 1))], 3),
            "failover_commit_ms": round(failover_ms, 2),
        }
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        shutil.rmtree(work, ignore_errors=True)


def bench_etcd_3node(ops: int = 200) -> dict:
    etcd_bin = Path("/opt/etcd/etcd")
    etcdctl_bin = Path("/opt/etcd/etcdctl")
    if not etcd_bin.exists():
        return {"system": "etcd", "error": "not installed"}

    work = Path(tempfile.mkdtemp(prefix="etcd-3node-bench-"))
    procs: dict[int, subprocess.Popen] = {}
    try:
        cports = {1: free_port(), 2: free_port(), 3: free_port()}
        pports = {1: free_port(), 2: free_port(), 3: free_port()}
        initial = ",".join(f"n{i}=http://127.0.0.1:{pports[i]}" for i in (1, 2, 3))

        for i in (1, 2, 3):
            cmd = [
                str(etcd_bin),
                "--name", f"n{i}",
                "--data-dir", str(work / f"n{i}"),
                "--listen-client-urls", f"http://127.0.0.1:{cports[i]}",
                "--advertise-client-urls", f"http://127.0.0.1:{cports[i]}",
                "--listen-peer-urls", f"http://127.0.0.1:{pports[i]}",
                "--initial-advertise-peer-urls", f"http://127.0.0.1:{pports[i]}",
                "--initial-cluster", initial,
                "--initial-cluster-token", "qdb-etcd-bench",
                "--initial-cluster-state", "new",
                "--heartbeat-interval", "100",
                "--election-timeout", "500",
                "--log-level", "error",
            ]
            procs[i] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        eps = ",".join(f"127.0.0.1:{cports[i]}" for i in (1, 2, 3))
        deadline = time.time() + 10.0
        leader_idx = None
        while time.time() < deadline:
            res = subprocess.run(
                [str(etcdctl_bin), "--endpoints", eps, "endpoint", "status", "-w", "json"],
                capture_output=True, text=True
            )
            if res.returncode == 0 and res.stdout.strip():
                try:
                    items = json.loads(res.stdout)
                    for idx, item in enumerate(items, start=1):
                        st = item.get("Status", {})
                        if st.get("leader") and str(st.get("leader")) == str(st.get("header", {}).get("member_id")):
                            leader_idx = idx
                            break
                    if leader_idx is not None:
                        break
                except json.JSONDecodeError:
                    pass
            time.sleep(0.1)
        assert leader_idx is not None, "etcd leader timeout"

        # Use etcd HTTP v3 JSON gateway or etcdctl? Measuring HTTP v3 /kv/put + /kv/range avoids subprocess spawn overhead!
        def etcd_http(port: int, path: str, body: dict) -> dict:
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}{path}",
                data=json.dumps(body).encode("utf-8"),
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=3) as r:
                return json.loads(r.read().decode("utf-8"))

        import base64
        val_b64 = base64.b64encode(b"v" * 128).decode("ascii")
        leader_port = cports[leader_idx]

        write_lat_ms = []
        t0 = time.perf_counter()
        for i in range(ops):
            kb64 = base64.b64encode(f"k:{i:06}".encode()).decode("ascii")
            w0 = time.perf_counter()
            etcd_http(leader_port, "/v3/kv/put", {"key": kb64, "value": val_b64})
            write_lat_ms.append((time.perf_counter() - w0) * 1000.0)
        write_s = time.perf_counter() - t0

        read_lat_ms = []
        r0_all = time.perf_counter()
        for i in range(ops):
            kb64 = base64.b64encode(f"k:{i:06}".encode()).decode("ascii")
            r0 = time.perf_counter()
            resp = etcd_http(leader_port, "/v3/kv/range", {"key": kb64, "linearizable": True})
            assert resp.get("kvs")
            read_lat_ms.append((time.perf_counter() - r0) * 1000.0)
        read_s = time.perf_counter() - r0_all

        # Failover timing: kill leader, wait for surviving node commit.
        surviving_ports = [cports[i] for i in (1, 2, 3) if i != leader_idx]
        f0 = time.perf_counter()
        procs[leader_idx].kill()
        procs[leader_idx].wait(timeout=3)
        ok = False
        last_err = None
        while time.perf_counter() - f0 < 15.0:
            for sp in surviving_ports:
                try:
                    etcd_http(sp, "/v3/kv/put", {"key": base64.b64encode(b"post-failover").decode(), "value": val_b64})
                    ok = True
                    break
                except Exception as exc:
                    last_err = str(exc)
            if ok:
                break
            time.sleep(0.05)
        assert ok, f"etcd failover write failed: {last_err}"
        failover_ms = (time.perf_counter() - f0) * 1000.0

        write_lat_ms.sort()
        read_lat_ms.sort()
        return {
            "system": "etcd_v3_7_4_http_gateway",
            "ops": ops,
            "write_ops_per_sec": round(ops / write_s, 2),
            "write_p50_ms": round(statistics.median(write_lat_ms), 3),
            "write_p95_ms": round(write_lat_ms[int(0.95 * (ops - 1))], 3),
            "read_ops_per_sec": round(ops / read_s, 2),
            "read_p50_ms": round(statistics.median(read_lat_ms), 3),
            "read_p95_ms": round(read_lat_ms[int(0.95 * (ops - 1))], 3),
            "failover_commit_ms": round(failover_ms, 2),
        }
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        shutil.rmtree(work, ignore_errors=True)


def main() -> int:
    q = bench_quorumdb_3node(200)
    e = bench_etcd_3node(200)
    out = {
        "gate": "Q5_replicated_baseline",
        "note": "QuorumDB uses persistent framed TCP keep-alive RPC with cached leader endpoint in Python SDK; etcd uses HTTP/1.1 JSON gateway v3.",
        "quorumdb_3node": q,
        "etcd_3node": e,
    }
    Path("artifacts/v2_replicated_vs_etcd.json").write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
