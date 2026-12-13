#!/usr/bin/env python3
"""Live 3-node quorum-server + Python SDK failover and /metrics verification."""

from __future__ import annotations

import json
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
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


def verify_tls_mtls_and_rbac(bin_path: Path) -> dict:
    """Verify Python SDK mTLS, CA rejection, RBAC roles, HTTP /metrics auth, and TLS failover."""
    work = Path(tempfile.mkdtemp(prefix="quorum-py-tls-"))
    procs: dict[int, subprocess.Popen] = {}
    try:
        cert_dir = work / "certs"
        rogue_dir = work / "rogue"
        subprocess.run(
            [sys.executable, "scripts/gen_dev_certs.py", "--out-dir", str(cert_dir), "--nodes", "3"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        subprocess.run(
            [sys.executable, "scripts/gen_dev_certs.py", "--out-dir", str(rogue_dir), "--nodes", "3"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        # Allocate 6 distinct ports atomically while sockets stay bound.
        socks = []
        for _ in range(6):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind(("127.0.0.1", 0))
            socks.append(s)
        alloc = [s.getsockname()[1] for s in socks]
        for s in socks:
            s.close()
        ports = {1: alloc[0], 2: alloc[1], 3: alloc[2]}
        mports = {1: alloc[3], 2: alloc[4], 3: alloc[5]}

        ro_tok, rw_tok, adm_tok, peer_tok = "py-ro", "py-rw", "py-adm", "py-peer"
        for nid in (1, 2, 3):
            cmd = [
                str(bin_path),
                "--node-id", str(nid),
                "--cluster-id", "py-tls-cluster",
                "--listen", f"127.0.0.1:{ports[nid]}",
                "--metrics-addr", f"127.0.0.1:{mports[nid]}",
                "--data-dir", str(work / f"n{nid}"),
                "--election-timeout-ms", str(160 + nid * 55),
                "--tls-ca", str(cert_dir / "ca.crt.pem"),
                "--tls-cert", str(cert_dir / f"node{nid}.crt.pem"),
                "--tls-key", str(cert_dir / f"node{nid}.key.pem"),
                "--require-client-mtls",
                "--ro-token", ro_tok,
                "--rw-token", rw_tok,
                "--admin-token", adm_tok,
                "--peer-token", peer_tok,
            ]
            for pid, pport in ports.items():
                if pid != nid:
                    cmd.extend(["--peer", f"{pid}=127.0.0.1:{pport}"])
            procs[nid] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        tls_kwargs = dict(
            tls_ca_file=str(cert_dir / "ca.crt.pem"),
            tls_cert_file=str(cert_dir / "client.crt.pem"),
            tls_key_file=str(cert_dir / "client.key.pem"),
        )
        rw_client = QuorumClient(
            [("127.0.0.1", ports[i]) for i in (1, 2, 3)],
            namespace="sec",
            auth_token=rw_tok,
            **tls_kwargs,
        )
        ro_client = QuorumClient(
            [("127.0.0.1", ports[i]) for i in (1, 2, 3)],
            namespace="sec",
            auth_token=ro_tok,
            **tls_kwargs,
        )
        adm_client = QuorumClient(
            [("127.0.0.1", ports[i]) for i in (1, 2, 3)],
            namespace="sec",
            auth_token=adm_tok,
            **tls_kwargs,
        )

        # Wait for TLS leader.
        leader_id = None
        deadline = time.time() + 6.0
        while time.time() < deadline:
            for st in ro_client.cluster_status():
                if st.get("role") == "Leader":
                    leader_id = st["node_id"]
                    break
            if leader_id is not None:
                break
            time.sleep(0.05)
        assert leader_id is not None, "no TLS leader elected within 6s"

        # Untrusted CA must raise ssl.SSLError cleanly instead of silently retrying.
        bad_ca_client = QuorumClient(
            [("127.0.0.1", ports[leader_id])],
            namespace="sec",
            auth_token=ro_tok,
            tls_ca_file=str(rogue_dir / "ca.crt.pem"),
            tls_cert_file=str(cert_dir / "client.crt.pem"),
            tls_key_file=str(cert_dir / "client.key.pem"),
        )
        ca_rejected = False
        try:
            bad_ca_client.get(b"missing")
        except ssl.SSLError:
            ca_rejected = True
        finally:
            bad_ca_client.close()
        assert ca_rejected, "expected ssl.SSLError for untrusted CA"

        # RO client cannot write, RW client commits, RO reads back.
        ro_denied = False
        try:
            ro_client.batch_commit([WriteOp("put", b"k1", b"v1")], request_id="py-ro-deny")
        except RuntimeError:
            ro_denied = True
        assert ro_denied, "expected RuntimeError when RO token attempts write"

        res = rw_client.batch_commit([WriteOp("put", b"k1", b"v1")], request_id="py-rw-ok")
        assert res["Txn"]["ok"] is True
        assert ro_client.get(b"k1") == b"v1"

        # HTTP /metrics enforces Admin Bearer auth.
        unauth_metrics_denied = False
        try:
            ro_client.fetch_metrics("127.0.0.1", mports[leader_id])
        except urllib.error.HTTPError as e:
            unauth_metrics_denied = e.code in (401, 403)
        assert unauth_metrics_denied, "expected 403 for RO token on /metrics"
        assert "quorum_raft_term" in adm_client.fetch_metrics("127.0.0.1", mports[leader_id])

        # Kill TLS leader and verify read succeeds across surviving quorum.
        procs[leader_id].kill()
        procs[leader_id].wait(timeout=3)
        time.sleep(0.7)
        assert ro_client.get(b"k1") == b"v1"

        rw_client.close()
        ro_client.close()
        adm_client.close()
        return {
            "e2e_python_sdk_tls": "ok",
            "killed_tls_leader": leader_id,
            "ca_rejected": ca_rejected,
            "ro_write_denied": ro_denied,
        }
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    rc = main()
    if rc == 0:
        tls_res = verify_tls_mtls_and_rbac(Path("./target/release/quorum-server"))
        print(json.dumps(tls_res, indent=2))
    raise SystemExit(rc)
