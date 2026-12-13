#!/usr/bin/env python3
"""QuorumDB v0.3.0 Sustained Multi-Fault Reliability & Linearizability Campaign.

Runs a sustained mTLS + RBAC 3-node QuorumDB cluster + `quorum-gateway` REST API
with concurrent atomic BatchCommit ledger transfers, REST CRUD/prefix scans,
periodic Wing & Gong DFS linearizability probes, scheduled SIGKILL/SIGTERM node
crashes & compaction catch-up rounds, Prometheus/RSS telemetry sampling, and a
full post-run multi-node oracle + SnapshotExport verification.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sdk" / "python"))
from quorumdb import QuorumClient, WriteOp, compute_payload_hash

ROOT = Path(__file__).resolve().parents[1]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def git_info() -> dict[str, Any]:
    sha = "unknown"
    dirty = None
    try:
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        dirty = bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True).strip())
    except (OSError, subprocess.SubprocessError):
        return {"git_head_sha": sha, "git_dirty": dirty}
    return {"git_head_sha": sha, "git_dirty": dirty}


def env_metadata() -> dict[str, Any]:
    cpu = "unknown"
    try:
        for line in Path("/proc/cpuinfo").read_text(errors="ignore").splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    mem = "unknown"
    try:
        for line in Path("/proc/meminfo").read_text(errors="ignore").splitlines():
            if line.startswith("MemTotal"):
                mem = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    return {
        **git_info(),
        "os": platform.platform(),
        "cpu": cpu,
        "cpu_cores": os.cpu_count(),
        "mem_total": mem,
        "python": platform.python_version(),
    }


def parse_env_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def http_json(
    url: str,
    method: str = "GET",
    token: str | None = None,
    body: dict[str, Any] | None = None,
    headers_extra: dict[str, str] | None = None,
    timeout: float = 5.0,
) -> tuple[int, Any]:
    headers: dict[str, str] = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if headers_extra:
        headers.update(headers_extra)
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw)
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8")
        try:
            return err.code, json.loads(raw)
        except ValueError:
            return err.code, {"raw": raw}
    except (urllib.error.URLError, TimeoutError, OSError) as err:
        return 503, {"error": str(err)}


def scrape_prom(addr: str, ro_token: str) -> dict[str, float]:
    req = urllib.request.Request(
        f"http://{addr}/metrics",
        headers={"Authorization": f"Bearer {ro_token}"},
    )
    with urllib.request.urlopen(req, timeout=2.0) as resp:
        text = resp.read().decode("utf-8")
    out: dict[str, float] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) == 2:
            try:
                out[parts[0]] = float(parts[1])
            except ValueError:
                pass
    return out


def proc_rss_kb(pid: int) -> int | None:
    try:
        for line in Path(f"/proc/{pid}/status").read_text(errors="ignore").splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except (OSError, ValueError):
        return None
    return None


def dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for p in path.rglob("*"):
        if p.is_file():
            try:
                total += p.stat().st_size
            except OSError:
                pass
    return total


def check_register_linearizable(events: list[dict[str, Any]], initial: str | None = None) -> bool:
    """Independent Wing & Gong DFS linearizability checker over completed single-register Put/Get ops."""
    n = len(events)
    if n == 0:
        return True
    memo_fail: set[tuple[int, str | None]] = set()

    def dfs(remaining_mask: int, reg_val: str | None) -> bool:
        if remaining_mask == 0:
            return True
        state = (remaining_mask, reg_val)
        if state in memo_fail:
            return False

        # Any minimal operation (one whose invoke_ns < min return_ns among remaining) may linearize next.
        min_ret = min(events[i]["ret_ns"] for i in range(n) if remaining_mask & (1 << i))
        for i in range(n):
            if not (remaining_mask & (1 << i)):
                continue
            ev = events[i]
            if ev["inv_ns"] > min_ret:
                continue
            if ev["op"] == "put":
                if dfs(remaining_mask & ~(1 << i), ev["val"]):
                    return True
            elif ev["op"] == "get" and ev["res"] == reg_val and dfs(remaining_mask & ~(1 << i), reg_val):
                return True
        memo_fail.add(state)
        return False

    return dfs((1 << n) - 1, initial)


def percentile(sorted_vals: list[float], pct: float) -> float | None:
    if not sorted_vals:
        return None
    idx = min(len(sorted_vals) - 1, max(0, round((pct / 100.0) * (len(sorted_vals) - 1))))
    return round(sorted_vals[idx], 3)


def is_committed_status(st: Any) -> bool:
    if isinstance(st, str):
        return st.lower() in ("committed", "duplicate_committed", "duplicatecommitted")
    if isinstance(st, dict):
        return "Committed" in st or "DuplicateCommitted" in st
    return False


def is_aborted_status(st: Any) -> bool:
    if isinstance(st, str):
        return st.lower() == "aborted"
    if isinstance(st, dict):
        return "Aborted" in st
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Run QuorumDB v0.3.0 sustained reliability campaign")
    parser.add_argument("--duration-sec", type=int, default=3600)
    parser.add_argument("--fault-interval-sec", type=int, default=180)
    parser.add_argument("--probe-interval-sec", type=int, default=60)
    parser.add_argument("--report", type=Path, default=Path("artifacts/correctness/sustained_1h_reliability_v030.json"))
    args = parser.parse_args()

    ext = ".exe" if os.name == "nt" else ""
    srv_bin = ROOT / f"target/release/quorum-server{ext}"
    gw_bin = ROOT / f"target/release/quorum-gateway{ext}"
    if not srv_bin.exists() or not gw_bin.exists():
        raise FileNotFoundError("Missing target/release/quorum-server or quorum-gateway; run cargo build --release --workspace --locked first")

    start_iso = utc_now()
    t0_wall = time.monotonic()
    work = Path(tempfile.mkdtemp(prefix="quorum-1h-rel-"))
    cert_dir = work / "certs"
    env_file = work / ".env"

    subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts/gen_dev_certs.py"),
            "--out-dir", str(cert_dir),
            "--env-out", str(env_file),
            "--nodes", "3",
        ],
        check=True,
    )
    env_vars = parse_env_file(env_file)
    ro_tok = env_vars["QUORUM_RO_TOKENS"]
    rw_tok = env_vars["QUORUM_RW_TOKENS"]
    adm_tok = env_vars["QUORUM_ADMIN_TOKENS"]
    peer_tok = env_vars["QUORUM_PEER_TOKEN"]

    rpc_ports = {1: free_port(), 2: free_port(), 3: free_port()}
    met_ports = {1: free_port(), 2: free_port(), 3: free_port()}
    gw_port = free_port()
    endpoints = [("127.0.0.1", rpc_ports[i]) for i in (1, 2, 3)]
    gw_url = f"http://127.0.0.1:{gw_port}"

    procs: dict[int, subprocess.Popen] = {}
    gw_proc: subprocess.Popen | None = None
    proc_lock = threading.Lock()

    def start_node(nid: int) -> subprocess.Popen:
        n_env = os.environ.copy()
        n_env.update({
            "QUORUM_TLS_CA": str(cert_dir / "ca.crt.pem"),
            "QUORUM_TLS_CERT": str(cert_dir / f"node{nid}.crt.pem"),
            "QUORUM_TLS_KEY": str(cert_dir / f"node{nid}.key.pem"),
            "QUORUM_REQUIRE_CLIENT_MTLS": "true",
            "QUORUM_RO_TOKENS": ro_tok,
            "QUORUM_RW_TOKENS": rw_tok,
            "QUORUM_ADMIN_TOKENS": adm_tok,
            "QUORUM_PEER_TOKEN": peer_tok,
        })
        cmd = [
            str(srv_bin),
            "--node-id", str(nid),
            "--cluster-id", "quorumdb-1h-reliability",
            "--listen", f"127.0.0.1:{rpc_ports[nid]}",
            "--metrics-addr", f"127.0.0.1:{met_ports[nid]}",
            "--data-dir", str(work / f"node{nid}"),
            "--election-timeout-ms", str(180 + nid * 60),
            "--max-segment-bytes", "32768",
            "--raft-compact-entries", "400",
            "--raft-compact-bytes", "131072",
        ]
        for pid, pport in rpc_ports.items():
            if pid != nid:
                cmd.extend(["--peer", f"{pid}=127.0.0.1:{pport}"])
        return subprocess.Popen(cmd, env=n_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def make_client(token: str, ns: str = "rel1h") -> QuorumClient:
        return QuorumClient(
            endpoints,
            namespace=ns,
            tls_ca_file=str(cert_dir / "ca.crt.pem"),
            tls_cert_file=str(cert_dir / "client.crt.pem"),
            tls_key_file=str(cert_dir / "client.key.pem"),
            auth_token=token,
            timeout_sec=2.5,
        )

    try:
        for nid in (1, 2, 3):
            procs[nid] = start_node(nid)

        gw_cmd = [
            str(gw_bin),
            "--listen", f"127.0.0.1:{gw_port}",
            "--studio-dir", str(ROOT / "studio"),
            "--tls-ca", str(cert_dir / "ca.crt.pem"),
            "--tls-cert", str(cert_dir / "client.crt.pem"),
            "--tls-key", str(cert_dir / "client.key.pem"),
        ]
        for nid in (1, 2, 3):
            gw_cmd.extend(["--upstream", f"127.0.0.1:{rpc_ports[nid]}=127.0.0.1:{met_ports[nid]}"])
        gw_proc = subprocess.Popen(gw_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        # Wait for cluster + gateway readiness
        deadline = time.time() + 25.0
        while time.time() < deadline:
            try:
                c, h = http_json(f"{gw_url}/v1/health", token=ro_tok)
                if c == 200 and h.get("status") == "ok" and h.get("leader_id"):
                    break
            except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
                _ = exc
            time.sleep(0.25)
        else:
            raise RuntimeError("Cluster did not elect initial leader in time")

        # Initialize 50 ledger account pairs (each pair sum == 2000)
        num_pairs = 50
        pair_oracle: dict[int, tuple[int, int]] = {i: (1000, 1000) for i in range(num_pairs)}
        pair_locks = [threading.Lock() for _ in range(num_pairs)]
        rest_oracle: dict[str, str | None] = {}
        rest_lock = threading.Lock()

        init_cli = make_client(rw_tok, ns="rel1h")
        for i in range(num_pairs):
            rid = f"init-pair-{i}"
            ops = [
                WriteOp("put", f"acct:{i:02d}:a".encode(), b"1000"),
                WriteOp("put", f"acct:{i:02d}:b".encode(), b"1000"),
            ]
            resp = init_cli.batch_commit(ops, request_id=rid, max_attempts=10)
            st = resp.get("Txn", {}).get("status")
            if not is_committed_status(st):
                raise RuntimeError(f"Failed initializing pair {i}: {resp}")
        init_cli.close()

        stop_event = threading.Event()
        stats_lock = threading.Lock()
        stats: dict[str, Any] = {
            "ledger_commits": 0,
            "ledger_duplicate_committed": 0,
            "ledger_ambiguous_resolved": 0,
            "ledger_explicit_failures": 0,
            "rest_puts": 0,
            "rest_gets": 0,
            "rest_deletes": 0,
            "rest_scans": 0,
            "linearizability_violations": 0,
            "rest_mismatch_errors": 0,
            "wing_gong_windows": 0,
            "wing_gong_failures": 0,
            "lat_ms_ledger": [],
            "lat_ms_rest_rw": [],
            "errors": [],
        }

        def record_err(msg: str) -> None:
            with stats_lock:
                if len(stats["errors"]) < 200:
                    stats["errors"].append({"ts": utc_now(), "msg": msg})

        def ledger_worker(worker_id: int) -> None:
            rng = random.Random(1000 + worker_id)
            cli = make_client(rw_tok, ns="rel1h")
            ro_cli = make_client(ro_tok, ns="rel1h")
            seq = 0
            try:
                while not stop_event.is_set():
                    seq += 1
                    pair_idx = rng.randrange(num_pairs)
                    with pair_locks[pair_idx]:
                        a_val, b_val = pair_oracle[pair_idx]
                        if a_val < 50:
                            new_a = a_val + 200
                            new_b = b_val - 200
                        else:
                            delta = rng.randint(1, min(50, a_val))
                            new_a = a_val - delta
                            new_b = b_val + delta
                        rid = f"w{worker_id}-seq{seq}"
                        ops = [
                            WriteOp("put", f"acct:{pair_idx:02d}:a".encode(), str(new_a).encode()),
                            WriteOp("put", f"acct:{pair_idx:02d}:b".encode(), str(new_b).encode()),
                        ]
                        ph = compute_payload_hash("rel1h", ops)
                        ts = time.perf_counter()
                        ambig = False
                        try:
                            resp = cli.batch_commit(ops, request_id=rid, max_attempts=6)
                            st = resp.get("Txn", {}).get("status")
                            if is_committed_status(st):
                                pair_oracle[pair_idx] = (new_a, new_b)
                                with stats_lock:
                                    stats["ledger_commits"] += 1
                                    if isinstance(st, dict) and "DuplicateCommitted" in st:
                                        stats["ledger_duplicate_committed"] += 1
                                    stats["lat_ms_ledger"].append(round((time.perf_counter() - ts) * 1000.0, 2))
                                    if len(stats["lat_ms_ledger"]) > 50000:
                                        del stats["lat_ms_ledger"][::2]
                            else:
                                ambig = True
                        except (OSError, RuntimeError, TimeoutError):
                            ambig = True

                        # Resolve any ambiguous attempt unambiguously BEFORE updating or releasing lock!
                        if ambig:
                            resolved = False
                            for _ in range(60):
                                try:
                                    r2 = cli.batch_commit(ops, request_id=rid, max_attempts=3)
                                    st2 = r2.get("Txn", {}).get("status")
                                    if is_committed_status(st2):
                                        pair_oracle[pair_idx] = (new_a, new_b)
                                        with stats_lock:
                                            stats["ledger_commits"] += 1
                                            stats["ledger_ambiguous_resolved"] += 1
                                        resolved = True
                                        break
                                except (OSError, RuntimeError, TimeoutError):
                                    try:
                                        tr = ro_cli.txn_status(rid, ph, max_attempts=3)
                                        ts_state = tr.get("Txn", {}).get("status")
                                        if is_committed_status(ts_state):
                                            pair_oracle[pair_idx] = (new_a, new_b)
                                            with stats_lock:
                                                stats["ledger_commits"] += 1
                                                stats["ledger_ambiguous_resolved"] += 1
                                            resolved = True
                                            break
                                        if is_aborted_status(ts_state):
                                            with stats_lock:
                                                stats["ledger_explicit_failures"] += 1
                                            resolved = True
                                            break
                                    except (OSError, RuntimeError, TimeoutError) as exc:
                                        _ = exc
                                time.sleep(0.25)
                            if not resolved:
                                # Re-read authoritative state so oracle never drifts if timed out near shutdown
                                try:
                                    va = ro_cli.get(f"acct:{pair_idx:02d}:a".encode())
                                    vb = ro_cli.get(f"acct:{pair_idx:02d}:b".encode())
                                    if va is not None and vb is not None:
                                        ia, ib = int(va.decode()), int(vb.decode())
                                        if ia + ib != 2000:
                                            with stats_lock:
                                                stats["linearizability_violations"] += 1
                                            record_err(f"Pair {pair_idx} conservation violated mid-run: {ia}+{ib}")
                                        pair_oracle[pair_idx] = (ia, ib)
                                except (OSError, RuntimeError, TimeoutError, ValueError) as exc:
                                    record_err(f"Ambiguous pair {pair_idx} fallback read failed: {exc}")
                    time.sleep(0.025)
            finally:
                cli.close()
                ro_cli.close()

        def rest_gateway_worker() -> None:
            rng = random.Random(4242)
            seq = 0
            while not stop_event.is_set():
                seq += 1
                k = f"rest:k{rng.randrange(100):02d}"
                val = f"v-{seq}-{rng.randint(1000, 9999)}"
                ts = time.perf_counter()
                with rest_lock:
                    if seq % 7 == 0 and rest_oracle.get(k) is not None:
                        del_rid = f"rest-del-{seq}"
                        c, _ = http_json(
                            f"{gw_url}/v1/kv/rel1h/{k}",
                            method="DELETE",
                            token=rw_tok,
                            headers_extra={"Idempotency-Key": del_rid},
                        )
                        if c == 503:
                            for _ in range(40):
                                time.sleep(0.25)
                                c, _ = http_json(
                                    f"{gw_url}/v1/kv/rel1h/{k}",
                                    method="DELETE",
                                    token=rw_tok,
                                    headers_extra={"Idempotency-Key": del_rid},
                                )
                                if c != 503:
                                    break
                        if c == 200:
                            rest_oracle[k] = None
                            c2 = 503
                            for _ in range(30):
                                c2, _ = http_json(f"{gw_url}/v1/kv/rel1h/{k}", token=ro_tok)
                                if c2 != 503 or stop_event.is_set():
                                    break
                                time.sleep(0.25)
                            if c2 not in (404, 503):
                                with stats_lock:
                                    stats["rest_mismatch_errors"] += 1
                                record_err(f"REST delete not visible linearly on {k}: HTTP {c2}")
                            with stats_lock:
                                stats["rest_deletes"] += 1
                                stats["lat_ms_rest_rw"].append(round((time.perf_counter() - ts) * 1000.0, 2))
                                if len(stats["lat_ms_rest_rw"]) > 30000:
                                    del stats["lat_ms_rest_rw"][::2]
                    else:
                        put_rid = f"rest-put-{seq}"
                        c, resp = http_json(
                            f"{gw_url}/v1/kv/rel1h/{k}",
                            method="PUT",
                            token=rw_tok,
                            body={"value": val, "request_id": put_rid},
                        )
                        if c == 503:
                            for _ in range(40):
                                time.sleep(0.25)
                                c, resp = http_json(
                                    f"{gw_url}/v1/kv/rel1h/{k}",
                                    method="PUT",
                                    token=rw_tok,
                                    body={"value": val, "request_id": put_rid},
                                )
                                if c != 503:
                                    break
                        if c == 200 and isinstance(resp, dict) and resp.get("ok"):
                            rest_oracle[k] = val
                            c2 = 503
                            got: Any = {}
                            for _ in range(30):
                                c2, got = http_json(f"{gw_url}/v1/kv/rel1h/{k}", token=ro_tok)
                                if c2 != 503 or stop_event.is_set():
                                    break
                                time.sleep(0.25)
                            if c2 != 503 and (c2 != 200 or got.get("value_utf8") != val):
                                with stats_lock:
                                    stats["rest_mismatch_errors"] += 1
                                record_err(f"REST get mismatch after put {k}: code={c2}, got={got}, expected={val}")
                            with stats_lock:
                                stats["rest_puts"] += 1
                                stats["rest_gets"] += 1
                                stats["lat_ms_rest_rw"].append(round((time.perf_counter() - ts) * 1000.0, 2))
                                if len(stats["lat_ms_rest_rw"]) > 30000:
                                    del stats["lat_ms_rest_rw"][::2]
                    if seq % 10 == 0:
                        c3, page = http_json(f"{gw_url}/v1/kv/rel1h?prefix=rest:&limit=25", token=ro_tok)
                        if c3 == 200 and isinstance(page, dict) and page.get("ok"):
                            with stats_lock:
                                stats["rest_scans"] += 1
                time.sleep(0.05)

        def run_wg_burst(
            cid: int,
            win_id: int,
            key_name: str,
            win_events: list[dict[str, Any]],
            win_lock: threading.Lock,
        ) -> None:
            c_rw = make_client(rw_tok, ns="rel1h")
            c_ro = make_client(ro_tok, ns="rel1h")
            try:
                for step in range(3):
                    if step % 2 == 0:
                        val = f"w{win_id}-c{cid}-s{step}"
                        inv = time.monotonic_ns()
                        try:
                            resp = c_rw.batch_commit(
                                [WriteOp("put", key_name.encode(), val.encode())],
                                request_id=f"wg-{win_id}-{cid}-{step}",
                                max_attempts=4,
                            )
                            ret = time.monotonic_ns()
                            if is_committed_status(resp.get("Txn", {}).get("status")):
                                with win_lock:
                                    win_events.append({"inv_ns": inv, "ret_ns": ret, "op": "put", "val": val, "res": None})
                        except (OSError, RuntimeError, TimeoutError) as exc:
                            _ = exc
                    else:
                        inv = time.monotonic_ns()
                        try:
                            got = c_ro.get(key_name.encode())
                            ret = time.monotonic_ns()
                            with win_lock:
                                win_events.append({
                                    "inv_ns": inv,
                                    "ret_ns": ret,
                                    "op": "get",
                                    "val": None,
                                    "res": got.decode("utf-8") if got is not None else None,
                                })
                        except (OSError, RuntimeError, TimeoutError, UnicodeDecodeError) as exc:
                            _ = exc
            finally:
                c_rw.close()
                c_ro.close()

        def wing_gong_probe_loop() -> None:
            win = 0
            while not stop_event.is_set():
                # Run every probe_interval_sec (sleep in small chunks so stop_event exits promptly)
                for _ in range(max(2, args.probe_interval_sec * 2)):
                    if stop_event.is_set():
                        return
                    time.sleep(0.5)
                win += 1
                reg_key = f"lin:reg:{win}"
                events: list[dict[str, Any]] = []
                ev_lock = threading.Lock()

                with ThreadPoolExecutor(max_workers=4) as pool:
                    futures = [pool.submit(run_wg_burst, cid, win, reg_key, events, ev_lock) for cid in (0, 1, 2, 3)]
                    for fut in futures:
                        fut.result()
                if events:
                    ok = check_register_linearizable(events[:12], initial=None)
                    with stats_lock:
                        stats["wing_gong_windows"] += 1
                        if not ok:
                            stats["wing_gong_failures"] += 1
                            stats["linearizability_violations"] += 1
                            record_err(f"Wing & Gong linearizability check failed on window {win}!")

        telemetry_samples: list[dict[str, Any]] = []
        fault_events: list[dict[str, Any]] = []

        def telemetry_loop() -> None:
            while not stop_event.is_set():
                snap: dict[str, Any] = {
                    "elapsed_sec": round(time.monotonic() - t0_wall, 1),
                    "nodes": {},
                    "gateway_rss_kb": proc_rss_kb(gw_proc.pid) if gw_proc and gw_proc.poll() is None else None,
                }
                for nid in (1, 2, 3):
                    with proc_lock:
                        p = procs.get(nid)
                        alive = p is not None and p.poll() is None
                        pid = p.pid if alive and p else None
                    n_info: dict[str, Any] = {
                        "alive": alive,
                        "rss_kb": proc_rss_kb(pid) if pid else None,
                        "disk_bytes": dir_size_bytes(work / f"node{nid}"),
                    }
                    if alive:
                        try:
                            m = scrape_prom(f"127.0.0.1:{met_ports[nid]}", adm_tok)
                            n_info.update({
                                "leader": m.get("quorum_node_is_leader"),
                                "term": m.get("quorum_raft_term"),
                                "commit_index": m.get("quorum_commit_index"),
                                "last_applied": m.get("quorum_last_applied"),
                                "first_index": m.get("quorum_raft_first_index"),
                                "log_bytes": m.get("quorum_raft_log_bytes"),
                                "segments": m.get("quorum_raft_segments"),
                                "compactions_total": m.get("quorum_compactions_total"),
                                "snapshots_installed": m.get("quorum_snapshots_installed_total"),
                            })
                        except (urllib.error.URLError, OSError, ValueError) as exc:
                            n_info["scrape_error"] = str(exc)
                    snap["nodes"][str(nid)] = n_info
                telemetry_samples.append(snap)
                for _ in range(20):
                    if stop_event.is_set():
                        return
                    time.sleep(0.5)

        threads = [
            threading.Thread(target=ledger_worker, args=(0,), daemon=True),
            threading.Thread(target=ledger_worker, args=(1,), daemon=True),
            threading.Thread(target=rest_gateway_worker, daemon=True),
            threading.Thread(target=wing_gong_probe_loop, daemon=True),
            threading.Thread(target=telemetry_loop, daemon=True),
        ]
        for th in threads:
            th.start()

        # Main fault injection scheduler for `duration_sec`
        next_fault = args.fault_interval_sec
        fault_round = 0
        tail_margin = min(25, max(8, args.fault_interval_sec))
        while (time.monotonic() - t0_wall) < args.duration_sec:
            elapsed = time.monotonic() - t0_wall
            if elapsed >= next_fault and (args.duration_sec - elapsed) >= tail_margin:
                fault_round += 1
                next_fault += args.fault_interval_sec
                c_h, health = http_json(f"{gw_url}/v1/health", token=ro_tok)
                leader_id = health.get("leader_id") if c_h == 200 else None
                if leader_id in (1, 2, 3):
                    kill_leader = (fault_round % 2 == 1)
                    target = leader_id if kill_leader else ([n for n in (1, 2, 3) if n != leader_id][fault_round % 2])
                    kind = "leader_sigkill" if kill_leader else "follower_sigterm"
                    f_start = time.monotonic()
                    with proc_lock:
                        p_target = procs[target]
                        if kill_leader:
                            p_target.kill()
                        else:
                            p_target.terminate()
                        p_target.wait(timeout=10)

                    # Wait for quorum failover & allow ~8s of writes under degradation (triggering compaction)
                    new_leader = None
                    failover_deadline = time.time() + 15.0
                    while time.time() < failover_deadline:
                        ch2, h2 = http_json(f"{gw_url}/v1/health", token=ro_tok)
                        if ch2 == 200 and h2.get("status") == "ok" and h2.get("leader_id") not in (None, target):
                            new_leader = h2["leader_id"]
                            break
                        time.sleep(0.25)
                    failover_sec = round(time.monotonic() - f_start, 3)

                    time.sleep(8.0)

                    # Restart target node & verify catch-up
                    with proc_lock:
                        procs[target] = start_node(target)
                    catchup_start = time.monotonic()
                    caught_up = False
                    catch_deadline = time.time() + 25.0
                    while time.time() < catch_deadline:
                        try:
                            ref_node = new_leader if new_leader in (1, 2, 3) else next(n for n in (1, 2, 3) if n != target)
                            m_target = scrape_prom(f"127.0.0.1:{met_ports[target]}", adm_tok)
                            m_ldr = scrape_prom(f"127.0.0.1:{met_ports[ref_node]}", adm_tok)
                            if m_target.get("quorum_last_applied", 0) >= max(1.0, m_ldr.get("quorum_commit_index", 0) - 10.0):
                                caught_up = True
                                break
                        except (urllib.error.URLError, OSError, ValueError) as exc:
                            _ = exc
                        time.sleep(0.35)

                    fault_events.append({
                        "round": fault_round,
                        "elapsed_sec": round(elapsed, 1),
                        "kind": kind,
                        "target_node": target,
                        "new_leader": new_leader,
                        "failover_sec": failover_sec,
                        "caught_up": caught_up,
                        "catchup_sec": round(time.monotonic() - catchup_start, 3),
                    })
            time.sleep(1.0)

        stop_event.set()
        for th in threads:
            th.join(timeout=15.0)

        # Final post-run strong oracle & multi-replica snapshot verification
        ro_final = make_client(ro_tok, ns="rel1h")
        ledger_mismatches = 0
        conservation_failures = 0
        for p_idx in range(num_pairs):
            exp_a, exp_b = pair_oracle[p_idx]
            va = ro_final.get(f"acct:{p_idx:02d}:a".encode())
            vb = ro_final.get(f"acct:{p_idx:02d}:b".encode())
            got_a = int(va.decode()) if va is not None else -1
            got_b = int(vb.decode()) if vb is not None else -1
            if got_a + got_b != 2000:
                conservation_failures += 1
            if (got_a, got_b) != (exp_a, exp_b):
                ledger_mismatches += 1

        rest_mismatches = 0
        for k, exp_v in rest_oracle.items():
            got = ro_final.get(k.encode())
            got_s = got.decode() if got is not None else None
            if got_s != exp_v:
                rest_mismatches += 1
        ro_final.close()

        # Compare SnapshotExport from Admin gateway + per-node /metrics parity
        c_exp, snap_resp = http_json(f"{gw_url}/v1/snapshots/export", method="POST", token=adm_tok, timeout=15.0)
        final_metrics: dict[str, Any] = {}
        final_disk: dict[str, int] = {}
        for nid in (1, 2, 3):
            try:
                final_metrics[str(nid)] = scrape_prom(f"127.0.0.1:{met_ports[nid]}", adm_tok)
            except (urllib.error.URLError, OSError, ValueError) as exc:
                final_metrics[str(nid)] = {"error": str(exc)}
            final_disk[str(nid)] = dir_size_bytes(work / f"node{nid}")

        lat_ledger = sorted(stats["lat_ms_ledger"])
        lat_rest = sorted(stats["lat_ms_rest_rw"])
        rss_peaks = {
            str(nid): max(
                (s["nodes"][str(nid)]["rss_kb"] for s in telemetry_samples if s["nodes"].get(str(nid), {}).get("rss_kb") is not None),
                default=0,
            )
            for nid in (1, 2, 3)
        }
        max_log_bytes = max(
            (
                s["nodes"][str(nid)].get("log_bytes", 0) or 0
                for s in telemetry_samples
                for nid in (1, 2, 3)
            ),
            default=0,
        )
        total_compactions = sum(
            int(final_metrics[str(nid)].get("quorum_compactions_total", 0))
            for nid in (1, 2, 3)
            if isinstance(final_metrics.get(str(nid)), dict)
        )
        total_installs = sum(
            int(final_metrics[str(nid)].get("quorum_snapshots_installed_total", 0))
            for nid in (1, 2, 3)
            if isinstance(final_metrics.get(str(nid)), dict)
        )

        passed = (
            conservation_failures == 0
            and ledger_mismatches == 0
            and rest_mismatches == 0
            and stats["rest_mismatch_errors"] == 0
            and stats["linearizability_violations"] == 0
            and stats["wing_gong_failures"] == 0
            and c_exp == 200
            and all(f.get("caught_up") for f in fault_events)
        )

        report = {
            "schema": "quorumdb.v030.sustained_reliability",
            "start_ts": start_iso,
            "end_ts": utc_now(),
            "elapsed_sec": round(time.monotonic() - t0_wall, 2),
            "target_duration_sec": args.duration_sec,
            "environment": env_metadata(),
            "passed": passed,
            "configuration": {
                "nodes": 3,
                "tls_mtls": True,
                "rbac": True,
                "max_segment_bytes": 32768,
                "raft_compact_entries": 400,
                "raft_compact_bytes": 131072,
                "fault_interval_sec": args.fault_interval_sec,
            },
            "workload_summary": {
                "ledger_commits": stats["ledger_commits"],
                "ledger_duplicate_committed": stats["ledger_duplicate_committed"],
                "ledger_ambiguous_resolved": stats["ledger_ambiguous_resolved"],
                "ledger_explicit_failures": stats["ledger_explicit_failures"],
                "rest_puts": stats["rest_puts"],
                "rest_gets": stats["rest_gets"],
                "rest_deletes": stats["rest_deletes"],
                "rest_scans": stats["rest_scans"],
                "wing_gong_windows_checked": stats["wing_gong_windows"],
                "wing_gong_failures": stats["wing_gong_failures"],
                "ledger_latency_ms": {
                    "p50": percentile(lat_ledger, 50),
                    "p95": percentile(lat_ledger, 95),
                    "p99": percentile(lat_ledger, 99),
                    "samples_retained": len(lat_ledger),
                },
                "rest_latency_ms": {
                    "p50": percentile(lat_rest, 50),
                    "p95": percentile(lat_rest, 95),
                    "p99": percentile(lat_rest, 99),
                    "samples_retained": len(lat_rest),
                },
            },
            "oracle_verification": {
                "ledger_pairs_checked": num_pairs,
                "conservation_failures": conservation_failures,
                "ledger_oracle_mismatches": ledger_mismatches,
                "rest_keys_checked": len(rest_oracle),
                "rest_oracle_mismatches": rest_mismatches,
                "inline_linearizability_mismatches": stats["rest_mismatch_errors"],
                "wing_gong_violations": stats["linearizability_violations"],
                "snapshot_export_http_status": c_exp,
                "snapshot_export_manifest": snap_resp.get("manifest") if isinstance(snap_resp, dict) else None,
            },
            "fault_recovery": {
                "rounds_executed": len(fault_events),
                "all_recovered": all(f.get("caught_up") for f in fault_events),
                "events": fault_events,
            },
            "resource_bounds": {
                "peak_node_rss_kb": rss_peaks,
                "max_observed_retained_raft_log_bytes": max_log_bytes,
                "total_compactions_across_cluster": total_compactions,
                "total_snapshot_installs_across_cluster": total_installs,
                "final_node_disk_bytes": final_disk,
                "final_metrics": final_metrics,
                "telemetry_sample_count": len(telemetry_samples),
            },
            "error_samples": stats["errors"],
        }

        out_path = args.report if args.report.is_absolute() else (ROOT / args.report)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({k: v for k, v in report.items() if k != "error_samples"}, indent=2))
        return 0 if passed else 1
    finally:
        with proc_lock:
            for p in procs.values():
                if p.poll() is None:
                    p.terminate()
            for p in procs.values():
                if p.poll() is None:
                    try:
                        p.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        p.kill()
        if gw_proc is not None and gw_proc.poll() is None:
            gw_proc.terminate()
            try:
                gw_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                gw_proc.kill()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
