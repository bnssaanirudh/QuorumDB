#!/usr/bin/env python3
"""QuorumDB v0.3.0 Reproducible Evidence, Benchmark, and Sustained Reliability Campaign Runner.

Executes real binaries (`quorum-bench`, `target/rocksdb_baseline`, `quorum-server`,
`quorum-sim`, `/opt/etcd/etcd`, `quorum` CLI) against real datasets and records
environment-stamped, checksummed JSON artifacts into `artifacts/*/`.
"""

from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
from quorumdb import QuorumClient, WriteOp, compute_payload_hash  # noqa: E402


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def git_commit_sha() -> str:
    try:
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    except Exception:
        return "unknown"


def git_is_dirty() -> bool:
    try:
        return bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True).strip())
    except Exception:
        return True


def env_metadata() -> dict[str, Any]:
    cpu = "unknown"
    try:
        for line in Path("/proc/cpuinfo").read_text(errors="ignore").splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass

    mem_total = "unknown"
    try:
        for line in Path("/proc/meminfo").read_text(errors="ignore").splitlines():
            if line.startswith("MemTotal"):
                mem_total = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass

    fs_mount = "unknown"
    try:
        fs_mount = subprocess.check_output(["df", "-T", "."], cwd=ROOT, text=True).splitlines()[1]
    except Exception:
        pass

    rustc_ver = subprocess.check_output(["rustc", "-V"], text=True).strip()
    etcd_ver = "not_installed"
    if Path("/opt/etcd/etcd").exists():
        etcd_ver = subprocess.check_output(["/opt/etcd/etcd", "--version"], text=True).splitlines()[0]

    return {
        "git_commit": git_commit_sha(),
        "git_dirty": git_is_dirty(),
        "os": platform.platform(),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "cpu_model": cpu,
        "cpu_cores_logical": os.cpu_count(),
        "mem_total": mem_total,
        "fs_mount": fs_mount,
        "rustc_version": rustc_ver,
        "python_version": platform.python_version(),
        "etcd_version": etcd_ver,
        "rocksdb_baseline_version": "9.11.2 (C++17 librocksdb)",
    }


def alloc_ports(count: int) -> list[int]:
    socks = []
    for _ in range(count):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        socks.append(s)
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(int(round((p / 100.0) * (len(sorted_vals) - 1))), len(sorted_vals) - 1)
    return round(sorted_vals[idx], 3)


def run_storage_vs_rocksdb(env: dict[str, Any]) -> dict[str, Any]:
    """Matched single-node QuorumDB LSM vs RocksDB 9.11.2 benchmark matrix."""
    qbench = ROOT / "target/release/quorum-bench"
    rbench = ROOT / "target/rocksdb_baseline"
    work = Path(tempfile.mkdtemp(prefix="qdb-storage-matrix-"))
    t_start = utc_now()
    cells_cfg = [
        ("seq_write_10k_128b", 10_000, 10_000, 128, "sequential-writes", "sequential_writes", "uniform"),
        ("rand_write_10k_128b", 10_000, 10_000, 128, "write-only", "write_only", "uniform"),
        ("read_only_10k_128b", 10_000, 10_000, 128, "read-only", "read_only", "uniform"),
        ("rw80_20_zipf_10k_128b", 10_000, 10_000, 128, "rw80-20", "rw80_20", "zipfian"),
        ("rw50_50_unif_10k_128b", 10_000, 10_000, 128, "rw50-50", "rw50_50", "uniform"),
        ("rw50_50_unif_10k_1024b", 10_000, 10_000, 1024, "rw50-50", "rw50_50", "uniform"),
        ("range_scan_10k_128b", 10_000, 10_000, 128, "range-scan", "range_scan", "uniform"),
        ("seq_write_100k_128b", 100_000, 100_000, 128, "sequential-writes", "sequential_writes", "uniform"),
        ("rw80_20_zipf_100k_128b", 100_000, 100_000, 128, "rw80-20", "rw80_20", "zipfian"),
    ]
    results = []
    try:
        for name, recs, ops, vb, q_mix, r_mix, dist in cells_cfg:
            q_rep_path = work / f"{name}_q.json"
            q_cmd = [
                str(qbench), "bench",
                "--work-dir", str(work / f"{name}_qdir"),
                "--records", str(recs),
                "--ops", str(ops),
                "--warmup-ops", "500",
                "--val-bytes", str(vb),
                "--mix", q_mix,
                "--dist", dist,
                "--reps", "3",
                "--seed", "42",
                "--report", str(q_rep_path),
            ]
            subprocess.run(q_cmd, cwd=ROOT, check=True, stdout=subprocess.DEVNULL)
            q_data = json.loads(q_rep_path.read_text())
            q_reps = q_data["repetitions"]

            r_reps = []
            for rep in range(3):
                r_cmd = [
                    str(rbench),
                    str(work / f"{name}_r_{rep}"),
                    str(recs),
                    str(ops),
                    str(vb),
                    r_mix,
                    dist,
                    str(42 + rep),
                    "1",   # sync=true matched with QuorumDB per_write_sync_all
                    "500",
                ]
                out = subprocess.check_output(r_cmd, cwd=ROOT, text=True).strip()
                r_reps.append(json.loads(out))

            results.append({
                "cell": name,
                "records": recs,
                "ops": ops,
                "val_bytes": vb,
                "mix": r_mix,
                "dist": dist,
                "sync_mode": "per_write_sync_all",
                "quorumdb": {
                    "median_ops_per_sec": round(statistics.median(r["ops_per_sec"] for r in q_reps), 2),
                    "min_ops_per_sec": round(min(r["ops_per_sec"] for r in q_reps), 2),
                    "max_ops_per_sec": round(max(r["ops_per_sec"] for r in q_reps), 2),
                    "median_p50_us": statistics.median(r["p50_us"] for r in q_reps),
                    "median_p95_us": statistics.median(r["p95_us"] for r in q_reps),
                    "median_p99_us": statistics.median(r["p99_us"] for r in q_reps),
                    "median_p99_9_us": statistics.median(r["p99_9_us"] for r in q_reps),
                    "median_write_amp_os": round(statistics.median((r["write_amplification_os"] or 0.0) for r in q_reps), 3),
                    "median_disk_bytes": int(statistics.median(r["disk_bytes"] for r in q_reps)),
                    "max_rss_kib": max((r["peak_rss_kib"] or 0) for r in q_reps),
                    "reps": q_reps,
                },
                "rocksdb": {
                    "median_ops_per_sec": round(statistics.median(r["ops_per_sec"] for r in r_reps), 2),
                    "min_ops_per_sec": round(min(r["ops_per_sec"] for r in r_reps), 2),
                    "max_ops_per_sec": round(max(r["ops_per_sec"] for r in r_reps), 2),
                    "median_p50_us": statistics.median(r["p50_us"] for r in r_reps),
                    "median_p95_us": statistics.median(r["p95_us"] for r in r_reps),
                    "median_p99_us": statistics.median(r["p99_us"] for r in r_reps),
                    "median_p99_9_us": statistics.median(r["p99_9_us"] for r in r_reps),
                    "median_write_amp_os": round(statistics.median(r["write_amplification_os"] for r in r_reps), 3),
                    "median_disk_bytes": int(statistics.median(r["disk_bytes"] for r in r_reps)),
                    "max_rss_kib": max(r["peak_rss_kib"] for r in r_reps),
                    "reps": r_reps,
                },
            })
    finally:
        shutil.rmtree(work, ignore_errors=True)

    return {
        "schema": "quorumdb.v030.storage_vs_rocksdb",
        "start_ts": t_start,
        "end_ts": utc_now(),
        "environment": env,
        "limitations": [
            "Single-node embedded comparison under sync_all / sync=true on local filesystem.",
            "QuorumDB WAL skips write-batch group commit; RocksDB 9.11.2 uses C++17 WAL+SkipList+BlockCache.",
            "Executed sequentially cell-by-cell without concurrent external load; WSL2 virtual disk behavior applies if hosted on VHDX."
        ],
        "cells": results,
    }


def _wait_qdb_leader(client: QuorumClient) -> int:
    deadline = time.time() + 8.0
    while time.time() < deadline:
        for st in client.cluster_status():
            if st.get("role") == "Leader":
                return int(st["node_id"])
        time.sleep(0.05)
    raise TimeoutError("quorumdb leader timeout")


def bench_qdb_cluster_matrix(concurrencies: list[int], total_ops: int, val_bytes: int, mix: str, use_tls: bool = False) -> dict[str, Any]:
    """Run matched concurrency workloads on a 3-node QuorumDB cluster."""
    bin_path = ROOT / "target/release/quorum-server"
    work = Path(tempfile.mkdtemp(prefix=f"qdb-rep-{mix}-"))
    procs: dict[int, subprocess.Popen] = {}
    try:
        cert_dir = work / "certs"
        tls_kwargs: dict[str, Any] = {}
        if use_tls:
            subprocess.run(
                [sys.executable, str(ROOT / "scripts/gen_dev_certs.py"), "--out-dir", str(cert_dir), "--nodes", "3"],
                check=True, stdout=subprocess.DEVNULL,
            )
            tls_kwargs = {
                "tls_ca_file": str(cert_dir / "ca.crt.pem"),
                "tls_cert_file": str(cert_dir / "client.crt.pem"),
                "tls_key_file": str(cert_dir / "client.key.pem"),
            }
        ports = alloc_ports(3)
        p_map = {1: ports[0], 2: ports[1], 3: ports[2]}
        for nid in (1, 2, 3):
            cmd = [
                str(bin_path),
                "--node-id", str(nid),
                "--cluster-id", f"bench-{mix}",
                "--listen", f"127.0.0.1:{p_map[nid]}",
                "--data-dir", str(work / f"n{nid}"),
                "--election-timeout-ms", str(220 + (nid - 1) * 60),
            ]
            if use_tls:
                cmd.extend([
                    "--tls-ca", str(cert_dir / "ca.crt.pem"),
                    "--tls-cert", str(cert_dir / f"node{nid}.crt.pem"),
                    "--tls-key", str(cert_dir / f"node{nid}.key.pem"),
                    "--require-client-mtls",
                    "--rw-token", "bench-tok",
                    "--peer-token", "bench-peer",
                ])
                tls_kwargs["auth_token"] = "bench-tok"
            for pid, pp in p_map.items():
                if pid != nid:
                    cmd.extend(["--peer", f"{pid}=127.0.0.1:{pp}"])
            procs[nid] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        eps = [("127.0.0.1", p_map[i]) for i in (1, 2, 3)]
        boot = QuorumClient(eps, namespace="bench", **tls_kwargs)
        leader_id = _wait_qdb_leader(boot)

        # Preload 200 keys for reads / mixed workloads.
        for batch_start in range(0, 200, 20):
            ops = [WriteOp("put", f"k:{k:06}".encode(), b"p" * val_bytes) for k in range(batch_start, batch_start + 20)]
            boot.batch_commit(ops, request_id=f"preload-{batch_start}")
        boot.close()

        conc_results = []
        for c in concurrencies:
            per_worker = max(1, total_ops // c)
            actual_ops = per_worker * c
            payload_v = b"v" * val_bytes

            def worker(wid: int) -> list[float]:
                cli = QuorumClient(eps, namespace="bench", **tls_kwargs)
                lats = []
                # Warmup 5 ops untimed.
                for w in range(5):
                    if mix == "read_only":
                        cli.get(f"k:{w % 200:06}".encode())
                    else:
                        cli.batch_commit([WriteOp("put", f"w:{wid}:{w}".encode(), payload_v)], request_id=f"w-{c}-{wid}-{w}")
                for j in range(per_worker):
                    do_write = (
                        mix == "write_only"
                        or mix == "batch5"
                        or (mix == "rw50_50" and (j % 2 == 0))
                        or (mix == "rw80_20" and (j % 5 == 0))
                    )
                    op0 = time.perf_counter()
                    if mix == "batch5":
                        bops = [WriteOp("put", f"bk:{wid}:{j}:{z}".encode(), payload_v) for z in range(5)]
                        cli.batch_commit(bops, request_id=f"b-{c}-{wid}-{j}")
                    elif do_write:
                        cli.batch_commit(
                            [WriteOp("put", f"k:{(wid * per_worker + j) % 200:06}".encode(), payload_v)],
                            request_id=f"op-{c}-{wid}-{j}",
                        )
                    else:
                        cli.get(f"k:{(wid * per_worker + j) % 200:06}".encode())
                    lats.append((time.perf_counter() - op0) * 1000.0)
                cli.close()
                return lats

            t0 = time.perf_counter()
            all_lats: list[float] = []
            with ThreadPoolExecutor(max_workers=c) as ex:
                for llist in ex.map(worker, range(c)):
                    all_lats.extend(llist)
            dur_s = time.perf_counter() - t0
            all_lats.sort()
            conc_results.append({
                "clients": c,
                "ops": actual_ops,
                "elapsed_sec": round(dur_s, 3),
                "ops_per_sec": round(actual_ops / max(dur_s, 1e-9), 2),
                "p50_ms": pct(all_lats, 50.0),
                "p95_ms": pct(all_lats, 95.0),
                "p99_ms": pct(all_lats, 99.0),
            })

        # Failover + recovery timing at 1 client.
        cli_f = QuorumClient(eps, namespace="bench", **tls_kwargs)
        f0 = time.perf_counter()
        procs[leader_id].kill()
        procs[leader_id].wait(timeout=3)
        surv = QuorumClient([("127.0.0.1", p_map[i]) for i in (1, 2, 3) if i != leader_id], namespace="bench", **tls_kwargs)
        surv.batch_commit([WriteOp("put", b"post-failover", b"ok")], request_id="failover-probe")
        failover_ms = (time.perf_counter() - f0) * 1000.0
        # Steady-state recovery write burst after failover.
        r0 = time.perf_counter()
        for idx in range(50):
            surv.batch_commit([WriteOp("put", f"rec:{idx}".encode(), b"v" * val_bytes)], request_id=f"rec-{idx}")
        recovery_ops_s = 50.0 / max(time.perf_counter() - r0, 1e-9)
        cli_f.close()
        surv.close()

        return {
            "system": "quorumdb_3node_mtls" if use_tls else "quorumdb_3node_tcp",
            "mix": mix,
            "val_bytes": val_bytes,
            "election_timeout_ms_range": "220..340",
            "concurrency_matrix": conc_results,
            "failover_commit_ms": round(failover_ms, 2),
            "post_failover_ops_per_sec": round(recovery_ops_s, 2),
        }
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        shutil.rmtree(work, ignore_errors=True)


def bench_etcd_cluster_matrix(concurrencies: list[int], total_ops: int, val_bytes: int, mix: str) -> dict[str, Any]:
    """Run matched concurrency workloads on a 3-node etcd 3.7.4 cluster using pooled HTTP keep-alive."""
    etcd_bin = Path("/opt/etcd/etcd")
    etcdctl_bin = Path("/opt/etcd/etcdctl")
    if not etcd_bin.exists():
        return {"system": "etcd", "error": "not installed"}

    work = Path(tempfile.mkdtemp(prefix=f"etcd-rep-{mix}-"))
    procs: dict[int, subprocess.Popen] = {}
    try:
        all_p = alloc_ports(6)
        cports = {1: all_p[0], 2: all_p[1], 3: all_p[2]}
        pports = {1: all_p[3], 2: all_p[4], 3: all_p[5]}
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
                "--initial-cluster-token", f"etcd-bench-{mix}",
                "--initial-cluster-state", "new",
                "--heartbeat-interval", "60",
                "--election-timeout", "300",
                "--log-level", "error",
            ]
            procs[i] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)

        eps_str = ",".join(f"127.0.0.1:{cports[i]}" for i in (1, 2, 3))
        leader_idx = None
        deadline = time.time() + 10.0
        while time.time() < deadline:
            res = subprocess.run([str(etcdctl_bin), "--endpoints", eps_str, "endpoint", "status", "-w", "json"], capture_output=True, text=True)
            if res.returncode == 0 and res.stdout.strip():
                try:
                    for idx, item in enumerate(json.loads(res.stdout), start=1):
                        st = item.get("Status", {})
                        if st.get("leader") and str(st.get("leader")) == str(st.get("header", {}).get("member_id")):
                            leader_idx = idx
                            break
                    if leader_idx is not None:
                        break
                except json.JSONDecodeError:
                    pass
            time.sleep(0.1)
        assert leader_idx is not None, (
            f"etcd leader timeout (rc={[p.poll() for p in procs.values()]}, "
            f"err={procs[1].stderr.read().decode(errors='ignore') if procs[1].poll() is not None and procs[1].stderr else ''})"
        )

        def pooled_post(conn: http.client.HTTPConnection, path: str, body: dict) -> dict:
            conn.request("POST", path, body=json.dumps(body).encode("utf-8"), headers={"Content-Type": "application/json", "Connection": "keep-alive"})
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status >= 400:
                raise RuntimeError(f"etcd HTTP {resp.status}: {raw[:120]!r}")
            return json.loads(raw.decode("utf-8"))

        val_b64 = base64.b64encode(b"v" * val_bytes).decode("ascii")
        leader_port = cports[leader_idx]

        # Preload 200 keys.
        boot_conn = http.client.HTTPConnection("127.0.0.1", leader_port, timeout=3.0)
        for k in range(200):
            pooled_post(boot_conn, "/v3/kv/put", {"key": base64.b64encode(f"k:{k:06}".encode()).decode(), "value": val_b64})
        boot_conn.close()

        conc_results = []
        for c in concurrencies:
            per_worker = max(1, total_ops // c)
            actual_ops = per_worker * c

            def worker(wid: int) -> list[float]:
                conn = http.client.HTTPConnection("127.0.0.1", leader_port, timeout=5.0)
                lats = []
                for w in range(5):
                    kb = base64.b64encode(f"w:{wid}:{w}".encode()).decode()
                    if mix == "read_only":
                        pooled_post(conn, "/v3/kv/range", {"key": kb, "linearizable": True})
                    else:
                        pooled_post(conn, "/v3/kv/put", {"key": kb, "value": val_b64})
                for j in range(per_worker):
                    do_write = (
                        mix == "write_only"
                        or mix == "batch5"
                        or (mix == "rw50_50" and (j % 2 == 0))
                        or (mix == "rw80_20" and (j % 5 == 0))
                    )
                    kb = base64.b64encode(f"k:{(wid * per_worker + j) % 200:06}".encode()).decode()
                    op0 = time.perf_counter()
                    if mix == "batch5":
                        reqs = [
                            {"requestPut": {"key": base64.b64encode(f"bk:{wid}:{j}:{z}".encode()).decode(), "value": val_b64}}
                            for z in range(5)
                        ]
                        pooled_post(conn, "/v3/kv/txn", {"success": reqs})
                    elif do_write:
                        pooled_post(conn, "/v3/kv/put", {"key": kb, "value": val_b64})
                    else:
                        pooled_post(conn, "/v3/kv/range", {"key": kb, "linearizable": True})
                    lats.append((time.perf_counter() - op0) * 1000.0)
                conn.close()
                return lats

            t0 = time.perf_counter()
            all_lats: list[float] = []
            with ThreadPoolExecutor(max_workers=c) as ex:
                for llist in ex.map(worker, range(c)):
                    all_lats.extend(llist)
            dur_s = time.perf_counter() - t0
            all_lats.sort()
            conc_results.append({
                "clients": c,
                "ops": actual_ops,
                "elapsed_sec": round(dur_s, 3),
                "ops_per_sec": round(actual_ops / max(dur_s, 1e-9), 2),
                "p50_ms": pct(all_lats, 50.0),
                "p95_ms": pct(all_lats, 95.0),
                "p99_ms": pct(all_lats, 99.0),
            })

        surv_ports = [cports[i] for i in (1, 2, 3) if i != leader_idx]
        f0 = time.perf_counter()
        procs[leader_idx].kill()
        procs[leader_idx].wait(timeout=3)
        new_leader_port = None
        while time.perf_counter() - f0 < 12.0:
            for sp in surv_ports:
                try:
                    c2 = http.client.HTTPConnection("127.0.0.1", sp, timeout=1.5)
                    pooled_post(c2, "/v3/kv/put", {"key": base64.b64encode(b"post-failover").decode(), "value": val_b64})
                    c2.close()
                    new_leader_port = sp
                    break
                except Exception:
                    pass
            if new_leader_port is not None:
                break
            time.sleep(0.05)
        assert new_leader_port is not None, "etcd failover timed out"
        failover_ms = (time.perf_counter() - f0) * 1000.0

        r0 = time.perf_counter()
        rc = http.client.HTTPConnection("127.0.0.1", new_leader_port, timeout=3.0)
        for idx in range(50):
            pooled_post(rc, "/v3/kv/put", {"key": base64.b64encode(f"rec:{idx}".encode()).decode(), "value": val_b64})
        rc.close()
        recovery_ops_s = 50.0 / max(time.perf_counter() - r0, 1e-9)

        return {
            "system": "etcd_v3_7_4_http_keepalive",
            "mix": mix,
            "val_bytes": val_bytes,
            "election_timeout_ms": 300,
            "heartbeat_interval_ms": 60,
            "concurrency_matrix": conc_results,
            "failover_commit_ms": round(failover_ms, 2),
            "post_failover_ops_per_sec": round(recovery_ops_s, 2),
        }
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        shutil.rmtree(work, ignore_errors=True)


def scrape_metrics_dict(host: str, port: int, token: str) -> dict[str, int]:
    conn = http.client.HTTPConnection(host, port, timeout=1.5)
    conn.request("GET", "/metrics", headers={"Authorization": f"Bearer {token}"})
    resp = conn.getresponse()
    raw = resp.read().decode("utf-8", errors="ignore")
    conn.close()
    out: dict[str, int] = {}
    for line in raw.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[1].isdigit():
            out[parts[0]] = int(parts[1])
    return out


def rss_kib_of_pid(pid: int) -> int:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except Exception:
        pass
    return 0


def run_sustained_reliability(env: dict[str, Any], duration_sec: float = 20.0) -> dict[str, Any]:
    """I06 sustained workload with periodic leader kills, follower restarts, compaction & oracle check."""
    bin_path = ROOT / "target/release/quorum-server"
    work = Path(tempfile.mkdtemp(prefix="qdb-i06-sustained-"))
    procs: dict[int, subprocess.Popen] = {}
    t_start = utc_now()
    try:
        all_p = alloc_ports(6)
        ports = {1: all_p[0], 2: all_p[1], 3: all_p[2]}
        mports = {1: all_p[3], 2: all_p[4], 3: all_p[5]}

        def launch_node(nid: int) -> subprocess.Popen:
            cmd = [
                str(bin_path),
                "--node-id", str(nid),
                "--cluster-id", "sustained-i06",
                "--listen", f"127.0.0.1:{ports[nid]}",
                "--metrics-addr", f"127.0.0.1:{mports[nid]}",
                "--data-dir", str(work / f"n{nid}"),
                "--election-timeout-ms", str(200 + (nid - 1) * 55),
                "--max-segment-bytes", "4096",
                "--raft-compact-entries", "40",
                "--raft-compact-bytes", "16384",
                "--auth-token", "sustained-tok",
            ]
            for pid, pport in ports.items():
                if pid != nid:
                    cmd.extend(["--peer", f"{pid}=127.0.0.1:{pport}"])
            return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        for nid in (1, 2, 3):
            procs[nid] = launch_node(nid)

        eps = [("127.0.0.1", ports[i]) for i in (1, 2, 3)]
        boot = QuorumClient(eps, namespace="sustain", auth_token="sustained-tok")
        _wait_qdb_leader(boot)
        boot.close()

        stop_flag = threading.Event()
        acked_ops: list[tuple[str, str, str, str]] = []  # (req_id, key, val, payload_hash)
        rejected_or_ambiguous = 0
        lock = threading.Lock()

        def client_worker(wid: int) -> None:
            nonlocal rejected_or_ambiguous
            cli = QuorumClient(eps, namespace="sustain", auth_token="sustained-tok", timeout_sec=2.0)
            seq = 0
            while not stop_flag.is_set():
                k = f"sk:{wid}:{seq % 40}"
                v = f"val-{wid}-{seq}-" + ("x" * 96)
                rid = f"i06-{wid}-{seq}"
                ops = [WriteOp("put", k.encode(), v.encode())]
                ph = compute_payload_hash("sustain", ops)
                try:
                    resp = cli.batch_commit(ops, request_id=rid, max_attempts=6)
                    if resp.get("Txn", {}).get("ok"):
                        with lock:
                            acked_ops.append((rid, k, v, ph))
                except Exception:
                    with lock:
                        rejected_or_ambiguous += 1
                seq += 1
                time.sleep(0.01)
            cli.close()

        workers = [threading.Thread(target=client_worker, args=(w,), daemon=True) for w in range(6)]
        for t in workers:
            t.start()

        samples = []
        fault_events = []
        t0 = time.time()
        next_fault = 4.5
        fault_phase = 0
        killed_node: int | None = None

        while time.time() - t0 < duration_sec:
            now = time.time() - t0
            if now >= next_fault and fault_phase < 4:
                cprobe = QuorumClient(eps, namespace="sustain", auth_token="sustained-tok", timeout_sec=1.0)
                if fault_phase in (0, 2):
                    # Kill current leader!
                    cur_leader = None
                    for st in cprobe.cluster_status():
                        if st.get("role") == "Leader":
                            cur_leader = int(st["node_id"])
                            break
                    if cur_leader is not None and procs[cur_leader].poll() is None:
                        procs[cur_leader].kill()
                        procs[cur_leader].wait(timeout=3)
                        killed_node = cur_leader
                        fault_events.append({"t_sec": round(now, 2), "action": "kill_leader", "node_id": cur_leader})
                elif fault_phase in (1, 3) and killed_node is not None:
                    # Restart lagging former leader so it catches up via Raft / InstallSnapshot.
                    procs[killed_node] = launch_node(killed_node)
                    fault_events.append({"t_sec": round(now, 2), "action": "restart_node", "node_id": killed_node})
                    killed_node = None
                cprobe.close()
                fault_phase += 1
                next_fault += 4.2

            sample_nodes = {}
            for nid in (1, 2, 3):
                if procs[nid].poll() is None:
                    try:
                        m = scrape_metrics_dict("127.0.0.1", mports[nid], "sustained-tok")
                        m["rss_kib"] = rss_kib_of_pid(procs[nid].pid)
                        sample_nodes[str(nid)] = m
                    except Exception:
                        pass
            if sample_nodes:
                samples.append({"t_sec": round(now, 2), "nodes": sample_nodes})
            time.sleep(1.0)

        stop_flag.set()
        for t in workers:
            t.join(timeout=5)
        if killed_node is not None:
            procs[killed_node] = launch_node(killed_node)

        # Wait briefly for restarted node to converge, then verify EVERY acknowledged write!
        time.sleep(1.2)
        ver_cli = QuorumClient(eps, namespace="sustain", auth_token="sustained-tok")
        _wait_qdb_leader(ver_cli)

        expected_map: dict[str, str] = {}
        for rid, k, v, ph in acked_ops:
            expected_map[k] = v

        # Spot-check RequestId outcomes for oldest, middle, and newest acknowledged ops.
        sample_indices = [0, len(acked_ops) // 2, max(0, len(acked_ops) - 1)] if acked_ops else []
        req_id_checks_ok = True
        for idx in sample_indices:
            rid, _k, _v, ph = acked_ops[idx]
            st = ver_cli.txn_status(rid, ph)
            if not (st.get("Txn", {}).get("ok") and "Committed" in st.get("Txn", {}).get("status", {})):
                req_id_checks_ok = False

        missing_keys = 0
        for k, expected_v in expected_map.items():
            got = ver_cli.get(k.encode())
            if got != expected_v.encode():
                missing_keys += 1

        max_retained_log_bytes = max(
            (n.get("quorum_raft_log_bytes", 0) for s in samples for n in s["nodes"].values()),
            default=0,
        )
        max_compactions = max(
            (n.get("quorum_compactions_total", 0) for s in samples for n in s["nodes"].values()),
            default=0,
        )
        max_installs = max(
            (n.get("quorum_snapshots_installed_total", 0) for s in samples for n in s["nodes"].values()),
            default=0,
        )
        max_rss_kib = max(
            (n.get("rss_kib", 0) for s in samples for n in s["nodes"].values()),
            default=0,
        )
        ver_cli.close()

        return {
            "schema": "quorumdb.v030.sustained_reliability",
            "start_ts": t_start,
            "end_ts": utc_now(),
            "environment": env,
            "duration_sec": duration_sec,
            "acknowledged_writes": len(acked_ops),
            "rejected_or_timed_out_during_failover": rejected_or_ambiguous,
            "distinct_keys_verified": len(expected_map),
            "missing_or_mismatched_keys": missing_keys,
            "request_id_resolution_survived_compaction": req_id_checks_ok,
            "max_compactions_observed": max_compactions,
            "max_snapshot_installs_observed": max_installs,
            "max_retained_raft_log_bytes": max_retained_log_bytes,
            "max_node_rss_kib": max_rss_kib,
            "fault_events": fault_events,
            "telemetry_samples": samples,
        }
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        shutil.rmtree(work, ignore_errors=True)


def run_v3_dr_live_demo(env: dict[str, Any]) -> dict[str, Any]:
    """Run live 3-node SEC EDGAR ingestion -> leader kill -> RequestId recovery -> offline DR bootstrap."""
    server_bin = ROOT / "target/release/quorum-server"
    cli_bin = ROOT / "target/release/quorum"
    sec_path = ROOT / "data/processed/sec_records.jsonl"
    sec_rows = [json.loads(l) for l in sec_path.read_text(encoding="utf-8").splitlines() if l.strip()][:120]

    work = Path(tempfile.mkdtemp(prefix="qdb-v3-dr-demo-"))
    procs_a: dict[int, subprocess.Popen] = {}
    procs_b: dict[int, subprocess.Popen] = {}
    try:
        pa = alloc_ports(3)
        pb = alloc_ports(3)
        a_map = {1: pa[0], 2: pa[1], 3: pa[2]}
        b_map = {1: pb[0], 2: pb[1], 3: pb[2]}

        def start_cluster(pmap: dict[int, int], base: Path, cid: str) -> dict[int, subprocess.Popen]:
            ps = {}
            for nid in (1, 2, 3):
                cmd = [
                    str(server_bin),
                    "--node-id", str(nid),
                    "--cluster-id", cid,
                    "--listen", f"127.0.0.1:{pmap[nid]}",
                    "--data-dir", str(base / f"n{nid}"),
                    "--election-timeout-ms", str(180 + nid * 55),
                    "--max-segment-bytes", "2048",
                    "--raft-compact-entries", "10",
                ]
                for pid, pp in pmap.items():
                    if pid != nid:
                        cmd.extend(["--peer", f"{pid}=127.0.0.1:{pp}"])
                ps[nid] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            return ps

        t0 = time.perf_counter()
        procs_a = start_cluster(a_map, work / "cluster_a", "sec-cluster-a")
        ca = QuorumClient([("127.0.0.1", a_map[i]) for i in (1, 2, 3)], namespace="sec")
        l1 = _wait_qdb_leader(ca)
        init_election_ms = (time.perf_counter() - t0) * 1000.0

        ambig_ops = [WriteOp("put", b"sec:audit:status", b"transferred")]
        ambig_hash = compute_payload_hash("sec", ambig_ops)
        ca.batch_commit(ambig_ops, request_id="sec-ambig-tx")

        for idx in range(0, len(sec_rows), 10):
            ops = [WriteOp("put", r["key"].encode(), r["value"].encode()) for r in sec_rows[idx:idx + 10]]
            ca.batch_commit(ops, request_id=f"sec-b-{idx}")

        # Kill leader & resolve original RequestId across surviving quorum.
        tk = time.perf_counter()
        procs_a[l1].kill()
        procs_a[l1].wait(timeout=3)
        surv = QuorumClient([("127.0.0.1", a_map[i]) for i in (1, 2, 3) if i != l1], namespace="sec")
        l2 = _wait_qdb_leader(surv)
        reelect_ms = (time.perf_counter() - tk) * 1000.0
        res = surv.txn_status("sec-ambig-tx", ambig_hash)
        assert res["Txn"]["ok"] and "Committed" in res["Txn"]["status"]

        # Trigger additional commits on new leader so a fresh post-failover QSNP snapshot exists,
        # then select the highest-index snapshot created on surviving leader l2.
        for extra in range(12):
            surv.batch_commit(
                [WriteOp("put", f"sec:post:{extra}".encode(), b"ok")],
                request_id=f"sec-post-{extra}",
            )

        snap_file = None
        deadline = time.time() + 5.0
        while snap_file is None and time.time() < deadline:
            candidates = sorted((work / "cluster_a" / f"n{l2}").glob("*.qsnap"))
            if candidates:
                snap_file = candidates[-1]
                break
            time.sleep(0.05)
        assert snap_file is not None, "expected QSNP snapshot on Cluster A"
        export_a = surv._rpc("127.0.0.1", a_map[l2], {"SnapshotExport": {"auth_token": None}})
        digest_a = export_a["SnapshotExport"]["digest"]

        ca.close()
        surv.close()
        for p in procs_a.values():
            if p.poll() is None:
                p.kill()
                p.wait()

        # Bootstrap brand new Cluster B via safe offline `quorum restore-cluster` matching cluster identity.
        for nid in (1, 2, 3):
            subprocess.run(
                [
                    str(cli_bin),
                    "--db", str(work / "cluster_b" / f"n{nid}"),
                    "restore-cluster",
                    "--snapshot", str(snap_file),
                    "--cluster-id", "sec-cluster-a",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
            )

        procs_b = start_cluster(b_map, work / "cluster_b", "sec-cluster-a")
        cb = QuorumClient([("127.0.0.1", b_map[i]) for i in (1, 2, 3)], namespace="sec")
        lb = _wait_qdb_leader(cb)
        assert cb.get(b"sec:audit:status") == b"transferred"
        cb.batch_commit([WriteOp("put", b"post-dr", b"yes")], request_id="post-dr-write")
        assert cb.get(b"post-dr") == b"yes"
        cb.close()

        return {
            "schema": "quorumdb.v030.live_disaster_recovery_demo",
            "timestamp": utc_now(),
            "environment": env,
            "sec_records_imported": len(sec_rows),
            "initial_leader": l1,
            "initial_election_ms": round(init_election_ms, 2),
            "new_leader": l2,
            "failover_reelection_ms": round(reelect_ms, 2),
            "cluster_a_export_digest": digest_a,
            "dr_snapshot_used": snap_file.name,
            "restored_cluster_b_leader": lb,
            "post_dr_write_verified": True,
        }
    finally:
        for d in (procs_a, procs_b):
            for p in d.values():
                if p.poll() is None:
                    p.kill()
                    p.wait()
        shutil.rmtree(work, ignore_errors=True)


def main() -> int:
    only_dr = "--only-dr" in sys.argv[1:]
    env = env_metadata()
    for sub in (
        "manifests", "correctness", "persistence", "consensus",
        "snapshots", "security", "benchmarks", "fault_campaigns",
        "deployment", "release",
    ):
        (ROOT / "artifacts" / sub).mkdir(parents=True, exist_ok=True)

    work = Path(tempfile.mkdtemp(prefix="qdb-realdata-v030-"))
    try:
        sec_in = ROOT / "data/processed/sec_records.jsonl"
        tw100_in = ROOT / "data/processed/twitter_trace_100k.jsonl"
        tw1m_in = ROOT / "data/processed/twitter_trace_1m.jsonl"

        if not only_dr:
            # 1. Fault-discovery campaign (Track E04: 30 seeds, 2400 events + Figure 8 mutant).
            print("[1/6] Running quorum-sim 30-seed fault campaign...")
            sim_rep = ROOT / "artifacts/fault_campaigns/sim_fault_campaign_v030.json"
            subprocess.run(
                [str(ROOT / "target/release/quorum-sim"), "campaign", "--seeds", "30", "--budget-events", "2400", "--report", str(sim_rep)],
                cwd=ROOT, check=True, stdout=subprocess.DEVNULL,
            )

            # 2. Real-data replays (Track I05: SEC EDGAR + Twitter 100k + Twitter 1M).
            print("[2/6] Running SEC EDGAR and Twitter 100k/1M replays...")
            subprocess.run(
                [str(ROOT / "target/release/quorum-bench"), "ingest-sec", "--input", str(sec_in), "--db", str(work / "sec_db"), "--report", str(ROOT / "artifacts/benchmarks/sec_edgar_v030.json")],
                cwd=ROOT, check=True, stdout=subprocess.DEVNULL,
            )
            subprocess.run(
                [str(ROOT / "target/release/quorum-bench"), "replay-trace", "--input", str(tw100_in), "--db", str(work / "tw100_db"), "--limit", "100000", "--report", str(ROOT / "artifacts/benchmarks/twitter_100k_v030.json")],
                cwd=ROOT, check=True, stdout=subprocess.DEVNULL,
            )
            subprocess.run(
                [str(ROOT / "target/release/quorum-bench"), "replay-trace", "--input", str(tw1m_in), "--db", str(work / "tw1m_db"), "--limit", "1000000", "--report", str(ROOT / "artifacts/benchmarks/twitter_1m_v030.json")],
                cwd=ROOT, check=True, stdout=subprocess.DEVNULL,
            )

            # 3. Matched Storage Matrix vs RocksDB 9.11.2 (Track I02/I03/I04).
            print("[3/6] Running single-node QuorumDB vs RocksDB 9.11.2 matrix...")
            storage_rep = run_storage_vs_rocksdb(env)
            (ROOT / "artifacts/benchmarks/storage_vs_rocksdb_v030.json").write_text(json.dumps(storage_rep, indent=2) + "\n")

            # 4. Matched Replicated 3-Node Matrix vs etcd 3.7.4 (Track I02/I03/I04).
            print("[4/6] Running replicated 3-node QuorumDB vs etcd 3.7.4 concurrency matrix...")
            t_rep_start = utc_now()
            concs = [1, 4, 16, 32]
            replicated_cells = []
            for mix, vb, n_ops in [
                ("write_only", 128, 320),
                ("read_only", 128, 640),
                ("rw80_20", 128, 480),
                ("rw50_50", 1024, 320),
                ("batch5", 128, 320),
            ]:
                q_res = bench_qdb_cluster_matrix(concs, n_ops, vb, mix, use_tls=False)
                e_res = bench_etcd_cluster_matrix(concs, n_ops, vb, mix)
                replicated_cells.append({"workload": mix, "val_bytes": vb, "quorumdb": q_res, "etcd": e_res})
            q_tls_res = bench_qdb_cluster_matrix([1, 16], 320, 128, "rw50_50", use_tls=True)
            rep_out = {
                "schema": "quorumdb.v030.replicated_vs_etcd",
                "start_ts": t_rep_start,
                "end_ts": utc_now(),
                "environment": env,
                "limitations": [
                    "Matched 300ms election timeout and persistent client connection pools (Python QuorumClient TCP keep-alive vs http.client.HTTPConnection keep-alive).",
                    "Protocol difference remains: QuorumDB uses length-prefixed framed TCP+JSON RPC; etcd uses HTTP/1.1 JSON v3 gateway.",
                    "etcd uses WAL batch/group commit and BoltDB B+tree; QuorumDB uses Raft+LSM per-commit fsync.",
                ],
                "workloads": replicated_cells,
                "quorumdb_mtls_overhead_sample": q_tls_res,
            }
            (ROOT / "artifacts/benchmarks/replicated_vs_etcd_v030.json").write_text(json.dumps(rep_out, indent=2) + "\n")

            # 5. Track I06 Sustained Multi-Failover + Compaction Reliability Run.
            print("[5/6] Running 20s sustained multi-failover + compaction reliability run...")
            sus = run_sustained_reliability(env, duration_sec=20.0)
            (ROOT / "artifacts/correctness/sustained_reliability_v030.json").write_text(json.dumps(sus, indent=2) + "\n")

        # 6. Track C/D Live Disaster Recovery End-to-End Demo + Campaign Manifest.
        print("[6/6] Running live Cluster-A -> offline restore-cluster -> Cluster-B DR demo...")
        dr_demo = run_v3_dr_live_demo(env)
        (ROOT / "artifacts/snapshots/dr_live_demo_v030.json").write_text(json.dumps(dr_demo, indent=2) + "\n")

        manifest = {
            "schema": "quorumdb.v030.campaign_manifest",
            "generated_at": utc_now(),
            "environment": env,
            "dataset_checksums": {
                "sec_records.jsonl": sha256_file(sec_in),
                "twitter_trace_100k.jsonl": sha256_file(tw100_in),
                "twitter_trace_1m.jsonl": sha256_file(tw1m_in),
            },
            "artifacts_generated": [
                "artifacts/fault_campaigns/sim_fault_campaign_v030.json",
                "artifacts/benchmarks/sec_edgar_v030.json",
                "artifacts/benchmarks/twitter_100k_v030.json",
                "artifacts/benchmarks/twitter_1m_v030.json",
                "artifacts/benchmarks/storage_vs_rocksdb_v030.json",
                "artifacts/benchmarks/replicated_vs_etcd_v030.json",
                "artifacts/correctness/sustained_reliability_v030.json",
                "artifacts/snapshots/dr_live_demo_v030.json",
            ],
        }
        (ROOT / "artifacts/manifests/campaign_manifest_v030.json").write_text(json.dumps(manifest, indent=2) + "\n")
        print("CAMPAIGN_COMPLETE")
        return 0
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
