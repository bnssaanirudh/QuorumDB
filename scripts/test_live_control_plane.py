#!/usr/bin/env python3
"""Verify Track K live web control plane, Prometheus metrics format, and live failover telemetry."""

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


def alloc_ports(n: int) -> list[int]:
    socks = []
    for _ in range(n):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        socks.append(s)
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def http_json(url: str, method: str = "GET", body: dict | None = None, token: str | None = None) -> dict:
    headers = {}
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=3.0) as r:
        return json.loads(r.read().decode("utf-8"))


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="qdb-ui-live-"))
    procs: dict[int, subprocess.Popen] = {}
    ui_proc: subprocess.Popen | None = None
    try:
        p = alloc_ports(7)
        rpc_ports = {1: p[0], 2: p[1], 3: p[2]}
        met_ports = {1: p[3], 2: p[4], 3: p[5]}
        ui_port = p[6]
        tok = "ui-live-tok"

        for nid in (1, 2, 3):
            cmd = [
                "./target/release/quorum-server",
                "--node-id", str(nid),
                "--cluster-id", "ui-live-cluster",
                "--listen", f"127.0.0.1:{rpc_ports[nid]}",
                "--metrics-addr", f"127.0.0.1:{met_ports[nid]}",
                "--data-dir", str(work / f"n{nid}"),
                "--election-timeout-ms", str(180 + nid * 55),
                "--auth-token", tok,
            ]
            for pid, pp in rpc_ports.items():
                if pid != nid:
                    cmd.extend(["--peer", f"{pid}=127.0.0.1:{pp}"])
            procs[nid] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        endpoints_arg = ",".join(f"127.0.0.1:{rpc_ports[i]}=127.0.0.1:{met_ports[i]}" for i in (1, 2, 3))
        ui_proc = subprocess.Popen(
            [
                sys.executable,
                "scripts/serve_ui.py",
                "--host", "127.0.0.1",
                "--port", str(ui_port),
                "--cluster-endpoints", endpoints_arg,
                "--namespace", "liveui",
                "--auth-token", tok,
                "--admin-token", tok,
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        # Wait for UI + live leader.
        deadline = time.time() + 8.0
        st1 = None
        while time.time() < deadline:
            try:
                st = http_json(f"http://127.0.0.1:{ui_port}/api/live/cluster", token=tok)
                if st.get("available") and st.get("leader_id") is not None:
                    st1 = st
                    break
            except Exception:
                pass
            time.sleep(0.1)
        assert st1 is not None, "live control plane failed to see leader"
        leader1 = st1["leader_id"]
        term1 = st1["term"]

        # Verify /api/overview exposes actual v0.3.0 artifacts.
        ov = http_json(f"http://127.0.0.1:{ui_port}/api/overview")
        assert ov.get("schema") == "quorumdb.v030.ui_overview"

        # Verify authenticated live operations via HTTP control plane.
        put_r = http_json(
            f"http://127.0.0.1:{ui_port}/api/live/op",
            method="POST",
            body={"op": "put", "key": "ui:k1", "value": "hello-v030", "auth_token": tok},
        )
        assert put_r["ok"] is True
        get_r = http_json(
            f"http://127.0.0.1:{ui_port}/api/live/op",
            method="POST",
            body={"op": "get", "key": "ui:k1", "auth_token": tok},
        )
        assert get_r["value"] == "hello-v030"

        # Verify Prometheus exposition format on leader metrics endpoint.
        req = urllib.request.Request(
            f"http://127.0.0.1:{met_ports[leader1]}/metrics",
            headers={"Authorization": f"Bearer {tok}"},
        )
        with urllib.request.urlopen(req, timeout=2.0) as mr:
            prom_txt = mr.read().decode("utf-8")
        assert "# TYPE quorum_node_is_leader gauge" in prom_txt
        assert "quorum_node_is_leader 1" in prom_txt

        # Kill leader1 and verify live UI telemetry observes new leader + higher term!
        procs[leader1].kill()
        procs[leader1].wait(timeout=3)
        st2 = None
        deadline2 = time.time() + 6.0
        while time.time() < deadline2:
            st = http_json(f"http://127.0.0.1:{ui_port}/api/live/cluster", token=tok)
            if st.get("available") and st.get("leader_id") is not None and st["leader_id"] != leader1:
                st2 = st
                break
            time.sleep(0.1)
        assert st2 is not None, "live control plane failed to observe leader failover"
        assert st2["term"] > term1

        # Verify value still readable after failover via control plane.
        get2 = http_json(
            f"http://127.0.0.1:{ui_port}/api/live/op",
            method="POST",
            body={"op": "get", "key": "ui:k1", "auth_token": tok},
        )
        assert get2["value"] == "hello-v030"

        print(json.dumps({
            "live_control_plane_verified": True,
            "initial_leader": leader1,
            "initial_term": term1,
            "failover_leader": st2["leader_id"],
            "failover_term": st2["term"],
            "prometheus_exposition_ok": True,
        }, indent=2))
        return 0
    finally:
        if ui_proc is not None and ui_proc.poll() is None:
            ui_proc.kill()
            ui_proc.wait()
        for p_proc in procs.values():
            if p_proc.poll() is None:
                p_proc.kill()
                p_proc.wait()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
