#!/usr/bin/env python3
"""Self-Hosted QuorumDB Developer Edition launcher (3-node mTLS cluster + quorum-gateway + Studio).

Starts a local 3-node mTLS + RBAC `quorum-server` cluster and `quorum-gateway`
serving the REST API (`/v1/*`) and QuorumDB Studio (`/studio/`).
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def parse_env_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip()
    return out


def wait_for_cluster(gateway_url: str, ro_token: str, timeout_s: float = 20.0) -> dict:
    deadline = time.time() + timeout_s
    last_err = None
    while time.time() < deadline:
        try:
            req = urllib.request.Request(
                f"{gateway_url}/v1/health",
                headers={"Authorization": f"Bearer {ro_token}"},
            )
            with urllib.request.urlopen(req, timeout=2.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                if data.get("status") == "ok" and data.get("leader_id"):
                    return data
        except Exception as exc:  # noqa: BLE001
            last_err = str(exc)
        time.sleep(0.25)
    raise RuntimeError(f"QuorumDB Developer Edition cluster failed to become healthy: {last_err}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Launch QuorumDB Self-Hosted Developer Edition")
    parser.add_argument("--data-root", type=Path, default=None, help="Persistent workspace directory (default: temporary)")
    parser.add_argument("--gateway-port", type=int, default=8090)
    parser.add_argument("--plaintext", action="store_true", help="Disable TLS/mTLS (explicit dev-only override)")
    parser.add_argument("--bin-dir", type=Path, default=Path("target/release"))
    parser.add_argument("--studio-dir", type=Path, default=Path("studio"))
    parser.add_argument("--web-dir", type=Path, default=Path("web"))
    parser.add_argument("--artifacts-dir", type=Path, default=Path("artifacts"))
    args = parser.parse_args()

    srv_bin = args.bin_dir / ("quorum-server.exe" if os.name == "nt" else "quorum-server")
    gw_bin = args.bin_dir / ("quorum-gateway.exe" if os.name == "nt" else "quorum-gateway")
    if not srv_bin.exists() or not gw_bin.exists():
        print(f"error: missing binaries in {args.bin_dir} (run cargo build --release --workspace --locked)", file=sys.stderr)
        return 2

    ephemeral = args.data_root is None
    work = Path(tempfile.mkdtemp(prefix="quorumdb-dev-edition-")) if ephemeral else args.data_root.resolve()
    work.mkdir(parents=True, exist_ok=True)
    cert_dir = work / "certs"
    env_file = work / ".env"

    if not env_file.exists():
        gen_cmd = [
            sys.executable,
            str(Path(__file__).resolve().parent / "gen_dev_certs.py"),
            "--out-dir", str(cert_dir),
            "--env-out", str(env_file),
            "--nodes", "3",
        ]
        subprocess.run(gen_cmd, check=True)
    env_vars = parse_env_file(env_file)

    rpc_ports = {1: free_port(), 2: free_port(), 3: free_port()}
    met_ports = {1: free_port(), 2: free_port(), 3: free_port()}
    procs: list[subprocess.Popen] = []

    def cleanup() -> None:
        for p in reversed(procs):
            if p.poll() is None:
                p.terminate()
        for p in reversed(procs):
            if p.poll() is None:
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
        if ephemeral:
            shutil.rmtree(work, ignore_errors=True)

    stop_requested = False

    def handle_sig(_signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, handle_sig)
    signal.signal(signal.SIGTERM, handle_sig)

    try:
        base_env = os.environ.copy()
        base_env["QUORUM_RO_TOKENS"] = env_vars["QUORUM_RO_TOKENS"]
        base_env["QUORUM_RW_TOKENS"] = env_vars["QUORUM_RW_TOKENS"]
        base_env["QUORUM_ADMIN_TOKENS"] = env_vars["QUORUM_ADMIN_TOKENS"]
        base_env["QUORUM_PEER_TOKEN"] = env_vars["QUORUM_PEER_TOKEN"]

        for nid in (1, 2, 3):
            n_env = base_env.copy()
            if not args.plaintext:
                n_env["QUORUM_TLS_CA"] = str(cert_dir / "ca.crt.pem")
                n_env["QUORUM_TLS_CERT"] = str(cert_dir / f"node{nid}.crt.pem")
                n_env["QUORUM_TLS_KEY"] = str(cert_dir / f"node{nid}.key.pem")
                n_env["QUORUM_REQUIRE_CLIENT_MTLS"] = "true"
            cmd = [
                str(srv_bin),
                "--node-id", str(nid),
                "--cluster-id", "quorumdb-dev-edition",
                "--listen", f"127.0.0.1:{rpc_ports[nid]}",
                "--metrics-addr", f"127.0.0.1:{met_ports[nid]}",
                "--data-dir", str(work / f"node{nid}"),
                "--election-timeout-ms", str(180 + nid * 60),
                "--max-segment-bytes", "65536",
                "--raft-compact-entries", "200",
            ]
            for pid, pport in rpc_ports.items():
                if pid != nid:
                    cmd.extend(["--peer", f"{pid}=127.0.0.1:{pport}"])
            procs.append(subprocess.Popen(cmd, env=n_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))

        gw_cmd = [
            str(gw_bin),
            "--listen", f"127.0.0.1:{args.gateway_port}",
            "--studio-dir", str(args.studio_dir.resolve()),
            "--web-dir", str(args.web_dir.resolve()),
            "--artifacts-dir", str(args.artifacts_dir.resolve()),
            "--cors-origin", f"http://127.0.0.1:{args.gateway_port}",
        ]
        for nid in (1, 2, 3):
            gw_cmd.extend(["--upstream", f"127.0.0.1:{rpc_ports[nid]}=127.0.0.1:{met_ports[nid]}"])
        if not args.plaintext:
            gw_cmd.extend([
                "--tls-ca", str(cert_dir / "ca.crt.pem"),
                "--tls-cert", str(cert_dir / "client.crt.pem"),
                "--tls-key", str(cert_dir / "client.key.pem"),
            ])
        procs.append(subprocess.Popen(gw_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))

        gateway_url = f"http://127.0.0.1:{args.gateway_port}"
        health = wait_for_cluster(gateway_url, env_vars["QUORUM_RO_TOKENS"])

        print("=" * 72)
        print("QuorumDB Developer Edition v0.3.0 is running")
        print("=" * 72)
        print(f"Studio UI:      {gateway_url}/studio/")
        print(f"REST API Root:  {gateway_url}/v1/")
        print(f"OpenAPI Spec:   {gateway_url}/v1/openapi.json")
        print(f"Leader Node:    node {health['leader_id']} (term {health['term']})")
        print(f"Transport Mode: {'plaintext (--plaintext)' if args.plaintext else 'mTLS (ECDSA P-256) + RBAC'}")
        print(f"Workspace Dir:  {work}")
        print()
        print("Session RBAC Bearer Tokens (ephemeral dev instance):")
        print(f"  RO_TOKEN:     {env_vars['QUORUM_RO_TOKENS']}")
        print(f"  RW_TOKEN:     {env_vars['QUORUM_RW_TOKENS']}")
        print(f"  ADMIN_TOKEN:  {env_vars['QUORUM_ADMIN_TOKENS']}")
        print()
        print("Press Ctrl+C to shut down cleanly.")
        sys.stdout.flush()

        while not stop_requested:
            for idx, proc in enumerate(procs):
                if proc.poll() is not None:
                    print(f"warning: child process #{idx} exited with {proc.returncode}", file=sys.stderr)
                    return 1
            time.sleep(0.5)
        return 0
    finally:
        cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
