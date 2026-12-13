#!/usr/bin/env python3
"""End-to-end verification of QuorumDB Studio, quorum-gateway REST API, and Developer Edition."""

from __future__ import annotations

import json
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sdk" / "python"))
from quorumdb import QuorumClient


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http_text(url: str, method: str = "GET", token: str | None = None, body: dict[str, Any] | None = None) -> tuple[int, str]:
    headers: dict[str, str] = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode("utf-8")


def http_req(url: str, method: str = "GET", token: str | None = None, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    code, raw = http_text(url, method=method, token=token, body=body)
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            return code, parsed
        return code, {"data": parsed}
    except ValueError:
        return code, {"raw": raw}


def main() -> int:
    gw_port = free_port()
    work = Path(tempfile.mkdtemp(prefix="quorum-studio-e2e-"))
    proc = subprocess.Popen(
        [
            sys.executable,
            str(Path(__file__).resolve().parent / "dev_edition.py"),
            "--data-root", str(work),
            "--gateway-port", str(gw_port),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        base = f"http://127.0.0.1:{gw_port}"
        deadline = time.time() + 25.0
        ready = False
        while time.time() < deadline:
            try:
                code, _ = http_req(f"{base}/v1/openapi.json")
                if code == 200:
                    ready = True
                    break
            except (urllib.error.URLError, OSError):
                time.sleep(0.25)
        if not ready:
            raise RuntimeError("dev_edition gateway never became ready")

        env_map: dict[str, str] = {}
        for line in (work / ".env").read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                env_map[k.strip()] = v.strip()

        ro = env_map["QUORUM_RO_TOKENS"]
        rw = env_map["QUORUM_RW_TOKENS"]
        adm = env_map["QUORUM_ADMIN_TOKENS"]

        # Wait for Raft leader readiness
        for _ in range(40):
            code, h = http_req(f"{base}/v1/health", token=ro)
            if code == 200 and h.get("status") == "ok":
                break
            time.sleep(0.25)
        else:
            raise RuntimeError("cluster did not reach healthy leader via /v1/health")

        # 1. Verify React QuorumDB Studio bundle & Website assets are served cleanly
        code, html = http_text(f"{base}/studio/")
        assert code == 200 and "QuorumDB Studio" in html
        code_web, web_html = http_text(f"{base}/")
        assert code_web == 200 and "Launch Studio" in web_html

        # 1b. Verify SSRF guard & Connection Diagnostics + Native Command Workbench
        c_diag_bad, d_bad = http_req(
            f"{base}/v1/connections/diagnose",
            method="POST",
            token=ro,
            body={"endpoints": ["169.254.169.254:80"]},
        )
        assert c_diag_bad == 200 and d_bad["ok"] is False

        c_cmd, cmd_out = http_req(
            f"{base}/v1/command",
            method="POST",
            token=rw,
            body={"namespace": "explorer", "command": "CLUSTER STATUS"},
        )
        assert c_cmd == 200 and cmd_out["ok"] is True

        # 2. Verify RBAC separation across RO / RW / Admin over mTLS + REST
        code, _ = http_req(f"{base}/v1/kv/app/denied", method="PUT", token=ro, body={"value": "no"})
        assert code in (401, 403), f"RO write should fail, got {code}"

        # 3. Put + Batch + Paginated Data Explorer scan + Delete + TxnStatus + Snapshot Export
        for i in range(5):
            c, r = http_req(
                f"{base}/v1/kv/explorer/user:{i:02d}",
                method="PUT",
                token=rw,
                body={"value": f"alice-{i}", "request_id": f"studio-put-{i}"},
            )
            assert c == 200 and r["ok"] is True

        c, batch = http_req(
            f"{base}/v1/kv/explorer/batch",
            method="POST",
            token=rw,
            body={
                "request_id": "studio-batch-1",
                "ops": [
                    {"op": "put", "key": "acct:a", "value": "90"},
                    {"op": "put", "key": "acct:b", "value": "110"},
                ],
            },
        )
        assert c == 200 and batch["ok"] is True

        # Paginate scan (limit=2 across user:00..04 -> 3 pages)
        collected: list[str] = []
        cursor = None
        while True:
            q = f"{base}/v1/kv/explorer?prefix=user:&limit=2"
            if cursor is not None:
                q += f"&cursor_b64={cursor}"
            c, page = http_req(q, token=ro)
            assert c == 200 and page["ok"] is True
            collected.extend(item["key_utf8"] for item in page["entries"])
            if not page["has_more"]:
                break
            cursor = page["next_cursor_b64"]
        assert collected == [f"user:{i:02d}" for i in range(5)], f"unexpected scan order: {collected}"

        # Lookup TxnStatus
        c, txn = http_req(f"{base}/v1/txn/studio-batch-1?payload_hash={batch['payload_hash']}", token=ro)
        assert c == 200 and isinstance(txn["status"], dict) and "Committed" in txn["status"], f"unexpected txn status: {txn}"

        # Delete user:02 & confirm 404
        c, _ = http_req(f"{base}/v1/kv/explorer/user:02", method="DELETE", token=rw)
        assert c == 200
        c, _ = http_req(f"{base}/v1/kv/explorer/user:02", token=ro)
        assert c == 404

        # Snapshot export: RW denied, Admin succeeds
        c, _ = http_req(f"{base}/v1/snapshots/export", method="POST", token=rw)
        assert c in (401, 403)
        c, snap = http_req(f"{base}/v1/snapshots/export", method="POST", token=adm)
        assert c == 200 and snap["exported_entries_total"] >= 6

        # Confirm Python SDK scan_prefix matches directly over mTLS too
        # Read upstream ports from /v1/cluster/status endpoints
        c, st = http_req(f"{base}/v1/cluster/status", token=ro)
        assert c == 200 and len(st["nodes"]) == 3
        endpoints = []
        for n in st["nodes"]:
            host, port_s = n["endpoint"].split(":")
            endpoints.append((host, int(port_s)))
        sdk = QuorumClient(
            endpoints,
            namespace="explorer",
            tls_ca_file=str(work / "certs" / "ca.crt.pem"),
            tls_cert_file=str(work / "certs" / "client.crt.pem"),
            tls_key_file=str(work / "certs" / "client.key.pem"),
            auth_token=ro,
        )
        sdk_entries, has_more = sdk.scan_prefix(b"user:", limit=10)
        sdk.close()
        assert not has_more
        assert [k.decode() for k, _ in sdk_entries] == ["user:00", "user:01", "user:03", "user:04"]

        print("test_studio_and_dev_edition.py: PASSED (Studio UI + mTLS RBAC + REST CRUD/Scan/Batch/Txn/Export + Python SDK scan_prefix)")
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
