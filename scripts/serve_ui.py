#!/usr/bin/env python3
"""Serve the QuorumDB web UI, verified artifact telemetry API, and live cluster control plane (Track K)."""

from __future__ import annotations

import argparse
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
import urllib.error
import urllib.request
from typing import Any, Optional

ROOT = Path(__file__).resolve().parents[1]
WEB_DIR = ROOT / "web"
ARTIFACTS_DIR = ROOT / "artifacts"
DOCS_DIR = ROOT / "docs"

sys.path.insert(0, str(ROOT / "sdk" / "python"))
from quorumdb import QuorumClient, WriteOp, compute_payload_hash  # noqa: E402


def _read_json(rel_path: str) -> Optional[dict[str, Any]]:
    p = ARTIFACTS_DIR / rel_path
    if not p.exists():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None


def _parse_endpoints(raw: str) -> list[tuple[tuple[str, int], Optional[tuple[str, int]]]]:
    """Parse comma-separated `rpc_host:rpc_port[=metrics_host:metrics_port]` list."""
    out = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" in item:
            rpc_s, met_s = item.split("=", 1)
            rh, rp = rpc_s.rsplit(":", 1)
            mh, mp = met_s.rsplit(":", 1)
            out.append(((rh, int(rp)), (mh, int(mp))))
        else:
            rh, rp = item.rsplit(":", 1)
            out.append(((rh, int(rp)), None))
    return out


class ControlPlaneConfig:
    def __init__(
        self,
        endpoints: list[tuple[tuple[str, int], Optional[tuple[str, int]]]],
        namespace: str = "default",
        default_token: Optional[str] = None,
        metrics_token: Optional[str] = None,
        tls_ca_file: Optional[str] = None,
        tls_cert_file: Optional[str] = None,
        tls_key_file: Optional[str] = None,
    ) -> None:
        self.endpoints = endpoints
        self.namespace = namespace
        self.default_token = default_token
        self.metrics_token = metrics_token or default_token
        self.tls_ca_file = tls_ca_file
        self.tls_cert_file = tls_cert_file
        self.tls_key_file = tls_key_file

    def make_client(self, token_override: Optional[str] = None, allow_default: bool = False) -> QuorumClient:
        tok = token_override if token_override is not None else (self.default_token if allow_default else None)
        return QuorumClient(
            [rpc for rpc, _ in self.endpoints],
            namespace=self.namespace,
            auth_token=tok,
            timeout_sec=2.5,
            tls_ca_file=self.tls_ca_file,
            tls_cert_file=self.tls_cert_file,
            tls_key_file=self.tls_key_file,
        )


def _scrape_node_metrics(host: str, port: int, token: Optional[str]) -> Optional[dict[str, int]]:
    url = f"http://{host}:{port}/metrics"
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=1.0) as resp:
            raw = resp.read().decode("utf-8", errors="ignore")
        parsed: dict[str, int] = {}
        for line in raw.splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) == 2:
                try:
                    parsed[parts[0]] = int(parts[1])
                except ValueError:
                    pass
        return parsed
    except Exception:
        return None


def query_live_cluster(cfg: ControlPlaneConfig, token_override: Optional[str] = None) -> dict[str, Any]:
    if not cfg.endpoints:
        return {
            "available": False,
            "reason": "No live cluster endpoints configured (--cluster-endpoints or QUORUM_CONTROL_ENDPOINTS).",
            "nodes": [],
        }

    cli = cfg.make_client(token_override, allow_default=True)
    try:
        statuses = cli.cluster_status()
    except Exception as exc:
        return {
            "available": False,
            "reason": f"Failed to query live cluster: {exc}",
            "nodes": [],
        }
    finally:
        cli.close()

    metrics_by_rpc: dict[str, Optional[dict[str, int]]] = {}
    for (rh, rp), met in cfg.endpoints:
        if met is not None:
            metrics_by_rpc[f"{rh}:{rp}"] = _scrape_node_metrics(
                met[0], met[1], token_override or cfg.metrics_token
            )

    leader_id = None
    max_term = 0
    leader_commit = 0
    for st in statuses:
        if "error" not in st:
            max_term = max(max_term, int(st.get("term", 0)))
            if st.get("role") == "Leader":
                leader_id = st.get("node_id")
                leader_commit = max(leader_commit, int(st.get("commit_index", 0)))

    reachable = 0
    enriched_nodes = []
    for st in statuses:
        ep = st.get("endpoint", "")
        met = metrics_by_rpc.get(ep)
        if "error" in st:
            enriched_nodes.append({
                "endpoint": ep,
                "connected": False,
                "error": st["error"],
            })
            continue
        reachable += 1
        applied = int(st.get("last_applied", 0))
        commit = int(st.get("commit_index", 0))
        enriched_nodes.append({
            "endpoint": ep,
            "connected": True,
            "node_id": st.get("node_id"),
            "role": st.get("role"),
            "term": st.get("term"),
            "leader_hint": st.get("leader_hint"),
            "commit_index": commit,
            "last_applied": applied,
            "replication_lag": max(0, max(leader_commit, commit) - applied),
            "metrics": met,
        })

    return {
        "available": reachable > 0,
        "reachable_nodes": reachable,
        "configured_nodes": len(cfg.endpoints),
        "leader_id": leader_id,
        "term": max_term,
        "nodes": enriched_nodes,
        "reason": None if reachable > 0 else "Configured endpoints are unreachable.",
    }


def build_overview_payload() -> dict[str, Any]:
    """Read actual recorded artifacts cleanly without fabricating missing fields."""
    rep_v3 = _read_json("benchmarks/replicated_vs_etcd_v030.json")
    rocks_v3 = _read_json("benchmarks/storage_vs_rocksdb_v030.json")
    sec_v3 = _read_json("benchmarks/sec_edgar_v030.json")
    tw1m_v3 = _read_json("benchmarks/twitter_1m_v030.json")
    dr_v3 = _read_json("snapshots/dr_live_demo_v030.json")
    sim_v3 = _read_json("fault_campaigns/sim_fault_campaign_v030.json")
    sustained_v3 = _read_json("correctness/sustained_reliability_v030.json")

    rep_legacy = _read_json("v2_replicated_vs_etcd.json")
    rocks_legacy = _read_json("v2_local_vs_rocksdb.json")
    sec_legacy = _read_json("m4_sec_ingestion_report.json")
    tw1m_legacy = _read_json("m4_twitter_replay_1m_report.json")
    sim_legacy = _read_json("p4_fault_discovery_30seeds.json")

    campaign_summaries = None
    campaign_note = None
    figure8_check = None
    if sim_v3 and "strategy_summary" in sim_v3:
        campaign_summaries = sim_v3["strategy_summary"]
        campaign_note = sim_v3.get("note") or sim_v3.get("caveat")
        figure8_check = sim_v3.get("figure8_targeted_check")
    elif sim_legacy and "strategy_summary" in sim_legacy:
        campaign_summaries = sim_legacy["strategy_summary"]
        campaign_note = sim_legacy.get("caveat")
        figure8_check = sim_legacy.get("figure8_targeted_check")

    report_path = DOCS_DIR / "release-report-v030.md"
    if not report_path.exists():
        report_path = DOCS_DIR / "release-report.md"
    report_md = report_path.read_text(encoding="utf-8") if report_path.exists() else None

    return {
        "schema": "quorumdb.v030.ui_overview",
        "replicated_v3": rep_v3,
        "rocksdb_v3": rocks_v3,
        "replicated_legacy": rep_legacy,
        "rocksdb_legacy": rocks_legacy,
        "datasets": {
            "sec": sec_v3 or sec_legacy,
            "twitter1m": tw1m_v3 or tw1m_legacy,
            "dr_live_demo": dr_v3,
        },
        "sustained_reliability": sustained_v3,
        "campaign": {
            "available": campaign_summaries is not None,
            "note": campaign_note,
            "summaries": campaign_summaries,
            "figure8_targeted_check": figure8_check,
        },
        "releaseReportMarkdown": report_md,
    }


class QuorumUiHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args: Any, control_cfg: ControlPlaneConfig, **kwargs: Any) -> None:
        self.control_cfg = control_cfg
        super().__init__(*args, **kwargs)

    def _send_json(self, code: int, payload: Any) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _bearer_token(self) -> Optional[str]:
        auth = self.headers.get("Authorization", "")
        if auth.startswith("Bearer "):
            return auth[7:].strip()
        tok = self.headers.get("X-Quorum-Token")
        return tok.strip() if tok else None

    def do_GET(self) -> None:  # noqa: N802
        path = self.path.split("?")[0]
        if path == "/api/overview":
            self._send_json(200, build_overview_payload())
            return
        if path == "/v1/evidence":
            self._send_json(200, {"ok": True, "available": False, "use_api_overview": True})
            return
        if path == "/api/live/cluster":
            self._send_json(200, query_live_cluster(self.control_cfg, self._bearer_token()))
            return
        super().do_GET()

    def do_POST(self) -> None:  # noqa: N802
        path = self.path.split("?")[0]
        if path != "/api/live/op":
            self._send_json(404, {"ok": False, "error": "not_found"})
            return

        length = int(self.headers.get("Content-Length", "0") or 0)
        if length <= 0 or length > 1024 * 1024:
            self._send_json(400, {"ok": False, "error": "invalid body length"})
            return
        try:
            req = json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception as exc:
            self._send_json(400, {"ok": False, "error": f"invalid json: {exc}"})
            return

        if not self.control_cfg.endpoints:
            self._send_json(503, {"ok": False, "error": "live cluster endpoints unavailable"})
            return

        tok = req.get("auth_token") or self._bearer_token()
        op = req.get("op")
        cli = self.control_cfg.make_client(tok, allow_default=False)
        try:
            if op == "get":
                key = str(req["key"]).encode("utf-8")
                val = cli.get(key)
                self._send_json(200, {"ok": True, "key": req["key"], "value": val.decode("utf-8", errors="replace") if val is not None else None})
            elif op == "put":
                ops = [WriteOp("put", str(req["key"]).encode("utf-8"), str(req["value"]).encode("utf-8"))]
                rid = req.get("request_id")
                res = cli.batch_commit(ops, request_id=rid)
                self._send_json(200, {"ok": True, "result": res, "payload_hash": compute_payload_hash(cli.namespace, ops)})
            elif op == "batch":
                ops = [
                    WriteOp(item["kind"], str(item["key"]).encode("utf-8"), str(item.get("value", "")).encode("utf-8") if item["kind"] == "put" else None)
                    for item in req["ops"]
                ]
                res = cli.batch_commit(ops, request_id=req.get("request_id"))
                self._send_json(200, {"ok": True, "result": res, "payload_hash": compute_payload_hash(cli.namespace, ops)})
            elif op == "txn_status":
                res = cli.txn_status(str(req["request_id"]), str(req["payload_hash"]))
                self._send_json(200, {"ok": True, "result": res})
            elif op == "snapshot_export":
                st = query_live_cluster(self.control_cfg, tok)
                leader_ep = next((n["endpoint"] for n in st["nodes"] if n.get("role") == "Leader"), None)
                if not leader_ep:
                    self._send_json(503, {"ok": False, "error": "no live leader available"})
                    return
                lh, lp = leader_ep.rsplit(":", 1)
                res = cli._rpc(lh, int(lp), {"SnapshotExport": {"auth_token": cli.auth_token}})
                self._send_json(200, {"ok": True, "result": res})
            else:
                self._send_json(400, {"ok": False, "error": f"unsupported or prohibited operation: {op}"})
        except Exception as exc:
            self._send_json(500, {"ok": False, "error": str(exc)})
        finally:
            cli.close()

    def log_message(self, fmt: str, *args: object) -> None:  # pragma: no cover
        return


def main() -> int:
    parser = argparse.ArgumentParser(description="Serve QuorumDB web UI, recorded evidence API, and live control plane.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--cluster-endpoints", default=os.environ.get("QUORUM_CONTROL_ENDPOINTS", ""))
    parser.add_argument("--namespace", default=os.environ.get("QUORUM_CONTROL_NAMESPACE", "default"))
    parser.add_argument("--auth-token", default=os.environ.get("QUORUM_AUTH_TOKEN"))
    parser.add_argument("--admin-token", default=os.environ.get("QUORUM_ADMIN_TOKEN"))
    parser.add_argument("--tls-ca", default=os.environ.get("QUORUM_TLS_CA"))
    parser.add_argument("--tls-cert", default=os.environ.get("QUORUM_TLS_CERT"))
    parser.add_argument("--tls-key", default=os.environ.get("QUORUM_TLS_KEY"))
    args = parser.parse_args()

    cfg = ControlPlaneConfig(
        endpoints=_parse_endpoints(args.cluster_endpoints),
        namespace=args.namespace,
        default_token=args.auth_token,
        metrics_token=args.admin_token or args.auth_token,
        tls_ca_file=args.tls_ca,
        tls_cert_file=args.tls_cert,
        tls_key_file=args.tls_key,
    )

    handler = partial(QuorumUiHandler, directory=str(WEB_DIR), control_cfg=cfg)
    server = ThreadingHTTPServer((args.host, args.port), handler)
    print(
        f"QuorumDB Web UI & Control Plane serving at http://{args.host}:{args.port}/ "
        f"(live_endpoints={len(cfg.endpoints)})"
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
