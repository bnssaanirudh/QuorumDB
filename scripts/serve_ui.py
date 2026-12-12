#!/usr/bin/env python3
"""Serve the QuorumDB flagship web UI + live project artifact telemetry API."""

from __future__ import annotations

import argparse
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WEB_DIR = ROOT / "web"
ARTIFACTS_DIR = ROOT / "artifacts"
DOCS_DIR = ROOT / "docs"


def _read_json(name: str) -> dict:
    p = ARTIFACTS_DIR / name
    if not p.exists():
        return {}
    return json.loads(p.read_text(encoding="utf-8"))


def build_overview_payload() -> dict:
    replicated = _read_json("v2_replicated_vs_etcd.json")
    rocksdb = _read_json("v2_local_vs_rocksdb.json")
    sec = _read_json("m4_sec_ingestion_report.json")
    twitter1m = _read_json("m4_twitter_replay_1m_report.json")
    live_demo = _read_json("v2_live_demo_report.json")
    campaign_raw = _read_json("p4_fault_discovery_30seeds.json")

    runs = campaign_raw.get("runs", [])
    by_strategy: dict[str, list[dict]] = {}
    for run in runs:
        by_strategy.setdefault(run["strategy"], []).append(run)

    summaries = []
    for strat, items in by_strategy.items():
        detected = [r for r in items if r.get("detected")]
        families = {r["mutant"] for r in detected}
        events = sorted(r["events_used"] for r in detected)
        median_ev = events[len(events) // 2] if events else 0
        summaries.append(
            {
                "strategy": strat,
                "distinct_mutant_families_detected": len(families),
                "total_mutant_families": len({r["mutant"] for r in items}) or 6,
                "dev_detection_runs": sum(1 for r in detected if r["seed"] < 25),
                "held_out_detection_runs": sum(1 for r in detected if r["seed"] >= 25),
                "median_events_to_detection": median_ev,
            }
        )

    report_path = DOCS_DIR / "release-report.md"
    report_md = report_path.read_text(encoding="utf-8") if report_path.exists() else ""

    return {
        "replicated": replicated,
        "rocksdb": rocksdb,
        "datasets": {
            "sec": sec,
            "twitter1m": twitter1m,
            "live_demo": {
                "sec_records_imported": live_demo.get("sec_records_imported", 200),
                "initial_election_ms": live_demo.get("initial_election_ms", 0),
                "failover_reelection_ms": live_demo.get("failover_reelection_ms", 0),
                "failover_request_id_resolved_ms": live_demo.get("failover_request_id_resolved_ms", 0),
                "snapshot_digest": live_demo.get("cluster_a_snapshot_digest", ""),
                "snapshot_restore_match": live_demo.get("snapshot_restore_match", False),
            },
        },
        "campaign": {
            "note": campaign_raw.get("caveat", ""),
            "summaries": summaries,
        },
        "releaseReportMarkdown": report_md,
    }


class QuorumUiHandler(SimpleHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        if self.path.split("?")[0] == "/api/overview":
            body = json.dumps(build_overview_payload()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        super().do_GET()

    def log_message(self, fmt: str, *args: object) -> None:  # pragma: no cover
        return


def main() -> int:
    parser = argparse.ArgumentParser(description="Serve QuorumDB flagship landing page and telemetry API.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()

    handler = partial(QuorumUiHandler, directory=str(WEB_DIR))
    server = ThreadingHTTPServer((args.host, args.port), handler)
    print(f"QuorumDB Web UI serving at http://{args.host}:{args.port}/ (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
