#!/usr/bin/env python3
"""Run full v0.3.0 verification gates, emit Track E evidence JSONs, and assemble RC1 package."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import tarfile
import time
from typing import Any

ROOT = Path(__file__).resolve().parents[1]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def run_step(name: str, cmd: list[str]) -> dict[str, Any]:
    t0 = utc_now()
    ts0 = time.perf_counter()
    env = os.environ.copy()
    env["PATH"] = f"{Path.home() / '.cargo/bin'}:/opt/etcd:{env.get('PATH', '')}"
    proc = subprocess.run(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    dur_s = round(time.perf_counter() - ts0, 3)
    t1 = utc_now()

    passed_sum = 0
    failed_sum = 0
    for m in re.finditer(r"test result: \w+\. (\d+) passed; (\d+) failed;", proc.stdout):
        passed_sum += int(m.group(1))
        failed_sum += int(m.group(2))

    return {
        "step": name,
        "command": " ".join(cmd),
        "start_ts": t0,
        "end_ts": t1,
        "duration_sec": dur_s,
        "exit_code": proc.returncode,
        "tests_passed": passed_sum,
        "tests_failed": failed_sum,
        "output_tail": proc.stdout[-3500:],
    }


def main() -> int:
    for sub in (
        "manifests", "correctness", "persistence", "consensus",
        "snapshots", "security", "benchmarks", "fault_campaigns",
        "deployment", "release",
    ):
        (ROOT / "artifacts" / sub).mkdir(parents=True, exist_ok=True)

    meta = {
        "release_version": "v0.3.0",
        "edition": "Self-Hosted Developer Edition",
        "git_head_sha": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "git_dirty": bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True).strip()),
        "rustc": subprocess.check_output(["rustc", "-V"], text=True).strip(),
        "os": platform.platform(),
        "cpu_cores": os.cpu_count(),
    }

    r_fmt = run_step("fmt", ["cargo", "fmt", "--all", "--", "--check"])
    r_clippy = run_step("clippy", ["cargo", "clippy", "--workspace", "--all-targets", "--all-features", "--", "-D", "warnings"])
    r_pers = run_step("m4_raft_persistence", ["cargo", "test", "-p", "quorum-core", "--test", "m4_raft_persistence", "--locked", "--", "--nocapture"])
    r_snap = run_step("b06_snapshots", ["cargo", "test", "-p", "quorum-server", "--test", "b06_snapshots_and_recovery", "--locked"])
    r_dr = run_step("c03_d03_recovery_export", ["cargo", "test", "-p", "quorum-server", "--test", "c03_d03_recovery_and_export", "--locked"])
    r_lin = run_step("e03_linearizability", ["cargo", "test", "-p", "quorum-server", "--test", "e03_linearizability_history", "--locked"])
    r_mem = run_step("f04_membership", ["cargo", "test", "-p", "quorum-server", "--test", "f04_static_membership", "--locked"])
    r_sec = run_step("g05_tls_rbac", ["cargo", "test", "-p", "quorum-server", "--test", "g05_tls_and_rbac", "--locked"])
    r_sim = run_step("sim_mutants", ["cargo", "test", "-p", "quorum-sim", "--locked"])
    r_all = run_step("full_workspace_test", ["cargo", "test", "--workspace", "--all-features", "--locked"])
    r_gw = run_step("gateway_e2e", ["cargo", "test", "-p", "quorum-gateway", "--locked"])
    r_rel = run_step("release_build", ["cargo", "build", "--release", "--workspace", "--locked"])
    r_pysdk = run_step("python_sdk_tls_e2e", ["python3", "scripts/test_python_sdk_cluster.py"])
    r_ui = run_step("live_control_plane_e2e", ["python3", "scripts/test_live_control_plane.py"])
    r_studio = run_step("studio_dev_edition_e2e", ["python3", "scripts/test_studio_and_dev_edition.py"])
    r_smoke = run_step("ci_fixture_demo", ["python3", "scripts/run_full_v2_demo.py", "--input", "data/fixtures/ci_smoke_records.jsonl", "--max-records", "60", "--output", "/tmp/pkg_v2_demo.json"])
    r_certs = run_step("gen_dev_certs_smoke", [
        "bash", "-lc",
        "python3 scripts/gen_dev_certs.py --out-dir /tmp/v030-cert-smoke --env-out /tmp/v030-env-smoke --nodes 5 && rm -rf /tmp/v030-cert-smoke /tmp/v030-env-smoke",
    ])
    audit_steps = []
    if shutil.which("cargo-audit", path=f"{Path.home() / '.cargo/bin'}:{os.environ.get('PATH', '')}"):
        audit_steps.append(run_step("cargo_audit", ["cargo", "audit", "--deny", "warnings"]))

    all_steps = [
        r_fmt, r_clippy, r_pers, r_snap, r_dr, r_lin, r_mem,
        r_sec, r_sim, r_all, r_gw, r_rel, r_pysdk, r_ui, r_studio, r_smoke, r_certs,
        *audit_steps,
    ]
    failed_steps = [s["step"] for s in all_steps if s["exit_code"] != 0]

    # Write domain-specific evidence reports.
    (ROOT / "artifacts/persistence/raft_persistence_v030.json").write_text(json.dumps({
        "schema": "quorumdb.v030.persistence_evidence",
        "meta": meta,
        "result": r_pers,
        "limitations": ["Measured on single-host Linux ext4 filesystem."],
    }, indent=2) + "\n")

    (ROOT / "artifacts/consensus/consensus_and_membership_v030.json").write_text(json.dumps({
        "schema": "quorumdb.v030.consensus_evidence",
        "meta": meta,
        "steps": [r_mem, r_sim],
        "limitations": ["Static membership only (1, 3, 5); no dynamic joint-consensus reconfiguration."],
    }, indent=2) + "\n")

    (ROOT / "artifacts/snapshots/snapshot_and_export_v030.json").write_text(json.dumps({
        "schema": "quorumdb.v030.snapshot_evidence",
        "meta": meta,
        "steps": [r_snap, r_dr],
        "limitations": ["Offline disaster recovery requires empty target directories and matching cluster_id."],
    }, indent=2) + "\n")

    (ROOT / "artifacts/security/security_verification_v030.json").write_text(json.dumps({
        "schema": "quorumdb.v030.security_evidence",
        "meta": meta,
        "steps": [r_sec, r_gw, r_pysdk, r_certs, *audit_steps],
        "limitations": [
            "HTTP /metrics, serve_ui.py, and quorum-gateway HTTP listener terminate plaintext HTTP on localhost (terminate TLS at reverse proxy if exposed publicly; upstream gateway->cluster traffic uses mTLS).",
            "Dependency vulnerability & unmaintained crate check (`cargo audit --locked --deny warnings`) enforced in CI and locally when cargo-audit is installed; rustls-pemfile removed in v0.3.0.",
        ],
    }, indent=2) + "\n")

    (ROOT / "artifacts/correctness/linearizability_history_v030.json").write_text(json.dumps({
        "schema": "quorumdb.v030.correctness_evidence",
        "meta": meta,
        "steps": [r_lin, r_sim],
        "limitations": ["Wing & Gong DFS proves strict linearizability over bounded concurrent windows; multi-hour fault coverage recorded separately in sustained_1h_reliability_v030.json."],
    }, indent=2) + "\n")

    (ROOT / "artifacts/deployment/deployment_verification_v030.json").write_text(json.dumps({
        "schema": "quorumdb.v030.deployment_evidence",
        "meta": meta,
        "compose_static_validation_executed_on_host": "docker compose config --quiet checked in CI (secure, dev, and developer-edition overlays)",
        "live_docker_daemon_runtime": "Local host com.docker.service stopped without Administrator privilege; live 3-node mTLS Docker Compose failover test executed in GitHub Actions CI (`docker-verify`).",
        "multi_host_linux_cluster": "Not executed: no separate physical/cloud Linux VMs provisioned in this campaign; validated via independent OS processes & isolated data dirs on single multi-core host.",
        "steps": [r_ui, r_studio, r_certs],
    }, indent=2) + "\n")

    # Assemble reproducible release archive in artifacts/
    dist = ROOT / "target/dist_v030"
    if dist.exists():
        shutil.rmtree(dist)
    for sub in (
        "bin", "sdk/python/quorumdb", "sdk/typescript", "infra/observability", "scripts", "docs/adr", "artifacts"
    ):
        (dist / sub).mkdir(parents=True, exist_ok=True)

    for b in ("quorum", "quorum-bench", "quorum-server", "quorum-gateway", "quorum-sim"):
        shutil.copy2(ROOT / "target/release" / b, dist / "bin" / b)
    shutil.copy2(ROOT / "sdk/python/quorumdb/__init__.py", dist / "sdk/python/quorumdb/__init__.py")
    shutil.copy2(ROOT / "sdk/python/quorumdb/py.typed", dist / "sdk/python/quorumdb/py.typed")
    shutil.copy2(ROOT / "sdk/python/pyproject.toml", dist / "sdk/python/pyproject.toml")
    shutil.copy2(ROOT / "sdk/python/README.md", dist / "sdk/python/README.md")
    shutil.copy2(ROOT / "sdk/typescript/package.json", dist / "sdk/typescript/package.json")
    shutil.copy2(ROOT / "sdk/typescript/README.md", dist / "sdk/typescript/README.md")
    if (ROOT / "sdk/typescript/dist").exists():
        shutil.copytree(ROOT / "sdk/typescript/dist", dist / "sdk/typescript/dist", dirs_exist_ok=True)
    for f in ("Dockerfile", "docker-compose.yml", "docker-compose.dev.yml", "docker-compose.developer-edition.yml", ".env.example"):
        shutil.copy2(ROOT / "infra" / f, dist / "infra" / f)
    for p in (ROOT / "infra/observability").glob("*"):
        if p.is_file():
            shutil.copy2(p, dist / "infra/observability" / p.name)
    for f in ("gen_dev_certs.py", "serve_ui.py", "dev_edition.py"):
        shutil.copy2(ROOT / "scripts" / f, dist / "scripts" / f)
    if (ROOT / "studio").exists():
        shutil.copytree(ROOT / "studio", dist / "studio", dirs_exist_ok=True)
    if (ROOT / "web").exists():
        shutil.copytree(ROOT / "web", dist / "web", dirs_exist_ok=True)
    for f in ("README.md", "LICENSE", "CHANGELOG.md"):
        if (ROOT / f).exists():
            shutil.copy2(ROOT / f, dist / f)
    for p in (ROOT / "docs").glob("*.md"):
        shutil.copy2(p, dist / "docs" / p.name)
    if (ROOT / "docs/openapi.yaml").exists():
        shutil.copy2(ROOT / "docs/openapi.yaml", dist / "docs/openapi.yaml")
    for p in (ROOT / "docs/adr").glob("*.md"):
        shutil.copy2(p, dist / "docs/adr" / p.name)
    for sub in (
        "manifests", "persistence", "consensus", "snapshots",
        "security", "benchmarks", "fault_campaigns", "correctness", "deployment",
    ):
        src_d = ROOT / "artifacts" / sub
        dst_d = dist / "artifacts" / sub
        dst_d.mkdir(parents=True, exist_ok=True)
        for p in src_d.glob("*.json"):
            shutil.copy2(p, dst_d / p.name)

    tar_path = ROOT / "artifacts/quorumdb-v0.3.0-developer-edition-linux-x86_64.tar.gz"
    sha_path = ROOT / "artifacts/quorumdb-v0.3.0-developer-edition-linux-x86_64.tar.gz.sha256"
    with tarfile.open(tar_path, "w:gz") as tf:
        for path in sorted(dist.rglob("*")):
            rel = path.relative_to(dist)
            ti = tf.gettarinfo(path, arcname=str(rel))
            ti.mtime = 0
            ti.uid = 0
            ti.gid = 0
            ti.uname = ""
            ti.gname = ""
            if path.is_file():
                with path.open("rb") as pf:
                    tf.addfile(ti, pf)
            else:
                tf.addfile(ti)

    archive_sha = sha256_file(tar_path)
    sha_path.write_text(f"{archive_sha}  {tar_path.name}\n", encoding="utf-8")
    shutil.rmtree(dist, ignore_errors=True)

    release_summary = {
        "schema": "quorumdb.v030.release_verification",
        "generated_at": utc_now(),
        "meta": meta,
        "archive": str(tar_path.relative_to(ROOT)),
        "archive_sha256": archive_sha,
        "archive_bytes": tar_path.stat().st_size,
        "all_steps_passed": len(failed_steps) == 0,
        "failed_steps": failed_steps,
        "steps": [
            {k: v for k, v in s.items() if k != "output_tail"}
            for s in all_steps
        ],
    }
    (ROOT / "artifacts/release/v030_verification.json").write_text(json.dumps(release_summary, indent=2) + "\n")
    print(json.dumps(release_summary, indent=2))
    return 0 if not failed_steps else 1


if __name__ == "__main__":
    raise SystemExit(main())
