#!/usr/bin/env bash
set -euo pipefail

BIN="./target/release/quorum-bench"
if [[ ! -x "$BIN" ]]; then
  cargo build --release --workspace --locked
fi

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

mkdir -p artifacts/bench_runs

run_cell() {
  local name="$1"
  local records="$2"
  local ops="$3"
  local val_bytes="$4"
  local mix="$5"
  local dist="$6"
  "$BIN" bench \
    --work-dir "$WORK/$name" \
    --records "$records" \
    --ops "$ops" \
    --val-bytes "$val_bytes" \
    --mix "$mix" \
    --dist "$dist" \
    --reps 3 \
    --seed 42 \
    --report "artifacts/bench_runs/${name}.json" >/dev/null
}

run_cell "10k_write_only_128b"  10000 10000 128  write-only uniform
run_cell "10k_read_only_128b"   10000 10000 128  read-only  uniform
run_cell "10k_rw80_20_skew_128b" 10000 10000 128 rw80-20    skewed
run_cell "10k_rw50_50_unif_128b" 10000 10000 128 rw50-50    uniform
run_cell "10k_rw50_50_unif_1k"  10000 10000 1024 rw50-50    uniform
run_cell "100k_rw80_20_skew_128b" 100000 100000 128 rw80-20  skewed
run_cell "100k_rw50_50_unif_128b" 100000 100000 128 rw50-50  uniform

python3 - <<'PY'
import csv, json, platform, subprocess
from pathlib import Path
from statistics import median

runs_dir = Path("artifacts/bench_runs")
rows = []
cells = []
for p in sorted(runs_dir.glob("*.json")):
    d = json.loads(p.read_text())
    reps = d["repetitions"]
    cells.append({"cell": p.stem, **d})
    rows.append({
        "cell": p.stem,
        "records": d["config"]["records"],
        "ops": d["config"]["ops"],
        "val_bytes": d["config"]["val_bytes"],
        "mix": d["config"]["mix"],
        "dist": d["config"]["dist"],
        "cold_ops_per_sec": round(reps[0]["ops_per_sec"], 2),
        "median_ops_per_sec": round(median(r["ops_per_sec"] for r in reps), 2),
        "median_p50_us": median(r["p50_us"] for r in reps),
        "median_p95_us": median(r["p95_us"] for r in reps),
        "median_p99_us": median(r["p99_us"] for r in reps),
        "median_storage_amp": round(median(r["storage_amplification"] for r in reps), 3),
        "median_disk_bytes": int(median(r["disk_bytes"] for r in reps)),
        "max_rss_kib": max((r["peak_rss_kib"] or 0) for r in reps),
    })

csv_path = Path("artifacts/m5_benchmark_summary.csv")
with csv_path.open("w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
    w.writeheader()
    w.writerows(rows)

env = {
    "os": platform.platform(),
    "machine": platform.machine(),
    "rustc": subprocess.check_output(["rustc", "-V"], text=True).strip(),
    "cpu": next((l.split(":",1)[1].strip() for l in Path("/proc/cpuinfo").read_text().splitlines() if l.startswith("model name")), "unknown"),
    "mem_total": next((l.split(":",1)[1].strip() for l in Path("/proc/meminfo").read_text().splitlines() if l.startswith("MemTotal")), "unknown"),
    "fs_mount": subprocess.check_output(["df", "-T", "."], text=True).splitlines()[1],
    "rocksdb_baseline": "not_installed_missing_baseline",
}
Path("artifacts/m5_benchmark_matrix.json").write_text(json.dumps({"environment": env, "cells": cells}, indent=2) + "\n")
print("Wrote", csv_path, "and artifacts/m5_benchmark_matrix.json")
PY
