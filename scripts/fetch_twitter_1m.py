#!/usr/bin/env python3
"""Stream 1,000,000+ real production-derived Twitter cache trace requests (Sec. 1.2 / Sec. 6)."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import urllib.request

URLS = [
    "https://raw.githubusercontent.com/twitter/cache-trace/master/samples/2020Mar/cluster001",
    "https://raw.githubusercontent.com/twitter/cache-trace/master/samples/2020Mar/cluster002",
    "https://raw.githubusercontent.com/twitter/cache-trace/master/samples/2020Mar/cluster026",
]
MAX_KEY_BYTES = 4096
MAX_VALUE_BYTES = 1024 * 1024


def main() -> int:
    parser = argparse.ArgumentParser(description="Stream 1M+ Twitter cache trace requests")
    parser.add_argument("--target-lines", type=int, default=1_000_000)
    parser.add_argument("--out-jsonl", default="data/processed/twitter_trace_1m.jsonl")
    parser.add_argument("--manifest", default="artifacts/twitter_trace_1m_provenance.json")
    args = parser.parse_args()

    out_jsonl = Path(args.out_jsonl)
    out_jsonl.parent.mkdir(parents=True, exist_ok=True)
    manifest_path = Path(args.manifest)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)

    total_lines = 0
    op_counts: Counter[str] = Counter()
    mapped_counts: Counter[str] = Counter()
    skipped: Counter[str] = Counter()
    ttl_ignored = 0
    segments = []

    with out_jsonl.open("w", encoding="utf-8") as mapped_out:
        for url in URLS:
            if total_lines >= args.target_lines:
                break
            seg_hasher = hashlib.sha256()
            seg_bytes = 0
            seg_lines = 0
            with urllib.request.urlopen(url, timeout=60) as resp:
                for raw_line in resp:
                    if total_lines >= args.target_lines:
                        break
                    total_lines += 1
                    seg_lines += 1
                    seg_bytes += len(raw_line)
                    seg_hasher.update(raw_line)

                    parts = raw_line.decode("utf-8", errors="replace").rstrip("\r\n").split(",")
                    if len(parts) != 7:
                        skipped["malformed_row"] += 1
                        continue
                    ts_s, key_str, _ksize_s, vsize_s, _cid, op_raw, ttl_s = parts
                    op_counts[op_raw] += 1
                    try:
                        ts = int(ts_s)
                        vsize = int(vsize_s)
                        ttl = int(ttl_s)
                    except ValueError:
                        skipped["non_integer_field"] += 1
                        continue
                    if ttl > 0:
                        ttl_ignored += 1
                    kb = key_str.encode("utf-8")
                    if not (1 <= len(kb) <= MAX_KEY_BYTES):
                        skipped["key_out_of_bounds"] += 1
                        continue
                    if op_raw in {"get", "gets"}:
                        mapped_op, cv = "get", 0
                    elif op_raw in {"set", "add", "replace", "cas"}:
                        mapped_op, cv = "put", max(0, min(vsize, MAX_VALUE_BYTES))
                    elif op_raw == "delete":
                        mapped_op, cv = "delete", 0
                    else:
                        skipped[f"unsupported_op:{op_raw}"] += 1
                        continue
                    mapped_counts[mapped_op] += 1
                    mapped_out.write(
                        json.dumps(
                            {
                                "ts": ts,
                                "op": mapped_op,
                                "orig_op": op_raw,
                                "key": key_str,
                                "value_bytes": cv,
                                "ttl_ignored": ttl,
                            },
                            separators=(",", ":"),
                        )
                        + "\n"
                    )
            segments.append({
                "source_url": url,
                "lines_streamed": seg_lines,
                "streamed_bytes": seg_bytes,
                "streamed_sha256": seg_hasher.hexdigest(),
            })

    manifest = {
        "dataset": "twitter_cache_trace_2020Mar_1m_sample",
        "license": "CC-BY-4.0 (per github.com/twitter/cache-trace)",
        "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_lines_streamed": total_lines,
        "raw_op_counts": dict(op_counts),
        "mapped_op_counts": dict(mapped_counts),
        "skipped_counts": dict(skipped),
        "ttl_nonzero_ignored_count": ttl_ignored,
        "segments": segments,
        "caveat": "Values for put operations use deterministic synthetic pattern bytes; TTLs ignored.",
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Streamed {total_lines} lines -> {dict(mapped_counts)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
