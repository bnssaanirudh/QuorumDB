#!/usr/bin/env python3
"""Stream a bounded slice of a real Twitter anonymized cache trace (Section 6 / Gate M4).

Streams the plain-text sample `samples/2020Mar/cluster026` from github.com/twitter/cache-trace
without downloading multi-GB archives. Distinguishes the streamed prefix SHA-256 from
full-archive hashes, maps supported ops (`get`/`gets` -> `get`, `set`/`add`/`replace`/`cas`
-> `put`, `delete` -> `delete`), counts unsupported/oversized ops, and labels generated
values explicitly as synthetic pattern bytes (since public traces omit values).
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import urllib.request

DEFAULT_URL = "https://raw.githubusercontent.com/twitter/cache-trace/master/samples/2020Mar/cluster026"
MAX_KEY_BYTES = 4096
MAX_VALUE_BYTES = 1024 * 1024


def main() -> int:
    parser = argparse.ArgumentParser(description="Stream bounded Twitter anonymized cache trace")
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--max-lines", type=int, default=100_000)
    parser.add_argument("--out-jsonl", default="data/processed/twitter_trace_100k.jsonl")
    parser.add_argument("--manifest", default="artifacts/twitter_trace_provenance.json")
    args = parser.parse_args()

    raw_dir = Path("data/raw/twitter")
    raw_dir.mkdir(parents=True, exist_ok=True)
    raw_prefix_path = raw_dir / f"cluster026_prefix_{args.max_lines}.csv"

    out_jsonl = Path(args.out_jsonl)
    out_jsonl.parent.mkdir(parents=True, exist_ok=True)
    manifest_path = Path(args.manifest)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)

    prefix_hasher = hashlib.sha256()
    raw_bytes_count = 0
    lines_read = 0
    op_counts: Counter[str] = Counter()
    mapped_counts: Counter[str] = Counter()
    skipped_reasons: Counter[str] = Counter()
    key_sizes: list[int] = []
    val_sizes: list[int] = []
    ttl_nonzero_count = 0
    first_ts = None
    last_ts = None

    with urllib.request.urlopen(args.url, timeout=30) as resp, \
         raw_prefix_path.open("wb") as raw_out, \
         out_jsonl.open("w", encoding="utf-8") as mapped_out:
        for raw_line in resp:
            if lines_read >= args.max_lines:
                break
            lines_read += 1
            raw_out.write(raw_line)
            prefix_hasher.update(raw_line)
            raw_bytes_count += len(raw_line)

            line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
            parts = line.split(",")
            if len(parts) != 7:
                skipped_reasons["malformed_row"] += 1
                continue

            ts_s, key_str, ksize_s, vsize_s, _client_id, op_raw, ttl_s = parts
            op_counts[op_raw] += 1
            try:
                ts = int(ts_s)
                ksize = int(ksize_s)
                vsize = int(vsize_s)
                ttl = int(ttl_s)
            except ValueError:
                skipped_reasons["non_integer_field"] += 1
                continue

            if first_ts is None:
                first_ts = ts
            last_ts = ts
            if ttl > 0:
                ttl_nonzero_count += 1

            key_bytes = key_str.encode("utf-8")
            if len(key_bytes) == 0 or len(key_bytes) > MAX_KEY_BYTES:
                skipped_reasons["key_out_of_bounds"] += 1
                continue

            if op_raw in {"get", "gets"}:
                mapped_op = "get"
                clamped_vsize = 0
            elif op_raw in {"set", "add", "replace", "cas"}:
                mapped_op = "put"
                clamped_vsize = max(0, min(vsize, MAX_VALUE_BYTES))
            elif op_raw == "delete":
                mapped_op = "delete"
                clamped_vsize = 0
            else:
                skipped_reasons[f"unsupported_op:{op_raw}"] += 1
                continue

            key_sizes.append(ksize)
            val_sizes.append(vsize)
            mapped_counts[mapped_op] += 1
            rec = {
                "ts": ts,
                "op": mapped_op,
                "orig_op": op_raw,
                "key": key_str,
                "value_bytes": clamped_vsize,
                "ttl_ignored": ttl,
            }
            mapped_out.write(json.dumps(rec, separators=(",", ":")) + "\n")

    prefix_sha256 = prefix_hasher.hexdigest()
    derived_sha256 = hashlib.sha256(out_jsonl.read_bytes()).hexdigest()

    manifest = {
        "dataset": "twitter_cache_trace_2020Mar_cluster026_prefix",
        "license": "CC-BY-4.0 (per github.com/twitter/cache-trace)",
        "source_url": args.url,
        "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
        "mapping_version": "1.0",
        "lines_streamed": lines_read,
        "streamed_prefix_bytes": raw_bytes_count,
        "streamed_prefix_sha256": prefix_sha256,
        "hash_scope": "streamed_prefix_only (NOT complete sample archive)",
        "derived_jsonl": str(out_jsonl),
        "derived_sha256": derived_sha256,
        "raw_op_counts": dict(op_counts),
        "mapped_op_counts": dict(mapped_counts),
        "skipped_counts": dict(skipped_reasons),
        "ttl_nonzero_ignored_count": ttl_nonzero_count,
        "timestamp_range_sec": [first_ts, last_ts],
        "key_size_min_max_bytes": [min(key_sizes) if key_sizes else 0, max(key_sizes) if key_sizes else 0],
        "value_size_min_max_bytes": [min(val_sizes) if val_sizes else 0, max(val_sizes) if val_sizes else 0],
        "value_generation_note": "Public Twitter cache traces omit actual value contents; replay generates deterministic synthetic pattern bytes matching clamped value_size.",
        "caveats": [
            "TTL expiration semantics are ignored (Phase 1 engine has no TTL eviction).",
            "Single-key cache trace operations only; not a transactional workload.",
        ],
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Streamed {lines_read} lines -> {mapped_counts} (prefix_sha256={prefix_sha256})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
