#!/usr/bin/env python3
"""Fetch real SEC EDGAR public company submission metadata (Section 6 / Gate M4).

Enforces SEC fair-access policy:
- Explicit identifying User-Agent header
- >= 1.1s rate-limit delay between API requests
- Bounded response size (<= 16 MiB per company JSON)
- Caches raw JSON in data/raw/sec/ (gitignored) and writes canonical JSONL
  records + provenance manifest with SHA-256 hashes.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import time
import urllib.request

DEFAULT_CIKS = [
    "0000320193",  # Apple Inc.
    "0000789019",  # Microsoft Corp.
    "0001652044",  # Alphabet Inc.
    "0001018724",  # Amazon.com Inc.
    "0001045810",  # NVIDIA Corp.
]
MAX_RESPONSE_BYTES = 16 * 1024 * 1024


def fetch_company_json(cik: str, user_agent: str, raw_dir: Path) -> tuple[dict, str, str]:
    url = f"https://data.sec.gov/submissions/CIK{cik}.json"
    cache_path = raw_dir / f"CIK{cik}.json"
    if cache_path.exists():
        raw_bytes = cache_path.read_bytes()
    else:
        req = urllib.request.Request(url, headers={"User-Agent": user_agent, "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw_bytes = resp.read(MAX_RESPONSE_BYTES + 1)
            if len(raw_bytes) > MAX_RESPONSE_BYTES:
                raise RuntimeError(f"SEC response for {cik} exceeded {MAX_RESPONSE_BYTES} bytes")
        cache_path.write_bytes(raw_bytes)
        time.sleep(1.1)  # SEC fair-access rate limit (< 1 req/s)

    sha256 = hashlib.sha256(raw_bytes).hexdigest()
    return json.loads(raw_bytes.decode("utf-8")), sha256, url


def main() -> int:
    parser = argparse.ArgumentParser(description="Acquire bounded SEC EDGAR filing metadata")
    parser.add_argument("--user-agent", default="QuorumDB-Phase1-Research/0.1.0 (anirudh@vit.ac.in)")
    parser.add_argument("--max-records", type=int, default=1000)
    parser.add_argument("--per-company", type=int, default=200)
    parser.add_argument("--out-jsonl", default="data/processed/sec_records.jsonl")
    parser.add_argument("--manifest", default="artifacts/sec_provenance_manifest.json")
    args = parser.parse_args()

    raw_dir = Path("data/raw/sec")
    raw_dir.mkdir(parents=True, exist_ok=True)
    out_jsonl = Path(args.out_jsonl)
    out_jsonl.parent.mkdir(parents=True, exist_ok=True)
    manifest_path = Path(args.manifest)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)

    sources = []
    records = []
    seen_keys: set[str] = set()

    for cik in DEFAULT_CIKS:
        if len(records) >= args.max_records:
            break
        data, raw_sha, url = fetch_company_json(cik, args.user_agent, raw_dir)
        company_name = data.get("name", "")
        recent = data.get("filings", {}).get("recent", {})
        accessions = recent.get("accessionNumber", [])
        forms = recent.get("form", [])
        filing_dates = recent.get("filingDate", [])
        primary_docs = recent.get("primaryDocument", [])

        count_for_cik = 0
        for idx, acc in enumerate(accessions):
            if count_for_cik >= args.per_company or len(records) >= args.max_records:
                break
            key = f"sec:{cik}:{acc}"
            if key in seen_keys:
                continue
            seen_keys.add(key)

            acc_nodash = acc.replace("-", "")
            primary_doc = primary_docs[idx] if idx < len(primary_docs) else ""
            doc_url = (
                f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc_nodash}/{primary_doc}"
                if primary_doc
                else url
            )
            value_obj = {
                "cik": cik,
                "company_name": company_name,
                "accession": acc,
                "form": forms[idx] if idx < len(forms) else "",
                "filing_date": filing_dates[idx] if idx < len(filing_dates) else "",
                "primary_document": primary_doc,
                "source_url": doc_url,
            }
            records.append({"key": key, "value": json.dumps(value_obj, separators=(",", ":"), sort_keys=True)})
            count_for_cik += 1

        sources.append({
            "cik": cik,
            "company_name": company_name,
            "source_url": url,
            "raw_sha256": raw_sha,
            "records_extracted": count_for_cik,
        })

    jsonl_bytes = ("\n".join(json.dumps(r, separators=(",", ":")) for r in records) + "\n").encode("utf-8")
    out_jsonl.write_bytes(jsonl_bytes)
    derived_sha = hashlib.sha256(jsonl_bytes).hexdigest()

    manifest = {
        "dataset": "sec_edgar_submissions_recent",
        "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
        "fair_access_rate_limit_sec": 1.1,
        "mapping_version": "1.0",
        "schema": "key=sec:<CIK>:<accession>, value=canonical JSON(cik,company_name,accession,form,filing_date,primary_document,source_url)",
        "total_records": len(records),
        "derived_jsonl": str(out_jsonl),
        "derived_sha256": derived_sha,
        "caveat": "Public filing metadata only; not financial transactions.",
        "sources": sources,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {len(records)} SEC EDGAR records -> {out_jsonl} (sha256={derived_sha})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
