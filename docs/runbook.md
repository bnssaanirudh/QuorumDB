# QuorumDB Phase 1 Runbook

## 1. CLI Quickstart & Binary Encodings

```sh
./target/release/quorum --db ./demo-db init
./target/release/quorum --db ./demo-db put example hello
./target/release/quorum --db ./demo-db get example
./target/release/quorum --db ./demo-db --encoding hex put 00ff deadbeef
./target/release/quorum --db ./demo-db --encoding hex get 00ff
./target/release/quorum --db ./demo-db --encoding base64 put YmluS2V5 YmluVmFs
./target/release/quorum --db ./demo-db flush
./target/release/quorum --db ./demo-db compact
./target/release/quorum --db ./demo-db verify
./target/release/quorum --db ./demo-db stats --json
```

### Exit Codes
- `0`: Success
- `2`: Invalid input / key or value bounds exceeded / malformed hex or base64
- `3`: Database directory locked (`BusyLock`)
- `4`: Storage corruption or unsupported disk format version
- `5`: I/O failure or poisoned engine handle (reopen to recover)

## 2. Real-Data Acquisition & Verification (`M4`)

```sh
python3 scripts/fetch_sec_edgar.py --max-records 1000 --per-company 200
./target/release/quorum-bench ingest-sec \
  --input data/processed/sec_records.jsonl \
  --db /tmp/quorum-sec-db \
  --report artifacts/m4_sec_ingestion_report.json

python3 scripts/fetch_twitter_trace.py --max-lines 100000
./target/release/quorum-bench replay-trace \
  --input data/processed/twitter_trace_100k.jsonl \
  --db /tmp/quorum-tw-db \
  --limit 80000 \
  --report artifacts/m4_twitter_replay_report.json
```

## 3. Automated Demo & Benchmark Matrix (`M5`)

```sh
bash scripts/run_demo.sh
bash scripts/run_bench_matrix.sh
```
