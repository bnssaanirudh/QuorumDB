# Benchmark Methodology & Fairness Controls (`Track I`)

All v0.3.0 benchmarks are executed automatically by `scripts/run_v030_campaigns.py`, invoking compiled release binaries (`target/release/quorum-bench`, `target/release/quorum-server`, `target/rocksdb_baseline`, `/opt/etcd/etcd`) on Ubuntu WSL2 Linux (`ext4`).

## Audit of Prior v0.2.0 Limitations & Fixes Applied in v0.3.0

1. **In-Loop Oracle Bias Removed (`quorum-bench`):** Prior `run_bench` inserted/looked up values inside a `BTreeMap` oracle inside the per-op timing window. In v0.3.0, `--verify` defaults to `false` during latency/throughput runs, and deterministic value generation runs before `op_t0` in both `quorum-bench` and `benchmarks/rocksdb_baseline.cpp`.
2. **Untimed Warm-Up & Extended Percentiles Added:** Added `--warmup-ops 500`, `p99_9_us`, `/proc/self/io` `write_bytes`, `/proc/self/stat` CPU ticks, `sequential-writes`, `range-scan` (32-key span), and `zipfian` key skew.
3. **Matched Cluster Election Timings & Connection Pooling (`vs etcd 3.7.4`):** Adjusted etcd flags to `--heartbeat-interval 60 --election-timeout 300` (satisfying etcd's $5\times$ heartbeat invariant while matching QuorumDB's `220..340 ms` election timeout range) and replaced per-request `urllib.request.urlopen` calls with pooled HTTP/1.1 keep-alive connections (`http.client.HTTPConnection`) across `c = 1, 4, 16, 32` concurrent workers.

## Remaining Structural & Protocol Differences

- **Storage Engine Architecture:** QuorumDB always calls `sync_all()` per WAL write without cross-thread write-batch group commit; RocksDB 9.11.2 (`sync=true`) uses C++17 SkipList memtable, Bloom filters, LRU block cache, and block compression.
- **Linux `/proc/self/io` `write_bytes` Observation:** Inside short 10k-op WSL2 `ext4` cells, kernel asynchronous page-flusher `write_bytes` read `0` during the sub-second window (`wa_os = 0.00` recorded honestly), whereas RocksDB's compressed SSTable size vs QuorumDB's uncompressed SSTable footprint captures true on-disk storage amplification directly.
- **Replicated Wire Protocol (`vs etcd`):** QuorumDB uses length-prefixed framed TCP+JSON over cached leader sockets (`QuorumClient`); `etcd` uses its HTTP/1.1 JSON v3 REST gateway (`/v3/kv/put`, `/v3/kv/range`, `/v3/kv/txn`), which adds base64+HTTP serialization compared to etcd's native Go gRPC client. Transport differences should not be misattributed solely to Raft state-machine speed.
- **Virtual Disk Environment:** Results originate from WSL2 `Linux 6.6.87.2` on `13th Gen Intel Core i5-1335U` (`ext4` on VHDX), not bare-metal NVMe.
