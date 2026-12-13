# Benchmark Results & Analysis (v0.3.0)

Recorded from `artifacts/benchmarks/*.json` and `artifacts/correctness/sustained_reliability_v030.json` (`git_commit: bf2462c` pre-bump codebase + v0.3.0 benchmark binaries; Linux WSL2 `ext4`, `13th Gen Intel Core i5-1335U`, `rustc 1.100.1`, RocksDB `9.11.2`, `etcd 3.7.4`).

## 1. Single-Node Storage vs. RocksDB 9.11.2 (`sync=true` Matched, 3 Reps Median)

| Workload Cell | QuorumDB Ops/s | QDB p99 / p99.9 (µs) | QDB Disk (B) | RocksDB Ops/s | RDB p99 / p99.9 (µs) | RDB Disk (B) |
|---|---|---|---|---|---|---|
| `seq_write_10k_128b` | 877,721.8 | 1 / 7 | 1,727,701 | 393,189.0 | 4 / 16 | 295,696 |
| `rand_write_10k_128b` | 864,295.6 | 1 / 8 | 1,121,133 | 277,452.7 | 5 / 18 | 246,066 |
| `read_only_10k_128b` | 513,520.7 | 2 / 14 | 1,645,441 | **710,724.1** | 4 / 10 | 283,352 |
| `rw80_20_zipf_10k_128b` | 873,374.2 | 2 / 6 | 1,799,584 | 299,112.6 | 5 / 17 | 318,173 |
| `rw50_50_unif_10k_128b` | 650,655.9 | 2 / 9 | 2,379,518 | 334,615.2 | 5 / 17 | 426,663 |
| `rw50_50_unif_10k_1024b` | 557,404.6 | 2 / 9 | 15,497,772 | 233,392.5 | 7 / 21 | 1,949,891 |
| `range_scan_10k_128b` | 153,208.5 | 10 / 36 | 1,645,441 | 133,550.1 | 14 / 35 | 283,359 |
| `seq_write_100k_128b` | 836,588.6 | 1 / 7 | 16,534,505 | 390,024.5 | 3 / 14 | 2,530,693 |
| `rw80_20_zipf_100k_128b` | 824,398.9 | 3 / 9 | 17,722,808 | 376,013.9 | 6 / 18 | 2,764,923 |

**Key Trade-offs Observed:** RocksDB dominates pure cached point reads (`710.7k` vs `513.5k ops/s`) and achieves ~5.8×–7.9× smaller disk footprint via SSTable compression and compact block encoding. QuorumDB achieves lower `p99` write/mixed latency (`1–3 µs`) on uncompressed local WAL appends without C++ FFI layers.

## 2. Replicated 3-Node Cluster vs. `etcd 3.7.4` (Matched 300ms Election Timeout & Pooled Connections)

| Workload | Clients | QuorumDB Ops/s (p50 / p99 ms) | etcd Ops/s (p50 / p99 ms) | Failover Recovery (QDB vs etcd) |
|---|---|---|---|---|
| `write_only` (128B) | 1 / 4 / 16 / 32 | 2,795 / **4,398** / 2,576 / 1,855 (0.82 / 1.31 ms @ c=4) | 1,040 / 2,391 / 2,027 / 1,701 (1.44 / 2.77 ms @ c=4) | **316.55 ms** vs 1,509.18 ms |
| `read_only` (128B) | 1 / 4 / 16 / 32 | 3,398 / **4,755** / 3,921 / 3,383 (0.76 / 1.33 ms @ c=4) | 1,456 / 2,990 / 2,643 / 2,162 (1.20 / 2.54 ms @ c=4) | **312.91 ms** vs 1,508.02 ms |
| `rw80_20` (128B) | 1 / 4 / 16 / 32 | 3,697 / **4,035** / 3,067 / 2,846 | 1,366 / 2,505 / 2,273 / 1,918 | **307.64 ms** vs 1,510.40 ms |
| `rw50_50` (1024B) | 1 / 4 / 16 / 32 | 2,809 / **3,035** / 2,848 / 1,983 | 1,171 / 2,536 / 2,175 / 1,779 | **315.28 ms** vs 1,509.81 ms |
| `batch5` (128B) | 1 / 4 / 16 / 32 | 1,643 / **3,073** / 2,395 / 1,992 | 1,048 / 2,486 / 2,090 / 1,675 | **310.85 ms** vs 1,510.05 ms |
| **mTLS + RBAC (`rw50_50` 128B)** | 1 / 16 | 2,133 (p50 0.39 ms) / 2,457 (p50 4.61 ms) | N/A | **318.56 ms** (`2,493 ops/s` post-failover) |

## 3. Real Datasets & Sustained Multi-Failover Reliability (`I05`, `I06`)

- **SEC EDGAR (`sec_edgar_v030.json`):** `1,000` real filing records + `18` namespace ops ingested in `4.30 ms`, `1,007` live keys, `oracle_match = true`, `disk_bytes = 336,962`.
- **Twitter Trace `twitter_trace_100k.jsonl` (`twitter_100k_v030.json`):** `80,000` ops replayed (`61,874` gets, `18,126` puts) in `0.2096 s` (`381,703.04 ops/s`, `oracle_match = true`).
- **Twitter Trace `twitter_trace_1m.jsonl` (`twitter_1m_v030.json`):** `1,000,000` ops replayed (`994,331` gets, `5,669` puts) in `0.5079 s` (`1,968,919.28 ops/s`, `oracle_match = true`).
- **20s Sustained Fault & Compaction Run (`sustained_reliability_v030.json`):** `9,224` acknowledged replicated writes across 6 workers during 2 live leader kills (`node 1` @ 5.11s, `node 2` @ 13.26s) + 2 node restarts; `0` failed/ambiguous client outcomes, `0` missing keys across all `240` keys, `request_id_resolution_survived_compaction = true`, `max_compactions_observed = 233`, `max_snapshot_installs_observed = 2`, `max_retained_raft_log_bytes = 13,012` bytes, `max_node_rss_kib = 9,412` KiB.
