# QuorumDB Engineering Release & Evaluation Report (`v0.2.0`)

**Platform:** WSL2 Ubuntu (`Linux 6.6.87.2-microsoft-standard-WSL2 x86_64`), `ext4`, Rust `1.100.1` (`--locked`), `gcc/g++ 15.2.0`, `RocksDB 9.11.2`, `etcd 3.7.4`.  
**Disclaimer:** Portfolio-grade research and systems implementation; **not** certified for production financial workloads. WSL2 `ext4` virtual-disk `sync_all()` batches through the host VHDX cache, so throughput numbers reflect WSL2 behavior rather than bare-metal enterprise SSDs.

---

## 1. Gate Status Summary

| Gate | Scope | Status | Primary Evidence |
|---|---|---|---|
| `M0`–`M3` / `Q1` | Single-node WAL, `BTreeMap` memtable, SSTables, `MANIFEST`, compaction, `1,000` seeded histories, `110` subprocess `SIGKILL`s | **Pass** | `artifacts/m3_crash_lab_report.json` |
| `M4` | `quorum` CLI (`hex`/`base64`/`--json`), `1,000` SEC EDGAR records, `80k` + `1M` Twitter cache-trace replay | **Pass** | `artifacts/m4_sec_ingestion_report.json`, `artifacts/m4_twitter_replay_1m_report.json` |
| `M5` / `Q5` | Matched local benchmark vs. `RocksDB 9.11.2` (`sync=true`) & 3-node replicated benchmark vs. `etcd 3.7.4` | **Pass** | `artifacts/v2_local_vs_rocksdb.json`, `artifacts/v2_replicated_vs_etcd.json` |
| `Q2`–`Q3` | 3-node Raft, `ReadIndex` barrier, atomic `Batch` + `RequestId` table, `quorum-server`, Python SDK, live SEC failover + snapshot restore | **Pass** | `artifacts/v2_live_demo_report.json` |
| `Q4` | Deterministic simulator, `LedgerOracle`, trace minimizer, `30`-seed equal-budget mutant campaign (`Eq. 1.1` vs. Random vs. Coverage) | **Pass (Null Result Reported)** | `artifacts/p4_fault_discovery_30seeds.json` |
| Remote CI | GitHub Actions execution | **Unverified** | `.github/workflows/ci.yml` ready; no remote push performed |

---

## 2. Measured Baselines

### Local Storage: QuorumDB vs. RocksDB 9.11.2 (`sync=true`, WSL2 `ext4`)

| Workload | QuorumDB (median ops/s) | RocksDB 9.11.2 (ops/s) | QuorumDB p50/p95 (us) | RocksDB p50/p95 (us) | Disk: QuorumDB / RocksDB |
|---|---:|---:|---:|---:|---|
| `10k_write_only_128b` | 716,256 | 149,094 | 1 / 1 | 3 / 4 | 1.04 MB / 0.23 MB |
| `10k_read_only_128b` | 259,145 | 702,381 | 3 / 5 | 1 / 2 | 1.65 MB / 0.28 MB |
| `10k_rw80_20_skew_128b` | 332,536 | 173,297 | 3 / 5 | 2 / 6 | 1.89 MB / 0.33 MB |
| `10k_rw50_50_unif_128b` | 333,874 | 153,483 | 1 / 6 | 3 / 7 | 2.30 MB / 0.41 MB |
| `10k_rw50_50_unif_1k` | 321,331 | 176,246 | 2 / 4 | 4 / 6 | 14.95 MB / 1.88 MB |
| `100k_rw80_20_skew_128b` | 186,125 | 335,400 | 5 / 9 | 2 / 4 | 18.84 MB / 2.97 MB |
| `100k_rw50_50_unif_128b` | 198,125 | 265,658 | 2 / 10 | 3 / 5 | 22.94 MB / 3.74 MB |

RocksDB achieves higher steady-state 100k and read-only throughput and ~6x smaller disk footprint (compression + C++ block cache), whereas QuorumDB achieves fast small-batch WAL writes while remaining an educational, minimal-dependency safe Rust implementation.

### Replicated 3-Node Cluster: QuorumDB vs. `etcd 3.7.4`

- **QuorumDB (`quorum-server` persistent TCP keep-alive + `PeerPool`):** `729.17` writes/s (`p50=1.375 ms`, `p95=2.031 ms`), `2,548.19` linearizable reads/s (`p50=0.388 ms`, `p95=0.53 ms`), **failover + commit = `311.89 ms`**.
- **`etcd 3.7.4` (HTTP v3 gateway, `--election-timeout 500`):** `853.6` writes/s (`p50=1.064 ms`, `p95=1.679 ms`), `1,086.8` linearizable reads/s (`p50=0.883 ms`, `p95=1.161 ms`), **failover + commit = `3,012.74 ms`**.
- **Mandatory SEC EDGAR Live Cluster Demo:** `200` SEC EDGAR records imported, initial election `274.87 ms`, leader-kill re-election `316.17 ms`, ambiguous `RequestId` resolution `317.08 ms` (`Committed { applied_sequence: 11 }`), cross-cluster snapshot digest `bc9b9eb7:212` (`snapshot_restore_match: true`, `201` keys verified).

---

## 3. Fault-Discovery Campaign (`30` Seeds × `8,400` Events/Run)

- `random`: `5/6` mutant families (`66` dev, `15` held-out detections, median `1,540` events).
- `coverage_guided`: `5/6` mutant families (`61` dev, `13` held-out detections, median `2,100` events).
- `semantic_obligation_eq1_1`: `5/6` mutant families (`61` dev, `14` held-out detections, median `2,520` events).

**Honest Negative / Null Result:** Under equal `8,400`-event budgets across `30` seeds, `semantic_obligation_eq1_1` did **not** outperform `random` or `coverage_guided`, and `CommitFromPreviousTermDirectly` was not triggered by any strategy (`0/30`). Per Section `1.19` of the specification, the deterministic simulator and independent oracle are retained as verified engineering artifacts without claiming heuristic superiority.
