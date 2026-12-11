# Benchmark Protocol (Gate M5)

- Execute release builds (`cargo build --release --workspace --locked`) with per-write `sync_all()` enabled.
- Record CPU model, RAM, OS, filesystem/mount, SSD/free disk, Rust version, commit SHA, seed, key/value size, warm-up, operation mix, and cold vs. warm runs.
- Report `p50`/`p95`/`p99` latency, ops/s, elapsed time, peak RSS, DB/WAL/SST bytes, and storage amplification (`on_disk_bytes / live_logical_bytes`).
- Compare against a separate RocksDB baseline adapter only if available; otherwise document the missing baseline and label the in-memory reference strictly for correctness.
