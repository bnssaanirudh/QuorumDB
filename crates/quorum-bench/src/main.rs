#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

use clap::{Parser, Subcommand, ValueEnum};
use quorum_core::{Engine, EngineOptions};
use serde::{Deserialize, Serialize};

#[derive(Debug, Parser)]
#[command(
    name = "quorum-bench",
    version,
    about = "QuorumDB Phase 1 real-data replay and benchmark harness"
)]
struct BenchCli {
    #[command(subcommand)]
    command: BenchCommand,
}

#[derive(Debug, Subcommand)]
enum BenchCommand {
    /// M4: Ingest real SEC EDGAR JSONL records, test demo namespace updates/deletes, reopen, and verify against oracle.
    IngestSec {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        db: PathBuf,
        #[arg(long)]
        report: PathBuf,
    },
    /// M4: Replay bounded production-derived Twitter cache trace JSONL and verify final state against oracle.
    ReplayTrace {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        db: PathBuf,
        #[arg(long, default_value_t = 10_000)]
        limit: usize,
        #[arg(long)]
        report: PathBuf,
    },
    /// M5 / Track I: Run benchmark matrix with p50/p95/p99/p99.9 latency, write-amp, CPU and disk stats.
    Bench {
        #[arg(long, default_value = "/tmp/quorum_bench_work")]
        work_dir: PathBuf,
        #[arg(long, default_value_t = 10_000)]
        records: usize,
        #[arg(long, default_value_t = 10_000)]
        ops: usize,
        #[arg(long, default_value_t = 500)]
        warmup_ops: usize,
        #[arg(long, default_value_t = 128)]
        val_bytes: usize,
        #[arg(long, value_enum, default_value_t = WorkloadMix::Rw50_50)]
        mix: WorkloadMix,
        #[arg(long, value_enum, default_value_t = KeyDist::Uniform)]
        dist: KeyDist,
        #[arg(long, default_value_t = false)]
        verify: bool,
        #[arg(long, default_value_t = 3)]
        reps: usize,
        #[arg(long, default_value_t = 42)]
        seed: u64,
        #[arg(long)]
        report: PathBuf,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
enum WorkloadMix {
    SequentialWrites,
    WriteOnly,
    ReadOnly,
    Rw80_20,
    Rw50_50,
    RangeScan,
}

#[derive(Debug, Clone, Copy, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
enum KeyDist {
    Uniform,
    Skewed,
    Zipfian,
}

#[derive(Debug, Deserialize)]
struct SecRecord {
    key: String,
    value: String,
}

#[derive(Debug, Deserialize)]
struct TraceRecord {
    op: String,
    key: String,
    value_bytes: usize,
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9E37_79B9_7F4A_7C15))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

fn sorted_digest_hex(map: &BTreeMap<Vec<u8>, Vec<u8>>) -> String {
    let mut crc = 0u32;
    let mut fnv: u64 = 0xcbf2_9ce4_8422_2325;
    for (k, v) in map {
        let klen = (k.len() as u32).to_le_bytes();
        let vlen = (v.len() as u32).to_le_bytes();
        for chunk in [&klen[..], k.as_slice(), &vlen[..], v.as_slice()] {
            crc = crc32c::crc32c_append(crc, chunk);
            for &b in chunk {
                fnv ^= u64::from(b);
                fnv = fnv.wrapping_mul(0x0100_0000_01b3);
            }
        }
    }
    format!("{fnv:016x}:{crc:08x}:{}", map.len())
}

fn dir_total_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(|e| e.ok())
        .filter_map(|e| e.metadata().ok())
        .filter(|m| m.is_file())
        .map(|m| m.len())
        .sum()
}

fn percentile_us(sorted_us: &[u64], pct: f64) -> u64 {
    if sorted_us.is_empty() {
        return 0;
    }
    let idx = ((pct / 100.0) * (sorted_us.len() as f64 - 1.0)).round() as usize;
    sorted_us[idx.min(sorted_us.len() - 1)]
}

fn peak_rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let num = rest.split_whitespace().next()?.parse::<u64>().ok()?;
            return Some(num);
        }
    }
    None
}

fn proc_io_write_bytes() -> Option<u64> {
    let txt = std::fs::read_to_string("/proc/self/io").ok()?;
    for line in txt.lines() {
        if let Some(rest) = line.strip_prefix("write_bytes:") {
            return rest.trim().parse::<u64>().ok();
        }
    }
    None
}

fn proc_cpu_ticks() -> Option<u64> {
    let txt = std::fs::read_to_string("/proc/self/stat").ok()?;
    let rparen = txt.rfind(')')?;
    let after = txt.get(rparen + 2..)?;
    let fields: Vec<&str> = after.split_whitespace().collect();
    // Fields after `(comm) state ...`: utime is index 11, stime is index 12 (0-based from field 3 = state).
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    Some(utime.saturating_add(stime))
}

fn sample_key_idx(dist: KeyDist, op_i: usize, records: usize, rng: &mut SplitMix64) -> usize {
    let n = records.max(1);
    match dist {
        KeyDist::Uniform => (rng.next_u64() as usize) % n,
        KeyDist::Skewed => {
            let hot_span = (n / 5).max(1);
            if (rng.next_u64() % 100) < 80 {
                (rng.next_u64() as usize) % hot_span
            } else {
                (rng.next_u64() as usize) % n
            }
        }
        KeyDist::Zipfian => {
            // Fast deterministic Zipf-like power skew (~theta 0.99) avoiding O(N) zeta rebuild.
            let u = ((rng.next_u64() >> 11) as f64) / ((1u64 << 53) as f64);
            let mapped = (((n as f64 + 1.0).powf(u)) - 1.0) as usize;
            let _ = op_i;
            mapped.min(n - 1)
        }
    }
}

fn deterministic_value(seed: usize, len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    for (i, b) in out.iter_mut().enumerate() {
        *b = ((seed.wrapping_add(i)) % 251) as u8;
    }
    out
}

fn run_ingest_sec(input: &Path, db_dir: &Path, report_path: &Path) -> Result<(), String> {
    if db_dir.exists() {
        std::fs::remove_dir_all(db_dir).map_err(|e| e.to_string())?;
    }
    let file = File::open(input).map_err(|e| e.to_string())?;
    let reader = BufReader::new(file);

    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let db = Engine::open(db_dir, EngineOptions::default()).map_err(|e| e.to_string())?;
    let t0 = Instant::now();
    let mut ingested = 0usize;
    let mut sample_keys: Vec<String> = Vec::new();

    for line_res in reader.lines() {
        let line = line_res.map_err(|e| e.to_string())?;
        if line.trim().is_empty() {
            continue;
        }
        let rec: SecRecord = serde_json::from_str(&line).map_err(|e| e.to_string())?;
        if sample_keys.len() < 5 {
            sample_keys.push(rec.key.clone());
        }
        db.put(rec.key.as_bytes(), rec.value.as_bytes())
            .map_err(|e| e.to_string())?;
        oracle.insert(rec.key.into_bytes(), rec.value.into_bytes());
        ingested += 1;
    }

    // Exercise demo namespace updates & deletes alongside real SEC records.
    for i in 0..10usize {
        let k = format!("demo:sec:item-{i:02}").into_bytes();
        let v = format!("initial-{i}").into_bytes();
        db.put(&k, &v).map_err(|e| e.to_string())?;
        oracle.insert(k, v);
    }
    db.flush().map_err(|e| e.to_string())?;
    for i in 0..5usize {
        let k = format!("demo:sec:item-{i:02}").into_bytes();
        let v = format!("updated-{i}").into_bytes();
        db.put(&k, &v).map_err(|e| e.to_string())?;
        oracle.insert(k, v);
    }
    for i in 5..8usize {
        let k = format!("demo:sec:item-{i:02}").into_bytes();
        db.delete(&k).map_err(|e| e.to_string())?;
        oracle.remove(&k);
    }
    db.close().map_err(|e| e.to_string())?;

    // Reopen and verify full sorted keyspace digest and point lookups against oracle.
    let reopened = Engine::open(db_dir, EngineOptions::default()).map_err(|e| e.to_string())?;
    for sk in &sample_keys {
        let got = reopened.get(sk.as_bytes()).map_err(|e| e.to_string())?;
        if got.as_ref() != oracle.get(sk.as_bytes()) {
            return Err(format!("SEC point lookup mismatch for key {sk}"));
        }
    }
    let actual_scan: BTreeMap<Vec<u8>, Vec<u8>> = reopened
        .scan(b"", None, oracle.len() + 100)
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|kv| (kv.key, kv.value))
        .collect();
    let expected_digest = sorted_digest_hex(&oracle);
    let actual_digest = sorted_digest_hex(&actual_scan);
    if expected_digest != actual_digest {
        return Err(format!(
            "SEC sorted digest mismatch: expected={expected_digest} actual={actual_digest}"
        ));
    }

    let verify = reopened.verify().map_err(|e| e.to_string())?;
    let stats = reopened.stats().map_err(|e| e.to_string())?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let disk_bytes = dir_total_bytes(db_dir);
    reopened.close().map_err(|e| e.to_string())?;

    let report = serde_json::json!({
        "gate": "M4",
        "task": "sec_edgar_ingestion",
        "records_ingested": ingested,
        "demo_namespace_ops": 18,
        "oracle_live_keys": oracle.len(),
        "expected_digest": expected_digest,
        "actual_digest": actual_digest,
        "oracle_match": expected_digest == actual_digest,
        "verify_ok": verify.ok,
        "elapsed_ms": elapsed_ms,
        "disk_bytes": disk_bytes,
        "stats": stats,
        "sample_keys": sample_keys,
    });
    if let Some(parent) = report_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    std::fs::write(report_path, serde_json::to_string_pretty(&report).unwrap())
        .map_err(|e| e.to_string())?;
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    Ok(())
}

fn run_replay_trace(
    input: &Path,
    db_dir: &Path,
    limit: usize,
    report_path: &Path,
) -> Result<(), String> {
    if db_dir.exists() {
        std::fs::remove_dir_all(db_dir).map_err(|e| e.to_string())?;
    }
    let file = File::open(input).map_err(|e| e.to_string())?;
    let reader = BufReader::new(file);

    let db = Engine::open(db_dir, EngineOptions::default()).map_err(|e| e.to_string())?;
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut lat_us: Vec<u64> = Vec::with_capacity(limit);
    let mut gets = 0usize;
    let mut get_hits = 0usize;
    let mut puts = 0usize;
    let mut deletes = 0usize;

    let t0 = Instant::now();
    for (idx, line_res) in reader.lines().enumerate() {
        if idx >= limit {
            break;
        }
        let line = line_res.map_err(|e| e.to_string())?;
        let rec: TraceRecord = serde_json::from_str(&line).map_err(|e| e.to_string())?;
        let op_t0 = Instant::now();
        match rec.op.as_str() {
            "get" => {
                let got = db.get(rec.key.as_bytes()).map_err(|e| e.to_string())?;
                if got.is_some() {
                    get_hits += 1;
                }
                if got.as_ref() != oracle.get(rec.key.as_bytes()) {
                    return Err(format!("trace replay get mismatch at op {idx}"));
                }
                gets += 1;
            }
            "put" => {
                let val = deterministic_value(idx, rec.value_bytes);
                db.put(rec.key.as_bytes(), &val)
                    .map_err(|e| e.to_string())?;
                oracle.insert(rec.key.into_bytes(), val);
                puts += 1;
            }
            "delete" => {
                db.delete(rec.key.as_bytes()).map_err(|e| e.to_string())?;
                oracle.remove(rec.key.as_bytes());
                deletes += 1;
            }
            other => return Err(format!("unexpected mapped trace op {other}")),
        }
        lat_us.push(op_t0.elapsed().as_micros() as u64);
    }

    db.flush().map_err(|e| e.to_string())?;
    db.close().map_err(|e| e.to_string())?;

    let reopened = Engine::open(db_dir, EngineOptions::default()).map_err(|e| e.to_string())?;
    let actual_scan: BTreeMap<Vec<u8>, Vec<u8>> = reopened
        .scan(b"", None, oracle.len() + 100)
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|kv| (kv.key, kv.value))
        .collect();
    let expected_digest = sorted_digest_hex(&oracle);
    let actual_digest = sorted_digest_hex(&actual_scan);
    if expected_digest != actual_digest {
        return Err(format!(
            "trace replay digest mismatch: expected={expected_digest} actual={actual_digest}"
        ));
    }

    let verify = reopened.verify().map_err(|e| e.to_string())?;
    let stats = reopened.stats().map_err(|e| e.to_string())?;
    let elapsed_s = t0.elapsed().as_secs_f64();
    let total_ops = gets + puts + deletes;
    lat_us.sort_unstable();
    let disk_bytes = dir_total_bytes(db_dir);
    reopened.close().map_err(|e| e.to_string())?;

    let report = serde_json::json!({
        "gate": "M4",
        "task": "twitter_cache_trace_replay",
        "ops_replayed": total_ops,
        "gets": gets,
        "get_hits": get_hits,
        "puts": puts,
        "deletes": deletes,
        "elapsed_sec": elapsed_s,
        "ops_per_sec": (total_ops as f64) / elapsed_s.max(1e-9),
        "p50_us": percentile_us(&lat_us, 50.0),
        "p95_us": percentile_us(&lat_us, 95.0),
        "p99_us": percentile_us(&lat_us, 99.0),
        "oracle_live_keys": oracle.len(),
        "expected_digest": expected_digest,
        "actual_digest": actual_digest,
        "oracle_match": expected_digest == actual_digest,
        "verify_ok": verify.ok,
        "disk_bytes": disk_bytes,
        "stats": stats,
        "caveat": "Values for put operations use deterministic synthetic pattern bytes matching trace value_size; TTLs ignored."
    });
    if let Some(parent) = report_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    std::fs::write(report_path, serde_json::to_string_pretty(&report).unwrap())
        .map_err(|e| e.to_string())?;
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_bench(
    work_dir: &Path,
    records: usize,
    ops: usize,
    warmup_ops: usize,
    val_bytes: usize,
    mix: WorkloadMix,
    dist: KeyDist,
    verify: bool,
    reps: usize,
    seed: u64,
    report_path: &Path,
) -> Result<(), String> {
    let mut rep_results = Vec::with_capacity(reps);

    for rep in 0..reps {
        let rep_dir = work_dir.join(format!("rep-{rep}"));
        if rep_dir.exists() {
            std::fs::remove_dir_all(&rep_dir).map_err(|e| e.to_string())?;
        }

        let db = Engine::open(&rep_dir, EngineOptions::default()).map_err(|e| e.to_string())?;
        let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut rng = SplitMix64::new(seed.wrapping_add(rep as u64));

        // Preload dataset for read / mixed / scan workloads.
        if !matches!(mix, WorkloadMix::WriteOnly | WorkloadMix::SequentialWrites) {
            for i in 0..records {
                let k = format!("k:{i:016}").into_bytes();
                let v = deterministic_value(i, val_bytes);
                db.put(&k, &v).map_err(|e| e.to_string())?;
                if verify {
                    oracle.insert(k, v);
                }
            }
            db.flush().map_err(|e| e.to_string())?;
        }

        // Untimed warm-up operations to stabilize caches / buffers.
        for w in 0..warmup_ops {
            let kidx = if matches!(mix, WorkloadMix::SequentialWrites) {
                w
            } else {
                sample_key_idx(dist, w, records, &mut rng)
            };
            let key = format!("w:{kidx:016}").into_bytes();
            let val = deterministic_value(w, val_bytes);
            if matches!(
                mix,
                WorkloadMix::SequentialWrites | WorkloadMix::WriteOnly | WorkloadMix::Rw50_50
            ) {
                db.put(&key, &val).map_err(|e| e.to_string())?;
            } else {
                let _ = db.get(&key).map_err(|e| e.to_string())?;
            }
        }

        let io_before = proc_io_write_bytes();
        let cpu_before = proc_cpu_ticks();
        let stats_before = db.stats().map_err(|e| e.to_string())?;
        let mut lat_us: Vec<u64> = Vec::with_capacity(ops);
        let t0 = Instant::now();
        let mut reads = 0usize;
        let mut writes = 0usize;
        let mut scans = 0usize;
        let mut logical_written_bytes = 0u64;

        for i in 0..ops {
            let key_idx = if matches!(mix, WorkloadMix::SequentialWrites) {
                i
            } else {
                sample_key_idx(dist, i, records, &mut rng)
            };
            let key = format!("k:{key_idx:016}").into_bytes();
            let op_kind = match mix {
                WorkloadMix::SequentialWrites | WorkloadMix::WriteOnly => 0u8,
                WorkloadMix::ReadOnly => 1u8,
                WorkloadMix::Rw80_20 => {
                    if (rng.next_u64() % 100) < 20 {
                        0u8
                    } else {
                        1u8
                    }
                }
                WorkloadMix::Rw50_50 => {
                    if (rng.next_u64() % 100) < 50 {
                        0u8
                    } else {
                        1u8
                    }
                }
                WorkloadMix::RangeScan => 2u8,
            };
            let val = if op_kind == 0 {
                deterministic_value(i, val_bytes)
            } else {
                Vec::new()
            };

            let op_t0 = Instant::now();
            match op_kind {
                0 => {
                    db.put(&key, &val).map_err(|e| e.to_string())?;
                    logical_written_bytes += (key.len() + val.len()) as u64;
                    writes += 1;
                }
                1 => {
                    let got = db.get(&key).map_err(|e| e.to_string())?;
                    reads += 1;
                    if verify && got.as_ref() != oracle.get(&key) {
                        return Err(format!("bench oracle mismatch on rep={rep} op={i}"));
                    }
                }
                _ => {
                    let _rows = db.scan(&key, None, 32).map_err(|e| e.to_string())?;
                    scans += 1;
                }
            }
            lat_us.push(op_t0.elapsed().as_micros() as u64);
            if verify && op_kind == 0 {
                oracle.insert(key, val);
            }
        }

        let elapsed_s = t0.elapsed().as_secs_f64();
        let cpu_after = proc_cpu_ticks();
        let io_after = proc_io_write_bytes();
        let stats_after_ops = db.stats().map_err(|e| e.to_string())?;
        let wal_delta = stats_after_ops
            .wal_bytes
            .saturating_sub(stats_before.wal_bytes);

        let flush_t0 = Instant::now();
        db.flush().map_err(|e| e.to_string())?;
        let flush_ms = flush_t0.elapsed().as_secs_f64() * 1000.0;

        let stats = db.stats().map_err(|e| e.to_string())?;
        let disk_bytes = dir_total_bytes(&rep_dir);
        let live_logical_bytes: u64 = if verify {
            oracle.iter().map(|(k, v)| (k.len() + v.len()) as u64).sum()
        } else {
            logical_written_bytes
        };
        let storage_amp = if live_logical_bytes > 0 {
            (disk_bytes as f64) / (live_logical_bytes as f64)
        } else {
            0.0
        };
        let os_written = match (io_before, io_after) {
            (Some(b), Some(a)) => Some(a.saturating_sub(b)),
            _ => None,
        };
        let write_amp_os = match (os_written, logical_written_bytes) {
            (Some(ow), lw) if lw > 0 => Some((ow as f64) / (lw as f64)),
            _ => None,
        };
        let write_amp_wal = if logical_written_bytes > 0 {
            Some(
                (wal_delta.max(stats.wal_bytes.saturating_sub(stats_before.wal_bytes)) as f64)
                    / (logical_written_bytes as f64),
            )
        } else {
            None
        };
        // Standard Linux USER_HZ = 100 ticks/sec => 10 ms per tick.
        let cpu_time_ms = match (cpu_before, cpu_after) {
            (Some(b), Some(a)) => Some(a.saturating_sub(b) * 10),
            _ => None,
        };
        let cpu_util_pct =
            cpu_time_ms.map(|c| ((c as f64) / (elapsed_s.max(1e-9) * 1000.0)) * 100.0);

        db.close().map_err(|e| e.to_string())?;
        let _ = std::fs::remove_dir_all(&rep_dir);

        lat_us.sort_unstable();
        rep_results.push(serde_json::json!({
            "rep": rep,
            "run_kind": if rep == 0 { "cold" } else { "warm" },
            "reads": reads,
            "writes": writes,
            "scans": scans,
            "elapsed_sec": elapsed_s,
            "ops_per_sec": (ops as f64) / elapsed_s.max(1e-9),
            "p50_us": percentile_us(&lat_us, 50.0),
            "p95_us": percentile_us(&lat_us, 95.0),
            "p99_us": percentile_us(&lat_us, 99.0),
            "p99_9_us": percentile_us(&lat_us, 99.9),
            "flush_ms": flush_ms,
            "disk_bytes": disk_bytes,
            "live_logical_bytes": live_logical_bytes,
            "logical_written_bytes": logical_written_bytes,
            "storage_amplification": storage_amp,
            "wal_bytes": stats.wal_bytes,
            "sstable_bytes": stats.sstable_bytes,
            "os_write_bytes": os_written,
            "write_amplification_os": write_amp_os,
            "write_amplification_wal": write_amp_wal,
            "cpu_time_ms": cpu_time_ms,
            "cpu_util_pct": cpu_util_pct,
            "peak_rss_kib": peak_rss_kib(),
        }));
    }

    let report = serde_json::json!({
        "gate": "TrackI_StorageBench",
        "config": {
            "records": records,
            "ops": ops,
            "warmup_ops": warmup_ops,
            "key_bytes": 18,
            "val_bytes": val_bytes,
            "mix": mix,
            "dist": dist,
            "sync_policy": "per_write_sync_all",
            "oracle_verified": verify,
            "reps": reps,
            "seed": seed,
        },
        "repetitions": rep_results,
    });
    if let Some(parent) = report_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    std::fs::write(report_path, serde_json::to_string_pretty(&report).unwrap())
        .map_err(|e| e.to_string())?;
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    Ok(())
}

fn main() -> ExitCode {
    let cli = BenchCli::parse();
    let res = match cli.command {
        BenchCommand::IngestSec { input, db, report } => run_ingest_sec(&input, &db, &report),
        BenchCommand::ReplayTrace {
            input,
            db,
            limit,
            report,
        } => run_replay_trace(&input, &db, limit, &report),
        BenchCommand::Bench {
            work_dir,
            records,
            ops,
            warmup_ops,
            val_bytes,
            mix,
            dist,
            verify,
            reps,
            seed,
            report,
        } => run_bench(
            &work_dir, records, ops, warmup_ops, val_bytes, mix, dist, verify, reps, seed, &report,
        ),
    };

    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
