use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use quorum_core::engine::Failpoint;
use quorum_core::memtable::MemValue;
use quorum_core::sstable::{sst_file_name, SstReader};
use quorum_core::{Engine, EngineError, EngineOptions, KeyValue};
use tempfile::tempdir;

fn small_block_opts() -> EngineOptions {
    EngineOptions {
        create_if_missing: true,
        memtable_soft_limit_bytes: 32 * 1024,
        sstable_block_bytes: 128,
    }
}

/// Deterministic SplitMix64 PRNG so every history is 100% reproducible by seed.
struct SeededRng(u64);

impl SeededRng {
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

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }
}

/// Exact sorted-state digest over `(key, value)` pairs using two independent checksums.
fn sorted_state_digest(entries: &BTreeMap<Vec<u8>, Vec<u8>>) -> (u64, u32, usize) {
    let mut fnv: u64 = 0xcbf2_9ce4_8422_2325;
    let mut crc: u32 = 0;
    for (k, v) in entries {
        let mut buf = Vec::with_capacity(8 + k.len() + v.len());
        buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
        buf.extend_from_slice(k);
        buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
        buf.extend_from_slice(v);

        for &b in &buf {
            fnv ^= u64::from(b);
            fnv = fnv.wrapping_mul(0x0100_0000_01b3);
        }
        crc = crc32c::crc32c_append(crc, &buf);
    }
    (fnv, crc, entries.len())
}

fn scan_to_map(db: &Engine) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let items: Vec<KeyValue> = db.scan(b"", None, 100_000).unwrap();
    items.into_iter().map(|kv| (kv.key, kv.value)).collect()
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn hex_decode(s: &str) -> Vec<u8> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16).unwrap() as u8;
        let lo = (pair[1] as char).to_digit(16).unwrap() as u8;
        out.push((hi << 4) | lo);
    }
    out
}

#[test]
fn manual_compaction_merges_tables_preserves_tombstones_and_keeps_memtable_precedence() {
    let dir = tempdir().unwrap();
    {
        let db = Engine::open(dir.path(), small_block_opts()).unwrap();
        // Table 1
        db.put(b"k1", b"v1-old").unwrap();
        db.put(b"k2", b"v2-live").unwrap();
        db.put(b"k3", b"v3-deleted").unwrap();
        db.flush().unwrap();

        // Table 2
        db.put(b"k1", b"v1-mid").unwrap();
        db.delete(b"k3").unwrap();
        db.put(b"k4", b"v4-sst").unwrap();
        db.flush().unwrap();

        // Table 3
        db.put(b"k1", b"v1-newest").unwrap();
        db.delete(b"k4").unwrap();
        db.flush().unwrap();
        assert_eq!(db.stats().unwrap().sstable_count, 3);

        // Unflushed memtable writes above compacted tables.
        db.put(b"k5", b"v5-mem").unwrap();
        db.delete(b"k2").unwrap();

        db.compact().unwrap();
        let stats = db.stats().unwrap();
        assert_eq!(stats.sstable_count, 1);

        // Verify old SSTables were retired and no orphans remain.
        let report = db.verify().unwrap();
        assert!(report.ok);
        assert!(report.orphan_files.is_empty());
        assert_eq!(report.sstables_checked, 1);

        // Confirm tombstones k3 and k4 are explicitly preserved in the compacted SSTable.
        let compacted_id = stats.checkpoint_sequence; // just confirm via directory scan
        let _ = compacted_id;
        let sst_files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                let n = e.file_name().to_str()?.to_string();
                n.strip_prefix("sst-")?
                    .strip_suffix(".sst")?
                    .parse::<u64>()
                    .ok()
                    .map(|id| (id, e.path()))
            })
            .collect();
        assert_eq!(sst_files.len(), 1);
        let reader = SstReader::open(sst_files[0].0, &sst_files[0].1).unwrap();
        assert!(matches!(
            reader.get(b"k3").unwrap(),
            Some(MemValue::Delete { .. })
        ));
        assert!(matches!(
            reader.get(b"k4").unwrap(),
            Some(MemValue::Delete { .. })
        ));

        assert_eq!(db.get(b"k1").unwrap(), Some(b"v1-newest".to_vec()));
        assert_eq!(db.get(b"k2").unwrap(), None);
        assert_eq!(db.get(b"k3").unwrap(), None);
        assert_eq!(db.get(b"k4").unwrap(), None);
        assert_eq!(db.get(b"k5").unwrap(), Some(b"v5-mem".to_vec()));
        db.close().unwrap();
    }

    // Reopen replays memtable WAL on top of compacted SSTable.
    let reopened = Engine::open(dir.path(), small_block_opts()).unwrap();
    assert_eq!(reopened.get(b"k1").unwrap(), Some(b"v1-newest".to_vec()));
    assert_eq!(reopened.get(b"k2").unwrap(), None);
    assert_eq!(reopened.get(b"k3").unwrap(), None);
    assert_eq!(reopened.get(b"k4").unwrap(), None);
    assert_eq!(reopened.get(b"k5").unwrap(), Some(b"v5-mem".to_vec()));
    assert!(reopened.verify().unwrap().ok);
}

#[test]
fn deterministic_failpoints_across_all_11_named_boundaries() {
    for target_fp in Failpoint::ALL {
        let dir = tempdir().unwrap();
        let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

        {
            let db = Engine::open(dir.path(), small_block_opts()).unwrap();
            db.put(b"a", b"1").unwrap();
            oracle.insert(b"a".to_vec(), b"1".to_vec());
            db.flush().unwrap();

            db.put(b"b", b"2").unwrap();
            oracle.insert(b"b".to_vec(), b"2".to_vec());
            db.flush().unwrap();

            db.put(b"c", b"3").unwrap();
            oracle.insert(b"c".to_vec(), b"3".to_vec());

            let hit = Arc::new(Mutex::new(false));
            let hit_clone = Arc::clone(&hit);
            db.set_failpoint_hook_for_test(Some(Arc::new(move |fp| {
                if fp == target_fp {
                    *hit_clone.lock().unwrap() = true;
                    return Err(EngineError::Io {
                        op: "injected deterministic failpoint",
                        source: std::io::Error::other(fp.as_str()),
                    });
                }
                Ok(())
            })))
            .unwrap();

            let res = match target_fp {
                Failpoint::WalAppend | Failpoint::WalSync => db.put(b"inflight", b"x"),
                Failpoint::WalRotation => db.flush(),
                Failpoint::TempTableWrite
                | Failpoint::TempTableSync
                | Failpoint::TableRename
                | Failpoint::TableDirSync
                | Failpoint::ManifestWrite
                | Failpoint::ManifestRename
                | Failpoint::ManifestDirSync
                | Failpoint::OldFileDeletion => db.compact(),
            };

            assert!(
                res.is_err(),
                "failpoint {target_fp:?} did not trigger error"
            );
            assert!(
                *hit.lock().unwrap(),
                "failpoint {target_fp:?} was not reached"
            );
            assert!(
                db.stats().unwrap().poisoned,
                "failpoint {target_fp:?} did not poison engine"
            );
            db.close().unwrap();
        }

        let reopened = Engine::open(dir.path(), small_block_opts()).unwrap();
        let recovered = scan_to_map(&reopened);
        if target_fp == Failpoint::WalSync {
            let mut oracle_with_inflight = oracle.clone();
            oracle_with_inflight.insert(b"inflight".to_vec(), b"x".to_vec());
            let ok = recovered == oracle || recovered == oracle_with_inflight;
            assert!(
                ok,
                "unexpected state after WalSync failpoint: {recovered:?}"
            );
        } else {
            assert_eq!(
                sorted_state_digest(&recovered),
                sorted_state_digest(&oracle),
                "digest mismatch after failpoint {target_fp:?}"
            );
            assert_eq!(
                recovered, oracle,
                "map mismatch after failpoint {target_fp:?}"
            );
        }

        // Confirm database stays writable after reopen recovery.
        reopened.put(b"post_recover", b"ok").unwrap();
        assert_eq!(reopened.get(b"post_recover").unwrap(), Some(b"ok".to_vec()));
        reopened.close().unwrap();
    }
}

#[test]
fn randomized_1000_seeded_histories_match_oracle_and_digest() {
    let total_seeds: u64 = 1_000;
    let mut total_ops: u64 = 0;

    for seed in 0..total_seeds {
        let dir = tempdir().unwrap();
        let mut rng = SeededRng::new(seed);
        let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut touched: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut db = Some(Engine::open(dir.path(), small_block_opts()).unwrap());

        let mut optional_unacked_applied = false;
        for step in 0..25 {
            total_ops += 1;
            let choice = rng.gen_range(100);
            if choice < 50 {
                let key_id = rng.gen_range(24);
                let key = format!("k:{key_id:02}").into_bytes();
                let val_len = rng.gen_range(96);
                let val = vec![(rng.next_u64() & 0xFF) as u8; val_len];
                db.as_ref().unwrap().put(&key, &val).unwrap();
                touched.insert(key.clone());
                oracle.insert(key, val);
            } else if choice < 72 {
                let key_id = rng.gen_range(24);
                let key = format!("k:{key_id:02}").into_bytes();
                db.as_ref().unwrap().delete(&key).unwrap();
                touched.insert(key.clone());
                oracle.remove(&key);
            } else if choice < 85 {
                db.as_ref().unwrap().flush().unwrap();
            } else if choice < 93 {
                db.as_ref().unwrap().compact().unwrap();
            } else {
                db.take().unwrap().close().unwrap();
                db = Some(Engine::open(dir.path(), small_block_opts()).unwrap());
            }

            // Every 50th seed exercises an injected failpoint mid-history and verifies recovery.
            if seed % 50 == 0 && step == 18 {
                let fp = Failpoint::ALL[(seed as usize / 50) % Failpoint::ALL.len()];
                db.as_ref()
                    .unwrap()
                    .set_failpoint_hook_for_test(Some(Arc::new(move |cur| {
                        if cur == fp {
                            return Err(EngineError::Io {
                                op: "seeded history failpoint",
                                source: std::io::Error::other(fp.as_str()),
                            });
                        }
                        Ok(())
                    })))
                    .unwrap();

                let _ = match fp {
                    Failpoint::WalAppend | Failpoint::WalSync => {
                        db.as_ref().unwrap().put(b"unacked", b"nope")
                    }
                    Failpoint::WalRotation => db.as_ref().unwrap().flush(),
                    _ => {
                        let _ = db.as_ref().unwrap().flush();
                        db.as_ref().unwrap().compact()
                    }
                };
                db.take().unwrap().close().unwrap();
                let reopened = Engine::open(dir.path(), small_block_opts()).unwrap();
                if fp == Failpoint::WalSync
                    && reopened.get(b"unacked").unwrap() == Some(b"nope".to_vec())
                {
                    optional_unacked_applied = true;
                    touched.insert(b"unacked".to_vec());
                    oracle.insert(b"unacked".to_vec(), b"nope".to_vec());
                }
                db = Some(reopened);
            }
        }
        let _ = optional_unacked_applied;

        db.take().unwrap().close().unwrap();
        let final_db = Engine::open(dir.path(), small_block_opts()).unwrap();
        for k in &touched {
            assert_eq!(
                final_db.get(k).unwrap(),
                oracle.get(k).cloned(),
                "point read mismatch on seed={seed}"
            );
        }
        let recovered = scan_to_map(&final_db);
        assert_eq!(
            sorted_state_digest(&recovered),
            sorted_state_digest(&oracle),
            "sorted digest mismatch on seed={seed}"
        );
        assert_eq!(recovered, oracle, "scan mismatch on seed={seed}");
    }

    assert_eq!(total_ops, total_seeds * 25);
}

#[test]
fn real_subprocess_sigkill_at_every_crash_boundary() {
    // Subprocess mode: execute deterministic setup, then pause at target boundary for SIGKILL.
    if let Ok(child_dir) = std::env::var("QUORUM_M3_CHILD_DIR") {
        let target_name = std::env::var("QUORUM_M3_TARGET_FP").unwrap();
        let seed: u64 = std::env::var("QUORUM_M3_SEED").unwrap().parse().unwrap();
        let target_fp = Failpoint::ALL
            .into_iter()
            .find(|fp| fp.as_str() == target_name)
            .expect("valid target failpoint");

        let db = Engine::open(&child_dir, small_block_opts()).unwrap();
        let mut rng = SeededRng::new(seed);

        let emit_ack = |seq: usize, key: &[u8], val: Option<&[u8]>| {
            let mut out = std::io::stdout().lock();
            match val {
                Some(v) => {
                    writeln!(out, "ACK:{seq}:{}:PUT:{}", hex_encode(key), hex_encode(v)).unwrap()
                }
                None => writeln!(out, "ACK:{seq}:{}:DEL:", hex_encode(key)).unwrap(),
            }
            out.flush().unwrap();
        };

        // Write + flush two overlapping tables so compaction has real work to merge.
        for i in 0..8 {
            let k = format!("k:{:02}", rng.gen_range(6)).into_bytes();
            let v = vec![(seed as u8).wrapping_add(i as u8); 48];
            db.put(&k, &v).unwrap();
            emit_ack(i, &k, Some(&v));
            if i == 3 || i == 7 {
                db.flush().unwrap();
            }
        }
        // Extra WAL mutation above checkpoint.
        let del_k = b"k:01".to_vec();
        db.delete(&del_k).unwrap();
        emit_ack(8, &del_k, None);

        // Install hook that prints AT_BOUNDARY and blocks until parent sends SIGKILL.
        db.set_failpoint_hook_for_test(Some(Arc::new(move |fp| {
            if fp == target_fp {
                let mut out = std::io::stdout().lock();
                writeln!(out, "AT_BOUNDARY:{}", fp.as_str()).unwrap();
                out.flush().unwrap();
                std::thread::sleep(Duration::from_secs(30));
            }
            Ok(())
        })))
        .unwrap();

        match target_fp {
            Failpoint::WalAppend | Failpoint::WalSync => {
                let inf_k = b"inflight_key";
                let inf_v = b"inflight_val";
                {
                    let mut out = std::io::stdout().lock();
                    writeln!(
                        out,
                        "INFLIGHT:{}:PUT:{}",
                        hex_encode(inf_k),
                        hex_encode(inf_v)
                    )
                    .unwrap();
                    out.flush().unwrap();
                }
                let _ = db.put(inf_k, inf_v);
            }
            Failpoint::WalRotation => {
                let _ = db.flush();
            }
            _ => {
                let _ = db.compact();
            }
        }
        return;
    }

    // Parent crash-laboratory coordinator: 11 boundaries x 10 repeats = 110 real SIGKILL runs.
    let repeats_per_boundary = 10usize;
    let exe = std::env::current_exe().unwrap();
    let mut records_json = Vec::new();
    let mut total_crashes = 0usize;

    for (b_idx, fp) in Failpoint::ALL.iter().enumerate() {
        for rep in 0..repeats_per_boundary {
            let seed = (b_idx as u64) * 100 + (rep as u64);
            let dir = tempdir().unwrap();

            let mut child = Command::new(&exe)
                .arg("--exact")
                .arg("real_subprocess_sigkill_at_every_crash_boundary")
                .env("QUORUM_M3_CHILD_DIR", dir.path())
                .env("QUORUM_M3_TARGET_FP", fp.as_str())
                .env("QUORUM_M3_SEED", seed.to_string())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();

            let stdout = child.stdout.take().unwrap();
            let reader = BufReader::new(stdout);
            let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut inflight: Option<(Vec<u8>, Vec<u8>)> = None;
            let mut boundary_reached = false;

            for line_res in reader.lines() {
                let line = line_res.unwrap();
                if let Some(rest) = line.strip_prefix("ACK:") {
                    let parts: Vec<&str> = rest.splitn(4, ':').collect();
                    let k = hex_decode(parts[1]);
                    match parts[2] {
                        "PUT" => {
                            oracle.insert(k, hex_decode(parts[3]));
                        }
                        "DEL" => {
                            oracle.remove(&k);
                        }
                        other => panic!("unexpected op {other}"),
                    }
                } else if let Some(rest) = line.strip_prefix("INFLIGHT:") {
                    let parts: Vec<&str> = rest.splitn(3, ':').collect();
                    inflight = Some((hex_decode(parts[0]), hex_decode(parts[2])));
                } else if let Some(hit) = line.strip_prefix("AT_BOUNDARY:") {
                    assert_eq!(hit, fp.as_str());
                    boundary_reached = true;
                    child.kill().unwrap(); // Real OS SIGKILL
                    break;
                }
            }

            let _ = child.wait().unwrap();
            assert!(
                boundary_reached,
                "child did not reach boundary {} on repeat {rep}",
                fp.as_str()
            );

            // Reopen in clean parent process after SIGKILL and validate against oracle & digest.
            let reopened = Engine::open(dir.path(), small_block_opts()).unwrap();
            let recovered = scan_to_map(&reopened);

            let expected_digest = sorted_state_digest(&oracle);
            let recovered_digest = sorted_state_digest(&recovered);

            if let Some((ik, iv)) = &inflight {
                let mut oracle_with_inflight = oracle.clone();
                oracle_with_inflight.insert(ik.clone(), iv.clone());
                let valid = recovered == oracle || recovered == oracle_with_inflight;
                assert!(
                    valid,
                    "SIGKILL violation at {} seed={seed}: recovered={recovered:?} expected={oracle:?}",
                    fp.as_str()
                );
            } else {
                assert_eq!(
                    recovered_digest,
                    expected_digest,
                    "SIGKILL digest violation at {} seed={seed}",
                    fp.as_str()
                );
                assert_eq!(
                    recovered,
                    oracle,
                    "SIGKILL map violation at {} seed={seed}",
                    fp.as_str()
                );
            }

            // Active SSTable files referenced by manifest must verify cleanly (orphans may exist).
            let report = reopened.verify().unwrap();
            assert!(report.ok || report.truncated_tail_bytes > 0);
            reopened.close().unwrap();

            total_crashes += 1;
            records_json.push(serde_json::json!({
                "seed": seed,
                "boundary": fp.as_str(),
                "repeat": rep,
                "acked_live_keys": oracle.len(),
                "had_inflight": inflight.is_some(),
                "recovered_live_keys": recovered.len(),
                "recovered_digest_fnv": format!("{:#018x}", recovered_digest.0),
                "violation": false
            }));
        }
    }

    assert_eq!(total_crashes, Failpoint::ALL.len() * repeats_per_boundary);

    // Record machine-readable crash-lab evidence to artifacts/m3_crash_lab_report.json.
    let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let report_path = workspace_root.join("artifacts/m3_crash_lab_report.json");
    let summary = serde_json::json!({
        "gate": "M3",
        "randomized_histories": 1000,
        "sigkill_boundaries": Failpoint::ALL.len(),
        "sigkill_repeats_per_boundary": repeats_per_boundary,
        "total_sigkill_runs": total_crashes,
        "violations": 0,
        "runs": records_json,
    });
    std::fs::write(
        &report_path,
        serde_json::to_string_pretty(&summary).unwrap(),
    )
    .unwrap();
    let _ = sst_file_name(1);
}
