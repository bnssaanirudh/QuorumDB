use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

use proptest::prelude::*;
use quorum_core::wal::{
    decode_wal_bytes, encode_frame, wal_file_name, WalOp, WalRecord, WAL_MAGIC,
};
use quorum_core::{Engine, EngineError, EngineOptions, MAX_KEY_BYTES, MAX_VALUE_BYTES};
use tempfile::tempdir;

#[test]
fn roundtrip_binary_empty_values_overwrites_deletes_and_reopen() {
    let dir = tempdir().unwrap();
    let bin_key = vec![0x00, 0xFF, 0x10, 0x7F, b'k'];
    let bin_val = (0u8..=255u8).collect::<Vec<u8>>();
    let max_key = vec![b'm'; MAX_KEY_BYTES];
    let max_val = vec![0xAB; MAX_VALUE_BYTES];

    {
        let db = Engine::open(dir.path(), EngineOptions::default()).unwrap();
        db.put(&bin_key, &bin_val).unwrap();
        db.put(b"empty_val", b"").unwrap();
        db.put(b"overwrite", b"v1").unwrap();
        db.put(b"overwrite", b"v2").unwrap();
        db.put(b"tombstone", b"temp").unwrap();
        db.delete(b"tombstone").unwrap();
        db.put(&max_key, &max_val).unwrap();

        assert_eq!(db.get(&bin_key).unwrap(), Some(bin_val.clone()));
        assert_eq!(db.get(b"empty_val").unwrap(), Some(Vec::new()));
        assert_eq!(db.get(b"overwrite").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(db.get(b"tombstone").unwrap(), None);
        assert_eq!(db.get(&max_key).unwrap(), Some(max_val.clone()));
        assert_eq!(db.stats().unwrap().last_sequence, 7);
        db.close().unwrap();
    }

    // Reopen and verify persisted WAL replay.
    let db2 = Engine::open(dir.path(), EngineOptions::default()).unwrap();
    assert_eq!(db2.get(&bin_key).unwrap(), Some(bin_val));
    assert_eq!(db2.get(b"empty_val").unwrap(), Some(Vec::new()));
    assert_eq!(db2.get(b"overwrite").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(db2.get(b"tombstone").unwrap(), None);
    assert_eq!(db2.get(&max_key).unwrap(), Some(max_val));
    assert_eq!(db2.stats().unwrap().last_sequence, 7);
    assert!(db2.verify().unwrap().ok);
}

#[test]
fn duplicate_open_returns_busy_lock_until_closed() {
    let dir = tempdir().unwrap();
    let db1 = Engine::open(dir.path(), EngineOptions::default()).unwrap();
    assert!(matches!(
        Engine::open(dir.path(), EngineOptions::default()),
        Err(EngineError::BusyLock)
    ));
    db1.close().unwrap();

    // Succeeds once lock is released.
    let db2 = Engine::open(dir.path(), EngineOptions::default()).unwrap();
    assert!(db2.verify().unwrap().ok);
}

#[test]
fn every_tail_truncation_boundary_recovers_prior_records() {
    let r1 = WalRecord {
        sequence: 1,
        op: WalOp::Put {
            key: b"alpha".to_vec(),
            value: b"one".to_vec(),
        },
    };
    let r2 = WalRecord {
        sequence: 2,
        op: WalOp::Put {
            key: b"beta".to_vec(),
            value: b"two-payload".to_vec(),
        },
    };
    let f1 = encode_frame(&r1).unwrap();
    let f2 = encode_frame(&r2).unwrap();

    // Test every single byte cut across the second frame: 1 .. f2.len() - 1.
    for cut in 1..f2.len() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join(wal_file_name(1));
        let mut combined = f1.clone();
        combined.extend_from_slice(&f2[..cut]);
        fs::write(&wal_path, &combined).unwrap();

        let db = Engine::open(dir.path(), EngineOptions::default()).unwrap();
        assert_eq!(
            db.get(b"alpha").unwrap(),
            Some(b"one".to_vec()),
            "cut={cut}"
        );
        assert_eq!(db.get(b"beta").unwrap(), None, "cut={cut}");
        assert_eq!(db.stats().unwrap().last_sequence, 1, "cut={cut}");

        // Confirm file on disk was actually truncated back to f1.len().
        let on_disk = fs::read(&wal_path).unwrap();
        assert_eq!(on_disk.len(), f1.len(), "cut={cut}");

        // Subsequent writes remain valid and monotonic.
        db.put(b"gamma", b"three").unwrap();
        assert_eq!(db.stats().unwrap().last_sequence, 2);
        db.close().unwrap();

        let db_reopened = Engine::open(dir.path(), EngineOptions::default()).unwrap();
        assert_eq!(db_reopened.get(b"gamma").unwrap(), Some(b"three".to_vec()));
    }
}

#[test]
fn complete_frame_checksum_flips_fail_closed_everywhere() {
    let r1 = WalRecord {
        sequence: 1,
        op: WalOp::Put {
            key: b"k1".to_vec(),
            value: b"val1".to_vec(),
        },
    };
    let r2 = WalRecord {
        sequence: 2,
        op: WalOp::Delete {
            key: b"k1".to_vec(),
        },
    };
    let f1 = encode_frame(&r1).unwrap();
    let f2 = encode_frame(&r2).unwrap();
    let mut full = f1.clone();
    full.extend_from_slice(&f2);

    // Flip every single byte offset across both complete frames (including final frame CRC).
    for idx in 0..full.len() {
        let mut corrupted = full.clone();
        corrupted[idx] ^= 0x01;
        let res = decode_wal_bytes("wal-00000001.log", &corrupted);
        assert!(
            matches!(
                res,
                Err(EngineError::Corruption { .. }) | Err(EngineError::UnsupportedFormat { .. })
            ),
            "byte flip at offset {idx} unexpectedly succeeded: {res:?}"
        );
    }

    // Confirm Engine::open refuses a WAL whose last complete frame has a flipped CRC.
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join(wal_file_name(1));
    let mut bad = full;
    let last_idx = bad.len() - 1;
    bad[last_idx] ^= 0x80;
    fs::write(&wal_path, &bad).unwrap();
    assert!(matches!(
        Engine::open(dir.path(), EngineOptions::default()),
        Err(EngineError::Corruption { .. })
    ));
}

#[test]
fn unsupported_version_and_impossible_headers_fail_closed() {
    let r1 = WalRecord {
        sequence: 1,
        op: WalOp::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        },
    };
    let mut frame = encode_frame(&r1).unwrap();

    // Unsupported version = 2.
    frame[4] = 2;
    frame[5] = 0;
    assert!(matches!(
        decode_wal_bytes("wal.log", &frame),
        Err(EngineError::UnsupportedFormat { found: 2, .. })
    ));

    // Partial frame with unsupported version = 2.
    assert!(matches!(
        decode_wal_bytes(
            "wal.log",
            &[WAL_MAGIC[0], WAL_MAGIC[1], WAL_MAGIC[2], WAL_MAGIC[3], 2]
        ),
        Err(EngineError::UnsupportedFormat { found: 2, .. })
    ));

    // Non-monotonic sequence (1 followed by 1).
    let f_valid = encode_frame(&r1).unwrap();
    let mut dup_seq = f_valid.clone();
    dup_seq.extend_from_slice(&f_valid);
    assert!(matches!(
        decode_wal_bytes("wal.log", &dup_seq),
        Err(EngineError::Corruption { .. })
    ));

    // Impossible record_len exceeding bound (even on a truncated header).
    let mut huge_len = vec![b'Q', b'W', b'A', b'L', 1, 0];
    huge_len.extend_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        decode_wal_bytes("wal.log", &huge_len),
        Err(EngineError::Corruption { .. })
    ));
}

#[derive(Debug, Clone)]
enum OpModel {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    Reopen,
}

fn arb_key() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 1..=32)
}

fn arb_val() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..=128)
}

fn arb_op() -> impl Strategy<Value = OpModel> {
    prop_oneof![
        4 => (arb_key(), arb_val()).prop_map(|(k, v)| OpModel::Put(k, v)),
        2 => arb_key().prop_map(OpModel::Delete),
        1 => Just(OpModel::Reopen),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn independent_btreemap_oracle_matches_engine_across_reopens(
        ops in prop::collection::vec(arb_op(), 1..=50)
    ) {
        let dir = tempdir().unwrap();
        let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut touched_keys: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut db = Some(Engine::open(dir.path(), EngineOptions::default()).unwrap());

        for op in ops {
            match op {
                OpModel::Put(k, v) => {
                    db.as_ref().unwrap().put(&k, &v).unwrap();
                    touched_keys.insert(k.clone());
                    oracle.insert(k, v);
                }
                OpModel::Delete(k) => {
                    db.as_ref().unwrap().delete(&k).unwrap();
                    touched_keys.insert(k.clone());
                    oracle.remove(&k);
                }
                OpModel::Reopen => {
                    db.take().unwrap().close().unwrap();
                    db = Some(Engine::open(dir.path(), EngineOptions::default()).unwrap());
                }
            }
            for k in &touched_keys {
                prop_assert_eq!(db.as_ref().unwrap().get(k).unwrap(), oracle.get(k).cloned());
            }
        }

        // Final reopen check over every key touched (both live and deleted).
        db.take().unwrap().close().unwrap();
        let final_db = Engine::open(dir.path(), EngineOptions::default()).unwrap();
        for k in &touched_keys {
            prop_assert_eq!(final_db.get(k).unwrap(), oracle.get(k).cloned());
        }
        prop_assert!(final_db.verify().unwrap().ok);
    }
}

#[test]
fn real_child_process_sigkill_and_reopen() {
    // Subprocess entry point when invoked by parent test.
    if let Ok(child_dir) = std::env::var("QUORUM_M1_CHILD_DIR") {
        let cycle = std::env::var("QUORUM_M1_CYCLE").unwrap_or_else(|_| "0".to_string());
        let db = Engine::open(&child_dir, EngineOptions::default()).unwrap();
        let mut seq = 0u64;
        loop {
            seq += 1;
            let key = format!("c{cycle}:k:{seq:06}");
            let val = vec![(seq % 251) as u8; 512];
            db.put(key.as_bytes(), &val).unwrap();
            let mut out = std::io::stdout().lock();
            writeln!(out, "ACK:{seq}").unwrap();
            out.flush().unwrap();
        }
    }

    let dir = tempdir().unwrap();
    let exe = std::env::current_exe().unwrap();

    // Run 3 abrupt SIGKILL crash-restart cycles against the same accumulating DB directory.
    let mut all_acked: Vec<(String, Vec<u8>)> = Vec::new();
    for cycle in 0..3 {
        let mut child = Command::new(&exe)
            .arg("--exact")
            .arg("real_child_process_sigkill_and_reopen")
            .env("QUORUM_M1_CHILD_DIR", dir.path())
            .env("QUORUM_M1_CYCLE", cycle.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let stdout = child.stdout.take().unwrap();
        let reader = BufReader::new(stdout);
        let target_acks = 15 + cycle * 5;
        let mut acks_this_cycle = 0usize;

        for line_res in reader.lines() {
            let line = line_res.unwrap();
            if let Some(num_str) = line.strip_prefix("ACK:") {
                let seq: u64 = num_str.parse().unwrap();
                all_acked.push((format!("c{cycle}:k:{seq:06}"), vec![(seq % 251) as u8; 512]));
                acks_this_cycle += 1;
                if acks_this_cycle >= target_acks {
                    child.kill().unwrap(); // Sends SIGKILL on Linux
                    break;
                }
            }
        }
        let _ = child.wait().unwrap();

        // Reopen in parent after SIGKILL: must recover every acknowledged key from all cycles.
        let reopened = Engine::open(dir.path(), EngineOptions::default()).unwrap();
        for (key, expected) in &all_acked {
            assert_eq!(
                reopened.get(key.as_bytes()).unwrap().as_ref(),
                Some(expected),
                "acknowledged key missing after SIGKILL cycle {cycle}: {key}"
            );
        }
        assert!(reopened.stats().unwrap().last_sequence >= all_acked.len() as u64);
        assert!(reopened.verify().unwrap().ok);
        reopened.close().unwrap();
    }
}
