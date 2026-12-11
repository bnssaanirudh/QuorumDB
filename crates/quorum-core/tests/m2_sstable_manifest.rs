use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use proptest::prelude::*;
use quorum_core::engine::FlushFailpoint;
use quorum_core::manifest::{decode_manifest, MANIFEST_FILE_NAME};
use quorum_core::sstable::{sst_file_name, SstReader};
use quorum_core::wal::wal_file_name;
use quorum_core::{Engine, EngineError, EngineOptions, KeyValue, MAX_KEY_BYTES};
use tempfile::tempdir;

fn small_block_opts() -> EngineOptions {
    EngineOptions {
        create_if_missing: true,
        memtable_soft_limit_bytes: 64 * 1024,
        sstable_block_bytes: 128, // Force multi-block SSTables + sparse index exercise.
    }
}

#[test]
fn overlapping_sstables_tombstones_boundary_keys_and_range_scan() {
    let dir = tempdir().unwrap();
    let max_key = vec![0xFF; MAX_KEY_BYTES];
    let min_key = vec![0x00];

    {
        let db = Engine::open(dir.path(), small_block_opts()).unwrap();
        // Flush 1: initial keys including binary boundaries.
        db.put(&min_key, b"zero").unwrap();
        db.put(b"k1", b"v1-old").unwrap();
        db.put(b"k2", b"v2-keep").unwrap();
        db.put(b"k3", b"v3-to-delete").unwrap();
        db.put(&max_key, b"").unwrap(); // empty value at max key
        db.flush().unwrap();
        assert_eq!(db.stats().unwrap().sstable_count, 1);
        assert_eq!(db.stats().unwrap().wal_generation, 2);

        // Flush 2: overwrite k1, tombstone k3, add k4.
        db.put(b"k1", b"v1-new").unwrap();
        db.delete(b"k3").unwrap();
        db.put(b"k4", b"v4").unwrap();
        db.flush().unwrap();
        assert_eq!(db.stats().unwrap().sstable_count, 2);
        assert_eq!(db.stats().unwrap().wal_generation, 3);

        // Unflushed memtable: overwrite k4 and delete k2; also add k5.
        db.put(b"k4", b"v4-mem").unwrap();
        db.delete(b"k2").unwrap();
        db.put(b"k5", b"v5-mem").unwrap();

        assert_eq!(db.get(&min_key).unwrap(), Some(b"zero".to_vec()));
        assert_eq!(db.get(b"k1").unwrap(), Some(b"v1-new".to_vec()));
        assert_eq!(db.get(b"k2").unwrap(), None);
        assert_eq!(db.get(b"k3").unwrap(), None);
        assert_eq!(db.get(b"k4").unwrap(), Some(b"v4-mem".to_vec()));
        assert_eq!(db.get(b"k5").unwrap(), Some(b"v5-mem".to_vec()));
        assert_eq!(db.get(&max_key).unwrap(), Some(Vec::new()));

        let all = db.scan(b"", None, 100).unwrap();
        assert_eq!(
            all,
            vec![
                KeyValue {
                    key: min_key.clone(),
                    value: b"zero".to_vec(),
                },
                KeyValue {
                    key: b"k1".to_vec(),
                    value: b"v1-new".to_vec(),
                },
                KeyValue {
                    key: b"k4".to_vec(),
                    value: b"v4-mem".to_vec(),
                },
                KeyValue {
                    key: b"k5".to_vec(),
                    value: b"v5-mem".to_vec(),
                },
                KeyValue {
                    key: max_key.clone(),
                    value: Vec::new(),
                },
            ]
        );

        // Bounded scan with [start, end) and limit.
        let sub = db.scan(b"k1", Some(b"k5"), 1).unwrap();
        assert_eq!(
            sub,
            vec![KeyValue {
                key: b"k1".to_vec(),
                value: b"v1-new".to_vec(),
            }]
        );
        assert!(db.scan(b"k5", Some(b"k1"), 10).unwrap().is_empty());
        db.close().unwrap();
    }

    // Reopen replays covered WAL-3 on top of SSTables 1 and 2.
    let reopened = Engine::open(dir.path(), small_block_opts()).unwrap();
    assert_eq!(reopened.get(b"k1").unwrap(), Some(b"v1-new".to_vec()));
    assert_eq!(reopened.get(b"k2").unwrap(), None);
    assert_eq!(reopened.get(b"k3").unwrap(), None);
    assert_eq!(reopened.get(b"k4").unwrap(), Some(b"v4-mem".to_vec()));
    assert_eq!(reopened.get(b"k5").unwrap(), Some(b"v5-mem".to_vec()));
    assert_eq!(reopened.get(&max_key).unwrap(), Some(Vec::new()));
    assert!(reopened.verify().unwrap().ok);
}

#[test]
fn corrupt_index_block_manifest_and_missing_referenced_files_fail_closed() {
    // 1. Missing referenced SSTable fails open.
    {
        let dir = tempdir().unwrap();
        let db = Engine::open(dir.path(), small_block_opts()).unwrap();
        db.put(b"a", b"1").unwrap();
        db.flush().unwrap();
        db.close().unwrap();

        fs::remove_file(dir.path().join(sst_file_name(1))).unwrap();
        assert!(matches!(
            Engine::open(dir.path(), small_block_opts()),
            Err(EngineError::Io { .. })
        ));
    }

    // 2. Corrupt SSTable index / footer fails open or verify.
    {
        let dir = tempdir().unwrap();
        let db = Engine::open(dir.path(), small_block_opts()).unwrap();
        for i in 0..20u8 {
            db.put(&[b'a' + i], &[i; 64]).unwrap();
        }
        db.flush().unwrap();
        db.close().unwrap();

        let sst_path = dir.path().join(sst_file_name(1));
        let mut raw = fs::read(&sst_path).unwrap();
        // Flip a byte inside the sparse index region (just before the 44-byte footer).
        let idx_byte = raw.len() - 50;
        raw[idx_byte] ^= 0x55;
        fs::write(&sst_path, &raw).unwrap();

        assert!(matches!(
            SstReader::open(1, &sst_path),
            Err(EngineError::Corruption { .. })
        ));
        assert!(matches!(
            Engine::open(dir.path(), small_block_opts()),
            Err(EngineError::Corruption { .. })
        ));
    }

    // 3. Corrupt SSTable data block fails verify() and read().
    {
        let dir = tempdir().unwrap();
        let db = Engine::open(dir.path(), small_block_opts()).unwrap();
        db.put(b"key-0", b"value-0").unwrap();
        db.flush().unwrap();
        db.close().unwrap();

        let sst_path = dir.path().join(sst_file_name(1));
        let mut raw = fs::read(&sst_path).unwrap();
        raw[5] ^= 0xFF; // Corrupt first data block
        fs::write(&sst_path, &raw).unwrap();

        let reopened = Engine::open(dir.path(), small_block_opts()).unwrap();
        assert!(matches!(
            reopened.get(b"key-0"),
            Err(EngineError::Corruption { .. })
        ));
        assert!(matches!(
            reopened.verify(),
            Err(EngineError::Corruption { .. })
        ));
    }

    // 4. Corrupt MANIFEST and unsupported MANIFEST version fail closed.
    {
        let dir = tempdir().unwrap();
        let db = Engine::open(dir.path(), small_block_opts()).unwrap();
        db.put(b"k", b"v").unwrap();
        db.flush().unwrap();
        db.close().unwrap();

        let man_path = dir.path().join(MANIFEST_FILE_NAME);
        let orig = fs::read(&man_path).unwrap();

        let mut bad_crc = orig.clone();
        let last = bad_crc.len() - 1;
        bad_crc[last] ^= 0x01;
        assert!(matches!(
            decode_manifest(&bad_crc),
            Err(EngineError::Corruption { .. })
        ));
        fs::write(&man_path, &bad_crc).unwrap();
        assert!(matches!(
            Engine::open(dir.path(), small_block_opts()),
            Err(EngineError::Corruption { .. })
        ));

        let mut bad_ver = orig;
        bad_ver[4] = 9;
        fs::write(&man_path, &bad_ver).unwrap();
        assert!(matches!(
            Engine::open(dir.path(), small_block_opts()),
            Err(EngineError::UnsupportedFormat { found: 9, .. })
        ));
    }
}

#[test]
fn restart_at_every_flush_sync_rename_and_publish_boundary() {
    let failpoints = [
        (FlushFailpoint::AfterTempSstWriteBeforeRename, false),
        (FlushFailpoint::AfterSstRenameBeforeDirSync, false),
        (FlushFailpoint::AfterSstDirSyncBeforeNewWal, false),
        (FlushFailpoint::AfterNewWalCreateBeforeManifest, false),
        (FlushFailpoint::AfterManifestPublishBeforeOldWalDelete, true),
    ];

    for (fp, expect_new_manifest) in failpoints {
        let dir = tempdir().unwrap();
        {
            let db = Engine::open(dir.path(), small_block_opts()).unwrap();
            db.put(b"k1", b"v1").unwrap();
            db.flush().unwrap(); // Baseline MANIFEST: checkpoint=1, wal=2, sst=[1]

            db.put(b"k2", b"v2").unwrap();
            db.put(b"k3", b"v3").unwrap();
            let err = db.flush_with_failpoint_for_test(fp).unwrap_err();
            assert!(matches!(err, EngineError::Io { .. }), "fp={fp:?}");
            assert!(db.stats().unwrap().poisoned, "fp={fp:?}");
            db.close().unwrap();
        }

        let reopened = Engine::open(dir.path(), small_block_opts()).unwrap();
        assert_eq!(
            reopened.get(b"k1").unwrap(),
            Some(b"v1".to_vec()),
            "fp={fp:?}"
        );
        assert_eq!(
            reopened.get(b"k2").unwrap(),
            Some(b"v2".to_vec()),
            "fp={fp:?}"
        );
        assert_eq!(
            reopened.get(b"k3").unwrap(),
            Some(b"v3".to_vec()),
            "fp={fp:?}"
        );

        let stats = reopened.stats().unwrap();
        assert_eq!(stats.last_sequence, 3, "fp={fp:?}");
        if expect_new_manifest {
            assert_eq!(stats.checkpoint_sequence, 3, "fp={fp:?}");
            assert_eq!(stats.sstable_count, 2, "fp={fp:?}");
            assert_eq!(stats.wal_generation, 3, "fp={fp:?}");
            // Old wal-2 was left behind at failpoint; verify() reports it cleanly.
            let report = reopened.verify().unwrap();
            assert!(report.orphan_files.contains(&wal_file_name(2)));
        } else {
            // Old manifest outcome: checkpoint=1, wal=2 replayed k2 & k3 back to memtable.
            assert_eq!(stats.checkpoint_sequence, 1, "fp={fp:?}");
            assert_eq!(stats.sstable_count, 1, "fp={fp:?}");
            assert_eq!(stats.wal_generation, 2, "fp={fp:?}");
        }

        // Subsequent flush and writes continue working normally after recovery.
        reopened.put(b"k4", b"v4").unwrap();
        reopened.flush().unwrap();
        assert_eq!(reopened.get(b"k4").unwrap(), Some(b"v4".to_vec()));
    }
}

#[derive(Debug, Clone)]
enum M2Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    Flush,
    Reopen,
}

fn arb_key() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 1..=24)
}

fn arb_val() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..=160)
}

fn arb_m2_op() -> impl Strategy<Value = M2Op> {
    prop_oneof![
        5 => (arb_key(), arb_val()).prop_map(|(k, v)| M2Op::Put(k, v)),
        2 => arb_key().prop_map(M2Op::Delete),
        2 => Just(M2Op::Flush),
        1 => Just(M2Op::Reopen),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn full_keyspace_scan_and_point_reads_match_oracle_across_flushes(
        ops in prop::collection::vec(arb_m2_op(), 1..=60)
    ) {
        let dir = tempdir().unwrap();
        let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut touched: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut db = Some(Engine::open(dir.path(), small_block_opts()).unwrap());

        for op in ops {
            match op {
                M2Op::Put(k, v) => {
                    db.as_ref().unwrap().put(&k, &v).unwrap();
                    touched.insert(k.clone());
                    oracle.insert(k, v);
                }
                M2Op::Delete(k) => {
                    db.as_ref().unwrap().delete(&k).unwrap();
                    touched.insert(k.clone());
                    oracle.remove(&k);
                }
                M2Op::Flush => {
                    db.as_ref().unwrap().flush().unwrap();
                }
                M2Op::Reopen => {
                    db.take().unwrap().close().unwrap();
                    db = Some(Engine::open(dir.path(), small_block_opts()).unwrap());
                }
            }
        }

        // Reopen and compare full keyspace via point reads and bounded range scan.
        db.take().unwrap().close().unwrap();
        let reopened = Engine::open(dir.path(), small_block_opts()).unwrap();
        for k in &touched {
            prop_assert_eq!(reopened.get(k).unwrap(), oracle.get(k).cloned());
        }

        let expected_scan: Vec<KeyValue> = oracle
            .iter()
            .map(|(k, v)| KeyValue {
                key: k.clone(),
                value: v.clone(),
            })
            .collect();
        let actual_scan = reopened.scan(b"", None, expected_scan.len().max(1) + 10).unwrap();
        prop_assert_eq!(actual_scan, expected_scan);
        prop_assert!(reopened.verify().unwrap().ok);
    }
}
