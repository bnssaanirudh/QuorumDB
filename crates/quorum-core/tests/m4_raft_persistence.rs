use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use proptest::prelude::*;
use quorum_core::env::{RngSource, SplitMixRng};
use quorum_core::raft::{
    PersistentRaftState, RaftAction, RaftConfig, RaftLogEntry, RaftNode, RaftRpc, Role,
    MAX_RAFT_STATE_BYTES, RAFT_STATE_FILE,
};
use quorum_core::raft_storage::hard_state::RAFT_HARD_STATE_FILE;
use quorum_core::raft_storage::manifest::RAFT_MANIFEST_FILE;
use quorum_core::raft_storage::migration::LEGACY_RAFT_BACKUP_FILE;
use quorum_core::raft_storage::record::RAFT_SEGMENT_HEADER_LEN;
use quorum_core::raft_storage::segment::segment_file_name;
use quorum_core::raft_storage::{
    RaftLogStore, RaftStorageFailpoint, RaftStorageOptions, SegmentedRaftStore, SyncPolicy,
};
use quorum_core::EngineError;
use tempfile::tempdir;

fn entry(index: u64, term: u64, cmd: &[u8]) -> RaftLogEntry {
    RaftLogEntry {
        index,
        term,
        command: cmd.to_vec(),
    }
}

#[test]
fn empty_single_and_multi_segment_persistence_and_reopen() {
    let dir = tempdir().unwrap();

    // 1. Empty initialization + reopen.
    {
        let store = SegmentedRaftStore::open(dir.path(), RaftStorageOptions::default()).unwrap();
        assert_eq!(store.current_term(), 0);
        assert_eq!(store.voted_for(), None);
        assert_eq!(store.last_log_index(), 0);
        assert_eq!(store.last_log_term(), 0);
        assert_eq!(store.segment_count(), 0);
        assert!(store.verify().unwrap().ok);
    }

    // 2. Single-entry persistence & hard-state separation.
    {
        let mut store =
            SegmentedRaftStore::open(dir.path(), RaftStorageOptions::default()).unwrap();
        store.set_hard_state(3, Some(2)).unwrap();
        store.append_entries(&[entry(1, 3, b"alpha")]).unwrap();
        assert_eq!(store.segment_count(), 1);
    }

    // 3. Multi-segment rotation with tiny max_segment_bytes + bounded read_range.
    let small_opts = RaftStorageOptions {
        max_segment_bytes: 256,
        entry_cache_entries: 4,
        ..Default::default()
    };
    {
        let mut store = SegmentedRaftStore::open(dir.path(), small_opts.clone()).unwrap();
        assert_eq!(store.current_term(), 3);
        assert_eq!(store.voted_for(), Some(2));
        assert_eq!(store.get_entry(1).unwrap(), Some(entry(1, 3, b"alpha")));

        for idx in 2..=60u64 {
            let payload = format!("cmd-{idx:04}-payload-0123456789abcdef");
            store
                .append_entries(&[entry(idx, 3 + (idx / 20), payload.as_bytes())])
                .unwrap();
        }
        assert!(store.segment_count() > 5);
        assert_eq!(store.last_log_index(), 60);
    }

    // Reopen and validate every entry from disk, including bounded range reads.
    let mut reopened = SegmentedRaftStore::open(dir.path(), small_opts).unwrap();
    let vr = reopened.verify().unwrap();
    assert!(vr.ok);
    assert_eq!(vr.entries_verified, 60);
    assert_eq!(reopened.current_term(), 3);
    assert_eq!(reopened.voted_for(), Some(2));
    assert_eq!(reopened.term_at(0), Some(0));
    assert_eq!(reopened.term_at(1), Some(3));
    assert_eq!(reopened.term_at(60), Some(6));
    assert_eq!(reopened.term_at(61), None);

    let r1 = reopened.read_range(10, 8, usize::MAX).unwrap();
    assert_eq!(r1.len(), 8);
    assert_eq!(r1[0].index, 10);
    assert_eq!(r1[7].index, 17);

    // Byte-bounded read stops before exceeding budget (after at least 1 entry).
    let r_small = reopened.read_range(1, 100, 128).unwrap();
    assert!(r_small.len() <= 2);
}

#[test]
fn torn_tail_truncates_safely_while_interior_corruption_fails_closed() {
    let dir = tempdir().unwrap();
    let opts = RaftStorageOptions {
        max_segment_bytes: 256,
        ..Default::default()
    };

    {
        let mut store = SegmentedRaftStore::open(dir.path(), opts.clone()).unwrap();
        store.set_hard_state(2, Some(1)).unwrap();
        for i in 1..=12u64 {
            store
                .append_entries(&[entry(i, 2, format!("payload-{i:04}").as_bytes())])
                .unwrap();
        }
        assert!(store.segment_count() >= 2);
    }

    // Find active (last) segment and append partial garbage tail bytes (simulating torn EOF write).
    let active_seg_path = {
        let store = SegmentedRaftStore::open(dir.path(), opts.clone()).unwrap();
        let last_meta = store.segments_meta().last().unwrap().clone();
        dir.path().join(last_meta.file_name)
    };
    let valid_len = fs::metadata(&active_seg_path).unwrap().len();
    {
        let mut f = OpenOptions::new()
            .write(true)
            .open(&active_seg_path)
            .unwrap();
        f.seek(SeekFrom::End(0)).unwrap();
        f.write_all(&[0x51, 0x52, 0x4c, 0x47, 1, 0, 0, 0, 99, 0])
            .unwrap();
        f.sync_all().unwrap();
    }

    {
        let recovered = SegmentedRaftStore::open(dir.path(), opts.clone()).unwrap();
        assert_eq!(recovered.last_log_index(), 12);
        assert_eq!(recovered.stats().truncated_tail_bytes_on_open, 10);
        assert_eq!(fs::metadata(&active_seg_path).unwrap().len(), valid_len);
    }

    // Corrupt a byte inside the sealed first segment -> MUST fail closed!
    let sealed_path = dir.path().join(segment_file_name(1));
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&sealed_path)
            .unwrap();
        f.seek(SeekFrom::Start(RAFT_SEGMENT_HEADER_LEN as u64 + 10))
            .unwrap();
        f.write_all(&[0xFF]).unwrap();
        f.sync_all().unwrap();
    }
    let err = SegmentedRaftStore::open(dir.path(), opts).unwrap_err();
    assert!(matches!(err, EngineError::Corruption { .. }), "got {err:?}");
}

#[test]
fn failpoints_and_partial_metadata_updates_recover_cleanly_after_repeated_crashes() {
    let dir = tempdir().unwrap();
    let opts = RaftStorageOptions {
        max_segment_bytes: 180,
        ..Default::default()
    };

    let mut oracle_term = 0u64;
    let mut oracle_vote = None;
    let mut oracle_log: Vec<RaftLogEntry> = Vec::new();

    // Inject failures at hard-state, rotation, manifest, and truncation boundaries.
    let failpoints = [
        RaftStorageFailpoint::HardStateWrite,
        RaftStorageFailpoint::HardStateSync,
        RaftStorageFailpoint::HardStateRename,
        RaftStorageFailpoint::SegmentWrite,
        RaftStorageFailpoint::SegmentSync,
        RaftStorageFailpoint::SegmentRotateTemp,
        RaftStorageFailpoint::SegmentRotateRename,
        RaftStorageFailpoint::SegmentRotateManifest,
        RaftStorageFailpoint::TruncateTempSegment,
        RaftStorageFailpoint::TruncateManifestPublish,
        RaftStorageFailpoint::TruncateDeleteOld,
    ];

    for (round, &fp) in failpoints.iter().enumerate() {
        let mut store = SegmentedRaftStore::open(dir.path(), opts.clone()).unwrap();
        assert_eq!(store.current_term(), oracle_term);
        assert_eq!(store.voted_for(), oracle_vote);
        assert_eq!(store.last_log_index(), oracle_log.len() as u64);

        // First commit one healthy round so log crosses segment boundaries.
        let base_idx = (oracle_log.len() as u64) + 1;
        oracle_term += 1;
        oracle_vote = Some((round as u64 % 3) + 1);
        store.set_hard_state(oracle_term, oracle_vote).unwrap();
        let e1 = entry(
            base_idx,
            oracle_term,
            format!("ok-{round}-a-padding-bytes").as_bytes(),
        );
        let e2 = entry(
            base_idx + 1,
            oracle_term,
            format!("ok-{round}-b-padding-bytes").as_bytes(),
        );
        store.append_entries(&[e1.clone(), e2.clone()]).unwrap();
        oracle_log.push(e1);
        oracle_log.push(e2);

        // Now arm injected failpoint for this boundary.
        let armed = Arc::new(AtomicBool::new(true));
        let armed_c = Arc::clone(&armed);
        store.set_failpoint_hook(Some(Arc::new(move |cur| {
            if cur == fp && armed_c.swap(false, Ordering::SeqCst) {
                return Err(EngineError::Io {
                    op: "injected failpoint",
                    source: std::io::Error::other("crash"),
                });
            }
            Ok(())
        })));

        match fp {
            RaftStorageFailpoint::HardStateWrite
            | RaftStorageFailpoint::HardStateSync
            | RaftStorageFailpoint::HardStateRename => {
                assert!(store.set_hard_state(oracle_term + 10, Some(9)).is_err());
                // Live instance must poison after failed mutation.
                assert!(matches!(
                    store.set_hard_state(oracle_term + 11, None),
                    Err(EngineError::Poisoned(_))
                ));
            }
            RaftStorageFailpoint::SegmentWrite
            | RaftStorageFailpoint::SegmentSync
            | RaftStorageFailpoint::SegmentRotateTemp
            | RaftStorageFailpoint::SegmentRotateRename
            | RaftStorageFailpoint::SegmentRotateManifest => {
                let mut failed = false;
                for extra in 0..8u64 {
                    let ni = (oracle_log.len() as u64) + 1 + extra;
                    let e = entry(ni, oracle_term, &[b'z'; 96]);
                    if store.append_entries(std::slice::from_ref(&e)).is_err() {
                        failed = true;
                        break;
                    }
                    oracle_log.push(e);
                }
                assert!(failed, "failpoint {fp:?} did not trigger");
            }
            RaftStorageFailpoint::TruncateTempSegment
            | RaftStorageFailpoint::TruncateManifestPublish
            | RaftStorageFailpoint::TruncateDeleteOld => {
                // Ensure the active/last segment has at least 2 entries when testing TruncateTempSegment
                // so truncation splits mid-segment (taking the replacement-segment path).
                if fp == RaftStorageFailpoint::TruncateTempSegment {
                    store.set_failpoint_hook(None);
                    let mut seg_start = store.segments_meta().last().unwrap().first_index;
                    let mut cur_last = store.last_log_index();
                    while cur_last <= seg_start {
                        let ni = cur_last + 1;
                        let e = entry(ni, oracle_term, b"split");
                        store.append_entries(std::slice::from_ref(&e)).unwrap();
                        oracle_log.push(e);
                        seg_start = store.segments_meta().last().unwrap().first_index;
                        cur_last = store.last_log_index();
                    }
                    let armed_t = Arc::new(AtomicBool::new(true));
                    store.set_failpoint_hook(Some(Arc::new(move |cur| {
                        if cur == fp && armed_t.swap(false, Ordering::SeqCst) {
                            return Err(EngineError::Io {
                                op: "injected failpoint",
                                source: std::io::Error::other("crash"),
                            });
                        }
                        Ok(())
                    })));
                    let cut = cur_last;
                    assert!(cut > seg_start);
                    assert!(store.truncate_from(cut).is_err());
                } else {
                    let cut = (oracle_log.len() as u64).saturating_sub(1).max(1);
                    if fp == RaftStorageFailpoint::TruncateDeleteOld {
                        // Manifest already committed truncation before delete step; update oracle cleanly.
                        let _ = store.truncate_from(cut);
                        oracle_log.truncate((cut - 1) as usize);
                    } else {
                        assert!(store.truncate_from(cut).is_err());
                    }
                }
            }
            _ => unreachable!(),
        }
    }

    // Final reopen verification against oracle.
    let final_store = SegmentedRaftStore::open(dir.path(), opts).unwrap();
    assert_eq!(final_store.current_term(), oracle_term);
    assert_eq!(final_store.voted_for(), oracle_vote);
    assert_eq!(final_store.last_log_index(), oracle_log.len() as u64);
    assert!(final_store.verify().unwrap().ok);
    for e in &oracle_log {
        assert_eq!(final_store.get_entry(e.index).unwrap().as_ref(), Some(e));
    }
}

#[test]
fn conflict_truncation_both_mid_segment_and_boundary_preserves_prefix() {
    let dir = tempdir().unwrap();
    let opts = RaftStorageOptions {
        max_segment_bytes: 220,
        ..Default::default()
    };

    {
        let mut store = SegmentedRaftStore::open(dir.path(), opts.clone()).unwrap();
        for i in 1..=15u64 {
            store
                .append_entries(&[entry(
                    i,
                    1 + (i / 6),
                    format!("entry-{i:04}-data").as_bytes(),
                )])
                .unwrap();
        }
        assert!(store.segment_count() >= 3);

        // Truncate inside middle segment (mid-segment split -> replacement segment).
        store.truncate_from(8).unwrap();
        assert_eq!(store.last_log_index(), 7);
        assert_eq!(store.term_at(8), None);
        store
            .append_entries(&[entry(8, 5, b"replacement-term-5"), entry(9, 5, b"entry-9")])
            .unwrap();
    }

    // Reopen, verify, then truncate on exact segment boundary (index 1).
    let mut reopened = SegmentedRaftStore::open(dir.path(), opts).unwrap();
    assert_eq!(reopened.last_log_index(), 9);
    assert_eq!(
        reopened.get_entry(8).unwrap(),
        Some(entry(8, 5, b"replacement-term-5"))
    );
    assert!(reopened.verify().unwrap().ok);

    reopened.truncate_from(1).unwrap();
    assert_eq!(reopened.last_log_index(), 0);
    assert_eq!(reopened.segment_count(), 0);
    assert!(reopened.verify().unwrap().ok);
}

#[test]
fn duplicate_vote_prevented_and_vote_persists_across_restart() {
    let dir = tempdir().unwrap();
    let opts = RaftStorageOptions::default();

    {
        let store = SegmentedRaftStore::open(dir.path(), opts.clone()).unwrap();
        let cfg = RaftConfig::three_node(1, 200);
        let mut node = RaftNode::new(cfg, store, 0);

        let acts = node
            .try_step(
                10,
                2,
                RaftRpc::RequestVote {
                    term: 4,
                    candidate_id: 2,
                    last_log_index: 0,
                    last_log_term: 0,
                },
            )
            .unwrap();
        assert!(acts.iter().any(|a| matches!(
            a,
            RaftAction::Send {
                rpc: RaftRpc::RequestVoteResp {
                    vote_granted: true,
                    ..
                },
                ..
            }
        )));
    }

    // Restart node 1 from disk and verify it refuses candidate 3 in same term 4.
    let store2 = SegmentedRaftStore::open(dir.path(), opts).unwrap();
    assert_eq!(store2.current_term(), 4);
    assert_eq!(store2.voted_for(), Some(2));
    let cfg = RaftConfig::three_node(1, 200);
    let mut node2 = RaftNode::new(cfg, store2, 0);
    assert_eq!(node2.role, Role::Follower);

    let acts = node2
        .try_step(
            20,
            3,
            RaftRpc::RequestVote {
                term: 4,
                candidate_id: 3,
                last_log_index: 0,
                last_log_term: 0,
            },
        )
        .unwrap();
    assert!(acts.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            rpc: RaftRpc::RequestVoteResp {
                vote_granted: false,
                ..
            },
            ..
        }
    )));
}

#[test]
fn large_log_exceeding_64_mib_remains_recoverable_and_bounded_in_memory() {
    let dir = tempdir().unwrap();
    let opts = RaftStorageOptions {
        max_segment_bytes: 8 * 1024 * 1024,
        entry_cache_entries: 16,
        // Use Periodic sync during 68 MiB bulk construction + explicit final sync()
        // so test finishes quickly even on slow disks while still writing full 68 MiB frames.
        sync_policy: SyncPolicy::Periodic,
        ..Default::default()
    };

    let payload = vec![0xA5u8; 512 * 1024]; // 512 KiB per entry
    let num_entries = 136u64; // ~68 MiB > old 64 MiB MAX_RAFT_STATE_BYTES limit!
    assert!(
        (num_entries as usize) * payload.len() > MAX_RAFT_STATE_BYTES,
        "test must exceed 64 MiB"
    );

    {
        let mut store = SegmentedRaftStore::open(dir.path(), opts.clone()).unwrap();
        for i in 1..=num_entries {
            store.append_entries(&[entry(i, 1, &payload)]).unwrap();
        }
        store.sync().unwrap();
        assert!(store.segment_count() >= 9);
        assert!(store.stats().total_segment_bytes > MAX_RAFT_STATE_BYTES as u64);
    }

    let mut reopened = SegmentedRaftStore::open(dir.path(), opts).unwrap();
    assert_eq!(reopened.last_log_index(), num_entries);
    assert!(reopened.verify().unwrap().ok);
    assert_eq!(
        reopened.get_entry(1).unwrap().unwrap().command.len(),
        512 * 1024
    );
    assert_eq!(
        reopened
            .get_entry(num_entries)
            .unwrap()
            .unwrap()
            .command
            .len(),
        512 * 1024
    );
    let range = reopened.read_range(10, 10, 2 * 1024 * 1024).unwrap();
    assert_eq!(range.len(), 3);
}

#[test]
fn v020_qrft_migration_preserves_state_is_restartable_and_rejects_corruption() {
    // Clean migration path + backup retention.
    let dir = tempdir().unwrap();
    let legacy = PersistentRaftState {
        current_term: 7,
        voted_for: Some(3),
        log: vec![
            entry(1, 2, b"alpha"),
            entry(2, 5, b"beta"),
            entry(3, 7, b"gamma"),
        ],
    };
    legacy.save_atomic(dir.path()).unwrap();

    let opts = RaftStorageOptions {
        max_segment_bytes: 160,
        ..Default::default()
    };
    let store = SegmentedRaftStore::open(dir.path(), opts.clone()).unwrap();
    let rep = store.migration_report().unwrap();
    assert!(rep.migrated);
    assert_eq!(rep.entries_migrated, 3);
    assert_eq!(store.current_term(), 7);
    assert_eq!(store.voted_for(), Some(3));
    assert_eq!(store.last_log_index(), 3);
    assert!(!dir.path().join(RAFT_STATE_FILE).exists());
    assert!(dir.path().join(LEGACY_RAFT_BACKUP_FILE).exists());
    assert!(dir.path().join(RAFT_HARD_STATE_FILE).exists());
    assert!(dir.path().join(RAFT_MANIFEST_FILE).exists());
    for e in &legacy.log {
        assert_eq!(store.get_entry(e.index).unwrap().as_ref(), Some(e));
    }
    drop(store);

    // Interrupted migration simulation: legacy file STILL present alongside migrated manifest+hard_state.
    let dir2 = tempdir().unwrap();
    legacy.save_atomic(dir2.path()).unwrap();
    {
        let _first = SegmentedRaftStore::open(dir2.path(), opts.clone()).unwrap();
    }
    fs::copy(
        dir2.path().join(LEGACY_RAFT_BACKUP_FILE),
        dir2.path().join(RAFT_STATE_FILE),
    )
    .unwrap();
    let resumed = SegmentedRaftStore::open(dir2.path(), opts.clone()).unwrap();
    assert!(resumed.migration_report().unwrap().migrated);
    assert_eq!(resumed.last_log_index(), 3);
    assert!(!dir2.path().join(RAFT_STATE_FILE).exists());

    // Corrupt legacy QRFT must fail closed without destroying original raft_state.json.
    let dir3 = tempdir().unwrap();
    legacy.save_atomic(dir3.path()).unwrap();
    let p3 = dir3.path().join(RAFT_STATE_FILE);
    {
        let mut f = OpenOptions::new().write(true).open(&p3).unwrap();
        f.seek(SeekFrom::Start(12)).unwrap();
        f.write_all(b"CORRUPT").unwrap();
    }
    let err = SegmentedRaftStore::open(dir3.path(), opts).unwrap_err();
    assert!(matches!(err, EngineError::Corruption { .. }));
    assert!(
        p3.exists(),
        "corrupt legacy file must be preserved untouched"
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_seeded_ops_match_vec_oracle_across_reopens(ops in prop::collection::vec(0u8..12, 1..60)) {
        let dir = tempdir().unwrap();
        let opts = RaftStorageOptions {
            max_segment_bytes: 192,
            sync_policy: SyncPolicy::Periodic,
            ..Default::default()
        };
        let mut term: u64 = 0;
        let mut vote: Option<u64> = None;
        let mut oracle: Vec<RaftLogEntry> = Vec::new();
        let mut store = SegmentedRaftStore::open(dir.path(), opts.clone()).unwrap();

        for (step, op) in ops.into_iter().enumerate() {
            match op {
                0..=5 => {
                    if term == 0 {
                        term = 1;
                        store.set_hard_state(term, vote).unwrap();
                    }
                    let idx = (oracle.len() as u64) + 1;
                    let e = entry(idx, term, format!("prop-{step}").as_bytes());
                    store.append_entries(std::slice::from_ref(&e)).unwrap();
                    oracle.push(e);
                }
                6 | 7 => {
                    term += 1;
                    vote = Some((step as u64 % 3) + 1);
                    store.set_hard_state(term, vote).unwrap();
                }
                8 | 9 => {
                    if !oracle.is_empty() {
                        let cut = ((step as u64) % (oracle.len() as u64)) + 1;
                        store.truncate_from(cut).unwrap();
                        oracle.truncate((cut - 1) as usize);
                        term = oracle.last().map_or(term, |e| term.max(e.term));
                    }
                }
                _ => {
                    store.sync().unwrap();
                    drop(store);
                    store = SegmentedRaftStore::open(dir.path(), opts.clone()).unwrap();
                    prop_assert_eq!(store.current_term(), term);
                    prop_assert_eq!(store.voted_for(), vote);
                    prop_assert_eq!(store.last_log_index(), oracle.len() as u64);
                }
            }
        }
        store.sync().unwrap();
        drop(store);

        let reloaded = SegmentedRaftStore::open(dir.path(), opts).unwrap();
        prop_assert!(reloaded.verify().unwrap().ok);
        prop_assert_eq!(reloaded.last_log_index(), oracle.len() as u64);
        for e in &oracle {
            let actual = reloaded.get_entry(e.index).unwrap();
            prop_assert_eq!(actual.as_ref(), Some(e));
        }
    }
}

#[test]
fn real_subprocess_sigkill_preserves_raft_continuity_and_prevents_split_vote() {
    let child_env = "QUORUM_RAFT_SIGKILL_CHILD_DIR";
    if let Ok(target) = std::env::var(child_env) {
        let dir = std::path::PathBuf::from(target);
        let opts = RaftStorageOptions {
            max_segment_bytes: 256,
            ..Default::default()
        };
        let mut store = SegmentedRaftStore::open(&dir, opts).unwrap();
        store.set_hard_state(5, Some(2)).unwrap();
        let mut idx = 1u64;
        let mut rng = SplitMixRng::new(2026);
        loop {
            let e = entry(
                idx,
                5,
                format!("sigkill-raft-{idx}-{}", rng.next_u64()).as_bytes(),
            );
            store.append_entries(&[e]).unwrap();
            if idx == 12 {
                // Tell parent at least 12 durable entries exist, then keep appending until killed.
                fs::write(dir.join("READY_SIGNAL"), idx.to_string()).unwrap();
            }
            idx += 1;
        }
    }

    let dir = tempdir().unwrap();
    let exe = std::env::current_exe().unwrap();
    let mut child = Command::new(exe)
        .arg("--exact")
        .arg("real_subprocess_sigkill_preserves_raft_continuity_and_prevents_split_vote")
        .arg("--nocapture")
        .env(child_env, dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let signal_path = dir.path().join("READY_SIGNAL");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !signal_path.exists() {
        assert!(
            Instant::now() < deadline,
            "child did not reach READY_SIGNAL"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(30));
    let _ = child.kill();
    let _ = child.wait();

    let reopened = SegmentedRaftStore::open(
        dir.path(),
        RaftStorageOptions {
            max_segment_bytes: 256,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(reopened.current_term(), 5);
    assert_eq!(reopened.voted_for(), Some(2));
    assert!(reopened.last_log_index() >= 12);
    assert!(reopened.verify().unwrap().ok);
}

#[test]
fn write_amplification_measurement_before_and_after_segmented_store() {
    let dir_old = tempdir().unwrap();
    let dir_new = tempdir().unwrap();

    let count = 300u64;
    let payload = vec![b'x'; 256];

    // Before: v0.2.0 whole-state JSON rewrite.
    let mut old_state = PersistentRaftState {
        current_term: 1,
        voted_for: Some(1),
        log: Vec::new(),
    };
    let mut old_physical_bytes = 0u64;
    let t_old = Instant::now();
    for i in 1..=count {
        old_state.log.push(entry(i, 1, &payload));
        old_state.save_atomic(dir_old.path()).unwrap();
        old_physical_bytes += fs::metadata(dir_old.path().join(RAFT_STATE_FILE))
            .unwrap()
            .len();
    }
    let old_ms = t_old.elapsed().as_secs_f64() * 1000.0;

    // After: Track A segmented append-only store (fsync every entry).
    let t_new = Instant::now();
    let mut new_store = SegmentedRaftStore::open(
        dir_new.path(),
        RaftStorageOptions {
            max_segment_bytes: 32 * 1024,
            sync_policy: SyncPolicy::Always,
            ..Default::default()
        },
    )
    .unwrap();
    new_store.set_hard_state(1, Some(1)).unwrap();
    for i in 1..=count {
        new_store.append_entries(&[entry(i, 1, &payload)]).unwrap();
    }
    let new_ms = t_new.elapsed().as_secs_f64() * 1000.0;
    let st = new_store.stats();
    let logical_bytes = count * (payload.len() as u64);
    let old_amp = old_physical_bytes as f64 / logical_bytes as f64;
    let new_amp = st.physical_log_bytes_written as f64 / logical_bytes as f64;

    println!(
        "WRITE_AMP_MEASURE count={count} logical_B={logical_bytes} old_written_B={old_physical_bytes} old_amp={old_amp:.2}x old_ms={old_ms:.1} new_written_B={} new_amp={new_amp:.3}x new_ms={new_ms:.1}",
        st.physical_log_bytes_written
    );
    assert!(
        old_amp > 100.0,
        "old JSON rewrite amp should be >100x, got {old_amp}"
    );
    assert!(
        new_amp < 1.25,
        "segmented append amp should be <1.25x, got {new_amp}"
    );
}
