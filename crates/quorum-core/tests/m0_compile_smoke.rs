use quorum_core::memtable::MemValue;
use quorum_core::sstable::write_sstable;
use quorum_core::{Engine, EngineError, EngineOptions, MAX_KEY_BYTES, MAX_VALUE_BYTES};
use tempfile::tempdir;

#[test]
fn api_bounds_and_noop_compaction_on_fresh_db() {
    let dir = tempdir().unwrap();
    let engine = Engine::open(dir.path(), EngineOptions::default()).unwrap();

    // Empty key must be rejected immediately.
    assert!(matches!(
        engine.put(b"", b"val"),
        Err(EngineError::InvalidInput(_))
    ));

    // Oversized key (> 4 KiB) must be rejected immediately.
    let big_key = vec![b'k'; MAX_KEY_BYTES + 1];
    assert!(matches!(
        engine.put(&big_key, b"val"),
        Err(EngineError::InvalidInput(_))
    ));

    // Oversized value (> 1 MiB) must be rejected immediately.
    let big_val = vec![b'v'; MAX_VALUE_BYTES + 1];
    assert!(matches!(
        engine.put(b"valid", &big_val),
        Err(EngineError::InvalidInput(_))
    ));

    // Flush and compact succeed cleanly as no-ops on an empty DB.
    engine.flush().unwrap();
    engine.compact().unwrap();
    assert!(engine.verify().unwrap().ok);
}

#[test]
fn auditor_regressions_options_bounds_lock_mutation_and_sstable_validation() {
    // 1. Out-of-bounds sstable_block_bytes rejected on open.
    let d1 = tempdir().unwrap();
    let bad_opts = EngineOptions {
        sstable_block_bytes: 64 * 1024 * 1024,
        ..EngineOptions::default()
    };
    assert!(matches!(
        Engine::open(d1.path(), bad_opts),
        Err(EngineError::InvalidInput(_))
    ));

    // 2. create_if_missing=false on an existing non-DB dir must not leave LOCK behind.
    let d2 = tempdir().unwrap();
    let no_create = EngineOptions {
        create_if_missing: false,
        ..EngineOptions::default()
    };
    assert!(matches!(
        Engine::open(d2.path(), no_create),
        Err(EngineError::Io { .. })
    ));
    assert!(!d2.path().join("LOCK").exists());

    // 3. write_sstable rejects seq == 0.
    let d3 = tempdir().unwrap();
    let k = b"k".to_vec();
    let v = MemValue::Put {
        sequence: 0,
        value: b"v".to_vec(),
    };
    assert!(matches!(
        write_sstable(&d3.path().join("bad.sst"), 1, [(&k, &v)], 4096),
        Err(EngineError::InvalidInput(_))
    ));
}
