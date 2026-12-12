use quorum_core::txn::{sha256_hex, PayloadHash, RequestId, RequestStatus, TxnEngine, TxnRequest};
use quorum_core::types::WriteOp;
use quorum_core::{Engine, EngineError, EngineOptions};
use tempfile::tempdir;

#[test]
fn sha256_matches_nist_vector() {
    assert_eq!(
        sha256_hex(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn atomic_batch_idempotency_across_flush_compact_reopen_and_expiry() {
    let dir = tempdir().unwrap();

    // Seed initial balances A=100, B=100.
    {
        let db = Engine::open(dir.path(), EngineOptions::default()).unwrap();
        let txn = TxnEngine::new(db, 10_000);

        let init_ops = vec![
            WriteOp::Put {
                key: b"A".to_vec(),
                value: b"100".to_vec(),
            },
            WriteOp::Put {
                key: b"B".to_vec(),
                value: b"100".to_vec(),
            },
        ];
        let init_req = TxnRequest {
            namespace: "ledger".to_string(),
            request_id: RequestId("req-init".to_string()),
            payload_hash: PayloadHash::compute_for_ops("ledger", &init_ops).unwrap(),
            operations: init_ops,
        };
        assert!(matches!(
            txn.apply_committed(&init_req, 1_000).unwrap(),
            RequestStatus::Committed { .. }
        ));

        // Transfer 10 from A to B with request ID 42 (worked example from Section 1.11).
        let xfer_ops = vec![
            WriteOp::Put {
                key: b"A".to_vec(),
                value: b"90".to_vec(),
            },
            WriteOp::Put {
                key: b"B".to_vec(),
                value: b"110".to_vec(),
            },
        ];
        let xfer_hash = PayloadHash::compute_for_ops("ledger", &xfer_ops).unwrap();
        let xfer_req = TxnRequest {
            namespace: "ledger".to_string(),
            request_id: RequestId("req-42".to_string()),
            payload_hash: xfer_hash.clone(),
            operations: xfer_ops,
        };
        let first_status = txn.apply_committed(&xfer_req, 2_000).unwrap();

        // Replay same ID in memory -> identical status, no second debit.
        assert_eq!(txn.apply_committed(&xfer_req, 2_500).unwrap(), first_status);
        assert_eq!(txn.get("ledger", b"A").unwrap(), Some(b"90".to_vec()));
        assert_eq!(txn.get("ledger", b"B").unwrap(), Some(b"110".to_vec()));

        // Flush + second batch + compact, then reopen and replay req-42 again!
        txn.engine().flush().unwrap();
        let extra_ops = vec![WriteOp::Put {
            key: b"C".to_vec(),
            value: b"50".to_vec(),
        }];
        let extra_req = TxnRequest {
            namespace: "ledger".to_string(),
            request_id: RequestId("req-43".to_string()),
            payload_hash: PayloadHash::compute_for_ops("ledger", &extra_ops).unwrap(),
            operations: extra_ops,
        };
        txn.apply_committed(&extra_req, 3_000).unwrap();
        txn.engine().flush().unwrap();
        txn.engine().compact().unwrap();
    }

    // Reopen after flush + compaction.
    let db2 = Engine::open(dir.path(), EngineOptions::default()).unwrap();
    let txn2 = TxnEngine::new(db2, 10_000);

    let xfer_ops = vec![
        WriteOp::Put {
            key: b"A".to_vec(),
            value: b"90".to_vec(),
        },
        WriteOp::Put {
            key: b"B".to_vec(),
            value: b"110".to_vec(),
        },
    ];
    let xfer_hash = PayloadHash::compute_for_ops("ledger", &xfer_ops).unwrap();
    let xfer_req = TxnRequest {
        namespace: "ledger".to_string(),
        request_id: RequestId("req-42".to_string()),
        payload_hash: xfer_hash.clone(),
        operations: xfer_ops,
    };

    // Within retention (t = 5_000 <= 2_000 + 10_000): returns Committed, never duplicates!
    assert!(matches!(
        txn2.apply_committed(&xfer_req, 5_000).unwrap(),
        RequestStatus::Committed { .. }
    ));
    assert_eq!(txn2.get("ledger", b"A").unwrap(), Some(b"90".to_vec()));
    assert_eq!(txn2.get("ledger", b"B").unwrap(), Some(b"110".to_vec()));

    // Mismatched payload under req-42 is rejected.
    let bad_ops = vec![WriteOp::Put {
        key: b"A".to_vec(),
        value: b"80".to_vec(),
    }];
    let bad_req = TxnRequest {
        namespace: "ledger".to_string(),
        request_id: RequestId("req-42".to_string()),
        payload_hash: PayloadHash::compute_for_ops("ledger", &bad_ops).unwrap(),
        operations: bad_ops,
    };
    assert!(matches!(
        txn2.apply_committed(&bad_req, 5_000),
        Err(EngineError::PayloadMismatch)
    ));

    // Past retention (t = 20_000 > 2_000 + 10_000): returns UnknownOrExpired, never re-executes!
    assert_eq!(
        txn2.resolve_status(&RequestId("req-42".to_string()), &xfer_hash, 20_000)
            .unwrap(),
        RequestStatus::UnknownOrExpired
    );
    assert_eq!(
        txn2.apply_committed(&xfer_req, 20_000).unwrap(),
        RequestStatus::UnknownOrExpired
    );
}

#[test]
fn txn_rejects_colon_namespace_and_spoofed_payload_hash() {
    let dir = tempdir().unwrap();
    let db = Engine::open(dir.path(), EngineOptions::default()).unwrap();
    let txn = TxnEngine::new(db, 10_000);

    assert!(matches!(
        txn.get("ns1:sub", b"k"),
        Err(EngineError::InvalidInput(_))
    ));
    assert!(matches!(
        txn.scan_namespace("ns1:sub", 10),
        Err(EngineError::InvalidInput(_))
    ));

    let bad_req = TxnRequest {
        namespace: "ledger".to_string(),
        request_id: RequestId("spoofed-hash".to_string()),
        payload_hash: PayloadHash("deadbeef".to_string()),
        operations: vec![WriteOp::Put {
            key: b"A".to_vec(),
            value: b"1".to_vec(),
        }],
    };
    assert!(matches!(
        txn.apply_committed(&bad_req, 1_000),
        Err(EngineError::PayloadMismatch)
    ));
}
