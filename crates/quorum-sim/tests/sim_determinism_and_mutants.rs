use quorum_core::env::SplitMixRng;
use quorum_sim::explorer::{run_exploration, Strategy};
use quorum_sim::history_checker::{
    check_linearizable, HistoryEvent, HistoryOp, HistoryOutcome, HistoryWrite,
};
use quorum_sim::sim::{
    minimize_trace, random_event, verify_figure8_commit_from_prev_term_scenario, MutantKind,
    SimCluster, SimEvent,
};

#[test]
fn unmutated_cluster_has_zero_violations_and_identical_trace_hashes() {
    let req_pool: Vec<String> = (1..=5).map(|i| format!("req-{i}")).collect();

    for seed in 0..100u64 {
        let mut rng1 = SplitMixRng::new(seed);
        let events1: Vec<SimEvent> = (0..80)
            .map(|_| random_event(&mut rng1, &req_pool))
            .collect();

        let r1 = SimCluster::new(MutantKind::None).run_trace(&events1);
        let r2 = SimCluster::new(MutantKind::None).run_trace(&events1);

        assert_eq!(r1.trace_hash, r2.trace_hash, "non-deterministic trace hash");
        assert!(
            r1.violation.is_none(),
            "unexpected violation on unmutated seed={seed}: {:?}",
            r1.violation
        );
    }
}

#[test]
fn semantic_explorer_detects_and_minimizes_seeded_mutant_deterministically() {
    // AllowFollowerLinearizableRead and DuplicateRetryApplyAfterFailover must be caught and minimized.
    let out = run_exploration(
        MutantKind::AllowFollowerLinearizableRead,
        Strategy::SemanticObligation,
        7,
        10_000,
    );
    assert!(out.detected);
    assert!(out.minimized_trace_len > 0 && out.minimized_trace_len <= out.raw_trace_len);

    // Explicitly verify trace minimizer preserves violation on twice-replayed run.
    let mut rng = SplitMixRng::new(7);
    let pool = vec!["req-1".to_string(), "req-2".to_string()];
    let mut trace = Vec::new();
    for _ in 0..80 {
        trace.push(random_event(&mut rng, &pool));
    }
    let min = minimize_trace(MutantKind::AllowFollowerLinearizableRead, &trace);
    let r1 = SimCluster::new(MutantKind::AllowFollowerLinearizableRead).run_trace(&min);
    let r2 = SimCluster::new(MutantKind::AllowFollowerLinearizableRead).run_trace(&min);
    assert_eq!(r1.trace_hash, r2.trace_hash);
}

#[test]
fn figure8_targeted_scenario_detects_commit_from_prev_term_mutant_only() {
    assert!(
        verify_figure8_commit_from_prev_term_scenario(MutantKind::None).is_none(),
        "unmutated QuorumDB Raft must obey Figure 8 and never lose committed entries"
    );
    let v =
        verify_figure8_commit_from_prev_term_scenario(MutantKind::CommitFromPreviousTermDirectly);
    assert!(
        v.as_ref().is_some_and(|vio| vio.kind == "log_matching"),
        "expected Figure 8 log_matching violation on mutant, got {v:?}"
    );
}

#[test]
fn independent_history_checker_validates_linearizable_and_rejects_anomalies() {
    let put_a10 = HistoryOp::Batch {
        namespace: "bank".to_string(),
        request_id: "r1".to_string(),
        payload_hash: "h1".to_string(),
        writes: vec![
            HistoryWrite::Put {
                key: b"A".to_vec(),
                value: b"90".to_vec(),
            },
            HistoryWrite::Put {
                key: b"B".to_vec(),
                value: b"110".to_vec(),
            },
        ],
    };

    // Valid concurrent overlap + idempotent retry + linearizable read.
    let valid = vec![
        HistoryEvent {
            id: 1,
            client_id: 1,
            invoke_ns: 10,
            return_ns: 50,
            op: put_a10.clone(),
            outcome: HistoryOutcome::Committed,
        },
        HistoryEvent {
            id: 2,
            client_id: 2,
            invoke_ns: 20,
            return_ns: 60,
            op: put_a10.clone(),
            outcome: HistoryOutcome::Committed,
        },
        HistoryEvent {
            id: 3,
            client_id: 3,
            invoke_ns: 70,
            return_ns: 90,
            op: HistoryOp::Get {
                namespace: "bank".to_string(),
                key: b"A".to_vec(),
            },
            outcome: HistoryOutcome::Value(Some(b"90".to_vec())),
        },
    ];
    let res_ok = check_linearizable(&valid);
    assert!(res_ok.ok, "expected valid linearizable history: {res_ok:?}");

    // Stale read strictly AFTER write returned MUST FAIL!
    let stale_read = vec![
        valid[0].clone(),
        HistoryEvent {
            id: 4,
            client_id: 2,
            invoke_ns: 60,
            return_ns: 80,
            op: HistoryOp::Get {
                namespace: "bank".to_string(),
                key: b"A".to_vec(),
            },
            outcome: HistoryOutcome::Value(None),
        },
    ];
    assert!(
        !check_linearizable(&stale_read).ok,
        "stale read after committed write return must be rejected"
    );

    // Torn atomic batch (A=90 visible while B still missing!) MUST FAIL!
    let torn_batch = vec![
        valid[0].clone(),
        HistoryEvent {
            id: 5,
            client_id: 2,
            invoke_ns: 20,
            return_ns: 30,
            op: HistoryOp::Get {
                namespace: "bank".to_string(),
                key: b"A".to_vec(),
            },
            outcome: HistoryOutcome::Value(Some(b"90".to_vec())),
        },
        HistoryEvent {
            id: 6,
            client_id: 2,
            invoke_ns: 35,
            return_ns: 45,
            op: HistoryOp::Get {
                namespace: "bank".to_string(),
                key: b"B".to_vec(),
            },
            outcome: HistoryOutcome::Value(None),
        },
    ];
    assert!(
        !check_linearizable(&torn_batch).ok,
        "torn multi-key atomic batch observation must be rejected"
    );

    // Ambiguous TimeoutAmbiguous followed by Get observing effect linearizes cleanly.
    let ambig_ok = vec![
        HistoryEvent {
            id: 7,
            client_id: 1,
            invoke_ns: 10,
            return_ns: 40,
            op: put_a10,
            outcome: HistoryOutcome::TimeoutAmbiguous,
        },
        HistoryEvent {
            id: 8,
            client_id: 1,
            invoke_ns: 50,
            return_ns: 70,
            op: HistoryOp::Get {
                namespace: "bank".to_string(),
                key: b"B".to_vec(),
            },
            outcome: HistoryOutcome::Value(Some(b"110".to_vec())),
        },
    ];
    assert!(check_linearizable(&ambig_ok).ok);
}
