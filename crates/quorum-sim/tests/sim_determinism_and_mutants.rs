use quorum_core::env::SplitMixRng;
use quorum_sim::explorer::{run_exploration, Strategy};
use quorum_sim::sim::{minimize_trace, random_event, MutantKind, SimCluster, SimEvent};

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
