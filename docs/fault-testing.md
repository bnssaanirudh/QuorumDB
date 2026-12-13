# Fault Testing, Linearizability Verification & Simulation Campaign (`Track E`)

QuorumDB combines three independent verification layers:

1. **Deterministic Discrete-Event Cluster Simulator (`crates/quorum-sim/src/sim.rs`)**:
   - Exercises the exact production `RaftNode` + `TxnEngine` inside a seeded priority-queue event loop supporting message delay, reordering, duplication, packet loss, asymmetric network partitions, process crash (`SIGKILL`), restart from durable state, log compaction, and snapshot installation.
   - Paired with `LedgerOracle` (`oracle.rs`) verifying election safety, log matching, committed-value durability, no double-apply, balance conservation, and `ReadBarrierReady` freshness.
2. **Independent Wing & Gong Linearizability Checker (`crates/quorum-sim/src/history_checker.rs`)**:
   - Standalone recursive partial-order DFS verifier (`check_linearizable`) over `(invoke_ns, complete_ns)` concurrent operation histories (`Put`, `Delete`, `Get`, `Batch`).
   - Completely independent of `quorum-core` and `quorum-server`; handles atomic multi-op batches, retry suppression via committed `RequestId`, and ambiguous timeout outcomes (allowing a timed-out op to take effect zero times or once within its open interval).
   - Verified in `e03_linearizability_history` across a live 4-client multi-threaded cluster killing the leader mid-load, and unit-tested against stale-read and torn-batch negative histories (`sim_determinism_and_mutants`).
   - **Scope Boundary:** Proves strict linearizability for small bounded windows (<= ~10 overlapping operations per phase); exact NP-complete DFS cannot scale to thousands of maximally overlapping concurrent events.
3. **Mutant Fault-Discovery Campaign (`artifacts/fault_campaigns/sim_fault_campaign_v030.json`)**:
   - Across 30 seeds × 6 mutant families × 2,400 events (180 runs/strategy):
     - `random`: 5/6 families detected (`46` dev, `7` held-out, median `980` events)
     - `coverage_guided`: 4/6 families detected (`34` dev, `7` held-out, median `980` events)
     - `semantic_obligation_eq1_1`: 5/6 families detected (`31` dev, `6` held-out, median `1,120` events)
   - **Honest Generic Null + Targeted Figure 8 Verification:** `CommitFromPreviousTermDirectly` was **0/30** under generic random/coverage/Eq.1.1 budgets (`2,400` events). To close that gap deterministically, `verify_figure8_commit_from_prev_term_scenario` builds a targeted 5-node Raft Figure 8 partial-suffix scenario proving unmutated QuorumDB remains safe while `CommitFromPreviousTermDirectly` triggers a `log_matching` violation immediately.
