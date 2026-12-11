# ADR-0001: Phase 1 Single-Node LSM Scope

- **Status:** Accepted (Gate M0)
- **Date:** 2026-12-11

## Context
The full QuorumDB v2.0 specification includes Raft replication, bounded request-ID idempotency, and a deterministic fault simulator, while `QuorumDB_Phase1_Antigravity_Plan.md` narrows `v0.1.0` to a single-node durable LSM storage engine.

## Decision
Defer Raft, MVCC snapshots, multi-key transactions, networking, and client SDKs to Phase 2+. Implement `v0.1.0` strictly as `crates/quorum-core`, `crates/quorum-cli`, and `crates/quorum-bench`.

## Consequences
- No distributed or transactional claims are made in `v0.1.0`.
- Phase 2 begins only after Phase 1 gates `M0`–`M5` are closed and audited.
