# Raft Consensus Engine (`crates/quorum-core/src/raft.rs`)

QuorumDB implements Raft from scratch inside `crates/quorum-core/src/raft.rs`, parameterized over `RaftLogStore` (`SegmentedRaftStore` in production and `quorum-server`; `PersistentRaftState` legacy store for migration tests).

## Implemented Raft Invariants

1. **Deterministic Environment Abstraction (`env.rs`)**: All time (`MonotonicClock`, `SystemClock`) and jitter (`RngSource`, `SplitMixRng`) flow through explicit traits so identical consensus logic executes in both `quorum-server` and `quorum-sim`.
2. **Leader Election & Log Up-to-Date Restriction**:
   - `RequestVote` grants a vote in `term` iff `candidate_id` matches existing `voted_for` (or `voted_for` is `None`) AND `(candidate_last_log_term, candidate_last_log_index) >= (local_last_log_term, local_last_log_index)`.
   - `current_term` and `voted_for` are persisted and synced (`QRHS`) **before** emitting `RequestVoteResp(vote_granted=true)` so a crash cannot allow a second vote in the same term.
3. **Log Matching & Bounded Replication**:
   - Leaders replicate at most `MAX_APPEND_ENTRIES_PER_RPC = 256` entries or `MAX_APPEND_BATCH_BYTES = 2 MiB` per `AppendEntries` RPC.
   - Followers check `(prev_log_index, prev_log_term)` against retained log entries or `snapshot_meta` boundary; mismatch triggers conflict step-back (`conflict_term` / `conflict_index`) until prefixes align, after which conflicting suffixes are safely truncated via replacement-segment swap.
4. **Figure 8 Commitment Rule**:
   - Leaders advance `commit_index` to `N` **only** when a majority of cluster voters store entry `N` **and `log[N].term == current_term`**. Entries from prior terms are committed indirectly only once a current-term entry (such as the mandatory leader no-op barrier appended upon election) replicates to a majority.
5. **Linearizable Reads via `ReadIndex` (`start_linearizable_read`)**:
   - Only a `Leader` may initiate a read barrier.
   - Multi-node clusters confirm leadership via heartbeat round-trip acknowledgments from a majority of nodes before returning `ReadBarrierReady { read_id, read_index }`, and `TxnEngine` serves the read only after `last_applied >= read_index`. (Single-node `cluster_size == 1` clusters satisfy quorum locally without waiting for non-existent peer acks.)

## Leader Election & Quorum Flow

```mermaid
stateDiagram-v2
    [*] --> Follower: Startup / Recover QRHS + QRLG + QSNP
    Follower --> Candidate: Election timeout elapsed -> term += 1, vote self, persist QRHS
    Candidate --> Follower: Higher term discovered or valid leader AppendEntries
    Candidate --> Candidate: Election timeout split vote -> term += 1
    Candidate --> Leader: Majority RequestVoteResp(granted=true) -> append no-op entry
    Leader --> Follower: Higher term discovered -> fail pending ReadIndex & Commit waiters
```
