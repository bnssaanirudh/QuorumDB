# QuorumDB Technical Interview & Design Trade-off Guide (`Track M`)

Concise architectural explanations anchored to actual code paths for engineering interviews.

1. **Why LSM storage was selected (`crates/quorum-core/src/engine.rs`, `wal.rs`, `sstable.rs`):**
   Writes convert random key updates into sequential append-only `"QWAL"` I/O followed by sorted immutable `"QSST"` table flushes, eliminating partial in-place page overwrites on crash. Trade-off: point reads must check MemTable then newest-to-oldest SSTables, and read/space amplification requires background compaction (where RocksDB's compressed blocks beat QuorumDB's uncompressed SSTables by ~6× on disk).

2. **How WAL durability works (`crates/quorum-core/src/wal.rs`):**
   `put`/`delete`/atomic `Batch` serialize records framed with magic `"QWAL"`, version `1`, monotonic sequence, lengths, and trailing CRC32C. Unfinished bytes at EOF truncate cleanly (`recover_wal_file`); interior CRC mismatches fail closed (`EngineError::Corruption`).

3. **Why `fsync` ordering matters (`wal.rs`, `sstable.rs`, `manifest.rs`, `raft_storage/hard_state.rs`):**
   Updating memory or directory pointers before syncing underlying data exposes phantom commits or corrupt references after power loss. QuorumDB flushes & `sync_all()`s WAL before mutating MemTable, `sync_all()`s `sst-*.sst` before temp `MANIFEST` -> `rename()` -> `sync_dir()`, and syncs `"QRHS"` before granting any vote.

4. **How compaction avoids data resurrection (`engine.rs` `Engine::compact`):**
   If compaction discarded a `Delete` tombstone in an intermediate table while an older `Put` remained in an untouched lower SSTable, deleted keys would reappear. QuorumDB keeps tombstones across partial merges and drops tombstones strictly during bottommost merges when no older SSTables remain.

5. **How Raft elects a leader (`crates/quorum-core/src/raft.rs`):**
   Randomized election timeouts (seeded via `RngSource`) trigger follower -> candidate transitions (`term += 1`, vote self, persist `"QRHS"`). Voters grant at most one vote per term only if `(candidate_last_log_term, candidate_last_log_index) >= (local_last_log_term, local_last_log_index)`.

6. **Why majority quorums are necessary (`membership.rs`, `raft.rs`):**
   Any two majorities ($\lfloor N/2 \rfloor + 1$) in a cluster of size $N$ intersect in at least one replica. That overlapping voter ensures at most one leader wins per term and every new leader inherits all previously committed entries.

7. **How Raft prevents conflicting committed histories (`raft.rs` `handle_append_entries`):**
   Each `AppendEntries` verifies `(prev_log_index, prev_log_term)`. If a follower diverges, step-back aligns the common prefix, and `SegmentedRaftStore::truncate_suffix` atomically replaces any conflicting uncommitted suffix via replacement segments before applying leader entries.

8. **Why current-term commitment matters (Figure 8 safety, `raft.rs` & `quorum-sim/src/sim.rs`):**
   Commit advancement requires `log[N].term == current_term` alongside majority replication. Directly committing a prior-term entry that happens to sit on a majority risks being overwritten by a future leader with a higher-term entry (verified deterministically by `verify_figure8_commit_from_prev_term_scenario` catching `CommitFromPreviousTermDirectly`).

9. **How `ReadIndex` supports linearizable reads (`raft.rs`, `txn.rs`, `node.rs`):**
   Followers reject client reads (`not_leader`). Multi-node leaders avoid writing a full Raft log entry for reads: `start_linearizable_read` snapshots `commit_index`, broadcasts a heartbeat round, waits for a majority quorum ack proving leadership hasn't been superseded, then waits for `last_applied >= read_index` before reading `TxnEngine` (or acquiring `ImmutableSnapshotView` for `SnapshotExport`).

10. **How snapshot installation works (`raft_storage/snapshot.rs`, `raft.rs`, `node.rs`):**
    Lagging followers whose `next_index < first_retained_index` receive bounded `MAX_SNAPSHOT_CHUNK_BYTES = 256 KiB` `InstallSnapshot` chunks of `"QSNP"` v1, verify CRC32C + SHA-256 in `SnapshotInstallStaging`, atomically swap a new SSTable + `MANIFEST` (`install_snapshot_from_qsnap`), advance `last_applied` & `compacted_through`, and resume `AppendEntries`.

11. **How ambiguous requests are resolved (`txn.rs`, `sdk/python/quorumdb/__init__.py`):**
    Clients assign deterministic/UUID `RequestId` + SHA-256 `PayloadHash`. If a leader crashes after quorum commit but before replying TCP OK, clients retry (`TxnStatus` or identical `BatchCommit`) against the new leader; `o:<request_id>` persisted in the same WAL `Batch` as the mutation returns `Committed { applied_sequence }` cleanly.

12. **How transaction idempotency works (`txn.rs::apply_committed_raft`):**
    On commit apply, `TxnEngine` checks both `s:applied_raft` (suppressing replay across restarts) and `o:<request_id>` within `retention_window_ms`: identical `PayloadHash` skips mutation and returns prior sequence; altered payload rejects with `RequestIdConflict`.

13. **How network partitions affect availability (`sim.rs`, `f04_static_membership.rs`):**
    Under CAP/PACELC, QuorumDB chooses consistency over minority availability: partitioned minorities (e.g., 1/3 or 2/5 nodes) fail election and reject writes/linearizable reads (`quorum unavailable`), while the majority partition remains available (`3/5` surviving two failures verified in `f04_static_membership.rs`).

14. **How TLS & mTLS protect communication (`crates/quorum-server/src/security.rs`):**
    Rustls encrypts client/peer sockets (`TLS 1.2/1.3`). Peer Raft RPCs always require mTLS and cryptographically verify `quorumdb-node-<from_node>` in the leaf certificate SAN alongside `PeerRaft` Bearer tokens, blocking eavesdropping, MITM, and rogue node-ID spoofing.

15. **Why benchmark fairness matters (`docs/benchmark-method.md`, `quorum-bench`, `rocksdb_baseline.cpp`):**
    Matching `sync=true` durability, separating oracle verification from timed DB loops, aligning election timeouts (`300ms`) and persistent HTTP/TCP connections (`c=1..32`), and disclosing remaining wire protocol/compression differences prevents misleading "microbenchmark hype."

16. **Which design trade-offs remain unresolved (`docs/limitations.md`):**
    No dynamic joint-consensus reconfiguration, no cross-batch MVCC SQL transactions, uncompressed SSTables vs RocksDB, single-host WSL2 evaluation environment, and HTTP `/metrics`/Gateway listeners relying on reverse-proxy TLS outside localhost (upstream gateway->cluster connections already enforce Rustls mTLS).

17. **How QuorumDB Studio, Axum Gateway & Client SDKs avoid web security pitfalls (`crates/quorum-gateway/src/http.rs`, `crates/quorum-client/src/diagnostics.rs`, `studio-src/`):**
    Browsers cannot store secrets safely in `localStorage`/`sessionStorage` without XSS token-theft exposure. `quorum-gateway` exchanges credentials via `POST /v1/auth/session` (validated live via `WireRequest::WhoAmI`), sets an `HttpOnly; SameSite=Strict` opaque session cookie with server-side 256-bit CSRF token validation on mutations, enforces SSRF IP validation on connection diagnostics (blocking cloud metadata `169.254.0.0/16` and non-loopback arbitrary hosts), and streams live cluster telemetry via SSE `/v1/events/stream`.
