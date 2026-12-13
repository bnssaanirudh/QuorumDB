# Consistency Model & Non-Guarantees

QuorumDB targets **linearizable single-namespace operations and atomic key-value batches** across crash-stop / fail-recovery Raft replicas.

## Guarantees

1. **Linearizable Replicated Writes (`BatchCommit`):** Every acknowledged `BatchCommit` is committed by a Raft majority in the leader's current term, applied atomically in log order via `TxnEngine`, and visible to all subsequent linearizable reads. Unacknowledged or failed writes may have committed (if leader crashed post-quorum); clients must resolve ambiguity using `TxnStatus` or retry with the same `(RequestId, PayloadHash)`.
2. **Linearizable Point Reads (`Get`) & Snapshot Exports (`SnapshotExport` / `SnapshotExportStream`):**
   - Only an active Raft `Leader` accepts linearizable reads and exports.
   - Multi-node clusters confirm leadership via a majority heartbeat round (`ReadIndex` barrier in `RaftNode::start_linearizable_read`) and wait for `last_applied >= read_index` before reading `TxnEngine`.
   - `SnapshotExportStream` acquires `CompactionGate -> ImmutableSnapshotView` at the quorum-confirmed `applied_index`, ensuring concurrent `BatchCommit` writes never produce a torn cross-key mixture in an exported snapshot (verified in `c03_d03_recovery_and_export`).
3. **Bounded Idempotency (`RequestId` + SHA-256 `PayloadHash`):** Retries with an identical `(RequestId, PayloadHash)` within `retention_window_ms` (default 60s) return the original `Committed { applied_sequence }` without re-applying side effects. Reusing a `RequestId` with a different payload fails with `RequestIdConflict`.

## Explicit Non-Guarantees

- **No Multi-Statement Interactive Transactions / MVCC:** Clients cannot `BEGIN`, read, compute, and `COMMIT` across multiple RPCs under snapshot isolation or serializability. Multi-key atomicity applies strictly within a single `BatchCommit` operation array (`MAX_RAFT_TXN_OPS`).
- **No Unbounded Exactly-Once Semantics:** Outcome deduplication records (`o:<request_id>`) expire lazily after `retention_window_ms`; retries arriving after retention expiry execute as new requests.
- **No Byzantine Fault Tolerance:** Nodes and peers must be fail-stop/fail-recovery and mutually authenticated via mTLS. Malicious peers possessing valid cluster CA + peer SAN keys are outside the trust model.
- **No Range-Scan ReadIndex API Exposure:** Only point `Get` and full `SnapshotExport` / `SnapshotExportStream` are exposed as replicated linearizable RPCs.
