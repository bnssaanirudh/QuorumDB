# Transaction & Idempotency Semantics (`crates/quorum-core/src/txn.rs`)

QuorumDB provides **namespace-scoped atomic multi-key write batches** and **bounded at-most-once duplicate suppression** via client-supplied `RequestId` + SHA-256 `PayloadHash` tokens. QuorumDB does **not** implement interactive multi-statement SQL/MVCC transactions or unbounded exactly-once delivery.

## Keyspace Partitioning

User data and internal Raft/transaction state live in one ordered LSM keyspace separated by single-byte ASCII prefixes (`validate_user_key` rejects reserved prefixes from client mutations):

| Prefix | Namespace Usage | Contents |
|---|---|---|
| `u:<namespace>:<user_key>` | User application keys | Replicated user values (`Put` / `Delete` tombstones) |
| `o:<request_id>` | Transaction outcome records | JSON `PersistedOutcome { payload_hash, applied_sequence, recorded_at_ms }` |
| `s:applied_raft` | Durable Raft apply pointer | `AppliedRaftState { index, term }` updated atomically with every applied log entry |

Namespaces may not contain `:` (`txn_rejects_colon_namespace_and_spoofed_payload_hash`).

## Atomic Application & Restart Recovery

Inside `TxnEngine::apply_committed_raft`, each committed Raft log index executes inside **one atomic `QWAL` `Batch` frame**:

1. Check `s:applied_raft`: if `raft_index <= persisted_applied_index`, skip cleanly (idempotent replay suppression across crashes!). If `raft_index != persisted_applied_index + 1` (gap!), fail closed instead of skipping entries.
2. Check existing `o:<request_id>` (if not expired beyond `retention_window_ms`):
   - Same `payload_hash` -> no user key mutations applied; advance `s:applied_raft` and return original `Committed { applied_sequence }`.
   - Different `payload_hash` -> reject with `RequestIdConflict` while still advancing `s:applied_raft`.
3. For a fresh `RequestId`, write all user operations + `o:<request_id>` + `s:applied_raft` inside **one single checksummed WAL `Batch` record** followed by `sync_all()`.

Because `s:applied_raft` advances atomically with user data and outcome records, whole-cluster restarts initialize `RaftNode::with_applied_index` at the exact durable state-machine boundary—preventing double application, skipped indices, or stale outcomes.

## Compact Wire Encoding (`QRBC`)

Inside Raft log entries (`ReplicatedCommand`), transactions encode in compact binary `"QRBC"` format (`encode_replicated_batch` in `quorum-server/src/node.rs`), avoiding the ~9–12× byte bloat of JSON byte arrays (`Vec<u8>`) while retaining backward decode compatibility for legacy JSON commands.
