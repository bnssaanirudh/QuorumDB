# QuorumDB Durability Contract (v0.3.0)

This specification defines what QuorumDB makes durable across process crashes (`SIGKILL`) and node restarts, and where durability boundaries stop.

## Durable Write Paths

| Component | File Format | Flush/Sync Ordering | Recovery Behavior |
|---|---|---|---|
| **Single-Node LSM WAL** | `QWAL` v1 | `BufWriter::flush()` + `File::sync_all()` **before** MemTable mutation or client ack | Clean EOF truncation of incomplete final frame (`truncated_tail_bytes`); interior CRC mismatch fails closed. |
| **SSTable & Engine Manifest** | `QSST` v1 + `QMAN` v1 | Write `sst-*.sst` -> `sync_all()` -> temp `MANIFEST` -> `sync_all()` -> atomic `rename()` -> `sync_dir()` | Missing referenced SSTable or corrupted index/footer fails closed. Unreferenced temp files ignored. |
| **Raft Hard State** | `QRHS` v1 (`raft_hard_state.bin`) | Temp write -> `sync_all()` -> `rename()` -> `sync_dir()` **strictly before** emitting `RequestVoteResp(granted=true)` or acknowledging `AppendEntriesResp` | Guarantees at most one vote per term across crashes. |
| **Segmented Raft Log** | `QRSD` + `QRLG` v1 + `QRRM` v1 | Entries appended + `sync_all()` before leader advances `match_index` or follower acknowledges; conflict truncation uses replacement segment + atomic `QRRM` swap | Torn final `QRLG` frame safely trimmed on startup; interior corruption fails closed. |
| **Raft Snapshots** | `QSNP` v1 + `QRRM` v1 | Temp `.qsnap` streamed + `sync_all()` -> atomic rename -> `QRRM` manifest updated **strictly before** reclaiming covered `QRLG` segments | Interrupted snapshot transfer/creation leaves prior snapshot and retained segments intact. |
| **Applied Index & Request Outcomes** | `s:applied_raft` + `o:<req_id>` | Committed inside **one single `QWAL` `Batch` record** together with user key mutations + `sync_all()` | Eliminates skipped or double-applied entries across full-cluster restarts and snapshot installs. |

## Failure Model & Explicit Assumptions

- Assumes storage hardware and OS kernel honor POSIX `fsync()` (`sync_all()`) and directory rename atomicity once reported without error.
- Does **not** repair silently damaged storage blocks in interior records or SSTables—QuorumDB intentionally **fails closed** with `EngineError::Corruption`.
- Any short write or sync error poisons the open `Engine` handle immediately, halting further mutations until crash recovery.
- Raft majority durability assumes at most $\lfloor (N - 1)/2 \rfloor$ simultaneous node failures in an $N$-node static cluster ($N \in \{1, 3, 5\}$).
