# ADR 0003: Segmented Append-Only Raft Persistence & Streaming `QSNP` Snapshots

- **Status:** Accepted (v0.3.0)
- **Context:** v0.2.0 `PersistentRaftState` serialized the entire `RaftLogEntry` list into `raft_state.json` on every append (`64 MiB` limit, $622.42\times$ measured write amplification at 1,000 entries, unbounded log growth).
- **Decision:** Introduce `crates/quorum-core/src/raft_storage/` separating atomic `"QRHS"` hard state from append-only `"QRLG"` segments, `"QRRM"` manifests, and streaming `"QSNP"` v1 snapshots, while parameterizing `RaftNode<S: RaftLogStore>`. Provide automatic checksum-verified migration from legacy `"QRFT"` (`raft_state.json`) preserving `.v020.bak`.
- **Consequences:** Sequential log append write amplification drops to $1.125\times$, logs exceeding `64 MiB` recover with bounded RAM via sparse segment indexes, and lagging followers catch up over compacted gaps via chunked `InstallSnapshot` RPCs (`256 KiB` chunks).
