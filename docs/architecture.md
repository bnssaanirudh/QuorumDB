# QuorumDB System Architecture (v0.3.0)

QuorumDB is a safe-Rust (`#![forbid(unsafe_code)]`) replicated transactional key-value database combining a custom single-node LSM storage engine with a custom Raft consensus engine, segmented append-only Raft persistence, streaming snapshot compaction/installation, Rustls TLS/mTLS + RBAC security, and deterministic fault simulation.

## Workspace Crate Boundaries

| Crate | Purpose | Key Modules |
|---|---|---|
| `quorum-core` | Storage engine, Raft state machine, segmented Raft persistence, transactional idempotency | `engine.rs`, `wal.rs`, `sstable.rs`, `raft.rs`, `raft_storage/*`, `txn.rs` |
| `quorum-server` | Multi-threaded TCP/TLS server, static membership validation, RBAC, HTTP `/health` & `/metrics` | `node.rs`, `membership.rs`, `security.rs`, `protocol.rs` |
| `quorum-gateway` | HTTP/1.1 REST API (`OpenAPI 3.1`), linearizable paginated Data Explorer, upstream mTLS/leader-caching proxy, and Studio host | `client.rs`, `http.rs`, `main.rs` |
| `quorum-cli` | Single-node DB administration and offline disaster recovery (`restore-cluster`) | `main.rs` |
| `quorum-sim` | Deterministic discrete-event cluster simulator, independent ledger oracle, Wing & Gong linearizability checker | `sim.rs`, `oracle.rs`, `history_checker.rs`, `explorer.rs` |
| `quorum-bench` | SEC EDGAR ingestion, Twitter cache trace replay, matched storage benchmark driver | `main.rs` |
| `sdk/python/quorumdb` | Persistent TCP/TLS Python client SDK with automatic leader discovery, `scan_prefix`, and `RequestId` retry resolution | `__init__.py` |
| `studio/` | Customer-facing Self-Hosted QuorumDB Studio UI (Data Explorer, Cluster Overview, Txns & Snapshots, Onboarding, Session RBAC) | `index.html`, `studio.css`, `studio.js` |

## High-Level System Topology

```mermaid
flowchart LR
    Client["Client / Python SDK (TCP or TLS/mTLS + Bearer Token)"] -->|Length-prefixed WireRequest| Net["quorum-server Listener + RBAC"]
    Studio["QuorumDB Studio / HTTP Client"] -->|HTTP/1.1 REST + Bearer| GW["quorum-gateway (http.rs + ClusterClient)"]
    GW -->|Upstream mTLS + WireRequest| Net
    Net -->|Peer Raft RPCs (Mandatory mTLS SAN check)| Peers["Peer QuorumDB Nodes (1, 3, or 5 Static Members)"]
    Net -->|Client BatchCommit / Get / Scan / SnapshotExport| Coord["RaftNode&lt;SegmentedRaftStore&gt; + TxnEngine"]
    Coord -->|Append / Truncate / Rotate| RaftLog["raft_storage (QRHS + QRLG + QRRM + QSNP)"]
    Coord -->|Atomic WAL Batch + SSTables| LSM["Engine (QWAL + MemTable + QSST + QMAN)"]
    Prom["Prometheus / Control Plane"] -->|HTTP GET /metrics + Bearer| Net
```

## Write Path (`BatchCommit`)

Every client mutation passes validation, idempotency checking, Raft quorum replication, and atomic WAL application before acknowledgment.

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader (quorum-server)
    participant RS as Leader SegmentedRaftStore
    participant F as Follower Majority
    participant SM as Leader TxnEngine (QWAL)

    C->>L: BatchCommit(namespace, request_id, payload_hash, ops, token)
    L->>L: RBAC Write check + validate ops + check existing o:request_id
    L->>L: Encode compact QRBC command & propose to RaftNode
    L->>RS: Append log entry (QRLG + sync)
    L->>F: AppendEntries(prev_log, entries[<=256], leader_commit) over mTLS
    F->>F: Verify prev_log, append/truncate QRLG, persist QRHS, fsync
    F-->>L: AppendEntriesResp(success=true, match_index)
    L->>L: Advance commit_index (current-term majority rule)
    L->>SM: Commit WAL Batch (user keys + o:request_id + s:applied_raft) + sync_all
    L-->>C: TxnResponse(ok=true, Committed{applied_sequence})
```

## Linearizable Read & Snapshot Export Path (`ReadIndex`)

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant F as Followers

    C->>L: Get(key) or SnapshotExportStream
    L->>L: RBAC Read / Admin check; verify role == Leader
    L->>L: Register read_barrier(read_id, commit_index)
    L->>F: Heartbeat AppendEntries broadcast (quorum confirmation)
    F-->>L: AppendEntriesResp(success=true)
    L->>L: Confirm majority acked heartbeat round; wait last_applied >= read_index
    L->>L: Capture ImmutableSnapshotView (export) or TxnEngine.get(u:ns:key)
    L-->>C: Value / Streaming ExportChunks + ExportManifest
```
