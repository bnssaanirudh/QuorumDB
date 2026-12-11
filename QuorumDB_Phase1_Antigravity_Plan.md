# QuorumDB | Phase 1 engineering execution pack
**Target release:** v0.1.0 — durable single-node LSM key-value storage engine  
**Specification:** QuorumDB Industry Product Specification v2.0, 11 December 2026  
**Owner:** project developer; agent-assisted implementation, independently reviewed  
**Status:** implementation plan, not an implemented or validated database

## 1. Start here

1. Create an empty dedicated workspace named `QuorumDB` or open the intended existing repository after checking its contents and Git remotes. Do not modify unrelated repositories. Keep it private initially if creating a remote; obtain owner approval before publishing, creating paid resources or pushing changes.
2. Put this Markdown file and the existing v2.0 QuorumDB PDF into `docs/spec/`. Open the workspace in Google Antigravity. On Windows, prefer WSL2 Ubuntu and place the project on the Linux filesystem (`~/projects/QuorumDB`), not under `/mnt/c`; confirm WSL availability first. Use native Linux CI as the durability reference platform. Windows native support is not promised in Phase 1.
3. Use plan/artifact review set to always ask, terminal sandbox/review mode, no unrestricted file access. Check tool versions (`rustc -Vv`, `cargo -V`, `git --version`, OS, free disk, RAM); ask before installing missing tools or large downloads. Use stable Rust pinned to the exact installed and CI-tested toolchain, Cargo.lock, rustfmt and Clippy. No GPU or paid cloud required.
4. Paste the master prompt below. Approve the architecture plan before implementation; then run the milestone prompts in order. A separate review agent should challenge each gate. If `/teamwork` is available on your plan, use it with non-overlapping ownership and a separate auditor; otherwise use separate conversations and Git branches. Do not assume plan-specific features are available.
5. At every milestone save the actual command, exit code, commit, test summary and raw logs. Stop if a blocking gate fails. Do not mark this checklist as complete based on generated prose.

## 2. Master prompt (paste into Antigravity)

```text
You are the implementation lead for QuorumDB, a flagship systems engineering product, not a research paper or CRUD wrapper. Read docs/spec/QuorumDB_Phase1_Antigravity_Plan.md and the QuorumDB Industry Product Specification v2.0. The Phase 1 plan is authoritative for scope; record any conflicts as ADRs. Inspect the workspace and actual environment first. Produce a reviewable plan, repository tree, disk-format spec, failure model, test matrix and milestone checklist. Stop for my approval before implementation.

Build v0.1.0: an original Rust single-node persistent LSM key-value engine with checksummed WAL, ordered memtable, immutable SSTables, crash-safe manifest/checkpoint protocol, manual compaction, point reads/range scans, CLI, independent reference-map testing, real SEC filing metadata ingestion, bounded production-derived Twitter cache-trace replay, honest benchmarks, CI and reproducible release instructions. No existing DB library in the core engine. Small reviewed dependencies for checksums, CLI, serialization, logging, testing and locking are allowed; RocksDB or SQLite may be used ONLY as separate benchmark baselines, not as storage backend. Use no placeholders or mocks in the actual storage path. Simulated faults are explicitly test-only. No fabricated metrics, green badges or test logs. Implement each stage in order; run tests and preserve logs; obtain approval at every gate. If network/download/tooling is unavailable, document the blocker and stop the affected gate, never silently substitute synthetic data. No Raft, MVCC, multi-key transaction claims, networking, Kubernetes, frontend or paid resources in Phase 1. Use readable, safe Rust with no unsafe unless separately justified and reviewed. No destructive actions outside the project workspace; no credential collection or remote push without explicit approval. Do not expand scope without an ADR and owner approval.

After each stage report: changed files, design decisions, commands actually executed and exit codes, passed/failed/skipped tests, measured results if any, known defects, and next gate. Preserve evidence in artifacts/ (large/raw data ignored by Git). Require independent reviewer signoff before closing storage correctness gates. End with a reproducible release candidate, NOT a claim of production certification. I should be able to explain every core module myself.
```

## 3. Architecture and fixed decisions

```mermaid
flowchart TD
  CLI[quorum CLI] --> E[Engine API - serialized access]
  E --> W[WAL framed record + sync_all]
  W --> M[Ordered memtable]
  E --> R[Read path: newest visible version]
  M --> R
  S[Immutable sorted SSTables] --> R
  M --> F[Flush to temporary SSTable]
  F --> P[Publish table and manifest durably]
  P --> S
  S --> C[Manual full compaction]
  C --> P
  P --> T[Retire covered WAL and old tables safely]
  W --> REC[Startup validation and replay]
  P --> REC
  REC --> M
```

- Byte-array keys and values; lexicographic ordering of raw bytes; reject empty keys, keys > 4 KiB, values > 1 MiB; bound record allocations before reading. These are initial design limits, not requirements from a formal standard. Empty values are valid. Deletion uses tombstones, never conflates empty bytes with absent keys.
- Monotonic sequence numbers persisted across reopen; highest sequence wins. One process owns the database directory through an advisory exclusive lock; one mutex serializes operations within a process. Document that this is intentionally conservative. No concurrent external writers or distributed coordination.
- Public Rust API: `Engine::open(path, options)`, `put(key,value)`, `get(key) -> Result<Option<Vec<u8>>>`, `delete(key)`, bounded `scan(start_inclusive,end_exclusive,limit)`, `flush()`, `compact()`, `stats()`, `verify()`; `close()` or drop releases lock but is not a substitute for durable acknowledged writes. Typed errors for invalid input, busy lock, I/O, corruption, unsupported format, poisoned engine. Scans materialize bounded results while locked; no persistent snapshots yet.
- `put/delete` success only after the WAL record is written and file sync succeeds, then applied in memory. Any append/sync failure creates an uncertain outcome; poison the instance, prohibit subsequent writes, reopen/recover before use. A crash after durable write but before response can leave an unacknowledged operation present. Do not promise exactly once.
- File layout: `LOCK`, `MANIFEST`, `wal-<generation>.log`, `sst-<id>.sst`, temporary files and optional quarantined diagnostics. Keep temp writes on same filesystem. Specify format versions, little-endian lengths, checksums, sequence ranges, maximum sizes, and rejected corruption cases. No unbounded allocation or silently ignored I/O failures.
- Durability assumption: local Linux filesystem with correct `fsync` and rename semantics and reliable storage; no guarantee against lying disk controllers, power-loss behavior of untested filesystems, media corruption, malicious data modification or network file systems. Process kills are not power-loss tests.

### WAL and recovery contract

Proposed frame: fixed magic/version, record length, sequence, operation tag, key length, value length, bytes, CRC32C covering the encoded header/body (excluding checksum). Specify exact offsets and valid ranges before coding. Verify ordering, overflow, CRC and key/value lengths; unknown version fails closed. Startup recovers only manifest-referenced SSTables and valid WAL records above checkpoint sequence, rejects missing referenced files and structural/checksum corruption. A structurally plausible incomplete final WAL frame may be truncated under exclusive lock and reported; an invalid complete frame, inconsistent interior data or impossible header is a hard error, not an invitation to salvage. Include diagnostic offsets and never auto-repair corrupted committed state. Test every byte truncation boundary for small fixtures. Synchronize the WAL directory entry when a WAL is created.

### Flush and compaction protocol

Use simple frozen memtable flush under the engine lock. Write immutable sorted table temp file, validate and sync file, rename on same filesystem, sync parent directory; then publish a new checksummed/versioned manifest via temp-file sync, atomic rename, directory sync. A manifest records checkpoint sequence and table references; checkpoint advances only when all mutations up to that sequence are included. Preserve the WAL until new manifest and required table files are durable. Rotate WAL using a documented generation protocol: retain old referenced WAL until new WAL is created and durable and manifest records correct generation/coverage; do not leave a crash interval with no recoverable writes. Simplest first implementation may retain WAL rather than reclaim until rotation is separately tested. Never acknowledge a mutation whose log is not discoverable after restart. On manifest publication uncertainty, poison engine and recover instead of guessing. Ignore and report unreferenced temp/orphan files; reclaim only after verifying active manifest and coverage, never delete referenced data. Compaction merges all active SSTables, chooses latest version per key, and retains tombstones by default. Tombstone removal is a separate optimization only when older versions provably cannot reappear from any remaining table/WAL; no snapshots in Phase 1. Make manual full compaction correct before adding thresholds or background workers.

## 4. Suggested repository layout

```text
QuorumDB/
  Cargo.toml                  # workspace
  Cargo.lock
  rust-toolchain.toml
  crates/
    quorum-core/src/          # engine, error, wal, memtable, sstable, manifest, compaction, recovery
    quorum-cli/src/           # executable quorum
    quorum-bench/src/         # replay/bench harness, separate baseline adapters
  tests/                      # process integration tests (or crate-local tests)
  scripts/                    # acquisition, mapping, validation, demo, benchmark report
  docs/
    spec/                     # proposal + this plan
    architecture.md
    disk-format.md
    durability.md
    threat-model.md
    adr/
    data-sources.md
    benchmark-method.md
    runbook.md
  data/                       # raw and processed data gitignored; small permitted test fixtures only
  artifacts/                  # raw logs/metrics gitignored; small summary and manifests retained
  .github/workflows/ci.yml
  .github/workflows/release.yml
  .gitignore
  README.md
  LICENSE                     # confirm license with owner
  CHANGELOG.md
  SECURITY.md
```

## 5. Sequential milestone prompts

| Gate | Work | Exit requirement |
|---|---|---|
| M0 | Environment & architecture | Plan, ADRs, binary format, CI skeleton and baseline build approved |
| M1 | WAL and ordered map | Persistent put/get/delete, exclusive lock, replay and corruption tests |
| M2 | SSTable & manifest | Sorted table reads and ranges, durable flush, checkpoint and rotation tests |
| M3 | Compaction & recovery | Correct merge, tombstone semantics, crash injection and reference-map checks |
| M4 | CLI & real data | Reproducible import and trace replay, provenance, restart verification |
| M5 | Bench & release | Passing CI, honest comparative benchmark, docs, clean-clone reproduction |

### M0 — setup and architecture

```text
Execute M0 only. Check existing workspace, Rust/Cargo/OS/disk/RAM and Git status. Initialize a Rust workspace with core, CLI, benchmark crates, pinned toolchain, Cargo.lock, README, ADRs, typed API, failure assumptions and disk-format design. Create functioning CI for Linux format/lint/build/test jobs, not empty workflow files. Include a minimal real compilation test. Do not create storage stubs marked done. Deliver a plan with explicit WAL generation and manifest crash-ordering diagrams, test matrix and dependency rationale. Run actual baseline checks; present results and stop for review.
```

### M1 — WAL and in-memory index

```text
Implement M1 only. Build bounded, versioned, checksummed WAL encoder/decoder, append + sync before success, BTreeMap memtable, exclusive directory lock, typed errors, startup replay and incomplete-tail policy. Preserve sequence monotonicity; fail closed on complete corrupt frames; poison uncertain writes. Test round-trip binary payloads, overwritten/deleted keys, empty values, rejected bounds, duplicate open, every tail truncation boundary, checksum flips, unsupported versions, short writes/sync errors using an injectable test-only I/O path, and reopen after a real child process kill. Verify with an independent BTreeMap reference model maintained outside engine internals. Run CI commands and provide actual logs, failing seeds, design trade-offs and review diff. Stop at gate.
```

### M2 — immutable tables and checkpoint

```text
Implement M2 only after M1 approval. Define a documented SSTable binary format with sorted records, version/sequence, checksummed blocks, sparse block index and bounded decoding. Add point lookup, merge of memtable and all tables, bounded range scan, immutable table flush, checksummed manifest and durable publication. Test overlapping tables, tombstones, boundary and binary keys, malformed index, corrupt/missing referenced file, restart at each file sync/rename/publication boundary, old and new manifest outcomes, covered-WAL replay and generation rotation if enabled. If rotation cannot be proven safe with tests, retain WAL and report storage overhead. No background compaction yet. Reopen and compare full keyspace against oracle; capture actual results and stop.
```

### M3 — compaction and crash laboratory

```text
Implement M3 only. Manual full compaction using ordered merge and newest sequence, preserving tombstones unless safety is independently established. Publish manifest before retiring old files. Add named test failpoints around append, sync, temporary table write, table rename, manifest write/rename/directory sync, WAL rotation and old-file deletion. Run deterministic injected-error cases and subprocess abrupt-kill cases in temporary directories; never kill unrelated processes. Record seeds, point reached, expected acknowledged set, optional unacknowledged last write, recovered state and violation. Use independent reference-map oracle and exact sorted-state digest. Run randomized histories (target 1,000 seeded histories, report actual count); targeted real process crashes at every implemented crash boundary (target at least 10 repeats per boundary). Do not conflate simulated disk with power loss or claim proof. No acknowledged writes may disappear; invalid corruption must be surfaced. Report failures and block release until fixed.
```

### M4 — CLI and public real data

```text
Implement M4 only. Provide quorum init/put/get/delete/scan/flush/compact/stats/verify; --db path; clear exit codes and structured JSON for scripting, hex/base64 support for binary data, no secret/value logging by default. Create bounded streaming SEC and cache trace acquisition/mapping scripts, checksums and provenance records per Section 6. Run genuine SEC metadata import, query accession keys, update/delete in a separate demo namespace, close/reopen and compare sorted hashes to an independent model. Replay at least a small real production-derived cache trace if source access permits; report actual supported/unsupported operations, timing, key distribution, source hash, mapping caveats and size. Never present synthetic value payloads as real contents. If a data source fails, log the failure and keep real-data gate open. Deliver exact repeatable CLI commands, raw evidence and runbook. Stop for review.
```

### M5 — benchmarks, CI, security and packaging

```text
Implement M5 only. Run predeclared benchmark matrix and comparable baseline(s); measure per-operation latency, throughput, disk and memory on same hardware/settings, save raw JSON/CSV with commit/environment. Add README quickstart, API docs, architecture diagram, disk format, crash assumptions, threat model, dependency license/advisory checks, known limitations, changelog and demonstration script. Complete real GitHub Actions jobs for format/clippy/test/release build; if GitHub remote isn't available, run local equivalents and mark remote CI unverified. Release workflow only on approved tag, publish versioned archive and SHA256 checksums; no automatic deployment or push. Run clean-clone or fresh checkout verification. Provide gate summary with exact measured evidence, failure logs and reproducible commands; leave failed/skipped gates visible. Do not call v0.1.0 production-ready or certified.
```

## 6. Real-world data contract

| Source | Phase 1 use | Limits and honesty |
|---|---|---|
| SEC EDGAR public company submissions API | Real filing metadata, key=`sec:<CIK>:<accession>`, value=canonical JSON including filing date, form, accession and source URL | Public metadata, not financial transactions; follow SEC fair-access policy, identifying User-Agent/contact supplied by owner, cache and rate-limit (initial 1 req/s), bounded retries and response size; never use filing submission API. |
| Twitter anonymized cache trace | Actual production-derived request keys, read/write patterns, sizes and timestamps | CC-BY data attribution per repository; verify license and source URL. Public traces do not contain actual values: deterministic generated value bytes must be labeled; unsupported operations/TTL semantics explicitly mapped or skipped. Not a transactional workload. |
| YCSB-like controlled workload | Reproducible mixed read/write, sequential, skewed and random access tests | Synthetic; do not call it official YCSB unless using actual YCSB harness/config. |

Start SEC with 5 selected companies and at most 1,000 metadata records; scale only after validation. Fetch a bounded trace sample (target 10k first, then 100k supported requests if source and disk budget allow); stream compressed source where possible, do not download whole multi-GB archive blindly, distinguish prefix hash from complete archive hash. Preserve retrieval timestamp, URLs, source attribution, license notes, query parameters, source/derived hashes, row counts, mapping version, excluded records, sample selection and schema. Avoid committing large files or private information. An offline fixture may keep unit tests deterministic but cannot satisfy real-data demonstration.

## 7. Benchmark protocol and measurable gates

- Run a release build; record CPU model, RAM, OS, filesystem/mount, SSD/free disk, Rust version, commit, seed, key/value size, warm-up, operation mix, dataset count, sync mode and concurrency. Use equal durability semantics (per-write sync where supported) and equivalent operations when comparing external engines. Compare against a separately installed RocksDB adapter if available; otherwise explicitly report missing baseline and use a clearly labeled in-memory reference for correctness, not a speed claim.
- Start 10k and 100k records, optional 1M after budget check; keys 16–32 bytes, values 128 B and 1 KiB; read-only, write-only, 80/20 and 50/50 read/write; uniform/skewed; 3+ repetitions if practical; p50/p95/p99 latency, ops/s, elapsed time, peak RSS, DB bytes, WAL/SST bytes and compaction/recovery duration. Measure cold and warm runs distinctly; don't pretend dropping caches without permission. Record actual results, medians and ranges; no guessed charts. Baseline differences must be documented.
- Count logical bytes vs disk writes only when instrumentation supports both; otherwise report storage amplification (`on_disk_bytes / live_logical_bytes`, defined at nonempty steady state), not physical SSD write amplification. Throughput target is exploratory, not a hard gate overriding correctness. The full product's 1k writes/s is a later target; record strict durable single-node performance before tuning.
- Release gates: format/lint/build/tests pass; no detected acknowledged-data losses in bounded tests; no silent corruption acceptance; no duplicate process opens; model comparison passes; actual real data ingested and replay evidence retained or gate explicitly incomplete; bench reproducible; dependencies/security review, docs and fresh checkout run verified. Any skipped test must show why.

## 8. Commands and demonstration contract

The agent must implement the CLI and scripts to match the documented command syntax; these are target commands, not yet executed:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features --locked
cargo build --release --workspace --locked
./target/release/quorum --db ./demo-db init
./target/release/quorum --db ./demo-db put example hello
./target/release/quorum --db ./demo-db get example
./target/release/quorum --db ./demo-db flush
./target/release/quorum --db ./demo-db compact
./target/release/quorum --db ./demo-db verify
./target/release/quorum --db ./demo-db stats --json
```

Implement actual acquisition and benchmark invocations in README (including flags/parameters and expected output schema); run before claiming they work. Use separate disposable database dirs for tests; never destructive cleanup of user data. Evidence bundle: commit SHA, commands/exit codes, test logs, seed list, data manifests, performance JSON/CSV, demo output, architecture/ADR references, explicit failed/skipped gates. Provide `git status`/diff summary. GitHub CI must be observed on the intended commit, not inferred from YAML.

## 9. Independent auditor prompt

```text
Review QuorumDB Phase 1 as an adversarial senior storage engineer. Do not change code until reporting. Inspect the actual source, not README claims. Trace acknowledgement ordering, lock lifetime, record size validation, sequence overflow, WAL discovery and tail recovery, durable manifest and directory sync, crash windows in flush/rotation/compaction, tombstone resurrection, orphan handling and read precedence. Verify tests assert behavior through public APIs, not self-confirming mocks. Run independent randomized operations against a simple reference map and real child-process crash tests. Verify data provenance and benchmark fairness. List P0 data-loss/corruption issues, P1 correctness/security issues, P2 performance/maintainability issues with file/line and reproducible commands. Require fix and rerun evidence; no signoff while P0/P1 remain. Report the exact coverage and limitations of your audit, not a blanket proof.
```

## 10. Owner review and handoff

- Do not parallelize WAL/manifest/compaction design until disk contract is frozen. After M0, independent agent tracks: core storage implementation, reference oracle/QA, CLI/data acquisition and CI/docs. Each owns separate files/branch; no simultaneous edits to shared schemas. Merge through reviewed PRs (or local branches if no remote). Auditor not responsible for authoring the core under review.
- At each gate explain (without reading the generated docs): WAL vs SSTable, why file and directory sync matter, how the engine selects latest versions, why tombstones exist, what crash states are allowed, how your model oracle works, and actual throughput vs durability trade-off. Keep personal contribution record and commit/PR evidence.
- Indicative focused effort: 8–12 working days for a carefully reviewed first release, possibly longer depending on Rust experience, filesystem bugs and trace download availability. Treat gates as dependency order, not a deadline or guaranteed result. Keep DSA time separate.
- Phase 2 may begin only after Phase 1 correctness gates are green and unresolved data/benchmark limitations are recorded; do not claim full product release until later transaction, Raft, security and deployment milestones pass. Phase 1 is a local engine, not a network service or payment system.

## Reference links (checked 11 Dec 2026)

- Antigravity official docs, [agent settings](https://antigravity.google/docs/agent-settings/), [verification and guardrails](https://antigravity.google/docs/learn/verification-and-guardrails/), [teamwork](https://antigravity.google/docs/teamwork/). Teamwork availability varies by plan.
- Rust standard library: [File and sync_all](https://doc.rust-lang.org/std/fs/struct.File.html).
- [Twitter cache traces and attribution](https://github.com/twitter/cache-trace).
- [SEC EDGAR public data APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces), [SEC developer resources and access policy](https://www.sec.gov/about/developer-resources).
- QuorumDB Industry Product Specification v2.0 (previously supplied project PDF). This plan deliberately narrows full product scope; it does not amend later-phase requirements.
