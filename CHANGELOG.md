# Changelog

All notable changes to QuorumDB will be documented in this file.

## [0.2.0] - 2026-12-12
### Added
- **Track A P2 Streaming:** Cached `SstReader` handle, `SstRangeIter` lazy block iteration, streaming `Engine::compact` merge, streaming `recover_wal_file`, `MAX_SCAN_LIMIT` enforcement, `.gitignore` rules for release tarballs, and `rustsec/audit-check` job in `.github/workflows/ci.yml`.
- **Phase 2A:** Deterministic `env` traits (`Clock`, `MonotonicClock`, `RngSource`, `SplitMixRng`) and fixed 3-node `RaftNode` state machine with atomic CRC32C persistence, log up-to-date voting, Figure 8 commitment rule, and `ReadIndex` quorum-barrier linearizable reads.
- **Phase 2B:** Atomic WAL `Batch` frames, `TxnEngine` (`RequestId` + SHA-256 `PayloadHash` bounded retention), `quorum-server` (persistent TCP keep-alive & peer connection pool, token auth, HTTP `/health` & `/metrics`, snapshot export/restore), `sdk/python/quorumdb`, and live 3-node failover E2E tests.
- **Phase 3 & 4:** `quorum-sim` deterministic discrete-event fault simulator, independent `LedgerOracle` (including `ReadBarrierReady` linearizability check), trace minimizer, Eq. `1.1` semantic-obligation explorer, 30-seed mutant campaign, and matched `RocksDB 9.11.2` + `etcd 3.7.4` baselines.

## [0.1.0-rc1] - 2026-12-11
### Added
- Phase 1 (`M0`–`M5`) single-node durable LSM storage engine, `quorum` CLI, SEC EDGAR & Twitter trace provenance/replay, benchmark matrix, independent audit P0/P1 fixes, clean-clone verification, and Linux release archive.
