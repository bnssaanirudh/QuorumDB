# Changelog

All notable changes to QuorumDB will be documented in this file.

## [0.1.0-rc1] - 2026-12-11
### Added
- **M0:** Isolated workspace (`quorum-core`, `quorum-cli`, `quorum-bench`), pinned Rust `1.100.1`, `Cargo.lock`, ADRs, threat model, disk format spec, and Linux CI/release workflows.
- **M1:** CRC32C-framed WAL encoder/decoder, advisory `LOCK`, `BTreeMap` memtable, poison-on-error semantics, byte-by-byte tail truncation and bit-flip tests, `BTreeMap` proptest oracle, and child-process `SIGKILL` tests.
- **M2:** Sorted SSTable writer/reader with sparse index and 44-byte footer, CRC32C-checked `MANIFEST`, durable flush + WAL rotation, k-way merge `scan`, and crash-boundary failpoint tests.
- **M3:** Manual full compaction preserving tombstones, 11 named failpoints across WAL/flush/manifest/compaction/retirement, 1,000-seed randomized history oracle, and 110 real subprocess `SIGKILL` crash tests (`11 boundaries × 10 repeats`).
- **M4:** Full `quorum` CLI (`--encoding utf8|hex|base64`, `--json`, exit codes `0/2/3/4/5`), real SEC EDGAR ingestion (1,000 records), and bounded Twitter `cluster026` cache-trace replay.
- **M5:** Multi-repetition benchmark matrix harness (`quorum-bench bench`), demo/benchmark runner scripts, dependency/license review, and clean-clone verification.
