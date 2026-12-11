# Security Policy

## Scope (Phase 1 `v0.1.0`)
Phase 1 is a single-node local storage library and CLI (`quorum`). No network listener or authentication server is shipped in `v0.1.0`.

## Reporting Vulnerabilities
Report disk-corruption, bounds-check bypass, or unsafe memory issues privately to the repository owner before public disclosure.

## Security Controls
- Bounded record/key/value decoding prior to allocation.
- CRC32C verification on WAL frames, SSTable blocks, and manifests.
- Advisory exclusive locking (`LOCK`) on database directories.
- `#![forbid(unsafe_code)]` target unless separately justified by an ADR.
