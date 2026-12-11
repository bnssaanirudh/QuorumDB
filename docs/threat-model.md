# QuorumDB Phase 1 Threat Model

- **Trust boundaries:** Untrusted byte slices passed to CLI/API and potentially truncated or bit-flipped local storage files (`wal-*.log`, `sst-*.sst`, `MANIFEST`).
- **Out of scope in Phase 1:** Network transport, authentication/TLS, multi-tenant isolation, and Byzantine peers (no network server exists in Phase 1).
- **Mitigations:**
  1. Strict length validation before buffer allocation (`MAX_KEY_BYTES = 4096`, `MAX_VALUE_BYTES = 1 MiB`).
  2. CRC32C verification on WAL frames, SSTable blocks/footers, and `MANIFEST`.
  3. Fail-closed parsing on unknown format versions and interior corruption.
  4. Advisory exclusive directory lock (`LOCK`) to prevent multi-process file corruption.
  5. No secret or raw value logging by default in CLI/tracing output.
