# QuorumDB Phase 1 Disk Format Specification (`M0`)

All multi-byte integers on disk use **little-endian** encoding. Record decoders validate magic, version, and bounds **before allocating**.

## Directory Layout

- `LOCK` — advisory exclusive lock held for the lifetime of an open `Engine`
- `MANIFEST` — active checkpoint sequence, WAL generation, and active SSTable IDs
- `wal-<generation>.log` — append-only write-ahead log (e.g., `wal-00000001.log`)
- `sst-<id>.sst` — immutable sorted string table (e.g., `sst-00000001.sst`)
- `tmp.*` — staging files on the same filesystem, ignored/cleaned after manifest verification

## 1. WAL Frame Format (`wal-<generation>.log`)

| Offset | Size (B) | Field | Valid Range / Value |
|---|---|---|---|
| `0` | `4` | `magic` | `"QWAL"` (`[0x51, 0x57, 0x41, 0x4C]`) |
| `4` | `2` | `version` | `1` (any other value fails closed) |
| `6` | `4` | `record_len` | `17 <= record_len <= 17 + 4096 + 1048576` (header after len + key + value) |
| `10` | `8` | `sequence` | Strictly monotonic `u64` (`>= 1`) |
| `18` | `1` | `op_tag` | `1` = Put, `2` = Delete (tombstone) |
| `19` | `4` | `key_len` | `1 <= key_len <= 4096` |
| `23` | `4` | `val_len` | `0 <= val_len <= 1048576` (`0` for Delete) |
| `27` | `key_len` | `key` | Raw byte slice |
| `27+key_len` | `val_len` | `value` | Raw byte slice |
| `27+key_len+val_len` | `4` | `crc32c` | CRC32C over bytes `[0 .. 27 + key_len + val_len)` |

- **Incomplete final frame:** May be truncated at EOF during startup under exclusive lock and reported in `VerifyReport::truncated_tail_bytes`.
- **Interior corruption / impossible header / bad version:** Hard `EngineError::Corruption` or `EngineError::UnsupportedFormat`; never auto-repaired.

## 2. SSTable Format (`sst-<id>.sst`) — Target M2

- **Data blocks:** Sorted `(key, sequence, op_tag, value)` entries grouped into target `4 KiB` blocks, each ending with a `crc32c: u32`.
- **Sparse index block:** `[first_key, block_offset, block_len]` entries + `crc32c: u32`.
- **Fixed footer (`44 B`):** `magic ("QSST", 4B)`, `version (u16=1)`, `flags (u16=0)`, `index_offset (u64)`, `index_len (u64)`, `min_seq (u64)`, `max_seq (u64)`, `footer_crc32c (u32)`.

## 3. Manifest Format (`MANIFEST`) — M2

- `[0..4]` `magic`: `"QMAN"` (`4 B`)
- `[4..8]` `format_version`: `u32` (`1`, fail closed otherwise)
- `[8..12]` `payload_len`: `u32` (`<= 16 MiB`)
- `[12..12+payload_len]` JSON `ManifestData` (`checkpoint_sequence`, `active_wal_generation`, `next_sstable_id`, `active_sstables`)
- `[12+payload_len..16+payload_len]` `crc32c`: CRC32C over `[0..12+payload_len)`
