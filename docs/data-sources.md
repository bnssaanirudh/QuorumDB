# Data Sources & Provenance Contract (Gate M4)

Planned real-data integrations per Section 6 of `QuorumDB_Phase1_Antigravity_Plan.md`:

1. **SEC EDGAR public company submissions API** (`sec:<CIK>:<accession>` -> canonical JSON metadata): start with 5 selected companies and `<= 1,000` records, adhering to SEC fair-access User-Agent and rate limits (`1 req/s`).
2. **Twitter anonymized cache trace**: bounded sample (`10k` -> `100k` supported ops), preserving license attribution, source URL, prefix/archive SHA-256 hashes, and explicitly labeling deterministic synthetic value bytes.
3. **YCSB-style synthetic workload**: labeled explicitly as synthetic controlled mix.

All raw and processed datasets remain gitignored under `data/`.
