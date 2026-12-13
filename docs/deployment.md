# Deployment & Cluster Operations Guide

QuorumDB supports validated static cluster sizes of **1, 3, or 5** members (`crates/quorum-server/src/membership.rs`), supporting both IP literal (`127.0.0.1:7101`) and container DNS (`node2:7102`) peer endpoints via `--peer=id=host:port`.

## Static Membership Guarantees

On startup, `validate_and_persist_membership` verifies:
- `cluster_size` is `1`, `3`, or `5` (2-node and 4-node configurations are rejected).
- `node_id >= 1`, no duplicate peer IDs or duplicate peer endpoints, and local `node_id` is absent from `--peer`.
- On restart, `cluster_id`, `node_id`, and `member_ids` must match persisted `"QRMB"` (`cluster_membership.json`) or startup fails closed.
- Dynamic live membership reconfiguration (joint consensus) is **not** implemented in v0.3.0 (`F03`); resizing clusters requires offline disaster recovery (`quorum restore-cluster`).

## Deployment Topology

```mermaid
flowchart LR
    Operator["Client / Python SDK\n(127.0.0.1:7101..7103 TLS)"] -->|Host-loopback port map| Net["Docker Bridge Network (quorum_cluster)"]
    subgraph Net
        N1["node1 (UID 10001, read-only rootfs)\nmTLS + RBAC"] <-->|mTLS SAN quorumdb-node-*| N2["node2"]
        N2 <--> N3["node3"]
        N1 <--> N3
    end
    Prom["Prometheus + Grafana\n(infra/observability)"] -->|HTTP /metrics + Admin Bearer| Net
```

## Quick Start: Secured Local Docker Compose Deployment

1. Generate ephemeral local CA, node/client mTLS certificates, and randomized RBAC tokens (files go into gitignored paths `infra/certs/` and `infra/.env`):

```sh
python3 scripts/gen_dev_certs.py --out-dir infra/certs --env-out infra/.env --nodes 3
```

2. Launch the hardened 3-node cluster (`no-new-privileges`, non-root `UID 10001`, read-only rootfs, localhost-only published ports, mTLS + RBAC enabled by default):

```sh
docker compose --env-file infra/.env -f infra/docker-compose.yml up -d --build
```

3. Explicit development-only plaintext override (still enforces RBAC tokens):

```sh
docker compose --env-file infra/.env -f infra/docker-compose.yml -f infra/docker-compose.dev.yml up -d --build
```

## Container Hardening Summary (`infra/Dockerfile`)

- Multi-stage build pinned to `rust:1.100.1-bookworm` matching `rust-toolchain.toml` (`--locked`).
- Minimal `debian:bookworm-slim` runtime image with `tini` PID 1 signal handling and `curl` for `HEALTHCHECK` (`GET /health`).
- Non-root user `quorumdb` (`10001:10001`), read-only container filesystem (`tmpfs: /tmp`), dropped Linux capabilities (`cap_drop: ALL`).
- Environment Verification Note: Static Compose configs for both profiles passed validation (`docker compose config --quiet` exit `0`); live container startup could not be executed in the Windows host audit environment because Docker Desktop Engine daemon was not running (container build & startup are validated in `.github/workflows/ci.yml`).
