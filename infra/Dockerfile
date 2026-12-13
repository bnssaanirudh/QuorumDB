# syntax=docker/dockerfile:1.7

FROM node:22-bookworm-slim AS studio-builder
WORKDIR /src/studio-src
COPY studio-src/package*.json ./
RUN npm ci --no-audit --no-fund
COPY studio-src ./
RUN npm run build

FROM rust:1.100.1-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
RUN cargo build --release --locked \
    --bin quorum \
    --bin quorum-server \
    --bin quorum-gateway \
    --bin quorum-bench \
    --bin quorum-sim

COPY web /tmp/web

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 quorumdb \
    && useradd --uid 10001 --gid 10001 --create-home --home-dir /var/lib/quorumdb --shell /usr/sbin/nologin quorumdb \
    && mkdir -p /var/lib/quorumdb/node1 /var/lib/quorumdb/node2 /var/lib/quorumdb/node3 /var/lib/quorumdb/node4 /var/lib/quorumdb/node5 /etc/quorumdb/certs /opt/quorumdb/studio /opt/quorumdb/web \
    && chown -R 10001:10001 /var/lib/quorumdb /etc/quorumdb /opt/quorumdb

WORKDIR /var/lib/quorumdb
COPY --from=builder /app/target/release/quorum /usr/local/bin/quorum
COPY --from=builder /app/target/release/quorum-server /usr/local/bin/quorum-server
COPY --from=builder /app/target/release/quorum-gateway /usr/local/bin/quorum-gateway
COPY --from=builder /app/target/release/quorum-bench /usr/local/bin/quorum-bench
COPY --from=builder /app/target/release/quorum-sim /usr/local/bin/quorum-sim
COPY --from=studio-builder --chown=10001:10001 /src/studio /opt/quorumdb/studio
COPY --from=builder --chown=10001:10001 /tmp/web /opt/quorumdb/web

USER 10001:10001
STOPSIGNAL SIGTERM

HEALTHCHECK --interval=5s --timeout=2s --start-period=5s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${QUORUM_METRICS_PORT:-9101}/health" >/dev/null || exit 1

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/quorum-server"]
