FROM rust:bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
RUN cargo build --release --locked --bin quorum --bin quorum-server --bin quorum-bench --bin quorum-sim

FROM debian:bookworm-slim
RUN useradd --create-home --shell /usr/sbin/nologin quorumdb
WORKDIR /var/lib/quorumdb
COPY --from=builder /app/target/release/quorum /usr/local/bin/quorum
COPY --from=builder /app/target/release/quorum-server /usr/local/bin/quorum-server
COPY --from=builder /app/target/release/quorum-bench /usr/local/bin/quorum-bench
COPY --from=builder /app/target/release/quorum-sim /usr/local/bin/quorum-sim
USER quorumdb
ENTRYPOINT ["/usr/local/bin/quorum-server"]
