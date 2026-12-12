#!/usr/bin/env bash
set -euo pipefail

BIN="./target/release/quorum-server"
if [[ ! -x "$BIN" ]]; then
  cargo build --release --workspace --locked
fi

BASE_DIR="${1:-/tmp/quorum-cluster}"
mkdir -p "$BASE_DIR"/{n1,n2,n3}

"$BIN" --node-id 1 --listen 127.0.0.1:7101 --metrics-addr 127.0.0.1:9101 \
  --peer 2=127.0.0.1:7102 --peer 3=127.0.0.1:7103 --data-dir "$BASE_DIR/n1" &
P1=$!
"$BIN" --node-id 2 --listen 127.0.0.1:7102 --metrics-addr 127.0.0.1:9102 \
  --peer 1=127.0.0.1:7101 --peer 3=127.0.0.1:7103 --data-dir "$BASE_DIR/n2" &
P2=$!
"$BIN" --node-id 3 --listen 127.0.0.1:7103 --metrics-addr 127.0.0.1:9103 \
  --peer 1=127.0.0.1:7101 --peer 2=127.0.0.1:7102 --data-dir "$BASE_DIR/n3" &
P3=$!

trap 'kill $P1 $P2 $P3 2>/dev/null || true' EXIT
echo "Started 3-node cluster (PIDs $P1, $P2, $P3) under $BASE_DIR"
wait
