#!/usr/bin/env bash
set -euo pipefail

DB_DIR="$(mktemp -d)"
trap 'rm -rf "$DB_DIR"' EXIT

BIN="./target/release/quorum"
if [[ ! -x "$BIN" ]]; then
  cargo build --release --workspace --locked
fi

"$BIN" --db "$DB_DIR/demo-db" init
"$BIN" --db "$DB_DIR/demo-db" put example hello
"$BIN" --db "$DB_DIR/demo-db" get example
"$BIN" --db "$DB_DIR/demo-db" --encoding hex put 00ff deadbeef
"$BIN" --db "$DB_DIR/demo-db" --encoding hex get 00ff
"$BIN" --db "$DB_DIR/demo-db" flush
"$BIN" --db "$DB_DIR/demo-db" delete example
"$BIN" --db "$DB_DIR/demo-db" flush
"$BIN" --db "$DB_DIR/demo-db" compact
"$BIN" --db "$DB_DIR/demo-db" verify
"$BIN" --db "$DB_DIR/demo-db" stats --json
