#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

DURATION="${1:-12s}"
cargo build -p perp-engine
rm -rf state/smoke-ledger
exec timeout --preserve-status -s INT -k 2s "$DURATION" env \
  PERP_ENGINE_CONFIG=config/engine.smoke.example.toml \
  RUST_LOG="${SMOKE_RUST_LOG:-error}" \
  ./target/debug/perp-engine
