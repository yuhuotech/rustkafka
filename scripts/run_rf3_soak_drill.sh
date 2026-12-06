#!/usr/bin/env bash
# Runs a local 3-node RF=3 acks=all (min.insync.replicas=2) crash-recovery & ledger parity drill
# with real SIGKILL fault injection against both a follower node and the active controller leader.
#
# To run a 24h-72h soak on 3 physical Linux servers instead:
#   tests/compat/python/.venv/bin/python scripts/soak_rf3_cluster.py \
#     --mode external \
#     --bootstrap host1:9092,host2:9092,host3:9092 \
#     --duration-secs 259200 \
#     --out-dir ./soak-rf3-72h-results
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${RUSTKAFKA_BIN:-$ROOT_DIR/target/release/rustkafka}"
PYTHON_BIN="${PYTHON_BIN:-$ROOT_DIR/tests/compat/python/.venv/bin/python}"
DURATION_SECS="${DURATION_SECS:-35}"
FLUSH_POLICY="${FLUSH_POLICY:-replicated-async}"

if [[ ! -x "$BIN" ]]; then
  echo "Building release binary rustkafka..."
  cargo build --release --locked --bin rustkafka --manifest-path "$ROOT_DIR/Cargo.toml"
fi
if [[ ! -x "$PYTHON_BIN" ]]; then
  echo "ERROR: Python venv with confluent-kafka not found at $PYTHON_BIN" >&2
  exit 1
fi

exec "$PYTHON_BIN" "$ROOT_DIR/scripts/soak_rf3_cluster.py" \
  --mode local-drill \
  --binary "$BIN" \
  --duration-secs "$DURATION_SECS" \
  --flush-policy "$FLUSH_POLICY" \
  --fault-injection \
  "$@"
