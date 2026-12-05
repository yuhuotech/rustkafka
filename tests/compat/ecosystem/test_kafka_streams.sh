#!/usr/bin/env bash
# Official Apache Kafka Streams 3.9.1 (Stateful RocksDB + Repartition + Changelog + EOS v2) E2E test.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../../.." && pwd)"
RK_BIN="$ROOT_DIR/target/release/rustkafka"
WORK_DIR="$(mktemp -d /tmp/rk-streams-XXXXXX)"
RK_PORT=19692
RK_PID=""

cleanup() {
  if [[ -n "$RK_PID" ]] && kill -0 "$RK_PID" 2>/dev/null; then
    kill "$RK_PID" 2>/dev/null || true
    wait "$RK_PID" 2>/dev/null || true
  fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

"$RK_BIN" start --ephemeral --listen "127.0.0.1:${RK_PORT}" --advertise 127.0.0.1 --cluster-addr 127.0.0.1:19693 --http-addr 127.0.0.1:19694 --no-web-ui >"$WORK_DIR/broker.log" 2>&1 &
RK_PID=$!
for _ in $(seq 1 40); do
  if nc -z 127.0.0.1 "$RK_PORT" 2>/dev/null; then break; fi
  sleep 0.2
done

mvn -f "$ROOT_DIR/tests/compat/ecosystem/streams/pom.xml" test "-Dbootstrap=127.0.0.1:${RK_PORT}"
