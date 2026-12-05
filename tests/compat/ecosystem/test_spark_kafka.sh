#!/usr/bin/env bash
# Real Apache Spark 3.5.4 Structured Streaming (spark-sql-kafka-0-10 + Checkpoint Resume + Stateful Aggregation)
# E2E test against RustKafka (runs inside official maven:3.9-eclipse-temurin-17 container).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../../.." && pwd -P)"
RK_BIN="$ROOT_DIR/target/release/rustkafka"
WORK_DIR="$(mktemp -d /tmp/rk-spark-XXXXXX)"
RK_PORT=19992
RK_PID=""

cleanup() {
  if [[ -n "$RK_PID" ]] && kill -0 "$RK_PID" 2>/dev/null; then
    kill "$RK_PID" 2>/dev/null || true
    wait "$RK_PID" 2>/dev/null || true
  fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

"$RK_BIN" start --ephemeral \
  --listen "0.0.0.0:${RK_PORT}" \
  --advertise "host.docker.internal" \
  --cluster-addr "127.0.0.1:19993" \
  --http-addr "127.0.0.1:19994" \
  --no-web-ui >"$WORK_DIR/broker.log" 2>&1 &
RK_PID=$!
for _ in $(seq 1 40); do
  if nc -z 127.0.0.1 "$RK_PORT" 2>/dev/null; then break; fi
  sleep 0.2
done

mkdir -p "$HOME/.m2"
docker run --rm \
  -v "$ROOT_DIR/tests/compat/ecosystem/spark:/project" \
  -v "$HOME/.m2:/root/.m2" \
  -w /project \
  maven:3.9-eclipse-temurin-17 \
  mvn test "-Dbootstrap=host.docker.internal:${RK_PORT}"
