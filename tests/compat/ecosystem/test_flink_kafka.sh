#!/usr/bin/env bash
# Real Apache Flink 1.20.1 (KafkaSource + Stateful keyBy.sum + KafkaSink EXACTLY_ONCE 2PC)
# E2E test against RustKafka (runs inside official maven:3.9-eclipse-temurin-17 container).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../../.." && pwd -P)"
RK_BIN="$ROOT_DIR/target/release/rustkafka"
WORK_DIR="$(mktemp -d /tmp/rk-flink-XXXXXX)"
RK_PORT=19892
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
  --cluster-addr "127.0.0.1:19893" \
  --http-addr "127.0.0.1:19894" \
  --no-web-ui >"$WORK_DIR/broker.log" 2>&1 &
RK_PID=$!
for _ in $(seq 1 40); do
  if nc -z 127.0.0.1 "$RK_PORT" 2>/dev/null; then break; fi
  sleep 0.2
done

mkdir -p "$HOME/.m2"
docker run --rm \
  -v "$ROOT_DIR/tests/compat/ecosystem/flink:/project" \
  -v "$HOME/.m2:/root/.m2" \
  -w /project \
  maven:3.9-eclipse-temurin-17 \
  mvn test "-Dbootstrap=host.docker.internal:${RK_PORT}"
