#!/usr/bin/env bash
# Fair, reproducible local benchmark comparing RustKafka vs Official Apache Kafka 4.2.2
# using Apache Kafka's own kafka-producer-perf-test.sh and kafka-consumer-perf-test.sh.
# NOTE: Runs on local machine (e.g. macOS ARM64 POSIX I/O); clearly NOT a Linux bare-metal io_uring benchmark.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd -P)"
RK_BIN="$ROOT_DIR/target/release/rustkafka"
WORK_DIR="$(mktemp -d /tmp/rk-perf-compare-XXXXXX)"
KAFKA_IMG="apache/kafka:4.2.2"
KAFKA_CONT="rk-perf-kafka42-$$"
NET_NAME="rk-perf-net-$$"
RK_PORT=19095
RK_PID=""

NUM_RECORDS="${NUM_RECORDS:-200000}"
RECORD_SIZE="${RECORD_SIZE:-1024}"

cleanup() {
  if [[ -n "$RK_PID" ]] && kill -0 "$RK_PID" 2>/dev/null; then
    kill "$RK_PID" 2>/dev/null || true
    wait "$RK_PID" 2>/dev/null || true
  fi
  docker rm -f "$KAFKA_CONT" >/dev/null 2>&1 || true
  docker network rm "$NET_NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

mkdir -p "$WORK_DIR/rkdata"
docker network create "$NET_NAME" >/dev/null

echo "======================================================================"
echo " Local Same-Host Benchmark: RustKafka vs Apache Kafka 4.2.2"
echo " Records: ${NUM_RECORDS} x ${RECORD_SIZE} bytes (~$((NUM_RECORDS * RECORD_SIZE / 1024 / 1024)) MB), 6 partitions"
echo "======================================================================"

# 1. Cold-start & benchmark RustKafka
echo ""
echo "[1/2] Starting RustKafka (release, standalone, POSIX I/O)..."
cat > "$WORK_DIR/rustkafka.toml" <<EOF
mode = "standalone"
node_id = 1
listen_addr = "0.0.0.0:${RK_PORT}"
advertise_host = "host.docker.internal"
cluster_addr = "127.0.0.1:19096"
http_addr = "127.0.0.1:19097"
data_dirs = ["${WORK_DIR}/rkdata"]

[advanced]
flush_policy = "replicated-async"
enable_web_ui = false
EOF

T0=$(python3 -c 'import time; print(int(time.time()*1000))')
"$RK_BIN" start --config "$WORK_DIR/rustkafka.toml" >"$WORK_DIR/rk.log" 2>&1 &
RK_PID=$!
for _ in $(seq 1 100); do
  if nc -z 127.0.0.1 "$RK_PORT" 2>/dev/null; then break; fi
  sleep 0.05
done
T1=$(python3 -c 'import time; print(int(time.time()*1000))')
RK_STARTUP_MS=$((T1 - T0))
echo "  RustKafka cold start: ${RK_STARTUP_MS} ms"

# Create 6-partition topic on RustKafka
docker run --rm --entrypoint /opt/kafka/bin/kafka-topics.sh "$KAFKA_IMG" \
  --bootstrap-server "host.docker.internal:${RK_PORT}" \
  --create --topic perf-bench --partitions 6 --replication-factor 1 >/dev/null

echo "  [RustKafka] Producer perf (acks=1, batch=65536, linger=5ms):"
docker run --rm --entrypoint /opt/kafka/bin/kafka-producer-perf-test.sh "$KAFKA_IMG" \
  --topic perf-bench \
  --num-records "$NUM_RECORDS" \
  --record-size "$RECORD_SIZE" \
  --throughput -1 \
  --producer-props "bootstrap.servers=host.docker.internal:${RK_PORT}" acks=1 batch.size=65536 linger.ms=5 buffer.memory=67108864 \
  | tail -n 1 | sed 's/^/    /'

echo "  [RustKafka] Consumer perf (fetching ${NUM_RECORDS} records):"
docker run --rm --entrypoint /opt/kafka/bin/kafka-consumer-perf-test.sh "$KAFKA_IMG" \
  --bootstrap-server "host.docker.internal:${RK_PORT}" \
  --topic perf-bench \
  --messages "$NUM_RECORDS" \
  --group perf-cons-rk \
  | tail -n 2 | sed 's/^/    /'

RK_RSS_KB=$(ps -o rss= -p "$RK_PID" | tr -d ' ')
echo "  [RustKafka] Process RSS after benchmark: $((RK_RSS_KB / 1024)) MB"

kill "$RK_PID"
wait "$RK_PID" 2>/dev/null || true
RK_PID=""

# 2. Cold-start & benchmark Official Apache Kafka 4.2.2 (KRaft single-node on same Docker network)
echo ""
echo "[2/2] Starting Official Apache Kafka 4.2.2 (KRaft single-node)..."
T2=$(python3 -c 'import time; print(int(time.time()*1000))')
docker run -d --name "$KAFKA_CONT" --network "$NET_NAME" \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://${KAFKA_CONT}:9092" \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@${KAFKA_CONT}:9093" \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  "$KAFKA_IMG" >/dev/null

for _ in $(seq 1 120); do
  if docker exec "$KAFKA_CONT" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${KAFKA_CONT}:9092" --list >/dev/null 2>&1; then
    break
  fi
  sleep 0.25
done
T3=$(python3 -c 'import time; print(int(time.time()*1000))')
KAFKA_STARTUP_MS=$((T3 - T2))
echo "  Apache Kafka 4.2.2 cold start: ${KAFKA_STARTUP_MS} ms"

docker run --rm --network "$NET_NAME" --entrypoint /opt/kafka/bin/kafka-topics.sh "$KAFKA_IMG" \
  --bootstrap-server "${KAFKA_CONT}:9092" \
  --create --topic perf-bench --partitions 6 --replication-factor 1 >/dev/null

echo "  [Apache Kafka 4.2.2] Producer perf (acks=1, batch=65536, linger=5ms):"
docker run --rm --network "$NET_NAME" --entrypoint /opt/kafka/bin/kafka-producer-perf-test.sh "$KAFKA_IMG" \
  --topic perf-bench \
  --num-records "$NUM_RECORDS" \
  --record-size "$RECORD_SIZE" \
  --throughput -1 \
  --producer-props "bootstrap.servers=${KAFKA_CONT}:9092" acks=1 batch.size=65536 linger.ms=5 buffer.memory=67108864 \
  | tail -n 1 | sed 's/^/    /'

echo "  [Apache Kafka 4.2.2] Consumer perf (fetching ${NUM_RECORDS} records):"
docker run --rm --network "$NET_NAME" --entrypoint /opt/kafka/bin/kafka-consumer-perf-test.sh "$KAFKA_IMG" \
  --bootstrap-server "${KAFKA_CONT}:9092" \
  --topic perf-bench \
  --messages "$NUM_RECORDS" \
  --group perf-cons-kafka \
  | tail -n 2 | sed 's/^/    /'

KAFKA_MEM=$(docker stats --no-stream --format '{{.MemUsage}}' "$KAFKA_CONT")
echo "  [Apache Kafka 4.2.2] Container MemUsage after benchmark: ${KAFKA_MEM}"
echo "======================================================================"
