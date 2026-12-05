#!/usr/bin/env bash
# Real Apache Kafka Connect Distributed Worker (connect-distributed.sh + REST API + FileStream Source/Sink)
# E2E test against RustKafka.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../../.." && pwd)"
RK_BIN="$ROOT_DIR/target/release/rustkafka"
WORK_DIR="$(mktemp -d /tmp/rk-connect-XXXXXX)"
CONNECT_CONTAINER="rk-connect-dist-$$"
RK_PORT=19792
REST_PORT=18083
RK_PID=""

cleanup() {
  docker rm -f "$CONNECT_CONTAINER" >/dev/null 2>&1 || true
  if [[ -n "$RK_PID" ]] && kill -0 "$RK_PID" 2>/dev/null; then
    kill "$RK_PID" 2>/dev/null || true
    wait "$RK_PID" 2>/dev/null || true
  fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

mkdir -p "$WORK_DIR/work"
chmod 777 "$WORK_DIR/work"

# Write initial 15 source records
for i in $(seq 1 15); do
  echo "connect-batch1-record-${i}" >> "$WORK_DIR/work/source.txt"
done
touch "$WORK_DIR/work/sink.txt"
chmod 666 "$WORK_DIR/work/source.txt" "$WORK_DIR/work/sink.txt"

echo "[1/5] Starting RustKafka listening on 0.0.0.0:${RK_PORT} (advertise=host.docker.internal)..."
"$RK_BIN" start --ephemeral \
  --listen "0.0.0.0:${RK_PORT}" \
  --advertise "host.docker.internal" \
  --cluster-addr "127.0.0.1:19793" \
  --http-addr "127.0.0.1:19794" \
  --no-web-ui >"$WORK_DIR/broker.log" 2>&1 &
RK_PID=$!
for _ in $(seq 1 40); do
  if nc -z 127.0.0.1 "$RK_PORT" 2>/dev/null; then break; fi
  sleep 0.2
done

cat > "$WORK_DIR/work/connect-distributed.properties" <<EOF
bootstrap.servers=host.docker.internal:${RK_PORT}
group.id=rk-connect-distributed-cluster
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
offset.storage.topic=connect-offsets
offset.storage.replication.factor=1
offset.storage.partitions=3
config.storage.topic=connect-configs
config.storage.replication.factor=1
status.storage.topic=connect-status
status.storage.replication.factor=1
status.storage.partitions=3
offset.flush.interval.ms=500
listeners=HTTP://0.0.0.0:8083
rest.advertised.host.name=127.0.0.1
rest.advertised.port=8083
plugin.path=/opt/kafka/libs
EOF

echo "[2/5] Starting real Apache Kafka 3.9.2 connect-distributed.sh container..."
docker run -d --name "$CONNECT_CONTAINER" \
  -p "127.0.0.1:${REST_PORT}:8083" \
  -v "$WORK_DIR/work:/work" \
  --entrypoint /opt/kafka/bin/connect-distributed.sh \
  apache/kafka:3.9.2 /work/connect-distributed.properties >/dev/null

for _ in $(seq 1 60); do
  if curl -sf "http://127.0.0.1:${REST_PORT}/connectors" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
if ! curl -sf "http://127.0.0.1:${REST_PORT}/connectors" >/dev/null 2>&1; then
  echo "ERROR: Kafka Connect worker failed to start:"
  docker logs "$CONNECT_CONTAINER" | tail -n 60
  exit 1
fi
echo "  Kafka Connect Distributed Worker REST API is UP!"

echo "[3/5] Deploying FileStreamSourceConnector & FileStreamSinkConnector via Connect REST API..."
curl -sf -X POST -H "Content-Type: application/json" \
  "http://127.0.0.1:${REST_PORT}/connectors" \
  -d '{
    "name": "rk-file-source",
    "config": {
      "connector.class": "org.apache.kafka.connect.file.FileStreamSourceConnector",
      "tasks.max": "1",
      "file": "/work/source.txt",
      "topic": "connect-e2e-stream"
    }
  }' >/dev/null

curl -sf -X POST -H "Content-Type: application/json" \
  "http://127.0.0.1:${REST_PORT}/connectors" \
  -d '{
    "name": "rk-file-sink",
    "config": {
      "connector.class": "org.apache.kafka.connect.file.FileStreamSinkConnector",
      "tasks.max": "1",
      "file": "/work/sink.txt",
      "topics": "connect-e2e-stream"
    }
  }' >/dev/null

echo "[4/5] Verifying connector RUNNING status & batch-1 end-to-end flow (15 lines)..."
for _ in $(seq 1 30); do
  COUNT="$(wc -l < "$WORK_DIR/work/sink.txt" | tr -d ' ')"
  if [[ "$COUNT" -ge 15 ]]; then break; fi
  sleep 0.5
done

SRC_STATUS="$(curl -sf "http://127.0.0.1:${REST_PORT}/connectors/rk-file-source/status")"
SNK_STATUS="$(curl -sf "http://127.0.0.1:${REST_PORT}/connectors/rk-file-sink/status")"
echo "  Source status: $SRC_STATUS"
echo "  Sink status:   $SNK_STATUS"
echo "$SRC_STATUS" | grep -q '"state":"RUNNING"'
echo "$SNK_STATUS" | grep -q '"state":"RUNNING"'

echo "[5/5] Appending 10 live lines & verifying continuous streaming + exact content match (25/25 lines)..."
for i in $(seq 1 10); do
  echo "connect-batch2-live-${i}" >> "$WORK_DIR/work/source.txt"
done
for _ in $(seq 1 30); do
  COUNT="$(wc -l < "$WORK_DIR/work/sink.txt" | tr -d ' ')"
  if [[ "$COUNT" -ge 25 ]]; then break; fi
  sleep 0.5
done

diff -u "$WORK_DIR/work/source.txt" "$WORK_DIR/work/sink.txt"
echo "  [OK] All 25/25 lines streamed source.txt -> RustKafka -> sink.txt identically!"
echo "=== REAL APACHE KAFKA CONNECT DISTRIBUTED WORKER E2E TEST PASSED ==="
