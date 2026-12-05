#!/usr/bin/env bash
# Real S3-compatible server (Versity S3 Gateway) KIP-405 Tiered Storage E2E test.
# Verifies:
#   1. Native Rust AWS SigV4 PUT/GET against a real strict SigV4 S3 server (VersityGW)
#   2. Automatic sealed segment upload & local segment physical eviction
#   3. Transparent Kafka client Fetch from offset 0 spanning S3 cold + local hot segments
#   4. Full broker restart durability & ListOffsets(EARLIEST) + Fetch(0) from S3 after restart
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../../.." && pwd)"
RK_BIN="$ROOT_DIR/target/release/rustkafka"
PY_BIN="$ROOT_DIR/tests/compat/python/.venv/bin/python"
WORK_DIR="$(mktemp -d /tmp/rk-real-s3-XXXXXX)"
S3_DATA="$WORK_DIR/s3data"
RK_DATA="$WORK_DIR/rkdata"
S3_CONTAINER="rk-versity-s3-$$"
S3_PORT=17070
RK_PORT=19292
RK_PID=""

cleanup() {
  if [[ -n "$RK_PID" ]] && kill -0 "$RK_PID" 2>/dev/null; then
    kill "$RK_PID" 2>/dev/null || true
    wait "$RK_PID" 2>/dev/null || true
  fi
  docker rm -f "$S3_CONTAINER" >/dev/null 2>&1 || true
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

mkdir -p "$S3_DATA" "$RK_DATA"
chmod 777 "$S3_DATA"

echo "[1/5] Starting real VersityGW S3 server (port $S3_PORT)..."
docker run -d --name "$S3_CONTAINER" \
  -p "127.0.0.1:${S3_PORT}:7070" \
  -e ROOT_ACCESS_KEY_ID=rkadmin \
  -e ROOT_SECRET_ACCESS_KEY=rksecretkey123 \
  -e VGW_REGION=us-east-1 \
  -v "$S3_DATA:/data" \
  ghcr.io/versity/versitygw:latest posix /data >/dev/null

# Wait for S3 server and create bucket via real AWS SigV4 PUT
"$PY_BIN" - "$S3_PORT" <<'PY'
import datetime, hashlib, hmac, socket, sys, time, urllib.request, urllib.error

port = int(sys.argv[1])
for _ in range(40):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            break
    except OSError:
        time.sleep(0.25)
else:
    raise SystemExit("VersityGW failed to start")

def sigv4_put_bucket(bucket):
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    host = f"127.0.0.1:{port}"
    uri = f"/{bucket}"
    payload_hash = hashlib.sha256(b"").hexdigest()
    canonical_headers = f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_req = f"PUT\n{uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    scope = f"{date_stamp}/us-east-1/s3/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(canonical_req.encode()).hexdigest()}"
    def sign(k, m): return hmac.new(k, m.encode(), hashlib.sha256).digest()
    k = sign(sign(sign(sign(b"AWS4rksecretkey123", date_stamp), "us-east-1"), "s3"), "aws4_request")
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    auth = f"AWS4-HMAC-SHA256 Credential=rkadmin/{scope}, SignedHeaders={signed_headers}, Signature={sig}"
    req = urllib.request.Request(f"http://{host}{uri}", method="PUT", data=b"", headers={
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
        "Authorization": auth,
    })
    with urllib.request.urlopen(req, timeout=5) as resp:
        assert 200 <= resp.status < 300, f"unexpected status {resp.status}"

sigv4_put_bucket("rustkafka-tiered")
print("  Created bucket 'rustkafka-tiered' via AWS SigV4 PUT")
PY

cat > "$WORK_DIR/rustkafka.toml" <<EOF
mode = "standalone"
node_id = 1
listen_addr = "127.0.0.1:${RK_PORT}"
advertise_host = "127.0.0.1"
cluster_addr = "127.0.0.1:19293"
http_addr = "127.0.0.1:19294"
data_dirs = ["${RK_DATA}"]

[advanced]
segment_size = "2KB"
enable_web_ui = false

[tiered_storage]
enabled = true
backend = "s3"
s3_endpoint = "http://127.0.0.1:${S3_PORT}"
s3_bucket = "rustkafka-tiered"
s3_region = "us-east-1"
s3_prefix = "segments"
s3_access_key = "rkadmin"
s3_secret_key = "rksecretkey123"
offload_interval_ms = 500
EOF

start_broker() {
  "$RK_BIN" start --config "$WORK_DIR/rustkafka.toml" >"$WORK_DIR/broker.log" 2>&1 &
  RK_PID=$!
  "$PY_BIN" - "$RK_PORT" <<'PY'
import socket, sys, time
port = int(sys.argv[1])
for _ in range(40):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            sys.exit(0)
    except OSError:
        time.sleep(0.25)
raise SystemExit("RustKafka failed to start")
PY
}

echo "[2/5] Starting RustKafka with S3 tiered storage enabled..."
start_broker

echo "[3/5] Producing 30 records across multiple 2KB segments & waiting for real S3 offload + local eviction..."
"$PY_BIN" - "$RK_PORT" "$S3_DATA" "$RK_DATA" <<'PY'
import glob, os, sys, time
from confluent_kafka import Producer, Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

port, s3_data, rk_data = sys.argv[1], sys.argv[2], sys.argv[3]
bootstrap = f"127.0.0.1:{port}"
topic = "s3-tiered-e2e"

admin = AdminClient({"bootstrap.servers": bootstrap})
fs = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1, config={
    "remote.storage.enable": "true",
    "local.retention.bytes": "1",
})])
fs[topic].result(timeout=10)

p = Producer({"bootstrap.servers": bootstrap, "linger.ms": 0})
for i in range(30):
    payload = f"tiered-record-{i:02d}-" + ("X" * 480)
    p.produce(topic, key=f"k-{i:02d}".encode(), value=payload.encode())
    if i % 2 == 1:
        p.flush(5)
p.flush(5)

# Wait for sealed segments to land in real S3 (VersityGW) and get evicted locally
s3_glob = os.path.join(s3_data, "rustkafka-tiered", "segments", f"{topic}-0", "*.log")
local_zero = os.path.join(rk_data, f"{topic}-0", "00000000000000000000.log")
for _ in range(40):
    s3_objs = glob.glob(s3_glob)
    if len(s3_objs) >= 2 and not os.path.exists(local_zero):
        break
    time.sleep(0.25)

s3_objs = sorted(glob.glob(s3_glob))
local_segs = sorted(glob.glob(os.path.join(rk_data, f"{topic}-0", "*.log")))
print(f"  S3 uploaded objects ({len(s3_objs)}): {[os.path.basename(x) for x in s3_objs]}")
print(f"  Local remaining segments ({len(local_segs)}): {[os.path.basename(x) for x in local_segs]}")
assert len(s3_objs) >= 2, f"Expected >=2 segments uploaded to real S3, got {s3_objs}"
assert not os.path.exists(local_zero), "Expected local segment 00000000000000000000.log to be physically evicted"

# Transparent Fetch from offset 0 spanning S3 cold + local hot
c = Consumer({
    "bootstrap.servers": bootstrap,
    "group.id": "s3-cold-read-1",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
c.assign([TopicPartition(topic, 0, 0)])
got = []
deadline = time.time() + 15
while len(got) < 30 and time.time() < deadline:
    m = c.poll(0.5)
    if m is None:
        continue
    assert m.error() is None, f"Consumer error: {m.error()}"
    got.append((m.offset(), m.key().decode(), m.value().decode()))
c.close()

assert len(got) == 30, f"Expected 30 records across cold+hot tiers, got {len(got)}"
for i, (off, k, v) in enumerate(got):
    assert off == i and k == f"k-{i:02d}" and v.startswith(f"tiered-record-{i:02d}-"), f"Mismatch at {i}: {(off, k, v[:30])}"
print("  [PASS] Transparent cold+hot Fetch verified all 30/30 records before restart")
PY

echo "[4/5] Restarting RustKafka to verify post-restart ListOffsets(EARLIEST) & cold Fetch from real S3..."
kill "$RK_PID"
wait "$RK_PID" 2>/dev/null || true
RK_PID=""
start_broker

echo "[5/5] Reading all 30 records from offset 0 via auto.offset.reset=earliest after broker restart..."
"$PY_BIN" - "$RK_PORT" <<'PY'
import sys, time
from confluent_kafka import Consumer, TopicPartition

bootstrap = f"127.0.0.1:{sys.argv[1]}"
topic = "s3-tiered-e2e"

c = Consumer({
    "bootstrap.servers": bootstrap,
    "group.id": "s3-cold-read-after-restart",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
low, high = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
print(f"  Post-restart watermarks: low={low}, high={high}")
assert low == 0 and high == 30, f"Expected low=0 high=30 after restart, got low={low} high={high}"

c.subscribe([topic])
got = []
deadline = time.time() + 15
while len(got) < 30 and time.time() < deadline:
    m = c.poll(0.5)
    if m is None:
        continue
    assert m.error() is None, f"Consumer error: {m.error()}"
    got.append((m.offset(), m.key().decode(), m.value().decode()))
c.close()

assert len(got) == 30, f"Expected 30 records after restart, got {len(got)}"
for i, (off, k, v) in enumerate(got):
    assert off == i and k == f"k-{i:02d}" and v.startswith(f"tiered-record-{i:02d}-"), f"Mismatch at {i}"
print("  [PASS] Post-restart EARLIEST + cold S3 Fetch verified all 30/30 records!")
PY

echo "=== REAL S3 TIERED STORAGE (VersityGW) E2E TEST PASSED ==="
