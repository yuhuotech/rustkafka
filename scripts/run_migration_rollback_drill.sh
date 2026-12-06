#!/usr/bin/env bash
# End-to-end local Blue-Green Migration & Emergency Rollback Drill:
#   1. Spins up two independent RustKafka clusters (Cluster A = source, Cluster B = target)
#   2. Seeds Cluster A with multi-partition topics, custom configs, ACLs, records w/ headers,
#      and committed consumer group offsets
#   3. Phase A: Bulk migration (A -> B): sync-metadata + mirror-data + sync-offsets + verify-parity
#   4. Phase B: Incremental delta catch-up (A -> B): new writes + offset advance -> delta mirror -> verify-parity
#   5. Phase C: Cutover traffic on B -> Emergency Rollback (B -> A) using init-reverse-checkpoint
#               -> verify-parity (B vs A) proving RPO=0 and exact SHA-256 + offset + config + ACL parity
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${RUSTKAFKA_BIN:-$ROOT_DIR/target/release/rustkafka}"
PYTHON_BIN="${PYTHON_BIN:-$ROOT_DIR/tests/compat/python/.venv/bin/python}"
MIGRATE_CLI="$ROOT_DIR/scripts/kafka_blue_green_migrate.py"

if [[ ! -x "$BIN" ]]; then
  echo "Building release binary rustkafka..."
  cargo build --release --locked --bin rustkafka --manifest-path "$ROOT_DIR/Cargo.toml"
fi
if [[ ! -x "$PYTHON_BIN" ]]; then
  echo "ERROR: Python venv with confluent-kafka not found at $PYTHON_BIN" >&2
  echo "Hint: python3 -m venv tests/compat/python/.venv && tests/compat/python/.venv/bin/pip install -r tests/compat/python/requirements.txt" >&2
  exit 1
fi

TMP_DIR="$(mktemp -d)"
PID_A=""
PID_B=""

cleanup() {
  for p in "$PID_A" "$PID_B"; do
    if [[ -n "$p" ]] && kill -0 "$p" 2>/dev/null; then
      kill -INT "$p" 2>/dev/null || true
      wait "$p" 2>/dev/null || true
    fi
  done
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

mkdir -p "$TMP_DIR/data-a" "$TMP_DIR/data-b"

cat > "$TMP_DIR/cluster-a.toml" <<EOF
mode = "standalone"
node_id = 1
listen_addr = "127.0.0.1:39292"
advertise_host = "127.0.0.1"
cluster_addr = "127.0.0.1:39293"
http_addr = "127.0.0.1:38281"
data_dirs = ["$TMP_DIR/data-a"]

[advanced]
flush_policy = "replicated-async"
EOF

cat > "$TMP_DIR/cluster-b.toml" <<EOF
mode = "standalone"
node_id = 1
listen_addr = "127.0.0.1:39392"
advertise_host = "127.0.0.1"
cluster_addr = "127.0.0.1:39393"
http_addr = "127.0.0.1:38381"
data_dirs = ["$TMP_DIR/data-b"]

[advanced]
flush_policy = "replicated-async"
EOF

echo ">>> Starting Cluster A (source @ 127.0.0.1:39292) and Cluster B (target @ 127.0.0.1:39392)..."
"$BIN" start --config "$TMP_DIR/cluster-a.toml" >"$TMP_DIR/cluster-a.log" 2>&1 &
PID_A=$!
"$BIN" start --config "$TMP_DIR/cluster-b.toml" >"$TMP_DIR/cluster-b.log" 2>&1 &
PID_B=$!

for port in 38281 38381; do
  for _ in $(seq 1 60); do
    if curl -fsS "http://127.0.0.1:${port}/readyz" >/dev/null 2>&1; then break; fi
    sleep 0.1
  done
  curl -fsS "http://127.0.0.1:${port}/readyz" >/dev/null
done

BS_A="127.0.0.1:39292"
BS_B="127.0.0.1:39392"

echo ">>> [Seed] Populating Cluster A with 3 topics, custom configs, 3 ACLs, 150 records (w/ headers), and 2 consumer groups..."
"$PYTHON_BIN" - "$BS_A" <<'PY'
import sys
from confluent_kafka import ConsumerGroupTopicPartitions, Producer, TopicPartition
from confluent_kafka.admin import (
    AclBinding, AclOperation, AclPermissionType, AdminClient,
    NewTopic, ResourcePatternType, ResourceType,
)

bs = sys.argv[1]
admin = AdminClient({"bootstrap.servers": bs})

topics = [
    NewTopic("orders", num_partitions=3, replication_factor=1, config={"retention.ms": "86400000"}),
    NewTopic("user-profiles", num_partitions=2, replication_factor=1, config={"cleanup.policy": "compact"}),
    NewTopic("payments", num_partitions=2, replication_factor=1, config={"compression.type": "lz4"}),
]
for name, fut in admin.create_topics(topics, request_timeout=15).items():
    fut.result(timeout=15)

acls = [
    AclBinding(ResourceType.TOPIC, "orders", ResourcePatternType.LITERAL, "User:orders-svc", "*", AclOperation.WRITE, AclPermissionType.ALLOW),
    AclBinding(ResourceType.TOPIC, "orders", ResourcePatternType.LITERAL, "User:orders-svc", "*", AclOperation.READ, AclPermissionType.ALLOW),
    AclBinding(ResourceType.TOPIC, "payments", ResourcePatternType.LITERAL, "User:analytics", "*", AclOperation.READ, AclPermissionType.ALLOW),
]
for b, fut in admin.create_acls(acls, request_timeout=15).items():
    fut.result(timeout=15)

prod = Producer({"bootstrap.servers": bs, "acks": "all", "enable.idempotence": True})
for i in range(90):
    prod.produce(
        "orders",
        partition=i % 3,
        key=f"ord-{i}".encode(),
        value=f"order-payload-{i}".encode(),
        headers=[("trace-id", f"tr-{i}".encode()), ("phase", b"seed")],
    )
for i in range(30):
    prod.produce(
        "user-profiles",
        partition=i % 2,
        key=f"uid-{i % 10}".encode(),
        value=f"profile-v{i}".encode(),
        headers=[("schema", b"v1")],
    )
for i in range(30):
    prod.produce(
        "payments",
        partition=i % 2,
        key=f"pay-{i}".encode(),
        value=f"amount-{i * 10}".encode(),
        headers=[("currency", b"USD")],
    )
assert prod.flush(30) == 0

# Commit realistic consumer group offsets on Cluster A
for gid, tps in [
    ("grp-orders", [TopicPartition("orders", 0, 20), TopicPartition("orders", 1, 18), TopicPartition("orders", 2, 15)]),
    ("grp-payments", [TopicPartition("payments", 0, 10), TopicPartition("payments", 1, 12)]),
]:
    res = admin.alter_consumer_group_offsets([ConsumerGroupTopicPartitions(gid, tps)], request_timeout=15)[gid].result(timeout=15)
    for tp in res.topic_partitions:
        assert tp.error is None, tp.error
print("Seeded Cluster A successfully (150 records, 3 topics, 3 ACLs, 2 consumer groups).")
PY

FWD_CKPT="$TMP_DIR/fwd-checkpoint.json"
REV_CKPT="$TMP_DIR/rev-checkpoint.json"

echo ">>> [Phase A] Bulk Migration (A -> B): sync-metadata + mirror-data + sync-offsets + verify-parity..."
"$PYTHON_BIN" "$MIGRATE_CLI" sync-metadata --source "$BS_A" --target "$BS_B" --sync-acls
"$PYTHON_BIN" "$MIGRATE_CLI" mirror-data --source "$BS_A" --target "$BS_B" --checkpoint "$FWD_CKPT"
"$PYTHON_BIN" "$MIGRATE_CLI" sync-offsets --source "$BS_A" --target "$BS_B" --checkpoint "$FWD_CKPT"
"$PYTHON_BIN" "$MIGRATE_CLI" verify-parity --source "$BS_A" --target "$BS_B" --require-acls --check-groups --checkpoint "$FWD_CKPT" --report "$TMP_DIR/phase-a-parity.json"

echo ">>> [Phase B] Incremental Delta Catch-up (A -> B): 30 new writes + offset advance on A..."
"$PYTHON_BIN" - "$BS_A" <<'PY'
import sys
from confluent_kafka import ConsumerGroupTopicPartitions, Producer, TopicPartition
from confluent_kafka.admin import AdminClient

bs = sys.argv[1]
prod = Producer({"bootstrap.servers": bs, "acks": "all", "enable.idempotence": True})
for i in range(90, 120):
    prod.produce(
        "orders",
        partition=i % 3,
        key=f"ord-{i}".encode(),
        value=f"order-delta-{i}".encode(),
        headers=[("trace-id", f"tr-{i}".encode()), ("phase", b"delta")],
    )
assert prod.flush(30) == 0

admin = AdminClient({"bootstrap.servers": bs})
tps = [TopicPartition("orders", 0, 35), TopicPartition("orders", 1, 34), TopicPartition("orders", 2, 33)]
res = admin.alter_consumer_group_offsets([ConsumerGroupTopicPartitions("grp-orders", tps)], request_timeout=15)["grp-orders"].result(timeout=15)
for tp in res.topic_partitions:
    assert tp.error is None, tp.error
print("Wrote 30 incremental delta records and advanced grp-orders offsets on Cluster A.")
PY

"$PYTHON_BIN" "$MIGRATE_CLI" mirror-data --source "$BS_A" --target "$BS_B" --checkpoint "$FWD_CKPT"
"$PYTHON_BIN" "$MIGRATE_CLI" sync-offsets --source "$BS_A" --target "$BS_B" --checkpoint "$FWD_CKPT"
"$PYTHON_BIN" "$MIGRATE_CLI" verify-parity --source "$BS_A" --target "$BS_B" --require-acls --check-groups --checkpoint "$FWD_CKPT" --report "$TMP_DIR/phase-b-parity.json"

echo ">>> [Phase C] Cutover to Cluster B -> Seed reverse checkpoint -> Live writes on B -> Emergency Rollback (B -> A)..."
"$PYTHON_BIN" "$MIGRATE_CLI" init-reverse-checkpoint --forward-checkpoint "$FWD_CKPT" --out "$REV_CKPT"

"$PYTHON_BIN" - "$BS_B" <<'PY'
import sys
from confluent_kafka import ConsumerGroupTopicPartitions, Producer, TopicPartition
from confluent_kafka.admin import AdminClient

bs = sys.argv[1]
prod = Producer({"bootstrap.servers": bs, "acks": "all", "enable.idempotence": True})
for i in range(120, 145):
    prod.produce(
        "orders",
        partition=i % 3,
        key=f"ord-{i}".encode(),
        value=f"post-cutover-on-B-{i}".encode(),
        headers=[("trace-id", f"tr-{i}".encode()), ("phase", b"cutover-B")],
    )
assert prod.flush(30) == 0

admin = AdminClient({"bootstrap.servers": bs})
tps = [TopicPartition("orders", 0, 42), TopicPartition("orders", 1, 41), TopicPartition("orders", 2, 40)]
res = admin.alter_consumer_group_offsets([ConsumerGroupTopicPartitions("grp-orders", tps)], request_timeout=15)["grp-orders"].result(timeout=15)
for tp in res.topic_partitions:
    assert tp.error is None, tp.error
print("Wrote 25 post-cutover records and advanced grp-orders offsets directly on Cluster B.")
PY

ROLLBACK_START="$(python3 -c 'import time; print(time.monotonic())')"
"$PYTHON_BIN" "$MIGRATE_CLI" mirror-data --source "$BS_B" --target "$BS_A" --checkpoint "$REV_CKPT"
"$PYTHON_BIN" "$MIGRATE_CLI" sync-offsets --source "$BS_B" --target "$BS_A" --checkpoint "$REV_CKPT"
"$PYTHON_BIN" "$MIGRATE_CLI" verify-parity --source "$BS_B" --target "$BS_A" --require-acls --check-groups --checkpoint "$REV_CKPT" --report "$TMP_DIR/phase-c-rollback-parity.json"
ROLLBACK_ELAPSED="$(python3 -c "import time; print(round(time.monotonic() - ${ROLLBACK_START}, 3))")"

echo ""
echo "==================== MIGRATION & ROLLBACK DRILL SUMMARY ===================="
echo "Phase A (Bulk A -> B, 150 records)     : PASS (SHA-256 + Configs + 3 ACLs + 2 Groups)"
echo "Phase B (Delta A -> B, +30 records)    : PASS (180 total records, exact offset parity)"
echo "Phase C (Rollback B -> A, +25 records) : PASS (205 total records, RPO=0, rollback+verify=${ROLLBACK_ELAPSED}s)"
echo "============================================================================"
