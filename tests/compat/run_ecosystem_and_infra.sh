#!/usr/bin/env bash
# Runs all Real External Infrastructure (S3 / MIT KDC / Keycloak OIDC)
# and Heavyweight Compute/Integration Ecosystem (Kafka 4.1 ShareConsumer /
# Kafka Streams / Kafka Connect / Apache Flink / Apache Spark) E2E suites.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd -P)"

if [[ ! -x "$ROOT_DIR/target/release/rustkafka" ]]; then
  echo "==> Building rustkafka release binary..."
  cargo build --release --manifest-path "$ROOT_DIR/Cargo.toml" --bin rustkafka
fi

echo "=== [1/7] Real S3 Server (VersityGW) KIP-405 Tiered Storage ==="
"$ROOT_DIR/tests/compat/infra/test_real_s3_tiered.sh"

echo "=== [2/7] Real MIT Kerberos KDC + Official Kafka Java Client (JGSS) ==="
"$ROOT_DIR/tests/compat/infra/test_real_mit_kerberos.sh"

echo "=== [3/7] Real Keycloak 26 OIDC + Official Kafka Java Client (OAUTHBEARER) ==="
"$ROOT_DIR/tests/compat/infra/test_real_oidc_keycloak.sh"

echo "=== [4/7] Official Apache Kafka 4.1.1 KafkaShareConsumer (KIP-932) ==="
"$ROOT_DIR/tests/compat/ecosystem/test_share_consumer_4x.sh"

echo "=== [5/7] Official Apache Kafka Streams 3.9.1 (RocksDB + Repartition + EOS v2) ==="
"$ROOT_DIR/tests/compat/ecosystem/test_kafka_streams.sh"

echo "=== [6/7] Official Apache Kafka Connect 3.9.2 Distributed Worker ==="
"$ROOT_DIR/tests/compat/ecosystem/test_kafka_connect_distributed.sh"

echo "=== [7/7] Official Apache Flink 1.20.1 (EOS 2PC) & Apache Spark 3.5.4 Structured Streaming ==="
"$ROOT_DIR/tests/compat/ecosystem/test_flink_kafka.sh"
"$ROOT_DIR/tests/compat/ecosystem/test_spark_kafka.sh"

echo ""
echo "=== ALL 7 REAL INFRASTRUCTURE & ECOSYSTEM PIPELINE SUITES PASSED ==="
