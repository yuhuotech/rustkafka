#!/usr/bin/env bash
# Real MIT Kerberos KDC (krb5kdc + kadmin.local) + Official Apache Kafka Java Client (JGSS) E2E test.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../../.." && pwd)"
RK_BIN="$ROOT_DIR/target/release/rustkafka"
WORK_DIR="$(mktemp -d /tmp/rk-real-krb5-XXXXXX)"
KDC_IMAGE="rk-mit-kdc:local"
KDC_CONTAINER="rk-mit-kdc-$$"
KDC_PORT=18888
RK_PORT=19392
RK_PID=""

cleanup() {
  if [[ -n "$RK_PID" ]] && kill -0 "$RK_PID" 2>/dev/null; then
    kill "$RK_PID" 2>/dev/null || true
    wait "$RK_PID" 2>/dev/null || true
  fi
  docker rm -f "$KDC_CONTAINER" >/dev/null 2>&1 || true
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

if ! docker image inspect "$KDC_IMAGE" >/dev/null 2>&1; then
  echo "[1/6] Building lean MIT Kerberos KDC image ($KDC_IMAGE)..."
  cat > "$WORK_DIR/Dockerfile" <<'DOCKER'
FROM debian:bookworm-slim
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update -qq && \
    apt-get install -y -qq --no-install-recommends krb5-kdc krb5-admin-server krb5-user && \
    rm -rf /var/lib/apt/lists/*
DOCKER
  docker build -q -t "$KDC_IMAGE" "$WORK_DIR" >/dev/null
else
  echo "[1/6] Reusing cached MIT Kerberos KDC image ($KDC_IMAGE)..."
fi

SHARED="$WORK_DIR/shared"
mkdir -p "$SHARED" "$WORK_DIR/rkdata" "$WORK_DIR/classes"

cat > "$SHARED/krb5_server.conf" <<'EOF'
[libdefaults]
    default_realm = RUSTKAFKA.LOCAL
    dns_lookup_realm = false
    dns_lookup_kdc = false
    rdns = false
    ticket_lifetime = 24h
    forwardable = true

[realms]
    RUSTKAFKA.LOCAL = {
        kdc = 127.0.0.1:88
        admin_server = 127.0.0.1:749
    }

[domain_realm]
    .local = RUSTKAFKA.LOCAL
    local = RUSTKAFKA.LOCAL
    localhost = RUSTKAFKA.LOCAL
EOF

cat > "$SHARED/kdc.conf" <<'EOF'
[kdcdefaults]
    kdc_ports = 88
    kdc_tcp_ports = 88

[realms]
    RUSTKAFKA.LOCAL = {
        database_name = /var/lib/krb5kdc/principal
        key_stash_file = /etc/krb5kdc/stash
        max_life = 10h 0m 0s
        max_renewable_life = 7d 0h 0m 0s
        supported_enctypes = aes256-cts-hmac-sha1-96:normal aes128-cts-hmac-sha1-96:normal
    }
EOF

echo "[2/6] Starting real MIT krb5kdc container & generating real MIT keytabs..."
docker run -d --name "$KDC_CONTAINER" \
  -p "127.0.0.1:${KDC_PORT}:88/tcp" \
  -p "127.0.0.1:${KDC_PORT}:88/udp" \
  -v "$SHARED:/shared" \
  "$KDC_IMAGE" sh -c '
    cp /shared/krb5_server.conf /etc/krb5.conf
    cp /shared/kdc.conf /etc/krb5kdc/kdc.conf
    kdb5_util create -r RUSTKAFKA.LOCAL -s -P rkmasterpass
    kadmin.local -q "addprinc -randkey -e aes256-cts-hmac-sha1-96:normal,aes128-cts-hmac-sha1-96:normal kafka/localhost@RUSTKAFKA.LOCAL"
    kadmin.local -q "addprinc -randkey -e aes256-cts-hmac-sha1-96:normal,aes128-cts-hmac-sha1-96:normal alice@RUSTKAFKA.LOCAL"
    kadmin.local -q "addprinc -randkey -e aes256-cts-hmac-sha1-96:normal,aes128-cts-hmac-sha1-96:normal bob@RUSTKAFKA.LOCAL"
    kadmin.local -q "ktadd -k /shared/kafka.keytab kafka/localhost@RUSTKAFKA.LOCAL"
    kadmin.local -q "ktadd -k /shared/alice.keytab alice@RUSTKAFKA.LOCAL"
    kadmin.local -q "ktadd -k /shared/bob.keytab bob@RUSTKAFKA.LOCAL"
    chmod 644 /shared/*.keytab
    touch /shared/kdc_ready
    exec krb5kdc -n
  ' >/dev/null

for _ in $(seq 1 40); do
  [[ -f "$SHARED/kdc_ready" ]] && break
  sleep 0.25
done
[[ -f "$SHARED/kdc_ready" ]] || { docker logs "$KDC_CONTAINER"; exit 1; }

# Verify real kinit against the running MIT KDC
docker exec "$KDC_CONTAINER" sh -c 'kinit -kt /shared/alice.keytab alice@RUSTKAFKA.LOCAL && klist' | sed 's/^/  /'

cat > "$WORK_DIR/krb5_client.conf" <<EOF
[libdefaults]
    default_realm = RUSTKAFKA.LOCAL
    dns_lookup_realm = false
    dns_lookup_kdc = false
    rdns = false
    udp_preference_limit = 1
    default_tkt_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96
    default_tgs_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96

[realms]
    RUSTKAFKA.LOCAL = {
        kdc = 127.0.0.1:${KDC_PORT}
    }

[domain_realm]
    localhost = RUSTKAFKA.LOCAL
EOF

echo "[3/6] Starting RustKafka with pure-Rust GSSAPI + real MIT kafka.keytab + ACL enabled..."
cat > "$WORK_DIR/rustkafka.toml" <<EOF
mode = "standalone"
node_id = 1
listen_addr = "127.0.0.1:${RK_PORT}"
advertise_host = "localhost"
cluster_addr = "127.0.0.1:19393"
http_addr = "127.0.0.1:19394"
data_dirs = ["${WORK_DIR}/rkdata"]

[security]
auth = "gssapi"
acl_enabled = true
super_users = ["User:alice"]
kerberos_keytab_path = "${SHARED}/kafka.keytab"
kerberos_service_name = "kafka"

[advanced]
enable_web_ui = false
EOF

"$RK_BIN" start --config "$WORK_DIR/rustkafka.toml" >"$WORK_DIR/broker.log" 2>&1 &
RK_PID=$!
for _ in $(seq 1 40); do
  if nc -z 127.0.0.1 "$RK_PORT" 2>/dev/null; then break; fi
  sleep 0.2
done

echo "[4/6] Compiling official Kafka Java GSSAPI client..."
KAFKA_CP="$(mvn -f "$ROOT_DIR/tests/compat/java/pom.xml" -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout)"
javac -cp "$KAFKA_CP" -d "$WORK_DIR/classes" "$ROOT_DIR/tests/compat/infra/KerberosAuthClient.java"

echo "[5/6] Running official Apache Kafka Java Client (alice@RUSTKAFKA.LOCAL via real MIT KDC + JDK JGSS)..."
ALICE_JAAS="com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true doNotPrompt=true keyTab=\"${SHARED}/alice.keytab\" principal=\"alice@RUSTKAFKA.LOCAL\";"
java -Djava.security.krb5.conf="$WORK_DIR/krb5_client.conf" \
  -cp "$WORK_DIR/classes:$KAFKA_CP" \
  KerberosAuthClient super "localhost:${RK_PORT}" "krb-real-kdc-e2e" "$ALICE_JAAS"

echo "[6/6] Verifying non-superuser bob@RUSTKAFKA.LOCAL authenticates via MIT KDC & is rejected by ACL..."
BOB_JAAS="com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true doNotPrompt=true keyTab=\"${SHARED}/bob.keytab\" principal=\"bob@RUSTKAFKA.LOCAL\";"
java -Djava.security.krb5.conf="$WORK_DIR/krb5_client.conf" \
  -cp "$WORK_DIR/classes:$KAFKA_CP" \
  KerberosAuthClient denied "localhost:${RK_PORT}" "krb-real-kdc-e2e" "$BOB_JAAS"

echo "=== REAL MIT KERBEROS KDC + OFFICIAL JAVA KAFKA JGSS E2E TEST PASSED ==="
