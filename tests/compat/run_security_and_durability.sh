#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPAT_DIR="$ROOT_DIR/tests/compat"
BIN="$ROOT_DIR/target/release/rustkafka"
if [[ -d /opt/homebrew/opt/openssl@3 ]]; then
  export OPENSSL_DIR=/opt/homebrew/opt/openssl@3
  export OPENSSL_ROOT_DIR=/opt/homebrew/opt/openssl@3
fi
TMP_ROOT="$(mktemp -d /tmp/rk-sec-dur-XXXXXX)"
PIDS=()

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    kill -INT "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  if [[ -f "$TMP_ROOT/dur.pid" ]]; then
    kill -INT "$(cat "$TMP_ROOT/dur.pid")" 2>/dev/null || true
    wait "$(cat "$TMP_ROOT/dur.pid")" 2>/dev/null || true
  fi
  rm -rf "$TMP_ROOT"
}
trap cleanup EXIT

wait_ready() {
  local port="$1"
  for _ in $(seq 1 60); do
    if curl -fsS "http://127.0.0.1:${port}/readyz" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "ERROR: RustKafka HTTP port ${port} failed to become ready" >&2
  return 1
}

echo "=================================================================="
echo " PHASE 1: SASL (PLAIN / SCRAM-256 / SCRAM-512 / OAUTHBEARER) + ACL + Delegation Tokens"
echo "=================================================================="
cat > "$TMP_ROOT/sasl.toml" <<'EOF'
[security]
auth = "scram"
acl_enabled = true
super_users = ["User:admin"]
oauth_shared_secret = "rustkafka-test-oauth-secret"

[security.static_users]
admin = "admin123"
EOF

"$BIN" start --ephemeral --config "$TMP_ROOT/sasl.toml" \
  --listen 127.0.0.1:29198 --cluster-addr 127.0.0.1:29298 --http-addr 127.0.0.1:28198 \
  >"$TMP_ROOT/sasl.log" 2>&1 &
SASL_PID=$!
PIDS+=("$SASL_PID")
wait_ready 28198

echo "  -> [Java] SCRAM-256/512 + ACL Enforcement + Delegation Tokens..."
(cd "$COMPAT_DIR/java" && mvn -B -q test -Dtest=SecurityAndClusterTest#testSecurityScramAclAndTokens -Dsec.bootstrap=127.0.0.1:29198)
echo "  -> [Go] SCRAM-256/512 + ACL Enforcement..."
(cd "$COMPAT_DIR/go" && SEC_SASL_BOOTSTRAP=127.0.0.1:29198 go test -v -count=1 -run TestSecurityScramAcl_Go ./...)
echo "  -> [Python] SCRAM-256/512 + ACL Enforcement + OAUTHBEARER HS256 JWT..."
(cd "$COMPAT_DIR/python" && SEC_SASL_BOOTSTRAP=127.0.0.1:29198 SEC_OAUTH_SECRET=rustkafka-test-oauth-secret .venv/bin/pytest -v test_security_and_cluster.py -k test_sec_scram_acl_and_oauthbearer)
echo "  -> [Rust] SCRAM-256/512 + ACL Enforcement..."
(cd "$COMPAT_DIR/rust" && SEC_SASL_BOOTSTRAP=127.0.0.1:29198 cargo test --test cluster_security test_sec_tls_mtls_and_scram_acl -- --nocapture)

kill -INT "$SASL_PID" 2>/dev/null || true
wait "$SASL_PID" 2>/dev/null || true

echo ""
echo "=================================================================="
echo " PHASE 2: TLS + mTLS Client Certificate Encryption (All 4 Languages)"
echo "=================================================================="
CERT_DIR="$TMP_ROOT/certs"
mkdir -p "$CERT_DIR"
cat > "$CERT_DIR/ext.cnf" <<'EOF'
subjectAltName = IP:127.0.0.1,DNS:localhost
EOF

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=RustKafka-CA" \
  -keyout "$CERT_DIR/ca.key" -out "$CERT_DIR/ca.pem" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -subj "/CN=127.0.0.1" \
  -keyout "$CERT_DIR/server.key" -out "$CERT_DIR/server.csr" >/dev/null 2>&1
openssl x509 -req -in "$CERT_DIR/server.csr" -CA "$CERT_DIR/ca.pem" -CAkey "$CERT_DIR/ca.key" \
  -CAcreateserial -out "$CERT_DIR/server.pem" -days 1 -extfile "$CERT_DIR/ext.cnf" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -subj "/CN=rk-client" \
  -keyout "$CERT_DIR/client.key" -out "$CERT_DIR/client.csr" >/dev/null 2>&1
openssl x509 -req -in "$CERT_DIR/client.csr" -CA "$CERT_DIR/ca.pem" -CAkey "$CERT_DIR/ca.key" \
  -CAcreateserial -out "$CERT_DIR/client.pem" -days 1 >/dev/null 2>&1

# Build Java PKCS12 truststore & client keystore
keytool -importcert -noprompt -alias ca -file "$CERT_DIR/ca.pem" \
  -keystore "$CERT_DIR/truststore.p12" -storetype PKCS12 -storepass changeit >/dev/null 2>&1
openssl pkcs12 -export -in "$CERT_DIR/client.pem" -inkey "$CERT_DIR/client.key" \
  -certfile "$CERT_DIR/ca.pem" -out "$CERT_DIR/client.p12" -passout pass:changeit >/dev/null 2>&1

cat > "$TMP_ROOT/tls.toml" <<EOF
[security]
tls = true
require_client_cert = true
cert_path = "$CERT_DIR/server.pem"
key_path = "$CERT_DIR/server.key"
ca_cert_path = "$CERT_DIR/ca.pem"
EOF

"$BIN" start --ephemeral --config "$TMP_ROOT/tls.toml" \
  --listen 127.0.0.1:29199 --cluster-addr 127.0.0.1:29299 --http-addr 127.0.0.1:28199 \
  >"$TMP_ROOT/tls.log" 2>&1 &
TLS_PID=$!
PIDS+=("$TLS_PID")
wait_ready 28199

echo "  -> [Java] TLS + mTLS..."
(cd "$COMPAT_DIR/java" && mvn -B -q test -Dtest=SecurityAndClusterTest#testTlsAndMtls \
  -Dtls.bootstrap=127.0.0.1:29199 \
  -Dtls.truststore="$CERT_DIR/truststore.p12" \
  -Dtls.keystore="$CERT_DIR/client.p12" \
  -Dtls.password=changeit)
echo "  -> [Go] TLS + mTLS..."
(cd "$COMPAT_DIR/go" && SEC_TLS_BOOTSTRAP=127.0.0.1:29199 SEC_CA_CERT="$CERT_DIR/ca.pem" \
  SEC_CLIENT_CERT="$CERT_DIR/client.pem" SEC_CLIENT_KEY="$CERT_DIR/client.key" \
  go test -v -count=1 -run TestSecurityTlsMtls_Go ./...)
echo "  -> [Python] TLS + mTLS (incl. negative reject without client cert)..."
(cd "$COMPAT_DIR/python" && SEC_TLS_BOOTSTRAP=127.0.0.1:29199 SEC_CA_CERT="$CERT_DIR/ca.pem" \
  SEC_CLIENT_CERT="$CERT_DIR/client.pem" SEC_CLIENT_KEY="$CERT_DIR/client.key" \
  .venv/bin/pytest -v test_security_and_cluster.py -k test_sec_tls_and_mtls)
echo "  -> [Rust] TLS + mTLS..."
(cd "$COMPAT_DIR/rust" && SEC_TLS_BOOTSTRAP=127.0.0.1:29199 SEC_CA_CERT="$CERT_DIR/ca.pem" \
  SEC_CLIENT_CERT="$CERT_DIR/client.pem" SEC_CLIENT_KEY="$CERT_DIR/client.key" \
  cargo test --test cluster_security test_sec_tls_mtls_and_scram_acl -- --nocapture)

kill -INT "$TLS_PID" 2>/dev/null || true
wait "$TLS_PID" 2>/dev/null || true

echo ""
echo "=================================================================="
echo " PHASE 3: Log Compaction (cleanup.policy=compact) + Broker Restart Persistence"
echo "=================================================================="
DUR_DATA="$TMP_ROOT/dur-data"
mkdir -p "$DUR_DATA"
cat > "$TMP_ROOT/dur.toml" <<'EOF'
[advanced]
segment_size = "4KB"
flush_policy = "strict-sync"
EOF

cat > "$TMP_ROOT/restart-dur.sh" <<EOF
#!/usr/bin/env bash
set -euo pipefail
if [[ -f "$TMP_ROOT/dur.pid" ]]; then
  old=\$(cat "$TMP_ROOT/dur.pid")
  kill -INT "\$old" 2>/dev/null || true
  for _ in \$(seq 1 50); do
    kill -0 "\$old" 2>/dev/null || break
    sleep 0.1
  done
  kill -9 "\$old" 2>/dev/null || true
fi
"$BIN" start --config "$TMP_ROOT/dur.toml" --data-dir "$DUR_DATA" \
  --listen 127.0.0.1:29200 --cluster-addr 127.0.0.1:29300 --http-addr 127.0.0.1:28200 \
  >>"$TMP_ROOT/dur.log" 2>&1 &
echo \$! > "$TMP_ROOT/dur.pid"
for _ in \$(seq 1 60); do
  curl -fsS http://127.0.0.1:28200/readyz >/dev/null 2>&1 && exit 0
  sleep 0.1
done
cat "$TMP_ROOT/dur.log" >&2 || true
exit 1
EOF
chmod +x "$TMP_ROOT/restart-dur.sh"

"$TMP_ROOT/restart-dur.sh"
(cd "$COMPAT_DIR/python" && DUR_BOOTSTRAP=127.0.0.1:29200 DUR_RESTART_CMD="$TMP_ROOT/restart-dur.sh" \
  .venv/bin/pytest -v test_security_and_cluster.py -k test_durability_compaction_and_restart)

echo ""
echo "ALL REAL-CLIENT SECURITY, COMPACTION & DURABILITY CHECKS PASSED!"
