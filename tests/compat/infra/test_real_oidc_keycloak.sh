#!/usr/bin/env bash
# Real Keycloak 26 OIDC Provider + Official Apache Kafka Java Client (OAuthBearerLoginCallbackHandler) E2E test.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../../.." && pwd)"
RK_BIN="$ROOT_DIR/target/release/rustkafka"
WORK_DIR="$(mktemp -d /tmp/rk-real-oidc-XXXXXX)"
KC_CONTAINER="rk-keycloak-$$"
KC_PORT=18088
RK_PORT=19492
RK_PID=""

cleanup() {
  if [[ -n "$RK_PID" ]] && kill -0 "$RK_PID" 2>/dev/null; then
    kill "$RK_PID" 2>/dev/null || true
    wait "$RK_PID" 2>/dev/null || true
  fi
  docker rm -f "$KC_CONTAINER" >/dev/null 2>&1 || true
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

mkdir -p "$WORK_DIR/import" "$WORK_DIR/rkdata" "$WORK_DIR/classes"

cat > "$WORK_DIR/import/rustkafka-realm.json" <<'JSON'
{
  "realm": "rustkafka",
  "enabled": true,
  "clients": [
    {
      "clientId": "kafka-producer-app",
      "enabled": true,
      "protocol": "openid-connect",
      "publicClient": false,
      "secret": "rk-oidc-secret-2026",
      "serviceAccountsEnabled": true,
      "standardFlowEnabled": false,
      "directAccessGrantsEnabled": false,
      "protocolMappers": [
        {
          "name": "rustkafka-audience",
          "protocol": "openid-connect",
          "protocolMapper": "oidc-audience-mapper",
          "config": {
            "included.custom.audience": "rustkafka",
            "id.token.claim": "false",
            "access.token.claim": "true"
          }
        }
      ]
    },
    {
      "clientId": "other-service-app",
      "enabled": true,
      "protocol": "openid-connect",
      "publicClient": false,
      "secret": "other-secret-2026",
      "serviceAccountsEnabled": true,
      "standardFlowEnabled": false,
      "directAccessGrantsEnabled": false
    }
  ]
}
JSON

echo "[1/5] Starting real Keycloak 26.0.0 OIDC server (port $KC_PORT)..."
docker run -d --name "$KC_CONTAINER" \
  -p "127.0.0.1:${KC_PORT}:8080" \
  -e KC_BOOTSTRAP_ADMIN_USERNAME=admin \
  -e KC_BOOTSTRAP_ADMIN_PASSWORD=admin \
  -v "$WORK_DIR/import:/opt/keycloak/data/import:ro" \
  quay.io/keycloak/keycloak:26.0.0 start-dev --import-realm >/dev/null

ISSUER="http://127.0.0.1:${KC_PORT}/realms/rustkafka"
WELL_KNOWN="${ISSUER}/.well-known/openid-configuration"
TOKEN_URL="${ISSUER}/protocol/openid-connect/token"
JWKS_URL="${ISSUER}/protocol/openid-connect/certs"

for _ in $(seq 1 90); do
  if curl -sf "$WELL_KNOWN" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
curl -sf "$WELL_KNOWN" >/dev/null || { docker logs "$KC_CONTAINER" | tail -n 40; exit 1; }
echo "  Keycloak OIDC realm ready: $JWKS_URL"

echo "[2/5] Starting RustKafka with remote Keycloak RS256 JWKS validation..."
cat > "$WORK_DIR/rustkafka.toml" <<EOF
mode = "standalone"
node_id = 1
listen_addr = "127.0.0.1:${RK_PORT}"
advertise_host = "127.0.0.1"
cluster_addr = "127.0.0.1:19493"
http_addr = "127.0.0.1:19494"
data_dirs = ["${WORK_DIR}/rkdata"]

[security]
auth = "oauth"
oauth_jwks_endpoint_url = "${JWKS_URL}"
oauth_expected_issuer = "${ISSUER}"
oauth_expected_audience = "rustkafka"
oauth_jwks_refresh_secs = 60

[advanced]
enable_web_ui = false
EOF

"$RK_BIN" start --config "$WORK_DIR/rustkafka.toml" >"$WORK_DIR/broker.log" 2>&1 &
RK_PID=$!
for _ in $(seq 1 40); do
  if nc -z 127.0.0.1 "$RK_PORT" 2>/dev/null; then break; fi
  sleep 0.2
done

echo "[3/5] Compiling official Kafka Java OAUTHBEARER client..."
KAFKA_CP="$(mvn -f "$ROOT_DIR/tests/compat/infra/pom.xml" -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout)"
javac -cp "$KAFKA_CP" -d "$WORK_DIR/classes" "$ROOT_DIR/tests/compat/infra/OidcKeycloakClient.java"

echo "[4/5] Running official Kafka Java Client with OAuthBearerLoginCallbackHandler against Keycloak + RustKafka..."
java "-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=${TOKEN_URL}" \
  -cp "$WORK_DIR/classes:$KAFKA_CP" \
  OidcKeycloakClient valid "127.0.0.1:${RK_PORT}" "$TOKEN_URL" "kafka-producer-app" "rk-oidc-secret-2026" "oidc-keycloak-e2e"

echo "[5/5] Verifying Keycloak token without 'rustkafka' audience is rejected..."
java "-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=${TOKEN_URL}" \
  -cp "$WORK_DIR/classes:$KAFKA_CP" \
  OidcKeycloakClient wrong_aud "127.0.0.1:${RK_PORT}" "$TOKEN_URL" "other-service-app" "other-secret-2026" "oidc-keycloak-e2e"

echo "=== REAL KEYCLOAK 26 OIDC + OFFICIAL JAVA OAUTHBEARER E2E TEST PASSED ==="
