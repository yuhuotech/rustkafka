#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPAT_DIR="$ROOT_DIR/tests/compat"
if [[ -d /opt/homebrew/opt/openssl@3 ]]; then
  export OPENSSL_DIR=/opt/homebrew/opt/openssl@3
  export OPENSSL_ROOT_DIR=/opt/homebrew/opt/openssl@3
fi

TARGETS="${TARGETS:-kafka-3.9 kafka-4.0 kafka-4.1 kafka-4.2 kafka-4.3 kafka-4.4 rustkafka}"
LANGS="${LANGS:-${SUITES:-java java44 go go-sarama python python-ng rust node}}"

bootstrap_for() {
  case "$1" in
    kafka-3.9) echo "127.0.0.1:29092" ;;
    kafka-4.0) echo "127.0.0.1:29093" ;;
    kafka-4.1) echo "127.0.0.1:29094" ;;
    kafka-4.2) echo "127.0.0.1:29095" ;;
    kafka-4.3) echo "127.0.0.1:29096" ;;
    kafka-4.4) echo "127.0.0.1:29097" ;;
    rustkafka) echo "127.0.0.1:29098" ;;
    *) echo "Unknown target: $1" >&2; exit 1 ;;
  esac
}

kip848_for() {
  case "$1" in
    kafka-3.9) echo "false" ;;
    kafka-4.0|kafka-4.1|kafka-4.2|kafka-4.3|kafka-4.4|rustkafka) echo "true" ;;
    *) echo "false" ;;
  esac
}

RK_PID=""
RK_TMP_DIR=""
RK_JBOD_TARGET_DIR=""
cleanup() {
  if [[ -n "$RK_PID" ]]; then
    kill -INT "$RK_PID" 2>/dev/null || true
    wait "$RK_PID" 2>/dev/null || true
  fi
  if [[ -n "$RK_TMP_DIR" && -d "$RK_TMP_DIR" ]]; then
    rm -rf "$RK_TMP_DIR"
  fi
}
trap cleanup EXIT

if [[ " $TARGETS " == *" rustkafka "* ]]; then
  BIN="$ROOT_DIR/target/release/rustkafka"
  if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
    cargo build --release --locked --bin rustkafka --manifest-path "$ROOT_DIR/Cargo.toml"
  elif [[ ! -x "$BIN" ]]; then
    echo "ERROR: SKIP_BUILD=1 set but $BIN does not exist" >&2
    exit 1
  fi
  GIT_REV="$(git -C "$ROOT_DIR" rev-parse --short HEAD 2>/dev/null || echo unknown)"
  BIN_SHA="$(shasum -a 256 "$BIN" 2>/dev/null | awk '{print $1}' || sha256sum "$BIN" | awk '{print $1}')"
  echo ">>> Testing RustKafka binary commit=${GIT_REV} sha256=${BIN_SHA}"
  RK_TMP_DIR="$(mktemp -d)"
  mkdir -p "$RK_TMP_DIR/d0" "$RK_TMP_DIR/d1"
  RK_JBOD_TARGET_DIR="$RK_TMP_DIR/d1"
  cat > "$RK_TMP_DIR/rustkafka.toml" <<EOF
mode = "standalone"
node_id = 1
listen_addr = "127.0.0.1:29098"
advertise_host = "127.0.0.1"
cluster_addr = "127.0.0.1:29099"
http_addr = "127.0.0.1:28080"
data_dirs = ["$RK_TMP_DIR/d0", "$RK_TMP_DIR/d1"]

[advanced]
flush_policy = "replicated-async"
EOF
  "$BIN" start --config "$RK_TMP_DIR/rustkafka.toml" >/tmp/rustkafka-compat.log 2>&1 &
  RK_PID=$!
  for _ in $(seq 1 40); do
    if curl -fsS http://127.0.0.1:28080/readyz >/dev/null 2>&1; then break; fi
    sleep 0.1
  done
fi

RESULTS_FILE="$(mktemp)"
FAILURES=0

run_with_timeout() {
  local secs="$1"
  shift
  python3 -c '
import subprocess, sys
timeout = int(sys.argv[1])
cmd = sys.argv[2:]
try:
    p = subprocess.run(cmd, timeout=timeout)
    sys.exit(p.returncode)
except subprocess.TimeoutExpired:
    print(f"ERROR: command timed out after {timeout}s: {cmd}", file=sys.stderr)
    sys.exit(124)
' "$secs" "$@"
}

run_one() {
  local target="$1"
  local lang="$2"
  local bs
  bs="$(bootstrap_for "$target")"
  local k848
  k848="$(kip848_for "$target")"
  local log_file="/tmp/compat-${target}-${lang}.log"

  echo ">>> [${target} @ ${bs}] Running ${lang} compatibility suite..."
  local rc=0
  case "$lang" in
    java)
      (cd "$COMPAT_DIR/java" && run_with_timeout 180 mvn -B -q test -Dtest=KafkaCompatTest "-Dbootstrap=${bs}" "-Dtarget.label=${target}" "-Denable.kip848=${k848}") >"$log_file" 2>&1 || rc=$?
      ;;
    java44)
      if [[ "$target" != "rustkafka" && "$target" != "kafka-4.4" ]]; then
        echo "    [SKIP] ${target} x ${lang} (Kafka 4.4.0 protocol suite)"
        return 0
      fi
      local jbod_arg=""
      if [[ "$target" == "rustkafka" && -n "$RK_JBOD_TARGET_DIR" ]]; then
        jbod_arg="-Djbod.target.dir=${RK_JBOD_TARGET_DIR}"
      fi
      (cd "$COMPAT_DIR/java44" && run_with_timeout 180 mvn -B -q test -Dtest=Kafka44CompatTest "-Dbootstrap=${bs}" ${jbod_arg}) >"$log_file" 2>&1 || rc=$?
      ;;
    go)
      (cd "$COMPAT_DIR/go" && KAFKA_BOOTSTRAP="$bs" ENABLE_KIP848="$k848" run_with_timeout 150 go test -v -count=1 -timeout 140s ./...) >"$log_file" 2>&1 || rc=$?
      ;;
    go-sarama)
      (cd "$COMPAT_DIR/go-sarama" && KAFKA_BOOTSTRAP="$bs" run_with_timeout 150 go test -v -count=1 -timeout 140s ./...) >"$log_file" 2>&1 || rc=$?
      ;;
    python)
      (cd "$COMPAT_DIR/python" && KAFKA_BOOTSTRAP="$bs" ENABLE_KIP848="$k848" run_with_timeout 150 .venv/bin/pytest -v test_kafka_compat.py) >"$log_file" 2>&1 || rc=$?
      ;;
    python-ng)
      (cd "$COMPAT_DIR/python" && KAFKA_BOOTSTRAP="$bs" run_with_timeout 150 .venv/bin/pytest -v test_kafka_python_ng.py) >"$log_file" 2>&1 || rc=$?
      ;;
    rust)
      (cd "$COMPAT_DIR/rust" && KAFKA_BOOTSTRAP="$bs" ENABLE_KIP848="$k848" run_with_timeout 150 cargo test --test compat -- --nocapture --test-threads=1) >"$log_file" 2>&1 || rc=$?
      ;;
    node)
      (cd "$COMPAT_DIR/node" && KAFKA_BOOTSTRAP="$bs" run_with_timeout 150 npm test) >"$log_file" 2>&1 || rc=$?
      ;;
    *)
      echo "Unknown lang: $lang" >&2; exit 1
      ;;
  esac

  if [[ $rc -eq 0 ]]; then
    echo "    [PASS] ${target} x ${lang}"
    echo "${target}|${lang}|PASS|${log_file}" >> "$RESULTS_FILE"
  else
    echo "    [FAIL] ${target} x ${lang} (see ${log_file})"
    tail -n 25 "$log_file" | sed 's/^/      /'
    echo "${target}|${lang}|FAIL|${log_file}" >> "$RESULTS_FILE"
    FAILURES=$((FAILURES + 1))
  fi
}

for target in $TARGETS; do
  for lang in $LANGS; do
    run_one "$target" "$lang"
  done
done

echo ""
echo "==================== COMPATIBILITY MATRIX SUMMARY ===================="
printf "%-14s %-10s %-8s %s\n" "TARGET" "LANGUAGE" "STATUS" "LOG"
echo "----------------------------------------------------------------------"
while IFS='|' read -r t l st lf; do
  printf "%-14s %-10s %-8s %s\n" "$t" "$l" "$st" "$lf"
done < "$RESULTS_FILE"
echo "======================================================================"
rm -f "$RESULTS_FILE"

if [[ $FAILURES -gt 0 ]]; then
  echo "Matrix finished with ${FAILURES} failure(s)." >&2
  exit 1
fi
echo "ALL MATRIX CHECKS PASSED!"
