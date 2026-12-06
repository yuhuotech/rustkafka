#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${RUSTKAFKA_BIN:-$ROOT_DIR/target/release/rustkafka}"
CLUSTER_DIR="${RUSTKAFKA_CLUSTER_DIR:-$ROOT_DIR/.local-cluster-3node}"

# Port layout for 3-node local cluster on 127.0.0.1:
#   Node 1: Kafka :39092 | Raft :39192 | HTTP/UI :38081 | Rack rack-a
#   Node 2: Kafka :39093 | Raft :39193 | HTTP/UI :38082 | Rack rack-b
#   Node 3: Kafka :39094 | Raft :39194 | HTTP/UI :38083 | Rack rack-c
kafka_port() { echo $((39091 + $1)); }
raft_port()  { echo $((39191 + $1)); }
http_port()  { echo $((38080 + $1)); }
rack_for() {
  case "$1" in
    1) echo "rack-a" ;;
    2) echo "rack-b" ;;
    3) echo "rack-c" ;;
    *) echo "rack-x" ;;
  esac
}

ensure_bin() {
  if [[ ! -x "$BIN" ]]; then
    echo "Building release binary rustkafka..."
    cargo build --release --bin rustkafka --manifest-path "$ROOT_DIR/Cargo.toml"
  fi
}

pid_file() { echo "$CLUSTER_DIR/node$1.pid"; }
log_file() { echo "$CLUSTER_DIR/node$1.log"; }
data_dir() { echo "$CLUSTER_DIR/data/node$1"; }

is_running() {
  local id="$1"
  local pf
  pf="$(pid_file "$id")"
  [[ -f "$pf" ]] && kill -0 "$(cat "$pf")" 2>/dev/null
}

launch_node() {
  local id="$1"
  ensure_bin
  mkdir -p "$CLUSTER_DIR/data/node$id"
  if is_running "$id"; then
    echo "[Node $id] already running (PID $(cat "$(pid_file "$id")"))"
    return 0
  fi

  local kp rp hp rack
  kp="$(kafka_port "$id")"
  rp="$(raft_port "$id")"
  hp="$(http_port "$id")"
  rack="$(rack_for "$id")"

  local join_args=()
  for peer in 1 2 3; do
    if [[ "$peer" != "$id" ]]; then
      join_args+=(--join "127.0.0.1:$(raft_port "$peer")")
    fi
  done

  "$BIN" start \
    --cluster \
    --node-id "$id" \
    --listen "127.0.0.1:${kp}" \
    --advertise "127.0.0.1" \
    --cluster-addr "127.0.0.1:${rp}" \
    --http-addr "127.0.0.1:${hp}" \
    --rack "$rack" \
    --data-dir "$(data_dir "$id")" \
    "${join_args[@]}" \
    >>"$(log_file "$id")" 2>&1 &
  echo $! > "$(pid_file "$id")"
}

wait_node_ready() {
  local id="$1"
  local kp rp hp
  kp="$(kafka_port "$id")"
  rp="$(raft_port "$id")"
  hp="$(http_port "$id")"

  for _ in $(seq 1 120); do
    if curl -fsS "http://127.0.0.1:${hp}/readyz" >/dev/null 2>&1; then
      echo "[Node $id] READY  Kafka=127.0.0.1:${kp}  Raft=127.0.0.1:${rp}  UI=http://127.0.0.1:${hp}/  (PID $(cat "$(pid_file "$id")"))"
      return 0
    fi
    sleep 0.1
  done
  echo "[Node $id] FAILED to become ready; see $(log_file "$id")" >&2
  tail -n 30 "$(log_file "$id")" >&2 || true
  return 1
}

start_node() {
  local id="$1"
  launch_node "$id"
  wait_node_ready "$id"
}

stop_node() {
  local id="$1"
  local sig="${2:-INT}"
  local pf
  pf="$(pid_file "$id")"
  if [[ ! -f "$pf" ]]; then
    echo "[Node $id] not running"
    return 0
  fi
  local pid
  pid="$(cat "$pf")"
  if kill -0 "$pid" 2>/dev/null; then
    kill "-${sig}" "$pid" 2>/dev/null || true
    for _ in $(seq 1 50); do
      if ! kill -0 "$pid" 2>/dev/null; then
        break
      fi
      sleep 0.1
    done
    kill -9 "$pid" 2>/dev/null || true
    echo "[Node $id] stopped (SIG${sig}, PID ${pid})"
  fi
  rm -f "$pf"
}

cmd="${1:-status}"
case "$cmd" in
  up)
    if [[ "${2:-}" == "--fresh" ]]; then
      "$0" down --clean
    fi
    mkdir -p "$CLUSTER_DIR"
    if [[ -d "$(data_dir 1)/raft" || -d "$(data_dir 2)/raft" || -d "$(data_dir 3)/raft" ]]; then
      # Restarting an existing persisted 3-node Raft cluster: launch all 3 nodes concurrently
      # first so they form a 2-of-3 quorum before polling /readyz (avoids serial startup deadlock).
      launch_node 1
      launch_node 2
      launch_node 3
      wait_node_ready 1
      wait_node_ready 2
      wait_node_ready 3
    else
      # Fresh cluster bootstrap: bring up Node 1 first, then join Nodes 2 and 3.
      start_node 1
      start_node 2
      start_node 3
    fi
    echo ""
    echo "3-Node RustKafka cluster is UP:"
    echo "  Bootstrap Servers : 127.0.0.1:39092,127.0.0.1:39093,127.0.0.1:39094"
    echo "  Web UI (Node 1-3) : http://127.0.0.1:38081/  http://127.0.0.1:38082/  http://127.0.0.1:38083/"
    ;;
  down)
    stop_node 3 INT
    stop_node 2 INT
    stop_node 1 INT
    if [[ "${2:-}" == "--clean" ]]; then
      rm -rf "$CLUSTER_DIR"
      echo "Cleaned cluster directory: $CLUSTER_DIR"
    fi
    ;;
  start-node)
    start_node "${2:?usage: $0 start-node <1|2|3>}"
    ;;
  stop-node)
    stop_node "${2:?usage: $0 stop-node <1|2|3>}" INT
    ;;
  kill-node)
    stop_node "${2:?usage: $0 kill-node <1|2|3>}" KILL
    ;;
  status)
    for id in 1 2 3; do
      kp="$(kafka_port "$id")"
      hp="$(http_port "$id")"
      if is_running "$id"; then
        health="$(curl -fsS "http://127.0.0.1:${hp}/readyz" 2>/dev/null || echo "NOT_READY")"
        echo "Node $id: UP   PID=$(cat "$(pid_file "$id")")  Kafka=127.0.0.1:${kp}  Health=${health}"
      else
        echo "Node $id: DOWN Kafka=127.0.0.1:${kp}"
      fi
    done
    ;;
  logs)
    id="${2:?usage: $0 logs <1|2|3>}"
    tail -n 60 "$(log_file "$id")"
    ;;
  *)
    echo "Usage: $0 {up [--fresh]|down [--clean]|status|start-node <1|2|3>|stop-node <1|2|3>|kill-node <1|2|3>|logs <1|2|3>}" >&2
    exit 1
    ;;
esac
