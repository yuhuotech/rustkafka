#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$DIR/docker-compose.yml"

service_for() {
  case "$1" in
    3.9|3.9.2) echo "kafka-3-9" ;;
    4.0|4.0.2) echo "kafka-4-0" ;;
    4.1|4.1.2) echo "kafka-4-1" ;;
    4.2|4.2.2) echo "kafka-4-2" ;;
    4.3|4.3.2) echo "kafka-4-3" ;;
    4.4|4.4.0) echo "kafka-4-4" ;;
    all) echo "" ;;
    *) echo "Unknown version '$1'. Expected: 3.9 | 4.0 | 4.1 | 4.2 | 4.3 | 4.4 | all" >&2; exit 1 ;;
  esac
}

CMD="${1:-status}"
VER="${2:-all}"

case "$CMD" in
  up)
    SVC="$(service_for "$VER")"
    if [[ -n "$SVC" ]]; then
      docker compose -f "$COMPOSE_FILE" up -d --wait "$SVC"
    else
      docker compose -f "$COMPOSE_FILE" up -d --wait
    fi
    ;;
  down)
    docker compose -f "$COMPOSE_FILE" down -v
    ;;
  status)
    docker compose -f "$COMPOSE_FILE" ps
    ;;
  logs)
    SVC="$(service_for "$VER")"
    docker compose -f "$COMPOSE_FILE" logs --tail=100 $SVC
    ;;
  *)
    echo "Usage: $0 {up [3.9|4.0|4.1|4.2|all]|down|status|logs [ver]}" >&2
    exit 1
    ;;
esac
