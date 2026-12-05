#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE="docker compose -f $DIR/docker-compose-cluster.yml"

case "${1:-status}" in
  up)
    $COMPOSE up -d --wait
    $COMPOSE ps
    echo "3-Node Apache Kafka 4.4 KRaft Cluster ready at: 127.0.0.1:39095,127.0.0.1:39096,127.0.0.1:39097"
    ;;
  down)
    $COMPOSE down -v
    ;;
  status)
    $COMPOSE ps
    ;;
  stop-node)
    docker stop "rk-k44-node${2:?usage: $0 stop-node <1|2|3>}"
    ;;
  kill-node)
    docker kill "rk-k44-node${2:?usage: $0 kill-node <1|2|3>}"
    ;;
  start-node)
    docker start "rk-k44-node${2:?usage: $0 start-node <1|2|3>}"
    ;;
  *)
    echo "Usage: $0 {up|down|status|stop-node <1|2|3>|kill-node <1|2|3>|start-node <1|2|3>}" >&2
    exit 1
    ;;
esac
