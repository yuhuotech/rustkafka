#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPAT_DIR="$ROOT_DIR/tests/compat"
CLUSTER_SH="$ROOT_DIR/scripts/cluster-3node.sh"
if [[ -d /opt/homebrew/opt/openssl@3 ]]; then
  export OPENSSL_DIR=/opt/homebrew/opt/openssl@3
  export OPENSSL_ROOT_DIR=/opt/homebrew/opt/openssl@3
fi
KEEP_CLUSTER="${KEEP_CLUSTER:-true}"

cleanup() {
  if [[ "$KEEP_CLUSTER" != "true" ]]; then
    "$CLUSTER_SH" down --clean || true
  fi
}
trap cleanup EXIT

echo "=================================================================="
echo " Starting Local 3-Node RustKafka Cluster (ports 39092/39093/39094)"
echo "=================================================================="
"$CLUSTER_SH" up --fresh

# Single-seed bootstrap (Node 1 only) proves full cluster discovery + cross-broker routing!
BS="127.0.0.1:39092"

echo ""
echo ">>> [3-Node RustKafka] Running Java Cluster Suite..."
(cd "$COMPAT_DIR/java" && mvn -B -q test -Dtest=SecurityAndClusterTest#testCluster3NodeFull -Dcluster.bootstrap="$BS")
echo "    [PASS] 3-node rustkafka x java"

echo ""
echo ">>> [3-Node RustKafka] Running Go Cluster Suite..."
(cd "$COMPAT_DIR/go" && CLUSTER_BOOTSTRAP="$BS" go test -v -count=1 -run TestCluster3Node_Go ./...)
echo "    [PASS] 3-node rustkafka x go"

echo ""
echo ">>> [3-Node RustKafka] Running Rust Cluster Suite..."
(cd "$COMPAT_DIR/rust" && CLUSTER_BOOTSTRAP="$BS" cargo test --test cluster_security test_cluster_3node_full -- --nocapture)
echo "    [PASS] 3-node rustkafka x rust"

echo ""
echo ">>> [3-Node RustKafka] Running Python Cluster + Real SIGKILL Chaos Failover Suite..."
(cd "$COMPAT_DIR/python" && CLUSTER_BOOTSTRAP="$BS" CLUSTER_CONTROL_SCRIPT="$CLUSTER_SH" \
  .venv/bin/pytest -v test_security_and_cluster.py -k test_cluster_3node_full_and_chaos_failover)
echo "    [PASS] 3-node rustkafka x python (+ SIGKILL failover & ISR recovery)"

echo ""
echo "==================== 3-NODE CLUSTER STATUS ===================="
"$CLUSTER_SH" status
echo "==============================================================="
echo "ALL 4-LANGUAGE 3-NODE CLUSTER & CHAOS FAILOVER TESTS PASSED!"
