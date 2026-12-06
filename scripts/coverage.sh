#!/usr/bin/env bash
set -euo pipefail

MIN_LINES="${MIN_LINES:-80}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COV_DIR="$ROOT_DIR/target/llvm-cov"
SYSROOT="$(rustc --print sysroot)"
HOST="$(rustc -vV | awk '/host:/ {print $2}')"
LLVM_PROFDATA="$SYSROOT/lib/rustlib/$HOST/bin/llvm-profdata"
LLVM_COV="$SYSROOT/lib/rustlib/$HOST/bin/llvm-cov"

if [[ ! -x "$LLVM_PROFDATA" || ! -x "$LLVM_COV" ]]; then
  echo "ERROR: llvm-tools not found. Run: rustup component add llvm-tools-preview" >&2
  exit 1
fi

rm -rf "$COV_DIR"
mkdir -p "$COV_DIR"

export LLVM_PROFILE_FILE="$COV_DIR/rk-%p-%m.profraw"
export RUSTFLAGS="-C instrument-coverage"

echo "==> Running workspace tests with LLVM coverage instrumentation..."
TEST_JSON="$COV_DIR/test-binaries.json"
cargo test --workspace --no-fail-fast --message-format=json > "$TEST_JSON"

BINARIES=()
while IFS= read -r bin; do
  [[ -n "$bin" && -x "$bin" ]] && BINARIES+=("$bin")
done < <(python3 -c '
import json, sys
seen = set()
for line in open(sys.argv[1]):
    try:
        msg = json.loads(line)
    except Exception:
        continue
    if msg.get("reason") == "compiler-artifact":
        exe = msg.get("executable")
        if exe and exe not in seen:
            seen.add(exe)
            print(exe)
' "$TEST_JSON")

if [[ ${#BINARIES[@]} -eq 0 ]]; then
  echo "ERROR: no test executables found" >&2
  exit 1
fi

"$LLVM_PROFDATA" merge -sparse "$COV_DIR"/*.profraw -o "$COV_DIR/merged.profdata"

OBJECT_ARGS=()
for i in "${!BINARIES[@]}"; do
  if [[ $i -eq 0 ]]; then
    OBJECT_ARGS+=("${BINARIES[$i]}")
  else
    OBJECT_ARGS+=("-object" "${BINARIES[$i]}")
  fi
done

echo "==> Coverage Summary (workspace crates):"
SUMMARY_OUT=$("$LLVM_COV" report \
  --use-color=false \
  --ignore-filename-regex='(/.cargo/registry|/rustc/|/.rustup/|/target/.*/build/|/tests/)' \
  --instr-profile="$COV_DIR/merged.profdata" \
  "${OBJECT_ARGS[@]}")

echo "$SUMMARY_OUT"

"$LLVM_COV" export \
  --format=lcov \
  --ignore-filename-regex='(/.cargo/registry|/rustc/|/.rustup/|/target/.*/build/|/tests/)' \
  --instr-profile="$COV_DIR/merged.profdata" \
  "${OBJECT_ARGS[@]}" > "$COV_DIR/lcov.info"

"$LLVM_COV" export \
  --summary-only \
  --ignore-filename-regex='(/.cargo/registry|/rustc/|/.rustup/|/target/.*/build/|/tests/)' \
  --instr-profile="$COV_DIR/merged.profdata" \
  "${OBJECT_ARGS[@]}" > "$COV_DIR/summary.json"

python3 - "$COV_DIR/summary.json" "$MIN_LINES" "$COV_DIR/lcov.info" <<'PY'
import json, sys
with open(sys.argv[1], "r", encoding="utf-8") as f:
    summary = json.load(f)
actual = float(summary["data"][0]["totals"]["lines"]["percent"])
threshold = float(sys.argv[2])
print(f"==> Total workspace line coverage: {actual:.2f}% (gate: >= {threshold:.2f}%, lcov: {sys.argv[3]})")
if actual < threshold:
    print(f"FAIL: line coverage {actual:.2f}% is below gate {threshold:.2f}%", file=sys.stderr)
    sys.exit(1)
print(f"PASS: line coverage {actual:.2f}% >= {threshold:.2f}%")
PY
