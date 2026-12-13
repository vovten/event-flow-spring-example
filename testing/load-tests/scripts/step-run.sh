#!/usr/bin/env bash
# Step run at 1000/2000/3000 rps against an already-started instance.
# Usage: bash step-run.sh <tag> <k6-script> <outdir> [rates...]
set -uo pipefail

TAG="${1:?tag}"
SCRIPT="${2:?script}"
OUT="${3:?outdir}"
shift 3
RATES=("$@")
[ ${#RATES[@]} -eq 0 ] && RATES=(1000 2000 3000)

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
mkdir -p "$OUT"

for R in "${RATES[@]}"; do
  echo "=== ${TAG} @ ${R} rps ==="
  BASE_URL=http://localhost:8080 RATE="$R" DURATION=60s PRE_VUS=200 MAX_VUS=4000 \
    SUMMARY_SUFFIX="${TAG}-${R}rps" \
    bash "$ROOT_DIR/testing/load-tests/scripts/run-k6.sh" "$SCRIPT" \
    > "$OUT/k6-${R}rps.log" 2>&1
  rc=$?
  # Compact one-line summary from the k6 output.
  grep -E "http_req_duration\.\.\.\.|http_req_failed\.\.\.|http_reqs\.\.\.|dropped_iterations|checks_failed" \
    "$OUT/k6-${R}rps.log" | sed 's/^ *//' | head -6
  echo "rc=$rc"
  sleep 20   # let the pipeline drain before the next step
done
