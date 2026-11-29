#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RUN_ID="${1:?usage: run-experiment.sh <run-id> <rate> <duration> [app args...]}"
RATE="${2:?usage: run-experiment.sh <run-id> <rate> <duration> [app args...]}"
DURATION="${3:-60s}"
shift 3 || true
APP_ARGS=("$@")
DRAIN_SECONDS="${DRAIN_SECONDS:-0}"

"$ROOT_DIR/load/scripts/start-app-load.sh" "$RUN_ID" "${APP_ARGS[@]}"
source /tmp/ef-load-env

SAMPLES_OUT="$RUN_DIR/samples-${RATE}rps.csv" \
DURATION_SECONDS=3600 \
SAMPLE_INTERVAL=2 \
  "$ROOT_DIR/load/scripts/sample-metrics.sh" \
  > "$RUN_DIR/sampler-${RATE}rps.log" 2>&1 &
SAMPLER_PID=$!

set +e
RATE="$RATE" DURATION="$DURATION" SUMMARY_SUFFIX="${RATE}rps" \
  "$ROOT_DIR/load/scripts/run-k6.sh" step.js
K6_EXIT=$?
set -e

if [ "$DRAIN_SECONDS" -gt 0 ]; then
  echo "Draining for ${DRAIN_SECONDS}s..."
  sleep "$DRAIN_SECONDS"
fi

kill "$SAMPLER_PID" 2>/dev/null || true
wait "$SAMPLER_PID" 2>/dev/null || true

"$ROOT_DIR/load/scripts/collect-metrics.sh" || true
"$ROOT_DIR/load/scripts/cleanup.sh"
"$ROOT_DIR/load/scripts/check-internal.sh" | tee "$RUN_DIR/check-${RATE}rps.txt"

exit "$K6_EXIT"
