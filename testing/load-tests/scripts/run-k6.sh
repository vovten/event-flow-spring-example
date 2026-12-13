#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# load-tests directory, derived from this script's location — rename-proof
LOAD_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source /tmp/ef-load-env

SCRIPT="${1:?usage: run-k6.sh <script-name.js> [extra k6 args...]}"
shift

docker run --rm --network host \
  --user "$(id -u):$(id -g)" \
  -v "$RUN_DIR:/results" \
  -v "$LOAD_DIR/k6:/scripts:ro" \
  -e "BASE_URL=${BASE_URL:-http://localhost:8080}" \
  -e "RATE=${RATE:-50}" \
  -e "DURATION=${DURATION:-2m}" \
  -e "PRE_VUS=${PRE_VUS:-50}" \
  -e "MAX_VUS=${MAX_VUS:-500}" \
  grafana/k6 run \
  --summary-export="/results/k6-$(basename "$SCRIPT" .js)${SUMMARY_SUFFIX:+-$SUMMARY_SUFFIX}-summary.json" \
  "$@" "/scripts/$SCRIPT"
