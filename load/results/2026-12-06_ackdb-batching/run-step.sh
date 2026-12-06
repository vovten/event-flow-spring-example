#!/usr/bin/env bash
# Runs one constant-arrival-rate step against the app started by start-app.sh.
# Usage: run-step.sh <rate> <duration> <duration-seconds>
set -euo pipefail

RATE="${1:?usage: run-step.sh <rate> <duration> <duration-seconds>}"
DURATION="${2:-60s}"
DURATION_SECONDS="${3:?duration in seconds required}"

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
source /tmp/ef-load-env

export BASE_URL="http://localhost:8080"
export RATE
export DURATION
export SUMMARY_SUFFIX="$MODE-$RATE"
export SAMPLES_OUT="$RUN_DIR/metrics-$MODE-$RATE.csv"

DURATION_SECONDS="$DURATION_SECONDS" SAMPLES_OUT="$SAMPLES_OUT" \
  bash "$ROOT_DIR/load/scripts/sample-metrics.sh" >/dev/null 2>&1 &
SAMPLER=$!

bash "$ROOT_DIR/load/scripts/run-k6.sh" step-managed-kafka.js
wait "$SAMPLER" || true

# Kafka lag after the step.
docker run --rm --network host --entrypoint /opt/kafka/bin/kafka-consumer-groups.sh \
  apache/kafka:latest --bootstrap-server localhost:9092 --describe --group "$GROUP" \
  > "$RUN_DIR/lag-$MODE-$RATE.txt" 2>&1 || true
echo "--- lag $MODE $RATE ---"
tail -4 "$RUN_DIR/lag-$MODE-$RATE.txt" || true
