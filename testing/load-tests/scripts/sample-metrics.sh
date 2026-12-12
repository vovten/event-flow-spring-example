#!/usr/bin/env bash
set -euo pipefail

source /tmp/ef-load-env

BASE="http://localhost:8080"
DURATION="${DURATION_SECONDS:-180}"
INTERVAL="${SAMPLE_INTERVAL:-5}"
OUT="${SAMPLES_OUT:-$RUN_DIR/metrics-samples.csv}"

metric() {
  local name="$1"
  local query="${2:-}"
  local url="$BASE/actuator/metrics/$name"
  if [ -n "$query" ]; then
    url="$url?tag=$query"
  fi
  curl -fsS "$url" 2>/dev/null \
    | python3 -c 'import sys,json; d=json.load(sys.stdin); print(d["measurements"][0]["value"])' \
    2>/dev/null || echo ""
}

echo "ts,process_cpu,system_cpu,hikari_active,hikari_pending,hikari_idle,tomcat_busy,heap_used,jvm_threads" > "$OUT"

END=$((SECONDS + DURATION))
while [ "$SECONDS" -lt "$END" ]; do
  ts="$(date +%s)"
  process_cpu="$(metric process.cpu.usage)"
  system_cpu="$(metric system.cpu.usage)"
  hikari_active="$(metric hikaricp.connections.active)"
  hikari_pending="$(metric hikaricp.connections.pending)"
  hikari_idle="$(metric hikaricp.connections.idle)"
  tomcat_busy="$(metric tomcat.threads.busy)"
  heap_used="$(metric jvm.memory.used 'area:heap')"
  jvm_threads="$(metric jvm.threads.live)"
  echo "$ts,$process_cpu,$system_cpu,$hikari_active,$hikari_pending,$hikari_idle,$tomcat_busy,$heap_used,$jvm_threads" >> "$OUT"
  sleep "$INTERVAL"
done

echo "Samples saved to $OUT"
