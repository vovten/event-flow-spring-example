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

# k6 runs in a sibling container; without its CPU usage the dropped
# iterations at high rates cannot be attributed to the generator vs the app.
k6_stats() {
  local k6_ids stats
  k6_ids="$(docker ps -q --filter ancestor=grafana/k6 2>/dev/null || true)"
  if [ -n "$k6_ids" ]; then
    stats="$(docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}}' $k6_ids 2>/dev/null | head -1 || true)"
    echo "${stats:-,,}"
  fi
}

echo "ts,process_cpu,system_cpu,hikari_active,hikari_pending,hikari_idle,tomcat_busy,heap_used,jvm_threads,k6_cpu,k6_mem" > "$OUT"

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
  k6_cpu=""; k6_mem=""
  IFS=',' read -r k6_cpu k6_mem _ <<< "$(k6_stats)"
  echo "$ts,$process_cpu,$system_cpu,$hikari_active,$hikari_pending,$hikari_idle,$tomcat_busy,$heap_used,$jvm_threads,$k6_cpu,$k6_mem" >> "$OUT"
  sleep "$INTERVAL"
done

echo "Samples saved to $OUT"
