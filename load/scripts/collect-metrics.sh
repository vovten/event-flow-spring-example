#!/usr/bin/env bash
set -euo pipefail

source /tmp/ef-load-env

BASE="http://localhost:8080"
METRICS=(
  jvm.memory.used
  jvm.memory.max
  jvm.gc.pause
  jvm.gc.live.data.size
  jvm.threads.live
  hikaricp.connections.active
  hikaricp.connections.idle
  hikaricp.connections.pending
  hikaricp.connections.max
  tomcat.threads.busy
  tomcat.threads.config.max
  http.server.requests
  process.cpu.usage
  system.cpu.usage
)

curl -fsS "$BASE/actuator/metrics" > "$RUN_DIR/metrics-list.json" || true
for metric in "${METRICS[@]}"; do
  curl -fsS "$BASE/actuator/metrics/$metric" > "$RUN_DIR/metrics-$metric.json" 2>/dev/null \
    || echo "$metric" >> "$RUN_DIR/metrics-missing.txt"
done

docker stats --no-stream --format \
  'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.NetIO}}\t{{.BlockIO}}' \
  > "$RUN_DIR/docker-stats.txt"
free -h > "$RUN_DIR/free.txt"
uptime > "$RUN_DIR/uptime.txt"
ps -o pid,%cpu,%mem,rss,vsz,etime,cmd -p "$APP_PID" > "$RUN_DIR/app-process.txt" || true
jcmd "$APP_PID" GC.heap_info > "$RUN_DIR/heap-info.txt" 2>&1 || true
jcmd "$APP_PID" Thread.print > "$RUN_DIR/thread-dump.txt" 2>&1 || true
grep -c '^"' "$RUN_DIR/thread-dump.txt" > "$RUN_DIR/thread-count.txt" 2>/dev/null || true

echo "Metrics saved to $RUN_DIR"
