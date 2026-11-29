#!/usr/bin/env bash
set -euo pipefail

PID="${1:?usage: watchdog.sh <pid> [thread-limit] [logfile]}"
THREAD_LIMIT="${2:-800}"
LOG="${3:-/tmp/ef-watchdog.log}"
MIN_AVAILABLE_MB="${MIN_AVAILABLE_MB:-200}"

while kill -0 "$PID" 2>/dev/null; do
  threads="$(curl -fsS --max-time 2 http://localhost:8080/actuator/metrics/jvm.threads.live 2>/dev/null \
    | python3 -c 'import sys,json; print(int(json.load(sys.stdin)["measurements"][0]["value"]))' \
    2>/dev/null || echo "")"
  available_mb="$(awk '/MemAvailable/{print int($2/1024)}' /proc/meminfo)"

  echo "$(date -Is) pid=$PID threads=${threads:-?} mem_available_mb=$available_mb" >> "$LOG"

  if [ -n "$threads" ] && [ "$threads" -gt "$THREAD_LIMIT" ]; then
    echo "$(date -Is) KILL reason=thread_limit limit=$THREAD_LIMIT threads=$threads" >> "$LOG"
    kill -TERM "$PID" 2>/dev/null || true
    sleep 2
    kill -KILL "$PID" 2>/dev/null || true
    exit 0
  fi

  if [ "$available_mb" -lt "$MIN_AVAILABLE_MB" ]; then
    echo "$(date -Is) KILL reason=low_memory available_mb=$available_mb" >> "$LOG"
    kill -TERM "$PID" 2>/dev/null || true
    sleep 2
    kill -KILL "$PID" 2>/dev/null || true
    exit 0
  fi

  sleep 1
done
