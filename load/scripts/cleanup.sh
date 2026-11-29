#!/usr/bin/env bash
set -euo pipefail

source /tmp/ef-load-env

if [ -n "${WATCHDOG_PID:-}" ] && kill -0 "$WATCHDOG_PID" 2>/dev/null; then
  kill "$WATCHDOG_PID" 2>/dev/null || true
  wait "$WATCHDOG_PID" 2>/dev/null || true
fi

if kill -0 "$APP_PID" 2>/dev/null; then
  kill -TERM "$APP_PID"
  for _ in $(seq 1 20); do
    kill -0 "$APP_PID" 2>/dev/null || break
    sleep 0.5
  done
  kill -KILL "$APP_PID" 2>/dev/null || true
fi

echo "App stopped (pid $APP_PID)"
echo "Tables kept for analysis: $STORE_TABLE, $RETRY_TABLE"
echo "To drop them (destructive, requires confirmation):"
echo "  docker exec my-postgres psql -U vova -d eventflow -c \"DROP TABLE IF EXISTS $RETRY_TABLE; DROP TABLE IF EXISTS $STORE_TABLE;\""
