#!/usr/bin/env bash
# Stops the app started by start-app.sh.
set -euo pipefail

source /tmp/ef-load-env

if kill -0 "$APP_PID" 2>/dev/null; then
  kill -TERM "$APP_PID"
  for _ in $(seq 1 40); do
    kill -0 "$APP_PID" 2>/dev/null || break
    sleep 0.5
  done
fi

echo "App stopped (mode=$MODE pid=$APP_PID)"
