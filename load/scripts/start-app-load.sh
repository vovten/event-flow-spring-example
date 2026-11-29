#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
JAR="$ROOT_DIR/target/event-flow-spring-example-0.0.1.jar"
CONFIG="${LOAD_CONFIG:-$ROOT_DIR/load/config/application-load-internal.yaml}"
RUN_ID="${1:-$(date +%Y%m%d-%H%M%S)}"
shift || true

RUN_DIR="$ROOT_DIR/load/results/$RUN_ID"
STORE_TABLE="event_store_load_${RUN_ID//-/_}"
RETRY_TABLE="event_retry_load_${RUN_ID//-/_}"
ENV_FILE="/tmp/ef-load-env"
PID_FILE="$RUN_DIR/app.pid"
JFR_FILE="$RUN_DIR/load.jfr"

# Memory/thread caps protect the host from the known unbounded-pool failure.
MEM_LIMIT="${MEM_LIMIT:-1200M}"
TASKS_MAX="${TASKS_MAX:-900}"
THREAD_LIMIT="${THREAD_LIMIT:-800}"
JAVA_XMS="${JAVA_XMS:-256m}"
JAVA_XMX="${JAVA_XMX:-384m}"
JAVA_XSS="${JAVA_XSS:-256k}"

if [ ! -f "$JAR" ]; then
  echo "JAR not found: $JAR (run: mvn clean package -DskipTests)" >&2
  exit 1
fi

if ss -ltn 2>/dev/null | grep -q ':8080'; then
  echo "Port 8080 is busy; stop the previous app first" >&2
  exit 1
fi

mkdir -p "$RUN_DIR"
rm -f "$PID_FILE"

JAVA_CMD=(
  java
  -Xms"$JAVA_XMS" -Xmx"$JAVA_XMX" -Xss"$JAVA_XSS"
  -XX:MaxMetaspaceSize=192m
  -XX:ReservedCodeCacheSize=64m
  -XX:MaxDirectMemorySize=96m
  -XX:+ExitOnOutOfMemoryError
  -XX:StartFlightRecording=filename="$JFR_FILE",settings=profile,dumponexit=true
  -Xlog:gc*:file="$RUN_DIR/gc.log":time,uptime,level,tags
  -jar "$JAR"
  --spring.config.additional-location="file:$CONFIG"
  --event-flow.publisher.lifecycle.store.table-name="$STORE_TABLE"
  --event-flow.publisher.lifecycle.retry.table-name="$RETRY_TABLE"
  --logging.file.name="$RUN_DIR/app.log"
  "$@"
)

if command -v systemd-run >/dev/null 2>&1; then
  systemd-run --user --scope --expand-environment=no \
    -p MemoryMax="$MEM_LIMIT" -p TasksMax="$TASKS_MAX" \
    -- bash -c 'echo $$ > "$1"; shift; exec "$@"' _ "$PID_FILE" "${JAVA_CMD[@]}" \
    > "$RUN_DIR/app-stdout.log" 2>&1 &
  LAUNCHER_PID=$!
else
  prlimit --nproc="$TASKS_MAX" -- "${JAVA_CMD[@]}" \
    > "$RUN_DIR/app-stdout.log" 2>&1 &
  LAUNCHER_PID=$!
  echo "$LAUNCHER_PID" > "$PID_FILE"
fi

PID=""
for _ in $(seq 1 60); do
  if [ -s "$PID_FILE" ]; then
    PID="$(cat "$PID_FILE")"
    if kill -0 "$PID" 2>/dev/null && curl -fsS http://localhost:8080/actuator/health >/dev/null 2>&1; then
      break
    fi
  fi
  if ! kill -0 "$LAUNCHER_PID" 2>/dev/null && [ ! -s "$PID_FILE" ]; then
    echo "Launcher exited during startup" >&2
    tail -50 "$RUN_DIR/app-stdout.log" >&2 || true
    tail -50 "$RUN_DIR/app.log" >&2 || true
    exit 1
  fi
  sleep 1
done

if [ -z "$PID" ] || ! kill -0 "$PID" 2>/dev/null; then
  echo "App did not become healthy in 60s" >&2
  tail -50 "$RUN_DIR/app.log" >&2 || true
  exit 1
fi

"$ROOT_DIR/load/scripts/watchdog.sh" "$PID" "$THREAD_LIMIT" "$RUN_DIR/watchdog.log" &
WATCHDOG_PID=$!

cat > "$ENV_FILE" <<EOF
RUN_ID=$RUN_ID
RUN_DIR=$RUN_DIR
STORE_TABLE=$STORE_TABLE
RETRY_TABLE=$RETRY_TABLE
APP_PID=$PID
WATCHDOG_PID=$WATCHDOG_PID
THREAD_LIMIT=$THREAD_LIMIT
EOF

echo "Started app pid=$PID run=$RUN_ID"
echo "  store=$STORE_TABLE"
echo "  retry=$RETRY_TABLE"
echo "  cgroup MemoryMax=$MEM_LIMIT TasksMax=$TASKS_MAX"
echo "  watchdog threads>$THREAD_LIMIT"
echo "Health: UP"
