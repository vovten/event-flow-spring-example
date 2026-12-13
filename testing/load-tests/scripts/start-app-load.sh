#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
# load-tests directory, derived from this script's location — rename-proof
LOAD_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
JAR="$ROOT_DIR/target/event-flow-spring-example-0.0.1.jar"
CONFIG="${CONFIG_PATH:-$LOAD_DIR/config/application-load-internal.yaml}"
RUN_ID="${1:-$(date +%Y%m%d-%H%M%S)}"
RUN_DIR="$LOAD_DIR/results/$RUN_ID"
STORE_TABLE="event_store_load_${RUN_ID//-/_}"
RETRY_TABLE="event_retry_load_${RUN_ID//-/_}"
ENV_FILE="/tmp/ef-load-env"

if [ ! -f "$JAR" ]; then
  echo "JAR not found: $JAR (run: mvn clean package -DskipTests)" >&2
  exit 1
fi

if ss -ltn 2>/dev/null | grep -q ':8080'; then
  echo "Port 8080 is busy; stop the previous app first" >&2
  exit 1
fi

mkdir -p "$RUN_DIR"

java -Xms512m -Xmx1g \
  -Xlog:gc*:file="$RUN_DIR/gc.log":time,uptime,level,tags \
  -jar "$JAR" \
  --spring.config.additional-location="file:$CONFIG" \
  --event-flow.publisher.lifecycle.store.table-name="$STORE_TABLE" \
  --event-flow.publisher.lifecycle.retry.table-name="$RETRY_TABLE" \
  --logging.file.name="$RUN_DIR/app.log" \
  > "$RUN_DIR/app-stdout.log" 2>&1 &

PID=$!

cat > "$ENV_FILE" <<EOF
RUN_ID=$RUN_ID
RUN_DIR=$RUN_DIR
STORE_TABLE=$STORE_TABLE
RETRY_TABLE=$RETRY_TABLE
APP_PID=$PID
EOF

echo "Started app pid=$PID run=$RUN_ID"
echo "  store=$STORE_TABLE"
echo "  retry=$RETRY_TABLE"

for _ in $(seq 1 60); do
  if curl -fsS http://localhost:8080/actuator/health >/dev/null 2>&1; then
    echo "Health: UP"
    exit 0
  fi
  if ! kill -0 "$PID" 2>/dev/null; then
    echo "App exited during startup" >&2
    tail -50 "$RUN_DIR/app.log" >&2 || true
    exit 1
  fi
  sleep 1
done

echo "App did not become healthy in 60s" >&2
tail -50 "$RUN_DIR/app.log" >&2 || true
exit 1
