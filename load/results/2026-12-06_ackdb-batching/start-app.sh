#!/usr/bin/env bash
# Starts the SUT for the ack-db-batching comparison run.
# Usage: start-app.sh <off|on>
set -euo pipefail

MODE="${1:?usage: start-app.sh <off|on>}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
JAR="$ROOT_DIR/target/event-flow-spring-example-0.0.1.jar"
CONFIG="$ROOT_DIR/load/config/application-load-kafka.yaml"
RUN_DIR="$ROOT_DIR/load/results/2026-12-06_ackdb-batching"
source /tmp/ef-ackbatch-ids

case "$MODE" in
  off)
    TOPIC="evf-ackbatch-off-$EPOCH"
    GROUP="evf-ackbatch-group-off-$EPOCH"
    STORE_TABLE="event_store_load_ackbatch_off"
    RETRY_TABLE="event_retry_load_ackbatch_off"
    ;;
  on)
    TOPIC="evf-ackbatch-on-$EPOCH"
    GROUP="evf-ackbatch-group-on-$EPOCH"
    STORE_TABLE="event_store_load_ackbatch_on"
    RETRY_TABLE="event_retry_load_ackbatch_on"
    ;;
  *)
    echo "unknown mode: $MODE" >&2
    exit 2
    ;;
esac

if [ ! -f "$JAR" ]; then
  echo "JAR not found: $JAR (run: mvn clean package -DskipTests)" >&2
  exit 1
fi

if ss -ltn 2>/dev/null | grep -q ':8080'; then
  echo "Port 8080 is busy; stop the previous app first" >&2
  exit 1
fi

export EVF_TOPIC="$TOPIC"
export EVF_GROUP="$GROUP"

java -Xms512m -Xmx1g \
  -Xlog:gc*:file="$RUN_DIR/gc-$MODE.log":time,uptime,level,tags \
  -jar "$JAR" \
  --spring.profiles.active=fixtures \
  --spring.config.additional-location="file:$CONFIG" \
  --event-flow.publisher.lifecycle.store.table-name="$STORE_TABLE" \
  --event-flow.publisher.lifecycle.retry.table-name="$RETRY_TABLE" \
  --event-flow.publisher.lifecycle.ack-db-batching.enabled="$([ "$MODE" = on ] && echo true || echo false)" \
  --logging.file.name="$RUN_DIR/app-$MODE.log" \
  ${EXTRA_ARGS:-} \
  > "$RUN_DIR/app-$MODE-stdout.log" 2>&1 &

PID=$!

cat > /tmp/ef-load-env <<EOF
RUN_ID=2026-12-06_ackdb-batching
RUN_DIR=$RUN_DIR
MODE=$MODE
TOPIC=$TOPIC
GROUP=$GROUP
STORE_TABLE=$STORE_TABLE
RETRY_TABLE=$RETRY_TABLE
APP_PID=$PID
EOF

echo "Started app mode=$MODE pid=$PID topic=$TOPIC group=$GROUP"
echo "  store=$STORE_TABLE retry=$RETRY_TABLE"

for _ in $(seq 1 60); do
  if curl -fsS http://localhost:8080/actuator/health >/dev/null 2>&1; then
    echo "Health: UP"
    exit 0
  fi
  if ! kill -0 "$PID" 2>/dev/null; then
    echo "App exited during startup" >&2
    tail -50 "$RUN_DIR/app-$MODE.log" >&2 || true
    exit 1
  fi
  sleep 1
done

echo "App did not become healthy in 60s" >&2
tail -50 "$RUN_DIR/app-$MODE.log" >&2 || true
exit 1
