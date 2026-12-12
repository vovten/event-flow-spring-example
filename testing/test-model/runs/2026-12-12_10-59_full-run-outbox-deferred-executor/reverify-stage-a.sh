#!/usr/bin/env bash
# Re-verification of run_stage_a.py after the APP-11 oracle fix (2026-12-12):
# the subscriber fallback logs via System.out, which the orchestrator sends to
# instance-api-default.console, not to the logback file. The fixed oracle reads
# both. This wrapper starts a fresh default instance (EventLifecycleDispatcher
# DEBUG, required by LIF-01/LIF-02), removes the attempt-1 log/console so the
# oracles count only fresh evidence, runs the stage script, and stops it.
#
# Launched detached (setsid) so tool-session kills cannot reach the tree.
set -u
cd /home/vovten/Projects/event-flow-spring-example
export EVF_RUN=docs/test-model/runs/2026-12-12_10-59_full-run-outbox-deferred-executor
R="$EVF_RUN"
JAR=target/event-flow-spring-example-0.0.1.jar
LOG="$R/logs/api-default.log"
CONSOLE="$R/logs/instance-api-default.console"
EXITF="$R/logs/reverify-stage-a.exit"
: > "$EXITF"

rm -f "$LOG" "$CONSOLE"
java -jar "$JAR" \
    --logging.level.io.github.vovten.eventflow.lifecycle.EventLifecycleDispatcher=DEBUG \
    --logging.file.name="$LOG" > "$CONSOLE" 2>&1 &
PID=$!
ok=0
for _ in $(seq 1 90); do
    if curl -sf --max-time 2 http://localhost:8080/actuator/health > /dev/null 2>&1; then
        ok=1; break
    fi
    kill -0 "$PID" 2>/dev/null || break
    sleep 1
done

if [ "$ok" -eq 1 ]; then
    echo "instance up pid=$PID" >> "$EXITF"
    timeout 900 python3 docs/test-model/harness/run_stage_a.py \
        > "$R/logs/reverify-stage-a.out" 2>&1
    echo "stage_a rc=$?" >> "$EXITF"
else
    echo "instance FAILED to start (see $CONSOLE)" >> "$EXITF"
fi

kill -TERM "$PID" 2>/dev/null
for _ in $(seq 1 20); do
    kill -0 "$PID" 2>/dev/null || break
    sleep 0.5
done
kill -9 "$PID" 2>/dev/null
echo "done" >> "$EXITF"