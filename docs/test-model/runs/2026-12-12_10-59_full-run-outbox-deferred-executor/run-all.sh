#!/usr/bin/env bash
# Orchestrator for the full test-model run 2026-12-12 (outbox-deferred-executor).
#
# Library under test: event-flow 2.0.0, branch feature/outbox-deferred-executor
# @ acf6d05 (01340b1 outboxDeferredExecutor bounding IMMEDIATE after-commit
# dispatch + acf6d05 Spring-builder rejection). Library installed 10:56, fat-jar
# rebuilt 10:59 with the fresh libs (verified via BOOT-INF/lib timestamps).
#
# Instance choreography (same as the 2026-12-12_09-58 orchestrator):
#
#   Phase 1  external default  :8080  (api-default.log, EventLifecycleDispatcher DEBUG)
#            -> run_api, run_stage_a, run_retry_local
#   Phase 2  run_rtl_overrides (self-managed :8085)
#   Phase 3  run_stage_b, run_stage_b2 (self-managed :8080)
#   Phase 4  external durable  :8080  (durable.log) -> run_retry_durable
#   Phase 5  run_rtd_overrides (:8086), run_rtd10_idemoff (:8080 self), run_rtdel
#            (:8087), run_rtdel01_fixture (:8087) — all self-managed
#   Phase 6  run_stage_cd (:8080/:8081 self), run_stage_e (:8090-8095), run_stage_f (:8096/8097)
#   Phase 7  external rerun2   :8081  (kafka-isolated.log, topic evf-run2-<TS>)
#            -> run_kafka2, run_ser_sto_2; then self-managed run_kafka (:8081),
#            run_kafka_earliest (:8082), run_kaf11_rtl17 (:8081)
#   Phase 8  external fixtures :8080  (fixtures-pub.log, topic evf-run-<TS>,
#            tables event_store_pub_<TS>) -> run_core, run_publication2, run_env_ser_key
#   Phase 9  run_dialects (:8088), run_final_checks (:8080 self), run_cfg_failfast,
#            run_manual_retry_bridge, run_outbox, run_dispatcher_backpressure,
#            run_kafka_backpressure — all self-managed
#   Phase 10 run_evidence_map + validate_results (gate)
#
# External instances are started/stopped by this script; each step is capped by
# `timeout`; exit codes go to results/exit-codes.txt.
set -u

cd /home/vovten/Projects/event-flow-spring-example
export EVF_RUN="docs/test-model/runs/2026-12-12_10-59_full-run-outbox-deferred-executor"
TS=20261212105940
H=docs/test-model/harness
JAR=target/event-flow-spring-example-0.0.1.jar
LOGDIR="$EVF_RUN/logs"
CODES="$EVF_RUN/results/exit-codes.txt"
: > "$LOGDIR/orchestrator.log"
: > "$CODES"

STEP_TIMEOUT=2400
INSTANCE_PIDS=()
LAST_PID=""

log() { echo "=== $(date '+%H:%M:%S') $*" >> "$LOGDIR/orchestrator.log"; }

step() {
    local name="$1"; shift
    log "START $name $*"
    timeout "$STEP_TIMEOUT" python3 "$H/$name" "$@" >> "$LOGDIR/orchestrator.log" 2>&1
    local rc=$?
    log "END   $name rc=$rc"
    echo "$name rc=$rc" >> "$CODES"
}

stop_instance() {
    local pid="${1:-}"
    [ -z "$pid" ] && return 0
    kill -TERM "$pid" 2>/dev/null
    for _ in $(seq 1 20); do
        kill -0 "$pid" 2>/dev/null || { sleep 2; return 0; }
        sleep 0.5
    done
    kill -9 "$pid" 2>/dev/null
    sleep 1
}

cleanup() {
    for pid in "${INSTANCE_PIDS[@]:-}"; do stop_instance "$pid"; done
}
trap cleanup EXIT TERM INT

# start_instance <logname> <env-string> -- java args...
start_instance() {
    local logname="$1" inst_env="$2"; shift 2
    local port=8080 a
    for a in "$@"; do
        case "$a" in --server.port=*) port="${a#*=}" ;; esac
    done
    env $inst_env java -jar "$JAR" "$@" \
        "--logging.file.name=$LOGDIR/$logname.log" \
        > "$LOGDIR/instance-$logname.console" 2>&1 &
    LAST_PID=$!
    INSTANCE_PIDS+=("$LAST_PID")
    local ok=0 i
    for i in $(seq 1 90); do
        if curl -sf --max-time 2 "http://localhost:$port/actuator/health" > /dev/null 2>&1; then
            ok=1; break
        fi
        kill -0 "$LAST_PID" 2>/dev/null || break
        sleep 1
    done
    if [ "$ok" -eq 1 ]; then
        log "instance $logname started pid=$LAST_PID port=$port"
        return 0
    fi
    log "instance $logname FAILED pid=$LAST_PID port=$port (see instance-$logname.console)"
    return 1
}

stop_last() { stop_instance "$LAST_PID"; LAST_PID=""; }

# ------------------------------------------------------------------ pre-flight
log "preflight: containers + jar + fixtures + topics"
docker ps --format '{{.Names}}' | grep -qE '^(broker|my-postgres|mysql-db|ms-sql-server)$' \
    || log "WARNING: not all containers are running"
[ -f "$JAR" ] || { log "FATAL: jar missing"; exit 1; }

for f in /tmp/evf-isolated.yaml /tmp/evf-local-only.yaml /tmp/evf-dispatcher-off.yaml \
         /tmp/evf-backpressure.yaml /tmp/evf-backpressure-full.yaml \
         /tmp/evf-kafka-backpressure.yaml /tmp/evf-badkafka.yaml \
         /tmp/evf-cfg06.yaml /tmp/evf-cfg07.yaml /tmp/evf-cfg08.yaml /tmp/evf-cfg10.yaml \
         /tmp/evf_pub /tmp/evf_topic /tmp/evf_rerun2_topic /tmp/evf_rerun2_ts; do
    [ -f "$f" ] || { log "FATAL: fixture missing: $f"; exit 1; }
done
grep -q "evf-run-$TS" /tmp/evf_pub || { log "FATAL: /tmp/evf_pub does not match TS=$TS"; exit 1; }
grep -q "evf-run2-$TS" /tmp/evf_topic || { log "FATAL: /tmp/evf_topic does not match TS=$TS"; exit 1; }
grep -q "evf-run2-$TS" /tmp/evf_rerun2_topic || { log "FATAL: /tmp/evf_rerun2_topic does not match TS=$TS"; exit 1; }
[ "$(cat /tmp/evf_rerun2_ts)" = "$TS" ] || { log "FATAL: /tmp/evf_rerun2_ts does not match TS=$TS"; exit 1; }

for t in "evf-run-$TS" "evf-run2-$TS" "evf-run2-20261129"; do
    kcat -b localhost:9092 -L -t "$t" > /dev/null 2>&1 \
        || { log "FATAL: kafka topic missing: $t"; exit 1; }
done
log "preflight OK"

# ------------------------------------------------------------------ phase 1
# Log name MUST be api-default: run_api.py / run_stage_a.py / run_retry_local.py
# read $EVF_RUN/logs/api-default.log.
start_instance api-default "" \
    --logging.level.io.github.vovten.eventflow.lifecycle.EventLifecycleDispatcher=DEBUG \
    && { step run_api.py; step run_stage_a.py; step run_retry_local.py; } \
    || log "phase 1 skipped: default instance did not start"
stop_last

# ------------------------------------------------------------------ phase 2
step run_rtl_overrides.py

# ------------------------------------------------------------------ phase 3
step run_stage_b.py
step run_stage_b2.py

# ------------------------------------------------------------------ phase 4
start_instance durable "" --spring.profiles.active=durable \
    && step run_retry_durable.py \
    || log "phase 4 skipped: durable instance did not start"
stop_last

# ------------------------------------------------------------------ phase 5
step run_rtd_overrides.py
step run_rtd10_idemoff.py
step run_rtdel.py
step run_rtdel01_fixture.py

# ------------------------------------------------------------------ phase 6
step run_stage_cd.py
step run_stage_e.py
step run_stage_f.py

# ------------------------------------------------------------------ phase 7
# Log name MUST be kafka-isolated: run_kafka2.py / run_ser_sto_2.py read it.
start_instance kafka-isolated "EVF_TOPIC=evf-run2-$TS EVF_GROUP=evf-run2-group-$TS" \
    --server.port=8081 \
    --spring.profiles.active=fixtures \
    --spring.config.additional-location=file:/tmp/evf-isolated.yaml \
    --event-flow.publisher.lifecycle.store.table-name=event_store_rerun2_$TS \
    --event-flow.publisher.lifecycle.retry.table-name=event_retry_rerun2_$TS \
    && { step run_kafka2.py; step run_ser_sto_2.py; } \
    || log "phase 7a skipped: rerun2 instance did not start"
stop_last
step run_kafka.py
step run_kafka_earliest.py
step run_kaf11_rtl17.py

# ------------------------------------------------------------------ phase 8
start_instance fixtures-pub "EVF_TOPIC=evf-run-$TS EVF_GROUP=evf-run-group-$TS" \
    --spring.profiles.active=fixtures \
    --spring.config.additional-location=file:/tmp/evf-isolated.yaml \
    --event-flow.publisher.lifecycle.store.table-name=event_store_pub_$TS \
    --event-flow.publisher.lifecycle.retry.table-name=event_retry_pub_$TS \
    && { step run_core.py; step run_publication2.py; step run_env_ser_key.py; } \
    || log "phase 8 skipped: fixtures-pub instance did not start"
stop_last

# ------------------------------------------------------------------ phase 9
step run_dialects.py
step run_final_checks.py
step run_cfg_failfast.py
step run_manual_retry_bridge.py
step run_outbox.py
step run_dispatcher_backpressure.py
step run_kafka_backpressure.py

# ------------------------------------------------------------------ phase 10
step run_evidence_map.py --run "$EVF_RUN"
step validate_results.py --run "$EVF_RUN"

log "ORCHESTRATOR DONE"