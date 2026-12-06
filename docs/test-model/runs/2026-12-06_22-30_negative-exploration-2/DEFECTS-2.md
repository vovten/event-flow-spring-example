# Negative testing — part 2 (in-memory retry disabled)

**Goal:** continue fault injection after disabling `event-flow.publisher.retry.enabled`
(false in `application.yaml`) and reach 10 defects total, within the 2-hour budget.

**SUT:** `event-flow-spring-example` built at 22:30 from `event-flow`
`perf/ack-db-batching` (HEAD `cd709a7`; jar SHA-256
`bee8c48cc460a1c418361adeeded90538d924268cfce56d7818863cb24db061c`).
App: `fixtures` profile, isolated Kafka topic/group, fresh `event_store_*` /
`event_retry_*` tables, `processing.enabled=true`.

**Part 1 (committed):** `../2026-12-06_22-15_negative-exploration/DEFECTS.md`
contains DEF-1..DEF-3.

---

## DEF-4. Lost `SuccessAck` + idempotent dispatcher → successfully handled event dead-lettered

**Severity:** Critical (false DEAD, data consistency).

**Reproduction**
1. Kafka and DB up.
2. `POST /api/fixture/events/slow-external?delayMs=5000`.
3. While the listener sleeps, `docker pause broker` (AcceptedAck may have been sent;
   SuccessAck at +5 s is lost).
4. `docker unpause broker`; wait for the processing watchdog.
5. The watchdog creates `PROCESSING/PROCESSING_TIMEOUT`; the scheduler republishes;
   the idempotent dispatcher **skips** the republished event (`Duplicate event ignored`),
   so no new SuccessAck is produced. The retry budget is exhausted and the event is
   dead-lettered even though the handler already completed successfully.

**Evidence**
- `logs/ack-loss-evidence.txt`
- Event `6ae78269-...`: handled at `22:32:21` (`durationMs=5000`), Kafka paused
  `22:32:16`–`22:32:26`; repeated `Processing ack timeout` and
  `Duplicate event ignored`; final `D|5`, retry row
  `PROCESSING|DEAD|CAP_EXCEEDED|attempt 11`.

**Fix direction**
- Do not let the idempotent dispatcher suppress the **retry** dispatch, or make the
  retry produce a fresh ack without re-running handlers (ack-only re-emission).
- Track an "accepted/handled but ack not confirmed" state and retry ack publication
  instead of re-dispatching the business event.
- Make the processing watchdog/ack timeout aware of in-flight handlers
  (`maxProcessingMs` or a handler lease).

---

## DEF-5. Health/readiness is UP while Kafka is unavailable

**Severity:** Medium-High (orchestration makes a broken instance look healthy).

**Evidence**
- With `docker stop broker`: `GET /actuator/health` = **200**.
- The app cannot publish (35 s producer timeout) and cannot consume, but health is UP
  because only the datasource indicator is registered.

**Fix direction**
- Add a Kafka health indicator (producer metadata / consumer assignment) or a
  readiness group that includes transport liveness.
- Report `DOWN`/`OUT_OF_SERVICE` when the broker is unreachable, with a short timeout.

---

## DEF-6. Health/readiness is UP while PostgreSQL is read-only

**Severity:** Medium-High (writes fail while health is green).

**Evidence**
- `ALTER SYSTEM SET default_transaction_read_only = on; SELECT pg_reload_conf();`
- `GET /actuator/health` = **200**.
- `POST /api/fixture/events/slow-external` = **500**, root
  `PSQLException: cannot execute INSERT in a read-only transaction`
  (`logs/outbox-db-evidence.txt`).
- `DataSourceHealthIndicator` runs `SELECT 1`, so a read-only DB is considered healthy.

**Fix direction**
- Health check should verify write capability (e.g., `SELECT` plus a write probe in a
  savepoint/rollback, or a dedicated `SELECT pg_is_in_recovery()` / read-only check).
- Return `DOWN` when the DB is read-only for a writer instance.

---

## DEF-7. Topic recreation with fewer partitions: producer keeps stale partition and the event is dead-lettered

**Severity:** High (data loss after an infrastructure operation).

**Reproduction**
1. App consumes/produces topic `T` with 3 partitions.
2. Delete `T`; the producer auto-creates it with 1 partition.
3. Publish an event; the producer sends to stale partition 2, gets
   `UNKNOWN_TOPIC_OR_PARTITION`, and retries until the 35 s batch expiry.
4. The delivery retry does the same; the retry budget is exhausted and the event
   becomes `DEAD` even though the topic is available.

**Evidence**
- `logs/topic-delete-evidence.txt`
- `sql/topic-delete-statuses.txt`: event `fdc25182-...` = `D|1`, retry row
  `DELIVERY|DEAD|CAP_EXCEEDED|attempt 3`.
- Log: `UNKNOWN_TOPIC_OR_PARTITION` on partition 2, then
  `Expiring ... 35000 ms has passed since batch creation` twice.

**Fix direction**
- On `UnknownTopicOrPartition` / metadata change, refresh or recreate the producer
  before consuming the retry budget; do not let a stale partition assignment burn the
  delivery attempts.
- Validate/refresh `partitionsFor` after a metadata error; reset the producer if needed.

---

## DEF-8. PERSISTED outbox silently loses the event when Kafka is down

**Severity:** High (event persisted, never delivered, caller sees 200).

**Reproduction**
1. `docker stop broker`.
2. `POST /api/orders/createOrder?scenario=default` (PERSISTED + outbox).
3. HTTP **200** in 24 ms; after the after-commit dispatch fails, the event stays
   `U` (UNDEFINED), with **no retry row**; only an ERROR log line is emitted.

**Evidence**
- `sql/persisted-outbox-status.txt`: `1586e00e-...` `U|0`, no retry rows.
- `logs/outbox-db-evidence.txt`: `Event publication failed ...` at 22:37:37.
- HTTP timing in `logs/http-timings-2.txt`.

**Fix direction**
- For PERSISTED events, either persist a delivery intent/retry row on failure or mark
  the event `FAILED`/`UNDEFINED+error` so an operator/retry job can see it.
- Surface the asynchronous failure through metrics/health instead of only a log line.

---

## DEF-9. Local-queue full loses acks and dead-letters successful events

**Severity:** High (false DEAD under backpressure).

**Reproduction**
1. `--spring.config.additional-location=file:/tmp/evf-backpressure-full.yaml`
   (local-queue capacity 4), `dispatcher.thread-pool.concurrency-limit=1`.
2. Send 20 `slow?delayMs=1000` events.
3. All 20 requests return HTTP 200; the listener state shows only 5 executions.
4. 15 events are `D` with `DELIVERY|DEAD|CAP_EXCEEDED`; 4 are `H`; 1 is `A`.
5. Logs: `Failed to publish AcceptedAck/SuccessAck ... local-queue: Queue is full,
   event rejected` (4 lines), then delivery retries dead-letter.

**Evidence**
- `sql/queue-full-statuses.txt`, `sql/queue-full-fixture-state.json`
- `logs/queue-full-ack-failures.txt`

**Fix direction**
- Do not count ack publication failure as a handled event; retry ack publication
  without re-dispatching the business event (same root as DEF-4).
- Bound/queue acks separately or apply backpressure to the source before accepting the
  business event, so a full ack queue cannot silently turn `H` into `D`.

---

## DEF-10. HTTP 200 even when the publish result is a delivery failure (queue full)

**Severity:** High (silent data loss for the caller).

**Reproduction**
- Same queue-full setup: all 20 POSTs return HTTP 200, while 15 events are
  dead-lettered and only 5 handlers run.
- The fixture endpoint calls `publish().join()` but ignores the returned
  `SendResults`; a failed result is not an exception, so the caller cannot detect the
  lost delivery.

**Evidence**
- `logs/http-timings-2.txt` (20 × 200)
- `sql/queue-full-statuses.txt` (15 D)

**Fix direction**
- Check `SendResults.isAllFailure()` / `isPartialSuccess()` in the endpoint and return
  5xx/503 (or a structured error) when delivery failed.
- Document that `join()` returning a failed result is not an exception; examples must
  inspect it.

---

## Totals

| Part | Defects |
|---|---|
| Part 1 (committed) | DEF-1 watchdog race, DEF-2 unbounded publish blocking, DEF-3 DB-outage health/HTTP hang |
| Part 2 | DEF-4 lost SuccessAck → false DEAD, DEF-5 Kafka health gap, DEF-6 read-only DB health gap, DEF-7 topic-recreation stale producer, DEF-8 PERSISTED outbox silent loss, DEF-9 queue-full ack loss, DEF-10 HTTP 200 on delivery failure |
| **Total** | **10** |

## Suggested model scenarios

| ID | Fault | Oracle |
|---|---|---|
| `KAF-OUT-01` | pause broker during handler | event must not become DEAD solely because the SuccessAck was lost; ack re-emission or handler-idempotency path verified |
| `KAF-OUT-02` | stop broker before `createOrder` (PERSISTED/outbox) | event is not left `U` with no retry; failure is visible |
| `KAF-HEALTH-01` | stop broker | health/readiness goes DOWN within N seconds |
| `DB-HEALTH-01` | set PostgreSQL read-only | health DOWN, writes return 5xx with a clear error |
| `KAF-TOPIC-01` | delete/recreate topic with fewer partitions | producer refreshes metadata; event delivered, not DEAD |
| `BP-ACK-01` | local-queue capacity 4 + slow handler | successful handler is not dead-lettered due to ack-queue full |
| `PUB-ERR-01` | queue-full publish | HTTP reflects `SendResults` failure (5xx/503) |
