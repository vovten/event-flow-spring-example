# Scenarios: lifecycle, acks, store

**Scope:** status transitions, `AcceptedAck`/`SuccessAck`/`FailureAck`/`NoHandlerAck`, stale/foreign/unknown acks, transactionality, cleanup, HikariCP.
**Profile:** `default` and `durable`.
**Covers:** `ADR-0004`, F-0002, F-0003, F-0011, F-0020, F-0021, F-0023, F-0026, D-1, D-5.

---

## 1. Scenario matrix

| ID | P | Check | Profile | Expectation |
|---|---|---|---|---|
| LIF-01 | P0 | happy path N→P→A→H | default | final `HANDLED`, `retry_count=0` |
| LIF-02 | P0 | partial failure does not produce SuccessAck | default | `FAILED`, then success; no false HANDLED |
| LIF-03 | P1 | all-failure re-executes all | fixture | all listeners are called again |
| LIF-04 | P1 | NoHandlerAck | fixture | `DEAD/NO_HANDLER` |
| LIF-05 | P2 | processId in acks | DEBUG | ack contains processId |
| LIF-06 | P2 | stale ack | fixture | ignored |
| LIF-07 | P2 | unknown ack | Kafka/fixture | INFO, no ERROR |
| LIF-08 | P2 | foreign service ack | two instances | ignored |
| LIF-09 | P1 | store update outside the IO thread | default | a lifecycle-store worker thread (`store-updater-*` or `ack-db-batcher-*`) |
| LIF-10 | P0 | HikariCP afterCommit | default | 10 parallel 200s, no timeouts |
| LIF-11 | P1 | metadata null → rollback | default | 0 rows in event_store |
| LIF-12 | P2 | repeated publish of eventId | fixture | terminal status is not reset |
| LIF-13 | P1 | cleanup HANDLED/UNDEFINED/DEAD | cleanup override | DEAD is retained |
| LIF-14 | P2 | cleanup retry rows | cleanup override | rows are deleted together with the event |
| LIF-15 | P1 | `markForRetry` | default/durable | 409 / 200 |
| LIF-16 | P1 | AcceptedAck does not resurrect FAILED | fixture | status FAILED, row deleted |
| LIF-17 | P1 | late ack does not roll back HANDLED | fixture | HANDLED preserved |
| LIF-18 | P2 | NoHandler is not masked by Success | fixture | DEAD, not HANDLED |

---

## 2. Detailed P0 procedures

### LIF-01. Happy path

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default'
```

**Expectation**

- `event_store`: `HANDLED`, `retry_count=0`, `error_details=null`.
- `event_retry`: empty.
- The DEBUG log contains:

```
Published AcceptedAck for event: <id>
Event <id> accepted on delivery attempt 1
Published SuccessAck for event: <id>
Event <id> handled on PROCESSING attempt 1
```

**Note:** with a fast handler the `ACCEPTED` status may not be observable in the DB. The proof is the log pair `AcceptedAck` + `SuccessAck` or a test with a delay.

---

### LIF-02. Partial failure does not produce SuccessAck

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=default'
```

**Expectation**

Local retries run inside `UnifiedEventDispatcher`; `EventLifecycleDispatcher` publishes only the final ack after the retry chain completes.

- There must be no `SuccessAck` in the logs before `invocation=3 succeeded`.
- Result after the 3rd attempt: `HANDLED`.
- No intermediate `FailureAck` is expected for a local retry: failed attempts are internal to the dispatcher and never reach the ack layer.

**Regression:** if `SuccessAck` appears before `invocation=3 succeeded`, or if the event becomes `HANDLED` without the 3rd call — FAIL (F-0007/old partial defect).

---

### LIF-09. Store updates outside the transport

During a series of publications:

```bash
for i in $(seq 1 20); do
  curl -s -X POST 'http://localhost:8080/api/orders/createOrder' \
    -H 'Content-Type: application/json' \
    -d '{"customerName":"thr","product":"p","quantity":1,"price":1.0}' >/dev/null &
done
wait
```

Then, for the thread evidence, check the log's thread column:

```bash
grep -E '\[(store-updater|ack-db-batcher)-[0-9]+\]' "$LOG" | head
```

Note: both executors run on **virtual threads** (`BlockingTaskExecutor` calls
`Thread.ofVirtual()`), so neither `jstack` nor `jcmd Thread.print` lists them;
`jcmd Thread.dump_to_file -format=json` does. Since 2.0.0 the default is
`ack-db-batching.enabled=true`, so `PUBLISHED` writes are coalesced with ack
transitions and normally run on `event-flow-ack-db-batcher-N` rather than
`event-flow-store-updater-N`. Either worker proves the update left the
consumer thread.

**Expectation**

- at least one lifecycle-store worker thread is observable — `store-updater-N`
  (log column or a JSON thread dump) or `ack-db-batcher-N`;
- JDBC updates are not performed on the Kafka IO thread, and no `nio-*`,
  `kafka-*` or `dispatcherServlet` thread appears as the writer of an
  `event_store` status transition;
- no blocking of the consumer thread on `event_store`; the same run's
  transitions to `H`/`U` prove the store updater actually executed.

---

### LIF-10. HikariCP afterCommit (D-1)

Run with a small pool:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.datasource.hikari.maximum-pool-size=1 \
  --spring.datasource.hikari.connection-timeout=250
```

10 parallel orders:

```bash
for i in $(seq 1 10); do
  curl -s -o /tmp/order-$i.json -w '%{http_code}\n' \
    -X POST 'http://localhost:8080/api/orders/createOrder' \
    -H 'Content-Type: application/json' \
    -d '{"customerName":"pool","product":"p","quantity":1,"price":1.0}' &
done
wait
cat /tmp/order-*.json | jq -r '.id' | sort -n
```

**Expectation**

- 10/10 HTTP 200;
- all requests complete < 2s (given pool=1);
- no `Connection is not available, request timed out`;
- no `Failed to find event` / `Failed to query event`;
- 10 events in `event_store`, all `HANDLED` (or `PUBLISHED` with the dispatcher disabled).

**Regression:** any pool timeout or a 30s hang — FAIL.

---

## 3. Detailed P1/P2 procedures

### LIF-03. All-failure

**Fixture needed:** two listeners for one event, both fail on the first attempt, then succeed.

**Expectation**

- `HandlerResults.isAllFailure` on the first attempt;
- the idempotency cache is invalidated;
- retry invokes **all** listeners;
- successful side effects are not considered "already done" at the dispatch level (at-least-once).

Until the fixture — `BLOCKED (fixture)`.

---

### LIF-04. NoHandlerAck

**Fixture needed:** a `MANAGED` event without a registered listener, published to a channel with a consumer.

**Expectation**

- `EventLifecycleDispatcher`: `Published NoHandlerAck`;
- `AckHandler`: `DEAD` + `PROCESSING DEAD reason=NO_HANDLER`;
- not `HANDLED`.

**Exception:** for a `PERSISTED` event (status `UNDEFINED`) `NoHandlerAck` does not produce `DEAD`: the transition is rejected, the status remains `U`, there is no retry row. This verifies `API-05`/`APP-09`; do not confuse it with LIF-04.

Until the fixture — `BLOCKED (fixture)`.

---

### LIF-05. processId in acks

Enable DEBUG for `EventLifecycleDispatcher`.

Publish `DomainOrderEvent`/`EnvelopeDomainOrderEvent` with processId.

**Expectation**

- `SuccessAck`/`FailureAck` contain the processId of the original event;
- logs/fixture confirm the correlation.

The current logs do not print processId, so a fixture/ack interception is needed. Until then — `BLOCKED (observability)`.

---

### LIF-06. Late success ack

Precondition: `event_retry` PROCESSING attempt=5.

Inject `SuccessAck(attempt=1)`.

**Expectation**

- the ack is applied despite the attempt mismatch: status → `HANDLED`;
- the PROCESSING retry row is consumed;
- no `Ignoring stale` line for this ack.

Success is terminal and monotone, so a late `SuccessAck` is never stale-filtered
(F6 level 1, `b223bd6`). Dropping it used to strand an already-handled event until
the retry budget ran out and dead-lettered work that had in fact succeeded. The stale
filter still guards the non-terminal acks — see RT-D-14.

---

### LIF-07. Unknown ack

Inject `SuccessAck` with a non-existent `originalEventId`.

**Expectation**

- `INFO AckHandler : Ignoring ack for unknown event: <id>`;
- 0 ERROR/stacktrace;
- the application is alive.

Previously confirmed via Kafka. To reproduce, a producer of a valid ack JSON is needed.

---

### LIF-08. Foreign service

Two instances with different `service-name` on the same DB.

Instance A publishes an event, instance B receives the ack.

**Expectation**

- B ignores the ack (`shouldSkipForForeignService`);
- A updates the status;
- no double HANDLED/DEAD.

---

### LIF-11. Metadata null → rollback

```bash
curl -s -o /tmp/null-meta.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"n","product":null,"quantity":1,"price":1.0}'
```

**Expectation**

- HTTP 500/400;
- in the log: `metadata value for key 'product-id' must not be null`;
- in `event_store` **0** new rows;
- the transaction rolled back.

---

### LIF-12. Repeated publish of eventId

**Fixture/direct publisher needed.**

1. Publish eventId=X, wait for `HANDLED`.
2. Publish the same eventId=X again.
3. Check the status.

**Expectation**

- `HANDLED` is not reset by an automatic publish;
- without `markForRetry` a repeated publish must not restart the lifecycle;
- if the behavior differs — record it as a contract/defect.

Until the fixture — `BLOCKED (fixture)`.

---

### LIF-13. Cleanup

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.publisher.lifecycle.cleanup.enabled=true \
  --event-flow.publisher.lifecycle.cleanup.interval=1s \
  --event-flow.publisher.lifecycle.cleanup.max-age=1h \
  --event-flow.publisher.lifecycle.cleanup.dead-letter-max-age=30d
```

SQL fixture:

```sql
-- HANDLED 2h назад
INSERT INTO event_store (..., status, updated_at) VALUES (..., 'H', now() - interval '2 hours');
-- UNDEFINED 2h назад
INSERT INTO event_store (..., status, updated_at) VALUES (..., 'U', now() - interval '2 hours');
-- DEAD 10 дней назад
INSERT INTO event_store (..., status, updated_at) VALUES (..., 'D', now() - interval '10 days');
-- DEAD 40 дней назад
INSERT INTO event_store (..., status, updated_at) VALUES (..., 'D', now() - interval '40 days');
-- FAILED 2h назад
INSERT INTO event_store (..., status, updated_at) VALUES (..., 'F', now() - interval '2 hours');
```

**Expectation**

- HANDLED/UNDEFINED older than 1h are deleted;
- DEAD 10d is preserved;
- DEAD 40d is deleted (older than 30d);
- FAILED is preserved (not cleaned automatically).

---

### LIF-14. Cleanup retry rows

Attach `event_retry` to the event being deleted.

**Expectation**

- when the event is deleted, its retry rows are deleted;
- no orphan rows;
- `IN_PROGRESS`/`PENDING` are not deleted until the event is terminal/old.

---

### LIF-15. `markForRetry`

Default:

```bash
curl -s -o /tmp/manual-default.json -w '%{http_code}\n' \
  -X POST "http://localhost:8080/api/retry-tests/$EVENT_ID/retry"
```

Expectation: `409`, message `Durable retries are disabled; enable the 'durable' profile`.

Durable:

- `200`, `Event scheduled for manual retry`;
- `status=NEW`, `retry_count` unchanged, row `PROCESSING PENDING attempt=1`.

---

### LIF-16. AcceptedAck from FAILED

SQL fixture + ack injection.

**Expectation**

- status remains `FAILED`;
- the DELIVERY row is deleted;
- no false `ACCEPTED`.

---

### LIF-17. Late ack

Precondition: `HANDLED`.

Inject `FailureAck(attempt=1)`/`SuccessAck(attempt=1)` after a newer attempt.

**Expectation**

- the `HANDLED` status does not change;
- no row is created;
- stale/ignore log.

---

### LIF-18. NoHandler is not masked by SuccessAck

**Fixture needed:** an event without a listener, but with a consumer.

**Expectation**

- the dispatcher publishes `NoHandlerAck`, not `SuccessAck`;
- `AckHandler` sets `DEAD/NO_HANDLER`;
- `HANDLED` does not appear;
- no re-processing.

Until the fixture — `BLOCKED (fixture)`.

---

## 4. PASS criteria

- [ ] No false `HANDLED` after a partial failure.
- [ ] `AcceptedAck` does not move `FAILED` to `ACCEPTED`.
- [ ] A late ack does not roll back the terminal status.
- [ ] `HANDLED` has no retry rows.
- [ ] 10 parallel orders do not exhaust the pool.
- [ ] Metadata null does not leave garbage in the DB.
- [ ] Cleanup retains DEAD and FAILED per the contract.
