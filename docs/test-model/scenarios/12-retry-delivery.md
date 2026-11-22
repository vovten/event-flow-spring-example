# Scenarios: durable delivery retry and watchdog

**Scope:** publisher-side `DeliveryRetryScheduler`, `RetryWatchdog`, `AcceptedAck`, `PERSISTED` vs `MANAGED`, `event_retry` DELIVERY.
**Profile:** `durable` + overrides (unless otherwise specified).
**Covers:** `ADR-0004`, F-0002, F-0017, F-0009, F-0023, D-1, D-4.

> **List overrides:** the commands below that override `transports[N]`/`channels[N]`
> are given as a logical configuration. In Spring Boot, use
> `--spring.config.additional-location=file:/tmp/scenario.yaml` and override
> the entire list (see `03-environment.md` §6).

---

## 1. Key contract

| Lifecycle | delivery-retry | After publish failure |
|---|---|---|
| `MANAGED` | yes | `FAILED` + DELIVERY row |
| `PERSISTED` | no | `UNDEFINED`, no row |
| `NONE` | no | event is not persisted |

`RetryDemoEvent` — `MANAGED`, internal. `ExternalOrderCreatedEvent` — `PERSISTED`, external.
`InternalOrderCreatedEvent` — `MANAGED`, internal.

---

## 2. Scenario matrix

| ID | P | Check | Method | Expectation |
|---|---|---|---|---|
| RT-DEL-01 | P0 | queue full → DELIVERY → republish | publisher-only, capacity=1, burst | FAILED + DELIVERY, then ACCEPTED/HANDLED after restart |
| RT-DEL-02 | P0 | PERSISTED is not retried | Kafka bad server | `UNDEFINED`, no row |
| RT-DEL-03 | P0 | watchdog on PUBLISHED | publisher-only, no consumer | DELIVERY `ACK_TIMEOUT` → `DEAD/CAP_EXCEEDED` |
| RT-DEL-04 | P0 | watchdog on ACCEPTED | consumer accepts, ack is lost | PROCESSING `PROCESSING_TIMEOUT` |
| RT-DEL-05 | P1 | `require-accepted-ack=false` | publisher-only | `ACCEPTED`, no DELIVERY |
| RT-DEL-06 | P1 | corrupt DELIVERY payload | SQL corruption | `DEAD/PAYLOAD_UNREADABLE` |
| RT-DEL-07 | P1 | delivery cap | bad queue/broker | `DEAD/CAP_EXCEEDED` |
| RT-DEL-08 | P2 | delivery defers to processing | both rows | delivery does not publish |
| RT-DEL-09 | P2 | AcceptedAck from FAILED | DB seed | status remains FAILED, row deleted |
| RT-DEL-10 | P2 | AcceptedAck deletes DELIVERY on HANDLED | DB seed + ack | row deleted, status HANDLED |
| RT-DEL-11 | P1 | shutdown with pending | kill -TERM | < 5s, no hang |

---

## 3. Detailed procedures

### RT-DEL-01. Queue full → DELIVERY → successful republish

**Goal:** deterministically obtain a publish failure for a `MANAGED` event, then a successful delivery retry.

#### Phase A: publisher-only, queue capacity=1

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.dispatcher.enabled=false \
  --event-flow.dispatcher.transports[0].capacity=1 \
  --event-flow.publisher.lifecycle.retry.delivery.max-retries=2 \
  --event-flow.publisher.lifecycle.retry.delivery.retry-delay=500ms \
  --event-flow.publisher.lifecycle.retry.interval=1s \
  --event-flow.publisher.lifecycle.retry.ack-timeout=3s \
  --logging.level.io.github.vovten.eventflow=DEBUG
```

Verify that the dispatcher is disabled:

```bash
grep -E 'EventDispatcher started|local-queue.*started' "$LOG" || echo 'dispatcher disabled'
```

Publishing 3 internal events:

```bash
for i in 1 2 3; do
  curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=internal' \
    -H 'Content-Type: application/json' \
    -d '{"customerName":"delivery","product":"p","quantity":1,"price":1.0}' &
done
wait
```

**Expectation**

- 1 event entered the queue (capacity=1), 2 — `Queue is full`.
- For the failed ones: `status=FAILED`, `event_retry` `DELIVERY PENDING attempt=1 reason=PUBLISH_FAILED`.
- For the successful one: `status=PUBLISHED` (no consumer).

Check:

```sql
SELECT event_id, status, retry_count FROM event_store ORDER BY created_at DESC LIMIT 5;
SELECT event_id, retry_kind, attempt, state, reason FROM event_retry ORDER BY created_at DESC;
```

#### Phase B: restart with a consumer

Stop the application, run:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.delivery.max-retries=2 \
  --event-flow.publisher.lifecycle.retry.interval=1s \
  --event-flow.publisher.lifecycle.retry.ack-timeout=5s
```

**Expectation**

- scheduler: `Re-published delivery retry ... (attempt 2/3)`;
- the consumer processes → `AcceptedAck`;
- `AckHandler`: `accepted on delivery attempt 2`;
- `SuccessAck` → `HANDLED`;
- `event_retry` is empty;
- the event that was `PUBLISHED` is raised by the watchdog as `ACK_TIMEOUT`, then republish and `HANDLED`.

**Logs**

```
Event publication failed: ... (delivery retry scheduled)
Re-published delivery retry for event ... (attempt 2/3)
Published AcceptedAck for event: ...
Event ... accepted on delivery attempt 2
Event ... handled on DELIVERY attempt 2
```

---

### RT-DEL-02. PERSISTED is not retried

Run with Kafka pointed at a non-existent port:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.publisher.channels[1].transports[0].servers=localhost:19092 \
  --event-flow.publisher.retry.max-attempts=1
```

Publication:

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=default' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"persisted","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- publish exhausts the in-memory retry (F-0017) and ends in failure;
- `event_store.status=UNDEFINED` (U), `retry_count=0`;
- `event_retry` is **empty**;
- in the log: `Event publication failed` without `delivery retry scheduled`;
- the watchdog does not create a row for `UNDEFINED`.

This is the `PERSISTED` contract, not a defect. If a DELIVERY row appears — FAIL.

---

### RT-DEL-03. Watchdog on PUBLISHED

Publisher-only, no consumer:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.dispatcher.enabled=false \
  --event-flow.publisher.lifecycle.retry.interval=1s \
  --event-flow.publisher.lifecycle.retry.ack-timeout=2s \
  --event-flow.publisher.lifecycle.retry.delivery.max-retries=1
```

Publishing `RetryDemoEvent`:

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default'
```

**Expectation**

1. `event_store.status=PUBLISHED`.
2. After ~2s the watchdog:
   - `Created DELIVERY retry for stale event ... (status PUBLISHED)`;
   - row `DELIVERY PENDING attempt=1 reason=ACK_TIMEOUT`.
3. Scheduler attempt 2: publish again without a consumer.
4. After the timeout `nextAttempt=3 > maxAttempts 2` → `DEAD CAP_EXCEEDED`; the row keeps attempt=2 (the last claim), not 3.
5. `event_store.status=DEAD`.

**SQL**

```sql
SELECT status FROM event_store WHERE event_id = :id;
SELECT attempt, state, reason FROM event_retry WHERE event_id = :id;
```

Expectation: `D`, `2|DEAD|CAP_EXCEEDED`.

---

### RT-DEL-04. Watchdog on ACCEPTED

A consumer is needed that accepts the event but does not send the final ack. In the current application this is impossible without a fixture.

**Fixture:** a listener that blocks/does not complete the future, or an ack-publisher that loses `SuccessAck`.

**Expectation**

- status `ACCEPTED`;
- the watchdog creates `PROCESSING PENDING reason=PROCESSING_TIMEOUT` only when `processing.enabled=true`;
- with processing disabled — no row is created;
- re-processing goes through the processing scheduler.

Until the fixture — `BLOCKED (fixture)`.

---

### RT-DEL-05. `require-accepted-ack=false`

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.dispatcher.enabled=false \
  --event-flow.publisher.lifecycle.retry.delivery.require-accepted-ack=false
```

Publishing an internal event.

**Expectation**

- after a successful publish immediately `ACCEPTED` (A);
- `event_retry` is empty;
- the watchdog does not raise DELIVERY.

---

### RT-DEL-06. Corrupt DELIVERY payload

1. Obtain `DELIVERY PENDING` (see RT-DEL-01 phase A).
2. Corrupt the payload.
3. Wait for the scheduler.

**Expectation**

- `Failed to deserialize retry payload ...; dead-lettering`;
- row `DEAD reason=PAYLOAD_UNREADABLE`, attempt=2;
- status `DEAD`;
- no further attempts.

---

### RT-DEL-07. Delivery cap

Publisher-only, dispatcher off, capacity=1, `max-retries=1`.

Publish 2 internal events.

**Expectation**

- the failed event: `DELIVERY PENDING attempt=1`;
- scheduler attempt 2: failure again;
- next attempt 3 > maxAttempts 2 → `DEAD/CAP_EXCEEDED`;
- `retry_count` does not grow on local attempts.

---

### RT-DEL-08. Delivery defers to processing

SQL fixture: create two rows for one eventId:

```sql
INSERT INTO event_retry (event_id, service, retry_kind, attempt, state, reason, next_attempt_at, created_at, updated_at)
VALUES (:id, 'my-microservice', 'DELIVERY', 1, 'PENDING', 'ACK_TIMEOUT', now(), now(), now()),
       (:id, 'my-microservice', 'PROCESSING', 1, 'PENDING', 'HANDLER_FAILED', now(), now(), now());
```

**Expectation**

- delivery scheduler: `Deferring delivery retry ... processing retry is active`;
- DELIVERY does not publish;
- the processing scheduler processes;
- after `SuccessAck` both rows are deleted.

---

### RT-DEL-09. AcceptedAck from FAILED

SQL fixture:

- `event_store.status=FAILED`;
- `event_retry` DELIVERY PENDING.

Inject `AcceptedAck` (fixture/Java).

**Expectation**

- status remains `FAILED` (AcceptedAck is not part of `ACCEPTANCE_SOURCES`);
- the DELIVERY row is deleted;
- log: `accepted on delivery attempt ...` (without a status change).

---

### RT-DEL-10. AcceptedAck for HANDLED

SQL fixture: `status=HANDLED`, DELIVERY PENDING.

Inject `AcceptedAck(attempt=2)`.

**Expectation**

- status remains `HANDLED`;
- the DELIVERY row is deleted;
- no `FAILED`/`ACCEPTED` regression.

---

### RT-DEL-11. Shutdown with pending delivery

1. Run publisher-only with `capacity=1`, dispatcher off.
2. Obtain `DELIVERY PENDING` (queue full).
3. Send `SIGTERM`.

**Expectation**

- shutdown < 5s;
- the scheduler and producer close;
- the `DELIVERY PENDING` row remains in the DB;
- after restart the scheduler continues from it;
- no `producer.close` hang and no `RejectedExecutionException` storm.

---

## 4. PASS criteria

- [ ] `MANAGED` publish failure creates a DELIVERY row.
- [ ] `PERSISTED` publish failure does not create a row and leaves `UNDEFINED`.
- [ ] The watchdog does not touch `IN_PROGRESS`/`DEAD`.
- [ ] `AcceptedAck` clears DELIVERY.
- [ ] Delivery does not duplicate processing publish.
- [ ] Corrupt payload → `PAYLOAD_UNREADABLE` without burning the budget.
- [ ] `require-accepted-ack=false` yields `ACCEPTED` without a watchdog row.
