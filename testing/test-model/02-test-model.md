# Test model

**Purpose:** unified concepts, formulas, and oracles for all scenarios.
**Version under test:** `event-flow` 2.0.0 (transactional outbox; the retry model was authored against 1.4.0).

---

## 1. Test events

### 1.1. `RetryDemoEvent`

| Property | Value |
|---|---|
| lifecycle | `MANAGED` |
| channels | `InternalEventChannel` (local-queue) |
| listeners | 4: default, method, type, custom |
| failure control | `failuresBeforeSuccess`: `0` — success; `N` — N failures; `<0` — always fail |
| listener selection | `retryMode`: `default`, `method`, `type`, `custom` |
| attempt counter | `RetryDemoFailureTracker`, key — `testId` |
| publication | `POST /api/retry-tests` |

Important: all 4 listeners participate in each dispatch, but only the listener matching `retryMode` fails. The rest complete successfully. Therefore:

- `HandlerResults` is usually **partial success**, not all-failure;
- local retry re-executes only the failed handler;
- durable retry re-executes **all** listeners;
- `RetryDemoFailureTracker` counts calls only for the selected listener.

### 1.2. `ExternalOrderCreatedEvent`

| Property | Value |
|---|---|
| lifecycle | `PERSISTED` (by default) |
| channels | `ExternalEventChannel` (Kafka) |
| listener | `OrderEventListener` |
| retry | delivery-retry is **not applied**; after a publish failure the status is `UNDEFINED` |

### 1.3. `InternalOrderCreatedEvent`

| Property | Value |
|---|---|
| lifecycle | `MANAGED` |
| channels | `InternalEventChannel` |
| listener | `OrderEventListener` |
| retry | applicable if publisher lifecycle retry is enabled |

### 1.4. `DomainOrderEvent` / `EnvelopeDomainOrderEvent`

Used to verify the key resolver, envelope routing, and serialization. Lifecycle — by annotation/class; for delivery-retry, `lifecycle()` must be checked separately.

### 1.5. `PERSISTED` = `UNDEFINED`

`ExternalOrderCreatedEvent`, inner/outer `DomainOrderEvent`,
`BroadCastOrderCreatedEvent` and `EnvelopeDomainOrderEvent` have lifecycle
`PERSISTED`. For them the listener may execute, but lifecycle acks are not
published. The terminal status is `UNDEFINED` (`U`), never `HANDLED`.
Therefore expectations of `HANDLED` for these events in API/SER/OBS scenarios are
incorrect; the correct oracle is `UNDEFINED` + confirmation of listener execution
from the log. `HANDLED` is reached only for `MANAGED` events
(for example, `InternalOrderCreatedEvent`, `RetryDemoEvent`).

---

## 2. Profiles

### 2.1. `default`

| Parameter | Value |
|---|---|
| publisher durable delivery | disabled |
| publisher durable processing | disabled |
| dispatcher processing retry | enabled |
| `total-retries` | 3 |
| `local-max-retries` | 3 |
| `local-retry-cap` | 10 |
| `initial-delay` | 1s |
| `multiplier` | 2.0 |
| `max-delay` | 10s |
| `jitter` | 0.2 |
| `processing.max-attempts` | 10 (not used because processing is disabled) |

Consequence: all retries are local; after the budget is exhausted the event becomes `FAILED`, and no `event_retry` row is created.

### 2.2. `durable`

| Parameter | Value |
|---|---|
| publisher durable delivery | enabled |
| publisher durable processing | enabled |
| dispatcher `total-retries` | 4 |
| dispatcher `local-max-retries` | 0 |
| dispatcher `initial-delay` | 2s |
| `processing.max-attempts` | 10 |
| `delivery.max-retries` | 3 |
| `delivery.retry-delay` | 2s |
| scheduler interval | 5s |
| ack timeout | 60s |

Consequence: the default policy is durable-only; type/method/custom keep their annotation policies (local > 0) unless there is a config override.

### 2.3a. `fixtures`

| Parameter | Value |
|---|---|
| publisher outbox | enabled by default (`outbox-enabled=true`) |
| event/retry tables | `event_store_pub` / `event_retry_pub` (overridden per run for `OUT-*`) |
| delivery retry | enabled, `max-retries=2`, `retry-delay=500ms` |
| scheduler interval / ack timeout | 1s / 5s |
| processing retry | disabled |
| `newEventTimeout` | overridden per run (`3s` for `OUT-*`) |

Consequence: only effective together with the publisher configuration from
`application.yaml` (`transactional=true`, lifecycle enabled); the outbox
scenarios also add a per-run business table (`fixture.outbox.biz-table`).

### 2.3. Effective policy by listeners

| `retryMode` | Source | total | local | Where set |
|---|---|---|---|---|
| `default` | config | 3 / 4 | 3 / 0 | `application.yaml` / `application-durable.yaml` |
| `method` | method `@RetryPolicy` | 3 | 2 | `MethodPolicyRetryDemoListener` |
| `type` | type `@RetryPolicy` | 4 | 2 | `TypePolicyRetryDemoListener` |
| `custom` | type declaration + config override | 5 | 2 | `CustomRetryPolicyDeclaration` + yaml |

---

### 2.4. Dispatcher backpressure (`BP-*`)

The dispatcher is verified with a shared local queue and an explicit
`event-flow.dispatcher.thread-pool.concurrency-limit`; the origin decides
whether the calling thread may block:

| Origin | `BLOCK` (default) | `REJECT` |
|---|---|---|
| `TRANSPORT` (consume loop) | permit acquired **before** submission; a saturated limit blocks the poll thread (real backpressure) | `tryAcquire`; refusal completes immediately with `FailureKind.OVERLOAD`, no local retry |
| `INTERNAL` (retry schedulers, after-commit, custom) | permit acquired **inside** the submitted task; caller never blocks | same (the policy applies only to `TRANSPORT`) |

Rules:

- the local-queue capacity is shared by the dispatcher transport and the
  publisher channel; both must declare the same `capacity`;
- queue-full is returned to the publisher as a failed `SendResult`
  (`Queue is full, event rejected`) — the harness reads it through
  `BackpressureFixtureController`;
- `limit=0` means unlimited and preserves the pre-fix behavior; `REJECT` with
  `limit=0` fails the context at startup;
- the observable snapshot (`inFlight`, `rejectedTotal`) is P1.3 (Micrometer), so
  `BP-*` uses behavioral oracles: completion waves, queue-full counts, caller
  wait time, listener counters and the `OVERLOAD` marker.

Scenarios: `26-dispatcher-backpressure.md` (`BP-01..BP-09`);
harness `run_dispatcher_backpressure.py`.

### 2.5. Kafka backpressure (`BP-KAF-*`)

Kafka has a transport-level pause/resume loop independent of the dispatcher
limit:

| Counter | Pause trigger | Notes |
|---|---|---|
| `inFlight` | `>= max-in-flight-records-per-partition` | counted by dispatch-future completion |
| `buffered` | `>= max-buffered-records-per-partition` | default `2 × in-flight` |

Rules:

- `poll()` may return up to `max.poll.records` (library default 1000) and can
  overshoot the thresholds; the pause bounds the **next** poll, not the current
  batch;
- offsets advance only after the record processing future completes;
- a paused partition resumes when both counters drop below the limits;
- with `concurrency-limit` + `BLOCK`, the poll loop may wait for a dispatcher
  permit — sane sizing keeps the wait below `max.poll.interval.ms` (no
  rebalance);
- with `REJECT`, the poll loop never waits; refused dispatches complete with
  `OVERLOAD` and are not retried locally;
- one-partition isolated topics are used for deterministic pause/resume.

Scenarios: `27-kafka-backpressure.md` (`BP-KAF-01..03`);
harness `run_kafka_backpressure.py`.

---

## 3. Budget formulas

### 3.1. Local retry

For a failure on attempt `A` (1-based):

```
matches(error)                     — retryOn/noRetryOn
if !matches                        -> PERMANENT, retryable=false
if A > totalRetries                -> TRANSIENT_EXHAUSTED, retryable=false
if A <= localMaxRetries
   and A < localRetryCap           -> локальный retry A+1
else                               -> TRANSIENT_EXHAUSTED, retryable=true
```

Consequences:

| Condition | Number of calls on eternal failure | `default` outcome | `durable` outcome |
|---|---|---|---|
| `total=3`, `local=3` | 4 | `FAILED` | `DEAD` (4th attempt already retryable=false) |
| `total=4`, `local=0` | 5 | not applicable | `DEAD` |
| `total=3`, `local=2` | 4 | `FAILED` | 4th attempt durable, then `DEAD` |
| `total=5`, `local=2` | 6 | `FAILED` | 6th attempt durable, then `DEAD` |
| `noRetryOn` triggered | 1 | `FAILED` | `DEAD` |

With `failures=N`, success occurs on attempt `N+1` if `N+1 <= total+1`.

### 3.2. Durable processing

```
maxAttempts = publisher.processing.max-attempts
nextAttempt = row.attempt + 1
if nextAttempt > publisher.processing.max-retries + 1
    -> CAP_EXCEEDED, DEAD
```

The final ack is processed as follows:

```
retryable = ack.retryable && processingAttempt <= processing.max-attempts
```

where `processingAttempt` is the attempt from `FailureAck` (for the processing domain).

The effective call limit on eternal failure:

```
min(policy.totalRetries + 1, processing.max-attempts + 1)
```

If `ack.retryable=false` before the limit, the event becomes `DEAD` immediately.

`CAP_EXCEEDED` is the path for a lost/expired ack, not a regular `FailureAck`: with a normal ack, `AckHandler` closes the event according to the policy/`max-attempts` with `HANDLER_FAILED`.

### 3.3. Durable delivery

```
maxAttempts = delivery.max-retries + 1
```

| Event | Number of publish attempts |
|---|---|
| initial + 3 retry | 4 |
| initial + 1 retry | 2 |

The row is created with `attempt=1` on a publish failure or by the watchdog. Each scheduler publish increments attempt by 1. When `nextAttempt > maxAttempts` — `CAP_EXCEEDED`.

### 3.4. Backoff

Local policy:

```
base = min(initialDelay * multiplier^(A-1), maxDelay)
delay = base * (1 - jitter + random * jitter)
```

Range: `[base*(1-jitter), base]`.

Durable scheduler (`RetrySchedulerSupport.withJitter`):

```
offset = random[-base*jitter, +base*jitter]
delay = max(0, base + offset)
```

Range: `[base*(1-jitter), base*(1+jitter)]`.

For scenarios with `jitter=0`, the exact value is checked; for `jitter>0` — the range plus a scheduler tick.

---

## 4. Ack/lifecycle model

### 4.1. Transition matrix

| Ack | Source statuses | Target status | Retry row | Condition |
|---|---|---|---|---|
| `AcceptedAck` | `NEW`, `PUBLISHED` | `ACCEPTED` | delete `DELIVERY` | delivery confirmed |
| `SuccessAck` | `NEW`, `PUBLISHED`, `ACCEPTED`, `FAILED` | `HANDLED` | delete `DELIVERY` + `PROCESSING` | processing successful |
| `FailureAck(retryable=false)` | same | `DEAD` | `DEAD` / `HANDLER_FAILED` | terminal failure |
| `FailureAck(retryable=true)` | same | `FAILED` | `PENDING` `PROCESSING` | budget available |
| `NoHandlerAck` | same | `DEAD` | `DEAD` / `NO_HANDLER` | no listener |
| `FailureAck` with processing disabled | same | `FAILED` | no `PROCESSING` | retry not executed |
| stale ack | any | unchanged | unchanged | `attempt < row.attempt` |
| foreign service | any | unchanged | unchanged | `originalService != service` |
| unknown event | — | unchanged | unchanged | INFO, not ERROR |

**Important:** lifecycle acks are published only for `MANAGED` events: `shouldSkipLifecycleAck` skips everything that is not `MANAGED`. For `PERSISTED` (status `UNDEFINED`) there is neither `AcceptedAck` nor `NoHandlerAck` — the no-handler path is "silent" (only DEBUG `No handlers found`). A separate scenario is `API-05`/`APP-09`; this is not the same as `LIF-04` on a `MANAGED` event, where `DEAD/NO_HANDLER` is reachable.

### 4.2. Priorities

1. `LifecycleAckEvent` is not decorated twice (loop protection).
2. `shouldSkipForForeignService` — before transitions.
3. `isStale` — before transitions.
4. `AcceptedAck` does not transition `FAILED` to `ACCEPTED`.
5. A late publish result does not overwrite `ACCEPTED`/`HANDLED`/`DEAD`.

### 4.3. Terminal states

- `HANDLED`, `DEAD` — are not reset by automatic retry.
- `FAILED` — not terminal; can be reset by retry/manual.
- `UNDEFINED` — only for `PERSISTED`.
- `markForRetry` can resurrect any status, including `HANDLED`/`DEAD`.
- The legacy `event_store.retry` flag is a trigger for `ManualRetryFlagBridge`, not a
  direct scheduler input; the bridge preserves `retry_count` and leaves the flag to be
  cleared by the first non-`NEW` lifecycle transition.

---

## 5. Invariants

### 5.1. Data

| ID | Invariant |
|---|---|
| INV-01 | `event_retry.event_id` references an existing `event_store.event_id` (except diagnostic fixtures). |
| INV-02 | For one eventId, at most one `PROCESSING` row and one `DELIVERY` row. |
| INV-03 | `HANDLED` has no `PROCESSING`/`DELIVERY` rows. |
| INV-04 | `DEAD` has a `DEAD` row in at least one domain. |
| INV-05 | `PENDING.next_attempt_at` is not in the past after a successful reschedule (tolerance — a tick). |
| INV-06 | `IN_PROGRESS` has `claimed_by` and `claimed_until`. |
| INV-07 | `PENDING`/`DEAD` have no claim fields. |
| INV-08 | `attempt >= 1`. |
| INV-09 | `reason` is one of the `RetryReason` values. |
| INV-10 | `retry_count` grows only on an automatic transition to `NEW` (durable re-publish or an in-transaction `NEW -> NEW` reset); manual retry via REST or the legacy `retry` flag preserves it. |
| INV-30 | A business row and the `event_store` row of an outbox publish are committed or rolled back together (same Spring transaction). |

### 5.2. Behavior

| ID | Invariant |
|---|---|
| INV-11 | A `PERSISTED` event does not create `event_retry`. |
| INV-12 | A `MANAGED` event after success does not leave retry rows. |
| INV-13 | A successful handler is not executed again during a local retry of another handler. |
| INV-14 | Durable retry re-executes all listeners (at-least-once). |
| INV-15 | `SuccessAck` is not published after a partial failure. |
| INV-16 | `NoHandlerAck` is not disguised as success; for `PERSISTED`, acks are not published at all — no-handler remains `UNDEFINED`. |
| INV-17 | The Kafka offset is committed only after processing completes. |
| INV-18 | A new consumer group starts from earliest. |
| INV-19 | A poison pill does not block the partition. |
| INV-20 | Shutdown does not exceed 5 seconds with Kafka available/unavailable. |
| INV-21 | DDL does not create a table in a foreign schema. |
| INV-22 | Concurrent startup of N instances does not lose any instance. |
| INV-23 | A configuration error is detected at startup, not on the first request. |
| INV-24 | Logs are valid JSON with control chars/U+2028/U+2029. |
| INV-25 | Metadata with a null value fails immediately with the key name. |
| INV-26 | The manual retry flag bridge moves a flagged event to `NEW` without increasing `retry_count`. |
| INV-27 | The bridge creates or revives exactly one retry row as `PENDING attempt=1` and does not clear the flag. |
| INV-28 | The bridge never modifies an `IN_PROGRESS` row and never creates a duplicate for it. |
| INV-29 | The bridge selects only events of its own service. |
| INV-31 | After commit the outbox dispatches the persisted event without repeating store persistence; a crash between commit and dispatch leaves a committed `NEW` row. |
| INV-32 | A `NEW` row younger than `new-event-timeout` is never recovered; a stale `NEW` row yields a `DELIVERY` retry with reason `PUBLISH_TIMEOUT`. |
| INV-33 | Without an active transaction the outbox delegates to the wrapped chain; persistence and dispatch follow the legacy rules. |
| INV-34 | With `outbox-enabled=false` the legacy wrapper persists after commit: a crash in that window loses the event while the business row stays committed. |
| INV-35 | A duplicate eventId inside one business transaction is resolved with `findById-first`: no failed `INSERT`, so PostgreSQL does not abort the transaction. |

---

## 6. Oracles

### 6.1. HTTP

| Check | Expectation |
|---|---|
| `POST /api/retry-tests` | 200 + `eventId`, `testId` |
| `GET /api/retry-tests/{id}` | 200 + `status`, `retryCount`, `processingRetry`, `deliveryRetry` |
| `POST /api/retry-tests/{id}/retry` | 200 in durable; 409 in default |
| `POST /api/orders/createOrder` | 200 + order JSON |
| unknown eventId | 404 |
| invalid scenario | 400/500, event not saved |

### 6.2. SQL

```sql
-- outbox: бизнес-строка и событие фиксируются атомарно
SELECT count(*) FROM outbox_biz WHERE biz_key = :event_id;
SELECT count(*) FROM event_store WHERE event_id = :event_id;
SELECT status, retry, retry_count FROM event_store WHERE event_id = :event_id;

-- событие
SELECT event_id, event_type, status, retry_count, retry,
       created_at, updated_at, error_details
FROM event_store
WHERE event_id = :event_id;

-- retry-строки
SELECT retry_kind, attempt, state, reason, policy_name,
       next_attempt_at, last_error_type, last_error,
       claimed_by, claimed_until, created_at, updated_at
FROM event_retry
WHERE event_id = :event_id
ORDER BY retry_kind;

-- потенциальные зависания
SELECT event_id, retry_kind, attempt, state, next_attempt_at
FROM event_retry
WHERE state IN ('PENDING', 'IN_PROGRESS')
  AND next_attempt_at < now() - interval '5 minutes';
```

### 6.3. Kafka

- consumer group offsets: committed vs end;
- lag by partitions;
- number of records in partitions for broadcast;
- presence of a poison-pill record;
- `deserialization error` in the log on a poison pill.

### 6.4. Logs

Mandatory markers:

```
Published AcceptedAck for event: <id>
Event <id> accepted on delivery attempt N
Event <id> handled on PROCESSING attempt N
Published FailureAck for event: <id>
Event <id> dead-lettered after N processing attempt(s)
Re-published processing retry for event <id> (attempt N/M)
Re-published delivery retry for event <id> (attempt N/M)
Retry watchdog started
Dead-lettered PROCESSING retry for event <id>
Ignoring ack for unknown event: <id>
```

Logs are not the only evidence if a DB/offsets are available.

---

## 7. Test data

### 7.1. Identifiers

- `testId` — UUID, created by the controller;
- `eventId` — UUID, created by the controller; for `OUT-*` it is supplied by the harness so the row can be correlated before commit;
- `marker` — unique fixture correlation marker (`count:<marker>` counter);
- `processId` — UUID, for the orders API;
- `orderId` — `AtomicLong`, starts from 1 when the application starts.

### 7.2. Cleanup

```sql
DELETE FROM event_retry WHERE event_id = :event_id;
DELETE FROM event_store WHERE event_id = :event_id;
```

For mass cleanup — only after confirmation:

```sql
TRUNCATE event_retry;
TRUNCATE event_store;
```

### 7.3. Baseline

Before the run:

```sql
SELECT count(*) FROM event_store;
SELECT count(*) FROM event_retry;
SELECT retry_kind, state, reason, count(*)
FROM event_retry GROUP BY 1,2,3 ORDER BY 1,2,3;
```

---

## 8. Examples of expected sequences

### 8.1. `default`, `failures=2`

```
dispatch attempt 1 -> listener fail #1 -> local retry (1s)
dispatch attempt 2 -> listener fail #2 -> local retry (2s)
dispatch attempt 3 -> success
event_store: H, retry_count=0
event_retry: empty
```

### 8.2. `default`, `failures=-1`

```
attempts 1..4 -> fail
attempt 4 -> hasMoreAttempts(4)=false -> FailureAck retryable=false
processing disabled -> FAILED
event_retry: empty
```

### 8.3. `durable`, `failures=2`

```
initial attempt 1 -> FAILED + PROCESSING PENDING(attempt=1)
scheduler attempt 2 -> FAILED + PROCESSING PENDING(attempt=2)
scheduler attempt 3 -> success -> HANDLED
event_retry: empty
retry_count=2
```

### 8.4. `durable`, `failures=-1`

```
attempts 1..5 -> fail
attempt 5 -> DEAD + PROCESSING DEAD(attempt=5, reason=HANDLER_FAILED)
retry_count=4
```

### 8.5. `durable`, type policy `failures=3`

```
attempts 1..3 -> local (local=2) -> FAILED + PROCESSING PENDING(attempt=3)
scheduler attempt 4 -> success -> HANDLED
retry_count=1
```

### 8.6. `durable`, custom policy `failures=3`

```
attempts 1..3 -> local (local=2) -> FAILED + PROCESSING PENDING(attempt=3)
scheduler attempt 4 -> success -> HANDLED
retry_count=1
```

### 8.7. delivery: 20 internal events, queue capacity=1

```
часть publish -> SendResults failure
-> FAILED + DELIVERY PENDING(attempt=1)
-> scheduler republish attempt 2
-> AcceptedAck -> ACCEPTED + DELIVERY удалена
-> SuccessAck -> HANDLED
```

---

## 9. Discrepancy classification

| Symptom | Probable cause | Where to look |
|---|---|---|
| status `FAILED` instead of `DEAD` | processing retry disabled | publisher config |
| status `HANDLED` after partial failure | wrong ack logic | `EventLifecycleDispatcher`, `IdempotentEventDispatcher` |
| `PROCESSING` row remained after `HANDLED` | non-atomicity/`complete` error | `LifecycleRepository` |
| `DELIVERY` row remained after `ACCEPTED` | wrong `deliveryAttempt`/stale | `AckHandler` |
| retry does not start | `PERSISTED`, scheduler disabled, wrong `service` | lifecycle/channels |
| retry spins forever | `IN_PROGRESS` lease, unreadable payload | `event_retry`, logs |
| Kafka offset ahead of processing | commit-after-processing broken | `KafkaInTransport` |
| new group does not see the backlog | `auto.offset.reset=latest` | consumer config |
| DDL not in the right schema | catalog-fallback | `SchemaSupport` |
| startup fails on MSSQL | `Database 'dbo' does not exist` | `tableExists` |
| `NoSuchElementException` in ERROR | unknown ack | `AckHandler` |
| future does not complete | sync throw in `afterCommit` | `TransactionalEventPublisher` |
