# Scenarios: durable processing retry

**Scope:** publisher-side `ProcessingRetryScheduler`, `event_retry`, `FailureAck`/`SuccessAck`, budgets, lease, manual retry, corrupt payload.
**Profile:** `durable` (unless otherwise specified).
**Covers:** `ADR-0004`, F-0009, F-0020, F-0021, F-0023, D-4.

---

## 1. Setup

```bash
cd /home/vovten/Projects/event-flow-spring-example
LOG=testing/test-model/runs/durable/app.log
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --logging.level.io.github.vovten.eventflow.lifecycle=DEBUG \
  --logging.level.io.github.vovten.eventflow.dispatcher=DEBUG \
  --logging.file.name="$LOG"
```

Check startup:

```bash
grep -E 'Processing retry scheduler started|Delivery retry scheduler started|Retry watchdog started' "$LOG"
```

Expectation:

```
Processing retry scheduler started: interval=PT5S, ackTimeout=PT60S, maxRetries=10, batchSize=100
Delivery retry scheduler started: interval=PT5S, ackTimeout=PT60S, maxRetries=3, batchSize=100
Retry watchdog started: ...
```

---

## 2. Scenario matrix

| ID | P | Check | Input | Expectation |
|---|---|---|---|---|
| RT-D-01 | P0 | durable fail-twice | `failures=2&policy=default` | `HANDLED`, 3 calls, rows cleared, `retry_count=2` |
| RT-D-02 | P0 | durable cap | `failures=-1&policy=default` | `DEAD`, 5 calls, `DEAD/HANDLER_FAILED`, attempt=5 |
| RT-D-03 | P0 | type policy + durable | `failures=3&policy=type` | `HANDLED`, 4 calls, `retry_count=1` |
| RT-D-04 | P0 | custom policy + durable | `failures=3&policy=custom` | `HANDLED`, 4 calls, `retry_count=1` |
| RT-D-05 | P1 | method policy boundary | `failures=3&policy=method` | `DEAD`, 4 calls, attempt=4 |
| RT-D-06 | P1 | permanent failure | override `no-retry-on`; `failures=2` | `DEAD`, 1 call, attempt=1 |
| RT-D-07 | P1 | publisher max-attempts | override `processing.max-attempts=2`; `failures=-1` | `DEAD`, 3 calls |
| RT-D-08 | P1 | print attempt/policy in the row | `failures=2` | policy=`default`, attempts 1..2 |
| RT-D-09 | P0 | corrupt payload | `failures=2` + SQL corruption | `DEAD/PAYLOAD_UNREADABLE` from the first retry attempt |
| RT-D-10 | P1 | manual retry | `failures=2` → wait for `DEAD`; `POST /retry` | `NEW`, row attempt=1, then the cycle |
| RT-D-11 | P1 | manual retry corrupt | corrupt payload → `DEAD`; `POST /retry` | `DEAD/PAYLOAD_UNREADABLE`, attempt=2 |
| RT-D-12 | P2 | expired lease | SQL seed `IN_PROGRESS` with an expired claim | reschedule or `CAP_EXCEEDED` |
| RT-D-13 | P2 | manual retry disabled | default profile | HTTP 409 |
| RT-D-14 | P2 | stale ack | fixture/DB seed | old attempt is ignored |
| RT-D-15 | P2 | retry_count | `failures=2` | `retry_count=2`, not 3 |
| RT-D-16 | P2 | cleanup PROCESSING row | `HANDLED` + cleanup | row deleted together with the event |
| RT-D-17 | P1 | restart durability | `FAILED` + row, restart app | row is picked up after startup |

---

## 3. Detailed procedures

### RT-D-01. Durable fail-twice

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=default&message=durable-two'
```

**Observation**

1. Immediately after publication:
   - `event_store.status=FAILED`
   - `event_retry`: `PROCESSING`, `PENDING`, `attempt=1`, `reason=HANDLER_FAILED`, `policy_name=default`, `next_attempt_at` ≈ now+2s.
2. After 5–8s:
   - scheduler: `Re-published processing retry ... (attempt 2/11)`;
   - again `FAILED`, row `attempt=2`.
3. After 10–15s:
   - attempt 3 succeeds;
   - `HANDLED`, `retry_count=2`;
   - `event_retry` is empty.

**SQL**

```sql
SELECT status, retry_count FROM event_store WHERE event_id = :id;
SELECT retry_kind, attempt, state, reason, policy_name FROM event_retry WHERE event_id = :id;
```

Expectation: `H|2`, `0 rows`.

**Logs**

```
Published FailureAck for event: <id> ... Deliberate retry-demo failure #1
Re-published processing retry for event <id> (attempt 2/11)
Published FailureAck for event: <id> ... Deliberate retry-demo failure #2
Re-published processing retry for event <id> (attempt 3/11)
RETRY-DEMO [default] ... invocation=3 succeeded
Event <id> handled on PROCESSING attempt 3
```

---

### RT-D-02. Durable cap

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=-1&policy=default&message=durable-cap'
```

**Expectation**

- 5 listener calls (initial + 4 durable retries).
- After the 5th:
  - `FailureAck retryable=false`, `attempt=5`;
  - `AckHandler`: `dead-lettered after 5 processing attempt(s)`;
  - `event_store.status=DEAD`;
  - `event_retry`: `PROCESSING`, `DEAD`, `attempt=5`, `reason=HANDLER_FAILED`.
- `retry_count=4`.

**Check**

```sql
SELECT status, retry_count, error_details FROM event_store WHERE event_id = :id;
SELECT retry_kind, attempt, state, reason, last_error_type
FROM event_retry WHERE event_id = :id;
```

Expectation: `D|4|<chain>`, `PROCESSING|5|DEAD|HANDLER_FAILED|...`.

**Important:** the `DEAD` row keeps the attempt of the last try (5), not 4.

---

### RT-D-03. Type policy + durable

Type: total=4, local=2.

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=3&policy=type&message=durable-type'
```

**Expectation**

- attempts 1–2: local retry (500ms, 1s);
- attempt 3: failure → `retryable=true`, row `PROCESSING attempt=3`;
- scheduler attempt 4: success;
- `HANDLED`, `retry_count=1`, no rows.

**Logs**

```
Handler ... failed on attempt 1/4 ... retrying in ...
Handler ... failed on attempt 2/4 ... retrying in ...
Handler ... failed on attempt 3/4 ... handing off ...
Re-published processing retry ... (attempt 4/11)
RETRY-DEMO [type] ... invocation=4 succeeded
```

---

### RT-D-04. Custom policy + durable

Custom effective: total=5, local=2, 500ms/1.5/0.

`failures=3` → 4 calls, `HANDLED`, `retry_count=1`, row attempt=3.

Additionally `failures=6`:

- attempts 1–2 local, attempt 3 handoff, attempts 4–6 durable fail; policy total=5 → attempt 6 `hasMore(false)` → DEAD.
- Expectation: `DEAD`, 6 calls, row attempt=6, `retry_count=3` (three durable re-publishes: 4, 5, 6).
- Note: `failures=5` succeeds on the 6th attempt (`HANDLED`).

Check that `policy_name=custom-order-policy` is stored in the row.

---

### RT-D-05. Method policy boundary

Method: total=3, local=2.

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=4&policy=method&message=method-boundary'
```

**Expectation**

- attempts 1–2 local;
- attempt 3 handoff → row attempt=3;
- scheduler attempt 4: failure → `hasMoreAttempts(4)=false` → `FailureAck retryable=false`;
- `DEAD`, 4 calls, row `DEAD attempt=4`, `retry_count=1`.

Note: `failures=3` succeeds on the 4th attempt (`HANDLED`), so
`failures=4` is used for the terminal outcome.

`failures=2` for contrast: `HANDLED`, 3 calls, `retry_count=0`.

---

### RT-D-06. Permanent failure

Run:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.dispatcher.processing-retry.no-retry-on[0]=java.lang.IllegalStateException
```

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=default'
```

**Expectation**

- 1 call.
- `FailureKind=PERMANENT`, `retryable=false`.
- `DEAD`, row `PROCESSING DEAD attempt=1 reason=HANDLER_FAILED`.
- `retry_count=0`.
- No scheduler re-publish.

---

### RT-D-07. Publisher max-attempts

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.processing.max-attempts=2 \
  --event-flow.publisher.lifecycle.retry.interval=1s
```

`failures=-1`.

**Expectation**

- attempts 1, 2, 3.
- attempt 3 `FailureAck retryable=true`, but `3 <= 2` false → `DEAD`.
- row `DEAD attempt=3`, reason `HANDLER_FAILED`.
- `retry_count=2`.

---

### RT-D-08. Attempt/policy in the row

During `failures=2`, poll the row until success:

```bash
watch -n 1 'docker exec my-postgres psql -U vova -d eventflow -c \
  "select attempt, state, reason, policy_name, next_attempt_at from event_retry where event_id = '\'''$EVENT_ID''\'';"'
```

**Expectation**

- `policy_name=default`;
- `reason=HANDLER_FAILED`;
- `attempt` increases by 1 on each durable attempt;
- `state` cycles through `PENDING → IN_PROGRESS → PENDING`;
- `next_attempt_at` shifts.

---

### RT-D-09. Corrupt payload (D-4)

1. Run `failures=2`, wait for `FAILED` + `PROCESSING PENDING attempt=1`.
2. Corrupt the payload:

```bash
docker exec my-postgres psql -U vova -d eventflow -c \
  "update event_store set payload = '{corrupted-json' where event_id = '$EVENT_ID';"
```

3. Wait for the scheduler.

**Expectation**

- scheduler: `Failed to deserialize retry payload ...; dead-lettering`;
- `event_store.status=DEAD`;
- row `PROCESSING DEAD attempt=2 reason=PAYLOAD_UNREADABLE`;
- **not** 11 attempts;
- no further re-publishes.

**Check**

```sql
SELECT status FROM event_store WHERE event_id = :id;
SELECT attempt, state, reason, last_error_type FROM event_retry WHERE event_id = :id;
```

Expectation: `D`, `2|DEAD|PAYLOAD_UNREADABLE|...`.

---

### RT-D-10. Manual retry

1. Create `failures=2`, wait for `HANDLED`.
2. Manually move to `DEAD` (SQL fixture):

```sql
UPDATE event_store SET status='D', retry=0 WHERE event_id = :id;
INSERT INTO event_retry (...) VALUES (... PROCESSING, DEAD, HANDLER_FAILED ...);
```

3. Call:

```bash
curl -s -X POST "http://localhost:8080/api/retry-tests/$EVENT_ID/retry"
```

**Expectation**

- HTTP 200, `message=Event scheduled for manual retry`;
- `event_store.status=NEW`, `retry_count` is **unchanged** (manual retry preserves it; INV-10), for example 4→4;
- row `PROCESSING PENDING attempt=1`, `reason=HANDLER_FAILED`, `next_attempt_at=now`;
- the scheduler picks it up and repeats the cycle.

If the row was absent, `markForRetry` creates `PROCESSING attempt=1`.

**Known deviation (idempotent dispatcher).** This procedure forces the state by
SQL on an event that was just processed successfully, so the eventId is still
in the `IdempotentEventDispatcher` cache (default `ttl: 10m`). The re-dispatch
is then a legitimate duplicate: `LoggingEventDispatcher` logs
`status=skipped, statusDesc=duplicate event`, the handler never runs, and the
event ends up parked in `ACCEPTED` instead of returning to `HANDLED`. The
reset to `NEW` and the retry row are still correct — only the cycle does not
complete. Verify the full cycle with idempotency off
(`run_rtd10_idemoff.py`: `DEAD -> /retry -> N|4 -> H|4`, row cleared).
Clearing the idempotency cache on manual retry is a deliberate design question,
not covered by this scenario.

---

### RT-D-11. Manual retry corrupt payload

1. Create an event, wait for `DEAD` (by any means).
2. Corrupt the payload.
3. `POST /retry`.
4. Wait for the scheduler.

**Expectation**

- row `DEAD`, `attempt=2`, `reason=PAYLOAD_UNREADABLE`;
- status `DEAD`;
- exactly one scheduler attempt.

---

## 4. Scenarios with fixtures/SQL

### RT-D-12. Expired lease

Create a `MANAGED` event and a row:

```sql
INSERT INTO event_retry (
  event_id, service, retry_kind, attempt, state, reason,
  next_attempt_at, policy_name, claimed_by, claimed_until,
  created_at, updated_at
) VALUES (
  :id, 'my-microservice', 'PROCESSING', 3, 'IN_PROGRESS', 'HANDLER_FAILED',
  now(), 'default', 'stale-owner', now() - interval '1 minute',
  now(), now()
);
```

**Expectation**

- scheduler: `Processing ack timeout ...`;
- the row transitions to `PENDING attempt=4` (if budget allows) or `DEAD CAP_EXCEEDED`;
- `IN_PROGRESS` does not remain forever.

For a clean `CAP_EXCEEDED`, set `max-attempts=3`, `attempt=4`, expired claim.

---

### RT-D-14. Stale ack

Precondition: row attempt=5.

Send `FailureAck(attempt=1)`.

**Expectation**

- `AckHandler`: `Ignoring stale PROCESSING ack ... attempt 1 < 5`;
- status and row do not change.

Why a failure and not a success: success is terminal and monotone, so a late
`SuccessAck` is applied by design instead of being filtered (F6 level 1, `b223bd6`;
see LIF-06). Failure is not monotone — an old attempt must not roll the event back —
so the stale guard belongs on this side and is the half F6 deliberately kept.

---

### RT-D-13. Manual retry disabled

Run in `default` (durable processing disabled).

```bash
curl -s -o /tmp/manual-disabled.json -w '%{http_code}\n' \
  -X POST "http://localhost:8080/api/retry-tests/$EVENT_ID/retry"
cat /tmp/manual-disabled.json
```

**Expectation**

- HTTP 409;
- `Durable retries are disabled; enable the 'durable' profile`;
- `event_store.status` does not change;
- no new `event_retry`.

---

### RT-D-15. `retry_count`

`failures=2&policy=default` in durable.

**Expectation**

- 1 initial publish + 2 durable re-publishes;
- `retry_count=2`, not 3;
- local retry (if any) does not increase the counter.

```sql
SELECT status, retry_count FROM event_store WHERE event_id = :id;
```

Expectation: `H|2`.

---

### RT-D-16. Cleanup PROCESSING row

1. Create a `HANDLED` event.
2. Insert an old `PROCESSING DEAD` row with `updated_at = now() - interval '40 days'`.
3. Run with:

```bash
--event-flow.publisher.lifecycle.cleanup.enabled=true
--event-flow.publisher.lifecycle.cleanup.interval=1s
--event-flow.publisher.lifecycle.cleanup.max-age=1h
--event-flow.publisher.lifecycle.cleanup.dead-letter-max-age=30d
```

**Expectation**

- the DEAD event and its retry row are deleted;
- HANDLED older than `max-age` is deleted;
- FAILED is not deleted.

---

### RT-D-17. Restart durability

1. Create `failures=2`.
2. Wait for `FAILED` + `PROCESSING PENDING attempt=1`.
3. Stop the application before the next cycle.
4. Start again with `durable`.

**Expectation**

- the scheduler finds the row;
- continues from attempt=2;
- `HANDLED` or `DEAD` depending on the budget;
- no row is lost.

---

## 5. PASS criteria

- [ ] `RT-D-01..04` green.
- [ ] `DEAD` always has a `DEAD` row.
- [ ] `HANDLED` has no rows.
- [ ] `retry_count` equals the number of durable re-publishes, not local retries.
- [ ] Corrupt payload → `PAYLOAD_UNREADABLE` from the first retry attempt.
- [ ] Manual retry resets attempt to 1.
- [ ] No `IN_PROGRESS` rows older than `ack-timeout` without reschedule.
