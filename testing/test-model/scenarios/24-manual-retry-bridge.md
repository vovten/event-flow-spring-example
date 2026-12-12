# Scenarios: legacy manual retry flag bridge

**Scope:** `ManualRetryFlagBridge`, legacy `event_store.retry`, `LifecycleRepository.ensureManualRetryFromFlag(...)`, `EventRetryStore.ensureManualRetry(...)`, domain selection, `IN_PROGRESS` guard, flag lifecycle.
**Profile:** `durable` + overrides (unless otherwise specified).
**Covers:** manual retry via SQL flag, `retry_count` preservation, `event_retry` creation/revival, service isolation, two-instance idempotency.

> **Library prerequisite:** these scenarios require an `event-flow` build that contains
> `ManualRetryFlagBridge` (introduced in 1.4.0; current build is 2.0.0). The example
> depends on `event-flow-spring` 2.0.0; rebuild it after installing the library.
> See `03-environment.md` §2.
>
> **Harness:** `harness/run_manual_retry_bridge.py` automates `RT-MF-01..10` on
> isolated tables and ports 8096/8097.

---

## 1. Contract under test

The durable schedulers read `event_retry`, not the legacy `event_store.retry` flag.
The bridge transfers the flag:

| Step | Event store | Retry store |
|---|---|---|
| Operator sets `retry=TRUE` | status unchanged, `retry_count` unchanged | no change |
| Bridge cycle | event → `NEW`, `retry_count` unchanged, flag stays `TRUE` | row inserted or revived as `PENDING`, `attempt=1`, `next_attempt_at=now` |
| First lifecycle transition to non-`NEW` (`PUBLISHED`/`FAILED`/`HANDLED`/`DEAD`) | `retry=FALSE` | row updated by the normal lifecycle flow |

Rules:

- only events of the configured `service-name` are selected;
- an existing `PROCESSING` row wins over `DELIVERY`; otherwise the existing row wins;
- without an existing row: `processing.enabled=false` → `DELIVERY`; both enabled and
  status `PUBLISHED` → `DELIVERY`; otherwise → `PROCESSING`;
- an `IN_PROGRESS` row is never modified and no duplicate row is created;
- the bridge does not clear the flag itself.

---

## 2. Setup

Build the library and the application:

```bash
cd /home/vovten/Projects/event-flow
mvn -q -DskipTests install

cd /home/vovten/Projects/event-flow-spring-example
mvn clean package -DskipTests
```

Start with a fast bridge and a normal scheduler:

```bash
LOG=testing/test-model/runs/manual-retry-bridge/app.log
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.manual-flag.interval=1s \
  --logging.level.io.github.vovten.eventflow.lifecycle=DEBUG \
  --logging.file.name="$LOG"
```

Verify startup:

```bash
grep -E 'Manual retry flag bridge started|Processing retry scheduler started' "$LOG"
```

Expected:

```
Manual retry flag bridge started: interval=PT1S, batchSize=100, deliveryEnabled=true, processingEnabled=true
Processing retry scheduler started: ...
```

PostgreSQL access:

```bash
q() { docker exec -i my-postgres psql -U vova -d eventflow -t -A -F'|' -c "$1"; }
q "SELECT status, retry, retry_count FROM event_store WHERE event_id='<id>';"
```

---

## 3. Scenario matrix

| ID | P | Check | Setup | Expectation |
|---|---|---|---|---|
| RT-MF-01 | P0 | flag on `DEAD`, no row → bridge creates PROCESSING row | `failures=0`, SQL `status=D, retry=TRUE`, delete rows | `N`, flag `t`, `retry_count` unchanged, `PROCESSING PENDING attempt=1`; scheduler → `HANDLED`, flag `f`, row gone |
| RT-MF-02 | P0 | bridge does not clear the flag | scheduler interval `1h` | after bridge: `N`, flag `t`, `PENDING attempt=1`; restart with normal interval → `HANDLED`, flag `f` |
| RT-MF-03 | P0 | existing `DEAD` row is revived | SQL `DEAD` PROCESSING row `attempt=4 policy=default` | row `PENDING attempt=1`, policy `default`, event `N`, `retry_count` unchanged |
| RT-MF-04 | P0 | `IN_PROGRESS` row is untouched | SQL `IN_PROGRESS` row `attempt=3 claimed_by=worker-1` | row unchanged, exactly one row, no attempt reset |
| RT-MF-05 | P1 | existing `DELIVERY` row wins over new PROCESSING | SQL DELIVERY row + `status=F, retry=TRUE` | DELIVERY revived, no PROCESSING row |
| RT-MF-06 | P1 | processing disabled → DELIVERY | `processing.enabled=false`, no row | `DELIVERY PENDING attempt=1`, no PROCESSING row |
| RT-MF-07 | P1 | bridge disabled | `manual-flag.enabled=false` | flag remains `t`, status unchanged, no row after 3 intervals |
| RT-MF-08 | P1 | `PUBLISHED` → DELIVERY | `status=P, retry=TRUE`, no row | DELIVERY row, no PROCESSING row |
| RT-MF-09 | P2 | service isolation | event `service=other-service`, flag `TRUE` | no row, flag and status unchanged |
| RT-MF-10 | P2 | two instances do not duplicate | two apps, same DB/service, frozen scheduler | one row, one transition, no duplicate-key failure escapes |

---

## 4. Detailed procedures

### RT-MF-01. Create a PROCESSING row from a `DEAD` flag

1. Create a healthy event and wait for `HANDLED`:

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&message=manual-flag-01'
```

2. Seed the legacy state — no retry row, `retry_count` preserved:

```bash
EVENT_ID=<eventId from the response>
docker exec -i my-postgres psql -U vova -d eventflow -c \
  "DELETE FROM event_retry WHERE event_id='$EVENT_ID';
   UPDATE event_store SET status='D', retry=TRUE WHERE event_id='$EVENT_ID';"
```

Record `retry_count` before the bridge.

3. Wait for the bridge cycle and the scheduler:

```sql
SELECT status, retry, retry_count FROM event_store WHERE event_id='<id>';
SELECT retry_kind, attempt, state, reason, policy_name FROM event_retry WHERE event_id='<id>';
```

**Expectation**

- immediately after the bridge: `status=N`, `retry=t`, `retry_count` unchanged;
- row `PROCESSING | 1 | PENDING | HANDLER_FAILED`;
- after the scheduler and the listener: `status=H`, `retry=f`, `event_retry` empty;
- `retry_count` did not grow.

---

### RT-MF-02. The bridge does not clear the flag

Start with a frozen durable scheduler so the intermediate state is observable:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.manual-flag.interval=1s \
  --event-flow.publisher.lifecycle.retry.interval=1h
```

Seed a `FAILED` event with the flag and no row:

```sql
DELETE FROM event_retry WHERE event_id='<id>';
UPDATE event_store SET status='F', retry=TRUE WHERE event_id='<id>';
```

Wait 3 seconds.

**Expectation**

```text
event_store: N | t | <unchanged retry_count>
event_retry: PROCESSING | 1 | PENDING | HANDLER_FAILED
```

The flag is still `t`: the bridge only transferred it. Restart with
`--event-flow.publisher.lifecycle.retry.interval=2s`; after the event is published
and handled, `status=H`, `retry=f`, and the row is gone.

---

### RT-MF-03. Revive an existing `DEAD` row

Seed a terminal row with a non-default policy:

```sql
UPDATE event_store
   SET status='D', retry=TRUE, retry_count=4
 WHERE event_id='<id>';

INSERT INTO event_retry
  (event_id, service, retry_kind, attempt, state, reason, next_attempt_at,
   policy_name, created_at, updated_at)
VALUES
  ('<id>', 'my-microservice', 'PROCESSING', 4, 'DEAD', 'HANDLER_FAILED', now(),
   'default', now(), now());
```

Run with `retry.interval=1h` to inspect the bridge result.

**Expectation**

- `event_store`: `N | t | 4`;
- `event_retry`: `PROCESSING | 1 | PENDING | HANDLER_FAILED | default`;
- no second row.

Restart with the normal scheduler: the event is handled, the row is deleted, the flag is cleared.

---

### RT-MF-04. `IN_PROGRESS` row is untouched

```sql
UPDATE event_store SET status='D', retry=TRUE WHERE event_id='<id>';

INSERT INTO event_retry
  (event_id, service, retry_kind, attempt, state, reason, next_attempt_at,
   policy_name, claimed_by, claimed_until, created_at, updated_at)
VALUES
  ('<id>', 'my-microservice', 'PROCESSING', 3, 'IN_PROGRESS', 'HANDLER_FAILED',
   now() + interval '1 hour', 'default', 'worker-1',
   now() + interval '1 hour', now(), now());
```

Run with `manual-flag.interval=1s` and `retry.interval=1h`. Wait for at least two
bridge cycles.

**Expectation**

```sql
SELECT retry_kind, attempt, state, claimed_by, claimed_until
  FROM event_retry WHERE event_id='<id>';
SELECT count(*) FROM event_retry WHERE event_id='<id>';
```

- `PROCESSING | 3 | IN_PROGRESS | worker-1 | <future>`;
- count = `1`;
- the bridge did not reset `attempt`, did not clear the claim, and did not insert a duplicate.

The event may already be `NEW`: the bridge transitions it before the retry-store guard.
That is expected; the in-progress row remains owned by the scheduler.

---

### RT-MF-05. Existing DELIVERY row wins

```sql
UPDATE event_store SET status='F', retry=TRUE WHERE event_id='<id>';

INSERT INTO event_retry
  (event_id, service, retry_kind, attempt, state, reason, next_attempt_at,
   policy_name, created_at, updated_at)
VALUES
  ('<id>', 'my-microservice', 'DELIVERY', 2, 'DEAD', 'CAP_EXCEEDED', now(),
   'delivery-policy', now(), now());
```

Run with both domains enabled and `retry.interval=1h`.

**Expectation**

- `event_retry`: `DELIVERY | 1 | PENDING | HANDLER_FAILED | delivery-policy`;
- no `PROCESSING` row;
- event `N`, flag `t`.

---

### RT-MF-06. Processing disabled selects DELIVERY

Start with:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.processing.enabled=false \
  --event-flow.publisher.lifecycle.retry.manual-flag.interval=1s \
  --event-flow.publisher.lifecycle.retry.interval=1h
```

Seed `status=F, retry=TRUE` with no row. Wait 3 seconds.

**Expectation**

- `event_retry`: `DELIVERY | 1 | PENDING`;
- no `PROCESSING` row;
- event `N`, flag `t`.

---

### RT-MF-07. Bridge disabled

Start with `--event-flow.publisher.lifecycle.retry.manual-flag.enabled=false`.
Seed `status=F, retry=TRUE` with no row. Wait at least three retry intervals.

**Expectation**

- no `Manual retry flag bridge started` line;
- `event_store`: `F | t | <unchanged>`;
- `event_retry` empty;
- the scheduler does not pick the event up (it reads only `event_retry`).

---

### RT-MF-08. `PUBLISHED` selects DELIVERY

Seed `status=P, retry=TRUE` with no row. Run with both domains enabled and
`retry.interval=1h`.

**Expectation**

- `event_retry`: `DELIVERY | 1 | PENDING`;
- no `PROCESSING` row;
- event `N`, flag `t`.

---

### RT-MF-09. Service isolation

```sql
UPDATE event_store
   SET status='F', retry=TRUE, service='other-service'
 WHERE event_id='<id>';
```

Run the bridge for `my-microservice` and wait for two cycles.

**Expectation**

- no `event_retry` row for this event;
- `status=F`, `retry=t` — the foreign service must not consume the flag;
- after restoring `service='my-microservice'`, the next bridge cycle creates the row.

---

### RT-MF-10. Two instances

Start two instances against the same PostgreSQL database and service name:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8080 \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.manual-flag.interval=1s \
  --event-flow.publisher.lifecycle.retry.interval=1h

java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8081 \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.manual-flag.interval=1s \
  --event-flow.publisher.lifecycle.retry.interval=1h
```

Use `manual-flag.interval=1s` and `retry.interval=1h` on both. Seed one
`status=F, retry=TRUE` event with no row. Wait 5 seconds.

**Expectation**

- `SELECT count(*) FROM event_retry WHERE event_id='<id>'` = `1`;
- one `PROCESSING | 1 | PENDING` row;
- event `N`, flag `t`;
- neither instance logs an unhandled duplicate-key exception.

---

## 5. Evidence

Write verdicts to `$EVF_RUN/results/manual-retry-bridge.tsv`:

```text
RT-MF-01	PASS|FAIL|BLOCKED	status=... retry=... retry_count=... row=...
```

For each scenario attach:

- the `event_store` row before and after the bridge;
- the `event_retry` row(s) with `retry_kind`, `attempt`, `state`, `reason`, `policy_name`, `claimed_by`;
- the startup line `Manual retry flag bridge started ...`;
- scheduler lines for the final transition (`Re-published ...`, `handled ...`).
