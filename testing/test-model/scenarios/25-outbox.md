# Scenarios: transactional outbox (`OUT-*`)

**Scope:** `OutboxTransactionalEventPublisher`, `EventLifecyclePublisher.persistPhase/dispatchPhase`, `RetryWatchdog` `NEW` recovery, atomicity with the business transaction, legacy wrapper difference.
**Profile:** `fixtures` (isolated `event_store_pub`/`event_retry_pub` tables are overridden to per-run names) + isolated business table.
**Covers:** persist inside the business transaction, after-commit dispatch, rollback atomicity, crash recovery of `NEW`, fresh-`NEW` timeout boundary, non-transactional path, outbox/legacy wiring, duplicate eventId inside one transaction on PostgreSQL.

> **Library prerequisite:** these scenarios require `event-flow` 2.0.0 (outbox publisher and `NEW` watchdog recovery). The example depends on `event-flow-spring` 2.0.0; rebuild after installing the library (`03-environment.md` §2).
>
> **Fixture:** `OutboxFixtureController` (`/api/fixture/outbox/*`, profile `fixtures`) writes a business row (`OUTBOX_BIZ_TABLE`) and publishes a managed `CountEvent` in one Spring transaction.
>
> **Harness:** `harness/run_outbox.py` automates `OUT-01..OUT-07` on isolated tables and ports 8098/8099, including a real `kill -9` crash window.

---

## 1. Contract under test

| Step | Business TX | `event_store` | Dispatch |
|---|---|---|---|
| `publish()` inside a Spring transaction | business row written | row persisted **in the same TX** (status `NEW`, `PERSISTED` → `UNDEFINED`) | deferred to after-commit |
| commit | business row committed | event row committed | dispatch runs after commit |
| rollback | business row gone | event row gone | no dispatch, publish future fails |
| crash after commit, before dispatch | committed | committed `NEW` | nobody dispatches until recovery |
| watchdog | — | stale `NEW` → `DELIVERY` row (`PUBLISH_TIMEOUT`) | delivery scheduler re-publishes |
| no active transaction | caller decides | unchanged | publish is immediate (delegated to the wrapped chain) |
| outbox disabled | — | legacy: persist **after** commit | crash window loses the event |

Rules:

- persistence failure propagates to the caller: the business transaction must roll back;
- an existing `eventId` inside the same transaction is resolved with `findById-first` — no failed `INSERT`, so PostgreSQL cannot abort the transaction;
- `NEW` younger than `event-flow.publisher.lifecycle.retry.new-event-timeout` is never recovered;
- the outbox decorator is wired only for `transactional=true` **and** lifecycle publishing enabled; `outbox-enabled=false` restores `TransactionalEventPublisher`.

---

## 2. Setup

```bash
cd /home/vovten/Projects/event-flow && mvn -q -DskipTests install
cd /home/vovten/Projects/event-flow-spring-example && mvn clean package -DskipTests
```

Start (per-run table names avoid collisions):

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=fixtures \
  --server.port=8098 \
  --event-flow.publisher.lifecycle.store.table-name=evf_out_store_<stamp> \
  --event-flow.publisher.lifecycle.retry.table-name=evf_out_retry_<stamp> \
  --fixture.outbox.biz-table=evf_out_biz_<stamp> \
  --event-flow.publisher.lifecycle.retry.new-event-timeout=3s \
  --logging.file.name=testing/test-model/runs/<run>/logs/outbox-a.log
```

The `fixtures` profile already sets `retry.interval=1s`, `retry.ack-timeout=5s` and
`delivery.enabled=true`; `processing` stays disabled.

Verify wiring and startup:

```bash
curl -s localhost:8098/api/fixture/wiring
# publisher = io.github.vovten.eventflow.publisher.OutboxTransactionalEventPublisher
```

PostgreSQL access:

```bash
q() { docker exec -i my-postgres psql -U vova -d eventflow -t -A -F'|' -c "$1"; }
```

---

## 3. Scenario matrix

| ID | P | Check | Setup | Expectation |
|---|---|---|---|---|
| OUT-01 | P0 | commit atomicity + happy path | `outbox/commit` | 200; biz row committed; one store row; final `H`; no retry rows; listener `count:<marker>=1` |
| OUT-02 | P0 | rollback atomicity | `outbox/rollback` | HTTP 500; biz row absent; store row absent; listener `0` |
| OUT-03 | P0 | crash after commit before dispatch | commit with `postCommitDelayMs=20000`, `kill -9` during the window, restart with `new-event-timeout=3s` | before kill: `NEW`, no retry; after restart: `DELIVERY/PUBLISH_TIMEOUT` then `H`; listener `1`; biz row kept |
| OUT-04 | P0 | `NEW` timeout boundary | `events/seed-aged` (interval stays `1s`; the watchdog shares it) | fresh (`age=0`): no watchdog line / no row before the timeout; stale (`age=30`): watchdog line + a `DELIVERY` row |
| OUT-05 | P1 | non-transactional path unchanged | `publish/direct` (fixture, no TX) | 200; `H`; no `NEW` residue |
| OUT-06 | P1 | outbox vs legacy wiring (differential) | second instance `outbox-enabled=false` + crash window | outbox on: `OutboxTransactionalEventPublisher`, store row survives; legacy: `TransactionalEventPublisher`, biz row committed but store row absent (event lost) |
| OUT-07 | P0 | duplicate eventId inside one TX on PG | `outbox/commit-duplicate` | 200 (no `current transaction is aborted`); one store row `H`; idempotent dispatcher drops the second delivery; listener `1` |
| OUT-08 | P1 | upsert-capability (`saveOrIgnore` / `ON CONFLICT`) | `outbox/upsert-probe` | `supported=true`; first insert `true`, duplicate `false`; one row remains; cleanup succeeds |

---

## 4. Detailed procedures

### OUT-01. Commit and happy path

```bash
EV=$(uuidgen); PR=$(uuidgen); MARK="out-01-$EV"
curl -s -X POST "localhost:8098/api/fixture/outbox/commit?marker=$MARK&eventId=$EV&processId=$PR"
sleep 4
q "SELECT status, retry FROM evf_out_store_<stamp> WHERE event_id='$EV';"
q "SELECT count(*) FROM evf_out_retry_<stamp> WHERE event_id='$EV';"
curl -s "localhost:8098/api/fixture/outbox/biz/$EV"
curl -s localhost:8098/api/fixture/state
```

**Expectation**

- `H | f`; retry rows `0`; `{"found":true}`; `count:<marker>=1`;
- the row is created by `persistPhase` inside the transaction, the dispatch happens after commit on the `event-flow-outbox-publisher-*` thread (log).

---

### OUT-02. Rollback atomicity

```bash
EV=$(uuidgen); PR=$(uuidgen)
curl -s -o /dev/null -w '%{http_code}\n' -X POST \
  "localhost:8098/api/fixture/outbox/rollback?marker=out-02&eventId=$EV&processId=$PR"
q "SELECT count(*) FROM evf_out_store_<stamp> WHERE event_id='$EV';"
q "SELECT count(*) FROM evf_out_biz_<stamp> WHERE biz_key='$EV';"
curl -s localhost:8098/api/fixture/state
```

**Expectation:** HTTP `500`; store `0`; biz `0`; listener counter unchanged — the persist and the business row roll back together, no dispatch is registered.

---

### OUT-03. Crash after commit before dispatch

1. Start the background request (the commit thread sleeps in `afterCommit`; the outbox dispatch is registered later, so it is blocked):

```bash
EV=$(uuidgen); PR=$(uuidgen)
curl -s -m 60 -X POST \
  "localhost:8098/api/fixture/outbox/commit?marker=out-03&eventId=$EV&processId=$PR&postCommitDelayMs=20000" &
```

2. Poll until the row is committed, then `kill -9` the application:

```bash
q "SELECT status FROM evf_out_store_<stamp> WHERE event_id='$EV';"   # N
kill -9 <java-pid>
```

3. Restart against the same tables with a short recovery timeout:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=fixtures --server.port=8098 \
  --event-flow.publisher.lifecycle.store.table-name=evf_out_store_<stamp> \
  --event-flow.publisher.lifecycle.retry.table-name=evf_out_retry_<stamp> \
  --fixture.outbox.biz-table=evf_out_biz_<stamp> \
  --event-flow.publisher.lifecycle.retry.new-event-timeout=3s
```

4. Poll the row and the watchdog log.

**Expectation before restart:** `status=N`, `retry rows=0`, biz row `1` (the commit succeeded).
**Expectation after restart:** watchdog log `Created DELIVERY retry for stale event <id> (status NEW)`; a `DELIVERY | PENDING | PUBLISH_TIMEOUT` row appears; the delivery scheduler re-publishes; final `H | f`, retry rows `0`; `count:<marker>=1`; biz row still `1`.

---

### OUT-04. Fresh-`NEW` timeout boundary

Keep `retry.interval=1s`: the watchdog shares that interval, so freezing it also
freezes recovery. The primary oracle is the watchdog log line for the specific
event id; the retry row is supporting evidence (its reason may advance from
`PUBLISH_TIMEOUT` to `PUBLISH_FAILED` once the scheduler re-publishes the
dead-end seeded event).

```bash
curl -s -X POST "localhost:8098/api/fixture/events/seed-aged?status=NEW&ageSeconds=0&marker=fresh"
# <fresh-id>; after 2 s (< new-event-timeout=3s):
q "SELECT count(*) FROM evf_out_retry_<stamp> WHERE event_id='<fresh-id>';"
#   0, and the log has no "Created DELIVERY retry for stale event <fresh-id>"

curl -s -X POST "localhost:8098/api/fixture/events/seed-aged?status=NEW&ageSeconds=30&marker=stale"
# <stale-id>; within 3 s:
q "SELECT retry_kind, state, reason FROM evf_out_retry_<stamp> WHERE event_id='<stale-id>';"
```

**Expectation:** the fresh `NEW` is not recovered before the timeout; the stale
`NEW` produces the watchdog line and a `DELIVERY` row. (`seed-aged` stores a
dead-end channel on purpose — the row exists to prove recovery selection, not
delivery.)

---

### OUT-05. Non-transactional path unchanged

```bash
curl -s -X POST "localhost:8098/api/fixture/publish/direct?marker=out-05"
```

**Expectation:** 200; the `CountEvent` reaches `HANDLED`; no `NEW` row remains — without an active transaction the outbox decorator delegates to the wrapped chain.

---

### OUT-06. Outbox vs legacy wiring (differential)

Start a second instance with the legacy wrapper:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=fixtures --server.port=8099 \
  --event-flow.publisher.outbox-enabled=false \
  --event-flow.publisher.lifecycle.store.table-name=evf_out_store_<stamp> \
  --event-flow.publisher.lifecycle.retry.table-name=evf_out_retry_<stamp> \
  --fixture.outbox.biz-table=evf_out_biz_<stamp>
```

```bash
curl -s localhost:8099/api/fixture/wiring   # TransactionalEventPublisher
```

Repeat the OUT-03 crash window against 8099.

**Expectation**

- outbox mode: publisher `OutboxTransactionalEventPublisher`; after `kill -9` the committed store row survives and is recovered;
- legacy mode: publisher `TransactionalEventPublisher`; after `kill -9` the biz row is committed but `event_store` has no row — the legacy crash window loses the event. This is the documented defect the outbox closes, not a regression.

---

### OUT-07. Duplicate eventId inside one transaction (PostgreSQL)

```bash
EV=$(uuidgen); PR=$(uuidgen)
curl -s -X POST "localhost:8098/api/fixture/outbox/commit-duplicate?marker=out-07&eventId=$EV&processId=$PR"
sleep 4
q "SELECT count(*), max(status), max(retry_count) FROM evf_out_store_<stamp> WHERE event_id='$EV';"
```

**Expectation:** HTTP 200; exactly one row, final `H`; the second delivery is dropped by the idempotent dispatcher (`Duplicate event ignored`); `count:<marker>=1`. `retry_count` may be `1` because the in-transaction reset `NEW → NEW` increments it; the row count and the listener count are the primary oracles. No `current transaction is aborted` error may appear on PostgreSQL.

---

### OUT-08. Upsert-capability (step 5)

`JdbcEventStore` probes `saveOrIgnore` against the real database after schema
initialization. PostgreSQL (and H2 in PostgreSQL mode) uses
`ON CONFLICT (event_id) DO NOTHING`; other dialects fall back to select-first.

```bash
curl -s -X POST "localhost:8098/api/fixture/outbox/upsert-probe"
```

**Expectation**

```json
{"supported":true,"firstInsert":true,"secondInsert":false,"stored":true,"cleanedUp":true}
```

- the atomic statement inserts once and reports the duplicate via the affected
  row count (`false`), without a failed `INSERT`;
- exactly one row exists between the two calls;
- the probe removes its row so the watchdog does not see a stray `NEW` event.

**Regression:** `supported=false` on PostgreSQL, a duplicate-key exception, or
two rows — FAIL.

---

## 5. Evidence

Write verdicts to `$EVF_RUN/results/outbox.tsv`:

```text
OUT-01	PASS|FAIL|BLOCKED	status=... retry=... retry_rows=... biz=... listener=...
```

Attach:

- `event_store` rows before/after the scenario (`status`, `retry`, `retry_count`);
- `event_retry` rows (`retry_kind`, `state`, `reason`);
- the `/api/fixture/wiring` payload (publisher class);
- for OUT-03/OUT-06: the `kill -9` evidence, the watchdog line and the post-restart transition.
