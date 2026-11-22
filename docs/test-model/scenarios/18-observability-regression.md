# Scenarios: observability and regression

**Scope:** lifecycle/retry/idempotency logging, levels, secrets, volume, orders regression.
**Covers:** F-0003, F-0008, F-0010, F-0011, F-0023, D-2, D-3, D-7.
**Related scenarios:** `API-01..API-22` (Orders API), `APP-01..APP-22` (application components).

---

## 1. Scenario matrix

| ID | P | Check | Expectation |
|---|---|---|---|
| OBS-01 | P0 | transition logs | N/P/A/H/F/D visible in DEBUG |
| OBS-02 | P0 | scheduler start/stop | start and stop with parameters |
| OBS-03 | P1 | attempt/policy | attempt, max, policy in log |
| OBS-04 | P1 | ERROR only on unexpected | normal retry without ERROR |
| OBS-05 | P1 | secrets | passwords/URLs not in log |
| OBS-06 | P2 | POJO toString | without a huge payload dump |
| OBS-07 | P2 | stacktrace | cause and context, not a bare NPE |
| OBS-08 | P2 | metrics | `NOT APPLICABLE` without Micrometer |
| OBS-09 | P2 | duplicate/in-flight | meaningful log |
| OBS-10 | P2 | shutdown | no ERROR storm |
| OBS-11 | P1 | 100 events | no ERROR/WARN storm |
| OBS-12 | P2 | processId correlation | present or `BLOCKED` |
| OBS-13 | P2 | levels | INFO without DEBUG spam |
| OBS-14 | P2 | actuator | health available/meaningful |
| OBS-15 | P1 | orders regression | all scenarios alive; `domain-legacy` → `UNDEFINED`, without ack |
| OBS-16 | P1 | idempotent duplicate | no double side effect |

---

## 2. Detailed P0/P1 procedures

### OBS-01. Transition logs

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --logging.level.io.github.vovten.eventflow.lifecycle=DEBUG \
  --logging.level.io.github.vovten.eventflow.dispatcher=DEBUG \
  --logging.file.name=docs/test-model/runs/obs/app.log
```

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=default'
```

**Expectation**

```bash
grep -E 'Event .* (published|accepted|handled|failed|dead)' docs/test-model/runs/obs/app.log
```

There must be lines for:

- `NEW` (created);
- `PUBLISHED`;
- `ACCEPTED`;
- `FAILED`;
- `HANDLED` or `DEAD`.

No "silent" transitions.

---

### OBS-02. Scheduler start/stop

**Start**

```bash
grep -E 'retry scheduler started|RetryWatchdog started' docs/test-model/runs/obs/app.log
```

Expectation:

```
Processing retry scheduler started: interval=PT5S, ackTimeout=PT60S, maxRetries=10, batchSize=100
Delivery retry scheduler started: interval=PT5S, ackTimeout=PT60S, maxRetries=3, batchSize=100
Retry watchdog started: ...
```

**Stop**

```bash
grep -E 'retry scheduler stopped|RetryWatchdog stopped' docs/test-model/runs/obs/app.log
```

No `InterruptedException` in the stack during a normal shutdown.

---

### OBS-03. Attempt/policy

```bash
grep -E 'attempt [0-9]+/[0-9]+|policy|retrying in|handing off' docs/test-model/runs/obs/app.log
```

**Expectation**

- `attempt A/max` is present;
- `policy=default|method|type|custom`;
- `retrying in <delay>`;
- `handing off to durable retry`;
- no "attempt null".

---

### OBS-04. ERROR only on unexpected

For a normal `failures=2`:

```bash
grep -c ' ERROR ' docs/test-model/runs/obs/app.log
```

**Expectation**

- 0 ERROR (WARN allowed);
- expected retries — INFO/DEBUG;
- no stacktrace for each retry;
- ERROR appears only on a real failure (DB/Kafka/deserialize).

---

### OBS-05. Secrets

```bash
grep -Ei 'password|secret|token|authorization|jdbc:.*password' docs/test-model/runs/obs/app.log
```

**Expectation**

- 0 matches;
- URL without credentials;
- Kafka `bootstrap.servers` without a SASL password;
- SQL parameters are not logged in full.

---

### OBS-06. POJO toString

Check that the logs do not print the payload in full:

```bash
grep -E 'payload=|RetryDemoEvent\\{|ExternalOrderCreatedEvent\\{' docs/test-model/runs/obs/app.log | head
```

**Expectation**

- eventId/type/status;
- without a huge payload dump;
- without personal data.

---

### OBS-07. Stacktrace and error chain

Create a corrupt payload (`RT-D-09`) or a permanent failure.

**Expectation**

- `error_details` contains the cause type/message;
- the cause chain is bounded in depth;
- no `cause == self` cycles;
- no bare `NullPointerException` without context;
- the stacktrace does not grow to megabytes.

Check:

```sql
SELECT length(error_details), error_details FROM event_store WHERE event_id = :id;
```

---

### OBS-08. Metrics

Check for Micrometer/actuator metrics:

```bash
curl -s http://localhost:8080/actuator/metrics | jq -r '.names[]' | grep -i eventflow || true
```

**Expectation**

- if there are no metrics — `NOT APPLICABLE`, not FAIL;
- the absence of retry/duplicate counters is not a library defect;
- if present — names are stable and do not contain eventId.

---

### OBS-09. Duplicate/in-flight logs

Use `broadcast` (3 copies) or a repeated publish.

**Expectation**

- duplicate is logged meaningfully (`duplicate event`, `in-flight`);
- no ERROR on a normal duplicate;
- eventId/type are present;
- the side effect is not repeated.

---

### OBS-10. Shutdown without an ERROR storm

Stop the application during a retry.

**Expectation**

- no dozens of `ERROR`/stacktrace;
- scheduler/consumer stop;
- in-flight futures complete or are cancelled;
- `< 5s`.

---

### OBS-12. processId correlation

**A fixture/DEBUG ack interception is needed.**

**Expectation**

- `SuccessAck`/`FailureAck` preserve the processId of the original event;
- the log allows linking publish and ack;
- currently the standard transition logs do not print processId → `BLOCKED (observability)`.

---

### OBS-13. Logging levels

Run without DEBUG:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --logging.level.io.github.vovten.eventflow=INFO
```

**Expectation**

- INFO does not contain step-by-step attempt logs;
- WARN — only on expected failures;
- DEBUG includes details;
- no `Payload: {...}` at INFO.

---

### OBS-14. Actuator

```bash
curl -s http://localhost:8080/actuator/health | jq .
```

**Expectation**

- health `UP` with working infrastructure;
- `DOWN`/`DEGRADED` with an unavailable DB;
- response < 5s;
- no credentials/URL with a password.

If actuator is not connected — `NOT APPLICABLE`.

---

### OBS-11. 100 events

```bash
for i in $(seq 1 100); do
  curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default' >/dev/null &
done
wait
sleep 5
grep -c ' ERROR ' docs/test-model/runs/obs/app.log
wc -l docs/test-model/runs/obs/app.log
```

**Expectation**

- 0 ERROR;
- no `RejectedExecutionException`/`TimeoutException`;
- the log does not exceed a reasonable volume (e.g., < 5 MB);
- all 100 events `HANDLED` (check the count in the DB).

---

### OBS-15. Orders regression

```bash
for s in default null-id raw-external domain domain-legacy broadcast internal internal-prepare envelope-domain; do
  echo "--- $s"
  curl -s -o /tmp/reg-$s.json -w '%{http_code}\n' \
    -X POST "http://localhost:8080/api/orders/createOrder?scenario=$s" \
    -H 'Content-Type: application/json' \
    -d '{"customerName":"reg","product":"p","quantity":1,"price":1.0}'
done
```

**Expectation**

| scenario | HTTP | Status |
|---|---|---|
| `default` | 200/201 | `UNDEFINED` (`PERSISTED`), listener executes |
| `null-id` | 200/201 | `UNDEFINED` (`PERSISTED`), listener executes |
| `raw-external` | 200/201 | `UNDEFINED` (`PERSISTED`), listener executes |
| `domain` | 200/201 | `UNDEFINED` (`PERSISTED`), listener executes |
| `domain-legacy` | 200/201 | `UNDEFINED`, without a listener and without ack |
| `broadcast` | 200/201 | `UNDEFINED` (`PERSISTED`), listener executes |
| `internal` | 200/201 | `HANDLED` (`MANAGED`) |
| `internal-prepare` | 200/201 | `HANDLED` (`MANAGED`) |
| `envelope-domain` | 200/201 | `UNDEFINED` (`PERSISTED`), listener executes |

**Important:** all events except `internal`/`internal-prepare` have lifecycle
`PERSISTED`. They do not receive lifecycle acks, so they remain `UNDEFINED`,
even when the listener executes. `domain-legacy` additionally has no listener:
`UNDEFINED` without `NoHandlerAck`. Details — `API-01..API-09`, `APP-07..APP-09`.

No 500, no `ClassCastException`, no hangs.

---

### OBS-16. Idempotent duplicate

**Fixture:** send one event twice (broadcast/repeated publish).

**Expectation**

- first time — processing;
- second — `duplicate event`;
- side effect once;
- status `HANDLED` is not rolled back;
- no second `SuccessAck` with a side effect.

For broadcast in the application this already happens (3 partitions → 1 processing + 2 duplicate).

---

## 3a. Relationship with API/APP scenarios

`OBS-15` checks only the "liveness" of orders scenarios. Detailed contracts:

| Area | Scenarios |
|---|---|
| Orders API, JSON, errors, transactions | `19-orders-api.md`: `API-01..API-22` |
| Application components, listeners, serializer, store, policies | `20-app-components.md`: `APP-01..APP-22` |
| Full file matrix | `21-app-coverage.md` |

`domain-legacy` in `OBS-15` is a regression marker; the exact oracle (`UNDEFINED`, without ack) is defined in `API-05`/`APP-09`.

---

## 4. Observability gaps

| Gap | Impact | Status |
|---|---|---|
| processId not in the standard transition log | hard to correlate | `BLOCKED (observability)` |
| no Micrometer retry/duplicate counters | no metrics | `NOT APPLICABLE` |
| no structured JSON logs | parsing is hard | `NOT APPLICABLE` |
| no traceId/MDC | cross-service tracing | `BLOCKED (fixture/feature)` |

Do not consider the absence of metrics a library defect.

---

## 5. PASS criteria

- [ ] All status transitions are logged in DEBUG.
- [ ] Normal retry gives no ERROR.
- [ ] Secrets are absent from the logs.
- [ ] 100 events without an ERROR storm and without loss.
- [ ] All orders scenarios give no 500.
- [ ] Shutdown without an ERROR storm.
