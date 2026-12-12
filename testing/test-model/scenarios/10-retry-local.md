# Scenarios: local processing retry

**Scope:** dispatcher-side local retry, policies, budgets, backoff, exception filters.
**Default profile:** `default`.
**Covers:** `ADR-0004`, F-0002, F-0009, F-0022, F-0023.

---

## 1. General setup

```bash
cd /home/vovten/Projects/event-flow-spring-example
LOG=testing/test-model/runs/local/app.log
java -jar target/event-flow-spring-example-0.0.1.jar \
  --logging.level.io.github.vovten.eventflow.dispatcher=DEBUG \
  --logging.level.io.github.vovten.eventflow.lifecycle=DEBUG \
  --logging.file.name="$LOG"
```

Check:

```bash
curl -s -o /dev/null -w '%{http_code}\n' \
  http://localhost:8080/api/retry-tests/00000000-0000-0000-0000-000000000000
# 404
```

For each scenario, save `eventId` and `testId` from the response.

---

## 2. Scenario matrix

| ID | P | Check | Input | Expectation |
|---|---|---|---|---|
| RT-L-01 | P0 | success on first attempt | `failures=0&policy=default` | `HANDLED`, 1 call, no `event_retry` |
| RT-L-02 | P0 | two local retries | `failures=2&policy=default` | `HANDLED`, 3 calls, no rows |
| RT-L-03 | P0 | local-only exhaustion | `failures=-1&policy=default` | `FAILED`, 4 calls, no rows |
| RT-L-04 | P0 | method-level policy | `failures=2&policy=method` | `HANDLED`, 3 calls, policy `retry-demo-method` |
| RT-L-05 | P0 | type-level policy | `failures=2&policy=type` | `HANDLED`, 3 calls, policy `retry-demo-type` |
| RT-L-06 | P0 | config override of custom policy | `failures=2&policy=custom` | `HANDLED`, 3 calls, 500ms/1.5 |
| RT-L-07 | P1 | handoff when local < total | `failures=3&policy=type` | `FAILED`, 3 calls, retryable=true |
| RT-L-08 | P1 | full local-only budget | override `custom` local=5; `failures=5&policy=custom` | `FAILED`, 6 calls |
| RT-L-09 | P1 | absolute local cap | override cap=2; `failures=-1` | `FAILED`, 2 calls |
| RT-L-10 | P1 | `noRetryOn` | override no-retry IllegalStateException; `failures=2` | `FAILED`, 1 call |
| RT-L-11 | P1 | `retryOn` does not match | override retryOn IllegalArgumentException; `failures=2` | `FAILED`, 1 call |
| RT-L-12 | P1 | `retryOn` matches | override retryOn IllegalStateException; `failures=2` | `HANDLED`, 3 calls |
| RT-L-13 | P1 | backoff without jitter | override jitter=0; `failures=-1` | intervals 1s, 2s, 4s |
| RT-L-14 | P1 | backoff with jitter | `failures=-1` | intervals within allowed ranges |
| RT-L-15 | P2 | partial success does not produce SuccessAck | `failures=2` | only FailureAck in logs, then SuccessAck after success |
| RT-L-16 | P2 | successful handler is not executed again | fixture counter needed | `BLOCKED (fixture)` |
| RT-L-17 | P2 | local retry does not block the thread | `failures=2` + `jstack` | no `Thread.sleep` in the handler thread |
| RT-L-18 | P2 | policy with total=0 | override total=0/local=0; `failures=0` | `HANDLED`, no retry |

---

## 3. Detailed P0 procedures

### RT-L-01. Success on first attempt

**Steps**

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default&message=local-success'
```

**Expectation**

- HTTP 200, `eventId` present.
- `GET /api/retry-tests/{eventId}`: `status=HANDLED`, `retryCount=0`, `processingRetry=null`, `deliveryRetry=null`.
- In the log: `RETRY-DEMO [default] ... invocation=1 succeeded`.
- `event_retry` is empty for eventId.

**SQL**

```sql
SELECT status, retry_count FROM event_store WHERE event_id = :id;
SELECT count(*) FROM event_retry WHERE event_id = :id;
```

Expectation: `H|0`, `0`.

---

### RT-L-02. Two local retries

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=default&message=local-two'
```

**Expectation**

- 3 listener calls: `invocation=1 failing`, `invocation=2 failing`, `invocation=3 succeeded`.
- Pauses: approximately 1s and 2s (with jitter).
- Result: `HANDLED`, `retryCount=0`, no retry rows.
- An intermediate `FAILED` status may be observed in the DB, but it is not required.

**Partial success check**

In the log after the first attempt:

```
Published FailureAck for event: <id> ... Deliberate retry-demo failure #1
```

There must be no `Published SuccessAck` before a successful attempt.

---

### RT-L-03. Local-only exhaustion

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=-1&policy=default&message=local-exhaust'
```

**Expectation**

- 4 calls: attempts 1, 2, 3, 4; all failing.
- After the 4th: `FailureAck retryable=false`, `hasMoreAttempts(4)=false`.
- Processing retry disabled → `onProcessingDisabled` → `FAILED`.
- `event_retry` is empty.
- `retry_count=0`.

**Do not expect** `DEAD`: in the `default` profile publisher processing retry is disabled.

---

### RT-L-04. Method-level policy

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=method&message=method'
```

**Expectation**

- 3 calls.
- Effective policy: `retry-demo-method`, total=3, local=2, initial=1s, multiplier=2.0, jitter=0.2.
- `HANDLED`, `retry_count=0`, no rows.

**Policy check**

In the DEBUG log:

```
Handler ... failed on attempt 1/3 ... retrying in ...
Handler ... failed on attempt 2/3 ... retrying in ...
```

The policy name in `FailureAck` is `retry-demo-method`.

---

### RT-L-05. Type-level policy

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=type&message=type'
```

**Expectation**

- 3 calls.
- Effective policy: `retry-demo-type`, total=4, local=2, initial=500ms, multiplier=2.0, jitter=0.1.
- `HANDLED`, `retry_count=0`.

---

### RT-L-06. Custom policy with config override

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=custom&message=custom'
```

**Expectation**

- 3 calls.
- Effective policy: `custom-order-policy`, total=5, local=2, initial=500ms, multiplier=1.5, jitter=0.
- Pauses: 500ms and 750ms.
- `HANDLED`, `retry_count=0`.

If the effective policy remains the annotation value (1s, 2.0, 0.2), the config override was not applied — FAIL.

---

## 4. Detailed P1 procedures

### RT-L-07. Handoff when `local < total` (default)

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=3&policy=type&message=type-handoff'
```

Type: total=4, local=2.

**Expectation**

- 3 calls (attempts 1 and 2 local; attempt 3 — handoff).
- `FailureAck`: `retryable=true`, `retryKind=PROCESSING`, `attempt=3`.
- Processing disabled → `FAILED`, `event_retry` empty.
- In the log: `handing off to durable retry after ...`, then `Processing retries are disabled; retry request ... ignored`.

---

### RT-L-08. Full local-only budget

Run with override:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.processing-retry.policies.custom-order-policy.total-retries=5 \
  --event-flow.dispatcher.processing-retry.policies.custom-order-policy.local-max-retries=5 \
  --event-flow.dispatcher.processing-retry.policies.custom-order-policy.initial-delay=10ms \
  --event-flow.dispatcher.processing-retry.policies.custom-order-policy.jitter=0
```

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=6&policy=custom&message=local-full'
```

**Expectation**

- 6 calls (`failures=6` — all attempts within the budget fail).
- 5th call: `hasMoreAttempts(5)=true`, local allowed → retry.
- 6th: `hasMoreAttempts(6)=false` → permanent → `FAILED`.
- `event_retry` is empty.

Note: `failures=5` would succeed on the 6th attempt (`HANDLED`), so `failures=6` is used to check budget exhaustion.

---

### RT-L-09. Absolute local cap

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.processing-retry.total-retries=10 \
  --event-flow.dispatcher.processing-retry.local-max-retries=10 \
  --event-flow.dispatcher.processing-retry.local-retry-cap=2 \
  --event-flow.dispatcher.processing-retry.initial-delay=10ms
```

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=-1&policy=default'
```

**Expectation**

- 2 calls.
- After the 2nd: `attempt < localRetryCap` false → handoff `retryable=true`.
- Processing disabled → `FAILED`.

---

### RT-L-10. `noRetryOn`

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.processing-retry.no-retry-on[0]=java.lang.IllegalStateException
```

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=default'
```

**Expectation**

- 1 call.
- `FailureKind=PERMANENT`, `retryable=false`.
- `FAILED`, `event_retry` is empty.
- Log: `failed permanently`.

---

### RT-L-11. `retryOn` does not match

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.processing-retry.retry-on[0]=java.lang.IllegalArgumentException
```

`failures=2` → 1 call, `FAILED`, `retryable=false`.

---

### RT-L-12. `retryOn` matches

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.processing-retry.retry-on[0]=java.lang.IllegalStateException
```

`failures=2` → 3 calls, `HANDLED`.

---

### RT-L-13. Backoff without jitter

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.processing-retry.jitter=0.0
```

`failures=-1` default.

**Expectation**

- attempts: 0s, +1s, +2s, +4s (relative to the previous one).
- 4 calls, `FAILED`.

Check via logs:

```bash
grep 'failed on attempt' "$LOG"
```

Tolerance: ±200ms on each interval.

---

### RT-L-14. Backoff with jitter

Default jitter=0.2.

**Expectation**

- Intervals: `[0.8,1.0]s`, `[1.6,2.0]s`, `[3.2,4.0]s`.
- 4 calls.

If the intervals are outside the range — FAIL.

---

### RT-L-17. Non-blocking retry

During `failures=2`, run:

```bash
jstack <pid> > /tmp/local-retry-jstack.txt
grep -n 'RetryDelayScheduler\|Thread.sleep\|delayedExecutor' /tmp/local-retry-jstack.txt
```

**Expectation**

- the handler thread is not in `Thread.sleep`.
- The delay is performed by the scheduler, not by blocking the worker.
- The `RetryDelayScheduler` thread (or an equivalent) is present.

---

### RT-L-15. Partial success and SuccessAck

`failures=2&policy=default`.

**Expectation**

Local retries are internal to `UnifiedEventDispatcher`; only the final result is acknowledged.

- `SuccessAck` appears only after `invocation=3 succeeded`;
- no `SuccessAck` is published after attempt 1 or 2;
- successful listeners do not mask the failure;
- result `HANDLED` after 3 calls.

Duplicates `LIF-02` at the dispatcher level. If `SuccessAck` is present before `invocation=3 succeeded` — FAIL.

---

### RT-L-18. Policy with `total=0`

Run with:

```bash
--event-flow.dispatcher.processing-retry.total-retries=0
--event-flow.dispatcher.processing-retry.local-max-retries=0
```

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default'
```

**Expectation**

- `HANDLED` on the first call;
- retry is not triggered;
- `event_retry` is empty.

For `failures=1`: attempt 1 fails, `hasMoreAttempts(1)=false` → `FAILED`, no retry.

---

## 5. Scenarios with fixtures

### RT-L-16. Repeated successful handler

**Problem:** the current 4 listeners for a non-matching `retryMode` have no observable side effects. It cannot be proven that the successful listener was not executed again.

**Fixture needed:**

```java
@Component
class CountingRetryListener {
    Map<UUID, AtomicInteger> calls;
    @EventListener
    void on(RetryDemoEvent e) { calls.computeIfAbsent(...).incrementAndGet(); }
}
```

**Expectation:** for `failures=2` the successful listener is called once, the failing one — 3 times.

Until the fixture exists — `BLOCKED (fixture)`.

---

## 6. PASS criteria

- [ ] All P0 scenarios `PASS`.
- [ ] Each P0 has an SQL snapshot and a log fragment.
- [ ] No `event_retry` in the default profile.
- [ ] `FAILED` is not confused with `DEAD`.
- [ ] Backoff matches the formulas from `02-test-model.md`.
- [ ] No stuck threads/futures.
