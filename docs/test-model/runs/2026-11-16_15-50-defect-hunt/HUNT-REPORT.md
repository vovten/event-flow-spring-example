# Defect hunt: new functionality of event-flow 1.3.1

**Date:** 2026-11-16, 15:50–15:56 (UTC+06)
**Library:** `event-flow` 1.3.1 (`bugfix/fix-defects` + fixes DEF-01/02/04/05/06)
**Application:** `event-flow-spring-example` 0.0.1
**Profiles:** `default`, `durable`
**Method:** exploratory/E2E checks beyond the test model, ack injection via Kafka, SQL fixtures, negative configuration checks, `jcmd GC.class_histogram`.

---

## 0. Status of fixes

| ID | Status | Commit |
|---|---|---|
| HUNT-01 | FIXED | `8c703ac` (library); controller 409 — in the working tree of example-app |
| HUNT-02 | FIXED | `9838a5b` |
| HUNT-03 | FIXED | `9838a5b` |
| HUNT-04 | FIXED | `8c703ac` |
| HUNT-05 | FIXED | `7b49328` |
| HUNT-06 | FIXED | `d9c2c15` |
| HUNT-07 | FIXED | `ee60492` |
| HUNT-08 | FIXED | `c87d41a` |
| HUNT-09 | CLOSED (ACCEPTED RISK) | option A: blank metadata is allowed, the contract is documented |

Checks after the fixes: `event-flow` — core 923 + spring 192; example-app —
`RetryDemoFailureTrackerTest`; E2E confirmations in `results/`.

---

## 1. Found defects

### HUNT-01 (P1). Manual retry for an unknown event returns 200

| Field | Value |
|---|---|
| Scenario | `POST /api/retry-tests/{unknown}/retry` in `durable` |
| Expectation | `409 Manual retry failed: ...` (APP-18) |
| Actual | HTTP 200, `{"message":"Event scheduled for manual retry"}`; the event and retry row are absent |
| Cause | `JdbcLifecycleRepository.markForRetry` returns `void`; when `transitionStatus(...) == false` it simply exits, and the controller cannot distinguish an unknown event |
| Impact | The client receives a false success; the operator thinks the retry has been scheduled |
| Recommendation | Add `boolean tryMarkForRetry(...)` (by analogy with `tryOnHandled`) and return 409 if the transition was not applied |
| Evidence | `results/unknown-manual-retry.json` |

---

### HUNT-02 (P2). Unknown `AcceptedAck`/`NoHandlerAck`/`FailureAck` are logged as processed

| Field | Value |
|---|---|
| Scenario | Injection of acks with a non-existent `originalEventId` into `test2` |
| Expectation | INFO/DEBUG "unknown event", without false transitions |
| Actual | `AcceptedAck` → `accepted on delivery attempt 1`; `NoHandlerAck` → `dead-lettered: no handler resolved`; `FailureAck` → `dead-lettered after 1 processing attempt(s)` |
| SQL fact | `Rejected status transition ... current status is not in [...]`; there is no row in `event_store` |
| Cause | `AckHandler` logs the result for `AcceptedAck`/`NoHandlerAck`/`FailureAck` unconditionally; `LifecycleRepository` methods return `void` |
| Impact | False "successful" entries in the logs, misleading during incidents; log-based metrics/alerts can lie |
| Recommendation | Extend the `try*` approach of DEF-04 to `onAccepted`/`onNoHandler`/`onProcessingFailed` |
| Evidence | `results/unknown-acks.txt` |

---

### HUNT-03 (P3). A duplicate `SuccessAck` for a HANDLED event is logged as "unknown event"

| Field | Value |
|---|---|
| Scenario | The event is already `HANDLED`, a `SuccessAck(attempt=1)` is sent again |
| Expectation | "late/stale/terminal ack ignored" |
| Actual | `INFO Ignoring ack for unknown event: <id>` |
| Cause | `tryOnHandled` returns `false` both for a missing event and for a terminal status; `AckHandler` uses a single wording |
| Impact | P3: incorrect diagnostics (the event is known but already terminal) |
| Recommendation | Distinguish `unknown` from `no applicable transition`; log `late/terminal ack ignored` |
| Evidence | `results/duplicate-ack.txt` |

---

### HUNT-04 (P2). Manual retry is not idempotent under concurrent calls

| Field | Value |
|---|---|
| Scenario | 10 parallel `POST /retry` for a single `FAILED` event |
| Actual | all 10 → HTTP 200; `retry_count` 0 → 10; one retry row (`attempt=1 PENDING`) |
| Expectation | idempotency or 409/409 on a repeated call from `NEW` |
| Impact | inflation of `retry_count`, distortion of metrics/cleanup; extra scheduler wake-ups are possible |
| Cause | `markForRetry` allows the `NEW → NEW` transition (`MANUAL_RETRY_SOURCES` — all statuses) and increments `retry_count` every time |
| Recommendation | allow manual retry only from terminal/`FAILED` statuses or add an optimistic lock/condition; a repeated call from `NEW` — 409 |
| Evidence | `results/parallel-manual.txt`, `results/manual-failed-twice.txt` |

---

### HUNT-05 (P2). Cleanup: no validation of `max-age` and `dead-letter-max-age`

| Field | Value |
|---|---|
| Scenario A | `cleanup.enabled=true`, `max-age=0s` |
| Actual A | the application starts; `HANDLED` (1h) is deleted in the very first cycle, only `FAILED` remains |
| Scenario B | `max-age=24h`, `dead-letter-max-age=1h` |
| Actual B | the application starts without an error, although the `EventFlowProperties` contract requires `deadLetterMaxAge > maxAge` |
| Impact | risk of accidental deletion of terminal events; violation of the retention contract |
| Recommendation | fail-fast: `maxAge > 0`, `deadLetterMaxAge > maxAge`, `interval > 0` when `cleanup.enabled=true` |
| Evidence | `results/cleanup-zero.txt`, `results/cleanup-invalid.txt` |

---

### HUNT-06 (P2). `max-delay < initial-delay` is accepted without fail-fast

| Field | Value |
|---|---|
| Scenario | `initial-delay=5s`, `max-delay=1s` |
| Actual | the application starts; backoff is silently clamped to `max-delay` |
| Expectation | fail-fast (CFG-05) |
| Impact | the configuration does not match the declared one; the delays are not what the operator expects |
| Recommendation | validate `maxDelay >= initialDelay` in `RetryPolicy` |
| Evidence | `results/config-validation.txt` |

Note: `processing.max-attempts=0` is also accepted and leads to an
immediate `DEAD/HANDLER_FAILED` on the first error (`results/processing-max-0-behavior.txt`).
This can be considered "no retries", but it is worth explicitly documenting or validating.

---

### HUNT-07 (P2). `RetryDemoFailureTracker` retains an entry for every always-failing `testId`

| Field | Value |
|---|---|
| Scenario | 200 `failures=-1` events with unique `testId` |
| Actual | `AtomicInteger` in heap: 731 → 1052 (+321); entries are not removed, since `attemptsByTestId.remove` is called only on success |
| Impact | unbounded memory growth under a stream of poison/always-failing events |
| Recommendation | remove/evict the entry on terminal `FAILED/DEAD`, use a bounded cache/TTL |
| Evidence | `results/tracker-leak.txt`, `RetryDemoFailureTracker` code |

---

### HUNT-08 (P3). MSSQL: 13 WARN "Failed to add comment" during schema initialization

| Field | Value |
|---|---|
| Scenario | startup on MSSQL, `auto-init-schema=true` |
| Actual | 13 WARN `SchemaInitializer : Failed to add comment (not supported by this database): Incorrect syntax near the keyword 'ON'` |
| Impact | log noise; analogous to F-0013 for MySQL |
| Recommendation | do not execute `COMMENT ON` for MSSQL or log at DEBUG |
| Evidence | `results/mssql-comment-warnings.txt` |

---

### HUNT-09 (P3, ACCEPTED RISK). An empty/whitespace metadata value is accepted

| Field | Value |
|---|---|
| Scenario | `scenario=default`, `product=""` and `product=" "` |
| Actual | HTTP 200, the event is saved; metadata `product-id` is empty/whitespace |
| Contract | `null` is forbidden; empty and whitespace values are **allowed** |
| Decision | option A: do not change the library behavior; document it in the `EventBuilder` Javadoc, `SER-02` and `API-13`. Strict validation of a business field is the application's responsibility |
| Status | CLOSED (ACCEPTED RISK) |
| Evidence | `EventBuilder.java` Javadoc, `scenarios/16-serialization-api.md` SER-02, `scenarios/19-orders-api.md` API-13 |

---

## 2. What was checked and works correctly

| Check | Result |
|---|---|
| Stale `SuccessAck` (`attempt 1 < 2`) | ignored, log `Ignoring stale PROCESSING ack` |
| Foreign service ack | `TRACE Skipping ack for foreign service`, status/row unchanged |
| `AcceptedAck` from `FAILED` | status remains `FAILED`, DELIVERY row is deleted |
| Late `AcceptedAck` for `HANDLED` | status remains `HANDLED`, DELIVERY row is deleted |
| Schema-qualified table names (`public.event_store_sq`) | tables are created, lifecycle `HANDLED` |
| Dispatcher Kafka down at startup | the application starts, internal events are processed |
| Immediate persistence after the order API | 30/30 requests: the row is already in the DB by the time of the check |
| Manual retry from `HANDLED` | 200, `NEW`, retry row attempt=1 (`markForRetry` contract) |
| `processing.max-attempts=0` | startup allowed, first error → `DEAD` |

---

## 3. Fix priority

1. **HUNT-01** — false 200 on unknown manual retry.
2. **HUNT-02** — false "processed" logs for unknown acks.
3. **HUNT-04** — non-idempotent manual retry.
4. **HUNT-05** — cleanup validation/data-loss risk.
5. **HUNT-06** — policy validation.
6. **HUNT-07** — memory leak tracker.
7. **HUNT-03, HUNT-08** — P3 observability; **HUNT-09** — accepted contract (blank allowed).

---

## 4. Artifacts

```
docs/test-model/runs/2026-11-16_15-50-defect-hunt/
├── HUNT-REPORT.md
├── logs/
│   ├── app-durable-hunt.log
│   ├── ack-semantics-hunt.log
│   ├── cleanup-zero.log
│   ├── cleanup-invalid.log
│   ├── config-*.log
│   ├── processing-max-0-behavior.log
│   ├── tracker-leak3.log
│   └── kafka-down-dispatcher.log
└── results/
    ├── unknown-manual-retry.json
    ├── unknown-acks.txt
    ├── duplicate-ack.txt
    ├── stale-ack.txt
    ├── manual-handled.txt
    ├── manual-failed-twice.txt
    ├── parallel-manual.txt
    ├── cleanup-zero.txt
    ├── cleanup-invalid.txt
    ├── config-validation.txt
    ├── processing-max-0-behavior.txt
    ├── tracker-leak.txt
    ├── mssql-comment-warnings.txt
    ├── accepted-semantics2.txt
    └── foreign-service.txt
```

The application is stopped. No destructive operations were performed on the main DB;
the cleanup tests were run on the isolated `eventflow_cleanup`.
