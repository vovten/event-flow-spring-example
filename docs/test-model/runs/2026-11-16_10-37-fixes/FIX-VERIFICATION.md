# Verification of fixes DEF-01, DEF-02, DEF-04, DEF-05, DEF-06 and model correction

**Date:** 2026-11-16, 10:37–10:52 (UTC+06)
**Library:** `event-flow` 1.3.1, branch `bugfix/fix-defects`
**Application:** `event-flow-spring-example` 0.0.1
**Original report:** `../2026-11-16_09-39-53/REPORT.md`
**Status of changes:** committed in `event-flow`

Commits:

| Commit | Fix |
|---|---|
| `a41d7d6` | DEF-02: terminal `FailureAck` → `FAILED` without durable retries |
| `40fd955` | DEF-01: deferred publication outside the transactional thread |
| `b1c42a4` | DEF-04: unknown `SuccessAck` → INFO ignore |
| `fc10a70` | DEF-05: cleanup of terminal events with DEAD retry rows |
| `9c2dfe0` | DEF-06: attempt logs at DEBUG |

---

## 1. What was fixed

### DEF-02 (P0). Terminal `FailureAck` in the default profile yields `FAILED`, not `DEAD`

**File:** `event-flow-spring/.../autoconfig/config/LifecycleConfiguration.java`

When durable retries are disabled, `AckHandler` was created in legacy mode
(`new AckHandler(eventStore, service)`). For `FailureAck(retryable=false)` this
mode selects `DEAD`, bypassing `LifecycleRepository.onProcessingDisabled()`.

Fix: when there is no durable `LifecycleRepository`/`EventRetryStore`, a
retry-aware `AckHandler` is created with an **in-memory** retry context
(`InMemoryEventRetryStore` + `InMemoryLifecycleRepository`). This preserves the
"processing retry disabled" → `FAILED` contract, does not create durable rows,
and does not require the `event_retry` table.

### DEF-01 (P0). `MANAGED` events from a `@Transactional` controller remain `NEW`

**File:** `event-flow-spring/.../publisher/TransactionalEventPublisher.java`

`afterCommit()` performed publication on the thread of the completing transaction.
`JdbcEventStore` via `TransactionAwareDataSourceProxy` reused the already completed
transactional connection, so the INSERT was not visible to the consumer/`AckHandler`
until `afterCompletion`. Hence `Ignoring ack for unknown event` and the eternal `NEW`.

Fix: deferred publication is performed on a separate daemon executor
(`event-flow-transactional-publisher-*`). The thread has no transaction context,
so the write to `event_store` goes through an independent auto-commit connection
and becomes visible before the event delivery and ack processing.

### Changed tests

| File | Change |
|---|---|
| `LifecycleConfigurationTest` | new test: terminal `FailureAck` with disabled retries → `FAILED`, `EventRetryStore` is not created |
| `PublisherIntegrationTest` | expect the deferred future to complete after `afterCommit()` |
| `TransactionalEventPublisherTest` | expect async completion of the future on a synchronous throw |

---

## 2. Library tests

```bash
cd /home/vovten/Projects/event-flow
mvn test
```

Result: **BUILD SUCCESS**

| Module | Tests |
|---|---|
| `event-flow-core` | **918**, Failures: 0, Errors: 0, Skipped: 2 |
| `event-flow-spring` | **192**, Failures: 0, Errors: 0, Skipped: 0 |

Key checks:

- `AckHandlerTest` — the legacy contract `FailureAck(retryable=false) → DEAD` is preserved.
- `LifecycleConfigurationTest` — in a Spring context with disabled retries → `FAILED`.
- `PublisherIntegrationTest` — deferred publication completes after commit.
- `TransactionalEventPublisherTest` — the future does not hang on a synchronous throw.
- `LifecycleDataSourceReuseTest` — afterCommit does not request a second connection.

---

## 3. E2E verification on the application

### 3.1. Default profile

| Scenario | Before the fix | After the fix | Status |
|---|---|---|---|
| `RT-L-03` (`failures=-1`) | `DEAD`, rows=0 | `FAILED`, rows=0 | PASS |
| `RT-L-10` (`noRetryOn`) | `DEAD`, 1 invocation | `FAILED`, 1 invocation | PASS |
| `RT-L-11` (`retryOn` mismatch) | `DEAD`, 1 invocation | `FAILED`, 1 invocation | PASS |
| `RT-L-13` (jitter=0) | `DEAD`, 1s/2s/4s | `FAILED`, 1s/2s/4s | PASS |
| `RT-L-18b` (`total=0`, `failures=1`) | `DEAD` | `FAILED` | PASS |
| `API-07` (`internal`) | `N` | `H` | PASS |
| `API-08` (`internal-prepare`) | `N` | `H` | PASS |
| `API-21` (dispatcher off, capacity=1) | 1×`N` + 2×`F` | 1×`P` + 2×`F` | PASS |
| `OBS-11` (100 burst) | 1 ERROR `Event not found` | 0 such ERRORs | PASS |

Default smoke after the fixes:

```text
failures  policy   status   retry_rows
0         default  HANDLED  0
2         default  HANDLED  0
-1        default  FAILED   0
2         method   HANDLED  0
2         type     HANDLED  0
3         type     FAILED   0
2         custom   HANDLED  0
-1        custom   FAILED   0
```

### 3.2. Durable profile

| Scenario | Before the fix | After the fix | Status |
|---|---|---|---|
| `RT-DEL-05` (`require-accepted-ack=false`) | `N`, 0 delivery rows | `A`, 0 delivery rows | PASS |
| `API-07` (`internal`) | `N` | `H` | PASS |
| `RT-D-01` (`failures=2`) | `H`, retry_count=2, rows=0 | `H`, retry_count=2, rows=0 | PASS |

Log of `RT-DEL-05`:

```text
Event ... treated as ACCEPTED after successful publish
```

### 3.3. Additional fixes DEF-04/05/06

| Scenario | Before the fix | After the fix | Status |
|---|---|---|---|
| `LIF-07` unknown `SuccessAck` | `DEBUG Event … handled on PROCESSING attempt 1` | `INFO Ignoring ack for unknown event: <id>` | PASS |
| `RT-D-16` HANDLED + DEAD retry row | HANDLED remained forever | event and retry row deleted | PASS |
| `RT-D-16` HANDLED + PENDING retry row | preserved | preserved | PASS |
| `OBS-13` INFO logs | `WARN … failed on attempt` | attempt logs only at `DEBUG` | PASS |
| `RT-D-01` regression | `H`, retry_count=2 | `H`, retry_count=2, rows=0 | PASS |

Cleanup after the fix (`eventflow_cleanup`):

```text
remaining=[3,5,6] orphans=0 retryRows=1
```

where `3` — DEAD 10d (kept), `5` — FAILED (kept),
`6` — HANDLED with a PENDING retry row (kept). HANDLED with a DEAD row
was deleted.

### 3.4. Correction of model oracles (option 1)

The contract was adopted: **`PERSISTED` = `UNDEFINED`, not `HANDLED`**.
A listener may execute, but lifecycle acks are not published for `PERSISTED`.

Updated documents:

| File | What was changed |
|---|---|
| `02-test-model.md` | added §1.5: `PERSISTED` → `UNDEFINED` |
| `19-orders-api.md` | `API-01..04/06/09` → `UNDEFINED`; `API-07/08` remain `HANDLED` |
| `16-serialization-api.md` | `SER-07/13` → `UNDEFINED`; `SER-14` → `BLOCKED (payload NOT NULL)` |
| `18-observability-regression.md` | `OBS-15` statuses brought in line with `PERSISTED`/`MANAGED` |
| `20-app-components.md` | `APP-11` → `UNDEFINED` |
| `04-traceability.md` | correction for all `PERSISTED` events |
| `00-plan.md`, `03-environment.md`, `05-execution-report-template.md` | smoke/examples updated |

Oracle errors `M-01..M-11` were fixed:

- `RT-L-08` → `failures=6` (exhaustion), `RT-D-04b` → `failures=6`, `RT-D-05` → `failures=4`;
- `RT-D-10`/`STO-09`: manual retry increases `retry_count` (INV-10);
- `CFG-06` → `channels[1]` (Kafka), `LIF-10` → `connection-timeout=250`;
- `SER-14` → `BLOCKED (payload NOT NULL)`;
- CLI list-overrides → additional YAML;
- MSSQL URL → `databaseName=eventflow`;
- `CFG-12` → effective `PT24H` from `application.yaml`.

Regression on orders after the correction:

| scenario | HTTP | event_store | listener |
|---|---|---|---|
| `default` | 200 | `U` | executed |
| `null-id` | 200 | `U` | executed |
| `raw-external` | 200 | `U` | executed |
| `domain` | 200 | `U` | executed |
| `domain-legacy` | 200 | `U` | no listener (expected) |
| `broadcast` | 200 | `U` | executed |
| `internal` | 200 | `H` | executed |
| `internal-prepare` | 200 | `H` | executed |
| `envelope-domain` | 200 | `U` | executed |

Evidence: `results/model-regression.tsv`, `logs/model-regression.log`.

---

## 4. What remains

Only **DEF-01** and **DEF-02** were fixed. The other items of the original report
are not part of this patch:

| ID | Status | Comment |
|---|---|---|
| DEF-03 | CLOSED (model correction) | `PERSISTED` = `UNDEFINED`; API/SER/OBS oracles updated |
| DEF-04 | CLOSED (`b1c42a4`) | unknown ack → INFO ignore |
| DEF-05 | CLOSED (`fc10a70`) | cleanup deletes terminal + DEAD retry rows |
| DEF-06 | CLOSED (`9c2dfe0`) | attempt logs at DEBUG |
| DEF-07 | CLOSED together with DEF-01 | the separate `Event not found` is not reproduced |
| M-01..M-11 | CLOSED | oracles/URLs/model limitations updated |

---

## 5. Artifacts

- `logs/app-default-fixed.log` — default, DEF-02 + API-07/08 + OBS-11.
- `logs/rt-l-10-fixed.log`, `rt-l-11-fixed.log`, `rt-l-13-fixed.log`, `rt-l-18-fixed.log`.
- `logs/api21-fixed.log` — dispatcher off + capacity=1.
- `logs/rt-del-05-fixed.log` — `require-accepted-ack=false`.
- `logs/app-durable-fixed.log` — durable API-07 + RT-D-01.
- `logs/app-default-smoke.log` — final default smoke.
- `logs/def04-durable.log` — unknown ack.
- `logs/def05-cleanup.log` — cleanup terminal + DEAD retry row.
- `logs/def06-default.log` — INFO level without attempt logs.
- `results/def04.txt`, `results/def05.txt`, `results/def06.txt`.
- `/tmp/opencode/ef-fix-test2.log`, `/tmp/opencode/ef-fix234-test.log` — `mvn test`.
- `/tmp/opencode/ef-fix234-install.log`, `ef-fix234-package.log` — rebuild.

---

## 6. Conclusion

- **DEF-01:** fixed, E2E confirmed (`40fd955`).
- **DEF-02:** fixed, E2E confirmed (`a41d7d6`).
- **DEF-04:** fixed, E2E confirmed (`b1c42a4`).
- **DEF-05:** fixed, E2E confirmed (`fc10a70`).
- **DEF-06:** fixed, E2E confirmed (`9c2dfe0`).
- **DEF-03:** closed by model correction (`PERSISTED` = `UNDEFINED`).
- **M-01..M-11:** closed by updating oracles and limitations.
- No regressions in default/durable retry were found.

Current P0 status after the fixes and model correction:

| Total | PASS | FAIL | BLOCKED |
|---:|---:|---:|---:|
| 56 | 54 | 0 | 2 |

`BLOCKED`: `RT-DEL-04` (no ack loss fixture), `KAF-02` (no slow listener).
Final verdict for the current model: **PASS WITH RISKS** (P0 FAIL = 0).

The library code is committed in `event-flow`, no push was performed. The model documents
are in the working tree of `event-flow-spring-example` and are not committed.
