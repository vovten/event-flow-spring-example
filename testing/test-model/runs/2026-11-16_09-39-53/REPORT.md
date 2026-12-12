# Report on execution of the event-flow 1.3.1 test model

**Run date:** 2026-11-16, 09:39–10:18 (UTC+06)
**Operator:** automated agent (opencode)
**Library under test:** `event-flow` 1.3.1, branch `bugfix/fix-defects`, commit `1e1eb58d3e37b254cffeffcf4d96b762db3d3d7f`
**Test application:** `event-flow-spring-example` 0.0.1, branch `main`, commit `bec7edfd8c40c44befa36a4e73b9209c2aa6ecd1` (+ uncommitted test fixtures)
**Java:** OpenJDK 21.0.13
**Maven:** 3.8.7
**OS:** Linux
**DBMS:** PostgreSQL 16, MySQL 9.x, MSSQL 2019
**Kafka:** `localhost:9092`, topic `test2` (3 partitions)
**Artifact:** `target/event-flow-spring-example-0.0.1.jar`
**SHA-256 jar:** `d2589f749a2288d2a6c8600cc3a7bce79b0f959bbda8065b5ff4b07397844372`

---

## 1. Verdict

| Category | Total | PASS | FAIL | BLOCKED | N/A | NOT RUN |
|---|---:|---:|---:|---:|---:|---:|
| P0 | 56 | 45 | 9 | 2 | 0 | 0 |
| P1–P2 | 127 | 88 | 13 | 22 | 3 | 1 |
| **Total** | **183** | **133** | **22** | **24** | **3** | **1** |

**Final verdict: `FAIL`.**

Reason: 9 P0 scenarios are in `FAIL` status. Some of them are real implementation defects, some are contradictions inside the test model (see §4 and §7). The model formally prohibits `PASS` when any P0 is `FAIL`, so the verdict is `FAIL`, even if some of the discrepancies are explained by oracle errors.

Key conclusions:

1. **Durable processing retry works** for `RetryDemoEvent`: budgets, local→durable handoff, `DEAD/HANDLER_FAILED`, `PAYLOAD_UNREADABLE`, manual retry, restart durability — confirmed.
2. **Durable delivery retry works**: `PUBLISH_FAILED`, watchdog `ACK_TIMEOUT`, `CAP_EXCEEDED`, corrupt DELIVERY payload, deferral to processing — confirmed.
3. **A P0 defect was found**: `MANAGED` events published from the `@Transactional` `OrderController` remain in `NEW` status; acks are processed before the row is visible (`Ignoring ack for unknown event`) and are lost. This breaks `API-07`, `API-08`, `API-21`, `RT-DEL-05`.
4. **A P0 defect in the default profile was found**: a terminal `FailureAck` (`retryable=false`) with processing retry disabled moves the event to `DEAD` instead of `FAILED`, and does so **without an `event_retry` row** — a violation of `INV-04`.
5. **PERSISTED events** (`External`, `Domain`, `Broadcast`, `EnvelopeDomain`) do not receive lifecycle acks and remain `UNDEFINED`. This matches `02-test-model.md` §4.1 but contradicts `API-01..09`, `SER-07`, `SER-13`, `OBS-15`. Recorded as a model/contract contradiction.
6. All 100 burst `RetryDemoEvent` events were processed (`HANDLED`), but during the burst an unexpected `ERROR ... Event not found` appeared while the row existed — a transaction visibility race (`OBS-11`).

---

## 2. Build and environment

### 2.1. Commands

```bash
cd /home/vovten/Projects/event-flow && mvn -DskipTests install
cd /home/vovten/Projects/event-flow-spring-example && mvn clean package -DskipTests
```

Both builds succeeded. Logs: `build/mvn-install.log`, `build/mvn-package.log`.

### 2.2. Library freshness in the fat-jar

| Check | Result |
|---|---|
| `mvn install` of the library | SUCCESS |
| `mvn clean package` of the application | SUCCESS |
| `event-flow-core` in fat-jar = `~/.m2` | SHA-256 matched: `69f23abd…` |
| `event-flow-spring` in fat-jar = `~/.m2` | SHA-256 matched: `ef60cbad…` |
| Application starts | Yes, `Tomcat started on port 8080` |
| `/actuator/health` | N/A: actuator is not wired in `pom.xml` |

Evidence: `build/nested-sha256.txt`, `build/jar.sha256`.

### 2.3. Containers

| Container | Status | Port |
|---|---|---|
| `my-postgres` | Up | 5432 |
| `mysql-db` | Up | 3306 |
| `ms-sql-server` | Up | 1433 |
| `broker` (Kafka) | Up | 9092 |
| `rabbitmq-test` | Up (not used) | 5672/15672 |

Evidence: `build/containers.txt`, `build/kafka-metadata.txt`.

### 2.4. DB baseline

At start: `event_store` = 3056 rows, `event_retry` = 6 rows. Data was **not deleted**; isolation was performed by `event_id`/`testId`. Baseline: `sql/baseline.txt`.

### 2.5. Environment and model limitations

| Limitation | Impact |
|---|---|
| No actuator | `CFG-14`, `OBS-14` → `N/A` |
| No H2 | `STO-04`, `D-7` → `BLOCKED` |
| No Oracle | `STO-11`, `F-0004` → `BLOCKED` |
| CLI override `transports[1]...` is not bound by Spring Boot | additional YAML was used (`/tmp/opencode/*.yaml`); this is a model limitation, not a library one |
| `LIF-10` uses `connection-timeout=200ms` | Hikari requires ≥250ms; repeated with `250` |
| `SER-14` requires `payload=NULL` | `payload` column is `NOT NULL`; scenario `BLOCKED` |
| MSSQL URL without `databaseName` | tables are created in `master`; repeated with `databaseName=eventflow` |
| MySQL `event_store` already exists with an old schema | `event_store_test`/`event_retry_test` were used |
| `RT-D-04b`, `RT-D-05`, `RT-L-08` | model oracles are mathematically incorrect (see §7) |

---

## 3. Summary by area

| Area | Total | PASS | FAIL | BLOCKED | N/A/NOT RUN |
|---|---:|---:|---:|---:|---:|
| Local retry (`RT-L-*`) | 18 | 12 | 5 | 1 | 0 |
| Durable processing (`RT-D-*`) | 17 | 15 | 1 | 1 | 0 |
| Durable delivery (`RT-DEL-*`) | 11 | 7 | 1 | 3 | 0 |
| Lifecycle/acks/store (`LIF-*`) | 18 | 7 | 2 | 9 | 0 |
| Kafka (`KAF-*`) | 11 | 7 | 0 | 4 | 0 |
| Store/dialects (`STO-*`) | 13 | 11 | 0 | 2 | 0 |
| Serialization (`SER-*`) | 14 | 10 | 2 | 1 | 1 |
| Spring config (`CFG-*`) | 21 | 19 | 0 | 1 | 1 |
| Observability (`OBS-*`) | 16 | 11 | 2 | 1 | 2 |
| Orders API (`API-*`) | 22 | 13 | 9 | 0 | 0 |
| App components (`APP-*`) | 22 | 21 | 0 | 1 | 0 |
| **Total** | **183** | **133** | **22** | **24** | **4** |

---

## 4. New defects and significant discrepancies

### DEF-01 (P0). MANAGED internal events remain `NEW` from the `@Transactional` OrderController

| Field | Value |
|---|---|
| Scenarios | `API-07`, `API-08`, `API-21`, `RT-DEL-05`, partially `OBS-11` |
| Expectation | `InternalOrderCreatedEvent` (`MANAGED`) → `HANDLED`; with `require-accepted-ack=false` → `ACCEPTED` |
| Actual | `event_store.status='N'` (NEW) forever; `event_retry` empty |
| Reproduction | `POST /api/orders/createOrder?scenario=internal`, then `select status from event_store …` |
| Log | `logs/app-default.log`, `logs/rt-del-05.log` |
| SQL | `results/sto-06-obs13.log`, `results/rt-del-05.txt` |
| Impact | P0: MANAGED events from a transactional REST controller never reach a terminal status; lifecycle semantics are violated |
| Cause hypothesis | race in `TransactionalEventPublisher.afterCommit` → local queue → ack-handler: the ack reads `event_store` before the commit is visible; the row is then committed after the ack has already been ignored |
| Status | OPEN |

Log fragment:

```text
Saved new event to store: f4850709-... (InternalOrderCreatedEvent)
Published AcceptedAck for event: f4850709-...
Published SuccessAck for event: f4850709-...
Rejected status transition for event f4850709-...: current status is not in [NEW, FAILED]
Ignoring ack for unknown event: f4850709-...
```

At the same time the DB record exists:

```text
 f4850709-... | InternalOrderCreatedEvent | N | my-microservice
```

The same effect for `require-accepted-ack=false`: `RT-DEL-05` produced `status=N`, `delivery_rows=0` instead of `ACCEPTED`.

> Note: `RetryDemoEvent` from the non-transactional `RetryTestController` is processed correctly (`HANDLED`). This confirms the defect is related to the transactional path.

---

### DEF-02 (P0). Terminal `FailureAck` in the default profile yields `DEAD` without a retry row

| Field | Value |
|---|---|
| Scenarios | `RT-L-03`, `RT-L-10`, `RT-L-11`, `RT-L-13`, `RT-L-18b` |
| Expectation | `FAILED`, `event_retry` empty (processing retry disabled) |
| Actual | `DEAD`, `event_retry` empty → violation of `INV-04` ("DEAD has a DEAD row in at least one domain") |
| Cause (hypothesis) | the default profile uses a non-retry-aware `AckHandler`; for `FailureAck(retryable=false)` it selects `DEAD`, bypassing `LifecycleRepository.onProcessingDisabled()` |
| Impact | P0: confusion of `FAILED` and `DEAD`; `DEAD` without a diagnostic retry row |
| Status | OPEN |

Evidence:

- `RT-L-03`: 4 invocations, `status=DEAD`, rows=0.
- `RT-L-10` (`noRetryOn`): 1 invocation, `status=DEAD`.
- `RT-L-11` (`retryOn` mismatch): 1 invocation, `status=DEAD`.
- `RT-L-13` (`jitter=0`): intervals `1.0,2.0,4.0` are correct, but `status=DEAD`.
- `RT-L-18b` (`total=0`, `failures=1`): `status=DEAD`.
- Log: `AckHandler : Event ... status updated to DEAD`.

Files: `results/phase1.log`, `results/phase1-configs.tsv`, `logs/rt-l-03` (in `logs/app-default.log`).

---

### DEF-03 (P0/P1). PERSISTED events with working listeners do not transition to `HANDLED`

| Field | Value |
|---|---|
| Scenarios | `API-01..04`, `API-06`, `API-09`, `SER-07`, `SER-13`, `OBS-15` |
| Model expectation | `HANDLED` |
| Actual | `U` (`UNDEFINED`), while the listeners do execute |
| Cause | the `PERSISTED` contract: `shouldSkipLifecycleAck` does not publish acks; `02-test-model.md` §4.1 confirms this, while `API-*`/`SER-*` expect `HANDLED` |
| Classification | contradiction between the test model and the contract; not necessarily a library defect |
| Status | OPEN (requires a decision: fix the model or the lifecycle contract) |

Contract confirmation: unit-check `APP-05`, `APP-07`, `APP-08`, `APP-09` — all these types are `PERSISTED`. Listener logs are present:

```text
DomainOrderEvent with ID=... processed
ExternalOrderCreatedEvent with ID=... processed
BroadCastOrderCreatedEvent with ID=... processed
Envelope DomainOrderEvent with ID=... processed
```

SQL statuses: `U` for all PERSISTED events (`results/phase1.log`, `logs/app-default.log`).

---

### DEF-04 (P1). Unknown ack is logged as `handled`

| Field | Value |
|---|---|
| Scenario | `LIF-07`, `D-5` |
| Expectation | `INFO AckHandler : Ignoring ack for unknown event: <id>`, without false transitions |
| Actual | `DEBUG … Event aaaaaaaa-… handled on PROCESSING attempt 1 (ExternalOrderCreatedEvent)`; the `Ignoring ack…` line is absent |
| Impact | P1: misleading during diagnostics; an unknown ack is masked as successful processing |
| Status | OPEN |

Evidence: `results/lif-07.txt`.

---

### DEF-05 (P2). Cleanup does not delete a `HANDLED` event that still has a retry row

| Field | Value |
|---|---|
| Scenarios | `RT-D-16`, `LIF-13` |
| Expectation | a HANDLED event older than `max-age` is deleted together with its retry rows |
| Actual | a 2h HANDLED event with a `PROCESSING/DEAD` row remained; only U, D-40d were deleted; D-10d and F were kept, orphans=0 |
| Cause | `EventCleanupScheduler.deleteTerminalSkippingRetries()` skips terminal events when any retry row exists; dead-letter cleanup handles only `status=DEAD` |
| Impact | P2: leak of terminal events with an "orphaned" DEAD row |
| Status | OPEN |

Evidence: `results/phase3-durable-configs.tsv` (row `RT-D-16 | remaining=[1,3,5] orphans=0`), `logs/rt-d-16.log`.

---

### DEF-06 (P2). `INFO` level contains step-by-step attempt logs at `WARN`

| Field | Value |
|---|---|
| Scenario | `OBS-13` |
| Expectation | INFO without step-by-step attempt logs |
| Actual | `WARN … Handler RetryDemoListener failed on attempt 1/3 … retrying in 837ms` with `logging.level=INFO` |
| Impact | P2: log noise, contradicts the OBS-13 criterion |
| Status | OPEN (possibly a deliberate decision) |

Evidence: `logs/sto-06-obs13.log`.

---

### DEF-07 (P2). Unexpected `ERROR Event not found` with an existing row

| Field | Value |
|---|---|
| Scenario | `OBS-11` |
| Expectation | 0 ERRORs for 100 successful events |
| Actual | 1 ERROR `NoSuchElementException: Event not found: b2fdf3dc-…`, while the row `b2fdf3dc-…` exists with status `U` |
| Cause (hypothesis) | the same transaction visibility race as DEF-01 |
| Impact | P2/P1: false ERROR, risk of losing a lifecycle update |
| Status | OPEN |

Evidence: `results/obs-11-unexpected.txt`, `results/obs-11-burst.txt`, `logs/app-default.log`.

---

## 5. Results by scenario

Legend: `PASS*` — behavior is correct, but the model oracle is mathematically incorrect; `BLOCKED` — no fixture/environment.

### 5.1. Local retry (`10-retry-local.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| RT-L-01 | P0 | `HANDLED`, 1 invocation | `HANDLED`, retryCount=0, rows=0 | PASS | `results/phase1.log` |
| RT-L-02 | P0 | `HANDLED`, 3 invocations, ~1s+2s | `HANDLED`, 3.04s, rows=0 | PASS | `results/phase1.log` |
| RT-L-03 | P0 | `FAILED`, 4 invocations, rows=0 | `DEAD`, 4 invocations, rows=0 | **FAIL** | DEF-02 |
| RT-L-04 | P0 | method policy, `HANDLED`, 3 | `HANDLED` | PASS | `results/phase1.log` |
| RT-L-05 | P0 | type policy, `HANDLED`, 3 | `HANDLED` | PASS | `results/phase1.log` |
| RT-L-06 | P0 | custom override 500ms/1.5, `HANDLED` | `HANDLED` | PASS | `results/phase1.log` |
| RT-L-07 | P1 | handoff, `FAILED`, 3 | `FAILED`, rows=0 | PASS | `results/phase1.log` |
| RT-L-08 | P1 | 6 invocations, `FAILED` | 6 invocations, `HANDLED` (6th succeeds with `failures=5`) | PASS* | model oracle is incorrect |
| RT-L-09 | P1 | cap=2 → 2 invocations, `FAILED` | 2 invocations, `FAILED` | PASS | `results/phase1-configs.tsv` |
| RT-L-10 | P1 | `noRetryOn` → 1 invocation, `FAILED` | 1 invocation, `DEAD` | **FAIL** | DEF-02 |
| RT-L-11 | P1 | `retryOn` mismatch → 1, `FAILED` | 1 invocation, `DEAD` | **FAIL** | DEF-02 |
| RT-L-12 | P1 | `retryOn` match → 3, `HANDLED` | 3 invocations, `HANDLED` | PASS | `results/phase1-configs.tsv` |
| RT-L-13 | P1 | jitter=0 → 1s/2s/4s, `FAILED` | intervals `1.0,2.0,4.0`; status `DEAD` | **FAIL** | DEF-02 |
| RT-L-14 | P1 | intervals within jitter ranges | 0.92s, 1.80s, 3.31s | PASS | `results/phase1.log` |
| RT-L-15 | P2 | no `SuccessAck` before success | FailureAck only on failures | PASS | `logs/app-default.log` |
| RT-L-16 | P2 | fixture counter | no fixture | BLOCKED | — |
| RT-L-17 | P2 | handler thread not in `Thread.sleep` | sleep only in Tomcat/await; retry via scheduler | PASS | `logs/rt-l-17-jstack.txt` |
| RT-L-18 | P2 | total=0: 0→`H`, 1→`F` | 0→`HANDLED`; 1→`DEAD` | **FAIL** | DEF-02 (`18b`) |

### 5.2. Durable processing (`11-retry-durable.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| RT-D-01 | P0 | `HANDLED`, 3, retryCount=2, rows=0 | everything matched | PASS | `results/phase2-durable.log` |
| RT-D-02 | P0 | `DEAD`, 5, row `DEAD/HANDLER_FAILED/5`, retryCount=4 | everything matched | PASS | `results/phase2-durable.log` |
| RT-D-03 | P0 | type: 4, `HANDLED`, retryCount=1 | matched | PASS | `results/phase2-durable.log` |
| RT-D-04 | P0 | custom: 4, `HANDLED`, retryCount=1 | matched | PASS | `results/phase2-durable.log` |
| RT-D-04b | P1 | `DEAD`, 6, retryCount=3 | 6 invocations, `HANDLED`, retryCount=2 (6th succeeds) | PASS* | model oracle is incorrect |
| RT-D-05 | P1 | `DEAD`, 4, attempt=4 | 4 invocations, `HANDLED`, retryCount=1 (4th succeeds) | PASS* | model oracle is incorrect |
| RT-D-06 | P1 | permanent → `DEAD`, 1, row=1 | matched | PASS | `results/phase3-durable-configs.tsv` |
| RT-D-07 | P1 | max-attempts=2 → `DEAD`, 3, retryCount=2 | matched | PASS | `results/phase3-durable-configs.tsv` |
| RT-D-08 | P1 | row attempt/policy/HANDLER_FAILED | `attempt=1`, `default`, `HANDLER_FAILED` | PASS | `results/phase2-durable.log` |
| RT-D-09 | P0 | corrupt → `DEAD/PAYLOAD_UNREADABLE`, attempt=2 | matched | PASS | `results/phase2-durable.log` |
| RT-D-10 | P1 | manual: `NEW`, row attempt=1 | `NEW`, row attempt=1, retryCount 4→5 | PASS | `results/phase2-durable.log`; see §7 |
| RT-D-11 | P1 | manual corrupt → `DEAD/PAYLOAD_UNREADABLE`, attempt=2 | matched | PASS | `results/phase2-durable.log` |
| RT-D-12 | P2 | expired lease → reschedule/CAP | `PENDING attempt=4 PROCESSING_TIMEOUT`, not `IN_PROGRESS` | PASS | `results/phase2-durable.log` |
| RT-D-13 | P2 | default manual → 409 | 409 + message | PASS | `results/phase4-default-configs.tsv` |
| RT-D-14 | P2 | stale ack | no injection fixture | BLOCKED | — |
| RT-D-15 | P2 | retryCount=2 | 2 | PASS | `results/phase2-durable.log` |
| RT-D-16 | P2 | H/U old deleted, D 10d kept, D 40d deleted, F kept | H 2h with a retry row remained | **FAIL** | DEF-05 |
| RT-D-17 | P1 | restart continues from attempt=2 | attempt 2→3→4, `HANDLED`, retryCount=3 | PASS | `results/rt-d-17.txt` |

### 5.3. Durable delivery (`12-retry-delivery.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| RT-DEL-01 | P0 | queue full → DELIVERY → republish → `HANDLED` | 3 F + DELIVERY; after restart 2 `HANDLED`, rows cleared | PASS | `results/rt-del-phaseA/B-*` |
| RT-DEL-02 | P0 | PERSISTED publish failure → `U`, rows=0 | `U`, 0 rows, no delivery retry | PASS | `results/rt-del-02.txt`, `logs/rt-del-02.log` |
| RT-DEL-03 | P0 | watchdog → `DEAD/CAP_EXCEEDED`, attempt=2 | `D`, row `DELIVERY/2/DEAD/CAP_EXCEEDED` | PASS | `results/rt-del-03.txt` |
| RT-DEL-04 | P0 | watchdog ACCEPTED | no ack loss fixture | BLOCKED | — |
| RT-DEL-05 | P1 | `require-accepted-ack=false` → `ACCEPTED` | `N`, deliveryRows=0 | **FAIL** | DEF-01 |
| RT-DEL-06 | P1 | corrupt DELIVERY → `PAYLOAD_UNREADABLE`, attempt=2 | `D`, row `2/DEAD/PAYLOAD_UNREADABLE` | PASS | `results/rt-del-phaseB-*` |
| RT-DEL-07 | P1 | delivery cap → `DEAD/CAP_EXCEEDED` | `D`, row `2/DEAD/CAP_EXCEEDED` | PASS | `results/rt-del-07.txt` |
| RT-DEL-08 | P2 | delivery defer to processing | `Deferring delivery retry … processing retry is active` | PASS | `results/rt-del-08.txt` |
| RT-DEL-09 | P2 | AcceptedAck from FAILED | no ack injection | BLOCKED | — |
| RT-DEL-10 | P2 | AcceptedAck for HANDLED | no ack injection | BLOCKED | — |
| RT-DEL-11 | P1 | shutdown with pending `<5s` | 407 ms, rows preserved | PASS | `results/rt-del-phaseA-retry.txt` |

### 5.4. Lifecycle/acks/store (`13-lifecycle-acks-store.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| LIF-01 | P0 | `HANDLED`, error=null, rows=0 | matched | PASS | `results/phase1.log` |
| LIF-02 | P0 | no false `SuccessAck` | `HANDLED` after the 3rd invocation | PASS | `results/phase1.log` |
| LIF-03 | P1 | all-failure fixture | no fixture | BLOCKED | — |
| LIF-04 | P1 | `NoHandlerAck` for MANAGED | no fixture | BLOCKED | — |
| LIF-05 | P2 | processId in acks | no observability | BLOCKED | — |
| LIF-06 | P2 | stale ack | no ack injection | BLOCKED | — |
| LIF-07 | P2 | unknown ack → INFO ignore | `handled on PROCESSING attempt 1` | **FAIL** | DEF-04 |
| LIF-08 | P2 | foreign service | two instances were not started for the ack test | BLOCKED | — |
| LIF-09 | P1 | store-updater outside the IO thread | thread `event-flow-store-updater-*` (68 lines) | PASS | `logs/app-durable.log` |
| LIF-10 | P0 | 10×200, pool=1, no timeouts | 10×200 in 194 ms, poolTimeouts=0 | PASS | `results/phase1-configs.tsv` |
| LIF-11 | P1 | metadata null → rollback | HTTP 500, 0 new rows | PASS | `results/phase1.log` |
| LIF-12 | P2 | repeated publish eventId | no fixture | BLOCKED | — |
| LIF-13 | P1 | cleanup H/U/D/F | H with a retry row was not deleted | **FAIL** | DEF-05 |
| LIF-14 | P2 | retry rows deleted with the event | orphans=0; D-40d row deleted | PASS | `results/phase3-durable-configs.tsv` |
| LIF-15 | P1 | default 409 / durable 200 | 409 and 200 confirmed | PASS | `results/phase4-default-configs.tsv`, `phase2-durable.log` |
| LIF-16 | P1 | AcceptedAck does not resurrect FAILED | no ack injection | BLOCKED | — |
| LIF-17 | P1 | late ack does not roll back HANDLED | no ack injection | BLOCKED | — |
| LIF-18 | P2 | NoHandler is not masked as Success | no fixture | BLOCKED | — |

### 5.5. Kafka (`14-kafka-transport.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| KAF-01 | P0 | earliest for a new group | reset offset=0, 3 backlog events processed | PASS | `results/kaf-01.txt` |
| KAF-02 | P0 | commit-after-processing | no slow listener fixture | BLOCKED | — |
| KAF-03 | P0 | poison pill does not block | deserialize error offset 18, next event processed | PASS | `logs/app-durable.log` |
| KAF-04 | P1 | redelivery after restart | no controlled kill during processing | BLOCKED | — |
| KAF-05 | P0 | broadcast 3/3, 1 processing, 2 duplicates | +1 record in p0/p1/p2, 1 listener, duplicate logs | PASS | `logs/app-durable.log` |
| KAF-06 | P2 | single future contract | unit-only | BLOCKED | — |
| KAF-07 | P1 | 2MB → max.request.size=1MB | 2 000 566 > 1 048 576; `U`, 0 rows | PASS | `logs/app-durable.log` |
| KAF-08 | P1 | shutdown `<5s` | 817 ms, `KafkaInTransport stopped` | PASS | `results/shutdown-durable.txt` |
| KAF-09 | P2 | key resolver `custom-<orderId>` | keys `custom-31`, `custom-32`, … | PASS | `results/kaf-09-keys.txt` |
| KAF-10 | P2 | legacy JSON `0x7b` | first byte `0x7b`, record processed | PASS | `logs/app-durable.log` |
| KAF-11 | P1 | offset on handler error | no fixture | BLOCKED | — |

### 5.6. Store/dialects (`15-store-dialects.md`)

| ID | P | DBMS | Expectation | Actual | Status |
|---|---|---|---|---|---|
| STO-01 | P0 | PG | full lifecycle | `H`, retryCount=2, rows=0 | PASS |
| STO-02 | P0 | MySQL | full lifecycle | `H`, retryCount=2, `DATETIME(6)` | PASS |
| STO-03 | P0 | MSSQL | full lifecycle | `H`, retryCount=2, `nvarchar`/`binary(16)` | PASS |
| STO-04 | P2 | H2 | availability | no H2 | BLOCKED |
| STO-05 | P1 | PG | payload/attempt types | `text`, `integer`, `timestamp` | PASS |
| STO-06 | P2 | all | SQL injection | HTTP 400, application alive | PASS |
| STO-07 | P1 | PG | rollback metadata null | 0 rows | PASS |
| STO-08 | P1 | PG | cleanup + retry rows | orphans=0 | PASS |
| STO-09 | P2 | all | retry_count | min=0, no negatives | PASS |
| STO-10 | P2 | PG | corrupt payload | `PAYLOAD_UNREADABLE`, DB available | PASS |
| STO-11 | P2 | Oracle | live Oracle | no Oracle | BLOCKED |
| STO-12 | P2 | all | reserved words | DDL/CRUD on PG/MySQL/MSSQL passed | PASS |
| STO-13 | P1 | PG | concurrent init | 2 instances started, 1 set of tables, no `pg_type` | PASS |

Evidence: `results/sto-*.txt`, `logs/sto-02-mysql.log`, `logs/sto-03b-mssql.log`, `logs/sto-13-*`.

### 5.7. Serialization (`16-serialization-api.md`)

| ID | P | Expectation | Actual | Status |
|---|---|---|---|---|
| SER-01 | P0 | roundtrip | fields preserved | PASS |
| SER-02 | P0 | null metadata → rollback | HTTP 500, 0 rows | PASS |
| SER-03 | P0 | `myJson` without magic byte | first byte `{` (0x7b) | PASS |
| SER-04 | P0 | legacy JSON `0x7b` | deserialized | PASS |
| SER-05 | P1 | unknown code → `SerializationException` | `Unknown serializer code: 9` | PASS |
| SER-06 | P1 | unsafe `@class` rejected | `InvalidTypeIdException` | PASS |
| SER-07 | P1 | domain/legacy/envelope | domain U, legacy U, envelope U, raw U | **FAIL** (DEF-03) |
| SER-08 | P1 | raw external JSON | fields in payload | PASS |
| SER-09 | P1 | 2MB bounded | max.request.size=1048576 | PASS |
| SER-10 | P2 | unicode/escape | `ё "quoted" \ backslash\nnewline` preserved | PASS |
| SER-11 | P2 | dates/numbers | unit checks were not run | NOT RUN |
| SER-12 | P2 | unknown field | HTTP 200, field ignored | PASS |
| SER-13 | P1 | envelope-domain | listener works, status U | **FAIL** (DEF-03) |
| SER-14 | P2 | null payload → `PAYLOAD_UNREADABLE` | `payload NOT NULL`, fixture impossible | BLOCKED |

### 5.8. Spring config (`17-spring-config.md`)

| ID | P | Expectation | Actual | Status |
|---|---|---|---|---|
| CFG-01 | P0 | default bindings 3/3, durable off | 3 invocations, `HANDLED`, rows=0, manual 409 | PASS |
| CFG-02 | P0 | durable 4/0, schedulers on | `interval=PT5S`, `maxRetries=10/3`, `ackTimeout=PT1M` | PASS |
| CFG-03 | P0 | CLI override | total=7/local=1 → 2 invocations, `FAILED` | PASS |
| CFG-04 | P1 | total<local fail-fast | startup failed | PASS |
| CFG-05 | P1 | invalid delays fail-fast | startup failed | PASS |
| CFG-06 | P1 | unknown bean fail-fast | startup failed on the Kafka channel (`channels[1]`); the `channels[0]` path from the model is not applicable | PASS* |
| CFG-07 | P1 | blank consumer-group fail-fast | startup failed | PASS |
| CFG-08 | P1 | empty topics fail-fast/disable | `At least one Kafka topic must be configured` | PASS |
| CFG-09 | P2 | unknown store.type fail-fast | startup failed | PASS |
| CFG-10 | P2 | unknown serializer fail-fast | `Unknown serializer name: missing` | PASS |
| CFG-11 | P2 | service-name in event_retry | `cfg-test-service` | PASS |
| CFG-12 | P2 | cleanup default max-age | effective `PT24H` from `application.yaml` | PASS* |
| CFG-13 | P2 | precedence CLI > profile > yml | CFG-03 confirms CLI | PASS |
| CFG-14 | P2 | actuator health | actuator is not wired | N/A |
| CFG-15 | P1 | graceful shutdown `<5s` | 817 ms | PASS |
| CFG-16 | P2 | CustomEventStore not primary | `JdbcEventStore` | PASS |
| CFG-17 | P1 | no event beans | unit-only | BLOCKED |
| CFG-18 | P1 | `enabled=false` fail-fast | startup failed on `EventPublisher` | PASS |
| CFG-19 | P1 | publisher lifecycle off → 0 rows | HTTP 200, rows unchanged | PASS |
| CFG-20 | P1 | dispatcher lifecycle off → status `P` | `P|0`, listener executed | PASS |
| CFG-21 | P2 | batch-size=2, 5 tasks | pending=0, dead=5 | PASS |

### 5.9. Observability/regression (`18-observability-regression.md`)

| ID | P | Expectation | Actual | Status |
|---|---|---|---|---|
| OBS-01 | P0 | transition logs | Accepted/Success/Failure/DEAD present | PASS |
| OBS-02 | P0 | scheduler start/stop | start/stop of all schedulers | PASS |
| OBS-03 | P1 | attempt/policy | `attempt A/max`, `retrying in`, `handing off` | PASS |
| OBS-04 | P1 | ERROR only on unexpected | ERROR only on deliberate/corrupt/2MB | PASS |
| OBS-05 | P1 | secrets | only null fields of Kafka config | PASS |
| OBS-06 | P2 | no payload dump | payload truncated to 500 characters | PASS |
| OBS-07 | P2 | error chain | lengths 69/539/546, no cycles | PASS |
| OBS-08 | P2 | metrics | Micrometer is not wired | N/A |
| OBS-09 | P2 | duplicate/in-flight | duplicate logs, one side effect | PASS |
| OBS-10 | P2 | shutdown without an ERROR storm | 0 ERRORs after shutdown | PASS |
| OBS-11 | P1 | 100 events without ERROR | 100 `HANDLED`, but 1 unexpected ERROR | **FAIL** (DEF-07) |
| OBS-12 | P2 | processId correlation | no fixture | BLOCKED |
| OBS-13 | P2 | INFO without attempt logs | `WARN … failed on attempt` at INFO | **FAIL** (DEF-06) |
| OBS-14 | P2 | actuator | not wired | N/A |
| OBS-15 | P1 | orders 9/9 | all scenarios alive; `domain-legacy` → `U`, without ack | PASS |
| OBS-16 | P1 | idempotent duplicate | broadcast deduplicated | PASS |

### 5.10. Orders API (`19-orders-api.md`)

| ID | P | Expectation | Actual | Status |
|---|---|---|---|---|
| API-01 | P0 | `default` → `HANDLED` | 200, `U` | **FAIL** (DEF-03) |
| API-02 | P0 | `null-id` → `HANDLED` | 200, `U` | **FAIL** (DEF-03) |
| API-03 | P0 | `raw-external` → `HANDLED` | 200, `U` | **FAIL** (DEF-03) |
| API-04 | P0 | `domain` → `HANDLED` | 200, `U`, listener executed | **FAIL** (DEF-03) |
| API-05 | P0 | `domain-legacy` → `U`, without ack | 200, `U`, rows=0 | PASS |
| API-06 | P0 | `broadcast` → `HANDLED` | 200, `U`, listener executed | **FAIL** (DEF-03) |
| API-07 | P0 | `internal` → `HANDLED` | 200, `N` | **FAIL** (DEF-01) |
| API-08 | P0 | `internal-prepare` → `HANDLED` | 200, `N` | **FAIL** (DEF-01) |
| API-09 | P0 | `envelope-domain` → `HANDLED` | 200, `U`, listener executed | **FAIL** (DEF-03) |
| API-10 | P1 | unknown scenario → 4xx/5xx, 0 events | 500, rows unchanged | PASS |
| API-11 | P1 | malformed JSON → 400, 0 events | 400 | PASS |
| API-12 | P1 | empty body → 400 | 400 | PASS |
| API-13 | P1 | `product=null` → rollback | 500, 0 new rows | PASS |
| API-14 | P1 | `null-id` + `product=null` → 200 | 200 | PASS |
| API-15 | P2 | `totalAmount` | 59.97 for 3×19.99 | PASS |
| API-16 | P2 | JSON contract | all fields + totalAmount | PASS |
| API-17 | P2 | `text/plain` → 415 | 415 | PASS |
| API-18 | P2 | unknown field | 200, ignored | PASS |
| API-19 | P2 | 20 parallel | 20×200, 20 unique IDs | PASS |
| API-20 | P1 | Kafka down → `U`, without DELIVERY | `U`, 0 rows | PASS |
| API-21 | P2 | dispatcher off + capacity=1: 1 P, 2 F | 1 `N`, 3 `F` (burst 4) | **FAIL** (DEF-01) |
| API-22 | P2 | empty Content-Type → 415/400 | 415 | PASS |

### 5.11. App components (`20-app-components.md`)

| ID | P | Expectation | Actual | Status |
|---|---|---|---|---|
| APP-01 | P0 | key beans start | `JdbcEventStore`, dispatcher, schedulers, Tomcat 8080 | PASS |
| APP-02 | P1 | manual config | commented out | BLOCKED |
| APP-03 | P0 | `RetryDemoEvent` contract | MANAGED, internal, modes, toString | PASS |
| APP-04 | P0 | `InternalOrderCreatedEvent` | MANAGED, internal, toString | PASS |
| APP-05 | P0 | `ExternalOrderCreatedEvent` | PERSISTED, external | PASS |
| APP-06 | P0 | `BroadCastOrderCreatedEvent` | broadcast+internal, orderId | PASS |
| APP-07 | P0 | inner `DomainOrderEvent` | PERSISTED, internal+external | PASS |
| APP-08 | P0 | `EnvelopeDomainOrderEvent` | PERSISTED, internal+external | PASS |
| APP-09 | P0 | outer legacy | PERSISTED, no listener → `U` | PASS |
| APP-10 | P0 | 5 handlers | all logs present | PASS |
| APP-11 | P1 | subscriber fallback | 2 handlers, Envelope in console | PASS |
| APP-12 | P0 | key resolver | `custom-5` and null branches | PASS |
| APP-13 | P0 | `MyJsonSerializer` | code=3, `0x7b`, roundtrip, invalid/empty throw | PASS |
| APP-14 | P0 | custom store | `Matched custom EventStore`, save marker, GET 404, manual 409 | PASS |
| APP-14b | P0 | durable + custom fail-fast | startup failed | PASS |
| APP-15 | P0 | policies | method/type/custom effective | PASS |
| APP-16 | P1 | failure tracker | per-testId, reset, blank | PASS |
| APP-17 | P1 | controller 404/status/unknown mode | 404, HANDLED, unknown→HANDLED | PASS |
| APP-18 | P1 | manual retry 409/200 | 409 and 200 | PASS |
| APP-19 | P1 | properties precedence | PG/8080 from properties | PASS |
| APP-20 | P2 | ansi binding | default DETECT | PASS* (code inspection) |
| APP-21 | P2 | Order model | totalAmount/JSON | PASS |
| APP-22 | P2 | test-curl | commands match the endpoints | PASS* (code inspection) |

---

## 6. Coverage of fixes and defects

### 6.1. Fixes F-0001..F-0026

| ID | Scenarios | Status | Comment |
|---|---|---|---|
| F-0001 | KAF-01/03/05/10 | PASS | at-least-once/earliest/poison confirmed; KAF-02 BLOCKED |
| F-0002 | LIF-09/10 | PASS | starvation was not reproduced; but DEF-01 is a separate race |
| F-0003 | STO-13 | PASS | 2 instances started |
| F-0004 | STO-11 | BLOCKED | no Oracle |
| F-0005 | STO-01/03/13 | PASS | schema-qualified lookup works |
| F-0006 | SER-03/04/05, KAF-10 | PASS | legacy/routing confirmed |
| F-0007 | KAF-05 | PASS | broadcast partial failure is not masked |
| F-0008 | CFG-17 | BLOCKED | unit-only |
| F-0009 | RT-D-02/09, RT-DEL-06 | PASS | no infinite loop |
| F-0010 | STO-02/05 | PASS | `DATETIME(6)` |
| F-0011 | LIF-12, OBS-16 | PARTIAL | OBS-16 PASS, LIF-12 BLOCKED |
| F-0012 | CFG-09, STO-04 | PASS/BLOCKED | fail-fast PASS; H2 BLOCKED |
| F-0013 | STO-02, OBS-11 | PARTIAL | MySQL without noise; MSSQL comment WARN remains |
| F-0014 | STO-03/05 | PASS | `NVARCHAR` |
| F-0015 | KAF-06 | BLOCKED | unit |
| F-0016 | KAF-07/SER-09 | PASS | 1MB limit |
| F-0017 | RT-DEL-01/02 | PASS | retry on all-failure |
| F-0018 | KAF-05 | PASS | broadcast metadata |
| F-0019 | KAF-08 | PASS | bounded close 817 ms |
| F-0020 | LIF-05 | BLOCKED | observability |
| F-0021 | LIF-07 | **FAIL** | unknown ack = handled (DEF-04) |
| F-0022 | RT-D-02/09, OBS-07 | PASS | error chain is bounded |
| F-0023 | LIF-09, OBS-11 | PARTIAL | updater thread exists; OBS-11 ERROR |
| F-0024 | SER-10 | PASS | control chars/unicode |
| F-0025 | SER-02/SER-14 | PARTIAL | SER-02 PASS; SER-14 BLOCKED |
| F-0026 | SER-02/LIF-11/STO-07 | PASS | metadata validation/rollback |

### 6.2. Defects D-1..D-7

| ID | Scenario | Status | Comment |
|---|---|---|---|
| D-1 | LIF-10 | PASS | 10×200, pool=1, no timeouts |
| D-2 | STO-13 | PASS | concurrent initialization |
| D-3 | STO-01/03 | PASS | PG/MSSQL; MSSQL needs `databaseName` |
| D-4 | RT-D-09/RT-DEL-06 | PASS | `PAYLOAD_UNREADABLE` |
| D-5 | LIF-07 | **FAIL** | unknown ack is logged as handled |
| D-6 | KAF-05 | PASS | broadcast 3 partitions |
| D-7 | STO-04 | BLOCKED | no H2 |

---

## 7. Defects of the test model itself (not the library)

| ID | Problem | Actual |
|---|---|---|
| M-01 | `RT-L-08` expects `FAILED` with `failures=5`, `total=5` | the 6th attempt succeeds → `HANDLED`; the oracle should be `failures>=6` |
| M-02 | `RT-D-04b` expects `DEAD` with `failures=5`, `total=5` | the 6th attempt succeeds → `HANDLED` |
| M-03 | `RT-D-05` expects `DEAD` with `failures=3`, `total=3` | the 4th attempt succeeds → `HANDLED` |
| M-04 | `RT-D-10`/`STO-09`: manual retry should not increase `retry_count` | actually 4→5; `INV-10` explicitly allows growth on transition to `NEW` |
| M-05 | `CFG-06` specifies `channels[0].transports[0].key` | `local-queue` ignores key; fail-fast is reproduced on `channels[1]` (Kafka) |
| M-06 | `LIF-10` uses `connection-timeout=200ms` | Hikari minimum is 250ms; repeated with 250ms |
| M-07 | `SER-14` requires `payload=NULL` | `payload` column is `NOT NULL`; the scenario is not reproducible |
| M-08 | CLI override `transports[N]...` | Spring Boot does not bind a list element over YAML; additional YAML configs are needed |
| M-09 | MSSQL URL without `databaseName` | tables are created in `master`; `databaseName=eventflow` is needed |
| M-10 | `CFG-12` expects 7d | `application.yaml` sets `max-age: 1d`, effective `PT24H` |
| M-11 | `API-01..09` expect `HANDLED` for `PERSISTED` | contradicts `02-test-model.md` §4.1 and the `APP-05/07/08/09` annotations |

---

## 8. Limitations and open risks

1. **P0 DEF-01/DEF-02** require a fix or an official contract change.
2. **PERSISTED vs HANDLED** — the key model contradiction; without a decision the 9 API P0 FAILs cannot be classified unambiguously.
3. Not checked due to missing fixtures: commit-after-processing, lost ack, stale ack, foreign service, no-handler for MANAGED, all-failure re-execution.
4. Oracle and H2 were not checked.
5. JaCoCo line/branch coverage was not measured. Only **file/entry-point coverage** is claimed (183 scenarios; 22/22 Java + 4/4 resource per `21-app-coverage.md`).
6. The 3056 baseline rows in `eventflow` were not deleted; new events are isolated by `event_id`/`testId`.
7. The logs contain full Kafka client config dumps with `null` fields; no real credentials were found (`OBS-05`).

---

## 9. Cleanup and state after the run

| Action | Done |
|---|---|
| Application stopped | Yes, all java processes terminated |
| `event_store`/`event_retry` in the main DB | Not cleaned (per the rules — without confirmation) |
| New DBs | `eventflow_ddl`, `eventflow_cleanup` |
| MySQL | New tables `event_store_test`, `event_retry_test` |
| MSSQL | `eventflow.dbo.event_store_test`, `event_retry_test`; the first tables were also created in `master` due to the URL without `databaseName` |
| Temporary Kafka topics | `test2-kaf-run` (test), `test2` was not deleted |
| Logs and results | Saved in `docs/test-model/runs/2026-11-16_09-39-53/` |

> Destructive operations (`TRUNCATE`, `DROP DATABASE`, `DELETE` on shared tables) were not performed.

---

## 10. Artifacts

```
docs/test-model/runs/2026-11-16_09-39-53/
├── REPORT.md
├── build/
│   ├── mvn-install.log
│   ├── mvn-package.log
│   ├── nested-sha256.txt
│   ├── jar.sha256
│   ├── metadata.txt
│   ├── containers.txt
│   └── kafka-metadata.txt
├── logs/
│   ├── app-default.log
│   ├── app-durable.log
│   ├── rt-l-*.log
│   ├── rt-d-*.log
│   ├── rt-del-*.log
│   ├── cfg-*.log
│   ├── sto-*.log
│   └── kaf-01-*.log
├── results/
│   ├── phase1-default.json
│   ├── phase1-configs.tsv
│   ├── phase2-durable.json
│   ├── phase3-durable-configs.tsv
│   ├── phase4-default-configs.tsv
│   ├── unit-checks.log
│   ├── sto-*.txt
│   ├── rt-del-*.txt
│   └── obs-11-*.txt
└── sql/
    └── baseline.txt
```

---

## 11. Conclusion

- **P0:** 45 PASS, 9 FAIL, 2 BLOCKED.
- **Total:** 133 PASS, 22 FAIL, 24 BLOCKED, 3 N/A, 1 NOT RUN out of 183.
- **Verdict:** `FAIL`.
- **Critical actions:**
  1. Fix DEF-01 (transactional visibility of acks for MANAGED events).
  2. Fix DEF-02 (terminal `FailureAck` in default → `FAILED`, not `DEAD` without a retry row).
  3. Decide on the PERSISTED contract (DEF-03): either `HANDLED`, or fix `API-01..09`/`SER-07/13`.
  4. Fix DEF-04 (unknown ack) and DEF-05 (cleanup of H with a retry row).
  5. Update the test model per M-01..M-11.

---

## 12. Post-fix update (2026-11-16 10:52)

**DEF-01, DEF-02, DEF-04, DEF-05, DEF-06 have been fixed and verified E2E; the changes are committed in `event-flow`.**

- `DEF-02`: the default profile now uses a retry-aware `AckHandler` with an in-memory retry context; a terminal `FailureAck` → `FAILED`, without an `event_retry` row.
- `DEF-01`: deferred publication after commit is performed on a separate thread without a transaction context; `MANAGED` events from the `@Transactional OrderController` reach `HANDLED`, `require-accepted-ack=false` → `ACCEPTED`.
- `mvn test` of the library: BUILD SUCCESS, core 918 + spring 192 tests.
- Re-confirmed: `RT-L-03/10/11/13/18b` (FAILED), `API-07/08` (HANDLED), `API-21` (1 PUBLISHED + 2 FAILED), `RT-DEL-05` (ACCEPTED), `RT-D-01` (HANDLED, retry_count=2), `OBS-11` (0 false `Event not found`).

Details and evidence: `../2026-11-16_10-37-fixes/FIX-VERIFICATION.md`
(symlink: `docs/test-model/runs/latest-fixes/`).

Additionally fixed: `DEF-04` (unknown ack → INFO ignore), `DEF-05` (cleanup terminal + DEAD retry rows), `DEF-06` (attempt logs at DEBUG).

Remaining open: `DEF-03` (PERSISTED contract) and oracle errors `M-01..M-11`.

---

## 13. Current status after fixes and model correction (2026-11-16 11:00)

The contract **`PERSISTED` = `UNDEFINED`** was adopted (option 1). The oracles `API-01..04/06/09`,
`SER-07/13`, `OBS-15`, `APP-11` were updated: the listener executes, but the status remains
`UNDEFINED`; `HANDLED` is reached only for `MANAGED` events.

Oracle errors `M-01..M-11` were also fixed (the math of `failures`, `retry_count`
for manual retry, CFG-06 paths, `LIF-10` 250ms, `SER-14` `BLOCKED`, CLI list-overrides,
MSSQL `databaseName`, `CFG-12` `PT24H`).

Current P0 status:

| Total | PASS | FAIL | BLOCKED |
|---:|---:|---:|---:|
| 56 | 54 | 0 | 2 |

`BLOCKED`: `RT-DEL-04` (ack loss fixture), `KAF-02` (slow listener fixture).

**Current verdict: `PASS WITH RISKS`** (P0 FAIL = 0; only
fixture-dependent BLOCKED and P1/P2 risks remain).

Details: `../2026-11-16_10-37-fixes/FIX-VERIFICATION.md`.
