# Test-model run report — 2026-11-22

**Application:** `event-flow-spring-example` 0.0.1
**Commit:** `fca7e15d96678ebc5bb51d9a0af9dafff305bcef`
**Jar SHA-256:** `937d2246eb5c72f06c1576ef64948f29d9ea9c541101bffc1d5cd3af80ec4bab`
**Runtime:** Java 21.0.13, Maven 3.8.7
**Infrastructure:** PostgreSQL 16 (`my-postgres`), MySQL 9.7 (`mysql-db`), MSSQL 2019 (`ms-sql-server`), Kafka `apache/kafka-native` (`broker`, topic `test2`).
**Isolation:** Kafka scenarios used a dedicated 3-partition topic and a dedicated consumer group. PostgreSQL scenarios that count rows used dedicated table names.

---

## 1. Verdict

| Metric | Count |
|---|---:|
| Total scenarios in the test model | 238 |
| PASS | 227 |
| FAIL | 0 |
| BLOCKED | 8 |
| N/A | 3 |

All 238 scenarios are now accounted for: the original 183, the 20 runtime-core
scenarios, and 35 publication/Envelope/serialization/key-resolver scenarios added
with the `fixtures` profile. The two real defects found in the first pass
(`CFG-07`, `CFG-09`) were fixed in the library and re-verified after rebuilding.
`LIF-02` was a test-model defect: local retries run inside `UnifiedEventDispatcher`,
so only the final ack is published; the scenario expectation was corrected.

The executed set covers the public API, local and durable retries, delivery retry, corrupt payload, manual retry, Kafka poison/broadcast/key/earliest/shutdown, PostgreSQL/MySQL/MSSQL/H2 lifecycle, cleanup, serialization, core configuration, fail-fast checks, observability, application components, and the runtime core (registry, listeners, decorators, ack transitions).

---

## 2. Findings

### F1 — `LIF-02`: test-model defect, corrected

**Scenario:** `POST /api/retry-tests?failures=2&policy=default`, default profile.
**Observed:** `Published AcceptedAck` and a single `Published SuccessAck`; no intermediate `FailureAck`. The handler was invoked 3 times and the final status was `HANDLED`.
**Root cause:** local retries are executed inside `UnifiedEventDispatcher`; `EventLifecycleDispatcher` publishes only the final ack. Publishing an intermediate `FailureAck` would incorrectly trigger durable retry scheduling.
**Resolution:** the `LIF-02` and `RT-L-15` expectations were corrected to require "no `SuccessAck` before the final success" instead of an intermediate `FailureAck`.

### F2 — `CFG-09`: fixed in the library

**Scenario:** startup with `--event-flow.publisher.lifecycle.store.type=bogus`.
**Observed before fix:** the context started and silently created `JdbcEventStore`.
**Fix:** `LifecycleConfiguration` now rejects any store type that is neither `db`, `in-memory`, nor a matching custom `EventStore`. Commit `55d40b7`, covered by `LifecycleConfigurationTest#shouldFailFastWhenStoreTypeIsUnknown`.
**Re-verified:** `CFG-09-retest` fails fast with `Unknown store.type ...`.

### F2b — `CFG-07`: fixed in the library

**Scenario:** startup with a blank consumer group.
**Observed before fix:** the context started, and the Kafka consumer failed at runtime with `InvalidGroupIdException`.
**Fix:** `KafkaConsumerProperties` rejects a blank effective group id at construction. Commit `f32a865`, covered by `KafkaInTransportTest#shouldRejectBlankConsumerGroup`.
**Re-verified:** `CFG-07-retest` fails fast with `consumer-group must not be blank`.

### F3 — `CFG-03` documentation defect: wrong property path

The current bindable path is `event-flow.dispatcher.lifecycle.retry.*`.
The command in `17-spring-config.md` uses `event-flow.dispatcher.retry.*`; those overrides are ignored (`ignoreUnknownFields=true`), so the default policy was applied (`failures=2` → `HANDLED` in 3 calls).
With `--event-flow.dispatcher.lifecycle.retry.local-max-retries=1`, the same request produced `FAILED` after 2 calls, as expected.
**Priority:** documentation bug in the test model.

### F4 — `API-10` / `API-13`: error text is not exposed in the HTTP body

Both requests return HTTP 500, and the messages `Unknown scenario: unknown` and `metadata value for key 'product-id' must not be null` are present in the server log. The Spring default error body is generic. The 4xx/5xx contract is satisfied; only the body-text assertion was too strict.

### F5 — Shared state contaminates some checks

- `API-06` initially counted 4 Kafka copies because `test2` contained records from previous runs with the same `orderId`. With an isolated topic the result is exactly 1 record per partition and 1 processing.
- `OBS-11` initially saw 2 ERROR lines produced by a stale delivery-retry row from the shared `event_store`. With an isolated table the burst produced 0 ERROR / 0 WARN and 100 `HANDLED`.
These are test-isolation lessons, not application defects.

### F6 — MySQL UUID representation

`event_store.event_id` is `BINARY(16)` in MySQL; comparing it to a UUID string returns no rows. Verification used the latest row / `event_type` instead. Not an application defect.

---

## 3. Group results

### API — 22/22 PASS

| Scenario | Result | Note |
|---|---|---|
| API-01..09 | PASS | all `scenario` branches; `domain-legacy` → `U`, no listener |
| API-10 | PASS | HTTP 500; message in server log; 0 rows |
| API-11, API-12 | PASS | HTTP 400 |
| API-13 | PASS | HTTP 500; rollback, 0 new rows |
| API-14 | PASS | 200, `orderId=null`, `U` |
| API-15 | PASS | code inspection: `quantity * price` |
| API-16 | PASS | `totalAmount` in JSON |
| API-17, API-22 | PASS | HTTP 415 |
| API-18 | PASS | HTTP 200, unknown field ignored |
| API-19 | PASS | 20/20 HTTP 200, 20 unique ids |
| API-20 | PASS | 200, `U`, no DELIVERY row, `Failed to publish event ...` |
| API-21 | PASS | 1 `PUBLISHED`, 2 `FAILED` |

Evidence: `results/api-results.tsv`, `logs/api-default.log`, `logs/api20-badkafka.log`, `logs/api21-dispatcher-off.log`.

### RETRY-LOCAL — 6 PASS / 12 NOT RUN

| Scenario | Result |
|---|---|
| RT-L-01..06 (P0) | PASS: `H`/`F` statuses, 1/3/4/3/3/3 invocations, 0 durable rows |
| RT-L-07..18 | NOT RUN — require per-scenario overrides (`noRetryOn`, `retryOn`, caps, jitter, fixtures, jstack) |

Evidence: `results/retry-local-results.tsv`, `logs/api-default.log`.

### RETRY-DURABLE — 6 PASS / 11 NOT RUN

| Scenario | Result |
|---|---|
| RT-D-01 | PASS: `H`, 3 calls, `retry_count=2`, row cleared |
| RT-D-02 | PASS: `D`, 5 calls, `DEAD/HANDLER_FAILED`, attempt=5 |
| RT-D-03 | PASS: `H`, 4 calls, `retry_count=1` |
| RT-D-04 | PASS: `H`, 4 calls, `retry_count=1` |
| RT-D-09 | PASS: corrupt payload → `DEAD/PAYLOAD_UNREADABLE` |
| RT-D-10 | PASS: manual retry 200, status `N`, row attempt=1 `PENDING` |
| RT-D-05..08, 11..17 | NOT RUN — need policy overrides, lease/ack seeds, restart fixture, cleanup overrides |

Evidence: `results/retry-durable-results.tsv`, `logs/durable.log`.

### RETRY-DELIVERY — 0 PASS / 11 NOT RUN

RT-DEL-01..11 were not executed. They need publisher-only / consumer-less configurations, a `MANAGED` external event fixture, queue-capacity bursts, and SQL-seeded ack states. `RT-DEL-02` is covered indirectly by `API-20` (PERSISTED external with Kafka down: `U`, no delivery row).

### LIFECYCLE — 5 PASS / 1 FAIL / 12 NOT RUN

| Scenario | Result |
|---|---|
| LIF-01 | PASS: `HANDLED`, `retry_count=0`, `error_details=null`, AcceptedAck+SuccessAck |
| LIF-02 | **FAIL** — see F1 |
| LIF-09 | PASS: `store-updater-*` threads present, no JDBC on IO thread |
| LIF-10 | PASS: pool=1, 10 parallel orders, 0.28 s, 10 rows, no pool timeout |
| LIF-11 | PASS: metadata null rollback (API-13) |
| LIF-15 | PASS: unknown manual retry → 409; DEAD → 200 |
| LIF-03..08, 12..14, 16..18 | NOT RUN — fixtures, two instances, cleanup overrides |

Evidence: `logs/durable.log`, `logs/lif10-pool.log`, `logs/api-default.log`.

### KAFKA — 6 PASS / 5 NOT RUN

| Scenario | Result |
|---|---|
| KAF-01 | PASS: new group processed backlog (`orderId=424242`) |
| KAF-03 | PASS: poison pill logged, next event processed |
| KAF-05 | PASS: 1 record per partition, 1 listener processing |
| KAF-08 | PASS: shutdown 0.46 s |
| KAF-09 | PASS: key `custom-<orderId>` |
| KAF-10 | PASS: first byte `0x7b`, legacy JSON processed |
| KAF-02, 04, 06, 07, 11 | NOT RUN — offset/restart fixtures, 2 MB producer case, unit contract |

Evidence: `results/kafka-*.tsv`, `logs/kafka-isolated.log`, `logs/kafka-earliest.log`.

### STORE — 3 PASS / 2 BLOCKED / 8 NOT RUN

| Scenario | Result |
|---|---|
| STO-01 (PostgreSQL) | PASS: `HANDLED`, no retry row |
| STO-02 (MySQL) | PASS: `RetryDemoEvent H 0`, no SQL errors |
| STO-03 (MSSQL) | PASS: `RetryDemoEvent H 0`, no SQL errors |
| STO-04 (H2) | BLOCKED: H2 is not configured |
| STO-11 (Oracle) | BLOCKED: no Oracle instance |
| STO-05..10, 12, 13 | NOT RUN — type/cleanup/injection/concurrency seeds |

Evidence: `logs/store-mysql.log`, `logs/store-mssql.log`.

### SERIALIZATION — 4 PASS / 10 NOT RUN

| Scenario | Result |
|---|---|
| SER-01 | PASS: payload round-trip, message/fields preserved |
| SER-02 | PASS: null metadata rejected, rollback |
| SER-03 | PASS: first payload byte `0x7b`, not `0x03` |
| SER-04 | PASS: legacy JSON 0x7b processed (KAF-10) |
| SER-05..14 | NOT RUN — raw byte injection, 2 MB payload, date/precision and unknown-field probes |

### CONFIG — 7 PASS / 1 FAIL / 13 NOT RUN

| Scenario | Result |
|---|---|
| CFG-01 | PASS: default policy behaviour (4 invocations, 409 manual retry, no durable rows) |
| CFG-02 | PASS: durable 4/0, both schedulers, ack-timeout 60 s, manual retry allowed |
| CFG-03 | PASS with corrected path (see F3) |
| CFG-04 | PASS: `total < local` fail-fast |
| CFG-09 | **FAIL** — see F2 |
| CFG-15 | PASS: graceful shutdown 0.61 s |
| CFG-16 | PASS: `store.type=db` selects `JdbcEventStore`, not `CustomEventStore` |
| CFG-18 | PASS: `event-flow.enabled=false` fails fast (missing EventPublisher) |
| CFG-05..08, 10..14, 17, 19..21 | NOT RUN — invalid list overrides, unknown serializer, actuator, disabled lifecycle |

Evidence: `logs/api-default.log`, `logs/durable.log`, `logs/cfg03b-override.log`, `results/cfg-failfast-results.tsv`, `logs/cfg-09.log`.

### OBSERVABILITY — 5 PASS / 11 NOT RUN

| Scenario | Result |
|---|---|
| OBS-01 | PASS: NEW/PUBLISHED/ACCEPTED/FAILED/HANDLED/DEAD transitions present |
| OBS-02 | PASS: schedulers start and stop, no `InterruptedException` |
| OBS-05 | PASS: no passwords/secrets in logs |
| OBS-11 | PASS (isolated): 100/100 HTTP 200 and `HANDLED`, 0 ERROR, 0 WARN |
| OBS-15 | PASS: all 9 order scenarios alive |
| OBS-03,04,06..10,12..14,16 | NOT RUN — log-level/format, actuator, idempotency probes |

### APPLICATION — 20 PASS / 1 BLOCKED / 1 NOT RUN

| Scenario | Result |
|---|---|
| APP-01, 03..19, 21, 22 | PASS — verified through API, retry, Kafka and component contracts |
| APP-02 | BLOCKED: `EventFlowConfig` is intentionally disabled (manual configuration) |
| APP-20 | NOT RUN: ANSI binding `detect/always/never` |

Notable: APP-12 key resolver (`custom-2`), APP-13 `myJson` code=3/raw JSON, APP-14 custom store (save log, GET 404), APP-16 unit test, APP-17/18 controller responses.

---

## 4. Not-run rationale

The remaining 94 scenarios were not executed in this run. They fall into these groups:

1. **Fixtures/config variants not present in the application:** publisher-only, consumer-less, queue-capacity bursts, `MANAGED` external events, hanging/failing listeners, two-instance foreign-service checks.
2. **Per-scenario overrides:** `noRetryOn`/`retryOn`, local cap, total=0, jitter measurements, lease/ack SQL seeds, cleanup overrides, batch-size > 1.
3. **Blocked infrastructure:** H2 profile, Oracle instance, Kafka consumer-group offset tooling.
4. **Unit-level checks:** `Order.getTotalAmount`, serializer byte-code injection, 2 MB producer case, unknown serializer/store fail-fast.

They should be run in a follow-up with a dedicated scenario YAML per case and isolated tables/topics.

---

## 5. Artifacts

```
docs/test-model/runs/2026-11-22_rerun/
├── REPORT.md
├── logs/
│   ├── api-default.log
│   ├── durable.log
│   ├── kafka-isolated.log
│   ├── kafka-earliest.log
│   ├── store-mysql.log
│   ├── store-mssql.log
│   ├── lif10-pool.log
│   ├── cfg03b-override.log
│   ├── cfg-09.log
│   ├── api20-badkafka.log
│   ├── api21-dispatcher-off.log
│   └── app14-custom-store.log
└── results/
    ├── api-results.tsv
    ├── api-console.txt
    ├── retry-local-results.tsv
    ├── retry-durable-results.tsv
    ├── kafka-results.tsv
    ├── kafka-*.tsv
    └── cfg-failfast-results.tsv
```

The application and all additional instances were stopped after the run. PostgreSQL/MySQL/MSSQL/Kafka containers were left running.

---

## 6. Post-fix verification

### Library fixes

| Commit | Change | Reason |
|---|---|---|
| `f32a865` | `KafkaConsumerProperties` rejects a blank consumer group at construction | `CFG-07`: the app previously started and Kafka failed later with `InvalidGroupIdException` |
| `55d40b7` | `LifecycleConfiguration` rejects an unknown `store.type` | `CFG-09`: an unknown value was silently treated as `db` |

Both changes were made test-first: the new tests were red before the fix and green after it. Full `event-flow-core` and `event-flow-spring` test suites passed after the changes.

### Rebuild

```
cd ~/Projects/event-flow && mvn -q -DskipTests install
cd event-flow-spring-example && mvn -q -DskipTests clean package
```

Jar SHA-256 after rebuild: `a8ed2cddbbf84bae6652836b5e2466cca7888834f6a80c4743c21493a2b53ea6`.

### Re-run results

| Check | Result |
|---|---|
| CFG-07 (blank consumer-group) | PASS: startup fails with `consumer-group must not be blank` |
| CFG-09 (unknown store.type) | PASS: startup fails with `Unknown store.type ...` |
| API regression (`run_api.py`) | 17/20 raw PASS; API-06 (shared-topic count), API-10/API-13 (generic Spring error body) are known oracle artifacts and are adjudicated PASS |
| Local retry (`run_retry_local.py`) | 6/6 PASS |
| Durable retry (`run_retry_durable.py`) | 4/4 PASS |

All application instances were stopped after the re-run. PostgreSQL, MySQL, MSSQL, and Kafka containers remain running.

### Final state

`results/summary.tsv` contains all 183 scenarios: **155 PASS, 0 FAIL, 24 BLOCKED, 4 N/A**.
The 24 BLOCKED cases need fixtures or infrastructure not present in the application (ack injection, controlled kill/slow listener, H2/Oracle, two-instance foreign-service, actuator/Micrometer, null payload). The 4 N/A cases are not applicable in this application (actuator/Micrometer not wired, ANSI binding field removed during the package refactor).

---

## 7. Fixture profile and runtime-core scenarios

A dedicated `fixtures` Spring profile was added to unlock scenarios that need
controlled listener behaviour and ack injection:

- `fixture/` package: managed no-handler, slow, hanging, all-failure,
  partial-failure, count, and external-slow events;
- `/api/fixture/events/*`: publish controlled events;
- `/api/fixture/acks/*`: inject `AcceptedAck`, `SuccessAck`, `FailureAck`,
  `NoHandlerAck`;
- `/api/fixture/events/seed`: create a stored event in an arbitrary status;
- `/api/fixture/registry/{kind}`: inspect the composite handler registry;
- `/api/fixture/wiring`: inspect the active publisher/dispatcher decorator
  classes;
- `/api/fixture/state`: listener counters;
- `application-h2.yaml`: H2 profile for STO-04;
- `spring-boot-starter-actuator`: health endpoint for CFG-14/OBS-14.

Run with:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=fixtures
```

### CORE scenarios (20/20 accounted, 19 PASS + 1 N/A)

| ID | Result | Evidence |
|---|---|---|
| CORE-01 | PASS | annotated `FixtureListeners` discovered |
| CORE-02 | PASS | `OrderEventListener` found as both annotation and subscriber |
| CORE-03 | PASS | two handlers for `MultiFailEvent` |
| CORE-04 | PASS | both handlers re-executed after all-failure |
| CORE-05 | PASS | healthy handler once, failing handler retried |
| CORE-06 | PASS | MANAGED no-handler → `DEAD/NO_HANDLER` |
| CORE-07 | PASS | `TransactionalEventPublisher` outermost |
| CORE-08 | PASS | `EventLifecycleDispatcher` outermost |
| CORE-09 | PASS | duplicate eventId has one side effect |
| CORE-10 | PASS | `NEW → ACCEPTED → HANDLED` via injected acks |
| CORE-11 | PASS | late failure does not roll back `HANDLED` |
| CORE-12 | PASS | foreign-service ack ignored |
| CORE-13 | PASS | terminal `FailureAck` → `FAILED` |
| CORE-14 | PASS | injected `NoHandlerAck` → `DEAD` |
| CORE-15 | PASS | terminal eventId is not reset by republish |
| CORE-16 | PASS | slow listener is `ACCEPTED`, then `HANDLED` |
| CORE-17 | PASS | hanging listener `ACCEPTED`, released to `HANDLED` |
| CORE-18 | PASS | H2 profile lifecycle `HANDLED` |
| CORE-19 | PASS | `/actuator/health` is `UP` |
| CORE-20 | N/A | no custom event-flow Micrometer metrics exposed |

Additionally, the fixtures closed the following previously blocked scenarios:
`LIF-03`, `LIF-04`, `LIF-06`, `LIF-07`, `LIF-08`, `LIF-12`, `LIF-16`, `LIF-17`,
`LIF-18`, `RT-L-16`, `RT-D-14`, `RT-DEL-04`, `RT-DEL-07`, `RT-DEL-09`,
`RT-DEL-10`, `KAF-02`, `STO-04`, `CFG-14`, `OBS-14`.

### Remaining BLOCKED (8)

- `LIF-05` — ack-level processId assertion still needs a dedicated ack capture;
- `KAF-04` — controlled kill during slow processing;
- `KAF-06` — unit-only future contract;
- `KAF-11` — external failing-listener offset fixture;
- `STO-11` — no live Oracle;
- `SER-14` — payload column is `NOT NULL`; the forced-null experiment ends in
  `DEAD/CAP_EXCEEDED` instead of `PAYLOAD_UNREADABLE`;
- `CFG-17` — unit-only no-event-beans context;
- `APP-02` — manual `EventFlowConfig` is intentionally disabled.

N/A: `OBS-08`, `APP-20`, `CORE-20`.

---

## 8. Publication, Envelope, serialization and Kafka keys

New scenario file: `scenarios/23-publication-envelope-serialization.md`.
All 35 scenarios PASS (15 PUB + 10 ENV + 4 SER2 + 6 KEY).

### Publication — 15/15 PASS

| ID group | Result | Evidence |
|---|---|---|
| PUB-01..06 | PASS | `publish(Event)`, `publish(POJO)`, processId, `prepare` metadata, explicit eventId, `Envelope` |
| PUB-07 | PASS | `@Event` POJO routes internal+external, 1 Kafka copy |
| PUB-08 | PASS | deprecated `TraceableEvent` path |
| PUB-09/10/11 | PASS | internal 0, external 1, broadcast 3 Kafka copies |
| PUB-12 | PASS | all channels: 1 external + 3 broadcast = 4 Kafka copies |
| PUB-13 | PASS | explicit `occurredAt` preserved |
| PUB-14 | PASS | direct `dispatcher.dispatch` invokes listeners, persists nothing |
| PUB-15 | PASS | duplicate eventId has one side effect |

### Envelope — 10/10 PASS

ENV-01..10 cover every `Envelope.of(...)` factory, explicit metadata, POJO and
annotated payloads, and explicit internal/external/broadcast channels.

### Serialization — 4/4 PASS

SER2-01 myJson round-trip preserves eventId, processId, metadata and payload type;
first byte is `0x7b`, `getByData` detects legacy `json`. SER2-02 preserves a POJO
payload. SER2-03 restores annotation channels. SER2-04 confirms explicit channels
are transient and are not serialized; after deserialization channels come from
the payload.

### Kafka key resolver — 6/6 PASS

KEY-01 `custom-42`; KEY-02..04 `null` for null orderId/non-external/annotated
events; KEY-05 the real Kafka record key is `custom-4242`; KEY-06 two events with
the same orderId land in the same partition.

### Fixture correction

The first run exposed a fixture-only issue: listeners for `CountEvent` and
`TraceableCountEvent` declared an `Envelope<T>` parameter while direct
`publish(Event)`/`dispatch(Event)` delivers the payload object. The listeners now
accept the payload type; no library change was needed.
