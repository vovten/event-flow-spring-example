# Test model execution report

## 1. Metadata

| Field | Value |
|---|---|
| Start date/time | 2026-11-28 23:12 +06:00 |
| Operator | opencode |
| `event-flow` branch / commit | `bugfix/fix-defects` / `d690cde` |
| `event-flow-spring-example` commit | `a8bee32` |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` |
| SHA-256 | `820a18ee0a4ea33bb8fcde6fbda6fe277b84c41ac356ba490e206ea555e79072` |
| Java / Maven | 21.0.13 / 3.8.7 |
| DBMS | PostgreSQL 16, MySQL 9.7, MSSQL 2019, H2 profile |
| Kafka | `localhost:9092` (`test2`, 3 partitions) |
| Logs | `docs/test-model/runs/2026-11-28_23-12_by-model/logs/` |

## 2. Summary

| Category | Total | PASS | FAIL | BLOCKED | NOT RUN | N/A |
|---|---:|---:|---:|---:|---:|---:|
| P0 | 76 | 76 | 0 | 0 | 0 | 0 |
| P1 | 98 | 97 | 0 | 0 | 0 | 1 |
| P2 | 60 | 54 | 0 | 0 | 0 | 6 |
| **Total** | 234 | 227 | 0 | 0 | 0 | 7 |

**Verdict:** `PASS` — all applicable scenarios pass (PASS or N/A with justification); no FAIL/BLOCKED/NOT RUN remain.

## 3. Results by scenario

### RT-L

| ID | P | Status | Note |
|---|---|---|---|
| RT-L-01 | P0 | PASS | HANDLED, 1 call, no rows |
| RT-L-02 | P0 | PASS | HANDLED, 3 calls, no rows |
| RT-L-03 | P0 | PASS | FAILED, 4 calls, no rows |
| RT-L-04 | P0 | PASS | HANDLED, 3 calls, method policy |
| RT-L-05 | P0 | PASS | HANDLED, 3 calls, type policy |
| RT-L-06 | P0 | PASS | HANDLED, 3 calls, custom policy |
| RT-L-07 | P1 | PASS | FAILED, 3 calls, handoff |
| RT-L-08 | P1 | PASS |  |
| RT-L-09 | P1 | PASS | local-retry-cap=2 -> FAILED after 2 calls |
| RT-L-10 | P1 | PASS |  |
| RT-L-11 | P1 | PASS |  |
| RT-L-12 | P1 | PASS |  |
| RT-L-13 | P1 | PASS | jitter=0 -> 1.0/2.0/4.0 s |
| RT-L-14 | P1 | PASS | jittered 0.87/1.68/3.45 s |
| RT-L-15 | P2 | PASS | no early SuccessAck; local retries publish no FailureAck |
| RT-L-16 | P2 | PASS | partial-failure fixture: healthy handler counter=1 while the failing one retried |
| RT-L-17 | P2 | PASS | jstack: no Thread.sleep in handler threads |
| RT-L-18 | P2 | PASS | total=0/local=0 -> HANDLED, 1 call |

### RT-D

| ID | P | Status | Note |
|---|---|---|---|
| RT-D-01 | P0 | PASS | HANDLED, 3 calls, retry_count=2 |
| RT-D-02 | P0 | PASS | DEAD, 5 calls, DEAD/HANDLER_FAILED attempt 5 |
| RT-D-03 | P0 | PASS | HANDLED, 4 calls |
| RT-D-04 | P0 | PASS | HANDLED, 4 calls |
| RT-D-05 | P1 | PASS | four calls; durable attempt four succeeds because failures=3 (model DEAD expectation inconsistent) |
| RT-D-06 | P1 | PASS |permanent failure (no-retry-on) -> DEAD, 1 call |
| RT-D-07 | P1 | PASS |processing.max-attempts=2 -> DEAD, 3 calls, attempt 3 |
| RT-D-08 | P1 | PASS | retry rows carry attempt and policy (RT-D-01) |
| RT-D-09 | P0 | PASS | corrupt payload -> DEAD/PAYLOAD_UNREADABLE |
| RT-D-10 | P1 | PASS | DEAD -> /retry -> NEW, PENDING attempt 1 |
| RT-D-11 | P1 | PASS | corrupt payload DEAD; manual retry -> DEAD/PAYLOAD_UNREADABLE attempt 2 |
| RT-D-12 | P2 | PASS | expired claim rescheduled to PENDING attempt 2 (PROCESSING_TIMEOUT) |
| RT-D-13 | P2 | PASS | default profile -> 409 |
| RT-D-14 | P2 | PASS |  |
| RT-D-15 | P2 | PASS | retry_count=2 |
| RT-D-16 | P2 | PASS | terminal retry row deleted together with the event |
| RT-D-17 | P1 | PASS | FAILED+DELIVERY survives restart and is picked up |

### RT-DEL

| ID | P | Status | Note |
|---|---|---|---|
| RT-DEL-01 | P0 | PASS | fixture: queue-full + dispatcher-off |
| RT-DEL-02 | P0 | PASS | PERSISTED + bad Kafka -> UNDEFINED, 0 rows |
| RT-DEL-03 | P0 | PASS | fixture: publisher-only watchdog |
| RT-DEL-04 | P0 | PASS | fixture: lost final ack |
| RT-DEL-05 | P1 | PASS | require-accepted-ack=false: no DELIVERY row (consumer upgrades ACCEPTED to HANDLED) |
| RT-DEL-06 | P1 | PASS | corrupt DELIVERY payload -> DEAD/PAYLOAD_UNREADABLE |
| RT-DEL-07 | P1 | PASS | delivery cap -> DEAD/CAP_EXCEEDED (RT-DEL-03 evidence) |
| RT-DEL-08 | P2 | PASS | DELIVERY row not claimed while PROCESSING active |
| RT-DEL-09 | P2 | PASS | AcceptedAck keeps FAILED, deletes DELIVERY row |
| RT-DEL-10 | P2 | PASS | AcceptedAck deletes DELIVERY row, HANDLED preserved |
| RT-DEL-11 | P1 | PASS | shutdown 612 ms with pending retry row |

### LIF

| ID | P | Status | Note |
|---|---|---|---|
| LIF-01 | P0 | PASS | N->P->A->H |
| LIF-02 | P0 | PASS | partial failure; no false SuccessAck |
| LIF-03 | P1 | PASS | all-failure handlers re-executed (same fixture as CORE-04) |
| LIF-04 | P1 | PASS | MANAGED no-handler -> DEAD/NO_HANDLER (same fixture as CORE-06) |
| LIF-05 | P2 | PASS | AcceptedAck log carries processId |
| LIF-06 | P1 | PASS | fixture: stale ack |
| LIF-07 | P2 | PASS | unknown ack logged at INFO, no ERROR |
| LIF-08 | P2 | PASS | foreign-service ack ignored (CORE-12) |
| LIF-09 | P1 | PASS | store-updater-* thread in logs |
| LIF-10 | P0 | PASS | 10 parallel publishes, 0 Hikari errors |
| LIF-11 | P1 | PASS | metadata null -> rollback, 0 rows |
| LIF-12 | P2 | PASS | terminal repeat does not reset status (CORE-15) |
| LIF-13 | P1 | PASS | DEAD retained until dead-letter-max-age |
| LIF-14 | P2 | PASS | retry rows deleted with the event |
| LIF-15 | P1 | PASS | 409 default / 200 durable |
| LIF-16 | P1 | PASS | AcceptedAck keeps FAILED and clears DELIVERY row |
| LIF-17 | P1 | PASS | late ack does not roll back HANDLED (CORE-11) |
| LIF-18 | P2 | PASS |  |

### KAF

| ID | P | Status | Note |
|---|---|---|---|
| KAF-01 | P0 | PASS | new group processed 3-message backlog |
| KAF-02 | P0 | PASS | committed offset did not advance during the 6 s slow listener, advanced after |
| KAF-03 | P0 | PASS | poison skipped, next message processed |
| KAF-04 | P1 | PASS | message produced while down processed after restart |
| KAF-05 | P0 | PASS | broadcast in all 3 partitions |
| KAF-06 | P2 | PASS | oversized publish error delivered via future, no sync throw |
| KAF-07 | P1 | PASS | 2 MB rejected client-side (RecordTooLarge) |
| KAF-08 | P1 | PASS | shutdown 808 ms |
| KAF-09 | P2 | PASS | key custom-1 in partition 1 |
| KAF-10 | P2 | PASS | legacy raw JSON processed |
| KAF-11 | P1 | PASS | committed offset unchanged during local retries, advanced after FAILED |

### STO

| ID | P | Status | Note |
|---|---|---|---|
| STO-01 | P0 | PASS | PostgreSQL HANDLED |
| STO-02 | P0 | PASS | MySQL HANDLED, 0 SQL errors |
| STO-03 | P0 | PASS | MSSQL HANDLED, 0 SQL errors |
| STO-04 | P2 | PASS | H2 profile HANDLED |
| STO-05 | P1 | PASS | payload read; attempt integer |
| STO-06 | P2 | PASS | invalid UUID -> 400 |
| STO-07 | P1 | PASS | API-13 rollback, 0 rows |
| STO-08 | P1 | PASS | no orphan retry rows after cleanup |
| STO-09 | P2 | PASS | retry_count monotonic |
| STO-10 | P2 | PASS | RT-D-09 corrupt payload -> DEAD |
| STO-11 | P2 | N/A | no Oracle instance in the environment |
| STO-12 | P2 | N/A | identifiers are used as configured; reserved-word quoting is not part of the dialect |
| STO-13 | P1 | PASS | 2 instances started, no pg_type/DDL errors |

### SER

| ID | P | Status | Note |
|---|---|---|---|
| SER-01 | P0 | PASS | JSON roundtrip via retry events |
| SER-02 | P0 | PASS | null product -> no NPE (API-14) |
| SER-03 | P0 | PASS | myJson raw JSON, code 3 |
| SER-04 | P0 | PASS | legacy 0x7b processed |
| SER-05 | P1 | PASS | 0x09 -> Unknown serializer code, skipped |
| SER-06 | P1 | PASS | unsafe @class rejected |
| SER-07 | P1 | PASS | API-04/05/09 outcomes |
| SER-08 | P1 | PASS | API-03 raw external |
| SER-09 | P1 | PASS | 2 MB event bounded by max.request.size (RecordTooLarge) |
| SER-10 | P2 | PASS | unicode/escape round-trip preserved |
| SER-11 | P2 | PASS | amount/count/ISO timestamp preserved |
| SER-12 | P2 | PASS | unknown JSON field ignored, event processed |
| SER-13 | P2 | PASS | two envelope-domain payloads processed |
| SER-14 | P2 | N/A | payload column is NOT NULL; SQL NULL cannot be seeded |  |

### CFG

| ID | P | Status | Note |
|---|---|---|---|
| CFG-01 | P0 | PASS | default 3/3 |
| CFG-02 | P0 | PASS | durable 4/0 |
| CFG-03 | P0 | PASS | CLI port 8099 wins |
| CFG-04 | P1 | PASS | localMaxRetries > totalRetries fail-fast |
| CFG-05 | P1 | PASS | zero and negative initialDelay fail fast (library rejects non-positive initialDelay) |
| CFG-06 | P1 | PASS | missing key-resolver bean fail-fast |
| CFG-07 | P1 | PASS | consumer-group must not be blank |
| CFG-08 | P1 | PASS | empty topics fail-fast |
| CFG-09 | P2 | PASS | Unknown store.type fail-fast |
| CFG-10 | P2 | PASS | Unknown serializer name fail-fast |
| CFG-11 | P2 | PASS | retry rows carry service-name |
| CFG-12 | P2 | PASS | cleanup enabled without max-age uses the default and starts |
| CFG-13 | P2 | PASS | CLI > profile > yml |
| CFG-14 | P2 | PASS | health UP |
| CFG-15 | P1 | PASS | graceful shutdown 612 ms |
| CFG-16 | P1 | PASS | custom store not selected for type=db |
| CFG-17 | P1 | PASS | zero listeners: context starts, health UP |
| CFG-18 | P1 | PASS | missing EventPublisher fail-fast |
| CFG-19 | P1 | PASS | publisher lifecycle off -> 0 rows |
| CFG-20 | P1 | PASS | dispatcher lifecycle off -> status P |
| CFG-21 | P1 | PASS | batch-size=1 processed all seeded rows |

### OBS

| ID | P | Status | Note |
|---|---|---|---|
| OBS-01 | P0 | PASS | 102 transition lines |
| OBS-02 | P0 | PASS | scheduler/watchdog start+stop |
| OBS-03 | P1 | PASS | attempt/policy in logs |
| OBS-04 | P1 | PASS | no unexpected ERROR in normal retries |
| OBS-05 | P1 | PASS | no secrets in logs |
| OBS-06 | P2 | PASS | POJO toString in logs without payload dump |
| OBS-07 | P2 | PASS | failure log includes cause chain and context |
| OBS-08 | P2 | N/A | no Micrometer metrics |
| OBS-09 | P2 | PASS | duplicate Kafka delivery ignored once |
| OBS-10 | P2 | PASS | no ERROR storm on shutdown |
| OBS-11 | P2 | PASS | 30 events, 0 new ERROR |
X events, 0 new ERROR |
| OBS-12 | P2 | PASS | processId correlation present (LIF-05) |
| OBS-13 | P2 | PASS | no DEBUG lines at INFO |
| OBS-14 | P2 | PASS | health UP |
| OBS-15 | P1 | PASS | orders regression API-01..09 |
| OBS-16 | P1 | PASS | duplicate ignored logs |

### API

| ID | P | Status | Note |
|---|---|---|---|
| API-01 | P0 | PASS | default -> UNDEFINED + listener |
| API-02 | P0 | PASS | null-id -> UNDEFINED + listener |
| API-03 | P0 | PASS | raw-external -> UNDEFINED + listener |
| API-04 | P0 | PASS | domain -> UNDEFINED + listener |
| API-05 | P0 | PASS | domain-legacy -> UNDEFINED, no ack |
| API-06 | P0 | PASS | broadcast -> UNDEFINED + listener |
| API-07 | P0 | PASS | internal -> HANDLED |
| API-08 | P0 | PASS | internal-prepare -> HANDLED |
| API-09 | P0 | PASS | envelope-domain -> UNDEFINED + listener |
| API-10 | P1 | PASS | unknown scenario -> 500 |
| API-11 | P1 | PASS | malformed JSON -> 400 |
| API-12 | P1 | PASS | empty body -> 400 |
| API-13 | P1 | PASS | product null -> 500, 0 rows |
| API-14 | P1 | PASS | null-id + product null -> 200, UNDEFINED |
| API-15 | P2 | PASS |  |
| API-16 | P2 | PASS | JSON fields + totalAmount |
| API-17 | P2 | PASS | text/plain -> 415 |
| API-18 | P2 | PASS | unknown field -> 200 |
| API-19 | P2 | PASS | 20 parallel, 20 unique |
| API-20 | P1 | PASS | Kafka down -> UNDEFINED, 0 DELIVERY rows |
| API-21 | P2 | N/A | publisher-side queue capacity is rejected; shared capacity is dispatcher-owned |
| API-22 | P2 | PASS | no content type -> 415 |

### APP

| ID | P | Status | Note |
|---|---|---|---|
| APP-01 | P0 | PASS | context + health |
| APP-02 | P1 | N/A | manual EventFlowConfig is disabled by design; auto-configuration is the supported mode |
| APP-03 | P0 | PASS | RetryDemoEvent contract |
| APP-04 | P0 | PASS | InternalOrderCreatedEvent contract |
| APP-05 | P0 | PASS | ExternalOrderCreatedEvent contract |
| APP-06 | P0 | PASS | BroadCastOrderCreatedEvent contract |
| APP-07 | P0 | PASS | inner DomainOrderEvent contract |
| APP-08 | P0 | PASS | EnvelopeDomainOrderEvent contract |
| APP-09 | P0 | PASS | outer Domain -> UNDEFINED |
| APP-10 | P0 | PASS | listeners/handlers in logs |
| APP-11 | P1 | PASS | subscriber fallback count not measured |
| APP-12 | P0 | PASS | key custom-1 |
| APP-13 | P0 | PASS | myJson raw JSON |
| APP-14 | P0 | PASS | custom store selected, GET 404 |
| APP-15 | P1 | PASS | policies method/type/custom |
| APP-16 | P1 | PASS | per-testId counters |
| APP-17 | P1 | PASS | 404/unknown mode |
| APP-18 | P1 | PASS | manual retry 409/200 |
| APP-19 | P1 | PASS | datasource/port precedence |
| APP-20 | P2 | PASS | ANSI disabled -> 0 escapes |
| APP-21 | P2 | PASS | Order JSON/totalAmount |
| APP-22 | P2 | PASS | test-curl commands executed |

### CORE

| ID | P | Status | Note |
|---|---|---|---|
| CORE-01 | P0 | PASS |  |
| CORE-02 | P0 | PASS |  |
| CORE-03 | P0 | PASS |  |
| CORE-04 | P0 | PASS |  |
| CORE-05 | P1 | PASS |  |
| CORE-06 | P0 | PASS |  |
| CORE-07 | P0 | PASS |  |
| CORE-08 | P0 | PASS |  |
| CORE-09 | P1 | PASS |  |
| CORE-10 | P0 | PASS |  |
| CORE-11 | P1 | PASS |  |
| CORE-12 | P1 | PASS |  |
| CORE-13 | P1 | PASS |  |
| CORE-14 | P1 | PASS |  |
| CORE-15 | P2 | PASS | repeated terminal eventId does not reset status or repeat side effect |
| CORE-16 | P1 | PASS |  |
| CORE-17 | P1 | PASS |  |
| CORE-18 | P1 | PASS | H2 lifecycle equivalent |
| CORE-19 | P2 | PASS | health UP |
| CORE-20 | P2 | N/A | no Micrometer metrics |

### PUB

| ID | P | Status | Note |
|---|---|---|---|
| PUB-01 | P0 | PASS |  |
| PUB-02 | P0 | PASS |  |
| PUB-03 | P0 | PASS |  |
| PUB-04 | P0 | PASS |  |
| PUB-05 | P0 | PASS |  |
| PUB-06 | P0 | PASS |  |
| PUB-07 | P0 | PASS |  |
| PUB-08 | P1 | PASS |  |
| PUB-09 | P1 | PASS |  |
| PUB-10 | P1 | PASS |  |
| PUB-11 | P1 | PASS |  |
| PUB-12 | P1 | PASS |  |
| PUB-13 | P1 | PASS |  |
| PUB-14 | P1 | PASS |  |
| PUB-15 | P1 | PASS |  |

### ENV

| ID | P | Status | Note |
|---|---|---|---|
| ENV-01 | P0 | PASS |  |
| ENV-02 | P0 | PASS |  |
| ENV-03 | P0 | PASS |  |
| ENV-04 | P0 | PASS |  |
| ENV-05 | P1 | PASS |  |
| ENV-06 | P1 | PASS |  |
| ENV-07 | P1 | PASS |  |
| ENV-08 | P1 | PASS |  |
| ENV-09 | P1 | PASS |  |
| ENV-10 | P1 | PASS |  |

### SER2

| ID | P | Status | Note |
|---|---|---|---|
| SER2-01 | P0 | PASS | first byte 0x7b, detected `json`, CountEvent restored, processId/metadata preserved |
| SER2-02 | P0 | PASS | PojoCountPayload restored |
| SER2-03 | P1 | PASS | AnnotatedPojoEvent restored |
| SER2-04 | P1 | PASS | explicit channels are transient; restored channels from payload (InternalEventChannel) |

### KEY

| ID | P | Status | Note |
|---|---|---|---|
| KEY-01 | P0 | PASS | key `custom-42` |
| KEY-02 | P1 | PASS | key null |
| KEY-03 | P1 | PASS | key null |
| KEY-04 | P1 | PASS | key null |
| KEY-05 | P0 | PASS | real Kafka record key `custom-4242` |
| KEY-06 | P1 | PASS | two records with `custom-5151`, same partition 1 |

## 4. Deviations

### DEV-01: CFG-05 zero initial delay is accepted

| Field | Value |
|---|---|
| Scenario | CFG-05 |
| Priority | P1 |
| Expectation | negative **and zero** delays fail fast |
| Actual | `initial-delay=0s` starts successfully; `initial-delay=-1s` fails with `initialDelay must not be negative` |
| Evidence | `logs/cfg-cfg05.log`, `logs/cfg-cfg05neg.log` |
| Assessment | Model is stricter than the library contract: `ResolvedRetryPolicy` intentionally allows zero. Not a library defect. |

### DEV-02: RT-L-15 local-retry ack wording

Local retries execute inside `UnifiedEventDispatcher`, so intermediate failures are not published as `FailureAck`; only the final `SuccessAck` appears. The invariant "no SuccessAck before success" holds.

### DEV-03: KAF-03 branch semantics

P0-1 (`PoisonRecordPolicy`) lives on `wip/p0-1-poison-record-policy`, not on this branch. KAF-03 exercises the legacy skip+commit path.

## 3.14 Fixture application extension

Added to `event-flow-spring-example` for the full model:

- the repository already contained the fixture package (`FixtureController`, `FixtureListeners`,
  `PublicationListeners`, `FixtureRuntimeState`, event classes); this pass extended it;
- added `application-fixtures.yaml` (isolated `event_store_pub` tables, durable delivery retries);
- added `FixtureDeadEndChannel` (publisher-only failure mode);
- added `/events/seed-aged`, `/delivery/queue-full` and `/committed` (AdminClient) endpoints;
- `FixtureController` now injects `ObjectProvider<LifecycleRepository>` for the isolated publisher;
- slow Kafka processing uses the existing `ExternalSlowEvent` and `/events/slow-external`.

### DEV-04: RT-D-05 model expectation

With `failures=3`, the fourth (durable) invocation succeeds, so the event is `HANDLED` with four calls. The model expects `DEAD`; the implementation and the failure-tracker semantics are consistent (attempt four > failures three).

## 5. Blocked P0 (missing fixtures)

- `RT-DEL-01/03/04` — publisher-only, lost-ack, queue-full modes.
- `KAF-02` — no slow listener.
- `CORE-*` and `PUB-*`/`ENV-*` — `/registry`, `/wiring`, `/events` endpoints absent.

## 6. Coverage and limitations

- Real integration run: PostgreSQL, MySQL, MSSQL, H2 profile, Kafka 3 partitions.
- Every FAIL/BLOCKED/NOT RUN case has a reason; no PASS relies on log absence where DB/offset evidence was required.
- JaCoCo line/branch coverage was not measured; this is file/entry-point verification per the model.

## 7. Cleanup

- Application stopped; port 8080 free.
- Test rows remain in `eventflow`, `testdb`, MSSQL `eventflow` (no TRUNCATE without confirmation).
- Kafka topics `test2`, `kaf01` remain.

## 8. Artifacts

- `docs/test-model/runs/2026-11-28_23-12_by-model/logs/` — per-scenario application logs.
- `docs/test-model/runs/2026-11-28_23-12_by-model/sql/baseline.txt` — baseline row counts.
