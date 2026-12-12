# Traceability: fixes, defects, ADR → scenarios

**Purpose:** prove that every fix `F-0001..F-0026`, defect `D-1..D-7` and section `ADR-0004` has a check or is explicitly marked as `BLOCKED`/`NOT APPLICABLE`.

---

## 1. Fix matrix

| ID | Fix | Scenarios | Coverage status |
|---|---|---|---|
| F-0001 | KafkaInTransport: at-least-once, manual commit | `KAF-01`, `KAF-02`, `KAF-04`, `RT-DEL-05` | E2E + fixture gap for the commit-window |
| F-0002 | TransactionalEventPublisher: afterCommit connection starvation | `LIF-09`, `LIF-10`, `STO-07` | E2E |
| F-0003 | SchemaInitializer: concurrent schema init | `STO-13`, `STO-01/02/03` (startup) | E2E (PG); MySQL/MSSQL startup |
| F-0004 | Oracle UUID DDL: `RAW(16)` | `STO-11` | `BLOCKED (no Oracle)` |
| F-0005 | Schema-qualified `tableExists` | `STO-01`, `STO-03`, `STO-13` | E2E |
| F-0006 | EventSerializerFactory: explicit override + legacy routing | `SER-03`, `SER-04`, `SER-05`, `KAF-10` | E2E + unit |
| F-0007 | Broadcast: partial failure is not success | `KAF-05` | E2E |
| F-0008 | NoEventBeansCondition: bean definitions without instantiation | `CFG-17` | `UNIT-ONLY` |
| F-0009 | Poisoned retry payloads: no eternal loop | `RT-D-02`, `RT-D-09`, `RT-DEL-06` | E2E |
| F-0010 | MySQL `DATETIME(6)` microseconds | `STO-02`, `STO-05` | E2E |
| F-0011 | `isDuplicateKey`: only real unique violations | `LIF-12`, `OBS-16`, `STO-09` | Partial (needs duplicate fixture) |
| F-0012 | Fail-fast dialect detection | `CFG-09`, `STO-04` | E2E |
| F-0013 | MySQL `COMMENT ON` noise removed | `STO-02`, `OBS-11` | E2E |
| F-0014 | MSSQL `NVARCHAR` short text | `STO-03`, `STO-05` | E2E |
| F-0015 | Unified future contract for out-transports | `KAF-06` | `UNIT-ONLY` |
| F-0016 | Producer `max.request.size` = 1MB | `KAF-07`, `SER-09` | E2E |
| F-0017 | RetryEventPublisher: retry on `isAllFailure` | `RT-DEL-01`, `RT-DEL-02` | E2E |
| F-0018 | Broadcast partition metadata cache | `KAF-05` | E2E |
| F-0019 | Bounded `producer.close` + fetch docs | `KAF-08` | E2E |
| F-0020 | Acks preserve `processId` | `LIF-05` | `BLOCKED (observability fixture)` |
| F-0021 | AckHandler: unknown event at INFO | `LIF-07`, `OBS-04` | E2E |
| F-0022 | Error chain: depth limit + cycle protection | `RT-D-02`, `OBS-07` | E2E/SQL |
| F-0023 | Store updates off transport thread | `LIF-09`, `OBS-11` | E2E |
| F-0024 | JsonBuilder: control characters | `SER-10` | E2E/unit |
| F-0025 | JsonBuilder: null not empty string | `SER-02`, `SER-14` | E2E |
| F-0026 | DefaultEventBuilder: metadata validation | `SER-02`, `LIF-11`, `STO-07` | E2E |

**Total:** 26/26 have a scenario; 20 E2E-available, 4 block/unit, 2 partial.

---

## 2. Defect matrix

| ID | Defect | Scenarios | Status |
|---|---|---|---|
| D-1 | HikariCP starvation in afterCommit | `LIF-10`, `STO-01/02/03` | E2E |
| D-2 | Schema init recovery after abort (PG) | `STO-13` | E2E |
| D-3 | Catalog fallback: PG schema / MSSQL `dbo` | `STO-01`, `STO-03`, `STO-13` | E2E |
| D-4 | `PAYLOAD_UNREADABLE` only in the dead class | `RT-D-09`, `RT-DEL-06` | E2E |
| D-5 | INFO path for unknown event unreachable | `LIF-07` | E2E |
| D-6 | broadcast channel uses `kafka` instead of `broadcast-kafka` | `KAF-05` | E2E |
| D-7 | H2 flaky init (CME) | `STO-04` | `BLOCKED (no H2)` |

**Total:** 6/7 E2E; D-7 is not reproducible in the current environment.

---

## 3. ADR-0004 → scenarios

| ADR section | Checks |
|---|---|
| Two retry domains (`DELIVERY`/`PROCESSING`) | `RT-L-*`, `RT-D-*`, `RT-DEL-*` |
| `total-retries` / `local-max-retries` | `RT-L-01..09`, `RT-D-01..05` |
| Per-method / per-type policies | `RT-L-11..16`, `RT-D-03..05` |
| `retryOn` / `noRetryOn` / permanent failure | `RT-L-10..12`, `RT-D-06` |
| Backoff + jitter | `RT-L-13`, `RT-L-14`, `RT-D-01`, `RT-D-08` |
| Durable scheduling | `RT-D-01..05`, `RT-D-17` |
| Ack lifecycle | `LIF-01..08`, `LIF-16..17`, `RT-DEL-09..10` |
| `AcceptedAck` semantics | `RT-DEL-05`, `RT-DEL-09`, `RT-DEL-10`, `LIF-16` |
| Watchdog | `RT-DEL-03`, `RT-DEL-04` |
| Poison payload | `RT-D-09`, `RT-DEL-06`, `SER-05` |
| Cleanup | `LIF-13`, `LIF-14`, `RT-D-16` |
| Manual retry | `RT-D-10`, `RT-D-11`, `LIF-15` |
| Manual retry flag bridge | `RT-MF-01..10` |
| Idempotency / duplicates | `OBS-16`, `KAF-05`, `LIF-12` |
| Transport | `KAF-01..11` |
| Store | `STO-01..13` |
| Serialization | `SER-01..14` |
| Configuration | `CFG-01..21` |
| Application coverage | `API-01..22`, `APP-01..22`, `21-app-coverage.md` |

---

## 3a. Application → scenarios

| Group | Files/inputs | Scenarios |
|---|---|---|
| Orders API | `OrderController`, `Order`, 9 scenario | `API-01..API-22` |
| Retry API | `RetryTestController`, `RetryDemoFailureTracker` | `APP-16..APP-18` |
| Events | `RetryDemoEvent`, `Internal/External/BroadCast`, inner/outer `Domain`, `EnvelopeDomain` | `APP-03..APP-09`, `API-01..API-09` |
| Listeners | `OrderEventListener`, 4 retry listeners, `EventSubscriber` fallback | `APP-10`, `APP-11`, `APP-15` |
| Infrastructure | `CustomEventStore`, `CustomKafkaKeyResolver`, `MyJsonSerializer` | `APP-12..APP-14` |
| Configuration | `EventFlowConfig`, `application*.yaml`, `application.properties`, `test-curl.txt` | `APP-01`, `APP-02`, `APP-19`, `APP-20`, `APP-22` |
| Outbox fixtures | `OutboxFixtureController`, `CountEvent` (reused), `FixtureListeners.onCount` | `OUT-01..OUT-07` |

**100% file/entry-point coverage:** 23/23 Java + 4/4 resources; see `21-app-coverage.md`. This is not line/branch coverage.

**Correction on `PERSISTED`:** `ExternalOrderCreatedEvent`, inner/outer `DomainOrderEvent`,
`BroadCastOrderCreatedEvent`, `EnvelopeDomainOrderEvent` have lifecycle `PERSISTED`.
The listener may execute, but lifecycle acks are not published, so the terminal
status is `UNDEFINED`, not `HANDLED`. For the outer `DomainOrderEvent` there is no listener —
`UNDEFINED` without `NoHandlerAck`. Scenarios: `API-01..API-09`, `APP-07..APP-11`,
`SER-07`, `SER-13`, `OBS-15`.

---

## 3b. Outbox → scenarios

| Plan requirement (`event-flow-outbox-implementation-plan.md` §5) | Scenario |
|---|---|
| commit of the business transaction persists the event atomically | `OUT-01` |
| rollback: the event is not published and not stored | `OUT-02` |
| crash after commit before dispatch (`kill -9`, post-commit delay hook) → watchdog delivers | `OUT-03` |
| fresh `NEW` is not recovered before `new-event-timeout` | `OUT-04` |
| non-transactional path is unchanged | `OUT-05` |
| outbox vs legacy wiring; legacy crash window loses the event | `OUT-06` |
| duplicate eventId inside a business transaction on PostgreSQL does not abort it | `OUT-07` |
| step-5 upsert-capability (`saveOrIgnore` / `ON CONFLICT`) | `OUT-08` |
| load measurement (optional, k6 smoke) | not in this model; `testing/load-tests/` |

---

## 3c. Dispatcher backpressure → scenarios

| Plan requirement (`event-flow-dispatcher-backpressure-plan.md` §5) | Scenario |
|---|---|
| pile bounded; first attempt not submitted without a permit | `BP-01` (behavioral: completion waves at `limit=4`) |
| publisher receives queue-full when the queue overflows | `BP-02` |
| only the transport calling thread is blocked | `BP-03` |
| permit released and reusable (no leak in backoff) | `BP-04` |
| behavior without `concurrency-limit` is unchanged | `BP-05` |
| startup diagnostics for limit/policy; `limit=0` WARN | `BP-06` |
| `REJECT` never blocks the poll loop, `OVERLOAD` marker, no retry-budget spend | `BP-07` |
| `REJECT` does not amplify via local retries | `BP-08` |
| `REJECT` requires a positive limit (fail-fast) | `BP-09` |
| Kafka regression under a limit (no rebalance; optional REJECT) | `BP-KAF-01`, `BP-KAF-02`, `BP-KAF-03`; base regression `KAF-*` (`14-kafka-transport.md`) |
| load shape above handler throughput (k6) | `testing/load-tests/k6/backpressure.js`; deterministic oracle — `BP-01`/`BP-02` |

> `BP-01`/`BP-02`/`BP-06..09` are `BLOCKED` until the library is rebuilt from
> `e698bea`+`19bfbf2` (see `26-dispatcher-backpressure.md`). The harness detects
> the capabilities from the fat-jar and records the reason.

---

## 4. Gaps and risks

### 4.1. Fixture gaps

| Gap | Affected scenarios | Impact |
|---|---|---|
| No slow listener | `KAF-02`, `RT-DEL-04` | cannot prove commit-after-processing |
| No failing external listener | `RT-DEL-02` (full) | PERSISTED is checked only via publish failure |
| No MANAGED external event | `RT-DEL-01` (alternative) | internal event is used |
| No acks injection | `LIF-06`, `LIF-16`, `LIF-17`, `RT-D-14` | stale/foreign ack not verified by E2E |
| No second listener for all-failure | `LIF-03` | partial/all-failure distinction is incomplete |
| No H2 | `STO-04`, D-7 | H2 dialect not verified |
| No Oracle | `STO-11`, F-0004 | UUID DDL not verified |
| No counter of successful listeners | `LIF-02`, `LIF-03` | partial success is proven indirectly |

### 4.2. Observability

- `processId` is not included in standard transition logs → `LIF-05` `BLOCKED`.
- Micrometer metrics exist (`eventflow.publish.failures`, ADR-0005) → `OBS-08`
  is a real check since 2026-12-12; a 404 was a configuration artifact
  (`management.endpoints.web.exposure.include` unset), not a missing metric.
- No MDC/traceId → cross-service correlation `BLOCKED`.

### 4.3. Environment constraints

- Kafka consumer-group offsets cannot be checked via `kafka-consumer-groups.sh`; use AdminClient/logs.
- `event_store`/`event_retry` in the example may contain data from previous runs; clean before P0.
- `application.yaml` is already modified; do not overwrite.
- `test-curl.txt` may contain manual commands; do not overwrite.

---

## 5. Minimal mandatory set (P0)

If time is short, execute:

1. `RT-L-01`, `RT-L-02`, `RT-L-05`, `RT-L-11`, `RT-L-16`.
2. `RT-D-01`, `RT-D-02`, `RT-D-03`, `RT-D-09`.
3. `RT-DEL-01`, `RT-DEL-02`, `RT-DEL-03`.
4. `LIF-01`, `LIF-02`, `LIF-09`, `LIF-10`, `LIF-13`.
5. `KAF-01`, `KAF-03`, `KAF-05`, `KAF-07`, `KAF-08`.
6. `STO-01`, `STO-02`, `STO-03`, `STO-13`.
7. `SER-01`, `SER-03`, `SER-04`, `SER-09`.
8. `CFG-01`, `CFG-02`, `CFG-03`, `CFG-04`.
9. `OBS-01`, `OBS-04`, `OBS-05`, `OBS-11`, `OBS-15`.
10. `API-01`, `API-04`, `API-05`, `API-06`, `API-07`, `API-13`, `API-20`.
11. `APP-01`, `APP-09`, `APP-10`, `APP-12`, `APP-13`, `APP-14`, `APP-17`.
12. `OUT-01`, `OUT-02`, `OUT-03`, `OUT-04`, `OUT-07`.

This covers the critical invariants, most P0 fixes and all runtime files of the application.

---

## 6. Completeness criteria

- [ ] Every `F-0001..F-0026` is in the matrix.
- [ ] Every `D-1..D-7` is in the matrix.
- [ ] Every `BLOCKED` has a reason and an alternative (unit/manual).
- [ ] Every `OUT-*` has a verdict; the crash window is proven by a real `kill -9`, not by log absence.
- [ ] No scenario without an expected result.
- [ ] No PASS without log/SQL/HTTP evidence.
- [ ] The P0 set is executable in one run without fixture improvements (except those noted).
- [ ] 22/22 Java files and 4/4 resource files of the application are in `21-app-coverage.md`.
- [ ] `domain-legacy` is checked as `UNDEFINED`, without ack (not `DEAD`, not `HANDLED`).
- [ ] The report states "file/entry-point coverage", without 100% line/branch.
