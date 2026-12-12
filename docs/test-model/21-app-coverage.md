# Application coverage: 100% of files and entry points

**Date:** 2026-11-16
**Application:** `event-flow-spring-example` 0.0.1
**Library:** `event-flow` 2.0.0 (transactional outbox, `OUT-*`); earlier scenarios were authored against 1.4.0

---

## 1. What "100%" means

In this model, **100%** means:

- every runtime file of the application (`src/main/java` + `src/main/resources`) has at least one scenario;
- every public entry point (HTTP endpoint, listener, Kafka consumer, scheduler, bean contract, configuration key) is checked by a scenario or explicitly marked `BLOCKED`/`UNIT-ONLY`;
- for every scenario, an observable oracle is defined (HTTP, DB, Kafka, log, unit-assert).

This is **not** JaCoCo line/branch coverage. Instrumental coverage was not run; line/branch percentages are not claimed. Report wording: "100% file/entry-point coverage of the test model", not "100% code coverage".

---

## 2. Summary

| Metric | Value |
|---|---:|
| Java files in `src/main/java` | 24 |
| Resource files in `src/main/resources` | 4 |
| Total files | 28 |
| Files with at least one scenario | 28 |
| File coverage | 100% |
| Leaf configuration keys with a scenario | all (see §4a) |
| Scenario IDs (all documents) | 262 (unique IDs observed in the 2026-12-06 full run) |
| Of these, Orders API | 22 (`API-01..22`) |
| Of these, application components | 22 (`APP-01..22`) |
| Of these, dispatcher backpressure | 9 (`BP-01..09`) |
| Of these, Kafka backpressure | 3 (`BP-KAF-01..03`) |
| `BLOCKED` by environment/code | 1 main: `APP-02` (manual config); plus fixture gaps |

---

## 3. Java file matrix

| # | File | Role | Scenarios | Status |
|---:|---|---|---|---|
| 1 | `com/custom/BroadCastOrderCreatedEvent.java` | broadcast + internal event | `API-06`, `APP-06`, `KAF-05` | E2E |
| 2 | `.../CustomEventStore.java` | custom `EventStore` | `APP-01`, `APP-14` | E2E + fail-fast |
| 3 | `.../CustomKafkaKeyResolver.java` | Kafka key `custom-<orderId>` | `APP-12`, `KAF-09`, `API-03` | Unit + E2E |
| 4 | `.../CustomRetryPolicyDeclaration.java` | named custom policy | `APP-15`, `RT-L-06`, `RT-D-04` | E2E |
| 5 | `.../CustomRetryPolicyDemoListener.java` | listener with custom policy | `APP-15`, `RT-L-06` | E2E |
| 6 | `.../DomainOrderEvent.java` | outer legacy event | `API-05`, `APP-09`, `SER-07` | E2E (`UNDEFINED`, without ack) |
| 7 | `.../event/DomainOrderEvent.java` | inner annotated event | `API-04`, `APP-07`, `APP-11`, `SER-07` | E2E |
| 8 | `.../event/EnvelopeDomainOrderEvent.java` | envelope event | `API-09`, `APP-08`, `SER-13` | E2E |
| 9 | `.../event/ExternalOrderCreatedEvent.java` | external `PERSISTED` | `API-01`, `API-02`, `APP-05`, `RT-DEL-02` | E2E |
| 10 | `.../EventFlowApplication.java` | Spring Boot entry | `APP-01`, `CFG-01`, `CFG-02` | E2E |
| 11 | `.../EventFlowConfig.java` | manual config (commented out) | `APP-02` | `BLOCKED (manual)` |
| 12 | `.../event/InternalOrderCreatedEvent.java` | internal `MANAGED` | `API-07`, `API-08`, `APP-04` | E2E |
| 13 | `.../event/RetryDemoEvent.java` | retry demo event | `APP-03`, `RT-L-01`, `RT-D-01` | E2E |
| 14 | `.../MethodPolicyRetryDemoListener.java` | method-level policy | `APP-15`, `RT-L-04`, `RT-D-05` | E2E |
| 15 | `.../MyJsonSerializer.java` | serializer code=3 | `APP-13`, `SER-03`, `KAF-10` | Unit + E2E |
| 16 | `.../OrderController.java` | Orders API | `API-01..API-22`, `OBS-15` | E2E + unit |
| 17 | `.../OrderEventListener.java` | all listeners + subscriber | `APP-10`, `APP-11`, `API-04..API-09` | E2E |
| 18 | `.../Order.java` | domain model | `API-15`, `API-16`, `APP-21` | Unit + E2E |
| 19 | `.../RetryDemoFailureTracker.java` | per-testId failures | `APP-16`, `RT-L-01` | Unit + E2E |
| 20 | `.../RetryDemoListener.java` | default listener | `APP-03`, `RT-L-01`, `RT-D-01` | E2E |
| 21 | `.../RetryTestController.java` | retry API | `APP-17`, `APP-18`, `RT-L-*`, `RT-D-*` | E2E |
| 22 | `.../TypePolicyRetryDemoListener.java` | type-level policy | `APP-15`, `RT-L-05`, `RT-D-03` | E2E |
| 23 | `.../OutboxFixtureController.java` | outbox commit/rollback/duplicate/crash fixtures | `OUT-01..OUT-07` | E2E (+`kill -9`) |
| 24 | `.../BackpressureFixtureController.java` | dispatcher burst + origin-timing fixtures | `BP-01..BP-09` | E2E (BLOCKED until library rebuild) |

---

## 4. Resource matrix

| # | File | What is covered | Scenarios |
|---:|---|---|---|
| 1 | `application.yaml` | profiles, retry, channels, dispatcher, lifecycle, logging | `CFG-01..CFG-17`, `APP-19` |
| 2 | `application-durable.yaml` | durable overrides, `local=0`, scheduler, ack-timeout | `CFG-02`, `APP-01`, `RT-D-*`, `RT-DEL-*` |
| 3 | `application.properties` | datasource, port, app name, precedence | `APP-19`, `CFG-03`, `STO-01..03` |
| 4 | `test-curl.txt` | manual smoke checklist | `APP-22` |

---

## 4a. Configuration key matrix (`application.yaml` + `application-durable.yaml`)

Every leaf runtime configuration key has a scenario or an explicit mark.

| Key | Scenario |
|---|---|
| `event-flow.enabled` | `CFG-18` |
| `event-flow.publisher.enabled` | `CFG-17` (unit, condition), `CFG-18` (context) |
| `publisher.transactional` | `LIF-09`, `LIF-10` |
| `publisher.retry.enabled` | `RT-DEL-01` |
| `publisher.retry.max-attempts` | `RT-DEL-01`, `KAF-06` |
| `publisher.logging.enabled` | `OBS-13` |
| `publisher.logging.log-levels.*` | `OBS-13`, `OBS-01` |
| `publisher.lifecycle.enabled` | `CFG-19` |
| `publisher.lifecycle.service-name` | `CFG-11`, `APP-17` |
| `publisher.lifecycle.store.type` | `CFG-09`, `APP-14`, `CFG-16` |
| `publisher.lifecycle.store.table-name` | `STO-01`, `LIF-13` |
| `publisher.lifecycle.store.auto-init-schema` | `STO-13`, `CFG-01` |
| `publisher.lifecycle.cleanup.enabled` | `LIF-13`, `CFG-12` |
| `publisher.lifecycle.cleanup.max-age` | `LIF-14` |
| `publisher.lifecycle.cleanup.interval` | `LIF-13` |
| `publisher.lifecycle.retry.interval` | `RT-DEL-03`, `RT-D-17` |
| `publisher.lifecycle.retry.ack-timeout` | `RT-DEL-03`, `RT-DEL-04` |
| `publisher.lifecycle.retry.batch-size` | `CFG-21` |
| `publisher.outbox-enabled` | `OUT-01..OUT-07` (default `true`), `OUT-06` (legacy `false`) |
| `publisher.lifecycle.retry.new-event-timeout` | `OUT-03`, `OUT-04` |
| `fixture.outbox.biz-table` (fixtures only) | `OUT-01..OUT-07` |
| `publisher.lifecycle.retry.table-name` | `LIF-13`, `STO-01` |
| `...retry.delivery.enabled` | `CFG-01`, `CFG-02`, `RT-DEL-01` |
| `...retry.delivery.max-retries` | `RT-DEL-07` |
| `...retry.delivery.retry-delay` | `RT-DEL-03` |
| `...retry.delivery.require-accepted-ack` | `RT-DEL-05` |
| `...retry.processing.enabled` | `CFG-02`, `RT-D-01` |
| `...retry.processing.max-attempts` | `RT-D-07` |
| `...retry.processing.default-delay` | `RT-D-01` |
| `...retry.processing.max-delay` | `RT-D-01` |
| `publisher.channels[0]` (internal, local-queue) | `API-07` |
| `publisher.channels[1]` (external, kafka) | `API-01`, `KAF-01` |
| `...channels[1].servers` | `API-20` |
| `...channels[1].topics` | `KAF-01` |
| `...channels[1].serialization` (`myJson`) | `SER-03`, `APP-13` |
| `...channels[1].key` (`bean:customKafkaKeyResolver`) | `KAF-09`, `APP-12` |
| `publisher.channels[2]` (broadcast, broadcast-kafka) | `API-06`, `KAF-05` |
| `dispatcher.enabled` | `API-21` |
| `dispatcher.listener-packages` | `APP-10`, `CFG-17` |
| `dispatcher.deserialization.allowed-event-packages` | `SER-06` |
| `dispatcher.idempotent.enabled` | `OBS-16` |
| `dispatcher.logging.enabled` | `OBS-13` |
| `dispatcher.logging.log-levels.*` | `OBS-13` |
| `dispatcher.lifecycle.enabled` | `CFG-20` |
| `dispatcher.processing-retry.enabled` | `CFG-20`, `RT-L-01` |
| `...retry.local-retry-cap` | `RT-L-09` |
| `...retry.local-max-retries` | `RT-L-02`, `CFG-02` (`0`) |
| `...retry.total-retries` | `RT-L-02`, `CFG-02` (`4`) |
| `...retry.initial-delay` | `RT-L-13` |
| `...retry.multiplier` | `RT-L-13` |
| `...retry.max-delay` | `RT-D-01` |
| `...retry.jitter` | `RT-L-13`, `RT-L-14` |
| `...retry.policies.custom-order-policy.*` | `RT-L-06`, `CFG-04` |
| `dispatcher.thread-pool.concurrency-limit` | `BP-01..BP-09` |
| `dispatcher.thread-pool.overload-policy` | `BP-06..BP-09` |
| `dispatcher.transports[0]` (local-queue) | `API-21`, `BP-01..BP-09` |
| `dispatcher.transports[1]` (kafka, topics, servers, consumer-group) | `KAF-01`, `CFG-07`, `CFG-08`, `BP-KAF-*` |
| `...transports[1].max-in-flight-records-per-partition` | `BP-KAF-01`, `BP-KAF-02` |
| `...transports[1].max-buffered-records-per-partition` | `BP-KAF-01`, `BP-KAF-02` |
| durable: `retry.interval`, `ack-timeout` | `RT-DEL-03/04`, `RT-D-17` |
| durable: `delivery.enabled/max-retries/...` | `RT-DEL-*` |
| durable: `processing.enabled/max-attempts/...` | `RT-D-*` |
| durable: `total-retries=4`, `local-max-retries=0` | `CFG-02`, `RT-D-03` |
| `server.port` | `APP-19` |
| `spring.application.name` | `APP-19` |
| `logging.level.*` | `OBS-13` |
| `spring.datasource.*` | `STO-01..03`, `APP-19` |
| `spring.output.ansi.enabled` (binding) | `APP-20` |

**Total:** all leaf keys of both yaml files have a scenario; the `properties` file — `APP-19`.

---

## 5. Entry point coverage

### 5.1. HTTP

| Entry point | File | Scenarios |
|---|---|---|
| `POST /api/orders/createOrder` | `OrderController` | `API-01..API-22` |
| `POST /api/retry-tests` | `RetryTestController` | `APP-17`, `RT-L-01..18` |
| `GET /api/retry-tests/{eventId}` | `RetryTestController` | `APP-17`, `RT-D-08` |
| `POST /api/retry-tests/{eventId}/retry` | `RetryTestController` | `APP-18`, `RT-D-10`, `RT-D-11`, `RT-D-13` |

### 5.2. Events / listeners

| Entry point | Scenarios |
|---|---|
| `RetryDemoEvent` + 4 listeners | `RT-L-01..18`, `RT-D-01..17`, `APP-15`, `APP-16` |
| `InternalOrderCreatedEvent` | `API-07`, `API-08`, `APP-04` |
| `ExternalOrderCreatedEvent` | `API-01`, `API-02`, `API-20`, `APP-05` |
| `BroadCastOrderCreatedEvent` | `API-06`, `KAF-05`, `APP-06` |
| inner `DomainOrderEvent` | `API-04`, `APP-07`, `APP-11`, `SER-07` |
| outer `DomainOrderEvent` | `API-05`, `APP-09` (no-handler, without ack) |
| `EnvelopeDomainOrderEvent` | `API-09`, `APP-08`, `SER-13` |
| `OrderEventListener` 5 methods | `APP-10` |
| `EventSubscriber.onEvent(Event)` | `APP-11` |

### 5.3. Infrastructure contracts

| Contract | Scenarios |
|---|---|
| `CustomEventStore` selection | `APP-14`, `CFG-15` |
| `MyJsonSerializer` codec | `APP-13`, `SER-03`, `SER-04` |
| `CustomKafkaKeyResolver` | `APP-12`, `KAF-09` |
| `RetryDemoFailureTracker` | `APP-16` |
| method/type/custom policies | `APP-15`, `RT-L-04..06`, `RT-D-03..05` |
| `EventFlowConfig` manual | `APP-02` (`BLOCKED`) |
| `application.*` precedence | `APP-19` |

---

## 6. Explicit coverage limitations

| Limitation | What is not covered | Status |
|---|---|---|
| `EventFlowConfig` commented out | manual wiring, Kafka `test`/`test2`, `allowPackage` | `BLOCKED (manual config)` |
| No slow listener | commit-after-processing window | `BLOCKED (fixture)` |
| No failing external listener | delivery-retry for external MANAGED | `BLOCKED (fixture)` |
| No MANAGED external event | full external delivery-retry | `BLOCKED (fixture)` |
| No acks injection | stale/foreign ack | `BLOCKED (fixture)` |
| No H2/Oracle | H2/Oracle dialects | `BLOCKED (no DB)` |
| ~~No Micrometer~~ | retry metrics | `OBS-08` now checks `eventflow.publish.failures` (was N/A) |
| JaCoCo was not run | line/branch coverage | `NOT MEASURED` |

---

## 6a. Semantic finding: no-handler for `PERSISTED`

`domain-legacy` publishes the outer `example.DomainOrderEvent` (`PERSISTED`, channels internal+external). There is no listener. According to the 1.4.0 code:

1. `EventLifecyclePublisher` stores the event with status `UNDEFINED`.
2. `EventLifecycleDispatcher.shouldSkipLifecycleAck` returns `true` for any event with `lifecycle != MANAGED` (second condition: `lifecycleResolver.resolve(event) != MANAGED`).
3. Therefore **no ack is published at all** — neither `AcceptedAck`, nor `NoHandlerAck`, nor `SuccessAck`/`FailureAck`.
4. `UnifiedEventDispatcher` only logs at DEBUG: `No handlers found for event: ...`.
5. Result: status `U`, `event_retry` empty, the no-handler path is "silent".

This is **not** `DEAD/NO_HANDLER` and not `NoHandlerAck`. If the contract requires a dead-letter for PERSISTED without a listener — this is a defect/limitation (P1). Scenario `API-05` records the actual behavior; `LIF-04` checks the MANAGED case, where `DEAD/NO_HANDLER` is reachable.

---

## 7. Completeness criteria

- [ ] 22/22 Java files are present in §3.
- [ ] 4/4 resource files are present in §4.
- [ ] Every HTTP endpoint is in §5.1.
- [ ] Every event/listener is in §5.2.
- [ ] Every leaf configuration key is in §4a.
- [ ] `domain-legacy` = `UNDEFINED`, without ack; not `HANDLED`, not `DEAD`.
- [ ] All `BLOCKED` have a reason and an alternative.
- [ ] The report states "file/entry-point coverage", without claiming 100% line/branch.
