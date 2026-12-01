# Change surface and risks

**Range:** `main...bugfix/fix-defects`
**Scale:** 216 files, `+24081/-1031`; tests — 79 files, `+10117/-97`
**Nature of changes:** major functionality + 26 fixes + 7 fixes found during e2e verification.

---

## 1. Change classes

| Class | What was added/changed | Risk | Main scenarios |
|---|---|---|---|
| New retry architecture | two domains `DELIVERY`/`PROCESSING`, statuses `ACCEPTED`/`DEAD`, `event_retry` | wrong transitions, row hangs, double delivery | `RT-*`, `LIF-*` |
| Ack protocol | `AcceptedAck`, `NoHandlerAck`, retry context in `SuccessAck`/`FailureAck` | lost/substituted ack, stale ack, wrong attempt | `LIF-*`, `RT-*` |
| Schedulers | `DeliveryRetryScheduler`, `ProcessingRetryScheduler`, `RetryWatchdog` | eternal `IN_PROGRESS`, wrong cap, claim race | `RT-D-*`, `RT-DEL-*` |
| Policies | `@RetryPolicy`, named policies, local/durable split, `retryOn`/`noRetryOn` | wrong resolution, fail-fast, name conflict | `RT-L-*`, `CFG-*` |
| Store/DDL | `JdbcEventStore`, `JdbcEventRetryStore`, `LifecycleRepository`, dialects | non-atomicity, schema race, cross-schema | `STO-*`, `LIF-*` |
| Kafka | at-least-once, commit-after-processing, earliest, broadcast | message loss, duplicates, poison pill | `KAF-*` |
| Transactions | `TransactionalEventPublisher`, `TransactionAwareDataSourceProxy` | stuck future, pool starvation | `LIF-09`, `LIF-10` |
| Serialization | legacy `0x7b`, custom serializer, registry | code conflicts, deserialization failure | `SER-*` |
| Spring | conditions, fail-fast, bean order, factory duplicates | wrong context assembly, early consume | `CFG-*` |
| Observability/API | `JsonBuilder`, error chain, metadata validation | invalid JSON, PII, late NPE | `OBS-*` |
| Orders API (example) | 9 `scenario` branches, `Order`, JSON, HTTP errors | wrong event type, rollback, 500 | `API-*`, `OBS-15` |
| Components (example) | listeners, serializer, resolver, custom store, policies | contract/runtime mismatch | `APP-*` |

---

## 2. New functional contour

### 2.1. Statuses

```
PERSISTED:  UNDEFINED (U) — терминальный, без трекинга

MANAGED:
NEW (N) ──publish──► PUBLISHED (P) ──AcceptedAck──► ACCEPTED (A)
  │                       │                            │
  │                       │                            ├──SuccessAck──► HANDLED (H)
  │                       │                            └──FailureAck──► FAILED (F)
  │                       │                                                │
  └──publish fail─────────┴────────────────────────────────────────────────┤
                                                                           │
                                      permanent failure / cap ─────────────┴──► DEAD (D)
```

Key invariants:

- `HANDLED` and `DEAD` are terminal for automatic retry;
- manual retry can resurrect any status;
- `AcceptedAck` must not transition `FAILED` to `ACCEPTED`;
- a late publish-result must not overwrite `ACCEPTED`/`HANDLED`/`DEAD`;
- `PERSISTED` events do not receive delivery-retry.

### 2.2. Retry domains

| Domain | Created | Closed | Table |
|---|---|---|---|
| `DELIVERY` | publish failure or watchdog on `PUBLISHED` | `AcceptedAck` (or processing outcome) | `event_retry` |
| `PROCESSING` | `FailureAck` with `retryable=true` | `SuccessAck`/terminal `FailureAck` | `event_retry` |

A single eventId can have both rows. Delivery yields to processing (`processingOwnsDelivery`) to avoid duplicating the publish.

### 2.3. Schedulers

- `DeliveryRetryScheduler`: selects only `DELIVERY`, does not scan `event_store` by status.
- `ProcessingRetryScheduler`: selects `PROCESSING`, republishes the stored payload, waits for the final ack.
- `RetryWatchdog`: scans `PUBLISHED` (delivery timeout) and `ACCEPTED` (processing timeout), creates/raises retry rows, does not touch `IN_PROGRESS`/`DEAD`.
- Both schedulers use a lease (`ack-timeout`) and optimistic claim.

### 2.4. Policies

- `totalRetries` — total budget after the first attempt;
- `localMaxRetries` — how many of them to perform locally;
- `localRetryCap` — absolute cap of local attempts;
- `0/0` — retry disabled;
- `total == local` — local-only;
- `local == 0` — durable-only;
- `total > local` — mixed mode;
- `retryOn` empty — retry any exception;
- `noRetryOn` always wins over `retryOn`;
- the name `default` is reserved.

---

## 3. Fix registry

| ID | Area | Essence | Main risk | Scenarios |
|---|---|---|---|---|
| F-0001 | Kafka | at-least-once: earliest + commit-after-processing | lost backlog/unprocessed | `KAF-01..04` |
| F-0002 | Transactions | afterCommit must not leave a pending future | HTTP thread hang | `LIF-09`, `LIF-10` |
| F-0003 | Store | concurrent schema initialization | startup failure | `STO-13` |
| F-0004 | Store | Oracle `RAW(16)` | wrong DDL | `STO-11` |
| F-0005 | Store | schema-qualified lookup | cross-schema false positive | `STO-01`, `STO-03`, `STO-13` |
| F-0006 | Serialization | serializer registration conflicts | JSON/legacy replacement | `SER-03..05`, `KAF-10` |
| F-0007 | Broadcast | partial failure is not success | loss in partition | `KAF-05` |
| F-0008 | Spring | `NoEventBeansCondition` without `getBeansOfType` | premature initialization | `CFG-17` |
| F-0009 | Retry | poisoned event must not spin forever | eternal retry | `RT-D-09`, `RT-DEL-06` |
| F-0010 | MySQL | `DATETIME(6)` | microsecond loss/2038 | `STO-02`, `STO-05` |
| F-0011 | Store | narrow duplicate key detection | masking errors | `LIF-12`, `OBS-16` |
| F-0012 | Store | dialect fail-fast | late failure | `CFG-09` |
| F-0013 | MySQL | no `COMMENT ON` | WARN noise | `STO-02` |
| F-0014 | MSSQL | `NVARCHAR` | non-ASCII distortion | `STO-03`, `STO-05` |
| F-0015 | Transport | unified future contract | different error type | `KAF-06` |
| F-0016 | Kafka | `max.request.size=1MB` | client rejection >1MB | `KAF-07`, `SER-09` |
| F-0017 | Transport | retry on `SendResults` failure | loss when queue is full | `RT-DEL-01`, `RT-DEL-02` |
| F-0018 | Kafka | broadcast partition cache | extra locks | `KAF-05` |
| F-0019 | Kafka | bounded close | shutdown hang | `KAF-08` |
| F-0020 | Ack | `processId` in acks | lost correlation | `LIF-05` |
| F-0021 | Ack | INFO for unknown event | ERROR noise | `LIF-07` |
| F-0022 | Ack | cause-cycle protection | hang/huge log | `RT-D-02`, `OBS-07` |
| F-0023 | Lifecycle | store updates outside the IO thread | transport blocking | `LIF-09`, `OBS-11` |
| F-0024 | Logging | control chars escaping | invalid JSON | `SER-10` |
| F-0025 | Logging | null → JSON null | semantics loss | `SER-02`, `SER-14` |
| F-0026 | API | early metadata validation | late NPE | `SER-02`, `LIF-11`, `STO-07` |

---

## 4. Defect registry D-1..D-7

| ID | Essence | Fix | Check |
|---|---|---|---|
| D-1 | `JdbcEventStore` exhausts HikariCP in `afterCommit` | `TransactionAwareDataSourceProxy` | `LIF-10` |
| D-2 | recovery DDL on an aborted PG transaction | savepoint per DDL | `STO-13` |
| D-3 | catalog-fallback breaks MSSQL and gives a PG false positive | `supportsSchemaAsCatalog` | `STO-01`, `STO-03`, `STO-13` |
| D-4 | 0009 semantics in the inactive `EventRetryScheduler` | `PAYLOAD_UNREADABLE` in active schedulers | `RT-D-09`, `RT-DEL-06` |
| D-5 | INFO "unknown event" unreachable | `findById` guard | `LIF-07` |
| D-6 | broadcast channel used `kafka` | `broadcast-kafka` | `KAF-05` |
| D-7 | H2 CME during concurrent DDL | tolerant index re-check | `STO-04` (`BLOCKED`) |

---

## 5. Affected contracts

### 5.1. Public SPI

- `EventPublisher.publish` always returns `CompletableFuture<SendResults>`; synchronous errors must be wrapped.
- `EventDispatcher.dispatch` returns `HandlerResults`, including `duplicate`, `empty`, `partial`, `allFailure`.
- `EventStore`/`EventRetryStore`/`LifecycleRepository` — the transactionality boundary.
- `EventSerializer` — code, name, legacy compatibility.
- `EventKeyResolver` — `none`, `process-id`, `event-type`, `metadata:<name>`, `bean:<name>` strategies.

### 5.2. Configuration contracts

- `event-flow.publisher.lifecycle.retry.*` — publisher-side durable retry.
- `event-flow.dispatcher.processing-retry.*` — listener-side policy.
- `event-flow.dispatcher.processing-retry.policies.*` — named overrides.
- `event-flow.publisher.lifecycle.store.table-name` — `event_store`.
- `event-flow.publisher.lifecycle.retry.table-name` — `event_retry`.
- `event-flow.dispatcher.idempotent.*` — TTL/cache.
- `event-flow.dispatcher.transports[*].capacity` — local queue (dispatcher only).

### 5.3. Incompatibilities/limitations

- `EventRetryScheduler` is marked `@Deprecated`; its semantics have been moved to the active schedulers.
- `EventStore.recordRetryFailure` remains in the SPI for backward compatibility.
- `PERSISTED` events do not receive delivery-retry — this is a contract, not a defect.
- `@RetryPolicy` on a method and `@EventListener(retryPolicy=...)` at the same time — fail-fast.
- A custom `EventStore` is incompatible with durable retry without its own `EventRetryStore`/`LifecycleRepository`.

---

## 6. Surface of the example application

The model covers not only the library but the entire runtime application: 22 Java files and 4 resource files.

| Area | Files/entry points | Scenarios |
|---|---|---|
| Orders API | `OrderController`, `Order`, 9 `scenario` | `API-01..API-22`, `OBS-15` |
| Retry API | `RetryTestController`, `RetryDemoFailureTracker` | `APP-16..APP-18`, `RT-*` |
| Events | `RetryDemoEvent`, `Internal/External/BroadCast`, inner/outer `Domain`, `EnvelopeDomain` | `API-01..API-09`, `APP-03..APP-09` |
| Listeners | `OrderEventListener`, 4 retry-listeners, `EventSubscriber` fallback | `APP-10`, `APP-11`, `APP-15` |
| Infrastructure | `CustomEventStore`, `CustomKafkaKeyResolver`, `MyJsonSerializer` | `APP-12..APP-14` |
| Configuration | `EventFlowConfig`, `application*.yaml`, `application.properties` | `APP-01`, `APP-02`, `APP-19`, `CFG-*` |

**Key correction:** `domain-legacy` publishes the outer `io.github.vovten.eventflow.example.DomainOrderEvent`; there is no listener for it. The expectation is status `UNDEFINED` (`PERSISTED`), **without** lifecycle acks (`shouldSkipLifecycleAck` skips non-`MANAGED`), not `HANDLED` and not `DEAD`. This is reflected in `API-05`, `APP-09`, `SER-07`, `OBS-15`.

The full matrix is in `21-app-coverage.md`. "100%" here means file/entry-point coverage, not line/branch.

---

## 7. What counts as a regression

1. The standard `orders?scenario=default` stopped producing `HANDLED`.
2. A `PERSISTED` event started creating `event_retry`.
3. A `MANAGED` event leaves a retry row after successful processing.
4. `AcceptedAck` transitions `FAILED` to `ACCEPTED`.
5. A late ack rolls back `HANDLED`/`DEAD`.
6. Re-publishing the same eventId resets the terminal status without manual retry.
7. The consumer commits the offset before processing completes.
8. A new consumer group skips the backlog.
9. Auto-DDL on a clean DB fails or creates the table in the wrong schema.
10. A `PERSISTED` event after a publish failure remains in `NEW`/`PUBLISHED` instead of `UNDEFINED`.
11. Shutdown takes more than 5 seconds due to `producer.close`.
12. Logs contain invalid JSON with control characters.

---

## 8. Areas not verifiable in the current environment

| Area | Reason | What is needed |
|---|---|---|
| Oracle e2e | no Oracle | Testcontainers/Oracle XE |
| RabbitMQ | not used by the application | separate fixture |
| Full Kafka commit-after-processing | no slow listener | test-only `SlowExternalListener` |
| Delivery failure on an external MANAGED event | no such event | `ManagedExternalProbeEvent` |
| Metrics | no Micrometer hooks | Micrometer/OTel integration |
| `NoHandlerAck` for `PERSISTED` | status remains `UNDEFINED`, not `DEAD` | contract decision/library fix |
| exactly-once guarantees | not a library contract | not planned |
