# Event Flow — Architecture, Design and Security Review

- **Status:** Informational (review)
- **Date:** 2026-11-28
- **Reviewed commit:** `4d9352c` (`fix(channel): convert a synchronous transport throw into a failed result`)
- **Branch:** `bugfix/fix-defects`
- **Scope:** `event-flow-core`, `event-flow-spring`, `README.md`, `CHANGELOG.md`, `docs/adr`, CI workflows
- **Method:** static code review, configuration and documentation inspection, targeted test execution
- **Reviewer:** AI-assisted architecture review

> This document is an assessment, not a specification. It records observed strengths,
> risks and concrete recommendations. Nothing here changes the public API by itself.
>
> Moved from the `event-flow` repository to the verification application, where it is kept
> next to the test-model documentation. It targets the `event-flow` library.

---

## Executive summary

Event Flow is a Java 21 / Spring Boot 3.5 framework for event-driven applications.
It provides in-JVM and Kafka channels, an optional durable lifecycle store with
two-domain retry, ack-based delivery tracking, idempotency and JSON/MessagePack
serialization. The project is small but unusually disciplined: versioned changelog,
ADR, CVE-pinned transitive dependencies, Checkstyle, JaCoCo and a large test suite.

The architecture is sound and the main security vector (deserialization) is
explicitly defended. The remaining risks are mostly operational and data-protection
related rather than structural.

| Area | Score | One-line verdict |
|---|---|---|
| Architecture | 8.5 / 10 | Clean layering, strong extension points; global static state is the main smell |
| Design and code quality | 8.0 / 10 | Immutable models, fail-fast validation, excellent Javadoc; lifecycle is complex |
| Security | 7.0 / 10 | Deserialization is well defended; PII handling, ack trust and poison-pill policy need work |
| Reliability | 8.0 / 10 | Kafka offset semantics and two-domain retry are well thought out; dedup is best-effort |
| Documentation | 9.0 / 10 | README, ADR and CHANGELOG are thorough; README is monolithic and some links drift |
| Maturity and ecosystem | 6.0 / 10 | Young project, single maintainer, no public production track record, limited observability |
| **Overall** | **~7.8 / 10** | Strong engineering foundation for its class; not yet enterprise-grade operationally |

Key takeaways:

1. The framework occupies a useful niche between Spring `ApplicationEvent` and a full
   CQRS/ES stack such as Axon, and it is closer to Spring Modulith than to a simple
   in-process bus.
2. The biggest architectural liability is process-global mutable state
   (`EventTypeRegistry` and static executors), not the layering.
3. The biggest security gap is not code execution but data exposure: payloads are
   logged and persisted without field-level redaction, and lifecycle acks are trusted
   by metadata rather than authenticated.
4. Poison pills are intentionally skipped and their offsets committed. This is
   documented, but it is silent data loss unless a DLQ is added.

---

## 1. Scope and method

### 1.1 What was reviewed

- Core modules: channels, transports, dispatcher, publisher, lifecycle, stores,
  serialization, registries, retry policies.
- Spring module: auto-configuration, property binding, lifecycle and dispatcher wiring.
- Repository artifacts: `pom.xml`, `CHANGELOG.md`, `README.md`, `docs/adr/0004-two-domain-event-retry.md`.
- CI workflows under `.github/workflows`.

### 1.2 What was not done

- No full test-suite run. A targeted test was executed to validate the reviewed
  working tree (see Section 10).
- No load, chaos or penetration testing.
- No review of downstream consumers or real production deployments.

### 1.3 Size indicators

- Two Maven modules: `event-flow-core`, `event-flow-spring`.
- Approximately 150 main classes.
- Approximately 1,190 `@Test` methods across 121 test files.
- No `TODO`/`FIXME`/`XXX`/`HACK` markers in Java sources.

---

## 2. Product positioning

Event Flow targets teams that want more than an in-process Spring event bus but do not
want the full weight of Axon (aggregates, sagas, event sourcing, token stores).

It offers:

- A uniform `EventChannel` abstraction over a local queue and Kafka.
- Annotation- and interface-based handlers (`@EventListener`, `EventSubscriber`).
- Optional lifecycle tracking with a durable store, acknowledgement events and
  scheduled retries.
- A two-domain retry model that separates **delivery** retries from **processing**
  retries (`docs/adr/0004-two-domain-event-retry.md`).
- JSON and MessagePack serialization with a polymorphic type allowlist.

It does not offer:

- Command/query buses, aggregates, sagas or event sourcing.
- A managed outbox with CDC semantics (the lifecycle store is an in-application,
  outbox-like mechanism, not a database-log-based one).
- Built-in authentication/authorization or a security model for ack channels.

---

## 3. Architecture

### 3.1 Layering and dependency flow

The core follows a clean inward dependency direction:

```text
Event (domain contract)
  -> EventChannel (routing)
     -> OutTransport (delivery)
        -> broker / local queue

InTransport (receipt)
  -> EventDispatcher (orchestration)
     -> EventHandlerRegistry (lookup)
        -> EventHandler (application code)
```

Cross-cutting concerns are applied as decorators:

- `RetryEventPublisher` wraps an `EventPublisher`.
- `EventLifecyclePublisher` wraps an `EventPublisher`.
- `IdempotentEventDispatcher` and `LoggingEventDispatcher` wrap an `EventDispatcher`.

The core module has no Spring dependency; Spring wiring lives entirely in
`event-flow-spring`. This is a correct and valuable boundary.

### 3.2 Patterns and extension points

- **Decorator:** publishers and dispatchers.
- **Builder:** `EventPublisherBuilder`, `EventDispatcherBuilder` with a typed chain.
- **Composite:** `CompositeEventHandlerRegistry`.
- **Strategy:** `RetryClassifier`, `EventKeyResolver`, `LifecycleResolver`, `EventSerializer`.
- **SPI:** `EventStore`, `EventRetryStore`, `InTransportFactory`, `OutTransport`.

Extension points are interface-based and injected, which makes the framework testable
and adaptable. This is the strongest part of the architecture.

### 3.3 Strengths

- Clean separation of concerns between routing, delivery, dispatch, persistence and
  serialization.
- Multi-database support through `SqlDialect` and `UuidType`
  (H2, MySQL, Oracle, PostgreSQL, SQL Server).
- A detailed and internally consistent lifecycle state machine documented in ADR-0004.
- Transport contract hardening in `AbstractEventChannel`: synchronous throws and
  `null` futures from an `OutTransport` are converted into failed `SendResult`s
  instead of escaping the publisher (commit `4d9352c`).

### 3.4 Concerns

1. **Process-global mutable state.**
   - `EventTypeRegistry` is a static allowlist shared by the whole JVM. Its `clear()`
     method is package-private and marked "intended for testing", which confirms the
     global-state problem.
   - Static executors are used in several places:
     - `RetryEventPublisher.DELAYER`
     - `EventLifecyclePublisher.STORE_UPDATER` (`newCachedThreadPool`, unbounded)
     - `TransactionalEventPublisher.DEFERRED_EXECUTOR` (`newCachedThreadPool`, unbounded)
   These cannot be injected, bounded or shut down by the application, and they are
   shared across Spring contexts in the same JVM.

2. **`Event` is a fat interface.**
   `event-flow-core/.../event/Event.java` mixes the domain contract with Jackson
   annotations (`@JsonTypeInfo(use = Id.CLASS)`), routing (`channels()`), lifecycle
   (`lifecycle()`) and legacy JSON conversion (`asJson()`). This violates SRP and
   couples the wire format to the domain type.

3. **`ChannelEventPublisher.publish` is not fully isolated per channel.**
   It builds `CompletableFuture.allOf(...).thenApply(...)` and catches only
   `EventPublisherConfigException`. If a custom channel returns an exceptionally
   completed future, the aggregate future fails and results from other channels are
   lost. `AbstractEventChannel` already handles this correctly; the publisher should
   mirror that isolation.

4. **`DefaultLocalQueueProvider` keys queues by transport name.**
   Two channels using a transport named `local-queue` can silently share one queue.
   This is an ambiguity worth documenting or validating.

### 3.5 Architecture score: 8.5 / 10

Deductions are for global state and the fat `Event` contract, not for the layering.

---

## 4. Design and code quality

### 4.1 Strengths

- **Immutability:** `Envelope`, `SendResult`, `RetryTask` and `ResolvedRetryPolicy`
  are records or final classes with defensive copies.
- **Fail-fast validation:** constructors reject invalid configuration; unknown store
  types, duplicate transport factories and missing service names fail at startup.
- **Honest Javadoc:** contracts and limitations are documented, for example
  `IdempotentEventDispatcher` explicitly states at-least-once semantics and the
  per-instance cache, and `TransactionalEventPublisher` documents the deadlock trap.
- **Modern Java:** records, pattern-matching `switch`, virtual threads and
  `CompletableFuture` are used idiomatically.
- **Quality gates:** Checkstyle 13.4.0 and a JaCoCo line-coverage minimum of 60%.
- **Test depth:** security, concurrency and defect-regression tests are present
  (for example `SecureDeserializationTest` and `EventChannelTest`).

### 4.2 Concerns

- **Lifecycle complexity.** The durable path adds `event_store` and `event_retry`
  tables, seven statuses, four ack types, two schedulers, a watchdog and a lease.
  This is justified by ADR-0004, but it is heavy for simple consumers. The fact that
  the feature is disabled by default (`event-flow.enabled: false`) mitigates this.
- **Custom duration parsing.** `RetryPolicyResolver` implements its own duration
  parser. It works, but a documented grammar or standard parser would reduce edge cases.
- **Naming consistency.** Most names are good; a few are noisy or misleading. For
  example, `EventFlowProperties` is a very large nested configuration class.
- **Documentation drift.** ADR-0004 links to `../plans/adr-0004-implementation-plan.md`
  and references defect documents that are not present in `docs/`. The README is
  comprehensive but monolithic at roughly 81 KB.
- **Observability.** The framework logs extensively but does not ship Micrometer
  metrics. Retry backlog, ack timeouts and dead-letter counts are only visible in logs.

### 4.3 Design and code quality score: 8.0 / 10

---

## 5. Security

### 5.1 Deserialization (good)

- `EventPolymorphicTypeValidator` restricts polymorphic types to an allowlist of
  packages and classes.
- `Class.forName(className, false, loader)` is used, so static initializers are not
  triggered during type resolution.
- A bounded Caffeine cache (`maximumSize(10_000)`) avoids repeated lookups without
  unbounded growth.
- The same validator is applied to both wire deserialization and persisted payloads
  (`EventUtils`).

This is the correct defense against Jackson gadget-chain attacks, and it is the most
important security control in the project.

### 5.2 Wire format (medium risk)

`Event` and the `Envelope` payload both use `@JsonTypeInfo(use = Id.CLASS)`. This
embeds Java fully-qualified class names in the wire format.

Consequences:

- Refactoring a package or class name breaks wire compatibility.
- The allowlist must be expanded for every domain package, which increases the
  trusted surface.
- The logical type name is coupled to the implementation.

Recommendation: move to `Id.NAME` with explicit `@JsonTypeName` values or a registry
that maps stable logical names to classes.

### 5.3 SQL (low risk)

All values are bound through `PreparedStatement`. Table names, however, are
interpolated into SQL and DDL via `String.formatted(...)` in `JdbcEventStore`,
`JdbcEventRetryStore` and `SchemaInitializer`. The value comes from configuration,
not from end-user input, so this is not a direct injection vector. It is still a
hardening gap: validate identifiers against `^[A-Za-z_][A-Za-z0-9_]*$` before use.

### 5.4 Secrets and transport security (acceptable)

- No hardcoded credentials were found in `event-flow-core`, `event-flow-spring` or
  the configuration files.
- Kafka TLS/SASL settings are delegated to user-supplied `Properties`. This is a
  reasonable library decision, but secure defaults and documentation should be explicit.

### 5.5 PII and logging (medium risk)

- `LoggingEventDispatcher` logs event payloads (truncated).
- `EventLifecyclePublisher` persists payloads as JSON in the event store.
- `excluded-events` and `max-payload-length` exist, but there is no field-level
  redaction or masking.

For domains with personal data, this is the most likely compliance problem.
Recommendation: support redaction annotations or a pluggable payload sanitizer for
both logging and persistence.

### 5.6 Ack trust (medium risk)

`AckHandler` filters acknowledgements by the `originalService` metadata field, but
that field is not authenticated. Any producer able to write to the ack channel can
forge a `SuccessAck` or `FailureAck`.

Recommendation: either document that ack channels must be trusted and isolated, or
sign acknowledgements and verify the signature on the consumer side.

### 5.7 Resource limits and DoS (medium risk)

- No framework-level message-size limit; the framework relies on Kafka client limits.
- Static `newCachedThreadPool` executors are unbounded.
- The retry table and event store can grow without a built-in retention policy
  beyond the documented cleanup job.

### 5.8 Supply chain and CI (medium risk)

- Transitive dependencies are pinned under known CVEs, which is a strong practice.
- CI runs on `main` only and does not include OWASP dependency-check, SAST or SBOM
  generation.
- `mirror.yml` performs `git push --force --all` to a mirror on every push. The
  embedded SSH host key is a public host key, not a secret, but force-pushing a
  mirror is an operational risk worth revisiting.

### 5.9 Security summary

| Area | Rating | Note |
|---|---|---|
| Deserialization | Good | Allowlist plus no class initialization |
| Wire format | Medium | `Id.CLASS` couples FQCN to the wire contract |
| SQL | Low | Values parameterized; identifiers interpolated |
| Secrets | Good | No hardcoded credentials found |
| PII | Medium | No field-level redaction for logs or storage |
| Ack trust | Medium | Metadata-based filtering, not authenticated |
| Resource limits | Medium | Unbounded static executors, no message-size limit |
| Supply chain / CI | Medium | CVE pinning present; no SAST/SBOM/dependency-check |

**Security score: 7.0 / 10**

---

## 6. Reliability and operations

### 6.1 Strengths

- **At-least-once delivery** is documented consistently. Offsets are committed only
  after processing, with per-partition ordering, bounded commit timeouts and rebalance
  callbacks (`KafkaInTransport`, `KafkaOffsetCommitter`).
- **Two-domain retry** separates delivery from processing, with local retries, durable
  retries, jitter, backoff, hard caps, leases and stale-ack guards.
- **Poison-pill handling** is explicit: tombstones and `EventSerializationException`
  records are skipped and their offsets committed, while other errors block the
  partition rather than silently losing data (`KafkaRecordDelivery`).
- **Idempotency** is implemented with an in-flight future cache and a TTL cache,
  avoiding duplicate concurrent handling within one instance.

### 6.2 Gaps

- **Idempotency is per-instance and in-memory.** After a restart or in a cluster,
  duplicates can still reach handlers. The code documents this, but the "durable"
  branding should be read as "durable retry", not "exactly-once processing".
- **Poison pills are dropped without a DLQ.** This is a deliberate trade-off, but it
  is data loss for the affected record.
- **Static executors** complicate shutdown and resource isolation.
- **No built-in metrics.** Retry backlog, ack timeouts and dead-letter counts require
  custom instrumentation.

**Reliability score: 8.0 / 10**

---

## 7. Comparison with alternatives

| Alternative | Model | Stronger than Event Flow | Weaker than Event Flow |
|---|---|---|---|
| Spring `ApplicationEvent` / `@EventListener` | In-JVM bus | Maturity, zero setup, ecosystem | No transports, durable retry, lifecycle or Kafka integration |
| Spring Modulith | Event publication registry, republish incomplete, externalization | Spring integration, module verification, reputation | No multi-channel transport abstraction, two-domain retry or ack model |
| Spring Cloud Stream | Binder abstraction (Kafka, RabbitMQ) | Flexible bindings, ecosystem | No lifecycle store or retry orchestration; heavier configuration |
| Axon Framework | CQRS/ES: command/event/query buses, aggregates, sagas, tracking processors | Full DDD/CQRS/ES, maturity, token store | Much heavier; Event Flow is lighter and does not require event sourcing |
| Debezium + transactional outbox | CDC from the database log | Strongest delivery guarantee, no dual-write | Requires database/binlog infrastructure; Event Flow is simpler in-app |
| Kafka Streams | Stream-processing DSL | Powerful stream processing | Different purpose; not an event-bus abstraction |
| Apache Camel | Integration and EIP | Huge connector set | Heavy, different focus |
| Guava EventBus / MBassador | In-JVM pub/sub | Simplicity | No durability, transports or lifecycle |

Positioning: Event Flow is a Spring-friendly, multi-transport bus with optional
outbox-like lifecycle tracking and two-domain retry. Its closest competitor is
Spring Modulith, with Debezium's outbox as the stronger-guarantee alternative.

---

## 8. Scoring summary

| Criterion | Score |
|---|---|
| Architecture | 8.5 / 10 |
| Design and code quality | 8.0 / 10 |
| Security | 7.0 / 10 |
| Reliability | 8.0 / 10 |
| Documentation | 9.0 / 10 |
| Maturity and ecosystem | 6.0 / 10 |
| **Overall** | **~7.8 / 10** |

The project is well above average for an OSS framework in engineering discipline.
The gap to "enterprise-grade" is operational: observability, DLQ, PII handling and
ack trust.

---

## 9. Recommendations

### P0 — security and correctness

1. Replace `@JsonTypeInfo(use = Id.CLASS)` with `Id.NAME` and stable logical type
   names, or at minimum replace package-prefix trust with an explicit class allowlist.
2. Add a dead-letter queue for poison pills, or make skip-versus-block configurable
   instead of always committing the offset.
3. Validate SQL identifiers (`table-name`) against `^[A-Za-z_][A-Za-z0-9_]*$` before
   interpolating them into SQL or DDL.
4. Sign lifecycle acknowledgements, or document the ack channel as a trusted boundary
   and remove the implication that `originalService` is an authorization check.
5. Add field-level redaction or a pluggable sanitizer for logged and persisted payloads.

### P1 — reliability and operations

6. Make static executors (`STORE_UPDATER`, `DEFERRED_EXECUTOR`, `DELAYER`) injectable,
   bounded and shut down cleanly.
7. Make `EventTypeRegistry` instance-scoped, or at least resettable, to isolate Spring
   contexts and tests.
8. Handle per-channel exceptional futures in `ChannelEventPublisher`, mirroring
   `AbstractEventChannel`, so one failed channel does not discard other results.
9. Add Micrometer metrics for retry backlog, ack timeouts, dead-letter counts and
   processing duration.
10. Add OWASP dependency-check and SBOM generation to CI; review the force-push
    mirror workflow.

### P2 — design and documentation

11. Split the README into focused guides and restore the referenced `docs/defects/`
    and implementation-plan documents.
12. Consider separating routing, lifecycle and Jackson metadata from the domain
    `Event` contract (for example, an `EventMetadata` companion type).
13. Add per-handler durable isolation, already listed as deferred in ADR-0004.
14. Remove the duplicate SLF4J provider from the test classpath.

---

## 10. Verification notes

- `EventChannelTest` was executed with Maven on Java 21:
  - **Tests run: 6, Failures: 0, Errors: 0, Skipped: 0.**
  - The WARN stack traces in the output are expected: the tests exercise failing and
    `null`-returning transports.
- The working tree is clean; the previously uncommitted channel fix is commit
  `4d9352c`.
- The test classpath currently contains two SLF4J providers (Logback and
  `slf4j-simple`), which produces a startup warning. This is test hygiene, not a
  runtime issue.

---

## Appendix A — Reviewed components

Core:

- Channels: `AbstractEventChannel`, `BroadcastEventChannel`, `ExternalEventChannel`,
  `InternalEventChannel`.
- Dispatchers: `UnifiedEventDispatcher`, `IdempotentEventDispatcher`,
  `LoggingEventDispatcher`, `EventDispatcherBuilder`.
- Publishers: `ChannelEventPublisher`, `RetryEventPublisher`, `EventPublisherBuilder`,
  `DefaultRetryClassifier`.
- Lifecycle: `EventLifecyclePublisher`, `AckHandler`, `DeliveryRetryScheduler`,
  `ProcessingRetryScheduler`, `RetryWatchdog`, `RetrySchedulerSupport`,
  `EventLifecycleDispatcher`.
- Stores: `JdbcEventStore`, `JdbcEventRetryStore`, `SchemaInitializer`,
  `RetrySchemaInitializer`, `InMemoryEventStore`, `SqlDialect`, `UuidType`.
- Serialization: `JsonEventSerializer`, `MsgPackEventSerializer`,
  `EventSerializerFactory`, `EventPolymorphicTypeValidator`, `EventTypeRegistry`,
  `EventUtils`.
- Transports: `KafkaOutTransport`, `AbstractKafkaOutTransport`, `KafkaInTransport`,
  `KafkaRecordDelivery`, `KafkaOffsetCommitter`, `KafkaConsumerProperties`,
  `LocalQueueOutTransport`, `LocalQueueInTransport`, `DefaultLocalQueueProvider`.
- Registries: `EventHandlerRegistry`, `CompositeEventHandlerRegistry`,
  `EventListenerRegistry`, `SpringEventListenerRegistry`, `SpringEventSubscriberRegistry`.
- Retry: `RetryPolicy`, `ResolvedRetryPolicy`, `RetryPolicyResolver`, `FailureKind`,
  `RetryKind`, `RetryMetadata`.

Spring:

- `EventFlowProperties`, `EventFlowAutoConfiguration`, `SerializerConfiguration`,
  `LifecycleConfiguration`, `DispatcherConfiguration`, `TransactionalEventPublisher`.

## Appendix B — Evidence index

- `pom.xml` — Java 21, Spring Boot 3.5.16, Jackson 2.22.3, Checkstyle 13.4.0,
  JaCoCo minimum 0.60.
- `CHANGELOG.md` — 1.4.0 additions: `EventKeyResolver`, ack types,
  `EventStatus.ACCEPTED`/`DEAD`, named retry policies, local/durable retry split.
- `docs/adr/0004-two-domain-event-retry.md` — delivery/processing boundary, ack
  contracts, leases, watchdog.
- `event-flow-core/.../event/Event.java` — `@JsonTypeInfo(use = Id.CLASS)`.
- `event-flow-core/.../event/Envelope.java` — payload `@JsonTypeInfo(use = Id.CLASS)`.
- `event-flow-core/.../serialization/EventTypeRegistry.java` — static allowlist and
  package-private `clear()`.
- `event-flow-core/.../publisher/ChannelEventPublisher.java` — `allOf(...).thenApply`
  and the single `EventPublisherConfigException` catch.
- `event-flow-core/.../transport/incoming/kafka/KafkaRecordDelivery.java` — tombstone
  and poison-pill skip with offset commit.
- `event-flow-core/.../lifecycle/store/db/JdbcEventRetryStore.java` — table-name
  interpolation via `formatted(...)`.
- `event-flow-core/.../publisher/RetryEventPublisher.java` and
  `event-flow-core/.../lifecycle/EventLifecyclePublisher.java` — static executors.
- `event-flow-spring/.../publisher/TransactionalEventPublisher.java` — static
  `DEFERRED_EXECUTOR`.
- `.github/workflows/maven.yml`, `.github/workflows/mirror.yml` — CI scope and mirror
  force-push.
