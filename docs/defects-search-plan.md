# Defect and flaw search plan for `event-flow` (core + spring) 1.3.1

A methodical campaign to find as-yet unknown defects in the library — not a repetition of those
already fixed (see `docs/defects.md`). The goal of each stage is to produce reproducible defects
in the `docs/defects-<area>.md` format (symptom → cause → fix → test), the path to stabilizing
the library before the next release.

> **Status:** campaign completed. The original reports have been moved to
> `docs/archive/defects-audit-2026-10/`, open defects — to `docs/defects/`.

## Scope and method

- **Scope**: `io.github.vovten:event-flow-core` + `event-flow-spring`, ~110 classes,
  ~15,300 lines, 9 core subsystems + 26 spring autoconfiguration classes.
- **Methods** (combined at each stage):
  1. **Subsystem code audit** — symbol-by-symbol reading, failure checklist (nulls, races, leaks,
     ordering, error-masking, resource lifecycle).
  2. **Hypothesis test** — unit/integration tests reproducing the suspicion
     (AAA, unit tests verify behavior, not implementation).
  3. **Stress/concurrency tests** — races, parallel publication/dispatch,
     store/retry/cleanup concurrency.
  4. **E2E through this application** — real Kafka + Postgres, curl scenarios +
     KafkaProbe + queries to `event_store`.
  5. **Static analysis / compiler warnings** — `-Xlint`, potentially spotbugs
     as a one-off review (we do not add it to the build without agreement).

---

## Stages (in descending order of risk)

### 1. Lifecycle pipeline: publisher ↔ store ↔ retry ↔ ack (highest risk)

**Classes**: `EventLifecyclePublisher`, `EventLifecycleDispatcher`, `EventRetryScheduler`,
`EventCleanupScheduler`, `LifecycleResolver`, `AckHandler`, `SuccessAck/FailureAck`.

**Hypotheses to check:**

- Retry loop: sorting of "stuck" events, `updated_at` cutoff, race with cleanup
  (cleanup may delete an event that retry has just re-published →
  "zombie" events without history rows).
- Retry batch quantum: `maxRetries` counter under simultaneous auto and manual retries
  (ADR-0002 mentions a double retry layer).
- Wrapping raw events in `Envelope` (fix `d95171f`): behavior of raw `TraceableEvent`
  with null `eventId()`, double `pubSrv` metadata, duplicate events on re-publication.
- `EventCleanupScheduler` vs retry scheduler: race during cleanup + intervals/UTC time zones.
- Statuses: `N/U/P/H` — is there a picture with `FAILURE` ack on a non-covering stack; what
  happens on a rejected FailureAck (loop Fail ack → Failure → Fail?).

**Outcome**: `docs/defects-lifecycle.md` + regression tests in the library.

### 2. Storage: JDBC store, DDL, dialects, UTC

**Classes**: `JdbcEventStore`, `SchemaInitializer`, `StoredEventMapper`, `UuidType`,
`SqlDialect` + 5 dialects, `InMemoryEventStore` (prototype for tests — verify the semantics).

**Hypotheses:**

- UUID types (Postgres `uuid`/Oracle `RAW(16)`/SQL Server `UNIQUEIDENTIFIER`):
  loss/truncation/byte swap of MSB/LSB (SQL Server, GUID byte order).
- UTC conversion of timestamp columns on different dialects (check on H2/Postgres).
- Column sizes (`varchar(512)` for `event_type`, `TEXT` for payload): how will large
  payloads (msgpack-serialized) behave on Oracle `CLOB` vs MySQL `LONGTEXT`.
- Validation of identifiers in `table-name` (the example uses a
  schema-qualified name `myschema.event_store` — escaping/injections).
- Pagination of "old" events for retry: `LIMIT/OFFSET` vs the number of returned rows.
- Index `idx_event_store_status` vs the working cleanup/retry query — after the table grows
  beyond 1 million rows (see 657K in tests), performance problems are possible.

**Outcome**: `docs/defects-store.md` + an integration test on Postgres (by analogy with
JdbcEventStore Tests).

### 3. Dispatch stack and idempotency

**Classes**: `UnifiedEventDispatcher`, `IdempotentEventDispatcher`, `EventDispatcherBuilder`,
`HandlerResult(s)`, backlog/parallelism; spring wrappers of registrars.

**Hypotheses:**

- Idempotency by `TraceableEvent.eventId()`: what about raw non-traceable events
  (not Envelope) — duplicate processing? What about re-dispatch via retry (same eventId)?
- Deduplication race ("Race Condition Tests" covers AtomicInteger; check
  keys/background, memory limits — unbounded growth of the idempotency cache?).
- Backpressure (there are tests): queue quantum, behavior on silent handler closure
  (without an exception) — is the status of a half-completed dispatch lost.
- Re-delivery to a single handler (broadcast + transport → same handler = double
  processing). Behavior with multiple subscribers of the same event type.
- Delivery order in broadcast: "all partitions" vs global order; can one expect
  external/internal channels not to mix.

**Outcome**: `docs/defects-dispatch.md`.

### 4. Serialization boundary (json/msgpack, safety)

**Classes**: `JsonEventSerializer`, `MsgPackEventSerializer`, `EventTypeRegistry`,
`EventPolymorphicTypeValidator`, "Secure Deserialization" tests.

**Hypotheses:**

- `@class` polymorphism: round-trip for `Envelope` payloads with nested collections
  (List<Map<String,Object>> — Jackson does not preserve types), record types, enum,
  `LocalDateTime`/`Instant`, `UUID`.
- Allowed packages (`allowed-event-packages`): can the check be bypassed (subpackages,
  similar names `com.example` vs `com.example2`, prefix name matching).
- MsgPack: type registration, closing byte sources (`Lexer/Parser` resources).
- Cycles and self-reference in payload — StackOverflowError instead of a clear Exception?
- Payload > JVM heap: size literals, behavior of large strings.

**Outcome**: `docs/defects-serialization.md`.

### 5. Kafka transports (outgoing/incoming) and resource contracts

**Classes**: `AbstractKafkaOutTransport`, `KafkaOutTransport`,
`BroadcastKafkaOutTransport`, `EventKeyResolver(Builder)`, `KafkaInTransport`,
transport factories of the spring layer.

**Hypotheses:**

- Keys: the resolver throws an exception — swallowed (found in Defect 2); check
  the logging level and fail-flow on metadata keys.
- Broadcast: a static partition list fixed at startup — new partitions
  after rebalance/expansion do not receive copies (stale list).
- Record metadata (headers): are user headers lost during broadcast?
- KafkaInTransport: ack mode, offset rewinds on exceptions in dispatch (reprocessing
  without an infinite loop), DLT scenarios are absent.
- Double producer configuration: `enable.idempotence` on top of a small `max.in.flight`
  — ordering/latency, non-trivial interactions.

**Outcome**: `docs/defects-kafka.md`.

### 6. Configuration and Spring autoconfiguration

**Classes**: `EventFlowProperties`, all `*Configuration`, `NoEventBeansCondition`,
transport factories.

**Hypotheses:**

- `ConditionalOn...` conditions: conflict of duplicate `bean:` resolver beans (custom
  resolver + default — who wins; check with multiple `EventKeyResolver`).
- Deprecated constructors (see `80a6704`): which of them actually come alive without
  spring-boot-starter (classpath differences).
- Config validation at startup: `key: metadata:product-id` on broadcast + lifecycle
  disabled — warn/error?
- "Full" `disabled` mode (there is `EventFlowDisabledAutoConfigurationTest`): does not
  create pools/threads — background thread leak due to a false positive.
- Retry configuration: disabling `retry.enabled` → the scheduler does not start, but accumulated
  stuck events remain without retry (as in Defect 1 — "enabled by default").

**Outcome**: `docs/defects-spring-config.md`.

### 7. API contracts and Java semantics (overloads, generics, default methods)

**Classes**: `EventPublisher` + `DefaultEventBuilder`, `Event`/`TraceableEvent`/
`AbstractTraceableEvent`, `Envelope`.

**Hypotheses:**

- Remnants of the "overload trap": `publish(UUID, T)` where T is Event; `publishEnvelope`
  for data collected by the user; Envelope auto-docking.
- `Envelope.of(null)` / `Envelope` inside `Envelope` (protection already exists, check
  the reaction upward); is there data loss with `Envelope.of` with default types.
- Consistency of the `eventId` UUID in `prepare()` vs raw publish (when and where the
  event identity is generated).
- A non-bean class (POJO) without a no-arg constructor during deserialization — clear errors.

**Outcome**: an addition to `docs/defects-lifecycle.md` or a separate `defects-api.md`.

### 8. Observability, logs, metrics

**Classes**: `LoggingEventPublisher/Dispatcher`, `EventLogUtils`, `JsonBuilder`.

**Hypotheses:**

- Data leak logs: is the payload printed in full (PII) at Error levels?
- `JsonBuilder` — correct escaping of Cyrillic/special characters; log behavior on
  Windows (CP1251).
- No metrics (micrometer) — a remark, not a defect; record it in AD-insight for the FAQ.

**Outcome**: `docs/defects-observability.md` (a small hot zone).

---

## Protocol for each defect (the format works — defects.md 1–3)

Each found defect is documented as a separate section in `docs/defects-<area>.md`:

```markdown
## N 🔴/🟠/🟡 Short title
### Symptoms — log/status output, visible from outside
### Cause — exact location (class/method/symptom line), JLS references
### Reproduction — minimal scenario (test, curl, SQL/Kafka)
### How to fix — option A (library) + B (workaround) with compatibility notes
```

Criticality: 🔴 data loss/storm/unavailability, 🟠 feature broken, 🟡 UX/reliability.

## Execution and output order

| Stage | Area | Time estimate |
|--------|------|----------------|
| 1 | Lifecycle | 1–2 sessions |
| 2 | Store/DB | 1 session |
| 3 | Dispatch | 1 session |
| 4 | Serialization | 1 session |
| 5 | Kafka | 1–2 sessions |
| 6 | Spring-config | 1 session |
| 7 | API contracts | 0.5 session |
| 8 | Observability | 0.5 session |

**Progress criteria:** each stage concludes with a written docs file (even if
there are no defects — "checked, clean") and complementary tests in the library repository,
verifying the fixes and areas. After everything — a summary `docs/defects-summary.md`
(summary table) and, optionally, release notes.
