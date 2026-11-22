# Scenarios: runtime core — listeners, registry, decorators

**Scope:** annotated listeners, interface subscribers, handler registry composition,
publisher/dispatcher decorator chains, idempotency, ack transitions, and fixture
infrastructure.
**Profile:** `fixtures` (`--spring.profiles.active=fixtures`) unless stated otherwise.
**Covers:** `SpringEventListenerRegistry`, `SpringEventSubscriberRegistry`,
`CompositeEventHandlerRegistry`, `TransactionalEventPublisher`, `EventLifecyclePublisher`,
`EventLifecycleDispatcher`, `LoggingEventDispatcher`, `IdempotentEventDispatcher`,
`AckHandler`, and the H2/actuator profiles.

> All fixture endpoints live under `/api/fixture` and exist only with the
> `fixtures` profile. They are intentionally separate from the normal example API.

---

## 1. Scenario matrix

| ID | P | Check | Input | Expectation |
|---|---|---|---|---|
| CORE-01 | P0 | annotated listener discovery | `GET /registry/count` | `FixtureListeners` is registered |
| CORE-02 | P0 | interface subscriber discovery | `GET /registry/domain` | both annotation and `EventSubscriber` handlers found |
| CORE-03 | P0 | multi-handler registry | `GET /registry/multi-fail` | two handler entries |
| CORE-04 | P0 | all-failure re-execution | `POST /events/multi-fail?failures=1` | both handlers succeed on attempt 2 |
| CORE-05 | P1 | partial-failure isolation | `POST /events/partial-fail?failures=1` | healthy handler once, failing handler twice |
| CORE-06 | P0 | MANAGED no handler | `POST /events/no-handler` | `DEAD`, `NO_HANDLER` details |
| CORE-07 | P0 | publisher decorator chain | `GET /wiring` | outermost publisher is lifecycle/transactional |
| CORE-08 | P0 | dispatcher decorator chain | `GET /wiring` | outermost dispatcher is lifecycle |
| CORE-09 | P1 | duplicate idempotency | two publishes with the same eventId | one side effect |
| CORE-10 | P0 | NEW → ACCEPTED → HANDLED | seed + `accepted` + `success` ack | `ACCEPTED`, then `HANDLED` |
| CORE-11 | P1 | late failure does not roll back | seed `HANDLED` + `failure` | stays `HANDLED` |
| CORE-12 | P1 | foreign-service ack ignored | seed `NEW` + success with `other-service` | stays `NEW` |
| CORE-13 | P1 | terminal FailureAck | seed `NEW` + `retryable=false` | `FAILED` |
| CORE-14 | P1 | NoHandlerAck injection | seed `PUBLISHED` + `no-handler` | `DEAD` |
| CORE-15 | P2 | repeated publish of terminal eventId | publish the same id twice | terminal status is not reset |
| CORE-16 | P1 | slow listener ACCEPTED | `POST /events/slow?delayMs=3000` | `ACCEPTED` during processing, then `HANDLED` |
| CORE-17 | P1 | hanging listener release | `POST /events/hang` + `/hang/release` | `ACCEPTED` → `HANDLED` |
| CORE-18 | P1 | H2 profile lifecycle | app on `h2` profile | `HANDLED` |
| CORE-19 | P1 | actuator health | `GET /actuator/health` | `UP` |
| CORE-20 | P2 | metrics availability | `GET /actuator/metrics` | no custom metrics → N/A |

---

## 2. Procedures

### CORE-01. Annotated listener discovery

```bash
curl -s http://localhost:8080/api/fixture/registry/count
```

Expected: a non-empty list containing `FixtureListeners`.

### CORE-02. Interface subscriber discovery

```bash
curl -s http://localhost:8080/api/fixture/registry/domain
```

`OrderEventListener` is both an annotated listener and an `EventSubscriber` for
`DomainOrderEvent`; the registry must return both registrations.

### CORE-03. Multi-handler registry

```bash
curl -s http://localhost:8080/api/fixture/registry/multi-fail
```

Expected: two handler entries from the two `@EventListener(MultiFailEvent.class)`
methods.

### CORE-04. All-failure re-execution

```bash
curl -s -X POST 'http://localhost:8080/api/fixture/events/multi-fail?failures=1'
curl -s http://localhost:8080/api/fixture/state
```

Both handler-specific success counters must be `1`, and the event must be `HANDLED`.

### CORE-05. Partial-failure isolation

```bash
curl -s -X POST 'http://localhost:8080/api/fixture/events/partial-fail?failures=1'
curl -s http://localhost:8080/api/fixture/state
```

The healthy handler runs once; the failing handler succeeds after its second
invocation. The event must be `HANDLED`; no `SuccessAck` may appear before the
retry succeeds.

### CORE-06. MANAGED no handler

```bash
curl -s -X POST http://localhost:8080/api/fixture/events/no-handler
curl -s http://localhost:8080/api/fixture/store/<eventId>
```

Expected: `DEAD` with `No handler resolved for event type: ...`.

### CORE-07/CORE-08. Decorator chains

```bash
curl -s http://localhost:8080/api/fixture/wiring
```

The publisher class must be a lifecycle/transactional decorator, not the raw
publisher. The dispatcher class must be `EventLifecycleDispatcher`, which wraps
the logging/idempotent chain.

### CORE-09. Duplicate idempotency

```bash
EVENT_ID=$(curl -s -X POST 'http://localhost:8080/api/fixture/events/count?marker=dup' | jq -r .eventId)
curl -s -X POST "http://localhost:8080/api/fixture/events/repeat?eventId=$EVENT_ID&marker=dup&count=2"
curl -s http://localhost:8080/api/fixture/state
```

Expected: `count:dup` is `1` (or the second delivery is logged as a duplicate and
has no second side effect).

### CORE-10. NEW → ACCEPTED → HANDLED

```bash
EVENT_ID=$(curl -s -X POST 'http://localhost:8080/api/fixture/events/seed?status=NEW' | jq -r .eventId)
curl -s -X POST "http://localhost:8080/api/fixture/acks/accepted?eventId=$EVENT_ID"
curl -s -X POST "http://localhost:8080/api/fixture/acks/success?eventId=$EVENT_ID"
```

Expected: `ACCEPTED`, then `HANDLED`.

### CORE-11. Late failure does not roll back

```bash
EVENT_ID=$(curl -s -X POST 'http://localhost:8080/api/fixture/events/seed?status=HANDLED' | jq -r .eventId)
curl -s -X POST "http://localhost:8080/api/fixture/acks/failure?eventId=$EVENT_ID&retryable=false"
```

Expected: status remains `HANDLED`.

### CORE-12. Foreign-service ack is ignored

```bash
EVENT_ID=$(curl -s -X POST 'http://localhost:8080/api/fixture/events/seed?status=NEW' | jq -r .eventId)
curl -s -X POST "http://localhost:8080/api/fixture/acks/success?eventId=$EVENT_ID&service=other-service"
```

Expected: status remains `NEW`.

### CORE-13. Terminal FailureAck

```bash
EVENT_ID=$(curl -s -X POST 'http://localhost:8080/api/fixture/events/seed?status=NEW' | jq -r .eventId)
curl -s -X POST "http://localhost:8080/api/fixture/acks/failure?eventId=$EVENT_ID&retryable=false"
```

Expected: `FAILED`.

### CORE-14. NoHandlerAck injection

```bash
EVENT_ID=$(curl -s -X POST 'http://localhost:8080/api/fixture/events/seed?status=PUBLISHED' | jq -r .eventId)
curl -s -X POST "http://localhost:8080/api/fixture/acks/no-handler?eventId=$EVENT_ID"
```

Expected: `DEAD`.

### CORE-15. Repeated terminal eventId

```bash
EVENT_ID=$(curl -s -X POST 'http://localhost:8080/api/fixture/events/count?marker=terminal' | jq -r .eventId)
# wait for HANDLED
curl -s -X POST "http://localhost:8080/api/fixture/events/repeat?eventId=$EVENT_ID&marker=terminal&count=1"
```

Expected: status is not reset to `NEW` and the side effect is not repeated.

### CORE-16. Slow listener is ACCEPTED

```bash
EVENT_ID=$(curl -s -X POST 'http://localhost:8080/api/fixture/events/slow?delayMs=3000' | jq -r .eventId)
sleep 1
curl -s http://localhost:8080/api/fixture/store/$EVENT_ID
sleep 3
curl -s http://localhost:8080/api/fixture/store/$EVENT_ID
```

Expected: `ACCEPTED` during the sleep, `HANDLED` after.

### CORE-17. Hanging listener release

```bash
EVENT_ID=$(curl -s -X POST 'http://localhost:8080/api/fixture/events/hang' | jq -r .eventId)
sleep 2
curl -s http://localhost:8080/api/fixture/store/$EVENT_ID
curl -s -X POST http://localhost:8080/api/fixture/hang/release
```

Expected: `ACCEPTED`, then `HANDLED` after release.

### CORE-18. H2 profile lifecycle

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8085 --spring.profiles.active=h2
```

```bash
curl -s -X POST 'http://localhost:8085/api/retry-tests?failures=2&policy=default'
```

Expected: `HANDLED` on the H2 datasource.

### CORE-19/CORE-20. Actuator

```bash
curl -s http://localhost:8080/actuator/health
curl -s http://localhost:8080/actuator/metrics
```

Expected: health is `UP`. Metrics are optional; no event-flow-specific counters
present → N/A, not FAIL.

---

## 3. PASS criteria

- [ ] Registry returns the expected annotation and subscriber handlers.
- [ ] Both all-failure handlers are re-executed.
- [ ] Partial failure does not produce a false success ack.
- [ ] Decorator chains are observable through `/wiring`.
- [ ] Ack injection drives `NEW → ACCEPTED → HANDLED`, ignores foreign/late acks.
- [ ] H2 profile and actuator health work.
