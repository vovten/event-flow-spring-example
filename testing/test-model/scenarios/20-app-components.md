# Scenarios: application components

**Scope:** all `src/main/java` classes, their public contracts, listeners, serializer, key resolver, custom store, policies, failure tracker.
**Covers:** 22 original application files + runtime configuration.
**Profile:** `default`/`durable`, unless otherwise specified.

---

## 1. Scenario matrix

| ID | P | Component | Check | Expectation |
|---|---|---|---|---|
| APP-01 | P0 | `EventFlowApplication` | context start | all key beans, health |
| APP-02 | P1 | `EventFlowConfig` | manual config | `BLOCKED (manual)`; when enabled — own dispatcher |
| APP-03 | P0 | `RetryDemoEvent` | contract | MANAGED, internal, modes |
| APP-04 | P0 | `InternalOrderCreatedEvent` | contract | MANAGED, internal, toString |
| APP-05 | P0 | `ExternalOrderCreatedEvent` | contract | PERSISTED, external, traceable |
| APP-06 | P0 | `BroadCastOrderCreatedEvent` | contract | broadcast+internal, orderId |
| APP-07 | P0 | inner `DomainOrderEvent` | contract | annotated, internal+external |
| APP-08 | P0 | `EnvelopeDomainOrderEvent` | contract | envelope, internal+external |
| APP-09 | P0 | outer `DomainOrderEvent` | legacy | no listener → `UNDEFINED`, without ack |
| APP-10 | P0 | `OrderEventListener` | all handlers | 5 methods + subscriber |
| APP-11 | P1 | `EventSubscriber` fallback | handler count | 2 handlers for inner Domain |
| APP-12 | P0 | `CustomKafkaKeyResolver` | key strategy | `custom-<orderId>`/null |
| APP-13 | P0 | `MyJsonSerializer` | codec | code=3, raw JSON |
| APP-14 | P0 | `CustomEventStore` | store.type=custom | selected, does not persist |
| APP-15 | P0 | policies | method/type/custom | effective policy |
| APP-16 | P1 | `RetryDemoFailureTracker` | counters | per-testId, cleanup |
| APP-17 | P1 | `RetryTestController` | API | 404/status/unknown mode |
| APP-18 | P1 | `RetryTestController.manualRetry` | retry | 409/200 |
| APP-19 | P1 | `application.properties` | precedence | datasource/port |
| APP-20 | P2 | `spring.output.ansi.enabled` | binding | detect/always/never |
| APP-21 | P2 | `Order` | model | totalAmount/JSON |
| APP-22 | P2 | `test-curl.txt` | manual checklist | commands valid |

---

## 2. Detailed procedures

### APP-01. Startup and key beans

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --logging.level.io.github.vovten.eventflow=DEBUG \
  --logging.file.name=testing/test-model/runs/app/startup.log
```

**Check**

```bash
grep -E 'Creating JdbcEventStore|EventDispatcher started|handler registry|Registered|Matched custom' \
  testing/test-model/runs/app/startup.log
```

**Expectation**

- `JdbcEventStore` primary (`store.type=db`);
- `EventPublisher`, `EventDispatcher`, `AckHandler`, `JdbcEventRetryStore` (durable) present;
- `CustomEventStore` **not** primary;
- `EventFlowConfig` not activated (the class is commented out);
- `server.port=8080`;
- `/actuator/health` (if actuator) `UP`.

---

### APP-02. Manual config (`EventFlowConfig`)

The class contains `//@Configuration`; it is not active at runtime.

**Expectation now**

- auto-configuration manages the beans;
- no second `EventDispatcher`/`EventPublisher`;
- no `EventHandlerRegistry` conflict.

**If enabling manually**

1. Uncomment `@Configuration`.
2. Disable auto-config: `event-flow.enabled=false`.
3. Rebuild.

**Expected risks**

- `KafkaOutTransport("localhost:9092", "test", ...)`, while `KafkaInTransport(..., "test2", "group", ...)` — external events will go to `test`, the consumer listens to `test2`;
- `EventTypeRegistry.allowPackage("com.custom")` is called manually;
- `LocalQueueInTransport` and `LocalQueueOutTransport` use one `eventQueue` (capacity 100);
- manual `EventDispatcher.start(dispatcher::dispatch)`.
- If both modes are enabled — duplicate beans/conflict.

Current status: `BLOCKED (manual code change)`.

---

### APP-03. `RetryDemoEvent`

**Contract:**

- `type() == RetryDemoEvent.class`;
- `lifecycle() == MANAGED`;
- `channels()` default `InternalEventChannel`;
- modes: `default`, `method`, `type`, `custom`;
- getters/setters for `testId`, `failuresBeforeSuccess`, `retryMode`, `message`;
- `toString` contains all fields;
- blank `testId` → `IllegalArgumentException` in `RetryDemoFailureTracker`.

**Check**

```java
assertEquals(EventLifecycle.MANAGED, new RetryDemoEvent().lifecycle());
assertEquals(InternalEventChannel.class, new RetryDemoEvent().channels().get(0));
```

---

### APP-04. `InternalOrderCreatedEvent`

**Contract:**

- `lifecycle() == MANAGED`;
- `channels()` default internal;
- `toString` = `InternalOrderCreatedEvent{orderId=...}`;
- default ctor + setter.

**E2E:** `API-07`, `API-08`.

---

### APP-05. `ExternalOrderCreatedEvent`

**Contract:**

- `lifecycle() == PERSISTED` (default);
- `channels() == [ExternalEventChannel]`;
- extends `AbstractTraceableEvent`: `eventId`, `processId`, `occurredAt`;
- default ctor/setter; JSON roundtrip with `eventId`/`processId`/`occurredAt`.

**Check**

```java
assertTrue(new ExternalOrderCreatedEvent().lifecycle() == EventLifecycle.PERSISTED);
assertEquals(ExternalEventChannel.class, new ExternalOrderCreatedEvent().channels().get(0));
```

---

### APP-06. `BroadCastOrderCreatedEvent`

**Contract:**

- channels `[BroadcastEventChannel, InternalEventChannel]`;
- default `PERSISTED`;
- `orderId` getter/setter;
- broadcast Kafka + internal listener.

**E2E:** `API-06`, `KAF-05`.

---

### APP-07. inner `DomainOrderEvent`

`io.github.vovten.eventflow.example.event.DomainOrderEvent`:

- annotated `@Event(channels={Internal,External}, lifecycle=PERSISTED)`;
- record `long orderId()`;
- listener `onEvent2(Envelope<DomainOrderEvent>)`;
- **do not** confuse with outer legacy.

**E2E:** `API-04`.

---

### APP-08. `EnvelopeDomainOrderEvent`

- annotated `@Event(channels={Internal,External})`;
- lifecycle default `PERSISTED`;
- the listener receives `Envelope<EnvelopeDomainOrderEvent>`, logs `orderId`;
- **E2E:** `API-09`.

---

### APP-09. outer `DomainOrderEvent` (legacy)

`io.github.vovten.eventflow.example.DomainOrderEvent`:

- annotated `@Event(channels={Internal,External}, lifecycle=PERSISTED)`;
- record `long orderId()`;
- **no** listener in `OrderEventListener` (it imports the inner);
- `EventSubscriber.events()` returns the inner, not the outer.

**E2E:** `API-05`.

**Expectation**

- payload `orderId == original order.id + 1` (this is how `OrderController` publishes it);
- `event_store.status=UNDEFINED` (`U`), **not** `DEAD`;
- `event_retry` empty;
- **no** `NoHandlerAck` and other lifecycle acks — `shouldSkipLifecycleAck` skips non-`MANAGED`;
- in DEBUG: `No handlers found for event: ...` from `UnifiedEventDispatcher`;
- no `DomainOrderEvent...processed` log from the outer.

**Reason:** `PERSISTED` events are not lifecycle-tracked: they are published with `UNDEFINED` and do not receive acks. The no-handler path for them is "silent" (DEBUG log only). If `DEAD/NO_HANDLER` is required for PERSISTED — this is a defect/limitation of the semantics.

If the application fails on registration due to the same simple name — record it as a defect.

---

### APP-10. `OrderEventListener` — all methods

Check the logs for each event:

| Event | Method | Log |
|---|---|---|
| `InternalOrderCreatedEvent` | `onEvent(Internal...)` | `InternalOrderCreatedEvent with ID=... processed` |
| `ExternalOrderCreatedEvent` | `onEvent(External...)` | `ExternalOrderCreatedEvent with ID=... processed` |
| `BroadCastOrderCreatedEvent` | `onEvent(BroadCast...)` | `BroadCastOrderCreatedEvent with ID=... processed` |
| `EnvelopeDomainOrderEvent` | `onEvent(Envelope<...>)` | `Envelope DomainOrderEvent with ID=... processed` |
| inner `DomainOrderEvent` | `onEvent2(Envelope<...>)` | `DomainOrderEvent with ID=<eventId> processed` |

**Expectation**

- each method is called exactly for its type;
- no `ClassCastException`;
- `onEvent2` logs `eventId`, not `orderId`.

---

### APP-11. `EventSubscriber` fallback

`OrderEventListener implements EventSubscriber`:

- `events() == [inner DomainOrderEvent.class]`;
- `onEvent(Event)` casts `Envelope` and logs `Event for subscriber: ...`.

**Check**

1. Publish `domain`.
2. Count the handlers for inner Domain: `EventListenerRegistry.getHandlers(...).size()`.
3. Check both logs.

**Expectation**

- 2 handlers: `onEvent2` + `onEvent(Event)`;
- `HandlerResults.size() == 2`;
- status `UNDEFINED` (`PERSISTED`, no lifecycle acks);
- the listener logs confirm execution of both handlers;
- the subscriber fallback receives an **Envelope**, not raw `DomainOrderEvent`;
- if raw — `ClassCastException`, this is FAIL.

---

### APP-12. `CustomKafkaKeyResolver`

**Unit:**

| Input | Expectation |
|---|---|
| `Envelope<ExternalOrderCreatedEvent(orderId=5)>` | `custom-5` |
| `Envelope<ExternalOrderCreatedEvent(orderId=null)>` | `null` |
| `Envelope<DomainOrderEvent>` | `null` |
| raw `ExternalOrderCreatedEvent(5)` | `null` |
| `null` | `null` |

**E2E:** `KAF-09`.

---

### APP-13. `MyJsonSerializer`

**Unit:**

- `getCode() == 3`;
- `getName().equals("myJson")`;
- `serialize(event)` → JSON in the JVM default charset (usually UTF-8), first byte `{` (`0x7b`), not `0x03`;
- `new String(data)` in `deserialize` uses the default charset — for a non-UTF-8 JVM distortions are possible; record `file.encoding`;
- `deserialize(serialize(e), type)` → equals;
- invalid JSON → `SerializationException`;
- empty/null bytes → exception, not NPE;
- unknown field — record (Jackson default);
- `event.asJson()` deprecated, but used — check that it does not fail.

**E2E:** `SER-03`, `SER-04`, `KAF-10`.

---

### APP-14. `CustomEventStore`

Launch:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.publisher.lifecycle.store.type=custom
```

**Expectation**

- log `Matched custom EventStore: type='custom'`;
- `CustomEventStore` primary;
- `save` prints `-------- Event saved`;
- `findById` always `empty`;
- `GET /api/retry-tests/<id>` → 404;
- `POST /api/retry-tests/<id>/retry` → 409 (no `LifecycleRepository` in default/durable?);
- `JdbcEventRetryStore` is not created in default.

**Durable + custom**

```bash
--spring.profiles.active=durable --event-flow.publisher.lifecycle.store.type=custom
```

**Expectation:** startup fails with `Durable retry requires a built-in EventStore; custom stores must provide their own LifecycleRepository`.

---

### APP-15. method/type/custom policies

**Method-level:** `MethodPolicyRetryDemoListener` + `@RetryPolicy(name="retry-demo-method")`.

- effective `total=3/local=2/1s/2.0/0.2`;
- `failures=2` → 3 calls, `HANDLED`.

**Type-level:** `TypePolicyRetryDemoListener` + `@RetryPolicy(name="retry-demo-type")`.

- effective `total=4/local=2/500ms/2.0/0.1`;
- `failures=3` → 3 calls, `FAILED`/handoff (default), durable → the 4th succeeds.

**Custom declaration:** `CustomRetryPolicyDeclaration` + `@EventListener(retryPolicy="custom-order-policy")`.

- default annotation `3/2/1s`;
- yaml override `5/2/500ms/1.5/0`;
- `failures=2` → 3 calls, `HANDLED`;
- `failures=5` → 6 calls.

**Check:** `policyName` in `FailureAck`/`event_retry` matches the name.

---

### APP-16. `RetryDemoFailureTracker`

**Unit:**

- `testId=A`, `failures=2`: calls 1,2 → `IllegalStateException`; 3 → success;
- after success the counter is removed; the next call is 1 again;
- `testId=B` does not affect A;
- `failures=-1` → always fail, the counter grows;
- `testId=null/blank` → `IllegalArgumentException`;
- 100 parallel calls → unique attempts, without loss.

---

### APP-17. `RetryTestController` — status and parameters

**GET unknown**

```bash
curl -s -o /dev/null -w '%{http_code}\n' \
  http://localhost:8080/api/retry-tests/00000000-0000-0000-0000-000000000000
```

Expectation: 404.

**Default status**

```bash
EVENT_ID=$(curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default' | jq -r .eventId)
curl -s "http://localhost:8080/api/retry-tests/$EVENT_ID" | jq .
```

Expectation:

- `status=HANDLED`;
- `retryCount=0`;
- `processingRetry=null`, `deliveryRetry=null` (durable off).

**Durable status**

- `processingRetry.kind=PROCESSING`;
- `attempt`, `state`, `reason`, `policyName`, `nextAttemptAt`;
- after `HANDLED` — `null`.

**Unknown policy mode**

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=5&policy=unknown'
```

Expectation:

- all 4 listeners skip; none fails;
- `HandlerResults` success;
- `HANDLED`, without retry (despite `failures=5`).

**Parameters**

- `failures` absent → default 2;
- `failures=0` → success;
- `failures=-1` → always fail;
- `message` empty/long → stored/logged;
- `policy` empty → no listener fires → `HANDLED` (record).

---

### APP-18. `manualRetry`

- default profile → 409 `Durable retries are disabled`;
- durable + unknown event → 409 `Manual retry failed: ...`;
- durable + known `FAILED` → 200 `Event scheduled for manual retry`;
- `NEW` + row attempt=1;
- a repeated call on `NEW` — record (idempotency/error).

---

### APP-19. `application.properties`

`application.properties` sets:

- `server.port=8080`;
- `spring.application.name`;
- PostgreSQL datasource;
- `logging.level.io.github.vovten=INFO`.

**Check**

- the application starts without a yaml datasource;
- `--spring.datasource.url=...MySQL...` overrides properties;
- `--server.port=0` selects a random port;
- `application.properties` has priority over `application.yaml` for identical keys (Spring Boot: properties > yaml).

**Scenario:** set `server.port=8081` in properties, yaml — 8080; the actual port is 8081.

---

### APP-20. `spring.output.ansi.enabled`

`OrderEventListener`:

```java
@Value("${spring.output.ansi.enabled:detect}")
private AnsiOutput.Enabled springOutputAnsiEnabled;
```

**Check**

- absent → `DETECT`;
- `ALWAYS` → `ALWAYS`;
- `NEVER` → `NEVER`;
- invalid value → startup fails with a conversion error.

---

### APP-21. `Order` model

- constructor/fields;
- getters/setters;
- `getTotalAmount() = quantity * price`;
- JSON: `id`, `customerName`, `product`, `quantity`, `price`, `totalAmount`;
- `null` strings;
- `double` precision (999.99).

**E2E:** `API-15`, `API-16`.

---

### APP-22. `test-curl.txt`

The file is a manual checklist. Check that all commands:

- are syntactically valid;
- URL/parameters match the controllers;
- `<eventId>` is replaced with a real one;
- durable commands require the profile;
- `custom` policy is present.

**Expectation:** no outdated endpoints; `curl` returns the expected codes.

---

## 3. PASS criteria

- [ ] All 22 classes have at least one scenario.
- [ ] Outer `DomainOrderEvent` is not confused with inner.
- [ ] `domain` gives 2 handlers (annotation + subscriber).
- [ ] `CustomEventStore` selection and durable-fail are checked.
- [ ] `MyJsonSerializer` code/raw JSON are checked.
- [ ] `CustomKafkaKeyResolver` all 5 branches.
- [ ] `RetryDemoFailureTracker` per-testId and blank.
- [ ] `RetryTestController` unknown mode/404/409.
