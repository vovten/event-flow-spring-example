# Scenarios: Spring Boot configuration

**Scope:** bindings, profiles, fail-fast, precedence, transports, store, serializers, graceful shutdown.
**Covers:** F-0002, F-0004, F-0005, F-0014, F-0016, F-0022, F-0024, F-0026.

---

## 1. Key properties

| Property | Default | Durable |
|---|---|---|
| `event-flow.service-name` | `my-microservice` | same |
| `event-flow.store.type` | `db` | `db` |
| `event-flow.dispatcher.transports[0].capacity` | `1000` | `1000` |
| `event-flow.dispatcher.processing-retry.total-retries` | `3` | `4` |
| `event-flow.dispatcher.processing-retry.local-max-retries` | `3` | `0` |
| `event-flow.dispatcher.processing-retry.initial-delay` | `1s` | `1s` |
| `event-flow.dispatcher.processing-retry.multiplier` | `2.0` | `2.0` |
| `event-flow.dispatcher.processing-retry.max-delay` | `10s` | `10s` |
| `event-flow.dispatcher.processing-retry.jitter` | `0.2` | `0.2` |
| `event-flow.publisher.lifecycle.retry.delivery.enabled` | `false` (default) / `true` (durable) | `true` |
| `...delivery.max-retries` | `3` | `3` |
| `...delivery.retry-delay` | `2s` | `2s` |
| `...processing.enabled` | `false` (default) / `true` (durable) | `true` |
| `...processing.max-attempts` | `10` | `10` |
| `...processing.default-delay` | `2s` | `2s` |
| `...interval` | `5s` | `5s` |
| `...ack-timeout` | `30s` | `60s` |
| `...batch-size` | `100` | `100` |

Re-read the exact values for the current branch from `application.yaml` / `application-durable.yaml` before the run.

---

## 2. Scenario matrix

| ID | P | Check | Expectation |
|---|---|---|---|
| CFG-01 | P0 | default bindings | retry `3/3`, durable off |
| CFG-02 | P0 | durable bindings | retry `4/0`, delivery/processing on |
| CFG-03 | P0 | CLI override | value applied |
| CFG-04 | P1 | `total < local` | fail-fast |
| CFG-05 | P1 | negative/zero delays | fail-fast |
| CFG-06 | P1 | unknown bean | fail-fast |
| CFG-07 | P1 | empty consumer-group | fail-fast |
| CFG-08 | P1 | empty topics | fail-fast/disable |
| CFG-09 | P2 | unknown `store.type` | fail-fast |
| CFG-10 | P2 | unknown serializer | fail-fast |
| CFG-11 | P2 | service-name | appears in retry rows |
| CFG-12 | P2 | cleanup enabled without max-age | default/validation |
| CFG-13 | P2 | precedence CLI > profile > yml | CLI wins |
| CFG-14 | P2 | actuator health | `UP`/`DEGRADED` meaningful |
| CFG-15 | P1 | graceful shutdown | in-flight complete, `< 5s` |
| CFG-16 | P2 | `CustomEventStore` | not activated when `store.type=db` |
| CFG-17 | P1 | no event beans | context starts without NPE |
| CFG-18 | P1 | `event-flow.enabled=false` | fail-fast: required `EventPublisher` missing |
| CFG-19 | P1 | `publisher.lifecycle.enabled=false` | events not persisted to `event_store` |
| CFG-20 | P1 | `dispatcher.lifecycle.enabled=false` | statuses not updated from acks |
| CFG-21 | P2 | scheduler `batch-size` | all tasks processed when N > batch-size |

---

## 3. Detailed P0 procedures

### CFG-01. Default bindings

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --logging.level.io.github.vovten.eventflow=DEBUG \
  --logging.file.name=testing/test-model/runs/config/default.log
```

**Check**

```bash
grep -E 'Retry policy|totalRetries|localMaxRetries|durable retries disabled|Lifecycle' \
  testing/test-model/runs/config/default.log | head -30
```

**Expectation**

- `total-retries=3`, `local-max-retries=3`;
- delivery/processing disabled;
- `POST /api/retry-tests/{id}/retry` → 409;
- `event_retry` not used.

---

### CFG-02. Durable bindings

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --logging.file.name=testing/test-model/runs/config/durable.log
```

**Expectation**

- `total-retries=4`, `local-max-retries=0`;
- both schedulers start;
- `ack-timeout=60s`;
- manual retry allowed.

**Important:** check the actual `effective` policy in the log, not only yml.

---

### CFG-03. CLI override

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.processing-retry.total-retries=7 \
  --event-flow.dispatcher.processing-retry.local-max-retries=1 \
  --event-flow.dispatcher.processing-retry.initial-delay=100ms
```

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=default'
```

**Expectation**

- `total=7`, `local=1` are used;
- after attempt 2 → handoff (in durable) or `FAILED` (default);
- `initial-delay=100ms` in the log.

---

## 4. Detailed P1/P2 procedures

### CFG-04. `total < local`

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.processing-retry.total-retries=2 \
  --event-flow.dispatcher.processing-retry.local-max-retries=5
```

**Expectation**

- startup fails with a clear message:
  `local-max-retries (5) must be less than or equal to total-retries (2)`;
- no "silent" clamp.

If the application starts — FAIL (contract/validation).

---

### CFG-05. Invalid delays

Check one by one:

- `initial-delay=-1s`;
- `multiplier=0`;
- `multiplier=-2`;
- `max-delay < initial-delay`;
- `jitter=1.5`;
- `ack-timeout=0s`.

**Expectation:** fail-fast indicating the property; no infinite loop/`IllegalArgumentException` without context.

---

### CFG-06. Unknown bean

```bash
--event-flow.publisher.channels[1].transports[0].key=bean:missingKeyResolver
```

**Expectation**

- `NoSuchBeanDefinitionException`/`BeanCreationException` at startup;
- the message contains the bean name and the property;
- the application does not run in a half-configured state.

---

### CFG-07. Empty consumer-group

```bash
--event-flow.dispatcher.transports[1].consumer-group=
```

> List-element overrides must be supplied through a full additional YAML
> (`--spring.config.additional-location=...`); a partial indexed CLI override
> is left unbound by Spring Boot.

**Expectation**

- fail-fast: `consumer-group must not be blank`;
- no group with a random name is silently created.

---

### CFG-08. Empty topics

```bash
--event-flow.dispatcher.transports[1].topics=
```

**Expectation**

- fail-fast or the transport is explicitly disabled with WARN;
- no subscription to an empty list with an endless poll.

Record the actual behavior.

---

### CFG-09. Unknown store.type

```bash
--event-flow.publisher.lifecycle.store.type=unknown
```

**Expectation**

- fail-fast listing the allowed values (`db`, `custom`);
- no NPE.

---

### CFG-10. Unknown serializer

```bash
--event-flow.publisher.serializer=missing
```

**Expectation**

- fail-fast;
- the message contains the allowed values.

---

### CFG-11. service-name

```bash
--event-flow.service-name=cfg-test-service
```

Create a durable retry.

```sql
SELECT DISTINCT service FROM event_retry;
```

**Expectation:** `cfg-test-service`.

Empty/blank `service-name` → fail-fast.

---

### CFG-12. Cleanup

```bash
--event-flow.publisher.lifecycle.cleanup.enabled=true
```

Without `max-age`:

**Expectation**

- `max-age` from `application.yaml` (`1d`, effective `PT24H`) is applied,
  not the library default `7d`;
- the effective value is visible in the log;
- no deletion of all events due to `0s`.

---

### CFG-13. Precedence

`application.yaml` contains `total-retries=3`, CLI — `5`.

**Expectation**

- effective `5`;
- the `durable` profile overrides base, CLI overrides the profile;
- no accidental reading of `application-durable.yaml` without the profile.

---

### CFG-14. Actuator health

```bash
curl -s http://localhost:8080/actuator/health | jq .
```

**Expectation**

- `UP` with a working DB/Kafka;
- `DOWN`/`DEGRADED` with an unavailable DB;
- health does not hang > 5s;
- no credential leak in the response.

If actuator is not connected — `NOT APPLICABLE`, not FAIL.

---

### CFG-15. Graceful shutdown

```bash
PID=$(pgrep -f 'event-flow-spring-example-0.0.1.jar')
kill -TERM "$PID"
```

During an active retry.

**Expectation**

- the in-flight handler completes or is interrupted correctly;
- the scheduler stops;
- the Hikari pool closes;
- `< 5s`;
- no large number of `RejectedExecutionException`.

---

### CFG-16. `CustomEventStore`

The example has `CustomEventStore`, but `store.type=db`.

**Expectation**

- `JdbcEventStore` is used;
- `CustomEventStore` does not become primary;
- with `store.type=custom` — the custom one is used (if supported).

---

### CFG-17. No event beans (F-0008)

**Unit/context test** with `ApplicationContextRunner`:

- enable auto-configuration;
- register no `Event` bean;
- check `NoEventBeansCondition`.

**Expectation**

- the condition checks bean definitions, does not instantiate them;
- the context starts;
- no `NoSuchBeanDefinitionException`/`BeanCreationException`;
- auto-configuration correctly disables event-dependent beans.

The E2E path in the example always contains event beans, so the scenario is unit-only. Before the test — `BLOCKED (unit)`.

---

### CFG-18. `event-flow.enabled=false`

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.enabled=false
```

**Expectation**

- startup fails with `UnsatisfiedDependencyException`/`NoSuchBeanDefinitionException` for `EventPublisher`;
- the error points to the missing bean `eventPublisher` (fail-fast at startup, not on the first request);
- no partially initialized context.

**Alternative contract:** if auto-config with `enabled=false` is required to provide a no-op `EventPublisher`, the application must start and `/api/orders/createOrder` must return a meaningful 5xx. Record the actual behavior as the contract.

---

### CFG-19. `publisher.lifecycle.enabled=false`

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.publisher.lifecycle.enabled=false
```

```bash
curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder?scenario=default' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"C","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- HTTP 200;
- publication works (the event goes to the channel);
- `event_store`: 0 new rows;
- `event_retry`: 0 rows;
- no status transitions in the log.

---

### CFG-20. `dispatcher.lifecycle.enabled=false`

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.lifecycle.enabled=false \
  --event-flow.dispatcher.processing-retry.enabled=false
```

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default'
```

**Expectation**

- the listener executes (log `RETRY-DEMO ... succeeded`);
- `event_store.status` remains `PUBLISHED` (`P`) — `SuccessAck` is not published/processed;
- `event_retry` is not created;
- no WARN storm (the level is meaningful).

---

### CFG-21. Scheduler `batch-size`

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.interval=1s \
  --event-flow.publisher.lifecycle.retry.batch-size=2
```

Create 5 durable tasks (`failures=-1`, override `processing.max-attempts=1`), wait for processing.

**Expectation**

- all 5 rows are processed within ≤ 3 scheduler ticks (ceil(5/2)+1);
- no task remains `PENDING` forever;
- no contention for one row (INV-02).

---

## 5. PASS criteria

- [ ] Default/durable bindings match the table.
- [ ] CLI override wins over the profile.
- [ ] Invalid values give fail-fast.
- [ ] No silent clamp/ignoring of unknown beans.
- [ ] `service-name` appears in retry rows.
- [ ] Shutdown is time-bounded.
