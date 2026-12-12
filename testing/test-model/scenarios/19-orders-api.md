# Scenarios: Orders API and order model

**Scope:** `OrderController`, `Order`, all `scenario` branches, JSON contract, errors, transactions.
**Covers:** all public application inputs, `DomainOrderEvent` (inner/legacy), `BroadCastOrderCreatedEvent`, `ExternalOrderCreatedEvent`, `InternalOrderCreatedEvent`, `EnvelopeDomainOrderEvent`.

> **List overrides:** the commands below that override `transports[N]`/`channels[N]`
> are given as a logical configuration. In Spring Boot use
> `--spring.config.additional-location=file:/tmp/scenario.yaml` and override
> the list entirely (see `03-environment.md` §6).
**Profile:** `default`, unless otherwise specified.

---

## 1. Scenario matrix

| ID | P | Check | Input | Expectation |
|---|---|---|---|---|
| API-01 | P0 | `default` external order | `scenario=default` | 200; `UNDEFINED` (`PERSISTED`); listener executes |
| API-02 | P0 | `null-id` | `scenario=null-id` | 200; `UNDEFINED`; `orderId=null`; listener executes |
| API-03 | P0 | `raw-external` | `scenario=raw-external` | 200; publish without metadata; `UNDEFINED`; listener executes |
| API-04 | P0 | `domain` (annotated inner) | `scenario=domain` | 200; `UNDEFINED` (`PERSISTED`); listener `onEvent2` |
| API-05 | P0 | `domain-legacy` (outer) | `scenario=domain-legacy` | `UNDEFINED`, without a listener and without ack; not `DEAD`, not `HANDLED` |
| API-06 | P0 | `broadcast` | `scenario=broadcast` | 200; all partitions; `UNDEFINED`; listener executes |
| API-07 | P0 | `internal` | `scenario=internal` | 200; only internal; `MANAGED`; `HANDLED` |
| API-08 | P0 | `internal-prepare` | `scenario=internal-prepare` | 200; `MANAGED`; `HANDLED` |
| API-09 | P0 | `envelope-domain` | `scenario=envelope-domain` | 200; envelope listener; `UNDEFINED` (`PERSISTED`) |
| API-10 | P1 | unknown scenario | `scenario=unknown` | 4xx/5xx; 0 events |
| API-11 | P1 | malformed JSON | broken body | 400; 0 events |
| API-12 | P1 | empty body | `{}`/no body | 400; 0 events |
| API-13 | P1 | `default` + `product=null` | metadata null | 4xx/5xx; rollback; 0 rows |
| API-14 | P1 | `null-id` + `product=null` | without metadata | 200; `orderId=null` |
| API-15 | P2 | `Order.getTotalAmount` | unit | `quantity * price` |
| API-16 | P2 | JSON contract `Order` | unit/API | all fields + `totalAmount` |
| API-17 | P2 | `text/plain` | wrong Content-Type | 415 |
| API-18 | P2 | unknown field | `unknown` | 200/400 per Jackson contract |
| API-19 | P2 | 20 parallel orders | burst | 20 unique IDs, no 500 |
| API-20 | P1 | Kafka unavailable | bad server | 200; `UNDEFINED`; without DELIVERY |
| API-21 | P2 | dispatcher off + internal | capacity=1 | 1 `PUBLISHED`, 2 `FAILED` |
| API-22 | P2 | empty `Content-Type` | header absent | 415/400 |

---

## 2. Common preconditions

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.interval=1s \
  --event-flow.publisher.lifecycle.retry.ack-timeout=3s \
  --logging.level.io.github.vovten.eventflow=DEBUG \
  --logging.file.name=testing/test-model/runs/api/app.log
```

For the cleanliness of API-01..09 use a separate topic:

```bash
TOPIC=test2-api-$(date +%s)
# publisher.external и dispatcher.kafka должны смотреть в один TOPIC
```

---

## 3. Detailed procedures

### API-01. `default`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=default' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"John","product":"Laptop","quantity":2,"price":999.99}'
```

**Expectation**

- HTTP 200, JSON `Order` with `id`.
- `event_store`: `ExternalOrderCreatedEvent`, `UNDEFINED`, `retry_count=0`.
  `ExternalOrderCreatedEvent` has lifecycle `PERSISTED`: the event is persisted
  once and does not receive lifecycle acks, so the terminal status is `UNDEFINED`.
- `event_retry`: empty.
- Log: `ExternalOrderCreatedEvent with ID=<id> processed` (the listener executes,
  despite the absence of acks).
- metadata contains `product-id=Laptop`.

**Check**

```sql
SELECT event_type, status, retry_count, payload
FROM event_store ORDER BY created_at DESC LIMIT 1;
```

---

### API-02. `null-id`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=null-id' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Null","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- HTTP 200;
- event `ExternalOrderCreatedEvent`, `orderId=null`;
- the listener logs `ExternalOrderCreatedEvent with ID=null processed`;
- `UNDEFINED` (`PERSISTED`, without lifecycle acks);
- no NPE during serialization/deserialization.

---

### API-03. `raw-external`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=raw-external' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Raw","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- HTTP 200;
- publish without `prepare`, without metadata;
- eventId generated;
- `UNDEFINED` (`PERSISTED`, without lifecycle acks);
- the listener executes;
- no `product-id` metadata;
- the custom resolver returns `custom-<orderId>`.

---

### API-04. `domain` (inner annotated)

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=domain' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Domain","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- HTTP 200;
- `io.github.vovten.eventflow.example.event.DomainOrderEvent`;
- channels `internal + external`;
- `UNDEFINED` (`PERSISTED`, without lifecycle acks);
- log: `DomainOrderEvent with ID=<eventId> processed` (the listener logs `eventId`, not `orderId`);
- **two** handlers: `onEvent2` + `EventSubscriber.onEvent`, if the interface listener is registered; record `handlerResults.size()`.

**Important:** this is an annotated inner record. Do not confuse it with `domain-legacy`.

---

### API-05. `domain-legacy` (outer)

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=domain-legacy' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Legacy","product":"p","quantity":1,"price":1.0}'
```

**Code analysis:** `io.github.vovten.eventflow.example.DomainOrderEvent` (outer) is published with `orderId = id + 1` (see `OrderController:68`). `OrderEventListener` imports and processes only `io.github.vovten.eventflow.example.event.DomainOrderEvent` (inner). There is no listener for the outer.

**Expectation (per code 1.4.0)**

- HTTP 200; the response contains the original `order.id`;
- event payload: outer `DomainOrderEvent.orderId == order.id + 1`;
- `event_store.status=UNDEFINED` (`U`) — the event is `PERSISTED`, terminal status;
- `event_retry` empty;
- **no** `NoHandlerAck`: `EventLifecycleDispatcher.shouldSkipLifecycleAck` skips all acks for non-`MANAGED` events (`lifecycle != MANAGED`);
- in the DEBUG log from `UnifiedEventDispatcher`: `No handlers found for event: ...`;
- no `DomainOrderEvent...processed` for the outer.

**Important:** no-handler for `PERSISTED` is detectable only by the DEBUG log and status `U` — this is a "silent" path without dead-letter. If the contract requires `DEAD/NO_HANDLER` for PERSISTED, this is a defect/limitation (P1). Do not record `DEAD` or `NoHandlerAck` as fact without SQL/log confirmation.

**If the status is `HANDLED`** — means a listener/type mapping for the outer has appeared; record it as a contract change or defect.

---

### API-06. `broadcast`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=broadcast' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Broadcast","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- HTTP 200;
- `BroadCastOrderCreatedEvent` goes to `BroadcastEventChannel` and `InternalEventChannel`;
- Kafka: a record in each partition;
- listener: `BroadCastOrderCreatedEvent with ID=<id> processed`;
- duplicate copies do not cause a repeated side effect;
- `UNDEFINED` (`PERSISTED`, without lifecycle acks).

Details — `KAF-05`.

---

### API-07. `internal`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=internal' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Internal","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- HTTP 200;
- `InternalOrderCreatedEvent`, `MANAGED`;
- only `InternalEventChannel`;
- log: `InternalOrderCreatedEvent with ID=<id> processed`;
- `HANDLED`;
- **no** Kafka record.

---

### API-08. `internal-prepare`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=internal-prepare' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Prepared","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- HTTP 200;
- `prepare(...).publish()`, eventId/processId set;
- `MANAGED`, internal;
- `HANDLED` (with a working dispatcher);
- no external publication.

---

### API-09. `envelope-domain`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=envelope-domain' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Envelope","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- HTTP 200;
- `EnvelopeDomainOrderEvent` in an envelope;
- listener `onEvent(Envelope<EnvelopeDomainOrderEvent>)`;
- log: `Envelope DomainOrderEvent with ID=<orderId> processed`;
- `UNDEFINED` (`PERSISTED`, without lifecycle acks).

---

### API-10. Unknown scenario

```bash
curl -s -o /tmp/unknown.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder?scenario=unknown' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"X","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- 4xx/5xx (500 expected from `IllegalArgumentException` if there is no handler);
- 0 new rows in `event_store`;
- the message contains `Unknown scenario: unknown`.

---

### API-11. Malformed JSON

```bash
printf '{bad-json' > /tmp/bad.json
curl -s -o /tmp/bad-response.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  --data-binary @/tmp/bad.json
```

**Expectation:** 400; 0 events; no stacktrace in the response.

---

### API-12. Empty body

```bash
curl -s -o /tmp/empty.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  --data ''
```

**Expectation:** 400; 0 events.

---

### API-13. `default` + `product=null`

```bash
curl -s -o /tmp/null-product.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder?scenario=default' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"N","product":null,"quantity":1,"price":1.0}'
```

**Expectation**

- 4xx/5xx;
- `metadata value for key 'product-id' must not be null`;
- `event_store` and `event_retry` contain no new row;
- the transaction has rolled back.

> **Blank metadata:** `product=""` and `product=" "` are allowed by the contract
> (HUNT-09, variant A) and give 200; only `null` is rejected.

---

### API-14. `null-id` + `product=null`

```bash
curl -s -o /tmp/null-id-product.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder?scenario=null-id' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"N","product":null,"quantity":1,"price":1.0}'
```

**Expectation:** 200; event with `orderId=null`; `UNDEFINED` (`PERSISTED`); metadata not required.

---

### API-15. `Order.getTotalAmount`

**Unit:**

```java
Order order = new Order(1L, "c", "p", 3, 19.99);
assertEquals(59.97, order.getTotalAmount(), 0.0001);
```

Check `quantity=0`, `price=0`, negative values (the contract is arithmetic, without validation).

---

### API-16. JSON contract `Order`

Response of API-01:

```json
{
  "id": 1,
  "customerName": "John",
  "product": "Laptop",
  "quantity": 2,
  "price": 999.99,
  "totalAmount": 1999.98
}
```

**Expectation**

- all getter fields are serialized;
- `totalAmount` is present (Jackson sees `getTotalAmount`);
- `null` fields are allowed;
- no `NaN`/`Infinity` without configuration.

---

### API-17. `text/plain`

```bash
curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: text/plain' \
  -d 'hello'
```

**Expectation:** 415; 0 events.

---

### API-18. Unknown field

```bash
curl -s -o /tmp/unknown-field.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"U","product":"p","quantity":1,"price":1.0,"unknown":"x"}'
```

**Expectation**

- Spring Boot default: 200, the field is ignored;
- if `FAIL_ON_UNKNOWN_PROPERTIES=true` — 400;
- record the actual behavior in the report.

---

### API-19. 20 parallel orders

```bash
for i in $(seq 1 20); do
  curl -s -o "/tmp/order-$i.json" -w "%{http_code}\n" \
    -X POST 'http://localhost:8080/api/orders/createOrder' \
    -H 'Content-Type: application/json' \
    -d "{\"customerName\":\"c$i\",\"product\":\"p\",\"quantity\":1,\"price\":1.0}" &
done
wait
jq -r '.id' /tmp/order-*.json | sort -n | uniq | wc -l
```

**Expectation**

- 20 HTTP 200;
- 20 unique `id`;
- 20 events;
- no `ConcurrentModificationException`, `OptimisticLock`, `500`.

---

### API-20. Kafka unavailable

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.publisher.channels[1].transports[0].servers=localhost:19092 \
  --event-flow.publisher.retry.max-attempts=1
```

```bash
curl -s -o /tmp/kafka-down.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"K","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- HTTP 200 (publish after commit, the future does not block the controller);
- `event_store.status=UNDEFINED`;
- `event_retry` empty (PERSISTED without delivery-retry);
- in the log `Event publication failed` without `delivery retry scheduled`.

---

### API-21. Dispatcher off + internal

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.enabled=false \
  --event-flow.dispatcher.transports[0].capacity=1
```

3 × `scenario=internal`.

**Expectation**

- 1 event `PUBLISHED`, 2 — `FAILED` (`Queue is full`);
- `event_retry` DELIVERY only for `FAILED` with durable;
- no listener processing.

---

### API-22. Empty Content-Type

```bash
curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  --data '{"customerName":"C","product":"p","quantity":1,"price":1.0}'
```

**Expectation:** 415/400; 0 events.

---

## 4. PASS criteria

- [ ] All 9 `scenario` branches have an observable result.
- [ ] `domain-legacy` is not masked as `domain`.
- [ ] `broadcast` delivers to all partitions.
- [ ] `internal` is not published to Kafka.
- [ ] `default` with `product=null` rolls back the transaction.
- [ ] 20 parallel orders give no 500.
- [ ] `PERSISTED` with Kafka down remains `UNDEFINED`.
