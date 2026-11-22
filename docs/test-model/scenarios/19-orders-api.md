# Сценарии: Orders API и модель заказа

**Область:** `OrderController`, `Order`, все `scenario`-ветки, JSON-контракт, ошибки, транзакции.
**Покрывает:** все публичные входы приложения, `DomainOrderEvent` (inner/legacy), `BroadCastOrderCreatedEvent`, `ExternalOrderCreatedEvent`, `InternalOrderCreatedEvent`, `EnvelopeDomainOrderEvent`.

> **Override списков:** команды ниже, переопределяющие `transports[N]`/`channels[N]`,
> приведены как логическая конфигурация. В Spring Boot используйте
> `--spring.config.additional-location=file:/tmp/scenario.yaml` и переопределяйте
> список целиком (см. `03-environment.md` §6).
**Профиль:** `default`, если не указано иное.

---

## 1. Матрица сценариев

| ID | P | Проверка | Вход | Ожидание |
|---|---|---|---|---|
| API-01 | P0 | `default` external order | `scenario=default` | 200; `UNDEFINED` (`PERSISTED`); listener выполняется |
| API-02 | P0 | `null-id` | `scenario=null-id` | 200; `UNDEFINED`; `orderId=null`; listener выполняется |
| API-03 | P0 | `raw-external` | `scenario=raw-external` | 200; publish без metadata; `UNDEFINED`; listener выполняется |
| API-04 | P0 | `domain` (annotated inner) | `scenario=domain` | 200; `UNDEFINED` (`PERSISTED`); listener `onEvent2` |
| API-05 | P0 | `domain-legacy` (outer) | `scenario=domain-legacy` | `UNDEFINED`, без listener'а и без ack; не `DEAD`, не `HANDLED` |
| API-06 | P0 | `broadcast` | `scenario=broadcast` | 200; все партиции; `UNDEFINED`; listener выполняется |
| API-07 | P0 | `internal` | `scenario=internal` | 200; только internal; `MANAGED`; `HANDLED` |
| API-08 | P0 | `internal-prepare` | `scenario=internal-prepare` | 200; `MANAGED`; `HANDLED` |
| API-09 | P0 | `envelope-domain` | `scenario=envelope-domain` | 200; envelope listener; `UNDEFINED` (`PERSISTED`) |
| API-10 | P1 | неизвестный scenario | `scenario=unknown` | 4xx/5xx; 0 событий |
| API-11 | P1 | malformed JSON | битый body | 400; 0 событий |
| API-12 | P1 | пустой body | `{}`/нет body | 400; 0 событий |
| API-13 | P1 | `default` + `product=null` | metadata null | 4xx/5xx; rollback; 0 строк |
| API-14 | P1 | `null-id` + `product=null` | без metadata | 200; `orderId=null` |
| API-15 | P2 | `Order.getTotalAmount` | unit | `quantity * price` |
| API-16 | P2 | JSON-контракт `Order` | unit/API | все поля + `totalAmount` |
| API-17 | P2 | `text/plain` | неверный Content-Type | 415 |
| API-18 | P2 | неизвестное поле | `unknown` | 200/400 по контракту Jackson |
| API-19 | P2 | 20 параллельных orders | burst | 20 уникальных ID, без 500 |
| API-20 | P1 | Kafka недоступна | bad server | 200; `UNDEFINED`; без DELIVERY |
| API-21 | P2 | dispatcher off + internal | capacity=1 | 1 `PUBLISHED`, 2 `FAILED` |
| API-22 | P2 | пустой `Content-Type` | header отсутствует | 415/400 |

---

## 2. Общие предустановки

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.interval=1s \
  --event-flow.publisher.lifecycle.retry.ack-timeout=3s \
  --logging.level.io.github.vovten.eventflow=DEBUG \
  --logging.file.name=docs/test-model/runs/api/app.log
```

Для чистоты API-01..09 использовать отдельный topic:

```bash
TOPIC=test2-api-$(date +%s)
# publisher.external и dispatcher.kafka должны смотреть в один TOPIC
```

---

## 3. Детальные процедуры

### API-01. `default`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=default' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"John","product":"Laptop","quantity":2,"price":999.99}'
```

**Ожидание**

- HTTP 200, JSON `Order` с `id`.
- `event_store`: `ExternalOrderCreatedEvent`, `UNDEFINED`, `retry_count=0`.
  `ExternalOrderCreatedEvent` имеет lifecycle `PERSISTED`: событие сохраняется
  один раз и не получает lifecycle-ack'ов, поэтому терминальный статус — `UNDEFINED`.
- `event_retry`: пуст.
- Лог: `ExternalOrderCreatedEvent with ID=<id> processed` (listener выполняется,
  несмотря на отсутствие acks).
- metadata содержит `product-id=Laptop`.

**Проверка**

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

**Ожидание**

- HTTP 200;
- event `ExternalOrderCreatedEvent`, `orderId=null`;
- listener логирует `ExternalOrderCreatedEvent with ID=null processed`;
- `UNDEFINED` (`PERSISTED`, без lifecycle-ack'ов);
- нет NPE при сериализации/десериализации.

---

### API-03. `raw-external`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=raw-external' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Raw","product":"p","quantity":1,"price":1.0}'
```

**Ожидание**

- HTTP 200;
- publish без `prepare`, без metadata;
- eventId сгенерирован;
- `UNDEFINED` (`PERSISTED`, без lifecycle-ack'ов);
- listener выполняется;
- нет `product-id` metadata;
- кастомный resolver возвращает `custom-<orderId>`.

---

### API-04. `domain` (inner annotated)

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=domain' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Domain","product":"p","quantity":1,"price":1.0}'
```

**Ожидание**

- HTTP 200;
- `io.github.vovten.eventflow.example.event.DomainOrderEvent`;
- channels `internal + external`;
- `UNDEFINED` (`PERSISTED`, без lifecycle-ack'ов);
- лог: `DomainOrderEvent with ID=<eventId> processed` (listener логирует `eventId`, не `orderId`);
- **два** handler'а: `onEvent2` + `EventSubscriber.onEvent`, если интерфейсный listener зарегистрирован; зафиксировать `handlerResults.size()`.

**Важно:** это annotated inner record. Не путать с `domain-legacy`.

---

### API-05. `domain-legacy` (outer)

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=domain-legacy' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Legacy","product":"p","quantity":1,"price":1.0}'
```

**Анализ кода:** публикуется `io.github.vovten.eventflow.example.DomainOrderEvent` (outer) с `orderId = id + 1` (см. `OrderController:68`). `OrderEventListener` импортирует и обрабатывает только `io.github.vovten.eventflow.example.event.DomainOrderEvent` (inner). Listener'а для outer нет.

**Ожидание (по коду 1.3.1)**

- HTTP 200; ответ содержит исходный `order.id`;
- payload события: outer `DomainOrderEvent.orderId == order.id + 1`;
- `event_store.status=UNDEFINED` (`U`) — событие `PERSISTED`, терминальный статус;
- `event_retry` пуст;
- **нет** `NoHandlerAck`: `EventLifecycleDispatcher.shouldSkipLifecycleAck` пропускает все ack-и для не-`MANAGED` событий (`lifecycle != MANAGED`);
- в DEBUG-логе от `UnifiedEventDispatcher`: `No handlers found for event: ...`;
- нет `DomainOrderEvent...processed` для outer.

**Важно:** no-handler для `PERSISTED` обнаруживается только по DEBUG-логу и по статусу `U` — это «молчаливый» путь без dead-letter. Если контракт требует `DEAD/NO_HANDLER` для PERSISTED, это дефект/ограничение (P1). Не записывать `DEAD` или `NoHandlerAck` как факт без SQL/лог-подтверждения.

**Если статус `HANDLED`** — значит, появился listener/type mapping для outer; зафиксировать как изменение контракта или дефект.

---

### API-06. `broadcast`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=broadcast' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Broadcast","product":"p","quantity":1,"price":1.0}'
```

**Ожидание**

- HTTP 200;
- `BroadCastOrderCreatedEvent` уходит в `BroadcastEventChannel` и `InternalEventChannel`;
- Kafka: запись в каждой партиции;
- listener: `BroadCastOrderCreatedEvent with ID=<id> processed`;
- duplicate-копии не дают повторного side effect;
- `UNDEFINED` (`PERSISTED`, без lifecycle-ack'ов).

Детали — `KAF-05`.

---

### API-07. `internal`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=internal' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Internal","product":"p","quantity":1,"price":1.0}'
```

**Ожидание**

- HTTP 200;
- `InternalOrderCreatedEvent`, `MANAGED`;
- только `InternalEventChannel`;
- лог: `InternalOrderCreatedEvent with ID=<id> processed`;
- `HANDLED`;
- **нет** Kafka-записи.

---

### API-08. `internal-prepare`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=internal-prepare' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Prepared","product":"p","quantity":1,"price":1.0}'
```

**Ожидание**

- HTTP 200;
- `prepare(...).publish()`, eventId/processId заданы;
- `MANAGED`, internal;
- `HANDLED` (при работающем dispatcher);
- нет внешней публикации.

---

### API-09. `envelope-domain`

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=envelope-domain' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Envelope","product":"p","quantity":1,"price":1.0}'
```

**Ожидание**

- HTTP 200;
- `EnvelopeDomainOrderEvent` в envelope;
- listener `onEvent(Envelope<EnvelopeDomainOrderEvent>)`;
- лог: `Envelope DomainOrderEvent with ID=<orderId> processed`;
- `UNDEFINED` (`PERSISTED`, без lifecycle-ack'ов).

---

### API-10. Неизвестный scenario

```bash
curl -s -o /tmp/unknown.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder?scenario=unknown' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"X","product":"p","quantity":1,"price":1.0}'
```

**Ожидание**

- 4xx/5xx (ожидаемо 500 из `IllegalArgumentException`, если нет handler'а);
- в `event_store` 0 новых строк;
- сообщение содержит `Unknown scenario: unknown`.

---

### API-11. Malformed JSON

```bash
printf '{bad-json' > /tmp/bad.json
curl -s -o /tmp/bad-response.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  --data-binary @/tmp/bad.json
```

**Ожидание:** 400; 0 событий; нет stacktrace в ответе.

---

### API-12. Пустой body

```bash
curl -s -o /tmp/empty.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  --data ''
```

**Ожидание:** 400; 0 событий.

---

### API-13. `default` + `product=null`

```bash
curl -s -o /tmp/null-product.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder?scenario=default' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"N","product":null,"quantity":1,"price":1.0}'
```

**Ожидание**

- 4xx/5xx;
- `metadata value for key 'product-id' must not be null`;
- `event_store` и `event_retry` не содержат новой строки;
- транзакция откатилась.

> **Blank metadata:** `product=""` и `product=" "` разрешены контрактом
> (HUNT-09, вариант A) и дают 200; отклоняется только `null`.

---

### API-14. `null-id` + `product=null`

```bash
curl -s -o /tmp/null-id-product.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder?scenario=null-id' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"N","product":null,"quantity":1,"price":1.0}'
```

**Ожидание:** 200; событие с `orderId=null`; `UNDEFINED` (`PERSISTED`); metadata не требуется.

---

### API-15. `Order.getTotalAmount`

**Unit:**

```java
Order order = new Order(1L, "c", "p", 3, 19.99);
assertEquals(59.97, order.getTotalAmount(), 0.0001);
```

Проверить `quantity=0`, `price=0`, отрицательные значения (контракт — арифметика, без валидации).

---

### API-16. JSON-контракт `Order`

Ответ API-01:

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

**Ожидание**

- все getter-поля сериализуются;
- `totalAmount` присутствует (Jackson видит `getTotalAmount`);
- `null` поля допустимы;
- нет `NaN`/`Infinity` без настройки.

---

### API-17. `text/plain`

```bash
curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: text/plain' \
  -d 'hello'
```

**Ожидание:** 415; 0 событий.

---

### API-18. Неизвестное поле

```bash
curl -s -o /tmp/unknown-field.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"U","product":"p","quantity":1,"price":1.0,"unknown":"x"}'
```

**Ожидание**

- Spring Boot default: 200, поле игнорируется;
- если `FAIL_ON_UNKNOWN_PROPERTIES=true` — 400;
- зафиксировать фактическое поведение в отчёте.

---

### API-19. 20 параллельных orders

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

**Ожидание**

- 20 HTTP 200;
- 20 уникальных `id`;
- 20 событий;
- нет `ConcurrentModificationException`, `OptimisticLock`, `500`.

---

### API-20. Kafka недоступна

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

**Ожидание**

- HTTP 200 (publish после commit, future не блокирует контроллер);
- `event_store.status=UNDEFINED`;
- `event_retry` пуст (PERSISTED без delivery-retry);
- в логе `Event publication failed` без `delivery retry scheduled`.

---

### API-21. Dispatcher off + internal

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.enabled=false \
  --event-flow.dispatcher.transports[0].capacity=1
```

3 × `scenario=internal`.

**Ожидание**

- 1 событие `PUBLISHED`, 2 — `FAILED` (`Queue is full`);
- `event_retry` DELIVERY только для `FAILED` при durable;
- нет обработки listener'ом.

---

### API-22. Пустой Content-Type

```bash
curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  --data '{"customerName":"C","product":"p","quantity":1,"price":1.0}'
```

**Ожидание:** 415/400; 0 событий.

---

## 4. Критерии PASS

- [ ] Все 9 `scenario`-веток имеют наблюдаемый результат.
- [ ] `domain-legacy` не маскируется под `domain`.
- [ ] `broadcast` доставляет во все партиции.
- [ ] `internal` не публикуется в Kafka.
- [ ] `default` с `product=null` откатывает транзакцию.
- [ ] 20 параллельных orders не дают 500.
- [ ] `PERSISTED` при Kafka down остаётся `UNDEFINED`.
