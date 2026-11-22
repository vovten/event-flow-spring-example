# Сценарии: сериализация и API

**Область:** `EventSerializer`, `MyJsonSerializer`, legacy JSON, полиморфизм, `SerializationException`, REST DTO, graceful degradation.
**Покрывает:** F-0013, F-0016, F-0018, F-0025, D-4.

---

## 1. Матрица сценариев

| ID | P | Проверка | Вход | Ожидание |
|---|---|---|---|---|
| SER-01 | P0 | default JSON roundtrip | `RetryDemoEvent` | поля сохранены |
| SER-02 | P0 | null/empty поля | `product=null` | без NPE, осмысленная ошибка/значение |
| SER-03 | P0 | `myJson` code=3 | `DomainOrderEvent` | JSON без magic byte |
| SER-04 | P0 | legacy JSON 0x7b | сырой `{...}` | десериализуется |
| SER-05 | P1 | unknown type code | bytes `0x09...` | `SerializationException`, не NPE |
| SER-06 | P1 | небезопасный тип | payload с `@class` | отклонён |
| SER-07 | P1 | domain/legacy/envelope | 3 orders scenario | исходы по таблице; legacy → `UNDEFINED` |
| SER-08 | P1 | raw external JSON | `raw-external` | без потери полей |
| SER-09 | P1 | 2MB payload | большой JSON | bounded ошибка |
| SER-10 | P2 | unicode/escape | `ё`, `"`, `\n` | без искажений |
| SER-11 | P2 | даты/числа | ISO/дробные | точность сохранена |
| SER-12 | P2 | unknown field | лишнее поле | forward-compatible или явная ошибка |
| SER-13 | P1 | `envelope-domain` | 2 payload'а | оба валидны |
| SER-14 | P2 | null payload | SQL null | `PAYLOAD_UNREADABLE`, не NPE |

---

## 2. Детальные процедуры P0

### SER-01. Default roundtrip

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default&message=roundtrip'
```

**Ожидание**

- `message=roundtrip` виден в логе listener'а;
- `policyName=default`;
- `failures=0`;
- после `HANDLED` payload в БД содержит все поля.

```sql
SELECT payload FROM event_store WHERE event_id = :id;
```

---

### SER-02. Null/empty

```bash
curl -s -o /tmp/null-field.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"n","product":null,"quantity":1,"price":1.0}'
```

**Ожидание**

- metadata validation: `metadata value for key 'product-id' must not be null`;
- транзакция откатывается;
- нет `NullPointerException` в стеке;
- нет события в БД.

> **Контракт metadata (HUNT-09, вариант A):** `null` запрещён, а пустые и
> пробельные значения **разрешены**. `product=""` и `product=" "` дают HTTP 200
> и сохраняются в metadata; это не дефект библиотеки. Строгая проверка
> бизнес-поля `product` — ответственность приложения, а не `DefaultEventBuilder`.

---

### SER-03. `myJson` code=3

`schema=domain`.

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=domain' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"ser","product":"p","quantity":1,"price":1.0}'
```

Проверить payload:

```bash
docker exec my-postgres psql -U vova -d eventflow -tAc \
  "select encode(convert_to(payload,'UTF8'),'hex') from event_store where event_id='$EVENT_ID';"
```

**Ожидание**

- первый байт `7b` (`{`), **не** `03`;
- `MyJsonSerializer` code=3 — это идентификатор сериализатора в конфиге, а не magic byte;
- повторное чтение тем же сериализатором успешно.

**Регрессия:** payload начинается с `0x03` и ломает legacy fallback — FAIL.

---

### SER-04. Legacy JSON 0x7b

1. Взять валидную запись `domain` из Kafka/БД.
2. Убедиться, что первый байт `7b`.
3. Отправить в topic/БД.
4. Обработать.

**Ожидание**

- `KafkaRecordDelivery`: `getByData(data[0])` не находит serializer с code `0x7b`;
- legacy fallback определяет JSON по `0x7b`;
- событие десериализуется как `DomainOrderEvent`;
- нет `Unknown serializer code 123`.

---

## 3. Детальные процедуры P1/P2

### SER-05. Unknown type code

**Unit/contract** или Kafka-инъекция:

```bash
printf '\x09\x7b\x7d' | kcat -b localhost:9092 -t test2 -P
```

**Ожидание**

- `SerializationException: Unknown serializer code: 9`;
- сообщение skip/commit, приложение живо;
- нет `ArrayIndexOutOfBoundsException`, `NullPointerException`.

---

### SER-06. Небезопасный тип

Отправить JSON с полиморфным полем:

```json
{"@class":"java.lang.Runtime","exec":"..."}
```

**Ожидание**

- `PolymorphicTypeValidator` отклоняет тип;
- `SerializationException` / `InvalidTypeIdException`;
- нет инстанцирования произвольного класса;
- в логе нет stacktrace с выполненным кодом.

**Проверка:** allowlist содержит только `io.github.vovten.eventflow.*` и разрешённые DTO.

---

### SER-07. Domain/legacy/envelope

```bash
for s in domain domain-legacy envelope-domain raw-external; do
  echo "--- $s"
  curl -s -X POST "http://localhost:8080/api/orders/createOrder?scenario=$s" \
    -H 'Content-Type: application/json' \
    -d '{"customerName":"'$s'","product":"p","quantity":1,"price":1.0}'
done
```

**Ожидание**

| scenario | event type | результат |
|---|---|---|
| `domain` | inner `event.DomainOrderEvent` | `UNDEFINED` (`PERSISTED`), listener выполняется |
| `domain-legacy` | outer `example.DomainOrderEvent` | `UNDEFINED`, без listener'а и без ack |
| `envelope-domain` | `EnvelopeDomainOrderEvent` | `UNDEFINED` (`PERSISTED`), listener выполняется |
| `raw-external` | `ExternalOrderCreatedEvent` | `UNDEFINED` (`PERSISTED`), listener выполняется |

**Важно:** все перечисленные события имеют lifecycle `PERSISTED`. Они сохраняются
один раз и не получают lifecycle-ack'ов, поэтому терминальный статус — `UNDEFINED`,
а не `HANDLED` и не `DEAD`. Для `domain-legacy` listener'а нет: событие остаётся
`UNDEFINED` без `NoHandlerAck` (только DEBUG `No handlers found`).
Детали — `API-04`, `API-05`, `API-09`, `APP-07..APP-09`.

Нет `ClassCastException`, `SerializationException`.

---

### SER-08. Raw external JSON

`raw-external` отправляет «сырой» JSON без обёртки.

**Ожидание**

- все поля (`orderId`, `customerName`, `product`, `quantity`, `price`) сохранены;
- нет потери `price` из-за `double`/`BigDecimal`;
- listener получает заполненный объект.

---

### SER-09. 2MB payload

См. `KAF-07`.

**Ожидание**

- bounded ошибка (`max.request.size`), не OOM;
- HTTP не висит;
- приложение остаётся живым;
- событие `UNDEFINED`.

---

### SER-10. Unicode/escape

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default' \
  --data-urlencode 'message=ё "quoted" \ backslash
newline'
```

**Ожидание**

- сообщение в логе идентично;
- нет `MalformedInputException`;
- JSON escaping корректный;
- БД хранит UTF-8.

---

### SER-11. Даты/числа

**Unit/contract:**

- `Instant`/`OffsetDateTime` с наносекундами;
- `BigDecimal("1.10")` не превращается в `1.1` с потерей;
- `long` > 2^53 не теряет точность;
- null даты допустимы.

**Ожидание**

- roundtrip без искажений;
- сравнение `equals` истинно;
- формат ISO-8601.

---

### SER-12. Unknown field

Отправить JSON с `"unexpected":"x"`.

**Ожидание**

- зависит от `FAIL_ON_UNKNOWN_PROPERTIES`;
- если `false` — поле игнорируется, событие обрабатывается;
- если `true` — `SerializationException` с понятным сообщением;
- поведение одинаково для Kafka и REST.

Зафиксировать фактическое значение в отчёте.

---

### SER-13. `envelope-domain`

`EnvelopeDomainOrderEvent` содержит `payload` + `metadata`.

**Ожидание**

- envelope и вложенный domain десериализуются;
- metadata не теряется;
- `eventType` соответствует `EnvelopeDomainOrderEvent`;
- listener получает оба уровня;
- статус `UNDEFINED` (`PERSISTED`, без lifecycle-ack'ов).

---

### SER-14. Null payload

**Статус: `BLOCKED (payload NOT NULL)`.**

Колонка `event_store.payload` объявлена `NOT NULL`, поэтому SQL-фикстура
`UPDATE event_store SET payload = NULL` невозможна. Для проверки нечитаемого
payload используется `RT-D-09`/`RT-DEL-06` (повреждённый JSON): ожидается
`PAYLOAD_UNREADABLE`/`SerializationException` и `DEAD`, без `NullPointerException`
и вечного retry.

---

## 4. Критерии PASS

- [ ] `myJson` не пишет magic byte `0x03`.
- [ ] Legacy `0x7b` читается.
- [ ] Unknown code → `SerializationException`, не NPE.
- [ ] Полиморфизм ограничен allowlist.
- [ ] 2MB не приводит к OOM/hang.
- [ ] Unicode и числа без искажений.
- [ ] Corrupt payload → `PAYLOAD_UNREADABLE`; NULL payload — `BLOCKED (payload NOT NULL)`.
