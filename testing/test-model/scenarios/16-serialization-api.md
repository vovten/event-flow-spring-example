# Scenarios: serialization and API

**Scope:** `EventSerializer`, `MyJsonSerializer`, legacy JSON, polymorphism, `SerializationException`, REST DTO, graceful degradation.
**Covers:** F-0013, F-0016, F-0018, F-0025, D-4.

---

## 1. Scenario matrix

| ID | P | Check | Input | Expectation |
|---|---|---|---|---|
| SER-01 | P0 | default JSON roundtrip | `RetryDemoEvent` | fields preserved |
| SER-02 | P0 | null/empty fields | `product=null` | no NPE, meaningful error/value |
| SER-03 | P0 | `myJson` code=3 | `DomainOrderEvent` | JSON without magic byte |
| SER-04 | P0 | legacy JSON 0x7b | raw `{...}` | deserialized |
| SER-05 | P1 | unknown type code | bytes `0x09...` | `SerializationException`, not NPE |
| SER-06 | P1 | unsafe type | payload with `@class` | rejected |
| SER-07 | P1 | domain/legacy/envelope | 3 orders scenario | outcomes per table; legacy → `UNDEFINED` |
| SER-08 | P1 | raw external JSON | `raw-external` | no field loss |
| SER-09 | P1 | 2MB payload | large JSON | bounded error |
| SER-10 | P2 | unicode/escape | `ё`, `"`, `\n` | without distortion |
| SER-11 | P2 | dates/numbers | ISO/fractional | precision preserved |
| SER-12 | P2 | unknown field | extra field | forward-compatible or explicit error |
| SER-13 | P1 | `envelope-domain` | 2 payloads | both valid |
| SER-14 | P2 | null payload | SQL null | `PAYLOAD_UNREADABLE`, not NPE |

---

## 2. Detailed P0 procedures

### SER-01. Default roundtrip

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default&message=roundtrip'
```

**Expectation**

- `message=roundtrip` is visible in the listener log;
- `policyName=default`;
- `failures=0`;
- after `HANDLED` the payload in the DB contains all fields.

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

**Expectation**

- metadata validation: `metadata value for key 'product-id' must not be null`;
- transaction is rolled back;
- no `NullPointerException` in the stack;
- no event in the DB.

> **Metadata contract (HUNT-09, variant A):** `null` is forbidden, while empty and
> blank values are **allowed**. `product=""` and `product=" "` yield HTTP 200
> and are stored in metadata; this is not a library defect. Strict validation
> of the business field `product` is the application's responsibility, not `DefaultEventBuilder`'s.

---

### SER-03. `myJson` code=3

`schema=domain`.

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=domain' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"ser","product":"p","quantity":1,"price":1.0}'
```

Check the payload:

```bash
docker exec my-postgres psql -U vova -d eventflow -tAc \
  "select encode(convert_to(payload,'UTF8'),'hex') from event_store where event_id='$EVENT_ID';"
```

**Expectation**

- first byte `7b` (`{`), **not** `03`;
- `MyJsonSerializer` code=3 is the serializer identifier in the config, not a magic byte;
- repeated reading with the same serializer succeeds.

**Regression:** the payload starts with `0x03` and breaks legacy fallback — FAIL.

---

### SER-04. Legacy JSON 0x7b

1. Take a valid `domain` record from Kafka/DB.
2. Make sure the first byte is `7b`.
3. Send to topic/DB.
4. Process.

**Expectation**

- `KafkaRecordDelivery`: `getByData(data[0])` does not find a serializer with code `0x7b`;
- legacy fallback detects JSON by `0x7b`;
- the event is deserialized as `DomainOrderEvent`;
- no `Unknown serializer code 123`.

---

## 3. Detailed P1/P2 procedures

### SER-05. Unknown type code

**Unit/contract** or Kafka injection:

```bash
printf '\x09\x7b\x7d' | kcat -b localhost:9092 -t test2 -P
```

**Expectation**

- `SerializationException: Unknown serializer code: 9`;
- message skip/commit, the application is alive;
- no `ArrayIndexOutOfBoundsException`, `NullPointerException`.

---

### SER-06. Unsafe type

Send JSON with a polymorphic field:

```json
{"@class":"java.lang.Runtime","exec":"..."}
```

**Expectation**

- `PolymorphicTypeValidator` rejects the type;
- `SerializationException` / `InvalidTypeIdException`;
- no instantiation of an arbitrary class;
- no stacktrace with executed code in the log.

**Check:** the allowlist contains only `io.github.vovten.eventflow.*` and allowed DTOs.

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

**Expectation**

| scenario | event type | result |
|---|---|---|
| `domain` | inner `event.DomainOrderEvent` | `UNDEFINED` (`PERSISTED`), listener executes |
| `domain-legacy` | outer `example.DomainOrderEvent` | `UNDEFINED`, without a listener and without ack |
| `envelope-domain` | `EnvelopeDomainOrderEvent` | `UNDEFINED` (`PERSISTED`), listener executes |
| `raw-external` | `ExternalOrderCreatedEvent` | `UNDEFINED` (`PERSISTED`), listener executes |

**Important:** all listed events have lifecycle `PERSISTED`. They are persisted
once and do not receive lifecycle acks, so the terminal status is `UNDEFINED`,
not `HANDLED` and not `DEAD`. For `domain-legacy` there is no listener: the event remains
`UNDEFINED` without `NoHandlerAck` (only DEBUG `No handlers found`).
Details — `API-04`, `API-05`, `API-09`, `APP-07..APP-09`.

No `ClassCastException`, `SerializationException`.

---

### SER-08. Raw external JSON

`raw-external` sends "raw" JSON without a wrapper.

**Expectation**

- all fields (`orderId`, `customerName`, `product`, `quantity`, `price`) are preserved;
- no loss of `price` due to `double`/`BigDecimal`;
- the listener receives a populated object.

---

### SER-09. 2MB payload

See `KAF-07`.

**Expectation**

- bounded error (`max.request.size`), not OOM;
- HTTP does not hang;
- the application stays alive;
- event `UNDEFINED`.

---

### SER-10. Unicode/escape

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=0&policy=default' \
  --data-urlencode 'message=ё "quoted" \ backslash
newline'
```

**Expectation**

- the message in the log is identical;
- no `MalformedInputException`;
- JSON escaping is correct;
- the DB stores UTF-8.

---

### SER-11. Dates/numbers

**Unit/contract:**

- `Instant`/`OffsetDateTime` with nanoseconds;
- `BigDecimal("1.10")` does not turn into `1.1` with loss;
- `long` > 2^53 does not lose precision;
- null dates are allowed.

**Expectation**

- roundtrip without distortion;
- `equals` comparison is true;
- ISO-8601 format.

---

### SER-12. Unknown field

Send JSON with `"unexpected":"x"`.

**Expectation**

- depends on `FAIL_ON_UNKNOWN_PROPERTIES`;
- if `false` — the field is ignored, the event is processed;
- if `true` — `SerializationException` with a clear message;
- the behavior is the same for Kafka and REST.

Record the actual value in the report.

---

### SER-13. `envelope-domain`

`EnvelopeDomainOrderEvent` contains `payload` + `metadata`.

**Expectation**

- the envelope and the nested domain are deserialized;
- metadata is not lost;
- `eventType` matches `EnvelopeDomainOrderEvent`;
- the listener receives both levels;
- status `UNDEFINED` (`PERSISTED`, without lifecycle acks).

---

### SER-14. Null payload

**Status: `BLOCKED (payload NOT NULL)`.**

The `event_store.payload` column is declared `NOT NULL`, so the SQL fixture
`UPDATE event_store SET payload = NULL` is impossible. To check an unreadable
payload, `RT-D-09`/`RT-DEL-06` (corrupted JSON) is used: expect
`PAYLOAD_UNREADABLE`/`SerializationException` and `DEAD`, without `NullPointerException`
and endless retry.

---

## 4. PASS criteria

- [ ] `myJson` does not write magic byte `0x03`.
- [ ] Legacy `0x7b` is read.
- [ ] Unknown code → `SerializationException`, not NPE.
- [ ] Polymorphism is limited by the allowlist.
- [ ] 2MB does not lead to OOM/hang.
- [ ] Unicode and numbers without distortion.
- [ ] Corrupt payload → `PAYLOAD_UNREADABLE`; NULL payload — `BLOCKED (payload NOT NULL)`.
