# Scenarios: publication, Envelope, serialization, Kafka keys

**Scope:** all publication entry points, event construction styles, `Envelope`
factories, serialization round-trips, and `EventKeyResolver`.
**Profile:** `fixtures` (`--spring.profiles.active=fixtures`).
**Covers:** `EventPublisher.publish/prepare`, `Envelope`, `EventSerializerFactory`,
`MyJsonSerializer`, `CustomKafkaKeyResolver`, internal/external/broadcast channels.

> Fixture endpoints live under `/api/fixture`. Kafka checks use an isolated topic
> with three partitions and a dedicated consumer group.

---

## 1. Scenario matrix

### Publication variants

| ID | P | Check | Expected |
|---|---|---|---|
| PUB-01 | P0 | `publish(Event)` | listener once |
| PUB-02 | P0 | `publish(POJO)` | wrapped in Envelope, listener once, persisted |
| PUB-03 | P0 | `publish(processId, POJO)` | processId in the stored event |
| PUB-04 | P0 | `prepare(POJO).withProcessId().withMetadata()` | metadata and processId persisted |
| PUB-05 | P0 | `prepare(...).withEventId(...)` | stored event keeps the explicit id, `HANDLED` |
| PUB-06 | P0 | `publish(Envelope.of(...))` | listener once |
| PUB-07 | P0 | `@Event` POJO | internal+external; 1 Kafka copy |
| PUB-08 | P1 | deprecated `TraceableEvent` | listener once |
| PUB-09 | P1 | `withChannels(internal)` | no Kafka copy |
| PUB-10 | P1 | `withChannels(external)` | exactly 1 Kafka copy |
| PUB-11 | P1 | `withChannels(broadcast)` | exactly 3 Kafka copies |
| PUB-12 | P1 | event with internal+external+broadcast | exactly 4 Kafka copies |
| PUB-13 | P2 | `withOccurredAt(...)` | timestamp preserved |
| PUB-14 | P1 | direct `dispatcher.dispatch(event)` | listeners run, nothing persisted |
| PUB-15 | P1 | same eventId published twice | one side effect |

### Envelope variants

| ID | P | Check | Expected |
|---|---|---|---|
| ENV-01 | P0 | `Envelope.of(payload)` | listener once |
| ENV-02 | P0 | `Envelope.of(eventId, payload)` | stored id matches |
| ENV-03 | P0 | `Envelope.of(payload, processId)` | processId stored |
| ENV-04 | P0 | `Envelope.of(eventId, processId, payload)` | both stored |
| ENV-05 | P1 | `Envelope.of(payload, external)` | 1 Kafka copy |
| ENV-06 | P1 | constructor with metadata | metadata and processId stored |
| ENV-07 | P1 | `Envelope.of(POJO)` | POJO payload preserved |
| ENV-08 | P1 | `Envelope.of(annotated @Event)` | annotation channels resolved |
| ENV-09 | P1 | explicit internal channel | no Kafka copy |
| ENV-10 | P1 | explicit broadcast channel | 3 Kafka copies |

### Serialization

| ID | P | Check | Expected |
|---|---|---|---|
| SER2-01 | P0 | myJson Envelope round-trip | first byte `0x7b`, legacy detection `json`, fields preserved |
| SER2-02 | P0 | myJson POJO payload round-trip | `PojoCountPayload` restored |
| SER2-03 | P1 | annotated payload round-trip | channels resolved from `@Event` |
| SER2-04 | P1 | explicit channels after round-trip | not serialized; payload channels win |

### Kafka key resolver

| ID | P | Check | Expected |
|---|---|---|---|
| KEY-01 | P0 | external event | key `custom-<orderId>` |
| KEY-02 | P1 | external event with null orderId | key `null` |
| KEY-03 | P1 | non-external event | key `null` |
| KEY-04 | P1 | annotated event | key `null` |
| KEY-05 | P0 | real Kafka record | record key `custom-<orderId>` |
| KEY-06 | P1 | two events with the same orderId | both land in the same partition |

---

## 2. Procedures

### PUB-01…PUB-06

```bash
curl -s -X POST 'http://localhost:8080/api/fixture/publish/direct?marker=p01'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/pojo?marker=p02'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/pojo-process?marker=p03&processId=<uuid>'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/prepare?marker=p04&processId=<uuid>&metadata=meta'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/with-event-id?eventId=<uuid>&marker=p05'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope?marker=p06'
```

Verify listener counters via `/api/fixture/state` and rows via
`event_store_pub_<ts>`.

### PUB-07…PUB-12 (channels)

```bash
curl -s -X POST 'http://localhost:8080/api/fixture/publish/annotated?marker=p07'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/traceable?marker=p08'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/with-channels?marker=p09&channels=internal'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/with-channels?marker=p10&channels=external'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/with-channels?marker=p11&channels=broadcast'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/all-channels?marker=p12'
```

Count Kafka records per partition by the unique marker:

```bash
kcat -C -b localhost:9092 -t "$TOPIC" -p 0 -o -5000 -e -q | grep -c '"marker":"p12"'
```

Expected Kafka copies: P07=1, P09=0, P10=1, P11=3, P12=4.
Listener side effects must be exactly 1 (idempotency).

### PUB-13…PUB-15

```bash
curl -s -X POST 'http://localhost:8080/api/fixture/publish/with-occurred-at?marker=p13&occurredAt=2020-01-02T03:04:05Z'
curl -s -X POST 'http://localhost:8080/api/fixture/dispatch?marker=p14'
# publish the same eventId twice
curl -s -X POST 'http://localhost:8080/api/fixture/publish/with-event-id?eventId=<uuid>&marker=p15'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/with-event-id?eventId=<uuid>&marker=p15'
```

`dispatcher.dispatch` must invoke the listener but create no `event_store` row.

### ENV-01…ENV-10

```bash
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope?marker=e01'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope/event-id?eventId=<uuid>&marker=e02'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope/process?processId=<uuid>&marker=e03'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope/event-process?eventId=<uuid>&processId=<uuid>&marker=e04'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope/channels?marker=e05&channels=external'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope/metadata?marker=e06&processId=<uuid>&metadata=envmeta'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope/pojo?marker=e07'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope/annotated?marker=e08'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope/channels?marker=e09&channels=internal'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/envelope/channels?marker=e10&channels=broadcast'
```

### SER2-01…SER2-04

```bash
curl -s -X POST 'http://localhost:8080/api/fixture/serialization/roundtrip?marker=s01&processId=<uuid>&metadata=ser'
curl -s -X POST 'http://localhost:8080/api/fixture/serialization/roundtrip-pojo?marker=s02'
curl -s -X POST 'http://localhost:8080/api/fixture/serialization/roundtrip-annotated?marker=s03'
curl -s -X POST 'http://localhost:8080/api/fixture/serialization/roundtrip?marker=s04&channels=external'
```

Expected: first byte `0x7b`, detected serializer `json`, payload type restored,
processId/metadata preserved. Explicit channels are transient and are not
serialized; after deserialization channels come from the payload annotation
(or the internal default).

### KEY-01…KEY-06

```bash
curl -s 'http://localhost:8080/api/fixture/key?type=external&orderId=42'
curl -s 'http://localhost:8080/api/fixture/key?type=external-null'
curl -s 'http://localhost:8080/api/fixture/key?type=count'
curl -s 'http://localhost:8080/api/fixture/key?type=annotated'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/external?orderId=4242&marker=k05'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/external?orderId=5151&marker=k06a'
curl -s -X POST 'http://localhost:8080/api/fixture/publish/external?orderId=5151&marker=k06b'
```

Expected: `custom-42`, `null`, `null`, `null`; Kafka records carry
`custom-<orderId>` keys, and equal keys map to the same partition.

---

## 3. PASS criteria

- [ ] Every publication entry point delivers exactly once.
- [ ] `prepare` preserves eventId, processId, metadata, occurredAt and channels.
- [ ] `Envelope` factories preserve ids/processId/metadata and route by channels.
- [ ] Serialization round-trips preserve ids, processId, metadata and payload type.
- [ ] Channel routing counts match internal/external/broadcast semantics.
- [ ] `EventKeyResolver` returns the custom key and keeps equal keys in one partition.
