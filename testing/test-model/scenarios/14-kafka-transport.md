# Scenarios: Kafka and transport

**Scope:** `KafkaInTransport`, `KafkaOutTransport`, `BroadcastKafkaOutTransport`, offsets, at-least-once, poison pill, key resolver, shutdown.
**Covers:** F-0001, F-0006, F-0007, F-0015, F-0016, F-0017, F-0018, F-0019, D-6.

> **List overrides:** the commands below that override `transports[N]`/`channels[N]`
> are given as a logical configuration. In Spring Boot, use
> `--spring.config.additional-location=file:/tmp/scenario.yaml` and override
> the entire list (see `03-environment.md` §6).

---

## 1. Setup

```bash
kcat -b localhost:9092 -L
```

For isolation, use a unique topic:

```bash
TOPIC=test2-kaf-$(date +%s)
echo "$TOPIC"
```

Verify that the topic is created/available. If auto-create is disabled:

```bash
kcat -b localhost:9092 -t "$TOPIC" -P <<< '{}'
```

---

## 2. Scenario matrix

| ID | P | Check | Expectation |
|---|---|---|---|
| KAF-01 | P0 | earliest for a new group | backlog is processed |
| KAF-02 | P0 | commit-after-processing | offset is not committed before completion |
| KAF-03 | P0 | poison pill does not block | error, skip, next event processed |
| KAF-04 | P1 | re-delivery after restart | at-least-once, duplicates allowed |
| KAF-05 | P0 | broadcast to all partitions | 3 records, 1 processing, 2 duplicates |
| KAF-06 | P2 | unified future contract | error always via future |
| KAF-07 | P1 | max.request.size=1MB | 2MB rejected by the client |
| KAF-08 | P1 | bounded close | shutdown < 5s |
| KAF-09 | P2 | key resolver | key/partition by strategy |
| KAF-10 | P2 | legacy JSON 0x7b | message deserialized |
| KAF-11 | P1 | offset on handler error | offset is not committed before retry/ack |

---

## 3. Detailed P0 procedures

### KAF-01. Earliest for a new consumer group

**Phase A: publisher-only, dispatcher disabled**

```bash
TOPIC=test2-kaf-$(date +%s)

java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8081 \
  --event-flow.dispatcher.enabled=false \
  --event-flow.publisher.channels[1].transports[0].topics="$TOPIC" \
  --logging.file.name=testing/test-model/runs/kafka/publisher.log &
```

Publish 3 external events:

```bash
for i in 1 2 3; do
  curl -s -X POST 'http://localhost:8081/api/orders/createOrder' \
    -H 'Content-Type: application/json' \
    -d "{\"customerName\":\"backlog-$i\",\"product\":\"p\",\"quantity\":1,\"price\":1.0}"
done
```

Check the records:

```bash
kcat -b localhost:9092 -t "$TOPIC" -p 0 -o beginning -e -C -q | wc -l
```

Stop the application.

**Phase B: consumer with a new group**

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.dispatcher.transports[1].topics="$TOPIC" \
  --event-flow.dispatcher.transports[1].consumer-group=earliest-$(date +%s) \
  --logging.level.io.github.vovten.eventflow.transport=DEBUG \
  --logging.file.name=testing/test-model/runs/kafka/consumer.log
```

**Expectation**

- log: `Resetting offset for partition ... to position FetchPosition{offset=0}`;
- 3 × `ExternalOrderCreatedEvent ... processed`;
- lag=0;
- no backlog is skipped.

**Regression:** `auto.offset.reset=latest` or 0 events processed — FAIL.

---

### KAF-03. Poison pill

Run an application where **both the publisher and the dispatcher** look at `$TOPIC`:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --event-flow.publisher.channels[1].transports[0].topics="$TOPIC" \
  --event-flow.dispatcher.transports[1].topics="$TOPIC" \
  --event-flow.dispatcher.transports[1].consumer-group=poison-$(date +%s) \
  --logging.file.name=testing/test-model/runs/kafka/poison.log &
```

Send garbage to the topic the application listens to:

```bash
printf '\x99\x88\x77\x66\x55\x44' | kcat -b localhost:9092 -t "$TOPIC" -P
```

Then publish a valid event:

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"after-poison","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- `ERROR ... Failed to deserialize event from topic ... record is skipped and its offset will be committed`;
- the application does not crash;
- the next valid event is processed;
- the offset of the garbage record does not block the partition.

**Check**

```bash
grep 'Failed to deserialize' testing/test-model/runs/kafka/*.log
grep 'after-poison\|ExternalOrderCreatedEvent.*processed' testing/test-model/runs/kafka/*.log
```

---

### KAF-05. Broadcast

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=broadcast' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"b","product":"p","quantity":1,"price":1.0}'
```

**Expectation**

- `BroadCastOrderCreatedEvent` goes to all partitions of `test2` (usually 3);
- a record appears in each partition;
- the consumer receives 3 copies;
- one is processed, two — `duplicate event` (idempotent);
- status `HANDLED` once;
- no loss in the "unsuccessful" partitions.

**Check**

```bash
for p in 0 1 2; do
  echo -n "p$p: "; kcat -b localhost:9092 -t test2 -p $p -o beginning -e -C -q | wc -l
done
grep -c 'duplicate event' "$LOG"
```

**Regression:** broadcast goes as a single record to a sticky partition — FAIL (D-6).

---

## 4. Detailed P1/P2 procedures

### KAF-02. Commit-after-processing

**Fixture needed:** `SlowExternalListener` that sleeps for N seconds and/or fails.

**Procedure**

1. Run the consumer with the fixture `slow=30s`.
2. Publish 3 events.
3. After 5s check the offsets.
4. `SIGKILL` the application.
5. Start again with the same group.

**Expectation**

- offsets are **not** moved to end until the handler completes;
- after restart the 3 events are delivered again;
- the handler is executed again (at-least-once).

**Regression:** offsets=end, 0 re-delivery — FAIL (F-0001).

Until the fixture — `BLOCKED (fixture)`.

---

### KAF-04. Re-delivery after restart

1. Stop the consumer during processing (or before commit).
2. Start again with the same group.

**Expectation**

- messages not confirmed by offset are delivered again;
- duplicates do not cause a double `HANDLED` (idempotency/ack);
- the listener may execute again — this is acceptable.

---

### KAF-06. Unified future contract

**Unit/contract.**

Check:

- `send()` on a closed transport returns a failed future, not a synchronous throw;
- sync serialization error → failed future;
- async Kafka failure → `SendResult.failure` in the future;
- `CompletionException` is normalized by the channel.

There is no E2E trigger for a closed transport. `BLOCKED (unit)`.

---

### KAF-07. Max request size

Publish an event with ~2MB metadata:

```bash
python3 - <<'PY' > /tmp/big-order.json
import json
print(json.dumps({
  "customerName": "big",
  "product": "x" * 2_000_000,
  "quantity": 1,
  "price": 1.0
}))
PY

curl -s -o /tmp/big-response.json -w '%{http_code}\n' \
  -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  --data-binary @/tmp/big-order.json
```

**Expectation**

- rejection on the client: `The message is ... larger than 1048576, which is the value of the max.request.size configuration`;
- in the log `max.request.size=1048576`, not 5MB;
- event `UNDEFINED`, without a DELIVERY row (PERSISTED);
- the request does not hang.

---

### KAF-08. Bounded close

```bash
PID=$(pgrep -f 'event-flow-spring-example-0.0.1.jar')
START=$(date +%s.%N)
kill -TERM "$PID"
while kill -0 "$PID" 2>/dev/null; do sleep 0.1; done
END=$(date +%s.%N)
echo "shutdown=$(echo "$END - $START" | bc)"
```

**Expectation**

- shutdown < 5s;
- `KafkaInTransport stopped`;
- `UnifiedEventDispatcher stopped`;
- `HikariPool-1 - Shutdown completed`;
- no `producer.close` hang.

---

### KAF-09. Key resolver

The external channel uses `key: bean:customKafkaKeyResolver`.

Publish 10 `ExternalOrderCreatedEvent` with different `processId`/orderId.

**Expectation**

- the key matches the resolver strategy;
- events are distributed across partitions according to the key;
- with `none` — sticky/round-robin;
- unknown bean/strategy → fail-fast at startup.

---

### KAF-10. Legacy JSON

1. Obtain a valid record from `test2`:

```bash
kcat -b localhost:9092 -t test2 -p 0 -o beginning -c 1 > /tmp/event.bin
xxd -l 1 /tmp/event.bin
```

2. Verify that the first byte is `7b` (`{`), without a magic byte.
3. Send it back to the topic.
4. Check the processing.

**Expectation**

- `getByData` detects legacy JSON;
- the event is deserialized and processed;
- the custom `myJson` does not break legacy routing.

---

### KAF-11. Offset on handler error

**Fixture needed:** an external listener that fails/hangs.

1. Run the consumer with the fixture.
2. Publish 1 event.
3. Wait for the handler error.
4. Check the committed offset and restart.

**Expectation**

- the offset does not move until processing is complete and the ack is sent;
- after restart the message is delivered again;
- the status in the DB is not `HANDLED` if processing did not complete;
- at-least-once, not at-most-once.

Until the fixture — `BLOCKED (fixture)`.

---

## 5. PASS criteria

- [ ] A new group reads the backlog (earliest).
- [ ] A poison pill does not block the partition.
- [ ] Broadcast delivers to all partitions and is deduplicated.
- [ ] A 2MB message is rejected by the client with a clear error.
- [ ] Shutdown < 5s.
- [ ] No event loss on restart within the at-least-once bounds.
