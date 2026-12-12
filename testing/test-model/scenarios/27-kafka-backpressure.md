# Scenarios: Kafka backpressure (`BP-KAF-*`)

**Scope:** `BackpressureController`, `PartitionStateTracker` in-flight/buffer
accounting, per-partition pause/resume, consumer offset commit after processing,
and the interaction of the dispatcher `concurrency-limit` (`BLOCK`/`REJECT`) with
the Kafka consume loop.
**Profile:** `fixtures` + `evf-kafka-backpressure.yaml` (one-partition isolated
topic and consumer group).
**Covers:** pause at the in-flight threshold, resume after processing, bounded
in-flight growth, offset commit only after processing, no rebalance under normal
sizing, and `REJECT` never blocking the poll loop.

> **Library prerequisite.** `BP-KAF-01`/`BP-KAF-02` use the Kafka
> backpressure added in 1.4.0 (present in 2.0.0). `BP-KAF-03` additionally needs
> the dispatcher `REJECT` policy **and** the `TRANSPORT` wiring from
> `e698bea`+`19bfbf2`. The harness checks the fat-jar and records
> `BP-KAF-03` as `BLOCKED` when the policy/wiring is missing.

> **Fixture:** `ExternalSlowEvent` (MANAGED, `ExternalEventChannel`) with the
> listener `FixtureListeners.onExternalSlow`; published through
> `POST /api/fixture/events/slow-external?delayMs=D`. The same application both
> produces to and consumes from the isolated topic.

> **Harness:** `harness/run_kafka_backpressure.py` creates one-partition topics
> `evf-bpkaf-<stamp>-0N`, starts the application on port 8084 with per-scenario
> `${EVF_MAX_IN_FLIGHT}`/`${EVF_MAX_BUFFERED}`, and deletes the topics afterwards.

---

## 1. Contract under test

| Mechanism | Expected |
|---|---|
| in-flight threshold | a partition is paused when `inFlight >= max-in-flight-records-per-partition` |
| buffer cap | a partition is paused when `buffered >= max-buffered-records-per-partition` (default `2 × in-flight`) |
| resume | paused partitions resume once both counters drop below their limits |
| offsets | an offset is committed only after the record's processing future completes |
| `BLOCK` + limit | the poll loop may wait for a dispatcher permit; with sane sizing the wait stays below `max.poll.interval.ms` (no rebalance) |
| `REJECT` + limit | the poll loop never waits; refused dispatches complete with `OVERLOAD` without local retries (no amplification) |
| one batch | a single `poll()` may overshoot the thresholds by up to `max.poll.records`; the pause bounds the **next** poll, not the current batch |

The in-flight limit is a pause threshold, not a hard concurrency cap. To observe
backpressure deterministically, the harness publishes records with a small gap so
the consumer polls them in several batches; a single large batch can be admitted
at once.

---

## 2. Setup

```bash
export EVF_RUN=testing/test-model/runs/<date>_<name>
mkdir -p "$EVF_RUN"/{logs,results,sql}

# The harness creates the per-scenario topics; the app is started with:
#   EVF_TOPIC=evf-bpkaf-<stamp>-01
#   EVF_GROUP=evf-bpkaf-<stamp>-01
#   EVF_MAX_IN_FLIGHT=2 / EVF_MAX_BUFFERED=4
java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8084 \
  --spring.profiles.active=fixtures \
  --spring.config.additional-location=file:testing/test-model/harness/etc/evf-kafka-backpressure.yaml \
  --event-flow.publisher.lifecycle.retry.delivery.enabled=false \
  --logging.level.io.github.vovten.eventflow.transport.incoming.kafka=DEBUG
```

`evf-kafka-backpressure.yaml` wires the publisher `external` channel and the
dispatcher Kafka transport to the same `${EVF_TOPIC}` and sets the two
per-partition limits from the environment.

Create a one-partition topic manually (the harness does this automatically):

```bash
docker run --rm --network host apache/kafka:latest \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic evf-bpkaf-manual \
  --partitions 1 --replication-factor 1
```

Startup/oracles:

```bash
curl -s localhost:8084/actuator/health                 # UP
grep 'Paused partitions due to backpressure' "$EVF_RUN/logs/bp-kaf-01.log"
grep 'Resumed partitions after backpressure' "$EVF_RUN/logs/bp-kaf-01.log"
grep -i 'rebalance\|Revoke previously assigned' "$EVF_RUN/logs/bp-kaf-01.log"
```

---

## 3. Scenario matrix

| ID | P | Requires | Check | Expectation |
|---|---|---|---|---|
| BP-KAF-01 | P0 | 1.4.0 transport | in-flight pause/resume, `max-in-flight=2`, `max-buffered=4`, 6 × `ExternalSlowEvent(1500)` published with a 300 ms gap | partition pauses and resumes; at 2 s not all 6 are handled; all 6 finish; offsets ≥ 6; no rebalance |
| BP-KAF-02 | P1 | 1.4.0 transport | `BLOCK` + `concurrency-limit=4`, `max-in-flight=4`, 8 × `ExternalSlowEvent(1000)` with a 200 ms gap | pause and resume; all 8 handled; offsets ≥ 8; no rebalance |
| BP-KAF-03 | P1 | step 3 policy + wiring | `REJECT` + `concurrency-limit=1`, `max-in-flight=100`, 4 × `ExternalSlowEvent(1500)` | exactly 1 handler runs at 6 s and at 9 s (no local-retry amplification); poll loop not blocked; no rebalance |

Kafka regression under standard settings is covered by `KAF-01..KAF-11`
(`14-kafka-transport.md`). `BP-KAF-02` adds the dispatcher-limit dimension on
top of the transport pause mechanism.

---

## 4. Detailed procedures

### BP-KAF-01. In-flight pause/resume

```bash
# topic/group are created by the harness
for i in 1 2 3 4 5 6; do
  curl -s -X POST 'localhost:8084/api/fixture/events/slow-external?delayMs=1500'
  sleep 0.3
done
sleep 2
curl -s localhost:8084/api/fixture/state
```

**Expectation**

- at 2 s only the first wave is done (`externalSlow:<id>` count < 6);
- the log contains `Paused partitions due to backpressure or failure` and later
  `Resumed partitions after backpressure`;
- all 6 counters appear within the timeout;
- the committed offset sum for the group reaches `6`;
- no `Revoke previously assigned partitions` / `rebalance` line.

The pause is triggered once `inFlight >= 2`. Because rules are published with a
gap, the third record waits in the topic until a handler releases the partition.

---

### BP-KAF-02. Dispatcher `BLOCK` + Kafka pause regression

Start with `--event-flow.dispatcher.thread-pool.concurrency-limit=4`,
`EVF_MAX_IN_FLIGHT=4`, `EVF_MAX_BUFFERED=8`, then publish 8 slow events with a
200 ms gap (`delayMs=1000`).

**Expectation:** the partition pauses at the in-flight threshold and resumes
after the handlers finish; all 8 events are handled and committed; no rebalance
(the poll wait is far below `max.poll.interval.ms`).

---

### BP-KAF-03. `REJECT` on Kafka

Start with `--event-flow.dispatcher.thread-pool.concurrency-limit=1`,
`--event-flow.dispatcher.thread-pool.overload-policy=reject`,
`EVF_MAX_IN_FLIGHT=100` (so the transport does not pause), then publish 4 slow
events (`delayMs=1500`, 200 ms gap).

**Expectation**

- exactly **one** `externalSlow:<id>` counter at 6 s and still one at 9 s — the
  single permit admits one event and the three `OVERLOAD` refusals are not
  retried locally;
- the consume loop keeps polling (no pause at the transport level);
- no rebalance.

> **Durability limitation:** these fixture events are published outside a
> transaction, so no `event_store` row exists and lifecycle acks are "unknown".
> A `REJECT` handoff to the durable retry therefore cannot be demonstrated with
> this fixture; the scenario verifies the non-blocking/anti-amplification
> contract only. Durable handoff requires a persisted MANAGED event
> (`26-dispatcher-backpressure.md` / `OUT-*` cover the store path).

---

## 5. Evidence

Write verdicts to `$EVF_RUN/results/kafka-backpressure.tsv`:

```text
BP-KAF-01	PASS|FAIL|BLOCKED	handledAt2s=... finished=... offsets=... paused=... resumed=... noRebalance=...
BP-KAF-02	PASS|FAIL|BLOCKED	finished=... offsets=... paused=... resumed=... noRebalance=...
BP-KAF-03	PASS|FAIL|BLOCKED	handledAt6s=... handledAt9s=... noRebalance=...
```

Attach:

- the pause/resume DEBUG lines and the absence of rebalance lines;
- `/api/fixture/state` samples for the completion waves;
- `/api/fixture/committed?group=...` offsets for BP-KAF-01/02;
- the topic/group names and the per-scenario `max-in-flight`/`max-buffered`.
