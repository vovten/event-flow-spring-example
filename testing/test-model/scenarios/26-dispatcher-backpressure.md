# Scenarios: dispatcher backpressure (`BP-*`)

**Scope:** `EventDispatcher.DispatchOrigin`, acquire-before-submission on the transport consume-loop, `DispatcherOverloadPolicy` (`BLOCK`/`REJECT`), shared local-queue capacity, queue-full propagation to the publisher.
**Profile:** `fixtures` + an isolated local-queue-only additional YAML.
**Covers:** bounded concurrent execution, real backpressure to the poll loop, publisher visibility of queue-full, the `TRANSPORT` vs `INTERNAL` origin contract, permit release/reuse, `limit=0` compatibility, `REJECT` non-blocking overload handling, and `REJECT` without a limit failing fast.

> **Library prerequisite (all `BP-*`).** The scenarios verify the `event-flow`
> backpressure plan (`event-flow-dispatcher-backpressure-plan.md` §5):
>
> - `e698bea` — acquire-before-submission for `DispatchOrigin.TRANSPORT`
>   (core) **and** the Spring wiring
>   `dispatcher.start(event -> dispatcher.dispatch(event, TRANSPORT))`;
> - `19bfbf2` — `DispatcherOverloadPolicy` (`BLOCK`/`REJECT`) and
>   `event-flow.dispatcher.thread-pool.overload-policy`.
>
> The example `pom.xml` depends on `event-flow-spring` 2.0.0. A stale 2.0.0 in
> the local Maven repository can contain the core API but **not** the Spring
> wiring (the consume-loop then still dispatches `INTERNAL`, so there is no
> backpressure and the queue never fills). Rebuild and reinstall both modules
> before the run:
>
> ```bash
> cd /home/vovten/Projects/event-flow
> git log --oneline -3        # expect e698bea / 19bfbf2 in the history
> mvn -q -DskipTests install
> cd /home/vovten/Projects/event-flow-spring-example
> mvn clean package -DskipTests
> ```
>
> The harness prints a `library capabilities:` line and records the affected
> scenarios as `BLOCKED` when either capability is missing.

> **Fixture:** `BackpressureFixtureController` (`/api/fixture/backpressure/*`,
> profile `fixtures`):
>
> - `POST /burst?count=N&delayMs=D` — publishes N `SlowEvent`s and reports
>   `accepted`/`rejected` from the real publisher `SendResults` (queue-full
>   visibility);
> - `POST /dispatch?origin=transport|internal&marker=M` — calls
>   `dispatcher.dispatch(event, DispatchOrigin)` and reports the caller's wait
>   (`elapsedMs`, `doneAtReturn`, and for `REJECT` the `OVERLOAD` failure).

> **Harness:** `harness/run_dispatcher_backpressure.py` automates `BP-01..BP-09`
> on port 8083 with isolated lifecycle tables.

---

## 1. Contract under test

| Concept | Expected |
|---|---|
| `DispatchOrigin.TRANSPORT` | permit acquired **before** the handler task is submitted; a saturated limit blocks the calling (poll) thread |
| `DispatchOrigin.INTERNAL` | permit acquired **inside** the submitted task; the calling thread is never blocked, regardless of the policy |
| `BLOCK` (default) | transport waits for a permit; zero loss; local-queue fills and the publisher receives queue-full |
| `REJECT` | transport uses `tryAcquire`; on refusal the dispatch completes immediately with `FailureKind.OVERLOAD`, `retryable=true`, `retryAfterMs=100`, **without** consuming the handler retry budget |
| `limit=0` | no semaphore; behavior is the pre-fix path (no backpressure, unbounded submission) |
| `REJECT` + `limit=0` | context startup fails: `REJECT overload policy requires a concurrency limit` |
| shared queue | dispatcher-local-queue and publisher-local-queue must declare the **same** `capacity` (`ChannelConfiguration` rejects a mismatch) |

The snapshot/counters (`inFlight`, `rejectedTotal`) are **not** part of this
plan revision: they moved to P1.3 (Micrometer). The scenarios therefore use
behavioral oracles: completion waves, queue-full results, caller wait time,
handler counters and the failure marker.

---

## 2. Setup

Build the library and the application (see the prerequisite above), then start
an isolated instance:

```bash
export EVF_RUN=testing/test-model/runs/<date>_<name>
mkdir -p "$EVF_RUN"/{logs,results,sql}

java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8083 \
  --spring.profiles.active=fixtures \
  --spring.config.additional-location=file:testing/test-model/harness/etc/evf-backpressure.yaml \
  --event-flow.dispatcher.thread-pool.concurrency-limit=4 \
  --event-flow.publisher.lifecycle.store.table-name=evf_bp_store_<run> \
  --event-flow.publisher.lifecycle.retry.table-name=evf_bp_retry_<run> \
  --event-flow.publisher.lifecycle.retry.delivery.enabled=false \
  --logging.level.io.github.vovten.eventflow.autoconfig.config.DispatcherConfiguration=INFO
```

`evf-backpressure.yaml` keeps the dispatcher and publisher on the local queue
only (`capacity: 64`) and disables publisher transport retry so queue-full is
visible immediately. Use `evf-backpressure-full.yaml` (`capacity: 4`) for the
queue-full scenario.

Checks:

```bash
curl -s localhost:8083/actuator/health          # UP
curl -s localhost:8083/api/fixture/wiring       # dispatcher bean is present
```

Startup diagnostics (require the rebuilt library):

```text
Dispatcher overload policy: BLOCK (limit 4)
Concurrency limit applied: max 4 concurrent handler executions
```

With `limit=0`:

```text
Dispatcher concurrency-limit is 0 (unlimited): dispatcher backpressure is disabled. ...
```

---

## 3. Scenario matrix

| ID | P | Requires | Check | Expectation |
|---|---|---|---|---|
| BP-01 | P0 | step 1 wiring | bounded concurrency, `limit=4`, 12 × `SlowEvent(1000)` | all 12 accepted; at 1.4 s ≤ `limit+1` completions; total ≥ 2.7 s (3 waves); 12/12 handled |
| BP-02 | P0 | step 1 wiring | queue-full reaches the publisher, `capacity=4`, 20 × `SlowEvent(2000)` | `accepted+rejected=20`; `rejected>0`; `limit ≤ accepted ≤ limit+capacity+1`; every accepted event is handled |
| BP-03 | P0 | step 1 core | `TRANSPORT` blocks the caller, `INTERNAL` does not (limit saturated) | internal `elapsedMs < 500`; transport `elapsedMs ≥ 800` and > internal + 500 |
| BP-04 | P1 | step 1 core | permit release/reuse | a second burst after saturation completes (< 6 s); no permit leak |
| BP-05 | P1 | step 1 core | `limit=0` compatibility | 12 × `SlowEvent(1000)` complete in < 2.3 s (all concurrent) |
| BP-06 | P1 | step 3 | startup diagnostics | `overload policy: BLOCK (limit 4)`; `limit=0` logs the unlimited WARN |
| BP-07 | P1 | step 3 | `REJECT` never blocks the poll loop | saturated: `elapsedMs < 500`, future done, `failureKind=OVERLOAD`, `retryable=true`, `attempts=1`; rejected handler did not run |
| BP-08 | P1 | step 3 | `REJECT` bypasses local retry | 12 dispatched at `limit=4`: exactly 4 handlers run at 6 s and 9 s (no amplification, no delayed retries) |
| BP-09 | P1 | step 3 | `REJECT` without a limit | startup fails with `REJECT overload policy requires a concurrency limit` |

`BP-01`/`BP-02` are the backpressure proof: if the Spring wiring still dispatches
`INTERNAL`, the consume-loop drains the queue, all offers succeed and `BP-02`
fails. The harness records both as `BLOCKED` when the wiring is absent.

---

## 4. Detailed procedures

### BP-01. Bounded concurrency (BLOCK)

```bash
curl -s -X POST 'localhost:8083/api/fixture/backpressure/burst?count=12&delayMs=1000'
# t+1.4s
curl -s localhost:8083/api/fixture/state
```

**Expectation:** `accepted=12`, `rejected=0`; at 1.4 s at most 5
`slow:<id>` counters; all 12 by ~3.2 s (three 1-second waves at `limit=4`).

---

### BP-02. Queue-full reaches the publisher (small shared queue)

Start with `evf-backpressure-full.yaml` and `--concurrency-limit=4`, then:

```bash
curl -s -X POST 'localhost:8083/api/fixture/backpressure/burst?count=20&delayMs=2000'
```

**Expectation:** all 20 events are classified; `rejected > 0` from the real
`SendResults` (`Queue is full, event rejected`); `accepted` is bounded by
`limit + capacity + 1 = 9`; each accepted event is eventually handled; rejected
events never reach the listener.

---

### BP-03. `TRANSPORT` blocks, `INTERNAL` does not

Saturate the limit with four slow events, then dispatch one event through each
origin:

```bash
curl -s -X POST 'localhost:8083/api/fixture/backpressure/burst?count=4&delayMs=3000'
curl -s -X POST 'localhost:8083/api/fixture/backpressure/dispatch?origin=internal&marker=bp-03-internal'
curl -s -X POST 'localhost:8083/api/fixture/backpressure/dispatch?origin=transport&marker=bp-03-transport'
```

**Expectation:** the internal call returns immediately (`elapsedMs` ~0) and the
future is not done; the transport call waits for the next free permit
(`elapsedMs` ≈ the remaining handler delay). Both handlers eventually run
(`count:<marker>=1`).

---

### BP-04. Permit release

After the BP-03 saturation completes, publish a fresh burst:

```bash
curl -s -X POST 'localhost:8083/api/fixture/backpressure/burst?count=8&delayMs=100'
```

**Expectation:** all 8 are accepted and handled within a few seconds; no
permit leak after the saturation phase.

---

### BP-05. `limit=0` compatibility

Start with `--concurrency-limit=0` and repeat BP-01's burst.

**Expectation:** all 12 complete in < 2.3 s — virtual threads run them
concurrently; the limiting waves of BP-01 are absent. The unlimited WARN is
part of BP-06.

---

### BP-06. Startup diagnostics

```bash
grep 'Dispatcher overload policy' "$EVF_RUN/logs/bp-block.log"
grep 'concurrency-limit is 0 (unlimited)' "$EVF_RUN/logs/bp-unlimited.log"
```

**Expectation:** the BLOCK instance logs `Dispatcher overload policy: BLOCK
(limit 4)`; the `limit=0` instance logs the unlimited WARN.

---

### BP-07. `REJECT` never blocks the poll loop

Start with `--concurrency-limit=4 --overload-policy=reject`, saturate four
slow events, then:

```bash
curl -s -X POST 'localhost:8083/api/fixture/backpressure/dispatch?origin=transport&marker=bp-07-overload'
```

**Expectation:** `elapsedMs < 500`, `doneAtReturn=true`,
`failureKind=OVERLOAD`, `retryable=true`, `attempts=1`, and
`count:bp-07-overload = 0` (the rejected handler is not executed).

---

### BP-08. `REJECT` bypasses the local retry budget

With the same instance:

```bash
curl -s -X POST 'localhost:8083/api/fixture/backpressure/burst?count=12&delayMs=3000'
# at 6 s and again at 9 s
curl -s localhost:8083/api/fixture/state
```

**Expectation:** `accepted=12` (the queue accepts all), but exactly 4
`slow:<id>` counters at 6 s and at 9 s. If `OVERLOAD` were routed through the
local retry policy, the counters would grow towards 12 (amplification).

---

### BP-09. `REJECT` without a concurrency limit

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8083 --spring.profiles.active=fixtures \
  --spring.config.additional-location=file:testing/test-model/harness/etc/evf-backpressure.yaml \
  --event-flow.dispatcher.thread-pool.concurrency-limit=0 \
  --event-flow.dispatcher.thread-pool.overload-policy=reject
```

**Expectation:** the context fails to start with
`REJECT overload policy requires a concurrency limit; set concurrencyLimit(n)`.

---

## 5. Optional load shape (k6)

For a sustained overload (external generator instead of the in-process burst):

```bash
# fixtures instance with limit=4 on port 8083
BASE_URL=http://localhost:8083 RATE=20 DURATION=60s DELAY_MS=2000 \
  testing/load-tests/scripts/run-k6.sh backpressure.js
```

`testing/load-tests/k6/backpressure.js` posts slow fixture events at a constant arrival rate
above the handler throughput (`limit / (delayMs/1000)` = 2/s at `limit=4`,
`delayMs=2000`). k6 observes transport-level success only; the dispatcher-side
queue-full and completion waves are the harness oracles (BP-01/BP-02), not k6
thresholds. The existing `testing/load-tests/k6/step.js` (orders API) can be used as a
workload-shape comparison but does **not** guarantee saturation, because the
order listener is fast.

Kafka: the transport-level pause/resume and the dispatcher-limit/REJECT
regression are covered by the dedicated `BP-KAF-01..03` scenarios
(`27-kafka-backpressure.md`) and the base `KAF-*` suite (`14-kafka-transport.md`).

---

## 6. Evidence

Write verdicts to `$EVF_RUN/results/dispatcher-backpressure.tsv`:

```text
BP-01	PASS|FAIL|BLOCKED	accepted=... rejected=... handledAt1.4s=... total=...
BP-02	PASS|FAIL|BLOCKED	accepted=... rejected=... handled=...
...
```

Attach:

- the `library capabilities:` line and the startup
  `Dispatcher overload policy: ...` / unlimited WARN lines;
- the `burst` JSON responses (accepted/rejected event ids and `durationMs`);
- the `dispatch` JSON responses (`elapsedMs`, `doneAtReturn`, `failureKind`,
  `attempts`);
- `/api/fixture/state` samples for the completion waves and the
  rejected-handler check.
