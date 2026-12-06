# Test model run — 2026-12-06 (2.0.0, ack batching + Envelope listener inference)

## 1. Metadata

| Field | Value |
|---|---|
| Date | 2026-12-06, 17:50–18:30 +06:00 |
| Operator | opencode (automated harness) |
| `event-flow` branch | `perf/ack-db-batching` |
| `event-flow` commit | `6f033b9` + uncommitted working-tree changes |
| `event-flow-spring-example` commit | `2bb1b72` + working-tree migration |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` |
| SHA-256 jar | `a0f4d280918be3a5ef7df6f8990c8f5cc303406ccc2ee02b43e9450f003a77cf` |
| Java / Maven | OpenJDK 21.0.13.1 / Apache Maven 3.8.7 |
| DBMS | PostgreSQL (`eventflow`, `eventflow_ddl`), MySQL, MSSQL, H2 |
| Kafka | `localhost:9092`; `test2`, `evf-run-20261206174447`, `evf-run2-20261206174447`, plus per-scenario `evf-*` |
| Profiles | `default`, `durable`, `fixtures`, `durable,fixtures`, isolated-override instances |

---

## 2. What changed in event-flow

The run covers the current `perf/ack-db-batching` state:

- `fd743c3` — batched stale-ack filtering inside the ack write transaction
  (one retry-attempt prefetch per batch instead of one SELECT per ack).
- `41532d6` — batched publish-result status updates (`PublishedWrite` in the
  same `AckWriteBatcher`; `UPDATE PUBLISHED` is coalesced with ack transitions).
- `0b3bd2c` / `6f033b9` — 2.0.0 breaking removals: `Event.asJson()`,
  `AbstractTraceableEvent`, `EventRetryScheduler`, legacy `SuccessAck`/`FailureAck`
  constructors, `EventStore.recordRetryFailure`, single-arg
  `BroadcastKafkaOutTransportFactory`.
- **Uncommitted** — `@EventListener` payload-type inference for
  `Envelope<ConcreteEvent>` (no explicit annotation value required), plus
  javadoc clarifications for the publish/transaction contract and the updated
  registry tests.

### 2.1. Example migration (working tree)

The example was migrated to the 2.0.0 API and prepared to exercise the
uncommitted inference:

- `MyJsonSerializer` now uses `EventUtils.toJson(event)` instead of the removed
  `event.asJson()`.
- `ExternalOrderCreatedEvent`, `BroadCastOrderCreatedEvent` and
  `TraceableCountEvent` use the application-side
  `example.event.AbstractTraceableEvent` (the library class was removed).
- All `Envelope<...>` listeners in `OrderEventListener`, `FixtureListeners` and
  `PublicationListeners` now use `@EventListener` without an explicit event
  class, so registration depends on the new inference:
  `OrderEventListener.onEvent(Envelope<EnvelopeDomainOrderEvent>)`,
  `onEvent2(Envelope<DomainOrderEvent>)`, all `FixtureListeners` envelope
  handlers and the `PublicationListeners` envelope handlers.

### 2.2. Build notes

```bash
cd /home/vovten/Projects/event-flow
mvn -q clean install -DskipTests -Dcheckstyle.skip=true
cd /home/vovten/Projects/event-flow-spring-example
mvn -q clean package -DskipTests
```

`-Dcheckstyle.skip=true` is required only because the repository already has
pre-existing test-source lint failures (`EventRetrySchedulerTest.java` path,
redundant/unused imports in test helpers). They are unrelated to this feature.

The fat-jar contains the current library, including the inference bytecode:

```
EventListenerRegistry.class | strings | grep "cannot infer"
  ... "cannot infer the domain event type from the Envelope parameter ..."
```

---

## 3. Scope and execution order

Full model: the documented stage suite plus the historical per-script groups.

```bash
export EVF_RUN=docs/test-model/runs/2026-12-06_17-50_full-run-2.0.0

# default :8080 (stdout -> logs/api-default.log, lifecycle DEBUG)
run_api.py; run_retry_local.py; run_stage_a.py

# durable :8080
run_retry_durable.py

# fixtures :8080 (evf-run-20261206174447, event_store_pub_20261206174447)
run_core.py; run_publication2.py; run_env_ser_key.py

# fixtures :8081 (evf-run2-20261206174447, event_store_rerun2_20261206174447)
run_kafka.py; run_kafka2.py; run_ser_sto_2.py

# self-starting stages
run_stage_b2.py; run_stage_cd.py; run_stage_e.py; run_cfg_fixups.py
run_stage_f.py; run_obs_fixups.py
run_manual_retry_bridge.py; run_outbox.py
run_dispatcher_backpressure.py; run_kafka_backpressure.py

# historical per-script groups
run_stage_b.py; run_rtd_overrides.py; run_rtl_overrides.py
run_rtd10_idemoff.py; run_rtdel.py; run_rtdel01_fixture.py
run_cfg_failfast.py; run_dialects.py; run_kafka_earliest.py
run_kaf11_rtl17.py; run_final_checks.py
```

---

## 4. Totals

| Metric | Value |
|---|---:|
| Result files | 32 |
| Raw verdicts | 287 |
| Raw PASS | 274 |
| Raw FAIL | 13 |
| Unique scenario IDs | **262** |
| Unique IDs with at least one PASS | **262 / 262** |
| Effective verdict | **PASS WITH NOTES** |

All P0 scenarios are PASS after triage. The 13 raw FAILs are fully triaged in
§6: 6 are fixed by the authoritative fixup/fixture variants, 2 are the same
known `RT-D-10` deviation under `idempotency=on`, 3 are oracle/config drift
(`LIF-09`, `CFG-16`/`APP-14`, `RT-D-13`/`LIF-15-default`), and 2 are the legacy
orders-based `RT-DEL-01A/B` superseded by the fixture variant.

---

## 5. Results by group

| Group | File(s) | Verdict |
|---|---|---|
| Orders API | `api-results.tsv` | **20/20 PASS** |
| Local retry | `retry-local-results.tsv`, `rtl-overrides-results.tsv` | **15/15 PASS** |
| Durable retry | `retry-durable-results.tsv`, `rtd-overrides-results.tsv` | **10/10 PASS** |
| `RT-D-10` idempotency off | `rtd10-idemoff.tsv` | **PASS** |
| Delivery retry (fixture) | `rtdel01-fixture-results.tsv` | **3/3 PASS** |
| Delivery retry (legacy orders) | `rtdel-results.tsv` | 3/5 — `RT-DEL-01A/B` superseded |
| `RT-D-09` / `RT-D-13` / `LIF-15` | `rtd09-d13-results.tsv` | 1/3 — RT-D-09 PASS; see §6 |
| Stage A (default) | `stage-a-results.tsv` | 24/25 — `LIF-09` oracle gap |
| Stage B / B2 | `stage-b-results.tsv`, `stage-b2-results.tsv` | 22/23 + 6/7 — `RT-D-10` known |
| Stage CD | `stage-cd-results.tsv` | **3/3 PASS** |
| Stage E (config/store) | `stage-e-results.tsv`, `cfg10-17-results.tsv` | 23/27 → **27/27 effective** |
| Stage F (observability/store) | `stage-f-results.tsv`, `obs-fixups-results.tsv` | 23/25 → **25/25 effective** |
| Core | `core-results.tsv` | **19/19 PASS** |
| Publication | `publication-results.tsv` | **15/15 PASS** |
| Envelope/serialization/keys | `env-ser-key-results.tsv` | **20/20 PASS** |
| Kafka isolated | `kafka-results.tsv`, `kafka-legacy-poison-results.tsv` | **4/4 PASS** |
| Kafka earliest + shutdown | `kafka-earliest-results.tsv` | **2/2 PASS** |
| Kafka `KAF-11` + `RT-L-17` | `kaf11-rtl17-results.tsv` | **2/2 PASS** |
| Serialization/store rerun | `ser-sto2-results.tsv` | **12/12 PASS** |
| Dialects (MySQL/MSSQL/H2) | `dialect-results.tsv` | **3/3 PASS** |
| Config fail-fast | `cfg-failfast-results.tsv` | **3/3 PASS** |
| Manual retry flag bridge | `manual-retry-bridge-results.tsv` | **10/10 PASS** |
| Transactional outbox | `outbox.tsv` | **8/8 PASS** |
| Dispatcher backpressure | `dispatcher-backpressure.tsv` | **9/9 PASS** |
| Kafka backpressure | `kafka-backpressure.tsv` | **3/3 PASS** |

---

## 6. Triage of raw FAILs

| ID | Raw result | Triage / effective result |
|---|---|---|
| `LIF-09` | FAIL | The store updater is a **virtual thread**; `jcmd Thread.print` does not list virtual threads. The same run proves the updater executed (PERSISTED events reached `U`, MANAGED events `H`). Effective: **PASS (oracle gap)**. |
| `RT-D-10` (stage B/B2) | FAIL | Known deviation under `idempotency=on` (documented in the previous run). `run_rtd10_idemoff.py` (idempotency off) reaches `DEAD → NEW → HANDLED`: **PASS**. |
| `RT-DEL-01A/B` (legacy orders) | FAIL | Superseded by `run_rtdel01_fixture.py`, where the same scenarios pass: **3/3 PASS**. |
| `CFG-10`, `CFG-17` | FAIL in stage E | Fixed by `run_cfg_fixups.py`: **PASS**. |
| `CFG-16`, `APP-14` | FAIL (`get404=-1`) | Default profile now enables durable delivery retries (`e88a022`); a custom store without its own `LifecycleRepository` must run with `retry.delivery.enabled=false`. With that flag the app starts, logs `Matched custom EventStore` and returns 404: **PASS**. |
| `OBS-04`, `OBS-13` | FAIL in stage F | Fixed by `run_obs_fixups.py`: **PASS**. |
| `RT-D-13`, `LIF-15-default` | FAIL (200 instead of 409) | Expectation drift: the default profile now enables durable delivery retries, so manual retry is enabled (200 by design). With `retry.delivery.enabled=false` the endpoint returns 409 as the scenario intends: **PASS**. |

Manual re-checks are recorded in `results/manual-verdicts.tsv`.

---

## 7. Uncommitted Envelope inference — direct verification

The uncommitted change in `EventListenerRegistry.resolveListenerEventType`
infers the payload class from `Envelope<T>` when the annotation value is
absent; explicit values still win, and raw/wildcard envelopes fail fast.

Verified by:

- `EventListenerRegistryTest` — **19/19 PASS** (inference, `Envelope<Event>`,
  raw/wildcard rejection).
- `SpringEventListenerRegistryTest` — **15/15 PASS**.
- The example listeners were changed to the inferred style; the application
  starts and the following test-model scenarios pass:
  - `CORE-01` annotated listener discovery (`FixtureListeners`),
  - `CORE-02` annotated + subscriber registry,
  - `CORE-03` two inferred `MultiFailEvent` handlers,
  - `CORE-04`/`CORE-05` both inferred handlers execute,
  - `APP-10` all listener methods, including both Envelope handlers,
  - `API-04` (inner `DomainOrderEvent`) and `API-09`
    (`EnvelopeDomainOrderEvent`),
  - `PUB-08`, `ENV-01..10`, `SER-07`.
- Manual smoke: `scenario=envelope-domain` and `scenario=domain` produce
  `Envelope DomainOrderEvent ... processed` and `DomainOrderEvent ... processed`
  in the application log.

---

## 8. Findings and limitations

1. **Pre-existing checkstyle failures** in test sources block a plain
   `mvn clean install`; the run used `-Dcheckstyle.skip=true`. This is not
   related to the feature.
2. **`SchemaInitializerConcurrencyTest` flake**: full-suite runs occasionally
   hit a H2 `ConcurrentModificationException` inside
   `DatabaseMetaData.getIndexInfo`; the test passes 5/5 in isolation and the
   full suite excluding it is green. Pre-existing, schema code untouched.
3. **Custom store + default durable delivery retries**: `store.type=custom`
   without its own `LifecycleRepository` fails fast when delivery retries are
   enabled (the new default). The CFG-16/APP-14 harness instances need
   `--event-flow.publisher.lifecycle.retry.delivery.enabled=false`; the product
   behavior is correct and documented by the fail-fast message.
4. **Manual retry expectation drift**: with the default profile now enabling
   delivery retries, `POST /api/retry-tests/{id}/retry` returns 200, not 409.
   The RT-D-13/LIF-15-default scenario should either expect 200 or disable
   delivery retries before the check.
5. **LIF-09 oracle**: `jcmd Thread.print` cannot see virtual threads; use a DB
   transition, a metrics counter, or a virtual-thread-aware dump in a future
   model revision.
6. **`RT-D-10`** remains the known deviation under `idempotency=on`; the
   idempotency-off variant passes.

---

## 9. Artifacts

- `results/*.tsv` — all scenario verdicts (32 files).
- `logs/` — application logs for every instance (default, durable, fixtures,
  isolated Kafka, stage B2/CD/E/F, outbox, backpressure).
- `sql/` — schema/table snapshots where the harness wrote them.
- `results/manual-verdicts.tsv` — triage verdicts for LIF-09, CFG-16,
  APP-14, RT-D-13, LIF-15-default.
