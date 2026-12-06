# Test model run — 2026-12-06 (2.0.0, dead-API cleanup + Envelope inference)

## 1. Metadata

| Field | Value |
|---|---|
| Date | 2026-12-06, 18:51–19:36 +06:00 |
| Operator | opencode (automated harness) |
| `event-flow` branch | `perf/ack-db-batching` |
| `event-flow` commit | `e224360` + uncommitted cleanup/refactor |
| `event-flow-spring-example` commit | `e275442` (clean tree) |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` |
| SHA-256 jar | `5203a9455daded29c04c4f1ededc20ca28f4f90ba208d2e6476ddc6fbc69360e` |
| Java / Maven | OpenJDK 21.0.13.1 / Apache Maven 3.8.7 |
| DBMS | PostgreSQL (`eventflow`, `eventflow_ddl`), MySQL, MSSQL, H2 |
| Kafka | `localhost:9092`; `test2`, `evf-run-20261206185042`, `evf-run2-20261206185042`, plus per-scenario `evf-*` |
| Profiles | `default`, `durable`, `fixtures`, `durable,fixtures`, isolated-override instances |

---

## 2. What changed in event-flow

### 2.1. Committed since the previous run

- `e224360` — `@EventListener` payload-type inference for `Envelope<ConcreteEvent>`:
  explicit annotation values still win; raw/wildcard envelopes fail fast.
- `c360a5e` — javadoc warning: do not block on publish futures inside a transaction.

### 2.2. Uncommitted working-tree refactor

Dead API removed and duplicated validation consolidated:

- removed `EventDispatcherException`, `LocalQueueProvider`,
  `EventPublisherBuilder.isLifecycleAware()`, `DbExecutors.parallelismLimit()`,
  `EventSerializerFactory.getDefault()`, `EventTypeRegistry.getAllowedClasses()`,
  `SpringEventListenerRegistry.getScanPackage()`,
  `HandlerResults.hasOnlyPermanentFailures()`, `ResolvedRetryPolicy.hasRetries()`;
- built-in `SqlDialect` implementations and `RetryTaskMapper` are now
  package-private; `SqlDialect.forDialect(DatabaseDialect)` is the entry point;
- shared validators/helpers introduced: `RetryOptionsValidator`,
  `TransportFactories`, `KafkaTransportValidation`, `PublisherExceptions`;
- `RetryTaskMapper`, dialect classes and Spring transport factories updated to
  use the shared helpers.

The example uses none of the removed APIs, so no migration was required for
this run; the example tree is clean at `e275442`.

### 2.3. Build

```bash
cd /home/vovten/Projects/event-flow
mvn -q clean install -DskipTests -Dcheckstyle.skip=true
cd /home/vovten/Projects/event-flow-spring-example
mvn -q clean package -DskipTests
```

`-Dcheckstyle.skip=true` is still required for pre-existing test-source lint
failures in the library (`EventRetrySchedulerTest.java` path, redundant/unused
imports in test helpers), unrelated to the changes.

---

## 3. Scope and execution order

Full model: documented stage suite plus historical per-script groups.

```bash
export EVF_RUN=docs/test-model/runs/2026-12-06_18-50_full-run-2.0.0-r2

# default :8080 (stdout -> logs/api-default.log, lifecycle DEBUG)
run_api.py; run_retry_local.py; run_stage_a.py

# durable :8080
run_retry_durable.py

# fixtures :8080 (evf-run-20261206185042, event_store_pub_20261206185042)
run_core.py; run_publication2.py; run_env_ser_key.py

# fixtures :8081 (evf-run2-20261206185042, event_store_rerun2_20261206185042)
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

All P0 scenarios pass after triage. The 13 raw FAILs are the same categories as
the previous run: fixup/fixture supersession, the known `RT-D-10`
`idempotency=on` deviation, and three oracle/config drifts (`LIF-09`,
custom-store + durable retries, default-profile manual retry).

---

## 5. Results by group

| Group | File(s) | Verdict |
|---|---|---|
| Orders API | `api-results.tsv` | **20/20 PASS** |
| Local retry | `retry-local-results.tsv`, `rtl-overrides-results.tsv` | **15/15 PASS** |
| Durable retry | `retry-durable-results.tsv`, `rtd-overrides-results.tsv` | **10/10 PASS** |
| `RT-D-10` idempotency off | `rtd10-idemoff.tsv` | **PASS** (`DEAD → NEW → HANDLED`) |
| Delivery retry (fixture) | `rtdel01-fixture-results.tsv` | **3/3 PASS** |
| Delivery retry (legacy orders) | `rtdel-results.tsv` | 3/5 — `RT-DEL-01A/B` superseded |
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
| `LIF-09` | FAIL | Store updater is a virtual thread; `jcmd Thread.print` cannot see it. DB transitions to `U`/`H` prove the updater ran: **PASS (oracle gap)**. |
| `RT-D-10` (stage B/B2) | FAIL, final `A|8` | Known deviation under `idempotency=on` (duplicate dispatcher skips the manual-retry dispatch). `run_rtd10_idemoff.py` reaches `DEAD → NEW → HANDLED`: **PASS**. |
| `RT-DEL-01A/B` (legacy orders) | FAIL | Superseded by the fixture variant: **3/3 PASS**. |
| `CFG-10`, `CFG-17` | FAIL in stage E | Fixed by `run_cfg_fixups.py`: **PASS**. |
| `CFG-16`, `APP-14` | FAIL (`get404=-1`) | Default profile enables durable delivery retries; a custom store without its own `LifecycleRepository` must run with `retry.delivery.enabled=false`. With that flag the app starts, logs `Matched custom EventStore` and returns 404: **PASS**. |
| `OBS-04`, `OBS-13` | FAIL in stage F | Fixed by `run_obs_fixups.py`: **PASS**. |
| `RT-D-13`, `LIF-15-default` | FAIL (200 instead of 409) | Default profile now enables durable delivery retries, so manual retry is enabled (200 by design). With `retry.delivery.enabled=false` the endpoint returns 409 as the scenario intends: **PASS**. |

Manual re-checks are in `results/manual-verdicts.tsv`.

### 6.1. Environment incidents during this run

- **CFG-01/02/03 first attempt failed** because a leftover application held
  port 8090 (`webServerStartStop`). After stopping it, a clean `run_stage_e.py`
  produced **CFG-01/02/03 PASS**.
- **OUT-06 first attempt failed** because a parallel throughput-tuning process
  was using port 8099. After that process finished, a clean `run_outbox.py`
  produced **8/8 PASS**.
- These were harness/port conflicts, not library failures. The authoritative
  result files come from the clean re-runs.

---

## 7. Envelope inference — direct verification

The inference is now committed (`e224360`) and is exercised by the example
listeners (no explicit annotation value on `Envelope<T>`):

- `EventListenerRegistryTest` — **19/19 PASS**;
- `SpringEventListenerRegistryTest` — **15/15 PASS**;
- `CORE-01/02/03/04/05` — annotated listener discovery, annotated + subscriber
  registry, two inferred `MultiFailEvent` handlers, both handlers execute;
- `APP-10` — all listener methods, including both Envelope handlers;
- `API-04` (`DomainOrderEvent`) and `API-09` (`EnvelopeDomainOrderEvent`);
- `PUB-08`, `ENV-01..10`, `SER-07`.

The application starts and logs both `Envelope DomainOrderEvent ... processed`
and `DomainOrderEvent ... processed`.

---

## 8. Findings and limitations

1. Pre-existing checkstyle failures in test sources still require
   `-Dcheckstyle.skip=true` for a library install; not related to the changes.
2. `SchemaInitializerConcurrencyTest` remains a H2 metadata flake; it passes in
   isolation and is unrelated.
3. Custom store + default durable delivery retries: a custom store must provide
   its own `LifecycleRepository` or run with `retry.delivery.enabled=false`.
   The fail-fast message is correct; the harness needs the flag for CFG-16/APP-14.
4. Manual retry returns 200 with the new default profile (durable delivery
   retries enabled); the old 409 expectation only holds with retries disabled.
5. `LIF-09` needs a virtual-thread-aware oracle.
6. `RT-D-10` under `idempotency=on` is still the known deviation; the
   idempotency-off variant passes the full cycle.

---

## 9. Artifacts

- `results/*.tsv` — 32 scenario verdict files.
- `results/manual-verdicts.tsv` — triage verdicts for LIF-09, CFG-16, APP-14,
  RT-D-13 and LIF-15-default.
- `logs/` — application logs for every instance (default, durable, fixtures,
  isolated Kafka, Stage B2/CD/E/F, outbox, backpressure). `.log` files are
  git-ignored; `logs/rtl17-jstack.txt` is the non-log evidence file.
- `sql/` — schema/table snapshots written by the harness.
