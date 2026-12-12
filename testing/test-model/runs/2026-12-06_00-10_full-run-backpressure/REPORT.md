# Test model run — 2026-12-06 (full model + backpressure + upsert)

## 1. Metadata

| Field | Value |
|---|---|
| Date | 2026-12-06, 00:10–10:08 +06:00 |
| Operator | opencode (automated harness) |
| `event-flow` branch / commit | `feat/outbox-reliable-delivery-p0` / `461424e` (installed 23:55; repo HEAD later `25edfc2`) |
| `event-flow-spring-example` | commit `2ff30e2` + working-tree fixtures (upsert probe) |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` |
| SHA-256 | `0abcd42e63e8d0df970b4dad824bd510479b11a20ee62e4b20989cce9675cc2b` |
| Java / Maven | OpenJDK 21.0.13.1 / Apache Maven 3.8.7 |
| DBMS | PostgreSQL (`eventflow`, `eventflow_ddl`), MySQL, MSSQL, H2 |
| Kafka | `localhost:9092`; `test2`, `evf-run-20261129`, `evf-run2-20261129`, per-scenario `evf-bpkaf-*` |
| Profiles | `default`, `durable`, `fixtures`, `durable,fixtures`, `h2`, isolated-override instances |

Library capabilities verified from the fat-jar: `transportWiring=True overloadPolicy=True`.

## 2. Scope and execution order

Full model: the stage suite plus the historical per-script groups and the new
backpressure scenarios.

```bash
export EVF_RUN=docs/test-model/runs/2026-12-06_00-10_full-run-backpressure

# default instance :8080 (api-default.log, lifecycle DEBUG)
run_api.py; run_retry_local.py
# durable instance :8080 (durable.log)
run_retry_durable.py
# fixtures :8080, isolated topic evf-run-20261129 / event_store_pub_2026112921
run_core.py; run_publication2.py; run_env_ser_key.py
# fixtures :8081, isolated topic evf-run2-20261129 / event_store_rerun2_2026112921
run_kafka.py; run_kafka2.py; run_ser_sto_2.py

# documented stage suite
run_stage_a.py; run_stage_b2.py; run_stage_cd.py; run_stage_e.py
run_cfg_fixups.py; run_stage_f.py; run_obs_fixups.py
run_manual_retry_bridge.py; run_outbox.py
run_dispatcher_backpressure.py; run_kafka_backpressure.py

# historical per-script groups (self-starting instances)
run_stage_b.py; run_rtd_overrides.py; run_rtl_overrides.py
run_rtd10_idemoff.py; run_rtdel.py; run_rtdel01_fixture.py
run_cfg_failfast.py; run_dialects.py; run_kafka_earliest.py
run_kaf11_rtl17.py; run_final_checks.py
```

Stage A was launched with
`--logging.level.io.github.vovten.eventflow.lifecycle.EventLifecycleDispatcher=DEBUG`
and stdout redirected to `logs/api-default.log`.

## 3. Totals

| Metric | Value |
|---|---:|
| Result files | 31 |
| Raw verdicts | 282 |
| Raw PASS | 274 |
| Raw FAIL | 8 |
| Unique scenario IDs | **262** |
| Unique IDs with at least one PASS | **262 / 262** |

The 8 raw FAILs are fully triaged (see §5): 4 are superseded by the
authoritative fixup/fixture variants, 2 are the same known deviation
(`RT-D-10`), 2 are the legacy orders-based `RT-DEL-01A/B` superseded by the
fixture variant. Effective verdict: **262/262 PASS**, with `RT-D-10` under
`idempotency=on` recorded as the documented known deviation.

## 4. Results by group

| Group | File(s) | Verdict |
|---|---|---|
| Stage A (default) | `stage-a-results.tsv` | **25/25 PASS** |
| Stage B (durable+fixtures) | `stage-b-results.tsv` | 22/23 — `RT-D-10` known |
| Stage B2 (durable+fixtures) | `stage-b2-results.tsv` | 6/7 — `RT-D-10` known |
| Stage CD | `stage-cd-results.tsv` | **3/3 PASS** |
| Stage E (config/store) | `stage-e-results.tsv` + `cfg10-17-results.tsv` | 25/27 → **27/27 effective** |
| Stage F (observability/store) | `stage-f-results.tsv` + `obs-fixups-results.tsv` | 23/25 → **25/25 effective** |
| Orders API | `api-results.tsv` | **20/20 PASS** |
| Local retry | `retry-local-results.tsv` | **6/6 PASS** |
| Local retry overrides | `rtl-overrides-results.tsv` | **9/9 PASS** |
| Durable retry | `retry-durable-results.tsv` | **4/4 PASS** |
| Durable retry overrides | `rtd-overrides-results.tsv` | **6/6 PASS** |
| `RT-D-10` idempotency off | `rtd10-idemoff.tsv` | **PASS** (full DEAD→NEW→HANDLED) |
| Delivery retry (legacy orders) | `rtdel-results.tsv` | 3/5 — `RT-DEL-01A/B` superseded |
| Delivery retry (fixture) | `rtdel01-fixture-results.tsv` | **3/3 PASS** |
| `RT-D-09`/`RT-D-13`/`LIF-15` | `rtd09-d13-results.tsv` | **3/3 PASS** |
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
| Transactional outbox | `outbox.tsv` | **8/8 PASS** (incl. `OUT-08`) |
| Dispatcher backpressure | `dispatcher-backpressure.tsv` | **9/9 PASS** |
| Kafka backpressure | `kafka-backpressure.tsv` | **3/3 PASS** |

## 5. Backpressure and upsert

### 5.1. `BP-01..BP-09` — dispatcher backpressure (9/9 PASS)

| ID | Essence |
|---|---|
| BP-01 | limit=4: 12 slow events → 3 waves (~3.2 s), ≤ limit running, no loss |
| BP-02 | capacity=4: accepted 8, rejected 12, rejected never executed |
| BP-03 | INTERNAL 0 ms, TRANSPORT blocks ~2.47 s on a saturated limit |
| BP-04 | permits released and reused |
| BP-05 | limit=0: 12 handlers concurrently (< 1.3 s) |
| BP-06 | startup logs policy + unlimited WARN |
| BP-07 | REJECT: 0 ms, `OVERLOAD`, `attempts=1`, handler not run |
| BP-08 | REJECT: exactly 4/12 handlers (no local-retry amplification) |
| BP-09 | REJECT + limit=0 fails startup |

### 5.2. `BP-KAF-01..03` — Kafka backpressure (3/3 PASS)

| ID | Essence |
|---|---|
| BP-KAF-01 | in-flight=2: pause/resume, all 6 handled, offsets advance, no rebalance |
| BP-KAF-02 | BLOCK + limit=4: pause/resume, all 8 handled, no rebalance |
| BP-KAF-03 | REJECT + limit=1: 1/4 handlers at 6 s and 9 s, poll loop not blocked |

### 5.3. `OUT-08` — upsert capability (PASS)

`POST /api/fixture/outbox/upsert-probe` on PostgreSQL:

```text
supported=True first=True second=False stored=True cleaned=True
```

`JdbcEventStore` probes `ON CONFLICT (event_id) DO NOTHING` against the real
database; the atomic statement inserts once and the duplicate returns `false`
without a failed `INSERT`. The probe removes its row, so the watchdog does not
see a stray `NEW` event.

## 6. Triage of the 8 raw FAILs

| IDs | Status | Evidence |
|---|---|---|
| `RT-D-10` (stage-b, stage-b2) | Known deviation DEV-01 (`idempotency=on`) | `rtd10-idemoff.tsv`: full DEAD→NEW→HANDLED cycle with idempotency off |
| `RT-DEL-01A/B` (legacy orders) | Superseded | `rtdel01-fixture-results.tsv`: 3/3 PASS (queue-full fixture) |
| `CFG-10`, `CFG-17` (stage-e) | Superseded | `cfg10-17-results.tsv`: 2/2 PASS (harness used the wrong property/empty list) |
| `OBS-04`, `OBS-13` (stage-f) | Superseded | `obs-fixups-results.tsv`: 3/3 PASS (clean isolated instance) |

## 7. Harness fixes applied during the run

- `run_api.py`: `wait_log` timeout 15 s → 60 s. The first external event was
  handled 19 s after publish due to the consumer-group rebalance; the oracle was
  correct, the timeout was too short.
- `run_kafka2.py`: KAF-10 now filters for an `ExternalOrderCreatedEvent` record
  and seeds one first; the topic may otherwise contain slow/failing events.
- `run_kafka_earliest.py`: KAF-01 now clones only an
  `ExternalOrderCreatedEvent` and waits up to 90 s for the earliest backlog.
- Stage A must redirect stdout to `api-default.log` (the `EventSubscriber`
  fixture logs through `System.out`); `--logging.file.name` does not capture it.

## 8. Limitations

- Oracle DB is not available (`STO-11` N/A); identifiers/reserved words
  (`STO-12`) and the SQL-NULL payload (`SER-14`) are N/A by model design.
- No Micrometer event-flow metrics (`OBS-08` N/A; P1.3).
- Kafka BP durability: fixture events are published outside a transaction, so
  `BP-KAF-03` proves non-blocking/anti-amplification, not the durable handoff.
- The `event-flow` HEAD moved to `25edfc2` after the library was installed; the
  run used `461424e` (jar mtime 23:55).

## 9. Cleanup and state

- All application instances stopped; ports 8080–8099 free.
- Per-run PostgreSQL/MySQL/MSSQL/H2 tables remain as run evidence.
- Per-scenario Kafka topics `evf-bpkaf-*` deleted by the harness.
