# Test model run — 2026-12-09 (event-flow `feature/transaction-outbox-core`, outbox-in-core SPI)

## 1. Metadata

| Field | Value |
|---|---|
| Date | 2026-12-09, 22:09–23:05 +06:00 |
| Operator | opencode (automated harness) |
| `event-flow` branch | `feature/transaction-outbox-core` |
| `event-flow` commit | `f7f19d8` (1 commit ahead of `main` @ `9ebb585`; untracked `docs/plans/` only) |
| `event-flow-spring-example` branch | `main` |
| `event-flow-spring-example` commit | `498c2bf` + uncommitted `FixtureController.java` (+9/−4), `CustomEventStore.java` (+7); untracked `application-all-features.yaml`, `application-full.yaml` |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` |
| SHA-256 jar | `bd84d5206ca59ae254350038405717c6e50caf2bbd5dade3362093b645018834` |
| Java / Maven | OpenJDK 21.0.13.1 / Apache Maven 3.8.7 |
| DBMS | PostgreSQL (`eventflow`, `eventflow_ddl`), MySQL, MSSQL, H2 |
| Kafka | `localhost:9092`; isolated topics `evf-run-20261209220909`, `evf-run2-20261209220909` (3 partitions each), plus per-scenario `evf-*` |
| Profiles | `default`, `durable`, `fixtures`, isolated-override instances |

---

## 2. What changed in event-flow

### 2.1. Branch content

- `f7f19d8` — `refactor(publisher): move transactional/outbox publishers to core
  behind TransactionSupport SPI`. The example's outbox scenarios ran against the
  refactored publishers: `CORE-07` confirms
  `io.github.vovten.eventflow.publisher.OutboxTransactionalEventPublisher`, and
  all OUT-01..08 pass (including the `kill -9` crash window, OUT-03/04; the
  legacy wrapper OUT-06 still loses the event in the crash window, as designed).
- The branch inherits `main`, which since the 2026-12-06 runs contains the
  merged **ack-db-batching** feature (`41532d6`, `fd743c3`, `c506c3c`):
  `event-flow.publisher.lifecycle.ack-db-batching.enabled` defaults to **true**
  (`matchIfMissing = true`). This default is the root cause of the new FAIL
  cluster below (section 6).

### 2.2. Build

```bash
cd /home/vovten/Projects/event-flow
mvn -q clean install -DskipTests
cd /home/vovten/Projects/event-flow-spring-example
mvn -q clean package -DskipTests
```

---

## 3. Scope and execution order

Full model: documented stage suite plus historical per-script groups.

```bash
export EVF_RUN=docs/test-model/runs/2026-12-09_22-10_full-run-outbox-core

# default :8080 (stdout -> logs/api-default.log, lifecycle DEBUG)
run_api.py; run_retry_local.py; run_stage_a.py

# durable :8080
run_retry_durable.py

# fixtures :8080 (evf-run-20261209220909, event_store_pub_20261209220909)
run_core.py; run_publication2.py; run_env_ser_key.py

# fixtures :8081 (evf-run2-20261209220909, event_store_rerun2_20261209220909)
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

# A/B verification of the new defect cluster (manual)
# durable instance with --event-flow.publisher.lifecycle.ack-db-batching.enabled=false
```

---

## 4. Totals

| Metric | Value |
|---|---:|
| Result files | 31 |
| Raw verdicts | 282 |
| Raw PASS | 260 |
| Raw FAIL | 22 |
| Unique scenario IDs | **262** |
| Unique IDs with at least one PASS | **249 / 262** |
| Effective verdict | **FAIL** (new regression: `RT-D-09`, P0) |

The 22 raw FAILs split into **14 known/expected** (identical categories to the
2026-12-06 runs: fixup/fixture supersession, stale harness oracles, the known
`RT-D-10` idempotency deviation) and **8 new** — all traceable to one root
cause: ack-db-batching enabled by default (section 6).

IDs with no PASS anywhere (13): `API-10`, `APP-14`, `CFG-16`, `LIF-07`,
`LIF-09`, `LIF-15-default`, `RT-D-08`, `RT-D-09`, `RT-D-11`, `RT-D-13`,
`RT-D-17`, `RT-L-10`, `RT-L-11`.

---

## 5. Results by group

| Group | File(s) | Verdict |
|---|---|---|
| Orders API | `api-results.tsv` | 19/20 — `API-10` stale log oracle (section 7) |
| Local retry | `retry-local-results.tsv`, `rtl-overrides-results.tsv` | 13/15 — `RT-L-10/11` **new** (DEF-32) |
| Durable retry | `retry-durable-results.tsv`, `rtd-overrides-results.tsv` | 7/10 — `RT-D-08/11/17` **new** (DEF-32) |
| `RT-D-10` idempotency off | `rtd10-idemoff.tsv` | PASS (supplementary evidence) |
| Delivery retry (fixture) | `rtdel01-fixture-results.tsv` | 3/3 PASS |
| Delivery retry (legacy orders) | `rtdel-results.tsv` | 3/5 — `RT-DEL-01A/B` superseded (known) |
| Stage A (default) | `stage-a-results.tsv` | 24/25 — `LIF-09` oracle gap (known) |
| Stage B2 (durable+fixtures) | `stage-b2-results.tsv` | 5/7 — `LIF-07` **new**, `RT-D-10` known |
| Stage B (historical) | `stage-b-results.tsv` | 21/23 — `LIF-07` **new**, `RT-D-10` known |
| Stage CD | `stage-cd-results.tsv` | 3/3 PASS |
| Stage E (CFG series) | `stage-e-results.tsv` | 23/27 — `CFG-10/16/17`, `APP-14` known drifts |
| CFG fixups | `cfg10-17-results.tsv`, `cfg-failfast-results.tsv` | 5/5 PASS (supersede `CFG-10/17`) |
| Stage F (OBS series) | `stage-f-results.tsv` | 23/25 — `OBS-04/13` known drifts |
| OBS fixups | `obs-fixups-results.tsv` | 3/3 PASS (supersede `OBS-04/11/13`) |
| Fixtures core | `core-results.tsv` | 19/19 PASS (outbox publisher wiring confirmed) |
| Publication / envelope / keys | `publication-results.tsv`, `env-ser-key-results.tsv` | 35/35 PASS |
| Kafka isolated | `kafka-results.tsv`, `kafka-legacy-poison-results.tsv`, `ser-sto2-results.tsv` | 16/16 PASS |
| Kafka earliest / KAF-11 / RT-L-17 | `kafka-earliest-results.tsv`, `kaf11-rtl17-results.tsv` | 4/4 PASS |
| Manual retry bridge | `manual-retry-bridge-results.tsv` | 10/10 PASS |
| Transactional outbox | `outbox.tsv` | 8/8 PASS (crash window verified) |
| Dispatcher backpressure | `dispatcher-backpressure.tsv` | 9/9 PASS (`transportWiring=True overloadPolicy=True`) |
| Kafka backpressure | `kafka-backpressure.tsv` | 3/3 PASS |
| Dialects (MySQL/MSSQL/H2) | `dialect-results.tsv` | 3/3 PASS |
| Final checks | `rtd09-d13-results.tsv` | 0/3 — `RT-D-09` **new** (DEF-32, P0), `RT-D-13`/`LIF-15-default` known drifts |

---

## 6. NEW defect cluster — ack-db-batching default ON

### DEF-32 (proposed, High): stale batched write flushes overwrite the FAILED status

**Symptom.** With `ack-db-batching.enabled=true` (the default in this build),
events whose handlers fail end up in `PUBLISHED`/`ACCEPTED` instead of
`FAILED` between retry attempts; the `FAILED` window lasts only milliseconds.
8 raw FAILs, all absent from the 2026-12-06 runs:

| ID | P | Observed | Expected |
|---|---|---|---|
| `RT-D-09` | **P0** | `before='H|2' final='H' row=''` — the F window is never observable, so the payload corruption lands after the event already completed | `DEAD/PAYLOAD_UNREADABLE` from the first retry attempt |
| `RT-D-08` | P1 | `failed_state=H|2 row=''` | `F`, retry row with policy/attempts |
| `RT-D-11` | P1 | `first=H|2` | `first=D|0` |
| `RT-D-17` | P1 | `before=H|2 calls=0` — manual retry finds no F row | `before=F|0`, row picked up after restart |
| `RT-L-10` | P1 | `outcomes=[(200, 'A', 1)]` | `FAILED`, 1 call |
| `RT-L-11` | P1 | `outcomes=[(200, 'A', 1)]` | `FAILED`, 1 call |

**Mechanism** (`JdbcLifecycleRepository` + `AckWriteBatcher`):

1. `PublishedWrite`/`AcceptedWrite` are submitted to the batcher at publish/accept
   time and flushed asynchronously (`flushInterval` default 10 ms, batch ≤ 100).
2. `FailureAck` is applied **synchronously** (`tryOnProcessingFailed`):
   `NEW → FAILED` + retry row scheduled.
3. When the batch flushes afterwards, the stale writes re-apply status
   transitions without any attempt/staleness guard:
   `PublishedWrite`: `PUBLISH_SOURCES = {NEW, FAILED}` → `FAILED → PUBLISHED`;
   `AcceptedWrite`: `ACCEPTANCE_SOURCES = {NEW, PUBLISHED}` → `PUBLISHED → ACCEPTED`.
4. Net effect: `FAILED` is overwritten within ~10 ms of every handler failure.
   Retry scheduling itself is unaffected (retry rows, re-publishing, final
   `HANDLED`/`DEAD` are all correct — `RT-D-11` second leg still reaches
   `D|2 PAYLOAD_UNREADABLE`).

**A/B verification** (logs `ab-batching-off.log`, tables `event_store_*_aboff_*`):

- `ack-db-batching.enabled=false`: status persists `F|0 → F|1 → H|2` across
  attempts — identical to the 2026-12-06 runs (where `RT-D-09` passed with
  `before='F|0'`).
- Default (ON): the 30 s @ 0.5 s polling loop in `run_final_checks.py` never
  observes `F`; final `H|2` (run log `rtd09.log`, event `fb86d401`).

**Impact.** Operator-visible status during durable retries is wrong (an event
under retry looks `ACCEPTED`); `RT-D-09` (P0) and five P1 oracles that key off
the `FAILED` status become unreachable. Not specific to this branch — the
batching feature is merged in `main`.

**Suggested fix directions.** Order batch flushes before applying synchronous
failure transitions, or guard batched status writes by attempt (the synchronous
path already has `isStale`); alternatively exclude `FAILED` from
`PUBLISH_SOURCES` for retry-aware events.

### DEF-33 (proposed, Low): unknown ack silently dropped when batching is ON

`LIF-07` (P2) FAILs in both `run_stage_b2.py` and `run_stage_b.py`
(`unknown_logged=False new_errors=0`): a `SuccessAck` for an event absent from
the store is queued as a `HandledWrite` and discarded by the batch UPDATE
without the `Ignoring ack for unknown event` INFO line (only the synchronous
path logs it). The "no ERROR, event ignored" requirement still holds; only the
observability signal is lost.

---

## 7. Known / expected FAILs (triage, same categories as 2026-12-06)

| ID(s) | Script | Triage |
|---|---|---|
| `API-10` | run_api | Stale harness log oracle. The example now maps `IllegalArgumentException` → `400 {"error":"bad_request",...}` via `ApiExceptionHandler` (example fix commits DEF-10..14); the scenario doc allows "4xx/5xx; 0 events" — behavior matches the scenario, the script's `wait_log("Unknown scenario")` expectation predates the fix. |
| `APP-14`, `CFG-16` | stage_e | Known drifts (custom-store primary GET 404), identical to previous two runs. |
| `CFG-10`, `CFG-17` | stage_e | Known drifts; superseded by `run_cfg_fixups.py` (both PASS). |
| `LIF-09` | stage_a | Known oracle gap (no dedicated `event-flow-store-updater` thread after ack batching), identical to previous two runs. |
| `LIF-15-default`, `RT-D-13` | final_checks | Known drift: manual retry returns 200 on the durable-default profile by design (409 only with delivery retries disabled); triaged PASS in the previous run's `manual-verdicts.tsv`. |
| `OBS-04`, `OBS-13` | stage_f | Known drifts; superseded by `run_obs_fixups.py` (all PASS). |
| `RT-D-10` (x2) | stage_b2, stage_b | Known `idempotency=on` deviation; supplementary `run_rtd10_idemoff.py` PASS. |
| `RT-DEL-01A/B` | rtdel | Known; superseded by `run_rtdel01_fixture.py` (3/3 PASS). |

---

## 8. Conclusion

- The outbox-in-core refactor (`f7f19d8`) is **sound**: all 8 OUT scenarios
  pass, including the crash window; `CORE-07` wiring confirms the new
  `OutboxTransactionalEventPublisher`.
- 21 of 31 result files are fully green (132/132 verdicts): backpressure
  (local + Kafka), Kafka isolated/earliest, dialects, serialization, fixtures,
  publication, envelope/keys, outbox, manual-retry bridge, retry-local/durable,
  stage CD and the CFG/OBS/RT-DEL fixup groups. The Orders API is 19/20 with
  the only FAIL being the stale `API-10` log oracle (section 7).
- **Effective verdict: FAIL.** The ack-db-batching default introduced a status
  regression (DEF-32) that breaks `RT-D-09` (P0) and five P1 oracles; the
  defect is reproducible and A/B-verified against
  `ack-db-batching.enabled=false`. Recommend fixing DEF-32 (batch-write
  ordering/staleness guard) before merging further work on top of
  `main`; DEF-33 can be bundled with it.

## 9. Artifacts

- `results/*.tsv` — 31 result files (raw verdicts).
- `logs/` — application logs incl. `api-default.log`, `durable.log`, `pub.log`,
  `kafka-isolated.log`, `app-stage-*.log`, `cfg-*.log`, `rtd09.log`,
  `ab-batching-off.log` (A/B evidence).
- Kafka topics `evf-run-20261209220909`, `evf-run2-20261209220909`; isolated
  tables `event_store_pub_20261209220909`, `event_store_rerun2_20261209220909`
  (+ per-scenario `event_store_*` tables).

## 10. Post-run addendum (2026-12-10)

### 10.1 DEF-32/DEF-33 fixed — `event-flow` `ce4aeca`

`fix(lifecycle): drain pending ack writes before a synchronous failure`:
`AckWriteBatcher.drain(UUID)` queues a barrier behind the writes already
pending for one event and waits (2 s bound, fails open) before the synchronous
`FAILED` transition; the batch flush path now also collects zero-count writes
and logs them via `logUnknownAcks` (restores the DEF-33 INFO signal). Tests:
`AckHandlerBatchingTest`, `AckWriteBatcherTest`. The example jar was rebuilt
against it (2026-12-10 00:08).

### 10.2 Barrier recheck — regression cluster green

Run `2026-12-10_00-05_barrier-recheck` re-ran the affected scripts:
31 PASS / 3 FAIL, the 3 FAILs being the known `RT-D-13`, `LIF-15-default`,
`RT-D-10` triage. `RT-D-09` (P0), `RT-D-08/11/17`, `RT-L-10/11`, `LIF-07` x2
all PASS with batching ON — DEF-32/DEF-33 confirmed fixed.

### 10.3 Harness oracle updates and verification status

- `run_api.py` (API-10): oracle switched from the log line to the response
  body message (`Unknown scenario: unknown`, HTTP 400 via
  `ApiExceptionHandler`). **Verified working.**
- `run_stage_e.py` (CFG-16/APP-14): the custom-store instance now starts with
  the retry domains switched off (a custom store cannot back durable retries —
  fail-fast is covered separately by APP-14-durable). **Verified working**
  (Started + `Matched custom EventStore` + GET 404).
- `run_stage_a.py` (LIF-09): `_thread_present` now also accepts the logback
  thread column, and the docstring documents that the store-updater executor
  runs **virtual threads** (invisible to `jcmd Thread.print`). **Gap:** a full
  `run_stage_a.py` verification run (2026-12-10, default profile +
  `EventLifecycleDispatcher=DEBUG`) still records `LIF-09` FAIL — the
  store-updater path logs nothing under Stage A's logging config
  (`completePersistedRetry`/`updateStatus` are silent; batched status writes
  run on the ack-batcher workers), and virtual threads never appear in thread
  dumps. The oracle   fires in durable-profile logs (`[store-updater-N]`
  thread column, e.g. `rtd-overrides.log`), but not in the Stage A instance
  config. LIF-09's premise (a named observable store-updater thread) is
  obsolete for 2.0.0; the scenario oracle needs a design decision (package-
  level lifecycle DEBUG for the Stage A instance, a DB/thread-column oracle
  for the batcher workers, or N-A for 2.0.0).
  **Resolved 2026-12-10 (wave 2):** the oracle was redesigned around
  `jcmd Thread.dump_to_file -format=json` (JSON dumps list virtual threads)
  and accepts any lifecycle-store worker (`store-updater-*` or
  `ack-db-batcher-*`); LIF-09 PASS in the barrier-recheck rerun
  (`2026-12-10_00-05_barrier-recheck/REPORT.md` §2.2). The same wave also
  closed `RT-D-13`/`LIF-15-default` (manual-retry gate on the processing
  domain → 409) and reclassified `RT-D-10` (documented idempotent-dispatcher
  deviation). That recheck finished 106 PASS / 0 FAIL.