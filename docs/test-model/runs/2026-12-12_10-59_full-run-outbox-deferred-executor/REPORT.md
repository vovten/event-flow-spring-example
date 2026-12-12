# Test model run — 2026-12-12 (full run, outbox-deferred-executor)

## 1. Metadata

| Field | Value |
|---|---|
| Date | 2026-12-12, 11:04–12:00 +06:00 (main pass 11:04–11:26; harness re-verification 11:30–11:58) |
| Operator | OpenClaw agent (automated harness) |
| `event-flow` branch | `feature/outbox-deferred-executor` @ `acf6d05` |
| `event-flow` commits under test | `01340b1` (core-builder `outboxDeferredExecutor` bounding IMMEDIATE after-commit dispatch) + `acf6d05` (Spring builder rejects it, points to `dbTaskExecutor`) — on top of `3964c80`/`612fdd4`, the state the 2026-12-12_00-24 run verified |
| `event-flow-spring-example` branch | `main` @ `4dbf9d0` + uncommitted harness fixes from this run (`run_stage_a.py`, `run_stage_b2.py`) |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` (built 10:59) |
| SHA-256 jar | `23575f737940492a9c4206897fb40bfaadc73dc2ba8efe904ee7cd77290d3638` |
| Java / Maven | OpenJDK 21.0.13.1 / Apache Maven 3.8.7 |
| DBMS | PostgreSQL (`eventflow`), MySQL, MSSQL, H2 |
| Kafka | `localhost:9092`; per-run topics `evf-run-20261212105940`, `evf-run2-20261212105940` (created 3-partition for this run); pre-existing `evf-run2-20261129` (stage_cd/kaf11 hardcoded topic), `test2` |
| Profiles | `default`, `durable`, `fixtures`, isolated-override instances, dialect instances |
| Environment note | the `broker` container was Exited (255) after a host restart — started (`docker start broker`) before the run; PostgreSQL/MySQL/MSSQL/RabbitMQ were already up |

---

## 2. What this run covers

A full-model pass (268 scenario IDs) over the library state with the
**outbox deferred-executor** feature: `01340b1` adds
`EventPublisherBuilder.outboxDeferredExecutor(Executor)` (bounds the IMMEDIATE
after-commit dispatch work; default unchanged — shared `DbExecutors` executor)
and `acf6d05` rejects the method on `SpringEventPublisherBuilder`
(`use dbTaskExecutor(BlockingTaskExecutor) instead`).

### 2.1. Build

```bash
cd /home/vovten/Projects/event-flow && mvn clean install        # WITH tests
cd /home/vovten/Projects/event-flow-spring-example && mvn clean package -DskipTests
```

Library build green **with tests**: core 1139 tests (0 failures, 2 skipped),
spring 251 tests (0 failures) — the two commits under test carry their own unit
coverage (`EventPublisherBuilderOutboxTest.customDeferredExecutorUsedForImmediateDispatch`,
`SpringEventPublisherBuilderTest` rejection). Freshness of the fat-jar verified:
`BOOT-INF/lib/event-flow-{core,spring}-2.0.0.jar` dated 10:56/10:57;
`outboxDeferredExecutor` present in the core builder class, the Spring rejection
message present in `SpringEventPublisherBuilder.class`.

### 2.2. Harness changes (this run, re-verification)

Three harness fixes, all classified HARNESS (false-FAILs of the main pass,
section 5). Each was fixed in the tracked harness and the owning script re-run:

| Fix | File | Detail |
|---|---|---|
| APP-11 oracle | `run_stage_a.py` | the subscriber fallback logs via `System.out`; the orchestrator sends instance stdout to `instance-api-default.console`, not the logback file — the oracle now counts both locations |
| LIF-13/14 race | `run_stage_b2.py` | seed fresh (not yet cleanup-eligible) → attach the retry row → age via SQL (`updated_at` is the cleanup age column); removes the seed/cleanup race that orphaned the row |
| RT-D-10 reset observation | `run_stage_b2.py` | INV-10's observable is "left DEAD with `retry_count` preserved"; the `N|4` snapshot is not guaranteed to be catchable when the duplicate-skip park reaches ACCEPTED before the first poll tick — accept `N|4`/`A|4`/`H|4` |

---

## 3. Scope and execution order

Orchestrator: `run-all.sh` in this directory (10 phases, instance
choreography as in the 2026-12-12_09-58 reconstruction; all 29 scripts ran,
every one rc=0).

```bash
export EVF_RUN=docs/test-model/runs/2026-12-12_10-59_full-run-outbox-deferred-executor
bash "$EVF_RUN/run-all.sh"
# phase 1  default :8080        run_api, run_stage_a, run_retry_local
# phase 2  run_rtl_overrides    (:8085 self)
# phase 3  run_stage_b, run_stage_b2          (:8080 self)
# phase 4  durable :8080        run_retry_durable
# phase 5  run_rtd_overrides, run_rtd10_idemoff, run_rtdel, run_rtdel01_fixture
# phase 6  run_stage_cd, run_stage_e, run_stage_f
# phase 7  rerun2 :8081         run_kafka2, run_ser_sto_2;
#          then run_kafka, run_kafka_earliest, run_kaf11_rtl17
# phase 8  fixtures-pub :8080   run_core, run_publication2, run_env_ser_key
# phase 9  run_dialects, run_final_checks, run_cfg_failfast, run_manual_retry_bridge,
#          run_outbox, run_dispatcher_backpressure, run_kafka_backpressure
# phase 10 run_evidence_map, validate_results          (gate)

# re-verification (after the three harness fixes, section 5):
run_stage_b2.py   -> 7/7 PASS   (reverify-stage-b2.out; final attempt)
reverify-stage-a.sh -> run_stage_a.py 25/25 PASS (fresh default instance)
run_stage_f.py    -> 21 verdicts (18 PASS + 3 N/A), OBS-14 now sees core-results.tsv
run_evidence_map.py --run "$EVF_RUN"   -> rc=0, 13 derived verdicts
validate_results.py  --run "$EVF_RUN"  -> rc=0, RESULT: clean
```

The interrupted 2026-12-12_09-58 run (stopped mid-phase-7, no REPORT) is
superseded by this run; its directory is kept untracked for reference.

---

## 4. Totals

| Metric | Value |
|---|---:|
| Result files | 29 (+1 supporting) |
| Verdict rows | 268 |
| PASS | **263** |
| FAIL | **0** |
| N/A | 5 |
| Coverage | **268 / 268** |
| Effective verdict | **PASS** |

N/A (5):

| ID | Reason |
|---|---|
| `STO-11` | no Oracle instance in the environment (model §Included) — `NA_BY_DESIGN` |
| `STO-12` | reserved-word quoting is not part of any tested dialect — `NA_BY_DESIGN` |
| `SER-14` | `payload` is NOT NULL by DDL; the SQL-NULL guard is unreachable — `NA_BY_DESIGN` |
| `API-21` | publisher-side queue capacity is rejected by design (dispatcher owns the shared capacity) — derived |
| `APP-02` | manual `EventFlowConfig` is disabled by design; auto-configuration is the supported mode — derived |

Derived verdicts (11 PASS + 2 N/A, `results/evidence-mappings.tsv`), each
rebuilt by `run_evidence_map.py` from PASSing sources:
`RT-L-15`←LIF-02, `RT-L-16`←CORE-05, `RT-D-15`←RT-D-01, `RT-D-16`←RT-D-01+LIF-14,
`RT-DEL-07`←RT-DEL-03, `LIF-03`←CORE-04, `STO-01`←RT-D-01, `CFG-14`←CORE-19+STO-13,
`API-20`←RT-DEL-02, `APP-18`←RT-D-13+RT-D-10, `CORE-18`←STO-04; `API-21`/`APP-02` N/A.
`RT-D-16` (terminal retry row deleted together with the event) had been blocked
in the main pass by the LIF-14 race (5.2); it derives PASS after the re-run.

---

## 5. Harness fixes and re-verification (the six FAILs of the main pass)

The main pass reported 6 FAIL rows: `APP-11`, `LIF-14`, `OBS-04`, `OBS-14`,
`STO-08`, and the blocked derivation `RT-D-16`. All six trace to **three
harness issues and one orchestration-order issue — no library defect**. The
cleanup/lifecycle code is byte-identical to the 2026-12-12_00-24 run
(`git diff 612fdd4..acf6d05` touches only the publisher builders and tests).

### 5.1. APP-11 — subscriber lines go to stdout, the oracle read the logback file

`OrderEventListener.onEvent` logs via `System.out.println` (not the logger).
The orchestrator starts instances with `> instance-<name>.console 2>&1`, so the
subscriber lines land in `instance-api-default.console` while `run_stage_a.py`
counted only `api-default.log` → `subscriber_log_lines=0` → FAIL. The library
behaviour was verified correct from the console: the fallback received
`Envelope{...payload=DomainOrderEvent[...]}` (not raw — no ClassCastException),
4 lines across the phase. **Fix:** the oracle counts both files and reports the
source. **Re-run:** 25/25 PASS — `APP-11 PASS subscriber_log_lines=2 (console)`.

### 5.2. LIF-14 — seed/cleanup race orphaned the retry row (cascade: RT-D-16, OBS-04, STO-08)

The scenario attaches a PROCESSING retry row to a pre-aged HANDLED event
(`ageSeconds=7200`) and expects cleanup to delete event+row together. With
`cleanup.interval=1s`, a pre-aged seed is deletable at once: this time a cycle
landed **between** the seed and the row insert. Log/DB evidence: events deleted
at `05:07:04.003–012`, row created at `05:07:04.029` → orphan row `afe6c4d0…`
(event gone; the retry watchdog then drove it `PENDING → DEAD/PUBLISH_FAILED`,
where it sits forever). Consequences: `LIF-14 FAIL retry_rows_deleted=False`;
the orphan's `Cannot retry PROCESSING` ERRORs broke `OBS-04` (unexpected=2);
`STO-08` counted `orphan_retry_rows=1`; `RT-D-16`'s derivation was rejected
(`derivation rejected: failed ['LIF-14']`). In the 00-24/09-58 runs the cycle
happened to land outside the window (row attached first → PENDING blocks
deletion → chain drives the row to DEAD/CAP_EXCEEDED → cleanup deletes
event+row, ~67 s). **Fix:** seed fresh → attach the row → age all events via
SQL (`created_at`+`updated_at`; the age filter compares `updated_at`).
**Re-run:** `LIF-13 PASS deleted(H/U/D40)=True kept=[F,D]`,
`LIF-14 PASS retry_rows_deleted=True`; after the stage_b2 re-run + stage_f
re-run: `OBS-04 PASS unexpected=0`, `STO-08 PASS orphan_retry_rows=0`
(table `event_store_sb2_1797054728`), `RT-D-16` derives PASS.

### 5.3. RT-D-10 — the `N|4` snapshot is not guaranteed observable

The manual-retry reset (INV-10: event leaves DEAD, `retry_count` preserved) was
asserted via an 8 s poll for the intermediate `N|4` status. When the
re-dispatch chain is fast, the duplicate-skip park (documented deviation:
eventId still cached, ttl 10m) moves the event to ACCEPTED before the first
poll tick → `reset='A|4'` → FAIL, although the reset demonstrably happened
(event left D, `retry_count=4` preserved, `dup_skip=True`, final cycle
behaviour owned by `run_rtd10_idemoff.py`). One re-verification attempt hit
the race (`A|4`), the next caught `N|4`. **Fix:** accept any post-reset
observation (`N|4`/`A|4`/`H|4`). **Re-run:** `RT-D-10 PASS reset='N|4'
final=A|8 dup_skip=True`; stage_b2 total 7/7 PASS.

### 5.4. OBS-14 — orchestration order (stage_f before run_core)

OBS-14 aggregates evidence from `core-results.tsv` (CORE-19, emitted by
`run_core.py` in phase 8) but `run_stage_f.py` runs in phase 6 →
`CORE-19=missing` → FAIL. The 00-24 run satisfied the dependency by re-running
stage_f after the fact. **Fix:** none needed in the scripts — the stage_f
re-run (after phase 8) sees `CORE-19 PASS`. **Re-run:** stage_f 21 verdicts,
`OBS-14 PASS health UP: CORE-19=PASS cfg-17_started=True STO-13=PASS`.
For future orchestrations: either run `run_core.py` before `run_stage_f.py`,
or re-run stage_f last (as the 00-24 and this run do).

---

## 6. Operational lessons (this run)

- **`setsid … &` forks: `$!` is the setsid parent, not the worker.** Checking
  `$!`-pids produced a false "silent death" diagnosis; the real python lived on
  (PPID=1) and a healthy instance was killed mid-run because of it. Capture the
  real pid via `pgrep -f '<script-name>'` (the harness README already warned
  about this for java). Cost: two extra stage_b2 attempts.
- **Tool-session kills reach `nohup`ed children.** Long runs must be launched
  with `setsid` + an exit-code-recording wrapper (`bash -c 'cmd; echo rc=$? >
  exit-file'`), which also survives the parent shell being killed.
- Python buffers verdict output when redirected — use `python3 -u` for
  monitorable re-runs.

---

## 7. Results by group

| Group | File(s) | Verdicts | Result |
|---|---|---:|---|
| Orders API | `api-results.tsv` | 20 | 20 PASS |
| Local retry | `retry-local-results.tsv`, `rtl-overrides-results.tsv` | 6 + 9 | 15 PASS |
| Durable retry | `retry-durable-results.tsv`, `rtd-overrides-results.tsv`, `rtd09-d13-results.tsv`, `rtd10-idemoff.support.tsv` | 4 + 6 + 3 (+1 support) | 13 PASS (support agrees) |
| Delivery retry | `rtdel-results.tsv`, `rtdel01-fixture-results.tsv` | 2 + 3 | 5 PASS |
| Lifecycle/store (stage B/B2) | `stage-b-results.tsv`, `stage-b2-results.tsv` | 16 + 7 | 23 PASS (B2 re-verified, 5.2/5.3) |
| Lifecycle pool + Kafka (stage CD) | `stage-cd-results.tsv` | 3 | 3 PASS (LIF-10, KAF-02, KAF-04) |
| Config / APP-14 / STO-13 (stage E) | `stage-e-results.tsv`, `cfg-failfast-results.tsv` | 27 + 3 | 30 PASS |
| Observability / STO-08/10 (stage F) | `stage-f-results.tsv` | 21 | 18 PASS + 3 N/A (re-verified, 5.1/5.4) |
| Stage A (default profile) | `stage-a-results.tsv` | 25 | 25 PASS (re-verified, 5.1) |
| Kafka | `kafka-results.tsv`, `kafka-legacy-poison-results.tsv`, `kafka-earliest-results.tsv`, `kaf11-rtl17-results.tsv` | 2 + 2 + 2 + 2 | 8 PASS |
| Serialization / store 2 | `ser-sto2-results.tsv` | 12 | 12 PASS |
| Dialects | `dialect-results.tsv` | 3 | 3 PASS (MySQL/MSSQL/H2) |
| Core / publication / envelope / keys | `core-results.tsv`, `publication-results.tsv`, `env-ser-key-results.tsv` | 19 + 15 + 20 | 54 PASS |
| Manual retry bridge (1.4.0) | `manual-retry-bridge-results.tsv` | 10 | 10 PASS |
| Transactional outbox (2.0.0) | `outbox.tsv` | 8 | 8 PASS (incl. kill -9 crash window) |
| Dispatcher backpressure | `dispatcher-backpressure.tsv` | 9 | 9 PASS |
| Kafka backpressure | `kafka-backpressure.tsv` | 3 | 3 PASS |
| Derived evidence | `evidence-mappings.tsv` | 13 | 11 PASS + 2 N/A |

The `outboxDeferredExecutor` feature itself is covered indirectly: the default
path (null → shared `DbExecutors` executor) is what every OUT-* scenario
exercises — `OUT-01..08` all PASS, including the commit-atomicity, crash-window
and watchdog-recovery scenarios; the new Spring-builder rejection is unit-tested
in the library build (2.1).

---

## 8. Known deviations (documented, not failures)

- `domain-legacy` and the other `PERSISTED` scenarios end `UNDEFINED` without
  lifecycle acks — contract (model §11.7/11.8), asserted by API-05/APP-09 etc.
- RT-D-10 parks the event in ACCEPTED under the idempotent dispatcher —
  documented deviation of the scenario; the full cycle is corroborated by
  `rtd10-idemoff.support.tsv` (agrees with the owner verdict).
- `fixtures` profile disables processing retries; durable scenarios on top of it
  re-enable the flag (harness config, not a product switch).

---

## 9. Conclusion

| Role | Name | Date |
|---|---|---|
| Executor | OpenClaw agent (automated harness) | 2026-12-12 |
| Reviewer | — | |

**Final verdict:** `PASS` — 263 PASS / 0 FAIL / 5 N/A, coverage 268/268,
`validate_results.py` clean, `run_evidence_map.py` clean.

No library defect was found on `feature/outbox-deferred-executor` @ `acf6d05`:
every main-pass FAIL traced to the harness (three fixed oracles/races + one
orchestration order), each re-run to green per the validate rule 3.

**Open risks:**

1. The LIF-13/14 retry chain (PENDING → 11 attempts → DEAD/CAP_EXCEEDED →
   cleanup) takes ~65–70 s against a 120 s oracle window; a significantly
   slower machine could brush the limit (tolerance is ~50 s).
2. RT-D-10's `N|4` capture remains timing-dependent by nature (the fix accepts
   the legitimate park states); a future library change that removes the
   duplicate-skip park would need the oracle revisited.
3. The orchestrator template still runs `run_stage_f.py` before `run_core.py`
   (phase 6 vs 8) — OBS-14 only passes on a stage_f re-run after phase 8; a
   future single-pass orchestration should reorder the phases or re-run stage_f
   last.

---

## 10. Artifacts

```
docs/test-model/runs/2026-12-12_10-59_full-run-outbox-deferred-executor/
├── REPORT.md                  this file
├── run-all.sh                 orchestrator (10 phases, preflight checks)
├── reverify-stage-a.sh        stage_a re-verification wrapper (fresh instance)
├── results/                   29 verdict files + evidence-mappings.tsv
│                              (+ rtd10-idemoff.support.tsv, exit-codes.txt)
├── attempts/                  main-pass (attempt-1) verdict files kept as evidence
├── logs/                      instance logs, orchestrator.log, reverify-*.out,
│                              attempt archives (*.attempt1/*, *.partial*, *.attempt3)
└── sql/                       backpressure-tables.txt, outbox-tables.txt
                               (table names written by the scenario scripts)
```

Build logs: `/tmp/ef-lib-build.log` (library, with tests), `/tmp/ef-example-build.log`.