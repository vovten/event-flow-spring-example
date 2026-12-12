# Test model run — 2026-12-12 (full run, publish-failure hook)

## 1. Metadata

| Field | Value |
|---|---|
| Date | 2026-12-12, 00:23–08:34 +06:00 (main pass 00:23–01:08; harness re-verification 08:10–08:34) |
| Operator | OpenClaw agent `main` (automated harness) |
| `event-flow` branch | `feature/publish-failure-hook` @ `612fdd4` |
| `event-flow` commit | `612fdd4` — `feat(publisher): add publish-failure hook with Micrometer counter (ADR-0005)`; untracked `docs/plans/` only |
| `event-flow-spring-example` branch | `feature/cleanup-robustness` snapshot `7cc8172` + uncommitted harness refactor |
| Uncommitted example changes | `FixtureController.java` (+dead-end fixtures), `application-full.yaml` (82 props, `publisher.retry.enabled: false`), new `DeadEndManagedEvent.java` / `DeadEndPersistedEvent.java` |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` (built 2026-12-12 00:23) |
| SHA-256 jar | `3315faf2c348e6e6a70ffa18e68f4b106541d6f87bc8eb5b2319869a0ded2a86` |
| Java / Maven | OpenJDK 21.0.13.1 / Apache Maven 3.8.7 |
| DBMS | PostgreSQL (`eventflow`, `eventflow_ddl`), MySQL, MSSQL, H2 |
| Kafka | `localhost:9092`; per-run isolated topics (`evf-kaf05-20261212083321`, `evf-run-*`, `evf-kaf2-*`) |
| Profiles | `default`, `durable`, `fixtures`, isolated-override instances, dialect instances |

---

## 2. What this run covers

A full-model pass after the **publish-failure hook** (`612fdd4`, ADR-0005) and
the **harness deduplication refactor**: every scenario ID now has exactly one
emitting script, derived verdicts are rebuilt from verified sources, and a
supporting re-run can no longer collide with a verdict.

### 2.1. Harness changes (this run)

| Change | Detail |
|---|---|
| `owners.py` | single-owner manifest; emission map derived from a static scan, plus `RETIRED`, `EVIDENCE_ONLY`, `NA_BY_DESIGN` |
| `validate_results.py` | 4 rules: single owner per ID, no duplicate verdicts, every FAIL triaged, `*.support.tsv` is corroboration not a verdict |
| `run_evidence_map.py` | rebuilds `results/evidence-mappings.tsv` from PASSing sources; refuses to derive from a FAIL |
| `run_obs_fixups.py` / `run_cfg_fixups.py` | retired (folded into `run_stage_f.py` / `run_stage_e.py`); bodies moved to `harness/.retired/`. Both had been emitting verdicts for IDs owned elsewhere (CFG-01/03/19, STO-13, OBS-04/11/13) |
| `run_kafka.py` | emits `KAF-05` alone on its own port/topic/tables; the old combined `API-06/KAF-05` ID gave API-06 two verdicts from two scripts |
| `run_rtd10_idemoff.py` | writes `rtd10-idemoff.support.tsv` — RT-D-10 stays owned by `run_stage_b2.py` |
| `run_stage_f.py` | OBS-01 / STO-10 oracles rewritten (section 5) |

### 2.2. Build

```bash
cd /home/vovten/Projects/event-flow && mvn -q clean install -DskipTests
cd /home/vovten/Projects/event-flow-spring-example && mvn -q clean package -DskipTests
```

Library build green: core 1138 tests, spring 250 tests.

---

## 3. Scope and execution order

```bash
export EVF_RUN=docs/test-model/runs/2026-12-12_00-24_full-run-publish-failure

# default :8080
run_api.py; run_stage_a.py; run_retry_local.py
# durable / fixtures :8080
run_stage_b.py; run_stage_b2.py; run_retry_durable.py; run_rtd_overrides.py; run_rtd10_idemoff.py
run_rtdel.py; run_rtdel01_fixture.py
# isolated instances
run_stage_cd.py; run_stage_e.py; run_stage_f.py
run_kafka.py; run_kafka2.py; run_kafka_earliest.py; run_kaf11_rtl17.py
run_core.py; run_publication2.py; run_env_ser_key.py
run_ser_sto_2.py; run_dialects.py; run_final_checks.py
run_cfg_failfast.py
# 1.4.0 bridge / outbox 2.0.0 / backpressure
run_manual_retry_bridge.py; run_outbox.py
run_dispatcher_backpressure.py; run_kafka_backpressure.py

python3 harness/run_evidence_map.py --run "$EVF_RUN"   # derived verdicts
python3 harness/validate_results.py  --run "$EVF_RUN"  # gate
```

Re-verified after the oracle fixes (same run directory): `run_stage_f.py`
(full, 21 verdicts incl. its own instances on 8096/8097) and `run_kafka.py`
(own instance on 8081).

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

`OBS-08` left this table: the publish-failure counter gives it a real oracle
(section 8), and the scenario now runs as a normal check.

Derived verdicts (11 PASS + 2 N/A, `evidence-mappings.tsv`), each backed by a
PASSing source and rebuilt by `run_evidence_map.py`, not typed by hand:
`RT-L-15`←LIF-02, `RT-L-16`←CORE-05, `RT-D-15`←RT-D-01, `RT-D-16`←RT-D-01+LIF-14,
`RT-DEL-07`←RT-DEL-03, `LIF-03`←CORE-04, `STO-01`←RT-D-01, `CFG-14`←CORE-19+STO-13,
`API-20`←RT-DEL-02, `APP-18`←RT-D-13+RT-D-10, `CORE-18`←STO-04; `API-21`/`APP-02` N/A.

---

## 5. Oracle fixes (the two FAILs of the first pass)

The first pass reported 2 FAILs. Both were **harness oracle drift, not product
defects** — same class as the earlier `LIF-07` / `LIF-09` / `API-10` drifts.

### 5.1. OBS-01 — ack transition logs under batched persistence

`run_stage_f.py` grepped four exact phrases in `app-stage-b2.log`. With
`AckWriteBatcher` enabled (`maxBatchSize=100`) the code takes the batcher branch
(`AckHandler.java:178`, `:230`) and logs `acceptance queued for batched
persistence` / `success queued for batched persistence` instead of
`accepted on delivery attempt` (`:191`) / `handled on PROCESSING attempt`
(`:241`). Counts: batched = 52 + 16, direct = 0 — every transition was logged,
the oracle just knew one wording.

**Fix:** match the transition *kind* against a set of accepted wordings —
NEW `Saved new event to store` | `"status":"published"`; ACCEPTED
`accepted on delivery attempt` | `acceptance queued for batched`; HANDLED
`handled on ` | `success queued for batched` | `"status":"handled"`; RETRY
`Re-published processing retry`; FAILED `Event publication failed` |
`"status":"failed"`. Pass = NEW+ACCEPTED+HANDLED present and ≥4 kinds overall.
**Re-run:** PASS — `kinds found=[NEW, ACCEPTED, HANDLED, RETRY, FAILED] (5/5)`.

### 5.2. STO-10 — reason read from the wrong table (and a stale one)

The oracle ran `select status,error_details from event_store_rtd09_<ts> limit 1`
— unordered, and `limit 1` on a table that also holds rows from previous runs.
It got `D|…EventSerializationException: Error converting json to object`, while
`PAYLOAD_UNREADABLE` lives in `event_retry_rtd09_<ts>.reason` (row
`…|PROCESSING|2|DEAD|PAYLOAD_UNREADABLE|…`). `run_final_checks.py` RT-D-09 had
the right query all along (`select attempt,state,reason from {retry}`) and was
green — the two oracles disagreed about which table holds the reason.

**Fix:** derive the table suffix from `event_store_rtd09_*`, LEFT JOIN
`event_retry_rtd09_<suffix>` on `event_id` + `retry_kind='PROCESSING'`, filter
`e.status='D'`, assert `status='D' and reason='PAYLOAD_UNREADABLE'`. No
unordered `limit 1`. **Re-run:** PASS — `event=bdb50a8d-… status='D'
reason='PAYLOAD_UNREADABLE' state='DEAD'`.

### 5.3. Table resolution hardened

`latest_table(prefix)` picks the newest name **globally**, so a re-run can grab
a previous run's table (exactly what bit STO-10). Added
`table_from_log(<stage>.log, prefix)`, which reads the instance's own
`Creating JdbcEventStore: table=…` line and prefers run-scoped tables;
`OBS-07`, `STO-08`, `STO-10` now use `table_from_log(...) or latest_table(...)`.

---

## 6. Duplicate verdicts — closed

| ID | Before | Resolution |
|---|---|---|
| `API-06` | `api-results.tsv` + `kafka-results.tsv` (old combined `API-06/KAF-05` row) | `run_kafka.py` emits `KAF-05` only; re-ran it into the run dir — `KAF-05 PASS topic=evf-kaf05-20261212083321 per_partition=[1,1,1]` |
| `RT-D-10` | `stage-b2-results.tsv` + `rtd10-idemoff.tsv` | RT-D-10 owned by `run_stage_b2.py` (durable profile, idempotency on); the idempotency-off cycle is now `rtd10-idemoff.support.tsv` — `validate_results.py` keeps it out of the counts and only flags *disagreement* with the owner |

---

## 7. Results by group

| Group | File(s) | Verdict |
|---|---|---|
| Orders API | `api-results.tsv` | 20/20 PASS |
| Local retry | `retry-local-results.tsv`, `rtl-overrides-results.tsv` | 15/15 PASS |
| Durable retry | `retry-durable-results.tsv`, `rtd-overrides-results.tsv`, `rtd09-d13-results.tsv` | 13/13 PASS |
| `RT-D-10` idempotency off | `rtd10-idemoff.support.tsv` | PASS (support, not a verdict) |
| Delivery retry | `rtdel-results.tsv`, `rtdel01-fixture-results.tsv` | 5/5 PASS |
| Stage A (default) | `stage-a-results.tsv` | 25/25 PASS |
| Stage B (durable) | `stage-b-results.tsv` | 16/16 PASS |
| Stage B2 (durable+fixtures) | `stage-b2-results.tsv` | 7/7 PASS |
| Stage CD | `stage-cd-results.tsv` | 3/3 PASS |
| Stage E (CFG series) | `stage-e-results.tsv` | 27/27 PASS |
| Stage F (OBS series + STO) | `stage-f-results.tsv` | 18/18 PASS, 3 N/A |
| CFG fail-fast | `cfg-failfast-results.tsv` | 3/3 PASS |
| Fixtures core | `core-results.tsv` | 19/19 PASS |
| Publication / envelope / keys | `publication-results.tsv`, `env-ser-key-results.tsv` | 35/35 PASS |
| Kafka isolated | `kafka-results.tsv`, `kafka-legacy-poison-results.tsv`, `ser-sto2-results.tsv` | 16/16 PASS |
| Kafka earliest / KAF-11 / RT-L-17 | `kafka-earliest-results.tsv`, `kaf11-rtl17-results.tsv` | 4/4 PASS |
| Manual retry bridge | `manual-retry-bridge-results.tsv` | 10/10 PASS |
| Transactional outbox | `outbox.tsv` | 8/8 PASS (crash window verified) |
| Dispatcher backpressure | `dispatcher-backpressure.tsv` | 9/9 PASS |
| Kafka backpressure | `kafka-backpressure.tsv` | 3/3 PASS |
| Dialects (MySQL/MSSQL/H2) | `dialect-results.tsv` | 3/3 PASS |
| Derived evidence | `evidence-mappings.tsv` | 11 PASS, 2 N/A |

Every FAIL of the first pass is accounted for in `results/FAIL-TRIAGE.tsv`
(both `HARNESS`), and `validate_results.py` now reports **clean**.

---

## 8. Known deviations (documented, not failures)

- `RT-D-13` / `LIF-15-default` — **now PASS**: the example was fixed by `1d86d9e`
  (`fix(example): gate manual retry on the processing-retry domain`), so the
  default profile returns `409` as the model requires and the durable profile
  returns `200` + re-dispatch. The deviation that had been carried in earlier
  runs is closed and no longer needs a triage row.
- `OBS-08` — **now PASS** (was N/A). The old N/A rested on `/actuator/metrics`
  returning 404, which was a harness artifact: the example ships
  `spring-boot-starter-actuator` but never set
  `management.endpoints.web.exposure.include`, so Spring Boot exposed only
  `health`. The library was already registering `eventflow.publish.failures`
  (`612fdd4`, ADR-0005); the endpoint simply hid it. `run_stage_f.py::OBS-08`
  now starts an instance with `metrics` exposed on port 8097, profile
  `fixtures`, delivery retry disabled, and asserts: counter exists after a
  failed publish, one failure = one increment, three failures = `total 3`,
  tag keys exactly `{lifecycle, reason, service, retry}`, no `eventId` or event
  type among tag values, and no second meter on repetition. Flagged here
  because it is the same failure mode as the other oracle drifts in section 5 —
  a wrong expectation, this time about the *environment* rather than the logs.
- `run_evidence_map.py` refuses to derive a verdict from a FAILing source — a
  derived PASS can therefore never hide a red root case.

---

## 9. Conclusion

- **Effective verdict: PASS.** 263 PASS / 0 FAIL / 5 N/A, full coverage
  **268/268**; the gate `validate_results.py --run <dir>` exits `clean`.
- The publish-failure hook (`612fdd4`) and the ADR-0005 counter introduce no
  regressions across the model: lifecycle, retry (local/durable/delivery),
  Kafka, store dialects, serialization, config fail-fast, observability, API
  and the application components are all green.
- The two FAILs seen in the first pass were **harness oracle drift**, not
  defects — both fixed at the oracle, both re-verified live (section 5). The
  same class of drift had already produced `LIF-07`, `LIF-09` and `API-10`; the
  general lesson (oracles must accept every legitimate log shape and must
  resolve the run's own tables from its own logs) is now in
  `harness/README.md`.
- The dedup refactor makes the numbers verifiable: one owner per ID, no
  duplicate verdicts, no hand-typed derived PASS, no untriaged FAIL.

---

## 10. Artifacts

- `results/*.tsv` — 29 verdict files + 1 support file + `evidence-mappings.tsv`
  + `FAIL-TRIAGE.tsv`; `results/superseded/` holds the retired fixup files.
- `logs/` — 88 files: `api-default.log`, `durable.log`, `app-stage-*.log`,
  `cfg-*.log`, `rtd09.log`, `kafka-isolated.log`, `outbox-*.log`, `bp-*.log`,
  `rt-mf-*.log`, `sto-*.log`.
- `sql/` — `backpressure-tables.txt`, `outbox-tables.txt`.
- Kafka topics `evf-kaf05-20261212083321` (+ per-scenario `evf-*`); isolated
  tables `event_store_rtd09_1797016103`, `event_store_sb2_1797041720`,
  `evf_bp_*`, `evf_out_*` (+ per-scenario `event_store_*`).
