# Test model execution report — 2026-12-15 (logging hardening full run)

## 1. Metadata

| Field | Value |
|---|---|
| Start date/time | 2026-12-15 08:59 (+06:00) |
| Operator | Петя (OpenClaw assistant), requested by Vladimir Aleshkov |
| `event-flow` branch | `feat/logging-default-level` |
| `event-flow` commit | `396313c` — `fix(logging): harden the structured logging decorators` (on top of `a900a36` `feat(logging): configurable default log level for publisher and dispatcher`) |
| `event-flow` base | `origin/main` `fea0d5a` |
| `event-flow-spring-example` commit | `c944bd3` — `test-model: 2026-12-12 refactor runs; ignore console captures and rotated logs` |
| Artifact version | library `2.0.0`, app `0.0.1` |
| Java | `openjdk 21.0.13.1 2026-11-17` |
| Maven | `Apache Maven 3.8.7` |
| OS | `Linux 7.0.0-44-generic` (Linux Mint) |
| Profiles exercised | `default`, `durable`, `fixtures`, plus 20+ self-managed override instances |
| DBMS | PostgreSQL 16 (primary), MySQL 9.7, MSSQL 2019, H2 (in-process) |
| Kafka | `localhost:9092`; topics `evf-run-202612150859`, `evf-run2-202612150859`, `evf-run2-20261129` (3 partitions each) |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` |
| SHA-256 jar | `54f22849632e886b5d91f2c2f9fd2072fcc00f2baeaf8067eb9d1cdafe026112` |

**What is under test.** The configurable logging feature (`LogLevel`, `LogEventContext`,
`EventLogUtils`, `LoggingEventPublisher`/`LoggingEventDispatcher`, `defaultLogLevel` in the
Spring properties and both builders) *plus* the review-hardening commit `396313c`
(logging failures can no longer break publish/dispatch, `max-payload-length` validated at
startup, TCCL-based FQCN resolution, type-hierarchy lookup for `log-levels`). The rest of the
model re-verifies the whole 2.0.0 surface for regressions.

---

## 2. Build and environment

### 2.1. Commands

```bash
cd /tmp/ef-logging && git log --oneline -1        # 396313c
mvn -o -B clean install -DskipTests -Dgpg.skip=true   # BUILD SUCCESS

cd /home/vovten/Projects/event-flow-spring-example
mvn -o -B clean package -DskipTests                    # BUILD SUCCESS
```

### 2.2. Library freshness in the fat-jar

```bash
unzip -l target/event-flow-spring-example-0.0.1.jar | grep -E 'event-flow-(core|spring)-2.0.0.jar'
```

| Check | Result |
|---|---|
| `mvn clean install` of the library succeeds | PASS (08:59) |
| `mvn clean package` of the app succeeds | PASS (08:59) |
| `event-flow-core-2.0.0.jar` in fat-jar is fresh | PASS — 480013 B, 2026-12-15 08:59 |
| `event-flow-spring-2.0.0.jar` in fat-jar is fresh | PASS — 124263 B, 2026-12-15 08:59 |
| New logging classes present in the installed core jar | PASS — `util/LogLevel.class`, `util/LogEventContext.class` |
| Application starts on every launched profile | PASS (see CFG-14, OBS-14) |
| `/actuator/health` | PASS — `UP` on all instances |

### 2.3. Containers

| Container | Status | Port |
|---|---|---|
| `my-postgres` | Up | 5432 |
| `mysql-db` | Up | 3306 |
| `ms-sql-server` | Up | 1433 |
| `broker` (Kafka) | Up | 9092 |
| `rabbitmq-test` | Up (not used by the app) | 5672 |

---

## 3. Summary

| Category | Total | PASS | FAIL | BLOCKED | N/A |
|---|---:|---:|---:|---:|---:|
| P0 | 90 | 90 | 0 | 0 | 0 |
| P1 | 107 | 107 | 0 | 0 | 0 |
| P2 | 61 | 58 | 0 | 0 | 3 |
| unprioritised variant IDs | 10 | 10 | 0 | 0 | 0 |
| derived (evidence-mapped) | 13 | 11 | 0 | 0 | 2 |
| **Total verdicts** | **281** | **276** | **0** | **0** | **5** |

Gate output (`validate_results.py`, final pass — see §9 for the six LOG-* IDs added after
the first green run):

```
== static: one emitting script per scenario ID ==
  OK   260 IDs, each with a single owner
== results: 30 files, model declares 274 scenario IDs == (+1 supporting)
== failures: 0 ==
== coverage: 274/274 model IDs ==
  N/A=5  PASS=269
RESULT: clean
```

(The `coverage` line counts model IDs, not verdict rows; the derived block is folded into the
IDs it maps onto, which is why 269 PASS there and 276 verdict rows here.)

**Verdict: `PASS`.** No P0/P1/P2 failures, no BLOCKED scenarios, full 268/268 coverage,
five declared N/A (environment/design limits, listed in §5).

---

## 4. Results by scenario group

| Group | File | PASS | N/A | FAIL |
|---|---|---:|---:|---:|
| Local retry | `retry-local-results.tsv` | 6 | 0 | 0 |
| Local retry overrides | `rtl-overrides-results.tsv` | 9 | 0 | 0 |
| Durable retry | `retry-durable-results.tsv` | 4 | 0 | 0 |
| Durable retry overrides | `rtd-overrides-results.tsv` | 6 | 0 | 0 |
| Durable retry D-09/D-13 | `rtd09-d13-results.tsv` | 3 | 0 | 0 |
| Delivery retry | `rtdel-results.tsv` | 2 | 0 | 0 |
| Delivery retry fixture | `rtdel01-fixture-results.tsv` | 3 | 0 | 0 |
| Stage A (smoke/API/LIF/APP) | `stage-a-results.tsv` | 25 | 0 | 0 |
| Stage B (fixtures) | `stage-b-results.tsv` | 16 | 0 | 0 |
| Stage B2 (durable+fixtures) | `stage-b2-results.tsv` | 7 | 0 | 0 |
| Stage C/D (pool, Kafka) | `stage-cd-results.tsv` | 3 | 0 | 0 |
| Stage E (CFG/APP/STO) | `stage-e-results.tsv` | 27 | 0 | 0 |
| Stage F (OBS/STO) | `stage-f-results.tsv` | 18 | 3 | 0 |
| Kafka | `kafka-results.tsv`, `kafka-earliest-results.tsv`, `kafka-legacy-poison-results.tsv` | 6 | 0 | 0 |
| Kafka KAF-11/RT-L-17 | `kaf11-rtl17-results.tsv` | 2 | 0 | 0 |
| Kafka backpressure | `kafka-backpressure.tsv` | 3 | 0 | 0 |
| Dispatcher backpressure | `dispatcher-backpressure.tsv` | 9 | 0 | 0 |
| Transactional outbox | `outbox.tsv` | 8 | 0 | 0 |
| Manual retry bridge | `manual-retry-bridge-results.tsv` | 10 | 0 | 0 |
| Publication / envelope / keys | `publication-results.tsv`, `env-ser-key-results.tsv` | 35 | 0 | 0 |
| Serialization + store (2.0.0) | `ser-sto2-results.tsv` | 12 | 0 | 0 |
| Dialects | `dialect-results.tsv` | 3 | 0 | 0 |
| Config fail-fast (incl. LOG-05/06) | `cfg-failfast-results.tsv` | 5 | 0 | 0 |
| Structured-logging config | `log-levels-results.tsv` | 4 | 0 | 0 |
| Core fixtures | `core-results.tsv` | 19 | 0 | 0 |
| Orders API | `api-results.tsv` | 20 | 0 | 0 |
| **Sum of direct verdicts** | | **265** | **3** | **0** |
| Derived verdicts | `evidence-mappings.tsv` | 11 | 2 | 0 |
| Supporting (not a verdict) | `rtd10-idemoff.support.tsv` | 1 | 0 | 0 |

### 4.1. Logging-specific checks (the feature under test)

| ID | Expectation | Actual | Status |
|---|---|---|---|
| OBS-06 | logging decorator caps the payload | `maxPayloadLength=500` applied before lifecycle for both outbox and direct chains; caps at 500 chars | PASS |
| OBS-01 | all five transition kinds still logged | `[NEW, ACCEPTED, HANDLED, RETRY, FAILED]` 5/5 | PASS |
| OBS-13 | no DEBUG leakage at INFO | `debug_lines=0`, `info_transitions=7` | PASS |
| OBS-12 | correlation (`processId`) present | present in `AcceptedAck` log | PASS |
| OBS-09 | duplicate logged as WARN | `Duplicate event ignored` + `statusDesc=duplicate` | PASS |
| OBS-04 | no unexpected ERROR lines | 16 errors, all matched intentional dead-letter/publish-failure markers, `unexpected=0` | PASS |
| OBS-05 | no credential leaks | 0 password/token patterns in logs | PASS |
| CFG-14 | startup health on every profile | `UP`, responses < 5 s | PASS |
| STO-13 | concurrent schema init | PASS (stage E) | PASS |
| LOG-01 | per-event key beats `default-level` | `default-level=ERROR` + `log-levels.DomainOrderEvent=INFO` → `DomainOrderEvent` logged | PASS |
| LOG-02 | `default-level` hides unmapped events | `EnvelopeDomainOrderEvent` (no key) absent from the log | PASS |
| LOG-03 | hierarchy lookup for `log-levels` | `AbstractTraceableEvent` key matched `ExternalOrderCreatedEvent` and `BroadCastOrderCreatedEvent`, not the bare record | PASS |
| LOG-04 | payload truncation | `max-payload-length=20` → `"DomainOrderEvent[ord..."` | PASS |
| LOG-05 | invalid `default-level` fails fast | `Invalid log level 'BANANA' in publisher builder: expected one of […]` | PASS |
| LOG-06 | negative `max-payload-length` fails fast | `Invalid max payload length -1 in publisher logging config: the value must not be negative` | PASS |

Structured JSON records verified in the wild (`logs/api-default.log`, 171 records):

```json
{"event":{"status":"published","eventId":"5aeceb14-…","payload":"ExternalOrderCreatedEvent{…}","processId":"1433e637-…","occurredAt":"2026-12-15T03:00:44.589698368Z","channels":["ExternalEventChannel"],"deliveredTo":["kafka-test2-p1"]},"@timestamp":"2026-12-15T03:00:44.615610234Z"}
{"event":{"status":"handled","eventId":"5aeceb14-…","payload":"…","processId":"1433e637-…","occurredAt":"…","handlers":["OrderEventListener"],"durationMs":4},"deliveredFrom":"kafka-test2-p1","@timestamp":"2026-12-15T03:00:44.721715354Z"}
```

---

## 5. N/A scenarios (declared, not failures)

| ID | Reason |
|---|---|
| STO-11 | No Oracle instance in the environment (model §Included). Substituting H2 is forbidden. |
| STO-12 | Identifiers used as configured; reserved-word quoting is not part of the dialect. |
| SER-14 | `payload` column is `NOT NULL` by DDL — SQL `NULL` cannot be seeded, the guard is unreachable. |
| API-21 | Publisher-side queue capacity is rejected by design; the shared capacity is dispatcher-owned (`ChannelConfiguration` validation). |
| APP-02 | The manual `EventFlowConfig` is disabled by design; auto-configuration is the supported mode (class commented out). |

---

## 6. Incidents and re-runs

### 6.1. Orchestration-order defect — `OBS-14`, `STO-10` (harness, not product)

First gate pass reported two untriaged FAILs:

- `OBS-14`: `health UP: CORE-19=missing` — the oracle reads `results/core-results.tsv`,
  produced by `run_core.py` in **phase 8**, while `run_stage_f.py` runs in **phase 6**.
- `STO-10`: `corrupt payload -> … (no event_store_rtd09_* table)` — it resolves the table from
  `logs/rtd09.log`, produced by `run_final_checks.py` in **phase 9**, again after phase 6.

This is the documented lesson "derived verdicts create orchestration-order dependencies"
(`harness/README.md`, 2026-12-12 re-verification). No code change was made; `run_stage_f.py`
was re-executed **after** phases 8–9, which is the documented remedy. Both then reported:

```
OBS-14	PASS	health UP: CORE-19=PASS cfg-17_started=True STO-13=PASS
STO-10	PASS	corrupt payload -> DEAD/PAYLOAD_UNREADABLE (table=event_store_rtd09_1797304639 retry=event_retry_rtd09_1797304639 event='f281d488-…' status='D' reason='PAYLOAD_UNREADABLE' state='DEAD')
```

Classification: `HARNESS` (orchestrator ordering), zero product impact.
`results/FAIL-TRIAGE.tsv` stays empty because no FAIL survives in the final result set.

### 6.2. Idempotency of `run_evidence_map.py`

The evidence mapper appends to `results/evidence-mappings.tsv` and fails the gate with
"PROBLEM … already has a direct verdict" when run twice over the same directory. Deleting the
stale `evidence-mappings.tsv` before re-deriving is the correct procedure; noted here because
it will bite the next full run unless the script is made idempotent.

### 6.3. Known flake that did **not** occur

The H2 `SchemaInitializerConcurrencyTest` flake (seen in the library's own `mvn test`, not in
this model) and the RT-D-10 / OBS-06 oracles hardened on 2026-12-12 stayed green: RT-D-10
`PASS` with support row `http=200 intermediate='N|4' final='H|4'`, OBS-06 read the rotated log
correctly.

---

## 7. Evidence locations

| What | Path |
|---|---|
| Orchestrator log | `logs/orchestrator.log` |
| Per-step exit codes | `results/exit-codes.txt`, `results/orchestrator.exit` |
| Verdict tables | `results/*.tsv` (30 files, 1 supporting) |
| Derived verdicts | `results/evidence-mappings.tsv` |
| Application logs | `logs/*.log` + `logs/instance-*.console` |
| SQL captures | `sql/` |
| Orchestrator script | `run-all.sh` |
| Gate wrapper | `gate.sh` (heredoc-free argv) |

Run command:

```bash
cd /home/vovten/Projects/event-flow-spring-example
bash testing/test-model/runs/2026-12-15_08-59_full-run-logging/run-all.sh
```

Wall-clock: 08:59 → 09:21 for the orchestrated 31 steps, plus a 09:22–09:24 `run_stage_f.py`
re-run and the two gate passes.

---

## 8. Conclusion

- The configurable-default-level logging feature and its hardening commit `396313c` introduce
  **no regressions** across the model: retry (local/durable/delivery), lifecycle
  and acks, Kafka transport and backpressure, dispatcher backpressure, transactional outbox,
  manual-retry bridge, serialization/envelope/keys, all four store dialects, config fail-fast,
  observability and the orders API.
- Logging behaves as specified on real infrastructure: `maxPayloadLength=500` enforced,
  structured JSON emitted for publisher and dispatcher, level gating respected
  (`DEBUG` off → no records, no `DEBUG` lines at `INFO`), excluded-event list honoured,
  no credential leakage, no unexpected ERROR volume.
- Two red oracles in the first gate pass were orchestration-order artifacts, reproduced and
  cleared with the documented remedy; no product defect.
- Recommendation: merge PR #33 (`feat/logging-default-level` @ `396313c`). Follow-up worth
  doing separately: make `run_evidence_map.py` idempotent and move `run_stage_f.py` after
  phase 9 in the orchestrator.

---

## 9. Addendum (10:20) — structured-logging configuration scenarios

The first pass covered the logging feature only in its *default* shape (`OBS-06` greps the
`maxPayloadLength=500` banner, `OBS-13` asserts SLF4J levels). The feature's own configuration
surface — `default-level`, per-event `log-levels`, hierarchy matching, payload truncation and
build-time validation — had no dedicated oracle. Six IDs were added after the fact and executed
against the same artifact (jar SHA-256 `54f2284…6112`, unchanged):

| ID | Check | Launch | Verdict |
|---|---|---|---|
| LOG-01 | per-event key `INFO` beats `default-level=ERROR` | A | PASS |
| LOG-02 | unmapped event suppressed by `default-level=ERROR` | A | PASS |
| LOG-03 | key on `AbstractTraceableEvent` matches subclasses | B | PASS |
| LOG-04 | `max-payload-length=20` → 20 chars + `...` | A | PASS |
| LOG-05 | `default-level=BANANA` aborts startup | fail-fast | PASS |
| LOG-06 | `max-payload-length=-1` aborts startup | fail-fast | PASS |

Launch A: `--event-flow.publisher.logging.default-level=ERROR`,
`--event-flow.publisher.logging.log-levels.DomainOrderEvent=INFO`,
`--event-flow.publisher.logging.max-payload-length=20`,
`--event-flow.dispatcher.logging.enabled=false`.
Launch B: `default-level=ERROR`, `log-levels.AbstractTraceableEvent=INFO`, dispatcher off.
Both ran with lifecycle disabled, so no store was needed.

Observed records:

```
LOG-01  events={'DomainOrderEvent[ord...'}                                  -> logged at INFO
LOG-02  EnvelopeDomainOrderEvent absent                                     -> suppressed
LOG-03  external=True broadcast=True control=True                            -> hierarchy match
LOG-04  payload="DomainOrderEvent[ord..."                                   -> 20 chars + "..."
LOG-05  Invalid log level 'BANANA' in publisher builder: expected one of [TRACE, DEBUG, INFO, WARN, ERROR]
LOG-06  Invalid max payload length -1 in publisher logging config: the value must not be negative
```

Owners: `harness/run_log_levels.py` (LOG-01..04, port 8097), `harness/run_cfg_failfast.py`
(LOG-05/06, ports 8094/8095). Scenario rows and procedures in
`scenarios/18-observability-regression.md`; the script is registered in phase 9 of `run-all.sh`.

Superseding gate output:

```
== static: one emitting script per scenario ID ==
  OK   260 IDs, each with a single owner
== results: 30 files, model declares 274 scenario IDs == (+1 supporting)
== failures: 0 ==
== coverage: 274/274 model IDs ==
  N/A=5  PASS=269
RESULT: clean
```

Incident worth recording: `run_cfg_failfast.py` did not call `record(...)` at all, and
`owners.emit_map()` skips any script without it. CFG-04/CFG-09/CFG-18 therefore had **no
detected owner** since the script was introduced — the single-owner check was silently not
covering them. The script now funnels verdicts through a `record()` helper; the static check
went from 251 to 260 owned IDs.

Known documentation defect found while writing LOG-04 (not fixed here, reported separately):
`README.md` claims `max-payload-length: 0` "omits the payload entirely", but
`EventLogUtils.extractPayloadString` does `substring(0, 0) + "..."`, so the log shows
`"payload":"..."`. The scenario deliberately asserts only truncation at 20 characters.
