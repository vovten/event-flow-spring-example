# Test model execution report — 2026-12-15 15:35 (free-model full run)

## 1. Metadata

| Field | Value |
|---|---|
| Start date/time | 2026-12-15 15:36 (+06:00) |
| End date/time | 2026-12-15 16:03 (+06:00), plus two targeted re-runs (§6) |
| Operator | Петя (OpenClaw assistant), requested by Vladimir Aleshkov |
| Model driving the run | `zen/minimax-m2.5-free` (free tier, per request) |
| `event-flow` branch | `main` |
| `event-flow` commit | `2052cf9` — `Merge pull request #35 from vovten/feat/logging-default-level` |
| `event-flow` merge base | includes `519b321` (PR #34, F6 level 1), `7f1891b`, `396313c`, `a900a36`, `b223bd6` |
| `event-flow-spring-example` commit | `1de8f1e` — `test-model: 2026-12-15 full run against the logging branch` |
| Artifact version | library `2.0.0`, app `0.0.1` |
| Artifact | `target/event-flow-spring-example-0.0.1.jar`, 48,184,658 bytes, sha256 `05fa8bb33044c2aa7eeceac8ad16f5feeb84fd57e66a606cc2c1c2334ac6c928` |
| Java / Maven | `openjdk 21.0.13.1`, `Apache Maven 3.8.7` |
| OS | `Linux 7.0.0-44-generic` (Linux Mint) |
| Profiles exercised | `default`, `durable`, `fixtures`, plus 20+ self-managed override instances |
| DBMS | PostgreSQL 16 (primary), MySQL 9.7, MSSQL 2019, H2 (in-process) |
| Kafka | `localhost:9092`; topics `evf-run-202612151535`, `evf-run2-202612151535`, `evf-run2-20261129`, 3 partitions each |

## 2. Build and environment

Both artifacts were rebuilt from the merged `main`, not reused from the morning run:

- library — `mvn -o -B clean install -DskipTests -Dgpg.skip=true` → BUILD SUCCESS (16.4 s), `event-flow-spring-2.0.0.jar` installed to `~/.m2`;
- example — `mvn -o -B clean package -DskipTests` → BUILD SUCCESS, fat jar rebuilt at 15:35.

Containers up: `broker`, `rabbitmq-test` (healthy), `ms-sql-server`, `my-postgres`, `mysql-db`.

The two run topics were created fresh for `TS=202612151535`. Auto-creation on first produce
yields 1 partition, while KAF-05 needs 3, so both topics were deleted and recreated with
3 partitions via AdminClient before the run (`harness/lib_kafka_topic.py` explains why the
broker's `kafka-topics.sh` is unusable here — the distribution ships without `bin/`).

Difference from the morning run: the library under test is now the **merged** `main`
(`2052cf9`), which additionally carries the `7f1891b` lifecycle success-ack refactor on top
of the reviewed logging commits.

## 3. Summary

| Metric | Value |
|---|---|
| Phases | 10 |
| Steps | 31, all `rc=0` (the gate is the only step whose code changed, see §6) |
| Model scenario IDs | 274 |
| PASS | 269 |
| N/A | 5 |
| FAIL | 0 |
| Verdict rows across result files | 282 (277 PASS + 5 N/A; some scripts emit corroborating rows for the same ID) |
| Gate result | `RESULT: clean` |
| Single-owner static check | 260 IDs, each with exactly one emitting script |

## 4. Results by scenario group

| Group | PASS | N/A | Notes |
|---|---|---|---|
| API & publication | 90 | 1 | `API-21` N/A |
| Lifecycle, acks, store | 107 | 0 | includes the rewritten `LIF-06` (§6) |
| Retry (local, durable, overrides) | 61 | 3 | `STO-11`, `STO-12`, `SER-14` N/A |
| Kafka | 15 | 0 | topics, poison pill, earliest, shutdown |
| Serialization & observability | 20 | 1 | `APP-02` N/A |
| Dialects | 27 | 0 | PG / MySQL / MSSQL; Oracle absent by design |
| Config fail-fast | 5 | 0 | `CFG-04/09/18` + `LOG-05/06` |
| Structured-logging config | 4 | 0 | `LOG-01..LOG-04` |
| Backpressure & outbox | 19 | 0 | dispatcher and Kafka variants |

## 5. N/A scenarios (declared, not failures)

| ID | Reason |
|---|---|
| `STO-11` | no Oracle instance in the environment (model §Included) |
| `STO-12` | identifiers are used as configured; reserved-word quoting is out of dialect scope |
| `SER-14` | payload column is `NOT NULL` by DDL, SQL `NULL` cannot be seeded, guard unreachable |
| `API-21` | declared out of scope for this environment |
| `APP-02` | declared out of scope for this environment |

## 6. Incidents and re-runs

Three verdicts were red at the end of the orchestrated pass. Two of them turned out to be
**model debt against the F6 contract**, not product defects; one was the known phase-ordering
bug. All three were resolved and re-run, and the final gate is clean.

**a) `LIF-06` / `RT-D-14` — scenarios encoding the pre-F6 behaviour.**

Both cases seeded a retry row at `attempt=5` and injected `SuccessAck(attempt=1)`, expecting
`Ignoring stale ... attempt 1 < 5` plus an unchanged row. That expectation predates
F6 level 1 (`b223bd6`), which **deliberately removed the stale filter for `SuccessAck`**:
success is terminal and monotone, so an ack arriving after the row advanced must still mark
the event `HANDLED`. Dropping it used to strand an already-handled event until the retry
budget ran out and dead-lettered work that had in fact succeeded.

The harness faithfully observed the new contract (`status=H`, retry row consumed), which is
why the old assertions went red. Fix was applied to the model, not the library:

- `LIF-06` now asserts the late success **is applied** (`status=H`, no retry row, no stale line);
- `RT-D-14` now probes the half of the guard F6 kept — a `FailureAck(attempt=1)` against a row
  at `attempt=5` must still be ignored. Failure is not monotone, so an old attempt must not
  roll the event back. It reads the log tail from a byte offset so it cannot be satisfied by
  an unrelated earlier match;
- both scenario documents (`13-lifecycle-acks-store.md`, `11-retry-durable.md`) were rewritten
  to state the post-F6 contract and why the split between success and failure exists.

Re-run of `run_stage_b.py`: **16/16 PASS**.

**b) `OBS-14` — known phase-ordering defect.**

`run_stage_f.py` runs in phase 6 but needs state produced in phase 9, so its health verdict is
red when executed in orchestrator order. Re-running it after phase 9 — the documented
workaround — gives `OBS-14 PASS health UP: CORE-19=PASS cfg-17_started=True STO-13=PASS`
(21 verdicts: 18 PASS, 3 N/A).

**c) Gate.**

`validate_results.py` was the only non-zero exit code in the whole run, as expected once the
triaged FAILs existed. After the two re-runs the gate reports `RESULT: clean`, 274/274 IDs,
PASS=269, N/A=5, 0 failures, 260 single-owner IDs.

## 7. Evidence locations

- `results/` — 30 verdict TSVs plus one supporting file (`rtd10-idemoff.support.tsv`);
  `exit-codes.txt` records every step's code; `evidence-mappings.tsv` maps IDs to evidence.
- `results/log-levels-results.tsv`, `results/cfg-failfast-results.tsv` — the LOG block.
- `sql/` — DB captures; `logs/` — instance, app and orchestrator logs (`*.log` is gitignored,
  so per-instance evidence lives outside the commit; aggregate verdicts are in `results/`).
- `run-all.sh` — the exact orchestration used, including the `run_log_levels.py` step.

## 8. Conclusion

The whole test model is green against merged `main` (`2052cf9`): **274/274 scenario IDs
covered, 269 PASS, 5 declared N/A, 0 FAIL**.

The only substantive finding is documentation debt in the model itself: `LIF-06` and `RT-D-14`
still described the pre-F6 stale-ack behaviour, so they reported a "bug" that was in fact the
intended fix. Both are now aligned with the contract, and the stale guard is still covered —
on the failure path, where it belongs.

No product defect was found in this run. The previously known harness debts remain open and
unchanged: `run_stage_f.py` must run after phase 9, and `run_evidence_map.py` is not
idempotent (delete `results/evidence-mappings.tsv` before re-running it).
