# test-model — event-flow verification test model

Integration and e2e verification model for the **event-flow** library
(`io.github.vovten:event-flow-*` 2.0.0), executed against the real Spring Boot
example application with real PostgreSQL/MySQL/MSSQL and Kafka. It does not
replace the library's unit tests (those live in `src/test` and in the library
repo itself).

> Moved from `docs/test-model/` to `testing/test-model/` in 2026-12 — older
> run reports may still reference the old path; they are historical snapshots
> and are not rewritten.

## Contents

| Path | What it is |
|---|---|
| `00-plan.md` | strategy, phases, entry/exit criteria, result classification (PASS/FAIL/BLOCKED/N-A/NOT RUN/FLAKY — §8) |
| `01-change-surface.md`, `02-test-model.md` | what changed in the library and the states/invariants/oracles the model verifies |
| `03-environment.md` | build, run, DB/Kafka access, overrides, cleanup commands |
| `04-traceability.md` | fixes/defects → scenario mapping |
| `05-execution-report-template.md` | template for a run's `REPORT.md` |
| `21-app-coverage.md` | 100% file/entry-point coverage model of the example app |
| `scenarios/*.md` | scenario procedures (RT-L/RT-D/RT-DEL/RT-MF/LIF/OUT/BP/KAF/STO/SER/CFG/OBS/API/APP/CORE/PUB/ENV/KEY...) with IDs, oracles, evidence |
| `harness/` | **executable** stage scripts (`run_*.py`), single-owner manifest (`owners.py`), result gate (`validate_results.py`), evidence derivation (`run_evidence_map.py`), `/tmp` fixtures (`etc/`) — see `harness/README.md` |
| `runs/<date>_<name>/` | run evidence — see `runs/README.md` |

## Running the model

The executor is the harness; a full pass is orchestrated phase by phase:

```bash
export EVF_RUN=testing/test-model/runs/<date>_<name>
mkdir -p "$EVF_RUN"/{logs,results,sql}
cp testing/test-model/harness/etc/evf-*.yaml /tmp/    # /tmp fixtures
python3 testing/test-model/harness/run_stage_a.py     # then further stages — harness/README.md
# gate:
python3 testing/test-model/harness/run_evidence_map.py --run "$EVF_RUN"
python3 testing/test-model/harness/validate_results.py --run "$EVF_RUN"
```

Verdict rules enforced by `validate_results.py`: one emitting script per
scenario ID, no duplicate verdicts, every FAIL triaged in
`results/FAIL-TRIAGE.tsv` (`DEFECT | HARNESS | SCENARIO` — a HARNESS/SCENARIO
FAIL means the verdict itself is wrong: fix it and re-run, do not report it),
`*.support.tsv` files are corroboration, not verdicts.