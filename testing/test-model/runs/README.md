# runs/ — test-model run evidence

One directory per test-model run: `<YYYY-MM-DD>_<HH-mm>_<name>` (full passes are
named like `2026-12-12_10-59_full-run-outbox-deferred-executor`).

## Anatomy of a run directory

| Path | Status | What it is |
|---|---|---|
| `REPORT.md` | tracked | the run's execution report (metadata, totals, deviations, verdict) — template: `../05-execution-report-template.md`, status classification: `../00-plan.md` §8 |
| `results/*.tsv` | tracked | verdicts (`ID<TAB>PASS/FAIL/N-A/BLOCKED<TAB>detail`), `exit-codes.txt`, `FAIL-TRIAGE.tsv` (every FAIL must have a triage row), `evidence-mappings.tsv` (derived verdicts, produced by `run_evidence_map.py`), `*.support.tsv` (corroboration runs — not verdicts) |
| `sql/` | tracked | small SQL evidence snapshots written by scenario scripts (table names, listings) |
| `run-all.sh`, `reverify-*.sh` | tracked | the run's orchestrator / re-verification wrappers (per-run artifacts, reusable as templates) |
| `attempts/` | tracked | archived verdict files of superseded attempts (`*.attempt1.tsv` ...) — keeps the false-FAIL history visible |
| `logs/` | mostly ignored | instance logs (`*.log` git-ignored), console captures, orchestrator output; only intentionally added evidence files are committed |
| `latest` | ignored | convenience symlink to a chosen run (not evidence) |
| `.scratch/` | ignored | partial re-run scratch directories |

## Rules

- A run commit includes REPORT.md, results/, sql/ and the run's scripts;
  `*.log` files are git-ignored by policy (a few historical `.log` files from
  early runs are tracked legacy — they were force-added before the rule).
- Never rewrite a finished run's reports: they are dated evidence snapshots
  (they may reference paths that have since moved, e.g. `docs/test-model/...`
  before the 2026-12 move to `testing/test-model/`).
- Re-running a scenario after a harness fix: archive the superseded verdict
  files under `attempts/` first, then re-run; the gate
  (`harness/validate_results.py`) must end `RESULT: clean`.