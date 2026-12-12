# docs/ — documentation only

This directory holds **documentation**, not executable test assets.
All executable verification assets live under `testing/`:

- `testing/test-model/` — the event-flow verification test model (scenarios,
  harness, run evidence). Moved here from `docs/test-model/` in 2026-12.
- `testing/load-tests/` — k6 load tests. Moved here from `load/` in 2026-12.

## Contents

| Path | Status | What it is |
|---|---|---|
| `reviews/` | tracked | dated architecture/review documents (snapshots) |
| `defects/`, `defect-hunt/`, `archive/` | git-ignored | local defect-hunt and audit materials — never committed |

## Conventions

- Dated documents here are **snapshots**: they describe the repository as it
  was on their date and may reference paths that have since moved. Do not
  rewrite them during reorganizations; update only living documents
  (`AGENTS.md`, current procedures).
- Library review/defect material stays here even though it is QA-type work —
  it is documentation about the library, while `testing/` holds the
  executable tests that verify it.