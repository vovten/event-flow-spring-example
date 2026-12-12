# testing/ — executable test assets

Everything that *executes* against the event-flow library lives here.
Documentation lives in `docs/`; unit/integration tests in the Maven sense live
in `src/test` (and in the library repository itself).

| Path | What it is | How to start |
|---|---|---|
| `test-model/` | the event-flow **verification test model**: scenario specs, the Python harness that executes them against the example app + PostgreSQL/MySQL/MSSQL + Kafka, and per-run evidence (`runs/`) | see `test-model/README.md` and `test-model/harness/README.md` |
| `load-tests/` | **k6 load tests** (smoke / step / baseline / backpressure load shapes) against the example app | see `load-tests/README.md` |

## Choosing the right place

- Verifying library behavior (retries, acks, lifecycle, Kafka transport, DDL,
  serialization, config fail-fast, observability, backpressure semantics) →
  `test-model/` scenarios; a full pass ends with `harness/validate_results.py`
  reporting `RESULT: clean`.
- Measuring throughput/latency or driving load shapes above handler throughput
  → `load-tests/` (k6 scripts; the backpressure load shape relates to test-model
  scenarios `BP-*`/`BP-KAF-*` — see `test-model/04-traceability.md`).

## History

Both directories moved here in 2026-12: `docs/test-model/` →
`testing/test-model/` and `load/` → `testing/load-tests/`. Dated artifacts
(run reports, review documents) keep the paths they had when they were
written — they are snapshots and are not rewritten.