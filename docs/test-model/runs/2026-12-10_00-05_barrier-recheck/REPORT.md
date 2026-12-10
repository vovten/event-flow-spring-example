# Barrier recheck — 2026-12-10 (final: 106 PASS / 0 FAIL)

## 1. Purpose

Re-run of the scenarios affected by the ack-db-batching status regression
(DEF-32/DEF-33 from the 2026-12-09 full run, `REPORT.md` in
`2026-12-09_22-10_full-run-outbox-core/`) after the library fix
`ce4aeca` — `fix(lifecycle): drain pending ack writes before a synchronous
failure` (`AckWriteBatcher.drain(UUID)` barrier + `logUnknownAcks` on the
batch flush path; tests `AckHandlerBatchingTest`, `AckWriteBatcherTest`).

The recheck ran in two waves:

- **Wave 1 (00:05–00:10):** regression cluster against the `ce4aeca` jar
  (built 00:08). All DEF-32/33 scenarios green; the remaining FAILs were the
  then-known triage (`RT-D-13`, `LIF-15-default`, `RT-D-10`).
- **Wave 2 (16:17–16:40):** after the oracle redesign and the manual-retry
  gate fix (below), `run_api`, `run_stage_a`, `run_stage_e`, `run_stage_b2`
  and the retry scripts were re-run against the jar built 16:29:54
  (includes `RetryTestController` processing-domain gate, 16:29:46).

Artifact: `target/event-flow-spring-example-0.0.1.jar`, rebuilt against
`event-flow` `feature/transaction-outbox-core` @ `ce4aeca`.

## 2. Final results — 106 PASS / 0 FAIL (11 files)

| File | Verdict | Notes |
|---|---|---|
| `api-results.tsv` | 20/0 | API-10 body-message oracle |
| `stage-a-results.tsv` | 25/0 | LIF-09 JSON thread-dump oracle |
| `stage-e-results.tsv` | 27/0 | CFG-10/16/17 + APP-14 inline fixes |
| `stage-b2-results.tsv` | 7/0 | RT-D-10 documented-deviation oracle |
| `rtd-overrides-results.tsv` | 6/0 | |
| `rtl-overrides-results.tsv` | 9/0 | |
| `rtd09-d13-results.tsv` | 3/0 | RT-D-13/LIF-15 now 409 (gate fix) |
| `rtd10-idemoff.tsv` | 1/0 | full manual-retry cycle |
| `rtdel01-fixture-results.tsv` | 3/0 | |
| `cfg10-17-results.tsv` | 2/0 | |
| `obs-fixups-results.tsv` | 3/0 | |

### 2.1 Regression cluster — green with batching ON (wave 1)

| ID | Before (2026-12-09) | Now |
|---|---|---|
| `RT-D-09` (P0) | FAIL `before='H|2' final='H'` | **PASS** `before='F|0' final='D' row='2|DEAD|PAYLOAD_UNREADABLE'` |
| `RT-D-08` | FAIL `failed_state=H|2` | **PASS** `failed_state=F|0 row='1|PENDING|HANDLER_FAILED|default'` |
| `RT-D-11` | FAIL `first=H|2` | **PASS** `first=D|0 ... second=D|0 PAYLOAD_UNREADABLE` |
| `RT-D-17` | FAIL `before=H|2 calls=0` | **PASS** `before=F|0 ... after=H|3 calls=3` |
| `RT-L-10/11` | FAIL `outcomes=[(200,'A',1)]` | **PASS** `outcomes=[(200,'F',1)]` |
| `LIF-07` (x2) | FAIL `unknown_logged=False` | **PASS** `unknown_logged=True` (`logUnknownAcks`) |

### 2.2 Wave-2 changes that closed the remaining FAILs

- **Manual-retry gate (`RetryTestController`)**: the reset endpoint now
  requires the processing-retry scheduler, not merely the durable repository.
  On the default profile (delivery on, processing off) a repository-backed
  reset would flip the event to `NEW` and insert a `PROCESSING` row no
  scheduler consumes — stranding it permanently. `RT-D-13`/`LIF-15-default`
  now return **409** on the default profile as the scenarios expect (the
  durable 200 path stays evidenced by RT-D-11).
- **LIF-09 oracle redesign** (`run_stage_a.py`, scenario 13): the
  store-updater executor runs **virtual threads** — invisible to `jstack`
  and `jcmd Thread.print`; `jcmd Thread.dump_to_file -format=json` lists
  them. The oracle now accepts any lifecycle-store worker
  (`store-updater-*` or `ack-db-batcher-*`, the latter being the normal
  carrier of `PUBLISHED` writes since batching is the 2.0.0 default).
  **PASS** — 25/25.
- **RT-D-10 oracle** (`run_stage_b2.py`, scenario 11): the scenario forces
  DEAD on a just-handled event, so its eventId is still in the
  `IdempotentEventDispatcher` cache (ttl 10m) and the re-dispatch is a
  legitimate duplicate (`skipped`/`duplicate event`) — the event parks in
  `ACCEPTED`. The oracle now requires the reset (`N|4`) plus either the
  completed cycle (`H|4`) or the documented duplicate skip; the full cycle
  is covered by `run_rtd10_idemoff.py` (PASS: `N|4 -> H|4`, row cleared).
- **CFG-10/16/17 + APP-14** (`run_stage_e.py`): fixed inline — the
  custom-store instance starts with the retry domains switched off (fail-fast
  stays covered by APP-14-durable); 27/27.

## 3. Verdict

**PASS** — DEF-32/DEF-33 confirmed fixed by re-run (the A/B evidence in the
2026-12-09 run REPORT remains the root-cause proof), and every previously
failing scenario in this recheck scope is green under the redesigned oracles.

## 4. Artifacts

- `results/*.tsv` — 11 result files (106 verdicts).
- `logs/` — instance logs (`rtd-overrides.log` shows the `[store-updater-N]`
  thread column and `publish result queued for batched persistence` lines
  that motivated the LIF-09 oracle update).