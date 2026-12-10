# Barrier recheck — 2026-12-10 00:05 (after ack-drain fix `ce4aeca`)

## 1. Purpose

Re-run of the scenarios affected by the ack-db-batching status regression
(DEF-32/DEF-33 from the 2026-12-09 full run, `REPORT.md` in
`2026-12-09_22-10_full-run-outbox-core/`) after the library fix
`ce4aeca` — `fix(lifecycle): drain pending ack writes before a synchronous
failure` (`AckWriteBatcher.drain(UUID)` barrier + `logUnknownAcks` on the
batch flush path; tests `AckHandlerBatchingTest`, `AckWriteBatcherTest`).

Artifact: `target/event-flow-spring-example-0.0.1.jar` rebuilt 2026-12-10
00:08 against `event-flow` `feature/transaction-outbox-core` @ `ce4aeca`
(installed 00:07).

## 2. Results

34 verdicts: **31 PASS / 3 FAIL**. Files: `stage-b2`, `rtd-overrides`,
`rtl-overrides`, `rtd09-d13`, `rtd10-idemoff`, `rtdel01-fixture`, `cfg10-17`,
`obs-fixups`.

### Regression cluster — all green again (batching ON by default)

| ID | Before (2026-12-09) | Now |
|---|---|---|
| `RT-D-09` (P0) | FAIL `before='H|2' final='H'` | **PASS** `before='F|0' final='D' row='2|DEAD|PAYLOAD_UNREADABLE'` |
| `RT-D-08` | FAIL `failed_state=H|2` | **PASS** `failed_state=F|0 row='1|PENDING|HANDLER_FAILED|default'` |
| `RT-D-11` | FAIL `first=H|2` | **PASS** `first=D|0 ... second=D|0 PAYLOAD_UNREADABLE` |
| `RT-D-17` | FAIL `before=H|2 calls=0` | **PASS** `before=F|0 ... after=H|3 calls=3` |
| `RT-L-10/11` | FAIL `outcomes=[(200,'A',1)]` | **PASS** `outcomes=[(200,'F',1)]` |
| `LIF-07` (x2) | FAIL `unknown_logged=False` | **PASS** `unknown_logged=True` (`logUnknownAcks` on batch flush) |

### Remaining FAILs — known, unchanged triage

| ID | Triage |
|---|---|
| `RT-D-13`, `LIF-15-default` | Known drift: manual retry returns 200 on the durable-default profile by design (409 only with delivery retries disabled). |
| `RT-D-10` | Known `idempotency=on` deviation; `run_rtd10_idemoff.py` PASS as supplementary evidence. |

Fixup supersessions re-verified green: `CFG-10/17`, `OBS-04/11/13`,
`RT-DEL-01A/B` (fixture version).

## 3. Verdict

**PASS** — the `ce4aeca` drain barrier restores the FAILED-status oracle with
ack-db-batching enabled; DEF-32/DEF-33 confirmed fixed by re-run (the A/B
evidence in the 2026-12-09 run REPORT remains the root-cause proof).

## 4. Artifacts

- `results/*.tsv` — 8 result files.
- `logs/` — instance logs (`rtd-overrides.log` shows the `[store-updater-N]`
  thread column and `publish result queued for batched persistence` lines
  that motivated the LIF-09 oracle update in `run_stage_a.py`).