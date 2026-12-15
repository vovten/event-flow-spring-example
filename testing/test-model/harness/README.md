# Test-model harness

Reusable execution harness for the `testing/test-model` scenario suite
(retry, lifecycle, Kafka, store-dialect, serialization, config, observability,
API and application-component scenarios). Scripts are run-specific only
through their output paths — the run directory is parameterized.

## Usage

```bash
# 1. point the harness at a run directory (created up front)
export EVF_RUN=testing/test-model/runs/<YYYY-MM-DD_HH-mm>_<name>
mkdir -p "$EVF_RUN/logs" "$EVF_RUN/results" "$EVF_RUN/sql"

# 2. recreate /tmp fixtures (see etc/README.md)
cp harness/etc/evf-*.yaml /tmp/
cp harness/etc/evf_pub /tmp/evf_pub
cp harness/etc/evf_topic /tmp/evf_topic
cp harness/etc/evf_rerun2_topic /tmp/evf_rerun2_topic
cp harness/etc/evf_rerun2_ts /tmp/evf_rerun2_ts

# 3. build + start the app, then run the stage scripts in order
mvn clean package -DskipTests
python3 harness/run_stage_a.py   # default profile: smoke, API, LIF-01/02/11, APP
python3 harness/run_stage_b2.py  # durable+fixtures: LIF, RT-D, RT-DEL
python3 harness/run_stage_cd.py  # LIF-10 pool=1, KAF-02/04
python3 harness/run_stage_e.py   # CFG series, APP-14, STO-13
python3 harness/run_stage_f.py   # OBS series, STO-08/10
python3 harness/run_manual_retry_bridge.py  # RT-MF-01..10 (1.4.0 bridge, isolated tables)
python3 harness/run_outbox.py               # OUT-01..07 (outbox 2.0.0, kill -9 crash window)
python3 harness/run_dispatcher_backpressure.py  # BP-01..09 (dispatcher backpressure, local-queue)
python3 harness/run_kafka_backpressure.py       # BP-KAF-01..03 (Kafka pause/resume + REJECT)
```

Each script writes verdicts to `$EVF_RUN/results/*.tsv` and application logs
to `$EVF_RUN/logs/`.

## Script inventory

| Group | Scripts |
|---|---|
| API + orders | `run_api.py` |
| Local retry | `run_retry_local.py`, `run_rtl_overrides.py` |
| Durable retry | `run_retry_durable.py`, `run_rtd_overrides.py`, `run_rtd10_idemoff.py` |
| Delivery retry | `run_rtdel.py`, `run_rtdel01_fixture.py` |
| Fixtures core / publication / envelope / keys | `run_core.py`, `run_publication2.py`, `run_env_ser_key.py` |
| Kafka | `run_kafka.py`, `run_kafka2.py`, `run_kafka_earliest.py`, `run_kaf11_rtl17.py` |
| Serialization + store | `run_ser_sto_2.py`, `run_dialects.py`, `run_final_checks.py` |
| Config fail-fast | `run_cfg_failfast.py` |
| Structured-logging config | `run_log_levels.py` (LOG-01..04); fail-fast LOG-05/06 live in `run_cfg_failfast.py` |
| Manual retry flag bridge | `run_manual_retry_bridge.py` |
| Transactional outbox | `run_outbox.py` |
| Dispatcher backpressure | `run_dispatcher_backpressure.py` |
| Kafka backpressure | `run_kafka_backpressure.py` |
| Full stages (2026-11-29 run) | `run_stage_a.py`, `run_stage_b.py`, `run_stage_b2.py`, `run_stage_cd.py`, `run_stage_e.py`, `run_stage_f.py` |
| Run tooling | `owners.py` (single-owner manifest), `validate_results.py`, `run_evidence_map.py` |

Retired: `run_obs_fixups.py` (folded into `run_stage_f.py`) and
`run_cfg_fixups.py` (folded into `run_stage_e.py`). Their bodies had been
duplicating or fabricating verdicts for IDs already owned elsewhere; copies now
live under `harness/.retired/` and `owners.RETIRED` fails the static check if
they reappear next to the live scripts.

## Verdict rules

`validate_results.py --run <run-dir>` enforces four rules:

1. one emitting script per scenario ID (`owners.emit_map()`, derived from a
   static scan — a hand-maintained map rots);
2. no duplicate verdict rows for one ID across `results/*.tsv`;
3. every FAIL carries a row in `results/FAIL-TRIAGE.tsv`
   (`DEFECT | HARNESS | SCENARIO`), so "red" is never silently carried into a
   report: `DEFECT` is a real product bug, `HARNESS`/`SCENARIO` means the
   verdict itself is wrong and must be fixed and re-run;
4. `*.support.tsv` files are corroboration, not verdicts — excluded from the
   pass count and coverage, but a supporting row that *disagrees* with the
   owning verdict is reported.


## Port map (defaults inside the scripts)

| Port | Purpose |
|---|---|
| 8080 | main instance (default / durable / fixtures stages) |
| 8081 / 8082 | isolated-Kafka instance (KAF, SER/STO) |
| 8085 / 8086 / 8087 | self-managed override instances (RT-L, RT-D, RT-DEL) |
| 8083 | dispatcher backpressure (BP-01..09) |
| 8084 | Kafka backpressure (BP-KAF-01..03) |
| 8096 / 8097 | manual retry flag bridge (RT-MF-01..10) |
| 8098 / 8099 | transactional outbox (OUT-01..07; 8099 = legacy wrapper) |
| 8088 | dialect instances (MySQL/MSSQL/H2) |
| 8090–8095 | CFG fail-fast / listener-less / concurrent-DDL instances |

## Known harness lessons (2026-11-29 run)

- `kcat -p all` is unreliable — read Kafka partitions explicitly (0/1/2).
- `setsid java … &` forks: capture the real java pid via `pgrep -f '<unique-arg>'`.
- `/api/fixture/*` requires the `fixtures` profile; `dispatcher.enabled=false`
  is incompatible with it (FixtureController needs the EventDispatcher bean).
- The `fixtures` profile disables processing retries — add
  `--event-flow.publisher.lifecycle.retry.processing.enabled=true` for durable
  scenarios that run under it.
- `urllib.request.urlopen(url)` without `data` sends GET, not POST.
- Start-up waits must poll `/actuator/health` after the "Started" log line.
- The outbox crash window uses `OutboxFixtureController`'s post-commit delay:
  commit callbacks run in registration order, so the delay (registered before
  `publish`) blocks the outbox dispatch (registered during `publish`). Kill `-9`
  during the delay and restart with `new-event-timeout=3s`.
- `kill -9` needs the real java pid: `subprocess.Popen(..., start_new_session=True)`
  exposes it as `proc.pid`; `os.kill(proc.pid, SIGKILL)`.
- The `fixtures` profile freezes nothing: its `retry.interval=1s` also drives the
  watchdog. Do not set `retry.interval=1h` to observe `PUBLISH_TIMEOUT` — it
  freezes the watchdog too; use the watchdog log line plus the retry row.
- Outbox property: `event-flow.publisher.outbox-enabled` (not `outbox.enabled`).
- `run_dispatcher_backpressure.py` inspects the fat-jar before the run and prints
  `library capabilities: transportWiring=... overloadPolicy=...`. A stale 2.0.0
  can contain `DispatchOrigin` in core while the Spring wiring still dispatches
  `INTERNAL` (no backpressure, queue never fills); BP-01/BP-02/BP-06..09 are then
  recorded as `BLOCKED`. Rebuild `event-flow` (commits `e698bea`+`19bfbf2`).
- Stage A needs the external default instance to log lifecycle acks at DEBUG:
  `--logging.level.io.github.vovten.eventflow.lifecycle.EventLifecycleDispatcher=DEBUG`
  (LIF-01/LIF-02). The store-updater thread logs only at DEBUG too — use
  `jcmd <pid> Thread.print` as the oracle instead of the log text.
- The External event listener is reached through Kafka; after a restarted
  instance a consumer-group rebalance can delay consumption by ~30 s, so waits
  for `ExternalOrderCreatedEvent` log lines need a ≥60 s window.

## Known harness lessons (2026-12-12 run)

- **Oracles must accept every legitimate log shape.** `OBS-01` grepped for
  `accepted on delivery attempt` / `handled on PROCESSING attempt`; with the
  `AckWriteBatcher` enabled the ack path logs `acceptance queued for batched`
  / `success queued for batched` instead, so the oracle went red while every
  transition was logged. Match the transition *kind* against a set of accepted
  wordings, not one phrase.
- **Resolve the run's own tables from its logs.** `STO-10` read
  `event_store_rtd09_* limit 1` without `ORDER BY` and inspected a leftover
  table from an earlier run, reporting FAIL while RT-D-09 was green. The DB
  keeps tables from every run, so `table_from_log(<stage>.log, prefix)` (the
  instance logs `Creating JdbcEventStore: table=...`) is the only safe source.
- **The retry reason lives in the retry table, not in `event_store`.**
  `event_store.error_details` holds the raw exception
  (`EventSerializationException: Error converting json to object`);
  `event_retry_*.reason` holds `PAYLOAD_UNREADABLE`. Join on `event_id` before
  asserting on the reason.
- **A corroborating run is not a verdict.** `run_rtd10_idemoff.py` repeats
  RT-D-10 with idempotency off; it now writes `rtd10-idemoff.support.tsv` so
  the ID keeps a single owner (`run_stage_b2.py`).
- **A 404 from an actuator endpoint is not evidence about the library.**
  `OBS-08` had been N/A since the first run because `/actuator/metrics`
  answered 404. The library was fine: Spring Boot exposes only `health` unless
  `management.endpoints.web.exposure.include` says otherwise, and the example
  never set it. Worse, a Micrometer counter is created on its **first
  increment**, so even a correctly exposed endpoint shows nothing until a
  publish actually fails. Before reporting N/A for a missing metric, expose
  the endpoint and *cause* the event. The scenario is now a real check
  (`eventflow.publish.failures`: exists, counts exactly once per failure,
  bounded tag keys/values, no second meter on repetition).

## Known harness lessons (2026-12-12 re-verification)

- **System.out output is not in the logback file.** The orchestrator starts
  instances with stdout → `instance-<name>.console`; the example's subscriber
  fallback logs via `System.out.println`, so `run_stage_a.py`'s APP-11 oracle
  must count both the log file and the console (fixed — it reports the source).
- **A pre-aged seed is deletable at once.** With `cleanup.interval=1s`, a
  `seed-aged` event (age > maxAge) can be deleted between the seed response and
  the retry-row insert, orphaning the row (LIF-14 false-FAIL; the orphan then
  poisons OBS-04's error audit, STO-08's orphan count, and RT-D-16's
  derivation). Seed fresh → attach rows → age via SQL (`updated_at` is the age
  column); never let cleanup run between seed and attach.
- **An intermediate status snapshot is not guaranteed observable.** RT-D-10's
  `N|4` capture races the duplicate-skip park (ACCEPTED): assert the invariant
  ("left DEAD, retry_count preserved"), accept any post-reset observation.
- **Derived verdicts create orchestration-order dependencies.** OBS-14 reads
  `core-results.tsv` (phase 8) but `run_stage_f.py` ran in phase 6 →
  `CORE-19=missing`. Run `run_core.py` before stage_f, or re-run stage_f last.
- **`setsid … &`: `$!` is the setsid parent, not the worker.** Launch
  long-running re-verifications as `setsid nohup bash -c 'cmd; echo rc=$? >
  exit-file'` and find the real pid with `pgrep -f '<script>'`; use
  `python3 -u` so verdicts stream to the log while the run is in flight.
