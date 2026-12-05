# Test model run — 2026-12-05 (event-flow 2.0.0 / outbox + full model)

## 1. Metadata

| Field | Value |
|---|---|
| Date | 2026-12-05, 16:33–16:55 |
| Operator | opencode (automated harness) |
| `event-flow` branch / commit | `feat/outbox-reliable-delivery-p0` / `cc6fc77` |
| `event-flow-spring-example` branch / commit | `main` / `4220f9d` (working tree has test-model changes) |
| Artifact | `event-flow-spring-example-0.0.1.jar`, sha256 `e6d53251330d0594…` |
| Library | `event-flow-core/spring` 2.0.0 (local `~/.m2`) |
| Java / Maven | OpenJDK 21.0.13.1 / Maven 3.x |
| DBMS | PostgreSQL (`my-postgres`, DB `eventflow`) |
| Kafka | `localhost:9092`, topic `test2` |
| Profiles | `default`, `durable,fixtures`, `h2`, isolated-override instances |

## 2. Scope and execution order

All executable stages of the model were run against 2.0.0:

```bash
export EVF_RUN=docs/test-model/runs/2026-12-05_outbox
# external default instance on :8080 (stage A only), then:
python3 docs/test-model/harness/run_stage_a.py
python3 docs/test-model/harness/run_stage_b2.py
python3 docs/test-model/harness/run_stage_cd.py
python3 docs/test-model/harness/run_stage_e.py
python3 docs/test-model/harness/run_cfg_fixups.py
python3 docs/test-model/harness/run_stage_f.py
python3 docs/test-model/harness/run_obs_fixups.py
python3 docs/test-model/harness/run_manual_retry_bridge.py
python3 docs/test-model/harness/run_outbox.py
```

Stage A was started with
`--logging.level.io.github.vovten.eventflow.lifecycle.EventLifecycleDispatcher=DEBUG`
(required for the LIF-01/LIF-02 ack oracles).

## 3. Results by stage

| Stage | File | Verdict |
|---|---|---|
| A (default) | `results/stage-a-results.tsv` | **25/25 PASS** |
| B2 (durable+fixtures) | `results/stage-b2-results.tsv` | 6/7 PASS — RT-D-10 known deviation DEV-01 |
| CD (pool=1, Kafka restart) | `results/stage-cd-results.tsv` | **3/3 PASS** |
| E (config fail-fast, store) | `results/stage-e-results.tsv` | 25/27 → **27/27 effective** with `cfg10-17-results.tsv` |
| F (observability, store) | `results/stage-f-results.tsv` | 23/25 → **26/26 effective** with `obs-fixups-results.tsv` |
| RT-MF (manual retry flag bridge) | `results/manual-retry-bridge-results.tsv` | **10/10 PASS** |
| OUT (transactional outbox) | `results/outbox.tsv` | **7/7 PASS**, OUT-08 N/A |

Effective total: **99 verdicts PASS**, 1 known deviation (RT-D-10), 1 N/A (OUT-08).

## 4. Deviations and model notes

### DEV-01 — RT-D-10 (manual retry from DEAD, idempotency ON)

Observed `final=A|8`, retry row `PROCESSING|11|DEAD|CAP_EXCEEDED`, no PENDING row.
Root cause: `dispatcher.idempotent.enabled=true` keeps the successful result of the
original delivery in its Caffeine cache. The manual retry re-publishes the same
`eventId`, the re-dispatch is skipped as a duplicate, and — by contract
(`Skipping lifecycle ack for duplicate event`) — no SuccessAck is published, so the
event never transitions to HANDLED and the durable processing budget expires.

This is the already-documented **DEV-01** (`runs/latest/REPORT.md` §4): the full
manual-retry cycle reproduces with idempotency off (`latest/results/rtd10-idemoff.tsv`,
intermediate `N|5` + PENDING → HANDLED). It predates the outbox (mechanism is the
idempotent dispatcher, unchanged from 1.4.0), so it is **not an outbox regression**.
The harness oracle `H|4` only holds with idempotency disabled.

### Harness defects superseded by fixup scripts (same as the reference run)

- **CFG-10**: `run_stage_e.py` passes a non-existent property
  (`--event-flow.publisher.serializer=missing`). `run_cfg_fixups.py` uses the
  transport YAML (`/tmp/evf-cfg10.yaml`) → context fails with "missing". PASS.
- **CFG-17**: an empty `--event-flow.dispatcher.listener-packages=` is rebound to
  the default; the fixup uses `com.custom` (exists, no listeners) → starts + health
  UP. PASS.
- **OBS-04 / OBS-13**: `run_stage_f.py` reads a log from a previous/foreign
  instance; `run_obs_fixups.py` runs a clean instance and attributes all 16 ERROR
  lines to intentional dead-letter scenarios (OBS-04) and observes 0 DEBUG /
  3 INFO transitions at INFO level (OBS-13). PASS.

### Stage A model drift fixed in the harness (2.0.0)

Five stage-A checks were tied to 1.4.0 logging and needed adjustment — behaviour
was correct (`status=H|0`, `calls=3`); only the oracles were stale:

- LIF-01/LIF-02: `AcceptedAck`/`SuccessAck` lines are DEBUG in 2.0.0 → the stage
  instance must enable the dispatcher logger at DEBUG (documented in the script).
- LIF-09: the store-updater thread logs only at DEBUG → oracle switched to
  `jcmd <pid> Thread.print` (JVM filtering via `/proc/<pid>/comm`).
- APP-10: the check needs all five event types produced in-stage; added
  `internal`, `broadcast`, `envelope-domain`, `domain` requests and a 60 s window
  (Kafka consumer-group rebalance after a restart can delay consumption ~30 s).
- APP-11: subscriber log line is asynchronous → added a polling wait.

These changes are in `harness/run_stage_a.py` and documented in `harness/README.md`.

## 5. Outbox evidence (OUT)

| ID | Verdict | Essence |
|---|---|---|
| OUT-01 | PASS | business row + `event_store` row committed together; dispatch after commit |
| OUT-02 | PASS | rollback leaves neither row |
| OUT-03 | PASS | `kill -9` in the post-commit window → committed `NEW`; watchdog recovers to HANDLED |
| OUT-04 | PASS | fresh `NEW` is not prematurely recovered (`new-event-timeout` boundary) |
| OUT-05 | PASS | non-transactional publish delegates to the legacy chain |
| OUT-06 | PASS | outbox vs legacy differential (crash window loses the legacy event) |
| OUT-07 | PASS | duplicate eventId in one TX: one row, listener once, HTTP 200 |
| OUT-08 | N/A | step 5 (upsert/last-write-wins) not merged into this build |

## 6. Cleanup and state

All application instances were stopped; ports 8080–8099 are free. Per-run
PostgreSQL tables (`event_store_sb2_*`, `event_store_cfg*`, `evf_out_*`, …) remain
in the `eventflow` database as run evidence.
