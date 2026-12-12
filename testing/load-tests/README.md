# load-tests — k6 load tests for the example app

Load/performance tests for `event-flow-spring-example`, executed with [k6](https://k6.io)
via Docker against a locally started instance of the app (PostgreSQL + Kafka
required — same infrastructure as `testing/test-model/`, see its
`03-environment.md`).

> Moved from `load/` to `testing/load-tests/` in 2026-12. Historical run
> reports under `results/` may reference the old paths; they are snapshots.

## Layout

| Path | What it is |
|---|---|
| `k6/*.js` | test scripts: `smoke.js`, `smoke-external.js` (constant-rate smoke, internal/external paths), `step.js`, `step-external.js`, `step-managed-kafka.js` (step/ramp load), `baseline.js` (baseline measurement), `backpressure.js` (arrival rate above handler throughput; targets the backpressure instance on port **8083**), `lib.js` (shared helpers) |
| `scripts/*.sh` | runner tooling (all read `/tmp/ef-load-env`, written by `start-app-load.sh`) |
| `config/*.yaml` | load profiles: `application-load-internal.yaml`, `application-load-kafka.yaml` (passed via `--spring.config.additional-location`) |
| `results/<run-id>/` | per-run artifacts (git-ignored; a few early runs were force-added and remain tracked) |

## Typical flow

```bash
mvn clean package -DskipTests                       # the app jar is required
testing/load-tests/scripts/start-app-load.sh [run-id]   # start app under load config,
                                                       # isolated tables event_store_load_<run>/event_retry_load_<run>
testing/load-tests/scripts/run-k6.sh smoke.js       # run a k6 script (docker, mounts k6/,
                                                       # summary exported to the run dir)
testing/load-tests/scripts/collect-metrics.sh       # actuator metrics snapshot
testing/load-tests/scripts/sample-metrics.sh        # time-series sampling (metrics-samples.csv)
testing/load-tests/scripts/check-internal.sh        # DB status distribution for the run
testing/load-tests/scripts/cleanup.sh               # stop the app; tables are KEPT for
                                                       # analysis — dropping them is
                                                       # destructive and needs confirmation
```

## Environment variables (run-k6.sh)

| Var | Default | Meaning |
|---|---|---|
| `BASE_URL` | `http://localhost:8080` | target instance (`backpressure.js` defaults to `:8083`) |
| `RATE` | `50` | constant arrival rate (VUs/rps depending on the script) |
| `DURATION` | `2m` | test duration |

## Relation to the test model

Load shapes above handler throughput are the performance-side counterpart of
the dispatcher-backpressure scenarios (`BP-*`, `BP-KAF-*`) in
`testing/test-model/` — see `testing/test-model/04-traceability.md`. The
test model verifies the *semantics*; this directory measures *behavior under
load*.