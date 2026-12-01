# Test-model harness

Reusable execution harness for the `docs/test-model` scenario suite
(retry, lifecycle, Kafka, store-dialect, serialization, config, observability,
API and application-component scenarios). Scripts are run-specific only
through their output paths — the run directory is parameterized.

## Usage

```bash
# 1. point the harness at a run directory (created up front)
export EVF_RUN=docs/test-model/runs/<YYYY-MM-DD_HH-mm>_<name>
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
| Config fail-fast | `run_cfg_failfast.py`, `run_cfg_fixups.py` |
| Manual retry flag bridge | `run_manual_retry_bridge.py` |
| Full stages (2026-11-29 run) | `run_stage_a.py`, `run_stage_b.py`, `run_stage_b2.py`, `run_stage_cd.py`, `run_stage_e.py`, `run_stage_f.py`, `run_obs_fixups.py` |

## Port map (defaults inside the scripts)

| Port | Purpose |
|---|---|
| 8080 | main instance (default / durable / fixtures stages) |
| 8081 / 8082 | isolated-Kafka instance (KAF, SER/STO) |
| 8085 / 8086 / 8087 | self-managed override instances (RT-L, RT-D, RT-DEL) |
| 8096 / 8097 | manual retry flag bridge (RT-MF-01..10) |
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
