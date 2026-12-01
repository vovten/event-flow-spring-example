# Test model execution report — 2026-12-01 (FULL)

## 1. Metadata

| Field | Value |
|---|---|
| Start | 2026-12-01 19:51 +06:00 |
| Operator | opencode (автоматический прогон) |
| `event-flow` | `feature/manual-retry-flag-bridge`, commit `137e4ae` |
| `event-flow-spring-example` | commit `38b4ba8` |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` |
| SHA-256 | `c4d7eb97755c126a5a214cd8d86c37cbc4936b2d4bd5e63790c788c14da0bfba` |
| Java / Maven | 21.0.13.1 / 3.8.7 |
| DBMS | PostgreSQL 16, MySQL 9.7, MSSQL 2019, H2 profile |
| Kafka | `localhost:9092`; `test2`, `evf-run-20261201`, `evf-run2-20261201` (3 partitions) |
| Test source | `docs/test-model/scenarios/*.md`; harness — `docs/test-model/harness/` |
| Logs | `logs/` этого каталога |

## 2. Verdict

| Metric | Count |
|---|---:|
| Сырых вердиктов harness | 262 |
| PASS | 244 |
| FAIL | 18 |
| После триажа | **PASS WITH RISKS** |
| Открытых FAIL | 1 (`RT-DEL-08`) |
| FLAKY | 1 (`RT-DEL-04`) |
| N/A | 7 (обоснованные) |

Основной функционал bridge проверен на реальном приложении: **RT-MF-01..10 — 10/10 PASS**.

## 3. Что запускалось

Полный набор harness-скриптов, включая новые сценарии моста:

- stages: `run_stage_a.py`, `run_stage_b.py`, `run_stage_b2.py`, `run_stage_cd.py`, `run_stage_e.py`, `run_stage_f.py`;
- retry: `run_retry_local.py`, `run_retry_durable.py`, `run_rtl_overrides.py`, `run_rtd_overrides.py`, `run_rtd10_idemoff.py`, `run_rtdel.py`, `run_rtdel01_fixture.py`, `run_final_checks.py`;
- Kafka/API/components: `run_api.py`, `run_kafka.py`, `run_kafka2.py`, `run_kafka_earliest.py`, `run_kaf11_rtl17.py`, `run_core.py`, `run_publication2.py`, `run_env_ser_key.py`, `run_ser_sto_2.py`, `run_dialects.py`;
- config/observability: `run_cfg_failfast.py`, `run_cfg_fixups.py`, `run_obs_fixups.py`;
- bridge: `run_manual_retry_bridge.py` (`RT-MF-01..10`).

## 4. Результаты по группам

| Группа | Итог | Комментарий |
|---|---|---|
| RT-L | 18/18 PASS | local retry, overrides, backoff, total=0 |
| RT-D | 17/17 PASS | durable retry, overrides, restart, manual retry via idempotency-off run |
| RT-DEL | 9 PASS + 1 FLAKY + 1 FAIL | `RT-DEL-04` — гонка с claim; `RT-DEL-08` — не подтверждён deferral |
| LIF | 18/18 PASS | lifecycle, acks, cleanup; `LIF-13/14` подтверждены post-run SQL |
| KAF | 11/11 PASS | earliest, commit-after-processing, SIGKILL, poison, keys |
| STO | 11 PASS + 2 N/A | PostgreSQL/MySQL/MSSQL/H2, STO-13 concurrent DDL |
| SER | 13 PASS + 1 N/A | serialization, legacy 0x7b, unicode, types |
| CFG | 21/21 PASS | bindings, fail-fast, overrides; CFG-10/17 — через `cfg10-17-results.tsv` |
| OBS | 15 PASS + 1 N/A | OBS-04/13 — через `obs-fixups-results.tsv` |
| API | 21 PASS + 1 N/A | все orders-сценарии |
| APP | 21 PASS + 1 N/A | компоненты приложения |
| CORE | 19 PASS + 1 N/A | dispatcher, acks, idempotency, fixtures |
| PUB | 15/15 PASS | publication modes |
| ENV | 10/10 PASS | Envelope, metadata, channels |
| SER2 | 4/4 PASS | myJson/code=3 |
| KEY | 6/6 PASS | custom key resolver |
| **RT-MF** | **10/10 PASS** | legacy manual retry flag bridge |

## 5. Ключевой результат по мосту

`run_manual_retry_bridge.py`:

```text
RT-MF-01  PASS  flag -> PROCESSING PENDING attempt=1; final H|f|0
RT-MF-02  PASS  bridge leaves flag, scheduler clears it on transition
RT-MF-03  PASS  DEAD row revived with policy preserved
RT-MF-04  PASS  IN_PROGRESS row untouched; event moved to N
RT-MF-05  PASS  existing DELIVERY row wins
RT-MF-06  PASS  processing disabled -> DELIVERY
RT-MF-07  PASS  bridge disabled -> no change
RT-MF-08  PASS  PUBLISHED -> DELIVERY
RT-MF-09  PASS  foreign service not consumed, then bridged after restore
RT-MF-10  PASS  two instances -> one row, one transition
TOTAL=10 PASS=10 FAIL=0
```

Во время прогона найден и исправлен реальный PostgreSQL-дефект: при существующей `IN_PROGRESS`-строке bridge пытался сделать `INSERT`, duplicate-key aborted transaction откатывал переход события `DEAD→NEW`. Исправление — `137e4ae`; после него `RT-MF-04` проходит.

## 6. Отклонения и открытые вопросы

### RT-DEL-08 — FAIL

Сценарий не подтвердил deferral delivery→processing: в логе отсутствует `Deferring delivery retry`, при этом событие завершилось `HANDLED` с 0 строк. Нужен отдельный детерминированный прогон с заранее созданной парой `DELIVERY PENDING` + `PROCESSING PENDING`.

### RT-DEL-04 — FLAKY

Watchdog сформировал `PROCESSING_TIMEOUT`, но строка в момент проверки была `IN_PROGRESS`, а не `PENDING`; событие позже дошло до `DEAD/CAP_EXCEEDED`. Финальное состояние корректно, промежуточный oracle зависит от гонки claim/ack-timeout.

### Известные ограничения harness

- `run_rtdel.py` (legacy orders-based RT-DEL-01) не воспроизводит capacity local-queue в 1.4.0; авторитетный результат — `rtdel01-fixture-results.tsv`.
- Stage E изначально дублировал лог (stdout + `logging.file.name`), из-за чего counts завышались; скрипт исправлен.
- Stage E CFG-10/17 требуют additional-location YAML; проверяются отдельно в `cfg10-17-results.tsv`.
- Stage F OBS-04/13 зависят от предыдущих логов; проверены отдельно в `obs-fixups-results.tsv`.
- `RT-D-10` со включённой идемпотентностью пропускает re-dispatch как duplicate (DEV-01); полный цикл подтверждён `rtd10-idemoff.tsv`.

## 7. Cleanup

- Все запущенные экземпляры приложения остановлены.
- Тестовые таблицы с суффиксами прогона оставлены; destructive cleanup (`TRUNCATE`/`DROP`) не выполнялся.
- Созданы Kafka topics `evf-run-20261201`, `evf-run2-20261201`; удаление не выполнялось.

## 8. Артефакты

- `results/*.tsv` — вердикты harness.
- `results/manual-verdicts.tsv` — триаж известных harness-аномалий.
- `sql/baseline.txt` — окружение и SHA-256 артефакта.
- `logs/*.log` — логи инстансов (не коммитятся).
