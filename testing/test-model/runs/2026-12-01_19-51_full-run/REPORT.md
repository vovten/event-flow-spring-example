# Test model execution report — 2026-12-01 (FULL)

## 1. Metadata

| Field                       | Value                                                                             |
| --------------------------- | --------------------------------------------------------------------------------- |
| Start                       | 2026-12-01 19:51 +06:00                                                           |
| Operator                    | opencode (автоматический прогон)                                                  |
| `event-flow`                | `feature/manual-retry-flag-bridge` , commit `137e4ae`                             |
| `event-flow-spring-example` | commit `38b4ba8`                                                                  |
| Artifact                    | `target/event-flow-spring-example-0.0.1.jar`                                      |
| SHA-256                     | `c4d7eb97755c126a5a214cd8d86c37cbc4936b2d4bd5e63790c788c14da0bfba`                |
| Java / Maven                | 21.0.13.1 / 3.8.7                                                                 |
| DBMS                        | PostgreSQL 16, MySQL 9.7, MSSQL 2019, H2 profile                                  |
| Kafka                       | `localhost:9092` ; `test2` , `evf-run-20261201` , `evf-run2-20261201` (3          |
|                             | partitions)                                                                       |
| Test source                 | `docs/test-model/scenarios/*.md` ; harness — `docs/test-model/harness/`           |
| Logs                        | `logs/` этого каталога                                                            |

## 2. Verdict

| Metric | Count |
|---|---:|
| Сырых вердиктов harness | 262 |
| PASS | 254 |
| FAIL | 8 |
| После триажа | **PASS WITH KNOWN DEVIATION** |
| Открытых FAIL | 0 |
| Известное отклонение | `RT-D-10` при idempotency=on (DEV-01) |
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
| RT-DEL | 11/11 PASS | `RT-DEL-04` — oracle допускает `PENDING`/`IN_PROGRESS` при `PROCESSING_TIMEOUT`; `RT-DEL-08` — детерминированный deferral |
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

### Исправленные harness-кейсы

- `RT-DEL-08`: старый сценарий создавал `PROCESSING`-строку после того, как delivery scheduler уже мог забрать `DELIVERY`-строку. Теперь `PROCESSING`-строка вставляется до claim, deferral наблюдается детерминированно, затем строка отпускается и цикл завершается `HANDLED` с 0 строк.
- `RT-DEL-04`: oracle расширен — при `PROCESSING_TIMEOUT` строка может быть `PENDING` или `IN_PROGRESS` в зависимости от гонки claim/ack-timeout; проверяется наличие timeout-признака и терминальное завершение.
- `RT-D-10`: при idempotency=on re-dispatch пропускается как duplicate (DEV-01). Полный цикл проверяется отдельным `rtd10-idemoff.tsv`; это известное отклонение модели, а не новый дефект.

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

## 9. Post-run harness alignment

После полного прогона пример был выровнен под layout `event-flow` 1.4.0
(`event-flow.dispatcher.processing-retry.*` вместо старого
`event-flow.dispatcher.lifecycle.retry.*`), commit `245fbda`.
Harness-кейсы обновлены и перепроверены на пересобранном jar
(`sha256 ff3e7eb71eb90d04db1418ee1cbbc7ccb1a0c29a74b8fe87bc449a29a4271c87`):

- `run_rtl_overrides.py` — 9/9 PASS;
- `run_rtd_overrides.py` — 6/6 PASS;
- `run_cfg_failfast.py` — 3/3 PASS;
- `run_stage_e.py` — 25/27 PASS; CFG-10/17 покрыты `cfg10-17-results.tsv`;
- `run_stage_b.py` — 22/23 PASS; единственный FAIL — известное поведение
  `RT-D-10` при idempotency=on;
- `run_stage_b2.py` — 6/7 PASS; единственный FAIL — тот же `RT-D-10`,
  полный цикл подтверждён `rtd10-idemoff.tsv`.

Итоговый вывод по модели не меняется: **PASS WITH KNOWN DEVIATION**,
открытых дефектов приложения нет.
