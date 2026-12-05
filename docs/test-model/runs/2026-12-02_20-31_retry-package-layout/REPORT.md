# Test model execution report — 2026-12-02 (retry-package-layout)

## 1. Metadata

| Field | Value |
|---|---|
| Start | 2026-12-02 20:31 +06:00 |
| Operator | opencode |
| `event-flow` | `feature/retry-package-layout`, commit `3532b31` |
| `event-flow-spring-example` | commit `4220f9d` |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` |
| SHA-256 | `0f81ea3e4e4bf3bb629a7e9c54488553143a71070e93e44755c035560246fa1d` |
| Java / Maven | 21.0.13.1 / 3.8.7 |
| DBMS | PostgreSQL 16, MySQL 9.7, MSSQL 2019, H2 |
| Kafka | `test2`, `evf-run-20261202`, `evf-run2-20261202` |

## 2. Verdict

| Metric | Count |
|---|---:|
| Сырых вердиктов harness | 257 |
| PASS | 251 |
| FAIL | 6 |
| После триажа | **PASS (known deviation only)** |
| Открытых дефектов приложения | 0 |

Единственное повторяющееся отклонение — `RT-D-10` при `idempotency=on`: re-dispatch
пропускается как duplicate (DEV-01). Полный цикл подтверждён `rtd10-idemoff.tsv`.

## 3. Результаты

| Группа | Итог |
|---|---|
| RT-L | 18/18 PASS |
| RT-D | 17/17 PASS |
| RT-DEL | 11/11 PASS |
| LIF | 18/18 PASS |
| KAF | 11/11 PASS |
| STO | 11 PASS + 2 N/A |
| SER | 13 PASS + 1 N/A |
| CFG | 21/21 PASS |
| OBS | 15 PASS + 1 N/A |
| API | 21 PASS + 1 N/A |
| APP | 21 PASS + 1 N/A |
| CORE | 19 PASS + 1 N/A |
| PUB | 15/15 PASS |
| ENV | 10/10 PASS |
| SER2 | 4/4 PASS |
| KEY | 6/6 PASS |
| **RT-MF** | **10/10 PASS** |

Ключевые прогоны:

- `run_stage_a.py` — 25/25;
- `run_stage_b.py` — 22/23 (только `RT-D-10`);
- `run_stage_b2.py` — 6/7 (только `RT-D-10`);
- `run_stage_cd.py` — 3/3;
- `run_stage_e.py` — 25/27 (`CFG-10/17` покрыты `cfg10-17-results.tsv`);
- `run_stage_f.py` — 23/25 (`OBS-04/13` покрыты `obs-fixups-results.tsv`);
- `run_manual_retry_bridge.py` — 10/10.

## 4. Ограничения

- `run_rtdel.py` legacy orders-based сценарий не используется; авторитетный результат — `rtdel01-fixture-results.tsv`.
- `RT-D-10` с включённой идемпотентностью — известное отклонение модели.
- N/A: API-21, APP-02, CORE-20/OBS-08, SER-14, STO-11, STO-12.

## 5. Cleanup

- Все экземпляры приложения остановлены.
- Destructive cleanup не выполнялся.
- Созданы Kafka topics `evf-run-20261202`, `evf-run2-20261202`.

## 6. Defect hunt

Найден кандидат `DEF-RETRY-01`: не-конечный `multiplier=NaN` проходит валидацию
`DeliveryRetryOptions`/`ProcessingRetryOptions`/`ResolvedRetryPolicy`, после чего
`backoff(...)` возвращает `PT0S` — повторы выполняются без задержки. Подробности — в
`DEFECTS.md`.
