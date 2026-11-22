# Defect hunt: новый функционал event-flow 1.3.1

**Дата:** 2026-11-16, 15:50–15:56 (UTC+06)
**Библиотека:** `event-flow` 1.3.1 (`bugfix/fix-defects` + фиксы DEF-01/02/04/05/06)
**Приложение:** `event-flow-spring-example` 0.0.1
**Профили:** `default`, `durable`
**Метод:** exploratory/E2E-проверки сверх тестовой модели, инъекция ack'ов через Kafka, SQL-фикстуры, конфигурационные отрицательные проверки, `jcmd GC.class_histogram`.

---

## 0. Статус исправлений

| ID | Статус | Коммит |
|---|---|---|
| HUNT-01 | FIXED | `8c703ac` (library); controller 409 — в рабочем дереве example-app |
| HUNT-02 | FIXED | `9838a5b` |
| HUNT-03 | FIXED | `9838a5b` |
| HUNT-04 | FIXED | `8c703ac` |
| HUNT-05 | FIXED | `7b49328` |
| HUNT-06 | FIXED | `d9c2c15` |
| HUNT-07 | FIXED | `ee60492` |
| HUNT-08 | FIXED | `c87d41a` |
| HUNT-09 | CLOSED (ACCEPTED RISK) | вариант A: blank metadata разрешён, контракт задокументирован |

Проверки после фиксов: `event-flow` — core 923 + spring 192; example-app —
`RetryDemoFailureTrackerTest`; E2E-подтверждения в `results/`.

---

## 1. Найденные дефекты

### HUNT-01 (P1). Manual retry для unknown event возвращает 200

| Поле | Значение |
|---|---|
| Сценарий | `POST /api/retry-tests/{unknown}/retry` в `durable` |
| Ожидание | `409 Manual retry failed: ...` (APP-18) |
| Факт | HTTP 200, `{"message":"Event scheduled for manual retry"}`; событие и retry-строка отсутствуют |
| Причина | `JdbcLifecycleRepository.markForRetry` возвращает `void`; при `transitionStatus(...) == false` просто выходит, контроллер не может отличить unknown event |
| Влияние | Клиент получает ложный успех; оператор думает, что retry запланирован |
| Рекомендация | Добавить `boolean tryMarkForRetry(...)` (по аналогии с `tryOnHandled`) и вернуть 409, если переход не применён |
| Доказательство | `results/unknown-manual-retry.json` |

---

### HUNT-02 (P2). Unknown `AcceptedAck`/`NoHandlerAck`/`FailureAck` логируются как обработанные

| Поле | Значение |
|---|---|
| Сценарий | Инъекция ack'ов с несуществующим `originalEventId` в `test2` |
| Ожидание | INFO/DEBUG «unknown event», без ложных переходов |
| Факт | `AcceptedAck` → `accepted on delivery attempt 1`; `NoHandlerAck` → `dead-lettered: no handler resolved`; `FailureAck` → `dead-lettered after 1 processing attempt(s)` |
| SQL-факт | `Rejected status transition ... current status is not in [...]`; строки в `event_store` нет |
| Причина | `AckHandler` логирует результат для `AcceptedAck`/`NoHandlerAck`/`FailureAck` безусловно; `LifecycleRepository` методы возвращают `void` |
| Влияние | Ложные «успешные» записи в логах, вводят в заблуждение при инцидентах; метрики/алерты по логам могут врать |
| Рекомендация | Распространить `try*`-подход DEF-04 на `onAccepted`/`onNoHandler`/`onProcessingFailed` |
| Доказательство | `results/unknown-acks.txt` |

---

### HUNT-03 (P3). Дубликат `SuccessAck` для HANDLED-события логируется как «unknown event»

| Поле | Значение |
|---|---|
| Сценарий | Событие уже `HANDLED`, повторно отправлен `SuccessAck(attempt=1)` |
| Ожидание | «late/stale/terminal ack ignored» |
| Факт | `INFO Ignoring ack for unknown event: <id>` |
| Причина | `tryOnHandled` возвращает `false` и для отсутствующего события, и для терминального статуса; `AckHandler` использует одну формулировку |
| Влияние | P3: неверная диагностика (событие известно, но уже терминально) |
| Рекомендация | Различать `unknown` и `no applicable transition`; логировать `late/terminal ack ignored` |
| Доказательство | `results/duplicate-ack.txt` |

---

### HUNT-04 (P2). Manual retry не идемпотентен при конкурентных вызовах

| Поле | Значение |
|---|---|
| Сценарий | 10 параллельных `POST /retry` для одного `FAILED` события |
| Факт | все 10 → HTTP 200; `retry_count` 0 → 10; retry-строка одна (`attempt=1 PENDING`) |
| Ожидание | идемпотентность или 409/409 на повторный вызов из `NEW` |
| Влияние | инфляция `retry_count`, искажение метрик/cleanup; возможны лишние пробуждения scheduler |
| Причина | `markForRetry` разрешает переход `NEW → NEW` (`MANUAL_RETRY_SOURCES` — все статусы) и каждый раз инкрементирует `retry_count` |
| Рекомендация | разрешать manual retry только из терминальных/`FAILED` статусов или добавить optimistic-lock/condition; повторный вызов из `NEW` — 409 |
| Доказательство | `results/parallel-manual.txt`, `results/manual-failed-twice.txt` |

---

### HUNT-05 (P2). Cleanup: отсутствует валидация `max-age` и `dead-letter-max-age`

| Поле | Значение |
|---|---|
| Сценарий A | `cleanup.enabled=true`, `max-age=0s` |
| Факт A | приложение стартует; `HANDLED` (1h) удалён в первом же цикле, остался только `FAILED` |
| Сценарий B | `max-age=24h`, `dead-letter-max-age=1h` |
| Факт B | приложение стартует без ошибки, хотя контракт `EventFlowProperties` требует `deadLetterMaxAge > maxAge` |
| Влияние | риск случайного удаления терминальных событий; нарушение контракта retention |
| Рекомендация | fail-fast: `maxAge > 0`, `deadLetterMaxAge > maxAge`, `interval > 0` при `cleanup.enabled=true` |
| Доказательство | `results/cleanup-zero.txt`, `results/cleanup-invalid.txt` |

---

### HUNT-06 (P2). `max-delay < initial-delay` принимается без fail-fast

| Поле | Значение |
|---|---|
| Сценарий | `initial-delay=5s`, `max-delay=1s` |
| Факт | приложение стартует; backoff молча клампится к `max-delay` |
| Ожидание | fail-fast (CFG-05) |
| Влияние | конфигурация не соответствует заявленной; задержки не те, что ожидает оператор |
| Рекомендация | валидировать `maxDelay >= initialDelay` в `RetryPolicy` |
| Доказательство | `results/config-validation.txt` |

Примечание: `processing.max-attempts=0` также принимается и приводит к
немедленному `DEAD/HANDLER_FAILED` на первой ошибке (`results/processing-max-0-behavior.txt`).
Это можно считать «no retries», но стоит явно задокументировать или валидировать.

---

### HUNT-07 (P2). `RetryDemoFailureTracker` удерживает запись на каждый всегда-падающий `testId`

| Поле | Значение |
|---|---|
| Сценарий | 200 событий `failures=-1` с уникальными `testId` |
| Факт | `AtomicInteger` в heap: 731 → 1052 (+321); записи не удаляются, т.к. `attemptsByTestId.remove` вызывается только при успехе |
| Влияние | неограниченный рост памяти при потоке poison/always-failing событий |
| Рекомендация | удалять/эвиктить запись при терминальном `FAILED/DEAD`, использовать bounded cache/TTL |
| Доказательство | `results/tracker-leak.txt`, код `RetryDemoFailureTracker` |

---

### HUNT-08 (P3). MSSQL: 13 WARN «Failed to add comment» при инициализации схемы

| Поле | Значение |
|---|---|
| Сценарий | старт на MSSQL, `auto-init-schema=true` |
| Факт | 13 WARN `SchemaInitializer : Failed to add comment (not supported by this database): Incorrect syntax near the keyword 'ON'` |
| Влияние | шум в логах; аналог F-0013 для MySQL |
| Рекомендация | не выполнять `COMMENT ON` для MSSQL или логировать на DEBUG |
| Доказательство | `results/mssql-comment-warnings.txt` |

---

### HUNT-09 (P3, ACCEPTED RISK). Пустое/пробельное metadata-значение принимается

| Поле | Значение |
|---|---|
| Сценарий | `scenario=default`, `product=""` и `product=" "` |
| Факт | HTTP 200, событие сохранено; metadata `product-id` пустая/пробельная |
| Контракт | `null` запрещён; пустые и пробельные значения **разрешены** |
| Решение | вариант A: не менять поведение библиотеки; задокументировать в `EventBuilder` Javadoc, `SER-02` и `API-13`. Строгая проверка бизнес-поля — ответственность приложения |
| Статус | CLOSED (ACCEPTED RISK) |
| Доказательство | `EventBuilder.java` Javadoc, `scenarios/16-serialization-api.md` SER-02, `scenarios/19-orders-api.md` API-13 |

---

## 2. Что проверено и работает корректно

| Проверка | Результат |
|---|---|
| Stale `SuccessAck` (`attempt 1 < 2`) | игнорируется, лог `Ignoring stale PROCESSING ack` |
| Foreign service ack | `TRACE Skipping ack for foreign service`, статус/строка не меняются |
| `AcceptedAck` из `FAILED` | статус остаётся `FAILED`, DELIVERY-строка удаляется |
| Поздний `AcceptedAck` для `HANDLED` | статус остаётся `HANDLED`, DELIVERY-строка удаляется |
| Schema-qualified table names (`public.event_store_sq`) | таблицы создаются, lifecycle `HANDLED` |
| Dispatcher Kafka down на старте | приложение стартует, internal-события обрабатываются |
| Immediate persistence после order API | 30/30 запросов: строка уже в БД к моменту проверки |
| Manual retry из `HANDLED` | 200, `NEW`, retry-строка attempt=1 (контракт `markForRetry`) |
| `processing.max-attempts=0` | старт разрешён, первая ошибка → `DEAD` |

---

## 3. Приоритет исправлений

1. **HUNT-01** — ложный 200 на unknown manual retry.
2. **HUNT-02** — ложные «processed» логи для unknown ack'ов.
3. **HUNT-04** — неидемпотентный manual retry.
4. **HUNT-05** — cleanup validation/data-loss risk.
5. **HUNT-06** — policy validation.
6. **HUNT-07** — memory leak tracker.
7. **HUNT-03, HUNT-08** — P3-наблюдаемость; **HUNT-09** — принятый контракт (blank разрешён).

---

## 4. Артефакты

```
docs/test-model/runs/2026-11-16_15-50-defect-hunt/
├── HUNT-REPORT.md
├── logs/
│   ├── app-durable-hunt.log
│   ├── ack-semantics-hunt.log
│   ├── cleanup-zero.log
│   ├── cleanup-invalid.log
│   ├── config-*.log
│   ├── processing-max-0-behavior.log
│   ├── tracker-leak3.log
│   └── kafka-down-dispatcher.log
└── results/
    ├── unknown-manual-retry.json
    ├── unknown-acks.txt
    ├── duplicate-ack.txt
    ├── stale-ack.txt
    ├── manual-handled.txt
    ├── manual-failed-twice.txt
    ├── parallel-manual.txt
    ├── cleanup-zero.txt
    ├── cleanup-invalid.txt
    ├── config-validation.txt
    ├── processing-max-0-behavior.txt
    ├── tracker-leak.txt
    ├── mssql-comment-warnings.txt
    ├── accepted-semantics2.txt
    └── foreign-service.txt
```

Приложение остановлено. Деструктивных операций над основной БД не выполнялось;
cleanup-тесты — на изолированной `eventflow_cleanup`.
