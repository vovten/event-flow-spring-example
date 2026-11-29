# План нагрузочного тестирования event-flow

**Дата:** 2026-11-28
**SUT:** `event-flow-spring-example` 0.0.1 (Spring Boot 3.2.3, runtime Java 21)
**Библиотека:** `event-flow` 1.3.1
**Базовая версия:** `main`, commit `a8bee32`
**Статус:** согласовано, выполняется этап 1 (smoke + baseline)

---

## 1. Согласованные решения

| Вопрос | Решение |
|---|---|
| Цели | все три: максимум RPS, стабильность, сравнение конфигураций/версий |
| SLO | предложенные в §6, калибруются по факту первого baseline |
| Окружение | существующее: Docker, PostgreSQL 16, Kafka, Actuator; новых зависимостей нет |
| Генератор нагрузки | эта же машина (контеншн фиксируется в отчёте) |
| Порядок | сначала простое и базовое: HTTP `orders`, сценарий `internal` |
| Изменение logging/пулов | разрешено для экспериментов |
| Baseline | текущий `main` зафиксирован |

---

## 2. Ключевые факты о SUT

| Компонент | Факт | Следствие |
|---|---|---|
| Dispatcher executor | `Executors.newVirtualThreadPerTaskExecutor()` | обработчики масштабируются, упор в БД/Kafka |
| HTTP | Tomcat, 200 platform-threads по умолчанию | возможен потолок входа |
| БД | PostgreSQL 16, Hikari по умолчанию 10 | вероятное узкое место |
| Local queue | capacity 1000 | backpressure при всплесках |
| Kafka | 1 брокер, consumer-thread 1 на транспорт, `commitSync` | узкое место consumer |
| Durable retry | batch 100 / interval 5s | drain ≈ 20 events/s |
| Метрики event-flow | отсутствуют (EVF-OBS-05) | внешние оракулы |
| Логи | INFO на каждое событие | синхронный I/O, кандидат №1 |

**Особенности латентности:**
- `POST /api/orders/createOrder` публикует после commit и не ждёт `publish()`.
  HTTP-латентность не включает доставку в Kafka; E2E мерим по offsets/логам.
- `POST /api/retry-tests` делает `.join()` на publish, но не ждёт обработчики.
  Статус проверяем через `GET /api/retry-tests/{eventId}` и БД.

---

## 3. Scope

### В scope
- HTTP: orders internal/external, retry-tests (без retry и с retry).
- Kafka-ингест отдельно от HTTP.
- Durable-retry backlog и drain.
- Профили: smoke, baseline, step-ramp, stress, spike, soak.
- Инварианты данных и at-least-once.

### Вне scope
- Безопасность, UI, exactly-once.
- Сравнение Oracle/MSSQL/MySQL — отдельным этапом.
- Функциональная корректность — покрыта `docs/test-model`.

---

## 4. Матрица сценариев

| ID | Действие | Профиль | Что нагружаем |
|---|---|---|---|
| LT-API-INT | `POST /api/orders/createOrder?scenario=internal` | default | HTTP + store + local queue + dispatcher + acks |
| LT-API-EXT | `POST /api/orders/createOrder?scenario=default` | default | HTTP + store + Kafka producer |
| LT-RETRY-0 | `POST /api/retry-tests?failures=0` | default | 4 listener’а + lifecycle + acks |
| LT-RETRY-N | `POST /api/retry-tests?failures=2` | default | локальные retry/backoff |
| LT-KAFKA-IN | прямая публикация в топик | default | consumer + dispatcher |
| LT-DURABLE | `failures=-1` / seed FAILED | durable | retry-scheduler drain |
| LT-MIX | смесь INT/EXT/RETRY | default | реалистичный профиль |
| LT-SPIKE/SOAK | выбранный путь | — | устойчивость, утечки |

---

## 5. Профили нагрузки

| Профиль | Форма | Стартовые параметры | Цель |
|---|---|---|---|
| Smoke | 1 VU | 10 итераций | 200 + эффект в БД |
| Warmup | ramp | 10→50 RPS, 2 min | прогрев, вне агрегатов |
| Baseline | constant | 50 RPS, 2–5 min | эталон латентности |
| Step | ступени | 10→25→50→100→200→400 RPS | найти колено |
| Stress | ramp до отказа | +25% RPS/мин | точка отказа |
| Spike | скачок | 10→500 RPS 30 s → 10 RPS | восстановление |
| Soak | constant | 60–70% колена, 30–60 min | память, GC, lag, bloat |

Open-loop (`constant-arrival-rate` / `ramping-arrival-rate`), чтобы избежать coordinated omission.
Payload — штатный `OrderRequest` (~150 B); отдельно крупные строки 1–10 KB.

---

## 6. SLO (предложение, калибруется)

| Метрика | Порог |
|---|---|
| 5xx / timeouts | < 0.1% / 0 |
| internal p95 / p99 | ≤ 100 ms / ≤ 250 ms |
| external p95 / p99 | ≤ 200 ms / ≤ 500 ms |
| retry(no-fail) p95 | ≤ 250 ms |
| Kafka lag после остановки | < 1000 за 60 s, 0 за 5 min |
| Зависшие `PENDING/IN_PROGRESS` | нет старше 5 min |
| MANAGED-события | ≥ 99.9% `HANDLED`, без retry-строк |
| JVM | без OOM, GC p99 < 200 ms, heap стабилен |
| Ресурсы | CPU < 80%, Hikari pending ≈ 0 |

---

## 7. Изоляция и конфигурация

- Отдельные таблицы на прогон: `event_store_load_<runId>`, `event_retry_load_<runId>`.
  Уникальные имена исключают разрушительные `DROP/TRUNCATE` и загрязнение функциональных данных.
- Для internal-baseline внешние каналы и Kafka-транспорт отключены конфигом
  `load/config/application-load-internal.yaml`, чтобы не мешал старый backlog.
- Kafka-топик/группа для следующих этапов — отдельные (уточняется на этапе Kafka).
- Hikari и heap фиксируются в отчёте прогона.
- Логирование: вариант «as-is» и «logging off» для отделения стоимости логов.

---

## 8. Наблюдаемость и оракулы

1. HTTP: RPS, p50/p95/p99, error rate (k6 summary).
2. JVM/OS: CPU, heap, GC, threads, Hikari, Tomcat (Actuator `metrics`, `jcmd`, `docker stats`).
3. PostgreSQL: connections, wait events, locks, рост таблиц.
4. Kafka: lag по партициям, rebalances.
5. Бизнес-инварианты:
   - MANAGED: `200 == event_store` в окне; `HANDLED ≥ 99.9%`; нет retry-строк после drain.
   - PERSISTED: `event_store == produced == consumed`.
   - Retry: каждый `eventId` в терминальном статусе; нет «вечных» `PENDING`.

---

## 9. Этапы и gate’ы

| Этап | Содержание | Gate |
|---|---|---|
| 0 | сборка, конфиг, smoke-окружение | G0: health UP |
| 1 | smoke internal | G1: 200 + `HANDLED` в БД |
| 2 | baseline internal | G2: p95/error в SLO, данные сходятся |
| 3 | step-ramp internal | G3: найдено колено |
| 4 | external / retry / Kafka | G4: инварианты по каждому пути |
| 5 | stress / spike / soak | G5: нет потерь и зависаний |
| 6 | durable backlog | G6: drain и DEAD корректны |
| 7 | отчёт и baseline | G7: отчёт, рекомендации |

---

## 10. Протокол первого baseline (internal)

1. `mvn clean package -DskipTests` из текущего `main`.
2. Запуск с `application-load-internal.yaml` и уникальными таблицами.
3. Health-check `/actuator/health`.
4. Smoke: 1 VU × 10 итераций.
5. Проверка БД: все события `HANDLED`, retry-строк нет.
6. Baseline: 50 RPS × 2 min (open-loop).
7. Сбор k6 summary + Actuator metrics + docker stats.
8. Проверка БД: `count(*)` сходится с числом успешных запросов, статусы терминальные.
9. Фиксация результата в `load/results/<runId>/`.

**Критерий остановки:** при error rate > 1% или p95 > 2× SLO прогон помечается
`DEGRADED`, фиксируется как точка деградации, но не считается провалом этапа.

---

## 11. Артефакты

```
load/
  config/application-load-internal.yaml
  k6/{lib,smoke,baseline}.js
  scripts/{start-app-load,check-internal,collect-metrics,cleanup}.sh
  results/<runId>/{app.log,gc.log,k6-summary.json,metrics-*.json,docker-stats.txt}
docs/load-testing/00-plan.md
```

---

## 12. Риски

| Риск | Митигация |
|---|---|
| Генератор и SUT на одной машине | фиксировать контеншн, сравнивать относительно |
| Мало свободной RAM (~2.3 GiB) | heap 1 GiB, следить за swap/OOM |
| Загрязнение БД | уникальные таблицы на прогон |
| Старый Kafka backlog | изолированный internal-конфиг |
| Нет метрик event-flow | Actuator + внешние оракулы |
| JIT/прогрев | warmup вне агрегатов |
| At-least-once дубликаты | трактовать как ожидаемые |

---

## 13. Результаты этапов 1–2 (2026-11-28)

- **Smoke:** 10/10 HTTP 200, все события `HANDLED`, retry-строк нет.
- **Baseline 50 RPS:** 6 001 запрос, 0 ошибок, p95 2.28 ms, все `HANDLED`.
- **Step-ramp internal:** 100 → 200 → 400 → 800 RPS.
  - 100 RPS — стабильно, `FAILED` нет;
  - 200 RPS — первые `FAILED` (19);
  - 400+ RPS — деградация: до 57.6% `FAILED`, потоки JVM до 12 651,
    OOM killer убил приложение.

**Текущая безопасная зона: ~100 RPS. Колено: 100–200 RPS.**
Подробности и доказательства: `load/results/step-internal-001/REPORT.md`.

## 14. Следующие шаги

1. Зафиксировать baseline 100 RPS как текущий безопасный.
2. Проверить 100/150/200 RPS с `capacity=10000` (без изменения кода библиотеки).
3. Оформить дефекты библиотеки: неограниченные пулы, общая очередь acks,
   отсутствие метрик.
4. После стабилизации — external/Kafka и durable-сценарии.
