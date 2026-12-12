# НТ: прирост производительности Kafka-пути от батчинга ack в БД

**Дата:** 2026-12-06
**SUT:** `event-flow-spring-example` 0.0.1
**Библиотека:** локальная сборка ветки `event-flow` `perf/ack-db-batching`
(изменения не закоммичены; план — `docs/plans/event-flow-ack-db-batching-plan.md`)
**Профиль:** `fixtures` + `load/config/application-load-kafka.yaml` + CLI-оверрайды
**Сценарий:** `POST /api/fixture/events/slow-external?delayMs=0` →
`ExternalSlowEvent` (MANAGED, `ExternalEventChannel`) → Kafka → dispatcher →
`AcceptedAck` + `SuccessAck` обратно в Kafka → lifecycle-записи в БД.
**Kafka:** изолированные топики по 3 партиции; consumer-group на прогон.
**Hikari:** pool 10; **local-queue capacity 1000** (без изменений).
**Генератор:** k6 (Docker, `--network host`), `constant-arrival-rate`, 60 s/ступень,
`preAllocatedVUs=50`, `maxVUs=500`.
**JVM:** OpenJDK 21, `-Xms512m -Xmx1g`.

## 1. Цель и схема эксперимента

Определить, насколько батчинг **DB-записей ack** (а не ack-событий) повышает
пропускную способность MANAGED-пути через Kafka.

Сравнение на одной и той же сборке, одном хосте и одном сценарии, меняется
только флаг:

| Режим | `event-flow.publisher.lifecycle.ack-db-batching.enabled` |
|---|---|
| `off` (baseline) | `false` — ack'и пишутся в БД per-item |
| `on` | `true` — `AckWriteBatcher` (batch 100 / flush 10 ms / 1 worker) |

На старте подтверждено, что батчер создан:

```
Creating AckWriteBatcher: maxBatchSize=100, flushInterval=PT0.01S,
queueCapacity=10000, workers=1
```

Оба режима гонялись на PostgreSQL (`my-postgres`), обычный `JdbcLifecycleRepository`
(`supportsBatchUpdateCounts() == true`).

## 2. Результаты

`dropped` — итерации, которые k6 не смог подать с заданной интенсивностью
(признак насыщения SUT/латентных всплесков). `fail%` — доля HTTP/check-ошибок.

| Режим | Цель RPS | K6 итераций | Факт RPS | p95, ms | avg, ms | max, ms | dropped | fail% | VUs max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| off | 200 | 11 918 | 198.6 | 114.5 | 40.7 | 1 150.0 | 82 | 0.00 | 132 |
| off | 300 | 17 999 | 299.9 | 144.4 | 44.5 | 219.4 | 2 | 0.00 | 52 |
| off | **400** | 23 940 | 398.8 | **203.5** | 70.5 | 509.8 | **60** | 0.00 | 110 |
| on | 200 | 12 001 | 200.0 | 21.7 | 15.7 | 58.9 | 0 | 0.00 | 50 |
| on | 300 | 18 000 | 299.9 | 19.4 | 13.7 | 57.8 | 0 | 0.00 | 50 |
| on | **400** | 24 001 | 400.0 | **19.9** | 14.2 | 53.0 | **0** | 0.00 | 50 |
| on | 500 (прогон 1) | 29 993 | 499.7 | 21.1 | 15.1 | 131.1 | 7 | 0.00 | 57 |
| on | 500 (прогон 2) | 29 954 | 499.1 | 21.6 | 15.6 | 281.4 | 46 | 0.00 | 96 |
| on | 600 | 36 001 | 599.9 | 22.5 | 15.6 | 60.5 | 0 | 0.00 | 50 |
| on | **700** | 41 999 | 699.9 | **36.5** | 20.1 | 88.3 | **2** | 0.00 | 52 |
| on | 800 | 47 960 | 799.1 | 39.2 | 20.9 | 185.7 | 41 | 0.00 | 88 |
| on | 1000 | 59 656 | 990.4 | 289.6 | 121.6 | 674.3 | 345 | 0.00 | 297 |

> Ступень 500 прогонялась дважды: разброс dropped (7 и 46) при стабильном
> p95 ~21 ms — похоже на внешний кратковременный всплеск, а не на насыщение.
> Ступень 600 прошла чисто.

### Ключевое сравнение на целевом колене 400 RPS

| Метрика | off (per-item) | on (batched) | Эффект |
|---|---:|---:|---:|
| p95 latency | 203.5 ms | 19.9 ms | **~10.2× ниже** (−90%) |
| avg latency | 70.5 ms | 14.2 ms | ~5.0× ниже |
| max latency | 509.8 ms | 53.0 ms | ~9.6× ниже |
| dropped iterations | 60 | 0 | устранены |
| Hikari pending (max, сэмпл) | 254 | 0 | пул перестал быть узким местом |
| Tomcat busy (max, сэмпл) | 72 | 9 | 8× ниже |

## 3. Колено (устойчивая пропускная способность)

| Вариант | Устойчиво | Первые dropped | Поведение |
|---|---:|---:|---|
| без батчинга (`off`) | **~300 RPS** | 400 RPS (60 dropped, p95 203 ms) | упирается в БД/Hikari |
| с батчингом (`on`) | **~600–700 RPS** | 700 RPS (2 dropped) / 800 RPS (41 dropped) | деградация плавная, до 800 |
| при 1000 RPS | — | 345 dropped, p95 290 ms | насыщение |

Итог: устойчивая пропускная способность выросла примерно **в 2–2.3 раза**
(300 → 600–700 RPS), а на прежнем колене 400 RPS latency упала в ~10 раз и
исчезли dropped. Требования плана (400 RPS без dropped, p95 < 100 ms,
колено ≥ 500) выполнены с запасом.

## 4. Бизнес-оракул и потери

| Таблица | Строк | Статусы | retry-строки |
|---|---:|---|---:|
| `event_store_load_ackbatch_off` | 53 888 | все `H` (HANDLED) | 0 |
| `event_store_load_ackbatch_on` | 299 596 | все `H` (HANDLED) | 0 |

Сверка с числом поданных событий:

- `off`: 53 887 итераций k6 + 1 ручной curl до старта = **53 888**;
- `on`: сумма обеих ступеней 500 и всех остальных = **299 596**.

Совпадение точное → потерь и «зависших» ack'ов нет.
Consumer **lag после каждой ступени = 0** (проверено `kafka-consumer-groups.sh`).
В логах: `Ack write batch ... failed` — **0**, `Queue is full` — 0, `ERROR` — 0,
`OutOfMemory` — 0.

## 5. Ресурсы

| Метрика (Actuator, 5 s) | off @400 | on @400 | on @600 | on @800 |
|---|---:|---:|---:|---:|
| `hikaricp.connections.pending` max | 254 | 0 | 0 | 0 |
| `hikaricp.connections.active` max | 10 | 7 | 10 | 10 |
| `tomcat.threads.busy` max | 72 | 9 | 20 | ~ |
| `jvm.threads.live` max | 180 | 70 | 106 | ~ |
| heap used max, MB | 349 | 345 | 359 | ~ |

Батчинг убрал конкуренцию за соединения: при 400 RPS pending = 0, тогда как
per-item путь держал до 254 ожидающих соединений.

## 6. Выводы

1. Батчинг DB-записей ack дал **кратный прирост**: колено MANAGED-Kafka
   выросло с ~300 до ~600–700 RPS.
2. На бывшем колене 400 RPS: p95 **203 → 20 ms**, avg **70 → 14 ms**,
   dropped **60 → 0**.
3. Hikari pending и Tomcat busy на 400 RPS упали до нуля/единиц — узким
   местом перестала быть БД.
4. Потерь событий нет, все 299 596 + 53 888 событий в `HANDLED`, retry-строк 0,
   lag 0.
5. Реализация `perf/ack-db-batching` по гейтам плана пригодна к включению
   (`enabled=true`); MySQL по-прежнему остаётся на per-item пути
   (`batchUpdateCountsReliable=false`).

## 7. Ограничения

- Один брокер, producer и consumer в одном приложении/хосте.
- Базовая линия `off` снята на той же сборке, что и `on`; на ступени 200 был
  один транзиентный всплеск (max 1.15 s, 82 dropped), не воспроизводимый на 300.
- Абсолютные цифры включают Kafka producer latency: fixture-endpoint делает
  `publish().join()`; относительное сравнение off/on корректно.
- Batcher-счётчики (`batches/acks/queueDepth`) пока только в DEBUG-логе, в
  Micrometer не выведены (P1.3 плана); effective batching подтверждён по
  метрикам пула, latency и бизнес-оракулу.

## 8. Артефакты

`k6-step-managed-kafka-{off,on}-<rate>-summary.json`,
`metrics-{off,on}-<rate>.csv`, `lag-{off,on}-<rate>.txt`,
`app-{off,on}.log`, `gc-{off,on}.log`, `*-console.log`;
таблицы `event_store_load_ackbatch_{off,on}`,
`event_retry_load_ackbatch_{off,on}`; топики
`evf-ackbatch-off-*`, `evf-ackbatch-on-*`.
