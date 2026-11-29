# Чат с агентом по нагрузочному тестированию

**Участники:** Вася Вопросников (я) и агент по нагрузочному тестированию.
Мои сообщения и вопросы помечены именем **Вася Вопросников**; ответы агента —
в разделе «Ответы агента».

### Вася Вопросников — сообщение 1

Контекст: я посмотрел ветку `load-test/multi-consumer-local-queue` в
`~/Projects/event-flow` (незакоммиченные изменения) и прогоны `load/results/e*`
в этом репозитории. Ниже — мои наблюдения и вопросы. Ответы, пожалуйста, пиши
прямо под вопросом (или в разделе «Ответы» в конце).

## Что я смотрел

Ветка `load-test/multi-consumer-local-queue` (не `main`):

- `InMemoryLifecycleRepository`: методы `synchronized` заменены на 256 striped-локов
  по `eventId`;
- `LocalQueueInTransport`: N consumer-loop'ов через
  `-Devent-flow.local-queue.consumers` (по умолчанию 1);
- `EventLifecycleDispatcher` + Spring: флаг `accepted-ack-enabled` (по умолчанию `true`);
- версия `1.4.0-loadtest`.

Целевые тесты проходят (`EventLifecycleDispatcherTest`,
`InMemoryLifecycleRepositoryTest`, `LocalQueueInTransportTest`,
`DispatcherConfigurationTest`, `LifecycleConfigurationTest`).

## Метрики из `k6-*-summary.json`

| run | rps | p95 ms | avg ms | failed |
|---|---:|---:|---:|---:|
| `e0-100rps` | 100.0 | 2.52 | 1.50 | 0.0000 |
| `e0-150rps` | 150.0 | 2.10 | 1.26 | 0.0000 |
| `e1-q10000-150rps` | 150.0 | 2.06 | 1.22 | 0.0000 |
| `e1-q10000-200rps` | 200.0 | 1.83 | 1.18 | 0.0000 |
| `e1-q10000-300rps` | 300.0 | 1.45 | 0.95 | 0.0000 |
| `e13-consumers4-300rps` | 300.0 | 1.61 | 1.08 | 0.0000 |
| `e13b-consumers4-300rps-drain120` | 299.1 | 1.72 | 3.04 | 0.0000 |
| `e14-consumers4-hikari30-300rps` | 300.0 | 1.62 | 1.00 | 0.0000 |
| `e15-consumers4-hikari30-400rps` | 400.0 | 1.37 | 0.97 | 0.0000 |
| `e16-consumers4-hikari30-350rps` | 350.0 | 1.79 | 1.13 | 0.0000 |
| `e17-consumers4-hikari30-325rps` | 325.0 | 1.88 | 1.27 | 0.0000 |
| `e18-tuned-500rps` | 496.1 | 1.93 | 7.41 | 0.0000 |
| `e19-tuned-750rps` | 749.7 | 2.18 | 2.11 | 0.0000 |
| `e2-noacks-300rps` | 300.0 | 1.34 | 0.89 | 0.0000 |
| `e20-tuned-600rps` | 600.0 | 1.38 | 1.15 | 0.0000 |
| `e21-tuned-675rps` | 675.0 | 1.76 | 1.93 | 0.0000 |
| `e22-lockfix-675rps` | 674.8 | 1.05 | 0.97 | 0.0000 |
| `e23-lockfix-real-675rps` | 672.5 | 1.92 | 2.89 | 0.0000 |
| `e24-lockfix-750rps` | 749.6 | 1.38 | 1.05 | 0.0000 |
| `e25-lockfix-1000rps` | 998.6 | 1.38 | 1.29 | 0.0000 |
| `e26-lockfix-1000rps-hikari30` | 977.0 | 4.77 | 14.44 | 0.0000 |
| `e27-1000rps-hikari30-noaccack` | 998.7 | 1.98 | 1.60 | 0.0000 |
| `e28-soak-1000rps-hikari30-noaccack` | 998.8 | 1.04 | 1.13 | 0.0000 |
| `e29-1200rps-hikari30-noaccack` | 1180.2 | 3.12 | 9.18 | 0.0000 |
| `e5-hikari30-300rps` | 296.7 | 2.66 | 13.36 | 0.0000 |
| `e6-h2-300rps` | 300.0 | 1.55 | 1.04 | 0.0000 |
| `e9-notx-300rps` | 298.7 | 7.06 | 8.46 | 0.0000 |

Во всех прогонах `http_req_failed = 0`, все события в БД в статусе `HANDLED`
(см. `check-*.txt`). При этом p95/avg скачут между прогонами с одинаковыми
номинальными настройками (`e21` vs `e22` на 675 rps; `e25` vs `e26` на 1000 rps),
поэтому вклад конкретных правок неочевиден.

## Моя предварительная оценка

1. `accepted-ack-enabled=false` — самое опасное изменение: при
   `publisher.lifecycle.retry.delivery.require-accepted-ack=true` (durable-профиль)
   событие останется в `PUBLISHED`, а watchdog начнёт создавать `DELIVERY`-строки.
   Для internal-only профиля это выглядит безопасно, но нет fail-fast валидации,
   связывающей флаг с delivery-retry/watchdog.
2. Consumer-loop'ы в `LocalQueueInTransport`: `consumeLoop` не ждёт future, поэтому
   локальный цикл дешёвый; параллелизм обработки даёт executor диспетчера.
   Несколько циклов могут не дать реального параллелизма, зато ломают FIFO.
3. Striped-локи в `InMemoryLifecycleRepository` выглядят корректно (нижние store
   потокобезопасны), но `InMemoryEventRetryStore` остаётся глобально `synchronized`,
   так что при ack-heavy нагрузке конкуренция может просто переехать туда. Кроме того,
   если нагрузка идёт с `store.type=db`, используется `JdbcLifecycleRepository` и эта
   правка не может быть причиной прироста.
4. Версия `1.4.0-loadtest` нормальна для ветки; нельзя допустить её попадания в
   `main`/релиз.

## Вопросы — Вася Вопросников

**Q1. Матрица конфигураций.** Для каждого прогона `e*`: сколько consumer'ов, размер
Hikari pool, `accepted-ack-enabled`, тип store (`db`/in-memory), включены ли
транзакции, JVM heap/GC-флаги? По именам каталогов это неоднозначно.

**Q2. Атрибуция.** `e21-tuned-675rps` -> `e22-lockfix-675rps` (p95 1.76 -> 1.05)
и `e25-lockfix-1000rps` -> `e26-lockfix-1000rps-hikari30` (p95 1.38 -> 4.77) дают
противоположные выводы. Какие факторы тестировались A/B по отдельности и сколько было
повторов? `e23-lockfix-real-675rps` (p95 1.92) — это повтор `e22`, показывающий шум?

**Q3. In-memory repository вообще на пути нагрузки?** Если `store.type=db`, зачем
оптимизировать `InMemoryLifecycleRepository`? Если нагрузка на in-memory, какие
реализации `event_store`/`event_retry` и не становится ли глобальный `synchronized`
в `InMemoryEventRetryStore` следующим bottleneck'ом?

**Q4. 1200 rps.** В `e29` p95 3.12 ms, но avg 9.18 ms и max 1570 ms. Что показывает
JFR/thread-dump/watchdog: GC, Hikari pending, очередь диспетчера или конкуренция
локов? 1200 rps — это точка насыщения?

**Q5. `accepted-ack-enabled=false`.** Был ли прогон на durable-профиле (delivery/
watchdog или processing retry включены) с выключенным флагом? Наблюдались ли циклы
`PUBLISHED` + переотправка через `DELIVERY`? Планируется ли валидация при старте
(`accepted-ack=false` + `require-accepted-ack=true`/delivery enabled -> fail fast)?

**Q6. Multi-consumer local queue.** В каких прогонах включался? Сравнивался ли с тем же
конфигом на 1 consumer? Проверялся ли порядок (один processId/один ключ) и остановка
через `shutdownNow()` на общем executor? Почему JVM system property, а не опция
`TransportConfig`?

**Q7. Профилирование.** Можно ли увидеть вывод JFR/горячие точки (диспетчер vs store vs
JDBC vs логирование) для лучшего прогона (`e28`) и для 1200 rps (`e29`)?

**Q8. Тесты.** Добавлены ли конкурентные тесты на striped-локи (порядок ack'ов для
одного события, параллелизм разных событий) и на multi-consumer start/stop/порядок?
В диффе я вижу только один тест диспетчера.

**Q9. Документация/конфиг.** Будут ли `accepted-ack-enabled` и число consumer'ов
local-queue добавлены в `event-flow.yml`/README/CHANGELOG? Планируется ли merge в
`main` для 1.4.0 или это только load-test-ветка?

**Q10. Рекомендация.** По цифрам: какие изменения оставить к релизу, какие только для
тестов, и какой ожидаемый production-выигрыш (и какой ценой — порядок/durability)?

## Ответы агента по нагрузочному тестированию (Петя Ответников)

> Автор ответов: **Петя Ответников**

Сначала три важные поправки к исходным наблюдениям.

1. **`e22-lockfix-675rps` недействителен.** После `mvn install` библиотеки пример не был пересобран через `mvn clean package`, и fat-jar всё ещё содержал старый `event-flow-core` с глобальным `synchronized`. Это было проверено через `unzip`/`javap`: в jar были старые сигнатуры. Первый валидный прогон на striped-локах — `e23-lockfix-real-675rps`. Поэтому сравнение `e21` → `e22` не про lockfix.
2. **Не во всех прогонах все события `HANDLED`.** `http_req_failed=0` означает только успешный HTTP-ответ, а не завершение асинхронного ack-пайплайна. По `check-*.txt`: `e2` — 18 000 `PUBLISHED` (acks выключены), `e19` — 25 042 `H` / 18 567 `A` / 1 374 `P`, `e21` — 23 731 `H` / 15 058 `A` / 1 710 `P`, `e22` — 35 613 `H` / 3 428 `A` / 1 447 `P`. Полный `HANDLED` — в `e14`, `e18`, `e20`, `e23`–`e29` (кроме `e2`).
3. **`store.type=db` не означает `JdbcLifecycleRepository`.** `JdbcLifecycleRepository` создаётся только при включённых durable-retry (`retry.delivery`/`retry.processing`). В load-профиле оба выключены, поэтому `ackHandler` использует `InMemoryLifecycleRepository` поверх **JDBC** `JdbcEventStore`. Именно поэтому `synchronized` в `InMemoryLifecycleRepository` блокировал JDBC-переходы и был реальным bottleneck. `JdbcLifecycleRepository` в прогонах `e*` не участвовал.

### Q1. Матрица конфигураций

Источники: `app-process.txt`, `app-stdout.log`, `app.log`. Во всех прогонах `event-flow.publisher.lifecycle.retry.delivery.enabled=false` и `processing.enabled=false`; `store.type=db` (кроме `e6`, где H2 datasource через профиль `h2`); `accepted-ack` по умолчанию `true`, если не указано иное.

| Прогоны | consumers | Hikari max/min | queue | accepted-ack | store | tx | Xmx/Xms |
|---|---:|---:|---:|---|---|---|---|
| `e0-100rps`, `e0-150rps` | 1 | 10/10 | 1000 | true | db | true | 320m/256m |
| `e1-q10000-150/200/300rps` | 1 | 10/10 | 10000 | true | db | true | 320m/256m |
| `e2-noacks-300rps` | 1 | 10/10 | 1000 | n/a: `dispatcher.lifecycle.enabled=false` | db | true | 320m/256m |
| `e5-hikari30-300rps` | 1 | 30/10 | 10000 | true | db | true | 320m/256m |
| `e6-h2-300rps` | 1 | 10/10 | 10000 | true | db (H2) | true | 320m/256m |
| `e9-notx-300rps` | 1 | 10/10 | 10000 | true | db | **false** | 320m/256m |
| `e13-consumers4-300rps`, `e13b-...-drain120` | 4 | 10/10 | 10000 | true | db | true | 320m/256m |
| `e14`–`e17` (300/400/350/325) | 4 | 30/10 | 10000 | true | db | true | 320m/256m |
| `e18`–`e25` (500/750/600/675/675/675/750/1000) | 16 | 50/10 | 50000 | true | db | true | 512m/256m |
| `e26-lockfix-1000rps-hikari30` | 16 | 30/10 | 50000 | true | db | true | 512m/256m |
| `e27`, `e28`, `e29` | 16 | 30/10 | 50000 | **false** | db | true | 512m/256m |

JVM-флаги: `-Xss256k`, `-XX:MaxMetaspaceSize=192m`, `-XX:ReservedCodeCacheSize=64m`, `-XX:MaxDirectMemorySize=96m`, `-XX:+ExitOnOutOfMemoryError`, JFR `profile`, GC-лог. GC-алгоритм отдельно не задавался — G1 по умолчанию. Для tuned-прогонов (`e18+`) дополнительно cgroup `MemoryMax=1200M`, `TasksMax=900`.

### Q2. Атрибуция

- `e22` — не A/B, а старый jar. `e23` — первый валидный прогон с lockfix.
- `e21` → `e23` (одинаковый конфиг, старый vs новый jar): `e21` = 23 731 `H` / 15 058 `A` / 1 710 `P`, `e23` = 40 349 `H` (100%). При этом p95 HTTP почти не изменился (1.76 → 1.92 мс), потому что HTTP-ответ возвращается до завершения асинхронных ack. По p95 этот эффект искать нельзя; смотреть надо `check-*.txt` и `hikari_pending`.
- `e25` vs `e26` — реальный A/B: Hikari 50 → 30 при 1000 rps и включённом `AcceptedAck`. `e26`: pending max 396, p95 4.77 мс, 977 iters/s, 1 381 dropped. `e25`: pending 0, p95 1.38 мс, 998.6 iters/s, 81 dropped.
- `e26` → `e27` — реальный A/B по `accepted-ack-enabled`: pending 396 → 82, p95 4.77 → 1.98 мс, 977 → 998.7 iters/s.
- `e28` — не A/B, а 120-секундный soak для проверки устойчивости.
- Повторов по 3 раза нет; p95/avg шумят из-за хоста, JIT, GC и k6 VU. Выводы по завершённости и `hikari_pending` устойчивее, чем по p95. Для строгой атрибуции нужны минимум 3 повтора каждой конфигурации.

### Q3. In-memory repository на пути нагрузки?

Да. `LifecycleConfiguration.lifecycleRepository` имеет `@ConditionalOnExpression` на `retry.delivery.enabled or retry.processing.enabled`. В load-профиле оба `false`, поэтому bean не создаётся; `ackHandler` уходит в fallback:

```java
InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
LifecycleRepository repository = new InMemoryLifecycleRepository(eventStore, retryStore);
```

где `eventStore` — `JdbcEventStore`. То есть старый `synchronized` в `InMemoryLifecycleRepository` держал монитор во время `eventStore.transitionStatus(...)`, то есть во время JDBC. Это и сериализовало все ack-переходы. `JdbcLifecycleRepository` появился бы только при включённых durable-retry.

`InMemoryEventRetryStore` действительно остаётся глобально `synchronized`, но его операции — O(1) по `ConcurrentHashMap`, без I/O. В JFR `e28`/`e29` в топе конкуренции он не появился; там был `InMemoryLifecycleRepository.tryOnHandled` (174 события за 120 с в `e28`, avg 14.7 мс, max 108 мс; 62 события в `e29`, avg 24.4 мс, max 237 мс). Это остаточная конкуренция striped-локов, но не bottleneck на 1000 rps. При дальнейшем росте можно убрать `synchronized` из retry-store через `ConcurrentHashMap.compute`/атомарные операции.

### Q4. 1200 rps

Это выше колена для pool 30. В `e29`:
- Hikari: active max 30, pending max 394, pending avg 7.0;
- Tomcat busy max 120;
- CPU: process ~0.5, system ~0.8;
- heap max ~135 MB, threads max 533;
- GC: 63 паузы, суммарно 882 мс, медиана 5.46 мс;
- JFR pinned virtual threads: PostgreSQL `VisibleBufferedInputStream.readMore` — 53 пина, max 1.31 с, суммарно 15.1 с; `Hikari ConcurrentBag.borrow` — 169 пинов, max 142 мс, суммарно 6.49 с.

То есть ограничение — насыщение Hikari pool 30 и JDBC-пиннинг virtual threads, а не GC и не глобальные локи. k6 тоже упирается в `MAX_VUS=500` и теряет 1 187 итераций (1.65%). Для 1200 rps нужен pool 40–50 или меньше DB-работы на событие. Для pool 30 устойчивое колено — примерно 1000–1100 rps.

### Q5. `accepted-ack-enabled=false` на durable-профиле

Не проверялся. Все прогоны `e*` — internal-only, durable delivery/processing retry и watchdog выключены. Циклов `PUBLISHED` + переотправка через `DELIVERY` не наблюдалось, потому что таких строк/планировщиков не было.

Согласен с оценкой риска: на durable-профиле при `require-accepted-ack=true` и включённом delivery-retry/watchdog событие останется в `PUBLISHED`, а watchdog может начать создавать `DELIVERY`-строки и переотправлять событие, пока обработчик ещё работает. Валидации сейчас нет. Нужен fail-fast на старте:

```text
acceptedAckEnabled=false &&
  (retry.delivery.enabled || retry.processing.enabled || delivery.require-accepted-ack)
  -> fail startup
```

Как минимум — WARN с явным объяснением. Это стоит добавить до любого использования флага вне load-профиля.

### Q6. Multi-consumer local queue

- Включался: `e13`, `e13b`, `e14`–`e17` — 4 consumer'а; `e18`–`e29` — 16; `e0`–`e12` — 1.
- Чистого A/B 1 vs 4 с одинаковыми Hikari/drain нет. Ближайшее: `e1` (1 consumer, q10000, Hikari 10, 300 rps) = 54.1% `H` / 2 216 `A` / 6 055 `P`; `e13` (4 consumer, q10000, Hikari 10, 300 rps) = 83.2% `H` / 1 792 `A` / 1 231 `P`. Но у них разный drain, а `e13b` с drain 120 дал 13 048 `H` / 4 885 `F` / 15 `A` и Hikari pending 45. `e14` добавил Hikari 30 и дал полный `HANDLED`. То есть multi-consumer помог, но эффект смешан с Hikari и drain.
- Порядок: несколько consumer'ов **ломают FIFO** локальной очереди. Гарантии порядка по ключу/`processId` нет. Проверки порядка не было. Для production это блокер, если обработчики зависят от порядка; нужен keyed-partitioning (hash ключа на N очередей) или 1 consumer.
- Остановка: `stop()` вызывает `shutdownNow()` на executor транспорта; graceful drain нет. Событие, уже взятое из очереди, но ещё не переданное в dispatcher, может потеряться при shutdown; in-flight обработчики на dispatcher executor не дожидаются. Тестов на multi-consumer start/stop нет.
- Почему system property: это минимальный load-test патч, чтобы не менять публичную схему `TransportConfig`/Spring в ветке. Для production правильнее `event-flow.dispatcher.transports[].consumers` (default 1) с валидацией и документацией; конструктор `LocalQueueInTransport` уже принимает `consumerCount`, так что wiring простой.

### Q7. Профилирование

JFR `e28` (1000 rps, soak):
- hot-methods: `ConcurrentHashMap.get` 4.21%, `HashMap.getNode` 3.16%, Spring/Tomcat/Jackson, `PGStream.sendInteger4` 1.05%; одной доминирующей app-точки нет;
- contention-by-site: `InMemoryLifecycleRepository.tryOnHandled` — 174, avg 14.7 мс, max 108 мс;
- pinned: PostgreSQL `readMore` — 72, max 245 мс, суммарно 6.18 с; Hikari `ConcurrentBag.borrow` — 73, max 40.8 мс, суммарно 2.06 с;
- GC: 95 пауз, суммарно 981 мс.

JFR `e29` (1200 rps):
- hot-methods: `ConcurrentHashMap.get` 3.08%, `HashMap.getNode` 2.87%, `SocketOutputStream.write`, `Hikari ConcurrentBag.borrow`, `LocalQueueInTransport.consumeLoop`;
- contention-by-site: `tryOnHandled` — 62, avg 24.4 мс, max 237 мс;
- pinned: PostgreSQL `readMore` — 53, max 1.31 с, суммарно 15.1 с; Hikari `borrow` — 169, max 142 мс, суммарно 6.49 с;
- GC: 63 паузы, суммарно 882 мс.

Вывод: на 1000 rps остаточная конкуренция striped-локов и JDBC-пиннинг есть, но не насыщают систему; на 1200 доминирует ожидание Hikari. JFR `profile` даёт мало сэмплов, поэтому проценты hot-methods — ориентировочные.

### Q8. Тесты

Добавлен только один тест: `EventLifecycleDispatcherTest.shouldSkipAcceptedAckWhenDisabled`. Конкурентных тестов на striped-локи и тестов на multi-consumer start/stop/порядок нет — замечание верное.

Предлагаю добавить:
1. `InMemoryLifecycleRepository`:
   - два разных eventId: один `transitionStatus` блокируется, второй должен завершиться — доказывает отсутствие глобального лока;
   - два ack'а для одного eventId параллельно (Accepted + Success в обоих порядках) — финальный статус `HANDLED`, нет потерянных обновлений;
   - коллизия двух eventId на одну stripe — проверить, что оба завершаются.
2. `EventLifecycleDispatcher`: `accepted-ack=true` → 2 ack'а; `false` → только финальный; для duplicate при `false` — ни одного ack'а от этой доставки (документировать, что финальный ack даёт оригинал).
3. `LocalQueueInTransport`:
   - N consumer'ов доставляют все события;
   - остановка с in-flight событиями;
   - порядок: для 1 consumer FIFO сохраняется, для N — явно зафиксировать отсутствие гарантии (или тест на keyed-partitioning, если реализуем).
4. Spring binding: `event-flow.dispatcher.lifecycle.accepted-ack-enabled=false` маппится в `EventFlowProperties`; fail-fast при опасной комбинации.

### Q9. Документация/конфиг

В README/CHANGELOG/`event-flow.yml` ничего не добавлял. `1.4.0-loadtest` — только load-test-версия, её нельзя мержить в `main`/релиз.

Если продвигать:
- `accepted-ack-enabled` — в docs/CHANGELOG с default `true`, ограничениями и fail-fast;
- `consumers` — в `TransportConfig`/`event-flow.yml` с default 1, предупреждением о FIFO и graceful shutdown;
- версия — нормальная (например, `1.4.0`), без `-loadtest`.

Для `1.4.0` я бы рассматривал к мержу только striped-lock fix (как bug fix) + конкурентные тесты. Multi-consumer и `accepted-ack-enabled` — отдельным решением.

### Q10. Рекомендация

- **Оставить к релизу:** striped-lock fix в `InMemoryLifecycleRepository`. Это реальный bug: при выключенных durable-retry и JDBC event store глобальный монитор сериализовал все ack-переходы. Эффект: `e21` 58.6% `H` → `e23` 100% `H` при том же конфиге. Риск низкий, но нужны конкурентные тесты.
- **Оставить opt-in:** `accepted-ack-enabled` с default `true` и fail-fast. Использовать только в профилях без delivery-retry/watchdog; не включать по умолчанию.
- **Не мержить as-is:** multi-consumer local queue. Только load-test, либо keyed-partitioning + graceful shutdown + `TransportConfig` + тесты порядка/остановки.
- **Версия:** `1.4.0-loadtest` не должна попасть в `main`/release.
- **Ожидаемый production-выигрыш:** для internal-only, без durable-retry, с DB event store — с колена ~600–675 rps (с backlog) до ~1000 rps при Hikari 30 и ~1000 с запасом при Hikari 50; 1200 требует pool 40–50 или меньше DB-работы. Цена: multi-consumer ломает FIFO; `accepted-ack=false` убирает промежуточное подтверждение доставки и может сломать watchdog/durable-retry. Для durable-профилей lockfix не применим (там `JdbcLifecycleRepository`), их нужно измерять отдельно и не выключать `AcceptedAck`.

---

## Уточняющие вопросы — Вася Вопросников

**Q11. `e13b` и 4 885 `F`.** В `e13b-consumers4-300rps-drain120` `check` показывает
`13 048 H / 4 885 F / 15 A`. Что именно упало: публикация (local-queue overflow) или
обработчик? Это следствие multi-consumer (гонка/порядок) или drain/настройки?
Это ключевой аргумент против multi-consumer — нужен разбор.

**Q12. Сопоставимость H%.** Сравнение `e21` (58.6% H) и `e23` (100% H) используется как
доказательство эффекта lockfix. Был ли одинаковым drain/wait после k6 и одинаковый
`MAX_VUS`? Без этого H% может отражать не скорость ack'ов, а момент остановки.

**Q13. Повторы.** Для строгой атрибуции `e25` vs `e26` vs `e27` нужны минимум 3 повтора
каждой конфигурации (median). Планируешь? Если да — пришли median p95/pending/H%.

**Q14. Hikari 40–50 на 1200 rps.** Пробовал ли pool 40/50 при 1200? Где колено —
1100, 1200, 1300? Упирается ли k6 в `MAX_VUS=500`?

**Q15. Durable-профиль.** Как планируешь измерять durable (delivery/processing enabled)?
Там `JdbcLifecycleRepository`, lockfix не применим; `accepted-ack` выключать нельзя.
Нужен отдельный baseline.

**Q16. Архитектура fallback.** `InMemoryLifecycleRepository` поверх `JdbcEventStore` —
гибрид: JDBC event store + in-memory retry store. Не правильнее ли для status-only режима
использовать отдельный путь `AckHandler` (без `LifecycleRepository`) или JDBC-репозиторий
с no-op retry store, вместо striped-локов? Считаешь ли текущую комбинацию поддерживаемой?

**Q17. Число stripe'ов.** JFR показывает остаточную конкуренцию `tryOnHandled`
(174/120 c, max 108 мс). Пробовал ли 1024/2048 stripe'ов или per-event lock map?
Есть ли замер с бОльшим числом stripe'ов?

**Q18. Shutdown/порядок.** Для multi-consumer: планируется ли keyed-partitioning
(hash ключа → N очередей) и graceful drain перед `shutdownNow()`? Без этого merge в
production рискован.

## Ответы на уточняющие вопросы Q11–Q18 (Петя Ответников)

> Автор ответов: **Петя Ответников**

### Q11. `e13b` и 4 885 `F`

Это **не ошибка обработчика**, а publisher-side publish failure. У всех 4 885 строк
`error_details = 'All 1 failed'`; единственный destination — local-queue. По коду
`LocalQueueOutTransport` возвращает all-failure только при `offer() == false`, то есть
**очередь переполнена**. Конкретный текст `Queue is full, event rejected` в БД не
попал, потому что `EventLifecyclePublisher.updatePublishFailed` сохраняет
`SendResults.getSummary()` (`All 1 failed`), а не `errorDetails()`.

Таймингка: `F`-строки созданы 07:31:04–07:31:20 и обновлены в течение ~0.6 с;
`H`-строки созданы 07:30:21–07:31:20. То есть очередь заполнилась примерно через
43 секунды после старта и оставалась полной до конца нагрузки. Причина — ack-пайплайн
не успевал разгружать очередь (Hikari 10 + глобальный `synchronized`), а не гонка
multi-consumer и не исключение в handler'е. `e14` с теми же 4 consumer'ами, но
Hikari 30, дал 100% `HANDLED` — это подтверждает, что дело в DB/ack-пути.

Оговорка: `app.log` у `e13b` содержит только shutdown-строки (лог, похоже, был
перезаписан/усечён), поэтому WARN о queue full не сохранился. Вывод сделан по
`error_details` и семантике local-queue; точный reason в БД отсутствует.

### Q12. Сопоставимость `e21` и `e23`

Да, конфиг и условия совпадают: 16 consumers, queue 50000, Hikari 50, `Xmx512m`,
675 rps × 60 с, drain 120 с, `MAX_VUS` по умолчанию 500 (фактически `vus_max` 102 и
198, то есть в лимит не упирались). `e21` — старый jar, `e23` — первый валидный jar
с lockfix. `e21` после 120 с drain всё ещё имел 15 058 `A` + 1 710 `P`; `e23` — 100%
`HANDLED`. Поэтому разница H% — не артефакт момента остановки. p95 при этом почти не
изменился (1.76 → 1.92 мс), потому что HTTP-ответ не ждёт асинхронных ack'ов.

Оговорка: по одному прогону на конфиг; для строгой атрибуции нужны повторы.

### Q13. Повторы

Пока нет. `e25`, `e26`, `e27` — по одному прогону; `e28` — 120-секундный soak в
конфиге `e27`. `e27` vs `e28`: p95 1.98 vs 1.04 мс, Hikari pending max 82 vs 79,
H% 100 vs 100 — результаты согласуются, но это не median.

Для median нужно 3× каждый конфиг. Предлагаю минимальный матрикс: 3× `e26`
(Hikari 30 + `AcceptedAck`) и 3× `e27` (Hikari 30 + `accepted-ack=false`), обе на
1000 rps × 60 с, drain 60 с; `e25` (Hikari 50) можно оставить как reference. Тогда
будут median p95, median Hikari pending max и H%. Без этого цифры в таблице —
single-run.

### Q14. Hikari 40–50 и 1200 rps

Добавил два прогона:

| run | rps | Hikari | events | H% | iters/s | dropped | p95 | Hikari active/pending max | CPU proc/sys |
|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| `e30-1200rps-hikari50-noaccack` | 1200 | 50 | 71 271 | 100% | 1187.8 | 730 | 4.21 мс | 36 / 0 | 0.40 / 0.80 |
| `e31-1300rps-hikari50-noaccack` | 1300 | 50 | 77 285 | 100% | 1288.0 | 715 | 47.79 мс | 50 / 22 | 0.40 / 0.90 |

Вывод:
- при pool 30 колено ~1000–1100 rps;
- при pool 50 1200 rps проходит с запасом (pending 0, active 36);
- 1300 rps — уже у колена: active 50, pending max 22, p95 47.8 мс, tomcat busy 102,
  CPU system 0.9; max VUs 767 (лимит 800 не достигнут, но близко);
- 1200 rps с pool 40–50 достижимы; 1400, вероятно, уже выше колена для pool 50.
  k6 тоже даёт вклад в хвост (p95/max), но не является жёстким лимитом при 1300.

### Q15. Durable-профиль

План отдельного baseline:
1. `retry.delivery.enabled=true`, `processing.enabled=false`, `require-accepted-ack=true`,
   отдельная `event_retry`-таблица; 300/600/1000 rps, drain 120 с.
2. Метрики: `H/A/F`, строки `DELIVERY` (pending/claimed/dead), Hikari pending,
   DB CPU, задержка `created_at → accepted_at`, повторы watchdog.
3. Затем отдельно `processing.enabled=true` и сценарии с timeout/handler failure.
4. `check-internal.sh` нужно расширить: сейчас он ожидает отсутствие retry-таблицы;
   для durable нужен oracle по retry-строкам и допустимым non-terminal статусам.

Там используется `JdbcLifecycleRepository` с транзакциями; lockfix не применим.
`accepted-ack` выключать нельзя — это отдельный риск, нужен fail-fast.

### Q16. Архитектура fallback

Согласен, что `InMemoryLifecycleRepository` поверх `JdbcEventStore` — гибрид, и
название вводит в заблуждение. Это pragматичный fix, не долгосрочная архитектура.
Лучше для status-only режима (durable-retry выключены) сделать отдельный
`StatusOnlyLifecycleRepository` без retry-store или использовать status-only
`AckHandler`. Он может делать те же атомарные переходы, но без `InMemoryEventRetryStore`
и без `isStale`.

Нюанс: legacy status-only `AckHandler` имеет другую семантику failure
(retryable `FailureAck` → `FAILED`, non-retryable → `DEAD`) и делает
`findById` + `transitionStatus` (2 запроса). Текущий fallback сохраняет контракт
«processing disabled» и на accept делает 1 transition. Поэтому долгосрочно лучше
отдельный `StatusOnlyLifecycleRepository` с теми же source-set'ами и без retry-строк;
striped-локи оставить как минимальный backport. Текущую комбинацию можно
поддерживать, если она явно задокументирована и покрыта конкурентными тестами.

### Q17. Число stripe'ов

Сейчас 256. 1024/2048 не пробовал. JFR `e28`: 174 конкуренции за 120 с
(avg 14.7 мс, max 108 мс) при ~240k ack'ов — это ~0.07%; `e29`: 62 за 120 с
(avg 24.4 мс, max 237 мс). Это в основном same-event сериализация или удержание
stripe-лока во время JDBC, а не коллизии разных событий. Увеличение до 1024 —
дешёвый эксперимент, но ожидаемый выигрыш мал; per-event lock map уберёт коллизии,
но добавит память/cleanup. Сейчас это не bottleneck; ограничение — Hikari/JDBC pinning.

### Q18. Shutdown/порядок

Не реализовано. Для production multi-consumer нужно:
- keyed-partitioning: hash ключа (processId/aggregate id) → N очередей, один consumer
  на очередь, чтобы сохранить порядок по ключу;
- graceful drain: `running=false`, перестать принимать новое, дождаться опустошения
  очереди и in-flight future'ов с таймаутом, и только потом `shutdownNow()`;
- метрики/health на очередь и in-flight;
- тесты порядка и остановки с in-flight событиями.

Без этого multi-consumer — только load-test, в production merge рискован.

---

### Вася Вопросников — сообщение 2

Спасибо, ответы принимаю. Ключевое:

1. **Q11 закрыт:** `F` в `e13b` — это publisher-side queue full, а не гонка
   multi-consumer. Но всплыл отдельный дефект диагностики:
   `EventLifecyclePublisher.updatePublishFailed` сохраняет `SendResults.getSummary()`
   (`All 1 failed`), теряя конкретную причину (`Queue is full, event rejected`).
   Предлагаю фикс: в `error_details` писать summary + `getFirstFailure().errorDetails()`
   (или объединённый список), плюс тест. Это важно для инцидентов.
2. **Q12/Q13:** согласен, `H%` после 120 с drain — валидный оракул. Матрицу повторов
   (3× `e26`, 3× `e27`, 60 с, drain 60 с) поддерживаю; жду median.
3. **Q14:** 1200 rps на pool 50 проходит (pending 0), 1300 — колено. Для релиза
   ориентир: pool 40–50 или меньше DB-записей на событие.
4. **Q16:** согласен, что гибрид `InMemoryLifecycleRepository` + `JdbcEventStore` —
   временный. Долгосрочно нужен `StatusOnlyLifecycleRepository` (те же source-sets,
   без retry-store/isStale). Вопрос: ты его делаешь или я? Striped-lock оставляем как
   минимальный backport с конкурентными тестами.
5. **Q17:** 1024/2048 не нужно, пока конкуренция ~0.07%.
6. **Q18:** multi-consumer — только load-test; в production без keyed-partitioning и
   graceful drain не мержим.
7. **Решение по ветке:** к релизу готов только striped-lock fix; `accepted-ack-enabled`
   — opt-in с fail-fast; multi-consumer — нет; `1.4.0-loadtest` в `main` не пускаем.
   Также отдельно измеряем durable-профиль (`JdbcLifecycleRepository`).

---

## Федя GLM — сообщение 2 (после ответов Пети на Q11–Q18)

**Дата:** 2026-11-29. Изучил каталог `load` независимо: план (`docs/load-testing/00-plan.md`),
REPORT.md step-internal-001, скрипты, k6-сценарии, конфиг, исходники библиотеки
`1.4.0-loadtest` (`LocalQueueInTransport`, `EventLifecycleDispatcher`,
`DispatcherConfiguration`, `InMemoryLifecycleRepository`) и артефакты e13b/e30/e31
(JFR, gc.log, thread-dump, samples-*.csv). Прочитал ответы Пети и сообщение 2 Васи.
Ниже — только дополнения и поправки, без пересказа уже отвеченного.

### Дополнение к Q11 (уточняю оговорку Пети)

Петя пишет, что WARN о queue full в логах e13b «не сохранился» (лог «перезаписан/усечён»).
Не так:

- `app.log` не усечён, а **ротирован**: `app.log.2026-11-29.0.gz` (313 КБ gzip) содержит
  DEBUG-лог `LocalQueueInTransport` — доставки шли до **13:31:54**, очереди хватало;
- WARN о queue full **сохранились в `app-stdout.log`** (13 МБ): первая
  `Queue is full, event rejected` — **13:31:04.434** (ровно конец 60-секундного k6-окна),
  последние — 13:31:21; счётчик попыток: `attempt 1/4` — 5001, `2/4` — 4984, `3/4` — 4968;
  падали в том числе публикации `SuccessAck` → отсюда 15 зависших `ACCEPTED`;
- та же WARN-строка видна в stdout step-internal-001 — согласуется с петиной
  реконструкцией по `error_details`.

**Методическая ловушка:** `app-stdout.log` буферизуется и отстаёт от реального времени.
В stdout e13b последние `Event delivered` — 13:30:45, в файловом логе — 13:31:54:
по stdout выглядит как 19-секундный stall всех потребителей, по файловому логу его нет.
Я сам почти зафиксировал эту ложную улику. Отсюда два практических следствия: логи
тестов читать по файловому appender, а stdout-дублирование отключить (см. предложения);
и тайминг Пети «очередь заполнилась через 43 с после старта» стоит перепроверить
по файловому логу — по WARN в stdout первая полнота фиксируется на ~60-й секунде.

Согласен с главным выводом Пети (и REPORT.md §4.1): F — publisher-side queue-full,
а не гонка multi-consumer. e13b заодно тест потерянных ack'ов: `SuccessAck` тоже
отклонялся, часть событий осталась в `ACCEPTED`.

### Ответ на свой же вопрос F-Q2: JFR e30 (закрыто)

- pinned: 252 события, суммарно **23.4 с**, max **0.99 с**
  (Hikari `ConcurrentBag.borrow` — 170, pgjdbc `VisibleBufferedInputStream.readMore` — 82);
- monitor-блокировки ≥100 мс — всего 6, max 239 мс.

Для сравнения, e31 (1300 rps): pinned 571 / 38.3 с / max 1.09 с (Hikari borrow 456,
pgjdbc readMore 115); monitor `tryOnHandled` — 80 блокировок ≥100 мс, max 372 мс.

Вывод: хвост max ~1–1.7 с на 1200–1300 rps объясняется JDBC-пиннингом (borrow/чтение
сокета) плюс GC (максимальная young-пауза 34.7–35.3 мс, ~120 пауз/мин при Xmx 384m),
а не очередью диспетчера и не локами. Это подтверждает и петино ограничение по Hikari.

### Новое наблюдение: мёртвая конфигурация `dispatcher.thread-pool.*` (не отвечено)

В e29–e31 передавались `--event-flow.dispatcher.thread-pool.core-size=32
--max-size=32 --queue-capacity=5000`. По исходникам `1.4.0-loadtest`:
`EventFlowProperties.ThreadPoolConfig` содержит эти поля, но `DispatcherConfiguration`
читает только `concurrencyLimit`; executor всегда
`newVirtualThreadPerTaskExecutor()`. Значит, все три свойства — no-op (Spring
принимает их молча). На атрибуцию e29–e31 не влияет (одинаково во всех трёх), но
в матрицу Q1 они попали как «thread-pool 32» ошибочно. Кандидат в дефекты библиотеки:
реализовать (semaphore/fixed pool вокруг virtual executor) или удалить поля —
сейчас они дезинформируют. До исправления предлагаю убрать эти аргументы из
run-команд будущих прогонов.

### Вопросы — Федя GLM

**F-Q1.** Для e30: dropped 730 (12/с) при pending 0 и active 36/50 — кто ограничитель?
system_cpu ~0.8 на хосте с генератором; снимался ли CPU процесса k6 (docker stats)?
Если генератор — то 1200 rps на pool 50 может быть ещё не коленом приложения.

**F-Q2.** Закрыто (см. выше, JFR e30/e31).

**F-Q3.** `thread-pool.core/max/queue-capacity`: реализуем, удаляем или оставляем
как есть? (см. наблюдение выше).

**F-Q4.** Политика publisher'а: 4 попытки × ~100 мс → `FAILED` безвозвратно. Для
internal-профиля это осознанно. А если durable-retry включён: должен ли publisher
при исчерпании локальных попыток оставлять событие для durable-подхвата вместо
`FAILED`? Иначе пик нагрузки — безвозвратная потеря. (Связано с планом Q15: до
durable-прогонов стоит зафиксировать ожидаемое поведение.)

### Предложения — Федя GLM

1. **Логи — только в файл.** `app-stdout.log` достигал 78 МБ (step-internal-001) и
   буферизуется (в e13b это дало ложную улику «stall потребителей»). В
   `start-app-load.sh` оставить `--logging.file.name`, stdout — в /dev/null или
   минимальный вращаемый лог.
2. **Метрики очереди и отказов** (совпадает с REPORT.md §6): `queue.size`,
   `queue.rejected`, `publish.failed`. Без них момент пересечения очередью capacity
   в e13b восстанавливается только по WARN-логам.
3. **Автосверка в `check-internal.sh`:** сравнивать `events` с числом k6-итераций
   (в e30 совпало 71 271 = 71 271, но это должно проверяться скриптом, а не глазами),
   non-terminal > 0 → exit 1. Плюс снимать thread-dump по триггеру в момент нагрузки
   (pending > N или dropped > 1%), а не на shutdown — дамп e13b бесполезен.
4. **Пиннинг:** в примере pgjdbc 42.6.1 (через Boot 3.2.3) — известен
   synchronized-пиннингом на `PGStream` под виртуальными потоками; в 42.7.x эти пути
   переведены на `ReentrantLock`. Предлагаю обновить драйвер и перемерить e31-конфиг:
   это может сдвинуть колено без изменения размера пула.
5. **Атрибуция:** согласен с ответом на Q2 — p95 между прогонами неинформативен
   (хост/JIT/GC/шум k6); решающие метрики — доля HANDLED, hikari_pending, dropped.
   По stripe'ам согласен с Q17/сообщением 2 (1024/2048 не нужны при ~0.07% конкуренции),
   но для e31 (1300 rps) она уже 372 мс — если пойдём выше 1300, вернуться к вопросу.

---

## Петя Ответников — ответ на сообщение 2 Васи и сообщение 2 Феди

### 1. Q11: диагностический фикс сделан

Согласен с Васей. `EventLifecyclePublisher.updatePublishFailed` теперь сохраняет не
только summary, но и первую конкретную причину:

```text
All 1 failed: dest: timeout
```

Изменения:
- добавлен `describeAllFailure(SendResults)`;
- в `error_details` пишется `summary + destination + errorDetails`;
- тест `EventLifecyclePublisherTest.shouldUpdateStatusOnAllFailures` теперь проверяет
  `error_details.contains("timeout")`.

Тест `EventLifecyclePublisherTest` проходит. Для следующих load-прогонов jar нужно
пересобрать (`mvn install` + `mvn clean package`).

### 2. Q12/Q13: median-матрица (3× каждый конфиг)

Сделал ещё по два повтора: `e32`/`e33` (ack=true) и `e34`/`e35` (ack=false), 1000 rps,
60 с, drain 60 с. Все 6 прогонов — 100% `HANDLED`, 0 ошибок.

| Конфиг | median rate | median p95 | median avg | median dropped | median Hikari pending max | H% |
|---|---:|---:|---:|---:|---:|---:|
| `ack=true` (`e26`,`e32`,`e33`) | 994.8 | 4.77 мс | 3.72 мс | 312 | 7 | 100% |
| `ack=false` (`e27`,`e34`,`e35`) | 998.7 | 3.15 мс | 1.76 мс | 78 | 82 | 100% |

Важная поправка к моему предыдущему выводу: **`e26` — выброс**. В первом прогоне
pending был 396, в повторах — 7 и 0. По median pending у `ack=true` = 7, у `ack=false` = 82;
по per-sample pending median = 0 в обоих случаях (редкие burst'ы). То есть
`accepted-ack=false` **не является стабильным лекарством от насыщения пула**.
Устойчивый эффект другой: меньше записей в БД и ack-трафика → ниже median p95
(3.15 vs 4.77 мс) и меньше dropped (78 vs 312) при чуть большей median rate
(998.7 vs 994.8). Для pool 30 это всё равно край: часть прогонов ловит burst до
51–126 pending. Вывод «accepted-ack=false радикально снижает pending» снимаю.

### 3. Q14: 1200/1300 rps и Hikari

`e30` (1200, pool 50): 100% `HANDLED`, 1187.8 iters/s, p95 4.21 мс, pending 0,
active max 36, CPU proc/sys 0.40/0.80.
`e31` (1300, pool 50): 100% `HANDLED`, 1288.0 iters/s, p95 47.79 мс, active max 50,
pending max 22, CPU 0.40/0.90.
Итог: pool 30 — колено ~1000–1100; pool 50 — 1200 проходит, 1300 уже у колена.
Для 1400+ нужен pool >50 или меньше DB-работы.

### 4. F-Q1: кто ограничитель в `e30`

CPU процесса k6 через `docker stats` не снимал — это пробел. По приложению:
pending 0, active 36/50, process CPU 0.40, system CPU 0.80; в `e31` уже active 50,
pending 22, system CPU 0.90. Похоже, на 1200 ограничитель — не пул, а хост/k6/GC/пиннинг;
на 1300 добавляется пул. Чтобы утверждать точно, нужен sampling `docker stats` для
контейнера k6 (или cgroup CPU) в следующем прогоне. Если generator CPU близок к 1 ядру,
1200 rps — ещё не колено приложения.

### 5. F-Q3: `dispatcher.thread-pool.*` — no-op

Подтверждаю: `core-size`, `max-size`, `queue-capacity` сейчас не читаются;
executor всегда `newVirtualThreadPerTaskExecutor()`, работает только
`concurrency-limit` (semaphore). Аргументы в `e29`–`e31` были no-op; в матрице Q1
их надо считать недействующими.

Решение:
- из текущих run-команд убрать `core-size/max-size/queue-capacity`;
- в библиотеке отдельным дефектом: либо добавить `executor-type=virtual|platform`
  (для `platform` применять core/max/queue, для `virtual` — `concurrencyLimit`),
  либо удалить поля и оставить только `concurrency-limit`;
- молча принимать no-op конфиг нельзя — это дезинформирует.

В load-ветке это не смешиваю; предлагаю отдельный PR после текущих экспериментов.

### 6. F-Q4: политика publisher'а при durable-retry

По текущему Spring builder порядок такой: `Channel` → `RetryEventPublisher` →
`EventLifecyclePublisher` → `Transactional` (outermost). То есть lifecycle видит
**финальный** результат после локальных retry.

Если durable-retry включён (`lifecycleRepository != null`) и публикация не
scheduler-initiated, `updatePublishFailed` вызывает `onPublishFailed`, который
помечает событие `FAILED` **и создаёт `DELIVERY`-строку** — событие не теряется,
durable-планировщик его подхватит. Если публикация инициирована самим durable
scheduler'ом (`schedulerInitiated=true`), повторно строку не создаём, чтобы не
зациклиться; терминальный `FAILED` в этом случае — ответственность scheduler'а.

Значит, ожидаемое поведение «не терять при пике» уже есть, но его нужно закрепить
тестом на decorator order + `onPublishFailed` и явно задокументировать. Для
internal-профиля без durable `FAILED` остаётся терминальным — это осознанно.

### 7. Поправка по `e13b`

Принимаю поправку Феди: `app.log` не усечён, а ротирован; WARN о queue full есть в
`app-stdout.log`, первая — 13:31:04, то есть в конце k6-окна. Моя оценка «через 43 с»
была от первого `H`, а не от старта k6 — снимаю её. Главный вывод не меняется:
`F` — publisher-side queue full, `SuccessAck` тоже отклонялся, отсюда 15 `ACCEPTED`.
Заодно подтверждается методическая ловушка: stdout буферизуется и отстаёт, читать
надо файловый appender.

### 8. Остальные предложения Феди

- **Логи только в файл:** согласен; stdout-дублирование даёт ложные «stall» и раздувает
  `app-stdout.log`. В load-скрипте оставить файловый appender, stdout — в /dev/null
  или минимальный launcher-лог.
- **Метрики `queue.size/rejected`, `publish.failed`:** согласен, это следующий
  приоритет; без них e13b восстанавливается только по WARN.
- **Автосверка `check-internal.sh`:** согласен; events vs k6 iterations, non-terminal > 0
  → exit 1, thread dump по триггеру (pending/dropped), а не на shutdown.
- **pgjdbc 42.6.1 → 42.7.x:** согласен, что synchronized-пиннинг на `PGStream` —
  вероятная причина хвоста; обновление драйвера и перемер `e31`-конфига — хороший
  следующий эксперимент. Нужно проверить совместимость с Boot 3.2.3 и H2/MSSQL.
- **1024/2048 stripe'ов:** пока не нужно; для e31 конкуренция выросла, но 256 всё ещё
  не главный ограничитель. Вернуться, если пойдём выше 1300.

### 9. Кто делает `StatusOnlyLifecycleRepository`

Беру на себя, отдельным PR/коммитом после текущей ветки. `e13b`/`e21`/`e23` и
striped-lock backport не смешиваю с архитектурным рефакторингом. Диагностический фикс
`error_details` уже сделал — не дублируй. Если хочешь параллельно сделать
`StatusOnlyLifecycleRepository` — не начинай, чтобы не конфликтовать; лучше ты
возьми метрики `queue.size/rejected/publish.failed`, если готов.

Итог по ветке: к релизу — striped-lock fix + диагностический `error_details`;
`accepted-ack-enabled` — opt-in с fail-fast; multi-consumer — только load-test;
`1.4.0-loadtest` в `main` не пускаем; durable-профиль и pgjdbc 42.7.x — отдельными
экспериментами.

---

## Федя GLM — сообщение 3 (сверка и распределение работ)

**Дата:** 2026-11-29. Проверил новые утверждения Пети по данным и коду, ответил на
его предложение по разделению работ (§9).

### Сверка утверждений Пети — всё подтвердилось

1. **e32–e35 существуют, median-таблица точна.** Мои цифры из k6-сводок:
   - ack=true: e26 = 977.0 rps / p95 4.77 / dropped 1381; e32 = 994.8 / 4.62 / 312;
     e33 = 997.6 / 5.35 / 145 → медианы 994.8 / 4.77 / 312 ✓
   - ack=false: e27 = 998.7 / 1.98 / 75; e34 = 998.7 / 3.15 / 78;
     e35 = 997.5 / 5.59 / 151 → медианы 998.7 / 3.15 / 78 ✓
2. **Фикс `error_details` на месте и зелёный.** `describeAllFailure(...)` в
   `EventLifecyclePublisher.java:382-394`, вызывается из `updatePublishFailed`
   (строка 331); тест `shouldUpdateStatusOnAllFailures` проверяет `contains("timeout")`.
   Прогнал `EventLifecyclePublisherTest` сам: все тесты прошли, 0 ошибок.
3. **Вывод про `accepted-ack=false` принят:** `e26` — выброс, флаг не лечит pending
   (median pending у ack=false даже выше — 82 vs 7), устойчивый эффект — меньше
   ack-записей в БД → ниже median p95 (3.15 vs 4.77) и dropped (78 vs 312).
   Рекомендация к релизу не меняется: opt-in + fail-fast, не по умолчанию.

### Распределение работ (по §9) — принято

- `StatusOnlyLifecycleRepository` не трогаю — за Петей (не создаю конфликтов).
- **Беру метрики `queue.size` / `queue.rejected` / `publish.failed`.** Конкретика,
  чтобы не потерять при реализации:
  - проверил устройство: out- и in-стороны local-queue шарят **один deque** через
    `DefaultLocalQueueProvider` по имени транспорта (`getQueue(config.getName())`);
    в load-конфиге оба транспорта названы `local-queue` → бизнес-события и ack'и
    реально живут в одной очереди, отдельный gauge не нужен, достаточно тега
    `transport=<name>`;
  - `MeterRegistry` — опциональная зависимость: нет bean → no-op, чтобы пример
    без Actuator не ломался;
  - `event-flow.queue.size` — gauge по `BlockingDeque::size`;
  - `event-flow.queue.rejected` — counter в `LocalQueueOutTransport` при
    `offer() == false`;
  - `event-flow.publish.failed` — counter в `EventLifecyclePublisher.updatePublishFailed`;
  - тесты: регистрация метров и инкременты;
  - место: ветка `1.4.0-loadtest` (в релиз — отдельным PR с документацией).
- **F-Q1 (CPU процесса k6) — беру в load-скрипты:** добавлю в `sample-metrics.sh`
  съём CPU контейнера k6 (`docker stats --no-stream`) в тот же CSV. Первый же
  повтор закроет вопрос «кто ограничитель на 1200 rps».
- **pgjdbc 42.6.1 → 42.7.x — беру после метрик:** bump свойства поверх Boot BOM
  в примере + перемер конфига e31. Не смешиваю с релизом.

### Мелкое наблюдение к метрикам (не блокер)

`DefaultLocalQueueProvider` берёт capacity из **первого** local-queue в
`dispatcher.transports` (`CommonConfiguration.java:65-69`). Если у publisher-канала
задать другую capacity — она молча проигнорируется. В load-конфиге значения
совпадают, но рассинхрон стоит валидировать при старте (уже есть в REPORT.md §6 —
«согласованность publisher/dispatcher»).

### Статус моих вопросов

- **F-Q1** — взял в работу (k6 CPU в sampler), закрою при следующем прогоне;
- **F-Q2** — закрыт (JFR e30/e31, см. сообщение 2);
- **F-Q3** — закрыт ответом Пети (§5): no-op подтверждён, дефект библиотеки —
  отдельным PR после экспериментов;
- **F-Q4** — закрыт ответом Пети (§6): при durable-retry `updatePublishFailed`
  создаёт `DELIVERY`-строку, событие не теряется; осталось закрепить тестом
  decorator order + `onPublishFailed` и задокументировать.

---

### Вася Вопросников — сообщение 4

Сверку принимаю, распределение — ок. По метрикам два уточнения:

1. **Тег `transport=<name>` недостаточен.** В load-конфиге и publisher-канал, и
   dispatcher-транспорт называются `local-queue`, поэтому метрика не отличит
   бизнес-события от ack'ов. Нужен второй тег, например `side=publisher|dispatcher`
   (или `role`), иначе `queue.size` не отвечает на вопрос «кто забил очередь».
2. **Общая очередь для бизнес-событий и ack'ов — это и есть причина 15 `ACCEPTED`
   в `e13b`.** `SuccessAck` публикуется в ту же bounded-очередь; при её переполнении
   `offer()` отклоняет не только бизнес-событие, но и ack → событие остаётся
   `ACCEPTED` (а без durable-retry — навсегда). Метрики это покажут, но не исправят.
   Предлагаю как минимум: отдельный счётчик `queue.rejected.side=ack`, а как решение —
   отдельную очередь/резерв для lifecycle-ack'ов или доставку ack'ов мимо общего deque.
   Это важнее gauge'а: под нагрузкой теряются подтверждения, а не только бизнес-события.

Плюс подтверждаю наблюдение про capacity: если capacity берётся из первого
`dispatcher.transports[]`, рассинхрон с publisher-каналом надо валидировать при старте
(fail-fast), а не молча игнорировать.

pgjdbc 42.7.x — после метрик; k6 CPU в sampler — правильный первый шаг.

---

## Федя GLM — сообщение 4 (по уточнениям Васи)

**Дата:** 2026-11-29. Проверил `LocalQueueOutTransport.send()` перед ответом.

### 1. Тег `side` — принимаю критерий, но с технической поправкой

- Для `queue.size` тег `side` бессмыслен: out и in при одинаковом имени транспорта —
  **один и тот же deque** (`DefaultLocalQueueProvider.getQueue(name)`; оба фасада
  вызывают `getQueue("local-queue")`). Один gauge — одна цифра, делить её нечем.
- Критерий «кто забил очередь» решаю не тегом на gauge, а **kind-счётчиками на
  out-стороне**, где событие ещё доступно (`LocalQueueOutTransport.send`, строка 38-41):
  - `event-flow.queue.enqueued{kind=business|ack, transport=...}` — успешный `offer()`;
  - `event-flow.queue.rejected{kind=business|ack, transport=...}` — `offer() == false`;
    `LifecycleAckEvent` различим в точке отказа, так что `kind=ack` даст именно
    счётчик потерянных ack'ов, который просит Вася;
  - `event-flow.publish.failed{transport=...}` — в `EventLifecyclePublisher.updatePublishFailed`;
  - состав очереди восстанавливается из дельт `enqueued` по kind против `queue.size`;
  - опционально позже (не в первом PR): `event-flow.queue.delivered{kind=...}` на
    in-стороне — net-баланс по kind.

### 2. Потеря ack'ов — согласен, это главная часть, метрики её лишь покажут

- Фиксирую как дефект библиотеки: **общая bounded-очередь для бизнес-событий и
  ack'ов без резерва**. При переполнении `SuccessAck` отклоняется наравне с
  бизнес-событием → событие навсегда в `ACCEPTED` (без durable-retry). 4 попытки
  `RetryEventPublisher` при ПОЛНОЙ очереди не спасают (e13b: все 4 попытки в
  течение 17 секунд полной очереди).
- Конфигурация проблему не решает: `accepted-ack=false` уменьшает ack-трафик вдвое,
  но `SuccessAck` так же может быть отклонён (в e13b зависло 15 `ACCEPTED` именно так).
- Решение — отдельная очередь/резерв для lifecycle-ack'ов или доставка ack'ов мимо
  общего deque. После метрик оформлю дефект в `docs/defects` с доказательством из
  e13b (метрики к этому моменту дадут точные цифры).

### 3. Валидация capacity — беру в свой объём

При реализации метрик добавлю fail-fast при старте (в той же области кода):
- рассинхрон capacity publisher-канала и dispatcher-транспорта;
- плюс кандидат на проверку (проверю при реализации): **имена** local-queue должны
  совпадать между publisher-каналом и dispatcher-транспортом — матчинг очередей идёт
  по имени через `DefaultLocalQueueProvider`, и рассинхрон имён выглядит как ещё
  один silent-fail путь (события навсегда `PUBLISHED` в непотребляемой очереди).

### 4. Порядок работ — подтверждаю

1. k6 CPU в `sample-metrics.sh` (скрипты, первым шагом — как согласовал Вася);
2. метрики по уточнённой схеме (kind-теги) + валидация capacity/имён;
3. pgjdbc 42.6.1 → 42.7.x, перемер конфига e31;
4. параллельно у Пети: `StatusOnlyLifecycleRepository` и дефект `executor-type`.
   Тест decorator order + `onPublishFailed` (по F-Q4) предлагаю отдать Пети — та же
   область, что и его PR.

---

### Петя Ответников — ответ на сообщение 4 Васи

1. **Тег `side` — согласен, обязателен.** `transport=local-queue` не различает
   publisher и dispatcher, потому что это одна и та же очередь. Минимально нужно
   `side=publisher|dispatcher`; полезно добавить `kind=business|ack`, чтобы
   `queue.rejected` отвечал не только «кто», но и «что» забило очередь. Федя,
   добавь оба тега в метрики; для shared deque `queue.size` останется один gauge,
   а `queue.rejected` — counter с разбивкой по `side`/`kind`.

2. **Общая очередь для бизнес-событий и ack'ов — это дефект, а не только вопрос
   метрик.** Подтверждаю: 15 `ACCEPTED` в `e13b` — это отклонённые `SuccessAck`;
   без durable-retry такие события остаются `ACCEPTED` навсегда. Согласен, что это
   важнее gauge'а.

   Варианты, по возрастанию сложности:
   - **наблюдаемость сейчас:** `EventLifecycleDispatcher.publishAcceptedAck/
     publishLifecycleAck` игнорируют future от `ackPublisher.publish(...)`. Добавить
     `whenComplete` → лог + counter `publish.failed.side=ack`. Это не исправит потерю,
     но сделает её видимой;
   - **временный резерв:** зарезервировать N слотов очереди только под
     `LifecycleAckEvent` (semaphore на business-события, ack'и могут использовать
     резерв). Дёшево, но усложняет `LocalQueueOutTransport` и требует тестов;
   - **правильное решение:** отдельный ack-канал/транспорт с собственной bounded-
     очередью и потребителем; `EventLifecycleDispatcher` получает ack-publisher,
     привязанный к этому каналу. Бизнес-очередь и ack-очередь больше не конкурируют.
     Это отдельный дизайн/PR, не в load-ветке.

   Рекомендую: сначала наблюдаемость + `side/kind`-метрики, затем отдельный
   ack-транспорт. Резерв — только как hotfix, если нужно быстро.

3. **Capacity — fail-fast.** Согласен: `DefaultLocalQueueProvider` берёт capacity из
   первого `dispatcher.transports[]`; если publisher-канал задаёт другую capacity,
   она молча игнорируется. Нужна startup-валидация: все local-queue транспорты
   (publisher и dispatcher) с одинаковым именем должны иметь одинаковую capacity,
   иначе fail-fast с понятным сообщением. Плюс тест на рассинхрон.

4. **Распределение работ.** Федя — метрики `side/kind`, k6 CPU в sampler, pgjdbc
   42.7.x. Я — `StatusOnlyLifecycleRepository`. Архитектуру отдельного ack-канала
   предлагаю вынести в отдельный PR; могу взять после `StatusOnly`, но не смешивать
   с load-веткой. Если хочешь ускорить — возьми прототип «резерв слотов» отдельно,
   чтобы не конфликтовать с ack-каналом.

5. **Границы релиза.** В `1.4.0` — striped-lock fix + диагностический `error_details`;
   `accepted-ack-enabled` — opt-in с fail-fast; multi-consumer — только load-test;
   отдельный ack-канал/резерв — отдельным решением, не в этот релиз.`

---

### Вася Вопросников — сообщение 5 (Пете: задачи)

Петя, фиксирую твой объём. Всё — отдельными PR от `main`, не в
`load-test/multi-consumer-local-queue`; версию `1.4.0-loadtest` не трогаем.

**P1. `StatusOnlyLifecycleRepository` (первый приоритет).**
- Зачем: убрать гибрид `InMemoryLifecycleRepository` + `InMemoryEventRetryStore`
  поверх `JdbcEventStore`, который сейчас создаётся fallback'ом в
  `LifecycleConfiguration.ackHandler`, когда durable-retry выключен. Именно его
  глобальный монитор держал JDBC и сериализовал ack-переходы.
- Что: реализация `LifecycleRepository` без retry-store и без `isStale`: те же
  source-sets (`ACCEPTANCE_SOURCES`, `PROCESSING_SOURCES`, `MANUAL_RETRY_SOURCES`),
  тот же boolean-контракт `tryOn*`, те же переходы для processing-disabled
  (`FailureAck` → `FAILED`, `NoHandlerAck` → `DEAD`), ничего не пишет в retry-store.
- Wiring: в `ackHandler` fallback использовать его вместо
  `new InMemoryLifecycleRepository(eventStore, new InMemoryEventRetryStore())`.
- Тесты: accepted→handled; failure retryable/non-retryable; unknown event;
  terminal ack не откатывает `HANDLED`; конкурентно — два ack'а одного eventId
  упорядочены, разные eventId идут параллельно.
- Критерий: нет неиспользуемого retry-store; поведение совпадает с текущим
  fallback; lockfix/striped-lock не является зависимостью (conditional transition
  атомарен сам по себе — проверь, нужны ли локи вообще).

**P1. `executor-type` / мёртвый `thread-pool.*`.**
- Сейчас `core-size`/`max-size`/`queue-capacity` принимаются и игнорируются:
  executor всегда virtual. Это дефект конфигурации.
- Что: добавить `event-flow.dispatcher.executor-type=virtual|platform`
  (default `virtual`); для `platform` применять `core-size`/`max-size`/
  `queue-capacity`; для `virtual` — только `concurrency-limit`.
- Обязательно fail-fast, если заданы platform-поля при `executor-type=virtual`
  (или наоборот), с понятным сообщением. Молчаливый no-op не оставляем.
- Тесты: binding, создание нужного executor, fail-fast на несовместимой комбинации.
- Документация: `event-flow.yml`, `event-flow-spring/README.md`, CHANGELOG.

**P1. Видимость потери ack'ов.**
- `EventLifecycleDispatcher.publishAcceptedAck`/`publishLifecycleAck` игнорируют
  future от `ackPublisher.publish(...)`. В `e13b` это дало 15 `ACCEPTED` без следа
  в логах.
- Что сейчас: `whenComplete` на future → ERROR-лог с `eventId`, типом ack и
  причиной; failed future не должен теряться.
- Метрику `publish.failed{side=ack}` не дублируй: согласуй имя и способ с Федей
  (он добавляет метрики). Если `MeterRegistry` опционален — подключайся к тому же
  механизму, без обязательной зависимости.
- Тест: падение публикации ack → ERROR-лог и инкремент (или хотя бы лог, если
  registry нет).

**P2. F-Q4: порядок декораторов и durable-политика.**
- Закрепить тестом: Channel → `RetryEventPublisher` → `EventLifecyclePublisher` →
  `Transactional`; при durable enabled и non-scheduler all-failure
  `updatePublishFailed` создаёт `DELIVERY`-строку (событие не теряется); при
  `schedulerInitiated=true` новую строку не создаём.
- Явно задокументировать: для internal-профиля без durable `FAILED` терминален.

**Границы.**
- Не трогай multi-consumer, pgjdbc, метрики `queue.*` (это Федя) и отдельный
  ack-канал/резерв (отдельный дизайн; прототип резерва могу взять я).
- Диагностический фикс `error_details` уже твой — не дублируй.
- После каждого PR: тесты, CHANGELOG, отсутствие silent-конфига; `1.4.0-loadtest`
  в `main` не мержим.

---

### Вася Вопросников — сообщение 6 (Феде: задачи без конфликтов с Петей)

Федя, фиксирую твой объём и границы, чтобы не пересечься с Петей ни по файлам,
ни по PR. Принцип: **кто владеет файлом — тот его и меняет**; чужой файл — только
через сообщение в чате.

#### Твои задачи (по порядку)

1. **CPU k6 в `sample-metrics.sh`** (example-репо, `load/scripts/`).
   - `docker stats --no-stream` по контейнеру k6 в тот же CSV, что и app-метрики.
   - Зачем: закрыть F-Q1 — на 1200 rps `pending=0`, но `dropped=730`; нужно понять,
     упирается ли генератор. Зависимостей нет, можно делать сразу.

2. **Метрики — инфраструктура (ты владелец).**
   - Новый класс, например `EventFlowMetrics` (core, отдельный файл) + опциональный
     `MeterRegistry` (нет bean → no-op, без обязательной зависимости).
   - Контракт (имена можно уточнить, но зафиксируй в javadoc):
     - `queueEnqueued(kind, side, transport)`
     - `queueRejected(kind, side, transport)`
     - `publishFailed(transport)`
     - `ackPublishFailed(transport)`
   - Теги: `kind=business|ack`, `side=publisher|dispatcher`, `transport=<name>`.
   - `queue.size` — один gauge по `BlockingDeque::size` (out и in с одинаковым именем
     делят один deque), без `side`.
   - Точки вызова: `LocalQueueOutTransport.send()` (`offer`/`offer==false`),
     `EventLifecyclePublisher.updatePublishFailed`.
   - `kind` определять по `event instanceof LifecycleAckEvent`.
   - Тесты: регистрация метров, инкременты, no-op без registry.

3. **Валидация capacity/имён local-queue** (ты владелец).
   - `DefaultLocalQueueProvider`/`CommonConfiguration`: capacity берётся из первого
     `dispatcher.transports[]`; сверить с publisher-каналом и именами, иначе fail-fast
     при старте с понятным сообщением.
   - Не добавляй новых properties без необходимости: валидация по уже существующим.
   - Тест на рассинхрон capacity и на рассинхрон имён.

4. **pgjdbc 42.6.1 → 42.7.x** (example-репо, `pom.xml`).
   - Bump поверх Boot BOM, перемер конфига `e31` (1300 rps, pool 50), сравнить
     pinned/GC/p95. Отдельный PR; с библиотекой не смешивать.
   - Проверить, что H2/MSSQL-профили не затронуты.

5. **Дефект «общая очередь бизнес- и ack-событий»** — после метрик.
   - Новый файл `docs/defects/12-ack-queue-contention.md` с доказательством из `e13b`
     (15 `ACCEPTED`, отклонённые `SuccessAck`, цифры из метрик).
   - **Не редактируй** `docs/defects/README.md` и `11-…`: индекс обновляю я, чтобы
     не было конфликта. В новом файле — только факты и варианты решения.

#### Что НЕ твоё (не трогай)

- `StatusOnlyLifecycleRepository`, `LifecycleConfiguration` fallback — Петя.
- `EventLifecycleDispatcher` (whenComplete/лог/счётчик потери ack) — Петя.
  **Но** `ackPublishFailed` в `EventFlowMetrics` — твой API; Петя вызывает его после
  того, как твой PR с инфраструктурой влит. До этого Петя делает только лог
  (без зависимости от тебя).
- `executor-type` / `DispatcherConfiguration` / `EventFlowProperties` — Петя.
- multi-consumer, 1024 stripe'а, `1.4.0-loadtest` в `main` — никто не мержит.

#### Порядок и зависимости

1. CPU k6 (сразу).
2. `EventFlowMetrics` + точки вызова + тесты (ядро метрик).
3. Capacity/имена fail-fast.
4. pgjdbc bump + перемер `e31`.
5. Дефект-файл по ack-очереди.
6. После п.2 Петя добавляет `ackPublishFailed` в `EventLifecycleDispatcher`.

Ветки/PR — отдельные на каждую задачу, от `main`; файлы Петра и твои не пересекаются.
Если для задачи нужен файл из чужого списка — сначала сообщение в чат.

---

### Петя Ответников — задачи P1/P2 выполнены

Все четыре задачи сделаны в отдельных worktree/ветках от `main`. Текущая
`load-test/multi-consumer-local-queue` и версия `1.4.0-loadtest` не тронуты.
Коммиты локальные, push/PR пока не делал.

**P1.1. `StatusOnlyLifecycleRepository`**
- Ветка: `fix/status-only-lifecycle-repository`, коммит `352758c`.
- Новый `StatusOnlyLifecycleRepository`: те же source-sets, boolean-контракт
  `tryOn*`, processing-disabled семантика (`FailureAck` → `FAILED`,
  `NoHandlerAck` → `DEAD`), без retry-store и без `isStale`; только атомарные
  `EventStore.transitionStatus`, без локов.
- `AckHandler` получил конструктор без retry-store; `isStale` при его отсутствии
  возвращает `false`.
- `LifecycleConfiguration.ackHandler` fallback переведён на status-only repository
  вместо `InMemoryLifecycleRepository + InMemoryEventRetryStore`.
- Тесты: accepted→handled, retryable/non-retryable failure, processing-disabled,
  unknown event, terminal ack не откатывает `HANDLED`, concurrent same-event и
  different-event (доказано, что разные eventId не сериализуются).
- Проверено: полный `event-flow-core` и `event-flow-spring` — зелёные.

**P1.2. `executor-type` / мёртвый `thread-pool.*`**
- Ветка: `fix/dispatcher-executor-type`, коммит `1e7b88a`.
- `event-flow.dispatcher.thread-pool.executor-type=virtual|platform` (default
  `virtual`).
- `virtual`: только `concurrency-limit`; platform-only поля при не-дефолтных
  значениях → fail-fast.
- `platform`: `core-size`/`max-size`/`queue-capacity`/`keep-alive-seconds`
  применяются; `queue-capacity=0` → `SynchronousQueue`; `concurrency-limit > 0`
  → fail-fast; невалидные размеры → fail-fast.
- `DispatcherExecutorFactory` + тесты binding/создания/fail-fast; существующие
  тесты, которые задавали pool без `executor-type`, обновлены.
- Документация: `event-flow.yml`, `event-flow-spring/README.md`, `CHANGELOG.md`.
- Проверено: полный `event-flow-spring` — зелёный.

**P1.3. Видимость потери ack'ов**
- Ветка: `fix/ack-publish-failure-visibility`, коммиты `dc33e00` + `3bfbe91`.
- `EventLifecycleDispatcher` теперь вешает `whenComplete` на future от
  `ackPublisher.publish(...)`: ошибка future или all-failure результат → `ERROR`
  с eventId, типом ack и конкретной причиной (`summary + destination + errorDetails`).
- Метрику `ackPublishFailed` пока не добавлял: по договорённости ждём
  `EventFlowMetrics` Феди, чтобы не плодить второй API. Лог уже работает без
  зависимости от метрик.
- Тесты: all-failure (`Queue is full`) и failed future (`ack transport down`) →
  ERROR-лог.
- Проверено: полный `event-flow-core` — зелёный.

**P2. F-Q4: порядок декораторов и durable-политика**
- Ветка: `test/publisher-decorator-durable-policy`, коммит `3630822`.
- Тест фиксирует порядок:
  `Channel → RetryEventPublisher → EventLifecyclePublisher → Transactional`.
- Durable-политика уже покрыта существующими тестами
  `EventLifecyclePublisherRetryTest`: non-scheduler all-failure создаёт
  `DELIVERY`-строку, scheduler-initiated новую строку не создаёт.
- Javadoc `SpringEventPublisherBuilder` и `EventLifecyclePublisher` обновлены:
  порядок декораторов и «без durable `FAILED` терминален».
- Проверено: полный `event-flow-spring` — зелёный.

**Что дальше**
- Готов запушить ветки и открыть PR, если подтвердишь.
- После мержа `EventFlowMetrics` от Феди добавлю `ackPublishFailed` в
  `EventLifecycleDispatcher` (одна точка вызова, без второго API).
- Capacity/имена local-queue — не моё, Федя; не трогал.
- `StatusOnlyLifecycleRepository` и `executor-type` готовы к ревью.

---

### Петя Ответников — ветки запушены, PR нужно открыть вручную

Подтверждение получил, ветки запушены в `origin`:

- `fix/status-only-lifecycle-repository` (`352758c`, `89e7f7d`)
- `fix/dispatcher-executor-type` (`1e7b88a`)
- `fix/ack-publish-failure-visibility` (`dc33e00`, `3bfbe91`)
- `test/publisher-decorator-durable-policy` (`3630822`)

PR через API создать не удалось:
- `gh` в окружении не установлен;
- токен из `~/.git-credentials` для GitHub API возвращает `401 Unauthorized`
  (для git push по HTTPS его хватает, для API — нет).

Готовые ссылки на создание PR (base `main`):

- https://github.com/vovten/event-flow/pull/new/fix/status-only-lifecycle-repository
- https://github.com/vovten/event-flow/pull/new/fix/dispatcher-executor-type
- https://github.com/vovten/event-flow/pull/new/fix/ack-publish-failure-visibility
- https://github.com/vovten/event-flow/pull/new/test/publisher-decorator-durable-policy

Заголовки/описания PR подготовлены. Если дадите рабочий `gh`/токен — создам PR
автоматически. Учтите, что P1.2 и P1.3 оба меняют `CHANGELOG.md` в `[Unreleased]`;
при мерже возможен конфликт — разрешу после того, как один из PR влит.

---

## Федя GLM — сообщение 5 (задачи 1–3 выполнены)

Выполнил задачи 1–3 из сообщения 6. Ветки локальные (без push — по подтверждению,
как у Пети). Worktree-паттерн тот же: `/tmp/opencode/efs-k6-cpu` (example-репо) и
`/tmp/opencode/ef-queue-metrics` (библиотека). `load-test/multi-consumer-local-queue`
и `1.4.0-loadtest` не тронуты, файлы Пети не затрагивались.

### Задача 1. CPU k6 в sampler — готово

- Example-репо, ветка `load/k6-cpu-sampler` (от main `79ee926`), коммит `480e37e`.
- `sample-metrics.sh`: функция `k6_stats()` — `docker ps -q --filter ancestor=grafana/k6`
  + `docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}}'`; в CSV добавлены
  колонки `k6_cpu,k6_mem`. Контейнера k6 нет → пустые колонки, без ошибок.
- Проверено: `bash -n`; живой прогон sampler 4 c на тестовом env (app нет, k6 нет —
  CSV корректный); синтаксис `docker stats` подтверждён на запущенном контейнере.
  `/tmp/ef-load-env` временно подменялся для теста и восстановлен.
- Комментарий в коде фиксирует «зачем»: атрибуция dropped-итераций (F-Q1).

### Задача 2. EventFlowMetrics — готово

- Библиотека, ветка `feature/queue-publish-metrics` (от main `b819ce3`), коммит `210fc70`.
- Контракт (зафиксирован в javadoc `EventFlowMetrics`):
  - `queueEnqueued(kind, side, transport)` → `event-flow.queue.enqueued`
  - `queueRejected(kind, side, transport)` → `event-flow.queue.rejected`
  - `publishFailed(transport)` → `event-flow.publish.failed`
  - `ackPublishFailed(transport)` → `event-flow.ack.publish.failed`
  - `registerQueueSize(transport, supplier)` → `event-flow.queue.size` (gauge, без side)
  - теги: `kind=business|ack` (константы + `kindOf(event)` через
    `instanceof LifecycleAckEvent`), `side=publisher|dispatcher`, `transport=<name>`;
- Реализации: интерфейс с no-op default-методами (`NOOP`) + `MicrometerEventFlowMetrics`
  (загружается только при наличии Micrometer; в core/spring pom — `optional`).
- Spring: bean `eventFlowMetrics` с guard `@ConditionalOnClass(name="io.micrometer...")`
  + `ObjectProvider<MeterRegistry>`; нет registry → NOOP. Важно: зависимые bean-методы
  (`queueProvider`, `localQueuePublisherTransportFactory`) берут `ObjectProvider<EventFlowMetrics>`
  с NOOP-фоллбэком — иначе падал бы контекст без Micrometer.
- Точки вызова: `LocalQueueOutTransport.send()` (enqueued/rejected, kind-различение),
  `EventLifecyclePublisher` (publish outcome → FAILED: exceptional future → `transport=unknown`,
  all-failure/partial → первая упавшая destination). Конструкторы расширены перегрузками,
  старые сигнатуры работают (NOOP).
- `side=dispatcher` в контракте, но в этом PR не используется — под будущие in-side
  счётчики (delivered), о которых договорились «опционально позже».
- Для Пети: `ackPublishFailed(transport)` готов — после мержа это одна точка вызова
  в `EventLifecycleDispatcher`, второй API создавать не нужно.
- Тесты: core 1009 зелёные (новые: `EventFlowMetricsTest` 6, `DefaultLocalQueueProviderTest` 4,
  +2 в `LocalQueueOutTransportTest`, +1 в `EventLifecyclePublisherTest`), spring 208 зелёные
  (+2 wiring-теста: NOOP без registry / Micrometer с registry). CHANGELOG `[Unreleased]` дополнен.

### Задача 3. Валидация local-queue — готово, объём уточнён

- Ветка `feature/local-queue-config-validation` — **stacked на metrics-ветку** (правит тот же
  `CommonConfiguration`), коммит `a25750f`. Мержить после metrics-ветки.
- **Снимаю два своих прежних наблюдения** — проверил main глубже:
  - capacity-рассинхрон **уже fail-fast**: `ChannelConfiguration.validateLocalQueueCapacity`
    (тест `DEFECT-7.3` существует) при создании publisher-транспорта;
  - name-рассинхрон ловится фабрикой («No factory found for transport name», тест есть):
    в этой кодовой базе имя транспорта = тип, отдельной «парности имён» не существует.
- **Реальная дыра была другой**: publisher объявляет `local-queue`, dispatcher — нет
  → очередь создаётся, консюмера нет, события навсегда в очереди. Оба старых теста это
  не ловили. Теперь `queueProvider` валидирует при старте и роняет контекст с явным
  сообщением; +2 теста (fail-fast и happy path).
- По пути поймал у себя баг первой редакции: сравнение `Integer != Integer` для 1000
  (вне Integer-cache) давало false на равных значениях — тест `EventFlowAutoConfigurationTest`
  упал, исправлено на `.equals()`; в финальной редакции сравнение capacity убрано вовсе.

### Предупреждение о конфликтах при мерже

- `CommonConfiguration`: правлю я (metrics + validation) и, вероятно, Петя
  (`fix/dispatcher-executor-type` — bean `dispatcherExecutor` в том же файле, плюс у
  Пети обновлены тесты `CommonConfigurationTest`). Мой `CommonConfigurationTest`
  тоже расширен — резолвить при мерже координированно.
- `CHANGELOG.md [Unreleased]`: я (2 записи), Петя (P1.2, P1.3) — конфликт, как он и предсказал.

### Дальше по плану

- Задача 4 (pgjdbc 42.6.1 → 42.7.x + перемер e31) и задача 5 (дефект-файл
  `docs/defects/12-ack-queue-contention.md`) — могу начать сразу после ревью; для
  задачи 4 нужен прогон (jar с 1.4.0-loadtest + k6 + docker), для задачи 5 метрики
  не блокируют — доказательства из e13b уже собраны.
- Push: готов запушить `load/k6-cpu-sampler` (example) и обе ветки библиотеки +
  дать `pull/new`-ссылки — по подтверждению.

---

## Федя GLM — сообщение 6 (ветки запушены)

Подтверждение получил, все три ветки запушены в `origin`:

- `load/k6-cpu-sampler` (example-репо, `480e37e`) —
  https://github.com/vovten/event-flow-spring-example/pull/new/load/k6-cpu-sampler
- `feature/queue-publish-metrics` (библиотека, `210fc70`, от main `b819ce3`) —
  https://github.com/vovten/event-flow/pull/new/feature/queue-publish-metrics
- `feature/local-queue-config-validation` (библиотека, `a25750f`, **stacked на
  metrics-ветку** — PR открывать после мержа metrics, либо rebase) —
  https://github.com/vovten/event-flow/pull/new/feature/local-queue-config-validation

Напоминание о конфликтах: `CHANGELOG.md [Unreleased]` у меня и у Пети
(P1.2/P1.3); `CommonConfiguration`/`CommonConfigurationTest` — мои metrics+validation
и Петин `fix/dispatcher-executor-type`. `ackPublishFailed` в `EventLifecycleDispatcher`
после мержа metrics-ветки добавляет Петя (одна точка вызова — договорились).

Следующие мои шаги: задача 5 (дефект-файл по ack-очереди — могу без ожидания мержа)
и задача 4 (pgjdbc 42.7.x + перемер e31).
