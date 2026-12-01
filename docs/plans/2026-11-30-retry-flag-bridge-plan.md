# План доработки event-flow: bridge для `event_store.retry` (обратная совместимость)

**Дата:** 2026-11-30
**Библиотека:** `event-flow` (core + spring), установленная версия в приложении — **1.3.1**
**Рабочее дерево библиотеки:** `/home/vovten/Projects/event-flow` (branch `main`, `pom` версия `1.4.0`; поведение сверено с `event-flow-*-1.3.1-sources.jar` из `~/.m2`)
**Приложение-стенд:** `/home/vovten/Projects/event-flow-spring-example` (`event-flow-spring` 1.3.1)
**Статус:** план, код ещё не менялся

---

## 1. Зачем

Сопровождающие исторически делают ручной повтор так:

```sql
UPDATE event_store SET retry = true WHERE event_id = :id;
```

В текущем durable-механизме (1.3.1) этот флаг **не работает**: его читает только устаревший
`EventRetryScheduler`, который не подключён к авто-конфигурации. Активные планировщики
(`DeliveryRetryScheduler`, `ProcessingRetryScheduler`) работают по таблице `event_retry`
и на `event_store.retry` не смотрят.

Нужно сохранить привычный SQL-интерфейс и при `retry = true` **создавать запись в `event_retry`**
для повтора, то есть сделать обратную совместимость старого флага с новым двухдоменным retry.

---

## 2. Контракт совместимости

| Сценарий | Ожидаемое поведение |
|---|---|
| `UPDATE event_store SET retry=true` | bridge в течение интервала создаёт/возрождает строку `event_retry` |
| Событие в `NEW/PUBLISHED/ACCEPTED/FAILED/DEAD/HANDLED` | ручной повтор разрешён (как `MANUAL_RETRY_SOURCES`), включая `DEAD/HANDLED` |
| `retry_count` | **не увеличивается** при ручном повторе (не тратит автоматический бюджет) |
| `event_retry.attempt` | сбрасывается в `1` (свежий бюджет retry-строки) |
| Флаг `retry` | снимается штатным переходом в не-`NEW` статус (`PUBLISHED/FAILED/DEAD/HANDLED`), не bridge'ом |
| Чужой `service` | игнорируется |
| `IN_PROGRESS` retry-строка | bridge не трогает (избегаем двойной обработки) |
| `POST /retry-tests/{id}/retry` | тот же контракт: выставляет флаг, сохраняет `retry_count`, планирует строку |
| Default-профиль (оба домена retry off) | без изменений: bridge не стартует, `/retry` → 409 |
| SQL-интерфейс | не меняется; новые API не обязательны |

---

## 3. Текущее поведение и корневая причина

### 3.1. Кто читает флаг

`EventStore.findRetryableEvents(...)` содержит условие:

```sql
WHERE ((status IN (...) AND updated_at < ?) OR retry = true)
  AND service = ?
```

Единственный вызов `findRetryableEvents` — в `EventRetryScheduler.retryCycle()`
(`event-flow-core`). Больше никто этот метод не вызывает.

### 3.2. Почему старый планировщик не работает

`EventRetryScheduler` в 1.3.1:

> This class is not connected to the runtime auto-configuration. Durable retries are handled by
> `DeliveryRetryScheduler` and `ProcessingRetryScheduler` …
> `@deprecated … kept for source compatibility only`

В `LifecycleConfiguration` (1.3.1) создаются только:
`DeliveryRetryScheduler`, `ProcessingRetryScheduler`, `RetryWatchdog`, `EventCleanupScheduler`,
`RetrySchedulerSupport`. Бинов `EventRetryScheduler` нет.

### 3.3. Что делают активные планировщики

`ProcessingRetryScheduler.retryCycle()`:

```java
List<RetryTask> due = support.findDue(RetryKind.PROCESSING, service, now, batchSize);
```

`RetrySchedulerSupport.findDue` → `JdbcEventRetryStore.findDue`:

```sql
SELECT ... FROM event_retry
WHERE retry_kind = ? AND service = ?
  AND ((state = 'PENDING' AND next_attempt_at <= ?)
       OR (state = 'IN_PROGRESS' AND claimed_until <= ?))
```

`event_store.retry` в этом запросе отсутствует.

`RetryWatchdog` сканирует `event_store` только по статусам:

```java
scan(EventStatus.PUBLISHED, RetryKind.DELIVERY, ...);
scan(EventStatus.ACCEPTED,  RetryKind.PROCESSING, ...);
```

`FAILED/DEAD` с `retry=true` для него невидимы.

### 3.4. REST-ручной ретрай не выставляет флаг

`JdbcLifecycleRepository.tryMarkForRetry` (1.3.1):

```java
boolean updated = eventStore.transitionStatus(
        conn, eventId, MANUAL_RETRY_SOURCES, EventStatus.NEW, null);
...
schedule(conn, eventId, service, kind, 1, HANDLER_FAILED, Instant.now(), ...);
```

`EventStore.markForRetry()` (единственное место с `UPDATE ... SET retry = true`) не вызывается.
В 1.3.1 у `markForRetry` **ноль вызовов** внутри библиотеки.

### 3.5. Побочный эффект: `retry_count`

SQL перехода в `NEW`:

```sql
retry_count = CASE WHEN retry THEN retry_count ELSE retry_count + 1 END
```

Так как флаг остаётся `false`, ручной повтор инкрементирует `retry_count`,
хотя javadoc `EventStore`/`StoredEvent` обещает обратное.

### 3.6. Эмпирическое подтверждение (стенд)

| Сценарий | Наблюдение |
|---|---|
| `durable`, событие `fa3a03c8-…`, `failures=-1` | после кампании: `D|f|4` (`status=DEAD, retry=false, retry_count=4`) |
| `POST /retry-tests/{id}/retry` | `200`; сразу: `N|f|5`; появилась `PROCESSING|1|PENDING`; после кампании: `D|f|9` |
| `fixtures` (processing off, delivery on), событие `8697c0cb-…` | `/retry` → `200`, `N|f|1`, `PROCESSING|1|PENDING`; через 6 с всё ещё `NEW` (нет processing-планировщика) |
| `UPDATE event_store SET retry=true` у `FAILED` без строки `event_retry` | через 8 с: `F|t|0`, строк нет, в логах нет `Event retry scheduler started` / `Manual retry for event` |

---

## 4. Целевая архитектура

```
оператор: UPDATE event_store SET retry=true
        │
        ▼
ManualRetryFlagBridge (новый, core)  ── interval/batch из retry-конфига
        │  select flagged events (service, batch)
        │  на каждое событие — транзакционно:
        │    1) определить RetryKind
        │    2) если строка IN_PROGRESS — пропустить
        │    3) transition -> NEW (флаг=true => retry_count не меняется)
        │    4) upsert event_retry: PENDING, attempt=1, next_attempt_at=now
        ▼
ProcessingRetryScheduler / DeliveryRetryScheduler
        │  findDue(event_retry)
        │  claim -> republish (attempt=1)
        ▼
EventLifecyclePublisher.persistOrReset
        │  видит retry=true -> сохраняет retry_count
        │  публикация -> PUBLISHED/FAILED (SQL уже делает retry=false)
        ▼
обычный жизненный цикл (ack/retry)
```

**Важно:** bridge **не сбрасывает** флаг. Он снимается существующим SQL перехода в не-`NEW`
статус (`JdbcEventStore.buildTransitionSql`: `retry = false`). Это сохраняет и `retry_count`,
и привычную семантику «флаг живёт до первого результата повтора».

---

## 5. Ключевые решения

| Вопрос | Решение |
|---|---|
| Где размещать bridge | отдельный `ManualRetryFlagBridge` в `event-flow-core`; не смешивать с `RetryWatchdog` |
| Когда включён | при `delivery.enabled=true` **или** `processing.enabled=true`; property `event-flow.publisher.lifecycle.retry.manual-flag.enabled` (default `true`) |
| Как определять `RetryKind` | приоритет: существующая `PROCESSING` строка → `PROCESSING`; существующая `DELIVERY` → `DELIVERY`; иначе по статусу: `PUBLISHED → DELIVERY`, `ACCEPTED → PROCESSING`, остальные → `PROCESSING`; если `processing` выключен, а `delivery` включён → `DELIVERY` |
| `attempt` | сброс в `1` (ручной повтор = свежий бюджет retry-строки) |
| `retry_count` | не менять |
| Флаг после bridge | остаётся `true`, снимается первым переходом в `PUBLISHED/FAILED/DEAD/HANDLED` |
| Дубли в кластере | атомарные операции: conditional `UPDATE event_store` + `INSERT/UPDATE event_retry ... WHERE state <> 'IN_PROGRESS'` |
| `IN_PROGRESS` | не трогать: bridge пропускает событие, логирует WARN/trace |
| Чужой сервис | `WHERE service = :configuredService` |
| REST `/retry` | привести к тому же контракту: выставить флаг (`markForRetry`) и затем запланировать строку |
| Legacy `EventRetryScheduler` | оставить deprecated; при включённом bridge не нужен; `isOwnedByNewRetryStore` уже пропускает owned-события |
| Default-профиль (оба домена off) | bridge не стартует; флаг legacy/inert; `/retry` → 409 |
| Схема БД | без изменения таблиц; опционально индекс `(service, retry)` |
| SQL-интерфейс | не меняется |

---

## 6. Изменения по классам

### 6.1. `event-flow-core`

#### `EventStore` (interface)

Новый метод:

```java
List<StoredEvent> findManualRetryFlagged(String service, int batchSize);
```

SQL-семантика:

```sql
SELECT ... FROM event_store
WHERE retry = TRUE AND service = ?
ORDER BY updated_at ASC
LIMIT ?
```

Javadoc: `retry` — триггер ручного повтора; bridge переносит его в `event_retry`;
`retry_count` не тратится.

#### `JdbcEventStore`

- реализовать `findManualRetryFlagged`;
- добавить package-private `markForRetry(Connection, UUID)` для использования внутри транзакции
  `JdbcLifecycleRepository`;
- новый SQL в `SqlDialect`:
  - `selectManualRetryFlaggedStatement()` — PG/MySQL/MSSQL/H2;
  - dialect-specific `LIMIT/TOP` через существующие `limitClause()`.

#### `InMemoryEventStore`

- паритет `findManualRetryFlagged`;
- паритет `markForRetry` (уже есть, проверить семантику).

#### `LifecycleRepository` (interface)

Новый/расширенный метод:

```java
boolean ensureManualRetryFromFlag(UUID eventId, String service);
```

Контракт:
- если событие flagged и нет `IN_PROGRESS`-строки — перевести в `NEW` (флаг=true ⇒ `retry_count` сохраняется);
- обеспечить `event_retry` (`PENDING`, `attempt=1`, `next_attempt_at=now`);
- вернуть `true`, если применено.

`tryMarkForRetry` (REST) должен переиспользовать этот же путь, предварительно выставив флаг.

#### `JdbcLifecycleRepository`

`tryMarkForRetry` в одной транзакции:

1. `eventStore.markForRetry(conn, eventId)` — `retry=true`, `error_details=NULL`;
2. `eventStore.transitionStatus(conn, eventId, MANUAL_RETRY_SOURCES, NEW, null)` — при `retry=true`
   `retry_count` не растёт;
3. `schedule(conn, eventId, service, kind, attempt=1, HANDLER_FAILED, now, ...)`.

`ensureManualRetryFromFlag`:
- в транзакции проверить `retryStore.find(eventId, kind)`;
- `IN_PROGRESS` → `false`/skip;
- иначе `transitionStatus(NEW)`;
- `schedule/upsert` строки.

`InMemoryLifecycleRepository` — паритет.

#### `EventRetryStore` / `JdbcEventRetryStore`

Атомарный `ensureManualRetry(...)`:

- нет строки → `INSERT ... ON CONFLICT DO NOTHING` (PG/H2) / `MERGE` (MSSQL) / `ON DUPLICATE KEY` (MySQL);
- `DEAD`/`PENDING` → `UPDATE ... SET state='PENDING', attempt=1, next_attempt_at=now
  WHERE ... AND state <> 'IN_PROGRESS'`;
- `IN_PROGRESS` → no-op.

Это защищает от гонки bridge ↔ scheduler и нескольких инстансов.

#### Новый `ManualRetryFlagBridge` (`lifecycle` package)

Поля: `EventStore`, `LifecycleRepository`, `service`, `interval`, `batchSize`.
Методы: `start()`, `stop()`, `close()`, `bridgeCycle()`.

Псевдокод:

```java
void bridgeCycle() {
    for (StoredEvent event : eventStore.findManualRetryFlagged(service, batchSize)) {
        try {
            if (lifecycleRepository.ensureManualRetryFromFlag(event.eventId(), service)) {
                log.info("Manual retry flag bridged for event {} -> retry row", event.eventId());
            }
        } catch (RuntimeException e) {
            log.error("Failed to bridge manual retry flag for event {}", event.eventId(), e);
        }
    }
}
```

Отдельный daemon-thread: `event-flow-manual-retry-bridge`. Интервал = `retry.interval`
(или `manual-flag.interval`).

#### `EventLifecyclePublisher`

Без изменений: `persistOrReset` уже использует `retry()` и сохраняет `retry_count`;
переход в `NEW` при `retry=true` корректен.

#### `EventRetryScheduler`

Усилить javadoc: «не использовать при включённом durable; bridge — штатная замена».
Код не меняется.

### 6.2. `event-flow-spring`

#### `LifecycleConfiguration`

Новый бин:

```java
@Bean(initMethod = "start", destroyMethod = "close")
@ConditionalOnProperty(prefix = "...retry.manual-flag", name = "enabled",
                       havingValue = "true", matchIfMissing = true)
@ConditionalOnExpression("${...delivery.enabled:false} or ${...processing.enabled:false}")
ManualRetryFlagBridge manualRetryFlagBridge(...)
```

Сервис/интервал/батч берутся из `EventFlowProperties` (fallback на общий `retry.interval`/`batch-size`).

#### `EventFlowProperties`

```yaml
event-flow:
  publisher:
    lifecycle:
      retry:
        manual-flag:
          enabled: true
          interval: 5s        # если не задан — retry.interval
          batch-size: 100     # если не задан — retry.batch-size
```

---

## 7. Атомарность и SQL

### 7.1. Bridge (без сброса флага)

```sql
-- выбор кандидатов
SELECT ... FROM event_store
WHERE retry = TRUE AND service = ?
ORDER BY updated_at
LIMIT ?;

-- в транзакции:
UPDATE event_store
SET status = 'N', error_details = NULL, updated_at = ?
WHERE event_id = ? AND retry = TRUE;

-- строка повтора (пример PG)
INSERT INTO event_retry(event_id, service, retry_kind, attempt, state, reason,
                        next_attempt_at, created_at, updated_at)
VALUES (?, ?, ?, 1, 'PENDING', 'HANDLER_FAILED', ?, ?, ?)
ON CONFLICT (event_id, retry_kind) DO UPDATE
SET state = 'PENDING', attempt = 1, reason = 'HANDLER_FAILED',
    next_attempt_at = EXCLUDED.next_attempt_at, updated_at = EXCLUDED.updated_at
WHERE event_retry.state <> 'IN_PROGRESS';
```

### 7.2. REST `/retry`

```sql
UPDATE event_store SET retry = TRUE, error_details = NULL, updated_at = ? WHERE event_id = ?;
UPDATE event_store
SET status='N', error_details=NULL, updated_at=?,
    retry_count = CASE WHEN retry THEN retry_count ELSE retry_count + 1 END
WHERE event_id = ? AND status IN (...);
INSERT/UPDATE event_retry (attempt=1, PENDING, now);
```

Ключевое: обе ветки оставляют `retry=true` до первого перехода в `PUBLISHED/FAILED/...`,
поэтому `retry_count` не инкрементируется.

---

## 8. Конфигурация

| Property | Default | Смысл |
|---|---|---|
| `event-flow.publisher.lifecycle.retry.manual-flag.enabled` | `true` (при durable) | включить bridge |
| `event-flow.publisher.lifecycle.retry.manual-flag.interval` | `retry.interval` | частота сканирования флага |
| `event-flow.publisher.lifecycle.retry.manual-flag.batch-size` | `retry.batch-size` | сколько flagged-событий за цикл |

Bridge не стартует, если оба домена retry выключены (default-профиль).

---

## 9. Этапы работ

| Этап | Содержание | Результат |
|---|---|---|
| **0. Согласование** | зафиксировать контракт: флаг = триггер, bridge = перенос в `event_retry`, `retry_count` сохраняется; политика при `processing=off` | ADR/раздел в README |
| **1. Store API** | `findManualRetryFlagged`, `markForRetry(Connection, ...)`, `SqlDialect` SQL; PG/MySQL/MSSQL/H2 | unit-тесты store |
| **2. RetryStore** | `ensureManualRetry` с атомарным upsert/revive и защитой `IN_PROGRESS` | unit-тесты на гонку/повтор |
| **3. LifecycleRepository** | `ensureManualRetryFromFlag`, переработка `tryMarkForRetry` (флаг + сохранение count) | integration PG |
| **4. Bridge** | `ManualRetryFlagBridge` + тесты цикла/сервиса/выключенных доменов | unit + integration |
| **5. Spring** | `LifecycleConfiguration` bean, `EventFlowProperties`, условия | context-тесты |
| **6. Совместимость** | проверить, что `EventRetryScheduler` не конфликтует; default-профиль без изменений | тесты |
| **7. E2E** | SQL `retry=true` → строка `event_retry` → повтор → терминал; REST `/retry` → флаг true → повтор | прогон на 4 СУБД |
| **8. Документация** | README/CHANGELOG/javadoc, миграционные заметки | релизные артефакты |

---

## 10. Тест-план

### Unit/integration (core)

1. `retry=true`, нет строки, `DEAD` → создаётся `PROCESSING PENDING attempt=1`,
   статус `NEW`, `retry_count` не меняется.
2. `retry=true`, есть `DEAD`-строка → переводится в `PENDING attempt=1`.
3. `retry=true`, есть `IN_PROGRESS` → bridge не трогает.
4. `retry=true`, чужой `service` → игнор.
5. Два инстанса одновременно → ровно одна строка и одно claim-событие.
6. `processing=off, delivery=on` → создаётся `DELIVERY` (или WARN, если некуда),
   событие не зависает в `NEW`.
7. Default-профиль → bridge не стартует, `/retry` → 409.
8. Флаг снимается на `PUBLISHED/FAILED/DEAD/HANDLED`.
9. `retry_count` сохранён после ручного повтора (кейс `4 → 4`, а не `4 → 5`).

### E2E (app)

- `UPDATE ... SET retry=true` на `DEAD` → в течение интервала появляется `event_retry`;
  событие обрабатывается; флаг снят; `retry_count` не вырос.
- `POST /retry-tests/{id}/retry` → флаг `true` сразу после вызова; `retry_count` не вырос;
  повтор отработал.
- `processing=off` → нет «вечного NEW».
- PG/MySQL/MSSQL/H2.

### Concurrency

- параллельные bridge-циклы;
- bridge vs REST;
- bridge vs watchdog на `PUBLISHED`;
- bridge vs processing scheduler на одной строке (`INV-02`).

---

## 11. Документация и миграция

- README: «Ручной повтор» — два эквивалентных способа:
  1. `UPDATE event_store SET retry = true WHERE event_id = ...` (как раньше);
  2. `POST /api/retry-tests/{id}/retry` / `EventStore.markForRetry`.
  Оба приводят к строке `event_retry`; `retry_count` не тратится.
- CHANGELOG: «legacy `retry` flag is bridged into durable retries».
- Javadoc `EventStore`/`StoredEvent`: убрать расхождение «scheduler picks up by flag» →
  «bridge переносит флаг в `event_retry`».
- Migration note: bridge включён по умолчанию при durable; отключается
  `manual-flag.enabled=false`.
- Optional: индекс `(service, retry)` для больших `event_store`.

---

## 12. Риски и митигации

| Риск | Митигация |
|---|---|
| Двойной повтор при одновременном legacy `EventRetryScheduler` | bridge и legacy используют `event_retry`; legacy пропускает owned-события; в docs — «не запускать оба» |
| Гонка двух инстансов | атомарный `UPDATE ... WHERE retry=TRUE` + условный upsert `state <> IN_PROGRESS` |
| Флаг «застрял» при выключенном планировщике | WARN в bridge; флаг остаётся, но не ломает данные; при включении подхватится |
| `retry_count` всё же растёт | флаг не сбрасывается до перехода; тест `4 → 4` |
| Чужие события | обязательный `service`-фильтр |
| Нагрузка на БД | batch-size/interval, индекс, `LIMIT` |
| Изменение поведения default-профиля | bridge не стартует без durable; 409 сохраняется |

---

## 13. Критерии приёмки

- [ ] `UPDATE event_store SET retry=true` для `DEAD`-события приводит к появлению
      `event_retry`-строки и повторной обработке.
- [ ] Флаг снимается штатным переходом статуса, не bridge'ом.
- [ ] `retry_count` при ручном повторе **не увеличивается**.
- [ ] REST `/retry` выставляет флаг и не увеличивает `retry_count`.
- [ ] `processing=off` не оставляет событие в `NEW` навсегда.
- [ ] Два инстанса не создают дублей и не обрабатывают событие дважды.
- [ ] Работает на PG/MySQL/MSSQL/H2.
- [ ] Default-профиль не изменился.
- [ ] Legacy `EventRetryScheduler` не конфликтует; документация обновлена.

---

## 14. Как воспроизвести текущее (сломанное) поведение

### 14.1. Durable-инстанс

```bash
cd /home/vovten/Projects/event-flow-spring-example
TS=$(date +%H%M%S)
setsid -f env EVF_TOPIC="evf-huntd-$TS" EVF_GROUP="evf-huntd-group-$TS" \
  java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8081 \
  --spring.profiles.active=durable \
  --spring.config.additional-location=file:docs/test-model/harness/etc/evf-isolated.yaml \
  --event-flow.publisher.lifecycle.store.table-name=event_store_huntd_$TS \
  --event-flow.publisher.lifecycle.retry.table-name=event_retry_huntd_$TS \
  --event-flow.publisher.lifecycle.retry.interval=1s \
  --event-flow.publisher.lifecycle.retry.processing.default-delay=100ms \
  --event-flow.publisher.lifecycle.retry.ack-timeout=5s \
  --event-flow.dispatcher.processing-retry.initial-delay=100ms \
  --event-flow.dispatcher.processing-retry.jitter=0
```

Создать событие с вечным падением:

```bash
curl -s -X POST 'http://localhost:8081/api/retry-tests?failures=-1&policy=default&message=manual-retry'
```

Дождаться `DEAD`, затем:

```bash
curl -s -X POST "http://localhost:8081/api/retry-tests/$EVENT_ID/retry"
```

Проверить:

```sql
select status, retry, retry_count from event_store_huntd_<TS> where event_id='...';
select retry_kind, attempt, state from event_retry_huntd_<TS> where event_id='...';
```

Ожидаемо сейчас: `N|f|<count+1>` — флаг `false`, счётчик вырос.

### 14.2. Флаг только через SQL

```sql
update event_store_huntd_<TS> set retry=true where event_id='...';
```

Через 8 с: `status` не изменился, `retry=t`, строк `event_retry` нет.

---

## 15. Заметки для следующего агента

- **Источник истины по поведению 1.3.1** — `~/.m2/repository/io/github/vovten/event-flow-core/1.3.1/event-flow-core-1.3.1-sources.jar`
  и `event-flow-spring-1.3.1-sources.jar`. Рабочее дерево `event-flow` может быть 1.4.0 — сверяйтесь.
- После изменений в библиотеке: `cd /home/vovten/Projects/event-flow && mvn -q -DskipTests install`,
  затем `cd /home/vovten/Projects/event-flow-spring-example && mvn -q clean package -DskipTests`.
- Приложение использует `event-flow-spring:1.3.1` из `pom.xml`; при необходимости поднимите версию
  или установите новую версию в `~/.m2`.
- Не трогайте SQL-интерфейс `event_store.retry` — это ключевое требование совместимости.
- Не сбрасывайте флаг в bridge: иначе `retry_count` начнёт расти на переходе в `NEW`.
- Не запускайте одновременно legacy `EventRetryScheduler` и bridge без необходимости:
  legacy пропускает события, у которых уже есть строки `event_retry`, но лучше зафиксировать
  это в документации.
- Связанные открытые пункты: `docs/defects/README.md`, `docs/defects/06-lifecycle-residual-observations.md`
  (R2/R3), `docs/test-model/scenarios/11-retry-durable.md` (RT-D), `12-retry-delivery.md` (RT-DEL).
