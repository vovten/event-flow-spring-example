# Defect hunt — charter-based exploration — 2026-12-07

**Goal:** найти дефекты, явно воспроизводимые на живом приложении, по трёхслойной
стратегии: (1) контракты/сериализация/границы API, (2) хартии жизненного цикла и
ack-логики, (3) ретраи/ресурсы. Бюджет — ~1 час.

**SUT:**
- Библиотека: `event-flow` 2.0.0, ветка `fix/negative-exploration-defects`,
  HEAD `927f296` (jar'ы собраны 2026-12-07 21:06/21:19, установлены в `~/.m2`).
- Приложение: `target/event-flow-spring-example-0.0.1.jar`, собран 2026-12-07 22:52,
  SHA-256 `7cb7320d169ee3af5591ad25780d0caacb52f3b34f7a599fddef31d0bbc277ed`.
- Freshness проверена: вложенный `event-flow-spring-2.0.0.jar` в fat-jar совпадает
  по SHA-256 с `~/.m2` и содержит классы фикс-ветки
  (`RetryPolicyFailureAnalyzer`, `KafkaTransportProperties`).

**Запуск приложения:**

```
EVF_TOPIC=evf-hunt-202612072258 EVF_GROUP=evf-hunt-202612072258 \
java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8090 \
  --spring.profiles.active=fixtures \
  --spring.config.additional-location=file:/tmp/evf-hunt-isolated.yaml \
  --event-flow.publisher.lifecycle.store.table-name=event_store_hunt_202612072258 \
  --event-flow.publisher.lifecycle.retry.table-name=event_retry_hunt_202612072258 \
  --event-flow.publisher.lifecycle.retry.processing.enabled=true \
  --event-flow.publisher.lifecycle.cleanup.max-age=10s \
  --event-flow.publisher.lifecycle.cleanup.interval=5s \
  --event-flow.publisher.lifecycle.cleanup.batch-size=2 \
  --logging.file.name=docs/test-model/runs/2026-12-07_22-55_defect-hunt-charters/logs/app.log
```

**Инфраструктура:** `broker` (Kafka, topic/group `evf-hunt-202612072258`),
`my-postgres` (таблицы `event_store_hunt_202612072258`,
`event_retry_hunt_202612072258`). Cleanup ускорен намеренно (max-age=10s,
interval=5s, batch-size=2) для хартии A; delivery retry — fixtures-дефолты
(max-retries=2, retry-delay=500ms, require-accepted-ack=true, interval=1s,
ack-timeout=5s); processing retry включён (max-attempts=10, default-delay=2s).

**Артефакты:** `logs/app.log`, `results/charterA-*`, `results/charterB*`,
`results/charterC-*`, `results/charterD-*`, `sql/charterA-*`, `sql/charterB-*`,
`sql/charterC-*`.

---

## DEF-31. Cleanup голодает: заблокированная старая пачка останавливает очистку всех последующих терминальных событий

**Severity:** Medium (операционный: неограниченный рост `event_store`,
расхождение с javadoc «leftover events are picked up by the next cycle»).

**Расположение:** `EventCleanupScheduler.deleteTerminalSkippingRetries()`
(и аналогично `deleteDeadLetters()`) — `event-flow-core`,
`lifecycle/EventCleanupScheduler.java:210-233`. Включается при
`retryStore != null` (durable retry включён — дефолтная конфигурация).

**Механизм.** Кандидаты выбираются `findByStatuses(TERMINAL_STATUSES, deadline,
batch)` — `ORDER BY updated_at ASC LIMIT batch` (старые первыми). Затем пачка
фильтруется по `retryIsTerminal` (retry-строка отсутствует или `DEAD`). Если
**вся** пачка заблокирована (есть `PENDING`/`IN_PROGRESS` retry-строка),
`deletable.isEmpty()` → `break` → цикл завершается, не достигнув
`MAX_DELETE_PER_CYCLE`. Так как заблокированные события всегда старейшие, они
постоянно занимают первую пачку, и deletable-события за ней не достигаются
ни в одном последующем цикле — до тех пор пока блокировка не снимется.

**Воспроизведение**

1. Конфигурация как выше: `cleanup.max-age=10s`, `interval=5s`, `batch-size=2`,
   durable retry (delivery+processing) включён.
2. Засеять два «блокера» — старые HANDLED-события
   (`POST /api/fixture/events/seed-aged?status=HANDLED&ageSeconds=300|290`) и
   для каждого вставить retry-строку
   `PROCESSING / PENDING / attempt=1 / next_attempt_at=now()+1h`
   (SQL INSERT в `event_retry_hunt_*`; будущее `next_attempt_at` исключает
   вмешательство планировщика ретраев).
3. Засеять три «чистых» старых HANDLED-события без retry-строк
   (`ageSeconds=200|150|100`).
4. Ждать ≥6 циклов cleanup (≥30 s).

**Ожидаемое**

- Чистые события (старше `max-age`, без активных retry-строк) удаляются в
  первом же цикле; блокеры остаются. Javadoc: «Beyond this, leftover events are
  picked up by the next cycle».

**Фактическое**

- За 6+ циклов (interval=5s) не удалено **ни одно** событие: 3 чистых события
  остались в таблице (`results/charterA-clean-remaining.txt` = 3), в логе нет
  `Cleanup cycle failed` и нет строк `Cleanup cycle: deleted N events`
  (логирование только при `totalDeleted > 0`).
- После снятия блокировки (`UPDATE event_retry SET state='DEAD'` для двух
  строк) все 5 событий и их retry-строки удалены в пределах 3 циклов
  (`sql/charterA-after-unblock.txt`: 0 events, 0 retry rows) — причина
  блокировки подтверждена однозначно.

**Evidence**

- `sql/charterA-after-cleanup.txt` — 5 событий (2 блокера + 3 чистых) на месте;
- `results/charterA-clean-remaining.txt` — 3 (чистые не удалены);
- `results/charterA-ids.txt` — id засянных событий;
- `sql/charterA-after-unblock.txt` — 0/0 после разблокировки;
- `logs/app.log`: `Creating EventCleanupScheduler: interval=PT5S, maxAge=PT10S,
  batchSize=2`.

**Scope.** Тот же паттерн в `deleteDeadLetters()` (DEAD-события за заблокированной
пачкой не удаляются до истечения `deadLetterMaxAge`). С дефолтным
`batch-size=1000` для блокировки нужны 1000 заблокированных терминальных
событий — редко, но реально при large backlog активных ретраев; при меньших
batch-size (или с keyset-пагинацией) воспроизводится легко. Блокируют как
`PENDING` (ждёт backoff/дней при агрессивном backoff), так и `IN_PROGRESS`
(claim с `ack-timeout` до 30 s в проде).

**Candidate fix / model scenario**

- Не прерывать цикл на полностью заблокированной пачке: пропускать заблокированные
  кандидаты и продолжать скан (keyset-пагинация по `updated_at/event_id` либо
  SQL-фильтр `NOT EXISTS (SELECT 1 FROM event_retry r WHERE r.event_id=e.event_id
  AND r.state <> 'DEAD')` в запросе кандидатов).
- Новый сценарий `CLN-01`: N старейших HANDLED с `PENDING` retry-строками +
  M более новых чистых HANDLED → за один цикл удаляется ровно M, блокеры
  остаются; после перехода строк в `DEAD`/complete блокеры удаляются в
  следующем цикле вместе со строками. `CLN-02` — тот же оркл для DEAD-ретеншена.

---

## Проверка известных дефектов (регресс-чек на текущей ветке)

| Дефект | Статус | Evidence |
|---|---|---|
| DEF-11 `acks/unknown` → 500 | **ИСПРАВЛЕН** → 400 | `results/charterD-api-errors.txt` |
| DEF-12 `acks/success?attempt=0` → 500 | **ИСПРАВЛЕН** → 400 | там же |
| DEF-13 `roundtrip?serializerName=unknown` → 500 | **ИСПРАВЛЕН** → 400 | там же |
| DEF-14 `key?type=unknown` → 500 | **ИСПРАВЛЕН** → 400 + `{"error":"bad_request","message":"Unknown key type: unknown"}` (GET) | там же |
| DEF-15 future `SuccessAck` принимается | **ИСПРАВЛЕН**: retry-строка `PROCESSING attempt=2`, ack `attempt=99` → событие осталось `PUBLISHED`, строка не тронута | `results/charterC-oot-acks.txt`, лог |
| DEF-16 future `AcceptedAck` принимается | **ИСПРАВЛЕН**: строка `DELIVERY attempt=2`, ack `attempt=99` → событие осталось `PUBLISHED`, строка не тронута | там же |
| DEF-5/6 health без Kafka/DB-write | **ИСПРАВЛЕН(Ы)**: `/actuator/health` содержит индикаторы `kafka` и `databaseWrite` | вывод health в сессии |

Примечание: при проверке DEF-14 первый запрос дал 405 — это была моя ошибка
(POST на GET-эндпоинт); корректный GET → 400.

---

## Хартии без дефектов (PASS)

### Хартия B — ManualRetryFlagBridge (`retry=TRUE`)

Интервал моста 1 s (`Manual retry flag bridge started: interval=PT1S`).

| Кейс | Ожидаемое | Фак | Статус |
|---|---|---|---|
| B1: HANDLED + существующая `PENDING`-строка (attempt=4) + flag, retry_count=9 | revive: event→NEW, retry_count=9 сохранён, строка PENDING attempt=1 | `F|9` после ретрай-циклов; в момент bridge — NEW, count=9, строка revived | PASS (`results/charterB1-pending-revive.txt`) |
| B2: HANDLED + `IN_PROGRESS`-строка (attempt=3, claimed) + flag, retry_count=7 | строка не тронута; event→NEW; count=7 | event `N|7|t`, строка `IN_PROGRESS|3|charter-b2` нетронута | PASS |
| B3: NEW + flag, retry_count=5 | не бриджится (NEW исключён), count=5, строк нет | `N|5|t`, 0 строк через 4 s | PASS |
| B4: DEAD + flag, retry_count=3 | воскресить: D→NEW, count=3, строка PENDING attempt=1 | poll: `D|3|t` → `N|3|t` + `PENDING|1|PROCESSING` | PASS (`results/charterB4-dead-resurrect.txt`) |

Флаг `retry` не сбрасывается мостом (только первой не-NEW трансакцией) — по javadoc.

### Хартия C — out-of-order acks и неизвестный policyName

1. `slow?delayMs=6000` → ACCEPTED; ручной `SuccessAck attempt=1` → HANDLED.
2. Далее `FailureAck retryable attempt=1`, `AcceptedAck attempt=99`,
   `SuccessAck attempt=99` — все проигнорированы: статус остался HANDLED,
   retryCount=0, retry-строк нет. Терминальный статус не откатывается. PASS.
3. `FailureAck policyName=nonexistent-policy` на ACCEPTED-событие → FAILED +
   строка `PROCESSING attempt=1 PENDING policy_name=nonexistent-policy`;
   планировщик ретрая отработал (`Re-published processing retry ... attempt 2/11`),
   событие реобработано (ACCEPTED, retryCount=1), строка завершена (0 rows).
   Неизвестный policyName не блокирует ретрай. PASS.
4. Гонка batcher/sync: `flushInterval=10ms` (дефолт) — окно между
   batched `SuccessAck` и sync `FailureAck` минимально; промежуточное состояние
   (FAILED + строка) не наблюдаемо планировщиком (interval=1s, next=+2s),
   финал совпадает с success-wins. Дефекта не выявлено.

### Хартия A (второй оркл) — DEAD + DEAD retry-строка удаляются вместе

После разблокировки блокеры (DEAD-строки) удалены вместе с retry-строками
(0/0). PASS.

### Нумерация attempt в ретраях (+2 за цикл при сбое publish)

`deliver`: claim инкрементирует строку N→N+1; при сбое publish
`scheduleNextAttempt` ставит N+2. Наблюдение: 1→3→5 за циклы, в логах
«attempt 2/4/6». Это согласованная нумерация (claim + reschedule), **не дефект**.

---

## Наблюдения (не дефекты)

1. **Manual retry воскрешает HANDLED** — `MANUAL_RETRY_SOURCES` включает
   `HANDLED` (комментарий: «may resurrect any terminal or failed status»).
   Осознанно, но противоречит ожиданию «успешно обработанное событие не
   resurrect'ится ручным ретраем»; стоит зафиксировать решение в ADR.
2. **Перманентная ошибка publish тратит delivery-retry бюджет**: событие 2 MB
   (`RecordTooLargeException`, Kafka `max.request.size=1048576`) → 3 попытки
   delivery retry → `DEAD / CAP_EXCEEDED / "delivery retry budget exhausted"`.
   Ошибка перманентна (повтор никогда не поможет), классификации
   permanent/transient на publish-стороне нет. Финал видим (DEAD+error),
   severity low. Endpoint корректно surfaced'ит ошибку
   (`allFailure=true`, error class + details) — cf. DEF-10 (исправлен).
3. **retry_count растёт быстрее бюджета ретраев**: за цикл processing retry
   событие проходит NEW→FAILED (две NEW-трансакции), retry_count +2 за цикл;
   наблюдали `retry_count=13` при `max-attempts=10`. Семантика retry_count
   (число трансакций vs число ретраев) не документирована — может вводить
   операторов в заблуждение.
4. **`LargeExternalEvent` без listener'а**: даже успешно доставленное (900KB)
   событие получило `DEAD / NO_HANDLER`. Ожидаемо для fixture-события без
   handler'а; отметить в тест-модели, чтобы не путать с дефектом.
5. **Watchdog и искусственно старые PUBLISHED**: fixtures `ack-timeout=5s` →
   watchdog помечает stale PUBLISHED-события старше 5 s и создаёт
   `DELIVERY/ACK_TIMEOUT` строку. При агрессивных настройках это ожидаемо;
   в отчётах использовать event'ы с учётом ack-timeout.

---

## Итог

| Категория | Результат |
|---|---|
| Новый дефект | **DEF-31** (cleanup head-of-line blocking, Medium) |
| Проверка старых | DEF-11..16 исправлены на текущей ветке; DEF-5/6 health-индикаторы на месте |
| Хартий пройдено | A (cleanup oracle), B (bridge 4/4), C (out-of-order acks + unknown policy), D (API/сериализация границы) |
| Наблюдений | 5 (см. выше) |

## Next steps

1. Фикс DEF-31: skip-blocked-scan в `deleteTerminalSkippingRetries`/
   `deleteDeadLetters` + сценарии `CLN-01/02`.
2. Решение по наблюдению 1 (manual retry vs HANDLED) — ADR.
3. Наблюдение 2: классификация перманентных publish-ошибок
   (`RecordTooLarge` → immediate DEAD без Consumption бюджета).

---

## Fix verification — DEF-31 (2026-12-08)

**Статус:** фикс реализован в libs (ветка `fix/negative-exploration-defects`,
working tree, **не закоммичен**), verified на живом приложении.

**Изменения (libs, 9 файлов):**

| Файл | Изменение |
|---|---|
| `lifecycle/EventCleanupScheduler.java` | `deleteTerminalSkippingRetries`/`deleteDeadLetters` → общий `deleteTerminalSkippingRetriesFor` с keyset-курсором `(updated_at, event_id)`; убран `break` на полностью заблокированной пачке; защита от не-продвижения курсора |
| `lifecycle/store/EventStore.java` | новый `findByStatusesAfterCursor(...)` — default throwing (`UnsupportedOperationException`, конвенция `deleteByIds`) |
| `lifecycle/store/db/JdbcEventStore.java` | реализация с кэшируемым SQL |
| `lifecycle/store/db/dialect/SqlDialect.java` | default `selectByStatusesAfterCursorStatement` (одинаковая форма SELECT у всех 5 диалектов) |
| `lifecycle/store/InMemoryEventStore.java` | реализация (сортировка + keyset-фильтр) |
| тесты: `EventCleanupSchedulerTest` (+2 DEF-31), `InMemoryEventStoreTest` (+2), `JdbcEventStoreTest` (+1, H2) | регрессии на пагинацию и blocking |
| `CHANGELOG.md` | запись в `[Unreleased] / Fixed` |
| example: `CustomEventStore.java` | override stub-метода (`List.of()`) |

**Тесты libs:** `event-flow-core` — 1115/1115 PASS (2 skipped), включая новые
регрессии; checkstyle чистый.

**Live-верификация** (`fix-verification/`): приложение пересобрано
(jar SHA-256 `6fd951bc…`, вложенные libs от 2026-12-08 17:01/17:02),
та же конфигурация (cleanup max-age=10s, interval=5s, batch-size=2),
topic/group `evf-fix31-202612081706`, таблицы `event_*_fix31_202612081706`.

1. Засеяны те же данные: 2 блокера (HANDLED + PENDING PROCESSING,
   next_attempt_at=+1h) + 3 чистых HANDLED.
2. Один цикл cleanup → лог: `Cleanup cycle: deleted 3 events older than 10s`.
3. Итог в БД: удалены ровно 3 чистых события; 2 блокера и их PENDING-строки
   на месте (`sql/fix31-after-cleanup.txt`).

До фикса: 6+ циклов → 0 удалений. После: 3 удаления за 1 цикл.
Оркл `CLN-01` выполнен. Clean shutdown проверен.

**Примечание:** в working tree libs параллельно есть другие незакоммиченные
изменения (Envelope/EventMetadataResolver/ChannelConfigurationValidator и др.) —
фикс DEF-31 их не затрагивает; сборка и тесты выполнялись по всему дереву.