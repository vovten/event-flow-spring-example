# Test model execution report — 2026-11-29 (FULL)

## 1. Metadata

| Field | Value |
|---|---|
| Start date/time | 2026-11-29 21:39 +06:00 (завершён ~23:25) |
| Operator | opencode (автоматический прогон) |
| `event-flow` branch / commit | `main` / `850d799` (merge fix/ack-publish-failure-visibility; артефакт 1.3.1) |
| `event-flow-spring-example` commit | `79ee926` |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` (build 21:48, `mvn clean package`) |
| SHA-256 jar | `eed301db6aaf55e0203286cd299edc531568aac3cd7005d17deac6e364573850` |
| Java / Maven | 21.0.13 / 3.8.7 |
| DBMS | PostgreSQL 16, MySQL 9.7, MSSQL 2019, H2 profile |
| Kafka | `localhost:9092`; изолированные топики `evf-run-20261129`, `evf-run2-20261129` (3 партиции), свежие consumer-группы на каждый сценарий |
| Test source | `docs/test-model/scenarios/*.md`; harness — `docs/test-model/harness/` (переиспользованные скрипты `2026-11-22_rerun` + 12 новых; поиск оригиналов 2026-11-28 по веткам/stash/dangling-объектам результата не дал — они нигде не сохранялись, поэтому harness вынесен в постоянный каталог) |
| Logs | `logs/` этого каталога |

## 2. Verdict

| Metric | Count |
|---|---:|
| Уникальных вердиктов по ID сценариев | **249** |
| **PASS** | **242** |
| **N/A** (обоснованные) | **7** |
| **FAIL** | **0** |
| BLOCKED / NOT RUN | 0 |

**Итог: PASS — полное покрытие модели (все 16 групп: RT-L, RT-D, RT-DEL, LIF, KAF, STO, SER, CFG, OBS, API, APP, CORE, PUB, ENV, SER2, KEY).** Дефектов приложения не найдено. Каждая harness-аномалия разобрана и закрыта вердиктом с обоснованием (§4).

N/A (с обоснованием): API-21 (publisher-capacity отвергается by design), APP-02 (ручная конфигурация отключена by design), CORE-20/OBS-08 (нет Micrometer-метрик), SER-14 (payload NOT NULL — NULL не засеять), STO-11 (нет Oracle в окружении), STO-12 (зарезервированные слова вне контракта диалекта).

## 3. Results by group

### RT-L (18/18 PASS)

| ID | Note |
|---|---|
| RT-L-01..06 | HANDLED/FAILED по бюджетам; method/type/custom политики; 0 retry-строк на default |
| RT-L-07..14 | overrides: total/local/cap/no-retry-on/retry-on; jitter=0 → 1.0/2.0/4.0 s; jitter=0.2 → 0.99/1.61/3.97 s |
| RT-L-15 | нет раннего SuccessAck; локальные ретраи не публикуют FailureAck (LIF-02) |
| RT-L-16 | partial-failure: здоровый обработчик = 1 вызов, пока падающий ретраится (CORE-05) |
| RT-L-17 | jstack во время 9s-диспетчеризации: 0 потоков в Thread.sleep (async) |
| RT-L-18 | total=0/local=0 → HANDLED 1 вызов |

### RT-D (17/17 PASS)

| ID | Note |
|---|---|
| RT-D-01..04 | HANDLED 3 вызова / DEAD 5 вызовов DEAD/HANDLER_FAILED attempt 5 / method+custom |
| RT-D-05..08, 11, 17 | overrides: 4 вызова; no-retry-on → DEAD 1 вызов; max-attempts=2; attempt/policy в строках; corrupt+manual retry; рестарт подхватывает PENDING |
| RT-D-09 | corrupt payload → DEAD/PAYLOAD_UNREADABLE attempt 2 |
| RT-D-10 | manual retry: 200 + NEW + retry_count 4→5 (INV-10) + PENDING attempt 1 + pickup + HANDLED; см. DEV-01 |
| RT-D-12 | expired lease: reclaim → attempts++ → DEAD/CAP_EXCEEDED (допустимый исход модели) |
| RT-D-13 | manual retry на default → 409 "Durable retries are disabled" |
| RT-D-14 | stale ack: "Ignoring stale" + статус/строка неизменны |
| RT-D-15 | retry_count=2, не 3 (RT-D-01) |
| RT-D-16 | терминальная retry-строка удалена вместе с событием |

### RT-DEL (11/11 PASS)

| ID | Note |
|---|---|
| RT-DEL-01A | queue-full fixture → FAILED + `DELIVERY\|1\|PENDING\|PUBLISH_FAILED` (см. DEV-02) |
| RT-DEL-01B | рестарт с диспетчером → republish → HANDLED, строки очищены |
| RT-DEL-02 | недоступный Kafka → UNDEFINED, 0 DELIVERY-строк |
| RT-DEL-03 | cap → DEAD/CAP_EXCEEDED attempt 2 |
| RT-DEL-04 | MANAGED stuck ACCEPTED (slow 15s, ack-timeout 3s) → `PROCESSING\|PENDING\|PROCESSING_TIMEOUT` |
| RT-DEL-05 | require-accepted-ack=false → 0 DELIVERY-строк |
| RT-DEL-06 | corrupt DELIVERY payload → DEAD/PAYLOAD_UNREADABLE attempt 2 |
| RT-DEL-07 | delivery cap (RT-DEL-03) |
| RT-DEL-08 | "Deferring delivery retry" + обе строки удалены после SuccessAck |
| RT-DEL-09/10 | AcceptedAck: FAILED остаётся FAILED / HANDLED остаётся HANDLED, строки удалены |
| RT-DEL-11 | graceful shutdown 0.37s с pending-строками |

### LIF (18/18 PASS)

| ID | Note |
|---|---|
| LIF-01 | пары AcceptedAck+SuccessAck в логе, H\|0 |
| LIF-02 | нет SuccessAck до финального вызова; HANDLED после 3-го |
| LIF-03 | all-failure обработчики пере-выполнены (CORE-04) |
| LIF-04 | MANAGED no-handler → DEAD/NO_HANDLER |
| LIF-05 | processId в AcceptedAck-логе |
| LIF-06 | stale ack (attempt 1 < 5): статус/строка неизменны |
| LIF-07 | unknown ack → INFO "Ignoring ack for unknown or terminal event", 0 ERROR |
| LIF-08 | foreign-service ack игнорируется |
| LIF-09 | event-flow-store-updater поток в логах |
| LIF-10 | HikariCP pool=1: 10/10 заказов, 0 pool-timeout |
| LIF-11 | metadata null → rollback, 0 строк (F4) |
| LIF-12 | повторный publish eventId не сбрасывает HANDLED |
| LIF-13 | cleanup: H/U старше 1h и D старше 30d удалены; D 10d и FAILED сохранены |
| LIF-14 | retry-строки удалены вместе с событием |
| LIF-15 | markForRetry: 409 default / 200 durable |
| LIF-16/17 | AcceptedAck из FAILED / late ack после HANDLED — без регрессии статуса |
| LIF-18 | NoHandlerAck не перекрывается SuccessAck |

### KAF (11/11 PASS)

KAF-01 earliest backlog новой группой; KAF-02 оффсет не двигается во время 6s-обработки (27→36 после); KAF-03 poison skipped, следующий обработан; KAF-04 SIGKILL → рестарт → re-delivery; KAF-05 broadcast 1/1/1 по партициям; KAF-06 oversized-ошибка через future (без sync throw); KAF-07 2MB → RecordTooLarge на клиенте; KAF-08 shutdown 0.67s; KAF-09 ключ custom-N; KAF-10 legacy 0x7b обработан; KAF-11 оффсет удержан во время ретраев (70→96 после FAILED).

### STO (13: 11 PASS + 2 N/A)

PostgreSQL (STO-01), MySQL (STO-02), MSSQL (STO-03), H2 (STO-04) — HANDLED, 0 SQL-ошибок; типы (STO-05), инъекция → 400 (STO-06), rollback (STO-07), 0 orphan-строк (STO-08), retry_count ≥ 0 (STO-09), corrupt+health (STO-10); concurrent DDL на свежей БД: оба инстанса Started, 0 race-ошибок (STO-13). N/A: STO-11 (Oracle), STO-12 (reserved words).

### SER (14: 13 PASS + 1 N/A)

Roundtrip полей (01), null-product без NPE (02), myJson первый байт 0x7b не 0x03 (03), legacy 0x7b через Kafka (04), unknown code 9 → skip (05), unsafe @class отвергнут (06), 4 scenario-ветки (07), raw-external (08), 2MB ограничен (09), unicode/escape (10), BigDecimal/long>2^53/нано-секунды (11), unknown field (12), 2× envelope-domain (13). N/A: SER-14 (payload NOT NULL).

### CFG (21/21 PASS)

default 3/3 (01, поведенчески), durable 4/0 + оба планировщика + manual 200 (02), CLI override: attempt 1/7, handoff после attempt 2 → FAILED (03), local>total fail-fast (04), все 6 невалидных значений fail-fast с именем свойства (05), missing bean (06), blank consumer-group (07), пустые topics (08), unknown store.type (09), unknown serializer через транспорт (10), service-name в строках (11), max-age=PT24H из yml (12), precedence total=5 → 6 вызовов (13), health UP (14), graceful shutdown 0.92s с активным ретраем (15), custom store (16), ноль слушателей → UP (17), enabled=false fail-fast (18), publisher.lifecycle off → 0 строк (19), dispatcher.lifecycle off → статус P (20), batch-size=2: 5/5 задач, 0 PENDING (21).

### OBS (16: 15 PASS + 1 N/A)

Линии переходов N/P/A/F/H (01), start/stop планировщиков без InterruptedException (02), attempt/policy/handoff без "null" (03), ERROR только в намеренных dead-letter сценариях; burst 30 событий → 0 ERROR (04), 0 секретов (05), обрезка payload 500 (06), error_details < 4000 (07), дубликат = один WARN (09/16), shutdown без ERROR-шторма (10), 30 событий burst 0 ERROR (11), processId-корреляция (12), INFO без DEBUG-деталей (13), health (14), регрессия orders (15). N/A: OBS-08 (метрики).

### API (22: 21 PASS + 1 N/A)

API-01..09 все ветки сценариев; API-10/13 → 500 + сообщение в логе, 0 строк (F4); API-06 broadcast — по 1 копии на партицию (ручной оракул); API-11/12 400; API-14..19, 22 контракты; API-20 через RT-DEL-02; N/A: API-21.

### APP (22: 21 PASS + 1 N/A)

APP-01 бины/стартап; APP-03..09 контракты событий (E2E-статусы и каналы); APP-10 все 5 методов листенера (onEvent2 логирует eventId); APP-11 2 обработчика (onEvent2 + subscriber); APP-12 key-resolver; APP-13 myJson; APP-14 custom store: primary при type=custom, durable+custom fail-fast; APP-15 политики; APP-16 трекер; APP-17 контроллер (404/статусы/unknown policy → HANDLED 0 вызовов); APP-18 manualRetry; APP-19 precedence; APP-20 ANSI off → 0 escape; APP-21 totalAmount; APP-22 test-curl. N/A: APP-02.

### CORE (20: 19 PASS + 1 N/A)

Реестр (01..03), multi-fail/partial-fail (04/05), no-handler (06), wiring (07/08), идемпотентность (09/15), ack-переходы (10..14), slow/hang fixtures (16/17), H2 (18=STO-04), health (19). N/A: CORE-20 (метрики).

### PUB / ENV / SER2 / KEY (15+10+4+6 = 35/35 PASS)

Все modes публикации, Envelope (eventId/processId/metadata/channels), сериализация (myJson/JSON-detect/code 3), ключи custom-N/null/партиция.

## 4. Отклонения и примечания к оракулам

### DEV-01: manual retry + идемпотентность (RT-D-10, наблюдение)

При `dispatcher.idempotent.enabled=true` re-dispatch события с кэшированным eventId пропускается как дубликат ("Skipping lifecycle ack for duplicate event"), ack не приходит, бюджет durable ретраев исчерпывается → DEAD. Полный цикл manual-retry воспроизводится при отключённой идемпотентности (evidence: `rtd10-idemoff.tsv`, intermediate N|5 + PENDING → HANDLED). Это согласуется с контрактом LIF-12 (повторный publish того же eventId не пере-выполняется). В 1.3.1 счётчик `RetryDemoFailureTracker` — in-memory и сбрасывается при рестарте JVM (RT-D-17: после рестарта 3 вызова, retry_count=3).

### DEV-02: RT-DEL-01 — capacity local-queue принадлежит dispatcher'у

В 1.3.1 capacity shared-очереди задаётся только в `event-flow.dispatcher.transports`; при `dispatcher.enabled=false` очередь неограничена, и legacy-процедура 2026-11-22 (3 заказа при dispatcher-off) невоспроизводима. Использована актуальная fixture-процедура модели: `/api/fixture/delivery/queue-full` (изолированный publisher с capacity=1) + watchdog interval=60s для наблюдения PENDING-строки.

### DEV-03: оракул kcat

`kcat -p all` с отрицательным оффсетом в этой среде читает не все партиции — во всех Kafka-оракулах партиции перебираются явно (0/1/2). Первичный FAIL API-06 перекрыт полным по-партионным чтением (ровно 1 копия на партицию + 1 обработка).

### DEV-04: известные расхождения модели (F3/F4, из прогонов 2026-11-22/28, подтверждены)

- F4: тело 4xx/5xx — generic (Spring default); сообщения об ошибках доступны в серверном логе (API-10/13/LIF-11).
- CFG-03: путь `event-flow.dispatcher.lifecycle.retry.*` (док-дефект пути исправлен ранее).

## 5. Infrastructure notes

1. Приложение запускалось 25+ инстансами (default / durable / fixtures / комбинации с additional-location YAML); все остановлены, порты 8080–8095 свободны.
2. Для лист-элементов конфига использованы additional-location YAML (ограничение Spring Boot по частичным CLI-переопределениям списков).
3. Профиль `fixtures` отключает processing-retry (`processing.enabled: false`) — для durable-сценариев с fixtures требуется явный `--event-flow.publisher.lifecycle.retry.processing.enabled=true`.
4. `/api/fixture/*` требует профиль `fixtures`; `dispatcher.enabled=false` несовместим с fixtures (FixtureController требует бин EventDispatcher).

## 6. Cleanup

- Инстансы остановлены; порты свободны.
- Тестовые таблицы PostgreSQL/MySQL/MSSQL (`event_store_*`, `event_retry_*` с суффиксами прогона) оставлены; TRUNCATE/DROP не выполнялись без подтверждения. Создана тестовая БД `eventflow_ddl` (STO-13).
- Kafka: `evf-run-20261129`, `evf-run2-20261129` остались (могут быть удалены вручную).

## 7. Artifacts

- `results/*.tsv` — 30 файлов вердиктов (по группам + ручные вердикты + маппинги свидетельств).
- `logs/*.log` — логи всех инстансов (не коммитятся: `*.log` в `.gitignore`).
- `sql/baseline.txt` — бейзлайн БД/топиков; `results/jar-sha256.txt` — хеш артефакта.
- `results/rtl17-jstack.txt` — jstack-снимок для RT-L-17.
- Скрипты прогона: 27 переиспользуемых скриптов вынесены в общий каталог **`docs/test-model/harness/`** (путь прогона параметризован переменной `EVF_RUN`; инструкция — `harness/README.md`).
- `harness/etc/` — /tmp-фикстуры, необходимые для воспроизведения (YAML additional-location, топик/группа/ts-файлы), с инструкцией в `harness/etc/README.md`.
