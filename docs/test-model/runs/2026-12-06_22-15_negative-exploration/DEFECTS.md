# Exploratory negative testing — 2026-12-06

**Goal:** break the system by making individual components unavailable, find at least 3 defects, and prepare scenarios for the test model.

**SUT:** `event-flow-spring-example` built at 22:13 from `event-flow`
`perf/ack-db-batching` (commits through `a462ca1`; `06f2db3` dead-API cleanup,
`a462ca1` ack-db-batching enabled by default). `cd709a7` (ResultAggregate
move) landed after the artifact was built and is not part of the tested jar.
Jar SHA-256: `bee8c48cc460a1c418361adeeded90538d924268cfce56d7818863cb24db061c`.
App started with:

```
--spring.profiles.active=fixtures
--spring.config.additional-location=file:/tmp/evf-isolated.yaml
--event-flow.publisher.lifecycle.store.table-name=event_store_neg_kafka_20261206221341
--event-flow.publisher.lifecycle.retry.table-name=event_retry_neg_kafka_20261206221341
--event-flow.publisher.lifecycle.retry.processing.enabled=true
```

Kafka topic `evf-neg-kafka-20261206221341` (3 partitions), group
`evf-neg-group-20261206221341`. The application also has the example's default
`publisher.retry` enabled (`max-attempts: 3`, initial 100 ms, multiplier 2.0).

Infrastructure: `broker` (Kafka), `my-postgres`. Fault injection used
`docker pause broker`, `docker stop broker`, `docker pause my-postgres`.
Artifacts: `logs/app-kafka-neg.log`, `logs/db-pause-thread-dump.txt`,
`sql/kafka-pause-recovery-statuses.txt`,
`sql/kafka-pause-retry-rows-after-recovery.txt`.

---

## DEF-1. Watchdog races with an in-flight publish and causes duplicate delivery retries

**Severity:** High (duplicate publish / retry-row contention during a Kafka outage).

**Reproduction**

1. App healthy, Kafka up.
2. `docker pause broker`.
3. `POST /api/fixture/events/slow-external?delayMs=0` (the endpoint does
   `publish().join()`; the client is allowed to time out).
4. Wait: the Kafka producer delivery timeout is 35 s, the example's in-memory
   publisher retry is 4 attempts (initial + 3 retries), so the publish campaign
   lasts up to ~140 s.
5. The `RetryWatchdog` scans `NEW` events older than `new-event-timeout`
   (default 60 s) and creates a `DELIVERY / PUBLISH_TIMEOUT` retry while the
   original publish is **still running**.
6. When the in-memory retry campaign finally fails, the publisher schedules its
   own delivery retry for the same event.
7. The delivery scheduler re-publishes the event; two `Re-published delivery
   retry` lines appear for the same event, and the duplicate message is later
   ignored by the idempotent dispatcher.

**Evidence (app log)**

- `22:15:33.936` `RetryWatchdog: Created DELIVERY retry for stale event
  584b3196-... (status NEW)` — 60 s after the event was created at 22:14:33.
- `22:16:53.684` `RetryEventPublisher: Failed ... after 4 attempts` and
  `EventLifecyclePublisher: Event publication failed: 584b... (delivery retry
  scheduled)`.
- `22:16:59.205` and `22:17:00.267` `Re-published delivery retry for event
  584b... (attempt 2/3)` — two re-publishes for the same retry.
- `22:17:00.778/780/781` `IdempotentEventDispatcher: Duplicate event ignored:
  584b... / 26b4700e...` — duplicate Kafka copies reached the dispatcher.
- Final DB state: event `H`, `retry_count=2`; retry rows eventually cleared.

**Expected**

- An event whose publish is still in progress must not be treated as stale. The
  watchdog should skip it, or `new-event-timeout`/the watchdog should be
  coordinated with the maximum publish campaign.
- One delivery retry per event; no duplicate re-publish when the publisher's own
  failure path already schedules the retry.

**Actual**

- The watchdog creates a retry during the in-flight publish; the publisher
  failure adds/updates the same row; the scheduler re-publishes twice; duplicate
  Kafka messages are produced (suppressed only because the example dispatcher is
  idempotent).

**Candidate fix / model scenario**

- Disable the in-memory `publisher.retry` whenever durable delivery retries are
  enabled (the two mechanisms duplicate each other), and/or make
  `new-event-timeout` greater than the bound of a publish campaign.
- Watchdog should ignore events whose publish is in progress (a lease/marker) or
  use a status that is not `NEW` during dispatch.
- New model scenario: Kafka unavailable longer than `new-event-timeout`; assert
  exactly one delivery retry row and one re-publish per event.

---

## DEF-2. Kafka outage blocks the publish caller for minutes; no bounded total publish time

**Severity:** High (Tomcat thread exhaustion / availability).

**Reproduction**

1. `docker pause broker`.
2. Send 3 POSTs to `/api/fixture/events/slow-external?delayMs=0` with a 45 s
   client timeout.
3. Observe HTTP 000 after 45 s for every request; the server threads continue to
   run the publish campaign.
4. The producer logs `REQUEST_TIMED_OUT` / `Expiring ... 35005 ms has passed`
   and the example `RetryEventPublisher` retries the event 4 times; the final
   failure appears at ~140 s.
5. `docker unpause broker`; the calls eventually complete and the events reach
   `H`, but the caller was blocked for minutes.

**Evidence**

- `22:15:03.411` producer `Disconnecting from node 1 due to request timeout`.
- `22:15:08.377` `RetryEventPublisher: Failed ... (attempt 1/4)`.
- `22:16:18.574` … `22:16:53.683` attempts 2/4, 3/4; `22:16:53.684`
  `Failed ... after 4 attempts`.
- HTTP measurements: `http=000 time=45.0s` for all three requests (client
  timeout).

**Expected**

- A publish operation should have a bounded total time (Kafka delivery timeout
  + a small margin), or the caller should not block on the future (the library
  contract is asynchronous; the fixture endpoint is what calls `join()`).
- A Kafka outage must not hold web-server threads for minutes; callers should
  fail fast (or the example should use `orTimeout` / no `join()`).

**Actual**

- `KafkaOutTransport` uses `delivery.timeout.ms=35000`; the example's
  `publisher.retry` adds 4 attempts; a single publish can block for ~2 minutes.
  The fixture endpoint `join()` propagates that to the HTTP thread. With many
  concurrent requests this exhausts Tomcat threads.

**Candidate fix / model scenario**

- In the example: disable `event-flow.publisher.retry.enabled` when durable
  lifecycle retries are enabled, and/or bound the endpoint future with
  `orTimeout`.
- In the library/config surface: expose/cap Kafka `delivery.timeout.ms` and
  `max.block.ms`, and document the total campaign bound.
- New model scenario: measure HTTP latency and Tomcat busy threads while Kafka is
  paused; assert the request fails/returns within a configured bound.

---

## DEF-3. DB outage makes the health endpoint and HTTP requests hang; no fast-fail / short timeouts

**Severity:** Medium-High (availability and observability).

**Reproduction**

1. App healthy.
2. `docker pause my-postgres`.
3. `POST /api/fixture/events/slow-external?delayMs=0` with a 20 s client timeout:
   HTTP 000 after 20 s.
4. `GET /actuator/health` with a 10 s timeout: HTTP 000 after 10 s (the DB
   health contributor blocks).
5. Thread dump during the pause: HTTP and scheduler threads wait in
   `HikariPool.getConnection`; one thread is in a PostgreSQL socket read.
6. Hikari reports `Connection is not available, request timed out after 30001ms`
   and the request eventually fails with `EventPublisherException` /
   `SocketTimeoutException`.
7. `docker unpause my-postgres`: health recovers; the schedulers continue
   (they log the error and survive).

**Evidence**

- `logs/db-pause-thread-dump.txt`: 6 `HikariPool.getConnection` frames, plus
  `JdbcEventStore.saveOrIgnore`, `JdbcEventRetryStore.findDue`,
  `JdbcEventStore.findByStatuses`, `findManualRetryFlagged`, and a
  `SocketInputStream.read`.
- App log `22:18:11.948` / `22:18:12.x`: `HikariPool-1 - Connection is not
  available, request timed out after 30001ms`; `SchedulerGuard` logs
  `retry-watchdog` / delivery / processing cycles failed and continues.
- `22:18:12.627` `Servlet.service ... EventPublisherException: Event publication
  failed synchronously` / `SocketTimeoutException: Read timed out`.
- `22:18:12.907` `Health contributor ... DataSourceHealthIndicator (db) took
  10040ms to respond`.

**Expected**

- Health should report `DOWN`/degraded quickly; HTTP requests should fail fast
  with 503/500 rather than block for the Hikari connection timeout.
- A DB outage should not block all web threads; schedulers should fail fast and
  recover when the DB returns.

**Actual**

- The default Hikari `connectionTimeout=30s` and no JDBC socket/query timeout
  make the request/health path hang for tens of seconds; health is effectively
  unavailable while the DB is paused. The app does recover after unpause and the
  schedulers survive, so this is a timeout/health configuration gap rather than
  data loss.

**Candidate fix / model scenario**

- Set short `spring.datasource.hikari.connection-timeout`,
  `validation-timeout`, and PostgreSQL `socketTimeout`/`loginTimeout`; add a
  query timeout for cleanup/retry scans.
- Add a DB-outage model scenario: pause PostgreSQL, assert health goes `DOWN`
  within N seconds, requests fail within N seconds, schedulers keep running, and
  the app recovers after unpause.

---

## Related observation (part of DEF-1)

Two `Re-published delivery retry for event 584b... (attempt 2/3)` lines appear
within ~1 s at `22:16:59.205` and `22:17:00.267`. The retry row is keyed by
`(event_id, retry_kind)`, so this is a claim/republish race: the same retry is
processed twice while the publisher's own failure path is also touching the row.
It is covered by DEF-1 until the retry lifecycle is made single-owner.

## What behaved well

- `docker stop broker` followed by `docker start broker`: the Kafka consumer
  loop did not die; after the broker returned, a new event was consumed and
  reached `H`.
- The retry schedulers and the manual-retry-flag bridge survived the DB outage
  and continued after unpause.
- The idempotent dispatcher prevented the duplicate Kafka messages (from DEF-1)
  from running the listener twice.

## Suggested test-model additions

| Proposed ID | Fault | Oracle |
|---|---|---|
| `KAF-OUT-01` | pause `broker` longer than `new-event-timeout` | exactly one `DELIVERY` row per event; exactly one successful re-publish; no duplicate listener execution |
| `KAF-OUT-02` | pause `broker`, publish N events | HTTP publish returns/fails within a configured bound; Tomcat busy threads do not grow without bound |
| `DB-OUT-01` | pause `my-postgres` | `/actuator/health` reports DOWN within N seconds; HTTP returns 5xx within N seconds |
| `DB-OUT-02` | pause `my-postgres` longer than the Hikari timeout | no leaked request threads after unpause; schedulers resume; store/retry state is consistent |
| `DB-OUT-03` | pause `my-postgres` during retry cycles | scheduler cycles log the error and continue; after unpause the next cycle succeeds |

## Next steps

1. Decide the fix direction for DEF-1/DEF-2 (disable in-memory retry when
   durable retries are on; bound publish time; watchdog lease/marker).
2. Add DB timeouts and a health timeout for DEF-3.
3. Add the three scenarios to `docs/test-model/scenarios/` with the reproduced
   oracles and evidence paths.
