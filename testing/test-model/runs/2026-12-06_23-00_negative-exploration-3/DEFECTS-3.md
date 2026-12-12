# Negative testing — part 3 (API / ack / config edge cases)

**Goal:** reach 30 defects in the current two-hour cycle. This report adds
DEF-11..DEF-30 to the 10 already documented in
`../2026-12-06_22-15_negative-exploration/DEFECTS.md` and
`../2026-12-06_22-30_negative-exploration-2/DEFECTS-2.md`.

**SUT:** current `event-flow` `perf/ack-db-batching` build
(`cd709a7`, jar `bee8c48...`), `fixtures` profile, fresh
`event_store_neg3` / `event_retry_neg3`.

**Evidence:** `logs/api-edge/`, `logs/config-matrix/`,
`logs/config-matrix2/`, `logs/config-matrix-summary.txt`,
`sql/future-attempt-acks.txt`, `logs/app-api-edge.log`.

> Severity note: DEF-11..14 and DEF-18..30 are **low/medium** fail-fast and
> error-mapping defects. The critical/high defects are DEF-4, DEF-7, DEF-9,
> DEF-10 and DEF-15/16.

---

## New defects

| # | Defect | Severity | Fix |
|---|---|---|---|
| 11 | `POST /api/fixture/acks/unknown` → **500** (unknown ack kind); client error should be 400 | Low | Add `@ExceptionHandler`/`@ControllerAdvice` mapping `IllegalArgumentException` → 400 |
| 12 | `POST /api/fixture/acks/success?attempt=0` (or negative) → **500** (ack record validation) | Low | Validate request params / map to 400 with a clear message |
| 13 | `POST /api/fixture/serialization/roundtrip?serializerName=unknown` → **500** (`EventSerializationException`) | Low | Map unknown serializer to 400 |
| 14 | `GET /api/fixture/key?type=unknown` → **500** (`IllegalArgumentException`) | Low | Map unknown key type to 400 |
| 15 | **Future `SuccessAck` attempt accepted**: retry row attempt=2, ack attempt=99 → event `H`, retry row deleted | **High** | Require `attempt == row.attempt` (or an explicit allowed range), not only `attempt >= row.attempt` |
| 16 | **Future `AcceptedAck` attempt accepted**: DELIVERY row attempt=2, ack attempt=99 → event `A` | **High** | Same attempt guard for accepted acks |
| 17 | Negative `dispatcher.thread-pool.concurrency-limit` silently treated as unlimited (`-1` → WARN "limit is 0") | Medium | Reject negative values at startup; only `0` means unlimited |
| 18 | `cleanup.interval=0` → startup fails with `IllegalArgumentException: null` (unclear) | Low | Validate cleanup interval > 0 with a clear message |
| 19 | `cleanup.batch-size=0` accepted (no validation) | Low | Validate `batch-size >= 1` |
| 20 | `cleanup.pause-between-batches=-1s` accepted (runtime risk) | Low | Validate pause >= 0 |
| 21 | Typo in a property path is silently ignored (`...retry.delivery.ack-timeout` instead of `...retry.ack-timeout`); app starts with defaults | Medium | Enable strict `@ConfigurationProperties` binding / unknown-field failure |
| 22 | `dispatcher.idempotent.ttl=0` accepted; cache effectively disabled | Low | Validate TTL > 0 or document that 0 disables dedup |
| 23 | `dispatcher.idempotent.max-size=0` accepted; cache effectively disabled | Low | Validate max-size > 0 or document the behavior |
| 24 | `local-queue capacity=0` → startup fails with `IllegalArgumentException: null` (unclear) | Low | Validate capacity >= 1 with a clear message |
| 25 | Empty `dispatcher.transports` → app starts, **no consumer**, health UP | Medium | Fail fast or expose readiness DOWN when no transport is configured |
| 26 | Empty `publisher.channels` → app fails with `NoSuchBeanDefinitionException` (unclear) | Low | Fail fast with "at least one channel is required" |
| 27 | `dispatcher.processing-retry.jitter=2` → raw `IllegalArgumentException` without a Spring failure `Description` | Low | Add a clear configuration failure analysis / message |
| 28 | `dispatcher.processing-retry.initial-delay=-1s` → same raw fail-fast | Low | Same |
| 29 | `dispatcher.processing-retry.max-delay < initial-delay` → same raw fail-fast | Low | Same |
| 30 | `dispatcher.processing-retry.total-retries=-1` → same raw fail-fast (no Description) | Low | Same |

### Evidence highlights

- Future-ack SQL: `sql/future-attempt-acks.txt` — both events terminal (`H`/`A`),
  no retry rows after attempt 99 was sent.
- API responses: `logs/api-edge/p*.out` show 500 for the four client-error
  endpoints.
- Config matrix: `logs/config-matrix-summary.txt` (and the raw logs) shows which
  values are rejected, which start, and which fail with `IllegalArgumentException: null`.
- Empty transports: `logs/config-matrix2/no-transports.log` contains no
  "Started" line in the short window but the app remains alive and logs the
  "no transports configured" warning; health is UP.

---

## Total

| Batch | Defects |
|---|---|
| Part 1 | 1..3 |
| Part 2 | 4..10 |
| Part 3 | 11..30 |
| **Total** | **30** |

## Priority

1. **Attempt guard** (DEF-15/16): a future attempt can forcibly move an event to
   `HANDLED`/`ACCEPTED` and delete retry rows.
2. **Ack-loss false DEAD** (DEF-4/9): retry ack publication without re-dispatch.
3. **Producer/topic recovery** (DEF-7): refresh metadata/recreate the producer.
4. **Health/readiness** (DEF-5/6/25) and **outbox visibility** (DEF-8).
5. Remaining fail-fast/error-mapping issues (DEF-11..14, 17..30): batch into a
   configuration/error-handling cleanup.
