# Test model execution report template

> Copy to `testing/test-model/runs/<YYYY-MM-DD_HH-mm>/REPORT.md`.
> Do not leave unfilled `TBD` in the final report.

---

## 1. Metadata

| Field | Value |
|---|---|
| Start date/time | |
| Operator | |
| `event-flow` branch | `feature/manual-retry-flag-bridge` |
| `event-flow` commit | |
| `event-flow-spring-example` commit | |
| Merge-base | `684fc7eade3b0aa0fb389312411099c5cf9483e4` |
| Artifact version | `2.0.0` / `0.0.1` |
| Java | `java -version` |
| Maven | `mvn -version` |
| OS | |
| Profile | `default` / `durable` |
| DBMS | PostgreSQL / MySQL / MSSQL |
| Kafka | `localhost:9092`, topic |
| Artifact | `target/event-flow-spring-example-0.0.1.jar` |
| SHA-256 jar | `sha256sum ...` |

---

## 2. Build and environment

### 2.1. Commands

```bash
cd /home/vovten/Projects/event-flow && mvn -q -DskipTests install
cd /home/vovten/Projects/event-flow-spring-example && mvn -q clean package
java -version
```

### 2.2. Checking the freshness of the library

```bash
unzip -p target/event-flow-spring-example-0.0.1.jar \
  BOOT-INF/lib/event-flow-core-2.0.0.jar > /tmp/core.jar
unzip -l /tmp/core.jar | grep -E 'AckHandler|RetrySchedulerSupport|EventSerializerFactory'
```

| Check | Result |
|---|---|
| `mvn clean package` succeeds | |
| `event-flow-core` in fat-jar is fresh | |
| `event-flow-spring` in fat-jar is fresh | |
| Application starts | |
| `/actuator/health` | |

### 2.3. Containers

```bash
docker ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
```

| Container | Status | Port |
|---|---|---|
| `my-postgres` | | 5432 |
| `mysql-db` | | 3306 |
| `ms-sql-server` | | 1433 |
| `broker` | | 9092 |
| `rabbitmq-test` | | 5672 |

---

## 3. Summary

| Category | Total | PASS | FAIL | BLOCKED | N/A |
|---|---:|---:|---:|---:|---:|
| P0 | | | | | |
| P1 | | | | | |
| P2 | | | | | |
| **Total** | | | | | |

**Verdict:** `PASS` / `PASS WITH RISKS` / `FAIL`.

**Verdict criterion:**

- `PASS` — all P0 PASS, no open critical FAIL;
- `PASS WITH RISKS` — all P0 PASS, there are P1 FAIL/BLOCKED with an accepted risk;
- `FAIL` — any P0 FAIL or a critical invariant is violated.

---

## 4. Results by scenario

### 4.1. Local retry (`10-retry-local.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| RT-L-01 | P0 | `HANDLED`, 1 call | | | `logs/rt-l-01.log`, SQL |
| RT-L-02 | P0 | `HANDLED`, 3 calls | | | |
| ... | | | | | |

### 4.2. Durable retry (`11-retry-durable.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| RT-D-01 | P0 | `HANDLED`, 3 calls | | | |
| RT-D-02 | P0 | `DEAD`, 5 calls | | | |
| ... | | | | | |

### 4.3. Delivery/watchdog (`12-retry-delivery.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| RT-DEL-01 | P0 | DELIVERY → `HANDLED` | | | |
| RT-DEL-02 | P0 | `UNDEFINED`, 0 rows | | | |
| ... | | | | | |

### 4.4. Lifecycle/acks/store (`13-lifecycle-acks-store.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| LIF-01 | P0 | `HANDLED` | | | |
| LIF-02 | P0 | no false `HANDLED` | | | |
| ... | | | | | |

### 4.5. Kafka (`14-kafka-transport.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| KAF-01 | P0 | backlog processed | | | |
| KAF-03 | P0 | poison skip | | | |
| KAF-05 | P0 | broadcast 3/3 | | | |
| ... | | | | | |

### 4.6. Stores (`15-store-dialects.md`)

| ID | P | DBMS | Expectation | Actual | Status |
|---|---|---|---|---|---|
| STO-01 | P0 | PG | `HANDLED` | | |
| STO-02 | P0 | MySQL | `HANDLED` | | |
| STO-03 | P0 | MSSQL | `HANDLED` | | |
| STO-13 | P1 | PG | concurrent init | | |

### 4.7. Serialization/API (`16-serialization-api.md`)

| ID | P | Expectation | Actual | Status |
|---|---|---|---|---|
| SER-01 | P0 | roundtrip | | |
| SER-03 | P0 | raw JSON, no `0x03` | | |
| SER-04 | P0 | legacy `0x7b` | | |
| ... | | | | |

### 4.8. Configuration (`17-spring-config.md`)

| ID | P | Expectation | Actual | Status |
|---|---|---|---|---|
| CFG-01 | P0 | `3/3` | | |
| CFG-02 | P0 | `4/0` | | |
| CFG-03 | P0 | override | | |
| CFG-18 | P1 | `enabled=false` → fail-fast | | |
| CFG-19 | P1 | lifecycle off → 0 rows | | |
| CFG-20 | P1 | dispatcher lifecycle off → status `P` | | |
| ... | | | | |

### 4.9. Observability/regression (`18-observability-regression.md`)

| ID | P | Expectation | Actual | Status |
|---|---|---|---|---|
| OBS-01 | P0 | transition logs | | |
| OBS-02 | P0 | scheduler start/stop | | |
| OBS-15 | P1 | orders 9/9; `domain-legacy` → `UNDEFINED`, without ack | | |
| ... | | | | |

### 4.10. Orders API (`19-orders-api.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| API-01 | P0 | `default` → `UNDEFINED` (`PERSISTED`), listener executes | | | HTTP + SQL + log |
| API-04 | P0 | `domain` → `UNDEFINED` (`PERSISTED`), listener executes | | | |
| API-05 | P0 | `domain-legacy` → `UNDEFINED`, without ack | | | |
| API-06 | P0 | `broadcast` → all partitions | | | |
| API-20 | P1 | Kafka down → `UNDEFINED` | | | |
| ... | | | | | |

### 4.11. Application components (`20-app-components.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| APP-01 | P0 | key beans start | | | log |
| APP-09 | P0 | outer Domain → `UNDEFINED`, without ack | | | |
| APP-10 | P0 | all 5 listeners | | | |
| APP-12 | P0 | key `custom-<orderId>` | | | Kafka headers/log |
| APP-13 | P0 | code=3, raw JSON | | | unit |
| APP-14 | P0 | custom store selection | | | log + 404 |
| APP-17 | P1 | 404/unknown mode | | | HTTP |
| ... | | | | | |

### 4.12. Manual retry flag bridge (`24-manual-retry-bridge.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| RT-MF-01 | P0 | flag → PROCESSING row, `retry_count` unchanged | | | SQL + log |
| RT-MF-02 | P0 | bridge leaves flag until transition | | | SQL |
| RT-MF-03 | P0 | DEAD row revived, policy kept | | | SQL |
| RT-MF-04 | P0 | `IN_PROGRESS` untouched, no duplicate | | | SQL |
| RT-MF-05 | P1 | DELIVERY row wins | | | SQL |
| RT-MF-06 | P1 | processing off → DELIVERY | | | SQL |
| RT-MF-07 | P1 | bridge off → no change | | | log + SQL |
| RT-MF-08 | P1 | PUBLISHED → DELIVERY | | | SQL |
| RT-MF-09 | P2 | other service not consumed | | | SQL |
| RT-MF-10 | P2 | two instances, one row | | | SQL |

### 4.13. Transactional outbox (`25-outbox.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| OUT-01 | P0 | commit: biz + store atomic, dispatch after commit, `H` | | | SQL + wiring |
| OUT-02 | P0 | rollback: no biz row, no store row, no dispatch | | | SQL + HTTP 500 |
| OUT-03 | P0 | `kill -9` after commit → `NEW` → watchdog `DELIVERY` → `H` | | | SQL + watchdog log |
| OUT-04 | P0 | fresh `NEW` not recovered; stale `NEW` recovered | | | SQL + log |
| OUT-05 | P1 | non-transactional publish unchanged | | | SQL |
| OUT-06 | P1 | outbox vs legacy wiring; legacy crash loses the event | | | `/wiring` + SQL |
| OUT-07 | P0 | duplicate eventId in one TX: no PG abort, one row | | | SQL + log |
| OUT-08 | P1 | atomic `saveOrIgnore`: first insert, duplicate false, one row | | | probe JSON |

### 4.14. Dispatcher backpressure (`26-dispatcher-backpressure.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| BP-01 | P0 | `limit=4`: bounded waves, 12/12 handled, ~3 s | | | burst + `/state` |
| BP-02 | P0 | small queue: rejected > 0, accepted bounded, no loss of accepted | | | burst JSON |
| BP-03 | P0 | `TRANSPORT` blocks, `INTERNAL` does not | | | dispatch JSON |
| BP-04 | P1 | permits released and reused | | | burst + `/state` |
| BP-05 | P1 | `limit=0`: all 12 concurrent (< 2.3 s) | | | burst + `/state` |
| BP-06 | P1 | startup logs policy and unlimited WARN | | | log |
| BP-07 | P1 | `REJECT`: < 500 ms, `OVERLOAD`, `attempts=1` | | | dispatch JSON |
| BP-08 | P1 | `REJECT`: exactly `limit` handlers, no amplification | | | `/state` |
| BP-09 | P1 | `REJECT` + `limit=0` fails startup | | | log |

> `BP-01/02/06..09` are `BLOCKED` until `event-flow` is rebuilt from
> `e698bea`+`19bfbf2`; the harness prints `library capabilities:`.

### 4.15. Kafka backpressure (`27-kafka-backpressure.md`)

| ID | P | Expectation | Actual | Status | Evidence |
|---|---|---|---|---|---|
| BP-KAF-01 | P0 | in-flight pause/resume, all handled, offsets ≥ N, no rebalance | | | DEBUG log + offsets |
| BP-KAF-02 | P1 | `BLOCK`+limit: pause/resume, all handled, no rebalance | | | DEBUG log + offsets |
| BP-KAF-03 | P1 | `REJECT`: only `limit` handlers run, no amplification, no rebalance | | | `/state` + log |

> `BP-KAF-03` is `BLOCKED` without the `REJECT` policy + `TRANSPORT` wiring.

---

## 5. Coverage of fixes and defects

### 5.1. Fixes

| ID | Scenario | Status | Comment |
|---|---|---|---|
| F-0001 | `KAF-01/02/04` | | |
| F-0002 | `LIF-09/10` | | |
| ... | | | |
| F-0026 | `SER-02`, `LIF-11` | | |

### 5.2. Defects

| ID | Scenario | Status | Comment |
|---|---|---|---|
| D-1 | `LIF-10` | | |
| D-2 | `STO-13` | | |
| D-3 | `STO-01/03` | | |
| D-4 | `RT-D-09` | | |
| D-5 | `LIF-07` | | |
| D-6 | `KAF-05` | | |
| D-7 | `STO-04` | `BLOCKED` | no H2 |

### 5.3. Application file coverage

| Metric | Plan | Actual |
|---|---:|---:|
| Java files `src/main/java` | 22 | |
| Resource files `src/main/resources` | 4 | |
| Files with at least one scenario | 26 | |
| Orders API scenarios (`API-*`) | 22 | |
| APP scenarios (`APP-*`) | 22 | |
| `BLOCKED` | `APP-02` + fixture gaps | |

**Wording:** "100% file/entry-point coverage of the test model". JaCoCo line/branch coverage was not measured.

---

## 6. Deviations

For each FAIL/BLOCKED:

### DEV-XX: <short name>

| Field | Value |
|---|---|
| Scenario | |
| Priority | P0/P1/P2 |
| Expectation | |
| Actual | |
| Reproduction | 1. ... 2. ... |
| Log | `logs/...` |
| SQL | `sql/...` |
| Impact | |
| Root cause hypothesis | |
| Status | OPEN / FIXED / ACCEPTED RISK / BLOCKED |

**Log fragment**

```text
...
```

**SQL fact**

```sql
-- ...
```

**Decision:** fix / accept the risk / move to a separate ticket.

---

## 7. Secrets and data

- [ ] There are no passwords/tokens in the logs.
- [ ] There are no credentials in the report.
- [ ] Test DBs can be recreated.
- [ ] There is no personal data.

Check:

```bash
grep -Ei 'password|secret|token|authorization' logs/*.log || echo 'clean'
```

---

## 8. Cleanup

```bash
# остановить приложение
pkill -f 'event-flow-spring-example-0.0.1.jar' || true

# очистить тестовые таблицы — только после подтверждения пользователя
docker exec my-postgres psql -U vova -d eventflow -c \
  'TRUNCATE event_retry, event_store;'

# удалить временный topic
kcat -b localhost:9092 -t "$TOPIC" -X purge || true
```

| Action | Done |
|---|---|
| Application stopped | |
| Tables cleaned | |
| Temporary topics deleted | |
| Logs saved | |

---

## 9. Artifacts

```
testing/test-model/runs/<timestamp>/
├── REPORT.md
├── build/
│   ├── mvn-install.log
│   └── mvn-package.log
├── logs/
│   ├── app-default.log
│   ├── app-durable.log
│   └── ...
├── sql/
│   ├── before.sql
│   └── after.sql
└── screenshots/ (опционально)
```

---

## 10. Signature

| Role | Name | Date |
|---|---|---|
| Executor | | |
| Reviewer | | |

**Final verdict:** `PASS` / `PASS WITH RISKS` / `FAIL`.

**Open risks:**

1. ...
2. ...
