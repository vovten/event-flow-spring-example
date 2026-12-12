# Environment, build and run

**Date:** 2026-11-16
**OS:** Linux
**Java:** 21
**Maven:** 3.8.7
**Application:** `event-flow-spring-example` 0.0.1, Spring Boot 3.2.3
**Library:** `event-flow` 2.0.0 (transactional outbox, `OUT-*`); earlier scenarios were authored against 1.4.0

---

## 1. Directories

| Purpose | Path |
|---|---|
| Library | `/home/vovten/Projects/event-flow` |
| Application | `/home/vovten/Projects/event-flow-spring-example` |
| Local Maven repo | `~/.m2/repository` |
| Fat-jar | `target/event-flow-spring-example-0.0.1.jar` |
| Run logs | `testing/test-model/runs/<timestamp>/` (create) |

---

## 2. Library build

```bash
cd /home/vovten/Projects/event-flow
git status --short
git branch --show-current
mvn -q -DskipTests install         # installs event-flow-core/spring 2.0.0
```

The `OUT-*` scenarios require 2.0.0: `OutboxTransactionalEventPublisher` and the
`NEW` watchdog recovery are absent in 1.4.0. The example `pom.xml` must point at
`event-flow-spring` 2.0.0.

The `BP-*` scenarios require the backpressure plan commits `e698bea`
(acquire-before-submission + the Spring `TRANSPORT` wiring) and `19bfbf2`
(`DispatcherOverloadPolicy`). A stale 2.0.0 can contain `DispatchOrigin` in
`event-flow-core` while `event-flow-spring` still calls `dispatch(event)`
(`INTERNAL`) — the queue then never fills. Verify the capabilities from the
example fat-jar:

```bash
unzip -p target/event-flow-spring-example-0.0.1.jar \
  BOOT-INF/lib/event-flow-core-2.0.0.jar > /tmp/ef-core.jar
unzip -l /tmp/ef-core.jar | grep DispatcherOverloadPolicy   # step 3

unzip -p target/event-flow-spring-example-0.0.1.jar \
  BOOT-INF/lib/event-flow-spring-2.0.0.jar > /tmp/ef-spring.jar
unzip -p /tmp/ef-spring.jar \
  io/github/vovten/eventflow/autoconfig/config/DispatcherConfiguration.class \
  | strings | grep TRANSPORT                                 # step 1 wiring
```

`run_dispatcher_backpressure.py` performs the same check and prints
`library capabilities: transportWiring=... overloadPolicy=...`.

For a full library check:

```bash
mvn -q clean verify
```

Expectation: `event-flow-core` and `event-flow-spring` installed as `2.0.0`.

### 2.1. Checking the installed version

```bash
ls -l ~/.m2/repository/io/github/vovten/event-flow-core/2.0.0/
ls -l ~/.m2/repository/io/github/vovten/event-flow-spring/2.0.0/
```

The `RT-MF-*` and `OUT-*` scenarios require 2.0.0. The application `pom.xml`
must point at `event-flow-spring` 2.0.0.

---

## 3. Application build

```bash
cd /home/vovten/Projects/event-flow-spring-example
mvn clean package -DskipTests
```

**`clean` is mandatory.** An incremental build may leave the old fat-jar.

### 3.1. Checking the freshness of the library in the fat-jar

```bash
unzip -l target/event-flow-spring-example-0.0.1.jar \
  | grep -E 'event-flow-(core|spring)'
```

Expectation: `event-flow-core-2.0.0.jar`, `event-flow-spring-2.0.0.jar`, the date is after the library build.

Additionally:

```bash
unzip -p target/event-flow-spring-example-0.0.1.jar \
  BOOT-INF/lib/event-flow-core-2.0.0.jar > /tmp/ef-core.jar
unzip -p /tmp/ef-core.jar META-INF/maven/io.github.vovten/event-flow-core/pom.properties
```

Compare `Build-Jdk`/version/date with `~/.m2`. If the date is old — repeat `clean package`.

---

## 4. Infrastructure

### 4.1. Containers

| Name | Image | Port | Purpose |
|---|---|---|---|
| `broker` | `apache/kafka-native:latest` | 9092 | Kafka |
| `my-postgres` | `postgres:16` | 5432 | PostgreSQL |
| `mysql-db` | `mysql:latest` (9.7) | 3306 | MySQL |
| `ms-sql-server` | `mcr.microsoft.com/mssql/server:2019-latest` | 1433 | MSSQL |
| `rabbitmq-test` | `rabbitmq:3-management-alpine` | 5672/15672 | not used by the application |

Check:

```bash
docker ps --format '{{.Names}}\t{{.Image}}\t{{.Ports}}'
```

### 4.2. PostgreSQL

```bash
docker exec my-postgres psql -U vova -d eventflow -c 'select version();'
```

Application parameters:

```
url:      jdbc:postgresql://localhost:5432/eventflow
username: vova
password: secret
```

### 4.3. MySQL

```bash
docker exec mysql-db mysql -utestuser -ptestpassword testdb -e 'select version();'
```

Parameters:

```
url:      jdbc:mysql://localhost:3306/testdb?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=UTC
username: testuser
password: testpassword
driver:   com.mysql.cj.jdbc.Driver
```

### 4.4. MSSQL

```bash
docker exec ms-sql-server /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P 'Str0ngP@ssw0rd' -C -Q 'select @@version'
```

Parameters:

```
url:      jdbc:sqlserver://localhost:1433;databaseName=eventflow;encrypt=true;trustServerCertificate=true
username: sa
password: Str0ngP@ssw0rd
driver:   com.microsoft.sqlserver.jdbc.SQLServerDriver
```

### 4.5. Kafka

```bash
kcat -b localhost:9092 -L
```

Check topic `test2` and partitions. If the topic is missing — create it or let the application auto-create.

---

## 5. Application startup

### 5.1. Default profile

```bash
cd /home/vovten/Projects/event-flow-spring-example
mkdir -p testing/test-model/runs/$(date +%Y%m%d-%H%M%S)
LOG=testing/test-model/runs/$(date +%Y%m%d-%H%M%S)/app-default.log
java -jar target/event-flow-spring-example-0.0.1.jar \
  --logging.file.name="$LOG" \
  > /dev/null 2>&1 &
echo $! > /tmp/ef-app.pid
```

Or in the foreground:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar
```

### 5.2. Durable profile

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --logging.file.name=testing/test-model/runs/durable/app.log
```

### 5.3. Accelerated retry profile

For scenarios where the exact backoff is not checked:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --event-flow.publisher.lifecycle.retry.interval=1s \
  --event-flow.publisher.lifecycle.retry.ack-timeout=3s \
  --event-flow.dispatcher.processing-retry.initial-delay=100ms \
  --event-flow.dispatcher.processing-retry.jitter=0.0
```

### 5.4. Outbox (fixtures + isolated tables)

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=fixtures \
  --server.port=8098 \
  --event-flow.publisher.lifecycle.store.table-name=evf_out_store_<run> \
  --event-flow.publisher.lifecycle.retry.table-name=evf_out_retry_<run> \
  --fixture.outbox.biz-table=evf_out_biz_<run> \
  --event-flow.publisher.lifecycle.retry.new-event-timeout=3s
```

Checks:

```bash
curl -s localhost:8098/api/fixture/wiring   # publisher: OutboxTransactionalEventPublisher
```

The outbox is enabled by default for `transactional=true` + lifecycle; disable it
with `--event-flow.publisher.outbox-enabled=false` to compare the legacy wrapper
(`TransactionalEventPublisher`).

### 5.4a. Dispatcher backpressure (fixtures + local-queue only)

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8083 \
  --spring.profiles.active=fixtures \
  --spring.config.additional-location=file:testing/test-model/harness/etc/evf-backpressure.yaml \
  --event-flow.dispatcher.thread-pool.concurrency-limit=4 \
  --event-flow.publisher.lifecycle.store.table-name=evf_bp_store_<run> \
  --event-flow.publisher.lifecycle.retry.table-name=evf_bp_retry_<run> \
  --event-flow.publisher.lifecycle.retry.delivery.enabled=false
```

`evf-backpressure.yaml` sets the shared local-queue `capacity: 64`; use
`evf-backpressure-full.yaml` (`capacity: 4`) for the queue-full scenario. Checks:

```bash
curl -s localhost:8083/actuator/health
curl -s -X POST 'localhost:8083/api/fixture/backpressure/burst?count=4&delayMs=1000'
```

### 5.4b. Kafka backpressure (isolated one-partition topic)

```bash
docker run --rm --network host apache/kafka:latest \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic evf-bpkaf-manual \
  --partitions 1 --replication-factor 1

EVF_TOPIC=evf-bpkaf-manual EVF_GROUP=evf-bpkaf-manual \
EVF_MAX_IN_FLIGHT=2 EVF_MAX_BUFFERED=4 \
java -jar target/event-flow-spring-example-0.0.1.jar \
  --server.port=8084 \
  --spring.profiles.active=fixtures \
  --spring.config.additional-location=file:testing/test-model/harness/etc/evf-kafka-backpressure.yaml \
  --event-flow.publisher.lifecycle.retry.delivery.enabled=false \
  --logging.level.io.github.vovten.eventflow.transport.incoming.kafka=DEBUG
```

Pause/resume oracle:

```bash
grep 'Paused partitions due to backpressure' <log>
grep 'Resumed partitions after backpressure' <log>
```

`run_kafka_backpressure.py` creates/deletes the per-scenario topics itself.

### 5.5. Debug logs

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --logging.level.io.github.vovten.eventflow.lifecycle=DEBUG \
  --logging.level.io.github.vovten.eventflow.dispatcher=DEBUG \
  --logging.level.io.github.vovten.eventflow.transport=DEBUG
```

### 5.6. Startup check

```bash
curl -s -o /dev/null -w '%{http_code}\n' \
  http://localhost:8080/api/retry-tests/00000000-0000-0000-0000-000000000000
```

Expectation: `404` (the application is alive, event not found).

---

## 6. Overrides for scenarios

Spring Boot accepts overrides via `--key=value`.

> **Important (Spring Boot limitation):** you cannot override an individual list
> element such as `--event-flow.dispatcher.transports[1].consumer-group=...` or
> `--event-flow.publisher.channels[1].transports[0].servers=...`: binding a list
> over YAML fails with `... were left unbound`. For such scenarios
> use an additional YAML:
>
> ```bash
> java -jar target/event-flow-spring-example-0.0.1.jar >   --spring.config.additional-location=file:/tmp/scenario.yaml
> ```
>
> In YAML, override the entire list (`transports` or `channels`).

### 6.1. Policies

```bash
--event-flow.dispatcher.processing-retry.total-retries=5
--event-flow.dispatcher.processing-retry.local-max-retries=2
--event-flow.dispatcher.processing-retry.local-retry-cap=10
--event-flow.dispatcher.processing-retry.initial-delay=500ms
--event-flow.dispatcher.processing-retry.multiplier=1.5
--event-flow.dispatcher.processing-retry.max-delay=4s
--event-flow.dispatcher.processing-retry.jitter=0.0
```

### 6.2. Named policy

```bash
--event-flow.dispatcher.processing-retry.policies.custom-order-policy.total-retries=3
--event-flow.dispatcher.processing-retry.policies.custom-order-policy.local-max-retries=0
--event-flow.dispatcher.processing-retry.policies.custom-order-policy.initial-delay=0ms
```

### 6.3. Exception filters

```bash
--event-flow.dispatcher.processing-retry.no-retry-on[0]=java.lang.IllegalStateException
--event-flow.dispatcher.processing-retry.retry-on[0]=java.lang.IllegalStateException
```

### 6.4. Outbox

```bash
--event-flow.publisher.outbox-enabled=false
--event-flow.publisher.lifecycle.retry.new-event-timeout=3s
--fixture.outbox.biz-table=evf_out_biz_<run>
```

### 6.5. Durable

```bash
--event-flow.publisher.lifecycle.retry.delivery.enabled=true
--event-flow.publisher.lifecycle.retry.processing.enabled=true
--event-flow.publisher.lifecycle.retry.interval=1s
--event-flow.publisher.lifecycle.retry.ack-timeout=3s
--event-flow.publisher.lifecycle.retry.delivery.max-retries=2
--event-flow.publisher.lifecycle.retry.processing.max-attempts=2
```

### 6.6. Local queue capacity

```bash
--event-flow.dispatcher.transports[0].capacity=1
```

`capacity` is set in the dispatcher transport. If the publisher channel `local-queue`
has a different value, startup fails with a capacity mismatch message.
Therefore, with `capacity=1`, also set `capacity: 1` in
`event-flow.publisher.channels[0].transports[0]` (via an additional YAML).

### 6.7. Dispatcher concurrency and overload policy

```bash
--event-flow.dispatcher.thread-pool.concurrency-limit=4
--event-flow.dispatcher.thread-pool.overload-policy=block   # default
--event-flow.dispatcher.thread-pool.overload-policy=reject  # requires limit > 0
```

`REJECT` with `concurrency-limit=0` fails the context at startup. The capacity
of the shared local queue is set on the **dispatcher** transport and must match
the publisher channel transport (see §6.6), e.g.
`testing/test-model/harness/etc/evf-backpressure*.yaml`.

### 6.8. Another DB

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.datasource.url='jdbc:mysql://localhost:3306/testdb?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=UTC' \
  --spring.datasource.username=testuser \
  --spring.datasource.password=testpassword \
  --spring.datasource.driver-class-name=com.mysql.cj.jdbc.Driver \
  --event-flow.publisher.lifecycle.store.table-name=event_store_test
```

---

## 7. Working with the DB

### 7.1. PostgreSQL

```bash
docker exec my-postgres psql -U vova -d eventflow -c '\dt'
docker exec my-postgres psql -U vova -d eventflow -c \
  'select event_id, status, retry_count, error_details from event_store order by created_at desc limit 10;'
docker exec my-postgres psql -U vova -d eventflow -c \
  'select event_id, retry_kind, attempt, state, reason, policy_name, next_attempt_at from event_retry order by updated_at desc limit 20;'
```

### 7.2. MySQL

```bash
docker exec mysql-db mysql -utestuser -ptestpassword testdb -e \
  'select event_id, status, retry_count from event_store order by created_at desc limit 10;'
docker exec mysql-db mysql -utestuser -ptestpassword testdb -e \
  'show create table event_store\G'
```

### 7.3. MSSQL

```bash
docker exec ms-sql-server /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P 'Str0ngP@ssw0rd' -C -d master -Q \
  "select top 10 event_id, status, retry_count from event_store order by created_at desc;"
```

### 7.4. Cleanup

One event at a time:

```sql
DELETE FROM event_retry WHERE event_id = :event_id;
DELETE FROM event_store WHERE event_id = :event_id;
```

Before mass cleanup — user confirmation:

```sql
TRUNCATE event_retry;
TRUNCATE event_store;
```

---

## 8. Kafka

### 8.1. Metadata

```bash
kcat -b localhost:9092 -L
```

### 8.2. Sending a message

```bash
printf '%s\n' '{"eventId":"..."}' | kcat -b localhost:9092 -t test2 -P
```

### 8.3. Reading

```bash
kcat -b localhost:9092 -t test2 -p 0 -o beginning -e
```

### 8.4. Consumer group

If `kafka-consumer-groups.sh` is available (may be absent in the environment):

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group event-flow-group
```

Otherwise use:
- `kcat -L` for partitions;
- application logs;
- Java AdminClient/test fixture;
- Kafka UI, if running.

### 8.5. Resetting offsets

Only after confirmation. Do not use `--delete` on shared topics.

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group event-flow-group --topic test2 --reset-offsets --to-earliest --execute
```

---

## 9. API commands

### 9.1. Retry

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=default&message=smoke'
curl -s 'http://localhost:8080/api/retry-tests/<eventId>'
```

### 9.2. Orders

```bash
curl -s -X POST 'http://localhost:8080/api/orders/createOrder?scenario=default' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"John Doe","product":"Laptop","quantity":1,"price":999.99}'
```

Scenarios: `default`, `null-id`, `raw-external`, `domain`, `domain-legacy`, `broadcast`, `internal`, `internal-prepare`, `envelope-domain`.

---

## 10. Stopping

```bash
kill -TERM "$(cat /tmp/ef-app.pid)"
```

Check:

- exit code;
- shutdown time;
- `KafkaInTransport stopped`;
- `UnifiedEventDispatcher stopped`;
- `HikariPool-1 - Shutdown completed`;
- no stuck `processing-retry-scheduler`/`delivery-retry-scheduler`.

---

## 11. Known pitfalls

| Pitfall | Symptom | Action |
|---|---|---|
| Stale fat-jar | old dates/versions in `BOOT-INF/lib` | `mvn clean package` |
| Application already running | `Port 8080 already in use` | `pgrep -af java` |
| Contaminated DB | unexpected `DEAD`/`PENDING` | baseline + cleanup |
| Kafka backlog | foreign events in `test2` | separate topic/group |
| `PERSISTED` instead of `MANAGED` | no delivery-retry | check `lifecycle()` |
| `processing.retry.enabled=false` | `FAILED` instead of `DEAD` | enable durable |
| `local-max-retries` from annotation | does not match yaml | look at effective policy |
| `jitter>0` | floating intervals | tolerance/retry |
| `service-name` | watchdog does not see events | `my-microservice` |
| `event_retry` not created | `auto-init-schema=false` | enable or create DDL |
| MSSQL `master` | table in master | separate DB/schema |
| MySQL `TIMESTAMP` | microsecond loss | check `DATETIME(6)` |

---

## 12. Minimal smoke run

```bash
# 1. сборка
cd /home/vovten/Projects/event-flow && mvn -q -DskipTests install
cd /home/vovten/Projects/event-flow-spring-example && mvn -q clean package -DskipTests

# 2. проверка jar
unzip -l target/event-flow-spring-example-0.0.1.jar | grep event-flow

# 3. старт
java -jar target/event-flow-spring-example-0.0.1.jar > /tmp/ef-smoke.log 2>&1 &
sleep 12

# 4. smoke
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2'
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=-1'
curl -s -X POST 'http://localhost:8080/api/orders/createOrder' \
  -H 'Content-Type: application/json' \
  -d '{"customerName":"Smoke","product":"P","quantity":1,"price":1.0}'

# 5. БД
docker exec my-postgres psql -U vova -d eventflow -c \
  'select event_id, status, retry_count from event_store order by created_at desc limit 5;'
docker exec my-postgres psql -U vova -d eventflow -c \
  'select event_id, retry_kind, attempt, state, reason from event_retry;'
```

Expectation:

- `failures=2` → `HANDLED`, `retry_count=0`, no `event_retry`;
- `failures=-1` → `FAILED`, no `event_retry` (default profile);
- orders (`scenario=default`, `PERSISTED`) → `UNDEFINED`, listener executes, no `event_retry`;
- orders (`scenario=internal`, `MANAGED`) → `HANDLED`.
