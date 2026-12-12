# Scenarios: store and SQL dialects

**Scope:** `JdbcLifecycleRepository`, `JdbcEventRetryStore`, `JdbcEventStore`, transactions, JSON/payload, cleanup, HikariCP.
**Covers:** F-0002, F-0005, F-0011, F-0012, F-0020, F-0021, F-0023, F-0026, D-1, D-5.

---

## 1. Environments

| DBMS | URL | User | Password | Client |
|---|---|---|---|---|
| PostgreSQL | `jdbc:postgresql://localhost:5432/eventflow` | `vova` | `secret` | `docker exec -i my-postgres psql -U vova -d eventflow` |
| MySQL | `jdbc:mysql://localhost:3306/testdb?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=UTC` | `testuser` | `testpassword` | `docker exec -i mysql-db mysql -utestuser -ptestpassword testdb` |
| MSSQL | `jdbc:sqlserver://localhost:1433;databaseName=eventflow;encrypt=true;trustServerCertificate=true` | `sa` | `Str0ngP@ssw0rd` | `docker exec -i ms-sql-server /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'Str0ngP@ssw0rd' -C -d eventflow` |

The MySQL driver must be `com.mysql.cj.jdbc.Driver`.

---

## 2. Scenario matrix

| ID | P | DBMS | Check | Expectation |
|---|---|---|---|---|
| STO-01 | P0 | PostgreSQL | full lifecycle | `HANDLED`, retry row deleted |
| STO-02 | P0 | MySQL | full lifecycle | `HANDLED`, no SQL errors |
| STO-03 | P0 | MSSQL | full lifecycle | `HANDLED`, no SQL errors |
| STO-04 | P2 | H2 | profile availability | `BLOCKED`, H2 is not configured |
| STO-05 | P1 | PostgreSQL | payload/attempt types | payload is read, attempt integer |
| STO-06 | P2 | all | SQL injection via eventId | parameterized query, no injection |
| STO-07 | P1 | PostgreSQL | rollback metadata null | 0 rows |
| STO-08 | P1 | PostgreSQL | cleanup + retry rows | no orphan rows |
| STO-09 | P2 | all | `retry_count` | monotonic, non-negative |
| STO-10 | P2 | PostgreSQL | corrupt payload | scheduler dead-letter, DB does not crash |
| STO-11 | P2 | Oracle | live Oracle | `BLOCKED`, no instance |
| STO-12 | P2 | all | reserved words | tables/columns do not conflict |
| STO-13 | P1 | PostgreSQL | concurrent schema init | both instances start, no `pg_type` duplicate |

---

## 3. Detailed procedures

### STO-01. PostgreSQL full lifecycle

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --spring.datasource.url=jdbc:postgresql://localhost:5432/eventflow \
  --spring.datasource.username=vova \
  --spring.datasource.password=secret
```

```bash
curl -s -X POST 'http://localhost:8080/api/retry-tests?failures=2&policy=default'
```

**SQL**

```sql
SELECT event_id, status, retry_count,
       length(payload) AS payload_len,
       created_at, updated_at
FROM event_store
WHERE event_id = :id;

SELECT retry_kind, attempt, state, reason, policy_name,
       next_attempt_at, claimed_by, claimed_until
FROM event_retry
WHERE event_id = :id;
```

**Expectation**

- `event_store`: `HANDLED`, `retry_count=2`;
- `event_retry`: 0 rows;
- `payload_len > 0`;
- no `PSQLException`, `SQLException` errors.

---

### STO-02. MySQL full lifecycle

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --spring.datasource.url='jdbc:mysql://localhost:3306/testdb?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=UTC' \
  --spring.datasource.username=testuser \
  --spring.datasource.password=testpassword \
  --spring.datasource.driver-class-name=com.mysql.cj.jdbc.Driver
```

Repeat `failures=2`.

```bash
docker exec -i mysql-db mysql -utestuser -ptestpassword testdb -e \
  "SELECT event_id,status,retry_count FROM event_store WHERE event_id='$EVENT_ID';
   SELECT retry_kind,attempt,state,reason FROM event_retry WHERE event_id='$EVENT_ID';"
```

**Expectation**

- `HANDLED`, `retry_count=2`;
- retry rows are empty;
- no `Communications link failure`, `Public Key Retrieval is not allowed`, `Unknown database`.

**MySQL pitfalls:**

- the URL with `allowPublicKeyRetrieval=true` is required for caching_sha2_password;
- `serverTimezone=UTC`;
- `driver-class-name` must not remain the PostgreSQL driver.

---

### STO-03. MSSQL full lifecycle

```bash
MSYS_NO_PATHCONV=1 docker exec -i ms-sql-server \
  /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P 'Str0ngP@ssw0rd' -C -d eventflow \
  -Q "SELECT COUNT(*) FROM event_store;"
```

Starting the application:

```bash
java -jar target/event-flow-spring-example-0.0.1.jar \
  --spring.profiles.active=durable \
  --spring.datasource.url='jdbc:sqlserver://localhost:1433;databaseName=eventflow;encrypt=true;trustServerCertificate=true' \
  --spring.datasource.username=sa \
  --spring.datasource.password='Str0ngP@ssw0rd' \
  --spring.datasource.driver-class-name=com.microsoft.sqlserver.jdbc.SQLServerDriver
```

Repeat `failures=2`.

**Expectation**

- `HANDLED`;
- no `Login failed`, `The server certificate failed`, `Invalid object name 'event_store'`;
- `-C` is required for sqlcmd 18+;
- without `MSYS_NO_PATHCONV=1` the path may break in Git Bash.

---

### STO-04. H2

The repository has no H2 profile and no runtime driver.

**Expectation:** `BLOCKED (no H2 profile)`. Do not count as PASS and do not add H2 just for the test.

---

### STO-05. Payload/attempt types

```sql
SELECT pg_typeof(payload), pg_typeof(created_at) FROM event_store LIMIT 1;
SELECT attempt, next_attempt_at, claimed_until FROM event_retry LIMIT 1;
```

**Expectation**

- payload — text/json/varchar, read in full;
- `attempt` — integer, the comparison `attempt <= maxAttempts` works;
- timestamps with timezone are consistent;
- no `Bad value for type int` / `Cannot convert`.

---

### STO-06. SQL injection via eventId

Create an event, then query:

```bash
EVENT_ID="x' OR '1'='1"
curl -s "http://localhost:8080/api/retry-tests/$(python3 -c 'import urllib.parse,sys; print(urllib.parse.quote(sys.argv[1]))' "$EVENT_ID")"
```

**Expectation**

- 404/empty, not 500;
- parameterized query;
- the table is not cleared, other events are not affected;
- no SQL syntax error in the log.

---

### STO-07. Rollback metadata null

See `LIF-11`.

**Expectation**

- 0 new rows;
- no "half-written" event;
- `event_store` and `event_retry` contain no orphans.

---

### STO-08. Cleanup

See `LIF-13`, `LIF-14`.

Check for orphan rows:

```sql
SELECT r.*
FROM event_retry r
LEFT JOIN event_store e ON e.event_id = r.event_id
WHERE e.event_id IS NULL;
```

**Expectation:** 0 rows after cleanup.

---

### STO-09. `retry_count`

```sql
SELECT event_id, status, retry_count
FROM event_store
ORDER BY updated_at DESC
LIMIT 20;
```

**Expectation**

- `retry_count >= 0`;
- does not decrease on local retry;
- grows on durable re-publish (automatic transition to `NEW`, INV-10);
- does not grow on manual retry via REST or the legacy `retry` flag (INV-10);
- local retry does not increment the counter;
- after `HANDLED` it is not reset to 0.

---

### STO-10. Corrupt payload

See `RT-D-09`, `RT-DEL-06`.

Additionally verify that the DB remains available:

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8080/actuator/health
```

**Expectation:** 200/204, the pool is not exhausted.

---

### STO-11. Oracle `RAW(16)` (F-0004)

**There is no live Oracle in the environment.**

**Expectation if Oracle is available:**

- UUID columns are created as `RAW(16)`, not `BINARY(16)`;
- `tableExists` works in the target schema;
- insert/read of UUID passes.

Current status: `BLOCKED (no Oracle)`. Do not substitute H2 and do not count as PASS.

---

### STO-12. Reserved words

Check the DDL on the dialects:

- tables `event_store`, `event_retry`;
- columns `status`, `state`, `key`, `value`, `attempt`, `service`.

**Expectation**

- names do not conflict with reserved words;
- quotes/backticks/brackets are used as needed per dialect;
- `SELECT/INSERT/UPDATE` pass on PG/MySQL/MSSQL;
- no `syntax error at or near "status"`.

---

### STO-13. Concurrent schema init (D-2)

Create an empty DB:

```bash
docker exec -i my-postgres psql -U vova -d postgres -c \
  'CREATE DATABASE eventflow_ddl;'
```

Start two instances simultaneously on different ports:

```bash
for port in 8081 8082; do
  java -jar target/event-flow-spring-example-0.0.1.jar \
    --server.port=$port \
    --spring.datasource.url=jdbc:postgresql://localhost:5432/eventflow_ddl \
    --spring.datasource.username=vova \
    --spring.datasource.password=secret \
    --logging.file.name="testing/test-model/runs/store/ddl-$port.log" &
done
sleep 20
for port in 8081 8082; do
  curl -s -o /dev/null -w "$port:%{http_code}\n" "http://localhost:$port/actuator/health" || true
done
pkill -f 'eventflow_ddl' || true
```

**Expectation**

- both came up;
- one created the tables, the other survived the abort/race;
- no `duplicate key value violates unique constraint "pg_type_typname_nsp_index"`;
- no `current transaction is aborted`;
- the DB has exactly one set of tables.

**Check**

```bash
grep -Ei 'pg_type|current transaction is aborted|Failed to initialize' testing/test-model/runs/store/ddl-*.log
docker exec -i my-postgres psql -U vova -d eventflow_ddl -c '\dt'
```

**Regression:** one instance fails at startup — FAIL (D-2).

---

## 4. Known dialect differences

| Aspect | PostgreSQL | MySQL | MSSQL |
|---|---|---|---|
| `RETURNING` | yes | no | `OUTPUT` |
| `ON CONFLICT` | yes | `ON DUPLICATE KEY` | `MERGE` |
| `LIMIT` | yes | yes | `TOP`/`OFFSET FETCH` |
| `now()` | yes | `NOW()` | `GETDATE()` |
| boolean | `boolean` | `tinyint(1)` | `bit` |
| text | `text` | `longtext` | `nvarchar(max)` |

If the repository uses dialect-specific SQL, it must be selected via `DatabaseType`, not hardcoded.

---

## 5. PASS criteria

- [ ] PostgreSQL/MySQL/MSSQL pass full lifecycle.
- [ ] No SQL errors or connection leaks.
- [ ] Payload and timestamps are read without loss.
- [ ] Cleanup does not leave orphan rows.
- [ ] SQL injection via eventId is impossible.
- [ ] H2/Oracle are honestly marked `BLOCKED`, not PASS.
