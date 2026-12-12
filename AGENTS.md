# AGENTS.md

Spring Boot 3.2.3 (Java 17+) example application for the **event-flow** library
(`io.github.vovten:event-flow-*` 2.0.0, resolved from the local Maven repository).
Demonstrates event-driven architecture: event publishing, channels
(local-queue / Kafka / broadcast), durable delivery and processing retries.

## Layout

```
pom.xml                     Spring Boot 3.2.3, event-flow-core/spring 2.0.0, H2/MySQL/PostgreSQL/MSSQL drivers
src/main/java/.../example/
  web/                      OrderController (REST /api/orders), RetryTestController (/api/retry-tests)
  fixture/                  FixtureController + test events/listeners — active ONLY with the fixtures profile
  retry/                    RetryDemoEvent, RetryDemoListener, FailureTracker (in-memory!)
  listener/                 OrderEventListener (all orders-event handlers)
  serialization/            MyJsonSerializer (code=3, JSON without a magic byte)
  infrastructure/           CustomKafkaKeyResolver (custom-<orderId>), CustomEventStore
  event/                    InternalOrderCreatedEvent, ExternalOrderCreatedEvent, BroadCast..., Domain..., Envelope...
src/main/resources/
  application.yaml          default profile (local-queue + kafka test2, db-store lifecycle)
  application-durable.yaml  durable delivery and processing retries
  application-fixtures.yaml isolated event_store_pub tables, delivery retry for fixtures
  application-h2.yaml       H2 profile (no external DB)
  test-curl.txt             manual curl commands
docs/                       documentation: reviews/ (tracked); defects/, defect-hunt/, archive/ (local, git-ignored)
testing/                    executable test assets (see testing/README.md):
  test-model/               event-flow verification test model:
    00-plan.md              strategy, phases, criteria
    03-environment.md       build, run, DB/Kafka access, commands
    scenarios/*.md          scenario procedures (RT-L/RT-D/RT-DEL/LIF/KAF/STO/SER/CFG/OBS/API/APP/CORE/PUB/ENV/KEY)
    harness/                REUSABLE run scripts + etc/ (/tmp fixtures)
    runs/<date>_<name>/     run evidence: REPORT.md, results/*.tsv, logs/, sql/
  load-tests/               k6 load tests: k6/*.js (smoke/step/baseline/backpressure), scripts/*.sh, config/
```

## Build and run

```bash
mvn clean package -DskipTests        # → target/event-flow-spring-example-0.0.1.jar
java -jar target/event-flow-spring-example-0.0.1.jar                    # default (port 8080)
java -jar target/... --spring.profiles.active=durable                   # durable retries
java -jar target/... --spring.profiles.active=fixtures                  # + /api/fixture/*
java -jar target/... --spring.profiles.active=h2                        # no external DB
```

Infrastructure (docker): `my-postgres` (5432, DB eventflow, vova/secret),
`mysql-db` (3306, testdb, testuser/testpassword), `ms-sql-server` (1433,
sa/Str0ngP@ssw0rd), `broker` (Kafka 9092, topic test2). Details and commands in
`testing/test-model/03-environment.md`.

## How to run the test cases

Scenarios live in `testing/test-model/scenarios/*.md`; the executor is the harness:

```bash
export EVF_RUN=testing/test-model/runs/<date>_<name>     # directory for a new run
mkdir -p "$EVF_RUN"/{logs,results,sql}
cp testing/test-model/harness/etc/evf-*.yaml /tmp/       # /tmp fixtures (see harness/etc/README.md)
python3 testing/test-model/harness/run_stage_a.py        # then the further stages — see harness/README.md
```

Results go to `$EVF_RUN/results/*.tsv`; when the run is complete, fill in
`REPORT.md` in the run directory (status template: PASS/FAIL/BLOCKED/N-A —
`testing/test-model/00-plan.md` §8).

## Gotchas that break runs

- `*.log` and `*.log.console` are git-ignored; a run commit includes REPORT.md,
  results/, sql/, and the scripts (in `harness/`).
- `kcat -p all` is unreliable — read Kafka partitions explicitly (0/1/2).
- The `fixtures` profile disables processing-retry — for durable scenarios on top
  of it add `--event-flow.publisher.lifecycle.retry.processing.enabled=true`.
- `dispatcher.enabled=false` is incompatible with the `fixtures` profile
  (FixtureController requires the EventDispatcher bean).
- Partial CLI overrides of Spring Boot lists do not bind — use
  `--spring.config.additional-location` with a full YAML (ready-made ones in `harness/etc/`).

## Load tests

`testing/load-tests/scripts/run-k6.sh` (smoke/step/baseline from
`testing/load-tests/k6/`), app start under load —
`testing/load-tests/scripts/start-app-load.sh`, results in
`testing/load-tests/results/` (git-ignored).
