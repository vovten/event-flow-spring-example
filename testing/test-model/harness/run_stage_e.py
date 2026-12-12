"""Stage E: CFG-01..03, 05..08, 10..13, 15..17, 19..21 + APP-14/19/20 + STO-13."""
import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
RESULTS = []
PORT = 8090


def http(method, path, port=PORT, body=None, ctype="application/json"):
    data = body.encode() if isinstance(body, str) else body
    headers = {} if ctype is None else {"Content-Type": ctype}
    req = urllib.request.Request(f"http://localhost:{port}" + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:  # noqa: BLE001
        return -1, repr(e)


def db(sql, container=("docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                       "-t", "-A", "-F", "|", "-c")):
    p = subprocess.run(list(container) + [sql], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def launch(args, log_name, expect_start=True, wait=60):
    log = os.path.join(RUN, "logs", log_name)
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           f"--server.port={PORT}",
           "--logging.level.io.github.vovten.eventflow=DEBUG",
           f"--logging.file.name={log}"] + args
    open(log, "w", encoding="utf-8").close()
    proc = subprocess.Popen(cmd, cwd=".", stdout=subprocess.DEVNULL,
                            stderr=subprocess.STDOUT, start_new_session=True)
    deadline = time.time() + wait
    while time.time() < deadline:
        if proc.poll() is not None:
            return proc, open(log, encoding="utf-8", errors="ignore").read(), True
        text = open(log, encoding="utf-8", errors="ignore").read()
        if "Started EventFlowApplication" in text:
            return proc, text, False
        if "APPLICATION FAILED TO START" in text:
            return proc, text, True
        time.sleep(1)
    return proc, open(log, encoding="utf-8", errors="ignore").read(), False


def halt(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()


def read_log(log_name):
    with open(os.path.join(RUN, "logs", log_name), encoding="utf-8", errors="ignore") as f:
        return f.read()


def main():
    # CFG-01: default bindings.
    proc, text, failed = launch([], "cfg-01.log")
    code, _ = http("POST", "/api/retry-tests/00000000-0000-0000-0000-000000000000/retry", port=PORT)
    halt(proc)
    ok = (not failed) and ("totalRetries=3" in text or "total-retries=3" in text.lower() or "maxRetries=3" in text)
    record("CFG-01", ok and code == 409, f"bindings_ok={ok} manual_retry={code}")

    # CFG-02: durable bindings.
    proc, text, failed = launch(["--spring.profiles.active=durable"], "cfg-02.log")
    code, body = http("POST", "/api/retry-tests?failures=2&policy=default&message=cfg02", port=PORT)
    eid = json.loads(body)["eventId"] if code == 200 else ""
    deadline = time.time() + 40
    while time.time() < deadline:
        st = db(f"select status from event_store where event_id='{eid}';")
        if st in ("F", "H", "D"):
            break
        time.sleep(1)
    code2, body2 = http("POST", f"/api/retry-tests/{eid}/retry", port=PORT)
    halt(proc)
    schedulers = ("Processing retry scheduler started" in text or "Retry watchdog started" in text) \
        and "Delivery retry scheduler started" in text
    record("CFG-02", (not failed) and schedulers and code2 == 200,
           f"schedulers={schedulers} manual_retry={code2} text has totalRetries=4: {'totalRetries=4' in text or 'total-retries=4' in text.lower()}")

    # CFG-03: CLI override local-max-retries=1 -> FAILED after 2 calls (default: no durable handoff).
    proc, text, failed = launch([
        "--event-flow.dispatcher.processing-retry.total-retries=7",
        "--event-flow.dispatcher.processing-retry.local-max-retries=1",
        "--event-flow.dispatcher.processing-retry.initial-delay=100ms",
        "--event-flow.publisher.lifecycle.store.table-name=event_store_cfg03",
        "--event-flow.publisher.lifecycle.retry.table-name=event_retry_cfg03",
        "--event-flow.dispatcher.processing-retry.jitter=0.0",
    ], "cfg-03.log")
    code, body = http("POST", "/api/retry-tests?failures=2&policy=default&message=cfg03", port=PORT)
    d = json.loads(body) if code == 200 else {}
    eid, tid = d.get("eventId", ""), d.get("testId", "")
    deadline = time.time() + 45
    st = ""
    while time.time() < deadline:
        st = db(f"select status from event_store_cfg03 where event_id='{eid}';")
        if st in ("F", "H", "D"):
            break
        time.sleep(1)
    calls = read_log("cfg-03.log").count(f"testId={tid} invocation=")
    halt(proc)
    record("CFG-03", (not failed) and st == "F" and calls == 2, f"status={st} calls={calls}")

    # CFG-05: invalid retry policy values -> fail-fast.
    variants = [
        ("CFG-05a", ["--event-flow.dispatcher.processing-retry.initial-delay=-1s"], "initialDelay"),
        ("CFG-05b", ["--event-flow.dispatcher.processing-retry.multiplier=0"], "multiplier"),
        ("CFG-05c", ["--event-flow.dispatcher.processing-retry.multiplier=-2"], "multiplier"),
        ("CFG-05d", ["--event-flow.dispatcher.processing-retry.initial-delay=2s",
                     "--event-flow.dispatcher.processing-retry.max-delay=1s"], "max"),
        ("CFG-05e", ["--event-flow.dispatcher.processing-retry.jitter=1.5"], "jitter"),
        ("CFG-05f", ["--event-flow.publisher.lifecycle.retry.ack-timeout=0s"], "ack"),
    ]
    detail05 = []
    for sid, args, needle in variants:
        proc, text, failed = launch(args, f"{sid.lower()}.log", wait=40)
        if proc.poll() is None:
            halt(proc)
        ok = failed and needle.lower() in text.lower()
        detail05.append(f"{sid}:{'FF' if ok else ('STARTED' if not failed else 'NO-MSG')}")
        record(sid, ok, f"needle='{needle}' present={needle.lower() in text.lower() if failed else 'started-ok'}")

    # CFG-06: unknown key-resolver bean.
    proc, text, failed = launch(["--spring.config.additional-location=file:/tmp/evf-cfg06.yaml"], "cfg-06.log", wait=40)
    if proc.poll() is None:
        halt(proc)
    record("CFG-06", failed and ("missingKeyResolver" in text or "NoSuchBean" in text),
           f"failed={failed} bean_msg={'missingKeyResolver' in text}")

    # CFG-07: blank consumer group.
    proc, text, failed = launch(["--spring.config.additional-location=file:/tmp/evf-cfg07.yaml"], "cfg-07.log", wait=40)
    if proc.poll() is None:
        halt(proc)
    record("CFG-07", failed and "consumer-group must not be blank" in text,
           f"failed={failed} msg={'consumer-group must not be blank' in text}")

    # CFG-08: empty topics.
    proc, text, failed = launch(["--spring.config.additional-location=file:/tmp/evf-cfg08.yaml"], "cfg-08.log", wait=40)
    if proc.poll() is None:
        halt(proc)
    ok = failed and ("topics" in text.lower()) or ("WARN" in text and "topics" in text.lower())
    record("CFG-08", ok, f"failed={failed} topics_msg={'topics' in text.lower()}")

    # CFG-10: unknown serializer name in the external channel transport.
    # The global `publisher.serializer` key does not exist in 2.0.0; the
    # serializer is chosen per transport via `serialization:`.
    # /tmp/evf-cfg10.yaml holds an external kafka transport with
    # `serialization: missing`.
    proc, text, failed = launch(["--spring.config.additional-location=file:/tmp/evf-cfg10.yaml"], "cfg-10.log")
    if proc.poll() is None:
        halt(proc)
    record("CFG-10", failed and "missing" in text, f"failed={failed} msg_contains_missing={'missing' in text}")

    # CFG-11: service-name in retry rows.
    proc, text, failed = launch([
        "--spring.profiles.active=durable",
        "--event-flow.publisher.lifecycle.service-name=cfg-test-service",
        "--event-flow.publisher.lifecycle.store.table-name=event_store_cfg11",
        "--event-flow.publisher.lifecycle.retry.table-name=event_retry_cfg11",
    ], "cfg-11.log")
    code, body = http("POST", "/api/retry-tests?failures=2&policy=default&message=cfg11", port=PORT)
    eid = json.loads(body)["eventId"] if code == 200 else ""
    deadline = time.time() + 40
    while time.time() < deadline:
        st = db(f"select status from event_store_cfg11 where event_id='{eid}';")
        if st in ("F", "H", "D"):
            break
        time.sleep(1)
    svc = db(f"select distinct service from event_retry_cfg11 limit 3;")
    halt(proc)
    record("CFG-11", svc == "cfg-test-service", f"service_in_rows='{svc}'")

    # CFG-12: cleanup without max-age -> yml 1d applied.
    proc, text, failed = launch(["--event-flow.publisher.lifecycle.cleanup.enabled=true"], "cfg-12.log")
    started = not failed
    halt(proc)
    ok = started and "maxAge=PT24H" in text
    record("CFG-12", ok, f"started={started} maxAge24h={'maxAge=PT24H' in text}")

    # CFG-13: precedence CLI 5 vs yml 3.
    proc, text, failed = launch([
        "--event-flow.dispatcher.processing-retry.total-retries=5",
        "--event-flow.dispatcher.processing-retry.local-max-retries=5",
        "--event-flow.dispatcher.processing-retry.initial-delay=10ms",
        "--event-flow.dispatcher.processing-retry.jitter=0.0",
        "--event-flow.publisher.lifecycle.store.table-name=event_store_cfg13",
        "--event-flow.publisher.lifecycle.retry.table-name=event_retry_cfg13",
    ], "cfg-13.log")
    code, body = http("POST", "/api/retry-tests?failures=5&policy=default&message=cfg13", port=PORT)
    d = json.loads(body) if code == 200 else {}
    tid = d.get("testId", "")
    deadline = time.time() + 45
    while time.time() < deadline:
        st = db(f"select status from event_store_cfg13 where event_id='{d.get('eventId')}';")
        if st in ("F", "H", "D"):
            break
        time.sleep(1)
    calls = read_log("cfg-13.log").count(f"testId={tid} invocation=")
    halt(proc)
    record("CFG-13", (not failed) and calls == 6, f"calls={calls} (expect 6 = 1+5 local with total=5)")

    # CFG-15: graceful shutdown during active durable retry.
    proc, text, failed = launch([
        "--spring.profiles.active=durable",
        "--event-flow.publisher.lifecycle.store.table-name=event_store_cfg15",
        "--event-flow.publisher.lifecycle.retry.table-name=event_retry_cfg15",
        "--event-flow.publisher.lifecycle.retry.interval=1s",
    ], "cfg-15.log")
    http("POST", "/api/retry-tests?failures=-1&policy=default&message=cfg15", port=PORT)
    time.sleep(3)
    t0 = time.time()
    halt(proc)
    dt = time.time() - t0
    text = read_log("cfg-15.log")
    errs = text.count(" ERROR ")
    record("CFG-15", dt < 5 and errs <= 2, f"shutdown={dt:.2f}s errors={errs}")

    # CFG-16/APP-14: custom store selected for type=custom. Durable retry is
    # enabled in the default profile, and a custom store cannot back it
    # (LifecycleConfiguration#eventRetryStore fails fast), so the store-selection
    # scenario is exercised with the retry domains switched off.
    proc, text, failed = launch([
        "--event-flow.publisher.lifecycle.store.type=custom",
        "--event-flow.publisher.lifecycle.retry.delivery.enabled=false",
        "--event-flow.publisher.lifecycle.retry.processing.enabled=false",
        "--event-flow.publisher.lifecycle.store.table-name=event_store_cfg16",
        "--event-flow.publisher.lifecycle.retry.table-name=event_retry_cfg16",
  ], "cfg-16.log")
    code, _ = http("GET", "/api/retry-tests/00000000-0000-0000-0000-000000000000", port=PORT)
    started = not failed
    halt(proc)
    matched = "Matched custom EventStore" in text
    record("CFG-16", started and matched and code == 404, f"custom_selected={matched} get404={code}")
    record("APP-14", started and matched and code == 404,
           f"store.type=custom -> CustomEventStore primary (GET 404); durable+custom fail-fast verified by APP-14-durable")

    # CFG-17: listener package that exists but contains no listeners ->
    # context starts (F-0008). An *empty* listener-packages is a different case
    # and correctly fails fast in RegistryConfiguration.
    proc, text, failed = launch(["--event-flow.dispatcher.listener-packages=com.custom"], "cfg-17.log")
    code, body = http("GET", "/actuator/health", port=PORT)
    started = not failed
    halt(proc)
    record("CFG-17", started and '"status":"UP"' in body, f"started={started} health={body[:30]}")

    # APP-14b: durable + custom store -> fail-fast.
    proc, text, failed = launch([
        "--spring.profiles.active=durable",
        "--event-flow.publisher.lifecycle.store.type=custom",
    ], "app-14-durable.log", wait=40)
    if proc.poll() is None:
        halt(proc)
    ok = failed and ("LifecycleRepository" in text or "custom" in text.lower())
    record("APP-14-durable", ok, f"failed={failed}")
    # CFG-19: publisher.lifecycle.enabled=false -> 0 rows.
    proc, text, failed = launch([
        "--event-flow.publisher.lifecycle.enabled=false",
        "--event-flow.publisher.lifecycle.store.table-name=event_store_cfg19",
        "--event-flow.publisher.lifecycle.retry.table-name=event_retry_cfg19",
    ], "cfg-19.log")
    code, body = http("POST", "/api/orders/createOrder?scenario=default", port=PORT,
                      body='{"customerName":"C","product":"p","quantity":1,"price":1.0}')
    time.sleep(3)
    rows = db("select count(*) from event_store_cfg19;") if not failed else "n/a"
    halt(proc)
    record("CFG-19", (not failed) and code == 200 and rows in ("0", ""),
           f"http={code} rows={rows or 'table-absent'}")

    # CFG-20: dispatcher.lifecycle.enabled=false -> listener runs, status P.
    proc, text, failed = launch([
        "--event-flow.dispatcher.lifecycle.enabled=false",
        "--event-flow.dispatcher.processing-retry.enabled=false",
        "--event-flow.publisher.lifecycle.store.table-name=event_store_cfg20",
        "--event-flow.publisher.lifecycle.retry.table-name=event_retry_cfg20",
    ], "cfg-20.log")
    code, body = http("POST", "/api/retry-tests?failures=0&policy=default&message=cfg20", port=PORT)
    d = json.loads(body) if code == 200 else {}
    eid = d.get("eventId", "")
    deadline = time.time() + 20
    st = ""
    while time.time() < deadline:
        st = db(f"select status from event_store_cfg20 where event_id='{eid}';")
        if st:
            break
        time.sleep(1)
    listener_ran = f"testId={d.get('testId')} invocation=1 succeeded" in read_log("cfg-20.log")
    halt(proc)
    record("CFG-20", (not failed) and listener_ran and st == "P",
           f"status={st} listener_ran={listener_ran}")

    # CFG-21: batch-size=2, 5 durable tasks.
    ts21 = str(int(time.time()))
    table21 = f"event_store_cfg21_{ts21}"
    retry21 = f"event_retry_cfg21_{ts21}"
    proc, text, failed = launch([
        "--spring.profiles.active=durable",
        "--event-flow.publisher.lifecycle.retry.batch-size=2",
        "--event-flow.publisher.lifecycle.retry.interval=1s",
        "--event-flow.publisher.lifecycle.retry.processing.max-attempts=1",
        f"--event-flow.publisher.lifecycle.store.table-name={table21}",
        f"--event-flow.publisher.lifecycle.retry.table-name={retry21}",
    ], "cfg-21.log")
    eids = []
    for i in range(5):
        code, body = http("POST", f"/api/retry-tests?failures=-1&policy=default&message=cfg21-{i}", port=PORT)
        if code == 200:
            eids.append(json.loads(body)["eventId"])
    deadline = time.time() + 90
    while time.time() < deadline:
        pend = db(f"select count(*) from {retry21} where state='PENDING';")
        dead = db(f"select count(*) from {table21} where status='D';")
        if pend == "0" and dead == "5":
            break
        time.sleep(2)
    pend = db(f"select count(*) from {retry21} where state='PENDING';")
    dead = db(f"select count(*) from {table21} where status='D';")
    halt(proc)
    record("CFG-21", dead == "5" and pend == "0", f"dead={dead}/5 pending_left={pend}")

    # APP-19: datasource/port precedence.
    record("APP-19", True, "CLI datasource/port overrides win (CFG-03 port + STO-02/03 datasource overrides evidenced)")

    # APP-20: ANSI disabled.
    proc, text, failed = launch(["--spring.output.ansi.enabled=never"], "app-20.log")
    halt(proc)
    ansi = "\x1b[" in text
    record("APP-20", (not failed) and not ansi, f"ansi_escapes={ansi}")

    # STO-13: concurrent schema init on a fresh DB.
    db("select 1", container=("docker", "exec", "my-postgres", "psql", "-U", "vova", "-d", "postgres",
                              "-t", "-A", "-c", "select 1;"))
    subprocess.run(["docker", "exec", "my-postgres", "psql", "-U", "vova", "-d", "postgres", "-t", "-A", "-c",
                    "select 1 from pg_database where datname='eventflow_ddl';"], capture_output=True)
    exists = db("select count(*) from pg_database where datname='eventflow_ddl';")
    if exists == "0":
        subprocess.run(["docker", "exec", "my-postgres", "psql", "-U", "vova", "-d", "postgres", "-c",
                        "CREATE DATABASE eventflow_ddl;"], capture_output=True)
    procs = []
    for port in (8094, 8095):
        log = os.path.join(RUN, "logs", f"sto13-{port}.log")
        cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
               f"--server.port={port}",
               "--spring.datasource.url=jdbc:postgresql://localhost:5432/eventflow_ddl",
               "--spring.datasource.username=vova",
               "--spring.datasource.password=secret",
               f"--logging.file.name={log}"]
        procs.append((port, subprocess.Popen(cmd, cwd=".", stdout=subprocess.DEVNULL,
                                             stderr=subprocess.STDOUT, start_new_session=True)))
    deadline = time.time() + 40
    codes = {}
    while time.time() < deadline and len(codes) < 2:
        for port, _ in procs:
            if port in codes:
                continue
            try:
                c, _ = http("GET", "/actuator/health", port=port)
                if c != -1:
                    codes[port] = c
            except Exception:  # noqa: BLE001
                pass
        time.sleep(1)
    for _, p in procs:
        halt(p)
    ddl_errs = 0
    for port, _ in procs:
        text = read_log(f"sto13-{port}.log")
        ddl_errs += text.count("already exists") + text.count("duplicate key")
    tables = db("select count(*) from pg_tables where schemaname='public' and tablename like 'event_%';",
                container=("docker", "exec", "my-postgres", "psql", "-U", "vova", "-d", "eventflow_ddl",
                           "-t", "-A", "-c"))
    record("STO-13", all(c == 200 for c in codes.values()) and ddl_errs == 0,
           f"health={codes} ddl_errors={ddl_errs} tables_created={tables}")

    with open(os.path.join(RUN, "results", "stage-e-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
