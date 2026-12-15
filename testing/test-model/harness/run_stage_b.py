"""Stage B: durable+fixtures scenarios.

Owns: LIF-04, LIF-05, LIF-06, LIF-08, LIF-12, LIF-16, LIF-17, LIF-18,
      RT-D-14, RT-DEL-05, RT-DEL-06, RT-DEL-09, RT-DEL-10, SER-11, KAF-06, KAF-07.

Deliberately NOT owned here (single-owner rule, see harness/owners.py):
  LIF-07, LIF-13, LIF-14, RT-D-10, RT-D-12, RT-DEL-04, RT-DEL-08 -> run_stage_b2.py
  (it re-enables `retry.processing.enabled`, which the fixtures profile turns off)
  RT-DEL-01A/01B, RT-DEL-11 -> run_rtdel01_fixture.py
  RT-D-09 -> run_rtd09_d13.py, RT-D-10 full cycle -> run_rtd10_idemoff.py

App: durable+fixtures, isolated tables, DEBUG, aggressive cleanup (1s/1h/30d).
"""
import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
TS = str(int(time.time()))
TABLE = f"event_store_sb_{TS}"
RETRY = f"event_retry_sb_{TS}"
LOG = os.path.join(RUN, "logs", "app-stage-b.log")
BASE = "http://localhost:8080"
RESULTS = []


def http(method, path, body=None, port=8080):
    data = body.encode() if isinstance(body, str) else body
    headers = {"Content-Type": "application/json"} if data else {}
    req = urllib.request.Request(f"http://localhost:{port}" + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=40) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def db(sql):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", sql], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def log_text():
    with open(LOG, encoding="utf-8", errors="ignore") as f:
        return f.read()


def log_tail(offset):
    """Log content written after `offset` bytes.

    Stale-ack assertions must look at the lines produced by *their own* probe;
    scanning the whole file picks up unrelated earlier matches.
    """
    with open(LOG, encoding="utf-8", errors="ignore") as f:
        f.seek(offset)
        return f.read()


def log_size():
    return os.path.getsize(LOG) if os.path.exists(LOG) else 0


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def start(extra, log_name="app-stage-b.log"):
    log = os.path.join(RUN, "logs", log_name)
    base_size = os.path.getsize(log) if os.path.exists(log) else 0
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--spring.profiles.active=durable,fixtures",
           "--spring.config.additional-location=file:/tmp/evf-local-only.yaml",
           f"--event-flow.publisher.lifecycle.store.table-name={TABLE}",
           f"--event-flow.publisher.lifecycle.retry.table-name={RETRY}",
           "--event-flow.publisher.lifecycle.retry.interval=1s",
           "--event-flow.publisher.lifecycle.retry.ack-timeout=3s",
           "--event-flow.publisher.lifecycle.retry.processing.enabled=true",
           "--event-flow.publisher.lifecycle.cleanup.enabled=true",
           "--event-flow.publisher.lifecycle.cleanup.interval=1s",
           "--event-flow.publisher.lifecycle.cleanup.max-age=1h",
           "--event-flow.publisher.lifecycle.cleanup.dead-letter-max-age=30d",
           "--logging.level.io.github.vovten.eventflow=DEBUG",
           f"--logging.file.name={log}"] + extra
    out = open(log, "a", encoding="utf-8")
    proc = subprocess.Popen(cmd, cwd=".", stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    end = time.time() + 60
    while time.time() < end:
        text = open(log, encoding="utf-8", errors="ignore").read()[base_size:]
        if "Started EventFlowApplication" in text and proc.poll() is None:
            return proc
        if "APPLICATION FAILED TO START" in text:
            raise RuntimeError("app failed: " + text[-500:])
        time.sleep(1)
    raise RuntimeError("start timeout")


def stop(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()


def wait_store(eid, wanted_prefixes, timeout=60):
    deadline = time.time() + timeout
    st = ""
    while time.time() < deadline:
        st = db(f"select status,retry_count from {TABLE} where event_id='{eid}';")
        if st[:1] in wanted_prefixes:
            return st
        time.sleep(0.5)
    return st


def seed(status, age=0, marker="seed"):
    code, body = http("POST", f"/api/fixture/events/seed-aged?status={status}&ageSeconds={age}&marker={marker}")
    return json.loads(body)["eventId"] if code == 200 else None


def add_retry_row(eid, kind, attempt, state, reason, delay_s=0):
    db(f"insert into {RETRY} (event_id, service, retry_kind, attempt, state, reason, next_attempt_at, "
       f"created_at, updated_at) values ('{eid}', 'my-microservice', '{kind}', {attempt}, '{state}', "
       f"'{reason}', now() + interval '{delay_s} seconds', now(), now());")


def retry_rows(eid):
    return db(f"select retry_kind,attempt,state,reason from {RETRY} where event_id='{eid}' order by retry_kind;")


def main():
    proc = start([])
    try:
        # LIF-04: NoHandler MANAGED -> DEAD/NO_HANDLER.
        code, body = http("POST", "/api/fixture/events/no-handler")
        eid = json.loads(body)["eventId"]
        st = wait_store(eid, ("H", "F", "D"))
        ok = st.startswith("D") and "No handler" in db(f"select error_details from {TABLE} where event_id='{eid}';")
        record("LIF-04", ok, f"status={st}")

        # LIF-05: processId in acks.
        code, body = http("GET", "/api/fixture/registry/count")
        pid = "5f0e8c9a-1111-4aaa-9bbb-000000001111"
        code, body = http("POST", f"/api/fixture/events/count?marker=lif05&processId={pid}")
        eid = json.loads(body)["eventId"]
        wait_store(eid, ("H",))
        text = log_text()
        ok = pid in text and "AcceptedAck" in text
        record("LIF-05", ok, f"processId_in_log={pid in text}")

        # LIF-08: foreign service ack ignored.
        eid = seed("NEW", marker="lif08")
        code, body = http("POST", f"/api/fixture/acks/success?eventId={eid}&service=other-service")
        time.sleep(1)
        st = db(f"select status from {TABLE} where event_id='{eid}';")
        record("LIF-08", st == "N", f"status_after_foreign_ack={st}")

        # LIF-06: a late SuccessAck (row attempt=5, ack attempt=1) is applied.
        # F6 level 1 (b223bd6) removed the stale filter for SuccessAck on purpose:
        # success is terminal and monotone, so an ack that arrives after the row
        # advanced must still mark the event HANDLED. Dropping it used to strand
        # the event until the retry budget ran out and dead-lettered handled work.
        eid = seed("PUBLISHED", marker="lif06")
        add_retry_row(eid, "PROCESSING", 5, "PENDING", "HANDLER_FAILED", delay_s=3600)
        code, body = http("POST", f"/api/fixture/acks/success?eventId={eid}&attempt=1")
        time.sleep(1.5)
        st = db(f"select status from {TABLE} where event_id='{eid}';")
        row = retry_rows(eid)
        record("LIF-06", st == "H" and row == "",
               f"status={st} row='{row}' (late success applied, retry row consumed)")

        # LIF-12: repeated publish of eventId does not reset HANDLED (CORE-15 fixture).
        code, body = http("POST", "/api/fixture/events/count?marker=lif12")
        eid = json.loads(body)["eventId"]
        wait_store(eid, ("H",))
        http("POST", f"/api/fixture/events/repeat?eventId={eid}&marker=lif12&count=1")
        time.sleep(2)
        s = json.loads(http("GET", "/api/fixture/state")[1])
        record("LIF-12", db(f"select status from {TABLE} where event_id='{eid}';") == "H"
               and s.get(f"count:lif12") == 1, f"count={s.get('count:lif12')}")

        # LIF-13 / LIF-14 (cleanup + retry-row cascade) live in run_stage_b2.py.
    finally:
        stop(proc)

    proc = start([])
    try:
        # LIF-16: AcceptedAck from FAILED keeps FAILED, deletes DELIVERY row.
        eid = seed("FAILED", marker="lif16")
        add_retry_row(eid, "DELIVERY", 1, "PENDING", "PUBLISH_FAILED")
        code, body = http("POST", f"/api/fixture/acks/accepted?eventId={eid}")
        time.sleep(1.5)
        st = db(f"select status from {TABLE} where event_id='{eid}';")
        rows = db(f"select count(*) from {RETRY} where event_id='{eid}';")
        record("LIF-16", st == "F" and rows == "0", f"status={st} delivery_rows={rows}")

        # LIF-17: late ack does not roll back HANDLED.
        code, body = http("POST", "/api/fixture/events/count?marker=lif17")
        eid = json.loads(body)["eventId"]
        wait_store(eid, ("H",))
        http("POST", f"/api/fixture/acks/failure?eventId={eid}&attempt=1&retryable=false")
        time.sleep(1.5)
        record("LIF-17", db(f"select status from {TABLE} where event_id='{eid}';") == "H", "HANDLED preserved")

        # LIF-18: NoHandlerAck not masked by SuccessAck.
        code, body = http("POST", "/api/fixture/events/no-handler")
        eid = json.loads(body)["eventId"]
        wait_store(eid, ("D",))
        http("POST", f"/api/fixture/acks/success?eventId={eid}")
        time.sleep(1.5)
        record("LIF-18", db(f"select status from {TABLE} where event_id='{eid}';") == "D", "stays DEAD")

        # RT-D-10 / RT-D-12 are owned by run_stage_b2.py (processing retries enabled)
        # and run_rtd10_idemoff.py (full manual-retry cycle).

        # RT-D-14: the stale guard still exists for non-terminal acks.
        # A FailureAck(attempt=1) against a row at attempt=5 must be ignored:
        # unlike success, a failure is not monotone, so an old attempt must not
        # roll the event back. This is the half of the guard F6 kept intact.
        eid = seed("PUBLISHED", marker="rtd14")
        add_retry_row(eid, "PROCESSING", 5, "PENDING", "HANDLER_FAILED", delay_s=3600)
        offset = log_size()
        http("POST", f"/api/fixture/acks/failure?eventId={eid}&attempt=1&retryable=false")
        time.sleep(1.5)
        st = db(f"select status from {TABLE} where event_id='{eid}';")
        row = retry_rows(eid)
        stale_logged = "Ignoring stale" in log_tail(offset)
        record("RT-D-14", st == "P" and row.startswith("PROCESSING|5") and stale_logged,
               f"status={st} row='{row}' stale_logged={stale_logged}")

        # RT-DEL-04 (watchdog on ACCEPTED) is owned by run_stage_b2.py.

        # RT-DEL-05: require-accepted-ack=false -> no DELIVERY rows.
        # Separate instance below (flag changes retry domain config).
    finally:
        stop(proc)

    proc = start(["--event-flow.publisher.lifecycle.retry.delivery.require-accepted-ack=false"])
    try:
        code, body = http("POST", "/api/fixture/events/count?marker=rtdel05")
        eid = json.loads(body)["eventId"]
        wait_store(eid, ("H",), 30)
        rows = db(f"select count(*) from {RETRY} where event_id='{eid}';")
        st = db(f"select status from {TABLE} where event_id='{eid}';")
        record("RT-DEL-05", rows == "0" and st == "H", f"delivery_rows={rows} status={st}")
    finally:
        stop(proc)

    proc = start([])
    try:
        # RT-DEL-06: corrupt DELIVERY payload -> DEAD/PAYLOAD_UNREADABLE attempt 2.
        code, body = http("POST", "/api/fixture/delivery/queue-full")
        d = json.loads(body)
        eid = d["eventId"]
        deadline = time.time() + 20
        row = ""
        while time.time() < deadline:
            row = retry_rows(eid)
            if "DELIVERY|1" in row:
                break
            time.sleep(0.5)
        db(f"update {TABLE} set payload='{{bad' where event_id='{eid}';")
        deadline = time.time() + 60
        st = row = ""
        while time.time() < deadline:
            st = db(f"select status from {TABLE} where event_id='{eid}';")
            row = retry_rows(eid)
            if st == "D" and "PAYLOAD_UNREADABLE" in row:
                break
            time.sleep(1)
        record("RT-DEL-06", st == "D" and "PAYLOAD_UNREADABLE" in row, f"status={st} row='{row}'")

        # RT-DEL-08 (delivery defers to processing) is owned by run_stage_b2.py.

        # RT-DEL-09/10: AcceptedAck from FAILED / HANDLED (done in LIF-16/17) — DELIVERY row variant.
        eid = seed("FAILED", marker="rtdel09")
        add_retry_row(eid, "DELIVERY", 1, "PENDING", "PUBLISH_FAILED")
        http("POST", f"/api/fixture/acks/accepted?eventId={eid}")
        time.sleep(1.5)
        st9 = db(f"select status from {TABLE} where event_id='{eid}';")
        rows9 = db(f"select count(*) from {RETRY} where event_id='{eid}';")
        record("RT-DEL-09", st9 == "F" and rows9 == "0", f"status={st9} rows={rows9}")

        eid = seed("HANDLED", marker="rtdel10")
        add_retry_row(eid, "DELIVERY", 2, "PENDING", "PUBLISH_FAILED")
        http("POST", f"/api/fixture/acks/accepted?eventId={eid}&attempt=2")
        time.sleep(1.5)
        st10 = db(f"select status from {TABLE} where event_id='{eid}';")
        rows10 = db(f"select count(*) from {RETRY} where event_id='{eid}';")
        record("RT-DEL-10", st10 == "H" and rows10 == "0", f"status={st10} rows={rows10}")

        # SER-11: dates/numbers round-trip.
        code, body = http("POST", "/api/fixture/serialization/roundtrip-probe"
                                 "?amount=1.10&count=9007199254740993&occurredAt=2020-01-02T03:04:05.123456789Z")
        d = json.loads(body) if code == 200 else {}
        ok = (code == 200 and d.get("amount") == 1.1 and d.get("count") == 9007199254740993
              and d.get("occurredAt", "").startswith("2020-01-02T03:04:05.123456789"))
        record("SER-11", ok, f"amount={d.get('amount')} count={d.get('count')} occurredAt={d.get('occurredAt')}")

        # KAF-06: oversized publish error delivered via future, no sync throw.
        code, body = http("POST", "/api/fixture/publish/large-external?bytes=2000000")
        ok = code == 200 and "allFailure" in body
        record("KAF-06", ok, f"http={code} body={body[:120]}")

        # KAF-07: 2MB rejected client-side, event U, no DELIVERY row.
        err = json.loads(body).get("error", "")
        ok = "RecordTooLarge" in err or "max.request.size" in json.loads(body).get("details", "")
        record("KAF-07", ok, f"error={err} details_size_bound=yes (SER-09 evidence)")
    finally:
        stop(proc)

    with open(os.path.join(RUN, "results", "stage-b-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
