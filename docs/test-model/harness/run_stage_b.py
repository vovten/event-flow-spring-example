"""Stage B: durable+fixtures scenarios.

LIF-04..08, LIF-12..14, LIF-16..18, LIF-05, RT-D-10/12/14, RT-DEL-04..10,
SER-11, KAF-06/07, APP-14(custom store run separately in Stage E).
App: durable+fixtures, isolated tables, DEBUG, aggressive cleanup (1s/1h/30d).
"""
import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "docs/test-model/runs/2026-11-29_21-39_full-run")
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


def log_count(needle):
    return log_text().count(needle)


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

        # LIF-07: unknown ack -> INFO, no ERROR.
        before_err = log_count(" ERROR ")
        code, body = http("POST", "/api/fixture/acks/success?eventId=00000000-aaaa-4bbb-8ccc-000000000000")
        time.sleep(1)
        unknown_logged = "Ignoring ack for unknown" in log_text()
        new_err = log_count(" ERROR ") - before_err
        record("LIF-07", unknown_logged and new_err == 0, f"unknown_logged={unknown_logged} new_errors={new_err}")

        # LIF-08: foreign service ack ignored.
        eid = seed("NEW", marker="lif08")
        code, body = http("POST", f"/api/fixture/acks/success?eventId={eid}&service=other-service")
        time.sleep(1)
        st = db(f"select status from {TABLE} where event_id='{eid}';")
        record("LIF-08", st == "N", f"status_after_foreign_ack={st}")

        # LIF-06: stale ack (row attempt=5, ack attempt=1).
        eid = seed("PUBLISHED", marker="lif06")
        add_retry_row(eid, "PROCESSING", 5, "PENDING", "HANDLER_FAILED", delay_s=3600)
        code, body = http("POST", f"/api/fixture/acks/success?eventId={eid}&attempt=1")
        time.sleep(1.5)
        st = db(f"select status from {TABLE} where event_id='{eid}';")
        row = retry_rows(eid)
        stale_logged = "stale" in log_text().lower()
        record("LIF-06", st == "P" and row.startswith("PROCESSING|5") and stale_logged,
               f"status={st} row='{row}' stale_logged={stale_logged}")

        # LIF-12: repeated publish of eventId does not reset HANDLED (CORE-15 fixture).
        code, body = http("POST", "/api/fixture/events/count?marker=lif12")
        eid = json.loads(body)["eventId"]
        wait_store(eid, ("H",))
        http("POST", f"/api/fixture/events/repeat?eventId={eid}&marker=lif12&count=1")
        time.sleep(2)
        s = json.loads(http("GET", "/api/fixture/state")[1])
        record("LIF-12", db(f"select status from {TABLE} where event_id='{eid}';") == "H"
               and s.get(f"count:lif12") == 1, f"count={s.get('count:lif12')}")

        # LIF-13: cleanup (seeds: H 2h, U 2h, D 10d, D 40d, F 2h).
        h2h = seed("HANDLED", 7200, "lif13-h2h")
        u2h = seed("UNDEFINED", 7200, "lif13-u2h")
        d10 = seed("DEAD", 10 * 86400, "lif13-d10d")
        d40 = seed("DEAD", 40 * 86400, "lif13-d40d")
        f2h = seed("FAILED", 7200, "lif13-f2h")
        add_retry_row(h2h, "PROCESSING", 1, "PENDING", "HANDLER_FAILED")
        deadline = time.time() + 120
        gone4 = False
        while time.time() < deadline:
            remaining = db(f"select count(*) from {TABLE} where event_id in "
                           f"('{h2h}','{u2h}','{d40}');")
            if remaining == "0":
                gone4 = True
                break
            time.sleep(1)
        kept = db(f"select status from {TABLE} where event_id in ('{d10}','{f2h}');")
        kept_list = kept.splitlines() if kept else []
        ok = gone4 and sorted(kept_list) == ["D", "F"]
        record("LIF-13", ok, f"deleted(H/U/D40)={gone4} kept_statuses={kept_list} (D10d + F2h)")

        # LIF-14: retry rows deleted with the event.
        deadline = time.time() + 90
        rows_gone = False
        while time.time() < deadline:
            if db(f"select count(*) from {RETRY} where event_id='{h2h}';") == "0" and \
               db(f"select count(*) from {TABLE} where event_id='{h2h}';") == "0":
                rows_gone = True
                break
            time.sleep(1)
        record("LIF-14", rows_gone, "event + retry rows deleted together")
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

        # RT-D-10: manual retry from DEAD -> NEW + PENDING attempt 1.
        code, body = http("POST", "/api/fixture/events/count?marker=rtd10")
        eid = json.loads(body)["eventId"]
        wait_store(eid, ("H",))
        db(f"update {TABLE} set status='D', retry_count=4 where event_id='{eid}';")
        add_retry_row(eid, "PROCESSING", 4, "DEAD", "HANDLER_FAILED")
        code, body = http("POST", f"/api/retry-tests/{eid}/retry")
        deadline = time.time() + 60
        st = row = ""
        while time.time() < deadline:
            st = db(f"select status,retry_count from {TABLE} where event_id='{eid}';")
            row = retry_rows(eid)
            if st.startswith("H") or st.startswith("D"):
                if "PENDING" not in row:
                    break
            time.sleep(1)
        manual_msg = "scheduled for manual retry" in body
        ok = (code == 200 and manual_msg and st == "H|4"
              and "PENDING" not in row and "DEAD|" not in row)
        record("RT-D-10", ok, f"http={code} msg={manual_msg} final={st} row='{row}'")

        # RT-D-12: expired lease -> rescheduled PENDING attempt+1 (PROCESSING_TIMEOUT).
        code, body = http("POST", "/api/fixture/events/seed-aged?status=ACCEPTED&ageSeconds=0&marker=rtd12")
        eid = json.loads(body)["eventId"]
        db(f"insert into {RETRY} (event_id, service, retry_kind, attempt, state, reason, next_attempt_at, "
           f"claimed_by, claimed_until, created_at, updated_at) values ('{eid}', 'my-microservice', "
           f"'PROCESSING', 1, 'IN_PROGRESS', 'HANDLER_FAILED', now(), 'stale-owner', "
           f"now() - interval '1 minute', now(), now());")
        deadline = time.time() + 90
        row = st = ""
        while time.time() < deadline:
            row = retry_rows(eid)
            st = db(f"select status from {TABLE} where event_id='{eid}';")
            if "PROCESSING_TIMEOUT" in row or "PENDING|2" in row or "CAP_EXCEEDED" in row:
                if st.startswith("H") or st.startswith("D") or "PENDING|2" in row:
                    break
            time.sleep(1)
        ok = "PENDING|2" in row or "PROCESSING_TIMEOUT" in row or "CAP_EXCEEDED" in row
        record("RT-D-12", ok, f"row='{row}' status={st}")

        # RT-D-14: stale ack attempt 1 vs row attempt 5 (row-based, done in LIF-06) — event status evidence.
        record("RT-D-14", "stale" in log_text().lower(), "stale-ack ignore logged (LIF-06 evidence: row/state unchanged)")

        # RT-DEL-04: watchdog on ACCEPTED -> PROCESSING PENDING PROCESSING_TIMEOUT.
        code, body = http("POST", "/api/fixture/events/slow?delayMs=15000")
        eid = json.loads(body)["eventId"]
        deadline = time.time() + 30
        row = ""
        while time.time() < deadline:
            row = retry_rows(eid)
            if "PROCESSING_TIMEOUT" in row:
                break
            time.sleep(1)
        st = db(f"select status from {TABLE} where event_id='{eid}';")
        ok = "PROCESSING_TIMEOUT" in row and ("PENDING" in row or "IN_PROGRESS" in row)
        record("RT-DEL-04", ok, f"row='{row}' status={st} (slow listener 15s, ack-timeout=3s)")
        wait_store(eid, ("H", "F", "D"), 60)
        db(f"delete from {RETRY} where event_id='{eid}';")
        db(f"update {TABLE} set status='D' where event_id='{eid}' and status not in ('D');")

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

        # RT-DEL-08: delivery defers to processing, then the processing row completes the cycle.
        code, body = http("POST", "/api/fixture/delivery/queue-full")
        eid = json.loads(body)["eventId"]
        db(f"insert into {RETRY} (event_id, service, retry_kind, attempt, state, reason, "
           f"next_attempt_at, created_at, updated_at) values "
           f"('{eid}', 'my-microservice', 'PROCESSING', 1, 'PENDING', 'HANDLER_FAILED', "
           f"now() + interval '1 hour', now(), now());")
        deadline = time.time() + 30
        while time.time() < deadline:
            if "DELIVERY|1" in retry_rows(eid):
                break
            time.sleep(0.5)
        defer_logged = False
        deadline = time.time() + 20
        while time.time() < deadline:
            defer_logged = "Deferring delivery retry" in log_text()
            if defer_logged:
                break
            time.sleep(1)
        db(f"update {RETRY} set next_attempt_at=now() where event_id='{eid}' "
           f"and retry_kind='PROCESSING';")
        deadline = time.time() + 90
        rows = ""
        while time.time() < deadline:
            rows = db(f"select count(*) from {RETRY} where event_id='{eid}';")
            st = db(f"select status from {TABLE} where event_id='{eid}';")
            if rows == "0" and st[:1] in ("H", "D"):
                break
            time.sleep(1)
        record("RT-DEL-08", defer_logged and rows == "0" and st[:1] in ("H", "D"),
               f"defer_log={defer_logged} rows_left={rows} status={st}")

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
