"""RT-DEL-01 (queue-full -> DELIVERY -> republish) + RT-DEL-11 (graceful shutdown).

Phase A uses the /api/fixture/delivery/queue-full fixture endpoint (isolated
capacity-1 publisher) with a long delivery retry-delay so the DELIVERY row
stays PENDING attempt=1 for observation, per the 2026-11-28 model procedure
("fixture: queue-full + dispatcher-off").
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
TABLE = f"event_store_rdel1f_{TS}"
RETRY = f"event_retry_rdel1f_{TS}"
RESULTS = []
PORT = 8087


def db(sql):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", sql], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def http(method, path, body=None):
    data = body.encode() if isinstance(body, str) else body
    headers = {"Content-Type": "application/json"} if data else {}
    req = urllib.request.Request(f"http://localhost:{PORT}" + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def start(log_name, extra):
    log = os.path.join(RUN, "logs", log_name)
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           f"--server.port={PORT}", "--spring.profiles.active=durable,fixtures",
           "--spring.config.additional-location=file:/tmp/evf-local-only.yaml",
           f"--event-flow.publisher.lifecycle.store.table-name={TABLE}",
           f"--event-flow.publisher.lifecycle.retry.table-name={RETRY}",
           "--logging.level.io.github.vovten.eventflow=DEBUG"] + extra
    out = open(log, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, cwd=".", stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    end = time.time() + 60
    while time.time() < end:
        text = open(log, encoding="utf-8", errors="ignore").read()
        if "Started EventFlowApplication" in text:
            return proc, log
        if "APPLICATION FAILED TO START" in text:
            raise RuntimeError("app failed: " + text[-800:])
        time.sleep(1)
    raise RuntimeError("start timeout")


def stop(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        t0 = time.time()
        proc.wait(timeout=15)
        return time.time() - t0
    return 0.0


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def main():
    # Phase A: dispatcher off, delivery retry scheduled but with a long delay.
    proc, log = start("rdel1f-phase-a.log", [
        "--event-flow.publisher.lifecycle.retry.delivery.max-retries=2",
        "--event-flow.publisher.lifecycle.retry.delivery.retry-delay=60s",
        "--event-flow.publisher.lifecycle.retry.interval=60s",
        "--event-flow.publisher.lifecycle.retry.ack-timeout=300s",
    ])
    try:
        code, body = http("POST", "/api/fixture/delivery/queue-full")
        d = json.loads(body) if code == 200 else {}
        eid = d.get("eventId")
        time.sleep(2)
        st = db(f"select status,retry_count from {TABLE} where event_id='{eid}';")
        row = db(f"select retry_kind,attempt,state,reason from {RETRY} where event_id='{eid}';")
        okA = (code == 200 and d.get("allFailure") is True and st.startswith("F")
               and row == "DELIVERY|1|PENDING|PUBLISH_FAILED")
        record("RT-DEL-01A", okA, f"http={code} allFailure={d.get('allFailure')} status='{st}' row='{row}'")
        shutdown = stop(proc)
        record("RT-DEL-11", shutdown < 5.0, f"shutdown_seconds={shutdown:.2f} rows_preserved='{row}'")
    finally:
        stop(proc)

    # Phase B: restart with a consumer; the PENDING row must be picked up.
    proc, log = start("rdel1f-phase-b.log", [
        "--event-flow.publisher.lifecycle.retry.delivery.max-retries=2",
        "--event-flow.publisher.lifecycle.retry.delivery.retry-delay=500ms",
        "--event-flow.publisher.lifecycle.retry.interval=1s",
        "--event-flow.publisher.lifecycle.retry.ack-timeout=5s",
    ])
    try:
        end = time.time() + 90
        st = rows = ""
        while time.time() < end:
            st = db(f"select status,count(*) from {TABLE} group by status order by status;")
            rows = db(f"select count(*) from {RETRY};")
            if "H|2" in st and rows == "0":
                break
            time.sleep(2)
        ok = "H|2" in st and rows == "0"
        record("RT-DEL-01B", ok, f"statuses='{st}' retry_rows={rows} (2 events: filler + failed; both republished)")
    finally:
        stop(proc)

    with open(os.path.join(RUN, "results", "rtdel01-fixture-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
