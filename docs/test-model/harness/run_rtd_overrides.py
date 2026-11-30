import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "docs/test-model/runs/2026-11-29_21-39_full-run")
TS = str(int(time.time()))
TABLE = f"event_store_rtd2_{TS}"
RETRY = f"event_retry_rtd2_{TS}"
RESULTS = []
LOG = os.path.join(RUN, "logs", "rtd-overrides.log")


def db(sql):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", sql], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def http(method, path):
    req = urllib.request.Request("http://localhost:8086" + path, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def log_text():
    with open(LOG, encoding="utf-8", errors="ignore") as f:
        return f.read()


def start(args):
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--server.port=8086",
           "--spring.profiles.active=durable",
           "--spring.config.additional-location=file:/tmp/evf-local-only.yaml",
           f"--event-flow.publisher.lifecycle.store.table-name={TABLE}",
           f"--event-flow.publisher.lifecycle.retry.table-name={RETRY}",
           "--logging.level.io.github.vovten.eventflow.dispatcher=DEBUG",
           "--logging.level.io.github.vovten.eventflow.lifecycle=DEBUG"] + args
    out = open(LOG, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, cwd=".", stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    end = time.time() + 60
    while time.time() < end:
        text = log_text()
        if "Started EventFlowApplication" in text:
            return proc
        if "APPLICATION FAILED TO START" in text:
            raise RuntimeError("app failed to start")
        time.sleep(1)
    raise RuntimeError("app start timeout")


def stop(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def start_event(failures=2, policy="default", msg="x"):
    code, body = http("POST", f"/api/retry-tests?failures={failures}&policy={policy}&message={msg}")
    return json.loads(body) if code == 200 else {}


def wait_state(eid, wanted, timeout=90):
    end = time.time() + timeout
    last = ""
    while time.time() < end:
        last = db(f"select status,retry_count from {TABLE} where event_id='{eid}';")
        if last.split("|")[0] in wanted:
            return last
        time.sleep(0.5)
    return last


def row(eid):
    return db("select attempt,state,reason,policy_name from "
              f"{RETRY} where event_id='{eid}' and retry_kind='PROCESSING';")


def calls(tid):
    return log_text().count(f"testId={tid} invocation=")


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def main():
    # RT-D-05
    proc = start([])
    try:
        d = start_event(3, "method", "rtd05")
        st = wait_state(d["eventId"], {"H", "D"})
        n = calls(d["testId"])
        ok = st == "H|1" and n == 4
        record("RT-D-05", ok, f"state={st} calls={n}")
    finally:
        stop(proc)

    # RT-D-06
    proc = start(["--event-flow.dispatcher.lifecycle.retry.no-retry-on[0]=java.lang.IllegalStateException"])
    try:
        d = start_event(2, "default", "rtd06")
        st = wait_state(d["eventId"], {"H", "D"})
        r = row(d["eventId"])
        n = calls(d["testId"])
        ok = st.startswith("D|0") and n == 1 and r.startswith("1|DEAD|HANDLER_FAILED|default")
        record("RT-D-06", ok, f"state={st} calls={n} row='{r}'")
    finally:
        stop(proc)

    # RT-D-07
    proc = start([
        "--event-flow.publisher.lifecycle.retry.processing.max-attempts=2",
        "--event-flow.publisher.lifecycle.retry.interval=1s",
    ])
    try:
        d = start_event(-1, "default", "rtd07")
        st = wait_state(d["eventId"], {"H", "D"})
        r = row(d["eventId"])
        n = calls(d["testId"])
        ok = st.startswith("D|2") and n == 3 and r.startswith("3|DEAD|HANDLER_FAILED|default")
        record("RT-D-07", ok, f"state={st} calls={n} row='{r}'")
    finally:
        stop(proc)

    # RT-D-08
    proc = start([])
    try:
        d = start_event(2, "default", "rtd08")
        st = wait_state(d["eventId"], {"F"})
        r = row(d["eventId"])
        ok = st.startswith("F|0") and r.startswith("1|PENDING|HANDLER_FAILED|default")
        record("RT-D-08", ok, f"failed_state={st} row='{r}'")
        wait_state(d["eventId"], {"H", "D"})
    finally:
        stop(proc)

    # RT-D-11
    proc = start([])
    try:
        d = start_event(2, "default", "rtd11")
        eid = d["eventId"]
        wait_state(eid, {"F"})
        db(f"update {TABLE} set payload='{{bad' where event_id='{eid}';")
        st1 = wait_state(eid, {"D"}, 90)
        code, _ = http("POST", f"/api/retry-tests/{eid}/retry")
        st2 = wait_state(eid, {"D"}, 90)
        r = row(eid)
        ok = code == 200 and st1.startswith("D|") and st2.startswith("D|") and r.startswith("2|DEAD|PAYLOAD_UNREADABLE")
        record("RT-D-11", ok, f"first={st1} retry_http={code} second={st2} row='{r}'")
    finally:
        stop(proc)

    # RT-D-17
    proc = start([])
    try:
        d = start_event(2, "default", "rtd17")
        eid = d["eventId"]
        st = wait_state(eid, {"F"})
        r = row(eid)
        stop(proc)
        proc = start([])
        st2 = wait_state(eid, {"H", "D"}, 120)
        n = calls(d["testId"])
        ok = st.startswith("F|0") and r.startswith("1|PENDING|") and st2.startswith("H|2") and n == 3
        record("RT-D-17", ok, f"before={st} row='{r}' after={st2} calls={n}")
    finally:
        stop(proc)

    with open(os.path.join(RUN, "results", "rtd-overrides-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
