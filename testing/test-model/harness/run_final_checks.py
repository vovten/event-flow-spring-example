"""RT-D-09 (corrupt payload -> DEAD/PAYLOAD_UNREADABLE, auto retry),
RT-D-13 / LIF-15 (manual retry 409 on default, 200 on durable)."""
import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
TS = str(int(time.time()))
RESULTS = []


def http(method, path, port=8080):
    req = urllib.request.Request(f"http://localhost:{port}" + path, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def db(sql):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", sql], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def start(log_name, extra):
    log = os.path.join(RUN, "logs", log_name)
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--logging.level.io.github.vovten.eventflow=DEBUG"] + extra
    out = open(log, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, cwd=".", stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    end = time.time() + 90
    while time.time() < end:
        text = open(log, encoding="utf-8", errors="ignore").read()
        if "Started EventFlowApplication" in text:
            return proc, log
        if "APPLICATION FAILED TO START" in text:
            raise RuntimeError("app failed: " + text[-600:])
        time.sleep(1)
    raise RuntimeError("start timeout")


def stop(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def main():
    # RT-D-09: corrupt payload, durable processing retry -> DEAD/PAYLOAD_UNREADABLE.
    table = f"event_store_rtd09_{TS}"
    retry = f"event_retry_rtd09_{TS}"
    proc, log = start("rtd09.log", [
        "--spring.profiles.active=durable",
        "--event-flow.publisher.lifecycle.retry.interval=1s",
        f"--event-flow.publisher.lifecycle.store.table-name={table}",
        f"--event-flow.publisher.lifecycle.retry.table-name={retry}",
    ])
    try:
        code, body = http("POST", "/api/retry-tests?failures=2&policy=default&message=rtd09")
        d = json.loads(body) if code == 200 else {}
        eid = d.get("eventId", "")
        state = ""
        deadline = time.time() + 30
        while time.time() < deadline:
            state = db(f"select status,retry_count from {table} where event_id='{eid}';")
            if state.startswith("F"):
                break
            time.sleep(0.5)
        db(f"update {table} set payload='{{bad' where event_id='{eid}';")
        final = row = ""
        deadline = time.time() + 60
        while time.time() < deadline:
            final = db(f"select status from {table} where event_id='{eid}';")
            row = db(f"select attempt,state,reason from {retry} where event_id='{eid}' and retry_kind='PROCESSING';")
            if final == "D":
                break
            time.sleep(1)
        ok = state.startswith("F") and final == "D" and "PAYLOAD_UNREADABLE" in row
        record("RT-D-09", ok, f"before='{state}' final='{final}' row='{row}'")
    finally:
        stop(proc)

    # RT-D-13 / LIF-15: manual retry disabled on the default profile -> 409.
    table = f"event_store_d13_{TS}"
    proc, log = start("rtd13.log", [
        f"--event-flow.publisher.lifecycle.store.table-name={table}",
        f"--event-flow.publisher.lifecycle.retry.table-name=event_retry_d13_{TS}",
    ])
    try:
        code, body = http("POST", "/api/retry-tests?failures=-1&policy=default&message=rtd13")
        d = json.loads(body) if code == 200 else {}
        eid = d.get("eventId", "")
        deadline = time.time() + 30
        while time.time() < deadline:
            st = db(f"select status from {table} where event_id='{eid}';")
            if st == "F":
                break
            time.sleep(0.5)
        rcode, rbody = http("POST", f"/api/retry-tests/{eid}/retry")
        record("RT-D-13", rcode == 409, f"http={rcode} body={rbody[:80]}")
        record("LIF-15-default", rcode == 409, f"manual retry on default profile -> {rcode} (durable 200 evidenced by RT-D-11)")
    finally:
        stop(proc)

    with open(os.path.join(RUN, "results", "rtd09-d13-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
