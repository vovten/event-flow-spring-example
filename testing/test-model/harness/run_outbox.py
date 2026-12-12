"""Harness for the transactional outbox (OUT-01..OUT-08).

The script starts the fixture profile against isolated PostgreSQL tables,
verifies commit/rollback atomicity, reproduces a real crash window with
``kill -9`` (using the post-commit delay hook), checks the ``NEW`` watchdog
recovery boundary and compares the outbox wiring with the legacy wrapper.

Usage:
    export EVF_RUN=testing/test-model/runs/<date>_<name>
    mkdir -p "$EVF_RUN"/{logs,results,sql}
    python3 testing/test-model/harness/run_outbox.py
"""

import json
import os
import signal
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/manual-run")
JAR = "target/event-flow-spring-example-0.0.1.jar"
STAMP = str(int(time.time()))
STORE = f"evf_out_store_{STAMP}"
RETRY = f"evf_out_retry_{STAMP}"
BIZ = f"evf_out_biz_{STAMP}"
NEW_EVENT_TIMEOUT = "3s"

RESULTS = []


# ---------------------------------------------------------------- infrastructure

def ensure_run_dirs():
    os.makedirs(os.path.join(RUN, "logs"), exist_ok=True)
    os.makedirs(os.path.join(RUN, "results"), exist_ok=True)
    os.makedirs(os.path.join(RUN, "sql"), exist_ok=True)


def db(sql):
    p = subprocess.run(
        ["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
         "-t", "-A", "-F", "|", "-c", sql],
        capture_output=True, text=True, timeout=30)
    if p.returncode != 0:
        raise RuntimeError(f"psql failed: {p.stderr.strip()}")
    return p.stdout.strip()


def http(port, method, path, timeout=30):
    req = urllib.request.Request(f"http://localhost:{port}{path}", method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def http_async(port, method, path, timeout=60):
    """Fire a request in a daemon thread; the process may be killed mid-request."""
    thread = threading.Thread(target=lambda: _swallow(port, method, path, timeout), daemon=True)
    thread.start()
    return thread


def _swallow(port, method, path, timeout):
    try:
        http(port, method, path, timeout)
    except Exception:
        pass


def log_text(path):
    try:
        with open(path, encoding="utf-8", errors="ignore") as f:
            return f.read()
    except FileNotFoundError:
        return ""


def start_app(port, log_name, extra):
    log_path = os.path.join(RUN, "logs", f"{log_name}.log")
    cmd = [
        "java", "-jar", JAR,
        f"--server.port={port}",
        "--spring.profiles.active=fixtures",
        f"--event-flow.publisher.lifecycle.store.table-name={STORE}",
        f"--event-flow.publisher.lifecycle.retry.table-name={RETRY}",
        f"--fixture.outbox.biz-table={BIZ}",
        f"--event-flow.publisher.lifecycle.retry.new-event-timeout={NEW_EVENT_TIMEOUT}",
    ] + extra
    out = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    deadline = time.time() + 90
    while time.time() < deadline:
        text = log_text(log_path)
        if "APPLICATION FAILED TO START" in text:
            stop_app(proc)
            raise RuntimeError(f"{log_name}: application failed to start")
        if "Started EventFlowApplication" in text:
            wait_for_health(port)
            return proc, log_path
        if proc.poll() is not None:
            raise RuntimeError(f"{log_name}: application exited with code {proc.returncode}")
        time.sleep(1)
    stop_app(proc)
    raise RuntimeError(f"{log_name}: application start timeout")


def wait_for_health(port):
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            if http(port, "GET", "/actuator/health", timeout=2)[0] == 200:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"health endpoint on {port} did not become ready")


def stop_app(proc):
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def kill_app(proc):
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait(timeout=15)


def drop_tables():
    db(f"DROP TABLE IF EXISTS {RETRY}; DROP TABLE IF EXISTS {STORE}; DROP TABLE IF EXISTS {BIZ};")


# ------------------------------------------------------------------------ helpers

def wait_until(predicate, timeout, interval=0.5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    return None


def status_of(event_id):
    return db(f"SELECT status FROM {STORE} WHERE event_id='{event_id}';")


def retry_rows(event_id):
    return db("SELECT retry_kind, state, reason FROM " + RETRY
              + f" WHERE event_id='{event_id}' ORDER BY retry_kind;")


def retry_count(event_id):
    return db(f"SELECT count(*) FROM {RETRY} WHERE event_id='{event_id}';")


def biz_exists(event_id):
    return db(f"SELECT count(*) FROM {BIZ} WHERE biz_key='{event_id}';") == "1"


def listener_count(port, marker):
    _, body = http(port, "GET", "/api/fixture/state")
    return json.loads(body).get(f"count:{marker}", 0)


def record(scenario, passed, detail):
    RESULTS.append((scenario, "PASS" if passed else "FAIL", detail))
    print(f"[{scenario}] {'PASS' if passed else 'FAIL'} {detail}")


def new_ids():
    return str(uuid.uuid4()), str(uuid.uuid4())


# --------------------------------------------------------------------- scenarios

def out_01(port):
    event_id, process_id = new_ids()
    marker = f"out-01-{event_id}"
    code, _ = http(port, "POST",
                   f"/api/fixture/outbox/commit?marker={marker}&eventId={event_id}&processId={process_id}")
    wait_until(lambda: status_of(event_id) == "H", 15)
    status = status_of(event_id)
    rows = retry_count(event_id)
    passed = code == 200 and status == "H" and rows == "0" and biz_exists(event_id) \
        and listener_count(port, marker) == 1
    record("OUT-01", passed,
           f"http={code} status={status} retryRows={rows} biz={biz_exists(event_id)} "
           f"listener={listener_count(port, marker)}")


def out_02(port):
    event_id, process_id = new_ids()
    marker = f"out-02-{event_id}"
    code, _ = http(port, "POST",
                   f"/api/fixture/outbox/rollback?marker={marker}&eventId={event_id}&processId={process_id}")
    time.sleep(2)
    store_rows = db(f"SELECT count(*) FROM {STORE} WHERE event_id='{event_id}';")
    passed = code == 500 and store_rows == "0" and not biz_exists(event_id) \
        and listener_count(port, marker) == 0
    record("OUT-02", passed,
           f"http={code} storeRows={store_rows} biz={biz_exists(event_id)} "
           f"listener={listener_count(port, marker)}")


def out_05(port):
    marker = f"out-05-{uuid.uuid4()}"
    code, _ = http(port, "POST", f"/api/fixture/publish/direct?marker={marker}")
    wait_until(lambda: listener_count(port, marker) == 1, 15)
    statuses = db("SELECT string_agg(DISTINCT status, ',') FROM " + STORE
                  + f" WHERE payload LIKE '%{marker}%';")
    passed = code == 200 and statuses == "H" and listener_count(port, marker) == 1
    record("OUT-05", passed, f"http={code} statuses={statuses} listener={listener_count(port, marker)}")


def out_07(port):
    event_id, process_id = new_ids()
    marker = f"out-07-{event_id}"
    code, _ = http(port, "POST",
                   f"/api/fixture/outbox/commit-duplicate?marker={marker}&eventId={event_id}&processId={process_id}")
    wait_until(lambda: status_of(event_id) == "H", 15)
    rows = db(f"SELECT count(*) FROM {STORE} WHERE event_id='{event_id}';")
    status = status_of(event_id)
    passed = code == 200 and rows == "1" and status == "H" and listener_count(port, marker) == 1
    record("OUT-07", passed,
           f"http={code} rows={rows} status={status} listener={listener_count(port, marker)} "
           "(duplicate delivery dropped by the idempotent dispatcher)")


def out_08(port):
    code, body = http(port, "POST", "/api/fixture/outbox/upsert-probe")
    data = json.loads(body) if code == 200 else {}
    passed = code == 200 and data.get("supported") is True \
        and data.get("firstInsert") is True and data.get("secondInsert") is False \
        and data.get("stored") is True and data.get("cleanedUp") is True
    record("OUT-08", passed,
           f"supported={data.get('supported')} first={data.get('firstInsert')} "
           f"second={data.get('secondInsert')} stored={data.get('stored')} "
           f"cleaned={data.get('cleanedUp')} (atomic insert-or-ignore)")


def out_03(port, proc):
    event_id, process_id = new_ids()
    marker = f"out-03-{event_id}"
    http_async(port, "POST",
               f"/api/fixture/outbox/commit?marker={marker}&eventId={event_id}&processId={process_id}"
               "&postCommitDelayMs=20000")
    committed = wait_until(lambda: status_of(event_id) == "N", 30)
    before = (status_of(event_id), retry_count(event_id), biz_exists(event_id))
    kill_app(proc)
    after_kill = (status_of(event_id), retry_count(event_id), biz_exists(event_id))

    proc2, log2 = start_app(port, "outbox-recover", [])
    try:
        wait_until(lambda: status_of(event_id) == "H", 60)
        status = status_of(event_id)
        rows = retry_count(event_id)
        watchdog_log = f"Created DELIVERY retry for stale event {event_id}" in log_text(log2)
        passed = bool(committed) and before == ("N", "0", True) \
            and after_kill == ("N", "0", True) and status == "H" and rows == "0" \
            and watchdog_log and listener_count(port, marker) == 1 and biz_exists(event_id)
        record("OUT-03", passed,
               f"beforeKill={before} afterKill={after_kill} watchdogLog={watchdog_log} "
               f"status={status} retryRows={rows} listener={listener_count(port, marker)}")
    finally:
        stop_app(proc2)


def out_04(port):
    _, fresh = http(port, "POST", "/api/fixture/events/seed-aged?status=NEW&ageSeconds=0&marker=fresh")
    fresh_id = json.loads(fresh)["eventId"]
    time.sleep(2)
    fresh_rows = retry_count(fresh_id)
    _, stale = http(port, "POST", "/api/fixture/events/seed-aged?status=NEW&ageSeconds=30&marker=stale")
    stale_id = json.loads(stale)["eventId"]
    recovered = wait_until(lambda: retry_rows(stale_id) != "", 10)
    passed = fresh_rows == "0" and bool(recovered)
    record("OUT-04", passed,
           f"freshRows={fresh_rows} staleRows=[{recovered or ''}]")


def out_06(port):
    _, wiring = http(port, "GET", "/api/fixture/wiring")
    publisher = json.loads(wiring)["publisher"]
    event_id, process_id = new_ids()
    http_async(port, "POST",
               f"/api/fixture/outbox/commit?marker=out-06&eventId={event_id}&processId={process_id}"
               "&postCommitDelayMs=20000")
    wait_until(lambda: biz_exists(event_id), 30)
    store_before_kill = db(f"SELECT count(*) FROM {STORE} WHERE event_id='{event_id}';")
    http(port, "GET", "/actuator/health")  # the server is still alive while a request sleeps
    passed = publisher.endswith("TransactionalEventPublisher") \
        and not publisher.endswith("OutboxTransactionalEventPublisher") \
        and store_before_kill == "0" and biz_exists(event_id)
    record("OUT-06", passed,
           f"publisher={publisher.rsplit('.', 1)[-1]} storeRows={store_before_kill} "
           f"biz={biz_exists(event_id)} (legacy crash window loses the event)")


# --------------------------------------------------------------------------- main

def main():
    ensure_run_dirs()
    drop_tables()
    try:
        proc, _ = start_app(8098, "outbox-main", [])
        try:
            out_01(8098)
            out_02(8098)
            out_05(8098)
            out_07(8098)
            out_08(8098)
            out_03(8098, proc)
        finally:
            stop_app(proc)

        proc, _ = start_app(8098, "outbox-boundary", [])
        try:
            out_04(8098)
        finally:
            stop_app(proc)

        proc, _ = start_app(8099, "outbox-legacy", ["--event-flow.publisher.outbox-enabled=false"])
        try:
            out_06(8099)
        finally:
            kill_app(proc) if proc.poll() is None else None

    finally:
        results_path = os.path.join(RUN, "results", "outbox.tsv")
        with open(results_path, "w", encoding="utf-8") as f:
            for scenario, verdict, detail in RESULTS:
                f.write(f"{scenario}\t{verdict}\t{detail}\n")
        with open(os.path.join(RUN, "sql", "outbox-tables.txt"), "w", encoding="utf-8") as f:
            f.write(f"store={STORE}\nretry={RETRY}\nbiz={BIZ}\n")
        drop_tables()
        print(f"results: {results_path}")


if __name__ == "__main__":
    main()
