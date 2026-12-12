"""Harness for the legacy manual-retry-flag bridge (RT-MF-01..10).

The script starts isolated application instances against unique PostgreSQL
tables, manipulates ``event_store.retry`` directly and verifies the resulting
``event_retry`` rows. It expects the application jar to be built against
event-flow 2.0.0 (the bridge was introduced in 1.4.0).

Usage:
    export EVF_RUN=testing/test-model/runs/<date>_<name>
    mkdir -p "$EVF_RUN"/{logs,results,sql}
    python3 testing/test-model/harness/run_manual_retry_bridge.py
"""

import json
import os
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
JAR = "target/event-flow-spring-example-0.0.1.jar"
SERVICE = "my-microservice"
STAMP = str(int(time.time()))
RESULTS = []

BASE_ARGS = [
    "--spring.profiles.active=durable",
    "--logging.level.io.github.vovten.eventflow.lifecycle=DEBUG",
]


def ensure_run_dirs():
    os.makedirs(os.path.join(RUN, "logs"), exist_ok=True)
    os.makedirs(os.path.join(RUN, "results"), exist_ok=True)


def table_names(sid):
    suffix = f"{STAMP}_{sid.lower().replace('-', '_')}"
    return f"evf_mf_store_{suffix}", f"evf_mf_retry_{suffix}"


def db(sql):
    p = subprocess.run(
        ["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
         "-t", "-A", "-F", "|", "-c", sql],
        capture_output=True, text=True, timeout=30)
    if p.returncode != 0:
        raise RuntimeError(f"psql failed: {p.stderr.strip()}")
    return p.stdout.strip()


def http(port, method, path):
    req = urllib.request.Request(f"http://localhost:{port}{path}", method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def log_text(path):
    try:
        with open(path, encoding="utf-8", errors="ignore") as f:
            return f.read()
    except FileNotFoundError:
        return ""


def start_app(sid, port, table, retry, extra, expect_bridge=True):
    log_path = os.path.join(RUN, "logs", f"{sid.lower()}.log")
    cmd = ["java", "-jar", JAR, f"--server.port={port}",
           f"--event-flow.publisher.lifecycle.store.table-name={table}",
           f"--event-flow.publisher.lifecycle.retry.table-name={retry}"] + BASE_ARGS + extra
    out = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    deadline = time.time() + 60
    while time.time() < deadline:
        text = log_text(log_path)
        if "APPLICATION FAILED TO START" in text:
            stop_app(proc)
            raise RuntimeError(f"{sid}: application failed to start")
        if "Started EventFlowApplication" in text:
            if not expect_bridge or "Manual retry flag bridge started" in text:
                time.sleep(1)
                return proc
        if proc.poll() is not None:
            raise RuntimeError(f"{sid}: application exited with code {proc.returncode}")
        time.sleep(1)
    stop_app(proc)
    raise RuntimeError(f"{sid}: application start timeout")


def stop_app(proc):
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def drop_tables(table, retry):
    db(f"DROP TABLE IF EXISTS {retry}; DROP TABLE IF EXISTS {table};")


def create_event(port, message):
    code, body = http(port, "POST", f"/api/retry-tests?failures=0&message={message}")
    if code != 200:
        raise RuntimeError(f"create event failed: HTTP {code}: {body}")
    return json.loads(body)["eventId"]


def store(event_id, table):
    return db(f"SELECT status, retry, retry_count FROM {table} WHERE event_id='{event_id}';")


def retry_rows(event_id, retry):
    return db("SELECT retry_kind, attempt, state, reason, coalesce(policy_name, ''), "
              f"coalesce(claimed_by, '') FROM {retry} WHERE event_id='{event_id}' "
              "ORDER BY retry_kind;")


def retry_count(event_id, retry):
    return db(f"SELECT count(*) FROM {retry} WHERE event_id='{event_id}';")


def seed_flag(event_id, table, retry, status, retry_count_value=None, service=None):
    sql = (f"DELETE FROM {retry} WHERE event_id='{event_id}'; "
           f"UPDATE {table} SET status='{status}', retry=TRUE")
    if retry_count_value is not None:
        sql += f", retry_count={retry_count_value}"
    if service is not None:
        sql += f", service='{service}'"
    sql += f" WHERE event_id='{event_id}';"
    db(sql)


def insert_retry(event_id, retry, kind, attempt, state, reason, policy, claimed_by=None):
    columns = ["event_id", "service", "retry_kind", "attempt", "state", "reason",
               "next_attempt_at", "policy_name", "created_at", "updated_at"]
    values = [f"'{event_id}'", f"'{SERVICE}'", f"'{kind}'", str(attempt), f"'{state}'",
              f"'{reason}'", "now()", f"'{policy}'", "now()", "now()"]
    if claimed_by is not None:
        columns += ["claimed_by", "claimed_until"]
        values += [f"'{claimed_by}'", "now() + interval '1 hour'"]
    db(f"INSERT INTO {retry} ({', '.join(columns)}) VALUES ({', '.join(values)});")


def wait_until(fn, predicate, timeout=30):
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        last = fn()
        if predicate(last):
            return last
        time.sleep(0.5)
    return last


def wait_store(event_id, table, predicate, timeout=30):
    return wait_until(lambda: store(event_id, table), predicate, timeout)


def wait_rows(event_id, retry, predicate, timeout=30):
    return wait_until(lambda: retry_rows(event_id, retry), predicate, timeout)


def wait_bridge(event_id, table, retry, expected_kind="PROCESSING"):
    state = wait_store(event_id, table, lambda s: s.startswith("N|t|"), 30)
    rows = wait_rows(
        event_id, retry,
        lambda r: f"{expected_kind}|1|PENDING|HANDLER_FAILED|" in r, 30)
    return state, rows


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def case_mf01():
    sid = "RT-MF-01"
    table, retry = table_names(sid)
    app = None
    try:
        app = start_app(sid, 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.interval=1s",
            "--event-flow.publisher.lifecycle.retry.interval=1h",
        ])
        event_id = create_event(8096, "mf01")
        wait_store(event_id, table, lambda s: s.startswith("H|"), 60)
        before = store(event_id, table).split("|")[2]
        seed_flag(event_id, table, retry, "D")
        bridged, rows = wait_bridge(event_id, table, retry)
        bridge_ok = bridged == f"N|t|{before}" and "PROCESSING|1|PENDING|HANDLER_FAILED" in rows

        stop_app(app)
        app = start_app(sid + "-finish", 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.enabled=false",
            "--event-flow.publisher.lifecycle.retry.interval=1s",
        ], expect_bridge=False)
        final = wait_store(event_id, table, lambda s: s.startswith("H|f|"), 90)
        remaining = retry_rows(event_id, retry)
        ok = bridge_ok and final == f"H|f|{before}" and remaining == ""
        return ok, f"before={before} bridge={bridged}/{rows} final={final} rows='{remaining}'"
    finally:
        stop_app(app)
        drop_tables(table, retry)


def case_mf02():
    sid = "RT-MF-02"
    table, retry = table_names(sid)
    app = None
    try:
        app = start_app(sid, 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.interval=1s",
            "--event-flow.publisher.lifecycle.retry.interval=1h",
        ])
        event_id = create_event(8096, "mf02")
        wait_store(event_id, table, lambda s: s.startswith("H|"), 60)
        seed_flag(event_id, table, retry, "F")
        bridged, rows = wait_bridge(event_id, table, retry)
        flag_kept = bridged.startswith("N|t|") and "PENDING" in rows

        stop_app(app)
        app = start_app(sid + "-finish", 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.enabled=false",
            "--event-flow.publisher.lifecycle.retry.interval=1s",
        ], expect_bridge=False)
        final = wait_store(event_id, table, lambda s: s.startswith("H|f|"), 90)
        remaining = retry_rows(event_id, retry)
        ok = flag_kept and final.startswith("H|f|") and remaining == ""
        return ok, f"bridge={bridged}/{rows} final={final} rows='{remaining}'"
    finally:
        stop_app(app)
        drop_tables(table, retry)


def case_mf03():
    sid = "RT-MF-03"
    table, retry = table_names(sid)
    app = None
    try:
        app = start_app(sid, 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.interval=1s",
            "--event-flow.publisher.lifecycle.retry.interval=1h",
        ])
        event_id = create_event(8096, "mf03")
        wait_store(event_id, table, lambda s: s.startswith("H|"), 60)
        seed_flag(event_id, table, retry, "D", retry_count_value=4)
        insert_retry(event_id, retry, "PROCESSING", 4, "DEAD", "HANDLER_FAILED", "default")
        bridged, rows = wait_bridge(event_id, table, retry)
        ok = (bridged == "N|t|4"
              and "PROCESSING|1|PENDING|HANDLER_FAILED|default" in rows)
        return ok, f"state={bridged} rows='{rows}'"
    finally:
        stop_app(app)
        drop_tables(table, retry)


def case_mf04():
    sid = "RT-MF-04"
    table, retry = table_names(sid)
    app = None
    try:
        app = start_app(sid, 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.interval=1s",
            "--event-flow.publisher.lifecycle.retry.interval=1h",
        ])
        event_id = create_event(8096, "mf04")
        wait_store(event_id, table, lambda s: s.startswith("H|"), 60)
        seed_flag(event_id, table, retry, "D")
        insert_retry(event_id, retry, "PROCESSING", 3, "IN_PROGRESS",
                     "HANDLER_FAILED", "default", claimed_by="worker-1")
        state = wait_store(event_id, table, lambda s: s.startswith("N|"), 30)
        time.sleep(2)
        rows = retry_rows(event_id, retry)
        count = retry_count(event_id, retry)
        expected = "PROCESSING|3|IN_PROGRESS|HANDLER_FAILED|default|worker-1"
        ok = state.startswith("N|t|") and count == "1" and expected in rows
        return ok, f"state={state} count={count} rows='{rows}'"
    finally:
        stop_app(app)
        drop_tables(table, retry)


def case_mf05():
    sid = "RT-MF-05"
    table, retry = table_names(sid)
    app = None
    try:
        app = start_app(sid, 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.interval=1s",
            "--event-flow.publisher.lifecycle.retry.interval=1h",
        ])
        event_id = create_event(8096, "mf05")
        wait_store(event_id, table, lambda s: s.startswith("H|"), 60)
        seed_flag(event_id, table, retry, "F")
        insert_retry(event_id, retry, "DELIVERY", 2, "DEAD",
                     "CAP_EXCEEDED", "delivery-policy")
        state, rows = wait_bridge(event_id, table, retry, expected_kind="DELIVERY")
        ok = (state == "N|t|0"
              and "DELIVERY|1|PENDING|HANDLER_FAILED|delivery-policy" in rows
              and "PROCESSING|" not in rows)
        return ok, f"state={state} rows='{rows}'"
    finally:
        stop_app(app)
        drop_tables(table, retry)


def case_mf06():
    sid = "RT-MF-06"
    table, retry = table_names(sid)
    app = None
    try:
        app = start_app(sid, 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.interval=1s",
            "--event-flow.publisher.lifecycle.retry.interval=1h",
            "--event-flow.publisher.lifecycle.retry.processing.enabled=false",
        ])
        event_id = create_event(8096, "mf06")
        wait_store(event_id, table, lambda s: s.startswith("H|"), 60)
        seed_flag(event_id, table, retry, "F")
        state, rows = wait_bridge(event_id, table, retry, expected_kind="DELIVERY")
        ok = (state == "N|t|0"
              and "DELIVERY|1|PENDING|HANDLER_FAILED|" in rows
              and "PROCESSING|" not in rows)
        return ok, f"state={state} rows='{rows}'"
    finally:
        stop_app(app)
        drop_tables(table, retry)


def case_mf07():
    sid = "RT-MF-07"
    table, retry = table_names(sid)
    app = None
    try:
        app = start_app(sid, 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.enabled=false",
            "--event-flow.publisher.lifecycle.retry.interval=1s",
        ], expect_bridge=False)
        event_id = create_event(8096, "mf07")
        wait_store(event_id, table, lambda s: s.startswith("H|"), 60)
        seed_flag(event_id, table, retry, "F")
        time.sleep(3)
        state = store(event_id, table)
        rows = retry_rows(event_id, retry)
        text = log_text(os.path.join(RUN, "logs", f"{sid.lower()}.log"))
        ok = ("Manual retry flag bridge started" not in text
              and state == "F|t|0" and rows == "")
        return ok, f"state={state} rows='{rows}' bridge_log={'Manual retry flag bridge started' in text}"
    finally:
        stop_app(app)
        drop_tables(table, retry)


def case_mf08():
    sid = "RT-MF-08"
    table, retry = table_names(sid)
    app = None
    try:
        app = start_app(sid, 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.interval=1s",
            "--event-flow.publisher.lifecycle.retry.interval=1h",
        ])
        event_id = create_event(8096, "mf08")
        wait_store(event_id, table, lambda s: s.startswith("H|"), 60)
        seed_flag(event_id, table, retry, "P")
        state, rows = wait_bridge(event_id, table, retry, expected_kind="DELIVERY")
        ok = (state == "N|t|0"
              and "DELIVERY|1|PENDING|HANDLER_FAILED|" in rows
              and "PROCESSING|" not in rows)
        return ok, f"state={state} rows='{rows}'"
    finally:
        stop_app(app)
        drop_tables(table, retry)


def case_mf09():
    sid = "RT-MF-09"
    table, retry = table_names(sid)
    app = None
    try:
        app = start_app(sid, 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.interval=1s",
            "--event-flow.publisher.lifecycle.retry.interval=1h",
        ])
        event_id = create_event(8096, "mf09")
        wait_store(event_id, table, lambda s: s.startswith("H|"), 60)
        seed_flag(event_id, table, retry, "F", service="other-service")
        time.sleep(3)
        isolated = store(event_id, table)
        isolated_rows = retry_rows(event_id, retry)

        db(f"UPDATE {table} SET service='{SERVICE}' WHERE event_id='{event_id}';")
        bridged, rows = wait_bridge(event_id, table, retry)
        ok = (isolated == "F|t|0" and isolated_rows == ""
              and bridged == "N|t|0" and "PROCESSING|1|PENDING|HANDLER_FAILED|" in rows)
        return ok, f"isolated={isolated}/{isolated_rows} bridged={bridged}/{rows}"
    finally:
        stop_app(app)
        drop_tables(table, retry)


def case_mf10():
    sid = "RT-MF-10"
    table, retry = table_names(sid)
    app_a = None
    app_b = None
    try:
        app_a = start_app(sid + "-a", 8096, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.interval=1s",
            "--event-flow.publisher.lifecycle.retry.interval=1h",
        ])
        app_b = start_app(sid + "-b", 8097, table, retry, [
            "--event-flow.publisher.lifecycle.retry.manual-flag.interval=1s",
            "--event-flow.publisher.lifecycle.retry.interval=1h",
        ])
        event_id = create_event(8096, "mf10")
        wait_store(event_id, table, lambda s: s.startswith("H|"), 60)
        seed_flag(event_id, table, retry, "F")
        time.sleep(5)
        state = store(event_id, table)
        rows = retry_rows(event_id, retry)
        count = retry_count(event_id, retry)
        text = (log_text(os.path.join(RUN, "logs", f"{sid.lower()}-a.log"))
                + log_text(os.path.join(RUN, "logs", f"{sid.lower()}-b.log")))
        ok = (state == "N|t|0" and count == "1"
              and "PROCESSING|1|PENDING|HANDLER_FAILED|" in rows
              and "Failed to bridge manual retry flag" not in text)
        return ok, f"state={state} count={count} rows='{rows}'"
    finally:
        stop_app(app_a)
        stop_app(app_b)
        drop_tables(table, retry)


def run_case(sid, case):
    try:
        ok, detail = case()
        record(sid, ok, detail)
    except Exception as e:  # noqa: BLE001 - harness reports the failure and continues
        record(sid, False, f"exception={e!r}")


def main():
    ensure_run_dirs()
    run_case("RT-MF-01", case_mf01)
    run_case("RT-MF-02", case_mf02)
    run_case("RT-MF-03", case_mf03)
    run_case("RT-MF-04", case_mf04)
    run_case("RT-MF-05", case_mf05)
    run_case("RT-MF-06", case_mf06)
    run_case("RT-MF-07", case_mf07)
    run_case("RT-MF-08", case_mf08)
    run_case("RT-MF-09", case_mf09)
    run_case("RT-MF-10", case_mf10)

    result_path = os.path.join(RUN, "results", "manual-retry-bridge-results.tsv")
    with open(result_path, "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS) - len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
