import json
import os
import re
import signal
import subprocess
import time
import urllib.error
import urllib.request
from datetime import datetime

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
TS = str(int(time.time()))
TABLE = f"event_store_rtl_{TS}"
RETRY = f"event_retry_rtl_{TS}"
LOG = os.path.join(RUN, "logs", "rtl-overrides.log")
RESULTS = []


def db(sql):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", sql], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def http(method, path):
    req = urllib.request.Request("http://localhost:8085" + path, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def wait_log(needle, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with open(LOG, encoding="utf-8", errors="ignore") as f:
                if needle in f.read():
                    return True
        except FileNotFoundError:
            pass
        time.sleep(0.5)
    return False


def log_text():
    with open(LOG, encoding="utf-8", errors="ignore") as f:
        return f.read()


def start_app(extra_args):
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--server.port=8085",
           "--spring.config.additional-location=file:/tmp/evf-local-only.yaml",
           f"--event-flow.publisher.lifecycle.store.table-name={TABLE}",
           f"--event-flow.publisher.lifecycle.retry.table-name={RETRY}",
           "--logging.level.io.github.vovten.eventflow.dispatcher=DEBUG",
           "--logging.level.io.github.vovten.eventflow.lifecycle=DEBUG"] + extra_args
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


def stop_app(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def run_case(sid, args, requests, expect_calls, expect_status, check_intervals=None):
    proc = start_app(args)
    try:
        outcomes = []
        last = None
        for idx, (failures, policy) in enumerate(requests):
            code, body = http("POST", f"/api/retry-tests?failures={failures}&policy={policy}&message={sid.lower()}")
            d = json.loads(body) if code == 200 else {}
            eid = d.get("eventId")
            tid = d.get("testId")
            state = ""
            for _ in range(90):
                state = db(f"select status from {TABLE} where event_id='{eid}';")
                if state in ("H", "F", "D"):
                    break
                time.sleep(0.5)
            calls = log_text().count(f"testId={tid} invocation=")
            outcomes.append((code, state, calls))
            last = (eid, tid, state, calls)
        def expected(value, index):
            return value[index] if isinstance(value, (list, tuple)) else value
        ok = all(c == 200 and s == expected(expect_status, index)
                 and n == expected(expect_calls, index)
                 for index, (c, s, n) in enumerate(outcomes))
        detail = f"outcomes={outcomes}"
        if check_intervals and last:
            tid = last[1]
            times = []
            for line in log_text().splitlines():
                if f"testId={tid} invocation=" in line:
                    m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)", line)
                    if m:
                        times.append(datetime.fromisoformat(m.group(1)))
            deltas = [(b - a).total_seconds() for a, b in zip(times, times[1:])]
            if check_intervals == "jitter0":
                interval_ok = len(deltas) == 3 and all(abs(d - e) < 0.25 for d, e in zip(deltas, (1, 2, 4)))
            else:
                ranges = ((0.7, 1.1), (1.5, 2.1), (3.1, 4.1))
                interval_ok = len(deltas) == 3 and all(lo <= d <= hi for d, (lo, hi) in zip(deltas, ranges))
            ok = ok and interval_ok
            detail += f" deltas={[round(x, 2) for x in deltas]}"
        RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
        print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")
    finally:
        stop_app(proc)


def main():
    run_case("RT-L-07", [], [(3, "type")], 3, "F")
    run_case("RT-L-08", [
        "--event-flow.dispatcher.processing-retry.policies.custom-order-policy.total-retries=5",
        "--event-flow.dispatcher.processing-retry.policies.custom-order-policy.local-max-retries=5",
        "--event-flow.dispatcher.processing-retry.policies.custom-order-policy.initial-delay=10ms",
        "--event-flow.dispatcher.processing-retry.policies.custom-order-policy.jitter=0",
    ], [(6, "custom")], 6, "F")
    run_case("RT-L-09", [
        "--event-flow.dispatcher.processing-retry.total-retries=10",
        "--event-flow.dispatcher.processing-retry.local-max-retries=10",
        "--event-flow.dispatcher.processing-retry.local-retry-cap=2",
        "--event-flow.dispatcher.processing-retry.initial-delay=10ms",
    ], [(-1, "default")], 2, "F")
    run_case("RT-L-10", [
        "--event-flow.dispatcher.processing-retry.no-retry-on[0]=java.lang.IllegalStateException",
    ], [(2, "default")], 1, "F")
    run_case("RT-L-11", [
        "--event-flow.dispatcher.processing-retry.retry-on[0]=java.lang.IllegalArgumentException",
    ], [(2, "default")], 1, "F")
    run_case("RT-L-12", [
        "--event-flow.dispatcher.processing-retry.retry-on[0]=java.lang.IllegalStateException",
    ], [(2, "default")], 3, "H")
    run_case("RT-L-13", [
        "--event-flow.dispatcher.processing-retry.jitter=0.0",
    ], [(-1, "default")], 4, "F", check_intervals="jitter0")
    run_case("RT-L-14", [], [(-1, "default")], 4, "F", check_intervals="jitter")
    run_case("RT-L-18", [
        "--event-flow.dispatcher.processing-retry.total-retries=0",
        "--event-flow.dispatcher.processing-retry.local-max-retries=0",
    ], [(0, "default"), (1, "default")], [1, 1], ["H", "F"])

    with open(os.path.join(RUN, "results", "rtl-overrides-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
