"""Harness for the dispatcher backpressure scenarios (BP-01..BP-09).

The script starts the fixture profile with an isolated local-queue-only
configuration and a concurrency limit, then drives the backpressure fixture:

* ``burst`` publishes a controllable number of slow events and reports how many
  were accepted by the shared local queue versus rejected as queue-full;
* ``dispatch`` calls the dispatcher from a chosen ``DispatchOrigin`` and reports
  how long the calling thread was blocked.

BP-03..BP-05 need only the core acquire-before-submission API. BP-01/BP-02
additionally require the Spring consume-loop wiring
(``dispatch(event, TRANSPORT)``). BP-06..BP-09 require
``DispatcherOverloadPolicy``. Missing capabilities are recorded as ``BLOCKED``.

Usage:
    export EVF_RUN=testing/test-model/runs/<date>_<name>
    mkdir -p "$EVF_RUN"/{logs,results,sql}
    python3 testing/test-model/harness/run_dispatcher_backpressure.py
"""

import json
import os
import subprocess
import time
import urllib.error
import urllib.request

from lib_capabilities import library_capabilities

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/manual-run")
HERE = os.path.dirname(os.path.abspath(__file__))
ETC = os.path.join(HERE, "etc")
JAR = "target/event-flow-spring-example-0.0.1.jar"
STAMP = str(int(time.time()))
STORE = f"evf_bp_store_{STAMP}"
RETRY = f"evf_bp_retry_{STAMP}"
PORT = 8083
LIMIT = 4
ROOMY_QUEUE = "evf-backpressure.yaml"
FULL_QUEUE = "evf-backpressure-full.yaml"
FULL_QUEUE_CAPACITY = 4
POLICY_LOG_LINE = "Dispatcher overload policy:"
POLICY_MISSING = ("library has no overload policy (DispatcherOverloadPolicy); "
                  "rebuild event-flow with the backpressure plan commits e698bea..19bfbf2")
WIRING_MISSING = ("library wiring does not pass DispatchOrigin.TRANSPORT to the dispatcher "
                  "(consume-loop still uses INTERNAL); rebuild event-flow-spring from the "
                  "backpressure plan commits e698bea..19bfbf2")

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


def http(port, method, path, timeout=60):
    req = urllib.request.Request(f"http://localhost:{port}{path}", method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def log_text(path):
    try:
        with open(path, encoding="utf-8", errors="ignore") as f:
            return f.read()
    except FileNotFoundError:
        return ""


def app_command(port, yaml_file, extra):
    return [
        "java", "-jar", JAR,
        f"--server.port={port}",
        "--spring.profiles.active=fixtures",
        f"--spring.config.additional-location=file:{os.path.join(ETC, yaml_file)}",
        f"--event-flow.publisher.lifecycle.store.table-name={STORE}",
        f"--event-flow.publisher.lifecycle.retry.table-name={RETRY}",
        "--event-flow.publisher.lifecycle.retry.delivery.enabled=false",
    ] + extra


def start_app(port, name, yaml_file, extra):
    log_path = os.path.join(RUN, "logs", f"{name}.log")
    cmd = app_command(port, yaml_file, extra)
    out = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    deadline = time.time() + 90
    while time.time() < deadline:
        text = log_text(log_path)
        if "APPLICATION FAILED TO START" in text:
            stop_app(proc)
            raise RuntimeError(f"{name}: application failed to start")
        if "Started EventFlowApplication" in text:
            wait_for_health(port)
            return proc, log_path
        if proc.poll() is not None:
            raise RuntimeError(f"{name}: application exited with code {proc.returncode}")
        time.sleep(1)
    stop_app(proc)
    raise RuntimeError(f"{name}: application start timeout")


def run_startup_failure(port, name, yaml_file, extra):
    log_path = os.path.join(RUN, "logs", f"{name}.log")
    cmd = app_command(port, yaml_file, extra)
    with open(log_path, "w", encoding="utf-8") as out:
        proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    deadline = time.time() + 90
    while time.time() < deadline:
        text = log_text(log_path)
        if "REJECT overload policy requires a concurrency limit" in text:
            break
        if proc.poll() is not None:
            break
        time.sleep(1)
    stop_app(proc)
    return log_text(log_path)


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


def drop_tables():
    db(f"DROP TABLE IF EXISTS {RETRY}; DROP TABLE IF EXISTS {STORE};")


# ------------------------------------------------------------------------ helpers

def wait_until(predicate, timeout, interval=0.2):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    return None


def fixture_state(port):
    _, body = http(port, "GET", "/api/fixture/state")
    return json.loads(body)


def slow_done(port, event_ids):
    state = fixture_state(port)
    return sum(1 for event_id in event_ids if state.get(f"slow:{event_id}", 0) > 0)


def count_done(port, marker):
    return fixture_state(port).get(f"count:{marker}", 0)


def burst(port, count, delay_ms):
    code, body = http(
        port, "POST", f"/api/fixture/backpressure/burst?count={count}&delayMs={delay_ms}")
    return code, json.loads(body)


def dispatch(port, origin, marker):
    code, body = http(
        port, "POST", f"/api/fixture/backpressure/dispatch?origin={origin}&marker={marker}")
    return code, json.loads(body)


def record(scenario, passed, detail):
    verdict = "PASS" if passed else "FAIL"
    RESULTS.append((scenario, verdict, detail))
    print(f"[{scenario}] {verdict} {detail}")


def record_blocked(scenario, detail):
    RESULTS.append((scenario, "BLOCKED", detail))
    print(f"[{scenario}] BLOCKED {detail}")


# --------------------------------------------------------------------- scenarios

def bp_01(port):
    start = time.time()
    code, data = burst(port, 12, 1000)
    event_ids = data["eventIds"]
    time.sleep(1.4)
    in_flight_sample = slow_done(port, event_ids)
    finished = wait_until(lambda: slow_done(port, event_ids) == len(event_ids), 20)
    total = time.time() - start
    passed = code == 200 and data["accepted"] == 12 and data["rejected"] == 0 \
        and in_flight_sample <= LIMIT + 1 and bool(finished) and total >= 2.7
    record("BP-01", passed,
           f"accepted={data['accepted']} rejected={data['rejected']} "
           f"handledAt1.4s={in_flight_sample}/12 total={total:.1f}s "
           f"(limit={LIMIT}, expect <= limit running and >= 3 waves)")


def bp_02(port):
    code, data = burst(port, 20, 2000)
    accepted = data["accepted"]
    rejected = data["rejected"]
    upper = LIMIT + FULL_QUEUE_CAPACITY + 1
    handled = wait_until(
        lambda: slow_done(port, data["acceptedEventIds"]) == accepted, 25)
    rejected_ran = slow_done(port, data["rejectedEventIds"])
    passed = code == 200 and rejected >= 1 and accepted + rejected == 20 \
        and LIMIT <= accepted <= upper and bool(handled) and rejected_ran == 0
    record("BP-02", passed,
           f"accepted={accepted} rejected={rejected} upper={upper} "
           f"handled={bool(handled)} rejectedRan={rejected_ran} "
           f"(queue-full reaches the publisher, rejected events never execute)")


def bp_03(port):
    _, data = burst(port, LIMIT, 3000)
    time.sleep(0.5)
    internal_code, internal = dispatch(port, "internal", "bp-03-internal")
    transport_code, transport = dispatch(port, "transport", "bp-03-transport")
    passed = internal_code == 200 and transport_code == 200 \
        and internal["elapsedMs"] < 500 \
        and transport["elapsedMs"] >= 800 \
        and transport["elapsedMs"] > internal["elapsedMs"] + 500
    record("BP-03", passed,
           f"internal={internal['elapsedMs']}ms transport={transport['elapsedMs']}ms "
           f"(INTERNAL must not block, TRANSPORT must wait for a permit)")
    wait_until(lambda: slow_done(port, data["eventIds"]) == LIMIT, 20)
    wait_until(lambda: count_done(port, "bp-03-internal") == 1, 20)
    wait_until(lambda: count_done(port, "bp-03-transport") == 1, 20)


def bp_04(port):
    start = time.time()
    code, data = burst(port, 8, 100)
    finished = wait_until(
        lambda: slow_done(port, data["eventIds"]) == len(data["eventIds"]), 10)
    elapsed = time.time() - start
    passed = code == 200 and data["accepted"] == 8 and bool(finished) and elapsed < 6
    record("BP-04", passed,
           f"accepted={data['accepted']} handled={bool(finished)} elapsed={elapsed:.1f}s "
           f"(permits released and reused)")


def bp_05(port):
    start = time.time()
    code, data = burst(port, 12, 1000)
    finished = wait_until(
        lambda: slow_done(port, data["eventIds"]) == len(data["eventIds"]), 10)
    elapsed = time.time() - start
    passed = code == 200 and data["accepted"] == 12 and bool(finished) and elapsed < 2.3
    record("BP-05", passed,
           f"accepted={data['accepted']} handled={bool(finished)} elapsed={elapsed:.1f}s "
           f"(limit=0: all handlers run concurrently)")


def bp_06(block_log, unlimited_log):
    policy_logged = f"Dispatcher overload policy: BLOCK (limit {LIMIT})" in log_text(block_log)
    unlimited_warned = "concurrency-limit is 0 (unlimited)" in log_text(unlimited_log)
    passed = policy_logged and unlimited_warned
    record("BP-06", passed,
           f"policyLog={policy_logged} unlimitedWarn={unlimited_warned} "
           f"(startup diagnostics for limit and policy)")


def bp_07(port):
    _, data = burst(port, LIMIT + 4, 3000)
    time.sleep(1.0)
    code, response = dispatch(port, "transport", "bp-07-overload")
    marker_ran = count_done(port, "bp-07-overload")
    passed = code == 200 and response["elapsedMs"] < 500 \
        and response.get("doneAtReturn") is True \
        and response.get("failureKind") == "OVERLOAD" \
        and response.get("retryable") is True \
        and response.get("attempts") == 1 \
        and marker_ran == 0
    record("BP-07", passed,
           f"elapsed={response['elapsedMs']}ms done={response.get('doneAtReturn')} "
           f"kind={response.get('failureKind')} attempts={response.get('attempts')} "
           f"markerRan={marker_ran} (REJECT: poll loop never blocks)")
    wait_until(lambda: slow_done(port, data["eventIds"]) == LIMIT, 20)


def bp_08(port):
    code, data = burst(port, 12, 3000)
    event_ids = data["eventIds"]
    time.sleep(6)
    first_sample = slow_done(port, event_ids)
    time.sleep(3)
    second_sample = slow_done(port, event_ids)
    passed = code == 200 and data["accepted"] == 12 \
        and first_sample == LIMIT and second_sample == LIMIT
    record("BP-08", passed,
           f"accepted={data['accepted']} handled@6s={first_sample} handled@9s={second_sample} "
           f"(REJECT bypasses local retry: only limit handlers run, no amplification)")


def bp_09(port):
    text = run_startup_failure(
        port, "bp-09-reject-unlimited", ROOMY_QUEUE,
        ["--event-flow.dispatcher.thread-pool.concurrency-limit=0",
         "--event-flow.dispatcher.thread-pool.overload-policy=reject"])
    passed = "REJECT overload policy requires a concurrency limit" in text
    record("BP-09", passed,
           f"startupFailed={passed} (REJECT without concurrency-limit must fail fast)")


# --------------------------------------------------------------------------- main

def run_block_phase(transport_wiring):
    proc, log_path = start_app(
        PORT, "bp-block", ROOMY_QUEUE,
        [f"--event-flow.dispatcher.thread-pool.concurrency-limit={LIMIT}"])
    try:
        if transport_wiring:
            bp_01(PORT)
        bp_03(PORT)
        bp_04(PORT)
    finally:
        stop_app(proc)
    return log_path


def run_full_queue_phase():
    proc, _ = start_app(
        PORT, "bp-full", FULL_QUEUE,
        [f"--event-flow.dispatcher.thread-pool.concurrency-limit={LIMIT}"])
    try:
        bp_02(PORT)
    finally:
        stop_app(proc)


def run_unlimited_phase():
    proc, log_path = start_app(
        PORT, "bp-unlimited", ROOMY_QUEUE,
        ["--event-flow.dispatcher.thread-pool.concurrency-limit=0"])
    try:
        bp_05(PORT)
    finally:
        stop_app(proc)
    return log_path


def run_reject_phase(transport_wiring):
    proc, _ = start_app(
        PORT, "bp-reject", ROOMY_QUEUE,
        [f"--event-flow.dispatcher.thread-pool.concurrency-limit={LIMIT}",
         "--event-flow.dispatcher.thread-pool.overload-policy=reject"])
    try:
        bp_07(PORT)
        if transport_wiring:
            bp_08(PORT)
        else:
            record_blocked("BP-08", WIRING_MISSING)
    finally:
        stop_app(proc)
    bp_09(PORT)


def block_policy_scenarios():
    for scenario in ("BP-06", "BP-07", "BP-08", "BP-09"):
        record_blocked(scenario, POLICY_MISSING)


def main():
    ensure_run_dirs()
    drop_tables()
    transport_wiring, overload_policy = library_capabilities(JAR)
    print(f"library capabilities: transportWiring={transport_wiring} "
          f"overloadPolicy={overload_policy}")
    try:
        block_log = run_block_phase(transport_wiring)
        if transport_wiring:
            run_full_queue_phase()
        else:
            record_blocked("BP-01", WIRING_MISSING)
            record_blocked("BP-02", WIRING_MISSING)
        unlimited_log = run_unlimited_phase()

        if overload_policy and POLICY_LOG_LINE in log_text(block_log):
            bp_06(block_log, unlimited_log)
            run_reject_phase(transport_wiring)
        else:
            block_policy_scenarios()
    finally:
        results_path = os.path.join(RUN, "results", "dispatcher-backpressure.tsv")
        with open(results_path, "w", encoding="utf-8") as f:
            for scenario, verdict, detail in sorted(RESULTS):
                f.write(f"{scenario}\t{verdict}\t{detail}\n")
        with open(os.path.join(RUN, "sql", "backpressure-tables.txt"), "w", encoding="utf-8") as f:
            f.write(f"store={STORE}\nretry={RETRY}\n")
        drop_tables()
        print(f"results: {results_path}")


if __name__ == "__main__":
    main()
