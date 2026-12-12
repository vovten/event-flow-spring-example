"""Harness for the Kafka backpressure scenarios (BP-KAF-01..BP-KAF-03).

Starts the fixture profile with an isolated one-partition topic and the Kafka
in-transport, then drives the transport-level pause/resume mechanism with slow
external events.

* BP-KAF-01 — per-partition in-flight backpressure: the partition is paused at
  the in-flight limit, resumed after handlers finish, and the backlog is
  processed without a rebalance.
* BP-KAF-02 — the same pause/resume regression with a dispatcher
  ``concurrency-limit`` (BLOCK) and a longer backlog: no rebalance.
* BP-KAF-03 — ``REJECT`` on Kafka: the poll loop never blocks, rejected
  dispatches do not run and are not retried locally; no rebalance. Requires a
  library build with ``DispatchOrigin`` wiring **and**
  ``DispatcherOverloadPolicy``.

Usage:
    export EVF_RUN=testing/test-model/runs/<date>_<name>
    mkdir -p "$EVF_RUN"/{logs,results,sql}
    python3 testing/test-model/harness/run_kafka_backpressure.py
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
TOPIC = f"evf-bpkaf-{STAMP}"
GROUP = f"evf-bpkaf-{STAMP}"
PORT = 8084
YAML = "evf-kafka-backpressure.yaml"
KAFKA_IMAGE = "apache/kafka:latest"
KAFKA_TOOLS = "/opt/kafka/bin/kafka-topics.sh"
POLICY_MISSING = ("library has no overload policy or TRANSPORT wiring; rebuild event-flow "
                  "with the backpressure plan commits e698bea..19bfbf2")

RESULTS = []


# ---------------------------------------------------------------- infrastructure

def ensure_run_dirs():
    os.makedirs(os.path.join(RUN, "logs"), exist_ok=True)
    os.makedirs(os.path.join(RUN, "results"), exist_ok=True)
    os.makedirs(os.path.join(RUN, "sql"), exist_ok=True)


def kafka_tool(*args, timeout=120):
    return subprocess.run(
        ["docker", "run", "--rm", "--network", "host", KAFKA_IMAGE, KAFKA_TOOLS,
         "--bootstrap-server", "localhost:9092", *args],
        capture_output=True, text=True, timeout=timeout)


def create_topic(topic):
    kafka_tool("--create", "--if-not-exists", "--topic", topic,
               "--partitions", "1", "--replication-factor", "1")


def delete_topic(topic):
    kafka_tool("--delete", "--if-exists", "--topic", topic)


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


def start_app(name, topic, group, max_in_flight, max_buffered, extra):
    log_path = os.path.join(RUN, "logs", f"{name}.log")
    env = os.environ.copy()
    env.update({
        "EVF_TOPIC": topic,
        "EVF_GROUP": group,
        "EVF_MAX_IN_FLIGHT": str(max_in_flight),
        "EVF_MAX_BUFFERED": str(max_buffered),
    })
    table_suffix = name.replace("-", "_")
    cmd = [
        "java", "-jar", JAR,
        f"--server.port={PORT}",
        "--spring.profiles.active=fixtures",
        f"--spring.config.additional-location=file:{os.path.join(ETC, YAML)}",
        f"--event-flow.publisher.lifecycle.store.table-name=evf_bpkaf_store_{STAMP}_{table_suffix}",
        f"--event-flow.publisher.lifecycle.retry.table-name=evf_bpkaf_retry_{STAMP}_{table_suffix}",
        "--event-flow.publisher.lifecycle.retry.delivery.enabled=false",
        "--logging.level.io.github.vovten.eventflow.transport.incoming.kafka=DEBUG",
    ] + extra
    out = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, env=env,
                            start_new_session=True)
    deadline = time.time() + 90
    while time.time() < deadline:
        text = log_text(log_path)
        if "APPLICATION FAILED TO START" in text:
            stop_app(proc)
            raise RuntimeError(f"{name}: application failed to start")
        if "Started EventFlowApplication" in text:
            wait_for_health()
            return proc, log_path
        if proc.poll() is not None:
            raise RuntimeError(f"{name}: application exited with code {proc.returncode}")
        time.sleep(1)
    stop_app(proc)
    raise RuntimeError(f"{name}: application start timeout")


def wait_for_health():
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            if http(PORT, "GET", "/actuator/health", timeout=2)[0] == 200:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"health endpoint on {PORT} did not become ready")


def stop_app(proc):
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


# ------------------------------------------------------------------------ helpers

def wait_until(predicate, timeout, interval=0.2):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    return None


def fixture_state():
    _, body = http(PORT, "GET", "/api/fixture/state")
    return json.loads(body)


def external_done(event_ids):
    state = fixture_state()
    return sum(1 for event_id in event_ids if state.get(f"externalSlow:{event_id}", 0) > 0)


def publish_slow_external(delay_ms):
    code, body = http(
        PORT, "POST", f"/api/fixture/events/slow-external?delayMs={delay_ms}")
    if code != 200:
        raise RuntimeError(f"publish failed: http={code} {body}")
    return json.loads(body)["eventId"]


def publish_with_gap(count, delay_ms, gap_s):
    event_ids = []
    for _ in range(count):
        event_ids.append(publish_slow_external(delay_ms))
        time.sleep(gap_s)
    return event_ids


def committed_sum(group):
    code, body = http(PORT, "GET", f"/api/fixture/committed?group={group}")
    return sum(json.loads(body)["offsets"].values()) if code == 200 else -1


def no_rebalance(text):
    # The first group join logs a benign "rebalance failed due to
    # MemberIdRequiredException"; a real mid-life rebalance revokes/loses an
    # assignment. The normal consumer close also revokes, but the log is read
    # before stop_app(), so it is not part of the sample.
    return "Revoke previously assigned partitions" not in text \
        and "Lost previously assigned partitions" not in text


def record(scenario, passed, detail):
    verdict = "PASS" if passed else "FAIL"
    RESULTS.append((scenario, verdict, detail))
    print(f"[{scenario}] {verdict} {detail}")


def record_blocked(scenario, detail):
    RESULTS.append((scenario, "BLOCKED", detail))
    print(f"[{scenario}] BLOCKED {detail}")


# --------------------------------------------------------------------- scenarios

def bp_kaf_01():
    topic, group = f"{TOPIC}-01", f"{GROUP}-01"
    create_topic(topic)
    proc, log_path = start_app("bp-kaf-01", topic, group, 2, 4, [])
    try:
        event_ids = publish_with_gap(6, 1500, 0.3)
        time.sleep(2)
        mid = external_done(event_ids)
        finished = wait_until(lambda: external_done(event_ids) == 6, 40)
        offsets = wait_until(lambda: committed_sum(group) >= 6, 20)
        text = log_text(log_path)
        paused = "Paused partitions due to backpressure" in text
        resumed = "Resumed partitions after backpressure" in text
        passed = mid < 6 and bool(finished) and bool(offsets) and paused \
            and resumed and no_rebalance(text)
        record("BP-KAF-01", passed,
               f"handledAt2s={mid}/6 finished={bool(finished)} offsets={bool(offsets)} "
               f"paused={paused} resumed={resumed} noRebalance={no_rebalance(text)}")
    finally:
        stop_app(proc)
        delete_topic(topic)


def bp_kaf_02():
    topic, group = f"{TOPIC}-02", f"{GROUP}-02"
    create_topic(topic)
    proc, log_path = start_app(
        "bp-kaf-02", topic, group, 4, 8,
        ["--event-flow.dispatcher.thread-pool.concurrency-limit=4"])
    try:
        event_ids = publish_with_gap(8, 1000, 0.2)
        finished = wait_until(lambda: external_done(event_ids) == 8, 40)
        offsets = wait_until(lambda: committed_sum(group) >= 8, 20)
        text = log_text(log_path)
        paused = "Paused partitions due to backpressure" in text
        resumed = "Resumed partitions after backpressure" in text
        passed = bool(finished) and bool(offsets) and paused and resumed \
            and no_rebalance(text)
        record("BP-KAF-02", passed,
               f"finished={bool(finished)} offsets={bool(offsets)} paused={paused} "
               f"resumed={resumed} noRebalance={no_rebalance(text)} "
               f"(dispatcher BLOCK + Kafka pause regression)")
    finally:
        stop_app(proc)
        delete_topic(topic)


def bp_kaf_03():
    topic, group = f"{TOPIC}-03", f"{GROUP}-03"
    create_topic(topic)
    proc, log_path = start_app(
        "bp-kaf-03", topic, group, 100, 200,
        ["--event-flow.dispatcher.thread-pool.concurrency-limit=1",
         "--event-flow.dispatcher.thread-pool.overload-policy=reject"])
    try:
        event_ids = publish_with_gap(4, 1500, 0.2)
        time.sleep(6)
        first = external_done(event_ids)
        time.sleep(3)
        second = external_done(event_ids)
        text = log_text(log_path)
        passed = first == 1 and second == 1 and no_rebalance(text)
        record("BP-KAF-03", passed,
               f"handledAt6s={first}/4 handledAt9s={second}/4 noRebalance={no_rebalance(text)} "
               f"(REJECT: poll loop not blocked, no local-retry amplification)")
    finally:
        stop_app(proc)
        delete_topic(topic)


# --------------------------------------------------------------------------- main

def main():
    ensure_run_dirs()
    transport_wiring, overload_policy = library_capabilities(JAR)
    print(f"library capabilities: transportWiring={transport_wiring} "
          f"overloadPolicy={overload_policy}")
    try:
        bp_kaf_01()
        bp_kaf_02()
        if transport_wiring and overload_policy:
            bp_kaf_03()
        else:
            record_blocked("BP-KAF-03", POLICY_MISSING)
    finally:
        results_path = os.path.join(RUN, "results", "kafka-backpressure.tsv")
        with open(results_path, "w", encoding="utf-8") as f:
            for scenario, verdict, detail in sorted(RESULTS):
                f.write(f"{scenario}\t{verdict}\t{detail}\n")
        print(f"results: {results_path}")


if __name__ == "__main__":
    main()
