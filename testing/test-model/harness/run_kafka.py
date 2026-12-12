"""KAF-05 (broadcast reaches every partition once) + KAF-09 (custom key resolver).

Own lifecycle: earlier versions of this script silently assumed "somebody else
already has the app running on 8081" and died with `ConnectionRefusedError`
when run standalone — a harness defect, not a scenario failure. It now starts
its own instance on its own port, with its own tables, and waits for
`Started EventFlowApplication` + `/actuator/health`.

KAF-05 is emitted here alone: the app-side broadcast checks are API-06 and are
owned by run_api.py. (Emitting the combined ID `API-06/KAF-05` here gave API-06
two verdicts from two scripts.)
"""
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lib_kafka_topic import ensure_topic  # noqa: E402

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
PORT = 8081
TS = time.strftime("%Y%m%d%H%M%S")
BASE = f"http://localhost:{PORT}"
# Own topic per run. The shared topic still carries messages from earlier runs,
# and order ids restart at 1 in every fresh instance, so the oracle counted
# foreign `"orderId":1` records ([3,2,1] instead of [1,1,1]) and the consumer
# replayed a stale event at startup (listener_processed=2). Auto-creation gives
# 3 partitions, matching the broadcast expectations.
TOPIC = os.environ.get("EVF_KAF05_TOPIC", f"evf-kaf05-{TS}")
LOG = os.path.join(RUN, "logs", "kafka-isolated.log")
RESULTS = []


def http(method, path, body=None):
    data = body.encode() if isinstance(body, str) else body
    headers = {"Content-Type": "application/json"} if data else {}
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:  # noqa: BLE001
        return -1, repr(e)


def post_order(scenario, product="p"):
    body = json.dumps({"customerName": "K", "product": product, "quantity": 1, "price": 1.0})
    return http("POST", "/api/orders/createOrder?scenario=" + scenario, body)


def drain(topic, partition=None, count=200):
    # kcat -p all is unreliable here: iterate partitions explicitly.
    lines = []
    parts = [partition] if partition is not None else [0, 1, 2]
    for part in parts:
        cmd = ["kcat", "-C", "-b", "localhost:9092", "-t", topic, "-p", str(part),
               "-o", f"-{count}", "-e", "-q", "-f", "%k\t%p\t%s\n"]
        p = subprocess.run(cmd, capture_output=True, timeout=30)
        lines.extend(p.stdout.decode("utf-8", "ignore").splitlines())
    return lines


def log_count(needle):
    try:
        with open(LOG, encoding="utf-8", errors="ignore") as f:
            return f.read().count(needle)
    except FileNotFoundError:
        return 0


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def start():
    # KAF-05 needs 3 partitions ("3 records, 1 processing, 2 duplicates").
    # Broker auto-creation makes 1, so the topic is created explicitly.
    ensure_topic(TOPIC, 3)
    group = f"evf-kafka09-{TS}"
    env = dict(os.environ, EVF_TOPIC=TOPIC, EVF_GROUP=group)
    open(LOG, "w", encoding="utf-8").close()
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           f"--server.port={PORT}",
           "--spring.profiles.active=fixtures",
           "--spring.config.additional-location=file:/tmp/evf-isolated.yaml",
           "--logging.level.io.github.vovten.eventflow=DEBUG",
           f"--logging.file.name={LOG}",
           f"--event-flow.publisher.lifecycle.store.table-name=event_store_kaf05_{TS}",
           f"--event-flow.publisher.lifecycle.retry.table-name=event_retry_kaf05_{TS}",
           "--event-flow.publisher.lifecycle.cleanup.enabled=false"]
    proc = subprocess.Popen(cmd, cwd=".", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
                            start_new_session=True, env=env)
    deadline = time.time() + 90
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("app exited before start")
        try:
            text = open(LOG, encoding="utf-8", errors="ignore").read()
        except FileNotFoundError:
            text = ""
        if "APPLICATION FAILED TO START" in text:
            raise RuntimeError("app failed to start: " + text[-400:])
        if "Started EventFlowApplication" in text:
            for _ in range(20):
                try:
                    with urllib.request.urlopen(BASE + "/actuator/health", timeout=3) as r:
                        if r.status == 200:
                            return proc
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(1)
            return proc
        time.sleep(1)
    raise RuntimeError("start timeout on port " + str(PORT))


def stop(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=25)
        except subprocess.TimeoutExpired:
            proc.kill()


def main():
    proc = start()
    try:
        # KAF-05: one broadcast event -> exactly one copy per partition, listener once.
        code, body = post_order("broadcast", "bcast")
        order_id = json.loads(body)["id"] if code == 200 else None
        time.sleep(6)
        per = [sum(1 for line in drain(TOPIC, p) if f'"orderId":{order_id}' in line)
               for p in (0, 1, 2)]
        processed = log_count(f"BroadCastOrderCreatedEvent with ID={order_id} processed")
        ok = code == 200 and per == [1, 1, 1] and processed == 1
        record("KAF-05", ok,
               f"http={code} topic={TOPIC} per_partition={per} listener_processed={processed}")

        # KAF-09: custom key resolver -> key is `custom-<orderId>`.
        code, body = post_order("default", "key")
        order_id = json.loads(body)["id"] if code == 200 else None
        time.sleep(3)
        keys = [ln.split("\t")[0] for ln in drain(TOPIC)
                if len(ln.split("\t")) > 2 and f'"orderId":{order_id}' in ln.split("\t")[2]]
        ok = code == 200 and f"custom-{order_id}" in keys
        record("KAF-09", ok, f"http={code} keys={keys}")
    finally:
        stop(proc)

    with open(os.path.join(RUN, "results", "kafka-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS) - len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
