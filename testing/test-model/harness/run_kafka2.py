import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
BASE = "http://localhost:8081"
TOPIC = open("/tmp/evf_topic").read().strip()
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


def post_order(scenario="default", product="p"):
    body = json.dumps({"customerName": "K", "product": product, "quantity": 1, "price": 1.0})
    return http("POST", "/api/orders/createOrder?scenario=" + scenario, body)


def produce(data, partition=None):
    cmd = ["kcat", "-P", "-b", "localhost:9092", "-t", TOPIC]
    if partition is not None:
        cmd += ["-p", str(partition)]
    payload = data.encode() if isinstance(data, str) else data
    subprocess.run(cmd, input=payload, check=True, timeout=30)


def drain(partition, count=200, fmt="%s\n"):
    cmd = ["kcat", "-C", "-b", "localhost:9092", "-t", TOPIC, "-p", str(partition),
           "-o", f"-{count}", "-e", "-q", "-f", fmt]
    p = subprocess.run(cmd, capture_output=True, timeout=30)
    return [ln.decode("utf-8", "ignore") for ln in p.stdout.splitlines() if ln.strip()]


def log_text():
    try:
        with open(LOG, encoding="utf-8", errors="ignore") as f:
            return f.read()
    except FileNotFoundError:
        return ""


def wait_log(needle, timeout=20):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if needle in log_text():
            return True
        time.sleep(0.5)
    return False


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def main():
    # KAF-03: poison pill followed by a valid event.
    before = log_text().count("Failed to deserialize")
    produce(b"\x99\x88\x77\x66\x55\x44", partition=0)
    ok_poison = wait_log("Failed to deserialize", timeout=20)
    time.sleep(1)
    code, body = post_order("default", "after-poison")
    order_id = json.loads(body)["id"] if code == 200 else None
    ok_after = wait_log(f"ExternalOrderCreatedEvent with ID={order_id} processed", timeout=20)
    record("KAF-03", ok_poison and ok_after and code == 200,
           f"deserialize_error={ok_poison} after_poison_processed={ok_after} http={code}")

    # KAF-10: take a valid raw JSON Ex ternalOrderCreatedEvent record, change
    # eventId, produce it back. Seed a fresh external order so the topic always
    # has a suitable record (the topic may otherwise contain slow/failing events).
    post_order("default", "kaf10-seed")
    time.sleep(2)
    valid = None
    for p in (0, 1, 2):
        for line in drain(p, count=300):
            if ('"@class":"io.github.vovten.eventflow.event.Envelope"' in line
                    and "ExternalOrderCreatedEvent" in line and '"orderId":' in line):
                valid = line
                break
        if valid:
            break
    if valid is None:
        record("KAF-10", False, "no valid envelope record found")
    else:
        obj = json.loads(valid)
        obj["eventId"] = str(uuid.uuid4())
        if isinstance(obj.get("payload"), dict):
            obj["payload"]["eventId"] = str(uuid.uuid4())
        raw = json.dumps(obj, separators=(",", ":"))
        legacy_event_id = obj["eventId"]
        order = obj.get("payload", {}).get("orderId")
        produce(raw, partition=0)
        ok = (raw[0] == "{" and wait_log(f"ExternalOrderCreatedEvent with ID={order} processed", timeout=20))
        record("KAF-10", ok, f"first_byte=0x{ord(raw[0]):02x} orderId={order} eventId={legacy_event_id}")

    with open(os.path.join(RUN, "results", "kafka-legacy-poison-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
