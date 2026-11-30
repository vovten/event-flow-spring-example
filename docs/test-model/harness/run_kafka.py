import json
import os
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "docs/test-model/runs/2026-11-29_21-39_full-run")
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


def main():
    code, body = post_order("broadcast", "bcast")
    order_id = json.loads(body)["id"] if code == 200 else None
    time.sleep(3)
    per = []
    for p in (0, 1, 2):
        per.append(sum(1 for line in drain(TOPIC, p) if f'"orderId":{order_id}' in line))
    processed = log_count(f"BroadCastOrderCreatedEvent with ID={order_id} processed")
    ok = code == 200 and per == [1, 1, 1] and processed == 1
    record("API-06/KAF-05", ok, f"http={code} per_partition={per} listener_processed={processed}")

    code, body = post_order("default", "key")
    order_id = json.loads(body)["id"] if code == 200 else None
    time.sleep(2)
    lines = drain(TOPIC)
    keys = [ln.split("\t")[0] for ln in lines if ln.split("\t")[2].find(f'"orderId":{order_id}') >= 0]
    ok = code == 200 and f"custom-{order_id}" in keys
    record("KAF-09", ok, f"http={code} keys={keys}")

    with open(os.path.join(RUN, "results", "kafka-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
