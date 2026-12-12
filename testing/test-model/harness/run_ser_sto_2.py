import json
import os
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
BASE = "http://localhost:8081"
TOPIC = open("/tmp/evf_rerun2_topic").read().strip()
TS = open("/tmp/evf_rerun2_ts").read().strip()
TABLE = f"event_store_rerun2_{TS}"
LOG = os.path.join(RUN, "logs", "kafka-isolated.log")
RESULTS = []


def db(sql):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", sql], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def http(method, path, body=None, ctype="application/json", timeout=40):
    data = body.encode() if isinstance(body, str) else body
    headers = {} if ctype is None else {"Content-Type": ctype}
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:  # noqa: BLE001
        return -1, repr(e)


def produce(data, partition=None):
    cmd = ["kcat", "-P", "-b", "localhost:9092", "-t", TOPIC]
    if partition is not None:
        cmd += ["-p", str(partition)]
    payload = data.encode() if isinstance(data, str) else data
    subprocess.run(cmd, input=payload, check=True, timeout=30)


def wait_log(needle, timeout=20):
    deadline = time.time() + timeout
    while time.time() < deadline:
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


def post_order(scenario, product="p"):
    body = json.dumps({"customerName": "s", "product": product, "quantity": 1, "price": 1.0})
    return http("POST", "/api/orders/createOrder?scenario=" + scenario, body)


def row_by_order(order_id):
    out = db(f"select event_id,event_type,status,payload from {TABLE} "
             f"where payload like '%\"orderId\":{order_id}%' order by created_at desc limit 1;")
    return out.split("|", 3) if out else None


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def main():
    # SER-05
    produce(b"\x09\x7b\x7d", partition=0)
    ok5 = wait_log("Unknown serializer code: 9")
    alive = http("GET", "/api/retry-tests/00000000-0000-0000-0000-000000000000")[0] == 404
    record("SER-05", ok5 and alive, f"unknown_code_log={ok5} alive={alive}")

    # SER-06
    produce('{"@class":"java.lang.Runtime","exec":"id"}', partition=0)
    text = log_text()
    rejected = any(s in text for s in ("InvalidTypeIdException", "Could not resolve type id",
                                       "not allowed", "SerializationException"))
    record("SER-06", rejected, f"unsafe_type_rejected={rejected}")

    # SER-07
    ok7 = True
    details = []
    for scenario, expected in [("domain", "DomainOrderEvent"), ("domain-legacy", "DomainOrderEvent"),
                               ("envelope-domain", "EnvelopeDomainOrderEvent"),
                               ("raw-external", "ExternalOrderCreatedEvent")]:
        code, body = post_order(scenario, scenario)
        oid = json.loads(body)["id"] if code == 200 else None
        row = row_by_order(oid + 1 if scenario == "domain-legacy" else oid) if oid else None
        good = code == 200 and row and row[2] == "U" and row[1] == expected
        ok7 = ok7 and good
        details.append(f"{scenario}:{code}/{row[2] if row else '-'}")
    record("SER-07", ok7, " ".join(details))

    # SER-08
    code, body = post_order("raw-external", "raw")
    oid = json.loads(body)["id"] if code == 200 else None
    row = row_by_order(oid) if oid else None
    ok8 = bool(code == 200 and row and '"orderId"' in row[3] and row[2] == "U")
    record("SER-08", ok8, f"http={code} payload_ok={bool(row)}")

    # SER-09: 2 MB payload
    big = "A" * 2_000_000
    code, body = post_order("default", big)
    text = log_text()
    bounded = any(s in text for s in ("max.request.size", "RecordTooLarge", "too large", "exceeds"))
    record("SER-09", code != -1 and bounded, f"http={code} bounded_error={bounded}")

    # SER-10: unicode/escape roundtrip through retry event
    msg = 'ё "quoted" \\ backslash\nnewline'
    code, body = http("POST", "/api/retry-tests?failures=0&policy=default&message="
                      + urllib.parse.quote(msg))
    resp = json.loads(body) if code == 200 else {}
    eid = resp.get("eventId")
    if eid:
        for _ in range(40):
            st = db(f"select status from {TABLE} where event_id='{eid}';")
            if st in ("H", "F", "D"):
                break
            time.sleep(0.5)
        payload = db(f"select payload from {TABLE} where event_id='{eid}';")
        ok10 = "ё" in payload and "quoted" in payload and "backslash" in payload and "newline" in payload
    else:
        ok10 = False
    record("SER-10", ok10, f"http={code} unicode_ok={ok10}")

    # SER-12: unknown field
    code, body = http("POST", "/api/orders/createOrder",
                      json.dumps({"customerName": "u", "product": "p", "quantity": 1,
                                  "price": 1.0, "unknown": "x"}))
    record("SER-12", code in (200, 400), f"http={code}")

    # SER-13: two envelope-domain events
    ok13 = True
    for _ in range(2):
        code, body = post_order("envelope-domain", "env")
        oid = json.loads(body)["id"] if code == 200 else None
        row = row_by_order(oid) if oid else None
        ok13 = ok13 and code == 200 and row and row[2] == "U"
    record("SER-13", ok13, "two envelope events persisted as U")

    # STO-05 types
    types = db(f"select pg_typeof(payload), pg_typeof(created_at) from {TABLE} limit 1;")
    record("STO-05", "text|timestamp" in types, f"types={types}")

    # STO-06 SQL injection path
    inj = "x' OR '1'='1"
    code, body = http("GET", "/api/retry-tests/" + urllib.parse.quote(inj, safe=""))
    record("STO-06", code in (400, 404), f"http={code}")

    # STO-07 rollback: no new row on null metadata
    before = int(db(f"select count(*) from {TABLE};") or 0)
    code, body = http("POST", "/api/orders/createOrder?scenario=default",
                      json.dumps({"customerName": "n", "product": None, "quantity": 1, "price": 1.0}))
    time.sleep(1)
    after = int(db(f"select count(*) from {TABLE};") or 0)
    record("STO-07", code >= 400 and after == before, f"http={code} delta={after-before}")

    # STO-09 retry_count non-negative
    vals = db(f"select coalesce(min(retry_count),0), coalesce(max(retry_count),0) from {TABLE};")
    lo, hi = (int(x) for x in vals.split("|")) if vals else (0, 0)
    record("STO-09", lo >= 0, f"min={lo} max={hi}")

    with open(os.path.join(RUN, "results", "ser-sto2-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
