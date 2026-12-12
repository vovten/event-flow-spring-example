import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
TOPIC, GROUP, TS = open("/tmp/evf_pub").read().split()
TABLE = f"event_store_pub_{TS}"
B = "http://localhost:8080"
PFX = str(int(time.time())) + "-"
RESULTS = []


def req(m, p):
    r = urllib.request.Request(B + p, method=m)
    try:
        with urllib.request.urlopen(r, timeout=40) as x:
            return x.status, x.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def state():
    return json.loads(req("GET", "/api/fixture/state")[1])


def wait_state(key, expected, timeout=25):
    end = time.time() + timeout
    last = None
    while time.time() < end:
        last = state().get(key)
        if last == expected:
            return True
        time.sleep(0.5)
    return last == expected


def db(q):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", q], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def kafka_count(marker):
    # kcat -p all is unreliable in this environment: read partitions explicitly.
    total = 0
    for part in ("0", "1", "2"):
        p = subprocess.run(["kcat", "-C", "-b", "localhost:9092", "-t", TOPIC, "-p", part,
                            "-o", "beginning", "-e", "-q", "-f", "%s\n"],
                           capture_output=True, timeout=60)
        total += p.stdout.decode("utf-8", "ignore").count(f'"marker":"{marker}"')
    return total


def wait_kafka(marker, expected, timeout=25):
    end = time.time() + timeout
    last = None
    while time.time() < end:
        last = kafka_count(marker)
        if last == expected:
            return True
        time.sleep(1)
    return last == expected


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def main():
    req("POST", "/api/fixture/reset")

    m1 = PFX + "p01"
    req("POST", f"/api/fixture/publish/direct?marker={m1}")
    record("PUB-01", wait_state(f"count:{m1}", 1), m1)

    m2 = PFX + "p02"
    req("POST", f"/api/fixture/publish/pojo?marker={m2}")
    row = db(f"select status from {TABLE} where payload like '%{m2}%' limit 1;")
    record("PUB-02", wait_state(f"pojo:{m2}", 1) and row != "", f"row={row}")

    m3 = PFX + "p03"
    pid = str(uuid.uuid4())
    req("POST", f"/api/fixture/publish/pojo-process?marker={m3}&processId={pid}")
    stored_pid = db(f"select process_id from {TABLE} where payload like '%{m3}%' limit 1;")
    record("PUB-03", stored_pid == pid, f"process_id={stored_pid}")

    m4 = PFX + "p04"
    pid4 = str(uuid.uuid4())
    req("POST", f"/api/fixture/publish/prepare?marker={m4}&processId={pid4}&metadata=meta")
    row = db(f"select payload from {TABLE} where payload like '%{m4}%' limit 1;")
    record("PUB-04", '"fixture":"meta"' in row and pid4 in db(
        f"select process_id from {TABLE} where payload like '%{m4}%' limit 1;"), row[:100])

    eid = str(uuid.uuid4())
    m5 = PFX + "p05"
    req("POST", f"/api/fixture/publish/with-event-id?eventId={eid}&marker={m5}")
    row = db(f"select event_id,status from {TABLE} where event_id='{eid}';")
    record("PUB-05", row.startswith(eid) and row.endswith("H"), row)

    m6 = PFX + "p06"
    req("POST", f"/api/fixture/publish/envelope?marker={m6}")
    record("PUB-06", wait_state(f"count:{m6}", 1), m6)

    m7 = PFX + "p07"
    req("POST", f"/api/fixture/publish/annotated?marker={m7}")
    record("PUB-07", wait_state(f"annotated:{m7}", 1) and wait_kafka(m7, 1),
           f"kafka={kafka_count(m7)}")

    m8 = PFX + "p08"
    req("POST", f"/api/fixture/publish/traceable?marker={m8}")
    record("PUB-08", wait_state(f"traceable:{m8}", 1), m8)

    m9 = PFX + "p09"
    req("POST", f"/api/fixture/publish/with-channels?marker={m9}&channels=internal")
    record("PUB-09", wait_state(f"count:{m9}", 1) and wait_kafka(m9, 0),
           f"kafka={kafka_count(m9)}")

    m10 = PFX + "p10"
    req("POST", f"/api/fixture/publish/with-channels?marker={m10}&channels=external")
    record("PUB-10", wait_state(f"count:{m10}", 1) and wait_kafka(m10, 1),
           f"kafka={kafka_count(m10)}")

    m11 = PFX + "p11"
    req("POST", f"/api/fixture/publish/with-channels?marker={m11}&channels=broadcast")
    record("PUB-11", wait_state(f"count:{m11}", 1) and wait_kafka(m11, 3),
           f"kafka={kafka_count(m11)}")

    m12 = PFX + "p12"
    req("POST", f"/api/fixture/publish/all-channels?marker={m12}")
    record("PUB-12", wait_state(f"all:{m12}", 1) and wait_kafka(m12, 4),
           f"kafka={kafka_count(m12)}")

    m13 = PFX + "p13"
    req("POST", f"/api/fixture/publish/with-occurred-at?marker={m13}&occurredAt=2020-01-02T03:04:05Z")
    row = db(f"select payload from {TABLE} where payload like '%{m13}%' limit 1;")
    record("PUB-13", "2020-01-02T03:04:05Z" in row, row[:120])

    m14 = PFX + "p14"
    req("POST", f"/api/fixture/dispatch?marker={m14}")
    row = db(f"select count(*) from {TABLE} where payload like '%{m14}%';")
    record("PUB-14", wait_state(f"count:{m14}", 1) and row == "0", f"persisted={row}")

    eid2 = str(uuid.uuid4())
    m15 = PFX + "p15"
    req("POST", f"/api/fixture/publish/with-event-id?eventId={eid2}&marker={m15}")
    time.sleep(1)
    req("POST", f"/api/fixture/publish/with-event-id?eventId={eid2}&marker={m15}")
    record("PUB-15", wait_state(f"count:{m15}", 1), m15)

    with open(os.path.join(RUN, "results", "publication-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
