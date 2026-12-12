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
    while time.time() < end:
        if state().get(key) == expected:
            return True
        time.sleep(0.5)
    return False


def db(q):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", q], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def kafka_lines(marker):
    out = []
    for part in ("0", "1", "2"):
        p = subprocess.run(["kcat", "-C", "-b", "localhost:9092", "-t", TOPIC, "-p", part,
                            "-o", "-5000", "-e", "-q", "-f", "%k|%p|%s\n"],
                           capture_output=True, timeout=60)
        for line in p.stdout.decode("utf-8", "ignore").splitlines():
            if marker in line:
                out.append(line)
    return out


def wait_kafka(marker, expected, timeout=25):
    end = time.time() + timeout
    while time.time() < end:
        if len(kafka_lines(marker)) == expected:
            return True
        time.sleep(1)
    return False


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def main():
    req("POST", "/api/fixture/reset")

    def publish(path):
        marker = PFX + path.split("?")[1].split("&")[0].split("=")[1]
        return marker

    # ENV-01
    m = PFX + "e01"
    req("POST", f"/api/fixture/publish/envelope?marker={m}")
    record("ENV-01", wait_state(f"count:{m}", 1), m)

    # ENV-02
    eid = str(uuid.uuid4()); m = PFX + "e02"
    req("POST", f"/api/fixture/publish/envelope/event-id?eventId={eid}&marker={m}")
    row = db(f"select event_id from {TABLE} where event_id='{eid}';")
    record("ENV-02", row == eid, row)

    # ENV-03
    pid = str(uuid.uuid4()); m = PFX + "e03"
    req("POST", f"/api/fixture/publish/envelope/process?processId={pid}&marker={m}")
    stored = db(f"select process_id from {TABLE} where payload like '%{m}%' limit 1;")
    record("ENV-03", stored == pid, stored)

    # ENV-04
    eid = str(uuid.uuid4()); pid = str(uuid.uuid4()); m = PFX + "e04"
    req("POST", f"/api/fixture/publish/envelope/event-process?eventId={eid}&processId={pid}&marker={m}")
    row = db(f"select event_id,process_id from {TABLE} where event_id='{eid}';")
    record("ENV-04", row == f"{eid}|{pid}", row)

    # ENV-05
    m = PFX + "e05"
    req("POST", f"/api/fixture/publish/envelope/channels?marker={m}&channels=external")
    record("ENV-05", wait_state(f"count:{m}", 1) and wait_kafka(m, 1),
           f"kafka={len(kafka_lines(m))}")

    # ENV-06
    pid = str(uuid.uuid4()); m = PFX + "e06"
    req("POST", f"/api/fixture/publish/envelope/metadata?marker={m}&processId={pid}&metadata=envmeta")
    row = db(f"select payload from {TABLE} where payload like '%{m}%' limit 1;")
    record("ENV-06", '"fixture":"envmeta"' in row and pid in db(
        f"select process_id from {TABLE} where payload like '%{m}%' limit 1;"), row[:120])

    # ENV-07
    m = PFX + "e07"
    req("POST", f"/api/fixture/publish/envelope/pojo?marker={m}")
    row = db(f"select payload from {TABLE} where payload like '%{m}%' limit 1;")
    record("ENV-07", wait_state(f"pojo:{m}", 1) and "PojoCountPayload" in row, row[:120])

    # ENV-08
    m = PFX + "e08"
    req("POST", f"/api/fixture/publish/envelope/annotated?marker={m}")
    record("ENV-08", wait_state(f"annotated:{m}", 1) and wait_kafka(m, 1),
           f"kafka={len(kafka_lines(m))}")

    # ENV-09
    m = PFX + "e09"
    req("POST", f"/api/fixture/publish/envelope/channels?marker={m}&channels=internal")
    record("ENV-09", wait_state(f"count:{m}", 1) and len(kafka_lines(m)) == 0,
           f"kafka={len(kafka_lines(m))}")

    # ENV-10
    m = PFX + "e10"
    req("POST", f"/api/fixture/publish/envelope/channels?marker={m}&channels=broadcast")
    record("ENV-10", wait_state(f"count:{m}", 1) and wait_kafka(m, 3),
           f"kafka={len(kafka_lines(m))}")

    # SER-01: myJson Envelope roundtrip
    m = PFX + "s01"; pid = str(uuid.uuid4())
    c, b = req("POST", f"/api/fixture/serialization/roundtrip?marker={m}&processId={pid}&metadata=ser")
    d = json.loads(b) if c == 200 else {}
    record("SER2-01", c == 200 and d.get("firstByte") == "0x7b" and d.get("detected") == "json"
           and d.get("payloadClass", "").endswith("CountEvent") and d.get("processId") == pid
           and d.get("metadata", {}).get("fixture") == "ser", str(d)[:160])

    # SER-02: POJO roundtrip
    m = PFX + "s02"
    c, b = req("POST", f"/api/fixture/serialization/roundtrip-pojo?marker={m}")
    d = json.loads(b) if c == 200 else {}
    record("SER2-02", c == 200 and d.get("firstByte") == "0x7b"
           and d.get("payloadClass", "").endswith("PojoCountPayload"), str(d)[:120])

    # SER-03: annotated payload roundtrip resolves annotation channels
    m = PFX + "s03"
    c, b = req("POST", f"/api/fixture/serialization/roundtrip-annotated?marker={m}")
    d = json.loads(b) if c == 200 else {}
    record("SER2-03", c == 200 and d.get("payloadClass", "").endswith("AnnotatedCountEvent")
           and "InternalEventChannel" in d.get("channels", [])
           and "ExternalEventChannel" in d.get("channels", []), str(d)[:140])

    # SER-04: explicit channels are not serialized; payload channels win
    m = PFX + "s04"
    c, b = req("POST", f"/api/fixture/serialization/roundtrip?marker={m}&channels=external")
    d = json.loads(b) if c == 200 else {}
    record("SER2-04", c == 200 and d.get("channels") == ["InternalEventChannel"],
           str(d.get("channels")))

    # KEY-01..04 direct resolver
    c, b = req("GET", "/api/fixture/key?type=external&orderId=42")
    d = json.loads(b) if c == 200 else {}
    record("KEY-01", d.get("key") == "custom-42", str(d))
    c, b = req("GET", "/api/fixture/key?type=external-null")
    d = json.loads(b) if c == 200 else {}
    record("KEY-02", d.get("key") == "null", str(d))
    c, b = req("GET", "/api/fixture/key?type=count")
    d = json.loads(b) if c == 200 else {}
    record("KEY-03", d.get("key") == "null", str(d))
    c, b = req("GET", "/api/fixture/key?type=annotated")
    d = json.loads(b) if c == 200 else {}
    record("KEY-04", d.get("key") == "null", str(d))

    # KEY-05: real Kafka key
    m = PFX + "k05"
    req("POST", f"/api/fixture/publish/external?orderId=4242&marker={m}")
    ok = False
    end = time.time() + 20
    while time.time() < end:
        lines = [ln for ln in kafka_lines(m) if ln.startswith("custom-4242|")]
        if lines:
            ok = True
            break
        time.sleep(1)
    record("KEY-05", ok, str(lines[:1]))

    # KEY-06: same key -> same partition
    m1 = PFX + "k06a"; m2 = PFX + "k06b"
    req("POST", f"/api/fixture/publish/external?orderId=5151&marker={m1}")
    req("POST", f"/api/fixture/publish/external?orderId=5151&marker={m2}")
    time.sleep(5)
    l1 = [ln for ln in kafka_lines(m1) if ln.startswith("custom-5151|")]
    l2 = [ln for ln in kafka_lines(m2) if ln.startswith("custom-5151|")]
    p1 = {ln.split("|")[1] for ln in l1}
    p2 = {ln.split("|")[1] for ln in l2}
    record("KEY-06", bool(p1) and p1 == p2, f"{p1} vs {p2}")

    with open(os.path.join(RUN, "results", "env-ser-key-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
