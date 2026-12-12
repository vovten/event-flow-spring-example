import json
import os
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
B = "http://localhost:8080"
RESULTS = []


def req(m, p):
    r = urllib.request.Request(B + p, method=m)
    try:
        with urllib.request.urlopen(r, timeout=40) as x:
            return x.status, x.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def store(eid):
    return json.loads(req("GET", "/api/fixture/store/" + eid)[1])


def state():
    return json.loads(req("GET", "/api/fixture/state")[1])


def wait_status(eid, wanted, timeout=45):
    end = time.time() + timeout
    last = {}
    while time.time() < end:
        last = store(eid)
        if last.get("status") in wanted:
            return last
        time.sleep(0.5)
    return last


def publish(path):
    body = json.loads(req("POST", path)[1])
    return body["eventId"]


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def main():
    c, b = req("GET", "/api/fixture/registry/count")
    record("CORE-01", c == 200 and "FixtureListeners" in b, b)

    c, b = req("GET", "/api/fixture/registry/domain")
    handlers = json.loads(b) if c == 200 else []
    record("CORE-02", c == 200 and len(handlers) >= 2, f"handlers={handlers}")

    c, b = req("GET", "/api/fixture/registry/multi-fail")
    handlers = json.loads(b) if c == 200 else []
    record("CORE-03", c == 200 and len(handlers) >= 2, f"handlers={handlers}")

    req("POST", "/api/fixture/reset")
    eid = publish("/api/fixture/events/multi-fail?failures=1")
    st = wait_status(eid, {"HANDLED", "FAILED", "DEAD"}, 60)
    s = state()
    ok = st["status"] == "HANDLED" and s.get(f"multiASuccess:{eid}") == 1 and s.get(f"multiBSuccess:{eid}") == 1
    record("CORE-04", ok, f"status={st['status']} state={s}")

    req("POST", "/api/fixture/reset")
    eid = publish("/api/fixture/events/partial-fail?failures=1")
    st = wait_status(eid, {"HANDLED", "FAILED", "DEAD"}, 60)
    s = state()
    ok = (st["status"] == "HANDLED" and s.get(f"partialHealthy:{eid}") == 1
          and s.get(f"partialFailingSuccess:{eid}") == 1)
    record("CORE-05", ok, f"status={st['status']} state={s}")

    eid = publish("/api/fixture/events/no-handler")
    st = wait_status(eid, {"HANDLED", "FAILED", "DEAD"}, 30)
    record("CORE-06", st["status"] == "DEAD" and "No handler" in st.get("errorDetails", ""),
           f"status={st['status']} error={st.get('errorDetails', '')[:60]}")

    wiring = json.loads(req("GET", "/api/fixture/wiring")[1])
    record("CORE-07", "TransactionalEventPublisher" in wiring["publisher"]
           or "EventLifecyclePublisher" in wiring["publisher"], wiring["publisher"])
    record("CORE-08", wiring["dispatcher"].endswith("EventLifecycleDispatcher"), wiring["dispatcher"])

    req("POST", "/api/fixture/reset")
    eid = publish("/api/fixture/events/count?marker=dup")
    wait_status(eid, {"HANDLED"}, 30)
    req("POST", f"/api/fixture/events/repeat?eventId={eid}&marker=dup&count=1")
    time.sleep(2)
    s = state()
    record("CORE-09", s.get("count:dup") == 1 and store(eid)["status"] == "HANDLED",
           f"count={s.get('count:dup')} status={store(eid)['status']}")

    eid = publish("/api/fixture/events/seed?status=NEW")
    req("POST", f"/api/fixture/acks/accepted?eventId={eid}")
    time.sleep(1)
    accepted = store(eid)["status"]
    req("POST", f"/api/fixture/acks/success?eventId={eid}")
    time.sleep(1)
    handled = store(eid)["status"]
    record("CORE-10", accepted == "ACCEPTED" and handled == "HANDLED",
           f"accepted={accepted} handled={handled}")

    eid = publish("/api/fixture/events/seed?status=HANDLED")
    req("POST", f"/api/fixture/acks/failure?eventId={eid}&retryable=false")
    time.sleep(1)
    record("CORE-11", store(eid)["status"] == "HANDLED", store(eid)["status"])

    eid = publish("/api/fixture/events/seed?status=NEW")
    req("POST", f"/api/fixture/acks/success?eventId={eid}&service=other-service")
    time.sleep(1)
    record("CORE-12", store(eid)["status"] == "NEW", store(eid)["status"])

    eid = publish("/api/fixture/events/seed?status=NEW")
    req("POST", f"/api/fixture/acks/failure?eventId={eid}&retryable=false")
    time.sleep(1)
    record("CORE-13", store(eid)["status"] == "FAILED", store(eid)["status"])

    eid = publish("/api/fixture/events/seed?status=PUBLISHED")
    req("POST", f"/api/fixture/acks/no-handler?eventId={eid}")
    time.sleep(1)
    record("CORE-14", store(eid)["status"] == "DEAD", store(eid)["status"])

    req("POST", "/api/fixture/reset")
    eid = publish("/api/fixture/events/count?marker=terminal")
    wait_status(eid, {"HANDLED"}, 30)
    req("POST", f"/api/fixture/events/repeat?eventId={eid}&marker=terminal&count=1")
    time.sleep(2)
    s = state()
    record("CORE-15", store(eid)["status"] == "HANDLED" and s.get("count:terminal") == 1,
           f"status={store(eid)['status']} count={s.get('count:terminal')}")

    eid = publish("/api/fixture/events/slow?delayMs=3000")
    time.sleep(1)
    mid = store(eid)["status"]
    st = wait_status(eid, {"HANDLED", "FAILED", "DEAD"}, 20)
    record("CORE-16", mid == "ACCEPTED" and st["status"] == "HANDLED", f"mid={mid} final={st['status']}")

    eid = publish("/api/fixture/events/hang")
    time.sleep(2)
    mid = store(eid)["status"]
    req("POST", "/api/fixture/hang/release")
    st = wait_status(eid, {"HANDLED", "FAILED", "DEAD"}, 20)
    record("CORE-17", mid == "ACCEPTED" and st["status"] == "HANDLED", f"mid={mid} final={st['status']}")

    c, b = req("GET", "/actuator/health")
    health = json.loads(b) if c == 200 else {}
    record("CORE-19", c == 200 and health.get("status") == "UP", f"http={c} body={health}")

    c, _ = req("GET", "/actuator/metrics")
    record("CORE-20", c == 404, f"http={c} -> N/A (no custom metrics)")

    with open(os.path.join(RUN, "results", "core-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
