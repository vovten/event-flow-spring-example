import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "docs/test-model/runs/2026-11-29_21-39_full-run")
TS = str(int(time.time()))
RESULTS = []


def db(sql):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", sql], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def http(method, path, body=None):
    data = body.encode() if isinstance(body, str) else body
    headers = {"Content-Type": "application/json"} if data else {}
    req = urllib.request.Request("http://localhost:8087" + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def start(log_name, table, retry_table, extra, yaml="/tmp/evf-local-only.yaml", profile="durable"):
    log = os.path.join(RUN, "logs", log_name)
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--server.port=8087", f"--spring.profiles.active={profile}",
           f"--spring.config.additional-location=file:{yaml}",
           f"--event-flow.publisher.lifecycle.store.table-name={table}",
           f"--event-flow.publisher.lifecycle.retry.table-name={retry_table}",
           "--logging.level.io.github.vovten.eventflow.dispatcher=DEBUG",
           "--logging.level.io.github.vovten.eventflow.lifecycle=DEBUG"] + extra
    out = open(log, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, cwd=".", stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    end = time.time() + 60
    while time.time() < end:
        text = open(log, encoding="utf-8", errors="ignore").read()
        if "Started EventFlowApplication" in text:
            return proc, log
        if "APPLICATION FAILED TO START" in text:
            raise RuntimeError("app failed: " + text[-800:])
        time.sleep(1)
    raise RuntimeError("start timeout")


def stop(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        t0 = time.time()
        proc.wait(timeout=15)
        return time.time() - t0
    return 0.0


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def main():
    # RT-DEL-01
    t1 = f"event_store_rdel1_{TS}"
    r1 = f"event_retry_rdel1_{TS}"
    args_a = ["--event-flow.dispatcher.enabled=false",
              "--event-flow.publisher.lifecycle.retry.delivery.max-retries=2",
              "--event-flow.publisher.lifecycle.retry.delivery.retry-delay=500ms",
              "--event-flow.publisher.lifecycle.retry.interval=1s",
              "--event-flow.publisher.lifecycle.retry.ack-timeout=3s"]
    proc, log = start("rdel1-phase-a.log", t1, r1, args_a, yaml="/tmp/evf-dispatcher-off.yaml")
    try:
        codes = []
        for _ in range(3):
            code, _ = http("POST", "/api/orders/createOrder?scenario=internal",
                           json.dumps({"customerName": "d", "product": "p", "quantity": 1, "price": 1.0}))
            codes.append(code)
        time.sleep(2)
        st = db(f"select status,count(*) from {t1} group by status order by status;")
        rows = db(f"select retry_kind,state,reason,attempt,count(*) from {r1} group by 1,2,3,4 order by 1;")
        okA = codes == [200, 200, 200] and "F|2" in st and "P|1" in st and "DELIVERY|PENDING|PUBLISH_FAILED|1|2" in rows
        record("RT-DEL-01A", okA, f"http={codes} statuses='{st}' rows='{rows}'")
        shutdown = stop(proc)
        record("RT-DEL-11", shutdown < 5.0, f"shutdown_seconds={shutdown:.2f} rows_preserved='{rows}'")
    finally:
        stop(proc)

    # Phase B
    proc, log = start("rdel1-phase-b.log", t1, r1, [
        "--event-flow.publisher.lifecycle.retry.delivery.max-retries=2",
        "--event-flow.publisher.lifecycle.retry.interval=1s",
        "--event-flow.publisher.lifecycle.retry.ack-timeout=5s",
    ])
    try:
        end = time.time() + 90
        st = rows = ""
        while time.time() < end:
            st = db(f"select status,count(*) from {t1} group by status order by status;")
            rows = db(f"select count(*) from {r1};")
            if "H|3" in st and rows == "0":
                break
            time.sleep(2)
        ok = "H|3" in st and rows == "0"
        record("RT-DEL-01B", ok, f"statuses='{st}' retry_rows={rows}")
    finally:
        stop(proc)

    # RT-DEL-03
    t3 = f"event_store_rdel3_{TS}"
    r3 = f"event_retry_rdel3_{TS}"
    proc, log = start("rdel3.log", t3, r3, [
        "--event-flow.dispatcher.enabled=false",
        "--event-flow.publisher.lifecycle.retry.interval=1s",
        "--event-flow.publisher.lifecycle.retry.ack-timeout=2s",
        "--event-flow.publisher.lifecycle.retry.delivery.max-retries=1",
    ], yaml="/tmp/evf-dispatcher-off.yaml")
    try:
        code, body = http("POST", "/api/retry-tests?failures=0&policy=default&message=rdel3")
        d = json.loads(body)
        eid = d["eventId"]
        end = time.time() + 40
        st = row = ""
        while time.time() < end:
            st = db(f"select status from {t3} where event_id='{eid}';")
            row = db(f"select attempt,state,reason from {r3} where event_id='{eid}' and retry_kind='DELIVERY';")
            if st == "D" and row.startswith("2|DEAD|CAP_EXCEEDED"):
                break
            time.sleep(1)
        ok = code == 200 and st == "D" and row.startswith("2|DEAD|CAP_EXCEEDED")
        record("RT-DEL-03", ok, f"status={st} row='{row}'")
    finally:
        stop(proc)

    # RT-DEL-02
    t2 = f"event_store_rdel2_{TS}"
    r2 = f"event_retry_rdel2_{TS}"
    proc, log = start("rdel2.log", t2, r2, [], yaml="/tmp/evf-badkafka.yaml")
    try:
        code, body = http("POST", "/api/orders/createOrder?scenario=default",
                          json.dumps({"customerName": "p", "product": "p", "quantity": 1, "price": 1.0}))
        oid = json.loads(body)["id"] if code == 200 else None
        time.sleep(5)
        st = db(f"select status from {t2} where payload like '%\"orderId\":{oid}%' order by created_at desc limit 1;")
        rows = db(f"select count(*) from {r2};")
        ok = code == 200 and st == "U" and rows in ("0", "")
        record("RT-DEL-02", ok, f"http={code} status={st} delivery_rows={rows}")
    finally:
        stop(proc)

    with open(os.path.join(RUN, "results", "rtdel-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
