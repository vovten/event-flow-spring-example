import json
import os
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
BASE = "http://localhost:8080"
LOG = os.path.join(RUN, "logs", "api-default.log")
RESULTS = []


def db(sql):
    p = subprocess.run(
        ["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
         "-t", "-A", "-F", "|", "-c", sql],
        capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def http(method, path):
    req = urllib.request.Request(BASE + path, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def start(failures, policy, message):
    code, body = http("POST", f"/api/retry-tests?failures={failures}&policy={policy}&message={message}")
    return code, json.loads(body) if code == 200 else {"raw": body}


def wait_status(event_id, terminals=("H", "F", "D"), timeout=45):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        out = db(f"select status,retry_count from event_store where event_id='{event_id}';")
        if out:
            last = out
            if out.split("|")[0] in terminals:
                return out
        time.sleep(0.5)
    return last


def log_count(needle):
    try:
        with open(LOG, encoding="utf-8", errors="ignore") as f:
            return f.read().count(needle)
    except FileNotFoundError:
        return 0


def retry_rows(event_id):
    out = db(f"select count(*) from event_retry where event_id='{event_id}';")
    return int(out or 0)


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def scenario(sid, failures, policy, expected_status, expected_calls, expect_rows=0):
    code, resp = start(failures, policy, sid.lower())
    event_id = resp.get("eventId")
    test_id = resp.get("testId")
    status_row = wait_status(event_id) if event_id else None
    calls = log_count(f"testId={test_id} invocation=")
    rows = retry_rows(event_id) if event_id else -1
    ok = (code == 200 and status_row and status_row.split("|")[0] == expected_status
          and calls == expected_calls and rows == expect_rows)
    record(sid, bool(ok), f"http={code} status_row={status_row} calls={calls} retry_rows={rows}")
    return resp


def main():
    scenario("RT-L-01", 0, "default", "H", 1)
    scenario("RT-L-02", 2, "default", "H", 3)
    scenario("RT-L-03", -1, "default", "F", 4)
    scenario("RT-L-04", 2, "method", "H", 3)
    scenario("RT-L-05", 2, "type", "H", 3)
    scenario("RT-L-06", 2, "custom", "H", 3)

    with open(os.path.join(RUN, "results", "retry-local-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
