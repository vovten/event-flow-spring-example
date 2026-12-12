import json
import os
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
BASE = "http://localhost:8080"
LOG = os.path.join(RUN, "logs", "durable.log")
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


def wait_state(event_id, timeout=90):
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        out = db(f"select status,retry_count from event_store where event_id='{event_id}';")
        if out:
            last = out
            if out.split("|")[0] in ("H", "D"):
                return out
        time.sleep(1)
    return last


def retry_row(event_id):
    return db("select retry_kind,attempt,state,reason,policy_name from event_retry "
              f"where event_id='{event_id}' order by retry_kind;")


def log_count(test_id):
    try:
        with open(LOG, encoding="utf-8", errors="ignore") as f:
            return f.read().count(f"testId={test_id} invocation=")
    except FileNotFoundError:
        return 0


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def scenario(sid, failures, policy, status, calls, retry_count, row_contains):
    code, resp = start(failures, policy, sid.lower())
    event_id = resp.get("eventId")
    test_id = resp.get("testId")
    state = wait_state(event_id) if event_id else ""
    row = retry_row(event_id) if event_id else ""
    n_calls = log_count(test_id)
    status_token = state.split("|")[0] if state else ""
    retry_token = state.split("|")[1] if state and "|" in state else ""
    ok = (code == 200 and status_token == status and n_calls == calls
          and retry_token == str(retry_count) and row_contains in row)
    record(sid, bool(ok),
           f"http={code} state={state} calls={n_calls} retry_row='{row}'")


def main():
    scenario("RT-D-01", 2, "default", "H", 3, 2, "")
    scenario("RT-D-02", -1, "default", "D", 5, 4, "DEAD|HANDLER_FAILED")
    scenario("RT-D-03", 3, "type", "H", 4, 1, "")
    scenario("RT-D-04", 3, "custom", "H", 4, 1, "")

    with open(os.path.join(RUN, "results", "retry-durable-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
