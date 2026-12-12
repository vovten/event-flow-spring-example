"""RT-D-10 full cycle with idempotency disabled.

The duplicate-protection dispatcher skips re-dispatch of a cached eventId
(deviation noted in the report); with idempotency off the manual retry
completes the full cycle: DEAD -> /retry -> NEW -> pickup -> HANDLED.
"""
import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
TS = str(int(time.time()))
TABLE = f"event_store_rtd10_{TS}"
RETRY = f"event_retry_rtd10_{TS}"
LOG = os.path.join(RUN, "logs", "app-rtd10-idemoff.log")
BASE = "http://localhost:8080"


def http(method, path):
    req = urllib.request.Request(BASE + path, method=method)
    try:
        with urllib.request.urlopen(req, timeout=40) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def db(sql):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", sql], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def main():
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--spring.profiles.active=durable,fixtures",
           "--spring.config.additional-location=file:/tmp/evf-local-only.yaml",
           "--event-flow.dispatcher.idempotent.enabled=false",
           f"--event-flow.publisher.lifecycle.store.table-name={TABLE}",
           f"--event-flow.publisher.lifecycle.retry.table-name={RETRY}",
           "--event-flow.publisher.lifecycle.retry.interval=1s",
           "--event-flow.publisher.lifecycle.retry.ack-timeout=3s",
           "--event-flow.publisher.lifecycle.retry.processing.enabled=true",
           "--event-flow.publisher.lifecycle.cleanup.enabled=false",
           "--logging.level.io.github.vovten.eventflow=DEBUG",
           f"--logging.file.name={LOG}"]
    out = open(LOG, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, cwd=".", stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    end = time.time() + 60
    while time.time() < end:
        text = open(LOG, encoding="utf-8", errors="ignore").read()
        if "Started EventFlowApplication" in text:
            break
        if "APPLICATION FAILED TO START" in text:
            raise RuntimeError("app failed: " + text[-500:])
        time.sleep(1)
    try:
        code, body = http("POST", "/api/fixture/events/count?marker=rtd10b")
        eid = json.loads(body)["eventId"]
        deadline = time.time() + 30
        while time.time() < deadline:
            if db(f"select status from {TABLE} where event_id='{eid}';") == "H":
                break
            time.sleep(0.5)
        db(f"update {TABLE} set status='D', retry_count=4 where event_id='{eid}';")
        db(f"insert into {RETRY} (event_id, service, retry_kind, attempt, state, reason, next_attempt_at, "
           f"created_at, updated_at) values ('{eid}', 'my-microservice', 'PROCESSING', 4, 'DEAD', "
           f"'HANDLER_FAILED', now(), now(), now());")
        code, body = http("POST", f"/api/retry-tests/{eid}/retry")
        intermediate = ""
        deadline = time.time() + 8
        while time.time() < deadline:
            intermediate = db(f"select status,retry_count from {TABLE} where event_id='{eid}';")
            row = db(f"select attempt,state from {RETRY} where event_id='{eid}';")
            if intermediate.startswith("N") and "PENDING" in row:
                break
            time.sleep(0.3)
        deadline = time.time() + 60
        final = row = ""
        while time.time() < deadline:
            final = db(f"select status,retry_count from {TABLE} where event_id='{eid}';")
            row = db(f"select attempt,state from {RETRY} where event_id='{eid}';")
            if final[:1] in ("H", "D"):
                break
            time.sleep(1)
        ok = (code == 200 and "scheduled for manual retry" in body
              and final.startswith("H|4") and row == ""
              and (intermediate.startswith("N|4") or final.startswith("H|4")))
        status = "PASS" if ok else "FAIL"
        detail = (f"http={code} intermediate='{intermediate}' final='{final}' "
                  f"row_after='{row}'")
        # A supporting run, not a second verdict: RT-D-10 is owned by
        # run_stage_b2.py (durable profile, idempotency on). This script
        # corroborates the full retry cycle under idempotency off, so it writes
        # `*.support.tsv`: validate_results.py keeps it out of the verdict
        # counts and only checks that it agrees with the owning row.
        with open(os.path.join(RUN, "results", "rtd10-idemoff.support.tsv"),
                  "w", encoding="utf-8") as f:
            f.write(f"RT-D-10\t{status}\t{detail} (support: idempotency off)\n")
        print(f"RT-D-10\t{status}\t{detail} (support: idempotency off)")
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    main()
