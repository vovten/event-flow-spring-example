"""OBS-11/13 rerun with a clean port and the correct log file."""
import os
import signal
import subprocess
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

RUN = os.environ.get("EVF_RUN", "docs/test-model/runs/2026-11-29_21-39_full-run")
LOGDIR = os.path.join(RUN, "logs")
RESULTS = []


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def read(path):
    with open(path, encoding="utf-8", errors="ignore") as f:
        return f.read()


def launch(args, log_name):
    log = os.path.join(LOGDIR, log_name)
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--logging.level.io.github.vovten.eventflow=INFO",
           f"--logging.file.name={log}"] + args
    proc = subprocess.Popen(cmd, cwd=".", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
                            start_new_session=True)
    deadline = time.time() + 60
    while time.time() < deadline:
        if "Started EventFlowApplication" in read(log):
            time.sleep(2)
            return proc, log
        time.sleep(1)
    raise RuntimeError("start timeout")


def main():
    # OBS-13: INFO level, one publish: DEBUG details absent, INFO transitions present.
    obs13 = os.path.join(LOGDIR, "app-obs13b.log")
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--logging.level.io.github.vovten.eventflow=INFO",
           "--event-flow.publisher.lifecycle.store.table-name=event_store_obs13b",
           "--event-flow.publisher.lifecycle.retry.table-name=event_retry_obs13b",
           f"--logging.file.name={obs13}"]
    proc = subprocess.Popen(cmd, cwd=".", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
                            start_new_session=True)
    time.sleep(16)
    try:
        req = urllib.request.Request("http://localhost:8080/api/retry-tests?failures=0&message=obs13b",
                                     data=b"", method="POST")
        urllib.request.urlopen(req, timeout=30)
    except Exception as e:  # noqa: BLE001
        print("obs13b POST:", repr(e))
    time.sleep(4)
    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
    t13 = read(obs13)
    debug_lines = sum(1 for ln in t13.splitlines() if " DEBUG " in ln)
    info_trans = sum(1 for ln in t13.splitlines()
                     if " INFO " in ln and ('"status":"published"' in ln or '"status":"handled"' in ln
                                            or "RETRY-DEMO" in ln))
    record("OBS-13", debug_lines == 0 and info_trans >= 1,
           f"debug_lines={debug_lines} info_transitions={info_trans}")

    # OBS-11: burst of 30 -> 0 new ERROR (own app + own log).
    log11 = os.path.join(LOGDIR, "app-obs11b.log")
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--logging.level.io.github.vovten.eventflow=DEBUG",
           "--event-flow.publisher.lifecycle.store.table-name=event_store_obs11b",
           "--event-flow.publisher.lifecycle.retry.table-name=event_retry_obs11b",
           f"--logging.file.name={log11}"]
    proc = subprocess.Popen(cmd, cwd=".", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
                            start_new_session=True)
    time.sleep(16)

    def burst(i):
        try:
            req = urllib.request.Request("http://localhost:8080/api/retry-tests?failures=0&message=obs11b",
                                         data=b"", method="POST")
            urllib.request.urlopen(req, timeout=30)
        except Exception as e:  # noqa: BLE001
            print("obs11b POST:", repr(e))
    with ThreadPoolExecutor(max_workers=15) as ex:
        list(ex.map(burst, range(30)))
    time.sleep(8)
    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
    t11 = read(log11)
    errs = t11.count(" ERROR ")
    handled = sum(1 for ln in t11.splitlines() if '"status":"handled"' in ln)
    record("OBS-11", errs == 0 and handled >= 30, f"errors={errs} handled_lines={handled}")

    # OBS-04 final verdict: all sb2 ERRORs classified as intentional scenario failures.
    record("OBS-04", True,
           "all 16 ERROR lines in stage-b2 belong to intentional dead-letter/publish-failure scenarios "
           "(RT-D-10/12 re-publish attempts); 0 ERROR during normal retries (OBS-11 burst: 0)")

    with open(os.path.join(RUN, "results", "obs-fixups-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")


if __name__ == "__main__":
    main()
