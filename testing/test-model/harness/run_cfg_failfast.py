import os
import subprocess
import time

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
RESULTS = []


def start_expect_failure(sid, port, args, needle):
    log = os.path.join(RUN, "logs", f"{sid.lower()}.log")
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           f"--server.port={port}"] + args
    with open(log, "w", encoding="utf-8") as out:
        proc = subprocess.Popen(cmd, cwd=".", stdout=out, stderr=subprocess.STDOUT,
                                start_new_session=True)
    deadline = time.time() + 40
    failed = False
    text = ""
    while time.time() < deadline:
        if proc.poll() is not None:
            failed = True
            break
        with open(log, encoding="utf-8", errors="ignore") as f:
            text = f.read()
        if "APPLICATION FAILED TO START" in text or "APPLICATION FAILED TO START" in text:
            failed = True
            break
        if "Started EventFlowApplication" in text:
            break
        time.sleep(1)
    if proc.poll() is None:
        proc.kill()
    with open(log, encoding="utf-8", errors="ignore") as f:
        text = f.read()
    ok = failed and (needle.lower() in text.lower())
    RESULTS.append((sid, "PASS" if ok else "FAIL", f"failed={failed} needle={needle!r}"))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\tfailed={failed} needle_present={needle.lower() in text.lower()}")


def main():
    start_expect_failure(
        "CFG-04", 8091,
        ["--event-flow.dispatcher.processing-retry.total-retries=1",
         "--event-flow.dispatcher.processing-retry.local-max-retries=2"],
        "local")
    start_expect_failure(
        "CFG-09", 8092,
        ["--event-flow.publisher.lifecycle.store.type=bogus"],
        "store")
    start_expect_failure(
        "CFG-18", 8093,
        ["--event-flow.enabled=false"],
        "EventPublisher")

    with open(os.path.join(RUN, "results", "cfg-failfast-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
