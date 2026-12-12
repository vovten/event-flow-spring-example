"""CFG-10 (unknown serializer via transport yaml) + CFG-17 (listeners in a package without listeners)."""
import os
import signal
import subprocess
import time
import urllib.request

RUN = os.environ.get("EVF_RUN", "docs/test-model/runs/2026-11-29_21-39_full-run")
PORT = 8090
RESULTS = []


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def launch(args, log_name, wait=45):
    log = os.path.join(RUN, "logs", log_name)
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           f"--server.port={PORT}",
           f"--logging.file.name={log}"] + args
    with open(log, "w", encoding="utf-8") as out:
        proc = subprocess.Popen(cmd, cwd=".", stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    deadline = time.time() + wait
    while time.time() < deadline:
        if proc.poll() is not None:
            return proc, open(log, encoding="utf-8", errors="ignore").read(), True
        text = open(log, encoding="utf-8", errors="ignore").read()
        if "Started EventFlowApplication" in text:
            time.sleep(2)
            return proc, text, False
        if "APPLICATION FAILED TO START" in text:
            return proc, text, True
        time.sleep(1)
    return proc, open(log, encoding="utf-8", errors="ignore").read(), False


def halt(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()


def main():
    # CFG-10: unknown serializer name in the external channel transport.
    proc, text, failed = launch(["--spring.config.additional-location=file:/tmp/evf-cfg10.yaml"], "cfg-10b.log")
    if proc.poll() is None:
        halt(proc)
    ok = failed and "missing" in text
    record("CFG-10", ok, f"failed={failed} msg_contains_missing={'missing' in text}")

    # CFG-17: listener-packages=com.custom (exists, no listeners) -> context starts.
    proc, text, failed = launch(["--event-flow.dispatcher.listener-packages=com.custom"], "cfg-17b.log")
    health = -1
    try:
        with urllib.request.urlopen(f"http://localhost:{PORT}/actuator/health", timeout=5) as r:
            health = r.status
    except Exception:  # noqa: BLE001
        pass
    halt(proc)
    record("CFG-17", (not failed) and health == 200, f"started={not failed} health={health}")

    with open(os.path.join(RUN, "results", "cfg10-17-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")


if __name__ == "__main__":
    main()
