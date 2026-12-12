import json
import os
import signal
import subprocess
import time
import uuid

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
TOPIC = open("/tmp/evf_topic").read().strip()
LOG = os.path.join(RUN, "logs", "kafka-earliest.log")
RESULTS = []


def drain(partition, count=300):
    cmd = ["kcat", "-C", "-b", "localhost:9092", "-t", TOPIC, "-p", str(partition),
           "-o", f"-{count}", "-e", "-q", "-f", "%s\n"]
    p = subprocess.run(cmd, capture_output=True, timeout=30)
    return [ln.decode("utf-8", "ignore") for ln in p.stdout.splitlines() if ln.strip()]


def produce(data, partition=0):
    subprocess.run(["kcat", "-P", "-b", "localhost:9092", "-t", TOPIC, "-p", str(partition)],
                   input=data.encode(), check=True, timeout=30)


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def main():
    valid = None
    for p in (0, 1, 2):
        for line in drain(p):
            if ('"@class":"io.github.vovten.eventflow.event.Envelope"' in line
                    and "ExternalOrderCreatedEvent" in line and '"orderId":' in line):
                valid = json.loads(line)
                break
        if valid:
            break
    if valid is None:
        record("KAF-01", False, "no envelope record to clone")
        return

    valid["eventId"] = str(uuid.uuid4())
    valid["payload"]["eventId"] = str(uuid.uuid4())
    valid["payload"]["orderId"] = 424242
    produce(json.dumps(valid, separators=(",", ":")), partition=0)
    time.sleep(1)

    env = dict(os.environ,
               EVF_TOPIC=TOPIC,
               EVF_GROUP="earliest-rerun-" + str(int(time.time())))
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--server.port=8082",
           "--spring.config.additional-location=file:/tmp/evf-isolated.yaml",
           "--logging.level.io.github.vovten.eventflow.dispatcher=DEBUG",
           "--logging.level.io.github.vovten.eventflow.lifecycle=DEBUG"]
    with open(LOG, "w", encoding="utf-8") as out:
        proc = subprocess.Popen(cmd, cwd=".", env=env, stdout=out, stderr=subprocess.STDOUT,
                                start_new_session=True)
    try:
        deadline = time.time() + 60
        started = False
        while time.time() < deadline:
            with open(LOG, encoding="utf-8", errors="ignore") as f:
                text = f.read()
            if "Started EventFlowApplication" in text:
                started = True
                break
            if "APPLICATION FAILED TO START" in text:
                break
            time.sleep(1)

        processed = False
        deadline = time.time() + 90
        while time.time() < deadline and started:
            with open(LOG, encoding="utf-8", errors="ignore") as f:
                if "ExternalOrderCreatedEvent with ID=424242 processed" in f.read():
                    processed = True
                    break
            time.sleep(1)
        record("KAF-01", started and processed, f"started={started} backlog_processed={processed}")

        t0 = time.time()
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=15)
        elapsed = time.time() - t0
        record("KAF-08", elapsed < 5.0, f"shutdown_seconds={elapsed:.2f}")
    finally:
        if proc.poll() is None:
            proc.kill()

    with open(os.path.join(RUN, "results", "kafka-earliest-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
