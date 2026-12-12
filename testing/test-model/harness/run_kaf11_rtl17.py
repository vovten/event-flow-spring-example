"""KAF-11 (offset on handler error) + RT-L-17 (jstack: no Thread.sleep in handlers)."""
import json
import os
import signal
import subprocess
import time
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
TS = str(int(time.time()))
LOGDIR = os.path.join(RUN, "logs")
RESULTS = []


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def http(method, path, port, data=None):
    req = urllib.request.Request(f"http://localhost:{port}" + path, data=data, method=method)
    try:
        with urllib.request.urlopen(req, timeout=40) as r:
            return r.status, r.read().decode()
    except Exception as e:  # noqa: BLE001
        return -1, repr(e)


def main():
    # KAF-11: failing external listener -> offset held during retries, advances after terminal.
    topic = "evf-run2-20261129"
    group = f"evf-kaf11-{TS}"
    env = dict(os.environ, EVF_TOPIC=topic, EVF_GROUP=group)
    log = os.path.join(LOGDIR, "app-kaf11.log")
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--server.port=8081",
           "--spring.profiles.active=fixtures",
           "--spring.config.additional-location=file:/tmp/evf-isolated.yaml",
           "--event-flow.publisher.lifecycle.store.table-name=event_store_kaf11_" + TS,
           "--event-flow.publisher.lifecycle.retry.table-name=event_retry_kaf11_" + TS,
           "--event-flow.dispatcher.processing-retry.initial-delay=2s",
           "--event-flow.dispatcher.processing-retry.jitter=0.0",
           "--logging.level.io.github.vovten.eventflow=DEBUG",
           f"--logging.file.name={log}"]
    proc = subprocess.Popen(cmd, cwd=".", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
                            start_new_session=True, env=env)
    time.sleep(16)
    try:
        code, body = http("POST", "/api/fixture/events/failing-external?marker=kaf11", 8081)
        print("failing-external:", code, body[:120])
        eid = json.loads(body).get("eventId", "") if code == 200 else ""
        time.sleep(3)
        code2, body2 = http("GET", f"/api/fixture/committed?group={group}", 8081)
        during = sum(json.loads(body2)["offsets"].values()) if code2 == 200 else -1
        # wait until the event is terminal (local retries exhausted -> durable delivery cap -> DEAD)
        deadline = time.time() + 120
        st = ""
        while time.time() < deadline:
            code3, body3 = http("GET", f"/api/fixture/store/{eid}", 8081)
            if code3 == 200:
                st = json.loads(body3).get("status", "")
                if st in ("FAILED", "DEAD"):
                    break
            time.sleep(2)
        time.sleep(3)
        code4, body4 = http("GET", f"/api/fixture/committed?group={group}", 8081)
        after = sum(json.loads(body4)["offsets"].values()) if code4 == 200 else -1
        ok = during >= 0 and after > during and st in ("FAILED", "DEAD")
        record("KAF-11", ok, f"offset_during={during} offset_after={after} final_status={st}")
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()

    # RT-L-17: jstack during a slow local dispatch -> no Thread.sleep in handler threads.
    log2 = os.path.join(LOGDIR, "app-rtl17.log")
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           "--spring.profiles.active=fixtures",
           "--event-flow.publisher.lifecycle.store.table-name=event_store_rtl17_" + TS,
           "--event-flow.publisher.lifecycle.retry.table-name=event_retry_rtl17_" + TS,
           "--logging.level.io.github.vovten.eventflow=DEBUG",
           f"--logging.file.name={log2}"]
    proc = subprocess.Popen(cmd, cwd=".", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
                            start_new_session=True)
    time.sleep(16)
    try:
        code, body = http("POST", "/api/fixture/events/slow?delayMs=9000", 8080)
        print("slow:", code, body[:120])
        eid = json.loads(body).get("eventId", "") if code == 200 else ""
        time.sleep(3)
        pid = subprocess.run(["pgrep", "-f", "rtl17_" + TS], capture_output=True, text=True).stdout.split()
        jstack_out = ""
        if pid:
            js = subprocess.run(["jstack", pid[0]], capture_output=True, text=True, timeout=30)
            jstack_out = js.stdout
        # classify: Thread.sleep must not appear in handler/dispatcher thread stacks
        blocks = jstack_out.split('"')
        sleep_threads = []
        for i in range(0, len(blocks) - 1, 2):
            name, stack = blocks[i], blocks[i + 1] if i + 1 < len(blocks) else ""
            if "Thread.sleep" in stack:
                sleep_threads.append(name)
        handler_sleep = [n for n in sleep_threads if any(k in n for k in ("dispatcher", "handler", "consumer-loop", "local-queue"))]
        ok = code == 200 and not handler_sleep
        record("RT-L-17", ok, f"Thread.sleep threads={sleep_threads} (none in dispatcher/handler threads: {handler_sleep})")
        with open(os.path.join(LOGDIR, "rtl17-jstack.txt"), "w") as f:
            f.write(jstack_out[-4000:])
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()

    with open(os.path.join(RUN, "results", "kaf11-rtl17-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")


if __name__ == "__main__":
    main()
