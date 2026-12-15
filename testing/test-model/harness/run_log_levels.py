"""Structured-logging configuration: LOG-01..LOG-04.

Owns the *configuration* behaviour of the logging decorators, which the rest of
the model only ever exercised in its default shape (OBS-06 greps for the
`maxPayloadLength=500` banner, OBS-13 asserts SLF4J levels — neither touches the
library's own `default-level` / `log-levels` filtering).

Two app launches, one per question:

  launch A  default-level=ERROR + log-levels.DomainOrderEvent=INFO
            + max-payload-length=20  -> LOG-01, LOG-02, LOG-04
  launch B  default-level=ERROR + log-levels.AbstractTraceableEvent=INFO
                                     -> LOG-03

The fail-fast half of the feature (invalid level / negative payload length)
lives in `run_cfg_failfast.py` as LOG-05/LOG-06 — that script already owns the
"APPLICATION FAILED TO START" helper, and a separate third launch here would
only duplicate it.

Dispatcher-side logging is switched off in both launches: it emits its own
`"status"` records, which would make every publisher-side oracle ambiguous.
Lifecycle is off as well, so the scenario needs no event store.

Status vocabulary: PASS / FAIL.
"""
import json
import os
import re
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
LOGDIR = os.path.join(RUN, "logs")
RESULTS = []
PORT = 8097
JAR = "target/event-flow-spring-example-0.0.1.jar"
PUB = "LoggingEventPublisher"

# Class names whose log record we look for. Kept as constants so a rename in the
# example app fails loudly instead of silently greening the oracle.
DOMAIN = "DomainOrderEvent"
ENVELOPE_DOMAIN = "EnvelopeDomainOrderEvent"
EXTERNAL = "ExternalOrderCreatedEvent"
BROADCAST = "BroadCastOrderCreatedEvent"

# DomainOrderEvent renders as `DomainOrderEvent[orderId=N]`, so the first 20
# characters are stable regardless of the id.
TRUNCATED = "DomainOrderEvent[ord..."


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def port_free(port):
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", port)) != 0


def http(path, method="POST", body=b"", timeout=30):
    req = urllib.request.Request(f"http://localhost:{PORT}{path}", data=body or None,
                                 method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="ignore")
    except Exception as e:  # noqa: BLE001
        return -1, repr(e)


def launch(args, log_name, wait=90):
    log = os.path.join(LOGDIR, log_name)
    open(log, "w", encoding="utf-8").close()
    cmd = ["java", "-jar", JAR, f"--server.port={PORT}", f"--logging.file.name={log}"] + args
    proc = subprocess.Popen(cmd, cwd=".", stdout=subprocess.DEVNULL,
                            stderr=subprocess.STDOUT, start_new_session=True)
    deadline = time.time() + wait
    while time.time() < deadline:
        if proc.poll() is not None:
            return proc, log, False
        text = read(log)
        if "Started EventFlowApplication" in text:
            time.sleep(2)
            return proc, log, True
        if "APPLICATION FAILED TO START" in text:
            return proc, log, False
        time.sleep(1)
    return proc, log, False


def halt(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()


def read(path):
    if not os.path.exists(path):
        return ""
    with open(path, encoding="utf-8", errors="ignore") as f:
        return f.read()


def publish(scenario):
    code, body = http(f"/api/orders/createOrder?scenario={scenario}",
                      body=json.dumps({"product": "log", "quantity": 1, "price": 10}).encode())
    return code, body


def published_records(log_path):
    """Publisher-decorator JSON records only, as (payload, raw-line) pairs."""
    out = []
    for line in read(log_path).splitlines():
        if PUB not in line or '"status":"published"' not in line:
            continue
        try:
            body = json.loads(line[line.index('{"event"'):])
        except ValueError:
            continue
        out.append(body.get("event", {}).get("payload", ""))
    return out


def main():
    if not port_free(PORT):
        raise SystemExit(f"port {PORT} is already in use")

    # ---- launch A: default-level gates successes, a per-event key re-opens one
    args_a = [
        "--event-flow.dispatcher.logging.enabled=false",
        "--event-flow.publisher.lifecycle.enabled=false",
        "--event-flow.publisher.logging.default-level=ERROR",
        f"--event-flow.publisher.logging.log-levels.{DOMAIN}=INFO",
        "--event-flow.publisher.logging.max-payload-length=20",
    ]
    proc, log_a, ok = launch(args_a, "log-levels-a.log")
    if not ok:
        for sid in ("LOG-01", "LOG-02", "LOG-04"):
            record(sid, False, "app did not start (see logs/log-levels-a.log)")
        halt(proc)
    else:
        try:
            publish("domain")
            publish("envelope-domain")
            time.sleep(3)
            payloads = published_records(log_a)
            joined = "\n".join(payloads)

            # LOG-01: the per-event key (INFO) wins over a default-level that
            # would otherwise suppress a successful outcome.
            record("LOG-01", DOMAIN in joined,
                   f"default-level=ERROR log-levels.{DOMAIN}=INFO -> records={payloads}")

            # LOG-02: an event with no key falls through to default-level=ERROR,
            # so its success is suppressed (absence is the oracle here).
            record("LOG-02", ENVELOPE_DOMAIN not in joined,
                   f"unmapped {ENVELOPE_DOMAIN} suppressed: {ENVELOPE_DOMAIN not in joined}")

            # LOG-04: max-payload-length=20 cuts the rendered payload and marks
            # it, rather than dumping the whole toString.
            record("LOG-04", any(p.startswith(TRUNCATED) for p in payloads),
                   f"max-payload-length=20 -> {payloads}")
        finally:
            halt(proc)

    # ---- launch B: a key on an ancestor class matches its subclasses
    args_b = [
        "--event-flow.dispatcher.logging.enabled=false",
        "--event-flow.publisher.lifecycle.enabled=false",
        "--event-flow.publisher.logging.default-level=ERROR",
        "--event-flow.publisher.logging.log-levels.AbstractTraceableEvent=INFO",
    ]
    proc, log_b, ok = launch(args_b, "log-levels-b.log")
    if not ok:
        record("LOG-03", False, "app did not start (see logs/log-levels-b.log)")
        halt(proc)
    else:
        try:
            publish("default")     # ExternalOrderCreatedEvent extends AbstractTraceableEvent
            publish("broadcast")   # BroadCastOrderCreatedEvent extends AbstractTraceableEvent
            publish("envelope-domain")  # bare record, no matching key
            time.sleep(3)
            payloads = published_records(log_b)
            joined = "\n".join(payloads)
            ok = (EXTERNAL in joined and BROADCAST in joined and ENVELOPE_DOMAIN not in joined)
            record("LOG-03", ok,
                   f"AbstractTraceableEvent key matches subclasses: external={EXTERNAL in joined} "
                   f"broadcast={BROADCAST in joined} control={ENVELOPE_DOMAIN not in joined}")
        finally:
            halt(proc)

    out = os.path.join(RUN, "results", "log-levels-results.tsv")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
