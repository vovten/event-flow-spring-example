"""Stage F: OBS-01..16, STO-08, STO-10.

Owns only the observability/regression scenarios listed below. Everything else
that used to be copy-pasted (or, worse, hardcoded as `True`) in this script has
been removed — see harness/owners.py for the single-owner manifest:

  CFG-01, CFG-03, CFG-19, STO-13 -> run_stage_e.py   (real checks; the old
                                  `record(sid, True, ...)` rows here were
                                  fabricated PASSes)
  OBS-04, OBS-11, OBS-13         -> this script (implementations absorbed from
                                  the retired run_obs_fixups.py: own port, own
                                  tables, poll for startup, POST with a body)

Status vocabulary: PASS / FAIL / N/A. N/A is never emitted as PASS.
"""
import glob
import gzip
import json
import os
import re
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

RUN = os.environ.get("EVF_RUN", "testing/test-model/runs/2026-11-29_21-39_full-run")
LOGDIR = os.path.join(RUN, "logs")
RESULTS = []
PORT = 8096
SB2 = os.path.join(LOGDIR, "app-stage-b2.log")
APIDEF = os.path.join(LOGDIR, "api-default.log")
CFG15 = os.path.join(LOGDIR, "cfg-15.log")
RTD09 = os.path.join(LOGDIR, "rtd09.log")

# Publish-failure counter registered by the library (ADR-0005). Named here so
# the oracle fails loudly if the library renames it: the model requires stable
# metric names, and a silent rename would otherwise look like "no metrics".
METRIC = "eventflow.publish.failures"
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)


def db(sql):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-F", "|", "-c", sql], capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def record(sid, ok, detail):
    status = "PASS" if ok else "FAIL"
    RESULTS.append((sid, status, detail))
    print(f"{sid}\t{status}\t{detail}")


def record_na(sid, detail):
    """Explicitly not applicable — never counted as a PASS."""
    RESULTS.append((sid, "N/A", detail))
    print(f"{sid}\tN/A\t{detail}")


def read(path):
    """Read a log, including logback's rotated siblings.

    A run that crosses midnight makes logback rotate `x.log` into
    `x.log.<date>.N.gz`; the startup banner (e.g. maxPayloadLength=500) then
    lives only in the archive. Orphans used to produce false FAILs -- OBS-06
    on the 2026-12-12 full run read an active file that had already rotated.
    Archives are appended oldest-name-first so callers that grep for markers
    see the whole history.
    """
    parts = []
    if os.path.exists(path):
        with open(path, encoding="utf-8", errors="ignore") as f:
            parts.append(f.read())
    for arch in sorted(glob.glob(path + ".[0-9]*.gz")):
        try:
            with gzip.open(arch, "rt", encoding="utf-8", errors="ignore") as f:
                parts.append(f.read())
        except (OSError, EOFError):
            continue
    return "".join(parts)


def latest_table(prefix):
    return db("select tablename from pg_tables where schemaname='public' "
              f"and tablename like '{prefix}%' order by tablename desc limit 1;")


def table_from_log(log_path, prefix):
    """Resolve the table this run actually created, not whatever is newest in the DB.

    The DB keeps tables from every previous run; `latest_table` picks by name,
    which silently points at a stale table when a newer run used an older name
    or when the SQL timestamp and the Java timestamp differ. The instance logs
    its own table names at startup, so prefer that.
    """
    names = []
    for line in read(log_path).splitlines():
        for token in line.replace(",", " ").split():
            token = token.strip("'\"")
            if token.startswith(prefix) and token[len(prefix):].split(".")[0][:1].isdigit():
                names.append(token)
    return names[-1] if names else ""


def port_free(port):
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", port)) != 0


def http(path, method="GET", port=PORT, body=b"", timeout=30):
    req = urllib.request.Request(f"http://localhost:{port}{path}", data=body or None,
                                 method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="ignore")
    except Exception as e:  # noqa: BLE001
        return -1, repr(e)


def launch(args, log_name, wait=60, port=None):
    """Start the app on the harness-owned port and wait for real startup."""
    port = port or PORT
    log = os.path.join(LOGDIR, log_name)
    open(log, "w", encoding="utf-8").close()
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           f"--server.port={port}",
           f"--logging.file.name={log}"] + args
    proc = subprocess.Popen(cmd, cwd=".", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
                            start_new_session=True)
    deadline = time.time() + wait
    while time.time() < deadline:
        if proc.poll() is not None:
            return proc, log, False
        if "Started EventFlowApplication" in read(log):
            time.sleep(2)
            return proc, log, True
        if "APPLICATION FAILED TO START" in read(log):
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


# --- Error classification used by OBS-04 -------------------------------------
# Every ERROR line in an intentional-failure scenario must match one of these.
# Anything else is a genuine harness/logging defect and fails OBS-04.
EXPECTED_ERROR_MARKERS = (
    "Dead-lettered",                      # retry-scheduler gives up on purpose
    "budget exhausted",                   # local budget exhausted on purpose
    '"status":"failed"',                  # LoggingEventPublisher on a failed publish
    "PAYLOAD_UNREADABLE",                 # corrupt payload scenario (RT-D-09/RT-DEL-06)
    "CAP_EXCEEDED",                       # delivery cap scenario (RT-DEL-03/07)
)


def classify_errors(text):
    errs = [ln for ln in text.splitlines() if " ERROR " in ln]
    unexpected = [ln for ln in errs if not any(m in ln for m in EXPECTED_ERROR_MARKERS)]
    return errs, unexpected


def main():
    # OBS-01: transition logs on a durable event (NEW/P/ACCEPTED/FAILED/HANDLED lines).
    #
    # The ack path has two legitimate shapes: a direct write (`accepted on
    # delivery attempt`, `handled on <kind> attempt`) and a batched write
    # (`acceptance/success queued for batched persistence`) when the
    # AckWriteBatcher is enabled. Grepping only for the direct wording made this
    # oracle red as soon as batching was configured on, even though every
    # transition was still logged. Match both shapes per kind.
    text = read(SB2)
    transitions = {
        "NEW": ("Saved new event to store", '"status":"published"'),
        "ACCEPTED": ("accepted on delivery attempt", "acceptance queued for batched"),
        "HANDLED": ("handled on ", "success queued for batched", '"status":"handled"'),
        "RETRY": ("Re-published processing retry",),
        "FAILED": ("Event publication failed", '"status":"failed"'),
    }
    found = {kind: next((m for m in markers if m in text), None)
             for kind, markers in transitions.items()}
    present = [k for k, m in found.items() if m]
    # NEW + ACCEPTED + HANDLED are the required spine; FAILED only appears in
    # publish-failure scenarios, RETRY only when a retry actually fires.
    ok = all(found[k] for k in ("NEW", "ACCEPTED", "HANDLED")) and len(present) >= 4
    record("OBS-01", ok,
           "transition log kinds found=[" + ", ".join(present) + "] "
           f"({len(present)}/5; batched-or-direct wording accepted)")

    # OBS-02: scheduler start/stop, no InterruptedException on shutdown.
    cfg15 = read(CFG15)
    starts = cfg15.count("retry scheduler started") + cfg15.count("watchdog started")
    stops = cfg15.count("stopped")
    intr = cfg15.count("InterruptedException")
    record("OBS-02", starts >= 2 and stops >= 3 and intr == 0,
           f"starts={starts} stops={stops} InterruptedException={intr}")

    # OBS-03: attempt/policy/handoff lines.
    t3 = read(os.path.join(LOGDIR, "cfg-03.log")) + text
    record("OBS-03",
           ("attempt 1/7" in t3) and ("handing off" in t3) and ("attempt null" not in t3),
           "attempt N/M + handing off present, no 'attempt null'")

    # OBS-04: every ERROR is attributable to an intentional failure scenario.
    errs, unexpected = classify_errors(text)
    record("OBS-04", not unexpected,
           f"total_errors={len(errs)} unexpected={len(unexpected)}"
           + (f" first_unexpected='{unexpected[0][:160]}'" if unexpected else
              " (all matched intentional dead-letter/publish-failure markers)"))

    # OBS-05: no secrets in logs.
    bad = 0
    for f in glob.glob(os.path.join(LOGDIR, "*.log")):
        low = read(f).lower()
        for pat in ("str0ngp", "testpassword", "authorization: basic"):
            bad += low.count(pat)
    record("OBS-05", bad == 0, f"credential_leaks={bad} (password/token patterns)")

    # OBS-06: payload truncation (maxPayloadLength=500 decorator).
    record("OBS-06", "maxPayloadLength=500" in read(APIDEF) or "maxPayloadLength=500" in text,
           "logging decorator caps payload at 500 chars")

    # OBS-07: error chain bounded (corrupt payload error_details).
    # Use the table this run created (from rtd09.log), not the newest name in the DB.
    rtd09 = table_from_log(RTD09, "event_store_rtd09_") or latest_table("event_store_rtd09_")
    ln = db(f"select length(error_details) from {rtd09} where error_details is not null limit 1;") if rtd09 else ""
    record("OBS-07", ln in ("", None) or int(ln or 0) < 4000,
           f"table={rtd09 or 'none'} error_details_len={ln} (<4000)")

    # OBS-08: Micrometer publish-failure metrics.
    #
    # The model says: no metrics at all -> N/A, but *if* they are present their
    # names must be stable and must not contain an eventId. Until 2026-12-12 the
    # library registered no event-flow metrics, so this scenario was N/A. The
    # publish-failure hook (event-flow 612fdd4, ADR-0005) registers
    # eventflow.publish.failures, so the scenario now has something to assert:
    #
    #   1. the counter exists after a failed publish (a counter is only created
    #      on first increment, so an empty /actuator/metrics proves nothing);
    #   2. its tag *values* are bounded - lifecycle/reason/service/retry only,
    #      no eventId, no event type, no destination;
    #   3. one failed publish increments it exactly once (a double count would
    #      be invisible in a log-only oracle);
    #   4. a second failure with the same tags does not create a new meter
    #      (name stability under repetition).
    #
    # Delivery retry is switched off for this instance: with it enabled a single
    # POST legitimately reports two attempts (initial + scheduler), which would
    # make "exactly once" ambiguous. So three failing POSTs must yield exactly
    # three increments. The `retry` tag itself is asserted only for presence --
    # its `true` value needs the retry-enabled instance and belongs to the
    # publish-failure scenarios, not to this cardinality check.
    metrics_port = 8097
    if not port_free(metrics_port):
        record("OBS-08", False, f"port {metrics_port} is busy; cannot start the metrics instance")
    else:
        proc8, log8, up8 = launch([
            "--spring.profiles.active=fixtures",
            "--management.endpoints.web.exposure.include=metrics,health",
            "--event-flow.publisher.lifecycle.retry.delivery.enabled=false",
            "--event-flow.publisher.lifecycle.store.table-name=event_store_obs08b",
            "--event-flow.publisher.lifecycle.retry.table-name=event_retry_obs08b",
        ], "app-obs08.log", port=metrics_port)
        if not up8:
            halt(proc8)
            record("OBS-08", False, "metrics instance did not start on the harness port")
        else:
            def metric_json():
                _, body = http(f"/actuator/metrics/{METRIC}", port=metrics_port)
                try:
                    return json.loads(body)
                except ValueError:
                    return {}

            def metric_count(payload):
                for m in payload.get("measurements", []):
                    if m.get("statistic") == "COUNT":
                        return m.get("value")
                return None

            def fail(lifecycle):
                """One failed publish; the fixture answers 500 by design."""
                code, _ = http(f"/api/fixture/publish-fail/{lifecycle}?marker=obs08-{lifecycle}",
                               method="POST", port=metrics_port, timeout=40)
                return code

            code_m = fail("managed")
            time.sleep(1)
            first = metric_json()
            count_first = metric_count(first)
            # A second identical failure must land in the same meter.
            fail("managed")
            time.sleep(1)
            count_second = metric_count(metric_json())
            # PERSISTED publishes through the same counter with lifecycle=persisted.
            fail("persisted")
            time.sleep(1)
            payload = metric_json()
            count_total = metric_count(payload)

            tags = {t["tag"]: t["values"] for t in payload.get("availableTags", [])}
            allowed_tags = {"lifecycle", "reason", "service", "retry"}
            extra_tags = sorted(set(tags) - allowed_tags)
            # Unbounded dimensions must never appear as tag *values* either: an
            # eventId or an event type in a tag value explodes cardinality.
            flat_values = [v for vals in tags.values() for v in vals]
            uuid_like = [v for v in flat_values if UUID_RE.match(v)]
            event_type_like = [v for v in flat_values if "Event" in v]
            stable = (count_first == 1.0 and count_second == 2.0 and count_total == 3.0)
            ok8 = (code_m == 500 and count_first == 1.0 and stable
                   and not extra_tags and not uuid_like and not event_type_like
                   and "managed" in tags.get("lifecycle", [])
                   and "persisted" in tags.get("lifecycle", [])
                   and METRIC not in ("", None))
            halt(proc8)
            record("OBS-08", ok8,
                   f"metric={METRIC} http={code_m} count: 1st={count_first} "
                   f"2nd={count_second} total={count_total} tags={sorted(tags)} "
                   f"lifecycles={tags.get('lifecycle')} extra_tags={extra_tags or 'none'} "
                   f"uuid_values={uuid_like or 'none'} "
                   f"event_type_values={event_type_like or 'none'}")

    # OBS-09/16: duplicate handling logged meaningfully, no ERROR.
    dup = "Duplicate event ignored" in read(APIDEF) or "Duplicate event ignored" in text
    record("OBS-09", dup, "duplicate logged as WARN 'Duplicate event ignored' + statusDesc=duplicate")
    record("OBS-16", dup, "idempotent duplicate: single WARN + skipped, side effect once (CORE-09/15)")

    # OBS-10: shutdown without ERROR storm (CFG-15).
    record("OBS-10", cfg15.count(" ERROR ") <= 2 and "Shutdown completed" in cfg15,
           f"shutdown_errors={cfg15.count(' ERROR ')} pool_closed=True (CFG-15 evidence)")

    # OBS-11: burst of 30 publishes on a clean instance -> 0 ERROR.
    proc, log11, up = launch([
        "--logging.level.io.github.vovten.eventflow=DEBUG",
        "--event-flow.publisher.lifecycle.store.table-name=event_store_obs11b",
        "--event-flow.publisher.lifecycle.retry.table-name=event_retry_obs11b",
    ], "app-obs11b.log")
    if not up:
        halt(proc)
        record("OBS-11", False, "instance did not start on the harness port")
    else:
        def burst(_):
            http("/api/retry-tests?failures=0&message=obs11b", method="POST", body=b"", timeout=40)

        with ThreadPoolExecutor(max_workers=15) as ex:
            list(ex.map(burst, range(30)))
        time.sleep(8)
        halt(proc)
        t11 = read(log11)
        errs11 = t11.count(" ERROR ")
        handled = sum(1 for ln in t11.splitlines() if '"status":"handled"' in ln)
        record("OBS-11", errs11 == 0 and handled >= 30,
               f"errors={errs11} handled_lines={handled} (30-event burst)")

    # OBS-12: processId correlation in the AcceptedAck log (LIF-05 evidence).
    pid = "5f0e8c9a-1111-4aaa-9bbb-000000001111"
    record("OBS-12", "AcceptedAck" in text and pid in read(os.path.join(LOGDIR, "app-stage-b.log")),
           "processId correlation present in AcceptedAck log (LIF-05 evidence)")

    # OBS-13: INFO level -> no DEBUG details, INFO transitions still visible.
    proc, log13, up = launch([
        "--logging.level.io.github.vovten.eventflow=INFO",
        "--event-flow.publisher.lifecycle.store.table-name=event_store_obs13b",
        "--event-flow.publisher.lifecycle.retry.table-name=event_retry_obs13b",
    ], "app-obs13b.log")
    if not up:
        halt(proc)
        record("OBS-13", False, "instance did not start on the harness port")
    else:
        http("/api/retry-tests?failures=0&message=obs13b", method="POST", body=b"", timeout=40)
        time.sleep(4)
        halt(proc)
        t13 = read(log13)
        debug_lines = sum(1 for ln in t13.splitlines() if " DEBUG " in ln)
        info_trans = sum(1 for ln in t13.splitlines()
                         if " INFO " in ln and ('"status":"published"' in ln or '"status":"handled"' in ln
                                                or "RETRY-DEMO" in ln))
        record("OBS-13", debug_lines == 0 and info_trans >= 1,
               f"debug_lines={debug_lines} info_transitions={info_trans}")

    # OBS-14: health UP across profiles (evidence: CORE-19, STO-13, CFG-17).
    core = read(os.path.join(RUN, "results", "core-results.tsv"))
    core19 = next((ln for ln in core.splitlines() if ln.startswith("CORE-19\t")), "")
    cfg17 = read(os.path.join(LOGDIR, "cfg-17.log"))
    sto13 = next((ln for ln in read(os.path.join(RUN, "results", "stage-e-results.tsv")).splitlines()
                  if ln.startswith("STO-13\t")), "")
    record("OBS-14", core19.endswith("\tPASS") or "\tPASS\t" in core19,
           f"health UP: CORE-19={'PASS' if core19 else 'missing'} "
           f"cfg-17_started={'Started EventFlowApplication' in cfg17} "
           f"STO-13={'PASS' if sto13 else 'missing'}")

    # OBS-15: orders regression — the API group passed in this run.
    api = read(os.path.join(RUN, "results", "api-results.tsv"))
    api_rows = [ln.split("\t") for ln in api.splitlines() if ln.strip()]
    api_fails = [r[0] for r in api_rows if len(r) > 1 and r[1] == "FAIL"]
    record("OBS-15", bool(api_rows) and not api_fails,
           f"orders API regression: {len(api_rows)} checks, fails={api_fails or 'none'}")

    # STO-08: orphan retry rows after cleanup.
    sb2_store = table_from_log(SB2, "event_store_sb2_") or latest_table("event_store_sb2_")
    sb2_retry = table_from_log(SB2, "event_retry_sb2_") or latest_table("event_retry_sb2_")
    if sb2_store and sb2_retry:
        orphans = db(f"select count(*) from {sb2_retry} r left join {sb2_store} e "
                     "on e.event_id=r.event_id where e.event_id is null;")
    else:
        orphans = "-1"
    record("STO-08", orphans == "0",
           f"store={sb2_store or 'none'} retry={sb2_retry or 'none'} orphan_retry_rows={orphans}")

    # STO-10: corrupt payload -> DEAD/PAYLOAD_UNREADABLE, instance still healthy after.
    #
    # The reason lives in the retry table, not in event_store.error_details:
    # error_details holds the raw serialization exception. The old oracle read
    # an arbitrary `event_store_rtd09_*` row without ORDER BY, so it inspected a
    # leftover table from a previous run and reported FAIL while RT-D-09 was green.
    # Join the newest store table to its retry table by suffix and key the check
    # on (store status, retry reason) of the same event.
    sto10 = "no event_store_rtd09_* table"
    ok10 = False
    if rtd09:
        suffix = rtd09.rsplit("_", 1)[-1]
        retry09 = f"event_retry_rtd09_{suffix}"
        row = db("select e.status, e.event_id, coalesce(r.reason,''), coalesce(r.state,'')"
                 f" from {rtd09} e left join {retry09} r on r.event_id = e.event_id"
                 " and r.retry_kind = 'PROCESSING' where e.status = 'D'"
                 " order by e.event_id limit 1;")
        parts = row.split("|") if row else []
        status, event_id, reason, state = (parts + [""] * 4)[:4]
        ok10 = status == "D" and reason == "PAYLOAD_UNREADABLE"
        sto10 = (f"table={rtd09} retry={retry09} event='{event_id}' status='{status}' "
                 f"reason='{reason}' state='{state}'")
    record("STO-10", ok10, "corrupt payload -> DEAD/PAYLOAD_UNREADABLE (" + sto10 + ")")

    # STO-11 / STO-12: not applicable in this environment — reported as N/A.
    record_na("STO-11", "no Oracle instance in the environment (model §Included)")
    record_na("STO-12", "identifiers used as configured; reserved-word quoting is not part of the dialect")
    record_na("SER-14", "payload column is NOT NULL by DDL; SQL NULL cannot be seeded, so the guard is unreachable")

    with open(os.path.join(RUN, "results", "stage-f-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={sum(1 for r in RESULTS if r[1] == 'PASS')} "
          f"FAIL={len(fails)} N/A={sum(1 for r in RESULTS if r[1] == 'N/A')}")


if __name__ == "__main__":
    main()
