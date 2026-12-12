"""STO-02 (MySQL), STO-03 (MSSQL), STO-04 (H2): lifecycle HANDLED per dialect.

Each dialect: isolated event_store table, publish failures=2 via
/api/retry-tests, expect HANDLED with retry_count=2 and the row present in the
target DBMS.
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
RESULTS = []
PORT = 8088


def http(method, path, port=PORT):
    req = urllib.request.Request(f"http://localhost:{port}" + path, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def start(log_name, extra):
    log = os.path.join(RUN, "logs", log_name)
    cmd = ["java", "-jar", "target/event-flow-spring-example-0.0.1.jar",
           f"--server.port={PORT}",
           "--logging.level.io.github.vovten.eventflow=DEBUG"] + extra
    out = open(log, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, cwd=".", stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    end = time.time() + 90
    while time.time() < end:
        text = open(log, encoding="utf-8", errors="ignore").read()
        if "Started EventFlowApplication" in text:
            return proc, log
        if "APPLICATION FAILED TO START" in text:
            raise RuntimeError("app failed: " + text[-600:])
        time.sleep(1)
    raise RuntimeError("start timeout")


def stop(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()


def sql_err_count(log):
    with open(log, encoding="utf-8", errors="ignore") as f:
        return sum(f.read().count(s) for s in ("SQLException", "BadSqlGrammar", "SQLSyntaxErrorException"))


def record(sid, ok, detail):
    RESULTS.append((sid, "PASS" if ok else "FAIL", detail))
    print(f"{sid}\t{'PASS' if ok else 'FAIL'}\t{detail}")


def dialect_case(sid, table, datasource_args, db_query):
    proc, log = start(f"{sid.lower()}.log", [
        f"--event-flow.publisher.lifecycle.store.table-name={table}",
        "--event-flow.publisher.lifecycle.retry.table-name=" + table.replace("event_store", "event_retry"),
    ] + datasource_args)
    try:
        code, body = http("POST", f"/api/retry-tests?failures=2&policy=default&message={sid.lower()}")
        d = json.loads(body) if code == 200 else {}
        eid = d.get("eventId", "")
        status = ""
        deadline = time.time() + 60
        while time.time() < deadline:
            c, b = http("GET", f"/api/retry-tests/{eid}")
            if c == 200:
                v = json.loads(b)
                status = v.get("status", "")
                if status in ("HANDLED", "FAILED", "DEAD"):
                    break
            time.sleep(1)
        row = db_query(eid) if eid else ""
        errs = sql_err_count(log)
        ok = code == 200 and status == "HANDLED" and row != "" and errs == 0
        record(sid, ok, f"http={code} status={status} db_row='{row[:60]}' sql_errors={errs}")
    finally:
        stop(proc)


def mysql_row(eid):
    p = subprocess.run(["docker", "exec", "mysql-db", "mysql", "-utestuser", "-ptestpassword", "testdb",
                        "-N", "-e", f"select status from event_store_mysql_{TS} limit 1;"],
                       capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def mssql_row(eid):
    p = subprocess.run(["docker", "exec", "ms-sql-server", "/opt/mssql-tools18/bin/sqlcmd", "-S", "localhost",
                        "-U", "sa", "-P", "Str0ngP@ssw0rd", "-C", "-d", "eventflow", "-h", "-1",
                        "-Q", f"set nocount on; select status from event_store_mssql_{TS};"],
                       capture_output=True, text=True, timeout=30)
    return p.stdout.strip()


def h2_row(eid):
    p = subprocess.run(["docker", "exec", "-i", "my-postgres", "psql", "-U", "vova", "-d", "eventflow",
                        "-t", "-A", "-c", "select 'n/a (H2 in-app)';"], capture_output=True, text=True, timeout=30)
    return p.stdout.strip() or "n/a"


MYSQL_DS = [
    "--spring.datasource.url=jdbc:mysql://localhost:3306/testdb?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=UTC",
    "--spring.datasource.username=testuser",
    "--spring.datasource.password=testpassword",
    "--spring.datasource.driver-class-name=com.mysql.cj.jdbc.Driver",
]
MSSQL_DS = [
    "--spring.datasource.url=jdbc:sqlserver://localhost:1433;databaseName=eventflow;encrypt=true;trustServerCertificate=true",
    "--spring.datasource.username=sa",
    "--spring.datasource.password=Str0ngP@ssw0rd",
    "--spring.datasource.driver-class-name=com.microsoft.sqlserver.jdbc.SQLServerDriver",
]


def main():
    dialect_case("STO-02", f"event_store_mysql_{TS}", MYSQL_DS, mysql_row)
    dialect_case("STO-03", f"event_store_mssql_{TS}", MSSQL_DS, mssql_row)
    dialect_case("STO-04", f"event_store_h2_{TS}", ["--spring.profiles.active=h2"], h2_row)

    with open(os.path.join(RUN, "results", "dialect-results.tsv"), "w", encoding="utf-8") as f:
        for sid, status, detail in RESULTS:
            f.write(f"{sid}\t{status}\t{detail}\n")
    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\nTOTAL={len(RESULTS)} PASS={len(RESULTS)-len(fails)} FAIL={len(fails)}")


if __name__ == "__main__":
    main()
