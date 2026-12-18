#!/usr/bin/env python3
"""catalog_restart_check.py <label> <out.jsonl>

A server that ends while the catalog's database is away, with rows it has
acknowledged in its log, and is started again before the database is back.
Run by scripts/catalog_restart_check.sh, which says what is there to begin
with. In the environment: SIGLAKE_BIN, SIGLAKE_QUERY_BIN, TABLES_ROOT and
SIGLAKE_CATALOG.

Twice over, the first time with the server killed and the second with it
told to end:

  the database is stopped, and the server takes rows for two workspaces,
    which it acknowledges: they are in its log and in no table
  the server ends, and is started again with the database still away: it is
    to stay up, say it is alive and not that it is ready, and tell a request
    to send again
  the database is started, and no request names either table: the server is
    to say it is ready, and every row acknowledged is to be in its table

The last line appended to <out.jsonl> has "same" true when all of that was
so both times and each table holds what was acknowledged for it, no more
and no less.
"""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

import otlp_contract_check as otlp

label, out_path = sys.argv[1:3]
S, Q, ROOT = os.environ["SIGLAKE_BIN"], os.environ["SIGLAKE_QUERY_BIN"], os.environ["TABLES_ROOT"]
R = "/data/results"
SERVER, READER = "127.0.0.1:4341", "127.0.0.1:7301"
WAL = f"/data/wal-{label}"
other = f"{label}b"
ROWS, REQUESTS, GRACE = 5000, 20, 60
HERE = os.path.dirname(os.path.abspath(__file__))
began = time.time()
at = lambda: round(time.time() - began, 1)


def get(addr, path, timeout=5):
    try:
        with urllib.request.urlopen(f"http://{addr}{path}", timeout=timeout) as reply:
            return reply.status, reply.read().decode()
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode()[:300]
    except OSError as err:
        return 0, str(err)[:200]


def count(table):
    """The rows the reader counts in a table, or what it said instead."""
    request = urllib.request.Request(f"http://{READER}/api/v1/sql", data=json.dumps({"query": f"select count(*) as n from {table}"}).encode(), headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=30) as reply:
            rows = json.loads(reply.read())["rows"]
            return rows[0]["n"] if rows else 0
    except urllib.error.HTTPError as err:
        return f"{err.code}: {err.read().decode()[:200]}"
    except OSError as err:
        return f"0: {str(err)[:200]}"


def counted():
    return {label: count(f"{label}.logs"), other: count(f"{other}.logs")}


def wait_for(addr, path, seconds):
    until = time.time() + seconds
    while time.time() < until:
        if get(addr, path, timeout=2)[0] == 200:
            return round(seconds - (until - time.time()), 1)
        time.sleep(0.2)
    return None


def send(workspace, rows):
    status, said, body = otlp.http(SERVER, "logs", otlp.logs(rows, words="catalog restart row"), f"siglake-workspace: {workspace}")
    return {"status": status, "said": body.decode(errors="replace")[:200], "retry_after": said.get("retry-after")}


acknowledged = {label: 0, other: 0}


def send_many():
    """REQUESTS requests of ROWS rows to each workspace: the statuses they were answered with."""
    statuses = {}
    for _ in range(REQUESTS):
        for workspace in (label, other):
            status = send(workspace, ROWS)["status"]
            statuses[str(status)] = statuses.get(str(status), 0) + 1
            if status == 200:
                acknowledged[workspace] += ROWS
    return statuses


def start_server(name):
    log = open(f"{R}/catalog-restart.{label}.server-{name}.log", "w")
    return subprocess.Popen([S, "serve", "--listen", SERVER, "--sink", "null", "--tables-root", ROOT, "--wal-dir", WAL, "--scratch-dir", "/data/scratch"], stdout=log, stderr=log)


def log_files():
    return sum(1 for _, _, files in os.walk(WAL) for name in files if name.endswith(".wal"))


def wait_counted(seconds):
    """Seconds until each table holds what was acknowledged for it, and what was counted."""
    started, seen = time.time(), {}
    while time.time() - started < seconds:
        seen = counted()
        if seen == acknowledged:
            return round(time.time() - started, 1), seen
        time.sleep(1)
    return None, seen


out = {"label": label, "rows_a_request": ROWS, "requests_a_workspace_each_time": REQUESTS}
server = start_server(0)
out["healthy_after_s"] = wait_for(SERVER, "/healthz", 30)
reader_log = open(f"{R}/catalog-restart.{label}.reader.log", "w")
reader = subprocess.Popen([Q, "serve", "--listen", READER, "--follow-ms", "500"], stdout=reader_log, stderr=reader_log)
out["reader_ready_after_s"] = wait_for(READER, "/readyz", 30)

# With the database: rows that are committed before anything is stopped.
out["sent_with_the_database"] = send_many()
out["seconds_to_count_them"], _ = wait_counted(120)
print(f"with the database: {acknowledged} at {at()} s", flush=True)

passes = []
for n, how in enumerate(("killed", "told to end"), 1):
    one = {"the_server_was": how}
    subprocess.run(["pg_ctl", "-D", "/data/pg/data", "-m", "immediate", "-w", "stop"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print(f"the database stopped at {at()} s", flush=True)
    before = dict(acknowledged)
    one["sent_while_away"] = send_many()
    one["acknowledged_while_away"] = {name: acknowledged[name] - before[name] for name in acknowledged}
    if how == "killed":
        server.kill()
        server.wait()
    else:
        told = time.time()
        server.terminate()
        try:
            one["ended_with"] = server.wait(timeout=GRACE)
            one["ended_by_itself_after_s"] = round(time.time() - told, 1)
        except subprocess.TimeoutExpired:
            # As what told it to end would after its time of grace.
            one["ended_by_itself_after_s"] = None
            one["killed_after_s"] = GRACE
            server.kill()
            server.wait()
    one["log_files_left"] = log_files()
    print(f"the server {how} at {at()} s, with {one['log_files_left']} files in its log", flush=True)

    # Started again, with the database still away.
    server = start_server(n)
    time.sleep(10)
    one["started_again_while_away"] = {
        "alive_after_10_s": server.poll() is None, "healthz": get(SERVER, "/healthz", timeout=2)[0], "readyz": get(SERVER, "/readyz", timeout=2)[0],
        "request": send(label, 3) if server.poll() is None else None,
    }
    if (one["started_again_while_away"]["request"] or {}).get("status") == 200:
        acknowledged[label] += 3

    # The database is back. No request names either table from here until
    # both are counted.
    back = time.time()
    subprocess.run([os.path.join(HERE, "pg_up.sh")], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print(f"the database back at {at()} s", flush=True)
    if server.poll() is not None:
        # It had ended: started once more, as what runs it would by then.
        one["started_once_more_after_the_return"] = True
        server = start_server(f"{n}b")
        one["healthy_after_the_return_s"] = wait_for(SERVER, "/healthz", 60)
    one["ready_after_the_return_s"] = wait_for(SERVER, "/readyz", 60)
    seconds, seen = wait_counted(180)
    one["seconds_to_count_everything_after_the_return"] = None if seconds is None else round(time.time() - back, 1)
    one["acknowledged"], one["counted"] = dict(acknowledged), seen
    one["log_files_left_after"] = log_files()
    again = send(label, 3)
    one["request_after"] = again
    if again["status"] == 200:
        acknowledged[label] += 3
    away = one["started_again_while_away"]
    one["as_wanted"] = bool(
        away["alive_after_10_s"] and away["healthz"] == 200 and away["readyz"] == 503
        and (away["request"] or {}).get("status") == 503 and (away["request"] or {}).get("retry_after") == "1"
        and one["ready_after_the_return_s"] is not None and seconds is not None and again["status"] == 200
        and all(one["acknowledged_while_away"][name] == ROWS * REQUESTS for name in acknowledged)
    )
    passes.append(one)
    print(json.dumps(one), flush=True)

seconds, seen = wait_counted(60)
out.update({"passes": passes, "acknowledged": dict(acknowledged), "counted": seen, "same": bool(seconds is not None and all(one["as_wanted"] for one in passes))})
# Told to end with the database there, it ends by itself.
told = time.time()
for process in (server, reader):
    process.terminate()
for name, process in (("server", server), ("reader", reader)):
    try:
        out[f"the_{name}_ended_with"] = process.wait(timeout=120)
    except subprocess.TimeoutExpired:
        out[f"the_{name}_ended_with"] = None
        process.kill()
out["seconds_to_end"] = round(time.time() - told, 1)
with open(out_path, "a") as file:
    file.write(json.dumps(out) + "\n")
print(json.dumps(out), flush=True)
