#!/usr/bin/env python3
"""What the programs do while the catalog's database is away.

    catalog_away_check.py <label> <server> <reader> <rate> <out.jsonl>

Run by scripts/catalog_away_check.sh, which has started a server of the
workspace <label>, a compactor and a reader, all three with the catalog in
Postgres on this machine, and a load of <rate> log records a second that
goes on for the whole check. In the environment: BEFORE, AWAY and AFTER
(seconds with the database, without it and with it again), SIGLAKE_BIN and
SIGLAKE_QUERY_BIN (the two programs), TABLES_ROOT, and PIDS (the three
processes, to see that they are the same ones at the end).

Every five seconds: what the server has taken and committed, whether the
reader answers for the table it knows, and whether each says it is ready.
While the database is away, once each: a table the reader has not been asked
of yet, a reader started new, a server started new and sent a request, and a
request to the standing server for a workspace it has not opened. And at
the end of the time away three requests of one row to the table under load,
which a server that is full by then answers 429 with Retry-After: 1 once
each has waited as long as a request may (docs/otlp-endpoint.md), and one
with room takes; they are left out where the server lets a request wait
however long (--max-wait-secs 0 in SERVE_EXTRA). Then the database is
started again, and the check waits for the load to end and counts the
tables.

The last line appended to <out.jsonl> has "same" true when nothing that was
acknowledged is missing or there twice, the three processes are the ones
that were started, the reader answered for the table it knew throughout,
and the server committed again once the database was back.
"""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

import otlp_contract_check as otlp

label, server, reader, rate, out_path = sys.argv[1:6]
rate = int(rate)
BEFORE, AWAY, AFTER = (int(os.environ[name]) for name in ("BEFORE", "AWAY", "AFTER"))
S, Q, ROOT = os.environ["SIGLAKE_BIN"], os.environ["SIGLAKE_QUERY_BIN"], os.environ["TABLES_ROOT"]
PIDS = [int(pid) for pid in os.environ["PIDS"].split()]
R = "/data/results"
NEW_READER, NEW_SERVER = "127.0.0.1:7302", "127.0.0.1:4342"
# HANG=1: the database is not stopped but frozen. Its connections stay
# open, the system takes new ones, and nothing is answered on any of them.
HANG = bool(os.environ.get("HANG"))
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


def ask(addr, sql, timeout=30):
    """(status, the first row or what was said instead, seconds)."""
    request = urllib.request.Request(f"http://{addr}/api/v1/sql", data=json.dumps({"query": sql}).encode(), headers={"content-type": "application/json"})
    started = time.time()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as reply:
            rows = json.loads(reply.read())["rows"]
            return 200, rows[0] if rows else None, round(time.time() - started, 3)
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode()[:400], round(time.time() - started, 3)
    except OSError as err:
        return 0, str(err)[:200], round(time.time() - started, 3)


def stats():
    status, body = get(server, "/stats")
    try:
        return json.loads(body) if status == 200 else {}
    except ValueError:
        return {}


def alive():
    return [os.path.exists(f"/proc/{pid}") for pid in PIDS]


samples = []


def sample(phase):
    took = stats()
    status, row, seconds = ask(reader, f"select count(*) as n from {label}.logs", timeout=20)
    one = {
        "at_s": at(), "phase": phase, "taken": took.get("records_in"), "committed": took.get("rows_committed"),
        "waiting_batches": took.get("uncommitted_batches"), "waiting_log_bytes": took.get("uncommitted_log_bytes"), "waiting_kept_bytes": took.get("uncommitted_kept_bytes"),
        "workers_waited_s": round((took.get("uncommitted_wait_ns") or 0) / 1e9, 1), "rss_bytes": took.get("rss_bytes"),
        "server_ready": get(server, "/healthz")[0], "reader_ready": get(reader, "/readyz")[0],
        "reader_status": status, "reader_rows": row.get("n") if status == 200 and row else None, "reader_seconds": seconds, "alive": alive(),
    }
    samples.append(one)
    print(json.dumps(one), flush=True)
    return one


def watch(phase, seconds, every=5):
    until = time.time() + seconds
    while time.time() < until:
        started = time.time()
        sample(phase)
        time.sleep(max(0.0, min(every - (time.time() - started), until - time.time())))


def wait_for(addr, path, seconds):
    until = time.time() + seconds
    while time.time() < until:
        if get(addr, path, timeout=2)[0] == 200:
            return round(seconds - (until - time.time()), 1)
        time.sleep(0.2)
    return None


def send_logs(addr, workspace, rows):
    status, said, body = otlp.http(addr, "logs", otlp.logs(rows, words="catalog away row"), f"siglake-workspace: {workspace}")
    return {"status": status, "said": body.decode(errors="replace")[:300], "retry_after": said.get("retry-after")}


out = {"label": label, "rate_rows_per_s": rate, "seconds": {"before": BEFORE, "away": AWAY, "after": AFTER}, "the_database_was": "frozen" if HANG else "stopped"}
env = dict(os.environ)

# 1. With the database, from the load's first rows: a load generator reads
# its payload file before it sends.
until = time.time() + 180
while time.time() < until and not stats().get("records_in"):
    time.sleep(0.5)
began = time.time()
watch("before", BEFORE)
other = f"{label}b"
before_stop = stats()

# 2. The database is stopped, at once and not kindly: its connections are cut.
if HANG:
    subprocess.run(["pkill", "-STOP", "-x", "postgres"])
else:
    subprocess.run(["pg_ctl", "-D", "/data/pg/data", "-m", "immediate", "-w", "stop"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
stopped = time.time()
print(f"the database {'frozen' if HANG else 'stopped'} at {at()} s", flush=True)
watch("away", 15)

# A table the standing reader has not been asked of, and so has to find.
status, said, seconds = ask(reader, f"select count(*) as n from {label}.traces")
out["reader_asked_of_a_table_it_had_not_found"] = {"status": status, "said": said, "seconds": seconds}
# A reader started new.
log = open(f"{R}/catalog-away.{label}.new-reader.log", "w")
new_reader = subprocess.Popen([Q, "serve", "--listen", NEW_READER, "--follow-ms", "500"], stdout=log, stderr=log, env=env)
ready = wait_for(NEW_READER, "/readyz", 10)
status, said, seconds = ask(NEW_READER, f"select count(*) as n from {label}.logs") if new_reader.poll() is None else (None, "it had ended", 0)
out["reader_started_new"] = {"ended_with": new_reader.poll(), "ready_after_s": ready, "asked": {"status": status, "said": said, "seconds": seconds}}
# A request to the standing server for a workspace it has not opened.
out["request_for_a_workspace_not_yet_opened"] = send_logs(server, other, 3)
# A server started new, and a request to it.
log = open(f"{R}/catalog-away.{label}.new-server.log", "w")
os.makedirs(f"/data/wal-{label}-new", exist_ok=True)
new_server = subprocess.Popen([S, "serve", "--listen", NEW_SERVER, "--sink", "null", "--tables-root", ROOT, "--wal-dir", f"/data/wal-{label}-new", "--scratch-dir", "/data/scratch"], stdout=log, stderr=log, env=env)
healthy = wait_for(NEW_SERVER, "/healthz", 10)
out["server_started_new"] = {"ended_with": new_server.poll(), "healthy_after_s": healthy, "said_ready_while_away": get(NEW_SERVER, "/readyz", timeout=2)[0],
                             "request": send_logs(NEW_SERVER, label, 5) if new_server.poll() is None else None}
watch("away", max(0, AWAY - (time.time() - stopped)))
# Requests of this check's own to the table under load: taken where the
# server has room, and where it has none told so as the endpoint's page says.
waits_however_long = "--max-wait-secs 0" in os.environ.get("SERVE_EXTRA", "")
own = [] if waits_however_long else [send_logs(server, label, 1) for _ in range(3)]
out["requests_at_the_end_of_the_time_away"] = [{"status": one["status"], "retry_after": one["retry_after"], "said": None if one["status"] == 200 else one["said"]} for one in own]
own_rows = sum(1 for one in own if one["status"] == 200)
at_return = stats()
# What was tried may have waited past the time it was to be away for.
out["seconds"]["away_in_fact"] = round(time.time() - stopped, 1)

# 3. The database is started again.
# Timed from before it is started: a commit may be made while the script
# that starts it is still returning.
back = time.time()
if HANG:
    subprocess.run(["pkill", "-CONT", "-x", "postgres"])
else:
    subprocess.run([os.path.join(os.path.dirname(os.path.abspath(__file__)), "pg_up.sh")], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
print(f"the database back at {at()} s, {round(time.time() - back, 1)} s after it was started", flush=True)
first_commit = None
# When the two that were started while it was away first say they are ready.
ready_again = {}
until = time.time() + AFTER
while time.time() < until:
    for name, addr in (("reader", NEW_READER), ("server", NEW_SERVER)):
        if name not in ready_again and get(addr, "/readyz", timeout=2)[0] == 200:
            ready_again[name] = round(time.time() - back, 1)
    one = sample("after")
    if first_commit is None and (one["committed"] or 0) > (at_return.get("rows_committed") or 0):
        first_commit = round(time.time() - back, 1)
    time.sleep(2 if first_commit is None else 5)
# What was asked while it was away, asked again.
status, said, seconds = ask(reader, f"select count(*) as n from {label}.traces")
out["reader_asked_of_that_table_again"] = {"status": status, "said": said, "seconds": seconds}
if new_reader.poll() is None:
    status, said, seconds = ask(NEW_READER, f"select count(*) as n from {label}.logs")
    out["reader_started_new"]["asked_after"] = {"status": status, "said": said if status != 200 else "answered", "seconds": seconds}
    new_reader.terminate()
    new_reader.wait()
again = send_logs(server, other, 3)
out["request_for_that_workspace_again"] = again
out["reader_started_new"]["ready_after_the_return_s"] = ready_again.get("reader")
out["server_started_new"]["ready_after_the_return_s"] = ready_again.get("server")
# Alive and not ready while there was no catalog to find a table in, and ready once there was.
out["started_new_not_ready_until_the_catalog_answered"] = bool(
    out["reader_started_new"]["ready_after_s"] is None and out["server_started_new"]["said_ready_while_away"] == 503 and len(ready_again) == 2
)
new_rows = 0
if new_server.poll() is None:
    request = send_logs(NEW_SERVER, label, 5)
    out["server_started_new"]["request_after"] = request
    new_rows = sum(5 for one in (out["server_started_new"]["request"], request) if one and one["status"] == 200)
    # Told to end, it commits what it took first.
    new_server.terminate()
    new_server.wait()

# 4. The load ends, and the tables are counted.
sent_path = f"{R}/catalog-away.{label}.sent.jsonl"
# The sender waits for what it sent to be committed, which after a long
# time away is a long list.
until = time.time() + max(600, AWAY)
while time.time() < until and not (os.path.exists(sent_path) and os.path.getsize(sent_path) > 0):
    time.sleep(2)
sent = json.loads(open(sent_path).read().splitlines()[-1]) if os.path.exists(sent_path) and os.path.getsize(sent_path) > 0 else {}
acknowledged = sent.get("rows")
other_rows = sum(3 for one in (out["request_for_a_workspace_not_yet_opened"], again) if one["status"] == 200)
wanted = {"logs": (acknowledged or 0) + new_rows + own_rows, "other": other_rows}
counted, since = {}, time.time()
while time.time() - since < 120:
    counted = {}
    for name, table in (("logs", f"{label}.logs"), ("other", f"{other}.logs")):
        status, row, _ = ask(reader, f"select count(*) as n from {table}")
        counted[name] = row.get("n") if status == 200 and row else f"{status}: {row}"
    if counted == wanted:
        break
    time.sleep(2)
end = stats()
away = [one for one in samples if one["phase"] == "away"]
taken_away = (at_return.get("records_in") or 0) - (before_stop.get("records_in") or 0)
out.update({
    "taken_while_away": taken_away, "share_of_the_rate_taken_while_away": round(taken_away / (rate * out["seconds"]["away_in_fact"]), 2),
    "committed_while_away": (at_return.get("rows_committed") or 0) - (before_stop.get("rows_committed") or 0),
    "waiting_at_the_return": (at_return.get("records_in") or 0) - (at_return.get("rows_committed") or 0),
    "log_bytes_waiting_at_the_return": at_return.get("uncommitted_log_bytes"), "log_bytes_that_may_wait": at_return.get("uncommitted_log_limit_bytes"),
    "kept_bytes_waiting_at_the_return": at_return.get("uncommitted_kept_bytes"), "workers_waited_s": round(((end.get("uncommitted_wait_ns") or 0) - (before_stop.get("uncommitted_wait_ns") or 0)) / 1e9, 1),
    "server_memory_bytes": {"before": before_stop.get("rss_bytes"), "most_while_away": max((one["rss_bytes"] or 0 for one in away), default=None), "at_the_return": at_return.get("rss_bytes")},
    "seconds_to_the_first_commit_after": first_commit,
    "reader_answers_while_away": {"asked": len(away), "answered": sum(1 for one in away if one["reader_status"] == 200), "slowest_s": max((one["reader_seconds"] for one in away), default=None)},
    "reader_said_ready_while_away": sorted({one["reader_ready"] for one in away}), "server_said_ready_while_away": sorted({one["server_ready"] for one in away}),
    "load": {k: sent.get(k) for k in ("rows", "errors", "retries", "reconnects", "resent", "timed_out", "send_seconds", "latency_ms_p50", "latency_ms_p99", "latency_ms_max")},
    "acknowledged": wanted, "counted": counted, "server_taken": end.get("records_in"), "server_committed": end.get("rows_committed"),
    "processes_the_same": all(alive()),
    # A server that is full: the requests it told to send again, the longest one waited that it took, and the segments still on their way to its workers.
    "told_to_send_again_for_want_of_room": end.get("refused_full"), "longest_wait_for_room_s": None if end.get("request_wait_max_ns") is None else round(end["request_wait_max_ns"] / 1e9, 3),
    "segments_on_their_way_at_the_end": end.get("segments_handing"), "sender_gives_up_after_s": float(os.environ.get("TIMEOUT") or 0),
})
# With a sender that gives up: every row the server took is in a table, and none the sender was acknowledged is missing.
whole = all(isinstance(n, int) for n in counted.values())
# (new_rows went to the server started new, a process of its own, and are not among this one's.)
out["nothing_lost"] = bool(whole and sum(counted.values()) - new_rows == end.get("records_in") == end.get("rows_committed") and counted["logs"] >= wanted["logs"] and counted["other"] >= wanted["other"])
out["rows_more_than_acknowledged"] = sum(counted.values()) - sum(wanted.values()) if whole else None
# What needs the catalog is told to ask again, by the reader and by the server.
unfound, new_reader_said = out["reader_asked_of_a_table_it_had_not_found"], (out["reader_started_new"].get("asked") or {})
out["told_to_ask_again"] = bool(
    unfound["status"] == 503 and '"kind":"catalog"' in str(unfound["said"])
    and new_reader_said.get("status") == 503 and '"kind":"catalog"' in str(new_reader_said.get("said"))
    and out["request_for_a_workspace_not_yet_opened"]["status"] == 503 and out["request_for_a_workspace_not_yet_opened"]["retry_after"] == "1"
    and ((out["server_started_new"].get("request") or {}).get("status") == 503)
)
# A request the server had no room for is answered 429 and told when to send again.
out["without_room_told_429"] = all(one["status"] == 429 and one["retry_after"] == "1" for one in own if one["status"] != 200)
out["same"] = bool(
    acknowledged and counted == wanted and out["processes_the_same"] and first_commit is not None and out["without_room_told_429"]
    and out["reader_answers_while_away"]["answered"] == out["reader_answers_while_away"]["asked"] > 0
    and sent.get("errors") == 0 and out["told_to_ask_again"]
)
with open(out_path, "a") as file:
    file.write(json.dumps(out) + "\n")
print(json.dumps(out))
