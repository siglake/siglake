#!/usr/bin/env python3
"""Very many small tables on one server, a compactor and a reader.

    many_tables.py <label> <tables> <out.jsonl>

Run by scripts/many_tables.sh, which has started the three programs and the
load: <tables> connections, each sending to a table of its own in the
namespace <label>, RATE rows a second among them all. In the environment:
PIDS (server, compactor, reader, loadgen), TABLES_ROOT, RATE, LOAD_SECS and
ASKED (how many of the tables the reader is asked of while the load runs).

Every ten seconds while the load goes on: each program's memory, threads
and open files, what the server has taken, committed and has open, how many
connections the catalog's database holds and how many statements it has
answered, and a count asked of the reader for one of the first ASKED
tables in turn. When the load has ended every table is counted by the
reader, twenty a question, and the sum set beside what was acknowledged;
then the reader, which now follows every table, is watched for a minute.

The last line appended to <out.jsonl> has "same" true when the counts add
up to what was acknowledged, no request failed for good and the processes
are the ones that were started.
"""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

label, tables, out_path = sys.argv[1], int(sys.argv[2]), sys.argv[3]
PIDS = dict(zip(("compactor", "reader", "loadgen"), (int(pid) for pid in os.environ["PIDS"].split())))
KILLED = bool(os.environ.get("KILL"))


def server_pid():
    """The server's process: another one once it was killed and started again."""
    try:
        return int(open(os.environ["SERVER_PID_FILE"]).read())
    except (OSError, ValueError):
        return 0


FIRST_SERVER = server_pid()
ROOT, RATE, LOAD_SECS, ASKED = os.environ["TABLES_ROOT"], int(os.environ["RATE"]), int(os.environ["LOAD_SECS"]), int(os.environ.get("ASKED", "5"))
SERVER, COMPACTOR, READER = "127.0.0.1:4341", "127.0.0.1:9471", "127.0.0.1:7301"
R = "/data/results"
NAMES = [f"{label}.t{n:03d}" for n in range(1, tables + 1)]
began = time.time()
at = lambda: round(time.time() - began, 1)


def get(addr, path, timeout=10):
    try:
        with urllib.request.urlopen(f"http://{addr}{path}", timeout=timeout) as reply:
            return reply.status, reply.read().decode()
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode()[:300]
    except OSError as err:
        return 0, str(err)[:200]


def stats(addr):
    status, body = get(addr, "/stats")
    try:
        return json.loads(body) if status == 200 else {}
    except ValueError:
        return {}


def ask(sql, timeout=120):
    request = urllib.request.Request(f"http://{READER}/api/v1/sql", data=json.dumps({"query": sql}).encode(), headers={"content-type": "application/json"})
    started = time.time()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as reply:
            return 200, json.loads(reply.read())["rows"], round(time.time() - started, 3)
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode()[:300], round(time.time() - started, 3)
    except (OSError, ValueError) as err:
        return 0, str(err)[:200], round(time.time() - started, 3)


def process(pid):
    """A process's memory, threads, open files and processor seconds."""
    try:
        status = dict(line.split(":", 1) for line in open(f"/proc/{pid}/status"))
        fields = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
        ticks = os.sysconf("SC_CLK_TCK")
        return {"rss_bytes": int(status["VmRSS"].split()[0]) * 1024, "threads": int(status["Threads"]), "files": len(os.listdir(f"/proc/{pid}/fd")),
                "cpu_s": round((int(fields[11]) + int(fields[12])) / ticks, 1)}
    except (OSError, KeyError, ValueError, IndexError):
        return None


def database():
    """The connections the catalog's database holds for its user, and the statements it has answered so far."""
    env = dict(os.environ, PGPASSWORD=open("/data/pg/password").read().strip())
    sql = "select (select count(*) from pg_stat_activity where usename = 'siglake'), (select xact_commit + xact_rollback from pg_stat_database where datname = 'siglake')"
    ran = subprocess.run(["psql", "-h", "127.0.0.1", "-U", "siglake", "-d", "siglake", "-Atc", sql], env=env, capture_output=True, text=True)
    try:
        connections, statements = ran.stdout.strip().split("|")
        return int(connections), int(statements)
    except ValueError:
        return None, None


samples = []


def sample(phase, asked=None):
    took, merged, read = stats(SERVER), stats(COMPACTOR), stats(READER)
    connections, statements = database()
    one = {
        "at_s": at(), "phase": phase, "server": process(server_pid()), "compactor": process(PIDS["compactor"]), "reader": process(PIDS["reader"]),
        "taken": took.get("records_in"), "committed": took.get("rows_committed"), "tables_open": took.get("tables_open"), "tables_closed": took.get("tables_closed"),
        "commits": took.get("commits"), "files_uploaded": took.get("files_uploaded"), "rejected": took.get("rejected"), "refused_full": took.get("refused_full"),
        "requests": took.get("requests"), "server_merges": took.get("merges"), "merge_failures": took.get("merge_failures"), "heap_live_bytes": took.get("heap_live_bytes"),
        "heap_committed_bytes": took.get("heap_committed_bytes"), "compactor_merges": (merged.get("merges") or 0) + (merged.get("old_merges") or 0), "compactor_tables": merged.get("compactor_tables"),
        "reader_gets": read.get("gets"), "database_connections": connections, "database_statements": statements,
    }
    if asked is not None:
        status, rows, seconds = ask(f"select count(*) as n from {asked}", timeout=60)
        one.update(asked=asked, status=status, seconds=seconds, said=None if status == 200 else str(rows)[:200])
    samples.append(one)
    print(json.dumps(one), flush=True)
    return one


# 1. The load.
n, heap_kept = 0, False
while os.path.exists(f"/proc/{PIDS['loadgen']}") and at() < LOAD_SECS + 900:
    started = time.time()
    sample("load", NAMES[n % min(ASKED, tables)] if at() > 20 else None)
    n += 1
    if not heap_kept and at() > LOAD_SECS - 30:
        # Where the server's large live allocations were made, if it remembers.
        heap_kept = True
        status, said = get(SERVER, "/heap", timeout=120)
        if status == 200 and said.startswith("remembered"):
            open(f"{R}/many.{label}.heap.txt", "w").write(said)
    time.sleep(max(0.0, 10 - (time.time() - started)))
sent_path = f"{R}/many.{label}.sent.jsonl"
for _ in range(30):
    if os.path.exists(sent_path) and os.path.getsize(sent_path) > 0:
        break
    time.sleep(1)
sent = json.loads(open(sent_path).read().splitlines()[-1]) if os.path.exists(sent_path) and os.path.getsize(sent_path) > 0 else {}
acknowledged = sent.get("rows")
if KILLED:
    # The server that was started again counts from nothing: it has
    # committed all it holds when it has committed what it took, the rows
    # read back from the log among them.
    for _ in range(300):
        took = stats(SERVER)
        if took.get("records_in") is not None and took.get("records_in") == took.get("rows_committed") and took.get("uploads_in_flight") == 0:
            break
        time.sleep(1)
at_end = sample("ended")

# 2. Every table counted, twenty a question.
counted, failed, slowest, count_began = {}, [], 0.0, time.time()
for start in range(0, tables, 20):
    names = NAMES[start:start + 20]
    sql = " union all ".join(f"select '{name}' as t, count(*) as n from {name}" for name in names)
    for attempt in range(5):
        status, rows, seconds = ask(sql, timeout=300)
        slowest = max(slowest, seconds)
        if status == 200:
            counted.update({row["t"]: row["n"] for row in rows})
            break
        time.sleep(2)
    else:
        failed.append({"tables": names[0] + " ..", "status": status, "said": str(rows)[:200]})
count_seconds = round(time.time() - count_began, 1)
total = sum(counted.values())

# 3. The reader follows every table now: a minute of that, nothing asked.
before = sample("following")
time.sleep(60)
after = sample("following")
per_s = lambda name: None if before.get(name) is None or after.get(name) is None else round((after[name] - before[name]) / (after["at_s"] - before["at_s"]), 1)
follow = {
    "reader_cpu_cores": None if not (before["reader"] and after["reader"]) else round((after["reader"]["cpu_s"] - before["reader"]["cpu_s"]) / (after["at_s"] - before["at_s"]), 2),
    "reader_store_requests_per_s": per_s("reader_gets"), "database_statements_per_s": per_s("database_statements"), "reader": after["reader"],
}

load = [one for one in samples if one["phase"] == "load" and one["at_s"] > 60]
most = lambda program, what: max((one[program][what] for one in load if one[program]), default=None)
asks = [one for one in load if one.get("status") is not None]
span = (load[-1]["at_s"] - load[0]["at_s"]) if len(load) > 1 else None
rate = lambda name: None if not span or load[0].get(name) is None or load[-1].get(name) is None else round((load[-1][name] - load[0][name]) / span, 1)
out = {
    "label": label, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "tables": tables, "rate_rows_per_s": RATE, "load_seconds": LOAD_SECS, "payload": os.path.basename(os.environ.get("PAYLOAD", "")),
    "server_settings": os.environ.get("SERVE_EXTRA", ""),
    "tables_open_most": max((one["tables_open"] or 0 for one in samples), default=None), "tables_closed": at_end.get("tables_closed"),
    "server": {"rss_bytes_most": most("server", "rss_bytes"), "threads_most": most("server", "threads"), "files_most": most("server", "files"),
               "cpu_cores": None if not span or not (load[0]["server"] and load[-1]["server"]) else round((load[-1]["server"]["cpu_s"] - load[0]["server"]["cpu_s"]) / span, 2),
               "heap_live_bytes_most": max((one["heap_live_bytes"] or 0 for one in load), default=None), "heap_committed_bytes_most": max((one["heap_committed_bytes"] or 0 for one in load), default=None)},
    "compactor": {"rss_bytes_most": most("compactor", "rss_bytes"), "threads_most": most("compactor", "threads"), "files_most": most("compactor", "files"),
                  "cpu_cores": None if not span or not (load[0]["compactor"] and load[-1]["compactor"]) else round((load[-1]["compactor"]["cpu_s"] - load[0]["compactor"]["cpu_s"]) / span, 2),
                  "merges": at_end.get("compactor_merges"), "tables": at_end.get("compactor_tables")},
    "reader_while_loading": {"rss_bytes_most": most("reader", "rss_bytes"), "asked": len(asks), "answered": sum(1 for one in asks if one["status"] == 200),
                             "slowest_s": max((one["seconds"] for one in asks if one["status"] == 200), default=None)},
    # A server that was killed counts from nothing again: no rates of it.
    "per_second_while_loading": None if KILLED else {"commits": rate("commits"), "files_uploaded": rate("files_uploaded"), "requests": rate("requests"), "database_statements": rate("database_statements")},
    "database_connections_most": max((one["database_connections"] or 0 for one in samples), default=None),
    "server_merges": at_end.get("server_merges"), "merge_failures": at_end.get("merge_failures"), "rejected": at_end.get("rejected"), "told_to_send_again_for_want_of_room": at_end.get("refused_full"),
    "load": {k: sent.get(k) for k in ("rows", "errors", "retries", "reconnects", "resent", "timed_out", "send_seconds", "committed_seconds", "latency_ms_p50", "latency_ms_p99", "latency_ms_max")},
    "acknowledged": acknowledged, "counted": total, "tables_counted": len(counted), "rows_of_a_table": {"least": min(counted.values(), default=None), "most": max(counted.values(), default=None)},
    "count_seconds": count_seconds, "slowest_count_of_twenty_s": slowest, "counts_failed": failed,
    "reader_following_every_table": follow,
    "processes_the_same": all(os.path.exists(f"/proc/{PIDS[name]}") for name in ("compactor", "reader")) and (KILLED or server_pid() == FIRST_SERVER) and os.path.exists(f"/proc/{server_pid()}"),
    "server_killed": KILLED,
}
if KILLED:
    out["server_started_again"] = server_pid() != FIRST_SERVER
    out["more_than_acknowledged"] = None if acknowledged is None else total - acknowledged
    out["nothing_lost"] = bool(acknowledged and total >= acknowledged and len(counted) == tables and not failed and out["processes_the_same"] and out["server_started_again"])
out["same"] = bool(acknowledged and total == acknowledged and len(counted) == tables and not failed and out["processes_the_same"] and sent.get("errors") == 0)
with open(out_path, "a") as file:
    file.write(json.dumps(out) + "\n")
print(json.dumps(out))
