#!/usr/bin/env python3
"""What the programs do with a store that fails.

    store_faults_check.py <label> <out.jsonl>

Run by scripts/store_faults_check.sh, which has made the workspace <label>
in the catalog on this machine. In the environment: SIGLAKE_BIN and SIGLAKE_QUERY_BIN
(the two programs), TABLES_ROOT, LOGS (the payload), RATE, LOAD_SECS, FAULTS
(what the server and the compactor are started with in SIGLAKE_STORE_FAULTS),
READER_FAULTS (the same for the reader), KILL (1: the server is killed in
the middle of the load and started again) and COMPACT_EXTRA (more settings
for the compactor).

Started here: a compactor and a server with FAULTS, a reader with
READER_FAULTS, a reader without faults that is the judge, and the load.
Every five seconds while the load goes on: what each program says it has
done and how many faults were put into its store's answers, and one of the
questions below asked of the reader with faults. When the load has ended
the table is counted by both readers and every question is asked of both;
then the programs are told to end, the table is put in order (siglake
upkeep) with faults and then without, and a reader started new counts it
again.

The last line appended to <out.jsonl> has "same" true when nothing that was
acknowledged is missing or there twice, by either reader's count and again
after the upkeep, the reader with faults gave the judge's answer to every
question (asked again when it said it could not), the processes are the
ones that were started, and faults were in fact put into all three. With
KILL=1 rows may be there twice (a request the server had taken and not yet
acknowledged when it was killed is sent again), and "nothing_lost" says
whether none is missing.
"""
import json
import os
import re
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

label, out_path = sys.argv[1:3]
S, Q, ROOT, LOGS = (os.environ[name] for name in ("SIGLAKE_BIN", "SIGLAKE_QUERY_BIN", "TABLES_ROOT", "LOGS"))
RATE, LOAD_SECS = int(os.environ["RATE"]), int(os.environ["LOAD_SECS"])
FAULTS, READER_FAULTS = os.environ["FAULTS"], os.environ["READER_FAULTS"]
UPKEEP_FAULTS = os.environ.get("UPKEEP_FAULTS", "delete=0.3")
KILL = bool(os.environ.get("KILL"))
# FAULTS with for-secs=<n>: the faults end so long after a program's start, and the check says what came after.
ENDED_AFTER = next((float(part.split("=")[1]) for part in FAULTS.split(",") if part.strip().startswith("for-secs=")), None)
R = "/data/results"
SERVER, COMPACTOR, READER, JUDGE = "127.0.0.1:4341", "127.0.0.1:9471", "127.0.0.1:7301", "127.0.0.1:7302"
WAL = f"/data/wal-{label}"
TABLE = f"{label}.logs"
QUESTIONS = {
    "count": f"select count(*) as n from {TABLE}",
    "a word": f"select count(*) as n from {TABLE} where word_terms(body, 'read')",
    "by service": f"select service_name, count(*) as n from {TABLE} group by service_name order by n desc, service_name limit 10",
    "oldest and newest": f"select min(timestamp_ns) as oldest, max(timestamp_ns) as newest from {TABLE}",
    "the newest rows of a word": f"select timestamp_ns, body from {TABLE} where word_terms(body, 'error') order by timestamp_ns desc, body limit 20",
}
began = time.time()
at = lambda: round(time.time() - began, 1)


def start(name, argv, faults=None):
    env = {k: v for k, v in os.environ.items() if k != "SIGLAKE_STORE_FAULTS"}
    if faults:
        env["SIGLAKE_STORE_FAULTS"] = faults
    log = open(f"{R}/store-faults.{label}.{name}.log", "a")
    return subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT, env=env)


def start_server():
    return start("server", [S, "serve", "--listen", SERVER, "--sink", "null", "--tables-root", ROOT, "--compactor", "--wal-dir", WAL, "--scratch-dir", "/data/scratch",
                            "--stats-log", f"{R}/store-faults.{label}.stats.jsonl"], FAULTS)


def start_reader(name, addr, faults=None):
    return start(name, [Q, "serve", "--listen", addr, "--follow-ms", "500"], faults)


def get(addr, path, timeout=5):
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


def wait_for(addr, path, seconds):
    until = time.time() + seconds
    while time.time() < until:
        if get(addr, path, timeout=2)[0] == 200:
            return True
        time.sleep(0.2)
    return False


def ask(addr, sql, timeout=120):
    """(status, the rows or what was said instead, seconds)."""
    request = urllib.request.Request(f"http://{addr}/api/v1/sql", data=json.dumps({"query": sql}).encode(), headers={"content-type": "application/json"})
    started = time.time()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as reply:
            return 200, json.loads(reply.read())["rows"], round(time.time() - started, 3)
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode()[:400], round(time.time() - started, 3)
    except (OSError, ValueError) as err:
        return 0, str(err)[:200], round(time.time() - started, 3)


def kind_of(status, said):
    """What a question without an answer was told: its status and kind."""
    if status == 200:
        return "200"
    try:
        return f"{status} {json.loads(said).get('kind')}"
    except (ValueError, AttributeError, TypeError):
        return f"{status}"


def asked_until_answered(addr, sql, tries):
    """(the rows, how often it was asked, what it was told the times it was not answered)."""
    told = []
    for n in range(1, tries + 1):
        status, rows, _ = ask(addr, sql)
        if status == 200:
            return rows, n, told
        told.append(f"{kind_of(status, rows)}: {str(rows)[:160]}")
        time.sleep(0.5)
    return None, tries, told


def by_kind(name):
    """The faults put into a program's store by kind, as its log last said (at most ten seconds behind)."""
    last = None
    try:
        for line in open(f"{R}/store-faults.{label}.{name}.log", errors="replace"):
            if line.startswith("store faults put in so far: "):
                last = line
    except OSError:
        return None
    return {kind: int(n) for kind, n in re.findall(r"([a-z-]+) (\d+)", last.split(": ", 1)[1])} if last else None


def lines(name, pattern):
    try:
        return sum(1 for line in open(f"{R}/store-faults.{label}.{name}.log", errors="replace") if re.search(pattern, line))
    except OSError:
        return None


compactor = start("compactor", [S, "compact", "--namespace", label, "--name", f"compact-{label}", "--find-secs", "2", "--scratch-dir", "/data/scratch", "--listen", COMPACTOR,
                                "--upkeep-keep-secs", "60", "--upkeep-interval-secs", "20", "--upkeep-orphan-secs", "0"] + os.environ.get("COMPACT_EXTRA", "").split(), FAULTS)
server = start_server()
if not wait_for(SERVER, "/healthz", 60):
    sys.exit("the server did not come up")
reader = start_reader("reader", READER, READER_FAULTS)
judge = start_reader("judge", JUDGE)
ready = {"reader": wait_for(READER, "/readyz", 120), "judge": wait_for(JUDGE, "/readyz", 120)}
sent_path = f"{R}/store-faults.{label}.sent.jsonl"
load = start("loadgen", [S, "loadgen", "--label", label, "--target", SERVER, "--server-config=store faults check", "--out", sent_path, "--payloads", LOGS, "--connections", "8",
                         "--workspaces", label, "--rows-per-second", str(RATE), "--seconds", str(LOAD_SECS), "--request-timeout-secs", "0", "--retry-failed"]
             # The sender waits for the server to have committed what it sent, by the server's own count: one started again counts from nothing.
             + ([] if KILL else ["--wait-committed"]))
print(json.dumps({"at_s": at(), "started": True, "ready": ready}), flush=True)
first = [compactor.pid, server.pid, reader.pid, judge.pid]

# 1. The load, and a question of the reader with faults every five seconds.
samples, killed, names = [], None, list(QUESTIONS)
until = time.time() + LOAD_SECS + 700
while time.time() < until and load.poll() is None:
    started = time.time()
    if KILL and killed is None and at() >= LOAD_SECS / 2:
        before = stats(SERVER)
        server.kill()
        server.wait()
        server = start_server()
        killed = {"at_s": at(), "taken_before": before.get("records_in"), "committed_before": before.get("rows_committed"), "up_again": wait_for(SERVER, "/healthz", 120)}
        print(json.dumps({"killed": killed}), flush=True)
    took, merged, read = stats(SERVER), stats(COMPACTOR), stats(READER)
    name = names[len(samples) % len(names)]
    status, rows, seconds = ask(READER, QUESTIONS[name], timeout=60)
    one = {
        "at_s": at(), "taken": took.get("records_in"), "committed": took.get("rows_committed"), "upload_retries": took.get("upload_retries"), "rss_bytes": took.get("rss_bytes"),
        "server_merges": took.get("merges"), "server_merge_failures": took.get("merge_failures"),
        "faults": {"server": took.get("store_faults"), "compactor": merged.get("store_faults"), "reader": read.get("store_faults")},
        "merges": merged.get("merges"), "merge_failures": merged.get("merge_failures"), "upkeep_objects": merged.get("upkeep_objects"), "compactor_rss_bytes": merged.get("rss_bytes"),
        "question": name, "told": kind_of(status, rows), "said": None if status == 200 else str(rows)[:300], "seconds": seconds,
        "alive": [p.poll() is None for p in (compactor, server, reader, judge)],
    }
    samples.append(one)
    print(json.dumps(one), flush=True)
    time.sleep(max(0.0, 5 - (time.time() - started)))
load_ended = load.poll() is not None
if not load_ended:
    load.kill()
    load.wait()
if KILL:
    # The server started again has committed what it read back from its log and what it took since.
    since = time.time()
    while time.time() - since < 300:
        took = stats(SERVER)
        if took.get("records_in") is not None and took.get("records_in") == took.get("rows_committed") and not took.get("uncommitted_batches"):
            break
        time.sleep(1)
sent = json.loads(open(sent_path).read().splitlines()[-1]) if os.path.exists(sent_path) and os.path.getsize(sent_path) > 0 else {}
acknowledged = sent.get("rows")

# 2. The table counted by the judge and by the reader with faults.
by_judge, since = None, time.time()
while time.time() - since < 180:
    status, rows, _ = ask(JUDGE, QUESTIONS["count"])
    by_judge = rows[0]["n"] if status == 200 and rows else f"{status}: {rows}"
    if by_judge == acknowledged:
        break
    time.sleep(2)
by_reader, since = None, time.time()
while time.time() - since < 180:
    rows, _, _ = asked_until_answered(READER, QUESTIONS["count"], 20)
    by_reader = rows[0]["n"] if rows else None
    if by_reader == by_judge:
        break
    time.sleep(2)

# 3. Every question of both: the reader with faults is asked again when it says it could not answer.
answers = {}
for name, sql in QUESTIONS.items():
    right, _, _ = asked_until_answered(JUDGE, sql, 3)
    rows, tries, told = asked_until_answered(READER, sql, 40)
    answers[name] = {"asked": tries, "told_when_not_answered": told[:5], "same": rows is not None and rows == right, "rows": None if right is None else len(right)}
end = {"server": stats(SERVER), "compactor": stats(COMPACTOR), "reader": stats(READER)}
same_processes = [p.pid for p in (compactor, server, reader, judge)] == first and all(p.poll() is None for p in (compactor, server, reader, judge))
if KILL:
    same_processes = compactor.pid == first[0] and all(p.poll() is None for p in (compactor, server, reader, judge))

# 4. The programs are told to end: the server commits what it took first.
ended = {}
for name, process in (("reader", reader), ("judge", judge), ("server", server), ("compactor", compactor)):
    started = time.time()
    process.send_signal(signal.SIGTERM)
    try:
        process.wait(timeout=300)
        ended[name] = {"seconds": round(time.time() - started, 1), "code": process.returncode}
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
        ended[name] = {"seconds": None, "code": "killed after 300 s"}
log_files = sum(1 for _, _, files in os.walk(WAL) for name in files if name.endswith(".wal"))


# 5. The table put in order, with faults and then without, and counted again.
def upkeep(faults):
    env = {k: v for k, v in os.environ.items() if k != "SIGLAKE_STORE_FAULTS"}
    env["SIGLAKE_CATALOG_TABLE"] = TABLE
    if faults:
        env["SIGLAKE_STORE_FAULTS"] = faults
    ran = subprocess.run([S, "upkeep", "--table", f"{ROOT}/{label}/logs", "--keep-secs", "0", "--orphan-secs", "0"], env=env, capture_output=True, text=True)
    try:
        report = json.loads(ran.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        report = {"said": (ran.stderr or ran.stdout)[-400:]}
    report["code"] = ran.returncode
    return report


kept = ("versions_retired", "data_files", "index_files", "metadata_files", "orphans", "orphan_bytes", "unknown", "rows_left", "versions_left", "seconds", "error", "said", "code")
with_faults = upkeep(UPKEEP_FAULTS)
without = upkeep(None)
once_more = upkeep(None)
judge = start_reader("judge-after", JUDGE)
after, since = None, time.time()
if wait_for(JUDGE, "/readyz", 120):
    while time.time() - since < 60:
        status, rows, _ = ask(JUDGE, QUESTIONS["count"])
        after = rows[0]["n"] if status == 200 and rows else f"{status}: {rows}"
        if after == acknowledged:
            break
        time.sleep(2)
judge.terminate()
judge.wait()

told = {}
for one in samples:
    told[one["told"]] = told.get(one["told"], 0) + 1
# Once the faults are over (ten seconds allowed for what was under way): what failed and what was merged from then on.
after_faults = None
if ENDED_AFTER is not None:
    later = [one for one in samples if one["at_s"] >= ENDED_AFTER + 10]
    if later:
        gone = lambda name: (later[-1][name] or 0) - (later[0][name] or 0)
        after_faults = {
            "seconds": round(later[-1]["at_s"] - later[0]["at_s"], 1), "asked": len(later), "answered": sum(1 for one in later if one["told"] == "200"),
            "upload_retries": gone("upload_retries"), "server_merge_failures": gone("server_merge_failures"), "server_merges": gone("server_merges"),
            "compactor_merge_failures": gone("merge_failures"), "faults": {name: (later[-1]["faults"][name] or 0) - (later[0]["faults"][name] or 0) for name in later[0]["faults"]},
            "server_merges_before": later[0]["server_merges"], "server_merge_failures_before": later[0]["server_merge_failures"],
        }
pick = lambda stats, names: {name: stats.get(name) for name in names}
put_in = {name: end[name].get("store_faults") for name in ("server", "compactor", "reader")}
out = {
    "label": label, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "payload": os.path.basename(LOGS), "rate": RATE, "load_seconds": LOAD_SECS,
    "faults": {"server_and_compactor": FAULTS, "reader": READER_FAULTS, "upkeep_by_hand": UPKEEP_FAULTS}, "server_killed": killed,
    "faults_put_in": put_in, "faults_by_kind_as_last_logged": {name: by_kind(name) for name in ("server", "compactor", "reader")},
    "server": pick(end["server"], ("records_in", "rows_committed", "files_uploaded", "upload_retries", "commits", "commit_conflicts", "merges", "merge_commits", "merge_failures", "rows_merged",
                                   "rejected", "refused_full", "request_wait_max_ns")),
    "server_memory_bytes_most": max((one["rss_bytes"] or 0 for one in samples), default=None),
    "compactor": pick(end["compactor"], ("merges", "old_merges", "rows_merged", "merge_commits", "merge_failures", "commit_conflicts", "upkeep_runs", "upkeep_objects", "upload_retries")),
    "compactor_memory_bytes_most": max((one["compactor_rss_bytes"] or 0 for one in samples), default=None),
    "reader_while_loading": {"asked": len(samples), "told": told, "slowest_answered_s": max((one["seconds"] for one in samples if one["told"] == "200"), default=None),
                             "said_when_not_answered": sorted({re.sub(r"[0-9a-f-]{30,}|\d+", "N", one["said"])[:200] for one in samples if one["said"]})[:6]},
    "once_the_faults_were_over": after_faults,
    "load": {k: sent.get(k) for k in ("rows", "errors", "retries", "reconnects", "resent", "timed_out", "send_seconds", "latency_ms_p50", "latency_ms_p99", "latency_ms_max")},
    "load_ended": load_ended, "acknowledged": acknowledged, "counted_by_a_reader_without_faults": by_judge, "counted_by_the_reader_with_faults": by_reader,
    "answers": answers, "processes_the_same": same_processes, "told_to_end": ended, "log_files_left": log_files,
    "lines": {name: {"failed": lines(name, r"failed|could not|error"), "panic_or_abort": lines(name, r"(?i)panic|abort")} for name in ("server", "compactor", "reader")},
    "upkeep_with_faults": pick(with_faults, kept), "upkeep_without": pick(without, kept), "upkeep_once_more": pick(once_more, kept), "counted_after_upkeep": after,
}
whole = all(isinstance(n, int) for n in (acknowledged, by_judge, by_reader, after))
out["rows_more_than_acknowledged"] = by_judge - acknowledged if whole else None
out["nothing_lost"] = bool(whole and by_judge >= acknowledged and by_reader == by_judge == after and end["server"].get("records_in") == end["server"].get("rows_committed"))
out["faults_put_into_all_three"] = all((put_in[name] or 0) > 0 for name in put_in)
out["same"] = bool(
    whole and by_judge == by_reader == after == acknowledged and all(one["same"] for one in answers.values()) and same_processes and sent.get("errors") == 0
    and out["faults_put_into_all_three"] and once_more.get("orphans") == 0 and "error" not in without
)
with open(out_path, "a") as file:
    file.write(json.dumps(out) + "\n")
print(json.dumps(out))
