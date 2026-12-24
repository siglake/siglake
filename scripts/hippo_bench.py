#!/usr/bin/env python3
"""Run the Hippodrome benchmark's 57 queries against the reader (`siglake query`), the way
siglake 0.5's benchmark runs them against siglake.

    hippo_bench.py <label> <table location> [--rounds 3] [--tries 3] [--only Q01,Q02]
                   [--truth answers.json] [--server-args "..."] [--drop-caches]

For each round and each query: the server process is stopped and started
again, so that it holds nothing; it is asked the query --tries times. The
first try is the cold one. Before it the reader has read the table's version
and its list of files, and nothing of the files; with --ready-unread it has
read nothing, and its counters are checked for that. As in siglake 0.5's
benchmark, a query's cold time is the median of its first tries, and its hot
time the fastest of its later tries. Times are taken here, around the HTTP
request.

Each first answer is compared with DuckDB's (scripts/hippo_truth.py). Appends
one line per try to /data/results/hippo-bench.jsonl and one line per query to
/data/results/hippo-bench-summary.jsonl.
"""
import argparse
import calendar
import json
import os
import re
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request

p = argparse.ArgumentParser()
p.add_argument("label")
p.add_argument("table")
p.add_argument("--rounds", type=int, default=3)
p.add_argument("--tries", type=int, default=3)
p.add_argument("--only", default="")
p.add_argument("--queries", default="bench/hippodrome-queries.json")
# Unless told: DuckDB's answers to the benchmark's own questions, which the checkout keeps (bench/hippodrome-truth.json,
# made by scripts/hippo_truth.py from a table of the corpus), and nothing to compare with for other questions.
p.add_argument("--truth", default=None)
p.add_argument("--binary", default=os.environ.get("SIGLAKE_BIN", "/data/target/release/siglake"), help="the program `siglake`: its `query` command starts the reader's program, siglake-query, from beside it")
p.add_argument("--server-args", default="")
p.add_argument("--port", type=int, default=7280)
p.add_argument("--drop-caches", action="store_true")
p.add_argument("--out", default="/data/results")
a = p.parse_args()
URL = f"http://127.0.0.1:{a.port}"

queries = json.load(open(a.queries))
if a.only:
    wanted = set(a.only.split(","))
    queries = [q for q in queries if q["id"] in wanted]
if a.truth is None and a.queries == "bench/hippodrome-queries.json":
    a.truth = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "bench", "hippodrome-truth.json")
# A file of answers that was named, or is the benchmark's own, and cannot be read is an error: a run whose answers
# were compared with nothing looks like any other in its timings.
truth = {t["id"]: t for t in json.load(open(a.truth))} if a.truth else {}

STAMP = re.compile(r"^(\d{4})-(\d\d)-(\d\d)[T ](\d\d):(\d\d):(\d\d)(?:\.(\d+))?(?:Z|\+00:00)?$")


def plain(value):
    """A timestamp as siglake prints it, as microseconds; anything else as it is."""
    if isinstance(value, str):
        m = STAMP.match(value)
        if m:
            seconds = calendar.timegm(tuple(int(x) for x in m.groups()[:6]) + (0, 0, 0))
            return {"us": seconds * 1_000_000 + int((m[7] or "0").ljust(6, "0")[:6])}
    return value


def key(row):
    return json.dumps(row, sort_keys=True)


def compare(q, reply, expected):
    """None when the answer is the expected one, or what differs."""
    rows = [[plain(r.get(c)) for c in reply["columns"]] for r in reply["rows"]]
    want = expected["rows"]
    if expected["kind"] == "qualifying_rows":
        limit = int(re.search(r"LIMIT\s+(\d+)\s*$", q["sql"], re.I)[1])
        n = min(limit, want[0][0])
        return None if len(rows) == n else f"{len(rows)} rows, expected {n} of the {want[0][0]} that qualify"
    if len(rows) != len(want):
        return f"{len(rows)} rows, expected {len(want)}"
    limited = re.search(r"LIMIT\s+\d+\s*$", q["sql"], re.I) is not None
    if not expected["ordered"] or not limited:
        if sorted(map(key, rows)) != sorted(map(key, want)):
            return "different rows"
        if expected["ordered"]:
            # Rows that tie may come in any order: the sort key must agree.
            column = 0 if q["sql"].rstrip().lower().endswith("order by minute") else len(reply["columns"]) - 1
            if [key(r[column]) for r in rows] != [key(r[column]) for r in want]:
                return "different order"
        return None
    # Ordered and cut off: rows tied with the last one kept are interchangeable.
    column = 0 if q["family"] == "recent" else len(reply["columns"]) - 1
    if [key(r[column]) for r in rows] != [key(r[column]) for r in want]:
        return "different sort keys"
    last = key(want[-1][column]) if want else None
    if sorted(key(r) for r in rows if key(r[column]) != last) != sorted(key(r) for r in want if key(r[column]) != last):
        return "different rows above the cut"
    return None


def get(path):
    with urllib.request.urlopen(URL + path, timeout=5) as r:
        return r.read().decode()


def ask(sql):
    request = urllib.request.Request(URL + "/api/v1/sql", data=json.dumps({"query": sql}).encode(), headers={"content-type": "application/json"})
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=120) as r:
            body = r.read()
    except urllib.error.HTTPError as e:
        return (time.perf_counter() - started) * 1e3, {"error": e.read().decode()[:500]}
    except OSError as e:
        return (time.perf_counter() - started) * 1e3, {"error": str(e)[:500]}
    return (time.perf_counter() - started) * 1e3, json.loads(body)


def start():
    subprocess.run(["pkill", "-x", "siglake-query"], check=False)
    time.sleep(0.2)
    if a.drop_caches:
        subprocess.run(["sudo", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"], check=True)
    log = open(f"{a.out}/hippo-bench-server.log", "a")
    launched = time.perf_counter()
    server = subprocess.Popen([a.binary, "query", "--table", f"hippo={a.table}", "--listen", f"127.0.0.1:{a.port}"] + a.server_args.split(), stdout=log, stderr=log)
    for _ in range(2000):
        try:
            if get("/readyz").strip() == "ok":
                break
        except OSError:
            time.sleep(0.002)
    else:
        raise RuntimeError("the reader did not start")
    ready = time.perf_counter()
    # A server says it is ready once it has read each table's version and
    # its list of files, and nothing of the files: what that took of the
    # store is kept beside the first question, which no longer holds it. One
    # started with --ready-unread has read nothing at all.
    stats = json.loads(get("/stats"))
    if "--ready-unread" in a.server_args:
        assert stats["gets"] == 0, "the server read from the store before its first query"
    return server, launched, ready, stats


def said_version():
    """What the reader says it is: a release's number and commit, or nothing
    for a program from before it could say."""
    said = subprocess.run([a.binary, "--version"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    return said.stdout.strip() if said.returncode == 0 else None


def held():
    """The most the reader's questions have held together since it started,
    and the most they may, from its /metrics; nothing from a reader that
    does not say."""
    found = {}
    try:
        for line in get("/metrics").splitlines():
            name, _, value = line.partition(" ")
            if name in ("siglake_query_questions_memory_peak_bytes", "siglake_query_questions_memory_limit_bytes"):
                found[name.removeprefix("siglake_query_questions_memory_").removesuffix("_bytes")] = int(float(value))
    except OSError:
        pass
    return found


PROGRAM = said_version()
tries = []
verdicts = {}
peaks = {}
with open(f"{a.out}/hippo-bench.jsonl", "a") as out:
    for r in range(a.rounds):
        for q in queries:
            server, launched, ready, at_ready = start()
            for t in range(a.tries):
                ms, reply = ask(q["sql"])
                line = {"label": a.label, "id": q["id"], "round": r + 1, "try": t + 1, "ms": round(ms, 3)}
                if t == 0:
                    # From starting the process to its first answer, as the
                    # published run reports it: starting, the wait until it
                    # says it is ready, the check that it has read nothing,
                    # and the question.
                    line["launch_to_ready_ms"] = round((ready - launched) * 1e3, 3)
                    line["ready_gets"], line["ready_bytes"] = at_ready["gets"], at_ready["bytes"]
                    line["launch_to_first_ms"] = round((time.perf_counter() - launched) * 1e3, 3)
                if "error" in reply:
                    line["error"] = reply["error"]
                else:
                    line.update(rows=reply["row_count"], stats=reply["stats"])
                    if r == 0 and t == 0:
                        verdicts[q["id"]] = compare(q, reply, truth[q["id"]]) if q["id"] in truth else "not checked"
                        if verdicts[q["id"]]:
                            line["differs"] = verdicts[q["id"]]
                tries.append(line)
                out.write(json.dumps(line) + "\n")
                out.flush()
            # What this question's asks held at most: the reader is its own.
            at_end = held()
            if "peak" in at_end:
                peaks[q["id"]] = max(peaks.get(q["id"], 0), at_end["peak"])
                peaks["limit"] = at_end.get("limit")
            server.terminate()
            server.wait()
        print(f"round {r + 1} done", flush=True)

summary = []
for q in queries:
    mine = [t for t in tries if t["id"] == q["id"]]
    errors = [t["error"] for t in mine if "error" in t]
    cold = [t for t in mine if t["try"] == 1 and "error" not in t]
    hot = [t for t in mine if t["try"] > 1 and "error" not in t]
    row = {"label": a.label, "table": a.table, "id": q["id"], "family": q["family"], "rounds": a.rounds, "tries": a.tries, "answer": "error" if errors else (verdicts.get(q["id"]) or "matches")}
    if PROGRAM:
        row["program"] = PROGRAM
    if q["id"] in peaks:
        row.update(held_peak_bytes=peaks[q["id"]], held_limit_bytes=peaks.get("limit"))
    if errors:
        row["error"] = errors[0]
    if cold:
        first = cold[0]["stats"]
        row.update(cold_ms=round(statistics.median(t["ms"] for t in cold), 1), cold_gets=first["gets"], cold_bytes=first["bytes"], rows=cold[0]["rows"])
        row.update(launch_to_first_ms=round(statistics.median(t["launch_to_first_ms"] for t in cold), 1), launch_to_ready_ms=round(statistics.median(t["launch_to_ready_ms"] for t in cold), 1))
    if hot:
        best = min(hot, key=lambda t: t["ms"])
        row.update(hot_ms=round(best["ms"], 1), hot_gets=best["stats"]["gets"], hot_bytes=best["stats"]["bytes"])
        # Each later try by itself, for the published statistic: the lower
        # of the medians of the second tries and of the third.
        row["later_ms"] = [round(t["ms"], 3) for t in hot]
        row["stats_hot"] = {k: v for k, v in best["stats"].items() if k not in ("elapsed_ms", "plan_ms", "gets", "bytes")}
    summary.append(row)
with open(f"{a.out}/hippo-bench-summary.jsonl", "a") as out:
    for row in summary:
        out.write(json.dumps(row) + "\n")


def geomean(values):
    values = [v for v in values if v]
    return round(statistics.geometric_mean(values), 1) if values else None


ok = sum(1 for s in summary if s["answer"] == "matches")
print(f"{a.label}: {ok} of {len(summary)} answers match; cold geomean {geomean([s.get('cold_ms') for s in summary])} ms, hot {geomean([s.get('hot_ms') for s in summary])} ms")
if any("held_peak_bytes" in s for s in summary):
    most = max(summary, key=lambda s: s.get("held_peak_bytes", 0))
    print(f"{a.label}: by {PROGRAM}; the most a question held was {most['held_peak_bytes'] / 2**20:.1f} MiB ({most['id']}), of {(most.get('held_limit_bytes') or 0) / 2**20:.0f} MiB it might")
for s in summary:
    print(s["id"], s["family"], s.get("cold_ms"), s.get("hot_ms"), s.get("cold_gets"), s.get("hot_gets"), s["answer"], s.get("error", "")[:160])
print("hippo-bench done", flush=True)
