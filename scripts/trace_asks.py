#!/usr/bin/env python3
"""Questions asked of a table of spans, a new reader process a question.

    trace_asks.py <label> <table location> <summary.json> [--tries 4] [--server-args "..."] [--drop-caches]
    trace_asks.py <label> <table location> - --logs hippo --questions bench/log-attribute-questions.json
    trace_asks.py <label> <table location> <summary.json> --metrics points --questions bench/metric-questions.json

With --logs the table is one of logs, asked under the name given, and there
is no summary to read a sample trace from. With --metrics it is one of data
points, and `{instance}` and `{route}` in a question are those of the sample
series that `siglake gen-metrics --summary` wrote down.

The questions are bench/trace-questions.json; `{trace}` in one is the id of
the sample trace that `siglake gen-traces --summary` wrote down. Each is
answered first by DuckDB's Iceberg reader over the same table, which shares
no code with siglake (kept in a file beside the table's name, so that it is
worked out once), and then asked of a new reader (`siglake query`): one first
ask and the same again. Prints one JSON line an ask: the time, what the
reader counted of the store, the rows returned and whether they are
DuckDB's.

A question marked "rows" is compared by its number of rows, one marked
"keys" by the times its rows are sorted by (to the microsecond, since rows
that tie at the cut may be either), and a column listed as "loose" within a
tenth: an approximate percentile is not the exact one.
"""
import argparse
import calendar
import datetime
import decimal
import json
import os
import re
import statistics
import subprocess
import time
import urllib.error
import urllib.request

p = argparse.ArgumentParser()
p.add_argument("label")
p.add_argument("table")
p.add_argument("summary")
p.add_argument("--questions", default="bench/trace-questions.json")
p.add_argument("--logs", default="")
p.add_argument("--metrics", default="")
p.add_argument("--tries", type=int, default=4)
p.add_argument("--server-args", default="")
p.add_argument("--truth", default="")
p.add_argument("--binary", default=os.environ.get("SIGLAKE_BIN", "/data/target/release/siglake"), help="the program `siglake`: its `query` command starts the reader's program, siglake-query, from beside it")
p.add_argument("--port", type=int, default=7283)
p.add_argument("--drop-caches", action="store_true")
p.add_argument("--out", default="/data/results/trace-asks.jsonl")
a = p.parse_args()
URL = f"http://127.0.0.1:{a.port}"
location = a.table.rstrip("/")
said = json.load(open(a.summary)) if a.summary != "-" else {}
trace = said.get("sample_trace_id", "")
questions = json.load(open(a.questions))
for q in questions:
    for name, value in (("{trace}", trace), ("{instance}", said.get("sample_instance", "")), ("{route}", said.get("sample_route", ""))):
        q["sql"], q["duckdb"] = q["sql"].replace(name, value), q["duckdb"].replace(name, value)

STAMP = re.compile(r"^(\d{4})-(\d\d)-(\d\d)[T ](\d\d):(\d\d):(\d\d)(?:\.(\d+))?(?:Z|\+00:00)?$")


def plain(value):
    """A value as both engines' answers are compared: a time as microseconds, bytes as hex."""
    if isinstance(value, str):
        m = STAMP.match(value)
        if m:
            return calendar.timegm(tuple(int(x) for x in m.groups()[:6]) + (0, 0, 0)) * 1_000_000 + int((m[7] or "0").ljust(6, "0")[:6])
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).hex()
    if isinstance(value, decimal.Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, datetime.datetime):
        return calendar.timegm(value.utctimetuple()) * 1_000_000 + value.microsecond
    return value


def truth():
    path = a.truth or f"/data/questions/{location.rsplit('/', 1)[-1]}.trace-truth.json"
    if os.path.exists(path):
        return json.load(open(path))
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
    if location.startswith("s3://"):
        con.execute("CREATE SECRET (TYPE S3, PROVIDER credential_chain, REGION 'us-west-2')")
        hint = con.execute(f"SELECT content FROM read_text('{location}/metadata/version-hint.text')").fetchone()[0]
    else:
        hint = open(f"{location}/metadata/version-hint.text").read()
    table = f"iceberg_scan('{location}/metadata/v{int(hint.strip())}.metadata.json')"
    out = {"table": location, "metadata_version": int(hint.strip()), "answers": {}}
    for q in questions:
        started = time.time()
        rows = con.execute(q["duckdb"].replace("{T}", table).replace("{trace}", trace)).fetchall()
        out["answers"][q["id"]] = {"rows": [[plain(v) for v in row] for row in rows], "seconds": round(time.time() - started, 2)}
    os.makedirs(os.path.dirname(path), exist_ok=True)
    json.dump(out, open(path, "w"))
    return out


def compare(q, reply, want):
    """None when the answer is DuckDB's, or what differs."""
    rows = [[plain(r.get(c)) for c in reply["columns"]] for r in reply["rows"]]
    if len(rows) != len(want):
        return f"{len(rows)} rows, expected {len(want)}"
    if q.get("compare") == "rows":
        return None
    if q.get("compare") == "keys":
        mine = sorted(r[0] // 1000 for r in rows)
        return None if mine == sorted(w[0] for w in want) else "different sort keys"
    loose = set(q.get("loose", []))
    for mine, theirs in zip(rows, want):
        for i, (x, y) in enumerate(zip(mine, theirs)):
            if i in loose:
                if abs(float(x) - float(y)) > 0.1 * abs(float(y)):
                    return f"column {i}: {x} against {y}"
            elif isinstance(x, float) or isinstance(y, float):
                # A mean or a sum of fractions, added up in another order.
                if x is None or y is None or abs(float(x) - float(y)) > 1e-9 * max(1.0, abs(float(y))):
                    return f"column {i}: {x!r} against {y!r}"
            elif x != y:
                return f"column {i}: {x!r} against {y!r}"
    return None


def get(path):
    with urllib.request.urlopen(URL + path, timeout=5) as r:
        return r.read().decode()


def ask(sql):
    request = urllib.request.Request(URL + "/api/v1/sql", data=json.dumps({"query": sql}).encode(), headers={"content-type": "application/json"})
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=300) as r:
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
    log = open("/data/results/trace-asks-server.log", "a")
    named = ["--table", f"{a.logs}={location}"] if a.logs else ["--metrics-table", f"{a.metrics}={location}"] if a.metrics else ["--traces-table", f"spans={location}"]
    server = subprocess.Popen([a.binary, "query"] + named + ["--listen", f"127.0.0.1:{a.port}"] + a.server_args.split(), stdout=log, stderr=log)
    for _ in range(3000):
        try:
            if get("/readyz").strip() == "ok":
                return server
        except OSError:
            time.sleep(0.002)
    raise RuntimeError("the reader did not start")


expected = truth()["answers"]
summary = []
with open(a.out, "a") as out:
    for q in questions:
        server = start()
        tries = []
        for n in range(1, a.tries + 1):
            ms, reply = ask(q["sql"])
            line = {"label": a.label, "table": location, "id": q["id"], "name": q["name"], "try": n, "ms": round(ms, 3)}
            if "error" in reply:
                line["error"] = reply["error"]
            else:
                differs = compare(q, reply, expected[q["id"]]["rows"])
                line.update({"rows": len(reply["rows"]), "stats": reply.get("stats") or {}, "answer": "matches" if differs is None else "differs"})
                if differs:
                    line["differs"] = differs
            out.write(json.dumps(line) + "\n")
            out.flush()
            tries.append(line)
        server.terminate()
        server.wait()
        later = [t["ms"] for t in tries[1:] if "error" not in t]
        last = tries[-1]
        summary.append(
            f"{q['id']} {q['name']:18s} first {tries[0]['ms']:8.1f} ms  again {statistics.median(later) if later else float('nan'):8.1f} ms  "
            f"gets {last.get('stats', {}).get('gets')}  MB {round(last.get('stats', {}).get('bytes', 0) / 1e6, 1)}  "
            + ("ERROR " + last["error"][:120] if "error" in last else ("matches" if all(t.get("answer") == "matches" for t in tries) else "DIFFERS " + str(next((t.get("differs") for t in tries if t.get("differs")), ""))))
        )
print("\n".join(summary))
print(f"trace asks {a.label} done: {sum(1 for s in summary if s.endswith('matches'))} of {len(summary)} match")
