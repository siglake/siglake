#!/usr/bin/env python3
"""Ask a query server the same questions of one table again and again.

    soak_ask.py <port> <namespace.table> <reader's pid> <out.jsonl> <stop file> [seconds between, default 30] [logs | traces | metrics, default logs]

Appends one JSON line a round: when, what each question took in milliseconds
as the asker saw it (or what the server said when it failed), the rows the
table had by the first, and the reader's memory. Ends when the stop file is
there.

With a kind named, the table's rows are taken to carry the time they were
sent at, and the questions are that kind's: the rows of the last five
minutes and how old the newest of them is, which says how far behind the
sender the reader's answers are, and the latest rows; of spans, one trace by
its id; of data points, one metric's mean over the five minutes.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

port, table, pid, out, stop = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
every = float(sys.argv[6]) if len(sys.argv) > 6 else 30.0
kind = sys.argv[7] if len(sys.argv) > 7 else None
URL = f"http://127.0.0.1:{port}/api/v1/sql"
ASKS = {
    "all_rows": f"SELECT count(*) AS n FROM {table}",
    "word": f"SELECT count(*) AS n FROM {table} WHERE word_terms(body, 'error')",
    "top_services": f"SELECT service_name, count(*) AS n FROM {table} GROUP BY service_name ORDER BY n DESC, service_name LIMIT 10",
    "latest_25": f"SELECT timestamp_ns, service_name, body FROM {table} ORDER BY timestamp_ns DESC LIMIT 25",
}
RECENT_S = 300


def of_kind(now_ns, seen):
    """The questions of a round of a table whose rows carry the time they were sent at."""
    since = now_ns - RECENT_S * 10**9
    asks = {
        "all_rows": f"SELECT count(*) AS n FROM {table}",
        "recent": f"SELECT count(*) AS n, max(timestamp_ns) AS newest FROM {table} WHERE timestamp_ns >= {since}",
    }
    if kind == "logs":
        asks["recent_word"] = f"SELECT count(*) AS n FROM {table} WHERE timestamp_ns >= {since} AND word_terms(body, 'error')"
        asks["recent_services"] = f"SELECT service_name, count(*) AS n FROM {table} WHERE timestamp_ns >= {since} GROUP BY service_name ORDER BY n DESC, service_name LIMIT 10"
        asks["latest_25"] = f"SELECT timestamp_ns, service_name, body FROM {table} ORDER BY timestamp_ns DESC LIMIT 25"
    elif kind == "traces":
        asks["recent_slowest"] = f"SELECT span_name, service_name, duration_ns FROM {table} WHERE timestamp_ns >= {since} ORDER BY duration_ns DESC LIMIT 10"
        asks["latest_25"] = f"SELECT timestamp_ns, trace_id, span_name FROM {table} ORDER BY timestamp_ns DESC LIMIT 25"
        if seen.get("trace"):
            asks["one_trace"] = f"SELECT span_name, service_name, timestamp_ns, duration_ns FROM {table} WHERE trace_id = X'{seen['trace']}' ORDER BY timestamp_ns LIMIT 1000"
    else:
        asks["recent_metrics"] = f"SELECT metric_name, count(*) AS n FROM {table} WHERE timestamp_ns >= {since} GROUP BY metric_name ORDER BY n DESC, metric_name LIMIT 10"
        asks["latest_25"] = f"SELECT timestamp_ns, metric_name, service_name FROM {table} ORDER BY timestamp_ns DESC LIMIT 25"
        if seen.get("metric"):
            name = seen["metric"].replace("'", "''")
            asks["one_metric"] = f"SELECT count(*) AS n, avg(value_double) AS mean FROM {table} WHERE metric_name = '{name}' AND timestamp_ns >= {since}"
    return asks


def cell(rows, name, at):
    """One value of an answer's first row, whichever way the rows are given."""
    if not rows:
        return None
    return rows[0].get(name) if isinstance(rows[0], dict) else rows[0][at]


def ask(sql):
    request = urllib.request.Request(URL, data=json.dumps({"query": sql}).encode(), headers={"content-type": "application/json"})
    began = time.time()
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            body = json.loads(response.read())
        return round((time.time() - began) * 1e3, 1), body.get("rows")
    except urllib.error.HTTPError as err:
        return f"{err.code}: {err.read().decode(errors='replace')[:200]}", None
    except Exception as err:  # the server gone, or a time out
        return f"{type(err).__name__}: {err}"[:200], None


def rss_gib():
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmRSS:"):
                return round(int(line.split()[1]) / 2**20, 2)
    except OSError:
        return None


seen = {}
while not os.path.exists(stop):
    began = time.time()
    line = {"unix_ms": int(began * 1e3)}
    for name, sql in (of_kind(int(began * 1e9), seen) if kind else ASKS).items():
        asked_at = time.time()
        took, rows = ask(sql)
        line[name] = took
        if name == "all_rows" and rows:
            line["rows"] = cell(rows, "n", 0)
        if name == "recent" and rows:
            line["recent_rows"] = cell(rows, "n", 0)
            newest = cell(rows, "newest", 1)
            # How old the newest row was when the question was asked.
            line["newest_age_s"] = round(asked_at - int(newest) / 1e9, 2) if newest is not None else None
        if name == "latest_25" and rows:
            # What the next round asks for by name.
            trace, metric = cell(rows, "trace_id", 1), cell(rows, "metric_name", 1)
            if kind == "traces" and isinstance(trace, str) and len(trace) == 32:
                seen["trace"] = trace
            if kind == "metrics" and isinstance(metric, str):
                seen["metric"] = metric
        if name in ("one_trace", "one_metric") and rows is not None:
            line[name + "_rows"] = len(rows) if name == "one_trace" else cell(rows, "n", 0)
    line["reader_rss_gib"] = rss_gib()
    with open(out, "a") as f:
        f.write(json.dumps(line) + "\n")
    while time.time() - began < every and not os.path.exists(stop):
        time.sleep(0.5)
