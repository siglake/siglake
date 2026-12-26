#!/usr/bin/env python3
"""sql_contract_check.py <label> <addr A> <pid A> <addr B> <pid B> <addr C> <pid C> <out.jsonl>

What the reader's SQL endpoint promises (docs/sql-endpoint.md), asked of a
real table of logs through three readers of it that are already listening:
A on its defaults, B with no most rows of its own, two questions at once
and twenty seconds a question, C with 4 GiB for what its questions hold.
The answers that are not JSON are read back by Python's csv, by curl, and
by pyarrow where it is installed (`pip install pyarrow`): without it the
Arrow stream and the Parquet file are taken and not read.
Prints what it saw as it goes and appends one line of JSON, with "same"
true when everything was as written.
"""
import csv
import datetime
import http.client
import io
import json
import socket
import subprocess
import sys
import threading
import time

LABEL, A, PID_A, B, PID_B, C, PID_C, OUT = sys.argv[1:9]
NDJSON = "application/x-ndjson"
wrong = []


def expect(what, ok, seen=None):
    print(("ok   " if ok else "WRONG"), what, "" if seen is None else json.dumps(seen)[:300], flush=True)
    if not ok:
        wrong.append(what)


def connect(addr, timeout=900):
    host, port = addr.split(":")
    return http.client.HTTPConnection(host, int(port), timeout=timeout)


def get(addr, path):
    conn = connect(addr, 30)
    conn.request("GET", path)
    body = conn.getresponse().read().decode()
    conn.close()
    return body


def metrics(addr):
    found = {}
    for line in get(addr, "/metrics").splitlines():
        if line.startswith("#") or "{" in line:
            continue
        name, _, value = line.partition(" ")
        found[name.removeprefix("siglake_query_")] = float(value)
    return found


def rss(pid, peak=False):
    for line in open(f"/proc/{pid}/status"):
        if line.startswith("VmHWM:" if peak else "VmRSS:"):
            return int(line.split()[1]) / 1048576  # GiB
    return 0.0


def forget_peak(pid):
    with open(f"/proc/{pid}/clear_refs", "w") as refs:
        refs.write("5")


def whole(addr, body, path="/api/v1/sql", raw=None):
    """(status, reply as JSON or text, seconds, headers)"""
    conn = connect(addr)
    began = time.time()
    conn.request("POST", path, raw if raw is not None else json.dumps(body).encode(), {"content-type": "application/json"})
    resp = conn.getresponse()
    text = resp.read().decode()
    took = time.time() - began
    headers = dict(resp.getheaders())
    conn.close()
    try:
        return resp.status, json.loads(text), took, headers
    except ValueError:
        return resp.status, text, took, headers


def lines(addr, body, keep=True, stop_after_bytes=None):
    """(status, lines of rows kept, last line, seconds, bytes, lines)"""
    conn = connect(addr)
    began = time.time()
    conn.request("POST", "/api/v1/sql", json.dumps(body).encode(), {"content-type": "application/json", "accept": NDJSON})
    resp = conn.getresponse()
    rows, last, taken, count = [], None, 0, 0
    if resp.status != 200:
        last = json.loads(resp.read().decode())
    else:
        while True:
            line = resp.readline()
            if not line:
                break
            taken += len(line)
            count += 1
            if stop_after_bytes and taken > stop_after_bytes:
                # The asker goes without a word.
                conn.sock.shutdown(socket.SHUT_RDWR)
                conn.sock.close()
                return resp.status, rows, None, time.time() - began, taken, count
            if not keep and line.startswith(b'{"rows":'):
                # Taken and not read: what the asker does with a line is not timed.
                continue
            said = json.loads(line)
            if "rows" in said:
                rows.extend(said["rows"])
            else:
                last = said if count > 1 else last
                first = said if count == 1 else None
                if first is not None and "columns" not in first:
                    last = first
    conn.close()
    return resp.status, rows, last, time.time() - began, taken, count


def last_columns(addr, sql):
    """The columns of an answer, as its first line of JSON names them."""
    conn = connect(addr)
    conn.request("POST", "/api/v1/sql", json.dumps({"query": sql, "max_rows": 0}).encode(), {"content-type": "application/json", "accept": NDJSON})
    resp = conn.getresponse()
    first = resp.readline()
    resp.read()
    conn.close()
    return json.loads(first).get("columns")


out = {"label": LABEL}

# 1. An answer whole, and what a row and a table's columns look like.
status, reply, took, _ = whole(A, {"query": "select * from logs limit 3"})
expect("a question is answered whole", status == 200 and reply["row_count"] == 3 and reply["truncated"] is False and len(reply["rows"]) == 3, [status, took])
print("a row:", json.dumps(reply["rows"][0])[:1500])
print("the keys of the reply:", sorted(reply.keys()), "and of its stats:", sorted(reply["stats"].keys()))
status, reply, took, _ = whole(A, {"query": "describe logs"})
expect("describe gives a table's columns", status == 200 and reply["columns"] == ["column_name", "data_type", "is_nullable"], [status, reply.get("row_count")])
for row in reply["rows"]:
    print("  column:", row["column_name"], "|", row["data_type"], "|", row["is_nullable"])
# How many rows a table has and between which times they lie is known from the
# list of its files: asked together, no row is read. Each is then asked a way
# that does read (the first row by time, and the last).
span = "select count(*) as n, min(timestamp_ns) as oldest, max(timestamp_ns) as newest from logs"
status, reply, took, _ = whole(A, {"query": span})
table_rows, oldest, newest = reply["rows"][0]["n"], reply["rows"][0]["oldest"], reply["rows"][0]["newest"]
out["table_rows"] = table_rows
print("the table:", reply["rows"][0], f"in {took:.2f} s")
status, again, took_again, _ = whole(A, {"query": span})
status, counted, _, _ = whole(A, {"query": "select count(*) as n from logs"})
status, first, _, _ = whole(A, {"query": "select timestamp_ns from logs order by timestamp_ns limit 1"})
status, last, _, _ = whole(A, {"query": "select timestamp_ns from logs order by timestamp_ns desc limit 1"})
out["count_and_span"] = {
    "seconds": round(took, 3), "store_requests": reply["stats"]["gets"], "store_bytes": reply["stats"]["bytes"],
    "seconds_again": round(took_again, 4), "store_requests_again": again["stats"]["gets"], "store_bytes_again": again["stats"]["bytes"],
}
expect("a count with the oldest and the newest time is answered from the list of files, and is right",
       took < 5 and took_again < 0.5 and again["stats"]["bytes"] == 0 and again["rows"] == reply["rows"]
       and (table_rows, oldest, newest) == (counted["rows"][0]["n"], first["rows"][0]["timestamp_ns"], last["rows"][0]["timestamp_ns"]),
       [out["count_and_span"], reply["rows"][0], counted["rows"], first["rows"], last["rows"]])

# 2. An answer held whole is cut at the server's most rows, and says so.
forget_peak(PID_A)
status, reply, took, _ = whole(A, {"query": "select timestamp_ns, severity_text from logs"})
expect("an answer sent whole is cut at 100,000 rows and says so", status == 200 and reply["row_count"] == 100000 and len(reply["rows"]) == 100000 and reply["truncated"] is True, [status, reply.get("row_count"), reply.get("truncated")])
out["whole_cut"] = {"rows": reply.get("row_count"), "seconds": round(took, 3), "reader_peak_gib": round(rss(PID_A, True), 2)}
status, reply, took, _ = whole(A, {"query": "select timestamp_ns, severity_text from logs", "max_rows": 7})
expect("a question may ask for fewer rows", status == 200 and reply["row_count"] == 7 and reply["truncated"] is True, [status, reply.get("row_count"), round(took, 3)])
status, reply, took, _ = whole(A, {"query": "select timestamp_ns, severity_text from logs", "max_rows": 5000000})
expect("and not for more than the server gives whole", status == 200 and reply["row_count"] == 100000 and reply["truncated"] is True, [status, reply.get("row_count")])

# 3. The same answer a line at a time and whole: the rows, and what the reader holds.
window = 1_000_000_000
while True:
    where = f"timestamp_ns > {newest - window}"
    status, reply, took, _ = whole(A, {"query": f"select count(*) as n from logs where {where}"})
    if reply["rows"][0]["n"] >= 2_000_000 or window > 86_400_000_000_000:
        break
    window *= 2
in_window = reply["rows"][0]["n"]
question = f"select timestamp_ns, service_name, severity_text, body from logs where {where}"
time.sleep(1)
forget_peak(PID_A)
before = rss(PID_A)
status, by_line, last, _, taken, count = lines(A, {"query": question})
expect("a line at a time: every row of the answer, however many, and their count in the last line", status == 200 and len(by_line) == in_window and last == {**last, "row_count": in_window, "truncated": False}, [status, len(by_line), in_window, last and last.get("row_count")])
status, reply, _, _ = whole(B, {"query": question})
key = lambda row: json.dumps(row, sort_keys=True)
expect("the same rows whole from a reader with no most", status == 200 and reply["row_count"] == in_window and sorted(map(key, reply["rows"])) == sorted(map(key, by_line)), [status, reply.get("row_count")])
del reply, by_line
# What the one reader holds for the one answer each way, turn about, once it
# has answered it: the seconds are until the asker has every byte, unread.
both = {"rows": in_window, "window_seconds": window / 1e9, "bytes_in_lines": taken, "lines": count, "a_line_at_a_time": [], "whole": []}
for turn in range(2):
    time.sleep(1)
    forget_peak(PID_B)
    before = rss(PID_B)
    status, _, last, took, _, _ = lines(B, {"query": question}, keep=False)
    both["a_line_at_a_time"].append({"seconds": round(took, 2), "reader_gib_before": round(before, 2), "reader_peak_gib": round(rss(PID_B, True), 2), "rows": last and last.get("row_count")})
    time.sleep(1)
    forget_peak(PID_B)
    before = rss(PID_B)
    conn = connect(B)
    began = time.time()
    conn.request("POST", "/api/v1/sql", json.dumps({"query": question}).encode(), {"content-type": "application/json"})
    resp = conn.getresponse()
    size = len(resp.read())
    took = time.time() - began
    conn.close()
    both["whole"].append({"seconds": round(took, 2), "reader_gib_before": round(before, 2), "reader_peak_gib": round(rss(PID_B, True), 2), "bytes": size})
out["one_answer_both_ways"] = both
grew = lambda turns: max(turn["reader_peak_gib"] - turn["reader_gib_before"] for turn in turns)
expect("the reader holds less for an answer sent a line at a time", grew(both["a_line_at_a_time"]) < grew(both["whole"]) / 2, both)
status, _, last, took, taken, count = lines(A, {"query": "select timestamp_ns, severity_text from logs", "max_rows": 3000000}, keep=False)
expect("a line at a time, cut at the question's own most", status == 200 and last["row_count"] == 3000000 and last["truncated"] is True, [status, last])
out["three_million_rows_by_line"] = {"seconds": round(took, 2), "bytes": taken, "lines": count}
grouped = f"select service_name, severity_text, count(*) as n, min(timestamp_ns) as first from logs where {where} group by service_name, severity_text"
status, by_line, last, _, _, _ = lines(A, {"query": grouped})
status_b, reply, _, _ = whole(B, {"query": grouped})
expect("a count by groups is the same both ways", status == 200 and status_b == 200 and sorted(map(key, by_line)) == sorted(map(key, reply["rows"])) and len(by_line) > 0, [len(by_line), reply.get("row_count")])

# 4. A question that runs as long as it may is given up, and the reading for it ends.
heavy = "select count(distinct body) as n from logs"
status, reply, took, _ = whole(A, {"query": heavy, "timeout_ms": 2000})
at_reply = metrics(A)
expect("a question is given up when its time is out", status == 504 and reply.get("kind") == "time" and 1.9 < took < 3.0, [status, reply, round(took, 2)])
time.sleep(1.5)
soon = metrics(A)
time.sleep(2.5)
later = metrics(A)
out["given_up"] = {
    "seconds_to_the_reply": round(took, 3),
    "store_requests_in_the_1.5s_after": soon["store_requests"] - at_reply["store_requests"],
    "store_requests_in_the_2.5s_after_that": later["store_requests"] - soon["store_requests"],
    "cpu_seconds_in_the_2.5s_after_that": round(later["cpu_user_s"] + later["cpu_sys_s"] - soon["cpu_user_s"] - soon["cpu_sys_s"], 3),
}
expect("and the reading for it ends", out["given_up"]["store_requests_in_the_2.5s_after_that"] == 0 and out["given_up"]["cpu_seconds_in_the_2.5s_after_that"] < 0.5 and later["questions_under_way"] == 0, out["given_up"])
status, _, last, took, taken, count = lines(A, {"query": "select timestamp_ns, body from logs", "timeout_ms": 1500}, keep=False)
expect("a line at a time: the status went first, and the last line says the time was out", status == 200 and last is not None and last.get("kind") == "time" and "row_count" not in last and 1.4 < took < 2.5, [status, last, round(took, 2), count])

# 5. An asker who goes: the question ends without it.
before = metrics(A)
status, _, last, took, taken, count = lines(A, {"query": "select * from logs"}, keep=False, stop_after_bytes=64 << 20)
left = time.time()
while metrics(A)["questions_under_way"] > 0 and time.time() - left < 30:
    time.sleep(0.05)
ended = time.time() - left
time.sleep(1.0)
soon = metrics(A)
time.sleep(2.0)
later = metrics(A)
out["asker_gone"] = {
    "bytes_taken": taken, "seconds_until_the_question_ended": round(ended, 3),
    "store_requests_in_the_2s_after": later["store_requests"] - soon["store_requests"],
    "counted_unanswered": later["questions_failed"] - before["questions_failed"],
}
expect("an asker who goes ends the question", ended < 5 and out["asker_gone"]["store_requests_in_the_2s_after"] == 0 and out["asker_gone"]["counted_unanswered"] == 1, out["asker_gone"])

# 6. A body longer than it may be, from a sender that waits to be told to send and from one that does not.
big = json.dumps({"query": "select '" + "x" * (2 << 20) + "'"}).encode()
status, reply, took, _ = whole(A, None, raw=big)
expect("a body of 2 MiB is refused, sent whole or not", status == 413 and reply.get("kind") == "size", [status, reply, round(took, 3)])
with open("/tmp/sqlc-big.json", "wb") as body:
    body.write(big)
curl = subprocess.run(["curl", "-s", "-o", "/tmp/sqlc-big.out", "-w", "%{http_code} %{size_upload}", "-H", "content-type: application/json", "--data-binary", "@/tmp/sqlc-big.json", f"http://{A}/api/v1/sql"], capture_output=True, text=True)
code, _, uploaded = curl.stdout.partition(" ")
expect("and before it is sent by a sender that waits to be told to", code == "413" and int(uploaded or 0) < len(big), [curl.stdout, len(big)])
out["too_long"] = {"bytes": len(big), "status": status, "bytes_sent_by_the_sender_that_waits": int(uploaded or 0)}
fits = json.dumps({"query": "select length('" + "x" * 900000 + "') as n"}).encode()
status, reply, took, _ = whole(A, None, raw=fits)
expect("one of 900 kB is answered", status == 200 and reply["rows"] == [{"n": 900000}], [status, round(took, 3)])

# 7. What is wrong with a question, by kind.
kinds = {}
for name, body, want in [
    ("not JSON", b"select 1", (400, "request")),
    ("a key that is not known", json.dumps({"query": "select 1", "maxrows": 5}).encode(), (400, "request")),
    ("no time at all", json.dumps({"query": "select 1", "timeout_ms": 0}).encode(), (400, "request")),
    ("does not parse", json.dumps({"query": "selec 1"}).encode(), (400, "question")),
    ("a table that is not there", json.dumps({"query": "select * from nowhere"}).encode(), (404, "table")),
    ("a column that is not there", json.dumps({"query": "select nothing from logs"}).encode(), (400, "question")),
    ("would change something", json.dumps({"query": "drop table logs"}).encode(), (400, "question")),
    ("a word to search for that is none", json.dumps({"query": "select count(*) from logs where word_terms(body, '')"}).encode(), (400, "question")),
]:
    status, reply, _, _ = whole(A, None, raw=body)
    kinds[name] = [status, reply.get("kind") if isinstance(reply, dict) else None]
    expect(f"refused: {name}", (status, isinstance(reply, dict) and reply.get("kind")) == want and bool(reply.get("error")), reply)
out["refused"] = kinds
status, plan, took, _ = whole(A, {"query": heavy}, path="/api/v1/explain")
expect("a plan is text, and reads no row", status == 200 and isinstance(plan, str) and took < 5, [status, round(took, 3)])

# 8. More questions than may be answered at once (B: two).
got = []


def ask():
    status, reply, took, headers = whole(B, {"query": heavy, "timeout_ms": 4000})
    got.append((status, reply.get("kind"), headers.get("retry-after"), round(took, 2)))


threads = [threading.Thread(target=ask) for _ in range(5)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
got.sort()
out["five_at_once_of_two"] = got
expect("of five at once where two may be, three are told to come back", [(s, k, r) for s, k, r, _ in got] == [(503, "busy", "1")] * 3 + [(504, "time", None)] * 2, got)

# 9. A question that needs more than questions may hold (C: 4 GiB) is given up, and the reader goes on.
status, reply, took, _ = whole(C, {"query": "select count(*) as n from logs where " + where})
forget_peak(PID_C)
before = rss(PID_C)
status, reply, took, _ = whole(C, {"query": heavy})
replied = time.time()
held_at_reply = metrics(C)["questions_memory_bytes"]
# What its parts still hold when the reply goes is given back as they end.
while metrics(C)["questions_memory_bytes"] > 0 and time.time() - replied < 20:
    time.sleep(0.02)
given_back = time.time() - replied
c = metrics(C)
out["more_than_may_be_held"] = {"status": status, "kind": reply.get("kind"), "seconds": round(took, 2), "reader_gib_before": round(before, 2), "reader_peak_gib": round(rss(PID_C, True), 2), "held_at_the_reply_bytes": held_at_reply, "seconds_until_all_was_given_back": round(given_back, 3), "held_after_bytes": c["questions_memory_bytes"], "said": str(reply.get("error"))[:300]}
expect("a question that needs more than 4 GiB to hold is given up", status == 507 and reply.get("kind") == "memory" and c["questions_out_of_memory"] == 1 and c["questions_memory_bytes"] == 0 and given_back < 5, out["more_than_may_be_held"])
status, reply, took, _ = whole(C, {"query": grouped})
expect("and the reader answers the next", status == 200 and reply["row_count"] > 0, [status, round(took, 2)])

# 10. The forms that are not JSON: the same rows as an Arrow stream, as CSV
# and as a Parquet file, read back by clients that are not this program:
# pyarrow where it is installed, Python's csv, curl.
ARROW, CSV, PARQUET = "application/vnd.apache.arrow.stream", "text/csv", "application/vnd.apache.parquet"
try:
    import pyarrow
    import pyarrow.ipc
    import pyarrow.parquet
except ImportError:
    pyarrow = None
    print("pyarrow is not installed: the Arrow stream and the Parquet file are taken and not read")


def formed(addr, body, accept, keep=True):
    """(status, what the reply says it is, its bytes or how many, whether it ended as HTTP ends a body, seconds)"""
    conn = connect(addr)
    began = time.time()
    conn.request("POST", "/api/v1/sql", json.dumps(body).encode(), {"content-type": "application/json", "accept": accept})
    resp = conn.getresponse()
    kept, taken, ended = [], 0, True
    try:
        while True:
            part = resp.read(1 << 20)
            if not part:
                break
            taken += len(part)
            if keep:
                kept.append(part)
    except (http.client.IncompleteRead, ConnectionError):
        ended = False
    took = time.time() - began
    conn.close()
    return resp.status, resp.getheader("content-type"), (b"".join(kept) if keep else taken), ended, took


def stamp(text):
    return datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))


def from_arrow(table):
    """A table pyarrow read, as the rows of the JSON answers: no key for no value, bytes as hexadecimal, a map as an object."""
    maps = {field.name for field in table.schema if pyarrow.types.is_map(field.type)}
    rows = []
    for row in table.to_pylist():
        plain = {}
        for name, value in row.items():
            if value is None:
                continue
            if name in maps:
                value = {key: inner for key, inner in value if inner is not None}
            elif isinstance(value, bytes):
                value = value.hex()
            plain[name] = value
        rows.append(plain)
    return rows


forms = {"read_by": {"csv": "python csv", "arrow_and_parquet": pyarrow and f"pyarrow {pyarrow.__version__}"}}
# Every column of a table's rows, of as many rows as are compared one by one.
narrow, some = window, in_window
while some > 60000 and narrow > 1000:
    narrow //= 2
    status, reply, _, _ = whole(A, {"query": f"select count(*) as n from logs where timestamp_ns > {newest - narrow}"})
    some = reply["rows"][0]["n"]
every = f"select * from logs where timestamp_ns > {newest - narrow}"
status, by_line, last, _, taken, _ = lines(A, {"query": every})
forms["rows_compared"], forms["columns"] = len(by_line), len(by_line[0]) if by_line else 0
kinds = {}
for row in by_line:
    for name, value in row.items():
        kinds.setdefault(name, type(value))
times = {name for name, kind in kinds.items() if kind is str and name == "timestamp"}
# Text that is empty and no value are one thing to Python's csv, so they are here; the two are told apart in the bytes below.
canon = lambda row: json.dumps({name: (stamp(value) if name in times and isinstance(value, str) else value) for name, value in row.items() if value != ""}, sort_keys=True, default=str)
expected = sorted(map(canon, by_line))
expect("a line at a time: every column of some rows, to compare the other forms with", status == 200 and 0 < len(by_line) == some, [status, len(by_line), some, narrow])

status, said, data, ended, took = formed(A, {"query": every}, CSV)
csv.field_size_limit(1 << 30)
read = list(csv.reader(io.StringIO(data.decode(), newline="")))
names, from_csv = (read[0] if read else []), []
for cells in read[1:]:
    row = {}
    for name, cell in zip(names, cells):
        kind = kinds.get(name)
        if cell == "" or kind is None:
            continue
        row[name] = cell if kind is str else (cell == "true") if kind is bool else int(cell) if kind is int else float(cell) if kind is float else json.loads(cell)
    from_csv.append(row)
forms["csv"] = {"bytes": len(data), "bytes_in_lines": taken, "says_it_is": said}
print("CSV, its first bytes:", data[:600].decode(errors="replace"))
expect("CSV read by Python's csv: the columns' names, then the rows the lines of JSON have, cell by cell",
       status == 200 and ended and said.startswith(CSV) and names == last_columns(A, every) and sorted(map(canon, from_csv)) == expected,
       [status, ended, said, len(from_csv), names[:6]])
del read, from_csv
status, said, data, ended, _ = formed(A, {"query": "select trace_id, '' as a_blank, cast(null as varchar) as no_value, severity_text, 'a \"b\", c' as in_quotes from logs limit 4"}, CSV)
told = data.decode().split("\n")
forms["csv_no_value_and_empty"] = told[:3]
expect("CSV: no value is nothing at all, empty text is a pair of quotes, and quotes are doubled",
       status == 200 and told[0] == "trace_id,a_blank,no_value,severity_text,in_quotes" and len(told) == 6 and all(line.split(",", 3)[1:3] == ['""', ""] and line.endswith(',"a ""b"", c"') for line in told[1:5]), told)

status, said, data, ended, _ = formed(A, {"query": every}, ARROW)
forms["arrow"] = {"bytes": len(data), "says_it_is": said}
if pyarrow:
    table = pyarrow.ipc.open_stream(data).read_all()
    forms["arrow"]["schema"] = [f"{field.name}: {field.type}" for field in table.schema]
    print("the Arrow schema:", "; ".join(forms["arrow"]["schema"]))
    expect("an Arrow stream read by pyarrow: the rows the lines of JSON have", status == 200 and ended and said == ARROW and sorted(map(canon, from_arrow(table))) == expected, [status, ended, said, table.num_rows])
    del table
else:
    expect("an Arrow stream is sent", status == 200 and ended and said == ARROW and len(data) > 0, [status, ended, said])

status, said, data, ended, _ = formed(A, {"query": every}, PARQUET)
forms["parquet"] = {"bytes": len(data), "says_it_is": said}
if pyarrow:
    file = pyarrow.parquet.ParquetFile(io.BytesIO(data))
    told = {key.decode(): value.decode() for key, value in (file.metadata.metadata or {}).items() if key.startswith(b"siglake.")}
    forms["parquet"].update({"row_groups": file.metadata.num_row_groups, "says_of_itself": told})
    table = file.read()
    expect("a Parquet file read by pyarrow: the rows the lines of JSON have, and that it was not cut",
           status == 200 and ended and said == PARQUET and told.get("siglake.truncated") == "false" and "elapsed_ms" in json.loads(told.get("siglake.stats", "{}")) and sorted(map(canon, from_arrow(table))) == expected,
           [status, ended, said, table.num_rows, told])
    del table, file
else:
    expect("a Parquet file is sent", status == 200 and ended and said == PARQUET and data[:4] == b"PAR1" and data[-4:] == b"PAR1", [status, ended, said])
del expected, by_line, data

# A large answer in each form: what it weighs, how long it takes to send, and what the reader holds for it.
forms["one_answer"] = {"rows": in_window, "a_line_at_a_time": both["a_line_at_a_time"], "bytes_in_lines": both["bytes_in_lines"]}
for name, accept in [("arrow", ARROW), ("csv", CSV), ("parquet", PARQUET)]:
    time.sleep(1)
    forget_peak(PID_B)
    before = rss(PID_B)
    status, said, data, ended, took = formed(B, {"query": question}, accept)
    sent = {"bytes": len(data), "seconds": round(took, 2), "reader_gib_before": round(before, 2), "reader_peak_gib": round(rss(PID_B, True), 2)}
    if name == "csv":
        sent["rows"] = sum(1 for _ in csv.reader(io.StringIO(data.decode(), newline=""))) - 1
    elif pyarrow and name == "arrow":
        sent["rows"] = sum(batch.num_rows for batch in pyarrow.ipc.open_stream(data))
    elif pyarrow:
        sent["rows"] = pyarrow.parquet.ParquetFile(io.BytesIO(data)).metadata.num_rows
    forms["one_answer"][name] = sent
    del data
    expect(f"{in_window} rows as {name}: all of them, and the reader holds no more than for lines of JSON",
           status == 200 and ended and sent.get("rows", in_window) == in_window and sent["reader_peak_gib"] - sent["reader_gib_before"] < grew(both["whole"]) / 2, sent)

# The same answer taken and thrown away, three times in each form that is sent
# as its rows are read, each turn beginning with another: what a form costs
# the reader to make. The asker's reading of it is not timed.
order = [("lines", NDJSON), ("arrow", ARROW), ("csv", CSV), ("parquet", PARQUET)]
turns = []
for turn in range(3):
    for name, accept in order[turn:] + order[:turn]:
        time.sleep(1)
        forget_peak(PID_B)
        before = rss(PID_B)
        status, said, taken, ended, took = formed(B, {"query": question}, accept, keep=False)
        turns.append({"form": name, "turn": turn, "status": status, "ended": ended, "bytes": taken, "seconds": round(took, 3), "reader_gib_before": round(before, 2), "reader_peak_gib": round(rss(PID_B, True), 2)})
forms["one_answer"]["turns"] = turns
forms["one_answer"]["median_seconds"] = {name: sorted(turn["seconds"] for turn in turns if turn["form"] == name)[1] for name, _ in order}
expect("the one answer three times in each form, turn about: every reply whole, and the reader holds no more for any than for lines of JSON",
       all(turn["status"] == 200 and turn["ended"] and turn["reader_peak_gib"] - turn["reader_gib_before"] < grew(both["whole"]) / 2 for turn in turns)
       and len({turn["bytes"] for turn in turns if turn["form"] == "csv"}) == 1,
       forms["one_answer"]["median_seconds"])

# Cut at the question's own most rows: said after the reply, to an asker that takes trailers.
cut = {"query": "select timestamp_ns, severity_text from logs", "max_rows": 1000}
for name, accept in [("arrow", ARROW), ("csv", CSV), ("parquet", PARQUET)]:
    curl = subprocess.run(["curl", "-s", "-o", "/tmp/sqlc-forms.out", "-D", "/tmp/sqlc-forms.head", "-H", "content-type: application/json", "-H", f"accept: {accept}", "-H", "te: trailers", "--data-binary", json.dumps(cut), f"http://{A}/api/v1/sql"], capture_output=True, text=True)
    head = [line.strip().lower() for line in open("/tmp/sqlc-forms.head")]
    after = sorted(line for line in head if line.startswith("siglake-"))
    data = open("/tmp/sqlc-forms.out", "rb").read()
    rows = data.count(b"\n") - 1 if name == "csv" else None
    if pyarrow and name == "arrow":
        rows = pyarrow.ipc.open_stream(data).read_all().num_rows
    if pyarrow and name == "parquet":
        file = pyarrow.parquet.ParquetFile(io.BytesIO(data))
        rows = file.metadata.num_rows if (file.metadata.metadata or {}).get(b"siglake.truncated") == b"true" else -1
    forms.setdefault("cut_at_1000", {})[name] = {"curl": curl.returncode, "said_after": after, "rows": rows}
    expect(f"{name} cut at the question's own most rows: curl is told after the reply that it was",
           curl.returncode == 0 and "trailer: siglake-row-count, siglake-truncated, siglake-stats" in head and "siglake-row-count: 1000" in after and "siglake-truncated: true" in after and rows in (1000, None), forms["cut_at_1000"][name])

# What goes wrong after the first rows: the reply ends short of how a body ends, and a client knows.
forms["ended_short"] = {}
for name, accept in [("arrow", ARROW), ("csv", CSV), ("parquet", PARQUET)]:
    status, said, data, ended, took = formed(A, {"query": "select timestamp_ns, body from logs", "timeout_ms": 1500}, accept)
    curl = subprocess.run(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "-H", "content-type: application/json", "-H", f"accept: {accept}", "--data-binary", json.dumps({"query": "select timestamp_ns, body from logs", "timeout_ms": 1500}), f"http://{A}/api/v1/sql"], capture_output=True, text=True)
    short = {"status": status, "ended_as_a_body_ends": ended, "seconds": round(took, 2), "bytes": len(data), "curl_status": curl.stdout, "curl_exit": curl.returncode}
    if pyarrow and name != "csv":
        # What a reader of the bytes alone makes of them, without the HTTP client's word.
        try:
            if name == "arrow":
                short["pyarrow_of_the_bytes_alone"] = f"read {pyarrow.ipc.open_stream(data).read_all().num_rows} rows without complaint"
            else:
                short["pyarrow_of_the_bytes_alone"] = f"read {pyarrow.parquet.ParquetFile(io.BytesIO(data)).metadata.num_rows} rows without complaint"
        except Exception as err:  # whatever pyarrow raises for it
            short["pyarrow_of_the_bytes_alone"] = f"{type(err).__name__}: {str(err)[:160]}"
    forms["ended_short"][name] = short
    del data
    expect(f"{name}: a question out of time after its first rows ends its reply short, which http.client and curl both tell",
           status == 200 and not ended and 1.4 < took < 2.5 and curl.stdout == "200" and curl.returncode in (18, 56) and (name != "parquet" or not pyarrow or "without complaint" not in short["pyarrow_of_the_bytes_alone"]), short)
status, said, data, ended, _ = formed(A, {"query": "select nothing from logs"}, PARQUET)
expect("what is wrong before any row is told with a status and in JSON, whatever was asked for", status == 400 and ended and said == "application/json" and json.loads(data).get("kind") == "question", [status, said, data[:200].decode()])
out["forms"] = forms

# 11. Which attributes the table has, against the rows of its newest hour: a
# list is of whole row groups, so it has every key and value of theirs and may
# have others of the rows beside them.
newest_hour = newest - 3600 * 10**9
within = f"from logs where timestamp_ns >= {newest_hour}"
status, told, took, _ = whole(A, {"table": "logs", "from": newest_hour, "limit": 10000}, "/api/v1/attributes")
keys = {(key["column"], key["key"]) for key in told["keys"] if key["of"] != "column"} if status == 200 else set()
_, columns, _, _ = whole(A, {"query": "describe logs"})
maps = [column["column_name"] for column in columns["rows"] if column["data_type"].startswith("Map(") and not column["column_name"].endswith("_short")]
held, by_rows = set(), 0.0
for column in maps:
    _, found, seconds, _ = whole(A, {"query": f"select distinct unnest(map_keys({column})) as k {within}"})
    held |= {(column, row["k"]) for row in found["rows"]}
    by_rows += seconds
out["attributes"] = {"keys_told": len(keys), "keys_held": len(held), "seconds": round(took, 4), "seconds_by_the_rows": round(by_rows, 3), "bytes": told["stats"]["bytes"] if status == 200 else None}
expect("the keys told are those of the rows, with the columns that hold them", status == 200 and told["complete"] and not told["incomplete"] and len(held) > 0 and held <= keys, out["attributes"])
# The table is written to by nobody, and its newest row is among those looked at.
_, last, _, _ = whole(A, {"query": "select timestamp from logs order by timestamp_ns desc limit 1"})
expect("the time of the last row the keys are of, as a row has it", status == 200 and told["first_time"] < told["last_time"] == last["rows"][0]["timestamp"], [told.get("first_time"), told.get("last_time"), last["rows"]])
# Every sender names its service; a text of more than 256 bytes is left out.
column, key = min(held, key=lambda one: (one[1] != "service.name", one))
status, told, took, _ = whole(A, {"table": "logs", "key": key, "from": newest_hour, "limit": 10000, "row_groups": 65536}, "/api/v1/attributes/values")
_, found, _, _ = whole(A, {"query": f"select distinct {column}['{key.replace(chr(39), chr(39) * 2)}'] as v {within}", "max_rows": 10000})
values = {json.dumps(value["value"]) for value in told["values"]} if status == 200 else set()
expect("and so are the values under one", status == 200 and len(values) > 0 and (told["truncated"] or {json.dumps(row["v"]) for row in found["rows"] if "v" in row and len(str(row["v"]).encode()) <= 256} <= values), [key, len(values), round(took, 3)])
for body, status_wanted, kind in [({"table": "logs", "keys": 1}, 400, "request"), ({"table": "not_there"}, 404, "table"), ({"table": "logs", "key": "body", "of": "column"}, 400, "question")]:
    status, reply, _, _ = whole(A, body, "/api/v1/attributes/values" if "key" in body else "/api/v1/attributes")
    expect(f"attributes asked for as {json.dumps(body)} are refused", status == status_wanted and reply.get("kind") == kind, [status, reply])

# 12. What the readers counted.
time.sleep(0.5)
a, b = metrics(A), metrics(B)
out["counted"] = {name: {key: reader[key] for key in ["questions", "questions_failed", "questions_out_of_time", "questions_refused", "questions_under_way"]} for name, reader in [("a", a), ("b", b)]}
expect("nothing is under way at the end, and the three were counted as told to come back", a["questions_under_way"] == 0 and b["questions_under_way"] == 0 and b["questions_refused"] == 3 and a["questions_refused"] == 0 and b["questions_out_of_time"] == 2, out["counted"])
# What the reader without a most for what questions hold was left with by
# the two it gave up for their time, and whether it gives that back.
left = {"held_bytes": b["questions_memory_bytes"], "reader_gib": [round(rss(PID_B), 2)]}
for wait in (5, 10, 15):
    time.sleep(wait)
    left["reader_gib"].append(round(rss(PID_B), 2))
left["held_bytes_30s_on"] = metrics(B)["questions_memory_bytes"]
out["left_by_two_given_up_with_no_most"] = left
expect("what questions given up for their time held is counted as given back", left["held_bytes_30s_on"] == 0, left)
out["reader_gib_at_the_end"] = {"a": round(rss(PID_A), 2), "b": round(rss(PID_B), 2), "c": round(rss(PID_C), 2)}
out["wrong"] = wrong
out["same"] = not wrong
with open(OUT, "a") as results:
    results.write(json.dumps(out) + "\n")
print(json.dumps(out))
