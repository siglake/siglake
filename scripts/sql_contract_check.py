#!/usr/bin/env python3
"""sql_contract_check.py <label> <addr A> <pid A> <addr B> <pid B> <addr C> <pid C> <out.jsonl>

What the reader's SQL endpoint promises (docs/sql-endpoint.md), asked of a
real table of logs through three readers of it that are already listening:
A on its defaults, B with no most rows of its own, two questions at once
and twenty seconds a question, C with 4 GiB for what its questions hold.
Prints what it saw as it goes and appends one line of JSON, with "same"
true when everything was as written.
"""
import http.client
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
    ("a table that is not there", json.dumps({"query": "select * from nowhere"}).encode(), (400, "question")),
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

# 10. What the readers counted.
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
