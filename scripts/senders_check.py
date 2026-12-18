#!/usr/bin/env python3
"""senders_check.py <label> <reader> <directory> <traces> <logs> <metrics> <results file>

The asking half of senders_check.sh, which says what was sent and how. Here
the tables are asked:

  each exporter's workspace holds what the Collector says it sent that
    exporter, and the Collector says none failed
  the six workspaces the Collector fed with the same batches (protobuf
    with gzip, JSON, protobuf with zstd, gRPC, the OTel-Arrow exporter,
    and protobuf with gzip by a way on which answers are lost) hold the
    same rows, column for column
  the OTel-Arrow exporter said it found no Arrow service here, and what
    it sent arrived all the same: as OTLP/gRPC, which it goes back to
  what telemetrygen sent the server by itself, over gRPC and over HTTP, is
    as many rows as the same commands gave the Collector
  a span's parent is a span of its trace; a histogram's buckets add up to
    its count; the host's own metrics are there as gauges and sums
  a line of a file that is not UTF-8, which the Collector read and sent
    as it was, is a row with its bad bytes replaced, and the Collector
    was told so with its next export: a partial success, in its log
  the requests whose answers were lost on their way the Collector sent
    again, the same bytes once decompressed, and the server answered each
    as taken before: the rows are in that workspace's tables once, which
    the comparison of the six has said already

One line is appended to the results file, with "same" true when all was so.
"""
import hashlib, json, pathlib, re, sys, time, urllib.error, urllib.request

label, ASK, directory = sys.argv[1], sys.argv[2], pathlib.Path(sys.argv[3])
n_traces, n_logs, n_metrics = int(sys.argv[4]), int(sys.argv[5]), int(sys.argv[6])
results = sys.argv[7]
EXPORTERS = {"otlphttp/proto": "p", "otlphttp/json": "j", "otlphttp/zstd": "z", "otlp/grpc": "g", "otelarrow/arrow": "a", "otlphttp/lost": "l", "otlphttp/host": "h"}
# The workspaces the Collector feeds the same batches.
FED = "pjzgal"
HOW = {"p": "the Collector, OTLP/HTTP as protobuf with gzip", "j": "the Collector, OTLP/HTTP as JSON", "z": "the Collector, OTLP/HTTP as protobuf with zstd",
       "g": "the Collector, OTLP/gRPC", "a": "the Collector, the OTel-Arrow exporter gone back to OTLP/gRPC",
       "l": "the Collector, OTLP/HTTP as protobuf with gzip by a way that loses answers", "d": "telemetrygen by itself, OTLP/gRPC", "e": "telemetrygen by itself, OTLP/HTTP", "h": "the Collector's host metrics, OTLP/HTTP"}
KINDS = {"spans": "traces", "log_records": "logs", "metric_points": "metrics"}
items, wrong = [], []


def expect(what, ok, got=None):
    items.append(what)
    if not ok:
        wrong.append({"what": what, "got": got})
    print(("ok    " if ok else "WRONG ") + what + ("" if ok else f": {json.dumps(got)[:700]}"), flush=True)


def sql(query, **more):
    body = json.dumps({"query": query, **more}).encode()
    request = urllib.request.Request(f"http://{ASK}/api/v1/sql", data=body, method="POST", headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=120) as reply:
            return reply.status, json.loads(reply.read().decode())
    except urllib.error.HTTPError as err:
        text = err.read().decode()
        try:
            return err.code, json.loads(text)
        except ValueError:
            return err.code, {"text": text}
    except (urllib.error.URLError, OSError) as err:
        return 0, {"text": str(err)}


def counted(workspace, table):
    status, reply = sql(f"select count(*) as n from {label}{workspace}.{table}")
    return reply["rows"][0]["n"] if status == 200 and reply.get("rows") else None


def rows_of(workspace, table):
    status, reply = sql(f"select * from {label}{workspace}.{table}", max_rows=100000)
    if status != 200 or reply.get("truncated"):
        return None
    return reply["rows"]


# ---------------------------------------------------------------- what the Collector says
said = {}  # (measure, exporter or receiver) -> value
pattern = re.compile(r'^otelcol_(exporter_sent|exporter_send_failed|exporter_enqueue_failed|receiver_accepted|receiver_refused)_(spans|log_records|metric_points)(?:_total)?\{([^}]*)\}\s+([0-9.e+]+)$')
for line in (directory / "collector.metrics").read_text().splitlines():
    found = pattern.match(line)
    if not found:
        continue
    measure, kind, labels, value = found.groups()
    who = re.search(r'(?:exporter|receiver)="([^"]+)"', labels)
    if who:
        key = (measure, KINDS[kind], who.group(1))
        said[key] = said.get(key, 0) + int(float(value))
accepted = {table: said.get(("receiver_accepted", table, "otlp")) for table in KINDS.values()}
failed = {f"{measure} {table} {who}": value for (measure, table, who), value in said.items()
          if measure in ("exporter_send_failed", "exporter_enqueue_failed", "receiver_refused") and value}
version = (directory / "collector.version").read_text().strip().splitlines()[-1] if (directory / "collector.version").exists() else None
codes = (directory / "telemetrygen.rc").read_text().splitlines() if (directory / "telemetrygen.rc").exists() else []
expect("telemetrygen ended well each of fifteen times", len(codes) == 15 and all(line.endswith("rc 0") for line in codes), codes)
expect("the Collector accepted from telemetrygen the logs and points asked for, and two spans a trace",
       accepted["logs"] == n_logs and accepted["metrics"] == 3 * n_metrics and accepted["traces"] == 2 * n_traces, accepted)
expect("the Collector says no export failed and none was refused a place in its queue", not failed, failed)
log = (directory / "collector.log").read_text(errors="replace").splitlines() if (directory / "collector.log").exists() else []
errors = [line for line in log if "\terror\t" in line or '"level":"error"' in line]
expect("and its log has no error", not errors, errors[:3])
# A server that has no Arrow service answers the exporter's stream with "not found": the exporter says so and
# sends OTLP over the same connection. Were it to give up instead, its workspace below would hold nothing.
arrow = [line for line in log if "otelarrow/arrow" in line and ("arrow is not supported" in line or "downgrading to standard OTLP" in line)]
expect("the OTel-Arrow exporter says there is no Arrow here and that it goes on as OTLP", bool(arrow), [line[:300] for line in log if "otelarrow" in line][:3])

# ---------------------------------------------------------------- each workspace holds what it was sent
held = {}
deadline = time.time() + 120
for workspace in FED + "de":
    for table in ("logs", "traces", "metrics"):
        want = said.get(("exporter_sent", table, next((e for e, w in EXPORTERS.items() if w == workspace), ""))) if workspace in FED else accepted[table]
        got = counted(workspace, table)
        while got != want and time.time() < deadline:
            time.sleep(1)
            got = counted(workspace, table)
        held[f"{workspace}.{table}"] = got
        expect(f"{HOW[workspace]}: {table} holds what was sent ({want})", want is not None and got == want and want > 0, {"sent": want, "held": got})
for table in ("logs", "traces", "metrics"):
    expect(f"the Collector sent each exporter all it accepted of {table}",
           all(said.get(("exporter_sent", table, exporter)) == accepted[table] for exporter, w in EXPORTERS.items() if w in FED),
           {exporter: said.get(("exporter_sent", table, exporter)) for exporter in EXPORTERS})

# ---------------------------------------------------------------- the six hold the same rows
digests, first = {}, {}
for table in ("logs", "traces", "metrics"):
    kept = {}
    for workspace in FED:
        rows = rows_of(workspace, table)
        if rows is None:
            kept[workspace] = None
            continue
        lines = sorted(json.dumps(row, sort_keys=True) for row in rows)
        kept[workspace] = lines
        digests[f"{workspace}.{table}"] = hashlib.sha256("\n".join(lines).encode()).hexdigest()[:16]
    base = kept["p"]
    for workspace in FED[1:]:
        same = base is not None and kept[workspace] == base
        differing = None
        if not same and base is not None and kept[workspace] is not None:
            pairs = [(a, b) for a, b in zip(base, kept[workspace]) if a != b][:1]
            if pairs:
                a, b = json.loads(pairs[0][0]), json.loads(pairs[0][1])
                differing = {key: [a.get(key), b.get(key)] for key in sorted(set(a) | set(b)) if a.get(key) != b.get(key)}
            else:
                differing = {"rows": [len(base), len(kept[workspace])]}
        expect(f"{table}: {HOW[workspace]} left the same rows as protobuf with gzip, every column", same, differing)
    first[table] = json.loads(base[0]) if base else None
    if table == "traces" and base:
        spans = [json.loads(line) for line in base]
        ids = {(span["trace_id"], span["span_id"]) for span in spans}
        children = [span for span in spans if span.get("parent_span_id")]
        expect("spans: ids are hex of 32 and 16, and every parent is a span of its trace",
               all(len(span["trace_id"]) == 32 and len(span["span_id"]) == 16 for span in spans) and children
               and all((span["trace_id"], span["parent_span_id"]) in ids for span in children), {"spans": len(spans), "children": len(children)})
        expect("spans: as many traces as telemetrygen was asked for", len({span["trace_id"] for span in spans}) == n_traces, len({span["trace_id"] for span in spans}))
        expect("spans: each ends no sooner than it starts, and says how long it took",
               all(span["end_timestamp_ns"] >= span["timestamp_ns"] and span["duration_ns"] == span["end_timestamp_ns"] - span["timestamp_ns"] for span in spans))
    if table == "logs" and base:
        records = [json.loads(line) for line in base]
        expect("logs: each has the service's name, a body, a severity and a time",
               all(record.get("service_name") == f"{label}-svc" and record.get("body") and record.get("severity_text") and record.get("timestamp_ns", 0) > 0 for record in records),
               records[0])
    if table == "metrics" and base:
        points = [json.loads(line) for line in base]
        types = {}
        for point in points:
            types[point.get("metric_type")] = types.get(point.get("metric_type"), 0) + 1
        expect("metrics: a gauge, a sum and a histogram, as many points of each as asked for",
               types == {"gauge": n_metrics, "sum": n_metrics, "histogram": n_metrics}, types)
        histograms = [point for point in points if point.get("metric_type") == "histogram"]
        expect("metrics: a histogram has one bucket more than bounds, and its buckets add up to its count",
               histograms and all(len(point.get("bucket_counts", [])) == len(point.get("explicit_bounds", [])) + 1 and sum(point["bucket_counts"]) == point.get("count") for point in histograms),
               histograms[:1])
        expect("metrics: a gauge and a sum each have a value", all(point.get("value_int") is not None or point.get("value_double") is not None
                                                                for point in points if point.get("metric_type") in ("gauge", "sum")))

# ---------------------------------------------------------------- what was mended, told to the Collector
# The Collector read three lines of a file as they were, the second of them no text, the third six seconds after
# the others. The server takes the record, replaces the bad bytes when it decodes it, which is after its answer,
# and says so in its answer to the Collector's next export on the connection.
sent_told = said.get(("exporter_sent", "logs", "otlphttp/told"))
got = counted("t", "logs")
while got != 3 and time.time() < deadline:
    time.sleep(1)
    got = counted("t", "logs")
expect("a file's three lines, one of them not UTF-8: the Collector sent three records and the table holds three", sent_told == 3 and got == 3, {"sent": sent_told, "held": got})
status, reply = sql(f"select body from {label}t.logs")
bodies = sorted(row.get("body") or "" for row in reply.get("rows", [])) if status == 200 else []
expect("the line that was not UTF-8 is a row, its bad bytes replaced and the rest of it kept",
       bodies == sorted(["a line that is text", "\ufffd\ufffd a line that is not", "a line after them"]), [status, bodies])
warned = [line for line in log if "artial success" in line and "otlphttp/told" in line]
expect("the Collector was told with its next export and says so in its log, as a warning: one text that was not UTF-8, nothing dropped",
       len(warned) == 1 and "\twarn\t" in warned[0] and "1 text that was not UTF-8" in warned[0] and '"dropped_log_records": 0' in warned[0].replace('":0', '": 0'),
       [line[:700] for line in warned] or [line[:300] for line in log if "told" in line][:4])

# ---------------------------------------------------------------- answers lost on their way
# One exporter's requests went by scripts/answers_lost.py, which passed each on and took some of the server's answers
# away. The Collector heard nothing of those, as from a server killed between taking and answering, and sent them again.
try:
    lost = json.loads((directory / "lost.json").read_text())
except (OSError, ValueError):
    lost = {"answers_taken_away": 0, "requests": []}
again = lost["requests"]
expect(f"by the way that loses answers, {lost['answers_taken_away']} requests had theirs taken away, and the Collector sent each again: the same bytes once decompressed",
       lost["answers_taken_away"] >= 1 and len(again) == lost["answers_taken_away"] and all(one.get("came_again") and one.get("same_decompressed") for one in again), lost)
expect("the server had taken each the first time, and answered it the second time as taken before: 200, a partial success",
       bool(again) and all(one.get("first_answered") == 200 and one.get("answered") == 200 and one.get("told_taken_before") for one in again), again)
counts = dict(line.rsplit(" ", 1) for line in (directory / "server.metrics").read_text().splitlines() if " " in line) if (directory / "server.metrics").exists() else {}
expect("and it counts as many requests not taken again as answers were lost, of all that every sender here sent",
       bool(again) and counts.get("siglake_sent_twice") == str(lost["answers_taken_away"]), {key: value for key, value in counts.items() if key.startswith("siglake_sent_twice") or key.startswith("siglake_requests_")})
warned_lost = [line for line in log if "artial success" in line and "otlphttp/lost" in line]
expect("the Collector says so in its log each time, as a warning: taken before, nothing dropped",
       bool(again) and len(warned_lost) == len(again) and all("\twarn\t" in line and "taken before and is not taken again" in line and re.search(r'"dropped_[a-z_]+": ?0\b', line) for line in warned_lost),
       [line[:500] for line in warned_lost][:3] or [line[:300] for line in log if "otlphttp/lost" in line][:4])

# ---------------------------------------------------------------- the host's own metrics
status, reply = sql(f"select metric_name, metric_type, is_monotonic, count(*) as n from {label}h.metrics group by 1, 2, 3 order by 1")
host = reply.get("rows", []) if status == 200 else []
sent_host = said.get(("exporter_sent", "metrics", "otlphttp/host"))
expect("host metrics: gauges and sums of the system's own names are there",
       {row["metric_type"] for row in host} >= {"gauge", "sum"} and host and all(row["metric_name"].startswith("system.") for row in host), [status, host[:4]])
expect("host metrics: the processor's time is a sum that only grows, the load a gauge",
       any(row["metric_name"] == "system.cpu.time" and row["metric_type"] == "sum" and row.get("is_monotonic") is True for row in host)
       and any(row["metric_name"].startswith("system.cpu.load_average") and row["metric_type"] == "gauge" for row in host), host[:6])

out = {"label": label, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "collector": version,
       "images": (directory / "images.txt").read_text().split() if (directory / "images.txt").exists() else None,
       "asked_for": {"traces": n_traces, "logs": n_logs, "metric_points_of_each_of_three_kinds": n_metrics},
       "collector_accepted": accepted, "collector_sent": {f"{who} {table}": value for (measure, table, who), value in sorted(said.items()) if measure == "exporter_sent"},
       "collector_failed": failed, "held": held, "digests": digests, "host_metrics": {"sent_when_read": sent_host, "names": len(host), "rows": sum(row["n"] for row in host)},
       "told": [line.split("\t", 3)[-1][:600] for line in warned],
       "lost": {key: value for key, value in lost.items() if key != "requests"}, "sent_again": again, "told_taken_before": [line.split("\t", 3)[-1][:400] for line in warned_lost][:2],
       "first_rows": first, "items": len(items), "ok": len(items) - len(wrong), "wrong": wrong, "same": not wrong}
with open(results, "a") as file:
    file.write(json.dumps(out) + "\n")
print(f"SENDERS-CHECK {label}: {len(items) - len(wrong)} of {len(items)}", flush=True)
