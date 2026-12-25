#!/usr/bin/env python3
"""readme_check.py <label> [results file]: what README.md shows, tried against the programs.

Run on a machine with both programs built. Everything is kept under
/data/scratch/readme-<label>, which is made new and taken away again.

  1  One table of logs in a local directory, with no bucket and no catalog:
     the two commands, the record sent as JSON, the question that finds it,
     the same question by `siglake sql` and the tools of `siglake mcp`,
     and each of the steps the page gives an agent.
  2  With a catalog (SIGLAKE_CATALOG): a workspace made, the three roles
     started, logs, spans and points sent under the workspace's header, and
     each question the page shows asked of them, and of a second reader
     that has tokens what a token may and may not be told. The workspace is
     named <label> and is taken out of the catalog again. The compactor is
     kept to that namespace, where the page says --all-namespaces, since a
     test catalog holds other tables.

The program is SIGLAKE_BIN, or the one a release build leaves under
/data, with the reader's program (siglake-query) beside it, where
`siglake query` looks for it. The ports are the page's: 4318, 7280 and 9090. One line is
appended to the results file, with "same" true when all was as the page says.
"""
import json, os, pathlib, shutil, signal, subprocess, sys, time, urllib.error, urllib.request

label = sys.argv[1]
results = sys.argv[2] if len(sys.argv) > 2 else "/data/results/readme-check.jsonl"
SERVER = os.environ.get("SIGLAKE_BIN", "/data/target/release/siglake")
CATALOG = os.environ.get("SIGLAKE_CATALOG")
HEADER = "siglake-workspace"
D = pathlib.Path("/data/scratch") / f"readme-{label}"
INGEST, ASK, COMPACT, TOKENS = "127.0.0.1:4318", "127.0.0.1:7280", "127.0.0.1:9090", "127.0.0.1:7281"
TRACE = "4bf92f3577b34da6a3ce929d0e0e4736"

items, wrong, running = [], [], []


def expect(what, ok, got=None):
    items.append(what)
    if not ok:
        wrong.append({"what": what, "got": got})
    print(("ok    " if ok else "WRONG ") + what + ("" if ok else f": {json.dumps(got)[:600]}"), flush=True)


def http(method, url, body=None, headers=None, timeout=30):
    data = body if isinstance(body, (bytes, type(None))) else json.dumps(body).encode()
    request = urllib.request.Request("http://" + url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as reply:
            return reply.status, reply.read().decode()
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode()
    except (urllib.error.URLError, OSError) as err:
        return 0, str(err)


def sql(query, path="/api/v1/sql", at=None, token=None, **more):
    headers = {"content-type": "application/json"}
    if token:
        headers["authorization"] = f"Bearer {token}"
    status, text = http("POST", (at or ASK) + path, {"query": query, **more}, headers)
    try:
        return status, json.loads(text)
    except ValueError:
        return status, {"text": text}


def send(path, body, workspace=None):
    headers = {"content-type": "application/json"}
    if workspace:
        headers[HEADER] = workspace
    return http("POST", INGEST + path, body, headers)


def start(args, log, catalog):
    env = dict(os.environ)
    env.pop("SIGLAKE_CATALOG", None)
    if catalog:
        env["SIGLAKE_CATALOG"] = CATALOG
    process = subprocess.Popen(args, stdout=open(D / log, "w"), stderr=subprocess.STDOUT, env=env)
    running.append(process)
    return process


def stop():
    for process in running:
        process.send_signal(signal.SIGTERM)
    for process in running:
        try:
            process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            process.kill()
    running.clear()


def answers(url, path, seconds=30):
    until = time.time() + seconds
    while time.time() < until:
        if http("GET", url + path, timeout=2)[0] == 200:
            return True
        time.sleep(0.1)
    return False


def asked_until(query, rows, seconds=30):
    """Ask until the answer has `rows` rows: the answer, and how long it took."""
    since = time.time()
    while True:
        status, reply = sql(query)
        if (status == 200 and reply.get("row_count") == rows) or time.time() - since > seconds:
            return status, reply, round(time.time() - since, 2)
        time.sleep(0.2)


def attributes(**pairs):
    out = []
    for key, value in pairs.items():
        key = key.replace("__", ".")
        kind = "intValue" if isinstance(value, int) else "stringValue"
        out.append({"key": key, "value": {kind: str(value) if isinstance(value, int) else value}})
    return out


def log_record(body, at, **more):
    return {"timeUnixNano": str(at), "body": {"stringValue": body}, **more}


def logs(service, records):
    return {"resourceLogs": [{"resource": {"attributes": attributes(service__name=service)}, "scopeLogs": [{"logRecords": records}]}]}


for port in (INGEST, ASK, COMPACT, TOKENS):
    if http("GET", port + "/", timeout=2)[0] != 0:
        sys.exit(f"something answers at {port} already")
if D.exists():
    shutil.rmtree(D)
D.mkdir(parents=True)
out = {"label": label, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "program": SERVER}
version = subprocess.run([SERVER, "--version"], capture_output=True, text=True).stdout.strip()
out["version"] = version

# ---------------------------------------------------------------- 1. one table, no catalog
help_text = subprocess.run([SERVER, "ingest", "--help"], capture_output=True, text=True).stdout
expect("the server listens at 0.0.0.0:4318 when it is not told where", "[default: 0.0.0.0:4318]" in help_text)
start([SERVER, "ingest", "--sink", f"file://{D}/logs", "--wal-dir", f"{D}/wal"], "ingest.log", False)
# The reader is started in the same breath, as the page has it: before a row is sent.
start([SERVER, "query", "--table", f"logs=file://{D}/logs", "--listen", ASK], "query.log", False)
expect("the server answers", answers(INGEST, "/healthz"))
expect("the reader answers, started beside the server", answers(ASK, "/readyz"))

now = int(time.time()) * 1_000_000_000
record = log_record("charge failed: card declined", now, severityNumber=17, severityText="ERROR",
                    attributes=attributes(http__response__status_code=402), traceId=TRACE, spanId="00f067aa0ba902b7")
status, text = send("/v1/logs", logs("cart", [record]))
expect("a record sent as JSON is taken and answered {}", (status, text) == (200, "{}"), [status, text])
found = "select timestamp, service_name, body, log_attributes_int from logs where word_terms(body, 'declined')"
status, reply, took = asked_until(found, 1)
out["seconds_until_asked"] = [took]
expect("the record is found by a word of it", status == 200 and reply.get("row_count") == 1, [status, reply])
row = (reply.get("rows") or [{}])[0]
expect("the answer is as the page shows it",
       reply.get("columns") == ["timestamp", "service_name", "body", "log_attributes_int"] and reply.get("truncated") is False
       and row.get("service_name") == "cart" and row.get("body") == "charge failed: card declined"
       and row.get("log_attributes_int") == {"http.response.status_code": 402} and isinstance(row.get("timestamp"), str), reply)
expect("every answer says what it cost", isinstance(reply.get("stats"), dict), list(reply))
out["answer"] = {key: value for key, value in reply.items() if key != "stats"}
out["stats_keys"] = sorted(reply.get("stats", {}))

# From a terminal or a script, and for an agent's host: `siglake sql` and `siglake mcp`, commands of the same
# program, with nothing of this machine's settings.
bare = {"PATH": os.environ["PATH"], "HOME": str(D), "SIGLAKE_ENDPOINT": "http://" + ASK}
asked = subprocess.run([SERVER, "sql", found, "--format", "json"], capture_output=True, text=True, stdin=subprocess.DEVNULL, env=bare)
try:
    by_command = json.loads(asked.stdout)
except ValueError:
    by_command = {}
expect("siglake sql asks the same endpoint: the same rows, and nothing beside them", asked.returncode == 0 and by_command.get("rows") == reply.get("rows") and asked.stderr == "",
       [asked.returncode, asked.stdout[:300], asked.stderr[:300]])
asked = subprocess.run([SERVER, "sql", found], capture_output=True, text=True, stdin=subprocess.DEVNULL, env=bare)
expect("where it is not a terminal the answer is CSV", asked.returncode == 0 and asked.stdout.splitlines()[:1] == ["timestamp,service_name,body,log_attributes_int"] and len(asked.stdout.splitlines()) == 2,
       [asked.returncode, asked.stdout[:300], asked.stderr[:300]])
refused = subprocess.run([SERVER, "sql", "selec 1"], capture_output=True, text=True, stdin=subprocess.DEVNULL, env=bare)
try:
    line = json.loads(refused.stderr)
except ValueError:
    line = {}
expect("a failure has a kind and an exit code of its own", refused.returncode == 3 and line.get("kind") == "question" and line.get("exit") == 3 and refused.stdout == "", [refused.returncode, refused.stderr[:300]])
hello = [{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "readme-check", "version": "0"}}},
         {"jsonrpc": "2.0", "method": "notifications/initialized"}, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"}]
spoken = subprocess.run([SERVER, "mcp"], input="".join(json.dumps(message) + "\n" for message in hello), capture_output=True, text=True, env=bare, timeout=60)
try:
    tools = sorted(tool["name"] for tool in json.loads(spoken.stdout.splitlines()[-1])["result"]["tools"])
except (ValueError, KeyError, IndexError, TypeError):
    tools = []
expect("siglake mcp gives an agent's host five tools", spoken.returncode == 0 and tools == ["describe_table", "explain_query", "find_attributes", "list_tables", "query_sql"], [spoken.returncode, spoken.stdout[:300], spoken.stderr[:300]])

# For agents.
status, text = http("GET", ASK + "/api/v1/tables")
tables = json.loads(text) if status == 200 else {}
expect("1: the tables are listed", status == 200 and tables.get("tables") == [{"name": "logs", "workspace": "default", "table": "logs"}], [status, text])
for question in ("select * from information_schema.tables", "show tables"):
    status, reply = sql(question)
    expect(f"1: off: {question}", status == 400 and reply.get("kind") == "question", [status, reply])
status, reply = sql("describe logs")
columns = {row["column_name"]: row["data_type"] for row in reply.get("rows", [])}
out["described"] = columns
named = ["timestamp", "timestamp_ns", "service_name", "resource_attributes", "scope_attributes", "body", "severity_text",
         "severity_number", "trace_id", "span_id", "log_attributes"]
expect("2: describe gives the columns the page names", status == 200 and all(name in columns for name in named), [status, sorted(columns)])
expect("2: and says a type plainly", columns.get("resource_attributes") == "Map(Utf8, Utf8)" and columns.get("log_attributes_int") == "Map(Utf8, Int64)"
       and not any("PARQUET" in kind or "key_value" in kind for kind in columns.values()), columns)
# A record at a time, each sent once the one before can be asked: how long from the acknowledgement until then.
for n in range(1, 4):
    status, text = send("/v1/logs", logs("cart", [log_record(f"order {n} placed", now + n)]))
    status, reply, took = asked_until("select body from logs", 1 + n)
    out["seconds_until_asked"].append(took)
expect("3: four rows are there", reply.get("row_count") == 4, reply.get("row_count"))
expect("a record can be asked within two commits of its acknowledgement and a look of the reader's", max(out["seconds_until_asked"]) <= 11.5, out["seconds_until_asked"])
status, reply = sql("select body from logs where timestamp > now() - interval '15 minutes' limit 10", max_rows=1, timeout_ms=5000)
expect("3: an answer cut short says so", status == 200 and reply.get("row_count") == 1 and reply.get("truncated") is True, [status, reply])
for function, words, rows in (("word_terms", "placed order", 3), ("word_any", "declined nothing", 1), ("word_prefix", "declin", 1),
                              ("word_pattern", "*clined", 1), ("word_phrase", "card declined", 1)):
    status, reply = sql(f"select count(*) as n from logs where {function}(body, '{words}')")
    expect(f"4: {function}", status == 200 and reply["rows"][0]["n"] == rows, [status, reply])
status, reply = sql("select count(*) as n from logs where body like '%declined%'")
expect("4: LIKE answers too", status == 200 and reply["rows"][0]["n"] == 1, [status, reply])
status, reply = sql("select log_attributes['http.response.status_code'] as text, log_attributes_int['http.response.status_code'] as number, "
                    "attribute(log_attributes, 'http.response.status_code') as either from logs where word_terms(body, 'declined')")
expect("5: a number is in the map of its type, and attribute() reads it as text; what has no value is left out of the row",
       status == 200 and reply["columns"] == ["text", "number", "either"] and reply["rows"][0] == {"number": 402, "either": "402"}, [status, reply])
status, plan = sql("select count(*) from logs where word_terms(body, 'declined')", path="/api/v1/explain")
expect("6: explain gives the plan", status == 200 and bool(plan), [status, plan])
out["explain_keys"] = sorted(plan) if isinstance(plan, dict) else None
status, reply = sql("select nothing_there from logs")
expect("7: SQL that is wrong is 400 of the kind question, and names the column",
       status == 400 and reply.get("kind") == "question" and "nothing_there" in reply.get("error", ""), [status, reply])
status, reply = sql("select count(*) from not_a_table")
expect("7: and a table that is not there is 404 of the kind table, and is named", status == 404 and reply.get("kind") == "table" and "not_a_table" in reply.get("error", ""), [status, reply])
status, reply = sql(f"select trace_id, span_id, timestamp_ns from logs where trace_id = X'{TRACE}'")
row = (reply.get("rows") or [{}])[0]
expect("ids come back as lowercase hex and are compared as X'...'",
       status == 200 and reply.get("row_count") == 1 and row.get("trace_id") == TRACE and row.get("span_id") == "00f067aa0ba902b7", [status, reply])
expect("timestamp_ns is a number past what a double holds exactly", isinstance(row.get("timestamp_ns"), int) and row["timestamp_ns"] == now and now > 2 ** 53, row)
stop()

# ---------------------------------------------------------------- 2. a workspace, with a catalog
if CATALOG:
    W = label
    root = f"file://{D}/tables"
    environment = dict(os.environ)
    made = subprocess.run([SERVER, "create-workspace", W, "--tables-root", root], capture_output=True, text=True, env=environment)
    expect("a workspace is made", made.returncode == 0, made.stderr[-400:])
    try:
        start([SERVER, "ingest", "--sink", "null", "--tables-root", root, "--compactor", "--wal-dir", f"{D}/wal2"], "serve2.log", True)
        start([SERVER, "compact", "--namespace", W, "--listen", COMPACT], "compact.log", True)
        start([SERVER, "query", "--listen", ASK], "query2.log", True)
        expect("the three roles answer", answers(INGEST, "/healthz") and answers(COMPACT, "/healthz") and answers(ASK, "/readyz"))
        now = int(time.time()) * 1_000_000_000
        status, text = send("/v1/logs", logs("cart", [log_record("upstream connection refused", now), log_record("order placed", now + 1)]), W)
        expect("logs are taken under the workspace's header", (status, text) == (200, "{}"), [status, text])

        def span(span_id, name, code, parent=None):
            one = {"traceId": TRACE, "spanId": span_id, "name": name, "kind": 2, "startTimeUnixNano": str(now), "endTimeUnixNano": str(now + 2_000_000),
                   "attributes": attributes(http__response__status_code=code)}
            if parent:
                one["parentSpanId"] = parent
            return one
        spans = {"resourceSpans": [{"resource": {"attributes": attributes(service__name="checkout")},
                                    "scopeSpans": [{"spans": [span("00f067aa0ba902b7", "POST /charge", 503), span("00f067aa0ba902b8", "charge card", 200, "00f067aa0ba902b7")]}]}]}
        status, text = send("/v1/traces", spans, W)
        expect("spans are taken", (status, text) == (200, "{}"), [status, text])
        points = {"resourceMetrics": [{"resource": {"attributes": attributes(service__name="checkout")}, "scopeMetrics": [{"metrics": [
            {"name": "queue.depth", "unit": "1", "gauge": {"dataPoints": [{"timeUnixNano": str(now), "asDouble": 4.0}, {"timeUnixNano": str(now + 1), "asDouble": 5.0}]}}]}]}]}
        status, text = send("/v1/metrics", points, W)
        expect("points are taken", (status, text) == (200, "{}"), [status, text])
        status, text = send("/v1/logs", logs("cart", [log_record("nowhere", now)]), f"{W}_not_made")
        expect("a workspace that was not made is refused", status == 404, [status, text])

        status, reply, _ = asked_until(f"select timestamp, service_name, body from {W}.logs where word_terms(body, 'connection refused') "
                                       "and timestamp > now() - interval '1 hour' order by timestamp_ns desc limit 50", 1)
        expect("the page's question of logs", status == 200 and reply.get("row_count") == 1 and reply["rows"][0]["body"] == "upstream connection refused", [status, reply])
        status, reply, _ = asked_until(f"select span_name, service_name, duration_ns from {W}.traces where trace_id = X'{TRACE}' order by timestamp_ns", 2)
        expect("the page's question of a trace", status == 200 and reply.get("row_count") == 2
               and sorted(row["span_name"] for row in reply["rows"]) == ["POST /charge", "charge card"] and reply["rows"][0]["duration_ns"] == 2_000_000, [status, reply])
        status, reply = sql(f"select count(*) from {W}.traces where resource_attributes['service.name'] = 'checkout' and span_attributes_int['http.response.status_code'] >= 500")
        expect("the page's question of spans by their attributes", status == 200 and list(reply["rows"][0].values()) == [1], [status, reply])
        status, reply, _ = asked_until(f"select metric_name, avg(value_double) from {W}.metrics where metric_type = 'gauge' "
                                       "and timestamp > now() - interval '5 minutes' group by 1", 1)
        expect("the page's question of metrics", status == 200 and reply.get("row_count") == 1 and list(reply["rows"][0].values()) == ["queue.depth", 4.5], [status, reply])
        status, text = http("GET", ASK + "/api/v1/tables")
        listed = json.loads(text).get("tables", []) if status == 200 else []
        expect("the workspace's three tables are listed with its name",
               all({"name": f"{W}.{table}", "workspace": W, "table": table} in listed for table in ("logs", "traces", "metrics")), [status, [t for t in listed if t.get("workspace") == W]])
        for table, named in (("traces", ["trace_id", "span_id", "parent_span_id", "span_name", "span_kind", "duration_ns", "status_code", "span_attributes", "events", "links"]),
                             ("metrics", ["metric_name", "metric_type", "value_int", "value_double", "point_attributes", "bucket_counts", "explicit_bounds"])):
            status, reply = sql(f"describe {W}.{table}")
            columns = {row["column_name"]: row["data_type"] for row in reply.get("rows", [])}
            out[f"described_{table}"] = columns
            common = ["timestamp", "timestamp_ns", "service_name", "resource_attributes", "scope_attributes"]
            expect(f"describe gives the columns the page names for {table}", status == 200 and all(name in columns for name in common + named), [status, sorted(columns)])
        status, text = http("GET", COMPACT + "/metrics")
        expect("the compactor says its measures where it listens", status == 200 and "siglake_" in text, [status, text[:200]])

        # A reader with tokens: one that may ask of the workspace, one that may ask of another.
        mine, other = f"ask-{label}", f"other-{label}"
        (D / "tokens.json").write_text(json.dumps({"tokens": [{"name": "mine", "token": mine, "ask": [W]}, {"name": "other", "token": other, "ask": [f"{W}_other"]}]}))
        start([SERVER, "query", "--listen", TOKENS, "--tokens", str(D / "tokens.json")], "query3.log", True)
        expect("a reader with tokens answers", answers(TOKENS, "/readyz"))
        count = f"select count(*) as n from {W}.logs"
        status, reply = sql(count, at=TOKENS)
        expect("7: no token is 401 of the kind token", status == 401 and reply.get("kind") == "token", [status, reply])
        status, reply = sql(count, at=TOKENS, token=mine)
        expect("the workspace's token is answered", status == 200 and reply["rows"][0]["n"] == 2, [status, reply])
        status, reply = sql(count, at=TOKENS, token=other)
        expect("7: a token of another workspace is 403 of the kind token", status == 403 and reply.get("kind") == "token", [status, reply])
        status, reply = sql(f"describe {W}.logs", at=TOKENS, token=other)
        expect("and is not told the table's columns", status == 403 and reply.get("kind") == "token", [status, reply])
        status, reply = sql("show tables", at=TOKENS, token=other)
        expect("nor the tables the reader has read", status == 400 and reply.get("kind") == "question", [status, {k: v for k, v in reply.items() if k != "stats"}])
        status, text = http("GET", TOKENS + "/api/v1/tables", headers={"authorization": f"Bearer {other}"})
        expect("nor is the workspace in its list of tables", status == 200 and json.loads(text) == {"tables": []}, [status, text[:300]])
        status, text = http("GET", TOKENS + "/api/v1/tables", headers={"authorization": f"Bearer {mine}"})
        expect("which the workspace's token has", status == 200 and [t["name"] for t in json.loads(text)["tables"]] == [f"{W}.logs", f"{W}.metrics", f"{W}.traces"], [status, text[:300]])
    finally:
        stop()
        for table in ("logs", "traces", "metrics"):
            subprocess.run([SERVER, "catalog", "forget", f"{W}.{table}"], capture_output=True, env=environment)

out.update({"with_catalog": bool(CATALOG), "items": len(items), "ok": len(items) - len(wrong), "wrong": wrong, "same": not wrong})
pathlib.Path(results).parent.mkdir(parents=True, exist_ok=True)
with open(results, "a") as lines:
    lines.write(json.dumps(out) + "\n")
if not wrong:
    shutil.rmtree(D)
print(f"README-CHECK-DONE {label}: {len(items) - len(wrong)} of {len(items)}", flush=True)
