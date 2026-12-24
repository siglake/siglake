#!/usr/bin/env python3
"""The checks of the command-line client and of its MCP server, run on the
node by scripts/cli_check.sh, which says what stands around them.

  cli_check.py logs <label> <server>     send the log records, some awkward
  cli_check.py check <label> <root>      every check; one line of JSON

Each check has a name and is true or not; the line counts them and names
those that are not, and names the parts that were not run for want of the
tool they run with. No token is written anywhere: what is written is
searched for them before it is.

The exit status is 0 only when every check that ran is true: 1 when one is
not, and 1 with a line that says `"finished": false` when the checks did
not come to their end.
"""
import asyncio, csv, datetime, fcntl, io, json, os, pty, re, select, shlex, shutil, signal, socket, socketserver, ssl, stat, struct, subprocess, sys, termios, threading, time, urllib.error, urllib.request

BASE_NS = 1766286889111324000
AWKWARD = ["plain words", "a comma, a \"quote\" and\na second line", "", "Ошибка: заказ не оплачен", "日本語のログ、失败", "=SUM(A1:A2) looks like a formula",
           "a tab\there and \u001b[31mred\u001b[0m", "x" * 300, "trailing space ", "payment failed for order 4711: card declined"]
PLAIN_ROWS = 3000


def send_logs(label, server):
    """The awkward records, and then plain ones, to the workspace's table of logs."""
    def record(n, body):
        r = {"timeUnixNano": str(BASE_NS + n * 1_000_000_007), "severityNumber": 9 + (n % 3) * 4, "severityText": ["INFO", "WARN", "ERROR"][n % 3], "body": {"stringValue": body},
             "attributes": [{"key": "http.response.status_code", "value": {"intValue": str(200 + n % 400)}}, {"key": "ratio", "value": {"doubleValue": 0.25 * (n % 9)}},
                            {"key": "retry", "value": {"boolValue": n % 2 == 0}}, {"key": "route", "value": {"stringValue": f"/orders/{n}"}}, {"key": "big", "value": {"intValue": str(9007199254740993 + n)}}]}
        if n % 2 == 0:
            r["traceId"] = "%032x" % (0xbc1732ac41e9226db92b224b6b3c0fb2 + n)
            r["spanId"] = "%016x" % (0x1122334455667788 + n)
        return r
    records = [record(n, body) for n, body in enumerate(AWKWARD)]
    records.append({"timeUnixNano": str(BASE_NS + len(AWKWARD) * 1_000_000_007), "body": {"stringValue": "bare"}})
    records += [record(n, f"order {n} placed by customer {n % 97} in {n % 13} ms") for n in range(100, 100 + PLAIN_ROWS)]
    sent = 0
    for at in range(0, len(records), 500):
        doc = {"resourceLogs": [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "cart"}}, {"key": "process.pid", "value": {"intValue": "4711"}}, {"key": "k8s.node.spot", "value": {"boolValue": True}}]},
                                 "scopeLogs": [{"scope": {"name": "cli-check", "version": "1"}, "logRecords": records[at:at + 500]}]}]}
        req = urllib.request.Request(server + "/v1/logs", json.dumps(doc).encode(), {"content-type": "application/json", "siglake-workspace": label})
        with urllib.request.urlopen(req, timeout=60) as reply:
            assert reply.status == 200, reply.status
        sent += len(records[at:at + 500])
    print(json.dumps({"rows": sent}))


if sys.argv[1] == "logs":
    send_logs(sys.argv[2], sys.argv[3])
    sys.exit(0)

L, ROOT = sys.argv[2], sys.argv[3]
B, W = os.environ["CLIENT"], os.environ["WORK"]
CORE = os.environ.get("CORE", "")
INSPECTOR = os.environ.get("INSPECTOR", "")
OPEN, TOK, ONE, SMALL, NOCAT = (f"http://127.0.0.1:{port}" for port in (7290, 7291, 7292, 7293, 7294))
FAKE_PORT, TLS_PORT = 7399, 7443
FAKE = f"http://127.0.0.1:{FAKE_PORT}"
TOKENS = {name: open(f"{W}/token.{name}").read().strip() for name in ("asker", "other", "sender")}
HOME = f"{W}/home"
shutil.rmtree(HOME, ignore_errors=True)
os.makedirs(HOME)
LOGS_SENT = json.load(open(f"{W}/logs.sent.json"))["rows"]

checks = []
# The parts not run, each by its name: a tool they run with is not on this machine.
skipped = []


def unfinished(kind, error, trace):
    """The checks stopped before their end: a line that says so, where the line of a whole run goes."""
    import traceback
    traceback.print_exception(kind, error, trace)
    failed = [one["check"] for one in checks if not one["ok"]]
    line = {"label": L, "root": ROOT, "at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "finished": False, "stopped_by": f"{kind.__name__}: {error}"[:300],
            "checks": len(checks), "passed": len(checks) - len(failed), "failed": failed, "skipped": skipped}
    text = json.dumps(line)
    for token in TOKENS.values():
        text = text.replace(token, "<token>")
    print(text, flush=True)


sys.excepthook = unfinished


def check(name, ok, detail=""):
    checks.append({"check": name, "ok": bool(ok), "detail": "" if ok else str(detail)[:700]})
    return bool(ok)


def env_of(endpoint=OPEN, **more):
    env = {"PATH": os.environ["PATH"], "HOME": HOME, "LANG": "C.UTF-8"}
    if endpoint:
        env["SIGLAKE_ENDPOINT"] = endpoint
    env.update({key: value for key, value in more.items() if value is not None})
    return env


def run(args, endpoint=OPEN, stdin=b"", timeout=600, **more):
    """The client, run to its end: its exit code, standard output, standard error."""
    done = subprocess.run([B] + args, input=stdin, capture_output=True, env=env_of(endpoint, **more), timeout=timeout)
    return done.returncode, done.stdout, done.stderr.decode(errors="replace")


# Which program this is: the client alone answers a server's command that it holds none (exit 19); the full
# program, which has the client's commands among its own, prints the server's help. The checks are the same
# for both but for what each says of a server's command.
FULL = run(["ingest", "--help"])[0] == 0


def said(err):
    """Standard error's lines, each as the JSON it is; None for one that is not."""
    out = []
    for line in err.splitlines():
        try:
            out.append(json.loads(line))
        except ValueError:
            out.append(None)
    return out


def api(path, body=None, accept=None, token=None, base=OPEN, timeout=600):
    """The reader asked without the client."""
    headers = {"content-type": "application/json"} if body is not None else {}
    if accept:
        headers["accept"] = accept
    if token:
        headers["authorization"] = "Bearer " + token
    req = urllib.request.Request(base + path, None if body is None else json.dumps(body).encode(), headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as reply:
            return reply.status, reply.read()
    except urllib.error.HTTPError as err:
        return err.code, err.read()


def under_way(base):
    """The questions a reader says are under way; -1 when it does not say within five seconds."""
    try:
        for line in api("/metrics", base=base, timeout=5)[1].decode().splitlines():
            if line.startswith("siglake_query_questions_under_way "):
                return int(float(line.split()[1]))
    except OSError:
        pass
    return -1


def wait_for(what, seconds=10.0):
    until = time.time() + seconds
    while time.time() < until:
        if what():
            return True
        time.sleep(0.05)
    return False


def slow(numbers=30_000_000_000):
    """A question that takes a second for each half a billion of its numbers, on one processor, and holds
    nothing: the reader goes on answering others meanwhile and gives it up on time. It names no table, so
    a reader with tokens refuses it for any token but one for every workspace."""
    return f"select sum(value % 7) as n from generate_series(1, {numbers})"


def held(endpoint, args=(), stdin=None, **more):
    """A question under way for as long as wanted: an answer of many rows whose taker reads none of it,
    so the reader waits with the question open. Started, and returned once the reader counts it."""
    running = subprocess.Popen([B, "sql", f"select * from {L}.traces", "--max-rows", "all", "--format", "csv", *args], env=env_of(endpoint, **more), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if stdin:
        running.stdin.write(stdin)
    running.stdin.close()
    return running, wait_for(lambda: under_way(endpoint or TOK) >= 1)


def ended(running, base, seconds=15.0):
    """Kill a client, and say how long its question stayed under way at the reader; None if longer than `seconds`."""
    running.kill()
    began = time.time()
    running.wait()
    gone = wait_for(lambda: under_way(base) == 0, seconds)
    for pipe in (running.stdout, running.stderr):
        if pipe:
            pipe.close()
    return round(time.time() - began, 2) if gone else None


# ---------------------------------------------------------------- a reader made of bytes
fake_seen = []
fake_turns = {}
ARROW_END = b"\xff\xff\xff\xff\x00\x00\x00\x00"
# What a terminal would act on or hide: an escape that clears it, the same begun by its one 8-bit character,
# text turned around, and a character that takes no room.
ESCAPES = "\x1b[2J\u009b31m \u202etxt.exe\u200b"
ESCAPED = "\\u{1b}[2J\\u{9b}31m \\u{202e}txt.exe\\u{200b}"


def whole(status, ctype, body, more=""):
    return f"HTTP/1.1 {status}\r\ncontent-type: {ctype}\r\ncontent-length: {len(body)}\r\n{more}\r\n".encode() + body


def chunked(ctype, parts, end=True):
    out = f"HTTP/1.1 200 OK\r\ncontent-type: {ctype}\r\ntransfer-encoding: chunked\r\n\r\n".encode()
    for part in parts:
        out += b"%x\r\n" % len(part) + part + b"\r\n"
    return out + (b"0\r\n\r\n" if end else b"")


class Fake(socketserver.StreamRequestHandler):
    def handle(self):
        line = self.rfile.readline().decode(errors="replace").split(" ")
        if len(line) < 2:
            return
        method, path, headers = line[0], line[1], {}
        while True:
            header = self.rfile.readline().decode(errors="replace").strip()
            if not header:
                break
            key, _, value = header.partition(":")
            headers[key.lower()] = value.strip()
        body = self.rfile.read(int(headers.get("content-length", 0)))
        case = path.split("/")[1]
        fake_seen.append({"case": case, "path": path, "authorization": "authorization" in headers, "te": headers.get("te"), "accept": headers.get("accept")})
        accept = headers.get("accept") or "text/csv"
        turn = fake_turns[case] = fake_turns.get(case, 0) + 1
        if case == "short":
            first = b'{"columns":["a"]}\n{"rows":[{"a":1}]}\n' if "json" in accept else b"a,b\n1,2\n"
            reply = chunked(accept, [first], end=accept == "application/x-ndjson")
        elif case.startswith("rows"):
            reply = chunked(accept, [b"a,b\n"] + [b"%d,x\n" % n for n in range(int(case[4:]))] + ([ARROW_END] if "arrow" in accept else []))
        elif case == "hidden":
            # A reply that ended short, sent on with its length as if it were whole.
            reply = whole("200 OK", accept, {"application/vnd.apache.parquet": b"PAR1 row groups and no footer", "application/json": b'{"columns":["a"],"rows":[{"a":1},{"a"'}.get(accept, b"schema and batches and no end"))
        elif case == "strip":
            # The open reader's own reply, held whole and sent on with its length: what it says after the reply is lost.
            forward = urllib.request.Request(OPEN + path[len("/strip"):], body if method == "POST" else None, {key: value for key, value in headers.items() if key in ("accept", "content-type", "authorization")}, method=method)
            try:
                with urllib.request.urlopen(forward, timeout=120) as got:
                    reply = whole(f"{got.status} OK", got.headers.get("content-type", "text/plain"), got.read())
            except urllib.error.HTTPError as err:
                reply = whole(f"{err.code} Said", err.headers.get("content-type", "text/plain"), err.read())
        elif case == "html502":
            reply = whole("502 Bad Gateway", "text/html", b"<html><body>upstream INTERNAL-NAME failed</body></html>")
        elif case == "login200":
            reply = whole("200 OK", "text/html", b"<html>INTERNAL-NAME sign in</html>")
        elif case.startswith("kind-"):
            _, word, status = case.split("-")
            reply = whole(f"{status} Said", "application/json", json.dumps({"error": f"the fake's words for {word}", "kind": word}).encode(), "retry-after: 1\r\n" if status == "503" else "")
        elif case == "notready":
            reply = whole("503 Service Unavailable", "text/plain", b"reading the tables, or waiting for the catalog\n") if path.endswith("/readyz") else whole("404 Not Found", "application/json", b'{"error":"no such path","kind":"request"}')
        elif case == "silent":
            # The request is taken and nothing is said, for longer than any check waits.
            time.sleep(40)
            return
        elif case == "stall":
            # A reply begun and then left: its head, a first part, and nothing more.
            try:
                self.wfile.write(chunked(accept, [b"n\n1\n"], end=False))
                self.wfile.flush()
            except OSError:
                pass
            time.sleep(40)
            return
        elif case == "longline":
            # A line of rows that does not end: 300 MiB of it, or as much as is taken.
            poured = 0
            try:
                self.wfile.write(b"HTTP/1.1 200 OK\r\ncontent-type: application/x-ndjson\r\n\r\n" + b'{"columns":["a"]}\n{"rows":[{"a":"')
                for _ in range(300):
                    self.wfile.write(b"a" * (1024 * 1024))
                    poured += 1
            except OSError:
                pass
            fake_turns["longline-mib"] = poured
            return
        elif case == "words":
            reply = whole("400 Bad Request", "application/json", json.dumps({"error": f"SQL error: {ESCAPES} is not a statement", "kind": "question"}).encode())
        elif case in ("gateway", "gateway0"):
            # Something in front of a reader, with a page of its own for what it could not reach. The reader
            # behind `gateway` says its release at a path of its own, as one from 1.0.1 does; the one behind
            # `gateway0` has no such path, as one of 1.0.0, and says it at /metrics.
            if path.endswith("/readyz"):
                reply = whole("503 Service Unavailable", "text/plain", (f"upstream connect error {ESCAPES}\n" + "the gateway's own long account of itself. " * 80).encode())
            elif path.endswith("/api/v1/version") and case == "gateway":
                reply = whole("200 OK", "application/json", json.dumps({"program": "siglake-query", "version": f"1.0.1{ESCAPES}", "commit": "abc\x1b]0;title\x07"}).encode())
            elif path.endswith("/api/v1/version"):
                reply = whole("404 Not Found", "application/json", b'{"error":"no such path","kind":"request"}')
            elif path.endswith("/metrics"):
                reply = whole("200 OK", "text/plain", f'siglake_query_build_info{{version="1.0.1{ESCAPES}",commit="abc\x1b]0;title\x07"}} 1\n'.encode())
            else:
                reply = whole("401 Unauthorized", "application/json", json.dumps({"error": f"no token {ESCAPES}", "kind": "token"}).encode())
        elif case == "moved":
            reply = whole("307 Temporary Redirect", "text/html", b"<a href=elsewhere>moved</a>", f"location: {FAKE}/elsewhere{path[len('/moved'):]}\r\n")
        elif case == "busyonce":
            reply = whole("503 Service Unavailable", "application/json", b'{"error":"come back","kind":"busy"}', "retry-after: 1\r\n") if turn == 1 else chunked(accept, [b"n\n1\n"])
        else:
            reply = whole("404 Not Found", "application/json", b'{"error":"no such path","kind":"request"}')
        try:
            self.wfile.write(reply)
            self.wfile.flush()
        except OSError:
            pass


class Threaded(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


fake = Threaded(("127.0.0.1", FAKE_PORT), Fake)
threading.Thread(target=fake.serve_forever, daemon=True).start()


def tls_front():
    """The open reader behind TLS: bytes passed both ways and nothing else."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(f"{W}/tls.crt", f"{W}/tls.key")
    listener = socket.create_server(("127.0.0.1", TLS_PORT), reuse_port=False)

    def pump(src, dst):
        try:
            while data := src.recv(65536):
                dst.sendall(data)
        except OSError:
            pass
        for end in (src, dst):
            try:
                end.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def serve():
        while True:
            plain, _ = listener.accept()
            try:
                secure = context.wrap_socket(plain, server_side=True)
            except (ssl.SSLError, OSError):
                plain.close()
                continue
            inner = socket.create_connection(("127.0.0.1", 7290))
            threading.Thread(target=pump, args=(secure, inner), daemon=True).start()
            threading.Thread(target=pump, args=(inner, secure), daemon=True).start()
    threading.Thread(target=serve, daemon=True).start()


tls_front()
figures = {}

# ---------------------------------------------------------------- every command
status, body = api("/api/v1/tables")
api_tables = json.loads(body)
names = [table["name"] for table in api_tables["tables"]]
code, out, err = run(["tables"])
check("tables: a name a line, the reader's own list, nothing on standard error", code == 0 and out.decode().split("\n") == names + [""] and err == "", (code, out[:200], err))
check("tables: the workspace's three tables are there", {f"{L}.logs", f"{L}.traces", f"{L}.metrics"} <= set(names), names)
code, out, err = run(["tables", "--json"])
check("tables --json: the reader's reply as it sent it", code == 0 and json.loads(out) == api_tables and err == "", (code, out[:200], err))

described = {}
for table in ("logs", "traces", "metrics"):
    want = json.loads(api("/api/v1/sql", {"query": f"describe {L}.{table}"})[1])["rows"]
    code, out, err = run(["describe", f"{L}.{table}"])
    got = list(csv.DictReader(io.StringIO(out.decode(), newline="")))
    described[table] = want
    check(f"describe {table}: the reader's DESCRIBE, as CSV when not on a terminal", code == 0 and got == want and len(want) > 10 and err == "", (code, got[:2], err))
code, out, err = run(["describe", f"{L}.logs", "--format", "json"])
check("describe --format json: the same in another form", code == 0 and json.loads(out)["rows"] == described["logs"], (code, out[:200], err))

question = f"select count(*) as n from {L}.logs"
status, plan = api("/api/v1/explain", {"query": question})
code, out, err = run(["explain", question])
check("explain: the reader's plan as text", code == 0 and status == 200 and out.decode().strip() == plan.decode().strip() and len(plan) > 20 and err == "", (code, out[:200], err))
code, out, err = run(["explain"], stdin=question.encode())
check("explain: the question from standard input", code == 0 and out.decode().strip() == plan.decode().strip(), (code, out[:200], err))

reader_version = next((line.split('version="')[1].split('"')[0] for line in api("/metrics")[1].decode().splitlines() if line.startswith("siglake_query_build_info{")), None)
# A reader from 1.0.1 says its release at a path of its own and tells a table that is not there by a kind of
# its own (404, `table`); a reader of 1.0.0 does neither. The client is checked against whichever this is.
NEW_READER = api("/api/v1/version")[0] == 200
figures["reader_says_a_missing_table_itself"] = NEW_READER
code, out, err = run(["status"])
text = out.decode()
check("status: the address, the reader's release, ready, that it may ask, and that what the reader says after a reply arrives", code == 0 and OPEN in text and f"reader    {reader_version}" in text and "ready     yes" in text and "allowed without a token" in text and "trailers  arrive" in text and err == "", (code, text, err))
code, out, err = run(["status", "--json"])
state = json.loads(out) if code == 0 else {}
check("status --json: the same as one object", state.get("ready") is True and state.get("reader", {}).get("version") == reader_version and state.get("asking") == {"allowed": True, "tables": len(names)} and state.get("token_sent") is False and state.get("trailers") is True, (code, out, err))
client_version = state.get("client")
code, out, err = run(["--version"])
check("--version: the program's name and its release, and its commit where the build was told it, as the servers say theirs", code == 0 and err == "" and re.fullmatch(rf"siglake {re.escape(client_version or '?')}( \([0-9a-f]+\))?\n", out.decode()), (code, out, err))

want_count = json.loads(api("/api/v1/sql", {"query": question})[1])["rows"][0]["n"]
check("the log records sent are the rows the reader counts", want_count == LOGS_SENT, (want_count, LOGS_SENT))
with open(f"{W}/question.sql", "w") as out_file:
    out_file.write(question + "\n")
ways = {"an argument": run(["sql", question]), "a file": run(["sql", "-f", f"{W}/question.sql"]), "standard input": run(["sql"], stdin=question.encode()), "standard input by its dash": run(["sql", "-"], stdin=question.encode())}
for way, (code, out, err) in ways.items():
    check(f"sql: the question from {way}", code == 0 and out == f"n\n{want_count}\n".encode() and err == "", (code, out[:100], err))

# ---------------------------------------------------------------- every form read back
import pyarrow, pyarrow.ipc, pyarrow.parquet


UTC = datetime.timezone.utc


def canon(value):
    """A value the same however it came: bytes as hex, a time in UTC, a decimal by its shortest digits, a map by its keys."""
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, datetime.datetime):
        return (value if value.tzinfo else value.replace(tzinfo=UTC)).astimezone(UTC).isoformat()
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, dict):
        return {key: canon(item) for key, item in value.items() if item is not None}
    if isinstance(value, list):
        return [canon(item) for item in value]
    return value


def from_json(value, dtype):
    if value is not None and dtype.startswith("Timestamp"):
        return datetime.datetime.fromisoformat(value.replace("Z", "+00:00")).isoformat()
    return canon(value)


def from_arrow(value, dtype):
    return canon(value)


def from_csv(cell, dtype):
    if cell == "":
        return None
    if dtype.startswith("Timestamp"):
        return datetime.datetime.fromisoformat(cell.replace("Z", "+00:00")).isoformat()
    if any(word in dtype for word in ("Map", "List", "Struct")):
        return canon(json.loads(cell))
    if dtype.startswith("Float"):
        return repr(float(cell))
    if dtype.startswith(("Int", "UInt")):
        return int(cell)
    if dtype == "Boolean":
        return {"true": True, "false": False}[cell]
    return cell


def as_set(rows):
    """Rows in an order of their own, so that two answers are compared whatever order each came in.
    No value and empty text are one here: CSV read by Python's csv has them so."""
    return sorted(json.dumps(["" if cell is None else cell for cell in row], sort_keys=True, ensure_ascii=False) for row in rows)


def differ(one, other):
    if len(one) != len(other):
        return f"{len(one)} rows and {len(other)}"
    return next((f"{a[:300]} | {b[:300]}" for a, b in zip(one, other) if a != b), None)


forms_rows = {}
for table, q in (("logs", f"select * from {L}.logs"), ("traces", f"select * from {L}.traces order by trace_id, span_id limit 20000"), ("metrics", f"select * from {L}.metrics")):
    dtypes = [column["data_type"] for column in described[table]]
    status, direct = api("/api/v1/sql", {"query": q})
    direct = json.loads(direct)
    columns = direct["columns"]
    truth = as_set([from_json(row.get(column), dtype) for column, dtype in zip(columns, dtypes)] for row in direct["rows"])
    forms_rows[table] = len(truth)
    check(f"{table}: the answer compared is whole and of some size", direct["truncated"] is False and len(truth) > 1000 and columns == [column["column_name"] for column in described[table]], (direct["truncated"], len(truth)))

    code, out, err = run(["sql", q, "--format", "json", "--max-rows", "all"])
    answer = json.loads(out) if code == 0 else {"rows": []}
    got = as_set([from_json(row.get(column), dtype) for column, dtype in zip(columns, dtypes)] for row in answer["rows"])
    wrong = differ(got, truth)
    check(f"{table} as json: the reader's own object, its rows the same, and a line's end after it", code == 0 and err == "" and out.endswith(b"}\n") and answer.get("columns") == columns and answer.get("row_count") == len(truth) and not wrong, (code, wrong, err[:300]))

    code, out, err = run(["sql", q, "--format", "ndjson", "--max-rows", "all"])
    lines = [json.loads(line) for line in out.decode().splitlines()] if code == 0 else [{}, {}]
    got = as_set([from_json(row.get(column), dtype) for column, dtype in zip(columns, dtypes)] for line in lines[1:-1] for row in line["rows"])
    wrong = differ(got, truth)
    check(f"{table} as ndjson: the columns, the same rows, and the last line that counts them", code == 0 and err == "" and lines[0] == {"columns": columns} and not wrong and lines[-1].get("row_count") == len(truth) and lines[-1].get("truncated") is False, (code, wrong, err[:300]))

    code, out, err = run(["sql", q, "--format", "csv", "--max-rows", "all"])
    csv_bytes = out
    read = list(csv.reader(io.StringIO(out.decode(), newline="")))
    got = as_set([from_csv(cell, dtype) for cell, dtype in zip(cells, dtypes)] for cells in read[1:])
    wrong = differ(got, truth)
    check(f"{table} as csv: read by Python's csv, the rows of the JSON answer", code == 0 and err == "" and read[0] == columns and not wrong, (code, wrong, err[:300]))

    code, out, err = run(["sql", q, "--format", "arrow", "--max-rows", "all"])
    arrow = pyarrow.ipc.open_stream(io.BytesIO(out)).read_all() if code == 0 else None
    got = as_set([from_arrow(row[column], dtype) for column, dtype in zip(columns, dtypes)] for row in (arrow.to_pylist(maps_as_pydicts="strict") if arrow is not None else []))
    wrong = differ(got, truth)
    check(f"{table} as arrow: read by pyarrow, the rows of the JSON answer", code == 0 and err == "" and arrow.column_names == columns and not wrong, (code, wrong, err[:300]))

    path = f"{W}/{table}.parquet"
    code, out, err = run(["sql", q, "--max-rows", "all", "-o", path])
    parquet = pyarrow.parquet.read_table(path) if code == 0 else None
    metadata = pyarrow.parquet.read_metadata(path).metadata if code == 0 else {}
    got = as_set([from_arrow(row[column], dtype) for column, dtype in zip(columns, dtypes)] for row in (parquet.to_pylist(maps_as_pydicts="strict") if parquet is not None else []))
    wrong = differ(got, truth)
    check(f"{table} as parquet, by the file's name: read by pyarrow, the rows of the JSON answer; nothing on standard output", code == 0 and out == b"" and err == "" and not wrong and metadata.get(b"siglake.truncated") == b"false", (code, wrong, err[:300]))

    code, out, err = run(["sql", q, "--format", "table", "--max-rows", "all"])
    shown = out.decode().split("\n")
    check(f"{table} as a table: a head, a rule and a line a row", code == 0 and err == "" and len(shown) == len(truth) + 3 and shown[0].split(" | ")[0].strip() == columns[0] and set(shown[1]) == set("-+"), (code, len(shown), shown[:2], err[:300]))

    for extension, form in (("csv", "csv"), ("ndjson", "ndjson"), ("jsonl", "ndjson"), ("arrow", "arrow"), ("json", "json")):
        path = f"{W}/{table}.by-name.{extension}"
        code, out, err = run(["sql", q, "--max-rows", "all", "-o", path])
        same = code == 0 and out == b"" and err == "" and os.path.exists(path)
        if same and form == "csv":
            same = sorted(open(path, "rb").read().split(b"\n")) == sorted(csv_bytes.split(b"\n"))
        elif same and form == "arrow":
            same = not differ(as_set([from_arrow(row[column], dtype) for column, dtype in zip(columns, dtypes)] for row in pyarrow.ipc.open_stream(path).read_all().to_pylist(maps_as_pydicts="strict")), truth)
        elif same:
            lines = [json.loads(line) for line in open(path)]
            rows = lines[0]["rows"] if form == "json" else [row for line in lines[1:-1] for row in line["rows"]]
            same = not differ(as_set([from_json(row.get(column), dtype) for column, dtype in zip(columns, dtypes)] for row in rows), truth)
        check(f"{table} to a file named .{extension}: the form its name says", same, (code, err[:300]))
        os.remove(path) if os.path.exists(path) else None

# ---------------------------------------------------------------- an answer that was cut says so
spans = json.loads(api("/api/v1/sql", {"query": f"select count(*) as n from {L}.traces"})[1])["rows"][0]["n"]
q = f"select * from {L}.traces"
code, out, err = run(["sql", q])
notes = said(err)
read = list(csv.reader(io.StringIO(out.decode(), newline="")))
check("no most said: 1,000 rows, and one line of JSON on standard error that says the answer was cut", code == 0 and len(read) == 1001 and len(notes) == 1 and notes[0] and notes[0].get("notice") == "truncated" and notes[0].get("row_count") == 1000 and "--max-rows" in notes[0].get("message", ""), (code, len(read), err[:400]))
for form in ("csv", "json", "ndjson", "arrow", "parquet", "table"):
    code, out, err = run(["sql", q, "--format", form, "--max-rows", "5"])
    notes = said(err)
    if code != 0:
        rows_out = None
    elif form == "csv":
        rows_out = len(list(csv.reader(io.StringIO(out.decode(), newline="")))) - 1
    elif form == "json":
        rows_out = len(json.loads(out)["rows"])
    elif form == "ndjson":
        rows_out = sum(len(json.loads(line).get("rows", [])) for line in out.decode().splitlines())
    elif form == "arrow":
        rows_out = pyarrow.ipc.open_stream(io.BytesIO(out)).read_all().num_rows
    elif form == "parquet":
        rows_out = pyarrow.parquet.read_table(io.BytesIO(out)).num_rows
    else:
        rows_out = len(out.decode().split("\n")) - 3
    check(f"--max-rows 5 as {form}: five rows, exit 0, and the notice", code == 0 and rows_out == 5 and len(notes) == 1 and notes[0] and notes[0].get("notice") == "truncated" and notes[0].get("row_count") == 5 and notes[0].get("max_rows") == 5, (code, rows_out, err[:300]))
code, out, err = run(["sql", q, "--max-rows", "5", "--errors", "text"])
check("the notice in words", code == 0 and err.startswith("siglake: the answer was cut at 5 rows and there are more: --max-rows said so"), err[:300])
code, out, err = run(["sql", q, "--max-rows", "5", "-q"])
check("-q: no notice", code == 0 and err == "" and len(out) > 100, err[:300])
code, out, err = run(["sql", q, "--max-rows", "0"])
notes = said(err)
check("--max-rows 0: the columns' names, no row, and the notice", code == 0 and len(out.decode().splitlines()) == 1 and notes and notes[0] and notes[0].get("notice") == "truncated", (code, out[:100], err[:300]))
code, out, err = run(["sql", f"select * from {L}.traces limit 7"])
check("an answer within its most says nothing", code == 0 and err == "" and len(out.decode().splitlines()) == 8, (code, err[:300]))
began = time.time()
code, out, err = run(["sql", q, "--format", "csv", "--max-rows", "all", "--stats", "-o", f"{W}/all.csv"])
all_seconds = time.time() - began
notes = said(err)
check("--max-rows all: every row, said after the reply by the reader and shown by --stats", code == 0 and len(notes) == 1 and notes[0] and notes[0].get("notice") == "stats" and notes[0].get("row_count") == spans and notes[0].get("truncated") is False and "elapsed_ms" in (notes[0].get("stats") or {}), (code, err[:400], spans))
code, out, err = run(["sql", q, "--format", "csv", "-o", f"{W}/all2.csv", "--stats"])
notes = said(err)
check("to a file with no most said: every row", code == 0 and notes and notes[0] and notes[0].get("row_count") == spans and os.path.getsize(f"{W}/all2.csv") == os.path.getsize(f"{W}/all.csv"), (code, err[:300]))
os.remove(f"{W}/all2.csv")
code, out, err = run(["sql", q, "--format", "json", "--max-rows", "all", "-o", f"{W}/whole.json"])
notes = said(err)
check("an answer sent whole is cut at the reader's own most, and the notice says whose most it was", spans > 100000 and code == 0 and len(notes) == 1 and notes[0] and notes[0].get("row_count") == 100000 and "the reader sends no more rows in an answer sent whole" in notes[0].get("message", ""), (code, err[:400], spans))

# ---------------------------------------------------------------- a reply that ends short
for form, extension in (("csv", "csv"), ("arrow", "arrow"), ("parquet", "parquet"), ("json", "json"), ("ndjson", "ndjson")):
    path = f"{W}/short.{extension}"
    code, out, err = run(["sql", "select 1", "--format", form, "-o", path], endpoint=FAKE + "/short")
    notes = said(err)
    left = [name for name in os.listdir(W) if "short." in name]
    check(f"a reply made to end short as {form}: exit 13, kind incomplete, and no file", code == 13 and len(notes) == 1 and notes[0] and notes[0].get("kind") == "incomplete" and notes[0].get("exit") == 13 and out == b"" and not left, (code, err[:300], left))
code, out, err = run(["sql", "select 1", "--format", "csv"], endpoint=FAKE + "/short")
check("the same to standard output: what had arrived, and exit 13", code == 13 and out == b"a,b\n1,2\n" and said(err)[0].get("kind") == "incomplete", (code, out, err[:300]))
# A real reader gives a question up after its first rows: the reply ends short, or the reader says 504 before any row.
timeout = max(0.15, min(all_seconds * 0.4, 5.0))
code, out, err = run(["sql", q, "--format", "csv", "--max-rows", "all", "--timeout", f"{int(timeout * 1000)}ms", "-o", f"{W}/given-up.csv"])
notes = said(err)
figures["given_up"] = {"whole_answer_seconds": round(all_seconds, 2), "timeout_ms": int(timeout * 1000), "exit": code, "kind": notes[0].get("kind") if notes and notes[0] else None}
check("a real question given up on the way: exit 13 (the reply ended short) or 7 (the reader said so before any row), and no file", code in (13, 7) and notes and notes[0] and notes[0].get("kind") in ("incomplete", "time") and not os.path.exists(f"{W}/given-up.csv"), (code, err[:400]))
code, out, err = run(["sql", q, "--format", "ndjson", "--max-rows", "all", "--timeout", f"{int(timeout * 1000)}ms", "-o", f"{W}/given-up.ndjson"])
notes = said(err)
figures["given_up"]["ndjson"] = {"exit": code, "kind": notes[0].get("kind") if notes and notes[0] else None}
check("the same as ndjson says why: exit 7, kind time", code == 7 and notes and notes[0] and notes[0].get("kind") == "time" and not os.path.exists(f"{W}/given-up.ndjson"), (code, err[:400]))

# What is said after a reply did not arrive: what is known is said, and nothing is guessed.
code, out, err = run(["sql", "select 1", "--format", "csv", "--max-rows", "2"], endpoint=FAKE + "/rows2")
notes = said(err)
check("no trailers, and as many rows as the most: exit 0, and a notice that whether it was cut is not known", code == 0 and out == b"a,b\n0,x\n1,x\n" and len(notes) == 1 and notes[0] and notes[0].get("notice") == "truncation_unknown" and notes[0].get("row_count") == 2, (code, out, err[:300]))
code, out, err = run(["sql", "select 1", "--format", "csv", "--max-rows", "5"], endpoint=FAKE + "/rows2")
check("no trailers, and fewer rows than the most: not cut, and nothing said", code == 0 and err == "", (code, err[:300]))
code, out, err = run(["sql", "select 1", "--format", "arrow", "--max-rows", "5"], endpoint=FAKE + "/rows2")
notes = said(err)
check("no trailers as arrow with a most: the notice, since rows are not counted in that form", code == 0 and len(notes) == 1 and notes[0] and notes[0].get("notice") == "truncation_unknown", (code, err[:300]))
code, out, err = run(["sql", "select 1", "--format", "arrow", "--max-rows", "all"], endpoint=FAKE + "/rows2")
check("no trailers and no most: nothing could have been cut, and nothing is said", code == 0 and err == "", (code, err[:300]))
check("the client asks for trailers where the form needs them", any(seen["case"] == "rows2" and seen["te"] == "trailers" for seen in fake_seen), fake_seen[-3:])
for form in ("arrow", "parquet", "json"):
    code, out, err = run(["sql", "select 1", "--format", form, "-o", f"{W}/hidden.{form}"], endpoint=FAKE + "/hidden")
    check(f"a reply ended short and sent on as if whole, as {form}: seen by the form's own end, exit 13, no file", code == 13 and (said(err)[0] or {}).get("kind") == "incomplete" and not os.path.exists(f"{W}/hidden.{form}"), (code, err[:300]))

# The open reader behind something that holds each reply whole and sends it on without what follows it.
STRIP = FAKE + "/strip"
code, out, err = run(["status"], endpoint=STRIP)
check("behind something that drops trailers: status says so, and what is then not said", code == 0 and "trailers  do not arrive" in out.decode() and "ready     yes" in out.decode(), (code, out, err[:300]))
code, out, err = run(["status", "--json"], endpoint=STRIP)
check("and as JSON", code == 0 and json.loads(out).get("trailers") is False, (code, out, err[:300]))
q5 = f"select span_id from {L}.traces"
code, out, err = run(["sql", q5, "--max-rows", "5"], endpoint=STRIP)
notes = said(err)
check("behind it, CSV cut at its most: the five rows, and a notice that whether there are more is not known", code == 0 and len(out.decode().splitlines()) == 6 and len(notes) == 1 and (notes[0] or {}).get("notice") == "truncation_unknown" and notes[0].get("row_count") == 5, (code, err[:300]))
code, out, err = run(["sql", f"{q5} limit 3", "--max-rows", "5"], endpoint=STRIP)
check("behind it, CSV of fewer rows than its most: whole by the client's own count, and nothing said", code == 0 and len(out.decode().splitlines()) == 4 and err == "", (code, err[:300]))
code, out, err = run(["sql", q5, "--max-rows", "5", "--stats"], endpoint=STRIP)
notes = said(err)
check("behind it, --stats says the count the client made and that the reader's did not arrive", code == 0 and len(notes) == 2 and (notes[1] or {}).get("notice") == "stats" and notes[1].get("row_count") == 5 and notes[1].get("truncated") is None and notes[1].get("stats") is None, (code, err[:400]))
for form in ("arrow", "parquet"):
    code, out, err = run(["sql", q5, "--max-rows", "5", "--format", form], endpoint=STRIP)
    notes = said(err)
    rows_out = (pyarrow.ipc.open_stream(io.BytesIO(out)).read_all() if form == "arrow" else pyarrow.parquet.read_table(io.BytesIO(out))).num_rows if code == 0 else None
    check(f"behind it, {form}: the rows, and the same notice", code == 0 and rows_out == 5 and len(notes) == 1 and (notes[0] or {}).get("notice") == "truncation_unknown", (code, rows_out, err[:300]))
code, out, err = run(["sql", q5, "--max-rows", "5", "--format", "ndjson"], endpoint=STRIP)
notes = said(err)
check("behind it, lines of JSON say in their last line that the answer was cut, and the client says it", code == 0 and len(notes) == 1 and (notes[0] or {}).get("notice") == "truncated" and notes[0].get("row_count") == 5, (code, err[:300]))
code, out, err = run(["sql", q5, "--max-rows", "5", "--format", "table"], endpoint=STRIP)
check("behind it, a table is read from lines of JSON and says the same", code == 0 and (said(err)[0] or {}).get("notice") == "truncated", (code, err[:300]))
code, out, err = run(["sql", "selec 1"], endpoint=STRIP)
check("behind it, a failure is the reader's own, in its words", code == 3 and (said(err)[0] or {}).get("kind") == "question", (code, err[:300]))

# ---------------------------------------------------------------- each kind of failure, its exit code and its line
with open(f"{W}/long.sql", "w") as out_file:
    out_file.write("select 1 -- " + "x" * 1_200_000)
holder, holding = held(ONE)
kinds = [
    ("question: SQL that does not parse", ["sql", "selec 1"], OPEN, 3, "question", 400),
    ("question: a column that is not there", ["sql", f"select nope from {L}.logs"], OPEN, 3, "question", 400),
    ("question: a statement that would change something", ["sql", f"drop table {L}.logs"], OPEN, 3, "question", 400),
    ("question: SHOW TABLES, which is off", ["sql", "show tables"], OPEN, 3, "question", 400),
    ("question: a division by zero", ["sql", f"select 1 / (severity_number - severity_number) from {L}.logs"], OPEN, 3, "question", 400),
    ("table: describe of a table that is not there", ["describe", f"{L}.nope"], OPEN, 18, "table", 404 if NEW_READER else 400),
    ("token: none, where the reader has tokens", ["sql", question], TOK, 4, "token", 401),
    ("request: a path the reader does not have", ["tables"], OPEN + "/nope", 5, "request", 404),
    ("size: a question longer than the reader takes", ["sql", "-f", f"{W}/long.sql"], OPEN, 6, "size", 413),
    ("time: a question given 50 ms", ["sql", slow(), "--timeout", "50ms"], OPEN, 7, "time", 504),
    ("busy: a reader that answers one question at a time, asked a second", ["sql", "select 1", "--retry", "0"], ONE, 8, "busy", 503),
    ("memory: a question that needs more than a mebibyte, of a reader that gives one", ["sql", f"select count(distinct span_id) as n from {L}.traces", "--retry", "0"], SMALL, 9, "memory", 507),
    ("catalog: the tables of a reader whose catalog is not there", ["tables", "--retry", "0"], NOCAT, 10, "catalog", 503),
    ("not_ready: the status of that reader", ["status"], NOCAT, 16, "not_ready", 503),
    ("connect: nothing at the address", ["sql", "select 1"], "http://127.0.0.1:1", 12, "connect", None),
    ("config: an address that is not one", ["sql", "select 1"], "ftp://reader", 14, "config", None),
    ("config: a profile that is not kept", ["sql", "select 1", "--profile", "nope"], OPEN, 14, "config", None),
    ("usage: a form that is not one", ["sql", "select 1", "--format", "xml"], OPEN, 2, "usage", None),
    ("usage: an option that is not one", ["tables", "--limit", "5"], OPEN, 2, "usage", None),
    ("usage: a most that is not a number", ["sql", "select 1", "--max-rows", "-5"], OPEN, 2, "usage", None),
    ("usage: the token and the question both from standard input", ["sql", "--token-stdin"], OPEN, 2, "usage", None),
    ("output: a file where there is no directory", ["sql", "select 1", "-o", f"{W}/no/such/dir/a.csv"], OPEN, 17, "output", None),
    # In the full program these two are a server's own commands: see below.
    *([] if FULL else [("absent: a server's command in the client's build", ["serve", "--listen", "0.0.0.0:4318"], OPEN, 19, "absent", None), ("absent: another", ["ingest"], OPEN, 19, "absent", None)]),
    ("a reader's store that failed (made of bytes)", ["sql", "select 1", "--retry", "0"], FAKE + "/kind-store-503", 11, "store", 503),
    ("a reader's catalog away (made of bytes)", ["sql", "select 1", "--retry", "0"], FAKE + "/kind-catalog-503", 10, "catalog", 503),
    ("a reader that itself failed (made of bytes)", ["sql", "select 1"], FAKE + "/kind-failed-500", 1, "failed", 500),
    ("a kind this release does not know (made of bytes)", ["sql", "select 1"], FAKE + "/kind-quota-429", 1, "failed", 429),
    ("reply: a gateway's page in the reader's place", ["sql", "select 1"], FAKE + "/html502", 15, "reply", 502),
    ("reply: a sign-in page with status 200", ["sql", "select 1"], FAKE + "/login200", 15, "reply", 200),
    ("not_ready: a reader still reading its tables (made of bytes)", ["status"], FAKE + "/notready", 16, "not_ready", 503),
]
for name, args, endpoint, exit_code, kind, http_status in kinds:
    code, out, err = run(args, endpoint=endpoint, stdin=b"")
    notes = said(err)
    line = notes[-1] if notes and notes[-1] else {}
    ok = code == exit_code and line.get("kind") == kind and line.get("exit") == exit_code and line.get("status") == http_status and bool(line.get("error")) and len(notes) == 1
    if args[0] != "status":
        ok = ok and out == b""
    check(f"{name}: exit {exit_code}, kind {kind}, one line of JSON", ok and "INTERNAL-NAME" not in err, (code, err[:500], out[:100], holding))
code, out, err = run(["describe", f"{L}.nope"])
if NEW_READER:
    # The reader said it itself: a program is told where the tables are to be had and nothing more is asked; a person is told the tables.
    check("table: the line says where the tables there are are to be had", "siglake tables" in (said(err)[0] or {}).get("hint", ""), err[:400])
    code, out, err = run(["describe", f"{L}.nope", "--errors", "text"])
    check("table: said in words, the tables there are go with it", code == 18 and f"no table named \"{L}.nope\"" in err and f"{L}.logs" in err, (code, err[:400]))
    code, out, err = run(["sql", f"select count(*) from {L}.nope"])
    check("table: a question that names a table that is not there: exit 18, kind table, in the reader's words", code == 18 and (said(err)[0] or {}).get("kind") == "table" and (said(err)[0] or {}).get("status") == 404 and "nope" in (said(err)[0] or {}).get("error", ""), (code, err[:400]))
else:
    check("table: the line names the tables there are", f"{L}.logs" in (said(err)[0] or {}).get("hint", ""), err[:400])
    code, out, err = run(["describe", f"{L}.nope", "--errors", "text"])
    check("table: said in words, the tables there are go with it", code == 18 and f"no table named \"{L}.nope\"" in err and f"{L}.logs" in err, (code, err[:400]))
    code, out, err = run(["sql", f"select count(*) from {L}.nope"])
    check("table: a question that names a table that is not there is, of this reader, a question it could not answer: exit 3", code == 3 and (said(err)[0] or {}).get("kind") == "question", (code, err[:400]))
if FULL:
    # The full program: a server's command is its own, the client's are listed after the roles, and what a merge is told is no flag of theirs.
    code, out, err = run(["ingest", "--help"])
    check("the full program: a server's command is the server's own", code == 0 and "--listen" in out.decode() and "--wal-dir" in out.decode(), (code, out[:200], err[:200]))
    code, out, err = run(["--help"])
    listed = [line.split()[0] for line in out.decode().split("Commands:\n", 1)[-1].split("\n\n", 1)[0].splitlines() if line.startswith("  ")]
    wanted = ["ingest", "compact", "query", "sql", "tables", "describe", "explain", "status", "mcp", "profile"]
    check("the full program: its help lists the roles, then what asks a reader", code == 0 and listed[:len(wanted)] == wanted, listed)
    code, out, err = run(["sql", "select 1", "--merge-uploads", "2"])
    line = (said(err) or [None])[-1] or {}
    check("the full program: what a merge is told is no flag of a command that asks: usage, exit 2, one line of JSON", code == 2 and line.get("kind") == "usage" and out == b"" and len(said(err)) == 1, (code, err[:300]))
    code, out, err = run(["sql", "--help"])
    check("the full program: nor is it in such a command's help", code == 0 and "--merge-" not in out.decode() and "--scratch-dir" not in out.decode() and "--endpoint" in out.decode(), out[:300])
    code, out, err = run(["--merge-uploads", "2", "sql", "select 1 as one", "--format", "csv"])
    check("the full program: told before the command, it is taken and the question asked all the same", code == 0 and out == b"one\n1\n", (code, out[:100], err[:300]))
code, out, err = run(["sql", question], endpoint=TOK)
check("token: the line says that no token was sent", "no token was sent" in (said(err)[0] or {}).get("hint", ""), err[:400])
code, out, err = run(["sql", "select 1"], endpoint=FAKE + "/kind-quota-429")
check("a kind this release does not know is said beside its own", (said(err)[0] or {}).get("reader_kind") == "quota", err[:300])
code, out, err = run(["sql", "selec 1", "--errors", "text"])
check("--errors text: the failure in words", code == 3 and err.startswith("siglake: SQL error") and said(err)[0] is None, err[:300])
code, out, err = run(["sql", "selec 1"], SIGLAKE_ERRORS="text")
check("SIGLAKE_ERRORS=text: the same", code == 3 and err.startswith("siglake: SQL error"), err[:300])
after = ended(holder, ONE)
figures["killed"] = {"while_rows_were_sent_s": after}
check("a client killed while its answer is sent ends its question at the reader", holding and after is not None and after < 2, (holding, after))
# One killed before the reader has sent a row: how long the reader keeps the question is measured and not judged here.
quiet = wait_for(lambda: under_way(OPEN) == 0, 30)
waiting = subprocess.Popen([B, "sql", slow(10_000_000_000), "--timeout", "40s"], env=env_of(OPEN), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
asking = wait_for(lambda: under_way(OPEN) >= 1)
time.sleep(1)
figures["killed"]["before_any_row_s"] = kept = ended(waiting, OPEN, 45)
figures["killed"]["the_question_alone_takes_about_s"] = 20
check("a client killed before any row: the reader had no question, then this one, and is rid of it no later than the question's own time (how long it kept it is a figure)", quiet and asking and kept is not None, (quiet, asking, kept))
with open("/dev/full", "wb") as full:
    done = subprocess.run([B, "sql", f"select * from {L}.traces", "--max-rows", "all"], stdout=full, stderr=subprocess.PIPE, env=env_of(OPEN))
check("output: standard output that takes no more: exit 17", done.returncode == 17 and (said(done.stderr.decode())[0] or {}).get("kind") == "output", (done.returncode, done.stderr[:300]))
piped = subprocess.Popen([B, "sql", f"select * from {L}.traces", "--max-rows", "all"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env_of(OPEN))
first = piped.stdout.readline()
piped.stdout.close()
code = piped.wait(timeout=60)
check("a pipe whose reader went away (| head): exit 0 and not a word", code == 0 and piped.stderr.read() == b"" and first.startswith(b"timestamp,"), (code, first[:60]))

fake_turns.pop("busyonce", None)
began = time.time()
code, out, err = run(["sql", "select 1"], endpoint=FAKE + "/busyonce")
check("a reader that says to come back is asked again after the second it names", code == 0 and out == b"n\n1\n" and err == "" and time.time() - began >= 0.9 and fake_turns.get("busyonce") == 2, (code, out, err[:300], fake_turns.get("busyonce")))
fake_turns.pop("busyonce", None)
code, out, err = run(["sql", "select 1", "--retry", "0"], endpoint=FAKE + "/busyonce")
check("--retry 0: it is not, and the line says when to come back", code == 8 and (said(err)[0] or {}).get("retry_after_s") == 1, (code, err[:300]))

# ---------------------------------------------------------------- tokens and profiles
config = f"{HOME}/.config/siglake/config.toml"
asker, other = TOKENS["asker"], TOKENS["other"]
code, out, err = run(["sql", question], endpoint=TOK, SIGLAKE_TOKEN=asker)
check("a token from SIGLAKE_TOKEN", code == 0 and out == f"n\n{want_count}\n".encode(), (code, err[:300]))
code, out, err = run(["sql", question, "--token-file", f"{W}/token.asker"], endpoint=TOK)
check("a token from --token-file", code == 0 and out == f"n\n{want_count}\n".encode(), (code, err[:300]))
code, out, err = run(["sql", question, "--token-stdin"], endpoint=TOK, stdin=asker.encode() + b"\n")
check("a token from --token-stdin", code == 0 and out == f"n\n{want_count}\n".encode(), (code, err[:300]))
code, out, err = run(["sql", question], endpoint=TOK, SIGLAKE_TOKEN="not-a-token-the-reader-knows")
check("token: one the reader does not know: exit 4, status 401", code == 4 and (said(err)[0] or {}).get("status") == 401, (code, err[:300]))
code, out, err = run(["sql", question], endpoint=TOK, SIGLAKE_TOKEN=other)
check("token: one for another workspace: exit 4, status 403", code == 4 and (said(err)[0] or {}).get("status") == 403 and (said(err)[0] or {}).get("kind") == "token", (code, err[:300]))
code, out, err = run(["tables"], endpoint=TOK, SIGLAKE_TOKEN=other)
check("tables with a token: the tables it may ask of", code == 0 and out.decode().split() == [f"{L}o.logs", f"{L}o.metrics", f"{L}o.traces"], (code, out, err[:300]))
code, out, err = run(["tables"], endpoint=TOK, SIGLAKE_TOKEN=TOKENS["sender"])
check("tables with a token that may only send: none, and a notice", code == 0 and out == b"" and (said(err)[0] or {}).get("notice") == "no_tables", (code, out, err[:300]))
code, out, err = run(["status"], endpoint=TOK, SIGLAKE_TOKEN=asker)
check("status with a token: asking allowed with it", code == 0 and "allowed with a token, of 3 tables" in out.decode(), (code, out, err[:300]))
code, out, err = run(["status"], endpoint=TOK)
check("status without one where one is needed: the reader is ready, asking is refused, exit 4", code == 4 and "ready     yes" in out.decode() and "refused without a token" in out.decode(), (code, out, err[:300]))

# One table told of, held to its workspace, as the catalog has the table at that moment: what it says of how
# long it keeps its rows is set, changed and taken away by the program that has the catalog and the store.
one_table = lambda name, token=None: api(f"/api/v1/tables/{name}", token=token, base=TOK)
kind_of = lambda reply: json.loads(reply[1]).get("kind")
# A reader before 1.0.3 has no such address, and says so with the kind `request`.
if CORE and kind_of(one_table(f"{L}.logs", asker)) != "request":
    seconds = lambda name, token: json.loads(one_table(name, token)[1]).get("retention_seconds", "not said")
    told = one_table(f"{L}.logs")
    check("one table, without a token where one is needed: 401", told[0] == 401 and kind_of(told) == "token", told)
    told = one_table(f"{L}.logs", asker)
    check("one table, with its workspace's token: its name, its workspace, and nothing said of its rows", told[0] == 200 and json.loads(told[1]) == {"name": f"{L}.logs", "workspace": L, "table": "logs", "retention_seconds": None}, told)
    there, nowhere = one_table(f"{L}.logs", other), one_table(f"{L}.nope", other)
    check("one table, with another workspace's token: 403, in the same words whether it is there", there[0] == nowhere[0] == 403 and kind_of(there) == "token" and there == nowhere, (there, nowhere))
    check("one table, with a token that may only send: 403", one_table(f"{L}.logs", TOKENS["sender"])[0] == 403)
    told = one_table(f"{L}o.logs", other)
    check("the other workspace's, with its own token", told[0] == 200 and json.loads(told[1])["workspace"] == L + "o", told)
    told = one_table(f"{L}.nope", asker)
    check("one table that is not in the catalog: 404", told[0] == 404 and kind_of(told) == "table", told)
    for args, wanted in ((["--retention-secs", "86400"], 86400), (["--retention-secs", "7200"], 7200), (["--forever"], 0), (["--as-told"], None)):
        done = subprocess.run([CORE, "retention", f"{L}.logs", "--tables-root", ROOT] + args, capture_output=True, text=True, timeout=600)
        check(f"retention {' '.join(args)}: the reader says it at the next asking, and of no other table", done.returncode == 0 and seconds(f"{L}.logs", asker) == wanted and seconds(f"{L}.traces", asker) is None, (done.returncode, done.stderr[-300:], one_table(f"{L}.logs", asker)))
        if wanted == 86400:
            code, out, err = run(["describe", f"{L}.logs", "--format", "table", "--errors", "text"], endpoint=TOK, SIGLAKE_TOKEN=asker)
            check("describe drawn as a table, with a token: it says how long the rows are kept", code == 0 and "for 1 day" in err, (code, err[:300]))
else:
    skipped.append("one table told of, and its rows kept by the catalog's word")

code, out, err = run(["profile", "list"], endpoint=None)
check("no profile kept: an empty list", code == 0 and out == b"", (code, out, err))
code, out, err = run(["profile", "set", "work", "--endpoint", TOK, "--token-stdin"], endpoint=None, stdin=asker.encode() + b"\n")
mode = stat.S_IMODE(os.stat(config).st_mode) if os.path.exists(config) else None
dir_mode = stat.S_IMODE(os.stat(os.path.dirname(config)).st_mode) if os.path.exists(config) else None
check("profile set: the file is made, the owner's alone (0600 in a directory 0700), and the token is not said back", code == 0 and mode == 0o600 and dir_mode == 0o700 and asker not in out.decode() + err and "in use" in out.decode(), (code, oct(mode or 0), oct(dir_mode or 0), err))
code, out, err = run(["sql", question], endpoint=None)
check("a question with nothing said: the profile in use, its address and its token", code == 0 and out == f"n\n{want_count}\n".encode(), (code, err[:300]))
code, out, err = run(["profile", "list"], endpoint=None)
code2, out2, err2 = run(["profile", "list", "--json"], endpoint=None)
listed = json.loads(out2) if code2 == 0 else {}
check("profile list: the address, that a token is kept, never the token", code == 0 and out.decode().startswith(f"* work  {TOK}  a token kept") and asker not in out.decode() + out2.decode() and listed.get("current") == "work" and listed["profiles"][0]["token"] == "kept", (code, out, out2))
code, out, err = run(["profile", "set", "elsewhere", "--endpoint", TOK, "--token-file", f"{W}/token.other"], endpoint=None)
check("profile set --token-file: the file's path is kept, not its token", code == 0 and other not in open(config).read() and f"{W}/token.other" in open(config).read() and stat.S_IMODE(os.stat(config).st_mode) == 0o600, (code, err))
code, out, err = run(["sql", question, "--profile", "elsewhere"], endpoint=None)
check("--profile: another profile's token (here one that may not ask: exit 4)", code == 4 and (said(err)[0] or {}).get("status") == 403, (code, err[:300]))
code, out, err = run(["sql", question], endpoint=None, SIGLAKE_PROFILE="elsewhere")
check("SIGLAKE_PROFILE: the same", code == 4, (code, err[:300]))
code, out, err = run(["sql", question, "--profile", "elsewhere"], endpoint=None, SIGLAKE_TOKEN=asker)
check("SIGLAKE_TOKEN is taken before a profile's token", code == 0, (code, err[:300]))
before = len(fake_seen)
code, out, err = run(["sql", "select 1"], endpoint=FAKE + "/rows2")
check("a profile's token is not sent to an address that is not the profile's", code == 0 and len(fake_seen) > before and not any(seen["authorization"] for seen in fake_seen[before:]), fake_seen[before:])
code, out, err = run(["sql", question], endpoint="http://localhost:7291")
check("and where that address wants a token, the line says whose token was held back", code == 4 and "profile work has one" in (said(err)[0] or {}).get("hint", ""), (code, err[:400]))
code, out, err = run(["profile", "use", "elsewhere"], endpoint=None)
code2, out2, err2 = run(["tables"], endpoint=None)
check("profile use: the profile in use from then on", code == 0 and code2 == 0 and out2.decode().split() == [f"{L}o.logs", f"{L}o.metrics", f"{L}o.traces"], (code, out, code2, out2, err2[:300]))
with open(config, "a") as out_file:
    out_file.write('\n[profiles.work.later]\nsigned_in_by = "a release to come"\n')
code, out, err = run(["profile", "use", "work"], endpoint=None)
check("what a later release wrote in the file is kept when this one writes it", code == 0 and "signed_in_by" in open(config).read() and stat.S_IMODE(os.stat(config).st_mode) == 0o600, (code, err, open(config).read().replace(asker, "<token>")[:400]))
os.chmod(config, 0o644)
code, out, err = run(["sql", question], endpoint=None)
check("a profiles file others can read is refused in plain words: exit 14, and what to do", code == 14 and "can be read or written by others" in (said(err)[0] or {}).get("error", "") and "chmod 600" in (said(err)[0] or {}).get("hint", ""), (code, err[:400]))
os.chmod(config, 0o600)
code, out, err = run(["profile", "set", "third", "--endpoint", OPEN], endpoint=None, XDG_CONFIG_HOME=f"{W}/xdg")
check("XDG_CONFIG_HOME is where the file is when it is said", code == 0 and os.path.exists(f"{W}/xdg/siglake/config.toml") and stat.S_IMODE(os.stat(f"{W}/xdg/siglake/config.toml").st_mode) == 0o600, (code, err))
code, out, err = run(["profile", "set", "fourth", "--endpoint", OPEN], endpoint=None, SIGLAKE_CONFIG=f"{W}/elsewhere.toml")
check("SIGLAKE_CONFIG names the file itself", code == 0 and os.path.exists(f"{W}/elsewhere.toml"), (code, err))
code, out, err = run(["profile", "set", "fifth"], endpoint=None)
check("a new profile without an address: exit 2", code == 2, (code, err))
code, out, err = run(["profile", "remove", "elsewhere"], endpoint=None)
code2, out2, err2 = run(["sql", question, "--profile", "elsewhere"], endpoint=None)
check("profile remove: gone, and asking by its name is exit 14 with the profiles there are", code == 0 and code2 == 14 and "work" in (said(err2)[0] or {}).get("hint", ""), (code, code2, err2[:300]))

# No token in any process's arguments, however it is given.
def arguments_hold(token):
    found = []
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            if token.encode() in open(f"/proc/{pid}/cmdline", "rb").read():
                found.append(pid)
        except OSError:
            pass
    return found


def environment_holds(pid, token):
    try:
        return token.encode() in open(f"/proc/{pid}/environ", "rb").read()
    except OSError:
        return None


for way, args, more, stdin in (("SIGLAKE_TOKEN", [], {"SIGLAKE_TOKEN": asker}, None), ("--token-file", ["--token-file", f"{W}/token.asker"], {}, None), ("--token-stdin", ["--token-stdin"], {}, asker.encode() + b"\n"), ("a profile", [], {"endpoint": None}, None)):
    endpoint = more.pop("endpoint", TOK)
    running, asking = held(endpoint, args, stdin, **more)
    in_arguments, in_environment = arguments_hold(asker), environment_holds(running.pid, asker)
    after = ended(running, TOK)
    check(f"a token given by {way}: in no process's arguments while the question runs" + ("" if way == "SIGLAKE_TOKEN" else ", nor in the client's environment"), asking and after is not None and not in_arguments and (in_environment is False or way == "SIGLAKE_TOKEN"), (asking, after, in_arguments, in_environment))

# ---------------------------------------------------------------- a terminal
def on_a_terminal(args, columns=120):
    """The client with a terminal for standard output and another for standard error."""
    out_master, out_slave = pty.openpty()
    err_master, err_slave = pty.openpty()
    for slave in (out_slave, err_slave):
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 40, columns, 0, 0))
    child = subprocess.Popen([B] + args, stdin=subprocess.DEVNULL, stdout=out_slave, stderr=err_slave, env=env_of(OPEN))
    os.close(out_slave)
    os.close(err_slave)
    got = {out_master: b"", err_master: b""}
    open_ends = [out_master, err_master]
    while open_ends:
        ready, _, _ = select.select(open_ends, [], [], 30)
        if not ready:
            break
        for end in ready:
            try:
                data = os.read(end, 65536)
            except OSError:
                data = b""
            if data:
                got[end] += data
            else:
                open_ends.remove(end)
    code = child.wait(timeout=30)
    for end in (out_master, err_master):
        os.close(end)
    return code, got[out_master].decode(errors="replace").replace("\r\n", "\n"), got[err_master].decode(errors="replace").replace("\r\n", "\n")


code, out, err = on_a_terminal(["sql", f"select service_name, count(*) as n from {L}.traces group by 1 order by 2 desc, 1 limit 3"])
shown = out.split("\n")
check("on a terminal: a table unless told, and the count of rows in words on standard error", code == 0 and shown[0].split(" | ")[0].strip() == "service_name" and len(shown) == 6 and err.strip() == "siglake: 3 rows", (code, out, err))
code, out, err = on_a_terminal(["sql", f"select * from {L}.logs order by timestamp limit 2"], columns=100)
check("on a terminal: a table wider than it is a line for each column", code == 0 and out.startswith("-[ row 1 ]") and "\nbody " in out and "-[ row 2 ]" in out, (code, out[:300], err))
code, out, err = on_a_terminal(["sql", f"select body from {L}.logs where body like '%red%' limit 1"])
check("on a terminal: a row's own escape codes are shown and not obeyed", code == 0 and "\x1b" not in out and "\\u{1b}[31mred" in out, (code, out, err))
code, out, err = on_a_terminal(["sql", "select 1", "--format", "arrow"])
check("on a terminal: an Arrow stream is refused, exit 2, in words", code == 2 and out == "" and err.startswith("siglake: an Arrow stream or a Parquet file is not text for a terminal"), (code, out[:100], err))
code, out, err = on_a_terminal(["sql", "selec 1"])
check("on a terminal: a failure in words", code == 3 and err.startswith("siglake: SQL error"), (code, err))
code, out, err = run(["sql", f"select * from {L}.logs order by timestamp limit 2", "-x"])
check("-x: a line for each column, anywhere", code == 0 and out.decode().startswith("-[ row 1 ]") and out.decode().count("\n") == 2 * (len(described["logs"]) + 1), (code, out[:200], err))

# ---------------------------------------------------------------- TLS
code, out, err = run(["status", "--ca-file", f"{W}/ca.crt"], endpoint=f"https://localhost:{TLS_PORT}")
check("https with --ca-file: a certificate of that authority is trusted", code == 0 and "ready     yes" in out.decode(), (code, out, err[:300]))
code, out, err = run(["status"], endpoint=f"https://localhost:{TLS_PORT}")
check("https without it: the system does not know that authority: exit 12", code == 12 and "TLS" in (said(err)[0] or {}).get("error", ""), (code, err[:300]))
code, out, err = run(["status"], endpoint=f"https://localhost:{TLS_PORT}", SSL_CERT_FILE=f"{W}/ca.crt")
check("https with SSL_CERT_FILE: the system's certificates are read from where it says", code == 0, (code, err[:300]))
code, out, err = run(["sql", f"select * from {L}.traces", "--max-rows", "50000", "--format", "csv", "--stats", "--ca-file", f"{W}/ca.crt"], endpoint=f"https://localhost:{TLS_PORT}")
notes = said(err)
check("an answer over https, and what the reader says after it", code == 0 and len(notes) == 2 and notes[0].get("notice") == "truncated" and notes[1].get("row_count") == 50000, (code, err[:400]))
code0, _, _ = run(["profile", "set", "tls", "--endpoint", f"https://localhost:{TLS_PORT}", "--ca-file", f"{W}/ca.crt"], endpoint=None, SIGLAKE_CONFIG=f"{W}/tls.toml")
code, out, err = run(["sql", question], endpoint=None, SIGLAKE_CONFIG=f"{W}/tls.toml")
check("a profile keeps the authority's file with the address", code0 == 0 and code == 0 and out == f"n\n{want_count}\n".encode(), (code0, code, err[:300]))
region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-west-2"
code, out, err = run(["status"], endpoint=f"https://s3.{region}.amazonaws.com")
check("https with the system's own certificates: a public address is reached, and is said not to be a reader (exit 15)", code == 15 and (said(err)[0] or {}).get("kind") == "reply", (code, err[:300]))

# ---------------------------------------------------------------- how long, and how much the client holds
turns = []
for _ in range(3):
    began = time.perf_counter()
    done = subprocess.run([B, "sql", question, "--format", "csv"], capture_output=True, env=env_of(OPEN))
    turns.append(round((time.perf_counter() - began) * 1000, 1))
figures["small_answer_ms_three_turns"] = turns
figures["small_answer_reader_elapsed_ms"] = round(json.loads(api("/api/v1/sql", {"query": question})[1])["stats"]["elapsed_ms"], 2)
check("a small answer, start to exit, three turns", all(turn < 1000 for turn in turns), turns)
began = time.perf_counter()
subprocess.run([B, "--version"], capture_output=True, env=env_of(OPEN))
figures["version_ms"] = round((time.perf_counter() - began) * 1000, 1)
def peak_of(pid, running):
    """The most memory a process has held, as the kernel keeps it (VmHWM), read every few milliseconds
    until the process ends. Not what wait4 gives: that counts what this script held when it forked."""
    most = 0
    while running.poll() is None:
        try:
            for line in open(f"/proc/{pid}/status"):
                if line.startswith("VmHWM:"):
                    most = max(most, int(line.split()[1]))
        except OSError:
            break
        time.sleep(0.004)
    return most


large = {}
for form in ("csv", "ndjson", "arrow", "parquet", "json", "table"):
    with open(f"{W}/large.out", "wb") as sink:
        began = time.perf_counter()
        child = subprocess.Popen([B, "sql", f"select * from {L}.traces", "--format", form, "--max-rows", "all", "-q"], stdout=sink, stderr=subprocess.PIPE, env=env_of(OPEN))
        peak = peak_of(child.pid, child)
        child.wait()
        seconds = time.perf_counter() - began
    large[form] = {"exit": child.returncode, "bytes": os.path.getsize(f"{W}/large.out"), "seconds": round(seconds, 2), "peak_rss_mib": round(peak / 1024, 1)}
os.remove(f"{W}/large.out")
figures["large_answer"] = {"rows": spans, "json_rows_the_readers_most": 100000, "peak": "VmHWM of the client, read every 4 ms", "forms": large}
check("a large answer in each form: the client holds a small part of it, whatever the answer's size", all(one["exit"] == 0 and 0 < one["peak_rss_mib"] < 64 for one in large.values()) and large["csv"]["bytes"] > 500_000_000, large)

# ---------------------------------------------------------------- bounds, time, a reader's words, files and tokens
def shows_nothing_a_terminal_acts_on(text):
    return not any(mark in text for mark in ("\x1b", "\x07", "\u009b", "\u202e", "\u200b"))


began = time.time()
code, out, err = run(["tables", "--timeout", "1s"], endpoint=FAKE + "/silent")
check("time: something that takes a request and says nothing: tables --timeout 1s is exit 7 after about a second", code == 7 and (said(err)[0] or {}).get("kind") == "time" and time.time() - began < 6, (code, err[:300], time.time() - began))
began = time.time()
code, out, err = run(["status", "--timeout", "1s"], endpoint=FAKE + "/silent")
check("time: and status --timeout 1s likewise", code == 7 and (said(err)[0] or {}).get("kind") == "time" and time.time() - began < 6, (code, err[:300], time.time() - began))
began = time.time()
code, out, err = run(["tables"], endpoint=FAKE + "/silent")
check("time: tables told nothing waits thirty seconds, not without end", code == 7 and 25 < time.time() - began < 40, (code, err[:300], time.time() - began))
began = time.time()
code, out, err = run(["sql", "select 1", "--timeout", "1s"], endpoint=FAKE + "/stall")
check("time: a reply that begins and then stops is given up: exit 7", code == 7 and (said(err)[-1] or {}).get("kind") == "time" and time.time() - began < 15, (code, err[:300], time.time() - began))

child = subprocess.Popen([B, "sql", "select 1", "--format", "table"], env=env_of(FAKE + "/longline"), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
peak = peak_of(child.pid, child)
out, err = child.communicate()
told = (said(err.decode(errors="replace")) or [None])[-1] or {}
figures["a_line_without_end"] = {"poured_mib": fake_turns.get("longline-mib"), "peak_rss_mib": round(peak / 1024, 1), "exit": child.returncode}
check("bounds: a line of an answer that does not end is refused at 64 MiB (exit 15), and the client has held no more than that of 300 MiB poured",
      child.returncode == 15 and told.get("kind") == "reply" and "longer than 67108864 bytes" in told.get("error", "") and 0 < peak / 1024 < 256, (child.returncode, err[:300], peak))

code, out, err = on_a_terminal(["sql", "selec 1", "--errors", "text", "--endpoint", FAKE + "/words"])
check("words: a reader's words for a failure, on a terminal: what a terminal would act on or hide is shown as escapes", code == 3 and shows_nothing_a_terminal_acts_on(err) and f"SQL error: {ESCAPED} is not a statement" in err, (code, err))
code, out, err = run(["sql", "selec 1"], endpoint=FAKE + "/words")
try:
    told = json.loads(err.strip())
except ValueError:
    told = {}
check("words: and as JSON: one line that says them, and holds none of those characters as itself", code == 3 and shows_nothing_a_terminal_acts_on(err) and told.get("error") == f"SQL error: {ESCAPES} is not a statement", (code, err))
red = f"select body from {L}.logs where body like '%red%' limit 1"
code, out, err = on_a_terminal(["sql", red, "--format", "csv"])
code2, out2, err2 = run(["sql", red, "--format", "csv"])
check("on a terminal: CSV asked for there shows a row's escape codes too, and is the reader's own bytes anywhere else", code == 0 and "\x1b" not in out and "\\u{1b}[31mred" in out and code2 == 0 and b"\x1b[31mred" in out2, (code, out, out2))
code, out, err = on_a_terminal(["tables"])
check("on a terminal: the list of tables, a name a line as anywhere else", code == 0 and f"{L}.logs" in out.split() and out.split() == run(["tables"])[1].decode().split(), (code, out, err))
escaping = "select '\x1b[31mred' as c"
code2, out2, err2 = run(["explain", escaping])
if code2 == 0 and b"\x1b[31mred" in out2:
    code, out, err = on_a_terminal(["explain", escaping])
    check("on a terminal: a plan's own escape codes are shown and not obeyed", code == 0 and "\x1b" not in out and "\\u{1b}[31mred" in out, (code, out, err))
else:
    skipped.append("a plan with an escape code in it, on a terminal: this reader's plan of such a question holds none")
for more in ([], ["--json"]):
    code, out, err = run(["status", *more], endpoint=FAKE + "/gateway")
    text = out.decode()
    ready = next((line for line in text.splitlines() if line.startswith("ready ")), "")
    if more:
        try:
            piece = json.loads(text).get("not_ready", "")
        except ValueError:
            piece = None
        check("status --json at such a page: the object, with as short a piece", code == 16 and shows_nothing_a_terminal_acts_on(text + err) and piece is not None and len(piece) == 161 and piece.startswith("upstream connect error"), (code, text[:400], err[:300]))
    else:
        check("status: what answers 503 in plain text may be a gateway's page: a short piece of it on one line, and nothing of it or of a reader's release that a terminal acts on",
              code == 16 and shows_nothing_a_terminal_acts_on(text + err) and ready.startswith("ready     no: upstream connect error") and ready.endswith("…") and all(len(line) < 300 for line in text.splitlines()) and f"1.0.1{ESCAPED}" in text, (code, text[:600], err[:300]))
before = len(fake_seen)
code, out, err = run(["status"], endpoint=FAKE + "/gateway0")
asked = [seen["path"].split("/", 2)[-1] for seen in fake_seen[before:]]
check("status: and so is the release of a reader of 1.0.0, which is asked for at /metrics once the reader has said it has no path for it",
      code == 16 and shows_nothing_a_terminal_acts_on(out.decode() + err) and f"1.0.1{ESCAPED}" in out.decode() and asked[:3] == ["readyz", "api/v1/version", "metrics"], (code, out[:600], err[:300], asked))
before = len(fake_seen)
code, out, err = run(["sql", "select 1"], endpoint=FAKE + "/moved", SIGLAKE_TOKEN="a-token-of-the-check")
after = fake_seen[before:]
check("a reader that sends the asker elsewhere (307) is not followed: exit 15, and the token goes nowhere else", code == 15 and (said(err)[0] or {}).get("status") == 307 and [seen["case"] for seen in after] == ["moved"] and after[0]["authorization"], (code, err[:300], after))

twenty = f"select trace_id, span_id from {L}.traces order by trace_id, span_id limit 20"
_, plain, _ = run(["sql", twenty, "--format", "csv"])
code, out, err = run(["sql", twenty, "--format", "csv", "-o", "/dev/stdout"])
check("-o /dev/stdout: standard output by its name is written to, and is given the same answer", code == 0 and out == plain and plain.count(b"\n") == 21, (code, out[:200], err[:300]))
code, out, err = run(["sql", twenty, "--format", "csv", "-o", "-"])
check("-o -: standard output", code == 0 and out == plain, (code, out[:200], err[:300]))
code, out, err = run(["sql", twenty, "--format", "csv", "-o", "/dev/null"])
check("-o /dev/null: written to, and still the device it was", code == 0 and out == b"" and stat.S_ISCHR(os.stat("/dev/null").st_mode), (code, err[:300]))
kept = f"{W}/kept.csv"
with open(kept, "w") as older:
    older.write("an older answer")
os.chmod(kept, 0o640)
code, out, err = run(["sql", twenty, "-o", kept])
check("-o a file that was there: the answer in its place, with the mode it had", code == 0 and open(kept, "rb").read() == plain and stat.S_IMODE(os.stat(kept).st_mode) == 0o640, (code, err[:300], oct(os.stat(kept).st_mode)))
fifo = f"{W}/answers.fifo"
if os.path.lexists(fifo):
    os.remove(fifo)
os.mkfifo(fifo)
reading = subprocess.Popen(["cat", fifo], stdout=subprocess.PIPE)
try:
    code, out, err = run(["sql", twenty, "--format", "csv", "-o", fifo], timeout=30)
    got = reading.communicate(timeout=10)[0]
except subprocess.TimeoutExpired:
    code, got = None, None
    reading.kill()
check("-o a FIFO: its reader is given the answer, and it is still a FIFO", code == 0 and got == plain and stat.S_ISFIFO(os.stat(fifo).st_mode), (code, got and got[:100]))
os.remove(fifo)
interrupted = f"{W}/interrupted"
shutil.rmtree(interrupted, ignore_errors=True)
os.makedirs(interrupted)
with open(f"{interrupted}/answer.csv", "w") as older:
    older.write("an older answer")
wait_for(lambda: under_way(OPEN) == 0, 30)
child = subprocess.Popen([B, "sql", slow(20_000_000_000), "-o", f"{interrupted}/answer.csv", "--timeout", "60s"], env=env_of(OPEN), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
asking = wait_for(lambda: under_way(OPEN) >= 1)
parts = [name for name in os.listdir(interrupted) if name != "answer.csv"]
child.send_signal(signal.SIGTERM)
try:
    code = child.wait(timeout=20)
except subprocess.TimeoutExpired:
    child.kill()
    code = None
said_then = child.stderr.read()
left = sorted(os.listdir(interrupted))
check("-o, interrupted (SIGTERM): the part beside the file has a name of 16 digits nobody can tell beforehand, it is taken away, the file is what it was, and the command ends by the signal without a word",
      asking and len(parts) == 1 and re.fullmatch(r"\.answer\.csv\.[0-9a-f]{16}\.part", parts[0]) and code == -signal.SIGTERM and left == ["answer.csv"] and open(f"{interrupted}/answer.csv").read() == "an older answer" and said_then == b"", (asking, parts, code, left, said_then[:200]))
check("-o, interrupted: and the reader is rid of the question", wait_for(lambda: under_way(OPEN) == 0, 45), under_way(OPEN))

code, out, err = run(["sql", "select 1", "--connect-timeout", "300ms"], endpoint="http://192.0.2.1:9", SIGLAKE_TOKEN=asker)
notes = [note for note in said(err) if note and note.get("notice")]
check("a token over plain http to another machine: said once, before it is sent (token_in_the_clear), and the token itself never", code == 12 and len(notes) == 1 and notes[0]["notice"] == "token_in_the_clear" and asker not in err, (code, err[:400].replace(asker, "<token>")))
code, out, err = run(["sql", question], endpoint=TOK, SIGLAKE_TOKEN=asker)
check("and to this machine nothing is said of it", code == 0 and err == "", (code, err[:300].replace(asker, "<token>")))
with open(os.open(f"{W}/token.long", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as long_one:
    long_one.write("a" * (1 << 20))
code, out, err = run(["sql", question, "--token-file", f"{W}/token.long"], endpoint=TOK)
check("a token file longer than a token may be: refused, exit 14", code == 14 and "longer than 65536 bytes" in (said(err)[0] or {}).get("error", ""), (code, err[:300]))
os.remove(f"{W}/token.long")
os.chmod(f"{W}/token.asker", 0o644)
code, out, err = run(["sql", question, "--token-file", f"{W}/token.asker"], endpoint=TOK)
os.chmod(f"{W}/token.asker", 0o600)
check("a token file others may read is taken: who may read it is its keeper's to say", code == 0 and out == f"n\n{want_count}\n".encode(), (code, err[:300]))
moved = f"{W}/moved.toml"
if os.path.exists(moved):
    os.remove(moved)
code0, _, _ = run(["profile", "set", "gw", "--endpoint", FAKE + "/rows2", "--token-stdin"], endpoint=None, stdin=asker.encode() + b"\n", SIGLAKE_CONFIG=moved)
before = len(fake_seen)
for address in (None, f"HTTP://127.0.0.1:{FAKE_PORT}/rows2/", FAKE + "/Rows2"):
    run(["sql", "select 1", "--profile", "gw"] + (["--endpoint", address] if address else []), endpoint=None, SIGLAKE_CONFIG=moved)
seen = fake_seen[before:]
check("a profile's token goes to the profile's address however that is written, and not to the same path in other letters", code0 == 0 and [one["authorization"] for one in seen] == [True, True, False] and [one["case"] for one in seen] == ["rows2", "rows2", "Rows2"], seen)
code, out, err = run(["profile", "set", "gw", "--endpoint", OPEN], endpoint=None, SIGLAKE_CONFIG=moved)
check("profile set with another address and no token for it: the kept token is taken away, and the command says so", code == 0 and "was taken away with that address" in out.decode() and asker not in open(moved).read() and asker not in out.decode() + err, (code, out.decode().replace(asker, "<token>"), err[:300]))
many = f"{W}/many.toml"
for name in (many, f"{W}/.many.toml.lock"):
    if os.path.exists(name):
        os.remove(name)
setting = [subprocess.Popen([B, "profile", "set", f"p{n:02}", "--endpoint", f"http://127.0.0.1:{7000 + n}"], env=env_of(None, SIGLAKE_CONFIG=many), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) for n in range(24)]
codes = [one.wait(timeout=60) for one in setting]
for one in setting:
    one.stderr.close()
code, out, err = run(["profile", "list", "--json"], endpoint=None, SIGLAKE_CONFIG=many)
check("twenty-four commands that each keep a profile, at once: every one is kept", codes == [0] * 24 and code == 0 and len(json.loads(out)["profiles"]) == 24, (codes, out[:300], err[:300]))


def typed_at_a_terminal(args, typed, interrupt=False, **more):
    """The client with one terminal for its standard input and standard error: its exit code, its standard output,
    what the terminal showed, and whether the terminal shows what is typed: before, at the prompt, and after."""
    master, slave = pty.openpty()
    echoes = lambda: bool(termios.tcgetattr(slave)[3] & termios.ECHO)
    before = echoes()
    child = subprocess.Popen([B] + args, stdin=slave, stdout=subprocess.PIPE, stderr=slave, env=env_of(**more))
    shown = b""

    def more_shown(seconds):
        nonlocal shown
        ready, _, _ = select.select([master], [], [], seconds)
        if ready:
            try:
                shown += os.read(master, 65536)
            except OSError:
                return False
        return bool(ready)

    until = time.time() + 10
    while b"Token: " not in shown and time.time() < until and child.poll() is None:
        more_shown(0.2)
    at_prompt = echoes()
    if interrupt:
        child.send_signal(signal.SIGINT)
    else:
        os.write(master, typed + b"\n")
    try:
        code = child.wait(timeout=30)
    except subprocess.TimeoutExpired:
        child.kill()
        child.wait()
        code = None
    while more_shown(0.3):
        pass
    out = child.stdout.read()
    after = echoes()
    os.close(master)
    os.close(slave)
    return code, out, shown, before, at_prompt, after


code, out, shown, before, at_prompt, after = typed_at_a_terminal(["sql", question, "--token-stdin"], asker.encode(), endpoint=TOK)
check("--token-stdin at a terminal: the token is asked for, is not shown as it is typed, and the terminal shows what is typed again afterwards",
      code == 0 and out == f"n\n{want_count}\n".encode() and shown.startswith(b"Token: ") and asker.encode() not in shown and before and not at_prompt and after, (code, out[:100], shown.replace(asker.encode(), b"<token>")[:200], before, at_prompt, after))
code, out, shown, before, at_prompt, after = typed_at_a_terminal(["sql", question, "--token-stdin"], b"", interrupt=True, endpoint=TOK)
check("--token-stdin at a terminal, interrupted at the prompt: the command ends by the signal, and the terminal is put back as it was", code == -signal.SIGINT and before and not at_prompt and after, (code, shown[:100], before, at_prompt, after))

# ---------------------------------------------------------------- the MCP server, by clients that are not its own
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "cli_check_mcp.py")).read())

# ---------------------------------------------------------------- another build of the client, where one is named
# OTHER_CLIENT is its command, with whatever runs it before its path (an emulator, for a build for another
# processor): a few of the checks above again, each against what this machine's own build gave.
OTHER = shlex.split(os.environ.get("OTHER_CLIENT", ""))
if OTHER:
    tag = os.environ.get("OTHER_NAME", "another build")

    def other(args, endpoint=OPEN, stdin=b"", **more):
        done = subprocess.run(OTHER + args, input=stdin, capture_output=True, env=env_of(endpoint, **more), timeout=900)
        return done.returncode, done.stdout, done.stderr.decode(errors="replace")

    check(f"{tag}: --version is this build's", other(["--version"])[:2] == run(["--version"])[:2], other(["--version"]))
    if FULL:
        # The other build is then the client alone: each command's help is the full program's, to the byte.
        same = [name for name in ("sql", "tables", "describe", "explain", "status", "mcp", "profile") if other([name, "--help"])[:2] == run([name, "--help"])[:2] and run([name, "--help"])[0] == 0]
        check(f"{tag}: the help of each command that asks is the full program's, to the byte", len(same) == 7, same)
        check(f"{tag}: and it answers a server's command that it holds none: exit 19", other(["ingest"])[0] == 19 and other(["serve", "--listen", "0.0.0.0:4318"])[0] == 19, other(["ingest"]))
    code, out, err = other(["status", "--json"])
    state = json.loads(out) if code == 0 else {}
    check(f"{tag}: status: ready, asking allowed, and what the reader says after a reply arrives", state.get("ready") is True and state.get("asking", {}).get("allowed") is True and state.get("trailers") is True and state.get("reader", {}).get("version") == reader_version, (code, out, err[:300]))
    q = f"select * from {L}.traces order by trace_id, span_id limit 20000"
    mine = run(["sql", q, "--format", "csv", "--max-rows", "all"])
    code, out, err = other(["sql", q, "--format", "csv", "--max-rows", "all"])
    check(f"{tag}: 20,000 spans as CSV, byte for byte this build's", code == 0 and err == "" and out == mine[1] and len(out) > 1_000_000, (code, len(out), err[:300]))
    native = pyarrow.ipc.open_stream(io.BytesIO(run(["sql", q, "--format", "arrow", "--max-rows", "all"])[1])).read_all()
    code, out, err = other(["sql", q, "--format", "arrow", "--max-rows", "all"])
    check(f"{tag}: the same as an Arrow stream, read by pyarrow: this build's rows", code == 0 and err == "" and pyarrow.ipc.open_stream(io.BytesIO(out)).read_all().equals(native), (code, len(out), err[:300]))
    code, out, err = other(["sql", q, "--max-rows", "all", "--stats", "-o", f"{W}/other.parquet"])
    notes = said(err)
    check(f"{tag}: the same as a Parquet file: this build's rows, and the reader's count after the reply", code == 0 and (notes[0] or {}).get("row_count") == 20000 and pyarrow.parquet.read_table(f"{W}/other.parquet").to_pylist() == native.to_pylist(), (code, err[:300]))
    code, out, err = other(["sql", q, "--format", "table", "--max-rows", "7"])
    check(f"{tag}: a table of seven rows, and the notice that it was cut", code == 0 and out == run(["sql", q, "--format", "table", "--max-rows", "7"])[1] and (said(err)[0] or {}).get("notice") == "truncated", (code, err[:300]))
    code, out, err = other(["sql", "selec 1"])
    check(f"{tag}: a failure's line and exit code are this build's", (code, out, err) == run(["sql", "selec 1"]) and code == 3, (code, err[:300]))
    code, out, err = other(["sql", "select 1", "--format", "csv", "-o", f"{W}/other-short.csv"], endpoint=FAKE + "/short")
    check(f"{tag}: a reply made to end short: exit 13, no file", code == 13 and not os.path.exists(f"{W}/other-short.csv"), (code, err[:300]))
    code, out, err = other(["sql", question], endpoint=TOK, SIGLAKE_TOKEN=asker)
    check(f"{tag}: a token from SIGLAKE_TOKEN", code == 0 and out == f"n\n{want_count}\n".encode(), (code, err[:300]))
    code, out, err = other(["status", "--ca-file", f"{W}/ca.crt"], endpoint=f"https://localhost:{TLS_PORT}")
    check(f"{tag}: https with --ca-file", code == 0 and "ready     yes" in out.decode(), (code, out, err[:300]))
    code, out, err = other(["status"], endpoint=f"https://localhost:{TLS_PORT}")
    check(f"{tag}: https with an authority the system does not know: exit 12", code == 12, (code, err[:300]))
    code, out, err = other(["status"], endpoint=f"https://s3.{region}.amazonaws.com")
    check(f"{tag}: https with the system's own certificates: reached, and not a reader (exit 15)", code == 15, (code, err[:300]))
    code, out, err = other(["profile", "set", "other", "--endpoint", OPEN], endpoint=None, SIGLAKE_CONFIG=f"{W}/other.toml")
    check(f"{tag}: a profiles file is made the owner's alone", code == 0 and stat.S_IMODE(os.stat(f"{W}/other.toml").st_mode) == 0o600, (code, err[:300]))
    lines = "".join(json.dumps(message) + "\n" for message in (rpc(1, "tools/list", modern=True), rpc(2, "tools/call", {"name": "query_sql", "arguments": {"sql": question}}, modern=True), rpc(3, "tools/call", {"name": "query_sql", "arguments": {"sql": "selec 1"}})))
    done = subprocess.run(OTHER + ["mcp"], input=lines.encode(), capture_output=True, env=env_of(OPEN), timeout=300)
    answers = {answer["id"]: answer for answer in map(json.loads, done.stdout.decode().splitlines())}
    check(f"{tag}: the MCP server: four tools, a question answered, a wrong one its own failure with its kind", done.returncode == 0 and [tool["name"] for tool in answers[1]["result"]["tools"]] == TOOLS and answers[2]["result"]["structuredContent"]["rows"] == [[want_count]] and answers[3]["result"]["isError"] is True and json.loads(answers[3]["result"]["content"][0]["text"])["kind"] == "question", (done.returncode, done.stdout[:300], done.stderr[:300]))
    code, out, err = other(["sql", twenty, "--format", "csv", "-o", "/dev/stdout"])
    check(f"{tag}: -o /dev/stdout is given the same answer", code == 0 and out == plain, (code, out[:200], err[:300]))
    with open(kept, "w") as older:
        older.write("an older answer")
    os.chmod(kept, 0o640)
    code, out, err = other(["sql", twenty, "-o", kept])
    check(f"{tag}: -o a file that was there keeps its mode", code == 0 and open(kept, "rb").read() == plain and stat.S_IMODE(os.stat(kept).st_mode) == 0o640, (code, err[:300]))
    code, out, err = other(["tables", "--timeout", "1s"], endpoint=FAKE + "/silent")
    check(f"{tag}: something that says nothing is given up: exit 7", code == 7, (code, err[:300]))
    code, out, err = other(["sql", "selec 1", "--errors", "text"], endpoint=FAKE + "/words")
    check(f"{tag}: a reader's words are shown without what a terminal acts on", code == 3 and shows_nothing_a_terminal_acts_on(err) and ESCAPED in err, (code, err))
    figures["other_client"] = {"name": tag, "command": " ".join(os.path.basename(part) if n == 0 else part for n, part in enumerate(OTHER)), "bytes": os.path.getsize(OTHER[-1]), "file": subprocess.run(["file", "-b", OTHER[-1]], capture_output=True).stdout.decode().strip()[:120]}
else:
    skipped.append("another build of the client: none was named (OTHER_CLIENT)")

# ---------------------------------------------------------------- the reader, measured and not judged
# A question that computes on every processor: how long the reader takes to say it is ready meanwhile,
# and how long after its time a question given two seconds is told so.
heavy = f"select sum(a.duration_ns % 7) as n from {L}.traces a cross join (select 1 as one from {L}.traces limit 60000) b"
began = time.time()
asking = subprocess.Popen([B, "sql", heavy, "--timeout", "120s"], env=env_of(OPEN), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
slowest, probes = 0.0, 0
while asking.poll() is None:
    at = time.time()
    try:
        api("/readyz", timeout=30)
    except OSError:
        pass
    slowest, probes = max(slowest, time.time() - at), probes + 1
    time.sleep(0.1)
alone = time.time() - began
began = time.time()
code, out, err = run(["sql", heavy, "--timeout", "2s"])
figures["reader_under_a_question_on_every_processor"] = {"question": "sum over a cross join of the spans with 60,000 rows", "seconds": round(alone, 1), "exit": asking.returncode, "readyz_probes": probes, "readyz_slowest_s": round(slowest, 2),
                                                        "given_2s_told_after_s": round(time.time() - began, 2), "given_2s_exit": code}
wait_for(lambda: under_way(OPEN) == 0, 60)

# ---------------------------------------------------------------- the line
failed = [one["check"] for one in checks if not one["ok"]]
line = {"label": L, "root": ROOT, "at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "client": client_version, "binary": {"path": B, "bytes": os.path.getsize(B), "static": b"statically linked" in subprocess.run(["file", "-b", B], capture_output=True).stdout}, "reader": reader_version, "machine": os.uname().machine,
        "rows": {"logs": want_count, "spans": spans, "forms_compared": forms_rows}, "finished": True, "checks": len(checks), "passed": len(checks) - len(failed), "failed": failed, "skipped": skipped, "figures": figures}
text = json.dumps(line)
details = "\n".join(json.dumps(one) for one in checks) + "\n"
for token in TOKENS.values():
    if token in text or token in details:
        text, details = text.replace(token, "<token>"), details.replace(token, "<token>")
        line["failed"].append("a token was about to be written to the results")
        text = json.dumps(line).replace(token, "<token>")
with open(f"{W}/checks.jsonl", "w") as out_file:
    out_file.write(details)
print(text, flush=True)
sys.exit(1 if line["failed"] else 0)
