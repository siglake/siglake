#!/usr/bin/env python3
"""What the OTLP endpoints promise (docs/otlp-endpoint.md), sent to servers
that scripts/otlp_contract_check.sh starts.

    otlp_contract_check.py contract <state.json> <label> <server> <one-table server>
    otlp_contract_check.py burst    <state.json> <label> <server>
    otlp_contract_check.py again    <state.json> <label> <server>
    otlp_contract_check.py count    <state.json> <label> <reader> <the one table's reader> <out.jsonl>

contract  every row of the page: what is taken, over HTTP and gRPC, plain and
          compressed, by workspace and by table, and every refusal with its
          status. <server> writes the workspace <label> and has tokens
          (send-<label> for the workspace, other-<label> for another,
          all-<label> for all); <one-table server> writes one table of logs,
          takes 1 MiB a body, 2 MiB decompressed, 1 MiB a gRPC message and
          3,000 rows a request.
burst     requests one after another on one connection, and ends the moment
          the last is acknowledged: the script then kills the server.
again     the server having been started again on its log, twenty of the
          burst's requests and one of long before are sent again, as a
          sender does that had no answer: each is answered as taken before.
count     waits until the readers count in each table what was acknowledged
          for it, the server having been started again on its log. The one
          table is kept without a catalog, and so has a reader of its own.

The requests are made here, field by field, and sent by curl. Each thing
checked is a line "ok" or "WRONG"; the last line appended to <out.jsonl> has
"same" true when all were ok.
"""
import gzip
import json
import os
import struct
import subprocess
import sys
import tempfile
import time

TMP = tempfile.mkdtemp(prefix="otlp-check-")
ITEMS = []
# A server remembers the requests it took and takes the same bytes for one
# table once. This check sends the same bytes many times and means each to
# be taken, so every request it sends bears a name of its own, an
# Idempotency-Key, but where it says which name or none.
NAMED = [f"check-{os.getpid()}-{time.time_ns()}", 0]
TAKEN_BEFORE = "this request was taken before and is not taken again: its rows are in the table once"


def a_name():
    NAMED[1] += 1
    return f"idempotency-key: {NAMED[0]}-{NAMED[1]}"


def varint(n):
    out = bytearray()
    while True:
        byte = n & 0x7F
        n >>= 7
        if n:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def ld(number, payload):
    return varint(number << 3 | 2) + varint(len(payload)) + payload


def fixed64(number, value):
    return varint(number << 3 | 1) + struct.pack("<Q", value)


def number(number_, value):
    return varint(number_ << 3) + varint(value)


def text(value):
    return ld(1, value.encode())  # AnyValue.string_value


def attribute(key, value):
    return ld(1, key.encode()) + ld(2, text(value))


def resource(service):
    return ld(1, attribute("service.name", service))


NOW = time.time_ns()


def logs(rows, service="checkout", words="contract check row", pad=0):
    records = b"".join(
        ld(2, fixed64(1, NOW + i) + number(2, 9) + ld(3, b"INFO") + ld(5, text(f"{words} {i}" + " x" * pad)) + ld(6, attribute("k", f"v{i % 7}")))
        for i in range(rows)
    )
    return ld(1, ld(1, resource(service)) + ld(2, records))


def spans(rows, service="checkout"):
    made = b"".join(
        ld(2, ld(1, struct.pack(">QQ", NOW, i + 1)) + ld(2, struct.pack(">Q", i + 1)) + ld(5, b"GET /cart") + number(6, 2)
           + fixed64(7, NOW + i) + fixed64(8, NOW + i + 1_000_000) + ld(9, attribute("http.route", "/cart")))
        for i in range(rows)
    )
    return ld(1, ld(1, resource(service)) + ld(2, made))


def points(rows, service="checkout"):
    made = b"".join(
        ld(1, ld(7, attribute("host", f"h{i % 5}")) + fixed64(2, NOW) + fixed64(3, NOW + i) + varint(4 << 3 | 1) + struct.pack("<d", float(i)))
        for i in range(rows)
    )
    metric = ld(1, b"contract.check.gauge") + ld(3, b"1") + ld(5, made)
    return ld(1, ld(1, resource(service)) + ld(2, ld(2, metric)))


def json_resource(service):
    return {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]}


def json_logs(rows, service="checkout", words="contract check json row", numbered=True):
    # A word no other row has, and a whole number among each record's attributes.
    number = lambda i: [{"key": "n", "value": {"intValue": str(i)}}] if numbered else []
    records = [{"timeUnixNano": str(NOW + i), "severityNumber": 9, "severityText": "INFO", "body": {"stringValue": f"{words} {i}"},
                "attributes": [{"key": "k", "value": {"stringValue": f"v{i % 7}"}}] + number(i)} for i in range(rows)]
    return json.dumps({"resourceLogs": [{"resource": json_resource(service), "scopeLogs": [{"scope": {"name": "contract"}, "logRecords": records}]}]}).encode()


def json_trace(i):
    # No span sent as protobuf has these ids.
    return struct.pack(">QQ", NOW + 1, i + 1).hex()


def json_spans(rows, service="checkout"):
    made = [{"traceId": json_trace(i), "spanId": struct.pack(">Q", i + 1).hex(), "name": "GET /cart", "kind": 2,
             "startTimeUnixNano": str(NOW + i), "endTimeUnixNano": str(NOW + i + 1_000_000),
             "attributes": [{"key": "sent.as", "value": {"stringValue": "json"}}]} for i in range(rows)]
    return json.dumps({"resourceSpans": [{"resource": json_resource(service), "scopeSpans": [{"spans": made}]}]}).encode()


# A decimal of as many digits as a double has: a mean, say. Read from JSON without care it is stored as the
# double next to it.
JSON_DECIMAL = 213.24929859719438


def json_points(rows, service="checkout"):
    # The first point's value is the decimal where it would be 0, so the values below 100 sum as they did.
    made = [{"attributes": [{"key": "host", "value": {"stringValue": f"h{i % 5}"}}], "startTimeUnixNano": str(NOW), "timeUnixNano": str(NOW + i),
             "asDouble": float(i) if i else JSON_DECIMAL}
            for i in range(rows)]
    metric = {"name": "contract.check.json.gauge", "unit": "1", "gauge": {"dataPoints": made}}
    return json.dumps({"resourceMetrics": [{"resource": json_resource(service), "scopeMetrics": [{"metrics": [metric]}]}]}).encode()


def status_code(body):
    """The code of a refusal's Status as JSON, or what the body was."""
    try:
        return json.loads(body).get("code")
    except (ValueError, AttributeError):
        return body.decode(errors="replace")[:100]


def zstd(body):
    return subprocess.run(["zstd", "-q", "-c"], input=body, stdout=subprocess.PIPE, check=True).stdout


def send(server, path, body, headers=(), http2=False, method="POST", name=True):
    """One request by curl: (status, headers and trailers, body). It bears a
    name of its own, or the header `name`, or with None no name."""
    if method == "POST" and name:
        headers = tuple(headers) + (name if isinstance(name, str) else a_name(),)
    sent, got, head = (os.path.join(TMP, name) for name in ("sent", "got", "head"))
    with open(sent, "wb") as file:
        file.write(body)
    # What an earlier request was answered is not this one's answer: a
    # request that is never answered leaves both as they are here, empty.
    for name in (got, head):
        open(name, "wb").close()
    command = ["curl", "-s", "-o", got, "-D", head, "-w", "%{http_code}", "--max-time", "60", "-X", method,
               "--http2-prior-knowledge" if http2 else "--http1.1"]
    if method == "POST":
        command += ["--data-binary", "@" + sent]
    for header in headers:
        command += ["-H", header]
    done = subprocess.run(command + [f"http://{server}{path}"], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    said = {}
    with open(head, "rb") as file:
        for line in file.read().decode("latin-1").splitlines():
            if ":" in line and not line.startswith("HTTP/"):
                name, value = line.split(":", 1)
                said[name.strip().lower()] = value.strip()
    with open(got, "rb") as file:
        return int(done.stdout.decode() or 0), said, file.read()


def send_many(server, requests, http2=False):
    """Several requests by one curl, one after another on one connection and
    three seconds apart: (status, headers and trailers, body, connections
    opened for it) of each. A request is (path, body, headers)."""
    command, answers = ["curl", "--rate", "20/m"], []
    for at, (path, body, headers) in enumerate(requests):
        sent, got, head = (os.path.join(TMP, f"{name}{at}") for name in ("sent", "got", "head"))
        with open(sent, "wb") as file:
            file.write(body)
        for name in (got, head):
            open(name, "wb").close()
        command += (["--next"] if at else []) + ["-s", "-o", got, "-D", head, "-w", "%{http_code} %{num_connects}\\n", "--max-time", "60", "-X", "POST",
                                                 "--http2-prior-knowledge" if http2 else "--http1.1", "--data-binary", "@" + sent]
        for header in tuple(headers) + (a_name(),):
            command += ["-H", header]
        command.append(f"http://{server}{path}")
        answers.append((got, head))
    done = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    lines = done.stdout.decode().split()
    out = []
    for at, (got, head) in enumerate(answers):
        said = {}
        with open(head, "rb") as file:
            for line in file.read().decode("latin-1").splitlines():
                if ":" in line and not line.startswith("HTTP/"):
                    name, value = line.split(":", 1)
                    said[name.strip().lower()] = value.strip()
        with open(got, "rb") as file:
            status, connects = (int(lines[2 * at]), int(lines[2 * at + 1])) if len(lines) >= 2 * at + 2 else (0, -1)
            out.append((status, said, file.read(), connects))
    return out


def malformed_logs(rows):
    """Log records right in their framing and wrong inside: a body that is no
    text, and a trace id of three bytes."""
    records = b"".join(ld(2, fixed64(1, NOW + i) + number(2, 9) + ld(5, ld(1, b"\xff\xfe told " + str(i).encode())) + ld(9, b"\x01\x02\x03")) for i in range(rows))
    return ld(1, ld(1, resource("checkout")) + ld(2, records))


def http(server, kind, body, *headers, **more):
    return send(server, f"/v1/{kind}", body, ("content-type: application/x-protobuf",) + headers, **more)


GRPC = {
    "logs": "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
    "traces": "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
    "metrics": "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
}


def grpc(server, kind, message, *headers, compressed=False, name=True):
    """One unary call: the gRPC status of its trailers, or of its headers."""
    frame = bytes([1 if compressed else 0]) + struct.pack(">I", len(message)) + message
    status, said, _ = send(server, GRPC[kind], frame, ("content-type: application/grpc", "te: trailers") + headers, http2=True, name=name)
    return int(said["grpc-status"]) if "grpc-status" in said else f"http {status}, no grpc-status"


def plain_at_grpc(server, message, *headers, http2=True):
    """A whole request at a gRPC address whose content type says plain text:
    its status, the reply's content type, the gRPC status, and what the reply
    says is wanted of a token."""
    frame = bytes([0]) + struct.pack(">I", len(message)) + message
    status, said, _ = send(server, GRPC["logs"], frame, ("content-type: text/plain",) + headers, http2=http2)
    return status, said.get("content-type"), said.get("grpc-status"), said.get("www-authenticate")


def item(what, want, got):
    ok = want == got
    ITEMS.append({"what": what, "want": want, "got": got, "ok": ok})
    print(("ok    " if ok else "WRONG ") + what + ("" if ok else f": wanted {want}, got {got}"), flush=True)
    return ok


def state_of(path):
    try:
        with open(path) as file:
            return json.load(file)
    except FileNotFoundError:
        return {"taken": {}, "items": []}


def keep(path, state):
    state["items"] += ITEMS
    with open(path, "w") as file:
        json.dump(state, file)


def contract(state_path, label, server, one):
    state = state_of(state_path)
    taken = state["taken"]
    bearer, other, every = (f"authorization: Bearer {name}-{label}" for name in ("send", "other", "all"))
    workspace = f"siglake-workspace: {label}"

    def took(table, rows):
        taken[table] = taken.get(table, 0) + rows

    print("1. taken, over HTTP")
    status, said, body = http(server, "logs", logs(100), workspace, bearer)
    if item("log records by the workspace's header are taken: 200, an empty protobuf body", (200, "application/x-protobuf", b"".hex()), (status, said.get("content-type"), body.hex())):
        took("logs", 100)
    if item("a gzip body is taken", 200, http(server, "logs", gzip.compress(logs(100)), workspace, bearer, "content-encoding: gzip")[0]):
        took("logs", 100)
    if item("a zstd body is taken", 200, http(server, "logs", zstd(logs(100)), workspace, bearer, "content-encoding: zstd")[0]):
        took("logs", 100)
    if item("spans go to the workspace's table of traces", 200, http(server, "traces", spans(50), workspace, bearer)[0]):
        took("traces", 50)
    if item("data points go to the workspace's table of metrics", 200, http(server, "metrics", points(40), workspace, bearer)[0]):
        took("metrics", 40)
    if item("log records by a table's header are taken", 200, http(server, "logs", logs(30), f"siglake-table: {label}.audit", bearer)[0]):
        took("audit", 30)
    if item("a table named beside a workspace is where the rows go", 200, http(server, "logs", logs(7), f"siglake-table: {label}.audit", workspace, bearer)[0]):
        took("audit", 7)
    item("a request with no records is answered 200", 200, http(server, "logs", b"", workspace, bearer)[0])
    if item("OTLP/HTTP over HTTP/2 is taken", 200, http(server, "logs", logs(11), workspace, bearer, http2=True)[0]):
        took("logs", 11)

    print("1b. taken, as JSON")
    as_json = "content-type: application/json"
    status, said, body = send(server, "/v1/logs", json_logs(25), (as_json, workspace, bearer))
    if item("log records as JSON are taken: 200, and {} as JSON", (200, "application/json", "{}"), (status, said.get("content-type"), body.decode(errors="replace"))):
        took("logs", 25)
    if item("a gzip body of JSON is taken", 200, send(server, "/v1/logs", gzip.compress(json_logs(25)), (as_json + "; charset=utf-8", "content-encoding: gzip", workspace, bearer))[0]):
        took("logs", 25)
    if item("spans as JSON go to the workspace's table of traces", 200, send(server, "/v1/traces", json_spans(15), (as_json, workspace, bearer))[0]):
        took("traces", 15)
        state["json_trace"] = json_trace(0)
    if item("data points as JSON go to the workspace's table of metrics", 200, send(server, "/v1/metrics", json_points(12), (as_json, workspace, bearer))[0]):
        took("metrics", 12)
    item("an empty request as JSON is answered 200", 200, send(server, "/v1/logs", b"{}", (as_json, workspace, bearer))[0])

    print("2. taken, over gRPC")
    if item("log records over gRPC: status 0", 0, grpc(server, "logs", logs(60), workspace, bearer)):
        took("logs", 60)
    if item("a gzip message over gRPC: status 0", 0, grpc(server, "logs", gzip.compress(logs(60)), workspace, bearer, "grpc-encoding: gzip", compressed=True)):
        took("logs", 60)
    if item("spans over gRPC: status 0", 0, grpc(server, "traces", spans(20), workspace, bearer)):
        took("traces", 20)
    if item("data points over gRPC: status 0", 0, grpc(server, "metrics", points(10), workspace, bearer)):
        took("metrics", 10)

    print("3. not taken, over HTTP")
    item("a body that is neither protobuf nor JSON: 415", 415, send(server, "/v1/logs", b"hello", ("content-type: text/plain", workspace, bearer))[0])
    # curl leaves a header out where it is given with nothing after its colon.
    item("protobuf with no content type: 415", 415, send(server, "/v1/logs", logs(1), ("content-type:", workspace, bearer))[0])
    status, said, body = send(server, "/v1/logs", b'{"resourceLogs": [{"scopeLogs": [{"logRecords": [{"timeUnixNano": "soon"}]}]}]}', (as_json, workspace, bearer))
    item("JSON that is no export request: 400, with a Status as JSON that names the field", (400, "application/json", 3, True),
         (status, said.get("content-type"), status_code(body), b"time_unix_nano" in body))
    status, said, body = send(server, "/v1/logs", json_logs(1), (as_json, f"siglake-workspace: nowhere_{label}", every))
    item("JSON for a workspace that is not there: 404, with a Status as JSON", (404, "application/json", 5), (status, said.get("content-type"), status_code(body)))
    status, said, body = send(server, "/v1/logs", json_logs(1), (as_json, workspace))
    item("JSON with no token: 401, what is wanted, and a Status as JSON", (401, "Bearer", 16), (status, said.get("www-authenticate"), status_code(body)))
    item("an encoding that is not gzip or zstd: 415", 415, http(server, "logs", logs(1), workspace, bearer, "content-encoding: br")[0])
    item("a body that is no export request: 400", 400, http(server, "logs", b"\xff" * 64, workspace, bearer)[0])
    item("a body that does not decompress: 400", 400, http(server, "logs", b"not gzip at all", workspace, bearer, "content-encoding: gzip")[0])
    item("plain JSON marked as gzip: 400", 400, send(server, "/v1/logs", json_logs(1), (as_json, workspace, bearer, "content-encoding: gzip"))[0])
    item("a workspace's name that is not a name: 400", 400, http(server, "logs", logs(1), "siglake-workspace: Not-A-Name", every)[0])
    item("a table's name that is not a name: 400", 400, http(server, "logs", logs(1), "siglake-table: a.b.c", every)[0])
    item("spans for a table of log records: 400", 400, http(server, "traces", spans(1), f"siglake-table: {label}.audit", bearer)[0])
    item("a workspace that is not there: 404", 404, http(server, "logs", logs(1), f"siglake-workspace: nowhere_{label}", every)[0])
    status, said, _ = http(server, "logs", logs(1), workspace)
    item("no token: 401, and what is wanted", (401, "Bearer"), (status, said.get("www-authenticate")))
    item("a token the file does not name: 401", 401, http(server, "logs", logs(1), workspace, f"authorization: Bearer nobody-{label}")[0])
    item("a token for another workspace: 403", 403, http(server, "logs", logs(1), workspace, other)[0])
    item("GET of an OTLP path: 404", 404, send(server, "/v1/logs", b"", (), method="GET")[0])
    item("POST to another path: 404", 404, send(server, "/v1/nothing", logs(1), ("content-type: application/x-protobuf", bearer))[0])

    print("4. not taken, over gRPC")
    item("a message that is no export request: INVALID_ARGUMENT", 3, grpc(server, "logs", b"\xff" * 64, workspace, bearer))
    item("a workspace that is not there: NOT_FOUND", 5, grpc(server, "logs", logs(1), f"siglake-workspace: nowhere_{label}", every))
    item("no token: UNAUTHENTICATED", 16, grpc(server, "logs", logs(1), workspace))
    item("a token for another workspace: PERMISSION_DENIED", 7, grpc(server, "logs", logs(1), workspace, other))
    item("a compressed message in an encoding that is not gzip or zstd: UNIMPLEMENTED", 12, grpc(server, "logs", logs(1), workspace, bearer, "grpc-encoding: br", compressed=True))
    # What a web page can have a browser send unasked says it is plain text.
    item("a request that says it is plain text, with its token: 415 in plain words and no gRPC status, over HTTP/2 and HTTP/1.1",
         [(415, "text/plain", None, None)] * 2, [plain_at_grpc(server, logs(1), workspace, bearer, http2=http2) for http2 in (True, False)])
    item("the same with no token: 415 still, and nothing asked of a token",
         [(415, "text/plain", None, None)] * 2, [plain_at_grpc(server, logs(1), workspace, http2=http2) for http2 in (True, False)])

    print("5. the other paths, with no token")
    item("GET /healthz: 200", 200, send(server, "/healthz", b"", (), method="GET")[0])
    item("GET /readyz: 200", 200, send(server, "/readyz", b"", (), method="GET")[0])
    status, _, body = send(server, "/metrics", b"", (), method="GET")
    lines = body.decode().splitlines()
    # The server has tokens: what names a workspace or a table is for the one that may ask of every workspace.
    names = [line for line in lines if not line.startswith("#") and ("workspace=" in line or "table=" in line)]
    left_out = [line for line in lines if line.startswith("#") and "left out" in line]
    item("GET /metrics: 200, with the server's own sums, nothing that names a workspace or a table, and one line that says so",
         (200, 0, 1, True), (status, len(names), len(left_out), any(line.startswith("siglake_records_in ") for line in lines)))
    item("GET /metrics says which release the server is", True, any(line.startswith("siglake_build_info{version=") for line in lines))
    status, _, body = send(server, "/metrics", b"", (every,), method="GET")
    lines = body.decode().splitlines()
    counted = {line.split()[0]: int(float(line.split()[1])) for line in lines if line.startswith("siglake_table_records_in{")}
    item("GET /metrics with the token for every workspace: 200, with what each table has taken", (200, taken),
         (status, {table: counted.get(f'siglake_table_records_in{{workspace="{label}",table="{table}"}}') for table in taken}))
    status, _, body = send(server, "/stats", b"", (), method="GET")
    item("GET /stats: 200, JSON", (200, True), (status, isinstance(json.loads(body or b"null"), dict)))

    print("6. a server of one table, and what a request may be")
    if item("log records that name no table go to the server's own", 200, http(one, "logs", logs(20))[0]):
        took("one", 20)
    item("a request that names a table: 404", 404, http(one, "logs", logs(1), "siglake-table: other")[0])
    item("a request that names a workspace: 404", 404, http(one, "logs", logs(1), "siglake-workspace: other")[0])
    item("the endpoint of another kind: 404", 404, http(one, "traces", spans(1))[0])
    # About 1.6 MiB of rows whose text repeats, so that it gzips to a few thousandths of that.
    large = logs(2400, pad=300)
    item("the large request is between 1 and 2 MiB, and gzips to under 1 MiB", (True, True), (1 << 20 < len(large) < 2 << 20, len(gzip.compress(large)) < 1 << 20))
    item("a body over the most as it arrives: 413", 413, http(one, "logs", large)[0])
    item("a gzip body cut short, whose full body fits the decompressed limit: 400", 400, http(one, "logs", gzip.compress(large)[:-1], "content-encoding: gzip")[0])
    if item("the same body compressed, under the most both ways, is taken", 200, http(one, "logs", gzip.compress(large), "content-encoding: gzip")[0]):
        took("one", 2400)
    larger = logs(4000, pad=300)
    item("a body over the most once decompressed: 413", (True, 413), (len(larger) > 2 << 20, http(one, "logs", gzip.compress(larger), "content-encoding: gzip")[0]))
    item("a gRPC message over the most: RESOURCE_EXHAUSTED", 8, grpc(one, "logs", large))
    item("the same message as plain text: 415 in plain words, whatever its length", (415, "text/plain", None, None), plain_at_grpc(one, large))
    # Rows are held to a number as bytes are: one more than a request may hold, in a body a fifth of what one may be.
    many = logs(3001)
    item("a request of more rows than one may hold, well under the most in bytes: 413", (True, 413), (len(many) < 1 << 18, http(one, "logs", many)[0]))
    item("and over gRPC: RESOURCE_EXHAUSTED", 8, grpc(one, "logs", many))
    if item("as many rows as one may hold are taken", 200, http(one, "logs", logs(3000))[0]):
        took("one", 3000)

    print("7. what was mended inside records, told to their sender")
    # A request is answered before it is decoded, so its sender is told with
    # the answer to its next request on the connection for the table.
    message = ("every row was taken; in 1 earlier request on this connection for this table something malformed inside records was mended: "
               "3 texts that were not UTF-8 (their bad bytes replaced), 3 trace or span ids of the wrong length (kept as no value)")
    partial = ld(1, ld(2, message.encode()))  # Export*ServiceResponse.partial_success.error_message, and nothing rejected
    protobuf, as_json = ("content-type: application/x-protobuf", workspace, bearer), ("content-type: application/json", workspace, bearer)
    first, second, third = send_many(server, [("/v1/logs", malformed_logs(3), protobuf), ("/v1/logs", logs(2), protobuf), ("/v1/logs", logs(2), protobuf)])
    item("three requests went one after another over one connection", [1, 0, 0], [first[3], second[3], third[3]])
    item("records with something malformed inside are taken, and their own answer says nothing", (200, b"".hex()), (first[0], first[2].hex()))
    item("the next request on the connection is told: taken, with a partial success that rejects nothing and says what was mended",
         (200, "application/x-protobuf", partial.hex()), (second[0], second[1].get("content-type"), second[2].hex()))
    item("and the one after it is told nothing: once is enough", (200, b"".hex()), (third[0], third[2].hex()))
    took("logs", 7)
    first, second = send_many(server, [("/v1/logs", malformed_logs(3), protobuf), ("/v1/logs", json_logs(2, words="told row", numbered=False), as_json)])
    try:
        said = json.loads(second[2])
    except ValueError:
        said = second[2].decode(errors="replace")[:200]
    item("a sender of JSON is told in JSON", (200, {"partialSuccess": {"errorMessage": message}}), (second[0], said))
    took("logs", 5)
    call = lambda body: (GRPC["logs"], bytes([0]) + struct.pack(">I", len(body)) + body, ("content-type: application/grpc", "te: trailers", workspace, bearer))
    first, second, third = send_many(server, [call(malformed_logs(3)), call(logs(2)), call(logs(2))], http2=True)
    framed = lambda message_: (bytes([0]) + struct.pack(">I", len(message_)) + message_).hex()
    item("over gRPC the same: OK with an empty response, OK with the partial success in the response, OK with an empty one",
         [("0", framed(b"")), ("0", framed(partial)), ("0", framed(b""))], [(one_[1].get("grpc-status"), one_[2].hex()) for one_ in (first, second, third)])
    took("logs", 7)
    counted = send(server, "/metrics", b"", method="GET")[2].decode()
    item("the server counts the three answers that told a sender", ["siglake_partial_success 3"], [line for line in counted.splitlines() if line.startswith("siglake_partial_success ")])

    print("8. a request sent again is taken once")
    # A server remembers what it took: a request by its bytes once they are
    # decompressed, its table, and the name its sender gave it if it gave
    # one. Every request above bore a name of its own. These bear none, or
    # the names said here.
    before = ld(1, ld(2, TAKEN_BEFORE.encode()))  # a partial success that rejects nothing, with the message
    remembered = lambda: sum(int(line.split()[1]) for line in send(server, "/metrics", b"", method="GET")[2].decode().splitlines() if line.startswith("siglake_requests_remembered "))
    remembered_before = remembered()
    twice = logs(4, words="sent twice")
    first = http(server, "logs", twice, workspace, bearer, name=None)
    if item("a request that bears no name is taken", (200, b"".hex()), (first[0], first[2].hex())):
        took("logs", 4)
    second = http(server, "logs", twice, workspace, bearer, name=None)
    item("the same bytes for the same table again: 200, with a partial success that rejects nothing and says it was taken before", (200, before.hex()), (second[0], second[2].hex()))
    third = http(server, "logs", gzip.compress(twice), workspace, bearer, "content-encoding: gzip", name=None)
    item("and again compressed, which they were not the first time: the same request", (200, before.hex()), (third[0], third[2].hex()))
    frame = bytes([0]) + struct.pack(">I", len(twice)) + twice
    _, said, body = send(server, GRPC["logs"], frame, ("content-type: application/grpc", "te: trailers", workspace, bearer), http2=True, name=None)
    item("and over gRPC: OK, with the partial success in the response", ("0", framed(before)), (said.get("grpc-status"), body.hex()))
    other = http(server, "logs", twice, f"siglake-table: {label}.audit", bearer, name=None)
    if item("the same bytes for another table are another request", (200, b"".hex()), (other[0], other[2].hex())):
        took("audit", 4)
    named = [http(server, "logs", twice, workspace, bearer, name=f"idempotency-key: {label}-{name}") for name in ("a", "b", "a")]
    if item("under names of its sender's the same bytes are taken once a name: taken, taken, and the first name's second told",
            [(200, b"".hex()), (200, b"".hex()), (200, before.hex())], [(got[0], got[2].hex()) for got in named]):
        took("logs", 8)
    twice_json = json_logs(3, words="sent twice in the other writing", numbered=False)
    answers = [send(server, "/v1/logs", twice_json, ("content-type: application/json", workspace, bearer), name=None) for _ in range(2)]
    try:
        said = [json.loads(got[2]) for got in answers]
    except ValueError:
        said = [got[2].decode(errors="replace")[:200] for got in answers]
    if item("a request sent twice as JSON is told in JSON", [(200, {}), (200, {"partialSuccess": {"errorMessage": TAKEN_BEFORE}})], [(got[0], told) for got, told in zip(answers, said)]):
        took("logs", 3)
    counted = send(server, "/metrics", b"", method="GET")[2].decode()
    item("the server counts the five it did not take again, and their rows, and remembers five more requests than before: those it took",
         ["siglake_sent_twice 5", "siglake_sent_twice_rows 19", 5],
         [line for line in counted.splitlines() if line.startswith(("siglake_sent_twice ", "siglake_sent_twice_rows "))] + [remembered() - remembered_before])
    state["contract_now"] = NOW
    keep(state_path, state)


def burst(state_path, label, server):
    """Requests on one connection until the last is acknowledged: nothing is
    waited for afterwards, so that most of them are in the log alone."""
    import http.client
    state = state_of(state_path)
    connection = http.client.HTTPConnection(*server.split(":"), timeout=30)
    headers = {"content-type": "application/x-protobuf", "siglake-workspace": label, "authorization": f"Bearer send-{label}"}
    as_json = {**headers, "content-type": "application/json"}
    acknowledged = 0
    for n in range(200):
        # Every other request as JSON, which the log keeps in another
        # writing than it arrived in: both are to be read back from it.
        # Without the word and the number the earlier JSON is found by.
        # The same bytes each time, and each under a name of its own, by
        # which twenty of them are sent again after the kill ([again]).
        name = {"idempotency-key": f"{label}-burst-{n}"}
        if n % 2:
            connection.request("POST", "/v1/logs", json_logs(500, words="after the kill in the other writing", numbered=False), {**as_json, **name})
        else:
            connection.request("POST", "/v1/logs", logs(500, words="after the kill"), {**headers, **name})
        reply = connection.getresponse()
        reply.read()
        if reply.status != 200:
            break
        acknowledged += 500
    item("two hundred requests acknowledged one after another, then the server is killed", 100_000, acknowledged)
    state["taken"]["logs"] = state["taken"].get("logs", 0) + acknowledged
    state["burst_ended"] = time.time()
    state["burst_now"] = NOW
    keep(state_path, state)


def again(state_path, label, server):
    """Once the server that was killed is started again: requests it had
    acknowledged are sent again, as a sender does that had no answer. They
    are known, the burst's from the log the server read back and the one of
    long before from the keys it kept beside the log when it committed it,
    and are answered as taken before. Were any taken twice, the tables
    would hold more than was acknowledged, which [count] looks at next."""
    global NOW
    state = state_of(state_path)
    before = ld(1, ld(2, TAKEN_BEFORE.encode()))
    workspace, bearer = f"siglake-workspace: {label}", f"authorization: Bearer send-{label}"
    # The requests as they were made then: their times are their makers'.
    NOW = state["burst_now"]
    answers = []
    for n in list(range(10)) + list(range(190, 200)):
        name = f"idempotency-key: {label}-burst-{n}"
        if n % 2:
            status, _, body = send(server, "/v1/logs", json_logs(500, words="after the kill in the other writing", numbered=False), ("content-type: application/json", workspace, bearer), name=name)
            try:
                said = json.loads(body).get("partialSuccess", {}).get("errorMessage")
            except ValueError:
                said = body[:120].decode(errors="replace")
        else:
            status, _, body = http(server, "logs", logs(500, words="after the kill"), workspace, bearer, name=name)
            said = TAKEN_BEFORE if body == before else body[:120].hex()
        answers.append([status, said])
    item("the server killed and started again, twenty of the requests it had acknowledged are sent again under their names: each is answered as taken before",
         [[200, TAKEN_BEFORE]] * 20, answers)
    NOW = state["contract_now"]
    status, _, body = http(server, "logs", logs(4, words="sent twice"), workspace, bearer, name=None)
    item("and so is one with no name that it had committed before it was killed: known by its bytes", (200, before.hex()), (status, body.hex()))
    counted = send(server, "/metrics", b"", method="GET")[2].decode()
    item("the server that started counts them: 21 not taken again, 10,004 rows",
         ["siglake_sent_twice 21", "siglake_sent_twice_rows 10004"], [line for line in counted.splitlines() if line.startswith(("siglake_sent_twice ", "siglake_sent_twice_rows "))])
    keep(state_path, state)


def count(state_path, label, reader, one_reader, out_path):
    state = state_of(state_path)
    taken = state["taken"]
    names = {"logs": f"{label}.logs", "traces": f"{label}.traces", "metrics": f"{label}.metrics", "audit": f"{label}.audit", "one": "one"}

    def counts(of, tables):
        sql = " UNION ALL ".join(f"SELECT '{table}' AS t, count(*) AS n FROM {names[table]}" for table in tables)
        done = subprocess.run(["curl", "-s", "--max-time", "60", "-X", "POST", "-H", "content-type: application/json",
                               "--data", json.dumps({"query": sql}), f"http://{of}/api/v1/sql"], stdout=subprocess.PIPE)
        try:
            return {row["t"]: row["n"] for row in json.loads(done.stdout)["rows"]}
        except (ValueError, KeyError):
            return {"error " + of: done.stdout.decode(errors="replace")[:300]}

    counted, since = {}, time.time()
    while time.time() - since < 180:
        counted = {**counts(reader, sorted(table for table in taken if table != "one")), **counts(one_reader, ["one"])}
        if counted == taken:
            break
        time.sleep(1)
    item("every table holds what was acknowledged for it, the server having been killed and started again", taken, counted)
    said = subprocess.run(["curl", "-s", "--max-time", "60", "-X", "POST", "-H", "content-type: application/json", "--data",
                           json.dumps({"query": f"SELECT count(*) AS n FROM {label}.logs WHERE word_terms(body, 'kill')"}), f"http://{reader}/api/v1/sql"], stdout=subprocess.PIPE)
    try:
        after = json.loads(said.stdout)["rows"][0]["n"]
    except (ValueError, KeyError, IndexError):
        after = said.stdout.decode(errors="replace")[:300]
    item("the rows acknowledged just before the kill are found by a word of theirs", 100_000, after)

    def first(sql):
        said = subprocess.run(["curl", "-s", "--max-time", "60", "-X", "POST", "-H", "content-type: application/json", "--data", json.dumps({"query": sql}),
                               f"http://{reader}/api/v1/sql"], stdout=subprocess.PIPE)
        try:
            return json.loads(said.stdout)["rows"][0].get("n")
        except (ValueError, KeyError, IndexError):
            return said.stdout.decode(errors="replace")[:300]

    # What was sent as JSON, by its values.
    item("the records sent as JSON are found by a word of theirs", 50, first(f"SELECT count(*) AS n FROM {label}.logs WHERE word_terms(body, 'json')"))
    item("a whole number among their attributes is a whole number", 2 * sum(range(25)),
         first(f"SELECT sum(log_attributes_int['n']) AS n FROM {label}.logs WHERE word_terms(body, 'json')"))
    item("the spans sent as JSON hold their times and attributes", 15,
         first(f"SELECT count(*) AS n FROM {label}.traces WHERE duration_ns = 1000000 AND span_attributes['sent.as'] = 'json'"))
    item("a span sent as JSON is found by its trace's id", 1, first(f"SELECT count(*) AS n FROM {label}.traces WHERE trace_id = X'{state.get('json_trace', '00')}'"))
    item("the data points sent as JSON hold their values", sum(range(12)),
         first(f"SELECT sum(value_double) AS n FROM {label}.metrics WHERE metric_name = 'contract.check.json.gauge' AND value_double < 100"))
    item("a decimal sent as JSON is the number its digits say, to the last", JSON_DECIMAL,
         first(f"SELECT max(value_double) AS n FROM {label}.metrics WHERE metric_name = 'contract.check.json.gauge'"))
    keep(state_path, state)
    items = state["items"]
    line = {
        "label": label, "items": len(items), "ok": sum(1 for one in items if one["ok"]),
        "wrong": [one for one in items if not one["ok"]], "taken": taken, "counted": counted,
        "seconds_until_counted_after_the_kill": round(time.time() - state.get("burst_ended", time.time()), 1),
        "same": bool(items) and all(one["ok"] for one in items),
    }
    with open(out_path, "a") as file:
        file.write(json.dumps(line) + "\n")
    print(json.dumps(line))


if __name__ == "__main__":
    {"contract": contract, "burst": burst, "again": again, "count": count}[sys.argv[1]](*sys.argv[2:])
