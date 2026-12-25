"""What is stored, value by value, beside what was sent: is every column of every row what the request says?

    python3 values.py PROGRAMS OUT [--minutes 4] [--seed 1] [--again FILE]

A request is drawn as what it is to say: several resources, some with a service's name and some without one beside them, scopes, and rows
with values of every type, whole numbers past what a double holds among them. Its bytes are written here, as protobuf or as JSON, from the
protocol's own definitions (`forms.py`), and what each row has to have is worked out here from the same words and from what the documents
promise, so that nothing the server or the reader does is believed. The rows are asked for once they are committed and once more when their
files were merged. A fault names the column and the way the request was sent.
"""
import argparse
import base64
import calendar
import gzip
import json
import multiprocessing
import os
import random
import re
import time

import base
import requests_grown as r

EDGES = [0, 1, -1, 127, 128, 255, 1 << 31, (1 << 53) - 1, 1 << 53, (1 << 53) + 1, -(1 << 53) - 1, 9007199254740993, 1234567890123456789, (1 << 63) - 1, -(1 << 63), -(1 << 63) + 1]
DOUBLES = [0.0, 1.0, -1.0, 0.1, 1 / 3, 2.5, 1e-300, 1.7976931348623157e308, 5e-324, 123456789.125, -2.2250738585072014e-308, 1e15, 1e16, 1e22, 9007199254740993.0]
TEXTS = ["", "x", "error", "a b", "0", "null", "tab\there", 'a "quoted" word', "back\\slash", "line\nbreak", "caf\u00e9", "\u6f22\u5b57", "\U0001f600 face", "\u00a0", "k=v; k2=v2", "/api/v1/users?id=7&x=%20", "a" * 300]
KEYS = ["http.method", "http.response.status_code", "user.id", "a", "b", "key with blanks", "\u00fc", "x.y.z", "n", "retry", "cache.hit", "shard", "team", "zone", "peer"]


class Drawing:
    def __init__(self, rng):
        self.rng, self.at = rng, r.BASE_NS

    def text(self):
        return self.rng.choice(TEXTS) if self.rng.random() < 0.5 else "".join(self.rng.choice("abcdefghij klmnop0123456789.-_") for _ in range(self.rng.randrange(1, 40)))

    def whole(self):
        return self.rng.choice(EDGES) if self.rng.random() < 0.6 else self.rng.randrange(-(1 << 63), 1 << 63) >> self.rng.randrange(0, 62)

    def count(self, bits=63):
        return min(abs(self.whole()), (1 << bits) - 1)

    def double(self):
        return self.rng.choice(DOUBLES) if self.rng.random() < 0.6 else self.rng.uniform(-1e6, 1e6)

    def id(self, n):
        return bytes(self.rng.randrange(256) for _ in range(n - 1)) + b"\x01"

    def any(self, depth=0):
        kind = self.rng.choice(("string_value", "string_value", "int_value", "int_value", "double_value", "bool_value", "bytes_value", *(("array_value", "kvlist_value") if depth < 2 else ())))
        n = self.rng.randrange(0, 4)
        return {kind: {
            "string_value": self.text, "int_value": self.whole, "double_value": self.double, "bool_value": lambda: self.rng.random() < 0.5, "bytes_value": lambda: self.id(self.rng.randrange(1, 9)),
            "array_value": lambda: {"values": [self.any(depth + 1) for _ in range(n)]}, "kvlist_value": lambda: {"values": self.attributes(n, depth + 1)},
        }[kind]()}

    def attributes(self, most, depth=0):
        return [{"key": key, "value": self.any(depth)} for key in self.rng.sample(KEYS, self.rng.randrange(0, most + 1))]

    def some(self, of):
        """What a sender leaves out at times: a field that is not said is as good as one that says nothing."""
        return {k: v() for k, v in of.items() if self.rng.random() < 0.75}

    def time(self):
        self.at += self.rng.randrange(1, 5_000_000)
        return self.at

    def event(self):
        return {"time_unix_nano": self.time(), **self.some({"name": self.text, "attributes": lambda: self.attributes(3), "dropped_attributes_count": lambda: self.rng.randrange(1, 9)})}

    def link(self):
        return {"trace_id": self.id(16), "span_id": self.id(8), **self.some({"trace_state": self.text, "attributes": lambda: self.attributes(3), "dropped_attributes_count": lambda: self.rng.randrange(1, 9), "flags": lambda: self.rng.randrange(1, 1 << 9)})}

    def exemplar(self):
        return {"time_unix_nano": self.time(), **self.rng.choice(({"as_int": self.whole()}, {"as_double": self.double()})), **self.some({"span_id": lambda: self.id(8), "trace_id": lambda: self.id(16), "filtered_attributes": lambda: self.attributes(2)})}

    def logs(self):
        return {"time_unix_nano": self.time(), **self.some({
            "observed_time_unix_nano": self.time, "severity_number": lambda: self.rng.randrange(1, 25), "severity_text": self.text, "body": self.any, "attributes": lambda: self.attributes(8),
            "dropped_attributes_count": lambda: self.rng.randrange(1, 99), "flags": lambda: self.rng.randrange(1, 1 << 9), "trace_id": lambda: self.id(16), "span_id": lambda: self.id(8), "event_name": self.text})}

    def traces(self):
        start = self.time()
        return {"start_time_unix_nano": start, "end_time_unix_nano": start + self.rng.choice((0, 1, 999, 5_000_000_000, self.rng.randrange(1 << 40))), **self.some({
            "trace_id": lambda: self.id(16), "span_id": lambda: self.id(8), "parent_span_id": lambda: self.id(8), "trace_state": self.text, "flags": lambda: self.rng.randrange(1, 1 << 9), "name": self.text,
            "kind": lambda: self.rng.randrange(1, 6), "attributes": lambda: self.attributes(8), "dropped_attributes_count": lambda: self.rng.randrange(1, 99), "events": lambda: [self.event() for _ in range(self.rng.randrange(4))],
            "dropped_events_count": lambda: self.rng.randrange(1, 99), "links": lambda: [self.link() for _ in range(self.rng.randrange(3))], "dropped_links_count": lambda: self.rng.randrange(1, 99),
            "status": lambda: self.some({"message": self.text, "code": lambda: self.rng.randrange(1, 3)})})}

    def point(self, kind):
        at = {"time_unix_nano": self.time(), **self.some({"start_time_unix_nano": lambda: self.at - 1000, "attributes": lambda: self.attributes(6), "flags": lambda: 1})}
        examples = {"exemplars": lambda: [self.exemplar() for _ in range(self.rng.randrange(3))]}
        spread = {"count": self.count(), **self.some({"sum": self.double})}
        ends = self.some({"min": self.double, "max": self.double})
        if kind in ("gauge", "sum"):
            return {**at, **self.rng.choice(({"as_int": self.whole()}, {"as_double": self.double()})), **self.some(examples)}
        if kind == "histogram":
            bounds = sorted({round(self.rng.uniform(0, 1000), 3) for _ in range(self.rng.randrange(6))})
            return {**at, **spread, **ends, "bucket_counts": [self.count(40) for _ in range(len(bounds) + 1)], "explicit_bounds": bounds, **self.some(examples)}
        if kind == "exponential_histogram":
            side = lambda: {"offset": self.rng.randrange(-90, 90), "bucket_counts": [self.count(40) for _ in range(self.rng.randrange(1, 5))]}
            return {**at, **spread, **ends, "scale": self.rng.randrange(-10, 20), "zero_count": self.count(), **self.some({"zero_threshold": self.double, "positive": side, "negative": side, **examples})}
        return {**at, **spread, "quantile_values": [{"quantile": q, "value": self.double()} for q in self.rng.sample((0.0, 0.5, 0.9, 0.99, 1.0), self.rng.randrange(4))]}

    def metrics(self, most):
        kind = self.rng.choice(("gauge", "sum", "histogram", "exponential_histogram", "summary"))
        over = {"aggregation_temporality": self.rng.randrange(1, 3)} if kind in ("sum", "histogram", "exponential_histogram") else {}
        if kind == "sum":
            over["is_monotonic"] = self.rng.random() < 0.5
        return {"name": f"m.{self.rng.randrange(50)}", **self.some({"description": self.text, "unit": lambda: self.rng.choice(("ms", "By", "1"))}), kind: {**over, "data_points": [self.point(kind) for _ in range(1 + self.rng.randrange(most))]}}

    def request(self, sig, most=8):
        """A request as a dict of the protocol's fields. A resource without a service's name comes after one that has it as often as not."""
        out = []
        for _ in range(self.rng.randrange(1, 5)):
            own = [x for x in self.attributes(4)]
            if self.rng.random() < 0.5:
                own.insert(self.rng.randrange(len(own) + 1), {"key": "service.name", "value": {"string_value": self.rng.choice(("cart", "api", "", "caf\u00e9 7"))}})
            rows = {"logs": ("scope_logs", "log_records", self.logs), "traces": ("scope_spans", "spans", self.traces), "metrics": ("scope_metrics", "metrics", lambda: self.metrics(4))}[sig]
            scopes = [{**self.some({"scope": lambda: self.some({"name": self.text, "version": self.text, "attributes": lambda: self.attributes(3)}), "schema_url": self.text}), rows[1]: [rows[2]() for _ in range(self.rng.randrange(1, most))]} for _ in range(self.rng.randrange(1, 4))]
            resource = {"resource": {"attributes": own}} if own or self.rng.random() < 0.5 else {}
            out.append({**resource, rows[0]: scopes, **self.some({"schema_url": self.text})})
        return {{"logs": "resource_logs", "traces": "resource_spans", "metrics": "resource_metrics"}[sig]: out}


def as_json(message, said, rng):
    """The JSON of a message as OTLP has it: names in camel case, ids in hex and other bytes in base64, whole numbers of 64 bits as text, or as numbers at times."""
    out = {}
    for name, value in said.items():
        f = r.field(message, name)

        def one(v):
            if f["type"] in r.MESSAGES:
                return as_json(f["type"], v, rng)
            if f["type"] == "bytes":
                return v.hex() if name.endswith("_id") else base64.b64encode(v).decode()
            if f["type"] in ("fixed64", "sfixed64", "int64", "uint64"):
                return v if rng.random() < 0.2 else str(v)
            return v
        out[re.sub(r"_(\w)", lambda m: m.group(1).upper(), name)] = [one(v) for v in value] if f["repeated"] else one(value)
    return out


# What a row has to have. An answer leaves a column out of a row that has no value of it, and so does this.

def plain(v):
    """A value inside a list or a map of values, as JSON has it."""
    (kind, x), = v.items()
    if kind == "bytes_value":
        return base64.b64encode(x).decode()
    if kind == "array_value":
        return [plain(y) for y in x.get("values", [])]
    if kind == "kvlist_value":
        return {y["key"]: plain(y["value"]) for y in x.get("values", [])}
    return x


class Said:
    """A text that is the JSON of a value: any that says the same is as good."""

    def __init__(self, value):
        self.value = value


class When(int):
    """A time in microseconds, which an answer writes with as many digits as it needs."""


def as_text(v):
    (kind, x), = v.items()
    return x if kind == "string_value" else base64.b64encode(x).decode() if kind == "bytes_value" else Said(plain(v))


def maps(of, attributes):
    out = {of: {}}
    for a in attributes:
        (kind, x), = a["value"].items()
        ending = {"int_value": "_int", "double_value": "_double", "bool_value": "_bool"}.get(kind, "")
        out.setdefault(of + ending, {})[a["key"]] = x if ending else as_text(a["value"])
    return out


def common(at, resource, schema_url, scope, service):
    own = scope.get("scope", {})
    return {
        "timestamp": When(at // 1000), "timestamp_ns": at, "service_name": service, "resource_schema_url": schema_url, **maps("resource_attributes", resource),
        "scope_schema_url": scope.get("schema_url", ""), "scope_name": own.get("name", ""), "scope_version": own.get("version", ""), **maps("scope_attributes", own.get("attributes", [])),
    }


def ids(of, *names):
    return {name: of[name].hex() for name in names if name in of}


def texts(attributes):
    return {a["key"]: as_text(a["value"]) for a in attributes}


def log(x):
    return {"observed_timestamp_ns": x.get("observed_time_unix_nano", 0), **ids(x, "trace_id", "span_id"), "trace_flags": x.get("flags", 0), "severity_text": x.get("severity_text", ""), "severity_number": x.get("severity_number", 0),
            "body": as_text(x["body"]) if "body" in x else "", **maps("log_attributes", x.get("attributes", [])), "event_name": x.get("event_name", "")}


def span(x):
    events = [{"time_ns": e["time_unix_nano"], "name": e.get("name", ""), "attributes": texts(e.get("attributes", [])), "dropped_attributes_count": e.get("dropped_attributes_count", 0)} for e in x.get("events", [])]
    links = [{**ids(e, "trace_id", "span_id"), "trace_state": e.get("trace_state", ""), "attributes": texts(e.get("attributes", [])), "dropped_attributes_count": e.get("dropped_attributes_count", 0), "trace_flags": e.get("flags", 0)} for e in x.get("links", [])]
    return {"end_timestamp_ns": x["end_time_unix_nano"], "duration_ns": x["end_time_unix_nano"] - x["start_time_unix_nano"], **ids(x, "trace_id", "span_id", "parent_span_id"), "trace_state": x.get("trace_state", ""), "trace_flags": x.get("flags", 0),
            "span_name": x.get("name", ""), "span_kind": x.get("kind", 0), "status_code": x.get("status", {}).get("code", 0), "status_message": x.get("status", {}).get("message", ""), **maps("span_attributes", x.get("attributes", [])),
            "dropped_attributes_count": x.get("dropped_attributes_count", 0), "events": events, "dropped_events_count": x.get("dropped_events_count", 0), "links": links, "dropped_links_count": x.get("dropped_links_count", 0)}


def number(x):
    return {"value_int": x["as_int"]} if "as_int" in x else {"value_double": x["as_double"]}


def point(metric, kind, x):
    of = metric[kind]
    out = {"start_timestamp_ns": x.get("start_time_unix_nano", 0), "metric_name": metric["name"], "metric_description": metric.get("description", ""), "metric_unit": metric.get("unit", ""), "metric_type": kind,
           "aggregation_temporality": of.get("aggregation_temporality", 0), "is_monotonic": of.get("is_monotonic", False), **maps("point_attributes", x.get("attributes", [])), "flags": x.get("flags", 0),
           "explicit_bounds": x.get("explicit_bounds", []), "bucket_counts": x.get("bucket_counts", []), "positive_counts": x.get("positive", {}).get("bucket_counts", []), "negative_counts": x.get("negative", {}).get("bucket_counts", []),
           "quantiles": [q["quantile"] for q in x.get("quantile_values", [])], "quantile_values": [q["value"] for q in x.get("quantile_values", [])],
           "exemplars": [{"time_ns": e["time_unix_nano"], **number(e), **ids(e, "trace_id", "span_id"), "filtered_attributes": texts(e.get("filtered_attributes", []))} for e in x.get("exemplars", [])]}
    if kind in ("gauge", "sum"):
        return {**out, **number(x)}
    out.update({"count": x["count"], **{k: x[k] for k in ("sum", "min", "max") if k in x}})
    if kind == "summary":
        out.setdefault("sum", 0.0)  # which a summary cannot leave unsaid
    if kind == "exponential_histogram":
        out.update({"scale": x["scale"], "zero_count": x["zero_count"], "zero_threshold": x.get("zero_threshold", 0.0), **{f"{side}_offset": x.get(side, {}).get("offset", 0) for side in ("positive", "negative")}})
    return out


def rows_of(sig, request):
    """The rows a request says, in no order: what each has in every column."""
    out = []
    for of in next(iter(request.values())):
        resource, schema_url = of.get("resource", {}).get("attributes", []), of.get("schema_url", "")
        service = next((a["value"]["string_value"] for a in resource if a["key"] == "service.name"), "")
        for scope in of[{"logs": "scope_logs", "traces": "scope_spans", "metrics": "scope_metrics"}[sig]]:
            said = scope.get({"logs": "log_records", "traces": "spans", "metrics": "metrics"}[sig], [])
            if sig == "metrics":
                own = [(x["time_unix_nano"], point(metric, kind, x)) for metric in said for kind in metric if isinstance(metric[kind], dict) for x in metric[kind]["data_points"]]
            else:
                own = [(x["time_unix_nano"], log(x)) if sig == "logs" else (x["start_time_unix_nano"], span(x)) for x in said]
            out += [{**common(at, resource, schema_url, scope, service), **x} for at, x in own]
    return out


def same(have, want):
    """The same value of the same type: a whole number is not a decimal, nor a truth value either."""
    if isinstance(want, Said):
        try:
            return isinstance(have, str) and same(json.loads(have), want.value)
        except ValueError:
            return False
    if isinstance(want, When):
        m = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,6}))?Z", have or "")
        return bool(m) and calendar.timegm(time.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S")) * 10 ** 6 + int((m.group(2) or "").ljust(6, "0")) == want
    if isinstance(want, dict):
        return isinstance(have, dict) and have.keys() == want.keys() and all(same(have[k], x) for k, x in want.items())
    if isinstance(want, list):
        return isinstance(have, list) and len(have) == len(want) and all(map(same, have, want))
    return type(have) is type(want) and have == want


def differences(have, want):
    """The columns that are not as they were said, of rows told apart by their time, with the first of each kind."""
    there, out = {}, {}
    for x in have:
        if there.setdefault(x["timestamp_ns"], x) is not x:
            out.setdefault("a row is there twice", x["timestamp_ns"])
    for x in want:
        y = there.pop(x["timestamp_ns"], None)
        if y is None:
            out.setdefault("a row is not there", x["timestamp_ns"])
            continue
        for column in x.keys() | y.keys():
            if not same(y.get(column), x[column]) if column in x else True:
                out.setdefault(f"{column} is not what was sent", {"sent": shown(x.get(column)), "there": y.get(column), "row": x["timestamp_ns"]})
    if there:
        out["a row nobody sent"] = next(iter(there))
    return out


def shown(x):
    return {"as JSON": x.value} if isinstance(x, Said) else {k: shown(v) for k, v in x.items()} if isinstance(x, dict) else [shown(v) for v in x] if isinstance(x, list) else x


FLAGS = ["--commit-interval-secs", "0.1", "--max-batch-age-secs", "0.3", "--merge-factor", "3"]
KINDS = {"logs": ("otel", "/v1/logs", "ExportLogsServiceRequest", None), "traces": ("traces", "/v1/traces", "ExportTraceServiceRequest", "--traces-table"), "metrics": ("metrics", "/v1/metrics", "ExportMetricsServiceRequest", "--metrics-table")}
WAVES, REQUESTS = 12, 5  # a table's


WAYS = "protobuf", "protobuf", "JSON", "JSON", "protobuf in gzip", "JSON in gzip"


def body_of(sig, said, way):
    """The bytes of a request sent one of the ways there are, and its headers. JSON has several ways of its own to write a number or a name, which
    are drawn by the number that `way` ends with: the same request is the same bytes when it is sent again."""
    way, _, drawn = way.partition(", drawn by ")
    (form, _, by), rng = way.partition(" "), random.Random(int(drawn))
    body = json.dumps(as_json(KINDS[sig][2], said, rng), ensure_ascii=rng.random() < 0.5).encode() if form == "JSON" else r.encoded(KINDS[sig][2], said)
    return gzip.compress(body, 1) if by else body, {**({"content-type": "application/json"} if form == "JSON" else {}), **({"content-encoding": "gzip"} if by else {})}


def table_of(args, name, port, seed, sent=None):
    """One table: requests drawn from `seed`, or those given, each looked at once it is committed, and all of them once more after the merges. The
    faults, each with what shows it, and how many rows were compared."""
    rng = random.Random(seed)
    sig = sent["signal"] if sent else ("logs", "traces", "metrics")[seed % 3]
    shape, path, _, kind = KINDS[sig]
    run, drawing, faults, every, compared = base.make(name), Drawing(rng), {}, [], 0
    server = base.Server(args.programs, f"{name}-s", port, run, limit="3G", flags=FLAGS, shape=shape)

    def look(want, when, ways):
        """The rows from the first time wanted to the last."""
        nonlocal compared
        low, high = min(x["timestamp_ns"] for x in want), max(x["timestamp_ns"] for x in want)
        a = reader.ask(f"select * from logs where timestamp_ns between {low} and {high}", seconds=30, whole=True)
        said = json.loads(a.body) if a.status == 200 else {}
        if a.status != 200 or said.get("truncated"):
            return {f"the rows cannot be read: {a.status}{', cut short' if said else ''}": a.body[:300].decode(errors="replace")}
        compared += len(want)
        return {f"{sig}: {what}{when}": detail for what, detail in differences(said["rows"], want).items()}

    reader, taken, before = None, 0, ()
    try:
        if not server.start():
            raise RuntimeError(f"the server did not start: {server.program.said()}")
        for wave in range(WAVES if not sent else 1):
            now = []
            for k in range(rng.randrange(1, REQUESTS + 1) if not sent else len(sent["requests"])):
                said, way = (drawing.request(sig), f"{rng.choice(WAYS)}, drawn by {rng.getrandbits(32)}") if not sent else (sent["requests"][k]["request"], sent["requests"][k]["way"])
                before = (said, way), *before[:1]
                body, headers = body_of(sig, said, way)
                status, words = server.send(body, headers, path)
                if status != 200 or words.strip() not in (b"", b"{}"):
                    faults.setdefault(f"{sig}: a request that is whole is told {status}{' and more' if status == 200 else ''}", (len(body), words[:300].decode(errors="replace"), before))
                    if status != 200:
                        continue
                now.append((rows_of(sig, said), way, len(body), before))
            taken += sum(len(x[0]) for x in now)
            if not now:
                continue
            if server.committed(taken, 40, 120) != taken:
                faults.setdefault(f"{sig}: rows acknowledged and not committed", (0, server.program.said()[-300:], now[0][3]))
                return sig, faults, compared
            if reader is None:
                reader = base.Reader(args.programs, f"{name}-r", port + 1, {} if kind else {"logs": server.table}, limit="4G", flags=[kind, f"logs={server.table}"] if kind else [], log=f"{run}/reader.log")
            time.sleep(1.2 if wave else 0)  # a reader looks for a newer version once a second
            for want, way, size, sent_so in now:
                for fault, detail in look(want, f", sent as {re.split('[ ,]', way)[0]}", way).items():
                    if fault not in faults or size < faults[fault][0]:
                        faults[fault] = (size, detail, sent_so)
            every.append(now)
        end = time.time() + 5
        while every and time.time() < end and not server.metric("siglake_merge_commits"):
            time.sleep(0.1)
        time.sleep(1.2)
        for now in every if not sent else ():
            for want, way, size, sent_so in now:
                for fault, detail in look(want, "", way).items():
                    if not any(f.startswith(fault) for f in faults):
                        faults[fault + ", after a merge"] = (size, detail, sent_so)
    finally:
        if hasattr(server, "program"):
            server.stop()
        if reader is not None:
            reader.stop()
        base.remove(name)
    return sig, faults, compared


def kept(sig, sent):
    """A request as a file has it, bytes as {"hex": ...}, and before it the one that was sent before it: what a server keeps from the one may be
    what is wrong with the other."""
    def one(x):
        return {"hex": x.hex()} if isinstance(x, bytes) else {k: one(v) for k, v in x.items()} if isinstance(x, dict) else [one(v) for v in x] if isinstance(x, list) else x
    return json.dumps({"signal": sig, "requests": [{"way": way, "request": one(said)} for said, way in reversed(sent)]})


def given_back(text):
    def one(x):
        return bytes.fromhex(x["hex"]) if isinstance(x, dict) and x.keys() == {"hex"} else {k: one(v) for k, v in x.items()} if isinstance(x, dict) else [one(v) for v in x] if isinstance(x, list) else x
    return one(json.loads(text))


def work(k, args, todo, done):
    r.load()
    while (seed := todo.get()) is not None:
        try:
            done.put((seed, *table_of(args, f"{args.label}-{k}", args.port + 2 * k, seed)))
        except Exception as e:
            done.put((seed, None, {"DRIVER": (0, repr(e)[:300], ())}, 0))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=4)
    p.add_argument("--lanes", type=int, default=6)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--port", type=int, default=31700)
    p.add_argument("--label", default="values")
    p.add_argument("--again", help="the `input` of a finding: this request, after the one that was sent before it")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    if args.again:
        r.load()
        with open(args.again) as f:
            sig, faults, compared = table_of(args, args.label, args.port, 0, given_back(f.read()))
        print(json.dumps({"rows": compared, "faults": {fault: detail for fault, (_, detail, _) in faults.items()}}, indent=1))
        raise SystemExit(1 if faults else 0)
    found, end, context = base.Found(args.out, "values"), time.time() + args.minutes * 60, multiprocessing.get_context("fork")
    todo, done = context.Queue(), context.Queue()
    people = [context.Process(target=work, args=(k, args, todo, done), daemon=True) for k in range(args.lanes)]
    for x in people:
        x.start()
    out, seed, tables, rows = 0, args.seed * 100_000, 0, 0
    while True:
        while out < args.lanes and time.time() < end:
            todo.put(seed)
            out, seed = out + 1, seed + 1
        if not out:
            break
        of, sig, faults, compared = base.heard(done, people)
        out, tables, rows = out - 1, tables + (compared > 0), rows + compared
        print(json.dumps({"table": of, "of": sig, "rows": compared, "faults": {fault: detail for fault, (_, detail, _) in faults.items()}}), flush=True)
        for fault, (size, detail, sent) in faults.items():
            if fault == "DRIVER":
                found.broke(detail)
            else:
                found.add(fault, size, {"table": of, "detail": detail}, kept(sig, sent))
    for _ in people:
        todo.put(None)
    print(json.dumps({"tables": tables, "rows compared": rows, "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}), flush=True)
    found.end(rows)


if __name__ == "__main__":
    main()
