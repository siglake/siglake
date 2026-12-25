"""Requests that grow: each thing a request says once beside many rows, each thing it may say many times, each value within a row, by its length and by
the rows, over one request and over several; and one request written in every way that is allowed. The fields are the protocol's own (`sources.json`).

    python3 requests_grown.py <directory of the programs> <directory for what is found> [--minutes 30] [--seed 1] [--lanes 12] [--allowed file.json]
    python3 requests_grown.py <directory of the programs> <directory> --again <input of a finding>      # one again
    python3 requests_grown.py <directory of the programs> <directory> --each-worker 16 --limit 48G      # a request to each worker at once

A fault is a server that ends, and one that ends again at its start on the same log; rows acknowledged and not there, or there twice; a column that cannot be
read, or whose longest value is not the one sent; a 5xx; and a reader that ends. The server has one worker and the memory `--limit` says."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import http.client
import json
import multiprocessing
import os
import random
import re
import signal
import struct
import threading
import time
import zlib

import base
import forms

BASE_NS = 1_760_000_000_000_000_000
SIGNALS = {
    "logs": ("ExportLogsServiceRequest", ["resource_logs", "scope_logs", "log_records"], "otel", "/v1/logs"),
    "traces": ("ExportTraceServiceRequest", ["resource_spans", "scope_spans", "spans"], "traces", "/v1/traces"),
    "gauge": ("ExportMetricsServiceRequest", ["resource_metrics", "scope_metrics", "metrics", "gauge", "data_points"], "metrics", "/v1/metrics"),
    "histogram": ("ExportMetricsServiceRequest", ["resource_metrics", "scope_metrics", "metrics", "histogram", "data_points"], "metrics", "/v1/metrics"),
    "exponential": ("ExportMetricsServiceRequest", ["resource_metrics", "scope_metrics", "metrics", "exponential_histogram", "data_points"], "metrics", "/v1/metrics"),
    "summary": ("ExportMetricsServiceRequest", ["resource_metrics", "scope_metrics", "metrics", "summary", "data_points"], "metrics", "/v1/metrics"),
    "events": ("ExportLogsServiceRequest", ["resource_logs", "scope_logs", "log_records"], "events", "/v1/logs"),
}
MESSAGES = {}
MOST_ROWS, MOST_BODY, MOST_PLAIN = 1 << 20, 10 << 20, 256 << 20
AT_WORK = 240  # the seconds a server that is still at work on them may take longer for the rows of a case: how long is said under "slowest"


def load():
    MESSAGES.update(forms.load()["messages"])
    # what the text of the definitions keeps inside a `oneof` is read as any other field; the one value of an attribute's that holds others is met by name
    return MESSAGES


def varint(n):
    n &= (1 << 64) - 1
    out = bytearray()
    while n >= 0x80:
        out.append(n & 0x7F | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def framed(number, body):
    return varint(number << 3 | 2) + varint(len(body)) + body


def field(message, name):
    return next(f for f in MESSAGES[message] if f["name"] == name)


def scalar(f, value):
    kind = f["type"]
    if kind in ("fixed64", "sfixed64"):
        return varint(f["number"] << 3 | 1) + (value & (1 << 64) - 1).to_bytes(8, "little")
    if kind == "double":
        return varint(f["number"] << 3 | 1) + struct.pack("<d", value)
    if kind in ("fixed32", "sfixed32"):
        return varint(f["number"] << 3 | 5) + (value & (1 << 32) - 1).to_bytes(4, "little")
    if kind in ("sint32", "sint64"):
        value = value * 2 if value >= 0 else -value * 2 - 1
    return varint(f["number"] << 3) + varint(int(value))


def encoded(message, said):
    """A message from a dict of its fields: a list where a field is repeated, `bytes` for one already encoded or a text, a dict for a message."""
    out = []
    for name, value in said.items():
        f = field(message, name)
        for one in value if isinstance(value, list) else [value]:
            if f["type"] in MESSAGES:
                out.append(framed(f["number"], one if isinstance(one, bytes) else encoded(f["type"], one)))
            elif f["type"] in ("string", "bytes"):
                out.append(framed(f["number"], one if isinstance(one, bytes) else one.encode()))
            else:
                out.append(scalar(f, one))
    return b"".join(out)


def leaves(message, depth=0):
    """The paths from a message to every text and every bytes within it, lists of messages said once on the way."""
    out = []
    for f in MESSAGES[message]:
        if f["type"] in ("string", "bytes"):
            out.append([f["name"]])
        elif f["type"] in MESSAGES and depth < (4 if message != "AnyValue" else 3):
            out += [[f["name"]] + rest for rest in leaves(f["type"], depth + 1)]
    return out


def repeats(message, depth=0):
    """The paths to every field that may be said many times."""
    out = []
    for f in MESSAGES[message]:
        if f["repeated"]:
            out.append([f["name"]])
        if f["type"] in MESSAGES and depth < 2:
            out += [[f["name"]] + rest for rest in repeats(f["type"], depth + 1)]
    return out


def numbers(message, depth=0):
    out = []
    for f in MESSAGES[message]:
        if f["type"] not in MESSAGES and f["type"] not in ("string", "bytes"):
            out.append([f["name"]])
        elif f["type"] in MESSAGES and depth < 2:
            out += [[f["name"]] + rest for rest in numbers(f["type"], depth + 1)]
    return out


def said_at(message, path, value, times=1, each=None):
    """A dict that says `value` at the end of `path`, the last of it `times` times (each by `each(i)` where that is given). An attribute is given a key."""
    f = field(message, path[0])
    if len(path) == 1:
        one = [each(i) for i in range(times)] if each else [value] * times
        inner = one if f["repeated"] else one[0]
    else:
        inner = said_at(f["type"], path[1:], value, times, each)
        if f["type"] == "KeyValue" and path[1] != "key":
            inner = {"key": b"k", **inner}
        if f["type"] == "KeyValue" and path[1] == "key":
            inner = {**inner, "value": {"int_value": 1}}
        inner = [inner] if f["repeated"] else inner
    return {path[0]: inner}


def merged(a, b):
    out = dict(a)
    for k, v in b.items():
        out[k] = merged(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else (out[k] + v if isinstance(v, list) and isinstance(out.get(k), list) else v)
    return out


def levels(sig):
    """The messages on the way to a row, and the row's own."""
    root, path, _, _ = SIGNALS[sig]
    out, message = [root], root
    for name in path:
        message = field(message, name)["type"]
        out.append(message)
    return out


def request(sig, above, rows, count):
    """A request of `count` rows, `rows` being one row's bytes or a function of its number, with `above[level]` said once at each level."""
    root, path, _, _ = SIGNALS[sig]
    at = levels(sig)
    number = field(at[-2], path[-1])["number"]
    inner = b"".join(framed(number, rows(i)) for i in range(count)) if callable(rows) else framed(number, rows) * count
    for level in range(len(at) - 2, -1, -1):
        whole = encoded(at[level], above.get(level, {})) + inner
        inner = framed(field(at[level - 1], path[level - 1])["number"], whole) if level else whole
    return inner


def framed_to(sig, above, inner, start, end):
    """What is encoded in `inner` within a message of each level from `start` up to `end`, which say what `above` has for them."""
    at, path = levels(sig), SIGNALS[sig][1]
    for level in range(start, end - 1, -1):
        whole = encoded(at[level], above.get(level, {})) + inner
        inner = framed(field(at[level - 1], path[level - 1])["number"], whole) if level else whole
    return inner


def side_by_side(sig, above, plain, own, rows, split, parts):
    """Rows under what `above` says and rows under nothing said, in one request: they part at the level `split`. `parts` says
    in which order they come: `l` for all of the first, a number for so many of the others."""
    at = levels(sig)
    number, last, out = field(at[-2], SIGNALS[sig][1][-1])["number"], len(at) - 2, []
    for part in parts:
        n, said = (rows, above) if part == "l" else (part, plain)
        out.append(framed_to(sig, said, b"".join(framed(number, own(i)) for i in range(n)) if n <= 100_000 else framed(number, own(0)) * n, last, split))
    return framed_to(sig, plain, b"".join(out), split - 1, 0)


def row(sig, i=None, more=None):
    """A row with a time of its own, or an empty one."""
    message = levels(sig)[-1]
    said = dict(more or {})
    if i is not None:
        said = {("start_time_unix_nano" if sig == "traces" else "time_unix_nano"): BASE_NS + i * 1000, **said}
    return encoded(message, said)


SERVICE = {"attributes": [{"key": b"service.name", "value": {"string_value": b"s"}}]}
LONG = {  # the column that gives a value sent once back, where the documents name one
    ("resource", "attributes", "value", "string_value"): "resource_attributes['k']", ("scope", "attributes", "value", "string_value"): "scope_attributes['k']", ("scope", "name"): "scope_name", ("scope", "version"): "scope_version",
}


def longest(sig, level, path):
    if sig == "events":
        return None
    if path == ["schema_url"]:
        return "resource_schema_url" if level == 1 else "scope_schema_url" if level == 2 else None
    if level == 1 and path[0] == "resource" or level == 2 and path[0] == "scope":
        return LONG.get(tuple(path))
    return None


class Case:
    """Requests to one server: what is said, by a plain dict that can be kept and sent again."""

    def __init__(self, **what):
        self.what = what

    def bodies(self):
        w = self.what
        sig, kind = w["signal"], w["kind"]
        size, rows, times = w.get("size", 1), w.get("rows", 1), w.get("times", 1)
        at = levels(sig)
        for k in range(times):
            fill = bytes([97 + k % 26])
            first = k * rows
            own = (lambda i, first=first: row(sig, first + i)) if rows <= 100_000 else row(sig)
            above = {len(at) - 3: {}} if len(at) > 4 else {}
            if kind == "once":
                for level, path, share in w["said"]:
                    n = max(1, int(size * share))
                    above[level] = merged(above.get(level, {}), said_at(at[level], path, fill * n))
                yield request(sig, above, own, rows), rows
            elif kind == "part":  # a value said once over a part of the rows, beside rows it is not said of
                plain = dict(above)
                for level, path, share in w["said"]:
                    above[level] = merged(above.get(level, {}), said_at(at[level], path, fill * max(1, int(size * share))))
                yield side_by_side(sig, above, plain, (lambda i, first=first: row(sig, first + i)), rows, w["split"], w["parts"]), rows + sum(p for p in w["parts"] if p != "l")
            elif kind == "many":
                level, path = w["said"][0][:2]
                last = at[level]
                for name in path:
                    f = field(last, name)
                    last = f["type"]
                if last == "KeyValue":
                    def each(i):
                        return {"key": b"k%d" % i, "value": {"int_value": i}} if w.get("own") else {"key": b"k", "value": {"int_value": i}}
                elif last in MESSAGES:
                    def each(i):
                        return b""
                elif last in ("string", "bytes"):
                    def each(i):
                        return b"v%d" % i
                else:
                    def each(i):
                        return i
                said = said_at(at[level], path, None, size, each)
                if level == len(at) - 1:
                    body = row(sig, None, said)
                    yield request(sig, above, body, rows), rows
                else:
                    above[level] = merged(above.get(level, {}), said)
                    yield request(sig, above, own, rows), rows
            elif kind == "empty":  # a level of the way to a row, said many times with nothing in it
                level = w["said"][0][0]
                inner = framed(field(at[level - 1], SIGNALS[sig][1][level - 1])["number"], b"") * size
                for up in range(level - 1, 0, -1):
                    inner = framed(field(at[up - 1], SIGNALS[sig][1][up - 1])["number"], inner)
                yield inner + request(sig, above, own, rows), rows
            elif kind == "each":  # a value within every row
                path = w["said"][0][1]
                yield request(sig, above, lambda i: row(sig, first + i, said_at(at[-1], path, fill * size)), rows), rows
            elif kind == "fresh":  # every row with keys no other row has
                def one(i):
                    return row(sig, first + i, {"attributes": [{"key": b"key-%d-%d" % (first + i, j), "value": {"int_value": i} if w.get("of") == "numbers" else {"string_value": b"v"}} for j in range(size)]})
                yield request(sig, above, one, rows), rows
            elif kind == "deep":
                value = b"\x18\x01"
                wrap = (lambda b: framed(5, framed(1, b))) if w["of"] == "array" else (lambda b: framed(6, framed(1, framed(1, b"k") + framed(2, b))))
                for _ in range(size):
                    value = wrap(value)
                    if len(value) > MOST_BODY:
                        break
                attribute = {"attributes": [framed(1, b"k") + framed(2, value)]}
                if w["said"][0][0] == len(at) - 1:
                    yield request(sig, above, row(sig, None, attribute), rows), rows
                else:
                    above[1] = {"resource": attribute}
                    yield request(sig, above, own, rows), rows
            elif kind == "number":
                path = w["said"][0][1]
                more = said_at(at[-1], path, w["value"])
                yield request(sig, above, encoded(at[-1], merged({} if path[-1].startswith(("time", "start")) else {"time_unix_nano" if sig != "traces" else "start_time_unix_nano": BASE_NS}, more)), rows), rows

    def name(self):
        w = self.what
        said = " and ".join(f"{levels(w['signal'])[s[0]]}.{'.'.join(s[1])}" for s in w["said"])
        return f"{w['kind']} {w['signal']} {said}" + (f" of {w['of']}" if w.get("of") else "") + (f" = {w['value']}" if "value" in w else "") + f", {w.get('size', 1)} x {w.get('rows', 1)} rows x {w.get('times', 1)}" + (f", parted at {w['split']} {w['parts']}" if "parts" in w else "")

    def group(self):
        w = self.what
        s = w["said"][0]
        return f"{w['kind']} {w['signal']} {levels(w['signal'])[s[0]]}.{'.'.join(s[1])}"


def attempt(programs, name, port, case, limit, reader_limit="6G", wait=60):
    """Send a case to a server of its own, wait for its rows, ask for them. The faults, by name, and what was seen."""
    w = case.what
    sig = w["signal"]
    run = base.make(name)
    server = base.Server(programs, f"{name}-s", port, run, limit=limit, flags=flags_of(sig, w.get("times", 1)), shape=SIGNALS[sig][2])
    faults, seen = [], {}
    if not server.start():
        raise RuntimeError(f"the server did not start: {server.program.said()}")
    want, statuses, sent = 0, [], 0
    for body, rows in case.bodies():
        if len(body) > MOST_PLAIN + (1 << 20):
            server.stop()
            base.remove(name)
            return [], {"end": "too large to send"}
        z = gzip.compress(body, 1) if len(body) > MOST_BODY else body
        sent += len(z)
        status, said = server.send(z, {"content-encoding": "gzip"} if z is not body else None, SIGNALS[sig][3])
        statuses.append(status)
        if status == 200:
            left = re.search(rb"[Rr]ejected[^0-9]{0,12}(\d+)", said)
            want += rows - (int(left.group(1)) if left else 0)
            if said.strip(b"{} \n") and not left:
                seen["partly"] = said[:160].decode(errors="replace")
        elif isinstance(status, int) and status >= 500 and status != 503:
            faults.append(f"status {status}")
        if w.get("times", 1) > 1:
            server.committed(want, 20)
    seen.update({"status": statuses, "sent": sent, "rows": want})
    at = time.time()
    done = server.committed(want, wait, AT_WORK)
    seen["committed after"], seen["cpu"] = round(time.time() - at, 1), server.program.alive() and round(server.program.cpu() or 0, 1)
    if done is not None and w.get("times", 1) > 1 and want:
        end = time.time() + 15
        while time.time() < end and server.program.alive() and not (server.metric("siglake_merge_commits") or 0):
            time.sleep(0.1)
        seen["merges"] = server.metric("siglake_merge_commits")
    seen["gib"] = server.program.alive() and round((server.program.peak() or 0) / base.GIB, 2)
    if not server.program.alive():
        how = server.program.how()
        seen["words"] = server.program.said()
        up = server.start(20)
        end = time.time() + 12
        while up and time.time() < end and server.program.alive() and (server.metric("siglake_rows_committed") or 0) + 0 < 1:
            time.sleep(0.1)
        time.sleep(0.5)
        again = not up or not server.program.alive()
        faults.append(f"server ended {how}" + (", again at its start" if again else ""))
        if again:
            want = None
        else:
            time.sleep(2)
    elif done is not None and done < want:
        faults.append("rows acknowledged and not committed")
        seen["committed"] = done
    if want and server.program.alive():
        faults += read_back(programs, name, port + 1, server.table, case, want, reader_limit, seen)
    server.stop()
    base.remove(name)
    return faults, seen


def read_back(programs, name, port, table, case, want, limit, seen):
    """Every row counted, every column decoded, the long value's length compared."""
    sig, w = case.what["signal"], case.what
    faults = []
    kind = {"traces": "--traces-table", "metrics": "--metrics-table"}.get(SIGNALS[sig][2])
    if sig == "events":
        return []
    reader = base.Reader(programs, f"{name}-r", port, {} if kind else {"logs": table}, limit=limit, flags=[kind, f"logs={table}"] if kind else [], log=f"{base.ROOT}/{name}/reader.log")

    def ask(sql):
        a = reader.ask(sql, seconds=30, whole=True)
        if a.status == "ENDED":
            faults.append(f"reader ended {a.body[:20].decode(errors='replace').split(':')[0]}")
            seen["asked"] = sql[:200]
            reader.again()
            return None
        if a.status != 200:
            if a.status in (504, 507, "TIMEOUT"):
                seen.setdefault("not read within the reader's bounds", []).append(sql[:80])
            else:
                faults.append("a column cannot be read" if "count(*)" not in sql else "the rows cannot be counted")
                seen["asked"], seen["said"] = sql[:200], a.body[:200].decode(errors="replace")
            return None
        return json.loads(a.body)["rows"]

    have = ask("select count(*) as n from logs")
    if have and have[0]["n"] != want:
        faults.append("rows acknowledged and not there" if have[0]["n"] < want else "rows there more than once")
        seen["there"] = have[0]["n"]
    columns = ask("describe logs") or []
    for c in columns:
        kind, col = c["data_type"], c["column_name"]
        if kind.startswith("Utf8") or kind.startswith("LargeUtf8"):
            x = f"max(octet_length({col}))"
        elif kind.startswith("Map"):
            x = f"max(cardinality({col}))"
        elif "List" in kind[:16]:
            x = f"max(array_length({col}))"
        elif kind.startswith(("Struct", "FixedSizeBinary", "Binary", "Boolean")):
            x = f"count({col})"
        else:
            x = f"max({col})"
        got = ask(f"select {x} as n from logs")
        if got and w["kind"] == "number" and isinstance(w["value"], int) and w["value"] >= 1 << 63 and "time" in col and "time" in w["said"][0][1][-1]:
            low = ask(f"select count(*) as n from logs where cast({col} as bigint) < 0")
            if low and low[0]["n"]:
                faults.append("a time stored as one it is not")
                seen["asked"] = col
    if w["kind"] in ("once", "part"):
        for level, path, share in w["said"]:
            col = longest(sig, level, path)
            if col:
                got = ask(f"select max(octet_length({col})) as n, min(octet_length({col})) as m from logs")
                size = max(1, int(w["size"] * share))
                if got and (got[0]["n"] != size or got[0]["m"] != size and w["kind"] == "once"):
                    faults.append("a value is not as long as it was sent")
                    seen["asked"], seen["got"] = col, got[0]
    reader.stop()
    return sorted(set(faults))


CELLS = [(4096, 1 << 20, 1), (1 << 20, 20_000, 1), (9 << 20, 1300, 1), (1 << 16, 60_000, 1), (5 << 20, 3000, 2), (1 << 20, 1000, 3), (60 << 20, 100, 1), (1 << 16, 200, 10)]


def plan(rng):
    """Every field said once at the first two cells before any is at the third, and so on; the other kinds between them."""
    out = {i: [] for i in range(20)}
    for sig in SIGNALS:
        at = levels(sig)
        own = SIGNALS[sig][1]
        first = 0 if sig in ("logs", "traces", "gauge") else 3
        if sig == "events":
            first = 1
        for level in range(1, len(at) - 1):
            if sig in ("histogram", "exponential", "summary") and level < 4:
                continue
            skip = own[level]
            paths = [p for p in leaves(at[level]) if p[0] != skip and p[0] not in ("gauge", "sum", "histogram", "exponential_histogram", "summary")]
            for path in paths:
                for i, (size, rows, times) in enumerate(CELLS):
                    out[min(19, first + 2 * i)].append(Case(kind="once", signal=sig, said=[[level, path, 1]], size=size, rows=rows, times=times))
            for path in paths:  # and over a part of the rows, whichever comes first, at each level where the two may part
                for i, (size, rows, parts) in enumerate(((1 << 20, 50_000, [900_000, "l"]), (1 << 16, 200_000, ["l", 10]), (4096, 500_000, [1, "l", 500_000]), (9 << 20, 3000, [100_000, "l", 100_000]))):
                    out[min(19, first + 1 + 2 * i)].append(Case(kind="part", signal=sig, said=[[level, path, 1]], size=size, rows=rows, split=1 + (i + len(path)) % level, parts=parts))
            for path in [p for p in repeats(at[level]) if p[0] != skip and p[0] not in ("gauge", "sum", "histogram", "exponential_histogram", "summary")]:
                for i, (size, rows, distinct) in enumerate(((1000, 10_000, True), (100_000, 100, True), (100_000, 1000, False), (30, 1 << 20, True), (1_000_000, 1, True))):
                    out[min(19, first + 1 + 3 * i)].append(Case(kind="many", signal=sig, said=[[level, path]], size=size, rows=rows, own=distinct))
        for level in range(1, len(at)):
            for i, size in enumerate((5_000_000, 100_000)):
                if level < len(at) - 1:
                    out[first + 4 * i].append(Case(kind="empty", signal=sig, said=[[level, []]], size=size, rows=1))
        for path in leaves(at[-1]):
            for i, (size, rows) in enumerate(((1 << 20, 200), (200 << 20, 1), (3000, 50_000))):
                out[min(19, first + 2 + 4 * i)].append(Case(kind="each", signal=sig, said=[[len(at) - 1, path]], size=size, rows=rows))
        for path in repeats(at[-1]):
            for i, (size, rows, distinct) in enumerate(((2, 1 << 20, False), (30, 1 << 20, False), (100_000, 20, True), (1_000_000, 1, True), (2_000, 2_000, True))):
                out[min(19, first + 1 + 2 * i)].append(Case(kind="many", signal=sig, said=[[len(at) - 1, path]], size=size, rows=rows, own=distinct))
        for i, (size, rows) in enumerate(((1, 10_000), (1, 100_000), (100, 1000), (1, 1 << 20))):
            for of in ("texts", "numbers"):
                out[min(19, first + 1 + 2 * i)].append(Case(kind="fresh", signal=sig, of=of, said=[[len(at) - 1, ["attributes"]]], size=size, rows=rows))
        for i, depth in enumerate((30, 90, 200, 2000, 20_000)):
            for of in ("array", "list of keys"):
                for level in (1, len(at) - 1):
                    out[min(19, first + 2 + 2 * i)].append(Case(kind="deep", signal=sig, of=of, said=[[level, ["attributes"]]], size=depth, rows=1000))
        for path in numbers(at[-1]):
            for value in (0, (1 << 63) - 1, 1 << 63, (1 << 64) - 1, -1):
                f = path[-1]
                out[first + 3].append(Case(kind="number", signal=sig, said=[[len(at) - 1, path]], value=value if "double" not in f else float(value), rows=3))
    ordered = []
    for key in sorted(out):
        rng.shuffle(out[key])
        ordered += out[key]
    return ordered


def drawn(rng):
    """Two things said once together, by a length, rows and requests drawn at random."""
    while True:
        sig = rng.choice(["logs", "traces", "gauge", "histogram"])
        at = levels(sig)
        said = []
        for _ in range(2):
            level = rng.randrange(1, len(at) - 1)
            paths = [p for p in leaves(at[level]) if p[0] != SIGNALS[sig][1][level] and p[0] not in ("gauge", "sum", "histogram", "exponential_histogram", "summary")]
            if paths:
                said.append([level, rng.choice(paths), rng.choice([1, 1, 0.1, 0.01])])
        if not said:
            continue
        size, rows, times = 1 << rng.randrange(6, 26), 1 << rng.randrange(0, 21), rng.choice([1, 1, 1, 2, 3, 6])
        if size * rows > 100 << 30 or size * times > 200 << 20:
            continue
        yield Case(kind="once", signal=sig, said=said, size=size, rows=rows, times=times)


# One request written in every way that is allowed, and in some that are not: the rows are the same, or it is refused.

def lines(n, word=b"row"):
    return request("logs", {1: {"resource": SERVICE}, 2: {"scope": {"name": b"lib"}}}, lambda i: row("logs", i, {"body": {"string_value": b"%s %d" % (word, i)}, "attributes": [{"key": b"n", "value": {"int_value": i}}]}), n)


def member(data, name=False, level=6):
    head = b"\x1f\x8b\x08" + (b"\x08" if name else b"\0") + b"\0\0\0\0\0\xff" + (b"a name\0" if name else b"")
    c = zlib.compressobj(level, zlib.DEFLATED, -15)
    return head + c.compress(data) + c.flush() + struct.pack("<II", zlib.crc32(data), len(data) & 0xFFFFFFFF)


def stored(data):
    """A frame of Zstandard that stores its bytes as they are: no size in its head, blocks of 100 KB."""
    out = [struct.pack("<I", 0xFD2FB528), b"\x00\x58"]
    parts = [data[i:i + 100_000] for i in range(0, len(data), 100_000)] or [b""]
    for i, part in enumerate(parts):
        out.append(struct.pack("<I", (len(part) << 3) | (1 if i == len(parts) - 1 else 0))[:3] + part)
    return b"".join(out)


def ways():
    a, b = lines(40), lines(40, b"second")
    n = field("ExportLogsServiceRequest", "resource_logs")["number"]
    z = {"content-encoding": "gzip"}
    s = {"content-encoding": "zstd"}
    half = len(a) // 2
    wide = b"".join(bytes([c | 0x80]) if i == 0 else b"" for i, c in enumerate(a[:1])) + b"\x80\x00" + a[1:]  # the first tag in three bytes instead of one
    grpc = {"content-type": "application/grpc", "te": "trailers"}
    skippable = struct.pack("<II", 0x184D2A50, 5) + b"hello"
    out = [
        ("plain", a, {}, 40), ("two requests' bytes together", a + b, {}, 80), ("gzip", gzip.compress(a), z, 40), ("gzip of two members", member(a) + member(b), z, 80), ("gzip of a member split in two", member(a[:half]) + member(a[half:]), z, 40),
        ("gzip of three members, the last empty", member(a) + member(b) + member(b""), z, 80), ("gzip of an empty member first", member(b"") + member(a), z, 40), ("gzip with a name", member(a, True), z, 40), ("gzip stored", member(a, level=0), z, 40),
        ("gzip and rubbish after it", member(a) + b"rubbish!", z, None), ("gzip and zeros after it", member(a) + b"\0" * 64, z, 40), ("gzip and half a member", member(a) + member(b)[:-9], z, None), ("gzip cut", member(a)[:-9], z, None),
        ("gzip whose size is wrong", member(a)[:-4] + struct.pack("<I", len(a) + 1), z, None), ("gzip whose size is another member's", member(a + b)[:-4] + struct.pack("<I", len(a)), z, None), ("gzip whose sum is wrong", member(a)[:-8] + b"\1\2\3\4" + member(a)[-4:], z, None),
        ("gzip of many small members", b"".join(member(a[i:i + 50]) for i in range(0, len(a), 50)), z, 40), ("x-gzip", gzip.compress(a), {"content-encoding": "x-gzip"}, 40), ("GZIP in capitals", gzip.compress(a), {"content-encoding": "GZIP"}, 40),
        ("zstd stored", stored(a), s, 40), ("zstd of two frames", stored(a) + stored(b), s, 80), ("zstd of a frame split in two", stored(a[:half]) + stored(a[half:]), s, 40), ("zstd and a skippable frame", stored(a) + skippable, s, 40), ("zstd, a skippable frame first", skippable + stored(a), s, 40),
        ("zstd and rubbish after it", stored(a) + b"rubbish!", s, None), ("zstd cut", stored(a)[:-9], s, None),
        ("a tag longer than it has to be", wide, {}, 40), ("a field nobody knows", framed(99, b"x") + a + varint(77 << 3) + varint(5), {}, 40), ("an empty resource first", framed(n, b"") + a, {}, 40),
        ("identity said", a, {"content-encoding": "identity"}, 40), ("in chunks", a, {"chunks": True}, 40), ("gzip in chunks", member(a) + member(b), {"chunks": True, **z}, 80),
        ("grpc", b"\0" + struct.pack(">I", len(a)) + a, grpc, 40), ("grpc, gzip", b"\1" + struct.pack(">I", len(gzip.compress(a))) + gzip.compress(a), {**grpc, "grpc-encoding": "gzip"}, 40),
        ("grpc, gzip of two members", b"\1" + struct.pack(">I", len(member(a) + member(b))) + member(a) + member(b), {**grpc, "grpc-encoding": "gzip"}, 80), ("grpc of two messages", (b"\0" + struct.pack(">I", len(a)) + a) * 2, grpc, None),
        ("a resource said twice", framed(n, encoded("ResourceLogs", {"resource": SERVICE}) + encoded("ResourceLogs", {"resource": {"attributes": [{"key": b"z", "value": {"int_value": 1}}]}}) + framed(2, framed(2, row("logs", 1)))), {}, 1),
        ("a body said twice", framed(n, framed(2, framed(2, row("logs", 1) + encoded("LogRecord", {"body": {"string_value": b"one"}}) + encoded("LogRecord", {"body": {"string_value": b"two"}})))), {}, 1),
    ]
    text = json.dumps({"resourceLogs": [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "s"}}]}, "scopeLogs": [{"logRecords": [{"timeUnixNano": str(BASE_NS + i), "body": {"stringValue": f"row {i}"}} for i in range(40)]}]}]})
    j = {"content-type": "application/json"}
    out += [("json", text.encode(), j, 40), ("json, gzip of two members", member(text[:300].encode()) + member(text[300:].encode()), {**j, **z}, 40), ("json, the same name twice", (text[:-1] + "," + text[1:]).encode(), j, 80), ("json and a byte order mark", b"\xef\xbb\xbf" + text.encode(), j, 40), ("json, two of them", (text + text).encode(), j, None), ("json, names of the definitions", text.replace("resourceLogs", "resource_logs").replace("scopeLogs", "scope_logs").replace("logRecords", "log_records").encode(), j, 40)]
    return out


def written(programs, name, port, limit):
    """Every way of `ways`, all to one server, one after another: (way, fault, seen)."""
    run = base.make(name)
    server = base.Server(programs, f"{name}-s", port, run, limit=limit, flags=["--commit-interval-secs", "0.05", "--max-batch-age-secs", "0.1", "--max-segment-age-secs", "0.05"])
    if not server.start():
        raise RuntimeError("the server did not start")
    out, total = [], 0
    for way, body, headers, rows in ways():
        headers = dict(headers)
        chunks = [body[i:i + 97] for i in range(0, len(body), 97)] if headers.pop("chunks", False) else None
        grpc = headers.get("content-type") == "application/grpc"
        if grpc:
            # gRPC is spoken over HTTP/2, which this driver has not: the framing alone is what is tried. A refusal is said in trailers, which
            # it does not see: that nothing of two messages is stored is all it can ask.
            status, said = server.send(body, headers, "/opentelemetry.proto.collector.logs.v1.LogsService/Export")
        else:
            status, said = server.send(body, headers, "/v1/logs", chunks=chunks)
        time.sleep(0.02)
        have, end = 0, time.time() + 3
        while time.time() < end:
            have = int((server.metric("siglake_rows_committed") or 0)) - total
            if status == 200 and rows is not None and have >= rows:
                break
            if status != 200 and time.time() > end - 2.6:
                break
            time.sleep(0.02)
        total += have
        if b"taken before" in said:  # the same rows in another writing: known again, said, and stored once
            rows = have
        fault = None
        if not server.program.alive():
            fault = "server ended " + server.program.how()
            server.start()
            total = 0
        elif status == 200 and rows is None and have in ((40,) if grpc else (0, 40)):
            fault = "taken, with bytes left out unsaid"
        elif status == 200 and rows is not None and have != rows:
            fault = "rows acknowledged and not there" if have < rows else "rows there more than once"
        elif isinstance(status, int) and status >= 500 and status != 503:
            fault = f"status {status}"
        elif status != 200 and have:
            fault = "refused, and stored"
        elif status in ("CUT", "TIMEOUT"):
            fault = f"no answer ({status})"
        out.append((way, fault, {"status": status, "rows": have, "of": rows, "said": said[:120].decode(errors="replace")}, body))
    server.stop()
    base.remove(name)
    return out


def plain_table(programs, name, port, rows=1500):
    """A small table of ordinary logs for the drivers that ask. Its address."""
    if not MESSAGES:
        load()
    run = base.make(name)
    server = base.Server(programs, f"{name}-s", port, run, flags=["--commit-interval-secs", "0.1", "--max-batch-age-secs", "0.2", "--max-segment-age-secs", "0.05", "--merge=false"])
    if not server.start():
        raise SystemExit("the server did not start: " + server.program.said())
    words = "alpha beta gamma delta error failed order charge charged Zürich".split()
    rng, sent = random.Random(7), 0
    for k in range(5):
        body = request("logs", {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": b"s%d" % k}}, {"key": b"pid", "value": {"int_value": k}}]}}}, lambda i: row("logs", k * 1000 + i, {"severity_number": 1 + rng.randrange(24), "body": {"string_value": " ".join(rng.choice(words) for _ in range(6)).encode()}, "attributes": [{"key": b"path", "value": {"string_value": b"/a%d" % (i % 9)}}, {"key": b"code", "value": {"int_value": rng.choice((200, 404, 500))}}]}), rows // 5)
        status, _ = server.send(body)
        if status != 200:
            raise SystemExit(f"a plain request got {status}")
        sent += rows // 5
        if server.committed(sent) != sent:
            raise SystemExit("the plain table's rows were not committed")
    server.program.signal(signal.SIGTERM)
    server.program.process.wait(30)
    return server.table


def work(i, args, todo, done):
    while True:
        what = todo.get()
        if what is None:
            break
        case = Case(**what)
        at = time.time()
        try:
            faults, seen = attempt(args.programs, f"{args.label}-{i}", args.port + 2 * i, case, args.limit)
        except Exception as e:
            faults, seen = [], {"driver": repr(e)[:300]}
        seen["seconds"] = round(time.time() - at, 1)
        done.put((what, faults, seen))


def smaller(args, what, fault, most=9):
    """The case made smaller while it still shows the fault."""
    asks = 0
    for key in ("times", "rows", "size"):
        while asks < most and what.get(key, 1) > 1:
            less = dict(what, **{key: what[key] // 2 if key != "times" else what[key] - 1})
            asks += 1
            try:
                faults, _ = attempt(args.programs, f"{args.label}-small", args.port + 80, Case(**less), args.limit)
            except Exception:
                break
            if fault not in faults:
                break
            what = less
    return what


# A build before 1.0.2 has to be told what a table of events can have; one that knows it by itself is asked with its defaults.
EVENTS = [] if os.environ.get("SIGLAKE_FUZZ_EVENTS") == "defaults" else ["--order", "time", "--index", "none"]


def flags_of(sig, times=1):
    return ["--commit-interval-secs", "0.1", "--max-batch-age-secs", "0.5"] + (["--merge-factor", "2"] if times > 1 else []) + (EVENTS if sig == "events" else [])


def counted(programs, name, port, table, sig):
    """The rows a reader finds. None for a table it does not read."""
    if sig == "events":
        return None
    kind = {"traces": "--traces-table", "metrics": "--metrics-table"}.get(SIGNALS[sig][2])
    reader = base.Reader(programs, name, port, {} if kind else {"logs": table}, limit="6G", flags=[kind, f"logs={table}"] if kind else [])
    a = reader.ask("select count(*) as n from logs", seconds=60, whole=True)
    reader.stop()
    return json.loads(a.body)["rows"][0]["n"] if a.status == 200 else f"status {a.status}"


def at_each_worker(programs, name, port, case, workers, limit, waves=1):
    """A case sent `workers` times at once to one server of as many workers: once to be stored, and once more to a server killed
    after its last answer and started again on its log. The faults, and what was seen."""
    sig = case.what["signal"]
    body, rows = next(case.bodies())
    big = len(body) > MOST_BODY
    # A mark in each, for the same request sent again is stored once: a resource without a row.
    marks = [framed(1, framed(1, encoded(levels(sig)[1] and field(levels(sig)[1], "resource")["type"], {"attributes": [{"key": b"copy", "value": {"int_value": k + 1}}]}))) for k in range(workers * waves)]
    with ThreadPoolExecutor(8) as pool:
        bodies = list(pool.map(lambda m: gzip.compress(body + m, 1) if big else body + m, marks))
    faults, seen = [], {}
    for part in ("stored", "started again"):
        run = base.make(name)
        server = base.Server(programs, f"{name}-s", port, run, limit=limit, workers=workers, flags=flags_of(sig), shape=SIGNALS[sig][2])
        if not server.start():
            raise RuntimeError(f"the server did not start: {server.program.said()}")
        got = []
        people = [threading.Thread(target=lambda z=z: got.append(server.send(z, {"content-encoding": "gzip"} if big else None, SIGNALS[sig][3], timeout=240)[0])) for z in bodies]
        for t in people:
            t.start()
        for t in people:
            t.join()
        want = got.count(200) * rows
        twice = server.metric("siglake_sent_twice")
        what = seen[part] = {**({"taken for one sent before": twice} if twice else {}), "taken": got.count(200), "other": sorted({str(g) for g in got if g != 200}), "rows": want}
        if part == "started again":
            if not server.program.alive():
                what["ended before it was killed"] = True
            server.stop()
            if not server.start(120):
                faults.append(f"server ended {server.program.how()} at its start again" if not server.program.alive() else "server not up 120 s after its start")
        have, at, began, there = None, time.time(), time.time(), None
        while server.program.alive() and time.time() - began < 400:  # until all is there, or nothing more has come for a while
            now = server.metric("siglake_rows_committed")
            if now != have:
                have, at = now, time.time()
            if have and have >= want:
                break
            if part == "started again" and time.time() - at > 4:  # what was stored before the kill is not counted again
                there = counted(programs, f"{name}-r", port + 1, server.table, sig)
                if there == want:
                    break
            if time.time() - at > (90 if have else 180) or there is None and part == "started again" and time.time() - at > 20:
                break
            time.sleep(0.1)
        what["committed"], what["seconds"] = have, round(time.time() - began, 1)
        what["gib"] = server.program.alive() and round((server.program.peak() or 0) / base.GIB, 1)
        if not server.program.alive():
            faults.append(f"server ended {server.program.how()} ({part})")
        else:
            there = counted(programs, f"{name}-r", port + 1, server.table, sig)
            if there is None:  # a table no reader takes: what the server finds in it when it starts
                server.program.signal(15)
                server.program.process.wait(120)
                server.stop()
                if server.start(120):
                    with open(f"{run}/server.log", errors="replace") as f:
                        there = int(re.findall(r"at metadata version \d+, (\d+) rows", f.read())[-1])
            what["there"] = there
            if there != want:
                faults.append(f"{there} rows there of {want} acknowledged ({part})")
        server.stop()
    base.remove(name)
    return sorted(set(faults)), seen


def each_worker(args):
    load()
    if args.again:
        with open(args.again) as f:
            whats = [json.loads(line) for line in f if line.strip()]
    else:
        whats = [dict(kind="once", signal="logs", said=[[1, ["resource", "attributes", "value", "string_value"], 1]], size=4096, rows=MOST_ROWS)]
    bad = 0
    for what in whats:
        try:
            faults, seen = at_each_worker(args.programs, f"{args.label}-each", args.port, Case(**what), args.each_worker, args.limit, args.waves)
        except Exception as e:
            faults, seen = ["DRIVER " + repr(e)[:300]], {}
        bad += bool(faults)
        print(json.dumps({"case": Case(**what).name(), "workers": args.each_worker, "limit": args.limit, "faults": faults, **seen}), flush=True)
    print(json.dumps({"cases": len(whats), "with a fault": bad}), flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=30)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--lanes", type=int, default=12)
    p.add_argument("--limit", default="3G")
    p.add_argument("--port", type=int, default=16500)
    p.add_argument("--label", default="requests")
    p.add_argument("--allowed")
    p.add_argument("--again")
    p.add_argument("--only")
    p.add_argument("--signals", help="these alone, with commas between")
    p.add_argument("--wait", type=float, default=60, help="seconds the rows of --again may take to be stored")
    p.add_argument("--each-worker", type=int)
    p.add_argument("--waves", type=int, default=1)
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    if args.each_worker:
        return each_worker(args)
    load()
    if args.again:  # a case, or one on each line
        with open(args.again) as f:
            whats = [json.loads(line) for line in f if line.strip()]
        for what in whats:
            faults, seen = attempt(args.programs, f"{args.label}-again", args.port, Case(**what), args.limit, wait=args.wait)
            print(json.dumps({"case": Case(**what).name(), "limit": args.limit, "faults": faults, **seen}), flush=True)
        return
    started = time.time()
    rng = random.Random(args.seed)
    found = base.Found(args.out, "requests", base.allowed(args.allowed))
    tally = {}
    if not args.only or "written" in args.only:
        for way, fault, seen, body in written(args.programs, f"{args.label}-ways", args.port + 90, args.limit):
            tally["written"] = tally.get("written", 0) + 1
            if fault:
                found.add(f"written: {way}: {fault}", len(body), {"name": way, **seen}, body)
    cases = [c for c in plan(rng) if (not args.only or c.what["kind"] in args.only.split(",")) and (not args.signals or c.what["signal"] in args.signals.split(","))]
    print(json.dumps({"cases": len(cases), "seconds": round(time.time() - started)}), flush=True)
    context = multiprocessing.get_context("fork")
    todo, done = context.Queue(), context.Queue()
    people = [context.Process(target=work, args=(i, args, todo, done), daemon=True) for i in range(args.lanes)]
    for w in people:
        w.start()
    more, extra, out, end, bad, slowest = iter(cases), drawn(rng), 0, started + args.minutes * 60 * 0.9, {}, []
    while True:
        while out < args.lanes + 2 and time.time() < end:
            case = next(more, None) or (next(extra) if not args.only and not args.signals else None)
            if case is None:
                break
            if bad.get(case.group(), 0) >= 2:
                tally["passed over, its field being at fault"] = tally.get("passed over, its field being at fault", 0) + 1
                continue
            todo.put(case.what)
            out += 1
        if not out:
            break
        what, faults, seen = base.heard(done, people)
        out -= 1
        case = Case(**what)
        kind = what["kind"] + (" together" if len(what["said"]) > 1 else "")
        tally[kind] = tally.get(kind, 0) + 1
        if "driver" in seen:
            tally["driver"] = tally.get("driver", 0) + 1
            found.broke(f"{case.name()}: {seen['driver']}")
            print("DRIVER", case.name(), seen["driver"], flush=True)
        if any(not found.is_allowed(f"{case.group()}: {fault}") for fault in faults):
            bad[case.group()] = bad.get(case.group(), 0) + 1
        slowest = sorted(slowest + [(seen.get("seconds", 0), case.name())], reverse=True)[:5]
        for fault in faults:
            found.add(f"{case.group()}: {fault}", what.get("size", 1) * what.get("rows", 1) * what.get("times", 1), {"name": case.name(), "case": what, **seen}, json.dumps(what))
    for _ in people:
        todo.put(None)
    for w in people:
        w.join(30)
    # what is outside the list is made smaller, for as long as there is time
    for group, (size, what, text, times) in sorted(found.groups.items(), key=lambda g: g[1][0]):
        if time.time() > started + args.minutes * 60 or found.is_allowed(group) or not text or "case" not in what:
            continue
        less = smaller(args, what["case"], group.rsplit(": ", 1)[1], 6)
        if less != what["case"]:
            found.groups[group] = (size, dict(what, name=Case(**less).name(), case=less), json.dumps(less), times)
    rows = found.write()
    summary = {"programs": args.programs, "limit": args.limit, "seed": args.seed, "seconds": round(time.time() - started), "cases": dict(sorted(tally.items())), "slowest": slowest, "kinds of fault": len(rows), "outside the list": sum(1 for r in rows if not r["allowed"])}
    with open(f"{args.out}/requests-summary.json", "w") as f:
        json.dump(summary, f, indent=1)
    print(json.dumps(summary), flush=True)
    found.end(tally)


if __name__ == "__main__":
    main()
