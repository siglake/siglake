#!/usr/bin/env python3
"""reader_limits_check.py <label> <workspace> <siglake> <work dir> <out.jsonl>

What a reader does under a question that uses every processor, asked of the
program itself (scripts/reader_limits_check.sh makes the workspace and its
table of spans, and says what is checked). Each part starts a reader of its
own, as `<siglake> query`, so that what one part leaves behind is not
measured by the next; a reader that does not come to rest is killed and the
part says so. The release is the one the reader's own program says, which
is beside <siglake>.

The line appended to <out.jsonl> has "same" true when everything was within
the bounds written here, and each part's figures whether it was or not.
"""
import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time

label, workspace, program, work, out_path = sys.argv[1:6]
# The reader's own program, which `siglake query` becomes: beside the one command.
readers_program = os.path.join(os.path.dirname(program), "siglake-query")

# The bounds. A health or metrics request answered within PROBE_MOST while a
# question has every processor; a limit told no later than TOLD_LATE_MOST
# after it was due; the processors given back within GIVEN_BACK_MOST of the
# limit being told or the asker going; another asker's small question
# answered within OTHERS_MOST meanwhile. A question in a step over rows it
# holds in memory is not ended before the step is: such a step ends within
# HELD_MOST, which is what was measured with room to spare (3.4 s the rows
# of an order, 2.5 s the groups, 0.25 s a join's table, on 16 processors)
# and not a promise the reader makes. A window over rows in order is ended
# within WINDOW_MOST: its order was one step of eleven seconds, and is not.
PROBE_MOST = float(os.environ.get("PROBE_MOST", 0.25))
TOLD_LATE_MOST = float(os.environ.get("TOLD_LATE_MOST", 0.3))
GIVEN_BACK_MOST = float(os.environ.get("GIVEN_BACK_MOST", 0.5))
OTHERS_MOST = float(os.environ.get("OTHERS_MOST", 2.0))
HELD_MOST = float(os.environ.get("HELD_MOST", 10))
WINDOW_MOST = float(os.environ.get("WINDOW_MOST", 1.0))
HELD_AT = [float(part) for part in os.environ.get("HELD_AT", "0.2,0.4,0.6,0.8").split(",")]
# How long a part waits for a reader to come to rest before it kills it.
GIVE_UP = float(os.environ.get("GIVE_UP", 60))
CROSS = int(os.environ.get("CROSS_ROWS", 60000))
TICK = os.sysconf("SC_CLK_TCK")
CORES = os.cpu_count() or 1

traces = f"{workspace}.traces"
# A sum over a cross join: every processor for about ten seconds, and one row at the end.
heavy = f"select sum(a.duration_ns % 7) as n from {traces} a cross join (select 1 as one from {traces} limit {CROSS}) b"
# The same rows given as they are made: an answer that does not end in time.
flood = f"select a.duration_ns as d from {traces} a cross join (select 1 as one from {traces} limit {CROSS}) b"
# A join with nothing to join by but a pattern: 200,000 rows against every span, and no row passes.
loop = f"select count(*) as n from (select span_name as s from {traces} limit 200000) a join {traces} b on a.s like '%' || b.span_name || '%zz'"
# A join by a column of few values and a pattern besides: each span meets every row of its kind, and no pair passes.
skew = f"select count(*) as n from (select span_kind as k, span_name as s from {traces} limit 200000) a join {traces} b on a.k = b.span_kind and a.s like '%' || b.span_name || '%zz'"
small = f"select span_kind, count(*) as n from {traces} group by span_kind order by span_kind"
# Questions whose long steps are over rows held in memory, of rows SQL makes: a sum over the whole of each of two
# windows, the rows past the ten millionth in an order, as many groups as a tenth of the rows, and a join of every
# row with its like.
held_questions = {
    "held_window": "select max(s) as n from (select sum(value) over (partition by value % 2 order by value % 1000003 rows between unbounded preceding and unbounded following) as s from generate_series(1, 240000000))",
    "held_sort": "select max(value) as n from (select value from generate_series(1, 20000000) order by value % 1000003, value limit 10 offset 10000000)",
    "held_groups": "select count(*) as n, max(c) as m from (select value % 200000000 as k, count(*) as c from generate_series(1, 2000000000) group by 1)",
    "held_build": "select count(*) as n from generate_series(1, 150000000) a join generate_series(1, 150000000) b on a.value = b.value",
}

items = []
figures = {}


def item(what, ok, **said):
    items.append({"what": what, "ok": bool(ok), **said})
    print(("ok   " if ok else "NOT  ") + what + " " + json.dumps(said), flush=True)


class Reader:
    """A reader started here, answering on its own port."""

    ports = iter(range(7390, 7460))

    def __init__(self, name, *more):
        self.name, self.port = name, next(Reader.ports)
        self.log = open(f"{work}/reader.{name}.log", "wb")
        self.proc = subprocess.Popen([program, "query", "--listen", f"127.0.0.1:{self.port}", *more], stdout=self.log, stderr=subprocess.STDOUT)
        self.pid = self.proc.pid
        until = time.monotonic() + 60
        while time.monotonic() < until:
            try:
                if self.get("/readyz", 2)[0] == 200:
                    return
            except OSError:
                pass
            time.sleep(0.05)
        raise SystemExit(f"the reader {name} was not ready in a minute: see {self.log.name}")

    def get(self, path, timeout=30):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try:
            conn.request("GET", path)
            reply = conn.getresponse()
            return reply.status, reply.read().decode("utf-8", "replace")
        finally:
            conn.close()

    def ask(self, body, accept=None, timeout=600, token=None, path="/api/v1/sql"):
        """(status, the reply's text or the last of a long one, seconds to its last byte)."""
        headers = {"content-type": "application/json"}
        if accept:
            headers["accept"] = accept
        if token:
            headers["authorization"] = f"Bearer {token}"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        began = time.monotonic()
        try:
            conn.request("POST", path, json.dumps(body), headers)
            reply = conn.getresponse()
            # A long reply is taken as it comes and let go of, but for its end.
            text, self.taken_bytes = b"", 0
            while True:
                part = reply.read(1 << 20)
                if not part:
                    break
                self.taken_bytes += len(part)
                text = (text + part)[-(1 << 16):]
            took = time.monotonic() - began
            return reply.status, text.decode("utf-8", "replace"), took
        except (OSError, http.client.HTTPException) as err:
            return 0, f"{type(err).__name__}: {err}", time.monotonic() - began
        finally:
            conn.close()

    def send_and_go(self, body, accept, after):
        """Ask, and close the connection `after` seconds later without reading a byte more than came. The time it was closed."""
        said = json.dumps(body).encode()
        head = f"POST /api/v1/sql HTTP/1.1\r\nhost: 127.0.0.1\r\ncontent-type: application/json\r\ncontent-length: {len(said)}\r\n"
        if accept:
            head += f"accept: {accept}\r\n"
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=10)
        sock.sendall(head.encode() + b"\r\n" + said)
        time.sleep(after)
        sock.close()
        return time.monotonic()

    def cpu(self):
        with open(f"/proc/{self.pid}/stat") as stat:
            fields = stat.read().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / TICK

    def under_way(self):
        try:
            for line in self.get("/metrics", 5)[1].splitlines():
                if line.startswith("siglake_query_questions_under_way "):
                    return int(float(line.split()[1]))
        except OSError:
            pass
        return None

    def given_back(self, since, give_up=None):
        """Seconds from `since` until the reader uses less than half a processor, looked at each 50 ms over 200 ms; None if not
        within give_up. And the processor seconds it used from the first look, a moment after `since`, to then."""
        give_up = GIVE_UP if give_up is None else give_up
        seen = [(time.monotonic(), self.cpu())]
        first = seen[0][1]
        while time.monotonic() - since < give_up:
            time.sleep(0.05)
            seen.append((time.monotonic(), self.cpu()))
            seen = [one for one in seen if seen[-1][0] - one[0] <= 0.25]
            (t0, c0), (t1, c1) = seen[0], seen[-1]
            if t1 - t0 >= 0.15 and (c1 - c0) / (t1 - t0) < 0.5:
                self.used_after = round(c0 - first, 2)
                return round(max(t0 - since, 0.0), 2)
        self.used_after = round(seen[-1][1] - first, 2)
        return None

    def ended(self, since, give_up=None):
        """Seconds from `since` until the reader says no question is under way; None if not within give_up."""
        give_up = GIVE_UP if give_up is None else give_up
        while time.monotonic() - since < give_up:
            if self.under_way() == 0:
                return round(time.monotonic() - since, 2)
            time.sleep(0.05)
        return None

    def end(self):
        """Told to end; killed if it has not ended in five seconds. Whether it had to be killed."""
        self.proc.send_signal(signal.SIGTERM)
        try:
            self.proc.wait(5)
            killed = False
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
            killed = True
        self.log.close()
        return killed


class Probes:
    """Health and metrics asked again and again from a thread of its own, and how long each answer took."""

    def __init__(self, reader, paths=("/readyz", "/metrics")):
        self.reader, self.paths, self.took, self.stop = reader, paths, [], threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        n = 0
        while not self.stop.is_set():
            path = self.paths[n % len(self.paths)]
            n += 1
            began = time.monotonic()
            try:
                status = self.reader.get(path, 120)[0]
            except OSError:
                status = 0
            self.took.append((path, status, time.monotonic() - began))
            time.sleep(0.02)

    def end(self):
        self.stop.set()
        self.thread.join(130)
        slowest = {path: round(max((took for p, _, took in self.took if p == path), default=0.0), 3) for path in self.paths}
        return {"asked": len(self.took), "not_200": sum(1 for _, status, _ in self.took if status != 200), "slowest_s": slowest}


class Others:
    """Another asker's small question asked again and again meanwhile."""

    def __init__(self, reader, query):
        self.reader, self.query, self.took, self.stop = reader, query, [], threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        while not self.stop.is_set():
            status, _, took = self.reader.ask({"query": self.query}, timeout=120)
            self.took.append((status, took))
            time.sleep(0.05)

    def end(self):
        self.stop.set()
        self.thread.join(130)
        return {"asked": len(self.took), "not_200": sum(1 for status, _ in self.took if status != 200), "slowest_s": round(max((took for _, took in self.took), default=0.0), 3)}


def kind(text):
    try:
        return json.loads(text.strip().splitlines()[-1]).get("kind")
    except (ValueError, IndexError, AttributeError):
        return None


def rest(reader, what):
    """The reader at the end of a part: at rest, or killed and said so."""
    idle = reader.given_back(time.monotonic(), 2.0)
    killed = reader.end()
    if idle is None or killed:
        item(f"{what}: the reader came to rest by itself", False, at_rest_within_2s=idle is not None, had_to_be_killed=killed)


def answerable():
    """Health and metrics while a question has every processor, and the question alone."""
    reader = Reader("answerable")
    status, text, alone = reader.ask({"query": heavy})
    figures["heavy_alone_s"] = round(alone, 2)
    item("the heavy question is answered alone", status == 200, status=status, seconds=round(alone, 2), said=text[:120])
    status, text, quick = reader.ask({"query": small})
    figures["small_alone_s"] = round(quick, 3)
    probes = Probes(reader)
    status, text, took = reader.ask({"query": heavy})
    said = probes.end()
    figures["probes_under_heavy"] = {**said, "heavy_s": round(took, 2)}
    item("health and metrics answer while a question has every processor", status == 200 and said["not_200"] == 0 and max(said["slowest_s"].values()) <= PROBE_MOST, most_s=PROBE_MOST, **said)
    others = Others(reader, small)
    status, text, took = reader.ask({"query": heavy})
    said = others.end()
    figures["others_under_heavy"] = {**said, "heavy_s": round(took, 2), "alone_s": round(quick, 3)}
    item("another asker's small question is answered meanwhile", status == 200 and said["not_200"] == 0 and said["slowest_s"] <= OTHERS_MOST, most_s=OTHERS_MOST, **said)
    rest(reader, "answerable")


def limit(name, query, accept, wanted_status, more=(), body_more=None, limit_s=2.0):
    """A question given two seconds: when it is told, and when its processors are given back."""
    reader = Reader(name, *more)
    body = {"query": query, **(body_more or {})}
    if not more:
        body["timeout_ms"] = int(limit_s * 1000)
    probes = Probes(reader)
    status, text, took = reader.ask(body, accept, timeout=GIVE_UP + limit_s)
    told = time.monotonic()
    back = reader.given_back(told)
    ended = reader.ended(told, 5.0)
    said = probes.end()
    figures[name] = {"limit_s": limit_s, "status": status, "kind": kind(text), "told_after_s": round(took, 2), "given_back_after_s": back, "processor_s_after": reader.used_after, "none_under_way_after_s": ended, "reply_bytes": reader.taken_bytes, "probes": said}
    item(f"{name}: the limit is told when it is due", status == wanted_status and kind(text) == "time" and limit_s - 0.05 <= took <= limit_s + TOLD_LATE_MOST, status=status, kind=kind(text), told_after_s=round(took, 2), due_s=limit_s, late_most_s=TOLD_LATE_MOST)
    item(f"{name}: its processors are given back", back is not None and back <= GIVEN_BACK_MOST and ended is not None, given_back_after_s=back, most_s=GIVEN_BACK_MOST, processor_s_after=reader.used_after, none_under_way_after_s=ended)
    item(f"{name}: health and metrics answered meanwhile", said["not_200"] == 0 and max(said["slowest_s"].values()) <= PROBE_MOST, most_s=PROBE_MOST, **said)
    rest(reader, name)


def gone(name, query, accept, after=1.0):
    """An asker who closes the connection: when the question ends and its processors are given back."""
    reader = Reader(name)
    closed = reader.send_and_go({"query": query}, accept, after)
    back = reader.given_back(closed)
    ended = reader.ended(closed, 5.0 if back is not None else 1.0)
    figures[name] = {"closed_after_s": after, "given_back_after_s": back, "processor_s_after": reader.used_after, "none_under_way_after_s": ended}
    item(f"{name}: a question whose asker has gone is ended", back is not None and back <= GIVEN_BACK_MOST and ended is not None, given_back_after_s=back, most_s=GIVEN_BACK_MOST, processor_s_after=reader.used_after, none_under_way_after_s=ended)
    rest(reader, name)


def held(name):
    """A question whose long steps are over rows it holds: given limits that pass at several points of it, when each
    is told, and how long the step then under way goes on. The limit is told when it is due whatever the step."""
    query = held_questions[name]
    reader = Reader(name)
    status, text, alone = reader.ask({"query": query, "timeout_ms": int(GIVE_UP * 1000)}, None, timeout=GIVE_UP + 5)
    item(f"{name}: is answered alone", status == 200, status=status, seconds=round(alone, 2), said=text[:120])
    probes = Probes(reader)
    turns = []
    for part in HELD_AT if status == 200 else []:
        limit_s = round(max(alone * part, 0.2), 2)
        status, text, took = reader.ask({"query": query, "timeout_ms": int(limit_s * 1000)}, None, timeout=GIVE_UP + limit_s)
        told = time.monotonic()
        back = reader.given_back(told)
        ended = reader.ended(told, HELD_MOST)
        turns.append({"limit_s": limit_s, "status": status, "kind": kind(text), "told_late_s": round(took - limit_s, 2), "given_back_after_s": back, "processor_s_after": reader.used_after, "none_under_way_after_s": ended})
    said = probes.end()
    figures[name] = {"alone_s": round(alone, 2), "turns": turns, "probes": said}
    late = [turn["told_late_s"] for turn in turns]
    back = [turn["given_back_after_s"] for turn in turns]
    most = WINDOW_MOST if name == "held_window" else HELD_MOST
    item(f"{name}: each limit is told when it is due", bool(turns) and all(turn["status"] == 504 and turn["kind"] == "time" and -0.05 <= turn["told_late_s"] <= TOLD_LATE_MOST for turn in turns), limits_s=[turn["limit_s"] for turn in turns], told_late_s=late, late_most_s=TOLD_LATE_MOST)
    item(f"{name}: its processors are given back when the step under way ends", bool(turns) and all(one is not None and one <= most for one in back) and all(turn["none_under_way_after_s"] is not None for turn in turns), given_back_after_s=back, most_s=most, processor_s_after=[turn["processor_s_after"] for turn in turns])
    item(f"{name}: health and metrics answered meanwhile", said["not_200"] == 0 and max(said["slowest_s"].values()) <= PROBE_MOST, most_s=PROBE_MOST, **said)
    rest(reader, name)


def others_under_loop():
    """Another asker's question while the join by a pattern is under way, and after its asker has gone."""
    reader = Reader("others")
    asking = threading.Thread(target=lambda: reader.ask({"query": loop, "timeout_ms": 8000}, timeout=GIVE_UP + 8), daemon=True)
    probes, others = Probes(reader), Others(reader, small)
    asking.start()
    asking.join(GIVE_UP + 10)
    said, asked = probes.end(), others.end()
    figures["others_under_loop"] = {"probes": said, "others": asked}
    item("under the join by a pattern: health and metrics answer", said["not_200"] == 0 and max(said["slowest_s"].values()) <= PROBE_MOST, most_s=PROBE_MOST, **said)
    item("under the join by a pattern: another asker's small question is answered", asked["asked"] > 0 and asked["not_200"] == 0 and asked["slowest_s"] <= OTHERS_MOST, most_s=OTHERS_MOST, **asked)
    rest(reader, "others")


def small_things():
    """A token that may only send; a table that is not there; the release told."""
    token = lambda name: open(f"{work}/token.{name}").read().strip()
    reader = Reader("tokens", "--tokens", f"{work}/tokens.json")
    for name, query in (("a question of no table", "select 1 as one"), ("a question of rows SQL makes", "select count(*) as n from generate_series(1, 10)")):
        status, text, _ = reader.ask({"query": query}, token=token("sender"))
        item(f"a token that may only send is refused {name}", status == 403 and kind(text) == "token", status=status, said=text[:160])
        status, text, _ = reader.ask({"query": query}, token=token("asker"))
        item(f"a token that may ask is answered {name}", status == 200, status=status, said=text[:160])
    status, text, _ = reader.ask({"query": f"select count(*) as n from {traces}"}, token=token("asker"))
    item("a token that may ask is answered of its workspace", status == 200, status=status, said=text[:160])
    status, text, _ = reader.ask({"query": f"select count(*) as n from {workspace}.not_there"}, token=token("asker"))
    item("a table that is not there has a kind of its own", status == 404 and kind(text) == "table", status=status, said=text[:200])
    status, text, _ = reader.ask({"query": f"select count(*) as n from {workspace}.not_there"}, "application/x-ndjson", token=token("asker"))
    item("and so it has for an answer in lines", status == 404 and kind(text) == "table", status=status, said=text[:200])
    status, text, _ = reader.ask({"query": "select nothing_there from generate_series(1, 2)"}, token=token("asker"))
    item("a column that is not there is a question's fault as before", status == 400 and kind(text) == "question", status=status, said=text[:200])
    status, text = reader.get("/api/v1/version")
    try:
        said = json.loads(text)
    except ValueError:
        said = {}
    version = subprocess.run([readers_program, "--version"], capture_output=True, text=True).stdout.strip()
    figures["version"] = {"program": version, "api": said}
    item("the release is told by the API", status == 200 and bool(said.get("version")) and said.get("version", "x") in version and "commit" in said, status=status, said=text[:200], program=version)
    rest(reader, "tokens")


parts = {
    "answerable": answerable,
    "limit_whole": lambda: limit("limit_whole", heavy, None, 504),
    "limit_lines": lambda: limit("limit_lines", heavy, "application/x-ndjson", 504),
    "limit_flood": lambda: limit("limit_flood", flood, "application/x-ndjson", 200),
    "limit_loop": lambda: limit("limit_loop", loop, None, 504),
    "limit_skew": lambda: limit("limit_skew", skew, "application/x-ndjson", 504),
    "limit_own": lambda: limit("limit_own", loop, None, 504, more=("--max-seconds", "3"), limit_s=3.0),
    "gone_whole": lambda: gone("gone_whole", heavy, None),
    "gone_lines": lambda: gone("gone_lines", heavy, "application/x-ndjson"),
    "gone_flood": lambda: gone("gone_flood", flood, "application/x-ndjson"),
    "gone_loop": lambda: gone("gone_loop", loop, None),
    "gone_skew": lambda: gone("gone_skew", skew, None),
    "held_window": lambda: held("held_window"),
    "held_sort": lambda: held("held_sort"),
    "held_groups": lambda: held("held_groups"),
    "held_build": lambda: held("held_build"),
    "others": others_under_loop,
    "small_things": small_things,
}
wanted = [part for part in os.environ.get("PARTS", "").split(",") if part] or list(parts)
for part in wanted:
    print(f"--- {part} {time.strftime('%H:%M:%S', time.gmtime())}", flush=True)
    parts[part]()

version = subprocess.run([readers_program, "--version"], capture_output=True, text=True).stdout.strip()
line = {
    "label": label, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "program": version, "cores": CORES, "parts": wanted,
    "bounds": {"probe_most_s": PROBE_MOST, "told_late_most_s": TOLD_LATE_MOST, "given_back_most_s": GIVEN_BACK_MOST, "held_most_s": HELD_MOST, "window_most_s": WINDOW_MOST, "others_most_s": OTHERS_MOST, "give_up_s": GIVE_UP},
    "items": len(items), "not_ok": [one for one in items if not one["ok"]], "figures": figures,
    "same": bool(items) and all(one["ok"] for one in items),
}
with open(out_path, "a") as file:
    file.write(json.dumps(line) + "\n")
with open(f"{work}/items.jsonl", "w") as file:
    for one in items:
        file.write(json.dumps(one) + "\n")
print(json.dumps({key: value for key, value in line.items() if key != "figures"})[:3000])
