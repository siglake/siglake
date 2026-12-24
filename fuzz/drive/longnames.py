"""Requests that each say a long random name of their own once over two thousand late rows, beside ordinary rows: what the
server holds until they are in files, and whether a reader's counts by name and by hour are what was sent.

    python3 longnames.py PROGRAMS OUT [--minutes 20] [--lanes 3] [--only WORDS] [--limit 3G] [--size 9437184] [--times 2]

A file says how many of its rows each name has, so that a count need not read them; a name of megabytes in it is held with
the file. Each case is asked right after its rows are in files, again once the server has put them together (`folds`), and
again after a kill and a start. What a server held is told twice: `anon`, its own memory, by the kernel's count of the
process, looked at a hundred times a second; and `group`, the most its control group was charged with, which counts the
files it wrote as long as the kernel keeps them at hand, and so comes to the limit wherever much is written.
"""
import argparse
import collections
import glob
import gzip
import json
import multiprocessing
import os
import random
import threading
import time

import base
import late
import requests_grown as r
import tablefiles

HOUR, DAY = 3600 * 10 ** 9, 86_400 * 10 ** 9
NOON = late.BASE
KEYS = ("service.name", "host.name", "service.namespace", "service.instance.id", "k8s.pod.name", "deployment.environment.name", "telemetry.sdk.name", "k")


def places():
    """(kind of row, words, level, what the level says for a value)."""
    text = lambda v: {"string_value": v}
    for sig in ("logs", "traces", "gauge", "events"):
        for key in KEYS:
            yield sig, f"the resource's {key}", 1, lambda v, key=key: {"resource": {"attributes": [{"key": key.encode(), "value": text(v)}]}}
        yield sig, "the scope's name", 2, lambda v: {"scope": {"name": v}}
        yield sig, "the scope's version", 2, lambda v: {"scope": {"version": v}}
        yield sig, "the scope's schema", 2, lambda v: {"schema_url": v}
        yield sig, "the resource's schema", 1, lambda v: {"schema_url": v}
        yield sig, "a key of the scope's", 2, lambda v: {"scope": {"attributes": [{"key": v, "value": text(b"v")}]}}
        if sig == "gauge":
            for name in ("name", "description", "unit"):
                yield sig, f"the metric's {name}", 3, lambda v, name=name: {name: v}
    for sig, words, path in (("logs", "the row's severity text", "severity_text"), ("logs", "the row's event name", "event_name"), ("traces", "the span's name", "name"), ("traces", "the span's trace state", "trace_state")):
        yield sig, words, None, lambda v, path=path: {path: v}


def request(sig, level, say, k, size, rng):
    """(the bytes, {(service, scope, hour): rows}) of a request: 2 x 998 late rows under a long name, and 6 x 3,000 of ordinary services."""
    at, path = r.levels(sig), r.SIGNALS[sig][1]
    number, message = r.field(at[-2], path[-1])["number"], at[-1]
    name = "start_time_unix_nano" if sig == "traces" else "time_unix_nano"
    counts, out = collections.Counter(), b""
    metric = {3: {"name": b"m"}} if sig == "gauge" else {}
    for s in range(6):
        above = {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": b"s%d" % s}}]}}, 2: {"scope": {"name": b"app-%d" % (s % 2)}}, **metric}
        inner = []
        for i in range(3000):
            t = NOON + (i * 13 + k) * 10 ** 9
            inner.append(r.framed(number, r.encoded(message, {name: t})))
            counts[f"s{s}", f"app-{s % 2}", t // HOUR] += 1
        out += late.under(sig, above, b"".join(inner))
    value = late.text(rng, "drawn", size)
    above, own = dict(metric), {}
    if level is None:
        own = say(value)
    else:
        above[level] = r.merged(above.get(level, {}), say(value))
    said = above.get(1, {}).get("resource", {}).get("attributes", [{}])[0]
    service = value.decode() if said.get("key") == b"service.name" else None
    scope = value.decode() if above.get(2, {}).get("scope", {}).get("name") else None
    inner = []
    for back in (3, 4):
        for i in range(998 if level else 6):
            t = NOON - back * DAY + (i * 40 + k) * 10 ** 9
            inner.append(r.framed(number, r.encoded(message, {name: t, **own})))
            counts[service, scope, t // HOUR] += 1
    return out + late.under(sig, above, b"".join(inner)), counts


def short(x):
    return x if x is None or len(x) < 100 else f"{x[:24]}..{len(x)}"


def ask(args, name, port, table, sig, want, how):
    """The counts by service, scope and hour, as a reader gives them against those sent: the faults."""
    if sig == "events" or args.no_ask:
        return []
    kind = {"traces": "--traces-table", "metrics": "--metrics-table"}.get(r.SIGNALS[sig][2])
    reader = base.Reader(args.programs, name, port, {} if kind else {"logs": table}, limit="6G", flags=[kind, f"logs={table}"] if kind else [])
    columns = json.loads(reader.ask("describe logs", seconds=30, whole=True).body)["rows"]
    at = next(c["column_name"] for c in columns if c["data_type"].startswith("Timestamp"))
    hour, faults = f"date_trunc('hour', {at})", []
    empty = lambda x: x or None  # a name that was not said is a null or an empty text
    for words, sql, of in (
        ("by service", "select service_name as a, count(*) as n from logs group by 1", lambda s, c, h: (empty(s),)),
        ("by scope", "select scope_name as a, count(*) as n from logs group by 1", lambda s, c, h: (empty(c),)),
        ("by hour", f"select cast({hour} as bigint) as a, count(*) as n from logs group by 1", lambda s, c, h: (h,)),
        ("by service and hour", f"select service_name as a, cast({hour} as bigint) as b, count(*) as n from logs group by 1, 2", lambda s, c, h: (empty(s), h)),
        ("of one service", "select 's1' as a, count(*) as n from logs where service_name = 's1'", None),
        ("in all", "select count(*) as n from logs", lambda s, c, h: ()),
    ):
        a = reader.ask(sql, seconds=90, whole=True)
        if a.status != 200:
            faults.append(f"count {words}: status {a.status} {a.body[:80].decode(errors='replace')} ({how})")
            if a.status == "ENDED":
                reader.again()
            continue
        sent, have = collections.Counter(), collections.Counter()
        for (s, c, h), n in want.items():
            if of is None:
                sent["s1"] += n * (s == "s1")
            else:
                sent[of(s, c, h)] += n
        for row in json.loads(a.body)["rows"]:
            if of is None:
                have["s1"] += row["n"]
                continue
            key = []
            if words != "in all":
                x = row.get("a")
                key.append(int(x) // (HOUR if int(x) > 1e17 else HOUR // 1000 if int(x) > 1e14 else 1) if words == "by hour" else empty(x))
            if words == "by service and hour":
                key.append(int(row["b"]) // (HOUR if int(row["b"]) > 1e17 else HOUR // 1000))
            have[tuple(key)] += row["n"]
        if sent != have:
            off = {str(tuple(short(x) if isinstance(x, str) else x for x in (k if isinstance(k, tuple) else (k,)))): (have[k], sent[k]) for k in list(sent.keys() | have.keys()) if sent[k] != have[k]}
            faults.append(f"count {words} is not what was sent ({how})")
            faults.append(f"  {words}: {json.dumps(dict(list(off.items())[:3]))[:300]}")
    reader.stop()
    return faults


class Held:
    """What a server held: its own memory at the most, and its group's charge."""

    def __init__(self):
        self.server, self.anon, self.group, self.over = None, 0, 0, False
        threading.Thread(target=self.look, daemon=True).start()

    def now(self):
        try:
            with open(f"/proc/{self.server.program.pid}/status") as f:
                return next(int(line.split()[1]) >> 10 for line in f if line.startswith("RssAnon"))
        except (OSError, StopIteration, AttributeError, TypeError):
            return 0

    def look(self):
        while not self.over:
            self.anon = max(self.anon, self.now())
            try:
                self.group = max(self.group, int(self.server.program._read("memory.peak").strip() or 0) >> 20)
            except AttributeError:
                pass
            time.sleep(0.01)


def attempt(args, name, port, sig, words):
    r.load()
    _, _, level, say = next(p for p in places() if p[:2] == (sig, words))
    size = args.size if level else args.size // 6
    faults, seen = [], {}
    for part in ("left alone", "killed"):
        rng, want, run = random.Random(f"{sig} {words}"), collections.Counter(), base.make(name)
        flags = ["--commit-interval-secs", "0.2", "--max-batch-age-secs", "2", "--merge-quiet-secs", "2", "--merge-fold-day-rows", "0", "--merge-old-after-secs", "1", "--scratch-dir", f"{run}/scratch"]
        os.makedirs(f"{run}/scratch")
        server = base.Server(args.programs, f"{name}-s", port, run, limit=args.limit, flags=late.known(args.programs, flags), shape=r.SIGNALS[sig][2])
        server.quiet = 2
        held, what = Held(), {}
        held.server, seen[part] = server, what
        if not server.start(30):
            raise RuntimeError("the server did not start: " + server.program.said())
        for k in range(args.times):
            body, counts = request(sig, level, say, k, size, rng)
            status, said = server.send(gzip.compress(body, 1), {"content-encoding": "gzip"}, r.SIGNALS[sig][3])
            if status != 200:
                faults.append(f"a request got {status} {said[:80]!r}")
            else:
                want += counts
        total, table = sum(want.values()), server.table[7:]
        if part == "killed":
            time.sleep(random.Random(name + words).random() * 6)
            server.stop()
            what["unnamed files left MiB"] = sum(os.path.getsize(p) for p in glob.glob(f"{table}/data/*")) >> 20
            if not server.start(60):
                faults.append("the server does not start after a kill")
        rows = lambda: (tablefiles.looked_at(table).get("rows") or 0) if os.path.isdir(f"{table}/metadata") else 0
        began, end = time.time(), time.time() + args.wait
        while time.time() < end and server.program.alive() and rows() < total:
            time.sleep(0.2)
        what["in files after"], what["anon MiB"] = round(time.time() - began, 1), held.anon
        if not server.program.alive():
            again = sum(1 for _ in range(2) if server.start(60) and [time.sleep(0.3) for _ in iter(lambda: server.program.alive() and rows() < total, False)] is not None and not server.program.alive())
            faults.append(f"server ended {part}, and at {again} starts of 2")
        elif rows() != total:
            faults.append(f"{rows()} rows in files of {total} ({part})")
        else:
            f = tablefiles.looked_at(table)
            what["files"], what["late files"] = f["files"], f["late files"]
            faults += ask(args, f"{name}-r", port + 1, server.table, sig, want, f"{part}, as stored")
            held.anon = held.now()
            end = time.time() + args.folded
            while time.time() < end and server.program.alive() and not (server.metric("siglake_folds") or server.metric("siglake_folds_left")):
                time.sleep(0.2)
            how = late.at_rest(server, "all", args.wait) if server.program.alive() else "ended"
            f = tablefiles.looked_at(table)
            what["folds"], what["left"], what["files then"], what["folded"], what["anon MiB then"], what["anon MiB at rest"] = server.metric("siglake_folds"), server.metric("siglake_folds_left"), f["files"], f["folded"], held.anon, held.now()
            if how == "ended":
                faults.append(f"server ended as it put rows together ({part})")
            elif how == "never":
                faults.append(f"not at rest after {args.wait:.0f} s ({part})")
            faults += [str(x)[:200] for x in f["amiss"]]
            if f["rows"] != total:
                faults.append(f"{f['rows']} rows of {total} once put together ({part})")
            faults += ask(args, f"{name}-r", port + 1, server.table, sig, want, f"{part}, put together")
        what["group MiB"] = held.group
        held.over = True
        server.stop()
        base.remove(name)
    return faults, seen


def work(args, k, todo, done):
    for sig, words in iter(todo.get, None):
        at = time.time()
        try:
            faults, seen = attempt(args, f"{args.label}-{k}", args.port + 2 * k, sig, words)
        except Exception as e:
            faults, seen = [], {"driver": repr(e)[:300]}
            for program in list(base.Capped.running):
                program.stop()
        done.put((sig, words, faults, dict(seen, took=round(time.time() - at, 1))))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=20)
    p.add_argument("--lanes", type=int, default=3)
    p.add_argument("--limit", default="3G")
    p.add_argument("--size", type=int, default=9 << 20)
    p.add_argument("--times", type=int, default=2)
    p.add_argument("--wait", type=float, default=240)
    p.add_argument("--folded", type=float, default=40, help="seconds to wait for rows to be put together")
    p.add_argument("--port", type=int, default=32000)
    p.add_argument("--label", default="longnames")
    p.add_argument("--only", help="a part of the kind and the place")
    p.add_argument("--no-ask", action="store_true", help="look at the server and its files alone: a name past 8 MiB stands in every row, and a reader has 18 GB a request to read")
    args = p.parse_args()
    r.load()
    os.makedirs(args.out, exist_ok=True)
    todos = [p[:2] for p in places() if not args.only or args.only in " ".join(p[:2])]
    context = multiprocessing.get_context("fork")
    todo, done = context.Queue(), context.Queue()
    crew = [context.Process(target=work, args=(args, k, todo, done), daemon=True) for k in range(args.lanes)]
    for c in crew:
        c.start()
    end, out, left, kinds, count, found = time.time() + args.minutes * 60, 0, iter(todos), collections.Counter(), 0, base.Found(args.out, "longnames")
    while True:
        while out < args.lanes and time.time() < end:
            w = next(left, None)
            if w is None:
                break
            todo.put(w)
            out += 1
        if not out:
            break
        sig, words, faults, seen = base.heard(done, crew)
        out, count = out - 1, count + 1
        print(json.dumps({"case": f"{sig}, {words}", "faults": faults, **seen}), flush=True)
        if "driver" in seen:
            found.broke(seen["driver"])
        for x in faults:
            if not x.startswith("  "):
                kinds[x] += 1
                found.add(f"{sig}, {words}: {x}", args.size, {"faults": faults, **seen}, json.dumps([sig, words]))
    for _ in crew:
        todo.put(None)
    found.write()
    print(json.dumps({"cases": count, "of": len(todos), "kinds of fault": kinds}), flush=True)
    found.end(count)


if __name__ == "__main__":
    main()
