"""Rows that come days late, under long values that a request says once: stored, put together once the table is quiet, killed, started again.

    python3 late.py PROGRAMS OUT [--minutes 30] [--lanes 4] [--limit 3G] [--seed 1] [--only defaults] [--again FILE]

A batch's rows of a day that holds under a twentieth of them go to a file of late rows. Where a table has enough of those a
day, the files of several days are written again once no rows have come for a while, each day's rows by themselves, and
rows that wait for that are on the scratch disk or in memory, where a value said once for a million rows may be there a
million times. By its defaults a server does so with files of five million late rows; the cases beside those of the defaults
are told a smaller size, or that a file is old after a second. Nothing a sender sees tells of it: the requests are small and were all acknowledged. So a case sends its
requests close together, waits past the quiet time and until the server has been at rest, and looks at its memory, its
scratch space and its files' rows; then the same is done with a server killed while it puts rows together, and started
again twice. A fault is a server that ends, a start that ends, a row lost or doubled or moved to another day (each has a time of its own), a value of
another length, more than `--scratch-most` GiB put by, and a server that never comes to rest.
"""
import argparse
import gzip
import json
import multiprocessing
import os
import random
import re
import subprocess
import threading
import time

import base
import requests_grown as r

DAY = 86_400_000_000_000
BASE = 1_760_054_400_000_000_000 // DAY * DAY + DAY // 2  # noon of a day
WHERE = {  # what is said once: the level, the field, and the column that gives it back
    "a resource's attribute": (1, ["resource", "attributes", "value", "string_value"], "resource_attributes['k']"),
    "a scope's attribute": (2, ["scope", "attributes", "value", "string_value"], "scope_attributes['k']"),
    "a scope's name": (2, ["scope", "name"], "scope_name"),
    "a resource's schema": (1, ["schema_url"], "resource_schema_url"),
    "a scope's version": (2, ["scope", "version"], "scope_version"),
    "a scope's schema": (2, ["schema_url"], "scope_schema_url"),
    "a service's name": (1, ["resource", "attributes", "value", "string_value"], "service_name"),
    "a metric's name": (3, ["name"], None),
    "a metric's description": (3, ["description"], None),
    "a metric's unit": (3, ["unit"], None),
}
DEFAULTS = {"signal": "logs", "where": "a resource's attribute", "text": "drawn", "size": 1 << 20, "rows": 1 << 20, "times": 48, "days": 2, "share": 0.0499, "long": 1, "defaults": True}


def text(rng, kind, size):
    """A text no compressor makes much of, or one that packs to nothing."""
    return (b"%0*x" % (size, rng.getrandbits(4 * size)))[:size] if kind == "drawn" else b"a" * size


def under(sig, above, inner):
    """The rows encoded in `inner` in a resource and a scope of their own, which say what `above` has for them."""
    at = r.levels(sig)
    for level in range(len(at) - 2, 0, -1):
        inner = r.framed(r.field(at[level - 1], r.SIGNALS[sig][1][level - 1])["number"], r.encoded(at[level], above.get(level, {})) + inner)
    return inner


def bodies(w):
    """The requests of a case, packed: [(the bytes, how many they are, {day: (its rows, the sum of their nanoseconds past noon)})]."""
    rng = random.Random(json.dumps(w, sort_keys=True))
    rows, out = w["rows"], []
    late = max(1, int(rows * w["share"]))
    for k in range(w["times"]):
        value = text(rng, w["text"], w["size"] if k >= w["times"] - w.get("long", w["times"]) else 8)
        above, plain = {}, {3: {}} if w["signal"] == "gauge" else {}
        if w["where"] == "every late row":  # one text said in each late row, as a repeated attribute is
            own = {"attributes": [{"key": b"k", "value": {"string_value": value}}]}
        else:
            level, path, _ = WHERE[w["where"]]
            said = r.said_at(r.levels(w["signal"])[level], path, value)
            if w["where"] == "a service's name":
                said["resource"]["attributes"][0]["key"] = b"service.name"
            above[level] = r.merged(above.get(level, {}), said)
            own = {}
        name = "start_time_unix_nano" if w["signal"] == "traces" else "time_unix_nano"
        message = r.levels(w["signal"])[-1]
        number = r.field(r.levels(w["signal"])[-2], r.SIGNALS[w["signal"]][1][-1])["number"]
        noon = lambda back: BASE - back * DAY
        today = r.framed(number, r.encoded(message, {name: BASE + k}))
        on_time_rows = rows - late * w["days"]
        counts, on_time, inner = {0: (on_time_rows, on_time_rows * k)}, today * on_time_rows, []
        mark = (0x1122334455667788).to_bytes(8, "little")
        for d in range(w["days"]):
            back, first = w.get("back", 3) + d, k * late  # 0: no row is late
            if w["where"] == "every late row" and w.get("own"):  # each row says another text
                pool = text(rng, w["text"], w["size"] * 2 + 1000)
                inner += [r.framed(number, r.encoded(message, {name: noon(back) + first + i, "attributes": [{"key": b"k", "value": {"string_value": pool[i % 997:i % 997 + w["size"]]}}]})) for i in range(late)]
            else:
                before, after = r.framed(number, r.encoded(message, {name: 0x1122334455667788, **own})).split(mark)
                inner += [before + (noon(back) + first + i).to_bytes(8, "little") + after for i in range(late)]
            before_it = counts.get(-back, (0, 0))
            counts[-back] = (before_it[0] + late, before_it[1] + late * first + late * (late - 1) // 2)
        whole = under(w["signal"], plain, on_time) + under(w["signal"], {**plain, **above}, b"".join(inner)) if w.get("apart", True) else under(w["signal"], {**plain, **above}, on_time + b"".join(inner))
        out.append((gzip.compress(whole, 1), len(whole), counts))
    return out


def put_by(pid):
    """The bytes a process has in files that have no name: rows that wait, on a disk or in memory."""
    total = 0
    try:
        for fd in os.listdir(f"/proc/{pid}/fd"):
            try:
                if "(deleted)" in os.readlink(f"/proc/{pid}/fd/{fd}"):
                    s = os.stat(f"/proc/{pid}/fd/{fd}")
                    total += min(s.st_size, s.st_blocks * 512)  # a file system may set aside far more than was written, and give it back
            except OSError:
                pass
    except OSError:
        pass
    return total


def known(programs, flags):
    """The flags a build knows: one before it may not have heard of the later."""
    if programs not in KNOWN:
        KNOWN[programs] = subprocess.run([f"{programs}/siglake", "ingest", "--help"], capture_output=True, text=True).stdout
    known, out = set(re.findall(r"--[a-z][a-z0-9-]*", KNOWN[programs])), []
    for i, f in enumerate(flags):
        if (f if f.startswith("--") else flags[i - 1]).split("=")[0] in known:
            out.append(f)
    return out


KNOWN = {}


def late_of(w):
    return max(1, int(w["rows"] * w["share"])) * w["days"] * w["times"]


class Watch:
    """The most a server's group held, and the most it had put by, over its whole life."""

    def __init__(self):
        self.program, self.scratch, self.held, self.over, self.first, self.last = None, 0, 0, False, None, None
        threading.Thread(target=self.look, daemon=True).start()

    def look(self):
        while not self.over:
            p = self.program
            if p is not None and p.pid and p.alive():
                now = put_by(p.pid)
                self.scratch = max(self.scratch, now)
                if now > 1 << 20:
                    self.first, self.last = self.first or time.time(), time.time()
                self.held = max(self.held, int(p._read("memory.peak").strip() or 0))
            time.sleep(0.02)


def at_rest(server, folds, most):
    """Wait until the server has merged and folded nothing and used no processor for 3 s, past its quiet time. 'rest', 'folding', 'ended', 'never'."""
    end, last, since = time.time() + most, None, time.time()
    while time.time() < end:
        if not server.program.alive():
            return "ended"
        if folds == "begun" and put_by(server.program.pid) > 1 << 20:
            return "folding"
        cpu = server.program.cpu() or 0
        now = (server.metric("siglake_folds"), server.metric("siglake_folds_left"), server.metric("siglake_merge_commits"))
        under_way = (server.metric("siglake_merges_in_flight") or 0) + (server.metric("siglake_old_merges_in_flight") or 0) > 0  # it may wait for a disk
        behind = getattr(server, "want", 0) and (server.metric("siglake_rows_committed") or 0) < server.want
        if behind and time.time() - since > 1:
            server.idle = max(getattr(server, "idle", 0), time.time() - since)  # nothing done, and rows that are in no file
        if now != last or under_way or cpu - before > 0.02 or behind and time.time() - since > 30:
            last, since = now, time.time()
        before = cpu
        if time.time() - since > server.quiet + 3 and not behind:
            return "rest"
        time.sleep(0.02 if folds == "begun" else 0.1)
    return "never"


def rows_by_day(args, name, port, table, w, longs=True):
    kind = {"traces": "--traces-table", "metrics": "--metrics-table"}.get(r.SIGNALS[w["signal"]][2])
    reader = base.Reader(args.programs, name, port, {} if kind else {"logs": table}, limit="6G", flags=[kind, f"logs={table}"] if kind else [])
    by_day = lambda col: f"select cast({col} as bigint) / {DAY} as d, count(*) as n, sum(cast({col} as bigint) % {DAY} - {DAY // 2}) as s from logs group by 1 order by 1"
    a = reader.ask(by_day("timestamp_ns"), seconds=60, whole=True)
    if a.status == 400 and b"timestamp_ns" in a.body:
        a = reader.ask(by_day("start_timestamp_ns"), seconds=60, whole=True)
    if a.status != 200:
        got = f"status {a.status}: {a.body[:200].decode(errors='replace')}"
    else:
        got = {int(row["d"]) - BASE // DAY: (row["n"], row["s"]) for row in json.loads(a.body)["rows"]}
    long = None
    column = "log_attributes['k']" if w["where"] == "every late row" else WHERE[w["where"]][2]
    if w["signal"] == "logs" and longs:
        # all of them where that is a few gigabytes, and else a few rows of the last request, whose value is the long one
        late = late_of(w) // w["days"] // w["times"]
        few = "" if w["size"] * late_of(w) < 4 << 30 and w.get("apart", True) else f" where timestamp_ns in ({', '.join(str(BASE - w.get('back', 3) * DAY + (w['times'] - 1) * late + i) for i in (0, late // 2, late - 1))})"
        b = reader.ask(f"select min(octet_length({column})) as a, max(octet_length({column})) as b, count({column}) as n from logs{few}", seconds=60, whole=True)
        long = {"a": None, "b": None, **json.loads(b.body)["rows"][0]} if b.status == 200 else f"status {b.status}"
    reader.stop()
    return got, long


def attempt(args, name, port, w):
    """One case, twice: once left alone and once killed as it puts rows together. (faults, seen)"""
    r.load()
    sent = bodies(w)
    rng, took = random.Random(json.dumps(w, sort_keys=True) + "kills"), 1.0
    faults, seen = [], {"sent": sum(len(z) for z, _, _ in sent), "largest plain": max(n for _, n, _ in sent)}
    for part in ("left alone", "killed") + (("a log of another build",) if args.log_by else ()):
        run = base.make(name)
        flags = ["--merge-quiet-secs", str(args.quiet)] + ([] if w.get("defaults") else ["--merge-fold-day-rows", "0", *(["--merge-old-after-secs", "1"] if w.get("due") == "old" else ["--merge-target-rows", str(late_of(w))])])
        if w["signal"] == "events":
            flags += r.EVENTS
        if w.get("scratch", "disk") == "disk":
            os.makedirs(f"{run}/scratch")
            flags += ["--scratch-dir", f"{run}/scratch"]
        elif w["scratch"] == "full":
            flags += ["--scratch-dir", base.make(name, args.scratch_on)]
        workers = args.workers
        old = args.log_by if part == "a log of another build" else None
        server = base.Server(old or args.programs, f"{name}-s", port, run, limit=args.limit, workers=workers, flags=known(old or args.programs, flags), shape=r.SIGNALS[w["signal"]][2])
        server.quiet = args.quiet
        watch, what = Watch(), {}
        seen[part] = what
        try:
            if not server.start():
                raise RuntimeError(f"the server did not start: {server.program.said()}")
            watch.program = server.program
            want, got, todo, lock = {}, [], list(sent), threading.Lock()

            def send():
                while True:
                    with lock:
                        if not todo:
                            return
                        z, _, counts = todo.pop(0)
                    status, said = server.send(z, {"content-encoding": "gzip"}, r.SIGNALS[w["signal"]][3], timeout=240)
                    with lock:
                        got.append(status)
                        if status == 200:
                            for d, (n, s) in counts.items():
                                want[d] = tuple(x + y for x, y in zip(want.get(d, (0, 0)), (n, s)))
                        elif status in (413, 429, 503):
                            what.setdefault("refused", said[:200].decode(errors="replace"))
            people = [threading.Thread(target=send) for _ in range(8)]
            at = time.time()
            for t in people:
                t.start()
            for t in people:
                t.join()
            total = sum(n for n, _ in want.values())
            if old:  # what the other build made of it, and then this one on what that left behind
                what["the other build"] = at_rest(server, "all", args.wait)
                server.stop()
                server = base.Server(args.programs, f"{name}-s", port, run, limit=args.limit, workers=workers, flags=known(args.programs, flags), shape=r.SIGNALS[w["signal"]][2])
                server.quiet = args.quiet
                began = time.time()
                if not server.start(180):
                    faults.append(f"server ended {server.program.how()} at its start on a log of another build" if not server.program.alive() else "not up 180 s after its start on a log of another build")
                    continue
                watch.program = server.program
                what["up after"] = round(time.time() - began, 1)
            if not old and server.committed(total, 120, args.wait) not in (total, None):
                faults.append("rows acknowledged and not committed")
            what["taken"], what["sending"] = got.count(200), round(time.time() - at, 1)
            for status in {s for s in got if s not in (200, 413, 429, 503)}:
                faults.append(f"{status} for a request")
            server.want = 0 if old else total  # until it is killed, what its own count has to come to
            how = at_rest(server, "begun" if part == "killed" else "all", args.wait)
            what["then"] = how
            if getattr(server, "idle", 0) > 5:
                what["idle with rows in no file"] = round(server.idle, 1)
            if part == "left alone" and watch.first:
                took = watch.last - watch.first
                what["a fold took"] = round(took, 2)
            kills = 0
            while part == "killed" and how == "folding" and kills < args.kills:
                time.sleep(rng.random() * max(took, 0.2) * 1.1)
                kills += 1
                server.want = 0
                server.stop()  # SIGKILL
                have, _ = rows_by_day(args, f"{name}-r", port + 1, server.table, w, longs=False)
                if have != want:
                    faults.append("rows by day after a kill are not those acknowledged")
                    what["after kill"] = [kills, str(have)[:300], str(want)[:300]]
                if not server.start(120):
                    break
                watch.program = server.program
                how = at_rest(server, "begun", args.wait)
            if part == "killed":
                what["kills"] = kills
                if server.program.alive() and how == "folding":
                    how = at_rest(server, "all", args.wait)
                what["at the end"] = how
            what["seconds"] = round(time.time() - at, 1)
            if not server.program.alive():
                how_ended = server.program.how()
                what["words"] = server.program.said()
                again = 0
                for _ in range(2):
                    if server.start(60):
                        watch.program = server.program
                        if at_rest(server, "all", args.wait) == "ended":
                            again += 1
                    else:
                        again += 1
                    if server.program.alive():
                        break
                faults.append(f"server ended {how_ended} ({part})" + (f", and at {again} starts of 2" if again else ""))
            elif how == "never":
                faults.append(f"not at rest after {args.wait:.0f} s ({part})")
            what["folds"], what["left"] = server.metric("siglake_folds"), server.metric("siglake_folds_left")
            what["GiB held"], what["GiB put by"] = round(watch.held / base.GIB, 2), round(watch.scratch / base.GIB, 2)
            if watch.scratch > args.scratch_most * base.GIB:
                faults.append("more put by than its bound")
            if server.program.alive() and w["signal"] == "events":  # a table no reader takes: what the server finds in it when it starts
                server.program.signal(15)
                server.program.process.wait(120)
                there = None
                if server.start(120):
                    with open(f"{run}/server.log", errors="replace") as f:
                        there = int(re.findall(r"at metadata version \d+, (\d+) rows", f.read())[-1])
                if there != total:
                    faults.append(f"{there} rows of {total} ({part})")
            elif server.program.alive():
                have, long = rows_by_day(args, f"{name}-r", port + 1, server.table, w)
                what["long"] = long
                if isinstance(have, str):
                    faults.append("the rows cannot be counted")
                    what["said"] = have
                elif have != want:
                    faults.append(f"rows by day {have} of {want} ({part})")
                if isinstance(long, dict) and what["taken"] == w["times"] and (long["b"] != w["size"] or long["a"] not in (0, None, 8, w["size"])):  # nothing is said of the rows beside, nor of on-time ones that have the same time
                    faults.append("a value is not as long as it was sent")
            with open(f"{run}/server.log", errors="replace") as f:
                told = [line.strip()[:260] for line in f if re.search(r"not folded|fail|panick|error", line, re.I)]
            if told:
                what["told"] = told[-1]
        finally:
            watch.over = True
            if server.starts and hasattr(server, "program"):
                server.stop()
            base.remove(name)
            if w.get("scratch") == "full":
                base.remove(name, args.scratch_on)
        if part == "left alone" and faults and not args.both:
            break
    return sorted(set(faults)), seen


def plan(rng):
    """The one with nothing but defaults, then the cells: what is said, how long, by how many late rows, over how many days."""
    out = [dict(DEFAULTS, scratch="memory"), dict(DEFAULTS), dict(DEFAULTS, long=48, scratch="memory"), dict(DEFAULTS, long=48)]
    for size, rows, times in ((1 << 20, 1 << 20, 4), (1 << 16, 1 << 20, 4), (1 << 20, 100_000, 8), (9 << 20, 20_000, 3)):
        for where in WHERE:
            out.append({"signal": "logs", "where": where, "text": "drawn", "size": size, "rows": rows, "times": times, "days": 2, "share": 0.0499})
    out.append({"signal": "logs", "where": "every late row", "text": "drawn", "size": 2000, "rows": 1 << 20, "times": 4, "days": 2, "share": 0.0499})
    for sig in ("traces", "gauge"):
        out.append({"signal": sig, "where": "a resource's attribute", "text": "drawn", "size": 1 << 20, "rows": 1 << 20, "times": 4, "days": 2, "share": 0.0499})
    out.append({"signal": "logs", "where": "a resource's attribute", "text": "same", "size": 1 << 20, "rows": 1 << 20, "times": 4, "days": 2, "share": 0.0499})
    out.append({"signal": "logs", "where": "a resource's attribute", "text": "drawn", "size": 100_000, "rows": 1 << 20, "times": 4, "days": 2, "share": 0.0499, "apart": False})
    yield from out
    while True:
        w = {"signal": rng.choice(["logs", "logs", "traces", "gauge"]), "where": rng.choice([x for x in WHERE if "metric" not in x] + ["every late row"]), "own": rng.random() < 0.7, "text": rng.choice(["drawn", "drawn", "same"]), "size": 1 << rng.randrange(4, 23), "rows": 1 << rng.randrange(10, 21), "times": rng.choice([2, 3, 5, 8]), "days": rng.choice([2, 2, 5, 15]), "share": rng.choice([0.0499, 0.02, 0.001]), "scratch": rng.choice(["disk", "memory"]), "long": rng.choice([1, 2]), "due": rng.choice(["size", "size", "old"]), "apart": rng.random() < 0.7}
        over = w["rows"] * (w["days"] * w["share"] if w["apart"] else 1)
        if w["where"] == "every late row":
            w["size"] = min(w["size"], 1 << 12, (120 << 20) // max(1, int(w["rows"] * w["share"]) * w["days"]))
            w["signal"], w["apart"], w["long"] = "logs", True, w["times"]
        if w["days"] * w["share"] < 0.9 and w["size"] * w["times"] < 100 << 20 and w["size"] * over < 120 << 30:
            yield w


def name_of(w):
    return f"{w['signal']}: {w['size']} {w['text']} bytes in {w['where']}, {w['times']} x {w['rows']} rows ({'the late' if w.get('apart', True) else 'all'} of {w.get('long', w['times'])}), {w['share']:.2%} of each of {w['days']} days, put by {dict(memory='in memory', full='on a disk nearly full').get(w.get('scratch'), 'on disk')}" + (", defaults" if w.get("defaults") else "")


def work(i, args, todo, done):
    while True:
        w = todo.get()
        if w is None:
            return
        at = time.time()
        try:
            faults, seen = attempt(args, f"{args.label}-{i}", args.port + 2 * i, w)
        except Exception as e:
            faults, seen = [], {"driver": repr(e)[:300]}
        done.put((w, faults, {"took": round(time.time() - at, 1), **seen}))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=30)
    p.add_argument("--lanes", type=int, default=4)
    p.add_argument("--limit", default="3G")
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--quiet", type=float, default=2)
    p.add_argument("--wait", type=float, default=240)
    p.add_argument("--scratch-most", type=float, default=8.5)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--port", type=int, default=29000)
    p.add_argument("--label", default="late")
    p.add_argument("--only", choices=["defaults", "cells", "full"])
    p.add_argument("--kills", type=int, default=4)
    p.add_argument("--log-by", help="another build's programs: each case is sent to that one as well, and its log and table given to this one")
    p.add_argument("--scratch-on", help="a directory on another disk, for the cases whose scratch disk is nearly full")
    p.add_argument("--leave", type=float, default=2, help="the GiB left free there")
    p.add_argument("--both", action="store_true", help="kill and start again even where the case has a fault without")
    p.add_argument("--again")
    p.add_argument("--cases", type=int, default=10 ** 9)
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    if args.scratch_on:
        args.scratch_on = base.given(args.scratch_on)
        ballast = os.open(args.scratch_on, os.O_TMPFILE | os.O_RDWR, 0o600)  # a file without a name: its room is free again when this process and its workers are no more
        said = os.statvfs(args.scratch_on)
        os.posix_fallocate(ballast, 0, max(1, int(said.f_bavail * said.f_frsize - args.leave * base.GIB)))
    found, end = base.Found(args.out, "late"), time.time() + args.minutes * 60
    if args.again:
        with open(args.again) as f:
            cases = iter([json.loads(line) for line in f if line.strip()])
    else:
        cases = (dict(w, scratch="full") if args.only == "full" else w for w in plan(random.Random(args.seed)) if not args.only or args.only == "full" or bool(w.get("defaults")) == (args.only == "defaults"))
    context = multiprocessing.get_context("fork")
    todo, done = context.Queue(), context.Queue()
    people = [context.Process(target=work, args=(i, args, todo, done), daemon=True) for i in range(args.lanes)]
    for x in people:
        x.start()
    out = asked = ran = folded = 0
    while True:
        while out < args.lanes and time.time() < end and asked < args.cases:
            w = next(cases, None) if not (args.only == "defaults" and asked == 4) else None
            if w is None:
                break
            todo.put(w)
            out, asked = out + 1, asked + 1
        if not out:
            break
        w, faults, seen = base.heard(done, people)
        out -= 1
        ran += "driver" not in seen
        if "driver" in seen:
            found.broke(seen["driver"])
        folded += any((seen.get(k) or {}).get("folds") or (seen.get(k) or {}).get("left") for k in ("left alone", "killed"))
        print(json.dumps({"case": name_of(w), "faults": faults, **seen, "again": w}), flush=True)
        for fault in faults:
            found.add(re.sub(r"\{.*\}", "...", fault), w["size"] * w["rows"] * w["times"], {"name": name_of(w), **seen}, json.dumps(w))
    for _ in people:
        todo.put(None)
    found.write()
    print(json.dumps({"cases": ran, "of them with a fold made or left": folded, "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}), flush=True)
    found.end(ran and folded, "no case came to a fold: nothing was tested")


if __name__ == "__main__":
    main()
