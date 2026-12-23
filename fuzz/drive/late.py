"""Rows that come days late, under long values that a request says once: stored, put together once the table is quiet, killed, started again.

    python3 late.py PROGRAMS OUT [--minutes 30] [--lanes 4] [--limit 3G] [--seed 1] [--only defaults] [--again FILE]

A batch's rows of a day that holds under a twentieth of them go to a file of late rows. Where a table has enough of those a
day, the files of several days are written again once no rows have come for a while, each day's rows by themselves, and
rows that wait for that are on the scratch disk or in memory, where a value said once for a million rows may be there a
million times. By its defaults a server does so with files of five million late rows; the cases beside those of the defaults
are told a smaller size, or that a file is old after a second. Nothing a sender sees tells of it: the requests are small and were all acknowledged. So a case sends its
requests close together, waits past the quiet time and until the server has been at rest, and looks at its memory, its
scratch space and its files' rows; then the same is done with a server killed while it puts rows together, and started
again twice. A fault is a server that ends, a start that ends, a row lost or doubled or moved to another day, a value of
another length, more than `--scratch-most` GiB put by, and a server that never comes to rest.
"""
import argparse
import datetime
import gzip
import json
import multiprocessing
import os
import random
import re
import signal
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
    """The requests of a case, packed: [(the bytes, rows by day)]."""
    rng = random.Random(json.dumps(w, sort_keys=True))
    rows, out = w["rows"], []
    late = max(1, int(rows * w["share"]))
    for k in range(w["times"]):
        value = text(rng, w["text"], w["size"] if k >= w["times"] - w.get("long", w["times"]) else 8)
        above, plain = {}, {2: {}} if w["signal"] == "gauge" else {}
        if w["where"] == "every late row":  # one text said in each late row, as a repeated attribute is
            own = {"attributes": [{"key": b"k", "value": {"string_value": value}}]}
        else:
            level, path, _ = WHERE[w["where"]]
            above[level] = r.merged(above.get(level, {}), r.said_at(r.levels(w["signal"])[level], path, value))
            own = {}
        name = "start_time_unix_nano" if w["signal"] == "traces" else "time_unix_nano"
        message = r.levels(w["signal"])[-1]
        number = r.field(r.levels(w["signal"])[-2], r.SIGNALS[w["signal"]][1][-1])["number"]
        today = r.framed(number, r.encoded(message, {name: BASE + k}))
        counts, on_time, inner = {0: rows - late * w["days"]}, today * (rows - late * w["days"]), []
        for d in range(w["days"]):
            back = 3 + d
            inner.append(r.framed(number, r.encoded(message, {name: BASE - back * DAY + k, **own})) * late)
            counts[-back] = late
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
                    total += os.stat(f"/proc/{pid}/fd/{fd}").st_blocks * 512
            except OSError:
                pass
    except OSError:
        pass
    return total


def late_of(w):
    return max(1, int(w["rows"] * w["share"])) * w["days"] * w["times"]


class Watch:
    """The most a server's group held, and the most it had put by, over its whole life."""

    def __init__(self):
        self.program, self.scratch, self.held, self.over = None, 0, 0, False
        threading.Thread(target=self.look, daemon=True).start()

    def look(self):
        while not self.over:
            p = self.program
            if p is not None and p.pid and p.alive():
                self.scratch = max(self.scratch, put_by(p.pid))
                self.held = max(self.held, int(p._read("memory.peak").strip() or 0))
            time.sleep(0.05)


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
        if now != last or cpu - before > 0.02:
            last, since = now, time.time()
        before = cpu
        if time.time() - since > server.quiet + 3:
            return "rest"
        time.sleep(0.1)
    return "never"


def rows_by_day(args, name, port, table, w):
    kind = {"traces": "--traces-table", "metrics": "--metrics-table"}.get(r.SIGNALS[w["signal"]][2])
    reader = base.Reader(args.programs, name, port, {} if kind else {"logs": table}, limit="6G", flags=[kind, f"logs={table}"] if kind else [])
    a = reader.ask(f"select cast(floor(cast(timestamp_ns as bigint) / {DAY}) as bigint) as d, count(*) as n from logs group by 1 order by 1", seconds=60, whole=True)
    if a.status == 400 and b"timestamp_ns" in a.body:
        a = reader.ask(f"select cast(floor(cast(start_timestamp_ns as bigint) / {DAY}) as bigint) as d, count(*) as n from logs group by 1 order by 1", seconds=60, whole=True)
    if a.status != 200:
        got = f"status {a.status}: {a.body[:200].decode(errors='replace')}"
    else:
        got = {int(row["d"]) - BASE // DAY: row["n"] for row in json.loads(a.body)["rows"]}
    long = None
    column = "log_attributes['k']" if w["where"] == "every late row" else WHERE[w["where"]][2]
    if w["signal"] == "logs":
        b = reader.ask(f"select min(octet_length({column})) as a, max(octet_length({column})) as b, count({column}) as n from logs", seconds=60, whole=True)
        long = json.loads(b.body)["rows"][0] if b.status == 200 else f"status {b.status}"
    reader.stop()
    return got, long


def attempt(args, name, port, w):
    """One case, twice: once left alone and once killed as it puts rows together. (faults, seen)"""
    r.load()
    sent = bodies(w)
    faults, seen = [], {"sent": sum(len(z) for z, _, _ in sent), "largest plain": max(n for _, n, _ in sent)}
    for part in ("left alone", "killed"):
        run = base.make(name)
        flags = ["--merge-quiet-secs", str(args.quiet)] + ([] if w.get("defaults") else ["--merge-fold-day-rows", "0", *(["--merge-old-after-secs", "1"] if w.get("due") == "old" else ["--merge-target-rows", str(late_of(w))])])
        if w.get("scratch", "disk") == "disk":
            os.makedirs(f"{run}/scratch")
            flags += ["--scratch-dir", f"{run}/scratch"]
        workers = args.workers
        server = base.Server(args.programs, f"{name}-s", port, run, limit=args.limit, workers=workers, flags=flags, shape=r.SIGNALS[w["signal"]][2])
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
                            for d, n in counts.items():
                                want[d] = want.get(d, 0) + n
                        elif status in (413, 429, 503):
                            what.setdefault("refused", said[:200].decode(errors="replace"))
            people = [threading.Thread(target=send) for _ in range(8)]
            at = time.time()
            for t in people:
                t.start()
            for t in people:
                t.join()
            total = sum(want.values())
            what["taken"], what["sending"] = got.count(200), round(time.time() - at, 1)
            for status in {s for s in got if s not in (200, 413, 429, 503)}:
                faults.append(f"{status} for a request")
            how = at_rest(server, "begun" if part == "killed" else "all", args.wait)
            what["then"] = how
            if part == "killed" and how != "ended":
                for _ in range(2):
                    server.stop()
                    if not server.start(120):
                        break
                    watch.program = server.program
                    how = at_rest(server, "begun", args.wait)
                if server.program.alive() and how == "folding":
                    how = at_rest(server, "all", args.wait)
                what["after two starts"] = how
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
            if server.program.alive():
                have, long = rows_by_day(args, f"{name}-r", port + 1, server.table, w)
                what["long"] = long
                if isinstance(have, str):
                    faults.append("the rows cannot be counted")
                    what["said"] = have
                elif have != want:
                    faults.append(f"rows by day {have} of {want} ({part})")
                if isinstance(long, dict) and total and (long["a"] != (w["size"] if w.get("long", w["times"]) == w["times"] else 8) or long["b"] != w["size"]):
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
        w = {"signal": rng.choice(["logs", "logs", "traces", "gauge"]), "where": rng.choice(list(WHERE)), "text": rng.choice(["drawn", "drawn", "same"]), "size": 1 << rng.randrange(4, 23), "rows": 1 << rng.randrange(10, 21), "times": rng.choice([2, 3, 5, 8]), "days": rng.choice([2, 2, 5, 15]), "share": rng.choice([0.0499, 0.02, 0.001]), "scratch": rng.choice(["disk", "memory"]), "long": rng.choice([1, 2]), "due": rng.choice(["size", "size", "old"]), "apart": rng.random() < 0.7}
        over = w["rows"] * (w["days"] * w["share"] if w["apart"] else 1)
        if w["days"] * w["share"] < 0.9 and w["size"] * w["times"] < 100 << 20 and w["size"] * over < 120 << 30:
            yield w


def name_of(w):
    return f"{w['signal']}: {w['size']} {w['text']} bytes in {w['where']}, {w['times']} x {w['rows']} rows ({'the late' if w.get('apart', True) else 'all'} of {w.get('long', w['times'])}), {w['share']:.2%} of each of {w['days']} days, put by {'in memory' if w.get('scratch') == 'memory' else 'on disk'}" + (", defaults" if w.get("defaults") else "")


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
    p.add_argument("--only", choices=["defaults", "cells"])
    p.add_argument("--both", action="store_true", help="kill and start again even where the case has a fault without")
    p.add_argument("--again")
    p.add_argument("--cases", type=int, default=10 ** 9)
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    found, end = base.Found(args.out, "late"), time.time() + args.minutes * 60
    if args.again:
        with open(args.again) as f:
            cases = iter([json.loads(line) for line in f if line.strip()])
    else:
        cases = (w for w in plan(random.Random(args.seed)) if not args.only or bool(w.get("defaults")) == (args.only == "defaults"))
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
        w, faults, seen = done.get()
        out -= 1
        ran += "driver" not in seen
        folded += any((seen.get(k) or {}).get("folds") or (seen.get(k) or {}).get("left") for k in ("left alone", "killed"))
        print(json.dumps({"case": name_of(w), "faults": faults, **seen, "again": w}), flush=True)
        for fault in faults:
            found.add(re.sub(r"\{.*\}", "...", fault), w["size"] * w["rows"] * w["times"], {"name": name_of(w), **seen}, json.dumps(w))
    for _ in people:
        todo.put(None)
    found.write()
    print(json.dumps({"cases": ran, "of them with a fold made or left": folded, "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}), flush=True)
    if not ran or not folded:
        raise SystemExit("no case came to a fold: nothing was tested")


if __name__ == "__main__":
    main()
