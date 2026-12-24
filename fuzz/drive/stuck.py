"""A table whose server ends whenever it is started: how it goes round, what keeps it up, and what gets it out.

    python3 stuck.py KEPT STEP PROGRAMS --slow DIR [--limit 3G] [--flags=--merge-fold-late=false] [--starts 5] [--quiet 180] [--load 120]

KEPT is what `slowfold.py --keep` left: a table and a log as they stood when the server ended. It is put back to where it was
first, so a KEPT is good for any number of steps: under SIGLAKE_FUZZ_ROOT and DIR, which have to be those it was made with, for a table
names its files by their whole path. `starts`: started so many times, nobody sending: how long each lives, whether
and for how long it says it is ready, and what it holds. `stay`: started with the flags, left alone, then sent ordinary rows,
and a reader's count of the table before and after. `out`: started, and waited for until the late rows are in their days.
`chain`: `stay` with the flags, then `out` without them at `--then-limit`, on one table.
"""
import argparse
import gzip
import hashlib
import json
import os
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import base
import late
import longnames
import slowfold
import requests_grown as r
import tablefiles


def back(kept, slow):
    with open(kept + "/what.json") as f:
        what = json.load(f)
    name = os.path.basename(what["table"])
    if what["on"] != slow or what["table"] != base.place(name) or what["slow"] != base.place(name, slow):
        raise base.Refused(f"what was kept lay at {what['table']} and at {what['slow']}, and can be put back there alone: SIGLAKE_FUZZ_ROOT is {base.ROOT}, --slow {slow}. Nothing made, nothing removed")
    for of, to in (("table", base.make(name)), ("slow", base.make(name, slow))):
        subprocess.run(["cp", "-a", "--reflink=auto", f"{kept}/{of}/.", to], check=True)
    os.makedirs(what["slow"] + "/scratch", exist_ok=True)
    what["flags"] = ["--scratch-dir", what["slow"] + "/scratch"]  # not those the table was made with: a server is started as the documents say
    if len(what.get("tables", [])) > 1:
        what["flags"] += ["--tables-root", f"file://{what['table']}/t", "--new-tables"]
    return what


class Told:
    """What the server says is under way, second by second beside the kernel's count, and the last of it before an end."""

    WORDS = ("merges_in_flight", "old_merges_in_flight", "merge_rows_under_way", "merges", "old_merges", "folds", "merge_source_files", "heap_live_bytes")

    def __init__(self, s, port, sites=None):
        self.sites, self.asked = sites, 0
        self.s, self.port, self.lines, self.over = s, port, [], False
        threading.Thread(target=self.look, daemon=True).start()

    def named(self, by, last):
        """In the seconds after the scratch files stop growing: what holds the memory, as fast as it can be asked."""
        text = base.get(self.port, "/heap", timeout=5) or ""
        lines = text.splitlines()
        if lines:
            live = int(lines[0].split(" of ")[1].split()[0]) >> 20
            if abs(live - last) > 100:
                with open(f"{self.sites}-last-{int(time.time() * 1000)}.heap", "w") as f:
                    f.write(json.dumps({"live": live, "put by": by}) + "\n" + text)
                return live
        return last

    def look(self):
        still, last = 0, 0
        while not self.over:
            if self.sites and self.s.program.pid:
                by = late.put_by(self.s.program.pid) >> 20
                still, self.by = (still + 1 if by == getattr(self, "by", 0) and by > 1000 else 0), by
                if still > 5:
                    last = self.named(by, last)
                    if still % 5:
                        time.sleep(0.05)
                        continue
            page = base.get(self.port, "/metrics", timeout=2)
            text = self.s.program._read("memory.stat") if getattr(self.s, "program", None) else ""
            anon = next((int(line.split()[1]) >> 20 for line in text.splitlines() if line.startswith("anon ")), 0)
            if page:
                v = {a[8:]: int(float(b)) for a, _, b in (line.partition(" ") for line in page.splitlines()) if a.startswith("siglake_") and "{" not in a}
                if self.sites and v.get("merge_rows_under_way") and time.time() - self.asked > 4:
                    self.asked = time.time()
                    with open(f"{self.sites}-{len(self.lines)}.heap", "w") as f:
                        f.write(json.dumps({"anon": anon, "live": (v.get("heap_live_bytes") or 0) >> 20, "rows": v["merge_rows_under_way"], "put by": late.put_by(self.s.program.pid) >> 20}) + "\n" + (base.get(self.port, "/heap", timeout=5) or ""))
                self.lines.append([time.time(), anon, late.put_by(self.s.program.pid) >> 20, {k: v.get(k) for k in self.WORDS}])
            time.sleep(0.5)

    def said(self):
        """The jobs: from, to, the rows under way, the most MiB, the most put by; and the last look."""
        self.over = True
        jobs, last = [], None
        for at, anon, by, v in self.lines:
            what = (v["merge_rows_under_way"], v["merges_in_flight"], v["old_merges_in_flight"], v["merges"], v["old_merges"], v["folds"])
            if what != last:
                jobs.append([round(at - self.lines[0][0], 1), 0, dict(zip(("rows", "merges", "old merges", "done", "old done", "folds"), what)), 0, 0])
                last = what
            jobs[-1][2]["live MiB, the most"] = max(jobs[-1][2].get("live MiB, the most", 0), (v["heap_live_bytes"] or 0) >> 20)
            jobs[-1][1], jobs[-1][3], jobs[-1][4] = round(at - self.lines[0][0], 1), max(jobs[-1][3], anon), max(jobs[-1][4], by)
        return {"jobs": jobs[-40:], "last look": self.lines[-1][1:] if self.lines else None}


class Ready:
    """When /readyz said yes, as a balancer would ask it, ten times a second."""

    def __init__(self, port):
        self.port, self.first, self.last, self.no, self.over, self.began = port, None, None, 0, False, time.time()
        threading.Thread(target=self.look, daemon=True).start()

    def look(self):
        while not self.over:
            if base.get(self.port, "/readyz", timeout=2) is not None:
                self.last = time.time()
                self.first = self.first or self.last
            elif self.first:
                self.no += 1
            time.sleep(0.1)

    def said(self):
        self.over = True
        return {"ready after": self.first and round(self.first - self.began, 1), "ready for": self.first and round(self.last - self.first, 1)}


def server_of(args, what, flags):
    if args.scratch:
        os.makedirs(args.scratch, exist_ok=True)
        flags = [*flags, "--scratch-dir=" + args.scratch]
    s = base.Server(args.programs, f"{args.label}-s", args.port, what["slow"], limit=args.limit, flags=late.known(args.programs, [*(what["flags"] if not args.scratch else []), *flags]), env={"SIGLAKE_HEAP_COUNT": "1", "SIGLAKE_HEAP_SITES": "65536"} if args.sites else None)
    s.table, s.quiet = "file://" + what["table"] + "/t/logs", 5
    return s


def places(what):
    return {n: what["table"] + "/t/" + ("" if n == "logs" else "default/") + n for n in what.get("tables", ["logs"])}


def files(what):
    f = tablefiles.together(places(what).values())
    return {k: f[k] for k in ("files", "late files", "folded", "rows")} | ({"amiss": f["amiss"][:3]} if f["amiss"] else {})


def count(args, what):
    reader = base.Reader(args.programs, f"{args.label}-r", args.port + 1, {n: "file://" + t for n, t in places(what).items()}, limit="8G", log=f"{what['slow']}/reader.log")
    others = {n: json.loads(reader.ask(f"select count(*) as n from {n}", seconds=60, whole=True).body)["rows"][0]["n"] for n in places(what) if n != "logs"}
    out, day = {"other tables": others} if others else {}, late.BASE - 3 * slowfold.DAY
    for name, sql in {"all": "select count(*) as n from logs", "by hour": "select cast(timestamp_ns as bigint) / 3600000000000 as h, count(*) as n from logs group by 1", "one late day, with a word": f"select count(*) as n from logs where timestamp_ns < {day} and body like '%abc%'", "the newest ten": "select timestamp_ns from logs order by timestamp_ns desc limit 10", "a late row's ten": f"select timestamp_ns, body from logs where timestamp_ns < {day} order by timestamp_ns limit 10"}.items():
        a = reader.ask(sql, seconds=60, whole=True)
        b = reader.ask(sql, seconds=60, whole=True)
        out[name] = [a.status, round(a.seconds, 2), round(b.seconds, 2)] + ([json.loads(a.body)["rows"][0]["n"]] if name == "all" and a.status == 200 else [])
    rows = json.loads(reader.ask(f"select body from logs where timestamp_ns in ({late.BASE - 3 * slowfold.DAY}, {late.BASE - 4 * slowfold.DAY + 4_321_000})", seconds=60, whole=True).body)["rows"]
    asked = [("word_terms", max(row["body"].split(), key=len)) for row in rows[:2]] + [("word_prefix", rows[0]["body"][:2]), ("word_prefix", rows[-1]["body"].split()[-1][:3])]
    for name, word in asked:  # by the index, and by a look at every row: the texts are words of small letters and digits with blanks between
        a = reader.ask(f"select count(*) as n from logs where {name}(body, '{word}')", seconds=60, whole=True)
        b = reader.ask(f"select count(*) as n from logs where timestamp_ns < {late.BASE - slowfold.DAY} and concat(' ', body, ' ') like '% {word}{' ' if name == 'word_terms' else ''}%'", seconds=60, whole=True)
        n = [json.loads(x.body)["rows"][0]["n"] if x.status == 200 else x.status for x in (a, b)]
        out.setdefault("words", []).append([name, word[:12], *n, round(a.seconds, 2), "as it should" if n[0] == n[1] and n[0] else "NOT THE SAME"])
    out["GiB"] = round((reader.program.peak() or 0) / base.GIB, 2)
    reader.stop()
    return out


def lives(args, s, held, most, until=None):
    """Seconds it lived, up to `most`, or until `until` says so."""
    at = time.time()
    while time.time() < at + most and s.program.alive() and not (until and until()):
        time.sleep(0.2)
    return round(time.time() - at, 1)


def starts(args, what):
    for k in range(args.starts):
        s, held = server_of(args, what, args.flags), longnames.Held()
        ready = Ready(args.port)
        up = s.start(120)
        held.server = s
        long = lives(args, s, held, args.quiet)
        print(json.dumps({"start": k + 1, "up": bool(up), "lived": long, "ended": not s.program.alive() and s.program.how(), **ready.said(), "own MiB": held.anon, "table": files(what)}), flush=True)
        held.over = True
        alive = s.program.alive()
        s.stop()
        if alive:
            return


def stay(args, what, keep_on=None):
    print(json.dumps({"before": files(what), "asked": count(args, what)}), flush=True)
    s, held = server_of(args, what, args.flags), longnames.Held()
    ready = Ready(args.port)
    s.start(120)
    held.server = s
    long = lives(args, s, held, args.quiet)
    print(json.dumps({"nobody sending": long, "ended": not s.program.alive() and s.program.how(), "own MiB": held.anon, "at rest MiB": held.now(), "table": files(what)}), flush=True)
    sent, began, held.anon, asked = 0, time.time(), 0, {}
    r.load()
    k = 100_000
    while s.program.alive() and time.time() < began + args.load:
        z, rows = slowfold.one(k, 100, 200)  # a twenty-third of them late, of the same two days
        status, _ = s.send(z, {"content-encoding": "gzip"})
        asked[str(status)] = asked.get(str(status), 0) + 1
        sent += rows * (status == 200)
        k += 1
        time.sleep(max(0, began + sent / args.pace - time.time()))
    want = what["rows"] + sent
    s.committed(sent, 60) if s.program.alive() else None
    end = time.time() + 60
    while time.time() < end and s.program.alive() and files(what)["rows"] < want:
        time.sleep(0.5)
    print(json.dumps({"rows sent": sent, "answers": asked, "ended": not s.program.alive() and s.program.how(), "own MiB": held.anon, "table": files(what), "wanted": want, **ready.said(), "asked": count(args, what)}), flush=True)
    held.over = True
    s.stop()
    return want


def out(args, what, want=None):
    s, held = server_of(args, what, args.out_flags), longnames.Held()
    s.quiet = next((float(f.split("=")[1]) for f in args.out_flags if f.startswith("--merge-quiet-secs=")), 45)  # and some more than its 30 s
    s.start(120)
    held.server, told, began = s, Told(s, args.port, args.sites), time.time()
    how = late.at_rest(s, "all", args.wait)
    long = round(time.time() - began, 1)
    f = files(what)
    print(json.dumps({"started with": args.limit, "flags": args.out_flags, "how": how, "seconds": long, "ended": not s.program.alive() and s.program.how(), "folds": s.metric("siglake_folds"), "own MiB": held.anon, "table": f, "wanted": want or what["rows"], **told.said(), "asked": count(args, what)}), flush=True)
    held.over = True
    s.stop()
    if args.sums:
        sums(args, what)


def sums(args, what):
    """Every file of the table by its size and what is in it, the largest first, but for its name: to be set beside another build's of the same start."""
    def one(path):
        with open(path, "rb") as f:
            said = hashlib.sha256()
            while part := f.read(1 << 22):
                said.update(part)
        return os.path.getsize(path), said.hexdigest()

    paths = [os.path.join(d, n) for of in ("data", "index") for d, _, names in os.walk(f"{what['table']}/t/logs/{of}") for n in names]
    with ThreadPoolExecutor(8) as pool, open(args.sums, "w") as f:
        for (size, sum_), path in sorted(zip(pool.map(one, paths), paths), reverse=True):
            f.write(f"{size} {sum_} {path.split('/t/logs/')[1]}\n")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("kept")
    p.add_argument("step", choices=["starts", "stay", "out", "chain"])
    p.add_argument("programs")
    p.add_argument("--slow", required=True, help="the directory on the slow disk that `slowfold.py` was given")
    p.add_argument("--limit", default="3G")
    p.add_argument("--then-limit", default="6G")
    p.add_argument("--flags", default="", help="more for the server, with + between")
    p.add_argument("--starts", type=int, default=5)
    p.add_argument("--quiet", type=float, default=180)
    p.add_argument("--load", type=float, default=120)
    p.add_argument("--pace", type=float, default=30_000)
    p.add_argument("--wait", type=float, default=600)
    p.add_argument("--port", type=int, default=31950)
    p.add_argument("--label", default="stuck")
    p.add_argument("--sums", help="`out`: a file that is given the size and the sum of every file of the table at the end")
    p.add_argument("--mb", help="megabytes a second the server may write, instead of what the table was made with; empty for no bound")
    p.add_argument("--scratch", help="a directory of its own for the scratch files, on another disk")
    p.add_argument("--sites", help="`out`: a path's beginning; the server says which calls hold its memory, every 4 s of a merge")
    p.add_argument("--times", type=int, default=1, help="`out`: so often, from the kept state each time")
    args = p.parse_args()
    args.flags = [f for f in args.flags.split("+") if f]
    args.out_flags = [] if args.step == "chain" else args.flags
    args.slow = base.given(args.slow)
    what = back(args.kept, args.slow)
    os.environ["SIGLAKE_FUZZ_WRITE_MB"], os.environ["SIGLAKE_FUZZ_WRITE_ON"] = str(what["mb"]) if args.mb is None else args.mb, what["on"]
    try:
        if args.step == "starts":
            starts(args, what)
        elif args.step == "out":
            for k in range(args.times):
                if k:
                    what = back(args.kept, args.slow)
                out(args, what)
        else:
            want = stay(args, what)
            if args.step == "chain":
                args.limit = args.then_limit
                out(args, what, want)
    finally:
        base.remove(os.path.basename(what["table"]))
        base.remove(os.path.basename(what["slow"]), args.slow)
    print(json.dumps({"done": args.step}), flush=True)


if __name__ == "__main__":
    main()
