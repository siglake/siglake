"""A table whose server ends whenever it is started: how it goes round, what keeps it up, and what gets it out.

    python3 stuck.py KEPT STEP PROGRAMS [--limit 3G] [--flags=--merge-fold-late=false] [--starts 5] [--quiet 180] [--load 120]

KEPT is what `slowfold.py --keep` left: a table and a log as they stood when the server ended. It is put back to where it was
first, so a KEPT is good for any number of steps. `starts`: started so many times, nobody sending: how long each lives, whether
and for how long it says it is ready, and what it holds. `stay`: started with the flags, left alone, then sent ordinary rows,
and a reader's count of the table before and after. `out`: started, and waited for until the late rows are in their days.
`chain`: `stay` with the flags, then `out` without them at `--then-limit`, on one table.
"""
import argparse
import gzip
import json
import os
import shutil
import subprocess
import threading
import time

import base
import late
import longnames
import slowfold
import requests_grown as r
import tablefiles


def back(kept):
    with open(kept + "/what.json") as f:
        what = json.load(f)
    root = os.path.realpath(base.ROOT) + "/"
    assert os.path.realpath(what["table"]).startswith(root) and len(what["on"]) > 1 and what["slow"].startswith(what["on"].rstrip("/") + "/"), what
    for of, to in (("table", what["table"]), ("slow", what["slow"])):
        if os.path.exists(to):
            shutil.rmtree(to)
        subprocess.run(["cp", "-a", "--reflink=auto", f"{kept}/{of}", to], check=True)
    os.makedirs(what["slow"] + "/scratch", exist_ok=True)
    return what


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
    s = base.Server(args.programs, f"{args.label}-s", args.port, what["slow"], limit=args.limit, flags=late.known(args.programs, [*what["flags"], *flags]))
    s.table, s.quiet = "file://" + what["table"] + "/t/logs", 5
    return s


def files(what):
    f = tablefiles.looked_at(what["table"] + "/t/logs")
    return {k: f[k] for k in ("files", "late files", "folded", "rows")} | ({"amiss": f["amiss"][:3]} if f["amiss"] else {})


def count(args, what):
    reader = base.Reader(args.programs, f"{args.label}-r", args.port + 1, {"logs": "file://" + what["table"] + "/t/logs"}, limit="8G", log=f"{what['slow']}/reader.log")
    out = {}
    day = late.BASE - 3 * slowfold.DAY
    for name, sql in {"all": "select count(*) as n from logs", "by hour": "select cast(timestamp_ns as bigint) / 3600000000000 as h, count(*) as n from logs group by 1", "one late day, with a word": f"select count(*) as n from logs where timestamp_ns < {day} and body like '%abc%'", "the newest ten": "select timestamp_ns from logs order by timestamp_ns desc limit 10", "a late row's ten": f"select timestamp_ns, body from logs where timestamp_ns < {day} order by timestamp_ns limit 10"}.items():
        a = reader.ask(sql, seconds=60, whole=True)
        b = reader.ask(sql, seconds=60, whole=True)
        out[name] = [a.status, round(a.seconds, 2), round(b.seconds, 2)] + ([json.loads(a.body)["rows"][0]["n"]] if name == "all" and a.status == 200 else [])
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
    s, held = server_of(args, what, []), longnames.Held()
    s.start(120)
    held.server = s
    how = late.at_rest(s, "all", args.wait)
    f = files(what)
    print(json.dumps({"fold on again": args.limit, "how": how, "ended": not s.program.alive() and s.program.how(), "folds": s.metric("siglake_folds"), "own MiB": held.anon, "table": f, "wanted": want or what["rows"], "asked": count(args, what)}), flush=True)
    held.over = True
    s.stop()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("kept")
    p.add_argument("step", choices=["starts", "stay", "out", "chain"])
    p.add_argument("programs")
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
    args = p.parse_args()
    args.flags = [f for f in args.flags.split("+") if f]
    what = back(args.kept)
    os.environ["SIGLAKE_FUZZ_WRITE_MB"], os.environ["SIGLAKE_FUZZ_WRITE_ON"] = str(what["mb"]), what["on"]
    try:
        if args.step == "starts":
            starts(args, what)
        elif args.step == "out":
            out(args, what)
        else:
            want = stay(args, what)
            if args.step == "chain":
                args.limit = args.then_limit
                out(args, what, want)
    finally:
        for of in (what["table"], what["slow"]):
            shutil.rmtree(of or "/nowhere")
    print(json.dumps({"done": args.step}), flush=True)


if __name__ == "__main__":
    main()
