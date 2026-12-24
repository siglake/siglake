"""One ordinary asker, once a second, beside askers of a question whose plan is costly: is it answered as before?

    python3 beside.py PROGRAMS OUT --table URL [--big URL] [--askers 1,4,16] [--askers-endless 15,16,32] [--give-up 5]
    python3 beside.py PROGRAMS OUT --table URL --write-only       the two costly questions, as files, and nothing asked

`slow`: 12 steps, each a match of the step before, over a table of many files (64 or so): a kilobyte that takes some 25 s and
is then done. `endless`: 40 steps over no table at all, whose plan has no end that anybody waits for. The askers of one ask at
the same instant, each twice (so 15 leave 30 plans), and give up after `--give-up` seconds. The ordinary asker counts one service's rows of an hour.
Told are its seconds before, while they ask, and for `--after` seconds after the last has gone; how `/readyz` and `/healthz`
answer, and when they first said no; each gauge or count of the reader that changed and speaks of what is lost or given up;
and the memory. To be run with nothing else on the machine. A fault is an ordinary
question that is not answered or takes over a second, and a reader that ends.
"""
import argparse
import collections
import json
import os
import re
import threading
import time

import base
import ways

STEP = {
    "slow": {"steps": ["select cast(cast(a as varchar) !~ '1|2' as int) as a, b from @"], "last": "select count(distinct a) as n from @ where C", "shut": "a is not null", "plain": False},
    "endless": {"steps": ["select cast(cast(a as varchar) in ('1', '2') as int) as a, b from @"], "last": "select a from @ where C limit 1", "shut": "a = 1 or false", "plain": True},
}
COSTLY = {"slow": ways.question(STEP["slow"], 12), "endless": ways.question(STEP["endless"], 40)}
TELLS = re.compile(r"lost|gone|given_up|abandon|left|stuck|stall|behind|orphan|over_time|spare|unwell")


def metrics(port):
    out = {}
    for line in (base.get(port, "/metrics", timeout=5) or "").splitlines():
        if line and line[0] != "#" and TELLS.search(line):
            name, value = line.rsplit(" ", 1)
            out[name] = float(value)
    return out


def of(seen, a, z):
    x = sorted(s for at, s, _ in seen if a <= at < z)
    return {"asked": len(x), "answered": sum(status == 200 for at, _, status in seen if a <= at < z), "middle s": round(x[len(x) // 2], 3), "slowest s": round(x[-1], 3)} if x else {"asked": 0}


def attempt(args, name, askers):
    reader = base.Reader(args.programs, f"{args.label}-{name}-{askers}", args.port, {"logs": args.table, "big": args.big or args.table}, limit=args.limit, flags=args.flags.split())
    top = json.loads(reader.ask("select max(timestamp_ns) as n, min(service_name) as s from big", seconds=30, whole=True).body)["rows"][0]
    ordinary = "select count(*) as n from big where service_name = '{}' and timestamp_ns >= {}".format(top["s"].replace("'", "''"), top["n"] - 3600 * 10 ** 9)
    has = [path for path in ("/readyz", "/healthz") if base.get(args.port, path, timeout=5) is not None]  # some have no `/healthz`
    seen, told, looks, over, was = [], collections.Counter(), {path: [] for path in has}, threading.Event(), metrics(args.port)

    def ask():
        r = reader.beside()
        while not over.is_set():
            at = time.time()
            a = r.ask(ordinary, seconds=5)
            seen.append((at, a.seconds, a.status))
            time.sleep(max(0, 1 - (time.time() - at)))

    def look(path):
        while not over.is_set():
            at = time.time()
            ok = base.get(args.port, path, timeout=5) is not None
            looks[path].append((at, time.time() - at, ok))
            time.sleep(0.2)

    def watch():
        """The most each gauge says and the most memory held, since between two of a count's looks both come and go."""
        while not over.is_set():
            at, m = time.time(), metrics(args.port)
            for k, v in m.items():
                most[k] = max(v, most.get(k, v))
            held.append((at, int(reader.program._read("memory.current") or 0), sum(v for k, v in m.items() if "left_at_work" in k)))
            time.sleep(0.1)

    def costly():
        r = reader.beside()
        for _ in range(2):
            a = r.ask(COSTLY[name], seconds=args.give_up)
            told[str(a.status)] += 1

    most, held = {}, []
    beside = [threading.Thread(target=f, args=x) for f, x in ((ask, ()), (watch, ()), *((look, (path,)) for path in has))]
    for t in beside:
        t.start()
    time.sleep(8)
    began = time.time()
    crew = [threading.Thread(target=costly) for _ in range(askers)]
    for t in crew:
        t.start()
    for t in crew:
        t.join()
    stop = time.time()
    time.sleep(args.after)
    end = time.time()
    now = metrics(args.port)
    over.set()
    for t in beside:
        t.join()
    alive = reader.program.alive()
    out = {"question": name, "askers": askers, "before": of(seen, 0, began), "while they ask": of(seen, began, stop), "after": of(seen, stop, 9e18), "the last 5 s": of(seen, end - 5, 9e18), "told": dict(told),
           **{p: {"no": sum(not ok for at, _, ok in x if at >= began), "slowest s": round(max(s for _, s, _ in x), 2)} for p, x in looks.items()}, "changed": {k: [was.get(k), v] for k, v in now.items() if v != was.get(k)}, "the most said": {k: v for k, v in most.items() if v},
           "said no": {p: no[0] if (no := [[round(at - began, 1), next((n for t, _, n in reversed(held) if t <= at), None)] for at, _, ok in x if not ok and at >= began]) else None for p, x in looks.items()},  # the seconds after they began, and how many were left at work then
           "GiB at the most": round(max(h for _, h, _ in held) / base.GIB, 2), "alive": alive, "processors busy": alive and round(reader.busy(0, 1) or 0, 1)}
    faults = ["the reader ended"] * (not alive) + ["an ordinary question is not answered, or not within a second"] * any(at >= began - 1 and (status != 200 or s > 1) for at, s, status in seen)
    reader.stop()
    return faults, out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--table", required=True, help="one of some 64 files, for the slow question")
    p.add_argument("--big", help="the ordinary asker's, if not the same")
    p.add_argument("--askers", default="1,4,16")
    p.add_argument("--askers-endless", default="15,16,32")
    p.add_argument("--give-up", type=float, default=5)
    p.add_argument("--after", type=float, default=15)
    p.add_argument("--limit", default="8G")
    p.add_argument("--flags", default="")
    p.add_argument("--write-only", action="store_true")
    p.add_argument("--port", type=int, default=28700)
    p.add_argument("--label", default="beside")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    for name, sql in COSTLY.items():
        with open(f"{args.out}/{name}.sql", "w") as f:
            f.write(sql)
    if args.write_only:
        return
    found, kinds = base.Found(args.out, "beside"), {}
    for name, many in (("slow", args.askers), ("endless", args.askers_endless)):
        for askers in map(int, filter(None, many.split(","))):
            faults, what = attempt(args, name, askers)
            print(json.dumps({"faults": faults, **what}), flush=True)
            for x in faults:
                kinds[x] = kinds.get(x, 0) + 1
                found.add(f"{name}: {x}", askers, what, COSTLY[name])
    found.write()
    print(json.dumps({"kinds of fault": kinds}), flush=True)


if __name__ == "__main__":
    main()
