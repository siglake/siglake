"""A value a request says once beside many rows, behind plain rows of other scopes that wait in the same log.

    python3 behind.py PROGRAMS OUT [--minutes 20] [--lanes 3] [--limit 3G] [--only WORDS] [--again FILE] [--log-by PROGRAMS]

A small request that says a long value once is stored in little memory when it comes alone. Behind half a million plain rows
that are in no file yet it is one more part of the same batch, and a start reads both back from the log at once. So plain
requests are sent first, each of a scope of its own, then the one with the long value; all are acknowledged, and the server is
killed before the batch is written, and started. Then the same is done and the server left alone. A fault is a server that
ends, a start that ends, a row lost or doubled, and a value of another length. `--log-by`: the log is another build's, and
the start is this one's.
"""
import argparse
import gzip
import json
import multiprocessing
import os
import random
import time

import base
import requests_grown as r
import tablefiles

LONG = ((9 << 20, 1300), (1 << 20, 50_000), (1 << 16, 200_000), (4096, 500_000))  # its bytes, and its rows
PLAIN = ((40, 12_800, 940), (8, 12_500, 940), (51, 10_000, 940), (26, 20_000, 400))  # requests, the rows of each, the letters of a row
WORDS = [w.encode() for w in "GET POST /api/v1/orders /api/v1/users status latency_ms user_id trace retry timeout connection refused upstream payment checkout cache miss hit ERROR INFO WARN handler request completed in bytes host pod region shard partition offset lag consumer producer".split()]
MADE = {}


def plain(sig, requests, rows, size, words=False):
    """Requests of ordinary rows, each under a scope and a resource of its own, zipped as a sender does. `words`: of a few hundred words, and not of letters drawn at random."""
    key = (sig, requests, rows, size, words)
    if key not in MADE:
        text = ("body", {"string_value": b"%s"}) if sig in ("logs", "events") else None
        rng = random.Random(size)
        pool, out = b" ".join(b"%s=%d" % (rng.choice(WORDS), rng.randrange(10 ** rng.randrange(1, 7))) for _ in range(200_000)) if words else os.urandom(1 << 20).hex().encode(), []
        for k in range(requests):
            def own(i):
                at = (i * 7919 + k * 104_729) % (len(pool) - size)
                words = pool[at:at + size]
                more = {"body": {"string_value": words}} if text else {"attributes": [{"key": b"words", "value": {"string_value": words}}]}
                return r.row(sig, 10_000_000 + k * rows + i, more)
            above = {1: r.merged(r.said_at(r.levels(sig)[1], ["resource", "attributes", "value", "string_value"], b"service-%d" % k), {}), 2: r.said_at(r.levels(sig)[2], ["scope", "name"], b"scope-%d" % k)}
            if len(r.levels(sig)) > 4:
                above[len(r.levels(sig)) - 3] = {}
            out.append((gzip.compress(r.request(sig, above, own, rows), 1), rows))
        MADE.clear()
        MADE[key] = out
    return MADE[key]


def fields(sig):
    """Every text or bytes said once above the rows, as [level, path]."""
    at, own = r.levels(sig), r.SIGNALS[sig][1]
    for level in range(1, len(at) - 1):
        for path in r.leaves(at[level]):
            last = at[level]
            for name in path:
                last = r.field(last, name)["type"]
            if path[0] != own[level] and path[0] not in ("gauge", "sum", "histogram", "exponential_histogram", "summary") and last in ("string", "bytes"):
                yield [level, path]


def cases():
    """The first length behind the first plain rows for every field of every kind, before any other pair of them."""
    for size, rows, before in [(*LONG[0], PLAIN[0]), (*LONG[1], PLAIN[0]), (*LONG[0], PLAIN[2]), (*LONG[2], PLAIN[0]), (*LONG[3], PLAIN[0]), (*LONG[0], PLAIN[1]), (*LONG[1], PLAIN[2]), (*LONG[0], PLAIN[3])]:
        for sig in ("logs", "traces", "gauge", "events"):
            for said in sorted(fields(sig), key=lambda s: len(s[1])):  # the plainest first: a name, a version, an address
                yield {"kind": "once", "signal": sig, "said": [[*said, 1]], "size": size, "rows": rows, "times": 1, "behind": list(before)}


def stored(server, want, most):
    """Wait until the table has `want` rows by its files. What it has at last."""
    end, have = time.time() + most, None
    while time.time() < end and server.program.alive():
        try:
            have = tablefiles.looked_at(server.table[7:]).get("rows") or 0
        except (OSError, ValueError):
            pass
        if have is not None and have >= want:
            break
        time.sleep(0.3)
    return have


def attempt(args, name, port, w):
    sig = w["signal"]
    r.load()
    before, case = plain(sig, *w["behind"]), r.Case(**w)
    faults, seen = [], {}
    for part in ("killed", "left alone"):
        run = base.make(name)
        late = ["--max-batch-age-secs", "120"] if part == "killed" else []
        by = args.log_by or args.programs if part == "killed" else args.programs
        make = lambda programs, flags: base.Server(programs, f"{name}-s", port, run, limit=args.limit, flags=["--commit-interval-secs", "0.2", *flags, *(r.EVENTS if sig == "events" else [])], shape=r.SIGNALS[sig][2])
        server, what = make(by, late), {}
        seen[part] = what
        if not server.start(30):
            raise RuntimeError("the server did not start: " + server.program.said())
        want, got = 0, []
        for z, rows in before:
            status, _ = server.send(z, {"content-encoding": "gzip"}, r.SIGNALS[sig][3])
            got.append(status)
            want += rows * (status == 200)
        for body, rows in case.bodies():
            status, _ = server.send(gzip.compress(body, 1), {"content-encoding": "gzip"}, r.SIGNALS[sig][3])
            got.append(status)
            want += rows * (status == 200)
        what["answers"], what["rows"] = {str(s): got.count(s) for s in set(got)}, want
        if got.count(200) != len(got):
            faults.append("not every request was taken")
        if part == "killed":
            what["in files when killed"] = tablefiles.looked_at(server.table[7:]).get("rows") if os.path.isdir(f"{run}/t/logs/metadata") else 0
            what["GiB before"] = server.program.alive() and round((server.program.peak() or 0) / base.GIB, 2)
            if not server.program.alive():
                faults.append(f"server ended {server.program.how()} before it was killed")
            server.stop()
            server = make(args.programs, [])
            up = server.start(120)
            have = stored(server, want, args.wait) if up else None
            if not server.program.alive():
                again = 0
                for _ in range(2):
                    if server.start(120):
                        stored(server, want, args.wait)
                    again += not server.program.alive()
                    if server.program.alive():
                        break
                faults.append(f"server ended {server.program.how() if again else 'once'} at its start, and at {again} starts of 2 more")
                what["words"] = server.program.said() if again else ""
                have = stored(server, want, 5) if server.program.alive() else None
        else:
            have = stored(server, want, args.wait)
            if not server.program.alive():
                faults.append(f"server ended {server.program.how()} (left alone)")
                again = sum(1 for _ in range(2) if not (server.start(120) and stored(server, want, args.wait) is not None and server.program.alive()) or server.stop())
                what["starts that ended after"] = again
        what["in files"] = have
        what["GiB"] = server.program.alive() and round((server.program.peak() or 0) / base.GIB, 2)
        if server.program.alive() and have != want:
            faults.append(f"{'rows acknowledged and not there' if (have or 0) < want else 'rows there more than once'} ({part})")
        elif server.program.alive() and sig == "logs" and r.longest(sig, *w["said"][0][:2]):
            column = r.longest(sig, *w["said"][0][:2])
            reader = base.Reader(args.programs, f"{name}-r", port + 1, {"logs": server.table}, limit="6G", log=f"{run}/reader.log")
            a = reader.ask(f"select max(octet_length({column})) as b, count(*) as n from logs", seconds=60, whole=True)
            reader.stop()
            if a.status == 200:
                x = json.loads(a.body)["rows"][0]
                if x["n"] != want or w["size"] > 1000 and x["b"] != w["size"]:
                    faults.append(f"a reader gives other rows or another length ({part})")
                    what["read"] = x
            else:
                what["read"] = [a.status, a.body[:120].decode(errors="replace")]
        server.stop()
        base.remove(name)
    return faults, seen


def work(args, k, todo, done):
    for w in iter(todo.get, None):
        at = time.time()
        try:
            faults, seen = attempt(args, f"{args.label}-{k}", args.port + 2 * k, w)
        except Exception as e:
            faults, seen = [], {"driver": repr(e)[:300]}
        done.put((w, faults, dict(seen, took=round(time.time() - at, 1))))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=20)
    p.add_argument("--lanes", type=int, default=3)
    p.add_argument("--limit", default="3G")
    p.add_argument("--wait", type=float, default=240, help="seconds the rows may take to be in files")
    p.add_argument("--port", type=int, default=30500)
    p.add_argument("--label", default="behind")
    p.add_argument("--only", help="a part of the case's name")
    p.add_argument("--again")
    p.add_argument("--log-by")
    args = p.parse_args()
    r.load()
    os.makedirs(args.out, exist_ok=True)
    if args.again:
        with open(args.again) as f:
            todos = [json.loads(line) for line in f if line.strip()]
    else:
        todos = [w for w in cases() if not args.only or args.only in r.Case(**w).name()]
    context = multiprocessing.get_context("fork")
    todo, done = context.Queue(), context.Queue()
    crew = [context.Process(target=work, args=(args, k, todo, done), daemon=True) for k in range(args.lanes)]
    for c in crew:
        c.start()
    end, out, left, found, kinds = time.time() + args.minutes * 60, 0, iter(todos), base.Found(args.out, "behind"), {}
    count = 0
    while True:
        while out < args.lanes and time.time() < end:
            w = next(left, None)
            if w is None:
                break
            todo.put(w)
            out += 1
        if not out:
            break
        w, faults, seen = base.heard(done, crew)
        out, count = out - 1, count + 1
        name = r.Case(**w).name() + f", behind {w['behind'][0]} x {w['behind'][1]} plain rows"
        print(json.dumps({"case": name, "faults": faults, **seen, "again": w}), flush=True)
        if "driver" in seen:
            found.broke(seen["driver"])
        for x in faults:
            kinds[x] = kinds.get(x, 0) + 1
            found.add(f"{r.Case(**w).group()}: {x}", w["size"] * w["rows"], {"name": name, "case": w, **seen}, json.dumps(w))
    for _ in crew:
        todo.put(None)
    found.write()
    print(json.dumps({"cases": count, "of": len(todos), "kinds of fault": kinds}), flush=True)
    found.end(count)


if __name__ == "__main__":
    main()
