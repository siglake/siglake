"""Many long requests at once: what a server holds of them decompressed, who waits for room, and what becomes of each.

    python3 waiting.py PROGRAMS OUT [--limit 3G] [--workers 1] [--only WORDS] [--flags "..."]

A request of a few megabytes under gzip may come to 250 MiB, and each connection may send one. `together`: so many of one size
at the same instant, each sent again when it is told so, once left alone and once with the server killed while some wait.
`mixed`: small, middling and long ones side by side for half a minute, and how long each kind waits. `gone`: senders that hang
up while they wait, and then one that does not. `as they are`: long bodies that are not compressed at all. Each request has a
row that names it, so that one lost or stored twice is seen. A fault is a server that ends, a status of 500, a request that is
never taken, one acknowledged and not there, one there twice, one there in part, and room that is not given back.
"""
import argparse
import collections
import functools
import json
import os
import random
import threading
import time
import zlib

import base
import late
import longnames
import requests_grown as r
import tablefiles
import three

SIZE = 1000  # letters of a row


@functools.lru_cache(None)
def shared(mib, kind):
    """The part of a request that all of its size have, compressed as far as it goes, and its rows."""
    rng = random.Random(mib)
    words = b" ".join(b"%s=%d" % (rng.choice(three.behind.WORDS), rng.randrange(10 ** 5)) for _ in range(400))
    texts = lambda n: ((late.BASE + i * 1000, words[a:a + SIZE]) for i in range(n) for a in ((i * 7919) % (len(words) - SIZE),))
    squeeze = zlib.compressobj(6, wbits=31) if kind != "as it is" else None
    out, rows, left = [], 0, mib << 20
    if kind == "json":
        out.append(squeeze.compress(b'{"resourceLogs":['))
    while left > 0:
        n = min(12_500, left // (SIZE + 60) + 1)
        if kind == "json":
            part = b'{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"many"}}]},"scopeLogs":[{"logRecords":[' + b",".join(b'{"timeUnixNano":"%d","body":{"stringValue":"%s"}}' % (at, x) for at, x in texts(n)) + b"]}]},"
        else:
            before, head, tail = three.template("logs", SIZE)
            part = late.under("logs", {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": b"many"}}]}}}, b"".join(before + at.to_bytes(8, "little") + head + x + tail for at, x in texts(n)))
        out.append(squeeze.compress(part) if squeeze else part)
        rows, left = rows + n, left - len(part)
    return b"".join(out), squeeze, rows


def request(mib, k, kind="protobuf"):
    """The request, its rows, and its headers. Its own row's service is `req-k`."""
    start, squeeze, rows = shared(mib, kind)
    if kind == "json":
        end = b'{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"req-%d"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"%d","body":{"stringValue":"one"}}]}]}]}' % (k, late.BASE)
    else:
        before, head, tail = three.template("logs", 5)
        end = late.under("logs", {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": b"req-%d" % k}}]}}}, before + late.BASE.to_bytes(8, "little") + head + b"named" + tail)
    if squeeze is None:
        return start + end, rows + 1, {}
    squeeze = squeeze.copy()
    return start + squeeze.compress(end) + squeeze.flush(), rows + 1, {"content-encoding": "gzip"} | ({"content-type": "application/json"} if kind == "json" else {})


class Run:
    def __init__(self, args, name, port):
        self.args, self.name, self.port, self.run = args, name, port, base.make(name)
        self.server = base.Server(args.programs, f"{name}-s", port, self.run, limit=args.limit, workers=args.workers, flags=args.flags.split())
        self.held, self.lock, self.asked = longnames.Held(), threading.Lock(), {}
        self.held.server = self.server
        if not self.server.start(30):
            raise RuntimeError("the server did not start: " + self.server.program.said())

    def send(self, k, body, rows, headers, most=90, timeout=60):
        """One request until it is taken, or until `most` seconds are over. Its answers, and how long it took in all."""
        began, answers = time.time(), []
        with self.lock:
            self.asked[k] = {"rows": rows, "answers": answers}
        while time.time() - began < most and self.server.program.alive():
            at = time.time()
            status, _ = self.server.send(body, headers, timeout=timeout)
            answers.append((status, time.time() - at))
            if status not in (429, 503):
                break
            time.sleep(0.2)
        self.asked[k]["took"] = time.time() - began

    def again(self):
        self.server.stop()
        return self.server.start(180)

    def judged(self, faults, what):
        """What became of each request, once all is stored."""
        said = collections.Counter(str(s) for a in self.asked.values() for s, _ in a["answers"])
        taken = {k for k, a in self.asked.items() if any(s == 200 for s, _ in a["answers"])}
        what |= {"requests": len(self.asked), "answers": dict(said), "taken": len(taken), "own MiB": self.held.anon}
        faults += [f"status {s}" for s in said if s.startswith("5") and s not in ("503", "507")]
        if not self.server.program.alive():
            faults.append("server ended " + self.server.program.how())
            what["words"] = self.server.program.said()[-300:]
            if not self.again():
                faults.append("and at its start")
                return
        want, end, last, since = sum(self.asked[k]["rows"] for k in taken), time.time() + 240, None, time.time()
        while time.time() < end and self.server.program.alive():
            now = tablefiles.looked_at(f"{self.run}/t/logs").get("rows") or 0
            last, since = now, (since if now == last else time.time())
            if now >= want and time.time() - since > 4:
                break
            time.sleep(0.3)
        if not self.server.program.alive():
            faults.append("server ended later " + self.server.program.how())
        self.server.stop()
        reader = base.Reader(self.args.programs, f"{self.name}-r", self.port + 1, {"logs": self.server.table}, limit="8G")
        try:
            a = reader.ask("select service_name as s, count(*) as n from logs group by service_name", seconds=60, whole=True)
            there = {x["s"]: x["n"] for x in json.loads(a.body)["rows"]} if a.status == 200 else {}
        finally:
            reader.stop()
        many, named = there.pop("many", 0), {int(s[4:]): n for s, n in there.items()}
        faults += ["a request acknowledged and not there"] * bool(taken - set(named)) + ["a request there twice"] * any(n > 1 for n in named.values())
        if many != sum(self.asked[k]["rows"] - 1 for k in named):
            faults.append("a request there in part")
        what |= {"rows": last, "there": len(named), "there, not acknowledged": len(set(named) - taken)}

    def over(self):
        self.held.over = True
        self.server.stop()
        base.remove(self.name)


def crew(targets):
    out = [threading.Thread(target=f) for f in targets]
    for c in out:
        c.start()
    return out


def together(args, name, port, n, mib, kind="protobuf", kill=None):
    run, faults, what = Run(args, name, port), [], {}
    bodies = [(k, *request(mib, k, kind)) for k in range(n)]
    what["MB sent, each"] = round(len(bodies[0][1]) / 1e6, 1)
    at = time.time()
    all_ = crew([functools.partial(run.send, *b) for b in bodies])
    if kill is not None:
        time.sleep(kill)
        what["taken before the kill"] = sum(any(s == 200 for s, _ in a["answers"]) for a in run.asked.values())
        if run.server.program.alive():
            run.server.stop()
            for c in all_:
                c.join()  # each is cut, and not sent again: the answers so far are what was said
            if not run.again():
                faults.append("server ended at its start")
    for c in all_:
        c.join()
    what["all answered after"] = round(time.time() - at, 1)
    run.judged(faults, what)
    if kill is None and "server" not in " ".join(faults) and what["taken"] < n and mib <= 256:
        faults.append(f"{n - what['taken']} of {n} never taken")
    run.over()
    return faults, what


def told(asked):
    """How long each kind took, and how often it was told to come again."""
    took = sorted(a["took"] for a in asked if "took" in a)
    return {"requests": len(took), "taken": sum(any(s == 200 for s, _ in a["answers"]) for a in asked), "told 429": sum(s == 429 for a in asked for s, _ in a["answers"]), "middle s": round(took[len(took) // 2], 3), "one of a hundred s": round(took[int(len(took) * 0.99)], 3), "slowest s": round(took[-1], 2)} if took else {}


def mixed(args, name, port, long=8, mib=250, seconds=30, only=None):
    run, faults, what = Run(args, name, port), [], {}
    kinds, number, end = {"small": (0, 4, 0.1), "middling": (5, 2, 0.5), "long": (mib, long, 0)}, iter(range(10 ** 9)), 0
    of = collections.defaultdict(list)
    for size in (0, 5, mib):
        shared(size or 1, "protobuf")

    def keep(kind):
        size, _, pace = kinds[kind]
        while time.time() < end and run.server.program.alive():
            with run.lock:
                k = next(number)
            of[kind].append(k)
            if size:
                run.send(k, *request(size, k))
            else:
                before, head, tail = three.template("logs", SIZE)
                own = lambda service, n: late.under("logs", {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": service}}]}}}, (before + late.BASE.to_bytes(8, "little") + head + b"x" * SIZE + tail) * n)
                run.send(k, own(b"many", 99) + own(b"req-%d" % k, 1), 100, {})
            time.sleep(pace)

    for part in ("without the long", "with them"):
        end = time.time() + (seconds if part == "with them" else 8)
        of.clear()
        for c in crew([functools.partial(keep, kind) for kind, (_, n, _) in kinds.items() for _ in range(n) if kind != "long" or part == "with them"]):
            c.join()
        what[part] = {kind: told([run.asked[k] for k in ks]) for kind, ks in of.items()}
    run.judged(faults, what)
    run.over()
    return faults, what


def gone(args, name, port, leaving=30, mib=250):
    """Senders that hang up after a third of a second, beside some that stay; and then what one alone is told."""
    run, faults, what = Run(args, name, port), [], {}
    number, end, left = iter(range(10 ** 9)), time.time() + 15, [0]

    def leave():
        while time.time() < end and run.server.program.alive():
            with run.lock:
                k = next(number)
            run.send(k, *request(mib, k), most=0.1, timeout=0.3)
            left[0] += 1

    def stay():
        while time.time() < end and run.server.program.alive():
            with run.lock:
                k = next(number)
            run.send(k, *request(mib, k))

    for c in crew([leave] * leaving + [stay] * 4):
        c.join()
    what["hung up"] = left[0]
    time.sleep(6)
    k, at = next(number), time.time()
    run.send(k, *request(mib, k))
    what["one alone after it"] = [[s, round(t, 1)] for s, t in run.asked[k]["answers"]]
    if run.server.program.alive() and [s for s, _ in run.asked[k]["answers"]] != [200]:
        faults.append("room is not given back")
    run.judged(faults, what)
    run.over()
    return faults, what


def cases():
    for n, mib in ((2, 250), (4, 250), (16, 250), (40, 250), (8, 120), (64, 60), (64, 20), (200, 5)):
        yield f"together {n} x {mib} MiB", functools.partial(together, n=n, mib=mib)
        yield f"together {n} x {mib} MiB, killed", functools.partial(together, n=n, mib=mib, kill=random.Random(n * mib).uniform(0.5, 5))
    for n, mib in ((4, 120), (16, 120), (16, 250)):
        yield f"together {n} x {mib} MiB of JSON", functools.partial(together, n=n, mib=mib, kind="json")
    for n in (64, 250):
        yield f"together {n} x 9 MiB as they are", functools.partial(together, n=n, mib=9, kind="as it is")
    yield "mixed", mixed
    yield "mixed, two long", functools.partial(mixed, long=2)
    yield "gone", gone


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--limit", default="3G")
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--only")
    p.add_argument("--flags", default="", help="more for the server, with blanks between")
    p.add_argument("--port", type=int, default=32600)
    p.add_argument("--label", default="waiting")
    args = p.parse_args()
    r.load()
    os.makedirs(args.out, exist_ok=True)
    found, kinds, count = base.Found(args.out, "waiting"), {}, 0
    for case, f in cases():
        if args.only and args.only not in case:
            continue
        count += 1
        try:
            faults, what = f(args, args.label, args.port)
        except Exception as e:  # no result, and not a pass
            faults, what = [], {"driver": repr(e)[:400]}
            found.broke(f"{case}: {repr(e)[:300]}")
            for program in list(base.Capped.running):
                program.stop()
        print(json.dumps({"case": case, "limit": args.limit, "faults": faults, **what}), flush=True)
        for x in faults:
            kinds[x] = kinds.get(x, 0) + 1
            found.add(x, 1, {"case": case, **what}, case)
    found.write()
    print(json.dumps({"cases": count, "kinds of fault": kinds}), flush=True)
    found.end(count)


if __name__ == "__main__":
    main()
