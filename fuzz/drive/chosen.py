"""Rows an index chooses, here and there and in stretches, few and many, of files of one row group and of a thousand: does each build give just those?

    python3 chosen.py PROGRAMS[,PROGRAMS...] OUT [--minutes 10] [--tables one,few,dozen,tens,many] [--made]

The rows are made here and kept as sets of row numbers, one for each thing that can be asked by a word, a phrase, a
field or an attribute, so that what a question chooses is known without another engine. Each question joins one to three
of these, some with a time or a condition no index answers, and asks for the rows, their text, their number, the newest
few or some few; a wrong row, a missing one and one given twice are faults.
"""
import argparse
import json
import os
import random
import threading
import time

import base
import late
import requests_grown as r

ROWS = 60_000  # of each of the requests, and so of a file
TABLES = {"one": 1_000_000, "few": 13_000, "dozen": 4_000, "tens": 1_000, "many": 50}  # the rows of a row group
INDEXES = "time-buckets,group-counts,seg3,positions,fields,minutes,keys,attributes,any-script"
BASE = r.BASE_NS
MOST = 100_000  # rows of an answer, unless a reader is told otherwise


class Rows:
    """The rows of a table and, for each condition, the set of those it chooses, as the bits of a number."""

    def __init__(self, seed, files):
        rng = random.Random(f"chosen-{seed}")
        self.count = ROWS * files
        self.sets, self.bodies, self.times, self.blocks, self.said = {}, [], [], [], []
        every = {w: (lambda i, p=p: rng.random() < p) for w, p in (("half", .5), ("third", .33), ("tenth", .1), ("hundredth", .01), ("thousandth", .001), ("rare", .00005), ("nearly", .97))}
        every |= {"alternate": lambda i: i % 2 == 0, "odd": lambda i: i % 2, "stretch": lambda i: i // 700 % 3 == 1, "block": lambda i: 20_000 <= i % ROWS < 33_000, "firstrow": lambda i: i % ROWS == 0, "lastrow": lambda i: i % ROWS == ROWS - 1, "lastten": lambda i: i % ROWS >= ROWS - 10, "edge": lambda i: i % 1000 in (0, 999) or i % 13_000 in (0, 12_999), "lonely": lambda i: i == 77_777 % self.count, "everyrow": lambda i: True}
        chosen = {name: bytearray((self.count + 7) // 8) for name in every}
        mark = lambda name, i: chosen.setdefault(name, bytearray((self.count + 7) // 8)).__setitem__(i >> 3, chosen[name][i >> 3] | 1 << (i & 7))
        service, left = None, 0
        for i in range(self.count):
            words = [w for w, f in every.items() if f(i)]
            for w in words:
                mark(w, i)
            place = rng.random()
            words += ["place", "order"] if place < .3 else ["order", "place"] if place < .5 else ["place", "an", "order"] if place < .6 else []
            if place < .3:
                mark("phrase", i)
            body = " ".join(words) + rng.choice(("", ".", " x" * rng.randrange(40)))
            if left == 0 or i % ROWS == 0:  # rows of one service stand together, one to a few hundred
                service, left = (f"svc{rng.randrange(6)}", f"host{rng.randrange(60)}"), rng.choice((1, 1, 2, 5, 40, 300))
                self.blocks.append((i, service))
            left -= 1
            level, code, at = rng.choice((1, 5, 9, 9, 9, 13, 17)), rng.randrange(30), BASE + i * 1_000_000 + rng.randrange(-40, 40) * 1_000_000 * 1_000 + i
            for name in (service[0], service[1], f"level{level}", f"code{code}", f"minute{at // 60_000_000_000 % 3}"):
                mark(name, i)
            self.bodies.append(body)
            self.times.append(at)
            self.said.append((level, code))
        self.sets = {k: int.from_bytes(v, "little") for k, v in chosen.items()}
        self.all = (1 << self.count) - 1
        self.order = sorted(range(self.count), key=self.times.__getitem__)

    def request(self, file):
        """The rows of one file, each stretch of a service in a resource of its own."""
        out, first, last = [], file * ROWS, (file + 1) * ROWS
        blocks = [b for b in self.blocks if first <= b[0] < last]
        number = r.field(r.levels("logs")[-2], r.SIGNALS["logs"][1][-1])["number"]
        for (at, (service, host)), (end, _) in zip(blocks, blocks[1:] + [(last, None)]):
            rows = b"".join(r.framed(number, r.row("logs", None, {"time_unix_nano": self.times[i], "severity_number": self.said[i][0], "body": {"string_value": self.bodies[i].encode()}, "attributes": [{"key": b"n", "value": {"int_value": i}}, {"key": b"code", "value": {"string_value": b"%d" % self.said[i][1]}}]})) for i in range(at, end))
            out.append(late.under("logs", {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": service.encode()}}, {"key": b"host", "value": {"string_value": host.encode()}}]}}}, rows))
        return b"".join(out)

    def between(self, low, high):
        out = bytearray((self.count + 7) // 8)
        for i, at in enumerate(self.times):
            if low <= at < high:
                out[i >> 3] |= 1 << (i & 7)
        return int.from_bytes(out, "little")


def numbers(bits):
    text = bin(bits)[:1:-1]
    out, at = [], text.find("1")
    while at >= 0:
        out.append(at)
        at = text.find("1", at + 1)
    return out


def condition(rng, rows):
    """What is asked, in SQL, and the rows it chooses."""
    words = ["half", "third", "tenth", "hundredth", "thousandth", "rare", "nearly", "alternate", "odd", "stretch", "block", "firstrow", "lastrow", "lastten", "edge", "lonely", "everyrow"]
    s, pick = rows.sets, rng.randrange(13)
    a, b = rng.sample(words, 2)
    if pick < 4:
        return f"word_terms(body, '{a}')", s[a]
    if pick == 4:
        return f"word_terms(body, '{a} {b}')", s[a] & s[b]
    if pick == 5:
        return f"word_any(body, '{a} {b}')", s[a] | s[b]
    if pick == 6:
        return "word_phrase(body, 'place order')", s["phrase"]
    if pick == 7:
        return "word_prefix(body, 'last')", s["lastrow"] | s["lastten"]
    if pick == 8:
        return "word_pattern(body, '*dth')", s["hundredth"] | s["thousandth"]
    if pick == 9:
        k = rng.randrange(6)
        return f"service_name = 'svc{k}'", s[f"svc{k}"]
    if pick == 10:
        k = rng.randrange(60)
        return f"resource_attributes['host'] = 'host{k}'", s.get(f"host{k}", 0)
    if pick == 11:
        k = rng.randrange(30)
        return f"log_attributes['code'] = '{k}'", s[f"code{k}"]
    ks = rng.sample(range(30), 3)
    return "log_attributes['code'] in (" + ", ".join(f"'{k}'" for k in ks) + ")", s[f"code{ks[0]}"] | s[f"code{ks[1]}"] | s[f"code{ks[2]}"]


def question(rng, rows):
    """SQL, the kind of its answer, and what the answer has to be."""
    where, bits = condition(rng, rows)
    for _ in range(rng.choice((0, 0, 1, 1, 2))):
        more, others = condition(rng, rows)
        how = rng.randrange(4)
        where, bits = [(f"{where} and {more}", bits & others), (f"({where} or {more})", bits | others), (f"{where} and not {more}", bits & ~others & rows.all), (f"{where} and {more}", bits & others)][how]
    if rng.random() < .25:  # no index says this
        level = rng.choice((1, 5, 9, 13, 17))
        where, bits = f"({where}) and severity_number = {level}", bits & rows.sets[f"level{level}"]
    if rng.random() < .3:
        a, b = sorted(rng.sample(rows.times, 2))
        where, bits = f"({where}) and timestamp_ns >= {a} and timestamp_ns < {b}", bits & rows.between(a, b)
    n, kind = "log_attributes_int['n']", rng.choice(("rows", "rows", "text", "all", "count", "newest", "newest", "oldest", "some", "sums", "levels"))
    if kind == "rows":
        return f"select {n} as n from logs where {where}", kind, bits, 0
    if kind == "text":
        return f"select {n} as n, body as h from logs where {where}", kind, bits, 0
    if kind == "all":
        return f"select {n} as n, body as h, service_name as s, log_attributes['code'] as c, timestamp_ns as t from logs where {where} and {n} % 7 = 3", kind, bits, 0
    if kind == "count":
        return f"select count(*) as n from logs where {where}", kind, bits, 0
    if kind == "sums":
        return f"select count(distinct body) as d, sum({n}) as s, min({n}) as a, max({n}) as b from logs where {where}", kind, bits, 0
    if kind == "levels":
        return f"select severity_number as k, count(*) as n, max({n}) as m from logs where {where} group by severity_number", kind, bits, 0
    most = rng.choice((1, 3, 20, 100, 1000, 5000))
    if kind == "some":
        return f"select {n} as n from logs where {where} limit {most}", kind, bits, most
    return f"select {n} as n, body as h from logs where {where} order by timestamp_ns {'desc' if kind == 'newest' else 'asc'} limit {most}", kind, bits, most


def wrong(rows, kind, bits, most, got):
    """What is not so in an answer, or None."""
    if kind == "count":
        return None if got[0]["n"] == bin(bits).count("1") else f"{got[0]['n']} counted for {bin(bits).count('1')}"
    if kind == "sums":
        true = numbers(bits)
        want = {"d": len({rows.bodies[i] for i in true}), "s": sum(true) if true else None, "a": true[0] if true else None, "b": true[-1] if true else None}
        return None if {**dict.fromkeys(want), **got[0]} == want else f"{got[0]} for {want}"  # what is null is not said
    if kind == "levels":
        want = {}
        for level in (1, 5, 9, 13, 17):
            its = numbers(bits & rows.sets[f"level{level}"])
            if its:
                want[level] = (len(its), its[-1])
        have = {x["k"]: (x["n"], x["m"]) for x in got}
        return None if have == want and len(got) == len(want) else f"{have} for {want}"
    have = [x["n"] for x in got]
    if kind == "some":
        true = bin(bits).count("1")
        if len(have) != min(true, most) or len(set(have)) != len(have):
            return f"{len(have)} rows, {len(set(have))} different, for {min(true, most)}"
        return None if all(bits >> i & 1 for i in have) else "a row that was not chosen"
    if kind in ("newest", "oldest"):
        want = []
        for i in reversed(rows.order) if kind == "newest" else rows.order:
            if len(want) == most:
                break
            if bits >> i & 1:
                want.append(i)
        if have != want:
            return f"{len(have)} rows for {len(want)}, or in another order"
    else:
        want = [i for i in numbers(bits) if kind != "all" or i % 7 == 3]
        if len(want) > MOST and len(have) == MOST == len(set(have)) and not set(have) - set(want):
            want = sorted(have)  # an answer has no more rows, and says so
        if sorted(have) != want:
            return f"{len(have)} rows, {len(set(have))} different, for {len(want)}: {len(set(want) - set(have))} missing, {len(set(have) - set(want))} not asked for"
    if kind != "rows" and any(x["h"] != rows.bodies[x["n"]] for x in got):
        return "another row's text"
    if kind == "all" and any((x["c"], x["t"]) != (str(rows.said[x["n"]][1]), rows.times[x["n"]]) or not rows.sets[x["s"]] >> x["n"] & 1 for x in got):
        return "another row's columns"
    return None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=10)
    p.add_argument("--tables", default=",".join(TABLES))
    p.add_argument("--files", type=int, default=3)
    p.add_argument("--askers", type=int, default=3)
    p.add_argument("--writer", help="the programs that make the tables, if not the first")
    p.add_argument("--made", action="store_true", help="the tables of a run before this one, of the same seed")
    p.add_argument("--seed", type=int, default=1, help="the rows'")
    p.add_argument("--draw", type=int, default=1, help="the questions'")
    p.add_argument("--altered", action="store_true", help="one row in a hundred of the known answer is not so, to see that it is noticed")
    p.add_argument("--flags", default="", help="more for the reader, with blanks between")
    p.add_argument("--port", type=int, default=29400)
    args = p.parse_args()
    r.load()
    os.makedirs(args.out, exist_ok=True)
    builds = {os.path.basename(x.rstrip("/")): x for x in args.programs.split(",")}
    rows, urls = Rows(args.seed, args.files), {}
    for k, t in enumerate(args.tables.split(",")):
        if args.made:
            urls[t] = f"file://{base.place('chosen-' + t)}/t/logs"
            continue
        run = base.make(f"chosen-{t}")
        server = base.Server(args.writer or next(iter(builds.values())), f"chosen-{t}-s", args.port + 90 + k, run, limit="8G", flags=["--commit-interval-secs", "0.1", "--max-batch-age-secs", "0.3", "--max-segment-age-secs", "0.05", "--max-body-mb", "200", "--merge=false", "--row-group-rows", str(TABLES[t]), "--index", INDEXES])
        if not server.start():
            raise SystemExit("the server did not start: " + server.program.said())
        for f in range(args.files):
            status, said = server.send(rows.request(f))
            if status != 200 or server.committed((f + 1) * ROWS, 120) != (f + 1) * ROWS:
                raise SystemExit(f"a request of the table got {status} {said}, or its rows were not stored")
        time.sleep(2)
        server.program.signal(15)
        server.program.process.wait(60)
        urls[t] = server.table
    if args.altered:
        rng = random.Random(9)
        for i in rng.sample(range(rows.count), rows.count // 100):
            for name in rng.sample(sorted(rows.sets), 3):
                rows.sets[name] ^= 1 << i
    print(json.dumps({"tables": urls}), flush=True)
    readers = {(t, b): base.Reader(x, f"chosen-{t}-{b}", args.port + 10 * i + j, {"logs": urls[t]}, limit="8G", flags=args.flags.split()) for i, t in enumerate(urls) for j, (b, x) in enumerate(builds.items())}
    found, lock, count, end, failed = base.Found(args.out, "chosen"), threading.Lock(), {}, time.time() + args.minutes * 60, []

    def ask(k):
        rng, mine = random.Random(f"{args.draw}-{k}"), {key: reader.beside() for key, reader in readers.items()}
        while time.time() < end:
            sql, kind, bits, most = question(rng, rows)
            t = rng.choice(list(urls))
            for b in builds:
                a = mine[t, b].ask(sql, seconds=30, whole=True)
                amiss = f"status {a.status} {a.body[:160].decode(errors='replace')}" if a.status != 200 else wrong(rows, kind, bits, most, json.loads(a.body)["rows"])
                with lock:
                    count[b, t, kind] = count.get((b, t, kind), 0) + 1
                    if amiss:
                        found.add(f"{b} {t} {kind}: {'status ' + str(a.status) if a.status != 200 else 'a wrong answer'}", len(sql), {"wrong": amiss, "chosen": bin(bits).count("1")}, sql)

    def keep(k):
        try:
            ask(k)
        except BaseException as e:
            failed.append(repr(e)[:300])
            raise

    crew = [threading.Thread(target=keep, args=(k,)) for k in range(args.askers)]
    for c in crew:
        c.start()
    for c in crew:
        c.join()
    for reader in readers.values():
        reader.stop()
    found.write()
    print(json.dumps({"asked": {f"{b} {t}": sum(n for (x, y, _), n in count.items() if (x, y) == (b, t)) for t in urls for b in builds}, "kinds": {k: sum(n for (_, _, x), n in count.items() if x == k) for k in sorted({k for _, _, k in count})}, "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}, "askers that failed": failed}, indent=1), flush=True)
    if failed or not count:
        raise SystemExit("an asker failed, or nothing was asked: this run says nothing")


if __name__ == "__main__":
    main()
