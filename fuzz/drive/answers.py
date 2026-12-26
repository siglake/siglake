"""Ask questions whose answers are known: the rows are made here, kept in SQLite as well, and each question is asked of both.

    python3 answers.py PROGRAMS[,PROGRAMS…] OUT [--minutes 10] [--tables mixed,groups,values,long,many] [--askers 4] [--shared] [--only WORDS]

Each of the PROGRAMS answers every question: where one is right and another is not, the difference is between the two.
A question is made of a choice of columns, a condition grown at random, and one of the shapes a question may have
(rows in an order, the different ones, groups, one line, places in a window, a join by a key, sets of rows). Where rows
may come in more than one order it is only asked for what every such order gives.
"""
import argparse
import json
import os
import queue
import random
import re
import shutil
import sqlite3
import sys
import threading
import time

import base
import requests_grown as r

WORDS = "alpha beta gamma delta error failed order charge charged Zürich timeout 100% under_score O'Brien".split()

# A table: how many requests of how many rows, what a server is told, and which rows are long.
TABLES = {
    "mixed": dict(requests=20, rows=1000, long=211, most=1 << 20, values=300, flags=["--row-group-rows", "500", "--merge=false"]),
    "groups": dict(requests=6, rows=2500, long=0, most=0, values=40, flags=["--row-group-rows", "3", "--merge=false"]),
    "long": dict(requests=8, rows=2500, long=2503, most=24 << 20, values=30, flags=["--merge-factor", "3", "--merge-min-level-rows", "1000"]),
    "many": dict(requests=8, rows=25000, long=0, most=0, values=8, fresh=1500, flags=["--merge-factor", "3", "--merge-min-level-rows", "1000"]),
    # every group has rows in many files, of which each is read by itself; a few rows are long
    "scattered": dict(requests=64, rows=2000, long=5003, most=3 << 20, values=24, pool=30_000, flags=["--merge=false"]),
    # the same of fewer groups, which most limits and offsets asked for come near the end of
    "shared": dict(requests=64, rows=2000, long=5003, most=3 << 20, values=24, pool=5000, flags=["--merge=false"]),
    "values": dict(requests=12, rows=5000, long=0, most=0, values=1200, flags=["--merge-factor", "3", "--merge-min-level-rows", "1000"]),
}


def rows_of(name, seed):
    """The rows of a table, request by request: (n, ts, sev, svc, body, u, c, m, d)."""
    t, rng = TABLES[name], random.Random(f"{name}-{seed}")
    n, pool = 0, [f"{rng.randrange(1 << 40):011x}" + rng.choice("abc") * rng.randrange(t["values"]) for _ in range(t.get("pool", 0))]
    for k in range(t["requests"]):
        out = []
        for i in range(t["rows"]):
            n += 1
            body = " ".join(rng.choice(WORDS) for _ in range(rng.randrange(7)))
            if t["long"] and n % t["long"] == 0:
                body = (body + " ") + rng.choice("xyzü ") * rng.randrange(1 << 10, t["most"])
            u = f"{rng.randrange(1 << 40):011x}" + rng.choice("abc") * rng.randrange(t["values"])
            if t.get("fresh"):  # text no two rows share and nothing makes small
                u += "%0*x" % (t["fresh"], rng.getrandbits(4 * t["fresh"]))
            if pool:
                u = rng.choice(pool)
            elif out and rng.random() < 0.3:
                u = rng.choice(out)[5]
            out.append((n, r.BASE_NS + (n * 7919 % 1000003) * 1000 + n % 1000, rng.choice((0, 1, 5, 9, 9, 9, 13, 17, 24)), f"s{k % 3}", body, u, rng.choice(("200", "404", "500", "-1", "")), rng.choice((None, None, "x", "y", "Y", " z")), rng.choice((None, 0, 1, -7, 2 ** 53 + 1, -2 ** 63, 2 ** 63 - 1))))
        yield f"s{k % 3}", out


def make(programs, name, port, seed, label):
    """The table and its twin. Their addresses."""
    run = base.make(f"{label}-{name}")
    server = base.Server(programs, f"{label}-{name}-s", port, run, limit="8G", flags=["--commit-interval-secs", "0.1", "--max-batch-age-secs", "0.3", "--max-segment-age-secs", "0.05", "--max-body-mb", "200", *TABLES[name]["flags"]])
    if not server.start():
        raise SystemExit("the server did not start: " + server.program.said())
    twin = sqlite3.connect(f"{run}/twin.db")
    twin.execute("create table logs (n integer, ts integer, sev integer, svc text, body text, u text, c text, m text, d integer)")
    sent = 0
    for svc, rows in rows_of(name, seed):
        def one(i):
            n, ts, sev, _, body, u, c, m, d = rows[i]
            more = [{"key": b"n", "value": {"int_value": n}}, {"key": b"u", "value": {"string_value": u.encode()}}, {"key": b"c", "value": {"string_value": c.encode()}}]
            more += [{"key": b"m", "value": {"string_value": m.encode()}}] if m is not None else []
            more += [{"key": b"d", "value": {"int_value": d}}] if d is not None else []
            return r.row("logs", None, {"time_unix_nano": ts, "severity_number": sev, "body": {"string_value": body.encode()}, "attributes": more})
        body = r.request("logs", {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": svc.encode()}}]}}}, one, len(rows))
        status, said = server.send(body)
        if status != 200:
            raise SystemExit(f"a request of the table got {status} {said}")
        twin.executemany("insert into logs values (?,?,?,?,?,?,?,?,?)", rows)
        sent += len(rows)
        if server.committed(sent, 120) != sent:
            raise SystemExit("the table's rows were not committed")
    twin.commit()
    twin.close()
    time.sleep(3)
    server.program.signal(15)
    server.program.process.wait(60)
    return server.table, f"{run}/twin.db"


# What can be named: how Siglake says it, how the twin does, and what it is.
COLUMNS = {
    "n": ("log_attributes_int['n']", "n", "int"), "ts": ("timestamp_ns", "ts", "int"), "sev": ("severity_number", "sev", "int"), "svc": ("service_name", "svc", "text"), "body": ("body", "body", "text"),
    "u": ("log_attributes['u']", "u", "text"), "c": ("log_attributes['c']", "c", "text"), "m": ("log_attributes['m']", "m", "text"), "d": ("log_attributes_int['d']", "d", "int"),
    "size": ("length(body)", "length(body)", "int"), "rest": ("substr(body, 3, 40)", "substr(body, 3, 40)", "text"), "low": ("lower(log_attributes['m'])", "lower(m)", "text"), "part": ("substr(log_attributes['u'], 1, 2)", "substr(u, 1, 2)", "text"),
    "null": ("log_attributes['none']", "null", "text"), "or": ("coalesce(log_attributes['m'], log_attributes['c'])", "coalesce(m, c)", "text"), "tens": ("severity_number % 5", "sev % 5", "int"),
}
FEW = ["sev", "svc", "c", "m", "low", "part", "or", "tens", "null", "d"]
LIMITS = [0, 1, 1, 2, 5, 10, 10, 100, 1000, 1001, 8191, 8192, 8193, 20000, 65536, 10 ** 6, 2 ** 31 - 1, 2 ** 31, 10 ** 12, 2 ** 63 - 1]


class Made:
    """One question, as each of the two is asked it."""

    def __init__(self, rng, sample, most=2 ** 63, best=0.0, other=False, groups=0):
        self.groups = groups  # how many the key of most groups has, where questions are to come near that many
        self.rng, self.sample, self.limits, self.best, self.other = rng, sample, [n for n in LIMITS if n <= most], best, other
        self.kind, self.ours, self.theirs = self.shape()

    def constant(self, c):
        """A value of the column that is there, or nearly."""
        rng = self.rng
        row = rng.choice(self.sample)
        v = row[c]
        if COLUMNS[c][2] == "int":
            v = 0 if v is None else v
            v = rng.choice((v, v, v, max(v - 1, -2 ** 63), min(v + 1, 2 ** 63 - 1), 0))
            return str(v) if v > -2 ** 63 else "(-9223372036854775807 - 1)"
        v = "" if v is None else v[:200]
        if rng.random() < 0.2:
            v = v[:rng.randrange(len(v) + 1)] + rng.choice(("", "", "a", "~"))
        return "'" + v.replace("'", "''") + "'"

    def term(self):
        rng = self.rng
        c = rng.choice(list(COLUMNS))
        ours, theirs, kind = COLUMNS[c]
        way = rng.random()
        if way < 0.5:
            tail = f" {rng.choice(('=', '=', '=', '<>', '<', '<=', '>', '>='))} {self.constant(c)}"
        elif way < 0.62:
            tail = rng.choice((" is null", " is not null"))
        elif way < 0.76:
            tail = rng.choice((" in (", " not in (")) + ", ".join(self.constant(c) for _ in range(rng.choice((1, 2, 5, 30)))) + rng.choice((")", ")", ", null)"))
        elif way < 0.86:
            tail = rng.choice((" between ", " not between ")) + self.constant(c) + " and " + self.constant(c)
        elif kind == "text":
            word = rng.choice(WORDS + ["", "a", "xx", "s1"]).replace("'", "''")
            tail = rng.choice((" like '", " not like '")) + rng.choice(("%", "", "_")) + word + rng.choice(("%", "%", "")) + "'"
        else:
            tail = f" is distinct from {self.constant(c)}"
            return ours + tail, theirs + tail.replace("is distinct from", "is not")
        return ours + tail, theirs + tail

    def condition(self, depth=2):
        rng = self.rng
        if depth == 0 or rng.random() < 0.35:
            return self.term()
        if rng.random() < 0.2:
            a = self.condition(depth - 1)
            return f"not ({a[0]})", f"not ({a[1]})"
        word = rng.choice((" and ", " or "))
        parts = [self.condition(depth - 1) for _ in range(rng.choice((2, 2, 3)))]
        return tuple("(" + word.join(p[k] for p in parts) + ")" for k in (0, 1))

    def where(self, often=0.7):
        if self.rng.random() > often:
            return "", ""
        a = self.condition()
        return " where " + a[0], " where " + a[1]

    def limit(self):
        rng = self.rng
        if rng.random() < 0.25:
            return ""
        return f" limit {rng.choice(self.limits)}" + (f" offset {rng.choice(self.limits)}" if rng.random() < 0.4 else "")

    def said(self, names):
        return tuple(", ".join(f"{COLUMNS[c][k]} as {self.named(c)}" for c in names) for k in (0, 1))

    @staticmethod
    def named(c):
        return "k_" + c

    def order(self, keys):
        return " order by " + ", ".join(f"{k} {self.rng.choice(('asc', 'desc'))} nulls {self.rng.choice(('first', 'last'))}" for k in keys)

    def aggregates(self):
        rng, out = self.rng, []
        for i in range(rng.choice((1, 1, 2, 3))):
            c = rng.choice([c for c in COLUMNS if c not in ("null",)])
            ours, theirs, kind = COLUMNS[c]
            if rng.random() < 0.3:
                pair = ("count(*)", "count(*)")
            elif kind == "int" and c not in ("ts", "d") and rng.random() < 0.4:
                pair = (f"sum({ours})", f"sum({theirs})")
            else:
                f = rng.choice(("max", "min", "max", "count", "count(distinct"))
                pair = tuple(f"{f}({x})" if "(" not in f else f"count(distinct {x})" for x in (ours, theirs))
            if rng.random() < 0.12:
                a = self.term()
                pair = tuple(p + f" filter (where {x})" for p, x in zip(pair, a))
            out.append(tuple(f"{p} as v{i}" for p in pair))
        return out

    def some(self):
        """How many of the best are asked for, and from which on: about where another way is taken as often as not."""
        rng = self.rng
        if self.groups and rng.random() < 0.85:  # a window that ends, or begins, among the last of them or in their middle
            end = max(1, int(self.groups * rng.choice((0.2, 0.5, 0.6, 0.75, 0.9, 0.98, 1, 1.02, 1.5, 1.9))) + rng.choice((-1, 0, 1)))
            offset = rng.choice((0, 0, 0, 1, end // 3, end // 2, max(0, end - 10)))
            return f" limit {max(1, end - offset)}" + (f" offset {offset}" if offset else "")
        limit = rng.choice((1, 3, 10, 100, 1000, 2500, 3000, 3700, 5000, 9000, 9999, 10_000, 10_001, 12_000, 40_000, 10 ** 6))
        offset = rng.choice((0, 0, 0, 1, 10, 999, 1000, 5000, 9000, 9999, 10_000, 15_000, 29_990, 10 ** 6, 10 ** 12))
        offset = rng.choice((offset, max(0, 10_000 - limit))) if limit < 10_000 else offset
        return f" limit {limit}" + (f" offset {offset}" if offset else "")

    def best_of(self, name="logs"):
        """The best groups by one thing no two of them share, or the first of what is different: (the question, the twin's, its columns)."""
        rng = self.rng
        w = self.where(0.2 if self.groups else 0.5)
        c = rng.choice(("u", "u", "u", "u", *("u",) * (12 if self.groups else 0), "rest", "or", "c", "part", "m", "sev"))
        ours, theirs, _ = COLUMNS[c]
        nulls = lambda: rng.choice(("", " nulls first", " nulls last")) if c not in ("m", "or", "c") else rng.choice((" nulls first", " nulls last"))
        tail = self.some()
        if rng.random() < 0.4:
            way = rng.choice(("asc", "desc"))
            own = nulls() or (" nulls last" if way == "asc" else " nulls first")
            group = rng.random() < 0.3
            text = lambda x: f"select {x} as k, count(*) as v from {name}{{}} group by 1 order by k {way}{own}{tail}" if group else f"select distinct {x} as k from {name}{{}} order by k {way}{own}{tail}"
            return text(ours).format(w[0]), text(theirs).format(w[1]), ["k", "v"] if group else ["k"]
        what, f = rng.choice(("n", "ts")), rng.choice(("max", "max", "min"))
        way = rng.choice(("desc", "desc", "asc") if f == "max" else ("asc", "asc", "desc"))
        more = rng.choice(("", "", "", ", count(*) as a"))
        text = lambda x, v: f"select {x} as k, {f}({v}) as v{more} from {name}{{}} group by 1 order by {rng_by} {way} nulls last{tail}"
        rng_by = rng.choice(("v", "2"))
        return text(ours, COLUMNS[what][0]).format(w[0]), text(theirs, COLUMNS[what][1]).format(w[1]), ["k", "v"]

    def of_best(self, two):
        """The best groups, and the best groups within another question."""
        rng = self.rng
        a = self.best_of()
        way = rng.choice(("alone", "alone", "alone", "grouped again", "best again", "joined", "in", "both", "beside", "windowed", "counted") + (("other", "other joined", "other beside") if self.other else ()))
        if way == "alone":
            return "best alone", a[0], a[1]
        name = "other" if way.startswith("other") else "logs"
        b, w = self.best_of(name), self.where(0.6)
        u = COLUMNS["u"]
        # what tells one set of groups from another where the groups themselves are not shown
        sign = ", sum(v % 1000003) as s" if "v" in a[2] else ", sum(length(cast(k as varchar))) as s"
        if way == "grouped again":
            return "best " + way, *two(lambda i: f"select substr(cast(k as varchar), 1, 1) as p, count(*) as n, max(k) as x{sign} from ({a[i]}) z group by 1 order by p nulls first")
        if way == "best again":
            col = rng.choice(a[2])
            tail = self.some()
            return "best " + way, *two(lambda i: f"select distinct {col} as x from ({a[i]}) z order by x desc nulls last{tail}")
        if way in ("joined", "other"):
            join = rng.choice(("join", "left join", "full join" if sqlite3.sqlite_version_info >= (3, 39) else "join"))
            return "best " + way, *two(lambda i: f"select count(*) as n, count(x.k) as a, count(y.k) as b, max(x.k) as c, min(y.k) as d from (select cast(k as varchar) as k from ({a[i]}) p) x {join} (select cast(k as varchar) as k from ({b[i]}) q) y on x.k = y.k")
        if way in ("in", "other joined"):
            word = rng.choice(("in", "in", "not in"))
            return "best " + way, *two(lambda i: f"select count(*) as n, count(distinct {u[i]}) as d, max(timestamp_ns) as t from {name}{w[i]}{' and' if w[i] else ' where'} {u[i]} {word} (select cast(k as varchar) from ({a[i]}) z where k is not null)".replace("timestamp_ns", COLUMNS["ts"][i]))
        if way == "both":
            tail = self.some()
            return "best " + way, *two(lambda i: f"select k from (select cast(k as varchar) as k from ({a[i]}) x union all select cast(k as varchar) as k from ({b[i]}) y) z order by k nulls first{tail}")
        if way in ("beside", "other beside"):
            return "best " + way, *two(lambda i: f"select (select count(*) from ({a[i]}) x) as p, (select max(k) from ({b[i]}) y) as q, count(*) as n, max(length(body)) as l from {name}{w[i]}")
        if way == "windowed":
            col = a[2][-1]
            return "best " + way, *two(lambda i: f"select max(p) as p, count(*) as n, min(k) as k{sign} from (select {', '.join(a[2])}, row_number() over (order by {col} nulls last, k nulls last) as p from ({a[i]}) x) z")
        return "best " + way, *two(lambda i: f"select count(*) as n, count(distinct k) as d, max(k) as x, min(k) as y{sign} from ({a[i]}) z")

    def shape(self):
        rng = self.rng
        two = lambda f: (f(0), f(1))
        if rng.random() < self.best:
            return self.of_best(two)
        w = self.where()
        kind = rng.choice(("rows", "rows", "rows", "ties", "different", "different", "groups", "groups", "groups", "line", "line", "window", "join", "sets"))
        if kind == "rows":  # in an order that is whole, the row's own number being last
            cols = rng.sample(list(COLUMNS), rng.choice((1, 2, 3, 5)))
            keys = rng.sample(cols, rng.randrange(len(cols) + 1))
            s = self.said(dict.fromkeys(cols + ["n"]))
            tail = self.order([self.named(c) for c in keys if c != "n"] + [self.named("n")]) + self.limit()
            return kind, *two(lambda k: f"select {s[k]} from logs{w[k]}{tail}")
        if kind == "ties":  # rows alike in all that is ordered by: nothing else is shown
            cols = rng.sample(list(COLUMNS), rng.choice((1, 1, 2)))
            s = self.said(cols)
            tail = self.order([self.named(c) for c in cols]) + self.limit()
            return kind, *two(lambda k: f"select {s[k]} from logs{w[k]}{tail}")
        if kind == "different":
            cols = rng.sample(list(COLUMNS), rng.choice((1, 1, 2, 3)))
            s = self.said(cols)
            tail = self.order(rng.sample([self.named(c) for c in cols], len(cols))) + self.limit()
            return kind, *two(lambda k: f"select distinct {s[k]} from logs{w[k]}{tail}")
        if kind == "groups":
            cols = rng.sample(FEW + ["u", "u", "body"], rng.choice((1, 1, 2)))
            cols = list(dict.fromkeys(cols))
            s, aggs = self.said(cols), self.aggregates()
            keys = [self.named(c) for c in cols]
            order = self.order((["v0"] if rng.random() < 0.6 else []) + keys)
            having = rng.choice(("", "", "", " having count(*) > 1", " having count(*) = 1"))
            by = ", ".join(str(i + 1) for i in range(len(cols)))
            tail = f" group by {by}{having}{order}{self.limit()}"
            return kind, *two(lambda k: f"select {s[k]}, {', '.join(a[k] for a in aggs)} from logs{w[k]}{tail}")
        if kind == "line":
            aggs = self.aggregates()
            return kind, *two(lambda k: f"select {', '.join(a[k] for a in aggs)} from logs{w[k]}")
        if kind == "window":
            c, d = rng.choice(FEW), rng.choice(("ts", "size", "u", "sev"))
            way = rng.choice(("asc", "desc"))
            f = rng.choice(("row_number()", "rank()", "dense_rank()", "count(*)", "sum(k_sev)", "max(k_u)", "lag(k_n)"))
            over = f"{f} over (partition by k_{c} order by k_{d} {way} nulls last, k_n)"
            s = self.said(dict.fromkeys(["n", "sev", "u", c, d]))
            most = rng.choice((1, 2, 10))
            tail = f" order by k_n{self.limit()}"
            if f in ("row_number()", "rank()", "dense_rank()") and rng.random() < 0.6:
                return kind, *two(lambda k: f"select k_n, p from (select k_n, {over} as p from (select {s[k]} from logs{w[k]}) a) b where p <= {most}{tail}")
            return kind, *two(lambda k: f"select k_n, {over} as p from (select {s[k]} from logs{w[k]}) a{tail}")
        if kind == "join":
            c, v = rng.choice(("n", "u", "ts")), self.where(1.0)
            join = rng.choice(("join", "left join", "join"))
            return kind, *two(lambda k: f"select count(*) as v0, count(b.x) as v1, max(a.x) as v2 from (select {COLUMNS[c][k]} as x from logs{w[k]}) a {join} (select distinct {COLUMNS[c][k]} as x from logs{v[k]}) b on a.x = b.x")
        c, v = rng.choice(list(COLUMNS)), self.where(1.0)
        word = rng.choice(("union", "union all", "except", "intersect"))
        tail = self.order(["x"]) + self.limit()
        return kind, *two(lambda k: f"select x from (select {COLUMNS[c][k]} as x from logs{w[k]} {word} select {COLUMNS[c][k]} as x from logs{v[k]}) a{tail}")


def twin_of(path, other=None):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    if other:
        c.execute("attach database ? as another", (f"file:{other}?mode=ro",))
        c.execute("create temp view other as select * from another.logs")
    c.execute("pragma case_sensitive_like = on")
    c.create_function("lower", 1, lambda s: None if s is None else s.lower(), deterministic=True)
    return c


def right(answer, true):
    """None where the answer is the twin's; else what is different."""
    if answer.status != 200:
        return f"status {answer.status}"
    said = json.loads(answer.body)
    cols = said["columns"]
    have = [tuple(row.get(c) for c in cols) for row in said["rows"]]
    want = true[:len(have)] if said["truncated"] else true
    if len(have) != len(want):
        return f"{len(have)} rows for {len(want)}"
    for i, (a, b) in enumerate(zip(have, want)):
        if a != tuple(b):
            return f"row {i} is {str(a)[:120]} for {str(tuple(b))[:120]}"
    return None


def sort_of(wrong, answer):
    """The kind of fault, by which one is told from another."""
    sort = wrong if wrong.startswith("status") else "another number of rows" if " rows for " in wrong else "a row that is not so"
    if answer.status != 200 and answer.body[:1] == b"{":
        sort += " " + re.sub(r"[0-9]+", "0", json.loads(answer.body)["error"])[:60]
    return sort


def again(args):
    """One finding once more, of the tables it was found on, which have to be there still."""
    with open(args.again) as f:
        ours, theirs, of = re.split(r"\n-- (?:the twin|of):\n", f.read())
    of = json.loads(of)
    true = twin_of(of["logs"][1], of["other"] and of["other"][1]).execute(theirs).fetchall()
    bad = 0
    for programs in args.programs.split(","):
        reader = base.Reader(programs, f"{args.label}-again", args.port, {"logs": of["logs"][0], **({"other": of["other"][0]} if of["other"] else {})}, limit=of["limit"])
        try:
            a = reader.ask(ours, seconds=30, whole=True)
        finally:
            reader.stop()
        wrong = right(a, true)
        bad += bool(wrong)
        print(json.dumps({"build": programs, "faults": [sort_of(wrong, a)] if wrong else [], "wrong": wrong, "seconds": round(a.seconds, 2)}), flush=True)
    raise SystemExit(1 if bad else 0)


def work(*given):
    count = given[5]
    try:
        asks(*given)
    except BaseException as e:  # an asker that fell silent is no asker that found nothing
        count["ASKER FAILED: " + repr(e)[:300]] = 1
        raise


def asks(k, args, tables, readers, found, count, lock, end, shared):
    rng = random.Random(f"{args.seed}-{k}")
    names = list(tables)
    others = {t: args.other if args.other and args.other != t else None for t in names}  # a table beside each, asked in one question with it
    twins = {t: twin_of(tables[t][1], tables[others[t]][1] if others[t] else None) for t in names}
    samples = {}
    for t in names:
        rows = twins[t].execute("select " + ", ".join(COLUMNS[c][1] for c in COLUMNS if c != "null") + f", null from logs order by (n * 7919 + {args.seed}) % 1000003 limit 400").fetchall()  # the same of the same seed
        keys = [c for c in COLUMNS if c != "null"] + ["null"]
        samples[t] = [dict(zip(keys, row)) for row in rows]
    # A reader of each of the programs for each table, the asker's own.
    mine = {}
    while time.time() < end:
        t = rng.choice(names)
        q = Made(rng, samples[t], args.most_limit, args.best, bool(others[t]), TABLES[t].get("pool", 0) if t == "shared" else 0)
        if args.only and q.kind not in args.only.split(","):
            continue
        stop = time.time() + 20
        twins[t].set_progress_handler(lambda: time.time() > stop, 100_000)  # a question too long for the twin is counted, and passed over
        try:
            true = twins[t].execute(q.theirs).fetchall()
        except (sqlite3.Error, OverflowError) as e:
            with lock:
                count[f"the twin: {str(e)[:60]}"] = count.get(f"the twin: {str(e)[:60]}", 0) + 1
            continue
        for p, (label, programs) in enumerate(readers.items()):
            if args.shared:
                with shared[2]:
                    if (t, label) not in shared[0] or not shared[0][t, label].program.alive():
                        shared[1][t, label] = shared[1].get((t, label), 0) + 1
                        shared[0][t, label] = base.Reader(programs, f"{args.label}-all-{t}-{label}-{shared[1][t, label]}", args.port + 4 * names.index(t) + p, {"logs": tables[t][0], **({"other": tables[others[t]][0]} if others[t] else {})}, limit=args.limit, flags=args.flags_of.get(label, ()))
                    if mine.get((t, label), (None, 0))[1] != shared[1][t, label]:
                        mine[t, label] = shared[0][t, label].beside(), shared[1][t, label]
                reader = mine[t, label][0]
            else:
                if (t, label) not in mine:
                    mine[t, label] = base.Reader(programs, f"{args.label}-{k}-{t}-{label}", args.port + 40 * k + 4 * names.index(t) + p, {"logs": tables[t][0], **({"other": tables[others[t]][0]} if others[t] else {})}, limit=args.limit, flags=args.flags_of.get(label, ()))
                reader = mine[t, label]
            a = reader.ask(q.ours, seconds=20, whole=True)
            wrong = right(a, true)
            if a.status in ("ENDED", "CUT") and not args.shared:
                reader.again()
            with lock:
                count[label, q.kind] = count.get((label, q.kind), 0) + 1
                if wrong:
                    said = a.body.decode(errors="replace")[:300] if a.status != 200 else ""
                    found.add(f"{label} {t} {q.kind}: {sort_of(wrong, a)}", len(q.ours), {"wrong": wrong, "table": t, "said": said, "seconds": round(a.seconds, 2), "gib": a.peak and round(a.peak / 2 ** 30, 2)}, q.ours + "\n-- the twin:\n" + q.theirs + "\n-- of:\n" + json.dumps({"logs": tables[t], "other": others[t] and tables[others[t]], "limit": args.limit}))
    for reader in mine.values() if not args.shared else ():
        reader.stop()


def base_resident(reader):
    reader.program.forget_peak()
    return reader.program.peak()


def altered(twin, how):
    """A copy of a twin with one row (of `edge`, two) not as it was sent. `edge`: a group just outside the best 3,000 (or three quarters of the groups) by its latest number is
    just inside, and changes places with one there; `value`: the latest time of a group is a nanosecond later, which moves it past no other; `count`: a group
    of several files has a row less, which is neither its first nor its last."""
    copy = f"{twin}.{how}"
    shutil.copy(twin, copy)
    c = sqlite3.connect(copy)
    ranked = c.execute("select u, max(n), max(ts), count(*) from logs group by u having count(*) > 2 order by 2 desc").fetchall()
    if how == "edge":
        (u, a), (_, b) = (c.execute("select u, max(n) from logs group by u order by 2 desc limit 1 offset ?", (at,)).fetchone() for at in ((3010, 2990) if len(ranked) > 9000 else (int(len(ranked) * 0.75) + 5, int(len(ranked) * 0.75) - 5)))
        c.execute("update logs set n = case n when ? then ? else ? end where n in (?, ?)", (a, b, a, a, b))  # the numbers stay as they were: only whose they are
    elif how == "value":
        u, _, ts, _ = ranked[len(ranked) // 3]
        c.execute("update logs set ts = ts + 1 where u = ? and ts = ?", (u, ts))
    else:
        u, last, _, _ = ranked[len(ranked) // 3]
        n = c.execute("select n from logs where u = ? order by n limit 1 offset 1", (u,)).fetchone()[0]
        c.execute("delete from logs where n = ?", (n,))
    c.commit()
    print(json.dumps({"altered": how, "group": u[:20], "rows changed": c.total_changes}), flush=True)
    c.close()
    return copy


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=10)
    p.add_argument("--tables", default="mixed,groups,values")
    p.add_argument("--askers", type=int, default=4)
    p.add_argument("--limit", default="6G")
    p.add_argument("--port", type=int, default=18000)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--label", default="answers")
    p.add_argument("--writer", help="the programs that make the tables, if not the first")
    p.add_argument("--shared", action="store_true", help="all ask one reader of each of the programs at once, and not each their own")
    p.add_argument("--most-limit", type=int, default=2 ** 63, help="the largest limit and offset a question may say")
    p.add_argument("--made", help="the label of a run before this one, whose tables are asked again")
    p.add_argument("--only")
    p.add_argument("--best", type=float, default=0.0, help="the share of the questions that keep the best groups of many, alone or within another question")
    p.add_argument("--altered", choices=["edge", "value", "count"], help="alter one row of the twins, to see that the comparison notices")
    p.add_argument("--other", help="one of the tables, to stand beside each of the others")
    p.add_argument("--allowed")
    p.add_argument("--again", help="the `input` of a finding: this question alone")
    p.add_argument("--flags-of", action="append", default=[], help="NAME=FLAGS: more for the reader of the programs of that name, to set one build beside itself with another setting")
    args = p.parse_args()
    if args.again:
        return again(args)
    args.flags_of = {x.split("=", 1)[0]: x.split("=", 1)[1].split() for x in args.flags_of}
    r.load()
    readers = {os.path.basename(x.rstrip("/")): x for x in args.programs.split(",")}
    os.makedirs(args.out, exist_ok=True)
    tables = {t: (f"file://{base.place(args.made + '-' + t)}/t/logs", f"{base.place(args.made + '-' + t)}/twin.db") for t in args.tables.split(",")} if args.made else {t: make(args.writer or args.programs.split(",")[0], t, args.port + 900, args.seed, args.label) for t in args.tables.split(",")}
    if args.altered:
        tables = {t: (url, altered(twin, args.altered)) for t, (url, twin) in tables.items()}
    print(json.dumps({"tables": tables}), flush=True)
    found, count, lock = base.Found(args.out, "answers", base.allowed(args.allowed) if args.allowed else None), {}, threading.Lock()
    shared = {}, {}, threading.Lock()  # the readers all ask, how often each was started, and who may start one
    end = time.time() + args.minutes * 60
    crew = [threading.Thread(target=work, args=(k, args, tables, readers, found, count, lock, end, shared)) for k in range(args.askers)]
    for c in crew:
        c.start()
    for c in crew:
        c.join()
    for (t, label), reader in shared[0].items():
        busy = reader.busy()
        if busy is not None and busy > 0.2:
            found.add(f"{label} {t}: busy with nobody asking", 0, {"wrong": f"{busy:.2f} processors", "table": t}, "the last of what was asked")
        count[f"{label} {t}: starts, and GiB resident after"] = shared[1][t, label], round((base_resident(reader) or 0) / 2 ** 30, 2)
        reader.stop()
    found.write()
    print(json.dumps({"asked": {" ".join(k) if isinstance(k, tuple) else k: v for k, v in sorted(count.items(), key=str)}, "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}, indent=1))
    for words in (k for k in count if str(k).startswith("ASKER")):
        found.broke(words)
    found.end(any(isinstance(k, tuple) for k in count))


if __name__ == "__main__":
    main()
