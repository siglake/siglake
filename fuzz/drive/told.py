"""Functions that make as much as they are told to: refused before they make too much, and never where what they make is ordinary.

    python3 told.py PROGRAMS OUT --table answers-groups forms [--limits 4G,8G]      each function told to make far too much, in every place a question has
    python3 told.py PROGRAMS OUT --table answers-groups honest [--minutes 20]       ordinary sizes, against what Python makes of the same rows
    python3 told.py PROGRAMS OUT --table answers-groups sizes [--beside OTHER]      each size doubled until it is refused: the largest answered

The table is one of `answers.py`, whose twin says what each row holds.
"""
import argparse
import base64
import collections
import json
import os
import random
import re
import sqlite3
import threading
import time

import base

G = 10 ** 9
R = "repeat('x', 100000000)"  # 100 MB: a value a reader may make once, and not a hundred times


def nested(f, times, inner):
    for _ in range(times):
        inner = f.format(inner)
    return inner


ONE = {  # one value too long for any reader of these sizes, or as many of them as rows
    "range of one": "range(20000000000)", "range": "range(0, 20000000000)", "range by 3": "range(0, 60000000000, 3)", "range downwards": "range(20000000000, 0, -1)", "range of times": "range(timestamp '1000-01-01T00:00:00', timestamp '2200-01-01T00:00:00', interval '1 second')", "range of dates": "range(date '0001-01-01', date '9999-12-31', interval '1 day')",
    "generate_series": "generate_series(0, 20000000000)", "generate_series of one": "generate_series(20000000000)", "generate_series of a column": "generate_series(0, 20000000000 + log_attributes_int['n'])",
    "repeat": "repeat('x', 20000000000)", "repeat 2 GB": "repeat('x', 2000000000)", "repeat of a column": "repeat(body || 'x', 2000000000)", "repeat by a column": "repeat('x', 2000000000 + severity_number)", "repeat of a repeat": "repeat(repeat('x', 100000), 100000)",
    "lpad": "lpad('x', 2000000000)", "rpad": "rpad('x', 2000000000)", "lpad with": "lpad('x', 2000000000, 'ab')", "rpad with": "rpad('x', 2000000000, 'ab')", "lpad of a column": "lpad(body, 2000000000)", "rpad by a column": "rpad(body, 1900000000 + severity_number, 'ü')",
    "array_repeat": "array_repeat(1, 20000000000)", "array_repeat of a text": "array_repeat('xxxxxxxxxxxxxxxx', 2000000000)", "array_repeat of a list": "array_repeat(range(0, 100000), 100000)", "array_repeat nested": "array_repeat(array_repeat(array_repeat(1, 10000), 10000), 10000)", "list_repeat": "list_repeat(1, 20000000000)",
    "array_resize": "array_resize([1], 20000000000)", "array_resize with": "array_resize([1], 2000000000, 7)", "list_resize": "list_resize([1], 2000000000)", "array_resize of texts": "array_resize(['x'], 2000000000, 'abcdefghijklmnop')",
    "encode nested": nested("encode({}, 'hex')", 34, "'a'"), "encode base64 nested": nested("encode({}, 'base64')", 80, "'a'"), "encode of a repeat": nested("encode({}, 'hex')", 6, R),
    "concat": "concat(" + ", ".join([R] * 200) + ")", "||": " || ".join([R] * 200), "concat_ws": f"concat_ws({R}, {', '.join(['1'] * 200)})",
    "replace": f"replace(repeat('a', 100000), 'a', repeat('b', 1000000))", "regexp_replace": "regexp_replace(repeat('a', 100000), 'a', repeat('b', 1000000), 'g')", "regexp_replace puts back": "regexp_replace(repeat('a', 100000000), '(.*)', '" + "\\\\1" * 200 + "')", "replace of a column": "replace(body, 'e', repeat('b', 100000000))",
    "overlay": f"overlay({R} placing {nested('concat({0}, {0})', 3, R)} from 2 for 3)", "translate": "translate(repeat('a', 500000000), 'a', 'b')",
    "array_to_string": "array_to_string(range(0, 1000000), repeat(',', 1000000))", "array_to_string of nulls": "array_to_string(array_resize([1], 1000000), ',', repeat('n', 1000000))", "array_concat": "array_concat(" + ", ".join(["range(0, 50000000)"] * 60) + ")", "array_append": nested("array_append({}, 1)", 30, "range(0, 400000000)"), "make_array": "make_array(" + ", ".join([R] * 200) + ")",
    "a type as long": "arrow_cast(null, 'FixedSizeList(2000000000, Int64)')", "a type of types": "arrow_cast(null, 'FixedSizeList(100000, FixedSizeList(100000, Int64))')", "a type of bytes": "arrow_cast(null, 'FixedSizeBinary(2000000000)')",
}
PLACES = {  # where a value stands
    "alone": "select {x} as x", "its length": "select {n} as n", "for each row": "select max({n}) as n from logs", "as a condition": "select count(*) as n from logs where {n} > severity_number", "as a key": "select {x} as x, count(*) as n from logs group by 1", "in an order": "select body from logs order by {x}, body limit 3",
    "in a join": "select count(*) as n from (select body from logs limit 1000) a join (select body from logs limit 1000) b on {n} > length(a.body) + length(b.body)", "under a case": "select max(case when severity_number > 0 then {n} else 0 end) as n from logs", "over a window": "select max(n) as n from (select {n} as n, row_number() over (order by {x}) as r from logs) q", "of a with": "with q as (select {x} as x from logs) select count(*) as n from q a, q b where a.x = b.x", "in a set": "select {x} as x union select {x} as x",
}
UNNEST = {"unnest": "select count(*) as n from (select unnest(range(0, 20000000000)) as x) q", "a table of numbers": "select x.value from generate_series(1, 20000000000) x order by 1 desc limit 3", "unnest for each row": "select count(*) as n from (select unnest(range(0, 1000000000 + severity_number)) as x from logs) q", "an array of texts": "select length(string_agg(repeat(body || 'x', 100000), '')) as n from logs", "a list of all": "select cardinality(array_agg(repeat(body || 'x', 100000))) as n from logs", "the longest": "select max(repeat(body || 'x', 1000000)) as x from logs", "distinct": "select count(distinct repeat(body || 'x', 100000)) as n from logs"}


def length_of(x):
    lists = ("range", "generate_series", "array_repeat", "list_repeat", "array_resize", "list_resize", "array_concat", "array_append", "make_array")
    return f"cardinality({x})" if x.startswith(lists) else f"case when {x} is null then 0 else 1 end" if x.startswith("arrow_cast") else f"length({x})"


def forms(args, tables):
    found, seen = base.Found(args.out, "told"), collections.Counter()
    asked = [(f"{f}, {p}", q.format(x=x, n=length_of(x))) for f, x in ONE.items() for p, q in PLACES.items()] + list(UNNEST.items())
    if args.only:
        asked = [(n, q) for n, q in asked if re.search(args.only, n)]
    for limit in args.limits.split(","):
        reader = base.Reader(args.programs, args.label, args.port, tables, limit=limit, flags=args.flags.split())
        for name, sql in asked:
            at = time.time()
            a = reader.ask(sql, seconds=20)
            took, faults = time.time() - at, []
            said = a.body[:300].decode(errors="replace")
            if a.status in ("ENDED", "CUT", "TIMEOUT"):
                faults.append(f"the reader {str(a.status).lower()}")
            elif a.status not in (200, 400, 422, 507, 504, 503):
                faults.append(f"status {a.status}")
            if a.status == 504 or took > 3:
                faults.append("takes more than 3 s")
            peak = a.peak and round(a.peak / base.GIB, 2)
            if a.status != 200 and peak and peak > 1.5:
                faults.append("refused, and more than 1.5 GiB held before")
            seen[f"{limit} {a.status}"] += 1
            print(json.dumps({"form": name, "limit": limit, "faults": faults, "status": a.status, "seconds": round(took, 2), "cpu": a.cpu and round(a.cpu, 2), "gib": peak, "said": said if a.status != 200 else ""}), flush=True)
            for x in faults:
                found.add(f"{name.split(', ')[0]}: {x}", len(sql), {"name": name, "limit": limit, "status": a.status, "gib": peak, "seconds": round(took, 2), "said": said}, sql)
            if args.fresh or a.status in ("ENDED", "CUT", "TIMEOUT") or (peak or 0) > 1.5:
                reader.again()
            elif reader.ask("select 1 as x").status != 200:
                print(json.dumps({"form": name, "faults": ["the reader does not answer after it"]}), flush=True)
                found.add(f"{name}: no answer after it", len(sql), {"limit": limit}, sql)
                reader.again()
        reader.stop()
    found.write()
    print(json.dumps({"asked": sum(seen.values()), "answers": dict(sorted(seen.items())), "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}), flush=True)


class Honest:
    """An expression of these functions at sizes people ask for, and what it is of a row, by Python."""

    def __init__(self, rng, big):
        self.rng, self.big, self.used = rng, big, set()

    def number(self, most):
        rng = self.rng
        if rng.random() < 0.2:
            k = rng.randrange(1, 9)
            return f"(severity_number % {k})", lambda row: row["sev"] % k
        n = min(most, rng.choice((0, 1, 2, 3, 5, 8, 10, 16, 20, 32, 40, 64, 100, 255, 1000, 1024, 5000, 8192, 10000, 100000)))
        return str(n), lambda row: n

    def text(self, deep=2):
        rng = self.rng
        way = rng.choice(("column", "word")) if deep == 0 else rng.choice(("repeat", "repeat", "lpad", "rpad", "lpad", "rpad", "encode", "encode", "encode twice", "concat", "||", "concat_ws", "replace", "regexp_replace", "overlay", "array_to_string", "column"))
        self.used.add(way)
        if way == "column":
            c, sql = rng.choice((("body", "left(body, 60)"), ("u", "log_attributes['u']"), ("svc", "service_name"), ("m", "log_attributes['m']")))
            return sql, lambda row: row[c] if c != "body" else row[c][:60]
        if way == "word":
            w = rng.choice(("a", "0", " ", "ab", "-", "ü", "", "=*=", "0123456789abcdef"))
            return f"'{w}'", lambda row: w
        a, f = self.text(deep - 1)
        both = lambda g, *more: lambda row: None if any(x(row) is None for x in (f, *more)) else g(f(row), *(x(row) for x in more))
        if way == "repeat":
            n, m = self.number(self.big if deep == 2 else 20)
            return f"repeat({a}, {n})", both(lambda s, k: s * k, m)
        if way in ("lpad", "rpad"):
            n, m = self.number(self.big if deep == 2 else 80)
            if rng.random() < 0.4:
                pad, sql = " ", f"{way}({a}, {n})"
            else:
                pad = rng.choice(("0", "ab", "-", "ü", "xyz"))
                sql = f"{way}({a}, {n}, '{pad}')"

            def padded(s, k):
                more = (pad * k)[:max(0, k - len(s))]
                return s[:k] if len(s) >= k else more + s if way == "lpad" else s + more
            return sql, both(padded, m)
        if way.startswith("encode"):
            how = [rng.choice(("hex", "base64")) for _ in range(2 if "twice" in way else 1)]
            sql = a
            for h in how:
                sql = f"encode({sql}, '{h}')"

            def encoded(s):
                for h in how:
                    s = s.encode().hex() if h == "hex" else base64.b64encode(s.encode()).decode().rstrip("=")
                return s
            return sql, both(encoded)
        b, g = self.text(deep - 1)
        if way == "||":
            return f"({a} || {b})", both(lambda s, t: s + t, g)
        if way == "concat":
            return f"concat({a}, {b}, 'z')", lambda row: (f(row) or "") + (g(row) or "") + "z"
        if way == "concat_ws":
            return f"concat_ws(', ', {a}, {b}, 'z')", lambda row: ", ".join(x for x in (f(row), g(row), "z") if x is not None)
        if way in ("replace", "regexp_replace"):
            to = "".join(rng.choice("bcd") for _ in range(rng.choice((0, 1, 3, 200))))
            if way == "replace":
                return f"replace({a}, 'a', '{to}')", both(lambda s: s.replace("a", to))
            return f"regexp_replace({a}, '[ae]', '{to}', 'g')", both(lambda s: re.sub("[ae]", to, s))
        if way == "overlay":
            at, n = rng.randrange(1, 6), rng.randrange(0, 5)
            return f"overlay({a} placing {b} from {at} for {n})", both(lambda s, t: s[:at - 1] + t + s[at - 1 + n:], g)
        c, h = self.numbers()
        sep = rng.choice((",", "", ", "))
        return f"array_to_string({c}, '{sep}')", lambda row: sep.join(str(x) for x in h(row) if x is not None)

    def numbers(self, deep=1):
        """A list of whole numbers."""
        rng = self.rng
        way = rng.choice(("range", "range", "generate_series", "generate_series", "array_repeat", "array_resize", "make_array") + (("array_concat", "array_append", "array_prepend", "array_resize") if deep else ()))
        self.used.add(way)
        most = 20000 if self.big > 100 else 40
        if way in ("range", "generate_series"):
            stop, m = self.number(most)
            more = way == "generate_series"
            if rng.random() < 0.3:
                return f"{way}({stop})", lambda row: list(range(0, m(row) + more))
            start, step = rng.randrange(-5, 6), rng.choice((1, 1, 2, 7, -1))
            if step < 0:
                return f"{way}({stop}, {start}, {step})", lambda row: list(range(m(row), start - more, step))
            return f"{way}({start}, {stop}, {step})" if step > 1 or rng.random() < 0.5 else f"{way}({start}, {stop})", lambda row: list(range(start, m(row) + more, step))
        if way == "array_repeat":
            n, m = self.number(most)
            return f"array_repeat(log_attributes_int['n'], {n})", lambda row: [row["n"]] * m(row)
        if way == "make_array":
            return "make_array(severity_number, 7, log_attributes_int['n'])", lambda row: [row["sev"], 7, row["n"]]
        a, f = self.numbers(0)
        if way == "array_resize":
            n, m = self.number(most)
            fill = rng.choice((None, 5))
            return f"array_resize({a}, {n}{'' if fill is None else f', {fill}'})", lambda row: (f(row) + [fill] * m(row))[:m(row)]
        if way == "array_append":
            return f"array_append({a}, 9)", lambda row: f(row) + [9]
        if way == "array_prepend":
            return f"array_prepend(9, {a})", lambda row: [9] + f(row)
        b, g = self.numbers(0)
        return f"array_concat({a}, {b})", lambda row: f(row) + g(row)


def honest(args, tables, twin):
    found, tally, lock = base.Found(args.out, "honest"), collections.Counter(), threading.Lock()
    db = sqlite3.connect(f"file:{twin}?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    rows = [dict(x) for x in db.execute("select n, sev, svc, body, u, m from logs order by n")]
    reader, end = base.Reader(args.programs, args.label, args.port, tables, limit=args.limits.split(",")[-1]), time.time() + args.minutes * 60
    largest = collections.Counter()

    def one(asker, seed):
        rng = random.Random(seed)
        while time.time() < end:
            many = rng.choice((1, 20, 200, 3000))
            big = {1: 100000, 20: 10000, 200: 300, 3000: 40}[many]
            made, first = Honest(rng, big), rng.randrange(len(rows) - many)
            some, way = rows[first:first + many], rng.choice(("listed", "listed", "counted", "grouped", "alone"))
            within = f"log_attributes_int['n'] between {some[0]['n']} and {some[-1]['n']}"
            lists = rng.random() < 0.35
            x, f = made.numbers() if lists else made.text()
            size = "cardinality" if lists else "length"
            n = lambda v: None if v is None else len(v)
            try:
                want = [f(row) for row in some]
            except MemoryError:
                continue
            total = sum((8 if lists else 1) * (len(v) if v is not None else 0) for v in want)
            if total > 60 << 20:
                continue
            if way in ("listed", "alone") and total < 4 << 20:
                sql, want = f"select log_attributes_int['n'] as n, {x} as x from logs where {within} order by 1", [[row["n"], v] for row, v in zip(some, want)]
            elif way == "grouped":
                sql = f"select {size}({x}) as n, count(*) as c from logs where {within} group by 1 order by 1 nulls first"
                want = [[k, c] for k, c in sorted(collections.Counter(n(v) for v in want).items(), key=lambda kc: (kc[0] is not None, kc[0] or 0))]
            else:
                sql = f"select count(*) as c, sum({size}({x})) as s, max({size}({x})) as m from logs where {within}"
                has = [len(v) for v in want if v is not None]
                want = [[len(want), sum(has) if has else None, max(has) if has else None]]
            a = asker.ask(sql, seconds=30, whole=True)
            fault = None
            if a.status != 200:
                fault = f"status {a.status}"
            else:
                names = ("n", "x") if " as x from" in sql else ("n", "c") if " group by " in sql else ("c", "s", "m")  # a row leaves out what is null
                got = [[row.get(name) for name in names] for row in json.loads(a.body)["rows"]]
                if got != want:
                    fault = "another answer"
            with lock:
                tally["asked"] += 1
                for u in made.used:
                    tally[u] += 1
                    largest[u] = max(largest[u], total)
                if fault:
                    at = next((i for i, (g, w) in enumerate(zip(got, want)) if g != w), None) if a.status == 200 else None
                    said = a.body[:300].decode(errors="replace") if a.status != 200 else f"row {at}: {str(got[at])[:150]} for {str(want[at])[:150]}" if at is not None else f"{len(got)} rows for {len(want)}"
                    what = re.sub(r"\d+", "#", said)[:90] if a.status != 200 else ""
                    found.add(f"{fault} {what}", len(sql), {"sql": sql[:600], "said": said, "used": sorted(made.used)}, sql)
                    print(json.dumps({"fault": fault, "said": said, "sql": sql[:500]}), flush=True)
            if a.status in ("ENDED", "CUT", "TIMEOUT"):
                return

    people = [threading.Thread(target=one, args=(reader.beside(), args.seed * 1000 + k)) for k in range(args.askers)]
    for t in people:
        t.start()
    for t in people:
        t.join()
    held = reader.program.alive()
    reader.stop()
    found.write()
    print(json.dumps({"asked": tally.pop("asked", 0), "the reader is there": held, "with": dict(sorted(tally.items())), "the most made for one question, MB": {k: round(v / 1e6, 1) for k, v in sorted(largest.items())}, "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}), flush=True)


SIZES = {  # {n} grows; what of it is asked is its length, so that nothing long is sent
    "repeat": ("length(repeat('x', {n}))", 1), "lpad": ("length(lpad('x', {n}))", 1), "rpad": ("length(rpad('x', {n}, 'ab'))", 1), "range": ("cardinality(range(0, {n}))", 8), "generate_series": ("cardinality(generate_series(1, {n}))", 8), "array_repeat": ("cardinality(array_repeat(1, {n}))", 8), "array_resize": ("cardinality(array_resize([1], {n}))", 8),
    "encode": ("length(encode(repeat('x', {n}), 'hex'))", 2), "encode twice": ("length(encode(encode(repeat('x', {n}), 'hex'), 'hex'))", 4), "concat": ("length(concat(repeat('x', {n}), 'y'))", 1), "replace": ("length(replace(repeat('a', {n}), 'a', 'bcd'))", 3), "array_to_string": ("length(array_to_string(array_repeat(1, {n}), ','))", 2),
}


def sizes(args, tables):
    for name, (x, width) in SIZES.items():
        for where, q in (("one value", "select {x} as n"), ("for each row", "select max({x}) as n, count(*) as c from (select severity_number as s, body from logs limit {rows}) q where s < 100")):
            for programs in [args.programs] + ([args.beside] if args.beside else []):
                for limit in args.limits.split(","):
                    reader, best, first, n = base.Reader(programs, args.label, args.port, tables, limit=limit), None, None, 1 << 10
                    held = None
                    while n < 1 << 36:
                        y = x if where == "one value" else re.sub(r"\{n\}", "{n} + s", x)  # not one value for all rows
                        a = reader.ask(q.format(x=y.format(n=n), rows=args.rows), seconds=30, whole=True)
                        if a.status != 200:
                            first = (n, a.status, round(a.seconds, 2), (a.body[:170].decode(errors="replace")))
                            break
                        best, held, n = n, round((a.peak or 0) / base.GIB, 2), n * 2
                    alive = reader.program.alive()
                    reader.stop()
                    print(json.dumps({"function": name, "where": where, "build": os.path.basename(programs), "limit": limit, "largest answered": best, "its MiB a value": best and round(best * width / 2 ** 20, 1), "GiB held": held, "first refused": first, "reader alive": alive}), flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("what", choices=["forms", "honest", "sizes"])
    p.add_argument("--table", default="answers-groups", help="the run of answers.py whose table and twin are asked")
    p.add_argument("--limits", default="8G")
    p.add_argument("--minutes", type=float, default=20)
    p.add_argument("--askers", type=int, default=4)
    p.add_argument("--rows", type=int, default=2000)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--port", type=int, default=27000)
    p.add_argument("--label", default="told")
    p.add_argument("--only")
    p.add_argument("--flags", default="", help="more for the reader of `forms`, with blanks between")
    p.add_argument("--fresh", action="store_true", help="`forms`: a reader of its own for each")
    p.add_argument("--beside")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    run = base.place(args.table)
    tables = {"logs": f"file://{run}/t/logs"}
    if args.what == "forms":
        forms(args, tables)
    elif args.what == "honest":
        honest(args, tables, f"{run}/twin.db")
    else:
        sizes(args, tables)


if __name__ == "__main__":
    main()
