"""Questions as people and agents write them, a few `with`s over one another that clean, name and bucket columns, filtered, grouped and ordered by what they made: does a build refuse,
or answer otherwise, what another answers?

    python3 chains.py NAME=PROGRAMS[,FLAGS] NAME=PROGRAMS[,FLAGS]... OUT --table URL --minutes 8

answers.py asks one select, or one within another, and has no `case`; a bound on what a question's columns come to once they are written out goes by exactly what these have: a column
made of a column made of a column. The first build is what the others are set beside. A question the first refuses as no SQL is passed over and counted.
"""
import argparse
import json
import os
import random
import threading
import time

import again
import base

# A step's expression for a column of each type: (what it makes, the text with {x} for the column, {y} for another of its type, {n} and {m} for numbers)
MADE = {
    "sev": [("text", "case when {x} >= 17 then 'error' when {x} >= 13 then 'warn' when {x} >= 9 then 'info' else 'debug' end"), ("int", "coalesce({x}, 0)"), ("text", "case when {x} between 17 and 24 then 'error' when {x} between 13 and 16 then 'warn' else 'other' end"),
            ("text", "case {x} when 17 then 'error' when 13 then 'warn' when 9 then 'info' when 5 then 'debug' else 'none' end"), ("bool", "{x} >= 17"), ("int", "case when {x} >= 17 then 1 else 0 end"), ("bool", "{x} in (17, 21)"), ("int", "case when {x} is null or {x} = 0 then 9 else {x} end")],
    "int": [("int", "coalesce({x}, 0)"), ("int", "greatest({x}, 0)"), ("int", "case when {x} > {n} then {n} else {x} end"), ("float", "{x} * 1.0 / nullif({y}, 0)"), ("float", "round({x} / {m}.0, 2)"), ("int", "{x} + {y}"), ("int", "{x} % {m}"), ("int", "abs({x})"), ("int", "case when {x} is null then 0 when {x} < 0 then -{x} else {x} end"),
            ("text", "case when {x} < {m} then 'low' when {x} < {n} then 'middle' else 'high' end"), ("bool", "{x} between {m} and {n}"), ("int", "nullif({x}, 0)"), ("int", "floor({x} / {m}) * {m}"), ("text", "cast({x} as varchar)"), ("float", "cast({x} as double) / {m}"), ("bool", "{x} > {n} or {x} < {m}"), ("int", "cast({x} as bigint)")],
    "float": [("float", "round({x}, 2)"), ("float", "coalesce({x}, 0)"), ("float", "case when {x} > {n} then {n} else {x} end"), ("int", "cast({x} as bigint)"), ("text", "case when {x} is null then 'none' when {x} > {m} then 'high' else 'low' end"), ("float", "greatest({x}, 0.5)"), ("bool", "{x} >= {m}"), ("float", "{x} * 100")],
    "text": [("text", "lower({x})"), ("text", "coalesce(nullif({x}, ''), 'none')"), ("text", "coalesce({x}, {y}, 'none')"), ("text", "trim(lower({x}))"), ("text", "case when {x} like '%er%' then 'er' when {x} like '%o%' then 'o' else {x} end"), ("text", "case when {x} is null or {x} = '' then 'none' else {x} end"),
             ("text", "substr({x}, 1, {k})"), ("int", "length({x})"), ("text", "split_part({x}, ' ', 1)"), ("bool", "{x} in ('error', 'warn', 'none', '500')"), ("bool", "{x} like '%e%'"), ("text", "concat({x}, ':', {y})"), ("text", "regexp_replace({x}, '[0-9]+', 'N')"), ("text", "case when {x} in ('error', 'fatal') then 'bad' when {x} = 'warn' then 'watch' else 'good' end"),
             ("text", "case {x} when 'error' then 'E' when 'warn' then 'W' else {x} end"), ("bool", "{x} ~ '^[a-e]'"), ("int", "case when {x} = 'error' then 1 else 0 end"), ("text", "upper(coalesce({x}, 'none'))"), ("text", "replace({x}, ' ', '_')")],
    "bool": [("int", "case when {x} then 1 else 0 end"), ("int", "cast({x} as int)"), ("text", "case when {x} then 'yes' else 'no' end"), ("bool", "not {x}"), ("bool", "coalesce({x}, false)"), ("bool", "{x} or {y}"), ("bool", "{x} and {y}")],
    "ns": [("time", "date_trunc('minute', to_timestamp_nanos({x}))"), ("int", "{x} / 1000000000"), ("time", "date_bin(interval '5 minutes', to_timestamp_nanos({x}))"), ("int", "({x} / 1000000000) % 60"), ("int", "cast({x} / 60000000000 as bigint) * 60")],
    "time": [("int", "cast(date_part('minute', {x}) as bigint)"), ("text", "cast({x} as varchar)"), ("time", "date_trunc('hour', {x})"), ("time", "date_bin(interval '1 hour', {x})")],
}
START = [("ts", "ns", "timestamp_ns"), ("sev", "sev", "severity_number"), ("service", "text", "service_name"), ("body", "text", "body"), ("status", "text", "log_attributes['c']"), ("kind", "text", "log_attributes['m']"), ("key", "text", "log_attributes['u']"), ("n", "int", "log_attributes_int['n']"), ("d", "int", "log_attributes_int['d']")]
WHERE = {"sev": ["{x} >= 9", "{x} is not null", "{x} in (9, 13, 17)"], "int": ["{x} > {m}", "{x} is not null", "{x} between {m} and 90000", "{x} <> 0"], "float": ["{x} > 0.1", "{x} is not null"], "text": ["{x} <> ''", "{x} is not null", "{x} in ('error', 'warn', 'good', 'none', 's1', '500')", "{x} not like '%zz%'", "{x} != 'debug'"], "bool": ["{x}", "not {x}", "{x} is not null"], "ns": ["{x} > 0"], "time": ["{x} is not null"]}


def chain(rng):
    columns = {name: (kind, text) for name, kind, text in rng.sample(START, rng.randrange(3, 8))}
    if "n" not in columns:
        columns["n"] = ("int", "log_attributes_int['n']")
    fill = lambda s, x, kind: s.format(x=x, y=rng.choice([c for c, (k, _) in columns.items() if k == kind]), n=rng.choice((100, 1000, 50000)), m=rng.choice((2, 7, 10, 60)), k=rng.choice((1, 3, 8)))
    parts = ["base as (select " + ", ".join(f"{text} as {name}" for name, (_, text) in columns.items()) + " from logs" + rng.choice(("", "", " where severity_number >= 5", " where service_name in ('s1', 's2')")) + ")"]
    depth, before = rng.choice((1, 1, 2, 2, 3, 3, 4, 4, 5, 6, 7, 8)), "base"
    names = iter(("cleaned", "named", "bucketed", "scored", "flagged", "shaped", "ranked", "last"))
    for _ in range(depth):
        now, out, new = next(names), [], {}
        for c, (kind, _) in columns.items():
            if c != "n" and rng.random() < 0.55:  # made anew under its own name, as people do
                made, text = rng.choice(MADE[kind])
                out.append(f"{fill(text, c, kind)} as {c}")
                new[c] = (made, "")
            elif c == "n" or rng.random() < 0.95 or len(new) < 2:
                out.append(c)
                new[c] = (kind, "")
        if rng.random() < 0.5:
            c = rng.choice(list(columns))
            made, text = rng.choice(MADE[columns[c][0]])
            name = f"{c[:3]}_{len(parts)}"
            out.append(f"{fill(text, c, columns[c][0])} as {name}")
            new[name] = (made, "")
        where = ""
        if rng.random() < 0.45:
            some = rng.sample(list(columns), min(len(columns), rng.choice((1, 1, 2, 3))))
            where = " where " + rng.choice((" and ", " and ", " or ")).join(fill(rng.choice(WHERE[columns[c][0]]), c, columns[c][0]) for c in some)
        parts.append(f"{now} as (select {', '.join(out)} from {before}{where})")
        before, columns = now, new
    keys = rng.sample([c for c in columns if c != "n"], min(len(columns) - 1, rng.choice((1, 1, 2, 3)))) if len(columns) > 1 else ["n"]
    way, where = rng.random(), ""
    if rng.random() < 0.6:
        c = rng.choice(list(columns))
        where = " where " + fill(rng.choice(WHERE[columns[c][0]]), c, columns[c][0])
    if way < 0.55:
        sums = ["count(*) as cnt"]
        for c in rng.sample(list(columns), min(len(columns), rng.choice((0, 1, 2)))):
            kind = columns[c][0]
            sums.append({"int": f"sum(case when {c} > 10 then 1 else 0 end) as over_{c}", "sev": f"max({c}) as most_{c}", "float": f"max({c}) as most_{c}", "text": f"sum(case when {c} = 'error' then 1 else 0 end) as bad_{c}", "bool": f"count(*) filter (where {c}) as yes_{c}", "ns": f"min({c}) as first_{c}", "time": f"max({c}) as last_{c}"}[kind])
        last = f"select {', '.join(keys)}, {', '.join(sums)} from {before}{where} group by {', '.join(keys)}" + rng.choice(("", "", " having count(*) > 3")) + f" order by cnt desc, {', '.join(keys)} limit {rng.choice((10, 50, 100))}"
    elif way < 0.75:
        last = f"select * from {before}{where} order by {rng.choice(keys)} desc, n limit {rng.choice((5, 20, 100))}"
    elif way < 0.85:
        last = f"select {keys[0]}, n, row_number() over (partition by {keys[0]} order by n) as place from {before}{where} order by n limit 50"
    elif way < 0.93:
        last = f"select x.{keys[0]}, x.cnt, y.top from (select {keys[0]}, count(*) as cnt from {before} group by {keys[0]}) x join (select {keys[0]}, max(n) as top from {before}{where} group by {keys[0]}) y on x.{keys[0]} = y.{keys[0]} order by x.cnt desc, y.top limit 50"
    else:
        last = f"select count(*) as cnt, min(n) as low, max(n) as high, count(distinct {keys[0]}) as kinds from {before}{where}"
    return f"with {', '.join(parts)} {last}", depth


def rows(answer):
    def near(v):
        return float(f"{v:.6g}") if isinstance(v, float) else v
    return [{k: near(v) for k, v in row.items()} for row in json.loads(answer.body)["rows"]]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("builds", nargs="+", help="NAME=PROGRAMS[,FLAGS]; the last word is where the findings go")
    p.add_argument("--table", required=True)
    p.add_argument("--minutes", type=float, default=8)
    p.add_argument("--askers", type=int, default=4)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--port", type=int, default=21300)
    p.add_argument("--limit", default="8G")
    args = p.parse_args()
    builds, out = [x.split("=", 1) for x in args.builds[:-1]], args.builds[-1]
    os.makedirs(out, exist_ok=True)
    readers = {name: base.Reader(what.partition(",")[0], f"chains-{name}", args.port + i, {"logs": args.table}, limit=args.limit, flags=what.partition(",")[2].split()) for i, (name, what) in enumerate(builds)}
    first, lock, end = builds[0][0], threading.Lock(), time.time() + args.minutes * 60
    starting, alone, failed = threading.Lock(), threading.Lock(), []

    def ask_of(name, mine, sql):
        """What one asker is told by the reader of a build that all of them ask. One that is no more is started again, by whoever sees it first."""
        reader = readers[name]
        with starting:
            if not reader.program.alive():
                reader.again()
            if mine.get(name, (None, 0))[1] != reader.starts:
                mine[name] = reader.beside(), reader.starts
        return mine[name][0].ask(sql, seconds=30, whole=True)

    def ended_by(name, sql):
        """Whether a question ends a reader that nobody else asks: several were in the one that ended, and one of them ended it, or all together."""
        with alone:
            what = dict(builds)[name]
            fault = again.asked(what.partition(",")[0], sql, args.table, args.limit, 30, args.port + 50, flags=what.partition(",")[2].split())["fault"] or ""
        return "ended, alone too" if fault.startswith("ended") else "ended, with others in it"
    count, told, longest = {}, {}, {name: (0, "") for name in readers}
    found = base.Found(out, "chains")

    def ask(k):
        rng, mine = random.Random(f"{args.seed}-{k}"), {}
        while time.time() < end:
            sql, depth = chain(rng)
            got = {name: ask_of(name, mine, sql) for name in readers}
            ends = {name: ended_by(name, sql) for name, a in got.items() if a.status == "ENDED"}
            with lock:
                if got[first].status == 400 and not ends and all(b"too large" not in a.body and a.status != 500 for a in got.values()):
                    count["no SQL"] = count.get("no SQL", 0) + 1
                    continue
                count[depth] = count.get(depth, 0) + 1
                for name, a in got.items():
                    sort = ends.get(name) or str(a.status) + (" too large" if a.status == 400 and b"too large" in a.body else "")
                    if a.status == 200:
                        if a.seconds > longest[name][0]:
                            longest[name] = (round(a.seconds, 2), sql)
                        if got[first].status == 200 and rows(a) != rows(got[first]):
                            sort = "200, other rows"
                    told[name, sort] = told.get((name, sort), 0) + 1
                    if sort != "200" and a.status != got[first].status or sort == "200, other rows" or a.status in ("ENDED", 500):
                        found.add(f"{name}: {sort} where {first} says {got[first].status}", len(sql), {"depth": depth, "said": a.body[:300].decode(errors="replace") if a.status != 200 else ""}, sql)
                    if sort != "200":
                        with open(f"{out}/chains.jsonl", "a") as f:
                            f.write(json.dumps({"build": name, "what": sort, "depth": depth, "bytes": len(sql), "first": str(got[first].status), "first's seconds": round(got[first].seconds, 2), "said": a.body[:500].decode(errors="replace") if a.status != 200 else "", "sql": sql}) + "\n")

    def keep(k):
        try:
            ask(k)
        except BaseException as e:
            failed.append(repr(e)[:300])
            raise

    crew = [threading.Thread(target=keep, args=(k,)) for k in range(args.askers)]
    for t in crew:
        t.start()
    for t in crew:
        t.join()
    for r in readers.values():
        r.stop()
    found.write()
    print(json.dumps({"by steps": {str(k): v for k, v in sorted(count.items(), key=str)}, "told": {f"{a}: {b}": n for (a, b), n in sorted(told.items())}, "the longest": longest, "readers started": {name: r.starts for name, r in readers.items()}}, indent=1), flush=True)
    for words in failed:
        found.broke(words)
    found.end(any(told.values()))


if __name__ == "__main__":
    main()
