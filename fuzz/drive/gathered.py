"""Questions that make rows or text out of nothing, or out of a table beside itself, and gather them: does one asker end a reader?

    python3 gathered.py PROGRAMS OUT --table URL [--minutes 20] [--flags-of off= --flags-of "ahead=--memory-ahead-ms 150"] [--only WORDS]

Little is read, so nothing that counts what is read holds such a question back, and what it holds may grow faster than a
look at the memory now and then can see. Every way of making rows is put under every way of gathering them, at sizes that
double until the reader says 507, takes too long or ends. Each is asked alone, of a reader of its own, with each of the settings.

Run it with nothing else on the machine: beside other work the same question grows slower and is given up in time.
"""
import argparse
import json
import os
import random
import re
import time

import base
import ends

# Where rows come from, with a key of a few values `k` and a text `v`; {n} is how many are asked for.
MAKES = {
    "range": "select value % 7 as k, repeat('x', 1000 + value % 9) as v from range(0, {n})",
    "generate_series": "select value % 7 as k, repeat('y', 1000 + value % 9) as v from generate_series(1, {n})",
    "range, short texts": "select value % 7 as k, cast(value as varchar) as v from range(0, {n})",
    "range beside range": "select a.value % 7 as k, lpad(cast(b.value as varchar), 1000, 'z') as v from range(0, {n} / 1000) a, range(0, 1000) b",
    "itself by one value": "select a.severity_number as k, b.body as v from (select * from logs limit {n} / 10000) a join (select * from logs limit 10000) b on a.trace_flags = b.trace_flags",
    "itself by nothing": "select a.severity_number as k, b.body as v from (select * from logs limit {n} / 10000) a, (select * from logs limit 10000) b",
    "unnested": "select a.severity_number as k, repeat('w', 1000) as v from (select severity_number, unnest(range(0, {n} / 10000)) as u from logs limit 10000) a",
}

# What is made of them.
GATHERS = {
    "array_agg": "select k, array_agg(v) as g from @ group by k",
    "string_agg": "select k, string_agg(v, ', ') as g from @ group by k",
    "array_agg of the different": "select k, array_agg(distinct v) as g from @ group by k",
    "array_agg in order": "select k, array_agg(v order by v desc) as g from @ group by k",
    "all in one": "select array_length(array_agg(v)) as g from @",
    "count of the different": "select k, count(distinct v || cast(k as varchar)) as g from @ group by k",
    "a sort": "select max(r) as g from (select row_number() over (order by v) as r from @)",
    "a window": "select max(g) as g from (select count(*) over (partition by k) as g, v from @) where v is not null",
}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--table", required=True)
    p.add_argument("--minutes", type=float, default=20)
    p.add_argument("--flags-of", action="append", default=[], help="NAME=FLAGS: one of the settings each is asked with")
    p.add_argument("--from", dest="least", type=int, default=100_000)
    p.add_argument("--most", type=int, default=100_000_000)
    p.add_argument("--by", type=int, default=8, help="how much larger the next is")
    p.add_argument("--times", type=int, default=3, help="how often a size that ended or was told 507 is asked in all")
    p.add_argument("--seconds", type=float, default=30)
    p.add_argument("--limit", default="8G")
    p.add_argument("--only")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--port", type=int, default=28950)
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    settings = {x.split("=", 1)[0]: x.split("=", 1)[1].split() for x in args.flags_of} or {"off": [], "ahead": ["--memory-ahead-ms", "150"]}
    todo = [(m, g) for m in MAKES for g in GATHERS if not args.only or args.only in f"{g} of {m}"]
    random.Random(args.seed).shuffle(todo)
    found, end, count = base.Found(args.out, "gathered"), time.time() + args.minutes * 60, 0
    for made, gather in todo:
        if time.time() > end:
            break
        for setting, flags in settings.items():
            n, told = args.least, {}
            while n <= args.most:
                sql = GATHERS[gather].replace("@", "(" + MAKES[made].replace("{n}", str(n)) + ")")
                told[n] = []
                for _ in range(args.times):
                    reader = base.Reader(args.programs, "gathered", args.port, {"logs": args.table}, limit=args.limit, flags=flags)
                    got, cpu, gib, ended = ends.together(reader, sql, 1, args.seconds)
                    reader.stop()
                    status, seconds, said = got[0]
                    told[n].append(["ENDED" if ended else status, seconds, gib])
                    if ended or status not in (200, 400, 503, 504, 507):
                        found.add(f"{setting}: {'the reader ended' if ended else f'status {status}'}: {gather} of {made}", n, {"seconds": seconds, "gib": gib, "said": said}, sql)
                    if not ended and status != 507:
                        break
                if any(x[0] != 200 for x in told[n]):
                    break
                n *= args.by
            count += 1
            print(json.dumps({"gather": gather, "of": made, "setting": setting, "by rows": told, "said": re.sub(r"\s+", " ", said)[:120]}), flush=True)
    found.write()
    print(json.dumps({"cells": count, "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}), flush=True)
    if not count:
        raise SystemExit("nothing was asked")


if __name__ == "__main__":
    main()
