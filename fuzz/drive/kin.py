"""Expressions in one another whose plan doubles a level: a form that the planner writes out with its operand twice.

    python3 kin.py PROGRAMS OUT --table URL [--minutes 10] [--only WORDS] [--most 5] [--pairs]

`coalesce(a, b)` is planned as `case when a is not null then a else b end`, `x between a and b` as two comparisons of `x`, a
short `in` as as many. One within another n deep is a text of n lines and a plan of 2^n parts. Each form of the list is put
into itself, n deep, and is also a step of n `with`s, each of the one before (where a projection is folded into the next, a
column used twice doubles as well). Only the plan is made (`explain`). A fault is a plan let through that takes `--most`
seconds or a gibibyte. `--pairs`: two forms drawn at random, by turns, instead of one.
"""
import argparse
import json
import os
import random
import re
import time

import base
import bounds

S = "severity_number"
NUMBERS = [
    "nullif(?, 1)", "nullif(1, ?)", f"nullif({S}, ?)", "coalesce(?, 1)", f"coalesce({S}, ?)", f"coalesce(?, {S}, 2)", f"coalesce({S}, ?, 2)", "ifnull(?, 1)", f"ifnull({S}, ?)", "nvl(?, 1)", f"nvl({S}, ?)",
    "nvl2(?, 1, 2)", f"nvl2({S}, ?, 2)", f"nvl2({S}, 1, ?)", "case when ? > 1 then 1 else 2 end", f"case when {S} > 1 then ? else 2 end", f"case when {S} > 1 then 1 else ? end", f"case when {S} > 1 then ? end",
    "case ? when 1 then 2 when 3 then 4 else 5 end", "case ? when 1 then 2 end", f"case {S} when ? then 1 else 2 end", f"case {S} when 1 then ? when 2 then 3 end", f"case when {S} is null then 0 when ? > 3 then 1 else 2 end",
    "greatest(?, 1)", "greatest(1, ?)", f"least(?, {S})", f"least({S}, ?, 3)", "greatest(least(?, 5), 1)", "abs(?)", "-(?)", "(? + 1)", "(1 + ?)", "(? * 2)", "(? % 7)", "(? / 3)", "(? & 3)", "(? | 4)", "(? << 1)", "cast(round(?) as bigint)",
    "cast(power(?, 2) as bigint)", "cast(log(?) as bigint)", "cast(ln(exp(?)) as bigint)", "cast(sqrt(?) as bigint)", "cast(nanvl(cast(? as double), 1) as bigint)", "cast(trunc(?) as bigint)", "sign(?)", "cast(signum(?) as bigint)", "cast(log(2, ?) as bigint)",
    "cast(? between 0 and 5 as int)", "cast(? not between 0 and 5 as int)", f"cast({S} between ? and 9 as int)", "cast(? in (1, 2, 3) as int)", "cast(? in (1) as int)", "cast(? not in (1, 2, 3) as int)", f"cast({S} in (?, 1) as int)", f"cast(? in ({S}, 1, 2) as int)",
    "cast(? is null as int)", "cast(? is not null as int)", "cast(? is distinct from 1 as int)", "cast(? is not distinct from 1 as int)", "cast((? = 1) is true as int)", "cast((? = 1) is not false as int)", "cast((? = 1) is unknown as int)", "cast(not ? = 1 as int)",
    f"cast(? = 1 or {S} = 2 as int)", f"cast({S} = 2 and ? = 1 as int)", "cast((? = 1) = true as int)", "cast((? = 1) <> false as int)", "cast((? = 1) = (? = 1) as int)", "[?, 1][1]", "array_max([?, 1])", "array_length([?, 1])", "named_struct('x', ?)['x']", "map(['a'], [?])['a']", "make_array(?)[1]",
    "cast(? as bigint)", "try_cast(? as int)", "arrow_cast(?, 'Int64')", "length(cast(? as varchar))", "cast(substr(cast(? as varchar), 1, 3) as int)", "cast(concat(?, '1') as bigint)", "cast(concat_ws('', ?, '1') as bigint)", "cast(cast(? as varchar) || '1' as bigint)", "cast(left(cast(? as varchar), 2) as int)",
    "cast(cast(? as varchar) like '1%' as int)", "cast(cast(? as varchar) ilike 'a%' as int)", "cast(cast(? as varchar) ~ '^1' as int)", "cast(cast(? as varchar) like '%1%' as int)", "cast(cast(? as varchar) like '1' as int)", "cast(starts_with(cast(? as varchar), '1') as int)", "cast(contains(cast(? as varchar), '1') as int)", "strpos(cast(? as varchar), '1')", "position('1' in cast(? as varchar))", "cast(split_part(cast(? as varchar), '1', 1) as int)", "cast(trim(cast(? as varchar)) as int)", "cast(regexp_like(cast(? as varchar), '^1') as int)", "cast(regexp_replace(cast(? as varchar), '1', '2') as int)",
    "cast(date_part('year', to_timestamp(?)) as int)", "cast(extract(epoch from to_timestamp(?)) as bigint)", "cast(date_part('year', to_timestamp_seconds(?)) as int)", "cast(date_trunc('day', to_timestamp(?)) as bigint)", "cast(date_bin(interval '1 hour', to_timestamp(?)) as bigint)", "cast(to_timestamp(?) >= to_timestamp(5) as int)", "cast(date_part('year', to_timestamp(?)) = 1970 as int)",
    "(select ?)", f"(select max({S}) + ? from logs)", "cast(? in (select severity_number from logs) as int)", "cast(exists (select 1 from logs l where l.severity_number = ?) as int)", "cast(? = any (select severity_number from logs) as int)", "cast(? >= all (select severity_number from logs) as int)", "cast(? = any ([1, 2, 3]) as int)", "cast(array_has([1, 2, 3], ?) as int)", "cardinality([?, 1])", "cast(isnan(cast(? as double)) as int)", "cast(iszero(cast(? as double)) as int)",
]
STEPS = ["avg(a)", "stddev(a)", "sum(a + 1)", "sum(a) + count(a)", "var_pop(a)", "corr(a, a)", "covar_samp(a, a)", "regr_slope(a, a)", "count(distinct a)", "min(a) + max(a)", "median(a)", "approx_distinct(a)", "bool_and(a > 1)::int", "sum(a) filter (where a > 1)", "first_value(a order by a)", "array_agg(a)[1]", "percentile_cont(a, 0.5)"]
FRAMES = ["sum(a) over (order by a)", "lag(a, 1, a) over (order by a)", "row_number() over (partition by a order by a)", "avg(a) over (partition by a)", "ntile(3) over (order by a)", "sum(a) over (order by a range between 1 preceding and a following)"]


def nested(forms, n):
    v = S
    for i in range(n):
        v = forms[i % len(forms)].replace("?", v)
    return f"select {v} as n from logs limit 1"


def nested_where(forms, n):
    v = S
    for i in range(n):
        v = forms[i % len(forms)].replace("?", v)
    return f"select count(*) as n from logs where {v} = 1"


def stepped(forms, n):
    forms = [f if "from logs" in f else f.replace(S, "a") for f in forms]
    parts = [f"t0 as (select {S} as a from logs)"] + [f"t{i + 1} as (select {forms[i % len(forms)].replace('?', 'a')} as a from t{i})" for i in range(n)]
    return "with " + ", ".join(parts) + f" select count(*) as n from t{n} where a = 1"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--table", required=True)
    p.add_argument("--minutes", type=float, default=10)
    p.add_argument("--only")
    p.add_argument("--from", dest="first", type=int, default=0, help="the forms from this one on")
    p.add_argument("--most", type=float, default=5)
    p.add_argument("--pairs", action="store_true")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--limit", default="8G")
    p.add_argument("--port", type=int, default=27600)
    p.add_argument("--label", default="kin")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    args.flags = ""
    asker, found, rng = bounds.Asker(args), base.Found(args.out, "kin"), random.Random(args.seed)
    WAYS = {"in one another": nested, "in a condition": nested_where, "in steps": stepped}

    def todo():
        if args.pairs:
            while True:
                yield rng.choice(list(WAYS)), rng.sample(NUMBERS, 2 + (rng.random() < 0.3))
        for f in NUMBERS[args.first:]:
            for way in WAYS:
                yield way, [f]
        for f in STEPS + FRAMES:
            yield "in steps", [f]

    end, kinds, count, held = time.time() + args.minutes * 60, {}, 0, 0
    for way, forms in todo():
        if time.time() > end:
            print(json.dumps({"stopped": "the time is over"}), flush=True)
            break
        name = " of ".join(forms) + ", " + way
        if args.only and not re.search(args.only, name):
            continue
        count += 1
        seen, last, faults = [], None, []
        if held > 0.5:  # what a reader keeps after a form is not the next one's
            asker.reader.again()
        held = 0
        for n in (4, 8, 12, 15, 18, 21, 25, 30, 45, 60, 90, 130, 200, 300):
            sql = WAYS[way](forms, n)
            last = asker.ask("explain " + sql, seconds=30)
            seen.append([n, last["status"], last["seconds"], last["gib"]])
            held = max(held, last["gib"] or 0)
            if last["status"] != 200:
                break
            if last["seconds"] > args.most or (last["gib"] or 0) > 1:
                whole = asker.ask(sql, seconds=30)
                faults.append(f"let through {n} deep: {last['seconds']} s, {last['gib']} GiB; asked: {whole['status']} {whole['seconds']} s {whole['gib']} GiB")
                break
        if last["status"] not in (200, 400, 422) and not bounds.refused(last):
            faults.append(f"status {last['status']} at {seen[-1][0]} deep: {str(last.get('said'))[:160]}")
        print(json.dumps({"form": name, "faults": faults, "deep": seen, "said": last["status"] != 200 and str(last.get("said"))[:230]}), flush=True)
        for x in faults:
            kinds[x.split(":")[0]] = kinds.get(x.split(":")[0], 0) + 1
            found.add(f"{name}: {x.split(':')[0]}", len(sql), {"seen": seen}, sql)
    asker.stop()
    found.write()
    print(json.dumps({"forms": count, "kinds of fault": kinds}), flush=True)


if __name__ == "__main__":
    main()
