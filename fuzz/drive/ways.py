"""Ways round a bound on a question's planning: steps, last selects and conditions drawn at random, grown until refused.

    python3 ways.py PROGRAMS OUT --table URL [--minutes 10] [--seed 1] [--most 14] [--again FILE]

A bound that weighs the forms its author knew lets through the one beside them. So a question is put together of three parts:
a chain of n `with`s, each of the one before it by one to three forms in turn (an expression that uses its column once or
several times, a join that puts two columns into one, a union, a grouping), a condition of a kind that a reader's pruning may
or may not be able to use, and a last select that asks for a count, for the first few of an order, for the largest, for a
join. Sizes grow, and the whole question is asked, over a table of more files than the reader has threads, since what is done
for each file is seen on many alone. A fault is a question let through that takes `--most` seconds or two gibibytes, one that
ends the reader, one that leaves it busy, and a status of 500. The slowest ten let through are told at the end whatever they took.
"""
import argparse
import json
import os
import random
import time

import base
import bounds
import kin

ONCE = [f.replace("?", "a").replace(kin.S, "b") for f in kin.NUMBERS if "from logs" not in f]
SEVERAL = [
    "case when a = 1 then a else b end", "case when a = 1 then a when a = 2 then b else a + 1 end", "case when a > b then a end", "a + a", "a * a - a", "greatest(a, a + 1, b)", "nullif(a, a + 1)", "coalesce(nullif(a, 1), a)", "case a when 1 then a when b then 2 else a end",
    "cast(a in (1, 2, 3) or a = b as int)", "cast(a between a - 1 and a + 1 as int)", "cast(a = 1 and a < 9 or a > 5 as int)", "[a, a + 1][1]", "named_struct('x', a, 'y', a)['x']", "case when a is null then b when a = 1 then null else a end", "if(a = 1, a, b)", "cast(a is distinct from b or a = 2 as int)", "nvl2(a, a, b)",
]
TEXTS = [  # a text a level, of which a comparison may be written out as several
    "cast(cast(a as varchar) ~ '^(1|2|3)$' as int)", "cast(cast(a as varchar) ~ '1|2|3' as int)", "cast(cast(a as varchar) ~ '^(1|2)' as int)", "cast(regexp_like(cast(a as varchar), '^(1|2|3)$') as int)", "cast(cast(a as varchar) !~ '1|2' as int)", "cast(cast(a as varchar) similar to '(1|2)%' as int)", "cast(cast(a as varchar) ~* '^(x|1)$' as int)",
    "cast(cast(a as varchar) in ('1', '2') as int)", "cast(cast(a as varchar) between '0' and '5' as int)", "cast((a, 1) = (1, 1) as int)", "cast((a, b) in ((1, 2), (2, 1)) as int)", "cast(struct(a, 1) = struct(1, 1) as int)", "cast(a in (1, 2, 3, 4, 5) as int)", "cast(not (a in (1, 2) or a is null) as int)", "coalesce(a, b, 1, 2)", "coalesce(cast(a = 1 as int), b)",
    "cast(date_part('year', to_timestamp_seconds(a * 100000000)) = 1970 as int)", "cast(date_trunc('year', to_timestamp_seconds(a)) = to_timestamp(0) as int)", "cast(arrow_cast(a, 'Int32') = 1 as int)", "cast(array_has([1, 2, 3], a) or array_has([4, 5], a) as int)", "cast(array_position([1, 2, 3], a) as int)", "cast(a = any ([1, 2]) and a <> all ([3, 4]) as int)", "cast(floor(a / 2.0) = 1 as int)", "cast(a is not distinct from null as int)",
]
STEPS = [  # a whole step; @ is the one before
    "select a, b from @ full join (select 1 as a) q using (a)", "select a, b from @ full join (select b as a from t0 limit 3) q using (a)", "select a, b from @ natural full join (select 1 as a) q", "select a, b from @ left join (select 2 as a) q using (a)", "select a, b from @ right join (select 2 as a union all select 1) q using (a)",
    "select a, b from @ union all select b, a from @", "select a, b from @ union select a, 1 from @", "select a, b from @ where a = 1 or b = 1", "select a, b from @ where coalesce(a, b) in (1, 2, 5, 9)", "select a, max(b) as b from @ group by a", "select distinct a, b from @", "select a, b from @ order by a limit 1000", "select a, sum(b) over (partition by a) as b from @",
    "select a, b from @ where a in (select b from @)", "select a, b from @ where exists (select 1 from t0 where t0.a = @.a)", "select x.a, y.b from @ x join @ y on x.a = y.a and x.b = y.b", "select a, b from (select a, b from @) q", "select a, b from @ intersect select a, b from @", "select a, b from @ except select b, a from @", "select a, lag(b, 1, a) over (order by a) as b from @",
    "select b as a, a as b from @", "select a, (select max(a) from t0) as b from @", "select coalesce(a, b) as a, coalesce(b, a) as b from @", "select nullif(a, b) as a, nullif(b, a) as b from @", "select case when a = 1 then b else a end as a, case when b = 1 then a else b end as b from @", "select a + b as a, a - b as b from @", "select greatest(a, b) as a, least(a, b) as b from @",
]
SHUT = [  # conditions, of which a reader's pruning can use some
    "a = 1", "a > 1", "a is null", "a is not null", "not (a = 1)", "a in (1, 2, 3)", "a in (1, 2, 3, 4, 5)", "a between b and 9", "a = b", "a <> b", "a is distinct from b", "coalesce(a = 1, false)", "(a = 1) is true", "(a = 1) is not false", "(a = 1) = (b = 1)", "case when a = 1 then true else false end", "case when a = 1 then b = 1 end", "nullif(a, 1) is null",
    "starts_with(cast(a as varchar), '1')", "regexp_like(cast(a as varchar), '1|2')", "cast(a as varchar) ~ '^(1|2|3)$'", "cast(a as varchar) like '1%'", "cast(a as varchar) like '%1%'", "cast(a as varchar) not like '1'", "cast(a as varchar) ilike '1'", "array_has([1, 2], a)", "a = any ([1, 2, 3])", "a <> all ([4, 5])", "[a][1] = 1", "named_struct('x', a)['x'] = 1", "a % 2 = 1", "a + b > 3", "abs(a) = 1",
    "a = 1 or random() > 2", "a = 1 or b = 2 or a is null", "a = 1 and b in (1, 2)", "a in (select severity_number from logs)", "a not in (select severity_number + 100 from logs)", "exists (select 1 from logs l where l.severity_number = a)", "a = (select max(severity_number) from logs)", "(a, b) = (1, 1)", "(a, b) in ((1, 1), (2, 2))", "a = 1.5", "a = '1'", "cast(a as boolean)", "to_timestamp(a) < now()", "power(a, 2) = 1", "a = 1 or false", "true",
]
LAST = [
    "select count(*) as n from @ where C", "select count(*) as n from @ where C", "select count(*) as n from @ where C", "select a from @ order by a limit 3", "select a from @ where C order by a desc limit 3", "select a, b from @ order by b, a limit 3", "select max(a) as n from @", "select min(a) as n, max(b) as m from @ where C", "select a, count(*) as n from @ group by a order by n desc limit 3", "select a, count(*) as n from @ group by a having C1 limit 3",
    "select count(*) as n from @ join (select severity_number as c from logs limit 5) q on @.a = q.c", "select count(*) as n from @ join (select severity_number as c from logs limit 5) q on @.a = q.c where C", "select count(*) filter (where C) as n from @", "select a, row_number() over (partition by a order by b) as n from @ where C limit 3", "select a from @ where C limit 1", "select count(distinct a) as n from @ where C", "select a from @ where C union all select b from @ where C limit 3",
    "select count(*) as n from (select C as f from @) q where f", "select count(*) as n from (select C as f, a from @) q where not f or a = 7", "select count(*) as n from (select named_struct('x', a, 'y', b) as s from @) q where s['x'] = 1", "select s['x'] as n from (select named_struct('x', a, 'y', b) as s from @) q order by s['x'] limit 5", "select max(s['x']) as n from (select named_struct('x', a, 'y', b) as s from @) q",
    "select a from @ order by a limit 5", "select b from @ order by b desc nulls last limit 5", "select a, b from @ where C order by a, b limit 5 offset 2", "select max(a) as n from @", "select min(b) as n from @", "select a, min(b) as n from @ group by a order by n limit 3", "select distinct a from @ order by a limit 3", "select first_value(a order by b) as n from @", "select a from (select a, rank() over (order by b) as r from @) q where r < 3 limit 3",
]
SIZES = (2, 4, 6, 8, 10, 12, 14, 17, 20, 24, 30, 40, 60, 90, 140, 220, 350)


def drawn(rng):
    steps = []
    for _ in range(rng.choice((1, 1, 1, 2, 2, 3))):
        kind = rng.random()
        if kind < 0.3:
            steps.append(rng.choice(STEPS))
        else:
            form = rng.choice(ONCE if kind < 0.5 else TEXTS if kind < 0.75 else SEVERAL)
            steps.append(rng.choice(("select {} as a, b from @", "select {} as a, b from @", "select {} as a, a as b from @", "select b as a, {} as b from @", "select {} as a, b from @ where b = 1 or a = 1")).format(form))
    return {"steps": steps, "last": rng.choice(LAST), "shut": rng.choice(SHUT), "plain": rng.random() < 0.1}


def grid(part, of):
    """Every form that may double under each of the last selects that put it into a scan another way; the `part`th of `of` parts."""
    lasts = ["select a from @ order by a limit 5", "select max(a) as n from @", "select count(*) as n from (select a = 1 as f from @) q where f", "select count(*) as n from (select named_struct('x', a) as s from @) q where s['x'] = 1", "select count(distinct a) as n from @ where a is not null"]
    every = [{"steps": [f"select {form} as a, b from @"], "last": last, "shut": "a = 1", "plain": False} for form in SEVERAL + TEXTS + ONCE for last in lasts]
    return every[part::of]


def question(w, n):
    parts = ["t0 as (select severity_number as a, severity_number + 1 as b from logs)" if not w["plain"] else "t0 as (select 1 as a, 2 as b)"]
    parts += [f"t{i + 1} as (" + w["steps"][i % len(w["steps"])].replace("@", f"t{i}") + ")" for i in range(n)]
    last = w["last"].replace("C1", w["shut"].replace("b", "count(*)") if w["shut"] in ("a = b", "a <> b", "a + b > 3") else "a = 1").replace("C", w["shut"]).replace("@", f"t{n}")
    return "with " + ", ".join(parts) + " " + last


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--table", required=True)
    p.add_argument("--minutes", type=float, default=10)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--most", type=float, default=14)
    p.add_argument("--limit", default="8G")
    p.add_argument("--flags", default="", help="more for the reader, with blanks between")
    p.add_argument("--port", type=int, default=27800)
    p.add_argument("--label", default="ways")
    p.add_argument("--seconds", type=float, default=30, help="how long a question may take before it is given up")
    p.add_argument("--grid", help="0/4: not drawn, but the first of four parts of every form under each of five last selects")
    p.add_argument("--again", help="a file of cases, one a line, to ask instead of drawn ones")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    asker, found, rng = bounds.Asker(args), base.Found(args.out, "ways"), random.Random(args.seed)
    given = [json.loads(line) for line in open(args.again)] if args.again else grid(*map(int, args.grid.split("/"))) if args.grid else None
    end, kinds, slow, count, held, never = time.time() + args.minutes * 60, {}, [], 0, 0, 0
    while time.time() < end:
        w = drawn(rng) if given is None else given.pop(0) if given else None
        if w is None:
            break
        count += 1
        if held > 0.5:  # what a reader keeps after a question is not the next one's
            asker.reader.again()
        held, seen, faults, best, said = 0, [], [], None, None
        sizes, good, bad = iter(SIZES), 0, None
        while True:  # grown until refused, and then halved in on: the dearest let through stands beside the first refused
            n = next(sizes, None) if bad is None else (good + bad) // 2
            if n is None or n == good:
                break
            sql = question(w, n)
            a = asker.ask(sql, seconds=args.seconds)
            seen.append([n, a["status"], a["seconds"], a["cpu"], a["gib"], *([f"idle after {a['idle after']} s"] if "idle after" in a else [])])
            held = max(held, a["gib"] or 0)
            if a["status"] != 200:
                if a.get("idle after", 0) > 2:
                    faults.append("busy more than two seconds after it was given up")
                if a["status"] not in (503, 507) and not bounds.refused(a):
                    faults.append(f"{a['status']}: " + str(a.get("said"))[:160] if a["status"] == 500 else str(a["status"]))
                    break
                bad, said = n, str(a.get("said"))[:230]
                continue
            good = n
            if best is None or a["seconds"] > best[0]:
                best = (a["seconds"], a["cpu"], a["gib"], n)
            if a["seconds"] > args.most:
                faults.append("let through, and slow")
            if (a["gib"] or 0) > 2:
                faults.append("let through, and large")
            if a.get("idle after", 0) > 2:
                faults.append("busy more than two seconds after it")
            if faults:
                break
        never += not good
        print(json.dumps({"case": w, "faults": faults, "asked": seen, "said": said or a["status"] != 200 and str(a.get("said"))[:230]}), flush=True)
        if best:
            slow = sorted([*slow, (*best, w)], key=lambda x: x[0], reverse=True)[:10]
        for x in faults:
            kinds[x] = kinds.get(x, 0) + 1
            found.add(x, len(sql), {"case": w, "asked": seen}, sql)
    asker.stop()
    found.write()
    print(json.dumps({"cases": count, "refused at the smallest size": never, "kinds of fault": kinds, "the slowest let through": slow}), flush=True)
    found.end(count)


if __name__ == "__main__":
    main()
