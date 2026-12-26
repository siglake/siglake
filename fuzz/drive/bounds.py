"""Where a reader begins to refuse a question for what planning it takes: the largest let through, the smallest refused.

    python3 bounds.py PROGRAMS OUT --table URL edges [--only WORDS]       each family of questions grown until it is refused, then halved in on
    python3 bounds.py PROGRAMS OUT --table URL folder DIR [DIR ...]       each file asked once: refused at once, or answered in time, and nothing left busy
    python3 bounds.py PROGRAMS OUT --table URL against LOG [LOG ...]      the smallest refused of a log of `edges`, asked of another build
    python3 bounds.py PROGRAMS OUT --table URL words                      comments, literals and quoted names that look like a question move no count

While a question is planned `/readyz` is asked all the time; what a question let through took is told with it.
"""
import argparse
import collections
import glob
import json
import os
import re
import threading
import time

import base

T, A = "logs", "log_attributes['u']"
j = lambda sep, n, f: sep.join(f(i) for i in range(n))


def withs(n, first, each, last):
    """A chain of `with`s, each of the one before it."""
    return "with t0 as (" + first + "), " + ", ".join(f"t{i + 1} as (" + each.replace("@", f"t{i}") + ")" for i in range(n)) + " " + last.replace("@", f"t{n}")


NUMBER, TEXT = "select severity_number as a, body as s from logs", "select body as a from logs"
FAMILIES = {
    "or of comparisons": lambda n: f"select count(*) as n from {T} where " + j(" or ", n, lambda i: f"severity_number = {i + 100}"), "and of comparisons": lambda n: f"select count(*) as n from {T} where " + j(" and ", n, lambda i: f"severity_number <> {i + 100}"),
    "or of attributes": lambda n: f"select count(*) as n from {T} where " + j(" or ", n, lambda i: f"{A} = 'k{i}'"), "a sum": lambda n: "select " + j(" + ", n, lambda i: "severity_number") + f" as n from {T} limit 1", "a sum of numbers": lambda n: "select " + j(" + ", n, lambda i: str(i)) + " as n",
    "texts put together": lambda n: "select length(" + j(" || ", n, lambda i: "body") + f") as n from {T} limit 1", "nots": lambda n: f"select count(*) as n from {T} where " + "not " * n + "severity_number = 1", "casts": lambda n: "select " + "severity_number" + "::bigint::int" * (n // 2) + f" as n from {T} limit 1",
    "an `in` of numbers": lambda n: f"select count(*) as n from {T} where severity_number in ({j(',', n, str)})", "an `in` of attributes": lambda n: f"select count(*) as n from {T} where {A} in ({j(',', n, lambda i: chr(39) + 'k' + str(i) + chr(39))})", "an `in` of sums": lambda n: f"select count(*) as n from {T} where severity_number in ({j(',', n, lambda i: f'severity_number + {i}')})",
    "columns": lambda n: "select " + j(", ", n, lambda i: f"severity_number + {i} as c{i}") + f" from {T} limit 1", "columns summed": lambda n: "select " + j(", ", n, lambda i: f"sum(severity_number + {i}) as c{i}") + f" from {T}", "columns with a filter": lambda n: "select " + j(", ", n, lambda i: f"count(*) filter (where severity_number = {i}) as c{i}") + f" from {T}",
    "windows": lambda n: "select " + j(", ", n, lambda i: f"sum(severity_number) over (order by timestamp_ns + {i}) as c{i}") + f" from {T} limit 1", "windows alike": lambda n: "select " + j(", ", n, lambda i: f"sum(severity_number + {i}) over (partition by service_name order by timestamp_ns) as c{i}") + f" from {T} limit 1",
    "whens of values": lambda n: f"select case severity_number {j(' ', n, lambda i: f'when {i + 100} then {i}')} end as n from {T} limit 1", "whens of booleans": lambda n: f"select count(*) as n from (select severity_number > 1 as b from {T}) q where case {j(' ', n, lambda i: 'when b then true')} end", "cases in one another": lambda n: "select " + j("", n, lambda i: f"case when severity_number = {i + 50} then {i} else ") + "0" + " end" * n + f" as n from {T} limit 1",
    "ordered by a sum": lambda n: f"select severity_number as a, severity_number + 1 as b from {T} order by " + j(" + ", n, lambda i: "severity_number") + " limit 1", "grouped by a sum": lambda n: f"select count(*) as n from {T} where severity_number = 9 group by " + j(" + ", n, lambda i: "severity_number") + " limit 1", "partitioned by a sum": lambda n: f"select row_number() over (partition by service_name, {j(' + ', n, lambda i: 'severity_number')} order by timestamp_ns) as n from {T} where severity_number = 9 limit 1",
    "ordered by many": lambda n: f"select body from {T} order by {j(', ', n, lambda i: f'severity_number + {i}')} limit 1", "grouped by many": lambda n: f"select count(*) as n from {T} group by {j(', ', n, lambda i: f'severity_number + {i}')} limit 1",
    "a cube": lambda n: f"select count(*) as n from (select {j(', ', n, lambda i: f'severity_number + {i} as c{i}')} from {T} limit 1) q group by cube ({j(', ', n, lambda i: f'c{i}')}) limit 1", "a rollup": lambda n: f"select count(*) as n from (select {j(', ', n, lambda i: f'severity_number + {i} as c{i}')} from {T} limit 1) q group by rollup ({j(', ', n, lambda i: f'c{i}')}) limit 1", "grouping sets": lambda n: f"select count(*) as n from {T} group by grouping sets ({j(', ', n, lambda i: f'(severity_number + {i})')}) limit 1",
    "unions": lambda n: "select count(*) as n from (" + j(" union all ", n, lambda i: f"select body from {T} where severity_number = {i}") + ") q", "unions of values": lambda n: j(" union ", n, lambda i: f"select {i} as n") + " limit 1", "intersects": lambda n: j(" intersect ", n, lambda i: f"select severity_number as a from {T}") + " limit 1", "excepts": lambda n: j(" except ", n, lambda i: f"select severity_number + {i} as a from {T}") + " limit 1",
    "joins": lambda n: f"select count(*) as n from (select 1 as a) t " + j(" ", n, lambda i: f"join (select 1 as a) t{i} on t.a = t{i}.a"), "joins of the table": lambda n: f"select count(*) as n from {T} t " + j(" ", n, lambda i: f"join {T} t{i} on t.timestamp_ns = t{i}.timestamp_ns and t{i}.severity_number = 77"), "left joins using": lambda n: f"select count(*) as n from (select 1 as a) t " + j(" ", n, lambda i: f"left join (select 1 as a) t{i} using (a)"), "tables listed": lambda n: "select count(*) as n from " + j(", ", n, lambda i: f"(select 1 as a) t{i}"),
    "a funnel": lambda n: "with " + j(", ", n + 1, lambda i: f"s{i} as (select {A} as u, min(timestamp_ns) as t from {T}{f' join s{i - 1} on {A} = s{i - 1}.u and timestamp_ns > s{i - 1}.t' if i else ''} where severity_number > {i % 9} group by 1)") + " select " + j(", ", n + 1, lambda i: f"(select count(*) from s{i}) as c{i}"),
    "subqueries in one another": lambda n: "select a from (" * n + "select 1 as a" + ") q" * n, "exists in one another": lambda n: f"select count(*) as n from {T} t where " + j("", n, lambda i: f"exists (select 1 from {T} t{i} where t{i}.severity_number > {i} and ") + "true" + ")" * n, "scalar subqueries": lambda n: "select " + j(" + ", n, lambda i: f"(select max(severity_number) from {T} where severity_number > {i})") + " as n", "brackets": lambda n: "select " + "(" * n + "1" + ")" * n + " as n",
    "`position` in one another": lambda n: "select " + "position(" * n + "'a'" + " in 'a')::varchar" * n + " as n", "functions in one another": lambda n: "select " + "abs(" * n + "severity_number" + ")" * n + f" as n from {T} limit 1", "lengths in one another": lambda n: "select " + "length(cast(" * n + "severity_number" + " as varchar))" * n + f" as n from {T} limit 1", "coalesces in one another": lambda n: "select count(*) as n from " + T + " where " + "coalesce(nullif(" * n + "body" + f", 'x'), {A})" * n + " = 'q'",
    "betweens in one another": lambda n: "select count(*) as n from " + T + " where " + "(" * n + "severity_number" + " between 0 and 1)::int" * n + " = 1", "lists in one another": lambda n: "select " + "[" * n + "1" + "]" * n + " as n", "structs in one another": lambda n: "select " + "named_struct('x', " * n + "1" + ")" * n + " as n", "`>= all`": lambda n: "select " + "severity_number" + " > all([1, 2])::int" * n + f" as n from {T} limit 1", "types in one another": lambda n: "select arrow_cast(null, '" + "List(" * n + "Int32" + ")" * n + "') as n", "values": lambda n: "select count(*) as n from (values " + j(",", n, lambda i: f"({i})") + ") v",
    "withs, each of the last": lambda n: withs(n, NUMBER, "select a + 1 as a from @", "select max(a) as n from @"), "withs nobody names": lambda n: "with " + j(", ", n, lambda i: f"t{i} as (select {i} as a)") + " select 1 as n", "withs filtered": lambda n: withs(n, NUMBER, "select a + 1 as a from @ where a > 0", "select count(*) as n from @ where a = 8"),
    "numbers doubled, filtered": lambda n: withs(n, NUMBER, "select a + a as a from @", "select count(*) as n from @ where a = 8"), "numbers doubled, the most": lambda n: withs(n, NUMBER, "select a + a as a from @", "select max(a) as n from @"), "numbers doubled, ordered": lambda n: withs(n, NUMBER, "select a + a as a from @", "select a as n from @ order by a limit 1"),
    "texts doubled": lambda n: withs(n, "select left(body, 1) as a from logs", "select a || a as a from @", "select max(length(a)) as n from @"), "texts doubled, filtered": lambda n: withs(n, "select left(body, 1) as a from logs", "select a || a as a from @", "select count(*) as n from @ where a = 'q'"), "cases doubled": lambda n: withs(n, TEXT, "select case when a = '' then null else a end as a from @", "select count(*) as n from @ where a = 'q'"), "coalesces doubled": lambda n: withs(n, NUMBER, "select coalesce(a, 0) as a from @", "select count(*) as n from @ where a = 8"), "nullifs doubled": lambda n: withs(n, f"select body as a, {A} as b from logs", "select coalesce(nullif(trim(a), ''), b) as a, b from @", "select count(*) as n from @ where a = 'q'"),
    "unions of itself": lambda n: withs(n, "select severity_number as a from logs limit 1", "select a from @ union all select a from @", "select count(*) as n from @"), "joins with itself": lambda n: withs(n, "select 1 as a", "select l.a from @ l join @ r using (a)", "select count(*) as n from @"), "anti joins with itself": lambda n: withs(n, NUMBER, "select l.a, l.s from @ l left anti join @ r using (a)", "select count(*) as n from @"), "shares of a total": lambda n: withs(n, NUMBER, "select a / (select sum(a) from @) as a from @", "select max(a) as n from @"), "ins of itself": lambda n: withs(n, NUMBER, "select a from @ where a in (select a from @)", "select count(*) as n from @"),
    "structs doubled": lambda n: withs(n, NUMBER, "select named_struct('x', a, 'y', a) as a from @", "select count(*) as n from @"), "structs doubled, asked for": lambda n: withs(n, "select severity_number as a from logs limit 1", "select named_struct('x', a, 'y', a) as a from @", "select a as n from @"), "lists doubled": lambda n: withs(n, "select severity_number as a from logs limit 1", "select [a, a] as a from @", "select a as n from @"), "maps doubled": lambda n: withs(n, "select severity_number as a from logs limit 1", "select map(['x', 'y'], [a, a]) as a from @", "select count(*) as n from @"),
    "withs in one another": lambda n: j("", n, lambda i: f"with t{i} as (") + "select 1 as a" + j("", n, lambda i: f") select a from t{n - 1 - i}"), "columns through unions": lambda n: withs(4, "select " + j(", ", n, lambda i: f"severity_number + {i} as c{i}") + " from logs limit 1", "select * from @ union all select * from @", "select count(*) as n, " + j(", ", n, lambda i: f"max(c{i}) as c{i}") + " from @"), "columns through joins": lambda n: "select count(*) as n from " + j(" join ", 8, lambda k: "(select 1 as k, " + j(", ", n, lambda i: f"{i} as c{k}_{i}") + f") q{k}" + (" using (k)" if k else "")),
    "an unnest of unnests": lambda n: "select " + "unnest(" * n + "[" * n + "1" + "]" * n + ")" * n + " as n", "pipes": lambda n: "from logs" + " |> where severity_number > 0" * n + " |> aggregate count(*) as n", "distinct ons": lambda n: "select a from (" * n + "select severity_number as a from logs" + f") q" * n + " where a = 1 limit 1", "intervals": lambda n: "select timestamp '2026-01-01T00:00:00'" + " + interval '1 day'" * n + " as n", "likes": lambda n: f"select count(*) as n from {T} where " + j(" or ", n, lambda i: f"body like '%w{i}%'"), "patterns": lambda n: f"select count(*) as n from {T} where regexp_like(body, '{j('|', n, lambda i: f'w{i}')}')",
}
STANDS = ("the reader's `--max-planning-seconds`", "too long a chain", "too large", "too many", "too deep", "`--max-planning-seconds`", "nested", "recursion", "levels", "parts", "joins", "fields")


class Asker:
    def __init__(self, args):
        self.args, self.over, self.slow, self.missed = args, False, 0.0, 0
        self.reader = base.Reader(args.programs, args.label, args.port, {"logs": args.table}, limit=args.limit, flags=args.flags.split())
        threading.Thread(target=self.look, daemon=True).start()

    def look(self):
        while not self.over:
            at = time.time()
            ok = base.get(self.args.port, "/readyz", timeout=10) is not None
            self.slow, self.missed = max(self.slow, time.time() - at), self.missed + (not ok)
            time.sleep(0.05)

    def ask(self, sql, seconds=40):
        """Status, seconds, GiB at the most, what it said, the slowest /readyz while it was asked, and the processors busy after."""
        self.slow, self.missed = 0.0, 0
        at = time.time()
        a = self.reader.ask(sql, seconds=seconds)
        took, slow, missed = time.time() - at, self.slow, self.missed
        said = a.body[:400].decode(errors="replace") if a.status != 200 else ""
        busy = self.reader.busy(0.3, 0.7) if took > 1 and a.status not in ("ENDED",) else 0
        out = {"status": a.status, "seconds": round(took, 2), "cpu": a.cpu and round(a.cpu, 2), "gib": a.peak and round(a.peak / base.GIB, 2), "readyz": round(slow, 2), "said": said}
        if missed:
            out["readyz missed"] = missed
        if busy and busy > 0.2:
            out["busy after"], since = round(busy, 2), time.time()
            while (busy or 0) > 0.2 and time.time() - since < 60 and self.reader.program.alive():
                busy = self.reader.busy(0, 0.5)
            out["idle after"] = round(time.time() - since + 1, 1)  # seconds from the answer, or from its giving up
        if a.status in ("ENDED", "CUT", "TIMEOUT") or out.get("busy after"):
            self.reader.again()
        return out

    def stop(self):
        self.over = True
        self.reader.stop()


def refused(a):
    return a["status"] in (400, 413, 422)


def edges(args, asker):
    found = base.Found(args.out, "bounds")
    for name, f in FAMILIES.items():
        if args.only and not re.search(args.only, name):
            continue
        good, bad, at, n, slowest = None, None, {}, 1, None
        plan = (lambda n: f(n)) if name == "pipes" else (lambda n: "explain " + f(n))  # what a bound is on: the plan alone is made
        while len(f(n)) < 1_000_000:
            a = at[n] = asker.ask(plan(n))
            if refused(a) or a["status"] != 200 or a["seconds"] > args.most:
                bad = n
                break
            good, n = n, n * 2
        while good and bad and bad - good > max(1, good // 100):
            n = (good + bad) // 2
            a = at[n] = asker.ask(plan(n))
            if a["status"] == 200 and a["seconds"] <= args.most:
                good = n
            else:
                bad = n
        for n, a in at.items():
            if a["status"] == 200 and (slowest is None or a["seconds"] > at[slowest]["seconds"]):
                slowest = n
        faults, last = [], at.get(bad)
        whole = asker.ask(f(good), seconds=30) if good else None  # and the largest let through, answered as well
        if last and not refused(last):
            faults.append(f"not refused: {last['status']}" + (f" after {args.most:.0f} s or more" if last["status"] == 200 else ""))
        elif last and last["seconds"] > 0.5:
            faults.append("refused, but not at once")
        for n, a in at.items():
            if a.get("busy after"):
                faults.append("busy after it")
            if a.get("readyz missed"):
                faults.append("/readyz missed")
            if a["status"] == 200 and (a["gib"] or 0) > 2:
                faults.append("more than 2 GiB")
        if whole and whole["status"] == "ENDED":
            faults.append("the largest let through ends the reader")
        print(json.dumps({"family": name, "faults": sorted(set(faults)), "let through": good, "of it": at.get(good), "refused": bad, "said": last, "answered": whole and {k: whole[k] for k in ("status", "seconds", "cpu", "gib")}, "slowest": [slowest, at.get(slowest)] if slowest != good else None, "bytes": good and len(f(good))}), flush=True)
        for x in set(faults):
            found.add(f"{name}: {x}", bad or good, {"let through": good, "refused": bad, "said": last}, f(bad or good))
    found.write()
    print(json.dumps({"kinds of fault": sorted(found.groups)}), flush=True)


def against(args, asker):
    """Each smallest question refused in a log of `edges`, asked of another build: what of it was answered before."""
    lost = []
    for path in args.dirs:
        for line in open(path):
            d = json.loads(line)
            if not d.get("said") or not refused(d["said"]):
                continue
            f, n = FAMILIES[d["family"]], d["refused"]
            plan, whole = asker.ask("explain " + f(n) if d["family"] != "pipes" else f(n)), asker.ask(f(n))
            if whole["status"] == 200:
                lost.append(d["family"])
            print(json.dumps({"family": d["family"], "refused": n, "bytes": len(f(n)), "planned": plan, "answered": whole}), flush=True)
    print(json.dumps({"answered by this build": lost}), flush=True)


def folder(args, asker):
    found, tally = base.Found(args.out, "folder"), collections.Counter()
    for where in args.dirs:
        for path in sorted(glob.glob(f"{where}/*.sql") + glob.glob(f"{where}/*/input")):
            with open(path, errors="replace") as f:
                sql = f.read().strip()
            a = asker.ask(sql)
            faults = [w for w, x in (("the reader ended", a["status"] == "ENDED"), ("no answer", a["status"] in ("CUT", "TIMEOUT")), (f"status {a['status']}", a["status"] in (500, 504)), ("refused, but not at once", refused(a) and a["seconds"] > 0.5), ("takes more than 12 s", a["seconds"] > 12), ("busy after", "busy after" in a), ("/readyz missed", "readyz missed" in a)) if x]
            tally[str(a["status"])] += 1
            name = os.path.basename(os.path.dirname(path) if path.endswith("/input") else path)
            print(json.dumps({"file": name, "bytes": len(sql), "faults": faults, **a}), flush=True)
            for x in faults:
                found.add(f"{name}: {x}", len(sql), a, sql)
    found.write()
    print(json.dumps({"answers": dict(tally), "kinds of fault": sorted(found.groups)}), flush=True)


def words(args, asker):
    """What looks like a question and is none, beside a question at each side of a bound."""
    noise = ["with t as (select a + a as a from t) " * 40, "select " + "(" * 60 + "1" + ")" * 60, " union all select 1" * 700, " or a = 1" * 2500, " join t using (a)" * 700, "position(" * 40, "case when " * 3000, "[" * 100, "' or 1 = 1 or '" * 10]
    wraps = {"a comment": lambda x: "/* " + x.replace("*/", "") + " */", "a comment to the line's end": lambda x: "-- " + x + "\n", "a comment in comments": lambda x: "/* /* " + x + " */ */", "a literal": None, "a quoted name": None, "a text of dollars": None}
    sides, bad = {}, 0
    for name in ("or of comparisons", "numbers doubled, filtered", "joins with itself", "unions of itself", "unions", "coalesces doubled", "texts doubled"):
        f, n = FAMILIES[name], 1
        while asker.ask(f(n))["status"] == 200:
            n *= 2
        low = n // 2
        while n - low > 1:
            mid = (low + n) // 2
            low, n = (mid, n) if asker.ask(f(mid))["status"] == 200 else (low, mid)
        sides[name] = (f, low, n)
    plain = lambda said: re.sub(r"\s+", " ", said)
    for name, (f, low, high) in sides.items():
        for size, want in ((low, 200), (high, 400)):
            first = asker.ask(f(size))
            for wrap, put in wraps.items():
                for x in noise:
                    sql = f(size)
                    if put:
                        sql = put(x) + sql + " " + put(x)
                    else:
                        x = x.replace("'", "''") if wrap == "a literal" else x.replace('"', '""')
                        column = f"'{x}'" if wrap == "a literal" else f"$q${x}$q$" if "dollars" in wrap else None
                        sql = f"select q.*, {column} as noise from ({sql}) q" if column else f'select q.n as "{x}" from ({sql}) q'
                        beside = asker.ask(sql.replace(x, "x"))  # with one more `select` around it, and nothing else: what the count is then
                        if beside["status"] != want:
                            continue
                    a = asker.ask(sql)
                    if a["status"] != want or want == 400 and wrap.startswith("a comment") and plain(a["said"]) != plain(first["said"]):
                        bad += 1
                        print(json.dumps({"beside": name, "size": size, "what": wrap, "noise": x[:40], "wanted": want, **a, "first": first["said"][:200]}), flush=True)
    print(json.dumps({"sides": {k: v[1:] for k, v in sides.items()}, "moved": bad}), flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("what", choices=["edges", "folder", "words", "against"])
    p.add_argument("dirs", nargs="*")
    p.add_argument("--table", required=True)
    p.add_argument("--limit", default="8G")
    p.add_argument("--flags", default="", help="more for the reader, with blanks between")
    p.add_argument("--most", type=float, default=15, help="seconds after which a question let through is a fault")
    p.add_argument("--only")
    p.add_argument("--port", type=int, default=27500)
    p.add_argument("--label", default="bounds")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    asker = Asker(args)
    {"edges": edges, "folder": folder, "words": words, "against": against}[args.what](args, asker)
    asker.stop()


if __name__ == "__main__":
    main()
