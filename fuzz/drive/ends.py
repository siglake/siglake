"""Does one asker end a reader? Every step that may double, under each last select, at the largest size that is not refused: how long does it take, and what does the reader hold?

    python3 ends.py PROGRAMS OUT --table URL --cells varies:max,varies:order,one:max2

A refusal costs nothing, so the largest size that passes is found by halving, each try given up after a moment; then that size is asked alone of a fresh reader and let run. What is
smaller holds less. To be run with nothing else on the machine: what runs beside a question slows its growth, and a bound that looks from time to time then sees it in time.
ways.py goes no further than the first fault, and so not to the size after one that took 5 GiB, which is the one that matters. `varies`: a column of several values in every file;
`one`: of one value in each file, which a scan puts in as a constant.
"""
import argparse
import json
import os
import random
import threading
import time

import base
import ways

LASTS = {
    "max": "select max(a) as n from @",
    "min": "select min(a) as n from @",
    "order": "select a from @ order by a limit 5",
    "max2": "select max(a) as n, max(b) as m from @",
    "order2": "select a, b from @ order by b, a limit 5",
    "flag": "select count(*) as n from (select a = 1 as f from @) q where f",
    "field": "select count(*) as n from (select named_struct('x', a) as s from @) q where s['x'] = 1",
    "distinct": "select count(distinct a) as n from @ where a is not null",
    "where": "select count(*) as n from @ where a = {1}",
    "in3": "select count(*) as n from @ where a in ({1}, {2}, {3})",
    "self": "select count(*) as n from @ x join @ y on x.a = y.a and x.b = y.b",
    "key": "select count(*) as n from @ x join (select {1} as k union all select {2}) y on x.a = y.k",
}
FIRST = "select severity_number as a, severity_number + 1 as b from logs"
COLUMNS = {"varies": FIRST, "one": "select trace_flags as a, timestamp_ns as b from logs", "time": "select severity_number as a, timestamp_ns as b from logs"}
COLUMNS |= {"text": "select log_attributes['c'] as a, timestamp_ns as b from logs"}  # five values and an empty one
VALUES = {"text": ("'404'", "'500'", "'x'")}  # what a last select asks for, where it is no number
COLUMNS |= {k + "+c": v.replace(" from ", ", service_name as c from ") for k, v in COLUMNS.items()}

# What people do to one column of text, once a `with`.
CASES = ["case when a = '404' then 'x' else a end", "case when a = '404' then 'x' when a = '500' then 'y' else a end", "case when a = '404' then 'x' when a = '500' then 'y' when a = '-1' then 'z' else a end", "case when a in ('404', '500', '-1') then 'x' else a end", "coalesce(nullif(a, 'x'), 'none')"]

# One step whose size grows as three to the number of steps, in the words of whoever writes it. A bound that counts the parts of a question counts these differently.
SPELLINGS = [
    "select case when a > 1 then a + 1 else a end as a, b from @", "select case when a > 1 then 1 + a else a end as a, b from @", "select case when a <= 1 then a else a + 1 end as a, b from @", "select case when 1 < a then a + 1 else a end as a, b from @",
    "select case when not a > 1 then a else a + 1 end as a, b from @", "select case when a > 1 then a + 1 when a <= 1 then a end as a, b from @", "select case a > 1 when true then a + 1 else a end as a, b from @", "select b, case when a > 1 then a + 1 else a end as a from @",
    "select a, b from (select case when a > 1 then a + 1 else a end as a, b from @) q", "select case when a > 1 then a + 1 else a end as a, b from @ where b is not null", "select coalesce(case when a > 1 then a + 1 end, a) as a, b from @", "select greatest(a, case when a > 1 then a + 1 end) as a, b from @",
    "select case when a > 1 then a - -1 else a end as a, b from @", "select a + case when a > 1 then 1 else 0 end as a, b from @", "select a + cast(a > 1 as int) as a, b from @", "select case when a > 1 then a else a end as a, b from @", "select case when a > b then a else a end as a, b from @",
    "select case when a > 1 then b else a end as a, b from @", "select case when a is null then a else a end as a, b from @", "select case when a > 1 then -a else a end as a, b from @", "select case when a > 1 then a + 1 else a end as a, b, c from @", "select case when a > 1 then a + 1 else a end as a, b, a as c from @",
]


def question(step, column, last, n):
    values = VALUES.get(column.split("+")[0], ("1", "9", "17"))
    end = LASTS[last].replace("{1}", values[0]).replace("{2}", values[1]).replace("{3}", values[2])
    sql = ways.question({"steps": [step], "last": end, "shut": "a = 1", "plain": False}, n)
    if FIRST not in sql:
        raise ValueError(f"no such first step in {sql}")
    return sql.replace(FIRST, COLUMNS[column])


def together(reader, sql, askers, seconds):
    """So many ask at one instant: each one's status and seconds, the processor time of all, and the most the reader held."""
    got, held, over = [], [0], threading.Event()

    def ask():
        a = reader.beside().ask(sql, seconds=seconds)
        got.append((a.status, round(a.seconds, 1), "" if a.status in (200, "ENDED") else a.body[:160].decode(errors="replace")))

    def watch():
        while not over.is_set():
            held[0] = max(held[0], int(reader.program._read("memory.current") or 0))
            time.sleep(0.02)

    before = reader.program.cpu()
    crew, w = [threading.Thread(target=ask, daemon=True) for _ in range(askers)], threading.Thread(target=watch, daemon=True)  # none keeps a driver alive that is told to end
    w.start()
    for t in crew:
        t.start()
    for t in crew:
        t.join()
    after = reader.program.cpu() if reader.program.alive() else None
    over.set()
    w.join()
    return sorted(got, key=str), after and round(after - before, 1), round(held[0] / base.GIB, 2), not reader.program.alive()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--table", required=True)
    p.add_argument("--cells", default="varies:max,varies:order,one:max2,one:order2,varies:flag,varies:max2,varies:order2,one:max,one:order,one:flag,varies:field,varies:distinct,one:field,one:distinct,varies:min,one:min")
    p.add_argument("--forms", default="doubling", choices=["doubling", "others", "spellings", "cases"])
    p.add_argument("--also", action="append", default=[], help="one more step's form")
    p.add_argument("--only", help="forms with this in them")
    p.add_argument("--most", type=int, default=64, help="the largest size tried")
    p.add_argument("--large", type=float, default=2.5, help="GiB from which on a cell is named at the end")
    p.add_argument("--seconds", type=float, default=60)
    p.add_argument("--askers", type=lambda s: [int(x) for x in s.split(",")], default=[1], help="1,4: the size that passes is asked by one, and of another reader by four at once")
    p.add_argument("--limit", default="8G")
    p.add_argument("--flags", default="", help="more for the reader, with blanks between")
    p.add_argument("--port", type=int, default=28900)
    p.add_argument("--minutes", type=float, default=1e9)
    p.add_argument("--seed", type=int, help="the cells in an order of this number's own, so that runs cut short by --minutes each see others")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    end, found = time.time() + args.minutes * 60, base.Found(args.out, "ends")
    forms = args.also + (SPELLINGS if args.forms == "spellings" else CASES if args.forms == "cases" else ways.SEVERAL + ways.TEXTS if args.forms == "doubling" else ways.ONCE)

    def fresh():
        return base.Reader(args.programs, f"ends{args.port}", args.port, {"logs": args.table}, limit=args.limit, flags=args.flags.split())

    named, count = [], 0
    with open(f"{args.out}/ends.jsonl", "a") as f:
        todo = [(cell, form) for cell in args.cells.split(",") for form in forms if not args.only or args.only in form]
        if args.seed is not None:
            random.Random(args.seed).shuffle(todo)
        for cell, form in todo:
            if time.time() > end:
                break
            column, last = cell.split(":")
            step, reader, passes, refused, said = form if "@" in form else f"select {form} as a, b from @", fresh(), 0, args.most + 1, ""
            while refused - passes > 1:
                n = args.most if refused > args.most and not passes else (passes + refused) // 2
                a = reader.ask(question(step, column + "+c" * (", b, c from" in step), last, n), seconds=0.3)
                if a.status == 400:
                    refused, said = n, a.body.decode(errors="replace")
                else:
                    passes = n
                    if a.status != 200:  # what is left of it is not the next one's
                        reader.program.stop()
                        reader.start()
            out = {"cell": cell, "form": form, "passes": passes, "refused": refused if refused <= args.most else None, "said": "" if "too large" in said else said[:160]}
            late = []
            while passes and reader.ask(question(step, column + "+c" * (", b, c from" in step), last, passes), seconds=2).status == 400:  # a refusal that took longer than a moment
                passes, out["passes"], out["refused"] = passes - 1, passes - 1, passes
            reader.stop()
            for askers in args.askers if passes else ():
                got = []
                while not got or passes and all(x[0] == 400 for x in got):  # some are refused only after seconds of planning: one step less then
                    if got:
                        reader.stop()
                        late.append([passes, max(x[1] for x in got)])
                        passes, out["passes"], out["refused"] = passes - 1, passes - 1, passes
                    reader = fresh()
                    got, cpu, gib, ended = together(reader, question(step, column + "+c" * (", b, c from" in step), last, passes), askers, args.seconds)
                if late:
                    out["refused late: steps, seconds"], out["said"] = late, ""
                out[f"{askers} at once"] = {"told": [x[0] for x in got], "seconds": got[-1][1] if len(got) == 1 else [x[1] for x in got], "cpu": cpu, "gib": gib, **({"ENDED": True} if ended else {})}
                out["said"] = out["said"] or next((x[2] for x in got if x[2]), "")
                if ended or gib > args.large or any(x[0] != 200 for x in got):
                    named.append({"askers": askers, "cell": cell, "form": form, "passes": passes, **out[f"{askers} at once"]})
                    kind = "the reader ended" if ended else f"held over {args.large} GiB" if gib > args.large else "told " + ", ".join(sorted({str(x[0]) for x in got}))
                    found.add(f"{kind}: {form}", passes, named[-1], question(step, column + "+c" * (", b, c from" in step), last, passes))
                reader.stop()
            count += 1
            f.write(json.dumps(out) + "\n")
            f.flush()
            print(json.dumps(out), flush=True)
    found.write()
    print(json.dumps({"cells": count, "ended": sum("ENDED" in x for x in named), "named": named}), flush=True)
    found.end(count)


if __name__ == "__main__":
    main()
