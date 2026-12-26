"""What does a question hold, step by step, with the bound on a question's size taken off? The spellings of one doubling step (ends.SPELLINGS), each grown until it holds more than
`--large` and one step more, or until the reader ends.

    python3 holds.py PROGRAMS --table URL --from 7 --form "select case when a > 1 then a + 1 else a end as a, b from @"

What passes at which setting is a count and goes by the words alone; what it holds goes by the table and the machine, and does not depend on the setting. Alone on the machine.
"""
import argparse
import json

import base
import ends


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("--table", required=True)
    p.add_argument("--form", action="append", required=True, help="STEPS|FORM: the size to begin with, and the step")
    p.add_argument("--cells", default="one:max2,one:order2,time:max2,time:order2")
    p.add_argument("--large", type=float, default=2.5)
    p.add_argument("--again", default="4,7", help="GiB between which a size is asked twice")
    p.add_argument("--flags", default="--max-planning-seconds 0")
    p.add_argument("--seconds", type=float, default=90)
    p.add_argument("--limit", default="8G")
    p.add_argument("--port", type=int, default=28880)
    args = p.parse_args()
    low, high = map(float, args.again.split(","))
    for given in args.form:
        n0, step = given.split("|", 1)
        for cell in args.cells.split(","):
            (column, last), n, over, sizes = cell.split(":"), int(n0), False, {}
            while True:
                sizes[n] = []
                for _ in range(2):
                    reader = base.Reader(args.programs, f"holds{args.port}", args.port, {"logs": args.table}, limit=args.limit, flags=args.flags.split())
                    got, cpu, gib, ended = ends.together(reader, ends.question(step, column + "+c" * (", b, c from" in step), last, n), 1, args.seconds)
                    reader.stop()
                    sizes[n].append(["ENDED" if ended else got[0][0], got[0][1], gib] + ([got[0][2][:80]] if got[0][2] else []))
                    if ended or not low <= gib <= high:
                        break
                if ended or over or got[0][0] != 200:
                    break
                over, n = gib > args.large, n + 1
            print(json.dumps({"form": step[7:].replace(" from @", ""), "cell": cell, "by steps": sizes}), flush=True)


if __name__ == "__main__":
    main()
