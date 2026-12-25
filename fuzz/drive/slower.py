"""Honest questions of answers.py, each asked of several builds in turn, over and over: is one of the builds slower, or does it refuse what another answers?

    python3 slower.py PROGRAMS,PROGRAMS OUT --made answers --questions 150

A question's figure is the least of its times: what runs beside it on the machine only adds. The first build is what the others are set beside. A question that is over `--by` times
the first's and over `--least` seconds more is asked again as often as all the others, and named if it still is.
"""
import argparse
import json
import os
import random
import statistics

import answers
import base


def least(readers, sql, times, rng):
    """For each build the least time and the least processor time, and every status it gave."""
    out = {b: [1e9, 1e9, set()] for b in readers}
    for _ in range(times):
        turn = list(readers)
        rng.shuffle(turn)
        for b in turn:
            a = readers[b].ask(sql, seconds=30, whole=True)
            if a.status in ("ENDED", "CUT"):
                readers[b].again()
            out[b] = [min(out[b][0], a.seconds), min(out[b][1], a.cpu or 1e9), out[b][2] | {str(a.status)}]
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--made", required=True, help="the label of a run of answers.py whose tables are asked")
    p.add_argument("--tables", default="scattered,mixed,groups,values")
    p.add_argument("--questions", type=int, default=150, help="for each table")
    p.add_argument("--times", type=int, default=5)
    p.add_argument("--by", type=float, default=1.3)
    p.add_argument("--least", type=float, default=0.02)
    p.add_argument("--best", type=float, default=0.3)
    p.add_argument("--most-limit", type=int, default=1000)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--port", type=int, default=21400)
    p.add_argument("--limit", default="8G")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    builds = {os.path.basename(x.rstrip("/")): x for x in args.programs.split(",")}
    first = next(iter(builds))
    with open(f"{args.out}/slower.jsonl", "w") as f:
        for t in args.tables.split(","):
            rng = random.Random(f"{args.seed}-{t}")
            place = base.place(f"{args.made}-{t}")
            twin = answers.twin_of(f"{place}/twin.db")
            columns = [c for c in answers.COLUMNS if c != "null"]
            rows = [dict(zip(columns + ["null"], row)) for row in twin.execute("select " + ", ".join(answers.COLUMNS[c][1] for c in columns) + ", null from logs order by n limit 400").fetchall()]
            readers = {b: base.Reader(x, f"slower-{t}-{b}", args.port + i, {"logs": f"file://{place}/t/logs"}, limit=args.limit) for i, (b, x) in enumerate(builds.items())}
            all_, named = [], []
            for _ in range(args.questions):
                q = answers.Made(rng, rows, args.most_limit, args.best, False, 0)
                got = least(readers, q.ours, args.times, rng)
                if any(got[b][0] > args.by * got[first][0] and got[b][0] - got[first][0] > args.least for b in builds):
                    more = least(readers, q.ours, 4 * args.times, rng)
                    got = {b: [min(got[b][0], more[b][0]), min(got[b][1], more[b][1]), got[b][2] | more[b][2]] for b in builds}
                all_.append(got)
                worse = [b for b in builds if got[b][0] > args.by * got[first][0] and got[b][0] - got[first][0] > args.least or got[b][2] != got[first][2]]
                f.write(json.dumps({"table": t, "kind": q.kind, "slower or another status": worse, "got": {b: [round(s, 4), round(c, 4), sorted(w)] for b, (s, c, w) in got.items()}, "sql": q.ours}) + "\n")
                f.flush()
                if worse:
                    named.append({"kind": q.kind, "got": {b: [round(s, 3), sorted(w)] for b, (s, _, w) in got.items()}, "sql": q.ours[:300]})
            for reader in readers.values():
                reader.stop()
            print(json.dumps({"table": t, "questions": len(all_), **{b: {"seconds in all": round(sum(g[b][0] for g in all_), 2), "processor seconds in all": round(sum(g[b][1] for g in all_), 2), "the middle of its ratios to the first's": round(statistics.median(g[b][0] / g[first][0] for g in all_), 3), "the largest": round(max(g[b][0] / g[first][0] for g in all_), 2)} for b in builds}, "slower or another status": named}), flush=True)


if __name__ == "__main__":
    main()
