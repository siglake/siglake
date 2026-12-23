"""Ask plain questions that need much memory for what they ask, of one build and then of others.

    python3 honest.py BASE OTHER[,OTHER…] OUT [--limit 8G] [--from 3.5] [--asks 3]

Nothing here is doubled, nested or said with a large number: distinct long texts counted, groups with a text each, a whole
sort, a join, a funnel. Each is asked of BASE over a growing share of a table of wide rows, alone and of a reader started
for it, until it is refused. Where BASE answers with more than `--from` GiB resident, all builds are asked `--asks` times.
A fault is a question that BASE answers each time and another build does not, or answers otherwise.
"""
import argparse
import hashlib
import json
import os
import random

import base
import requests_grown as r

ROWS, EACH, USERS = 3_000_000, 10_000, 1_000_000
U, S = "log_attributes['user']", "log_attributes['step']"
SHARES = (0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1)
QUESTIONS = {
    "distinct texts counted": "select count(distinct body) as n from logs where {w}",
    "distinct users counted": f"select count(distinct {U}) as n from logs where {{w}}",
    "a text each user": f"select {U} as u, max(body) as b from logs where {{w}} group by 1 order by b desc limit 10",
    "texts of each user put together": f"select {U} as u, length(string_agg(body, ',')) as n from logs where {{w}} group by 1 order by n desc, u limit 10",
    "texts of each user put together, and the first and last": f"select {U} as u, length(string_agg(body, ',')) as n, max(body) as x, min(body) as y from logs where {{w}} group by 1 order by n desc, u limit 10",
    "texts of each user listed": f"select {U} as u, cardinality(array_agg(body)) as n, max(body) as x from logs where {{w}} group by 1 order by n desc, u limit 10",
    "times of each user listed": f"select {U} as u, cardinality(array_agg(timestamp_ns)) as n, count(*) as c from logs where {{w}} group by 1 order by n desc, u limit 10",
    "groups by text": "select body, count(*) as n from logs where {w} group by 1 order by n desc, body limit 10",
    "a whole sort": "select n, b from (select row_number() over (order by body) as n, body as b from logs where {w}) a where n = 1000",
    "the last of each user": f"select max(b) as b, count(*) as n from (select body as b, row_number() over (partition by {U} order by timestamp_ns desc) as p from logs where {{w}}) a where p = 1",
    "a join by user": f"select count(*) as n, max(a.b) as x, max(c.b) as y from (select {U} as u, body as b from logs where {{w}} and {S} = '0') a join (select {U} as u, body as b from logs where {{w}} and {S} = '1') c on a.u = c.u",
    "a funnel": f"select count(*) as a, count(s2) as b, count(s3) as c from (select {U} as u, min(case when {S} = '0' then timestamp_ns end) as s1, min(case when {S} = '1' then timestamp_ns end) as s2, min(case when {S} = '2' then timestamp_ns end) as s3 from logs where {{w}} group by 1) z where s1 is not null",
}


def make(programs, name, port):
    run = base.make(name)
    server = base.Server(programs, f"{name}-s", port, run, limit="12G", workers=4, flags=["--commit-interval-secs", "0.5", "--max-body-mb", "50"])
    if not server.start():
        raise SystemExit("the server did not start: " + server.program.said())
    rng = random.Random(11)
    for k in range(ROWS // EACH):
        first = k * EACH
        body = r.request("logs", {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": b"s"}}]}}}, lambda i: r.row("logs", first + i, {"body": {"string_value": b"%0500x" % rng.getrandbits(2000)}, "attributes": [{"key": b"user", "value": {"string_value": b"user-%012d" % rng.randrange(USERS)}}, {"key": b"step", "value": {"string_value": b"%d" % rng.randrange(3)}}]}), EACH)
        status, said = server.send(body)
        if status != 200:
            raise SystemExit(f"request {k} of the table got {status} {said}")
    if server.committed(ROWS, 300) != ROWS:
        raise SystemExit("the table's rows were not stored")
    server.program.signal(15)
    server.program.process.wait(300)
    return server.table


def once(args, programs, table, sql):
    reader = base.Reader(programs, "honest-r", args.port, {"logs": table}, limit=args.limit, flags=args.flags.split() if args.flags else [])
    a = reader.ask(sql, seconds=60, whole=True)
    reader.stop()
    rows = json.dumps(json.loads(a.body)["rows"], sort_keys=True) if a.status == 200 else ""
    return {"status": a.status, "gib": a.peak and round(a.peak / base.GIB, 2), "seconds": round(a.seconds, 1), "rows": rows and hashlib.md5(rows.encode()).hexdigest()[:8], "said": "" if a.status == 200 else a.body[:420].decode(errors="replace")}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("base")
    p.add_argument("others")
    p.add_argument("out")
    p.add_argument("--limit", default="8G")
    p.add_argument("--from", dest="least", type=float, default=3.5)
    p.add_argument("--asks", type=int, default=3)
    p.add_argument("--port", type=int, default=28000)
    p.add_argument("--made", action="store_true")
    p.add_argument("--writer")
    p.add_argument("--flags", help="flags for every build's reader")
    p.add_argument("--only")
    args = p.parse_args()
    r.load()
    os.makedirs(args.out, exist_ok=True)
    table = f"file://{base.place('honest')}/t/logs" if args.made else make(args.writer or args.base, "honest", args.port + 1)
    found = base.Found(args.out, "honest")
    builds, asked = [args.base] + args.others.split(","), 0
    for what, text in QUESTIONS.items():
        if args.only and args.only not in what:
            continue
        refused = 0
        for share in SHARES:
            sql = text.replace("{w}", f"timestamp_ns < {r.BASE_NS + int(ROWS * share) * 1000}")
            first = once(args, args.base, table, sql)
            asked += 1
            print(json.dumps({"what": what, "share": share, "build": os.path.basename(args.base), "looking": True, **first}), flush=True)
            if first["status"] != 200:
                refused += 1
                if refused == 2:
                    break
                continue
            if first["gib"] < args.least:
                continue
            got = {b: [once(args, b, table, sql) for _ in range(args.asks)] for b in builds}
            for b in builds:
                asked += args.asks
                print(json.dumps({"what": what, "share": share, "build": os.path.basename(b), "answers": [[a["status"], a["gib"], a["seconds"]] for a in got[b]], "rows": sorted({a["rows"] for a in got[b]}), "said": next((a["said"] for a in got[b] if a["said"]), "")}), flush=True)
            if all(a["status"] == 200 for a in got[args.base]):
                for b in builds[1:]:
                    for a in got[b]:
                        fault = f"{a['status']} where it is answered" if a["status"] != 200 else "another answer" if a["rows"] != first["rows"] else None
                        if fault:
                            found.add(f"{os.path.basename(b)} {what}: {fault}", int(share * 100), {"share": share, **a}, sql)
    found.write()
    print(json.dumps({"asked": asked, "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}, indent=1))
    if not asked:
        raise SystemExit("nothing was asked")


if __name__ == "__main__":
    main()
