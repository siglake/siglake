"""Ask one question many times at the same instant of a reader started a moment ago.

    python3 burst.py PROGRAMS OUT [--minutes 20] [--limit 8G] [--askers 8,16,32,64] [--files 300] [--rows 20000]
    python3 burst.py PROGRAMS OUT --bytes 65536 --files 32 --rows 125 --different 2000    # long values, each in several files

The table is of many small files that were never merged, each with values no other has: every scan is of many streams, and
what each of them takes before any has read a row is taken for all the askers at once. The values are a permutation of
0..files*rows, so that every answer is known. A question that one asker gets an answer to and N do not is a fault where the
reader ended, where the answer is another, where the error is not one of its bounds, and where nobody at all got an answer.
"""
import argparse
import http.client
import json
import os
import random
import threading
import time

import base
import requests_grown as r

V = "log_attributes['v']"


def value(i, long=0):
    """Ordered as its number is, and `long` bytes that no other value has."""
    return f"v{i:07d}" + (random.Random(i).randbytes((long - 7) // 2).hex() if long > 8 else "")


def make(programs, name, port, files, rows, long=0, different=0):
    run = base.make(name)
    server = base.Server(programs, f"{name}-s", port, run, limit="8G", flags=["--commit-interval-secs", "0.02", "--max-batch-age-secs", "0.05", "--max-segment-age-secs", "0.01", "--merge=false", "--max-body-mb", "200"])
    if not server.start():
        raise SystemExit("the server did not start: " + server.program.said())
    all_ = [i % (different or files * rows) for i in range(files * rows)]
    texts = {}
    random.Random(5).shuffle(all_)
    for k in range(files):
        mine = all_[k * rows:(k + 1) * rows]
        body = r.request("logs", {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": b"s"}}]}}}, lambda i: r.row("logs", None, {"time_unix_nano": r.BASE_NS + mine[i] * 1000, "attributes": [{"key": b"v", "value": {"string_value": texts.setdefault(mine[i], value(mine[i], long).encode())}}, {"key": b"few", "value": {"string_value": b"f%d" % (mine[i] % 10)}}]}), rows)
        status, said = server.send(body)
        if status != 200 or server.committed((k + 1) * rows, 60) != (k + 1) * rows:
            raise SystemExit(f"request {k} of the table got {status} {said}, or its rows were not stored")
    server.program.signal(15)
    server.program.process.wait(60)
    return server.table


def questions(total):
    """(name, the question, its rows): each kind of keeping the first of an order, at limits and offsets small and large."""
    out = []
    for limit, offset in ((10, 0), (10_000, 0), (10_000, 100_000), (100, 1_000_000), (1000, 10 ** 12), (10 ** 12, total - 5)):
        tail = f" limit {limit}" + (f" offset {offset}" if offset else "")
        up = range(min(offset, total), min(offset + limit, total))
        down = [total - 1 - i for i in up]
        size = f"limit {limit} offset {offset}"
        out += [
            (f"distinct, {size}", f"select distinct {V} as v from logs order by v{tail}", [(value(i),) for i in up]),
            (f"distinct downwards, {size}", f"select distinct {V} as v from logs order by v desc{tail}", [(value(i),) for i in down]),
            (f"groups by their key, {size}", f"select {V} as v, count(*) as n from logs group by 1 order by v{tail}", [(value(i), 1) for i in up]),
            (f"groups by their latest, {size}", f"select {V} as v, max(timestamp_ns) as n from logs group by 1 order by n desc{tail}", [(value(i), r.BASE_NS + i * 1000) for i in down]),
            (f"groups by their count, {size}", f"select {V} as v, count(*) as n from logs group by 1 order by n desc, v{tail}", [(value(i), 1) for i in up]),
            (f"rows, {size}", f"select {V} as v from logs order by v{tail}", [(value(i),) for i in up]),
            (f"rows by time, {size}", f"select {V} as v from logs order by timestamp_ns desc{tail}", [(value(i),) for i in down]),
        ]
    out += [
        ("distinct, no limit but a filter", f"select distinct {V} as v from logs where {V} < 'v0000100' order by v", [(value(i),) for i in range(100)]),
        ("few groups", "select log_attributes['few'] as v, count(*) as n from logs group by 1 order by v", [(f"f{i}", total // 10) for i in range(10)]),
        ("distinct counted", f"select count(distinct {V}) as n from logs", [(total,)]),
        ("one line", f"select max({V}) as v, count(*) as n from logs", [(value(total - 1), total)]),
    ]
    return out


def long_questions(different, times, long):
    """The best groups by keys of many bytes. The keys are given back where few are asked for, and else how each begins."""
    out = []
    for limit, offset in ((10, 0), (1000, 0), (1000, 1000), (3000, 0), (100, 1_000_000), (10 ** 12, different - 5)):
        tail = f" limit {limit}" + (f" offset {offset}" if offset else "")
        up = range(min(offset, different), min(offset + limit, different))
        down = [different - 1 - i for i in up]
        size, whole = f"limit {limit} offset {offset}", limit == 10
        show = (lambda i: value(i, long)) if whole else value
        said = "v" if whole else "substr(v, 1, 8)"
        out += [
            (f"distinct long, {size}", f"select {said} as v from (select distinct {V} as v from logs order by v{tail}) z order by 1", [(show(i),) for i in up]),
            (f"distinct long downwards, {size}", f"select {said} as v from (select distinct {V} as v from logs order by v desc{tail}) z order by 1 desc", [(show(i),) for i in down]),
            (f"long groups by their key, {size}", f"select {said} as v, n from (select {V} as v, count(*) as n from logs group by 1 order by v{tail}) z order by 1", [(show(i), times) for i in up]),
            (f"long groups by their latest, {size}", f"select {said} as v, n from (select {V} as v, max(timestamp_ns) as n from logs group by 1 order by n desc{tail}) z order by n desc", [(show(i), r.BASE_NS + i * 1000) for i in down]),
        ]
    return out


def burst(args, table, sql, askers, name, port):
    """What `askers` asking at one instant got, and what the reader held."""
    reader = base.Reader(args.programs, name, port, {"logs": table}, limit=args.limit)
    links = [http.client.HTTPConnection("127.0.0.1", port, timeout=args.seconds + 20) for _ in range(askers)]
    for link in links:
        link.connect()
    gate, got = threading.Barrier(askers), [None] * askers
    body = json.dumps({"query": sql, "timeout_ms": args.seconds * 1000})

    def ask(i):
        gate.wait()
        try:
            links[i].request("POST", "/api/v1/sql", body, {"content-type": "application/json"})
            reply = links[i].getresponse()
            got[i] = (reply.status, reply.read())
        except (OSError, http.client.HTTPException) as e:
            got[i] = ("CUT", repr(e).encode())
        base.REPLIES.add("question", *got[i])
    at = time.time()
    people = [threading.Thread(target=ask, args=(i,)) for i in range(askers)]
    for t in people:
        t.start()
    for t in people:
        t.join()
    took = time.time() - at
    time.sleep(0.05)
    seen = {"seconds": round(took, 2)}
    if not reader.program.alive():
        seen["ended"] = reader.program.how()
    else:
        seen["gib"] = round((reader.program.peak() or 0) / base.GIB, 2)
        seen["busy"] = round(reader.busy(0.3, 0.7) or 0, 2)
        after = reader.ask("select count(*) as n from logs", seconds=10)
        seen["asked after"] = after.status
        if after.status == "ENDED":
            seen["ended"] = reader.program.how()
    reader.stop()
    for link in links:
        link.close()
    return got, seen


def judge(got, seen, true, alone):
    """The faults of one burst. `alone`: whether one asker by itself was answered, or nothing where this is that one."""
    faults, statuses = [], {}
    for status, body in got:
        statuses[str(status)] = statuses.get(str(status), 0) + 1
        if status == 200:
            said = json.loads(body)
            have = [tuple(row.get(c) for c in said["columns"]) for row in said["rows"]]
            want = true[:len(have)] if said["truncated"] else true
            if have != want:
                faults.append("an answer that is not so")
        elif isinstance(status, int) and status not in (503, 504, 507):
            faults.append(f"status {status}")
    seen["statuses"] = statuses
    seen["said"] = next((body[:400].decode(errors="replace") for status, body in got if status not in (200, "CUT")), "")
    if "ended" in seen:
        faults.append(f"reader ended {seen['ended']}")
    elif "CUT" in statuses:
        faults.append("a link cut with the reader there")
    elif "200" not in statuses:
        # What is refused to all who ask at once may be more than there is room for, where each alone has room.
        faults += ["nobody got an answer"] if alone else [f"one asker alone is told {got[0][0]}"] if alone is None else []
    if seen.get("busy", 0) > 0.2:
        faults.append("busy after")
    if seen.get("asked after") not in (200, None, "ENDED"):
        faults.append("a plain question after it got no answer")
    return sorted(set(faults))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=20)
    p.add_argument("--limit", default="8G")
    p.add_argument("--askers", default="16,64,8,32")
    p.add_argument("--files", type=int, default=300)
    p.add_argument("--rows", type=int, default=20000)
    p.add_argument("--bytes", type=int, default=0, help="the length of a value")
    p.add_argument("--different", type=int, default=0, help="how many different values there are; all, if not said")
    p.add_argument("--mark", type=float, default=0.9375, help="the share of the limit past which a question is given up")
    p.add_argument("--seconds", type=int, default=30)
    p.add_argument("--port", type=int, default=27000)
    p.add_argument("--label", default="burst")
    p.add_argument("--made", action="store_true", help="the table of a run before this one is asked again")
    p.add_argument("--writer", help="the programs that make the table, if not those asked")
    p.add_argument("--only", help="a part of the names of what is asked")
    p.add_argument("--allowed")
    args = p.parse_args()
    r.load()
    os.makedirs(args.out, exist_ok=True)
    name = f"burst-{args.files}-{args.rows}" + (f"-{args.bytes}" if args.bytes else "")
    different = args.different or args.files * args.rows
    table = f"file://{base.place(name)}/t/logs" if args.made else make(args.writer or args.programs, name, args.port + 1, args.files, args.rows, args.bytes, different)
    found = base.Found(args.out, "burst", base.allowed(args.allowed) if args.allowed else None)
    end, asked, passed = time.time() + args.minutes * 60, 0, 0
    asks = long_questions(different, args.files * args.rows // different, args.bytes) if args.bytes else questions(args.files * args.rows)
    todo, past, most = [q for q in asks if not args.only or args.only in q[0]], 0, 0
    mark = args.mark * int(args.limit[:-1])
    alone = {}
    for askers in [1] + [int(n) for n in args.askers.split(",")]:
        for what, sql, true in todo:
            if time.time() > end:
                passed += 1
                continue
            got, seen = burst(args, table, sql, askers, f"{args.label}-r", args.port)
            asked += 1
            if askers == 1:
                alone[what] = got[0][0] == 200
            faults = judge(got, seen, true, alone.get(what, True) if askers > 1 else None)
            past, most = past + (seen.get("gib", 0) > mark), max(most, seen.get("gib", 0))
            print(json.dumps({"what": what, "askers": askers, "faults": faults, **seen}), flush=True)
            for fault in faults:
                found.add(f"{what.split(',')[0]}: {fault}", askers * 10_000 + len(sql), {"what": what, "askers": askers, **seen}, sql)
    found.write()
    print(json.dumps({"bursts": asked, "passed over for time": passed, "past the mark and still there": past, "most resident where it was still there": most, "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}, indent=1))
    found.end(asked)


if __name__ == "__main__":
    main()
