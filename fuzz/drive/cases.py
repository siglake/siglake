"""Questions and requests that once were findings, one for each fault, each held to what it is to be told: seconds for all of them.

    python3 cases.py PROGRAMS OUT [--minutes 0] [--only WORDS]

`fuzz/cases/questions/NAME.sql` begins with a line `-- told 200: why it is here`, with every status that is right, and is asked of one reader
over a small table: to be told one of those within `within` seconds and with no more than `gib` held, 5 and 1 unless the line says others
(`-- told 400 507, within 2, gib 0.5: ...`); and, where it says so, to be given those rows (`-- told 200, is [{"n": 1}]: ...`).
`fuzz/cases/questions/grown.json` has those that are one form repeated, by its name in `bounds.py` and how often: `{"a sum": [704, "told 200:
..."]}`. `fuzz/cases/requests/NAME.json` has a request as `requests_grown.Case` makes it, or the bytes of one, and is sent to a server of its
own: every row acknowledged has to be there once, and read. With `--minutes` they are gone through again and again, each time in another
order. The cases of single functions are `fuzz/tests/cases.rs`'s.
"""
import argparse
import gzip
import json
import os
import queue
import random
import re
import threading
import time

import base
import bounds
import requests_grown as r

HERE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "cases")


def questions(only):
    out, texts = [], []
    for name in sorted(os.listdir(f"{HERE}/questions")):
        with open(f"{HERE}/questions/{name}") as f:
            if name == "grown.json":
                texts += [(name, "-- " + told, bounds.FAMILIES[name](n)) for name, (n, told) in json.load(f).items()]
            else:
                first, _, sql = f.read().partition("\n")
                texts.append((name, first, sql))
    for name, first, sql in texts:
        said = re.fullmatch(r"-- told ([\d ]+)(?:, within ([\d.]+))?(?:, gib ([\d.]+))?(?:, is (\[.*\]))?: (.+)", first)
        if not said or not sql.strip():
            raise SystemExit(f"{name} does not say what it is to be told")
        if not only or only in name:
            out.append((name, sql.strip(), {int(s) for s in said.group(1).split()}, float(said.group(2) or 5), float(said.group(3) or 1), said.group(4)))
    return out


def requests(only):
    out = []
    for name in sorted(os.listdir(f"{HERE}/requests")):
        with open(f"{HERE}/requests/{name}") as f:
            case = json.load(f)
        if not case.get("why"):
            raise SystemExit(f"{name} does not say why it is here")
        if not only or only in name:
            out.append((name, case))
    return out


def asked(reader, found, name, sql, right, within, gib, rows):
    a = reader.ask(sql, seconds=within + 5, whole=True)
    faults = []
    if a.status not in right:
        faults.append(f"told {a.status}")
    elif rows and json.loads(a.body)["rows"] != json.loads(rows):
        faults.append("another answer")
    if a.seconds > within:
        faults.append(f"took over {within} s")
    if (a.peak or 0) > gib * base.GIB:
        faults.append(f"held over {gib} GiB")
    if a.status in ("ENDED", "CUT", "TIMEOUT") or (a.peak or 0) > base.GIB // 2:  # what it held at the most is of its whole life
        reader.again()
    for fault in faults:
        found.add(f"{name}: {fault}", len(sql), {"seconds": round(a.seconds, 2), "gib": a.peak and round(a.peak / base.GIB, 2), "said": a.body[:300].decode(errors="replace") if a.status != 200 else ""}, sql)


def bytes_sent(args, name, port, case):
    """A request said as its bytes, or as those of the parts it is made of: a status, and rows that are there once."""
    run, faults = base.make(name), []
    server = base.Server(args.programs, f"{name}-s", port, run, limit=case.get("limit", "3G"), flags=["--commit-interval-secs", "0.1", "--max-batch-age-secs", "0.2", "--max-segment-age-secs", "0.05"])
    if not server.start():
        raise RuntimeError("the server did not start: " + server.program.said())
    rows = [r.request("logs", {}, lambda i: r.row("logs", i), n) for n in case["members"]]
    body = b"".join(gzip.compress(x) for x in rows)
    status, _ = server.send(body, {"content-encoding": "gzip"})
    want = sum(case["members"]) if status == 200 else 0
    if status != 200:
        faults.append(f"told {status}")
    elif server.committed(want, 20) != want:
        faults.append("rows acknowledged and not committed")
    server.stop()
    base.remove(name)
    return faults, {"status": status}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=0, help="go through them again until so many are over")
    p.add_argument("--only", help="names with this in them")
    p.add_argument("--lanes", type=int, default=6)
    p.add_argument("--port", type=int, default=30300)
    p.add_argument("--label", default="cases")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    os.makedirs(base.ROOT, exist_ok=True)
    r.load()
    began, found, lock, wrong = time.time(), base.Found(args.out, "cases"), threading.Lock(), []
    ask, send = questions(args.only), requests(args.only)
    if not ask and not send:
        raise SystemExit("there is no such case")
    reader = base.Reader(args.programs, f"{args.label}-reader", args.port, {"logs": r.plain_table(args.programs, f"{args.label}-table", args.port + 90)}, limit="4G") if ask else None

    def lane(i):
        while True:
            try:
                name, case = todo.get_nowait()
            except queue.Empty:
                return
            try:
                if "members" in case:
                    faults, seen = bytes_sent(args, f"{args.label}-{i}", args.port + 1 + 2 * i, case)
                else:
                    faults, seen = r.attempt(args.programs, f"{args.label}-{i}", args.port + 1 + 2 * i, r.Case(**case["request"]), case.get("limit", "3G"))
                if set(seen["status"] if isinstance(seen["status"], list) else [seen["status"]]) - set(case.get("told", [200])):
                    faults = faults + [f"told {seen['status']}"]
                for fault in faults:
                    with lock:
                        found.add(f"{name}: {fault}", 0, seen, json.dumps(case))
            except Exception as e:  # said at the end: a case that could not be sent is no pass
                wrong.append(f"{name}: {type(e).__name__}: {e}")

    times, rng = 0, random.Random(1)
    while not times or time.time() - began < args.minutes * 60:
        todo = queue.Queue()
        for one in send:
            todo.put(one)
        crew = [threading.Thread(target=lane, args=(i,)) for i in range(args.lanes)]
        for c in crew:
            c.start()
        for c in crew:
            c.join()
        for one in ask:
            asked(reader, found, *one)
        times += 1
        rng.shuffle(ask)
        rng.shuffle(send)
    if reader:
        reader.stop()
    print(json.dumps({"questions": len(ask), "requests": len(send), "gone through": times, "seconds": round(time.time() - began, 1), "not sent": wrong[:5]}), flush=True)
    rows = found.write()
    if wrong:
        raise SystemExit(2)
    raise SystemExit(1 if any(not x["allowed"] for x in rows) else 0)


if __name__ == "__main__":
    main()
