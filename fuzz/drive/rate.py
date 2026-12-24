"""How fast a server of one worker takes rows and has them in files, and in how many files, one build beside another.

    python3 rate.py OUT PROGRAMS [PROGRAMS ...] [--limit 3G] [--workers 1] [--requests 160] [--over 8] [--senders 4] [--times 2] [--letters 940]

The requests are made before the server is started, so that the sender is not what is measured: texts of words, and texts of
letters drawn at random with no blank in them. The builds take turns. Told are the rows a second until the last is
acknowledged and until the last is in a file, the files then, the server's processor time a million rows, and its own memory.

No two requests are the same. A server remembers what it took for ten minutes and answers 200 to a request that comes again
without taking its rows again, so requests sent over and over measure how fast repeats are told apart and not how fast rows
are taken. So a run is only a rate where the table has exactly the rows that were acknowledged, all of them in files before
the wait was over: any other is told as a fault, has no rate in it, and makes the driver end with 1.
"""
import argparse
import json
import os
import queue
import re
import threading
import time
from concurrent.futures import ProcessPoolExecutor

import base
import longnames
import requests_grown as r
import tablefiles
import three


def make(words, letters, k):
    r.load()
    return three.request("logs", three.template("logs", letters), letters, words, k)


def one(args, programs, bodies, port):
    name = f"{args.label}-rate"
    run = base.make(name)
    server = base.Server(programs, f"{name}-s", port, run, limit=args.limit, workers=args.workers, flags=[f for f in args.flags.split("+") if f])
    held, todo, waits = longnames.Held(), queue.Queue(), []
    held.server = server
    if not server.start(30):
        raise SystemExit("the server did not start: " + server.program.said())
    for z in bodies:
        todo.put(z)
    taken = []

    def send():
        while server.program.alive():
            try:
                z = todo.get_nowait()
            except queue.Empty:
                return
            for _ in range(2000):
                status, _ = server.send(z, {"content-encoding": "gzip"})
                if status not in (429, 503):
                    break
                waits.append(status)
                time.sleep(0.05)
            taken.append(status)

    began, cpu = time.time(), server.program.cpu()
    crew = [threading.Thread(target=send) for _ in range(args.senders)]
    for c in crew:
        c.start()
    for c in crew:
        c.join()
    rows, acknowledged = three.ROWS * taken.count(200), time.time() - began
    there = server.committed(rows, args.wait)
    stored, spent = time.time() - began, (server.program.cpu() or 0) - cpu
    f, faults = tablefiles.looked_at(f"{run}/t/logs"), [f"status {s}" for s in sorted({str(s) for s in taken if s != 200})]
    if not server.program.alive():
        faults.append("the server ended " + server.program.how())
    elif there < rows:
        faults.append("rows acknowledged that are in no file when the wait is over")
    have = f.get("rows") or 0
    if have != rows and server.program.alive():  # what one that ended had taken and not put in files is in its log
        faults.append(f"the table has {'fewer' if have < rows else 'more'} rows than were acknowledged")
    faults += [re.sub(r"\S*\d\S*", "..", x) for x in f["amiss"]]
    out = {"rows": rows, "in the table": have, "seconds": round(stored, 1), "faults": faults, "files": f.get("files"), "told to send again": len(waits), "own MiB": held.anon}
    if rows and not faults:
        out |= {"rows a second taken": round(rows / acknowledged), "in files": round(rows / stored), "processor s a million": round(spent / rows * 1e6, 1)}
    held.over = True
    server.stop()
    base.remove(name)
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("out")
    p.add_argument("programs", nargs="+")
    p.add_argument("--limit", default="3G")
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--requests", type=int, default=160)
    p.add_argument("--senders", type=int, default=4)
    p.add_argument("--times", type=int, default=2)
    p.add_argument("--over", type=int, default=1, help="so many times as many requests, all different: a run is to be long beside the five seconds between commits")
    p.add_argument("--wait", type=float, default=300, help="seconds the rows have to be in files after the last is acknowledged")
    p.add_argument("--letters", type=int, default=940)
    p.add_argument("--texts", default="words,letters")
    p.add_argument("--flags", default="", help="more for the server, with + between")
    p.add_argument("--port", type=int, default=32700)
    p.add_argument("--label", default="rate")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    found, count = base.Found(args.out, "rate"), args.requests * args.over
    with open("/proc/meminfo") as f:
        free = next(int(line.split()[1]) << 10 for line in f if line.startswith("MemAvailable"))
    if count * three.ROWS * args.letters > free:  # what they are before they are compressed, which is two to four times what is kept
        raise SystemExit(f"{count} requests of {three.ROWS} rows of {args.letters} letters do not fit in the {free >> 30} GiB that are free")
    for texts in args.texts.split(","):
        with ProcessPoolExecutor(8) as pool:
            bodies = list(pool.map(make, [texts == "words"] * count, [args.letters] * count, range(count)))
        if len(set(bodies)) != count:
            raise SystemExit("two of the requests are the same: what is measured would be no rate")
        for turn in range(args.times):
            for programs in args.programs[:: 1 if turn % 2 == 0 else -1]:
                told = one(args, programs, bodies, args.port)
                print(json.dumps({"build": programs, "texts": texts, "turn": turn, **told}), flush=True)
                for x in told["faults"]:
                    found.add(x, count, {"build": programs, "texts": texts, **told}, f"rate.py --requests {args.requests} --over {args.over} --letters {args.letters}, texts of {texts}")
    raise SystemExit(1 if found.write() else 0)


if __name__ == "__main__":
    main()
