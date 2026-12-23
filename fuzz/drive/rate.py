"""How fast a server of one worker takes rows and has them in files, and in how many files, one build beside another.

    python3 rate.py OUT PROGRAMS [PROGRAMS ...] [--limit 3G] [--workers 1] [--requests 160] [--senders 4] [--times 2] [--letters 940]

The requests are made before the server is started, each once, so that the sender is not what is measured: texts of words, and
texts of letters drawn at random with no blank in them. The builds take turns. Told are the rows a second until the last is
acknowledged and until the last is in a file, the files then, the server's processor time a million rows, and its own memory.
"""
import argparse
import json
import os
import queue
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
    for z in bodies * args.over:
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
    there = server.committed(rows, 300)
    stored, spent = time.time() - began, (server.program.cpu() or 0) - cpu
    f = tablefiles.looked_at(f"{run}/t/logs")
    out = {"rows": rows, "rows a second taken": round(rows / acknowledged), "in files": round(rows / stored) if there is not None else "ended", "files": f["files"], "metadata says": f["rows"], "told to send again": len(waits), "processor s a million": round(spent / rows * 1e6, 1) if rows else None, "own MiB": held.anon, "alive": server.program.alive()}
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
    p.add_argument("--over", type=int, default=1, help="how often each request is sent: a run is to be long beside the time between commits")
    p.add_argument("--letters", type=int, default=940)
    p.add_argument("--flags", default="", help="more for the server, with + between")
    p.add_argument("--port", type=int, default=32700)
    p.add_argument("--label", default="rate")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    for words in (True, False):
        with ProcessPoolExecutor(8) as pool:
            bodies = list(pool.map(make, [words] * args.requests, [args.letters] * args.requests, range(args.requests)))
        for turn in range(args.times):
            for programs in args.programs[:: 1 if turn % 2 == 0 else -1]:
                print(json.dumps({"build": os.path.basename(programs), "texts": "words" if words else "letters", "turn": turn, **one(args, programs, bodies, args.port)}), flush=True)


if __name__ == "__main__":
    main()
