"""The same long request in every way a sender may compress it: does the server live, are the rows there once, and how fast is each taken?

    python3 frames.py NAME=PROGRAMS [NAME=PROGRAMS ...] OUT [--mib 60,250] [--senders 4] [--seconds 20] [--limit 3G] [--only WORDS]

A frame of zstd may say how long its content is, or not: a sender that compresses as it goes does not know. It may look far
back, or come as many frames. The rows are the same each time and are counted in the table. Needs the `zstd` program.
"""
import argparse
import itertools
import json
import os
import subprocess
import tempfile
import threading
import time
import types

import base
import requests_grown as r
import tablefiles
import waiting


def by_pipe(raw, *words):
    """Compressed as it comes: the frame's head says no length."""
    return subprocess.run(["zstd", "-q", "-c", *words], input=raw, stdout=subprocess.PIPE, check=True).stdout


def by_file(raw, *words):
    """Compressed from a file: the frame's head says how long it is."""
    with tempfile.NamedTemporaryFile(dir=base.ROOT) as f:
        f.write(raw)
        f.flush()
        return subprocess.run(["zstd", "-q", "-c", *words, f.name], stdout=subprocess.PIPE, check=True).stdout


def cut(raw, size):
    return (raw[i:i + size] for i in range(0, len(raw), size))


# How it is compressed, and whether a server may refuse it.
WAYS = {
    "gzip": (lambda raw: subprocess.run(["gzip", "-1", "-c"], input=raw, stdout=subprocess.PIPE, check=True).stdout, "gzip", False),
    "zstd, says its size": (lambda raw: by_file(raw, "-1"), "zstd", False),
    "zstd, no size": (lambda raw: by_pipe(raw, "-1"), "zstd", False),
    "zstd, no size, no sum": (lambda raw: by_pipe(raw, "-1", "--no-check"), "zstd", False),
    "zstd, no size, looks back 128 MiB": (lambda raw: by_pipe(raw, "-1", "--long=27"), "zstd", True),
    "zstd, no size, looks back 1 GiB": (lambda raw: by_pipe(raw, "-1", "--long=30"), "zstd", True),
    "zstd, a frame for each MiB, no size": (lambda raw: b"".join(by_pipe(x, "-1") for x in cut(raw, 1 << 20)), "zstd", False),
    "zstd, a frame for each half, no size": (lambda raw: b"".join(by_pipe(x, "-1") for x in cut(raw, len(raw) // 2 + 1)), "zstd", False),
}


def attempt(args, name, programs, body, encoding, rows, mib):
    run = waiting.Run(types.SimpleNamespace(programs=programs, limit=args.limit, workers=args.workers, flags=args.flags), name, args.port)
    said, lock, faults = {}, threading.Lock(), []
    at = time.time()
    end = at + args.seconds

    def send():
        while time.time() < end and run.server.program.alive():
            status, _ = run.server.send(body, {"content-encoding": encoding})
            with lock:
                said[status] = said.get(status, 0) + 1
            if status != 200:
                time.sleep(0.2)

    for t in waiting.crew([send] * args.senders):
        t.join()
    took, taken = time.time() - at, said.get(200, 0)
    unsure = sum(n for s, n in said.items() if not isinstance(s, int))  # cut off, so it may have been taken
    cpu, there = run.server.program.cpu(), 0
    if run.server.program.alive():
        there = run.server.committed(taken * rows, most=240) or 0
        time.sleep(2)
    if not run.server.program.alive():
        faults.append("server ended " + run.server.program.how())
    else:
        run.server.stop()
        there = tablefiles.looked_at(f"{run.run}/t/logs").get("rows") or 0
        if not taken * rows <= there <= (taken + unsure) * rows or there % rows:
            faults.append("fewer rows than were acknowledged" if there < taken * rows else "rows that were not sent")
    faults += [f"status {s}" for s in said if s not in (200, 429, 503) and not (args.may_refuse and s in (400, 413, 415))]
    what = {"answers": {str(k): v for k, v in said.items()}, "MB sent, each": round(len(body) / 1e6, 1), "MiB a second": round(taken * mib / took), "processor s a GiB": round(cpu / (taken * mib / 1024), 2) if cpu and taken else None, "own MiB": run.held.anon, "rows": there}
    run.over()
    return faults, what


def main():
    p = argparse.ArgumentParser()
    p.add_argument("builds", nargs="+", help="NAME=PROGRAMS; the last word is where the findings go")
    p.add_argument("--mib", default="60,250")
    p.add_argument("--senders", type=int, default=4)
    p.add_argument("--seconds", type=float, default=20)
    p.add_argument("--limit", default="3G")
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--flags", default="", help="more for the server, with blanks between")
    p.add_argument("--only")
    p.add_argument("--port", type=int, default=32700)
    args = p.parse_args()
    r.load()
    builds, out = [x.split("=", 1) for x in args.builds[:-1]], args.builds[-1]
    os.makedirs(out, exist_ok=True)
    os.makedirs(base.ROOT, exist_ok=True)
    found, count = base.Found(out, "frames"), 0
    for mib, (way, (pack, encoding, args.may_refuse)) in itertools.product([int(x) for x in args.mib.split(",")], WAYS.items()):
        if args.only and args.only not in way:
            continue
        raw, rows, _ = waiting.request(mib, 0, "as it is")
        body = pack(raw)
        for name, programs in builds:
            faults, what = attempt(args, f"frames-{name}", programs, body, encoding, rows, mib)
            count += 1
            print(json.dumps({"build": name, "MiB": mib, "way": way, "faults": faults, **what}), flush=True)
            for x in faults:
                found.add(f"{name}: {x}: {way}", mib, what, f"{mib} MiB, {way}")
    found.write()
    if not count:
        raise SystemExit("nothing was sent")


if __name__ == "__main__":
    main()
