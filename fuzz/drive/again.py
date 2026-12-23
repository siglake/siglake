"""Ask questions again of several builds, each of a reader just started: a table of what each does.

    python3 again.py <file or directory of a finding, or several> --programs name=directory [name=directory ...] [--limits 4G,8G] [--table url]"""
import argparse
import json
import os
import time

import base
import questions


def main():
    p = argparse.ArgumentParser()
    p.add_argument("inputs", nargs="+")
    p.add_argument("--programs", nargs="+", required=True)
    p.add_argument("--limits", default="4G")
    p.add_argument("--table", required=True)
    p.add_argument("--port", type=int, default=16300)
    p.add_argument("--seconds", type=float, default=8)
    args = p.parse_args()
    run = base.make("again")
    for given in args.inputs:
        with open(f"{given}/input" if os.path.isdir(given) else given) as f:
            sql = f.read().strip()
        print(f"== {os.path.basename(given.rstrip('/'))}, {len(sql.encode())} bytes", flush=True)
        for limit in args.limits.split(","):
            for programs in args.programs:
                name, _, where = programs.partition("=")
                reader = base.Reader(where, "again", args.port, {"logs": args.table}, limit=limit, log=f"{run}/reader.log")
                before = questions.resident(reader.program)
                a = reader.ask(sql, seconds=args.seconds)
                busy = reader.busy(1.0, 1.0) if a.status in (504, "TIMEOUT") else None
                health = None
                if a.status != "ENDED":
                    at = time.time()
                    health = round(time.time() - at, 3) if base.get(args.port, "/readyz", 5) is not None else "no answer"
                print(json.dumps({"build": name, "limit": limit, "status": a.status, "fault": questions.judge(a, before, len(sql), False), "seconds": round(a.seconds, 2), "cpu": a.cpu and round(a.cpu, 2), "gib": a.peak and round(a.peak / base.GIB, 2), "busy after": busy and round(busy, 2), "readyz": health, "said": a.body[:110].decode(errors="replace")}), flush=True)
                reader.stop()


if __name__ == "__main__":
    main()
