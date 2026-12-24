"""A reader that is told to end while questions are in it: does it end, and how soon?

    python3 stopq.py NAME=PROGRAMS [NAME=PROGRAMS ...] OUT --table URL [--askers 0,1,16] [--most 45]

The questions are the two of `beside.py`: one whose plan takes long and is then done, and one whose plan has no end that anybody waits for.
So many ask at one instant, with two seconds given to each; the reader is told to end (SIGTERM) while they wait, or once all of them have
been told that their time is over and what they asked may still be at work. An orchestrator gives a reader some seconds to end by itself and
then kills it: one that has not ended after `--most` seconds is a fault. Each is asked with the reader as it comes and with no limit on the
time a plan may take. Run it with nothing else on the machine.
"""
import argparse
import json
import os
import signal
import threading
import time

import base
import beside


def attempt(args, name, programs, which, askers, when, flags):
    reader = base.Reader(programs, f"stopq-{name}", args.port, {"logs": args.table}, limit=args.limit, flags=flags)
    got = []
    crew = [threading.Thread(target=lambda: got.append(str(reader.beside().ask(beside.COSTLY[which], seconds=2).status))) for _ in range(askers)]
    for t in crew:
        t.start()
    if when == "after":
        for t in crew:
            t.join()
    else:
        time.sleep(1)
    busy = reader.busy(wait=0, over=0.5)
    at = time.time()
    reader.program.signal(signal.SIGTERM)
    while reader.program.alive() and time.time() - at < args.most:
        time.sleep(0.02)
    took, ended = time.time() - at, not reader.program.alive()
    how = reader.program.how() if ended else "alive"
    reader.stop()
    for t in crew:
        t.join()
    return {"processors in use": round(busy or 0, 1), "seconds": round(took, 2), "ended": how, "told": sorted(set(got))}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("builds", nargs="+", help="NAME=PROGRAMS; the last word is where the findings go")
    p.add_argument("--table", required=True)
    p.add_argument("--askers", default="0,1,16")
    p.add_argument("--most", type=float, default=45, help="seconds; `deploy/k8s` gives a reader 45")
    p.add_argument("--limit", default="8G")
    p.add_argument("--port", type=int, default=28650)
    args = p.parse_args()
    builds, out = [x.split("=", 1) for x in args.builds[:-1]], args.builds[-1]
    if not builds:
        p.error("no build is named")
    os.makedirs(out, exist_ok=True)
    found, count = base.Found(out, "stopq"), 0
    for askers in [int(x) for x in args.askers.split(",")]:
        for which in ("slow", "endless") if askers else ("endless",):
            for when in ("while", "after") if askers else ("while",):
                for name, programs in builds:
                    for setting, flags in (("as it comes", []), ("no limit on plans", ["--max-planning-seconds", "0"])):
                        try:
                            told = attempt(args, name, programs, which, askers, when, flags)
                        except RuntimeError as e:  # a build that has no such setting
                            told = {"not run": str(e)[:200]}
                        else:
                            count += 1
                            if told["ended"] != "status 0":
                                found.add(f"{name}, {setting}: {'it has not ended' if told['ended'] == 'alive' else 'it ended by ' + told['ended']}: {which}, told so {when} they were asked", askers, told, beside.COSTLY[which])
                        print(json.dumps({"build": name, "setting": setting, "question": which, "askers": askers, "told to end": when, **told}), flush=True)
    rows = found.write()
    if not count:
        raise SystemExit("no reader was started")
    raise SystemExit(1 if any(not x["allowed"] for x in rows) else 0)


if __name__ == "__main__":
    main()
