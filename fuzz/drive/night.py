"""An hour of all of it, one driver after another, and a directory of what was found.

    python3 night.py PROGRAMS OUT [--minutes 60] [--beside PROGRAMS] [--allowed FILE] [--only WORDS]

Each driver has its share of the minutes and the machine to itself. OUT/found.json has every kind of fault once, those
of the allowed list marked; OUT/NAME/ has what the driver wrote, OUT/NAME.log what it said. The number a run draws from
is the day's unless `--seed` says one, so that each night sees other questions and any night can be had again.

Ends with 1 when there is a fault outside the allowed list, with 2 when a driver could not run, so that a run that
tested nothing is no pass, and with 0 otherwise.
"""
import argparse
import glob
import json
import os
import signal
import subprocess
import sys
import time

import base

HERE = os.path.dirname(os.path.abspath(__file__))

# Name, share of the time, and the command after the interpreter. {t} is a table `answers.py` made at the start.
STEPS = [
    ("answers", 10, "answers.py {p} {o} --tables scattered,mixed,groups,values --other mixed --best 0.3 --most-limit 1000 --label night --minutes {m} --seed {s}"),
    ("chains", 5, "chains.py {builds} {o} --table {t} --minutes {m} --seed {s}"),
    ("ends", 9, "ends.py {p} {o} --table {t} --cells varies:max,varies:order,one:max2,one:order2,time:max2,time:order2 --minutes {m} --seed {s}"),
    ("ways", 5, "ways.py {p} {o} --table {t} --minutes {m} --seed {s}"),
    ("questions", 7, "questions.py {p} {o} --table {t} --minutes {m} --seed {s}"),
    ("burst", 5, "burst.py {p} {o} --minutes {m} --label night-burst"),
    ("requests", 8, "requests_grown.py {p} {o} --minutes {m} --seed {s}"),
    ("behind", 3, "behind.py {p} {o} --minutes {m}"),
    ("late", 4, "late.py {p} {o} --minutes {m} --seed {s}"),
    ("three", 2, "three.py {p} {o} --minutes {m}"),
    ("store", 4, "store.py {p} {o} --minutes {m} --seed {s}"),
]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=60)
    p.add_argument("--beside", help="the programs of another build, whose rows and refusals the chains are set beside")
    p.add_argument("--allowed", help="a list of the faults that are known: [{\"name\": …, \"group\": a pattern, \"target\": a driver or nothing}]")
    p.add_argument("--only", help="steps, with commas between")
    p.add_argument("--seed", type=int, default=int(time.strftime("%Y%m%d", time.gmtime())))
    args = p.parse_args()
    if args.allowed:
        base.allowed(args.allowed)  # a list that cannot be read is found out now
        os.environ["SIGLAKE_FUZZ_ALLOWED"] = os.path.abspath(args.allowed)
    only = args.only.split(",") if args.only else [s[0] for s in STEPS]
    if unknown := set(only) - {s[0] for s in STEPS}:
        raise SystemExit(f"no step is called {', '.join(sorted(unknown))}")
    out, steps = os.path.abspath(args.out), [s for s in STEPS if s[0] in only]
    if os.path.exists(f"{out}/found.json"):
        raise SystemExit(f"{out} has a run already")
    os.makedirs(out, exist_ok=True)
    programs, whole = os.path.abspath(args.programs), sum(s[1] for s in steps)
    builds = f"this={programs}" if not args.beside else f"beside={os.path.abspath(args.beside)} this={programs}"
    table = f"file://{base.place('night-scattered')}/t/logs"
    ran, rows = [], []
    for name, share, command in steps:
        if "{t}" in command and not os.path.isdir(table[len("file://"):]):
            ran.append({"step": name, "ran": False, "why": "the table that `answers` makes is not there"})
            continue
        minutes = args.minutes * share / whole
        words = command.format(p=programs, o=f"{out}/{name}", t=table, m=round(minutes, 2), s=args.seed, builds=builds).split()
        started = time.time()
        with open(f"{out}/{name}.log", "wb") as log:
            step = subprocess.Popen([sys.executable] + words, cwd=HERE, stdout=log, stderr=subprocess.STDOUT)
            try:
                code = step.wait(timeout=minutes * 60 + 600)  # a driver ends the case it is at
            except subprocess.TimeoutExpired:
                code = None
                step.send_signal(signal.SIGTERM)  # it stops its programs first
                try:
                    step.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    step.kill()
                    step.wait()
        faults = []
        for path in sorted(glob.glob(f"{out}/{name}/*.json")):
            with open(path) as f:
                faults += [{"step": name, **row} for row in json.load(f) if "group" in row]
        rows += faults
        ran.append({"step": name, "ran": code == 0, "minutes": round((time.time() - started) / 60, 1), "kinds of fault": len(faults), "outside the list": sum(not x["allowed"] for x in faults), **({} if code == 0 else {"why": "it did not end in its time" if code is None else f"it ended with {code}"})})
        print(json.dumps(ran[-1]), flush=True)
    with open(f"{out}/found.json", "w") as f:
        json.dump({"programs": programs, "seed": args.seed, "steps": ran, "found": rows}, f, indent=1)
    for row in rows:
        if not row["allowed"]:
            print(f"{row['step']}: {row['group'][:200]} ({row['times']} times)", flush=True)
    raise SystemExit(1 if any(not x["allowed"] for x in rows) else 2 if not all(x["ran"] for x in ran) else 0)


if __name__ == "__main__":
    main()
