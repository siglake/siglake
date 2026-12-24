"""All of it, one driver after another, and a directory of what was found.

    python3 night.py PROGRAMS OUT --decoders FILE [--minutes 90] [--beside PROGRAMS] [--allowed FILE] [--only WORDS]

Each driver has its share of the minutes and the machine to itself; some end later than that, since none leaves a case half
done. FILE is what `fuzz/build.sh` makes. OUT/found.json has every kind of fault once, those of the allowed list marked;
OUT/NAME/ has what the driver wrote, OUT/NAME.log what it said. The number a run draws from is the day's unless `--seed`
says one, so that each night sees other questions and any night can be had again.

A run that found nothing may have been told nothing but refusals: OUT/replies.json has how every question and request was
answered, by status and by the words of a refusal, and the end of the run says every one that was not 200 or 400.

With `--beside` each question that was found, and is not of the allowed list, is asked once more of both builds, alone and of a reader just
started: what only this build does is said to be new. That takes some seconds for each.

The first step asks of a table that is not quite what it is said to be, and has to find that out.

Ends with 1 when there is a fault outside the allowed list, with 2 when a driver could not run or the first step noticed
nothing, so that a run that tested nothing is no pass, and with 0 otherwise.
"""
import argparse
import collections
import glob
import json
import os
import signal
import subprocess
import sys
import time

import again
import base

HERE = os.path.dirname(os.path.abspath(__file__))

# Name, share of the time, and the command after the interpreter. {t} is a table `answers` made, which {logs} says where there is one; {d} the
# program of the decoders.
STEPS = [
    ("noticed", 2, "answers.py {p} {o} --tables mixed --altered count --best 1 --askers 8 --label night-noticed --minutes {m} --seed {s}"),
    ("cases", 1, "cases.py {p} {o}"),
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
    ("stored", 9, "stored.py {p} {o} --minutes {m} --seed {s}"),
    ("decoders", 9, "decoders.py {d} {o} {logs} --minutes {m} --seed {s}"),
    ("gathered", 6, "gathered.py {p} {o} --table {t} --minutes {m} --seed {s}"),
    ("frames", 3, "frames.py this={p} {o} --mib 60 --requests 8 --seconds 10"),
    ("stopq", 3, "stopq.py this={p} {o} --table {t} --askers 0,16"),
]


ASKED = {"chains": "8G", "ends": "8G", "ways": "8G", "questions": "4G", "gathered": "8G"}  # whose findings are questions over {t}, and their readers' limit


def beside(rows, out, programs, other, table):
    """Each question that was found, asked of both builds: what each does goes into its row."""
    inputs = {}
    for path in glob.glob(f"{out}/*/*/found.json"):
        with open(path) as f:
            inputs[path.split("/")[-3], json.load(f)["group"]] = os.path.dirname(path) + "/input"
    for row in rows:
        path = inputs.get((row["step"], row["group"]))
        if row["allowed"] or row["step"] not in ASKED or not path:
            continue
        with open(path) as f:
            sql = f.read()
        does = {name: again.asked(where, sql, table, ASKED[row["step"]], 10) for name, where in (("this", programs), ("beside", other))}
        row["again"] = {**does, "new": again.worse(does["this"], does["beside"])}


def replies(step, where):
    """How a step's questions and requests were answered: how many of each status, and of each kind of refusal."""
    kinds = collections.Counter()
    for path in glob.glob(f"{where}/*.json"):
        with open(path) as f:
            for who, status, words, n in json.load(f):
                kinds[who, status, words] += n
    statuses = collections.Counter()
    for (who, status, _), n in kinds.items():
        statuses[f"{who} {status}"] += n
    return {"step": step, "statuses": dict(sorted(statuses.items())), "not 200": [{"who": who, "status": status, "words": words, "times": n} for (who, status, words), n in kinds.most_common() if status != "200"]}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--decoders", help="the program of the coverage-guided targets, as `fuzz/build.sh` makes it")
    p.add_argument("--minutes", type=float, default=90)
    p.add_argument("--beside", help="the programs of another build, which the chains and every question that was found are asked of too")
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
    if "decoders" in only and not args.decoders:
        raise SystemExit("--decoders has to name the program `fuzz/build.sh` makes, or --only the other steps")
    out, steps = os.path.abspath(args.out), [s for s in STEPS if s[0] in only]
    if os.path.exists(f"{out}/found.json"):
        raise SystemExit(f"{out} has a run already")
    os.makedirs(out, exist_ok=True)
    programs, whole = os.path.abspath(args.programs), sum(s[1] for s in steps)
    builds = f"this={programs}" if not args.beside else f"beside={os.path.abspath(args.beside)} this={programs}"
    table = f"file://{base.place('night-scattered')}/t/logs"
    ran, rows, told = [], [], []
    for name, share, command in steps:
        if "{t}" in command and not os.path.isdir(table[len("file://"):]):
            ran.append({"step": name, "ran": False, "why": "the table that `answers` makes is not there"})
            print(json.dumps(ran[-1]), flush=True)
            continue
        minutes = args.minutes * share / whole
        logs = f"--table {table}" if os.path.isdir(table[len("file://"):]) else ""
        words = command.format(p=programs, o=f"{out}/{name}", t=table, logs=logs, m=round(minutes, 2), s=args.seed, builds=builds, d=os.path.abspath(args.decoders or "none")).split()
        started, answered = time.time(), f"{out}/{name}-replies"
        os.makedirs(answered, exist_ok=True)
        with open(f"{out}/{name}.log", "wb") as log:
            step = subprocess.Popen([sys.executable] + words, cwd=HERE, stdout=log, stderr=subprocess.STDOUT, env={**os.environ, "SIGLAKE_FUZZ_REPLIES": answered})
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
        told.append(replies(name, answered))
        # Some end with 1 where they found something, others with 0; any other end is none of theirs.
        why = "it did not end in its time" if code is None else f"it ended with {code}" if code not in (0, 1) or code and not faults else None
        if name == "noticed":
            why = why or (None if faults else "one row was altered and nothing was noticed")
            faults = []
        rows += faults
        ran.append({"step": name, "ran": why is None, "minutes": round((time.time() - started) / 60, 1), "kinds of fault": len(faults), "outside the list": sum(not x["allowed"] for x in faults), "replies": told[-1]["statuses"], **({"why": why} if why else {})})
        print(json.dumps(ran[-1]), flush=True)
    if args.beside:
        beside(rows, out, programs, os.path.abspath(args.beside), table)
    with open(f"{out}/found.json", "w") as f:
        json.dump({"programs": programs, "seed": args.seed, "steps": ran, "found": rows}, f, indent=1)
    with open(f"{out}/replies.json", "w") as f:
        json.dump(told, f, indent=1)
    every = collections.Counter()
    for step in told:
        every.update(step["statuses"])
        for kind in step["not 200"]:
            if kind["status"] != "400":
                print(f"{step['step']}: {kind['who']} told {kind['status']} {kind['times']} times: {kind['words']}", flush=True)
    print(json.dumps({"every reply": dict(sorted(every.items()))}), flush=True)
    for row in rows:
        if not row["allowed"]:
            does = row.get("again")
            words = "" if not does else f"; alone: {does['this']['fault'] or does['this']['status']}, the other build: {does['beside']['fault'] or does['beside']['status']}{', NEW' if does['new'] else ''}"
            print(f"{row['step']}: {row['group'][:200]} ({row['times']} times){words}", flush=True)
    raise SystemExit(1 if any(not x["allowed"] for x in rows) else 2 if not all(x["ran"] for x in ran) else 0)


if __name__ == "__main__":
    main()
