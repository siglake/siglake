"""All of it, one driver after another, and a directory of what was found.

    python3 night.py PROGRAMS OUT --decoders FILE [--minutes 90] [--beside PROGRAMS] [--allowed FILE] [--only WORDS]

Each driver has its share of the minutes and the machine to itself; some end later than that, since none leaves a case half
done. FILE is what `fuzz/build.sh` makes. OUT/found.json has every kind of fault once, those of the allowed list marked;
OUT/NAME/ has what the driver wrote, OUT/NAME.log what it said. The number a run draws from is the day's unless `--seed`
says one, so that each night sees other questions and any night can be had again.

A run that found nothing may have been told nothing but refusals: OUT/replies.json has how every question and request was
answered, by status and by the words of a refusal, and the end of the run says every one that was not 200 or 400.

With `--beside` each finding that is not of the allowed list is given again to both builds, alone, up to three times: what only this build does is
said to be new. That takes some seconds for a question and up to a minute or two for a request, and what no driver can give again counts as new.

The first step asks of a table that is not quite what it is said to be, and has to find that out.

Ends with 0 where every step ran and nothing new was found. New is a fault that is neither of the allowed list nor, where another build is named,
one that it has too. Otherwise the status is 1 where something new was found, 2 where a step did not run, was killed, or could not run one of
its cases, or where the first step noticed nothing, and 3 where both are so. The last two lines say which steps ran and what was found.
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
import traceback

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
    ("values", 4, "values.py {p} {o} --minutes {m} --seed {s}"),
    ("store", 4, "store.py {p} {o} --minutes {m} --seed {s}"),
    ("stored", 9, "stored.py {p} {o} {beside} --minutes {m} --seed {s}"),
    ("decoders", 9, "decoders.py {d} {o} {logs} --minutes {m} --seed {s}"),
    ("gathered", 6, "gathered.py {p} {o} --table {t} --minutes {m} --seed {s}"),
    ("frames", 3, "frames.py this={p} {o} --mib 60 --requests 8 --seconds 10"),
    ("stopq", 3, "stopq.py this={p} {o} --table {t} --askers 0,16"),
]


ASKED = {"chains": "8G", "ends": "8G", "ways": "8G", "questions": "4G", "gathered": "8G"}  # whose findings are questions over {t}, and their readers' limit
SENT = {  # whose findings are given again by the driver itself, which says what comes of them: {i} is the finding's input
    "requests": "requests_grown.py {p} {o} --again {i}",
    "values": "values.py {p} {o} --again {i}",
    "behind": "behind.py {p} {o} --again {i} --minutes 9",
    "late": "late.py {p} {o} --again {i} --minutes 9",
    "store": "store.py {p} {o} --again {i}",
    "answers": "answers.py {p} {o} --again {i}",
}
ONCE_MORE = 1500  # the seconds that all of this may take
MARGIN = 3600  # the seconds past a night's window before what it left is ended
TIMES = 3  # how often what looks new is tried on both builds before it is said to be: a fault may come at one time and not at the next


def given_again(step, programs, out, path):
    """The faults of a finding that is given to a build again by its own driver, or None where that said nothing of it."""
    os.makedirs(out, exist_ok=True)
    words = SENT[step].format(p=programs, o=out, i=path).split()
    with open(f"{out}/again.log", "w+") as log:
        try:
            base.started([sys.executable] + words, follow=True, cwd=HERE, stdout=log, stderr=subprocess.STDOUT).wait(600)
        except subprocess.TimeoutExpired:
            pass
        base.swept(base.mine(), os.getpid())
        log.seek(0)
        said, faults, at = log.read(), None, 0
    while (at := said.find("{", at)) >= 0:  # each case is told in JSON, on a line or on many
        try:
            told, at = json.JSONDecoder().raw_decode(said, at)
        except ValueError:
            at += 1
            continue
        if "faults" in told and "driver" not in told:
            faults = [*(faults or []), *told["faults"]]
    return faults


def beside(rows, out, programs, other, table):
    """Each finding that is not of the allowed list, given to both builds again: what each does goes into its row. One that could not be, for
    an error of the giving (a port that is held, a reader of the other build that will not start), is not given again and counts as new: what
    went wrong is returned, each with the last two lines of its traceback."""
    inputs, end, failed = {}, time.time() + ONCE_MORE, []
    for path in glob.glob(f"{out}/*/*/found.json"):
        with open(path) as f:
            inputs[path.split("/")[-3], json.load(f)["group"]] = os.path.dirname(path) + "/input"
    for n, row in enumerate(rows):
        if row["allowed"]:
            continue
        try:
            given(n, row, inputs, end, out, programs, other, table)
        except Exception as e:  # noqa: BLE001: whatever it is, the night goes on to its end and says it
            failed.append((f"{row['step']}: {row['group'][:80]}: {e!r}"[:300], traceback.format_exc().strip().splitlines()[-2:]))
            row["again"] = {"not given again": f"giving it again failed: {e!r}"[:200]}
    return failed


def given(n, row, inputs, end, out, programs, other, table):
    """One finding given to both builds again."""
    path, step = inputs.get((row["step"], row["group"])), row["step"]
    if step == "stored" and row.get("beside"):  # which tried it on both at once
        new = row["group"].split(": ")[0] not in row["beside"][0]
        row["again"] = {"this": "a fault", "beside": row["beside"][1] if new else "the same", "new": new}
    elif step not in ASKED and step not in SENT or not path or time.time() > end:
        row["again"] = {"not given again": "there is no time left" if path and time.time() > end else "no driver gives it to another build"}
    elif step in ASKED:
        with open(path) as f:
            sql = f.read()
        does = {"this": [], "beside": []}
        for _ in range(TIMES):
            for name, where in (("this", programs), ("beside", other)):
                does[name].append(again.asked(where, sql, table, ASKED[step], 10))
            if not (new := again.new(does["this"], does["beside"])):
                break
        row["again"] = {name: " and ".join(dict.fromkeys(str(x["fault"] or x["status"]) for x in of)) for name, of in does.items()}
        row["again"].update({"new": new, **({"came back in neither": True} if again.neither(does["this"], does["beside"]) else {}), "in full": does})
    else:
        does, same = {}, {}
        for name, where in (("this", programs), ("beside", other)):
            for k in range(TIMES):
                does[name] = given_again(step, where, f"{out}/again/{n}-{name}-{k}", path)
                same[name] = any(x in row["group"] for x in does[name] or ())
                if same[name] or does[name] is None:
                    break
        if None in does.values():
            row["again"] = {"not given again": "its driver could not"}
            return
        row["again"] = {name: "the same" if same[name] else ", ".join(faults)[:80] or "no fault" for name, faults in does.items()}
        row["again"]["new"] = not same["beside"]


def found_by(name, where):
    """The kinds of fault a step wrote down. A step that was ended had no time for its table: then they are put together from its lines."""
    rows = []
    for path in sorted(glob.glob(f"{where}/*.json")):
        with open(path) as f:
            told = json.load(f)
        rows += [{"step": name, **row} for row in told if "group" in row] if isinstance(told, list) else []
    if rows or glob.glob(f"{where}/{DRIVERS[name]}.json"):
        return rows
    kinds = {}
    for path in sorted(glob.glob(f"{where}/*.jsonl")):
        with open(path, errors="replace") as f:
            for line in f:
                try:
                    row = json.loads(line)
                except ValueError:  # it was ended while it wrote this one
                    continue
                if "group" not in row or "allowed" not in row:
                    continue
                have = kinds.get(row["group"])
                kinds[row["group"]] = {**(row if have is None or row["size"] < have["size"] else have), "times": 1 + (have["times"] if have else 0)}
    for n, row in enumerate(kinds.values()):
        if "text" in row:  # so that it can be given again as any other
            os.makedirs(f"{where}/ended-{n}", exist_ok=True)
            with open(f"{where}/ended-{n}/input", "w") as f:
                f.write(row["text"])
            with open(f"{where}/ended-{n}/found.json", "w") as f:
                json.dump(row, f, indent=1)
    return [{"step": name, **row} for row in kinds.values()]


DRIVERS = {name: command.split(".py")[0] for name, _, command in STEPS}  # which name their table so, but for one
DRIVERS["requests"] = "requests"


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


def said(where, pid):
    """The status a step's driver said it ends with (`base.Found.end`), or None where it said none."""
    for path in glob.glob(f"{where}/*.ended"):
        try:
            with open(path) as f:
                told = json.load(f)
        except (OSError, ValueError):
            continue
        if told.get("pid") == pid:
            return told.get("status")
    return None


def why_not(code, said, faults, left, log):
    """Why a step is said not to have run, or None where it ran. A driver ends with 1 where it found something and with 2 where a case of its own
    could not be run, and says so (`said`); with `base.WORKER_GONE` where a worker of it is no more. Python ends with 1 too, on an error that
    nobody caught: a 0 or a 1 that the driver did not say is not taken for one."""
    if left:
        return f"these processes of it could not be ended: {left}"
    if code is None:
        return "it was ended, for it took longer than its time"
    if code < 0:
        return f"it was killed by {signal.Signals(-code).name}"
    if code == base.WORKER_GONE:
        return f"a worker of it ended, and it did not run in full: {last_words(log)}"
    if code in (0, 1) and said == code and (code == 0 or faults):
        return None
    if code in (0, 1):
        return f"it ended with {code} and did not say so itself: {last_words(log)}"
    return f"it ended with {code}: {last_words(log)}"


def summed(rows, ran, not_begun):
    """The kinds of fault outside the allowed list, those of them that are new, the steps that did not run with why, and the status."""
    outside = [row for row in rows if not row["allowed"]]
    new = [row for row in outside if row.get("again", {}).get("new", True)]
    not_run = {s["step"]: s["why"] for s in ran if not s["ran"]} | {name: "it was not begun" for name in not_begun}
    return outside, new, not_run, bool(new) + 2 * bool(not_run)


def last_words(path):
    with open(path, errors="replace") as f:
        lines = [line.strip() for line in f if line.strip()]
    return lines[-1][:300] if lines else "it said nothing"


def refuse(words):
    """Before anything is begun: no step has run."""
    print(words, file=sys.stderr)
    raise SystemExit(2)


def runs(program, word):
    """A program that is not there, or is another machine's, is found out now and not at the end of the night."""
    try:
        done = subprocess.run([program, word], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=60, env={**os.environ, "SIGLAKE_FUZZ_TARGET": "wire"})
    except (OSError, subprocess.TimeoutExpired) as e:
        refuse(f"{program} does not run: {e}. Nothing was begun")
    if done.returncode:
        refuse(f"{program} {word} ends with {done.returncode}: {done.stderr[-300:].decode(errors='replace').strip()}. Nothing was begun")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--decoders", help="the program of the coverage-guided targets, as `fuzz/build.sh` makes it")
    p.add_argument("--minutes", type=float, default=90)
    p.add_argument("--beside", help="the programs of another build, which the chains and every question that was found are asked of too")
    p.add_argument("--allowed", help="a list of the faults that are known: [{\"name\": …, \"group\": a pattern, \"target\": a driver or nothing}]")
    p.add_argument("--only", help="steps, with commas between")
    p.add_argument("--over", type=float, default=600, help="the seconds a step may take past its share before it is ended")
    p.add_argument("--seed", type=int, default=int(time.strftime("%Y%m%d", time.gmtime())))
    args = p.parse_args()
    if args.allowed:
        base.allowed(args.allowed)  # a list that cannot be read is found out now
        os.environ["SIGLAKE_FUZZ_ALLOWED"] = os.path.abspath(args.allowed)
    only = args.only.split(",") if args.only else [s[0] for s in STEPS]
    if unknown := set(only) - {s[0] for s in STEPS}:
        refuse(f"no step is called {', '.join(sorted(unknown))}")
    if "decoders" in only and not args.decoders:
        refuse("--decoders has to name the program `fuzz/build.sh` makes, or --only the other steps")
    for where in [args.programs] + [args.beside] * bool(args.beside):
        for program in ("siglake", "siglake-query"):
            runs(f"{os.path.abspath(where)}/{program}", "--help")
    if "decoders" in only:
        runs(os.path.abspath(args.decoders), "-help=1")
    out, steps = os.path.abspath(args.out), [s for s in STEPS if s[0] in only]
    if os.path.exists(f"{out}/steps.json") or os.path.exists(f"{out}/found.json"):
        refuse(f"{out} has a run already")
    base.hold("night")  # two at once would share the names of their runs, and the machine
    if left := base.others(wait=10, groups_too=True):
        refuse(f"processes of another run of this suite are there, which would be in the way of this one: {json.dumps(left)}. End that run, or, if it is no more, these processes: what a night that is gone left in its groups ends by itself an hour after its window")
    base.guard()
    base.adopt()
    # The end of this night's window, and a margin: what a night and its guard killed together leave in their groups is ended then (`base.Capped`).
    os.environ["SIGLAKE_FUZZ_UNTIL"] = str(int(time.time() + args.minutes * 60 + len(steps) * (args.over + 60) + (ONCE_MORE + 2 * TIMES * 600) * bool(args.beside) + MARGIN))
    os.makedirs(out, exist_ok=True)
    programs, whole = os.path.abspath(args.programs), sum(s[1] for s in steps)
    other = args.beside and os.path.abspath(args.beside)
    builds = f"this={programs}" if not other else f"beside={other} this={programs}"
    table = f"file://{base.place('night-scattered')}/t/logs"
    ran, rows, told, left = [], [], [], []

    def write(ended=None):
        """What is known so far, after each step: a night that is ended has it all the same."""
        with open(f"{out}/found.json", "w") as f:
            json.dump({"programs": programs, "beside": other, "seed": args.seed, **({"ended": ended} if ended else {}), "steps": ran + [{"step": s[0], "ran": False, "why": "it was not begun"} for s in steps[len(ran):]], "found": rows}, f, indent=1)
        with open(f"{out}/replies.json", "w") as f:
            json.dump(told, f, indent=1)

    def told_to_end():
        """What the step that was at work has written is kept, and it is said to have been ended."""
        if len(ran) < len(steps) and (name := steps[len(ran)][0]) and os.path.isdir(f"{out}/{name}"):
            rows.extend(found_by(name, f"{out}/{name}"))
            ran.append({"step": name, "ran": False, "killed": True, "why": "the night was told to end while it ran"})
        write("it was told to end")

    base.LAST.append(told_to_end)
    for name, share, command in steps:
        if left:  # they have the ports and the memory of the steps that follow
            break
        if "{t}" in command and not os.path.isdir(table[len("file://"):]):
            ran.append({"step": name, "ran": False, "why": "the table that `answers` makes is not there"})
            print(json.dumps(ran[-1]), flush=True)
            continue
        minutes = args.minutes * share / whole
        logs = f"--table {table}" if os.path.isdir(table[len("file://"):]) else ""
        words = command.format(p=programs, o=f"{out}/{name}", t=table, logs=logs, m=round(minutes, 2), s=args.seed, builds=builds, beside=f"--beside {other}" if other else "", d=os.path.abspath(args.decoders or "none")).split()
        started, answered = time.time(), f"{out}/{name}-replies"
        os.makedirs(answered, exist_ok=True)
        with open(f"{out}/{name}.log", "wb") as log:
            step = base.started([sys.executable] + words, follow=True, cwd=HERE, stdout=log, stderr=subprocess.STDOUT, env={**os.environ, "SIGLAKE_FUZZ_REPLIES": answered})
            try:
                code = step.wait(timeout=minutes * 60 + args.over)  # a driver ends the case it is at
            except subprocess.TimeoutExpired:
                code = None
                step.send_signal(signal.SIGTERM)  # it ends its programs first
                try:
                    step.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    pass
            left = base.swept(base.mine(), os.getpid())  # what is still there of it, however it ended
            step.wait()
        faults = found_by(name, f"{out}/{name}")
        told.append(replies(name, answered))
        why = why_not(code, said(f"{out}/{name}", step.pid), faults, left, f"{out}/{name}.log")
        if name == "noticed":
            why = why or (None if faults else "one row was altered and nothing was noticed")
            faults = []
        rows += faults
        ran.append({"step": name, "ran": why is None, "minutes": round((time.time() - started) / 60, 1), "kinds of fault": len(faults), "outside the list": sum(not x["allowed"] for x in faults), "replies": told[-1]["statuses"], **({"why": why, "killed": True} if why and (code is None or code < 0) else {"why": why} if why else {})})
        print(json.dumps(ran[-1]), flush=True)
        write()
    if other and not left and (failed := beside(rows, out, programs, other, table)):
        ran.append({"step": "again", "ran": False, "why": f"{len(failed)} of the findings could not be given again; the first: {failed[0][0]}", "its last lines": failed[0][1]})
        print(json.dumps(ran[-1]), flush=True)
    write()
    every = collections.Counter()
    for step in told:
        every.update(step["statuses"])
        refused = [kind for kind in step["not 200"] if kind["status"] != "400"]
        if step["step"] == "stored" and refused:  # which spoils what it asks of
            print(f"stored: {sum(kind['times'] for kind in refused)} questions of spoiled tables were refused, in {len(refused)} ways", flush=True)
        else:
            for kind in refused:
                print(f"{step['step']}: {kind['who']} told {kind['status']} {kind['times']} times: {kind['words']}", flush=True)
    print(json.dumps({"every reply": dict(sorted(every.items()))}), flush=True)
    outside, new, not_run, status = summed(rows, ran, [s[0] for s in steps[len(ran):]])
    for row in outside:
        does = row.get("again")
        words = "" if not does else f"; {does['not given again']}, so it counts as new" if "not given again" in does else "; given again, it came back in neither build, so it counts as new" if does.get("came back in neither") else f"; given again: {does['this']}, the other build: {does['beside']}{', NEW' if does['new'] else ''}"
        print(f"{row['step']}: {row['group'][:200]} ({row['times']} times){words}", flush=True)
    print(json.dumps({"steps that ran": [s["step"] for s in ran if s["ran"]], "steps that did not": not_run, "of them killed": [s["step"] for s in ran if s.get("killed")]}), flush=True)
    print(json.dumps({"kinds of fault": len(rows), "on the list": len(rows) - len(outside), "the other build does too": len(outside) - len(new), "new": len(new), "status": status}), flush=True)
    raise SystemExit(status)


if __name__ == "__main__":
    main()
