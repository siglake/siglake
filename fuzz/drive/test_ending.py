"""Runs that are interrupted, and what is left of them: python3 test_ending.py PROGRAMS OUT [--decoders FILE] [--only WORDS]

Each case starts a driver, waits until it is at work, ends it by a signal (to it alone, as `kill` does, or to its whole group, as a terminal does),
and looks for a minute: no process of the run may be there and nothing may listen at its ports. It says how long the last was there. A step of a
night that is killed, a night that is killed, and a night begun beside what another left have cases of their own; `--only foreign` is a case
with another run begun beside it, which has to be left alone. SIGLAKE_FUZZ_ROOT has to be a directory that no other run is using.

It ends and looks at the processes of its own runs alone, and never another run's: it does not begin where another run is there (status 2), and
passes over a case, with a line that says why, where one is there when the case would begin. Ends with 1 when something was left.
"""
import argparse
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time

import base

HERE = os.path.dirname(os.path.abspath(__file__))
INT, TERM, HUP, KILL = signal.SIGINT, signal.SIGTERM, signal.SIGHUP, signal.SIGKILL
READERS, SERVERS, SEARCHES = "siglake-query", "siglake", "decoders"
CASES = [  # what is started; the step whose process the signal goes to, if not to what was started; the signal; whether to the group; so many of what is there when it is at work
    ("night.py {p} {o} --only stored --minutes 4", None, INT, True, (6, READERS)),
    ("night.py {p} {o} --only stored --minutes 4", None, TERM, False, (6, READERS)),
    ("night.py {p} {o} --only stored --minutes 4", None, HUP, True, (6, READERS)),
    ("night.py {p} {o} --only stored --minutes 4", None, KILL, False, (6, READERS)),
    ("night.py {p} {o} --only answers --minutes 4", None, INT, True, (1, SERVERS)),
    ("night.py {p} {o} --only answers --minutes 4", None, INT, True, (8, READERS)),
    ("night.py {p} {o} --only answers --minutes 4", None, INT, False, (8, READERS)),
    ("night.py {p} {o} --only answers --minutes 4", None, TERM, False, (8, READERS)),
    ("night.py {p} {o} --only answers --minutes 4", None, HUP, True, (8, READERS)),
    ("night.py {p} {o} --only answers --minutes 4", None, KILL, False, (8, READERS)),
    ("night.py {p} {o} --only answers,three --minutes 3", "answers.py", KILL, False, (8, READERS)),
    ("night.py {p} {o} --only stored,frames --minutes 3", "stored.py", KILL, False, (6, READERS)),
    ("answers.py {p} {o} --tables mixed --minutes 4", None, INT, True, (4, READERS)),
    ("answers.py {p} {o} --tables mixed --minutes 4", None, TERM, False, (4, READERS)),
    ("answers.py {p} {o} --tables mixed --minutes 4", None, KILL, False, (4, READERS)),
    ("stored.py {p} {o} --minutes 4 --lanes 4", None, INT, True, (3, READERS)),
    ("stored.py {p} {o} --minutes 4 --lanes 4", None, TERM, False, (3, READERS)),
    ("stored.py {p} {o} --minutes 4 --lanes 4", None, KILL, False, (3, READERS)),
    ("store.py {p} {o} --minutes 4", None, INT, True, (4, SERVERS)),
    ("store.py {p} {o} --minutes 4", None, TERM, False, (4, SERVERS)),
    ("store.py {p} {o} --minutes 4", None, KILL, False, (4, SERVERS)),
    ("requests_grown.py {p} {o} --minutes 4", None, INT, True, (4, SERVERS)),
    ("requests_grown.py {p} {o} --minutes 4", None, TERM, False, (4, SERVERS)),
    ("questions.py {p} {o} --minutes 4", None, INT, True, (6, READERS)),
    ("questions.py {p} {o} --minutes 4", None, TERM, False, (6, READERS)),
    ("burst.py {p} {o} --minutes 4 --files 60", None, INT, True, (1, READERS)),
    ("burst.py {p} {o} --minutes 4 --files 60", None, TERM, False, (1, READERS)),
    ("decoders.py {d} {o} --minutes 4 --targets tally,log --processes 4", None, INT, True, (4, SEARCHES)),
    ("decoders.py {d} {o} --minutes 4 --targets tally,log --processes 4", None, TERM, False, (4, SEARCHES)),
    ("decoders.py {d} {o} --minutes 4 --targets tally,log --processes 4", None, HUP, True, (4, SEARCHES)),
    ("decoders.py {d} {o} --minutes 4 --targets tally,log --processes 4", None, KILL, False, (4, SEARCHES)),
]


OWN = {"began": {}, "runs": {base.RUN}}  # the drivers this test began and has not yet waited for, each with when it began; the runs that are this test's
SEEN = {}  # when each process that `there` gave began, by which it is ended, if at all, and not another of the same number


def there(theirs=None):
    """The processes of this test's runs, what each was started with: those begun with its mark, and those of a run whose first process it began,
    in that run's groups too, while that process is the very one it began (a number may be used again). Never another run's, whose processes
    go into `theirs`, if it is given."""
    out, mine, runs, now = {}, f"SIGLAKE_FUZZ_TEST={os.getpid()}".encode(), base.runs(), base.processes()
    for run, _ in runs.values():
        first = int(run.split("-")[0]) if run.split("-")[0].isdigit() else None
        if first in OWN["began"] and now.get(first, {}).get("began") == OWN["began"][first]:
            OWN["runs"].add(run)
    guard = base.OWN["guard"] and base.OWN["guard"].pid  # this test's own, which is there until it ends
    for pid, x in now.items():
        if x["over"] or pid in (os.getpid(), guard):
            continue
        try:
            with open(f"/proc/{pid}/environ", "rb") as f:
                ours = mine in f.read().split(b"\0")
        except OSError:
            ours = False
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                words = f.read().replace(b"\0", b" ").decode(errors="replace")
        except OSError:
            continue
        if ours or pid in runs and runs[pid][0] in OWN["runs"]:
            out[pid], SEEN[pid] = words, x["began"]
        elif pid in runs and theirs is not None:
            theirs[pid] = f"{runs[pid][0]}: {words[:80]}"
    return out


def kinds(of):
    out = {}
    for words in of.values():
        m = re.search(r"(\w+\.py)", words) or re.search(r"/(siglake-query|siglake|decoders)[^/ ]*(?: |$)", words)
        out[m.group(1) if m else words[:40]] = out.get(m.group(1) if m else words[:40], 0) + 1
    return out


def ports(of):
    return {int(p) for words in of.values() for p in re.findall(r"127\.0\.0\.1:(\d+)", words)}


def begun(command, out, group=True):
    # a shell that is not a person's may have these ignored, and what it starts too
    return subprocess.Popen([sys.executable, *command], cwd=HERE, stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=group, preexec_fn=lambda: [signal.signal(x, signal.SIG_DFL) for x in (INT, HUP)])


def one(args, n, command, step, number, group, most, during=None):
    out = f"{args.out}/{n}"
    words = command.format(p=args.programs, d=args.decoders, o=out).split()
    told = {"case": command.split(" --port")[0].format(p="PROGRAMS", d="DECODERS", o="OUT"), "signal": number.name, "to": step or ("its group" if group else "it alone")}
    if theirs := base.others(OWN["runs"], wait=10):
        return {**told, "passed over": f"another run of the suite is there, which this test does not end: {theirs}"}
    theirs = {}
    with open(f"{out}.log", "wb") as log:
        p = begun(words, log)
        OWN["began"][p.pid] = base.processes().get(p.pid, {}).get("began")  # not waited for yet, so the number is its own
        end, was = time.time() + args.wait, {}
        while time.time() < end and p.poll() is None:  # at work: so many programs at once, or searches
            was = there()
            if kinds(was).get(most[1], 0) >= most[0]:
                break
            time.sleep(0.1)
        time.sleep(1)
        was = {**was, **there()}
        told["there"], heard = kinds(was), ports(was)
        if p.poll() is not None:
            return {**told, "fault": f"it had ended with {p.returncode} before the signal"}
        to = p.pid
        if step:
            to = next(pid for pid, words in there().items() if f"{step} " in words and base.processes()[pid]["parent"] == p.pid)
        (os.killpg if group else os.kill)(to, number)
        at, last = time.time(), 0
        if during:
            threading.Thread(target=during, daemon=True).start()
        if step:
            p.wait(600)
            with open(f"{out}/found.json") as f:
                told["steps"] = [{k: x.get(k) for k in ("step", "ran", "why")} for x in json.load(f)["steps"]]
            if [x["ran"] for x in told["steps"]] != [False, True]:
                told["fault"] = "the step that was killed did run, or the next did not"
            at = time.time()
        left = {}
        while time.time() < at + args.look:
            left = there(theirs)
            if left or any(not base.free(x) for x in heard):
                last = time.time() - at
            time.sleep(0.2)
        told["seconds until the last was gone"] = round(last, 1)
        told["ended with"] = p.poll()
        if theirs:
            told["another run was there, and was left alone"] = sorted(set(theirs.values()))[:4]
        still = [x for x in heard if not base.free(x)]
        if left or still:
            told["fault"] = f"left: {kinds(left)}, ports {still}"
            ended(left)
        p.poll() is None and p.kill()
        p.wait()
        OWN["began"].pop(p.pid, None)  # its number may be another's from now on
    return told


def ended(pids):
    """Each by its own number, if that number still began when `there` saw it: never another process that has it now."""
    now = base.processes()
    for pid in pids:
        if pid in SEEN and now.get(pid, {}).get("began") == SEEN[pid]:
            try:
                os.kill(pid, KILL)
            except (ProcessLookupError, PermissionError):
                pass


FOREIGN = """
import sys, time
sys.path.insert(0, sys.argv[1])
import base
program = base.Capped("foreign", ["sleep", "300"], "100M", sys.argv[2])
while not program.find():
    time.sleep(0.1)
print(program.pid, flush=True)
program.process.wait()
"""


def foreign(args):
    """The ctrl-c case of `answers.py`, with another run of the suite begun 10 s after the signal, as a person may begin one: a program of its own
    in a group of its own, under another root. The test must neither end it nor say that the driver left it."""
    other = {}

    def begin():
        time.sleep(10)
        env = {k: v for k, v in os.environ.items() if k not in ("SIGLAKE_FUZZ_TEST", "SIGLAKE_FUZZ_RUN")}
        env["SIGLAKE_FUZZ_ROOT"] = f"{args.out}/foreign-root"
        other["p"] = subprocess.Popen([sys.executable, "-c", FOREIGN, HERE, f"{args.out}/foreign.log"], env=env, stdout=subprocess.PIPE, stdin=subprocess.DEVNULL, text=True, start_new_session=True)
        other["pid"] = int(other["p"].stdout.readline() or 0)

    case = next(c for c in CASES if c[0].startswith("answers.py") and c[2] == INT)
    try:
        told = {**one(args, "foreign", *case, during=begin), "case": "answers.py, ctrl-c, with another run begun beside it 10 s later"}
        now = base.processes()
        alive = bool(other.get("pid")) and other["pid"] in now and not now[other["pid"]]["over"]
    finally:
        if other.get("p"):  # by its own number: it ends its program as any run that is told to end does
            other["p"].terminate()
            other["p"].wait(60)
    if "passed over" in told:
        return told
    told["the other run's program was there at the end"] = alive
    return told if alive or "fault" in told else {**told, "fault": "the other run's program was ended"}


def beside(args):
    """A night begun while a program of another run is there: it says so and starts nothing."""
    program = base.Capped("left", ["sleep", "600"], "1G", f"{args.out}/left.log")
    try:
        time.sleep(1)
        done = subprocess.run([sys.executable, "night.py", args.programs, f"{args.out}/beside", "--only", "three", "--minutes", "1"], cwd=HERE, capture_output=True, text=True, timeout=60)
    finally:
        program.stop()
    told = {"case": "a night beside what another run left", "ended with": done.returncode, "said": done.stderr[:200]}
    return told if done.returncode == 2 and program.unit in done.stderr and not os.path.exists(f"{args.out}/beside/three.log") else {**told, "fault": "it did not say so, or did not stop"}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--decoders")
    p.add_argument("--only", default="", help="cases with one of these words in them, with commas between")
    p.add_argument("--wait", type=float, default=150, help="seconds a driver has to be at work in")
    p.add_argument("--look", type=float, default=60, help="seconds to look after the signal")
    args = p.parse_args()
    args.out, args.programs, args.decoders = os.path.abspath(args.out), os.path.abspath(args.programs), args.decoders and os.path.abspath(args.decoders)
    os.makedirs(args.out)
    os.environ["SIGLAKE_FUZZ_ROOT"], os.environ["SIGLAKE_FUZZ_TEST"] = base.root(), str(os.getpid())
    os.environ.pop("SIGLAKE_FUZZ_RUN")  # each is a run of its own
    if left := base.others(wait=10):
        print(f"another run of the suite is there, which this test would be beside and does not end: {left}. Nothing was begun", file=sys.stderr)
        raise SystemExit(2)
    wrong = ran = over = 0
    for n, case in enumerate(CASES):
        if not any(x in f"{case[0]} {case[1]} {case[2].name}" for x in args.only.split(",")):
            continue
        if "{d}" in case[0] and not args.decoders:
            print(json.dumps({"case": case[0].format(p="PROGRAMS", d="DECODERS", o="OUT"), "passed over": "no --decoders"}), flush=True)
            over += 1
            continue
        told = one(args, n, *case)
        print(json.dumps(told), flush=True)
        wrong, ran, over = wrong + ("fault" in told), ran + ("passed over" not in told), over + ("passed over" in told)
    for name, case in (("beside", beside), ("foreign", foreign)):
        if not args.only and name == "beside" or name in args.only.split(","):
            told = case(args)
            print(json.dumps(told), flush=True)
            wrong, ran, over = wrong + ("fault" in told), ran + ("passed over" not in told), over + ("passed over" in told)
    print(json.dumps({"cases": ran, "with something left": wrong, "passed over": over}), flush=True)
    raise SystemExit(1 if wrong or not ran else 0)


if __name__ == "__main__":
    main()
