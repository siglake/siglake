"""Runs that are interrupted, and what is left of them: python3 test_ending.py PROGRAMS OUT [--decoders FILE] [--only WORDS]

Each case starts a driver, waits until it is at work, ends it by a signal (to it alone, as `kill` does, or to its whole group, as a terminal does),
and looks for a minute: no process of the run may be there and nothing may listen at its ports. It says how long the last was there. A step of a
night that is killed, a night that is killed, and a night begun beside what another left have cases of their own. SIGLAKE_FUZZ_ROOT has to be a
directory that no other run is using. Ends with 1 when something was left.
"""
import argparse
import json
import os
import re
import signal
import subprocess
import sys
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


def there():
    """The processes that this one started, or one of those did, by a word in what they were started with, and those of the suite's groups: what each is."""
    out, mine = {}, f"SIGLAKE_FUZZ_TEST={os.getpid()}".encode()
    of_groups = {pid for of in base.groups("siglake-fuzz-").values() for pid in of}
    for pid, x in base.processes().items():
        if x["over"] or pid == os.getpid():
            continue
        try:
            with open(f"/proc/{pid}/environ", "rb") as f:
                ours = mine in f.read().split(b"\0")
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                words = f.read().replace(b"\0", b" ").decode(errors="replace")
        except OSError:
            continue
        if ours or pid in of_groups:
            out[pid] = words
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


def one(args, n, command, step, number, group, most):
    out = f"{args.out}/{n}"
    words = command.format(p=args.programs, d=args.decoders, o=out).split()
    told = {"case": command.split(" --port")[0].format(p="PROGRAMS", d="DECODERS", o="OUT"), "signal": number.name, "to": step or ("its group" if group else "it alone")}
    with open(f"{out}.log", "wb") as log:
        p = begun(words, log)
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
        if step:
            p.wait(600)
            with open(f"{out}/found.json") as f:
                told["steps"] = [{k: x.get(k) for k in ("step", "ran", "why")} for x in json.load(f)["steps"]]
            if [x["ran"] for x in told["steps"]] != [False, True]:
                told["fault"] = "the step that was killed did run, or the next did not"
            at = time.time()
        left = {}
        while time.time() < at + args.look:
            left = there()
            if left or any(not base.free(x) for x in heard):
                last = time.time() - at
            time.sleep(0.2)
        told["seconds until the last was gone"] = round(last, 1)
        told["ended with"] = p.poll()
        still = [x for x in heard if not base.free(x)]
        if left or still:
            told["fault"] = f"left: {kinds(left)}, ports {still}"
            for pid in left:
                try:
                    os.kill(pid, KILL)
                except (ProcessLookupError, PermissionError):
                    pass
        p.poll() is None and p.kill()
        p.wait()
    return told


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
    if left := there():
        raise SystemExit(f"there is a run already: {kinds(left)}")
    wrong = ran = 0
    for n, case in enumerate(CASES):
        if not any(x in f"{case[0]} {case[1]} {case[2].name}" for x in args.only.split(",")) or "{d}" in case[0] and not args.decoders:
            continue
        told = one(args, n, *case)
        print(json.dumps(told), flush=True)
        wrong, ran = wrong + ("fault" in told), ran + 1
    if not args.only or "beside" in args.only:
        told = beside(args)
        print(json.dumps(told), flush=True)
        wrong, ran = wrong + ("fault" in told), ran + 1
    print(json.dumps({"cases": ran, "with something left": wrong}), flush=True)
    raise SystemExit(1 if wrong or not ran else 0)


if __name__ == "__main__":
    main()
