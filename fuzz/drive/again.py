"""Ask questions again of several builds, each of a reader just started: a table of what each does.

    python3 again.py <file or directory of a finding, or several> --programs name=directory [name=directory ...] [--limits 4G,8G] --table url"""
import argparse
import json
import os
import time

import base
import questions


def asked(programs, sql, table, limit="4G", seconds=8, port=16300, log=None, flags=()):
    """What a build does with one question, of a reader just started: its status, and the fault that is, or nothing. It is looked at once it
    has come to rest: one build may tell of an error while its threads go on, and another once they have ended."""
    reader = base.Reader(programs, "again", port, {"logs": table}, limit=limit, log=log, flags=flags)
    try:
        before, cpu = questions.resident(reader.program), reader.program.cpu()
        a = reader.ask(sql, seconds=seconds)
        busy, health, end = None, None, time.time() + 4
        while reader.program.alive() and time.time() < end:
            busy = reader.busy(0, 0.5)
            if busy is not None and busy < 0.2:
                break
        told, spent, peak = a.status, reader.program.cpu(), reader.program.peak()
        if a.status != "ENDED" and not reader.program.alive():
            a = base.Answer("ENDED", a.seconds, None, None, (reader.program.how() + ": " + reader.program.said()).encode())
        elif a.status != "ENDED":
            a = base.Answer(a.status, a.seconds, None if None in (cpu, spent) else spent - cpu, peak, a.body)
            at, well = time.time(), base.get(port, "/readyz", 5)
            health = "no answer" if well is None else round(time.time() - at, 3)  # how long it took
        return {"status": told, "fault": questions.judge(a, before, len(sql), False), "seconds": round(a.seconds, 2), "cpu": a.cpu and round(a.cpu, 2), "gib": a.peak and round(a.peak / base.GIB, 2), "busy after": busy and round(busy, 2), "readyz": health, "said": a.body[:110].decode(errors="replace")}
    finally:
        reader.stop()


MEASURES = {"slow": "cpu", "memory": "gib"}


def worse(this, other):
    """Whether this build does worse than the other. Faults are of three weights: a process that is gone; a question with no answer in its time or
    an error of the program; and time or memory past a bound. A heavier one is worse than a lighter one or none, and the same is not. Of time
    and memory it is worse to take over a quarter more than the other does, whatever the other's fault: two builds that lie close together may stand
    on either side of a bound, and both be past one with hours between them."""
    def weight(one):
        fault = one["fault"] or ""
        return 0 if not fault else 1 if fault in MEASURES else 3 if fault.startswith("ended") else 2
    if weight(this) != 1 or weight(other) > 1:
        return weight(this) > weight(other)
    of = MEASURES[this["fault"]]
    return this[of] is None or other[of] is None or this[of] > 1.25 * other[of]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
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
                print(json.dumps({"build": name, "limit": limit, **asked(where, sql, args.table, limit, args.seconds, args.port, f"{run}/reader.log")}), flush=True)


if __name__ == "__main__":
    main()
