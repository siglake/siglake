#!/usr/bin/env python3
"""take_outs.py [--list | --find] [--part N/M] [<name> ...]: what the tests are there to catch, tried.

A take-out is one change of the product that a test is there to catch: a guard left out, a count gone
wrong, a rule turned round. scripts/take_outs.json holds them, each with the file it changes and what is
to notice. This makes each change in the tree, runs what is to notice, and puts the file back as it was.
A take-out HOLDS when a test fails with it. It has gone WRONG when

    every test passes with it     the test has lost what it was written for
    its text is not there once    the product has moved on: write the take-out again where the rule is
                                  now, or take it out with the rule
    the tree does not build       the same

Before any change is made, what is to notice the take-outs asked for is run on the tree as it is, and has
to pass: a test that fails anyway shows nothing. Every test and part a take-out names has to have run
there, or the take-outs that name it are said and nothing is tried.

Each take-out is named before it is tried (`try`), and then said to have held or gone wrong. So a run that
is ended from outside, as a job is at its time limit, has said which take-out it was at; told to end or
interrupted, it ends what it had started and says so itself (`ENDED`), with how many it had judged.

    scripts/take_outs.py --list                            every take-out and what is to notice it
    scripts/take_outs.py --find                            whether each still has its text and its tests: at once
    scripts/take_outs.py a-pack-is-stored-and-not-named    one, or several, by name
    scripts/take_outs.py --part 2/8                        every eighth of the list, from the second
    scripts/take_outs.py                                   all of them: hours

Each costs a build of what it changed, minutes on a machine of four processors, so all of them are a job
of their own, once a week and by hand (.github/workflows/take-outs.yml), and no part of what a change is held to.
When you write a test for a rule, write the take-out that shows the test bites, and try it by its name.

What a change is held to is `--find`, which builds nothing: the text of every take-out is in its file once,
and what is to notice it is there by name. It says all that are not, so that the change that moves a rule or
names a test anew takes the take-outs with it.

An entry of scripts/take_outs.json:

    name    what goes wrong with it, in a few words: no two the same
    file    the file it changes
    by      what is to notice, one of
              core: <test> ...          tests of the library in the tree's root, by names or parts of names
              reader: <test> ...        the same of query/
              client: <test> ...        the same of client/
              end-to-end: <part> ...    parts of scripts/end_to_end.py, on programs built with the change
              run: <command>            a command run in the tree's root, which is to fail
    old     the text taken out, which is in the file exactly once: a text, or its lines as a list (a last
            empty one says that the text ends with its line)
    new     what stands in its place, written the same way

The catalog's tests and the part `workspace` need a Postgres (SIGLAKE_TEST_CATALOG): a take-out that only
they notice does not hold without one, and it is said at the start when none is named.

Exit status 0 when every take-out held (or was found), 1 when one went wrong (or was not), 2 when the tree as it is does not pass or
the list cannot be read. The tree is left as it was, also when this is interrupted or told to end. What
is under target/ was last built with a change in it: cargo builds the tests again by itself, and the
programs are built again here, as the tree is, when a take-out had them built and this came to its end.
"""
import argparse, json, os, pathlib, re, shlex, shutil, signal, subprocess, sys, time

ROOT = pathlib.Path(__file__).resolve().parent.parent
LIST = ROOT / "scripts" / "take_outs.json"
CRATES = {"core": ROOT, "reader": ROOT / "query", "client": ROOT / "client"}
IN_TIME = [sys.executable, str(ROOT / "scripts" / "in_time.py")]
TESTS = ["cargo", "test", "--release", "--locked", "--lib"]
BUILD = ["cargo", "build", "--release", "--locked"]


def text(of):
    return of if isinstance(of, str) else "\n".join(of)


def run(command, where=ROOT, env=None):
    """A command run to its end: its status and what it wrote, both streams as one. It is started in a
    group of its own, and when this script is ended before the command is, the group is ended with it:
    asked first, with the time `in_time.py` needs to end what it runs, then not asked."""
    child = subprocess.Popen(command, cwd=where, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                             text=True, errors="replace", start_new_session=True)
    try:
        said, _ = child.communicate()
    except BaseException:
        for sig, wait in ((signal.SIGTERM, 30), (signal.SIGKILL, 5)):
            try:
                os.killpg(child.pid, sig)
                child.communicate(timeout=wait)
                break
            except subprocess.TimeoutExpired:
                continue
            except (OSError, ValueError):
                break
        raise
    return child.returncode, said


def built(crate):
    """Where cargo puts what it builds of a crate: under the crate, or where CARGO_TARGET_DIR says."""
    return CRATES[crate] / os.environ.get("CARGO_TARGET_DIR", "target") / "release"


def programs():
    """Both programs built from the tree as it stands, the reader's beside the other as `siglake query`
    looks for it: where the first is, or None and what the build said."""
    for crate in ("core", "reader"):
        status, said = run(BUILD, CRATES[crate])
        if status != 0:
            return None, said
    beside = built("core") / "siglake-query"
    if built("reader") != built("core"):
        shutil.copy2(built("reader") / "siglake-query", beside)
    return built("core") / "siglake", ""


def noticed(by):
    """What is to notice, run on the tree as it stands. Returns (passed, failed, said): the names of what
    passed and of what failed, and what was written; passed is None when the tree did not build."""
    kind, what = by.partition(":")[0].strip(), by.partition(":")[2].strip()
    if kind in CRATES:
        status, said = run([*TESTS, "--no-run"], CRATES[kind])
        if status != 0:
            return None, [], said
        status, said = run([*IN_TIME, *TESTS, "--", *what.split()], CRATES[kind])
        ended = [line.split() for line in said.splitlines() if line.startswith("test ") and " ... " in line]
        passed = [row[1] for row in ended if row[-1] == "ok"]
        failed = [row[1] for row in ended if row[-1] == "FAILED"]
        if status != 0 and not failed:
            failed = [f"the tests ended with status {status}"]
        return passed, failed, said
    if kind == "end-to-end":
        program, said = programs()
        if program is None:
            return None, [], said
        status, said = run([*IN_TIME, "--secs", "600", sys.executable, str(ROOT / "scripts" / "end_to_end.py"), *what.split()], env={**os.environ, "SIGLAKE_BIN": str(program)})
        passed = [line[3:].strip() for line in said.splitlines() if line.startswith("ok ")]
        failed = [line[5:].strip() for line in said.splitlines() if line.startswith("WRONG")]
        if status != 0 and not failed:
            failed = [f"the script ended with status {status}"]
        return passed, failed, said
    if kind == "run":
        status, said = run(shlex.split(what))
        return ([what], [], said) if status == 0 else ([], [what], said)
    raise SystemExit(f"take_outs.py: {by!r} names nothing that could notice")


def as_it_is(takes):
    """What is to notice `takes`, run on the tree before anything is changed: once a crate, once the
    end-to-end script with every part asked for, once each command. Returns what is the matter, or None."""
    asked, named_by = {}, {}
    for take in takes:
        kind, what = take["by"].partition(":")[0].strip(), take["by"].partition(":")[2].strip()
        if kind == "run":
            asked.setdefault((kind, what), [])
        else:
            asked.setdefault((kind, None), [])
            asked[kind, None] += [name for name in what.split() if name not in asked[kind, None]]
            for name in what.split():
                named_by.setdefault((kind, name), []).append(take["name"])
    for (kind, command), names in asked.items():
        by = f"{kind}: {command if command else ' '.join(names)}"
        began = time.monotonic()
        print(f"as it is  {kind}: built and run before anything is changed", flush=True)
        passed, failed, said = noticed(by)
        if passed is None:
            return f"the tree as it is does not build ({kind}):\n{said[-3000:]}"
        if failed:
            return f"the tree as it is does not pass ({kind}): {', '.join(failed[:5])}\n{said[-3000:]}"
        if kind in CRATES:
            none = [name for name in names if not any(name in test for test in passed)]
            if none:
                return "\n".join(f"no test of {kind} is named {name}, which is to notice {', '.join(named_by[kind, name])}: write the take-out again with the test that holds it now" for name in none)
        if kind == "end-to-end":
            none = [name for name in names if not any(check.startswith(name + ":") for check in passed)]
            if none:
                return "\n".join(f"the part {name} of the end-to-end script made no check here, which is to notice {', '.join(named_by[kind, name])} "
                                 "(without SIGLAKE_TEST_CATALOG the part `workspace` is left out)" for name in none)
        print(f"as it is  {kind}: {len(passed)} passed ({time.monotonic() - began:.0f} s)", flush=True)
    return None


def placed(take):
    """The file a take-out changes, as it stands, and None; or None, and why the change cannot be made."""
    try:
        with open(ROOT / take["file"], encoding="utf-8", newline="") as it:
            whole = it.read()
    except (OSError, UnicodeError) as err:
        return None, f"its file {take['file']} is not read, so its text is not there once: {err}"
    times = whole.count(text(take["old"]))
    if times != 1:
        return None, f"its text is in {take['file']} {times} times, not once"
    return whole, None


def found(takes):
    """What is the matter with `takes` that can be seen without a build: a line for each take-out whose text
    is not in its file once, and for each name of a test, a part or a command that is not in the tree."""
    tests = "\n".join(path.read_text(encoding="utf-8") for crate in ("src", "query/src", "client/src") for path in sorted((ROOT / crate).rglob("*.rs")))
    tests = set(re.findall(r"\bfn (\w+)", tests))
    parts = re.search(r"^PARTS = \{(.*)\}$", (ROOT / "scripts" / "end_to_end.py").read_text(encoding="utf-8"), re.M)
    parts = set(re.findall(r'"(\w+)":', parts.group(1))) if parts else set()
    matter = []
    for take in takes:
        _, why = placed(take)
        matter += [f"{take['name']}: {why}"] if why else []
        kind, what = take["by"].partition(":")[0].strip(), take["by"].partition(":")[2]
        if kind == "run":
            there = lambda name: (ROOT / name).is_file()
            names = shlex.split(what)[:1]
        else:
            there = (lambda name: name in parts) if kind == "end-to-end" else (lambda name: any(name.rpartition("::")[2] in test for test in tests))
            names = what.split()
        matter += [f"{take['name']}: nothing is named {name}, which is to notice it ({kind})" for name in names if not there(name)]
    return matter


def tried(take):
    """One take-out: whether it held, and what to say of it."""
    path = ROOT / take["file"]
    whole, why = placed(take)
    if why:
        return False, why
    old, new = text(take["old"]), text(take["new"])
    try:
        with open(path, "w", encoding="utf-8", newline="") as it:
            it.write(whole.replace(old, new))
        passed, failed, said = noticed(take["by"])
    finally:
        with open(path, "w", encoding="utf-8", newline="") as it:
            it.write(whole)
    if passed is None:
        return False, "the tree does not build with it:\n" + said[-1500:]
    if failed:
        return True, ", ".join(failed[:3])[:300] + (f", and {len(failed) - 3} more" if len(failed) > 3 else "")
    return False, f"nothing notices: {take['by'].partition(':')[0]} passes with it ({len(passed)} passed)"


def main():
    asked = argparse.ArgumentParser(description="Try the take-outs of scripts/take_outs.json: see the head of this file.")
    asked.add_argument("--list", action="store_true", help="say every take-out and what is to notice it, and try none")
    asked.add_argument("--find", action="store_true", help="say which take-outs no longer have their text in the tree once, or nothing of the name that is to notice them, and try none")
    asked.add_argument("--part", metavar="N/M", help="the take-outs whose place in the list is N of every M")
    asked.add_argument("names", nargs="*", help="the take-outs to try: all where none is named")
    asked = asked.parse_args()
    try:
        takes = json.loads(LIST.read_text(encoding="utf-8"))
        names = [take["name"] for take in takes]
        for take in takes:
            if take["by"].partition(":")[0].strip() not in (*CRATES, "end-to-end", "run") or not take["by"].partition(":")[2].strip():
                raise ValueError(f"{take['name']}: {take['by']!r} names nothing that could notice")
            text(take["old"]), text(take["new"]), take["file"]
        if len(set(names)) != len(names):
            raise ValueError(f"two take-outs are named {sorted(name for name in set(names) if names.count(name) > 1)[0]}")
    except (OSError, ValueError, KeyError, TypeError) as err:
        print(f"take_outs.py: {LIST}: {err}", file=sys.stderr)
        return 2
    unknown = [name for name in asked.names if name not in names]
    if unknown:
        print(f"take_outs.py: no take-out is named {', '.join(unknown)}", file=sys.stderr)
        return 2
    if asked.names:
        takes = [take for take in takes if take["name"] in asked.names]
    if asked.part:
        try:
            nth, of = (int(number) for number in asked.part.split("/"))
            assert 1 <= nth <= of
        except (ValueError, AssertionError):
            print(f"take_outs.py: --part {asked.part}: give it as 2/8", file=sys.stderr)
            return 2
        takes = [take for at, take in enumerate(takes) if at % of == nth - 1]
    if asked.list:
        for take in takes:
            print(f"{take['name']}\n    {take['file']}, by {take['by']}")
        return 0
    if asked.find:
        matter = found(takes)
        print("\n".join(matter + [f"{len(takes)} take-outs: " + (f"{len(matter)} things are not in the tree: write each take-out again where its rule is now, or take it out with the rule (the head of this script)" if matter else "all found")]), flush=True)
        return 1 if matter else 0
    # Told to end, the file being changed is put back first: the same road as an interrupt's.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    if not os.environ.get("SIGLAKE_TEST_CATALOG"):
        print("SIGLAKE_TEST_CATALOG names no catalog: what only a catalog's test notices will not hold here", flush=True)
    matter = as_it_is(takes)
    if matter:
        print(matter, flush=True)
        return 2
    wrong, judged, programs_built = [], 0, False
    try:
        for take in takes:
            began = time.monotonic()
            print(f"try    {take['name']} ({judged + 1} of {len(takes)})", flush=True)
            programs_built = programs_built or take["by"].startswith("end-to-end")
            held, said = tried(take)
            wrong += [] if held else [take["name"]]
            judged += 1
            print(f"{'held ' if held else 'WRONG'}  {take['name']}: {said} ({time.monotonic() - began:.0f} s)", flush=True)
    except (KeyboardInterrupt, SystemExit) as ended:
        left = takes[judged:]
        print(f"ENDED  at {left[0]['name'] if left else 'its end'}, {judged + 1} of {len(takes)}: it and the {max(len(left) - 1, 0)} after it are not judged; "
              f"{judged - len(wrong)} held before it" + (f", {len(wrong)} went wrong: {', '.join(wrong)}" if wrong else ""), flush=True)
        if programs_built:
            print("the programs under target/ may have a change built in: build them again", flush=True)
        if isinstance(ended, KeyboardInterrupt):
            return 130
        raise
    if programs_built:
        print("the programs are built again as the tree is" if programs()[0] else "the programs could not be built again as the tree is: build them before you run them", flush=True)
    print(f"{len(takes)} take-outs: " + (f"{len(wrong)} went wrong: {', '.join(wrong)}" if wrong else "all held"), flush=True)
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
