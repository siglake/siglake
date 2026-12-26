"""What is a fault, what is new, and what is kept of a step that was killed: python3 test_judging.py

No program of Siglake is needed."""
import json
import os
import socket
import subprocess
import sys
import tempfile
import unittest

HOLDS = tempfile.TemporaryDirectory(prefix="siglake-fuzz-test-")
TOP = os.path.realpath(HOLDS.name)
os.environ["SIGLAKE_FUZZ_ROOT"] = TOP + "/runs"
HERE = os.path.dirname(os.path.abspath(__file__))

import again
import base
import burst
import night


def did(fault, cpu=0.1, gib=0.1):
    return {"fault": fault, "cpu": cpu, "gib": gib}


class Beside(unittest.TestCase):
    def test_what_is_new(self):
        for this, other, new in (
            ([did("ended SIGKILL")], [did(None)], True),
            ([did("ended SIGKILL")], [did("slow", 5.2)], True),
            ([did("ended SIGKILL")], [did("memory", 1, 1.1)], True),
            ([did("status 500")], [did("slow", 5.2)], True),
            ([did("slow", 600)], [did("slow", 5.2)], True),
            ([did("memory", 1, 30)], [did("memory", 1, 1.1)], True),
            ([did("memory", 1, 30)], [did("slow", 6, 0.2)], True),
            ([did("slow", None)], [did(None, 1)], True),
            ([did("slow", 6)], [did(None, 4.9)], False),
            ([did("slow", 5.2)], [did("ended SIGKILL")], False),
            ([did("ended SIGKILL")], [did("ended SIGKILL")], False),
            ([did(None)], [did("status 500")], False),
            ([did("memory", 1, 2.7)], [did("memory", 1, 1.9)], True),
            ([did("memory", 1, 2.7)] * 2, [did("memory", 1, 1.9), did("memory", 1, 2.6)], False),  # which hangs on the moment
            ([did("ended SIGKILL"), did(None)], [did(None), did("ended SIGKILL")], False),
            ([did(None), did("ended SIGKILL")], [did(None), did(None)], True),
        ):
            self.assertEqual(again.worse(this, other), new, (this, other))

    def test_askers_who_are_all_refused(self):
        no = 507, b'{"error": "no room", "kind": "memory"}'
        yes = 200, b'{"columns": ["n"], "rows": [{"n": 1}], "truncated": false}'
        for got, alone, faults in (([no], None, ["one asker alone is told 507"]), ([no] * 64, True, ["nobody got an answer"]), ([no] * 64, False, []), ([no] * 63 + [yes], True, []), ([yes], None, [])):
            self.assertEqual(burst.judge(got, {"asked after": 200}, [(1,)], alone), faults)


def finding(out, step, group, text="select 1"):
    """As a step writes one: OUT/STEP/STEP-SLUG/found.json and input, and its row."""
    kind = f"{out}/{step}/{step}-{len(group)}"
    os.makedirs(kind)
    with open(f"{kind}/found.json", "w") as f:
        json.dump({"group": group, "times": 1, "allowed": None}, f)
    with open(f"{kind}/input", "w") as f:
        f.write(text)
    return {"step": step, "group": group, "times": 1, "size": 8, "allowed": None}


class Again(unittest.TestCase):
    def test_what_came_back_in_neither(self):
        """Asked again alone, neither build does anything wrong with it: it was there once, so it counts as new, and is said to have come back in
        neither. One that both builds end with is not."""
        out = f"{TOP}/neither"
        rows = [finding(out, "chains", "this: ended, with others in it where this says 200"), finding(out, "questions", "both end", "select 2")]
        asked = []

        def answered(programs, sql, table, limit="4G", seconds=8, *more, **named):
            asked.append(programs)
            fault = "ended SIGKILL" if sql == "select 2" else None
            return {"status": "ENDED" if fault else 200, "fault": fault, "seconds": 0.1, "cpu": 0.1, "gib": 0.1, "busy after": 0, "readyz": 0.001, "said": ""}
        was, again.asked = again.asked, answered
        try:
            failed = night.beside(rows, out, "/this", "/other", "file:///t")
        finally:
            again.asked = was
        self.assertEqual((rows[0]["again"]["new"], rows[0]["again"].get("came back in neither")), (True, True))
        self.assertEqual((rows[1]["again"]["new"], rows[1]["again"].get("came back in neither")), (False, None))
        self.assertEqual(asked, ["/this", "/other"] * (night.TIMES + 1))  # tried as often as anything that looks new, and the other once
        self.assertEqual(failed, [])
        outside, new, not_run, status = night.summed(rows, [{"step": "chains", "ran": True}, {"step": "questions", "ran": True}], [])
        self.assertEqual((len(outside), [row["group"] for row in new], not_run, status), (2, [rows[0]["group"]], {}, 1))

    def test_a_port_that_is_held(self):
        """The reader that gives a question again cannot listen where it would: the night goes on to its end, says that `again` did not run and
        why, and ends with the status of a step that did not run."""
        programs = f"{TOP}/held/programs"
        os.makedirs(programs)
        for name in ("siglake", "siglake-query"):
            with open(f"{programs}/{name}", "w") as f:
                f.write("#!/bin/sh\nexit 0\n")
            os.chmod(f"{programs}/{name}", 0o755)
        with open(f"{TOP}/held/chains.py", "w") as f:
            f.write(f"import os, sys\nsys.path.insert(0, {HERE!r})\nimport base\nos.makedirs(sys.argv[1], exist_ok=True)\nfound = base.Found(sys.argv[1], 'chains')\nfound.add('this: ended, alone too', 8, {{}}, 'select 1')\nfound.end(True)\n")
        held = socket.socket()
        held.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            held.bind(("127.0.0.1", 16300))
            held.listen()
        except OSError:
            pass  # held by something else: so much the better
        steps, night.STEPS = night.STEPS, [("chains", 1, f"{TOP}/held/chains.py {{o}}")]
        argv, sys.argv = sys.argv, ["night.py", programs, f"{TOP}/held/out", "--beside", programs, "--minutes", "1"]
        try:
            with self.assertRaises(SystemExit) as ended:
                night.main()
        finally:
            night.STEPS, sys.argv = steps, argv
            held.close()
        with open(f"{TOP}/held/out/found.json") as f:
            told = json.load(f)
        self.assertEqual([(s["step"], s["ran"]) for s in told["steps"]], [("chains", True), ("again", False)])
        self.assertIn("16300", told["steps"][1]["why"])
        self.assertEqual(len(told["steps"][1]["its last lines"]), 2)
        self.assertIn("not given again", told["found"][0]["again"])
        self.assertEqual(ended.exception.code, 3)


WORKER = """
import multiprocessing, os, sys
sys.path.insert(0, sys.argv[1])
import base

def work(todo, done):
    todo.get()
    os._exit(9)

found = base.Found(sys.argv[2], "values")
found.add("logs: body is not what was sent, sent as JSON", 10, {"table": 0}, "a request")
if sys.argv[3] == "worker":
    context = multiprocessing.get_context("fork")
    todo, done = context.Queue(), context.Queue()
    people = [context.Process(target=work, args=(todo, done), daemon=True)]
    people[0].start()
    todo.put(1)
    base.heard(done, people)
elif sys.argv[3] == "error":
    {}["nobody caught this"]
found.end(sys.argv[3] != "nothing")
"""


class Ended(unittest.TestCase):
    def test_how_a_step_ended(self):
        """A step whose worker is gone after it wrote a fault, or which wrote one and then ended on an error, did not run in full; one that ends as
        it says, ran."""
        for n, (how, code, ran) in enumerate((("worker", base.WORKER_GONE, False), ("error", 1, False), ("found", 1, True), ("nothing", 2, False))):
            where = f"{TOP}/ended-{n}/values"
            os.makedirs(where)
            with open(f"{where}.log", "w") as log:
                p = subprocess.Popen([sys.executable, "-c", WORKER, HERE, where, how], stdout=log, stderr=subprocess.STDOUT)
                p.wait(60)
            faults = night.found_by("values", where)
            why = night.why_not(p.returncode, night.said(where, p.pid), faults, [], f"{where}.log")
            self.assertEqual((p.returncode, len(faults), why is None), (code, 1, ran), why)


class Killed(unittest.TestCase):
    def test_what_a_step_had_written(self):
        where = f"{os.path.realpath(HOLDS.name)}/questions"
        os.makedirs(where)
        found = base.Found(where, "questions", [{"name": "known", "group": "^one"}])
        for group, size in (("one: slow", 9), ("two: slow", 8), ("two: slow", 5), ("two: slow", 7)):
            found.add(group, size, {}, f"select {size}")
        with open(f"{where}/questions.jsonl", "a") as f:
            f.write('{"group": "three: sl')  # it was killed there
        rows = night.found_by("questions", where)
        self.assertEqual([(r["step"], r["group"], r["times"], r["size"], bool(r["allowed"])) for r in rows], [("questions", "one: slow", 1, 9, True), ("questions", "two: slow", 3, 5, False)])
        with open(f"{where}/ended-1/input") as f:
            self.assertEqual(f.read(), "select 5")
        found.write()
        found.lines.close()
        self.assertEqual(len(night.found_by("questions", where)), 2)
        with open(f"{where}/questions.json") as f:
            self.assertEqual(len(json.load(f)), 2)


if __name__ == "__main__":
    unittest.main()
