"""What is a fault, what is new, and what is kept of a step that was killed: python3 test_judging.py

No program of Siglake is needed."""
import json
import os
import tempfile
import unittest

HOLDS = tempfile.TemporaryDirectory(prefix="siglake-fuzz-test-")
os.environ["SIGLAKE_FUZZ_ROOT"] = os.path.realpath(HOLDS.name) + "/runs"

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
