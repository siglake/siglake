"""What this suite may remove, and what it never does: python3 test_base.py

No program of Siglake is needed: the drivers are given ones that are not there, or a stand-in. Everything is done to stand-ins under a new
directory, each with a file in it that has to be there afterwards.
"""
import glob
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
HOLDS = tempfile.TemporaryDirectory(prefix="siglake-fuzz-test-")  # gone when this ends
TOP = os.path.realpath(HOLDS.name)
os.environ["SIGLAKE_FUZZ_ROOT"] = f"{TOP}/runs"
sys.path.insert(0, HERE)
import base

PYTHON = [sys.executable] + ["-O"] * sys.flags.optimize


def handed(path):
    """A directory that is the suite's to work in, by a person's word."""
    os.makedirs(path, exist_ok=True)
    open(f"{path}/{base.MARK}", "w").close()
    return path


def victim(path):
    os.makedirs(path, exist_ok=True)
    with open(f"{path}/keep-me.txt", "w") as f:
        f.write("somebody's\n")
    return f"{path}/keep-me.txt"


def drive(*words, root=f"{TOP}/runs", **more):
    done = subprocess.run([*PYTHON, *words], cwd=HERE, env={**os.environ, "SIGLAKE_FUZZ_ROOT": root, **more}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120)
    return done.returncode, done.stdout


def stand_in(path, words):
    """A program that is not one: a script of the shell."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write("#!/bin/sh\n" + words + "\n")
    os.chmod(path, 0o755)
    return path


class Removing(unittest.TestCase):
    def setUp(self):
        self.at = tempfile.mkdtemp(dir=TOP)

    def refused(self, f, *args, **more):
        with self.assertRaises(base.Refused):
            f(*args, **more)

    def test_a_path_that_is_not_below_the_root(self):
        base.root()
        kept = victim(f"{self.at}/victim")
        os.makedirs(f"{base.ROOT}/mnt", exist_ok=True)
        if not os.path.lexists(f"{base.ROOT}/link"):
            os.symlink(self.at, f"{base.ROOT}/link")
        up = os.path.relpath(f"{self.at}/victim", f"{base.ROOT}/mnt")
        for path in ("", None, b"x", ".", "..", "/", "//", "runs", TOP, base.ROOT, base.ROOT + "/", f"{base.ROOT}/", f"{base.ROOT}/.", f"{base.ROOT}/..", f"{base.ROOT}/mnt/..",
                     f"{base.ROOT}/mnt/{up}", f"{self.at}/victim", f"{base.ROOT}/link", f"{base.ROOT}/link/victim", f"{base.ROOT}-2", f"{base.ROOT}//mnt", f"{base.ROOT}/mnt/", f"/{base.ROOT}/mnt"):
            self.refused(base.gone, path)
        self.refused(base.gone, f"{self.at}/victim", self.at)  # which was not given
        self.assertTrue(os.path.exists(kept) and os.path.isdir(f"{base.ROOT}/mnt") and os.path.islink(f"{base.ROOT}/link"))

    def test_a_directory_that_was_given(self):
        given = base.given(f"{self.at}/a disk")
        kept = victim(f"{given}/notes"), victim(f"{given}/notes v3")
        for path in ("", given, f"{given}/..", f"{given}/x/../notes", f"{given}/../victim", f"{base.ROOT}/x"):
            self.refused(base.gone, path, given)
        victim(f"{given}/notes v2")
        base.gone(f"{given}/notes v2", given)
        self.assertEqual([os.path.exists(k) for k in kept] + [os.path.exists(f"{given}/notes v2")], [True, True, False])
        for path in ("", None, "relative", "..", "/", "/data", f"{self.at}/a/../b", f"{self.at}/"[:0]):
            self.refused(base.given, path)
        os.symlink(given, f"{self.at}/by-a-link")
        self.refused(base.given, f"{self.at}/by-a-link")

    def test_a_directory_without_the_mark(self):
        kept = victim(f"{self.at}/theirs/run"), victim(f"{self.at}/theirs")
        self.refused(base.given, f"{self.at}/theirs")
        self.refused(base.gone, f"{self.at}/theirs/run", f"{self.at}/theirs")
        self.assertFalse(os.path.exists(f"{self.at}/theirs/{base.MARK}"))
        for of, under in ((base.root(), None), (base.given(f"{self.at}/disk"), f"{self.at}/disk")):
            kept += victim(f"{of}/thing-of-{len(kept)}"),
            os.rename(f"{of}/{base.MARK}", f"{of}/elsewhere")
            try:
                self.refused(base.gone, os.path.dirname(kept[-1]), under)
            finally:
                os.rename(f"{of}/elsewhere", f"{of}/{base.MARK}")
            self.assertTrue(all(map(os.path.exists, kept)))
            base.gone(os.path.dirname(kept[-1]), under)
            self.assertFalse(os.path.exists(kept[-1]))
            kept = kept[:-1]
        handed(f"{self.at}/theirs")
        base.given(f"{self.at}/theirs")
        self.refused(base.make, "run", f"{self.at}/theirs")  # which has no mark of its own
        self.assertTrue(all(map(os.path.exists, kept)))

    def test_a_name(self):
        given = base.given(f"{self.at}/disk")
        for name in ("", None, ".", "..", "a/b", "../x", "/an/absolute/path", "a..b", "-x", "A", "a b", "x" * 101):
            for under in (None, given):
                for f in (base.place, base.make, base.remove):
                    self.refused(f, name, under)
        kept = victim(f"{given}/project")
        self.refused(base.make, "project", given)  # nothing says that it is the suite's
        self.refused(base.remove, "project", given)
        self.assertTrue(os.path.exists(kept))
        made = base.make("run", given)
        victim(made)
        self.assertEqual(os.listdir(base.make("run", given)), [base.MARK])
        base.remove("run", given)
        base.remove("run", given)  # which is not there
        self.assertFalse(os.path.exists(made))

    def test_the_root_is_the_suites_own(self):
        kept = victim(f"{self.at}/home/cases-table"), victim(f"{self.at}/home")
        code, said = drive("-c", "import base; base.make('cases-table')", root=f"{self.at}/home")
        self.assertNotEqual(code, 0)
        self.assertEqual([os.path.exists(k) for k in kept], [True, True], said)

    def test_a_run_of_the_same_name(self):
        path = base.make("held")
        kept = victim(path)
        code, said = drive("-c", "import base; base.make('held')")
        self.assertIn("another run", said)
        self.assertTrue(code and os.path.exists(kept))

    def test_only_one_file_removes_anything(self):
        """And nothing rests on an `assert`, of which there is none under `python3 -O`."""
        for path in glob.glob(f"{HERE}/*.py"):
            if os.path.basename(path).startswith("test_"):
                continue
            with open(path) as f:
                for n, line in enumerate(f, 1):
                    self.assertIsNone(re.match(r"\s*assert\b", line), f"{path}:{n}")
                    if path.endswith("/base.py"):
                        continue
                    self.assertIsNone(re.search(r"\brmtree|\bos\.(remove|unlink|rmdir|removedirs|truncate)\b|shutil\.move|\.unlink\(|\brm\b.*-[rf]|\btempfile\b", line), f"{path}:{n}")

    def test_a_lock_that_is_a_link(self):
        given = base.given(f"{self.at}/disk")
        kept = victim(f"{self.at}/notes")
        os.symlink(kept, f"{given}/.held-run")
        self.refused(base.make, "run", given)
        with open(kept) as f:
            self.assertEqual(f.read(), "somebody's\n")
        self.assertFalse(os.path.exists(f"{given}/run"))


class Databases(unittest.TestCase):
    def test_only_those_it_made(self):
        import catalog
        asked = []

        def ask(url, sql):
            asked.append(sql)
            return types.SimpleNamespace(returncode=0, stdout="", stderr="")
        was, catalog.ask = catalog.ask, ask
        catalog.LIST.append(f"{TOP}/databases")
        try:
            made = [catalog.database("postgres://somebody@127.0.0.1:1/postgres") for _ in range(2)]
            for name in ("catalog_0", "postgres", "", None, made[0], made[0]):
                catalog.drop(name)
            catalog.MADE.clear()  # as in the driver, whose workers made them
            catalog.drop_all("the server")
            catalog.drop_all("the server")
        finally:
            catalog.ask = was
        self.assertEqual(asked, [f"create database {made[0]}", f"create database {made[1]}", f"drop database {made[0]} with (force)", f"drop database {made[1]} with (force)"])
        self.assertTrue(all(re.fullmatch(r"siglake_fuzz_[0-9_]+", name) and len(name) < 64 for name in made))

    def test_after_a_kill(self):
        """The guard drops what a driver that was KILLed had made and not dropped, of its own run, and nothing else."""
        bin, said, listed = f"{TOP}/kill/bin", f"{TOP}/kill/psql.log", f"{TOP}/kill/databases"
        stand_in(f"{bin}/psql", f'echo "$*" >> "{said}"')
        open(listed, "w").close()
        p = subprocess.Popen([*PYTHON, "-c", KILLED, listed], cwd=HERE, env={**os.environ, "PATH": f"{bin}:{os.environ['PATH']}"}, stdout=subprocess.PIPE, text=True)
        try:
            made = p.stdout.readline().split()
            p.kill()  # by its own number
        finally:
            p.wait()
            p.stdout.close()
        self.assertEqual(len(made), 3)
        end, dropped = time.time() + 30, []
        while time.time() < end and len(dropped) < 3:
            with open(said) as f:
                dropped = [line.split(" -c drop database ")[1].split()[0] for line in f if " -c drop database " in line]
            time.sleep(0.2)
        time.sleep(1)
        with open(said) as f:
            dropped = [line.split(" -c drop database ")[1].split()[0] for line in f if " -c drop database " in line]
        self.assertEqual(dropped, [made[1], made[0], made[2]])


KILLED = """
import sys, time
import base, catalog
catalog.LIST.append(sys.argv[1])
server = "postgres://someone@127.0.0.1:1/postgres"
base.at_the_end({"databases": sys.argv[1], "server": server})
made = [catalog.database(server) for _ in range(3)]
catalog.drop(made[1])
with open(sys.argv[1], "a") as f:
    f.write("postgres\\nsiglake_fuzz_1_2_3_4\\ncatalog_0\\n")  # another run's, and nobody's that the suite made
print(" ".join(made), flush=True)
time.sleep(120)
"""


class Runs(unittest.TestCase):
    def test_a_run_that_is_not_its_own(self):
        stranger = subprocess.Popen(["sleep", "60"])
        try:
            time.sleep(0.1)
            for run in ("", "x", "1-5", f"{os.getpid()}", f"{os.getpid()}-1", f"{os.getpid()}-x", f"{stranger.pid}-{int(time.time())}", f"1-{int(time.time())}"):
                code, said = drive("-c", "import base; print('imported')", SIGLAKE_FUZZ_RUN=run)
                self.assertEqual(code, 2, f"{run!r}: {said}")
                self.assertTrue("SIGLAKE_FUZZ_RUN" in said and "imported" not in said, said)
        finally:
            stranger.kill()  # by its own number
            stranger.wait()
        for run in (base.RUN, f"{os.getpid()}-{int(time.time())}"):
            code, said = drive("-c", "import base; print(base.RUN)", SIGLAKE_FUZZ_RUN=run)
            self.assertEqual((code, said.strip()), (0, run))

    def test_a_night_after_another_run(self):
        """What is left of a run that has just ended, its guard last, is gone in a moment: a night begun then waits for it."""
        programs = f"{TOP}/after/programs"
        for name in ("siglake", "siglake-query"):
            stand_in(f"{programs}/{name}", "exit 0")
        env = {k: v for k, v in os.environ.items() if k != "SIGLAKE_FUZZ_RUN"}
        other = subprocess.Popen(["sleep", "3"], env={**env, "SIGLAKE_FUZZ_RUN": "1-1"})
        try:
            code, said = drive("night.py", programs, f"{TOP}/after/out", "--only", "three", "--minutes", "0.1")
        finally:
            other.wait()
        self.assertNotIn("another run", said)
        self.assertTrue(os.path.exists(f"{TOP}/after/out/three.log"), said[-400:])

    def test_a_night_beside_another_run(self):
        """A search of `decoders.py` is in no group and has its run in what it was started with; a driver a person started has neither, and holds
        a name of its own. A night begun beside either says so and begins nothing."""
        programs = f"{TOP}/beside/programs"
        for name in ("siglake", "siglake-query"):
            stand_in(f"{programs}/{name}", "exit 0")
        for n, (words, more) in enumerate(((["sleep", "60"], {"SIGLAKE_FUZZ_RUN": "1-1"}), ([*PYTHON, "-c", "import base, time; print('ready', flush=True); time.sleep(60)"], {}))):
            env = {k: v for k, v in os.environ.items() if k != "SIGLAKE_FUZZ_RUN"}
            other = subprocess.Popen(words, cwd=HERE, env={**env, **more}, stdout=subprocess.PIPE, text=True)
            try:
                if more:
                    time.sleep(0.5)
                else:
                    other.stdout.readline()
                code, said = drive("night.py", programs, f"{TOP}/beside/out-{n}", "--only", "three", "--minutes", "1")
            finally:
                other.kill()  # by its own number
                other.wait()
                other.stdout.close()
            self.assertEqual(code, 2, said[-400:])
            self.assertIn(str(other.pid), said)
            self.assertFalse(os.path.exists(f"{TOP}/beside/out-{n}/three.log"))


class Numbers(unittest.TestCase):
    """`test_ending.py` ends what is its own by number: a number used again by another process is neither its own nor ended."""

    def test_a_number_used_again(self):
        import socket
        import test_ending
        env = {k: v for k, v in os.environ.items() if k != "SIGLAKE_FUZZ_RUN"}
        other = subprocess.Popen([*PYTHON, "-c", "import base, time; print(base.RUN, flush=True); time.sleep(60)"], cwd=HERE, env=env, stdout=subprocess.PIPE, text=True)
        plain = subprocess.Popen(["sleep", "60"], env=env)  # nothing of this run in what it was started with
        named = socket.socket(socket.AF_UNIX)
        try:
            run = other.stdout.readline().strip()
            test_ending.OWN["began"][other.pid] = "1"  # a driver it began that had this number, at another time
            named.bind(f"\0siglake-fuzz-run-{base.RUN}-{plain.pid}-1")  # a name of this run's that says the sleep's number, of another time
            theirs = {}
            ours = test_ending.there(theirs)
            self.assertNotIn(other.pid, ours)
            self.assertNotIn(run, test_ending.OWN["runs"])
            self.assertIn(other.pid, theirs)
            self.assertNotIn(plain.pid, ours)
            test_ending.SEEN.update({other.pid: "1", plain.pid: "1"})
            test_ending.ended([other.pid, plain.pid])
            time.sleep(0.5)
            self.assertEqual((other.poll(), plain.poll()), (None, None))
            test_ending.SEEN[plain.pid] = base.processes()[plain.pid]["began"]
            test_ending.ended([plain.pid])
            self.assertEqual(plain.wait(10), -9)
        finally:
            named.close()
            for p in (other, plain):
                p.poll() is None and p.kill()  # by its own number
                p.wait()
            other.stdout.close()
            test_ending.OWN["began"].pop(other.pid, None)


@unittest.skipUnless(subprocess.run(["sudo", "-n", "true"], capture_output=True).returncode == 0, "no `sudo -n` here")
class Bounded(unittest.TestCase):
    def test_a_program_past_the_window(self):
        """A program in a group of its own ends at the end of a night's window, even if its night and the guard are gone."""
        os.environ["SIGLAKE_FUZZ_UNTIL"] = str(int(time.time()) + 3)
        try:
            program = base.Capped("bounded", ["sleep", "60"], "100M", f"{TOP}/bounded.log")
        finally:
            del os.environ["SIGLAKE_FUZZ_UNTIL"]
        try:
            program.process.wait(20)
        except subprocess.TimeoutExpired:
            pass
        finally:
            alive = program.alive()
            program.stop()
        self.assertFalse(alive, "it ran on past its window")


class Drivers(unittest.TestCase):
    """The drivers that work in a directory a person names, told the wrong one."""

    def setUp(self):
        self.at = tempfile.mkdtemp(dir=TOP)
        os.makedirs(base.ROOT, exist_ok=True)

    def test_slowfold(self):
        for name, slow, label, of in (("empty", "", "", "project"), ("up", "/sub", "..", "beside"), ("absolute", "", f"{self.at}/elsewhere", None), ("there", "", "project", "project")):
            at = f"{self.at}/{name}"
            kept = [victim(f"{at}{slow}/project"), victim(f"{at}/beside"), victim(f"{self.at}/elsewhere")]
            for _ in range(2):  # as a person has it, and handed to the suite
                code, said = drive("slowfold.py", "/nowhere", f"{self.at}/out", "--slow", at + slow, "--label", label)
                self.assertEqual([k for k in kept if not os.path.exists(k)], [], f"{name}: {said[-300:]}")
                self.assertNotEqual(code, 0)
                handed(at + slow)

    def test_stuck(self):
        mnt = f"{self.at}/mnt"
        kept = [victim(f"{self.at}/victim"), victim(f"{mnt}/slowfold"), victim(f"{mnt}/other")]
        for name, on, slow, table in (("up", mnt, f"{mnt}/../victim", f"{base.ROOT}/slowfold"), ("another's", mnt, f"{mnt}/slowfold", f"{base.ROOT}/slowfold"), ("itself", mnt, mnt + "/", f"{base.ROOT}/slowfold"),
                                      ("root", mnt, f"{mnt}/slowfold", base.ROOT), ("table", mnt, f"{mnt}/slowfold", f"{base.ROOT}/../mnt/other")):
            of = f"{self.at}/kept"
            for part in ("table/t/logs", "slow"):
                os.makedirs(f"{of}/{part}", exist_ok=True)
            with open(f"{of}/what.json", "w") as f:
                json.dump({"table": table, "slow": slow, "on": on, "flags": [], "limit": "3G"}, f)
            code, said = drive("stuck.py", of, "starts", "/nowhere", "--slow", handed(mnt))
            self.assertEqual([k for k in kept if not os.path.exists(k)], [], f"{name}: {said[-300:]}")
            self.assertNotEqual(code, 0)

    def test_decoders(self):
        """A stand-in for libFuzzer ends on an input, says its path, and has it where it was told to: the path has a space in it, and a file stands at what is before that."""
        fake = f"{self.at}/fake"
        with open(fake, "w") as f:
            f.write(f"#!{sys.executable}\n" + FAKE)
        os.chmod(fake, 0o755)
        kept = victim(f"{self.at}/with")
        with open(f"{self.at}/with/notes", "w") as f:
            f.write("somebody's notes\n")
        out = f"{self.at}/with/notes v2"
        code, said = drive("decoders.py", fake, out, "--minutes", "0.05", "--targets", "tally", "--processes", "1")
        self.assertTrue(os.path.exists(kept) and os.path.exists(f"{self.at}/with/notes"), said[-600:])
        with open(f"{out}/decoders.json") as f:
            found = [x for x in json.load(f) if "a stand-in" in x["group"]]
        self.assertEqual(len(found), 1, said[-600:])
        self.assertIn(b"the input it ended on".hex(), json.dumps(found))
        self.assertFalse(glob.glob(glob.escape(out) + "/*/crash-*"))


FAKE = '''import sys, time
said = dict(x[1:].split("=", 1) for x in sys.argv[1:] if x.startswith("-"))
print("#7\\tDONE cov: 3")
if "minimize_crash" in said:
    sys.exit(1)
path = said["artifact_prefix"] + "crash-" + "0" * 40
with open(path, "wb") as f:
    f.write(b"the input it ended on")
time.sleep(0.5)
print("thread '<unnamed>' panicked at src/tally.rs:1:1:\\na stand-in\\nartifact_prefix='x'; Test unit written to " + path)
sys.exit(77)
'''


if __name__ == "__main__":
    unittest.main()
