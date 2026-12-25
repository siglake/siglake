"""What every driver here stands on: a run's directory, a program under a limit of memory, a reader that is asked, a server that is sent to,
and what was found written down once.

Runs on Linux with cgroups of version 2 and `sudo` for `systemd-run`, and needs nothing but Python 3.9."""
import atexit
import collections
import copy
import ctypes
import fcntl
import http.client
import json
import os
import queue
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time

GIB = 1 << 30
LIBC = ctypes.CDLL(None)


class Refused(SystemExit):
    """A path or a name that this suite does not make, empty or remove."""


def _root():
    """The one directory runs are made under: absolute, no link, and at least two names deep."""
    root = os.environ.get("SIGLAKE_FUZZ_ROOT") or "/tmp/siglake-fuzz"
    if not re.fullmatch(r"(/[A-Za-z0-9._-]+){2,}", root) or ".." in root or os.path.realpath(root) != root:
        raise Refused(f"SIGLAKE_FUZZ_ROOT is {root!r}: it has to be an absolute path of two names or more, with no link in it")
    return root


ROOT = _root()
MARK = ".siglake-fuzz"  # a file in ROOT and in every directory made here: what does not have it is somebody else's
GIVEN = set()  # directories besides ROOT that a person named for this run to work in
HELD = {}  # the runs' directories that are this process's, each by a lock that ends with it


def _plain(path):
    """Whether it is the whole path of one thing, by which nothing else can be meant: absolute, no `..`, no link on the way or at its end."""
    return isinstance(path, str) and path.startswith("/") and not path.startswith("//") and "\0" not in path and os.path.normpath(path) == path and os.path.realpath(path) == path


def gone(path, under=None):
    """The only place in this suite that removes a file or a directory. It has to lie below ROOT, or below `under`, a directory this run was
    given (`given`), and that one has to have the mark of the suite; everything else ends the run, and nothing is removed."""
    under = ROOT if under is None else under
    if under != ROOT and under not in GIVEN:
        raise Refused(f"{under!r} is not a directory this run was given: nothing removed")
    if not _plain(path) or not _plain(under) or path == under or os.path.commonpath([path, under]) != under:
        raise Refused(f"{path!r} is not a plain path below {under!r}: nothing removed")
    if not _marked(under):
        raise Refused(f"{under} is not the suite's own, for there is no {MARK} in it: nothing removed")
    if os.path.isdir(path):
        shutil.rmtree(path)
    elif os.path.lexists(path):
        os.remove(path)


def given(path):
    """A directory a person named for this run to work in, made if it is not there. It is the suite's own from then on, as ROOT is: beside things
    of a person's a file of theirs that has one of the suite's names would be written over."""
    path = path.rstrip("/") if isinstance(path, str) else path
    if not _plain(path) or path.count("/") < 2:
        raise Refused(f"{path!r} has to be an absolute path of two names or more, with no link in it: nothing made, nothing removed")
    _claim(path, path)
    GIVEN.add(path)
    return path


def _marked(path):
    return os.path.isfile(f"{path}/{MARK}")


def _claim(path, words):
    """Make a directory the suite's own, unless it has things in it and no mark: then it is somebody else's, until that one says otherwise."""
    if not _marked(path):
        if os.path.isdir(path) and os.listdir(path):
            raise Refused(f"{words} has things in it and was not made by this suite: name a directory that is empty or not there yet, or put a file {MARK} in it, by which it is the suite's to write in and to empty. Nothing made, nothing removed")
        os.makedirs(path, exist_ok=True)
        _mark(path)


def _mark(path):
    with open(f"{path}/{MARK}", "w") as f:
        f.write("Made by the fuzzing suite of Siglake, which may empty or remove this directory at any time.\n")


def place(name, under=None):
    """The path of the run called `name`, a plain word straight under ROOT or a directory given. Anything else ends the program."""
    if not isinstance(name, str) or not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,99}", name) or ".." in name:
        raise Refused(f"no run is called {name!r}: nothing made, nothing removed")
    path = f"{under or ROOT}/{name}"
    if os.path.islink(path) or os.path.realpath(path) != path:
        raise Refused(f"{path} leads elsewhere: nothing made, nothing removed")
    return path


def remove(name, under=None):
    """Remove the directory of a run, if it is one: it has the mark that `make` puts there."""
    path = place(name, under)
    if os.path.lexists(path):
        if not _marked(path):
            raise Refused(f"{path} was not made by this suite, which leaves {MARK} in what is its own: nothing removed")
        gone(path, under)


def root():
    """ROOT, made if it is not there."""
    _claim(ROOT, f"SIGLAKE_FUZZ_ROOT is {ROOT}, which")
    return ROOT


def hold(name, under=None):
    """The name of a run is this process's and its workers' alone until they are no more. The path it stands for."""
    path = place(name, under)
    root()
    if path not in HELD:
        try:  # neither emptied nor followed where it is a link: a person's file of that name stays as it is
            lock = os.open(f"{under or ROOT}/.held-{name}", os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o644)
        except OSError as e:
            raise Refused(f"{under or ROOT}/.held-{name} cannot be the lock of a run ({e.strerror}): nothing made, nothing removed") from None
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(lock)
            raise Refused(f"another run is using {path}: nothing made, nothing removed") from None
        HELD[path] = lock
    return path


def make(name, under=None):
    """The directory of a run, empty."""
    path = hold(name, under)
    remove(name, under)
    os.makedirs(path)
    _mark(path)
    return path


SLICE = "/sys/fs/cgroup/system.slice"


def _began(pid):
    """When a process began, in seconds since 1970; None where it is not there."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            ticks = int(f.read().rpartition(")")[2].split()[19])
        with open("/proc/stat") as f:
            boot = next(int(line.split()[1]) for line in f if line.startswith("btime "))
    except (OSError, ValueError, IndexError, StopIteration):
        return None
    return boot + ticks / os.sysconf("SC_CLK_TCK")


def _ancestors():
    """This process and those it comes from, but the first of the machine."""
    out, up = set(), os.getpid()
    while up > 1 and up not in out:
        out.add(up)
        try:
            with open(f"/proc/{up}/stat") as f:
                up = int(f.read().rpartition(")")[2].split()[1])
        except (OSError, ValueError, IndexError):
            break
    return out


def _run():
    """The run this process is of: in the name of every group, a night's for all its steps. One that is given has to be PID-SECONDS of this process
    or of one it comes from, begun by SECONDS: one that is empty, or another run's, would name groups that are not this run's, and a sweep
    after a KILL would miss them, or end another run's."""
    given = os.environ.get("SIGLAKE_FUZZ_RUN")
    if given is None:
        return os.environ.setdefault("SIGLAKE_FUZZ_RUN", f"{os.getpid()}-{int(time.time())}")
    of = re.fullmatch(r"([1-9][0-9]*)-([0-9]{1,12})", given)
    if of and __name__ == "__main__":  # `guard`, whose driver may be gone already
        return given
    pid, at = (int(of.group(1)), int(of.group(2))) if of else (0, 0)
    began = _began(pid) if pid in _ancestors() else None
    if began is None or began > at + 2:
        print(f"SIGLAKE_FUZZ_RUN is {given!r}, which is not of this run: only the suite sets it, as PID-SECONDS of a process that this one comes "
              f"from. Start a run without it. Nothing was begun", file=sys.stderr, flush=True)
        raise SystemExit(2)
    return given


RUN = _run()


def _named():
    """A name of this process's own, `@siglake-fuzz-run-RUN-PID-BEGAN` in /proc/net/unix, there while it is: see `runs`. BEGAN is when the
    process began, in the kernel's ticks, so that a number used again by another process is not taken for this one."""
    named = socket.socket(socket.AF_UNIX)
    try:
        with open("/proc/self/stat") as f:
            began = f.read().rpartition(")")[2].split()[19]
        named.bind(f"\0siglake-fuzz-run-{RUN}-{os.getpid()}-{began}")
    except (OSError, IndexError):
        pass
    return named


NAMED = _named()


class Over(RuntimeError):
    """This run is ending: nothing more is started."""


STARTING = threading.RLock()
ENDING = threading.Event()


def started(command, follow=False, **more):
    """`subprocess.Popen`, unless this run is ending. To `follow` is to be told to end when this process is no more, for which `_forked` sees."""
    with STARTING:
        if ENDING.is_set():
            raise Over("this run is ending")
        return subprocess.Popen(command, **more, **({"preexec_fn": lambda: None} if follow else {}))


class Capped:
    """A program in a control group of its own: a limit of memory, no swap, so that a kill is a kill."""

    running = set()  # stopped when the driver ends, however it ends
    made = 0  # a group's name is used once: the last of the same name may still be on its way out

    def __init__(self, name, command, limit, log, env=None):
        with STARTING:
            guard()
            Capped.made += 1
            self.unit = f"siglake-fuzz-{RUN}-{os.getpid()}-{Capped.made}-{name}.scope"
        self.group = f"{SLICE}/{self.unit}"
        self.log = log
        keep = [f"--setenv={k}={v}" for k, v in (env or {}).items()]
        if re.fullmatch(r"[0-9]{1,12}", until := os.environ.get("SIGLAKE_FUZZ_UNTIL", "")):  # a night's: what it and its guard leave is ended then
            keep += ["-p", f"RuntimeMaxSec={max(1, int(until) - int(time.time()))}"]
        if os.environ.get("SIGLAKE_FUZZ_WRITE_MB"):  # a slower disk: no more than so many megabytes a second written by the group
            keep += ["-p", f"IOWriteBandwidthMax={os.environ.get('SIGLAKE_FUZZ_WRITE_ON', ROOT)} {os.environ['SIGLAKE_FUZZ_WRITE_MB']}M"]
        with open(log, "ab") as out:
            self.process = started(
                ["sudo", "-n", "systemd-run", "--scope", "--quiet", "--collect", f"--unit={self.unit}", "-p", f"MemoryMax={limit}", "-p", "MemorySwapMax=0", f"--uid={os.getuid()}", *keep, *command],
                stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
        self.pid = None
        Capped.running.add(self)

    def _read(self, name):
        try:
            with open(f"{self.group}/{name}") as f:
                return f.read()
        except OSError:
            return ""

    def find(self):
        """The program's own process, once it runs in the group."""
        for pid in self._read("cgroup.procs").split():
            try:
                if "systemd-run" not in os.readlink(f"/proc/{pid}/exe"):
                    self.pid = int(pid)
                    return self.pid
            except OSError:
                pass
        return None

    def alive(self):
        return self.process.poll() is None

    def how(self):
        """How it ended: a signal's name, or a status."""
        code = self.process.wait()
        if code < 0 or code > 128:
            return signal.Signals(-code if code < 0 else code - 128).name
        return f"status {code}"

    def cpu(self):
        """Seconds of processor time so far, of all its threads."""
        found = re.match(r"usage_usec (\d+)", self._read("cpu.stat"))
        return int(found.group(1)) / 1e6 if found else None

    def forget_peak(self):
        try:
            with open(f"/proc/{self.pid}/clear_refs", "w") as f:
                f.write("5")
        except OSError:
            pass

    def peak(self):
        """The most it was resident since `forget_peak`, in bytes."""
        try:
            with open(f"/proc/{self.pid}/status") as f:
                return next(int(line.split()[1]) * 1024 for line in f if line.startswith("VmHWM"))
        except (OSError, StopIteration):
            return None

    def signal(self, which):
        if self.pid or self.find():
            try:
                os.kill(self.pid, which)
            except ProcessLookupError:
                pass

    def stop(self):
        Capped.running.discard(self)
        if self.alive():
            self.signal(signal.SIGKILL)
        try:
            self.process.wait(10)
        except subprocess.TimeoutExpired:
            subprocess.run(["sudo", "-n", "systemctl", "kill", "-s", "KILL", self.unit], stderr=subprocess.DEVNULL)
            self.process.wait()

    def said(self, words=("panicked", "overflow", "Error", "error", "Failed", "failed"), most=200):
        """The first line of its log that sounds like trouble."""
        try:
            with open(self.log, errors="replace") as f:
                return next((line.strip()[:most] for line in f if any(w in line for w in words)), "")
        except OSError:
            return ""


def get(port, path, timeout=3):
    try:
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
        c.request("GET", path)
        r = c.getresponse()
        body = r.read().decode(errors="replace")
        c.close()
        return body if r.status == 200 else None
    except (OSError, http.client.HTTPException):
        return None


def processes():
    """Every process: its parent, when it began, and whether it is over and only not yet asked after."""
    out = {}
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open(f"/proc/{pid}/stat") as f:
                of = f.read().rpartition(")")[2].split()
            out[int(pid)] = {"over": of[0] == "Z", "parent": int(of[1]), "began": of[19]}
        except (OSError, IndexError):
            pass
    return out


def groups(prefix):
    """The groups whose names begin so, each with its processes; one without any is on its way out."""
    out = {}
    for name in os.listdir(SLICE) if os.path.isdir(SLICE) else ():
        if name.startswith(prefix) and name.endswith(".scope"):
            try:
                with open(f"{SLICE}/{name}/cgroup.procs") as f:
                    if of := [int(pid) for pid in f.read().split()]:
                        out[name] = of
            except OSError:
                pass
    return out


def runs():
    """Every process of this suite on the machine, by the run it is of, and where that was seen: in the group it is in, in a name it holds, as
    every process that takes `base` in does, or in what it was started with, as the searches of `decoders.py` are."""
    out = {}
    for name, pids in groups("siglake-fuzz-").items():
        of = re.match(r"siglake-fuzz-(\d+-\d+)-", name)
        out.update((pid, (of.group(1) if of else name, name)) for pid in pids)
    try:
        with open("/proc/net/unix") as f:
            names = [line.split()[-1] for line in f if line.rstrip().split()[-1:] and line.split()[-1].startswith("@siglake-fuzz-run-")]
    except OSError:
        names = []
    now = processes()
    for name in names:  # a name is a process's while that number began when the name says: else the number is another's now
        if (of := re.fullmatch(r"@siglake-fuzz-run-(\d+-\d+)-(\d+)-(\d+)", name)) and now.get(int(of.group(2)), {}).get("began") == of.group(3):
            out.setdefault(int(of.group(2)), (of.group(1), name[1:]))
    for pid, x in now.items():
        if pid in out or x["over"]:
            continue
        try:
            with open(f"/proc/{pid}/environ", "rb") as f:
                run = next((w.split(b"=", 1)[1].decode(errors="replace") for w in f.read().split(b"\0") if w.startswith(b"SIGLAKE_FUZZ_RUN=")), None)
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                words = f.read().replace(b"\0", b" ").decode(errors="replace")[:120]
        except OSError:
            continue
        if run is not None:
            out[pid] = (run, words)
    return out


def others(own=(), wait=0, groups_too=False):
    """The processes of other runs of this suite: of a run that is neither this one, nor of `own`, nor that of a process this one comes from, as
    a test that begins a night is; with `groups_too`, every process of the suite's groups as well. Each with its run and where it was seen.
    Those that are still there after `wait` seconds: a run that has just ended takes a moment to be gone, its guard last."""
    end = time.time() + wait
    while True:
        seen, up = runs(), _ancestors()
        ours = {RUN, *own} | {seen[pid][0] for pid in up if pid in seen}
        left = {pid: f"{run}: {where}" for pid, (run, where) in seen.items() if (run not in ours or groups_too and where.endswith(".scope")) and pid not in up}
        if not left or time.time() >= end:
            return left
        time.sleep(0.5)


def swept(prefix=None, tree=None, most=30):
    """End every process of the groups whose names begin so, and the process `tree` with all that come from it, but not this one: each by its own
    number, until none has been there for a moment. What is still there after `most` seconds."""
    known, quiet, end = {}, 0, time.time() + most
    while True:
        now = processes()
        here = {p for p, began in known.items() if p in now and now[p]["began"] == began and not now[p]["over"]}
        more = here | ({tree} & set(now))
        while more:  # one whose parent was ended has another now, so each is followed from where it was seen
            known.update((p, now[p]["began"]) for p in more if p not in known)
            here |= {p for p in more if not now[p]["over"]}
            more = {p for p, x in now.items() if x["parent"] in more and p not in known}
        here |= {p for of in (groups(prefix) if prefix else {}).values() for p in of}
        here -= {os.getpid(), OWN["guard"] and OWN["guard"].pid}
        quiet = 0 if here else quiet + 1
        if quiet == 3 or time.time() > end:
            return sorted(here)
        for pid in here:
            try:
                os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):  # `sudo`, which ends with what it started
                pass
        time.sleep(0.05)


MAIN = os.getpid()  # the driver, from which its workers are forked
OWN = {"pid": MAIN, "guard": None}
LAST = []  # what else a process does when it is told to end


def mine():
    """What the names of this process's groups begin with; of a driver that a person started, its workers' too."""
    return f"siglake-fuzz-{RUN}-" + ("" if RUN.startswith(f"{os.getpid()}-") else f"{os.getpid()}-")


def guard():
    """A process of its own that waits for this one to be gone, by whatever way, and then ends what is left of its groups."""
    if OWN["guard"] is None:
        OWN["guard"] = subprocess.Popen([sys.executable, os.path.abspath(__file__), mine()], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
                                        env={**os.environ, "SIGLAKE_FUZZ_RUN": RUN})  # of this run, though a test that begins runs of their own has it out of its environment


def at_the_end(told):
    """Something the guard is to do once this process and its workers are gone, however they end (`_after`)."""
    guard()
    OWN["guard"].stdin.write((json.dumps(told) + "\n").encode())
    OWN["guard"].stdin.flush()


def _after(told):
    """What a guard does that its driver told it: drop the databases of `catalog.py` that this run made and had not dropped, by the names the
    suite gives them alone, on 127.0.0.1 alone, as the list the driver's workers wrote has them."""
    server, path = told.get("server"), told.get("databases")
    if not isinstance(server, str) or not re.fullmatch(r"postgres://\w+@127\.0\.0\.1:\d+/postgres", server) or not _plain(path):
        return
    with open(path) as f:
        names = f.read().split()
    own = "siglake_fuzz_" + RUN.replace("-", "_") + r"_\d+_\d+"
    for name in dict.fromkeys(names):
        if re.fullmatch(own, name) and "-" + name not in names:
            subprocess.run(["psql", "-X", "-At", server, "-c", f"drop database {name} with (force)"], stdin=subprocess.DEVNULL, capture_output=True, timeout=120)


def adopt():
    """What a program started here leaves behind when it is ended is this process's from then on, and not the first process's."""
    LIBC.prctl(36, 1)  # PR_SET_CHILD_SUBREAPER


def leave(number, _=None):
    """A run that is told to end takes with it all that it started: a reader left behind keeps its port, and may plan a question for days. The
    threads that ask would each start another, so nothing is started any more, and none of them is waited for."""
    ENDING.set()
    for which in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(which, signal.SIG_IGN)
    for last in LAST:
        try:
            last()
        except Exception as e:
            print(f"at the end: {e!r}", file=sys.stderr)
    if left := swept(mine(), os.getpid()):
        print(f"these processes could not be ended: {left}", file=sys.stderr)
    REPLIES.write()
    try:
        sys.stdout.flush()
        sys.stderr.flush()
    except (OSError, RuntimeError):
        pass
    os._exit(128 + number)


@atexit.register
def stop_all():
    ENDING.set()
    for program in list(Capped.running):
        program.stop()
    swept(mine())  # those of a worker that was killed


def _forked():
    """In a worker: nothing that runs is its own yet, what the terminal says is its parent's to hear, and it is told to end when its parent is no
    more. It holds a name of its own."""
    global STARTING, NAMED
    NAMED.close()  # its parent's, which it holds no longer
    NAMED = _named()
    parent, OWN["pid"], OWN["guard"] = OWN["pid"], os.getpid(), None
    Capped.running, STARTING = set(), threading.RLock()
    LAST.clear()
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGHUP, signal.SIG_IGN)
    LIBC.prctl(1, signal.SIGTERM)  # PR_SET_PDEATHSIG, which a program that is started in its place keeps
    if os.getppid() != parent:
        os._exit(1)


os.register_at_fork(after_in_child=_forked)
if threading.current_thread() is threading.main_thread():
    signal.signal(signal.SIGTERM, leave)
    for which in (signal.SIGINT, signal.SIGHUP):
        if signal.getsignal(which) != signal.SIG_IGN:  # as `nohup` has it, and a shell for what runs behind it
            signal.signal(which, leave)
threading.excepthook = lambda of, then=threading.excepthook: None if ENDING.is_set() else then(of)


def free(port):
    """Nothing listens there: what answers at `port` afterwards is the program started next."""
    s = socket.socket()
    try:
        return s.connect_ex(("127.0.0.1", port)) != 0
    finally:
        s.close()


def up(program, port, path, most=30):
    """Wait until `path` answers. False where the program ended first, or time did."""
    end = time.time() + most
    while time.time() < end and program.alive():
        if get(port, path) is not None and program.find():
            return True
        time.sleep(0.004)
    return False


class Replies:
    """How each question and each request was answered, by status and by the words of a refusal without its names and numbers. Kept only where
    SIGLAKE_FUZZ_REPLIES names a directory: a file for each process there, so that a run that found nothing can still say what it was told."""

    def __init__(self):
        self.where, self.lock, self.pid = os.environ.get("SIGLAKE_FUZZ_REPLIES"), threading.Lock(), None
        atexit.register(self.write)

    def add(self, who, status, body=b""):
        if not self.where:
            return
        words = ""
        if status != 200:
            said = body.decode(errors="replace") if isinstance(body, bytes) else body
            m = re.match(r'\{"(?:error|message)":\s*"((?:[^"\\]|\\.)*)', said)
            said = re.sub(r"[^\s\"']+\.(?:puffin|parquet|avro|ktp|json|zst|wal)\b|\w+://[^\s\"']+", "FILE", m.group(1) if m else said)
            words = re.sub(r"\s+", " ", re.sub(r"'[^']*'?|`[^`]*`?|\\?\"[^\"]*\"?", "_", said))
            words = re.sub(r"\d[\d.,]*", "..", words)[:70 if status == 400 else 160]
        with self.lock:
            if self.pid != os.getpid():  # a process of its own begins at nought
                self.pid, self.seen, self.at = os.getpid(), collections.Counter(), 0
            key = (who, str(status), words)
            if key not in self.seen and len(self.seen) > 2000:
                key = (who, str(status), "others")
            self.seen[key] += 1
            # A worker may be ended without a word, so what it knows is written as it goes.
            if time.time() - self.at < 0.5 and not (status not in (200, 400) and self.seen[key] == 1):
                return
            self._write()

    def write(self):
        if self.where and self.pid == os.getpid() and self.lock.acquire(timeout=1):  # at an end told of, the thread that holds it may be the one that waits
            try:
                self._write()
            finally:
                self.lock.release()

    def _write(self):
        self.at = time.time()
        with open(f"{self.where}/{self.pid}.new", "w") as f:
            json.dump([[*key, n] for key, n in self.seen.items()], f)
        os.replace(f"{self.where}/{self.pid}.new", f"{self.where}/{self.pid}.json")


REPLIES = Replies()


Answer = collections.namedtuple("Answer", "status seconds cpu peak body")


class Reader:
    """`siglake-query serve` over the tables given, asked one question at a time."""

    def __init__(self, programs, name, port, tables, limit="4G", flags=(), log=None, env=None):
        self.env = env
        self.args = (programs, name, port, tables, limit, tuple(flags), log)
        self.starts = 0
        self.start()

    def start(self):
        programs, name, port, tables, limit, flags, log = self.args
        self.port = port
        self.starts += 1
        self.link = None
        if not free(port):
            raise RuntimeError(f"something listens at port {port} already")
        self.program = Capped(f"{name}-{self.starts}", [f"{programs}/siglake-query", "serve", "--listen", f"127.0.0.1:{port}", *[w for t, url in tables.items() for w in ("--table", f"{t}={url}")], *flags], limit, log or f"{ROOT}/{name}.log", self.env)
        if not up(self.program, port, "/metrics"):
            raise RuntimeError(f"the reader did not start: {self.program.said()}")

    def again(self):
        self.program.stop()
        self.start()

    def beside(self):
        """Another asker of the same reader, with a link of its own. Its answers' processor time and peak are those of all who ask."""
        other = copy.copy(self)
        other.link = None
        return other

    def stop(self):
        self.program.stop()

    def ask(self, sql, seconds=10, accept=None, whole=False):
        """Status is the reply's, or ENDED, CUT, TIMEOUT. `seconds` is the time the question is given, and is told the reader."""
        answer = self._ask(sql, seconds, accept, whole)
        REPLIES.add("question", answer.status, answer.body)
        return answer

    def _ask(self, sql, seconds=10, accept=None, whole=False):
        program = self.program
        program.forget_peak()
        cpu, at = program.cpu(), time.time()
        try:
            if self.link is None:
                self.link = http.client.HTTPConnection("127.0.0.1", self.port, timeout=seconds + 5)
            self.link.timeout = seconds + 5
            if self.link.sock:
                self.link.sock.settimeout(seconds + 5)
            headers = {"content-type": "application/json"}
            if accept:
                headers["accept"] = accept
            self.link.request("POST", "/api/v1/sql", json.dumps({"query": sql, "timeout_ms": int(seconds * 1000)}), headers)
            reply = self.link.getresponse()
            body = reply.read() if whole else self._some(reply)
            status = reply.status
        except (socket.timeout, TimeoutError):
            status, body, self.link = "TIMEOUT", b"", None
        except (OSError, http.client.HTTPException) as e:
            self.link = None
            end = time.time() + 0.5
            while program.alive() and time.time() < end:
                time.sleep(0.01)
            status, body = ("CUT" if program.alive() else "ENDED"), repr(e).encode()
        took = time.time() - at
        if not program.alive():
            return Answer("ENDED", took, None, None, (program.how() + ": " + program.said()).encode())
        after = program.cpu()
        return Answer(status, took, None if None in (cpu, after) else after - cpu, program.peak(), body)

    def _some(self, reply, most=4096):
        """The reply's beginning; the rest is read and let go."""
        body = reply.read(most)
        while reply.read(1 << 20):
            pass
        return body

    def busy(self, wait=0.5, over=1.5):
        """Processors in use by a reader nobody asks anything."""
        time.sleep(wait)
        a, at = self.program.cpu(), time.time()
        time.sleep(over)
        b = self.program.cpu()
        return None if None in (a, b) else (b - a) / (time.time() - at)


class Server:
    """`siglake ingest` with a table of its own on the disk."""

    def __init__(self, programs, name, port, run, limit="3G", flags=(), workers=1, shape=None, env=None, within=()):
        self.env, self.within = env, list(within)  # a command that ends by running what follows it, in the same process
        self.args = (programs, name, port, run, limit, tuple(flags), workers, shape)
        self.table = f"file://{run}/t/logs"
        self.port = port
        self.starts = 0

    def start(self, most=30):
        programs, name, port, run, limit, flags, workers, shape = self.args
        self.starts += 1
        if not free(port):
            raise RuntimeError(f"something listens at port {port} already")
        self.program = Capped(f"{name}-{self.starts}", [*self.within, f"{programs}/siglake", "ingest", "--sink", self.table, "--wal-dir", f"{run}/wal", "--listen", f"127.0.0.1:{port}", "--workers", str(workers), "--ingest-threads", str(workers), *(["--shape", shape] if shape else []), *flags], limit, f"{run}/server.log", self.env)
        return up(self.program, port, "/healthz", most)

    def send(self, *what, **more):
        """The reply's status, or CUT, ENDED, TIMEOUT, and the beginning of what was said."""
        status, said = self._send(*what, **more)
        REPLIES.add("request", status, said)
        return status, said

    def _send(self, body, headers=None, path="/v1/logs", timeout=60, chunks=None):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try:
            c.request("POST", path, iter(chunks) if chunks else body, {"content-type": "application/x-protobuf", **(headers or {})}, encode_chunked=bool(chunks))
            r = c.getresponse()
            said = r.read(4096)
            return r.status, said
        except (socket.timeout, TimeoutError):
            return "TIMEOUT", b""
        except (OSError, http.client.HTTPException) as e:
            end = time.time() + 0.5
            while self.program.alive() and time.time() < end:
                time.sleep(0.01)
            return ("CUT" if self.program.alive() else "ENDED"), repr(e).encode()
        finally:
            c.close()

    def metric(self, name):
        for line in (get(self.port, "/metrics") or "").splitlines():
            if line.startswith(name + " "):
                return float(line.split()[1])
        return None

    def committed(self, rows, most=40, at_work=0):
        """Wait until `rows` are committed. What was committed, or None where the server ended. Past `most` seconds it is waited for as long
        as it has work, a processor's half of the last five seconds, and `at_work` seconds at the longest: rows that come late are not lost."""
        started = seen = time.time()
        have, spent = 0, 0
        while True:
            if not self.program.alive():
                return None
            have, now = self.metric("siglake_rows_committed") or have, time.time()
            if have >= rows or now > started + most + at_work:
                return int(have)
            if now > seen + 5:
                used = self.program.cpu() or 0
                if now > started + most and used - spent < (now - seen) / 2:
                    return int(have)
                seen, spent = now, used
            time.sleep(0.03)

    def stop(self):
        self.program.stop()


class Found:
    """What a run found, by the kind of fault: every one a line, the smallest of each kind a file that can be asked again."""

    def __init__(self, out, target, allowed=None):
        self.out, self.target = out, target
        allowed = allowed or globals()["allowed"](os.environ.get("SIGLAKE_FUZZ_ALLOWED"))
        self.allowed = [a for a in (allowed or []) if a.get("target") in (None, target)]
        self.groups, self.broken = {}, []
        self.lines = open(f"{out}/{target}.jsonl", "a")

    def is_allowed(self, group):
        return next((a["name"] for a in self.allowed if re.search(a["group"], group)), None)

    def add(self, group, size, what, text):
        """`group` names the kind of fault, `size` orders the reproducers of one, `text` is the reproducer (bytes or str)."""
        kept = {"text": text} if isinstance(text, str) and len(text) < 4096 else {}  # so that each can be asked again, and not the smallest alone
        self.lines.write(json.dumps({"group": group, "allowed": self.is_allowed(group), "size": size, **what, **kept}) + "\n")
        self.lines.flush()
        have = self.groups.get(group)
        if have is None or size < have[0]:
            self.groups[group] = (size, what, text, 1 + (have[3] if have else 0))
        else:
            self.groups[group] = have[:3] + (have[3] + 1,)

    def broke(self, words):
        """A case that could not be run: nothing is known of it."""
        self.broken.append(words)

    def end(self, ran, nothing="nothing was asked or sent"):
        """How a driver ends, once it has told what it did: with 2 where a case could not be run, or none was, whatever the others found; with 1
        where something was found that is not of the allowed list; with 0 otherwise. `night.py` goes by it."""
        rows = self.write()
        if self.broken or not ran:
            print(f"{len(self.broken)} could not be run, the first: {self.broken[0]}" if self.broken else nothing, file=sys.stderr, flush=True)
            code = 2
        else:
            code = 1 if any(not x["allowed"] for x in rows) else 0
        # Python ends with 1 too, on an error nobody caught: what the driver says here is how the night tells the one from the other.
        with open(f"{self.out}/{self.target}.ended", "w") as f:
            json.dump({"status": code, "pid": os.getpid()}, f)
        raise SystemExit(code)

    def write(self):
        """One directory for each kind, and the table of them all."""
        rows, slugs = [], collections.Counter()
        for group, (size, what, text, times) in sorted(self.groups.items()):
            slug = re.sub(r"[^a-z0-9]+", "-", group.lower()).strip("-")[:80]
            slugs[slug] += 1  # two kinds may differ by their signs alone
            where = f"{self.out}/{self.target}-{slug}" + (f"-{slugs[slug]}" if slugs[slug] > 1 else "")
            os.makedirs(where, exist_ok=True)
            with open(f"{where}/input", "wb") as f:
                f.write(text.encode() if isinstance(text, str) else text)
            with open(f"{where}/found.json", "w") as f:
                json.dump({"group": group, "times": times, "allowed": self.is_allowed(group), **what}, f, indent=1)
            rows.append({"group": group, "times": times, "size": size, "allowed": self.is_allowed(group), **what})
        with open(f"{self.out}/{self.target}.json", "w") as f:
            json.dump(rows, f, indent=1)
        return rows


WORKER_GONE = 4  # how a driver ends whose worker is no more, whatever it found before: `night.py` goes by it


def heard(done, crew):
    """The next thing a worker tells. A worker that is no more tells nothing, and its driver would wait for it for ever."""
    while True:
        gone = [x for x in crew if not x.is_alive()]
        try:
            return done.get(timeout=2)
        except queue.Empty:
            if gone:
                print(f"{len(gone)} of the {len(crew)} workers ended ({', '.join(str(x.exitcode) for x in gone)}): this run did not do what it should", file=sys.stderr, flush=True)
                raise SystemExit(WORKER_GONE) from None


def allowed(path):
    if not path:
        return []
    with open(path) as f:
        return json.load(f)


if __name__ == "__main__":  # `guard`
    for which in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(which, signal.SIG_IGN)
    told = sys.stdin.buffer.read()
    for _ in range(2):  # one that was just started may not have a group yet
        swept(sys.argv[1])
        time.sleep(1)
    for line in told.splitlines():
        try:
            _after(json.loads(line))
        except (ValueError, OSError, subprocess.SubprocessError):
            pass
    os._exit(0)
