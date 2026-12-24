"""What every driver here stands on: a run's directory, a program under a limit of memory, a reader that is asked, a server that is sent to,
and what was found written down once.

Runs on Linux with cgroups of version 2 and `sudo` for `systemd-run`, and needs nothing but Python 3.9."""
import atexit
import collections
import copy
import http.client
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import threading
import time

GIB = 1 << 30


def _root():
    """The one directory runs are made under: absolute, no link, and at least two names deep."""
    root = os.environ.get("SIGLAKE_FUZZ_ROOT") or "/tmp/siglake-fuzz"
    if not re.fullmatch(r"(/[A-Za-z0-9._-]+){2,}", root) or ".." in root or os.path.realpath(root) != root:
        raise SystemExit(f"SIGLAKE_FUZZ_ROOT is {root!r}: it has to be an absolute path of two names or more, with no link in it")
    return root


ROOT = _root()


def place(name):
    """The path of the run called `name`, a plain word straight under ROOT. Anything else ends the program."""
    if not isinstance(name, str) or not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,99}", name) or ".." in name:
        raise SystemExit(f"no run is called {name!r}: nothing made, nothing removed")
    path = f"{ROOT}/{name}"
    if os.path.islink(path) or os.path.realpath(path) != path:
        raise SystemExit(f"{path} leads elsewhere: nothing made, nothing removed")
    return path


def remove(name):
    """The only place here that removes a directory."""
    path = place(name)
    if os.path.isdir(path):
        shutil.rmtree(path)


def make(name):
    """The only place here that makes one, empty."""
    remove(name)
    path = place(name)
    os.makedirs(path)
    return path


class Capped:
    """A program in a control group of its own: a limit of memory, no swap, so that a kill is a kill."""

    running = set()  # stopped when the driver ends, however it ends
    made = 0  # a group's name is used once: the last of the same name may still be on its way out

    def __init__(self, name, command, limit, log, env=None):
        Capped.made += 1
        self.unit = f"siglake-fuzz-{os.getpid()}-{Capped.made}-{name}.scope"
        self.group = f"/sys/fs/cgroup/system.slice/{self.unit}"
        self.log = log
        keep = [f"--setenv={k}={v}" for k, v in (env or {}).items()]
        if os.environ.get("SIGLAKE_FUZZ_WRITE_MB"):  # a slower disk: no more than so many megabytes a second written by the group
            keep += ["-p", f"IOWriteBandwidthMax={os.environ.get('SIGLAKE_FUZZ_WRITE_ON', ROOT)} {os.environ['SIGLAKE_FUZZ_WRITE_MB']}M"]
        with open(log, "ab") as out:
            self.process = subprocess.Popen(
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


@atexit.register
def stop_all():
    for program in list(Capped.running):
        program.stop()


def told_to_end(number, _):
    """A driver that is told to end stops what it started: a reader left behind by one keeps its port, and may plan a question for days."""
    stop_all()  # a worker process of a driver runs nothing at its exit
    raise SystemExit(128 + number)


if threading.current_thread() is threading.main_thread():
    signal.signal(signal.SIGTERM, told_to_end)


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
        if self.where and self.pid == os.getpid():
            with self.lock:
                self._write()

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
        self.groups = {}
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


def allowed(path):
    if not path:
        return []
    with open(path) as f:
        return json.load(f)
