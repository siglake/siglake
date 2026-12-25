"""Commits whose connection to the catalog is cut: before they reach it, after they landed and before their answer came, or any time.
And folds and merges made to fail: a store that cannot be written or read for a moment, a scratch disk that fills.

    python3 catalog.py PROGRAMS OUT --database postgres://USER@127.0.0.1:5432 [--minutes 20] [--lanes 4] [--only landed|before|random|store|disk]

Needs a Postgres of its own on this machine that takes USER without a password: a database is made for each case and dropped
after it. A relay stands between the server and it, reads what is asked, and knows the statement that makes a version the
table's. It reads that version's metadata to say whether it is of rows that came in, of a merge or of a fold of late rows,
and cuts the connection of the one the case names. With `kill` the server is ended in the same moment, so that its log is
read again by the next. Each row has a time of its own, which says its request: what was answered 200 is there once, what
had no answer at most once, by day; and each file the newest version names is there, once, with its index.

`--only store` takes the rights off the table's directories for a moment, at random and while late rows are put by, and
`--only disk` fills the few MiB of the server's scratch space so, for tables kept by the catalog and by their own directory.
"""
import argparse
import atexit
import collections
import gzip
import json
import multiprocessing
import os
import random
import re
import socket
import struct
import subprocess
import threading
import time

import base
import late
import requests_grown as r
import tablefiles

DAY, NOON, STEP = late.DAY, late.BASE, 1_000_000


class Relay:
    """Between one server and the database: every message of the server's is read, and a commit cut where `decide` says so."""

    def __init__(self, port, to, decide):
        self.to, self.decide, self.links, self.shut_until, self.over = to, decide, set(), 0, False
        self.commits, self.lock = collections.Counter(), threading.Lock()
        self.door = socket.socket()
        self.door.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.door.bind(("127.0.0.1", port))
        self.door.listen(64)
        threading.Thread(target=self.take, daemon=True).start()

    def take(self):
        while not self.over:
            try:
                near, _ = self.door.accept()
            except OSError:
                return
            if time.time() < self.shut_until:
                near.close()
                continue
            try:
                far = socket.create_connection(("127.0.0.1", self.to))
            except OSError:
                near.close()
                continue
            for s in (near, far):
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            link = Link(self, near, far)
            self.links.add(link)

    def cut_all(self, away=0.0):
        self.shut_until = max(self.shut_until, time.time() + away)
        for link in list(self.links):
            link.cut()

    def close(self):
        self.over = True
        try:
            self.door.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.door.close()
        self.cut_all()


class Link:
    def __init__(self, relay, near, far):
        self.relay, self.near, self.far = relay, near, far
        self.silent, self.ready, self.waiting = False, threading.Event(), 0
        self.swaps, self.held, self.swap = {}, [], None
        threading.Thread(target=self.asks, daemon=True).start()
        threading.Thread(target=self.answers, daemon=True).start()

    def cut(self):
        self.relay.links.discard(self)
        for s in (self.near, self.far):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def exactly(self, s, n):
        out = b""
        while len(out) < n:
            some = s.recv(n - len(out))
            if not some:
                raise OSError("closed")
            out += some
        return out

    def answers(self):
        try:
            while True:
                head = self.exactly(self.far, 5)
                rest = self.exactly(self.far, struct.unpack("!I", head[1:])[0] - 4)
                if head[:1] == b"Z":
                    self.ready.set()
                if not self.silent:
                    self.near.sendall(head + rest)
        except OSError:
            if not self.silent:
                self.cut()

    def asks(self):
        try:
            size = self.exactly(self.near, 4)
            self.far.sendall(size + self.exactly(self.near, struct.unpack("!I", size)[0] - 4))
            while True:
                head = self.exactly(self.near, 5)
                rest = self.exactly(self.near, struct.unpack("!I", head[1:])[0] - 4)
                self.message(head[:1], rest, head + rest)
        except OSError:
            self.cut()

    def message(self, kind, rest, whole):
        if kind == b"P":
            name, sql = rest.split(b"\0")[:2]
            self.swaps[name] = 0 if b"UPDATE iceberg_tables SET metadata_location" in sql else 3 if b"INSERT INTO iceberg_tables" in sql else None
        elif kind == b"B":
            portal, name = rest.split(b"\0")[:2]
            at = self.swaps.get(name)
            if at is not None:
                left = rest[len(portal) + len(name) + 2:]
                formats = struct.unpack("!H", left[:2])[0]
                left = left[2 + 2 * formats:]
                count, left = struct.unpack("!H", left[:2])[0], left[2:]
                said = []
                for _ in range(count):
                    n = struct.unpack("!i", left[:4])[0]
                    said.append(left[4:4 + max(n, 0)])
                    left = left[4 + max(n, 0):]
                self.swap = said[at].decode()
        if self.swap is None:
            self.far.sendall(whole)
            return
        self.held.append(whole)
        if kind != b"S":
            return
        location, self.swap, asked, self.held = self.swap, None, b"".join(self.held), []
        relay = self.relay
        try:
            what = "first" if not relay.commits["all"] else tablefiles.added(location)
        except (OSError, KeyError, ValueError) as e:
            what = f"unread: {e!r}"[:80]
        with relay.lock:
            relay.commits["all"] += 1
            relay.commits[what] += 1
            do = relay.decide(what, relay.commits[what])
        if not do:
            self.far.sendall(asked)
            return
        self.silent = True
        if do["how"] == "landed":  # its answer is waited for and not passed on
            self.ready.clear()
            self.far.sendall(asked)
            self.ready.wait(10)
        elif do["how"] == "midway":  # sent, and nobody waits to hear what became of it
            self.far.sendall(asked)
        elif do["how"] == "late":  # the asker is cut off, and what it asked arrives a while after
            relay.shut_until = max(relay.shut_until, time.time() + do["away"])
            self.near.shutdown(socket.SHUT_RDWR)
            time.sleep(do["after"])
            self.ready.clear()
            self.far.sendall(asked)
            self.ready.wait(10)
        elif do["how"] == "unsaid":  # it lands, and the asker waits on an open connection for an answer that does not come
            self.ready.clear()
            self.far.sendall(asked)
            self.ready.wait(10)
            if do["kill"]:
                do["then"]()
            time.sleep(do["after"])
        if do["kill"]:
            do["then"]()
        if do["all"]:
            relay.cut_all(do["away"])
        else:
            relay.shut_until = max(relay.shut_until, time.time() + do["away"])
        self.cut()


def request(k, rows, share, days):
    """One request: its bytes, and {day: rows}. A row's time is its day's noon, the request's number, its own."""
    each = max(1, int(rows * share))
    counts = {0: rows - each * days, **{-3 - d: each for d in range(days)}}
    inner = [r.framed(2, r.encoded("LogRecord", {"time_unix_nano": NOON + day * DAY + k * STEP + i, "body": {"string_value": b"request %d row %d" % (k, i)}})) for day, n in counts.items() for i in range(n)]
    return gzip.compress(late.under("logs", {}, b"".join(inner)), 1), counts


def ask(url, sql):
    return subprocess.run(["psql", "-X", "-At", url, "-c", sql], capture_output=True, text=True)


MADE = {}  # the databases this process made, which are the only ones it drops: their names, and the server they are of
LIST = []  # the file, if there is one, where every worker of a run writes the name of each it made, and `-` and the name when it is no more or is kept


def database(server):
    """A new one, whose name no other run has: were it there already, making it fails."""
    name = f"siglake_fuzz_{base.RUN}_{os.getpid()}_{len(MADE) + 1}".replace("-", "_")
    made = ask(server, f"create database {name}")
    if made.returncode:
        raise RuntimeError(made.stderr[:200])
    MADE[name] = server
    noted(name)
    return name


def noted(words):
    for path in LIST:
        with open(path, "a") as f:
            f.write(words + "\n")


def drop(name):
    if MADE.get(name):
        ask(MADE[name], f"drop database {name} with (force)")
        let_go(name)


def let_go(name):
    MADE[name] = None
    noted("-" + name)


def drop_all(server):
    """Of a run that is told to end: those its workers made and had not dropped. They are ended first, or would make more."""
    base.swept(base.mine(), os.getpid())
    for path in LIST:
        with open(path) as f:
            names = f.read().split()
        for name in names:
            if not name.startswith("-") and "-" + name not in names:
                MADE[name] = server
                drop(name)


HARMED = ("store", "disk", "untrue")  # what is not of the catalog: rights taken away, a full scratch disk, a store that does not tell the truth


def bad_store():
    """`badstore.c`, built once beside the runs."""
    to = f"{base.root()}/badstore.so"
    subprocess.run(["cc", "-shared", "-fPIC", "-O1", "-o", f"{to}.{os.getpid()}", f"{os.path.dirname(os.path.abspath(__file__))}/badstore.c", "-ldl"], check=True)
    os.replace(f"{to}.{os.getpid()}", to)
    return to


class Case:
    def __init__(self, args, name, port, w):
        self.args, self.name, self.port, self.w = args, name, port, w
        self.rng = random.Random(json.dumps(w, sort_keys=True))
        self.sent, self.lock, self.next, self.faults, self.seen, self.cuts = {}, threading.Lock(), 0, [], {"cuts": []}, 0
        self.killed = threading.Event()

    def decide(self, what, nth):
        """What becomes of this commit: None, or how it is cut."""
        w = self.w
        if self.cuts >= w.get("most", 1) or self.args_over:
            return None
        if w["cut"] in HARMED:
            return None
        if w["cut"] == "random":
            if self.rng.random() >= w["often"]:
                return None
            how, kill = self.rng.choice(("landed", "landed", "before", "midway", "late", "unsaid")), self.rng.random() < w["kills"]
        else:
            if what != w["cut"] or nth < w["nth"]:
                return None
            how, kill = w["how"], bool(w.get("kill")) and not self.cuts
        self.cuts += 1
        self.seen["cuts"].append(f"{what} {nth} {how}" + (" and killed" if kill else ""))
        return {"how": how, "kill": kill, "then": self.kill, "away": w.get("away", 0), "after": w.get("after", 1), "all": w.get("all", True)}

    def kill(self):
        self.server.program.signal(9)
        self.killed.set()

    def server_of(self):
        w = self.w
        flags = ["--merge-quiet-secs", "1", "--merge-fold-day-rows", "0", "--merge-old-after-secs", "1", "--commit-interval-secs", str(w["commits"]), "--max-batch-age-secs", "0.1", "--max-segment-age-secs", "0.05", "--merge-factor", "3", "--merge-min-level-rows", "1000", "--upkeep-interval-secs", "2", "--upkeep-keep-secs", "20", "--scratch-dir", f"{self.run}/scratch"]
        os.makedirs(f"{self.run}/scratch", exist_ok=True)
        within = ["unshare", "--user", "--map-root-user", "--mount", "bash", "-c", 'mount -t tmpfs -o size="$1" scratch "$2" && shift 2 && exec "$@"', "-", f"{w['room']}m", f"{self.run}/scratch"] if w["cut"] == "disk" else []
        if w.get("merge_mib"):
            flags += ["--merge-read-ahead-mib", str(w["merge_mib"])]
        if w.get("shape") == "events":
            flags += r.EVENTS
        env = {"SIGLAKE_CATALOG": f"{self.args.user}@127.0.0.1:{self.port + 2}/{self.db}"} if self.catalog else {}
        if w["cut"] == "untrue":
            self.rates(0, 0, 0)
            env.update(LD_PRELOAD=bad_store(), BADSTORE_UNDER=f"{self.run}/t/logs/", BADSTORE_RATES=f"{self.run}/rates")
        s = base.Server(self.args.programs, f"{self.name}-s", self.port, self.run, limit=self.args.limit, workers=w["workers"], flags=late.known(self.args.programs, flags), within=within, shape=w.get("shape"), env=env or None)
        s.quiet = 1
        return s

    def send(self, until):
        while time.time() < until and not self.killed.is_set():
            with self.lock:
                k = self.next
                self.next += 1
                rows, days = self.rng.randrange(60, 3000), self.rng.choice((1, 2, 3))
                body, counts = request(k, rows, 0.04, days)
                self.sent[k] = ["no answer", counts]
            status, _ = self.server.send(body, {"content-encoding": "gzip"}, timeout=60)
            self.sent[k][0] = status
            time.sleep(self.rng.random() * 0.1)

    def rates(self, *of):
        with open(f"{self.run}/rates.new", "w") as f:
            f.write("%d %d %d\n" % of)
        os.replace(f"{self.run}/rates.new", f"{self.run}/rates")

    def harm(self):
        """Take from the server, for a moment, what a fold or a merge needs: at random, or once it is seen to put rows by."""
        w, rng, table = self.w, random.Random(self.w["seed"]), self.server.table[7:]
        while not self.args_over:
            pid, due = self.server.program.pid, time.time() + rng.random() * w["every"]
            while time.time() < due and not self.args_over and not (rng.random() < 0.5 and pid and late.put_by(pid)):
                time.sleep(0.01)
            time.sleep(rng.random() * rng.choice((0, 0.02, 0.2)))
            if w["cut"] == "disk":
                try:  # a file without a name, whose room is free again once it is closed
                    with open(os.open(f"/proc/{pid}/root{self.run}/scratch", os.O_TMPFILE | os.O_WRONLY, 0o600), "wb", buffering=0) as f:
                        try:
                            while f.write(b"x" * (1 << 20)):
                                pass
                        except OSError:
                            pass
                        did = "scratch filled"
                        time.sleep(rng.choice((0.05, 0.5, 2)))
                except OSError:
                    continue
            elif w["cut"] == "untrue":
                of = rng.choice(((300, 0, 0), (0, 300, 0), (0, 0, 600), (100, 100, 300), (1000, 0, 0), (0, 1000, 0)))
                self.rates(*of)
                did = "of a thousand %d refused, %d said to have failed, %d slow" % of
                time.sleep(rng.choice((0.2, 1, 3, 6)))
                self.rates(0, 0, 0)
            else:
                which = rng.choice((["data"], ["data"], ["index"], ["metadata"], ["data", "index", "metadata"]))
                rights = rng.choice((0o555, 0o555, 0))
                which = [x for x in which if os.path.isdir(f"{table}/{x}")]
                for x in which:
                    os.chmod(f"{table}/{x}", rights)
                did = f"{'+'.join(which)} {'read only' if rights else 'cut off'}"
                time.sleep(rng.choice((0.02, 0.2, 1, 3)))
                for x in which:
                    os.chmod(f"{table}/{x}", 0o755)
            self.harms[did] += 1
            if rng.random() < w["kills"] and not self.args_over:
                self.kill()
                self.harms["killed"] += 1
                while self.killed.is_set() and not self.args_over:
                    time.sleep(0.05)

    def look(self, when, log_waits=False):
        """The table, asked past the relay: each request's rows by day, and the files of the newest version. `log_waits`: a
        server that was killed has yet to read its log, so rows may be missing, and none may be there twice."""
        url = f"{self.args.user}@127.0.0.1:{self.args.pg}/{self.db}"
        newest = ask(url, "select metadata_location from iceberg_tables").stdout.strip() if self.catalog else None
        if self.catalog and not newest or newest and "\n" in newest:
            self.faults.append(f"the catalog names {newest!r} ({when})")
            return
        files = tablefiles.looked_at(self.server.table[7:], newest)
        self.seen[when] = {k: v for k, v in files.items() if k != "amiss"}
        for x in files["amiss"]:
            self.faults.append("the newest version: " + re.sub(r"\S*[0-9a-f]{12,}\S*|\d+", "...", x) + f" ({when})")
            self.seen[when].setdefault("amiss", x)
        if self.w.get("shape") == "events":  # a table no reader takes: its rows are as many as the manifests say
            sure = sum(sum(c.values()) for s, c in self.sent.values() if s == 200)
            most = sure + sum(sum(c.values()) for s, c in self.sent.values() if not isinstance(s, int))
            if not (0 if log_waits else sure) <= files.get("rows", -1) <= most:
                self.faults.append(f"the manifests have {'more' if files.get('rows', -1) > most else 'fewer'} rows than were acknowledged ({when})")
                self.seen["how many"] = [files.get("rows"), sure, most]
            return
        reader = base.Reader(self.args.programs, f"{self.name}-r", self.port + 1, {"logs": self.server.table}, limit="4G", env={"SIGLAKE_CATALOG": url} if self.catalog else None, log=f"{self.run}/reader.log")
        try:
            at = f"(cast(timestamp_ns as bigint) - {NOON - 40 * DAY})"
            a = reader.ask(f"select {at} / {DAY} - 40 as d, {at} % {DAY} / {STEP} as k, count(*) as n, count(distinct timestamp_ns) as o, count(distinct body) as b from logs group by 1, 2", seconds=60, whole=True)
        finally:
            reader.stop()
        if a.status != 200:
            self.faults.append(f"the table cannot be asked: {a.status} ({when})")
            self.seen["said"] = a.body[:300].decode(errors="replace")
            return
        have = {(row["d"], row["k"]): (row["n"], row["o"], row["b"]) for row in json.loads(a.body)["rows"]}
        if len(have) >= 99_000:
            raise RuntimeError("more requests than an answer has rows for")
        wrong = collections.Counter()
        for k, (status, counts) in self.sent.items():
            there = {d: have.pop((d, k), (0, 0, 0)) for d in counts}
            whole = all(there[d] == (n, n, n) for d, n in counts.items())
            none = all(x[0] == 0 for x in there.values())
            if log_waits:
                if any(x[0] > x[1] for x in there.values()):
                    wrong["a row twice"] += 1
                    self.seen.setdefault("wrong", f"request {k} ({status}): {there} of {counts}")
            elif status == 200 and not whole or status in ("no answer", "CUT", "ENDED", "TIMEOUT") and not (whole or none) or isinstance(status, int) and status != 200 and not none:
                twice = any(x[0] > x[1] for x in there.values())
                wrong["a row twice" if twice else "a row lost" if status == 200 else f"rows of a request answered {status}"] += 1
                self.seen.setdefault("wrong", f"request {k} ({status}): {there} of {counts}")
        if have:
            wrong["rows nobody sent"] = len(have)
        for what, n in wrong.items():
            self.faults.append(f"{what} ({when})")
            self.seen.setdefault("how many", {})[f"{what} ({when})"] = n

    def go(self):
        w, args = self.w, self.args
        self.catalog, self.harms = w.get("catalog", True), collections.Counter()
        self.run, self.db, self.args_over = base.make(self.name), database(f"{args.user}@127.0.0.1:{args.pg}/postgres"), False
        relay = self.relay = Relay(self.port + 2, args.pg, self.decide)
        self.server = self.server_of()
        try:
            if not self.server.start(60):
                raise RuntimeError(f"the server did not start: {self.server.program.said()}")
            harming = threading.Thread(target=self.harm, daemon=True)
            if w["cut"] in HARMED:
                harming.start()
            for wave in range(w["waves"]):
                until = time.time() + w["wave"]
                people = [threading.Thread(target=self.send, args=(until,)) for _ in range(3)]
                for t in people:
                    t.start()
                if w["cut"] == "random":  # beside the commits cut, all that is open is cut now and then
                    while time.time() < until:
                        time.sleep(0.2)
                        if self.rng.random() < 0.05:
                            relay.cut_all(self.rng.choice((0, 0, 1, 4)))
                            self.seen["all cut"] = self.seen.get("all cut", 0) + 1
                for t in people:
                    t.join()
                how = self.rest()
                if how == "ended" and not self.killed.is_set():
                    self.faults.append(f"server ended {self.server.program.how()}")
                    self.seen["words"] = self.server.program.said()
                    return
                if self.killed.is_set():
                    self.server.stop()
                    self.look("after the kill, before a start", log_waits=True) if self.exists() else None
                    self.killed.clear()
                    if not self.start_again("after the kill"):
                        return
                    self.rest()
                if how == "never" and w["cut"] not in HARMED:  # those take what they take until the end
                    self.faults.append("not at rest 60 s after the last request")
            self.args_over = True
            if harming.is_alive():
                harming.join()
            if self.killed.is_set():
                self.server.stop()
                self.killed.clear()
                if not self.start_again("after the kill"):
                    return
            well = time.time()
            if self.rest(w.get("rest", 60)) == "never":
                self.faults.append(f"not at rest {w.get('rest', 60)} s after all was well again")
            self.seen["at rest after"] = round(time.time() - well, 1)
            self.look("at rest")
            self.server.stop()
            if self.start_again("at the end"):
                until = time.time() + 1
                self.send(until)
                self.rest()
                self.look("after another start")
            self.seen["folds"] = self.server.metric("siglake_folds")
        finally:
            self.args_over = True
            self.seen["commits"] = dict(relay.commits)
            if self.harms:
                self.seen["harmed"] = dict(self.harms)
            try:
                with open(f"{self.run}/server.log", errors="replace") as f:
                    failed = [re.sub(r"[0-9a-f]{12,}\S*|\d+", "#", line.strip())[:110] for line in f if re.search(r"fail|not folded|again|denied|No space|panick", line)]
                self.seen["told"] = dict(collections.Counter(failed).most_common(6))
            except OSError:
                pass
            self.seen["requests"] = dict(collections.Counter(str(s) for s, _ in self.sent.values()))
            relay.close()
            self.server.stop()
            if self.faults and args.keep:
                kept = base.place(f"kept-{self.name}-{int(time.time())}")
                os.rename(self.run, kept)
                self.seen["kept"] = [kept, self.db]
                let_go(self.db)
            else:
                drop(self.db)
                base.remove(self.name)

    def exists(self):
        return os.path.isdir(f"{self.run}/t/logs/metadata") if not self.catalog else bool(ask(f"{self.args.user}@127.0.0.1:{self.args.pg}/{self.db}", "select metadata_location from iceberg_tables").stdout.strip())

    def rest(self, most=60):
        end = time.time() + most
        while time.time() < end:
            if self.killed.is_set() or not self.server.program.alive():
                return "ended"
            how = late.at_rest(self.server, "all", most / 3)
            if how == "never":
                continue
            waits = sum(n for s, c in self.sent.values() if s == 200 for n in c.values()) - self.before
            if how != "rest" or (self.server.metric("siglake_rows_committed") or 0) >= waits:
                return how
        return "never"

    before = 0  # rows committed by the servers before this one, which its count does not have

    def start_again(self, when):
        have = sum(n for s, c in self.sent.values() if s == 200 for n in c.values())
        for _ in range(3):
            time.sleep(max(0, self.relay.shut_until - time.time()))  # a server that starts with no catalog to reach ends, and says so
            if self.server.start(60):
                self.before = have
                return True
            self.seen.setdefault("a start failed", self.server.program.said())
            self.server.stop()
        self.faults.append(f"the server does not start {when}")
        return False


def plan(rng, only):
    out = []
    for how in ("landed", "before", "unsaid", "late", "midway"):
        for cut in ("fold", "merge", "ingest", "other"):
            for kill in (False, True):
                for away in (0, 3):
                    out.append({"cut": cut, "how": how, "kill": kill, "away": away, "nth": rng.choice((1, 2)), "most": rng.choice((1, 1, 3)), "after": 0.2 if how == "midway" else rng.choice((1, 12)), "all": rng.random() < 0.5})
    rng.shuffle(out)
    while only in HARMED:
        yield {"cut": only, "catalog": rng.random() < 0.5, "every": rng.choice((0.3, 1, 3)), "kills": rng.choice((0, 0, 0.1)), "room": rng.choice((1, 4, 16, 64)), "merge_mib": rng.choice((None, 1)), "commits": rng.choice((0.1, 0.5)), "workers": rng.choice((1, 2)), "waves": 5, "wave": 4, "seed": rng.randrange(1 << 30)}
    first = {"landed": ("landed", "unsaid"), "before": ("before",)}.get(only)
    while True:
        for w in ([] if only == "random" else [w for w in out if not first or w["how"] in first]):
            yield {**w, "commits": rng.choice((0.1, 0.5)), "workers": rng.choice((1, 2)), "waves": 3, "wave": 3, "seed": rng.randrange(1 << 30)}
        for _ in range(8 if not only else 1 if only == "random" else 0):
            yield {"cut": "random", "often": rng.choice((0.1, 0.3)), "kills": rng.choice((0, 0.1, 0.3)), "most": 60, "away": rng.choice((0, 0, 2)), "after": rng.choice((0.1, 1)), "all": rng.random() < 0.5, "commits": rng.choice((0.1, 0.5)), "workers": rng.choice((1, 2)), "waves": 8, "wave": 5, "seed": rng.randrange(1 << 30)}


def work(i, args, todo, done):
    r.load()
    while True:
        w = todo.get()
        if w is None:
            return
        at, case = time.time(), Case(args, f"{args.label}-{i}", args.port + 3 * i, w)
        try:
            case.go()
        except Exception as e:
            case.seen["driver"] = repr(e)[:300]
        done.put((w, sorted(set(case.faults)), {"took": round(time.time() - at, 1), **case.seen}))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--database", default="postgres://siglake@127.0.0.1:5432")
    p.add_argument("--minutes", type=float, default=20)
    p.add_argument("--lanes", type=int, default=4)
    p.add_argument("--limit", default="3G")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--port", type=int, default=28000)
    p.add_argument("--label", default="catalog")
    p.add_argument("--only", choices=["landed", "before", "random", *HARMED])
    p.add_argument("--keep", action="store_true", help="keep the directory and the database of a case with a fault")
    p.add_argument("--shape", choices=["events"])
    p.add_argument("--again")
    args = p.parse_args()
    where = re.fullmatch(r"(postgres://\w+)@127\.0\.0\.1:(\d+)", args.database)
    if not where:
        raise SystemExit("the database is postgres://USER@127.0.0.1:PORT, and no other machine's")
    args.user, args.pg = where.group(1), int(where.group(2))
    os.makedirs(args.out, exist_ok=True)
    LIST.append(f"{os.path.abspath(args.out)}/databases-{base.RUN}")
    open(LIST[0], "w").close()
    base.LAST.append(lambda: drop_all(f"{args.user}@127.0.0.1:{args.pg}/postgres"))
    atexit.register(base.LAST[-1])
    base.at_the_end({"databases": LIST[0], "server": f"{args.user}@127.0.0.1:{args.pg}/postgres"})  # after a KILL, which nothing here hears
    found, end = base.Found(args.out, "catalog"), time.time() + args.minutes * 60
    if args.again:
        with open(args.again) as f:
            cases = iter([json.loads(line) for line in f if line.strip()])
    else:
        cases = plan(random.Random(args.seed), args.only)
    context = multiprocessing.get_context("fork")
    todo, done = context.Queue(), context.Queue()
    people = [context.Process(target=work, args=(i, args, todo, done), daemon=True) for i in range(args.lanes)]
    for x in people:
        x.start()
    out, ran, cut = 0, 0, collections.Counter()
    while True:
        while out < args.lanes and time.time() < end:
            w = next(cases, None)
            if w is None:
                break
            todo.put(dict(w, shape=args.shape) if args.shape else w)
            out += 1
        if not out:
            break
        w, faults, seen = base.heard(done, people)
        out -= 1
        ran += "driver" not in seen
        for c in seen["cuts"]:
            what = c.split()
            cut[f"{what[0]} {what[2]}" + (" killed" if "killed" in what else "")] += 1
        if "driver" in seen:
            found.broke(seen["driver"])
            print(json.dumps({"driver": seen["driver"]}), flush=True)
        cut.update(seen.get("harmed", {}))
        print(json.dumps({"case": f"{w['cut']} {w.get('how', '')}" + (" killed" if w.get("kill") else ""), "faults": faults, **seen, "again": w}), flush=True)
        for fault in faults:
            found.add(fault, w["waves"], seen, json.dumps(w))
    for _ in people:
        todo.put(None)
    found.write()
    print(json.dumps({"cases": ran, "commits cut": dict(sorted(cut.items())), "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}), flush=True)
    found.end(ran and cut, "no commit was cut: nothing was tested")


if __name__ == "__main__":
    main()
