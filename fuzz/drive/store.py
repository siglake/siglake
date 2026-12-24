"""What becomes of rows over many sends, kills, starts, merges and a second writer: every row carries its request's number and its own.

    python3 store.py PROGRAMS OUT [--minutes 10] [--lanes 8] [--seed 1] [--round SEED]

A round is one table: a server (now and then two) told at random how to batch, order, index and merge, sent to by several
at once, killed, ended and started again, with `siglake merge` and `siglake upkeep` beside it, and asked in between. At its
end each request that was answered 200 is there whole and once, one that got no answer at most once, and one refused not at
all; every column is read; and rows found through an index are as many as were sent. `--round` runs one round again.
"""
import argparse
import json
import multiprocessing
import os
import random
import shutil
import subprocess
import threading
import time

import base
import requests_grown as r

SHAPES = {"logs": ("logs", []), "traces": ("traces", ["--shape", "traces"]), "gauge": ("metrics", ["--shape", "metrics"])}


class Round:
    def __init__(self, programs, name, port, seed, limit):
        self.programs, self.name, self.port, self.seed, self.limit = programs, name, port, seed, limit
        self.rng = rng = random.Random(seed)
        self.did, self.faults, self.sent, self.lock, self.next = [], [], {}, threading.Lock(), 0
        self.sig = rng.choice(("logs", "logs", "traces", "gauge"))
        self.run = base.make(name)
        self.flags = ["--commit-interval-secs", str(rng.choice((0.05, 0.3, 1))), "--max-batch-age-secs", str(rng.choice((0.1, 0.5, 2))), "--max-segment-age-secs", str(rng.choice((0.02, 0.2, 1))), "--merge-factor", str(rng.choice((2, 2, 3, 8))), "--merge-min-level-rows", str(rng.choice((10, 1000))), "--upkeep-interval-secs", str(rng.choice((1, 5, 600)))]
        if rng.random() < 0.3:
            self.flags += ["--row-group-rows", str(rng.choice((7, 100, 1000)))]
        if rng.random() < 0.3:
            self.flags += ["--order", rng.choice(("time", "arrival", "service"))]
        if rng.random() < 0.2:
            self.flags += ["--index", rng.choice(("none", "all"))]
        self.servers, self.table = [None, None], f"file://{self.run}/t/logs"
        self.long = rng.random() < 0.3
        self.starts = 0

    def note(self, what):
        self.did.append(what)

    def start(self, k):
        self.starts += 1
        workers = self.rng.choice((1, 1, 2, 4))
        s = base.Server(self.programs, f"{self.name}-{k}-{self.starts}", self.port + k, self.run, limit=f"{self.limit * workers}G", flags=self.flags, workers=workers, shape=None if self.sig == "logs" else SHAPES[self.sig][1][1])
        s.args = s.args[:3] + (f"{self.run}/own-{k}",) + s.args[4:]  # a log of its own, and the table they share
        os.makedirs(f"{self.run}/own-{k}", exist_ok=True)
        s.table = self.table
        self.note(f"start {k} with {workers} workers")
        if not s.start(60):
            self.faults.append(f"server did not start: {s.program.how() if not s.program.alive() else 'not up in 60 s'}")
            self.said = s.program.said()
            s.stop()
            return False
        self.servers[k] = s
        return True

    def send(self, k, count, size):
        with self.lock:
            q = self.next
            self.next += 1
            self.sent[q] = [count, "no answer"]
        body = self.body(q, count, size)
        s = self.servers[k]
        status, _ = s.send(body, None, r.SIGNALS[self.sig][3], timeout=30)
        self.sent[q][1] = status

    def body(self, q, count, size):
        rng = random.Random(f"{self.seed}-{q}")
        long = b"z" * size

        def one(i):
            own = [{"key": b"q", "value": {"int_value": q}}, {"key": b"i", "value": {"int_value": i}}, {"key": b"tag", "value": {"string_value": b"t%d" % (q % 7)}}, {"key": b"w", "value": {"string_value": b"%016x" % rng.getrandbits(64)}}]
            more = {"attributes": own}
            if self.sig == "logs":
                more.update(severity_number=1 + i % 24, body={"string_value": b"row %d of %d " % (i, q) + long[:rng.randrange(size + 1)]})
            elif self.sig == "traces":
                more.update(name=b"row %d of %d" % (i, q))
            return r.row(self.sig, q * 5000 + i, more)
        at = {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": b"s%d" % (q % 5)}}, {"key": b"long", "value": {"string_value": long}}]}}}
        return r.request(self.sig, at, one, count)

    def beside(self, *words):
        """`siglake merge` or `siglake upkeep` on the table, beside whoever writes it."""
        self.note(" ".join(words))
        shape = [] if self.sig == "logs" else SHAPES[self.sig][1]
        done = subprocess.run([f"{self.programs}/siglake", *words, "--table", self.table, *shape], capture_output=True, text=True, timeout=120)
        said = (done.stderr or done.stdout)[-300:]
        if done.returncode < 0 or "panicked" in done.stderr:
            self.faults.append(f"siglake {words[0]} ended {done.returncode}")
            self.said = said
        elif done.returncode:
            self.note(f"it said: {said}")

    def reader(self):
        kind = {"traces": "--traces-table", "gauge": "--metrics-table"}.get(self.sig)
        if getattr(self, "asks", None) is None or not self.asks.program.alive():
            self.asks = base.Reader(self.programs, f"{self.name}-r", self.port + 2, {} if kind else {"logs": self.table}, limit="4G", flags=[kind, f"logs={self.table}"] if kind else [])
        return self.asks

    def rows(self, sql, must=True):
        a = self.reader().ask(sql, seconds=60, whole=True)
        if a.status == 200:
            return json.loads(a.body)["rows"]
        if a.status in (504, 507):  # the reader's bounds, which long values in every row do reach
            self.note(f"{a.status} to {sql[:80]}")
        elif must:
            self.faults.append(f"a question got {a.status}")
            self.said = sql[:200] + " -- " + a.body[:300].decode(errors="replace")
        return None

    def names(self):
        """The map of the rows' own numbers, by its columns' names."""
        cols = [c["column_name"] for c in self.rows("describe logs") or []]
        self.columns = self.rows("describe logs") or []
        self.own = next(c for c in cols if c.endswith("attributes_int") and not c.startswith(("resource", "scope")))
        self.text = self.own[:-4]

    def look(self, last=False):
        """No request there twice, none that was refused, none cut in two: and at the end all that were answered 200."""
        if not hasattr(self, "own"):
            self.names()
        have = self.rows(f"select {self.own}['q'] as q, count(*) as c, count(distinct {self.own}['i']) as d from logs group by 1")
        if have is None:
            return False
        there = {row.get("q"): (row["c"], row["d"]) for row in have}
        wrong = []
        for q, (c, d) in there.items():
            count, status = self.sent.get(q, (0, "never sent"))
            if d != c:
                wrong.append(f"rows there twice, their request answered {status}")
            elif c > count:
                wrong.append("rows nobody sent")
            elif isinstance(status, int) and 400 <= status < 500:
                wrong.append("rows there of a request refused")
            elif c != count and last and status != 200:
                wrong.append("a part of a request that got no answer")
        missing = [q for q, (count, status) in self.sent.items() if status == 200 and there.get(q, (0, 0))[0] < count]
        if last and missing:
            wrong.append("rows acknowledged and not there")
            self.missing = missing[:20]
        self.faults += sorted(set(wrong))
        return not missing

    def columns_read(self):
        for c in self.columns:
            kind, col = c["data_type"], c["column_name"]
            x = f"max(octet_length({col}))" if kind.startswith(("Utf8", "LargeUtf8")) else f"max(cardinality({col}))" if kind.startswith("Map") else f"count({col})" if kind.startswith(("Struct", "Fixed", "Binary", "Boolean", "List", "LargeList")) else f"max({col})"
            self.rows(f"select {x} as n from logs")
        # what an index finds is what was sent
        there = {q: n for q, (n, status) in self.sent.items() if status == 200}
        unsure = {q % 7 for q, (n, status) in self.sent.items() if status != 200 and not (isinstance(status, int) and 400 <= status < 500)}
        for t in range(7):
            got = self.rows(f"select count(*) as n from logs where {self.text}['tag'] = 't{t}'")
            want = sum(n for q, n in there.items() if q % 7 == t)
            if got and t not in unsure and got[0]["n"] != want:
                self.faults.append("an attribute's rows are not as many as were sent")
                self.said = f"t{t}: {got[0]['n']} for {want}"
        for q in self.rng.sample(sorted(there), min(4, len(there))):
            rng = random.Random(f"{self.seed}-{q}")
            word = "%016x" % rng.getrandbits(64)
            got = self.rows(f"select count(*) as n from logs where {self.text}['w'] = '{word}'")
            if got and got[0]["n"] != 1:
                self.faults.append("a row is not found by its own word")
                self.said = f"{word} of request {q}: {got[0]['n']}"

    def go(self, steps):
        rng = self.rng
        if not self.start(0):
            return
        senders = []
        for _ in range(steps):
            if self.faults:
                break
            up = [k for k in (0, 1) if self.servers[k]]
            what = rng.random()
            if what < 0.62:
                k, many = rng.choice(up), rng.choice((1, 1, 4, 20))
                count, size = rng.choice((1, 10, 300, 3000)), rng.choice((0, 100, 100_000, 1 << 20)) if self.long else rng.choice((0, 40))
                if count * size > 200 << 20:
                    count = 100
                self.note(f"{many} x {count} rows of {size} to {k}")
                for _ in range(many):
                    t = threading.Thread(target=self.send, args=(k, count, size))
                    t.start()
                    senders.append(t)
                if rng.random() < 0.6:
                    for t in senders:
                        t.join()
                    senders = []
            elif what < 0.78:
                k, how = rng.choice(up), rng.choice((9, 9, 15))
                self.note(f"signal {how} to {k}")
                time.sleep(rng.choice((0, 0.01, 0.1, 0.5)))
                self.servers[k].program.signal(how)
                if how == 15:
                    try:
                        self.servers[k].program.process.wait(60)
                    except subprocess.TimeoutExpired:
                        self.faults.append("a server told to end had not in 60 s")
                self.servers[k].program.process.wait(10)
                self.servers[k].stop()
                for t in senders:
                    t.join()
                senders = []
                self.servers[k] = None
                if k == 0 or rng.random() < 0.5 or not any(self.servers):
                    if not self.start(k):
                        return
            elif what < 0.83:
                self.beside("merge", "--merge-factor", "2", "--min-level-rows", "10")
            elif what < 0.87:
                self.beside("upkeep")
            elif what < 0.90 and not self.servers[1]:
                if not self.start(1):
                    return
            elif what < 0.95:
                self.note("look")
                self.look()
            else:
                time.sleep(rng.choice((0.1, 1, 3)))
            for k in (0, 1):
                s = self.servers[k]
                if s and not s.program.alive():
                    self.faults.append(f"server ended {s.program.how()}")
                    self.said = s.program.said()
        for t in senders:
            t.join()
        if self.faults:
            return
        for k in (0, 1):  # a log left behind is replayed by its own server
            if self.servers[k] is None and os.path.isdir(f"{self.run}/own-{k}/wal") and not self.start(k):
                return
        end = time.time() + 60
        while time.time() < end and not self.faults and not self.look():
            time.sleep(0.4)
        if not self.faults:
            time.sleep(self.rng.choice((0, 2)))
            self.look(last=True)
            self.columns_read()

    def stop(self):
        for s in self.servers:
            if s:
                s.stop()
        if getattr(self, "asks", None):
            self.asks.stop()


def lane(i, args, seeds, done):
    r.load()
    while True:
        seed = seeds.get()
        if seed is None:
            break
        at, one = time.time(), None
        try:
            one = Round(args.programs, f"{args.label}-{i}", args.port + 5 * i, seed, args.limit)
            one.go(args.steps)
        except Exception as e:
            if one is None:
                raise
            one.faults.append("DRIVER " + repr(e)[:200])
        one.stop()
        faults = sorted(set(one.faults))
        if any(not f.startswith("DRIVER") for f in faults):
            kept = f"{args.out}/round-{seed}"
            if not os.path.exists(kept) and len([d for d in os.listdir(args.out) if d.startswith("round-")]) < 12:
                shutil.copytree(one.run, kept)
        statuses = {}
        for n, s in one.sent.values():
            statuses[str(s)] = statuses.get(str(s), 0) + 1
        done.put((seed, faults, {"signal": one.sig, "seconds": round(time.time() - at, 1), "answers": statuses, "rows": sum(n for n, s in one.sent.values() if s == 200), "starts": one.starts, "flags": one.flags, "did": one.did, "said": getattr(one, "said", ""), "missing": [[q, *one.sent[q]] for q in getattr(one, "missing", [])]}))
        base.remove(one.name)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=10)
    p.add_argument("--lanes", type=int, default=8)
    p.add_argument("--steps", type=int, default=40)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--round", type=int)
    p.add_argument("--again", help="the `input` of a finding: its round alone")
    p.add_argument("--limit", type=int, default=3, help="GiB of memory for each worker of a server")
    p.add_argument("--port", type=int, default=26000)
    p.add_argument("--label", default="store")
    p.add_argument("--allowed")
    args = p.parse_args()
    if args.again:
        with open(args.again) as f:
            of = json.load(f)
        args.round, args.steps = of["round"], of["steps"]
    os.makedirs(args.out, exist_ok=True)
    found = base.Found(args.out, "store", base.allowed(args.allowed) if args.allowed else None)
    context = multiprocessing.get_context("fork")
    seeds, done = context.Queue(), context.Queue()
    people = [context.Process(target=lane, args=(i, args, seeds, done)) for i in range(1 if args.round else args.lanes)]
    for w in people:
        w.start()
    end, out, seed, tally = time.time() + args.minutes * 60, 0, args.seed * 1_000_000, {"rounds": 0, "rows": 0, "starts": 0, "answers": {}, "driver": 0}
    if args.round:
        seeds.put(args.round)
        out = 1
    while True:
        while not args.round and out < args.lanes + 1 and time.time() < end:
            seed += 1
            seeds.put(seed)
            out += 1
        if not out:
            break
        which, faults, seen = base.heard(done, people)
        out -= 1
        tally["rounds"] += 1
        tally["rows"] += seen["rows"]
        tally["starts"] += seen["starts"]
        for s, n in seen["answers"].items():
            tally["answers"][s] = tally["answers"].get(s, 0) + n
        for fault in faults:
            if fault.startswith("DRIVER"):
                tally["driver"] += 1
                found.broke(fault)
                print(which, fault, flush=True)
            else:
                found.add(f"{seen['signal']}: {fault}", len(seen["did"]), {"round": which, **seen}, json.dumps({"round": which, "steps": args.steps}))
        if args.round:
            print(json.dumps({"faults": faults, **seen}, indent=1))
    for _ in people:
        seeds.put(None)
    for w in people:
        w.join(30)
    found.write()
    print(json.dumps({**tally, "kinds of fault": {g: v[3] for g, v in sorted(found.groups.items())}}, indent=1))
    found.end(tally["rounds"])


if __name__ == "__main__":
    main()
