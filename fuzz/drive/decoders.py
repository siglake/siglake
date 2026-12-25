"""Bytes that a search grows, given to the functions that read what a sender or a store holds: does each keep what it promises of any of them?

    python3 decoders.py DECODERS OUT [--minutes 60] [--targets WORDS] [--processes N] [--corpus DIR] [--table URL]

DECODERS is the program `fuzz/build.sh` makes. Each target (`fuzz/src/lib.rs` lists them) runs in processes of its own, which keep the
inputs that led somewhere new in DIR/TARGET. A search that ends on an input is started again, the input is cut down and kept once for each
kind of fault, which is where in the source it ended and what was said, and the search is a fault itself where it ran nothing. An input that
ends a search and is among those it begins with is moved from them to OUT/aside/TARGET, or the next would end on it before it had searched.
"""
import argparse
import collections
import json
import os
import random
import re
import signal
import subprocess
import threading
import time

import base
import forms
import questions
import requests_grown as r

ALL = ["requests", "json", "said", "wire", "manifests", "tally", "packs", "keys", "index", "postings", "log", "questions"]
LONGEST = {"requests": 1 << 14, "json": 1 << 13, "questions": 1 << 11}  # the longest input, elsewhere 4 KiB
SECONDS, RSS = 20, 3000  # an input that takes longer, and a process that grows past so many MiB, is a finding


def as_json(message, said):
    """What `requests_grown.encoded` makes protobuf of, as the JSON a sender may send."""
    out = {}
    for name, value in said.items():
        f = r.field(message, name)
        key = re.sub(r"_(.)", lambda m: m.group(1).upper(), name)
        ones = []
        for one in value if isinstance(value, list) else [value]:
            if f["type"] in r.MESSAGES:
                ones.append(as_json(f["type"], one))
            elif f["type"] == "bytes" and not name.endswith("_id"):
                ones.append("QUJD")
            else:
                ones.append(one.decode() if isinstance(one, bytes) else one if isinstance(one, (str, bool, float)) else str(one) if "64" in f["type"] else one)
        out[key] = ones if f["repeated"] else ones[0]
    return out


def seeds(corpus, targets):
    """Something of each field and each form to begin with, and what was found before; what is not a request or a question, the search finds
    by itself."""
    def put(target, name, body):
        if target in targets:
            os.makedirs(f"{corpus}/{target}", exist_ok=True)
            with open(f"{corpus}/{target}/{name}", "wb") as f:
                f.write(body)

    kept = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "cases", "decoders")
    for target in os.listdir(kept):
        for name in os.listdir(f"{kept}/{target}"):
            with open(f"{kept}/{target}/{name}", "rb") as f:
                put(target, f"case-{name}", f.read())
    r.load()
    which = {"logs": 0, "traces": 1, "events": 3}
    for sig in r.SIGNALS:
        root, path, _, _ = r.SIGNALS[sig]
        for i, leaf in enumerate(r.leaves(root) + r.numbers(root)):
            said = r.said_at(root, leaf, b"0123456789abcdef" if leaf[-1].endswith("_id") else b"a w1" if leaf in r.leaves(root) else 1)
            put("requests", f"{sig}-{i}", bytes([which.get(sig, 2), i % 14]) + r.encoded(root, said))
            try:
                put("json", f"{sig}-{i}", bytes([{"logs": 0, "events": 0, "traces": 1}.get(sig, 2)]) + json.dumps(as_json(root, said)).encode())
            except UnicodeDecodeError:
                pass
        for n in (1, 3):
            put("requests", f"{sig}-rows-{n}", bytes([which.get(sig, 2), 0]) + r.request(sig, {1: {"resource": r.SERVICE}}, lambda i: r.row(sig, i), n))
    body = r.request("logs", {}, lambda i: r.row("logs", i), 3)
    put("wire", "gzip", b"\0\x10" + r.member(body))
    put("wire", "gzip-two", b"\0\x10" + r.member(body) + r.member(body, name=True))
    put("wire", "zstd", b"\1\x10" + bytes.fromhex("28b52ffd0458590000") + b"some bytes " + bytes(4))
    for how in range(2, 5):
        put("wire", f"made-{how}", bytes([how, 12, 4, 9, 2]) + b"abcdefghi" + bytes([1, 5, 30]) + b"klmno")
    if "questions" in targets:
        known, _ = forms.everything(forms.load())
        for i, series in enumerate(questions.singles(known, random.Random(1))):
            for n in (1, 2):
                text = series.text(n)
                if text and len(text) < LONGEST["questions"]:
                    put("questions", f"{i}-{n}", text.encode())


def words(out):
    """The dictionary of the questions' search: the words and signs of the grammar and the names of the functions."""
    kept = forms.load()
    known = {f["name"] for f in kept["functions"]} | {w for group in kept["words"].values() for w in group.values() if isinstance(w, str)}
    with open(f"{out}/questions.dict", "w") as f:
        for word in sorted(known | {"select", "from", "logs", "group by", "order by", "limit", "with", "as", "union all", "range(0, 3)", "partition by", "over"}):
            f.write('"' + "".join(c if c.isalnum() or c in " _()," else f"\\x{ord(c):02x}" for c in word if ord(c) < 128) + '"\n')


def ended_by(said):
    """The kind of fault a search ended on, from what it said: where, and the words without their numbers."""
    if m := re.search(r"panicked at ([^\s:]+(?:/[^\s:]+)*):\d+:\d+:\n(.*)", said):
        where = re.sub(r"^.*/(registry/src/[^/]+|rustc/[^/]+)/", "", m.group(1))
        return f"{re.sub(r'^.*/(?=(src|query/src)/)', '', where)}: {re.sub(r'0x[0-9a-f]+|[0-9]+', '..', m.group(2))[:160]}"
    if m := re.search(r"ERROR: libFuzzer: ([a-z -]+)|(memory allocation of) \d+ bytes failed", said):
        return re.sub(r"\s+", " ", m.group(1) or m.group(2)).strip()
    return None


class Search:
    """One process after another of one target, until the time is over."""

    def __init__(self, args, target, k, end, found, lock):
        self.args, self.target, self.k, self.end, self.found, self.lock = args, target, k, end, found, lock
        self.corpus, self.kept = f"{args.corpus}/{target}", f"{args.out}/{target}-{k}"
        self.runs, self.starts, self.covered, self.set_aside, self.ends = 0, 0, 0, 0, collections.Counter()

    def command(self, *more):
        return [self.args.decoders, "-artifact_prefix=./", f"-timeout={SECONDS}", f"-rss_limit_mb={RSS}", f"-max_len={LONGEST.get(self.target, 4096)}", "-print_final_stats=1", *more]

    def run(self, command, seconds):
        """What a process said, which is ended when its time is over by more than it may take to see so."""
        env = {**os.environ, "SIGLAKE_FUZZ_TARGET": self.target, "TMPDIR": self.kept, "RUST_BACKTRACE": "0", **({"SIGLAKE_FUZZ_TABLE": self.args.table} if self.args.table else {})}
        with open(f"{self.kept}/said", "wb") as log:
            p = base.started(command, follow=True, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, env=env, cwd=self.kept)
            try:
                code = p.wait(seconds + 90)
            except subprocess.TimeoutExpired:
                base.swept(tree=p.pid)  # one that cuts an input down has another run by it
                code = p.wait()
        with open(f"{self.kept}/said", errors="replace") as log:
            return code, log.read()

    def go(self):
        base.make(os.path.basename(self.kept), self.args.out)
        os.makedirs(self.corpus, exist_ok=True)
        dictionary = [f"-dict={self.args.out}/questions.dict"] if self.target == "questions" else []
        while (left := int(self.end - time.time())) > 0 and self.starts < 2000:
            self.starts += 1
            code, said = self.run(self.command(f"-max_total_time={left}", f"-seed={self.args.seed + 1000 * self.k + self.starts}", "-reload=20", *dictionary, self.corpus), left)
            self.runs += max([int(n) for n in re.findall(r"^#(\d+)\s", said, re.M)] + [int(n) for n in re.findall(r"number_of_executed_units: (\d+)", said)] or [0])
            self.covered = max([self.covered] + [int(n) for n in re.findall(r" cov: (\d+)", said)])
            if code == 0:
                continue
            group = ended_by(said) or f"it ended with {signal.Signals(-code).name if code < 0 else code}"
            self.ends[group] += 1
            inputs = self.inputs()
            if not inputs:
                with self.lock:
                    self.found.add(f"{self.target}: {group}, with no input", 0, {"said": said[-600:]}, b"")
                continue
            self.aside(self.keep(group, inputs[0]))
            for name in self.inputs():  # and those that cutting it down left
                base.gone(f"{self.kept}/{name}", self.args.out)

    def inputs(self):
        """The inputs that a process left where it was told to, the one it ended on before those it was only slow with."""
        return sorted((x for x in os.listdir(self.kept) if re.fullmatch(r"(crash|leak|oom|timeout|slow-unit)-[0-9a-f]{40}", x)), key=lambda x: (x.startswith("slow"), x))

    def keep(self, group, name):
        """The input, cut down the first time its kind of fault is met."""
        with open(f"{self.kept}/{name}", "rb") as f:
            was = body = f.read()
        if self.ends[group] == 1 and len(body) > 8:
            small = f"{self.kept}/small"
            self.run(self.command("-minimize_crash=1", "-max_total_time=20", "-exact_artifact_path=small", name), 20)
            if os.path.exists(small) and os.path.getsize(small) < len(body):
                with open(small, "rb") as f:
                    less = f.read()
                code, said = self.run(self.command("small"), SECONDS)
                if code and ended_by(said) == group:
                    body = less
                base.gone(small, self.args.out)
        with self.lock:
            self.found.add(f"{self.target}: {group}", len(body), {"bytes": body[:400].hex()}, body)
        return was

    def aside(self, body):
        """Move it from the inputs the searches of a target begin with, which they share, so another may have moved it already."""
        to = f"{self.args.out}/aside/{self.target}"
        os.makedirs(to, exist_ok=True)
        for name in os.listdir(self.corpus):
            try:
                with open(f"{self.corpus}/{name}", "rb") as f:
                    whole = f.read()
                if whole[:LONGEST.get(self.target, 4096)] != body:  # more of a longer one no search reads
                    continue
                with open(f"{to}/{name}", "wb") as f:
                    f.write(whole)
                base.gone(f"{self.corpus}/{name}", self.args.corpus)
            except FileNotFoundError:
                continue
            self.set_aside += 1


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("decoders")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=60)
    p.add_argument("--targets", default=",".join(ALL))
    p.add_argument("--processes", type=int, default=0, help="in all; as many as there are processors, and one a target at the least")
    p.add_argument("--corpus", help="where inputs are kept from one run to the next; OUT/corpus if not said")
    p.add_argument("--table", help="the address of a table to be `logs` for the questions, which without one are refused for its name")
    p.add_argument("--seed", type=int, default=1)
    args = p.parse_args()
    args.out, args.decoders = base.given(args.out and os.path.realpath(args.out)), os.path.abspath(args.decoders)
    args.corpus = base.given(os.path.realpath(args.corpus or f"{args.out}/corpus"))
    targets = args.targets.split(",")
    if unknown := set(targets) - set(ALL):
        raise SystemExit(f"no target is called {', '.join(sorted(unknown))}")
    seeds(args.corpus, targets)
    words(args.out)
    count, end, lock = max(args.processes or os.cpu_count(), len(targets)), time.time() + args.minutes * 60, threading.Lock()
    found = base.Found(args.out, "decoders")
    searches = [Search(args, targets[i % len(targets)], i, end, found, lock) for i in range(count)]
    crew = [threading.Thread(target=s.go) for s in searches]
    for c in crew:
        c.start()
    for c in crew:
        c.join()
    for target in targets:
        of = [s for s in searches if s.target == target]
        told = {"target": target, "inputs": sum(s.runs for s in of), "branches": max(s.covered for s in of), "kept": len(os.listdir(f"{args.corpus}/{target}")), "started": sum(s.starts for s in of), "inputs set aside": sum(s.set_aside for s in of), "ended by": dict(sum((s.ends for s in of), collections.Counter()))}
        print(json.dumps(told), flush=True)
        if not told["inputs"] or not told["branches"]:
            found.add(f"{target}: nothing was searched", 0, told, b"")
    found.end(True)


if __name__ == "__main__":
    main()
