"""One file of a small table spoiled at a time: does a reader refuse it, or answer as before, and live?

    python3 stored.py PROGRAMS OUT [--minutes 60] [--beside PROGRAMS] [--lanes 12] [--only WORDS] [--seed N]

Three tables: `written`, whose files have two row groups each; `merged`, of merged and unmerged files; and `packed`, of files of one row group
and a pack of their common terms with its tally. All have everything else a reader asks of a table beside its rows: word indexes, keys of
attributes, lists of files. A trial changes one file, starts a reader by one of the roads there are to a table's rows (its switches), asks
what is known of the table, and puts the file back.

`raw`: a bit, a byte, a run of nothing, bytes lost, a file cut short, empty or gone, as a disk or a store may leave it. An answer that is
another than before and says nothing of it is a fault. `sealed`: numbers and texts under a checksum changed and the checksum made right
again, as no disk does and a faulty writer may: then an answer may be another, and the reader has to live. For both a reader that ends, takes
over `SECONDS` for a question that takes milliseconds, or holds over a GiB is a fault. With `--beside` each fault is tried on that build too.
"""
import argparse
import collections
import glob
import json
import os
import random
import re
import struct
import subprocess
import threading
import time
import zlib

import base
import requests_grown as r

SECONDS, MOST = 15, 1 << 30
WORDS = ["alpha", "beta", "gamma", "delta", "omega", "retry", "closed", "opened"]
ROADS = {
    "as it comes": [], "no file list": ["--no-file-list"], "no first list": ["--no-first-list"], "no packs": ["--no-term-packs"], "no tallies": ["--no-tallies"], "whole footers": ["--whole-footers"],
    "runs": ["--index-runs", "--no-term-packs"], "first level": ["--index-open", "first", "--no-term-packs"], "no own terms": ["--no-own-terms", "--no-term-packs"], "no column index": ["--no-column-index"],
    "no counts": ["--no-minute-counts", "--no-minute-ranges", "--no-severity-index", "--no-tallies"], "footers after": ["--no-footers-ahead", "--no-newest-first"],
}
START = "select count(*) as n from logs"
ASK = [
    START,
    f"{START} where word_terms(body, 'gamma')",
    f"{START} where word_terms(body, 'w77')",
    f"{START} where word_phrase(body, 'beta gamma')",
    f"{START} where word_pattern(body, 'retr*')",
    f"{START} where service_name = 's3' and severity_number >= 13",
    f"{START} where log_attributes['id'] = 'id-1234'",
    f"{START} where log_attributes['kind'] = 'k1'",
    f"{START} where timestamp_ns >= {r.BASE_NS + 60 * 10 ** 9 * 40} and timestamp_ns < {r.BASE_NS + 60 * 10 ** 9 * 70}",
    "select service_name as s, severity_number as v, count(*) as n from logs group by 1, 2 order by 1, 2",
    "select log_attributes['kind'] as k, count(distinct body) as n, max(timestamp_ns) as m from logs group by 1 order by 1",
    "select body as b, log_attributes['id'] as i, resource_attributes['service.name'] as s from logs order by timestamp_ns desc limit 25",
    "select sum(length(body)) as n, sum(log_attributes_int['size']) as t, min(trace_id) as a, count(log_attributes['long']) as c, sum(length(log_attributes['long'])) as d from logs",
]


# How many requests of how many rows, and what the server is told beside. A pack is gathered from files of one row group, holds the words whose
# rows take 512 bytes and more in each, and is read where there are eight files or more.
MAKES = {
    "written": (16, 500, ["--merge=false", "--row-group-rows", "300"]),
    "merged": (16, 500, ["--merge-factor", "3", "--merge-min-level-rows", "500", "--merge-target-rows", "4000"]),
    "packed": (9, 5000, ["--merge=false"]),
}


def make(programs, name, port, table):
    """The table, of a hundred rows a minute."""
    run = base.make(name)
    requests, rows, flags = MAKES[table]
    flags = flags + ["--index", "time-buckets,group-counts,seg3,positions,fields,minutes,keys,any-script,attributes"]  # as it comes, and the rows' own attributes with it
    server = base.Server(programs, f"{name}-s", port, run, flags=["--commit-interval-secs", "0.1", "--max-batch-age-secs", "0.2", "--max-segment-age-secs", "0.05", *flags])
    if not server.start():
        raise SystemExit("the server did not start: " + server.program.said())
    rng, sent = random.Random(name.split("-")[-1]), 0
    for k in range(requests):
        def one(i):
            n = k * rows + i
            body = " ".join([rng.choice(WORDS) for _ in range(6)] + [f"w{rng.randrange(400)}", f"n{n}"])
            more = [{"key": b"id", "value": {"string_value": b"id-%d" % n}}, {"key": b"kind", "value": {"string_value": b"k%d" % (n % 5)}}, {"key": b"size", "value": {"int_value": n}}]
            more += [{"key": b"long", "value": {"string_value": b"%d-" % n * 900}}] if n % 97 == 0 else []
            return r.row("logs", None, {"time_unix_nano": r.BASE_NS + n * 600_000_000, "severity_number": rng.choice((5, 9, 9, 13, 17)), "body": {"string_value": body.encode()}, "attributes": more, "trace_id": b"%016d" % n})
        status, said = server.send(r.request("logs", {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": b"s%d" % (k % 6)}}]}}}, one, rows))
        if status != 200:
            raise SystemExit(f"a request of the table got {status} {said}")
        sent += rows
        if server.committed(sent, 60) != sent:
            raise SystemExit("the table's rows were not committed")
    time.sleep(2)  # a merge that is due
    server.program.signal(15)
    server.program.process.wait(60)
    if table == "packed":
        subprocess.run([f"{programs}/siglake", "pack", "--table", server.table, "--min-files", "1"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    return f"{run}/t/logs"


def kind_of(path):
    name = os.path.basename(path)
    if name.endswith(".parquet"):
        return "rows"
    if name.endswith(".puffin"):
        return "index"
    if name.endswith(".ktp"):
        return "pack"
    for end, kind in ((".files.json.zst", "list of files"), (".avro", "list of manifests" if name.startswith("snap") else "manifest"), ("version-hint.text", "version hint"), (".metadata.json", "metadata")):
        if name.endswith(end):
            return kind
    return "aggregates" if name.startswith("agg") else re.sub(r"[0-9a-f-]{6,}|\d+", "..", name)


def zstd(data, *words):
    p = subprocess.run(["zstd", "-q", "-c", *words], input=data, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    return p.stdout if p.returncode == 0 else None


def altered(rng, raw):
    """Bytes with a few of them others, or more, or fewer."""
    out = bytearray(raw)
    for _ in range(rng.choice((1, 1, 1, 2, 4))):
        if not out:
            break
        at, how = rng.randrange(len(out)), rng.randrange(6)
        if how == 0:
            out[at] ^= 1 << rng.randrange(8)
        elif how == 1:
            out[at] = rng.choice((0, 1, 0x7F, 0x80, 0xFF, rng.randrange(256)))
        elif how == 2:
            out[at:at + 1] = rng.choice((b"\xff\xff\xff\xff\x0f", b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01", b"\x80\x80\x40"))  # a number of seven bits a byte that is large
        elif how == 3:
            del out[at:at + rng.randrange(1, 9)]
        elif how == 4:
            out[at:at] = bytes(rng.randrange(256) for _ in range(rng.randrange(1, 9)))
        else:
            other = rng.randrange(len(out))
            out[at:at + 8] = out[other:other + 8]
    return bytes(out)


def numbers_altered(rng, text):
    """JSON with one of its numbers another."""
    found = [m for m in re.finditer(rb"-?\d+", text)]
    if not found:
        return altered(rng, text)
    m = rng.choice(found)
    return text[:m.start()] + str(rng.choice((0, 1, -1, 2 ** 31, 2 ** 32, 2 ** 63 - 1, 2 ** 64 - 1, int(m.group()) + 1, int(m.group()) * 2))).encode() + text[m.end():]


def raw(rng, data):
    how = rng.choice(["a bit", "a bit", "a byte", "a run of nothing", "bytes lost", "cut short", "empty", "gone"])
    at = rng.randrange(max(len(data), 1))
    if how == "a bit":
        return how, data[:at] + bytes([data[at] ^ 1 << rng.randrange(8)]) + data[at + 1:]
    if how == "a byte":
        return how, data[:at] + bytes([rng.randrange(256)]) + data[at + 1:]
    long = rng.choice((8, 64, 512, 4096))
    return how, {"a run of nothing": data[:at] + bytes(min(long, len(data) - at)) + data[at + long:], "bytes lost": data[:at] + data[at + long:], "cut short": data[:at], "empty": b"", "gone": None}[how]


def sealed_index(rng, data):
    """One of the parts of an index file, its checksum made right."""
    size = struct.unpack("<I", data[-12:-8])[0]
    footer = json.loads(data[-12 - size:-12])
    blob = rng.choice(footer["blobs"])
    at, end = blob["offset"], blob["offset"] + blob["length"]
    body = data[at:end]
    if blob["type"] == "siglake-keys-table-v1":
        part, new = "table of keys", altered(rng, body[:-4])
        new += struct.pack("<I", zlib.crc32(new))
    elif blob["type"] == "siglake-keys-v1":
        part, new = "keys", altered(rng, body)  # whose sums are left as they were: judged as `raw` is
    elif body[-4:] == b"KIDS":
        offset, length, _, version = struct.unpack("<QQIB", body[-25:-4])
        directory = altered(rng, body[offset:offset + length])
        if directory[-4:] == b"KRN1" and len(directory) > 12:
            first = struct.unpack("<I", directory[-12:-8])[0]
            if first + 12 <= len(directory):
                directory = directory[:-8] + struct.pack("<I", zlib.crc32(directory[-12 - first:-12])) + b"KRN1"
        part, new = "directory", body[:offset] + directory + struct.pack("<QQIB", offset, len(directory), zlib.crc32(directory), version) + b"KIDS"
    else:
        part, new = "another part", altered(rng, body)
    grown = len(new) - len(body)
    for other in footer["blobs"]:
        if other is blob:
            other["length"] += grown
        elif other["offset"] >= end:
            other["offset"] += grown
    said = json.dumps(footer, separators=(",", ":")).encode()
    return part, data[:at] + new + data[end:-16 - size] + b"PFA1" + said + struct.pack("<II", len(said), 0) + b"PFA1"


def sealed_pack(rng, data):
    """The directory of a pack, or its tally."""
    offset, stored, length, _, version = struct.unpack("<QIIIB", data[-25:-4])
    directory = zstd(data[offset:offset + stored], "-d")
    if rng.random() < 0.5:
        raw_new = altered(rng, directory)
        new = zstd(raw_new)
        return "directory", data[:offset] + new + struct.pack("<QIIIB", offset, len(new), len(raw_new), zlib.crc32(raw_new), version) + data[-4:]
    # The tally is a frame that ends where the directory begins: its length is the last number the directory says.
    shift = value = 0
    tail = directory[-5:]
    start = max((i + 1 for i in range(len(tail) - 1) if tail[i] < 0x80), default=0)
    for byte in tail[start:]:
        value |= (byte & 0x7F) << shift
        shift += 7
    frame = data[offset - value:offset]
    tally = zstd(frame[8:], "-d") if value > 8 else None
    if not tally:
        return None
    changed = altered(rng, tally)
    frame = struct.pack("<II", len(changed), zlib.crc32(changed)) + zstd(changed)
    at = offset - value + len(frame)
    out, n = b"", len(frame)
    while n >= 0x80:
        out, n = out + bytes([n & 0x7F | 0x80]), n >> 7
    directory = directory[:-(len(tail) - start)] + out + bytes([n])
    new = zstd(directory)
    return "tally", data[:offset - value] + frame + new + struct.pack("<QIIIB", at, len(new), len(directory), zlib.crc32(directory), version) + data[-4:]


def sealed(rng, kind, data):
    if kind == "index":
        return sealed_index(rng, data)
    if kind == "pack" and data[-4:] == b"KTPK":
        return sealed_pack(rng, data)
    if kind == "list of files":
        said = zstd(data, "-d")
        return said and ("numbers", zstd(numbers_altered(rng, said)))
    if kind == "metadata":
        return "numbers", numbers_altered(rng, data)
    if kind in ("manifest", "list of manifests"):
        return "bytes", altered(rng, data)
    return None


class Lane:
    def __init__(self, args, i, found, lock, counted):
        self.args, self.i, self.found, self.lock, self.counted = args, i, found, lock, counted
        # Each has tables of its own, made and not copied: a table's files name one another by where they lie.
        self.rng = random.Random(args.seed * 1000 + i)
        self.tables = {name: make(args.programs, f"{args.label}-{i}-{name}", args.port + 50 + i, name) for name in MAKES}
        self.known = {}

    def ask(self, programs, table, flags, port):
        """What each question is told, whether the reader ended, the most it held."""
        try:
            reader = base.Reader(programs, f"{self.args.label}-{self.i}-r", port, {"logs": f"file://{table}"}, limit="3G", flags=flags, log=f"{self.args.out}/reader-{self.i}.log")
        except RuntimeError as e:  # it may refuse a table that it cannot read
            return [("not started", str(e)[-300:])], False, 0
        got = []
        try:
            for sql in ASK:
                a = reader.ask(sql, seconds=SECONDS, whole=True)
                got.append((a.status, json.dumps(json.loads(a.body)["rows"]) if a.status == 200 else a.body[:300].decode(errors="replace")))
                if a.status in ("ENDED", "TIMEOUT") or a.seconds > SECONDS:
                    break
            peak = reader.program.peak() or 0
            return got, not reader.program.alive(), peak
        finally:
            reader.stop()

    def right(self, name, road):
        if (name, road) not in self.known:
            got, ended, _ = self.ask(self.args.programs, self.tables[name], ROADS[road], self.args.port + self.i)
            if ended or any(s != 200 for s, _ in got):
                raise SystemExit(f"the table as it was made is not answered by the road {road!r}: {[x for x in got if x[0] != 200][:1]}")
            self.known[name, road] = [x for _, x in got]
            if road != "as it comes" and self.known[name, road] != self.right(name, "as it comes"):
                raise SystemExit(f"the table as it was made has other answers by the road {road!r}")
        return self.known[name, road]

    def judged(self, sure, got, ended, peak, right):
        """The faults of one trial, and what became of it in a word. Where it is `sure` that no checksum was made right another answer is one."""
        last = got[-1][0]
        if ended:
            return ["the reader ended"], "ended"
        if last == "TIMEOUT":
            return [f"no answer in {SECONDS} s"], "late"
        faults = ["over a GiB held"] if peak > MOST else []
        others = [i for i, (status, said) in enumerate(got) if status == 200 and said != right[i]]
        if others and sure:
            faults.append("another answer and no error")
        return faults, "another answer" if others else "refused" if any(s != 200 for s, _ in got) else "as before"

    def go(self, end):
        rng = self.rng
        while time.time() < end:
            name, how = rng.choice(sorted(self.tables)), "raw" if rng.random() < 0.4 else "sealed"
            table = self.tables[name]
            files = collections.defaultdict(list)
            for path in glob.glob(f"{table}/**/*", recursive=True):
                if os.path.isfile(path):
                    files[kind_of(path)].append(path)
            # What the newest version names is what is read; of the versions before it nothing is.
            for kind in ("metadata", "list of files"):
                files[kind] = sorted(files[kind], key=lambda p: int((re.findall(r"v(\d+)\.", p) or ["99999"])[0]))[-2:]
            files.pop("aggregates", None)  # which are the server's: no reader reads them
            kinds = [k for k in sorted(files) if files[k] and (not self.args.only or self.args.only in k)]
            if not kinds:
                continue  # one of the tables has no pack
            kind = rng.choice(kinds)
            path, road = rng.choice(sorted(files[kind])), rng.choice(sorted(ROADS))
            if kind == "pack" and rng.random() < 0.5:
                road = "no tallies"  # with one, little else of a pack is read
            with open(path, "rb") as f:
                was = f.read()
            made = raw(rng, was) if how == "raw" else sealed(rng, kind, was)
            if not made or made[1] == was:
                continue
            part, now = made
            right = self.right(name, road)
            try:
                self.put(path, now)
                got, ended, peak = self.ask(self.args.programs, table, ROADS[road], self.args.port + self.i)
                sure = how == "raw" or part == "keys"  # no sum was made right
                faults, became = self.judged(sure, got, ended, peak, right)
                beside = None
                if faults and self.args.beside:
                    there = self.ask(self.args.beside, table, ROADS[road], self.args.port + self.i)
                    if ROADS[road] and "unexpected argument" in there[0][0][1]:  # an older build may not have the switch
                        there = self.ask(self.args.beside, table, [], self.args.port + self.i)
                    beside = self.judged(sure, *there, right)
            finally:
                self.put(path, was)
            with self.lock:
                self.counted[f"{how}: {kind}, {part}"][became] += 1
                for status, _ in got:
                    self.counted["replies"][str(status)] += 1
                for fault in faults:
                    which = [ASK[i] for i, (s, x) in enumerate(got) if s != 200 or x != right[i]][:1]
                    keep = f"{self.args.out}/spoiled-{sum(self.counted['kept'].values())}"
                    self.counted["kept"]["files"] += 1
                    if self.counted["kept"]["files"] <= 400 and now is not None:
                        with open(keep, "wb") as f:
                            f.write(now)
                    self.found.add(f"{fault}: {how}, {kind}, {part}", len(now or b""), {"road": road, "table": name, "file": os.path.relpath(path, table), "spoiled": keep, "asked": which, "told": [x for x in got if x[0] != 200][:1], "GiB": round(peak / base.GIB, 2), "beside": beside}, f"{road}\n{os.path.relpath(path, table)}\n{(which or [''])[0]}")

    @staticmethod
    def put(path, data):
        if data is None:
            os.remove(path)
            return
        with open(path, "wb") as f:
            f.write(data)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=60)
    p.add_argument("--beside", help="the programs of another build, which each fault is tried on as well")
    p.add_argument("--lanes", type=int, default=12)
    p.add_argument("--only", help="kinds of file with this in their name")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--port", type=int, default=30100)
    p.add_argument("--label", default="stored")
    args = p.parse_args()
    args.out = os.path.abspath(args.out)
    os.makedirs(args.out, exist_ok=True)
    os.makedirs(base.ROOT, exist_ok=True)
    r.load()
    began = time.time()
    found, lock, counted, wrong = base.Found(args.out, "stored"), threading.Lock(), collections.defaultdict(collections.Counter), []

    def run(i):
        try:
            Lane(args, i, found, lock, counted).go(began + args.minutes * 60)
        except BaseException as e:  # a lane that ends is said, and the others go on
            wrong.append(f"{type(e).__name__}: {e}")
            raise

    crew = [threading.Thread(target=run, args=(i,)) for i in range(args.lanes)]
    for c in crew:
        c.start()
    for c in crew:
        c.join()
    counted.pop("kept", None)
    for kind in sorted(counted):
        print(json.dumps({"kind": kind, **dict(counted[kind])}), flush=True)
    rows = found.write()
    if wrong or len(counted) < 2:
        raise SystemExit(f"it did not run as it should: {wrong[:3]}")
    raise SystemExit(1 if any(not x["allowed"] for x in rows) else 0)


if __name__ == "__main__":
    main()
