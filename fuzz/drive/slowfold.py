"""Late rows put together with the log and the scratch directory on a slow disk of their own, as on a network volume, and the
table elsewhere: is the server killed for pages it has written and the disk has not taken?

    python3 slowfold.py PROGRAMS OUT --slow DIR [--label slowfold] [--mb 125] [--only plain|long] [--late 5020000] [--letters 1000] [--limit 3G]

`plain`: that many late rows with a random text of their own each, and no long one. `long`: two requests that each say a random
text of 2 MiB once over 1,996 late rows. The disk is held to `--mb` megabytes a second by the group's `io.max` on the device DIR
is on; what it makes there is DIR/LABEL, and it empties no directory of that name that it did not make. The group's memory is looked at fifty times a second; what is told is the moment with the most in pages not yet on the disk.
"""
import argparse
import gzip
import json
import os
import random
import shutil
import subprocess
import threading
import time
from concurrent.futures import ProcessPoolExecutor

import base
import late
import longnames
import requests_grown as r
import tablefiles

DAY = 86_400 * 10 ** 9


def some_words(k, letters):
    """So many letters of words, of twenty thousand that are the same in every request, the common ones often."""
    some = random.Random(1)
    known = ["".join(some.choice("etaoinshrdlucmfwypvbgkqjxz"[: 8 + i % 18]) for _ in range(2 + i % 9)) for i in range(20_000)]
    some = random.Random(k + 2)
    out, size = [], 0
    while size < letters + 100:
        more = " ".join(known[int(20_000 * some.random() ** 6)] for _ in range(1000)) + " "
        out.append(more)
        size += len(more)
    return "".join(out).encode()[:letters + 100]


def one(k, each, letters, words=False):
    """Request `k`: `each` late rows of either of two days, each with its own text, and twenty times as many of today without."""
    r.load()
    number = r.field("ScopeLogs", "log_records")["number"]
    out, pool = [], os.urandom(each * letters + letters).hex().encode() if not words else some_words(k, 2 * (each * letters + letters))
    mark = (0x1122334455667788).to_bytes(8, "little")
    text = b"\x00" * letters
    before, after = r.framed(number, r.encoded("LogRecord", {"time_unix_nano": 0x1122334455667788, "body": {"string_value": text}})).split(mark)
    head, tail = after.split(text)
    for d in (3, 4):
        for i in range(each):
            at = ((d - 3) * each + i) * letters
            out.append(before + (late.BASE - d * DAY + (k * each + i) * 1000).to_bytes(8, "little") + head + pool[at:at + letters] + tail)
    today = r.framed(number, r.encoded("LogRecord", {"time_unix_nano": late.BASE + k}))
    return gzip.compress(late.under("logs", {}, today * (each * 21) + b"".join(out)), 1), each * 23


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--slow", required=True)
    p.add_argument("--mb", type=int, default=125)
    p.add_argument("--only", choices=["plain", "long"], default="plain")
    p.add_argument("--words", action="store_true", help="texts of words, not of random letters")
    p.add_argument("--late", type=int, default=5_020_000)
    p.add_argument("--letters", type=int, default=1000)
    p.add_argument("--limit", default="3G")
    p.add_argument("--port", type=int, default=31900)
    p.add_argument("--label", default="slowfold")
    p.add_argument("--wait", type=float, default=900)
    p.add_argument("--quiet", type=int, default=5)
    p.add_argument("--pace", type=float, help="rows a second, instead of as fast as they are taken")
    p.add_argument("--flags", default="", help="more for the server, with blanks between")
    p.add_argument("--starts", type=int, default=2, help="how often one that ended is started again")
    p.add_argument("--keep", help="a directory where the table and the log of one that ended are kept")
    p.add_argument("--as-is", action="store_true", help="none of this driver's own flags but the scratch directory")
    p.add_argument("--cut", choices=["sent", "files"], help="kill the server once the rows are sent, or once they are in files, and keep what it leaves (--keep)")
    p.add_argument("--tables", type=int, default=1, help="so many tables of one server, the requests to each in turn; each is sent `--late` rows")
    p.add_argument("--then", help="flags for one start more, if all of those end")
    args = p.parse_args()
    r.load()
    os.makedirs(args.out, exist_ok=True)
    args.slow, args.keep = base.given(args.slow), args.keep and base.given(args.keep)
    table, slow = base.make(args.label), base.make(args.label, args.slow)
    os.makedirs(slow + "/scratch")
    os.environ["SIGLAKE_FUZZ_WRITE_MB"], os.environ["SIGLAKE_FUZZ_WRITE_ON"] = str(args.mb), args.slow
    flags = ["--scratch-dir", slow + "/scratch", "--merge-quiet-secs", str(args.quiet), "--merge-fold-day-rows", "0", *(["--merge-old-after-secs", "1"] if args.only == "long" else ["--merge-target-rows", str(args.late)]), *args.flags.replace("+", " ").split()]
    if args.as_is:
        flags, args.quiet = [*flags[:2], *args.flags.replace("+", " ").split()], 45  # it is quiet for 30 s first
    names = ["logs", *(f"other{i}" for i in range(1, args.tables))]
    if args.tables > 1:
        flags += ["--tables-root", f"file://{table}/t", "--new-tables"]

    def seen_in_files():
        return tablefiles.together([f"{table}/t/" + ("" if n == "logs" else "default/") + n for n in names])

    server = base.Server(args.programs, f"{args.label}-s", args.port, slow, limit=args.limit, flags=late.known(args.programs, flags))
    server.table, server.quiet = f"file://{table}/t/logs", args.quiet
    seen, faults, over, worst = {"build": args.programs, "what": args.only, "limit": args.limit, "MB a second": args.mb, "late": args.late, "flags": args.flags, "pace": args.pace}, [], threading.Event(), {"unwritten": 0}
    top = {"anon": 0, "put by": 0}
    phase, own = ["rows are taken in"], {}
    folding = [None, None]

    def look():
        while not over.is_set():
            text = server.program._read("memory.stat") if getattr(server, "program", None) else ""
            v = {a: int(b) >> 20 for a, b in (line.split() for line in text.splitlines()) if a in ("anon", "file", "file_dirty", "file_writeback")}
            if v:
                by = late.put_by(server.program.pid) >> 20 if server.program.pid else 0
                if by > 1:
                    folding[0], folding[1] = folding[0] or time.time(), time.time()
                top["anon"], top["put by"] = max(top["anon"], v["anon"]), max(top["put by"], by)
                now = phase[0] + (", rows put by" if by > 1 else "")
                own[now] = max(own.get(now, 0), v["anon"])
                if v["file_dirty"] + v["file_writeback"] > worst["unwritten"]:
                    worst.update(v, unwritten=v["file_dirty"] + v["file_writeback"], put_by=by, folding=by > 1)
            time.sleep(0.02)

    def told():
        """Once a second: the phase, the kernel's count, the scratch, and every figure the server tells of itself."""
        with open(f"{args.out}/{args.label}-{int(time.time())}-{os.path.basename(args.programs)}-{args.late}.told", "w") as f:
            while not over.is_set():
                at = time.time()
                page = base.get(args.port, "/metrics", timeout=2)
                text = server.program._read("memory.stat") if getattr(server, "program", None) else ""
                anon = next((int(line.split()[1]) >> 20 for line in text.splitlines() if line.startswith("anon ")), 0)
                page = page.decode(errors="replace") if isinstance(page, bytes) else str(page or "")
                f.write(json.dumps({"at": round(at, 1), "phase": phase[0], "anon": anon, "put by": late.put_by(server.program.pid) >> 20 if server.program.pid else 0, **{a[8:]: float(b) for a, _, b in (line.partition(" ") for line in page.splitlines()) if a.startswith("siglake_") and "{" not in a}}) + "\n")
                f.flush()
                time.sleep(max(0, at + 1 - time.time()))

    def kept(want):
        """The table and the log as they stand, for `stuck.py`; each names its files by their whole path."""
        keep = base.make(args.label, args.keep)
        subprocess.run(["cp", "-a", "--reflink=auto", table, keep + "/table"], check=True)
        subprocess.run(["cp", "-a", slow, keep + "/slow"], check=True)
        with open(keep + "/what.json", "w") as f:
            json.dump({"table": table, "slow": slow, "rows": want, "flags": flags, "build": args.programs, "limit": args.limit, "mb": args.mb, "on": args.slow, "tables": names}, f)

    try:
        if not server.start(30):
            raise SystemExit("the server did not start: " + server.program.said())
        threading.Thread(target=look, daemon=True).start()
        threading.Thread(target=told, daemon=True).start()
        want, began = 0, time.time()
        if args.only == "long":
            say = next(x for x in longnames.places() if x[:2] == ("logs", "the resource's service.instance.id"))[3]
            for k in range(2):
                body, counts = longnames.request("logs", 1, say, k, 2 << 20, random.Random(k))
                status, _ = server.send(gzip.compress(body, 1), {"content-encoding": "gzip"})
                want += sum(counts.values()) * (status == 200)
        else:
            each, asked, to = 500, -1, None
            with ProcessPoolExecutor(6) as pool:
                n, waiting = args.late // (2 * each) * args.tables, []
                for k in range(n):
                    waiting.append(pool.submit(one, k, each, args.letters, args.words))
                    while len(waiting) > 40 or k == n - 1 and waiting:
                        z, rows = waiting.pop(0).result()
                        if args.pace:
                            time.sleep(max(0, began + (want + rows) / args.pace - time.time()))
                        for _ in range(100):
                            to = names[(asked := asked + 1) % len(names)] if _ == 0 else to
                            status, _said = server.send(z, {"content-encoding": "gzip"} | ({"siglake-table": to} if to != "logs" else {}))
                            if status not in (429, 503):
                                break
                            time.sleep(0.2)
                        if status != 200:
                            faults.append(f"a request got {status}")
                        want += rows * (status == 200)
                        if not server.program.alive():
                            break
                    if not server.program.alive():
                        break
        seen["sent in"], phase[0] = round(time.time() - began), "the last are written"
        if args.cut == "sent" and server.program.alive():
            server.stop()
            kept(want)
            how = "rest"
        elif server.committed(want, args.wait) is not None:
            f = seen_in_files()
            seen["before"] = {k: f[k] for k in ("files", "late files", "folded", "rows")}
            phase[0] = "after all is in files"
            end = time.time() + 60 * (args.cut is None)
            while time.time() < end and server.program.alive() and not (server.metric("siglake_folds") or folding[0]):
                time.sleep(0.1)
            if args.cut:
                server.stop()
                kept(want)
                how = "rest"
            else:
                how = late.at_rest(server, "all", args.wait)
        else:
            how = "ended"
        if os.path.exists(slow + "/server.log"):
            shutil.copy(slow + "/server.log", f"{args.out}/{os.path.basename(args.programs)}-{args.late}-{args.limit}-{int(began)}.log")
        if how != "rest":
            faults.append(f"server {how}" + (f" {server.program.how()}" if how == "ended" else ""))
            if how == "ended":
                seen["words"] = server.program.said()
                if args.keep:
                    kept(want)
                seen["started again"] = []
                for k in range(args.starts + bool(args.then)):
                    if k == args.starts:  # and once with what is to keep it up
                        phase[0] = "started with " + args.then
                        server.args = (*server.args[:5], (*server.args[5], *late.known(args.programs, args.then.split("+"))), *server.args[6:])
                    at = time.time()
                    how = server.start(120) and late.at_rest(server, "all", args.wait)
                    seen["started again"].append([how, round(time.time() - at)])
                    if how == "rest":
                        break
                    server.stop()
        f = seen_in_files()
        seen["after"] = {k: f[k] for k in ("files", "late files", "folded", "rows")}
        if f["rows"] != want and args.cut != "sent":
            faults.append(f"{f['rows']} rows in files of {want}")
        seen["folds"], seen["left"] = server.metric("siglake_folds"), server.metric("siglake_folds_left")
    finally:
        over.set()
        server.stop()
        seen["rows"], seen["at the worst"], seen["at the most"], seen["own memory, MiB"] = want, worst, top, own
        seen["rows were put by for"] = folding[0] and round(folding[1] - folding[0], 1)
        print(json.dumps({"faults": faults, **seen}), flush=True)
        base.remove(args.label, args.slow)
        base.remove(args.label)


if __name__ == "__main__":
    main()
