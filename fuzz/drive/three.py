"""Full batches of ordinary rows of all three signals at once, to a server of one worker: does it live in its memory?

    python3 three.py PROGRAMS OUT [--minutes 10] [--lanes 2] [--limit 3G] [--workers 1] [--times 2]

Logs go to the server's own table, spans and metric points to the workspace's. Each table is sent `--times` batches of half a
million rows as fast as the server takes them, from two senders each. `left alone`: the requests go on until all are taken.
`killed`: the batches are let grow, the server is killed with all of it in its log, and started. What is told is the server's
own memory (`RssAnon`), looked at a hundred times a second, and not its group's charge, which counts pages of files.
"""
import argparse
import gzip
import json
import multiprocessing
import os
import queue
import random
import threading
import time

import base
import behind
import late
import longnames
import requests_grown as r
import tablefiles

ROWS, BATCH = 12_500, 524_288
TEXTS = [(400, True), (940, True), (120, True), (940, False)]  # letters of a row, and whether of a few hundred words
FIXED = {b"http.request.method": b"GET", b"http.route": b"/api/v1/orders/{id}", b"k8s.pod.name": b"checkout-7d9f8b6c5-x2x7q", b"deployment.environment": b"production", b"user_agent.original": b"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36"}


def template(sig, size):
    at, when, text = r.levels(sig), 0x1122334455667788, b"\x00" * size
    said = {"start_time_unix_nano" if sig == "traces" else "time_unix_nano": when, "attributes": [{"key": k, "value": {"string_value": v}} for k, v in [*FIXED.items(), (b"words", text)]]}
    row = r.framed(r.field(at[-2], r.SIGNALS[sig][1][-1])["number"], r.encoded(at[-1], said))
    before, after = row.split(when.to_bytes(8, "little"))
    return (before, *after.split(text))


def request(sig, of, size, words, k):
    before, head, tail = of
    if words:
        rng = random.Random(k)
        pool = b" ".join(b"%s=%d" % (rng.choice(behind.WORDS), rng.randrange(10 ** rng.randrange(1, 7))) for _ in range(100_000))
    else:
        pool = os.urandom(1 << 21).hex().encode()
    texts = (pool[a:a + size] for a in ((i * 7919) % (len(pool) - size) for i in range(ROWS)))
    inner = b"".join(before + (late.BASE + (k * ROWS + i) * 1000).to_bytes(8, "little") + head + x + tail for i, x in enumerate(texts))
    above = {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": b"service-%d" % (k % 40)}}]}}}
    return gzip.compress(late.under(sig, above, inner), 1)


def attempt(args, name, port, w):
    r.load()
    size, words = w["text"]
    count, faults, seen = args.times * BATCH // ROWS + 1, [], {}
    for part in ("left alone", "killed"):
        if args.part and part != args.part:
            continue
        run = base.make(name)
        flags = late.known(args.programs, ["--tables-root", f"file://{run}/t", "--new-tables", *args.flags.split()])
        server = base.Server(args.programs, f"{name}-s", port, run, limit=args.limit, workers=args.workers, flags=[*flags, *(["--max-batch-age-secs", "120"] if part == "killed" else [])])
        held, what, sent, lock = longnames.Held(), {}, {s: 0 for s in w["signals"]}, threading.Lock()
        held.server, seen[part] = server, what
        if not server.start(30):
            raise RuntimeError("the server did not start: " + server.program.said())
        todo = {s: queue.Queue(4) for s in w["signals"]}
        waits = []

        def make(s):
            of = template(s, size)
            for k in range(count):
                todo[s].put(request(s, of, size, words, k))
            for _ in range(2):
                todo[s].put(None)

        def send(s):
            for z in iter(todo[s].get, None):
                for _ in range(200):
                    if not server.program.alive():
                        break
                    status, _ = server.send(z, {"content-encoding": "gzip"}, r.SIGNALS[s][3])
                    if status not in (429, 503):
                        break
                    waits.append(status)
                    time.sleep(0.2)
                with lock:
                    sent[s] += ROWS * (status == 200)

        table = {s: f"{run}/t/logs" if s == "logs" else f"{run}/t/default/{'metrics' if s == 'gauge' else s}" for s in sent}
        rows = lambda s: tablefiles.looked_at(table[s]).get("rows") or 0 if os.path.isdir(table[s] + "/metadata") else 0
        began = time.time()
        crew = [threading.Thread(target=f, args=(s,), daemon=True) for s in sent for f in (make, send, send)]
        for c in crew:
            c.start()
        for c in crew:
            c.join(300)
        what["taken in"], what["told to send again"], what["rows"] = round(time.time() - began, 1), len(waits), dict(sent)
        if part == "killed":
            what["own MiB before the kill"], what["in files then"] = held.anon, sum(rows(s) for s in sent)
            if server.program.alive():
                server.stop()
                server.args = (*server.args[:5], tuple(flags), *server.args[6:])
                held.anon = 0
                if not server.start(120):
                    faults.append("server ended at its start")
        end = time.time() + args.wait
        while time.time() < end and server.program.alive() and any(rows(s) < sent[s] for s in sent):
            time.sleep(0.2)
        what["in files after"] = round(time.time() - began, 1)
        time.sleep(args.after if server.program.alive() else 0)
        what["own MiB"], what["own MiB at the end"] = held.anon, held.now()
        if not server.program.alive():
            faults.append(f"server ended {server.program.how()} ({part})")
            what["words"] = server.program.said()
        for s in sent:
            if server.program.alive() and rows(s) != sent[s]:
                faults.append(f"{rows(s)} rows in files of {sent[s]}: {s} ({part})")
        held.over = True
        server.stop()
        base.remove(name)
    return faults, seen


def work(args, k, todo, done):
    for w in iter(todo.get, None):
        at = time.time()
        try:
            faults, seen = attempt(args, f"{args.label}-{k}", args.port + k, w)
        except Exception as e:
            faults, seen = [], {"driver": repr(e)[:300]}
            for program in list(base.Capped.running):
                program.stop()
        done.put((w, faults, dict(seen, took=round(time.time() - at, 1))))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=10)
    p.add_argument("--lanes", type=int, default=2)
    p.add_argument("--limit", default="3G")
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--times", type=int, default=2)
    p.add_argument("--wait", type=float, default=240)
    p.add_argument("--after", type=float, default=10, help="seconds it is looked at once all is in files")
    p.add_argument("--port", type=int, default=32400)
    p.add_argument("--only", help="one case, by its signals and text: '3 940 letters'")
    p.add_argument("--each", type=int, default=1)
    p.add_argument("--part", help="`left alone` or `killed` alone")
    p.add_argument("--flags", default="", help="more for the server, with blanks between")
    p.add_argument("--label", default="three")
    args = p.parse_args()
    r.load()
    os.makedirs(args.out, exist_ok=True)
    left = iter([{"text": t, "signals": s} for _ in range(args.each) for s in (("logs", "traces", "gauge"), ("logs",)) for t in TEXTS if not args.only or args.only == f"{len(s)} {t[0]} {'words' if t[1] else 'letters'}"])
    context = multiprocessing.get_context("fork")
    todo, done = context.Queue(), context.Queue()
    crew = [context.Process(target=work, args=(args, k, todo, done), daemon=True) for k in range(args.lanes)]
    for c in crew:
        c.start()
    end, out, count, kinds, found = time.time() + args.minutes * 60, 0, 0, {}, base.Found(args.out, "three")
    while True:
        while out < args.lanes and time.time() < end:
            w = next(left, None)
            if w is None:
                break
            todo.put(w)
            out += 1
        if not out:
            break
        w, faults, seen = base.heard(done, crew)
        out, count = out - 1, count + 1
        print(json.dumps({"case": w, "faults": faults, **seen}), flush=True)
        if "driver" in seen:
            found.broke(seen["driver"])
        for x in faults:
            kinds[x] = kinds.get(x, 0) + 1
            found.add(x, 1, {"case": w, **seen}, json.dumps(w))
    found.write()
    print(json.dumps({"cases": count, "kinds of fault": kinds}), flush=True)
    found.end(count)


if __name__ == "__main__":
    main()
