"""Several tables of one server, the store of one of them refusing or slow: do the others' rows go on being committed in their ordinary time?

    python3 tables.py PROGRAMS OUT [--minutes 10] [--lanes 3] [--again FILE]

Three tables, two of logs and one of spans, are sent to all the while. The first gets large rows. After a few seconds its store
refuses every file, or says that it failed where it did not, or takes long over each (`badstore.c`), for half a minute; then it
is sound again. Every tenth of a second the rows in files are set against those acknowledged. A fault is a sound table whose
rows are not in files `--late` seconds after they were acknowledged, a request to one that is not taken, a server that ends,
and, at the end, a table that has not the rows acknowledged for it.
"""
import argparse
import gzip
import json
import multiprocessing
import os
import random
import threading
import time

import base
import catalog
import late
import requests_grown as r
import tablefiles

BAD = {"refuses": (1000, 0, 0, 3), "says it failed": (0, 1000, 0, 3), "slow": (0, 0, 1000, 6), "stands": (0, 0, 1000, 60), "half refuses": (500, 0, 500, 3)}
TABLES = {"bad": ("logs", 900), "good": ("logs", 60), "spans": ("traces", 60)}


def template(sig, size):
    """What stands before a row's time, between it and its text, and after that."""
    at, time, text = r.levels(sig), 0x1122334455667788, b"\x00" * size
    name = "start_time_unix_nano" if sig == "traces" else "time_unix_nano"
    row = r.framed(r.field(at[-2], r.SIGNALS[sig][1][-1])["number"], r.encoded(at[-1], {name: time, "attributes": [{"key": b"w", "value": {"string_value": text}}]}))
    before, after = row.split(time.to_bytes(8, "little"))
    return (before, *after.split(text))


def request(sig, of, rows, size, k):
    """Rows that each have a random text of their own, under a resource that names the request."""
    before, head, tail = of
    pool = os.urandom(rows * size // 2 + size).hex().encode()
    inner = b"".join(before + (late.BASE + i * 1000).to_bytes(8, "little") + head + pool[i * size:(i + 1) * size] + tail for i in range(rows))
    return gzip.compress(late.under(sig, {1: {"resource": {"attributes": [{"key": b"service.name", "value": {"string_value": b"s%d" % k}}]}}}, inner), 1)


def attempt(args, name, port, w):
    r.load()
    run = base.make(name)
    rows_of = {t: (9000, 8000) if t == "bad" else (700, 1100) for t in TABLES}
    templates = {t: template(*TABLES[t]) for t in TABLES}
    rates = f"{run}/rates"

    def say(*of):
        with open(rates + ".new", "w") as f:
            f.write(" ".join(map(str, of)) + "\n")
        os.replace(rates + ".new", rates)

    say(0, 0, 0, 3)
    os.makedirs(f"{run}/scratch")
    env = {"LD_PRELOAD": catalog.bad_store(), "BADSTORE_UNDER": f"{run}/t/default/bad/", "BADSTORE_RATES": rates}
    server = base.Server(args.programs, f"{name}-s", port, run, limit=args.limit, workers=w["workers"], flags=["--tables-root", f"file://{run}/t", "--new-tables", "--commit-interval-secs", "0.2", "--max-batch-age-secs", "0.5", "--scratch-dir", f"{run}/scratch", *late.known(args.programs, w.get("flags", []))], env=env)
    faults, seen, sent, lock, over = [], {"answers": {}}, {t: [] for t in TABLES}, threading.Lock(), threading.Event()

    def send(t):
        sig = TABLES[t][0]
        k = 0
        while not over.is_set():
            rows = rows_of[t][k % 2]
            k += 1
            z = request(sig, templates[t], rows, TABLES[t][1], k)
            status, _ = server.send(z, {"content-encoding": "gzip", "siglake-table": t}, r.SIGNALS[sig][3], timeout=20)
            with lock:
                seen["answers"].setdefault(t, {}).setdefault(str(status), 0)
                seen["answers"][t][str(status)] += 1
                if status == 200:
                    sent[t].append((time.time(), rows))
            time.sleep(w["pause"] if t == "bad" else 0.15)

    def there(t):
        try:
            return tablefiles.looked_at(f"{run}/t/default/{t}").get("rows") or 0
        except (OSError, ValueError, KeyError):
            return None

    worst, at_worst = {t: 0.0 for t in TABLES}, {}
    try:
        if not server.start(30):
            raise RuntimeError("the server did not start: " + server.program.said())
        crew = [threading.Thread(target=send, args=(t,), daemon=True) for t in TABLES]
        for c in crew:
            c.start()
        began, bad, killed = time.time(), False, False
        while time.time() < began + 6 + w["bad"] + 4 and server.program.alive():
            now = time.time() - began
            if now > 6 and not bad:
                say(*BAD[w["how"]])
                bad = True
            if now > 6 + w["bad"] and bad is True:
                say(0, 0, 0, 3)
                bad = "over"
            if w.get("kill") and not killed and now > 6 + w["bad"] * 0.7:
                killed = True
                server.stop()
                if not server.start(60):
                    faults.append("the server does not start after a kill, the store of one table being bad")
                    break
            for t in ("good", "spans"):
                have = there(t)
                if have is None:
                    continue
                with lock:
                    total, oldest = 0, None
                    for when, rows in sent[t]:
                        total += rows
                        if total > have:
                            oldest = when
                            break
                behind = time.time() - oldest if oldest else 0
                if behind > worst[t] and not (killed and now < 6 + w["bad"] * 0.7 + 8):
                    worst[t], at_worst[t] = behind, round(now, 1)
            time.sleep(0.1)
        over.set()
        for c in crew:
            c.join(30)
        if not server.program.alive():
            faults.append(f"server ended {server.program.how()}")
            seen["words"] = server.program.said()
            server.start(60)
        end, want = time.time() + args.wait, {t: sum(n for _, n in sent[t]) for t in TABLES}
        while time.time() < end and any((there(t) or 0) < want[t] for t in TABLES):
            time.sleep(0.2)
        seen["all there after"] = round(time.time() - end + args.wait, 1)
        for t in TABLES:
            f = tablefiles.looked_at(f"{run}/t/default/{t}")
            unsure = sum(n for s, n in seen["answers"][t].items() if s not in ("200", "503", "429"))
            if f.get("rows", 0) < want[t] or f.get("rows", 0) > want[t] and not unsure:
                faults.append(f"{'fewer' if f.get('rows', 0) < want[t] else 'more'} rows in files than were acknowledged: {t}")
                seen.setdefault("rows", {})[t] = (f.get("rows"), want[t])
            faults += [f"{t}: {str(x)[:120]}" for x in f["amiss"]]
        for t in ("good", "spans"):
            if worst[t] > args.late:
                faults.append(f"a sound table's rows wait for another's store: {t}")
            if set(seen["answers"].get(t, {})) - {"200"} and not w.get("kill"):
                faults.append(f"a sound table's requests are not taken: {t}")
        seen["behind at the most"], seen["at"] = {t: round(x, 1) for t, x in worst.items() if t != "bad"}, at_worst
        seen["rows sent"] = want
        seen["GiB"] = round((server.program.peak() or 0) / base.GIB, 2)
    finally:
        over.set()
        server.stop()
        base.remove(name)
    return faults, seen


def plan(rng):
    while True:
        for kill in (False, True):
            for how in BAD:
                yield {"how": how, "bad": 25, "kill": kill, "workers": rng.choice((1, 2)), "pause": rng.choice((0.05, 0.3)), "flags": rng.choice(([], ["--max-uploads-mb", "64"]))}


def work(args, k, todo, done):
    for w in iter(todo.get, None):
        at = time.time()
        try:
            faults, seen = attempt(args, f"{args.label}-{k}", args.port + 2 * k, w)
        except Exception as e:
            faults, seen = [], {"driver": repr(e)[:300]}
            for program in list(base.Capped.running):
                program.stop()
        done.put((w, sorted(set(faults)), dict(seen, took=round(time.time() - at, 1))))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=10)
    p.add_argument("--lanes", type=int, default=3)
    p.add_argument("--limit", default="3G")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--late", type=float, default=8, help="seconds a sound table's rows may wait")
    p.add_argument("--wait", type=float, default=90)
    p.add_argument("--port", type=int, default=31850)
    p.add_argument("--label", default="tables")
    p.add_argument("--again")
    args = p.parse_args()
    r.load()
    os.makedirs(args.out, exist_ok=True)
    if args.again:
        with open(args.again) as f:
            left = iter([json.loads(line) for line in f if line.strip()])
    else:
        left = plan(random.Random(args.seed))
    context = multiprocessing.get_context("fork")
    todo, done = context.Queue(), context.Queue()
    crew = [context.Process(target=work, args=(args, k, todo, done), daemon=True) for k in range(args.lanes)]
    for c in crew:
        c.start()
    end, out, kinds, count, found = time.time() + args.minutes * 60, 0, {}, 0, base.Found(args.out, "tables")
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
        print(json.dumps({"case": w["how"] + (", killed" if w.get("kill") else ""), "faults": faults, **seen, "again": w}), flush=True)
        if "driver" in seen:
            found.broke(seen["driver"])
        for x in faults:
            kinds[x] = kinds.get(x, 0) + 1
            found.add(f"{w['how']}: {x}", 1, {"case": w, **seen}, json.dumps(w))
    for _ in crew:
        todo.put(None)
    found.write()
    print(json.dumps({"cases": count, "kinds of fault": kinds}), flush=True)
    found.end(count)


if __name__ == "__main__":
    main()
