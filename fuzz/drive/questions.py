"""Questions that grow: every form of the grammar said within itself, beside itself, and over names that are used twice, one at a time and in
pairs, each at 2, 4, 8 ... until it costs a reader out of proportion to its bytes, or is refused.

    python3 questions.py <directory of the programs> <directory for what is found> [--minutes 30] [--seed 1] [--readers 12] [--allowed file.json]
    python3 questions.py <directory of the programs> <directory> --ask <file with a question>     # one again

A fault is a reader that ends; a reply of 5xx other than 503, 504 and 507; more than SECONDS of processor time, or a question given up by its time;
more than GIVES bytes of memory for each 4 KiB of question; and a processor still busy after the asker had its answer. What a number in the question asks for
(a million rows) is the asker's own and only ends, 5xx and a busy reader count there."""
import argparse
import json
import math
import multiprocessing
import os
import random
import re
import sys
import time

import base
import forms

SECONDS, GIVES, MOST_BYTES = 5.0, base.GIB, 64 << 10
CONSTANTS = "(select 1 as a, 1 = 1 as b, 'a' as s, [1] as l, timestamp '2026-01-01T00:00:00Z' as t, interval '1 day' as i, named_struct('x', 1) as r, map(['x'], ['a']) as m) q0"
STORED = "(select cast(severity_number as bigint) as a, severity_number > 1 as b, body as s, [severity_number] as l, timestamp as t, interval '1 day' as i, named_struct('x', severity_number) as r, log_attributes as m from logs) q0"
SINKS = {
    "select": "select {x} as x from {base}", "where": "select count(*) as n from {base} where ({x}) is not null", "order by": "select 1 as n from {base} order by {x} limit 1",
    "group by": "select count(*) as n from {base} group by {x}", "join on": "select count(*) as n from {base} join (select 1 as z) z on ({x}) is not null", "window": "select count(*) over (order by {x}) as n from {base} limit 1",
    "distinct": "select distinct {x} as x from {base}", "having": "select count(*) as n from {base} group by a having max(({x}) is not null)",
}
LAST = {
    "counted": "select count(*) as n from {p}", "unnamed": "select 1 as n", "selected": "select a from {p}", "filtered": "select 1 as n from {p} where a is not null", "greatest": "select max(a) as n from {p}",
    "ordered": "select a from {p} order by a limit 1", "grouped": "select a, count(*) as n from {p} group by a", "joined": "select count(*) as n from {p} l join {p} r on l.a = r.a", "explained": "explain select a from {p}",
}
UNITS = ["a", "a ", "*", "%", "_", "?", "(", "[", "\\", ".", "^", "a*", "a?", "%a", "a|", "(a", "9", "-", ",", "é", " ", "{", '"', "/", "+1 day "]
NUMBERS = [16, 4096, 1 << 16, 1 << 20, 1 << 24, (1 << 31) - 1, 1 << 31, 1 << 40, (1 << 63) - 1]


def split(form, place, times=2):
    """One step inwards through the form's place number `place`: the text before it, the sort it takes, the text after it, the sort the form gives, and what
    the place starts from. The other places hold what they start from."""
    parts = re.split(r"(\$[A-Z])", form.opened(times))
    at, out, own = -1, [[], []], None
    for p in parts:
        if re.fullmatch(r"\$[A-Z]", p):
            at += 1
            if at == place:
                own = p[1]
                continue
            p = form.seed(p[1])
        out[0 if own is None else 1].append(p)
    return "".join(out[0]), own, "".join(out[1]), form.gives, form.seed(own)


def nested(steps, n):
    """`n` levels, each the next of `steps` within the one round it."""
    left, right, want = [], [], None
    for level in range(1, n + 1):
        before, takes, after, gives, seed = steps[(level - 1) % len(steps)]
        if want is not None and gives != want:
            wrapped = forms.glue(gives, want, "\0")
            if wrapped is None:
                return None
            a, b = wrapped.split("\0")
            left.append(a)
            right.append(b)
        left.append(before.replace("#", str(level)))
        right.append(after.replace("#", str(level)))
        want = takes
    return "".join(left) + seed + "".join(reversed(right))


def whole(sort, x, sink, over):
    """A question of an expression, a query, a relation or a type."""
    if sort == "Q":
        return x if sink == "select" else f"select count(*) as n from ({x}) z"
    if sort == "F":
        return f"select count(*) as n from {x}"
    if sort == "Y":
        return f"select cast(null as {x}) as x"
    if sort == "Z":
        return "select arrow_cast(null, '" + x.replace("'", "''") + "') as x"
    return SINKS[sink].replace("{base}", over).replace("{x}", x)


def doubled(form, gives, binding, last, n):
    """A name bound `n` times over, each time to the form with the last name in every place it has."""
    def step(i, name, frm):
        text = form.opened()
        if gives == "F":
            text = "select {0}.a as a from " + text.replace("$F", frm.format(p=name) + " f#").replace("$G", frm.format(p=name))
            return text.replace("{0}", "f#").replace("#", str(i))
        if gives == "Q":
            return re.sub(r"\$[A-Z]", lambda m: "select a from " + frm.format(p=name) if m.group(0) == "$Q" else form.seed(m.group(0)[1]), text).replace("#", str(i))
        have = "E" if i == 1 else gives
        filled = re.sub(r"\$([A-Z])", lambda m: (forms.glue(have, m.group(1), "a") or forms.SEED[m.group(1)]) if m.group(1) in "EBSLTIRM" else forms.SEED[m.group(1)], text)
        return ("select " + filled + " as a from " + frm.format(p=name)).replace("#", str(i))
    first = "select severity_number as a from logs limit 1"
    if binding == "with":
        return f"with t0 as ({first})" + "".join(f", t{i} as ({step(i, f't{i - 1}', '{p}')})" for i in range(1, n + 1)) + " " + LAST[last].replace("{p}", f"t{n}")
    if binding == "derived":
        text = f"({first}) d0"
        if gives in "QF" and form.text.count("$Q") + form.text.count("$F") + form.text.count("$G") > 1:
            return None  # said twice it doubles its own bytes
        for i in range(1, n + 1):
            text = f"({step(i, text, '{p}')}) d{i}"
        return LAST[last].replace("{p}", text) if last != "joined" else None
    if gives in "QF":
        return None
    text, have = first, "E"
    for i in range(1, n + 1):
        filled = re.sub(r"\$([A-Z])", lambda m: (forms.glue(have, m.group(1), "a") or forms.SEED[m.group(1)]) if m.group(1) in "EBSLTIRM" else forms.SEED[m.group(1)], form.opened()).replace("#", str(i))
        if binding == "pipe extend":  # a name more each time, of the one before
            text += f" |> extend {re.sub(r'(?<![A-Za-z0-9_])a(?![A-Za-z0-9_(])', f'a{i - 1}' if i > 1 else 'a', re.sub(chr(39) + '[^' + chr(39) + ']*' + chr(39), lambda m: m.group(0).upper(), filled))} as a{i}"
        else:
            text += f" |> select {filled} as a"
        have = gives
    if binding == "pipe extend":
        text += f" |> select a{n} as a"
    return text + ("" if last == "selected" else " |> aggregate count(*) as n" if last == "counted" else " |> where a is not null |> aggregate max(a) as n" if last == "filtered" else " |> order by a |> limit 1" if last == "ordered" else "\0")


class Series:
    """One way of growing one thing: `text(n)` for each of `sizes`."""

    def __init__(self, kind, name, group, sizes, text, asked=False):
        self.kind, self.name, self.group, self.sizes, self.text, self.asked = kind, name, group, sizes, text, asked


def quoted(text):
    return "'" + text.replace("'", "''") + "'"


POWERS = [2 ** k for k in range(0, 17)]
BY_TWO = list(range(2, 41, 2))


def family(form):
    """What a form is of, for faults of one cause to be told as one."""
    word = form.name.split()[0]
    if form.gives == "F":
        return "joins"
    if form.gives == "Q":
        return "sets of rows" if form.text.count("$Q") > 1 else "queries"
    return {"S": "texts", "L": "lists", "R": "structs", "M": "maps", "B": "conditions"}.get(form.gives, "numbers") if word not in ("Y", "Z") else "types"


def singles(known, rng):
    """Every form within itself at each of its places, over constants and over stored rows; and what repeats, repeated."""
    out = []
    for form in known:
        for i, place in enumerate(form.places if len(form.places) < 7 else form.places[:7]):
            if place in "NG":
                continue
            step = split(form, i)
            # Where a form does not give what it takes, a step from the one sort to the other stands between: a fault is then of the two, and told by the step.
            between = None if step[3] == {"K": "E"}.get(step[1], step[1]) else forms.glue(step[3], step[1], "..")
            if between is None and step[3] != {"K": "E"}.get(step[1], step[1]):
                continue
            group = f"nested {form.name}" if between is None else f"nested through {between}"
            sinks = [("select", CONSTANTS), ("where", STORED)] if form.gives not in "QFYZ" else [("select", "")]
            for sink, over in sinks:
                out.append(Series("nested", f"{form.name} at {i + 1}, {sink}", group, POWERS, lambda n, s=step, k=sink, o=over, g=form.gives: (lambda x: x and whole(g, x, k, o))(nested([s], n))))
        if form.wide:
            def wide(n, form=form):
                return whole(form.gives, form.once(n), "select" if not form.name.startswith("own") else "where", STORED)
            out.append(Series("wide", form.name, f"wide {form.name}", POWERS, wide))
    rng.shuffle(out)
    return out


def values(known, rng):
    """Each text and each number a form takes, grown by itself."""
    out = []
    for form in known:
        for i, place in enumerate(form.places[:5]):
            def filled(value, others, i=i, form=form):
                at = [-1]

                def put(m):
                    at[0] += 1
                    return value if at[0] == i else (others if others and m.group(1) == "S" else form.seed(m.group(1)))
                x = re.sub(r"\$([A-Z])", put, form.opened()).replace("#", "1")
                return whole(form.gives, x, "where", STORED) if form.name.startswith("own") else whole(form.gives, x, "select", CONSTANTS)
            if place == "S":
                for unit in UNITS:
                    out.append(Series("text", f"{form.name} at {i + 1} of {unit!r}", f"text {form.name}", POWERS[4::2], lambda n, u=unit, f=filled: f(quoted((u * n)[:MOST_BYTES // 3]), quoted("a" * min(n, MOST_BYTES // 3)))))
            if place in "NEK":
                out.append(Series("number", f"{form.name} at {i + 1}", f"number {form.name}", NUMBERS, lambda n, f=filled: f(str(n), None), asked=True))
                if place != "N":
                    out.append(Series("number", f"{form.name} at {i + 1}, below nothing", f"number {form.name}", NUMBERS, lambda n, f=filled: f(f"(-{n})", None), asked=True))
    rng.shuffle(out)
    return out


def doublings(known, rng):
    """Every form over a name bound again and again: each form by each binding, and each binding by each way of using the last of them."""
    out = []
    lasts = list(LAST)
    for form in known:
        if form.gives in "YZ" or not any(p in "EBSLTIRMQFG" for p in form.places) or form.name.startswith("own"):
            continue
        for b, binding in enumerate(("with", "derived", "pipe extend", "pipe select")):
            for last in rng.sample(lasts, len(lasts)):
                text = doubled(form, form.gives, binding, last, 2)
                if text is None or "\0" in text:
                    continue
                out.append(Series("doubled", f"{form.name}, {binding}, {last}", f"doubled {family(form)} by {binding}, {last}", BY_TWO, lambda n, f=form, b=binding, k=last: doubled(f, f.gives, b, k, n)))
    rng.shuffle(out)
    return out


def pairs(known, rng):
    """Two forms in turn within one another, drawn for as long as there is time."""
    steps = [(form, i) for form in known if not form.name.startswith("own") for i, p in enumerate(form.places[:4]) if p not in "NG"]
    while True:
        (f, i), (g, j) = rng.choice(steps), rng.choice(steps)
        a, b = split(f, i), split(g, j)
        sink = rng.choice(list(SINKS))
        over = rng.choice((CONSTANTS, STORED))
        yield Series("pair", f"{f.name} at {i + 1} round {g.name} at {j + 1}, {sink}", f"pair {f.name} | {g.name}", [2, 8, 32, 128], lambda n, s=(a, b), k=sink, o=over, gv=f.gives: (lambda x: x and whole(gv, x, k, o))(nested(s, n)))


def judge(answer, before, size, asked):
    """The fault an answer is, or None."""
    if answer.status in ("ENDED", "TIMEOUT", "CUT"):
        return "ended " + answer.body.decode(errors="replace").split(":")[0] if answer.status == "ENDED" else {"TIMEOUT": "no answer", "CUT": "connection cut"}[answer.status]
    if answer.status >= 500 and answer.status not in (503, 504, 507):
        return f"status {answer.status}"
    if asked:
        return None
    if answer.status == 504 or (answer.cpu or 0) > SECONDS:
        return "slow"
    if answer.peak and before and answer.peak - before > GIVES * max(1, size / 4096):
        return "memory"
    return None


def resident(program):
    try:
        with open(f"/proc/{program.pid}/statm") as f:
            return int(f.read().split()[1]) * os.sysconf("SC_PAGESIZE")
    except (OSError, TypeError):
        return None


def grow(reader, series, small=True):
    """Ask a series until a fault, a refusal or its end. (what, None) or (what, the question)."""
    asks, last, law = 0, None, []
    text = None
    for n in series.sizes:
        sql = series.text(n)
        if sql is None or "\0" in sql:
            return {"end": "no such question", "asks": asks}, None
        if len(sql.encode()) > MOST_BYTES:
            break
        before = resident(reader.program)
        a = reader.ask(sql, seconds=SECONDS + 3)
        asks += 1
        fault = judge(a, before, len(sql), series.asked)
        law.append((n, len(sql), round(a.cpu, 4) if a.cpu is not None else None))
        if fault is None and a.status == 504:
            busy = reader.busy()
            if busy is None or busy > 0.2:
                fault = "busy after its answer"
        if fault:
            said = a.body[:300].decode(errors="replace")
            busy = None
            if a.status == 504 or fault == "slow":
                busy = reader.busy()
            reader.again()
            if small and last is not None and n - last > 1 and fault.startswith(("ended", "status")):
                low, high = last, n
                for _ in range(6):
                    if high - low <= 1:
                        break
                    mid = (low + high) // 2
                    b = reader.ask(series.text(mid), seconds=SECONDS + 3)
                    asks += 1
                    if judge(b, None, len(sql), series.asked) == fault:
                        high, sql, said = mid, series.text(mid), b.body[:300].decode(errors="replace")
                    else:
                        low = mid
                    if not reader.program.alive() or b.status in (504, "TIMEOUT", "CUT"):
                        reader.again()
                n = high
            return {"end": "fault", "fault": fault, "n": n, "bytes": len(sql.encode()), "seconds": round(a.seconds, 2), "cpu": a.cpu and round(a.cpu, 2), "gib": a.peak and round(a.peak / base.GIB, 2), "status": a.status, "said": said, "busy": busy and round(busy, 2), "law": law[-5:], "asks": asks}, sql
        if a.status != 200:
            return {"end": "refused", "n": n, "status": a.status, "said": a.body[:160].decode(errors="replace"), "asks": asks}, None
        if (resident(reader.program) or 0) > 3 * base.GIB // 2:
            reader.again()
        last, text = n, sql
    return {"end": "grown", "n": last, "bytes": len(text or ""), "cpu": law[-1][2] if law else None, "asks": asks}, None


def work(i, args, tables, todo, done):
    reader = base.Reader(args.programs, f"{args.label}-r{i}", args.port + i, tables, limit=args.limit, log=f"{args.out}/reader-{i}.log")
    while True:
        item = todo.get()
        if item is None:
            break
        number, what = item
        if isinstance(what, str):
            a = reader.ask(what, seconds=SECONDS + 3, whole=True)
            if a.status == "ENDED":
                reader.again()
            done.put((number, (a.status, a.body[:2000].decode(errors="replace")), None))
            continue
        try:
            said, sql = grow(reader, SERIES(what))
        except Exception as e:  # the driver's own mistake: said, not hidden
            said, sql = {"end": "driver", "said": repr(e)[:300], "asks": 0}, None
            reader.again()
        done.put((number, said, sql))
    reader.stop()


PLAN = []


def SERIES(k):
    """The series of a number, made from its seed alone, so that a worker needs only the number."""
    return PLAN[k] if isinstance(k, int) else next(pairs(KNOWN, random.Random(k[1])))


KNOWN = []


def ask_all(texts, people, todo, done):
    """Ask many short questions, in any order; the replies in theirs."""
    out, sent, got = [None] * len(texts), 0, 0
    while got < len(texts):
        while sent < len(texts) and sent - got < 4 * len(people):
            todo.put((sent, texts[sent]))
            sent += 1
        number, reply, _ = base.heard(done, people)
        out[number] = reply
        got += 1
    return out


def learn(candidates, people, todo, done):
    """The forms this build takes, and what each gives where that is its own to say."""
    def once(form):
        x = form.once()
        if form.name.startswith("own"):
            return whole("B", x, "where", STORED)
        if form.gives in ("Q", "F", "Y", "Z"):
            return whole(form.gives, x, "select", "")
        return f"select arrow_typeof({x}) as x from {CONSTANTS}"
    asked = [once(f) for f in candidates]
    replies = ask_all(asked, people, todo, done)
    taken, refused, ended = [], {}, []
    for form, sql, (status, body) in zip(candidates, asked, replies):
        if status == 200:
            if form.gives not in ("Q", "F", "Y", "Z") and not form.name.startswith("own"):
                m = re.search(r'"rows":\[\{"x":"([^"\\]+)', body)
                t = m.group(1) if m else ""
                form.gives = "B" if t == "Boolean" else "S" if t.startswith(("Utf8", "LargeUtf8", "Binary", "LargeBinary")) else "L" if "List" in t[:14] else "T" if t.startswith(("Timestamp", "Date", "Time")) else "I" if t.startswith(("Interval", "Duration")) else "R" if t.startswith("Struct") else "M" if t.startswith("Map") else "E"
            taken.append(form)
        elif status == "ENDED" or (isinstance(status, int) and status >= 500):
            ended.append((form, status, body, sql))
        else:
            m = re.search(r'"error":"([^"]{0,150})', body)
            refused[form.name] = m.group(1) if m else str(status)
    # a function is grown by a few of the kinds of argument it takes, those with the most sorts first
    by = {}
    kept = []
    for form in taken:
        kind, _, rest = form.name.partition(" ")
        if kind in ("scalar", "aggregate", "window"):
            by.setdefault((kind, rest.split("(")[0] + rest.rpartition(")")[2]), []).append(form)
        else:
            kept.append(form)
    for group in by.values():
        group.sort(key=lambda f: (-len(set(f.places)), -len(f.places), f.name))
        kept += group[:4]
    return kept, refused, ended


def main():
    p = argparse.ArgumentParser()
    p.add_argument("programs")
    p.add_argument("out")
    p.add_argument("--minutes", type=float, default=30)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--readers", type=int, default=12)
    p.add_argument("--limit", default="4G")
    p.add_argument("--port", type=int, default=16100)
    p.add_argument("--label", default="questions")
    p.add_argument("--table", help="a table of logs already made; without it, one is made")
    p.add_argument("--allowed")
    p.add_argument("--ask")
    p.add_argument("--only", help="kinds, by commas: nested,wide,text,number,doubled,pair")
    args = p.parse_args()
    started = time.time()
    os.makedirs(args.out, exist_ok=True)
    if args.table:
        table = args.table
    else:
        import requests_grown
        table = requests_grown.plain_table(args.programs, f"{args.label}-table", args.port + 90)
    if args.ask:
        reader = base.Reader(args.programs, f"{args.label}-ask", args.port, {"logs": table}, limit=args.limit, log=f"{args.out}/ask.log")
        with open(args.ask) as f:
            sql = f.read()
        before = resident(reader.program)
        a = reader.ask(sql, seconds=SECONDS + 3)
        print(json.dumps({"fault": judge(a, before, len(sql), False), "status": a.status, "seconds": round(a.seconds, 2), "cpu": a.cpu, "gib": a.peak and round(a.peak / base.GIB, 2), "said": a.body[:300].decode(errors="replace")}))
        reader.stop()
        return
    sources = forms.load()
    candidates, none = forms.everything(sources)
    rng = random.Random(args.seed)
    context = multiprocessing.get_context("fork")
    found = base.Found(args.out, "questions", base.allowed(args.allowed))

    def crew():
        todo, done = context.Queue(), context.Queue()
        people = [context.Process(target=work, args=(i, args, {"logs": table}, todo, done), daemon=True) for i in range(args.readers)]
        for w in people:
            w.start()
        return todo, done, people

    todo, done, people = crew()
    known, refused, ended = learn(candidates, people, todo, done)
    for form, status, body, sql in ended:
        found.add(f"asked once {form.name}: {'ended' if status == 'ENDED' else f'status {status}'}", 1, {"said": body[:300], "name": form.name}, sql)
    for _ in people:
        todo.put(None)
    for w in people:
        w.join()
    KNOWN[:] = known
    wanted = args.only.split(",") if args.only else ["nested", "wide", "text", "number", "doubled", "pair"]
    first = [s for s in singles(known, rng) if s.kind in wanted]
    second = [s for s in values(known, rng) if s.kind in wanted]
    third = [s for s in doublings(known, rng) if s.kind in wanted]
    PLAN[:] = first + second + third
    print(json.dumps({"asked once": len(candidates), "taken": len(known), "refused": len(refused), "series": {"nested and wide": len(first), "text and number": len(second), "doubled": len(third)}, "seconds": round(time.time() - started)}), flush=True)
    with open(f"{args.out}/questions-refused.json", "w") as f:
        json.dump({"none": none, "refused": refused}, f, indent=0, sort_keys=True)
    # The rest is drawn round and round, so that a run cut short has seen some of every kind. The workers are made anew: they know the plan by being forks of this.
    todo, done, people = crew()
    lanes = [iter(range(len(first))), iter(range(len(first), len(first) + len(second))), iter(range(len(first) + len(second), len(PLAN)))]
    share = [3, 1, 3]
    bad, tally, asks, order, out, end = {}, {}, 0, [], 0, started + args.minutes * 60
    flawed = set()
    drawn = 0

    def another():
        nonlocal order, drawn
        while True:
            if not order:
                order = [lane for lane, k in enumerate(share) for _ in range(k) if lanes[lane] is not None]
                if not order:
                    if "pair" not in wanted:
                        return None
                    drawn += 1
                    return ("pair", f"{args.seed}/{drawn}")
            lane = order.pop()
            k = next(lanes[lane], None) if lanes[lane] else None
            if k is None:
                lanes[lane] = None
                continue
            if bad.get(PLAN[k].group, 0) >= 4:  # shown six times over already
                tally["passed over, its kind being at fault"] = tally.get("passed over, its kind being at fault", 0) + 1
                continue
            return k

    more = True
    while more or out:
        while more and out < 2 * args.readers:
            k = another() if time.time() < end else None
            if k is None:
                more = False
                break
            if not isinstance(k, int):
                name = SERIES(k).group[5:].split(" | ")
                if any(n in flawed for n in name):
                    continue
            todo.put((k, k))
            out += 1
        if not out:
            break
        k, said, sql = base.heard(done, people)
        out -= 1
        s = SERIES(k)
        asks += said["asks"]
        tally[f"{s.kind}: {said['end']}"] = tally.get(f"{s.kind}: {said['end']}", 0) + 1
        if said["end"] == "driver":
            print("DRIVER", s.name, said["said"], flush=True)
            found.broke(f"{s.name}: {said['said']}")
        if said["end"] == "fault":
            bad[s.group] = bad.get(s.group, 0) + 1
            if s.kind in ("nested", "wide"):
                flawed.add(s.name.split(" at ")[0])
            found.add(f"{s.group}: {said['fault']}", said["bytes"], {"name": s.name, **{x: said[x] for x in said if x not in ("end", "asks")}}, sql)
    for _ in people:
        todo.put(None)
    for w in people:
        w.join(20)
    rows = found.write()
    summary = {"programs": args.programs, "seed": args.seed, "seconds": round(time.time() - started), "questions": asks, "series": dict(sorted(tally.items())), "kinds of fault": len(rows), "outside the list": sum(1 for r in rows if not r["allowed"])}
    with open(f"{args.out}/questions-summary.json", "w") as f:
        json.dump(summary, f, indent=1)
    print(json.dumps(summary), flush=True)
    found.end(asks)


if __name__ == "__main__":
    main()
