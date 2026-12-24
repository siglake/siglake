#!/usr/bin/env python3
"""released_make.py <version> <directory of that release's programs>: what a release's own programs leave,
for the part `released` of scripts/end_to_end.py to read with the programs of a later tree.

Run once a release, with the release's programs (siglake, and siglake-query beside it) and nothing of this
tree's but its scripts. It writes scripts/released/<version>, which is committed as it is:

    logs       a table of log records divided by day, every record of a day past. A server that merges
               nothing wrote it a request a commit, a retention took the commits of its oldest day out
               (`siglake upkeep`), a compactor put each day's files together and took the old versions
               out, and a second server added commits that are not merged
    wal        a server's log as a kill leaves it between a commit and the letting go of what it holds: one
               segment whose records are in the table, which the table's entry for the log says, and the
               segments of two requests more, acknowledged and in no file. (A third server takes a
               request and hands nothing on; the log is copied; told to end, it commits the request. A
               fourth takes the two requests more and is killed, and the segment copied before the commit
               is put back beside theirs.)
    spans      a table of spans, and
    points     a table of metric data points: the release's own generators, sent by its load generator
    MADE.json  how each was made: the programs' own versions, every command in its order, the rows of
               each table, and the questions asked of each through the release's reader with what it
               answered. For logs the answers are also those worked out from the records as they were
               sent, or nothing is written; and they are there twice, of the table as it is here and of
               the table once the release's own server had read the log back

The tables are written under /tmp/siglake-released/<version>, where the part puts them back to read them: a
table names its files by their whole place. The records are days old when they are sent, so that nothing
of what is kept here is of "today" on the day it is made and of a day past on every day after.

Keep it small: what all the releases leave is to stay under a megabyte, and it says how much it wrote.
"""
import datetime, json, pathlib, re, shutil, signal, subprocess, sys, tempfile, time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import end_to_end as e

DAY = 86_400 * 1_000_000_000
# What is asked of the spans and of the points: answers that are whole numbers and text, which are the same
# however they are worked out.
SPANS = [
    "select count(*) from spans",
    "select service_name, count(*) from spans group by service_name order by service_name",
    "select span_name, count(*) from spans group by span_name order by span_name",
    "select status_code, count(*) from spans group by status_code order by status_code",
    "select count(*) from spans where word_terms(span_name, 'orders')",
    "select min(timestamp_ns), max(timestamp_ns), sum(duration_ns) from spans",
    "select count(*), sum(cardinality(events)) from spans where cardinality(events) > 0",
    "select count(*) from spans where trace_id = X'00000000000000000000000000000001'",
]
POINTS = [
    "select count(*) from points",
    "select metric_type, count(*) from points group by metric_type order by metric_type",
    "select metric_name, count(*) from points group by metric_name order by metric_name",
    "select service_name, count(*) from points group by service_name order by service_name",
    "select metric_name, min(value_int), max(value_int) from points group by metric_name order by metric_name",
    "select count(*), sum(count) from points where count is not null",
    "select min(timestamp_ns), max(timestamp_ns) from points",
    "select count(*) from points where metric_name = 'no.such.metric'",
]

ran = []


def need(what, ok, got=None):
    print(("ok     " if ok else "WRONG  ") + what + ("" if ok else f": {json.dumps(got, default=str)[:1500]}"), flush=True)
    if not ok:
        for program in list(e.running):
            program.end(signal.SIGKILL, within=10)
        sys.exit("released_make: nothing is written")


def main():
    version, programs = sys.argv[1], pathlib.Path(sys.argv[2]).resolve()
    # The version is a part of the path of what is removed below: three numbers, and nothing that leads elsewhere.
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        sys.exit(f"released_make: {version!r} is not the version of a release, as 1.0.1 is")
    e.SIGLAKE = str(programs / "siglake")
    root, last = e.PLACE / version, e.RELEASED / version
    if last.exists():
        sys.exit(f"released_make: {last} is there: what a release left is made once")
    held = open(f"{e.PLACE}.lock", "w")
    need(f"no other run has {e.PLACE}", bool(e.until(lambda: e.alone(held))))
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    scratch = pathlib.Path(tempfile.mkdtemp(prefix="siglake-released-make-"))
    out = scratch / "out"
    as_run = lambda arguments: [str(a).replace(str(scratch), "<scratch>") for a in arguments]

    def once(*arguments):
        """The release's program run to its end: its status and what it printed."""
        ran.append(["siglake", *as_run(arguments)])
        done = subprocess.run([e.SIGLAKE, *map(str, arguments)], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=120)
        return done.returncode, done.stdout + done.stderr

    def server(name, table, *more):
        """A server of the release, of one table: `serve`, which every release has. It is given a name: its
        own would be its machine's, and its commits and the files of its manifests bear it."""
        at = f"127.0.0.1:{e.a_port()}"
        arguments = ["serve", "--listen", at, "--sink", f"file://{root / table}", "--wal-dir", str(root / "wal" if table == "logs" else scratch / f"wal-{table}"), "--merge=false",
                     "--writer", "server", "--ingest-threads", "2", "--workers", "2", *more]
        ran.append(["siglake", *as_run(arguments), f"  # {name}"])
        it = e.Program(scratch, name, arguments)
        it.at, it.name, it.took = at, name, 0
        return it

    def send(it, some, each=50, committed=True):
        """Records sent to a server: whether every request was taken and, unless it hands nothing on,
        whether it then committed them."""
        bodies = e.requests(some, each)
        ran.append([f"# to {it.name}: {len(bodies)} request(s) of OTLP/HTTP JSON, the log records {some[0]['n']} to {some[-1]['n']} of scripts/end_to_end.py, of the day {day(some[0]['at'])}"])
        it.took += len(some)
        taken = all(e.http("POST", it.at, "/v1/logs", body, {"content-type": "application/json"}) == e.TAKEN for body in bodies)
        return taken and (not committed or bool(e.until(lambda: it.stats().get("rows_committed") == it.took)))

    def reader(name, table="logs", told="--table"):
        """The release's reader of one table, run as its own program: the siglake of 1.0.0 has no `query`."""
        arguments = ["serve", told, f"{table}=file://{root / table}", "--listen", "127.0.0.1:0", "--follow-ms", "200"]
        ran.append(["siglake-query", *arguments])
        it = e.Reader.__new__(e.Reader)
        it.table, e.SIGLAKE = table, str(programs / "siglake-query")
        try:
            e.Program.__init__(it, scratch, name, arguments)
        finally:
            e.SIGLAKE = str(programs / "siglake")
        return it

    def end(it, how=signal.SIGTERM):
        ran.append([f"# {it.name}: {'killed (SIGKILL)' if how == signal.SIGKILL else 'told to end (SIGTERM)'}"])
        return it.end(how)

    day = lambda at_ns: datetime.datetime.fromtimestamp(at_ns / 1e9, datetime.timezone.utc).strftime("%Y-%m-%d")
    said = {name: subprocess.run([str(programs / name), "--version"], capture_output=True, text=True).stdout.strip() for name in ("siglake", "siglake-query")}
    need(f"the programs say they are of {version}", all(version in words.split() for words in said.values()), said)

    # ---- logs: three days, all past. The fullest is six days ago, one is twenty days ago and is taken out
    # by the retention, one is four days ago.
    now = e.base()
    full, oldest, other = now - 6 * DAY, now - 20 * DAY, now - 4 * DAY
    paced = [*e.SOON, "--max-segment-age-secs", "0.2", *e.BY_DAY]
    first = server("server-1", "logs", *paced)
    need("a server of the release answers", first.answers(), first.says()[-600:])
    some, kept = [], []
    for base, stays in [(full, True)] * 4 + [(oldest, False)] * 2 + [(other, True)] * 2:
        one = e.records(len(some), 30, base)
        some += one
        kept += one if stays else []
        need(f"a round of records of the day {day(base)} is taken and committed", send(first, one), first.says()[-400:])
    need("the first server ends in order", end(first) == 0, first.says()[-400:])
    # A commit leaves a table whole, once the newest row of each of its files is past the retention: so
    # before a merge puts the days' files into one commit.
    status, printed = once("upkeep", "--table", f"file://{root / 'logs'}", "--partition", "day", "--retention-secs", str(13 * 86_400), "--keep-secs", "0")
    try:
        report = json.loads(printed.strip().splitlines()[-1])
    except (ValueError, IndexError):
        report = {}
    need("a retention of thirteen days takes the oldest day's commits out", status == 0 and report.get("rows_left") == len(kept), printed[-900:])
    at = f"127.0.0.1:{e.a_port()}"
    arguments = ["compact", "--table", f"file://{root / 'logs'}", "--partition", "day", "--take", "all", "--quiet-secs", "1", "--name", "compactor", "--listen", at, "--merge-factor", "4", "--look-secs", "0.5",
                 "--lease-secs", "4", "--upkeep-keep-secs", "3", "--upkeep-interval-secs", "1", "--jobs", "1", "--old-jobs", "1", "--threads", "2"]
    ran.append(["siglake", *arguments])
    compactor = e.Program(scratch, "compactor", arguments)
    compactor.at, compactor.name = at, "compactor"
    files = e.data_files(root)
    need("the release's compactor puts each day's files together", compactor.answers() and bool(e.until(lambda: e.data_files(root) < files)), [files, e.data_files(root), compactor.stats(), compactor.says()[-600:]])
    time.sleep(8)
    counts = {key: value for key, value in compactor.stats().items() if key in ("merge_commits", "merges", "old_merges", "folds", "upkeep_runs", "upkeep_objects") and value}
    need("the compactor ends in order", end(compactor) == 0, compactor.says()[-400:])
    second = server("server-2", "logs", *paced)
    need("a second server answers", second.answers(), second.says()[-600:])
    for _ in range(2):
        one = e.records(len(some), 30, full)
        some, kept = some + one, kept + one
        need("a round more is taken and committed, and is not merged", send(second, one), second.says()[-400:])
    need("the second server ends in order", end(second) == 0, second.says()[-400:])
    # The log of a server whose commit landed while more requests came, and that was killed before it
    # let the committed segment go: the table's entry for the log names that segment and not the others.
    third = server("server-3", "logs", *e.NEVER, *e.BY_DAY)
    need("a third server, which hands nothing on, answers", third.answers(), third.says()[-600:])
    one = e.records(len(some), 20, full)
    some, kept = some + one, kept + one
    sent = send(third, one, each=20, committed=False)
    time.sleep(1.5)
    need("a request more is acknowledged and is in no file", sent and third.stats().get("rows_committed") == 0, [sent, third.stats().get("rows_committed")])
    before = scratch / "wal-before"
    shutil.copytree(root / "wal", before)
    ran.append(["# the log is copied as it is now, before the commit"])
    need("told to end, the third server commits what its log holds", end(third) == 0, third.says()[-400:])
    fourth = server("server-4", "logs", *e.NEVER, *e.BY_DAY)
    need("a fourth server, which hands nothing on, answers", fourth.answers(), fourth.says()[-600:])
    in_log = e.records(len(some), 40, full)
    sent = send(fourth, in_log, each=20, committed=False)
    time.sleep(1.5)
    need("two requests more are acknowledged and are in no file", sent and fourth.stats().get("rows_committed") == 0, [sent, fourth.stats().get("rows_committed")])
    end(fourth, signal.SIGKILL)
    back = [path.relative_to(before) for path in sorted(before.rglob("*")) if path.is_file() and not (root / "wal" / path.relative_to(before)).exists()]
    need("the segment copied before the commit has a name that nothing in the log has now", bool(back) and sum((before / path).stat().st_size for path in back) > 0,
         [sorted(str(path.relative_to(before)) for path in before.rglob("*")), sorted(str(path.relative_to(root / "wal")) for path in (root / "wal").rglob("*"))])
    for path in back:
        (root / "wal" / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(before / path, root / "wal" / path)
    ran.append([f"# put back into the log, as it was before the commit: {', '.join(map(str, back))}"])
    asked = reader("reader")
    need("the release's reader answers", asked.answers(), asked.says()[-600:])
    need("and gives every answer the records give", asked.rows() == len(kept) and asked.answers_as(kept) == [], asked.answers_as(kept)[:3])
    logs = {"rows": len(kept), "answers": e.questions(kept)}
    # What is kept is the table and the log as they are now.
    out.mkdir()
    shutil.copytree(root / "logs", out / "logs")
    shutil.copytree(root / "wal", out / "wal")
    ran.append(["# the table and the log are copied here as they are now: logs, wal"])
    fifth = server("server-5", "logs", *paced)
    need("the release's own server reads its log back", fifth.answers() and asked.holds(len(kept) + len(in_log)), fifth.says()[-600:])
    # Long enough for a segment that was read back wrongly to have been written out.
    time.sleep(3.0)
    need("and the release's reader gives every answer all the records give: the committed segment's are in the table once", asked.rows() == len(kept) + len(in_log) and asked.answers_as(kept + in_log) == [],
         [asked.rows(), asked.answers_as(kept + in_log)[:3]])
    logs.update({"rows_with_log": len(kept) + len(in_log), "answers_with_log": e.questions(kept + in_log)})
    end(fifth), asked.end()
    made = {"version": version, "programs": said, "made": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%MZ"), "at": str(root), "the compactor counted": counts, "logs": logs}

    # ---- spans and points: the release's generators and its load generator.
    for table, told, shape, _ in e.TABLES[1:]:
        questions = SPANS if table == "spans" else POINTS
        payload = scratch / f"{table}.zstd.otlp"
        status, printed = once("gen-traces" if table == "spans" else "gen-metrics", "--out", payload, "--spans" if table == "spans" else "--points", "150", "--encoding", "zstd")
        need(f"{table}: the release's generator writes a payload", status == 0, printed[-600:])
        it = server(f"server-of-{table}", table, "--shape", shape, *e.SOON, "--max-segment-age-secs", "0.2")
        need(f"{table}: a server of the release answers", it.answers(), it.says()[-600:])
        status, printed = once("loadgen", "--label", "released", "--target", it.at, "--payloads", payload, "--shape", shape, "--connections", "1", "--out", scratch / f"{table}-sent.jsonl")
        need(f"{table}: its load generator sends the payload", status == 0, printed[-600:])
        need(f"{table}: told to end, the server writes out what it took and ends in order", end(it) == 0, it.says()[-400:])
        its = reader(f"reader-{table}", table, told)
        answers = [[query, its.ask(query)] for query in questions] if its.answers() else its.says()[-600:]
        if table == "spans" and isinstance(answers, list):
            # One trace by its id, which is found by the keys of the files' indexes: the one of most spans.
            most = its.ask("select trace_id, count(*) from spans group by trace_id order by 2 desc, 1 limit 1")
            need("spans: the release's reader names the trace of most spans", isinstance(most, list) and len(most) == 1, most)
            query = f"select span_name, service_name, timestamp_ns, duration_ns, status_code from spans where trace_id = X'{most[0][0]}' order by timestamp_ns, span_name"
            answers.append([query, its.ask(query)])
        need(f"{table}: the release's reader answers every question, and counts 150 rows or more", isinstance(answers, list) and all(isinstance(got, list) for _, got in answers) and answers[0][1][0][0] >= 150, answers)
        its.end()
        shutil.copytree(root / table, out / table)
        made[table] = {"rows": answers[0][1][0][0], "answers": answers}

    made["how"] = [" ".join(step) for step in ran]
    (out / "MADE.json").write_text(json.dumps(made, indent=1, ensure_ascii=False) + "\n")
    sizes = {path.name: sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) if path.is_dir() else path.stat().st_size for path in sorted(out.iterdir())}
    shutil.copytree(out, last)
    print(f"written: {last}: {sum(sizes.values())} bytes: {sizes}", flush=True)
    shutil.rmtree(root, ignore_errors=True)
    shutil.rmtree(scratch, ignore_errors=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    finally:
        for program in list(e.running):
            program.end(signal.SIGKILL, within=10)
