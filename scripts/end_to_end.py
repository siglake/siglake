#!/usr/bin/env python3
"""end_to_end.py [--keep] [<part> ...]: the programs as they are run, on this machine alone.

A server, a reader and what else a part needs are started from the programs you built, on tables that are
directories under a temporary one, at ports the system gives. Log records are sent as OTLP/HTTP, and the
tables are asked through the reader. Every answer is set beside one worked out here, from the records as
they were sent, by nothing of siglake's. Nothing is asked of a network or a cloud.

    cargo build --release --locked && (cd query && cargo build --release --locked)
    cp query/target/release/siglake-query target/release/
    scripts/end_to_end.py

The program is SIGLAKE_BIN, or target/release/siglake of this tree, with the reader's program
(siglake-query) beside it. With no part named every part is run, each in a directory and with programs of
its own:

    taken     records sent to a server on its defaults are asked within seconds through a reader that was
              started before any was sent: the server gives a segment to its workers when it is a second
              old, and the reader looks for the table's new versions
    killed    a server killed (SIGKILL) with acknowledged records that are in its log and in no file reads
              the log back when it starts again: every record once. The same requests sent again are
              answered as taken and are in the table once still
    amid      a server stopped after it committed records and before it let their part of its log go:
              the server that starts on that log does not write them again, and knows their requests
    told      a server told to end (SIGTERM) writes out what its log holds before it ends: every record is
              in the table with no server running, and a server started again adds nothing and knows the
              requests the first took
    held      a second server started on the same log ends at once and says who holds it; the first goes on
    merged    a compactor beside a server that merges nothing puts the table's small files together and
              takes the files of old versions out of the directory, while records go on being taken: the
              answers stay those the records give. A second compactor keeps nothing while the first is
              there, and takes the table over when the first is killed. When the versions before the
              last have had their time and are gone, a reader started then reads all the table names.
              Before any of it `siglake pack` gathers a term pack from the small files: the reader
              counts by the pack's tally, the server commits on the pack's commit, and the files the
              pack was gathered from are then merged away under it
    workspace with a catalog, a Postgres database that SIGLAKE_TEST_CATALOG names (the part is left out,
              and said to be, without it): a workspace's table is written by a server of several tables
              beside a compactor of the workspace, read by a reader that finds it in the catalog, and
              holds every record once after the server is killed and started again. The workspace is
              named e2e_ and twelve hex digits. Its three tables are taken out of the catalog again,
              also when the part goes wrong or the script is interrupted or told to end. One row a run
              stays in the database, which no command takes out: the one that says the workspace exists
              (iceberg_namespace_properties). A compactor that was killed leaves its own row, which
              runs out in seconds and goes when a compactor next uses the catalog. A script killed
              outright leaves its tables' rows as well: `siglake catalog forget e2e_<digits>.logs`,
              and so for traces and metrics, takes them out
    released  what each release's own programs left (scripts/released, a directory a release: tables of
              log records, spans and metric points, a server's log with acknowledged records in it, and
              MADE.json, which says how each was made and what the release's reader answered then) is
              read by the programs you built and gone on from. Every answer is the one recorded, by the
              table's file list and by its manifests, and a look that changes nothing counts the rows
              recorded. A server started on the release's log writes what it holds, a compactor puts the
              release's files together, upkeep takes its versions out, and the answers are those the
              release gave once its own server had read that log. A table names its files by their whole
              place, so the tables are put back where they were written, /tmp/siglake-released, which
              one run has at a time and leaves empty (scripts/released_make.py makes a release's)

Prints a line for each thing it holds to, "ok" or "WRONG" with what it saw, and ends with status 1 if
anything was wrong. --keep leaves the directories (the programs' own output is in them) and says where.
"""
import fcntl, hashlib, json, os, pathlib, shutil, signal, socket, subprocess, sys, tempfile, time, urllib.error, urllib.request, uuid

HERE = pathlib.Path(__file__).resolve().parent.parent
SIGLAKE = os.environ.get("SIGLAKE_BIN", str(HERE / "target/release/siglake"))
# The catalog the part with one is run against: a database it may write to.
CATALOG = os.environ.get("SIGLAKE_TEST_CATALOG", "").strip()
# What each release's programs left, and the place its tables were written at and are put back at.
RELEASED, PLACE = HERE / "scripts/released", pathlib.Path("/tmp/siglake-released")
# How long anything is waited for before it is called wrong: it takes a second or two.
WAIT = 30.0
# A server that writes and commits within half a second of each, and a reader that looks for a table's new
# version five times a second: the defaults are for load, and are seconds each. A segment is handed to the
# workers when it is a second old, which is the server's own default.
SOON = ["--max-batch-age-secs", "0.5", "--commit-interval-secs", "0.5"]
# A server whose segment is not handed on for its age or its size: what it takes stays in its log.
NEVER = [*SOON, "--max-segment-age-secs", "3600"]
# What a request that is taken is answered, and what one is that was taken before (docs/otlp-endpoint.md).
TAKEN = (200, "{}")
BEFORE = "this request was taken before and is not taken again"

wrong, running, kept = [], [], []


def expect(what, ok, got=None):
    if not ok:
        wrong.append(what)
    print(("ok     " if ok else "WRONG  ") + what + ("" if ok else f": {json.dumps(got, default=str)[:1500]}"), flush=True)
    return ok


# ------------------------------------------------------------------ the records, and what they answer

SERVICES = ["cart", "checkout", "search", "ledger", "mail", "gateway"]
SEVERITIES = [(5, "DEBUG"), (9, "INFO"), (13, "WARN"), (17, "ERROR")]
SUBJECTS = ["connection", "payment", "session", "index", "queue", "ledger"]
EVENTS = ["refused", "accepted", "expired", "rebuilt", "drained", "balanced"]
# Text of other scripts than ASCII, which a table is to give back byte for byte.
OTHER = ["größe überschritten", "東京 支払い 完了", "заказ отменён", "naïve café"]


def records(first, count, base_ns):
    """`count` log records from number `first`: each a dict of what was sent and what is asked."""
    out = []
    for n in range(first, first + count):
        subject, event = SUBJECTS[n % len(SUBJECTS)], EVENTS[(n // len(SUBJECTS)) % len(EVENTS)]
        body = f"{subject} {event} for order {n:05d}"
        if n % 97 == 0:
            body += " " + OTHER[(n // 97) % len(OTHER)]
        number, text = SEVERITIES[(n * 7 + n // 5) % len(SEVERITIES)]
        out.append({
            "id": f"r{n:05d}", "n": n, "service": SERVICES[(n * 5 + n // 11) % len(SERVICES)], "body": body, "severity": number, "severity_text": text,
            "kind": f"k{n % 5}", "at": base_ns + n * 1_000_000, "trace": hashlib.md5(f"trace {n // 7}".encode()).hexdigest(),
            "span": hashlib.md5(f"span {n}".encode()).hexdigest()[:16],
        })
    return out


def request(some):
    """One OTLP/HTTP request, as JSON, of `some` records: a resource for each service among them."""
    by_service = {}
    for r in some:
        by_service.setdefault(r["service"], []).append({
            "timeUnixNano": str(r["at"]), "severityNumber": r["severity"], "severityText": r["severity_text"], "body": {"stringValue": r["body"]},
            "traceId": r["trace"], "spanId": r["span"],
            "attributes": [{"key": "id", "value": {"stringValue": r["id"]}}, {"key": "kind", "value": {"stringValue": r["kind"]}}, {"key": "n", "value": {"intValue": str(r["n"])}}],
        })
    resources = [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]}, "scopeLogs": [{"logRecords": rows}]} for service, rows in by_service.items()]
    return json.dumps({"resourceLogs": resources}).encode()


def requests(some, each=50):
    return [request(some[at:at + each]) for at in range(0, len(some), each)]


def words(r):
    return r["body"].split()


def questions(some, table="logs"):
    """Questions of the table, each with the answer the records `some` give: the answer's rows as lists of
    their values, in the order the question gives them."""
    count = lambda holds: [[sum(1 for r in some if holds(r))]]
    traces = sorted({r["trace"] for r in some})
    asked = [traces[0], traces[len(traces) // 2], traces[-1]] if traces else []
    times = sorted(r["at"] for r in some)
    since, until = (times[len(times) // 4], times[3 * len(times) // 4]) if times else (0, 0)
    terms, phrase, either = (lambda r: "refused" in words(r) and "connection" in words(r)), (lambda r: words(r)[:2] == ["session", "expired"]), (lambda r: "drained" in words(r) or "rebuilt" in words(r))
    by_service, by_words = {}, {}
    for r in some:
        by_service[r["service"]] = by_service.get(r["service"], 0) + 1
        by_words[terms(r), phrase(r), either(r)] = by_words.get((terms(r), phrase(r), either(r)), 0) + 1
    out = [
        ("select count(*) from logs", count(lambda r: True)),
        ("select count(distinct log_attributes['id']) from logs", count(lambda r: True)),
        ("select service_name, count(*) from logs group by service_name order by service_name", [[service, n] for service, n in sorted(by_service.items())]),
        ("select count(*) from logs where severity_number >= 17", count(lambda r: r["severity"] >= 17)),
        ("select count(*) from logs where severity_text = 'WARN' and service_name = 'ledger'", count(lambda r: r["severity_text"] == "WARN" and r["service"] == "ledger")),
        ("select count(*) from logs where word_terms(body, 'refused connection')", count(terms)),
        ("select count(*) from logs where word_phrase(body, 'session expired')", count(phrase)),
        ("select count(*) from logs where word_any(body, 'drained rebuilt')", count(either)),
        # The same three asked for as values: no index says those, each is worked out from a row's text.
        ("select word_terms(body, 'refused connection'), word_phrase(body, 'session expired'), word_any(body, 'drained rebuilt'), count(*) from logs group by 1, 2, 3 order by 1, 2, 3",
         [[*held, n] for held, n in sorted(by_words.items())]),
        ("select count(*) from logs where log_attributes['kind'] = 'k3'", count(lambda r: r["kind"] == "k3")),
        ("select sum(log_attributes_int['n']) from logs", [[sum(r["n"] for r in some) if some else None]]),
        (f"select count(*) from logs where timestamp_ns >= {since} and timestamp_ns < {until}", count(lambda r: since <= r["at"] < until)),
        ("select min(timestamp_ns), max(timestamp_ns) from logs", [[times[0], times[-1]] if times else [None, None]]),
        (f"select count(*) from logs where trace_id = X'{'ee' * 16}'", [[0]]),
    ]
    for trace in asked:
        out.append((f"select log_attributes['id'], span_id from logs where trace_id = X'{trace}' order by 1", [[r["id"], r["span"]] for r in sorted(some, key=lambda r: r["id"]) if r["trace"] == trace]))
    # A record by its own number, whole: what was sent is what is there, the text of other scripts too.
    for r in [r for r in some if r["n"] % 97 == 0][:4] + some[-1:]:
        out.append((f"select body, service_name, severity_number, severity_text, timestamp_ns, trace_id, log_attributes['kind'] from logs where log_attributes['id'] = '{r['id']}'",
                    [[r["body"], r["service"], r["severity"], r["severity_text"], r["at"], r["trace"], r["kind"]]]))
    return [(query.replace(" from logs", f" from {table}"), said) for query, said in out]


# ------------------------------------------------------------------ the programs

def http(method, at, path, body=None, headers=None, timeout=30):
    asked = urllib.request.Request(f"http://{at}{path}", data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(asked, timeout=timeout) as reply:
            return reply.status, reply.read().decode(errors="replace")
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode(errors="replace")
    except (urllib.error.URLError, OSError) as err:
        return 0, str(err)


def a_port():
    """A port nothing listens at: the server says the address it was given, not the one it has."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Program:
    """One of the programs, started: what it says goes to a file of its own in the part's directory. With
    `catalog`, it is told of the catalog as a program is (SIGLAKE_CATALOG)."""

    at = None

    def __init__(self, where, name, arguments, catalog=False):
        self.said = where / f"{name}.said"
        environment = {key: value for key, value in os.environ.items() if not key.startswith("SIGLAKE_")}
        if catalog:
            environment["SIGLAKE_CATALOG"] = CATALOG
        self.process = subprocess.Popen([SIGLAKE, *arguments], stdin=subprocess.DEVNULL, stdout=open(self.said, "w"), stderr=subprocess.STDOUT, env=environment)
        running.append(self)

    def says(self):
        return self.said.read_text(errors="replace")

    def answers(self):
        """Wait until it answers at its address, which it does once it has started: not, if it ended."""
        return bool(until(lambda: http("GET", self.at, "/healthz", timeout=2)[0] == 200 or self.process.poll() is not None)) and self.process.poll() is None

    def stats(self):
        """Its counts, as it gives them at /stats; none when it gives none."""
        status, text = http("GET", self.at, "/stats", timeout=5)
        try:
            return json.loads(text) if status == 200 else {}
        except ValueError:
            return {}

    def end(self, how=signal.SIGTERM, within=WAIT):
        """Send it the signal and wait: its exit status, or None if it did not end in time (it is killed then)."""
        if self.process.poll() is None:
            self.process.send_signal(how)
        try:
            return self.process.wait(timeout=within)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
            return None
        finally:
            if self in running:
                running.remove(self)


def until(holds, within=WAIT, every=0.1):
    """Ask `holds` until it answers something true, which is given; what it last answered, when the time is over."""
    ends = time.monotonic() + within
    while True:
        got = holds()
        if got or time.monotonic() >= ends:
            return got
        time.sleep(every)


class Server(Program):
    """A server of one table, a directory of the part's; or, with `workspace`, a server of the tables under
    a root that a catalog keeps, sent to under that workspace's header."""

    def __init__(self, where, name, pace=SOON, workspace=None):
        self.at, self.workspace = f"127.0.0.1:{a_port()}", workspace
        table = ["--sink", "null", "--tables-root", f"file://{where / 'tables'}", "--compactor"] if workspace else ["--sink", f"file://{where / 'logs'}"]
        super().__init__(where, name, ["ingest", "--listen", self.at, *table, "--wal-dir", str(where / "wal"), "--ingest-threads", "2", "--workers", "2", *pace], catalog=bool(workspace))

    def send(self, bodies, workspace=None):
        """Send each request, under the server's workspace or the one named: the answers that were not
        that of a request taken (200 and {}), which is none when all were."""
        workspace = workspace or self.workspace
        headers = {"content-type": "application/json", **({"siglake-workspace": workspace} if workspace else {})}
        answers = [http("POST", self.at, "/v1/logs", body, headers) for body in bodies]
        return [answer for answer in answers if answer != TAKEN]


class Compactor(Program):
    """A compactor of one table that does all its merging, or of a workspace's tables beside their server.
    It looks twice a second, puts four commits together, keeps a version three seconds after another took
    its place, and its name on a table runs out four seconds after it is gone: the defaults are minutes."""

    def __init__(self, where, name, workspace=None, more=()):
        self.at = f"127.0.0.1:{a_port()}"
        table = ["--namespace", workspace, "--find-secs", "1"] if workspace else ["--table", f"file://{where / 'logs'}", "--take", "all", "--quiet-secs", "1"]
        super().__init__(where, name, ["compact", *table, "--name", name, "--listen", self.at, "--merge-factor", "4", "--look-secs", "0.5", "--lease-secs", "4", "--upkeep-keep-secs", "3",
                                       "--upkeep-interval-secs", "1", "--jobs", "1", "--old-jobs", "1", "--threads", "2", *more], catalog=bool(workspace))


class Reader(Program):
    """A reader of the part's one table, as `logs`, or of another of its tables, `table`, which the reader
    is told of by `told`; or, with `workspace`, of the tables the catalog has, asked for that workspace's
    logs."""

    def __init__(self, where, name, workspace=None, table="logs", told="--table", more=()):
        self.table = f"{workspace}.logs" if workspace else table
        tables = [] if workspace else [told, f"{table}=file://{where / table}"]
        super().__init__(where, name, ["query", *tables, "--listen", "127.0.0.1:0", "--follow-ms", "200", *more], catalog=bool(workspace))

    def answers(self):
        """Wait until it says where it listens and that it is ready."""
        def listening():
            for line in self.says().splitlines():
                if line.startswith("siglake-query listening on "):
                    return line.rsplit(" ", 1)[1]
            return None
        self.at = until(lambda: listening() or self.process.poll() is not None)
        if not isinstance(self.at, str):
            return False
        return bool(until(lambda: http("GET", self.at, "/readyz", timeout=2)[0] == 200))

    def ask(self, query):
        """The rows of the answer as lists of their values, or what was said in place of an answer."""
        status, text = http("POST", self.at, "/api/v1/sql", json.dumps({"query": query}).encode(), {"content-type": "application/json"})
        try:
            reply = json.loads(text)
        except ValueError:
            return {"status": status, "text": text[:300]}
        if status != 200 or reply.get("truncated") is not False:
            return {"status": status, "reply": {key: value for key, value in reply.items() if key != "stats"}}
        return [[row.get(column) for column in reply["columns"]] for row in reply["rows"]]

    def rows(self):
        """How many rows the table holds, or what was said in place of that."""
        got = self.ask(f"select count(*) from {self.table}")
        return got[0][0] if isinstance(got, list) and len(got) == 1 else got

    def holds(self, rows):
        """Wait until the table holds `rows` rows: whether it came to, and it is said if it did not."""
        seen = []
        def looks():
            seen[:] = [self.rows()]
            return seen[0] == rows
        if until(looks):
            return True
        print(f"       the table holds {seen[0]} rows, not {rows}", flush=True)
        return False

    def answers_as(self, some):
        """Every question whose answer is not what the records `some` give, with both."""
        return [{"asked": query, "answered": got, "the records say": said} for query, said in questions(some, self.table) for got in [self.ask(query)] if got != said]

    def otherwise(self, recorded):
        """Every question of `recorded`, each with the answer it was given once, that is answered otherwise."""
        return [{"asked": query, "answered": got, "recorded": said} for query, said in recorded for got in [self.ask(query)] if got != said]

    def tallied(self):
        """How many questions it has answered from the tallies of the table's term packs with no file
        asked, as it counts them at /stats; 0 when it gives no such count."""
        return self.stats().get("tables", {}).get(self.table, {}).get("tally_answered", 0)

    def listed(self):
        """Whether the reader has the table's files from the table's file list and not from its manifests,
        as the answer to a question that scans the table says; or what was said in place of that."""
        status, text = http("POST", self.at, "/api/v1/sql", json.dumps({"query": f"select * from {self.table} limit 1"}).encode(), {"content-type": "application/json"})
        try:
            return json.loads(text)["stats"]["file_list"]
        except (ValueError, KeyError, TypeError):
            return {"status": status, "text": text[:300]}


def directory(part):
    where = pathlib.Path(tempfile.mkdtemp(prefix=f"siglake-end-to-end-{part}-"))
    kept.append(where)
    return where


def base():
    """A time ten minutes ago, to the second: the records' times are from there, a millisecond apart. Not
    in a day's last minute: a part's records are all of one day, and none of them comes late to its day."""
    at = int(time.time()) - 600
    return (at - 120 if at % 86_400 >= 86_340 else at) * 1_000_000_000


# ------------------------------------------------------------------ the parts

def known(sent, bodies):
    """Whether each of `bodies` was answered 200 and as a request taken before."""
    return len(sent) == len(bodies) and all(status == 200 and BEFORE in text for status, text in sent)


def taken(where):
    some = records(0, 2_000, base())
    reader, server = Reader(where, "reader"), Server(where, "server")
    if not expect("taken: a server and a reader started beside it answer", server.answers() and reader.answers(), [server.says()[-600:], reader.says()[-600:]]):
        return
    expect("taken: a table with nothing in it yet holds no rows", reader.rows() == 0, reader.rows())
    first, later = some[:1_200], some[1_200:]
    sent = server.send(requests(first))
    expect("taken: every request is answered 200 and {}", sent == [], sent[:2])
    expect("taken: the records can be asked with nothing more sent, by a reader started before them", reader.holds(len(first)), server.stats().get("rows_committed"))
    expect("taken: every answer is the one the records give", reader.answers_as(first) == [], reader.answers_as(first)[:3])
    # More, to a table that has files and a reader that has read them.
    sent = server.send(requests(later))
    expect("taken: more requests are taken", sent == [], sent[:2])
    expect("taken: and are asked through the same reader", reader.holds(len(some)))
    expect("taken: every answer is the one all the records give", reader.answers_as(some) == [], reader.answers_as(some)[:3])
    expect("taken: the server and the reader end in order when told to", (server.end(), reader.end()) == (0, 0), [server.says()[-400:], reader.says()[-400:]])


def killed(where):
    some = records(0, 1_000, base())
    bodies = requests(some)
    server = Server(where, "server", NEVER)
    if not expect("killed: a server that hands nothing on for its age answers", server.answers(), server.says()[-600:]):
        return
    sent = server.send(bodies)
    expect("killed: every request is acknowledged", sent == [], sent[:2])
    time.sleep(1.5)
    stats = server.stats()
    expect("killed: the records are in the log and in no file", stats.get("rows_committed") == 0 and stats.get("files_committed") == 0, {key: stats.get(key) for key in ("rows_committed", "files_committed")})
    server.end(signal.SIGKILL)
    again, reader = Server(where, "server-again"), Reader(where, "reader")
    if not expect("killed: a server started again on the same log, and a reader, answer", again.answers() and reader.answers(), [again.says()[-600:], reader.says()[-600:]]):
        return
    expect("killed: every acknowledged record is in the table", reader.holds(len(some)), again.says()[-600:])
    expect("killed: once each, and whole: every answer is the one the records give", reader.answers_as(some) == [], reader.answers_as(some)[:3])
    # A sender that had no answer sends again: the server knows what it took before it was killed.
    sent = again.send(bodies)
    expect("killed: the same requests sent again are each answered 200, as taken before", known(sent, bodies), sent[:2])
    more = records(1_000, 200, base())
    sent = again.send(requests(more))
    expect("killed: records not sent before are taken as new", sent == [] and reader.holds(1_200), sent[:2])
    expect("killed: and the first are in the table once still", reader.answers_as(some + more) == [], reader.answers_as(some + more)[:3])
    again.end(), reader.end()


def amid(where):
    some = records(0, 1_000, base())
    bodies = requests(some)
    server = Server(where, "server", NEVER)
    if not expect("amid: a server that hands nothing on for its age answers", server.answers(), server.says()[-600:]):
        return
    sent = server.send(bodies)
    time.sleep(1.0)
    expect("amid: every request is acknowledged, and the records are in the log and in no file", sent == [] and server.stats().get("rows_committed") == 0, [sent[:2], server.stats().get("rows_committed")])
    # The log as it is before the commit. A server stopped just after the commit, by a kill or by its
    # machine, leaves the table with the records and the log as it is here.
    shutil.copytree(where / "wal", where / "wal-before")
    expect("amid: told to end, the server commits what its log holds", server.end() == 0, server.says()[-600:])
    shutil.rmtree(where / "wal")
    (where / "wal-before").rename(where / "wal")
    again, reader = Server(where, "server-again"), Reader(where, "reader")
    if not expect("amid: a server started on the log as it was before the commit, and a reader, answer", again.answers() and reader.answers(), [again.says()[-600:], reader.says()[-600:]]):
        return
    expect("amid: it says that the log's segments were committed, and does not read them back", "were committed before the server stopped: not replayed" in again.says(), again.says()[-800:])
    more = records(1_000, 200, base())
    sent = again.send(requests(more))
    # The new records are in the table after anything the start would have written again.
    expect("amid: records not sent before are taken as new", sent == [] and reader.holds(1_200), sent[:2])
    expect("amid: and the first are in the table once: every answer is the one the records give", reader.answers_as(some + more) == [], reader.answers_as(some + more)[:3])
    sent = again.send(bodies)
    expect("amid: the first requests sent again are each answered 200, as taken before", known(sent, bodies), sent[:2])
    time.sleep(3.0)
    expect("amid: and are in the table once still", reader.answers_as(some + more) == [], reader.answers_as(some + more)[:3])
    again.end(), reader.end()


def told(where):
    some = records(0, 1_000, base())
    bodies = requests(some)
    server = Server(where, "server", NEVER)
    if not expect("told: a server that hands nothing on for its age answers", server.answers(), server.says()[-600:]):
        return
    sent = server.send(bodies)
    expect("told: every request is acknowledged", sent == [], sent[:2])
    time.sleep(1.0)
    expect("told: the records are in the log and in no file", server.stats().get("rows_committed") == 0, server.stats().get("rows_committed"))
    expect("told: told to end, the server ends in order", server.end(signal.SIGTERM) == 0, server.says()[-800:])
    reader = Reader(where, "reader")
    if not expect("told: a reader answers, with no server running", reader.answers(), reader.says()[-600:]):
        return
    expect("told: every record was written out before the server ended", reader.rows() == len(some), reader.rows())
    expect("told: every answer is the one the records give", reader.answers_as(some) == [], reader.answers_as(some)[:3])
    again = Server(where, "server-again")
    expect("told: a server started again answers", again.answers(), again.says()[-600:])
    sent = again.send(bodies)
    expect("told: the same requests sent to it are each answered 200, as taken before", known(sent, bodies), sent[:2])
    time.sleep(3.0)
    expect("told: nothing is added: every answer is the one the records give still", reader.answers_as(some) == [], reader.answers_as(some)[:3])
    again.end(), reader.end()


def held(where):
    server = Server(where, "server")
    if not expect("held: a server answers", server.answers(), server.says()[-600:]):
        return
    second = Server(where, "second")
    status = until(lambda: second.process.poll(), within=10)
    expect("held: a second server on the same log ends at once, and not in order", status not in (None, 0), [status, second.says()[-600:]])
    expect("held: and says that the log is held, in which directory and by which process", str(where / "wal") in second.says() and str(server.process.pid) in second.says(), second.says()[-600:])
    some = records(0, 100, base())
    reader = Reader(where, "reader")
    sent = server.send(requests(some))
    expect("held: the first server goes on taking, and its records are asked", sent == [] and reader.answers() and reader.holds(100) and reader.answers_as(some) == [], [sent[:2], server.says()[-400:], reader.says()[-400:]])
    second.end(), server.end(), reader.end()


def data_files(where, table="logs"):
    """How many data files the table's directory holds, under its days if it is divided by day."""
    return sum(1 for _ in (where / table / "data").rglob("*.parquet"))


def versions(where, table="logs"):
    """The numbers of the versions the table's directory holds, oldest first."""
    return sorted(int(path.name[1:].split(".")[0]) for path in (where / table / "metadata").glob("v*.metadata.json"))


def pack(where, table="logs"):
    """`siglake pack` run to its end on the table: what it says it did, or its status and what it said."""
    environment = {key: value for key, value in os.environ.items() if not key.startswith("SIGLAKE_")}
    ran = subprocess.run([SIGLAKE, "pack", "--table", f"file://{where / table}"], stdin=subprocess.DEVNULL, capture_output=True, text=True, env=environment, timeout=WAIT)
    try:
        said = json.loads(ran.stdout) if ran.returncode == 0 else None
    except ValueError:
        said = None
    return said if isinstance(said, dict) else {"status": ran.returncode, "said": (ran.stdout + ran.stderr)[-600:]}


def merged(where):
    some = records(0, 1_600, base())
    rounds = [some[at:at + 100] for at in range(0, len(some), 100)]
    server, reader = Server(where, "server", [*SOON, "--max-segment-age-secs", "0.2", "--merge=false"]), Reader(where, "reader")
    if not expect("merged: a server that merges nothing, and a reader, answer", server.answers() and reader.answers(), [server.says()[-600:], reader.says()[-600:]]):
        return
    sent = 0

    def send(some_rounds):
        """Each round sent and waited for, so that each is a commit of its own."""
        nonlocal sent
        well = True
        for one in some_rounds:
            sent += len(one)
            well = server.send(requests(one)) == [] and reader.holds(sent) and well
        return well

    expect("merged: eight rounds of records are taken, each a commit of its own", send(rounds[:8]) and data_files(where) >= 8, data_files(where))
    expect("merged: every answer is the one the records give", reader.answers_as(some[:sent]) == [], reader.answers_as(some[:sent])[:3])
    # A term pack, gathered from the indexes of the files there are: a reader goes to one for a question
    # that asks eight files or more. The server's next commit meets the pack's, and its file is not one
    # the pack speaks for. What follows merges the pack's files away under the pack.
    said, counted = pack(where), reader.tallied()
    expect("merged: `siglake pack` gathers a term pack from the index of every file and names it in the table", bool(said.get("pack")) and said.get("files") == said.get("table_files") == data_files(where),
           [said, data_files(where)])
    expect("merged: a round more is taken on the pack's commit: every answer is the one the records give, some counted by the pack's tally",
           send(rounds[8:9]) and reader.answers_as(some[:sent]) == [] and reader.tallied() > counted, [reader.answers_as(some[:sent])[:3], counted, reader.tallied()])
    small = data_files(where)
    first = Compactor(where, "first")
    expect("merged: a compactor started on the table keeps it", first.answers() and bool(until(lambda: first.stats().get("compactor_tables_kept") == 1)), first.says()[-600:])
    second = Compactor(where, "second")
    expect("merged: three more rounds are taken while it works", second.answers() and send(rounds[9:12]), second.says()[-600:])
    expect("merged: it puts small files together", bool(until(lambda: first.stats().get("merge_commits", 0) >= 1)), first.says()[-600:])
    stats = second.stats()
    expect("merged: a second compactor of the table keeps nothing and merges nothing while the first is there", (stats.get("compactor_tables_kept"), stats.get("merge_commits")) == (0, 0),
           {key: stats.get(key) for key in ("compactor_tables_kept", "merge_commits")})
    expect("merged: every answer is the one the records give, with files merged under the reader", reader.answers_as(some[:sent]) == [], reader.answers_as(some[:sent])[:3])
    first.end(signal.SIGKILL)
    expect("merged: the first killed, four more rounds are taken", send(rounds[12:]))
    # The server's last commit is this version or one before it. From here it is sent nothing.
    had = versions(where)[-1]
    expect("merged: the second keeps the table once the first's name on it has run out", bool(until(lambda: second.stats().get("compactor_tables_kept") == 1)), second.says()[-600:])
    expect("merged: and merges: the table comes to a few files, and those of old versions are taken out of its directory",
           bool(until(lambda: second.stats().get("merge_commits", 0) >= 1 and data_files(where) <= 4)), [small, data_files(where), second.says()[-600:]])
    expect("merged: every record is in the table once still: every answer is the one the records give", reader.rows() == len(some) and reader.answers_as(some) == [], [reader.rows(), reader.answers_as(some)[:3]])
    # The versions before the one the merges left have their time (three seconds here) and are taken out,
    # with the files only they named. Nothing that version names goes with them.
    settled = versions(where)[-1]
    if expect("merged: upkeep takes out every version before the one the merges left", bool(until(lambda: versions(where)[0] >= settled)), [settled, versions(where)]):
        late = Reader(where, "reader-late")
        expect("merged: and nothing the table still names: a reader started now gives every answer the records give", late.answers() and late.answers_as(some) == [],
               late.answers_as(some)[:3] if late.answers() else late.says()[-600:])
        # The version the server last made is among those taken out, and so is the one after it: that
        # name is free again, and the table has gone on far past it. What the server takes now is to be
        # in the table all the same, and not at the name it would have had.
        more = records(len(some), 100, base())
        free = bool(until(lambda: versions(where)[0] > had + 1))
        taken = server.send(requests(more))
        expect("merged: a round more, taken by the server once its last version and the name after it are taken out, is in the table",
               free and taken == [] and reader.holds(len(some) + len(more)), [had, versions(where), taken[:2], server.says()[-600:]])
        both = [it.answers_as(some + more)[:3] if it.holds(len(some) + len(more)) else it.rows() for it in (reader, late)]
        expect("merged: and every answer is the one all the records give, by the reader that followed the table and by the one started after the versions went", both == [[], []], both)
        late.end()
    expect("merged: told to end, the compactor gives the table up and ends in order", second.end() == 0 and "gives the table up" in second.says(), second.says()[-600:])
    server.end(), reader.end()


def workspace(where):
    if not CATALOG:
        print("       workspace: left out: SIGLAKE_TEST_CATALOG names no catalog", flush=True)
        return
    name = f"e2e_{uuid.uuid4().hex[:12]}"
    environment = {**{key: value for key, value in os.environ.items() if not key.startswith("SIGLAKE_")}, "SIGLAKE_CATALOG": CATALOG}

    def siglake(*arguments):
        """The program run to its end with the catalog: its status and what it printed, a JSON value a line."""
        ran = subprocess.run([SIGLAKE, *arguments], stdin=subprocess.DEVNULL, capture_output=True, text=True, env=environment, timeout=WAIT)
        try:
            return ran.returncode, [json.loads(line) for line in ran.stdout.splitlines() if line.startswith("{")]
        except ValueError:
            return ran.returncode, ran.stdout[-300:] + ran.stderr[-300:]

    try:
        made = siglake("create-workspace", name, "--tables-root", f"file://{where / 'tables'}")
        if not expect("workspace: a workspace is made", made[0] == 0, made):
            return
        status, listed = siglake("catalog", "list", name)
        expect("workspace: the catalog lists its three tables", status == 0 and sorted(row.get("table") for row in listed) == [f"{name}.logs", f"{name}.metrics", f"{name}.traces"], [status, listed])
        some = records(0, 1_000, base())
        first, second = some[:600], some[600:]
        server, compactor, reader = Server(where, "server", workspace=name), Compactor(where, "compactor", workspace=name), Reader(where, "reader", workspace=name)
        if not expect("workspace: a server of the root's tables, a compactor of the workspace and a reader answer", server.answers() and compactor.answers() and reader.answers(),
                      [server.says()[-600:], compactor.says()[-600:], reader.says()[-600:]]):
            return
        sent = server.send(requests(first))
        expect("workspace: records sent under the workspace's header are taken, and asked by the workspace's name", sent == [] and reader.holds(len(first)), sent[:2])
        expect("workspace: every answer is the one the records give", reader.answers_as(first) == [], reader.answers_as(first)[:3])
        unmade = server.send(requests(first[:50]), workspace=name + "_unmade")
        expect("workspace: a workspace that was not made is refused, 404", [status for status, _ in unmade] == [404], unmade)
        status, at = siglake("catalog", "where", f"{name}.logs")
        expect("workspace: the catalog says where the table's newest version is", status == 0 and at[0].get("version", 0) >= 2 and at[0].get("metadata_location", "").startswith(f"file://{where / 'tables'}"), [status, at])
        expect("workspace: the server ends in order", server.end() == 0, server.says()[-600:])
        # Killed with acknowledged records in its log, as in `killed`, where the tables are a catalog's.
        waiting = Server(where, "server-waiting", NEVER, workspace=name)
        sent = waiting.send(requests(second)) if waiting.answers() else None
        time.sleep(1.0)
        expect("workspace: a server that hands nothing on acknowledges more, and the table holds none of it", sent == [] and reader.rows() == len(first), [sent, reader.rows()])
        waiting.end(signal.SIGKILL)
        again = Server(where, "server-again", workspace=name)
        expect("workspace: a server started again writes them from its log", again.answers() and reader.holds(len(some)), again.says()[-600:])
        time.sleep(2.0)
        expect("workspace: every record is in the table once: every answer is the one the records give", reader.answers_as(some) == [], reader.answers_as(some)[:3])
        expect("workspace: the three end in order", (again.end(), compactor.end(), reader.end()) == (0, 0, 0), [again.says()[-300:], compactor.says()[-300:], reader.says()[-300:]])
    finally:
        for program in list(running):
            program.end(signal.SIGKILL, within=10)
        for table in ("logs", "traces", "metrics"):
            siglake("catalog", "forget", f"{name}.{table}")


# A release's tables: each with what a reader is told of it by, its shape and how it is divided.
TABLES = (("logs", "--table", "otel", "day"), ("spans", "--traces-table", "traces", "none"), ("points", "--metrics-table", "metrics", "none"))
# What a server of a table divided by day is told: such a table's files are cut from rows in the order of time.
BY_DAY = ["--partition", "day", "--order", "time"]


def alone(held):
    """Whether this run now has the place the releases' tables are put back at, and no other."""
    try:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def look(table, shape, partition):
    """A writer's look over a table that changes nothing (`siglake upkeep --dry-run`, with a retention of a
    hundred years): its status and what it reports."""
    environment = {key: value for key, value in os.environ.items() if not key.startswith("SIGLAKE_")}
    ran = subprocess.run([SIGLAKE, "upkeep", "--table", f"file://{table}", "--shape", shape, "--partition", partition, "--dry-run", "--retention-secs", "3153600000"],
                         stdin=subprocess.DEVNULL, capture_output=True, text=True, env=environment, timeout=WAIT)
    try:
        return ran.returncode, json.loads(ran.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        return ran.returncode, {"said": (ran.stdout + ran.stderr)[-600:]}


def released(where):
    releases = [json.loads(made.read_text()) for made in sorted(RELEASED.glob("*/MADE.json"))]
    held = open(f"{PLACE}.lock", "w")
    # Another run of this part has the place for some ten seconds. Several beside each other, as the parts
    # of scripts/take_outs.py are on one machine, wait their turn: five minutes at the most.
    if not expect(f"released: no other run has {PLACE}", bool(until(lambda: alone(held), within=10 * WAIT))):
        return
    try:
        shutil.rmtree(PLACE, ignore_errors=True)
        shutil.copytree(RELEASED, PLACE)
        # Read as it was left: each table by a reader on its defaults and by one told to go by the manifests.
        readers = {(release["version"], table): [Reader(PLACE / release["version"], f"reader-{table}{'-by-manifests' if more else ''}", table=table, told=told, more=more) for more in ([], ["--no-file-list"])]
                   for release in releases for table, told, _, _ in TABLES}
        for release in releases:
            version = release["version"]
            for table, _, shape, partition in TABLES:
                differs = [reader.otherwise(release[table]["answers"])[:3] if reader.answers() else reader.says()[-600:] for reader in readers[version, table]]
                expect(f"released: {version}: {table}: every answer is the one the release's own reader gave, by the file list and by the manifests", differs == [[], []], differs)
                # A file list this tree no longer reads costs no answer, only the time of going by the manifests.
                lists = [reader.listed() for reader in readers[version, table]]
                expect(f"released: {version}: {table}: the reader on its defaults has the files from the release's file list, and the other from its manifests", lists == [True, False], lists)
                status, report = look(PLACE / version / table, shape, partition)
                expect(f"released: {version}: {table}: a look that changes nothing counts the rows the release left", (status, report.get("rows_left")) == (0, release[table]["rows"]), [status, report])
        # Gone on from: a server on the release's log, then a compactor beside it.
        servers = {release["version"]: Server(PLACE / release["version"], "server", [*SOON, "--max-segment-age-secs", "0.2", "--merge=false", *BY_DAY]) for release in releases}
        for release in releases:
            version, logs, reader = release["version"], release["logs"], readers[release["version"], "logs"][0]
            expect(f"released: {version}: a server started on the release's log writes the records it holds", servers[version].answers() and reader.holds(logs["rows_with_log"]), servers[version].says()[-600:])
            # One segment of the log is in the table already, which the table's entry for the log says.
            expect(f"released: {version}: it says that a segment of the log was committed, and does not read that one back", "were committed before the server stopped: not replayed" in servers[version].says(), servers[version].says()[-800:])
            expect(f"released: {version}: every answer is the one the release gave once its own server had read that log", reader.otherwise(logs["answers_with_log"]) == [], reader.otherwise(logs["answers_with_log"])[:3])
        small = {release["version"]: data_files(PLACE / release["version"]) for release in releases}
        compactors = {release["version"]: Compactor(PLACE / release["version"], "compactor", more=["--partition", "day"]) for release in releases}
        for release in releases:
            version, logs, root, compactor = release["version"], release["logs"], PLACE / release["version"], compactors[release["version"]]
            expect(f"released: {version}: a compactor puts the release's files together: the table comes to fewer", compactor.answers() and bool(until(lambda: data_files(root) < small[version])),
                   [small[version], data_files(root), compactor.says()[-600:]])
            settled = versions(root)[-1]
            expect(f"released: {version}: upkeep takes out every version the release left", bool(until(lambda: versions(root)[0] >= settled)), [settled, versions(root)])
            late = Reader(root, "reader-late")
            differs = [reader.otherwise(logs["answers_with_log"])[:3] if reader.answers() else reader.says()[-600:] for reader in (readers[version, "logs"][0], late)]
            expect(f"released: {version}: every answer is that one still, by the reader that saw it happen and by one started now", differs == [[], []], differs)
    finally:
        for program in list(running):
            program.end(signal.SIGKILL, within=10)
        # With the part's directory, which is kept if anything was wrong: the place is left empty.
        if PLACE.exists():
            shutil.move(str(PLACE), str(where / "released"))
        held.close()


PARTS = {"taken": taken, "killed": killed, "amid": amid, "told": told, "held": held, "merged": merged, "workspace": workspace, "released": released}


def main():
    arguments = sys.argv[1:]
    keep = "--keep" in arguments
    asked = [a for a in arguments if a != "--keep"] or list(PARTS)
    for part in asked:
        if part not in PARTS:
            sys.exit(f"end_to_end: no part {part}: the parts are {', '.join(PARTS)}")
    for program in (SIGLAKE, str(pathlib.Path(SIGLAKE).parent / "siglake-query")):
        if not os.access(program, os.X_OK):
            sys.exit(f"end_to_end: {program} is not there: build both programs and put the reader's beside the other (see the top of this file), or name the program in SIGLAKE_BIN")
    # Told to end, as a time limit tells it, the script ends as it does when interrupted: by way of what
    # ends the programs it started and puts back what a part took.
    for told in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(told, lambda number, _frame: sys.exit(128 + number))
    began = time.monotonic()
    try:
        for part in asked:
            since = time.monotonic()
            try:
                PARTS[part](directory(part))
            except Exception as err:  # a part that could not go on is wrong, and the others are still tried
                expect(f"{part}: went through", False, repr(err))
            finally:
                for program in list(running):
                    program.end(signal.SIGKILL, within=10)
            print(f"       {part}: {time.monotonic() - since:.1f} s", flush=True)
    finally:
        for where in kept:
            if keep or wrong:
                print(f"       kept: {where}", flush=True)
            else:
                shutil.rmtree(where, ignore_errors=True)
    print(f"{len(wrong)} wrong, {time.monotonic() - began:.1f} s" if wrong else f"all as it should be, {time.monotonic() - began:.1f} s", flush=True)
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
