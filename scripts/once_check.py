#!/usr/bin/env python3
"""That a request sent again is taken once, asked of servers that
scripts/once_check.sh starts, kills and starts again.

    once_check.py note   <state.json> <name> <server> [<when the load began> <its seconds>]
    once_check.py count  <state.json> <name> <workspace> <server> <reader> <the senders' result>
    once_check.py first  <state.json> <label> <server>
    once_check.py second <state.json> <label> <server> <reader> <out.jsonl>

note    just before a kill: what the server that is about to be killed says
        it answered as taken before, how many requests it remembers, and
        whether the load's time is not up yet.
count   the senders being done: waits until the table of <workspace> holds
        what the server has taken and that is committed, and sets what the
        table holds beside what the senders were acknowledged.
first   single requests to a server that remembers for five seconds; then
        the script stops that server in order and starts it again.
second  the same requests to the server that started, at once and after
        more than it remembers anything for; then the line of the whole
        check is appended to <out.jsonl>, with "same" true when all was so.
"""
import json
import sys
import time
import urllib.error
import urllib.request

import otlp_contract_check
from otlp_contract_check import TAKEN_BEFORE, http, item, keep, ld, logs, send, state_of

# What the server of the single requests remembers for, in seconds.
REMEMBERS = 5


def measures(server):
    said = {}
    for line in send(server, "/metrics", b"", method="GET")[2].decode().splitlines():
        name, _, value = line.rpartition(" ")
        try:
            said[name] = float(value)
        except ValueError:
            pass
    return said


def counted(reader, table):
    body = json.dumps({"query": f"select count(*) as n from {table}"}).encode()
    request = urllib.request.Request(f"http://{reader}/api/v1/sql", data=body, method="POST", headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=120) as reply:
            rows = json.loads(reply.read().decode()).get("rows")
            return rows[0]["n"] if rows else None
    except (urllib.error.URLError, OSError, ValueError):
        return None


def note(state_path, name, server):
    state = state_of(state_path)
    said = measures(server)
    state.setdefault(name, []).append({"sent_twice": said.get("siglake_sent_twice"), "sent_twice_rows": said.get("siglake_sent_twice_rows"),
                                       "remembered": said.get("siglake_requests_remembered"), "forgotten_early": said.get("siglake_requests_forgotten_early")})
    keep(state_path, state)


def count(state_path, name, workspace, server, reader, sent_path, seconds, *kills_at):
    state = state_of(state_path)
    # How far into the load each kill fell, by the script, which takes the load's start a moment before its senders
    # begin and a kill's time a moment after it: a kill within the load's time by these is within it by theirs.
    kills_at = [float(at) for at in kills_at]
    with open(sent_path) as file:
        sent = json.loads(file.read().splitlines()[-1])
    # The server that is up now took some of the rows and read the rest
    # back from the log it was killed on: once it has committed all it
    # holds, the table holds everything, and is counted then.
    until, held, said = time.time() + 180, None, {}
    while time.time() < until:
        said = measures(server)
        now = counted(reader, f"{workspace}.logs")
        if said.get("siglake_rows_committed") == said.get("siglake_records_in") and now is not None and now == held and now >= sent["rows"]:
            break
        held = now
        time.sleep(2)
    note(state_path, name, server)
    state = state_of(state_path)
    noted = state[name]
    more = (held or 0) - sent["rows"]
    out = {"acknowledged_rows": sent["rows"], "acknowledged_requests": sent["requests"], "rows_in_the_table": held, "rows_more_than_acknowledged": more,
           "requests_sent_again": sent["retries"] + sent["resent"], "errors_the_senders_saw": sent["errors"], "rows_per_s": round(sent["rows_per_s"]),
           "kills": len(noted) - 1, "kills_at_s": kills_at, "kills_under_the_load": sum(1 for at in kills_at if at < float(seconds)),
           # Sent, not answered and given up by its sender: such a request may be in the table, acknowledged to no one.
           "unanswered_at_the_end": sent.get("unanswered"),
           "answered_as_taken_before": sum(int(one["sent_twice"] or 0) for one in noted),
           "rows_answered_as_taken_before": sum(int(one["sent_twice_rows"] or 0) for one in noted),
           "remembered_at_the_end": noted[-1]["remembered"], "forgotten_early": sum(int(one["forgotten_early"] or 0) for one in noted)}
    state[f"{name}_result"] = out
    print(f"{name}: {json.dumps(out)}", flush=True)
    if name == "once":
        item(f"a server killed {out['kills']} times under senders that send again what was not answered, every kill within the load and every request answered in the end: "
             "its table holds what they were acknowledged, and no row more",
             (sent["rows"], 0, out["kills"], 0), (held, more, out["kills_under_the_load"], out["unanswered_at_the_end"]))
        item("and it answered some of what was sent again as taken before, which is where the rows it did not take twice went", True, out["answered_as_taken_before"] > 0)
        item("it forgot none of them sooner than it is told to", 0, out["forgotten_early"])
    else:
        item("the same with nothing remembered: every row acknowledged is in the table, and rows more than were acknowledged, of requests that were sent again", (True, True),
             (held is not None and held >= sent["rows"], more > 0))
        item("and that server answered nothing as taken before", 0, out["answered_as_taken_before"])
    keep(state_path, state)


def requests(label):
    """The single requests of [first] and [second]: for one workspace, the
    same bytes under no name and under one."""
    by = f"siglake-workspace: {label}_short"
    return by, logs(6, words="remembered for five seconds"), f"idempotency-key: {label}-named"


def answer(got):
    return (got[0], "taken before" if got[2] == ld(1, ld(2, TAKEN_BEFORE.encode())) else got[2].hex()[:60])


def first(state_path, label, server):
    state = state_of(state_path)
    by, body, name = requests(label)
    print(f"single requests, to a server that remembers for {REMEMBERS} seconds")
    item("a request is taken, and under a name of its sender's the same bytes once more", [(200, ""), (200, "")], [answer(http(server, "logs", body, by, name=None)), answer(http(server, "logs", body, by, name=name))])
    item("sent again at once, each is answered as taken before", [(200, "taken before"), (200, "taken before")],
         [answer(http(server, "logs", body, by, name=None)), answer(http(server, "logs", body, by, name=name))])
    state["first_at"] = time.time()
    state["first_now"] = otlp_contract_check.NOW
    keep(state_path, state)


def second(state_path, label, server, reader, out_path):
    state = state_of(state_path)
    # The requests as they were made the first time: their times are their makers'.
    otlp_contract_check.NOW = state["first_now"]
    by, body, name = requests(label)
    waited = time.time() - state["first_at"]
    known = [answer(http(server, "logs", body, by, name=None)), answer(http(server, "logs", body, by, name=name))]
    # Known for five seconds at the least: what a server that took longer
    # than that to stop and start says of them is no fault either way.
    if waited < REMEMBERS:
        item(f"the server stopped in order and started again, {waited:.1f} s later they are known still", [(200, "taken before"), (200, "taken before")], known)
    else:
        print(f"the server took {waited:.1f} s to stop and start, longer than it remembers for: not looked at", flush=True)
    # Forgotten two stretches after they were taken, or after their rows
    # were committed where the server has started since: three from now
    # is past both.
    time.sleep(3 * REMEMBERS + 1)
    item("once more than it remembers anything for has passed they are forgotten, and taken again", [(200, ""), (200, "")],
         [answer(http(server, "logs", body, by, name=None)), answer(http(server, "logs", body, by, name=name))])
    want = 12 + 6 * sum(1 for one in known if one == (200, "")) + 12
    until, held = time.time() + 60, None
    while held != want and time.time() < until:
        time.sleep(1)
        held = counted(reader, f"{label}_short.logs")
    item("and the table holds each as often as it was taken", want, held)
    keep(state_path, state)
    items = state["items"]
    line = {"label": label, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "items": len(items), "ok": sum(1 for one in items if one["ok"]),
            "wrong": [one for one in items if not one["ok"]], "remembering": state.get("once_result"), "remembering_nothing": state.get("twice_result"),
            "same": bool(items) and all(one["ok"] for one in items)}
    with open(out_path, "a") as file:
        file.write(json.dumps(line) + "\n")
    print(f"ONCE-CHECK {label}: {line['ok']} of {line['items']}", flush=True)


if __name__ == "__main__":
    {"note": note, "count": count, "first": first, "second": second}[sys.argv[1]](*sys.argv[2:])
