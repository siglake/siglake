#!/usr/bin/env python3
"""What a server holds a workspace to (src/limits.rs), asked of a server that
scripts/limits_check.sh starts with a file of limits.

    limits_check.py file    <limits.json> <label> <rows a second for <label>_rows>
    limits_check.py form    <state.json> <label> <server>
    limits_check.py rates   <state.json> <label> <server> <result of each of the three load generators>
    limits_check.py changed <state.json> <label> <server> <limits.json>
    limits_check.py count   <state.json> <label> <server> <result of the last load generator> <out.jsonl>

file     writes the limits: 1,000 rows a second for a workspace the file
         does not name, as many as said for <label>_rows, 40 MiB a second
         and five seconds' worth at once for <label>_mib, nothing for
         <label>_free. Written beside and moved into place, so that a
         server never reads half of it.
form     single requests, and each answer looked at.
rates    after three load generators have sent for a minute at once: what
         each workspace was taken at, by its sender's count and the
         server's.
changed  while a load generator sends to <label>_rows: what it is taken at,
         the limit doubled in the file, and what it is taken at then.
count    every row acknowledged is counted for its table, and no other,
         and all of them are committed within a minute.

Each thing checked is a line "ok" or "WRONG"; the line appended to
<out.jsonl> has "same" true when all were ok.
"""
import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from otlp_contract_check import ITEMS, grpc, http, item, json_logs, keep, logs, send, spans, state_of, status_code  # noqa: E402

DEFAULT_ROWS = 1_000
MIB, BURST = 40, 5
WHY = "the workspace has sent what it may for now: send again"


def write(path, label, rows):
    limits = {
        "default": {"rows_per_second": DEFAULT_ROWS},
        "workspaces": {
            f"{label}_rows": {"rows_per_second": int(rows)},
            f"{label}_mib": {"mib_per_second": MIB, "burst_seconds": BURST},
            f"{label}_free": {},
        },
    }
    with open(path + ".new", "w") as file:
        json.dump(limits, file)
    os.replace(path + ".new", path)


def measures(server):
    """What /metrics says: a number by its name with its labels."""
    said = {}
    for line in send(server, "/metrics", b"", method="GET")[2].decode().splitlines():
        name, _, value = line.rpartition(" ")
        try:
            said[name] = float(value)
        except ValueError:
            pass
    return said


def refused(said, workspace):
    return said.get(f'siglake_workspace_refused_limit{{workspace="{workspace}"}}')


def taken(said, workspace, what="records_in"):
    return said.get(f'siglake_table_{what}{{workspace="{workspace}",table="logs"}}')


def result(path):
    with open(path) as file:
        return json.loads(file.read().splitlines()[-1])


def within(what, want, got, low, high):
    """Whether `got` is `want` to within the two ratios, said with both."""
    ratio = got / want if want else 0.0
    ok = low <= ratio <= high
    ITEMS.append({"what": what, "want": [round(want * low), round(want * high)], "got": round(got), "ok": ok})
    print(("ok    " if ok else "WRONG ") + f"{what}: {got:,.0f} where {want:,.0f} was to be, {ratio:.4f} of it", flush=True)
    return ratio


def form(state_path, label, server):
    state = state_of(state_path)
    workspace = f"{label}_form"
    by = f"siglake-workspace: {workspace}"
    print("1. one request after another")
    item("a workspace that has anything left is taken, whatever the request's size: 3,000 rows where it may send 1,000 a second", 200,
         http(server, "logs", logs(3000), by)[0])
    owes_since = time.time()
    status, said, body = http(server, "logs", logs(10), by)
    item("the next is refused with 429, and told to send again in the two seconds it owes", (429, "2", WHY), (status, said.get("retry-after"), body.decode().strip()))
    status, said, body = send(server, "/v1/logs", json_logs(10), ("content-type: application/json", by))
    item("sent as JSON it is refused in JSON, with the code of UNAVAILABLE", (429, "2", 14), (status, said.get("retry-after"), status_code(body)))
    item("over gRPC it is UNAVAILABLE", 14, grpc(server, "logs", logs(10), by))
    item("by a table's header as by the workspace's", 429, http(server, "logs", logs(10), f"siglake-table: {workspace}.logs")[0])
    item("spans count against what the workspace may send as log records do", 429, http(server, "traces", spans(10), by)[0])
    item("another workspace is taken meanwhile: each is held by itself", 200, http(server, "logs", logs(10), f"siglake-workspace: {label}_form2")[0])
    time.sleep(max(0.0, owes_since + 2.3 - time.time()))
    item("once the two seconds are over it is taken again", 200, http(server, "logs", logs(10), by)[0])
    free = f"siglake-workspace: {label}_free"
    item("a workspace the file names with no limit is held to nothing, whatever the others are", [200] * 5, [http(server, "logs", logs(3000), free)[0] for _ in range(5)])
    said = measures(server)
    item("the refusals are counted for the workspace and for the server", (5, 5), (refused(said, workspace), said.get("siglake_refused_limit")))
    item("a workspace that is held and was never refused has a line that says so, one held to nothing has none", (0, None),
         (refused(said, f"{label}_form2"), refused(said, f"{label}_free")))
    item("nothing refused was counted as taken", (3010, 10, 15000), tuple(taken(said, f"{label}_{name}") for name in ("form", "form2", "free")))
    state["taken"] = {f"{label}_form": 3010, f"{label}_form2": 10, f"{label}_free": 15000}
    keep(state_path, state)


def rates(state_path, label, server, rows_path, mib_path, free_path):
    state = state_of(state_path)
    rows, mib, free = result(rows_path), result(mib_path), result(free_path)
    said = measures(server)
    print("2. a minute from three senders at once")
    limit = 200_000
    # What it may send in as long, the second's worth it began with, and the requests that were under way when it had sent it.
    held_rows = within("held to 200,000 rows a second, the workspace was taken at that and the second's worth it began with",
                       limit * (rows["send_seconds"] + 1), rows["rows"], 0.97, 1.005)
    held_mib = within(f"held to {MIB} MiB a second with {BURST} seconds' worth at once, over gRPC, the workspace was taken at that",
                      (MIB << 20) * (mib["send_seconds"] + BURST), mib["otlp_bytes"], 0.97, 1.01)
    item("its senders were refused, and sent everything in the end", (True, True, 0, 0), (rows["retries"] > 0, mib["retries"] > 0, rows["errors"], mib["errors"]))
    item("every refusal a sender was given is one the server counted for its workspace", (rows["retries"], mib["retries"]),
         (refused(said, f"{label}_rows"), refused(said, f"{label}_mib")))
    item("the workspace held to nothing was not refused once, at a million rows a second beside them", (0, 0, None), (free["retries"], free["errors"], refused(said, f"{label}_free")))
    within("and was taken at the million rows a second it sent", 1_000_000, free["rows_per_s"], 0.98, 1.02)
    item("no request waited for room it did not get", 0, said.get("siglake_refused_full"))
    state["taken"][f"{label}_rows"] = rows["rows"]
    state["taken"][f"{label}_mib"] = mib["rows"]
    state["taken"][f"{label}_free"] += free["rows"]
    item("the bytes counted for the workspace held by bytes are the bytes its sender was acknowledged", mib["otlp_bytes"], taken(said, f"{label}_mib", "bytes_in"))
    state["minute"] = {
        "rows_per_s_held_to_200000": round(rows["rows_per_s"]), "of_what_it_may_send": round(held_rows, 4), "refused_rows": rows["retries"],
        "mib_per_s_held_to_40": round(mib["otlp_bytes"] / mib["send_seconds"] / (1 << 20), 2), "of_what_it_may_send_mib": round(held_mib, 4), "refused_mib": mib["retries"],
        "rows_per_s_free": round(free["rows_per_s"]), "p99_ms_free": free.get("latency_ms_p99"),
    }
    keep(state_path, state)


def changed(state_path, label, server, limits_path):
    state = state_of(state_path)
    workspace = f"{label}_rows"
    print("3. the file changed under a load")

    def rate(seconds):
        first, began = taken(measures(server), workspace), time.time()
        time.sleep(seconds)
        return (taken(measures(server), workspace) - first) / (time.time() - began)

    time.sleep(3)
    before = rate(10)
    write(limits_path, label, 400_000)
    # A server looks at its file every two seconds.
    time.sleep(4)
    after = rate(20)
    within("before the file is changed the workspace is taken at 200,000 rows a second", 200_000, before, 0.97, 1.03)
    within("and at 400,000 within four seconds of the file's saying so, the server not started again", 400_000, after, 0.97, 1.03)
    state["changed"] = {"rows_per_s_before": round(before), "rows_per_s_after": round(after)}
    keep(state_path, state)


def count(state_path, label, server, again_path, out_path):
    state = state_of(state_path)
    again = result(again_path)
    state["taken"][f"{label}_rows"] += again["rows"]
    want = state["taken"]
    # A sender waits for its own rows to be committed, and with several at
    # once the last of another's may still be on their way: a server
    # commits every few seconds.
    said, until = measures(server), time.time() + 60
    while said.get("siglake_rows_committed") != sum(want.values()) and time.time() < until:
        time.sleep(0.5)
        said = measures(server)
    print("4. what was taken")
    item("the sender under the change sent everything in the end", 0, again["errors"])
    item("every row acknowledged is counted for its workspace's table, and no other", want, {workspace: taken(said, workspace) for workspace in want})
    item("and every one of them is committed", sum(want.values()), said.get("siglake_rows_committed"))
    keep(state_path, state)
    items = state["items"]
    line = {
        "label": label, "items": len(items), "ok": sum(1 for one in items if one["ok"]), "wrong": [one for one in items if not one["ok"]],
        "minute": state.get("minute"), "changed": state.get("changed"), "taken": want,
        "refused": {workspace: refused(said, workspace) for workspace in want},
        "same": bool(items) and all(one["ok"] for one in items),
    }
    with open(out_path, "a") as file:
        file.write(json.dumps(line) + "\n")
    print(json.dumps(line))


if __name__ == "__main__":
    {"file": write, "form": form, "rates": rates, "changed": changed, "count": count}[sys.argv[1]](*sys.argv[2:])
