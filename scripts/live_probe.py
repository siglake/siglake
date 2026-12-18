#!/usr/bin/env python3
"""One question asked of a query server on a schedule while its table is loaded.

  live_probe.py <port> <seconds between slots> <deadline seconds> <sql>

A slot every so many seconds from the start. A slot asks the question and
then how many rows the table holds. A slot that comes round while the last
ask is still out is skipped, and says so. Prints one JSON line a slot, and
runs until it is stopped.
"""
import json
import sys
import time
import urllib.request

PORT, EVERY, DEADLINE, SQL = int(sys.argv[1]), float(sys.argv[2]), float(sys.argv[3]), sys.argv[4]
URL = f"http://127.0.0.1:{PORT}"


def ask(sql, timeout):
    request = urllib.request.Request(URL + "/api/v1/sql", data=json.dumps({"query": sql}).encode(), headers={"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as r:
        return json.loads(r.read())


def main():
    started = time.time()
    slot = 0
    while True:
        due = started + slot * EVERY
        now = time.time()
        if now > due + EVERY:
            print(json.dumps({"slot": slot, "at_s": round(due - started, 1), "skipped": True}), flush=True)
            slot += 1
            continue
        if now < due:
            time.sleep(due - now)
        at = time.time()
        line = {"slot": slot, "at_s": round(at - started, 1), "epoch": round(at, 3)}
        try:
            reply = ask(SQL, DEADLINE)
            line["ms"] = round((time.time() - at) * 1e3, 1)
            line["n"] = list(reply["rows"][0].values())[0]
            line["gets"], line["bytes"] = reply["stats"].get("gets"), reply["stats"].get("bytes")
        except Exception as e:  # a slot that fails is a finding, not the end of the probe
            line["ms"] = round((time.time() - at) * 1e3, 1)
            line["error"] = str(e)[:300]
        try:
            line["rows"] = list(ask("SELECT count(*) AS n FROM hippo", 30)["rows"][0].values())[0]
            table = json.loads(urllib.request.urlopen(URL + "/stats", timeout=30).read())["tables"]["hippo"]
            line["version"], line["files"] = table["snapshot"]["metadata_version"], table["snapshot"]["files"]
        except Exception as e:
            line["rows_error"] = str(e)[:200]
        print(json.dumps(line), flush=True)
        slot += 1


if __name__ == "__main__":
    main()
