#!/usr/bin/env python3
"""Other engines' figures on the hard corpus, gathered into one file.

    engines_file.py <records directory> <1b|10b> <out json> [shaped]

The benchmark repository's trials write one record an engine for a run of the
hard corpus (`trials/records/hard-<rows>-<engine>.json`): its load and the
sixteen operations by the hard corpus's rule, every answer compared with the
oracle's. This reads every such record of one size and writes what the
benchmarks page sets beside this project's own figures: the engine as the
record names it, its machine, its load until every row could be asked for
from the store, its live bytes, and each operation's cold and warm medians.

With `shaped` it reads instead the records of the hard corpus's second
question set (`trials/records/shaped-<rows>-<engine>.json`): forty-one
questions in the shapes of Hippodrome's, asked by the same rule of the
table the engine's sixteen operations were asked of, or of one loaded the
same way. Each question says its family, and the record says which truth
its answers were held to.

The clock. `cold_ms` and `warm_ms` in the file written are by the rule's
clock, from the sending of a request until its reply's body has been read
whole. A record of the sixteen has them under those names; a record of the
forty-one has them as `cold_request_ms` and `warm_request_ms`, beside a
clock that ran on until the answer had been compared, which is not read.
Every record says in a note that begins `Clock:` what its figures held, and
that note is carried as the engine's `clock`. A record without one stops
this script: a figure by a clock nobody has stated goes on no page.

A record whose name has `cloudprem` in it is passed over: the page's figures
of Datadog BYOC are its publisher's.
"""
import glob
import json
import os
import sys


def main():
    records, size, out = sys.argv[1], sys.argv[2], sys.argv[3]
    shaped = sys.argv[4:] == ["shaped"]
    if sys.argv[4:] and not shaped:
        sys.exit(f"the fourth argument is `shaped` or nothing: {sys.argv[4:]}")
    stem = "shaped" if shaped else "hard"
    engines = []
    for path in sorted(glob.glob(os.path.join(records, f"{stem}-{size}-*.json"))):
        record = json.load(open(path))
        if "cloudprem" in os.path.basename(path).lower() or "cloudprem" in record["engine"].lower():
            print(f"not read: {os.path.basename(path)}", file=sys.stderr)
            continue
        clock = [note for note in record["notes"] if note.startswith("Clock:")]
        if len(clock) != 1:
            sys.exit(f"{os.path.basename(path)}: {len(clock)} notes begin with Clock:, and one is to")
        engine = {
            "engine": record["engine"],
            "machine": record["machine"],
            "record": os.path.basename(path),
            "source": record["source"],
            "rows": record["rows"],
            "clock": clock[0],
        }
        cold, warm = ("cold_request_ms", "warm_request_ms") if shaped else ("cold_ms", "warm_ms")
        if shaped:
            engine["table"] = record["table"]
            engine["truth"] = record["truth"]["words"]
        else:
            load = record["load"]
            engine["load"] = {
                "searchable_seconds": round(load["visible_seconds"], 1),
                "rows_per_second": load["rows_per_second"],
                "live_bytes": load["live_bytes"],
            }
        engine["queries"] = [
            {"id": q["id"], "name": q["name"], **({"family": q["family"]} if shaped else {}), "status": q["status"],
             **({} if q["status"] == "passed" else {"reason": q.get("reason")}),
             "cold_ms": q.get(cold), "warm_ms": q.get(warm),
             "answers_equal_to_oracle": q.get("answers_equal_to_oracle"), "requests": q.get("requests")}
            for q in record["queries"]
        ]
        for q, of in zip(engine["queries"], record["queries"]):
            if q["status"] == "passed" and (q["cold_ms"] is None or q["warm_ms"] is None):
                sys.exit(f"{os.path.basename(path)}: {q['id']} passed and has no {cold} or {warm}")
            if q["status"] != "passed":
                q["cold_ms"] = q["warm_ms"] = None
        engines.append(engine)
    if not engines:
        sys.exit(f"no record of {stem}-{size} under {records}")
    protocols = {json.load(open(os.path.join(records, e["record"])))["protocol"] for e in engines}
    doc = {
        "source": "the benchmark repository's trials (trials/records), one run of three rounds an engine, "
                  "each on a machine of its own with its table in S3",
        "protocol": sorted(protocols)[0] if len(protocols) == 1 else sorted(protocols),
        **({"set": "shaped"} if shaped else {}),
        "clock": "cold_ms and warm_ms are medians by the rule's clock, from the sending of a request until its reply's "
                 "body has been read whole; each engine's own clock line says what its figures held",
        "engines": engines,
    }
    with open(out, "w") as f:
        json.dump(doc, f, indent=1)
        f.write("\n")
    for e in engines:
        asked = [q for q in e["queries"] if q["cold_ms"] is not None]
        print(f"{e['engine']}: {len(asked)} of {len(e['queries'])} {'questions' if shaped else 'operations'} asked")


if __name__ == "__main__":
    main()
