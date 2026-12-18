#!/usr/bin/env python3
"""The sixteen operations of the 90-day workload with the answers that
workload's own oracle published, for a table of its corpus.

    hard_truth.py <table location> <questions of an earlier round> <oracle json> <out dir>

queries.json  the sixteen (ids H01 to H16) as the earlier round asked them
truth.json    the published answers (`answers` of the oracle file, as
              bench/hard-10b-oracle.json, by the operation's name), counted
              from the source Parquet before any system saw a row

The oracle's latest 25 are timestamps and span ids. The question here asks
for each row's timestamp, service, severity and body, so those 25 rows are
read from the table by DuckDB, from the oracle's 25th timestamp on, and
their timestamps must be the oracle's: anything else is a failure.
"""
import json
import os
import sys

import duckdb

location, earlier, published, out = sys.argv[1].rstrip("/"), sys.argv[2], json.load(open(sys.argv[3])), sys.argv[4]
answers = published["answers"]
names = {q["id"]: q["name"] for q in published["queries"]}
questions = [q for q in json.load(open(f"{earlier}/queries.json")) if q["id"] in names]
assert len(questions) == 16, len(questions)

truth = []
for q in questions:
    name = names[q["id"]]
    if name == "latest_25":
        stamps = [row[0] for row in answers[name]]
        assert len(set(stamps)) == len(stamps) == 25, "the oracle's latest rows tie in time"
        con = duckdb.connect()
        con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
        con.execute("CREATE SECRET (TYPE S3, PROVIDER credential_chain, REGION 'us-west-2')")
        hint = con.execute(f"SELECT content FROM read_text('{location}/metadata/version-hint.text')").fetchone()[0]
        metadata = f"{location}/metadata/v{int(hint.strip())}.metadata.json"
        rows = con.execute(
            f"SELECT epoch_us(\"timestamp\"), service_name, severity_text, body FROM iceberg_scan('{metadata}') "
            f"WHERE \"timestamp\" >= make_timestamp({min(stamps)}) ORDER BY 1 DESC"
        ).fetchall()
        if [r[0] for r in rows] != stamps:
            sys.exit(f"the table's latest rows are not the oracle's: {len(rows)} rows from its 25th timestamp on, {[r[0] for r in rows][:3]} against {stamps[:3]}")
        rows = [[{"us": r[0]}, r[1], r[2], r[3]] for r in rows]
        ordered = True
    else:
        rows = answers[name]
        ordered = name == "top_services"
    truth.append({"id": q["id"], "kind": "rows", "ordered": ordered, "rows": rows, "from": "the workload's oracle"})

os.makedirs(out, exist_ok=True)
json.dump(questions, open(f"{out}/queries.json", "w"), indent=1)
json.dump(truth, open(f"{out}/truth.json", "w"), indent=1)
print(len(truth), "operations with the oracle's answers;", "the latest 25 rows are the oracle's by time")
