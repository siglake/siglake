#!/usr/bin/env python3
"""What each Hippodrome query should return, from DuckDB over the table's own
data files, with the benchmark's own definitions of its text questions.

    hippo_truth.py <dir of the table's Parquet files> <the benchmark's macros.sql> <queries json> <out json>

The benchmark's DuckDB queries run as published, over a view that gives
siglake's columns the benchmark's names. Nothing of siglake's reader or indexes
is involved: DuckDB reads every row. A query that takes any 100 rows has no
one right answer, so for those the count of rows that qualify is recorded.
"""
import datetime
import json
import re
import sys
import time

import duckdb

data, macros, queries_path, out_path = sys.argv[1:5]
queries = json.load(open(queries_path))
con = duckdb.connect()
con.execute("SET TimeZone='UTC'")
con.execute(open(macros).read())
con.execute(f"""CREATE VIEW otel_logs AS SELECT "timestamp" AS "Timestamp", service_name AS "ServiceName",
    severity_text AS "SeverityText", severity_number AS "SeverityNumber", body AS "Body", scope_name AS "ScopeName"
    FROM read_parquet('{data}/*.parquet')""")


def plain(value):
    if isinstance(value, datetime.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=datetime.timezone.utc)
        return {"us": int(value.timestamp()) * 1_000_000 + value.microsecond}
    return value


try:
    done = {r["id"]: r for r in json.load(open(out_path))}
except (OSError, ValueError):
    done = {}
for q in queries:
    if q["id"] in done:
        continue
    sql = q["source_sql"].rstrip().rstrip(";")
    ordered = re.search(r"\bORDER BY\b", sql, re.I) is not None
    any_rows = q["family"] == "recent" and not ordered
    if any_rows:
        sql = "SELECT count(*) FROM (" + re.sub(r"\s+LIMIT\s+\d+\s*$", "", sql, flags=re.I) + ")"
    started = time.time()
    rows = con.execute(sql).fetchall()
    done[q["id"]] = {
        "id": q["id"],
        "kind": "qualifying_rows" if any_rows else "rows",
        "ordered": ordered,
        "rows": [[plain(v) for v in row] for row in rows],
        "duckdb_seconds": round(time.time() - started, 2),
    }
    print(q["id"], len(rows), done[q["id"]]["duckdb_seconds"], str(rows[0])[:80] if rows else "", flush=True)
    json.dump(list(done.values()), open(out_path, "w"))
print("truth done", flush=True)
