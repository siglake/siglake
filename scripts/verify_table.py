#!/usr/bin/env python3
"""Read a siglake Iceberg table back with engines that share no code with it.

    verify_table.py <table location> [expected rows] [metadata location]

The location is a local directory or an s3:// URL. Prints one JSON line. The
metadata location is given for a table kept in a catalog, where no file in
the table's directory says which version is the newest
(`siglake catalog where <name>` says where it is).
"""
import json
import sys
import time

import duckdb

location = sys.argv[1].rstrip("/")
expected = int(sys.argv[2]) if len(sys.argv) > 2 else None
out = {"location": location, "expected_rows": expected}

con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
if location.startswith("s3://"):
    con.execute("CREATE SECRET (TYPE S3, PROVIDER credential_chain, REGION 'us-west-2')")
if len(sys.argv) > 3:
    metadata = sys.argv[3]
    version = int(metadata.rsplit("/", 1)[1].split("-", 1)[0].lstrip("v").split(".", 1)[0])
else:
    if location.startswith("s3://"):
        hint = con.execute(f"SELECT content FROM read_text('{location}/metadata/version-hint.text')").fetchone()[0]
    else:
        hint = open(f"{location}/metadata/version-hint.text").read()
    version = int(hint.strip())
    metadata = f"{location}/metadata/v{version}.metadata.json"
out["metadata_version"] = version

out["shape"] = "otel"

t = time.time()
rows, ts_min, ts_max, services = con.execute(
    f"SELECT count(*), min(timestamp), max(timestamp), count(DISTINCT service_name) FROM iceberg_scan('{metadata}')"
).fetchone()
out["duckdb"] = {
    "rows": rows,
    "min_timestamp": str(ts_min),
    "max_timestamp": str(ts_max),
    "services": services,
    "seconds": round(time.time() - t, 2),
}
# Files the snapshot holds: an entry of status DELETED is one a merge replaced.
files = con.execute(f"SELECT count(*) FROM iceberg_metadata('{metadata}') WHERE status <> 'DELETED'").fetchone()[0]
out["duckdb"]["data_files"] = files
sample = con.execute(
    f"SELECT severity_text, service_name, body, resource_attributes, log_attributes FROM iceberg_scan('{metadata}') LIMIT 1"
).fetchone()
out["sample"] = {"severity_text": sample[0], "service_name": sample[1], "body": sample[2][:80],
                 "resource_attribute_count": len(sample[3]), "log_attribute_count": len(sample[4])}

try:
    from pyiceberg.table import StaticTable

    t = time.time()
    table = StaticTable.from_metadata(metadata if location.startswith("s3://") else f"file://{metadata}")
    snapshot = table.current_snapshot()
    out["pyiceberg"] = {
        "snapshot_id": snapshot.snapshot_id,
        "total_records": int(snapshot.summary["total-records"]),
        "planned_files": sum(1 for _ in table.scan().plan_files()),
        "planned_rows": sum(task.file.record_count for task in table.scan().plan_files()),
        "seconds": round(time.time() - t, 2),
    }
except Exception as err:  # noqa: BLE001 - report whatever the reader said
    out["pyiceberg"] = {"error": f"{type(err).__name__}: {err}"[:400]}

# A reader that cannot open the table is a failed check, not a skipped one.
out["ok"] = (
    "error" not in out["pyiceberg"]
    and (expected is None or (rows == expected and out["pyiceberg"]["planned_rows"] == expected))
)
print(json.dumps(out))
