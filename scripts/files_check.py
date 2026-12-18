#!/usr/bin/env python3
"""Every file a table names is there once, under a name of its own, with the rows the table says.

    files_check.py <table location> [<table location> ...]

For each table its file list is read (scripts/table_files.py), and the end
of every file it names is read from the store by DuckDB, which shares no
code with siglake. Prints one JSON line for all the tables together:

    files                             the files the lists name
    paths                             the different paths among them
    files_under_a_name_already_used   files less paths: what is to be none
    rows_by_the_lists                 the rows the lists say the files hold
    rows_by_the_files                 the rows the files' own footers say
    files_of_other_rows               files whose footer says another count
    files_not_read                    files the store did not give
    same                              all of that as it is to be

A table that names one path twice has had one file written over another:
the rows of the first are gone, whatever the list says of them.
"""
import collections
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import duckdb

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from table_files import whole  # noqa: E402

locations = [a.rstrip("/") for a in sys.argv[1:]]
if not locations:
    sys.exit(__doc__)
began = time.time()


def listed(location):
    """The files of one table: (path, rows), each path whole."""
    out = []
    for manifest in whole(location)["manifests"]:
        for f in manifest["files"]:
            path = f["path"]
            out.append((path if "://" in path else f"{location}/{path}", f["rows"]))
    return out


with ThreadPoolExecutor(max_workers=16) as pool:
    tables = list(pool.map(listed, locations))
files = [f for table in tables for f in table]
said = collections.defaultdict(list)
for path, rows in files:
    said[path].append(rows)

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
if any(p.startswith("s3://") for p in said):
    con.execute("CREATE SECRET (TYPE S3, PROVIDER credential_chain, REGION 'us-west-2')")


def footers(paths):
    """Rows by the footer of each path, None for one that was not read."""
    try:
        got = con.cursor().execute("SELECT file_name, num_rows FROM parquet_file_metadata(?)", [paths]).fetchall()
        return dict(got)
    except duckdb.Error:
        if len(paths) == 1:
            return {paths[0]: None}
        half = len(paths) // 2
        return {**footers(paths[:half]), **footers(paths[half:])}


paths = sorted(said)
parts = [paths[n:n + 200] for n in range(0, len(paths), 200)]
found = {}
with ThreadPoolExecutor(max_workers=8) as pool:
    for part in pool.map(footers, parts):
        found.update(part)

other = [p for p in paths if found.get(p) is not None and any(rows != found[p] for rows in said[p])]
unread = [p for p in paths if found.get(p) is None]
out = {
    "tables": len(locations),
    "files": len(files),
    "paths": len(paths),
    "files_under_a_name_already_used": len(files) - len(paths),
    "rows_by_the_lists": sum(rows for _, rows in files),
    "rows_by_the_files": sum(found[p] * len(said[p]) for p in paths if found.get(p) is not None),
    "files_of_other_rows": len(other),
    "files_not_read": len(unread),
    "examples": [{"path": p, "the_list_says": said[p], "the_file_says": found.get(p)} for p in (other + unread)[:3]],
    "seconds": round(time.time() - began, 1),
}
out["same"] = out["files"] == out["paths"] and not other and not unread and out["rows_by_the_lists"] == out["rows_by_the_files"]
print(json.dumps(out))
