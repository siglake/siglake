#!/usr/bin/env python3
"""Count a siglake Iceberg table's rows with DuckDB, which shares no code with it.

    count_rows.py <table location> [metadata location]

Prints one JSON line: the rows, the table's version and its data files. A
table with no rows yet counts as none. The metadata location is given for a
table kept in a catalog, where no file in the table's directory says which
version is the newest (`siglake catalog where <name>` says where it is).
"""
import json
import sys
import time

import duckdb

location = sys.argv[1].rstrip("/")
con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
con.execute("CREATE SECRET (TYPE S3, PROVIDER credential_chain, REGION 'us-west-2')")
if len(sys.argv) > 2:
    metadata = sys.argv[2]
    version = int(metadata.rsplit("/", 1)[1].split("-", 1)[0].lstrip("v").split(".", 1)[0])
else:
    version = int(con.execute(f"SELECT content FROM read_text('{location}/metadata/version-hint.text')").fetchone()[0].strip())
    metadata = f"{location}/metadata/v{version}.metadata.json"
t = time.time()
rows = con.execute(f"SELECT count(*) FROM iceberg_scan('{metadata}')").fetchone()[0]
files = con.execute(f"SELECT count(*) FROM iceberg_metadata('{metadata}') WHERE status != 'DELETED' AND manifest_content = 'DATA'").fetchone()[0]
print(json.dumps({"location": location, "metadata_version": version, "rows": rows, "data_files": files, "seconds": round(time.time() - t, 2)}))
