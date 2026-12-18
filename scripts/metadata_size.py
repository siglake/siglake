#!/usr/bin/env python3
"""The size of a table's newest metadata file, and what its statistics list holds.

  metadata_size.py <table location> <label>
"""
import json
import sys

import pyarrow.fs as pafs

location, label = sys.argv[1].rstrip("/"), sys.argv[2]
fs, root = pafs.FileSystem.from_uri(location)
with fs.open_input_file(f"{root}/metadata/version-hint.text") as f:
    version = int(f.read().decode().strip())
path = f"{root}/metadata/v{version}.metadata.json"
with fs.open_input_file(path) as f:
    body = f.read()
doc = json.loads(body)
statistics = doc.get("statistics", [])
blobs = [b for entry in statistics for b in entry["blob-metadata"]]
print(json.dumps({
    "label": label,
    "table": location,
    "metadata_version": version,
    "metadata_bytes": len(body),
    "snapshots": len(doc.get("snapshots", [])),
    "statistics_files": len(statistics),
    "statistics_blobs": len(blobs),
    "statistics_list_bytes": len(json.dumps(statistics)) if statistics else 0,
    "bytes_per_blob_entry": round(sum(len(json.dumps(b)) for b in blobs) / len(blobs)) if blobs else None,
}))
