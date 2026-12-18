#!/usr/bin/env python3
"""Compare what a table names with what its location holds, from outside siglake.

    verify_upkeep.py <table location>

Upkeep takes old versions of a table out of the store, with the files only
they named. This lists the store and reads the current version's metadata
and file list, and says which objects the current version names that are
not there (there must be none, ever) and which are there that it does not
name (none once every older version has been retired). Prints one JSON line.
"""
import json
import re
import sys

import pyarrow as pa
import pyarrow.fs as pafs

location = sys.argv[1].rstrip("/")
fs, root = pafs.FileSystem.from_uri(location)


def read(path):
    with fs.open_input_file(f"{root}/{path}") as f:
        return f.read()


def stored(directory):
    """Path relative to the table -> size, for every object under a directory."""
    infos = fs.get_file_info(pafs.FileSelector(f"{root}/{directory}", recursive=True, allow_not_found=True))
    return {i.path[len(root) + 1:]: i.size for i in infos if i.type == pafs.FileType.File}


def relative(path):
    return path[len(location) + 1:] if path.startswith(location + "/") else path


version = int(read("metadata/version-hint.text").decode().strip())
doc = json.loads(read(f"metadata/v{version}.metadata.json"))
listed = json.loads(pa.CompressedInputStream(pa.BufferReader(read(f"metadata/v{version}.files.json.zst")), "zstd").read())
current = next((s for s in doc["snapshots"] if s["snapshot-id"] == doc.get("current-snapshot-id")), None)

data, indexes, metadata = {}, {}, set()
for manifest in listed["manifests"]:
    metadata.add(relative(manifest["path"]))
    files = manifest["files"]
    if manifest.get("apart"):
        # The files of a gathered manifest are listed in the object beside it.
        beside = relative(manifest["path"])[: -len(".avro")] + ".files.json.zst"
        metadata.add(beside)
        files = json.loads(pa.CompressedInputStream(pa.BufferReader(read(beside)), "zstd").read())["files"]
    for f in files:
        data[relative(f["path"])] = f["size"]
        if f.get("index"):
            indexes[relative(f["index"][0])] = f["index"][1]
if current:
    metadata.add(relative(current["manifest-list"]))
    if current["summary"].get("siglake.aggregates"):
        metadata.add(relative(current["summary"]["siglake.aggregates"]))
for entry in doc.get("statistics", []):
    metadata.add(relative(entry["statistics-path"]))

in_data, in_index, in_metadata = stored("data"), stored("index"), stored("metadata")
versions = sorted(int(m.group(1)) for m in (re.fullmatch(r"metadata/v(\d+)\.metadata\.json", p) for p in in_metadata) if m)
own = {"metadata/version-hint.text", "metadata/current.files.json.zst"} | {f"metadata/v{n}.{kind}" for n in versions for kind in ("metadata.json", "files.json.zst")}
extra_metadata = set(in_metadata) - metadata - own

out = {
    "table": location,
    "version": version,
    "list_is_this_versions": listed["version"] == version and listed["snapshot_id"] == doc.get("current-snapshot-id"),
    "versions_in_store": len(versions),
    "oldest_version_in_store": versions[0] if versions else None,
    "snapshots_named": len(doc["snapshots"]),
    "data_named": len(data),
    "data_stored": len(in_data),
    "data_missing": len(set(data) - set(in_data)),
    "data_wrong_size": sum(1 for p, size in data.items() if p in in_data and in_data[p] != size),
    "data_not_named": len(set(in_data) - set(data)),
    "index_named": len(indexes),
    "index_stored": len(in_index),
    "index_missing": len(set(indexes) - set(in_index)),
    "index_not_named": len(set(in_index) - set(indexes)),
    "metadata_named": len(metadata),
    "metadata_stored": len(in_metadata),
    "metadata_missing": len(metadata - set(in_metadata)),
    "metadata_not_named": len(extra_metadata),
    "stored_gb": round((sum(in_data.values()) + sum(in_index.values())) / 1e9, 3),
    "named_gb": round((sum(data.values()) + sum(indexes.values())) / 1e9, 3),
    "data_named_bytes": sum(data.values()),
    "index_named_bytes": sum(indexes.values()),
    "not_named_gb": round((sum(s for p, s in in_data.items() if p not in data) + sum(s for p, s in in_index.items() if p not in indexes)) / 1e9, 3),
}
out["nothing_missing"] = out["data_missing"] == out["index_missing"] == out["metadata_missing"] == out["data_wrong_size"] == 0
out["nothing_left_over"] = out["versions_in_store"] == 1 and out["data_not_named"] == out["index_not_named"] == out["metadata_not_named"] == 0
print(json.dumps(out))
