#!/usr/bin/env python3
"""Check a table's file list against engines that share no code with siglake.

    verify_file_list.py <table location>

A commit writes `metadata/v{N}.files.json.zst` after itself: every data file
of version N in one object, which siglake's reader takes instead of the
manifests. This reads the list of the version the hint names and compares it
with what DuckDB and pyiceberg find in that version's manifests, and with the
sizes of the objects in the store. Prints one JSON line.
"""
import json
import sys

import duckdb
import pyarrow as pa
import pyarrow.fs as pafs

location = sys.argv[1].rstrip("/")
fs, root = pafs.FileSystem.from_uri(location)


def read(path):
    with fs.open_input_file(path) as f:
        return f.read()


version = int(read(f"{root}/metadata/version-hint.text").decode().strip())
metadata = f"{location}/metadata/v{version}.metadata.json"
doc = json.loads(read(f"{root}/metadata/v{version}.metadata.json"))
packed = read(f"{root}/metadata/v{version}.files.json.zst")
listed = json.loads(pa.CompressedInputStream(pa.BufferReader(packed), "zstd").read())


def full(path):
    return path if "://" in path else f"{location}/{path}"


files = {}  # path -> (rows, size, manifest)
indexes = {}  # path -> size
apart, apart_agree = 0, True  # gathered manifests, whose files are listed in an object beside each
for manifest in listed["manifests"]:
    of_manifest = manifest["files"]
    if manifest.get("apart"):
        beside = manifest["path"][: -len(".avro")] + ".files.json.zst"
        if beside.startswith(location + "/"):
            beside = beside[len(location) + 1:]
        of_manifest = json.loads(pa.CompressedInputStream(pa.BufferReader(read(f"{root}/{beside}")), "zstd").read())["files"]
        apart += 1
        apart_agree = apart_agree and [len(of_manifest), sum(f["rows"] for f in of_manifest)] == manifest["apart"]
    for f in of_manifest:
        files[full(f["path"])] = (f["rows"], f["size"], full(manifest["path"]))
        if f.get("index"):
            indexes[full(f["index"][0])] = f["index"][1]
out = {
    "table": location,
    "version": version,
    "file_list_bytes": len(packed),
    "file_list_json_bytes": len(json.dumps(listed, separators=(",", ":"))),
    "metadata_bytes": len(json.dumps(doc, separators=(",", ":"))),
    "listed_manifests": len(listed["manifests"]),
    "gathered_manifests": apart,
    "files_apart_as_listed": apart_agree,
    "listed_files": len(files),
    "listed_rows": sum(rows for rows, _, _ in files.values()),
    "listed_index_files": len(indexes),
    "says_version": listed["version"],
    "says_rows": listed["rows"],
    "snapshot_matches": listed["snapshot_id"] == doc.get("current-snapshot-id"),
}
# The same list under the name a first read asks for, where the writer keeps one.
try:
    out["current_is_this_list"] = read(f"{root}/metadata/current.files.json.zst") == packed
except OSError:
    out["current_is_this_list"] = None

con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
if location.startswith("s3://"):
    con.execute("CREATE SECRET (TYPE S3, PROVIDER credential_chain, REGION 'us-west-2')")
live = con.execute(
    f"SELECT file_path, record_count, manifest_path FROM iceberg_metadata('{metadata}') WHERE status <> 'DELETED'"
).fetchall()
duck = {path: (rows, manifest) for path, rows, manifest in live}
out["duckdb"] = {
    "files": len(duck),
    "rows": sum(rows for rows, _ in duck.values()),
    "same_files": set(duck) == set(files),
    "same_rows": all(path in files and files[path][0] == rows for path, (rows, _) in duck.items()),
    "same_manifests": all(path in files and files[path][2] == manifest for path, (_, manifest) in duck.items()),
}

try:
    from pyiceberg.table import StaticTable

    table = StaticTable.from_metadata(metadata if location.startswith("s3://") else f"file://{metadata}")
    planned = {task.file.file_path: (task.file.record_count, task.file.file_size_in_bytes) for task in table.scan().plan_files()}
    out["pyiceberg"] = {
        "files": len(planned),
        "rows": sum(rows for rows, _ in planned.values()),
        "same_files": set(planned) == set(files),
        "same_rows_and_sizes": all(path in files and files[path][:2] == figures for path, figures in planned.items()),
    }
except Exception as err:  # noqa: BLE001
    out["pyiceberg"] = {"error": str(err)[:200]}

# The objects themselves: every data file and every index file is in the
# store, at the size the list gives.
def key(url):
    return pafs.FileSystem.from_uri(url)[1]


wanted = {**{path: size for path, (_, size, _) in files.items()}, **indexes}
urls = sorted(wanted)
infos = fs.get_file_info([key(url) for url in urls])
wrong = [url for url, info in zip(urls, infos) if info.type != pafs.FileType.File or info.size != wanted[url]]
out["store"] = {"objects": len(urls), "missing_or_other_size": len(wrong), "bytes": sum(wanted.values())}
out["ok"] = bool(
    out["snapshot_matches"]
    and out["says_version"] == version
    and out["says_rows"] == out["listed_rows"]
    and out["duckdb"]["same_files"]
    and out["duckdb"]["same_rows"]
    and out["duckdb"]["same_manifests"]
    and out["pyiceberg"].get("same_files", False)
    and out["pyiceberg"].get("same_rows_and_sizes", False)
    and not wrong
)
print(json.dumps(out))
