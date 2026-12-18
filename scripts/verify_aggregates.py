#!/usr/bin/env python3
"""Check a table's aggregates and index registrations against the table.

    verify_aggregates.py <table location>

The aggregates object named by the current snapshot is compared with counts
DuckDB computes from the table's rows. The index files recorded in the
manifests are compared with the objects in the store. Shares no code with the
writer. Prints one JSON line and exits non-zero if anything differs.
"""
import json
import sys
import time

import duckdb
import pyarrow.fs as pafs

location = sys.argv[1].rstrip("/")
out = {"location": location, "checks": {}}
checks = out["checks"]

con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs; INSTALL avro; LOAD avro;")
if location.startswith("s3://"):
    con.execute("CREATE SECRET (TYPE S3, PROVIDER credential_chain, REGION 'us-west-2')")
fs, root = pafs.FileSystem.from_uri(location)


def read(path):
    with fs.open_input_file(path) as f:
        return f.read()


def relative(url):
    assert url.startswith(location + "/"), url
    return f"{root}/{url[len(location) + 1:]}"


version = int(read(f"{root}/metadata/version-hint.text").decode().strip())
metadata = json.loads(read(f"{root}/metadata/v{version}.metadata.json"))
snapshot = next(s for s in metadata["snapshots"] if s["snapshot-id"] == metadata["current-snapshot-id"])
scan = f"iceberg_scan('{location}/metadata/v{version}.metadata.json')"
out["metadata_version"] = version
out["snapshot_id"] = snapshot["snapshot-id"]

# --- aggregates ---------------------------------------------------------------
url = snapshot["summary"].get("siglake.aggregates")
out["aggregates"] = url.rsplit("/", 1)[-1] if url else None
if url:
    started = time.time()
    raw = read(relative(url))
    agg = json.loads(raw)
    out["aggregate_bytes"] = len(raw)
    checks["covers_the_snapshot"] = (
        agg["coverage"]["snapshot_id"] == snapshot["snapshot-id"]
        and agg["coverage"]["sequence_number"] == snapshot["sequence-number"]
    )
    rows = con.execute(f"SELECT count(*) FROM {scan}").fetchone()[0]
    checks["rows"] = agg["rows"] == rows == int(snapshot["summary"]["total-records"])
    checks["files"] = agg["files"] == int(snapshot["summary"]["total-data-files"])
    out["rows"] = rows

    width = agg["time_buckets"]["width_ns"]
    counted = dict(con.execute(f"SELECT (timestamp_ns // {width}) * {width}, count(*) FROM {scan} GROUP BY 1").fetchall())
    checks["time_buckets"] = {int(k): v for k, v in agg["time_buckets"]["buckets"].items()} == counted
    out["time_buckets"] = len(counted)
    out["time_bucket_hours"] = width // 3_600_000_000_000

    schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
    if any(f["name"] == "raw" for f in schema["fields"]):
        # siglake 0.5's events table.
        columns = {"host": "host", "source": "source", "sourcetype": "sourcetype", "index": '"index"'}
    else:
        columns = {
            "service_name": "service_name",
            "severity_text": "severity_text",
            "host.name": "resource_attributes['host.name']",
        }
    dropped = set(agg["dropped_group_columns"])
    ok, detail = True, {}
    for name, expr in columns.items():
        counted = dict(con.execute(f"SELECT {expr}, count(*) FROM {scan} GROUP BY 1").fetchall())
        nulls = counted.pop(None, 0)
        if name in dropped:
            ok &= name not in agg["group_counts"]
            detail[name] = f"{len(counted)} values, dropped"
        else:
            stored = agg["group_counts"].get(name)
            ok &= stored is not None and stored["values"] == counted and stored["nulls"] == nulls
            detail[name] = f"{len(counted)} values"
    ok &= set(agg["group_counts"]) | dropped == set(columns)
    checks["group_counts"] = ok
    out["group_counts"] = detail

    width = agg["time_group_counts"]["width_ns"]
    dropped = set(agg["dropped_time_group_columns"])
    ok, detail = True, {}
    for name, expr in columns.items():
        if name in dropped:
            ok &= name not in agg["time_group_counts"]["columns"]
            detail[name] = "dropped"
            continue
        counted = {}
        for bucket, value, n in con.execute(
            f"SELECT (timestamp_ns // {width}) * {width}, {expr}, count(*) FROM {scan} GROUP BY 1, 2"
        ).fetchall():
            entry = counted.setdefault(bucket, {"values": {}, "nulls": 0})
            if value is None:
                entry["nulls"] = n
            else:
                entry["values"][value] = n
        stored = {int(k): v for k, v in agg["time_group_counts"]["columns"].get(name, {}).items()}
        ok &= stored == counted
        detail[name] = f"{sum(len(v['values']) for v in counted.values())} entries in {len(counted)} buckets"
    checks["time_group_counts"] = ok
    out["time_group_counts"] = detail
    out["aggregate_seconds"] = round(time.time() - started, 1)

# --- index files ----------------------------------------------------------------
started = time.time()
manifests = con.execute(f"SELECT manifest_path FROM read_avro('{snapshot['manifest-list']}')").fetchall()
# What the snapshot holds, and what a merge took out of it: a manifest entry of
# status 2 is a file the snapshot removed, which stays in the store for the
# earlier snapshots that name it.
registered, replaced, live = {}, set(), set()
data_files = replaced_files = 0
for (manifest,) in manifests:
    names = [d[0] for d in con.execute(f"DESCRIBE SELECT data_file.* FROM read_avro('{manifest}')").fetchall()]
    if "siglake_index_file" not in names:
        for status, path in con.execute(f"SELECT status, data_file.file_path FROM read_avro('{manifest}')").fetchall():
            if status == 2:
                replaced_files += 1
            else:
                data_files += 1
                live.add(path)
        continue
    for status, path, index, size in con.execute(
        f"SELECT status, data_file.file_path, data_file.siglake_index_file, data_file.siglake_index_file_size FROM read_avro('{manifest}')"
    ).fetchall():
        if status == 2:
            replaced_files += 1
            if index is not None:
                replaced.add(index)
            continue
        data_files += 1
        live.add(path)
        if index is not None:
            registered[index] = (path, size)
# A file merged more than once was taken out by a snapshot before this one,
# in a manifest this one no longer lists: the earlier snapshots the metadata
# still holds say which those were.
current = {manifest for (manifest,) in manifests}
earlier = set()
for other in metadata["snapshots"]:
    if other["snapshot-id"] == snapshot["snapshot-id"]:
        continue
    try:
        earlier.update(m for (m,) in con.execute(f"SELECT manifest_path FROM read_avro('{other['manifest-list']}')").fetchall())
    except Exception:
        continue
for manifest in sorted(earlier - current):
    try:
        names = [d[0] for d in con.execute(f"DESCRIBE SELECT data_file.* FROM read_avro('{manifest}')").fetchall()]
        if "siglake_index_file" in names:
            replaced.update(i for (i,) in con.execute(f"SELECT data_file.siglake_index_file FROM read_avro('{manifest}')").fetchall() if i is not None)
    except Exception:
        continue
replaced -= set(registered)
out["manifests_of_earlier_snapshots"] = len(earlier - current)
selector = pafs.FileSelector(f"{root}/index", allow_not_found=True)
stored = {f"{location}/index/{i.base_name}": i.size for i in fs.get_file_info(selector) if i.is_file}
out["manifests"] = len(manifests)
out["data_files"] = data_files
out["data_files_replaced"] = replaced_files
out["index_files_registered"] = len(registered)
out["index_files_stored"] = len(stored)
checks["data_files"] = data_files == int(snapshot["summary"]["total-data-files"])
# Every index file the snapshot records is stored with that size, on the data
# file of the same name; every other stored index file is one a merge
# replaced. A table's metadata holds its newest hundred snapshots and no
# more: what an older one replaced is named by nothing still held, and stays
# in the store, its data file beside it, until upkeep takes both. Such an
# index file is told by the data file of its name, stored and in no snapshot.
def stem(path):
    return path.rsplit("/", 1)[-1].rsplit(".", 1)[0]


data_selector = pafs.FileSelector(f"{root}/data", allow_not_found=True, recursive=True)
data_stored = {stem(i.path) for i in fs.get_file_info(data_selector) if i.is_file}
live_stems = {stem(path) for path in live}
beside = set(stored) - set(registered)
past = {index for index in beside - replaced if stem(index) in data_stored and stem(index) not in live_stems}
out["index_files_replaced_in_snapshots_held"] = len(beside & replaced)
out["index_files_of_data_files_no_snapshot_holds"] = len(past)
checks["index_files"] = (
    all(stored.get(index) == size for index, (_, size) in registered.items())
    and beside <= replaced | past
    and all(
        data.rsplit("/", 1)[-1].removesuffix(".parquet") == index.rsplit("/", 1)[-1].removesuffix(".puffin")
        for index, (data, _) in registered.items()
    )
)
out["index_seconds"] = round(time.time() - started, 1)

out["ok"] = all(checks.values())
print(json.dumps(out))
sys.exit(0 if out["ok"] else 1)
