#!/usr/bin/env python3
"""A table's file list as one JSON document, with every file in it.

    table_files.py <table location> [<version>]

A commit writes the list of its version's files to
`metadata/v{N}.files.json.zst`, and the newest once more to
`metadata/current.files.json.zst`, which is the one read here unless a
version is given. A list holds the files of each manifest, but for a
gathered manifest: of that it says only how many files it lists and their
rows (`"apart": [files, rows]`), and the files are in the object beside the
manifest, `<manifest without .avro>.files.json.zst`. This reads those too
and puts each manifest's files where a list that held them itself has them,
so what is printed has every file under `manifests[].files`.

A table with more files outside its gathered manifests than a list is
written for has no list. In S3 and in a directory the name of the newest is
then not there; in Google Cloud Storage it is there and holds no bytes,
which is its way of saying so. That is no list of no files, and no failure
to read: it is said (`NoList`).

The location is an s3:// or gs:// URL or a local directory. As a module,
`whole(location, version=None)` returns the document.
"""
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor


def fetch(path):
    if path.startswith(("s3://", "gs://")):
        # Each store's own tool reads it. A store refuses a request now and
        # then: asked again twice before the object is said not to have
        # been read. An object of no bytes is read when the tool says it
        # has read it: nothing is what it holds.
        tool = ["aws", "s3", "cp", "--only-show-errors", path, "-"] if path.startswith("s3://") else ["gcloud", "storage", "cat", path]
        for pause in (1, 4, None):
            got = subprocess.run(tool, capture_output=True)
            if got.returncode == 0:
                return got.stdout
            if pause is None:
                raise OSError(f"{path} was not read: {got.stderr.decode()[:300]}")
            time.sleep(pause)
    with open(path, "rb") as f:
        return f.read()


class NoList(ValueError):
    """The version asked for has no file list: its name says so."""


def unpacked(data):
    return json.loads(subprocess.run(["zstd", "-dc"], input=data, capture_output=True, check=True).stdout)


def whole(location, version=None):
    location = location.rstrip("/")
    name = "current" if version is None else f"v{version}"
    data = fetch(f"{location}/metadata/{name}.files.json.zst")
    if not data:
        raise NoList(f"{location}: {name}.files.json.zst holds no bytes, which says that the version has no file list")
    doc = unpacked(data)
    apart = [m for m in doc["manifests"] if m.get("apart")]

    def beside(manifest):
        path = manifest["path"][: -len(".avro")] + ".files.json.zst"
        return unpacked(fetch(path if "://" in path else f"{location}/{path}"))["files"]

    with ThreadPoolExecutor(max_workers=16) as pool:
        for manifest, files in zip(apart, pool.map(beside, apart)):
            count, rows = manifest["apart"]
            if len(files) != count or sum(f["rows"] for f in files) != rows:
                raise ValueError(f"{manifest['path']}: the list beside it has {len(files)} files, the table's list says {count}")
            manifest["files"] = files
    return doc


if __name__ == "__main__":
    json.dump(whole(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else None), sys.stdout)
    print()
