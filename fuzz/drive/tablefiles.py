"""What the newest version of a table kept by its own directory names, and whether it is there. Shares no code with siglake.

    python3 tablefiles.py /path/of/the/table
"""
import glob
import json
import os
import re
import sys
import zlib


class Avro:
    """A file of Avro's: its records, as dicts."""

    def __init__(self, data):
        self.data, self.at = data, 4
        if data[:4] != b"Obj\x01":
            raise ValueError("no file of Avro's")
        meta = self.read({"type": "map", "values": "bytes"})
        self.schema, self.names = json.loads(meta["avro.schema"]), {}
        codec, mark = meta.get("avro.codec", b"null"), self.take(16)
        self.records = []
        while self.at < len(self.data):
            count, size = self.long(), self.long()
            block = self.take(size)
            if self.take(16) != mark:
                raise ValueError("a block that does not end where it says")
            if codec == b"deflate":
                block = zlib.decompress(block, -15)
            else:
                if codec != b"null":
                    raise ValueError(f"packed by {codec}")
            whole, self.data, back, self.at = self.data, block, self.at, 0
            self.records += [self.read(self.schema) for _ in range(count)]
            if self.at != len(block):
                raise ValueError("bytes left over in a block")
            self.data, self.at = whole, back

    def take(self, n):
        out = self.data[self.at:self.at + n]
        if len(out) != n:
            raise ValueError("the file is cut short")
        self.at += n
        return out

    def long(self):
        n = shift = 0
        while True:
            b = self.data[self.at]
            self.at += 1
            n |= (b & 0x7F) << shift
            shift += 7
            if b < 0x80:
                return n >> 1 ^ -(n & 1)

    def read(self, kind):
        if isinstance(kind, list):
            return self.read(kind[self.long()])
        name = kind if isinstance(kind, str) else kind["type"]
        if isinstance(name, (dict, list)):
            return self.read(name)
        if name in ("record", "fixed"):
            self.names[kind["name"]] = kind
        if name in getattr(self, "names", {}):
            return self.read(self.names[name])
        if name == "record":
            return {f["name"]: self.read(f["type"]) for f in kind["fields"]}
        if name in ("int", "long"):
            return self.long()
        if name in ("bytes", "string"):
            out = self.take(self.long())
            return out.decode() if name == "string" else out
        if name == "boolean":
            return self.take(1) == b"\x01"
        if name == "null":
            return None
        if name in ("float", "double"):
            return self.take(4 if name == "float" else 8)
        if name == "fixed":
            return self.take(kind["size"])
        out = {} if name == "map" else []
        while count := self.long():
            if count < 0:
                self.long()
                count = -count
            for _ in range(count):
                if name == "map":
                    key = self.read("string")
                    out[key] = self.read(kind["values"])
                else:
                    out.append(self.read(kind["items"]))
        return out


def added(path):
    """What the version at `path` did, by its newest snapshot: 'ingest', 'merge', 'fold', or 'other' where it has none of its own."""
    with open(re.sub(r"^file://", "", path)) as f:
        said = json.load(f)
    now = next((s for s in said.get("snapshots", []) if s["snapshot-id"] == said.get("current-snapshot-id")), None)
    if now is None or now["timestamp-ms"] != said.get("last-updated-ms"):
        return "other"
    if now["summary"].get("operation") == "append":
        return "ingest"
    with open(re.sub(r"^file://", "", now["manifest-list"]), "rb") as f:
        lists = Avro(f.read()).records
    for one in lists:
        if one.get("added_snapshot_id") != now["snapshot-id"]:
            continue
        with open(re.sub(r"^file://", "", one["manifest_path"]), "rb") as f:
            if any(e["status"] == 1 and "/late-f-" in e["data_file"]["file_path"] for e in Avro(f.read()).records):
                return "fold"
    return "merge"


def together(tables):
    """The files of several tables, as one."""
    each = [looked_at(t) for t in tables]
    out = {k: sum(e.get(k) or 0 for e in each) for k in ("files", "late files", "folded", "rows")}
    return dict(out, amiss=[f"{os.path.basename(t)}: {x}" for t, e in zip(tables, each) for x in e["amiss"]])


def looked_at(table, newest=None):
    """{the version, its files, their rows, and what is amiss with them}. `newest`: the metadata file a catalog names."""
    versions = [(int(re.search(r"/v(\d+)\.metadata", p).group(1)), p) for p in glob.glob(f"{table}/metadata/v*.metadata.json")]
    if not versions and not newest:
        return {"amiss": ["no version of the table"]}
    number, path = (os.path.basename(newest), re.sub(r"^file://", "", newest)) if newest else max(versions)
    with open(path) as f:
        said = json.load(f)
    amiss, paths, rows = [], {}, 0
    local = lambda url: re.sub(r"^file://", "", url)
    now = next((s for s in said.get("snapshots", []) if s["snapshot-id"] == said.get("current-snapshot-id")), None)
    if now is None:
        return {"version": number, "files": 0, "rows": 0, "amiss": []}
    try:
        with open(local(now["manifest-list"]), "rb") as f:
            lists = Avro(f.read()).records
    except (OSError, ValueError) as e:
        return {"version": number, "amiss": [f"the list of manifests: {e}"]}
    for one in lists:
        try:
            with open(local(one["manifest_path"]), "rb") as f:
                entries = Avro(f.read()).records
        except (OSError, ValueError) as e:
            amiss.append(f"a manifest: {e}")
            continue
        for e in entries:
            if e["status"] == 2:
                continue
            file = e["data_file"]
            paths[file["file_path"]] = paths.get(file["file_path"], 0) + 1
            rows += file["record_count"]
            where = local(file["file_path"])
            try:
                size = os.stat(where).st_size
                if size != file["file_size_in_bytes"]:
                    amiss.append(f"{os.path.basename(where)} has {size} bytes for {file['file_size_in_bytes']}")
            except OSError:
                amiss.append(f"{os.path.basename(where)} is not there")
            index = f"{table}/index/" + os.path.basename(where).removesuffix(".parquet") + ".puffin"
            if os.path.isdir(f"{table}/index") and not os.path.exists(index):
                amiss.append(f"the index of {os.path.basename(where)} is not there")
    amiss += [f"{os.path.basename(p)} is named {n} times" for p, n in paths.items() if n > 1]
    total = int(now.get("summary", {}).get("total-records", rows))
    if total != rows:
        amiss.append(f"the version says {total} rows and its manifests {rows}")
    there = {os.path.basename(p) for p in glob.glob(f"{table}/data/*.parquet")}
    return {"version": number, "files": len(paths), "rows": rows, "not named": len(there - {os.path.basename(p) for p in paths}), "late files": sum("late-" in p for p in paths), "folded": sum("late-f-" in p for p in paths), "amiss": amiss}


def named(table):
    """The files of rows, and the indexes there are of them, that the newest version of a table names."""
    with open(max(glob.glob(f"{table}/metadata/v*.metadata.json"), key=lambda p: int(re.search(r"/v(\d+)\.metadata", p).group(1)))) as f:
        said = json.load(f)
    out, local = [], lambda url: re.sub(r"^file://", "", url)

    def read(path):
        with open(local(path), "rb") as f:
            return Avro(f.read()).records
    for one in read(next(s["manifest-list"] for s in said["snapshots"] if s["snapshot-id"] == said["current-snapshot-id"])):
        out += [local(e["data_file"]["file_path"]) for e in read(one["manifest_path"]) if e["status"] != 2]
    return [x for path in out for x in (path, f"{table}/index/" + os.path.basename(path)[:-len(".parquet")] + ".puffin") if os.path.exists(x)]


if __name__ == "__main__":
    out = looked_at(re.sub(r"^file://", "", sys.argv[1]).rstrip("/"))
    print(json.dumps(out))
    sys.exit(1 if out["amiss"] else 0)
