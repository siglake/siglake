#!/usr/bin/env python3
"""A long load, by stretches of its time, from the server's once-a-second samples.

    load_minutes.py <label> <stats jsonl of scripts/e2e.sh> [minutes a stretch, default 5]

Prints one JSON line a stretch: rows and input bytes committed a second, what a
commit and a merge commit took and how large the table's metadata and file
list were by then, the server's memory at its largest, and what upkeep did.
"""
import json
import sys

label, path = sys.argv[1], sys.argv[2]
every = float(sys.argv[3]) if len(sys.argv) > 3 else 5.0
rows = [json.loads(line) for line in open(path) if line.startswith("{")]
start = rows[0]["unix_ms"]
stretches = {}
for r in rows:
    stretches.setdefault(int((r["unix_ms"] - start) / 60000 / every), []).append(r)
before = rows[0]
for n in sorted(stretches):
    part = stretches[n]
    last = part[-1]
    seconds = (last["unix_ms"] - before["unix_ms"]) / 1000
    if seconds <= 0:
        continue
    d = lambda key: last.get(key, 0) - before.get(key, 0)
    commits, merge_commits = d("commits"), d("merge_commits")
    per_row = last["bytes_decoded"] / max(last["rows_decoded"], 1)
    print(json.dumps({
        "label": label,
        "from_minute": round(n * every, 1),
        "to_minute": round((last["unix_ms"] - start) / 60000, 1),
        "seconds": round(seconds, 1),
        "rows_committed": last["rows_committed"],
        "committed_rows_per_s": round(d("rows_committed") / seconds),
        "committed_mib_per_s": round(d("rows_committed") * per_row / seconds / 2**20, 1),
        "received_rows_per_s": round(d("records_in") / seconds),
        "rejected": d("rejected"),
        "commits": commits,
        "commit_ms": round(d("commit_ns") / commits / 1e6) if commits else None,
        "commit_conflicts": d("commit_conflicts"),
        "commit_pace_max_ms": max(r.get("commit_pace_max_ms", 0) for r in part),
        "metadata_kb_a_commit": round(d("metadata_bytes") / commits / 1e3, 1) if commits else None,
        "file_list_kb_a_commit": round(d("file_list_bytes") / (commits + merge_commits) / 1e3, 1) if commits + merge_commits else None,
        "merges": d("merges"),
        "merge_commit_ms": round(d("merge_commit_ns") / merge_commits / 1e6) if merge_commits else None,
        "merge_failures": d("merge_failures"),
        "rss_gb_max": round(max(r["rss_bytes"] for r in part) / 2**30, 1),
        "rss_gb_min": round(min(r["rss_bytes"] for r in part) / 2**30, 1),
        "queue_depth_max": max(r["queue_depth"] for r in part),
        "cpu_cores": round((d("cpu_user_s") + d("cpu_sys_s")) / seconds, 1),
        "upkeep_runs": d("upkeep_runs"),
        "upkeep_versions": d("upkeep_versions"),
        "upkeep_objects": d("upkeep_objects"),
        "upkeep_gb": round(d("upkeep_bytes") / 1e9, 1),
        "upkeep_failures": d("upkeep_failures"),
        "upload_retries": d("upload_retries"),
        "wal_gb_written": round(d("wal_bytes") / 1e9, 1),
    }))
    before = last
