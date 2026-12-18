#!/usr/bin/env python3
"""What scripts/gather_check.sh found, as one JSON line.

    gather_sum.py <label> <table> <keeper> <target rows> <old target rows>
                  <acknowledged> <retention secs> <rows to be left>
                  <reader a> <reader b> <reader c>

Read from /data/results/gather.<label>.*: what the keeper said at the end of
each of its two runs, the reader's count of rows a second through the load,
and what the outside readers found of the table when the load was in (a),
after the retention (b) and after everything but the newest version was
retired (c).
"""
import json
import sys

label, table, keeper = sys.argv[1:4]
target, old, acked = (int(v) for v in sys.argv[4:7])
retention, left, reader_a, reader_b, reader_c = sys.argv[7:12]
R = f"/data/results/gather.{label}"


def one(name):
    try:
        with open(f"{R}.{name}") as f:
            return json.loads(f.read().strip().splitlines()[-1])
    except (OSError, ValueError, IndexError):
        return {}


def lines(name):
    try:
        with open(f"{R}.{name}") as f:
            return [json.loads(line) for line in f if line.startswith("{")]
    except (OSError, ValueError):
        return []


def table_at(which, want):
    """What the three readers found, and whether it is what was wanted."""
    listed, outside, files = one(f"{which}.list.json"), one(f"{which}.table.json"), one(f"{which}.files.json")
    manifests = files.get("manifests", [])
    gathered = [m for m in manifests if m.get("apart")]
    out = {
        "version": listed.get("version"),
        "manifests": len(manifests),
        "gathered_manifests": len(gathered),
        "files": sum(len(m["files"]) for m in manifests),
        "files_in_gathered_manifests": sum(len(m["files"]) for m in gathered),
        "file_list_bytes": listed.get("file_list_bytes"),
        "rows_by_the_tables_list": files.get("rows"),
        "rows_by_duckdb": outside.get("duckdb", {}).get("rows"),
        "rows_by_pyiceberg": outside.get("pyiceberg", {}).get("planned_rows"),
        "files_by_duckdb": listed.get("duckdb", {}).get("files"),
        "files_by_pyiceberg": listed.get("pyiceberg", {}).get("files"),
        "list_as_the_manifests": listed.get("ok"),
        "files_apart_as_listed": listed.get("files_apart_as_listed"),
    }
    out["same"] = (
        want is not None
        and out["rows_by_the_tables_list"] == out["rows_by_duckdb"] == out["rows_by_pyiceberg"] == want
        and out["list_as_the_manifests"] is True
        and out["files_apart_as_listed"] is True
    )
    return out, files


sent = one("sent.jsonl")
ends = lines("ends.jsonl")
first, second = (ends + [{}, {}])[:2]
want_left = int(left) if left.isdigit() else None
a, a_files = table_at("a", acked)
b, b_files = table_at("b", want_left)

# The reader's count through the load, while commits were gathered behind it.
watch = [w["rows"] for w in lines("watch.stats.jsonl")]
counts = [int(w) for w in watch if w.isdigit()]
never_fell = bool(counts) and all(x <= y for x, y in zip(counts, counts[1:]))

# The files the retention let go, by where the table listed them before.
after = {f["path"] for m in b_files.get("manifests", []) for f in m["files"]}
gone_gathered = sum(1 for m in a_files.get("manifests", []) if m.get("apart") for f in m["files"] if f["path"] not in after)
gone_own = sum(1 for m in a_files.get("manifests", []) if not m.get("apart") for f in m["files"] if f["path"] not in after)

upkeep, stored, aggregates, c_list = one("upkeep.json"), one("b.upkeep.json"), one("b.aggregates.json"), one("c.list.json")
gather = lambda end: {k: end.get(f"gather_{k}") for k in ("commits", "manifests", "files")}  # noqa: E731
out = {
    "label": label,
    "table": table,
    "keeper": keeper,
    "target_rows": target,
    "old_target_rows": old if keeper == "compactor" else 0,
    "acknowledged": acked,
    "send_seconds": sent.get("send_seconds"),
    "rows_per_s": sent.get("rows_per_s"),
    "otlp_mb_per_s": sent.get("otlp_mb_per_s"),
    "errors": sent.get("errors"),
    "gathered_in_the_load": gather(first),
    "old_merges": first.get("old_merges"),
    "reader_counts_asked": len(watch),
    "reader_counts_unanswered": len(watch) - len(counts),
    "reader_count_never_fell": never_fell,
    "loaded": a,
    "seconds_until_the_reader_had_every_row": reader_a,
    "retention_seconds": float(retention),
    "let_go": {k: second.get(f"retention_{k}") for k in ("rows", "files")},
    "gathered_in_the_second_run": gather(second),
    "files_let_go_out_of_gathered_manifests": gone_gathered,
    "files_gone_from_commits_of_their_own": gone_own,
    "merges_in_the_second_run": [second.get("merges"), second.get("old_merges")],
    "rows_to_be_left": want_left,
    "left": b,
    "seconds_until_the_reader_had_what_was_left": reader_b,
    "retired_by_hand": {k: upkeep.get(k) for k in ("versions_retired", "data_files", "index_files", "metadata_files", "orphans", "unknown", "failed_deletes")},
    "store_nothing_missing": stored.get("nothing_missing"),
    "store_nothing_left_over": stored.get("nothing_left_over"),
    "store_data_named_and_stored": [stored.get("data_named"), stored.get("data_stored")],
    "store_metadata_named_and_stored": [stored.get("metadata_named"), stored.get("metadata_stored")],
    "aggregates_as_the_manifests": aggregates.get("ok"),
    "list_as_the_manifests_afterwards": c_list.get("ok"),
    "reader_count_afterwards": reader_c,
}
out["same"] = bool(
    a["same"]
    and b["same"]
    and never_fell
    and "never" not in (reader_a, reader_b)
    and (first.get("gather_manifests") or 0) >= 100
    and a["gathered_manifests"] >= 1
    and want_left is not None
    and 0 < want_left < acked
    and gone_gathered > 0
    and b["gathered_manifests"] >= 1
    and out["store_nothing_missing"] is True
    and out["store_nothing_left_over"] is True
    and out["aggregates_as_the_manifests"] is True
    and out["list_as_the_manifests_afterwards"] is True
    and reader_c == left
    and sent.get("errors") == 0
)
print(json.dumps(out))
