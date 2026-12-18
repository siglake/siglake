#!/usr/bin/env python3
"""What a compactor did for a load, or what the load's server did, as one JSON line.

    compact_sum.py compactor <label> <the compactor's report> <its statistics>
    compact_sum.py load <label> <loadgen results> <server statistics> <table>

Times are unix milliseconds, so that the two lines of one load, written on
two machines, can be set beside each other: the load's last row and the
compactor's last merge.
"""
import json
import sys


def lines(path):
    out = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return out


def last_change(stats, key):
    """When `key` last grew, or None."""
    at, before = None, 0
    for s in stats:
        if s.get(key, 0) > before:
            at, before = s["unix_ms"], s.get(key, 0)
    return at


def first_change(stats, key):
    for s in stats:
        if s.get(key, 0) > 0:
            return s["unix_ms"]
    return None


def cpu(s):
    return round(s.get("cpu_user_s", 0.0) + s.get("cpu_sys_s", 0.0), 1)


def merge_times(end):
    return {k: round(end.get(f"merge_{k}_ns", 0) / 1e9, 1) for k in ("fetch", "splice", "index", "index_wait", "index_pour", "store", "commit")}


mode, label = sys.argv[1], sys.argv[2]
if mode == "compactor":
    report = lines(sys.argv[3])
    stats = lines(sys.argv[4])
    end = stats[-1] if stats else {}
    out = {"label": label, **(report[-1] if report else {})}
    out.update(
        first_merge_unix_ms=min([t for t in (first_change(stats, "old_merges"), first_change(stats, "merges")) if t] or [None]),
        last_merge_unix_ms=max([t for t in (last_change(stats, "old_merges"), last_change(stats, "merges")) if t] or [None]),
        last_old_merge_unix_ms=last_change(stats, "old_merges"),
        old_rows_waiting_max=max((s.get("old_rows_waiting", 0) for s in stats), default=0),
        rows_under_way_max=max((s.get("merge_rows_under_way", 0) for s in stats), default=0),
        old_at_once_max=max((s.get("old_merges_in_flight", 0) for s in stats), default=0),
        at_once_max=max((s.get("merges_in_flight", 0) for s in stats), default=0),
        cpu_s=cpu(end),
        rss_mib_max=round(max((s.get("rss_bytes", 0) for s in stats), default=0) / 2**20),
        merge_bytes=end.get("merge_bytes", 0),
        merge_seconds=merge_times(end),
        expire_commits=end.get("expire_commits", 0),
        # Every ten seconds: when, old merges done, their rows, rows waiting, rows under way, other merges done, processor seconds.
        series=[[s["unix_ms"], s.get("old_merges", 0), s.get("old_rows_merged", 0), s.get("old_rows_waiting", 0), s.get("merge_rows_under_way", 0), s.get("merges", 0), cpu(s)] for s in stats[::10]],
    )
elif mode == "load":
    results = [r for r in lines(sys.argv[3]) if r.get("label") == label]
    stats = lines(sys.argv[4])
    r = results[-1] if results else {}
    end = stats[-1] if stats else {}
    last_row = last_change(stats, "records_in")
    at_last = next((s for s in stats if s["unix_ms"] == last_row), {})
    out = {"label": label, "table": sys.argv[5]}
    for k in ("rows", "requests", "otlp_bytes", "send_seconds", "committed_seconds", "merged_seconds", "rows_per_s", "merged_rows_per_s", "latency_ms_p50", "latency_ms_p99", "errors", "connections", "reconnects", "resent", "server_config"):
        out[k] = r.get(k)
    if r.get("otlp_bytes") and r.get("send_seconds"):
        out["mib_per_s"] = round(r["otlp_bytes"] / r["send_seconds"] / 2**20, 1)
    out.update(
        first_row_unix_ms=first_change(stats, "records_in"),
        last_row_unix_ms=last_row,
        last_merge_unix_ms=last_change(stats, "merges"),
        last_old_merge_unix_ms=last_change(stats, "old_merges"),
        files_committed=end.get("files_committed", 0),
        commits=end.get("commits", 0),
        merges=end.get("merges", 0),
        merge_from_memory=end.get("merge_from_memory", 0),
        merge_source_files=end.get("merge_source_files", 0),
        old_merges=end.get("old_merges", 0),
        old_rows_merged=end.get("old_rows_merged", 0),
        old_merges_by_last_row=at_last.get("old_merges", 0),
        merge_failures=end.get("merge_failures", 0),
        upkeep_runs=end.get("upkeep_runs", 0),
        # Connections the server took, and those it asked to end at their age.
        server_connections=end.get("connections"),
        connections_aged=end.get("connections_aged"),
        cpu_s_at_last_row=cpu(at_last),
        cpu_s=cpu(end),
        rss_mib_max=round(max((s.get("rss_bytes", 0) for s in stats), default=0) / 2**20),
        rss_mib_max_loading=round(max((s.get("rss_bytes", 0) for s in stats if last_row and s["unix_ms"] <= last_row), default=0) / 2**20),
        merge_seconds=merge_times(end),
    )
else:
    sys.exit(__doc__)
print(json.dumps(out))
