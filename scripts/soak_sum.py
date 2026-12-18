#!/usr/bin/env python3
"""How a run of scripts/soak.sh went.

    soak_sum.py <label> <root> <results dir> <counts jsonl> <the reader's counts> <seconds to settle> [minutes a stretch, default 10]

Prints one JSON line for the whole run, and writes one a stretch of its time
to <results dir>/soak-windows.jsonl: rows and MiB of input a second, the
server's memory and processors, commits, merges, tables open and closed,
requests told to send again, each compactor's memory and old merges and the
most rows it had waiting, and what the reader's questions took.
"""
import json
import statistics
import sys

label, root, R, counts, asked, settled = sys.argv[1:7]
every = float(sys.argv[7]) if len(sys.argv) > 7 else 10.0


def lines(path):
    try:
        return [json.loads(l) for l in open(path) if l.startswith("{")]
    except OSError:
        return []


server = lines(f"{R}/soak.{label}.stats.jsonl")
compactors = [lines(f"{R}/soak.{label}.compact{i}.stats.jsonl") for i in (1, 2)]
asks = lines(f"{R}/soak.{label}.asks.jsonl")
sent = lines(f"{R}/soak.{label}.sent.jsonl")
bursts = lines(f"{R}/soak.{label}.bursts.jsonl")
start = server[0]["unix_ms"]
QUESTIONS = ("all_rows", "word", "top_services", "latest_25")


def stretch_of(row):
    return int((row["unix_ms"] - start) / 60000 / every)


def by_stretch(rows):
    out = {}
    for r in rows:
        out.setdefault(stretch_of(r), []).append(r)
    return out


windows = []
parts, asked_by = by_stretch(server), by_stretch(asks)
compact_by = [by_stretch(c) for c in compactors]
before = server[0]
compact_before = [c[0] if c else {} for c in compactors]
for n in sorted(parts):
    part = parts[n]
    last = part[-1]
    seconds = (last["unix_ms"] - before["unix_ms"]) / 1000
    if seconds <= 0:
        continue
    d = lambda key: last.get(key, 0) - before.get(key, 0)
    commits = d("commits")
    w = {
        "label": label, "from_minute": round(n * every, 1), "to_minute": round((last["unix_ms"] - start) / 60000, 1),
        "rows_per_s": round(d("records_in") / seconds), "mib_per_s": round(d("bytes_in") / seconds / 2**20, 1),
        "committed_rows_per_s": round(d("rows_committed") / seconds),
        "server_rss_gib_max": round(max(r["rss_bytes"] for r in part) / 2**30, 1), "server_rss_gib_median": round(statistics.median(r["rss_bytes"] for r in part) / 2**30, 1),
        "server_cores": round((d("cpu_user_s") + d("cpu_sys_s")) / seconds, 1),
        "commits": commits, "commit_ms": round(d("commit_ns") / commits / 1e6) if commits else None, "commit_conflicts": d("commit_conflicts"),
        "merges": d("merges"), "merge_failures": d("merge_failures"), "upload_retries": d("upload_retries"),
        "tables_open_max": max(r.get("tables_open", 0) for r in part), "tables_closed": d("tables_closed"), "told_to_send_again": d("rejected"),
        "queue_depth_max": max(r.get("queue_depth", 0) for r in part),
    }
    for i, by in enumerate(compact_by, 1):
        cpart = by.get(n)
        if not cpart:
            continue
        clast, cbefore = cpart[-1], compact_before[i - 1]
        cd = lambda key: clast.get(key, 0) - cbefore.get(key, 0)
        w[f"compactor{i}"] = {
            "rss_gib_max": round(max(r.get("rss_bytes", 0) for r in cpart) / 2**30, 2), "old_merges": cd("old_merges"), "old_rows_merged": cd("old_rows_merged"),
            "old_rows_waiting_max": max(r.get("old_rows_waiting", 0) for r in cpart), "tables_kept": clast.get("compactor_tables_kept"), "merge_failures": cd("merge_failures"),
            "cores": round((cd("cpu_user_s") + cd("cpu_sys_s")) / seconds, 2),
        }
        compact_before[i - 1] = clast
    rounds = asked_by.get(n, [])
    for q in QUESTIONS:
        took = [r[q] for r in rounds if isinstance(r.get(q), (int, float))]
        w[f"ask_{q}_ms_median"] = round(statistics.median(took), 1) if took else None
        w[f"ask_{q}_ms_max"] = max(took) if took else None
    w["asks"] = len(rounds)
    w["asks_failed"] = sum(1 for r in rounds for q in QUESTIONS if not isinstance(r.get(q), (int, float)))
    w["table_rows_by_then"] = max((r.get("rows") or 0 for r in rounds), default=None)
    w["reader_rss_gib_max"] = max((r.get("reader_rss_gib") or 0 for r in rounds), default=None)
    windows.append(w)
    before = last
with open(f"{R}/soak-windows.jsonl", "a") as f:
    for w in windows:
        f.write(json.dumps(w) + "\n")

counted = [json.loads(l).get("rows") for l in open(counts)]
try:
    reader = [r["n"] for r in json.loads(open(asked).read())["rows"]]
except Exception:
    reader = None
steady = sent[-1] if sent else {}
acknowledged = (steady.get("rows") or 0) + sum(b.get("rows") or 0 for b in bursts)
whole = [w for w in windows if w["rows_per_s"] > 0][1:-1] or windows
end = server[-1]
print(json.dumps({
    "label": label, "root": root, "minutes": round((end["unix_ms"] - start) / 60000, 1),
    "steady_rows": steady.get("rows"), "steady_seconds": steady.get("send_seconds"), "steady_errors": steady.get("errors"), "steady_retries": steady.get("retries"),
    "steady_rows_per_s": round(steady.get("rows_per_s") or 0), "steady_mib_per_s": round((steady.get("otlp_bytes") or 0) / 2**20 / (steady.get("send_seconds") or 1), 1),
    "steady_latency_ms_p50": steady.get("latency_ms_p50"), "steady_latency_ms_p99": steady.get("latency_ms_p99"), "steady_latency_ms_max": steady.get("latency_ms_max"),
    "bursts": len(bursts), "burst_rows": sum(b.get("rows") or 0 for b in bursts), "burst_errors": sum(b.get("errors") or 0 for b in bursts), "burst_retries": sum(b.get("retries") or 0 for b in bursts),
    "burst_seconds_median": round(statistics.median(b["send_seconds"] for b in bursts), 2) if bursts else None, "burst_seconds_max": round(max(b["send_seconds"] for b in bursts), 2) if bursts else None,
    "acknowledged": acknowledged, "counted": None if None in counted else sum(counted), "same": None not in counted and sum(counted) == acknowledged,
    "table_rows": counted, "reader_rows": reader, "reader_same": reader == counted,
    "tables_closed": end.get("tables_closed"), "told_to_send_again": end.get("rejected"), "merge_failures": end.get("merge_failures"), "commits": end.get("commits"), "commit_conflicts": end.get("commit_conflicts"),
    "window_rows_per_s_min": min(w["rows_per_s"] for w in whole), "window_rows_per_s_max": max(w["rows_per_s"] for w in whole),
    "server_rss_gib_first_window": windows[1]["server_rss_gib_max"] if len(windows) > 2 else None, "server_rss_gib_last_window": whole[-1]["server_rss_gib_max"], "server_rss_gib_peak": max(w["server_rss_gib_max"] for w in windows),
    "compactor_rss_gib_peak": [round(max((r.get("rss_bytes", 0) for r in c), default=0) / 2**30, 2) for c in compactors],
    "compactor_old_merges": [c[-1].get("old_merges") if c else None for c in compactors], "compactor_merge_failures": [c[-1].get("merge_failures") if c else None for c in compactors],
    "compactor_old_rows_waiting_max": [max((r.get("old_rows_waiting", 0) for r in c), default=None) for c in compactors],
    "asks": len(asks), "asks_failed": sum(w["asks_failed"] for w in windows),
    "settled_seconds": int(settled), "windows": len(windows),
}))
