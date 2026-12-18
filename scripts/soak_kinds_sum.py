#!/usr/bin/env python3
"""How a run of scripts/soak_kinds.sh went.

    soak_kinds_sum.py <label> <root> <results dir> <counts jsonl> <the reader's counts> <seconds to settle> [minutes a stretch, default 30]

Prints one JSON line for the whole run, and writes one a stretch of its time
to <results dir>/soak-kinds-windows.jsonl: rows and MiB of input a second,
the server's memory and processors, commits, merges, requests told to send
again, each compactor's memory and old merges and the most rows it had
waiting, and of each kind's table what the reader's questions took and how
old its newest row was when asked.
"""
import json
import statistics
import sys

label, root, R, counts, asked, settled = sys.argv[1:7]
every = float(sys.argv[7]) if len(sys.argv) > 7 else 30.0
KINDS = ("logs", "traces", "metrics")
NOT_TIMES = ("unix_ms", "rows", "recent_rows", "newest_age_s", "reader_rss_gib", "one_trace_rows", "one_metric_rows")


def lines(path):
    try:
        return [json.loads(l) for l in open(path) if l.startswith("{")]
    except OSError:
        return []


server = lines(f"{R}/soak.{label}.stats.jsonl")
compactors = [lines(f"{R}/soak.{label}.compact{i}.stats.jsonl") for i in (1, 2)]
asks = {k: lines(f"{R}/soak.{label}.{k}.asks.jsonl") for k in KINDS}
sent = {k: (lines(f"{R}/soak.{label}.{k}.sent.jsonl") or [{}])[-1] for k in KINDS}
start = server[0]["unix_ms"]


def by_stretch(rows):
    out = {}
    for r in rows:
        out.setdefault(int((r["unix_ms"] - start) / 60000 / every), []).append(r)
    return out


def numbers(rows, key):
    return [r[key] for r in rows if isinstance(r.get(key), (int, float))]


def asked_of(rounds):
    """What a table's questions took over some rounds, and how fresh its answers were."""
    names = sorted({q for r in rounds for q in r if q not in NOT_TIMES})
    out = {"rounds": len(rounds), "failed": sum(1 for r in rounds for q in names if q in r and not isinstance(r[q], (int, float)))}
    for q in names:
        took = numbers(rounds, q)
        out[f"{q}_ms_median"] = round(statistics.median(took), 1) if took else None
        out[f"{q}_ms_max"] = max(took) if took else None
    ages = numbers(rounds, "newest_age_s")
    out["newest_age_s_median"] = round(statistics.median(ages), 2) if ages else None
    out["newest_age_s_max"] = max(ages) if ages else None
    out["no_recent_rows"] = sum(1 for r in rounds if "recent" in r and not r.get("recent_rows"))
    out["rows_by_then"] = max(numbers(rounds, "rows"), default=None)
    return out


windows = []
parts = by_stretch(server)
asked_by = {k: by_stretch(asks[k]) for k in KINDS}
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
        "tables_open_max": max(r.get("tables_open", 0) for r in part), "told_to_send_again": d("rejected"),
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
    rss = []
    for k in KINDS:
        rounds = asked_by[k].get(n, [])
        w[k] = asked_of(rounds)
        rss += numbers(rounds, "reader_rss_gib")
    w["reader_rss_gib_max"] = max(rss, default=None)
    windows.append(w)
    before = last
with open(f"{R}/soak-kinds-windows.jsonl", "a") as f:
    for w in windows:
        f.write(json.dumps(w) + "\n")

counted = [json.loads(l).get("rows") for l in open(counts)]
try:
    by_name = {r["t"]: r["n"] for r in json.loads(open(asked).read())["rows"]}
    reader = [by_name.get(k) for k in KINDS]
except Exception:
    reader = None
acknowledged = [sent[k].get("rows") for k in KINDS]
whole = [w for w in windows if w["rows_per_s"] > 0][1:-1] or windows
end = server[-1]
out = {
    "label": label, "root": root, "minutes": round((end["unix_ms"] - start) / 60000, 1),
    "acknowledged": acknowledged, "counted": counted, "reader_rows": reader, "same": counted == acknowledged, "reader_same": reader == counted,
    "sent_again": [sent[k].get("retries") for k in KINDS], "errors": [sent[k].get("errors") for k in KINDS],
}
for k in KINDS:
    s = sent[k]
    out[k] = {
        "rows": s.get("rows"), "seconds": s.get("send_seconds"), "rows_per_s": round(s.get("rows_per_s") or 0), "mib_per_s": round((s.get("otlp_bytes") or 0) / 2**20 / (s.get("send_seconds") or 1), 1),
        "latency_ms_p50": s.get("latency_ms_p50"), "latency_ms_p99": s.get("latency_ms_p99"), "latency_ms_max": s.get("latency_ms_max"), "asked": asked_of(asks[k]),
    }
out.update({
    "told_to_send_again": end.get("rejected"), "merge_failures": end.get("merge_failures"), "commits": end.get("commits"), "commit_conflicts": end.get("commit_conflicts"),
    "window_rows_per_s_min": min(w["rows_per_s"] for w in whole), "window_rows_per_s_max": max(w["rows_per_s"] for w in whole),
    "server_rss_gib_first_window": windows[1]["server_rss_gib_max"] if len(windows) > 2 else None, "server_rss_gib_last_window": whole[-1]["server_rss_gib_max"], "server_rss_gib_peak": max(w["server_rss_gib_max"] for w in windows),
    "server_cores_median": statistics.median(w["server_cores"] for w in whole),
    "reader_rss_gib_peak": max((w["reader_rss_gib_max"] or 0 for w in windows), default=None),
    "compactor_rss_gib_peak": [round(max((r.get("rss_bytes", 0) for r in c), default=0) / 2**30, 2) for c in compactors],
    "compactor_old_merges": [c[-1].get("old_merges") if c else None for c in compactors], "compactor_merge_failures": [c[-1].get("merge_failures") if c else None for c in compactors],
    "compactor_old_rows_waiting_max": [max((r.get("old_rows_waiting", 0) for r in c), default=None) for c in compactors],
    "settled_seconds": int(settled), "windows": len(windows),
})
print(json.dumps(out))
