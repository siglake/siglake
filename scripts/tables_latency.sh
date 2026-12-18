#!/usr/bin/env bash
# Run ON a node: how long a request waits for its answer where one server
# takes requests for several tables at once, as fast as they are answered.
# A server on its defaults with its log, <tables> tables made as they are
# named (no catalog), <connections> connections dealt among them, for
# [seconds] (60). An ingest thread then has requests for several tables in
# one round of its log, which is what this is for.
#
# The sender's line is appended to /data/results/tables-latency.jsonl, and
# the server's threads and resident memory halfway through to
# /data/results/tables-latency-threads.jsonl. The tables are taken out of
# the store again.
#   scripts/tables_latency.sh <label> <tables> <connections> [seconds]
# SIGLAKE_BIN names another build's program (scripts/e2e.sh). PAYLOAD names
# the file sent, over and over.
set -uo pipefail
cd ~/siglake
L="${1:?a label}"; N="${2:?how many tables}"; C="${3:?how many connections}"; SECS="${4:-60}"
R=/data/results
[[ -n "${PAYLOAD:-}" || -s /data/payloads/hard-b50.zstd.otlp ]] || PAYLOAD=/data/payloads/hard1b.zstd.otlp   # the hard corpus as the machine has it
P="${PAYLOAD:-/data/payloads/hard-b50.zstd.otlp}"
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
[[ -f "$P" ]] || { echo "no payload at $P"; exit 1; }
unset SIGLAKE_CATALOG
mkdir -p $R /data/scratch "/data/wal-$L"
NAMES=$(seq -f "default.t%02g" 1 "$N" | paste -sd,)
(
  sleep $((SECS / 2))
  SERVER=$(pgrep -f "siglake[a-z-]* [s]erve" | head -n 1)
  [[ -n "$SERVER" ]] && echo "{\"label\": \"$L\", \"threads\": $(ps -o nlwp= -p "$SERVER" | tr -d ' '), \"rss_kb\": $(ps -o rss= -p "$SERVER" | tr -d ' '), \"by_name\": \"$(ps -T -p "$SERVER" -o comm= | sed 's/[0-9-]*$//' | sort | uniq -c | sort -rn | head -n 8 | awk '{printf "%s %s, ", $2, $1}')\"}" >> $R/tables-latency-threads.jsonl
) &
SERVE_BASE="" scripts/e2e.sh "$L" $R/tables-latency.jsonl "--sink null --tables-root $T --new-tables --max-tables $N --wal-dir /data/wal-$L --scratch-dir /data/scratch" \
  "--payloads $P --connections $C --tables $NAMES --seconds $SECS --wait-committed"
wait
rm -rf "/data/wal-${L:?}"
grep "\"label\":\"$L\"" $R/tables-latency.jsonl | tail -n 1 | python3 -c '
import sys, json
d = json.loads(sys.stdin.read())
keys = ("label", "rows", "rows_per_s", "otlp_mb_per_s", "errors", "latency_ms_p50", "latency_ms_p99", "latency_ms_max", "server_wal_syncs", "server_requests", "server_refused_full")
print({k: (round(d[k], 3) if isinstance(d.get(k), float) else d.get(k)) for k in keys})'
tail -n 1 $R/tables-latency-threads.jsonl | cut -c1-400
grep -v '^final:' "$R/tables-latency.$L.server.log" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
aws s3 rm --recursive --only-show-errors "${T:?}/" || echo "$L: the tables were not all taken out of the store"
echo "TABLES-LATENCY-DONE $L $(date -u +%H:%M:%S)"
