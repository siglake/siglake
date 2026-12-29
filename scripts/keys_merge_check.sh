#!/usr/bin/env bash
# Run ON a node: what a compactor holds while it does every merge of a table
# of spans or of metric data points, whose index files hold keys (the rows
# of each trace, the rows of each attribute value).
#
# The table is loaded first, by a server that merges nothing. Then the
# compactor program named puts its commits together into files of ten
# million rows and those again into files of forty million (every file but
# the newest counts as old: --old-after-secs 1), with its sections put by
# under /data/scratch, and ends when the table has been at rest for IDLE
# seconds (60). A line of /data/results/keys-merge.jsonl says what it held
# and what it used. SERVE_EXTRA is added to the server's arguments: with
# --attribute-term-rows 64 a table of data points whose instances send 36
# points at a time has their attributes as keys, as it has by itself when
# an instance sends fewer than sixteen.
#   scripts/keys_merge_check.sh <label> <traces|metrics> <payload file> [compactor program]
set -uo pipefail
cd ~/siglake
L="${1:?a label}"; KIND="${2:?a kind}"; P="${3:?a payload file}"; C="${4:-${SIGLAKE_BIN:-/data/target/release/siglake}}"
R=/data/results
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
mkdir -p $R /data/wal /data/scratch
echo "$L $T" >> $R/keys-merge-tables.txt
SERVE_BASE="" scripts/e2e.sh "$L" $R/keys-merge-e2e.jsonl \
  "--sink $T --wal-dir /data/wal --shape $KIND --merge=false --scratch-dir /data/scratch ${SERVE_EXTRA:-}" \
  "--payloads $P --connections 16 --wait-committed --shape $KIND" > "/data/scratch/keys-merge.$L.load.out" 2>&1
tail -n 1 $R/keys-merge-e2e.jsonl | python3 -c '
import sys, json
d = json.loads(sys.stdin.read())
print(d.get("label"), "loaded:", d.get("rows"), "rows in", d.get("server_files"), "files,", d.get("errors"), "errors")'
rm -f "${R:?}/keys-merge.${L:?}.stats.jsonl"
SIGLAKE_HEAP_COUNT=1 "$C" compact --table "$T" --shape "$KIND" --take all --name "compact-$L" --old-after-secs 1 --quiet-secs 5 \
  --scratch-dir /data/scratch --stats-log "$R/keys-merge.$L.stats.jsonl" --until-idle-secs "${IDLE:-60}" \
  > "$R/keys-merge.$L.out" 2> "$R/keys-merge.$L.log"
echo "compactor $L ended rc=$? $(date -u +%H:%M:%S)"
python3 scripts/compact_sum.py compactor "$L" "$R/keys-merge.$L.out" "$R/keys-merge.$L.stats.jsonl" | python3 -c '
import sys, json
out = json.loads(sys.stdin.read())
out.pop("series", None)
kind, program, stats_path = sys.argv[1:4]
stats = [json.loads(line) for line in open(stats_path) if line.strip()]
# While merges were under way: what the allocator had given out, and the process held.
busy = [s for s in stats if s.get("merges_in_flight", 0) + s.get("old_merges_in_flight", 0) > 0]
mib = lambda key, of: round(max((s.get(key, 0) for s in of), default=0) / 2**20)
old = [s for s in stats if s.get("merges_in_flight", 0) == 0 and s.get("old_merges_in_flight", 0) > 0]
out.update(heap_live_mib_max_old_alone=mib("heap_live_bytes", old), rss_mib_max_old_alone=mib("rss_bytes", old), seconds_old_alone=len(old), serve_extra=sys.argv[4])
out.update(kind=kind, program=program, heap_live_mib_max=mib("heap_live_bytes", stats), heap_committed_mib_max=mib("heap_committed_bytes", stats),
           rss_mib_mean_merging=round(sum(s.get("rss_bytes", 0) for s in busy) / max(len(busy), 1) / 2**20), seconds_merging=len(busy))
print(json.dumps(out))' "$KIND" "$C" "$R/keys-merge.$L.stats.jsonl" "${SERVE_EXTRA:-}" >> $R/keys-merge.jsonl
tail -n 1 $R/keys-merge.jsonl | cut -c1-1500
grep -ciE 'failed|panic|could not' "$R/keys-merge.$L.log" | sed "s/^/$L compactor log lines naming a failure: /"
echo "KEYS-MERGE-DONE $L $(date -u +%H:%M:%S)"
