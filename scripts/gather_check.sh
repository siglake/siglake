#!/usr/bin/env bash
# Run ON a node: a table's keeper listing the commits no merge takes again
# in gathered manifests, on the real store under a real load, and the
# table's retention then taking files out of those manifests one by one.
#
# A server takes ROWS rows of the hard corpus with their times moved to
# now, committing every second (EVERY), and the table's keeper looks over
# it every five seconds. There is at most one settled commit for each
# commit of the load, so the sizes are such that a few minutes leave more
# than a hundred (BATCH rows a file as it is first written, TARGET rows a
# merged file, OLD rows a file of old rows):
#   KEEPER=compactor (the default): a compactor beside the server. The
#     server's files are too large for it to merge, and the compactor puts
#     each commit's files together once they are thirty seconds old (AFTER),
#     which settles them.
#   KEEPER=server: the server itself, which merges each commit's small
#     files and puts no old files together: what it has merged is settled.
# A reader follows the table throughout and is asked for its count of rows
# every second.
#
# When the load is in and the keeper has nothing more to do it is stopped,
# and the table is read by the reader, by DuckDB and by pyiceberg: every
# row acknowledged is to be there, in the files the table's own list names.
# The keeper is then started again with a retention that half the files
# of the gathered manifests are past, runs four looks and is stopped: the
# rows it says it let go and the rows left are to make up what was
# acknowledged, for all three readers, and a gathered manifest is to be
# there still, without the files that went.
# At the end everything but the newest version is retired by hand and the
# store is to hold exactly what the table names.
# A line is appended to /data/results/gather-check.jsonl. The table stays.
# With ROWS much under the default the load is over before a hundred commits
# have settled: nothing is gathered, and the line says "same" false for that.
#   scripts/gather_check.sh <label>
set -uo pipefail
cd ~/siglake
L="${1:?a label}"
KEEPER="${KEEPER:-compactor}"
R=/data/results
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
Q="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
C=/data/scratch/siglake-compact
P="${LOGS:-/data/payloads/hard1b.zstd.otlp}"
EVERY="${EVERY:-1}"
TARGET="${TARGET:-250000}"
AFTER="${AFTER:-30}"
if [[ "$KEEPER" == compactor ]]; then
  ROWS="${ROWS:-600000000}"; BATCH="${BATCH:-524288}"; OLD="${OLD:-2000000}"
else
  ROWS="${ROWS:-1200000000}"; BATCH="${BATCH:-65536}"; OLD="${OLD:-0}"
fi
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
W="/data/wal-$L"
[[ -f "$P" ]] || { echo "no payload at $P"; exit 1; }
mkdir -p $R /data/scratch "$W"
pkill -x siglake 2>/dev/null; pkill -x siglake-compact 2>/dev/null; pkill -x siglake-query 2>/dev/null; sleep 0.5
cp -f "$S" "$C"
rm -f "${R:?}/gather.${L:?}".*
echo "$L $T" >> $R/q-tables.txt
UPKEEP="--upkeep-interval-secs 5 --upkeep-keep-secs 20 --upkeep-orphan-secs 60"
case "$KEEPER" in
  compactor) OF_SERVER="--compactor" ;;
  server) OF_SERVER="--merge-old-target-rows 0 $UPKEEP" ;;
  *) echo "KEEPER is compactor or server"; exit 1 ;;
esac

# server [more]: the server, with whatever else is given.
server() {
  # shellcheck disable=SC2086
  "$S" serve --listen 127.0.0.1:4323 --sink "$T" --wal-dir "$W" --scratch-dir /data/scratch --batch-rows "$BATCH" --merge-target-rows "$TARGET" --commit-interval-secs "$EVERY" \
    --stats-log "$R/gather.$L.server.stats.jsonl" $OF_SERVER "$@" >> "$R/gather.$L.server.log" 2>&1 &
  SPID=$!
  for _ in $(seq 600); do curl -sf -o /dev/null http://127.0.0.1:4323/healthz && break; sleep 0.1; done
}
# compactor [more]: the compactor that keeps the table.
compactor() {
  # shellcheck disable=SC2086
  "$C" compact --table "$T" --take old --name "compact-$L" --target-rows "$TARGET" --old-target-rows "$OLD" --old-after-secs "$AFTER" \
    --scratch-dir /data/scratch $UPKEEP --stats-log "$R/gather.$L.compactor.stats.jsonl" "$@" \
    >> "$R/gather.$L.compactor.out" 2>> "$R/gather.$L.compactor.log" < /dev/null &
  CPID=$!
}
# keeper [more]: whichever keeps the table is started; unkeeper stops it.
keeper() { if [[ "$KEEPER" == compactor ]]; then compactor "$@"; else server "$@"; fi; }
unkeeper() {
  if [[ "$KEEPER" == compactor ]]; then kill -TERM "$CPID" 2>/dev/null; wait "$CPID" 2>/dev/null
  else kill -TERM "$SPID" 2>/dev/null; wait "$SPID" 2>/dev/null; fi
}
STATS="$R/gather.$L.$KEEPER.stats.jsonl"
rows() {
  curl -s -m 20 -X POST -H 'content-type: application/json' --data '{"query": "SELECT count(*) AS n FROM t"}' http://127.0.0.1:7292/api/v1/sql \
    | python3 -c 'import sys, json; print(json.loads(sys.stdin.read())["rows"][0]["n"])' 2>/dev/null || echo "?"
}
# until_rows <rows wanted> <seconds at most>: the seconds it took, or "never".
until_rows() {
  local from; from=$(date +%s.%N)
  for _ in $(seq $(( $2 * 2 ))); do
    [[ "$(rows)" == "$1" ]] && { python3 -c "import time, sys; print(round(time.time() - float(sys.argv[1]), 1))" "$from"; return; }
    sleep 0.5
  done
  echo never
}
# The keeper has nothing more to do, and the server none of its own merges:
# no merge under way and nothing merged or gathered since the look before,
# at eight looks six seconds apart. A server puts its last small files
# together once no commit has come for thirty seconds, so the table is as
# it stays only after that, for the readers that come to it one by one.
settled() {
  local was="" now quiet=0
  for _ in $(seq 150); do
    now="$(python3 -c '
import json, sys
busy, done = 0, []
for path in dict.fromkeys(sys.argv[1:]):
    try:
        d = json.loads(open(path).readlines()[-1])
    except (OSError, ValueError, IndexError):
        print("?"); sys.exit(0)
    busy += d.get("merges_in_flight", 0) + d.get("old_merges_in_flight", 0)
    done += [d.get("merge_commits", 0), d.get("gather_commits", 0)]
print(busy, *done)' "$STATS" "$R/gather.$L.server.stats.jsonl")"
    if [[ "$now" == "$was" && "$now" == 0\ * ]]; then quiet=$((quiet + 1)); else quiet=0; fi
    [[ $quiet -ge 8 ]] && return
    was="$now"
    sleep 6
  done
  echo "$L: the keeper was not quiet in fifteen minutes"
}

if [[ "$KEEPER" == compactor ]]; then server; compactor; else server; fi
echo "$L load $(date -u +%H:%M:%S) into $T, kept by the $KEEPER"
FROM=$(date +%s.%N)
"$S" loadgen --label "$L" --target 127.0.0.1:4323 --server-config="kept by the $KEEPER" --out "$R/gather.$L.sent.jsonl" --payloads "$P" \
  --connections 16 --max-rows "$ROWS" --times-now --wait-committed --wait-merged > /dev/null 2>> "$R/gather.$L.loadgen.log" &
LPID=$!
# The reader comes to the table once it has a version.
for _ in $(seq 120); do aws s3 ls "$T/metadata/version-hint.text" > /dev/null 2>&1 && break; sleep 1; done
"$Q" serve --table "t=$T" --listen 127.0.0.1:7292 --follow-ms 500 > "$R/gather.$L.reader.log" 2>&1 &
QPID=$!
for _ in $(seq 600); do curl -sf -o /dev/null http://127.0.0.1:7292/readyz && break; sleep 0.1; done
( while true; do echo "{\"at\": $(date +%s.%N), \"rows\": \"$(rows)\"}"; sleep 1; done ) > "$R/gather.$L.watch.stats.jsonl" 2>/dev/null &
WATCH=$!
trap 'kill $WATCH $QPID $SPID ${CPID:-} $LPID 2>/dev/null' EXIT
wait "$LPID"
ACKED=$(tail -n 1 "$R/gather.$L.sent.jsonl" | python3 -c 'import sys, json; print(json.loads(sys.stdin.read())["rows"])')
SENT_S=$(tail -n 1 "$R/gather.$L.sent.jsonl" | python3 -c 'import sys, json; print(json.loads(sys.stdin.read())["send_seconds"])')
echo "$L $ACKED rows acknowledged $(date -u +%H:%M:%S)"
settled
unkeeper
kill "$WATCH" 2>/dev/null; wait "$WATCH" 2>/dev/null
echo "$L the keeper is stopped $(date -u +%H:%M:%S)"
A_READER=$(until_rows "$ACKED" 60)
python3 scripts/verify_file_list.py "$T" 2>/dev/null > "$R/gather.$L.a.list.json"
python3 scripts/verify_table.py "$T" "$ACKED" 2>/dev/null > "$R/gather.$L.a.table.json"
python3 scripts/table_files.py "$T" > "$R/gather.$L.a.files.json"

# Half the files of the gathered manifests are past this by now, and more
# of them by each look: the rows of a request were given the time it was
# sent. Where nothing was gathered, half the load.
RETENTION=$(python3 -c '
import json, sys, time
newest = sorted(f["max_ts_ns"] for m in json.load(open(sys.argv[1]))["manifests"] if m.get("apart") for f in m["files"])
middle = newest[len(newest) // 2] / 1e9 if newest else float(sys.argv[2]) + float(sys.argv[3]) / 2
print(round(time.time() - middle, 1))' "$R/gather.$L.a.files.json" "$FROM" "$SENT_S")
echo "$L kept again with a retention of $RETENTION s $(date -u +%H:%M:%S)"
keeper --retention-secs "$RETENTION"
sleep 22
unkeeper
[[ "$KEEPER" == compactor ]] && { kill -TERM "$SPID" 2>/dev/null; wait "$SPID" 2>/dev/null; }
# What each run of the keeper said when it ended.
if [[ "$KEEPER" == compactor ]]; then
  grep '^{' "$R/gather.$L.compactor.out" > "$R/gather.$L.ends.jsonl"
else
  grep '^final: ' "$R/gather.$L.server.log" | cut -c8- > "$R/gather.$L.ends.jsonl"
fi
LEFT=$(python3 -c '
import sys, json
ends = [json.loads(line) for line in open(sys.argv[1])]
print(int(sys.argv[2]) - ends[-1].get("retention_rows", 0) if len(ends) == 2 else "?")' "$R/gather.$L.ends.jsonl" "$ACKED")
echo "$L the keeper is stopped again, $LEFT rows are to be left $(date -u +%H:%M:%S)"
B_READER=$(until_rows "$LEFT" 60)
python3 scripts/verify_file_list.py "$T" 2>/dev/null > "$R/gather.$L.b.list.json"
python3 scripts/verify_table.py "$T" "$LEFT" 2>/dev/null > "$R/gather.$L.b.table.json"
python3 scripts/table_files.py "$T" > "$R/gather.$L.b.files.json"
"$S" upkeep --table "$T" --keep-secs 0 --orphan-secs 0 2> "$R/gather.$L.upkeep.err" | tail -n 1 > "$R/gather.$L.upkeep.json"
python3 scripts/verify_upkeep.py "$T" > "$R/gather.$L.b.upkeep.json" 2> /dev/null
python3 scripts/verify_aggregates.py "$T" > "$R/gather.$L.b.aggregates.json" 2> /dev/null
python3 scripts/verify_file_list.py "$T" 2>/dev/null > "$R/gather.$L.c.list.json"
sleep 2
C_READER=$(rows)
kill -TERM "$QPID" 2>/dev/null; wait "$QPID" 2>/dev/null
trap - EXIT
grep -v '^final:' "$R/gather.$L.server.log" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
[[ "$KEEPER" == compactor ]] && grep -ciE 'failed|panic|could not' "$R/gather.$L.compactor.log" | sed "s/^/$L compactor log lines naming a failure: /"
grep -ciE 'failed|panic|could not' "$R/gather.$L.reader.log" | sed "s/^/$L reader log lines naming a failure: /"
rm -rf "/data/wal-${L:?}"
python3 scripts/gather_sum.py "$L" "$T" "$KEEPER" "$TARGET" "$OLD" "$ACKED" "$RETENTION" "$LEFT" "$A_READER" "$B_READER" "$C_READER" | tee -a $R/gather-check.jsonl | cut -c1-2400
echo "GATHER-CHECK-DONE $L $(date -u +%H:%M:%S)"
