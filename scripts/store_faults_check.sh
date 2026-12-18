#!/usr/bin/env bash
# store_faults_check.sh <label>
#
# What the programs do with a store that fails. Run ON a node with the test
# catalog (scripts/pg_up.sh, /data/pg).
#
#   a server of the workspace <label> and a compactor of it, both started
#     with FAULTS in SIGLAKE_STORE_FAULTS (see src/faults.rs): a share of
#     their writes refused, a share written and told failed, a share of
#     their reads, lists, deletes and copies refused, and a share of all of
#     them stalled
#   a reader with READER_FAULTS, and a reader without faults, the judge
#   a load of RATE log records a second (200,000) from eight connections
#     for LOAD_SECS seconds (300)
#
# scripts/store_faults_check.py asks the reader with faults a question
# every five seconds, counts the table by both readers when the load has
# ended, asks each of its questions of both, tells the programs to end,
# puts the table in order (siglake upkeep) with faults and without, and
# counts it once more. The line appended to
# /data/results/store-faults-check.jsonl has "same" true when nothing
# acknowledged is missing or there twice and the reader with faults gave
# the judge's answers; the tables are then taken out of the store and the
# catalog again. KILL=1 kills the server in the middle of the load and
# starts it again, to replay its log into the failing store: rows may then
# be there twice, and "nothing_lost" says whether none is missing.
# FAULTS with for-secs=<n> ends the faults that long after each program's
# start, and the line says what failed and what was merged from then on.
# COMPACT_EXTRA="--old-after-secs 60" gives the compactor more settings (so
# that merges of its own are due within the check). SIGLAKE_BIN and SIGLAKE_QUERY_BIN
# name other programs than those built here.
set -uo pipefail
L="${1:?a label}"
export SIGLAKE_BIN="${SIGLAKE_BIN:-/data/target/release/siglake}" SIGLAKE_QUERY_BIN="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
[[ -n "${LOGS:-}" || -s /data/payloads/hard-b50.zstd.otlp ]] || LOGS=/data/payloads/hard1b.zstd.otlp   # the hard corpus as the machine has it
export LOGS="${LOGS:-/data/payloads/hard-b50.zstd.otlp}" RATE="${RATE:-200000}" LOAD_SECS="${LOAD_SECS:-300}"
export FAULTS="${FAULTS:-put=0.02,put-after=0.02,get=0.02,get-body=0.01,list=0.05,delete=0.1,copy=0.02,stall=0.01,stall-ms=2000}"
export READER_FAULTS="${READER_FAULTS:-get=0.01,get-body=0.005,list=0.02,stall=0.005,stall-ms=1000}"
R=/data/results; mkdir -p "$R" /data/scratch "/data/wal-$L"
HERE="$(cd "$(dirname "$0")" && pwd)"
BUCKET=${SIGLAKE_TEST_BUCKET}
export TABLES_ROOT="s3://$BUCKET/runs/$L-$(date -u +%m%d%H%M)"
for port in 4341 7301 7302 9471; do
  if curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/"; then echo "something answers at port $port already"; exit 1; fi
done
pg_ctl -D /data/pg/data status > /dev/null 2>&1 || { echo "the test catalog is not up (scripts/pg_up.sh)"; exit 1; }
[[ -f "$LOGS" ]] || { echo "no payload at $LOGS (LOGS=<file> names another)"; exit 1; }
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
unset SIGLAKE_STORE_FAULTS
rm -f "$R"/store-faults."$L".*
"$SIGLAKE_BIN" make-workspace "$L" --tables-root "$TABLES_ROOT" > /dev/null
python3 "$HERE/store_faults_check.py" "$L" "$R/store-faults-check.jsonl"
# Whatever became of the check, nothing of it is left running.
pkill -TERM -f "[s]erve --listen 127.0.0.1:(4341|7301|7302)" 2>/dev/null
pkill -TERM -f "[c]ompact --namespace $L " 2>/dev/null
pkill -TERM -f "[l]oadgen --label $L " 2>/dev/null
if tail -n 1 "$R/store-faults-check.jsonl" | grep -F "\"label\": \"$L\"" | grep -qE '"(same|nothing_lost)": true' && [[ "$TABLES_ROOT" == "s3://$BUCKET/runs/$L-"* ]]; then
  aws s3 rm --recursive --only-show-errors "$TABLES_ROOT/"
  for n in logs traces metrics; do "$SIGLAKE_BIN" catalog forget "$L.$n" > /dev/null 2>&1; done
fi
echo "STORE-FAULTS-DONE $L $(date -u +%H:%M:%S)"
