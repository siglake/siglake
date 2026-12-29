#!/usr/bin/env bash
# limits_check.sh <label>
#
# What a server holds a workspace to (src/limits.rs; docs/running.md, "What
# a workspace may send"), asked of the program itself. Run ON a node with
# the test catalog (/data/pg/url) and a payload file of log records:
#
#   a server of any workspace, with a file of limits: 1,000 rows a second
#     for the workspaces it does not name, 200,000 rows a second for
#     <label>_rows, 40 MiB a second with five seconds' worth at once for
#     <label>_mib, and nothing for <label>_free
#
# scripts/limits_check.py first sends single requests and looks at each
# answer: taken while anything is left, then 429 with Retry-After (over
# gRPC, UNAVAILABLE) by workspace and by table, each workspace by itself.
# Then three load generators send for a minute at once, one to each of the
# three workspaces: the first two as fast as they are answered, which are
# to be taken at what they may send and no faster, and the third at a
# million rows a second, which is not to be refused once. Then the first
# workspace's limit is doubled in the file under a load, and what it is
# taken at is to follow with no restart. The line appended to
# /data/results/limits-check.jsonl has "same" true when everything was as
# written; the tables are then taken out of the store and the catalog again.
set -uo pipefail
L="${1:?a label}"
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
R=/data/results; mkdir -p "$R" /data/scratch "/data/wal-$L"
HERE="$(cd "$(dirname "$0")" && pwd)"
BUCKET=${SIGLAKE_TEST_BUCKET}
T="s3://$BUCKET/runs/$L-$(date -u +%m%d%H%M)"
A=127.0.0.1:4333
P="${LOGS:-/data/payloads/hippo-days7.zstd.otlp}"
if curl -s -o /dev/null --max-time 2 "http://$A/"; then echo "something answers at $A already"; exit 1; fi
[[ -s "$P" ]] || { echo "no payload file of log records at $P (LOGS=...)"; exit 1; }
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
F="/data/scratch/$L.limits.json"; STATE="/data/scratch/$L.limits-state.json"
rm -f "${STATE:?}" "${R:?}"/limits."${L:?}".*
python3 "$HERE/limits_check.py" file "$F" "$L" 200000
"$S" ingest --listen "$A" --sink null --tables-root "$T" --new-tables --limits "$F" --wal-dir "/data/wal-$L" --scratch-dir /data/scratch > "$R/limits.$L.server.log" 2>&1 &
PA=$!
for _ in $(seq 300); do curl -sf -o /dev/null "http://$A/healthz" && break; sleep 0.1; done
echo "$L server ready $(date -u +%H:%M:%S)"
python3 "$HERE/limits_check.py" form "$STATE" "$L" "$A"
# send <name> <workspace> <seconds> [more for the load generator]
send() {
  local name="$1" workspace="$2" seconds="$3"; shift 3
  "$S" loadgen --label "$L-$name" --target "$A" --server-config="limits: $workspace" --out "$R/limits.$L.$name.sent.jsonl" --payloads "$P" --shape otel \
    --connections 8 --seconds "$seconds" --workspaces "${L}_$workspace" --wait-committed "$@" > /dev/null 2>> "$R/limits.$L.loadgen.log"
}
send rows rows 60 &
P1=$!
send mib mib 60 --grpc &
P2=$!
send free free 60 --rows-per-second 1000000 &
P3=$!
wait "$P1" "$P2" "$P3" 2>/dev/null
echo "$L a minute sent $(date -u +%H:%M:%S)"
python3 "$HERE/limits_check.py" rates "$STATE" "$L" "$A" "$R/limits.$L.rows.sent.jsonl" "$R/limits.$L.mib.sent.jsonl" "$R/limits.$L.free.sent.jsonl"
send again rows 45 &
PG=$!
python3 "$HERE/limits_check.py" changed "$STATE" "$L" "$A" "$F"
wait "$PG" 2>/dev/null
python3 "$HERE/limits_check.py" count "$STATE" "$L" "$A" "$R/limits.$L.again.sent.jsonl" "$R/limits-check.jsonl"
kill -TERM "$PA" 2>/dev/null; wait "$PA" 2>/dev/null
grep -c "were changed" "$R/limits.$L.server.log" | sed "s/^/$L times the server read its limits again: /"
grep -v '^final:' "$R/limits.$L.server.log" | grep -ciE 'panic' | sed "s/^/$L panics of the server: /"
if tail -n 1 "$R/limits-check.jsonl" | grep -q '"same": true' && [[ "$T" == "s3://$BUCKET/runs/$L-"* ]]; then
  aws s3 rm --recursive --only-show-errors "${T:?}/"
  for workspace in form form2 free rows mib; do
    for kind in logs traces metrics; do "$S" catalog forget "${L}_$workspace.$kind" > /dev/null 2>&1; done
  done
  rm -f "${F:?}" "${STATE:?}"
fi
echo "LIMITS-DONE $L $(date -u +%H:%M:%S)"
