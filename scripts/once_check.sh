#!/usr/bin/env bash
# once_check.sh <label>
#
# That a request sent again is taken once (src/seen.rs; docs/otlp-endpoint.md,
# "Sent again"), asked of the program itself where it is hardest: a server
# killed under a load whose senders send again whatever was not answered.
# Run ON a node with the test catalog (/data/pg/url) and a payload file of
# log records:
#
#   a server on its defaults, which remembers what it takes, and a load
#     generator of 64 connections that sends for two minutes as fast as
#     it is answered, to the workspace <label>_once. Six times in that the
#     server is killed (SIGKILL) and started again on its log, the sixth
#     time some ninety-five seconds in: the load is to outlast the kills,
#     and whether each kill fell within it is kept and looked at. A
#     request the server had in its log and had not answered is sent again
#     by its sender when the server is back, past the load's two minutes
#     too (the load generator's --retry-failed): the table is to hold
#     exactly the rows the senders were acknowledged, none twice.
#   the same with a server told to remember nothing (--remember-requests
#     0), to the workspace <label>_twice: its table holds more rows than
#     were acknowledged, which is what the first part does away with.
#   single requests to a server that remembers for five seconds: known at
#     once, known after the server is stopped in order and started again,
#     and forgotten once more than it remembers anything for has passed.
#
# scripts/once_check.py counts the tables through a reader. The line
# appended to /data/results/once-check.jsonl has "same" true when
# everything was as written; the tables are then taken out of the store and
# the catalog again.
set -uo pipefail
L="${1:?a label}"
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
R=/data/results; mkdir -p "$R" /data/scratch
HERE="$(cd "$(dirname "$0")" && pwd)"
# Where the tables go: the test bucket in S3, or the store SIGLAKE_TEST_ROOT names (gs://bucket).
ROOT="${SIGLAKE_TEST_ROOT:-s3://${SIGLAKE_TEST_BUCKET:-}}"
T="$ROOT/runs/$L-$(date -u +%m%d%H%M)"
A=127.0.0.1:4334; READER=127.0.0.1:7297
P="${LOGS:-/data/payloads/hippo-days7.zstd.otlp}"
# The kills come EVERY seconds after the server before was ready, and a
# server takes four to ten seconds to read its log back: six kills are done
# ninety to a hundred seconds in.
KILLS="${KILLS:-6}"; EVERY="${EVERY:-9}"; SECS="${SECS:-120}"
for at in "$A" "$READER"; do
  if curl -s -o /dev/null --max-time 2 "http://$at/"; then echo "something answers at $at already"; exit 1; fi
done
[[ -s "$P" ]] || { echo "no payload file of log records at $P (LOGS=...)"; exit 1; }
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
STATE="/data/scratch/$L.once-state.json"
rm -f "${STATE:?}" "${R:?}"/once."${L:?}".*
PA=
# serve <name> [more for the server]: a server on the log of <name>.
serve() {
  local name="$1"; shift
  mkdir -p "/data/wal-$L-$name"
  "$S" ingest --listen "$A" --sink null --tables-root "$T" --new-tables --wal-dir "/data/wal-$L-$name" --scratch-dir /data/scratch "$@" >> "$R/once.$L.$name.server.log" 2>&1 &
  PA=$!
  for _ in $(seq 600); do curl -sf -o /dev/null "http://$A/healthz" && break; sleep 0.1; done
}
# killed <name> <workspace> [more for the server]: a load to <workspace>, and the server killed under it.
killed() {
  local name="$1" workspace="$2"; shift 2
  serve "$name" "$@"
  echo "$L $name: server ready $(date -u +%H:%M:%S)"
  "$S" loadgen --label "$L-$name" --target "$A" --server-config="killed $KILLS times under the load: $name" --out "$R/once.$L.$name.sent.jsonl" --payloads "$P" --shape otel \
    --connections 64 --seconds "$SECS" --workspaces "$workspace" --retry-failed > /dev/null 2>> "$R/once.$L.$name.loadgen.log" &
  local sender=$! began at fell=()
  began="$(date +%s.%N)"
  for n in $(seq "$KILLS"); do
    sleep "$EVERY"
    python3 "$HERE/once_check.py" note "$STATE" "$name" "$A"
    # How far into the load the kill fell is kept: the count says whether every one fell within it.
    kill -KILL "$PA"; at="$(python3 -c 'import sys, time; print(f"{time.time() - float(sys.argv[1]):.1f}")' "$began")"; wait "$PA" 2>/dev/null
    fell+=("$at")
    echo "$L $name: killed the $n. time $(date -u +%H:%M:%S.%N | cut -c1-12), $at s into the load of $SECS, log segments left: $(find "/data/wal-$L-$name" -name '*.wal' | wc -l)"
    serve "$name" "$@"
  done
  wait "$sender" 2>/dev/null
  echo "$L $name: senders done $(date -u +%H:%M:%S)"
  python3 "$HERE/once_check.py" count "$STATE" "$name" "$workspace" "$A" "$READER" "$R/once.$L.$name.sent.jsonl" "$SECS" "${fell[@]}"
  kill -TERM "$PA" 2>/dev/null; wait "$PA" 2>/dev/null
}
"$S" query --listen "$READER" --follow-ms 500 > "$R/once.$L.reader.log" 2>&1 &
PQ=$!
for _ in $(seq 300); do curl -sf -o /dev/null "http://$READER/readyz" && break; sleep 0.1; done
killed once "${L}_once"
killed twice "${L}_twice" --remember-requests 0
# Single requests, to a server that remembers for five seconds.
serve short --remember-requests 5
python3 "$HERE/once_check.py" first "$STATE" "$L" "$A"
kill -TERM "$PA" 2>/dev/null; wait "$PA" 2>/dev/null
serve short --remember-requests 5
python3 "$HERE/once_check.py" second "$STATE" "$L" "$A" "$READER" "$R/once-check.jsonl"
kill -TERM "$PA" "$PQ" 2>/dev/null; wait "$PA" "$PQ" 2>/dev/null
for name in once twice short; do
  grep -v '^final:' "$R/once.$L.$name.server.log" | grep -ciE 'panic' | sed "s/^/$L panics of the server ($name): /"
done
if tail -n 1 "$R/once-check.jsonl" | grep -q '"same": true' && [[ "$T" == "$ROOT/runs/$L-"* ]]; then
  "$HERE/store_rm.sh" "$T/"
  for workspace in once twice short; do
    for kind in logs traces metrics; do "$S" catalog forget "${L}_$workspace.$kind" > /dev/null 2>&1; done
  done
  rm -f "${STATE:?}"
fi
echo "ONCE-DONE $L $(date -u +%H:%M:%S)"
