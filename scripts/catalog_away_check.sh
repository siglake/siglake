#!/usr/bin/env bash
# catalog_away_check.sh <label>
#
# What the programs do while the catalog's database is away. Run ON a node
# with the test catalog (scripts/pg_up.sh, /data/pg), which this check
# stops and starts again: nothing else there may be using it.
#
#   a server of the workspace <label>, a compactor of it and a reader, each
#     a process of its own, all three with the catalog
#   a load of RATE log records a second (200,000) from eight connections,
#     for the whole check: BEFORE seconds with the database (30), AWAY
#     without it (90) and AFTER with it again (60)
#
# scripts/catalog_away_check.py stops the database, looks at the programs
# every five seconds, tries what needs the catalog (a table the reader has
# not found yet, a reader and a server started new, a workspace the server
# has not opened), starts the database again and counts the tables when the
# load has ended. The line appended to /data/results/catalog-away-check.jsonl
# has "same" true when nothing acknowledged is missing or there twice, the
# three processes are the ones that were started, the reader answered for
# the table it knew throughout, and the server committed again once the
# database was back; the tables are then taken out of the store and the
# catalog again. SERVE_EXTRA="..." gives the server more settings
# (--max-uncommitted-mb 4096, to see it full: its requests then wait, and
# with --max-wait-secs are told to send again). TIMEOUT=<seconds> makes the
# sender give a request up after so long and send it again, as a collector
# does: what it gave up and the server took all the same is then in the
# table twice, so "same" is false, and "nothing_lost" says whether every
# row the server took is in a table and none the sender was acknowledged
# is missing. HANG=1 freezes the database where the check otherwise stops
# it: its connections stay open and nothing is answered on them, as behind
# a network that drops what it is sent.
set -uo pipefail
L="${1:?a label}"
export SIGLAKE_BIN="${SIGLAKE_BIN:-/data/target/release/siglake}" SIGLAKE_QUERY_BIN="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
S="$SIGLAKE_BIN"; Q="$SIGLAKE_QUERY_BIN"
[[ -n "${LOGS:-}" || -s /data/payloads/hard-b50.zstd.otlp ]] || LOGS=/data/payloads/hard1b.zstd.otlp   # the hard corpus as the machine has it
LOGS="${LOGS:-/data/payloads/hard-b50.zstd.otlp}"
[[ -s "$LOGS" ]] || { echo "no payload file of log records at $LOGS (docs/benchmarks.md says how one is made)"; exit 1; }
RATE="${RATE:-200000}"
export BEFORE="${BEFORE:-30}" AWAY="${AWAY:-90}" AFTER="${AFTER:-60}"
R=/data/results; mkdir -p "$R" /data/scratch "/data/wal-$L"
HERE="$(cd "$(dirname "$0")" && pwd)"
BUCKET=${SIGLAKE_TEST_BUCKET}
export TABLES_ROOT="s3://$BUCKET/runs/$L-$(date -u +%m%d%H%M)"
A=127.0.0.1:4341; READER=127.0.0.1:7301
for port in 4341 4342 7301 7302 9471; do
  if curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/"; then echo "something answers at port $port already"; exit 1; fi
done
pg_ctl -D /data/pg/data status > /dev/null 2>&1 || { echo "the test catalog is not up (scripts/pg_up.sh)"; exit 1; }
[[ -f "$LOGS" ]] || { echo "no payload at $LOGS (LOGS=<file> names another)"; exit 1; }
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
rm -f "$R"/catalog-away."$L".*
"$S" make-workspace "$L" --tables-root "$TABLES_ROOT" > /dev/null
"$S" make-workspace "${L}b" --tables-root "$TABLES_ROOT" > /dev/null
"$S" compact --namespace "$L" --name "compact-$L" --find-secs 2 --scratch-dir /data/scratch --listen 127.0.0.1:9471 > "$R/catalog-away.$L.compactor.log" 2>&1 &
PC=$!
"$S" serve --listen "$A" --sink null --tables-root "$TABLES_ROOT" --compactor --wal-dir "/data/wal-$L" --scratch-dir /data/scratch ${SERVE_EXTRA:-} \
  --stats-log "$R/catalog-away.$L.stats.jsonl" > "$R/catalog-away.$L.server.log" 2>&1 &
PA=$!
for _ in $(seq 300); do curl -sf -o /dev/null "http://$A/healthz" && break; sleep 0.1; done
"$Q" serve --listen "$READER" --follow-ms 500 > "$R/catalog-away.$L.reader.log" 2>&1 &
PQ=$!
for _ in $(seq 300); do curl -sf -o /dev/null "http://$READER/readyz" && break; sleep 0.1; done
echo "$L server, compactor and reader ready $(date -u +%H:%M:%S)"
# A sender that waits for each answer however long it takes unless
# TIMEOUT says otherwise, as the check counts what was acknowledged, and
# sends again what was refused.
"$S" loadgen --label "$L" --target "$A" --server-config="catalog away check" --out "$R/catalog-away.$L.sent.jsonl" \
  --payloads "$LOGS" --connections 8 --workspaces "$L" --rows-per-second "$RATE" --seconds "$((BEFORE + AWAY + AFTER + 10))" \
  --request-timeout-secs "${TIMEOUT:-0}" --retry-failed --wait-committed > /dev/null 2> "$R/catalog-away.$L.loadgen.log" &
PL=$!
PIDS="$PA $PC $PQ" python3 "$HERE/catalog_away_check.py" "$L" "$A" "$READER" "$RATE" "$R/catalog-away-check.jsonl"
# The database is to be up when the check leaves, whatever became of it,
# and before the sender is waited for: it waits for what it sent to be
# committed.
pkill -CONT -x postgres 2>/dev/null
pg_ctl -D /data/pg/data status > /dev/null 2>&1 || "$HERE/pg_up.sh" > /dev/null 2>&1
wait "$PL" 2>/dev/null
pkill -TERM -f "[s]erve --listen 127.0.0.1:(7302|4342)" 2>/dev/null
kill -TERM "$PQ" "$PA" 2>/dev/null; wait "$PQ" "$PA" 2>/dev/null
kill -TERM "$PC" 2>/dev/null; wait "$PC" 2>/dev/null
for name in server compactor reader; do
  grep -v '^final:' "$R/catalog-away.$L.$name.log" | grep -ciE 'panic|abort' | sed "s/^/$L lines of the $name naming a panic or an abort: /"
done
# Every file the table of log records names is read from the store by
# DuckDB (scripts/files_check.py, a line in
# /data/results/catalog-away-files.jsonl): each is to be there under a name
# of its own with the rows the table says, which the reader's count, made
# from the table's list, does not show.
python3 "$HERE/files_check.py" "$TABLES_ROOT/$L/logs" 2> "$R/catalog-away.$L.files.err" \
  | python3 -c 'import json, sys; print(json.dumps({"label": sys.argv[1], **json.loads(sys.stdin.read() or "{}")}))' "$L" | tee -a "$R/catalog-away-files.jsonl" | cut -c1-700
if tail -n 1 "$R/catalog-away-check.jsonl" | grep -F "\"label\": \"$L\"" | grep -qE '"(same|nothing_lost)": true' \
  && tail -n 1 "$R/catalog-away-files.jsonl" | grep -F "\"label\": \"$L\"" | grep -q '"same": true' && [[ "$TABLES_ROOT" == "s3://$BUCKET/runs/$L-"* ]]; then
  aws s3 rm --recursive --only-show-errors "$TABLES_ROOT/"
  for n in logs traces metrics; do "$S" catalog forget "$L.$n" > /dev/null 2>&1; "$S" catalog forget "${L}b.$n" > /dev/null 2>&1; done
fi
echo "CATALOG-AWAY-DONE $L $(date -u +%H:%M:%S)"
