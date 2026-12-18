#!/usr/bin/env bash
# many_tables.sh <label> <tables> [minutes]
#
# Very many small tables on one server. Run ON a node with the test catalog
# (scripts/pg_up.sh, /data/pg).
#
#   a server that may have <tables> tables open and makes a table when it
#     is first named, a compactor of the namespace <label> and a reader,
#     each a process of its own, all three with the catalog
#   <tables> connections, each sending log records to a table of its own
#     (<label>.t001 ...), RATE rows a second among them all (150,000) for
#     [minutes] (5)
#
# scripts/many_tables.py watches the three programs and the catalog's
# database every ten seconds, asks the reader of a few of the tables
# meanwhile, counts every table when the load has ended and watches the
# reader follow them all. The line appended to
# /data/results/many-tables.jsonl has "same" true when the counts add up to
# what was acknowledged; the tables are then taken out of the store and the
# catalog again (KEEP=1 leaves them). What the store holds for the tables is
# listed first: objects written is what a table costs in requests. And
# every file every table names is read from the store by DuckDB
# (scripts/files_check.py, a line in /data/results/many-tables-files.jsonl):
# each is to be there under a name of its own with the rows its table says,
# which the counts, made from the tables' lists, do not show.
# SERVE_EXTRA="..." gives the server more settings.
# KILL=1 kills the server halfway through the load and starts it again with
# the same log: how long it is until it says it is ready, with every table
# that had rows left in its log open again, is appended to
# /data/results/many-tables-restart.jsonl. The senders send again what was
# not acknowledged, so a row may be there twice: "nothing_lost" is true
# when no fewer are counted than were acknowledged.
# HEAP_SITES=<bytes> has the server remember where its allocations of at
# least so many bytes were made (SIGLAKE_HEAP_SITES): what it holds near the
# end of the load is kept in many.<label>.heap.txt, which
# scripts/heap_sites.py puts names to.
set -uo pipefail
L="${1:?a label}"; N="${2:?how many tables}"; MIN="${3:-5}"
S="${SIGLAKE_BIN:-/data/target/release/siglake}"; Q="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
[[ -n "${PAYLOAD:-}" || -s /data/payloads/hard-b50.zstd.otlp ]] || PAYLOAD=/data/payloads/hard1b.zstd.otlp   # the hard corpus as the machine has it
export PAYLOAD="${PAYLOAD:-/data/payloads/hard-b50.zstd.otlp}" RATE="${RATE:-150000}" LOAD_SECS="$((MIN * 60))" SERVE_EXTRA="${SERVE_EXTRA:-}"
R=/data/results; mkdir -p "$R" /data/scratch "/data/wal-$L"
HERE="$(cd "$(dirname "$0")" && pwd)"
BUCKET=${SIGLAKE_TEST_BUCKET}
export TABLES_ROOT="s3://$BUCKET/runs/$L-$(date -u +%m%d%H%M)"
for port in 4341 7301 9471; do
  if curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/"; then echo "something answers at port $port already"; exit 1; fi
done
pg_ctl -D /data/pg/data status > /dev/null 2>&1 || { echo "the test catalog is not up (scripts/pg_up.sh)"; exit 1; }
[[ -f "$PAYLOAD" ]] || { echo "no payload at $PAYLOAD (PAYLOAD=<file> names another)"; exit 1; }
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
rm -f "$R"/many."$L".*
NAMES=$(seq -f "$L.t%03g" 1 "$N" | paste -sd,)
"$S" compact --namespace "$L" --name "compact-$L" --find-secs 2 --scratch-dir /data/scratch --listen 127.0.0.1:9471 \
  --stats-log "$R/many.$L.compactor.stats.jsonl" > "$R/many.$L.compactor.log" 2>&1 &
PC=$!
# The server, its statistics in the file named: started a second time, it
# has the same log and store, and adds to what the first said.
serve() {
  # shellcheck disable=SC2086
  env ${HEAP_SITES:+SIGLAKE_HEAP_SITES=$HEAP_SITES} "$S" serve --listen 127.0.0.1:4341 --sink null --tables-root "$TABLES_ROOT" --new-tables --max-tables "$N" --compactor --wal-dir "/data/wal-$L" --scratch-dir /data/scratch $SERVE_EXTRA \
    --stats-log "$R/many.$L.$1.jsonl" >> "$R/many.$L.server.log" 2>&1 &
  echo $! > "$R/many.$L.server.pid"
}
serve stats
for _ in $(seq 300); do curl -sf -o /dev/null http://127.0.0.1:4341/healthz && break; sleep 0.1; done
"$Q" serve --listen 127.0.0.1:7301 --follow-ms 500 > "$R/many.$L.reader.log" 2>&1 &
PQ=$!
for _ in $(seq 300); do curl -sf -o /dev/null http://127.0.0.1:7301/readyz && break; sleep 0.1; done
echo "$L server, compactor and reader ready $(date -u +%H:%M:%S)"
"$S" loadgen --label "$L" --target 127.0.0.1:4341 --server-config="many tables: $N" --out "$R/many.$L.sent.jsonl" --payloads "$PAYLOAD" --connections "$N" --tables "$NAMES" \
  --rows-per-second "$RATE" --seconds "$LOAD_SECS" --request-timeout-secs 30 --retry-failed $([[ -z "${KILL:-}" ]] && echo --wait-committed) > /dev/null 2> "$R/many.$L.loadgen.log" &
PL=$!
if [[ -n "${KILL:-}" ]]; then
  (
    sleep "$((LOAD_SECS / 2))"
    kill -KILL "$(cat "$R/many.$L.server.pid")"
    BEGAN=$(date +%s.%N)
    while curl -s -o /dev/null --max-time 1 http://127.0.0.1:4341/healthz; do sleep 0.05; done
    serve stats-again
    until curl -sf -o /dev/null --max-time 2 http://127.0.0.1:4341/readyz; do sleep 0.05; done
    python3 -c 'import json, sys, time; print(json.dumps({"label": sys.argv[1], "tables": int(sys.argv[2]), "ready_again_in_s": round(time.time() - float(sys.argv[3]), 1)}))' "$L" "$N" "$BEGAN" >> "$R/many-tables-restart.jsonl"
    tail -n 1 "$R/many-tables-restart.jsonl"
  ) &
fi
PIDS="$PC $PQ $PL" SERVER_PID_FILE="$R/many.$L.server.pid" KILL="${KILL:-}" python3 "$HERE/many_tables.py" "$L" "$N" "$R/many-tables.jsonl" > "$R/many.$L.watch.jsonl"
tail -n 1 "$R/many.$L.watch.jsonl" | cut -c1-600
wait "$PL" 2>/dev/null
kill -TERM "$PQ" 2>/dev/null; wait "$PQ" 2>/dev/null
PA=$(cat "$R/many.$L.server.pid")
TOLD=$(date +%s.%N)
kill -TERM "$PA" 2>/dev/null; wait "$PA" 2>/dev/null
while kill -0 "$PA" 2>/dev/null; do sleep 0.1; done
python3 -c 'import json, sys, time; print(json.dumps({"label": sys.argv[1], "tables": int(sys.argv[2]), "server_ended_in_s": round(time.time() - float(sys.argv[3]), 1)}))' "$L" "$N" "$TOLD" >> "$R/many-tables-ended.jsonl"
tail -n 1 "$R/many-tables-ended.jsonl"
kill -TERM "$PC" 2>/dev/null; wait "$PC" 2>/dev/null
echo "$L stopped $(date -u +%H:%M:%S)"
for name in server compactor reader; do
  grep -v '^final:' "$R/many.$L.$name.log" | grep -ciE 'panic|abort|failed|could not' | sed "s/^/$L lines of the $name naming a failure: /"
done
find "/data/wal-$L" -name '*.wal' | wc -l | sed "s/^/$L log segments left: /"
# What the store holds for the tables: by kind of object, and for one table.
aws s3 ls --recursive "$TABLES_ROOT/" | awk '{n += 1; b += $3; k = $4; sub(/.*\//, "", k); sub(/^.*\./, "", k); kinds[k] += 1} END {printf "{\"objects\": %d, \"bytes\": %d", n, b; for (k in kinds) printf ", \"%s\": %d", k, kinds[k]; print "}"}' \
  | sed "s/^/$L in the store: /" | tee "$R/many.$L.store.txt"
# shellcheck disable=SC2046
python3 "$HERE/files_check.py" $(seq -f "$TABLES_ROOT/$L/t%03g" 1 "$N") 2> "$R/many.$L.files.err" \
  | python3 -c 'import json, sys; print(json.dumps({"label": sys.argv[1], **json.loads(sys.stdin.read() or "{}")}))' "$L" | tee -a "$R/many-tables-files.jsonl" | cut -c1-700
if [[ -z "${KEEP:-}" ]] && tail -n 1 "$R/many-tables.jsonl" | grep -F "\"label\": \"$L\"" | grep -q -e '"same": true' -e '"nothing_lost": true' \
  && tail -n 1 "$R/many-tables-files.jsonl" | grep -F "\"label\": \"$L\"" | grep -q '"same": true' && [[ "$TABLES_ROOT" == "s3://$BUCKET/runs/$L-"* ]]; then
  aws s3 rm --recursive --only-show-errors "$TABLES_ROOT/"
  for n in $(seq -f "t%03g" 1 "$N"); do "$S" catalog forget "$L.$n" > /dev/null 2>&1; done
  rm -rf "/data/wal-${L:?}"
fi
echo "MANY-TABLES-DONE $L $(date -u +%H:%M:%S)"
