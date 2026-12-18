#!/usr/bin/env bash
# Run ON the node: the whole system on one machine for hours.
#   scripts/soak.sh <label> <minutes>
# With the catalog whose URL is in /data/pg/url, and each a process of its
# own: a server of several tables (it may have seven open), two compactors
# of the namespace <label> that share its tables, and a reader that is told
# no table. For <minutes>:
#   steady   the hard corpus sent over and over to six tables at RATE rows a
#            second (1,500,000) by sixteen connections
#   bursts   9,879,552 rows to one of two more tables in turn, GAP seconds
#            (200) after the one before: the server is at its limit, so each
#            burst's table takes the place of the other's; after every
#            fourth burst the wait is twice as long, so that the table is
#            closed for want of requests first (five minutes)
#   asks     four questions of one steady table every thirty seconds
# The server's and the compactors' counters are written down every second.
# Afterwards the merges are waited for, every table is counted from outside
# by DuckDB and by the reader, and the counts are set beside what the
# senders had acknowledged. scripts/soak_sum.py says how the hours went, by
# stretches of ten minutes. <label> is the namespace: lower-case letters,
# digits and _.
set -uo pipefail
cd ~/siglake
L="$1"; MIN="$2"
R=/data/results
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
Q="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
C=/data/scratch/siglake-compact
P="${PAYLOAD:-/data/payloads/hard1b.zstd.otlp}"
BURST="${BURST:-/data/payloads/hippo-rg0-16.zstd.otlp}"
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
mkdir -p $R /data/scratch "/data/wal-$L"
cp -f "$S" "$C"
rm -f "$R"/soak."$L".*.jsonl "/data/scratch/$L.stop"
echo "$L $T" >> $R/q-tables.txt
STEADY=$(seq -f "$L.t%02g" 1 6 | paste -sd,)
last() { tail -n 1 "$1" 2>/dev/null | python3 -c "import sys, json; print(json.loads(sys.stdin.read() or '{}').get('$2', 0))" 2>/dev/null || echo 0; }

CPIDS=()
for i in 1 2; do
  "$C" compact --namespace "$L" --take old --name "compact-$L-$i" --find-secs 2 --scratch-dir /data/scratch --listen "127.0.0.1:$((9463 + i))" \
    --stats-log "$R/soak.$L.compact$i.stats.jsonl" --jobs 4 --old-jobs 4 > "$R/soak.$L.compact$i.out" 2> "$R/soak.$L.compact$i.log" &
  CPIDS+=($!)
done
"$S" serve --sink null --tables-root "$T" --new-tables --max-tables 7 --compactor --wal-dir "/data/wal-$L" --scratch-dir /data/scratch \
  --stats-log "$R/soak.$L.stats.jsonl" > "$R/soak.$L.server.log" 2>&1 &
SPID=$!
for _ in $(seq 300); do curl -sf -o /dev/null http://127.0.0.1:4318/healthz && break; sleep 0.1; done
"$Q" serve --listen 127.0.0.1:7280 --follow-ms 500 > "$R/soak.$L.reader.log" 2>&1 &
QPID=$!
until curl -sf http://127.0.0.1:7280/readyz > /dev/null; do sleep 0.1; done
echo "started $(date -u +%H:%M:%S) server=$SPID reader=$QPID compactors=${CPIDS[*]}"

"$S" loadgen --label "$L" --server-config="soak: six steady tables" --out "$R/soak.$L.sent.jsonl" --payloads "$P" --connections 16 \
  --seconds "$((MIN * 60))" --rows-per-second "${RATE:-1500000}" --tables "$STEADY" --retry-failed --request-timeout-secs 30 --wait-committed \
  > /dev/null 2> "$R/soak.$L.loadgen.log" &
LPID=$!
(
  n=0
  sleep 60
  while [[ ! -f "/data/scratch/$L.stop" ]]; do
    n=$((n + 1))
    "$S" loadgen --label "$L.burst$n" --server-config="soak: a burst" --out "$R/soak.$L.bursts.jsonl" --payloads "$BURST" --connections 4 \
      --tables "$L.b$((n % 2 + 1))" --retry-failed --request-timeout-secs 30 --wait-committed > /dev/null 2>> "$R/soak.$L.bursts.log"
    wait_s="${GAP:-200}"; (( n % 4 == 0 )) && wait_s=$((wait_s * 2))
    for _ in $(seq "$wait_s"); do [[ -f "/data/scratch/$L.stop" ]] && break; sleep 1; done
  done
) &
BPID=$!
# The table asked of is there once its first rows are committed: the load
# program reads its payload first, for half a minute or more.
(until (( $(last "$R/soak.$L.stats.jsonl" commits) > 0 )); do sleep 1; done; exec python3 scripts/soak_ask.py 7280 "$L.t01" "$QPID" "$R/soak.$L.asks.jsonl" "/data/scratch/$L.stop" 30 > /dev/null 2>> "$R/soak.$L.asks.log") &
APID=$!

wait $LPID; echo "steady load ended rc=$? $(date -u +%H:%M:%S)"
touch "/data/scratch/$L.stop"
wait $BPID $APID
echo "bursts and asks ended $(date -u +%H:%M:%S)"
# Until nothing is being merged and nothing waits, at two looks ten seconds
# apart, or half an hour.
quiet=0; FROM=$(date +%s)
until [[ $quiet -ge 2 || $(( $(date +%s) - FROM )) -ge 1800 ]]; do
  busy=$(( $(last "$R/soak.$L.stats.jsonl" merges_in_flight) + $(last "$R/soak.$L.compact1.stats.jsonl" old_merges_in_flight) + $(last "$R/soak.$L.compact2.stats.jsonl" old_merges_in_flight) \
    + $(last "$R/soak.$L.compact1.stats.jsonl" old_rows_waiting) + $(last "$R/soak.$L.compact2.stats.jsonl" old_rows_waiting) ))
  if [[ "$busy" == 0 ]]; then quiet=$((quiet + 1)); else quiet=0; fi
  sleep 10
done
SETTLED=$(( $(date +%s) - FROM ))
echo "settled after $SETTLED s $(date -u +%H:%M:%S)"
# In the order the reader gives them.
NAMES="b1 b2 $(seq -f "t%02g" 1 6)"
ASK=""
for n in $NAMES; do ASK="$ASK${ASK:+ UNION ALL }SELECT '$n' AS t, count(*) AS n FROM $L.$n"; done
curl -s -X POST -H 'content-type: application/json' --data "$(python3 -c 'import json, sys; print(json.dumps({"query": sys.argv[1]}))' "SELECT t, n FROM ($ASK) ORDER BY t")" \
  http://127.0.0.1:7280/api/v1/sql > "/data/scratch/$L.asked.json" 2> /dev/null
kill -TERM $QPID 2>/dev/null; wait $QPID 2>/dev/null
for pid in "${CPIDS[@]}"; do kill -TERM "$pid" 2>/dev/null; done
for pid in "${CPIDS[@]}"; do wait "$pid" 2>/dev/null; done
kill -TERM $SPID 2>/dev/null; wait $SPID 2>/dev/null
echo "stopped $(date -u +%H:%M:%S)"
grep -v '^final:' "$R/soak.$L.server.log" | grep -ciE 'failed|panic|could not|not closed yet' | sed "s/^/$L server log lines naming a failure: /"
for i in 1 2; do grep -ciE 'failed|panic|could not|stopped work|alone for now' "$R/soak.$L.compact$i.log" | sed "s/^/$L compactor $i log lines naming a failure: /"; done
grep -ciE 'panic|error' "$R/soak.$L.reader.log" | sed "s/^/$L reader log lines naming a failure: /"
find "/data/wal-$L" -name '*.wal' | wc -l | sed "s/^/$L log segments left: /"
COUNTS="/data/scratch/$L.counts.jsonl"; : > "$COUNTS"
for n in $NAMES; do
  META="$("$S" catalog where "$L.$n" | python3 -c 'import sys, json; print(json.loads(sys.stdin.read())["metadata_location"])')"
  python3 scripts/count_rows.py "$T/$L/$n" "$META" 2>/dev/null >> "$COUNTS" || echo "{\"location\": \"$T/$L/$n\", \"rows\": null}" >> "$COUNTS"
done
echo "counted $(date -u +%H:%M:%S)"
python3 scripts/soak_sum.py "$L" "$T" "$R" "$COUNTS" "/data/scratch/$L.asked.json" "$SETTLED" | tee -a $R/soak.jsonl | cut -c1-600
echo "SOAK-DONE $L $(date -u +%H:%M:%S)"
