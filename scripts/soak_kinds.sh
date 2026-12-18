#!/usr/bin/env bash
# Run ON the node: the whole system on one machine for hours, taking log
# records, spans and metric data points at once.
#   scripts/soak_kinds.sh <label> <minutes>
# <label> is the workspace (a namespace: lower-case letters, digits, _),
# whose three tables `siglake make-workspace` makes first. With the catalog
# whose URL is in /data/pg/url, and each a process of its own: one server as
# it is by default, which leaves the old merges to others; two compactors of
# the workspace that share its tables; a reader that is told no table. For
# <minutes>:
#   senders  three, one a kind, each naming the workspace alone (the header
#            siglake-workspace) and held to a rate: RATE_LOGS log records a
#            second of the hard corpus (500,000), RATE_SPANS spans (250,000),
#            RATE_POINTS data points (500,000). Every request's times are
#            moved to the moment it is sent (--times-now) and left within
#            WITHIN_SECS seconds of it (10), so the tables fill as they
#            would from live telemetry: rows arrive about in the order of
#            their times, the newest are of now, and a run over midnight UTC
#            goes on into a new day of each table. WITHIN_SECS=none leaves a
#            request's times as far apart as the payload file has them: the
#            hard corpus's requests hold rows of weeks, so every file of a
#            day then has rows from its midnight on, and a question for the
#            latest rows looks into all of them (the day of 16 December).
#   asks     every thirty seconds of each table: its rows, the rows of the
#            last five minutes and how old the newest is, the latest 25, and
#            questions of the kind (scripts/soak_ask.py)
# The programs are the machine's own build, or a release's as the release
# stored them: eval "$(scripts/release_programs.sh <version>)" first.
# The server's and the compactors' counters are written down every second.
# Afterwards the merges are waited for, every table is counted from outside
# by DuckDB and by the reader, and the counts are set beside what each
# sender was acknowledged. scripts/soak_kinds_sum.py says how the hours
# went, by stretches of EVERY minutes (30).
set -uo pipefail
cd ~/siglake
L="$1"; MIN="$2"
R=/data/results
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
Q="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
# The same program under a name of its own, to be stopped by.
C=/data/scratch/siglake-compact
PL="${LOGS:-/data/payloads/hard1b.zstd.otlp}"
PT="/data/payloads/kinds-traces-${SPANS:=20000000}.zstd.otlp"
PM="/data/payloads/kinds-metrics-${POINTS:=50000000}.zstd.otlp"
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
mkdir -p $R /data/scratch /data/payloads "/data/wal-$L"
[ -s "$PT" ] || "$S" gen-traces --out "$PT" --spans "$SPANS" --encoding zstd --summary "${PT%.zstd.otlp}.json" 2>&1 | tail -n 1 | cut -c1-300
[ -s "$PM" ] || "$S" gen-metrics --out "$PM" --points "$POINTS" --encoding zstd --summary "${PM%.zstd.otlp}.json" 2>&1 | tail -n 1 | cut -c1-300
cp -f "$S" "$C"
rm -f "$R"/soak."$L".* "/data/scratch/$L.stop"
echo "made: $("$S" make-workspace "$L" --tables-root "$T" | tr '\n' ' ' | cut -c1-600)"
echo "$L $T" >> $R/q-tables.txt
last() { tail -n 1 "$1" 2>/dev/null | python3 -c "import sys, json; print(json.loads(sys.stdin.read() or '{}').get('$2', 0))" 2>/dev/null || echo 0; }

CPIDS=()
for i in 1 2; do
  "$C" compact --namespace "$L" --take old --name "compact-$L-$i" --find-secs 2 --scratch-dir /data/scratch --listen "127.0.0.1:$((9463 + i))" \
    --stats-log "$R/soak.$L.compact$i.stats.jsonl" --jobs 4 --old-jobs 4 > "$R/soak.$L.compact$i.out" 2> "$R/soak.$L.compact$i.log" &
  CPIDS+=($!)
done
"$S" serve --sink null --tables-root "$T" --compactor --wal-dir "/data/wal-$L" --scratch-dir /data/scratch \
  --stats-log "$R/soak.$L.stats.jsonl" > "$R/soak.$L.server.log" 2>&1 &
SPID=$!
for _ in $(seq 300); do curl -sf -o /dev/null http://127.0.0.1:4318/healthz && break; sleep 0.1; done
"$Q" serve --listen 127.0.0.1:7280 --follow-ms 500 > "$R/soak.$L.reader.log" 2>&1 &
QPID=$!
until curl -sf http://127.0.0.1:7280/readyz > /dev/null; do sleep 0.1; done
echo "started $(date -u +%H:%M:%S) server=$SPID reader=$QPID compactors=${CPIDS[*]}"

SENDERS=(); ASKERS=()
WITHIN=(); [[ "${WITHIN_SECS:=10}" == none ]] || WITHIN=(--times-within-secs "$WITHIN_SECS")
for kind in "logs=otel=$PL=${RATE_LOGS:-500000}=16" "traces=traces=$PT=${RATE_SPANS:-250000}=8" "metrics=metrics=$PM=${RATE_POINTS:-500000}=8"; do
  IFS='=' read -r table shape payload rate connections <<< "$kind"
  "$S" loadgen --label "$L-$table" --server-config="soak: three kinds" --out "$R/soak.$L.$table.sent.jsonl" --payloads "$payload" --shape "$shape" \
    --connections "$connections" --seconds "$((MIN * 60))" --rows-per-second "$rate" --workspaces "$L" --times-now "${WITHIN[@]}" --retry-failed --request-timeout-secs 30 --wait-committed \
    > /dev/null 2> "$R/soak.$L.$table.loadgen.log" &
  SENDERS+=($!)
  (sleep 30; exec python3 scripts/soak_ask.py 7280 "$L.$table" "$QPID" "$R/soak.$L.$table.asks.jsonl" "/data/scratch/$L.stop" 30 "$table" > /dev/null 2>> "$R/soak.$L.asks.log") &
  ASKERS+=($!)
done

RC=0
for pid in "${SENDERS[@]}"; do wait "$pid" || RC=$?; done
echo "senders ended rc=$RC $(date -u +%H:%M:%S)"
touch "/data/scratch/$L.stop"
wait "${ASKERS[@]}"
echo "asks ended $(date -u +%H:%M:%S)"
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
# In the order the tables are counted below.
NAMES="logs traces metrics"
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
python3 scripts/soak_kinds_sum.py "$L" "$T" "$R" "$COUNTS" "/data/scratch/$L.asked.json" "$SETTLED" "${EVERY:-30}" | tee -a $R/soak-kinds.jsonl | cut -c1-900
echo "SOAK-KINDS-DONE $L $(date -u +%H:%M:%S)"
