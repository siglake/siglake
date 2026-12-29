#!/usr/bin/env bash
# Run ON the node: a table's own retention, and the counters a table has to
# itself, on a server with a compactor and a reader beside it.
#   scripts/table_settings_check.sh <label>
# <label> is the workspace. Its three tables are made to keep their rows an
# hour; a table `keep` is told to keep its rows for ever, and a table `told`
# says nothing. The compactor that keeps them all is told a day. Rows a year
# old (the hard corpus as it is) go to logs, keep and told: they are to leave
# logs (its own hour) and told (the compactor's day) and stay in keep. Spans
# of now (--times-now) then go to traces, which keeps an hour too, and are to
# stay. Then keep is told an hour while everything runs, and its rows are to
# leave. At the end the server's counters a table are set beside what each
# sender was acknowledged. With the catalog whose URL is in /data/pg/url.
# A server that is merging rows which the compactor lets go for their age
# gives that merge up and says so; those lines are counted apart.
set -uo pipefail
cd ~/siglake
L="${1:?a label}"
R=/data/results
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
C=/data/scratch/siglake-compact
[[ -n "${LOGS:-}" || -s /data/payloads/hard-b50.zstd.otlp ]] || LOGS=/data/payloads/hard1b.zstd.otlp   # the hard corpus as the machine has it
P="${LOGS:-/data/payloads/hard-b50.zstd.otlp}"
[[ -s "$P" ]] || { echo "no payload file of log records at $P (docs/benchmarks.md says how one is made)"; exit 1; }
PT="${SPANS:-/data/payloads/kinds-traces-20000000.zstd.otlp}"
ROWS="${ROWS:-2000000}"
# Where the tables go: the test bucket in S3, or the store SIGLAKE_TEST_ROOT names (gs://bucket).
ROOT="${SIGLAKE_TEST_ROOT:-s3://${SIGLAKE_TEST_BUCKET:-}}"
T="$ROOT/runs/$L-$(date -u +%m%d%H%M)"
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
mkdir -p $R /data/scratch "/data/wal-$L"
pkill -x siglake 2>/dev/null; pkill -x siglake-compact 2>/dev/null; sleep 0.5
cp -f "$S" "$C"
rm -f ${R:?}/settings.${L:?}.*
MADE="$("$S" create-workspace "$L" --tables-root "$T" --retention-secs 3600 | tr '\n' ' ')"
"$S" create-table "$L.keep" --tables-root "$T" > /dev/null
"$S" create-table "$L.told" --tables-root "$T" > /dev/null
KEEP="$("$S" retention "$L.keep" --tables-root "$T" --forever)"
TOLD="$("$S" retention "$L.told" --tables-root "$T")"
echo "$L $T" >> $R/q-tables.txt
"$S" ingest --listen 127.0.0.1:4322 --sink null --tables-root "$T" --compactor --wal-dir "/data/wal-$L" --scratch-dir /data/scratch \
  --stats-log "$R/settings.$L.stats.jsonl" > "$R/settings.$L.server.log" 2>&1 &
SPID=$!
"$C" compact --namespace "$L" --take old --name "compact-$L" --find-secs 2 --scratch-dir /data/scratch --listen 127.0.0.1:9192 \
  --retention-secs 86400 --upkeep-interval-secs 5 > "$R/settings.$L.compactor.out" 2> "$R/settings.$L.compactor.log" < /dev/null &
CPID=$!
for _ in $(seq 300); do curl -sf -o /dev/null http://127.0.0.1:4322/healthz && break; sleep 0.1; done
"$S" query --listen 127.0.0.1:7291 --follow-ms 500 > "$R/settings.$L.reader.log" 2>&1 &
QPID=$!
until curl -sf http://127.0.0.1:7291/readyz > /dev/null; do sleep 0.1; done
# send <table> <payload file> [more for the load generator]
send() {
  local table="$1" payload="$2"; shift 2
  "$S" loadgen --label "$L-$table" --target 127.0.0.1:4322 --server-config="a table's own settings" --out "$R/settings.$L.$table.sent.jsonl" --payloads "$payload" \
    --connections 4 --max-rows "$ROWS" --tables "$L.$table" --wait-committed "$@" > /dev/null 2>> "$R/settings.$L.loadgen.log"
}
rows() {
  curl -s -X POST -H 'content-type: application/json' --data "{\"query\": \"SELECT count(*) AS n FROM $L.$1\"}" http://127.0.0.1:7291/api/v1/sql \
    | python3 -c 'import sys, json; print(json.loads(sys.stdin.read())["rows"][0]["n"])' 2>/dev/null || echo "?"
}
# until <table> <rows wanted> <seconds at most>: the seconds it took, or "never".
until_rows() {
  local from; from=$(date +%s.%N)
  for _ in $(seq $(( $3 * 2 ))); do
    [[ "$(rows "$1")" == "$2" ]] && { python3 -c "import time, sys; print(round(time.time() - float(sys.argv[1]), 1))" "$from"; return; }
    sleep 0.5
  done
  echo never
}
acked() { tail -n 1 "$R/settings.$L.$1.sent.jsonl" | python3 -c 'import sys, json; print(json.loads(sys.stdin.read())["rows"])'; }

send logs "$P"; OLD_LOGS=$(acked logs)
send keep "$P"; OLD_KEEP=$(acked keep)
send told "$P"; OLD_TOLD=$(acked told)
LOGS_GONE=$(until_rows logs 0 180)
TOLD_GONE=$(until_rows told 0 180)
KEEP_STAYS=$(rows keep)
send traces "$PT" --shape traces --times-now; NOW_SPANS=$(acked traces)
SPANS_SEEN=$(until_rows traces "$NOW_SPANS" 60)
# Three more looks of the compactor, and the spans of now are still there.
sleep 16
SPANS_STAY=$(rows traces)
KEEP_BEFORE=$(rows keep)
CHANGED="$("$S" retention "$L.keep" --tables-root "$T" --retention-secs 3600)"
KEEP_GONE=$(until_rows keep 0 240)
COUNTERS="$(curl -s http://127.0.0.1:4322/metrics | grep '^siglake_table_records_in' | tr '\n' ' ')"
RETENTION="$(curl -s http://127.0.0.1:9192/metrics | grep -E '^siglake_retention_(rows|commits)' | tr '\n' ' ')"
kill -TERM $QPID 2>/dev/null; wait $QPID 2>/dev/null
kill -TERM $SPID; wait $SPID 2>/dev/null
kill -TERM $CPID; wait $CPID 2>/dev/null
GIVEN_UP=$(grep -c "could not take their sources' place" "$R/settings.$L.server.log")
grep -v '^final:' "$R/settings.$L.server.log" | grep -v "could not take their sources' place" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
grep -ciE 'failed|panic|could not' "$R/settings.$L.compactor.log" | sed "s/^/$L compactor log lines naming a failure: /"
rm -rf "/data/wal-${L:?}"
python3 - "$L" "$T" "$MADE" "$KEEP" "$TOLD" "$CHANGED" "$COUNTERS" "$RETENTION" \
  "$OLD_LOGS" "$OLD_KEEP" "$OLD_TOLD" "$NOW_SPANS" "$LOGS_GONE" "$TOLD_GONE" "$KEEP_STAYS" "$SPANS_SEEN" "$SPANS_STAY" "$KEEP_BEFORE" "$KEEP_GONE" "$GIVEN_UP" <<'PY' | tee -a $R/table-settings-check.jsonl
import json, re, sys
label, root, made, keep, told, changed, counters, retention = sys.argv[1:9]
old_logs, old_keep, old_told, now_spans = (int(v) for v in sys.argv[9:13])
logs_gone, told_gone, keep_stays, spans_seen, spans_stay, keep_before, keep_gone, given_up = sys.argv[13:21]
made = [json.loads(m) for m in made.replace("} {", "}\n{").splitlines() if m.strip()]
counted = {m.group(1): int(float(m.group(2))) for m in re.finditer(r'table="(\w+)"\} (\S+)', counters)}
want = {"logs": old_logs, "keep": old_keep, "told": old_told, "traces": now_spans}
out = {
    "label": label, "root": root,
    "made_to_keep_seconds": {m["table"]: m["retention_seconds"] for m in made},
    "keep_says": json.loads(keep)["retention_seconds"], "told_says": json.loads(told)["retention_seconds"],
    "rows_a_year_old_sent": {"logs": old_logs, "keep": old_keep, "told": old_told},
    "seconds_until_gone": {"logs_by_its_own_hour": logs_gone, "told_by_the_compactors_day": told_gone},
    "keep_rows_meanwhile": keep_stays,
    "spans_of_now_sent_to_traces": now_spans, "seconds_until_the_reader_had_them": spans_seen, "traces_rows_three_looks_later": spans_stay,
    "merges_the_server_gave_up_for_rows_let_go": int(given_up),
    "keep_rows_before_it_was_told_an_hour": keep_before, "keep_told": json.loads(changed), "seconds_until_keeps_rows_were_gone": keep_gone,
    "counters_a_table": counted, "acknowledged_a_table": want, "compactor": retention.split(),
}
out["same"] = (
    all(m["retention_seconds"] == 3600 for m in made) and out["keep_says"] == 0 and out["told_says"] is None
    and "never" not in (logs_gone, told_gone, spans_seen, keep_gone)
    and keep_stays == str(old_keep) == keep_before and spans_stay == str(now_spans)
    and out["keep_told"]["retention_seconds"] == 3600 and out["keep_told"]["changed"] is True
    and all(counted.get(k) == v for k, v in want.items())
)
print(json.dumps(out))
PY
echo "SETTINGS-CHECK-DONE $L $(date -u +%H:%M:%S)"
