#!/usr/bin/env bash
# otlp_contract_check.sh <label>
#
# What the OTLP endpoints promise (docs/otlp-endpoint.md), sent to the
# program itself. Run ON a node with the test catalog (/data/pg/url):
#
#   a server of the workspace <label> and the table <label>.audit, with
#     tokens, on its defaults
#   a server of one table of logs with no catalog, held to 1 MiB a body,
#     2 MiB decompressed, 1 MiB a gRPC message and 3,000 rows a request
#   a reader of the catalog's tables and one of the one table, to count
#     what the tables hold
#
# scripts/otlp_contract_check.py sends every kind of request the page names
# and looks at each answer. Then a hundred thousand rows are acknowledged
# one request after another and the first server is killed (SIGKILL) the
# moment the last is; it is started again on its log, twenty of the requests
# it had acknowledged are sent to it again, and every table is to hold
# exactly what was acknowledged for it, once. The line appended to
# /data/results/otlp-contract-check.jsonl has "same" true when everything
# was as written; the tables are then taken out of the store and the
# catalog again.
set -uo pipefail
L="${1:?a label}"
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
R=/data/results; mkdir -p "$R" /data/scratch "/data/wal-$L" "/data/wal-$L-one"
HERE="$(cd "$(dirname "$0")" && pwd)"
# Where the tables go: the test bucket in S3, or the store SIGLAKE_TEST_ROOT names (gs://bucket).
ROOT="${SIGLAKE_TEST_ROOT:-s3://${SIGLAKE_TEST_BUCKET:-}}"
T="$ROOT/runs/$L-$(date -u +%m%d%H%M)"
ONE="$ROOT/runs/$L-one-$(date -u +%m%d%H%M)"
A=127.0.0.1:4331; B=127.0.0.1:4332; READER=127.0.0.1:7298; ONE_READER=127.0.0.1:7299
for port in 4331 4332 7298 7299; do
  if curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/"; then echo "something answers at port $port already"; exit 1; fi
done
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
F="/data/scratch/$L.tokens.json"; STATE="/data/scratch/$L.otlp-state.json"
rm -f "${STATE:?}" "${R:?}"/otlpc."${L:?}".*
cat > "$F" <<JSON
{"tokens": [
  {"name": "send", "token": "send-$L", "send": ["$L"]},
  {"name": "other", "token": "other-$L", "send": ["other_$L"]},
  {"name": "all", "token": "all-$L", "send": ["*"], "ask": ["*"]}
]}
JSON
"$S" create-workspace "$L" --tables-root "$T" > /dev/null
"$S" create-table "$L.audit" --tables-root "$T" > /dev/null
serve() { "$S" ingest --listen "$A" --sink null --tables-root "$T" --tokens "$F" --wal-dir "/data/wal-$L" --scratch-dir /data/scratch >> "$R/otlpc.$L.server.log" 2>&1 & }
serve; PA=$!
env -u SIGLAKE_CATALOG "$S" ingest --listen "$B" --sink "$ONE" --wal-dir "/data/wal-$L-one" --scratch-dir /data/scratch \
  --max-body-mb 1 --max-decompressed-mb 2 --max-grpc-message-mb 1 --max-request-rows 3000 > "$R/otlpc.$L.one.log" 2>&1 &
PB=$!
for _ in $(seq 300); do
  if curl -sf -o /dev/null "http://$A/healthz" && curl -sf -o /dev/null "http://$B/healthz"; then break; fi
  sleep 0.1
done
echo "$L servers ready $(date -u +%H:%M:%S)"
python3 "$HERE/otlp_contract_check.py" contract "$STATE" "$L" "$A" "$B"
# The one table is read by its location, so it has to be there before the reader starts.
for _ in $(seq 60); do
  [[ "$(curl -s "http://$B/stats" | python3 -c 'import sys, json; d = json.load(sys.stdin); print(int(d.get("rows_committed", 0) >= d.get("records_in", 1)))' 2>/dev/null)" == 1 ]] && break
  sleep 0.5
done
"$S" query --listen "$READER" --follow-ms 500 > "$R/otlpc.$L.reader.log" 2>&1 &
PQ=$!
# A table kept by its own directory is read by a reader that is given no catalog.
env -u SIGLAKE_CATALOG "$S" query --listen "$ONE_READER" --table "one=$ONE" --follow-ms 500 > "$R/otlpc.$L.one-reader.log" 2>&1 &
PO=$!
for _ in $(seq 300); do
  if curl -sf -o /dev/null "http://$READER/readyz" && curl -sf -o /dev/null "http://$ONE_READER/readyz"; then break; fi
  sleep 0.1
done
python3 "$HERE/otlp_contract_check.py" burst "$STATE" "$L" "$A"
kill -KILL "$PA"; wait "$PA" 2>/dev/null
echo "$L server killed $(date -u +%H:%M:%S.%N | cut -c1-12), log segments left: $(find "/data/wal-$L" -name '*.wal' | wc -l)"
serve; PA=$!
for _ in $(seq 300); do curl -sf -o /dev/null "http://$A/healthz" && break; sleep 0.1; done
# What it had acknowledged, sent again: not taken twice, which the count then shows.
python3 "$HERE/otlp_contract_check.py" again "$STATE" "$L" "$A"
python3 "$HERE/otlp_contract_check.py" count "$STATE" "$L" "$READER" "$ONE_READER" "$R/otlp-contract-check.jsonl"
kill -TERM "$PQ" "$PO" "$PA" "$PB" 2>/dev/null; wait "$PQ" "$PO" "$PA" "$PB" 2>/dev/null
grep -v '^final:' "$R/otlpc.$L.server.log" | grep -ciE 'panic' | sed "s/^/$L panics of the server: /"
if tail -n 1 "$R/otlp-contract-check.jsonl" | grep -q '"same": true' && [[ "$T" == "$ROOT/runs/$L-"* && "$ONE" == "$ROOT/runs/$L-one-"* ]]; then
  "$HERE/store_rm.sh" "$T/"
  "$HERE/store_rm.sh" "$ONE/"
  for n in logs traces metrics audit; do "$S" catalog forget "$L.$n" > /dev/null 2>&1; done
  rm -f "${F:?}" "${STATE:?}"
fi
echo "OTLP-CONTRACT-DONE $L $(date -u +%H:%M:%S)"
