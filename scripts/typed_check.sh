#!/usr/bin/env bash
# typed_check.sh <label> [<spans>]
#
# Run ON a node: spans whose attributes are strings, whole numbers, decimals
# and booleans, of the span, of its resource and of its scope
# (`siglake gen-traces --typed-resources`), loaded into a new table on the
# server's defaults: its index holds the attributes of the resource and of
# the scope. SERVE_EXTRA="--index <list>,attributes" has it hold a span's
# own too, so that the questions about those are the index's to answer. Then
#   1. the table counted by DuckDB against what the generator wrote down
#      (verify_traces.py);
#   2. the index of three of its files, and of three a merge made, checked
#      against their rows by code that shares none with siglake: the values
#      that keep their types are among the attributes it lists
#      (verify_index.py);
#   3. the questions of bench/typed-attribute-questions.json, each answered
#      by DuckDB first and then asked of a new reader four times, TURNS
#      turns (2), under the published rule (--keep-no-data) and on the
#      reader's defaults (trace_asks.py).
#
# Result lines: /data/results/typed-check-e2e.jsonl (the load),
# typed-check.jsonl (the count), typed-check-index.jsonl and
# typed-check-asks.jsonl.
set -uo pipefail
cd ~/siglake
L="${1:?a label}"; SPANS="${2:-100000000}"
TURNS="${TURNS:-2}"
R=/data/results
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
P="/data/payloads/typed-traces-$SPANS.zstd.otlp"
SUMMARY="${P%.zstd.otlp}.json"
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
mkdir -p "$R" /data/wal /data/scratch /data/payloads /data/questions
# The table is kept by its own directory.
unset SIGLAKE_CATALOG
[[ -s "$P" && -s "$SUMMARY" ]] || "$S" gen-traces --out "$P" --spans "$SPANS" --encoding zstd --typed-resources --summary "$SUMMARY" 2>&1 | tail -n 1 | cut -c1-300
[[ -s "$P" && -s "$SUMMARY" ]] || { echo "TYPED-CHECK-FAILED no payload file $P"; exit 1; }
echo "TYPED-CHECK $L: $("$S" --version) $(date -u +%H:%M:%S)"
SERVE_BASE="" SETTLE_SECS=45 scripts/e2e.sh "$L" $R/typed-check-e2e.jsonl "--sink $T --wal-dir /data/wal --scratch-dir /data/scratch --shape traces ${SERVE_EXTRA:-}" "--payloads $P --connections 16 --wait-committed --wait-merged --shape traces"
echo "$L $T" >> $R/typed-check-tables.txt
grep -v '^final:' "$R/typed-check-e2e.$L.server.log" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
labelled() {
  L="$L" python3 -c "
import sys, json, os
for line in sys.stdin:
    try:
        d = json.loads(line)
    except ValueError:
        d = {'said': line.strip()[:300]}
    print(json.dumps({'label': os.environ['L'], **d}))"
}
python3 scripts/verify_traces.py "$T" "$SUMMARY" 2>&1 | tail -n 1 | labelled | tee -a $R/typed-check.jsonl | cut -c1-600
for prefix in "" "m-"; do
  # shellcheck disable=SC2086
  python3 scripts/verify_index.py "$T" 3 $prefix 2>&1 | labelled | tee -a $R/typed-check-index.jsonl | cut -c1-500
done
echo "TYPED-CHECK-LOADED $L $(date -u +%H:%M:%S)"
for turn in $(seq 1 "$TURNS"); do
  for mode in meta kept; do
    args=""; [[ $mode == meta ]] && args="--keep-no-data"
    python3 scripts/trace_asks.py "$L-q-$mode-$turn" "$T" "$SUMMARY" --questions bench/typed-attribute-questions.json --truth "/data/questions/$L.typed-truth.json" --tries 4 --server-args="$args" --drop-caches --out $R/typed-check-asks.jsonl > "/data/typed_check.$L.$mode.$turn.out" 2>> "/data/typed_check.$L.err"
    grep -E "DIFFERS|ERROR" "/data/typed_check.$L.$mode.$turn.out" | cut -c1-300
    tail -n 1 "/data/typed_check.$L.$mode.$turn.out" | cut -c1-200
  done
done
echo "TYPED-CHECK-DONE $L $(date -u +%H:%M:%S)"
