#!/usr/bin/env bash
# json_bench.sh <stem>
#
# Run ON a node of 16 cores with this source built: what a server does with
# OTLP sent as JSON, beside the same requests sent as protobuf.
#
#   1. Each payload file of PAYLOADS ("<letter>:<shape>:<file>" each; by
#      default the hard corpus's billion rows of logs) is written again as
#      JSON beside it (<name>.json.otlp for <name>.otlp) by
#      `siglake payload-json`, unless that is there: a line of
#      /data/results/json-bench-payloads.jsonl, which says how large the
#      requests are each way and how many did not come back as the request
#      they were written from.
#   2. LOADS turns (2) of each payload: its requests as protobuf and as
#      JSON, turn about, through a server on its defaults into a new table
#      each (<stem><letter>p<n> and <stem><letter>j<n>); each table counted
#      by DuckDB.
#   3. With QUESTIONS=1, the hard corpus's 57 questions asked of the first
#      table of logs loaded as JSON, each answer compared with the truth
#      (SIGLAKE_QUERY_BIN, or this machine's build of the reader).
#
# Loads are lines of /data/results/json-bench-e2e.jsonl, where "form" says
# which and otlp_bytes is of the requests as they were sent; counts are
# lines of json-bench-verify.jsonl.
set -uo pipefail
STEM="${1:?a stem for the labels}"
LOADS="${LOADS:-2}"; PAYLOADS="${PAYLOADS:-l:otel:/data/payloads/hard1b.zstd.otlp}"
# FORMS="j" loads as JSON alone, "p" as protobuf alone.
FORMS="${FORMS:-p j}"
cd ~/siglake
R=/data/results
mkdir -p "$R" /data/scratch /data/wal
unset SIGLAKE_CATALOG
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
[[ -x "$S" ]] || { echo "JSON-BENCH-FAILED no program at $S"; exit 1; }
echo "JSON-BENCH $STEM: $("$S" --version) $(date -u +%H:%M:%S)"
export OLD_WAIT=1
FIRST_JSON=""
for payload in $PAYLOADS; do
  letter="${payload%%:*}"; rest="${payload#*:}"; shape="${rest%%:*}"; P="${rest#*:}"
  [[ -r "$P" ]] || { echo "JSON-BENCH-FAILED no payload file $P"; exit 1; }
  J="${P%.otlp}.json.otlp"
  if [[ ! -s "$J" ]]; then
    W="$R/json-bench-payload.$STEM.$letter"
    "$S" payload-json --payloads "$P" --out "$J.part" --shape "$shape" --threads 16 > "$W.json" 2> "$W.err" && mv "$J.part" "$J" \
      || { echo "JSON-BENCH-FAILED $P was not written as JSON: $(tail -n 1 "$W.err" | cut -c1-200)"; exit 1; }
    STEM="$STEM" P="$P" python3 -c "
import sys, json, os
d = json.loads(open(sys.argv[1]).read()); print(json.dumps({'label': os.environ['STEM'], 'payloads': os.environ['P'], **d}))" "$W.json" | tee -a $R/json-bench-payloads.jsonl | cut -c1-400
  fi
  echo "JSON-BENCH-PAYLOAD $letter $(date -u +%H:%M:%S)"
  SHAPE=""; [[ "$shape" == otel ]] || SHAPE="--shape $shape"
  for load in $(seq 1 "$LOADS"); do
    if (( load % 2 == 1 )); then ARMS="p j"; else ARMS="j p"; fi
    [[ "$FORMS" == "p j" ]] || ARMS="$FORMS"
    for arm in $ARMS; do
      L="$STEM$letter$arm$load"
      F="$P"; [[ "$arm" == j ]] && F="$J"
      T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
      SIGLAKE_BIN="$S" SERVE_BASE="" SETTLE_SECS=45 scripts/e2e.sh "$L" $R/json-bench-e2e.jsonl "--sink $T --wal-dir /data/wal --scratch-dir /data/scratch $SHAPE" "--payloads $F --connections 16 --wait-committed --wait-merged $SHAPE"
      echo "$L $T" >> $R/json-bench-tables.txt
      rows=$(grep "\"label\":\"$L\"" $R/json-bench-e2e.jsonl | tail -n 1 | python3 -c "import sys, json; print(json.loads(sys.stdin.read())['rows'])")
      [[ -n "$rows" ]] || { echo "JSON-BENCH-FAILED the load $L left no result line"; exit 1; }
      # Logs are counted; spans and data points are held to what their generator wrote down beside the payload file.
      SUMMARY="${P%.otlp}"; SUMMARY="${SUMMARY%.zstd}.json"
      case "$shape" in
        traces) CHECK="scripts/verify_traces.py $T $SUMMARY" ;;
        metrics) CHECK="scripts/verify_metrics.py $T $SUMMARY" ;;
        *) CHECK="scripts/verify_table.py $T $rows" ;;
      esac
      # shellcheck disable=SC2086
      python3 $CHECK 2>/dev/null | tail -n 1 | L="$L" python3 -c "
import sys, json, os
d = json.loads(sys.stdin.read()); print(json.dumps({'label': os.environ['L'], **d}))" | tee -a $R/json-bench-verify.jsonl | cut -c1-200
      [[ -z "$FIRST_JSON" && "$arm" == j && "$shape" == otel ]] && FIRST_JSON="$T"
      echo "JSON-BENCH-LOADED $L $(date -u +%H:%M:%S)"
    done
  done
done
if [[ -n "${QUESTIONS:-}" && -n "$FIRST_JSON" ]]; then
  Q="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
  python3 scripts/hippo_bench.py "$STEM-asked" "$FIRST_JSON" --queries bench/corpus-questions/hard1/queries.json --truth bench/corpus-questions/hard1/truth.json --binary "$Q" --rounds 1 --tries 3 | grep -E "answers match|differ|error" | cut -c1-200
fi
echo "JSON-BENCH-DONE $STEM $(date -u +%H:%M:%S)"
