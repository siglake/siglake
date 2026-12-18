#!/usr/bin/env bash
# typed_loads.sh <stem> <corpus>...
#
# Run ON a node of 16 cores: what keeping the types of attribute values
# costs a load, and what the columns that hold them cost a question. A
# release from before they were kept (RELEASE, which is to be named: the
# published comparison was with 0.1.0-test.5) wrote every
# attribute value as text, in one map of strings for the record, one for its
# resource and one for its scope; this machine's build puts what was sent as
# a whole number, a decimal or a boolean in a map of its type beside each.
#
# For each corpus named, LOADS turns (2): its payload loaded into a new
# table by the release's programs (<stem><c>r<turn>) and by this machine's
# build (<stem><c>t<turn>), on the server's own defaults; which comes first
# changes with the turn. Each table is then counted by DuckDB against what
# its senders were told was taken (the spans against what their generator
# wrote down).
#
#   hippo   Hippodrome's billion log records              (c = p)
#   hard    the hard corpus's billion log records         (c = h)
#   spans   100 million spans whose resources and scopes  (c = s)
#           have numbers and booleans among their attributes
#           (`siglake gen-traces --typed-resources`, made here if it is not)
#
# Then, for the log corpora, the corpus's questions asked of the first
# turn's two tables by this machine's reader, TURNS turns (3), the tables
# turn about, a new reader for each question under the published rule
# (--keep-no-data): each first answer against the corpus's truth. The
# release's table is one made before values kept their types, which this
# reader is to read as it is.
#
# OTHER=<path of a siglake program> adds a third load to each turn
# (<stem><c>h<turn>): the source as it was committed before values kept
# their types, built on a node as this machine's build is, which tells what
# the change costs from what the release's own build differs by.
#
# Result lines: /data/results/typed-loads-e2e.jsonl (the loads),
# typed-loads-verify.jsonl, and the asks in hippo-bench.jsonl and
# hippo-bench-summary.jsonl under labels <label>-q-<turn>.
set -uo pipefail
cd ~/siglake
STEM="${1:?a stem for the labels}"; shift
CORPORA=("$@"); [[ ${#CORPORA[@]} -gt 0 ]] || { echo "TYPED-LOADS-FAILED name a corpus: hippo, hard, spans"; exit 1; }
LOADS="${LOADS:-2}"; TURNS="${TURNS:-3}"; RELEASE="${RELEASE:?the release to compare with, as scripts/release_programs.sh fetches it}"; OTHER="${OTHER:-}"
[[ -z "$OTHER" || -x "$OTHER" ]] || { echo "TYPED-LOADS-FAILED no program $OTHER"; exit 1; }
R=/data/results
mkdir -p "$R" /data/scratch /data/wal /data/payloads
# The tables are kept by their own directories.
unset SIGLAKE_CATALOG
PROGRAMS="$(scripts/release_programs.sh "$RELEASE")" || { echo "TYPED-LOADS-FAILED the programs of $RELEASE could not be fetched"; exit 1; }
RELEASE_BIN="$(sed -E 's/.*SIGLAKE_BIN=([^ ]+).*/\1/' <<< "$PROGRAMS")"
[[ -x "$RELEASE_BIN" ]] || { echo "TYPED-LOADS-FAILED no program $RELEASE_BIN"; exit 1; }
OWN=/data/target/release/siglake
echo "TYPED-LOADS $STEM: $("$RELEASE_BIN" --version); $("$OWN" --version) $(date -u +%H:%M:%S)"
for corpus in "${CORPORA[@]}"; do
  SHAPE=""; ASK="-"; unset OLD_WAIT
  case "$corpus" in
    hippo) C=p; PAYLOAD=/data/payloads/hippo-full.zstd.otlp; ASK="" ;;
    hard) C=h; PAYLOAD=/data/payloads/hard1b.zstd.otlp; ASK="--queries bench/corpus-questions/hard1/queries.json --truth bench/corpus-questions/hard1/truth.json"; export OLD_WAIT=1 ;;
    spans)
      C=s; PAYLOAD=/data/payloads/typed-traces-100000000.zstd.otlp; SHAPE="--shape traces"
      [[ -s "$PAYLOAD" ]] || "$OWN" gen-traces --out "$PAYLOAD" --spans 100000000 --encoding zstd --typed-resources --summary "${PAYLOAD%.zstd.otlp}.json" 2>&1 | tail -n 1 | cut -c1-300
      ;;
    *) echo "TYPED-LOADS-FAILED no corpus $corpus"; exit 1 ;;
  esac
  [[ -r "$PAYLOAD" ]] || { echo "TYPED-LOADS-FAILED no payload file $PAYLOAD"; exit 1; }
  LABELS=(); TABLES=()
  for load in $(seq 1 "$LOADS"); do
    if (( load % 2 == 1 )); then ARMS="r t"; else ARMS="t r"; fi
    if [[ -n "$OTHER" ]]; then
      case $(( load % 3 )) in 1) ARMS="r h t" ;; 2) ARMS="t r h" ;; *) ARMS="h t r" ;; esac
    fi
    for arm in $ARMS; do
      L="$STEM$C$arm$load"
      BIN="$OWN"; [[ "$arm" == r ]] && BIN="$RELEASE_BIN"; [[ "$arm" == h ]] && BIN="$OTHER"
      T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
      SIGLAKE_BIN="$BIN" SERVE_BASE="" SETTLE_SECS=45 scripts/e2e.sh "$L" $R/typed-loads-e2e.jsonl "--sink $T --wal-dir /data/wal --scratch-dir /data/scratch $SHAPE" "--payloads $PAYLOAD --connections 16 --wait-committed --wait-merged $SHAPE"
      echo "$L $T" >> $R/typed-loads-tables.txt
      grep -v '^final:' "$R/typed-loads-e2e.$L.server.log" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
      rows=$(grep "\"label\":\"$L\"" $R/typed-loads-e2e.jsonl | tail -n 1 | python3 -c "import sys, json; print(json.loads(sys.stdin.read())['rows'])")
      [[ -n "$rows" ]] || { echo "TYPED-LOADS-FAILED the load $L left no result line"; exit 1; }
      if [[ "$corpus" == spans ]]; then COUNT=(scripts/verify_traces.py "$T" "${PAYLOAD%.zstd.otlp}.json"); else COUNT=(scripts/verify_table.py "$T" "$rows"); fi
      python3 "${COUNT[@]}" 2>/dev/null | tail -n 1 | L="$L" python3 -c "
import sys, json, os
d = json.loads(sys.stdin.read()); print(json.dumps({'label': os.environ['L'], **d}))" | tee -a $R/typed-loads-verify.jsonl | cut -c1-300
      if (( load == 1 )) && [[ "$arm" != h ]]; then LABELS+=("$L"); TABLES+=("$T"); fi
      echo "TYPED-LOADS-LOADED $L $(date -u +%H:%M:%S)"
    done
  done
  [[ "$ASK" == "-" || "$TURNS" == 0 ]] && continue
  for turn in $(seq 1 "$TURNS"); do
    for k in 0 1; do
      i=$(( (k + turn - 1) % 2 ))
      # shellcheck disable=SC2086
      python3 scripts/hippo_bench.py "${LABELS[$i]}-q-$turn" "${TABLES[$i]}" $ASK --binary /data/target-query/release/siglake-query --rounds 1 --tries 3 --drop-caches --server-args="--keep-no-data" | grep -E "answers match|the most a question held|differ|error" | cut -c1-300
    done
    echo "TYPED-LOADS-TURN $corpus $turn $(date -u +%H:%M:%S)"
  done
done
echo "TYPED-LOADS-DONE $STEM $(date -u +%H:%M:%S)"
