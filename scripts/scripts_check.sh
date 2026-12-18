#!/usr/bin/env bash
# scripts_check.sh <stem> [<documents, default 200000000>]
#
# Run ON a node of 16 cores: words of letters and digits of any script, on a
# corpus whose every row has text that is not ASCII, against a release whose
# words were of ASCII letters and digits alone (RELEASE, which is to be
# named: the published comparison was with 0.1.0-test.6).
#
# 1. The corpus, made once and kept: its documents
#    (scripts/gen_scripts_corpus.py, thirteen languages), its payload file
#    (`siglake prep-ndjson`) and its questions, with their answers counted
#    from the documents by code that shares none with siglake
#    (scripts/scripts_truth.py, /data/questions/scripts-<documents>).
# 2. The index, checked: the payload's first SMALL rows (2,000,000) loaded
#    by this machine's build (<stem>s), and the index of three files as they
#    were written and of three a merge made checked against their rows by
#    Unicode's own tables (scripts/verify_index.py).
# 3. LOADS turns (2): the payload loaded into a new table by the release's
#    programs (<stem>r<turn>) and by this machine's build (<stem>t<turn>),
#    on the server's own defaults; which comes first changes with the turn.
#    Each table is counted by DuckDB against what its senders were told was
#    taken.
# 4. The questions, TURNS turns (3), of this build's first table by this
#    build's reader, a new reader for each question under the published
#    rule (--keep-no-data): each first answer against the documents'. And
#    once of the release's first table by the release's reader: what a
#    release whose words were ASCII answers.
#
# Result lines: /data/results/scripts-check-e2e.jsonl (the loads),
# scripts-check-verify.jsonl, scripts-check-index.jsonl, and the asks in
# hippo-bench.jsonl and hippo-bench-summary.jsonl under labels
# <label>-q-<turn>.
set -uo pipefail
cd ~/siglake
STEM="${1:?a stem for the labels}"; DOCS="${2:-200000000}"
LOADS="${LOADS:-2}"; TURNS="${TURNS:-3}"; SMALL="${SMALL:-2000000}"; RELEASE="${RELEASE:?the release to compare with, as scripts/release_programs.sh fetches it}"
R=/data/results
OWN=/data/target/release/siglake
SOURCE="/data/corpus/scripts-$DOCS"
PAYLOAD="/data/payloads/scripts-$DOCS.zstd.otlp"
Q="/data/questions/scripts-$DOCS"
mkdir -p "$R" /data/scratch /data/wal /data/payloads /data/questions
# The tables are kept by their own directories.
unset SIGLAKE_CATALOG
PROGRAMS="$(scripts/release_programs.sh "$RELEASE")" || { echo "SCRIPTS-CHECK-FAILED the programs of $RELEASE could not be fetched"; exit 1; }
RELEASE_BIN="$(sed -E 's/.*SIGLAKE_BIN=([^ ]+).*/\1/' <<< "$PROGRAMS")"
RELEASE_READER="$(sed -E 's/.*SIGLAKE_QUERY_BIN=([^ ]+).*/\1/' <<< "$PROGRAMS")"
[[ -x "$RELEASE_BIN" && -x "$RELEASE_READER" ]] || { echo "SCRIPTS-CHECK-FAILED no programs of $RELEASE"; exit 1; }
echo "SCRIPTS-CHECK $STEM: $("$RELEASE_BIN" --version); $("$OWN" --version) $(date -u +%H:%M:%S)"

if [[ ! -s "$PAYLOAD" || ! -s "$Q/truth.json" ]]; then
  python3 scripts/gen_scripts_corpus.py "$SOURCE" "$DOCS" | cut -c1-300
  python3 scripts/scripts_truth.py "$SOURCE" "$Q" | cut -c1-1200
  "$OWN" prep-ndjson --input "$SOURCE"/scripts-*.ndjson --out "$PAYLOAD" --encoding zstd --threads 16 2>&1 | tail -n 1 | tee "$R/prep-scripts-$DOCS.json" | cut -c1-400
  echo "SCRIPTS-CHECK-CORPUS $(date -u +%H:%M:%S)"
fi
[[ -s "$PAYLOAD" && -s "$Q/truth.json" ]] || { echo "SCRIPTS-CHECK-FAILED no payload file $PAYLOAD with its questions"; exit 1; }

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
# One load: the label, the program, and what the sender is told besides.
load() {
  L="$1"; local bin="$2" more="$3"
  T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
  SIGLAKE_BIN="$bin" SERVE_BASE="" SETTLE_SECS=45 scripts/e2e.sh "$L" $R/scripts-check-e2e.jsonl "--sink $T --wal-dir /data/wal --scratch-dir /data/scratch" "--payloads $PAYLOAD --connections 16 --wait-committed --wait-merged $more"
  echo "$L $T" >> $R/scripts-check-tables.txt
  grep -v '^final:' "$R/scripts-check-e2e.$L.server.log" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
  rows=$(grep "\"label\":\"$L\"" $R/scripts-check-e2e.jsonl | tail -n 1 | python3 -c "import sys, json; print(json.loads(sys.stdin.read())['rows'])")
  [[ -n "$rows" ]] || { echo "SCRIPTS-CHECK-FAILED the load $L left no result line"; exit 1; }
  python3 scripts/verify_table.py "$T" "$rows" 2>/dev/null | tail -n 1 | labelled | tee -a $R/scripts-check-verify.jsonl | cut -c1-300
}

load "${STEM}s" "$OWN" "--max-rows $SMALL"
for prefix in "" "m-"; do
  # shellcheck disable=SC2086
  python3 scripts/verify_index.py "$T" 3 $prefix 2>&1 | labelled | tee -a $R/scripts-check-index.jsonl | cut -c1-600
done
echo "SCRIPTS-CHECK-INDEX $(date -u +%H:%M:%S)"

OWN_TABLE=""; RELEASE_TABLE=""
for turn in $(seq 1 "$LOADS"); do
  if (( turn % 2 == 1 )); then ARMS="r t"; else ARMS="t r"; fi
  for arm in $ARMS; do
    BIN="$OWN"; [[ "$arm" == r ]] && BIN="$RELEASE_BIN"
    load "$STEM$arm$turn" "$BIN" ""
    if (( turn == 1 )); then
      if [[ "$arm" == r ]]; then RELEASE_TABLE="$T"; else OWN_TABLE="$T"; fi
    fi
    echo "SCRIPTS-CHECK-LOADED $L $(date -u +%H:%M:%S)"
  done
done

ASK="--queries $Q/queries.json --truth $Q/truth.json --rounds 1 --tries 3 --drop-caches"
for turn in $(seq 1 "$TURNS"); do
  # shellcheck disable=SC2086
  python3 scripts/hippo_bench.py "${STEM}t1-q-$turn" "$OWN_TABLE" $ASK --binary /data/target-query/release/siglake-query --server-args="--keep-no-data" | grep -E "answers match|the most a question held|differ|error" | cut -c1-300
  echo "SCRIPTS-CHECK-TURN $turn $(date -u +%H:%M:%S)"
done
# shellcheck disable=SC2086
python3 scripts/hippo_bench.py "${STEM}r1-q-release" "$RELEASE_TABLE" $ASK --binary "$RELEASE_READER" --server-args="--keep-no-data" | grep -E "answers match|the most a question held|differ|error" | cut -c1-300
echo "SCRIPTS-CHECK-DONE $STEM $(date -u +%H:%M:%S)"
