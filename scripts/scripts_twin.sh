#!/usr/bin/env bash
# scripts_twin.sh <stem> [<documents, default 200000000>]
#
# Run ON a node of 16 cores, after scripts/scripts_check.sh has made the
# corpus there: what words that are not ASCII cost a load, apart from what
# that many words cost. The corpus's twin is the same documents with every
# letter and digit past ASCII turned into an ASCII letter
# (scripts/gen_scripts_corpus.py --latin): the words a row had, of as many
# characters, which the index finds eight bytes at a time.
#
# LOADS turns (2): the corpus (<stem>t<turn>) and its twin (<stem>a<turn>)
# loaded into new tables by this machine's build, on the server's own
# defaults; which comes first changes with the turn. Each table is counted
# by DuckDB against what its senders were told was taken.
#
# Result lines: /data/results/scripts-check-e2e.jsonl and
# scripts-check-verify.jsonl.
set -uo pipefail
cd ~/siglake
STEM="${1:?a stem for the labels}"; DOCS="${2:-200000000}"
LOADS="${LOADS:-2}"
R=/data/results
OWN=/data/target/release/siglake
PAYLOAD="/data/payloads/scripts-$DOCS.zstd.otlp"
TWIN="/data/payloads/scripts-$DOCS-latin.zstd.otlp"
mkdir -p "$R" /data/scratch /data/wal
unset SIGLAKE_CATALOG
[[ -s "$PAYLOAD" ]] || { echo "SCRIPTS-TWIN-FAILED no payload file $PAYLOAD: scripts/scripts_check.sh makes it"; exit 1; }
echo "SCRIPTS-TWIN $STEM: $("$OWN" --version) $(date -u +%H:%M:%S)"
if [[ ! -s "$TWIN" ]]; then
  python3 scripts/gen_scripts_corpus.py "/data/corpus/scripts-$DOCS-latin" "$DOCS" --latin | cut -c1-300
  "$OWN" prep-ndjson --input "/data/corpus/scripts-$DOCS-latin"/scripts-*.ndjson --out "$TWIN" --encoding zstd --threads 16 2>&1 | tail -n 1 | tee "$R/prep-scripts-$DOCS-latin.json" | cut -c1-400
  echo "SCRIPTS-TWIN-CORPUS $(date -u +%H:%M:%S)"
fi
[[ -s "$TWIN" ]] || { echo "SCRIPTS-TWIN-FAILED no payload file $TWIN"; exit 1; }

for turn in $(seq 1 "$LOADS"); do
  if (( turn % 2 == 1 )); then ARMS="t a"; else ARMS="a t"; fi
  for arm in $ARMS; do
    L="$STEM$arm$turn"; FILE="$PAYLOAD"; [[ "$arm" == a ]] && FILE="$TWIN"
    T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
    SERVE_BASE="" SETTLE_SECS=45 scripts/e2e.sh "$L" $R/scripts-check-e2e.jsonl "--sink $T --wal-dir /data/wal --scratch-dir /data/scratch" "--payloads $FILE --connections 16 --wait-committed --wait-merged"
    echo "$L $T" >> $R/scripts-check-tables.txt
    grep -v '^final:' "$R/scripts-check-e2e.$L.server.log" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
    rows=$(grep "\"label\":\"$L\"" $R/scripts-check-e2e.jsonl | tail -n 1 | python3 -c "import sys, json; print(json.loads(sys.stdin.read())['rows'])")
    [[ -n "$rows" ]] || { echo "SCRIPTS-TWIN-FAILED the load $L left no result line"; exit 1; }
    python3 scripts/verify_table.py "$T" "$rows" 2>/dev/null | tail -n 1 | L="$L" python3 -c "
import sys, json, os
d = json.loads(sys.stdin.read()); print(json.dumps({'label': os.environ['L'], **d}))" | tee -a $R/scripts-check-verify.jsonl | cut -c1-300
    echo "SCRIPTS-TWIN-LOADED $L $(date -u +%H:%M:%S)"
  done
done
echo "SCRIPTS-TWIN-DONE $STEM $(date -u +%H:%M:%S)"
