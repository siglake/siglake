#!/usr/bin/env bash
# Run ON a node: a table several machines loaded, checked from outside, what
# the merge policy left waiting merged, and with a query label the 57
# Hippodrome questions asked of it.
#   scripts/check_round.sh <label> <table> <rows> [query label]
set -uo pipefail
cd ~/siglake
LABEL="$1"; T="$2"; ROWS="$3"; QLABEL="${4:-}"
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
R=/data/results
labelled() { python3 -c "
import sys, json
for line in sys.stdin:
    if line.startswith('{'):
        d = json.loads(line); d['label'] = '$1'; print(json.dumps(d))"; }
echo "$LABEL $T" >> $R/q-tables.txt
python3 scripts/verify_table.py "$T" "$ROWS" 2>/dev/null | labelled "$LABEL" >> $R/verify.jsonl
python3 scripts/verify_aggregates.py "$T" 2>&1 | labelled "$LABEL" >> $R/verify-agg.jsonl
python3 scripts/verify_file_list.py "$T" 2>/dev/null | labelled "$LABEL" >> $R/verify-file-list.jsonl
python3 scripts/metadata_size.py "$T" "$LABEL" >> $R/metadata-size.jsonl
tail -n 1 $R/verify.jsonl | cut -c1-300
"$S" merge --table "$T" --dry-run --no-leftovers 2>&1 | tail -n 1 | cut -c1-300
scripts/merge_round.sh "merge-$LABEL" "$T" 10000000 4 "$QLABEL"
echo "check $LABEL done"
