#!/usr/bin/env bash
# recheck.sh <label> <table> <rows> [index file prefix]: run the outside
# checkers on a table again and append their lines under the label.
set -uo pipefail
cd ~/siglake
LABEL="$1"; T="$2"; ROWS="$3"; PREFIX="${4:-}"
R=/data/results
labelled() { python3 -c "
import sys, json
for line in sys.stdin:
    if line.startswith('{'):
        d = json.loads(line); d['label'] = '$LABEL'; print(json.dumps(d))"; }
python3 scripts/verify_table.py "$T" "$ROWS" 2>>$R/recheck-$LABEL.err | labelled >> $R/verify.jsonl
python3 scripts/verify_aggregates.py "$T" 2>&1 | labelled >> $R/verify-agg.jsonl
tail -n 1 $R/verify.jsonl | cut -c1-400
tail -n 1 $R/verify-agg.jsonl | cut -c1-400
echo "recheck $LABEL tables checked"
python3 scripts/verify_index.py "$T" 1 $PREFIX 2>>$R/recheck-$LABEL.err | labelled >> $R/verify-index.jsonl
tail -n 1 $R/verify-index.jsonl | cut -c1-500
echo "recheck $LABEL done"
