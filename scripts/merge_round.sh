#!/usr/bin/env bash
# Merge round: put the small files of a one-billion-row table together into
# files of about <target rows>, check the table from outside, and ask the 57
# Hippodrome questions again.
#   scripts/merge_round.sh <label> <table> <target rows> [jobs] [query label]
# The merge is in place: the table's next snapshot names the merged files and
# the earlier snapshots still name the small ones.
set -uo pipefail
cd ~/siglake
LABEL="$1"; T="$2"; TARGET="$3"; JOBS="${4:-4}"; QLABEL="${5:-}"
R=/data/results
labelled() { python3 -c "
import sys, json
for line in sys.stdin:
    if line.startswith('{'):
        d = json.loads(line); d['label'] = '$LABEL'; print(json.dumps(d))"; }

TIMEFORMAT='%R %U %S'
{ time "${SIGLAKE_BIN:-/data/target/release/siglake}" merge --table "$T" --target-rows "$TARGET" --jobs "$JOBS" > $R/merge-$LABEL.out 2> $R/merge-$LABEL.err ; } 2> $R/merge-$LABEL.time
tail -n 3 $R/merge-$LABEL.err
python3 - "$LABEL" $R/merge-$LABEL.out $R/merge-$LABEL.time >> $R/merge.jsonl <<'PY'
import json, sys
label, out, timing = sys.argv[1:]
line = next((l for l in open(out) if l.startswith("{")), None)
if line is None:
    sys.exit(f"merge {label} printed no report")
d = json.loads(line)
wall, user, system = (float(x) for x in open(timing).read().split()[-3:])
d.update(label=label, wall_seconds=wall, cpu_seconds=round(user + system, 1))
print(json.dumps(d))
PY
tail -n 1 $R/merge.jsonl | cut -c1-600

python3 scripts/verify_table.py "$T" 1000000000 2>/dev/null | labelled >> $R/verify.jsonl
python3 scripts/verify_aggregates.py "$T" 2>&1 | labelled >> $R/verify-agg.jsonl
python3 scripts/verify_file_list.py "$T" 2>/dev/null | labelled >> $R/verify-file-list.jsonl
python3 scripts/metadata_size.py "$T" "$LABEL" >> $R/metadata-size.jsonl
# One merged file, read whole and indexed again in Python: about ten million
# rows, so this takes several minutes. SKIP_INDEX_CHECK=1 leaves it for later
# (scripts/recheck.sh).
if [[ -z "${SKIP_INDEX_CHECK:-}" ]]; then
  python3 scripts/verify_index.py "$T" 1 m- 2>>$R/verify-index.err | labelled >> $R/verify-index.jsonl
fi
tail -n 1 $R/verify.jsonl | cut -c1-300
tail -n 1 $R/verify-agg.jsonl | cut -c1-300
tail -n 1 $R/verify-index.jsonl | cut -c1-400
echo "merge $LABEL checked"

if [[ -n "$QLABEL" ]]; then
  python3 scripts/hippo_bench.py "$QLABEL" "$T" --rounds 1 --tries 3 --drop-caches
fi
echo "merge $LABEL done"
