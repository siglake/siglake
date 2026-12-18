#!/usr/bin/env bash
# Run ON a node: what a table's age costs each commit and whoever comes to
# the table.
#
# For each number of files given, `siglake commit-bench` makes a new table
# and gives it that many files as months of merges leave them: fifty million
# rows each and a manifest each (the files themselves are not there, only
# what the table says of them). One writer then commits to it every five
# seconds for a minute as a server does, with its merges, and afterwards a
# reader reads it for the first time, a handle is opened on it as a server
# starting or a compactor finding it opens one, and its merges are planned.
# A line a table is appended to /data/results/commit-age.jsonl: what a
# commit wrote of the whole table (list_bytes, file_list_bytes), how long it
# took (commit_ms_p50, file_list_ms_p50) and what the three that came
# afterwards took (first_read_ms, open_ms, plan_ms). The tables are taken
# out of the store again. EXTRA is added to commit-bench's arguments:
# EXTRA=--gathered has the files listed in gathered manifests before the
# writer begins, as the table's keeper would have them (gather_seconds).
#   scripts/commit_age.sh <label> <files>...
set -uo pipefail
cd ~/siglake
L="${1:?a label}"; shift
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
R=/data/results
STAMP="$(date -u +%m%d%H%M)"
mkdir -p $R
for N in "$@"; do
  T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$N-$STAMP"
  echo "$L-$N $T" >> $R/commit-age-tables.txt
  echo "$L $N files $(date -u +%H:%M:%S)"
  env -u SIGLAKE_CATALOG "$S" commit-bench --sink "$T" --writers 1 --interval-secs 5 --seconds "${EACH:-60}" --aged-files "$N" ${EXTRA:-} \
    --label "$L-$N" --out "$R/commit-age.jsonl" > "$R/commit-age.$L-$N.out" 2> "$R/commit-age.$L-$N.log" \
    || echo "$L $N: the run did not end well, see $R/commit-age.$L-$N.log"
  tail -n 1 "$R/commit-age.$L-$N.out" | python3 -c '
import sys, json
try:
    d = json.loads(sys.stdin.read())
except ValueError:
    sys.exit(0)
keys = ("label", "aged_files", "aged_seconds", "gather_seconds", "manifests", "files", "commits", "merges", "commit_ms_p50", "commit_ms_max", "merge_ms_p50", "list_bytes", "file_list_bytes", "metadata_bytes", "aggregate_bytes", "file_list_ms_p50", "first_read_ms", "open_ms", "plan_ms")
print({k: (round(d[k], 1) if isinstance(d.get(k), float) else d.get(k)) for k in keys})'
  aws s3 rm --recursive --only-show-errors "${T:?}/" || echo "$L $N: the table was not all taken out of the store"
done
echo "COMMIT-AGE-DONE $L $(date -u +%H:%M:%S)"
