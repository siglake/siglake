#!/usr/bin/env bash
# ten_billion.sh <version> <stem> [<arms, default "d n">]
#
# Run ON a node that has /data/payloads/hard10b.zstd.otlp: the hard
# corpus's ten billion rows with the programs of a release as the release
# stored them (scripts/release_programs.sh), by scripts/scale_round.sh: the
# load with a reader following, the table counted from outside, and the
# sixteen operations in three turns under the published rule and on the
# reader's defaults.
#
# Loaded once for each arm, on the server's defaults but for the index the
# benchmarks are published with, which scale_round.sh names:
#   d  as the defaults have it: the corpus has 3.9 million late rows a day,
#      more than a table is to have for its late rows to be folded into
#      their days, so here they are (label <stem>d)
#   n  with no late rows folded, --merge-fold-late=false (<stem>n)
# After each load the server is left until nothing is under way or waits:
# the merges of a quiet table, those of old files, the folds and the merges
# that follow them. Then the table's files of late rows by kind
# (scripts/late_lanes.py), a line of /data/results/ten-billion-lanes.jsonl.
# What scale_round.sh writes is where it says.
set -uo pipefail
cd ~/siglake
V="${1:?a version}"; STEM="${2:?a stem for the labels}"; LOADS="${3:-d n}"
PAYLOAD=/data/payloads/hard10b.zstd.otlp
R=/data/results
[[ -r "$PAYLOAD" ]] || { echo "TEN-BILLION-FAILED no payload file $PAYLOAD"; exit 1; }
unset SIGLAKE_CATALOG
PROGRAMS="$(scripts/release_programs.sh "$V")" || { echo "TEN-BILLION-FAILED the programs of $V could not be fetched"; exit 1; }
eval "$PROGRAMS"
echo "TEN-BILLION $V $STEM: $("$SIGLAKE_BIN" --version); $("${SIGLAKE_BIN%/*}/siglake-query" --version) $(date -u +%H:%M:%S)"
for arm in $LOADS; do
  L="$STEM$arm"
  EXTRA=""
  [[ "$arm" == n ]] && EXTRA="--merge-fold-late=false"
  SETTLE_SECS=45 OLD_WAIT=1 REST_WAIT=1 SERVE_EXTRA="--scratch-dir /data/scratch $EXTRA" ARMS="meta=--keep-no-data;kept=" \
    bash scripts/scale_round.sh "$L" "$PAYLOAD" bench/hard-10b-oracle.json bench/corpus-questions/hard1 3 2>&1 | stdbuf -oL cut -c1-320
  # Where scale_round.sh says it put the table.
  T="$(grep "^$L " "$R/q-tables.txt" | tail -n 1 | cut -d' ' -f2)"
  if [[ -n "$T" ]]; then
    python3 scripts/late_lanes.py "$T" 2> /dev/null | L="$L" python3 -c "
import sys, json, os
for line in sys.stdin:
    if line.startswith('{'):
        d = json.loads(line); print(json.dumps({'label': os.environ['L'], **d}))" | tee -a "$R/ten-billion-lanes.jsonl" | cut -c1-600
  fi
  echo "TEN-BILLION-LOADED $L $(date -u +%H:%M:%S)"
done
echo "TEN-BILLION-DONE $STEM $(date -u +%H:%M:%S)"
