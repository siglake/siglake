#!/usr/bin/env bash
# One billion rows through `siglake ingest` as it starts by itself: no setting
# is named but where the table and the write-ahead log go. Then the table is
# checked from outside, what the merge policy left waiting is merged, and
# with a query label the 57 Hippodrome questions are asked of it.
# One setting is named after all: the index is the default list without the
# attribute values a server puts there by itself, so that the load stays the
# one the published figures it is set beside were made with.
#   scripts/defaults_round.sh <label> [query label] ["extra ingest args"]
set -uo pipefail
cd ~/siglake
LABEL="$1"; QLABEL="${2:-}"; EXTRA="${3:-}"
R=/data/results
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$LABEL-$(date +%m%d%H%M)"
BENCH_INDEX="--index time-buckets,group-counts,seg3,positions,fields,minutes,keys"
SERVE_BASE="" scripts/e2e.sh "$LABEL" $R/e2e.jsonl "--sink $T --wal-dir /data/wal $BENCH_INDEX $EXTRA" "--payloads /data/payloads/hippo-full.zstd.otlp --connections 16 --wait-committed --wait-merged"
rows=$(grep "\"label\":\"$LABEL\"" $R/e2e.jsonl | tail -1 | python3 -c "import sys,json; print(json.loads(sys.stdin.read())['rows'])")
grep -iE "failed|panic" "$R/e2e.$LABEL.server.log" | grep -v '^final' | tail -n 5
scripts/check_round.sh "$LABEL" "$T" "$rows" "$QLABEL"
echo "defaults $LABEL done"
