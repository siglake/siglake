#!/usr/bin/env bash
# Checks a table of data points made by this build, whose attributes keep
# the types they were sent as: a load of generated points on the server's
# defaults, then
#   1. the table counted by DuckDB against what the generator said it sent
#      (verify_metrics.py): its series are told apart by the whole numbers
#      among a point's attributes, and one is asked for by such a number;
#   2. three of its files, and three of its merged files, read by pyarrow
#      against their indexes (verify_index.py).
#
# Usage: typed_metrics.sh <label> [<points>]
#   The payload /data/payloads/kinds-metrics-<points>.zstd.otlp and its
#   summary beside it are to be there (50,000,000 points by default).
# Result lines: /data/results/typed-check-e2e.jsonl (the load),
# typed-check.jsonl (the count), typed-check-index.jsonl (the files); the
# table is named in typed-check-tables.txt.
set -uo pipefail
cd ~/siglake
L="${1:?a label}"; POINTS="${2:-50000000}"
R=/data/results
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
P="/data/payloads/kinds-metrics-$POINTS.zstd.otlp"
SUMMARY="${P%.zstd.otlp}.json"
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
mkdir -p "$R" /data/wal /data/scratch
# The table is kept by its own directory.
unset SIGLAKE_CATALOG
[[ -s "$P" && -s "$SUMMARY" ]] || { echo "TYPED-METRICS-FAILED no payload file $P"; exit 1; }
echo "TYPED-METRICS $L: $("$S" --version) $(date -u +%H:%M:%S)"
SERVE_BASE="" SETTLE_SECS=45 scripts/e2e.sh "$L" $R/typed-check-e2e.jsonl "--sink $T --wal-dir /data/wal --scratch-dir /data/scratch --shape metrics ${SERVE_EXTRA:-}" "--payloads $P --connections 16 --wait-committed --wait-merged --shape metrics"
echo "$L $T" >> $R/typed-check-tables.txt
grep -v '^final:' "$R/typed-check-e2e.$L.server.log" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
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
python3 scripts/verify_metrics.py "$T" "$SUMMARY" 2>&1 | tail -n 1 | labelled | tee -a $R/typed-check.jsonl | cut -c1-900
for prefix in "" "m-"; do
  # shellcheck disable=SC2086
  python3 scripts/verify_index.py "$T" 3 $prefix 2>&1 | labelled | tee -a $R/typed-check-index.jsonl | cut -c1-500
done
echo "TYPED-METRICS-DONE $L $(date -u +%H:%M:%S)"
