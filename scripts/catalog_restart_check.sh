#!/usr/bin/env bash
# catalog_restart_check.sh <label>
#
# A server that ends while the catalog's database is away, with rows it has
# acknowledged in its log, and is started again before the database is
# back. Run ON a node with the test catalog (scripts/pg_up.sh, /data/pg),
# which this check stops and starts again: nothing else there may be using
# it.
#
#   a server of several tables with its log under /data/wal-<label>, and a
#     reader, both with the catalog; two workspaces, <label> and <label>b
#   scripts/catalog_restart_check.py then stops the database, sends rows the
#     server acknowledges, ends the server (killed the first time, told to
#     end the second), starts it again with the database still away, starts
#     the database, and counts both tables without a request naming either
#
# The line appended to /data/results/catalog-restart-check.jsonl has "same"
# true when the server started again stayed up, said it was alive and not
# ready, told a request to send again, said it was ready once the database
# was back, and each table then held what was acknowledged for it, no more
# and no less; the tables are then taken out of the store and the catalog
# again. SIGLAKE_BIN and SIGLAKE_QUERY_BIN name other programs than those built here
# (eval "$(scripts/release_programs.sh <version>)" gives a release's).
set -uo pipefail
L="${1:?a label}"
export SIGLAKE_BIN="${SIGLAKE_BIN:-/data/target/release/siglake}" SIGLAKE_QUERY_BIN="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
R=/data/results; mkdir -p "$R" /data/scratch "/data/wal-$L"
HERE="$(cd "$(dirname "$0")" && pwd)"
BUCKET=${SIGLAKE_TEST_BUCKET}
export TABLES_ROOT="s3://$BUCKET/runs/$L-$(date -u +%m%d%H%M)"
for port in 4341 7301; do
  if curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/"; then echo "something answers at port $port already"; exit 1; fi
done
pg_ctl -D /data/pg/data status > /dev/null 2>&1 || { echo "the test catalog is not up (scripts/pg_up.sh)"; exit 1; }
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
rm -f "$R"/catalog-restart."$L".*
"$SIGLAKE_BIN" make-workspace "$L" --tables-root "$TABLES_ROOT" > /dev/null
"$SIGLAKE_BIN" make-workspace "${L}b" --tables-root "$TABLES_ROOT" > /dev/null
python3 "$HERE/catalog_restart_check.py" "$L" "$R/catalog-restart-check.jsonl"
# The database is to be up when the check leaves, whatever became of it.
pg_ctl -D /data/pg/data status > /dev/null 2>&1 || "$HERE/pg_up.sh" > /dev/null 2>&1
pkill -TERM -f "[s]erve --listen 127.0.0.1:(4341|7301)" 2>/dev/null
for log in "$R"/catalog-restart."$L".server-*.log "$R/catalog-restart.$L.reader.log"; do
  grep -v '^final:' "$log" | grep -ciE 'panic|abort' | sed "s|^|$L lines of $(basename "$log") naming a panic or an abort: |"
done
if tail -n 1 "$R/catalog-restart-check.jsonl" | grep -F "\"label\": \"$L\"" | grep -q '"same": true' && [[ "$TABLES_ROOT" == "s3://$BUCKET/runs/$L-"* ]]; then
  aws s3 rm --recursive --only-show-errors "$TABLES_ROOT/"
  for n in logs traces metrics; do "$SIGLAKE_BIN" catalog forget "$L.$n" > /dev/null 2>&1; "$SIGLAKE_BIN" catalog forget "${L}b.$n" > /dev/null 2>&1; done
fi
echo "CATALOG-RESTART-DONE $L $(date -u +%H:%M:%S)"
