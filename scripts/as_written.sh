# Sourced by the scripts that start an ingest server or the pipeline bench.
#
# `siglake ingest` by itself runs as a production server would: rows in order of
# service and severity, the indexes the read path answers from, column
# statistics, table aggregates, merging behind ingest, upkeep and a
# write-ahead log. The measuring scripts were written when none of that was
# on unless named, and what a script names is what its figures are of. So
# each starts its server with everything off, and its own arguments, which
# come after and take the place of these, turn on what it measures.
# scripts/e2e.sh adds --no-wal when a script names no --wal-dir.
AS_WRITTEN="--order time --index none --column-stats=false --table-aggregates=false --merge=false --upkeep=false"
