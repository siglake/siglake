#!/usr/bin/env bash
# sql_contract_check.sh <label> <location of a table of logs>
#
# What the reader's SQL endpoint promises (docs/sql-endpoint.md), asked of a
# real table through the program itself: three readers of the table, A on
# its defaults, B with no most rows of its own, two questions at once,
# twenty seconds a question and no most for what its questions hold, C with
# 4 GiB for that.
# scripts/sql_contract_check.py asks; the line it
# appends to /data/results/sql-contract-check.jsonl has "same" true when
# everything was as written. Nothing is written to the table.
set -uo pipefail
L="$1"
T="${2:?the location of a table of logs: the check was written against the hard corpus at ten billion rows, and its limits want a large table}"
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
R=/data/results; mkdir -p "$R"
HERE="$(cd "$(dirname "$0")" && pwd)"
if pgrep -x siglake-query > /dev/null; then echo "a reader runs here already"; exit 1; fi
A=127.0.0.1:7293; B=127.0.0.1:7294; C=127.0.0.1:7295
"$S" query --table "logs=$T" --listen "$A" > "$R/sqlc.$L.a.log" 2>&1 &
PA=$!
"$S" query --table "logs=$T" --listen "$B" --max-rows 0 --max-answer-bytes 0 --max-questions 2 --max-seconds 20 --questions-memory-mib 0 > "$R/sqlc.$L.b.log" 2>&1 &
PB=$!
"$S" query --table "logs=$T" --listen "$C" --questions-memory-mib 4096 > "$R/sqlc.$L.c.log" 2>&1 &
PC=$!
for _ in $(seq 300); do
  if curl -sf "http://$A/readyz" > /dev/null && curl -sf "http://$B/readyz" > /dev/null && curl -sf "http://$C/readyz" > /dev/null; then break; fi
  sleep 0.2
done
echo "$L readers of $T ready $(date -u +%H:%M:%S)"
python3 "$HERE/sql_contract_check.py" "$L" "$A" "$PA" "$B" "$PB" "$C" "$PC" "$R/sql-contract-check.jsonl"
kill -TERM "$PA" "$PB" "$PC" 2>/dev/null; wait "$PA" "$PB" "$PC" 2>/dev/null
# A question refused for memory is an answer the check asks for, and its
# words ("Additional allocation failed") are in the log: what is looked for
# is the program's own allocation that failed, which ends it.
grep -ciE 'panic|memory allocation of' "$R/sqlc.$L.a.log" "$R/sqlc.$L.b.log" "$R/sqlc.$L.c.log" | sed "s/^/$L panics or failed allocations in /"
echo "SQL-CONTRACT-DONE $L $(date -u +%H:%M:%S)"
