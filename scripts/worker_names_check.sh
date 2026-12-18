#!/usr/bin/env bash
# Run ON a node: every file of a table has a name of its own, also the
# files of a worker whose thread ended for want of a backlog and began
# again with the next.
#
# A server that merges nothing (--merge=false), so that every file it
# writes stays in the table, takes a burst of the hard corpus as fast as
# it is answered, which begins every worker; then nothing for PAUSE
# seconds (45), which is longer than a worker that joined for a backlog
# waits before it ends (30 s); then a second burst, which begins them
# again. The server is stopped and the table read: it is to name as many
# paths as files, the store is to hold as many data files, each with the
# rows the table says of it (scripts/files_check.py), and DuckDB and
# pyiceberg are to count the rows acknowledged.
#
# A line is appended to /data/results/worker-names.jsonl, and the table is
# taken out of the store again when the line says `same`.
#   scripts/worker_names_check.sh <label>
# SIGLAKE_BIN names another build's program. PAYLOAD names the file sent.
set -uo pipefail
cd ~/siglake
L="${1:?a label}"
R=/data/results
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
P="${PAYLOAD:-/data/payloads/hard1b.zstd.otlp}"
SECS="${SECS:-10}"; PAUSE="${PAUSE:-45}"
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
W="/data/wal-$L"
[[ -f "$P" ]] || { echo "no payload at $P"; exit 1; }
unset SIGLAKE_CATALOG
mkdir -p $R /data/scratch "$W"
rm -f "${R:?}/names.${L:?}".*
echo "$L $T" >> $R/q-tables.txt

"$S" ingest --listen 127.0.0.1:4323 --sink "$T" --wal-dir "$W" --scratch-dir /data/scratch --merge=false \
  --stats-log "$R/names.$L.server.stats.jsonl" > "$R/names.$L.server.log" 2>&1 &
SPID=$!
trap 'kill $SPID 2>/dev/null' EXIT
for _ in $(seq 600); do curl -sf -o /dev/null http://127.0.0.1:4323/healthz && break; sleep 0.1; done
# burst <n>: the hard corpus over sixteen connections for SECS seconds.
burst() {
  "$S" loadgen --label "$L" --target 127.0.0.1:4323 --server-config="burst $1" --out "$R/names.$L.sent.jsonl" --payloads "$P" \
    --connections 16 --seconds "$SECS" --times-now --wait-committed > /dev/null 2>> "$R/names.$L.loadgen.log"
}
# The server's worker threads at the moment.
workers() { ps -T -p "$SPID" -o comm= | grep -c '^worker'; }

burst 1
AFTER_FIRST=$(workers)
echo "$L first burst in $(date -u +%H:%M:%S): $AFTER_FIRST worker threads"
sleep "$PAUSE"
IN_PAUSE=$(workers)
echo "$L after $PAUSE s of nothing: $IN_PAUSE worker threads"
burst 2
AFTER_SECOND=$(workers)
echo "$L second burst in $(date -u +%H:%M:%S): $AFTER_SECOND worker threads"
kill -TERM "$SPID" 2>/dev/null; wait "$SPID" 2>/dev/null
trap - EXIT

ACKED=$(python3 -c 'import sys, json; print(sum(json.loads(line)["rows"] for line in open(sys.argv[1])))' "$R/names.$L.sent.jsonl")
python3 scripts/table_files.py "$T" > "$R/names.$L.files.json"
python3 scripts/verify_table.py "$T" "$ACKED" 2>/dev/null > "$R/names.$L.table.json"
python3 scripts/files_check.py "$T" 2>/dev/null > "$R/names.$L.check.json"
STORED=$(aws s3 ls --recursive "$T/data/" | grep -c '\.parquet$')
python3 - "$L" "$T" "$ACKED" "$STORED" "$AFTER_FIRST" "$IN_PAUSE" "$AFTER_SECOND" "$R" "$("$S" --version 2>/dev/null | head -n 1)" <<'EOF' | tee -a $R/worker-names.jsonl
import collections
import json
import sys

label, table, acked, stored, first, pause, second, results, program = sys.argv[1:10]
acked, stored = int(acked), int(stored)
files = [f for m in json.load(open(f"{results}/names.{label}.files.json"))["manifests"] for f in m["files"]]
named = collections.Counter(f["path"] for f in files)
again = {path: n for path, n in named.items() if n > 1}


def result(name):
    try:
        return json.load(open(f"{results}/names.{label}.{name}.json"))
    except ValueError:
        return {}


read, check = result("table"), result("check")
stats = [json.loads(line) for line in open(f"{results}/names.{label}.server.stats.jsonl")][-1]
errors = sum(json.loads(line)["errors"] for line in open(f"{results}/names.{label}.sent.jsonl"))
out = {
    "label": label,
    "table": table,
    "program": program,
    "acknowledged": acked,
    "send_errors": errors,
    "worker_threads_after_first_burst": int(first),
    "worker_threads_in_the_pause": int(pause),
    "worker_threads_after_second_burst": int(second),
    "workers_left": stats.get("workers_left"),
    "files_named": len(files),
    "paths_named": len(named),
    "paths_named_more_than_once": len(again),
    "files_under_a_name_already_used": len(files) - len(named),
    "data_files_in_store": stored,
    "rows_by_the_list": sum(f["rows"] for f in files),
    "rows_by_the_files": check.get("rows_by_the_files"),
    "files_of_other_rows": check.get("files_of_other_rows"),
    "files_not_read": check.get("files_not_read"),
    "duckdb_rows": read.get("duckdb", {}).get("rows"),
    "pyiceberg_rows": read.get("pyiceberg", {}).get("planned_rows"),
}
# The check says something only where workers ended and began again.
out["workers_began_again"] = bool(out["workers_left"]) and int(pause) < int(first) and int(second) > int(pause)
out["same"] = (
    out["workers_began_again"]
    and errors == 0
    and len(files) == len(named) == stored
    and check.get("same") is True
    and out["rows_by_the_list"] == out["rows_by_the_files"] == out["duckdb_rows"] == out["pyiceberg_rows"] == acked
)
print(json.dumps(out))
EOF
grep -v '^final:' "$R/names.$L.server.log" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
if tail -n 1 $R/worker-names.jsonl | grep -F "\"label\": \"$L\"" | grep -q '"same": true'; then
  aws s3 rm --recursive --only-show-errors "${T:?}/" || echo "$L: the table was not taken out of the store"
  rm -rf "/data/wal-${L:?}"
fi
echo "WORKER-NAMES-DONE $L $(date -u +%H:%M:%S)"
