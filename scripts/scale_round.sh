#!/usr/bin/env bash
# Run ON a node: the 90-day workload's corpus, at whatever scale the payload
# file holds, through one ingest server on its defaults while a reader on its
# defaults follows the table and is asked that workload's live question every
# thirty seconds; then its sixteen operations as its published run asked
# them: a new process a question, one cold ask and five more.
#
#   scripts/scale_round.sh <label> <payload file> <oracle json> <questions of an earlier round> [turns, default 3]
#
# 1. The load, first request to last commit and to the last merge, with the
#    server's and the reader's memory, the write-ahead log and the disk
#    sampled every thirty seconds.
# 2. The table from outside (rows by DuckDB), what the merge policy left
#    waiting merged, and the bytes stored by kind.
# 3. The sixteen operations with the oracle's answers (scripts/hard_truth.py)
#    asked three ways: data caches off and the files' metadata kept (the
#    published rule), nothing kept, and the reader's own defaults.
# ARMS="name=server args;name=server args" asks other ways instead.
# LOAD_EXTRA="--max-rows N" gives the load generator more settings, for a
# rehearsal on part of a payload file.
# SERVE_EXTRA="..." gives the ingest server more settings
# (--merge-old-target-rows). SETTLE_SECS and OLD_WAIT are scripts/e2e.sh's:
# they leave the server up until it has merged what a quiet table has
# waiting, and until its merges of old files have ended.
# COMPACTOR="<compact args>" (it may be empty) runs a compactor beside the
# server, which is then to be given --compactor in SERVE_EXTRA: started
# once the table has its first rows (a load generator reads a large payload
# file for minutes before it sends, and a compactor started before would
# take the table to be at rest and end), from a copy of the program that
# scripts/e2e.sh's ending of the server by name leaves alone, and waited
# for after the load, until the table has been at rest for IDLE seconds
# (180). What it did is a line of /data/results/compact.jsonl.
# SIGLAKE_BIN and SIGLAKE_QUERY_BIN name the two programs where they are not
# this machine's own build, as a release's are (scripts/release_programs.sh).
set -uo pipefail
cd ~/siglake
LABEL="$1"; PAYLOAD="$2"; PUBLISHED="$3"; EARLIER="$4"; TURNS="${5:-3}"
R=/data/results
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
READER="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
Q=/data/questions/$LABEL
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$LABEL-$(date -u +%m%d%H%M)"
LIVE="SELECT count(*) AS n FROM hippo WHERE scope_name = 'tenant-0000' AND word_terms(body, 'zxscatter')"
labelled() { python3 -c "
import sys, json
for line in sys.stdin:
    if line.startswith('{'):
        d = json.loads(line); d['label'] = '$LABEL'; print(json.dumps(d))"; }

# The reader, once the table has a first version, and its probe.
(
  until aws s3 ls "$T/metadata/version-hint.text" > /dev/null 2>&1; do sleep 2; done
  "$READER" serve --table "hippo=$T" --listen 127.0.0.1:7290 > /data/live-$LABEL.server.log 2>&1 &
  until curl -sf http://127.0.0.1:7290/readyz > /dev/null; do sleep 0.2; done
  exec python3 scripts/live_probe.py 7290 30 60 "$LIVE" > $R/live.$LABEL.jsonl
) &
LIVE_PID=$!
# What the two processes hold and what the disk holds, every thirty seconds.
(
  started=$(date +%s)
  while true; do
    serve=$(ps -o rss= -p "$(pgrep -x siglake | head -n 1)" 2>/dev/null | tr -d ' ')
    reader=$(ps -o rss= -p "$(pgrep -x siglake-query | head -n 1)" 2>/dev/null | tr -d ' ')
    echo "{\"label\":\"$LABEL\",\"at_s\":$(( $(date +%s) - started )),\"server_rss_kb\":${serve:-null},\"reader_rss_kb\":${reader:-null},\"wal_bytes\":$(du -sb /data/wal 2>/dev/null | cut -f1),\"disk_free_kb\":$(df -k --output=avail /data | tail -n 1 | tr -d ' '),\"load1\":$(cut -d' ' -f1 /proc/loadavg)}"
    sleep 30
  done
) >> $R/scale-samples.jsonl &
SAMPLER=$!
COMPACT_PID=""
if [[ -n "${COMPACTOR+x}" ]]; then
  mkdir -p /data/scratch; cp -f "$S" /data/scratch/siglake-compact
  rm -f "$R/compact.$LABEL.stats.jsonl"
  (
    # A table is made at version 1, and its first rows are version 2.
    until [[ "$(aws s3 cp --only-show-errors "$T/metadata/version-hint.text" - 2> /dev/null | tr -dc '0-9' | head -c 12)" -gt 1 ]] 2> /dev/null; do sleep 5; done
    # shellcheck disable=SC2086
    exec /data/scratch/siglake-compact compact --table "$T" --name "compact-$LABEL" --listen 127.0.0.1:9464 --stats-log "$R/compact.$LABEL.stats.jsonl" \
      --until-idle-secs "${IDLE:-180}" $COMPACTOR > "$R/compact.$LABEL.out" 2> "$R/compact.$LABEL.log"
  ) &
  COMPACT_PID=$!
fi
trap 'kill $SAMPLER $LIVE_PID $COMPACT_PID 2>/dev/null; pkill -x siglake-query 2>/dev/null' EXIT

# A benchmark load: the default index without the attribute values a server
# puts there by itself (SERVE_EXTRA can name another list).
BENCH_INDEX="--index time-buckets,group-counts,seg3,positions,fields,minutes,keys"
SERVE_BASE="" scripts/e2e.sh "$LABEL" $R/e2e.jsonl "--sink $T --wal-dir /data/wal $BENCH_INDEX ${SERVE_EXTRA:-}" "--payloads $PAYLOAD --connections 16 --wait-committed --wait-merged ${LOAD_EXTRA:-}"
echo "$LABEL $T" >> $R/q-tables.txt
if [[ -n "$COMPACT_PID" ]]; then
  wait "$COMPACT_PID"; echo "compactor ended rc=$? $(date -u +%H:%M:%S)"
  python3 scripts/compact_sum.py compactor "$LABEL" "$R/compact.$LABEL.out" "$R/compact.$LABEL.stats.jsonl" >> $R/compact.jsonl
  tail -n 1 $R/compact.jsonl | python3 -c "
import sys, json
d = json.loads(sys.stdin.read()); d.pop('series', None); print(json.dumps(d))" | cut -c1-1400
  grep -ciE 'failed|panic|could not' "$R/compact.$LABEL.log" | sed 's/^/compactor log lines naming a failure: /'
fi
tail -n 1 $R/e2e.jsonl | python3 -c "
import sys, json
d = json.loads(sys.stdin.read())
print('load', d['label'], d['rows'], 'rows', round(d['rows_per_s']), 'rows/s acknowledged', round(d.get('otlp_mb_per_s', 0) * 1e6 / 2**20, 1), 'MiB/s', 'committed in', d.get('committed_seconds'), 's, merged in', d.get('merged_seconds'), 's')"
rows=$(grep "\"label\":\"$LABEL\"" $R/e2e.jsonl | tail -1 | python3 -c "import sys,json; print(json.loads(sys.stdin.read())['rows'])")
grep -v '^final:' $R/e2e.$LABEL.server.log | grep -ciE 'failed|panic|could not' | sed 's/^/server log lines naming a failure: /'
# The load by five-minute stretches, from the server's once-a-second samples.
python3 scripts/load_minutes.py "$LABEL" $R/e2e.$LABEL.stats.jsonl >> $R/long-load.jsonl
grep "\"label\": \"$LABEL\"" $R/long-load.jsonl | python3 -c "
import sys, json
rows = [json.loads(l) for l in sys.stdin]
if rows:
    print('stretches:', len(rows), '; committed rows/s first', rows[0]['committed_rows_per_s'], 'least', min(r['committed_rows_per_s'] for r in rows[:-1] or rows), 'last full', (rows[-2] if len(rows) > 1 else rows[-1])['committed_rows_per_s'])"
# The probe goes on for two minutes of the settled table, then stops.
sleep 120
kill $SAMPLER $LIVE_PID 2>/dev/null; pkill -f '[l]ive_probe.py' 2>/dev/null; pkill -x siglake-query 2>/dev/null
python3 - $R/live.$LABEL.jsonl <<'PY'
import json, sys
slots = [json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
asked = [s for s in slots if "ms" in s and "error" not in s]
ms = sorted(s["ms"] for s in asked)
at = lambda p: ms[min(len(ms) - 1, int(p * len(ms)))] if ms else None
print("live probe:", len(slots), "slots,", sum(1 for s in slots if s.get("skipped")), "skipped,", sum(1 for s in slots if "error" in s), "failed,",
      sum(1 for s in asked if s["ms"] <= 2000), "of", len(asked), "answered within 2 s; median", at(0.5), "ms, p95", at(0.95), "ms, slowest", ms[-1] if ms else None,
      "; last answer", asked[-1]["n"] if asked else None, "of", asked[-1].get("rows") if asked else None, "rows")
PY

python3 scripts/verify_table.py "$T" "$rows" 2>/dev/null | labelled >> $R/verify.jsonl
tail -n 1 $R/verify.jsonl | cut -c1-300
# What a server leaves waiting is put together, unless it was left until
# it had nothing waiting (REST_WAIT): the table is then asked as the server
# left it. `siglake merge` folds nothing and puts the late rows of several
# days together, so on a table whose late rows the server folded into
# their days it would write the days' files again as files of several.
if [[ -z "${REST_WAIT:-}" ]]; then
  "$S" merge --table "$T" --target-rows 10000000 --jobs 4 2>/dev/null | labelled >> $R/merge.jsonl
  tail -n 1 $R/merge.jsonl | cut -c1-300
fi
python3 scripts/table_files.py "$T" | python3 -c "
import sys, json
d = json.loads(sys.stdin.read())
files = [f for m in d['manifests'] for f in m['files']]
pack = sum(p['size'] for p in d.get('packs', []))
out = {'label': '$LABEL', 'table': '$T', 'version': d['version'], 'rows': d['rows'], 'files': len(files), 'data_bytes': sum(f['size'] for f in files), 'index_bytes': sum(f['index'][1] for f in files if f.get('index')), 'pack_bytes': pack}
print(json.dumps(out))" >> $R/stored.jsonl
tail -n 1 $R/stored.jsonl

python3 scripts/hard_truth.py "$T" "$EARLIER" "$PUBLISHED" "$Q" 2>&1 | tail -n 2 | cut -c1-400
[[ -s "$Q/truth.json" ]] || { echo "SCALE-ROUND-FAILED no answers to compare with"; exit 1; }
IFS=';' read -r -a ARM_LIST <<< "${ARMS:-meta=--keep-no-data;none=--keep-no-data --metadata-cache-mb 0;kept=}"
for turn in $(seq 1 "$TURNS"); do
  for arm in "${ARM_LIST[@]}"; do
    name="${arm%%=*}"; args="${arm#*=}"
    python3 scripts/hippo_bench.py "$LABEL-q-$name-$turn" "$T" --queries "$Q/queries.json" --truth "$Q/truth.json" --rounds 1 --tries 6 --drop-caches --server-args="$args" | grep -E "answers match|differ|error" | cut -c1-300
  done
done
echo "scale round $LABEL done"
