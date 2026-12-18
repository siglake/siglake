#!/usr/bin/env bash
# fold_check.sh <stem> [<turns of loads>]
#
# Run ON a node of 16 cores with /data/payloads/hard1b.zstd.otlp: what
# folding late rows into their days does to a table of the hard corpus,
# whose rows are weeks late at times, and what it costs the load.
#
# Each turn (2 unless told) loads the corpus's billion rows twice with this
# machine's build, on the server's defaults but for the folding: once with
# late rows folded into their days however few a day has
# (--merge-fold-day-rows 0, label <stem>f<turn>), and once with none folded
# (--merge-fold-late=false, <stem>n<turn>). Which comes first changes with
# the turn. ARMS="d" loads once a turn on the defaults alone (<stem>d<turn>):
# the corpus has 390,000 late rows a day, fewer than a table is to have for
# its late rows to be folded, so nothing is to be folded there. After a
# load the server is left until nothing is under way or
# waits: the merges of a quiet table, those of old files, the folds and the
# merges that follow them (REST_WAIT of scripts/e2e.sh).
#
# For each table then:
#   1. its rows counted by DuckDB against what the senders were told was
#      taken, and the end of every file it names read back (files_check.py);
#   2. its files of late rows by kind, and what a question about one day
#      opens (late_lanes.py);
#   3. where rows were folded, the index of three files a fold wrote and of
#      two a merge then made of such files, checked against their rows by
#      code that shares none with siglake (verify_index.py).
# And the corpus's questions of the first turn's two tables, TURNS turns (3),
# the tables turn about, a new reader for each question under the published
# rule (--keep-no-data): each first answer against the corpus's truth.
#
# Result lines: /data/results/fold-check-e2e.jsonl (the loads),
# fold-check.jsonl (one line a table: counted, files, kinds, what the server
# did), fold-check-index.jsonl, and the asks in hippo-bench.jsonl and
# hippo-bench-summary.jsonl under labels <label>-q-<turn>.
set -uo pipefail
cd ~/siglake
STEM="${1:?a stem for the labels}"; LOADS="${2:-2}"
TURNS="${TURNS:-3}"
R=/data/results
PAYLOAD=/data/payloads/hard1b.zstd.otlp
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
[[ -r "$PAYLOAD" ]] || { echo "FOLD-CHECK-FAILED no payload file $PAYLOAD"; exit 1; }
mkdir -p "$R" /data/scratch /data/wal
# The tables are kept by their own directories.
unset SIGLAKE_CATALOG
echo "FOLD-CHECK $STEM: $("$S" --version) $(date -u +%H:%M:%S)"
LABELS=(); TABLES=()
for load in $(seq 1 "$LOADS"); do
  if (( load % 2 == 1 )); then TURN_ARMS="f n"; else TURN_ARMS="n f"; fi
  for arm in ${ARMS:-$TURN_ARMS}; do
    L="$STEM$arm$load"
    EXTRA=""
    [[ "$arm" == n ]] && EXTRA="--merge-fold-late=false"
    [[ "$arm" == f ]] && EXTRA="--merge-fold-day-rows 0"
    T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
    SERVE_BASE="" SETTLE_SECS=45 OLD_WAIT=1 REST_WAIT=1 scripts/e2e.sh "$L" $R/fold-check-e2e.jsonl "--sink $T --wal-dir /data/wal --scratch-dir /data/scratch $EXTRA" "--payloads $PAYLOAD --connections 16 --wait-committed --wait-merged"
    echo "$L $T" >> $R/fold-check-tables.txt
    FAILURES=$(grep -v '^final:' "$R/fold-check-e2e.$L.server.log" | grep -ciE 'failed|panic|could not')
    rows=$(grep "\"label\":\"$L\"" $R/fold-check-e2e.jsonl | tail -n 1 | python3 -c "import sys, json; print(json.loads(sys.stdin.read())['rows'])")
    [[ -n "$rows" ]] || { echo "FOLD-CHECK-FAILED the load $L left no result line"; exit 1; }
    python3 scripts/verify_table.py "$T" "$rows" > "$R/fold-check.$L.verify.json" 2>/dev/null
    python3 scripts/files_check.py "$T" > "$R/fold-check.$L.files.json" 2>/dev/null
    python3 scripts/late_lanes.py "$T" > "$R/fold-check.$L.lanes.json" 2>/dev/null
    L="$L" T="$T" FAILURES="$FAILURES" python3 - <<'EOF' | tee -a /data/results/fold-check.jsonl | cut -c1-1200
import json, os
R, L = "/data/results", os.environ["L"]
def read(path):
    try:
        with open(path) as f:
            lines = [line for line in f.read().splitlines() if line.strip()]
        return json.loads(lines[-1]) if lines else None
    except (OSError, ValueError):
        return None
load = None
with open(f"{R}/fold-check-e2e.jsonl") as f:
    for line in f:
        d = json.loads(line)
        if d.get("label") == L:
            load = d
last = read(f"{R}/fold-check-e2e.{L}.stats.jsonl") or {}
verify, files, lanes = (read(f"{R}/fold-check.{L}.{name}.json") for name in ("verify", "files", "lanes"))
out = {"label": L, "table": os.environ["T"], "folded": "f" in L[-2:], "server_log_lines_naming_a_failure": int(os.environ["FAILURES"])}
out["load"] = {k: load.get(k) for k in ("version", "rows", "send_seconds", "committed_seconds", "merged_seconds", "rows_per_s", "otlp_mb_per_s", "latency_ms_p50", "latency_ms_p99", "server_cpu_s", "server_rss_gb")}
out["server"] = {k: last.get(k) for k in ("folds", "fold_rows", "fold_files", "merges", "rows_merged", "old_merges", "old_rows_merged", "merge_commits", "merge_failures", "late_rows", "cpu_user_s", "cpu_sys_s", "rss_bytes")}
out["counted"] = verify
out["files_read_back"] = files
out["late"] = lanes
print(json.dumps(out))
EOF
    if [[ "$arm" == f && -z "${NO_INDEX_CHECK:-}" ]]; then
      for prefix in "late-f- 3" "late-m- 2"; do
        # shellcheck disable=SC2086
        python3 scripts/verify_index.py "$T" ${prefix#* } ${prefix% *} 2>&1 | L="$L" python3 -c "
import sys, json, os
for line in sys.stdin:
    try:
        d = json.loads(line)
    except ValueError:
        print(json.dumps({'label': os.environ['L'], 'said': line.strip()[:300]}))
        continue
    d['label'] = os.environ['L']
    print(json.dumps(d))" | tee -a $R/fold-check-index.jsonl | cut -c1-400
      done
    fi
    LABELS+=("$L"); TABLES+=("$T")
    echo "FOLD-CHECK-LOADED $L $(date -u +%H:%M:%S)"
  done
done
ASK="--queries bench/corpus-questions/hard1/queries.json --truth bench/corpus-questions/hard1/truth.json"
for turn in $(seq 1 "$TURNS"); do
  (( ${#LABELS[@]} >= 2 )) || break
  # The first turn's two tables, the one asked first changing with the turn.
  for k in 0 1; do
    i=$(( (k + turn - 1) % 2 ))
    # shellcheck disable=SC2086
    python3 scripts/hippo_bench.py "${LABELS[$i]}-q-$turn" "${TABLES[$i]}" $ASK --rounds 1 --tries 3 --drop-caches --server-args="--keep-no-data" | grep -E "answers match|the most a question held|differ|error" | cut -c1-300
  done
  echo "FOLD-CHECK-TURN $turn $(date -u +%H:%M:%S)"
done
echo "FOLD-CHECK-DONE $STEM $(date -u +%H:%M:%S)"
