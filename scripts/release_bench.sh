#!/usr/bin/env bash
# release_bench.sh <version> <stem> [hippo] [hard]
#
# Run ON a node of 16 cores with the payload files under /data/payloads: the
# two benchmarks of a billion rows of docs/benchmarks.md, with the two
# programs of a release as the release put them in the store
# (scripts/release_programs.sh) and not this machine's own build.
#
# For each corpus named (both unless told):
#   1. The load. `siglake ingest` is told where the table, its log and its
#      scratch files go, and the index the figures it is set beside were
#      made with: the default list without the resource's and scope's
#      attribute values. Sixteen connections send; the server is then left
#      until it has merged what a quiet table has waiting (and, for the
#      hard corpus, its old files into larger ones), which is the table a
#      reader finds.
#   2. The table counted by DuckDB, and what it stores listed.
# Then the questions of each corpus, TURNS turns (6), the tables turn about,
# a new reader for each question: under the published rule
# (--keep-no-data), on the reader's defaults, and under the published rule
# with no most for what the questions hold, which the reader has by default.
#
# Labels: <stem>p is Hippodrome's load and <stem>h the hard corpus's; a set
# of turns is <label>-r-<arm>-<turn>. Loads are lines of
# /data/results/e2e.jsonl, verify.jsonl and stored.jsonl; asks are lines of
# hippo-bench.jsonl and hippo-bench-summary.jsonl. Each says which program
# made it.
#
# RELEASE_PUBLISHED=1 runs the programs the release on GitHub holds, as the
# tag's workflow built them, and not the ones a test machine built before
# the tag (scripts/release_programs.sh).
set -uo pipefail
cd ~/siglake
V="${1:?a version}"; STEM="${2:?a stem for the labels}"; shift 2
CORPORA=("$@"); [[ ${#CORPORA[@]} -gt 0 ]] || CORPORA=(hippo hard)
TURNS="${TURNS:-6}"
R=/data/results
mkdir -p "$R" /data/scratch /data/wal
# The tables are kept by their own directories: a reader given a catalog
# does not find them.
unset SIGLAKE_CATALOG
PROGRAMS="$(scripts/release_programs.sh "$V")" || { echo "RELEASE-BENCH-FAILED the programs of $V could not be fetched"; exit 1; }
eval "$PROGRAMS"
echo "RELEASE-BENCH $V $STEM${RELEASE_PUBLISHED:+ (as published)}: $("$SIGLAKE_BIN" --version); $("${SIGLAKE_BIN%/*}/siglake-query" --version) $(date -u +%H:%M:%S)"
BENCH_INDEX="--index time-buckets,group-counts,seg3,positions,fields,minutes,keys"
LABELS=(); TABLES=(); ASKS=()
for corpus in "${CORPORA[@]}"; do
  case "$corpus" in
    hippo) L="${STEM}p"; PAYLOAD=/data/payloads/hippo-full.zstd.otlp; ASK=""; unset OLD_WAIT ;;
    hard) L="${STEM}h"; PAYLOAD=/data/payloads/hard1b.zstd.otlp; ASK="--queries bench/corpus-questions/hard1/queries.json --truth bench/corpus-questions/hard1/truth.json"; export OLD_WAIT=1 ;;
    *) echo "RELEASE-BENCH-FAILED no corpus $corpus"; exit 1 ;;
  esac
  [[ -r "$PAYLOAD" ]] || { echo "RELEASE-BENCH-FAILED no payload file $PAYLOAD"; exit 1; }
  T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
  SERVE_BASE="" SETTLE_SECS=45 scripts/e2e.sh "$L" $R/e2e.jsonl "--sink $T --wal-dir /data/wal --scratch-dir /data/scratch $BENCH_INDEX" "--payloads $PAYLOAD --connections 16 --wait-committed --wait-merged"
  echo "$L $T" >> $R/q-tables.txt
  grep -v '^final:' "$R/e2e.$L.server.log" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
  rows=$(grep "\"label\":\"$L\"" $R/e2e.jsonl | tail -n 1 | python3 -c "import sys, json; print(json.loads(sys.stdin.read())['rows'])")
  [[ -n "$rows" ]] || { echo "RELEASE-BENCH-FAILED the load $L left no result line"; exit 1; }
  python3 scripts/verify_table.py "$T" "$rows" 2>/dev/null | python3 -c "
import sys, json
d = json.loads(sys.stdin.read()); d['label'] = '$L'; print(json.dumps(d))" | tee -a $R/verify.jsonl | cut -c1-300
  python3 scripts/table_files.py "$T" | python3 -c "
import sys, json
d = json.loads(sys.stdin.read())
files = [f for m in d['manifests'] for f in m['files']]
print(json.dumps({'label': '$L', 'table': '$T', 'version': d['version'], 'rows': d['rows'], 'files': len(files), 'data_bytes': sum(f['size'] for f in files), 'index_bytes': sum(f['index'][1] for f in files if f.get('index')), 'pack_bytes': 0}))" | tee -a $R/stored.jsonl | cut -c1-400
  grep "\"label\":\"$L\"" $R/e2e.jsonl | tail -n 1 | python3 -c "
import sys, json
d = json.loads(sys.stdin.read())
print(json.dumps({k: d.get(k) for k in ('label', 'version', 'rows', 'send_seconds', 'committed_seconds', 'merged_seconds', 'rows_per_s', 'otlp_mb_per_s', 'latency_ms_p50', 'latency_ms_p99', 'server_cpu_s', 'server_rss_gb', 'server_merge_again_rows', 'errors')}))"
  LABELS+=("$L"); TABLES+=("$T"); ASKS+=("$ASK")
  echo "RELEASE-BENCH-LOADED $L $(date -u +%H:%M:%S)"
done
N=${#LABELS[@]}
for turn in $(seq 1 "$TURNS"); do
  for arm in "meta=--keep-no-data" "kept=" "nomost=--keep-no-data --questions-memory-mib 0"; do
    name="${arm%%=*}"; args="${arm#*=}"
    # The table asked first changes with the turn.
    for k in $(seq 0 $((N - 1))); do
      i=$(( (k + turn - 1) % N ))
      # shellcheck disable=SC2086
      python3 scripts/hippo_bench.py "${LABELS[$i]}-r-$name-$turn" "${TABLES[$i]}" ${ASKS[$i]} --rounds 1 --tries 3 --drop-caches --server-args="$args" | grep -E "answers match|the most a question held|differ|error" | cut -c1-300
    done
  done
  echo "RELEASE-BENCH-TURN $turn $(date -u +%H:%M:%S)"
done
echo "RELEASE-BENCH-DONE $V $STEM $(date -u +%H:%M:%S)"
