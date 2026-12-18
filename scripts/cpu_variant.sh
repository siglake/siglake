#!/usr/bin/env bash
# cpu_variant.sh <stem> <target-cpu> <C flag>
#
# Run ON a node of 16 cores: what building for a newer processor than the
# architecture's baseline is worth. The programs of a release (RELEASE,
# which is to be named) against this machine's source
# built with `-C target-cpu=<target-cpu>` for Rust and <C flag> for the C in
# it (zstd, the allocator), into target directories of its own.
#
#   1. LOADS turns (2): the hard corpus's billion rows loaded by each, on
#      the server's defaults, turn about (<stem>r<n> the release's,
#      <stem>v<n> the variant's); each table counted by DuckDB.
#   2. TURNS turns (4): the hard corpus's 57 questions asked of the first
#      table the release loaded, by each reader turn about, a new reader for
#      each question: under the published rule (--keep-no-data) and on the
#      reader's defaults (labels <stem>-q<r|v>-<meta|kept>-<n>).
#   3. With HIPPO_TABLE, Hippodrome's 57 questions of that table the same
#      way (labels <stem>p-q<r|v>-<meta|kept>-<n>).
#
# Loads are lines of /data/results/cpu-variant-e2e.jsonl; asks are lines of
# hippo-bench.jsonl and hippo-bench-summary.jsonl.
set -uo pipefail
STEM="${1:?a stem for the labels}"; CPU="${2:?a target-cpu}"; CFLAG="${3:?a flag for the C compiler}"
V="${RELEASE:?the release whose programs the variant is compared with}"; LOADS="${LOADS:-2}"; TURNS="${TURNS:-4}"; HIPPO_TABLE="${HIPPO_TABLE:-}"
cd ~/siglake
source ~/.cargo/env
R=/data/results
mkdir -p "$R" /data/scratch /data/wal
unset SIGLAKE_CATALOG
PAYLOAD=/data/payloads/hard1b.zstd.otlp
[[ -r "$PAYLOAD" ]] || { echo "CPU-VARIANT-FAILED no payload file $PAYLOAD"; exit 1; }
PROGRAMS="$(scripts/release_programs.sh "$V")" || { echo "CPU-VARIANT-FAILED the programs of $V could not be fetched"; exit 1; }
eval "$PROGRAMS"
REL="$SIGLAKE_BIN"
VAR="/data/target-$STEM/release/siglake"; VAR_Q="/data/target-$STEM-query/release/siglake-query"
( RUSTFLAGS="-C target-cpu=$CPU" CFLAGS="-DMI_ENABLE_LARGE_PAGES=0 $CFLAG" CARGO_TARGET_DIR="/data/target-$STEM" cargo build --release --locked 2>&1 | tail -n 2 )
( cd query && RUSTFLAGS="-C target-cpu=$CPU" CFLAGS="-DMI_ENABLE_LARGE_PAGES=0 $CFLAG" CARGO_TARGET_DIR="/data/target-$STEM-query" cargo build --release --locked 2>&1 | tail -n 2 )
[[ -x "$VAR" && -x "$VAR_Q" ]] || { echo "CPU-VARIANT-FAILED the variant did not build"; exit 1; }
# Beside the variant's siglake, where its `query` looks for the reader's program.
ln -sf "$VAR_Q" "${VAR%/*}/siglake-query"
echo "CPU-VARIANT $STEM: $("$REL" --version) against $("$VAR" --version) built for $CPU $(date -u +%H:%M:%S)"
export OLD_WAIT=1
FIRST=""
for load in $(seq 1 "$LOADS"); do
  if (( load % 2 == 1 )); then ARMS="r v"; else ARMS="v r"; fi
  for arm in $ARMS; do
    L="$STEM$arm$load"
    BIN="$VAR"; [[ "$arm" == r ]] && BIN="$REL"
    T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
    SIGLAKE_BIN="$BIN" SERVE_BASE="" SETTLE_SECS=45 scripts/e2e.sh "$L" $R/cpu-variant-e2e.jsonl "--sink $T --wal-dir /data/wal --scratch-dir /data/scratch" "--payloads $PAYLOAD --connections 16 --wait-committed --wait-merged"
    echo "$L $T" >> $R/cpu-variant-tables.txt
    rows=$(grep "\"label\":\"$L\"" $R/cpu-variant-e2e.jsonl | tail -n 1 | python3 -c "import sys, json; print(json.loads(sys.stdin.read())['rows'])")
    [[ -n "$rows" ]] || { echo "CPU-VARIANT-FAILED the load $L left no result line"; exit 1; }
    python3 scripts/verify_table.py "$T" "$rows" 2>/dev/null | tail -n 1 | L="$L" python3 -c "
import sys, json, os
d = json.loads(sys.stdin.read()); print(json.dumps({'label': os.environ['L'], **d}))" | tee -a $R/cpu-variant-verify.jsonl | cut -c1-200
    [[ -z "$FIRST" && "$arm" == r ]] && FIRST="$T"
    echo "CPU-VARIANT-LOADED $L $(date -u +%H:%M:%S)"
  done
done
ask() {  # ask <label stem> <table> <more for hippo_bench.py>
  local stem="$1" table="$2"; shift 2
  for turn in $(seq 1 "$TURNS"); do
    if (( turn % 2 == 1 )); then READERS="r v"; else READERS="v r"; fi
    for arm in "meta=--keep-no-data" "kept="; do
      name="${arm%%=*}"; args="${arm#*=}"
      for reader in $READERS; do
        Q="$VAR"; [[ "$reader" == r ]] && Q="$REL"
        # shellcheck disable=SC2086
        python3 scripts/hippo_bench.py "$stem-q$reader-$name-$turn" "$table" "$@" --binary "$Q" --rounds 1 --tries 3 --drop-caches --server-args="$args" | grep -E "answers match|differ|error" | cut -c1-200
      done
    done
    echo "CPU-VARIANT-TURN $stem $turn $(date -u +%H:%M:%S)"
  done
}
ask "$STEM" "$FIRST" --queries bench/corpus-questions/hard1/queries.json --truth bench/corpus-questions/hard1/truth.json
[[ -n "$HIPPO_TABLE" ]] && ask "${STEM}p" "$HIPPO_TABLE"
echo "CPU-VARIANT-DONE $STEM $(date -u +%H:%M:%S)"
