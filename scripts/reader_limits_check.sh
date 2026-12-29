#!/usr/bin/env bash
# reader_limits_check.sh <label>
#
# What a reader does under a question that uses every processor
# (docs/sql-endpoint.md, "What a question may take"), asked of the program
# itself. Run ON a node with the test catalog (/data/pg/url). <label> is the
# workspace (a namespace): lower-case letters, digits, _.
#
# `siglake create-workspace` makes the tables; SPANS spans (two million) are
# made by gen-traces and sent by the load generator. Then
# scripts/reader_limits_check.py, each part with a reader of its own:
#
#   answerable   a sum over a cross join of the spans with 60,000 rows, about
#                ten seconds on every processor: /readyz and /metrics are
#                asked all the while, and so is another asker's small question
#   limit_*      a question given two seconds is told so when they are over,
#                and its processors are given back: an answer sent whole, one
#                sent in lines before its first row, one sent in lines whose
#                rows are flowing, a join of 200,000 rows with every span by
#                nothing but a pattern, one by a column of few values and a
#                pattern, and the first of the two under a reader's own
#                --max-seconds
#   gone_*       the same questions asked by an asker who closes the
#                connection a second later
#   held_*       questions whose long steps are over rows held in memory (a
#                window, an order, groups, a join's table), of rows SQL makes,
#                given limits that pass at several points: each is told when
#                it is due, and the step then under way is not cut short: how
#                long it goes on is measured
#   others       another asker's small question under the join by a pattern
#   small_things a token that may only send; a table that is not there; the
#                release told by the API
#
# The line appended to /data/results/reader-limits-check.jsonl has "same"
# true when everything was within the bounds the script names; the tables
# are then taken out of the store and the catalog again. PARTS names some
# of the parts, GIVE_UP how long a part waits for a reader to come to rest
# before it kills it (60 s).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE/.."
L="${1:?a label: lower-case letters, digits, _}"
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
R=/data/results
W="/data/scratch/$L"
PT="/data/payloads/rl-traces-${SPANS:=2000000}.zstd.otlp"
# Where the tables go: the test bucket in S3, or the store SIGLAKE_TEST_ROOT names (gs://bucket).
ROOT="${SIGLAKE_TEST_ROOT:-s3://${SIGLAKE_TEST_BUCKET:-}}"
T="$ROOT/runs/$L-$(date -u +%m%d%H%M)"
if pgrep -x siglake-query > /dev/null; then echo "a reader runs here already"; exit 1; fi
[ -s /data/pg/url ] || bash scripts/pg_up.sh | tail -n 1
pg_ctl -D /data/pg/data status > /dev/null 2>&1 || bash scripts/pg_up.sh | tail -n 1
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
mkdir -p "$R" /data/payloads "$W" "/data/wal-$L"
[ -s "$PT" ] || "$S" gen-traces --out "$PT" --spans "$SPANS" --encoding zstd --summary "${PT%.zstd.otlp}.json" 2>&1 | tail -n 1 | cut -c1-300
"$S" create-workspace "$L" --tables-root "$T" | tr '\n' ' ' | cut -c1-400; echo
"$S" ingest --listen 127.0.0.1:4334 --sink null --tables-root "$T" --wal-dir "/data/wal-$L" --scratch-dir /data/scratch > "$W/server.log" 2>&1 &
SPID=$!
for _ in $(seq 300); do curl -sf -o /dev/null http://127.0.0.1:4334/healthz && break; sleep 0.1; done
"$S" loadgen --label "$L-traces" --target 127.0.0.1:4334 --out "$W/traces.sent.jsonl" --payloads "$PT" --shape traces --connections 8 --workspaces "$L" --wait-committed > /dev/null 2> "$W/traces.loadgen.log"
kill -TERM $SPID; wait $SPID 2>/dev/null
rm -rf "/data/wal-${L:?}"
echo "$L spans sent $(date -u +%H:%M:%S)"

# Tokens, made here and said nowhere: one that may ask of the workspace, one that may only send to it.
for name in asker sender; do head -c 24 /dev/urandom | base64 | tr -d '/+=' > "$W/token.$name"; chmod 600 "$W/token.$name"; done
python3 - "$L" "$W" <<'PY'
import json, os, sys
label, work = sys.argv[1:3]
token = lambda name: open(f"{work}/token.{name}").read().strip()
tokens = [{"name": "asker", "token": token("asker"), "ask": [label]}, {"name": "sender", "token": token("sender"), "send": [label]}]
with open(os.open(f"{work}/tokens.json", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as out:
    json.dump({"tokens": tokens}, out)
PY

python3 "$HERE/reader_limits_check.py" "$L" "$L" "$S" "$W" "$R/reader-limits-check.jsonl" 2>&1 | tee "$R/reader-limits.$L.txt" | cut -c1-600
pkill -x siglake-query 2>/dev/null
cp -f "$W/items.jsonl" "$R/reader-limits.$L.items.jsonl" 2>/dev/null
grep -ciE 'panic' "$W"/reader.*.log | grep -v ':0$' | sed "s/^/$L panics in /"
if tail -n 1 "$R/reader-limits-check.jsonl" | grep -q '"same": true' && [[ "$T" == "$ROOT/runs/$L-"* ]]; then
  if [ -x "$HERE/store_rm.sh" ]; then "$HERE/store_rm.sh" "$T/"; elif [[ "$T" == s3://* ]]; then aws s3 rm --recursive --only-show-errors "${T:?}/"; fi
  for kind in logs traces metrics; do "$S" catalog forget "$L.$kind" > /dev/null 2>&1; done
  rm -f "${W:?}"/token.* "${W:?}/tokens.json"
fi
echo "READER-LIMITS-DONE $L $(date -u +%H:%M:%S)"
