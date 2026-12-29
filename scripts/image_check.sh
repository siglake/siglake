#!/usr/bin/env bash
# image_check.sh <image> <label> [<version the programs are to say>]
#
# Run ON a node that has docker and the test catalog (/data/pg/url). Every
# role is run from the image and nothing from the machine: a workspace
# made, one server that takes logs, traces and metrics, a compactor and a
# reader beside it, a load of each kind, and each table counted by the
# reader against what its sender was acknowledged. Also asked: a word of
# the log records' text, the spans a line at a time, and each role's
# version at /metrics. Appends a line to /data/results/image-check.jsonl
# with "same", and when all was the same takes its tables out of the store
# and the catalog again.
#
# A release is checked on a machine of each architecture at the same time
# and under the same label. So the label is taken with the machine's
# architecture behind it, <label>_arm64 or <label>_amd64: that is the name
# of the workspace, of the place its tables are at, of the compactor and of
# the files the run leaves, and two such checks share none of them.
#
# LOGS names a payload file of log records (siglake prep, prep-ndjson):
# unless it does, the hard corpus as the node has it, its first fifty files
# or its first billion rows. The spans and the data points are made up by
# the image's own generators.
set -uo pipefail
IMG="${1:?an image}"; SAYS="${3:-}"
case "$(uname -m)" in aarch64) ARCH=arm64 ;; x86_64) ARCH=amd64 ;; *) ARCH="$(uname -m)" ;; esac
L="${2:?a label}_$ARCH"
ROWS="${ROWS:-2000000}"
PL="${LOGS:-/data/payloads/hard-b50.zstd.otlp}"
[[ -n "${LOGS:-}" || -s "$PL" ]] || PL=/data/payloads/hard1b.zstd.otlp
[[ -s "$PL" ]] || { echo "no payload file of log records at $PL"; exit 1; }
# The compactor and the reader find the tables in the catalog: without one there is nothing to check.
[[ -s /data/pg/url ]] || { echo "no test catalog on this node (/data/pg/url): scripts/pg_up.sh makes one"; exit 1; }
R=/data/results; mkdir -p "$R" /data/scratch "/data/wal-$L"
BUCKET=${SIGLAKE_TEST_BUCKET}
T="s3://$BUCKET/runs/$L-$(date -u +%m%d%H%M)"
D=(sudo docker run --network host --user "$(id -u):$(id -g)" -v /data:/data -e "SIGLAKE_CATALOG=$(cat /data/pg/url)" -e AWS_REGION=us-west-2)
# A program run once and gone; the three that stay are stopped, read and removed below.
ONCE=("${D[@]}" --rm)
PT="/data/scratch/$L-traces.zstd.otlp"; PM="/data/scratch/$L-metrics.zstd.otlp"
for name in ingest compact query; do sudo docker rm -f "$L-$name" > /dev/null 2>&1; done
rm -f "${R:?}"/image."${L:?}".*

"${ONCE[@]}" "$IMG" gen-traces --out "$PT" --spans "$ROWS" --encoding zstd --summary "${PT%.zstd.otlp}.json" > /dev/null 2>&1
"${ONCE[@]}" "$IMG" gen-metrics --out "$PM" --points "$ROWS" --encoding zstd --summary "${PM%.zstd.otlp}.json" > /dev/null 2>&1
MADE="$("${ONCE[@]}" "$IMG" create-workspace "$L" --tables-root "$T" | tr '\n' ' ')"
"${D[@]}" -d --name "$L-compact" "$IMG" compact --namespace "$L" --name "compact-$L" --find-secs 2 --scratch-dir /data/scratch --listen 127.0.0.1:9473 > /dev/null
"${D[@]}" -d --name "$L-ingest" "$IMG" ingest --listen 127.0.0.1:4323 --sink null --tables-root "$T" --compactor --wal-dir "/data/wal-$L" --scratch-dir /data/scratch > /dev/null
for _ in $(seq 300); do curl -sf -o /dev/null http://127.0.0.1:4323/healthz && break; sleep 0.1; done
"${D[@]}" -d --name "$L-query" "$IMG" query --listen 127.0.0.1:7297 --follow-ms 500 > /dev/null
for _ in $(seq 300); do curl -sf -o /dev/null http://127.0.0.1:7297/readyz && break; sleep 0.1; done

# send <table> <shape> <payload file> [more for the load generator]
send() {
  local table="$1" shape="$2" payload="$3"; shift 3
  "${ONCE[@]}" "$IMG" loadgen --label "$L-$table" --target 127.0.0.1:4323 --server-config="image check" --out "$R/image.$L.$table.sent.jsonl" --shape "$shape" \
    --payloads "$payload" --connections 4 --max-rows "$ROWS" --workspaces "$L" --wait-committed "$@" > /dev/null 2>> "$R/image.$L.loadgen.log"
}
acked() { tail -n 1 "$R/image.$L.$1.sent.jsonl" 2>/dev/null | python3 -c 'import sys, json; print(json.loads(sys.stdin.read())["rows"])' 2>/dev/null || echo 0; }
# ask <sql> [more for curl]
ask() { curl -s -X POST -H 'content-type: application/json' "${@:2}" --data "$(python3 -c 'import json, sys; print(json.dumps({"query": sys.argv[1]}))' "$1")" http://127.0.0.1:7297/api/v1/sql; }
send logs otel "$PL"
send traces traces "$PT" --times-now
send metrics metrics "$PM" --times-now
# Until the reader has every row acknowledged, or a minute.
WANT="$(acked logs) $(acked traces) $(acked metrics)"
COUNT=""
for n in logs traces metrics; do COUNT="$COUNT${COUNT:+ UNION ALL }SELECT '$n' AS t, count(*) AS n FROM $L.$n"; done
HAS=""
for _ in $(seq 120); do
  HAS="$(ask "SELECT t, n FROM ($COUNT) ORDER BY t" | python3 -c 'import sys, json; r = {row["t"]: row["n"] for row in json.loads(sys.stdin.read())["rows"]}; print(r["logs"], r["traces"], r["metrics"])' 2>/dev/null)"
  [[ "$HAS" == "$WANT" ]] && break
  sleep 0.5
done
WORD="$(ask "SELECT count(*) AS n FROM $L.logs WHERE word_terms(body, 'error')")"
# The last line of an answer sent a line at a time says how many rows went before it.
LINES="$(ask "SELECT timestamp_ns, service_name, span_name FROM $L.traces" -H 'accept: application/x-ndjson' | tail -n 1 \
  | python3 -c 'import sys, json; last = json.loads(sys.stdin.read()); print(json.dumps({key: last.get(key) for key in ("row_count", "truncated", "error", "kind")}))' 2>/dev/null)"
SERVE_V="$(curl -s http://127.0.0.1:4323/metrics | grep '^siglake_build_info')"
COMPACT_V="$(curl -s http://127.0.0.1:9473/metrics | grep '^siglake_build_info')"
QUERY_V="$(curl -s http://127.0.0.1:7297/metrics | grep '^siglake_query_build_info')"
TABLES="$(curl -s http://127.0.0.1:4323/metrics | grep '^siglake_table_records_in' | tr '\n' ' ')"
STOPPED=""
for name in query compact ingest; do
  sudo docker stop -t 120 "$L-$name" > /dev/null 2>&1; STOPPED="$STOPPED $name=$?"
done
for name in query compact ingest; do
  sudo docker logs "$L-$name" > "$R/image.$L.$name.log" 2>&1
  sudo docker rm "$L-$name" > /dev/null 2>&1
done
FAILS="$(grep -v '^final:' "$R/image.$L.ingest.log" | grep -ciE 'failed|panic|could not'; grep -ciE 'failed|panic|could not|stopped work' "$R/image.$L.compact.log"; grep -ciE 'panic|error' "$R/image.$L.query.log")"
python3 - "$L" "$IMG" "$T" "$SAYS" "$WANT" "$HAS" "$WORD" "$LINES" "$SERVE_V" "$COMPACT_V" "$QUERY_V" "$TABLES" "$MADE" "$FAILS" "$STOPPED" <<'PY' | tee -a "$R/image-check.jsonl"
import json, sys
label, image, root, says, want, has, word, lines, serve_v, compact_v, query_v, tables, made, fails, stopped = sys.argv[1:16]
want, has = [int(v) for v in want.split()], [int(v) for v in has.split()]
try:
    word_rows = json.loads(word)["rows"][0]["n"]
except Exception:
    word_rows = None
try:
    last = json.loads(lines)
except Exception:
    last = {}
versions = {"ingest": serve_v, "compact": compact_v, "query": query_v}
kinds = ["logs", "traces", "metrics"]
out = {
    "label": label, "image": image, "root": root, "tables_made": made.count('"made":true'),
    "acknowledged": dict(zip(kinds, want)), "the_reader_counted": dict(zip(kinds, has)),
    "log_records_with_the_word_error": word_rows, "spans_a_line_at_a_time": last.get("row_count"),
    "versions": versions, "counters_a_table": tables.strip(), "log_lines_naming_a_failure": [int(n) for n in fails.split()],
    "stopped": stopped.strip(),
}
# Each program says a version, and the one it was to say when one was given.
said = all(line and f'version="{says}"' in line for line in versions.values())
out["same"] = (
    out["tables_made"] == 3 and len(want) == 3 and want == has and all(n > 0 for n in want)
    and word_rows is not None and last.get("row_count") == want[1] and last.get("truncated") is False
    and said and sum(out["log_lines_naming_a_failure"]) == 0
    and all(part.endswith("=0") for part in stopped.split())
)
print(json.dumps(out))
PY
if tail -n 1 "$R/image-check.jsonl" | grep -q '"same": true' && [[ "$T" == "s3://$BUCKET/runs/$L-"* ]]; then
  aws s3 rm --recursive --only-show-errors "${T:?}/"
  for n in logs traces metrics; do "${ONCE[@]}" "$IMG" catalog forget "$L.$n" > /dev/null 2>&1; done
  PTS="${PT%.zstd.otlp}.json"; PMS="${PM%.zstd.otlp}.json"
  rm -f "${PT:?}" "${PM:?}" "${PTS:?}" "${PMS:?}"
fi
echo "IMAGE-CHECK-DONE $L stopped:$STOPPED $(date -u +%H:%M:%S)"
