#!/usr/bin/env bash
# Run ON the node: one server as it is by default taking log records, spans
# and metric data points at once, each into its workspace's table of that
# kind, with a compactor of the workspace beside it and a reader asked of all
# three at the end.
#   scripts/kinds_check.sh <label>
# <label> is the workspace (a namespace): lower-case letters, digits, _.
# `siglake make-workspace` makes the three tables. Three load generators send
# at once, each naming the workspace alone (the header siglake-workspace), so
# that the endpoint is what says which table. Requests of one kind that name
# a table of another are sent before and after, and each is to be answered
# 400. At the end each table is counted from outside by DuckDB and by the
# reader, against what its sender was acknowledged. With the catalog whose
# URL is in /data/pg/url. LOGS, SPANS and POINTS say the payloads.
set -uo pipefail
cd ~/siglake
L="$1"
R=/data/results
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
Q="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
# The same program under a name of its own, to be stopped by.
C=/data/scratch/siglake-compact
PL="${LOGS:-/data/payloads/hippo-rg0-16.zstd.otlp}"
PT="/data/payloads/kinds-traces-${SPANS:=20000000}.zstd.otlp"
PM="/data/payloads/kinds-metrics-${POINTS:=50000000}.zstd.otlp"
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
mkdir -p $R /data/scratch /data/payloads "/data/wal-$L"
[ -s "$PT" ] || "$S" gen-traces --out "$PT" --spans "$SPANS" --encoding zstd --summary "${PT%.zstd.otlp}.json" 2>&1 | tail -n 1 | cut -c1-300
[ -s "$PM" ] || "$S" gen-metrics --out "$PM" --points "$POINTS" --encoding zstd --summary "${PM%.zstd.otlp}.json" 2>&1 | tail -n 1 | cut -c1-300
pkill -x siglake 2>/dev/null; pkill -x siglake-compact 2>/dev/null; pkill -x siglake-query 2>/dev/null; sleep 0.5
cp -f "$S" "$C"
MADE="$("$S" make-workspace "$L" --tables-root "$T" | tr '\n' ' ')"
echo "made: $MADE"
rm -f $R/kinds.$L.*
"$S" serve --listen 127.0.0.1:4321 --sink null --tables-root "$T" --compactor --wal-dir "/data/wal-$L" --scratch-dir /data/scratch \
  --stats-log "$R/kinds.$L.stats.jsonl" > "$R/kinds.$L.server.log" 2>&1 &
SPID=$!
"$C" compact --namespace "$L" --take old --name "compact-$L" --find-secs 2 --scratch-dir /data/scratch --listen 127.0.0.1:9191 \
  > "$R/kinds.$L.compactor.out" 2> "$R/kinds.$L.compactor.log" < /dev/null &
CPID=$!
for _ in $(seq 300); do curl -sf -o /dev/null http://127.0.0.1:4321/healthz && break; sleep 0.1; done
# An export request of nothing to an endpoint, with a header.
ask() { curl -s -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/x-protobuf' -H "$2" --data-binary '' "http://127.0.0.1:4321$1"; }
wrong() { echo "$(ask /v1/logs "siglake-table: $L.traces") $(ask /v1/traces "siglake-table: $L.metrics") $(ask /v1/metrics "siglake-table: $L.logs") $(ask /v1/logs "siglake-workspace: ${L}nope")"; }
right() { echo "$(ask /v1/logs "siglake-workspace: $L") $(ask /v1/traces "siglake-workspace: $L") $(ask /v1/metrics "siglake-workspace: $L") $(ask /v1/traces "siglake-table: $L.traces")"; }
CODES="$(wrong) $(right)"
BEGAN=$(date +%s.%N)
SENDERS=()
for kind in "otel=$PL" "traces=$PT" "metrics=$PM"; do
  shape="${kind%%=*}"; payload="${kind#*=}"
  "$S" loadgen --label "$L-$shape" --target 127.0.0.1:4321 --server-config="one server, three kinds" --out "$R/kinds.$L.$shape.sent.jsonl" --payloads "$payload" \
    --shape "$shape" --connections "${CONNECTIONS:-8}" --workspaces "$L" > /dev/null 2> "$R/kinds.$L.$shape.loadgen.log" &
  SENDERS+=($!)
done
wait "${SENDERS[@]}"
SENT_SECONDS=$(python3 -c "import time, sys; print(round(time.time() - float(sys.argv[1]), 2))" "$BEGAN")
CODES="$CODES $(wrong) $(right)"
sleep 3
kill -TERM $SPID; wait $SPID 2>/dev/null
# The compactor is given the time to finish what the load left it.
sleep "${COMPACT_SECS:-30}"
curl -s http://127.0.0.1:9191/metrics | grep -E '^siglake_compactor_(tables|merges|rows)' | tr '\n' ' ' > "/data/scratch/$L.compactor.txt"
kill -TERM $CPID; wait $CPID 2>/dev/null
echo "$L $T" >> $R/q-tables.txt
grep -v '^final:' "$R/kinds.$L.server.log" | grep -ciE 'failed|panic|could not' | sed "s/^/$L server log lines naming a failure: /"
grep -ciE 'failed|panic|could not' "$R/kinds.$L.compactor.log" | sed "s/^/$L compactor log lines naming a failure: /"
rm -rf "/data/wal-$L"
COUNTS="/data/scratch/$L.counts.jsonl"; : > "$COUNTS"
for n in logs traces metrics; do
  META="$("$S" catalog where "$L.$n" | python3 -c 'import sys, json; print(json.loads(sys.stdin.read())["metadata_location"])')"
  python3 scripts/count_rows.py "$T/$L/$n" "$META" 2>/dev/null >> "$COUNTS" || echo "{\"location\": \"$T/$L/$n\", \"rows\": null}" >> "$COUNTS"
done
"$Q" serve --listen 127.0.0.1:7290 > "$R/kinds.$L.reader.log" 2>&1 &
QPID=$!
until curl -sf http://127.0.0.1:7290/readyz > /dev/null; do sleep 0.05; done
python3 - "$L" "$T" "$COUNTS" "$R" "$CODES" "$MADE" "$SENT_SECONDS" "$(cat "/data/scratch/$L.compactor.txt")" <<'PY' | tee -a $R/kinds-check.jsonl
import json, sys, urllib.request
label, root, counts, results, codes, made, seconds, compactor = sys.argv[1:9]
counted = [json.loads(l) for l in open(counts)]
made = [json.loads(m) for m in made.replace("} {", "}\n{").splitlines() if m.strip()]
def asked(sql):
    req = urllib.request.Request("http://127.0.0.1:7290/api/v1/sql", data=json.dumps({"query": sql}).encode(), method="POST", headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=300) as resp:
            return json.loads(resp.read())["rows"]
    except urllib.error.HTTPError as err:
        return f"{err.code}: {err.read()[:200].decode(errors='replace')}"
    except Exception as err:
        return str(err)[:200]
out = {"label": label, "root": root, "made": [(m["table"], m["kind"], m["made"]) for m in made], "seconds_all_three_sent": float(seconds),
       "answers_wrong_kind_x3_no_workspace_then_right_x4_before_and_after": codes.split(), "compactor": compactor.split()}
codes = codes.split()
same = codes[0:4] == ["400", "400", "400", "404"] and codes[8:12] == ["400", "400", "400", "404"] and codes[4:8] == ["200"] * 4 and codes[12:16] == ["200"] * 4
for (shape, table), count in zip([("otel", "logs"), ("traces", "traces"), ("metrics", "metrics")], counted):
    sent = [json.loads(l) for l in open(f"{results}/kinds.{label}.{shape}.sent.jsonl") if l.strip()][-1]
    read = asked(f"SELECT count(*) AS n FROM {label}.{table}")
    read = read[0]["n"] if isinstance(read, list) else read
    out[table] = {"rows": sent["rows"], "errors": sent["errors"], "seconds": round(sent["send_seconds"], 2), "rows_per_s": round(sent["rows_per_s"]),
                  "mib_per_s": round(sent["otlp_bytes"] / 1048576 / sent["send_seconds"], 1), "counted_by_duckdb": count.get("rows"), "data_files": count.get("data_files"), "counted_by_reader": read}
    same = same and sent["errors"] == 0 and count.get("rows") == sent["rows"] == read
last = [json.loads(l) for l in open(f"{results}/kinds.{label}.stats.jsonl") if l.strip()][-1]
out.update({"same": same, "tables_open": last.get("tables_open"), "rejected": last.get("rejected")})
print(json.dumps(out))
PY
kill $QPID 2>/dev/null
echo "KINDS-CHECK-DONE $L $(date -u +%H:%M:%S)"
