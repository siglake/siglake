#!/usr/bin/env bash
# Run ON the node: the command-line client and its MCP server (client/ of the
# siglake repository, the program `siglake` built from it) against readers
# started here over a workspace made by the rig's own tools.
#   scripts/cli_check.sh <label>
# <label> is the workspace (a namespace): lower-case letters, digits, _.
# `siglake create-workspace` makes the three tables; spans and data points are
# made by gen-traces and gen-metrics and sent by the load generator, and log
# records are sent as OTLP's JSON by scripts/cli_check.py, a few of them made
# to be awkward (a comma, a quote, the end of a line, other scripts, no
# value, a whole number a double does not hold). A second workspace, <label>o,
# is what a token for the first may not ask of.
# Five readers: one open; one with a file of tokens; one that answers one
# question at a time; one whose questions may hold a mebibyte; one whose
# catalog is not there. The open one also behind TLS, with a certificate of
# an authority made here, and behind something that holds each reply whole
# and sends it on without its trailers. scripts/cli_check.py is then every
# check (scripts/cli_check_mcp.py the MCP server's, read into it), and
# writes one line of $R/cli-check.jsonl and each check's own line in
# $R/cli-check.<label>.checks.jsonl. With the catalog whose URL is in
# /data/pg/url. SPANS and POINTS say how much is sent.
# The exit status is the checks': 0 only when every check that ran is true
# and they came to their end. The line names the parts that were not run
# for want of a tool (`skipped`).
# CLIENT is the client's program (/data/target-client/release/siglake): the
# client alone, or the full program, whose commands that ask a reader are
# the same ones (the check asks the program which it is, and where it is the
# full one checks what that changes: a server's command, the help). PY a
# Python with pyarrow, jsonschema and the MCP SDK (/data/venv-mcp/bin/python),
# INSPECTOR the MCP inspector's launcher, if it is to be run.
# CLAUDE_CODE Claude Code's launcher, if the server is to be added to it.
# OTHER_CLIENT another build of the client to run some of the checks with,
# as a command (an emulator before its path, for another processor's build),
# and OTHER_NAME what to call it.
set -uo pipefail
cd ~/siglake
L="${1:?a label}"
R=/data/results
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
Q="${SIGLAKE_QUERY_BIN:-/data/target-query/release/siglake-query}"
B="${CLIENT:-/data/target-client/release/siglake}"
PY="${PY:-/data/venv-mcp/bin/python}"
W="/data/scratch/$L"
PT="/data/payloads/cli-traces-${SPANS:=2000000}.zstd.otlp"
PM="/data/payloads/cli-metrics-${POINTS:=60000}.zstd.otlp"
T="s3://${SIGLAKE_TEST_BUCKET}/runs/$L-$(date -u +%m%d%H%M)"
[ -s /data/pg/url ] || bash scripts/pg_up.sh | tail -n 1
pg_ctl -D /data/pg/data status > /dev/null 2>&1 || bash scripts/pg_up.sh | tail -n 1
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
mkdir -p $R /data/payloads "$W" "/data/wal-$L"
[ -s "$PT" ] || "$S" gen-traces --out "$PT" --spans "$SPANS" --encoding zstd --summary "${PT%.zstd.otlp}.json" 2>&1 | tail -n 1 | cut -c1-300
[ -s "$PM" ] || "$S" gen-metrics --out "$PM" --points "$POINTS" --encoding zstd --summary "${PM%.zstd.otlp}.json" 2>&1 | tail -n 1 | cut -c1-300
pkill -x siglake-query 2>/dev/null; pkill -f "[c]li_check.py" 2>/dev/null; sleep 0.5
"$S" create-workspace "$L" --tables-root "$T" | tr '\n' ' ' | cut -c1-600; echo
"$S" create-workspace "${L}o" --tables-root "$T" > /dev/null
"$S" serve --listen 127.0.0.1:4331 --sink null --tables-root "$T" --wal-dir "/data/wal-$L" --scratch-dir /data/scratch > "$W/server.log" 2>&1 &
SPID=$!
for _ in $(seq 300); do curl -sf -o /dev/null http://127.0.0.1:4331/healthz && break; sleep 0.1; done
for kind in "traces=$PT" "metrics=$PM"; do
  shape="${kind%%=*}"; payload="${kind#*=}"
  "$S" loadgen --label "$L-$shape" --target 127.0.0.1:4331 --out "$W/$shape.sent.jsonl" --payloads "$payload" --shape "$shape" --connections 8 --workspaces "$L" > /dev/null 2> "$W/$shape.loadgen.log"
done
"$PY" scripts/cli_check.py logs "$L" http://127.0.0.1:4331 > "$W/logs.sent.json" || echo "the log records were not sent"
sleep 2
kill -TERM $SPID; wait $SPID 2>/dev/null
rm -rf "/data/wal-${L:?}"

# Tokens, made here and said nowhere: one that may ask of the workspace, one
# that may ask of the other, one that may only send.
for name in asker other sender; do head -c 24 /dev/urandom | base64 | tr -d '/+=' > "$W/token.$name"; chmod 600 "$W/token.$name"; done
"$PY" - "$L" "$W" <<'PY'
import json, os, sys
label, work = sys.argv[1:3]
token = lambda name: open(f"{work}/token.{name}").read().strip()
tokens = [{"name": "asker", "token": token("asker"), "ask": [label]}, {"name": "other", "token": token("other"), "ask": [label + "o"]}, {"name": "sender", "token": token("sender"), "send": [label]}]
with open(os.open(f"{work}/tokens.json", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as out:
    json.dump({"tokens": tokens}, out)
PY

# An authority of its own, and a certificate for localhost signed by it.
if [ ! -s "$W/ca.crt" ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 30 -keyout "$W/ca.key" -out "$W/ca.crt" -subj "/CN=cli check authority" > /dev/null 2>&1
  openssl req -newkey rsa:2048 -nodes -keyout "$W/tls.key" -out "$W/tls.csr" -subj "/CN=localhost" > /dev/null 2>&1
  printf 'basicConstraints=CA:FALSE\nsubjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth\n' > "$W/tls.ext"
  openssl x509 -req -in "$W/tls.csr" -CA "$W/ca.crt" -CAkey "$W/ca.key" -CAcreateserial -days 30 -extfile "$W/tls.ext" -out "$W/tls.crt" > /dev/null 2>&1
  chmod 600 "$W/tls.key" "$W/ca.key"
fi

READERS=()
"$Q" serve --listen 127.0.0.1:7290 > "$W/reader.open.log" 2>&1 & READERS+=($!)
"$Q" serve --listen 127.0.0.1:7291 --tokens "$W/tokens.json" > "$W/reader.tokens.log" 2>&1 & READERS+=($!)
"$Q" serve --listen 127.0.0.1:7292 --max-questions 1 > "$W/reader.one.log" 2>&1 & READERS+=($!)
"$Q" serve --listen 127.0.0.1:7293 --questions-memory-mib 1 > "$W/reader.small.log" 2>&1 & READERS+=($!)
SIGLAKE_CATALOG="postgres://nobody:nothing@127.0.0.1:1/none" "$Q" serve --listen 127.0.0.1:7294 > "$W/reader.nocatalog.log" 2>&1 & READERS+=($!)
for port in 7290 7291 7292 7293; do
  for _ in $(seq 600); do curl -sf -o /dev/null "http://127.0.0.1:$port/readyz" && break; sleep 0.1; done
done

CLIENT="$B" CORE="$S" WORK="$W" INSPECTOR="${INSPECTOR:-/data/mcp-tools/node_modules/.bin/mcp-inspector}" CLAUDE_CODE="${CLAUDE_CODE:-/data/cc/node_modules/.bin/claude}" "$PY" scripts/cli_check.py check "$L" "$T" | tee -a $R/cli-check.jsonl | cut -c1-6000
STATUS="${PIPESTATUS[0]}"
cp -f "$W/checks.jsonl" "$R/cli-check.$L.checks.jsonl" 2>/dev/null

kill "${READERS[@]}" 2>/dev/null
wait "${READERS[@]}" 2>/dev/null
echo "CLI-CHECK-DONE $L $(date -u +%H:%M:%S) status=$STATUS"
exit "$STATUS"
