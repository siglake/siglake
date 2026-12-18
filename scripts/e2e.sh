#!/usr/bin/env bash
# Run ON the node: start a server, drive it with the load generator on the
# same host, stop the server, and append the result line to a file.
#   scripts/e2e.sh <label> <out.jsonl> "<ingest args>" "<loadgen args>"
# SETTLE_SECS leaves the server up that long after the load and then until no
# merge is under way, so that a server that merges what waits once its
# ingest is quiet (--merge-quiet-secs) has done it before it is stopped.
# OLD_WAIT=1 then leaves it up until its merges of old files into larger
# ones (--merge-old-target-rows) have ended too, and says how long that took.
set -uo pipefail
# SIGLAKE_BIN names the program where it is not this machine's own build, as
# a release's is (scripts/release_programs.sh).
LABEL="$1"; OUT="$2"; SERVE_ARGS="$3"; LOAD_ARGS="$4"
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
LOG="${OUT%.jsonl}.$LABEL"
# What the server takes before the script's own arguments: by default nothing
# on, see scripts/as_written.sh. SERVE_BASE="" runs the server's own defaults.
source "$(dirname "$0")/as_written.sh"
[[ "$SERVE_ARGS" == *--wal-dir* ]] || AS_WRITTEN="$AS_WRITTEN --no-wal"
BASE="${SERVE_BASE-$AS_WRITTEN}"
pkill -x siglake 2>/dev/null; sleep 0.5
rm -rf /data/wal/*
# SERVE_RUN starts the server some other way than as this machine's own
# process, for example in a container ("sudo docker run ... siglake:dev"):
# SERVE_AT then says where it answers and SERVE_STOP how it is told to end.
RUN="${SERVE_RUN:-$S}"
AT="${SERVE_AT:-127.0.0.1:4318}"
# shellcheck disable=SC2086
$RUN ingest --stats-log "$LOG.stats.jsonl" $BASE $SERVE_ARGS >"$LOG.server.log" 2>&1 &
SERVER=$!
for _ in $(seq 300); do curl -sf -o /dev/null "http://$AT/healthz" && break; sleep 0.1; done
# shellcheck disable=SC2086
"$S" loadgen --label "$LABEL" --server-config="$SERVE_ARGS" --out "$OUT" $LOAD_ARGS >/dev/null 2>"$LOG.loadgen.log"
RC=$?
if [[ -n "${SETTLE_SECS:-}" ]]; then
  sleep "$SETTLE_SECS"
  until [[ "$(tail -n 1 "$LOG.stats.jsonl" | python3 -c 'import sys, json; print(json.loads(sys.stdin.read()).get("merges_in_flight", 0))')" == 0 ]]; do sleep 1; done
  tail -n 1 "$LOG.stats.jsonl" | python3 -c "
import sys, json
d = json.loads(sys.stdin.read())
print(json.dumps({'label': '$LABEL', 'settled_after_s': $SETTLE_SECS, **{k: d.get(k) for k in ('merges', 'merged_files', 'merge_source_files', 'rows_merged', 'merge_commits', 'merge_failures', 'cpu_user_s', 'cpu_sys_s')}}))" >> "$(dirname "$OUT")/settled.jsonl"
fi
if [[ -n "${OLD_WAIT:-}" ]]; then
  OLD_FROM=$(date +%s)
  # Two looks ten seconds apart: one merge of old files follows another.
  quiet=0
  until [[ $quiet -ge 2 ]]; do
    if [[ "$(tail -n 1 "$LOG.stats.jsonl" | python3 -c 'import sys, json; print(json.loads(sys.stdin.read()).get("old_merges_in_flight", 0))')" == 0 ]]; then quiet=$((quiet + 1)); else quiet=0; fi
    sleep 10
  done
  tail -n 1 "$LOG.stats.jsonl" | python3 -c "
import sys, json
d = json.loads(sys.stdin.read())
print(json.dumps({'label': '$LABEL', 'old_waited_s': $(date +%s) - $OLD_FROM, **{k: d.get(k) for k in ('old_merges', 'old_source_files', 'old_rows_merged', 'merges', 'rows_merged', 'merge_commits', 'merge_failures', 'cpu_user_s', 'cpu_sys_s', 'rss_bytes')}}))" >> "$(dirname "$OUT")/settled.jsonl"
fi
if [[ -n "${REST_WAIT:-}" ]]; then
  # A table whose late rows are folded into their days: a fold follows the
  # merges of a quiet table and merges follow a fold. The server is left
  # until nothing of either kind is under way or waits, at three looks ten
  # seconds apart.
  REST_FROM=$(date +%s)
  quiet=0
  until [[ $quiet -ge 3 ]]; do
    if [[ "$(tail -n 1 "$LOG.stats.jsonl" | python3 -c 'import sys, json; d = json.loads(sys.stdin.read()); print(d.get("merges_in_flight", 0) + d.get("old_merges_in_flight", 0) + d.get("old_rows_waiting", 0))')" == 0 ]]; then quiet=$((quiet + 1)); else quiet=0; fi
    sleep 10
  done
  tail -n 1 "$LOG.stats.jsonl" | python3 -c "
import sys, json
d = json.loads(sys.stdin.read())
print(json.dumps({'label': '$LABEL', 'rest_waited_s': $(date +%s) - $REST_FROM, **{k: d.get(k) for k in ('folds', 'fold_rows', 'fold_files', 'old_merges', 'old_rows_merged', 'merges', 'rows_merged', 'merge_commits', 'merge_failures', 'cpu_user_s', 'cpu_sys_s', 'rss_bytes')}}))" >> "$(dirname "$OUT")/settled.jsonl"
fi
if [[ -n "${SERVE_STOP:-}" ]]; then
  $SERVE_STOP >/dev/null 2>&1
else
  kill -TERM "$SERVER" 2>/dev/null
fi
wait "$SERVER" 2>/dev/null
[[ $RC -eq 0 ]] || tail -3 "$LOG.loadgen.log"
echo "e2e $LABEL done rc=$RC"
