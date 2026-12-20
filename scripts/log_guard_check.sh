#!/usr/bin/env bash
# log_guard_check.sh <label>
#
# The two guards of a server's write-ahead log (src/wal.rs; docs/running.md,
# "Stopping and starting again"), asked of the program itself. It needs no
# store and no catalog: every server here writes its rows nowhere (`--sink
# null`), and what a start read back of its log is what it says it replayed.
#
#   one server to a log's directory: beside a server that runs, a second
#     started on the same `--wal-dir` is to end by itself, say that another
#     server holds the log and which directory, and leave the first taking
#     requests. Once the first is killed (SIGKILL) a server is to start on
#     the directory with nothing cleared, and read back the five requests
#     the first had acknowledged and not committed (150 rows: 10, 20, 30,
#     40 and 50).
#   a torn end and damage, each on a copy of the log the killed server left:
#     torn     the file ended in the middle of its last request: the start
#              goes on with the 100 rows before it and says one segment
#              ended torn.
#     nothing  the file ended in the middle of its first request: the start
#              goes on with no rows and says one file was deleted.
#     flipped  one byte of the third request is another: the start is to end
#              by itself, name the file and `--wal-past-damage`, and leave
#              the file's bytes as they were. Told to read past it, it
#              starts with the 120 rows of the other four and says so.
#     hole     the bytes from the middle of the second request to the middle
#              of the fourth are nothing, as blocks never written read: the
#              same, and 60 rows past it.
#
# The line appended to /data/results/log-guard-check.jsonl has "same" true
# when everything was as written. Its directory, /data/log-guard-<label>,
# is left for looking at when it was not.
set -uo pipefail
L="${1:?a label}"
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
HERE="$(cd "$(dirname "$0")" && pwd)"
R=/data/results; W="/data/log-guard-$L"; A=127.0.0.1:4341; B=127.0.0.1:4342
mkdir -p "$R"
if [[ -e "$W" ]]; then echo "$W is there already"; exit 1; fi
for at in "$A" "$B"; do
  if curl -s -o /dev/null --max-time 2 "http://$at/readyz"; then echo "something answers at $at already"; exit 1; fi
done
mkdir -p "$W"
# One ingest thread, so one segment, which stays open, and its requests in the log, until the server is killed.
# Started with `&`, the server is the process `$!` names: the function's shell becomes it.
serve() { exec "$S" ingest --listen "$1" --sink null --wal-dir "$2" --ingest-threads 1 --max-segment-age-secs 600 "${@:3}"; }
# <address> <process>: ready, or that process has ended.
ready() { for _ in $(seq 100); do curl -sf -o /dev/null --max-time 2 "http://$1/readyz" && return 0; kill -0 "$2" 2> /dev/null || return 1; sleep 0.1; done; return 1; }
rows_of() { grep -o "replayed [0-9]* wal segments ([0-9]* rows" "$1" | grep -o "[0-9]* rows" | grep -o "[0-9]*" | head -n 1; }
segment() { find "$1" -name '*.wal' | head -n 1; }

# --- one server to a directory ------------------------------------------------
serve "$A" "$W/wal" > "$W/first.log" 2>&1 &
FIRST=$!
ready "$A" $FIRST || { echo "the first server did not start: $(tail -n 2 "$W/first.log")"; kill -9 $FIRST 2> /dev/null; exit 1; }
timeout 20 "$S" ingest --listen "$B" --sink null --wal-dir "$W/wal" --ingest-threads 1 > "$W/second.log" 2>&1
SECOND_RC=$?
SECOND_SAID=false; grep -q "another server holds the log in $W/wal (process $FIRST," "$W/second.log" && SECOND_SAID=true
python3 "$HERE/log_guard_check.py" send "$A" 10 20 30 40 50 > "$W/send.log" 2>&1
SENT_RC=$?
kill -9 $FIRST; wait $FIRST 2> /dev/null
for copy in torn nothing flipped hole; do cp -r "$W/wal" "$W/$copy"; done
serve "$A" "$W/wal" > "$W/after.log" 2>&1 &
AFTER=$!
AFTER_READY=false; ready "$A" $AFTER && AFTER_READY=true
kill -TERM $AFTER 2> /dev/null; wait $AFTER 2> /dev/null
AFTER_ROWS="$(rows_of "$W/after.log")"

# --- a torn end, and a file of nothing whole ----------------------------------
start_on() {  # <copy> [flags]: a server on that copy; says ready or its exit status
  local copy="$1"; shift
  serve "$A" "$W/$copy" "$@" > "$W/$copy.log" 2>&1 &
  local pid=$!
  if ready "$A" $pid; then kill -TERM $pid 2> /dev/null; wait $pid 2> /dev/null; echo ready; else wait $pid 2> /dev/null; echo "ended $?"; fi
}
python3 "$HERE/log_guard_check.py" cut "$(segment "$W/torn")" 4 12
TORN="$(start_on torn)"; TORN_ROWS="$(rows_of "$W/torn.log")"
TORN_SAID=false; grep -q "^1 wal segments ended torn" "$W/torn.log" && TORN_SAID=true
python3 "$HERE/log_guard_check.py" cut "$(segment "$W/nothing")" 0 12
NOTHING="$(start_on nothing)"
NOTHING_SAID=false; grep -q "^1 files of the log held no whole request and were deleted" "$W/nothing.log" && NOTHING_SAID=true
NOTHING_LEFT="$(find "$W/nothing" -name '*.wal' | wc -l)"

# --- damage -------------------------------------------------------------------
damaged() {  # <copy> <rows past it>: prints what was found as JSON fields
  local copy="$1" file before refused said unchanged past rows past_said
  file="$(segment "$W/$copy")"; before="$(sha256sum < "$file")"
  refused="$(start_on "$copy")"
  said=false; grep -q "the log is damaged in $file" "$W/$copy.log" && grep -q -- "--wal-past-damage" "$W/$copy.log" && said=true
  unchanged=false; [[ -f "$file" && "$(sha256sum < "$file")" == "$before" ]] && unchanged=true
  cp "$W/$copy.log" "$W/$copy.refused.log"
  past="$(start_on "$copy" --wal-past-damage)"; rows="$(rows_of "$W/$copy.log")"
  past_said=false; grep -q "^damage in 1 wal segments was read past" "$W/$copy.log" && past_said=true
  echo "{\"start\":\"$refused\",\"said\":$said,\"file_unchanged\":$unchanged,\"told_to_read_past\":\"$past\",\"rows\":${rows:-null},\"said_past\":$past_said}"
}
python3 "$HERE/log_guard_check.py" flip "$(segment "$W/flipped")" 2
FLIPPED="$(damaged flipped)"
python3 "$HERE/log_guard_check.py" nothing "$(segment "$W/hole")" 1 3
HOLE="$(damaged hole)"

python3 - "$L" "$SECOND_RC" "$SECOND_SAID" "$SENT_RC" "$AFTER_READY" "${AFTER_ROWS:-}" "$TORN" "${TORN_ROWS:-}" "$TORN_SAID" "$NOTHING" "$NOTHING_SAID" "$NOTHING_LEFT" "$FLIPPED" "$HOLE" "$("$S" --version)" >> "$R/log-guard-check.jsonl" <<'PY'
import json, sys, time
(label, second_rc, second_said, sent_rc, after_ready, after_rows, torn, torn_rows, torn_said, nothing, nothing_said, nothing_left, flipped, hole, program) = sys.argv[1:]
yes = lambda said: said == "true"
num = lambda said: int(said) if said else None
flipped, hole = json.loads(flipped), json.loads(hole)
def stopped(found, rows):
    # Ended by itself with an error (not by the check's patience), said why, left the file, and read past it when told.
    return found["start"].startswith("ended ") and found["start"] not in ("ended 0", "ended 124") and found["said"] and found["file_unchanged"] \
        and found["told_to_read_past"] == "ready" and found["rows"] == rows and found["said_past"]
out = {
    "check": "log-guard", "label": label, "program": program, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "second_server": {"exit": int(second_rc), "said_who_holds_it": yes(second_said)},
    "requests_taken_beside_it": int(sent_rc) == 0,
    "after_a_kill": {"started": yes(after_ready), "rows_read_back": num(after_rows)},
    "torn": {"start": torn, "rows_read_back": num(torn_rows), "said": yes(torn_said)},
    "nothing_whole": {"start": nothing, "said": yes(nothing_said), "files_left": int(nothing_left)},
    "flipped": flipped, "hole": hole,
}
out["same"] = (out["second_server"]["exit"] not in (0, 124) and out["second_server"]["said_who_holds_it"] and out["requests_taken_beside_it"]
    and out["after_a_kill"] == {"started": True, "rows_read_back": 150}
    and out["torn"] == {"start": "ready", "rows_read_back": 100, "said": True}
    and out["nothing_whole"] == {"start": "ready", "said": True, "files_left": 0}
    and stopped(flipped, 120) and stopped(hole, 60))
print(json.dumps(out))
PY
tail -n 1 "$R/log-guard-check.jsonl"
if tail -n 1 "$R/log-guard-check.jsonl" | grep -q '"same": true'; then rm -rf "$W"; fi
