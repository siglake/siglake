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
#     flipped  one byte of the third request is another. A server told
#              `--wal-stop-at-damage` is to end by itself, name the file
#              and the flag, leave the file's bytes as they were and keep
#              nothing. A server told nothing is to start with the 120
#              rows of the other four, say that the log is damaged in that
#              file and that a request in the bytes it left out may have
#              been acknowledged, keep the file as it was found under
#              `damaged` in its `--wal-dir`, byte for byte, and count one
#              file and its bytes on `/metrics`. Started once more it is to
#              find nothing damaged, and to count what is kept still, which
#              is there as it was.
#     hole     the bytes from the middle of the second request to the middle
#              of the fourth are nothing, as blocks never written read: the
#              same, and 60 rows.
#     last     one byte of the fifth request, the last of the file, is
#              another, with nothing whole after it: no stop of the server
#              leaves that at the end of a file. The same, and 100 rows.
#     alone    the file is its first request alone, and one byte of that
#              is another: the same, with no rows, and the file is in the
#              log no longer once it is kept.
#   what the bytes of a request can and cannot make a start do, each on a
#   copy:
#     within   the file ends in the middle of a request whose bytes, as its
#              sender sent them, hold a whole request of the log, checksum
#              and all. That is not told from a request whose length damage
#              changed, with acknowledged requests after it, and is said as
#              damage: as flipped, with the 30 rows before it and the 30 of
#              the request found; and both starts say that whoever sends a
#              request can bring this about, and that nothing acknowledged
#              is known to be lost.
#     says     one byte of the second request is another, and after it
#              stands a request, whole by its checksum, that says it
#              decompresses to 2^62 bytes. As flipped, with 130 rows; and
#              the start that goes on says that request is larger than any
#              a server takes, where it could have asked the machine for
#              the bytes and ended.
#   what a loss of power leaves at a file's end, each on a copy that ends
#   whole after its fourth request (100 rows), for a server told
#   `--wal-stop-at-damage`, which is to start, read the 100 rows back and
#   keep nothing:
#     unwritten   blocks are set aside at the file's end and never written
#                 (`fallocate`: the directory's file system must be one
#                 that does that, and says so when asked): the start says
#                 one segment ended in bytes its file system never wrote,
#                 and one in a length without its bytes, which is the rest
#                 of the block the fourth request ends in.
#     lengthened  the file is nine bytes longer, of nothing: the start says
#                 one segment ended in a length without its bytes, nine.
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
for copy in torn nothing flipped hole last alone within says unwritten lengthened; do cp -r "$W/wal" "$W/$copy"; done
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
  if ready "$A" $pid; then
    # What it counts of damage, before it is stopped.
    curl -s --max-time 5 "http://$A/metrics" | grep "^siglake_wal_damaged" > "$W/$copy.metrics"
    kill -TERM $pid 2> /dev/null; wait $pid 2> /dev/null; echo ready
  else
    wait $pid 2> /dev/null; echo "ended $?"
  fi
}
counted() { awk -v name="siglake_$2" '$1 == name { print int($2) }' "$1" | head -n 1; }
python3 "$HERE/log_guard_check.py" cut "$(segment "$W/torn")" 4 12
TORN="$(start_on torn)"; TORN_ROWS="$(rows_of "$W/torn.log")"
TORN_SAID=false; grep -q "^1 wal segments ended torn" "$W/torn.log" && TORN_SAID=true
python3 "$HERE/log_guard_check.py" cut "$(segment "$W/nothing")" 0 12
NOTHING="$(start_on nothing)"
NOTHING_SAID=false; grep -q "^1 files of the log held no whole request and were deleted" "$W/nothing.log" && NOTHING_SAID=true
NOTHING_LEFT="$(find "$W/nothing" -name '*.wal' | wc -l)"

# --- damage -------------------------------------------------------------------
damaged() {  # <copy>: prints what was found as JSON fields
  local copy="$1" large sender file before size kept told stop_said unchanged none went rows said same files bytes kept_bytes after files_after kept_after still
  file="$(segment "$W/$copy")"; before="$(sha256sum < "$file")"; size="$(stat -c %s "$file")"
  kept="$W/$copy/damaged/$(basename "$(dirname "$file")")+$(basename "$file").kept"
  # Told to stop at damage.
  told="$(start_on "$copy" --wal-stop-at-damage)"
  stop_said=false; grep -q "the log is damaged in $file" "$W/$copy.log" && grep -q -- "--wal-stop-at-damage" "$W/$copy.log" && stop_said=true
  unchanged=false; [[ -f "$file" && "$(sha256sum < "$file")" == "$before" ]] && unchanged=true
  none=false; [[ ! -e "$W/$copy/damaged" ]] && none=true
  cp "$W/$copy.log" "$W/$copy.stopped.log"
  # Told nothing: it goes on, and keeps the file as it found it.
  went="$(start_on "$copy")"; rows="$(rows_of "$W/$copy.log")"
  said=false; grep -q "^the log is damaged in $file: .*may have been acknowledged, and is not in the table.*kept as it was found at $kept" "$W/$copy.log" && said=true
  same=false; [[ -f "$kept" && "$(sha256sum < "$kept")" == "$before" ]] && same=true
  large=false; grep -q "^the log is damaged in $file: .*is larger than any request a server takes" "$W/$copy.log" && large=true
  sender=false
  if grep -q "the log is damaged in $file: .*begin as a request that would end past the file's end, and a whole request lies after its beginning.*which whoever sends a request can bring about.*nothing that was acknowledged is known to be lost" "$W/$copy.stopped.log" \
    && grep -q "^the log is damaged in $file: .*begin as a request that would end past the file's end, and a whole request lies after its beginning.*which whoever sends a request can bring about.*nothing that was acknowledged is known to be lost" "$W/$copy.log"; then sender=true; fi
  files="$(counted "$W/$copy.metrics" wal_damaged_files)"; bytes="$(counted "$W/$copy.metrics" wal_damaged_bytes)"; kept_bytes="$(counted "$W/$copy.metrics" wal_damaged_kept_bytes)"
  cp "$W/$copy.log" "$W/$copy.went.log"
  # Started once more: nothing is damaged now, and what was kept is there and counted still.
  after="$(start_on "$copy")"
  files_after="$(counted "$W/$copy.metrics" wal_damaged_files)"; kept_after="$(counted "$W/$copy.metrics" wal_damaged_kept_bytes)"
  still=false; [[ -f "$kept" && "$(sha256sum < "$kept")" == "$before" && "$(find "$W/$copy/damaged" -type f | wc -l)" == 1 ]] && still=true
  echo "{\"file_bytes\":$size,\"told_to_stop\":\"$told\",\"stop_said\":$stop_said,\"file_unchanged\":$unchanged,\"stop_kept_nothing\":$none,\"start\":\"$went\",\"rows\":${rows:-null},\"said\":$said,\"kept_as_found\":$same,\"said_larger_than_a_server_takes\":$large,\"said_a_sender_can_bring_it_about\":$sender,\"damaged_files\":${files:-null},\"damaged_bytes\":${bytes:-null},\"kept_bytes\":${kept_bytes:-null},\"start_after\":\"$after\",\"damaged_files_after\":${files_after:-null},\"kept_bytes_after\":${kept_after:-null},\"kept_still\":$still}"
}
python3 "$HERE/log_guard_check.py" flip "$(segment "$W/flipped")" 2
FLIPPED="$(damaged flipped)"
python3 "$HERE/log_guard_check.py" nothing "$(segment "$W/hole")" 1 3
HOLE="$(damaged hole)"
python3 "$HERE/log_guard_check.py" flip "$(segment "$W/last")" 4
LAST="$(damaged last)"
python3 "$HERE/log_guard_check.py" cut "$(segment "$W/alone")" 1 0
python3 "$HERE/log_guard_check.py" flip "$(segment "$W/alone")" 0
ALONE="$(damaged alone)"

# --- what the bytes of a request can and cannot make a start do ---------------
python3 "$HERE/log_guard_check.py" within "$(segment "$W/within")" 2
WITHIN="$(damaged within)"
python3 "$HERE/log_guard_check.py" says "$(segment "$W/says")" 1
SAYS="$(damaged says)"

# --- what a loss of power leaves at a file's end -------------------------------
ended() {  # <copy> <words of a line>...: a server told to stop at damage on that copy; prints what was found as JSON
  local copy="$1" start rows said=true kept words; shift
  start="$(start_on "$copy" --wal-stop-at-damage)"; rows="$(rows_of "$W/$copy.log")"
  for words in "$@"; do grep -q "^1 wal segments ended in $words" "$W/$copy.log" || said=false; done
  kept="$(find "$W/$copy/damaged" -type f 2> /dev/null | wc -l)"
  echo "{\"start_told_to_stop\":\"$start\",\"rows_read_back\":${rows:-null},\"said\":$said,\"files_kept\":$kept}"
}
FILE="$(segment "$W/unwritten")"
python3 "$HERE/log_guard_check.py" cut "$FILE" 4 0
SET_ASIDE=false; fallocate -o "$(stat -c %s "$FILE")" -l 8192 "$FILE" 2> "$W/unwritten.fallocate" && SET_ASIDE=true
UNWRITTEN="$(ended unwritten "bytes their file system never wrote" "a length without its bytes")"
FILE="$(segment "$W/lengthened")"
python3 "$HERE/log_guard_check.py" cut "$FILE" 4 0
truncate -s +9 "$FILE"
LENGTHENED="$(ended lengthened "a length without its bytes, .*: the 9 bytes after")"

python3 - "$L" "$SECOND_RC" "$SECOND_SAID" "$SENT_RC" "$AFTER_READY" "${AFTER_ROWS:-}" "$TORN" "${TORN_ROWS:-}" "$TORN_SAID" "$NOTHING" "$NOTHING_SAID" "$NOTHING_LEFT" "$FLIPPED" "$HOLE" "$LAST" "$ALONE" "$WITHIN" "$SAYS" "$SET_ASIDE" "$UNWRITTEN" "$LENGTHENED" "$("$S" --version)" >> "$R/log-guard-check.jsonl" <<'PY'
import json, sys, time
(label, second_rc, second_said, sent_rc, after_ready, after_rows, torn, torn_rows, torn_said, nothing, nothing_said, nothing_left, flipped, hole, last, alone, within, says, set_aside, unwritten, lengthened, program) = sys.argv[1:]
yes = lambda said: said == "true"
num = lambda said: int(said) if said else None
flipped, hole, last, alone, within, says = json.loads(flipped), json.loads(hole), json.loads(last), json.loads(alone), json.loads(within), json.loads(says)
def as_written(found, rows):
    # Told to stop: ended by itself with an error (not by the check's patience), said why, left the file, kept nothing.
    # Told nothing: started with the rows that can be read, said what it left out, kept the file as it was found and
    # counted it; and the start after found nothing damaged, with what was kept there and counted still.
    return found["told_to_stop"].startswith("ended ") and found["told_to_stop"] not in ("ended 0", "ended 124") and found["stop_said"] and found["file_unchanged"] and found["stop_kept_nothing"] \
        and found["start"] == "ready" and found["rows"] == rows and found["said"] and found["kept_as_found"] \
        and found["damaged_files"] == 1 and (found["damaged_bytes"] or 0) > 0 and found["kept_bytes"] == found["file_bytes"] \
        and found["start_after"] == "ready" and found["damaged_files_after"] == 0 and found["kept_bytes_after"] == found["file_bytes"] and found["kept_still"]
out = {
    "check": "log-guard", "label": label, "program": program, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "second_server": {"exit": int(second_rc), "said_who_holds_it": yes(second_said)},
    "requests_taken_beside_it": int(sent_rc) == 0,
    "after_a_kill": {"started": yes(after_ready), "rows_read_back": num(after_rows)},
    "torn": {"start": torn, "rows_read_back": num(torn_rows), "said": yes(torn_said)},
    "nothing_whole": {"start": nothing, "said": yes(nothing_said), "files_left": int(nothing_left)},
    "flipped": flipped, "hole": hole, "flipped_in_the_last": last, "flipped_in_a_file_of_one": alone,
    "cut_short_holding_a_request": within,
    "found_and_says_more_than_a_server_takes": says,
    "never_written_at_the_end": dict(json.loads(unwritten), blocks_set_aside=yes(set_aside)), "a_length_without_its_bytes": json.loads(lengthened),
}
out["same"] = (out["second_server"]["exit"] not in (0, 124) and out["second_server"]["said_who_holds_it"] and out["requests_taken_beside_it"]
    and out["after_a_kill"] == {"started": True, "rows_read_back": 150}
    and out["torn"] == {"start": "ready", "rows_read_back": 100, "said": True}
    and out["nothing_whole"] == {"start": "ready", "said": True, "files_left": 0}
    and as_written(flipped, 120) and as_written(hole, 60) and as_written(last, 100) and as_written(alone, 0)
    and as_written(within, 60) and within["said_a_sender_can_bring_it_about"]
    and as_written(says, 130) and says["said_larger_than_a_server_takes"]
    and out["never_written_at_the_end"] == {"start_told_to_stop": "ready", "rows_read_back": 100, "said": True, "files_kept": 0, "blocks_set_aside": True}
    and out["a_length_without_its_bytes"] == {"start_told_to_stop": "ready", "rows_read_back": 100, "said": True, "files_kept": 0})
print(json.dumps(out))
PY
tail -n 1 "$R/log-guard-check.jsonl"
if tail -n 1 "$R/log-guard-check.jsonl" | grep -q '"same": true'; then rm -rf "${W:?}"; fi
