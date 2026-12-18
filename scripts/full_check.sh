#!/usr/bin/env bash
# full_check.sh <label> [<release whose programs are tried too>]
#
# A server that is full, and what becomes of the requests it has no room
# for. Run ON a node with the test catalog (scripts/pg_up.sh): each pass is
# scripts/catalog_away_check.sh with the catalog's database away for 90
# seconds under all the load one generator can send and the server allowed
# 4 GiB of its log behind rows that wait for a commit, which it reaches in
# some twenty seconds. From then until the database is back its workers
# hold what they have and its memory for requests is all taken.
#
#   <label>r  the server on its defaults and a sender that gives a request
#             ten seconds: the requests the server has no room for are told
#             to send again within --max-wait-secs, and none is given up
#   <label>g  the server letting a request wait however long
#             (--max-wait-secs 0) and a sender that gives a request up
#             after two seconds and sends it again, as a collector does:
#             whatever the server took is in its table all the same
#   <label>o  the same as g with a release's programs, when one is named
#
# Each appends its line to /data/results/catalog-away-check.jsonl: see
# "told_to_send_again_for_want_of_room", "longest_wait_for_room_s", "load"
# and "nothing_lost" there.
set -uo pipefail
cd ~/siglake
L="${1:?a label}"; OLD="${2:-}"
export RATE=3000000
FULL="--max-uncommitted-mb 4096"
TIMEOUT=10 SERVE_EXTRA="$FULL" timeout 1500 scripts/catalog_away_check.sh "${L}r" || { echo "the pass ${L}r did not run to its end"; exit 1; }
TIMEOUT=2 SERVE_EXTRA="$FULL --max-wait-secs 0" timeout 1500 scripts/catalog_away_check.sh "${L}g" || { echo "the pass ${L}g did not run to its end"; exit 1; }
if [[ -n "$OLD" ]]; then
  eval "$(scripts/release_programs.sh "$OLD")"
  TIMEOUT=2 SERVE_EXTRA="$FULL" timeout 1500 scripts/catalog_away_check.sh "${L}o"
fi
echo "FULL-CHECK-DONE $L $(date -u +%H:%M:%S)"
