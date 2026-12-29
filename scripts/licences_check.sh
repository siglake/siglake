#!/usr/bin/env bash
# licences_check.sh <archive or directory>...
#
# What a release gives a program with, given without its source: a release's
# archive (.tar.gz) is to hold siglake-licenses/, and an image
# /usr/share/doc/siglake/, with three files in it:
#
#   LICENSE                   the licence of siglake, as this checkout has it
#   NOTICE                    what else siglake is to say, the same
#   THIRD-PARTY-NOTICES.txt   the crates built into the program and their
#                             notices (scripts/notices.py)
#
# A directory is one that holds the three. The release's workflow and
# scripts/release_node.sh run this on the image and on every archive before
# they push or publish any (.github/workflows/publish.yml), and
# scripts/client_programs.sh on each archive it makes. The last line is
# LICENCES-OK with how many were looked at, or LICENCES-FAILED with what is
# missing of which, and then it ends with 1.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
[[ $# -gt 0 ]] || { echo "LICENCES-FAILED name an archive or a directory"; exit 1; }
fail() { echo "LICENCES-FAILED $*"; exit 1; }
# The file $2 of $1, an archive or a directory.
of() { if [[ -d "$1" ]]; then cat "$1/$2"; else tar -xzOf "$1" "siglake-licenses/$2"; fi 2> /dev/null; }
for one in "$@"; do
  [[ -e "$one" ]] || fail "there is no $one"
  for name in LICENSE NOTICE; do
    of "$one" "$name" | cmp -s - "$ROOT/$name" || fail "$one has no $name, or another than this checkout's"
  done
  CRATES="$(of "$one" THIRD-PARTY-NOTICES.txt | grep -cE '^[^ ]+ [0-9][^ ]*: .*: https?://')"
  [[ "$CRATES" -gt 0 ]] || fail "$one has no THIRD-PARTY-NOTICES.txt, or one that names no crate"
  echo "$one: LICENSE, NOTICE and the notices of $CRATES crates"
done
echo "LICENCES-OK $#"
