#!/usr/bin/env bash
# client_programs.sh <version> <commit> <out directory> <target>...
#
# The client alone (client/): the one program `siglake` with the commands
# that ask a reader (sql, tables, describe, explain, status, mcp, profile)
# and none of a server's, for a person's own machine and an agent's. Built
# from its lock file for each target named, with the commit it is built
# from (SIGLAKE_COMMIT), and left in <out directory> as a release names it:
#
#   siglake-client-<version>-<system>-<arch>.tar.gz          the one program `siglake`, and
#                                                            siglake-licenses/: LICENSE, NOTICE and the
#                                                            notices of the crates built into it
#   siglake-client-<version>-<system>-<arch>.tar.gz.sha256
#
#   aarch64-unknown-linux-musl   linux-arm64     x86_64-unknown-linux-musl   linux-amd64
#   aarch64-apple-darwin         macos-arm64     x86_64-apple-darwin         macos-amd64
#
# For Linux it is linked with musl, as one file that needs nothing else of
# the machine it runs on, by `cargo zigbuild` (pip install ziglang
# cargo-zigbuild), which does that on a machine of either architecture. For
# macOS it is built by cargo on a Mac, with Apple's own linker and
# libraries; the release's workflow does that (.github/workflows/publish.yml).
#
# A program that this machine can run is asked its version, which is to be
# `siglake <version> (<commit>)`, and a server's command, which it is to
# answer with exit 19: it holds the client only. RUN_<TARGET> names what
# runs a program of another processor here (RUN_X86_64_UNKNOWN_LINUX_MUSL=
# qemu-x86_64-static), and a program nothing here runs is said so.
# CARGO_TARGET_DIR is where it is built (client/target unless said).
#
# Run from anywhere in the checkout. The last line is CLIENT-PROGRAMS-DONE
# with the files' names, or CLIENT-PROGRAMS-FAILED with why.
set -uo pipefail
V="${1:?a version}"; COMMIT="${2:?a commit}"; OUT="${3:?a directory for the files}"; shift 3
[[ $# -gt 0 ]] || { echo "CLIENT-PROGRAMS-FAILED name a target"; exit 1; }
fail() { echo "CLIENT-PROGRAMS-FAILED $*"; exit 1; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$OUT" && OUT="$(cd "$OUT" && pwd)" || fail "no directory $OUT"
cd "$ROOT/client" || fail "no client/ in $ROOT"
grep -q "^version = \"$V\"$" Cargo.toml || fail "client/Cargo.toml does not say $V"
export SIGLAKE_COMMIT="$COMMIT"
BUILT="${CARGO_TARGET_DIR:-$ROOT/client/target}"
# Owned by nobody of this machine's, in GNU tar's words or in BSD tar's.
if tar --version 2> /dev/null | grep -q "GNU tar"; then OWNER=(--owner=0 --group=0 --numeric-owner); else OWNER=(--uid 0 --gid 0 --numeric-owner); fi
sum() { if command -v sha256sum > /dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi; }
NAMES=()
for TARGET in "$@"; do
  case "$TARGET" in
    aarch64-unknown-linux-musl) NAME=linux-arm64 ;;
    x86_64-unknown-linux-musl) NAME=linux-amd64 ;;
    aarch64-apple-darwin) NAME=macos-arm64 ;;
    x86_64-apple-darwin) NAME=macos-amd64 ;;
    *) fail "no client is released for $TARGET" ;;
  esac
  rustup target add "$TARGET" > /dev/null 2>&1 || fail "the compiler has no $TARGET"
  if [[ "$TARGET" == *-apple-darwin && "$(uname -s)" == Darwin ]]; then HOW=build; else HOW=zigbuild; fi
  if [[ "$HOW" == zigbuild ]]; then cargo zigbuild --help > /dev/null 2>&1 || fail "$TARGET is built here by cargo zigbuild, which is not installed (pip install ziglang cargo-zigbuild)"; fi
  cargo "$HOW" --release --locked --target "$TARGET" > "$OUT/build-$NAME.log" 2>&1 || fail "the build for $TARGET, see $OUT/build-$NAME.log"
  PROGRAM="$BUILT/$TARGET/release/siglake"
  [[ -x "$PROGRAM" ]] || fail "no program at $PROGRAM"
  # What runs it here: nothing more for this machine's own kind, an emulator where one is named.
  RUNNER_NAME="RUN_$(echo "$TARGET" | tr 'a-z-' 'A-Z_')"
  RUNNER="${!RUNNER_NAME:-}"
  case "$(uname -s)-$(uname -m)" in
    Linux-aarch64) OWN=aarch64-unknown-linux-musl ;;
    Linux-x86_64) OWN=x86_64-unknown-linux-musl ;;
    Darwin-arm64) OWN=aarch64-apple-darwin ;;
    Darwin-x86_64) OWN=x86_64-apple-darwin ;;
    *) OWN= ;;
  esac
  if [[ "$TARGET" == "$OWN" || -n "$RUNNER" ]]; then
    # shellcheck disable=SC2086
    SAYS="$($RUNNER "$PROGRAM" --version)" || fail "the program for $TARGET does not run"
    [[ "$SAYS" == "siglake $V ($COMMIT)" ]] || fail "the program for $TARGET says $SAYS"
    # shellcheck disable=SC2086
    $RUNNER "$PROGRAM" ingest > /dev/null 2>&1; RC=$?
    [[ $RC -eq 19 ]] || fail "the program for $TARGET answers a server's command with exit $RC, not 19"
    echo "$NAME: $SAYS, run here${RUNNER:+ by $RUNNER}"
  else
    echo "$NAME: built, and not run: nothing here runs a program for $TARGET"
  fi
  if [[ "$TARGET" == *-linux-musl ]] && command -v file > /dev/null; then
    file -b "$PROGRAM" | grep -q "statically linked\|static-pie linked" || fail "the program for $TARGET is not one file that needs nothing else: $(file -b "$PROGRAM")"
  fi
  # Its licence, and the notices of the crates that are in it, which are not the same for every system.
  WITH="$OUT/with-$NAME"
  mkdir -p "$WITH/siglake-licenses" && cp "$ROOT/LICENSE" "$ROOT/NOTICE" "$WITH/siglake-licenses/" || fail "no licence for $TARGET"
  python3 "$ROOT/scripts/notices.py" --target "$TARGET" "$WITH/siglake-licenses/THIRD-PARTY-NOTICES.txt" Cargo.toml || fail "no notices for $TARGET"
  TAR="siglake-client-$V-$NAME.tar.gz"
  tar "${OWNER[@]}" -czf "$OUT/$TAR" -C "$(dirname "$PROGRAM")" siglake -C "$WITH" siglake-licenses || fail "no tarball for $TARGET"
  "$ROOT/scripts/licences_check.sh" "$OUT/$TAR" || fail "the tarball for $TARGET lacks its licence"
  ( cd "$OUT" && sum "$TAR" > "$TAR.sha256" ) || fail "no checksum for $TARGET"
  NAMES+=("$TAR")
done
echo "CLIENT-PROGRAMS-DONE ${NAMES[*]}"
