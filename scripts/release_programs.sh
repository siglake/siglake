#!/usr/bin/env bash
# release_programs.sh <version>
#
# Run ON a node: fetch the two programs of a release for this machine's
# architecture as the release put them in the store
# (scripts/release_node.sh), check them against their checksum,
# and leave them under /data/release-bin/<version>/. A benchmark script is
# then told to use them and not the machine's own build:
#
#   eval "$(scripts/release_programs.sh 0.1.0-test.2)"
#   scripts/defaults_round.sh <label>
#
# What it prints is the setting, SIGLAKE_BIN, as an export: the reader's
# program is the siglake-query beside it, where `siglake query` looks for
# it. What the programs say they are goes to the error stream. A release
# before 1.0.1 has no `siglake query`, which is how these scripts start a
# reader: such a release is measured by the scripts of its own tag.
#
# RELEASE_PUBLISHED=1 fetches instead the programs the release on GitHub
# holds, which the tag's workflow built (.github/workflows/publish.yml), and
# keeps them apart under /data/release-bin/<version>-published/: the same
# source and compiler as the ones a test machine built before the tag, and
# not the same bytes.
set -euo pipefail
V="${1:?a version}"
case "$(uname -m)" in
  aarch64) ARCH=arm64 ;;
  x86_64) ARCH=amd64 ;;
  *) echo "no release is made for a $(uname -m)" >&2; exit 1 ;;
esac
TAR="siglake-$V-linux-$ARCH.tar.gz"
if [[ -n "${RELEASE_PUBLISHED:-}" ]]; then
  DIR="/data/release-bin/$V-published"
  mkdir -p "$DIR"
  cd "$DIR"
  URL="https://github.com/siglake/siglake/releases/download/v$V"
  curl -fsSL --retry 3 -o "$TAR" "$URL/$TAR"
  curl -fsSL --retry 3 -o "$TAR.sha256" "$URL/$TAR.sha256"
else
  BUCKET=${SIGLAKE_TEST_BUCKET}
  DIR="/data/release-bin/$V"
  mkdir -p "$DIR"
  cd "$DIR"
  aws s3 cp --only-show-errors "s3://$BUCKET/dist/$V/$TAR" "$TAR"
  aws s3 cp --only-show-errors "s3://$BUCKET/dist/$V/$TAR.sha256" "$TAR.sha256"
fi
sha256sum -c "$TAR.sha256" >&2
tar -xzf "$TAR"
[[ "$(./siglake --version)" == "siglake $V "* ]] || { echo "siglake says $(./siglake --version)" >&2; exit 1; }
[[ "$(./siglake-query --version)" == "siglake-query $V "* ]] || { echo "siglake-query says $(./siglake-query --version)" >&2; exit 1; }
./siglake query --help > /dev/null 2>&1 || { echo "the siglake of $V does not start its reader as siglake query: a release before 1.0.1" >&2; exit 1; }
echo "$(./siglake --version); $(./siglake-query --version)" >&2
echo "export SIGLAKE_BIN=$DIR/siglake"
