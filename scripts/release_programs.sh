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
# What it prints is the two settings, SIGLAKE_BIN and SIGLAKE_QUERY_BIN, as an
# export; what the programs say they are goes to the error stream.
set -euo pipefail
V="${1:?a version}"
BUCKET=${SIGLAKE_TEST_BUCKET}
case "$(uname -m)" in
  aarch64) ARCH=arm64 ;;
  x86_64) ARCH=amd64 ;;
  *) echo "no release is made for a $(uname -m)" >&2; exit 1 ;;
esac
TAR="siglake-$V-linux-$ARCH.tar.gz"
DIR="/data/release-bin/$V"
mkdir -p "$DIR"
cd "$DIR"
aws s3 cp --only-show-errors "s3://$BUCKET/dist/$V/$TAR" "$TAR"
aws s3 cp --only-show-errors "s3://$BUCKET/dist/$V/$TAR.sha256" "$TAR.sha256"
sha256sum -c "$TAR.sha256" >&2
tar -xzf "$TAR"
[[ "$(./siglake --version)" == "siglake $V "* ]] || { echo "siglake says $(./siglake --version)" >&2; exit 1; }
[[ "$(./siglake-query --version)" == "siglake-query $V "* ]] || { echo "siglake-query says $(./siglake-query --version)" >&2; exit 1; }
echo "$(./siglake --version); $(./siglake-query --version)" >&2
echo "export SIGLAKE_BIN=$DIR/siglake SIGLAKE_QUERY_BIN=$DIR/siglake-query"
