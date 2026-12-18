#!/usr/bin/env bash
# release_manifest.sh <version> <arch>...
#
# Run ON a node with docker, after scripts/release_node.sh has pushed the
# image of each architecture named, as <image>:<version>-<arch>: the one name
# <image>:<version> is made a list of them in the registry, so that a machine
# of either kind pulls its own by that name. RELEASE_IMAGE is the image's
# name in its registry, as release_node.sh was given it. The list is read back and is to
# name exactly the architectures asked for. Its last line is
#
#   RELEASE-MANIFEST-DONE <version> <digest of the list> <arch>...
set -uo pipefail
V="${1:?a version}"; shift
[[ $# -gt 0 ]] || { echo "RELEASE-MANIFEST-FAILED $V: name an architecture"; exit 1; }
IMAGE="${RELEASE_IMAGE:?the name of the image in its registry, without a tag}"
fail() { echo "RELEASE-MANIFEST-FAILED $V: $*"; exit 1; }
"$(dirname "$0")/registry_login.sh" "$IMAGE" || fail "no login to the registry"
REFS=()
for arch in "$@"; do REFS+=("$IMAGE:$V-$arch"); done
# A list of the name left on this machine by an earlier try is not added to.
sudo docker manifest rm "$IMAGE:$V" > /dev/null 2>&1
sudo docker manifest create "$IMAGE:$V" "${REFS[@]}" > /dev/null || fail "the list could not be made of ${REFS[*]}"
DIGEST="$(sudo docker manifest push "$IMAGE:$V")" || fail "the list could not be pushed"
HAS="$(sudo docker manifest inspect "$IMAGE:$V" | python3 -c 'import json, sys; print(" ".join(sorted(m["platform"]["architecture"] for m in json.load(sys.stdin)["manifests"])))')"
WANTED="$(printf '%s\n' "$@" | sort | tr '\n' ' ' | sed 's/ $//')"
[[ "$HAS" == "$WANTED" ]] || fail "the list names $HAS and not $WANTED"
echo "RELEASE-MANIFEST-DONE $V $DIGEST $HAS"
