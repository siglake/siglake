#!/usr/bin/env bash
# release_node.sh <version> <commit>
#
# Run ON a node, from a clean checkout of the commit, which scripts/release.sh
# puts under /data/release/<version>/src. In order, and stopping at the first
# that fails:
#
#   1. the checkout says the version (scripts/set_version.py sets it), and
#      the changelog has it; a release candidate (<version>-rc.<n>) goes by
#      the entry of the release it is a candidate for
#   2. both programs built from their lock files, and every test run; the
#      client alone (client/) tested as well, and built for this machine's
#      architecture as a release has it (scripts/client_programs.sh: linked
#      with musl by cargo zigbuild, which is installed here if it is not)
#   3. the programs say the version and the commit, and siglake has the
#      commands that ask a reader
#   4. the image built from the same checkout, its programs compiled by
#      the compiler the checkout names (rust-toolchain.toml), and the two
#      programs taken out of it into a tarball: the image and the tarball
#      each with the licence and the notices of the crates built in
#      (scripts/licences_check.sh)
#   5. every program run from the image, all three kinds through one server,
#      each table counted (scripts/image_check.sh)
#   6. the image pushed to the registry under the version and this
#      machine's architecture (siglake:<version>-arm64 or -amd64), and the
#      two programs put in the store as a tarball of that architecture with
#      its checksum, and the client alone beside it
#      (siglake-client-<version>-linux-<arch>.tar.gz). The one name
#      siglake:<version> is made of the architectures' images afterwards
#      (scripts/release_manifest.sh). The client for macOS is built on a
#      Mac, by the tag's workflow only (.github/workflows/publish.yml).
#
# Where the image and the programs go is told by scripts/release.sh:
# RELEASE_IMAGE is the image's name in its registry, without a tag, and
# RELEASE_STORE the place in the object store the tarballs are put under. A
# registry of Amazon's is logged in to here; any other the machine is to be
# logged in to already.
#
# What it did is written to /data/release/<version>/release.json. Nothing is
# pushed unless every step before the push held.
set -uo pipefail
V="${1:?a version}"; COMMIT="${2:?a commit}"
OUT="/data/release/$V"; SRC="$OUT/src"
IMAGE="${RELEASE_IMAGE:?the name of the image in its registry, without a tag}"
STORE="${RELEASE_STORE:?where in the object store the programs go, as s3://bucket/prefix}"
source ~/.cargo/env
export SIGLAKE_COMMIT="$COMMIT"
step() { echo "== $* $(date -u +%H:%M:%S)"; }
fail() { echo "RELEASE-FAILED $V: $*"; exit 1; }
case "$(uname -m)" in
  aarch64) ARCH=arm64 ;;
  x86_64) ARCH=amd64 ;;
  *) fail "no release is made for a $(uname -m)" ;;
esac
passed() { grep -E "^test result: ok" "$1" | awk '{s += $4} END {print s + 0}'; }
cd "$SRC" || fail "no checkout at $SRC"

step "1. the checkout says the version"
grep -q "^version = \"$V\"$" Cargo.toml && grep -q "^version = \"$V\"$" query/Cargo.toml && grep -q "^version = \"$V\"$" client/Cargo.toml || fail "Cargo.toml, query/Cargo.toml and client/Cargo.toml do not all say $V"
grep -q "^## ${V%-rc.*}" CHANGELOG.md || fail "CHANGELOG.md has no entry for ${V%-rc.*}"

step "2. build and tests, from the lock files"
if [ -r /data/pg/url ]; then export SIGLAKE_TEST_CATALOG="$(cat /data/pg/url)"; fi
if [ -r /data/pg/url ] && [ -s /data/pg/ca.crt ]; then
  export SIGLAKE_TEST_CATALOG_TLS="$(cat /data/pg/url)?sslmode=require" SIGLAKE_CATALOG_CA=/data/pg/ca.crt
fi
( CARGO_TARGET_DIR="$OUT/target" cargo build --release --locked ) > "$OUT/build-core.log" 2>&1 || fail "the build of siglake, see $OUT/build-core.log"
( CARGO_TARGET_DIR="$OUT/target" cargo test --release --locked ) > "$OUT/test-core.log" 2>&1 || fail "the tests of siglake, see $OUT/test-core.log"
( cd query && CARGO_TARGET_DIR="$OUT/target-query" cargo build --release --locked ) > "$OUT/build-query.log" 2>&1 || fail "the build of siglake-query, see $OUT/build-query.log"
( cd query && CARGO_TARGET_DIR="$OUT/target-query" cargo test --release --locked --no-run ) >> "$OUT/build-query.log" 2>&1 || fail "the build of siglake-query's tests, see $OUT/build-query.log"
# The reader's tests are held to 20 GB, in a shell of their own since the limit cannot be raised again.
( ulimit -v 20000000; cd query && CARGO_TARGET_DIR="$OUT/target-query" cargo test --release --locked ) > "$OUT/test-query.log" 2>&1 || fail "the tests of siglake-query, see $OUT/test-query.log"
( cd client && CARGO_TARGET_DIR="$OUT/target-client" cargo test --release --locked ) > "$OUT/test-client.log" 2>&1 || fail "the tests of the client alone, see $OUT/test-client.log"
CORE_TESTS="$(passed "$OUT/test-core.log")"; QUERY_TESTS="$(passed "$OUT/test-query.log")"; CLIENT_TESTS="$(passed "$OUT/test-client.log")"
echo "tests passed: $CORE_TESTS of siglake, $QUERY_TESTS of siglake-query, $CLIENT_TESTS of the client alone"
[[ "$CORE_TESTS" -gt 0 && "$QUERY_TESTS" -gt 0 && "$CLIENT_TESTS" -gt 0 ]] || fail "no tests ran"
# The client alone as a release has it, built before anything is pushed.
if ! cargo zigbuild --help > /dev/null 2>&1; then
  python3 -m venv "$OUT/zig" && "$OUT/zig/bin/pip" install -q ziglang==0.17.1 cargo-zigbuild==0.25.0 > "$OUT/zig-install.log" 2>&1 || fail "cargo zigbuild could not be installed, see $OUT/zig-install.log"
  export PATH="$OUT/zig/bin:$PATH"
fi
CARGO_TARGET_DIR="$OUT/target-client" scripts/client_programs.sh "$V" "$COMMIT" "$OUT/client" "$(uname -m)-unknown-linux-musl" > "$OUT/client-programs.log" 2>&1 || fail "the client alone, see $OUT/client-programs.log"
CLIENT_TAR="siglake-client-$V-linux-$ARCH.tar.gz"
[[ -s "$OUT/client/$CLIENT_TAR" && -s "$OUT/client/$CLIENT_TAR.sha256" ]] || fail "no $CLIENT_TAR"
tail -n 2 "$OUT/client-programs.log"

step "3. the programs say the version"
[[ "$("$OUT/target/release/siglake" --version)" == "siglake $V ($COMMIT)" ]] || fail "siglake --version says $("$OUT/target/release/siglake" --version)"
[[ "$("$OUT/target-query/release/siglake-query" --version)" == "siglake-query $V ($COMMIT)" ]] || fail "siglake-query --version says $("$OUT/target-query/release/siglake-query" --version)"
"$OUT/target/release/siglake" sql --help | grep -q -- "--endpoint" || fail "siglake has no sql"

step "4. the image"
if ! command -v docker > /dev/null; then
  sudo dnf install -y -q docker > "$OUT/docker-install.log" 2>&1 || fail "docker could not be installed"
  # The image's layers and its build go on the machine's own disk, not its small root volume.
  sudo mkdir -p /etc/docker /data/docker
  echo '{"data-root": "/data/docker"}' | sudo tee /etc/docker/daemon.json > /dev/null
fi
sudo systemctl start docker || fail "docker does not start"
sudo docker build -f deploy/Dockerfile --build-arg SIGLAKE_COMMIT="$COMMIT" \
  --build-arg RUST_IMAGE=public.ecr.aws/docker/library/rust:1-bookworm --build-arg RUNTIME_IMAGE=public.ecr.aws/docker/library/debian:bookworm-slim \
  -t "siglake:$V" . > "$OUT/image-build.log" 2>&1 || fail "the image's build, see $OUT/image-build.log"
[[ "$(sudo docker run --rm "siglake:$V" --version)" == "siglake $V ($COMMIT)" ]] || fail "the image's siglake says another version"
[[ "$(sudo docker run --rm --entrypoint /usr/local/bin/siglake-query "siglake:$V" --version)" == "siglake-query $V ($COMMIT)" ]] || fail "the image's siglake-query says another version"
# `siglake query` is how the reader is started: the image's siglake finds the reader's program beside it.
sudo docker run --rm "siglake:$V" query --help 2> /dev/null | grep -q -- "--listen" || fail "the image's siglake query does not start the reader's program"
sudo docker run --rm "siglake:$V" sql --help 2> /dev/null | grep -q -- "--endpoint" || fail "the image's siglake has no sql"
# The two programs as the image holds them: each names its compiler, which
# is to be the one the tests above were built by. They are put in the store
# in step 6, for a machine without containers, with what the image holds of
# licences.
mkdir -p "$OUT/bin/siglake-licenses"
CID="$(sudo docker create "siglake:$V")"
sudo docker cp "$CID:/usr/local/bin/siglake" "$OUT/bin/siglake" && sudo docker cp "$CID:/usr/local/bin/siglake-query" "$OUT/bin/siglake-query" || fail "the programs could not be taken out of the image"
sudo docker cp "$CID:/usr/share/doc/siglake/." "$OUT/bin/siglake-licenses" || fail "the image has no licence"
sudo docker rm "$CID" > /dev/null
sudo chown -R "$(id -u):$(id -g)" "$OUT/bin"
RUSTC="$(rustc --version)"
grep -q "^channel = \"$(echo "$RUSTC" | cut -d' ' -f2)\"$" rust-toolchain.toml || fail "this machine compiles with $RUSTC, which rust-toolchain.toml does not name"
for program in siglake siglake-query; do
  readelf -p .comment "$OUT/bin/$program" | grep -qF "rustc version ${RUSTC#rustc }" || fail "the image's $program was not compiled by $RUSTC"
done
echo "compiled by $RUSTC, the tests and the image alike"
TAR="siglake-$V-linux-$ARCH.tar.gz"
tar --owner=0 --group=0 --numeric-owner -C "$OUT/bin" -czf "$OUT/$TAR" siglake siglake-query siglake-licenses || fail "no tarball of the programs"
( cd "$OUT" && sha256sum "$TAR" > "$TAR.sha256" )
scripts/licences_check.sh "$OUT/bin/siglake-licenses" "$OUT/$TAR" || fail "the image or its tarball lacks a licence"

step "5. every program from the image, end to end"
# A name a workspace may have, and a new one for each try.
LABEL="rel$(echo "$V" | tr -cd '0-9a-z')_$(date -u +%H%M%S)"
"$SRC/scripts/image_check.sh" "siglake:$V" "$LABEL" "$V" > "$OUT/image-check.log" 2>&1
CHECK="$(grep '^{' "$OUT/image-check.log" | tail -n 1)"
echo "$CHECK" | grep -q '"same": true' || fail "the image's check, see $OUT/image-check.log"

step "6. push"
"$SRC/scripts/registry_login.sh" "$IMAGE" || fail "no login to the registry"
sudo docker tag "siglake:$V" "$IMAGE:$V-$ARCH"
sudo docker push "$IMAGE:$V-$ARCH" > "$OUT/image-push.log" 2>&1 || fail "the push, see $OUT/image-push.log"
DIGEST="$(sudo docker inspect --format '{{index .RepoDigests 0}}' "$IMAGE:$V-$ARCH")"
# The two programs as the image holds them, for a machine without containers.
aws s3 cp --only-show-errors "$OUT/$TAR" "$STORE/$V/$TAR" && aws s3 cp --only-show-errors "$OUT/$TAR.sha256" "$STORE/$V/$TAR.sha256" || fail "the programs could not be put in the store"
# The client alone, as step 2 built it.
aws s3 cp --only-show-errors "$OUT/client/$CLIENT_TAR" "$STORE/$V/$CLIENT_TAR" && aws s3 cp --only-show-errors "$OUT/client/$CLIENT_TAR.sha256" "$STORE/$V/$CLIENT_TAR.sha256" || fail "the client could not be put in the store"

python3 - "$V" "$COMMIT" "$IMAGE:$V-$ARCH" "$DIGEST" "$CORE_TESTS" "$QUERY_TESTS" "$STORE/$V/$TAR" "$(cut -d' ' -f1 "$OUT/$TAR.sha256")" "$CHECK" "$(uname -m)" "$RUSTC" "$ARCH" \
  "$CLIENT_TESTS" "$STORE/$V/$CLIENT_TAR" "$(cut -d' ' -f1 "$OUT/client/$CLIENT_TAR.sha256")" > "$OUT/release.json" <<'PY'
import datetime, json, sys
version, commit, image, digest, core, query, tarball, sha256, check, machine, compiler, arch, client, client_tarball, client_sha256 = sys.argv[1:16]
print(json.dumps({
    "version": version, "commit": commit, "released_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "image": image, "digest": digest, "arch": arch, "architecture": machine, "compiler": compiler, "programs": tarball, "programs_sha256": sha256,
    "client": client_tarball, "client_sha256": client_sha256,
    "tests_passed": {"siglake": int(core), "siglake-query": int(query), "siglake-client": int(client)}, "image_check": json.loads(check),
}, indent=1))
PY
cat "$OUT/release.json"
echo "RELEASE-DONE $V $(date -u +%H:%M:%S)"
