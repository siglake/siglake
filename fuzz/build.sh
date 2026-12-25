#!/usr/bin/env bash
# The coverage-guided targets, built with the toolchain the programs are built with: a search needs to see which branches an input takes,
# and nothing else is asked of the compiler, so no other toolchain and no `cargo-fuzz` is needed.
#
#     fuzz/build.sh [TARGET_DIR]           # the program is TARGET_DIR/<this machine>/release/decoders
#     fuzz/build.sh test [TARGET_DIR]      # `cargo test`: the inputs that were found, and some from a seed, given to the targets
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
# The versions of everything the reader is built with, and with them those of all the writer has: no lock file of this directory's own is
# kept. `cargo test --release` here takes the file this leaves, and `tests/cases.rs` fails on any other.
[ Cargo.lock -nt ../query/Cargo.lock ] || cp ../query/Cargo.lock Cargo.lock
if [ "${1:-}" = test ]; then
    # The `log` target writes in $TMPDIR: beside the build, and not in /tmp, which may be memory.
    mkdir -p "${2:-target}/tmp"
    export TMPDIR
    TMPDIR=$(cd "${2:-target}/tmp" && pwd)
    exec cargo test --release --target-dir "${2:-target}"
fi
host=$(rustc -vV | sed -n 's/^host: //p')
export RUSTFLAGS="-Cpasses=sancov-module -Cllvm-args=-sanitizer-coverage-level=4 -Cllvm-args=-sanitizer-coverage-inline-8bit-counters -Cllvm-args=-sanitizer-coverage-pc-table -Cllvm-args=-sanitizer-coverage-trace-compares --cfg fuzzing -Ccodegen-units=1"
# The linker that comes with the toolchain: with every branch counted the planner's code is too large for others on some machines.
RUSTFLAGS+=" -Clink-arg=-B$(rustc --print sysroot)/lib/rustlib/$host/bin/gcc-ld -Clink-arg=-fuse-ld=lld"
case $host in x86_64-*) RUSTFLAGS+=" -Ctarget-cpu=x86-64-v3" ;; esac  # as `.cargo/config.toml` has it, which RUSTFLAGS takes the place of
# With --target the flags are not those of build scripts, which have no search to report to.
exec cargo build --release --features reader --bin decoders --target "$host" --target-dir "${1:-target}"
