# Contributing to Siglake

We welcome bug reports, documentation improvements, tests, and code changes.
Please follow our [Code of Conduct](CODE_OF_CONDUCT.md) when participating.

## Getting started

Check [existing issues](https://github.com/siglake/siglake/issues) before
opening one. For a bug, include the Siglake version (`siglake --version`), a
small reproduction, and the expected and actual behavior. Remove credentials
and sensitive data from logs. Report security vulnerabilities privately
using [SECURITY.md](SECURITY.md).

For a substantial feature or a change of design, open an issue to discuss
the approach before investing in an implementation. Small fixes can go
straight to a pull request.

## Build and test

Fork the repository and create a branch from `main`. Install Rust with
[rustup](https://rustup.rs/); it selects the toolchain pinned in
[`rust-toolchain.toml`](rust-toolchain.toml). There are two packages, each
with its own lock file: `siglake`, the program of ingest and compaction, at
the root, and the reader's program, `siglake-query`, in `query/`. The
reader is started as `siglake query`, which looks for its program beside
`siglake`: the last line puts it there.

```sh
cargo build --release --locked && cargo test --release --locked
(cd query && cargo build --release --locked && cargo test --release --locked)
cp query/target/release/siglake-query target/release/
```

The tests need no network and no cloud credentials. Those that try the
catalog against a real Postgres are skipped unless `SIGLAKE_TEST_CATALOG` holds a
`postgres://` URL of a database they may write to.

Siglake is built, tested and measured on Linux, on arm64 and on x86-64. A
report of how it builds and behaves elsewhere is a welcome contribution in
itself.

[`scripts/readme_check.py`](scripts/readme_check.py) starts the programs
you built, each role as the README starts it, and tries everything the
README shows against them. The pages
under [`docs/`](docs/) name the script behind each check and measurement
they describe.

## Submit a pull request

Keep changes focused, explain the problem and the resulting behavior, and
add or update tests for behavior changes. When an endpoint, a setting or a
default changes, change the page that describes it
([`docs/otlp-endpoint.md`](docs/otlp-endpoint.md),
[`docs/sql-endpoint.md`](docs/sql-endpoint.md),
[`docs/running.md`](docs/running.md)) and the check that tries it in the
same pull request. A change that could move a published figure should say
what was measured.

Follow the surrounding code's conventions. Sign off each commit and open a
pull request against `main`. A pull request's run builds both packages with
warnings refused and runs every test on both architectures, the catalog's
against a Postgres made for the run (`.github/workflows/ci.yml`). Where the
repository's settings ask for it, a first-time contributor's run waits for
a maintainer to approve it.

### Licensing and sign-off

Siglake is published under the [Apache License 2.0](LICENSE).

**The agreement.** Before we merge your first change, we ask you to agree to
our [Contributor License Agreement](CLA.md). You do it once, by posting one
sentence as a comment on your pull request; an automated comment there tells
you which. You keep the copyright in your work and give Limnion, Inc. a
license to offer it under the Apache License 2.0, and under no other.

If your employer owns what you write, you need its permission. It can also
sign the [corporate agreement](CLA-CORPORATE.md), which covers everyone it
lists.

**The sign-off.** Every commit must also include a `Signed-off-by:` trailer
certifying the [Developer Certificate of Origin 1.1](https://developercertificate.org/):
you wrote the change or have the right to contribute it under the project's
license. Add the trailer using your configured name and email:

```sh
git commit -s
```

To add a missing sign-off to your latest commit, use `git commit --amend -s`.

**Work done with AI tools** is welcome, and you answer for it as for your
own: read it, understand it, and check that it copies nobody. Name the tool
in a `Co-Authored-By:` trailer. A tool cannot agree to anything, so a pull
request is opened by the person who answers for it.
