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

Once built, the tests of the package in the root take some 36 seconds on
four processors of an arm64 server, the client's 14 and the reader's 84;
the slowest of them all, one of the reader's, takes 27. CI runs them as
`scripts/in_time.py cargo test --release --locked`, which ends the run when
a test is still running after five minutes, or the tests together after
fifteen, and names the tests that were running: a test that can wait for
ever is found there, and not by a run that never ends. Use it the same way
where a test of yours may hang.

Siglake is built, tested and measured on Linux, on arm64 and on x86-64. A
report of how it builds and behaves elsewhere is a welcome contribution in
itself.

[`scripts/end_to_end.py`](scripts/end_to_end.py) runs the programs you built
as they are run, on this machine alone: a server, a reader and a compactor
on directories of its own, records sent as OTLP, the server stopped in each
way a server is stopped and started again, a compactor killed beside
another, and every answer set beside one worked out from the records as they
were sent. Its part with a catalog is left out unless `SIGLAKE_TEST_CATALOG`
names a Postgres. It takes about a minute, and CI runs it after the
packages' tests, on both architectures. A change to how records are taken,
logged, committed, merged, gathered into a term pack or read back is tried
by it; a new part belongs there when a rule can only be seen with the
programs running, and in a package's tests otherwise.

Its part `released` reads what the programs of each release left
([`scripts/released`](scripts/released): tables of log records, spans and
metric points, a server's log as a kill leaves it, with records that are in
the table and records that are in no file, and `MADE.json`, which says how
each was made and what the release's own reader answered then), and goes on
from it with the programs you built: a server on that log, which is to write
the one kind and pass by the other, a compactor and upkeep on those tables,
every answer the one recorded and each table's files still found by its file
list. A change to what a table, an index or a log is in the store is tried
against every release by it. What a release leaves is made once, by
[`scripts/released_make.py`](scripts/released_make.py) with that release's
programs, and is kept small: under a megabyte for all the releases.

[`scripts/take_outs.py`](scripts/take_outs.py) tries what the tests are
there to catch. A take-out is one change of the product that a test is to
notice: a guard left out, a count gone wrong, a rule turned round.
[`scripts/take_outs.json`](scripts/take_outs.json) lists them, each with the
tests, or the parts of the end-to-end script, that are to fail with it; the
script makes the change, runs those, and puts the file back. Each costs a
build of what it changed, so all of them are a job of their own, once a
week, and nothing a pull request waits for. When you write a
test for a rule, add the take-out that shows the test bites, and try it by
its name. When you move a rule, move its take-outs with it: every pull
request is held to `scripts/take_outs.py --find`, which says in a second
which of them no longer finds its text or its test.

[`scripts/removals_check.py`](scripts/removals_check.py) reads the
repository's shell scripts, workflows and Dockerfiles for commands that
remove files: `rm`, `aws s3 rm` and `gcloud storage rm`, those told to
another machine or shell in quotes among them. Each value the shell puts into
what one removes is written `${NAME:?}`: one that is empty then ends the
script, where `"$DIR"/*` would have removed the machine's files. The check
needs nothing built, takes a second and names the file and the line of each
that is not written so. Run it when you have written or changed a script:
every pull request is held to it.

It does not look at other ways to remove, and whoever writes one sees to it
that the value cannot be empty: `find -delete`, `xargs rm`, what a Python
script removes, `rmdir`, `unlink`, `aws s3 rb`, `aws s3api delete-objects`,
`--delete` of `aws s3 sync` or `rsync`, and an `rm` that is itself in quotes
or in a variable. An `rm` told without quotes to a machine called `git`,
`docker` or `podman` (`ssh docker rm ...`) it takes for that program's own
and passes over. Nor does it know a text from a command: an `rm` in the
words of an `echo` is held to the same.

[`scripts/readme_check.py`](scripts/readme_check.py) starts the programs
you built, each role as the README starts it, and tries everything the
README shows against them. The pages
under [`docs/`](docs/) name the script behind each check and measurement
they describe.

[`fuzz/`](fuzz/README.md) looks for what no test has thought of: it sends
built programs requests and questions that grow or are drawn at random, and
spoils a table's files. It is not part of a pull request's run. A change to
how requests, questions or stored files are read is worth its minutes, and
what it found and was mended is kept there as a case.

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
