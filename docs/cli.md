# The command-line client

`siglake` asks a reader ([docs/sql-endpoint.md](sql-endpoint.md)) from a
terminal, a script or an agent. It is made for all three alike:

- **An answer goes to standard output and nothing else does.** What is said
  beside it (that an answer was cut, a failure) goes to standard error.
- **A failure has a kind**, a word that does not change between releases,
  **and each kind its own exit code**. Where standard error is not a
  terminal a failure is one line of JSON.
- **An answer that was cut says so, and a reply that ended short is a
  failure**, never an answer.
- **No flag takes a token's value**, so a token is in no process's
  arguments.

```sh
siglake sql "select service_name, count(*) from acme.logs group by 1 order by 2 desc"
siglake sql -f question.sql --format parquet -o answer.parquet
echo "select count(*) from acme.traces" | siglake sql
siglake tables
siglake describe acme.logs
siglake explain "select count(*) from acme.logs where word_terms(body, 'timeout')"
siglake status
siglake mcp          # an MCP server for an agent's host: docs/mcp.md
```

These commands are in two programs, and are the same in both.

- **The full program**, the `siglake` of the image and of a release's
  tarball, has them beside the roles: `siglake --help` lists the roles,
  then these, then what is done to tables. Where the servers are, nothing
  more is needed to ask them. A command that asks takes none of a server's
  flags.
- **The client alone**, for a person's own machine and an agent's: one
  program of a few megabytes with these commands and none of a server's.
  From 1.0.1 it is attached to a release as
  `siglake-client-<version>-<system>-<arch>.tar.gz`, with its `.sha256`:
  `linux-arm64` and `linux-amd64`, linked with musl, one file that needs
  nothing else of the machine (3.8 MB and 4.4 MB), and `macos-arm64` and
  `macos-amd64`. Asked for a server (`siglake ingest`, `compact`, `query`,
  or 1.0.0's `serve`) it answers that the servers are in the release for
  Linux and in the image, and exits 19.

```sh
SYSTEM=$(uname -s | sed 's/Linux/linux/; s/Darwin/macos/')
ARCH=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/')
curl -sSL https://github.com/siglake/siglake/releases/download/v<version>/siglake-client-<version>-$SYSTEM-$ARCH.tar.gz | tar xz siglake
./siglake --version
```

The tarball holds the one program, `siglake`, to be put where the shell finds
programs, and from 1.0.4 a directory `siglake-licenses` beside it: `LICENSE`,
`NOTICE` and `THIRD-PARTY-NOTICES.txt`, the notices of the crates built into
it. Whoever hands the program on hands that on with it.

Both are built from the crate in `client/`, which the full program has as
a dependency: `cargo build --release` there makes the client alone,
`target/release/siglake`.

What this page says was checked by `scripts/cli_check.sh`, on Linux on
arm64, against readers over a table of each signal: 395 checks with the
full program as the client, among them that each command's help is the
client alone's to the byte, and 372 with the client alone as the
release has it, linked with musl. The build for amd64 with musl was
run for 18 more by an emulator on the same machine, not on a processor of
its own. The check ends with a status other than 0 when one of its checks
is not true, and its result names every part it did not run for want of
the tool that part runs with (the MCP inspector, Claude Code, another
build of the client): with the full program and with the amd64 build each of
them ran, and the run of the client alone by itself named no other build. The crate's own
tests are 100, a reader made of bytes in the shape of each release and one
behind TLS among what they ask.

**On macOS the client is built and asked its version, and no more.** The
repository's checks at every push and the release's workflow build it
there, on a Mac of GitHub's, for both processors
(`.github/workflows/ci.yml`, `publish.yml`), and ask the one that Mac runs
its version and a server's command. The crate's tests are not run there,
some of them reading `/proc`, and what this page says was checked on Linux.

## Where it asks

The reader's address, the first of these that is said:

1. `--endpoint <url>`, or `SIGLAKE_ENDPOINT`
2. a profile: `--profile <name>`, or `SIGLAKE_PROFILE`, or the profile in use
3. `http://127.0.0.1:7280`

An address is `http://host:port` or `https://host[:port]`, and may end in a
path where the reader is behind one. `https` trusts the system's
certificates (and `SSL_CERT_FILE` where it is set); `--ca-file <pem>`,
`SIGLAKE_CA_FILE` or a profile's `ca_file` names others to trust in their
place. `--connect-timeout <time>` is how long the connection may take to be
made, and with `https` how long TLS may then take to be agreed: `10s`
unless said. Past it the failure is kind `connect`, exit 12.

The token, where the reader wants one (`--tokens`), the first of these:

1. `--token-stdin`, or `--token-file <file>`: a file holding the token and
   nothing else
2. `SIGLAKE_TOKEN`
3. the profile's own token, and only when the address asked is the
   profile's own: a profile's token is never sent anywhere else. The
   address is the profile's own when its scheme, host and port are (in
   whatever case, `:443` and `:80` said or not) and its path is, to the
   letter: behind one gateway `/teama` and `/TeamA` may be two readers

`--token-stdin` reads the first line of standard input. What stands after
it is not used, and up to 8 KiB of it may be taken from the input with it:
give another program an input of its own. At a terminal it asks (`Token: `)
and does not show what is typed, and the terminal is put back as it was also
when the command is interrupted there. A token file is read as far as
64 KiB, as that line is, and a longer one is refused.
**Who else may read a token file is not looked at**: a secret mounted into
a container is often readable by everyone in it by design, and the file is
its keeper's to guard. (The profiles file, which the client writes, is
another matter: below.)

**A token over plain `http`** to another machine can be read by whatever
is between the two. It is sent, as many readers inside a cluster are asked
that way, and the client says so once for a command on standard error (a
notice, `token_in_the_clear`; `-q` leaves it out). Nothing is said of an
address on this machine (`localhost`, `127.0.0.1`, `[::1]`).

`siglake status` says what was chosen and whether it works:

```
endpoint  https://ask.example.com  (profile work)
reader    1.0.5
ready     yes
asking    allowed with a token, of 3 tables
trailers  arrive: the count of an answer's rows, and whether it was cut, in every form
client    1.0.5
```

`--json` gives the same as one object. The exit code is 0 only when the
reader is ready and a question may be asked: 16 when it is not ready, 4 when
the token is refused. The reader's release is what it says at
`/api/v1/version`; a reader of 1.0.0 has no such path, and its release is
then read from its `/metrics`.
What `status` asks: `/readyz`, `/api/v1/version` (and `/metrics` where
that is not there), the list of tables, and, where that list was given, one
question, `select 1 as one` as CSV, to see whether what a reader says after
a reply (its trailers) arrives. That question reads no table and is counted
by the reader as any question is.
`status` waits ten seconds for each of the reader's replies and `tables`
thirty, unless `--timeout <time>` says another: something at the address
that takes a request and says nothing is exit 7 then.

### Profiles

```sh
siglake profile set work --endpoint https://ask.example.com --token-stdin < token.txt
siglake profile set dev --endpoint http://127.0.0.1:7280
siglake profile list            # which is in use; a token is never shown
siglake profile use dev
siglake profile remove work
```

A profile keeps an address, and with `--token-stdin` its token, or with
`--token-file` the path of a file that holds it, or neither; `--ca-file`
keeps certificates to trust. The first profile set is the one in use.
They are kept in `~/.config/siglake/config.toml` (`$XDG_CONFIG_HOME` where
it is set; `SIGLAKE_CONFIG` names the file itself):

```toml
current = "work"

[profiles.work]
endpoint = "https://ask.example.com"
token = "..."
```

The file is written readable by its owner alone (0600). Its directory is
made for its owner alone (0700) where the client makes it; a directory
that is already there is neither changed nor looked at. A file that others
can read or write is refused, exit 14, with what to do (`chmod 600`): it
may hold a token.

The file is written whole from what was read of it. What it holds that
this release does not know is kept; **comments in it, and the order of its
lines, are not**. `profile set`, `use` and `remove` read, change and write
it while holding a lock on `.config.toml.lock` beside it, so that two of
them at once lose nothing of each other's. A profiles file that is a link
is written where the link leads, and the link stays.

A kept token is for one address. `profile set <name> --endpoint <another>`
without `--token-stdin` or `--token-file` in the same command takes the
kept token away and says so: it is not sent to an address it was not given
for because the profile's name stayed.

## Asking

`siglake sql` takes one statement: as its argument, from `-f <file>`, or
from standard input. What a question may say is the reader's to tell
([docs/sql-endpoint.md](sql-endpoint.md)).

| | |
|---|---|
| `--format <form>` | `table`, `csv`, `json`, `ndjson`, `arrow`, `parquet` |
| `-o, --output <file>` | write the answer to a file; the file is there only if the answer is whole (below). `-o -` is standard output, as without it |
| `--value <text>` | a value the question names as `$1`, and with each one more `$2`, `$3` (below) |
| `--values <json>` | all of them as one list: `'["cart", 20, null]'` |
| `--max-rows <n\|all>` | the most rows of the answer |
| `--timeout <time\|none>` | give the question up after `30s`, `500ms`, `2m` |
| `--retry <n>` | times to ask again when the reader says to (busy, or its catalog or store away); 2 unless said |
| `-x, --expanded` | a table with a line for each column of each row |
| `--max-cell-width <n>` | the widest a table's cell is shown |
| `--stats` | say on standard error how many rows there were and what answering took |
| `-q, --quiet` | say nothing on standard error but failures |

**Values** go beside the SQL and are never read as SQL, so a script need not
quote what it was given:

```bash
siglake sql 'select count(*) from acme.logs where service_name = $1' --value "$SERVICE"
siglake sql 'select body from acme.logs where severity_number >= $1 limit $2' --values '[17, 20]'
```

Each `--value` is a text, one that looks like a number among them; for a
number, `true`, `false` or `null` give the list in JSON. Write the question
in single quotes: within double quotes a shell puts its own `$1` there.
`siglake explain` takes them too. Which places take a value, and how a time
is sent, is in
[docs/sql-endpoint.md](sql-endpoint.md#values-beside-the-sql). A reader
before 1.0.3 refuses a question with values, as kind `request`.

**The form**, unless said: a table on a terminal; **CSV** where standard
output is not one; with `-o`, what the file's name says (`.csv`, `.json`,
`.ndjson` or `.jsonl`, `.arrow` or `.arrows`, `.parquet`, and `.txt` for a
table); a name that says none is refused, to be given `--format`. CSV, JSON, lines of JSON, the
Arrow stream and the Parquet file are the reader's own bytes, passed on as
they arrive and not held: the client's memory does not grow with the answer.
A table is drawn by the client from lines of JSON; it is for people, and
shows a row's own control characters escaped. It holds a row at a time: one
row, or one line of the answer that is not rows, of more than 64 MiB is
kind `reply` and is not held to see where it ends.

**A file** (`-o`) is written beside its name, as `.<name>.<16 digits>.part`
in the same directory, and takes its name when the answer is whole: an
answer that fails, runs out of time or is interrupted (`SIGINT`, `SIGTERM`,
`SIGHUP`) leaves the file that was there as it was and nothing beside it,
and the command then ends as the signal ends any. The part's name cannot be
told beforehand and a name that is already there is never written to. A
file that was there keeps its mode (its owner is whoever runs the command);
a new one has the mode any new file has. A name that is a link is written
where the link leads, and the link stays.

What is at the name and is no file is written to as the answer arrives and
is never replaced: `/dev/stdout`, `/dev/null`, a FIFO, another program's
input (`-o >(gzip > answer.csv.gz)`), and everything under `/dev` and
`/proc` (`/dev/shm` apart). Such a name says no form: say one with
`--format`. There is no part and no taking away: what was written before a
failure has been written.

**The most rows**, unless said: 1,000, and all of them with `-o`. A most is
sent to the reader as the question's `max_rows`, so the reader stops reading
there. `--max-rows all` sends none. An answer as one JSON object (`--format
json`) is held whole by the reader and cut at the reader's own `--max-rows`
whatever is asked, and one of more bytes than its `--max-answer-bytes` is
refused; the other forms have no such most.

**An answer that was cut says so** on standard error, and the exit code is
still 0: the rows are the answer's first.

```
$ siglake sql "select * from acme.traces" > spans.csv
{"notice":"truncated","row_count":1000,"max_rows":1000,"message":"the answer was cut at 1,000 rows and there are more: 1,000 is the most unless told: --max-rows <n>, or --max-rows all"}
```

On a terminal the same is said in words. `--stats` adds a line of the same
kind (`"notice":"stats"`) with the reader's count of the rows and its own
figures for the question.

**`--timeout`** is sent as the question's `timeout_ms`: the reader gives the
question up then and says so (exit 7). Where it is still making the question's
plan it says so in time all the same, and the making ends between two of its
steps, a step that is long going on to its end. The client waits five seconds
more for the reader's word and then gives up itself, with the same kind.

Without it nothing is sent and the reader's own most applies (its
`--max-seconds`, 300 seconds unless its operator said another). The client
then waits 305 seconds for the answer to begin, and as long again for each
part of it after the part before: as long as a reader of that most can
take, and five seconds in which it says so. A reader let run longer is
asked with `--timeout` of that length. `--timeout none` sends nothing and
waits without end; a peer that has gone is then found only by the probes
of TCP itself, which every connection has on (after a minute of silence,
every fifteen seconds). A wait that runs out is exit 7, and the connection
is closed, which ends the question at a reader that is sending its answer.

`siglake describe <table>` is `DESCRIBE` of the table and takes the same
arguments; a table that is not there is exit 18. A reader from 1.0.1 says
so itself (404, kind `table`), and nothing more is asked of it where the
failure is said as JSON: the line says where the tables are to be had
(`siglake tables`). Where it is said in words, to a person, the tables
there are go with it, for one request more. A reader of 1.0.0 refuses it as
any question it cannot answer, the client asks its list to see that it was
the table, and the tables there are go with the failure either way.
Drawn as a table it says beside the columns, on standard error, how long
the table keeps its rows, of a reader from 1.0.3 (`"notice":"retention"` in
JSON; `-q` leaves it out).
`siglake tables` writes a name a line, or with `--json` the reader's own
list. `siglake explain` writes the question's plan and reads no row.

## What is said after a reply

For CSV, the Arrow stream and the Parquet file the reader says the count of
rows, and whether the answer was cut, after the reply, in HTTP trailers.
Something between the client and the reader may drop them. The client then
says what it still knows and guesses nothing:

- CSV: the client counts the rows itself. Fewer than the most asked for is
  a whole answer. As many as the most: a notice that whether there are more
  is not known (`"notice":"truncation_unknown"`).
- Arrow and Parquet with a most: the same notice. With `--max-rows all`
  nothing could have been cut.
- Lines of JSON, and so a table, say it in their own last line and are not
  affected.

`siglake status` says whether trailers arrive.

## Failures

A failure is said on standard error, and the exit code is its kind's. With
`--errors json`, or `SIGLAKE_ERRORS=json`, or where standard error is not a
terminal (`--errors text` to have words there), it is one line:

```
{"error":"SQL error: ParserError(\"Expected: an SQL statement, found: selec at Line: 1, Column: 1\")","kind":"question","exit":3,"status":400}
```

`error` is the reader's own words where the reader said them (1 MiB of a
refusal is read, and a longer one is kind `reply`), `status` the
HTTP status where there was one, `hint` what to do where the client knows,
`retry_after_s` the reader's own, and `reader_kind` the reader's word where
this release does not know it. A body that is not the reader's own error is
not shown: what a gateway or a sign-in page says in a reader's place is
kind `reply`. The one exception is `/readyz`. A reader says there in plain
text why it is not ready, and a gateway may answer `503` in plain text in
its place, which nothing tells apart: `siglake status` shows the first 160
characters of what was said and no more.

**What a reader said, on a terminal.** A reader's words, the names of
tables and columns, a plan, and every value of a row were written by other
systems. Whatever of them the client writes for a person is written with
the characters a terminal would act on or hide shown as escapes
(`\u{1b}`): the control characters, those that turn the direction of text
around, and those that take no room. That is so on standard error always,
in words and in the line of JSON (where they are JSON's own `\u001b`, and
the line says what it said), and on standard output when it is a terminal,
for every form that is text; lines and tabs stay as they are. Standard
output that is not a terminal is given the reader's bytes untouched. The
text of `siglake status` and the names of `siglake tables` are a line
each wherever they go.

| exit | kind | what |
|---|---|---|
| 0 | | an answer, whole or cut at its most |
| 1 | `failed` | the reader answered 500: a file of a table is damaged, and the words name it, or the reader itself failed. Or it said a kind this release does not know, and the words are the reader's: `long`, one long question more than it answers at once (ask again), and `peer`, another reader lost with a part of the answer sent (ask again) |
| 2 | `usage` | the command was not said as it must be |
| 3 | `question` | the SQL: it does not parse, names what is not there, or would change something |
| 4 | `token` | no token the reader knows, or one that may not ask of the workspace |
| 5 | `request` | the reader refused the request's shape, or has no such path |
| 6 | `size` | the question is longer than the reader takes |
| 7 | `time` | the question ran as long as it may, or no reply came within the time the client waits |
| 8 | `busy` | as many questions are under way as may be: ask again |
| 9 | `memory` | the question needs more memory than questions may hold, or its answer as one JSON object (`--format json`) is longer than the reader holds of one |
| 10 | `catalog` | the reader could not reach its catalog: ask again |
| 11 | `store` | a read from the reader's store failed: ask again |
| 12 | `connect` | the reader could not be reached, or its certificate is not trusted |
| 13 | `incomplete` | the reply ended before it was whole: what arrived is not the answer |
| 14 | `config` | the client's own settings: a profile, the profiles file, an address |
| 15 | `reply` | what answered is not a reader, or said what a reader does not say |
| 16 | `not_ready` | the reader is there and not yet ready |
| 17 | `output` | the answer could not be written where it was to go |
| 18 | `table` | no table of that name: `describe`, and of a reader from 1.0.1 a question or a plan that names one (of a reader of 1.0.0 those are `question`) |
| 19 | `absent` | a server's command, asked of the client alone |

`busy`, `catalog` and `store` are asked again by the client itself, after
the time the reader names, `--retry` times.

**A reply that ends short** is kind `incomplete`. The reader gives a
question up after its first rows by ending the reply without the end HTTP
gives one (its time, its memory, a failure of its own); a broken connection
looks the same. With `-o` no file is left. To standard output, what had
arrived has been written: the exit code says it is not the answer. Lines of
JSON say why in their last line, so `--format ndjson` gives the reader's own
kind (`time`, `memory`) where the others can only say `incomplete`. An Arrow
stream, a Parquet file and a JSON object are also known by their own ends,
so one that was ended short and passed on as if whole is still a failure;
CSV has no end of its own.

A pipe whose reader went away (`siglake sql ... | head`) ends the client
quietly, exit 0.

A client that is stopped closes its connection, and a reader from 1.0.1
ends the question when that happens, before its first row as after it
([docs/sql-endpoint.md](sql-endpoint.md) says how soon). A reader of 1.0.0
ends one whose answer it is sending; one that has not sent a row yet it
runs until the question's time is up, so of such a reader `--timeout` is
what bounds a question nobody waits for.
