# Finding what breaks a server or a reader

Two kinds of search. **Drivers** (`drive/`) send running programs requests and
questions that grow, are drawn at random or are cut off halfway, spoil the
files of a table, and look at what becomes of the process, the rows and the
answers. They judge built programs from outside, so a build of any release can
be set beside another. **Targets** (`src/`) give the functions that read a
sender's or a store's bytes inputs that a coverage-guided search makes, many
thousands a second.

What counts as a fault:

- a process that ends, by itself or by the kernel for its memory, whatever it
  was sent;
- a row that was acknowledged and is not in the table, or is there twice;
- an answer that is not the true one, or that another build or SQLite gives
  otherwise;
- a question of a few KB that takes over a GiB or over five seconds of
  processor, or one that keeps a processor busy after its asker has gone;
- an honest question that is refused.

## Running it

Linux with cgroups of version 2, `sudo` that runs `systemd-run` and `systemctl`
without asking for a password, Python 3.9 or later, the `zstd`, `gzip` and `tar`
programs, and the Rust toolchain the programs are built with.
Two drivers that a night does not run need more: `tables.py` and `catalog.py`
a C compiler, `cc`, and `catalog.py` a Postgres on this machine with its
`psql`. All of it, one step after another, with one directory of what was
found:

```bash
export SIGLAKE_FUZZ_ROOT=/data/fuzz/runs         # where tables and logs are made: on a disk, not there yet or empty
fuzz/build.sh /data/target-fuzz                  # the targets, three minutes the first time
cd fuzz/drive
python3 night.py /path/to/programs /data/fuzz/out/tonight --allowed known.json \
    --decoders /data/target-fuzz/$(rustc -vV | sed -n 's/^host: //p')/release/decoders \
    --beside /path/to/the/last/release
```

Without `SIGLAKE_FUZZ_ROOT` the root is `/tmp/siglake-fuzz`, which on many
machines is a tmpfs: then what a night makes there, up to 4 GB while it runs and
the tables it leaves for the next questions, some 0.5 GB, is held in memory
beside the programs it measures. Name a directory on a disk. Run it as a user
of its own, not as root. `SIGLAKE_FUZZ_RUN` is the suite's own, which a night
sets for its steps: a driver begun with one that is not of a process it comes
from says so and ends with 2.

`/path/to/programs` holds `siglake` and `siglake-query`. The night takes an
hour and a half, and up to 25 minutes more where `--beside` names another
build; that is with 16 processors (arm64) and 64 GiB, and it has not been run
on less. It held 12 GiB of memory at the most and 4 GB of disk, but the limits
it gives its programs come to more than the machine has, and no step looks at
what is free before it starts. `--minutes` shares another time among the
steps, `--only answers,stored` runs some of them. It draws from the day's
date, so every night asks something else, and `--seed 20261224` draws the same
questions and requests again, as far as each step gets in its time; `stored`
makes its tables anew, whose files have other names each time, and does not
spoil the same ones again. Nothing here starts by itself: it is a command, for
a person or for a job that somebody sets up.

How it ends, which its last two lines have in words too:

| status | |
|---|---|
| 0 | every step ran, and nothing new was found |
| 1 | every step ran, and something new was found |
| 2 | nothing new was found, but a step did not run, was killed, could not run one of its cases, lost a worker, or did not notice the fault put there on purpose, which the first step asks about, or the findings could not be given to the other build (`again`): this is no pass. Also a night that refused before anything was begun (another run's processes there, an OUT that has a run, a program that does not run), whose one line says why |
| 3 | something new was found, and a step did not run as it should |

New is what is not on the list `--allowed` names, nor done by the build that
`--beside` names too. The last line's "the other build does too" counts each
finding that the other build gives again, also one that this build no longer
gives again. The list is yours to begin, with the faults you know and
leave (below): there is none here, and without one and without `--beside`
everything that is found is new. A step on its own ends with 0, 1 and 2 by the same
rules, but for the other build, and with 4 where a worker of it ended: it did
not run in full, and the night says so of it. Each says the status it ends
with in `OUT/STEP/NAME.ended`; Python ends with 1 too, on an error that nobody
caught, and a 0 or a 1 that a step did not say is taken as a step that did not
run. A program that does not run is told before anything is begun.

One driver alone is `python3 answers.py /path/to/programs OUT --minutes 10`,
and `--help` has the rest.

**What it removes.** Directories and files that it made. They lie under
`SIGLAKE_FUZZ_ROOT`, under OUT, or in a directory that an option names
(`--slow`, `--keep`, `--corpus`), each directory with a file
`.siglake-fuzz` in it that says whose it is. A root, an OUT of `decoders.py`
and a directory so named are refused where they have things in them and not
that file, because a file of yours that had one of the suite's names would be
written over: name one that is empty or not there yet, or put the file there
yourself, and it is the suite's from then on. An OUT of the other drivers is
not looked at: nothing is removed from it, and what they write goes over files
of the same names. Two runs cannot use one name at a time.

`late.py --scratch-on DIR` fills the disk that DIR is on but for 2 GiB
(`--leave`), for as long as it runs, with a file that has no name: whatever
else writes to that disk may find it full until then. The room is free again
when the process is gone, however it ends. The night does not run it so.

An input in the directory that `--corpus` names and that ends its target is
moved to `OUT/aside/TARGET`. In a Postgres `catalog.py` makes databases named
`siglake_fuzz_...` and drops those it made; after a `kill -9` a process that
it leaves behind drops them, once it and its workers are gone, by the names
the suite gives and on 127.0.0.1 alone. `OUT/databases-...` has their names,
for the case where that process was killed too. The `log` target writes a
log in a directory of its own in `$TMPDIR`, gone after each input unless the
input ended the target; `decoders.py` and `build.sh test` set `TMPDIR`, and
so does the command below that gives an input again. A night leaves its tables under the root,
for the next question; the next night makes them anew under the same names.
`python3 test_base.py` holds the suite to all this, in a few seconds, and
`python3 test_judging.py` to what it calls new and what it says ran.

**Ending it.** Ctrl-c, `kill` or a closed terminal ends a night, or one driver,
with every reader, server and search it had started, within a few seconds; what
a night had found by then is in `found.json`. After a `kill -9` they end too. A
night looks for another run before it begins: a process in a group of the
suite's, a driver of it or a worker of one (each holds a name of its own in
`/proc/net/unix`, `@siglake-fuzz-run-RUN-PID-BEGAN`, which is not taken for
another process that has the same number later), and a process begun with another run's
`SIGLAKE_FUZZ_RUN`, as the searches of `decoders.py` are; not the processes
it comes from, such as a test that begins it. Where there are any it says
which, and stops with 2. `python3 test_ending.py PROGRAMS OUT
[--decoders FILE]` interrupts drivers in the middle of their work and looks
for what is left, in an hour; without `--decoders` it passes over the four
cases of `decoders.py` with a line each. It ends and looks at the processes of
its own runs alone: it does not begin beside another run (status 2) and passes
over a case, with a line that says why, where one is there when the case
would begin. Give it the machine to itself all the same, since another run
slows what it measures.

**Run what is to show that a process lives with nothing else on the machine.**
What runs beside a question slows its growth, and a bound that looks at the
memory from time to time then sees it in time. The same question has been
given up five times of six on a full machine and has ended the reader twelve
times of twelve on a quiet one.

## A run every week

From a repository of its own, by a job on a machine of its own. What that
needs, beyond the above:

1. **The tree.** The suite is built against the product's tree around it:
   `fuzz/Cargo.toml` takes `siglake` from `..` and the reader from `../query`,
   and `build.sh` copies `../query/Cargo.lock`. The repository holds the
   product's tree at the version to be tested, with this directory in it as
   `fuzz/`. The job below builds the targets alone: it neither brings the
   tree up to date nor builds PROGRAMS, and tests what PROGRAMS holds, the
   same each week until somebody changes it. Whoever keeps the job moves the
   tree to the version to be tested and builds PROGRAMS from it (2) before the
   night, and at each release puts that release's programs into the directory
   `--beside` names.
2. **The two builds.** PROGRAMS is a directory with `siglake` and
   `siglake-query` of that tree: `cargo build --release --locked` at the top
   and in `query/`, both programs copied into one directory. `--beside` names
   one of the last release: the programs of a published release, unpacked as
   they are, serve.
3. **`sudo`.** The user the job runs as runs `sudo -n systemd-run` and
   `sudo -n systemctl kill` without a password, and nothing else as root.
4. **The ports.** Drivers listen and send on 127.0.0.1 alone, from 16100 to
   about 32700, each from its `--port` up; giving a finding again uses 16300.
   Nothing else on the machine listens there: a port that is held ends a step,
   or `again`.
5. **A new OUT each night**, such as one named by the date: a night into an
   OUT that has one is refused, status 2. Nothing removes old ones, some
   300 MB a night: keep or remove them as you will.
6. **The root**, `SIGLAKE_FUZZ_ROOT`, on a disk and not a tmpfs; it keeps the
   tables the night's questions are asked of, some 0.5 GB, until the next.
7. **The list.** The first nights end with 1 and a long list of kinds, some
   160, until a list `--allowed` holds what is known and left. A row of
   `OUT/found.json`'s `found` becomes one of the list as `{"name": "why it
   is left", "group": "^" + the group with its signs escaped + "$",
   "target": the row's "step"}`. A 1 without the last two lines is the
   night's own error: its log says which. The list has to be there before
   the first night, if only empty: `echo '[]' > /srv/fuzz/known.json`.
   Without it the night ends at once with an error, 1.
8. **Programs**: Python 3.9 or later, `zstd`, `gzip`, `tar`, `sudo`,
   `systemd-run`, and the Rust toolchain of the tree's `rust-toolchain.toml`.
9. **`test_ending.py`** after a change to the suite, not every week: it wants
   the machine to itself, and `--decoders` for its four cases of
   `decoders.py`.
10. **`catalog.py`**, which the night does not run: a Postgres on 127.0.0.1
    that lets USER in without a password, and `psql`.
11. **The job.** The night takes 90 minutes, up to 25 more with `--beside`,
    and a step may run up to `--over`, 600 s, past its share: give it the
    machine for three hours. The targets are built first, a few minutes. As
    two lines of `crontab -e`, Sunday at 01:00, with the tree in
    `/srv/fuzz/tree`. cron's own `PATH` is `/usr/bin:/bin`, where rustup's
    `cargo` is not: the first line names the directory rustup put it in, here
    for a user `fuzz` (cron does not expand `~` or `$HOME` there). Without it
    `build.sh` ends with "cargo: not found" and no night begins.

    ```
    PATH=/home/fuzz/.cargo/bin:/usr/local/bin:/usr/bin:/bin
    0 1 * * 0  cd /srv/fuzz/tree/fuzz && ./build.sh /srv/fuzz/target && cd drive && SIGLAKE_FUZZ_ROOT=/srv/fuzz/runs python3 night.py /srv/fuzz/programs /srv/fuzz/out/$(date +\%F) --allowed /srv/fuzz/known.json --decoders /srv/fuzz/target/$(uname -m)-unknown-linux-gnu/release/decoders --beside /srv/fuzz/last-release > /srv/fuzz/$(date +\%F).log 2>&1
    ```

    What to do with its status:

    | status | |
    |---|---|
    | 0 | nothing |
    | 1 | each kind the last lines call new is given again by hand (below), on a quiet machine; a fault becomes an issue, or, where it is known and left, a row of the list |
    | 2 | a step did not run in full: the last line names it and why, and `OUT/STEP.log` has what it said. Mend the cause (a held port, a full disk, the machine's memory, the suite) and run that step alone with `--only`. No pass, whatever was found. Or the night refused before it began anything, and its one line says why (below) |
    | 3 | both |
    | another | the night itself ended: 130 or 143 by a signal, 1 without its last two lines by an error. `OUT/found.json` has what it had found by then |

    A night refuses, 2, where processes of another run of the suite are
    there, and names each with its run, `PID-SECONDS`, PID the night or
    driver that began it. Where that one is no more (`ps -p PID`), it and its
    guard were killed together, by a `kill -9` of the job's whole group say,
    and left programs in their groups, which `systemctl list-units
    'siglake-fuzz-*'` lists. A group that a night began ends by itself an hour
    after that night's window (its minutes, each step's `--over` and a minute,
    `again`'s 25 minutes and what it began by then): some seven and a half
    hours after the night began, with the defaults. To begin before that, end those
    groups by their names, `sudo -n systemctl kill -s KILL UNIT`, of that run
    alone; a group that a driver began on its own, not under a night, has no
    such limit and stays until it is ended so.

Outside this directory the suite touches three files of the tree: the
top-level `.dockerignore` leaves `fuzz` out of an image's build context, so
that the image is built as before without this directory's builds and
corpora; `CONTRIBUTING.md` says what the suite is and that a pull request does
not run it; the top-level `README.md` has a row for `fuzz/` in its table of
directories. A repository that only runs the suite needs none of them.

## Reading what was found

`OUT/found.json` lists the steps, whether each ran, was killed or was not
begun, and every kind of fault once, those of a step that was killed among
them. `OUT/STEP/` has a directory for each kind: `input` is the smallest that
showed it, `found.json` says what was seen, and `STEP.jsonl` beside them has
every time it was seen. `OUT/STEP.log` is what the step said as it went.

- **Look at the replies too.** `OUT/replies.json`, and the last lines of the
  run, count every answer by status and, for a refusal, by its words. No fault
  and ten thousand refusals is a run that asked nothing; a 500 is a fault of
  the program whether or not a step looked for it. Two steps bring their own:
  `store` kills its server, and requests are cut off by it; `stored` spoils
  files, and 500 and 503 are what a question is to be told then, so that the
  last lines have their number alone.
- **Give the input again, alone, on a quiet machine.** FINDING is the
  finding's directory:

  | found by | given again by |
  |---|---|
  | `chains`, `ends`, `ways`, `questions`, `gathered` | `again.py FINDING --programs new=DIR old=DIR --table URL` |
  | `answers`, `requests`, `behind`, `late`, `values`, `store`, `stored` | `answers.py PROGRAMS OUT --again FINDING/input`, and so each of the others (`requests` is `requests_grown.py`) |
  | `burst` | `burst.py PROGRAMS OUT --only WORDS`, with the words of its `what` |
  | `three`, `frames`, `stopq` | the driver with its `--only`, or as it was |
  | `decoders` | `TMPDIR=FINDING SIGLAKE_FUZZ_TARGET=keys decoders FINDING/input`, which ends where it ended |

  The table a night's questions are asked of is the one `answers` makes, and
  stays there afterwards: URL is
  `file://$SIGLAKE_FUZZ_ROOT/night-scattered/t/logs`. After a night that did
  not run `answers`, make it with `answers.py PROGRAMS OUT --tables scattered
  --label night --minutes 1`. `answers` and `stored` need the
  `SIGLAKE_FUZZ_ROOT` that the finding was made under: a table's files name one
  another by their whole paths. What `store` found hangs on the moment at which
  a server was killed, and may take several turns to come again.

  `again.py` may say `"status": 400` and `"fault": "ended SIGKILL"` of one
  question: it was refused, and the reader ended afterwards.
- **The same on the last release?** Then it is not of the change at hand, but
  it is a fault. A night with `--beside PROGRAMS` gives both builds each
  finding of the first two rows above, for 25 minutes at the most, and says
  `NEW` where this one does worse: it ends or fails where the other does not, or
  takes over a quarter more time or memory. What looks new is tried three times,
  since a fault may come at one time and not at the next. What `burst`, `three`, `frames`,
  `stopq` and `cases` found is not given to the other build, since each is a
  measure of a whole run and not of one input, nor is an input of a target,
  which would need the other build's source: they are said to be not given
  again, and count as new. Run the driver, or the target, of the other build by
  hand. A fault that comes back in neither build counts as new too, since it
  was there once and may come only beside others: the last lines say "it came
  back in neither build". One that the other build gives again and this one
  no longer does is not new: it is counted with what "the other build does
  too". A finding that could not be given again for an
  error (a port that is held, a reader of the other build that will not
  start on the table) counts as new, and the night says that `again` did not
  run, and why: status 2 or 3.
- A fault that is known and left goes into the list `--allowed` names,
  `[{"name": "why it is left", "group": "a pattern", "target": "a driver"}]`.
  It is still counted, and marked. Keep the list short: a pattern that is too
  wide hides the next fault.

## Keeping it as a case

A finding that was mended becomes a case, one for each fault and as small as
still shows it, so that it does not come back:

- a question: `cases/questions/NAME.sql`, whose first line says what it is to
  be told and why it is here: `-- told 200 400, within 5, gib 1: ...`;
- a request: `cases/requests/NAME.json`, as `requests_grown.py` writes one;
- an input of a target: copied as it is to `cases/decoders/TARGET/NAME`, but
  for `questions`, whose input is a question like the first.

See the case fail on a build without the mend first. `python3 cases.py
PROGRAMS OUT` asks the first two of a build in some 25 seconds, and
`fuzz/build.sh test` gives the third to their targets, with a few thousand
inputs drawn from a fixed seed. (That is `cargo test --release` in this
directory with the versions the reader is built with, which `build.sh` copies
from its lock file; with any others the test fails and says so.) All the cases
together stay under 200 files and 1 MiB.

A form no list had goes into the list it was missing from as well (`forms.py`,
`bounds.py`, `requests_grown.py`), so that it is grown and combined from then
on.

## What each looks for

**Questions**

| driver | what it asks |
|---|---|
| `answers.py` | Questions whose answers are known: the rows are kept in SQLite too, and each question is asked of both. |
| `chosen.py` | Rows an index chooses, few and many, here and there and in stretches, of files of one row group and of a thousand: just those, and their own text and columns? |
| `chains.py` | One to eight `with`s over one another as people and agents write them, full of `case` and `coalesce`, of several builds: refused by one and answered by another? |
| `slower.py` | The same questions of two builds in turn: is one slower? |
| `honest.py`, `burst.py` | Plain questions that need much memory for what they ask, alone and many at one instant. |
| `questions.py`, `kin.py`, `told.py` | Every form of the grammar grown within itself and beside itself; expressions whose plan doubles a level; functions that make as much as they are told to. |
| `ways.py` | Chains drawn at random and grown until they are refused. |
| `ends.py`, `holds.py` | For every step that may double, the largest size that is not refused, let run alone; and what each size holds with the bound off. |
| `gathered.py` | Rows and texts made of nothing or of a table beside itself, and gathered into lists: does a look at the memory now and then see them in time? |
| `bounds.py` | The largest question let through and the smallest refused, of the forms a bound is meant for. |
| `beside.py` | Whether one ordinary asker is answered beside askers of questions with costly plans, and when `/healthz` says no. |
| `stopq.py` | Whether a reader that is told to end while questions are in it ends by itself, and how soon. |

**Requests and rows**

| driver | what it sends |
|---|---|
| `requests_grown.py` | Each thing a request says once or many times, by its length and by its number. |
| `behind.py` | A value said once beside many rows, behind plain rows that wait in the same log. |
| `late.py`, `longnames.py`, `slowfold.py` | Rows days late under long values: stored, folded, killed, started again; on a slow disk. |
| `three.py`, `waiting.py` | Full batches of all three signals at once; many long requests at once. |
| `store.py` | Sends, kills, starts, merges and a second writer: every row carries its number, and each is there once. |
| `stuck.py` | A table whose server ends whenever it starts: what keeps it up, and what gets it out. |
| `tables.py`, `catalog.py` | One table's store refusing or slow beside others; commits whose connection to the catalog is cut. |
| `values.py` | Requests drawn at random, of every field and every type, as protobuf and as JSON: does each column of each row hold what was sent? |
| `frames.py` | Long requests compressed in every way a sender may: does it live, are the rows there once, and how fast is each? |
| `rate.py` | Rows a second and files made, one build beside another. |

**Stored files**

| driver | what it does |
|---|---|
| `stored.py` | Spoils one file of a table at a time: as a disk may (`raw`), what stands under a checksum with the checksum left as it was (`unsealed`), or made right again, as a faulty writer may (`sealed`). It asks by every road there is to the rows: refused or as before, and does the reader live? And does `siglake upkeep`, run over that table, delete files that it still has? |

**Targets**, which `decoders.py` runs, seeds and restarts

| target | what it holds the functions to |
|---|---|
| `requests` | A request decodes to as many rows as it was acknowledged for, and to the same however it is cut into batches. |
| `json` | A request taken as JSON is the same rows after a turn through protobuf and back. |
| `said` | A request written as protobuf and as JSON, both by the target itself, is the same rows either way, and each row has the service, the times and the whole numbers that were said for it. |
| `wire` | A compressed body comes out whole or is refused, in no more room than it may take, on arrival and out of the log. |
| `manifests` | A table's lists of files are read as they were written, or refused. |
| `tally`, `packs`, `keys` | The counts, common terms and keys beside a table are read or refused, and find what was put in, merged or not. |
| `index`, `postings` | A word index gives the rows that hold a word, by every way of asking it. |
| `log` | Every whole request in a damaged log comes back, once and in order. |
| `questions` | Any text at all is planned or refused. |

Each also looks for an end of the process; `json`, `wire`, `manifests`,
`tally`, `packs`, `keys` and `index` for room asked for out of proportion to
the input too, and the others for a process that grows past 3,000 MiB.

**Both**: `cases.py`, everything that was found and mended. What was found and
is still open is no case yet: it would fail every run.

`base.py` is what the drivers stand on; `tablefiles.py` reads what a table's newest
version names without any code of the product; `sources.py` and `forms.py`
list where the forms come from.

## What they do not show

A run without a finding says that these forms, on this table and this machine,
did no harm. The forms are drawn from lists that people wrote, and most
findings so far were a form that a list did not have yet.

The true answer of a question is known for logs alone (`answers.py`). Of spans
and points the stored values are compared with what was sent (`values.py`),
and not what a question makes of them. A `sealed` file, whose checksum is right
again, may change an answer and is no fault: nothing here says whether the
change is one that the reader could have seen.

Known faults that a target passes over, so that it can look for others, are
said where it does so (`Known, and passed over` in `src/`): the counts of a
tally that say more than its bytes hold; a log's byte for how a request is
compressed, which is under no checksum; and a step between two rows of a word
that says 2^32 or more.
