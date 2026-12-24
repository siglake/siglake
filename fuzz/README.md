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

Linux with cgroups of version 2 and `sudo` for `systemd-run`, Python 3.9 or
later, the `zstd` program, and the Rust toolchain the programs are built with:
nothing else is installed. All of it, one step after another, with one
directory of what was found:

```bash
export SIGLAKE_FUZZ_ROOT=/data/fuzz/runs         # where tables and logs are made; nothing outside it is removed
fuzz/build.sh /data/target-fuzz                  # the targets, three minutes the first time
cd fuzz/drive
python3 night.py /path/to/programs /data/fuzz/out/tonight --allowed known.json \
    --decoders /data/target-fuzz/$(rustc -vV | sed -n 's/^host: //p')/release/decoders \
    --beside /path/to/the/last/release
```

`/path/to/programs` holds `siglake` and `siglake-query`. The night takes an
hour and a half, and a quarter of an hour more where `--beside` names another
build; that is with 16 processors (arm64) and 64 GiB, and it has not been run
on less. `--minutes` shares another time among the steps, `--only
answers,stored` runs some of them. It draws from the day's date, so every
night asks something else, and `--seed 20261224` has that night again. Nothing
here starts by itself: it is a command, for a person or for a job that
somebody sets up.

It ends with 0 where nothing new was found, with 1 where something was, and
with 2 where a step could not run or a fault put there on purpose, which the
first step asks about, was not noticed: a run that tested nothing is no pass.

One driver alone is `python3 answers.py /path/to/programs OUT --minutes 10`,
and `--help` has the rest.

**Run what is to show that a process lives with nothing else on the machine.**
What runs beside a question slows its growth, and a bound that looks at the
memory from time to time then sees it in time. The same question has been
given up five times of six on a full machine and has ended the reader twelve
times of twelve on a quiet one.

## Reading what was found

`OUT/found.json` lists the steps, whether each ran, and every kind of fault
once. `OUT/STEP/` has a directory for each kind: `input` is the smallest that
showed it, `found.json` says what was seen, and `STEP.jsonl` beside them has
every time it was seen. `OUT/STEP.log` is what the step said as it went.

- **Look at the replies too.** `OUT/replies.json`, and the last lines of the
  run, count every answer by status and, for a refusal, by its words. No fault
  and ten thousand refusals is a run that asked nothing; a 500 is a fault of
  the program whether or not a step looked for it. Two steps bring their own:
  `store` kills its server, and requests are cut off by it; `stored` spoils
  files, and 500 and 503 are what a question is to be told then.
- **Give the input again, alone, on a quiet machine**: a question with
  `again.py FINDING --programs new=DIR old=DIR --table URL`, which asks it of
  both builds; a request with `--again` or the seed of its driver; an input of
  a target with `SIGLAKE_FUZZ_TARGET=keys decoders FINDING/input`, which ends
  where it ended.
- **The same on the last release?** Then it is not of the change at hand, but
  it is a fault. A night with `--beside PROGRAMS` asks both builds each
  question it found, and says `NEW` where only this one fails. A request it
  found is asked of the other by hand.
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
PROGRAMS OUT` asks the first two of a build in some 25 seconds, and `cargo test
--release` in this directory gives the third to their targets, with a few
thousand inputs drawn from a fixed seed. All the cases together stay under 200
files and 1 MiB.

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
| `frames.py` | Long requests compressed in every way a sender may: does it live, are the rows there once, and how fast is each? |
| `rate.py` | Rows a second and files made, one build beside another. |

**Stored files**

| driver | what it does |
|---|---|
| `stored.py` | Spoils one file of a table at a time, as a disk may (`raw`) or with its checksum made right again, as a faulty writer may (`sealed`), and asks by every road there is to the rows: refused or as before, and does the reader live? |

**Targets**, which `decoders.py` runs, seeds and restarts

| target | what it holds the functions to |
|---|---|
| `requests` | A request decodes to as many rows as it was acknowledged for, and to the same however it is cut into batches. |
| `json` | A request taken as JSON is the same rows after a turn through protobuf and back. |
| `wire` | A compressed body comes out whole or is refused, in no more room than it may take, on arrival and out of the log. |
| `manifests` | A table's lists of files are read as they were written, or refused. |
| `tally`, `packs`, `keys` | The counts, common terms and keys beside a table are read or refused, and find what was put in, merged or not. |
| `index`, `postings` | A word index gives the rows that hold a word, by every way of asking it. |
| `log` | Every whole request in a damaged log comes back, once and in order. |
| `questions` | Any text at all is planned or refused. |

Each also looks for an end of the process and for room asked for out of
proportion to the input.

**Both**: `cases.py`, everything that was found once.

`base.py` is what the drivers stand on; `tablefiles.py` reads what a table's newest
version names without any code of the product; `sources.py` and `forms.py`
list where the forms come from.

## What they do not show

A run without a finding says that these forms, on this table and this machine,
did no harm. The forms are drawn from lists that people wrote, and most
findings so far were a form that a list did not have yet.

Known faults that a target passes over, so that it can look for others, are
said where it does so (`Known, and passed over` in `src/`): the counts of a
tally that say more than its bytes hold; a log's byte for how a request is
compressed, which is under no checksum; and a step between two rows of a word
that says 2^32 or more.
