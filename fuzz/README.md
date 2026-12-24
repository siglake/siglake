# Finding what breaks a server or a reader

Drivers that send a running `siglake` requests and questions that grow, are
drawn at random or are cut off halfway, and look at what becomes of the
process, the rows and the answers. They judge the built programs from outside,
so a build of any release can be set beside another.

What counts as a fault:

- a process that ends, by itself or by the kernel for its memory, whatever it
  was sent;
- a row that was acknowledged and is not in the table, or is there twice;
- an answer that is not the true one, or that another build or SQLite gives
  otherwise;
- a question of a few KB that takes over a GiB or over five seconds of
  processor, or one that keeps a processor busy after its asker has gone;
- an honest question that is refused.

## Running them

Linux with cgroups of version 2 and `sudo` for `systemd-run`, Python 3.9 or
later, nothing to install. Each program runs under a limit of memory without
swap, so that a kill is a kill. Runs are made under `SIGLAKE_FUZZ_ROOT` (an
absolute path without a link, `/tmp/siglake-fuzz` unless told), each in a
directory of its own name, and nothing outside it is removed.

```bash
export SIGLAKE_FUZZ_ROOT=/data/fuzz/runs
cd fuzz/drive
python3 answers.py /path/to/programs /data/fuzz/out/answers --minutes 10
```

All of it for an hour, one driver after another, with one directory of what was
found and an exit status that says whether anything is new:

```bash
python3 night.py /path/to/programs /data/fuzz/out/tonight --minutes 60 --allowed known.json
```

It draws from the day's date, so every night asks something else, and
`--seed 20261224` has that night again. A step that could not run makes the
status 2: a run that tested nothing is no pass.

`PROGRAMS` is a directory with `siglake` and `siglake-query` in it. Several of
them, separated by commas, are asked the same things in turn. What was found
is under `OUT`, a directory for each kind of finding with the smallest input
that showed it. `python3 DRIVER.py --help` has the rest.

**Run what is to show that a process lives with nothing else on the machine.**
What runs beside a question slows its growth, and a bound that looks at the
memory from time to time then sees it in time. The same question has been
given up five times of six on a full machine and has ended the reader twelve
times of twelve on a quiet one.

## Which one for what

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
| `frames.py` | One long request compressed in every way a sender may: does it live, are the rows there once, and how fast is each? |
| `rate.py` | Rows a second and files made, one build beside another. |

`base.py` is what they stand on; `tablefiles.py` reads what a table's newest
version names without any code of the product; `sources.py` and `forms.py`
list where the forms come from.

## What they do not show

A run without a finding says that these forms, on this table and this machine,
did no harm. The forms are drawn from lists that people wrote, and most
findings so far were a form that a list did not have yet. A new finding's form
goes into the list it was missing from, with its case kept beside the mend.
