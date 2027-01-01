# Running siglake

> Paths under `infra/`, `results/` and `dashboard/`, the manifests under `deploy/k8s/overlays/eks-*` and the
> scripts that drive them (`release.sh`, `eks_*.sh`, `cluster_writers.sh`) are the project's test rig on AWS,
> which is kept outside this repository. They are named here as the record of how a figure was measured.

What it needs, how its three roles are started, how telemetry is sent and
asked, and what each setting that matters does and costs. Every setting has
its default and its cost in the program's own help (`siglake ingest --help`,
`siglake compact --help`, `siglake query --help`); the defaults are the
configuration the published measurements were made with, unless a measurement
says otherwise.

This describes Siglake as of the commit it is in. The test releases
`0.1.0-test.1` to `0.1.0-test.11` named on these pages were cut from the
prototype's repository, before the code moved here.

## What it needs

- **An object store.** S3 (`s3://bucket/prefix`) is what it is measured
  against; `file:///dir` is there for a trial on one machine. Credentials
  come from the environment: keys in `AWS_ACCESS_KEY_ID` and
  `AWS_SECRET_ACCESS_KEY`, a web identity token, a container's
  credentials, or the role of the machine or the pod, which is what the
  tests use. The files under `~/.aws`, and so profiles and SSO, are not
  read. Google Cloud Storage
  (`gs://bucket/prefix`) is taken wherever S3 is: how its credentials
  are found and what has been run there is under
  [Google Cloud Storage](#google-cloud-storage).
  A table with no catalog is kept by its own directory, and each of its
  versions goes to one writer by a write the store makes only where no
  object has the name yet. S3 has it (`If-None-Match: *`), and so has
  Google Cloud Storage (`x-goog-if-generation-match: 0`). Of a store that
  answers that it has no such write
  (501), a server says so: it ends when it is to make the table, and a
  commit is tried again each half second, with a line in the log that
  says so when it first fails and each minute after. Such a store takes
  tables kept in a catalog, where the catalog says whose each version
  is. A store that takes the write and does not hold to its condition
  says nothing, and a server does not tell it from one that does: that
  takes writing one name twice, which it does not do, and there two
  writers of one table would each take a version for its own. Before a
  table without a catalog goes to a store that is neither of the two,
  write one name twice with the condition (`aws s3api put-object
  --if-none-match '*'`, with the store's endpoint): the second has to be
  refused (412).
- **A disk for each ingest server's write-ahead log** (`--wal-dir`). A
  request is acknowledged once it is synced there, so the disk's sync rate
  bounds the ingest rate. Measured on local NVMe and on EBS gp3 at 8,000 IOPS
  and 350 MiB/s, which is what the Kubernetes manifests ask for: the network
  volume carries what NVMe carries but for small requests from few
  connections ([Sending](#sending), "Small requests, and a log on a network
  volume"). The log is small: it holds what is not yet committed to the
  table. What is written
  to it is compressed, by the sender or else by the server: 150 to 270 MB/s
  at five to six and a half million spans or data points a second and at
  two and a half to three million log records.
- **A scratch disk for merges** (`--scratch-dir`), for the server and the
  compactor: a merge puts parts of an index there in place of holding them in
  memory. Without the setting a server with a log puts them in `merge-scratch`
  in the log's directory (`--wal-dir`), on the disk of its log; the compactor,
  and a server without a log, in the system's place for temporary files, which
  should not be one held in memory: what waits there is then memory of the
  process's: with `/tmp` held in memory, a server of four workers in 3 GiB
  sent long stack traces as fast as it took them was ended after 64.5 s, and
  with them on the disk of its log went on for three minutes, twice. What a
  merge puts by there is counted as memory all the same, as where it is held
  in memory. Folds put by there too: up to a quarter of the disk and half of
  the memory, 32 GiB at the most, and up to 8 GiB or half of the disk where
  that is less than 8 (`--merge-fold-room-mib`). On the log's disk what they put by
  leaves the log the room it may still come to (`--max-uncommitted-mb` less
  what it has, and for its segments in no batch yet, which no count has, the
  most the server holds of requests before they wait, as its line `requests
  wait when N MiB of them are held (--max-segments)` says, or a sixteenth of
  what the disk had for the log at the start, whichever is more, and what the
  workers' open batches may hold, `--batch-mb` for each), since a log that
  cannot be written ends the server: a merge whose sources' indexes come to
  more than is left holds what it would have put by in memory, counted
  (`siglake_merges_put_by_in_memory`), and a fold has three quarters of what
  is left at the most, or waits, counted among
  `siglake_merges_waiting_after_failure`. The room is less by
  all the log may still come to, so it is merges of large indexes that are
  held in memory, and long before the log is full: in the run on a disk of 16
  GiB below the first was after about a minute, when some 1,100 MiB of the
  log's 7,559 were behind rows not yet committed. Such a merge is held to
  nothing but the merges in flight, and takes the process past
  `--ingest-memory-mb`: that load in 4 GiB, its log on a disk of 4 GiB (1,865
  MiB its bound), held 3,683 to 3,837 MiB of its own for a target of 2,944, 20
  merges in memory each time, and every row was there once, three times of
  three. Nor does the room count the segments whose rows are committed and
  whose delete failed: they stay on the log's disk, named by every commit,
  until a delete goes through. On a log's disk of 16 GiB (15,120 MiB free to
  the server), five tables sent rows of 2,400 bytes as fast as they were
  taken, eight workers in 16 GiB, their late rows folded
  (`--merge-fold-day-rows 500000`), and one table's commits refused from 180 s
  for 300 s: the log came to its bound (7,234 MiB behind rows not yet
  committed), the disk to 8,243 MiB used at the most, 22 merges held in memory
  what they would have put by, the server held 12,387 MiB at the most, and
  every row was there once. A `--max-uncommitted-mb` told at or past what the
  log's disk has free leaves merges and folds no room on it at all: every
  merge then holds in memory what it would have put by, and every fold waits,
  for as long as the log is under its bound. Told nothing,
  `--max-uncommitted-mb` is half of what the log's disk has for it when the
  server starts: what is free there and what the log's directory holds
  already, but for what merges put by in it. The line at the start says the
  three figures (`rows stored and not yet committed may have 33402 MiB of the
  log behind them: half of the 66805 MiB its disk has for it, 66805 free and 0
  of the log's own (--max-uncommitted-mb)`). In 1.0.2 and before it was half
  of the disk's size, whatever else was on it. The figure is taken at the
  start, and does not follow what other data does on the disk afterwards. On a
  disk of 256 GiB of which other data took 74% (66,805 MiB free), the load
  above held 2 merges in memory, the first after about six minutes with some
  11 GiB of the log behind rows not yet committed, and every row was there
  once; with half of the size (128,473 MiB) it held 94. A thousand million
  rows of a hard log corpus, sent as fast as a server of 32 GiB took them,
  held none there (45 with half of the size), and every row was there. On a
  disk of 16 GiB as full (4,148 MiB free, the bound 2,074 MiB), three tables
  sent rows as fast as they were taken and one table's commits were refused:
  the log came to its bound, requests were answered 429, at least 1,372 MiB of
  the disk stayed free, the server lived, every row was there once, and 23
  merges held in memory what they would have put by. With half of the size
  (7,977 MiB) the log filled that disk 20 s into the refusal and the server
  ended ("No space left on device"). So while commits cannot be made a server
  that is told nothing may answer 429 sooner than 1.0.2 did, which took rows
  until half of the disk's size was behind rows not yet committed, where the
  disk had as much free: on a disk of 1,000 GB with 550 free at the start and
  nothing in the log, 500 GB, and now it is 275. To go on for longer through
  an outage, tell `--max-uncommitted-mb` more, but less than the log's disk
  will have free; merges and folds have that much less room beside the log.
  Where other data on that disk may grow after the start, give the log a disk
  of its own, or tell `--max-uncommitted-mb` under half of what will be free.
  Neither by itself keeps merges from holding in memory what they would have
  put by, as the runs on disks of the log's own above show: that takes a
  `--scratch-dir` on another disk, or a log's disk with room to spare. How
  much is by the workers, since the most their batches may hold is kept for
  the log: `--batch-mb` for each, which told nothing is 512 MiB, or a seventh
  of the memory for each worker where that is less. With the defaults merges
  and folds have no room at all where the log's disk had no more for it at the
  start than twice the batches and the requests together, for as long as the
  server runs, unless other data makes way there. For sixteen workers in 48
  GiB those are 7,008 and 1,536 MiB, so 17,088 MiB; with three processors or
  more, of 3.5 GiB of memory or more each, it is 1,216 MiB for each processor,
  19 GiB for sixteen. Every merge that puts parts by then holds them in
  memory, and every fold waits. With those sixteen workers in 48 GiB and the
  log on an empty disk of 16 GiB, the same five tables, one table's commits
  refused for 60 s, had 41 merges of 41 held in memory and the process 33,452
  MiB at the most for a target of 36,608; with nothing kept for the batches
  and half of the disk's size for the log it was 4 of 35, and 30,726 MiB;
  every row was there once both times. In the runs on a disk of 4 GiB above,
  the batches of eight workers are 584 MiB, which leaves merges some 480 MiB
  in place of some 1,070: hence 20 merges in memory each time, and 4 in one
  run with nothing kept for the batches. The log behind open batches is not
  counted: the most it could be is kept in its place. The manifests in
  `deploy/k8s` give the server and the compactor `--scratch-dir=/scratch`, an
  `emptyDir` on the node's own disk: what is put by is then neither on the
  log's volume, nor in memory.
- **A Postgres database for the catalog** (`SIGLAKE_CATALOG`), when there is
  more than one table. It holds a row a table (the two tables Iceberg's JDBC
  catalog keeps, and one of siglake's own that says which program keeps each
  table), and other engines open the tables by name through it. Give the role of
  every program at least the right to read all three (`GRANT SELECT` on
  `iceberg_tables`, `iceberg_namespace_properties` and `siglake_keepers`; the
  role that made them has it): one that may not, and may not make tables either,
  is refused as it connects. Give a program that writes, a server, a compactor
  or `siglake upkeep`, `INSERT`, `UPDATE` and `DELETE` on them too, and the
  first compactor of namespaces the right to make a table of its own beside
  them, `siglake_compactors`. (One of another role needs all four rights on that
  table instead.) One table by
  itself needs no catalog. The row alone says which version of its table is the
  newest. So the database has to keep every change it has answered, through a
  crash and through a failover: leave `synchronous_commit` on, and let no copy
  take its place that can be behind. And `SIGLAKE_CATALOG` has to lead to the
  database that takes the writes, not to one that sends what is only read to a
  copy: the programs go by what they read there. Where one was put back to an
  earlier state, the programs that see it commit nothing to its tables and say
  how to go on. Not every one can see it, and one of a release before 1.0.5
  takes rows out of the tables, and can cost whole ones. Read [When the
  catalog's database is put back](#when-the-catalogs-database-is-put-back)
  before anything is started on it.
- **Machines.** Linux on arm64 or x86-64; a release holds both. The figures
  on these pages are measured on Graviton (arm64) with 16 processors and
  64 GiB.
  A process of any role sizes itself by the processors and memory its
  container is held to.
  The arm64 programs run on any ARMv8 processor. The x86-64 programs are
  built for the level `x86-64-v3` (AVX2, BMI2, FMA and what goes with
  them): Intel's Core and Xeon processors since Haswell of 2013 and AMD's
  since Excavator of 2015, every Zen among them. Many of Intel's Pentium and
  Celeron models of those years, and its Atom ones before Gracemont, do not
  have it. On a processor without it a program says what it was built for and
  ends. Where a cloud's machine type may be placed on
  processors of several generations, ask for Haswell or newer.

## The programs

There is one command, `siglake`, and a process's role is its first
argument. The image `ghcr.io/siglake/siglake:<version>` starts `siglake`,
so a container's arguments begin with the role. The name is a
list of two images, one for arm64 and one for x86-64 (the same name with
`-arm64` or `-amd64` after the version), and a machine pulls its own by it.

Behind the command are two programs. `siglake` is ingest and compaction.
The reader is a program of its own, `siglake-query`, and `siglake query`
becomes it: what follows `query` is given to `siglake-query serve` as it
stands, in the same process, so whatever started `siglake query` signals
and waits for the reader itself (`siglake query --version`, with nothing
more, is `siglake-query --version`: the reader's own release). `siglake`
looks for `siglake-query`
beside itself and nowhere else, not along `PATH`. The image holds the two
in `/usr/local/bin`, and the tarball attached to the release on GitHub for
a machine without containers holds the two as well
(`siglake-<version>-linux-arm64.tar.gz`,
`siglake-<version>-linux-amd64.tar.gz`, each with its `.sha256`): keep
them in one directory. The step costs a reader's start about a
millisecond, and seven or eight where neither program is in the page cache
yet (on an m8gd.4xlarge: 4.7 ms against 3.6 ms from start to exit, 37.0 ms
against 29.5 ms with the cache dropped); a question asked of it costs the
same either way.

From 1.0.4 the licence is with the two: siglake's `LICENSE` and `NOTICE`, and
`THIRD-PARTY-NOTICES.txt` with the notices of the crates built into them, in
the image in `/usr/share/doc/siglake/` and in the tarball in
`siglake-licenses/`.

```
siglake ingest     OTLP in, files and commits out
siglake compact    compaction, upkeep and retention, apart from ingest
siglake query      SQL over the tables

siglake sql | tables | describe | explain | status    ask a reader, from a terminal or a script
siglake mcp                                           the same for an agent's host, as an MCP server
siglake profile set|list|use|remove                   readers' addresses and tokens, kept for later

siglake create-workspace <name> --tables-root <root>    a workspace's three tables
siglake create-table [namespace.]name --tables-root <root>
siglake retention [namespace.]name --tables-root <root> [--retention-secs N | --forever | --as-told]
siglake catalog list|namespaces|where|register|point|forget
```

The commands that ask a reader ([cli.md](cli.md), [mcp.md](mcp.md)) are
in `siglake` itself, so a machine that has the servers has them: in a pod,
`siglake status --endpoint http://siglake-query:7280` says whether the
reader is there and ready. They do none of a server's work and take none
of its settings: what a merge is told (`--scratch-dir` and the `--merge-`
flags) is no flag of theirs. A machine that only asks needs none of the
servers: the same commands are a program of their own, of a few megabytes,
attached to a release for Linux and macOS as
`siglake-client-<version>-<system>-<arch>.tar.gz` ([cli.md](cli.md) says
how it is had). Asked for a role, that program says it holds none and
exits 19.

Each program says which release it is with `--version`, and each role in
`siglake_build_info` (`siglake_query_build_info` for the reader) at
`/metrics`. The reader says it as JSON as well, at `GET /api/v1/version`.
`siglake --help` lists the commands and `siglake <command> --help` what
each takes; `siglake query --help` is the reader's own help, which names
its program.

`siglake catalog forget` takes a table's row out of the catalog and leaves its
files where they are. A server that is started on it afterwards makes no new
table over them: it is refused, and says how to have the old one back (`siglake
catalog point <namespace.table> <metadata file>`) and how to make a new one in
its place ([When the catalog's database is put
back](#when-the-catalogs-database-is-put-back)). A server of a release before
1.0.5 makes one all the same: as it starts, and, where it runs with
`--new-tables`, at the next request that names the table. So does the start of
one that has `--make-over-old-files` in its settings. Upkeep then deletes the
old one's files.

To drop a table, end what sends to it, wait until the server's log has none of
its rows (no file `.wal` is left under `<wal-dir>/tables/<namespace.table>` or,
of a server's own table, under `<wal-dir>/shard-…`), `forget` it and delete its
files. A compactor that had it says so once a minute until it is started again.

Another name can be given only to a server's own table (`--sink`): stop the
table's programs, note the file that `siglake catalog where` prints then,
`forget` the one name, `point` the other at that file, and start the programs
with the new name (`--catalog-table`, or `SIGLAKE_CATALOG_TABLE` for a command
without that setting). A table that requests name (`--tables-root`) is looked
for at the place that its name gives, and keeps its name. Under another a server
with `--tables-root` takes no row for it, and one that has rows of it left in
its log starts for none of its tables. Where it was given one, end the table's
compactors, note the file that `where` prints for the new name, `forget` that
name, and `point` the old one at the file.

`siglake catalog register` does not take a table back: that is for one kept by
the names in its own directory.

In release 1.0.0 ingest was `siglake serve` and a reader was started by
its program's name, `siglake-query serve`. `siglake serve` is still taken
as another name for `siglake ingest` in this release, and what started
`siglake-query serve` starts `siglake query` with the same arguments.

### Workspaces, with a catalog

A workspace is a namespace of the catalog with a table of each kind: `logs`,
`traces` and `metrics`. Tables are made ahead of time, under one root:

```bash
export SIGLAKE_CATALOG=postgres://user:password@host/database
ROOT=s3://my-bucket/tables

siglake create-workspace acme --tables-root $ROOT                      # acme.logs, acme.traces, acme.metrics
siglake create-table acme.audit --tables-root $ROOT --retention-secs 31536000   # one more table of logs

siglake ingest --sink null --tables-root $ROOT --compactor \
    --wal-dir /var/lib/siglake/wal --scratch-dir /var/lib/siglake/scratch
siglake compact --all-namespaces --scratch-dir /var/lib/siglake/scratch --listen 0.0.0.0:9090
siglake query --listen 0.0.0.0:7280
```

- `--sink null` with `--tables-root`: the server has no table of its own and
  writes the tables requests name. `--compactor` says a compactor is beside
  it: the server then merges only the commits it has just made, whose bytes
  it still holds, and leaves old files, upkeep and retention to the
  compactor.
- The compactor finds the catalog's tables, those made later among them
  (`--namespace acme` keeps it to one namespace). Several compactors deal a
  namespace's tables among themselves.
- The reader is told no table: a question names any table of the catalog as
  `namespace.table`, and the reader finds it then.
- With `--new-tables` a server makes the table a request names when it is
  not there. That is off by default: nothing then bounds how many tables
  senders can make.
- A reader that listens beyond its own machine (`--listen 0.0.0.0:7280`)
  and is told of no name holds no request to the name it asks under:
  [what a web page is refused](#what-a-web-page-is-refused) says what a
  page in a browser inside that network can then read of it, and how
  `--allow` or tokens close it.

A server has up to 16 named tables open at once (`--max-tables`); one that no
request has named for five minutes is closed and opened again by the next
request for it.

### Many small tables on one server

A server opens a table when a request first names it, and can have hundreds
open when `--max-tables` says so. What an open table costs its server,
measured between 50 tables and 1,000:

- **Threads**: one worker to begin with. The others of `--workers` begin
  when the table's rows wait for them, and end when none have for thirty
  seconds. The rest are the server's, whatever the number of its tables:
  the threads uploads and commits run on (`--io-threads`, 4), those of
  merges (`--merge-threads`, 2), and for each ingest thread one writer of
  the log, with up to three beside it that sync a round's files with it.
- **Memory**: about 20 MiB resident: what the table's decoder remembers of
  the shapes of its requests, the batch it is building, and the files kept
  for its next merge (those of all the tables together within
  `--merge-keep-mb`).
- **Commits**: a table that has rows is committed every five seconds
  (`--commit-interval-secs`), however few they are: about eight objects
  written to the store, and about seven statements at the catalog's
  database, the compactor's and the readers' among them.

One server of 16 processors and 61 GiB, a compactor and a reader beside it,
the catalog on a Postgres of the same machine, and 150,000 log records a
second sent among all the tables for three to five minutes
(`scripts/many_tables.sh`). The reader counted every acknowledged row of
every run, and no request was refused or left without an answer:

| tables | threads | memory, resident | commits a second | statements a second at the database | slowest request | the server stopped in |
|---|---|---|---|---|---|---|
| 50 | 137 | 3.3 GiB | 9.7 | 82 | 0.6 s | 0.2 s |
| 300 | 412 | 8.9 GiB | 57.9 | 423 | 1.5 s | 1.5 s |
| 600 | 702 | 14.0 GiB | 114.8 | 817 | 2.9 s | 1.7 s |
| 1,000 | 1,105 | 21.6 GiB | 194.2 | 1,358 | 5.0 s | 2.4 s |

- A table more is a thread and about 20 MiB. Before a server's tables shared
  its writers of the log and its upload and merge threads, the same four
  runs had 518, 2,767, 5,221 and 8,541 threads and 4.1, 15.8, 24.7 and
  36.6 GiB resident (5.9 GiB of the 15.8 in use by the allocator's count,
  which these runs did not take).
- After each run DuckDB read the end of every file the tables name, 28,673
  in all: each under a name of its own with the rows its table says
  (`scripts/files_check.py`).
- The slowest request is a table's first, which waits while the table is
  opened (and here made, with `--new-tables`). Tables are opened side by
  side: a request for one does not wait for another's.
- A server of 300 tables that was killed under that load was ready again
  3.4 s after it was started, the tables its log held rows of opened
  sixteen at a time. The 102 requests refused meanwhile were sent again, and
  the reader counted every acknowledged row once.
- A reader asks the catalog once a look (`--follow-ms`) for all the tables
  it has read, whatever their number, and reads again only those that have
  a newer version.
- What grows with the tables is the catalog's work and the store's: at
  1,000 tables 1,358 statements a second, for 150,000 records. Where the
  tables are that small, a longer `--commit-interval-secs` is fewer of both,
  and rows that can be asked that much later.
- A table no request has named for `--table-idle-secs` is closed, and its
  threads and memory go with it.

An hour of 300 such tables (`scripts/many_tables.sh mt300n 300 60`): all
540,044,850 rows acknowledged were counted and no request was refused;
the server had 403 threads and 10.0 GiB resident at seven minutes and 408
and 11.3 GiB at the hour (with a table's own threads, 2,876 and 16.5 GiB, then
4,910 and 20.9 GiB). DuckDB then read the end of each of the 65,212 files
the tables name: every one under a name of its own with the rows its table
says (`scripts/files_check.py`). The store told the compactor to slow down
on the way, as it does with so many small tables under one prefix:
deletes were refused in 643 of its 1,799 looks over the tables, and
what was left of a table's old versions waited for the next look.

What sharing the writers of the log costs a request, measured with the
program before and after in turn, the hard corpus at full rate for a minute
(`scripts/tables_latency.sh`):

| tables and connections | | taken | median request | 99th percentile |
|---|---|---|---|---|
| 1 table, 16 connections | before | 3.37M rows/s (2,633 MiB/s) | 2.4 ms | 133 ms |
| 1 table, 16 connections | after | 3.40M rows/s (2,661 MiB/s) | 2.6 ms | 147 ms |
| 16 tables, 64 connections | before | 2.99M rows/s (2,340 MiB/s) | 19.6 ms | 952 ms |
| 16 tables, 64 connections | before | 3.35M rows/s (2,619 MiB/s) | 17.6 ms | 979 ms |
| 16 tables, 64 connections | after | 3.32M rows/s (2,597 MiB/s) | 18.4 ms | 1,034 ms |
| 16 tables, 64 connections | after | 3.35M rows/s (2,615 MiB/s) | 17.9 ms | 893 ms |
| 16 tables, 256 connections | before | 3.31M rows/s (2,583 MiB/s) | 73.7 ms | 1,351 ms |
| 16 tables, 256 connections | after | 3.32M rows/s (2,595 MiB/s) | 73.4 ms | 1,331 ms |

No difference that is more than the difference between two runs.

### One table, no catalog

```bash
siglake ingest --sink s3://my-bucket/tables/logs --wal-dir /var/lib/siglake/wal
siglake query --table logs=s3://my-bucket/tables/logs --listen 0.0.0.0:7280
```

The server takes the table's kind of telemetry alone (`--shape`, logs by
default), does every merge itself, and keeps the table by the names in its
own directory. A compactor can still be put beside it (`siglake compact
--table s3://...` and `--compactor` on the server). A reader that listens
so, beyond its own machine and told of no name, holds no request to the
name it asks under
([what a web page is refused](#what-a-web-page-is-refused)).

Where more than one program commits to such a table, every one of them
is to be of 1.0.2 or later: a compactor beside the server, a second
server, and the commands `siglake merge`, `pack`, `retention` and
`upkeep`. Such a table gives each of its versions to one writer by the
version's name, and upkeep frees the names of the versions it retires
(`--upkeep-keep-secs`, 32 minutes). A writer of 1.0.0 or 1.0.1 that had
neither committed to the table nor read it for longer than that, while
another went on, committed next at a freed name, where nobody reads: the
rows were acknowledged and are not in the table. A server started in a
quiet hour beside a compactor and sent nothing for 45 minutes did so.
From 1.0.2 a writer that has neither committed nor looked for a minute
finds the table's newest version before it commits, three requests and a
listing where its own version has gone, and so puts nothing at a freed
name where versions are kept for a minute and as much more as the
writers' clocks and upkeep's differ, unless it is held up between that
look and its put for longer than versions are kept less the minute, or
the version it holds is itself not of the table's line. And a writer
looks at the version it began from after each commit, one request more
that reads that version's metadata. Where upkeep has taken that version
away, the writer lists the table's versions. Its own stands where it is
the newest. Where it lies at a freed name, the next name free or holding
a version made from another, the writer takes it away again and commits
on the table's newest. And where the next was made from it, or it has
been retired in its turn, the writer goes on to the newest version and
looks for its commit there. A server's commit of rows is told by its
log's entry, which every later version bears until the log's next commit
writes its own, or a commit of another log takes it out as thirty days
old (["The name of a log"](#the-name-of-a-log)). Where the newest
version does not bear it, the commit lay at a freed name, as far as the
table says. The server does not make it again of the same files, which
an upkeep may have deleted: it ends, the whole server with every table
it serves and as at a kill (under `--wal-sync none` what was answered
and not yet written to the log is lost), with `commit failed: version …
was put for this commit and is not the table's newest …` in its log.
Start it again, and it reads its log and commits those rows, once, but
for an older writer beside. A merge, and the rows of a server started
with `--no-wal`, are taken for made (the changelog says under 1.0.2 what
that leaves open): a server without a log is not for a table whose
versions are kept for less than its commits can be held up. The rule
holds once every program that commits to the table keeps it. Coming from
1.0.0 or 1.0.1, move first the program that runs the table's upkeep,
which is the compactor where there is one, and the writers soon after;
or, where versions are kept for less than a minute or a writer may be
cut off from the store for as long as versions are kept, stop them all
and start them together: the changelog says under 1.0.2 what a writer of
this release and upkeep of an older one can do between them, and what an
older writer goes on doing. Two servers must not write under one log's
name, as two that run over copies of one log directory do: each takes
the other's entry out of the table, and from 1.0.5 each stops at the
other's next commit. A table kept in a catalog never had
the fault: the catalog says which version is the table's (["What to
watch"](#what-to-watch) has the counts).

Every program that commits to such a table must be allowed, in the
store, to list the table's `metadata/` and to delete there, beside
reading and writing: a writer that finds itself behind what upkeep has
retired lists the versions and takes its own away. Where the store
refuses either, that commit is not made. It is tried again every half
second and the log says so; the rows stay in the server's log, and the
server takes more for the table only while it has room, until it is
allowed. Nothing is lost by it.

## Sending

One port (4318 by default, `--listen`) takes OTLP over HTTP and over gRPC:

| kind | HTTP | gRPC |
|---|---|---|
| logs | `POST /v1/logs` | `opentelemetry.proto.collector.logs.v1.LogsService/Export` |
| traces | `POST /v1/traces` | `opentelemetry.proto.collector.trace.v1.TraceService/Export` |
| metrics | `POST /v1/metrics` | `opentelemetry.proto.collector.metrics.v1.MetricsService/Export` |

Over HTTP the body is protobuf (`content-type: application/x-protobuf`) or
JSON (`application/json`), plain or compressed with gzip or zstd
(`content-encoding`). JSON is rewritten as the protobuf it says, which costs
the server more than protobuf does: a sender that can send protobuf should.
A server takes 53 to 62% of the rows a second as JSON that it takes as
protobuf ([the endpoint's page](otlp-endpoint.md) has the measure).

Which table a request is for is said in a header:

- `siglake-workspace: acme` sends the request to `acme.logs`, `acme.traces`
  or `acme.metrics`, by the endpoint it came to. One header serves a sender
  of all three kinds; in an OpenTelemetry Collector it is one line of the
  exporter's `headers`.
- `siglake-table: [namespace.]name` names one table. A table takes its own
  kind alone.
- With neither, a request goes to the server's own table if it has one of
  that kind, and otherwise to the workspace `default`.

Names are of lower-case letters, digits and `_`, begin with a letter and are
at most 64 long. Everything the endpoints take and answer is in
[otlp-endpoint.md](otlp-endpoint.md).

An attribute keeps the type it was sent as: a whole number, a decimal and a
boolean go each to a map of that type beside the map of strings
(`span_attributes_int` beside `span_attributes`, and so for a record's, a
resource's and a scope's), and a question compares and adds them as what
they are ([sql-endpoint.md](sql-endpoint.md)). There is no setting for it.
What is sent as strings only is stored as before and loads within 2% of
the rate it had; spans whose every resource carries numbers load 6.5%
slower than when they were kept as text ([benchmarks.md](benchmarks.md)).
A table made by `0.1.0-test.5` or an earlier release has every value as
text; it is read as it is, and a server or a compactor of a later release
does not add to it: make a new table for what is sent from then on.

A request is answered once it is synced to the write-ahead log (200, an
empty body), and its rows are in the table within a commit or two (a commit
every five seconds, `--commit-interval-secs`). What is acknowledged is in the
table, for as long as the catalog's database keeps what it has answered ([When
the catalog's database is put back](#when-the-catalogs-database-is-put-back)),
and a request sent again to the server that took it is in the table once: see
"Requests sent again".

| reply | when |
|---|---|
| 200 | taken, and synced to the log; or taken before and not taken again, which the answer's partial success says |
| 400 | the body is not an export request or does not decompress, a header's name is not a name, or the table named holds another kind |
| 401, 403 | with tokens: no token, or one that may not send to the workspace |
| 404 | no table of that name (create it, or start the server with `--new-tables`) |
| 413 | a body over 10 MiB as it arrives (`--max-body-mb`) or 256 MiB decompressed (`--max-decompressed-mb`); a gRPC message over 20 MiB (`--max-grpc-message-mb`); more than 1,048,576 rows in one request (`--max-request-rows`); rows that would repeat more than 128 GiB of what a resource, a scope or a metric says once, or one row of more than 128 MiB, all its columns together with what stands around it (`--max-row-mb`) ([the limits of a request](otlp-endpoint.md#the-body)). The line of the answer says which, with the sizes, and nothing of the request is stored |
| 415 | neither protobuf nor JSON, or a content encoding that is not gzip, zstd or none; at a gRPC address, a content type that does not begin `application/grpc` |
| 429 | send again: the server is well and has had no room for the request for four seconds (`--max-wait-secs`), or has been measuring others for as long, the request's workspace has sent what it may (`--limits`), the store takes none of its table's files (`--refused-uploads-mb`), or too many rows of its table wait for merges of old files and do not come down, where the server was told how many may (`--merge-old-refuse-rows`) |
| 503 | send again: the server has as many tables open as it may, cannot open the table now, is stopping, or is still taking the same request |

Over gRPC the same are `INVALID_ARGUMENT`, `UNAUTHENTICATED`,
`PERMISSION_DENIED`, `NOT_FOUND`, `RESOURCE_EXHAUSTED`, `UNIMPLEMENTED` and,
for 429 and 503 alike, `UNAVAILABLE`. A request that is refused is told
why in the answer and counted (`siglake_rejected`); the server writes no
line of its log for it, whatever the reason. A server whose memory for requests is all taken lets the
request wait, for four seconds at the most (`--max-wait-secs`): a busy
server has room again in well under one.

A server asks each sender to open a new connection now and then
(`--max-connection-age-secs`, 300; the manifests say 60), so that senders
spread again when servers are added or replaced behind something that
spreads connections and not requests. Told to stop (SIGTERM), a server takes
no more connections, answers what is under way, writes what its log holds to
the table and ends. A request that fills many files by itself is written to
its last row first ("A request that is more than one file"), which was 45 s
for the longest of those that were tried. What it says while it waits is under
"Stopping and starting again".

### Small requests, and a log on a network volume

A request waits for the sync of its bytes in the log, and requests that
arrive together share one sync. On a local NVMe disk a sync costs so little
that the size of a request hardly shows. On a network volume each sync of
small appends is about two writes of the volume's IOPS, and a few
connections that send small requests one after another are held to that:
the server's processors stand idle while it waits for the volume. Measured
with 302 million data points of the hard metric corpus (90 GiB of
protobuf), the sender on the server's machine: an m9gd.4xlarge with the log
on its NVMe disk, beside an m9g.4xlarge with the log on gp3 at 8,000 IOPS
and 350 MiB/s, which is what the Kubernetes manifests ask for. Data points a
second acknowledged, with MiB/s of protobuf, the middle of three turns:

| data points a request | connections | NVMe | gp3 | gp3 of NVMe |
|---|---|---|---|---|
| 437 at the mean, 223 at the median | 16 | 7.45 million (2,279) | 1.64 million (502) | 22% |
| | 64 | 7.87 million (2,408) | 3.27 million (999) | 42% |
| | 256 | 7.92 million (2,423) | 7.70 million (2,356) | 97% |
| 2,188 | 16 | 8.12 million (2,482) | 7.92 million (2,422) | 98% |
| | 64 | 8.21 million (2,511) | 8.10 million (2,477) | 99% |
| 8,313 | 16 | 8.29 million (2,534) | 8.08 million (2,470) | 97% |
| | 64 | 8.29 million (2,534) | 8.18 million (2,502) | 99% |

Log records, 1,982 a request from 16 connections: 4.24 million a second
(3,314 MiB/s) on NVMe and 4.15 million (3,245 MiB/s) on gp3.

So with the log on a network volume, send a few thousand records, spans or
data points a request, or send from many connections: either carries what
NVMe carries. A sender that passes each small request on as it came in does
neither. The OpenTelemetry Collector's exporters batch only where they are
told to (`batch` under `sending_queue`, off unless set; 8,192 items or more
a batch where it is). More IOPS alone do not make up for small requests: the
same 437 points a request from 16 connections were 2.06 million a second at
10,000 IOPS and 2.56 million at 24,000, where the time of one write bounds
it. And the volume's MiB/s is not what binds here: the log writes 247 to
282 MiB/s at these rates, which the 125 MiB/s a gp3 volume comes with would
not carry and the manifests' 350 does.

## Asking

`POST /api/v1/sql` on the reader, with `{"query": "..."}`. What it promises is
in [sql-endpoint.md](sql-endpoint.md): the answer whole or a line at a time,
or as an Arrow stream, CSV or a Parquet file,
what a question may take, and a kind for every reply that is no answer.

```bash
curl -s host:7280/api/v1/sql -H 'content-type: application/json' -d '{
  "query": "select timestamp, service_name, body from acme.logs where word_terms(body, '\''timeout'\'') order by timestamp_ns desc limit 20"}'
curl -s host:7280/api/v1/sql -H 'content-type: application/json' -d '{"query": "describe acme.traces"}'
curl -s host:7280/api/v1/tables
curl -s host:7280/api/v1/attributes -d '{"table": "acme.traces", "from": "2026-01-31T12:00:00Z"}'
curl -s host:7280/api/v1/attributes/values -d '{"table": "acme.traces", "key": "http.route"}'
curl -s host:7280/api/v1/sql -H 'accept: text/csv' -d '{"query": "select timestamp, service_name, body from acme.logs limit 1000"}' > rows.csv
```

`/api/v1/tables` lists the tables a question may name: with tokens, those of
the workspaces the request's token may ask of. `/api/v1/attributes` lists the
keys of a table's attributes, and `/api/v1/attributes/values` the values under
one, for menus and completion, without reading the rows for the keys
([which attributes a table has](sql-endpoint.md#which-attributes-a-table-has)).

A reader looks for a newer version of each table every second
(`--follow-ms`), so rows can be asked a few seconds after they were
acknowledged.

An agent's host asks the same reader at `POST /mcp`: the reader answers
the Model Context Protocol itself, with the tools `siglake mcp` has, to
whoever it answers a question, and a call of a tool is what it would be
at the reader's own addresses: one that reads rows is one of its
questions ([mcp.md](mcp.md#over-http-from-the-reader-itself)). It does so
unless it is told not to (`--no-mcp`). On unless told, it costs a reader
that is never asked there 0.6 MiB of its program (0.4%), ten lines in
each scrape of `/metrics` and a line when it starts, and lets in no one a
question does not: who may ask at `/mcp` is who may ask at `/api/v1/sql`.
A call costs what it asks of the reader and the making of its answer
([mcp.md](mcp.md#what-a-call-may-take) has the figures).

## Tokens

Without a file of tokens every request is taken and every question answered,
as on a network of its own; but that a reader refuses a request that bears
an `Origin` it was not told of, or asks under a name it does not know
where it holds names ([below](#what-a-web-page-is-refused)). With one
(`--tokens <file>`, or `SIGLAKE_TOKENS`)
a server takes a request only with a token that may send to its workspace,
and a reader answers a question only with one that may ask of every
workspace whose tables the question names (`Authorization: Bearer <token>`):

```json
{"tokens": [
  {"name": "acme-collector", "token": "...", "send": ["acme"]},
  {"name": "acme-dashboards", "sha256": "...", "ask": ["acme", "shared"]},
  {"name": "operators", "token": "...", "send": ["*"], "ask": ["*"]}
]}
```

`sha256` is the token's SHA-256 in hex, for a file kept where the tokens
themselves should not be. The file is read again within seconds of a change,
so a token is added or taken away without a restart. `/healthz`, `/readyz`
and `/metrics` stay open, and so do the server's `/stats` and the reader's
`/api/v1/version`. A reader's `/stats`, `/held`, `/heap` and
`/heap/allocator` name its tables, every workspace's: with tokens they are
for a token that may ask of every workspace (`"ask": ["*"]`), and so are
the three series of its `/metrics` that name tables, which a scrape
without such a token is answered without
([how Prometheus sends it](sql-endpoint.md#the-other-paths)). A
server's `/metrics` is held the same way: the series that carry a
workspace's or a table's name (`siglake_table_requests`,
`siglake_table_records_in`, `siglake_table_bytes_in`,
`siglake_table_wire_bytes_in`, the three `siglake_table_repaired_`, and
`siglake_workspace_refused_limit`) are for a token that may ask of every
workspace, the one the reader takes for its operators, and a scrape
without it is answered the server's own sums and one comment line that
says what is left out. Prometheus sends it to the server as it does to
the reader. A server's `/stats`, `/heap` and `/heap/allocator` and the
compactor's pages name nothing, and stay open.

**Apart from `/api/v1` a reader's port is for its operators, and is not
to be reachable by those who hold tokens.** What `/metrics` and the other
paths say without a token are the reader's own sums: the questions asked
of it, what they hold together, what it asked of the store. They count
every workspace's questions, and name none. An asker with a token for
some workspaces is told on `/api/v1` only of its own question (a refusal
for memory says what the question's own step held, and not what all
questions hold), but anyone who can reach `/metrics` reads how busy the
reader is with everyone's. Give askers `/api/v1` and nothing else, by
what stands in front of the reader.

A token
that may only send is refused every question, one that names no table
(`select 1`) included; such a question is answered for any token that may
ask of some workspace.

## What a web page is refused

A reader without tokens answers whoever reaches its address, and a page
open in a browser on the same machine or inside the same network reaches
it: the browser makes the page's requests from where it runs. Such a
reader holds every request to the two things of it that show a page, and
refuses what fails either. The reply is 403 with `"kind": "request"`,
and its words say which origin or name was refused and name the flag
that lists one. Not everything a page can have a browser send is
refused so: [what stays open](#what-stays-open-and-what-closes-it) is
below.

- **Its `Origin`.** A browser sends one with what a page's script asks
  of another site so as to read the reply (`fetch`, `XMLHttpRequest`),
  and with every request that is neither GET nor HEAD, whatever it
  asks. A request that bears an origin the reader was not told of is
  refused, at every address and by every method, before anything else of
  it is read. A client that is no browser bears none of its own: the
  `siglake` client, a collector, an agent and `curl` are refused for
  none, and a dashboard's backend only where it hands on the `Origin`
  its browser sent it.
- **The name it asks under** (`Host`, and `:authority` in HTTP/2). A
  page can point a name of its own at an address inside the network and
  ask under it. The browser then takes the reader for the page's own
  site: it sends no origin with a GET, and lets the page read the reply.
  A request under `localhost`, under an address in figures
  (`127.0.0.1:7280`, `[::1]:7280`, `10.0.0.5`), under a listed name, or
  under no name at all is answered. Under any other name it is refused
  **where the reader listens on loopback only**, which is the default
  and is told from the address the reader is bound to (127.0.0.0/8,
  `::1`), and **where it listens wider, once any name is listed**. Where
  the name is held, a request with more than one `Host` is refused.
  Only `localhost` itself is known without listing. A name under it
  (`x.localhost`) is a name like any other: not every browser answers
  such a name itself, and one that asks a name server about it can be
  pointed anywhere. `--allow .localhost` lists every name under it.

`--allow` lists what is allowed, an origin or a name, and may be given
more than once; without it, what the environment's `SIGLAKE_ALLOW`
lists, with commas between. Given the flag at all, a reader leaves the
environment's list out whole: the two are not put together.

```bash
# The tables are the catalog's in each of these (SIGLAKE_CATALOG);
# without a catalog, name them as well (--table, --traces-table,
# --metrics-table).
#
# A dashboard's pages may ask this reader from the browser, and read
# what they are answered.
siglake query --allow https://grafana.example.com
# Behind a proxy on the same machine that keeps the name it was asked under.
siglake query --allow logs.example.com
# In a cluster, the Service `siglake-query` of the namespace
# `observability`: each form of its name, and the balancer's.
siglake query --listen 0.0.0.0:7280 \
    --allow siglake-query \
    --allow siglake-query.observability \
    --allow siglake-query.observability.svc \
    --allow siglake-query.observability.svc.cluster.local \
    --allow logs.example.com
```

An origin is written as a browser names the page: a scheme, a host, and
a port where the scheme has not its own, with no path. `null`, which a
browser sends for a page that has no origin of its own, cannot be
listed. A name is written alone, without a port, in any case; with a dot
before it, it is every name under it and not the name itself. What is
neither is refused when the reader starts, with why.

**What has no scheme is a name, whatever was meant.**
`--allow grafana.example.com` lists a name the reader may be asked
under, and not the dashboard's origin, which is
`https://grafana.example.com`; and as any listed name does, it has a
reader that listens wider refuse every request under a name that is not
listed. A reader says when it starts what it took as origins and what
as names, a line for each.

**In a cluster** a Service is asked under four forms of its name,
by how near the asker is: `siglake-query` from its own namespace,
`siglake-query.<namespace>`, `siglake-query.<namespace>.svc`, and the
full `siglake-query.<namespace>.svc.cluster.local` (or whatever the
cluster's domain is); and under the name of the balancer or the Ingress
before it, where that hands its own name on. Once any name is listed a
request under a form that is not listed is refused, so list each that is
used (`.svc.cluster.local` lists the full form of every Service and no
shorter one). An address in figures is always answered: the kubelet's
probes and a Prometheus that scrapes pods by their addresses need no
listing. The manifests in `deploy/k8s` list nothing, since the names
their reader is asked under are not theirs to know.

**What changes for a reader that ran without tokens before 1.0.2:**

- What stands in front of the reader on the same machine and hands on
  the name it was itself asked under (a proxy that keeps the outer
  `Host`, the reader on `127.0.0.1`), and a name of your own that leads
  to the reader's loopback address (one in the machine's own file of
  names, `host.docker.internal` from a container of Docker Desktop, a
  name under `.localhost`), is refused until the name is listed. So is a proxy
  that asks under a name of its own making, as nginx does where its
  `proxy_pass` names a group of servers
  ([below](#what-stays-open-and-what-closes-it)).
- A dashboard that asks the reader straight from the browser, and one
  whose backend hands the browser's `Origin` on, is refused until its
  origin is listed.
- A request that bears more than one `Host` is refused where the name is
  held: on loopback, and wider once a name is listed.

### What stays open, and what closes it

**A reader without tokens that listens wider than loopback, with no
name listed.** It is asked under names nobody wrote down for it (a
Service's in a cluster, a container's in Compose), so until a name is
listed it holds no request to its name. A page open in a browser inside
that network can then read by GET, under a name it has pointed at the
reader's address, what the reader says without a question: `/stats`,
`/held`, `/heap`, `/heap/allocator`, `/metrics`, `/api/v1/tables` and
what is under it, `/api/v1/version` and `/readyz`, which is the reader's
counts, what it holds, the names of its tables and how long each keeps
its rows. It reads no rows: a question is a
POST, a page's POST bears the page's origin, and that is refused
wherever the reader listens. A reader without tokens that listens so
says this in a line when it starts. A reader in a container listens so
inside it, however its port is published: one published on the
machine's `127.0.0.1` alone is reached by a browser on that machine, and
holds no name until one is listed. Listing the names the reader is
asked under closes it (where a reader is only ever asked under
addresses, `--allow localhost` names nothing new and has every other
name refused). Tokens close what asks for a token: the rows, the names
of the tables and what the reader says of itself at length. `/readyz`,
`/healthz`, `/api/v1/version` and `/metrics` but for its lines that name
tables ask for none, and a page reads them so on a reader with tokens
too, until names are listed there.

**What a page has a browser fetch without reading it.** A browser sends
no `Origin` with a GET that a page does not read: an image, a script, a
frame, a navigation, a `fetch` told `no-cors`. Under a name the reader
knows, its address in figures among them, such a request is answered.
The page reads nothing of the reply, and the work of the answer is done
all the same: `/held`, `/heap` and `/api/v1/tables` each cost a walk of
what the reader holds or an asking of the catalog, and
`/api/v1/tables/<name>` a read of the table's metadata. No question is
asked so, since a question is a POST. `Sec-Fetch-Site`, by which a browser
says what kind of request it makes, is not looked at: that is not built.
Tokens close it for every address that asks for one.

**A page can keep questions out of a reader without tokens so.** A request
for `/api/v1/tables/<name>` has a place among the questions answered at
once (`--max-questions`) until it is answered, ten seconds at the most. A
page that has a browser fetch it as an image, as often as the reader has
places, has them all where the store is slow, and every question is told
503 meanwhile: four images did so to a reader of four places. Such a
request bears no token, so a reader with tokens refuses it (401) before it
has a place. What those who hold tokens may take of the places, by this
address as by questions, is bounded by `questions_at_once` of their
workspace ([below](#what-a-workspace-may-ask-at-once)). A reader without
tokens that is given such a file holds each workspace to it as well, which
leaves places to questions of the others.

**A reader on loopback behind something that rewrites `Host`.** A
reverse proxy that sends the reader the reader's own address as `Host`,
as nginx and Apache do unless told to hand the name on, hides from the
reader the name the proxy itself was asked under. A page under a name it
has pointed at the proxy then reads by GET through it; the reader sees
its own address, and says nothing of this when it starts. Hold the name
at the proxy: have it answer only under the names that are yours.

What nginx sends unless told otherwise is what its `proxy_pass` names
(`$proxy_host`, by its documentation). Where that is the reader's
address in figures, or `localhost`, the reader answers, as above. Where
it is a group of servers (`upstream readers { server 127.0.0.1:7280; }`
with `proxy_pass http://readers;`), the reader is asked under the
group's name, and a reader that holds names (one without tokens on
loopback, and any once a name is listed) refuses every request (403)
until that name is listed: `--allow readers`. Listed, it has the reader
answer nginx; the name nginx itself was asked under is hidden from the
reader as before, and is held at the proxy.

**A page of a listed origin** is answered, and told that it may read
its answer: every reply to it bears `Access-Control-Allow-Origin` with
its origin and `Access-Control-Expose-Headers` (`Retry-After`,
`WWW-Authenticate`, `Allow`, `Mcp-Session-Id`), and every reply of a
reader told of any origin says `Vary: Origin`. What a browser asks ahead
of a request it would not make unasked (`OPTIONS` with
`Access-Control-Request-Method`) is answered 204 with `GET, POST`, the
headers it asked to send, and ten minutes for the browser to keep the
answer ([sql-endpoint.md](sql-endpoint.md#asked-from-a-web-page) has
each header). No reply names every origin (`*`), and none says
`Access-Control-Allow-Credentials`: a page sends a token by its own
script, in `Authorization`, and nothing the browser keeps for the
reader's address is asked for.

**A reader with tokens** refuses no request for its origin: a page has
no token unless it was given one, and with one it is an asker like any
other. Told of nothing, such a reader answers as it would without
`--allow`, byte for byte. Told of an origin, that origin's pages are
told that they may read, as above, and what their browser asks ahead,
which it sends without the token, is answered before the token is asked
for. Told of a name, it holds every request to the name it asks under
as a reader without tokens does once names are listed: at every
address, `/readyz`, `/healthz`, `/api/v1/version` and `/metrics` among
them, and before a token is looked at. Told of no name it holds none, on
loopback either. `/mcp` alone refuses an origin it was not told of with tokens
as without ([mcp.md](mcp.md#over-http-from-the-reader-itself)).

`siglake_query_requests_refused{why="origin"}` and `{why="name"}` count
what a reader without tokens refused so, at every address; but an
origin refused at `/mcp` is counted there, with tokens as without
(`siglake_query_mcp_refused{why="origin"}`). A reader with tokens has
the line for names once a name is listed, and until then neither line.

**A server holds no request to its origin or to its name** in this
release, with tokens or without: what is above is the reader's. A
server without tokens takes what a page can have a browser send it. A
page under a name it has pointed at the server's address is to the
browser the server's own site: it posts rows as any sender does, and
reads `/stats`, `/metrics`, `/heap` and `/heap/allocator`. A page of
another site reads
nothing and cannot post rows: a browser asks ahead of a POST of JSON,
of protobuf or of gRPC to another site, the server answers that asking
404, and the browser sends nothing; and what a page may post unasked,
plain bytes with no content type, plain text or a form, is taken at no
address (415). Run a server with tokens, with which a page has nothing
it may send. Tokens close the posting and not the reading: `/stats`,
`/heap`, `/heap/allocator` and the sums of `/metrics` ask for no token
([Tokens](#tokens)), and a page under a name it has pointed at a server
with tokens reads them still: the server's own counts, where its memory
is held and what its allocator says, with no workspace's or table's
name and no row. To close that as well, keep the server's port from
networks that browsers are on.

## What a workspace may send

Without a file of limits a server takes whatever it is sent. With one
(`--limits <file>`, or `SIGLAKE_LIMITS`) it holds each workspace to what the
file says of it:

```json
{"default": {"mib_per_second": 64, "rows_per_second": 500000},
 "workspaces": {
   "acme": {"mib_per_second": 512, "burst_seconds": 5},
   "ours": {}
 }}
```

`mib_per_second` is of the requests' protobuf once decompressed, which is
what `siglake_bytes_in` counts, whatever a request was sent as.
`rows_per_second` is of log records, spans and data points together. A
workspace is held to each that is given. One the file names with neither
(`ours`) is held to nothing; one it does not name is held to `default`, and
to nothing where there is none.

A workspace that has sent less than it may has that to send at once, up to
`burst_seconds` seconds' worth (1 unless said). A request is taken while
its workspace has anything left, whatever the request's size, and what it
takes beyond that is owed: no request is too large for a limit, and over
any long time a workspace is taken at its rate. While it owes, its requests
are answered 429 (over gRPC, `UNAVAILABLE`), over HTTP with `Retry-After`
the seconds until it has something left, sixty at the most, and an OTLP
sender sends them again. A request is refused once it is read and before it
is decompressed or counted, so one refused costs the server its reading.

Sent to for a minute as fast as it was answered, a workspace held to
200,000 rows a second was taken at 202,600, which is the minute's worth and
the second's worth it began with to within 0.4%; one held to 40 MiB a
second with five seconds' worth at once was taken at 43.2 MiB a second,
which is the same to within 0.3%; and a third, held to nothing, was taken
beside them at the million rows a second it sent and not refused once
(`scripts/limits_check.sh`).

The limit is each server's own. Of several servers each holds a workspace
to it, so one whose senders are spread over three servers is taken at up to
three times the rate: write a limit as what one server may take of the
workspace. One limit kept across servers is not there yet.

The file is read again within seconds of a change, as the tokens' file is,
so a limit is changed without a restart: one doubled in the file under a
load was what the workspace was taken at four seconds later. A workspace
whose limit changed begins with a burst's worth of the new one. A file that
does not parse changes nothing, and the server's log says so.
`siglake_workspace_refused_limit`, labelled by workspace, counts the
requests refused, with a line for every workspace that is held to anything
and has sent; `siglake_refused_limit` is all of them.

### What a workspace may ask at once

A reader given the same file (`siglake query --limits <file>`, or
`SIGLAKE_LIMITS`) takes one thing of it, `questions_at_once`: the most
questions reading a workspace's tables that the reader answers at once.

```json
{"default": {"questions_at_once": 16},
 "workspaces": {
   "acme": {"questions_at_once": 4, "mib_per_second": 512},
   "ours": {}
 }}
```

A question is counted for every workspace whose tables its words name, and
has a place in each of them or is not begun: one more than a workspace may
have is answered 429, kind `busy`, with `Retry-After: 1`, and says which
workspace is at its limit. It takes none of the places the reader has for
all workspaces together (`--max-questions`), which is what the limit is
for: a workspace that asks more than the reader can answer fills its own
places and leaves the rest to the others. A question that reads no table
is counted for none, and neither is a plan (`/api/v1/explain`).

A server takes no notice of `questions_at_once` and a reader none of the
rates, so one file serves both; the rules for a workspace the file names
with nothing and for one it does not name are the same. The limit is each
reader's own, as a rate is each server's. The file is read again within
seconds of a change, and a change of `questions_at_once` alone leaves a
server's workspaces what they had left to send. A server of 1.0.1 or
before does not know the key and does not start with a file that has it:
bring the servers to 1.0.2 before the key is written. A reader started
with `--limits` needs the file. One that finds `SIGLAKE_LIMITS` in an
environment it shares with a server, and no such file where it runs, says
so and starts with no workspace held to anything.

At `/metrics`, `siglake_query_workspace_questions_refused` is how many
questions were told to come back for a workspace's limit, of all
workspaces together. `siglake_query_workspace_questions_under_way`,
labelled by workspace, has a line for every workspace that is held to a
limit and has questions under way now. Those lines name workspaces, so
they are said to whom the lines that name tables are ([tokens](#tokens)).

## Requests sent again

**Exactly once is for one server.** What follows holds for a request sent
again to the server that took it. Several servers do not share what they
remember, so behind a load balancer or a Kubernetes Service a request can
still be in the table twice: the end of this section says when. And a server
does not look into the table for a request it remembers: where the catalog's
database was put back, or the table, the rows of one that it answers for may
be out of it ([When the catalog's database is put
back](#when-the-catalogs-database-is-put-back)).

A sender that had no answer to a request sends it again, and a server that
had taken the first has its rows twice unless it knows the request. A
server remembers what it takes: a request for the same table with the same
bytes once decompressed, and the same `Idempotency-Key` header if it has
one, is answered 200 as taken before and is not taken again
([the answer](otlp-endpoint.md#the-answer) has what its sender sees).

For how long is `--remember-requests`, in seconds, 600 unless said. Time
is cut into stretches of that length, and what was taken in this stretch
and in the one before it is remembered: a request is known for ten minutes
at the least and twenty at the most. That is meant to be longer than a
sender goes on sending a request again. `--remember-requests 0` remembers
nothing, and a request sent again is then in its table twice, as it was
before 1.0.1.

What a server took before it was stopped or killed it knows when it starts
again. The log keeps, beside each request, the sixteen bytes it is known
by, and a server reading its log back remembers them. When a commit lets go
of the log behind it, those of its requests are written first to a file in
`seen/` beside the table's log: one file a stretch for each table, added to
and synced with each commit, read when the table is next opened and deleted
two stretches on.

What it costs:

- **Rate.** A hash of each request's bytes, by the thread that takes it.
  300 million log records of the hard corpus from 16 connections, three
  times with requests remembered and three with none, in turn about, on one
  m8gd.4xlarge: 3.14 to 3.20 million rows a second (2,458 to 2,502 MiB/s)
  remembered, and 3.21 to 3.22 million (2,514 to 2,520 MiB/s) with nothing
  remembered once the first load of all, at 2.94 million, is left out.
  About 1%, and 1% more of the processors' time.
- **The log.** Sixteen bytes a request: 2.4 MB in the 20.9 GB of that load.
- **Memory.** 29 to 57 bytes a request remembered, of two stretches. A
  server taking 1,600 requests a second, which is that load, remembers up
  to 1.9 million after twenty minutes: about 100 MiB.
- **Disk beside the log.** Sixteen bytes a request committed, for two to
  three stretches: 15 MB a stretch at that rate. Where that file cannot
  be written the server says so with each commit, and the segments of the
  log whose requests it would hold stay in the log until it can: the log
  then grows by what is committed.

No more than `--remember-requests-most` requests of one stretch are
remembered, 2,097,152 unless said, which is 200 MiB at the most for the
two. Past it the oldest are forgotten sooner than their time to make room
for the newest, since what was taken latest is what is sent again soonest,
and `siglake_requests_forgotten_early` counts them. That is a server taking
more than 3,495 requests a second for ten minutes on end: one sent many
small requests. Raise the number for it, at the memory above.

`siglake_sent_twice` counts the requests answered as taken before and
`siglake_sent_twice_rows` their rows; they are not among `siglake_requests`
and `siglake_records_in`, and they are counted against what their workspace
may send like any other. `siglake_requests_remembered` is how many requests
the server knows now.

Each server remembers what it took itself. One server, or senders that
each come back to the server they sent to, are covered whole. Of several
servers behind something that gives a sender another when its own is gone,
which is what a Kubernetes Service does, a request that the first server
had in its log and had not answered is sent to another and taken there,
and is in the table twice once the first starts again and writes its log
out: as it was before 1.0.1 for every request sent again. One memory
across servers is not there yet.

A log written by 1.0.1 is not read by 1.0.0, which takes a request with its
sixteen bytes for the torn end of a log and reads no further. Before going
back to 1.0.0 on the same `--wal-dir`, stop the server in order, which
writes its log out. 1.0.1 reads the log of 1.0.0.

## How long rows are kept

A table keeps its rows for ever unless told otherwise. `--retention-secs N`
when the table or workspace is made, or `siglake retention` afterwards, writes
it down with the table; `--retention-secs` on the compactor (or on a server
that keeps its own table) is what tables that say nothing are held to.
A reader tells what a table says, at `GET /api/v1/tables/<name>`.
Retention drops whole files once the newest row of each is older, at the
program's next look over the store (`--upkeep-interval-secs`, ten minutes),
so a changed retention can take that long to be followed.

Rows are not deleted any other way yet.

## Rows that come late

Nearly all the rows of a batch are of one day or two. The rows of other
days, days that hold under a twentieth of the batch, are its late rows, and
a worker writes them to a file of their own (`late-...`; `--late-files`, on),
listed and merged apart from the rest: the files of rows that came on time
each keep to a short span of time. Files of late rows are merged with one
another, and what is left of them spans the days their rows came from. On
the hard corpus, whose rows are late by up to weeks, a billion rows leave
35 million late rows in six or seven files of 16 to 61 days each, and a
question about one day opens three or four of them beside two files of rows
that came on time.

A table with enough late rows a day has them **folded into their days**. A
file of late rows of several days is written again once it is not small
(half of `--merge-target-rows`: 5,000,000 rows) or has waited a day
(`--merge-old-after-secs`): each day's rows to files of that day alone,
about 262,144 rows a file, or the bytes that a twenty-first of the memory
comes to where that is less than 512 MiB and the rows are more (146 MiB at
3 GiB), with the index a worker would build of them. A day's files are then
merged with one another only, and with them what a worker writes of a batch
whose late rows are all of that day. A question about a day opens that day's
late rows and no other day's, and a table that keeps its rows for a time lets
late rows go with their days, where a file of sixty days' late rows stays until
its newest row is past.

- **Who folds**: whoever puts the table's old files together. A server that
  keeps its own table folds in the places it has for merges of old files, and
  after them: beside an ingest that fills the machine that is one at a time,
  which those merges have, so the folds of a load wait until so many rows do
  that the server catches up ("Is my server keeping up"). Then the merges and
  the folds each have a place, or take turns where there is one place, or
  memory for one of them only. A compactor folds for the servers started with
  `--compactor` (`--fold-late`, on). It writes the files with what the table
  says its indexes hold (`siglake.index.list`) and in the row order a server
  uses by default; a table that does not say is left as it is.
- **Enough late rows a day**: 2,500,000 (`--merge-fold-day-rows`, the
  compactor's `--fold-day-rows`), counted as the table's rows in files of
  late rows over the days from the oldest of those rows to the newest. In a
  table with fewer nothing is folded and the files of late rows are merged
  with one another as above, because a day's few late rows make a small
  file and a question about every day opens one more file for each day: the
  measurement below. 0 folds whatever the table holds.
- **What it costs**: the late rows are read, put in order, indexed and written
  once more, and wait meanwhile on the scratch disk (`--scratch-dir`),
  compressed, with every value written out: what a request says once for all of
  its rows is there once for each. The folds of a process have so much put by
  there at one time and no more (`--merge-fold-room-mib`): a quarter of the
  scratch disk, or half of the memory the process may use where that is less,
  32 GiB at the most and 8 at the least, or half of a disk under 16 GiB; and
  where the scratch place is held in memory or there is none, an eighth of that
  memory, 8 GiB at the most, and no more than half of such a place. A fold is
  given its part of that before it reads a row, a third of what its rows come to
  written out so, but 256 MiB at the least or all they come to, or the whole
  room where that is less, and one whose part is not free waits for another to
  end. So as many folds are made at once as have their parts in the room
  together, and where no two have, one at a time, though a server has up to four
  merges of old files and folds under way at once (`--merge-old-jobs`).
  In 1.0.2 and 1.0.3 the room was 8 GiB on any disk of 16 or more, which is
  one at a time for ordinary rows. After a load of ten thousand million rows of
  the hard corpus by those, 3.5% of them late, on machines of 16 processors and 64 GiB, 30 folds of some 11.5 million
  rows each asked for 3.9 to 5.1 GiB (computed from the footers of the files
  they wrote), and no two that followed one another had room in the 8 together:
  one ended every 75 to 97 s with about one processor at work, and the table
  was at rest 2,655 s after its last commit (1.0.2), and 2,666 and 2,670 s (the
  candidate of 1.0.3). 1.0.1, which had no such room, made about four at a time
  and was at rest after 855 and 864 s. With `--merge-fold-room-mib 32768` and
  nothing else changed the candidate made about four at a time again and was at
  rest after 920 s (one load; the least that would do was not looked for), and
  the disk, which held the log too, had 20.0 GiB more on it than at rest at the
  most, for 5.4 to 6.4 with one fold at a time (looked at every 30 s). That is
  why the default follows the disk now, and what it costs there: a disk of 128
  GiB or more, of a server with 64 GiB of memory, may have 32 GiB put by at one
  time where it had 8. What a container's volume is limited to (the `sizeLimit`
  of an `emptyDir`) is not seen here, only the disk it is on. So a limit has to
  hold what folds may have and, beside it, what merges put by. Folds may have
  half of the memory, or 8 GiB where that is more, and never more than 32; or
  the room said by hand, which holds the folds alone. Merges are held to no part
  of the volume. One puts by no more than the indexes of the files it puts
  together come to, and half of those is counted in the memory it needs. So
  merges of old files, which beyond the first begin only while they need no more
  than a quarter of a server's memory together, or half of a compactor's
  (`--memory-share`), put by no more than half of a server's memory or all of a
  compactor's, or what one of them does alone where that is more. (That is by
  the source and not by a run.) Those of fresh files come beside them, as many
  at once as `--merge-jobs` says, or a compactor's `--jobs`. Where a limit does
  not hold it all, raise it, or say a smaller room for the folds, or have fewer
  merges at once: `--merge-old-jobs`, or a compactor's `--old-jobs` and
  `--memory-share`. The compactor of the manifests has 8 GiB of memory and a
  volume limited to 20 Gi: folds may have 8 of it, and its merges of old files
  put by up to 8. With 32 GiB of memory folds may have 16, and those merges put
  by up to 32: raise the limit by 8 for the folds and by 24 for the merges, or
  say what both had, a room of 8192 and a `--memory-share` of 0.125. What
  becomes of a pod that goes over a limit is the cluster's: by the documentation
  of Kubernetes one that uses more of its node's ephemeral storage than it is
  allowed is evicted, where the node measures that. Where the disk is the log's
  too the log keeps its room before any fold ("A scratch disk for merges" in
  [What it needs](#what-it-needs)): with more folds at once less of it is left
  for the merges beside them, which then hold in memory what they would have put
  by. On any disk the folds and merges at work are counted with what they were
  given, and a fold is given three quarters at the most of what is
  free beside that: alone among the folds it does with that, and beside another
  it waits until its whole part is there, so on a disk that is nearly full folds
  are made one at a time whatever the room. On a volume that writes slowly more
  folds at once are not made sooner than one after another; say 8192 there. What the
  larger room costs in memory those loads do not say: the process held 7,765
  MiB at the most while four ran and 3,707 to 5,398 with one at a time, but
  they lay up to 1.9 GiB apart at their last commit, before any fold, and two
  loads of 1.0.1, with four at a time, held 4,429 and 8,522. No rows came in
  while the folds ran, and nothing was asked of the table but one question
  every 30 s. By the source and not by a run: a fold is counted as 2 GiB of the
  quarter of its memory that a server's merges of old files may need together,
  so whatever the room a server needs 16 GiB for two at once and 32 for four,
  and a machine sold as 16 has a little less and makes one; and a fold that
  waits for its part keeps its place and its 2 GiB, so where such folds have
  all the places, or all of that quarter, merges of old files wait behind them.
  A fold that has put by as much as its part, or three quarters of what was
  free there where that is less, writes the files of the day it has the most
  of, and goes on. So a small room makes more files of a day, which its merges
  put together as they do any: five million late rows of thirty days were 57
  files with 384 MiB, which is what a server in 3 GiB has with `/tmp` in
  memory, and 30 with room for all of them, and 30 either way once the first
  merges were done, three seconds later. Where the disk is too full for a fold
  it waits, says so once, and is made when there is room. Two servers are not
  to share a small scratch disk: each counts on up to a quarter of it, on 8 GiB
  of one of 16 to 32, or on half of a smaller one, and both wait as long before
  they try again. The scratch directory of a server that folds belongs on a
  disk: what is put by in a `/tmp` that is held in memory counts against the
  container's limit.
- **What is not folded**: late rows that come to more than 64 GiB with every
  value written out, or eight times the room where one was told that is more
  (`--merge-fold-room-mib`), and also to
  more than 64 times what they are stored. Ordinary rows are 10 to 40 times;
  these are rows under a resource or a scope that says a megabyte. They stay
  in the files they are in, and so do ordinary late rows that a merge put
  into the same files. The server says it in one line, once each time it
  starts, and counts it (`siglake_folds_left`, `siglake_fold_rows_left`: worth
  watching where rows come late). A question about any day of theirs opens
  those files, as it did before; they are read, and merged with one another.
  To have them folded, start the server, or a compactor in its place, with
  the scratch place on a disk that has the room and a larger
  `--merge-fold-room-mib`. It is the one work of merges that writes rows out in
  full: a merge has parts of indexes on the scratch disk and no rows.
- A fold gives files to 128 days at the most; the rows of other days it
  meets go together into a file that is not written again
  (`late-thin-...`). Files of late rows that are already in gathered
  manifests (below) are not folded, and `siglake merge` folds nothing: run
  on a table whose late rows a server folds, it puts the days' files of
  late rows together as files of several days, which the server then
  folds again. It is not for such a table.
- `siglake_folds`, `siglake_fold_rows` and `siglake_fold_files` count them. A
  fold that has one of the places of the merges of old files is counted in
  `siglake_old_merges_in_flight`, at work or waiting for its part of the room,
  and one that waits for such a place is among `siglake_old_rows_waiting`.
  The folds that wait for their part are `siglake_folds_waiting_for_room` and
  their rows `siglake_fold_rows_waiting_for_room`, and the log says it once a
  fold has waited for a minute, once for all that wait: above nothing for long,
  give them more room where the disk has it, or a disk with more free. A
  fold is made whole or not at all: one of some two thousand writes failed once
  and was then made over a store that refused one write in 2,500, and was not
  made in four minutes over one that refused one in a hundred. Its rows stay
  where they were until then. A fold that fails takes the files it had stored
  out of the store before it is tried again; what a server or a compactor had
  stored of one when it was killed is named by nothing, and is deleted by
  upkeep a day later (`--upkeep-orphan-secs`).

Measured on the hard corpus's billion rows, which have 390,000 late rows a
day: too few, so they were folded all the same (`--merge-fold-day-rows 0`)
beside loads with nothing folded, two loads each way in turn on one machine
(`scripts/fold_check.sh`), and the corpus's 57 questions were asked of the
first two tables in three turns, a new reader for each under the warm rule.
The second figure of a question's time is of another such pair of tables on
a second machine, whose folded table was folded while it was loaded:

| | folded | not folded |
|---|---|---|
| load, acknowledged | 2.96M and 2.95M rows/s (2,322 and 2,312 MiB/s) | 2.96M and 2.94M rows/s (2,320 and 2,310 MiB/s) |
| processor time, to the table at rest | 5,688 and 5,707 s | 5,449 and 5,454 s |
| at rest after the merges of a quiet table | 160 s | 50 s |
| files | 147 and 145: 25 of rows on time, 122 and 120 of one day's late rows each | 32 and 36: 25 and 27 of rows on time, 6 and 7 of late rows of several days, 1 and 2 of one day's |
| a question about one day opens | 3 files, 4 or 5 at the most | 5 or 6 files, 7 at the most |
| the 20 questions bounded in time, warm | 153.0 ms; 148.7 | 164.9 ms; 172.5 |
| the other 37, warm | 85.4 ms; 78.3 | 60.3 ms; 64.0 |
| all 57, warm | 104.8 ms; 98.0 | 85.8 ms; 90.6 |
| all 57, cold | 247.4 ms; 248.0 | 225.9 ms; 229.5 |

The four folds of a load wrote 34.7 million rows again into 265 and 260
files, which the merges of each day then left as above. Every table was
counted at a billion rows by DuckDB and by pyiceberg, the end of every file
it names was read back (`scripts/files_check.py`), all 57 answers were the
corpus's own on both tables in every turn. Of the first folded table, the
indexes of 33 files that folds wrote, of 10 that merges then made of late
rows and of one merged file of rows on time were checked against their rows
by code that shares none with siglake (`scripts/verify_index.py`).

So at this many late rows a day folding costs the load nothing, 4.5% more
processor time, and the questions that are not bounded in time 42% more,
warm, and 22% on the second machine: a word asked of the whole table is
looked up in 147 files where it was in 32. The questions bounded in time
were answered 7% and 14% sooner together, the best in 63% of its time.
That is why a table has to have more late rows a day before they are
folded, and on its defaults a server folds nothing of this corpus: a load
so run made no fold and left 35 files, 7 of them of late rows of several
days (2.93M rows/s, 2,296 MiB/s). The measurement where a table has enough
is that of the ten billion rows, which have 3.9 million a day: "Late rows
folded and not" in [benchmarks.md](benchmarks.md).

Put ahead of the merges of old files, the folds held the one place for old
work for the whole of such a load (4 of the 19 merges of old files were
done at its end, where 12 are), at the same rate of ingest: so they come
after.

## A table's metadata as it ages

Every commit writes the list of the table's manifests again, and whoever
comes to the table reads it. A merge takes the manifests of the commits it
puts together out of that list. What merges leave at the end, the large
files no merge takes again, each kept a manifest of its own for as long as
the table kept its rows, and the list grew with the table.

The table's keeper, a compactor or a server that keeps its own table, lists
the commits no merge will take again in *gathered* manifests of a thousand
files each, as Iceberg's own writers put manifests together at a commit. It
does so when it looks over the table (`--upkeep-interval-secs`), once a
hundred such commits have come, and the gathered manifest with the newest
rows is written again with them until it is full. A file's entry is copied
as it is, with the snapshot and the sequence numbers it had: nothing of the
data changes and any Iceberg reader finds the same files.

What it comes to, for one writer committing every five seconds to a table
of so many files of fifty million rows (`scripts/commit_age.sh`; in
brackets the same table with a manifest a file, as it was before):

| files | manifests | list of manifests | a commit | a server opens the table | a reader's first read |
|---|---|---|---|---|---|
| 2,500 | 11 (2,508) | 3 KiB (349 KiB) | 126 ms (137) | 0.19 s (0.54) | 25 ms (29) |
| 25,000 | 33 (25,007) | 6 KiB (3.4 MiB) | 188 ms (209) | 0.17 s (3.08) | 28 ms (53) |
| 190,000 | 198 (190,005) | 30 KiB (26.1 MiB) | 114 ms (734) | 0.19 s (27.29) | 44 ms (224) |

A table that grows to that has its commits gathered a hundred at a time. One
that comes to this version with 190,000 manifests has them gathered over a
few looks: all at once it took six minutes, with the store telling the
keeper to slow down on the way.

- siglake's own list of a version's files (`metadata/v{N}.files.json.zst`),
  which its readers take in place of the manifests, names a gathered
  manifest with the count of its files and rows. The files are in an object
  beside the manifest (`...-g0.files.json.zst`), written once with it and
  read once by each reader, so the list a commit writes stays as small as
  the list of manifests (1.9 KiB at 190,000 files, where it was 4.5 MiB).
  Since 1.0.3 both end with a sum of what they say, and one that fails it is
  read as one that is not there. Upkeep and whoever writes to the table, who
  delete files by it or write the next list from it, take only a list with a
  sum at its word. Of one without they read the manifests too, and where the
  two differ look in the store which is right.
  `scripts/table_files.py <table>` prints the whole list.
- Retention takes a file out of a gathered manifest once its newest row is
  past, and writes that manifest again without it.
- A manifest that does not list the files the table's own list says it does
  is left as it is, whether commits are gathered or retention takes a file
  out, and the log names it: see "A damaged manifest" under
  [What to watch](#what-to-watch).
- What is gathered is not merged again. A keeper that puts no old files
  together (a server started with `--merge-old-target-rows 0`) gathers
  every commit whose files are not small, and a compactor started on the
  table later leaves those files as they are.
- `siglake_gather_commits`, `siglake_gather_manifests` and
  `siglake_gather_files` count the gatherings, and the manifests and files
  they listed again.

Checked on the store under a load (`scripts/gather_check.sh`), with a commit
a second and small files so that a few minutes leave hundreds of settled
commits: the check's settings, and not a rate to compare. A reader followed
the table and was asked for its count of rows every second. When the load
was in, and again after a retention that part of the rows were past, the
table was read by siglake's own list, by DuckDB and by pyiceberg.

| the table's keeper | rows sent | at | gathered while loading | files afterwards, of them in gathered manifests | retention let go of | rows left |
|---|---|---|---|---|---|---|
| the server itself | 1,200,000,000 | 2.64M rows/s (2,067 MiB/s) | 4,150 files of 404 commits, in 4 passes | 4,781, 4,150 in 8 | 682,607,901 rows in 2,709 files, 2,691 of them out of gathered manifests | 517,392,099 in 2,072 files, 1,459 in 3 |
| a compactor beside the server | 600,000,000 | 2.49M rows/s (1,952 MiB/s) | 115 files of 107 commits, in 1 pass | 341, 115 in 1 | 227,033,410 rows in 90 files, 73 of them out of gathered manifests | 372,966,590 in 251 files, 42 in 1 |

In both, every one of the reader's answers came and its count never fell
(1,186 and 322 asked); the three readers counted every row acknowledged, and
after the retention the same rows left, in the same files; and with the
versions before retired by hand the store held the files the table names
and no other.

## Settings that matter

For `siglake ingest`:

| setting | default | what it does, and what it costs |
|---|---|---|
| `--wal-dir` | `siglake-data/wal` | Where requests are synced before they are acknowledged. `--no-wal` keeps no log: an acknowledged request is then lost if the server stops before its file is committed. And where the server alone is cut off from the catalog just as it commits, while others commit to the table, that commit's rows may be lost: after more than half an hour, or where the store refuses for a minute to give out an older version while it gives out the newest. The server says so and counts them ("One program cut off while the others commit" under [When the catalog is away](#when-the-catalog-is-away)). |
| `--wal-stop-at-another-record` | on | A server ends (status 1) where a table is found to bear another record of the server's log than its own as rows are to be committed: that of a server that was killed and whose commit was made late, or of another server under the same log's name. It puts none of those rows in: they are in its log. `--wal-stop-at-another-record=false` has it say so and go on, and rows may then be in the table twice ("A server that stops at another record of its log" under [What to watch](#what-to-watch)). |
| `--wal-sync` | `data` | `data` acknowledges after the sync; `none` once the request is handed to the log's writer, before it is written, which is faster on a slow disk and can lose the last requests acknowledged, at a kill as well as at a loss of power. |
| `--wal-stop-at-damage` | off | A start that finds a file of its log damaged ends there and says where, with nothing of that file replayed and the file left as it was found, and a table whose log is found so later is not opened. What a loss of power leaves at a file's end is no damage and does not stop it where the file system can be asked which bytes of a file it wrote (ext4, XFS); where it cannot, a start may read as damage what nobody was acknowledged for, and stops at that too. So it does at a request cut short that holds a whole request, which whoever sends requests can bring about with a kill in the middle of its write. Off, the start goes on: it keeps the file as it found it under `damaged` in `--wal-dir`, replays every request it can read, and says and counts what it left out ("A log that is damaged"). |
| `--make-over-old-files` | off | For one start of a server whose own table (`--sink`) its catalog no longer has, where a new one is meant in the old one's place: the table is made anew, and upkeep deletes the old one's files with their rows. First end every server and compactor that has had the old one: one that runs on takes nothing of the new one. Without it no table is made over the files of another. A server that has only tables that requests name does not start with it: `siglake create-table` takes it for each. Left in place it makes the table anew whenever its catalog does not have it. To have the old table back is `siglake catalog point` ([When the catalog's database is put back](#when-the-catalogs-database-is-put-back)). |
| `--go-on-from-older-version` | off | For one start of the server of a table whose catalog names an earlier version than was made, where the earlier one is meant: what was committed after it is left out of the table, and upkeep deletes its files. First stop every program that writes the table. The setting is for every table that the server opens. Without it such a table is not opened, and the line says how to have the later version back (the same section). |
| `--index` | the default list | What is built beside each file. The default is what questions are answered from, with the resource's and scope's attribute values for logs and spans (5.8% of the load rate and 7.3 bytes a row at ten billion rows) and every attribute's for metrics. `none` writes Parquet alone, faster, with every question a scan. A table keeps the indexes it was made with. Its words are of letters and digits of any script whatever list is given (`any-script` in the list the table keeps, `siglake.index.list`); a table made by `0.1.0-test.6` or earlier keeps words of ASCII letters and digits, a server of several tables writes it as it was made, and a server given it by `--sink` does not start. |
| `--dictionary-page-mib` | 8 | The most that the different values of a column may come to in one row group of a file before the rest are written each in full. Of the attributes that a resource or a scope says, where the rows say each four times or more on average, a row group ends there instead, and the next begins with none ("A request that is more than one file"). It is for the files that rows are taken into and for the folds of late rows the server makes; a merge, and `siglake merge`, end a row group they put together at 8. |
| `--max-row-mb` | 128 | The largest row (a log record, a span or a data point), in MiB of all its columns together with what its resource, its scope and its metric say. A request with a larger one is refused whole, with 413. One row is not cut in two, and a text takes a worker up to seventeen times its length while it is written: a server with more memory a worker than 3 GiB can be given more, up to 2,032. What is in the log was taken, and is replayed whatever this says. |
| `--order` | `service-severity-body` | The order of rows in a file. The default puts rows whose text begins alike together: an index a third smaller and questions that read less, for about 8% of the ingest rate. |
| `--max-file-terms` | 4,194,304 | The most different terms the text of one row group of a file may hold, in the index of words by row group (`seg2` or `seg3` in `--index`; the default list holds `seg3`); a file is one row group unless `--row-group-rows` is under the rows of a batch, or long values of its resources or scopes end one sooner (`--dictionary-page-mib`). A file is ended where its rows hold as many, and the rows of the batch after them are written as files of their own, in the same commit. Rows whose words are mostly their own (ids, addresses, hashes, encoded bytes) otherwise fill a worker's table of terms by the row: a load of rows with 32 or 64 such words each killed a server within seconds, and one of 16 killed a server of nine workers in 32 GiB 26 s in, which with the bound held 18.86 GiB. A term longer than sixteen bytes counts as four: counted as one, rows of 64 words of 32 hexadecimal digits held 28.61 GiB of such a server's 32, and counted as four 15.53 GiB, in 2.5 times the files, whose first merge took 2.9 times as long (3,331 s against 1,147 s for ten million rows), since a merge's time for a term grows with the files it merges. The default has a cost for rows with eight or more words of their own each (two, where the words are longer than sixteen bytes), which fill it in a batch: nothing with 4 such words a row, 1.9 times the files with 8, and 3 times with 16, whose merges ended 49 to 121 s later. The bound keeps a server alive and its senders waiting; it does not make merges keep up: after 25 minutes of rows of 64 such words at 392,501 a second, 3 of 55 merges had ended and the table was of 11,995 files, and an hour later 14 had. A file of Hippodrome's logs or of the hard corpus's holds a tenth of it or less with every term counted as one, so under four tenths of it however many of its terms are longer than sixteen bytes, and is not cut. `0` is no bound; any other value under 1,048,576 is refused, since a bound near what ordinary files hold ends their files early and shrinks every worker's batches: a file of those logs as full as the fullest would reach 1,048,576 were five in nine of its terms longer than sixteen bytes. It does not bound `--index inverted` or `all`, the filter of a file's terms (`term-bloom` in `--index`, which the default list does not hold) where the file has several row groups, the values of attributes and of fields, the files that a fold makes of late rows, or what a merge holds. See "Rows whose words are mostly their own". |
| `--merge` | on | Files of commits are put together behind ingest (7% of the committed rate of a billion-row load): a table of the small files ingest commits is slow to ask. |
| `--compactor` | off | Say it when a compactor is beside the server. |
| `--merge-old-target-rows` | 40,000,000 | Files of days past are put together once more into files of about this many rows (4% longer and 7% more processor time on a load of ninety days, which was left in 29 files where there were 110). The compactor's work when there is one. |
| `--merge-max-file-gib` | 128 | The most stored bytes the sources of one merged file come to, their indexes not counted: a merge stops short of it, and a file of half as much or more is left as it is, whatever its rows; so is a commit whose files come to more than it together, and so are small old files between two files of half as much or more, as they are between two files of half the rows. Very wide rows are left in more, smaller files for it: old files of rows over about 3.4 kB stored are put together into fewer than `--merge-old-target-rows` rows, and fresh merges of rows over about 13.7 kB into fewer than `--merge-target-rows`. Rows of a few hundred bytes never meet it. `siglake_merges_bound_by_bytes` counts the merges it shaped. 0 for no bound; anything more is a bound, and nothing is merged under one of a few bytes. A table one of whose merges was refused for what one word's positions would come to is held to fewer than this from then on, 1 GiB at the least; a setting of 1 GiB or less is never lowered so: see below this table. |
| `--merge-old-jobs` | 4 | The most merges of old files and folds of late rows at once, of all the tables of a server. Beside an ingest that leaves no processor idle a table has one, and one more for every two that are idle; as many as this while the server catches up (the next setting). All the tables' together are no more than half of the processors, or than one and one more for every two that are idle where that is more, and one on fewer than four processors. So it is where `--merge-jobs` is 1 and the memory under 5.3 GiB, and there the merges of fresh files have the same one. Each takes about a processor, and beyond the first they begin only while they need no more than a quarter of the memory together. |
| `--merge-old-behind-rows` | 500,000,000 | The rows that wait for those merges and folds, in all the server's tables, from which on it catches up before it takes more: they have as many places as `--merge-old-jobs`, no more than half of the processors, whether any is idle or not, until a tenth as many wait; on fewer than four processors, or where `--merge-jobs` is 1 and the memory under 5.3 GiB, that is one place still. Those of merges that failed and are not yet due again are not counted: more places do not help them. The ingest is slower while that lasts: ten billion rows of ninety days, sent as fast as they were taken on 16 processors, were acknowledged at 2.71 million a second where 1.0.3 took 2.83 million (the mean of two loads), 4% fewer, with 36% of the time spent catching up. For it no more than 540, 548 and 554 million rows waited at any time in three such loads, where 1.4 and 2.1 billion waited at the last row of two of 1.0.3 and the number still rose. A server that comes to no such number, as one that loads a billion rows, pays nothing. And the rows of one table from which on it is behind, those of failed merges among them, which `siglake_tables_behind` counts and the log says once it has lasted for five minutes. 0: they have what the ingest leaves idle, however many rows wait, as in 1.0.3 and before, and the log says it at 500,000,000. See [Is my server keeping up](#is-my-server-keeping-up). |
| `--merge-old-refuse-rows` | 0 | The rows of one table that wait so from which on its requests are answered 429, each once it has waited for `--max-wait-secs` (four seconds where that is 0), if those rows have not come down for as long as the next setting says; until a merge brings them down, or fewer wait. 0: never. For a server that may be sent more than it can merge for hours: it then takes rows no faster than it merges them. Four times the setting before it, 2,000,000,000, is a number that a server which catches up does not reach on a machine that can do the work, unless as many rows fall due at one moment, and those come down with every merge. Keep it above that setting, and well above the rows that come in the seconds of the next one: over several starts of a server nothing bounds what waits where more come in them, beyond what is merged, than this says. Its cost is requests to send again, for as long as it takes, and what senders drop that do not keep them for as long. See [Is my server keeping up](#is-my-server-keeping-up). |
| `--merge-old-refuse-after-secs` | 600 | For how many seconds those rows have not come down before a table's requests are answered so. They have come down where fewer are yet to be merged, those at work among them, than at any time since `--merge-old-refuse-rows` of them wait. Longer than one merge of old files or one fold takes on the machine, which bring nothing down before they end. What comes in that time may wait beyond the rows of the setting before it, and a refusal lasts until all of it beyond what was merged meanwhile has been merged, or fewer rows wait than that setting: fewer seconds are more refusals and shorter ones. 0: at once, for as many that fall due at one moment too. |
| `--merge-fold-late`, `--merge-fold-day-rows` | on, 2,500,000 | Late rows are folded into their days in a table that has this many of them a day: see "Rows that come late". They are read and written once more (4.5% more processor time on a load with 3.5% of its rows late), and below that many a day the questions not bounded in time are slower for it. |
| `--merge-jobs` | 3; 2 where the process may use less than 8 GiB of memory and 1 under 5.3 (5,462 MiB) | The merges of a server's own fresh files that run at once, of all its tables together. Each takes a processor and holds some 160 MiB, and up to 4 MiB of each part of each of its sources' indexes: some 900 MiB for 55 files of rows of random letters, far less for ordinary rows. Where it is 1 and the memory under 5.3 GiB, merges of old files and folds of late rows take the same one place in their turn, so fresh files wait while a long fold runs. One at a time kept up with one worker at full pace: 5 to 21 of some 47 files were not merged at its last commit in three loads, 8 of 51 in one with three merges, and 3 or 4 files were left within 34 s either way. |
| `--merge-fold-room-mib` | a quarter of the scratch disk, or half of the memory the process may use where that is less, 32768 at the most and 8192 at the least, or half of a disk under 16 GiB; an eighth of that memory, 8192 at the most, where the scratch place is in memory, or half of that place where that is less | What the folds of the process may have put by at one time. A fold waits for its part of it, a third of its rows with every value written out, but 256 MiB at the least or all they come to, or the whole room where that is less, so only as many are made at once as have their parts in it together: after ten thousand million rows of the hard corpus 30 folds of some 11.5 million rows each were made one at a time with 8192, one ending every 75 to 97 s, and about four at a time with 32768. More is more of the disk in use while folds run, 20 GiB for 6 there. Less also makes more files of a day, which are merged after; late rows that come to more than eight times what is given here (64 GiB at the least, and where nothing is) with every value written out, and to more than 64 times what they are stored, are not folded: see "Rows that come late". |
| `--merge-keep-mb` | 4096 where the process may use 32 GiB or more; less below that | The most MiB of committed files kept in memory until their commit is merged, so that a merge reads nothing back from the store; the files a merge under way has taken are counted among them until it ends. Files that wait for their commit are kept up to as much again, counted apart, so the two are twice this at the most. Past either a file is not kept (of the committed, the oldest go), and its merge reads it from the store. A server that merges nothing keeps none. Below 32 GiB the default is a sixteenth of what the process may use, or a quarter of what it has beyond 16 GiB where that is more (512 at 8 GiB, 1,024 at 16, 2,048 at 24, for a container's limit; a machine without one goes by the memory its kernel says, which is a little under what it is sold as): what that is for and what it costs is under "An ingest server in a small container". |
| `--batch-mb` | 512, or a seventh of the memory the process may use for each worker where that is less, three workers counted at the least: 438 at 3 GiB a worker for three and more; for one or two 146 at 3 GiB, 292 at 6 and 438 at 9 | The MiB of requests, as OTLP, a worker's batch ends at, where its rows are not `--batch-rows` before that: at 438 rows of under 876 bytes are, at 146 rows of under 292. A batch of longer rows is held over four times while it is written. One worker in 3 GiB wrote rows of 940 bytes a tenth slower at 146 than at 438 (of words 93,582 a second for 102,943, of random letters 130,162 for 143,972), in two to two and a half times the files, and held 1.4 GiB for 2.2 and 1.9. |
| `--ingest-memory-mb` | three quarters of the memory the process may use, less 16 for each worker; half of it at the least | The MiB that a server's requests, batches, files on their way and merges may hold together before its batches end sooner and wait for one another to be written, and its merges for them, ten seconds at the most: a target, not a bound; see "An ingest server in a small container". While less is held it changes nothing. 0: each part has its own bound and there is none for all. |
| `--max-uploads-mb` | 4096, or an eighth of the memory the process may use where that is less | The most MiB of files on their way to the store at one time, of all the tables of a server together, beside how many are being sent, which is 32 for each table (one that waits to be tried again is not among them). A worker whose file finds no room waits. A file larger than this goes by itself. A file that its store refuses is tried until it is taken, and keeps its room: `--refused-uploads-mb` is what a table refused so may have of it. |
| `--refused-uploads-mb` | a quarter of `--max-uploads-mb` | Once the store has taken none of a table's files for five seconds, refusing them, or for thirty without an answer (ten, where as many of its files as may be sent at once are), requests for that table are answered 429 while more MiB of files than this are on their way, those of every table together. 0: they are taken for as long as there is room for any request, and the server's other tables come to wait with that one. See "When the store fails". |
| `--max-uncommitted-mb` | half of what the log's disk has for it at the start: what is free there and what the log holds | How much of the log may be behind rows written to the store and not yet committed to their tables. While commits cannot be made (the catalog away, the store refusing) a server goes on taking rows into its log; past this much its requests wait until commits are made again, so that the log's disk is not filled. The default is worked out when the server starts, and its line at the start says it; it does not follow what other data does on the disk afterwards. 1.0.2's was half of the disk's size, whatever else was on it ("A scratch disk for merges" in [What it needs](#what-it-needs)). Without a log, 65536. |
| `--max-wait-secs` | 4 | How long a request may wait for room in a server whose memory for requests is all taken, before it is refused with 429 and `Retry-After: 1`, none of it taken. In a billion rows sent without pause the longest wait was 0.47 s (Hippodrome) and 0.63 s (the hard corpus), and none was refused; a server that is full, its workers held by what waits for a commit, answers within the four seconds where it left requests waiting for as long as that lasted. A request that has to be measured first ([the limits of a request](otlp-endpoint.md#the-body)) waits for that as long at the most, and after it for room as long again. 0 waits however long it takes. A request for a table that takes none for now because too many of its rows wait to be merged (`--merge-old-refuse-rows`) waits for that as long as this says too, or four seconds where this is 0, and is then refused with 429 and `Retry-After: 5`. |
| `--max-batch-age-secs`, `--commit-interval-secs` | 5, 5 | How soon rows can be asked. A server holds rows for as many seconds as the first before it writes their file, unless the file is full sooner, and commits what it has written every so many seconds as the second. A record sent by itself can be asked ten seconds after its acknowledgement: four sent in turn took 9.9 to 10.1 s, with a reader that looks for a new version every second (`scripts/readme_check.py`). Less of either is sooner, and where rows come few at a time it is more files and more commits for the same rows. |
| `--max-tables` | 16 | Named tables open at once. One more is refused with 503 until a table has been idle for `--table-evict-secs` (10). What each costs is under "Many small tables on one server". |
| `--max-body-mb`, `--max-decompressed-mb`, `--max-grpc-message-mb` | 10, 256, 20 | The largest request. |
| `--max-request-rows` | 1,048,576 | The most rows in one request, and the rows at which a shard's segment goes to the workers whatever its bytes: a row takes memory whatever it says, see [the limits of a request](otlp-endpoint.md#the-body). |
| `--remember-requests`, `--remember-requests-most` | 600, 2,097,152 | For how many seconds at the least a request is remembered, so that the same request sent again is not taken twice, and the most requests remembered of one such stretch. About 1% of the ingest rate, sixteen bytes a request in the log and 29 to 57 bytes of memory for each remembered: see "Requests sent again". 0 remembers nothing. |
| `--upkeep-keep-secs` | 1920 | How long a version of the table that has been replaced is kept for the questions still reading it. |

One bound on a merged file is no setting. The index of one file holds 4 GiB
of one word's positions at the most, counted before compression: one number
for each time the word stands in a row, of one byte among the row's first 64
words, two among its first 8,192, three among its first 1,048,576 and four or
five after those. Rows of logs and spans are far from it: in a file of 59
million rows it is 72 bytes a row for one word, which would have to stand
some 36 times in every row. Rows that each hold a long text are not. Whole
conversations sent as one record each, a hundred thousand bytes of JSON at
the median, came to it at about 860,000 rows, 4.7 GB stored: the word was the
`n` of the line breaks that JSON escapes, with five thousand bytes of
positions a row.

A merge whose file would hold more of one word is refused before its work
("the positions of one term take more than four gigabytes", with the word and
what its positions would come to). The index of each of its files lists the
words whose positions it stores on their own, with their length, and holds
fewer than 512 bytes of any other word in a row group: what those say
together is known before a row is read or anything is sent. The refusal is no
failure, and nothing waits for it. The server, or the compactor, holds that
table's merges to fewer stored bytes from then on, as `--merge-max-file-gib`
holds them: to the refused merge's bytes, by the part of the word's positions
that an index holds, less an eighth, and to 1 GiB at the least. The plan that
follows puts the same files together in parts, and a file of half the bound
or more is left as it is, as under any bound: such a table is merged into
files of a few GB where its settings say 128 GiB or 40 million rows. The
program says so in its log each time it lowers the bound, with the word and
the bound. Merges begun together may be refused one after another. One whose
refusal comes when the bound is already under its files' bytes is no failure
either: it is counted with the refusals, its line says that it was planned
before the table was held so, and its files are planned again within the
bound as the others' are.
`siglake_merges_refused_for_positions` counts the refusals,
`siglake_merge_tables_bound_for_positions` is how many of the tables here are
held so, and `siglake_merge_bound_for_positions_bytes` to how many bytes,
theirs added up: on a server of several such tables that is no one table's
bound. A table's own is in the log's line for it, and in a compactor's report
as `max_file_bytes_for_positions`.

No refusal lowers the bound under 1 GiB, because what a bound leaves as it is
it leaves for good, as said below, and it leaves it by the commit. A file
alone in its commit is left from half the bound up: at 1 GiB from 512 MiB
stored, which is no small file. A commit of several files is left whole,
each file whatever its size, where one of them is of half the bound or more
or where they pass the bound together; a batch of ingest is one commit, and
so is what one merge puts in the table, which is a large file and a small one
where its rows were of two days. Rows that reckon less than 1 GiB carry four
times as much of one word for a stored byte as the conversations above: fewer
than 0.29 stored bytes for a byte of the word's positions, where those have
1.12 and reckon 4.2 GB.

The least has a price of its own. A table whose rows are denser than that in
one word is not merged in ever smaller parts: a merge of its files within
1 GiB that would still hold more than 4 GiB of one word has failed, as any
other merge that fails, and it fails until an operator acts. It is refused
before its work each time it is tried, so a try costs its files' footers and
their indexes' directories (an index of 4 MiB or less is read whole) and no
row. It waits by itself: half a second after it first fails, twice as long
after each time more, five minutes at the most, with a line in the log for
each try that says the word and when it is tried next.
`siglake_merge_failures` and `siglake_merges_waiting_after_failure` count it.
A server goes on trying it for as long as it runs. A compactor told to stop
when it is idle stops with that merge owed once it has failed five times
running in the same way, with a status that is not zero. And
`siglake loadgen --wait-merged` does not take such a table for a table at
rest: it ends at its `--wait-merged-secs` as a command that failed. The
line of each try says what was reckoned for its merge, as
`--merge-max-file-gib` takes it and in bytes. To have the table merged all
the same, give `--merge-max-file-gib` that figure or less by hand, knowing
what it leaves. A bound given by hand at 1 GiB or under stands as it is
given: no refusal raises or lowers it, and a merge refused within it has
failed in the same way, with the figure for it in its line.

The bound itself is not kept. It is that table's in one process, for as long
as the process has the table open: a server or a compactor started again
plans by its settings, so does a server that closed the table for want of
requests (`--table-idle-secs`) or to make room for another (`--max-tables`)
and opens it again, and each process that merges the table has a bound of its
own. What the bound left is kept. A commit that a bound leaves as it is, one
with a file of half the bound or more or one whose files pass the bound
together, is settled, and settled commits are listed in gathered manifests
once there are a hundred of them; no merge takes a file of a gathered
manifest again. So what was left under the bound and has been gathered stays
as it is whatever comes after: a start, a larger bound given by hand, a later
release. For a table of long texts those are files of 2 GB and more, which is
what its merges were to make, and whatever shares a commit with one. What was
left for the bound alone and is not gathered yet, up to 99 commits, is
planned by the settings again, and a merge that takes such files is refused
as before, which reads their footers and their indexes' directories and no
row: the bound is found again there, in as many refusals as such merges were
begun together. Where ten or more of those commits stand in one level
(`--merge-factor`), that is at the first plan after the start. Where fewer
do, it is when rows come: of a table at rest, files that merges made are left
until the files beside them hold as many rows. To set the bound by hand, give
`--merge-max-file-gib` what the log said, or less: nothing else tells what a
table needs, since it goes with how much of one word a stored byte of its
rows carries. `siglake merge` holds nothing between its runs, and one that is
refused ends with the `--max-file-gib` to give it. That figure is reckoned
from the refused merge, less an eighth: where other files carry more of the
word for a stored byte, the next run is refused in its turn and ends with a
lower one.

It has a price. The bound is the table's, not the word's or the day's: after
a burst of long texts that table's later merges, of whatever rows, are held
to the same fewer bytes for as long as the process has the table open, and
what they leave as it is under the bound is left for good once it is
gathered. The planner holds a whole commit's files to the bound together: a
commit whose files pass the bound together is in no merge, however small each
of them is, and a commit is a batch of ingest as well as what one merge put
in the table. And the bound holds the positions only as far as stored bytes
and positions go together: a merge of rows that carry more of the word for
each stored byte than the refused merge's did is refused in its turn, and
lowers the bound again, to 1 GiB at the least. A refused merge is not planned
again as it was, but for one refused at 1 GiB, which is and fails.

For `siglake compact`: `--namespace` or `--all-namespaces` (or `--table`),
`--take old` beside servers started with `--compactor` (the default) or `all`
beside servers that merge nothing, `--jobs` and `--old-jobs` for merges at
once (half the processors each), `--max-file-gib` for the most stored bytes
one merged file has sources of (128, as a server's `--merge-max-file-gib`), `--memory-share` for the memory merges of
old files may need together (0.5), `--fold-late` and `--fold-day-rows` for
late rows folded into their days (on, 2,500,000 a day), `--retention-secs`,
and `--listen` for `/metrics`.

For `siglake query`:

| setting | default | what it does, and what it costs |
|---|---|---|
| `--storage-cache-mb` | 1500 | What questions read of index and data files, kept in memory between questions. |
| `--storage-cache-range-kib` | 1024 | The longest range of a data file kept among them. A column of a row group read whole is megabytes, and what a scan reads of them pushes out everything else. It costs scans of the same long column asked at once more than a fifth of their answers, since they no longer share what they read, and has a reader of 8 GiB hold more than a GiB less under scans mixed with other questions. 0: a range of any length is kept. |
| `--metadata-cache-mb` | 500 | Index directories and Parquet footers kept between questions. |
| `--lookups` | 256 | How many files' indexes a question asks at once while its plan is made: where it has more files, some wait until others are answered. It is also what `--parts-from-files` is unless that is told, so to change this changes that. |
| `--dictionary-cache-mb` | 256 | Dictionary blocks of the word index kept between questions, those of all tables together: what they take in memory, with what each is known by, which for the blocks of small files is most of it. |
| `--tables-kept` | 4096 | Of the tables found through the catalog, how many are kept: of each its version, its list of files and what was counted of it, some 81 KiB for a small table and more for one of many files. Past that number those asked about longest ago are let go of when a question ends, none that a question holds among them; the next question about one finds it in the catalog again and pays what the first about any table does ([what a reader holds](#what-a-reader-holds)), or reads it as it was where the catalog is away. The tables the reader was started with (`--table`) are neither counted nor let go of. 0: any number, as far as `--tables-kept-mib` allows; with both 0 every table that was ever asked about is kept, as up to 1.0.2. |
| `--tables-kept-mib` | one part in 32 of the reader's memory | How much those tables may hold together of themselves: 60 KiB are counted of each, and with the list of its files and the directories and tallies of its term packs some 450 bytes more for each file, so 4,096 tables of 40 files count as 310 MiB, which is what they were measured to take. What `--metadata-cache-mb` counts is not in it, and neither is what the reader keeps of the files named in the gathered manifests it has read, some 250 bytes a file (of a table of 200 files in one gathered manifest, 248 bytes a file, where 161 a file were counted of it): where tables are few and of many files they may hold up to about one and a half times the setting beyond it, some 390 MiB at 8 GiB. Past the setting those asked about longest ago are let go of as past `--tables-kept`, but for the sixteen asked about last, however large they are. 256 MiB of 8 GiB. 0: any number. |
| `--keep-no-data` | off | Keep nothing of the files' contents between questions: what the published warm figures are measured with. |
| `--follow-ms` | 1000 | How often a newer version of each table is looked for. |
| `--max-seconds` | 300 | The longest a question may run (504). Its asker is told within a tenth of a second of its being over, whatever the question is doing, and the reading of rows for it ends. The making of its plan ends between two of its steps, and a step that is long goes on to its end on one processor: `--max-planning-seconds` bounds that. How soon processors are given back is under "What a question may take" in [sql-endpoint.md](sql-endpoint.md). |
| `--max-planning-seconds` | 3 | How long a question may take to be planned, as the reader reckons it before it makes the plan: a longer one is refused at once (400), and the words say what of it is too much and how to ask it otherwise. It is no clock. The reader counts the parts of the question as they will be planned, its joins, the sets of columns it groups by and the fields of the types it makes, and holds each to a most that was put for so many seconds on an AWS m9gd processor (what a plan holds of a table's row groups is not in it, and some questions take several times that); the setting moves all of them by the same share, so 6 lets through twice of each and a question that needs twice the memory. It was 10 before 1.0.3. One of 14,400 attributes to sort by was planned for 30 s at 10 in 1.0.2, and is refused now. Raise it where your own questions are refused and you know who asks ([what each setting lets through](sql-endpoint.md#what-a-question-may-take)). 0: no such bound, and a question of a few hundred bytes can hold a processor for hours or take all the memory there is, with nothing that ends it but the reader's own end. It does not lift what keeps the reader standing, which is the same at every setting: 2,000 operators and 500 steps over one another, 1,000 levels of a type given as text, 5,000 `with`s and some 16 in one another, and 120 aggregates or windows over all rows over one another, which with more never end ([what a question may take](sql-endpoint.md#what-a-question-may-take)). |
| `--max-filter-parts` | 1,000 | How many parts there may be to go through again for each file that a question opens: the operators, columns and values of what the files are asked by, with every column written out as what it stands for, and what a column made by many casts is asked for its type. Past it the longest of those columns are worked out for every row and then asked, as the question is written, so that a chain of `with`s which clean a column one upon another is planned and answered in little time and memory. What is asked of such a column is then not told by what the files know of their values, and a value that cannot be made (a `cast` of a text that is no number) fails the question in rows that a `where` over it would have passed by ([what a question may take](sql-endpoint.md#what-a-question-may-take)). 0: any number, and at a higher `--max-planning-seconds` one question can then end the reader. |
| `--max-rows` | 100,000 | The most rows of an answer sent whole; a longer one is cut and says so. An answer sent as its rows are read (lines of JSON, an Arrow stream, CSV, a Parquet file) is not cut. |
| `--max-answer-bytes` | 512 MiB | The most bytes of the rows of an answer sent whole, as they are sent; a longer one is refused (507), and the reader holds no more of its text than this. Of a look at a table's attributes both what it found and the reply are held to it. It holds an answer twice over while it makes the reply (of a look, in what was measured, two to four times what is counted here where it found 10,000 long keys, and three to seven times where it found as many long values; where little is counted more times over and little in all, 9 MiB for 0.75 and 25 for 1.2): lower it for a reader of little memory. The rows on their way, up to 8,192 at a time, are not in it, and an answer sent as its rows are read has no most ([what a question may take](sql-endpoint.md#what-a-question-may-take)). 0: no most, and one question's answer can take all the memory there is. |
| `--max-question-bytes` | 1 MiB | The longest question (413). |
| `--no-mcp` | off | Do not answer the Model Context Protocol at `/mcp`: the address is then none of the reader's (404). Unasked, answering it costs its code in the program, ten lines in a scrape and a line at the start; asked, a call that reads rows is a question, and its answer is held whole until it is sent. |
| `--allow` | `SIGLAKE_ALLOW`, or none | An origin whose pages may ask the reader and read what they are answered (`https://app.example.com`, with its scheme), or a name the reader may be asked under (`reader.internal`, or `.internal` for every name under it); may be given more than once, and where it is given the environment's list is left out whole. What has no scheme is a name, whatever was meant. A reader without tokens refuses (403) a request that bears an `Origin` not listed, and, where it listens on loopback only or once any name is listed, one under a name that is neither `localhost`, an address in figures nor listed. A reader with tokens refuses no origin but at `/mcp`, and holds a request to its name once a name is listed ([what a web page is refused](#what-a-web-page-is-refused)). |
| `--mcp-max-rows` | 10,000 | The most rows a call at `/mcp` may ask for; it is answered 100 unless it says. |
| `--mcp-max-bytes` | 1 MiB | The most bytes of rows a call at `/mcp` may ask for; it is answered 32,768 unless it says. The reader holds an answer whole until it is sent: its rows 2.0 times over, and up to 3.0 where they are full of what JSON escapes; more while it is made ([mcp.md](mcp.md#what-a-call-may-take)). |
| `--limits` | `SIGLAKE_LIMITS`, or none | The file of limits a server is given ([what a workspace may ask at once](#what-a-workspace-may-ask-at-once)): of it a reader takes `questions_at_once`. |
| `--max-questions` | four a thread | Questions answered at once; one more is told to come back (503, `Retry-After: 1`). A question that failed keeps its place while its reply waits for what it held to be given back and for the steps of its plan that are there still to end ([what a question may take](sql-endpoint.md#what-a-question-may-take)). Unless told, four for each thread the reader answers with (64 on 16 processors), past which the answers a second fall and every answer waits longer; 0 is no most. |
| `--spare-threads` | 0: none | Threads beside those the reader answers with, which sleep until some of those have been in one turn of a question for half a second and are let in for them then, so that others are answered meanwhile. What they cost: [questions left at work](#questions-left-at-work). |
| `--unwell-at` | one more than three quarters of the threads | Questions whose askers are gone and that are still at work, from which on the reader says at `/healthz` that it is not well (13 on 16 processors, 2 on two and 1 on one: [questions left at work](#questions-left-at-work)). 0: it never does. |
| `--long-mib` | 0: no question is long by its bytes | Mebibytes a question's scans may read, by its plan at the most, past which it is a long question ([holding long questions apart](#holding-long-questions-apart)); one that has read as much of the store is a long one from then on. With this, `--long-rows` and `--long-after-s` all 0, no question is held apart and the settings below do nothing. |
| `--long-rows` | 0: none is long by its rows | Rows a question's scans may hand a grouping, by its plan, past which it is a long question. |
| `--long-after-s` | 0: none is long by its time | Seconds a question may run before it is counted a long one. |
| `--long-questions` | 0: as many as come | Questions long by their plans that are answered at once. One more waits `--long-wait-ms` for a place and is then told to come back (503, kind `long`, `Retry-After` of 3 to 8 seconds). |
| `--long-wait-ms` | 2000 | How long a long question waits for a place before it is told to come back. While it waits it holds none of the places of `--max-questions` and none of its workspace's. |
| `--long-partitions` | 0: as any question (`--threads`) | Partitions a long question is planned for. Its plan is made a second time for them. |
| `--long-scan-partitions` | 0: as any question's (`--scan-partitions`) | Streams a long question's scan reads its row groups in. |
| `--long-threads`, `--long-nice` | 0: the reader's threads | Threads of their own that long questions' rows are read on, and their niceness. With 16 of them, on a reader that keeps nothing of the data it reads (`--keep-no-data`) and with the one asker on the reader's machine, a service's latest spans beside two and four searches of their table took 257 and 256 ms at the median against 494 and 631 ([what was measured](#what-was-measured)). Not measured under a mix, and no wall between long questions and the others: see [holding long questions apart](#holding-long-questions-apart). |
| `--questions-memory-mib` | half of the reader's memory beside what it keeps | What all questions under way may hold together (507 past it): unless told, half of what the machine's memory, or the limit of the container the reader runs in, leaves beside what the reader keeps between questions (the three caches: 2,968 MiB of 8 GiB; of a reader with a catalog the tables found there too, `--tables-kept-mib`: 2,840 MiB). The sets of rows a file's index puts together for a question are counted in it. 0 is no most, and a question that needs more than the machine has then ends the reader: with none on a reader of 61 GiB, two questions that count distinct texts over ten billion rows held 23 to 28 GiB after four seconds. |
| `--scans-memory-mib` | a quarter of the reader's memory beside what it keeps | What the scans of all questions may hold of the row groups they are reading (1,484 MiB of 8 GiB, 1,420 with a catalog). A row group for which there is no room waits, and those that wait take turns by question ([long questions beside short ones](#long-questions-beside-short-ones)). 0 is no most: 48 askers of questions that read every row then end a reader of 8 GiB. |
| `--memory-high-mib` | four fifths of the reader's memory | The memory the reader holds past which no row group is started while another is being read. 0: no such mark. |
| `--memory-full-mib` | fifteen sixteenths of the reader's memory | The memory the reader holds past which a question that asks for more is given up (507), and the one that holds the most whether it asks or not, and past which the reader has its allocator hand back what was freed whole before a question is told that it failed: the reply waits for that, not past the question's own time, and the allocator is not asked within a second of the last asking, nor for an asker who has gone. 0: no such mark, and a reader that holds more than it counts is killed at its limit. |
| `--memory-waiting` | 0 | How many questions refused for the memory that others hold may wait for it, each to be begun again in its turn. One that waits is not counted among those answered at once (`--max-questions`). One more than this is refused at once (507), and with 0 every one is. To be tried, together with `--memory-high-mib`, and not recommended: a question that is begun again and refused a second time waits until `--memory-wait-ms` is over and is then refused, even when nothing else holds memory ([what a reader holds](#what-a-reader-holds) says more). |
| `--memory-wait-ms` | 10,000 | The longest such a question waits, from when it was refused first, however often it is begun again. Past it the asker is told the refusal, and how long the question had waited. A question's own time goes on while it waits. |
| `--longest-value-mib` | a fifth of the reader's memory | The most that a function may be asked to make one value of, as `repeat('x', 2000000000)` and `range(0, 2000000000)` are (1,638 MiB of 8 GiB). One asked for more is refused before it makes any (400, kind `question`). 0: as much as the reader has left ([what a reader holds](#what-a-reader-holds)). |
| `--no-memory-watch` | off | Past that mark give up only a question that asks for more, and not the one that holds the most ([what a reader holds](#what-a-reader-holds)). |
| `--memory-ahead-ms` | 0 | Go by what the reader would hold in so long at the pace it grows, once it holds half the mark, and not by what it holds. A question that is given up stops a moment later and takes more until then: with 150 a reader of 8 GiB outlived 48 askers at once of a count that ends it at 0. The price is that large questions are given up that would have fitted, one asked alone among them. |
| `--best-groups` | 10,000 | The most groups that a question with a grouping, an order and a limit (`select distinct v ... order by v limit 100`) keeps alone. What they may take is asked for before the first row, on every thread, whether there are as many or not. One with a higher limit and offset keeps every group there is and is counted what they take, which is slower, and refused where they are more than there is room for. 0: every such question does. |
| `--batch-text-mib` | 32 | MiB of text that a batch of long rows is to hold where a question reads many: rows of 100 KB are read and put together some 300 at a time, and not by the 8,192 that others are. And MiB that a step is to make of the rows it is given at one time: one that makes 5,000 numbers of a row is given some 500 rows at a time. On many threads it is less, so that all of them together make no more than a sixteenth of `--memory-full-mib`. Of a batch no count is kept, and each thread has some. Less holds less and is slower. More has the rows of few files on fewer threads, which is less where a long text of each group is kept: the first and the last prompt of 2,000 users in 8 files, refused in half of the runs by a reader of 8 GiB at 32, were answered at 512. |
| `--peer-secret` | `SIGLAKE_PEER_SECRET_FILE`, or none | The file of the secret every reader of a deployment is started with: one line of 32 bytes or more (`openssl rand -hex 32`), read once, when the reader starts. With it a reader answers a part of another reader's question to a reader that shows that it has the same; it is sent to nobody, and whoever has it may read every table ([what readers say to each other](#what-readers-say-to-each-other)). Without it the reader answers no part and asks for none. |
| `--parts-threads` | half of `--threads` | Threads that the parts of other readers' questions are planned and read on, beside those the reader answers its own askers with. No part is given one of those, so whatever its peers ask of a reader, its own askers have every one of them ([a part](#a-part)). They share the processors. More of them give the peers' questions more of this reader and its own askers less. |
| `--parts-at-once` | four for each of `--parts-threads` | Parts of other readers' questions answered at once, in places of their own beside those of `--max-questions`. One more is not taken: the reader that asked for it runs it itself, and nobody is refused for it. 0 is no most. |
| `--peer-requests-mib` | 64 | What requests of other readers for parts may hold together while they come, before they are opened: until then nothing says that a reader of this deployment sent one. One counts as the length it says it is, and as 32 KiB at the least; one there is no room for is refused before any of it is read (`busy`), and the reader that sent it runs the part itself. A request is some thousand bytes, and a quarter of a mebibyte more than `--max-question-bytes` at the most: that much there is always room for. 0 is no most. |
| `--parts-versions-mib` | 256 | What the versions of all tables may hold together that a reader keeps for parts of other readers' questions, beside those it answers its own from: a reader that has followed a table less far or further asks at another version. A list of 190,000 files takes 100 MiB ([what it costs](#what-it-costs-and-what-is-not-known-of-it)). A part asked at a version there is no room for is refused, and the reader that asked runs it. 0 is no most. |
| `--peers` | none | The other readers of the deployment by their addresses (`http://host:port`, with commas between them or the flag given again), not this reader's own: it asks them for parts of its questions. Needs the secret. Without this and `--peers-name` every question is the reader's own. |
| `--peers-name` | none | In place of `--peers`, a name that answers the address of every reader (`http://name:port`), as a headless Service's does, for readers that are added and taken away. It is looked up every 5 seconds, and each address is asked which reader it is before it is asked for a part, so the name may answer this reader too. |
| `--peers-silent-seconds` | 3 | How long a peer may give nothing of a part it was asked for before the part is lost and this reader runs it itself ([when a part does not come](#when-a-part-does-not-come)). A peer that is at work on a part says twice a second that it is there, however long the part takes. 1 at the least; 0: a peer is waited for as long as the question may take. |
| `--parts-from-mib` | 1024 | Mebibytes a question is forecast to read, by the files of its table that its times do not leave out, from which it is asked of the peers in parts. Of a count by one column or by a stretch of time that the indexes group, and that has no condition but a time, it is the part of each of those files that lies in its time, so that one over a short time is this reader's own and leaves the others free. Over hundreds of files that no merge has touched yet such a count takes longer for it, up to twice as long as in parts with four readers, up to nearly four times with eight, and with two up to one and a half times the first time it is asked; over a few large files with two up to 1.7 times the first time (all on one machine). A number lower than what it comes to has it asked in parts, and every other question that comes to as much ([what that costs and saves](#counts-by-one-column)). One that reads less is this reader's own and costs no asking. 0: every question that can be asked in parts is, but for the counts that `--parts-from-files` leaves to this reader. |
| `--parts-from-files` | as many as `--lookups`, which is 256 unless told | Files whose indexes a count has to ask, from which it is asked of the peers in parts, where the dictionaries of those indexes alone tell it: how many rows hold one word or one value of a column, or lie in a stretch of whole minutes. One that has fewer to ask is this reader's own. A reader asks so many indexes at once (`--lookups`), so of fewer files none waits until another is answered, and a count that is asked again gains nothing by more readers, each of which has to be asked and to plan the question first. One that is asked for the first time may gain. A lower number asks the peers for such counts of fewer files, a higher one keeps such counts of more files on one reader; no other question goes by it. The default comes from how many indexes one reader asks at once. It is not the best for every use, and no number that was tried is ([which questions](#which-questions), with how to find your own). 0: such a count goes by `--parts-from-mib` alone, as every question did through 1.0.5. |

## Long questions beside short ones

A reader answers many questions at once, and two things inside it are
shared by all of them and waited for: the room its scans read row groups in
(`--scans-memory-mib`), and the rate at which each table's reads are asked
of the store (`--store-mib-per-s`, 1,200 MiB a second unless told; 0 is no
rate). Through 1.0.1 each was one line, first come. A search of long text
that reads two thousand row groups by a hundred streams has a hundred of
them waiting at any time, and a question about one row group stood behind
them all. From 1.0.2 each is waited for by turns, a question at a time.
Nothing is set to have it and nothing turns it off.

### The scans' room

While there is room and no row group waits, a row group takes its room as
it comes, as it did. The row groups that wait are given room by these
rules:

- A question's own row groups have their room in the order they came. A
  question that asks alone is read as it was through 1.0.1.
- Of the questions that wait, the turn is first that of one passed over:
  a question whose row group has waited half a second with none of its
  row groups given room meanwhile, the one passed over the longest first.
  Then it is that of the question that holds the least of the room, and
  of those that hold as much, the one given room the longest ago.
- The row group whose turn it is has its room if there is room for it. If
  there is not, it waits, and no question after it in the turns is given
  room: one that needs much is not kept waiting by many that need little.
- That holds while room is being given back. When none has been given
  back for half a second while such a row group waits, the room held at
  that moment is taken to be stuck, each piece of it until it is given
  back: its askers have stopped taking rows, or read slower than that. A
  row group that needs some of the stuck room keeps its place in the
  turns and is passed by those there is room for.
- A row group that needs more than the room less what its own question
  holds can be given room by its own question alone. It is in no other
  question's way.

What the rules come to:

- **A question that holds nothing of the room** has ahead of it, when its
  row group comes to wait, one row group at the most of each other
  question that waits. If there is room for its row group then, it has
  it. If there is not, no question is given room for another row group
  until there is, and it waits for row groups that are being read to be
  let go. That takes as long as the slowest of them takes to read and
  hand on, which is no time the room can bound.
- **A question that holds room** is passed by questions that hold less
  for half a second at the most, and then has ahead of it one row group
  at the most of each question passed over before it.
- **A row group there is room for** waits behind one there is no room for
  half a second after room was last given back, and no longer, whoever
  holds the rest and whether or not they ever let go of it. An asker that
  has stopped reading its answer keeps no other question's row group
  that fits waiting longer than that. Each time some of the stuck room
  is given back, the row group that needs it may again be one that none
  passes, for half a second more at the most.

A turn that time alone brings is taken when it falls due, whether or not
anything else asks for room or gives some back then. It is brought by a
timer on the threads the questions are answered on: with every one of
those at other work it rings when one is free, and `scans_late_us` at
`/stats` counts how late.

### A table's pace

Reads are sent as they come while the pace is not behind. Those that have
to wait are given their times by what their questions have had of the
pace: the next is the first read of the question that has had least, in
bytes, and of questions that have had the same the one whose read is the
smaller. So a question that asks for gigabytes at once, as one answered
through an index does while its plan is made, is not in front of another
question's read of a megabyte for seconds. And a question of a few dozen
small reads does not wait, before each of its own, for a read of every
other question that waits, which with a read of each question in turn it
would: a search's reads are tens of megabytes each.

A question that comes to wait for the first time is not counted as one
that has had nothing, which every other would wait for until it had had
all that they have. It is counted as having had the most that a question
had had before a read of it was sent. While each read sent is the first
of the question that has had least, that is no more than any question
that waits has had, so none of them is sent a read before it for having
had less, and where each of them has had more it is the next. What a
question has had is kept while none of its reads waits, for as long as
it is more than that count, and the question comes back with it: a
question gains nothing by leaving the line and coming back. It is kept
of no more than 64 such questions. With one more, those that have had
least of them are forgotten and come back with no less than they had,
and a question that comes for the first time is from then on counted as
having had what they had: one that waits with less is sent what brings
it there first. A question's own reads go in the order they came, and
the first is sent in its question's turn whatever its size: a question
that sends one large read after many small ones waits no longer for it
than for a small one, and waits after it, for its next, until each other
question that waits has had as much.

Questions that come to wait one after another, each having had little,
do not keep a question that has had more waiting for as long as they
come. What is given past a question's first read to questions that came
to wait after it was the first is counted, and when that is what the
pace sends in a second the read is the next, whatever its question has
had. Of two so passed at once the next is the one passed for longer,
which the line tells by the questions that had come to wait when each
began to be counted: where none came between the two, it is the one
whose question came to wait first. `pace_passed` at `/stats` counts the
reads sent so, whether or not their questions had by then had least as
well.

The count begins again when a read of the question is sent. It does not
where the question's first read is one that no one waits for any longer,
and is dropped: what was given past that read stays with the question,
and the read behind it may be sent for having been passed when less than
a second's bytes have been given past itself.

A read sent for having been passed is counted as any other is, and a
question that comes for the first time after it is counted as having had
what that read's question had had before it. Where that is more than a
question that waits has had, the one that comes is sent no read until
that one has had as much, which is no more than the read of the passed
question that was sent before, for each such question. By that rule, at
a megabyte a second: a question is sent three megabytes in one read, a
second comes and is sent the megabyte that may be given past the first's
next read, and that read is sent. A third that comes then is counted as
having had three megabytes, and waits two seconds for the second to have
had as much.

A read that comes while others wait is behind the reads that have their
times already, which are no further ahead than five milliseconds and the
read that crosses that. Once it is its question's first, no more than
this is sent before it: to each question that waited already, what
brings that question to what the read's own has had, and a read more; to
the questions that came to wait later, what the pace sends in a second,
and the read that crosses that; and a read of each question whose first
read has been passed for as long or longer. It waits for those bytes at
the rate, and for the task that gives the waiting reads their times to
be run. Where that task is run on time the bytes asked of the store in a
second are the same. On a reader whose threads are all busy it is run
late, and the reader asks less of the store than its rate allows: what
that came to is under "What the turns do not do".

### A question that is gone

A question that failed, ran out of time or whose asker went has no turn
from the moment the reader lets go of it. Which moment that is:

- **Its asker went.** The threads that take requests let go of it when
  the connection says so. They are not the threads its work is on, and
  wait for none of those.
- **Its time is over.** Its own work says so and lets go of it. Where
  that work has not said so a tenth of a second after the time, the
  threads that take requests do. A plan that is being made then is made to
  its end all the same, and holds a processor until it is.
- **A tool's call at `/mcp`** is the same question, and its answer is
  read inside the reader on the threads questions are answered on. When
  its asker goes the threads that take requests take that reading back
  and let go of it and of its question themselves. Where one of the
  other threads is at that reading in the very moment, that thread lets
  go of it as its turn ends.
- **It failed while its plan was made.** A plan's making reads rows where
  the question counts rows the indexes do not count, a count by a
  column's values over a time that cuts through a file. If that reading
  fails, what else was reading for the plan is let go of when the making
  ends, which is before the reply waits for what the question held. A
  plan asked for at `/api/v1/explain` is made the same way and let go of
  the same ways.
- **Any other question** is let go of with its rows, by its own work.

From that moment:

- Its row groups that wait for room are out of the line.
- Its scans' reads that wait at a table's pace are given no time there:
  each is passed when its turn comes. A read of its scans that comes to
  the pace after that is turned away. Neither is sent, and neither is
  counted among the reader's requests.
- A read of its scans that had its time at the pace before that moment
  is sent, if what waits for it is still run when the time comes. It
  takes a place among the reads that are out at the store at once
  (`--gets-at-once`), as any read does.
- A reader with no pace (`--store-mib-per-s 0`) turns no read away: what
  still runs of the question asks the store as before, until it is
  ended. Its row groups are out of the line all the same, and none of
  them is given room.

None of this waits for the reader's threads to end what read for the
question, which on threads that are all at other work comes late, on the
long questions' own (`--long-threads`) above all. What the question holds
of the room already, and the reads it has out at the store, come back
when those threads have ended them, as before.

The lookups a plan's making begins in the files' indexes and footers are
not ended with their question. Each is a task of its own: it reads on,
and its reads keep the question's turn at the pace until it has ended.
The reply does not wait for them. That is as it was through 1.0.1, when a
pace was one line.

### What was measured

One reader on a machine of 16 processors and 62 GiB, its scans' room 14.9
GiB, read tables of logs (ten billion records), metrics (ten billion
points) and traces from an object store in its region, and a second
machine asked. The short questions came ten a second for ninety seconds,
eight kinds in turn: the latest hundred records holding a word, records by
severity over two minutes and a table's tail; one metric's points over
five minutes and a mean by minute over fifteen; the spans of one run, a
service's latest spans and model calls by model over an hour. The stream
did not wait for answers, a question's time was counted from when it was
due, and the first ten seconds were left out, so 800 were counted in each
row but the last. Beside them long questions were asked again and again,
each by one asker unless said:

| beside the short questions | through 1.0.1 | with the turns |
|---|---|---|
| nothing | 800 answered, at a median of 0.19 s | 800, at 0.19 and 0.21 s |
| a search of long text (117 GB read of the store, 97 s alone) | 702, at 6.4 s | 800, at 0.34 and 0.36 s |
| two such searches | 347, at 13.1 s | 800, at 0.35 and 0.38 s |
| four such searches | 165, at 27.2 s | 800, at 0.39 s in both runs |
| one such search on a reader held to 8 GiB | 52, at 61 s | 798 and 800, at 0.21 s in both runs |
| a question answered through an index while its plan is made | 800, nine in ten within 12.4 s | 800, nine in ten within 0.67 and 0.72 s |
| one metric's points of ten billion (40 GB read, 32 s alone) | 800, at 0.44 s | 800, at 0.32 and 0.34 s |
| a mix made to break the reader, for fifteen minutes (9,000 short questions) | 2,274 answered, at 21.8 s | 6,700 and 6,718, at 4.0 and 3.7 s |

The mix is the same stream beside six askers of long questions and more
that arrive two and eight together: searches whose askers leave before
the answer, a search with a time limit of its own, a grouping of ten
billion rows that is refused for memory again and again, and the metric
and the index question in turn. It asks more than the reader can do.
Its short questions are those of the fifteen minutes it asks, and not of
the minutes after in which the long questions under way end. Within ten
seconds 120 of the 9,000 were answered through 1.0.1, and 5,738 and 5,886
with the turns; within thirty seconds 1,907, and 6,659 and 6,629.

The left-hand column is one run of each row. The right-hand one is two
runs of this reader with nothing set, on the same machines a day later,
and says both. On the reader held to 8 GiB the two short questions not
answered in one run were given up for memory (507). Runs of the mix
differ: seven of the turns before the reads that wait at a pace went by
bytes answered between 5,865 and 6,714; the two of the same hours as
these answered 6,608 and 6,142.

Three of the eight kinds are asked of the table the searches read, the
spans', and beside the searches they are slowed more than the five asked
of the other tables. A service's latest spans were answered at a median
of 0.15 and 0.16 s with nothing beside them (0.14 s through 1.0.1), and
at 0.28 and 0.29 s beside one search, 0.30 and 0.31 s beside two and
0.34 and 0.36 s beside four; model calls by model over an hour at 0.18
and 0.19 s, and at 0.32 and 0.33, 0.34 and 0.37, and 0.49 and 0.46 s;
the spans of one run at 0.08 s, and at 0.21 and 0.19, 0.20 and 0.22, and
0.22 s. That is 1.7 to 2.8 times what they took alone, where the five
other kinds took 1.0 to 1.5 times. They share their table's pace with
the searches, whose reads are some 59 MiB each where a service's latest
spans are three dozen reads of some 2 MiB in all: with a read of each
question in turn there, whatever its size, the same three kinds took 3.0
to 6.8 times what they took alone in two runs of the same hours, and a
service's latest spans 0.60 to 1.00 s.

What is left of the slowing was looked at with the asker on the reader's
machine and a reader that keeps nothing of the data it reads
(`--keep-no-data`): every ask then reads its row groups of the store
again, and each of its reads comes to the pace. A service's latest
spans, asked one at a time, took 120 to 126 ms alone at the median of
sixty asks, and 494 and 631 ms beside two and four askers of the search.
With the long questions' rows read on threads of their own
(`--long-threads 16`, a question long past 1 GiB planned or 20 million
rows grouped) they took 257 and 256 ms. So most of what is left with
nothing set is the wait for the reader's threads, which the searches'
rows keep busy;
[holding long questions apart](#holding-long-questions-apart) says what
those threads are and are not. The reader asked 1,095 to 1,152 MiB a
second of the store meanwhile with nothing set and 1,198 to 1,223 with
the threads, nearly all of it the searches'.

What the turns cost, on the same machines:

- A long question takes as long as it did. The search alone took 96.9
  and 96.6 s against 95.9 and 96.2 s through 1.0.1. Beside the short
  questions it took 104 s in both runs against 108 s, and two at once
  200 s each against 201 and 204 s. By what it read of the store that is
  1,150 MiB a second alone, 1,070 beside the short questions and 557
  each for two at once. Sending the reads that wait by what their
  questions have had took nothing from it that these runs tell: with a
  read of each question in turn it took 103 and 104 s beside the short
  questions in two runs of the same hours.
- A reader that is asked for more than it can do holds more, because
  more of its questions get further. Under the mix the most the reader
  held was 54.4 and 56.5 GiB against 46.3 GiB, of 62 (52.0 to 54.4 GiB
  in seven earlier runs). With the short questions alone it holds what
  it did (4.4 and 4.3 GiB against 4.4), and beside one search no more
  (21.6 and 19.6 GiB against 23.0).
- Where one question asks alone nothing is added but a count: its row
  groups take their room without the line, as they did.

### What the turns do not do

- They make no room. A reader whose room is full of what long questions
  read answers the short ones sooner and no more questions in all: under
  the mix above it still tells a quarter of the short ones to come
  back (503, `busy`).
- They do not order the processors. Beside questions that group or sort
  billions of rows a short question is slower by what the processors are
  short of, as before.
- They cannot tell an asker that has stopped from row groups that each
  take longer than half a second to read. Where the only row groups being
  read are that slow, and none is let go in half a second, a row group
  that waits for the room they hold is passed by those there is room
  for, and again each time, for as long as such come. So a question that
  holds nothing can be passed there. No rule waits for a slow asker
  without waiting as long for one that has stopped.
- A question whose asker reads its answer slowly keeps the room of the row
  groups its streams have open until it ends or runs out of time
  (`--max-seconds`). With nothing else asking it may come to hold all the
  room. Nothing takes room from a question that holds it: what comes
  then is read in the room that is left, and waits where none is.
- A long question that questions holding less keep passing has a turn
  every half second, and its turn is one row group: a search of
  thousands of row groups beside a steady stream of short questions can
  be slower than its time limit allows.
- The turns are of the room and of the pace, and of nothing between. A
  file's footer that two questions need is read once, by the question
  that asked first and in that question's turn: the other waits for that
  read, behind whatever the first has waiting at the pace. In fifteen
  minutes of the mix above the reader read some 600 footers among more
  than a million reads of the store.
- The reads that wait at a pace are given their times by one task. On a
  reader whose threads are all busy that task runs late, and the pace
  stands unused until it runs: 363 and 401 seconds, summed over the three
  tables, in the two runs of the mix above. `pace_late_us` at `/stats`
  counts that time.
  Having a read that comes give the waiting reads their times was
  measured against it with the turns on 1.0.1's reader, twice each in
  turn. The pace then stood unused 101 and 134 seconds against 419 and
  392, about twice as many reads were under way at the store at once,
  and fewer of the 9,000 short questions were answered: 5,697 and 5,926
  against 6,001 and 6,168, and fewer within
  every time counted from one second up. The two runs of either way
  differ by nearly as much as the ways do, so that is no gain to count
  on; it is why the task alone gives the times. As that is read, a pace
  held back by busy threads keeps reads waiting in its own line, where
  the question that has had least is sent its next read first, and not
  at the store, where none is.
- Past the memory mark (`--memory-high-mib`) row groups go on one at a
  time in the order they came, whoever asked.
- A question that is gone gives up its turns and not what it has
  ([a question that is gone](#a-question-that-is-gone)). Until a thread
  has ended its work, the row group it was reading keeps its room and
  its reads that are out at the store keep their places among those
  (`--gets-at-once`). A long question keeps its place among the long ones
  (`--long-questions`). A footer it was reading is waited for by every
  other question that needs that footer. And past the memory mark, where
  row groups go on one at a time, the one whose turn it is may be its
  own, with the others behind it.

At `/metrics`, `siglake_query_scans_waiting_row_groups` is how many row
groups wait for room now and `siglake_query_scans_memory_free_bytes` how
much of the room no row group has been given; `_waited_row_groups` and
`_waited_s` are their sums since the reader started. At `/stats`,
`pace_wait_us` is how long reads waited at their tables' paces, summed, and
`pace_late_us` how long a pace stood unused with reads waiting at it
because the reader's threads were too busy to give them their times: a
reader where that grows is short of processors, and reads less of the store
than its rate allows. `pace_passed` counts the reads that were sent when
a second's bytes had been given past their questions' first reads to
questions that came to wait later, whatever their questions had had
([a table's pace](#a-tables-pace)): it grows where short questions of a
table keep coming beside a question that reads much of it.
`scans_late_us`, on a reader whose scans' room is
bounded, is how long after it fell due the timer of the room's line rang,
summed over the times it rang: the turns that time alone brings wait that
long for a thread, and it grows on the same reader. The runtime's timers
are a millisecond coarse, which is in it. It says nothing of a timer
until that timer has rung: a reader whose threads are all taken shows
the lateness only once one is free again, all of it at once. And a
timer that was put off for a sooner one is not counted, however late it
would have been: the sooner one is.
`pace_wait_us` is the wait that was, with the timer's rounding to the
millisecond in it; 1.0.1 counted the wait that was meant, so the two are
not to be set beside each other.

### Holding long questions apart

The turns keep a short question from standing behind a long one's reads.
They do not keep long questions from being most of what a reader does: a
dozen searches of long text at once have the processors and the memory
between them, and every other answer waits for what is left. A reader can
be told what a long question is and how many of them it answers at once.
It is told nothing unless this is set: with `--long-mib`, `--long-rows`
and `--long-after-s` all 0, as they are, no question is held apart and
the other `--long-…` settings do nothing.

A question is long by its plan, before any row is read, when its scans may
read more than `--long-mib` (the most the columns it asks for take in the
row groups its plan leaves to read) or hand more than `--long-rows` rows
to a grouping. A question whose scans all sit under a limit, or under a
sort by time that keeps a few rows, is not long by its bytes, for those
scans stop early. A question is long as it runs once it has read more
than `--long-mib` of the store, or has run longer than `--long-after-s`.

With `--long-questions N` the reader answers N questions that are long by
their plans at once. One more waits `--long-wait-ms` for a place, two
seconds unless told, and is then answered 503, kind `long`, with a
`Retry-After` of 3 to 8 seconds that is not the same for each, so that
those told together do not come back together. While it waits it holds
none of the reader's places (`--max-questions`) and none of its
workspace's (`questions_at_once`): long questions that wait, and will be
told to come back, are in no short question's way. One that is given its
place is under way again beside whatever took the place it left, so for
that while a reader, or a workspace, may have more under way than it is
held to, by no more than `--long-questions`. One told to come back is
counted as refused (`siglake_query_questions_refused` and
`siglake_query_long_questions_refused`), not as a question that failed.

`--long-partitions` and `--long-scan-partitions` plan a long question for
fewer partitions and read its scans by fewer streams than any question's:
the long question is slower and leaves processors and room to the others.
Its plan is made a second time for them, so what the first plan read of
the indexes is in its time.

Measured under the mix of [what was measured](#what-was-measured), on
the same machines, with `--long-mib 1024 --long-rows 20000000
--long-questions 2 --long-partitions 4 --long-scan-partitions 32`: 8,951
of the 9,000 short questions were answered, at a median of 0.8 s and
8,876 of them within ten seconds, where the same reader without these
answered 6,714 at 4.5 s in a run of the same hours. Thirteen of the
short questions were told to come back as long: model calls by model
over an hour, a plan that may read just over the gigabyte at some hours.
The long questions were asked 848 times: 672 were told to come back and
21 were answered, where 11 of 462 were without; the metric and the index
question, asked in turn, were answered 14 times of 29, where 3 of 12.
The reader held 43.4 GiB at the most against 53.6.

What this does not do:

- A plan does not say what a filter keeps. The latest rows that pass a
  filter no index answers (`where … order by timestamp desc limit 100`)
  are a short question by their plan whatever the filter keeps, because
  most such questions are short: the latest spans of a service end at
  the first row group. Where the filter keeps few rows the scan reads its
  whole range, and the question becomes long as it runs.
- A question that becomes long as it runs is not stopped, is not made to
  wait, and keeps the partitions it was planned for. It runs beside the
  N: `siglake_query_long_questions_over` counts those that became long
  with every place taken, and `siglake_query_long_questions_under_way`
  can stand above `--long-questions` by them.
- A question answered while its plan is made, such as a count by a column
  that the index answers, has no scan left and is not long by its plan. Nor
  is a question which attributes a table has
  ([`/api/v1/attributes`](sql-endpoint.md#which-attributes-a-table-has)):
  what it reads of the files' dictionaries it reads as its plan is made. It
  is never told to come back for a place, and becomes long only as it
  runs. (One for the values under a key reads rows, and is held as a
  question in SQL is.) It takes from the same room for memory as every
  question does: with 256 MiB for questions (`--questions-memory-mib`) and
  24 such questions at once of a table made to be a nuisance, of four
  million different keys, about one in eighteen of the short questions
  beside them that read rows was given up (507: 71 of 1,269), and none of those
  that an index answers or that read nothing.
- The plan's bytes are the most its scans may read: the columns whole of
  every row group left, though an index chose a few of its rows, and
  though the reader holds some of it already. A question can be counted
  long and read little. Measured at `--long-mib 1024`: three questions
  that read one metric's points over some hours were long by 9.3, 18.5
  and 92.5 GiB where the rows their indexes chose come to 0.12, 0.25 and
  3.35 GiB; and model calls by model over an hour, a short question whose
  plan may read 0.83 GiB at one hour and more than the gigabyte at
  another, was long at some: in the mix above 13 of its askings were told
  to come back.
- The places are the reader's, not a workspace's: one workspace's long
  questions can hold them all. And a place goes to whichever long
  question asks when one is free: a question told to come back keeps no
  place in line, and with many asking again one may be told so again.
- `--long-threads` gives the reading of long questions' rows threads of
  its own, and `--long-nice` their niceness. They are no wall: a long
  question's plan is made on the reader's threads, a connection to the
  store that a long question opened is driven by those threads for
  whoever uses it next, and what a long question holds of the scans' room
  and of memory comes back when one of those threads lets go of it. Two
  things it waits for do not wait for them: its row groups in the room's
  line and its scans' reads in a pace's line have no turn from the moment
  it is gone ([a question that is gone](#a-question-that-is-gone)). What
  else it waits for or holds does, as is said under
  [what the turns do not do](#what-the-turns-do-not-do). So
  the reply to a long question that failed, which waits as any failed
  question's does for what the question holds and for the steps of its
  plan, waits there for a long thread to let them go: with every long
  thread at other work, for as long as that takes and no longer than a
  reply waits. One thing was measured with them
  ([what was measured](#what-was-measured)): a service's latest spans
  beside two and four searches of their table took 257 and 256 ms at the
  median with `--long-threads 16`, against 494 and 631 ms on the
  reader's threads alone and 120 to 126 ms with nothing beside them,
  asked one at a time from the reader's machine of a reader that keeps
  nothing of the data it reads (`--keep-no-data`).
  Nothing else that is said above was measured with them.

At `/metrics`, `siglake_query_long_questions`, labelled by what made each long, counts the questions that were;
`siglake_query_long_questions_under_way` are those under way now and
`siglake_query_long_questions_most` what `--long-questions` is;
`siglake_query_long_questions_waited` and
`siglake_query_long_questions_waited_s` are those that waited for a place
and the seconds they waited together, `siglake_query_long_questions_refused`
those told to come back, `siglake_query_long_questions_over` those that
became long with every place taken and went on. `siglake_query_store_bytes_by` and
`siglake_query_store_paced_s_by`, labelled `kind="long"` and
`kind="short"`, are what each kind read of the store and how long its
reads waited for their turns. A question's `stats` say `long_by` (`bytes`
or `rows` by its plan, `read` or `time` as it ran) where it was long,
with `planned`, what its plan left its scans to read, and `read_bytes`,
what it read of the store.

## A question answered by several readers

A reader answers the questions it is asked by itself, unless it is told
that it has peers. Told, the reader a question is asked of asks the other
readers of its deployment for parts of it: each reads a part of the
table's rows, and the asked reader puts what they give with its own part.
The answer is the one a reader gives alone, at whichever reader it is
asked and in whichever form. What changes is whose processors read the
rows, how many they read, and how long that takes.

It is off unless set. Every reader of a deployment is given the same
secret in a file (`--peer-secret`, or `SIGLAKE_PEER_SECRET_FILE`), which is
worth a token for every workspace ([what readers say to each
other](#what-readers-say-to-each-other)), and is told the others: by their addresses (`--peers`), or by a name that answers
all of them (`--peers-name`), which is what a set of readers that grows
and shrinks needs. On Kubernetes that is `deploy/k8s/components/peers`: a
headless Service of the readers, the flag, and the Secret `siglake-peers`.
Askers go to another Service than that, `siglake-query`, which hands each
connection, and not each question, to one of the readers: at each reader's
`/metrics`, `siglake_query_questions` less `siglake_query_parts_for_peers` says
how many of the askers' questions ended there ([which reader has the
work](#counts-by-one-column)).

```bash
openssl rand -hex 32 > /etc/siglake/peer-secret && chmod 600 /etc/siglake/peer-secret
siglake query --listen 0.0.0.0:7280 --peer-secret /etc/siglake/peer-secret \
  --peers http://reader-b:7280,http://reader-c:7280
```

### Which questions

A question of one table, forecast to read `--parts-from-mib` or more (a
gibibyte unless told), while a peer is at hand. Below that a question is the
asked reader's own and costs no asking. It is forecast by the bytes of the
files that its times do not leave out. Only a count that the indexes group,
by values they hold (`service_name`, `scope_name`, `severity_text`,
`span_name`, `metric_name`) or by a stretch of minutes, hours or days, is
forecast otherwise:

- By one of those columns (`severity_number` is not one of them) or by a
  stretch of time, and with no condition but a time (`select service_name,
  count(*) ... where timestamp >= ... group by service_name`), or with none;
  and how many values such a column has, or which: by the part of each file
  that lies in its time. Of a file whose time it takes half of, that is half
  the bytes, as if the file's rows were spread evenly over its time.
- Any other of them, as one of the rows that hold a word, or one by two
  columns: by all the files of the table, whatever its times.

What the first of these costs and saves is said [below](#counts-by-one-column).

Above the number, what is first done with the table's rows decides, and of a
count that the dictionaries of the files' indexes alone tell, how many of
those indexes it has to ask:

| the question | |
|---|---|
| an aggregate: `count`, `sum`, one `count(distinct ...)` alone or beside `count(*)`, `approx_distinct`, `approx_percentile_cont`, with or without `group by` | In parts, but for the counts of the last row below. Each reader works out the groups of its part, and only groups cross to the asked reader (`"cut": "states"`); where the indexes give the counts by value, those cross (`"cut": "counts"`). A question over such a grouping that does not use every column it groups by is the asked reader's own, as `select count(*) from (select distinct service_name from acme.logs) as names`. |
| an aggregate one of whose functions keeps the values it is given: two distinct counts, or one beside a mean (`count(distinct trace_id), avg(duration_ns)`); `median`, `array_agg`, `string_agg` | The asked reader's own. What a part hands on of a group is then a list as long as the group's rows, in one piece, and the asked reader would hold that of every part at once: asked in parts, such questions ended readers of 8 GiB that refuse them alone (507). |
| a sort that keeps a few rows, by anything but the table's time: `order by duration_ns desc limit 20` | In parts. Each reader keeps the few of its part (`"cut": "sorted"`). |
| the latest or the earliest few rows by the table's time; a few rows whichever come first (`limit` with no order) | The asked reader's own. It reads only the files that can hold them, or stops when it has them, where every part would find as many of its own. |
| rows with no count to stop at, sorted or not; a window; an aggregate that takes its rows in an order (`array_agg(body order by timestamp)`) | The asked reader's own: every row would cross to it. |
| two tables, or one table read twice | The asked reader's own. Rows given in the question itself (`values`) are no table: a table set against those is asked in parts as above. |
| one that is long to plan: more than a tenth of a second, as a reader reckons it (`--max-planning-seconds`), as a key put together of 40 columns is | The asked reader's own: each reader would make a plan of the whole question for its part, and hold what that takes, which nothing counts. At this no reader was seen to hold more than 0.9 GiB for such a question, where one of a second had readers of 8 GiB hold up to all of it; that was measured of chains of `with`s before long chains of `and` and `or` came to be planned in halves, and not since. Since then 1,500 `not like`s are asked in parts, and 1,990 are not. No setting moves it. |
| `explain` and `explain analyze` | The asked reader's own: they tell of its plan, as it would be without peers. |
| one row of a whole table that its list of files answers: `select count(*) from acme.logs` | The asked reader's own, with no row read. |
| `count(*)` with no group, where the dictionaries of the files' indexes alone tell it: of the rows that hold one word (`word_terms(body, 'refused')`) or one value of `service_name`, `scope_name`, `severity_text`, `severity_number`, `span_name` or `metric_name`, or of those that do not, in a time that cuts through no file; and of a stretch of time alone whose ends are whole minutes where they cut through a file (`>= '12:00'` and `< '13:00'`, or one of the two; not `<= '13:00'`, `between` or `now() - interval '1 hour'`, which have an end within a minute). The indexes list their rows by the minute unless `--index` was given a list without `minutes` | The asked reader's own where it has fewer than `--parts-from-files` indexes to ask (256 unless told), and in parts from there on. A word or a value is asked of every file in the question's time. The time alone is asked of the files it cuts through: the others are counted from the table's list, and where it cuts through none the list is the answer. |

A count of the last kind reads no row and no list of rows. Each file has one
index, and each index says one number. The first time a reader asks, that is
from one request to some three an index. Later it is one, or none where the
reader holds what says the number: the index's directory for a word that
many rows hold, and a block of its dictionary for another. A reader asks
`--lookups` indexes at once, so of fewer files none waits until another is
answered. Of more files some do, and that wait is what the peers take away.
The default number comes from this alone. It is not a number from which
parts were found to be sooner: by what was measured, which follows, no
number is right both for a count that is asked for the first time and for
one that is asked again.

The figures that follow were measured before 1.0.6 was released, on 1.0.5's
candidate (1.0.5-rc.1) with this rule put into it, before anything else of
1.0.6 was. Two tables at rest, of a billion log records in 39 files and of
ten billion in 585, were asked by one reader and by eight, each reader on a
machine of 16 processors of its own. At rest, no file came or went between
the askings, and the eight were asked through one and the same of them each
time. A count asked again through another reader than before, and one asked
again in parts of a table that is being written, is likely to be later than
is said here ([why](#what-it-costs-and-what-is-not-known-of-it)); how much
later was not measured. Of a table at rest it lasts until each reader has had
the files that fall to it.

The eight were asked in two ways: always in parts (`--parts-from-files 0`),
and with the default number, 256, by which the asked reader keeps the counts
of 11 to 39 files and asks those of 585 in parts. The figures are medians in
milliseconds by the asker's clock, which says some 0.3 ms more than an
answer's `elapsed_ms`: of 10 askings right after the readers' start and of
50 later ones, and where the eight went by the default number of 15 and 75
in the smaller table and of 12 and 60 in the larger. One question was asked
at a time. Of the three words the least and the most of their three medians
are given. Single askings lie further apart. Other work used the same store
meanwhile, and what that cost the figures was not measured.

A round is one start of the readers and the askings that follow it, and
single rounds lie apart. So a count is called sooner or later here only
where its two medians differ by more than either side's rounds do, the least
of them from the most. Where they differ by less, it is said to have taken
less or more, and in how many of the rounds.

| log records | files to ask | the count | first: one reader | first: eight, in parts | first: eight, default | later: one reader | later: eight, in parts | later: eight, default |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| a billion | 39 | rows that hold a word, for three words | 85 to 89 | 80 to 106 | 85 to 91 | 1.00 to 1.02 | 3.45 to 3.50 | 1.24 to 1.27 |
| a billion | 39 | a word that no row holds | 126 | 116 | 121 | 1.12 | 3.58 | 1.37 |
| a billion | 11 | the rows of an hour | 81 | 83 | 85 | 1.09 | 3.69 | 1.35 |
| ten billion | 585 | rows that hold a word, for three words | 211 to 225 | 158 to 171 | 163 to 168 | 3.00 to 3.09 | 4.17 to 4.28 | 4.12 to 4.17 |
| ten billion | 585 | a word that no row holds | 172 | 141 | 151 | 2.17 | 4.04 | 3.97 |
| ten billion | 14 | the rows of an hour | 113 | 115 | 125 | 1.15 | 3.78 | 1.45 |
| ten billion | 19 | the rows of another hour | 123 | 136 | 127 | 1.17 | 3.76 | 1.46 |

With `--keep-no-data` a reader keeps of what it has read of the indexes
their directories and no more. So it asks the store each time for all of
these counts but the words of the smaller table, whose numbers are in the
directories. The same, asked again:

| log records | files to ask | the count | one reader | eight, in parts | eight, default |
|---|---:|---|---:|---:|---:|
| a billion | 39 | rows that hold a word, for three words | 1.01 to 1.02 | 3.39 to 3.51 | 1.22 to 1.26 |
| a billion | 39 | a word that no row holds | 32 | 34 | 32 |
| a billion | 11 | the rows of an hour | 32 | 34 | 32 |
| ten billion | 585 | rows that hold a word, for three words | 86 to 88 | 60 to 61 | 61 to 62 |
| ten billion | 585 | a word that no row holds | 52 | 53 | 54 |
| ten billion | 14 | the rows of an hour | 33 | 34 | 33 |
| ten billion | 19 | the rows of another hour | 33 | 35 | 34 |

- **Sooner by the default number: the counts that stay with the asked
  reader, asked again.** The three words of 39 files took 1.24 to 1.27 ms,
  where in parts they took 3.45 to 3.50. The two hours of the larger table
  took 1.45 and 1.46 ms, where in parts they took 3.78 and 3.76. That is
  still later than by a reader without peers, by 0.2 to 0.3 ms. A count of
  all rows, which the list of files answers, is later by as much where the
  reader has peers: 0.93 ms for 0.72 in the smaller table, and 0.98 for 0.76
  in the larger.
- **Later by it: such a count of many files, asked for the first time.** Of
  39 files it was neither: the three words took 85 to 91 ms by the asked
  reader alone and 80 to 106 in parts, which took less in five or six of ten
  rounds, and single askings of either lay between 66 and 191. Of 250 files
  of the larger table, asked as if they were a table of their own (below),
  it was later: 219 ms, and 132 in parts.
- **Later than by one reader: the counts that are asked in parts, asked
  again, where the readers hold the numbers.** Of the 585 files the three
  words took 4.12 to 4.17 ms, where one reader took 3.00 to 3.09, and the
  word that no row holds 3.97, where one took 2.17. The first time all three
  words took less in parts, 163 to 168 ms for 211 to 225, each in 8 to 10 of
  ten rounds; but that is no more than the rounds lie apart, which is up to
  110 ms.
- **No sooner by the peers: a word that no row holds**, in the larger table,
  with `--keep-no-data`. It took 54 ms by eight readers and 52 by one.
  Another such word took the eight 44 ms and the one 34 (medians of 15 later
  askings): more in each of three rounds, though by no more than the rounds
  lie apart. Most of the indexes say from what is kept of them that they do
  not have such a word, so there is little to wait for. A reader cannot tell
  it from another before it asks.

To see where parts begin to gain, 32 to 450 files of the larger table were
asked as if they were a table of their own, chosen evenly over its time: the
count of a word, by eight readers, as the asked reader's own
(`--parts-from-files` above the number of files) and in parts. Medians of 5
first askings and of 25 later ones, in milliseconds:

| files to ask | first: one reader's own | first: in parts | later: one reader's own | later: in parts | later, `--keep-no-data`: one reader's own | later, `--keep-no-data`: in parts |
|---:|---:|---:|---:|---:|---:|---:|
| 32 | 78 | 92 | 1.40 | 3.58 | 32 | 33 |
| 64 | 92 | 98 | 1.41 | 3.50 | 34 | 46 |
| 128 | 149 | 95 | 1.48 | 3.54 | 34 | 41 |
| 192 | 197 | 90 | 1.59 | 3.60 | 38 | 42 |
| 250 | 219 | 132 | 1.70 | 3.58 | 45 | 52 |
| 320 | 268 | 123 | 1.90 | 3.80 | 46 | 51 |
| 450 | 175 | 161 | 2.79 | 4.04 | 72 | 58 |

The first time, parts were sooner at 192, 250 and 320 files, for this word
and for one that no row holds: by 81 to 146 ms, and with `--keep-no-data` by
90 to 123, but for two of these twelve differences, both of the second word,
which are no larger than the rounds lie apart and fell so in four rounds of
five. At up to 128 files and at 450 no difference is larger than that. With
the default settings parts took less at 128 files all the same, in four
rounds of five for this word (149 ms, and 95 in parts) and in all five for
the other (150, and 98). At 32 they took more, in all five for this word (78
ms, and 92 in parts) and in four for the other (84, and 96). At 64 and at
450 the rounds or the two words did not agree.

Asked again, parts were later at every number, for both words, by 1.2 to 2.2
ms. With `--keep-no-data`, asked again, they were sooner for the first word
at 450 files (58 ms for 72) and later for the second at 64 (35 for 32). No
other difference is larger than the rounds lie apart, though for the first
word parts took more in every round at 64 and at 128 files.

So the default number is not the best for every use, and neither is another
of these. From 192 files at the latest, and perhaps from 128, up to 255 it
keeps with one reader a count that parts answer sooner the first time, and
spares it some 2 ms each time it is asked again and the reader holds the
numbers. At 320 files, which it has asked in parts, it is the other way
about. Why parts are sooner the first time of fewer files than the number
was not looked into. This is one table at rest, two words, eight readers and
one asker at a time: fewer readers, or many askers at once, were not tried.
Your own readers tell you more, and how to ask them is said below.

A count whose numbers the readers hold waits for no request, and gains by
parts only from far more files than the default number. With a build from
before 1.0.6, of a table of files of a hundred rows each, four readers that
shared the processors of one machine took 3.1 ms for 700 files and 8.0 ms
for 6,000, where one of them alone took 2.3 and 11.9 ms. Between the two it
was not asked.

To see on which side of the number a count of yours lies, start two more
readers of the release that serves, on machines like those of the serving
readers and with their settings, the deployment's secret among them: one
with `--parts-from-files 0`, one with a number above the count's
`indexes_to_ask` (below). Give both the address of each serving reader in
`--peers`, in place of a `--peers-name`, beside which it is refused. An
address that leads to several readers, as a Service's does, will not do. No
name or address that askers or the serving readers use may lead to the two:
on Kubernetes their pods are to have other labels than the readers', by
which the Services choose. The serving readers are not started again for
this. They answer a part of each asking of the first.

Ask both the same count some ten times while little else is asked, leave the
first time out, and compare the medians of `elapsed_ms`. Of a table that is
being written, ask as far apart as your askers do, and not one right after
another: a commit that adds files or takes some away can move others from
one reader's part to another's, and a reader asks the store for those it has
not had before.

The comparison holds only where the `stats` of the first reader have `parts`
with `"run_here": 0` and an `of` of one more than there are serving readers,
and those of the second `"one_reader": "few_indexes"`. Both say
`reads_little` of a count whose files come to less than `--parts-from-mib`.
A peer that gives no part, as one of another release or another secret gives
none, leaves it to the first reader, which counts it in `run_here`; the peer
is then asked for none for some seconds, in which the first reader says a
smaller `of`, or `no_peer` where no other is left. The first reader's log
says which peer and why. Put that right, and ask again after some ten
seconds.

Where the first is sooner by more than its own askings lie apart, the number
is to be no higher than that `indexes_to_ask`; where the second is, above
it. Where neither is, leave the number as it is. This tells of one number of
files: ask a count of fewer and one of more before you choose a number
between them. For the count of a word that means another table of yours,
since without a time beside it every file of its table is asked.

And it does not tell of a first asking, since the peers run on and keep what
they have read: that takes as many readers again as serve, none of them one
that serves, all started anew for each asking and each asked
`select count(*)` of the table first, which has it read the table's list of
files; and the median of several. The two may say different things. Go by
the one your askers meet, and give every reader of the deployment the same
number.

Most questions are none of these counts, and every other question is decided
as if this rule were not there: two words, words that follow one another, a
value of an attribute, a word where the time cuts through a file, a time that
ends within a minute. Those read lists of rows from the indexes, or rows of
the files, and how much they read is not known before the indexes are asked.
A word with a time beside it is mostly of that kind, since the time mostly
cuts through a file.

An answer says which it was. Its `stats` have `parts` where it was asked
in parts ([what a reader says](#what-a-reader-says-of-it)), and `one_reader`
where a reader that has peers answered it alone, with why in a word:

| `one_reader` | the question was the asked reader's own because |
|---|---|
| `kind` | it is of a kind that the table above leaves to one reader |
| `long_to_plan` | it is long to plan |
| `reads_little` | it is forecast to read less than `--parts-from-mib`, which is held to first: its `indexes_to_ask` is said all the same |
| `few_indexes` | dictionaries alone tell it, and it has fewer than `--parts-from-files` indexes to ask |
| `list` | the table's list of files answers it, and the files come to `--parts-from-mib` (`reads_little` where they do not) |
| `no_peer` | no peer was at hand |
| `no_room` | there was no room for its parts together when they were planned |
| `refused` | this reader could not plan a part it was to run itself, its own or one that a peer did not give, at the version of the table the parts were asked at |

Of a count that dictionaries alone tell, `indexes_to_ask` says how many
indexes it had to ask, in parts or not. A question asked again of the reader
alone says `asked_again_alone` and neither of the two. An answer of a reader
with peers that has neither this nor `indexes_to_ask` is of no such count,
and no value of `--parts-from-files` changes how its question is asked. A
reader without peers says none of these.

### A part

The table's files are dealt among the parts, a file of a gibibyte or more
by stretches of its row groups, so that each row is in one part. Every
part is read at the version of the table that the asked reader holds, and
planned at the instant the question was asked: `now()` is one instant in
all of them. A reader that no longer has that version, or holds another
list of files for it, refuses the part.

A part is a question on the reader that answers it. The reader that was
asked has held the question to its token, and says which workspaces that
allows: the part reads no table of another. The token itself is not sent. A
part has a place among
the parts that reader answers at once (`--parts-at-once`), or is run by the
reader that asked. It takes none of the places of the reader's own askers
(`--max-questions`), nor one of its workspace's: its question has its places
at the reader it was asked of, and an asker is refused for too many questions
of askers and never for a part. It is a long question there where the whole
question is one ([holding long questions
apart](#holding-long-questions-apart)), among as many places again as the
reader's own long questions have, and waits for none. It is planned within that
reader's own `--max-planning-seconds`, what it holds is counted and refused
as any question's is, and it is given up as one where that reader comes
near the most memory it may hold. The asked reader says when the question's
time is over, and lets go of every part then. What the parts' replies hold
at the asked reader is counted to the question there, each batch of rows
before it is unpacked and until the step that takes it is done with it; and
what waits to be sent is counted at the reader that answers.

It is planned and read on threads of its own there (`--parts-threads`, half
as many as the reader has unless told). A step of a plan keeps its thread for
as long as one turn of it takes, and a question can be written whose turns
take minutes ([questions left at work](#questions-left-at-work)): asked of one
reader it takes that reader's threads, and in parts it would take every
reader's. As it is, it takes those that the readers answer parts with, and
each goes on answering its own askers. Until those turns end, the reader
answers no part.

A sort that keeps a few rows reads its row groups by fewer streams in each
part than in one reader: the streams a scan is given (`--scan-partitions`)
divided by the parts. Every stream begins a row group before a sort has
rows enough to refuse the rest, so parts that each read by all of them
would begin, together, as many times the row groups one reader begins as
there are parts.

### When a part does not come

- **Refused, or its reader not reached.** A reader that is asked for a part and
  has no place for it, plans less for one question, is of another release, no
  longer has the version, was told a smaller `--max-question-bytes`, or was not
  given the secret refuses it at once; one that is away is not reached within a
  second. The asked reader runs that part itself, at the same version, and the
  question is answered as if it had come. The reader that gave none is left out
  of the questions of the next 5 seconds, and where peers are found by a name,
  until it has said again which reader it is. A reader is left out for what it
  lacks and not for what the question does: one whose part was refused for
  memory (507), or for a mistake in its words, is asked for the next. So is one
  whose part came and did not fit with the others, having other columns or being
  cut at another place: readers of one build can plan the parts of one question
  otherwise, each for the files of its part. The asked reader then runs that
  part itself or, where its own does not fit either, answers the question alone.
  Its log says so of a peer once a minute at the most.
- **Silent.** A reader that is at work on a part says twice a second that it
  is there, from half a second after it was asked until the part has ended.
  One of which nothing comes for `--peers-silent-seconds` (3 unless told) is
  taken to be gone: its machine is, or it stands still, or the network
  between the two is cut, or every thread it answers parts with, or every
  thread it answers its own askers with, is in a turn that does not end.
  What counts is a piece of its reply that has come whole and is sealed by
  it, not bytes of one: a piece is 256 KiB at the most, so a network that
  carries less than some 90 KiB a second to one part has the reader answer
  alone.
  The part is lost then, as below: the question has waited no longer than
  that for the reader, and those that follow are asked of the others only. A
  reader that was not reached or fell silent is asked every 5 seconds, aside
  from any question, whether it is there, and is asked for parts again once
  it says so.
- **Lost before any of its rows was taken.** The same: the asked reader
  runs it.
- **Lost when some of its rows had been taken.** What was worked out of
  those rows cannot be taken back, so the question is asked again of the
  asked reader alone, once, where nothing of its answer had been sent: an
  answer sent whole, and an aggregate's in any form. Its `stats` then say
  `"asked_again_alone": true`. It has taken as long by then as it was at
  work in parts, the seconds a silent peer was waited for among them, and
  takes what it takes alone beside that. Where rows of the answer had been sent, the
  question fails and names the reader and the part (the kind `peer`, in
  the last line of an answer sent as lines of JSON; other forms end
  short).
- **No room for the parts together.** What the asked reader holds of the
  replies is counted to the question, each piece from when it says how
  long it is. Where the question may hold no more
  (`--questions-memory-mib`), or a step that puts the parts together is to make
  more than the reader has left (`--memory-full-mib`), it is asked again of the
  asked reader alone, once, before it is refused for memory (507), where no row
  of its answer had been sent: so what one reader answers alone is answered with
  peers as well, and a question that is refused is refused as it is without
  them. Two things are excepted. The groups of an aggregate are put together in
  several streams, and where its answer is sent as the rows are read, those of
  one may have gone out before another has no room: it is not asked again then,
  and fails (the kind `memory`, in the last line of an answer sent as lines of
  JSON; other forms end short). And of what is worked out of constants while a
  question is planned there is room for half as much with peers ([what a reader
  holds](#what-a-reader-holds)). A question the reader gives up because it comes
  near the most memory it may hold itself is not asked again.
- **Slow.** A reader that is slow and says that it is there is waited for:
  an aggregate's part sends nothing of its groups until it is done. No part
  is asked a second time, of the same reader or of another. The question's
  own time (`--max-seconds`, `timeout_ms`) is the limit.

A reader asks only readers of its own release. While a deployment is
upgraded, the readers of each release answer in parts among themselves,
and every question is answered throughout.

### What readers say to each other

Before anything of a question is said, the two readers show each other that
they were started with the same secret: each makes a proof with it over random
bytes of its own, and the one that is asked, and then the request for a part,
over the other's as well. The secret is never sent. What is said then is sealed
(AES-256-GCM, with keys made for that one request of the secret and of both
readers' bytes): the question, the versions of its tables, which workspaces its
asker may read, and the reply. What a reader asks another with is answered
within half a minute of the time it was made, before or after, and once while
the reader that answers runs and its clock goes forward: one started anew, or
whose clock was set back by more than half a minute, may answer it once more,
and what it says then opens nothing. A request for a part is let in once, by
the reader it was sealed for, by a proof over its length that is looked at
before any of it is read, and that only the secret makes. So whoever hears a
reader and says the same again has the other read nothing. The clocks of two
readers are to be no more than 5 seconds apart, as they are kept by any service
that sets a machine's. A reader answers no part of a question of one whose
clock is more than 5 seconds ahead of its own, and nothing at all to one 30
seconds or more apart, either way; one whose clock is behind by less than that
is answered its parts, which are read at the versions that its asker names, so
that no answer differs by it. That is so where `--max-seconds` is 25 or more,
as it is unless told (300): a reader refuses besides a part of a question asked
longer ago by its clock than a question may run and 5 seconds, so where
`--max-seconds` is less, one behind by more than `--max-seconds` and 5 seconds
is refused its parts as well (counted `refused`). Every question is answered
still.

What that keeps, and what it does not:

- **Whoever answers for the peers' name, or at a peer's address, or stands
  between two readers** learns that they speak, when, and how much, and can
  keep them from speaking. They learn no secret, token, question or row, and
  can put no answer in a peer's place: what they change of what is sealed is
  not opened, and what they make up in the clear is no reply of a peer's. Each
  is a part that did not come, and the asked reader runs it itself, at once.
  Its log and `siglake_query_parts_not_given` say so, by why: a reply that was
  changed is counted `secret`; a request that was changed is refused by the
  peer (403) and counted `refused`, with a line that says it may have been
  changed on its way or sent to another reader at the same address; what is
  made up in the clear is counted as what it says it is (`busy`, `refused`,
  `time`, `secret` or `failed`). Where nothing comes, or bytes that never make
  a whole piece of a reply, however steadily, it waits for
  `--peers-silent-seconds`, counted anew once the peer has shown who it is, and
  no longer, and says `silent`; from one who holds back the parts and lets the
  readers show each other that they are there, the questions of every few
  seconds wait so anew. One who lets the true pieces of a reply by one at a
  time, each a little before that time is over, can keep a question waiting so
  long for every piece, which is not told from a peer that is slow: questions
  that one reader answered within a second took 17 to 20 seconds so, for seven
  or eight pieces, and a part that is longer at work sends two more each
  second, up to the question's own time (`--max-seconds`, `timeout_ms`). They
  can keep what they heard, and open it if they come by the secret later.
- **Whoever has the secret** may read every table of every reader of the
  deployment, and may answer in a peer's place: a reader takes the word of
  one that has it for what a question's asker may read. Keep it as a token
  for every workspace is kept, and start the readers with a new one where it
  may be known.
- **A secret that can be guessed** can be tried against a proof by whoever
  has heard one, as fast as they can count. A reader refuses one of less than
  32 bytes; that they are random is for whoever makes it to see to
  (`openssl rand -hex 32`).

So plain `http` between readers gives nothing of a question away. That is all
it does. Where anybody else can hear what goes between the readers, one of two
things is **required**: TLS to every reader with its certificate checked, or a
network on which none but the readers hear what goes between two of them, one
that encrypts what goes between the pods or the machines. A rule of who may
reach a reader is not that: the readers answer each other on the port they
answer everybody on, so a rule has to let in whoever asks them questions, and
it keeps nobody from hearing what goes between two readers. Either keeps away
whoever would

- take what a reader has just shown of itself and use it first, in its place;
- begin requests in the place of a peer's and end none. Each holds its room
  for ten seconds, and all of them `--peer-requests-mib` at the most; while
  that is full the peers' own requests are refused, and the readers that sent
  them run the parts themselves.

Neither changes an answer or ends a reader, and both cost time. What TLS does
not keep away is that who carries the bytes stops them, or lets them by
slowly, as above.

For TLS the addresses given with `--peers`, at every reader, are `https://`. A
reader answers by http alone, so the TLS ends at a proxy in front of each
reader, one for each: an address that leads to one reader now and to another a
moment later gives no parts, since the request is sealed for the reader that
said which it is. The proxy has to hand on how long a request is
(`content-length`): one that does not say so is refused (411). The certificate
is to be for the name in the address, of an authority the machine trusts, or
one in the PEM file that `SSL_CERT_FILE` names where the reader is started. A
name given with `--peers-name` is asked by http at each address it answers:
there the network has to see to it, by encrypting what goes between the pods or
the machines. A rule that knows ports and not paths has to let in whatever asks
the readers questions as well (`deploy/k8s/components/peers/kustomization.yaml`
says what that is on Kubernetes).

What readers say to each other is their own and no part of the API: `GET /peer`
and `POST /peer`, which may change from one release to the next. A request
there that does not say how long it is is refused first (411, the kind
`request`); what does not show that it is a peer is refused then (403, the kind
`part`), before anything more it says is looked at. A reader that was not given
a secret does not know the path at all. A request for a part says how long it
is, has its room before any of it is read (`--peer-requests-mib`) and has 10
seconds to come: whoever begins thousands of them has a reader hold no more
than it was told.

A reader that was told the names it is asked under (`--allow`) holds its
peers to them as it holds anyone. One that asks it for a part by a name
that is not listed, which is the name in its `--peers`, is refused (403,
the kind `request`) and runs that part itself: list that name too. An
address in figures needs no listing, and what `--peers-name` finds are
such.

### What a reader says of it

A reader told of no peer and given no secret has none of these lines at
`/metrics`, as before there were peers. Of what a reader asked of its peers,
where it was told them (`--peers`, `--peers-name`):

| | |
|---|---|
| `siglake_query_peers_at_hand` | the readers a question asked now would be asked of, beside this one: those known and not left out |
| `siglake_query_peers_lookups_failed` | lookups of the peers' name that gave no answer |
| `siglake_query_questions_in_parts` | questions it asked in parts |
| `siglake_query_parts_asked` | the parts of those that it asked of peers: all but its own |
| `siglake_query_parts_run_here` | those of them it ran itself in a peer's place. Against `parts_asked`, this is how often the peers do not give what they are asked for: some while readers are replaced or one is full, and where a part of a question does not fit with the others, none otherwise |
| `siglake_query_parts_not_given{why="..."}` | parts that a peer did not give, or not all of, by why. Of the question: `question` (a mistake in it, or a part of it came and did not fit with the others: the peer is sound, and is asked for the next), `memory` (it may hold no more, there or here). Of the peer: `away` (not reached), `silent` (nothing came of it, or no whole piece), `certificate` (no TLS session with it), `secret` (one of the two does not show the other that it has the deployment's secret, or was given none, or what came was not sealed by it), `busy` (no place, or not ready), `refused` (another release, or it does not have the table, or not at that version, or its clock is of another time, or it takes no request so long, which is another `--max-question-bytes` or a proxy's limit on a body, or was not told how long one is, or did not take it for the one sealed for it, which is another reader at the same address or a request changed on its way: the log says which), `time` (the question's time was over there), `failed` (anything else) |
| `siglake_query_parts_lost` | parts lost when some of their rows had been taken, or that the reader could not run in the peer's place: each a question asked again of this reader alone, or failed |

And of what it answered for them, where it was given the secret:

| | |
|---|---|
| `siglake_query_parts_under_way` | parts it answers now, which are among `siglake_query_questions_under_way` |
| `siglake_query_parts_threads` | the threads it answers parts with (`--parts-threads`) |
| `siglake_query_parts_left_at_work` | parts that were let go of and that one of those threads is still in a turn of, half a second later: with as many as it has of them it answers no part. They are not among `siglake_query_questions_left_at_work`, and `/healthz` says nothing of them: the reader's own askers have all its threads |
| `siglake_query_versions_for_parts_bytes` | what the versions hold that it keeps for them, of all tables, as it reckons them (`--parts-versions-mib` at the most) |
| `siglake_query_parts_for_peers` | parts of other readers' questions among `siglake_query_questions`: those that ended here, answered or not |
| `siglake_query_parts_refused` | parts among `siglake_query_questions_refused`: no place for one, a table that the question's asker may not read, another release, a version it no longer has |
| `siglake_query_parts_refused_without_secret` | requests at `/peer` that did not show that they were a peer's: begun as nothing, and counted nowhere else |
| `siglake_query_peer_requests_bytes` | what requests for parts hold now that are coming and are not opened yet, by the lengths they say (`--peer-requests-mib` at the most) |
| `siglake_query_peer_requests_refused{why="..."}` | requests at `/peer` that were not read, or not to their end, and are counted nowhere else: `length` (longer than one may be, or it does not say how long it is), `room` (the others that are coming hold what they may), `late` (it had not come 10 seconds after its head), `over` (made half a minute or more before or after now, by this reader's clock, or used already), `ended` (its connection ended, or its body broke off, before all of it had come). Readers whose clocks agree, that were told one `--max-question-bytes` and `--peers-silent-seconds` from 1 to 10, and between which the requests are handed on whole, send none but `room`, and `ended` where a reader gave up its request before all of it had come (after `--peers-silent-seconds`) or a connection broke; with 0 or more than 10, a request that a slow network takes more than 10 seconds to bring is counted `late`: `over` says that a clock is wrong, or that somebody sends again what a reader sent; `length`, that the readers were told different lengths, or that what stands between them does not hand on `content-length`. The reader that sent such a request says it in its log; this one does not |

`/stats` says of each table how parts were asked at other versions than the
one the reader held: `versions_read_for_parts` is the versions it read for
them, `parts_refused_at_reads` the parts it refused because it was reading as
many other versions of the table as it reads at once (four), and
`parts_refused_at_versions_left` those asked at a version older than any it
answered from in the while before the question was asked.

A part is counted on the reader that answers it as one of its questions,
in `siglake_query_questions_under_way` among them: an autoscaler that goes
by the questions under way counts the parts a reader answers with the
questions it was asked.

An answer's `stats` say how its question was asked:
`"parts": {"of": 4, "cut": "states", "run_here": 0, "summed": 3}` is four
parts, cut at an aggregate's first step, none of which the asked reader
ran in a peer's place. `"one_reader": "few_indexes"` in its place is a
question the reader answered alone, and [why](#which-questions). Where
there are `parts`, `planned` and `read_bytes`, and what the plan left
to read of the table (`rows_to_read` and the others), are sums: the
asked reader's own and what each peer's part said it took when it ended.
A file of a gibibyte or more, which several parts read stretches of, is
counted among the files by each of them; its row groups, rows and bytes
are counted once. Each part plans for itself, with the files it has, so
the sums are not always the plan the reader alone would say: what a
reader weighs over all the files of a question, as whether asking their
indexes once more is worth what it saves, a part weighs over its own,
and the parts together may plan more than the reader alone would, even
where it would plan nothing. `summed` is how many of the peers' parts
are in them. It is every part a peer answered, but for a sort that keeps
more rows than a reader hands on at a time (8,192): the answer of one is
done when it has its rows, which may be before a part has said what it
took. The reader's own sums in `stats` (`gets`, `bytes`, the waits) stay
the asked reader's: each reader's `/metrics` and `/stats` have its own.

The log names a peer that gave no part, and why, once a minute for each
peer and reason, in words that hold nothing of the question; and it says when
one that was gone is there again. When its peers are found by a name, a reader
says a line when they are
not those there were: how many there are now, which came, which went, and
which addresses it asks for no part and why (itself, not ready, another
release, a clock of another time, not reached).

### What it costs, and what is not known of it

- **One question is at work on every reader.** It takes a place, processors
  and memory on each of them, where without peers it takes them on one. The
  rules of a question hold there, but what they do not hold back is then
  met by every reader at once: rows that a step makes and nothing counts
  ([what can still end a
  reader](sql-endpoint.md#what-a-question-may-take)) can end each reader
  that was asked for a part, where without peers they end one. The two kinds
  known to do so are not asked in parts: an aggregate that keeps the values
  it is given, and a question that is long to plan ([which
  questions](#which-questions)). Where the askers are not all known, readers
  without peers keep what one of them asks to one reader.
- **What a question holds is not all counted, in parts as in one reader.**
  The parts' replies are, and the steps that put them together hold more
  than they count: a grouping of 125 million rows by `trace_id` had the asked
  reader of three hold 2.0 GiB where 1.2 were counted, and one reader alone
  3.2 where 1.6 were. So the aggregates that hold the most so are asked of no
  peer, and for the others `--questions-memory-mib` is to leave that much
  room, with peers and without.
- **Give the readers of a deployment the same settings.** Each holds its
  part to its own (`--max-planning-seconds`, `--questions-memory-mib`,
  `--max-seconds`, `--parts-at-once`); one that allows less
  refuses parts that the asked reader then runs itself.
- **What a peer gives a part is `--parts-threads`,** half as many as it
  answers its own askers with unless it is told. The asked reader works on
  its own part with all of its threads, and an answer is as late as its last
  part: a question that is bound by processors and not by the store gains
  little by few readers of few processors. Of 114 timed questions over a
  billion rows, the 86 that were then asked in parts took 11.8 s in all of one
  reader of five processors, 11.6 s of three such with two threads for
  parts, which is the half, and 9.7 s with five: at the half, three small
  readers gain next to nothing by parts. What the peers' own askers
  pay: beside parts of a question that reads every row, asked without a
  pause, 95 in 100 of a short question's answers came within 4 ms with two
  threads for parts, within 8 ms with five, and within 1 ms with no parts.
  And a crowd: 90 askers of three readers on one machine of 16 processors,
  whose short questions were all made to be asked in parts
  (`--parts-from-mib 0`), had nine tenths of the answers they have without
  peers where parts had half as many threads, and a third where they had as
  many. The half is the default since it costs the readers' own askers the
  least of the two. Give parts more threads where the readers have processors
  to spare and few askers at a time. Rows are dealt evenly among the parts,
  however many threads each is read with: to deal them by the threads that
  each reader gives is likely to be the better mend, and is not made yet.
- **A reader holds more than one version of a table.** Readers follow a
  table each by itself, so while it is written parts are asked at versions a
  little before and after the one a reader holds. It keeps the lists of files
  of up to four such versions of a table, each until no part has been asked
  at it for a minute. One of 190,000 files takes 100 MiB (measured), beside
  the reader's metadata cache and not counted to any question, and the first
  part asked at it waits a tenth of a second while its files are put in the
  order the parts are dealt by; of 2,500 files both are next to nothing.
  Those of all tables together hold `--parts-versions-mib` at the most
  (256), and `siglake_query_versions_for_parts_bytes` says what they hold
  now. A reader without peers keeps none.
- Every reader keeps what it has read for itself. A part may read from the
  store what the asked reader has in memory, and a question asked a second
  time is fast only where each part is read by the reader that read it
  before. The parts are dealt by the readers at hand and by the place of
  each file among the names of the table's files. So they stay where they
  were while the readers do, the question is asked of the same reader and no
  file comes or goes. Asked of another reader, as a Service in front of them
  may have it, the same question is dealt otherwise, since the asked
  reader's own part is always the first; and of a count that the asked
  reader keeps, another reader that is asked has all of those files' indexes
  to read for itself once. And of a table that is being written, a commit
  can move many files to another reader, those named after the one that came
  or went. A reader asks the store for what it has not had of the files that
  come to it. One that comes back to a reader that still keeps what it read
  of it costs no request.

  This was tried with small tables on a local disk and a count that had come
  to ask the store for nothing. With three readers and a table of 16 files
  at rest, asked of the second reader in place of the first, 11 of the files
  were with another reader and the count made 17 requests; where the asked
  reader keeps the count, the second made 24, as many as the first had when
  it was new. Asked once more of either reader, none was made. With two
  readers, after a commit that added one file to 16, 8 of the 16 were the
  other reader's and the count made 10 requests; after a merge that made one
  file of three, in another table of 13, the other ten had all changed
  readers and it made 14. Those for the new file are among them each time.
- **A question of nearly as many groups as rows is slower in parts.** Every
  group a part finds crosses to the asked reader, which puts them all
  together again. `count(distinct body)` over 125 million log records with
  29 million texts among them, on a machine of 16 cores: 1.5 s in one
  reader, and 3.6, 3.1 and 2.9 s in two, three and four parts there. Nor
  is that the shared machine alone: one part of two, with the machine to
  itself, took 3.8 s, and one of four 2.0 s, before anything was put
  together. The same count of `trace_id` (27 million, 16 bytes each) took
  0.5 s in one reader and 0.5 to 0.6 s in parts. A reader does not tell
  such a question from one of few groups. `--parts-from-mib` leaves more
  questions to one reader, these among them.
- Every part plans the question and asks its indexes. A question that its
  indexes answer in a few milliseconds gains nothing by it, and is some
  milliseconds later in parts. `--parts-from-files` keeps on one reader the
  counts of few files that the dictionaries alone tell. Of such a count the
  asked reader then keeps what it read of every file's index
  (`--metadata-cache-mb`, `--dictionary-cache-mb`), where in parts it kept
  that of its own files: how much that is was not measured. The other
  questions go by `--parts-from-mib` alone, which is of the bytes of files
  they may read next to nothing of: the count of two words that seldom meet,
  or of a rare word where the time cuts through a file, is asked in parts
  wherever the files in the question's time come to a gibibyte. A question
  whose time cuts through few files may gain all the same. Two such
  questions, each of one day, took, asked again of the two tables above with
  the same build, these milliseconds (medians of 50 askings of one reader,
  and of eight readers of 75 in the smaller table and of 60 in the larger):

  | log records | files | of that day | the question | one reader | eight | one, `--keep-no-data` | eight, `--keep-no-data` |
  |---|---:|---:|---|---:|---:|---:|---:|
  | a billion | 39 | 5 | the rows of one scope | 31 | 17 | 107 | 94 |
  | a billion | 39 | 5 | a phrase | 15 | 14 | 154 | 84 |
  | ten billion | 585 | 27 | the rows of one scope | 51 | 31 | 268 | 219 |
  | ten billion | 585 | 27 | a phrase | 22 | 12 | 275 | 190 |

- Each reader paces its reads of a table by itself (`--store-mib-per-s`,
  1,200 MiB a second unless told), which suits one reader on a machine
  allowed 15 Gbit/s in bursts. Readers that share one machine share its
  network: give each its share of the rate.
- Most of what is said here was tried with up to five readers on one
  machine, which share its processors and its network. What was asked of
  eight readers on eight machines says so where it stands, here and under
  [which questions](#which-questions). No figure in
  [benchmarks.md](benchmarks.md) is of a question asked in parts: every one
  of them is one reader's.

### Counts by one column

A small count, one that comes to less than `--parts-from-mib` by its own time,
stays with the reader that was asked, and the others are left free for what
else they are asked. That is a choice, and a gain in speed for some of them
alone. Asked again, counts by service and by the minute over one to 64 files of
5 MB, one after another, were sooner so with two readers and with eight; and of
40 counts of the records in the first table below, 35 were with two readers, 23
with four and one with eight, each by more than single starts lay apart. The
first time they were asked it was the other way: 35 of the 40 were later so
with two readers, 33 with four and 34 with eight. In parts many would be
answered sooner, with eight readers some in about a quarter of the time, and
each would take some of every reader's time for it. What askers of other
questions gain at the other readers was not measured; what they pay beside the
parts of a large question
[was](#what-it-costs-and-what-is-not-known-of-it). Through 1.0.5 a count by
one column or by a stretch of time was asked in parts wherever its table came
to `--parts-from-mib`, though its time took one small file. Now one that comes
to less by its own time is the asked reader's own ([which those
are](#which-questions)).

What it costs is that some of these counts take longer: over many files, the
more so the more readers there are. Over files that no merge has touched yet
it was up to twice as long as in parts with four readers and up to nearly four
times with eight, on one machine. With two readers it was hardly longer when
asked again, and up to one and a half times as long the first time; over a few
large files, as merges leave them, up to 1.7 times the first time. Files are
dealt evenly among the parts and a peer gives a part half its threads
(`--parts-threads`), so where the work lies in many files two readers asked
again are hardly sooner than one, four are up to twice and eight up to nearly
four times as fast. That is what such a count does without by staying with one
reader:

| a count of 30 million rows, by the files in its time | two readers of 8 threads, first | again | four of 4 threads, first | again | eight of 2 threads, first | again |
|---|---:|---:|---:|---:|---:|---:|
| the last twenty minutes, by the minute: 11 files | 6.9 / 7.1 | 3.7 / 5.4 | 7.7 / 8.3 | 4.4 / 5.5 | 9.0 / 8.6 | 6.1 / 6.6 |
| an hour, by the minute: 369 files | 107 / 70 | 42 / 60 | 107 / 64 | 77 / 58 | 173 / 63 | 148 / 59 |
| ten hours, by the minute: 459 files | 139 / 93 | 65 / 63 | 148 / 86 | 123 / 65 | 266 / 85 | 238 / 65 |
| ten hours, by service: 459 files | 155 / 123 | 93 / 91 | 215 / 119 | 175 / 94 | 371 / 119 | 337 / 95 |
| ten hours, by scope: 459 files | 174 / 135 | 101 / 98 | 236 / 128 | 195 / 101 | 417 / 126 | 377 / 102 |
| merged: an hour, by the minute: 5 files | 82 / 48 | 42 / 59 | 82 / 82 | 76 / 87 | 151 / 152 | 145 / 151 |
| merged: ten hours, by the minute: 6 files | 110 / 69 | 62 / 86 | 125 / 111 | 119 / 134 | 236 / 208 | 237 / 208 |
| merged: a day, by service: 6 files | 134 / 94 | 103 / 131 | 198 / 163 | 192 / 194 | 372 / 291 | 366 / 295 |
| merged: forty hours, by scope: 6 files | 184 / 143 | 158 / 208 | 320 / 252 | 309 / 335 | 613 / 480 | 599 / 480 |

In each cell is what the asked reader alone took, as it does now, and then
what the same readers took in parts: medians in milliseconds, by the asker's
clock, of fifteen starts of the readers, the first asking after each and the
three that follow it. The rows are made-up log records of 65 hours, sent
through ingest twice: once with its merges held off, which left 471 files, most
of 3 to 4 MB and spanning many hours each, and once with them as they are by
default, which left 6 files, three of them of over 400 MB. All of a table's
readers shared one machine of 16 processors, with the table on its own disk,
at rest, and one question was asked at a time. So the figures do not say what a
network adds to a part, how much sooner a large part is on a machine of its
own, nor how long a first asking waits for a store's requests, which one
reader then makes alone: a first asking here waits for a local disk. More than
eight readers were not tried.

What such a count loses goes by how many readers there are, and hardly by how
many threads each has. What it takes goes by the threads of the reader that is
asked. On another such machine, over 466 files that no merge had touched, a day
by the minute took one reader of two threads 200 to 202 ms asked again; in
parts it took 190 with two such readers, 100 with four and 73 with eight. Of
four threads, one reader took 109 ms, two in parts 103 and four 55; of eight,
one took 58 and two in parts 56.

Of a few large files, as merges leave them, it goes by the table. In the one
above, eight readers of two threads were sooner in parts from four hours on.
On that other machine, of 30 million such records merged to 7 files, one
reader of two threads was sooner than eight in parts over four hours and ten,
by the minute 62 ms for 85 and 80 for 107 asked again, and level over a day,
183 for 175. With four readers of four threads the one was the later over four
hours and ten, 37 ms for 25 and 47 for 38, and the sooner over a day, 101 for
125, each asked again; the first time it took 43 ms for 28 over the four.

Files of other kinds, by medians of seven starts on the first of those
machines. A small file is one of 5 MB and 6,000 rows, a large one of 61 MB
and eight million; the 64 small files lie one after another, and the 128
eight beside one another, as eight writers make them. Of a file that the time
cuts, rows are read, where of a whole one its index tells the count:

| the count | files in its time | of them cut | two readers of 8 threads, first | again | eight of 2 threads, first | again |
|---|---:|---:|---:|---:|---:|---:|
| by service | 1 small | 0 | 1.8 / 3.3 | 1.3 / 2.4 | 1.8 / 4.1 | 1.3 / 3.1 |
| by service | 64 small | 2 | 6.6 / 9.5 | 2.8 / 4.2 | 6.6 / 7.7 | 3.6 / 4.9 |
| by service | 128 small | 16 | 11.9 / 15.3 | 5.7 / 6.8 | 17.8 / 11.0 | 11.8 / 7.5 |
| by service | 16 large | 0 | 5.5 / 6.9 | 1.6 / 3.0 | 8.8 / 6.8 | 1.8 / 3.4 |
| by one of 2,000 scopes | 16 large | 0 | 14.2 / 14.4 | 10.5 / 13.5 | 31.3 / 16.7 | 24.6 / 13.7 |
| by service | 4 large | 2 | 45.4 / 44.4 | 40.7 / 41.5 | 171.5 / 126.6 | 147.5 / 143.4 |
| by service | 16 large | 2 | 46.9 / 45.3 | 41.3 / 40.5 | 178.1 / 241.2 | 147.9 / 237.7 |
| by one of 2,000 scopes | 16 large | 2 | 62.6 / 57.0 | 65.9 / 53.7 | 225.7 / 291.7 | 193.5 / 288.8 |

**A question over such a count** that does not use the column it counts by is
the asked reader's own in any case, as how many services have more than a
hundred rows (`select count(*) from (select service_name, count(*) as n from
acme.logs ... group by 1 having count(*) > 100) as g`). But every peer is
asked for a part of it before that is found, and has begun when it is let go.
Through 1.0.5 that was so wherever the table came to `--parts-from-mib`; now
it is so only of one that comes to as much by its own time, and one that names
no time comes to the whole table. One that comes to less is kept from the
start, and says `"one_reader": "reads_little"` where the others say `"kind"`.
Of 120 cases of that, over the tables of both lists above and by two, four and
eight readers, it made fewer requests the first time in 83 and more in none:
38,661 in all where there were 58,423. None was later by more than a tenth and
a millisecond, and 65 were sooner by that, first and again. Over the ten hours
in 459 files such a question by service took two readers of eight threads 94 ms
asked again where it had taken 145, four of four threads 175 for 224, and eight
of two threads 340 for 381.

**Many askers at one reader.** Eight askers at once, each asking one such
count after another for half a minute, were answered so many by two readers
of eight threads (medians of three times, the asked reader alone and then in
parts):

| the askers | files of the table | answered | one in a hundred took as long or longer, ms | slowest, ms |
|---|---|---:|---:|---:|
| all eight at one reader | small | 90,782 / 59,584 | 5 / 7 | 7 / 9 |
| all eight at one reader | large | 1,355 / 1,657 | 441 / 322 | 584 / 423 |
| four at each of the two | small | 100,185 / 59,114 | 4 / 6 | 8 / 9 |
| four at each of the two | large | 2,523 / 2,532 | 241 / 209 | 309 / 267 |

More readers than two were not tried so.

**Which reader has the work.** Where all ask one reader, the others do
nothing for such a count that it keeps. A Service, like any balancer of
connections, spreads connections and not requests, and a reader does not end
one that is kept: so a program that keeps one connection to the readers has
all its counts from one of them. Of two readers behind something that hands
each new connection to the next, one answered all 180 counts that came over
one kept connection in six minutes, and of twenty that came over a connection
each, ten and ten. At each reader's `/metrics`, `siglake_query_questions` less
`siglake_query_parts_for_peers` is how many of the askers' questions ended
there. And each reader that is asked reads for itself, once, what the count
needs: four readers asked in turn for the same ten hours by service, of 466
files on a local disk, made 3,672 requests for them, and 2,298 in parts. It
then keeps all of that, where in parts it keeps its own files' share; how much
that is was not measured.

**To have the speed instead**, where the tables above have parts the sooner,
set `--parts-from-mib` lower than what the count comes to, which is the part of
each file that lies in its time. The counts that lose the most come to little:
in the first table above an hour over 369 files that no merge has touched comes
to 31 MiB and ten hours over 459 to 299, where the one by scope over 16 large
files comes to 933. An example, and not a
number to set: on the other machine, at 200, ten hours by the minute over its
466 files went in parts, and took eight readers of two threads 38 ms asked
again, as it takes them in parts, where one of them had taken 89. At the same
200 the same ten hours of its merged table stayed with one reader: the number
is a table's own.

The number holds for every other question as well: at 200 each that is
forecast to read 200 MiB or more is asked of every reader, if it can be and
`--parts-from-files` does not leave it to the asked one. So no number brings
back what 1.0.5 did with these counts and leaves the rest as they are. 0 asks
every question in parts that can be, however small, but for those that
`--parts-from-files` leaves to the asked reader. What that costs askers of
short questions was tried once, before `--parts-from-files` left some to one
reader: 90 of them, at three readers on one machine and with the threads for
parts that are the default, had nine tenths of the answers they have without
peers ([what it costs](#what-it-costs-and-what-is-not-known-of-it)).

**What cannot be seen yet.** No answer and nothing at `/metrics` says what a
count comes to. An answer's `stats` say `"one_reader": "reads_little"` where a
count was kept, as of any other question kept for coming to less than the
number, and `parts` where it was asked in parts. `/metrics` counts those asked
in parts (`siglake_query_questions_in_parts`), which are fewer than before this
rule, and not those that were kept, or why.

## What to watch

Every role answers `GET /metrics` (Prometheus text), `/stats` (JSON) and
`/healthz`, which says that the process is alive, and says no of a reader that
is to be started again ([questions left at work](#questions-left-at-work)).
The server and the reader answer `/readyz`: a reader says it is ready once it
has read its tables' lists of files, and with a catalog once the catalog has
answered; a server of several tables once the catalog has answered and the
tables an earlier run left rows of in its log are open. Either goes on saying
so when the catalog goes away later. A reader whose `/healthz` says no is not
ready either. A compactor answers only where it is told to listen
(`--listen`). A reader answers these on two threads of its own, on which no
question runs: a question that has every processor does not keep `/readyz`
waiting, and Kubernetes does not take a reader out for one asker's question.

- **Ingest** grows with processor use: at full rate every processor of a
  server is at work. Per table, `siglake_table_requests`,
  `siglake_table_records_in`, `siglake_table_bytes_in` and
  `siglake_table_wire_bytes_in`, labelled by workspace and table, and
  what was mended inside the table's records
  (`siglake_table_repaired_text`, `siglake_table_repaired_cut`,
  `siglake_table_repaired_ids`).
  `siglake_uncommitted_log_bytes` is how much of the log is behind rows
  stored and not yet committed, of `siglake_uncommitted_log_limit_bytes` it
  may be: a few commits' worth while all is well, and rising for as long as
  commits cannot be made. `siglake_commits_waited_for_log` counts the
  commits that waited for the log to hold the last request of their rows
  (nothing is committed that the log does not hold), and
  `siglake_wal_files_let_go_late` the segments whose rows were committed
  while the log's writer had their files open still, which it then lets
  go of itself: none of either while the log's disk keeps up.
  `siglake_wal_damaged_kept_bytes` is above nothing for as long as a
  damaged file of the log, which a start kept and went on from, is there
  to be looked at, and `siglake_wal_damaged_files` counts the files found
  damaged since the server started, at its start and where a table's log
  is read later, also where one could not be kept, and also the log of a
  table that a server told `--wal-stop-at-damage` does not open ("A log
  that is damaged").
  `siglake_refused_full` counts the requests told
  to send again because the server had no room for them in time: none
  while all is well. `siglake_tables_refused_by_store` is how many tables
  have files that the store does not take, which is none unless something is
  wrong with a table's place in it, and `siglake_refused_store` counts the
  requests told to send again for that ("When the store fails").
  `siglake_refused_behind` counts those told so because too many rows of their
  table wait for merges, on a server that was told how many may ("Is my server
  keeping up").
  `siglake_memory_short` is 1 while the process holds what
  `--ingest-memory-mb` allows it, or nearly, and
  `siglake_memory_given_back` counts how often the allocator was asked for
  what it keeps because of that; `siglake_batches_cut_by_memory` counts the
  batches that ended sooner for it, `siglake_batches_waiting` those that
  wait to be written, and `siglake_batches_waited_ns` for how long they
  have. `siglake_request_wait_max_ns` is the longest a request
  the server took had waited for room. `siglake_partial_success` counts
  the requests whose answer told their sender what had been mended in its
  earlier ones ([the answer](otlp-endpoint.md#the-answer)).
  `siglake_sent_twice` counts the requests that were sent again and not
  taken again, and `siglake_sent_twice_rows` their rows: a few after a
  server was killed or an answer lost, and many where a sender sends the
  same bytes on purpose and gives them no `Idempotency-Key`.
  `siglake_requests_remembered` is how many requests the server knows, and
  `siglake_requests_forgotten_early` how many it forgot sooner than
  `--remember-requests` for room: none unless more arrive in a stretch than
  `--remember-requests-most`.
  `siglake_refused_limit` counts the
  requests told to send again because their workspace had sent what it
  may, and `siglake_workspace_refused_limit` the same for each workspace:
  see "What a workspace may send".
- **Compaction**: `siglake_old_rows_waiting`, the rows of merges and folds
  that are due and have no place: not begun, or begun and waiting for one of
  the places a process's tables share; and `siglake_old_rows_failed`, those of
  merges and folds that failed and have not gone through since, unless they are
  due again and among the first. A fold that has its place and waits
  for its part of the room is not among them, and is one of
  `siglake_folds_waiting_for_room` ("Rows that come late"). A
  number that stays above nothing says there are too few compactors, or that
  folds wait for one another's room; and `siglake_tables_behind`, the tables
  that have not caught up for five minutes, is the one to be told of ([Is my
  server keeping up](#is-my-server-keeping-up)). `siglake_folds`, `siglake_fold_rows` and
  `siglake_fold_files` count late rows folded into their days, and
  `siglake_folds_left` and `siglake_fold_rows_left` those that are not folded
  because they are too much with every value written out ("Rows that come
  late"): since the server started, each fold once.
  `siglake_merges_refused_for_positions` counts no failure: a merge refused
  before its work for what one word's positions would come to in its file,
  after which its table's merges are held to fewer bytes
  (`siglake_merge_tables_bound_for_positions` tables, to
  `siglake_merge_bound_for_positions_bytes`, which is the tables' bounds
  added up and no one table's where there are several; see "Settings that
  matter"). A merge refused so within 1 GiB, the least a table is held to,
  is a failure and is counted with the failures.
  `siglake_merges_in_flight` and `siglake_old_merges_in_flight` are the merges
  begun, of fresh files and of old ones, and both count those that wait for one
  of the places there are (`--merge-jobs`, and `--merge-old-jobs` for those
  of old files): more than there are places says only that merges are due.
  Nothing counts those that have a place. And
  `siglake_merges_waiting_after_failure` those that failed and wait to be made
  again: above nothing for long, a merge is failing every time, and the log
  says which and for what. A server's table is at rest, its files no longer
  changing, when those and `siglake_old_rows_waiting` are nothing and stay so:
  a server begins the merges of what a quiet table has waiting only once it has
  had no rows to commit for `--merge-quiet-secs` (30; `siglake_merge_quiet_ms`
  says what a server has), at the next of its looks at the table, which come a
  commit interval apart, and after a merge has ended it looks once more.
  Whoever stops a server to read the table it leaves waits for that, not for
  the last commit.
- **Damaged lists of files**: `siglake_file_lists_passed_over`, and of a
  reader `siglake_query_file_lists_passed_over`, count the times a list of a
  table's files was there and could not be read, did not count the rows it
  says, or, having no sum, did not say what the manifest it is of says and
  what the store bears out, and the manifests were read in its place. The
  log says which list of which table, once a minute at the most, and
  `siglake upkeep` prints how many it met (`lists_passed_over`). Nothing is
  wrong with the answers. Where it is the manifest that is damaged, or the
  store does not tell which of the two is, a line of the log says that of
  the manifest, and the list is gone by. The newest version's list is written
  again by the table's next commit or its keeper's next look over the store,
  and so is a list beside a gathered manifest; an earlier version's stays as
  it is until the version is retired. A count above nothing says that
  something the store holds is not what was put there. A server and a
  compactor count here too what the next point is of.
- **A damaged manifest**: `the manifest … is damaged, and is left out when
  others are gathered` in the log of what keeps a table, at each gathering
  ([A table's metadata as it ages](#a-tables-metadata-as-it-ages)), with
  the file it says something else of than the table's own list, and what.
  Questions, merges and retention go by the list, which has a sum. Another
  program that reads the table as Iceberg goes by the manifest, and so does
  a reader told `--no-file-list`. Put the manifest back from a copy, under
  the name it had, and the next gathering takes it. No command writes it
  again: `siglake file-list` writes the list. Without a copy it can be
  left: the table's other commits are gathered without it, it costs what
  one manifest more does, and it goes when retention or a merge takes its
  files. A gathered manifest that is damaged so keeps its files that are
  past retention until it is put back. The table's list is then all that
  has it right: do not take away a `metadata/v….files.json.zst`, or a
  `…-g0.files.json.zst` beside a gathered manifest, of such a table.
- **Upkeep that deletes nothing**: `siglake_upkeep_failures` that rises at
  every look, with one of these in the log. No row is lost by its stopping
  and no question fails for that, but old versions and their files stay in
  the store until it is seen to. `siglake upkeep` prints the same words as
  `error`, and ends with status 0 all the same: a job that goes by the status
  alone does not see it. (Where it cannot open the table it ends with 1.)
  - `version … names …, which is not in the store`, or `names objects that
    are not in the store`, or `of … bytes, which is … in the store`, or
    `names … twice`: the table is damaged, a file it holds or the object
    that names the file. Upkeep deletes what no version
    names, so before it deletes anything it holds the versions it goes by
    against a listing of the store, and by one that names what is not there
    it deletes nothing. If the file was lost, put it back from a copy: every
    question that needs it fails until then. If the version named is not the
    table's newest, the table itself is whole, and upkeep goes on once the
    metadata of that version and of
    those before it (`metadata/v….metadata.json`, or
    `metadata/<version>-….metadata.json` of a table in a catalog) is taken
    away by hand. Do not go by the version the table is at when you read
    the line: upkeep may have named the one that was the newest at its
    look, and the table has gone on since. `siglake upkeep --dry-run`
    prints `newest_version` beside the `error` of the same look. Where the
    two are one version, take nothing away. What the versions taken away
    alone named is deleted later, as files that no version names, once it
    is a day older than the oldest version kept (`--upkeep-orphan-secs`;
    by `siglake upkeep` only with `--orphan-secs`). There is no
    command yet that takes a file that is lost for good out of a table.

    From 1.0.5 upkeep does this by itself for a table in a catalog where the
    version named is not the newest and it is its manifest list that is gone:
    up to 1.0.4 the program could delete one. The log says it once for each
    such version, and `siglake_upkeep_versions_without_a_list` counts it. If
    that rises for a table that no release before 1.0.5 has written to, the
    store has lost something, or two programs kept the table at the same
    time: look there.

    It does not where the version `added … rows`: its line says so. If the
    catalog was asked through a copy that lags (1.0.4 in the changelog, "Not
    in it yet"), the two files that the entry there has copied make that
    version whole, and its rows are in the table once: look for them first.
    Otherwise those rows are most likely in the table twice, and stay so, also
    where the server that wrote them had a log, if it was of 1.0.0 or 1.0.1.
    Taking the metadata away by hand lets upkeep go on, and loses no row. It
    may take a file from under a version that is not the newest and is still
    kept: a reader that is at that version fails until it follows the table to
    the newest.

    And it stops as before where only the aggregates of a version are gone
    (`names metadata/agg-…`), and in a table without a catalog. A table that a
    server with `--no-wal` wrote to up to 1.0.4 may not be whole whichever
    version is named: its rows can be in it twice, or it can no longer be
    read (1.0.4 in the changelog, "Not in it yet").
  - `… names …, which is outside the table`: the same, of a
    changed name. What gathers a table's manifests refuses such a name too,
    so that it is written into no new list.
  - `metadata/v….metadata.json of the table at … is not in the store, and
    the table was at version …`: the next point.
- **A server that stops at another record of its log**: `commit failed: version
  … of the table at … bears another record of the log … than the last that this
  server found there or wrote`. Each commit of rows leaves a record in the table
  under its log's name ([The name of a log](#the-name-of-a-log)), and the server
  found one there that it had not read as it started and has not written since.
  It puts none of that commit's rows in the table: they are in its log. It waits
  six seconds at the most for the commits of its other tables that are on their
  way, and ends with status 1, with all its tables. The line gives the time of
  both records and says whose the one found most likely is, by the clocks of the
  machines that wrote them:
  - *A server that was killed, whose commit was made late.* Start it again,
    where nothing does so by itself. It comes once, or once for each of
    several tables, and every row is in the table once.
  - *Another server that is running under this log's name*, as on a copied
    volume, or from an image that was made with a log in it. **Do not start it
    again while the other runs.** Find the servers whose logs have the same name
    in their file `log-name`, stop them all, and give each a log of its own
    before they run again: "A log's directory is for one server" under [The name
    of a log](#the-name-of-a-log) says how, and what else has to be seen to.
  - *It is the older of the two*: the table was set back, or the catalog was
    asked in a copy of its database that lags. See to it as under [When the
    catalog's database is put back](#when-the-catalogs-database-is-put-back),
    and let `SIGLAKE_CATALOG` name the database that takes the writes.

  With `--wal-stop-at-another-record=false` the server goes on in place of
  stopping, and **rows may be in the table twice**, as in every release before
  1.0.5. That is for two servers that are found to run under one log's name,
  until one of them has a log of its own, or for a catalog's address that
  cannot be put right at once. The log says `rows may be in the table twice:
  …` then, at once and once a minute while it lasts, and
  `siglake_commits_past_another_record` counts each such commit. Take the
  setting out again after that.

  A supervisor has to start the server again after a status that is not 0: of
  systemd `Restart=on-failure` and `always` do, and `on-abnormal` and `on-abort`
  do not.
- **A commit of which it is not known whether it was made**:
  `siglake_commits_in_doubt`, and `siglake_rows_in_doubt` for the rows of a
  server with `--no-wal`, which are in the table or are lost ("One program cut
  off while the others commit" under [When the catalog is
  away](#when-the-catalog-is-away)). Both stay at nothing in ordinary work.
- **A catalog that something else has locked**:
  `siglake_catalog_locks_waited_out`, and of a reader
  `siglake_query_catalog_locks_waited_out`, count what waited for a lock in the
  catalog's database for as long as it may and was ended there. It is asked
  again. They stay where they are in ordinary work: if they rise, another
  session holds a lock there ("A database that has something locked" under
  [When the catalog is away](#when-the-catalog-is-away)).
- **A catalog that names an earlier version** of a table than a program has:
  `siglake_tables_set_back` is how many of its tables are so now, and
  `siglake_catalog_set_backs` how often it came to that. Nothing is committed to
  them until it is over. A table that was made anew while the program had the
  old one is counted here too, and its line says that the catalog `names another
  table under the name`. Put an alert on the first: what to do is under [When
  the catalog's database is put back](#when-the-catalogs-database-is-put-back).
  Both count only a table that the program has open: a server of several tables
  that finds it so as it opens the table for a request, as after a start,
  answers requests for it 503 and says `the table … is not opened, and requests
  for it are answered 503: the catalog at … names version … of the table …, and
  version … was made`.
- **A catalog that no longer has a table**: a server at work ends with status 1,
  with all its tables, at its next commit to that one (`commit failed: the
  catalog at … no longer has the table …`), and a server's start is refused
  (`the catalog at … has no table …, and the files of one lie at …`), but for a
  server of several tables that has none of the table's rows in its log, which
  starts, and answers requests for it 503 and says the same. No figure here is
  of it alone: `siglake_tables_set_back` does not count it, and
  `siglake_upkeep_failures` rises as for any look of upkeep that fails; what to
  do is under "No row" in [When the catalog's database is put
  back](#when-the-catalogs-database-is-put-back).
- **A merge that names an index**: `siglake_merge_failures` that rises with
  `read the index …` or `the index … says that it holds the values of …` in
  the log, the same one at each try. What the store holds of that index is
  not what was put there. No row is lost, and the table's other merges go
  on; the files of this one stay small, and a question that needs what is
  damaged is refused by the same name. Put the index back from a copy: its
  name is never used for anything else. There is no command that builds one
  file's index again from its rows.
- **A question that fails by a file.** `a question failed, by no fault of
  its own: … cannot be read: …` in a reader's log, with the file's name in
  the words the asker was told (500): a page or a footer of that file is not
  what was put there. Every question that needs it fails and every other is
  answered. Put the file back from a copy. The same words are said once a
  minute at the most, and what is said is no more than fifty kinds in that
  time.
- **A table whose newest metadata is lost.** A table kept by its own
  directory says in two more places which version it is at: its hint
  (`metadata/version-hint.text`) and the name of its newest list of files.
  Where either names a later version than any whose metadata is there, that
  file is lost, and every program says so by its name: a server does not
  start on the table, or tries its commits again every half second with the
  rows in its log, and a merge, `siglake upkeep` and `siglake retention` end.
  Gone on from the version before, the rows committed since would be out of
  the table and their files deleted a day later. A reader answers for the
  lost version by its list of files, or, where that is gone too, refuses.
  Put the file back, from a copy or from an earlier state of the bucket
  where it keeps those. Only if there is none: `siglake file-list --table …
  --go-on-from <version>`, with the newest version that is left, and with the
  table's `--shape` and `--partition` where it is not one of logs in one piece:
  the words name each. That takes away the hint and the lists of what came
  after and writes both for that version; of a table of another kind than it is
  told, it takes nothing away. The rows committed since are then not in the
  table, and upkeep deletes their files once they are a day older than the
  oldest version kept. Start readers of the table again after it. A server of
  the table still answers for the requests of those rows as taken for up to
  twenty minutes ([Requests sent again](#requests-sent-again)): before they are
  sent again, stop it and delete the directory `seen` in its log directory. A
  table in a catalog has no such state: the catalog says which file is its
  newest, and whoever wants a file that is not there fails by its name. Where
  the catalog's own database was put back, it names an older file that is
  there, or no table, and the table's programs say so ([When the catalog's
  database is put back](#when-the-catalogs-database-is-put-back)).
- **The versions of a table without a catalog**:
  `siglake_looks_lost_after_put` counts the commits after which the
  version they began from was not in the store as it had been, and
  `siglake_looks_lost_after_walk` the looks for other writers' commits
  that found the same. `siglake_versions_taken_back` counts the versions
  a writer took away again, having put them at a name upkeep had freed,
  and `siglake_versions_listed` the listings of a table's versions made
  to find its newest. All four stay at nothing while versions are kept
  for longer than any writer of the table goes without a commit or a
  look. A writer left silent for longer looks before its next commit,
  and counts one look after a walk and one listing, with one line in its
  log (`version … which this handle had, is not in the store as it was:
  the newest version is found by a listing`); one silent for less than a
  minute, where versions are kept for less, counts a look after a put, a
  version taken back and a second listing as well. Counts that rise
  steadily say a writer is behind the table's upkeep at every commit:
  one that is stopped and started by turns, or versions kept for too
  short a time. Where versions are kept for seconds or for no time,
  looks after a put, looks after a walk and listings rise in ordinary
  work, each such commit looked for in the table's newest version;
  `siglake_versions_taken_back` is the one that says a put was made at a
  freed name (it rises by one as well where a writer found its version
  gone and none above it, taken by another hand, though nothing was left
  to take). A server that ends with `commit failed: version … was put
  for this commit and is not the table's newest …` in its log found a
  commit of its rows put at a freed name and, as far as the table says,
  not in the table: start it again, and it commits those rows from its
  log, but for an older writer beside. Where one ends so more than once,
  look at how long versions are kept against how long its commits are
  held up, at the table's time against its writers' clocks, and for an
  upkeep of 1.0.0 or 1.0.1 beside; and at what may take its log's entry
  out of the table, a server of 1.0.0 or 1.0.1 beside, a server whose
  clock runs thirty days ahead, or a second server under its log's name.
  A version that is not of the table's line, left by a writer that
  stopped between its put and its look, by one whose commit was believed
  made, or by one of 1.0.0 or 1.0.1, shows as a gap in the names of
  `metadata/v*.metadata.json`, or lies right under the table's oldest
  version and is not the version that one says it was made from.
  `siglake_upkeep_versions_apart`, among the figures of the program that
  keeps the table, says how many there were at upkeep's last look
  (`versions_apart` in what `siglake upkeep` prints): a program that has
  stopped keeping a table says what it last saw there until it is
  started again. Upkeep says them in its log at each look, and leaves
  them, and the files only they name, where they are. From the look at
  which it counts one, and while one lies in the table, upkeep does not
  look for files no version names, and says so at each look; a run of
  them that an older writer is still making right under the table's line
  is counted once it is older than versions are kept. That is no
  failure, and `siglake_upkeep_failures` does not rise by it: the gauge
  is what says that what failed uploads and merges leave behind is not
  being cleared. "A version apart" under 1.0.2 in the changelog says
  what the rows in its files are and what there is to do.
- **What a reader refused for its origin or for the name it asked
  under**: `siglake_query_requests_refused` by why, `origin` or `name`,
  on a reader without tokens, and `name` alone on one with tokens that
  was told of a name
  ([what a web page is refused](#what-a-web-page-is-refused)). A count
  that rises is a page that tried, or a dashboard, a proxy or a name of
  your own that is to be listed (`--allow`): the reply's words say
  which origin or name.
- **The protocol for agents, on a reader**:
  `siglake_query_mcp_requests` by era, method and outcome,
  `siglake_query_mcp_refused` by why, and
  `siglake_query_mcp_answers_on_their_way` beside its `_limit`
  ([mcp.md](mcp.md#what-to-watch)). The calls that read rows are
  questions, and are in the counts below.
- **Query**: `siglake_query_questions_under_way`, and beside it
  `siglake_query_questions_out_of_time`, `_out_of_memory`, `_refused` and
  `_failed`, `siglake_query_questions_memory_bytes`, and the histogram
  `siglake_query_question_seconds`. Of what its questions hold,
  `siglake_query_questions_memory_returning_bytes` is on its way back from
  questions it has let go of; `siglake_query_questions_memory_replies_waited`
  and `_waited_s` count the replies that waited for that, each under way
  and in its place among the questions answered at once while it waits,
  and the questions begun again for a table that had moved on that waited
  so before they began again; and
  `siglake_query_questions_memory_not_back` the questions that held memory
  still 30 s after the reader let go of them. A reply waits for what its
  question holds and for the steps of its plan that are there still,
  which may yet take memory; it does not wait for a task of the plan
  of which no step is registered when the others have ended. On a
  reader with a most such a task takes nothing: what its steps ask for
  is refused, and every step asks first. On a reader with no most, the
  join of two sorted sides built so late takes without asking the room
  of its keys as it writes its rows out, and of each whole batch as it
  reads it back to give them; and a nested loop join that the mark of
  the reader's whole memory had turned to a temporary file before the
  let-go takes without asking as it reads that back. That, and whatever
  a step takes after its reply has stopped waiting for it, shows in
  `siglake_query_questions_memory_returning_bytes` for as long as the
  reader keeps count of the question: 30 s from the let-go, and past
  that while the question holds something or a step of it is registered.
  Past that count is only a step built later still, more than 30 s
  after the let-go and after a look that found the question holding
  nothing and no step of it registered: what that takes is in what the
  questions hold and in no count of what is on its way back. A question
  is counted in `_not_back` the first time it is seen held 30 s or more
  after the let-go. On a reader with a most, what is on its way back is
  counted within the most, but for one batch of each sort: a sort
  refused room with sorted rows in hand counts one batch of them without
  asking before it turns to a temporary file, which it may not write on
  such a reader, so it ends there, and for that moment the questions are
  counted to hold more than the most by that batch, and by a batch for
  each sort where several are refused together. A
  question asked while memory is on its way back may be given up for it
  ([what a question may take](sql-endpoint.md#what-a-question-may-take)).
  For its memory:
  `siglake_query_scans_memory_bytes` beside `_limit_bytes` and
  `_peak_bytes`, `siglake_query_scans_waited_row_groups` and `_waited_s`
  (row groups that waited for room), `siglake_query_scans_waiting_row_groups`
  and `siglake_query_scans_memory_free_bytes` (those that wait now, and the
  room no row group has been given), `siglake_query_scans_eased_row_groups`
  and `_eased_s` (those that waited for the reader to hold less than
  `siglake_query_memory_high_bytes`), and
  `siglake_query_memory_full_refusals` (times a question asked for more
  past `siglake_query_memory_full_bytes`), with
  `siglake_query_memory_full_given_up` (questions given up there for holding
  the most), `siglake_query_memory_full_let_go` (times what the reader
  keeps was let go of for it) and `siglake_query_memory_steps_refused`
  (times a step was refused what it was about to make).
  `siglake_query_memory_waiting` questions wait for memory that others hold,
  `siglake_query_memory_waited` have, and one was begun again
  `siglake_query_memory_begun_again` times. A reader whose scans wait for
  long, or that gives questions up for memory, wants more memory or more
  readers beside it. Of a reader that finds its tables through the catalog
  `siglake_query_tables_kept` is how many of those it keeps now,
  `siglake_query_tables_kept_limit` the most it does once no question holds
  more (`--tables-kept`), and `siglake_query_tables_let_go` how many times it
  let go of one; `siglake_query_tables_kept_bytes` is what is counted of what
  they hold of themselves (not what is kept of the gathered manifests read for
  them) and `siglake_query_tables_kept_bytes_limit` the most it may be
  (`--tables-kept-mib`).

### Is my server keeping up

A request that is acknowledged is in the server's log. Three kinds of work
come after it, and each has a figure that says whether the server keeps up
with it:

| what is behind | what to watch | what it means |
|---|---|---|
| Rows that cannot be asked about yet: in the log, and in no commit | `siglake_uncommitted_log_bytes`, of `siglake_uncommitted_log_limit_bytes`; `siglake_refused_full` | A few commits' worth is a server that keeps up. One that rises is a store or a catalog that does not answer. This is on the server's own disk, and it is bounded: past the limit requests wait, and are then told to send again (`--max-uncommitted-mb`). |
| Fresh files not yet put together | `siglake_merges_in_flight` | Some all through a load. They end soon after it does; ones that go on and grow in number say that the server has too few processors for its rows. |
| Files of days long past not yet merged into larger ones, and late rows not yet folded into their days | `siglake_old_rows_waiting`, `siglake_tables_behind` | Below. |

The third is put off while rows come: it is done with what the ingest leaves of
the machine, and a server that takes rows as fast as it can leaves little. Then
more of it comes due every second than is done, until `--merge-old-behind-rows`
rows (500,000,000) wait. From there on the server **catches up before it takes
more**: those merges and folds have as many places as `--merge-old-jobs` (4),
no more than half of the processors, whether any is idle or not, until a tenth
as many rows wait. (On fewer than four processors that is one place, as it has
at any time. So it is where `--merge-jobs` is 1 and the process may use less
than 5.3 GiB of memory, as it is there unless it is told, and the merges of
fresh files take turns at that place too. And at any time the merges of old
files and folds beyond the first begin only while they need no more than a
quarter of the memory together.) The ingest has less of the machine meanwhile,
and its senders are slowed down as by any server that is at work with all it
has: by a tenth or a little more while it lasts, and by 4% over ten billion
rows sent without a pause, whose table was then at rest 4.3 to 4.4 minutes
after its last commit, where 1.0.3 took three quarters of an hour.
`siglake_old_merges_catching_up` is 1 while it lasts, which under a full load
is some third of the time and nothing to be told of.

A server whose processors are too few for the rows it is sent, or that was told
`--merge-old-behind-rows 0`, falls behind all the same, and puts off more for
as long as the rows come. It can be told how much it may
(`--merge-old-refuse-rows`, 0 unless it is given, for no such number): where as
many rows of a table wait and have not come down for ten minutes
(`--merge-old-refuse-after-secs`), **it takes no more of that table's rows
until they do**, and so takes them as fast as it can do all of its work. They
come down where a merge leaves fewer yet to be merged, those at work among
them, than at any time since as many wait. Before you give it, know what it
does:

- It is for days and weeks of more rows than the server can merge, and for
  senders that can wait as long as that takes. A request for such a table waits
  for four seconds (`--max-wait-secs`, and as long where that is 0) and is then
  answered 429 with `Retry-After: 5`, over gRPC `UNAVAILABLE`, with nothing of
  it taken. **A sender that gives up after a time of its own, or holds so many
  requests and no more, drops what it has when the refusal lasts longer**: look
  at what yours does before you count on it. The OpenTelemetry Collector's
  exporters give a batch up after 300 seconds unless they are told otherwise
  (`max_elapsed_time` under `retry_on_failure`; 0 there is never), and keep as
  many requests meanwhile as `queue_size` under `sending_queue` says.
- **A refusal lasts until all that came in those ten minutes beyond what was
  merged has been merged, or fewer rows wait than the setting.** A merge that
  ends does not lift it by itself, and what is at work is yet to be merged,
  though it no longer waits. How long that is goes by what the server merges
  once it takes no more rows of the table, and by how much more came than was
  merged: the table below. Fewer seconds are more refusals and shorter ones, for
  the same part of the time. So give fewer where your senders cannot be made to
  wait for minutes, though more than one merge of old files or one fold takes.
- **Many rows may fall due at one moment, and are not held against the senders
  as long as they are being merged.** Whether a file is of a day long past goes
  by the newest time stamp in its table. Take a table of 2,500,000,000 rows a
  day and a server that has merged each as it came. A sender whose clock is
  wrong sends one row dated two days ahead: all the rows of today are now more
  than a day older than the newest, and wait to be put together, all at once.
  The first row after a day in which none came does the same. With the setting
  at 2,000,000,000 that is more than may wait, but each merge that goes through
  leaves fewer, and the table is taken rows for all the while. That is so no
  more where as many fall due once again before the first are merged: they are
  measured by the fewest there were, and refused if the merges do not come to
  that within the ten minutes. Nor on a machine on which one merge or one fold
  takes longer than that: give it more seconds.
- **What comes in those ten minutes waits as well**, beyond the setting: a
  server that is sent 500,000 rows a second more than it can do the work of
  puts off 300,000,000 more before it refuses any. Keep the setting well above
  what comes in that time: over several starts the bound holds only then (see
  what a server finds waiting, below).
- **Where merges of the table fail, the refusal lasts until they go through.**
  Their rows wait as before, and the server does not take more on top of them.
  Look at `siglake_old_rows_failed` and `siglake_merges_waiting_after_failure`,
  and at the log, which says of each what failed: the store refusing an object,
  or a scratch disk that is full. Mended, they are tried again within five
  minutes; meanwhile a start with `--merge-old-refuse-rows 0` takes the rows.
  Where another server has merged their files in the meantime, this one sees it
  at the next try, and they wait no more.
- **A server that finds as many waiting when it opens a table refuses its
  requests at once, until fewer wait.** With ten minutes more at each start it
  would take in more with every one. So a start in the midst of such a day's
  merges does refuse, for as long as they take to come under the setting. So
  does the next request for a named table that was closed in the midst of them,
  for want of requests (`--table-idle-secs`, 300 s) or to make room for another
  (`--max-tables`), for it opens the table again.
- **More than twice the setting, found when a table is opened, is not held
  against its senders**: the table is taken rows for until a tenth of the
  setting more wait than the fewest since, and have for ten minutes. An earlier
  release may have left so many, or this one without the setting. But so does a
  server with it where more comes in the ten minutes, beyond what is merged,
  than the setting is, and then **nothing bounds what waits over several
  starts**: each that finds so many with nothing merged since the last one
  takes in as much again. By reckoning, with 880,000 rows a second more than
  are merged, a server that is started again each time it refuses has
  7,400,000,000 waiting after twelve starts at a setting of 500,000,000, and
  2,530,000,000 after each of them at 2,000,000,000. What another server left
  behind that is gone, whose files this one merges for it, is not held against
  them either.
- **Tables do not take turns for the memory of their merges.** Where there is
  memory for one at a time, as in 8 GiB, a table whose requests are refused
  waits while another's merges are made one after another, and begins its own
  only if it looks, once in a commit interval, in the moment between two of
  them. By reckoning, and not by a run, that is a quarter of an hour in the
  mean, for as long as the other table has some due. **A table can be refused
  for that alone**: where many rows of two tables fall due together, the
  second's may wait until all of the first's are merged, and its requests are
  refused once the ten minutes are over, though the server merges all the while
  and could do the work of both. And a fold that waits for the scratch disk to
  have room, or for its part of what folds may put by, keeps its place among
  the merges meanwhile and what it was given of their memory
  (`siglake_folds_waiting_for_room` counts those).

How often a table is refused in twelve hours, and for how long at the most, at
a setting of 2,000,000,000. This is reckoned with the server's own rule from
the three rates on the left, and not measured:

| rows a second that fall due | merged while rows are taken | merged while they are refused | 600 seconds (as it is) | 60 seconds | of the time, with either |
|---|---|---|---|---|---|
| 2,200,000 | 1,300,000 | 12,000,000 | 62 times, 48 s | 432 times, 8 s | 7% |
| 2,200,000 | 1,300,000 | 3,000,000 | 51 times, 189 s | 361 times, 37 s | 22% |
| 700,000 | 300,000 | 600,000 | 36 times, 474 s | 332 times, 109 s | 35% |

Measured, on 16 processors, with 3,000,000,000 rows sent as fast as they were
taken, the setting at 200,000,000 and `--merge-old-behind-rows 0`, in one load
each: with the 600 seconds the table was refused once, for 31 seconds, when
642,600,000 rows waited, the most in that load; with 60 seconds four times, for
2 to 4 seconds, and 339,200,000 waited at the most. Every request told to send
again was sent again by its sender and taken, and every row was in the table
once. The 600 seconds have been in no other load.

**What waits is in the store and not on the server's disk**: the rows are in
the table and every question finds them, and the log has let go of them. What
it costs is questions about older days, which open more files than they will
once those are merged, and time afterwards: the table is at rest that much
later.

- `siglake_old_rows_waiting` is how many rows wait, in all the server's tables
  together. It goes up and down by tens of millions as merges come due and are
  begun, so a high number says little by itself. A line that rises for as long
  as rows come is a server that does not keep up.
- `siglake_old_rows_failed` is how many more wait of merges that failed and
  have not gone through since. Above 0 for more than a few minutes, the log says
  what they fail for.
- `siglake_tables_behind` is how many tables are behind. A table is from the
  moment `--merge-old-behind-rows` rows (500,000,000) wait in it, those of
  failed merges among them, until fewer than half as many are yet to be merged,
  those at work among them; and it is counted once that has lasted five minutes
  and as many still wait, or at once where its requests are refused for it.
  **This is the one to put an alert on**: above 0. The others are sums over the
  tables and know nothing of how long, and of a server of many tables they may
  be high with none behind.
- The log says the same in words, once when a table is counted and once when it
  has caught up, with the table, how many rows wait and what helps; and where
  some of them are of merges that failed, how many, and to look for why those
  do.
- `siglake_refused_behind` counts the requests told to send again because
  `--merge-old-refuse-rows` rows of their table wait and do not come down, and
  `siglake_tables_refused_behind` the tables that is so of now. The log says it
  once, until the table has caught up. Above nothing for long, the server cannot
  do the work of the rows it is sent, or merges of the table fail.

What helps, the least first:

- Where `siglake_old_rows_failed` stays above 0, first what those merges fail
  for, which the log says of each. They wait until they go through, and nothing
  else that is named here helps them.
- Nothing, where the rows came in a burst: the server catches up as soon as
  fewer come. On a machine of 16 processors at rest four merges at once put
  some 12 million rows a second together.
- More merges at once, `--merge-old-jobs`, on a machine with processors to
  spare.
- A larger machine, or a second server beside it: each merges what it wrote
  itself.
- A compactor on a machine of its own (`siglake compact`), and the servers
  started with `--compactor`: they then make none of these merges, and this
  figure of theirs is 0 whatever waits: they neither say that the table is
  behind nor refuse a request for it. It is the compactors' own that says it
  (they answer only where they are given `--listen`), and `components/tables`
  with `components/own-measures` has their autoscaler go by it: a hundred
  million rows a pod. One table is one compactor's, so more of them help where
  there are several tables ([Kubernetes](#kubernetes)).
- A rate its senders are held to, by the workspace: `--limits`
  ([What a workspace may send](#what-a-workspace-may-send)).

### Questions left at work

A question whose asker is gone, or was told that its time is over, ends when
the turn it is in on a thread does. That is within milliseconds for most, and
within seconds for one over many files whose columns take long to work out. The
making of its plan is given up too, between two of its steps: of nine questions
that would have planned for one second to hours, given up after 0.6 s, four
gave their processor back within 0.3 s and two within 7 s.

What is not ended is one step of it: one of the planner's rules at one place of
the question, or a part of making what runs out of what was planned. A step
that has no end in any time one would wait keeps a processor and what it holds
until the reader ends. What the reader reckons to take long to plan it refuses
before it is planned (`--max-planning-seconds`), and every question of that
kind that was known when this was written is refused or answered. What follows
is for one that is let through all the same, or where that bound is lifted.
`siglake_query_questions_left_at_work` is how many questions there are now
whose askers are gone and that a thread is still in a turn of, half a second
later. They have given back their places among the questions answered at once.

**Such a step keeps no thread that others are answered by.** A question that
takes more than about a tenth of a second to plan, as the reader reckons it, is
planned beside those threads. With one more of them than there are threads,
none of which had an end, a short question was answered in 0.01 s on 4 threads
and in 0.14 s at the most on 16. As many such questions are planned at once as
the reader has threads (`--threads`), and one more waits until one of them is
planned or its own time is over: with as many that have no end, no other
question that is long to plan is answered, and those that are short share the
processors with them. What has a thread for long is a question that runs, and
works out a costly column over many rows in one turn.

**So a reader says when it is to be started again.** From `--unwell-at` of them
on (13 on 16 processors, where fewer than a quarter are left) it answers
`/healthz` with 503, half a second to a second after so many askers have gone,
and says so in its log. The manifest's liveness probe asks for that every 10
seconds, and after six such answers in a row Kubernetes starts the reader
again: about a minute. `/readyz` says no with it, so that in that minute
questions go to the other readers; where there is no other, whoever asks is
told at once that there is none. A reader that has fewer of them goes on.
`siglake_query_unwell_at` is the number this reader goes by, 0 where it was
told never to say so (`--unwell-at 0`). On a
reader of one thread the number is 1 and on one of two it is 2, since with more
it would never be said: there one or two such questions, or costly ones that
are asked and given up again and again, have the reader started again after a
minute.

**A reader that runs without an orchestrator is started again by nothing**:
watch the gauge there, and start the reader again when it stays above none.

Questions whose askers still wait are not counted, however long they take: a
reader that is busy is well. Counted is a question's own work and not that of
its scans, which ends by itself: many askers of a costly question over many
files, gone at once, can have `/healthz` and `/readyz` say no for as long as their
plans take, some seconds at the most. On a reader of one or two threads that
can be long enough for `/readyz` to take it out of service meanwhile (one
asker of a question whose plan took five seconds, gone after one: no from
0.5 s to 5.4 s), and not for the liveness probe; on 16 threads, sixteen such
askers had them say no for under a second.

**Spare threads** (`--spare-threads`, none unless told) are for questions that
have all threads as they run. They sleep until threads have been half a second
in their turns while questions wait for one, and as many as those are let in;
`siglake_query_spare_threads_let_in` says how many are, of
`siglake_query_spare_threads`. `/healthz` says no from the same number of
questions on, with them or without. **They are to be tried, and not for
production in this release**: with what 1.0.5 mends they have been run in tests
alone, and not in a reader at its ordinary work. In 1.0.3 and 1.0.4 a spare
thread could go to sleep in the place of another that was at work, most often
where processors were few. Fewer threads slept then than were asked for, and
`siglake_query_spare_threads_let_in` could stay above 0 after the long turns had
ended. 1.0.5 mends that. No question was lost or answered wrongly in the runs
that showed it. Give a reader few of them, and
only one that has memory to spare. What they are worth, and what they cost, on
16 processors:

| | none | 64 spare threads |
|---|---|---|
| The slowest answer to a short question, asked once a second beside one asker of a question over many files whose columns take long to work out | 4.3 s | 0.2 s |
| The same beside sixteen | one not answered within 5 s | 0.7 s |
| The same beside 64 askers of a question that takes 2.5 s to plan | 0.07 s | 0.01 s |
| An answer beside 32 questions left at work whose plans have no end | 0.01 s | 0.01 s |
| The middle answer to a short question, 64 askers of it at once and nothing else | 1.02 and 14.5 ms | 1.09 and 15.7 ms, none let in |
| Three ordinary questions of a table of many small row groups, four askers, 20 s allowed: on a quiet machine, and on one whose processors other programs had all taken | 278 of 278 answered, the slowest in 1.3 s; 180 of 180, the slowest in 15 s | 276 of 277, **one not answered in 20 s** while the others took 1.3 s at the most; **26 of 88 not answered in 20 s** |

The last line is of 1.0.2, where a thread sent back to sleep kept what had
given way on it, and nothing else woke that. It is mended in 1.0.3: with 64
spare threads on a full machine none of 262 questions waited so. A reader still
has none unless told. Spare threads go by how long a thread has worked and not
by what it does, which the runtime says once in 61 turns: honest questions
whose turns take 8 ms and more, with others waiting, may have them let in as
well, and there are more threads than processors for that while. For questions
that are long to plan they are worth little since 1.0.3, which plans those
beside the threads that answer: the third and the fourth line were measured on
it, and the others on 1.0.2.

The log tells of the first of them, and no more than once a minute of another:
when it was asked, its length in bytes, the workspaces it names, and the first
twelve digits of the SHA-256 of its text. The text is not said, since it holds
what its asker looked for. Whoever may have asked it can reckon the same of
the `query` they sent, or of the whole body of a request to
`/api/v1/attributes`:

```bash
printf %s "$query" | sha256sum | cut -c1-12
```

## Memory

What a server holds is, for the most part:

- **The batches its workers are building.** A worker gathers the rows of
  its table's next file, then sorts, encodes and indexes them, and at full
  rate has a few hundred MiB while it does. A worker with nothing to do for
  two seconds lets go of the room it kept for its next batch
  (`siglake_workers_rested` counts them). Until it did, every worker that
  had once built a file went on holding as much: see below. The room for
  a batch's columns of text is taken when the batch's first value comes,
  and no longer when the batch before it is finished, so a worker that
  is sorting, encoding and indexing one batch does not hold the next
  one's as well.
- **Files kept for the merges behind ingest**, and those that wait for
  their commit: `--merge-keep-mb` (4,096, and less where the process may
  use less than 32 GiB) for each of the two, counted apart, and for all
  the tables of a server together. The files a merge under way has taken
  stay in the count of the kept until it ends; what a merge needs beside
  them (the rows it has read, the index it builds, the parts of the file
  it writes) is in neither count.
- **Requests taken and not yet in a batch.** When there is no more room
  for them a request waits, and after `--max-wait-secs` is refused.
- **The requests it remembers**, so that one sent again is not taken
  twice: 29 to 57 bytes each, 200 MiB at the most unless
  `--remember-requests-most` is raised. See "Requests sent again".

A server of seven tables that took 1.5 million log records a second
(1,177 MiB/s) for twenty minutes (`scripts/soak.sh`), before workers rested
and the allocator was built as below, and after:

| | in use, mean | in use, most | resident, mean | resident, most | processors |
|---|---|---|---|---|---|
| before | 28.8 GiB | 38.3 GiB | 23.6 GiB | 31.6 GiB | 7.9 |
| after | 13.3 GiB | 19.4 GiB | 12.4 GiB | 18.8 GiB | 8.0 |

Before, what was in use went on rising for an hour and a half, to 42 GiB.
After, two hours of the same load (`scripts/soak.sh mem3 120`) held where
the twenty minutes had: 13.3 GiB in use and 12.7 resident on average from
the second minute to the last, 22.8 and 20.4 at the most, and as much in
use late as early (13.2 GiB ten minutes in, 15.6 at twenty, 11.4 at eighty,
13.7 at a hundred and ten), with all 11,076,723,154 rows counted.

The allocator (mimalloc) is built without its 4 MiB pages
(`.cargo/config.toml`, and the image's build takes it from there). With
them every block of 98 to 512 KiB comes from a 4 MiB page that belongs to
the thread which asked and to one size of block, and a thread that keeps
one such block keeps the page: a server of 300 small tables had 2,911 of
those pages, 11.4 GiB, with 5.4 GiB in use in all. Built without them the
same server was 17.8 GiB resident where it had been 27.4. The pipeline at
full rate is no slower for it: 6.90 million records a second
(2,829 MiB/s) without the pages and 6.87 million (2,821 MiB/s) with them,
the middle of four runs of each.

`MIMALLOC_ALLOW_THP=0` in a server's environment keeps the allocator's
memory out of transparent huge pages. A server of many small tables is
smaller for it (13.4 GiB where it was 17.8, with 300 tables), and the
pipeline at full rate 5% slower (6.53 million records a second, 2,684
MiB/s): it is not set unless you set it.

### An ingest server in a small container

What an ingest server holds is counted in one place, against a target of three
quarters of the memory the process may use less 16 MiB for each worker
(`--ingest-memory-mb`): the requests that wait for a batch, the batches of all
its tables, each with the three times its rows that writing it takes beside, the
files on their way to the store and those kept for a merge, and what the merges
under way need. While that is less, nothing is changed by it. Where it comes to
more, a batch ends sooner and its file is smaller, one waits to be written until
there is room for it, no more workers join for a table that has one, no file is
kept for its merge, which reads it from the store, and a merge that has its
place waits for up to ten seconds. No batch takes more than half of the room
where another worker had one within the last ten seconds, so that there is some
for the next when that one is written. The requests wait for that in turn, and
their senders with them. A table's first worker always begins, a batch of few rows
waits for nothing, and one batch is written whatever else is held: a server that
has too little for its load is slow and goes on.

The count is of what is known to be held, and the allocator keeps more: what is
freed is given back to the system after a second, and an ingest server at full
pace frees gigabytes in one. So the server also looks at what the process holds,
and at what its merges have put by where `--scratch-dir` is in memory. At the
allowance the allocator gives back all it keeps, and where that is not enough it
gives back at once what is freed, until a quarter of the allowance is free. An
eighth past it no batch grows while another is written. `siglake_memory_short`
is 1 while it is short, and what the batches did for it is in the metrics beside
it. A program told `MIMALLOC_PURGE_DELAY=0` in its environment gives back at once
always.

Loads that 1.0.2 was ended by, two minutes each, sent as fast as the server
took them by twelve and eight connections of the same machine of 16 processors,
stored on its disk, told nothing but its memory and `--workers` (16 is that
machine's default). Rows a second for each table, and the most the process held:

| limit, workers | sent | 1.0.2 | this release | most held |
|---|---|---|---|---|
| 3 GiB, 1 | logs, traces and metrics | ended after 2 s | 151,856, 269,958 and 276,869 | 2,339 MiB |
| 3 GiB, 2 | logs, traces and metrics | ended after 1 s | 153,893, 264,211 and 273,486; again 152,656, 269,994 and 274,432 | 2,320 and 2,323 MiB |
| 3 GiB, 4 | logs, traces and metrics | ended after 2 s | 197,103, 294,509 and 325,281; again 182,809, 263,265 and 357,362 | 2,282 and 2,388 MiB |
| 3 GiB, 16 | logs, traces and metrics | ended after 1 s | 217,436, 305,421 and 307,058 | 2,333 MiB |
| 3 GiB, 1 | one busy table of logs, twenty quiet ones | ended after 49 s | 185,391 | 2,408 MiB |
| 3 GiB, 2 | one busy table of logs, twenty quiet ones | ended after 48 s | 188,010; again 190,884 | 2,512 and 2,395 MiB |
| 3 GiB, 4 | one busy table of logs, twenty quiet ones | ended after 53 s | 235,113; again 231,621 | 2,618 and 2,477 MiB |
| 3 GiB, 16 | one busy table of logs, twenty quiet ones | ended after 1 s | 282,361 | 2,544 MiB |
| 8 GiB, 16 | logs, traces and metrics | ended after 24 s | 666,166, 594,439 and 632,048 | 6,140 MiB |
| 6 GiB, 1 | one busy table of logs, twenty quiet ones, three minutes | 204,945; 3,466 MiB | 209,252 | 3,562 MiB |

The quiet tables' rows were visible within 10 s in each, as they are by
themselves. Where the rows were counted at the end (one and sixteen workers in
3 GiB, and the last two), every one was there once. A server with less than
3 GiB for a worker goes on, and what it gives up for that is pace, and files of
fewer rows for its merges to put together.

**What it does not hold.** Rows that do not compress take more to write than
they are counted as, and so do very many tables each with a batch of its own.
Each load sent as fast as the server took it for three minutes, in 3 GiB, told
nothing but `--workers` and what the last column says; rows a second for each
table, and the most the process held:

| sent | workers | the default | `--ingest-memory-mb 1536` |
|---|---|---|---|
| three tables of logs whose rows are 900 letters at random, 8,000 a request | 1 | ended after 1 s; told `--ingest-threads 2`, it went on three times of three, 113,802 to 120,438 and 2,851 MiB | 64,902 and 65,702; 2,919 and 2,837 MiB |
| the same | 2 | ended twice, within 1 s | 65,137 to 66,737; 2,840 MiB |
| the same | 4 | ended twice, within 1 s | 67,537 to 68,667; 2,886 MiB |
| the same | 16 | ended within 1 s | with 1024: 55,912 to 58,313; 2,826 MiB |
| two tables of logs and one of spans whose texts are 2,000 bytes of base64, 1,000 a request | 2 | went on once, 19,507 to 39,274 and 3,011 MiB, and was ended once, after 2 s | 17,011 to 18,123; 2,719 MiB |
| 200 tables sent 3,000 rows a second each, a request a second | 2 | ended twice, after 5 s; in 4 and in 6 GiB after 6 and 8 s, as 1.0.2 is | ended after 5 s |

So tell a server half of its memory (`--ingest-memory-mb`), or a third with
sixteen workers, where it is sent such rows. Spread very many tables over
servers (`--max-tables`): 60 such tables went on with two workers in 3 GiB
(2,486 MiB at the most), and 100 ended it after 8 s. It is not so by default
for what it takes from ordinary rows; with 1536, in 3 GiB, rows a second for
each table:

| sent | workers | the default | 1536 |
|---|---|---|---|
| logs, traces and metrics, two minutes | 2 | 153,893, 264,211 and 273,486 | 115,919, 153,274 and 152,874 |
| the same | 4 | 197,103, 294,509 and 325,281 | 115,701, 148,618 and 150,801 |
| one busy table of logs, twenty quiet ones, two minutes | 2 | 188,010 and 190,884 | 172,079 and 171,097 |
| the same | 4 | 235,113 and 231,621 | 176,007 and 172,734 |
| long stack traces, two tables of logs and one of spans, 500 a request | 4 | 27,027, 35,571 and 40,050; 32,155, 31,448 and 42,310 (two runs) | 20,891, 20,974 and 29,747 |
| logs, spans and points of mixed kinds, 1,000 a request | 4 | 78,066, 95,695 and 107,118 | 41,565, 56,951 and 54,018 |
| twelve tables of logs, 20,000 rows a request | 4 | 72,669 and 73,154, the mean of a table | 34,728 |

The default costs where there is memory to spare too: in 16 GiB a server of
eight workers, sent one table as fast as it took it, a minute each, took
1,166,051, 1,176,934, 1,178,134 and 1,183,095 rows a second, where 1.0.2 took
1,346,816, 1,349,857, 1,356,659 and 1,367,381 (13 in 100 less), and told
`--ingest-memory-mb 0`, 1,347,296. But 0 gives up the bound for all, and
each part of ingest is held only to its own, as in 1.0.2: two workers in
3 GiB, told 0, were ended after 3.3 s by logs, traces and metrics sent
together, and after 95.5 s by one busy table beside twenty quiet ones (1.0.2
after 1.0 and 47.5 s), where at the default they went on. One request that
is much more in its columns than it was sent as ("A request that is more
than one file"), a batch of one row of a hundred megabytes, or a merge of files with
very long strings may need more than the quarter that is left by themselves.

`--ingest-memory-mb` is a target and not a bound. The batches give way to it,
but a merge that has its turn waits for room in it for 10 s at the most, and
then goes ahead, so the process may hold more than it is told. Told 2,288 MiB
in 8 GiB, a server of one worker (`--ingest-threads 2`) sent rows of letters
by three tables held 4,314 MiB of its own at the most, and 3.3 to 4.3 GiB in
other runs of the same, while its count said its merges needed up to
6,308 MiB; every row was there once. So a smaller `--ingest-memory-mb` does
not leave room in the same container for anything else: give a sidecar a
container of its own, and the log a disk, not a file system in memory.

A server says at its start what it goes by:

```
memory: the process may use 8192 MiB (its control group's limit); batches end sooner where 6080 MiB are held (--ingest-memory-mb); up to 512 MiB of committed files are kept for the merges (--merge-keep-mb), and requests wait when 384 MiB of them are held (--max-segments)
```

What it may use is its container's memory *limit*, or the machine's
memory where there is none. A memory *request* without a limit is not
followed: the server then goes by the machine's memory.

**Workers follow the processors, not the memory.** `--workers` and
`--ingest-threads` are, unless told, the processors the process may use.
A container's processor *limit* is followed: a limit of 4 on a machine of
16 processors starts 4 of each. A processor *request* without a limit is
not, since it sets no bound a process can see: the server then starts as
many as the machine has. So a pod of the ingest server sets a processor
limit, as `deploy/k8s` does, and nothing lowers the workers for a small
memory limit. Nor the threads: what the requests may hold is never less than
one segment of 32 MiB for each (`--segment-mb`), so a server of one worker on a
machine of sixteen processors, with no limit on them and no `--ingest-threads`,
may hold 512 MiB of requests in 3 GiB.

**What was seen to hold.** The hard corpus's billion log records (822.8
bytes of OTLP a record) sent without pause over sixteen connections to a
server in a control group with the memory limit and no swap, on its
defaults but for `--workers` and `--ingest-threads`, the sender on the
same machine of 16 processors. Every line is the whole billion, and one
load unless it says two. "Most resident" is the kernel's own high-water
mark for the process; the 1.0.1 column is that release's own program,
and a kill's seconds are counted from the load's first request:

| limit, workers | memory a worker | 1.0.1 | this release | kept for merges | records/s | MiB/s | most resident, this release |
|---|---|---|---|---|---|---|---|
| 48 GiB, 14 | 3.4 GiB | held: 25.7 GiB, 54% | held | 4,096 MiB | 3,744,878 | 2,938.5 | 25.6 GiB, 53% |
| 32 GiB, 9 | 3.6 GiB | held: 19.2 GiB, 60% | held | 4,096 | 2,992,788 | 2,348.3 | 18.0 GiB, 56% |
| 24 GiB, 9 | 2.7 GiB | not run | held | 2,048 | 2,957,451 | 2,320.6 | 16.3 GiB, 68% |
| 24 GiB, 12 | 2 GiB | not run | held | 2,048 | 3,618,684 | 2,839.4 | 22.2 GiB, 93% |
| 16 GiB, 8 | 2 GiB | killed 116 s in | held | 1,024 | 2,739,888 | 2,149.9 | 13.1 GiB, 82% |
| 8 GiB, 4 | 2 GiB | killed 47 s in | held, twice | 512 | 1,394,510 and 1,391,239 | 1,094.2 and 1,091.7 | 6.0 GiB, 75%, both |

The first two are the shapes `deploy/k8s` gives the ingest pod (its base
and `overlays/single-node`): 3.4 and 3.6 GiB a worker, and two fifths of
the limit to spare on either release. 2 GiB a worker was seen to hold and is
tight: 93% of the limit at 24 GiB with twelve workers, 82% at 16 with eight.
The table was made with batches of 512 MiB, which these rows never fill:
524,288 of them are 411. At 2 GiB a worker a batch now ends at 292 MiB, some
372,000 of these rows, and at 2.7 at 390, so those lines have more files and
less in memory than the table says. And the lines at 2 GiB a worker hold more
in it than `--ingest-memory-mb` lets them now: their batches end sooner. None
was run again. On 1.0.1's defaults 2 GiB a worker does not hold, and the
default of 1.0.0 is the same by its source.

A server of 1.0.1 holds the smaller shapes when it is started with less
kept for the merges. With eight workers in 16 GiB set
`--merge-keep-mb 512`: it held at 11.1 GiB (69%; 2,619,803 records a
second, 2,055.7 MiB/s), where `--merge-keep-mb 1024` held at 14.3 GiB
(89%; 2,576,406 records a second, 2,021.6 MiB/s). With four workers in
8 GiB `--merge-keep-mb 512` held at 6.6 GiB (82%; 1,340,817 records a
second, 1,052.1 MiB/s). Each is one load of the whole billion.

Measured on this release's program before its two changes to what an
ingest server holds, and not on 1.0.1's: four workers in 8 GiB, on the
old default, held Hippodrome's billion at full rate (429.7 bytes a
record: 2,545,381 records a second, 1,043.1 MiB/s; 6.4 GiB, 80%), and
the hard corpus's first 200 million records at 500,000 a second, for
400 s (819.4 bytes a record: 390.7 MiB/s; 5.6 GiB, 70%).

Where rows are longer the smaller batches decide it: four workers in 8 GiB sent
rows of 900 bytes without a pause wrote 384,467 and 385,988 a second and held
6.3 and 6.4 GiB, and with batches of 512 MiB were ended after some three
seconds, both times (four threads for requests, an object store).

What a server holds is at its most while a merge of merged files runs,
and the first of those comes about a minute into a load at full rate: a
load shorter than that says less than a server holds.

**What to set where there is less than 3 GiB a worker**, first to last:

- `--workers` and `--ingest-threads`, or the pod's processor limit, so
  that there are 3 GiB a worker. Fewer workers take rows more slowly;
  senders are made to wait, or refused with 429 as they are when uploads
  lag, and no row is lost.
- `--merge-keep-mb`. The flag bounds two counts, each up to the amount:
  the files that wait for their commit, and the committed files kept for
  the merges, among which the files a merge under way has taken stay
  until it ends. What a merge needs beside the files it took is in
  neither. That much is read from the code and not measured part by
  part. Measured as a whole, a MiB of the flag was between 2.5 and 6 MiB
  resident: between 512 and 1,024 MiB kept, what a server held at its
  most rose by 2.2 GiB (four workers in 8 GiB, loads of 60 million
  records), by 2.7 GiB (four workers without a limit, 300 million) and
  by 3.2 GiB (eight workers in 16 GiB on 1.0.1, the whole billion);
  between 1,024 and 2,048, by 2.6 GiB (eight workers in 16 GiB, 300
  million). The default is 4,096 where the process may use 32 GiB or
  more, as it was; below that it is a sixteenth of what the process may
  use, or a quarter of what it has beyond 16 GiB where that is more: 512
  at 8 GiB, 1,024 at 16, 2,048 at 24. Those are exact for a container's
  limit; without one the memory is what the kernel says, and a machine
  sold as 32 GiB reports a little less and keeps a little under 4,096.
  What a smaller share costs is under the next heading. What a merge needs
  beside is counted in `--ingest-memory-mb`.
- `--batch-rows` (524,288) and `--batch-mb` (512, and less where a worker
  has under 3.5 GiB or the server under 10.5). What a worker holds grows with
  them and the rate does not; files of fewer rows are more for the merges to
  put together. A full batch of 512,000 log records of 940 random letters
  (`--batch-mb 512`) held 2.2 GiB of one worker's 3, one of spans 1.5 and one
  of data points 1.5. What a batch of very long rows held is asked back of the
  allocator at once, by one thread of the process at a time: workers that write
  such rows together wait there for each other.
- `--max-uploads-mb` (4096, or an eighth of the memory). A file waits in
  memory until the store has it: with a slow store, or one that refuses, this
  is what is held for all the tables of the server, 384 MiB at 3 GiB.
- A limit on what the senders may send (`components/limits`): four
  workers in 8 GiB on the old default, which were killed at full rate,
  held at 500,000 records a second.

#### What a smaller share for the merges costs

A file that was not kept is read again from the store by the merge that
takes it: its index when the merge opens it, its rows as the merge goes.
Four workers and four threads without a memory limit, 300 million records
of the hard corpus at full rate, one load each:

| `--merge-keep-mb` | source files read again | opening them | merges' work: splice, index, store | records/s | MiB/s | acknowledged, median and 99th | most resident |
|---|---|---|---|---|---|---|---|
| 4,096 | none of 1,075 | 1.0 s | 97, 137, 33 s | 1,413,459 | 1,106.3 | 2.9 ms, 237 ms | 9.2 GiB |
| 1,024 | 308 of 1,065 | 4.2 s | 102, 137, 31 s | 1,422,563 | 1,113.4 | 3.0 ms, 310 ms | 8.6 GiB |
| 512 | 710 of 1,085 | 9.3 s | 138, 155, 17 s | 1,441,657 | 1,128.4 | 2.9 ms, 363 ms | 5.9 GiB |

The rate is the same. With 512 kept two files in three are read once
more, about 11 GiB where 17 GiB were written (reckoned from the mean size
of a file, 16 MiB with its index: the server counts the files and not
their bytes or their requests), the merges' work was 310 s where it
was 267 s, a sixth more (a fifth with the opening of the files), and
the slowest hundredth of the acknowledgements took half as long again.
Over the whole billion in the containers above, the merges read again
1,523 of 3,669 source files with 1,024 kept (16 GiB) and 2,388 of 3,599
with 512 (8 GiB), and with 2,048 kept (24 GiB) 590 of 3,549 with nine
workers and 115 of 3,605 with twelve.

### Rows whose words are mostly their own

A worker builds the index of a file's words in a table of the different
terms the text of the file's rows holds. Ordinary logs repeat their
words: a file of Hippodrome's held 167,000 different terms on average
and one of the hard corpus's 102,000, and no file of either more than
393,216, whatever its rows. Rows whose words are mostly their own (ids,
addresses, hashes, encoded bytes: words in every row that no other row
has) fill the table by the row. A batch of 524,288 rows with 64 such
words each is 33 million terms, and a worker held 11.8 KiB for each row
it had in hand, ten times the row's OTLP.

A file is now ended where that table holds `--max-file-terms` different
terms (4,194,304), and the rows of the batch after them go on as files
of their own, in the same commit. A term longer than sixteen bytes
counts as four: it has no place in the table, and holds several times
what a shorter one does in a map beside it. The table is found full
before a row is read and never within one: a file has one row at the
least, and its table holds up to the bound and its last row's terms. A
worker whose file was ended so takes batches of half the rows that file
was left from then on, though no fewer than a sixty-fourth of
`--batch-rows` (8,192 rows of the default), and of twice as many again
after each batch whose file holds under a quarter of the bound. A worker
that joined for a backlog ends when none has come for 30 s, and begins
again with the next at `--batch-rows`: its first batch of such rows is
cut once more. A table's first worker does not end, and keeps its
smaller batches. The server says it once each time it opens the table,
which is when it starts and each time a table it closed for want of
requests (`--table-idle-secs`) is opened again, and counts the files at
`/metrics` (`siglake_files_cut_by_terms`):

```
table s3://my-bucket/tables/logs: a file was ended at 65512 rows, where its index's table of terms held 4194318 different terms of their text as --max-file-terms counts them (4194304; a term longer than sixteen bytes is counted as 4), and the batch's rows after them were written as files of their own, in the same commit. Rows whose words are mostly their own do this. Worker 1's batches are of 32756 rows from now on, and of more again when its files hold few terms. Said once each time the table is opened; counted at /metrics as siglake_files_cut_by_terms.
```

`--max-file-terms 0` is no bound. Any other value under 1,048,576 is
refused when the server starts. Lowering the bound toward what ordinary
files hold ends their files early too, and every worker's batches shrink
with them; 1,048,576 is more than twice what any file of the two corpora
above held, with every term counted as one.

**The margins are of counts with every term as one.** The 167,000 and
102,000 above are the server's own count of its files' terms, and
393,216 is the most that a table of the size the fullest file's came to
holds. The flag counts a term longer than sixteen bytes as four, and how
many of those files' terms are that long was not recorded. What follows
without it: a file counts four times its terms at the most. A file of
the mean so counts 668,000 or 408,000 at the most, a sixth and a tenth
of the default, and a file as full as the fullest 1,572,864, under four
tenths of it: neither reaches the default, whatever share of its terms
is long, and of the 192 and 368 files of a tenth of each corpus that the
program as it is now wrote, none was cut. The floor of 1,048,576 is
nearer: a file of 393,216 terms reaches it where five in nine of them
are longer than sixteen bytes, and a file of the mean of either corpus
never.

**What the bound does not hold.** It is the bound of one table: the
terms of the text column (a log's body) of one row group, in the index
of words by row group (`seg2` or `seg3` in `--index`; the default list
holds `seg3`). A file is one row group unless `--row-group-rows` is
under the rows of a batch, or long values of its resources or scopes end
one sooner ("A request that is more than one file"). A server has other
tables that grow with the terms of what it is sent, and the flag bounds
none of them:

- `--index inverted` and `--index all` build an index of words from a
  table of the whole batch's terms. The flag cuts nothing there and says
  nothing.
- Where a filter of a file's terms is asked for (`term-bloom` in
  `--index`, which the default list does not hold), a file of several
  row groups has it built from a table of the whole file's terms.
- The values of attributes (the resource's and the scope's in a table of
  logs or of spans, every attribute's in a table of metric data points)
  and of the service, severity and scope columns have tables of their
  own.
- Late rows that are folded into their days ("Rows that come late") are
  written as files of up to 262,144 rows or 512 MiB (a twenty-first of
  the memory where that is less) with no bound on their terms, by a server that
  merges and by a compactor. A worker's own file of a batch's late rows is
  bounded as its other files are.
- A merge builds its file's index of every term of its sources' rows,
  and nothing here bounds what it holds; what the merges measured below
  held is said there. What grows is the first term of every block of 16 KiB of
  terms: a merge holds those of its sources and those of its own file until it
  ends. For terms of a few bytes that is little. Where rows are long strings,
  no two alike (tokens, encoded data, long hashes), ten million of a thousand
  letters are some 700 MB for the sources and as much for the file, and the
  merge held 1.8 to 2.2 GiB; ten times the letters are ten times that. A server
  that is sent such rows and has little memory can be told to put fewer
  together: `--merge-target-rows 3000000` with `--merge-jobs 1` held a server
  in 3 GiB, seen once, before the merge was mended as it is now.

None of the first four was loaded with rows of words of their own: a
server may be killed by such rows there as it was here before.

**Which program each load below is of.** The loads below were run on
this change as it was first made, which counted every term as one
whatever its length and had no floor under the bound or under a worker's
batches, except those said to be on the program as it is now. But for
the one load of longer words that the weighing was made for, their words
are of sixteen hexadecimal digits, no longer than sixteen bytes, which
count as one now as then, and no worker's batches in them came near the
floor (about 32,750 rows at the fewest, the floor 8,192): the program as
it is now cuts such rows where that one did. One of them, run again on
the program as it is now, came out as it had: it is said under "Longer
words".

**Rows of 32 and 64 words of their own: killed before, held now.** 20
million log records of 1,197.8 bytes of OTLP, each with 64 words of
sixteen hexadecimal digits that no other record has (and the same with
32), sent without pause over sixteen connections to a server on its
defaults but for the workers and threads of a shape, the sender on the
server's machine (16 processors, 61.6 GiB). One load each; "most
resident" is the kernel's high-water mark while the records were taken,
and a kill's seconds are counted from the load's first request:

| words of its own a record | server | before | with the bound | records/s | MiB/s | most resident | files, of them cut |
|---|---|---|---|---|---|---|---|
| 64 | 16 workers, the machine's memory | killed 9 s in (1.0.1), 11 s in | held, four loads | 548,123 to 591,829 | 626.1 to 676.0 | 31.8 to 33.4 GiB | 413 to 424, 98 to 111 |
| 32 | 16 workers, the machine's memory | killed 12 s in | held | 1,168,700 | 728.7 | 26.5 GiB | 240, 63 |
| 64 | 9 workers in 32 GiB | killed 5 s in | held, two loads | 400,296 and 401,387 | 457.3 and 458.5 | 17.9 and 17.7 GiB, 56% | 411 and 400, 45 and 41 |
| 64 | 14 workers in 48 GiB | killed 7 s in | held, two loads | 540,359 and 565,061 | 617.3 and 645.5 | 28.1 and 28.3 GiB, 59% | 443 and 420, 83 and 78 |

"Before" is this release's program before the change, and for the first
line 1.0.1's own as well: the kernel killed each. A server killed so was
killed again when it started on its log, before it listened. With the
bound a server started on such a log on its defaults: 332 segments of it
(7,804,000 records) were replayed in 12 s and committed 27 s after the
start, with 27.8 GiB resident at the most, and every record of them was
in the table. The bound does not make a server small: sixteen workers
held 31.8 to 33.4 GiB of the machine's 61.6 under these rows, about 2
GiB a worker.

**Rows of 4, 8 and 16 words of their own: what the default costs them.**
4,194,304 terms over a batch of 524,288 rows is eight new terms a row.
Rows with about eight or more words of their own each (a UUID is five
terms; a trace id of 32 hexadecimal digits is one that counts as four)
have a file ended in their worker's first batch, and the worker then
takes batches of half the rows that fill the bound and stays there,
since its files hold a quarter of the bound or more. Such rows are
written as more files, and with sixteen words they are also rows that
killed a server before. Made-up log records as above with 4, 8 and 16
words of their own (160, 100 and 50 million of them: 177.8, 245.8 and
381.8 bytes of OTLP a record), this release's program before the change
and with it, turn about, two loads each on the machine's memory with
sixteen workers, and one each with nine workers in 32 GiB; the server
was left up until no merge had been under way for 60 s, and "merges
ended" is the server's own sample at which the last of them had ended,
counted from the load's first request:

| words of its own a record | program | records/s | MiB/s | most resident | files written, of them cut | records a file | merges ended | files left |
|---|---|---|---|---|---|---|---|---|
| 4 | before | 6,041,159 and 5,917,814 | 1,024.3 and 1,003.4 | 26.1 and 25.2 GiB | 279 and 280, none | 573,477 and 571,429 | 99 and 89 s | 17 and 18 |
| 4 | with the bound | 5,982,447 and 5,907,752 | 1,014.4 and 1,001.7 | 26.8 and 25.3 GiB | 279 and 280, none | 573,477 and 571,429 | 90 and 86 s | 18 and 18 |
| 8 | before | 3,628,305 and 3,760,161 | 850.5 and 881.4 | 34.9 and 34.6 GiB | 181 and 184, none | 552,486 and 543,478 | 136 and 120 s | 11 and 12 |
| 8 | with the bound | 3,664,695 and 3,726,096 | 859.0 and 873.4 | 26.3 and 26.3 GiB | 341 and 347, 16 and 16 | 293,255 and 288,184 | 141 and 134 s | 12 and 12 |
| 16 | before | 1,980,237 and 2,008,621 | 721.0 and 731.3 | 46.7 and 48.9 GiB | 98 and 100, none | 510,204 and 500,000 | 119 and 133 s | 6 and 6 |
| 16 | with the bound | 2,114,480 and 2,099,592 | 769.9 and 764.5 | 26.2 and 24.1 GiB | 300 and 296, 24 and 24 | 166,667 and 168,919 | 182 and 240 s | 6 and 5 |
| 16, nine workers in 32 GiB | before | killed 26 s in | | | | | | |
| 16, nine workers in 32 GiB | with the bound | 1,523,694 | 554.8 | 18.86 GiB, 59% | 301, 14 | 166,113 | 313 s | 5 |

With four words nothing is cut and the two programs are one within the
loads' own spread. With eight the files are 1.9 times as many, the rate
the same and the merges' end within 21 s of it, and the server holds
26.3 GiB where it held 34.6 to 34.9. With sixteen the files are 3 times
as many and the rate 5 to 7% higher; the server holds 24.1 to 26.2 GiB
where it held 46.7 to 48.9 of the machine's 61.6, and with nine workers
in 32 GiB it holds 18.86 GiB where the program before the change was
killed 26 s into the load. The cost there is the merges, which had three
times the files to put together and ended 49 to 121 s later (182 and 240
s against 119 and 133 s), with the same five or six files left. No merge
failed, and each server stopped in a second. A worker's batches stay at
half the rows that fill the bound for as long as such rows come: 166,000
records a file with sixteen words, 290,000 with eight.

**Longer words.** The words above are of sixteen hexadecimal digits, the
longest a place of the table holds. A longer one (a trace id is 32) is
kept in a map beside the table with an allocation of its own, and a
worker holds several times as much for it. Counted as one term each, as
this change first counted them, 4,194,304 of them cost a worker about
1.2 GiB more than as many short ones: 20 million records as above with
64 words of 32 hexadecimal digits each (2,221.8 bytes of OTLP a record),
sent to nine workers in 32 GiB, were taken at 185,894 a second (393.9
MiB/s) with 28.61 GiB resident at the most, 89% of the 32, where the
words of sixteen digits held 17.7 and 17.9 GiB; 586 files, 77 of them
cut. That is 3.4 GiB short of a kill, under 64 such words a row. So a
term longer than sixteen bytes counts as four toward the bound, and the
same load on the program as it is now was taken at 209,277 a second
(443.4 MiB/s) with 15.53 GiB at the most (49%): 1,465 files, 192 of them
cut, 2.5 times the files, of 13,700 records each where they were of
34,000, the workers' batches at the floor of 8,192 rows. Its merges pay
for the files. The first, of 10.3 million records in 749 files, took
3,331 s and did not fail, where by the count alone one of 10.2 million
records in 254 files took 1,147 s and one of 8.7 million in 305 files
1,169 s: 2.9 times as long for as many records. The second, of the other
9.7 million, was not begun: the server was told to stop 2,700 s after
the load and stopped when the first had ended, 546 s later. The words of
sixteen digits are counted as they were: the 20 million records of 64
such words, on the program as it is now, were taken at 406,747 a second
(464.6 MiB/s) with 17.7 GiB at the most (17.9 and 17.7 before), in 397
files, 40 of them cut (411 and 400, 45 and 41 before). Its two merges,
of 11.1 and 8.9 million records, took 957 s and 669 s (974 s and 664 s
before), and none failed.

**What the bound costs: files, and merges that fall far behind.** The
loads of 64 words wrote a file for every 48,000 records where a batch is
524,288. The merges behind ingest put them together as they do any
files, and slowly, since a merged file's index is built of every term of
its rows on one processor. The merges measured here are those of 1.0.2,
which asked every file the merge had for each term, so that the time a
term took grew with the files merged: 0.33 microseconds for each of the
records' own words where 32 files were merged and 0.49 where 73 were
(rows of 16 words), 1.17 with 182 files and 1.34 with 215 (64 words of
sixteen digits), 1.75 with 254 and 2.08 with 305 (64 words of 32 digits,
each counted as one), and 5.04 with 749 (the same, each counted as
four). So files that were cut small were merged more slowly, and not only
in greater number. Since then the next term comes from a heap of the
files' row groups, and a term's time hardly grows with their number: of
made-up rows of 64 words each, 0.27 microseconds with 300 files and 0.29
with 738 for words of sixteen digits, and 0.40 and 0.42 for words of 32,
where it was 1.42 and 3.55, and 1.57 and 3.75. The loads that follow were
not made again. After a load of 20 million records of 64 words of
sixteen digits with nine workers in 32 GiB the first merge, of 11.2
million records, took 974 s and the second, of 8.8 million, 664 s; on
the machine's memory 1,163 s for 11.4 million and 593 s for 8.6 million;
with fourteen workers in 48 GiB 1,158 s for 11.7 million and 592 s for
8.3 million. No merge failed and no server was killed. While only a
merge ran a server held 6.6 GiB at the most (samples a second apart);
the most it held in the whole run was what it held while it took the
records. The tables came to two files with every record once, and a word
of a record found its row from the merged file's index (128 MB of it
read) and by reading every row. Three merges at once (`--merge-jobs`)
are no slower than one: after 99 s of such a load (38.8 million records)
that server's three merges, of 10.0 to 11.0 million records each, ended
833 to 981 s after they began, and while only they ran it held 9.6 to
9.9 GiB from first to last. That is 32,000 records a second put together
where 393,000 a second come in. A stop waits for a merge under way, as
it does for any merge, and says so in the log: a server told to stop a minute after its load,
its first merge (of 11.0 million records) under way, stopped 1,013 s
later with that merge committed and the other files as they were; with
none under way it took a second.

So a load of such rows that goes on outruns its merges. The bound is
what keeps the server alive, and its senders waiting, while they fall
behind; it does not make the merges keep up. The records of 64 words of
sixteen digits sent over and over for 25 minutes to the server of nine
workers in 32 GiB (one load, on this change as it was first made):
588,990,000 records at 392,501 a second (448.4 MiB/s; 386,363 to 393,799
a second by windows of five minutes), and the server was not killed. The
kernel's mark stood at 21.35 GiB two minutes in, at 21.47 at eleven, and
at 21.75 GiB (68% of the 32) from 1,317 s to the end: a step or a slow
rise, which one load does not tell apart. Requests waited 4.0 s at the
longest, and one was refused as full 5 s in. The records went into
12,672 files of 46,500 each (42 of them cut; the rest were the whole
batches of workers held at half the rows that fill the bound). Of 55
merges planned 3 had ended when the load did and 52 were under way or
waiting their turn, and the table was of 11,995 files. In the hour after
it, with nothing coming in, 11 more ended and none failed: 14 of the 55,
with 41 under way or waiting, 9,552 files of the table, and the mark
where it was. Told to stop then, the server stopped 897 s later: the
three merges it had under way ended (17 in all), those waiting their
turn were left, and the table was of 8,804 files. A reader asked that
table twice. The count of all its rows (588,990,000) took 0.09 s, with
no file read; the count of the rows with one word of a record, found by
the index of words in the 30 rows that have it, took 9.18 s, with 776.8
MB read. That is all that was asked of it: what a reader makes of a
table of thousands of such files was not measured beyond those two, nor
what a server holds under such a load for longer than 25 minutes.

Such rows are heavy in the store, and their index heavier than their
rows: 20 million of the records of 64 words, 22.3 GiB of OTLP, were 10.8
GiB of Parquet and 14.2 GiB of index, every word being a term of its
own, and their two merged files were as much (24.9 GiB).

**Logs that repeat their words are not cut.** Hippodrome's billion log
records and the hard corpus's cut no file, two loads of each with the
bound and two without, turn about: 7,236,729 and 7,326,585 records a
second with it (2,965.6 and 3,002.4 MiB/s) against 7,176,135 and
7,253,571 (2,940.8 and 2,972.5) for Hippodrome's, and 4,060,105 and
4,037,520 (3,185.8 and 3,168.1 MiB/s) against 3,875,753 and 4,009,872
(3,041.2 and 3,146.4) for the hard corpus's. A tenth of each (100
million records) on the program as it is now cut no file either, one
load each beside one of this release's program before the change:
6,519,981 records a second (2,661.2 MiB/s) with 17.5 GiB resident at the
most against 6,456,119 (2,635.1) with 17.5 GiB for Hippodrome's, and
4,084,501 (3,194.3 MiB/s) with 19.8 GiB against 3,989,574 (3,120.1) with
18.9 GiB for the hard corpus's. That is so for these two, whose files
hold a tenth of the bound at the most with every term counted as one
(under four tenths of it were every term long), and for the made-up rows
of four words above; it is not so for logs in general. Logs with an id
or two in every line reach eight terms of their own a row, and are
written as the table above shows.

### A request that is more than one file

What a resource, a scope or a metric says once in a request is every row's
under it. In the tables of logs, traces and metrics a batch keeps it once, and
its file once in each row group where the rows say each four times or more on
average: the attributes of a resource and of a scope, the service's name, the
scope's name and version, the addresses of their schemas, a metric's
description and unit. A metric's name is written in every row. So a short
request can be many gigabytes of rows, and a column of a batch holds 2 GiB at
the most. A worker ends a batch before a row that its columns may have no room
for: at 1 GiB of all of them together, and sooner where they come to 256 MiB
more than the batch's requests were as they were sent, which ordinary rows do
not. It writes what it has and goes on with the request from its next row, in
another file. (What is said once is kept once from then on, whatever
`--repeated-maps` says.) The files are one commit, as a segment of the log is
always committed whole: a reader sees all of the request or none of it, and a
server that is killed between two of the files replays all of it. The server
says once each time it opens the table that a request filled a batch by itself,
and counts at `/metrics` every batch that was ended so, those that many
requests filled together among them (`siglake_files_cut_by_bytes`):

```
table s3://my-bucket/tables/logs: the rows of one request of 2101284 bytes are more than the columns of one batch can hold, and were written as files of their own, in one commit. Something it says once is written in every row under it and is long, or its rows are. Said once each time the table is opened; counted at /metrics as siglake_files_cut_by_bytes.
```

**Whoever reads such a file** has what is said once in every row again, and a
merge does too. Both take rows 8,192 at a time as a rule, and fewer where so
many would hold more than 1 GiB of one column, or where rows are longer than
64 KiB: some 64 MiB of those. How many is said in the file's footer by who
wrote it, for each row group with a column of more than 1 GiB, and a merge
hands it on; of a file of an earlier release, which does not say it, a reader
goes by what its pages hold, or takes seven rows at a time. A merge puts the
small row groups of its sources together only as far as the rows read at one
time stay within that 1 GiB, and copies the others as they are. A row group
that is copied stays one, and takes 1.7 KB of its file's footer in a table of
log records, which whoever opens the file reads whole. So a merge makes no
file of more than 1,024 row groups of fewer than 65,536 rows and 8 MiB each:
its sources go to as many files as that takes, and a file with 512 of them or
more is taken by no merge again, which the `-full` at the end of its name
says. A table with many such rows is left with a file for every 512 to 1,024
of its row groups; one without them does not come near it. A merge counts a
row group it puts together of several as one more for each time twice the
strings its sources keep once come to what a row group keeps, which is too
high where they all keep the same: 600 sources that each kept the same 4 MB of
strings, as the batches of a steady fleet may, were counted as 578 row groups,
made 12, and their file was named full. So such a table is left with more
files than merges would make of it, which a reader opens each; no row is lost.
1.0.0 and 1.0.1 did neither. There a question of such a column failed with
`index overflow decoding byte array`, and so did the merge of such files,
again and again; the files are as they should be, and this release reads them
and merges them. A question goes through every byte all the same, some 4 GiB a
second and processor: of twelve requests whose rows repeat 123 GiB together, 7
MiB in each of 18,000, one that reads the column took 7 s on 16 processors and
held 9.4 GB.

**A long attribute of each of many pods** comes to the same without anybody
meaning it, since a batch holds the rows of many senders. What each pod's
resource says is once in each row group of a batch's file where the rows say
it four times or more on average, and the row group ends where its different
values come to 8 MiB (`--dictionary-page-mib`), or to up to four times that
where the rows say too little again within it: a reader of one row reads all
the different values of its row group first. 1.0.0 and 1.0.1 made one row
group and wrote what came after the first 8 MiB in every row, and so this
release does where rows say each fewer times. A merge ends its row groups for
the same reason, and copies those that are as large already; a fold of late rows
does as a batch. (In 1.0.2 both wrote what came after 8 MiB in every row, so
that what a batch had saved was lost when its file was merged; a file merged by
an earlier release stays as it is.) Fleets
whose pods say what Kubernetes senders mostly put on them (17 attributes, some
450 bytes a pod) have the row groups they had. One long value a pod beside
those, here a command line whose class path its service's 40 pods share, is
what costs. A million rows, each pod's together in a request, bytes of file a
row and row groups; what a merge made of the same rows after:

| pods, bytes of the long value | as 1.0.1 writes them | this release |
|---|---|---|
| 2,000, 4,000 | 33.9; 4 | 33.9; 4 |
| 2,000, 8,000 | 51.0; 4 | 34.2; 8 |
| 10,000, 4,000 | 59.8; 4 | 38.4; 19 |
| 10,000, 8,000 | 86.8; 5 | 39.2; 33 |
| 50,000, 4,000 | 101.8; 6 | 52.3; 78 |
| 50,000, 8,000 | 127.2; 7 | 61.3; 187 |

The same rows taken 250,000 to a batch and more, and the four to eight files of
that merged into one (`siglake merge`):

| pods, bytes of the long value | as they were taken | merged by 1.0.2 | merged by this release |
|---|---|---|---|
| 2,000, 8,000 | 33.6; 6 | 33.6; 6 | 33.6; 6 |
| 10,000, 4,000 | 38.3; 19 | 60.2; 4 | 38.3; 19 |
| 10,000, 8,000 | 39.4; 40 | 88.8; 4 | 39.4; 40 |
| 50,000, 4,000 | 61.4; 101 | 113.3; 4 | 61.4; 100 |
| 50,000, 8,000, each said by few rows of a batch | 139.1; 8 | 139.1; 8 | 139.1; 8 |

So such files are as little as half as large. **What a reader pays** for either
merged file, one question at a time in seconds and by sixteen at once in
questions a second, on 16 processors:

| question | 10,000 pods, 8,000 bytes: 1.0.2's | this release's | 50,000, 4,000: 1.0.2's | this release's |
|---|---|---|---|---|
| every column of the latest 100 rows | 0.228 s; 35 | 0.088 s; 73 | 0.058 s; 109 | 0.056 s; 107 |
| the lengths of the long value, summed | 0.560 s | 0.409 s | 0.370 s | 0.240 s |
| the five pods with the most rows | 0.462 s | 0.272 s | 0.299 s | 0.175 s |
| the latest 20 rows of one pod | 0.003 s; 3,224 | 0.003 s; 2,033 | 0.003 s; 1,766 | 0.004 s; 766 |

What goes through many rows costs less, and one pod's rows cost a busy reader
more: it looks in each of the row groups, where there were four. With many
more such rows it is the bound of 1,024 small row groups a file that holds
them: 30 million rows of 50,000 pods with 16,000 bytes each, taken by one
server and merged by `siglake merge --target-rows 40000000` until it took
nothing more, twice (questions a second by sixteen at once):

| | 1.0.2's merge | this release's |
|---|---|---|
| files; small row groups | one of 112 row groups, none small; one of 111 | three: 741 and 956 (both named `-full`) and 235; then 722 and 973 (`-full`) and 56 |
| bytes of file a row | 130.7; 125.5 | 31.7; 30.1 |
| the merge, and its processor | 113 s, 189 s; 109 s, 202 s | 102 s, 172 s; 91 s, 169 s |
| a pod's rows, counted | 1,906; 2,175 | 733; 830 |
| the latest 20 rows of a pod | 1,648; 1,876 | 2,367; 2,577 |
| every column of the latest 100 rows | 1; 2 | 593; 405 |
| the most the reader held | 4.0 GiB; 3.5 | 1.1 GiB; 1.0 |

The answers were the same. A larger
`--dictionary-page-mib` makes fewer of them. Where every row carries a long
value of tens of thousands of kinds, a million rows are some 190 row groups.
Asked by 16 and by 64 at once of a reader of 8 GiB, before any merge, the 50,000
pods with 8,000 bytes gave (questions a second, the most memory):

| question | 1.0.1's files | this release's |
|---|---|---|
| time, level and text of the latest 100 rows of one pod | 1,495, 1,542; 0.5 GiB | 888, 923; 0.8 GiB |
| every column of the latest 100 rows of all | 12, 14, five refused for memory; 6.9 GiB | 236, 232; 0.8 GiB |
| every column of the latest 100 rows with a word | 171, 172; 0.6 GiB | 40, 43; 1.3 GiB |
| the ten pods with the most rows | 3, 3; 3.7 GiB | 3, 3; 4.1 GiB |

**Open: the latest rows of one long name.** One request of 1,048,576 log
records, 2 KB as sent, whose scope's name is 126 KiB and whose records have
no time of their own, so that each has the time the server took it at: all
of them are the latest rows of the table, one row group of one file, and the
question a view of logs opens with, every column of the latest 100 rows,
reads that row group on one thread. Beside 400,000 ordinary rows, alone on
16 processors, it took 16.07 s, and the latest 100 of their service 16.04;
of the 502 files that 1.0.2 made of the same request, 0.04 s. Where the
126 KiB are an attribute of the resource, 1.0.2 is as slow (16.28 s) and so
is this release (15.93 s). The text of the latest 100 rows took 0.01 s, and
records with a time each 0.07 s. A reader told `--max-seconds 4` answered it
504 after 4.06 s: where such senders may be, a reader's `--max-seconds` is
what bounds it.

**What it takes of the server.** Such a request holds one worker until it is
written, and the others go on. A metric's name of 126 KiB over 1,048,576 data
points, two megabytes sent, kept it 134 s and was 501 files of one commit. A
scope's name as long over as many log records was 50 s and 501 files until this
release, and is 5 s and one file. With the batch ended as above, a server of
one worker in 3 GiB held 0.8 to 1.7 GiB with every small request that was tried
whose rows are large, and with one row of 127 MiB, which is a batch by itself,
2.4 GiB. A text of a megabyte or more over 1,300 rows behind half a gigabyte of
ordinary ones, which ended such a server at every start, held 1.7. Sixteen
workers with a row of 127 MiB each at once held 28.4 GiB of 48. In 1.0.0 and
1.0.1 a request of two megabytes ended a server in 3 GiB, and again at every
start. So one that takes requests from senders you do not trust has 3 GiB of
memory a worker, as any other. **What is not bounded** is the requests under
way: each may be 256 MiB decompressed (`--max-decompressed-mb`), every
connection may send one at a time and one of HTTP/2 as many as 200 at once (by
reading the code, not by a run), and none is counted before it is in the log.
One worker of 1.0.2 in 3 GiB took two of 256 MiB at once, and eight of 120, and
was ended by four and by sixteen. A smaller `--max-decompressed-mb` has each
hold less; nothing in this release bounds how many there are. The requests that
are measured before they are
taken, two at a time, are beside it ([the limits of a
request](otlp-endpoint.md#the-body)).

A request whose rows would repeat more than 128 GiB, or that has a row of
more than 128 MiB (`--max-row-mb`), is refused (413) before it is logged
([the limits of a request](otlp-endpoint.md#the-body)). 1.0.0 and 1.0.1
took any, and ended on one that was more than a column holds, and again at
every start. What a start finds in the log was taken, by this release or an
earlier one, and is replayed if its rows repeat no more than that and none is
2 GiB, which is what a column holds: in as many files as it takes. (A row
between the two sizes takes a worker up to seventeen times its length.) One
past them is treated as what cannot be read ("A log that is damaged", below).
The start says so and how many rows the request has, keeps the file under
`damaged/`, counts it, and replays every other request.

**The events table** of siglake 0.5, one table with no column of its own for a
field, was deprecated in 1.0.2, the last release that writes it, and is gone.
`--shape events` is refused at the start. A table that was made so is refused
in the same plain words by whatever is told to open it (a server, a merge, a
compactor, upkeep, `siglake file-list` with `--go-on-from` or without, a
reader), and nothing of it or of its log is changed. It stays an Iceberg table
that any reader of those reads, as it was for the reader of 1.0, which never
answered for one; nothing copies its rows into a table of logs. That has all it
had but how many attributes a sender says it dropped, a trace or span id of a
wrong length, whether a value was bytes or was there at all, and where a
record's time was taken from. **Before moving a server that writes one**, let
the old release store what is in its log: stop it, and see that `--wal-dir`
holds no segment. Then give the new release a location of its own for a table
of logs, and a log of its own.

### What a compactor holds

A merge reads its sources from the store a part at a time and sends the
file it makes as it writes it. Of the rows it has up to 160 MiB on their
way: 64 MiB read ahead, and six parts of 16 MiB being filled, waiting and
sent. A store takes 10,000 parts of an upload, so a file made of sources of
over 78 GiB goes in larger parts, each a ten-thousandth of twice its
sources' bytes, and in fewer at once, two at the least: the merge then has
64 MiB and four such parts on their way, which is 146 MiB for sources of
100 GiB, 310 MiB for 300 GiB, 903 MiB for 1 TiB, and 2.1 GiB at the most,
for the largest object a store takes. A file that comes to more than its
parts hold all the same, which is more than twice its sources, is made
again in the largest parts, and its merge holds those 2.1 GiB while it
is. No plan can say beforehand which merge that will be, so it is counted
when it happens: from then until that merge ends, no other merge of old
files begins that does not fit beside it in what such merges may need
together (`--memory-share` of a compactor), and those already under way
go on. A source's index of 4 MiB or less is
fetched whole; of a larger one a few steps of each section are at hand, up to 4
MiB each, with its directory, and the sections of the merged index that wait
their turn are put by under `--scratch-dir`. How many run at once goes by the
processors and not by the memory: half of them for each kind, unless `--jobs`
and `--old-jobs` say less, which a compactor in a small container is to be
told.

An object sent in parts is in the store once its upload is ended, and a
store keeps the parts of an upload that is neither ended nor given up: they
are in no listing of the bucket's objects (S3 lists such uploads apart,
`aws s3api list-multipart-uploads`), and they are charged for. So an upload
that a server or
a compactor will not end it gives up: when one of its parts fails, when the
merge it is for fails, and when what was sending it is let go of. Its parts
that are on their way are let arrive first, for 10 s at the most: a store
may keep a part that reaches it after its upload was given up, and the
upload with it. Whatever was sending it waits for the giving up, its parts
and the
store's answer together, 10 s at the most, and then goes on: a file of rows
is sent again, a merge has failed. The giving up goes on by itself for as
long as the store's client allows a request (two minutes, and two more of
trying again), and the log says so where the store would not take it or
answered nothing for five minutes. One failure is not held to those 10 s.
The last part of an upload, where it is short of a whole part, is sent as
the upload is ended, and where that part or the ending fails the store's
client gives the upload up itself: whatever was sending it waits for the
store's answer to that for as long as the client allows a request, and
where the store does not take the giving up either, it is told that
refusal in place of the failure, and no line of the log says that the
upload could not be given up. The refusal is then what is judged, too:
whether the store pushed back, and for a merge the way it failed, are read
from it and not from the failure before it. An ending the store did not
answer, whose giving up it then answers with a 404, puts nothing in turns,
and counts for its merge as the way "no such object" among the five alike.
A merge of old files that is under way
when its server or compactor is told to stop is not waited for: it is ended
where it is. The program waits up to 20 s for such merges to end, puts one
that had just ended in the table, which takes what a commit takes, and then
waits up to 20 s more for what they were sending to be given up. A server
does both for each table as it closes it, and a compactor waits for the
uploads once, as it ends. A server that does not merge has the second wait
alone, for a file of rows it was giving up as the table was closed. A table
that a server closes while it goes on, as
it does one that has been idle, waits for its own uploads that nothing
waits for any more and for no other table's: where it has none it waits
for nothing, and where the 20 s were not enough its line in the log says
how many it leaves to go on by themselves. Only a program that ends says
that uploads are left to the store. The wait is part of the close, and a
request that names a table being closed waits for the close. Tables that
are due together are closed one after another: such a request is held up
to 20 s longer for its own table, and for each table closed before it,
where the store has not answered a giving up, whether the server merges
or not. A command
that ends by itself (`siglake merge`, `siglake pack`) waits those 20 s as
well, whether it failed or not: `siglake merge` works on several groups of
commits at once and lets go of the others at the first that fails. A file a
merge had already stored whole is cleared with the other files no version
names. No look over the store finds parts that are not objects, and nothing
lists an upload's parts once it was given up: a process that is killed
gives nothing up, and a part that lands in the store after its upload was
given up stays. A table that a server was still opening when it was told to
leave is not closed either. It goes on by itself with the rows it read back
from its log, behind the server's leaving, and nothing waits for it. Where
it commits them before the server ends, they are in the table; the commit
names the segments of the log it covers in the same version of the table,
and the next start does not read those again. Where the server ends first,
what the table was sending is cut where it is, and the rows are read from
the log again at the next start. Neither loses a row. Give the bucket a
rule that clears unfinished uploads (in S3, `AbortIncompleteMultipartUpload`)
all the same.

A merge copies its sources' row groups as they are. Only small ones that
follow one another are read and written again, as larger ones in the order
they had: a table fed slowly is otherwise left in the small row groups it
was written in. A row group is small when it has fewer than 65,536 rows
(`--merge-small-group-rows`) and is under 8 MiB stored, by what its file's
footer says, and small ones are put together until they are 262,144 rows or
32 MiB stored, whichever comes first: the bytes of as many rows of 128
bytes each. Rows stored at less than that, as log lines are, come to the
rows first and are merged as they always were. Rows that are long come to
the bytes: spans that carry what a model was asked and what it said are
7 kB each stored, a server writes some 8,000 of them to a row group of
57 MiB, and a merge leaves such row groups as they are, where 1.0.0, which
went by rows alone, wrote every span again into row groups of 1.8 GiB. A
reader has a row group's column from the store in one request and unpacks
it on one thread, so a question that reads every span's attributes took 30
to 50 s of the two row groups 1.0.0 left of 518,900 such spans, with half
a processor busy of sixteen, and takes 4 s of the 70 a merge leaves now.

Where a file keeps a copy of its records' short attributes
([sql-endpoint.md](sql-endpoint.md), "Long values"), the rows a merge
writes again are measured for theirs. Whether a row group is due a copy
is known when it is whole, so the short entries of its rows are kept
until then: at most 256 MiB of keys and values, and at most 32 MiB while
no value in the row group has been long, past which the row group has no
copy and nothing more is kept or measured for it. A merged file has the
copy's column once one of its sources had, so a table of short attributes
one file of which once held long values is merged so from then on. What
that takes, one merge at a time of files on this machine's disk, each
twice:

| records | their files | seconds | processor seconds | resident, most |
|---|---|---|---|---|
| 12.4 million of thirty-two short attributes each, 1.6 kB of keys and values a record | none has the column | 21.2 and 21.2 | 22.0 and 22.0 | 0.27 and 0.27 GiB |
| | one more, of long values, has it | 21.4 and 21.4 | 22.3 and 22.3 | 0.29 and 0.28 GiB |
| 15.4 million of the hard corpus | none has the column | 22.5 and 22.5 | 34.9 and 34.8 | 1.98 and 1.97 GiB |
| | one more, of long values, has it | 23.2 and 23.2 | 35.6 and 35.6 | 1.96 and 2.05 GiB |

The first are 400 MiB of attributes to a merged row group: kept to
128 MiB where nothing is long, the same merge had 0.41 GiB resident, and
to 256 MiB, 0.57. A compactor told `SIGLAKE_SHORT_ATTRIBUTES=off` measures
nothing, and took what the files without the column took.

A merge of files none of which has the column asks their footers whether
the rows it writes again may be due a copy: a row group among them whose
map takes 128 bytes a value or more as it is stored. Then the merged file
has the column from the start. Rows due a copy that show less, their long
values stored small, are found when the first row group of them is
whole, and the merge is begun again with the column, its uploads so far
given up: of 518,900 spans in row groups of 400 a merge begun again took
50.9 s where one the footers told took 50.8, read 0.2 GiB of 3.6 a second
time and left no upload behind in the store. At the worst, where such
rows are the last a merge comes to, it does its work twice. A file given
the column for rows that are due no copy after all has it empty, under
0.05% more bytes, and its rows are measured at each merge from then on.

The keys of an index (the rows of each trace, and of each attribute value
too rare in a file to be a term of it) are merged the same way. Each
source's keys are walked in order with a bucket of each at hand, and the
merged file's are put by on the scratch disk until the walk has said how
many buckets they make. They were gathered and sorted in memory, eight
bytes for every row listed, with every source's keys whole beside them.

A compactor that does every merge (`--take all`) of a table loaded
beforehand, on 16 processors, two runs of each
(`scripts/keys_merge_check.sh`):

| table | keys merged | in use, most | resident, most | processor seconds |
|---|---|---|---|---|
| 100 million spans | in memory | 1.5 and 2.0 GiB | 1.8 and 1.9 GiB | 32.7 and 32.0 |
| | by parts | 1.0 and 1.0 GiB | 1.5 and 1.4 GiB | 32.2 and 33.6 |
| 200 million data points, the attributes of their 60,000 instances as keys | in memory | 5.0 and 3.4 GiB | 5.3 and 5.1 GiB | 63.0 and 55.1 |
| | by parts | 1.1 and 1.0 GiB | 1.8 and 1.5 GiB | 53.6 and 56.6 |

What is left at the most is the first merges of the small files that
ingest commits: several at once, each with its sources' small indexes
whole. The one merge of the spans' old files, into a file of 54 to 64
million rows, had 0.9 to 1.0 GiB in use while it ran alone and has 0.2.

An attribute value in sixteen rows or more of a file as ingest writes it
is a term of the file's index and not a key (`--attribute-term-rows`). The
generated data points, whose instances send 36 at a time, so have no keys
at all, and the same 200 million loaded as they are measured alike before
and after (1.0 to 1.3 GiB in use at the most). The table above is of a
server started with `--attribute-term-rows 64`, which makes keys of the
instances' attributes: what a table has by itself when its instances send
a few points at a time.

A merged file keeps its keys however many rows it holds. One of more than
67 million rows was written without them, and a question for a trace or
for a rare attribute value then had to read that file's rows. A merge of
old files can make such a file: it aims for 40 million rows
(`--old-target-rows`) and takes whole commits. One of 68.7 million rows
was made in these runs.

To see what holds a server's or a reader's memory:

- `SIGLAKE_HEAP_COUNT=1` in its environment counts the bytes in use:
  `heap_live_bytes` in `/stats` (`siglake_heap_live_bytes` in a server's
  `/metrics`), beside `heap_committed_bytes`, what the allocator has taken
  from the machine by its own count. On Linux that count goes on holding
  what the allocator has since given back: it gives back by telling the
  system that it does not need the pages and keeps them mapped, so the
  figure falls only where the allocator unmaps memory: 288 MiB given
  back left it as it was. What the process holds resident is the figure
  to read there (`rss_bytes` in a server's `/stats` and
  `siglake_rss_bytes` in its `/metrics`, `siglake_query_rss_bytes` in a
  reader's). The pipeline at full rate measured the same with the
  count and without (6.71 million records a second either way, the middle
  of three runs of each).
- `SIGLAKE_HEAP_SITES=1048576` remembers besides where each block of that
  many bytes or more was asked for. A server or a reader then answers
  `GET /heap` with the places that hold the most, and `scripts/heap_sites.py
  http://127.0.0.1:4318/heap /path/to/siglake` names them, given the same
  build of the program as the server runs. `GET /heap/allocator` is the
  allocator's own account of its pages: `purged` in it is what the
  allocator has given back to the system since the program began, and
  `commit_current` what `heap_committed_bytes` says. Of a reader that
  has tokens both
  are asked with one for every workspace (`TOKEN=<token>` for the script).
- `POST /heap/collect` has the allocator of a server started with
  either of the two let go of what the answering thread holds free and
  give back to the system what waits to be, and says what the allocator
  held before and after and what it gave back meanwhile (`curl -X POST
  host:4318/heap/collect`). It is for finding out whose the memory is
  that is neither live nor given back. Only a POST is taken there, and
  none that bears an `Origin`, so that no page in a browser can have it
  asked; a server that was not started so has no such address, and a
  reader has none.

### What a reader holds

- **What it keeps between questions**: the files' metadata
  (`--metadata-cache-mb`, 500), the ranges it has read of them
  (`--storage-cache-mb`, 1,500) and dictionary blocks
  (`--dictionary-cache-mb`, 256): 2,256 MiB with all three full. A range
  kept is memory of its own, of the range's size. Of what scans read of the
  data files, ranges of up to a MiB are kept
  (`--storage-cache-range-kib`, 1,024): a column of a row group read whole
  is megabytes, and a scan reads more of them than may be kept.
  A question may read more of the files' metadata than the allowance:
  a trace asked for by its id reads the footer of every file with a
  span of it. What is held past the allowance is let go of when a
  question ends, however it ends (a plan asked for and not run is a
  question in this), what was asked for longest ago first, and freed
  on a thread that answers nobody: no question that begins meanwhile
  does it or waits for it. Of an index file's directory the reader may
  hold less in place of nothing (its blocks as runs, without its lists
  of terms). Such a directory is made again, and the ones the new were
  made from are freed together when the letting go is done: until then
  both are held. After a trace asked for by its id that was 1,653
  directories, 93 MiB made again in 36 MiB, and the reader's resident
  memory rose no more than 1 MiB above what it was when the answer was
  made. The allowance is the reader's and not a question's: one
  question's end lets go under another that is under way still, or
  under a plan that is being made, and that one reads again, or makes
  again from its packed form, what it asks for a second time, as a
  scan does of what its planning read.
  Some things may land when their question has ended, and are then
  held until the next question ends: a footer asked for ahead of the
  scan that wants it; the packed form of a footer, which is made
  beside the question that read it; and what the planning of a
  question, or the making of a plan, had begun to read of index
  directories and footers when it was let go of in the middle of it,
  which is read to its end by tasks that nothing ends. Of the second,
  so also of a footer the reader keeps as a scan reads it, within its
  allowance: where its packed form lands when what is held has been
  counted, the packed form is not in the count, and the reader is past
  its allowance by such packed forms until the next question ends. A
  reader told to keep nothing
  (`--keep-no-data`, `--metadata-cache-mb 0`) also lets go of all it
  is not to keep as each question begins, these with the rest, under
  whatever else is under way, so that a question finds nothing of what
  the one before it held. That is within the question's time, and
  `begin_ms` of its `stats` says how long it took. The making of a
  plan asked for begins as a question does there: it lets go as it
  begins, and waits for a letting go that is under way. And only
  there does being under way keep a letting go off: a question's end
  lets go of nothing there while another question is under way or a
  plan is being made.
- **What the questions under way work with**, which has a most for all of
  them together (`--questions-memory-mib`: half of what the reader's
  memory leaves beside the above, 2,968 MiB of 8 GiB, and 2,840 where it
  finds tables in a catalog, for what those may hold). It counts the
  groups a question counts and the rows it sorts, and what each file's
  index holds for it: a set of the file's rows, a bit a row, for each word
  asked for and each step of putting them together, and the set chosen
  for as long as the file is read by it. A question for which there is no
  room is given up (507) and the others go on.
- **The rows a question makes, on their way.** They are made up to 8,192 at a
  time, fewer where they are long or where much is made of each
  (`--batch-text-mib`), and counted after, by `--questions-memory-mib` where
  they are sorted or grouped and by `--max-answer-bytes` where they are the
  answer.
- **What a step is about to make**, where it can tell. What some steps make
  between two looks at the reader's memory is more than it has: a function
  told to make a text of two billion letters, or a long one for each row; a
  row of thousands of made columns; a grouping that gathers all the texts
  it is given (`string_agg`, `array_agg`), which makes them all once more to
  hand them on; the different values of a distinct count, and the groups of a
  grouping, whose table doubles beside itself; and the rows a window keeps.
  These ask before they make it. The parts of one grouping, which all grow at
  once, take turns where there is not room for all of them, for 5 s at the
  most. They are given it where the memory the process holds, with what others
  were promised and may not have made yet, comes with it to no more than
  `--memory-full-mib`, and the question is given up where not (507, kind `memory`; the words say what "was
  to make" so many MiB). That holds of what is worked out of constants while
  a question is planned as well: the plan holds each many times over, so it
  asks for 160 times what they are: a reader of 8 GiB answers a question that
  makes 45 MB of them, and not one that makes 50, wherever in it they stand
  (12 times and some 600 MB would do for one in a condition or a column, and
  not for one in an aggregate). A reader with `--peers` plans an aggregate of
  one table twice, and so a sort of one that keeps a few rows by anything but
  its time, whether or not a peer is then asked (for two distinct counts,
  `median` or `string_agg` none is), and counts what each plan makes: such a
  question has room for half, some 24 MB, and 25 are refused. The latest rows,
  a few rows as they are found, a window, an aggregate that takes its rows in
  an order, and a question of two tables or of none are planned once, and have
  room for as much as without peers. A step that is given few rows at a time,
  for it makes much of each, asks for ten times what it makes of them, and its
  parts wait for that in turn.
  `siglake_query_memory_steps_refused` counts the refusals. What cannot tell
  is in [what can still end a
  reader](sql-endpoint.md#what-a-question-may-take).
- **What its scans are reading**, which has a room for all of them together
  (`--scans-memory-mib`: a quarter of what the reader's memory leaves beside
  what it keeps, 1,484 or 1,420 MiB of 8 GiB). A row group is read when there
  is room for what its footer says reading it holds: what is fetched of the
  columns asked for, a page of each opened, and two batches of its rows. One
  for which there is no room waits, and is never given up: a question that
  reads every row of a large table goes on more slowly beside others like it.
  Those that wait take turns by question ([long questions beside short
  ones](#long-questions-beside-short-ones)). A question whose answer is read
  slowly keeps the room of the row groups it has open until it ends or runs out
  of time (`--max-seconds`).
- **The tables it was asked about**, where it finds its tables through the
  catalog, up to `--tables-kept` of them (4,096): the version, the list of
  files and the counters of each, some 81 KiB for a table of one small file, so
  some 325 MiB of 4,096 such. Past that number those asked about longest ago
  are let go of, and so they are where the tables kept take more than
  `--tables-kept-mib` (256 MiB of 8 GiB) of themselves, which is some 3,400
  tables of 40 files each. What is kept of the files named in the gathered
  manifests read for them, some 250 bytes a file, is not counted in that, so
  tables few and of many files may hold up to about one and a half times the
  setting beyond it. Asked about the three tables of 16,380 workspaces in
  turn, a reader held 407 MiB, and a question took what it took of a reader
  asked about one (`select 1` 0.16 ms where it was 0.14, one row 0.40 ms
  where it was 0.34 to 0.44 from one start to another); told to keep all of
  them (`--tables-kept` and `--tables-kept-mib` both 0) it held 3.1 GiB and was
  as quick. The first question about a table that was let go of finds it again
  as it is by then: with the table in an object store a `count(*)` took 46 ms
  where it takes 0.35 ms of one that is held, and one row 72 to 77 ms; on a
  local disk both took under a millisecond. Where the same questions go about
  more tables than are kept, `siglake_query_tables_let_go` rises with every one
  of them, and the number is worth raising by what the reader's memory allows.
  Up to 1.0.2 a reader kept every table and read the counters of all of them
  for each question, 0.9 s of it after 16,380 workspaces.
- **What is not counted**: what is fetched from the store for an index and
  has not yet become sets of rows, what each stream of each question has
  set up, an answer being sent, and what the allocator holds beyond what is
  in use. Nor all that the steps take: long texts that a scan has read and
  copied out are some 2.3 GiB in a reader of 8 GiB, a third of it beyond what
  its scans' room counts. It is not little: asked one at a time, each of a
  reader just started that keeps nothing, the hard corpus's 57 questions had
  their readers hold 13.4 GiB more than before the question, summed, where
  4.8 GiB were counted for them (a part of the difference is what a reader
  reads once of a table).

So three rules go by the memory the process holds (its resident memory, as
the system says it), whatever is counted:

- Past four fifths of the reader's memory (`--memory-high-mib`) no row
  group is started while another is being read. The scans wait for memory
  to be given back, one row group at a time going on.
- Past fifteen sixteenths (`--memory-full-mib`) no question is counted more:
  the one that asks for more is given up (507, kind `memory`), and what it
  held is given back. That is so of a short question too that asks in that
  moment. Its asker is told in the reader's words ("no question is given more
  while the reader holds what it does") or in those of the step that asked,
  which begin `Resources exhausted`: go by the kind.
- Past it the question that holds the most is given up as well, whether it
  asks or not (`--no-memory-watch` does without). A thread of the reader's
  own looks every 10 ms while questions are under way, every 2 ms past three
  quarters of the mark. Which question holds the most the allocator tells: it
  counts what each one's tasks take and give back, whatever step they are in.
  What a question held is taken to be on its way back for up to 0.4 s before
  another is given up. Where the memory is not the questions', what the
  reader keeps between them is let go of instead. `/metrics` counts both
  (`siglake_query_memory_full_given_up`, `siglake_query_memory_full_let_go`),
  and the refusal says what the question held. It is the last line: a step
  is not stopped in the middle, and [what can still end a
  reader](sql-endpoint.md#what-a-question-may-take) is told there.

A reader past the first mark that is asked more heavy questions than it has
memory for answers next to nobody for as long as that lasts, short questions
too. One row group at a time is read in the whole reader, and every other
waits for its turn: with 24 askers of a funnel over many steps and 15 of short
questions, a reader of 8 GiB gave no more than five answers to the first in
110 s and 2 to 4 a second to the others, one of which waited 43 s for what
takes 5 ms; 55 s has been seen. It is so in every release.
`siglake_query_scans_waiting_row_groups` in the thousands, with most of the
processors idle, is that. More memory or more readers are what it wants, and
fewer questions at once (`--max-questions`, [holding long questions
apart](#holding-long-questions-apart)) keep it off.

**Two settings to be tried where many heavy questions share a reader with short
ones.** Give both or neither:

- `--memory-high-mib` at the value of `--memory-full-mib` (7680 on a reader of
  8 GiB) has questions refused instead of all waiting for one row group at a
  time.
- `--memory-waiting` at two for each thread (32 on 16) has a question refused
  for memory wait for what others hold. While others hold an eighth of what
  there is or more, one that is refused gives back what it has, stands in a
  line, and is begun again when there is a quarter more room than it had: the
  first that came first, but one that had next to nothing (a 64th of what there
  is) goes as soon as there is room. One that waits holds nothing, is none of
  `--max-questions`, and is told the refusal after all when it has waited
  `--memory-wait-ms`, when `--memory-waiting` wait before it, or when its own
  time is over. An answer that waited says how long in its `stats`
  (`waited_for_memory_ms`). A question is refused at once, as without it, where
  nobody else holds much, for its answer's size, and where its rows are sent as
  they are read (`application/x-ndjson` and its kind): what was sent cannot be
  taken back.

**`--memory-waiting` has a fault that is known and not mended.** A question that
is begun again and refused a second time waits until `--memory-wait-ms` is over
and is then refused, even when nothing else holds memory: the room it was given
the first time is counted as taken still while it waits. The figures below were
measured with this fault in, and whether they change once it is mended is not
known.

Six loads were run with both and with neither, on readers of two sizes, three
rounds of a minute each beside 15 askers of short questions: 24 askers of a
funnel of 20 steps, 60 of a sort of every row by its text, 16 that put together
the texts of seven groups, 16 of a grouping by five million texts, 24 of
`count(distinct body)` over 37 GB, and 26 of them mixed. Each pair of figures is
with neither, then with both. Refused is refused for memory (507). Where all
places were taken (`--max-questions`, 64 and 32 of them) short ones were told to
come back as well (503), and asked again at once: that is not in the tables.

8 GiB, 16 threads:

| Load | Heavy answers | Short answers | Short ones refused, of 100 | 99 of 100 short ones within | Half within | Longest |
|---|---|---|---|---|---|---|
| funnels | 21, 333 | 5,115, 17,438 | 18.3, 0.8 | 12.9 s, 0.98 s | 11 ms, 38 ms | 54 s, 4.9 s |
| sorts | 6,256, 10,041 | 18,955, 30,460 | 0.8, 0.1 | 0.41 s, 0.38 s | 58 ms, 57 ms | 0.8 s, 0.9 s |
| texts put together | 154, 855 | 22,279, 84,517 | 0, 0 | 0.74 s, 0.21 s | 40 ms, 24 ms | 1.7 s, 1.1 s |
| grouping | 5, 489 | 63,747, 160,812 | 6.3, 0 | 0.13 s, 0.06 s | 33 ms, 15 ms | 0.2 s, 0.4 s |
| different texts | 0, 0 | 5,993, 17,019 | 0.4, 0.04 | 6.1 s, 2.8 s | 12 ms, 14 ms | 8.3 s, 4.6 s |
| mixed | 221, 1,018 | 5,294, 43,331 | 0.06, 0.16 | 8.2 s, 0.84 s | 11 ms, 23 ms | 10 s, 3.1 s |

4 GiB, 8 threads:

| Load | Heavy answers | Short answers | Short ones refused, of 100 | 99 of 100 short ones within | Half within | Longest |
|---|---|---|---|---|---|---|
| funnels | 10, 81 | 3,157, 9,362 | 10.1, 4.5 | 19.6 s, 1.6 s | 20 ms, 93 ms | 37 s, 7.4 s |
| sorts | 989, 1,058 | 8,864, 11,388 | 1.8, 2.2 | 0.37 s, 0.37 s | 60 ms, 68 ms | 0.6 s, 0.7 s |
| texts put together | 4, 370 | 24,023, 99,943 | 0, 0 | 0.43 s, 0.14 s | 83 ms, 22 ms | 0.7 s, 0.5 s |
| grouping | 0, 0 | 52,431, 129,583 | 10.1, 0.06 | 0.14 s, 0.07 s | 41 ms, 21 ms | 0.2 s, 0.8 s |
| different texts | 0, 0 | 5,071, 23,895 | 1.4, 1.5 | 1.7 s, 0.96 s | 20 ms, 23 ms | 3.0 s, 2.4 s |
| mixed | 36, 313 | 3,951, 22,526 | 4.2, 3.7 | 2.6 s, 0.89 s | 22 ms, 51 ms | 3.6 s, 2.5 s |

No answer differed. The two are no default because one of the five bounds that
were written down before the run did not hold: that no more than 1 of 100 short
questions be refused with them. It held in every load at 8 GiB, and at 4 GiB it
did not in four of the six. So they are to be tried, and not recommended, on a
reader of 8 GiB and 16 threads that is asked like this, and on one of 4 GiB only
where one short question of 20 may be refused; and on either with the fault
named above, by which a question refused twice is told so only when its wait is
over. No other size was tried. What they cost: the time within which half of the
short questions are answered is up to five times as long, some are refused that
waited before and were answered, as in the mixed load at 8 GiB (69 where 3
were), work is done twice, and a refusal of a heavy one comes up to 10 s later
than it did.

They do not keep a reader alive. That of 4 GiB was ended by the load of
different texts in two of three runs with neither and in one of three with
both, and by the mixed load in one of three with neither. That of 8 GiB was
ended in none of these, and has been by the different texts in others ([what can
still end a reader](sql-endpoint.md#what-a-question-may-take)).

`--memory-waiting` alone, with the first mark where it is unless told, had
short questions wait longer: of a hundred, one waited 28 s and more, for 14 s
without. `--memory-high-mib` alone can be given to a reader of 1.0.1: under the
load of funnels one answered the short questions 3,600 to 3,700 times in 110 s
where it had 250, and the funnels no more often (5 and 6 times). No other load
was run on a 1.0.1 set so.

What a question gives back is the allocator's before it is the system's
again. The allocator has no clock of its own. What is freed waits in
the arena it lies in (one of the stretches of memory the allocator has
from the system), and once a second has passed since the first of what
waits in an arena was freed, all that waits there is handed on, however
lately the rest of it was freed. That is done a few arenas at a time,
and only when one of the reader's threads gives the occasion: when it
gives back a page of memory that has emptied or leaves a page to the
other threads, when it ends, now and then as it allocates, or when it
is asked to. A
reader at work does that all the time. One with nothing to do did it
now and then, or not until its next question, and that question waited
while its own thread handed the memory on: after a trace asked for by
its id that had read 1.8 GiB of footers, a reader asked nothing else
held 5.0 to 5.8 GiB still, and the count asked two seconds later took
37 to 84 ms where it takes 2, `begin_ms` saying 35 to 82 of them. So
for three seconds after a question ends a thread of the reader's own
(`give-back`, which answers nobody) gives the allocator its occasion a
hundred times a second, and asks it for no more than has come due: that
reader holds 3.0 to 3.1 GiB two seconds after the trace, the count
takes 2 ms, and the thread ran 0.02 to 0.16 s for it. The three seconds
are counted from the letting go that follows a question's end, and
begin anew at each later one. An answer sent whole is freed later than
that: its rows when they have been written out, its reply's bytes when
they have been sent. Where the sending ends more than two seconds after
the last such letting go, what the answer held comes due when the
thread has gone to rest, and the next thread to give the occasion
hands it on, as before. A question asked
in the seconds after a heavy one can still wait for the allocator's own
handing on, with that thread as without it: its own thread frees memory
and may come to what is due first. Of counts asked every 10 ms for four
seconds after that trace about 0.3 per cent waited over 20 ms either
way (22 of 7,101 with the thread, 28 of 7,102 without), the longest
about a tenth of a second (111 ms with it, 77 ms without). Until the
memory is handed on
the reader holds it still, and a reader past the second mark
gives up what asks for memory with nothing counted to any question. So
where the reader is past that mark when a question is to be told that it
was given up or failed, it has the allocator hand back the room it
holds that was freed whole before the reply is sent, and its log says
what the reader held before and after and how long that took. The reply
waits for it, no later than the question's own time. What is handed
back is the room that emptied and went back to the allocator, whichever
thread freed it; what is free inside room that a thread still has in
use stays with that thread until it empties. On a machine of sixteen
processors
that was 0.4 s (0.2 to 0.5) where 19.2 GiB were handed back and 0.6 s
(0.4 to 0.7) where 31.5 GiB were; a question of two seconds asked the
moment the reply arrived was given up by the mark in 9 of 40 without it
and in none of 40 with it. With the reader's own thread as well, in
none of 40 again: one of those replies found the reader past its mark
(19.6 GiB held, 18.1 GiB handed back in 0.4 s), and at the others it
had come under the mark before the reply was made. A reply made with
the reader under the mark asks nothing, so a question sent at once
after it can be given up by the mark before what was freed is handed
on: once in 80 such pairs at a mark of 9.8 GiB, near what the failing
question left held (the reader held 9.0 GiB when the reply arrived,
the question after it was given up a third of a second later, and its
own reply had the allocator asked). The allocator is asked (`mi_collect`,
forced) one at a time, on a thread of its own from those the reader
keeps for work that blocks, and not again until a second after the last
asking ended.
Replies that fail while it is asked wait for that asking and make none
of their own after it; those that fail in the second after it are sent
at once. So a reader that gives up many questions a second pays for one
asking, then a second without. A reply whose question has no time of
its own waits for the asking under way to its end, which nothing else
bounds. An asking may hand back next to nothing: the allocator lets one
thread at a time go through the room it holds, and an asking that comes
while another thread does so passes that room over. The line in the log
shows it, with nearly the same figure before and after, and no other
asking is made for a second. Any thread of the reader's but one may be
that other thread: the allocator goes through its room unasked on a
thread that frees or allocates, where something has come due, on a
thread that ends, whatever is due, and on one whose allocation found
no room, and those are the threads that answer questions and the ones
that answer nobody alike. That meeting is as it was. The reader's own
thread is the one that may not: the reader asks its
allocator on one thread at a time, so an asking that comes in that
thread's turn waits for the turn's end and then goes through the room
itself. The longest turn seen lasted 0.23 s, in the second after a
sort that left the reader with 34 GiB, which the thread handed on in
four or five turns; after a trace that left it with 6 GiB, 28 ms.
With a question that takes nothing ended at most 2.4 s before
the failing reply, so that the thread was giving when the reply asked,
48 replies of 80 had the allocator asked (all 40 at a mark of 2.9 GiB,
8 of 40 at 9.8 GiB) and none of the askings handed back next to
nothing: 1.6 to 3.0 GiB of 3.0 to 3.6 held in 19 to 79 ms at the first
mark, 8.3 to 9.0 GiB of 9.9 to 10.6 in 0.16 to 0.34 s at the second.
These are as they were without that rule, in 46 askings: the rule
changed nothing that was measured, and is there so that the thread and
an asking cannot meet. These figures are of a reader with one
asker: neither a reader
that gives up many questions a second nor what an asking costs the
questions at work at the time is measured. An asking costs also where there
is little to hand back because the reader is past the mark for what its
questions hold: about a tenth of a second, 0.2 s at the most, with
20 GiB held. A question that ends well is not held for the allocator,
nor is one begun again: what it freed is handed on when the allocator
next has the occasion, and what asks for memory while the reader is past
the mark for it is given up; that reply, a failed one, has the allocator
asked. A reader left alone after a sort that ended well and left it with
32.4 to 34.5 GiB held 0.9 to 1.9 GiB a second after the answer, in
nine rounds of nine, and no more until the next question came a minute
after the answer: its own thread had handed the rest on. Without that
thread such a reader (33.8 to 35.4 GiB at the answer) held all of it
3 s after, in nine rounds of nine; at 10 s it held under 2 GiB in
seven, 7.5 GiB in one, and 31.5 GiB in one, which held that still when
the next question came after the minute. That one was among the four
rounds of a reader told not to look for newer versions of its table
(`--follow-ms 0`); in the other five it looked once a second. With the
thread the four are as the five. The
question asked after the minute was answered in all nine: the reader
was under its mark each time, as a question that ends well mostly
leaves it, since it is given up if it asks for more past the mark.
A question that comes within a second of a large one's end may meet
the mark all the same, for memory that the one before has freed and
the allocator has not yet handed on: of 32 asked the moment the answer
arrived of a sort that had filled the reader to its mark, 1 was given
up (507). The reader has that memory handed back before it sends such
a refusal, in 0.1 to 0.7 s, so the same question asked again a second
later may be answered.
A reader with no mark (`--memory-full-mib 0`) asks nothing of its
allocator.

A reader is given a limit by its container, and one past it is killed with
every question it had under way. `scripts/reader_bounded.py` runs a reader
in a control group with such a limit on a machine. A reader just started
in a group of 8 GiB on 16 processors, with `MIMALLOC_ALLOW_THP=0`, asked
without pause of a table of 500 million rows for a minute or two:

| questions | askers | the group held, at the most | given up for memory | answers | half within |
|---|---|---|---|---|---|
| the hard corpus's 57 | 48 | 4.6 to 5.3 GiB | none | 57 to 59 a second | 0.43 to 0.46 s |
| | 96, of which 64 are answered at once and the rest told to come back | 5.4 and 6.2 GiB | none | 56 and 59 a second | 0.67 and 0.65 s |
| six that read the text of every row | 6 | 1.0 GiB | none | 44 in 110 s | 18.5 s |
| | 12 | 1.3 and 1.4 GiB | none | 67 and 68 in 150 s | 37 s |
| | 48 | 2.7 and 2.8 GiB | none | each took longer than the two minutes its asker waited | |
| the 57 and the six, mixed | 48 | 6.1 to 6.5 GiB | none | 10 a second | 1.0 to 1.1 s |
| | 96, of which 64 at once | 6.4 and 7.0 GiB | none | 8 a second | 0.34 and 0.59 s |

The reader was not killed in any of them, whether it was told its table or
found it through the catalog, and none of its questions was given up.

On a cluster, with this release's image, reader pods of 8 GiB just started
and the askers outside it through the load balancer, the table found
through the catalog (17 December; `results/reader-cluster.jsonl`): the 57
from 48 askers on two pods, which the autoscaler made four, at 132 answers
a second; from 96 askers on four pods at 227 a second; the 57 mixed with
the six scans from 48 and from 96 askers; and the six scans from 12. No
pod was killed or started again and no question was refused; a pod held
3.7 to 4.6 GiB at the most under the first four and 2.0 GiB under the
scans, as its `/metrics` said every two seconds. The pods of 0.1.0-test.8
were killed within twenty seconds of the first of these.

What the rule of a MiB costs: scans of the same long column asked at once
no longer share what they read of it. With ranges of any length kept
(`--storage-cache-range-kib 0`) the six scans from 6 askers gave 57 answers
in the 110 s (half within 15.0 s) and from 12 askers 85 and 86 in the 150 s
(28 s), more than a quarter more, and from 48 askers 110 answers in 110 s;
the reader then held 3.3, 3.7 and 4.9 GiB. Mixed with the 57 from 48 askers it held
7.1 to 7.7 GiB, and in three runs of four 11 to 17 questions of about 850
were given up for memory by the second rule above, which is what kept it
from being killed. The benchmarks' questions take as long either way, with
all that is read kept (Hippodrome 20.2 and 20.9 ms against 20.1 and 20.5,
the hard corpus 18.8 and 21.3 against 21.2 and 19.7).

The group's count is more than the process's own memory by the transparent
huge pages the allocator has given back in part: a huge page is counted whole
until all of it is given back. With `MIMALLOC_ALLOW_THP=0` in the reader's
environment the two are the same, and the manifests set it for the reader
pods: set it for any reader that is given a limit. It costs the benchmarks'
questions nothing cold or under the warm rule, and a twentieth with all that
is read kept. The allocator gives memory back to the system a second after it
is free (`MIMALLOC_PURGE_DELAY`, in milliseconds). A quarter of a second
costs nothing that was measured (the 57 from 48 askers at 59.1 and 58.6
answers a second against 60.4 and 58.3, one asker's times the same) and is
not set; at once (0) cost more than a fifth of the answers a second (45.5
against 58.9).

How it came to this. Before 0.1.0-test.8 what an index holds was counted
nowhere, and reader pods of 8 GiB were killed on a cluster within twenty
seconds. That release counted it, and its readers were killed still:

- A reader that finds its table through the catalog, as the cluster's do,
  made the plan for the first questions before it had read the table's
  list of files, so each was planned as a scan of every row. One such
  question costs little; 48 at once had the reader hold 12.9 GiB within
  six seconds. A table found is now read before a plan is made with it.
- What scans read was counted nowhere. 48 askers of the six scans killed a
  reader of 8 GiB within seconds; they now wait for room.
- The Parquet reader keeps the columns a filter looked at, up to 100 MB a
  row group being read, to read them once: a question for the newest 100
  rows with long text held 5.9 and 6.0 GiB with it and 2.1 and 2.2 GiB
  without, in the same time (3.5 and 3.6 s against 3.7 and 3.5). It is
  off.
- With all that, the mix of both loads still ended a reader of 8 GiB,
  which then held far more than it counted. Hence the first two rules that
  go by what the process holds, and the rule of a MiB. The third is 1.0.2's.

## Kubernetes

`deploy/k8s` is a kustomize base, components and overlays:

| | |
|---|---|
| `base` | One table: ingest a StatefulSet with a volume a pod for its log, compactor and readers Deployments, a Service in front of ingest and of the readers, an autoscaler for ingest and for the readers. |
| `components/tables` | Several tables in place of one: ingest takes all three kinds under `SIGLAKE_TABLES_ROOT`, the compactor every namespace of the catalog, the readers any table by name. Needs the catalog. |
| `components/tokens` | Mounts the Secret `siglake-tokens` (key `tokens.json`) into ingest and the readers. A token is added or taken away by changing the Secret, and no pod is started again: on the test cluster a new token was taken by both ingest pods 27 s after the Secret changed. |
| `components/limits` | Mounts the ConfigMap `siglake-limits` (key `limits.json`) into ingest: what each workspace may send a pod a second. A limit is changed by changing the ConfigMap, and no pod is started again. Each pod holds a workspace to the limit by itself. It renders, and has not been applied to a cluster. |
| `components/own-measures` | The readers' and the compactors' autoscalers go by the pods' own measures in place of processor use: the questions a reader has under way (8 a pod) and the rows of old files that wait for a compactor (100 million a pod). Only where the cluster has something that reads the pods' `/metrics` and an adapter that serves the two to the autoscalers (`custom.metrics.k8s.io`): the pods carry the `prometheus.io` annotations, and `adapter-rules.yaml` beside it is the two rules as prometheus-adapter takes them. List it after `components/tables`. |
| `components/peers` | The readers answer a question in parts ([a question answered by several readers](#a-question-answered-by-several-readers)): a headless Service `siglake-query-peers` whose name answers every ready reader, `--peers-name` in the readers' arguments, and the secret they know each other by, the key `secret` of the Secret `siglake-peers`, which has to be there. A reader the autoscaler adds is asked for parts within 5 seconds of being ready, and one it takes away finishes the parts it has under way. It renders, and has not been applied to a cluster. |
| `components/catalog-ca` | For a catalog database whose certificate the machine's own authorities do not vouch for, as a managed database's, signed by its provider's authority: every pod checks the certificate against the key `ca.pem` of the Secret `siglake-catalog`. |
| `overlays/aws` | EBS gp3 volumes for the log at 8,000 IOPS and 350 MiB/s, the pods' IAM role, and two network load balancers, for senders and for those who ask from outside the cluster (they need the AWS Load Balancer Controller). The namespace is labelled so that the controller holds a new pod not ready until its load balancer passes it connections. |
| `overlays/eks-test`, `overlays/eks-test-tables` | The test cluster of `infra/eks-up.sh`, with the sender and a Postgres for the catalog inside it; they name this release's image. |
| `overlays/eks-outside` | The same cluster with nothing in it but the three roles: senders and askers outside it through the load balancers, each with a token, several tables, and the catalog's database outside it over TLS. It names this release's image. |
| `overlays/eks-measures` | `eks-outside` with `components/own-measures`, for a cluster given a Prometheus and its adapter by `infra/eks-measures.sh`. It names this release's image. |
| `overlays/single-node` | One of each on one machine. Renders; not yet applied to a cluster. |

An overlay of your own names the image and the table or the tables' root:

```yaml
resources: [../../base]            # or ../aws
components: [../../components/tables]
images:
  - name: siglake
    newName: ghcr.io/siglake/siglake
    newTag: <version>
configMapGenerator:
  - name: siglake
    behavior: merge
    literals: [SIGLAKE_TABLES_ROOT=s3://my-bucket/tables, AWS_REGION=us-west-2]
```

The catalog is the Secret `siglake-catalog` with the key `url`, given to all
three kinds of pod. A URL that says `sslmode=require` is reached over TLS,
with the database's certificate and the name it is for checked; where the
certificate is signed by the provider's own authority, add
`components/catalog-ca` and put the authority in the Secret as `ca.pem`.
Tables are made as above, from any pod or machine that has the catalog and
the store.

The base names no number of pods. The autoscalers do: two ingest pods and
two readers at the least, and one compactor unless `components/tables`
gives it an autoscaler. A number in the manifests would be put back each
time they are applied, and take away the pods an autoscaler had added.

What was tried on a cluster (EKS, six m8gd.4xlarge, 15 December): two ingest
pods took 4.6 million rows a second (3,630 MiB/s) from one sender and four
about 9.8 million (7,700 MiB/s); pods were replaced in turn, deleted with no
time to finish, scaled away and one's machine terminated under load, and no
row was lost. A pod whose machine is lost is placed elsewhere in ten seconds
and then waits about six minutes for its volume.

On 16 December the released image `0.1.0-test.3` ran there as
`overlays/eks-outside`, on five machines, with the sender and the asker on a
machine outside the cluster and the catalog in a Postgres outside it that
answers over TLS only (`scripts/eks_outside.sh`):

- A billion log records went through the load balancer at 4.4 million rows
  a second (3,436 MiB/s), into two ingest pods and a third the autoscaler
  added, then 20 million spans and 50 million data points. No request
  failed, and each table was counted the same by DuckDB and by both readers
  through their load balancer.
- Each OTLP endpoint, over HTTP and over gRPC, and the readers refused a
  request with no token, with one nobody has and with one for another
  workspace or another right.
- The database was stopped for 91 seconds under 4.9 million rows a second
  (3,833 MiB/s). No request failed or waited past its time, and no pod was
  started again or left its Service. The three ingest pods held 6.4 to 13.8
  GiB of their logs waiting for a commit, of the 49 each may hold, and 16.3
  to 20.5 GiB of memory at the most; 19 seconds after the database came
  back less than a GiB waited. A reader went on answering for the table it
  knew, and of a table new to it said to ask again (503, kind `catalog`).
- Every ingest pod was replaced in turn under 2 million rows a second,
  twice, and each time every row acknowledged was counted and the sender saw
  no error. Without the namespace's label the three were replaced in 50
  seconds, and for ten of those the load balancer held none of them healthy;
  with it they were replaced in 154 seconds and it never held fewer than
  two.

On 17 December, on six machines, with the images of `0.1.0-test.7` to
`0.1.0-test.9` as `overlays/eks-measures` and everything else outside the
cluster as before:

- The database was stopped for 91 seconds under 4.6 million rows a second
  (3,580 MiB/s), with the ingest pods' readiness asking `/readyz`. A third
  ingest pod, started 15 seconds after the database went, waited, not
  ready and given no rows, and was ready 11 seconds after it was back; the
  two that were serving stayed ready and went on taking rows. No request failed, no pod was started again, and the 800 million
  rows acknowledged were counted by DuckDB (`scripts/eks_outside.sh away`).
- The readers' autoscaler by the questions under way
  (`scripts/eks_measures.sh`): 48 askers of the hard corpus's 57 questions
  had it read 10 to 13 a pod where a pod is to have 8. It asked for a third
  pod 34 seconds after the first question and a fourth 15 seconds later,
  the first of them was ready and answering at 69 seconds and all four at
  84; 203,543 questions were answered in seven minutes, 484 a second. It
  went back to two pods five and a half minutes after the last question.
- The compactors' autoscaler by the rows that wait: four billion log
  records into eight workspaces at 4.4 million rows a second (3,473
  MiB/s), each compactor held to two merges of old files at once so that
  one was not enough. Rows first waited 135 seconds after the first was
  sent, 233 million at the most; the autoscaler read 117 million a pod at
  175 seconds, and the second pod was ready within five seconds and kept
  38 of the 75 tables, with a merge under way, five seconds after that.
  Ten minutes after what waited had fallen under one pod's share it took
  the second pod away, while rows were still being sent, and one compactor
  went on with at most 91 million waiting. Every merge was done 70 seconds
  after the last row was sent and DuckDB counted the four billion. Not
  held to two, one compactor had every merge of the same load done 53
  seconds after its last row.
- The readers' memory. A table of 500 million rows asked by 48 askers had
  the reader pods of 8 GiB of `0.1.0-test.7` killed for their memory, and
  those of `0.1.0-test.8` too, within twenty seconds each time. With
  `0.1.0-test.9` they are not: see *What a reader holds* above for what
  was found and for the five loads run against pods just started.

## When the catalog is away

Measured by `scripts/catalog_away_check.sh`: a server, a compactor and a
reader of one workspace, the catalog's database stopped for 90 seconds
under 1.5 million log records a second, and started again.

- **A server goes on taking rows** for the tables it has open, at the same
  rate and with the same latency, and acknowledges them: they are in its
  log and their files in the store, and their commits wait. When the
  catalog was back the first commit was made within about 2 seconds, and
  the 152 million rows that had waited were in the table 8 seconds after
  it. Every row acknowledged was counted in its table afterwards.
- **What that costs meanwhile** is the log, which grows by what is taken
  (216 MiB a second here, 20 GiB in the 90 seconds), and memory for the
  files kept for their merges, up to `--merge-keep-mb`: the server held
  12.4 GiB at the most against 7.6 GiB before. When the log behind rows not yet
  committed reaches `--max-uncommitted-mb` the server takes no more until
  commits are made again: a request waits four seconds for room
  (`--max-wait-secs`) and is then told to send again, with none of it
  taken. With the most at 4096 the server took rows for 20 seconds without
  the catalog and then told 144 requests of eight connections to send
  again in the 70 seconds that were left; the sender gave none up, and
  every row acknowledged was counted (`scripts/full_check.sh`). Told to
  let requests wait however long, it left one waiting 73 seconds.
- **A request for a table the server has not opened** is refused with 503
  and `Retry-After: 1`, as is every request to a server started while the
  catalog is away. Such a server starts all the same, says it is alive
  (`/healthz`) and says it is not ready (`/readyz`, 503) until the catalog
  has answered: on Kubernetes it is sent nothing meanwhile, and the servers
  that were there before go on taking rows.
- **A reader answers** for the tables it has read, from the last version it
  saw, and stays ready. So it does for a table it has let go of since
  (`--tables-kept`): of each it remembers where the metadata of that version is
  and which columns the table has, some 600 bytes (30 MiB of 50,000 tables),
  and reads it from the store again. If the version has been retired since, the
  question fails by the name of the file that is gone. A question about a table
  it has not read yet is told to ask again (503, `catalog`). A reader started
  meanwhile says that to every question, and is not ready until the catalog has
  answered.
- **A compactor** stays up, says once a minute that the catalog cannot be
  asked, and takes its merges up again afterwards.

**For an hour.** The same check with the database away for an hour under
200,000 log records a second (82 MiB/s): the server took all 720 million
rows at the rate they were sent, with a 99th-percentile latency of 5.2 ms,
and committed none of them. At the end 30.4 GiB of its log waited, under the
most that may (`--max-uncommitted-mb`): told nothing, that takes a disk which
has some 61 GiB for the log when the server starts, since the most is half of
that, and with less there requests are answered 429 before the hour is over.
Its memory rose from 2.2 GiB to 6.5 GiB over the first ten minutes and was
between 6.3 and 7.7 GiB from then on.
The first commit was made 0.4 seconds after the database was started, ten
seconds after that fewer than two million rows waited, and a minute after
it the server held 2.0 GiB again. The reader answered each of its 720
questions meanwhile. The compactor made three merge commits once the
database was back, one of 41.5 million rows from four files, and none
failed. All 788 million rows acknowledged were counted, none twice. A
program says that it cannot reach the catalog once and then once a minute.

**A database that takes connections and answers nothing**, as behind a
network that drops what it is sent, is known by the clock alone. A program
gives a connection five seconds to be made and a question ten to be
answered, then lets the connection go and treats the catalog as away; for
a second after a try that ran out of time no other is made, and whoever
asks is told at once. With the database's processes frozen for 90 seconds
under the same load (`HANG=1`) everything went as with it stopped: the
server took rows throughout, what needed the catalog was told to ask again
(a reader's questions after 0.6 and 1.0 seconds; five at the most), a
reader and a server started meanwhile were ready two seconds after the
database ran again, the first commit was made two seconds after it, and
every row was counted. The fourth test release, which had no such limits,
lost nothing either, and left each of those requests without an answer for
as long as the check waited, 30 seconds for a question and 60 for a
request.

**A server that ends while the catalog is away**
(`scripts/catalog_restart_check.sh`): killed with 200,000 acknowledged rows
of two tables in its log and started again with the database still away,
it stays up, alive and not ready, and tells a request to send again. When
the database is back it is ready within half a second, and both tables
held their rows 12 seconds after it with no request naming either. Told to
end instead of killed, it goes on trying to commit and does not leave by
itself: the check killed it after 60 seconds, and a pod is killed after
its `terminationGracePeriodSeconds`, 300 in the manifests. What it took is
in its log and is read back the same way. In this check the database was
stopped, and a database that is stopped holds nothing of a server that has
gone: where it runs and has the table's row locked, the next two parts say
what is different.

**A database that has something locked.** No statement that a program sends to
the catalog's database waits for a lock there for longer than five seconds: the
database then ends it, undone, and it is asked again. A commit that meets this
was not made and is tried again after half a second, with its rows in the log
meanwhile. So a table's row that another session holds stops that table's
commits for as long as it is held, and leaves nothing behind that is made later.
The commits of the other tables go on: one that waits is sent over a connection
of its own. A program has at most four connections to the database, where that
answers. (All this is at the default. With `SIGLAKE_CATALOG_LOCK_SECS` at 0,
below, nothing ends the statement, the other tables wait too, and the
connections are more.)

- While the row is held the log says `commit of metadata version … has failed
  for … s, and is still tried`, once a minute, with `another session of the
  catalog's database has it locked`, and `siglake_catalog_locks_waited_out`
  rises. It stays where it is in ordinary work. The statements that wait begin
  `SELECT set_config('lock_timeout'` in `pg_stat_activity`, with `UPDATE
  iceberg_tables SET metadata_location` after it, and `pg_blocking_pids` of one
  of them names the session that has the lock (where it names another of these
  statements, ask of that one). End that session (`pg_terminate_backend`) once
  you have seen whose it is: what it has not committed is lost with it. The
  programs need no restart.
- Where a whole table of the catalog's is locked, and not a row of it, as by
  `VACUUM FULL` or a long migration, everything goes at the worst as with the
  catalog away: a server takes rows into its log, a compactor waits, and a
  reader answers from the versions it last saw. The start of a server of one
  table waits for the lock, and so does a compactor. (The server does not listen
  meanwhile. By the manifests in `deploy/k8s`, and not tried: after ten minutes
  of it the server is ended, and started anew.) A server of several tables
  starts, and is not ready until the tables with rows left in its log are open;
  one that has a table of its own beside those that requests name (`--sink` and
  `--tables-root`) ends its start with an error, as it does with the catalog
  away. A request for a table that is not open yet is told to send again (503).
  Where a program has yet to connect, as at its start or once its connection was
  lost, one of those that ask waits for the lock, and the others are told after
  it that `the catalog at … was locked a moment ago`, in the log and in a
  reader's 503. That is the same lock. A line with `has it locked` can come
  before it or some seconds after, or not at all, as where the lock has gone by
  then: `siglake_catalog_locks_waited_out`, or of a reader
  `siglake_query_catalog_locks_waited_out`, has gone up all the same.
- `SIGLAKE_CATALOG_LOCK_SECS`, in the environment of each program, is that time:
  a number of seconds up to 3600, or 0 for no bound, as it was up to 1.0.4. With
  0 the rest is as it was too: the commits of the server's other tables wait
  behind the one that waits, and each server leaves a statement and a connection
  in the database every ten seconds or so until the lock goes. And where a whole
  table of the catalog's is locked, the start of a server of one table ends
  after ten seconds, as does that of a compactor of one table. (In a run, with
  one table's row locked for a minute, another table of the server had its next
  version only when the lock went, and after 45 seconds the server had four
  connections waiting there.) Leave it unless something of yours holds a lock
  there for longer by right. With more than 5, a commit that nobody waits for
  any more can be made that much later, and with 0 for as long as the lock is
  held. And with more than 5, or 0, a server that ends itself no longer waits
  for as long as the commits of its other tables may take.
- A `lock_timeout` for the role of servers and compactors, which was the advice
  for 1.0.4, is not needed any more and does no harm: what each statement says
  takes its place.

The bound was tried with Postgres 17. A database that hangs as it commits, and
not on a lock, is not bounded by it. By the code, not tried: a server has up to
two more connections there for each table that is open then, and a compactor one
more for itself, until the database is through with them.

**A server that is killed while a commit of it waits in the database** leaves
that commit there for some seconds at the most, where it waits for a lock: five
for one, nine where it waits for one after another. (That is at the default;
with `SIGLAKE_CATALOG_LOCK_SECS` at 0 it waits for as long as the lock is held.)
If it is made all the same, after the next start has read the log back, that
server finds it at its own next commit to the table: the table bears another
record of its log than the one it went by. It puts none of the rows in again,
says so (`commit failed: version … bears another record of the log …`) and ends
with status 1. **Start it again**, where nothing does so by itself: it goes by
that record then, and every row is in the table once. [What to
watch](#what-to-watch) has that line under "A server that stops at another
record of its log", with the two other cases in which it comes: in those see to
the cause before the server is started again. At the default, what a server that
was killed has left in the database needs no ending by hand.

Up to 1.0.4 such a commit waited for as long as the row was held, and was made
when the row was let go. The next server had committed the same rows by then,
and they are in the table twice. The [changelog](../CHANGELOG.md) has the whole
of it under 1.0.4 ("Not in it yet"), with how to see that it happened; no
command mends such a table.

While the row is held, or the database is away, a server that is told to stop
goes on trying and does not leave by itself. If it is killed then no row is
lost: they are in its log. With `--no-wal` they are lost.

**One program cut off while the others commit** is not what the checks above
are of: in each of them every program lost the catalog together. A program that
alone is cut off or held up between a commit and its answer has to find out
whether the commit was made. It asks the table's newest version, and the
versions before it for as long as upkeep has not deleted them, and mostly they
tell. Where they no longer do, it does not guess. At the defaults that takes
more than half an hour, or a store that refuses for a minute to give out an
older version while it gives out the newest:

- **A server with its log** knows its commits of rows by the log's record in the
  table. They are in the table once.
- **A merge, a drop of old rows or a gathering** is given up, nothing that it
  stored is deleted, and it is planned anew from what the table holds. The log
  says `a commit tried as version … of the table at … may be in the table or
  not`, and `siglake_commits_in_doubt` counts it.
- **A server with `--no-wal`** does not put the rows in again. **They are in the
  table, or they are lost**, and their senders were told that they are taken.
  The log says `rows may be lost: …`, with the times of the first and the last
  of them and the manifest that lists their files, `siglake_rows_in_doubt`
  counts them, and the server goes on. So put an alert on that figure, or keep
  the log.

Up to 1.0.4 such a program took its commit for another's. Upkeep of the table
then failed at that version, and the rows of a server with `--no-wal` could be
in the table twice. What of that a program of 1.0.5 mends by itself, and what
it does not, is under "Upkeep that deletes nothing" in [What to
watch](#what-to-watch).

## When the catalog's database is put back

The database says of each table which version is its newest, and nothing else
does. One that was restored from a copy, or that goes on from a copy which was
behind, names an earlier version, or has no row for the table. The programs see
it by what lies at the table's place. One that sees it makes no table over the
files of another, commits nothing on an earlier version than it knows of, and
says what to do. Not every one can see it: "What is not seen", below, has those
that go on. One of them is a start where a new table had been made in the old
one's place on purpose, and the database was put back to before that.

Look at what a program of the table says: the line names the version that is
there, with its rows, and has the command for the way back. (One that says that
the catalog `names another table under the name` has none: "Another table under
the name", below, has what to do.) **Run that command before anything is
restarted**, but not where the program that says the line was left running from
before a new table was made in the old one's place on purpose: there it puts the
old one back and leaves out every row of the new one. Nor where a start with
`--go-on-from-older-version` was made since the database was put back, also one
that failed: read "An earlier version" below to its end first, since the command
can take out of the table what that start has committed. Where a table has more
than one server, read "An earlier version" below before it: the last version can
be a later one than the line has, one of a release before 1.0.5 has to be killed
first, and one of this release may say a line after it whose command is not to
be run. A server names one table at a start, and the next is seen after it.
`siglake_tables_set_back` counts the tables of a program that are so now.

That no program says a line does not mean that no table was put back: a program
asks only when it next commits to the table or looks it over, and a second
server may not know of the later version. So where the database was put back,
look at each table also while its programs run: read which version the list
`metadata/current.files.json.zst` is of (`zstd -dc` shows it, under `version`),
and only then ask `siglake catalog where`. If the list is of a higher version
than `where` prints, and of the same table, the catalog names an earlier version
than was made, and `siglake upkeep`, run as below, is refused and has the line.
If it is not, a program may have written the list over since: steps 2 and 3 by
hand, below, tell. (Asked the other way round, a commit in between looks like a
table that was put back, and a metadata file of a higher number alone can be a
commit under way.)

**Where no program of the table is at work, start none in order to look.** Ask
first what the catalog names, with `siglake catalog where <namespace.table>`.
(Where a new table had been made there on purpose before the database was put
back, what follows does not tell: go by "What is not seen", below.)

- It says that the catalog `has no table` of that name. Run `siglake upkeep
  --table <the table's place>` with `SIGLAKE_CATALOG_TABLE=<namespace.table>`
  in its environment. Without a row it opens nothing and deletes nothing, and
  it ends with the line.
- It prints a file and a version. Look in the table's `metadata/` for a file
  `<N>-….metadata.json` of a higher number. If there is one, see which version
  the list `metadata/current.files.json.zst` is of (`zstd -dc` shows it, under
  `version`). Where that is higher than what `where` printed, run the same
  `siglake upkeep`, with the table's `--shape` and `--partition` where it is not
  one of logs in one piece: it is refused, deletes nothing and says the line.
  **Where the list is of no higher version, or is empty or not there, start
  nothing and go by the steps by hand below**: a start, a compactor and `siglake
  upkeep` would each go on from the earlier version without a word.
- There is no file of a higher number, but servers or compactors have run on
  that database since it was put back: the later versions may have been passed
  by then. Go by the steps by hand below, from step 2 on.
- There is no file of a higher number, and nothing has run on that database
  since it was put back: the table is as the catalog says, and its programs can
  be started.

What the line can say, and what to do:

- **No row.** Nothing is made and nothing is deleted. A server that is started
  on the table ends with status 1 and says so. One of several tables that has
  none of its rows in the log starts, and answers requests for it 503. One that
  was running ends at the table's next commit, with the rows in its log; with
  `--no-wal` it loses them. First see that the program asks the right catalog: a
  role with a schema of its own can have a second one (1.0.5 in the changelog,
  "Not in it yet"). Then run the command as the line has it, and start the
  server again:

  ```bash
  siglake catalog point <namespace.table> <metadata file>
  ```

  It first sees that the version is whole. (Where it ends with `Error: delete …`
  the catalog names the version already, and a list of files could not be
  deleted. Programs that waited go on from there within seconds, and the same
  command would take back what they have committed since. So stop every server
  and compactor of the table, ask `siglake catalog where <namespace.table>`, and
  run the command again with the file that it prints.) Then start every reader
  of the table again as well.

  For a new table in the old one's place, first end every server and compactor
  that has had the old one, and start none of them before the new one is made,
  but for the server whose start makes it. One that runs on with the old one
  open takes nothing of the new one. It says that the catalog `names another
  table under the name`. Where it cannot tell that this one was made later, it
  says that the catalog's database was put back, and the command in that line
  would put the old table back and leave out every row of the new one. (A server
  of several tables that has said `closed the table …` of it, and is sent no
  request for it between that line and the `forget`, has let go of it and can
  run on. But not where requests are to be sent again: it still knows those that
  it took, for ten to twenty minutes, and answers them as taken without taking
  their rows.) One that was left running all the same is to be ended and, once
  the new table is made, started again: it takes the new table then, and what a
  server took meanwhile is in its log, where it has one, and goes into the new
  table. (A server without a log that has rows does not end when it is told to:
  it has to be killed, and those rows are lost. "Another table under the name",
  below, has what to do first.)

  Then run the `siglake create-table …` that the refusal names, with the
  `--shape` and the `--partition` that it has there: without them a table of
  spans is made as one of logs, and one that is divided by days as one that is
  not. An `--index` or a `--retention-secs` that the old one had is not in it,
  and is to be added. A server's own table (`--sink`) is made anew by one start
  with `--make-over-old-files`; take that out again after it, or the table is
  made anew the next time that its catalog does not have it. The old table's
  rows are then gone for good: at its next look, within ten minutes at the
  default, upkeep deletes every data file of it that is more than a day older
  than the new table, and the others as they come to that age. Rows that a
  server's log still holds go into the new table: where they are not wanted
  there, see before the `forget` that the log has none (no file `.wal` is left).
  Start every reader of the table again.

  The start with `--make-over-old-files` forgets the requests whose rows are in
  the old table, so that one that is sent again to fill the new one is taken.
  `siglake create-table` cannot: where everything is to be sent again, end each
  server that had the old table, one that has closed it too, delete the
  directory `seen` in its log directory for that table
  (`<wal-dir>/tables/<namespace.table>/seen`, or `<wal-dir>/seen` for a server's
  own), and only then start it. While it runs, to delete that does not help.

  The start with `--make-over-old-files` forgets the requests, and deletes the
  old table's lists of files, before the new table is made. So change nothing in
  the catalog while it is at work: where the catalog has the old table again by
  then, the start says `nothing is made` and goes on with that one, without the
  memory of its requests and, it can be, without its list of files. What to do
  then is in the changelog under 1.0.5 ("Not in it yet"). A start with the
  setting that cannot read its tokens or its limits, or make the file of
  `--stats-log`, whose directory has to be there before it, ends before it
  forgets or deletes anything, and has not made the table. (In a run with no
  file of tokens 1.0.5 had made the table by then.)
- **An earlier version.** Where a new table was made in the old one's place on
  purpose, and the program that says the line was left running from before that,
  run no command and kill nothing else: end that program and start it again
  ("Another table under the name", below; it says this line only where it cannot
  tell that the table which the catalog names was made later). Otherwise, where
  nobody has run a command for this table since the database was put back (where
  somebody has, see "With a lower version" and "A second server", below), first
  kill each server and compactor of a release before 1.0.5, as is said below.
  Then see which version was the last before the database was put back, as the
  next paragraph says, and **run the command for that one at once, with the
  servers of this release at work, and start none before it.** It is `siglake
  catalog point` here too. Where a start with `--go-on-from-older-version` was
  made since the database was put back, also one that failed, read this part to
  its end before any command is run: the command can take out of the table what
  that start has committed.

  **The last version can be a later one than a line has.** Each program names
  the one that it made or read last itself. Another can have made a later one
  and say nothing yet: a server says the line only when it next commits to the
  table or looks it over, and a program of a release before 1.0.5 never does.
  The command does not say it either, so look before the first one. Where
  several programs say the line, go by the one of the highest version. Then look
  in the table's `metadata/` at the files `<N>-….metadata.json` that were stored
  after the file in its command and before the database was put back (a listing
  may show local time). Where some of them have a higher number than it, take
  the one of those that was stored last, written as the line writes its own,
  else the line's own. (What was stored after the database was put back is of a
  program that has gone on from the earlier version: the first of it has a
  number that was there already. A server that says the line stores none.)

  **With a lower version the rows that were committed after it are out of the
  table**, though they were acknowledged, and no log has them any more. The
  command ends well all the same. The server that has the later version, if it
  is of this release, goes on saying its line each minute, or says it when it
  next commits. Once something was committed since, the version that this line
  names has a higher number than the one of the first command. The line still
  says `and this program has version …` then, and only from the number of its
  own version on that the one named `was made without version … that this
  program has`. The two can have the same number, but the file in its command
  was stored before the database was put back. Where `siglake catalog where
  <namespace.table>` still prints the file of the first command, nothing was
  committed since: run the command of that line right away. Otherwise no command
  has both, since this one would take out in its turn what was committed since.
  Then stop that server and start it again, which puts in what its log has, and
  have sent again what had been committed after the lower version, as is said
  after step 6 below. Its start says nothing of those rows.

  The programs that say the line commit nothing on the version that the catalog
  names, and go on by themselves within seconds after the command. (One can say
  once then that `commit of metadata version … failed, and is tried again each
  half second`. That was the try under way, and is no fault of the command.)
  What a server takes meanwhile is in its log; one that has no log waits with
  its rows in memory, also when it is told to stop: do not kill it before. A
  compactor finds the later version by itself before it commits, where it has
  had it, or the table's list of files is still of it and that version's number
  is higher than the one that the catalog names.

  **A second server of the same table may not have read the later version, and
  then commits rows on the earlier one** without a word. With the first such
  commit the list by which it, its upkeep or a start would see the later version
  is gone (or, where that server is killed before it has written its own, is
  there, but nothing goes by it any more once the two versions have the same
  number): only a program that has that version still says so. What the second
  server commits before the command is out of the table after it, so do not wait
  to see whether it says the line. Do not kill it either: what it has not
  committed is in its log, and where something starts it again before the
  command, it commits that on the earlier version too, and those rows are then
  in neither the table nor the log. After the command one that has gone on from
  the earlier version commits nothing more, and says the line itself at its next
  commit. **Do not run the command that this line has**: it would take out of
  the table what the others have committed since. (Where the file in it was
  stored before the database was put back, see "With a lower version", above.)
  After the first command stop each server that had not said the line before it,
  and start it again. Where it has rows in its log that are not in the table it
  ends with status 1 and says how many, and its start puts them in. (With
  `--no-wal` one that has such rows does not end then. It has to be killed, and
  by the code they are lost.)

  **A server or a compactor of a release before 1.0.5 never says the line.**
  Kill it (SIGKILL) before the command, and keep whatever starts it again from
  doing so until the command was run. Its log keeps what it has not committed,
  and its next start reads that; with `--no-wal` those rows are lost. Told to
  stop, it would first commit them to the version that is left out.

  Where the command says that the catalog `came to say something else`, a server
  has committed meanwhile and nothing was changed: run it again. (Where that
  comes each time, kill the server that says no line, keep it from being started
  again until the command was run, and start it then.) Where it ends with
  `Error: delete …`, do not run it again as it is: that would take out of the
  table what the others have committed since. "No row", above, says what to do
  first. A server that was stopped before the command with rows that are not in
  the table ended with status 1 and has them in its log: start it, or any other,
  only once the command was run. Before it a start is refused where the list is
  still of the later version of the same table and that version's number is
  higher than the one that the catalog names, and only there.

  **In Kubernetes** a killed server is started again in its pod within seconds,
  and a pod that is deleted or scaled away is told to stop first, and then
  commits what its log holds. So where all the table's programs are of this
  release, kill and delete none before the command: see which version was the
  last, as above, run the command for it at once, and then start every pod of
  the table again, those of the compactor and the readers too. Where one is of a
  release before 1.0.5, or a server commits so often that the command changes
  nothing each time, take all of them down for it. Keep the database from the
  pods, scale the servers and the compactor to 0 (the autoscaler leaves a set
  alone that is at 0), and wait until no pod of them is left: with the database
  away none can commit, and one that waits for it is killed when its grace is
  over. Give the database back, run the command for the last version, and scale
  them up again, the servers to as many as there were: a pod's log is read when
  that pod is started again. (This paragraph is by the code, the manifests and
  what Kubernetes says of itself: it was not tried with pods.)

  The command takes the table to the version that it names. What another program
  has committed since to the one that the catalog names now is then out of the
  table: **no command puts two lines of versions together.** Where two programs
  name two different versions, each says its own, and one that says a line after
  the command has the other version. **Then start every reader of the table
  again.** One that ran on takes only a version with a higher number than it
  has, and can go on answering from the versions that were left out.

  A request whose rows are out of the table now is still answered as taken by
  the server that took it, and is not taken: neither the command nor a start
  changes that for ten to twenty minutes (a start that leaves later versions out
  by `--go-on-from-older-version`, or makes a table anew by
  `--make-over-old-files`, forgets its requests, also where it then fails; one
  that finds nothing to leave out or to make does not). Where such rows are to
  be sent again, the time for it is between the stop and the start of that
  server: delete the directory `seen` in its log directory then
  (`<wal-dir>/seen`, or `<wal-dir>/tables/<namespace.table>/seen`). Of a second
  server those are the requests that it took from shortly before the database
  was put back until the command, but for what its log still held: that it knows
  after its start, and does not take twice. Two other ways, and what would be in
  the table twice, are said after step 6 below.

  Where the earlier version is the one to keep, first run the command for each
  table that is to go forward. Then stop every program that writes the others
  (one without a log as above), and only then start their server, with the
  settings that it always has and `--go-on-from-older-version`, and with its
  port free: a start that fails can have made the choice all the same (below).
  Change nothing in the catalog while it starts. The setting is for every table
  the server opens, for as long as it runs: once the tables are open take the
  setting out and start the server once more. What was committed after the
  earlier version is out of the table then, and cannot be had back once upkeep
  has deleted its files. Start every reader of the table again here too. The
  requests that the server had committed are forgotten, so that one that is sent
  again is taken. Another server of the same table still remembers its own:
  delete the directory `seen` in its log directory before it starts
  (`<wal-dir>/seen`, or `<wal-dir>/tables/<namespace.table>/seen`).

  A start with that setting which ends with `--go-on-from-older-version is
  given, and the table … is not gone on with …: nothing is changed` has left
  nothing of that table out: so it is where `--index` is not the table's. (A
  server of several tables says `is gone on with` of each that it has gone on
  with: look for the others.) Nor has one that cannot read the tokens or the
  limits that it was given, or make the file of `--stats-log` (its counters),
  whose directory has to be there before this start: it ends with `read the
  tokens at …`, `read the limits at …` (without `read` where the file is there
  and does not parse) or `create` and the name of that file, before it opens a
  table. Put that right and start it once more with the setting, or, where the
  table is to be put forward after all, run the command. Where the start had
  said that a table `is gone on with`, go by the next lines, whatever it ended
  with. (A start of 1.0.5 that ended for one of these four had left the later
  versions out first: go by the next lines there too.)

  One that ends with `delete …` had begun: start it once more with the setting,
  which may find nothing left to leave out and says so then. And one that was
  ended before it said that the table `is gone on with` may have forgotten the
  requests already. One that said so and then ended with another error, as where
  its port is taken, where its log is damaged and it has `--wal-stop-at-damage`,
  or where another table of the same server cannot be opened (`opening the table
  …`), has done all of it: the next start goes on from the earlier version, with
  the setting or without. With it the start says that no later version `is known
  from its list of files`, since the one before it has deleted that list. If the
  table is to be put forward after all, start nothing first, and keep whatever
  starts the server again from doing it. Ask `siglake catalog where`. Where it
  names a later version than the one in the line `is gone on with from version
  …` of the first such start, take it that the start committed rows of its log
  there before it ended, as one does whose log takes longer than five seconds to
  read, before it finds its port taken: after the command they are in neither
  the table nor the log, and are lost unless they are sent again, as is said
  after step 6 below. To lose none of them, do not run the command, and start
  the server again once what it ended with is put right (as its port free), with
  the setting or without (what was committed after the earlier version is then
  out of the table, unless it is sent again). A request whose rows the later
  version has, sent again after the command, has them in the table twice.
- **Another table under the name.** The line says that the catalog `names
  another table under the name …, which was made at …, after the one that this
  program has`, with the version, the rows and the metadata file of the old one,
  and has no command. The program had the old table and ran on while a new one
  was made in its place. It commits nothing to the new one and deletes nothing.
  What to do goes by which of the two is to be kept.

  **If it is the new one**, end the program and start it again: it takes the new
  table then, and what a server took meanwhile is in its log, where it has one,
  and goes into the new table. Where everything is to be sent again, see first
  what "No row", above, says of the directory `seen`.

  A server without a log (`--no-wal`) has those rows in memory alone. They are
  lost with it, and only their senders can put them into the new table. It goes
  on answering requests for the table as taken, so turn the senders away from it
  as soon as it says the line. Then tell it to stop: it takes nothing more,
  commits what it has for its other tables, whose senders have to wait as well
  until it is started again, and does not end, since it waits with these rows.
  It says every ten seconds what it waits for: `stopping for … s: waits for …
  batches of rows to be committed` (or `1 batch of rows`). Once that names no
  segment and no file, and the number of batches is the same each time, kill it
  (SIGKILL). A merge that it names as well can be one of this table, which by
  the code does not end before that: do not wait for it. Then start it, and have
  the senders send again what it took for this table since shortly before the
  time in the line: without a log a server knows no request from before its
  start.

  **If it is the old one**, have it back at once. That is so where the catalog
  had lost the table, as after its database was put back, and a server then made
  a new one by itself: one of a release before 1.0.5, at its start or at a
  request for the table, or one that was started with `--make-over-old-files`
  left in its settings. Upkeep of a release before 1.0.5 deletes the old one's
  files, and so does any upkeep where the new one was made with that setting: at
  its next look every data file that is more than a day older than the new
  table, and the others as they come to that age.

  1. Kill (SIGKILL) every server and compactor of a release before 1.0.5 at
     once: it never says this line. Then kill every other one of the table that
     does not say it within a minute. Keep whatever starts them again from doing
     so until step 4, and let no job run `siglake upkeep` on the table before.
     (Told to stop, a server first commits what its log holds to the new table.
     Pods cannot be kept down one by one: take all of them down as is said under
     "In Kubernetes", above. What their logs hold goes into the table at step
     4.) **Leave those that say the line at work**: they go on by themselves
     once the old table is back, and a server then commits to it what it took
     meanwhile, one without a log too.
  2. The line has the metadata file of the version that its program has. Where
     several programs say it, go by the one of the highest version. Another
     program may have committed to the old table after that. So look in the
     table's `metadata/` at the files `<N>-….metadata.json` that were stored
     after that file and before the time in the line, which is in UTC (a listing
     may show local time). Where some of them have a higher number than it, take
     the one of those that was stored last, else the line's own. (Do not go by
     the number alone. A table that lay at this place before the old one can
     have left files of higher numbers, stored earlier, and the new table can
     have files of the same numbers, stored later.)
  3. Run `siglake catalog point <namespace.table> <that file>`, the file written
     as `siglake catalog where` writes the one that it names. It first sees that
     the version is whole, and prints its number and its rows: for the version
     in the line as many as the line says. Where it refuses the file, go by step
     3 of the steps by hand, below. Where it ends with `Error: delete …`, the
     programs that were left at work go on all the same: do not run it again as
     it is, "No row", above, says what to do first.

     Before you go on, see that each program that was left at work says that the
     catalog `names version … of the table … now, and it is gone on with`: a
     server that has rows to commit says so within seconds, another program when
     it next commits to the table or looks it over. One that says a line again
     instead has found that it was not the right file. Where that line has a
     command, run it. Where it says once more that another table is under the
     name, the file was one of the new table's, as can be where the clocks of
     the store and of the machine that made the new table differ: do step 3
     again with the line's own file. As long as step 4 was not taken nothing is
     lost by the wrong file. (Where no program was left at work, hold the number
     of rows that the command printed against what the old table had.)
  4. What was committed to the new table is out of the table now, and so is what
     a server that was started on it had in its log from before. No command puts
     it back: it has to be sent again, and a killed server that took it still
     answers it as taken. So where that is wanted, first delete the directory
     `seen` in the log directory of each server that was killed
     (`<wal-dir>/seen`, or `<wal-dir>/tables/<namespace.table>/seen`): what its
     log still holds it knows from there. Then start the programs that were
     killed, without `--make-over-old-files`, and every reader again. Have sent
     to each such server what it took since shortly before the file of step 2
     was stored, but for what the table has, which would be in it twice (after
     step 6 below, with two other ways). "The files of another table", below,
     says how to let go of the new one's files.
- **An earlier version that upkeep has deleted**, one that another replaced more
  than 32 minutes before (`--upkeep-keep-secs`; up to ten more until upkeep
  looks): so it is with any nightly backup. A start says `the catalog names …
  for …, which is not in the store`, and no command. Nothing is committed or
  deleted then. A server or a compactor of 1.0.5 that has been at work since
  before has the command in its line. Where no line has it, end the table's
  compactors, and every server of a release before 1.0.5 that works on that
  catalog: one that is started, or that is asked for the table, can make it anew
  after the next step. Run `siglake catalog forget <namespace.table>`, and then
  `siglake upkeep --table <the table's place>` with
  `SIGLAKE_CATALOG_TABLE=<namespace.table>` in its environment: it opens
  nothing, and ends with the line that names the newest version and the command.
  **Start no server between the two**, above all none that still has
  `--make-over-old-files` in its settings, which makes the table anew as well.
  (Where the command ends with `Error: delete …`, do not run it again as it is:
  "No row", above, says what to do first.) Once the command has gone well, start
  the servers, the compactors and every reader again.
- **Under another name.** Where the line says that the catalog has the place
  under another name, give the program that name (`--catalog-table`, or
  `SIGLAKE_CATALOG_TABLE`). Or change the name in the catalog, which is the one
  way for a table under `--tables-root`, since that is looked for at the place
  that its name gives: kill every program that writes the table, keep them from
  being started again, and then run the three commands of the line in their
  order. The second takes away what the first has said, so keep that. What a
  killed server has left in its log is read when that server is started again:
  start it once more, under the name that the table has then.
- **The files of another table** beside those of the table: a release before
  1.0.5 made the one over the other. Upkeep says so, names the other's newest
  version and its rows, and deletes nothing that no version of the table names
  while they lie there. The line has both ways. To keep the table as it is, run
  the `siglake upkeep … --orphan-secs 86400 --of-another-table` that it has, and
  again a day later for the younger files: the other table is gone with them. To
  have the other back, kill every server and compactor of the table (SIGKILL:
  one that is told to stop first commits what its log holds to the table as it
  is), keep them from being started again (for pods see "In Kubernetes", above),
  run the `siglake catalog point` of the line, and start them and every reader
  again. What was committed since the table was made anew is then out of it.
  Upkeep then says the same line of the table that was left, where anything was
  committed to that. Do not run its `point`, which would take the choice back:
  once you have seen that the old table is back, let go of the other's files by
  the `siglake upkeep …` that the line has, and again a day later. A request
  whose rows went out of the table so is still answered as taken, after the
  start too, and is not taken: what to do, best before that start, is said after
  step 6 below.

**What is not seen.** A start sees an earlier version by one file alone, the
list `metadata/current.files.json.zst`. Where the server was killed between its
last commit and that list, where the list is damaged or may not be read, where a
start with `--go-on-from-older-version` or `--make-over-old-files` has deleted
it (what is written there after that is of the version that the catalog names
then), or where the table has more than 200,000 files listed one by one, for
which none is written, a start goes on from the earlier version without a word,
and so do a compactor and upkeep. The other is a second server's commit of rows,
above. Then, and for a version that `siglake catalog point` refuses, go by the
steps below.

A third is a table that was made anew on purpose, where the database was put
back to before that: the catalog names the old table again, and a start, a
compactor and upkeep go on with it, by the code. Only a program that has the new
one says the line, and the command of that line is the right one. Without such a
program run `siglake catalog point` with the file `<N>-….metadata.json` that was
stored last in the table's `metadata/` before the database was put back. Do it
before upkeep looks. Upkeep of this release says that `the files of another
table lie at …` and leaves them, but not where the old table had itself been
made with `--make-over-old-files`: there, as with a release before 1.0.5, it
deletes the new one's files as they come to be more than a day old.

The time there is for this: what only the later versions name is not deleted
while the programs know of them. Once one goes on from the earlier version, what
both lines name is deleted 32 to 42 minutes after a commit on it has replaced
it, and the later version cannot be gone back to whole. What only the later
versions name goes then as well: at a look of upkeep what is more than a day
older than the oldest version kept, and the rest as it comes to that age.

How far this was tried: with the programs themselves, one run for each case, on
tables of a few rows on a disk of the machine, and the table's row set back or
taken out by hand. A compactor and a server that ran on while a new table was
made in the old one's place took nothing of it, in two minutes and in one, and
took it once they were started again. When the old table was put back in place
of the new one, the compactor went on with it. A server that had closed the
table took the new one without a start. Rows left in a log went into the new
table. After `Error: delete …` the same `siglake catalog point` a second time
took 2 of 17 rows out of the table again, and once the server had been started
anew no line said so; with the file that `where` printed all 17 were there.

A server without a log that had the old table, beside a new one that was meant,
committed the rows of its other table when it was told to stop, and waited.
After the kill and a start the requests that were sent again were in the new
table once. A table that 1.0.4 had made anew beside a server of this release was
had back twice, once at a version that another server had committed after the
one of the line. Every row of the old table was there, with those that the two
servers had in their logs, and what 1.0.4 had committed to the new table was
out.

A second server that had not read the later version was tried in four ways, each
with rows in its log. It had committed one row to the earlier version, and the
command was run while it was at work: 21 of 22 acknowledged rows were in the
table once it had been stopped and started again. The same, but killed and kept
down until the command was run: 20 of 21. In both the one that was missing was
that one row. The same, but killed and started again before the command: 17 of
22, since it committed what it had in its log to the earlier version too. And
where it had committed nothing since the table was put back, that start was
refused, and all 20 were there.

Two servers that had each committed a later version, one after the other, were
tried in three ways. With the command for the lower of the two versions 15 of 18
acknowledged rows were in the table at the end, and the three of the higher one
were in no log. With the command for the higher one all 18 were there, and both
servers went on by themselves. So it was too where the server that had made the
higher one had said nothing, and its file was found by the look at `metadata/`.

Not tried: pods, more than two servers, a second server without a log or of
1.0.4 beside a table that was put back, a compactor beside a table that 1.0.4
had made anew, a place where a third table had lain before, a table in a bucket,
and a database that was in truth restored or failed over.

### By hand, and where a release before 1.0.5 was at work

A program of a release before 1.0.5 notices neither, and one beside programs
of this release does the harm all the same. Rows are lost for good where such
programs just go on:

- **An earlier version.** The next commit of a server or a compactor is made on
  it. The rows committed after that version are then not in the table any more,
  though they were acknowledged, nor in the log of their server, and nothing
  says so. A reader that was running goes on answering with them until the
  table has passed the version it knows; one started since answers without
  them.
- **No row.** A server that is started on the table makes a new one in the same
  place, `at metadata version 1, 0 rows` in its log, and upkeep deletes the old
  one's files: at its next look all that are more than a day older than the new
  table, and the others as they come to that age. That look is ten minutes
  after the server's start, or, where a compactor was running already, whenever
  its next one is due, which can be at once. A server that was running ends
  itself at the table's next commit (`commit failed: metadata version … exists
  but cannot be read`), and does this when it is started again.
- **A version that upkeep has deleted**, one that another replaced more than 32
  minutes before (`--upkeep-keep-secs`; up to ten more until upkeep looks). By
  the code this alone is said: `the catalog names … for …, which is not in the
  store`. Nothing is committed or deleted then, and a server keeps what it takes
  in its log.

A restart of such a program brings nothing back, and in the second case it is
what does the harm. So look before anything is started on such a database:

1. **Kill the servers and compactors, and keep whatever starts them again from
   doing it.** A server that is told to stop (SIGTERM) commits what its log
   holds before it ends, onto the earlier version, but for one of 1.0.5 that
   says that it has a later one. Killed (SIGKILL) it has those rows in its log
   and reads them back at its next start; one with `--no-wal` loses them, and
   one with `--wal-sync none` can lose the last of them. A commit of it that
   still waits in the database can be made after that. One of 1.0.5 that waits
   for a lock ends there by itself: wait ten seconds before you go on, or five
   more than `SIGLAKE_CATALOG_LOCK_SECS` says where that was set higher than 5.
   One of an earlier release, or of a program that has that setting at 0, waits
   for as long as the lock is held: end it there, as the changelog says under
   1.0.4 ("Not in it yet", the entry on the rows of a commit that outlives its
   server).
   A database that is to be restored is best kept from the programs until they
   are gone: with it away none of them can commit, and a pod that is told to
   stop is killed when its grace is over. While no server, no compactor and no
   `siglake upkeep` runs, nothing deletes the files of a table.
2. **Ask for each table**, by the name that the programs' logs have for it (`the
   table … is kept in the catalog at …`). `siglake catalog where
   <namespace.table>` prints the file and the version that the catalog names, or
   ends with 1 and says that it `has no table`. (`siglake catalog list
   <namespace>` prints only the tables that have a row. Under `--tables-root`
   each table has a place of its own, `<root>/<namespace>/<table>`.)
3. **Find the file the table was at.** List its files
   `metadata/<N>-….metadata.json` by the time each was stored. N is the version,
   and each commit's is one more than the last. By the code a commit that failed
   can leave a file here too. So of the newest file, and of the two at a fall
   (below), see that the `manifest-list` of its current snapshot is in the store
   (a version from before the first rows has none). **Where the newest file's is
   gone and `where` printed that file, its commit was made: do not leave it
   out**, since to go back can take acknowledged rows out of the table. No
   server can open the table then (`manifest list … is missing`, or `table
   aggregates … are missing`). Copy what is gone from the same snapshot's file
   with a higher number, as the changelog says under 1.0.4 ("Not in it yet", the
   entry on a copy that lags), and go on with this step. Where another file's is
   gone, the commit was given up or made again since: leave the file out, and
   look again.
   But upkeep deletes such lists too: where no file stored before it has its
   list in the store either, there is nothing left to go back to: leave the
   catalog as it is. Leave it so too where upkeep of a release before 1.0.5 has
   looked at a table made anew, or any upkeep at one that was made with
   `--make-over-old-files`, and the old one had files more than a day
   (`--upkeep-orphan-secs`; with 0 none are deleted so) older than the oldest
   version that the new one still has: those are gone. By the code the old one's
   last `manifest-list` can still be there, but questions of that version would
   fail. (Upkeep of 1.0.5 leaves the old one's files otherwise, and says that
   they lie there: "The files of another table", above.)
   - **Where N rises to the end**, it is the newest file. If `where` printed
     that one, the table is as it was: leave it. (The last of these points is
     the exception.)
   - **Where N falls when the database was put back** (2, 3, 4, then 3), or
     comes twice there, something was committed on the earlier version; where it
     falls to 1, the table was made anew. It is the file right before the fall
     (here the 4). What comes after is a second line of versions, and no command
     puts the two together: to go on from that file leaves out the rows
     committed since, and to leave the catalog as it is leaves out the others.
     (By the code a commit that was cut off or tried again leaves a second file
     of its number as well. That is no fall where it was at another time, or
     where the two have the same `current-snapshot-id`. But it can come at that
     very time and with another snapshot, on a table that was never put back:
     where a second server or a compactor commits to the table too, or its
     server was killed and started again. So see first that rows are missing:
     ask a reader started now for the last rows taken before that time, and
     start no server to find out: it would commit what its log holds onto the
     version that the catalog names. (Rows that a killed server still has in its
     log are not lost: the start in step 6 commits them.) Where none are
     missing, leave the table.)
   - **Where programs have run on that database for half an hour or more**,
     upkeep has deleted the first versions of such a line, by the code, and the
     fall may not be seen. It is then the newest file from before the database
     was put back, and only the table's rows tell whether the table was put back
     at all.

   Hold it against the list of its number: `snapshot_id` in
   `metadata/v<N>.files.json.zst` (`zstd -dc` shows it) is the file's
   `current-snapshot-id`, unless the second line has come to that number too and
   written its own list there. There may be no list of the last commit before a
   crash, and there is none where a table has more than 200,000 files listed one
   by one: the file is the right one all the same, by the code.
4. **Point the catalog at that file**, by `siglake catalog point`, which does
   step 5 as well. Where it refuses the file and you go by it all the same,
   write it as `where` writes the one it names:

   ```sql
   UPDATE iceberg_tables SET metadata_location = '<the file of version N>'
   WHERE catalog_name = 'siglake' AND table_namespace = '<namespace>'
     AND table_name = '<table>'
     AND metadata_location = '<the file that where printed>';
   ```

   It has to say `UPDATE 1`. At `UPDATE 0` nothing was changed: ask `where`
   again. **If the catalog has no row for the table**, put one in. The file's
   place is what it says itself as `location`, then `/metadata/` and its name:

   ```sql
   INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name,
     metadata_location, iceberg_type)
   VALUES ('siglake', '<namespace>', '<table>',
     '<the file of version N>', 'TABLE');
   ```

5. **If there was a second line, or the table was made anew, delete its lists
   before anything is started**: `metadata/current.files.json.zst`, and each
   `metadata/v<n>.files.json.zst` whose n is N or higher. A reader goes by the
   number in a list alone. In a run where they were left, the server said the
   right version and rows as it started, and new readers answered with the
   second line's rows. The table is whole without them, but for one with a
   damaged manifest ([What to watch](#what-to-watch)), and the next commit
   writes its own.
6. **Start the servers and compactors, and start every reader again.** See that
   the start says the version and the rows the table had (`iceberg table … at
   metadata version …, … rows`; a server of several tables says it when it opens
   the table, which may be at the first request for it), and that a reader
   started since counts as many: the first is what the version says of itself.
   A reader that ran on can go on answering from the other line, beside others
   that say the same version and answer rightly.

A request that a sender sends again to the same server is answered as taken
before (`its rows are in the table once`), and is not taken, though its rows are
out of the table now ("Requests sent again"). Neither `siglake catalog point`
nor a start of the server changes that: the server knows a request for ten to
twenty minutes from when it took it or, once it was started again, from when the
rows were committed or read back from its log. (A server with `--no-wal` knows
none after a start, and a start that leaves later versions out by
`--go-on-from-older-version`, or makes a table anew by `--make-over-old-files`,
forgets those of that table.) Where rows are to be sent again, there are three
ways:

- **To another server of the table**, which did not take them the first time. It
  takes them at once. It takes those as well that the first server still has in
  its log, and they are in the table twice then.
- **To the same server, without its `seen`.** End it, delete the directory
  `seen` in its log directory (`<wal-dir>/seen`, or
  `<wal-dir>/tables/<namespace.table>/seen`), and start it: best between the
  stop or the kill and the start that the steps above have anyway. What its log
  still holds it knows from there, and does not take twice. (A pod that was
  stopped is started again before anybody can do this: take another way there.)
- **To the same server, started once with `--remember-requests 0`.** It then
  knows nothing from before, not even what it reads back from its log. Start it
  without the setting afterwards.

Each was seen in a run, the second with `seen` moved away and not deleted. By
the code a request whose rows the table still has is taken in each of them too,
and they are in the table twice then. So send only what is out of the table, and
let no other sender in meanwhile.

The time there is for this, by the code: what only the lost versions name is
deleted once it is a day older than the oldest version kept
(`--upkeep-orphan-secs`), and what both lines name 32 to 42 minutes after a
commit on the earlier version has replaced it: a merge's, or one of upkeep's
own, which gathers manifests and lets rows past their time go. After that
version N cannot be gone back to whole.

How far these steps were tried: with 1.0.4, one run for each case, on tables of
some seventeen rows on a disk of the machine, one server, and the table's row
set back or taken out by hand. Killed and put forward so, the table had every
row again, with those the server had only in its log: with nothing committed
since; after it was made anew, before upkeep had deleted anything; and with a
second line that had passed N, whose own rows were then out of it. In each the
file was the one that step 3 finds. Not tried: a database that was in truth
restored or failed over, a table in a bucket, programs that had run on for half
an hour, and a compactor beside a table that was put back (one was tried where
the row was missing). The changelog has the whole of it under 1.0.4 ("Not in it
yet").

## When the store fails

The store's client tries a request that failed again by itself, six times
over at most two minutes, and a response whose body breaks off is asked for
again from where it broke. What follows is what the programs do with a
request the client has given up on.

- **A start** opens the server's table, or makes it, before anything is
  taken, and ends where the store or the catalog fails just then: it says
  why, nothing was acknowledged, and what is in the log stays there. The next
  start goes on, so let what runs the server start it again. (Where something
  else has only locked the catalog, a server of one table waits for it: [When
  the catalog is away](#when-the-catalog-is-away). And a start that is refused
  since the catalog was put back is refused again until that is seen to: [When
  the catalog's database is put
  back](#when-the-catalogs-database-is-put-back).)
- **A server** tries the upload of a file again until it is stored, and a
  commit likewise: the rows are acknowledged, and until they are committed
  they are in its log. While a store pushes back, the uploads to its
  bucket take turns. The store's client sends a request again by itself
  (after 100 ms, later each time, as often as it may), each request by
  itself. Once it has given up on one that the store refused for having
  too much or failed on its own side (429, 408, a 5xx other than 501 and
  505, or S3's refusal of an upload's ending inside a 200), or that got no
  answer (no connection, none in time, or one cut off, which an answer
  that breaks off as it is read is too), one upload is
  tried at a time, 200 ms after the last that was pushed back and twice as
  long after each one more, five seconds at the most, until one that is
  tried in its turn goes through. Then the rest go on together, and the
  log says when this begins and when it ends. A table whose uploads
  alone are pushed back, for five seconds with none stored, has turns of its
  own from then on, one try at a time, and the uploads of other tables to the
  bucket do not wait for them; one that is being tried in the bucket's turns
  holds up the next for two seconds at the most. An upload that was under
  way before the store pushed back and goes through afterwards ends
  nothing: a store that has too much takes some of what it is sent at
  once and refuses the rest. A request the store calls wrong (400) or
  does not have (501, 505), or refuses for a condition, a permission or a
  missing object, is tried again by itself and puts nothing in turns. So
  is a refusal inside a 200 under another code than the two the store's
  client looks for there (InternalError, SlowDown): it cannot read that
  as the answer, and ends with it as a request refused, with no status.
  A merge that fails leaves its sources as they were
  and is made again after a wait of its own: half a second after it first
  fails, twice as long after each time more, five minutes at the most, so
  that a store that refuses everything at once is not asked for the same
  merge over and over, and a merge that cannot go through does not read
  its sources again and again. The wait is that merge's: the table's
  other merges go on, of fresh commits, of old files and of late rows
  alike. A merge is the same merge again when it takes any commit of the
  one that failed, and the table is read anew after each that fails. What is
  remembered of one goes when it goes through, when the table no longer names
  its commits, or when its wait is over and no merge is made of what is left
  of them. A merge whose files the table
  did not take because another writer had taken one of its commits
  meanwhile is not made again as it was, and its line says that: its other
  commits wait as after any failure and are then put together with what
  is beside them. What several merges made goes to the table in one
  change. Where another writer has taken a commit of one of them, that
  one has that line and the others are put in without it. A merge still
  under way when that happens is ended at the next look at the table and
  is no failure: `siglake_merges_overtaken` counts it, its line says that
  it is ended where it was, and its other commits wait for nothing. Each
  failure is a line in the log that says what failed (which kind of
  merge, its files, commits and rows, and the first file), how many times
  running, when it is tried
  next, and what the store or the merge said. After five failures in the
  same way the line says that it will not go through until what it fails
  for is mended; it is tried every five minutes all the same, and nothing
  is given up for good. `siglake_merges_waiting_after_failure` is how
  many merges wait so, and `siglake_merge_failures` counts the failures.
  The cost of the longer wait: merges that failed while a store was away
  for some minutes begin again up to five minutes after it is back,
  where it was half a minute.
- **A compactor** does the same with its merges. Its report, beside
  `merge_failures`, names each merge that had failed and not gone through
  when it stopped (`merges_owed`: what it was, the first of its files, how
  many times it failed running, how many of those in the same way, and
  that way) and says how many of them still waited
  (`merges_waiting_after_failure`). The way is the store's pushing back
  (it had too much, failed on its own side or gave no answer: one way,
  whatever it said each time), a request the store refused for itself,
  by its kind, or what the merge itself said. A compactor that no longer
  keeps its table plans nothing and owes nothing: the commits of the
  merges it had failed at are left to whoever plans them next, the
  table's keeper where they are among what it takes. A merge it had
  under way is put in the table if it goes through, and is ended where it
  is if the new keeper has taken a commit of it; if it fails once
  the compactor no longer keeps the table, the log says that it is not
  tried again here, and the compactor does not owe it. A merge that
  fails as a compactor hands its table to another, as a compactor that
  is stopping finishes what it has under way, or as a server closes the
  table, is not tried again there either, and the log says so, with
  which of the three it was. A compactor's report names such a merge
  among those the table is owed (`merges_owed`) all the same.
  One told to stop when it has nothing to do (`--until-idle-secs`, for a
  measurement) does not stop while such a merge waits; once every one of
  them has failed five times running in the same way it stops all the
  same, and its status is not zero. That is so of a merge that will not
  go through until what it fails for is mended, and of a store that
  pushes back through five tries running as well: the report's `way`
  tells the two apart. What its upkeep could not delete it
  says and tries at its next look.
- **A reader** tells a question whose read failed to ask again: 503 with
  the kind `store` and `Retry-After: 1`. Nothing of the failure is kept,
  and the next question reads anew.
- What a merge or a commit had stored when it failed stays in the store
  under a name no version of the table has. The upkeep deletes such files
  once they are a day older than the oldest version kept
  (`--upkeep-orphan-secs`). A file is named by the table once its merge or its
  fold is committed, so this is to be longer than the longest of them takes:
  one that took longer than this and the time versions are kept together
  could have its first files deleted before its commit names them. So it was
  in 1.0.0 and 1.0.1 too. A day is far more than any that was seen. The files
  of a flush are named by its commit too: a server that is ended before it
  leaves them so, and one that ends at every start leaves them at each (14 GB
  a start in one case that is mended now).
- **A table whose files the store refuses** while it takes the other
  tables' (its prefix or its key has a policy of its own, its mount is full or
  read-only, or the store pushes back for that prefix alone) is told apart
  from them. Its files are tried until they are taken, and wait in memory
  among those on their way to the store (`--max-uploads-mb`), which is one
  room for the server. Once the store has taken none of them for five seconds
  (thirty where it does not answer at all, and ten where thirty-two of them
  wait for that) the log says so, and when files of a quarter of that room are
  on their way (`--refused-uploads-mb`) requests for the table are answered 429 with `Retry-After: 5`, before anything of
  them is taken: 256 MiB of files with 8 GiB, which are some gigabytes of
  requests, so a table that is sent little goes on for hours. The other tables
  go on as they were. What the refused one had taken is written into files and
  waits, all but the last quarter of the room, which is left to the others
  from the first of its files that the store refuses; every row that was
  answered 200 is in the log. When the store takes a file
  again, all that waits is stored and committed, and its requests are taken,
  which is within five seconds. The table is not closed for want of requests
  meanwhile. With two workers in 8 GiB, two tables were sent 40,000 records a
  second each beside a third that was sent as many as the server took, whose
  files were refused for ten minutes: the two were answered 40,003 a second
  each and had 39,800 to 40,000 a second visible, never more than 5 s without
  new ones, as in the same ten minutes with nothing refused; and the 8.0
  million of the third that had been answered 200 were all in the table within
  9 s of the end, each once. Until 1.0.3 such a table's files kept the places of a server's uploads and
  its workers stood still behind them, its requests then took all the memory
  there is for requests, and those of the other tables waited, were answered
  429 and came to an eighth of their pace within a minute.
  **Several tables refused at once** still take some of the others' pace,
  with the room as it is by default: in the five seconds before any of them
  is told apart, files of each go out and wait, and the room for the others
  is its last quarter. Four workers in 8 GiB (`--max-uploads-mb` 1,024 there),
  two tables sent 40,000 records a second each, the others refused for 90 s
  (ten of twelve) and 60 s (five of seven); records a second answered for each
  of the two, and the longest either had no new rows:

  | refused at once | the default | `--max-uploads-mb 3072` |
  |---|---|---|
  | five tables of seven | 37,949 and 38,082; 5 s | 39,877 and 39,877; 10 s |
  | ten tables of twelve | 36,324 and 36,368; 5 s | 39,787 and 39,787; 5 s |

  The larger room is memory: the server held 7,599 and 7,538 MiB at the most
  with it, for 6,306 and 6,752 by default. Every row was there once in each.
  Where several tables of one server may be refused together, give it that
  room and the memory for it.
  **A refused table whose rows do not compress** fills its three quarters of
  the room with few rows, and what it holds beside them fills the server's
  memory. With eight workers in 8 GiB, two tables were sent 20,000 records a
  second each beside a third sent rows of 900 letters at random as fast as
  the server took them, whose files were refused for 60 s. The refused one's
  files took 735 to 759 MiB of the 1,024 of the room, and the process 7.7 GiB
  of its 8. The other two went on at their pace three times of four, never
  more than 5 s without new rows, and once of four were answered 665 records
  a second, with no new row for 50 s, until the store took the files again.
  `--max-uploads-mb 256` did not hold it (once: 1,664 a second, 50 s);
  `--ingest-memory-mb 4096`, half of the memory, did, twice of two: 20,005 a
  second, 5 s, the process at 7.2 GiB. Every row was there once in each.

`SIGLAKE_STORE_FAULTS` puts such failures into a program's store, to see
this: `put=0.02,put-after=0.02,get=0.02,get-body=0.01,list=0.05,delete=0.1,stall=0.01,stall-ms=2000`
refuses a fiftieth of the writes, tells another fiftieth they failed when
they were stored, refuses or breaks off a share of the reads, lists and
deletes, and holds one request in a hundred for two seconds; `for-secs=150`
ends the faults that long after the program's start. It is for tests, and
a program says at its start that it is set. `store_faults` in `/stats`
counts them.

`scripts/store_faults_check.sh` runs a server and a compactor with the
shares above and a reader with half of them for reads, under 200,000 log
records a second (173 MiB/s) for five minutes, beside a reader without
faults that is the judge:

- 60,001,200 rows acknowledged, and the same number counted by both
  readers, and again after the table had been put in order: nothing lost,
  nothing twice, no sender's request refused, the 99th percentile of a
  request 0.34 ms. The server met 82 faults, the compactor 48 and the
  reader 31.
- The server tried 25 uploads again. 24 of its merges failed and 2 went
  through: a merge reads hundreds of ranges, and at these shares few get
  through whole. Before a failed merge was waited after, the same five
  minutes had 639 merges fail.
- The reader with faults answered 42 of 62 questions while the load ran and
  told 20 to ask again; asked each question until it answered, three times
  at the most, it gave the judge's answer to every one.
- The compactor's upkeep deleted 256 objects with 30 of its deletes
  refused, and took those at a later look. Four files of 634 MB that no
  version named were left by failed merges; `siglake upkeep` took them out.
- With the server killed in the middle of the load, 1,123,038 rows taken
  and not yet committed, and started again on its log against the same
  failing store: every acknowledged row counted, none twice, and 54 files
  left that no version named.
- With the faults ended after 150 seconds of a six-minute load: in the 200
  seconds after, no upload and no merge failed, all 41 questions were
  answered, and the server's merges went from one to six, 62.8 of the 72
  million rows in merged files at the end.

The compactor's own merges, of files a day old, were not due within these
checks: what was tried of merging under faults is the server's, which is
the same code.

## Google Cloud Storage

Since 1.0.1 a location that begins `gs://` names a bucket of Google Cloud
Storage, and is taken wherever one that begins `s3://` is: `--sink`,
`--tables-root`, `--table`, and the locations a catalog keeps. `--region`
is S3's and says nothing for it.

Whose requests they are is found by the store's client (the crate
`object_store`, 0.14), which takes the first of these that the environment
gives it:

1. `GOOGLE_BEARER_TOKEN`: a token, sent as it is and never renewed.
2. A service account's key: the file `GOOGLE_SERVICE_ACCOUNT` names
   (`GOOGLE_SERVICE_ACCOUNT_PATH` and `SERVICE_ACCOUNT` name it too), or
   the key itself in `GOOGLE_SERVICE_ACCOUNT_KEY`. Both is an error.
3. Application default credentials: the file
   `GOOGLE_APPLICATION_CREDENTIALS` names, or else
   `~/.config/gcloud/application_default_credentials.json` where there is
   one. A service account's key and a user's own credentials (`gcloud auth
   application-default login`) are read; a file of any other kind is an
   error, and the program does not start.
4. With none of these, the service account of the machine, asked of its
   metadata server.

Only the last has been run: on a Compute Engine machine whose service
account was given the scope `devstorage.read_write`, which lists, reads,
writes and deletes a bucket's objects and changes nothing of the bucket.
The first three have not been run, and nothing has been run in GKE, its
Workload Identity among it.

What the store does otherwise than S3, and what is done about it:

- **A name takes about one write a second**, and the store refuses more
  (429). A commit writes two names again each time: the newest file list
  (`metadata/current.files.json.zst`) and, where there is no catalog,
  `metadata/version-hint.text`. Neither is the commit, which is the
  version's own metadata file, and nothing needs either at once: a
  reader that finds them behind reads the version they name whole and
  looks for the next before it replies, and a writer goes on from the
  hint to the newest. So neither holds a commit. A table that a program
  has open sends one request for such a name at a time, and after a
  write of it that the store took, refused for there being too many, or
  did not answer, sends none for that name for 1.2 seconds. One thing
  goes beside that: a write sent at once that the store has not
  answered in half a second is left to land or not, and may still be on
  its way when the task, 1.2 seconds on, asks what the name holds and
  writes it. The condition each carries keeps the two in order:
  whichever lands second is refused where it would come over the
  other. That is each open table's own pace: two programs, or one
  program with a table open twice, each keep it by themselves, and the
  store refuses what is too many between them. A write asked for sooner is put off, as one is that
  the store did not take or did not answer within half a second: a task
  sends what the name is to hold, the newest asked, when the name's time
  has come, with nobody waiting, and sends it again at that pace while
  the store does not take it.

  A name that has taken no write for a minute, counted from the first
  that failed since it last took one, is behind the table. The program
  says so on standard error, with the store's own words for the
  failure, when a write of the name has just failed or is given up, no
  oftener than once a minute, and counts each saying
  (`rewrites_given_up`). Commits that come meanwhile do not begin the
  minute again. Past the minute the newest writing asked is still sent,
  once, at the pace; with no newer one asked since the last was sent,
  the task stops, and the name is behind until the next commit writes
  it. That commit's write is sent before anything is said of the name,
  however long after, and where the store takes it nothing is said.
  One request is given ten seconds for its answer, and one go at a
  name, which is a request or a few, what is left of the minute or ten
  seconds, whichever is more: so a write is owed for seventy seconds at
  the most.

  A program about to end waits for the writes it has put off, once and
  ten seconds at the most, and a server that closes a table waits so
  for that table's. Before it waits, a close asks the store what the
  list's name holds, unless a write of its own of the newest version
  is still on its way there; it waits for no write in asking, and what
  it then writes again is put off with the rest and waited for in the
  one wait. A compactor that leaves one table for the next does not
  wait: what it has put off goes on being sent while it works, and it
  waits for all of it when it ends. What is still owed then is said on
  standard error, the name and the version, and counted
  (`rewrites_left`). The programs that commit and end wait so too,
  once each: `upkeep`, `file-list`, `create-table`, `create-workspace`
  and `retention` among them. A program that is killed
  waits for nothing, and its names are behind until the next commit.
  `/stats` and `/metrics` have these counts, a process's own since its
  start: `rewrites_put_off`, `rewrites_sent_again`,
  `rewrites_refused_for_anothers`, `rewrites_refused_for_too_many`,
  `rewrites_late` (not answered within the half second),
  `rewrites_given_up` and `rewrites_left`.
- **Two writers' writes of such a name are put in order by the store.**
  Each of two programs that write one table keeps to that pace by
  itself, and nothing of theirs says whose write lands last. So every
  such write is sent on a condition (`x-goog-if-generation-match`): that
  the name still holds what this program last saw it hold. A write that
  comes over anything else is refused by the store (412), however late
  it lands. And every such writing says on the object, as the object's
  own metadata, which version of which table it is
  (`x-goog-meta-siglake-version`, and `x-goog-meta-siglake-table` with
  the table's `table-uuid`). Refused, the program asks for the name's
  head, which gives the generation and that metadata and none of the
  bytes. Where the name holds this table's writing of this version or a
  later one, the write is done with, whether or not this program could
  read the bytes; else it is sent again over what the head said. A
  writing of another table, left by one that stood at that location
  before, is written over whatever version it is of. A writing that
  does not say its version (one put there by another program, or by a
  build of 1.0.1 from before its release) has its bytes read for it; and
  where a later version is found whose table is not said, as with the
  hint that `upkeep` raises, which says its version alone, the table is
  asked in one request whether it has that version: the writing is left
  if it has, and written over if not.

  So among siglake's own programs a name does not go from a version of
  the table to an earlier one, whichever write lands last; and one
  program asked for an earlier version after a later sends nothing. One
  thing is outside that: a table made anew where another stood begins
  the names again at its own first version.

  **A version with no file list** is one of a table that has come to
  hold more than 200,000 files outside its gathered manifests, for
  which none is written: the files of a gathered manifest are listed
  beside it and do not count. In S3 and in a directory the list's name
  is then deleted. Here it is not: the store's client sends a delete
  with no condition, though the store would take one, so a delete could
  take a later version's list with it, and a name that is not there says
  nothing of the version it is not there as of, to keep an earlier
  version's list from being made under it. The name is written
  instead, as any version's list is and on the same condition, with no
  bytes and the word on the object that it holds nothing
  (`x-goog-meta-siglake-holds: nothing`, beside the version and the
  table). No bytes, because nothing that reads a list can make one of
  them. siglake's readers take a list of no bytes as they take a name
  that is not there, and read the table by its hint or its catalog:
  never as a table of no files. No reader older than 1.0.1 meets one
  by `gs://`, which is new in 1.0.1. A 1.0.0 program that reaches the
  bucket by the store's S3-compatible endpoint can: by its source,
  which was read for this and not run so, it cannot make a list of no
  bytes, says in a line on standard error that the file list under
  the name cannot be read, and reads the table from its hint, as it
  does wherever the list there cannot be read. A later version that
  has a list again writes it over that. A table that is closed, and
  `upkeep`, see that the name holds the newest version's list or says
  there is none, and where they find otherwise ask what is there
  before they write it again, and the hint with it. (Deletes were
  tried for pace, and the store refused none: of
  one absent name 60 in 0.7 seconds; of one name made and deleted turn
  about 30 in 2.2 seconds, 21 of them of a name that was there, the
  store having refused the other 9 writes; and 12 sent at once after
  writes 1.3 seconds apart. It is for being sent with no condition that
  they are not used, not for their pace.)

  A table's only writer sends one request for each write the store
  takes, as it would with no condition; beside those, one for the head
  of each name before its first write of it, and one after a write the
  store refused or did not answer. A writer that has met another's
  writing of a name asks for its head before its next write of it.

  Measured with no catalog, each writer making a version a second for 40
  seconds and a third program reading both names ten times a second:

  - Two writers, nine runs of 89 to 95 versions, the last three of them
    with the version on the object. Neither name went back in any of
    10,012 readings, and after every run both said the newest version.
    While the versions came, 2.2 a second, a name was at the newest in
    12 to 33 of a hundred readings, one or two versions behind in 55 to
    73 and three or more behind in 8 to 22; at the most it was 4 to 7
    versions and 1.4 to 3.1 seconds behind. It said the last version 0.3
    to 1.4 seconds after that was made. A commit took 0.24 to 0.27 s at
    the middle, 0.27 to 0.38 s at the ninth in ten and 0.36 to 0.71 s at
    the 99th in a hundred. In the last three runs a version took 1.5
    writes of the two names and 1.4 to 1.5 requests for a head; no bytes
    of either name were read and the table was asked nothing. Of the 140
    to 144 writes of a run the store refused 9 or 10 for the other
    writer's write and 5 to 9 for there being too many, and none was
    given up or left. Before the version was on the object, in two runs
    on that machine the same hour as in the six earlier, a version took
    as many reads of the names as it now takes heads, 1.4 to 1.6, with
    0.8 to 1.0 kB read (the whole file list, about 2 kB here, at each
    read of that name) and 0.02 to 0.28 requests that ask whether the
    table has a version. In two more runs that printed each request, a
    name stood longest, 1.8 to 1.9 seconds, where the store refused a
    write of each writer in turn.
  - One writer, four runs of 50 to 53 versions: 1.3 to 1.4 writes a
    version and four or five reads in a run (heads, in the last). A
    commit took 0.17 to 0.18 s at the middle. A name was at the most 2
    or 3 versions and 1.2 to 2.0 seconds behind, and never went back.
  - One writer at a server's own pace, a commit every five seconds with
    its merges between, 13 versions: all but the first writes of each
    name were sent at once, 24 of 28, none was refused and none took
    half a second. A name was behind in 10 of 400 readings, by one
    version, for 0.1 to 0.2 seconds at the most.
  - Two writers whose commits wait for such writes, as the store's
    client does by itself, on the same condition: four runs of 78 to
    79 versions. A commit took 0.31 to 0.35 s at the middle, 0.62 to
    0.66 s at the ninth in ten and 0.96 to 1.01 s at the 99th in a
    hundred. A name was at the most 2 versions and 0.4 to 1.3 seconds
    behind, and never went back.
  - Versions with no file list, eight runs of 51 to 100 versions, six
    of two writers and two of one, the commit benchmark's tables told
    to write a list for no more than so many files (it reads
    `SIGLAKE_BENCH_FILE_LIST_MAX`, which nothing else does): 0, 4, 10
    and 25, which a table passes at its first commit, and 70, 110 and
    130, about which the tables' files rose and fell. The list's name
    was asked ten times a second what it says of itself. Of the 4,120
    readings in which it was there it held nothing in 3,268 and a list
    in 852, none with no bytes that did not say so and none that said
    so with bytes; it never went from a version to an earlier one; in
    the three runs about the bound it was seen to turn from a list to
    nothing 25 times and from nothing to a list 23 times; and after
    each run it said the newest version, with no bytes and
    `siglake-holds=nothing` where the table held more files than the
    bound, and with the list where it did not. With two writers and no
    version after the first with a list, a commit took 0.21 to 0.22 s
    at the middle and 0.36 to 0.41 s at the 99th in a hundred, and a
    first read of the table, by its hint, 0.10 to 0.14 s.
    `siglake-query`, asked for a count over two such tables as they
    were left, the name holding nothing, counted every row of their 152
    and 176 files, as many as their writers said they wrote, by the
    manifests: in 47 and 44 requests, and 0.2 to 0.5 s over two askings
    of each. Over one left with its list it took 2 requests and under
    0.1 s.
  - `create-table` and `retention`, each a program that makes one
    version and ends, seven times one after another with a catalog and with
    none: each ended in 0.2 to 0.5 seconds and had no word on standard
    error for the names, and after each the file list, and with no
    catalog the hint, said the version it had made.

  **In S3 and in a directory** the two names are written as any object
  is, as 1.0.0 writes them, and a close and `upkeep` see to them as
  1.0.0 does: where the list's name does not hold the newest version's
  list they write it and the hint again, which for a table with more
  files than a list is written for, whose name is not there, is every
  time. Nothing puts two writers' writes of a name in order: one of an
  earlier version that lands after one of a later leaves the name at
  the earlier until a commit, a close or `upkeep` writes it again.
  siglake's own readers and writers look past what the names say, as
  above. A program that takes the hint's word for the newest version
  reads the version it names: a whole version of the table, and an
  earlier one. That was looked for and not seen. Two writers in S3 at
  the same pace, from a machine in the bucket's region, six runs of 98
  to 99 versions: the hint did not go back in 3,158 readings nor the
  file list in 1,463 (three of the runs), and after every run both said
  the newest version. A commit's writes of its file list took 0.05 s
  there at the middle, and versions came 0.4 seconds apart.
- **The version itself** is made as in S3, by a write that is refused when
  the name is there already. In every run of two writers above each
  version was one writer's and no version was made twice: 3 to 10 times
  in a run a writer found the name taken and made the next.
- **Deletes go one object a request**, ten at a time, where S3 takes a
  thousand in one request. `siglake upkeep` took the 850 objects of
  sixteen old versions out in about four seconds.
- **Requests go over HTTP/1.1**, which is the client's own choice. With
  HTTP/2 allowed, the load and the questions below were no faster.
- Nothing else was met: no request was refused but those writes, and what
  the upkeep listed was what the table's versions named.

What was run, on one machine in the bucket's region (`c4a-standard-16-lssd`
in us-west1: 16 processors of Google's Axion, 64 GiB, four local SSDs as
one volume for the log), with every table in the bucket:

- The SQL endpoint's contract (`scripts/sql_contract_check.sh`) on a table
  of 1,000 million rows: all 48 items as written.
- The OTLP endpoints' contract (`scripts/otlp_contract_check.sh`), with a
  workspace under a catalog, a table without one, and a server killed and
  started again on its log: all 83 items as written, sent by curl 8.14.
  Seven of them are several requests sent by one `curl --rate`, and an
  eighth counts their rows: a machine whose curl was 7.76, which does
  not know `--rate`, had 75 of the 83.
- A table's own retention, with a compactor and its upkeep beside the
  server (`scripts/table_settings_check.sh`): all as written. Rows past
  their table's hour or the compactor's day left within 3 seconds, rows
  to be kept stayed, and each table's counter is what its sender was
  acknowledged.

- **Load.** The hard corpus's log records, sent with zstd over 16
  connections to a server on its defaults. Six loads of 100 million rows
  (76.4 GiB of OTLP) were acknowledged at 3.51 to 3.73 million rows a
  second (2,744 to 2,913 MiB/s) and all committed 34 to 40 seconds after
  the first request. One of 1,000 million rows was acknowledged at 3.14
  million rows a second (2,458 MiB/s) for 318 seconds, and all committed
  and merged 7 seconds after the last request. No request failed and no
  upload was tried again. Stored: 62.3 to 62.8 bytes a row, 43.1 to 43.2
  of them data and 19.2 to 19.6 index.
- **Questions.** The sixteen operations of the 90-day workload on the
  table of 100 million rows in eight files, a new reader each turn with
  the page cache dropped, three turns: every answer the corpus
  generator's own; cold, a geometric mean of 109 to 135 ms, warm 3.8 to
  3.9 ms. A cold question made 0 to 30 requests of the store, 13 on
  average, and read 0 to 22 MiB, 11 on average; a request waited 35 to 41
  ms on average.
- **HTTP/2 allowed**, turn about with the default: the loads were all
  committed after 36 to 40 seconds where 34 to 39, and the questions'
  cold geometric mean was 109 to 139 ms where 104 to 111.
- **With the two names written on a condition**, one more load and one
  turn of the questions, the same way: 100 million rows acknowledged at
  3.64 million rows a second (2,848 MiB/s) and all committed 39 seconds
  after the first request, no request failed and no upload tried again,
  62.9 bytes a row; every answer the corpus generator's own, cold a
  geometric mean of 125 ms, warm 3.7 ms.

These are one machine's, of another make than the Graviton machines the
other figures on these pages are measured on: they say that the store is
taken, not how it compares.

## Stopping and starting again

Every role ends cleanly on SIGTERM: a server writes out what its log
holds, a compactor gives the tables it keeps up as it leaves, a reader sends
the answers under way first. (With the catalog away a server cannot write
it out, and waits: see above.) A server that was killed reads its log back
when it starts with the same `--wal-dir` and writes those rows to the table;
on Kubernetes the volume follows the pod's name. (Where one of its commits
still waited in the catalog's database when it was killed, and is made there
after the start, the server stops once more and is to be started again. See "A
server that is killed while a commit of it waits in the database" under
[When the catalog is away](#when-the-catalog-is-away).) It knows again the
requests it had taken, those in the log and those it committed in the
twenty minutes before, and does not take one of them twice ("Requests sent
again").

From the moment it is told, a server begins no merge: the commits one would
have taken stay in the table as they are, and are planned again when a server
or a compactor next has the table. A merge of fresh commits that is under way
is waited for. A stop that takes longer than two seconds says in the log what
it still waits for, then and every ten seconds after, by the server's own
figures; each table that waits for its merges says so by name, with how many
rows they are of, and again when they have ended; and the last line but one is
how long the stop took:

```
the table at s3://bucket/acme/logs waits for 1 merge of 5240000 rows to end before it is let go: what a merge under way makes is put in the table, and no other is begun. Its commits are made
stopping for 2 s: waits for 1 merge under way or waiting for its place
the table at s3://bucket/acme/logs: the merges it waited for have ended, after 5.8 s
stopped, 6.1 s after it was told to: every table is let go
```

A store that refuses a table's files keeps a stop waiting for as long as it
does, and the lines say that too.

**What a start holds.** A server reads back the log of each table that has
rows in it before it listens, sixteen tables at once, each as far ahead of its
workers as the table's queue goes, and what it reads back is in no count:
`--ingest-memory-mb` does not hold it. So a log that a load left behind when
it ended a small server may end it again at each start, as it ends 1.0.2.
Three such logs were left by a server of two or four workers in 3 GiB, two of
twelve tables sent requests of 20,000 rows and one of 200 tables sent a
request a second each. Started on them in the same 3 GiB, the server was ended
after 0.49 s (twelve tables, two workers) and 1.24 s (200 tables), and came up
on the third (twelve tables, four workers), once, 36 MiB under its limit
(3,036 MiB). In 4 GiB it came up on each, every acknowledged row there once
after 10.1 to 10.9 s, at 3,424 to 3,559 MiB, and in 6 GiB on the two of twelve
tables at 4,577 and 4,578 MiB. A server that has stopped so is started once
with more memory than it ran in, or its tables are spread over more servers
(`--max-tables`). Nor does a start listen before every table's log is read
back: one whose log is at its bound while a table's commits are refused may
wait until they are made, as 1.0.2's may. A server whose requests name their
tables (`--tables-root`) says every ten seconds how many of them it has opened
("the start has opened N of the M tables with rows left in the log after T
s"). One that writes a table of its own says nothing while it reads that
table's log back.

A server's name among a table's writers (`--writer`, the host's name by
default) is on its commits: two servers must not share one.

One server has a `--wal-dir` at a time. A server takes a hold on the
directory before it reads anything in it, and keeps it until it ends: a
lock of the kernel's on the directory itself, and one on the file `held`
in it, which holds the number of the process. A second server started on
the same directory ends at once and says that another server holds the log,
in which directory, and by which process. The hold goes with the process
however it ends: nothing is to be cleared after a kill, and the file's
being there says nothing. A `held` deleted under a server that runs lets
no second server in, since the directory is held all the same; the second
then cannot say by which process. Two servers on one log would each read the
other's requests back as an earlier run's, commit their rows a second time
and delete the files the other writes; before 1.0.2 nothing stopped the
second. The hold is on the directory `--wal-dir` names, with the logs of
every table under it. It is as good as the file system's locks. On a disk
of the machine's own, and on a network volume that is one machine's disk,
it is the kernel's and holds. On a file system that machines share (NFS)
it is what that file system makes of it. The lock on the directory is the
machine's own there, by the kernel's source and not by a run of ours (an
NFS client passes on the locks of files and has none of its own for a
directory): it keeps out a second server on the same machine. The lock
on the file is the one the other machines are told of: over NFS 4, or NFS
3 with its lock service, they are held off too, and mounted with locks
kept to the machine (`local_lock`, `nolock`) they are not; and a `held`
deleted under a running server lets a server on another machine in.
Where a file system takes neither lock the server says so and starts
without the hold.
A server of 1.0.1 or 1.0.0 takes none, and is not stopped by one.

### A log that is damaged

A server that starts reads each file of its log through. A file is whole
requests one after another, and may end in a torn end. A torn end is one
of three things, each left out of what is replayed, counted, and said at
the start in a line of its own:

- a request cut short: the request a stopped server was in the middle of
  writing, whose beginning says a length that reaches past the file's
  end. It is that where no whole request lies after its beginning, and
  the start looks for one, since a length that damage changed begins the
  same way ("What a file does not say", below);
- bytes the file system never wrote: after a loss of power a file can
  have its new length, and blocks set aside for it that were never
  written and read as nothing. The start asks the file system which
  bytes of the file it wrote, and reads the file as ending where they
  end. Never inside a request that is whole with them: a request can end
  in bytes of nothing, and a file that was copied with its blocks of
  nothing left out (`rsync -S`, `cp --sparse=always`, `tar -S`) has them
  in a block that was never written;
- a length without its bytes: nothing, from the end of the file's last
  whole request to the file's end, that begins inside a block of the
  file system, not at a block's first byte, and lies wholly inside that
  block. A file system that puts a file's new length on the disk before
  the bytes the length is for leaves this at a loss of power: ext4 does,
  where a write ends inside a block that is written already.

Where the log is synced (`--wal-sync data`, the default) nothing in a
torn end was acknowledged: a sync of a file returns only once the file's
bytes are written and its blocks are marked as written, so an
acknowledged request lies in no bytes that never were. What that rests
on is not the same for the two ends of a loss of power. That ext4 gives
a file its length before the bytes where a write ends inside a block
already written, we read in its source (`ext4_da_do_write_end` and
`ext4_da_should_update_i_disksize` in fs/ext4/inode.c, Linux 6.18). That
a sync returns only once the blocks it wrote are marked as written, on
ext4 and on XFS, we did not read in either's source: it is what the
measurement below found at every point it tried, and rests on that. A server told
`--wal-sync none` answers a request once it is handed to the log's
writer, before it is written at all: a kill, and not only a loss of
power, can take requests it had acknowledged, whole or cut short. A file
that holds no whole request and no damage, nothing at all or a torn end
alone, is deleted, and the start says how many were.

Everything else that is no whole request is damage: bytes with a whole
request after them, the beginning of a request that reaches past the
file's end among them; bytes at the end of a file that are none of the
three (a request all of whose bytes are there and whose checksum does not
hold, bytes that are no request's beginning, a block of nothing that was
written, nothing that begins with a block or runs past one); and a
request that is whole by its checksum and does not read back as a
request, or whose rows are more than a table takes of one ("A request
that is more than one file"). A server that is stopped leaves none of
these: it writes a file's requests whole and one after another, and what
a kill cuts short is the last. What they held may have been acknowledged,
and is not in the table. (One case apart: a request cut short whose header says more
than 1 GiB, read by a server whose `--max-body-mb` and
`--max-grpc-message-mb` are both less than that request's length. A
length that no server of those settings logs is no torn end: it is
damage, and looked past.) Before 1.0.2 a start read such a file up to
the first bytes it could not read and went on without a word: the rest
of the file, whole requests and all, went with the commit of what had
been read, and a file with nothing whole before its damage was deleted.

A start goes on at damage, and nothing is lost by its going on that was
not lost already. Stopping does not bring the bytes back, and a server
that does not start takes nothing: its senders' queues fill and drop far
more than a damaged file held. So the start

- keeps the file as it found it, under `damaged` in the server's
  `--wal-dir`: the same file under a second name where the file system
  gives one (it takes no room), a copy where it does not. The name is the
  file's path under `--wal-dir` with `+` for each step and `.kept` at its
  end (`damaged/tables+acme.logs+shard-03+<segment>.wal.kept`), so that it
  says whose log the file was of. A server never deletes or reads a file
  it has kept there: it is yours to look at and to clear away. (What a
  start does clear from `damaged` is the part of a copy that a server
  stopped in the middle of copying left, under a name that begins with a
  dot and ends in `.copying`: the file it was a copy of is in the log
  still, and is kept again);
- replays every request of the file that it can read, those after the
  damage too. (Of a gzip body of several members 1.0.1 and 1.0.0 stored the
  first and answered for all, and it is in their log whole. Every member is
  replayed where all of them are a request within this server's limits,
  which is more than that release would have stored of it. Where they are not
  the first is replayed alone, and the start says so, with the bytes left
  out and their rows where they could be counted. It is no damage, and
  the file is not kept for it: whoever sent such bodies looks for that
  line);
- says, for each file, which bytes it left out, that a request in them may
  have been acknowledged and is not in the table, and where the file is
  kept; and counts it where a scrape sees it: `siglake_wal_damaged_files`
  and `siglake_wal_damaged_bytes`, the files found damaged and the bytes
  left out since the server started, and `siglake_wal_damaged_kept_bytes`,
  the bytes of the files kept under `damaged`, which a start reads there
  and which stays above nothing, over every start after, until the files
  are cleared away (a running server looks again twice a minute). Alert
  on both: on `siglake_wal_damaged_kept_bytes`, which says for as long as
  a file is there that somebody is to look, and on
  `siglake_wal_damaged_files`, which says it also where a file could not
  be kept. It counts a file each time one is found damaged: once, but
  for a file that could be neither kept nor deleted, which is found
  again each time its table's log is read.

Where the file cannot be kept (no room, a directory that cannot be
written) the start says so and goes on all the same, and the file goes
when its rows are committed, as every file of the log does. One that
could not be kept and holds no request that reads back is left where it
is, and the next start finds it again.

`--wal-stop-at-damage` is the other way: the start ends at the first
damaged file and says where, with nothing of that file replayed and the
file left as it was found, neither kept nor deleted, and stays so at each
start until the flag is taken away or the file is. The files of the log
that the start read before that one were read back as at any start: their
requests are replayed, and those of them that held no whole request and
no damage are deleted. A torn end, of any of the three kinds, is no
damage and stops no start. Set it where a table that lacks rows it was told
it has, unnoticed, is the greater harm than a server that takes nothing
until somebody has looked: a log whose every request is to be accounted
for by hand, behind senders that keep what they could not send.

What a loss of power leaves. What the end of a file looks like after a
loss of power is the file system's doing. XFS puts a file's new length on
the disk only when the write is done, and behind a flush of the disk: a
file there ends in whole requests or in a request cut short. ext4, as
`mkfs` and `mount` give it (`data=ordered`, with delayed allocation),
sets blocks aside for a file and gives it its length before the bytes
are written: a file there also ends in bytes never written, or in a
length without its bytes. A start reads all three as torn ends, says
each, and stops for none.

A file system that can show a file blocks it never wrote, after a loss
of power, is unfit for the log's disk, and ext4 mounted `data=writeback`
is one by its own account. The kernel's guide to ext4
(`Documentation/admin-guide/ext4.rst` in its source) says of that mount
that data "may be written into the main file system after its metadata
has been committed to the journal", that a crash and recovery "can cause
incorrect data to appear in files which were written shortly before the
crash", and that it "can potentially leave stale data exposed in
recently written files". On a log's disk what is stale is mostly a file
of a log that was deleted, the table's own or another table's, and a
start can find whole requests in it and replay them: rows a second time,
or in a table they were never sent to. Mostly damage is said with that,
since the stale bytes seldom begin where the file's own end. Not always:
where the file's own requests end at the end of a block, and the stale
block after it begins with a request, as the first block of a deleted
file of a log does, that request is read as the next of the file, the
server's own writing, and nothing is said. Nothing in a request says
which file it was written to. Such a mount is unfit either way. What we
measured is ext4 as
`mkfs` and `mount` give it, which is `data=ordered`, and XFS: at the
3,597 points below no start said damage and no table had a row twice or
one it was not sent, which bytes of another file at a file's end would
have shown. No more is claimed of either than those points.

Which bytes a file system never wrote only the file system can say, and
not every one does. The start asks with `FIEMAP`, on Linux. ext4 and XFS
answer it, and those two are what we tried it on; tmpfs refuses it, a
file system that is another machine's or a program's (NFS, a FUSE mount)
commonly has no answer to it, and a system that is not Linux has no such
call. Where it cannot ask, a file is read as its bytes are: blocks that
were never written read as nothing, which is damage, and the start says
with it that the file system could not be asked. So on such a file
system a server told `--wal-stop-at-damage` can be stopped by a loss of
power that lost nothing; one that goes on keeps the file, says so and
counts it, and no row is missing. A length without its bytes is told
wherever the file system gives the size of its blocks, which is taken as
4 KiB where it says more: some give there the size they would rather be
read and written in.

How often, as far as we measured. A server took requests, no two alike,
for half a minute while every write that its disk was sent was recorded
below the file system, with the flushes among them (the kernel's
`dm-log-writes`). The disk was then made again as a loss of power would
have left it at a point of the record, a server started on it, and its
tables compared with what had been acknowledged: at every third point
where every write before it is there and none after (after a flush,
after a write that was to last by itself, and between two writes), and
at harsher ones, where a batch of writes not yet flushed is there in part
(none of it; its later half without its earlier; one write in two; up to
a write in its middle, and that write without its first block, or cut in
half). The record and the tool that makes it are not in this repository.

- ext4 (as `mkfs.ext4` and `mount` give it with no options: `data=ordered`,
  delayed allocation, `dioread_nolock`, blocks of 4 KiB; Linux 6.18 on
  arm64): 1,614 requests taken and acknowledged, and 1,763 points, 1,068
  of the first kind and 695 of the harsher. Every start was told
  `--wal-stop-at-damage`: none stopped, and none said damage. A request
  cut short was said at 159 of the 1,763 starts, bytes never written at
  144 and a length without its bytes at 10; 191 starts said one or more
  of the three. Before a start told the two ends of a loss of power from
  damage, 97 of the 1,068 and 55 of the 695 said damage, with every
  acknowledged row in its table: one start in twelve.
- XFS (the same kernel): 1,616 requests taken and acknowledged, and 1,834
  points, 1,184 and 650, each started on twice: by a server that goes on
  and by one told `--wal-stop-at-damage`. None said damage, and none
  stopped. A request cut short was said at 33 of the 1,834 starts, and
  neither of the other two at any.

At none of these points, on either file system, did a table lack a row
that had been acknowledged or have one twice. This is two file systems,
one record of each, one kernel, and a disk that keeps what it says it has
flushed.

Every start counted here was made by one program: the reading of a log
as it is described here, before fifteen later changes. Those are that a
found request which is refused takes of its file's room, and that what
is said of one file is held to a size (both below); that a table being
closed is not taken for open by the look at the tables; that this look
is made at every pass until the server is ready; that the first pass
makes it too, though the start has just looked; that a server which is
not ready says each reason that is not the one it last said, where it
said its first only; that it says why of each table it could not open,
and holds what it says and keeps of one reason to a size; that a
look which cannot list a directory of the log fails and says so, where
it took such a directory for one that holds nothing; that the reading
of what a log has left does the same; that a start ends where the name
of a log is there and cannot be read, where it made a new one; that it
ends where the name reads and is no name, where it took what it read;
that it ends where the name's file holds nothing and the log has
segments, and says a line where it makes a name over such a file in a
log without them; that a name is written beside its file and renamed
into its place; and that a start ends where the kind of the log of a
table nobody had made is there and cannot be read, or names none, where
it took the server's own. The points were not started on again after
them, and by reading none of the fifteen changes a start at any of
them, where every directory could be listed and every log's name and
kind read whole or were not there yet. No start
at the 3,597 points said damage, and a
request is a found one only behind damage that is said: so none was
found, nothing was said of a file but its torn end, and a request that
was not found is read back to the same bytes as before. A start looks at
the tables that requests name before it takes a request, when no table
is open yet and none is being closed; and the look its first pass now
makes after that one finds open what the start's look opened, and opens
nothing.

What a file does not say. A header changed so that its request reaches
past the file's end begins as a request cut short does: a bit of its
length, or the one that says a key follows. One bit does that to any
request of a file, and the requests after it were acknowledged. So the
start looks past such a header as it looks past other bytes that are no
request, and where a whole request lies after it, it is damage: said,
the file kept and counted, the requests found after it replayed, and a
stop for a server told to stop. What the file still does not say is the
same change in the last request of a file, or in one after which no
request is whole: that reads as the request cut short it looks like, a
torn end, and the request is not replayed and not said. Nor does it say
the same change in a request after which requests are whole, where none
of them is one the start finds by looking ("What the looking misses",
below): that reads as a torn end too, and those requests, which were
acknowledged, are left out without a word. A length of more
than 1 GiB, or of more than this server's `--max-body-mb` and
`--max-grpc-message-mb` where those are more, is no request a server
logs, and is damage wherever it stands. A file whose end is gone, with
part of its last request, reads as a torn end as well. Every other bit
of a file, changed, is found.

And a length without its bytes is also what a disk leaves that loses a
write it had said was done, where that write filled out a block already
partly written: the requests in those bytes were acknowledged, and the
start reads a torn end. Nothing at the end of a file tells the two
apart. A disk that does that loses whole blocks as well, and those read
as damage, or as never written where the file system says so.

What the bytes of a request can and cannot make a start do. A request's
bytes are its sender's: a request sent plain that does not compress is
logged as it was sent, and one its sender compressed as the sender
compressed it. They can hold what passes for a request of the log, with
its length and its checksum. In a file that is whole they make a start
do nothing: a file is read request after request from its first byte, by
the lengths the server wrote, and nothing inside a whole request is
looked at.

One thing they can do. A server killed in the middle of writing such a
request leaves a request cut short with a whole request inside it, and
that is not told from a request whose length damage changed, with
acknowledged requests after it. The start reads it as that: it says
damage, and that whoever sends a request can bring this about and that
nothing acknowledged is known to be lost; it keeps the file and counts
it; it replays what it found, under the bounds below; and a server told
`--wal-stop-at-damage` stops. So whoever may send to a server can, with
a request made for it and a kill or a loss of power that falls inside
the write of that request, have the next start say damage where there is
none, and stop it where it was told to stop at damage. It costs no
acknowledged row. The other way round, reading every such end as a torn
end, lost every acknowledged request behind one changed bit without a
word, and that is the worse of the two.

After bytes that are no request the start looks at every byte for the
next whole request, by its length, its checksum and what a request
begins with. Where the damage fell on a request of such a sender's,
bytes inside the request that pass for a request are found so. Whatever
is found after damage, in that file, is held to what a server takes from
a sender: the greater of this server's limits (`--max-decompressed-mb`,
`--max-body-mb`, `--max-grpc-message-mb`) and 1 GiB once decompressed,
and the greater of `--max-request-rows` and 1,048,576 rows. One that
says more is not replayed, and is said with the damage. And what is
found in one file is held together to what a server lets one file come
to: that bound of one request and `--segment-mb` more, decompressed, and
the rows of two requests. A server never wrote more into a file; bytes
made for it can hold hundreds of requests that each decompress to the
most one may, and a start holds a file's requests in memory together.
That room bounds what a start decompresses of the found requests of one
file, and not only what it keeps of them: a found request that is
decompressed and then refused, for its rows, as too large, or because it
breaks off, takes of the room what one that is replayed takes. One that
is refused by what it says of itself, before any of it is decompressed,
takes nothing. One that says what it holds, within what a request may,
and then breaks off takes what it says, whether or not that much was
made of it: the beginning of a zstd frame that says 1 GiB, with nothing
behind it, takes 1 GiB of the room and costs a start nothing, and what
is found behind it in that file is left out as behind any request that
took the room. Were it only the replayed ones that took room, bytes made
for it would have a start decompress hundreds of times that room for one
file, one request after another, and keep none of it. The first found
request that would pass the room, and every found request after it in
the file, is left out and said, in one line with how many they are. That
has a cost: behind found requests that were decompressed and refused,
true ones found in the same file are left out sooner than their own
bytes would have them, said, with the file kept.

What a start says of one file is held to a size as well. The stretches
of bytes that are no request, and the requests that are whole and do not
read back, are said each by its own words up to eight of a kind. Those
after the eighth are said in one count for each thing said of them: how
many, where the first begins, and their bytes in the file. Nothing but
the file bounds their number: bytes made for it hold a million of either
in a request of 10 MiB, and with words for each the one line a start
prints of a file was over a hundred MiB.

Within those bounds a
found request is replayed as rows into
the table the file is the log of, and the key it bears is remembered as
any other. A sender can have nothing replayed so into a table that it
could not have sent there itself; and to have another sender's request
taken for a repeat it would need that request's bytes and the name of
the table's log, which is written in the table's commits and given to
no sender. The file is kept as it was found, and a line says so, before
anything found in it is decompressed. Nothing a request says of itself,
found or not, has a start ask the machine for memory in a way the
machine cannot refuse: a request that names more than there is does not
read back, and the start goes on, with that request left out and, where
a file's found requests come to more together than a file holds, with
those.

What found requests truly hold is another matter, and the bound on it is
not small. It is no less than 1 GiB for one request whatever this server
is told, since the file may have been written by a server told more,
whose requests this one is to read back. So the found requests of one
file can hold 1,056 MiB at once at the defaults (1 GiB, and the 32 MiB
of `--segment-mb`), where the files a server wrote itself hold 288 MiB
(`--max-decompressed-mb` and `--segment-mb`). That holds only for bytes
made for it: true requests found behind damage hold what a server took.
A machine with that much to spare starts as said above. One with less
is killed for memory at every start that reads such a file. The file is
under `damaged` by then, whole, and the last line the start printed
names it and says that the requests found after its damage are read back
next. A start told `--wal-stop-at-damage` decompresses nothing found in
a file it is to replay: it says the damage and stops. (A file that an
earlier start replayed and committed, and that is still there, is asked
once more for the keys of its requests before it is deleted, the found
ones under the same bounds, by a start told to stop as by any other.)

What the looking costs is bounded for each file: the bytes summed for
checksums that do not hold are counted, and past sixteen times the
file's length and 64 MiB the start stops looking, says that the file
was not looked through to its end, keeps it, and replays what it had
found; a server told `--wal-stop-at-damage` stops there. A request cut
short is looked through in the same way and under the same bound, and
a long one can use the bound up with no damage and nobody's doing:
bytes as good as random, which a compressed request's are, pass for the
beginning of a request about once in 2^47 places for each byte that is
left of the file, and each such place costs a checksum over half of what
is left, on average. For a request cut short after R bytes that comes to
about R^3 / (3 x 2^48) bytes summed: 1.3 MiB at 10 MiB, 340 MiB at 64 MiB
and 2.7 GiB at 128 MiB, against a bound of 1,088 MiB at 64 MiB and
2,112 MiB at 128 MiB for a file that holds nothing else. Measured on
three stretches of such bytes at each length, on one core of an arm64
machine: at 10 MiB between nothing and 1.5 MiB were summed, in 0.02 s;
at 64 MiB 314 to 462 MiB, in 0.12 to 0.13 s; at 128 MiB the bound was
used up in all three, after 0.16 to 0.19 s. So with such bytes a
server that takes bodies of 10 MiB, the default, does not meet it; one
told to take bodies of about 100 MiB and more (`--max-body-mb`,
`--max-grpc-message-mb`) can, where it is killed in the middle of
writing such a request.

Bytes made for it meet it far sooner. In a request cut short whose
bytes are what passes for the beginning of a request, over and over,
each saying a plain request half as long as the whole, every such place
in its first half costs a checksum over half of it: with a place every
ten bytes that is the square of its length over forty, summed in vain,
and in a file that holds little else the bound is used up by 64 KiB of
them and not by 32 KiB (a test of the program's holds both). The places
can stand closer than ten bytes, and the bound grows with the file, so
it is some tens of KiB to a few hundred. A sender can put such bytes
into a request that is in order otherwise, compressed by itself in a
way that leaves them as they are, and it takes a kill or a loss of
power in the middle of writing that request.

The cost is the same in both cases: the start says that the file was not
looked through to its end and that those bytes may be damage, keeps the
file, and stops if it was told to stop at damage, with no acknowledged
row lost.

What the looking misses: a plain request that begins with a field no
export request has, and a zstd request that begins with a skippable
frame, are read where they follow a whole request and are not found
after damage. Behind damage that is said they are part of what is left
out, and said so. Behind a header whose length a changed bit made reach
past the file's end it is worse, where every request after that header
is of these two kinds: none is found, so nothing whole lies after the
header, the file reads as ending in a request cut short, and nothing is
said, with those requests acknowledged and left out. That is a loss
without a word. It takes a changed bit in the length of a request and a
file whose later requests all begin so, which the requests of no
exporter we know do; its odds are small, and it is there. What would end
it is a checksum of the header's own, which the files of the log do not
have in this form: a header that is whole by its own sum, with a request
the file does not hold, is a torn end, and one that is not whole is
damage, whatever lies after it.

The log of a table that requests name is read the same way, at a start
and where the table's log is read later, because the catalog was away when
the server started: the table is opened with what can be read, and the
file is kept under the server's `damaged`. A server told
`--wal-stop-at-damage` stops at its start; where it finds the damage
later it does not open that table and does not read its log again: it
says why, stays not ready, tells a request that names the table to
send again, takes requests for its other tables and opens those of them
that have rows left in the log, until it is started again without the
flag or with the log looked into. A table that cannot be opened for
another reason, a file of its log that the disk gives an error for, is
left alone for a wait by the look that found it so, and tried again by
the look that comes after the wait: one second, and twice as long after
each look that fails for a reason of the table's own, up to half a
minute. Where the opening failed because the catalog was away or the
store did not answer, as far as the failure says so, or because a
directory of the table's log could not be listed, the wait does not
grow, however often it fails so: it is one second for a table that has
not failed for a reason of its own, and for one that has, what those
failures had brought it to. That is what the look is for. The wait
is the look's alone: a request that names such a table has it opened at
once, whatever the look last found. The other tables are opened
meanwhile, and the server is not ready until that one is, nor while a
request is opening a table that has rows left in the log, nor while such
a table is being closed for want of requests, until it is closed: a
close that fails leaves its last rows in the log.

The look is made each second until the server is ready, also after one
that found every table open, and each time after the catalog has
answered, so that nothing lies between a look that finds every table
open and the server's being ready. A server that waits for the catalog longer
than `--table-idle-secs` has its tables closed for want of requests
meanwhile, each close fails with the catalog away, and the look that
follows opens those tables again before the server is ready. Once the
server is ready no look is made. A table whose close fails after that
has its last rows in the log until a request names it or the server is
started again, and the line the server prints of the close says so.

A server that is not ready says why, in a line that begins `not ready`,
and says a reason whenever it is not the one it last said: one that
waited for the catalog and then finds a table's log damaged says both.
What it says is held to a size. The second such line may come a second
after the first, the third a second after that at the soonest, and each
one more after a wait twice as long, up to a minute. So a reason that
stays is said within a minute of its coming, and reasons that take turns
each second, as the two of a table that is tried and then left alone for
a while, are a line a minute in the end.

That line names one table: the first by its name among those the look
could not open. Each table that could not be opened for a reason of its
own, as one whose log is damaged, has a line of its own besides, which
begins `the table` and gives the reason: when the table first fails,
and again only when its reason is another than the one last said of it,
not at every look. Eight tables are said at a look at the most, and the
others at the looks that follow. So the server's log says why of every
such table, which is where a request that names a table with a damaged
log is told to look. A table not opened because the catalog was away or
the store did not answer, or because a directory of its log could not
be listed, has no line of its own: that is taken for one reason for all
of them, and the look's, and where the failure of a second such table
reads otherwise than the first's, it is in no line. Of the tables whose
directories could not be listed, the line that begins `not ready` says
after its reason how many there are besides the one it names. A
table whose log is taken away while the server runs is forgotten by the
next look: it keeps no server from being ready, and nothing more is
said of it. One whose log a server told `--wal-stop-at-damage` found
damaged is not opened for a request even so, until the server is started
again. And a table whose reason reads otherwise at every try is said at
every try: each half minute in the end.

Taken away means that the table's directory is not there, or holds no
file of a log. A directory of the log that cannot be listed is another
thing: rows may be left in the log under it. Where the look cannot list the directory of the tables' logs,
or cannot read it to its end, it fails and says which directory and
why, the server is not ready, nothing is forgotten, and the next look
lists again. Where it cannot list a table's own directory, or look at
what is in it, that table has failed as one whose opening did: for no
reason of its own, so its wait does not grow, and the other tables are
opened. Such a table is listed again at every look, whatever is left of
its wait, and is named in the line that begins `not ready` where it is
the first by its name. A start that finds either ends there and says
which, and how many more tables' directories it could not list: one that
began as if there were no log would say it is ready with rows left in
it. What a start that ends says is its failure whole, said once, and
neither cut nor put on one line. The reading of what a log has left goes
by the same rule, at a start and when a table is opened: a directory of
the log that it cannot list, or the directory of an ingest thread that
it cannot look at, fails the start or the opening and is named, where
it was taken for one that is not there.

Not there is what the system says of more than a directory that was
taken away. It says it of a link that leads nowhere: a directory of the
log that is such a link holds nothing. And under a path whose volume is
not mounted there is the empty directory the volume is mounted on, or
nothing. So a server started before the volume of its log is mounted
begins with an empty log and says it is ready, while the rows of the
run before wait on the volume; and what it takes meanwhile is written
under the path on the disk below, where the volume hides it once it is
mounted. Nothing in the directory tells the server of it. Have what
starts the server wait for the mount: a systemd unit that names the
path of `--wal-dir` in `RequiresMountsFor=` is started after the mount
and not without it, and on Kubernetes a pod's volumes are mounted
before its containers start.

A `--wal-dir` that is the root of an ext4 volume holds `lost+found`,
which only root may list. The reading of what a log has left lists
every directory in `--wal-dir`, so a server that is not root ends at
its start there, and names `lost+found`; 1.0.1 ended there too, without
the path. Give the server a directory under the volume's root for its
log, or the right to list `lost+found`: on Kubernetes an `fsGroup` on
the pod gives its group the volume with what is in it, as the manifests
in `deploy/k8s` do.

One reason is said and kept in 4 KiB at the most, under the words that
say which table: a store's refusal carries whatever the store answered
with, and of a longer one the end is cut, with a word that it was. Two
failures that are alike in what is kept of them are one reason, whatever
was cut of each. And a reason is said on one line: where what the store
answered with has a control character, the end of a line among them, or
one of the two separators of lines and of paragraphs (U+2028, U+2029),
the line has a space.

`scripts/log_guard_check.sh` asks both of the program: a second server
beside a first, a start after a kill, starts on a request cut short at
the end of a file and alone in one, and starts on damage (a byte changed
in a request in the middle of a file, in the last request of a file and
in a file of one request, and a stretch of nothing in the middle of a
file), each by a server told to stop and by one that goes on, whose kept
file it compares byte for byte. It also asks what the bytes of a request
can do (a request cut short that holds a whole request, which is damage
that a sender can bring about and is said as that, and a request found
after damage that says it holds 2^62 bytes) and what a loss of power
leaves (blocks set aside at a file's end and never written, which needs
a file system that does that and says so, and a file nine bytes longer,
of nothing), each of which a server told to stop is to start on.

### The name of a log

Each log has a name: 32 characters in the file `log-name` in the log's
directory, which is `--wal-dir` for the server's own table and
`tables/<namespace>.<table>` under it for a table that requests name.
The name is made when the directory is first used, and kept for as long
as the log is. A commit that puts rows from the log into the table says
in the table, under that name, which segments of the log they came
from: the table has a property `siglake.wal.<name>`, whose value is the
commit's time in milliseconds and then the segments by ingest thread,
start and number. `1766300000000|0/1766299990000482913:12-14` names the
files `1766299990000482913-00000012.wal` to
`1766299990000482913-00000014.wal` in `shard-00`. The start is the
millisecond in which the server began the log and six digits drawn by
chance, so that two servers on copies of one log name their files apart.
Up to 1.0.4 it was the millisecond alone, and each release reads the
files of both. A server that stopped after a commit and before it deleted
the files of that commit's segments finds them named there when it
starts, and does not read their rows into the table a second time. What
a server remembers of the requests it took is remembered under the name
as well ("Requests sent again").

So a name is not replaced. Where `log-name` is there and cannot be read
(an error of the volume, no permission, bytes that are no text), or
reads and is no name, which is 32 characters of lower-case hexadecimal
(zero bytes where the name was, a name cut short), the server does not
go on under another name. It says which file, and of what the file
holds only how long it is. A `log-name` that holds nothing while the
log has segments is the same: the name they were written under is lost.
Under another name the server would find no segment committed, read
again those that are committed and still in the log, and have their
rows in the table twice; and a request sent again would not be known,
and would be taken a second time. 1.0.0 and 1.0.1 made a new name
wherever the file did not read, and took whatever it read for the name.

**A log's directory is for one server, and is not put back from an
earlier copy.** The entry names the segments of the log's last commit,
and of those before it only the ones whose files are not known to be
gone. A copy of the directory can hold the files of an earlier commit.
Nothing names those any more: a start on the copy reads them and puts
their rows into the table a second time. It says that it read them, and
not that they are there twice. It was seen in tests: with a second server
started on a copy after the first had made two commits, and with one
server whose directory was put back from a copy made before them. By the
code a snapshot of its volume does the same, and it is so in every
release, this one too. So give a second server a `--wal-dir` of its
own that is empty.

Where a volume is lost and only a copy of the directory is left, the
table says what to do: its entry for the log begins with the time at
which the log's last commit was begun, by the server's clock. (Where the
catalog's database was put back, see to that first: [When the catalog's
database is put back](#when-the-catalogs-database-is-put-back).)

- If that is from before the copy was begun, start on the copy: by the
  code nothing that the table has by then is read twice, and the copy's
  rows may be nowhere else.
- If it is from after, start on an empty directory and keep the copy: its
  rows are in the table, as a rule, but some may not be where the last
  commit came only seconds after the copy, or before the server had
  caught up with what an outage had left waiting. A start on the copy can
  put others in twice, and to take in only what is missing was not tried.
- If the table has no entry for the log, it does not say: an entry goes
  thirty days after its log's last commit (below), and a log that has
  never committed has none. If it did commit once, a copy from before
  its last commit can be read twice as well. So start on an empty
  directory and keep the copy, unless you know that nothing of this log
  was ever committed: its rows are nowhere else then, and you start on
  the copy.

On an empty directory the server makes a new name for its log. A request
that it took before is not known then, and is taken again if it is sent
again.

Of several tables each has a log and an entry of its own: start on the
copy only where it is so of each whose log in the copy has a file
`.wal`.

Where a server has run on a copy already, and the copy holds rows that
must not be lost, see first that the server on the copy does not run,
and is not started again by whatever starts it, until the files below
are moved: where it runs, kill it (SIGKILL: told to stop, it first
commits what its log holds). Then stop the server on the log that the
copy was made from, in order, and see that no file `.wal` is left in
that log. By the code every file that the copy had when it was made is
then in the table, but for what that server said was damaged. Move those
files out of the copy, to a place outside `--wal-dir`, each under the
name of its own directory (files of two ingest threads can bear one
name): they are the ones whose name begins with a time (thirteen digits,
in milliseconds) from before the first start on the copy. The start
after that reads what is left, which is that server's own. (Tried with
one table and one such file.) If the other did not end in order, the
logs do not tell which of these rows are in the table.

Do this to the copy alone. In the log that it was made from, files
written since can begin with the same time, and to move them out leaves
their rows out of the table. Where it is that log's server that stopped,
end the one on the copy in order, and start the one that stopped again
as it is: by the code, what its log has left is what it took since its
last commit, as a rule. Then, once neither log has a file `.wal`, give
one of the two servers an empty `--wal-dir` before both run again.

A start reads the name of the server's own log, and ends where it
cannot. Of a table's log it reads the name only where that log holds a
segment, and ends likewise. A table's log without a segment is passed
over at a start: the server says it is ready, and the first request
that names the table finds the name that cannot be read. The table is
not opened and the request is told to send again, as is each request
after it, and the server's log has a line that begins `the table` for
each of them: a request that waited while another's opening failed
opens the table again itself, so the lines come as fast as the senders
send.

A name is made only where the file is not there, or holds nothing in a
log without segments, which is what 1.0.0 or 1.0.1 left of a first
start that was cut short as the name was written. The server says a
line when it makes a name over such a file: what it remembered of
requests under a name that the file held before is not known under the
new one. From 1.0.2 the name is written beside the file, as
`log-name.new`, synced and renamed into its place, and the directory is
synced before the name is used: the file is not there, or holds a name
whole. A `log-name.new` that a stop in between left is written over by
the next making, and is never read.

A server stopped by this is started again so:

1. See whether the file reads after all, and as a name: its
   permissions, the state of the volume, 32 characters of lower-case
   hexadecimal in it. Once it does, start the server: nothing is
   forgotten, and nothing is read twice unless the log was put back from
   an earlier copy (above).
2. If what was in the file is lost, look for the name in the table. The
   newest `metadata/v<N>.metadata.json` of the table (for a table in a
   catalog, the file that `siglake catalog where` names) has under
   `properties` one `siglake.wal.<name>` for each log that committed to
   the table in the last thirty days. This log's is the one whose value
   names a segment whose file is in this log's directory: the start in
   a file's name is a time in milliseconds, with six digits drawn by
   chance after it from 1.0.5 on, which two logs share only by chance.
   Where other servers write the same table, each has a log
   and an entry of its own, and an entry under the name that another
   server's `log-name` holds is that server's, whatever it names: look
   there first. Write the 32 characters of this log's entry into
   `log-name`, and nothing else, and start the server: the files named
   there are let go of unread, and the requests it remembered are
   known.
3. If none of them names a file that is in the log, no commit says of
   any file there that its rows are in the table. Remove `log-name` and
   start the server: it makes a new name and reads every file once.
   What it remembered of requests is not known under the new name: one
   from before the stop that is sent again is taken a second time. (A
   log that made its last commit more than thirty days ago may have no
   entry for that reason alone, and may hold files that are then read
   a second time: see below.)
4. If the table's metadata cannot be had, remove `log-name` and start
   the server all the same. Nothing is lost. The segments that the last
   commits before the stop put into the table, and whose files were not
   deleted yet, are read again, and their rows are in the table twice:
   which those are cannot be told from the log alone. What the server
   remembered of requests is not known under the new name here either.
   A server that was stopped in order, and had let go of every file,
   leaves no segment in its log (no file `.wal`), and has none to read
   twice.

A log that 1.0.0 or 1.0.1 ran under something that is no name is a case
of its own. Those releases made names of 32 characters only, but took
for the name whatever text the file held, without the white space
around it: zero bytes that a loss of power left where the first name
was being written, or what a hand put there. Such a log worked, start
after start, and this release refuses the file wherever it reads the
name. Where the log made a commit in the last thirty days it is told
by the table: the newest metadata has a property `siglake.wal.`
followed by what `log-name` holds, without the white space around it
(a zero byte is written `\u0000` there). Steps 2 to 4 are not for it:
what the file holds cannot be written back as a name, and no name is
typed into the file by hand, under which the files that are committed
would be read a second time. Move the segment files that the entry's
value names, which are committed (the value is read as above), to a
place outside `--wal-dir`: moved and not deleted, so that a slip in
reading the value can be put right, and outside, because a file named
`.wal` under the log's directory may be taken for a segment. Then
remove `log-name` and start the server: it makes a name, and reads
once the files that are left, which no commit had. Nothing is then
read twice and nothing is lost. Keep the files that were moved until
the table is seen to miss nothing. What the server remembered of
requests under the old name is not known under the new one, as in step
3.

Two things take that ground away. A log that made no commit for more
than thirty days has no entry (below), and is then as in steps 3 and
4. And two logs whose files held the same thing that is no name, as
two files of 32 zero bytes do, are two logs under one name: the one
entry in the table is that of whichever committed last, and says
nothing sure of the other's files.

A server that runs takes up a mended name by itself where the log is a
table's: the name is read each time the table is opened, which is at
the next request that names it, or, in a server that started while the
catalog was away and is not ready yet, at the next look after the
table's wait. The name of the server's own log is read at a start
only, and a start that ended is made again.

Do not put the name of another log into the file: two logs under one
name write over each other's entry in the table, neither is then kept
from reading its segments a second time, and a file of this log that
the other's entry names is let go of unread. From 1.0.5 two servers under
one name stop each other as well, each at the other's next commit.

An entry stays in the table for thirty days after its log's last
commit. Each commit of a log takes out the entries of all other logs
that are more than thirty days old by its server's clock, as those of
logs that went with their servers. An entry bears the time of the
server that made it, so a clock that runs ahead shortens the thirty
days. (1.0.0 and 1.0.1 went by the commit's own time, which is its
server's clock, or the time of the table's last update and a
millisecond more, whichever is later: in a table whose last update
stood more than thirty days ahead of its servers' clocks,
every commit of a log took out every other log's entry, and a server
of either that commits to the table beside still goes so.)
A log whose entry is gone can no longer be told which of its
segments were committed: its `log-name` reads, the table has no entry
under that name, and the next opening of the log reads every file in
it. Rows that were acknowledged before may then be in the table twice,
which are those of segments that were committed and whose files were
still in the log. No row is lost. That is a server that was away for
more than thirty days with its log kept, while other servers wrote its
table; and as much the log of a quiet table in a server that ran all
the while, which is read when a request next names the table.

A log without a segment (no file `.wal`) has nothing to read twice.
That is what a stop in order leaves of a log, and what the closing of
a table leaves that no request named for a while. Where segment files
are left and the entry is gone, leave them to be read. A file is to be
removed only where its rows are known to be in the table, and a stop
that ended without an error does not say that of every log: a table
that the server had closed meanwhile and said `did not close cleanly`
of, one that it said `could not be opened`, and one that a request was
opening as the server left, keep in their logs what no commit has, and
the lines of a server do not tell for certain which tables were open
when it stopped. (A stop at which a table `did not end cleanly` ends
with an error.) Where the newest metadata of the table still has the
entry under this log's name, none of this is wanted, unless the log was
put back from an earlier copy (above). All of it is so in
1.0.0 and 1.0.1 as well, and is known by reading the code: it was not
tried.

The log of a table says one thing more, in the file `kind` beside
`log-name`: which kind of telemetry its requests are, `logs`, `traces`
or `metrics`. It is wanted of a table that is not made and whose log
holds segments: a table that is made says what it is, whatever the
file holds. That is seldom so. Opening a table makes it, before a row
is in its log, so a first request and a stop leave a table that is
made. The table's metadata has to be gone at a later opening while its
log was kept: a table that was dropped, or a server started on a kept
log with another root or another catalog. (Whether a root on a local
disk can lose the metadata of a table just made, at a loss of power,
was not traced.)

Such a table is made as the `kind` of its log says, whoever opens it:
the file says it, and no row is read to tell. A request of another
kind that names the table first does not say what it is: the table is
made for the kind the file says, the rows in the log are read into it
as they were sent, and the request is refused as one of the wrong kind
for the table (400). Where the `kind` of such a log is there and
cannot be read, or names no kind, the table is not opened. A start
ends there and says which file; a server that started while the
catalog was away, and so opened no table at its start, is not ready
while the table is unopened, and says why; and a request that names
the table is told to send again (503). Each such request opens the
table again, as with a name that cannot be read: a question to the
store or the catalog, a listing of the log and a line of the server's
for every one. 1.0.0 and 1.0.1 took the server's own kind for it, or
the kind of the request that came first. A log without a segment holds
no row, and its `kind` is written anew by whoever opens the table. A
`kind` that is not there, in a log with segments, is taken for the
kind of whoever opens the table, the server's own at a start and else
the request's: such a log is one from before logs said their kind.

What counts as a segment in this is any file named `.wal` anywhere
under the table's directory of the log, which is more than a start
reads: it reads the files in the directories of the ingest threads. So
a stray file of that name, in the log of a table that is not made, has
the table made as `kind` says, or not opened where `kind` does not
read, though no row is read from it. Keep what is moved aside out of
the log's directory.

To start a server that ended there, write the kind that was sent to
the table into the file: `logs`, `traces` or `metrics`, and nothing
else. Be sure of it. With the wrong kind in the file, or with the file
removed, the table is made for a kind that its rows are not, they are
read into it as rows of that kind, and the files of the log are let go
of: what was sent is then nowhere as it was sent. A segment does not
say its kind where a hand can read it (it holds the requests as they
came, compressed where they were), so go by who sends to the table,
and to which endpoint. The table's name is no proof. A table that
requests name by their workspace alone has its kind for its name
(`logs`, `traces`, `metrics`); but a request that names the table
itself (`siglake-table: acme.logs`) and is sent to the endpoint for
traces makes `acme.logs` a table of spans, and nothing in the log's
directory says which way a table was named.

## Moving to 1.0.5

What 1.0.5 mends of a table whose catalog was put back, or no longer has it, and
of a commit whose answer was lost, holds once every program that writes the
table or deletes of it is of 1.0.5 ([the changelog](../CHANGELOG.md) has the
whole of it). No table has to be written anew for it, and no log: 1.0.4 and
1.0.5 read each other's.

Before it:

1. **See that no two servers have the same log name.** It is in the file
   `log-name` in each log's directory: `<wal-dir>/log-name`, and one for each
   table under `<wal-dir>/tables/`. Two servers have the same one where the
   directory of the one was copied for the other, as with a volume or an image.
   Up to 1.0.4 both ran on. From 1.0.5 each ends itself after the other's next
   commit. Before the move, stop both in order, see that neither log has a file
   `.wal` left, and start one of the two on an empty `--wal-dir`. It does not
   know then the requests that it took before. Where files are left, see "A
   log's directory is for one server" under [The name of a
   log](#the-name-of-a-log).
2. **See that whatever starts the servers again does so after a status that is
   not 0**, and not only after a signal: where a server of 1.0.4 that could not
   go on ended itself by a signal, one of 1.0.5 ends with status 1. (A crash of
   the program is a signal still.) Of systemd, `Restart=on-failure` and
   `always` do it, and `on-abnormal` and `on-abort` do not. Kubernetes starts a
   pod of a StatefulSet or a Deployment again after either.
3. **See that commits are being made.** Do not begin while they stand still, as
   while something holds a lock in the catalog's database. A server of 1.0.4
   that is killed then leaves its commit there for as long as the lock is held.
   If that is made after the new server has started, the new one ends itself
   once, and is to be started again ("A server that stops at another record of
   its log" under [What to watch](#what-to-watch)).
4. **See that no table's catalog has been put back** without its having been
   seen to. A start on one is refused if the later version is still known
   ([When the catalog's database is put
   back](#when-the-catalogs-database-is-put-back)), and the line says what to
   run. That is so too of a table that was left at the earlier version on
   purpose and has had no commit since.

Then move the program that runs the table's upkeep, the compactor or the server
that keeps the table, then the other writers, and with them every job that runs
`siglake upkeep`. Readers can be moved at any time. And after it:

- Where `--upkeep-orphan-secs 0` was set as 1.0.4 advised, take it out only once
  every table has been seen to hold its rows: step 3 of [the steps by
  hand](#by-hand-and-where-a-release-before-105-was-at-work) says how to see
  whether one was put back. Of a table that was put back to an earlier version
  and written on from there, upkeep cannot tell the files that only the lost
  versions name from what failed tries have left. It deletes them, and no line
  says so: only the count `siglake_upkeep_orphans` rises, as it does for what
  failed tries have left. At its next look, ten minutes after the program's
  start at the default, those go that are more than a day older than the oldest
  version kept, and the others as they come to that age. (A version is kept for
  32 minutes after the next one is made, `--upkeep-keep-secs`.) After it those
  rows cannot be had back: `siglake catalog point` refuses the version that had
  them, which `is not in the store` or `is not whole`. (The first was seen in a
  run, with shorter times than these.)

  Where a release before 1.0.5 has made a table anew over an old one, upkeep
  says once the setting is out, or up to a day after the move where nothing was
  set, that `the files of another table lie at …`, and fails at each look until
  you have chosen one of the two: "The files of another table" under [When the
  catalog's database is put back](#when-the-catalogs-database-is-put-back). Do
  not run `siglake upkeep` with `--orphan-secs 0` to have it over with: for that
  command 0 is no age at all, and not "never" as for the servers' setting.
- A `lock_timeout` that was given to the programs' role for 1.0.4 can stay or
  go ([When the catalog is away](#when-the-catalog-is-away)).
- Put alerts on `siglake_tables_set_back` and, for a server with `--no-wal`, on
  `siglake_rows_in_doubt`. A job that runs `siglake upkeep` has to look at the
  `error` that it prints as well as at its status ([What to
  watch](#what-to-watch)).
- A script that empties a table by `siglake catalog forget` and a start of the
  server has to end every server and compactor of the table before the `forget`:
  one that runs on takes nothing of the new table, and where its line has a
  command, that one would put the old table back. A server's own table
  (`--sink`) is then made by one start with `--make-over-old-files`, and the
  start after it is without. One that requests name is made by `siglake
  create-table <namespace.table> --tables-root … --make-over-old-files`, with
  what the old one had (`--shape traces` or `--shape metrics` where it is not
  one of logs, `--partition day` where it is divided by days, and its `--index`
  and `--retention-secs`, if any), before any start. Start the other programs
  and every reader after that. What a script that sends the same requests again
  has to do besides is under "No row" in [When the catalog's database is put
  back](#when-the-catalogs-database-is-put-back).

To go back to 1.0.4 was not tried. By the code it reads what 1.0.5 has written,
and has the faults again that the changelog names under it. Stop each server in
order first, so that nothing is left in its log. Take `--make-over-old-files`,
`--go-on-from-older-version` and `--wal-stop-at-another-record` out of its
settings: 1.0.4 does not know them, and does not start with them.

## Moving to 1.0.3

A list of a table's files that a release up to 1.0.2 wrote has no sum of what
it says. One changed bit of it can name another file, and upkeep of those
releases deletes the file that is then not named: a row's only copy
([the changelog](../CHANGELOG.md) says how that was found). From 1.0.3 nothing
is deleted on such a list's word alone, and no list with a sum is written on
it. So, of a table that was written before:

- **Move first the program that runs the table's upkeep**: the compactor
  where there is one, else the server that keeps the table. Until it is
  moved, its looks delete by such lists as before. Then the writers, soon
  after: each commit of an older one writes a list without a sum again,
  which the keeper mends at its next look. Readers at any time.
- **There is nothing else to do for a table that a program keeps.** At the
  keeper's first look over the store, `--upkeep-interval-secs` (ten minutes)
  after its start, the newest version's list is written again with a sum,
  and so is the one beside each gathered manifest, before anything is
  deleted. The lists of earlier versions stay without one, and go with their
  versions; upkeep reads those versions' manifests meanwhile.
- **For a table that nothing keeps** (no server and no compactor running on
  it), `siglake file-list --table …` writes them, or `siglake upkeep --table
  …`, which also takes old versions away. Either is enough, once.
- `siglake upkeep --dry-run` prints how many versions have a list without a
  sum (`lists_without_a_sum`).

And of servers that take rows:

- **One that writes the events table of siglake 0.5** (`--shape events`) is
  not moved as it is: this release neither reads nor writes such a table.
  Let the old release store what is in its log: stop it, and see that
  `--wal-dir` holds no segment. Then give the new one a location for a table of
  logs and a log of its own.
- **One told nothing is held to less.** Its memory to three quarters of what
  the process may use, less 16 MiB for each worker, and to half of it at the
  least (`--ingest-memory-mb`, [in a small
  container](#an-ingest-server-in-a-small-container)), and its log to half of
  what the log's disk has for it when the server starts, no longer of the
  disk's size (`--max-uncommitted-mb`). A server with memory to spare may take
  fewer rows a second than on 1.0.2, and one whose log shares its disk with
  other data may answer 429 sooner while commits cannot be made.
  `--ingest-memory-mb 0` holds the memory as 1.0.2 did, and a
  `--max-uncommitted-mb` that is more than that half, and less than the disk
  will have free, lets the log grow further.
- **One that is told no `--scratch-dir` puts what its merges set aside on the
  disk of its log**, and no longer in the system's place for temporary files.
  A small disk under many workers has no room for it, and merges then hold it
  in memory: name a `--scratch-dir` on another disk there (["What it
  needs"](#what-it-needs)).

And of readers:

- **A reader plans for three seconds unless it is told**
  (`--max-planning-seconds`, 10 in 1.0.2): questions near one of the bounds
  that go by it are refused (400) where 1.0.2 answered them, in words that
  name the setting ([what each setting lets
  through](sql-endpoint.md#what-a-question-may-take)). Raise it where your own
  questions are refused and you know who asks.
- **A filter on a column that many `with`s made is worked out for every row
  first** where what the files are asked by would come to more than 1,000
  parts (`--max-filter-parts`). It may then fail where 1.0.2 answered, if a
  value of the column cannot be made in a row the filter would have passed
  by; `try_cast` makes a null of such a value. `--max-filter-parts 0` plans
  such a question as 1.0.2 did; with that and a `--max-planning-seconds` above
  its default of 3, one question can end a reader of 8 GiB.
- **A question that makes much in one step may be refused where 1.0.2
  answered it**, before it makes it: one value of more than a fifth of the
  reader's memory as the asker's (400, `--longest-value-mib`), and what the
  reader has not left room for (507), as more than some 48 MB of constants
  on a reader of 8 GiB, or some 24 on one with `--peers` ([what a reader
  holds](#what-a-reader-holds)).

## Moving from 1.0.0

- **Move the compactors, and whatever runs `siglake merge`, to 1.0.1 before
  the servers or together with them.** Readers may be moved before or after.
  A compactor left at 1.0.0 beside 1.0.1 servers either merges nothing of a
  table or takes its copies of short attributes away for good, by what the
  files happen to hold; no order loses a row or gives a wrong answer.
- **A compactor beside servers that merge their own commits (`--take old`,
  the default) may show no merge at first.** Its merges are of files whose
  newest row is a day behind the table's newest (`--old-after-secs`), of
  late rows, and of what a server that has left did not merge, as in 1.0.0:
  of a table that has none of these it has nothing to do, in either release.
- **1.0.0's names are still taken**, each with the arguments it had:
  `siglake serve` for `siglake ingest`, `siglake-query serve` for what
  `siglake query` becomes, `make-table` and `make-workspace` for
  `create-table` and `create-workspace`. Nothing that starts a program by an
  old name has to change.
- **An overlay of 1.0.0's that sets the query container's `args` whole, and
  not its `command`, begins them with `query` where it began them with
  `serve`.** The manifests under `deploy/k8s` start every role by `siglake`,
  to which `serve` is ingest.
- **A log written by 1.0.1 is not read by 1.0.0**; 1.0.1 reads the log of
  1.0.0. Before going back to 1.0.0 on the same `--wal-dir`, stop the server
  in order, which writes its log out.
- **A scrape of a server with tokens sends a token for every workspace**
  (`"ask": ["*"]`) to keep the series that name workspaces and tables;
  without it the scrape is answered the server's own sums. So of a reader
  with tokens: the three series that name its tables, and `/stats`, `/held`,
  `/heap` and `/heap/allocator`.
- **A table written by 1.0.0 stays as it is**, and is read as it is. Its
  rows gain the copy of short attributes only where a merge writes their row
  group again, and a table 1.0.0 has merged keeps the row groups it was left
  with.
- **Some answers are not 1.0.0's.** A request of more than 1,048,576 rows is
  refused (413, over gRPC `RESOURCE_EXHAUSTED`) unless `--max-request-rows`
  says another number. A table that is not there is 404 with the kind
  `table`, where it was 400 with the kind `question`. `public` is a
  workspace's name like any other, and a reader is not started with a table
  named `public.x`. A connection of HTTP/2 to a reader may have 100 requests
  under way where it had 200.

Of these, the log is under "Requests sent again", the tokens and what a
scrape sends under "Tokens", the manifests under "Kubernetes" and the names
under "The programs"; each answer that changed has its entry in the
[changelog](../CHANGELOG.md).

The order of the first is for the copy of short attributes that a 1.0.1
server writes into files of long values ([sql-endpoint.md](sql-endpoint.md),
"Long values"), of which 1.0.0 knows nothing. No order loses a row or gives a
wrong answer; the wrong one loses what the copy is for. What 1.0.0's
programs did with such files, as released, on 518,900 spans of agent
runs:

- **Its reader reads them**, from the map as it reads any file. The
  twenty questions had the right answers of the files a 1.0.1 server
  wrote: 52.7 GiB read in 67 s, where 1.0.1's reader read 12.5 GiB in
  18 s.
- **Its compactor and `merge` refuse a merge whose files do not all have
  the same columns**: "has a column the table has not". `merge` ends
  there with nothing committed, and the rows stay in the files they were
  written in. That is so of files with the copy beside files without (a
  1.0.0 and a 1.0.1 server writing one table: 79 files, 39 with), and of
  files that all have it when one is without a map of typed values the
  others have, as a file of few rows can be (a 1.0.1 server of sixteen
  workers: 74 files, one of 30 rows with no `span_attributes_bool`). A
  1.0.1 `merge` put both tables together afterwards.
- **Where every file of a merge has the same columns it merges them and
  says nothing** (a 1.0.1 server of one worker: 61 files into 3). The
  rows are written again with the copy's column as one more column and
  without the entry in the footer that says what it is, so every reader
  reads them from the map from then on, and they do not get the copy
  back: 1.0.0 wrote the 61 files' rows as three row groups of 340 MiB to
  1.8 GiB, and a merge writes again only row groups under 8 MiB. A 1.0.1
  `merge` of the three files copied their row groups as they were. The
  column's bytes stay in the file unread (0.4% of it), and the manifest
  entries 1.0.0 wrote hold sizes and counts under two field ids that are
  no column's (1,000,000,026 and 1,000,000,027), and bounds under the
  first.

All twenty questions had the right answers of each of these tables,
after 1.0.0's merge or its refusal and after a 1.0.1 merge, by 1.0.1's
reader each time and by 1.0.0's each time it was asked. DuckDB
1.4.5 by `iceberg_scan` and Spark 3.5.6 with Iceberg's runtime 1.9.2 read
of the table 1.0.0 had merged, before the 1.0.1 merge of it and after,
the rows and attributes they read of a table 1.0.1 alone wrote: the
table's 35 columns and none more, the figures under the two ids passed
over.

So a compactor left at 1.0.0 beside 1.0.1 servers either merges nothing
of a table or takes its copies away for good, by what the files happen to
hold.
