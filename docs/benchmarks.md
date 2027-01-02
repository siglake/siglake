# What has been measured

> Paths under `infra/`, `results/` and `dashboard/`, the manifests under `deploy/k8s/overlays/eks-*` and the
> scripts that drive them (`release.sh`, `eks_*.sh`, `cluster_writers.sh`) are the project's test rig on AWS,
> which is kept outside this repository. They are named here as the record of how a figure was measured.

One run of each benchmark, what it was run on, and how to run it
again. Every figure here is from a result line under `results/`, and the
status dashboard's data is built from the same lines
(`dashboard/build_data.py`), but for the traces and the metrics, which are
the benchmark repository's. The newest sets are each on a release's
defaults: the logs release `1.0.4`'s, of 30 December 2026, the traces and
the metrics release `1.0.1`'s, of 20 December ([The newest sets, on the
defaults](#the-newest-sets-on-the-defaults)). Most of the others here are of
18 December 2026, run with the programs of release `1.0.0` as its page on
GitHub holds them (`scripts/release_bench.sh` and `scripts/ten_billion.sh`
with `RELEASE_PUBLISHED=1`): the two of a billion rows on arm64 and on x86,
the ten billion rows on arm64, with the index named under the rule below.
Two loads are of release `1.0.2`: Hippodrome's rows sent to it by its own
client on 26 December 2026 ([Hippodrome, a billion
rows](#hippodrome-a-billion-rows)), and one of the ten billion rows, of
which only the time until it was at rest is given ([The hard corpus, ten
billion rows](#the-hard-corpus-ten-billion-rows)).

## The machine and the rule

One **m8gd.4xlarge** in us-west-2: 16 Graviton4 vCPU, 64 GiB, local NVMe,
the table in S3 in the same region. The rows go through the ingest role
(`siglake ingest`; in release 1.0.0, which most of these figures are of,
`siglake serve`) on its defaults from sixteen connections of a load generator on the
same machine, each request synced to the write-ahead log on the NVMe before
its reply. The questions are then asked of the table the server left, by
the reader (`siglake query`; in 1.0.0 `siglake-query serve`) on the same
machine.

- **Rates.** *Acknowledged* is rows a second while sending. *Until every
  row is in the table* is the rows over the time from the first request to
  the commit after which the table holds them all: this is the figure set
  beside another system's time until every row could be asked for. The
  server goes on merging after it, and the questions were asked of the
  table as that left it. Release 1.0.0's sender did not measure when the
  merges ended; a sender since release 1.0.1 does ([The newest sets, on
  the defaults](#the-newest-sets-on-the-defaults)). MiB/s is of uncompressed OTLP
  protobuf.
- **Cold.** The first ask of a reader just started and ready, with the
  machine's page cache dropped. Before it says it is ready a reader has
  read the table's version and its list of files, in two or three small
  requests that are not in the time.
- **Warm.** The question asked again with data caches off
  (`--keep-no-data`): what a question read of a file's rows and word lists
  is not kept for the next ask. Each file's index directory and Parquet
  footer are kept, and the directory lists the file's commonest words with
  their counts, so a few counts are answered from it with no request to the
  store: three of Hippodrome's 57 questions (in release 1.0.0's sets 1.4 to
  1.5 ms), four of the sixteen operations and two of the 41 (in release
  1.0.0's sets 0.9 to 1.3 ms). The published
  Hippodrome run also had its data caches off and its files' metadata kept,
  and made at least 128 requests for each question; over the 54 questions
  for which siglake made any, the warm figures are 83.8 ms and 365.0.
  OpenSearch's cache on disk cannot be turned off, which is told where its
  figures are.
- **Fully cached.** The question asked again on the reader's defaults.
- A benchmark's figure is the geometric mean over its questions. For
  Hippodrome the statistic is the published one (cold the median of the
  first asks, warm the lower of the medians of the second and third asks);
  for the hard corpus cold is the median of the first asks and warm the
  median of every later ask.
- **Checked.** Every table is counted by DuckDB. siglake's first answer to
  each question in each turn, the cold one, is compared with the right one,
  and its later answers are looked at for errors only. The right one is
  DuckDB's over the Parquet files of a siglake table of the same rows (for
  the 41 at ten billion rows, over the corpus's own files), or for the
  sixteen operations the workload's own oracle, counted from the source
  before any system saw a row; of the newest 25 rows the oracle has the
  times, and the rest of each row was read from the table. Of a question
  that asks for any hundred rows (eight of Hippodrome's 57 and three of the
  41) only the number of rows is compared. Of the other engines on the hard
  corpus every answer was compared, cold and warm.

The index of the tables of 18 December is without the resource's and
scope's attribute
values, which a server has also built by default since later on 15
December. The figures they are set beside were made without, so the
benchmark scripts now name their index without them, and a run again stays
like for like. With them, ten billion rows load at 5.8% less.

## The newest sets, on the defaults

The newest sets of logs are of release 1.0.4, as its page on GitHub holds
its programs, with every setting at its default: the index holds the
resource's and scope's attribute values too. They were loaded and asked by
the rule above on 30 December 2026, the last questions of the ten billion
rows after midnight (UTC), on the same machine type, Hippodrome in six
turns of three asks and the hard corpus in three turns of one cold ask and
five more, as release 1.0.0's ten billion rows below were, where its
billion rows below have three asks in each of six. Each is the first load
that the release's programs made of its test. The traces and the metrics
are release 1.0.1's, the benchmark repository's trials of 20
December 2026, on an m9gd.4xlarge (16 arm64 vCPU, one NVMe disk) in the
same region: for each question a reader just started, with the page cache
dropped, is asked once cold and five times more, in five rounds for the
smaller set of traces and in three for the others, and every answer is
compared with the truth, which DuckDB makes.

| | release, day | load, until every row is in the table | load, until nothing is left to merge | stored, a row, span or point | cold / warm / fully cached, and the questions answered |
|---|---|---|---|---|---|
| Hippodrome's logs, a billion rows | 1.0.4, 30 December | 5,362,856 rows/s (2,198 MiB/s) | 4,597,058 rows/s (1,884 MiB/s) | 33.7 bytes (25.1 data, 8.7 index) | 131.8 / 62.0 / 16.8 ms, 57 of 57 |
| the hard corpus, a billion rows | 1.0.4, 30 December | 2,812,690 rows/s (2,207 MiB/s) | 2,574,583 rows/s (2,020 MiB/s) | 61.5 bytes (42.4 data, 19.1 index) | 110.9 / 26.6 / 6.3 ms, 16 of 16 |
| the hard corpus, ten billion rows | 1.0.4, 30 December | 2,699,424 rows/s (2,118 MiB/s) | 2,511,662 rows/s (1,971 MiB/s) | 60.3 bytes (41.7 data, 18.6 index) | 218.1 / 90.6 / 12.4 ms, 16 of 16 |
| agent traces, 2,023,391 spans | 1.0.1, 20 December | 73,611 spans/s (4,557 MiB/s) | 10,532 spans/s (652 MiB/s) | 7,290.7 bytes (7,288.0 data, 2.7 index) | 517.7 / none / 131.1 ms, 20 of 20 |
| agent traces, 16,165,160 spans | 1.0.1, 20 December | 88,533 spans/s (5,453 MiB/s) | 8,087 spans/s (498 MiB/s) | 7,289.1 bytes (7,286.4 data, 2.7 index) | 899.1 / none / 226.4 ms, 17 of 20 |
| metrics, 1,004,992,911 points over 7 days | 1.0.1, 20 December | 6,742,565 points/s (2,062 MiB/s) | 5,589,526 points/s (1,709 MiB/s) | 22.56 bytes (20.37 data, 2.19 index) | 494.9 / none / 202.5 ms, 17 of 18 |
| metrics, 10,086,793,150 points over 14 days | 1.0.1, 20 December | 6,294,482 points/s (1,957 MiB/s) | 4,793,341 points/s (1,490 MiB/s) | 28.67 bytes (25.44 data, 3.23 index) | 1,282.8 / none / 559.0 ms, 17 of 18 |

MiB/s is of uncompressed OTLP protobuf: 429.70 bytes a row of Hippodrome's
logs and 822.78 of the hard corpus (822.77 at ten billion rows), and for
the traces and the metrics the bytes of the requests their records name.
*Until nothing is left to merge* runs until the table came to rest with
its last merge in it, as the sender found it. For Hippodrome's logs that
was 217.5 s, 31 after every row was in the table, and 30 of those are
the server's wait for a quiet table before its last merge. The ten billion
rows came to rest 277 s after every row was in the table, where release
1.0.3's did after 2,741: [The hard corpus, ten billion
rows](#the-hard-corpus-ten-billion-rows) says what a server has done
otherwise since 1.0.4. The traces and the metrics
were asked of a reader on its defaults, so a question asked again there is
fully cached by the rule above, and there is no warm figure. Asked again,
some of them read from the store again most of what they read cold: three
searches of the smaller set of traces 14.6 GB each, nearly all of its
table's 14.7 GB of data, and of the metrics the average over the whole
span 2.3 GB of 3.3 at a billion points and 38.3 GB of 39.8 at ten billion.
Three questions of the larger set of traces, searches of the prompts and
outputs, had no answer within the 60 s a request is given; asked once more
with the reader's own limit of 300 s, each was answered, and right, in 101
to 103 s. Of the metrics, the count of every series ever seen was refused
for memory (507) at either size. They are in no mean. The hard corpus's
warm mean at a billion rows is of fifteen later asks a question where
1.0.0's is of twelve; by the first three asks of each turn alone it is
27.9 ms. Where a figure of release 1.0.4 is lower than release 1.0.0's
below, the release, the index and the day are all other ones, and it is not
to be read as a gain of the defaults.

The sets of logs that these replace are release 1.0.3's of 27 December
2026, and those before them release 1.0.1's of 24 December, by the same
rule on the same machine type:

| | release, day | load, until every row is in the table | load, until nothing is left to merge | stored, a row | cold / warm / fully cached, and the questions answered |
|---|---|---|---|---|---|
| Hippodrome's logs, a billion rows | 1.0.3, 27 December | 5,433,676 rows/s (2,227 MiB/s) | 4,650,843 rows/s (1,906 MiB/s) | 33.7 bytes (25.0 data, 8.7 index) | 126.4 / 61.0 / 16.0 ms, 57 of 57 |
| the hard corpus, a billion rows | 1.0.3, 27 December | 2,790,443 rows/s (2,190 MiB/s) | 2,526,144 rows/s (1,982 MiB/s) | 61.5 bytes (42.4 data, 19.1 index) | 119.8 / 25.4 / 6.4 ms, 16 of 16 |
| the hard corpus, ten billion rows | 1.0.3, 27 December | 2,812,289 rows/s (2,207 MiB/s) | 1,588,000 rows/s (1,246 MiB/s) | 60.3 bytes (41.7 data, 18.6 index) | 212.8 / 89.2 / 11.9 ms, 16 of 16 |
| Hippodrome's logs, a billion rows | 1.0.1, 24 December | 5,403,537 rows/s (2,214 MiB/s) | 5,300,222 rows/s (2,172 MiB/s) | 33.7 bytes (25.0 data, 8.7 index) | 129.3 / 63.7 / 20.1 ms, 57 of 57 |
| the hard corpus, a billion rows | 1.0.1, 24 December | 2,786,473 rows/s (2,186 MiB/s) | 2,537,032 rows/s (1,991 MiB/s) | 61.4 bytes (42.3 data, 19.1 index) | 115.6 / 24.4 / 6.1 ms, 16 of 16 |
| the hard corpus, ten billion rows | 1.0.1, 24 December | 2,831,992 rows/s (2,222 MiB/s) | 2,275,488 rows/s (1,785 MiB/s) | 60.2 bytes (41.6 data, 18.6 index) | 218.9 / 88.8 / 11.0 ms, 16 of 16 |

Each set is one load and one asking of it. Hippodrome's load of 24
December had no wait for a quiet table: its last commit brought 11,038,990
rows, more than the 10,000,000 a merge aims for (`--merge-target-rows`), so
they were merged at once, and the table was at rest when that merge ended,
3.6 s after the commit. The last commits of 27 and 30 December brought
1,694,430 and 1,068,654, which wait. By the first three asks of each turn
alone the hard corpus's warm mean at a billion rows was 25.8 ms on 24
December and 27.0 on 27 December.

Release 1.0.4's sets beside release 1.0.3's:

- **Hippodrome** is slower. Every row was in the table after 186.5 s, where
  it was 184.0, and the table was at rest after 217.5, where it was 215.0.
  Two more loads by release 1.0.3 on 27 December, which were asked nothing,
  were at rest after 212.6 and 212.3 s, so this one is later than all three.
  The questions took 131.8 ms cold, 62.0 warm and 16.8 fully cached, where
  they took 126.4, 61.0 and 16.0. The rows were acknowledged at 5,668,554
  rows/s (2,323 MiB/s), where release 1.0.3 had 5,662,375 (2,320 MiB/s) in
  the load in the table, and 5,842,769 and 5,832,099 (2,394 and 2,390 MiB/s)
  in the two more.
- **The hard corpus, a billion rows,** was in the table sooner, after
  355.5 s where it was 358.4, and at rest sooner, after 388.4 s where it was
  395.9. The sixteen operations are faster cold, 110.9 ms where they took
  119.8, slower warm, 26.6 where they took 25.4, and within 0.1 ms fully
  cached.
- **The hard corpus, ten billion rows,** was in the table later, after
  3,704 s where it was 3,556, and at rest much sooner, after 3,981 s where
  it was 6,297. The sixteen operations are slower: 218.1 ms cold, 90.6 warm
  and 12.4 fully cached, where they took 212.8, 89.2 and 11.9.
- **The 41 further questions** of the hard corpus (below), which are in no
  figure of these tables, are slower at ten billion rows: 681.5 ms cold,
  402.7 warm and 108.7 fully cached, where they took 627.6, 389.5 and 106.1.
  At a billion they took 249.8 cold, 109.3 warm and 27.8 fully cached, where
  they took 248.4, 113.2 and 33.3.

Why Hippodrome's load took longer, and why the times of questions moved, was
not measured.

## The figures it is set beside

For Hippodrome the figures are the publisher's. For the hard corpus they
are this project's own measurements: it ran the other engines itself.

For Hippodrome they are what Datadog gives for Datadog BYOC 0.1.36 (the
image `datadog/cloudprem:v0.1.36`, a fork of Quickwit) on the same machine
type in another region, measured on 4 November 2026
(`bench/hippodrome-published.json`, which names the two published files
they are from): a billion rows that could all be asked for after 2,152.3 s
and whose merges had ended after 2,183.7 s, and each of the 57 questions
cold and hot by the statistic above. The load time in the published file,
2,363.7 s, has in it 180 s in which its script watches that no merge
begins; they are taken off here. Its table of results gives 338 ms hot where
this page has 344.4: the table
takes the faster of the two later tries of each round and then the median,
its site and this page the median of each try first. The same publisher
gives four more systems that are not in the table below. By the same
statistic, cold and hot: ClickHouse 1,343 and 904 ms, OpenSearch 6,089 and
266 (hot from its cache on the machine's disk), DuckDB 7,769 and 6,683;
Loki was given 600 s a question where the others had 60 and is in no mean.

For the hard corpus they are runs of Quickwit 0.9.3 (the open-source
release, from its official image), ClickHouse 26.10.2.103, DuckDB 2.0.0
over Parquet and OpenSearch 3.8.0, kept in the project's benchmark
repository, which is not public at this release (`trials/records` there,
gathered into `bench/hard-1b-engines.json` by `scripts/engines_file.py`):
one m8gd.4xlarge an engine with its table in S3, on 17 and 18 December,
each set up by the published benchmark's own adapter. ClickHouse, DuckDB
and OpenSearch had the settings of their published Hippodrome runs.
Quickwit has no column of its own there. It had the settings of Datadog
BYOC's, without the section on clustering documents, which 0.9.3 does not
have, and with times kept to the microsecond where the adapter keeps
milliseconds. Its container was held to 56 GiB of memory, and DuckDB by its
published settings to 48 GB; siglake ran on its defaults with the machine
to itself. The sixteen operations were asked by the hard corpus's rule and
every answer compared with the oracle's. Three things are to be held
against them. Each figure is of one run of three rounds; where an engine
was run a second time it was for the clock, as told below, and the second
run is the one here. The settings are the publisher's for Hippodrome and
were not tuned for this corpus, where siglake was measured on both corpora
release after release while it was written. And the loads are each engine's
own way in and not the same work as siglake's, which is sent OTLP requests
made beforehand: ClickHouse and DuckDB read the corpus's Parquet files from
the machine's disk, and Quickwit's loader (through its ingest API) and
OpenSearch's (through its bulk API) read them there and turn the rows into
JSON as they send them, on the engine's own machine. An engine's load rate
is until every row could be asked for from S3: Quickwit's until a count
gave every row, ClickHouse's to the end of its inserts, DuckDB's until its
one sorted file was written, OpenSearch's until its snapshot was mounted.
Quickwit's run on the ten billion rows is below
(`bench/hard-10b-engines.json`). ClickHouse and DuckDB were run on them
later, on 22 and 23 December, and are not on this page: ClickHouse answered
all sixteen operations, DuckDB four within the 60 s a request has.

The warm figures are not an even trade in one more respect: between the
asks siglake's reader keeps each file's index directory, which lists the
file's commonest terms, and its Parquet footer. On 14 December, with that
list unused, Hippodrome's warm figure was 119.8 ms where it was 68.9 with
it.

## Hippodrome, a billion rows

The public OpenTelemetry logs of ClickHouse's TextBench (430 bytes a row as
OTLP), and the 57 of SearchBench's 92 questions over which Hippodrome's
publisher takes its mean. Loaded and asked on 18 December by release 1.0.0,
six turns.

| | siglake | Datadog BYOC 0.1.36, as published |
|---|---|---|
| load, acknowledged | 5,757,076 rows/s (2,359 MiB/s) | |
| load, until every row is in the table and can be asked for | 5,526,685 rows/s (2,265 MiB/s) | 464,619 rows/s |
| load, until nothing is left to merge | not measured by 1.0.0's sender | 457,943 rows/s |
| stored | 29.8 bytes a row (25.0 data, 4.8 index), 97 files | 45.2 bytes a row |
| 57 questions, cold | 140.1 ms | 515.2 ms |
| 57 questions, warm | 67.7 ms | 344.4 ms |
| 57 questions, fully cached | 20.7 ms | |
| questions ahead, cold and warm | 57 of 57, 57 of 57 | |
| first answers of each turn the same as DuckDB's | 57 of 57 | |

The load is 11.9 times the published one until every row can be asked for.
The two are not the same work: the publisher's client read the rows from
Parquet and made JSON of them as it sent, on the engine's machine, which
took 2,313 processor seconds of its own, where siglake was sent OTLP
requests made beforehand, which took its sender 45.

With the reading of the Parquet file and the making of the requests in the
time, a load by release 1.0.2 was 7.2 times the published one until every
row could be asked for. On 26 December that release's own client read the
same Parquet file and made OTLP requests of it as it sent them, beside a
server of release 1.0.2 on its defaults on one machine of the same type,
with the table in S3, and every row was in the table after 298.3 s
(3,351,823 rows/s, 1,374 MiB/s). Nothing was left to merge after 329.5 s
(3,034,776 rows/s, 1,244 MiB/s), 6.6 times the published rate to that
moment; some 30 of the 31 s between the two are the server's wait for a
quiet table before its last merge.

Of the questions asked of release 1.0.0's table, the one nearest
its published figure takes 78% of that time cold and 63% warm. The figures
in the table are by the benchmark's own rule, under which an engine is not
started again between the tries of a question and keeps what it holds of
its files' metadata. With nothing of its files kept between asks and the
store asked nothing before the first question, release 1.0.0's reader
asked of this table (`--keep-no-data --metadata-cache-mb 0
--ready-unread`, six turns) gave 176.4 ms cold and 117.7 warm.

## The hard corpus, a billion rows

Ninety days of logs of 4,096 tenants with half the rows in one, 17,409
services, rows that arrive late, long rows and planted marker words (823
bytes a row as OTLP), made from the same public logs by the siglake 0.5
benchmark's own generator; and its sixteen operations. Loaded and asked on
18 December by release 1.0.0, six turns.

| | siglake | Quickwit | ClickHouse | OpenSearch | DuckDB over Parquet |
|---|---|---|---|---|---|
| load, acknowledged | 3,101,288 rows/s (2,433 MiB/s) | | | | |
| load, until every row is in the table and can be asked for | 3,030,476 rows/s (2,378 MiB/s) | 460,251 rows/s | 2,172,054 rows/s | 95,708 rows/s | 579,259 rows/s |
| stored, bytes a row | 54.1 (42.4 data, 11.8 index), 28 files | 95.7 | 106.0 | 129.3 | 51.6 |
| the operations, cold | 124.2 ms | 797.8 ms | 1,053.7 ms | 1,988.8 ms | 6,507.7 ms |
| the operations, warm | 27.2 ms | 357.0 ms | 654.1 ms | 42.3 ms | 5,396.3 ms |
| the operations, fully cached | 6.6 ms | | | | |
| operations asked | 16 | 16 | 16 | 15 | 16 |
| operations siglake is ahead on, cold and warm | | 16 of 16, 15 of 16 | 16 of 16, 16 of 16 | 15 of 15, 9 of 15 | 16 of 16, 16 of 16 |
| answers the same as the oracle's (siglake's: the first of each turn) | 16 of 16 | 16 of 16 | 16 of 16 | 15 of 15 | 16 of 16 |

**One clock.** Every time on this page, siglake's and another engine's, runs
from the sending of a request until its reply's body has been read whole.
The harnesses these engines were first asked by did not all stop there, and
what they held beyond it counted against the engine: Quickwit's ran on
until the asker had decoded the reply and shaped the answer (15.8 ms on the
count by service, next to nothing on the counts), DuckDB's until the
adapter had read and emptied DuckDB's log of its requests (78.6 to 530.9 ms
on fifteen of the sixteen), and OpenSearch's held two reads of the node's
statistics (14.1 ms at the warm median, 67.7 cold). Each was asked again by
the one clock, DuckDB and OpenSearch of a table loaded again and Quickwit
of the table it had, and those are the figures above; each record says in a
line what its clock held (`clock` in `bench/hard-1b-engines.json`). By the
first clocks they were 847.8 ms cold and 358.3 warm for Quickwit, 7,158.8
and 5,780.3 for DuckDB and 2,078.7 and 64.0 for OpenSearch, which differ
from the second asking by the run as well as by the clock. ClickHouse's
clock holds the decoding of a reply of at most 25 rows, 1.1 ms over the
time ClickHouse logs for the query, and it was not asked again.

ClickHouse and DuckDB are behind on every operation, cold and warm.
Quickwit is behind on every operation cold, and warm on all but the word
that is in no row, which it answers in 34.4 ms where siglake takes 35.4.
OpenSearch is behind on every operation cold. Warm it asked the store
nothing: what its cold request fetches stays in a file cache on the
machine's disk, which outlives a restart, cannot be turned off, and is
emptied by the benchmark before each cold request. So its warm figures are
reads of that disk, and on six of its fifteen it is ahead of siglake's warm
figure
(a scattered word in the large tenant, the old hour and the recent one, a
tenant's old day, the backfill and the word that is in no row). The like
of that is siglake fully cached, which is ahead on fourteen of the
fifteen, all but the scattered word in the large tenant (16.9 ms against
21.3): 5.8 ms over the fifteen against 42.3, where siglake's cold and warm
over the same fifteen are 120.0 and 24.9.
OpenSearch was not asked the sixteenth, the newest 25 rows: its published
setup holds times to the millisecond, and the answer is times to the
microsecond. The other three were asked for those rows' times and span ids,
siglake for their times, services, severities and texts.

Until every row can be asked for, siglake's load is 6.6 times Quickwit's,
1.4 times ClickHouse's, 5.2 times DuckDB's and 32 times OpenSearch's.
ClickHouse's rate is to the end of its inserts; its merges ended 464 s
after. OpenSearch's rows were in after 4,382 s of its 10,448; the rest is
the merge to one segment a shard that its published setup asks for, and the
snapshot to S3.

**Forty-one further questions.** The sixteen operations are few, and none
of them is a phrase, words that begin or end alike, a count by a column or
a count by the minute. So the same table is asked 41 more, in the shapes of
Hippodrome's questions with words taken from this corpus by how many rows
hold them, from common to none (`bench/corpus-questions/hard1`, ids `G01`
to `G41`, with DuckDB's answers over the Parquet files of a siglake table
of the same rows as the truth): 23 counts, 8 counts by a column or by the
minute, and 10 that ask for the newest hundred rows or any hundred. They
are a group of their own and are in no figure above.

| | siglake | Quickwit | ClickHouse | OpenSearch | DuckDB over Parquet |
|---|---|---|---|---|---|
| questions with a figure | 41 | 41 | 41 | 34 | 39 |
| those, cold | 290.5 ms | 842.9 ms | 1,468.0 ms | 5,251.2 ms | 7,183.0 ms |
| those, warm | 131.9 ms | 453.9 ms | 966.0 ms | 152.6 ms | 5,803.7 ms |
| the 41, fully cached | 35.5 ms | | | | |
| siglake over the same questions, cold and warm | | 290.5 ms, 131.9 ms | 290.5 ms, 131.9 ms | 273.9 ms, 116.6 ms | 282.6 ms, 124.3 ms |
| the 23 counts, cold and warm | 234.2 ms, 77.8 ms | 578.7 ms, 232.0 ms | 1,249.0 ms, 783.3 ms | 3,850.1 ms, 113.9 ms | 10,471.7 ms, 9,644.7 ms |
| the 8 counts by a column or the minute, cold and warm | 555.9 ms, 425.5 ms | 1,113.9 ms, 892.1 ms | 1,846.6 ms, 1,317.3 ms | 11,048.3 ms, 365.4 ms | 6,796.7 ms, 5,437.9 ms (6 of the 8) |
| the 10 of a hundred rows, cold and warm | 283.5 ms, 173.8 ms | 1,601.7 ms, 1,237.8 ms | 1,771.7 ms, 1,220.7 ms | 7,801.3 ms, 139.9 ms (3 of the 10) | 3,120.1 ms, 1,876.4 ms |
| questions siglake is ahead on, cold and warm | | 41 of 41, 37 of 41 | 41 of 41, 41 of 41 | 34 of 34, 18 of 34 | 39 of 39, 37 of 39 |
| answers the same as the truth's (siglake's: the first of each turn) | 41 of 41 | 41 of 41 | 41 of 41 | 34 of 34 | 39 of 39 |

Quickwit, OpenSearch and DuckDB were asked them of the tables their
sixteen operations were asked of and ClickHouse of one loaded the same
way, by the same rule and the same clock
(`bench/hard-1b-shaped-engines.json`). Warm, Quickwit is ahead on four: a
rare word, 75.4 ms against 76.5; the word that is in no row, 28.5 against
34.0; two middling words together, 90.7 against 100.8; and a middling pair
of words as a phrase, 97.3 against 109.6.

DuckDB has a figure for 39. Two counts by a column, of a middling word by
service and of either of two common words by severity and service, took
longer than the rule's 60 s in each of its three rounds (90 to 100 s and
153 to 157 s); their answers, read to the end, were the truth's. Warm it
is ahead on two, the count by severity of a common word in one service
(166.9 ms against 188.4) and the newest rows of one service in the last
tenth of the time (169.2 against 187.5). Its adapter makes words of ASCII
letters and digits only, so it is held to the truth by that meaning, which
gives three of the 41 another count.

OpenSearch has a figure for 34: the seven that ask for the newest rows are
not asked of it, because its index holds times to the millisecond. It is
behind on all 34 cold. Warm, reading what its cold requests left on the
machine's disk, it is ahead on 16 of them. Set beside siglake fully
cached, as above, it is 152.6 ms over the 34 against 34.8, and ahead on 8.

The sixteen and the 41 together, siglake's own: 228.9 ms cold, 84.7 warm,
22.1 fully cached, the first answers of each turn all the same.

## The same release on x86

The release is built for x86-64 as for arm64, and the same script ran its
x86 programs, as the release's page holds them, the same hour on one
**m8id.4xlarge** in the same zone: 16 vCPU of an Intel Xeon 6975P-C, 64
GiB, local NVMe. The two machines are not alike in what a vCPU is: the
Graviton machine's sixteen are sixteen cores, this one's are eight cores of
two threads. Six turns. Both x86 tables were counted by DuckDB (a billion
rows each), and in every turn the first answers to Hippodrome's 57 were
DuckDB's and to the hard corpus's 57 the oracle's and the truth's, as
arm64's were.

| | Hippodrome, x86 | of arm64's | the hard corpus, x86 | of arm64's |
|---|---|---|---|---|
| load, acknowledged | 3,762,217 rows/s (1,542 MiB/s) | 65% | 2,186,657 rows/s (1,716 MiB/s) | 71% |
| load, until every row is in the table | 3,648,793 rows/s (1,495 MiB/s) | 66% | 2,141,796 rows/s (1,681 MiB/s) | 71% |
| stored | 29.6 bytes a row, 100 files | | 53.9 bytes a row, 30 files | |
| questions, cold | 153.8 ms | 110% | 125.9 ms | 101% |
| questions, warm | 76.8 ms | 113% | 40.9 ms | 150% |
| questions, fully cached | 26.6 ms | 129% | 7.6 ms | 115% |
| the hard table's 41, cold / warm / fully cached | | | 277.3 / 126.8 / 36.5 ms | 95% / 96% / 103% |

Every figure of another system above is of a Graviton machine, so nothing
of x86 is set beside one here.

The sixteen's warm figure on x86 is of its table more than of its
processor. Two operations make the difference, the counts of a scattered
word and of a word in bursts: on arm64's table what the reader keeps of
each index answers them with no request (1.3 ms), on x86's each ask made
one request of the store, of 799 bytes (27 ms). The other fourteen come
to 43.2 ms warm on x86 against 42.0 on arm64. The x86 table's smallest
file is of 438,703 late rows, where arm64's has none under 3.2 million,
and a file that small does not list words as rare as these two in what
the reader keeps of it; the end of this section tells why.

**A build for newer processors only.** Through the eleventh test release
the programs were built for the baseline every processor of the
architecture has: the first x86-64, the first ARMv8.
`scripts/cpu_variant.sh` sets a release's programs against the same source
built for a newer one, on tables it loads: two loads of the
hard corpus's billion rows each, turn about, then four turns of questions,
the two readers turn about, under the warm rule and with everything kept.
For arm64 the newer one is `neoverse-n1`, Graviton2's core, on an
m8gd.4xlarge; for x86-64 it is `x86-64-v3`, which is AVX2, BMI2 and FMA, on
the m8id.4xlarge. Each cell is the newer build, then the release's.

| 17 December | arm64, `neoverse-n1` | x86-64, `x86-64-v3` |
|---|---|---|
| loads, acknowledged rows/s | 2,879,778 and 2,896,984; 2,878,756 and 2,924,746 | 2,019,529 and 1,969,540; 2,038,567 and 1,954,553 |
| loads, processor seconds | 5,477 and 5,455; 5,502 and 5,411 | 7,860 and 8,049; 7,828 and 8,100 |
| the hard table's 16, cold / warm / fully cached | 122.0 / 25.6 / 6.2 ms; 130.3 / 25.9 / 6.5 | 133.7 / 39.4 / 6.8 ms; 135.1 / 40.1 / 7.6 |
| the hard table's 57 | 226.6 / 77.7 / 20.3 ms; 238.1 / 79.4 / 20.8 | 238.2 / 90.2 / 22.7 ms; 245.7 / 95.0 / 26.9 |
| Hippodrome's 57, the release's table | not asked | 152.1 / 75.3 / 26.9 ms; 165.3 / 87.5 / 33.6 |

Every first answer of both builds is the oracle's or DuckDB's. A load is no
quicker with either. On arm64 the newer build answers the hard table's 57
questions 5% sooner cold and 2% sooner warm and fully cached. On x86-64 it
answers Hippodrome's questions 8% sooner cold, 14% warm and 20% fully
cached, sooner on 54 of the 57 warm, and the hard table's 57 by 3%, 5% and
16%. The newer build was compiled on the test
machine and the release's in the image's build, by the same compiler of
Rust and not the same compiler of C, so a figure holds whatever those two
differ by as well: on arm64 all of it together is those few percent.

By this measure the x86-64 programs are built for `x86-64-v3` from 18
December on, and the arm64 programs stay at the baseline, where a newer one
gains a few percent at most. The level is Intel's Core and Xeon
processors since Haswell of 2013 and AMD's since Excavator of 2015. Only the
Rust is built for it:
the C in the programs, the allocator and zstd, is left at the baseline, so
that nothing a program does before its first line needs the level, and that
first line looks at the processor. On one without the level the program
says what it was built for and ends. That was tried on an Ivy Bridge Xeon
(E5-2670 v2, an m3.medium), which has AVX and neither AVX2, BMI2 nor FMA:
both programs said so and ended with status 1, and the eleventh release's
programs, built for the baseline, ran there. The table's x86 column is of a
build with the C for the level as well. The build as it is released, with
the C at the baseline, was set against the eleventh release's programs the
same way on 18 December (`xw`). Its two loads were 1,980,160 and 1,942,016
rows/s against 2,030,341 and 1,930,682, no quicker. The hard table's 57
questions took 228.4 / 78.2 / 24.5 ms cold, warm and fully cached against
236.6 / 84.0 / 28.6, which is 3%, 7% and 14% sooner; its sixteen operations
126.8 / 24.8 / 6.5 against 126.9 / 25.4 / 7.0; and Hippodrome's 57, of the
release's table, 149.1 / 74.9 / 26.6 against 162.0 / 84.0 / 33.6, which is
8%, 11% and 21% sooner. Every first answer of both was the truth's.

That comparison's table of the hard corpus is one it loaded itself, of
30 files where the eleventh release's had 27, and its sixteen came to 40.1
ms warm where that release's table gave 31.0 by the same reader: the two
operations named above, the counts of a scattered word and of a word in
bursts, each read one dictionary block of 4,220 bytes of its smallest
file, 369,147 late rows. A file's directory lists a term that one row in
16,384 holds, but none that fewer than 64 rows of a row group hold, so
that a small file does not list its whole dictionary
(`SEG3_LISTED_ROWS`); each of the two words is in one row of some 8,200,
which is about 45 rows of that file, and about 54 of the 438,703 of
1.0.0's x86 table. A table that is being written always has small files,
so of such a table a count of a word like these takes a request for each
small file under the warm rule; with the reader's caches as they are by
default the blocks are kept and it takes none.

## The hard corpus, ten billion rows

The same corpus at ten times the rows, on one machine. Loaded and asked on
18 December by release 1.0.0 (`scripts/ten_billion.sh`), three turns, the
table asked as the server left it.

| | siglake | Quickwit |
|---|---|---|
| load, acknowledged | 3,084,568 rows/s (2,420 MiB/s) | |
| load, until every row is in the table and can be asked for | 3,074,544 rows/s (2,412 MiB/s) | 469,455 rows/s |
| load, until nothing is left to merge | at least 2,416,326 rows/s | 467,844 rows/s |
| stored, bytes a row | 53.0 (41.7 data, 11.3 index), 357 files | 96.8 |
| operations with a figure | 16 | 15 |
| those, cold | 208.2 ms | 2,356.8 ms |
| those, warm | 94.3 ms | 1,237.2 ms |
| the 16, fully cached | 11.3 ms | |
| siglake over the same fifteen, cold and warm | | 202.6 ms, 89.4 ms |
| operations siglake is ahead on, cold and warm | | 15 of 15, 15 of 15 |
| answers the same as the oracle's (siglake's: the first of each turn) | 16 of 16 | 15 of 15 |

The server was then left for 886 s, 75 of them set waits, while it merged
old files and folded 348,642,881 late rows into their days in 29 folds. The
third rate counts all of that time, so it is the least the rate can have
been. The run of 17 December that this replaces, by 0.1.0-test.8, gave
235.5 ms cold, 95.1 warm and 11.5 fully cached in 347 files.

Quickwit 0.9.3 was loaded and asked on 18 December by the benchmark
repository's trials as at a billion rows: one m8gd.4xlarge, its index in
S3, every row searchable after 21,301 s. Until every row can be asked for,
siglake's load is 6.5 times Quickwit's. Quickwit's sixteen were asked three
times, three rounds each, and the figures are the second asking's, the
first by the one clock. The count of the tenants has no figure: its cold
request of the third round was refused by Quickwit after 30.8 s (the
searcher keeps Quickwit's own limit of 30 s for a part of a request, which
the benchmark's adapter does not set; the rule gives a request 60), and the
two rounds it completed took 8.8 and 8.9 s cold. Asked a third time after
the 41, another operation was refused once in every round and the
operations that read most took 1.4 to 1.9 times as long warm; the record
tells all three askings.

**The 41 further questions** were asked of the same tables, siglake's in
three turns of one cold ask and five more, each first answer held to the
truth at ten billion rows (`bench/corpus-questions/hard1/truth-10b.json`,
the benchmark repository's, by DuckDB over the corpus's files).

| | siglake | Quickwit |
|---|---|---|
| the 41, cold | 720.8 ms | 3,036.7 ms |
| the 41, warm | 458.2 ms | 2,322.5 ms |
| the 41, fully cached | 114.8 ms | |
| the 23 counts, cold and warm | 571.4 ms, 325.9 ms | 2,177.3 ms, 1,162.3 ms |
| the 8 counts by a column or the minute, cold and warm | 1,911.9 ms, 1,592.3 ms | 6,567.2 ms, 8,682.2 ms |
| the 10 of a hundred rows, cold and warm | 563.5 ms, 370.5 ms | 3,521.5 ms, 3,974.3 ms |
| questions siglake is ahead on, cold and warm | | 41 of 41, 41 of 41 |
| answers the same as the truth's (siglake's: the first of each turn) | 41 of 41 | 41 of 41 |

Quickwit's are in `bench/hard-10b-shaped-engines.json`. For 20 of its 41
the warm median is above the cold one, and its three rounds differ: of the
nine questions that read most, eight took about half as long in the first
as in the later two. Its record notes what the machine's network counters
said meanwhile, as observed and not as a cause: inbound traffic was over
the instance's allowance for much of its later askings (the counter of
packets held back rose by 1.95 billion in 106 minutes). siglake's machine,
of the same type, was looked at for the last three minutes of its 41 only,
where the same counter rose by 5.0 million.

**Late rows folded and not.** This corpus has 3.9 million late rows a day,
more than the 2.5 million from which a table folds them. The same load by
0.1.0-test.6's programs with late rows folded and with nothing folded
(`--merge-fold-late=false`), three turns each: folded, the table is left in
301 files against 225, and the sixteen take 95.0 ms warm against 100.0,
215.8 cold against 231.8 and 11.1 fully cached against 13.9. One tenant's
rows of an old day that arrived late take 163 ms warm where they took 641,
and 11 fully cached where they took 319; a tenant's day takes 243 against
285 and 155 against 186. Four operations that look in every file, two words
and two counts over every row, take 12 to 26% longer with a third more
files. The load's rate is the same; the server was then left 856 s, until
nothing waited, where it was left 355, set waits among both, for 4.5% more
processor time over the whole. In 1.0.2 and 1.0.3 the folds of this load are
made one at a time on the defaults: from its last commit, and with no set wait
counted, the table was at rest after 2,655 s (1.0.2), 2,666 and 2,670 (the
candidate of 1.0.3) and 2,741 (1.0.3), where 1.0.1 took 855 and 864, and
the candidate with `--merge-fold-room-mib 32768` 920 (one load): "What it
costs" under
"Rows that come late" in [running.md](running.md). Release 1.0.4 took 277
(one load). On its defaults the folds have more of the scratch disk, as that
page says, and once 500,000,000 rows wait for merges of old files and folds
the server catches up with those, and takes rows more slowly meanwhile ("Is
my server keeping up" there). In that load it was catching up for 1,305 of
the 3,704 s until every row was in the table, and 24 of the load's 31 folds
had ended by then, where none of the 31 of 1.0.3's load had; 1.0.3's rows
were all in the table sooner, after 3,556 s. How the gain, and the cost in
rows a second, divide between the two changes was not measured.

## From one day to the next

Each release's own set of six turns, up to 1.0.1's of 20 December, on
tables it loaded that day, in ms cold, warm and fully cached (the sets of
24, 27 and 30 December, on the default index, are under [The newest sets, on
the defaults](#the-newest-sets-on-the-defaults)):

| release | Hippodrome's 57 | the sixteen operations |
|---|---|---|
| 1.0.1, 20 December | 137.7, 67.5, 20.8 | 119.3, 38.7, 7.5 |
| 1.0.0, 18 December | 140.1, 67.7, 20.7 | 124.2, 27.2, 6.6 |
| 1.0.0-rc.1, 18 December | 138.4, 67.4, 20.4 | 118.8, 28.3, 7.0 |
| 0.1.0-test.11, 17 December | 169.0, 77.3, 20.0 | 132.3, 29.7, 6.7 |
| 0.1.0-test.10, 17 December | 152.3, 71.5, 20.3 | 137.7, 28.8, 6.8 |
| 0.1.0-test.9, 17 December | 154.3, 73.3, 20.0 | 128.6, 29.3, 6.5 |
| 0.1.0-test.8, 17 December | 140.0, 67.7, 20.3 | 112.6, 26.7, 6.1 |
| 0.1.0-test.7, 17 December | 148.2, 70.1, 20.3 | 133.1, 28.5, 6.3 |
| 0.1.0-test.6, 17 December | 145.8, 69.3, 20.6 | 123.6, 48.5, 6.3 |
| 0.1.0-test.5, 16 December | 145.9, 70.7, 19.8 | 125.5, 28.0, 6.7 |
| 0.1.0-test.2, 16 December | 139.3, 69.0, 19.9 | 116.2, 26.5, 5.7 |

The sixth's 48.5 ms is a defect of that release, which its run found and
the seventh mends: a day's late rows were kept apart in a table that does
not fold them, and three operations that ask for a planted word read a
block of a dictionary from the store in the two small files that left.
The sixteen fully cached have been 5.7 to 7.5 ms from set to set; whether
the millisecond between the second release's set and the fifth's was a
change between the two has not been looked into.

Sets differ by their hour. The ninth's is 8 to 14% slower cold and warm
than the eighth's of four hours before, so the two releases' readers were
asked turn about of the ninth's tables, four turns under the warm rule:
Hippodrome 151.2 ms cold and 72.0 warm with the ninth's reader against 150.1
and 71.7 with the eighth's; all 57 questions of the hard corpus 235.4 and
85.1 against 232.9 and 86.4; the sixteen operations 139.0 and 30.6 against
130.8 and 29.0. That last difference is one operation, the count of the
tenants, at 75 ms against 52, and asked again alone in three rounds with
each reader it went the other way: 50 ms against 65, and 46 to 47 at its
quickest with either. Over four sets of one day, 15 December, the sixteen
were 27.6 to 30.0 ms warm and 124.4 to 135.2 cold, and Hippodrome's
questions 76.4 to 83.1 warm and 152.3 to 171.9 cold.

The eleventh's set is 11% slower cold and 8% slower warm on Hippodrome than the
tenth's of two and a half hours before. Between the two releases nothing
of the reader changed but a test; the requests asked of the store are the
same (22,856 cold in a turn against 22,384) and so is the fully cached
figure. The eleventh's turns ran from 193.9 ms cold and 80.4 warm in the
first to 158.8 and 71.0 in the last, where the tenth's six were between
142.8 and 169.9 cold and between 66.5 and 77.7 warm. An hour after the
set the two releases' readers were asked turn about of the eleventh's
table, four turns under the warm rule: 143.8 ms cold and 69.9 warm with
the eleventh's reader, 149.0 and 71.0 with the tenth's.

Of the sixteen, the word that is in no row moves most from set to set:
41.9 ms warm in the seventh's, 34.2 in the tenth's, 53.4 in the
eleventh's, 35.4 in 1.0.0's. It is twelve to seventeen small requests of
the store
whichever release asks, and its asks again in the eleventh's set took from
32 ms to 92.

## The release's candidates

`1.0.0-rc.1` was measured on 18 December the same way, six turns each, a
few hours before the release: on arm64 by the programs the test machine
built of its commit (`rc1`), on x86 by the programs its release on GitHub
holds, which are built for `x86-64-v3` (`rcx1`). 1.0.0 differs from it in
how a decimal sent as JSON is read, and in nothing these benchmarks run.

| 1.0.0-rc.1 | Hippodrome, arm64 | Hippodrome, x86 | the hard corpus, arm64 | the hard corpus, x86 |
|---|---|---|---|---|
| load, acknowledged | 5,630,694 rows/s (2,307 MiB/s) | 3,781,633 rows/s (1,550 MiB/s) | 3,107,237 rows/s (2,438 MiB/s) | 2,187,447 rows/s (1,716 MiB/s) |
| load, until every row is in the table | 5,358,102 rows/s (2,196 MiB/s) | 3,665,743 rows/s (1,502 MiB/s) | 3,028,788 rows/s (2,377 MiB/s) | 2,152,862 rows/s (1,689 MiB/s) |
| stored | 29.8 bytes a row, 99 files | 29.6 bytes a row, 101 files | 54.1 bytes a row, 31 files | 53.9 bytes a row, 28 files |
| questions, cold | 138.4 ms | 152.2 ms | 118.8 ms | 123.7 ms |
| questions, warm | 67.4 ms | 76.9 ms | 28.3 ms | 34.1 ms |
| questions, fully cached | 20.4 ms | 26.6 ms | 7.0 ms | 7.4 ms |
| the hard table's 57, cold / warm | | | 219.2 / 80.8 ms | 226.8 / 89.8 ms |
| first answers the truth's | 57 of 57 | 57 of 57 | 57 of 57 | 57 of 57 |

Its image as the registry holds it was run end to end on a machine of each
architecture, and on a cluster of six arm64 machines with its senders,
askers and catalog outside: a billion rows of logs, twenty million spans
and fifty million data points through the load balancer at 4,496,993
rows/s of logs, every row counted by DuckDB and by the readers, and three
hundred million more while each ingest pod was replaced in turn, none lost
and none twice (`rc1k`).

`1.0.0-rc.2` is the candidate with the decimal mended, and 1.0.0 is its
source with the version changed. On a machine of each architecture its
image as the registry holds it was run end to end, and its programs as the
release on GitHub holds them were asked what the OTLP endpoints promise (62
of 62, the decimal among them, which the first candidate fails), what the
SQL endpoint promises (32 of 32) and the 49 steps of the first page (49 of
49).

## The most for what questions hold

A reader told nothing lets the questions under way hold half of its memory
together (`--questions-memory-mib`; since 0.1.0-test.8, half of what its
memory leaves beside what it keeps between questions), and every figure
above is with that default. Since 0.1.0-test.8 what an index holds for a
question is counted with it: the most any question held in 1.0.0's sets
was 503 MiB of Hippodrome's 57, 605 MiB of the sixteen operations and 1.9
GiB of the hard corpus's 57.

What the default costs was asked two ways, under the warm rule. In 1.0.0's
six turns, where the reader without a most was always asked last of three,
it gave Hippodrome's questions 67.5 ms warm against 67.7 and the sixteen
operations 27.6 against 27.2. In four turns of release 0.1.0-test.2 with the
order of the two changing each turn, Hippodrome's questions were 68.8 ms
warm with the most and 67.9 without, the sixteen 27.1 and 26.3 (116.6 and
110.9 cold), and all 57 questions asked of the hard corpus 80.4 with it and
82.8 without. So: a few per cent at the most, to either side, and not told
apart from the spread between turns.

## Beyond the benchmarks

Measured since, each with its result lines under `results/` and its script
under `scripts/`:

| what | figure | script |
|---|---|---|
| Logs, traces and metrics through one server at once | 10,000,000 log records, 20,000,029 spans and 50,000,004 data points, each table counted the same by DuckDB and by the reader | `kinds_check.sh` |
| Three hours of eight tables, two compactors and a reader asked throughout | 16.6 billion rows at a set 1.5 million rows/s (1,177 MiB/s), every one counted, nothing failed | `soak.sh` |
| A day of logs, traces and metrics through one server, two compactors and a reader asked throughout, with `0.1.0-test.7` | 108,000,101,116 rows at a set 1.25 million rows/s (614 MiB/s): 43,200,001,900 log records, 21,600,049,392 spans and 43,200,049,824 data points, each table counted by DuckDB and by the reader as what its sender was acknowledged; nothing sent again, no request refused, no merge failed, and every one of the reader's 42,828 questions answered, the newest row it was given 5 to 6 s old at the median and never more than 11.3 s; the most the server held was 10.0 GiB in its first half hour, 10.0 in its last and 10.7 in any. A day of the same before it, of the source as it stood before the first test release and with its log records' times spread over the day: 108,000,195,216 rows, every one counted, ten of 43,513 questions not answered for a read the store refused | `soak_kinds.sh` |
| Attribute values that keep their types, against `0.1.0-test.5`, which wrote them as text | what is sent as strings only: Hippodrome 5.40 million rows/s (2,215 MiB/s) against 5.37 million rows/s (2,202 MiB/s), the same within what the loads differ by; the hard corpus 2.81 million rows/s (2,208 MiB/s) against 2.86 million rows/s (2,247 MiB/s), 1.7% less, where the release's own two loads differ by 1.8%. 100,000,000 spans whose every resource carries two whole numbers, a decimal and a boolean: 6.14 million rows/s (1,868 MiB/s) against 6.57 million rows/s (1,999 MiB/s), 6.5% less, with 5.8% more processor seconds. 23 questions about numbers and booleans answered as DuckDB answers them, with the default index and with every attribute in it; 50,000,004 data points with typed attributes counted and their indexes checked | `typed_loads.sh`, `typed_check.sh`, `typed_metrics.sh` |
| Words of letters and digits of any script, against `0.1.0-test.6`, whose words were of ASCII letters and digits | Hippodrome 5.46 million rows/s (2,238 MiB/s) against 5.49 million rows/s (2,249 MiB/s), 0.5% less, all 57 answers the benchmark's; the hard corpus 2.92 million rows/s (2,295 MiB/s) either way; each has a character that is not ASCII in 3% of its rows. 200 million rows of thirteen languages, every row with text that is not ASCII: 10.85 million rows/s (987 MiB/s) against 13.14 million rows/s (1,196 MiB/s) by the release, which made words of none of those letters; and 10.99 million rows/s against 14.17 million rows/s for the same documents with their words in ASCII letters, with 25% more processor time. The indexes of four files checked against their rows by Unicode's own tables, and 39 questions answered as counted from the documents, where the release answers 8 | `typed_loads.sh`, `scripts_check.sh`, `scripts_twin.sh` |
| A reader held to 8 GiB as a container is, asked without pause of a table of 500 million rows by 48 and by 96 askers, with `0.1.0-test.9` | the hard corpus's 57 questions 4.6 to 6.2 GiB at the most, the 57 mixed with six scans of every row's text 6.1 to 7.0 GiB, the scans alone 1.0 to 2.8 GiB; never killed, no question given up. On a cluster, pods of 8 GiB just started under the same loads: none killed or started again, 4.6 GiB at the most, where the pods of `0.1.0-test.8` were killed after 4 and 10 s | `reader_bounded.py`; `results/reader-cluster.jsonl` |
| The readers' and the compactors' autoscalers going by the pods' own measures, on a cluster | readers from two pods to four in 84 s under 48 askers, by the questions under way; a second compactor ready and keeping 38 of 75 tables ten seconds after 117 million rows waited a pod, under four billion rows into eight workspaces at 4.43 million rows/s (3,473 MiB/s), every row counted | `eks_measures.sh` |
| Nine machines writing one table | each adds its whole rate | `cluster_writers.sh` |
| An EKS cluster of six machines | two ingest pods 4.6 million rows/s (3,630 MiB/s), four about 9.8 million (7,700 MiB/s); pods replaced, killed and scaled away under load with no row lost | `infra/eks-up.sh` and the overlay `deploy/k8s/overlays/eks-test` |
| The SQL endpoint's limits on a table of ten billion rows | 3.8 million rows (717 MB) a line at a time in 1.0 s with no growth of the reader; a question given up at its time or its memory, with what it held given back | `sql_contract_check.sh` |
| A reader under a question that has every processor, 16 of them, against `1.0.0` | `/readyz` and `/metrics` in 0.015 s at the slowest under a sum over a cross join and under a join by a pattern, where `/metrics` took 5 s under the one and `/readyz` was not answered under the other; a join by a pattern given 2 s told after 2.03 s where after 36 s, and its processors given back within 0.05 s of that and of its asker going, where it ran on | `reader_limits_check.sh` |
| A table's own retention | year-old rows gone from an hour's table by the end of its load, kept in a for-ever table beside it | `table_settings_check.sh` |
| The OTLP endpoints as written | 62 things over HTTP, as protobuf and as JSON, and over gRPC as the page says, among them a decimal of seventeen digits sent as JSON and read back to the last; a server killed the moment a request was acknowledged held exactly what was acknowledged 6.9 s later | `otlp_contract_check.sh` |
| Senders that are not ours: the OpenTelemetry Collector (contrib 0.167.0) and the OpenTelemetry project's telemetrygen, each from the project's own image, with `0.1.0-test.10` | the Collector's batches of 5,000 log records, 4,000 spans and 6,000 points (gauges, sums and histograms) by four exporters at once, OTLP/HTTP as protobuf with gzip, as JSON, as protobuf with zstd and OTLP/gRPC, each to a workspace of its own: every table held what the Collector says it sent, the four held the same rows in every column, and the Collector reported no failed export; telemetrygen by itself over gRPC and over HTTP the same counts; the Collector's host metrics as gauges and sums. 43 things of 43 | `senders_check.sh`, `senders_check.py` |
| What the first page shows, done as it says | 49 things: the two commands, a record sent as JSON and asked ten seconds later, each of the steps the page gives an agent, a workspace with its three tables, tokens | `readme_check.py` |
| A table's keeper gathering its settled commits under a load, and retention then taking files out of the gathered manifests | 1,200,000,000 rows kept by the server and 600,000,000 by a compactor: counted the same by siglake's list, DuckDB and pyiceberg before the retention and after, a reader's count never falling meanwhile, and the store left with the files the tables name and no other | `gather_check.sh` |
| Every file of a table under a name of its own | two bursts 45 s apart into a server that merges nothing, so that fifteen of its sixteen workers end and begin again: 221 files under 221 names, each with the rows the table says of it, and 59,215,664 rows counted the same by the table's list, the files' own ends, DuckDB and pyiceberg | `worker_names_check.sh`, `files_check.py` |
| The catalog's database away for 90 s under 1.5 million log records a second | every record taken meanwhile at the same latency, 152 million of them committed within 8 s of its return, none lost; the server held 12.4 GiB at the most against 7.6 before | `catalog_away_check.sh` |

## Running them again

The scripts run on a test machine as the project's rig makes them: an
m8gd.4xlarge with its local disk at `/data`, both programs built there, and
the test bucket named in `SIGLAKE_TEST_BUCKET`. With the rig, which is not
in this repository:

```bash
bash infra/up.sh <name>                 # an m8gd.4xlarge
bash infra/node.sh <name> setup         # the disk, the toolchain, a shutdown timer
bash infra/node.sh <name> sync          # this checkout
bash infra/node.sh <name> build         # both programs, the reader's beside /data/target/release/siglake
bash infra/node.sh <name> ssh           # then, on the machine, from ~/siglake:
```

**Preparing NDJSON logs.** `siglake prep-ndjson --input logs.ndjson.gz
--out logs.otlp --service-field app` makes a file of OTLP requests from
one JSON object per line. Input may be plain or gzip (`.gz`); every gzip
member is read, and a broken member fails the conversion. `timestamp` takes
seconds since the epoch or an RFC 3339 timestamp with `Z` or a numeric
offset such as `+05:30`. The converter checks the date and time and keeps
fractional seconds to nanoseconds. `--service-field app` takes `app` as the
`service.name` resource attribute once, whether or not `--resource-keys`
lists it. Without that option the resource key `service` supplies the name.

With `--body-template`, no field is taken for the body. For example,
`--body-template '{http.method} {http.path}'` builds the body from those
fields and leaves `message` as an attribute. `--body-field` has no effect
with a template. Without a template the converter takes that field (`message`
by default) for the body as before.

**The two benchmarks of a billion rows**, as the tables above were made:
one script fetches a release's two programs from the store, checks them,
loads each corpus with them, has DuckDB count the table, and asks the
questions in six turns, the tables turn about, a new reader for each
question: under the warm rule, on the reader's defaults, and under the warm
rule with no most for what questions hold.

```bash
scripts/release_bench.sh <release> <stem>   # both; add "hippo" or "hard" for one
```

The newest sets were loaded with no `--index` given; the script names the
index of release 1.0.0's tables.

The scripts of this checkout start a reader as `siglake query`, which a
release has since 1.0.1. Release 1.0.0, whose figures most of these are,
started it as `siglake-query serve`: its benchmark is run again with the
scripts of its own tag.

**The sender** is `siglake loadgen`, in the same program
(`siglake loadgen --help`). It sends a payload file's requests over as
many connections as it is told, one request at a time on each, and writes
one line of JSON for the load (`--out`). Two of its arguments say when it
returns:

- `--wait-committed`: when the server's `/stats` says every acknowledged
  row is committed (`committed_seconds`), waited for ten minutes at the
  most (`--wait-committed-secs`).
- `--wait-merged`: then, when the server's merges have left the table at
  rest (`settled_seconds`). A server begins the merges of a table gone
  quiet thirty seconds after its last commit (`--merge-quiet-secs`), so no
  merge under way at the commit says nothing yet. The sender returns once
  `/stats` has shown no merge under way and none waiting
  (`merges_in_flight`, `old_merges_in_flight`, `old_rows_waiting`,
  `merge_rows_under_way`), with no rows committed for longer than the
  server's quiet wait, which it says in `/stats` (`merge_quiet_ms`), and
  no merge ended for two commit intervals and five seconds. It waits an
  hour at the most (`--wait-merged-secs`). A server stopped when the
  sender returns leaves a merged table. `merged_seconds` in the record is
  the earlier moment at which the merges due while the load ran were
  done, which for a short load is the commit; `settle_wait_seconds` is how
  long the sender waited after the commit, and `merges_while_waiting` the
  merges that ended meanwhile. The merges of a compactor beside the
  server are not looked at. What `/stats` counts is the whole server, every
  table and every sender: while another sender's rows go on being
  committed, or merges of another table go on, there is no rest to see,
  the wait runs to its end (`--wait-merged-secs`), which is said, and the
  load ends as one that did not settle (`settled` is false and the command
  fails). A load that is waited for is the only one its server is sent.

A wait that runs out is said on standard error and in the record
(`committed` or `settled` is false), and the command fails. So does a load
in which the server refused a request, a request was never answered, or a
connection was lost: a refused request is counted (`errors`, and `refused`
with each status and the server's words in `refusals`), said once for each
kind of answer, and not sent again, over HTTP and over gRPC alike, and a
sender that has a whole round of its file refused with nothing taken
between stops there. The record is written in every case. `scripts/e2e.sh`
prints the sender's exit status and goes on to stop the server either way.

A request the server will not take for now is sent again: one answered
429 or 503, over gRPC `UNAVAILABLE`, or `RESOURCE_EXHAUSTED` with a
`RetryInfo`. The sender waits 20 ms before it sends the request again, a
little longer each time and a second at the most; the wait the server
asks for (`Retry-After`, the delay of a `RetryInfo`) is said and recorded,
and not kept to. Each kind of such answer is said once and counted:
`retries` counts the answers, and `send_again` holds each status and the
server's words with the answers that said so and the longest wait one of
them asked for. While a load's time runs (`--seconds`) no request is given
up. Once it is up, and throughout a load without one, a request that has
been sent again for two minutes (`--send-again-secs`; 0 is without end) is
given up: it is counted (`given_up`, and among `unanswered`), no other
request is started, and the command fails after its record is written. A
server that is away for a while, or a workspace held to what it may send,
that takes the request within that time loses nothing.

It expects the payload files under `/data/payloads`. Hippodrome's is the
public Hippodrome parquet turned into OTLP requests once (`siglake prep`).
The hard corpus is made by the siglake 0.5 benchmark's generator
(`bench/hippodrome_stress/scale_corpus.py` of that repository) and turned
into OTLP requests once (`siglake prep`, from its Parquet files). The load is what
`scripts/e2e.sh` does: the server's defaults but for the index named above,
sixteen connections, and the server left until it has merged what a table
at rest has waiting.

**The other engines' figures** on the hard corpus are gathered from the
records in the project's benchmark repository, which is not public at this
release, one file a size of the corpus. The files here are of 18 December;
the records have since gained Loki, and ClickHouse and DuckDB at ten
billion rows, which the same commands would gather too:

```bash
python3 scripts/engines_file.py <that repository>/trials/records 1b bench/hard-1b-engines.json
python3 scripts/engines_file.py <that repository>/trials/records 1b bench/hard-1b-shaped-engines.json shaped
python3 scripts/engines_file.py <that repository>/trials/records 10b bench/hard-10b-engines.json
python3 scripts/engines_file.py <that repository>/trials/records 10b bench/hard-10b-shaped-engines.json shaped
```

**Ten billion rows**, with a release's programs: loaded on the server's
defaults (`d`), which fold this corpus's late rows into their days, or with
nothing folded (`n`), the server left until nothing waits, and the sixteen
operations asked in three turns of the table as it is then.

```bash
scripts/ten_billion.sh <release> <stem> d    # "d n" for both loads
```

The 41 further questions of that table are asked by
`scripts/hippo_bench.py` with the hard corpus's question file, `--only`
naming `G01` to `G41`, `--truth bench/corpus-questions/hard1/truth-10b.json`
and `--tries 6`, once under the warm rule and once on the reader's
defaults in each turn.

Each load appends its line to `/data/results/e2e.jsonl` and each ask to
`/data/results/hippo-bench.jsonl`; `bash infra/node.sh <name> pull` brings
them into `results/`, and `python3 dashboard/build_data.py` builds the
figures above from them.

**A release.** `scripts/image_check.sh <image> <label>` runs every program
from an image with all three kinds of telemetry and counts each table; a
release is not pushed unless it holds.
