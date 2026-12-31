# Siglake

**OpenTelemetry logs, traces and metrics on your own object storage, with SQL.**

Siglake takes telemetry over OTLP, stores it as Apache Parquet in Apache
Iceberg tables in your bucket, and answers SQL over it. As it ingests, it
writes an index beside every data file: the words of each log line, the
values of the columns and attributes you filter by, the spans of each trace.
A search reads a few byte ranges from the store instead of scanning files.

It is one command, `siglake`, with three roles. Each runs as processes of
its own that share nothing but the bucket and a Postgres catalog, so
ingest, compaction and query run and scale apart:

| role | what it does | add more when |
|---|---|---|
| `siglake ingest` | Takes OTLP over HTTP and gRPC on one port. Acknowledges a request once it is synced to a local write-ahead log, then writes Parquet and index files and commits them to the table. | senders need more throughput: any server takes any request |
| `siglake compact` | Merges small files into large ones, expires old table versions, applies retention. | merges fall behind: compactors divide a workspace's tables among themselves |
| `siglake query` | Answers SQL over HTTP. Keeps nothing that is not in the store. | questions queue: readers are interchangeable |

The tables are plain Iceberg, with no Siglake process needed to read them:
pyiceberg opens one by its name through the same catalog, DuckDB by
`iceberg_scan` of its metadata file, and both are what the checks here count
rows with. Spark 3.5.6 with Iceberg's runtime 1.9.2 opened a table of spans
by its path and counted its rows and their attributes as DuckDB did.

## How fast

A release on its defaults, as its page on GitHub holds its programs, on
one machine of 16 arm64 vCPU writing to S3 in the same region. The logs are
release 1.0.4's, the traces and the metrics release 1.0.1's:

| | release, day | ingest, until every row is in the table | ingest, until nothing is left to merge | stored, data and index together | questions: cold / warm / fully cached |
|---|---|---|---|---|---|
| Hippodrome logs, 1 billion rows | 1.0.4, 30 December | 5.36M rows/s (2,198 MiB/s of OTLP) | 4.60M rows/s (1,884 MiB/s) | 33.7 bytes a row | 131.8 / 62.0 / 16.8 ms |
| hard 90-day log corpus, 1 billion rows | 1.0.4, 30 December | 2.81M rows/s (2,207 MiB/s) | 2.57M rows/s (2,020 MiB/s) | 61.5 bytes a row | 110.9 / 26.6 / 6.3 ms |
| the same corpus, 10 billion rows | 1.0.4, 30 December | 2.70M rows/s (2,118 MiB/s) | 2.51M rows/s (1,971 MiB/s) | 60.3 bytes a row | 218.1 / 90.6 / 12.4 ms |
| agent traces, 2.0 million spans | 1.0.1, 20 December | 73,611 spans/s (4,557 MiB/s) | 10,532 spans/s (652 MiB/s) | 7,291 bytes a span | 517.7 / none / 131.1 ms |
| agent traces, 16.2 million spans | 1.0.1, 20 December | 88,533 spans/s (5,453 MiB/s) | 8,087 spans/s (498 MiB/s) | 7,289 bytes a span | 899.1 / none / 226.4 ms, 17 of 20 questions |
| metrics, 1 billion points over 7 days | 1.0.1, 20 December | 6.74M points/s (2,062 MiB/s) | 5.59M points/s (1,709 MiB/s) | 22.6 bytes a point | 494.9 / none / 202.5 ms, 17 of 18 questions |
| metrics, 10 billion points over 14 days | 1.0.1, 20 December | 6.29M points/s (1,957 MiB/s) | 4.79M points/s (1,490 MiB/s) | 28.7 bytes a point | 1,282.8 / none / 559.0 ms, 17 of 18 questions |

The OTLP requests of every load had been made before it began, those of
the logs by `siglake prep` from the benchmark's Parquet files, and making
them is in none of the ingest rates. Of the 217.5 s until nothing was left
to merge of Hippodrome's logs, 30.0 are the wait of a server for a quiet
table before its last merge; every row was in the table after 186.5. Both
are later than release 1.0.3's, of 27 December: 215.0 and 184.0.

The ten billion rows were all in the table after 3,704 s, later than
release 1.0.3's 3,556, and nothing was left to merge after 3,981, where
that release took 6,297. Since 1.0.4 a server catches up with its merges of
old files and its folds of late rows into their days once 500,000,000 rows
wait for them, and takes rows more slowly while it does; and in a process
with more than 16 GiB of memory the folds have more of a large scratch disk
at one time, up to 32 GiB unless told, where they had 8. How the gain, and
the cost in rows a second, divide between the two was not measured.

Beside release 1.0.3's, the questions took longer cold on Hippodrome
(131.8 ms, where it was 126.4) and at ten billion rows (218.1, where it was
212.8), and less long on the hard corpus's billion (110.9, where it was
119.8). Warm they took longer on all three: 62.0, 26.6 and 90.6 ms, where it
was 61.0, 25.4 and 89.2. Fully cached they took 16.8, 6.3 and 12.4 ms, where
it was 16.0, 6.4 and 11.9. The 41 further questions of the hard corpus
([docs/benchmarks.md](docs/benchmarks.md#the-hard-corpus-a-billion-rows)),
which are in no figure of the table, took 681.5 ms cold at ten billion rows,
where they took 627.6. Why the questions' times moved, and why Hippodrome's
load took longer, was not measured.

Times are geometric means over a benchmark's questions: 57 for Hippodrome,
16 operations for the hard log corpus, 20 for the traces and 18 for the
metrics. Cold is the first ask of a reader that has just started; warm is
asked again with data caches off; fully cached is asked again of a reader on
its defaults. The traces and metrics were asked only of a reader on its
defaults, so there is no warm figure, and some of their questions read the
store again when asked again: three searches of the smaller set of traces
nearly the whole table each time. Three questions of the larger set of
traces had no answer within the 60 s a request is given, and one of the
metrics at either size was refused for memory; they are in no mean. The logs
were measured on an m8gd.4xlarge (16 Graviton4 vCPU), the traces and metrics
on an m9gd.4xlarge. [docs/benchmarks.md](docs/benchmarks.md) has the rule
behind each word, release 1.0.0's figures with the figures of other systems
they are set beside and who measured those, the same release on an x86
machine, and the commands to run each benchmark of logs again; their
questions are under `bench/`.

## Try it

It is in the image `ghcr.io/siglake/siglake:1.0.4`, and for
a machine without containers in a tarball on the
[release's page](https://github.com/siglake/siglake/releases/tag/v1.0.4),
one for arm64 and one for x86-64, each with its `.sha256`:

```bash
ARCH=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/')
curl -sSL https://github.com/siglake/siglake/releases/download/v1.0.4/siglake-1.0.4-linux-$ARCH.tar.gz | sudo tar xz --no-same-owner -C /usr/local/bin siglake siglake-query
```

One table of logs in a local directory. No bucket and no catalog:

```bash
siglake ingest --sink file:///var/lib/siglake/logs --wal-dir /var/lib/siglake/wal &
siglake query --table logs=file:///var/lib/siglake/logs --listen 127.0.0.1:7280 &
```

Send a record, as an OTLP exporter would or with `curl`:

```bash
curl -s localhost:4318/v1/logs -H 'content-type: application/json' -d '{
  "resourceLogs": [{
    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "cart"}}]},
    "scopeLogs": [{"logRecords": [{
      "timeUnixNano": "'"$(date +%s)"'000000000", "severityNumber": 17, "severityText": "ERROR",
      "body": {"stringValue": "charge failed: card declined"},
      "attributes": [{"key": "http.response.status_code", "value": {"intValue": "402"}}],
      "traceId": "4bf92f3577b34da6a3ce929d0e0e4736", "spanId": "00f067aa0ba902b7"}]}]}]}'
```

Ask for it. A record sent by itself can be asked ten seconds after it is
acknowledged: a server holds rows up to five seconds before it writes their
file, and commits every five (`--max-batch-age-secs`,
`--commit-interval-secs`).

```bash
curl -s localhost:7280/api/v1/sql -H 'content-type: application/json' -d '{
  "query": "select timestamp, service_name, body, log_attributes_int from logs where word_terms(body, '\''declined'\'')"}'
```

```json
{"columns": ["timestamp", "service_name", "body", "log_attributes_int"], "row_count": 1, "truncated": false,
 "rows": [{"timestamp": "2026-12-17T16:43:13Z", "service_name": "cart", "body": "charge failed: card declined",
           "log_attributes_int": {"http.response.status_code": 402}}]}
```

## Run it

Logs, traces and metrics together need a Postgres database for the catalog
and, for anything but a trial, a bucket:

```bash
export SIGLAKE_CATALOG=postgres://user:password@host/database
ROOT=s3://my-bucket/tables

# A workspace is three tables: acme.logs, acme.traces, acme.metrics.
siglake create-workspace acme --tables-root $ROOT

siglake ingest --sink null --tables-root $ROOT --compactor --wal-dir /var/lib/siglake/wal &
siglake compact --all-namespaces --listen 0.0.0.0:9090 &
siglake query --listen 0.0.0.0:7280 &
```

Point any OTLP exporter at port 4318, over HTTP (protobuf or JSON) or gRPC,
with one header that names the workspace. In an OpenTelemetry Collector:

```yaml
exporters:
  otlphttp:
    endpoint: http://siglake:4318
    headers:
      siglake-workspace: acme
```

With no header, rows go to the workspace `default`. The Collector's
OTLP/HTTP exporter as protobuf and as JSON, with gzip and with zstd, and
its OTLP/gRPC exporter have each been checked against the server
([docs/otlp-endpoint.md](docs/otlp-endpoint.md)). From its version 0.144.0
the Collector calls these exporters `otlp_http` and `otlp_grpc`, and takes
`otlphttp` and `otlp` as deprecated aliases; of `otlphttp` it says that it
will be removed.

On Kubernetes, `deploy/k8s` is a kustomize base with components for several
tables, tokens, autoscaling by each program's own measure and readers that
answer a question together, and an overlay for AWS. [docs/running.md](docs/running.md) covers it, along with what each
program needs, every setting that matters and what it costs, memory, tokens,
retention, and what happens when the catalog or the store is away.

## Asking questions

`POST /api/v1/sql` with `{"query": "..."}`. The SQL is DataFusion's, read
only.

```sql
-- Full-text search, answered from the index: words, any of, prefix, pattern, phrase.
select timestamp, service_name, body from acme.logs
where word_terms(body, 'connection refused') and timestamp > now() - interval '1 hour'
order by timestamp_ns desc limit 50;

-- Attributes are maps. A value keeps the type it was sent as.
select count(*) from acme.traces
where resource_attributes['service.name'] = 'checkout'
  and span_attributes_int['http.response.status_code'] >= 500;

-- A trace by its id.
select span_name, service_name, duration_ns from acme.traces
where trace_id = X'4bf92f3577b34da6a3ce929d0e0e4736' order by timestamp_ns;

-- Metrics are a row a data point.
select metric_name, avg(value_double) from acme.metrics
where metric_type = 'gauge' and timestamp > now() - interval '5 minutes' group by 1;
```

[docs/sql-endpoint.md](docs/sql-endpoint.md) is the endpoint's contract:
the answer whole, streamed a line at a time, or as an Arrow stream, CSV or
a Parquet file, limits on time, rows and
memory, and a machine-readable kind for every reply that is not an answer.

From a terminal or a script, `siglake sql "select ..."` asks the same
endpoint: a table on a terminal and CSV elsewhere, the reader's other forms
by `--format`, a notice when an answer was cut, and a kind and an exit code
of its own for each failure ([docs/cli.md](docs/cli.md)). It is a command
of the same `siglake` that runs the servers; a machine that only asks is
given the same commands as a small program of their own, for Linux and
macOS.

## For agents

Everything an agent needs is over HTTP on the reader, and nothing it can
send changes data. An agent whose host speaks the Model Context Protocol
is given the reader by `siglake mcp`, or by the reader's own address
(`POST /mcp`): five tools that only read, with limits on rows, bytes and
time ([docs/mcp.md](docs/mcp.md)).

1. **Find the tables.** `GET /api/v1/tables` lists what may be asked:
   `{"tables": [{"name": "acme.logs", "workspace": "acme", "table": "logs"}, ...]}`.
   `information_schema` and `SHOW` are off. `GET /api/v1/tables/acme.logs`
   says of one how long it keeps its rows (`retention_seconds`).
2. **Read a table's columns.** `{"query": "describe acme.logs"}` answers a
   row a column, with its type as SQL meets it (`Utf8`, `Int64`,
   `Map(Utf8, Int64)`). Every
   table has `timestamp`, `timestamp_ns`, `service_name`,
   `resource_attributes` and `scope_attributes`. Logs add `body`,
   `severity_text`, `severity_number`, `trace_id`, `span_id`,
   `log_attributes`. Traces add `trace_id`, `span_id`, `parent_span_id`,
   `span_name`, `span_kind`, `duration_ns`, `status_code`,
   `span_attributes`, `events`, `links`. Metrics add `metric_name`,
   `metric_type`, `value_int`, `value_double`, the histogram columns and
   `point_attributes`.
3. **Bound every question.** Give a time range
   (`timestamp > now() - interval '15 minutes'`), a `limit`, and in the
   request `"max_rows"` and `"timeout_ms"`. An answer cut short says
   `"truncated": true`. Send a value that somebody typed beside the SQL
   and not in it: `service_name = $1` and `"values": ["cart"]`.
4. **Search text with the word functions**, not `LIKE`:
   `word_terms(body, 'failed order')`, `word_any`, `word_prefix`,
   `word_pattern`, `word_phrase`. They are answered from the index; `LIKE`
   reads every row in range.
5. **Read attribute values by their type.** A number sent as a number is in
   `span_attributes_int['http.response.status_code']`, not in
   `span_attributes[...]`. `POST /api/v1/attributes` with
   `{"table": "acme.traces", "prefix": "http."}` lists the keys there are,
   each with its type and its column, for a small part of what finding them
   in the rows takes, and `/api/v1/attributes/values` with a `key` the
   values under it in the latest rows. When the type is unknown,
   `attribute(span_attributes, 'http.response.status_code')` reads the key
   from whichever map holds it, as text.
6. **Check cost before a large question.** `POST /api/v1/explain` takes the
   same body, returns the plan and reads no rows. Every answer's `stats`
   says how long it took and what was read from the store.
7. **Act on the `kind` of a refusal**, not its words:

   | status | `kind` | do |
   |---|---|---|
   | 400 | `question` | fix the SQL: the message names the column or the function |
   | 404 | `table` | no table of that name: the message names it, and step 1 lists those there |
   | 401, 403 | `token` | the token is missing or not for that workspace |
   | 503 | `busy`, `catalog`, `store` | ask again after `Retry-After` |
   | 504 | `time` | narrow the time range or the columns |
   | 507 | `memory` | narrow the question: fewer groups, fewer rows sorted |

Three things that surprise: `trace_id` and `span_id` come back as lowercase
hex and are compared as `X'...'`; a column a row has no value of is left out
of that row, not sent as `null`; and `timestamp_ns` is larger than a JSON
number holds exactly in some languages, so sort by it and read `timestamp`.

To send a test record, use the `curl` under [Try it](#try-it).

## What 1.0 is, and is not

1.0 is a new codebase. Nothing of Siglake 0.x is kept compatible: not its
tables, endpoints, settings or upgrade path. The 0.x source is at the tag
`v0.5.0`.

Measured and supported today:

- Linux on arm64 and on x86-64 (processors of the level `x86-64-v3`: Intel
  Core and Xeon since Haswell, AMD since Excavator), against Amazon S3; the
  figures above are of arm64. Google Cloud Storage (`gs://`) is taken
  wherever S3 is, and
  has been through the checks docs/running.md names, on one machine there.
  `file://` is there for a trial on one machine. Other stores have not
  been run.
- What is acknowledged is in the table, for as long as the catalog's
  database keeps what it has answered: one that is put back to an earlier
  state takes rows out again
  ([docs/running.md](docs/running.md#when-the-catalogs-database-is-put-back)).
  A request sent again to the server that took it is there once: a server
  remembers what it took for ten minutes at the least, through a restart. Of
  several servers each remembers its own, so a request sent again to another
  may be there twice. So may the rows of a commit that still waited in the
  catalog's database when its server was killed
  ([CHANGELOG.md](CHANGELOG.md), 1.0.4).
- Rows leave a table by retention only. There is no delete by query yet.

Not in 1.0, from 0.x: a live tail, which was planned for 1.0.2 and is
not in it, and further out the SigNoz integration,
reading the write-ahead log from outside, Elasticsearch bulk ingest, the
Jaeger API, managed indexes, SQL jobs and the audit table, OIDC, bulk
import of Parquet, the operator and the Helm chart. The MCP server and
the command-line client are back from 1.0.1. [CHANGELOG.md](CHANGELOG.md)
keeps the list of what is planned and for which release.

## Building

Two programs, each with its own lock file. `siglake` is ingest and
compaction; the reader is a program of its own, `siglake-query` in
`query/`, that `siglake query` becomes. It looks for it beside itself and
nowhere else, which is where the third line below puts it. The commands
that ask a reader (`siglake sql` and the others, and `siglake mcp`) are a
crate of their own, `client/`, which `siglake` has as a dependency; the
fourth line builds that crate alone, as the small program a machine that
only asks is given:

```bash
cargo build --release --locked && cargo test --release --locked
(cd query && cargo build --release --locked && cargo test --release --locked)
cp query/target/release/siglake-query target/release/
(cd client && cargo build --release --locked && cargo test --release --locked)
docker build -f deploy/Dockerfile -t siglake:dev .
```

Some tests want a Postgres to try the catalog against and are skipped
without one (`SIGLAKE_TEST_CATALOG`). `scripts/readme_check.py` tries what
this page shows against a build: the commands, the record, every question
and each step under [For agents](#for-agents).

| path | what |
|---|---|
| `src/` | `siglake`: ingest, the indexes, merges, compaction, the catalog, and the command line |
| `query/` | `siglake-query`: the reader, which `siglake query` starts |
| `client/` | the commands that ask a reader and the MCP server: a crate `siglake` has, and built alone the client for a person's own machine |
| `deploy/` | the image and the Kubernetes manifests |
| `docs/` | running it, the two endpoints' contracts, the client and the MCP server, the benchmarks |
| `bench/` | the benchmarks' questions and the published figures they are set beside |
| `scripts/` | the checks and measurements the docs name, as they were run |
| `fuzz/` | what looks for a request, a question or a stored file that breaks a server or a reader, and the cases it found |

## Releases

A release is a tag `v<version>` on a commit whose packages say that version
(`scripts/set_version.py`, which also writes a release's version into this
page and its day into the changelog) and whose changelog has its entry. The
tag starts
`.github/workflows/publish.yml`, which builds the image for arm64 and for
x86-64, each on a machine of its own kind, and pushes them to
`ghcr.io/siglake/siglake:<version>`: one name, and a machine pulls its own.
It then publishes the release on GitHub, with the changelog's entry as its
notes and the image's two programs as a tarball for each architecture, for
a machine without containers, and from 1.0.1 the client alone for Linux
and for macOS, on arm64 and x86-64 each
(`scripts/client_programs.sh`). A version with a suffix (`1.0.0-rc.1`) is a
pre-release and goes the same way.
Before a tag, the commit is built, tested, run end to end from its image
and measured on the project's test machines (`scripts/release_node.sh`,
`scripts/image_check.sh`, `scripts/release_bench.sh`).

The newest release is 1.0.4, of 30 December 2026. [CHANGELOG.md](CHANGELOG.md) says
what is in it and what is planned after it.

## License

Apache-2.0. See [LICENSE](LICENSE). From 1.0.4 the image holds it with
[NOTICE](NOTICE) and the notices of the crates built into the programs
(`THIRD-PARTY-NOTICES.txt`) in `/usr/share/doc/siglake/`, and every archive of
a release in `siglake-licenses/`.
