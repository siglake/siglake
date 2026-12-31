# The OTLP endpoints

What `siglake ingest` takes and what it answers. This is what the program
promises: it is checked as written against a running server by
`scripts/otlp_contract_check.sh`.

## Where

One port (`--listen`, 4318 by default) takes OTLP over HTTP and over gRPC,
HTTP/1.1 and HTTP/2 without TLS. TLS is left to what stands in front.

| kind | OTLP/HTTP | OTLP/gRPC |
|---|---|---|
| logs | `POST /v1/logs` | `/opentelemetry.proto.collector.logs.v1.LogsService/Export` |
| traces | `POST /v1/traces` | `/opentelemetry.proto.collector.trace.v1.TraceService/Export` |
| metrics | `POST /v1/metrics` | `/opentelemetry.proto.collector.metrics.v1.MetricsService/Export` |

The endpoint says which kind of telemetry a request is. A server started
with `--tables-root` takes all three; a server of one table (`--sink`) takes
its table's kind and answers the other two endpoints 404.

## Which table

Two request headers, the same over HTTP and gRPC:

| header | the rows go to |
|---|---|
| `siglake-workspace: acme` | the workspace's table of the endpoint's kind: `acme.logs`, `acme.traces` or `acme.metrics` |
| `siglake-table: acme.audit` | that table; `siglake-table: audit` is `default.audit`. It wins over a workspace named beside it |
| neither | the server's own table when it has one of the endpoint's kind, and otherwise the workspace `default` |

A name is of lower-case letters, digits and `_`, begins with a letter and is
at most 64 long. A table takes its own kind alone: log records sent to a
table of spans are refused. A table has to be there (`siglake create-table`,
`siglake create-workspace`) unless the server was started with `--new-tables`,
which has a request make the table it names.

## The body

Over HTTP: the export request of the endpoint's kind, as protobuf
(`content-type: application/x-protobuf`) or as JSON
(`content-type: application/json`), as it is or compressed, with
`content-encoding: gzip` or `zstd`. Over gRPC: one message, as it is or
compressed with `grpc-encoding: gzip` or `zstd`, in a request whose
content type begins `application/grpc`, as every gRPC client's does. A
request at a gRPC address that does not say so is refused before
anything else of it is looked at (415, as plain HTTP): the address
alone does not say that a sender speaks gRPC, and a web page can have a
browser post plain bytes to any address.

A compressed body may be several gzip members or zstd frames one after
another, as compressed files put end to end are: what it holds is what all
of them hold, one after another, which as protobuf is one request of all
their rows. (The log keeps such a body as one member, compressed by the
server.) A body with bytes after its last member that are no member, a new
line among them, is refused with 400, as is a body that is not compressed
as its encoding says or is cut short. A body is refused with 413 for its
length decompressed only where what decompresses of it comes to more than
may be taken.

A sender that can compress should. A request its sender compressed goes
into the write-ahead log as it arrived; one sent plain is compressed for
the log (zstd) by the thread that takes it, since plain protobuf is seven to
twelve times the bytes and a log written that way is held by its disk
before the server's processors are busy. That costs the server what the
sender saved itself. The same requests sent to one server of sixteen
processors over sixteen connections, plain and as their sender compressed
them (`loadgen --plain`, the sender on the server's machine, 18 December
2026; rows acknowledged a second, and what the log's disk was written):

| | plain | compressed by the sender (zstd) |
|---|---|---|
| 100 million spans | 5.2 to 5.4 million, 222 to 234 MB/s | 6.6 million, 269 MB/s |
| 200 million data points | 5.4 million, 148 MB/s | 6.3 million, 168 MB/s |
| 300 million of the hard corpus's log records | 2.5 to 2.6 million, 172 to 184 MB/s | 3.2 million, 218 MB/s |

**As JSON** a request is what the OTLP specification lays down for it:

```bash
curl -s host:4318/v1/logs -H 'content-type: application/json' -H 'siglake-workspace: acme' -d '{
  "resourceLogs": [{
    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "cart"}}]},
    "scopeLogs": [{"logRecords": [{
      "timeUnixNano": "1797524338159618965", "severityNumber": 17, "severityText": "ERROR",
      "body": {"stringValue": "charge failed: card declined"},
      "attributes": [{"key": "http.response.status_code", "value": {"intValue": "402"}}],
      "traceId": "4bf92f3577b34da6a3ce929d0e0e4736", "spanId": "00f067aa0ba902b7"}]}]}]}'
```

- A key is a field's name in lowerCamelCase (`timeUnixNano`). The name the
  .proto file has (`time_unix_nano`) is taken too, though the
  specification calls it not valid. A key that names no field is passed
  over.
- `traceId`, `spanId` and `parentSpanId` are hexadecimal; other bytes are
  base64.
- A 64-bit whole number is a string of digits or a number. An enum is its
  number; its name (`SPAN_KIND_SERVER`), which the specification does not
  allow, is taken too.
- A decimal is a number, or one of `"NaN"`, `"Infinity"` and `"-Infinity"`.
  A number is stored as the double nearest its digits, so that the digits
  an encoder writes for a double give that double again.

The server rewrites the JSON as the protobuf it says and takes that: the
rows are the rows a protobuf sender's would be, and the write-ahead log
holds the protobuf, compressed (zstd) by the thread that took the request.
The limits below are for the JSON, as it arrives and decompressed. Of a
request's bytes `/metrics` counts the protobuf as `siglake_bytes_in` and
the body as it arrived as `siglake_wire_bytes_in`.

JSON costs a server more to take than protobuf does, so a sender that can
send protobuf should: the rewriting, on the thread that reads the request,
takes one processor 339 MiB of JSON a second, which is 115 MiB of the
protobuf it becomes and 355,000 records of ten attributes each
(`rate_of_rewriting` in `src/otlp_json.rs`, on an m8gd.4xlarge), before
anything else is done with them. Whole loads sent both ways to one server
of sixteen processors over sixteen connections, the same requests, each
compressed with zstd by its sender (`scripts/json_bench.sh`, 18 December
2026, rows acknowledged a second):

| | as protobuf | as JSON |
|---|---|---|
| 100 million spans | 6.3 to 6.5 million | 3.5 million |
| 200 million data points | 6.1 million | 3.7 to 3.8 million |
| the hard corpus's billion log records | 2.9 million | 1.6 million |

The server spends 1.5 to 1.8 times the processor time on the JSON. Every
table loaded from JSON was counted, and the hard corpus's 57 questions
asked of one gave the truth's answers.

| | most | setting |
|---|---|---|
| an HTTP body as it arrives | 10 MiB | `--max-body-mb` |
| an HTTP body decompressed | 256 MiB | `--max-decompressed-mb` |
| a gRPC message, as it arrives and decompressed | 20 MiB | `--max-grpc-message-mb` |
| the rows of a request: log records, spans or data points | 1,048,576 | `--max-request-rows` |
| one row, as the table's columns hold it with what stands around it | 128 MiB | `--max-row-mb` |

A body said to be longer than it may be (`content-length`) is refused before
it is read.

Rows are held to a number because bytes do not bound what they cost. A row
takes a server memory whatever it says, where a record that says nothing is
two bytes of a request: 256 MiB of such records are a body of 25 kB under
zstd, and would be 134 million rows, 18 GiB of a server's memory as log
records and 34 as data points, asked of it after the request was
acknowledged and again each time it read its log back. With the limit a
million rows that say nothing take 144 MiB as log records, 192 as spans and
270 as data points. What a row holds is bounded by itself: 128 MiB of all its
columns together (`--max-row-mb`), where an empty link or exemplar, two bytes
sent, counts as 64. And what a request's rows come to beside the request is
written so much at a time: a worker holds no more of it than 256 MiB beside
what was sent. The request itself is held decompressed until it is in the log,
and that is bounded by its own limit only: a server whose senders are not all
trusted can be given a smaller `--max-decompressed-mb` than the default of
256.

Nor do bytes bound what a resource, a scope or a metric says: it is said
once, and is every row's under it. A metric's name of 4,096 bytes over a
million rows is two megabytes sent and four gigabytes of one column, which
no file's column holds. A request is taken all the same, and where its
rows fill what the columns of one batch may hold (1 GiB together, or 256 MiB
more than was sent where that is less) the rest goes on in further files of the
same commit ("A request that is more than one file" in
[running.md](running.md#a-request-that-is-more-than-one-file)).

Two are refused (413). One is a request whose rows repeat more than 128 GiB
of what is said once for them, which is 128 KiB in each of 1,048,576 rows.
The other is one that has a row of more than 128 MiB, all its columns
together with what its resource, its scope and its metric say
(`--max-row-mb`): rows are written so many at a time as a worker has memory
for, and one is not cut in two. More than 2,032 MiB no setting allows, since a
column holds no more than 2 GiB. The whole request is refused, its other rows
with it, and the answer says in one line which of the two it is and how much
is allowed, and of a row which one of the request it is and how many bytes it
was sent as. Both are counted as the table's columns would hold them, and not
as they were sent:

- in tables of logs, traces and metrics the attributes of a resource, those of
  a scope, and each of a service's name, a scope's name and version, the
  addresses of their schemas and a metric's description and unit are kept once
  in a batch. One of these that is no more than 16 KiB repeats next to nothing,
  whatever `--repeated-maps` says. One that is more is counted in every row, as
  whoever reads the file has it: one attribute of 50 MB over 20,000 rows is a
  terabyte, though it is sent as 49 KB. A metric's name is counted in every row
  however long it is;
- a row is mostly as large as it was sent. An attribute, an exemplar or a
  link that says nothing is two bytes sent and is counted as 64, which it
  takes while its file is written: so a row has some two million of them at
  the most (128 MiB of 64), its resource's among them.

Whether a request is one of these is known of nearly every request by its
count: where its longest row and what is said around one are under 1 MB
together, and what its rows repeat is under 4 GiB in all, it is taken as it
is, however long it is. Where it is not, its parts
are decoded once each to be measured before it is answered, on a thread that
takes no requests, two requests at a time, or one where it is over 16 MiB. What
was made to take long, 256 MB decompressed, was answered in 0.3 s with 0.3 GB
held (a million resources with a row each), and in 1.9 s with 0.8 GB (ten
million attributes, which is refused). A request that has waited for its turn
as long as one may wait for room (`--max-wait-secs`) is refused with 429, and
nothing of it has been taken.

## What is checked, and what is mended

Before a request is acknowledged, and all of it or none of it:

- its kind, by the path; its content type and its encoding (415); its length
  as it arrives and decompressed, the number of its rows, what they repeat
  of what is said once for them, and how large each row is (413); that it
  decompresses (400);
- the workspace or the table it names (400, 404), and its token (401, 403);
- as protobuf, its framing from the request down to each record, every tag
  and every length (400). The door reads no value of a record, which is
  part of how it takes what it does;
- as JSON, all of it, since it is read whole to be rewritten: a value of
  the wrong kind, an id that is not hexadecimal, a number that is not one
  are 400, with the line and the column.

What is inside a protobuf record is read after the acknowledgement, and a
record with something malformed inside it is a row all the same:

| what is wrong | what is kept | counted at `/metrics` as |
|---|---|---|
| text that is not UTF-8 | the text, its bad bytes replaced (U+FFFD) | `siglake_repaired_text` |
| a field cut short, or not protobuf | what was read before it of the message it is in | `siglake_repaired_cut` |
| a trace id that is there and is not 16 bytes, a span id that is not 8 | no value | `siglake_repaired_ids` |

The three count for the whole server, since it started; a server of
several tables counts them for each table too
(`siglake_table_repaired_text`, `siglake_table_repaired_cut` and
`siglake_table_repaired_ids`, labelled by workspace and table), which says
whose sender writes them. The server also
says so in its log, at most once a minute for each of its workers, and
tells the sender with the answer to its next request (under "The answer"):
the request itself was acknowledged before its records were read. An id of
zeros is no id, as OTLP has it, and is not counted. A record with no time takes the time it
says it was observed, or else the server's own. Whether a time is one a
clock could show is not checked.

Counting costs a load nothing that shows: a billion rows of the hard corpus,
loaded turn about by the release before the counters and by a build with
them, were acknowledged at 2.89 and 2.95 million rows a second (2,270 and
2,315 MiB/s) without, 2.90 and 2.93 million (2,275 and 2,297 MiB/s) with,
on the same processor time.

## What is kept of an attribute's value

Its type. An attribute of a record, a span or a data point, of its resource
or of its scope is kept in the map of the type it was sent as:

| sent as | kept in | as |
|---|---|---|
| `string_value` | `<set>` | text |
| `int_value` | `<set>_int` | a 64-bit whole number |
| `double_value` | `<set>_double` | a 64-bit decimal |
| `bool_value` | `<set>_bool` | a boolean |
| `array_value`, `kvlist_value` | `<set>` | text: the value as JSON |
| `bytes_value` | `<set>` | text: base64 |

`<set>` is `log_attributes`, `span_attributes` or `point_attributes` for
the record's own, `resource_attributes` and `scope_attributes`. The
attributes of a span's events and links and of a data point's exemplars
are kept with them as text. How they are asked for is in
[sql-endpoint.md](sql-endpoint.md).

A record sent no value of a type has no map of that type (null), and a
file none of whose records has one is written without the column: what is
sent strings only is stored as it was before values kept their types.

Every table a server makes is so. A table made by a release before this
one (`0.1.0-test.5` and earlier) has every value as text in the one map; a
reader reads it as it is, and a server or a compactor of this release
refuses to add to it and says why: make a new table for what is sent from
now on.

## The answer

A request is taken whole or not at all: no answer rejects some of a
request's rows. Its framing is checked down to each record, span or data
point before anything of it is kept.

**Taken** is 200 with an empty protobuf body (gRPC status `OK`; `{}` as
JSON for a request sent as JSON), sent once
the request is synced to the server's write-ahead log (`--wal-sync data`, the
default). From then on the server may be killed: it reads the request back
from the log when it starts again and writes its rows to the table. The rows
are in the table, and can be asked, within a commit or two (five seconds a
commit by default).

What is acknowledged is in the table, for as long as the catalog's database
keeps what it has answered: one that is put back to an earlier state takes rows
out again ([running.md](running.md#when-the-catalogs-database-is-put-back)).
What a sender sends again, having
had no answer, is in the table **once** where it is sent again to the
server that took it: "Sent again", below.

A request with no records in it is answered 200 and nothing is written.

**Taken, and told what was mended.** What is mended inside a request's
records (the table under "What is checked, and what is mended") is found
after the request is answered. Its sender is told with the answer to its
next request: the next on the same connection for the same table, as the
headers name it. That answer is 200 (`OK`) like any other, and its body is
the export response with OTLP's partial success, which rejects nothing
(`rejected_log_records`, `rejected_spans` or `rejected_data_points` is 0)
and whose message says what was mended:

```json
{"partialSuccess":{"errorMessage":"every row was taken; in 1 earlier request on this connection for this table something malformed inside records was mended: 3 texts that were not UTF-8 (their bad bytes replaced), 3 trace or span ids of the wrong length (kept as no value)"}}
```

So for a request sent as JSON; for one sent as protobuf the same as
protobuf, and over gRPC in the response message. It is told once. The
OpenTelemetry Collector writes it to its log as a warning, "Partial success
response" with the message and `dropped_log_records: 0`, and sends nothing
again, as the specification has it: so it did here, reading a file with a
line that was not UTF-8 (below). `siglake_partial_success` counts the
answers that told.

A sender that sends nothing more on the connection is not told, and behind
something that puts several senders' requests on one connection a sender
may be told of another's for the same table. The table's counters hold
what was mended either way. A request with nothing to be told costs a lock
that nothing else waits for and one look, and no record is read before its
request is acknowledged.

**Sent again.** *Exactly once is for one server: several servers do not
share what they remember, as the end of this part says. And it is of
requests: a commit that still waits in the catalog's database when its
server is killed can put its rows in the table twice whatever the server
remembers ([When the catalog is away](running.md#when-the-catalog-is-away)).*
A sender that has
no answer to a request sends it again,
and does not know whether the first was taken: the server may have been
killed with the request in its log and no answer given, or the answer lost
on its way. A server remembers the requests it takes, and one it took
before it does not take again. Its answer is 200 (`OK`) with OTLP's partial
success, which rejects nothing and says what became of the request:

```json
{"partialSuccess":{"errorMessage":"this request was taken before and is not taken again: its rows are in the table once"}}
```

So for a request sent as JSON; as protobuf for one sent as protobuf, and
over gRPC in the response message. If the sender is owed word of what was
mended too, the message has both. The answer is given once the first is
synced to the log, which is what any 200 says. A request that arrives
while the same request is still on its way into the log is answered 503
(`UNAVAILABLE`), "the same request is being taken: send again".

Two requests are the same when they are for the same table and their
bodies are the same bytes once decompressed. So one sent again compressed
another way, or over gRPC where the first went over HTTP, is known, and a
request sent as JSON is known by the protobuf it is rewritten as. The
OpenTelemetry Collector sends a request again as the bytes it sent before
([below](#senders-it-has-been-tried-with)).

Two requests that are meant to be two and are the same bytes, which takes
records with the same times or with none, are told apart by a header:
`Idempotency-Key`, over gRPC metadata of that name. Its value is part of
what a request is known by, so requests with different values are two and
one with the value it had before is the same. Without the header the
second of two such requests is not taken, as when one example is sent
twice with `curl`, and its answer says so. siglake's load generator, which
sends the requests of a file over and over, gives each request a value of
its own (`--unnamed-requests` sends none).

A request is remembered for ten minutes at the least and twenty at the
most (`--remember-requests`, in seconds, is the least; 0 remembers
nothing), and through a stop or a kill of the server: its log keeps what
each request is known by, and what it has committed is kept beside the log
([running.md](running.md#requests-sent-again) has what that costs). A
server killed six times under 64 connections that sent again whatever was
not answered, until it was, held the 480,831,264 rows its senders were
acknowledged and none more, having answered 57 requests as taken before.
Told to remember nothing, the same held 72,000 rows more than the
509,707,520 acknowledged (`scripts/once_check.sh`).

**Each server remembers what it took itself.** Of several servers, one that
is sent a request another took takes it. So this is delivery exactly once
for one server, and for a sender that comes back to the server it sent to.
Behind something that gives a sender another server when its own is gone,
a request the first server had in its log and had not answered is in the
table twice, as it was before: once from the log when that server starts
again, once from the server the sender was given.

**Not taken**, with a line of text that says why:

| HTTP | gRPC | when | send again? |
|---|---|---|---|
| 400 | `INVALID_ARGUMENT` | the body is not an export request, as protobuf or as JSON, or does not decompress; a header's name is not a name; the table named holds another kind | no |
| 401 | `UNAUTHENTICATED` | the server has tokens and the request bears none it knows (with `WWW-Authenticate: Bearer`) | no |
| 403 | `PERMISSION_DENIED` | its token may not send to the request's workspace | no |
| 404 | `NOT_FOUND` | no table of that name; a server of one table asked for a named one; any other path | no |
| 413 | `RESOURCE_EXHAUSTED` | longer than it may be, as it arrives or decompressed, or of more rows than a request may hold, or of rows that repeat more than 128 GiB of what is said once for them, or with one row of more than 128 MiB (`--max-row-mb`); the text says which, with the sizes | no |
| 415 | `UNIMPLEMENTED` | neither `application/x-protobuf` nor `application/json`, or an encoding that is not gzip or zstd; at a gRPC address, a content type that does not begin `application/grpc`, which is answered as plain HTTP with no gRPC status | no |
| 429 | `UNAVAILABLE` | the server is well and has had no room for the request, or has been measuring others, for as long as one may wait (`--max-wait-secs`), over HTTP with `Retry-After: 1`; or the store takes none of the files of the request's table, and as many MiB of files are on their way to it as may be then, those of every table together (`--refused-uploads-mb`), which is said at once, or too many rows of the table wait for the merges of its old files and do not come down (`--merge-old-refuse-rows`, off unless it is given), which is said once the request has waited as for room, both over HTTP with `Retry-After: 5`; or the request's workspace has sent what it may (`--limits`), over HTTP with `Retry-After` the seconds until it has something left | yes |
| 503 | `UNAVAILABLE` | the server has as many tables open as it may (`--max-tables`), cannot open the table now (the catalog is away), or is stopping; over HTTP with `Retry-After: 1`. Or the same request, sent before, is still on its way into the log | yes |

A token is checked before the body is read, for the workspace the headers
name. Whether that workspace has sent what it may
([What a workspace may send](running.md#what-a-workspace-may-send)) is asked
once the body is read and before it is decompressed.

A request sent as JSON is refused in JSON: the body is the `Status` message
the OTLP specification asks for, `{"code": 5, "message": "..."}`, with the
code its refusal has over gRPC (3 for `INVALID_ARGUMENT`, 5 for
`NOT_FOUND`, and so on down the table) and the line of text as its
message. JSON that is no export request is told what is wrong and where:

```json
{"code":3,"message":"the body is not an export request as JSON: time_unix_nano takes a whole number that is not negative, or one as a string at line 4 column 28"}
```

A server whose memory for requests is all taken lets a request wait for
room, which is how a sender is slowed to what the server can take: in a
billion rows sent without pause the longest such wait was 0.63 s. A request
that has waited four seconds (`--max-wait-secs`; 0 for however long it
takes, but for a table that is behind with its merges, below) is refused with
429, and nothing of it has been taken. That is a server that is full and not
one that is busy: its workers hold what they have, because the store or the
catalog does not answer and as much waits for a commit as may
(`--max-uncommitted-mb`). Four seconds is inside the five that the
OpenTelemetry Collector's exporters give one attempt unless told (`timeout`;
its OTLP/HTTP exporter gives thirty, and the SDKs' ten for a batch), so that a
sender is answered and does not give the request up without knowing what became
of it.

A request for a table whose files the store refuses, while as much of them
waits as may (`--refused-uploads-mb`), is refused with 429 as well, at once
and with `Retry-After: 5`: a server holds up no other table for one that
cannot be stored, and the others go on. Several refused at once take some of
their pace: with ten tables of twelve refused, two tables sent 40,000
records a second were answered 36,300 a second each, never more than 5 s
without new rows, and a larger `--max-uploads-mb` gives them all of it, for
memory ("When the store fails" in [running.md](running.md)).

A server that was told to (`--merge-old-refuse-rows`, off unless it is given)
has a request for a table in which so many rows wait for the merges of its old
files, and have not come down for ten minutes, wait as for room, or four
seconds where `--max-wait-secs` is 0, and then refuses it with 429 and
`Retry-After: 5`, until they do. That may take minutes or hours, and as long as
merges of the table fail it does not end; a sender is to keep what it has for
as long, or loses it: the OpenTelemetry Collector's exporters try for 300
seconds unless told otherwise (`max_elapsed_time` under `retry_on_failure`; "Is
my server keeping up" in [running.md](running.md#is-my-server-keeping-up)).

It is 429 and not 503 because the server is well and is asking its senders
to slow down, where the other refusals for now are of a server that cannot
take the request. A sender does the same with both: the OTLP specification
has it try again on either, and the OpenTelemetry Collector's OTLP/HTTP
exporter reads `Retry-After` from both. What watches the server can tell
them apart: a 5xx is a server that could not serve, and a 429 is one that
is slowing its senders as it is meant to. Over gRPC both are `UNAVAILABLE`,
the status OTLP has a server answer when its senders are to back off;
`RESOURCE_EXHAUSTED` is tried again only when the answer says it may be.

A request whose sender has gone before its answer is either taken whole or
not at all, and what other requests had sent is not touched by it.

## Connections

A server asks each sender to open another connection when one is five
minutes old (`--max-connection-age-secs`; a tenth either side, so that they
do not all end together): the request under way is answered, and HTTP/2 is
told GOAWAY and HTTP/1.1 `Connection: close`. Behind a Kubernetes Service,
which spreads connections and not requests, that is what gives a server just
added its share.

Told to stop (SIGTERM), a server takes no more connections, asks the same of
those it has, answers the requests under way on them, writes what its log
holds to the table and ends.

## The other paths

| | |
|---|---|
| `GET /healthz` | 200 while the process listens |
| `GET /readyz` | 200 once the server can open a table: at once without a catalog, and with one once it has answered and the tables an earlier run left rows of in the log are open; 503 until then. It stays 200 when the catalog goes away later |
| `GET /metrics` | for Prometheus, under `siglake_`; with `--tables-root` also `siglake_table_requests`, `siglake_table_records_in`, `siglake_table_bytes_in`, `siglake_table_wire_bytes_in` and the three `siglake_table_repaired_` counters for each table, labelled by workspace and table. With tokens, these and `siglake_workspace_refused_limit` are for a token that may ask of every workspace (`"ask": ["*"]`): a scrape without it is answered the server's own sums and a comment line that says what is left out ([Tokens](running.md#tokens)) |
| `GET /stats` | the same counters as JSON |

They are open with or without tokens.

## Senders it has been tried with

Beside siglake's own load generator: the OpenTelemetry Collector (the contrib
distribution, 0.167.0) and the OpenTelemetry project's `telemetrygen`, each
run from the project's own image against release `0.1.0-test.10`
(`scripts/senders_check.sh`). The Collector sent the same batches of logs,
spans and metric points by four exporters at once, each to a workspace of
its own:

```yaml
exporters:
  otlphttp/proto:                    # protobuf, gzip: the exporter's defaults
    endpoint: http://siglake:4318
    headers: {siglake-workspace: acme}
  otlphttp/json:
    endpoint: http://siglake:4318
    headers: {siglake-workspace: acme}
    encoding: json
  otlphttp/zstd:
    endpoint: http://siglake:4318
    headers: {siglake-workspace: acme}
    compression: zstd
  otlp/grpc:
    endpoint: siglake:4318
    headers: {siglake-workspace: acme}
    tls: {insecure: true}
```

From its version 0.144.0 the Collector calls these exporters `otlp_http`
and `otlp_grpc`, and takes the names used here as deprecated aliases; of
`otlphttp` it says that it will be removed.

Each workspace's tables held what the Collector says it sent that exporter
(5,000 log records, 4,000 spans, 6,000 points of gauges, sums and
histograms), the four held the same rows in every column, and the Collector
reported no export failed. Its `hostmetrics` receiver's points arrived as
the gauges and sums they are. `telemetrygen` by itself, over gRPC
(`--otlp-header 'siglake-workspace="acme"'`) and over HTTP (`--otlp-http`),
left the same counts.

The Collector's OTel-Arrow exporter was a fifth beside the four, against
the server of 1.0.1:

```yaml
  otelarrow/arrow:                   # there is no Arrow here: it goes on as OTLP/gRPC
    endpoint: siglake:4318
    headers: {siglake-workspace: acme}
    tls: {insecure: true}
```

It asks for an Arrow stream, is answered that there is none, says so in its
log ("arrow is not supported", as information, not as an error) and sends
OTLP over gRPC from then on by itself. Its workspace held the same rows in
every column as the other four.

The Collector's `filelog` receiver, reading a file as it is
(`encoding: utf8-raw`), sent a line that was not UTF-8 as a log record
whose body is not text, and a line added six seconds later, through an
exporter of its own, against the server of 1.0.1. The record was a row,
its two bad bytes replaced and the rest of the line kept, and the Collector
was told with its next export and wrote to its log, as a warning (the line
without its time and the Collector's own resource):

```
Partial success response  {"otelcol.component.id": "otlphttp/told", "otelcol.signal": "logs", "message": "every row was taken; in 1 earlier request on this connection for this table something malformed inside records was mended: 1 text that was not UTF-8 (its bad bytes replaced)", "dropped_log_records": 0}
```

The Collector's answers were taken away on their way, against the server
of 1.0.1. A sixth exporter beside the five, OTLP/HTTP with the exporter's
defaults, sent the same batches by a way that passed each request on to
the server and, for seven of them, closed the Collector's connection with
no answer on it (`scripts/answers_lost.py`): two requests of spans, two of
log records and three of metric points, each of which the server had
taken. The Collector sent each of the seven again, the same bytes as
before, as they arrived and decompressed. The server answered each as
taken before, and the Collector wrote to its log, as a warning (the line
without its time and the Collector's own resource):

```
Partial success response  {"otelcol.component.id": "otlphttp/lost", "otelcol.signal": "traces", "message": "this request was taken before and is not taken again: its rows are in the table once", "dropped_spans": 0}
```

Its workspace held the same rows in every column as the other five's:
5,000 log records, 4,000 spans and 6,000 points, none of them twice.

One thing of the sender's own to know when counting: `telemetrygen` sends
spans through the SDK's queue, and told not to pace itself (`--rate 0`) it
delivered 1,074 to 1,674 of 2,000 traces, to the Collector as to the
server. Paced at 400 traces a second it delivered every one.

## Not there yet

- OTLP's Arrow protocol (OTel-Arrow) as a way in: its exporter is told
  there is none and sends OTLP, as above.
- For a request sent as protobuf, the refusal's body as the protobuf
  `Status` message the OTLP specification asks for: it is a line of text,
  and the status says what a sender needs. A request sent as JSON has it.
- A partial success that rejects rows: a request is taken whole or not at
  all, and the partial success says only what was mended, afterwards.
- One limit for a workspace across several servers: each server holds a
  workspace to its limit by itself.
- One memory of the requests taken across several servers: each server
  remembers what it took itself, and a request sent again to another
  server is taken there.
