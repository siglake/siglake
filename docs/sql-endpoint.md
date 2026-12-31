# The SQL endpoint

What a reader (`siglake query`) promises to whoever asks it questions
over HTTP. Everything here is checked: by the tests of `query/src/server.rs`,
and against a real table through the program itself by
`scripts/sql_contract_check.sh`; what a reader does under a question that
has every processor, by `scripts/reader_limits_check.sh`.

## Asking

```
POST /api/v1/sql
Content-Type: application/json
Authorization: Bearer <token>        only where the reader has tokens

{"query": "select count(*) from acme.logs", "max_rows": 1000, "timeout_ms": 5000}
```

| key | | |
|---|---|---|
| `query` | text, required | one SQL statement |
| `values` | a list of texts, numbers, `true`, `false` and `null` | what the statement names as `$1`, `$2` and so on: [below](#values-beside-the-sql) |
| `max_rows` | whole number, 0 or more | the most rows of the answer; the rest are left out and the answer says so |
| `timeout_ms` | whole number above 0 | give the question up after this long |

`max_rows` and `timeout_ms` take less than the reader gives, never more: a
value above the reader's own is the reader's own. A key that is not one of
the four is refused, and not passed over: a limit misspelt would be no
limit.

### Values beside the SQL

A question that a program makes of what a person typed is best sent in two
parts, the SQL and the values, with each value named where it belongs:

```json
{"query": "select timestamp, body from acme.logs where service_name = $1 and word_terms(body, $2) and timestamp >= $3 order by timestamp desc limit $4",
 "values": ["cart", "o'neil", "2026-12-24T07:00:00Z", 100]}
```

`$1` is the first of the list. One may be named more than once, and in any
order. A value is never read as SQL: the statement is parsed with the
places empty, and the values are put into what was parsed. So a value may
hold a quote, a semicolon, a comment, `$1` or a zero byte, and is compared
and returned as it was sent, with nothing to escape.

To everything after that, the question is the one with its values written
out as literals. It is answered by the same indexes, a function that takes
a literal takes a value, the plan (`/api/v1/explain`) shows it in its
place, and the bounds on a question ([below](#what-a-question-may-take))
count what it holds. Its length counts too, each time it is named: a
question that would be longer written out than one may be
(`--max-question-bytes`) is refused (413).

| sent as | is in SQL |
|---|---|
| a text | a quoted text |
| a whole number | `BIGINT`, and above 9,223,372,036,854,775,807 an unsigned number of 64 bits |
| a number with a fraction or an exponent, and a whole one of more than 64 bits | `DOUBLE`, up to the largest there is (1.8e308) |
| `true`, `false`, `null` | the same |

**A time** has no kind of its own in JSON. Send it as text, as RFC 3339
has it (`2026-12-24T07:00:00Z`): compared with a column of times it is a
time, as a quoted text is. Where nothing says that it is one, say so:
`timestamp $1`, or `cast($1 as timestamp)`. So with an interval:
`interval $1` with `"5 minutes"`, and by itself where a window's reach is
said, `range between $1 preceding and current row`. Of a column that is a
whole number of nanoseconds (`timestamp_ns`) a whole number is sent, and a
program whose numbers are floats keeps 53 bits of it, which a time in
nanoseconds does not fit: send it as text there and write
`cast($1 as bigint)`.

**Name the columns of the answer** with `as` where a value is in what they
are made of. A column without a name has the expression's, and the value is
in it as a literal is: `select lower($1)` with `"cart"` is the column
`lower(Utf8("cart"))`, of another name for each value and as long as the
value is.

What is refused, each with 400 and words that say which value it is:

- **Too few and too many** (kind `question`). `$3` with two values sent,
  and a value that the question does not name. Within quotes `'$1'` is
  text and names nothing.
- **A list or an object** (kind `request`). Name each value by itself:
  `service_name in ($1, $2, $3)`.
- **What JSON has no value for** (kind `request`): a number larger than a
  double holds (`1e400`), `NaN`, half of a letter that is said in two
  (`"\ud800"`), a line's end within a text that is not written `\n`.
- **A value that cannot be what it is put for** (kind `question`): a text
  after `limit`, a word compared with a number. The words are the engine's,
  and after them what kind each value was. The engine's say the value back,
  whole and however long it is, as they do one written into the SQL: a
  program that keeps the refusals it is told keeps what a person typed.
- **A place where SQL takes no value** (kind `question`): the name of a
  table, of a column or of a type, an alias, and a value alone as what to
  `order by` or `group by`, in a window, a `rollup` or a list of several as
  well, where a number is the place of a column. An expression that has a
  value in it is taken there: `group by date_bin($1, timestamp)`.
- **Another way to name one** (kind `question`): `?`, `:1`, `$name`.

`siglake sql` and `siglake explain` send them with `--value` and `--values`
([cli.md](cli.md#asking)).

`POST /api/v1/explain` takes the same body and replies with the plan as
text. It reads no row, but for the one kind of question said below.
`EXPLAIN` is of a question that reads rows:
`EXPLAIN` of `SHOW`, of `DESCRIBE` or of another `EXPLAIN` is 400 with the
kind `question`, asked as a question or sent here. A request for a plan is
not counted among the questions answered at once (`--max-questions`), by
intent: it reads no row and holds none, and is not told to come back.

The reply's last line is what the plan's scans are planned to read, before
any row is. The statement `EXPLAIN` asked as a question (`/api/v1/sql`)
gives the plan in rows as DataFusion words it, without this line.

```
planned: 12 files, 48 row groups, 1200000 rows, 73400320 to 91226112 bytes
```

The line is of this plan and of no other. Each figure is counted to the
plan as its scans are made: nothing of a question planned at the same
moment is in it, whoever asked that one and of whatever workspace.

- **files**: the data files the tables' lists and indexes leave to read,
  a file once for each scan that reads of it.
- **row groups** and **rows**: the row groups of those files left to
  read, and the rows to read of them: the rows an index chose where one
  did, every row of a row group where a comparison is left to the scan,
  and the rows a `LIMIT` leaves where any rows will do.
- **bytes**: two numbers. The first is what the columns the question
  asks for take in those row groups, as the files' footers say it. Of a
  row group an index chose some rows of, it is as much of that as the
  chosen rows are of the row group's rows. That share is a reckoning and
  no bound. A row group is read by pages, each fetched whole: rows spread
  over a row group take more from the store than the first number, and
  rows that lie together in small pages can take less. The second is the
  most the scans may read: the same columns of the same row groups
  whole, whatever of their rows an index chose.

Where the line is more than will be read:

- A count of every row of a table with nothing asked of the rows is
  answered from the table's list of files, and its scan is never run. The
  line counts the whole table.
- Under a `LIMIT` the files are counted before the row groups are cut to
  the rows the limit leaves: the files can be more than the row groups
  are in. A scan that stops early for another reason, as one beneath a
  `LIMIT` with a filter between them does, reads less than its figures.
- The rows are those the scans are to read. The filters the scans and the
  plan above them apply come after, and the answer may have far fewer.

Where what the line counts has been read already:

- A count of rows by the values of one or two columns is put together
  while the plan is made. The files' indexes say the counts where they
  hold them, and the files whose indexes do not, with those a time range
  cuts through, are read then. Their files, row groups, rows and bytes are
  in the line, and they have been read by the time the plan is given: the
  plan of such a question is the one that is not made without reading
  rows. What is read for it waits for the scans' room and at its table's
  rate as a question's reads do, and is let go of with the request for
  the plan as a question's is
  ([running.md](running.md#a-question-that-is-gone)).

On a reader that holds its long questions apart
([running.md](running.md#holding-long-questions-apart)) one more line
says which kind of question this plan makes it: `kind: long, by its
bytes`, `kind: long, by its rows`, `kind: short`, or `kind: short: its
scans stop at the few rows kept`. A plan takes no place among the long
questions and is never one itself.

## The answer, whole

```json
{
  "columns": ["service_name", "n"],
  "row_count": 2,
  "truncated": false,
  "stats": {"elapsed_ms": 12.4, "gets": 3, "bytes": 51234},
  "rows": [{"service_name": "cart", "n": 41}, {"service_name": "pay", "n": 7}]
}
```

- `columns`: the answer's columns in their order. A row is an object, whose
  keys have no order.
- `row_count`: the rows in `rows`.
- `truncated`: true when the answer has more rows than it was allowed
  (`max_rows`, or the reader's `--max-rows`). The rows that are there are
  the first the question gave; without an `ORDER BY` that is any of them.
- `stats`: what answering took. `elapsed_ms` is always there; the other
  keys say what was read of the store and may change between versions.
  `elapsed_ms` is counted from the moment the reader takes the question
  up, before it reads or lets go of anything for it. What comes before
  that is not in it (the taking of the request, and the wait for a
  thread to answer it on), nor is the reckoning of these `stats` at the
  end, nor, of an answer sent whole, the making of the reply after that,
  which [what a question may take](#what-a-question-may-take) does
  hold. (Before 1.0.2 the writing of such an answer's rows was not in it
  either; they are written as they are read.) `begin_ms` is the part of it that
  passed before the question's own work began (what a reader told to
  keep nothing between questions lets go of there), `load_ms` the
  reading of the tables' versions after that, which the first question
  of a table does, and `plan_ms` the time from the beginning until the
  plan was made.
  What they say of tables is of the tables the question's plan read, and
  of no other. Of a table, `files_to_read`, `row_groups_to_read`,
  `rows_to_read`, `bytes_to_read` and `bytes_to_read_at_most` are what
  the question's own plan was planned to read of it before any row was,
  as the last line of its explained plan says them
  ([asking](#asking)). They are counted to the
  question: nothing of another question is in them, and a question begun
  again because its table had moved on (`answered_again`) says those of
  the plan it was answered by. A table's other figures are counted by
  the reader and not by the question, so a question that ran beside
  others has their reads of the same table in those. The reader's own sums (`gets`, `bytes`, the
  waits, the slowest lookups) count every asker's questions of every
  workspace: on a reader with tokens they are said to a token that may
  ask of every workspace (`"ask": ["*"]`), and anyone else has
  `left_out` in their place, which says so.
  Where the reader asked its peers for parts of the question
  ([running.md](running.md#a-question-answered-by-several-readers)),
  `parts` says of how many it was, where its plan was cut, how many of
  them the reader ran in a peer's place and how many of the peers' parts
  are in its sums (`{"of": 4, "cut": "states", "run_here": 0, "summed":
  3}`). What is counted to the question, `planned`, `read_bytes` and the
  five figures of its plan above, is then the sum of its parts: the
  reader's own and what each peer's part said it took (a file that
  several parts read stretches of is among the files of each; and each
  part plans for itself, so the sum may be more than the reader alone
  would plan, even where it would plan nothing). The table's other
  figures and the reader's own sums are of the reader that was asked.
  `"asked_again_alone": true` is a question answered by the reader alone
  after a part of it was lost, or when there was no room for its parts
  together. Of one that such a reader answered alone from the first,
  `one_reader` says why in a word, as `"one_reader": "few_indexes"`
  ([the words](running.md#which-questions)); and `indexes_to_ask` says of a
  count that the dictionaries of the files' indexes alone tell how many
  indexes it had to ask, in parts or not. A reader without peers says none
  of these.

The reader holds a whole answer in memory before it sends it, which is why
there is a most to its rows.

## The answer, a line at a time

Asked with `Accept: application/x-ndjson`, the answer comes as lines of
JSON, sent as the rows are read:

```
{"columns":["timestamp_ns","body"]}
{"rows":[{"timestamp_ns":1766286889111324000,"body":"..."},{"timestamp_ns":...}]}
{"rows":[...]}
{"row_count":3798537,"truncated":false,"stats":{"elapsed_ms":981.2}}
```

- The first line names the columns. Each line of `rows` holds as many rows
  as were read together, never none. The last line counts the rows.
- **An answer is whole only if its last line has `row_count`.** The status
  is sent before the rows, so what goes wrong after the first of them
  cannot change it: the last line is then `{"error": "...", "kind": "..."}`
  as below, and the rows before it are not the whole answer. A reply that
  ends with neither is one the reader did not finish. A reading that ends
  inside the reader without having said how (a fault of the reader's own)
  has `"kind": "failed"` as its last line too.
- What can be told before any row is sent is told with a status, as for an
  answer sent whole: the reply does not begin until the first rows are
  read.
- The reader holds a batch of the answer, not the whole, and waits for the
  asker to take what it has sent before it reads more. So the reader's
  `--max-rows` does not apply here; the question's own `max_rows` does.
- An asker who closes the connection ends the question, before its first
  row as after it.

## The answer, in other forms

An asker says the form it takes with `Accept`:

| `Accept` | the answer |
|---|---|
| `application/json`, or none of these | one JSON object, sent whole |
| `application/x-ndjson` | lines of JSON |
| `application/vnd.apache.arrow.stream` | an Arrow stream |
| `text/csv` | CSV |
| `application/vnd.apache.parquet` | a Parquet file |

The form is the first of these the header names, in the order it names
them. A type named with `q=0` is passed over; no other weight is read.

```bash
curl -s host:7280/api/v1/sql -H 'accept: text/csv' \
  -d '{"query": "select timestamp, service_name, body from acme.logs where severity_number >= 17"}' > errors.csv
curl -s host:7280/api/v1/sql -H 'accept: application/vnd.apache.parquet' \
  -d '{"query": "select * from acme.logs where timestamp > now() - interval '\''1 hour'\''"}' -o hour.parquet
```

```python
import json, urllib.request, pyarrow.ipc
ask = urllib.request.Request("http://host:7280/api/v1/sql",
                             json.dumps({"query": "select * from acme.logs limit 100000"}).encode(),
                             {"accept": "application/vnd.apache.arrow.stream"})
table = pyarrow.ipc.open_stream(urllib.request.urlopen(ask)).read_all()
```

The last three are sent as the rows are read, as lines of JSON are, and
what is said above of those holds for them. The reply does not begin until
the first rows are read, so what can be told before any row is told with a
status and in JSON, whatever was asked for. The reader holds a batch of the
answer and not the whole. `--max-rows` does not apply, and the question's
own `max_rows` does. An asker who closes the connection ends the question,
before its first row as after it.

- **An Arrow stream** is Arrow's IPC streaming format: the schema, a record
  batch for each batch of rows read, and the mark of the end. The columns
  have the types `describe` gives, but for two things. Text and bytes that
  DataFusion makes as views (`Utf8View` and `BinaryView`, which
  `cast(x as varchar)` gives) are sent as `Utf8` and `Binary`, which every
  Arrow library reads. And every column is sent as one that may have no
  value.
- **CSV** is as RFC 4180 has it but for the end of a line, which is a line
  feed alone. The first line is the columns' names. A number, a truth value
  or a time is
  the text `cast(x as varchar)` gives in a question
  (`2025-12-21T03:14:49.111324Z` for a `Timestamp`); bytes are lowercase
  hex; a map, a list or a struct is the JSON the JSON answers have for it.
  A cell with a comma, a quote or the end of a line in it is between
  quotes, and its own quotes are doubled. **A value that is not there is
  nothing at all, and text that is empty is `""`**, as PostgreSQL's `COPY`
  writes them, so a reader that looks can tell them apart; Python's `csv`
  reads both as empty text. A row of one column with no value is an empty
  line, which some readers pass over. A cell is the row's own text: a
  spreadsheet that takes a cell beginning with `=` for a formula will take
  a log line for one.
- **A Parquet file** is compressed with zstd and written a row group at a
  time: rows wait in the reader until the writer counts 16 MiB of them and
  are then sent as a row group, so a long answer is a file of many row
  groups. Its types are those of the Arrow stream.

```
timestamp,timestamp_ns,trace_id,severity_number,service_name,resource_attributes,log_attributes_int
2025-12-21T03:14:49.111324Z,1766286889111324000,bc1732ac41e9226db92b224b6b3c0fb2,0,svc-hot,"{""service.name"":""svc-hot"",""telemetry.sdk.language"":""nodejs""}",
```

**What these three cannot say in themselves.** Lines of JSON end with a
line that counts the rows, or says what went wrong. These have no such
line.

- *How many rows, and whether the answer was cut.* It is said after the
  reply, in HTTP trailers, to an asker that sends `TE: trailers`:
  `siglake-row-count`, `siglake-truncated` (`true` or `false`) and
  `siglake-stats` (the `stats` of the JSON answers). curl writes them with
  the headers (`-D`). A Parquet file says the last two in itself as well,
  as `siglake.truncated` and `siglake.stats` in its own metadata. An
  answer is cut only at the question's own `max_rows`: one that set none
  has every row.
- *What went wrong after the first rows were sent.* **The reply ends
  short.** The status went before the rows, and there is no place for an
  error in an Arrow stream, in CSV or in a Parquet file, so the reader
  ends the reply without the end HTTP gives a body: over HTTP/1.1 it
  closes the connection, and over HTTP/2 it resets the reply's stream
  and the connection stays for what else is asked on it. A client of
  HTTP/1.1 or later tells that from a reply that is whole: over
  HTTP/1.1 curl exits with 18, and Python's `http.client` raises
  `IncompleteRead`. Over
  HTTP/1.0 a reply sent in parts has no end but the connection's, and
  nothing could tell: a request of HTTP/1.0 for CSV or for an Arrow
  stream is refused (400, of the kind `request`), and is answered a line
  of JSON at a time, as a Parquet file or whole. A proxy that speaks
  HTTP/1.0 upstream is to be set to 1.1, or it is the one refused. **An
  answer in these
  forms is whole only if its reply ended as HTTP ends a body.** Go by the
  client and not by the bytes: a Parquet file that ended short has no
  footer and no reader takes it, but CSV that ended short is still CSV,
  and pyarrow reads an Arrow stream that ended between two batches as a
  shorter stream, without complaint. So is a reply ended whose reading
  ended inside the reader without having said how, a fault of the
  reader's own: in 1.0.0 such a reply ended as a whole one does. Why it
  ended is not said in these
  forms: the same question asked a line at a time says it in its last
  line, and the reader counts it (`siglake_query_questions_failed`,
  `siglake_query_questions_out_of_time`).

Measured on 18 December 2026 against a table of ten billion log records
(`scripts/sql_contract_check.sh`, 16 cores with 61 GiB, asker and reader
on the one machine): one answer of 3.8 million rows of four columns, taken
and thrown away three times in each form, turn about.

| form | size | seconds, the middle of three | the reader grew by |
|---|---|---|---|
| lines of JSON | 717 MB | 0.47 | under 0.1 GiB |
| an Arrow stream | 464 MB | 0.12 | 0.2 GiB at the most |
| CSV | 487 MB | 0.48 | under 0.1 GiB |
| a Parquet file | 56 MB | 0.73 | 0.3 GiB at the most |

The same answer sent whole as JSON took 1.2 s and the reader grew by 3.1
to 3.6 GiB. pyarrow 21.0.0 read the Arrow stream and the Parquet file, and
Python's `csv` the CSV, back to the rows the lines of JSON have: 57,137
rows of all 27 columns, compared row by row. A question given up at 1.5 s
had by then sent 3.2 GB as an Arrow stream, 1.4 GB as CSV or 123 MB of a
Parquet file, and curl and `http.client` both said the reply ended short.

## What a question may take

| | set with | default | past it |
|---|---|---|---|
| bytes of the body | `--max-question-bytes` | 1 MiB | 413, kind `size` |
| operators over one another in one expression, as it is written and with its columns written out | nothing | 2,000 | 400, kind `question` |
| `select`s, joins, listed tables, windows and set operations over one another | nothing | 500 | 400, kind `question` |
| parts of the question as it is planned, which is what planning it takes | `--max-planning-seconds` | 4,500,000, for 3 s | 400, kind `question` |
| joins it runs, each wherever the `with` it is in is named | `--max-planning-seconds` | 450 | 400, kind `question` |
| fields within the structs, lists and maps it makes | `--max-planning-seconds` | 900,000, and 90,000 in what it still asks for at its end | 400, kind `question` |
| times a text or a list holds what its column does (`a \|\| a` twice) | `--max-planning-seconds` | 1,200 | 400, kind `question` |
| sets of columns its rows are grouped by (a `cube` of n columns is 2 to the power of n) | `--max-planning-seconds` | 3,000 | 400, kind `question` |
| `with`s, and those that stand in one another | nothing | 5,000, and 16 | 400, kind `question` |
| aggregates with no `group by` and windows with no `partition by`, over one another | nothing | 120 | 400, kind `question` |
| levels of a type that is given as text (`arrow_cast`) | nothing | 1,000 | 400, kind `question` |
| time, to the last row | `--max-seconds`, `timeout_ms` | 300 s | 504, kind `time`; the reading for it ends, and the making of its plan between two of its steps |
| rows of an answer sent whole | `--max-rows`, `max_rows` | 100,000 | the answer is cut and says `truncated` |
| bytes of the rows of an answer sent whole | `--max-answer-bytes` | 512 MiB | 507, kind `memory` |
| questions answered at once | `--max-questions` | four for each thread the reader answers with | 503, kind `busy`, `Retry-After: 1` |
| questions of one workspace answered at once | `questions_at_once` in the file of limits (`--limits`) | no most | 429, kind `busy`, `Retry-After: 1` |
| long questions answered at once | `--long-questions`, where `--long-mib` or `--long-rows` says what a long question is | no most, and no question is long | 503, kind `long`, `Retry-After` of 3 to 8 seconds, after waiting `--long-wait-ms` for a place |
| bytes of one value that a function is asked to make (`repeat`, `range`) | `--longest-value-mib` | a fifth of the reader's memory | 400, kind `question` |
| memory a step is about to make, where it can tell | `--memory-full-mib` | what the reader holds less than that | 507, kind `memory`, before it is made |
| memory the questions under way hold together | `--questions-memory-mib` | half of the reader's memory beside what it keeps | 507, kind `memory` |
| memory the reader holds, whatever is counted | `--memory-full-mib` | fifteen sixteenths of the reader's memory | 507, kind `memory`, for a question that asks for more past it, and for the one that holds the most |
| questions that wait for memory that others hold | `--memory-waiting`, `--memory-wait-ms` | none, 10 seconds | 507, kind `memory`, as if it had not waited: with how long it had. To be tried, not recommended: one refused a second time waits until `--memory-wait-ms` is over, even when nothing else holds memory ([running](running.md#what-a-reader-holds)) |

0 for any of the reader's own means no most.

- **A long chain** (`a = 1 or a = 2 or ...`, `1 + 1 + ...`, one `union all`
  after another, a `with` that asks the one before it) is a plan as deep as the
  chain is long, and is refused where it is longer than the table says, before
  a plan is made of it or before that is optimized. Some 2,000 terms are the
  most of an `or` or an `and`, whatever they compare (`a`, `t.a`, `m['k']`),
  and of pairs of them (`(a = 1 and b = 2) or (a = 3 and b = 4) or ...`): they
  are planned in halves, in under a second. Of `+` or `||`, twice as many terms
  take four times as long, and beside another column that is selected or
  grouped by (`select a + b + ... as k, body`) six to eight times: some 1,700
  are the most of one by itself, 760 beside another, and 430 where the rows are
  also held to something being equal to a value (`where c = 'x'` of a column
  that a `with` makes, `log_attributes['k'] = 'x'`). Ask for one value of many
  with a list, `a in (1, 2, 3)`, which is flat, and for pairs of them with a
  list of pairs, `(a, b) in ((1, 2), (3, 4))`. A list that rows are filtered by
  may have some 19,300 values, or 13,600 where it is asked of an attribute
  (`log_attributes['k']`): each is looked for among those before it. `a in
  (select * from (values (1), (2), ...))` looks for none and has no such bound,
  nor has `not in`, or a list asked of what the word index answers by itself
  (`service_name in (...)`). The number of columns of a `select` has none
  either. The `when`s of a `case` are flat too, but for those that ask boolean
  columns and nothing else, with `not`, `and` or `or` among them or without, in
  a `case` that says `true` or `false` (`case when a then true when b then true
  end`): it may be planned as a chain of `and` and `or`, and 2,000 such `when`s
  are its most. Those that compare (`a = 1`, `a > b`, `a is null`) are not
  counted, but where they say only what the first `when` says too, or a column
  beside the `case`: what is said twice is made a column.
- **A large question** is one that is short as it is asked and long as it is
  planned. A `with` is planned where it is written, whether anything names it
  or not, and again wherever it is named. And a column that is filtered by is
  planned as what it stands for: of `with b as (select a + a as x from t), c as
  (select x + x as x from b)`, `where x = 8` is planned as `a + a + a + a = 8`,
  and each such `with` doubles it. So is what a join is made by, what an `order
  by` with a `limit` orders by, and a `min` or `max` of everything; what is
  only selected, summed, grouped or made distinct is not. `x between 1 and 2`,
  `x in (1, 2, 3)` of no more than three values, `coalesce(x, 0)`, `date_part`
  and `x > all([...])` say their first argument twice or more, and a `case`
  that tests a column and gives it says it twice. Such a filter is made anew,
  whole, for each file that is read, on every thread at once, and gone through
  for each group of its rows: ten `with`s that each clean the column of the one
  before, in 700 bytes, ended a reader of 8 GiB.

  **So a column that would make a filter long is made first.** Where what a
  question asks the files by would come to more than 1,000 parts when it is
  written out (`--max-filter-parts`), the longest of its columns are worked out
  for each row in the `with` that makes them, and asked then. That is how the
  question reads, and it is quicker: 59,000 parts take longer for a row than
  ten steps do. A column that is only selected is made first too where its type
  takes long to tell, as of `cast(cast(a as varchar) in ('1', '2') as int)`
  made of itself some eight times. Few questions meet it: of 4,500 made at
  random as people write them, 21 did, and none of those took a quarter longer
  for it. For those that do, three things are otherwise:
  - *Every row is read for what is asked of that column.* What the files know
    of their own values, and reading the other columns only where the first one
    holds, is of no use to it. It would seldom have been of any, and what is
    asked of other columns goes to the files as ever, from the same `where`.
    Over a table of 118 MiB a rare value looked for in such a column held 48
    MiB, and none before.
  - *A value that cannot be made fails the question* (400) in any row that the
    column is worked out for, and so in one that a `where` over it would have
    passed by: a `cast` of a text that is no number, or of a number too large
    for its type. `try_cast` makes a null of it. Of 307,430 questions made up
    as people and agents write them, of one to eight `with`s, four failed so
    that are answered otherwise, by a `cast` of 9.2e18 to `bigint` and by the
    `abs` of the least `bigint` there is; and of 120,139 with every column made
    first (`--max-filter-parts 1`) 235.
  - `explain` shows `made_first(...)` about it. It is no function that a
    question may call.

  How large a question comes to be is reckoned before a plan is made of it,
  and again before any of it is written out: each operator, column and value
  once for every level it stands under, what else planning goes over (columns
  through joins and unions, a filter in each branch of a `union`) at what it
  takes beside that, and what a column that is made first has under it. The
  words of a refusal say which was too much and what to ask instead. What
  passes of `with`s one upon another, unless the reader is told otherwise and
  at `--max-planning-seconds 10`, and what the most that passes took of one
  asker, on sixteen threads of an AWS m9gd over a table of 44 files:

  | each `with` | passes at 3 | at 10 | the most of 3 took |
  |---|---|---|---|
  | `a + a as a` | 498 | 498 | 0.2 s |
  | `case when a = '' then null else a end as a`, of a column or of an attribute (`log_attributes['k']`) | 498 | 498 | 0.3 s |
  | the same with `a` in two `when`s and in two branches | 468 | 498 | 0.4 s |
  | a `case` of twenty `when`s, `case when a = 'x' then 'y' when ... else a end` | 212 | 388 | 0.5 s |
  | `cast(a between a - 1 and a + 1 as int) as a` | 332 | 498 | 0.1 s |
  | `coalesce(nullif(a, 'x'), 'none') as a` | 223 | 412 | 0.1 s |
  | `coalesce(a, b) as a`, of two attributes | 342 | 498 | 0.1 s |
  | `coalesce(nullif(trim(a), ''), b) as a`, of two attributes | 201 | 369 | 0.1 s |
  | `cast(cast(a as varchar) in ('1', '2') as int) as a` | 147 | 308 | 0.1 s |
  | the one before united with itself | 13 | 15 | 0.7 s |
  | the one before joined with itself (255 joins, and 1,023) | 8 | 10 | 0.1 s |
  | a share of a total, `a / (select sum(a) from ...)` | 11 | 13 | 2.4 s |
  | a value of the one before, `(select a from ...)` | 20 | 22 | 2.6 s |
  | a `with` that stands in the one before | 16 | 16 | 0.1 s |

  500 steps over one another are the most of any question, so 498 is as many as
  there may be. It is the same whether the last is asked by a `where`, for a
  `max`, by a list, in an `order by` with a `limit` or joined with itself. At
  10 the 13 shares of a total took 11 s and 5 GiB.

  And in one expression, where no `with` stands between: of `coalesce(a,
  coalesce(b, ...))` and `case when ... else case when ... end end`, of
  different columns, 17 in one another pass; of `coalesce(coalesce(a, b), c)`,
  each the first argument of the next, 15 that are selected and 14 under a
  `where`; of `coalesce(nullif(..., ''), 'x')` 6; of `x = any (select ...)` and
  `x >= all (select ...)`, each of which is planned as two selects with all of
  `x` in both, 9; and of `map(['a'], [...])['a']` 18. At 10 it is one or two
  more of each.

  A chain of what to fall back on is best written as one, `coalesce(a, b, c)`
  or `case when ... when ... else ... end`, which may be as long as a question
  is.

  **A step that asks the one before it for a value**, `100.0 * count(*) /
  (select a from step1)`, is planned twice as often for each such step: a
  funnel of 20 takes 2.6 s and is the most. Join the step before instead
  (`cross join step1`), which takes 0.2 s for 50 steps, or put the steps under
  one another with `union all` and take the one before with `lag(a) over (order
  by step)`, which takes 0.03 s for 100.

  A funnel of 55 steps, each joined to the one before it and each counted, is
  answered, and a `cube` of 11 columns, or 13 at 10: its sets are each a group
  of their own for every row, in each of the reader's threads. One of 14 over
  200,000 rows held 4.5 GiB of a reader of 16 threads, and one of 16 all of 8
  GiB. Sets that are written out hold every column of all of them: 800 sets of
  one column each, all different, are the most. Filter and clean a column once,
  in the first `with` that reads the table, and none of these is met. Of some
  4,800 questions of this documentation, the tests and the benchmarks the
  largest comes to 3,029 parts.
- **A long expression that rows are sorted or grouped by** (`order by a + b +
  ...`, `partition by`, `group by`, `distinct on`, a join's `on`) is planned in
  no time where it is the first key and nothing is known of the columns beside
  it, as of a table's. It is gone through again and again, for each of its
  operators, where something is: where two columns are the same one or one is
  made of another (`select a, a + 1 as b`), where one it names has one value
  (`where a = 7`), and where two it names each lead an order, as the numbers a
  window gives the rows do. Then some 100 columns added up are the most there
  may be of an `order by` or a `partition by`, fewer where each is multiplied
  or cast, 118 of what a window orders by and 190 of a `group by`. After
  another key (`order by b, a + b + ...`) it is gone through so too, whatever
  is known: some 198 columns added up are the most of a sort there, 166 where a
  key comes after it, 238 of what a window orders by and 153 of a `partition
  by`; and fewer where each is cast. And it is gone through once more for each
  step that rows in that order are taken through: where a window numbers them
  by such a sum, `where n = 1` over it lets some 245 columns pass, a join 264,
  and 336 a `select` that makes a column of another. A row told from others by
  all its columns put into one text (`row_number() over (partition by
  service_name, coalesce(cast(a as varchar), '') || '-' || ... order by
  timestamp_ns desc)`) has some 67 of them. Make such an expression a column in
  a `select` of its own, with none of the columns it is made of beside it:
  `select x from (select a + b + ... as x from t) order by x`.
- **Many keys** are each looked for among all the others, so twice as many
  take four times as long. Rows may be put in the order of some 4,300
  attributes, or 2,400 of what else a function or an operator gives; a window
  may order them by some 2,000, and a join match them by 500 to 900. What a
  window parts them by costs most: some 350 keys are the most of a `partition
  by`, which take three seconds. A `group by` takes thousands. One `select` or
  `distinct` of 16,000 columns is let through and takes 4 to 6 s.
- **Planning** takes a processor, and memory that is not counted to the
  question (`--questions-memory-mib`). So a question is refused before it is
  planned where that would take long, by what the reader reckons of it: at
  `--max-planning-seconds 3`, which is what it does unless it is told, most of
  what comes near a bound takes up to three seconds on an m9gd.4xlarge and
  holds half a GiB or less, with the allocator's huge pages off as the
  Kubernetes manifest has them (`MIMALLOC_ALLOW_THP=0`), and at 10 two to nine
  seconds and a GiB. Looking at a question takes some 0.01 ms, and up to 0.05
  ms with what is done to plan it.

  **It is a reckoning by how a question is written, and no clock and no
  meter.** Some questions take twice what is reckoned: 16,000 columns made
  distinct took 6.3 s where 3 are allowed, 16,000 of which the first few rows
  are asked 3.7, 8,000 aggregates with a `filter` each 3.4, and a text put
  together of 992 attributes, with nothing beside it, 3.9. And of the files of
  a table nothing is reckoned, of which more take longer and hold more (below).

  **Leave it at 3 where you do not know all who ask.** It was 10 before 1.0.3,
  and then one question of a few hundred bytes could end a reader of 8 GiB: a
  `case`, a `coalesce` or a `nullif` that names its column several times in
  each of some ten `with`s, asked for the `max` of two columns or for the first
  few in order. Those columns are made first now. Of 29 such spellings, each in
  as many `with`s as pass and asked in four ways, none held more than 0.2 GiB
  at 3, nor four at once 0.25; and at 10 none of 179 held half a GiB, in 5,728
  questions of which the slowest took 6.5 s. These are the spellings that were
  run, and another may count for less. With `--max-filter-parts 0` no column is
  made first, and what was so at 10 is so again.

  Beside chains of `with`s, 3 refuses some long lists and sums that 10 answers
  in a few seconds. The most that pass of each:

  | | at 3 | at 10 |
  |---|---|---|
  | columns added up in one expression that is selected; beside another column; and with `where log_attributes['k'] = 'x'` | 1,729; 764; 432 | 1,998; 1,143; 647 |
  | `coalesce`s of an attribute put together in one text, beside another column; with the same `where`; and in the `partition by` of a window there | 340; 192; 45 | 510; 288; 62 |
  | values of a list that rows are filtered by; of an attribute | 19,364; 13,693 | 35,355; 24,999 |
  | joins, each wherever the `with` it is in is named | 450 | 498 one upon another, 1,500 in all |
  | sets of columns to group by | 3,000 | 10,000 |
  | keys of an `order by`: attributes; other functions | 4,304; 2,448 | 7,872; 4,512 |
  | keys of a `partition by` | 352 | 644 |
  | columns in one text that tells a row from others | 67 | 91 |

  What plans hold together is not counted either, so many askers of what comes
  near a bound may hold more than there is, by what they hold as they run too:
  of a table joined with itself eight times over in `with`s (255 joins), one is
  answered in half a second and holds 3.2 GiB, and four at once end a reader of
  8 GiB. Let fewer ask at once (`--max-questions`), and have a reader whose
  askers are not trusted answer nobody else.

  **A plan is given up when nobody waits for it**: when its question's time is
  over, its asker has gone, or it is the one that holds the most as the
  reader's memory runs full. That is between two of its steps, which is soon
  for most: of nine questions that would have planned for one second to hours,
  with every bound lifted and 0.6 s allowed, four gave their processor back
  within 0.3 s and two within 7 s. The other three were in one step that was
  still at work 40 s later, and one of those held 9.6 GiB. One step is not
  ended, whatever it takes, and has a processor and what it holds to its end
  ([questions left at work](running.md#questions-left-at-work)). Others are
  answered meanwhile.

  **A plan also holds some 1 kB for each row group of each scan in it**, which
  none of these bounds counts: a question that reads a table of 20,000 row
  groups in 100 places (a `union all` of 100 `select`s, or as many subqueries)
  holds 1.4 GiB before a row is read, and takes 2.5 s to plan. What refuses
  more of them is the mark of the reader's memory (507), at some 150 of a
  reader of 8 GiB. Before 1.0.3 it was 2 kB, and up to 7 more as the question
  ran, for figures of each row group that a scan now holds for 256 of them at a
  time. Rows are not in that either: a funnel of 40 steps over 200,000 rows
  held 3.2 GiB, as in 1.0.1.
- **An answer sent whole** is held whole, twice over while the reply is made
  of it, so it has a most in bytes as in rows. What is counted is the text of
  `rows` as it is sent, what lists, structs and maps hold among it. The text
  is written as the rows are read, and at the first piece past the most the
  reading ends, what was written is let go of and the asker is told (507, as
  of the reader's other limits on memory; 413 is said of a question that is
  too long). It is refused and not cut: an asker who keeps to the rows there
  may be does not look for a cut. The default is 5 KiB for each of 100,000
  rows, and is as long a text as JavaScript holds in Chrome or in Node. Three
  things it does not bound:
  - *The rows on their way.* They are made a batch at a time and counted
    after. A batch is of up to 8,192 rows, and of fewer where they are long
    or much is made of each (`--batch-text-mib`): of ten columns of
    `repeat('x', 200000)` some ten rows.
  - *An answer sent as its rows are read* (`application/x-ndjson`, an Arrow
    stream, CSV, a Parquet file). It may be of any length, and the reader
    holds about four batches of it for as long as its asker is slow to take
    them, up to the question's time. Of a table's rows that is some tens of
    megabytes; one column of `repeat('x', 200000)` was 8.7 GB.
  - *Many at once.* So many answers asked for whole are so many times that
    memory, and are not in what `--questions-memory-mib` counts.

  A reader with less to spare, or whose askers are not all trusted, is given
  a lower `--max-answer-bytes` and fewer questions at once
  (`--max-questions`).
- **Time** is counted from when the reader begins on the question to its
  last row. An answer sent whole is written out within it. An answer sent
  as its rows are read waits for its asker, two parts of it ahead and no
  more, so the time its asker takes to read counts; once the last row is
  read the question is ended and counted as answered, and what is left of
  the reply waits for its asker without it. The time is told when it is
  over and no later than a tenth of a second after: by the threads the
  question runs on, or failing them by the two that take requests, on
  which no question runs. It is told once, and counted as it was told. A
  question given up stops asking the store; what it had already asked for
  is taken and let go. One whose plan is still being made is told of as any
  is, and the making ends between two of its steps ("Planning", above).
- **An asker that reads nothing** of an answer sent as its rows are read
  does not keep its question. The question is ended when its time is over
  as any other is, by a watch of its own that does not wait for the
  connection to take anything. The reader lets go of it then: it is
  given no more memory, and its place among the questions answered at
  once, its memory and its reads are given back as its tasks end, each
  when it next comes to a thread: at once where a thread is free, and in
  the seconds after where tens of GiB are held. What was made waits
  for the asker 30 s longer, with `time` as its last line in lines of
  JSON. Then the reader lets go of what it holds of the reply, and
  closes the connection if it is one of HTTP/1. A connection of HTTP/2
  may carry other questions, another asker's among them where a proxy
  stands between, and HTTP/2 as the reader has it gives no way to end
  one stream whose asker gives it no room: the stream stays, with what
  had been sent for the asker's window, and a reply taken up after the
  30 s ends short. The connection is closed when every request under
  way on it is such a reply, and when more than 16 of them are,
  whatever else it carries. A question given no time
  (`--max-seconds 0`) has no such end: it waits for as long as its
  asker keeps the connection open.
- **A connection of HTTP/2** may have 100 requests under way, and is
  asked every 20 s whether its peer is there, also when nothing is asked
  on it: a peer that does not answer within 20 s more has its connection
  closed, with what was under way on it.
- **A part of a reply is sent when it is written.** The reader sets
  `TCP_NODELAY` on every connection it takes, so that the end of a reply
  sent in parts does not wait for the asker's kernel to acknowledge the
  part before it: before 1.0.2 a kept connection asked again at once,
  and the first reply on a connection of HTTP/2, waited for that, some
  50 ms on Linux, where it was measured. It costs segments where a reply
  is many small writes, which the kernel no longer puts together.
  Measured on Linux (a kernel of the 6.18 line) on one machine of
  sixteen Arm processors, the asker and the reader both on it over
  loopback and the asker's sockets held to the segment size of a network
  (1,448 bytes), against a reader without the option: a reply of 200
  parts of one row each goes in 82 to 201 segments where it went in 8 to
  86, and no later; 200 parts of 100 rows each in nothing to 10% more;
  20,000 rows found in a table, and answers of 100 to 150 MB, in as many
  over HTTP/1.1 and 2 to 5% more over HTTP/2, which sends a reply as
  frames of 16 KiB, each a write of its own, and as soon to within 3%,
  or sooner. At loopback's own segment size (65,483 bytes) a large reply
  over HTTP/2 shows three to four times the segments and the 200 parts
  of one row up to 33 times, and that is loopback's. Not measured: an
  asker on another machine, TLS, a reader with other questions at work.
- **A connection that cannot be taken** is not the reader's end. The
  usual cause is a process with no file descriptor left (`EMFILE`), and
  that want is the whole process's: an answer under way that needs no
  new descriptor goes on; a question that must open a file or a
  connection to the store fails for the same want; and new connections,
  a health check's and a scrape's among them, wait in the system's
  queue, neither refused nor answered, for as long as the connections
  that hold the descriptors stay open. A check of liveness made over a
  new connection sees it so, by its own time running out. The reader
  tells its log, once in ten seconds at the most, and tries again every
  100 ms; how many tries failed meanwhile is told with the next such
  line, however much later, and nothing is said when connections are
  taken again. Before 1.0.2 the program ended there, and one that was
  started again had its descriptors back, having cut the answers that
  were under way.
- **An asker who closes the connection** ends the question, in whichever
  form its answer is and whether or not a row of it has been sent.
- **A question that is ended**, by its time or by its asker, gives its
  processors back as each comes to the end of the turn it is in. Where
  rows pass from one step of a plan to the next a turn is a thousandth of
  a second or so, and so it is in a join that passes none on, on one
  condition: the least a join can be handed is one row of the side it
  probes with, to set against every row held of the other side, and a
  turn is never shorter than that takes. Against a held side of very many
  rows that all have the one row's key it is longer than a thousandth of
  a second, by as much as the pairs take. On 16
  processors a join of 200,000 rows with 2 million by a pattern that no
  pair meets gave them back within 0.05 s of either; 1.0.0 told it that
  its 2 s were over after 36 s, and ran it to its end without its asker.
  A join by a condition alone that hands no rows on pays for its turns:
  it is handed a row or a few at a time, and DataFusion sets few rows
  against the held ones at more work a pair than it does a batch of
  them. Measured on the 16 processors, 100,000 numbers against 100,000
  (`a join b on a.value + b.value < 0`, a count over 10 billion pairs of
  which none passes): 8.2 s, where 1.0.0 took 1.1 s with every processor
  until it was done, another asker's small question beside it waiting
  the 1.1 s that is now answered within 0.1 s. The same join with every
  pair passing (`> 1`, and a sum over them) hands rows on, is handed
  whole batches, and takes 4.5 s where it took 4.6 s, with the other
  asker answered within 0.06 s where it waited 4.4 s. A join by equal
  columns is as it was: 0.25 s for 50 million rows against 5 million.
  A step over rows the question holds in memory is no turn, and is
  finished first: the first rows of an order asked for with a large
  `LIMIT` or `OFFSET` (3.4 s for 10 million rows, on one processor),
  groups made into columns (3 s for 200 million groups, on four to eight
  of the processors), the table a join probes (0.25 s for 150 million
  rows). The time is told when it is over all the same, and other
  questions, `/readyz` and `/metrics` are answered meanwhile.
- **Memory** counts what questions hold to work with: the groups they
  count, the rows they sort or join, and what a file's index holds for
  them: a set of the file's rows, a bit a row, for each word, value or
  pattern asked for and each step of putting those together, two bytes a
  row where two columns are counted by, the places of a phrase's words,
  and the set of rows chosen for as long as the file is read by it. It
  does not count an answer being sent, and nothing is put on a disk to
  hold more: a question that needs more is given up, and the others go on.
  What scans read of the tables' files has a room of its own
  (`--scans-memory-mib`), in which a row group waits for room and no
  question is given up: a question that reads every row of a large table
  is slower beside others like it. The row groups that wait take turns by
  question, and so do the reads that wait for a table's rate at the
  store, so a question about a few row groups does not stand behind all
  that a long one has waiting
  ([long questions beside short ones](running.md#long-questions-beside-short-ones)).
  And since a reader holds more than it
  counts, a question that asks for more while the reader holds nearly all
  its memory (`--memory-full-mib`) is given up the same way, whatever the
  counts say, and so is the one that holds the most, whether it asks or not
  ([what a reader holds](running.md#what-a-reader-holds)). Not every step
  counts what it takes: "What can still end a reader", below.
  The most is for all of them together, so a question may be given up
  for what others hold. What a question held is given back as its tasks
  end, which is after the reader has let go of it and not at once: with
  tens of GiB held, seconds. The reply to a question given up for
  memory, or that failed for any reason but its time, waits for that
  where the question holds memory, or a step of its plan is there still
  that holds none: so that what is asked the moment the reply arrives is
  not given up for memory the question before it was still counted to
  hold. The wait is for as long as the question's tasks take to end, no
  later than the question's own time and 30 s at the most, counted from
  when the reply first waits. It holds for what a step was asking for at
  the moment the reader let go: that is counted to the question before
  it is given. And it holds for a step that holds nothing and is there
  still, since it may yet take: a step is known to the question's
  count from when it is registered there, which is when its task builds
  it, until it ends. What the wait does not hold for is a task of the
  plan of which no step is registered when the wait looks, every other
  having ended: one that came late to its thread and has built none yet,
  or one whose earlier steps have all ended. What the steps it builds
  then ask for is refused, and on a reader with a most
  (`--questions-memory-mib`, as it has unless told otherwise) nothing
  more can happen: every step that counts asks before it first takes. A sort asks
  for its first rows and ends at the refusal with nothing in hand (it
  takes without asking only for rows it was given room for before, as it
  writes them out). The nested loop join whose left side loads after
  the let-go ends at the refusal, since it turns to temporary files only
  where memory is exhausted, which a let-go is not. The join of two
  sorted sides takes without asking only after an asking was refused and
  only where temporary files may be written, which they may not on a
  reader with a most. On a reader with no most
  (`--questions-memory-mib 0`), which writes temporary files, that join,
  built so late, writes out the rows it was refused room for and takes
  without asking the room of their keys, and then the room of each batch
  it wrote out, the whole of it, as it reads the batch back to give its
  rows. And on such a reader a nested loop join may be reading its left
  side back from a temporary file when its question is let go of, having
  been refused by the mark of the reader's whole memory before
  (`--memory-full-mib`: that refusal is of memory exhausted): there it
  takes without asking for a batch it has read and found no room for,
  and for a bit to each row. Its step is registered since before the
  let-go, so the reply waits for it. What either join so takes is
  counted as on its way back until its task ends, which is when the task
  next gives up its thread, and nothing else bounds how long that is.
  The reader keeps count of a question it has let go of for 30 s, and
  past that for as long as the question holds something or a step of it
  is registered: so what a step takes after a reply has stopped waiting
  for it is on its way back all the same, however long after. (Past
  that count is only a step built later still: more than 30 s after its
  question was let go of, and after a look that found the question
  holding nothing and no step of it registered. What such a step takes
  is in what the questions hold and in no count of what is on its way
  back.
  And a lookup in a table's index that is under way when its question
  is let go of is not ended as the plan's tasks are: it runs to its own
  end, or to where it next asks for room and is refused. It takes
  nothing without asking.) Past either the reply
  is sent, the reader's log says which it waited for, memory or steps
  that hold none, and what the question holds still
  is on its way back. Why there is no answer is told as it was found,
  also where the wait ran to the end of the question's time: a question
  given up for memory is told so (507), not that its time is over. While
  its reply waits a question is under way still: it holds its place
  among the questions answered at once (`--max-questions`), and
  `siglake_query_questions_under_way` and
  `siglake_query_question_seconds` count it and the wait. That is meant:
  the place is the question's until what it held is back. In 1.0.1 and
  before, a failed question's place was free the moment it failed. So
  where many questions fail together while they hold much, each keeps
  its place for as long as its memory takes to come back, and one asked
  in that time may be told to come back (503) that would have been taken
  before. A question begun again because a table it reads had moved on
  waits the same way before it begins again, for what its reading before
  held: 30 s at the most, and within the question's own time, so that a
  question whose reading before has not given back what it held when
  that time is over is out of time (504). A question with no time may so
  wait 30 s before it begins again and 30 s more for its reply. Either
  wait is for what is counted, and what a question gives back is its
  allocator's before it is the system's again. So a reader that is past
  the mark of its whole memory (`--memory-full-mib`) when a question is
  to be told that it was given up or failed has its allocator hand back
  the room it holds that was freed whole first, and the reply waits for
  that too, no later
  than the question's own time: 0.2 to 0.5 s where 19.2 GiB were handed
  back and 0.4 to 0.7 s where 31.5 GiB were, on a machine of sixteen
  processors. It is asked one at a time, on a thread of its own, and
  not again until a second after the last asking ended: replies that
  fail while it is asked wait for that asking and make none of their own
  after it, and one whose question has no time of its own waits for it
  to its end, which nothing else bounds. An asking may hand back next
  to nothing, where another thread is going through the allocator's
  room at that moment. What an asking costs the questions at work at
  the time is not measured. An answer is not
  held for it, nor is a question begun again: after those a reader may
  be past the mark until its allocator next has the occasion to hand on
  what was freed, which is a second or two: the questions at work give
  it the occasion, and for three seconds after a question ends a thread
  of the reader's own does. It gives up what asks for memory
  then, and that reply has the allocator asked
  ([what a reader holds](running.md#what-a-reader-holds)).
  An answer sent as its rows are read that fails after rows of it were
  sent says so in its last line, which comes that much later. A question
  out of time is told so when its time is over, one whose asker has gone
  has no reply, and an answer cut at its most rows is not kept from its
  asker: what those hold is given back in the seconds after their end,
  and nothing waits for it. A question that arrives in those seconds may
  be given up for memory that is on its way back, as for what any other
  question holds, and so may one already under way:
  `siglake_query_questions_memory_returning_bytes` says how much that
  is. Measured on a machine of sixteen processors and 61 GiB of memory,
  with one asker: a question given up when the questions held their
  most, 30 GiB, and a question of two seconds asked the moment its reply
  arrived. On 1.0.1 the second was given up for memory in 16 of 40 such
  pairs; with the wait in none of 40, and the first's reply comes 0.9 s
  (0.4 to 1.8) later for it. After a question out of its time, or one
  whose asker went, while it held over 28 GiB, where no reply waits (the
  one is told at its time, the other has nobody to tell): the question
  asked then was given up in 17 of 80 on 1.0.1, and in none of 80 since
  a question let go of is given no more memory. What an ordinary
  question pays for this is a count of its own beside the reader's, an
  addition each time one of its steps asks for memory or gives it back,
  and a look, as it begins, at the questions let go of that hold
  something still. A question the reader has let go of, however it
  ended, is refused whatever memory it asks for from then on. On a
  reader with a most, which writes nothing to a disk, a step that is
  refused takes no more and gives up, though not every step where it
  next asks. The steps that group and count and the joins end there. A
  sort that has rows in hand sorts them first, and ends at the write
  that cannot be made or where its merge first asks: the processor time
  of sorting what it holds may be spent after the reader has let go. The
  step that hands rows from thread to thread hands the refusal on in the
  place of each batch it is refused room for, and reads on until the
  steps that take its rows are gone. A reader with no most
  (`--questions-memory-mib 0`) is the only one whose questions may write
  to a disk, and there three kinds of step answer any refusal by
  writing, this one too. So on such a reader a question let go of may
  write to the reader's temporary directory after the reader has let go
  of it, until its tasks have ended, which is when each next comes to a
  thread, as every step ended before. The step that hands rows from
  thread to thread writes each batch that comes to it in that time, and
  goes on, and a join of two sorted sides writes each batch of the side
  it holds that comes to it in that time, not what it held before. A
  sort writes the rows it has in hand and is then refused: with one
  batch in hand a test holds that, and run apart with 6 MiB and with 32
  MiB in hand, of rows sorted by one column, it wrote all of them, in
  one file. The rest is read from the engine's code and was not run step
  by step: a sort merges what it has in hand before it writes it, in 10
  MiB that it keeps for merging; where the merge needs more, it asks the
  question's count for the rest and is refused there, before a row is
  merged, and writes nothing; and a sort that had written before the
  reader let go, and is merging its files, may answer the refusal by
  merging fewer files at a time into new ones. The steps that group and
  count and the other joins write only when they are refused for want of
  memory, which this refusal is not: they end where they next ask, as on
  a reader with a most. What is written is the rows that come to those
  three in that time, and the files are the question's: they are deleted
  as its tasks end. Nothing bounds how much that is, or for how long,
  but the end of the question's tasks: what is written is whatever comes
  to such a step until then. Measured on the same machine, ten times
  each, on a reader with no most, with what the reader had written and
  what its temporary directory held looked at every tenth of a second: a
  question with a window over four days of a table, whose rows pass such
  a step and are sorted after it, let go of two seconds in while it held
  32 GiB, wrote after the let-go in four of the ten, 28 to 89 MiB, and
  nothing in the other six. In each of the four all of it had been
  written, its files were gone (14 were there at the most, in the look
  at the let-go) and the question was counted to hold nothing by the
  next look, a tenth of a second after the one at the let-go. A join, a
  question that groups and one out of its time, let go of with 13 to 28
  GiB held, wrote nothing, ten times each, nor did a sort by two columns
  let go of with 16 GiB in hand, thirty times; each of these was counted
  to hold nothing 0.1 to 1.5 s after the let-go. These are what was seen
  in five cases, not the most that a question may write or the longest
  that it may take. 1.0.1 wrote nothing in any of these.
  A reader has a most unless it is told to have none.
  Unless told, the most is half of the memory the reader may count on
  beside what it keeps between questions (`--storage-cache-mb`,
  `--dictionary-cache-mb` and `--metadata-cache-mb`: 2,256 MiB unless
  told; and `--tables-kept-mib` where it finds tables in a catalog), and never under a quarter of it. What it may count on is the
  machine's memory, or the limit of the container it runs in, which is
  what Kubernetes gives it: a reader given 8 GiB lets its questions hold
  2,968 MiB, or 2,840 with a catalog. The rest is for what is being read, for the answers being
  sent and for what the allocator holds beyond what is in use. With no most (0) a question that needs more than the
  machine has ends the reader. The reader says at `/metrics` the most its
  questions may hold and the most they have held since it started, which
  is what to set another figure from.
- **What can still end a reader.** Some steps take memory that nothing counts,
  and the giving up of the question that holds the most is the last line and
  no bound: the reader looks every few milliseconds, a step cannot be stopped
  in the middle, and what a question held takes a moment to come back. The
  steps that can tell what they are about to make ask for it first
  ([what a reader holds](running.md#what-a-reader-holds)): the functions that
  make as much as they are told or many times what they are given, a step that
  makes many columns or long ones, `string_agg` and `array_agg`, over a window
  as well, distinct counts, the table that a grouping finds its groups by, and
  the rows that a window keeps. In 1.0.2 each of these ended a reader of 8 GiB.
  A reader that is given a limit by its container can still be ended by these:
  - a grouping, a `union` or a distinct count by a long text that is made of
    each row, as `count(distinct repeat(body || 'x', 100000))`: asked alone it
    ended one of 8 GiB in 4 of 88 runs;
  - a step that makes gigabytes in one go and does not say so. A sort, a join,
    `unnest`, and `array_agg(distinct ...)` over a window do not. No question
    of that kind was found that ends a reader of 8 GiB when it is asked alone,
    but some came to within 0.3 GiB of what it has before they were given up;
  - what is made in one step while a question is planned: the making of a
    plan is given up between two of its steps, and a step goes on to its end;
  - many questions at once that take much as they begin: 24 askers of
    `count(distinct body)` over 37 GB of texts ended one of 8 GiB in 10 of 41
    runs of 45 s, 48 that each count the different ones of 600 values of 3 MB
    in 3 of 35, and four of a table of 128,000 rows joined with itself eight
    times in 3 of 3. One of 4 GiB on 8 threads was ended by the first in 2 of 3
    runs of a minute, and by 26 mixed heavy questions in 1 of 3;
  - several questions at once for whole rows of a table that an earlier
    release wrote, with rows of megabytes close together: four over 480 rows
    of 8 MB among 1.8 million end one of 8 GiB, two are mostly refused, and
    one at a time is answered;
  - a grouping by keys of kilobytes on a small reader: what it kept is
    written out and copied in one step at its end;
  - long answers sent as their rows are read, to many askers slow to take
    them, and many long ones sent whole.

  A reader whose askers are not all trusted is given a limit of its own, so
  that it ends alone and is started again, and fewer questions at once
  (`--max-questions`). One that serves many heavy ones is given a lower
  `--memory-full-mib`, which refuses more of them and sooner: sixteen askers
  at once of the first 10,000 of two million values of 3,900 bytes had a
  reader of 8 GiB hold 7.5 GiB at the most at 7,168, with 11 of 80 answered,
  and up to 7.9 GiB at its default, with 42 of 160. It comes to its limit in
  nearly every such run, and whether it lives is luck: about 3 of 100 runs
  ended it (6 of 191). One asker alone of the latest 10,000 keys of 4,200
  bytes was refused about once in 20 asks (20 of 380) by a reader of 8 GiB,
  and in none of 60 by one of 16 GiB. A reader of 4 GiB that serves groupings
  over long keys can set it to three quarters of its memory (3072): the first
  1,000 of two million keys, one in eleven of them of 39,000 bytes and those
  first in order, ended it in none of 92 runs then, against 11 of 268 at the
  default. With 16 heavy questions at once, one of them may be refused that
  would have been answered. No other size was measured.
- **Questions at once** is four for each thread the reader answers with
  unless told (64 on 16 processors; 0 is no most). Measured on 16
  processors with the 57 questions of a benchmark asked without pause of a
  table of a billion rows (`scripts/questions_at_once.py`). With no most,
  the answers a second rose to 39 with 16 askers and were 34 and 40 with 32
  and 64, where half the answers came within 0.65 s and all but one in a
  hundred within 12 s; with 128 askers they fell to 31 a second and that
  one in a hundred waited 25 s. Nothing failed, and the reader held 12.5 GiB
  at the most. With the default most, 128 and 256 askers got 35 and 39
  answers a second, all but one in a hundred within 14 s, and the
  questions past the most were told to come back.
  `siglake_query_questions_under_way` is what to scale readers on.

Measured on 16 December 2026 against a table of ten billion log records
(`scripts/sql_contract_check.sh`, on 16 cores with 61 GiB): an answer of 3.8
million rows (717 MB of JSON) took 1.0 s either way; the reader grew by 2.9
to 3.0 GiB to send it whole and by 0.3 GiB or less to send it a line at a
time. A question given up at 2 s had stopped asking the store 1.5 s later.
With 4 GiB for what questions hold, a count of distinct bodies over the
whole table was given up after 1.5 s and what it held was given back within
0.1 s; without a most, two of them running for 4 s took the reader to 26
GiB, which it gave back within five seconds of giving them up.

## When there is no answer

The reply is `{"error": "<what went wrong, in words>", "kind": "<kind>"}`.
The kind is what a program reads; the words are for a person and may
change.

| status | kind | |
|---|---|---|
| 400 | `request` | the body is not what is described above |
| 400 | `question` | the SQL: it does not parse, names a column or a function that is not there, would change something, or asks what cannot be worked out of the rows (a division by zero) |
| 401 | `token` | the reader has tokens and the question bears none it knows |
| 403 | `request` | the request shows a web page the reader was not told of. It bears an `Origin` that is not listed (`--allow`): so a reader without tokens at every path, and one with tokens at `/mcp` alone. Or it asks under a name that is neither the machine's own nor listed: so a reader without tokens that listens on loopback only, and any reader once a name is listed, with tokens as without. The words say which origin or name; nothing of the request is read ([asked from a web page](#asked-from-a-web-page)) |
| 403 | `token` | the token is not for every workspace the question names, or not for every workspace its plan reads a table of, or is for asking of none: a token that may only send is refused every question |
| 404 | `table` | a table the question names is not there, whether it is asked of, described or explained. With tokens, a table of a workspace the token may not ask of is 403 whether it is there or not |
| 404 | `request` | no such path |
| 413 | `size` | the body is longer than it may be |
| 429 | `busy` | as many questions that read a workspace's tables are under way as the file of limits gives that workspace at once (`questions_at_once`); ask again (`Retry-After: 1`) |
| 503 | `busy` | as many questions are under way as may be; ask again (`Retry-After: 1`) |
| 503 | `long` | the question is a long one by its plan, and the reader is answering as many of those as it does at once (`--long-questions`); ask again after the seconds `Retry-After` says, 3 to 8 |
| 503 | `catalog` | the catalog could not be reached to find or read a table the question names, or another session of the catalog's database has the catalog locked (the words then say `locked`, but not with `SIGLAKE_CATALOG_LOCK_SECS` at 0); ask again (`Retry-After: 1`). Tables the reader has read are answered for meanwhile, from the last version it saw |
| 503 | `store` | a read from the store failed, after as many tries as the store's client makes; nothing is wrong with the question: ask again (`Retry-After: 1`) |
| 503 | `peer` | a reader that answered a part of the question was lost when some of the part had been taken, and rows of the answer had been sent: said in the last line of an answer sent as lines of JSON, with the reader and the part. Ask again. An answer sent whole does not fail so: the reader answers it again by itself |
| 403, 409 | `part` | asked at `/peer`, where the readers of one deployment ask each other for parts of a question: no part of this API ([running.md](running.md#what-readers-say-to-each-other)) |
| 504 | `time` | the question ran as long as it may |
| 507 | `memory` | the question needs more than questions may hold; or its answer, asked for whole, is of more bytes than the reader holds of one (`--max-answer-bytes`): ask for fewer rows or columns. The words say which, but where a step that would have written rows to disk was refused more memory: they may be that step's own then (`Resources exhausted: Memory Exhausted while SpillPool (DiskManager is disabled)`), and mean that the questions together, or the reader, hold as much as they may. Go by the kind |
| 500 | `failed` | the question may be right and was not answered: a file of a table is damaged, so that every question which needs it is told this, with the file's name in the words ([running.md](running.md#what-to-watch)); or the reader itself failed |

A body that says it is too long (`Content-Length`) is refused before it is
read, and before it is sent by a sender that waits to be told to
(`Expect: 100-continue`, as curl does above 1 MiB).

## What a question may say

The SQL is DataFusion's (version 56), and a question only reads: `SELECT`,
`WITH`, `EXPLAIN` and `DESCRIBE`. Anything that would make, change or set
something is refused: `CREATE`, `DROP`, `INSERT`, `COPY`, `SET`.

**Tables.** A table kept in the catalog is named `workspace.table`, as
`acme.logs`. A table the reader was started with (`--table name=location`)
is named by that name alone. `DESCRIBE acme.logs` gives a table's columns
and their types, a row a column, and `GET /api/v1/tables` the tables there
are (below):

```json
{"column_name": "timestamp", "data_type": "Timestamp(µs, \"UTC\")", "is_nullable": "NO"}
{"column_name": "trace_id", "data_type": "FixedSizeBinary(16)", "is_nullable": "YES"}
{"column_name": "resource_attributes", "data_type": "Map(Utf8, Utf8)", "is_nullable": "NO"}
{"column_name": "log_attributes_int", "data_type": "Map(Utf8, Int64)", "is_nullable": "YES"}
```

**Text.** A row's words are its runs of letters and digits, of any script,
compared without regard to case: `Ошибка` and `ОШИБКА` are one word, as are
`Zürich` and `zürich`. A letter or digit is what Unicode has as alphabetic
or as a number, and a word is lowercased a character at a time (Unicode
18.0.0, as Rust's `char::is_alphanumeric` and `char::to_lowercase` have
it). Everything else stands between words, so `194.44µs` is the words `194`
and `44µs`. Text written without spaces between its words, as Chinese and
Japanese are, is one word from one mark of punctuation to the next:
`word_pattern(body, '*失败*')` finds a part of it, and
`word_terms(body, '失败')` finds it only where it stands alone. A word is
kept whole however long it is.

| | true when |
|---|---|
| `word_terms(body, 'failed order')` | every word is a word of the row |
| `word_any(body, 'error failed')` | at least one is |
| `word_prefix(body, 'charg')` | some word of the row starts with it |
| `word_pattern(body, '*tion')` | some word of the row matches: `?` is one letter or digit of any script, `*` any number |
| `word_phrase(body, 'place order')` | the words follow one another in the row |

They are answered from the table's index where it can decide, and from the
rows where it cannot. The second argument is a literal.

A table made by `0.1.0-test.6` or an earlier release has indexes built of
ASCII letters and digits alone, every other character standing between
words. It is read as it is, and what its index decides it decides by those
words: a word with any other letter may not be found there, and `44` finds
the row that says `44µs`. Make the table again for words of any script.

**Attributes** are maps from a key to a value:
`resource_attributes['service.name'] = 'cart'`. A row has three sets of
them: its own (`log_attributes` in a table of logs, `span_attributes` of
spans, `point_attributes` of data points), its resource's
(`resource_attributes`) and its scope's (`scope_attributes`).

A value keeps the type it was sent as. Each set is four maps, the one of the
set's name and three beside it:

| map | holds what was sent as | its values are |
|---|---|---|
| `span_attributes` | a string; and an array, a list of keys and values or bytes, written as text | text |
| `span_attributes_int` | a whole number | `BIGINT` |
| `span_attributes_double` | a decimal | `DOUBLE` |
| `span_attributes_bool` | a boolean | `BOOLEAN` |

and so for every set: `resource_attributes_int`, `log_attributes_bool`,
`point_attributes_double`. A number is compared and added up as a number,
with nothing cast:

```sql
select count(*) from acme.traces where span_attributes_int['http.response.status_code'] >= 500
select sum(span_attributes_int['db.response.returned_rows']) from acme.traces
select count(*) from acme.traces where resource_attributes_bool['k8s.node.spot'] = true
```

A zero of a `_double` map is found whichever sign it is asked for with:
`= 0.0` gives the rows that hold `0.0` and those that hold `-0.0`, which
are equal in SQL, where the index answers the condition as where the rows
are read for it. In 1.0.1 and 1.0.2 the index gave only the rows whose
zero had the sign asked for, and `in (0.0, -0.0)` gives both there.

A row that was sent no value of a type has no map of that type: its
`span_attributes_bool` is null, and so is every key asked of it. That is
so in every file and after every merge, and a file none of whose rows has
a map of a type is stored without the column.

A key is in the map of the type its sender gave it and in no other:
`span_attributes['http.response.status_code'] = '500'` finds nothing where
the code was sent as a number. Where a question cannot know which it was,
`attribute(span_attributes, 'http.response.status_code')` reads the key
from whichever of the four holds it, as text: `500`, `0.25`, `true`. Its
first argument is the column of the set's name, in the query that reads the
table; the second is a literal. A row that holds the key under several
types gives the string, then the whole number, the decimal, the boolean,
and a row that holds it under none gives null.

```sql
select attribute(span_attributes, 'http.response.status_code') as status, count(*)
from acme.traces group by 1
```

Equality with a constant (`=`, `IN`) is answered from the table's index for
the sets the index holds: the resource's and the scope's for logs and
spans, and all three for data points, unless the table's server was told
otherwise (`--index`). That is so for each of the four maps, the constant
being of the map's type (`resource_attributes_int['process.pid'] = 4711`),
and for `attribute(...) = '4711'`, which asks for the rows that hold the
text and for those that hold the number it is. Every other comparison
reads the rows.

A table made by a release before values kept their types (`0.1.0-test.5`
and earlier) is read as it is: its numbers and booleans are text in the map
of the set's name, the three maps beside it are null, and `attribute()`
reads it like any other.

**The keys a row has** are `map_keys(log_attributes)`, a list, and the
values are not read for it where a question takes nothing else of that map:

```sql
select key, count(*) from (select unnest(map_keys(log_attributes)) as key from acme.logs) group by 1 order by 2 desc
```

Three steps of a plan hide from the scan what is read above them, and the
map is read whole there: a window of an aggregate (`count(*) over (...)`),
an `unnest` of another column, and a join by no equality. Take the keys in a
subquery beneath such a step.

`map_values(log_attributes)` is the list of the values, and
`map_entries(log_attributes)` that of both, `{"key": ..., "value": ...}`
for each entry. Each is null where the row has no such map.

**The newest rows**, or the oldest, are found without reading the others:
`order by timestamp desc limit 100`, by `timestamp_ns` as well, with
conditions an index or the time answers. Rows of one time come in no order
of their own, and may come in another the next time. A second column to
order by settles it: `order by timestamp_ns desc, span_id`. Every row that
may be at the time of the last one kept is read for it, and that column of
it, so most lists take longer so than by the time alone. What it saves is
the reading of the other rows the conditions leave. Of a table of a billion
rows, with no condition or by a word that millions of them hold, such a
list takes a quarter to two thirds of the time that reading them all takes.
It saves next to nothing where the conditions leave half the rows of a
table of some millions, and nothing where neither an index nor the time
answers a condition, for every row is looked through then. Three kinds of
list are slower by some milliseconds, since the newest are looked at first
and the others after them: one whose conditions leave a third of the rows,
in every file (of 8 million rows 26 ms for 24 with the body, and 8 for 6
with the time alone), one whose conditions leave some thousands of rows (23
ms for 19), and one whose conditions no row holds (14 ms for 10).

**Digests.** `md5(body)` gives text, 32 hexadecimal digits. `sha224`,
`sha256`, `sha384` and `sha512` give binary, which JSON and CSV show as
lowercase hex; `encode(sha256(body), 'hex')` is text in SQL too, to
compare or to group by. `digest(body, 'blake3')` takes the algorithm by
name: any of these, `blake2b`, `blake2s` or `blake3`. Each takes text or
binary, and gives null for null. An id of a table (`trace_id`, `span_id`)
is binary of a fixed length, which they take when it is cast:
`md5(cast(trace_id as bytea))`. So two rows with one text are told
without the text, and a value that is not to be shown is shown as its
digest:

```sql
select md5(body) as message, count(*) from acme.logs group by 1 order by 2 desc limit 20
```

A digest hides no value that can be guessed: whoever has a list of names
can work out the digest of each.

**Long values.** A map is one column of a data file, its values one after
another: to read the name of the model a span called is to read the
conversation the span carries beside it. So where long values are most of
what a record's own attributes hold (`span_attributes`, `log_attributes`,
`point_attributes`), a file keeps the entries with short values a second
time, and a question that reads the map by keys alone, as
`span_attributes['gen_ai.request.model']` or
`attribute(span_attributes, 'gen_ai.request.model')` do, in what it
selects, filters, groups, sorts or gives a window function such as
`lead`, reads the short entries and nothing of the long values. A question
that reads the map whole, or by a key that has a long value in the rows it
reads, or by a key inside an aggregate over a window, reads the map as
before, and the answers are the same either way. On a table of 518,900
spans of agent runs with 33 billion characters of text in their
attributes, the twelve of twenty questions that read attributes by key
read 344 MiB of the store between them and took 2.9 s, each asked of a
reader just started; of the same spans in files without the copy they
read 40 GiB and took 46 s. The four that look for words in the text read
the same either way.

What a file holds for this is Siglake's own and may change in any
release; no table's schema, manifest or column statistic says anything of
it:

- one more column, after the table's, named as the map with `_short`
  (`span_attributes_short`): a map of strings holding, for each row, the
  entries of the map whose values are no longer than 256 bytes. Its field
  ids are those of the map plus 1,000,000,000, which no table has.
- one entry in the file's footer, `siglake.short_attributes`: for each
  row group, the keys under which it has a value longer than that, which
  are the keys not answered from the copy there, or that the row group has
  no copy.

A file has the copy when some value of the map is longer than 256 bytes,
the entries with shorter values are, keys and values together, at most a
quarter of the map's bytes, and the long values are under at most 64 keys.
Where that is not so, a file is written exactly as it was before: a table
whose attributes are short has no file with the column, and its files are
byte for byte what they were without this. The map itself is always
stored whole. A merge copies most row groups as they are and writes the
small ones again, put together. One it copies keeps what it had, a copy or
none; to all the rows of one it writes again it applies the same rule,
whatever files they came from. So rows that 1.0.0 wrote gain a copy where
a merge writes their row group again, and are read from the map where it
does not, which of long values is nearly all of them: a row group of long
values is seldom a small one, and of the spans above as written without
the copy and then merged, one row group of 71 gained it. A merged file
may have the column and say nothing of it in its
footer, where no row group of it has a copy: it is read as a file without
one. What a merge keeps in memory to do this, and what it takes, is
under "What a compactor holds" in [running.md](running.md).

`SIGLAKE_SHORT_ATTRIBUTES=off` in a program's environment is the way
back, and what it does is by what the program is:

- a server (`siglake ingest`) writes no copy, whatever its records hold,
  and the merges it does itself are as a compactor's;
- a compactor, and `siglake merge`, give a row group they write again no
  copy, whatever its rows had in the files they came from, and give no
  file the column. A row group they copy is copied as it is, with the
  copy it had;
- a reader (`siglake query`) reads no copy: what is asked of a map is
  read from the map, as of a file without one, with the same answers. It
  is the one to set first if a copy is ever found to answer wrongly: no
  file has to be written again for it, and a reader started without it
  reads the copies again.

Only the word `off` does it, in small letters: any other (`OFF`, `0`,
`false`), an empty one or none leaves the copies on. A program reads it
once, as it starts.

Programs of 1.0.0 know nothing of the copy. What they do with files that
have it, and the order to move a deployment in for that, is under "Moving
from 1.0.0" in [running.md](running.md).

An engine that reads the table through Iceberg reads the table's columns
by their ids and passes over this one. DuckDB 1.4.5 by `iceberg_scan`, and
Spark 3.5.6 with Iceberg's runtime 1.9.2 given the table's path, read a
table of spans that has it so: the table's 35 columns and none more, the
same rows, attribute entries and characters as each other, and the same
counts by `span_attributes['gen_ai.request.model']`. A data file read by
itself as Parquet shows the column.

## Which tables there are

`GET /api/v1/tables` lists the tables a question may name, in the order of
their names:

```json
{"tables": [
  {"name": "acme.logs", "workspace": "acme", "table": "logs"},
  {"name": "acme.metrics", "workspace": "acme", "table": "metrics"},
  {"name": "acme.traces", "workspace": "acme", "table": "traces"}
]}
```

`name` is how a question says the table. With tokens the request bears one
as a question does, and the list is of the workspaces the token may ask of:
401 with no token the file names, and an empty list for a token that may
only send. The catalog is asked each time, so a table made a moment ago is
there, and no table is read for the list; while the catalog is away the
answer is 503 with the kind `catalog`.

`GET /api/v1/tables/acme.logs` is of one table, and says how long it keeps
its rows:

```json
{"name": "acme.logs", "workspace": "acme", "table": "logs", "retention_seconds": 2592000}
```

`retention_seconds` is the table's own word, as `siglake retention` prints
it: a number of seconds, 0 for ever, and `null` where the table says
nothing. One that says nothing keeps its rows as long as the program that
keeps the table is told (`--retention-secs`), which a reader does not know.
What is dropped is whole files, each once its newest row is past that time,
so rows older than it are found
([running.md](running.md#how-long-rows-are-kept)). A table that is not
there is 404 with the kind `table`, and with tokens the request is held to
the table's workspace as a question is. A byte of the name that a path has
a use for is said by its number: `/api/v1/tables/a%2Fb` is of the table
`a/b`. The table's metadata is read for it at each request. So the request
has a place among the questions answered at once, the reader's
(`--max-questions`, 503) and its workspace's (429), and is counted as one.
It is given up sooner than a question: after ten seconds, or
`--max-seconds` where that is less (504). The reader tells how long rows
are kept and does not set it: `siglake retention` does.

`information_schema` and every
`SHOW` statement (`SHOW TABLES`, `SHOW COLUMNS`, `SHOW ALL`) are off, 400
with the kind `question`: they would say every table to anyone. `DESCRIBE`
is asked of a table or of a question, and of a workspace as any question
is.

A question that names no table (`select 1`), or only rows SQL makes itself
(`generate_series(1, 10)`, `range`), is of no workspace: with tokens it is
answered for any token that may ask of some workspace, and not for one that
may only send. A name is taken for rows SQL makes only where it is called,
as one word without quotes, in every place the question has it: `"range"`
in quotes, and `range` with nothing called, are a table of the default
workspace.

A token is held to its workspaces twice. Before a question is planned, by
the names in its words. And once it is planned, by the tables its plan
reads, in a subquery as well and whatever the words said: a plan that
reads a table of a workspace the token is not for is 403 with the kind
`token`, asked, explained or described, and is counted with the questions
refused.

The tables a reader is started with are the default workspace's, and a
table of that workspace is the same one named alone and as
`default.<table>`: the one the reader was started with if it has one of
that name, and else the catalog's. `public` is a workspace's name like any
other: `public.logs` is the `logs` of a workspace named `public`, or a
table that is not there. (In 1.0.0 `public.logs` was the `logs` the reader
was started with, by DataFusion's own name for where a session's tables
are, and `default.logs` only ever the catalog's.)

## Which attributes a table has

What a front end fills its menus with, and what an agent asks of a table
it does not know: which keys there are, and which values stand under one.
SQL answers both by reading the rows
(`select distinct unnest(map_keys(log_attributes)) from acme.logs`), and
its cost is the range's. These two addresses read what the files say of
themselves, and little of the rows.

```
POST /api/v1/attributes
{"table": "acme.logs", "from": "2026-01-31T12:00:00Z", "to": "2026-01-31T13:00:00Z", "prefix": "http."}

{"keys": [
   {"key": "http.route", "of": "record", "type": "string", "column": "log_attributes"},
   {"key": "http.status_code", "of": "record", "type": "int", "column": "log_attributes_int"}],
 "truncated": false, "complete": true, "incomplete": [],
 "first_time": "2026-01-31T11:57:12.409130Z", "last_time": "2026-01-31T13:01:40.118Z", "stats": {...}}

POST /api/v1/attributes/values
{"table": "acme.logs", "key": "http.status_code", "from": "2026-01-31T12:00:00Z"}

{"values": [{"value": 200, "type": "int"}, {"value": 404, "type": "int"}],
 "truncated": false, "complete": true, "incomplete": [],
 "first_time": "2026-01-31T11:57:12.409130Z", "last_time": "2026-01-31T18:20:05.992100Z", "stats": {...}}
```

| field | | |
|---|---|---|
| `table` | text, required | as a question in SQL names it: `acme.logs`, which is the name `/api/v1/tables` gives, and `"acme"."logs"` or `ACME.Logs` is the same table |
| `from`, `to` | a time | from the first, up to but not at the second. A whole number of nanoseconds since 1970, as `timestamp_ns` is, or that as text, or text as `timestamp` is written. Without `from`, from the first row there is; without `to`, to the last. The latest is read first, up to the bounds below |
| `prefix`, `contains` | text, 256 bytes at most | only the keys, or the values, that begin with the one and contain the other, letter for letter. A number or a boolean is compared as the answer writes it: `1e+21`, `0.5`, `true` |
| `limit` | 1 to 10,000 | the most that are given: 1,000 where it is not said |
| `row_groups` | 0 to 65,536 | how far to look (below) |
| `timeout_ms` | whole number above 0 | as a question in SQL has it |
| `key` | text, 256 bytes at most | of values: the key they stand under. Required there |
| `of` | `record`, `resource`, `scope` or `column` | of values: what the key is a key of. Whichever, where it is not said |
| `type` | `string`, `int`, `double` or `bool` | of values: the type they were sent as. Whichever, where it is not said |

A field that is not known is refused, and so is a number past its most.
So are the values of a column (`"of": "column"`) that is not among the
fourteen below, or that the table has not: 400, with the names of those it
has.

**A key** comes with what it is a key of: the record itself (a log record,
a span or a data point), its resource or its scope; with the type its
values were sent as; and with the column that holds it, so that
`column['key']` is how a question in SQL reads it. A key sent as two types
is listed twice, and one that stands in two places is too. Beside the
attributes stand the table's own columns that a menu lists, with `of`
`column`, whatever the rows hold: `service_name`, `scope_name` and
`scope_version` of every table; `severity_text`, `severity_number` and
`event_name` of logs; `span_name`, `span_kind`, `status_code` and
`status_message` of spans; `metric_name`, `metric_type`, `metric_unit` and
`aggregation_temporality` of data points. In a question in SQL they are
named alone. A column has a value in every row: the empty text is one, for
the rows that were sent none. The attributes of a span's events and links
and of a data point's exemplars are not listed: they are in no map of the
table's.

**A value** is an object, `{"value": ..., "type": ...}`: a string, a
number or a boolean of JSON (`NaN`, `inf` and `-inf` are strings, being no
numbers of JSON's). A program that reads JSON's numbers as doubles reads a
whole number past 2^53 wrong, here as in rows.

**The order** is that of the text's bytes. Keys are listed by name, then by
what they are of (`record`, `resource`, `scope`, `column`), then by type.
Of values the strings are first, then the whole numbers from the least,
the decimals, and `false` before `true`. `limit` keeps the first of the
list as it would be whole, `prefix` and `contains` having been looked at
before; `truncated` says that there were more. So the next of a long list
are found by a longer `prefix`.

**What may be missing is said.** `complete` is false whenever anything of
the range could be missing from the list, and `incomplete` has a line for
each thing that made it so:

| `why` | what it says |
|---|---|
| `limit` | there are more than the `limit` asked for |
| `rows` | of values: the rows of `row_groups` row groups were read, the latest of the `of_row_groups` that hold the key |
| `index` | of values: for `row_groups` of the others the files' indexes were asked, and an index does not list a value that few rows hold |
| `range` | `row_groups` row groups were looked at, of `files` files, and the range has `of_files` files and more row groups |
| `dictionary` | of keys: in `row_groups` row groups there are so many different keys that the file does not list them all in one place |
| `long` | about `left_out` different keys or values, of those `prefix` and `contains` ask for, are longer than `bytes` (256) bytes, and left out |

`complete_since` is there when a time bounds what is missing: nothing from
that time to the range's end is missing, but for what `limit` and `long`
say. A front end may show that time, or send it back as `from`. The same
question of a table that has not changed has the same list.

**A list is of whole row groups**, and so may hold a key or a value that
only a row outside of the range has: never one that no row has. A data file
keeps its rows in row groups, of 1,048,576 rows at the most unless ingest
was told otherwise, and a row group is looked at when any of its rows may be
in the range. How far outside of it the others are is the table's: seconds
or minutes where many rows arrive, and a month in a table of one row an
hour, whose keys of the last hour are then those of the month.
`first_time` and `last_time` say it: the times of the first and of the last
row of the row groups the list is from, as their `timestamp` is written.
Those are, of the keys and of a column's values, all that were looked at;
of the values under a key, the ones that hold it and whose rows or index
were read. An index answers for more than was asked of it where a merge
wrote it: a merge that copies row groups as they are writes one part of the
index over as many of them as have 1,048,576 rows together. The values
listed are then those of all of these, and so are the two times. They are
left out where the list is from none. A question in SQL with the same range
in its `where` is of the range's rows alone.

**How far it looks.** The keys, and the values of the table's own columns,
are read from the dictionary each row group's part of a column begins with,
which holds every key once in a few hundred bytes: those of the latest
4,096 row groups of the range. The values under a key have no such list.
Of those row groups the rows are read of the latest 16 that hold the key,
and of more where those are small, since the newest rows of a table are in
many small files until a merge has taken them: until 1,048,576 rows are
read, or 64 MiB as they are unpacked. (Log records whose attributes take 64
bytes come to both at once, and of those that take 280 some 240,000 are
read.) Of rows that are long it is fewer than 16 row groups, once they have
come to 256 MiB as they are stored. What is read, and counted, is the map
the key is in, or the file's copy of the map's short values ("Long values",
above) where the key has no long one. A `prefix` makes the list shorter, and
not the reading of rows: which row groups hold a value that begins so is not
known before they are read. For the row groups before those the files'
indexes are asked, where they hold the attribute ([`--index`](running.md#settings-that-matter)): the
resource's and the scope's in a table of logs or of spans made with the
default list, and every attribute's in one of metrics. The latest are asked
first, up to 64 MiB of them. **An index lists a value only if at least 16
rows of a row group hold it** (or as many as `siglake ingest
--attribute-term-rows` said when the file was written), and only if it is
256 bytes or shorter. So where the index alone was asked a value of a few
rows is not in the list, and `incomplete` says `index`.

`row_groups` asks for more, or for less: for keys, how many row groups'
dictionaries to read; for values, the rows of how many row groups that hold
the key, however many bytes those are. With 65,536, the most, it is every
row of a table of no more row groups than that, and the answer is complete
if nothing is too long and `limit` is not met; of a larger table the latest
65,536 are looked at, `range` says so, and a list of all of it is SQL's to
make, or that of several ranges. With 0 no row is read: the values are
those the indexes list, and the keys the table's own columns.

**What it holds.** What is kept of the dictionaries, of the indexes and of
the rows is counted to the memory the reader's questions share
(`--questions-memory-mib`), and so is what says which row groups are looked
at and which rows are to be read, as it is of a question in SQL. A look that
finds no room for it is refused (507). It is told by all the row groups of
the files that are opened, which are as many of the latest files as the
reader looks up at once, 256: of a table of 66,000 row groups in six files a
look at the keys held 14 MiB at its most, 11 of them counted, whether it was
of 4,096 row groups or of 65,536. One at the values under a key holds what
the same question in SQL does to say what it reads: with 65,536 row groups to
read some 410 MiB, of which 64 were counted, and SQL some 460, of which 61
were. A look that finds no room for what it is to read is told what makes
that less. A shorter range (`from`, `to`) does. Fewer `row_groups` may be
enough where more files than those 256 had to be opened to come to as many,
or where it was the list of the row groups whose rows are read that found no
room. Past `--memory-full-mib` asking for less does not help: a look refused
there is told that the reader is full, and to ask again later. A look that is
refused by a step of its plan as it runs, such as a sum
over its rows (`AggregateStream`), is told nothing of what helps: there too a
shorter range or fewer `row_groups` may be enough.

What was found is counted once, as it stands in the rows, and is told as
JSON, which is held more than once until the reply is sent. So how much a
look holds then is told by how long its keys or values are in JSON. Two
looks at the keys, each of 10,000 keys of 250 bytes in every one of the
twelve maps, were both counted as 33 MiB. One held 102 MiB: its keys were of
plain letters, a byte each in JSON. The other held 374 MiB: nearly every
byte of its keys was a control character, which JSON writes in six
(`\u0001`). What holds this is `--max-answer-bytes`, which counts the JSON:
29 MiB of the one and 166 of the other, so a look held two to four times
what is counted there. In three runs of five 64 looks at once at such keys
ended a reader of 8 GiB whose caches had been filled, at the default
settings; with 64 MiB for `--max-answer-bytes`, in four runs of four, every
one was refused (507) and the reader went on. The files' footers are counted
to no question of either kind. Those of the table of 66,000 row groups took
0.9 GiB, and `--metadata-cache-mb` says how much of them is kept between
questions.

**Where SQL is quicker.** The keys are found sooner here, and in a small
part of the time where the range is long. So are the values under a key
over a long range, where a look at the latest row groups is enough. Not so
everywhere: of very many different keys the first 10,000 in order took 150
ms here and 112 ms in SQL (5.2 million, in as many records), and any
10,000 took SQL 94 ms; the values of one of the table's own columns
over all of a table are SQL's to give out of the indexes (`select distinct
service_name from acme.logs`, 23 ms where this took 192 in a table of a
billion records), and a key of very many values, of which any thousand will
do, is asked in SQL with a `limit` and no order, which ends at the first
thousand it meets (1.0 s there, and 21 s here with every row group asked
for, since these are the first in their order).

**A question like any other.** It bears a token as a question in SQL does
and is refused alike (403 for a table of a workspace the token is not for,
whether it is there or not), it takes one of the places the reader and the
workspace have for questions, and it is held to the same
[bounds](#what-a-question-may-take): the bytes of its body, the size of its
plan, the time it may run, the memory questions may hold and the reader
itself, and the bytes of an answer sent whole (of a look, both what it found
and the reply that tells it). A refusal has the same
[kinds](#when-there-is-no-answer). The most it lists is its `limit`,
whatever the reader's `--max-rows`. `stats` is what it cost, as of an
answer in SQL. The answer is JSON whatever `Accept` says, and comes whole.

## Values in rows

CSV has the same text without JSON's quotes, a map as its JSON, and
nothing at all for no value; an Arrow stream and a Parquet file have each
column in its own type.

| column type | in JSON |
|---|---|
| text | a string |
| whole numbers and decimals | a number, written in full |
| `Timestamp` | a string, `"2025-12-21T03:14:49.111324Z"` |
| binary (`trace_id`, `span_id`) | a string of lowercase hex |
| map | an object |
| no value | the key is left out of the row |

`timestamp_ns` and the other counts of nanoseconds are whole numbers larger
than a JavaScript number holds exactly. A program that reads JSON numbers
as doubles should ask for `cast(timestamp_ns as varchar)`, or use
`timestamp`.

## Asked from a web page

A page in a browser asks as any client does, with two differences that
are the browser's: it sends the page's `Origin`, and it lets the page
read a reply only if the reply says that it may.

**A reader without tokens** answers a request that bears an `Origin`
only if that origin was listed where the reader was started
(`--allow https://app.example.com`). Every other is refused with 403
and the kind `request`, at every path and by every method, before the
body is read, and the words say which origin it was. A request that
bears none is not held to this. A client that is no browser sends none
of its own; one that hands on the `Origin` its browser sent it, as a
dashboard's backend may, is held to that origin as the page would be.
Nor does a browser send one with what a page has it fetch by GET
without reading it (an image, a frame): under a name the reader knows
that is answered, unread. Such a reader also holds a request to the
name it asks under (`Host`), on loopback always and elsewhere once a
name is listed:
[running.md](running.md#what-a-web-page-is-refused) has the whole of it,
what changes for a reader that ran before, and what stays open.

**A reader with tokens** refuses no origin but at `/mcp`. A page needs
the token as any asker does, and sends it in `Authorization` by its own
script. Once a name is listed such a reader holds a request to the name
it asks under as well, at the paths that ask for no token among them.

To a page of a listed origin, with tokens or without, every reply says:

| | |
|---|---|
| `Access-Control-Allow-Origin` | the page's origin, byte for byte as the browser sent it, which is a listed one in whatever case it came. Never `*` |
| `Access-Control-Expose-Headers` | `Retry-After, WWW-Authenticate, Allow, Mcp-Session-Id`: what the page may read of a reply's headers, besides the ones a browser lets every page read (`Content-Type` among them). The reader gives no `Mcp-Session-Id` today |
| `Vary` | `Origin`. Every reply of a reader told of any origin says it, whoever asked |

What a browser asks ahead of a request it would not make unasked
(`OPTIONS` with `Access-Control-Request-Method`: it does so before a
POST of JSON, and before any request with `Authorization`) is answered
204 with no body, and before a token is asked for, since the browser
sends it without one:

| | |
|---|---|
| `Access-Control-Allow-Origin` | the page's origin |
| `Access-Control-Allow-Methods` | `GET, POST` |
| `Access-Control-Allow-Headers` | the headers the browser asked to send (`Access-Control-Request-Headers`), said back as they came where that is one line of at most 1,024 bytes that holds nothing but the characters of header names, commas and spaces, and absent otherwise |
| `Access-Control-Max-Age` | `600` |
| `Vary` | `Origin, Access-Control-Request-Method, Access-Control-Request-Headers` |

Only that asking of a listed origin is answered so. An `OPTIONS` that is
no such asking goes where any request goes, and one of an origin that is
not listed is refused by a reader without tokens and answered as any
request by one with them, with none of these headers.

No reply says `Access-Control-Allow-Credentials`: nothing a browser
keeps for the reader's address is asked for or taken. What a reply in
CSV, Arrow or Parquet says after its rows comes in trailers to an asker
that sends `TE: trailers`, which a browser does not let a page send: a
page that needs the count of rows asks for JSON.

## The other paths

Open with or without tokens: what Kubernetes and Prometheus read, and
which release it is.

| | |
|---|---|
| `GET /readyz` | 200 once each table's version and list of files are read, and with a catalog once it has answered; 503 until then. It stays 200 when the catalog goes away later, and is 503 whenever `/healthz` is |
| `GET /healthz` | 200, and 503 once so many questions whose askers are gone are still at work that the reader is to be started again ([questions left at work](running.md#questions-left-at-work)) |
| `GET /metrics` | for Prometheus, under `siglake_query_`. Three of its series name each table the reader keeps (`siglake_query_table_version`, `_rows` and `_files`, with the table as a label), whatever workspace it is of: those of a table that was let go of (`--tables-kept`) are gone, and are there again from when it is next asked about. They say what the table holds and count nothing, so none begins from nothing then; what is counted is counted of the reader and goes on whichever tables are let go of. As for who is told them: with tokens those three are said only to a token that may ask of every workspace, and left out for anyone else, with one comment line that says so. Everything else is said to anyone |
| `GET /api/v1/version` | which release answers, as JSON: `{"program": "siglake-query", "version": "1.0.5", "commit": "..."}`. `version` is the release's own number, the one `--version` and `siglake_query_build_info` say: a build made of the source before a release is numbered says the release before it. `commit` is `null` in a build that was not told which commit it is of (`SIGLAKE_COMMIT`) |

What the reader says of itself at length names its tables and what each
holds. With tokens these are for a token that may ask of every workspace
(`"ask": ["*"]`), as whoever runs the reader has: 401 without a token the
file names, 403 with one that is for less. Without tokens they are open.

Prometheus sends such a token with `authorization` in the job that scrapes
the readers, from a file so that it is not in the configuration:

```yaml
scrape_configs:
  - job_name: siglake-query
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/siglake-operators-token
```

With the Prometheus Operator it is `authorization.credentials`, a key of a
Secret, in the `PodMonitor` or `ServiceMonitor`. A scrape without it, or
with a token that is for less, is answered as before and lacks only the
three series that name tables; a pod's own measures that the autoscalers
go by are not among them.

| | |
|---|---|
| `GET /stats` | what the process has read so far, as JSON, in all and a table at a time, of the tables it keeps: one that was let go of (`--tables-kept`) and is asked about again counts from nothing |
| `GET /held` | what is held of the tables' files |
| `GET /heap` | the places that hold the most of the heap, for a reader started with `SIGLAKE_HEAP_SITES` |
| `GET /heap/allocator` | the allocator's own account of its pages |

All of these are answered, and questions taken and refused, by two threads
of their own, on which no question runs: while a question has every
processor they answer as they do at rest, 0.015 s at the slowest on 16
processors. (1.0.0 took 5 s to answer `/metrics` under a sum that took 8 s,
and did not answer `/readyz` for as long as a join by a pattern ran.)
`/held`, `/heap` and `/heap/allocator` take work to say, with many tables
or a large heap: they are worked out on a thread besides, one at a time,
and whoever asks meanwhile waits for a turn.

Of `/metrics`, about questions, each name after `siglake_query_`:
`questions_under_way`, `questions` (ended,
answered or not), `questions_failed`, `questions_out_of_time`,
`questions_out_of_memory`, `questions_refused` (told to come back, or
refused for its token once its plan was made, and not counted as ended),
`question_seconds` (a histogram),
`parts_for_peers` and `parts_refused` (the parts of other readers'
questions among those that ended and among those refused, where readers
answer a question together: [running.md](running.md#what-a-reader-says-of-it)
has these and what a reader counts of its own asking),
`questions_memory_bytes` (held now), `questions_memory_limit_bytes` (the
most they may hold, 0 for none) and `questions_memory_peak_bytes` (the most
they have held since the reader started). Of what is held now,
`questions_memory_returning_bytes` is what questions the reader has let go
of hold still, on its way back: read a moment after
`questions_memory_bytes`, and never said to be more than it.
`questions_memory_replies_waited` counts the waits for what a question
held: a reply's, counted when it begins to wait, also where its asker
goes while it waits; and that of a question begun again for a table that
had moved on, before it begins again: the two are counted as one number,
and each such wait is 30 s at the most and within the question's own
time. A reply to an asker who has gone already does not wait and is not
counted.
`questions_memory_waited_s` (whole, as each of them:
`siglake_query_questions_memory_waited_s`) is the seconds they waited
together, and
`questions_memory_not_back` the questions that held memory still 30 s
after the reader let go of them, each of which the reader's log says
once: tasks that do not end. They are seen by the reply that waited so
long, by the next question to begin, or when `/metrics` is read. A reply
that waited 30 s for steps that hold no memory says so in the log as
well, and is not counted here.

## Not there yet

- A workspace a request's unqualified table names are read in.
- Limits for a token, and for a workspace any but how many questions it
  may ask at once
  ([what a workspace may ask at once](running.md#what-a-workspace-may-ask-at-once)):
  what one question may read or take is the reader's, the same for all.
- A most for one question's memory, apart from all of them together.
- A number for a metric's series. A series is a metric's name with every
  attribute of its resource and of its point, and a question that counts
  or lists every series of a long span (`select distinct metric_name,
  resource_attributes, point_attributes, ...`) holds each of them whole
  while it is asked. Measured on a billion points of 1.6 million series
  over seven days, by a reader of 16 processors whose questions may hold
  30 GiB together, which is its own choice on a machine of 64 GiB: the
  seven days are refused after 18 s, 507 with the kind `memory`; one day
  of them is answered in 21 s, one hour in 1.5 s, and the series of one
  metric over the seven days in 2.8 s. So such a question is given a
  metric's name or a shorter range. A column that numbers each series is
  planned with the metrics query language.
