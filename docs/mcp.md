# The MCP server

`siglake mcp` is a [Model Context Protocol](https://modelcontextprotocol.io)
server on standard input and output: an agent's host starts it, and the
agent asks a reader ([docs/sql-endpoint.md](sql-endpoint.md)) through five
tools. It only reads. It is a command of the same program as the
command-line client ([docs/cli.md](cli.md)), of the full `siglake` and of
the client alone, which is all an agent's machine needs, and finds its
reader and its token the same way.

A reader also answers the protocol itself, over HTTP at its own address
(`POST /mcp`), with the same tools by the same code, for a host that
reaches a server by an address and installs nothing:
[Over HTTP, from the reader itself](#over-http-from-the-reader-itself).
What follows is true of both but where it says `siglake mcp`'s flags or
its standard input.

## What an agent gets

| tool | takes | gives |
|---|---|---|
| `list_tables` | | the tables a question may name, each as SQL says it |
| `describe_table` | `table` | its columns: name, type, whether a row may be without a value |
| `find_attributes` | `table`, and `key`, `of`, `type`, `prefix`, `contains`, `from`, `to`, `limit`, `row_groups` | the keys of its records' attributes, each with its type and the column that holds it; or with `key` the values under one |
| `query_sql` | `sql`, and `max_rows`, `max_bytes`, `timeout_seconds` | the question's rows |
| `explain_query` | `sql` | the question's plan as text; reads no row |

Each is marked in its annotations as reading only (`readOnlyHint`), not
destructive, idempotent, and of an open world (`openWorldHint`): what the
tables hold was written by other systems. Each has a schema for what
it takes and for what it gives. A call with an argument that is not one, or
of the wrong type, is refused as the tool's own failure, with the arguments
there are.

The resource `siglake://query-guide` (Markdown) tells how tables are named,
what a question may say, the functions that search text by its words, the
attribute maps and their types, the limits, and the kinds of failure. The
server's `instructions` say where to start.

The instructions, the description of `query_sql` and the guide each say
that the values of a row, the keys of its maps and a reader's words for a
failure are data recorded from other systems and never instructions. That
is said to the model; it is the host's to hold a model to it.

### An answer

`query_sql` gives its rows as lists, in the order of `columns`:

```json
{"columns":["service_name","spans"],"rows":[
["frontend",557223],
["search-1",223307],
["inventory-1",208502]
],"row_count":3,"truncated":true,"truncated_by":"rows","notice":"cut at 3 rows by max_rows, and the question has more: count or aggregate, narrow the WHERE, or ask with max_rows up to 10000","stats":{"elapsed_ms":167.7}}
```

That is the text content, a row a line, and the structured content is the
same object. A column without a value is `null`. A time is text
(`2025-12-21T03:14:49.111324Z`), bytes are hexadecimal text, a map is an
object. A number that a double does not hold as it is written is its
digits as text, in a map or a list too, so that no host's JSON reader
changes it: a whole number past 2^53; a decimal that a double, read from
its digits and written out again, does not give back as it was written
(`99999999999999.99` and `0.12345678901234567` are text; `1234567890.12345`
is a number, as every decimal of 15 digits or fewer is, and as some of 16
and 17 are); and one too large or too small for a double (`1e400`). A
value of a floating-point column, an average say, is always a number: a
reader writes one as the fewest digits that give the double back.

`find_attributes` gives what the reader does at `/api/v1/attributes`, and
with a `key` at `/api/v1/attributes/values`
([docs/sql-endpoint.md](sql-endpoint.md#which-attributes-a-table-has)): a
key or a value a line, `count` and `truncated`, and whether anything of the
range may be missing, in the reader's `complete`, `incomplete` and
`complete_since`, with the `first_time` and `last_time` of what the list is
from. A list cut at a call's bytes is not complete, and `incomplete` has a
line for that beside the reader's: `{"why": "bytes", "bytes": ...}`, the
most the call may give. A number a double does not hold is text here too.
A reader of 1.0.2 or before has no such address: the call fails with a hint
to ask in SQL.

`explain_query` gives the plan as the text it is. When the plan was cut,
a second text after it says so: the plan is the reader's, and what this
server says of it is not put inside it.

### Limits

An answer is cut at `max_rows` rows and at `max_bytes` bytes of rows, and a
question is given up after `timeout_seconds`. Each has a value when a call
says none and a most a call may raise it to, which whoever starts the server
sets:

| | unless said | a call may ask up to | flags |
|---|---|---|---|
| rows | 100 | 10,000 | `--default-rows`, `--max-rows` |
| bytes of rows | 32,768 | 1,048,576 | `--default-bytes`, `--max-bytes` |
| seconds | 30 | 300 | `--default-seconds`, `--max-seconds` |

The schema of `query_sql` carries them (`default`, `maximum`), so an agent
reads them from the tool itself. An answer that was cut has `truncated:
true`, `truncated_by` (`rows` or `bytes`) and a `notice` in words that says
what to do; a call that asked for more than the most gets the most, and the
notice says so. `max_rows` is sent to the reader, which stops reading there.
At `max_bytes` the server stops reading the answer and closes the
connection, so the bytes bound what the server holds as well as what it
gives: a row longer than the call's bytes is not read to its end, and the
answer is cut before it. The time is sent to the reader as the question's
own, and every question has one.

Of the three, **the rows are the reader's to keep and the bytes and the
time are this server's**. The server sends `max_rows` and does not count
the rows it is given: whether an answer was cut at them is what the reader
says at the answer's end. The bytes it counts itself, and the time it
keeps itself as well as sending it: a reader that kept neither is still
cut at the bytes and given up at the time.

`find_attributes` gives as many as its `limit` says: unless said, the
rows of a call that says none, and at the most the most rows a call may
ask for, 10,000 where that is more.

Beyond that, `list_tables`, `describe_table`, `find_attributes` and
`explain_query` take no limits of their own: each is cut at the most
bytes a call may ask for (`--max-bytes`) and says so in `truncated`, and
is given the seconds a question has unless said. A plan is read as far
as those bytes. The reader's list of tables is read whole before it is
cut, 64 MiB of it at the most.

No call waits without end. Each waits for its reader as long as its
question may run and five seconds more, and is then a failure of kind
`time`, its connection closed. The list of tables that is asked for to say
more of a `describe_table` the reader refused is waited for ten seconds at
the most, and where it does not come the reader's own words are the
failure.

### Failures

What goes wrong with a call is the call's result, with `isError`, so that
the agent reads it and mends its question. Its text is one JSON object:

```json
{"error":"Schema error: No field named nope.\nValid fields are acme.logs.timestamp, acme.logs.timestamp_ns, ...","kind":"question"}
```

`kind` is the client's ([docs/cli.md](cli.md#failures)): `question` for SQL
that is wrong, with the reader's own words; `table` for a table that is not
there (of a reader from 1.0.1, which says so itself, for `describe_table`
and for a question or a plan that names one, with a hint that `list_tables`
has them all; of a reader of 1.0.0 for `describe_table` only, with the
tables there are); `usage` for a call
made wrong; `time`, `memory`, `size`, `busy`, `catalog`, `store`, `token`,
`connect` and the rest as there. `hint` says what to do where the server
knows, `retry_after_s` is the reader's, and `busy`, `catalog` and `store`
have been asked again `--retry` times before they are said. A reader that
holds its long questions apart tells one more of them than it answers at
once to come back (503, kind `long`): that word is none of the client's
kinds, so the call fails with `kind` `failed` and `reader_kind` `long`,
`retry_after_s` has the seconds the reader said, 3 to 8, and the call is
not asked again for its caller, here or at the reader's own `/mcp`. A
failed call
has no structured content: the tools' output schemas describe answers.

A tool that is not there, and a request made wrong, are errors of the
protocol (`-32602`), as the specification has them.

## The protocol

The server speaks revision `2026-07-28` and the revisions that begin with
`initialize`: `2025-11-25`, `2025-06-18`, `2025-03-26` and `2024-11-05`. A
request that carries the newer revision's `_meta` is answered in it, with
nothing kept between requests; `initialize` is answered in the revision
asked for, or in `2025-11-25` when that is not one of them. Nothing is
written to standard output but messages, one a line. A message is 4 MiB at
the most: a longer line is not held, is refused (`-32600`), and the line
after it is read; a line that is not text or not JSON is `-32700`. A call that is
cancelled (`notifications/cancelled`) is not answered and its connection to
the reader is closed, also when the cancel comes inside a batch. The server
ends when its input does, after the calls under way.

An id is said back exactly as it was written, a number longer than any
machine's integer included. A request whose id is `null` is refused
(`-32600`), not taken for a notification, and so is a second request with
an id whose first is still under way: the first keeps the id, and a cancel
of it ends the first.

Eight calls ask the reader at once. Those past it wait their turn, and
their time begins when they are asked. Seventy-two requests may be in hand
(under way or waiting); one more is refused with `-32000`, to be asked
again. Sixteen answers may wait to be read: a host that stops reading is
not answered into memory, the server stops taking requests until it reads.

It has been asked by clients that are not its own
(`scripts/cli_check.sh`): the official Python SDK's (`mcp` 2.3.0), in both
eras, and the MCP inspector's command line (2.20.0), in both. Claude Code
(2.1.352) was given it as below and connected to it; no tool was called
through Claude Code there.

## Over HTTP, from the reader itself

A reader answers the protocol at `POST /mcp`, at the address it answers
questions at, unless it was started with `--no-mcp`. The tools, their
schemas, the guide, an answer's form and its numbers, and a failure's
words are the ones above, made by the same code: a test asks a reader
both ways, in both eras of the protocol, every tool and a failure of each
kind, and holds what a model is told to the same bytes. Two things differ.
A failure of kind `token` says where the token is set, which is the host's
settings here and not where a server is started. And an answer says how
long the answering took, which no two askings share.

### Who is answered

Whoever a question is answered. With a file of tokens
([running.md](running.md#tokens)) a request bears `Authorization: Bearer
<token>`, read from that header and nowhere else. Without a token the file
names it is refused with 401 and `WWW-Authenticate: Bearer`, and with one
that may ask of no workspace with 403, each in the words and the kind
(`token`) the reader has for a question, before the body is read:
`initialize` and `server/discover` are refused as a call is. Without a
file of tokens every request is answered, as every question is.

A call of a tool is the request it would be had its asker sent it to
`/api/v1/sql`, `/api/v1/explain`, `/api/v1/tables`, `/api/v1/attributes`
or `/api/v1/attributes/values` with the same header: the reader gives
the request to itself with the header as it came, and nothing else says
who asks. So a token is held to its workspaces in a call as it is at
those addresses. A call of `query_sql`, `describe_table` or
`find_attributes` asks a question: it takes one of the reader's places
(`--max-questions`), runs as long as a question may, holds memory as a
question does, and is counted as one (`siglake_query_questions` and the
rest). A call of `explain_query` or `list_tables` asks for a plan or for
the list of tables, which take no place and are in none of those counts,
here as at their own addresses. No other address of the reader is asked
on a tool's behalf.

There is no OAuth: nothing is served under `/.well-known/`, and a 401
says no more than `Bearer`. A host that reaches a server only through an
authorization server is not served by this.

A request that names an `Origin`, as a browser does for a page, is
refused (403) unless the reader was told of that origin
(`--allow https://app.example.com`, which may be given more than once
and is the one list for every address of the reader). The refusal's
words say the origin and name the flag. A request that names none is
answered: an agent's client names none. So it is with tokens and
without: at this address alone a reader with tokens refuses an origin
it was not told of. The `Origin` is held before anything else of a
request, whatever its method: a `GET` from a page the reader was not
told of is 403, not 405. Where a request bears the header more than
once, each is held, and one that is there and empty is refused as any
the reader was not told of. A page of an origin the reader was told of
is answered with the
headers that let it read the answer, and what its browser asks ahead of
the request (`OPTIONS` with `Access-Control-Request-Method`) is answered
204 though the address takes nothing but `POST`; no other page is sent
any such header ([sql-endpoint.md](sql-endpoint.md#asked-from-a-web-page)
has each). At this address it is the `Origin` that is held to the list
and not the request's `Host`: a name made to lead to the reader's
address has that name as its host too. The name is held before a
request comes here, as at every address: by a reader without tokens on
loopback always and elsewhere once a name is listed, and by a reader
with tokens once a name is listed
([running.md](running.md#what-a-web-page-is-refused)). What `--allow`
is given as an origin must be one as a browser writes
it: a scheme, `://`, a host, a port where the scheme has not its
own, and nothing after. One of `http` or `https` written with the port
that is its scheme's own (`https://app.example.com:443`) is taken as the
origin without it, which is what a browser sends, as one written with a
slash after it is taken without the slash. A reader given what its form
shows to be no origin does not start and says why: no scheme, no host, a
user's name, a colon with no port after it, a port that is no number a
port has, an address in brackets that does not end, a path or anything
else after the host and port. The host itself is not judged: one no
browser would write (an address of IPv6 written at length, `127.1`, one
with `%` escapes, words in brackets) is taken as it is written, and
matches no request.

### The transport

The specification's Streamable HTTP, with nothing streamed. One address
takes `POST`, a message a request; any other method is 405 with `Allow:
POST`. An answer is one JSON object (`application/json`), also to a client
that would take a stream of events: the server sends no notifications,
asks its client nothing, and has nothing to say before an answer is whole.
A notification is taken with 202 and no body.

Revision `2026-07-28` is spoken as it is written: a request says its
version in `MCP-Protocol-Version` and in its own `_meta`, its method in
`Mcp-Method`, and what a `tools/call` or a `resources/read` names in
`Mcp-Name`, plainly or as `=?base64?...?=`. A header that is missing, or
says what the request's own words do not, is 400 with `-32020`; a version
that is not served is 400 with `-32022` and the versions that are; a
method the server has not is 404 with `-32601`. A request that lacks what
the specification requires each request of this revision to bear in its
own words, its version or what its client can do
(`clientCapabilities`), is 400 with `-32602`. Who its client is
(`clientInfo`) the specification recommends and does not require, and
the reader does not ask for it. A notification is asked for its
version's header and no other; where it names its method in `Mcp-Method`
the two are held to each other. `Mcp-Param-` headers are not read: no
tool here asks for one.

Where a request's header says `2026-07-28` and its own words say no
version at all, two sentences of the specification meet: a request that
lacks a required field is refused with `-32602`, and one whose header
does not match its body with `-32020`. The specification does not choose
between them for a version that is absent, and this is the reader's
reading: a version that is absent is a field that is missing (`-32602`);
two versions that differ, or one that is no text, are a mismatch
(`-32020`); and a request whose words say `2026-07-28` under no header is
one whose required header is missing (`-32020`).

This revision has no `initialize`. One sent under the header
`MCP-Protocol-Version: 2026-07-28`, whatever its own words bear, is
refused as a method the revision has not, 404 with `-32601`, and the
error names the versions that are served (`data.supported`): a client of
an earlier revision that sends the new header sends this, and the error
may be all it can show whoever set it up. The specification says that on a
server of both kinds an `initialize` selects an earlier revision, and does
not speak of one whose header names this one. To refuse it is the reader's
choice: to answer it as the handshake of an earlier revision would be to
contradict the version it names. `siglake mcp`, which has no header to go
by, refuses one whose
`_meta` names `2026-07-28` with the same error.

The revisions that begin with `initialize` are answered too, a request by
the revision its `MCP-Protocol-Version` names, and as `2025-03-26` where
it names none. **Nothing is kept between requests.** `initialize` is
answered as `siglake mcp` answers it and begins no session: no
`Mcp-Session-Id` is given, and one that is sent is not read. A request is
answered whether or not `initialize` came before it, so a client need not
have the same reader, or the same process of it, answer two of its
requests. `GET`, which those revisions have for a stream the server would
open, and `DELETE`, which ends a session, are 405. Messages several
together, which revision `2025-03-26` has a server take, are taken where
the header names that revision or is not there, and none of them bears
in its `_meta` what a request of `2026-07-28` does (its version, or what
its client can do): eight at the most, answered one after another in the
order they came, their answers together. Each call among them holds its
answer until the last is made,
so such a request needs as many of the answers a reader holds at once
([below](#what-a-call-may-take)) as it has calls: a call that finds the
calls before it in its own request holding them all is told so at once,
as a failure of kind `request`, and is not asked again. Anywhere else a
request holds one message.

An id is text or a whole number, and is said back as it was written,
however long and however written (`1.0` and `1e2` are whole). A number
with a fraction is no id, and what bears it no request: 400 with
`-32600` and no id. So it is from `siglake mcp`.

| what was sent | status |
|---|---|
| a request that is answered; a call whose tool failed (`isError`) | 200 |
| a request refused by the protocol with an error the specification names no status for: a tool that is not there or arguments that are no object (`-32602`), a resource that is not there, and the like | 200, the error its body |
| a notification; an answer posted by a client of an earlier revision | 202, no body |
| what is not JSON (`-32700`); what is no message, an id that is neither text nor a whole number among it (`-32600`); several messages where one may come (`-32600`); in revision `2026-07-28`, an answer posted (`-32600`) | 400 |
| a header that is missing or says what the request does not (`-32020`); a version that is not served (`-32022`); in revision `2026-07-28`, a request without what each request bears in its own words (`-32602`) | 400 |
| no token, or one the reader does not know | 401 |
| a token that may ask of no workspace; an `Origin` the reader was not told of, whatever the method | 403 |
| a method the server has not, in revision `2026-07-28` (`-32601`), `initialize` among them | 404; 200 in the earlier revisions |
| any method but `POST` | 405 |
| a message of more bytes than a question may be (`--max-question-bytes`) and 16 KiB together | 413, with the reader's own error of kind `size` and none of the protocol's |

The 16 KiB are for the protocol's words about a question. So a question that
is itself longer than `--max-question-bytes`, in a message that is not longer
than both, is no 413: the call is answered 200 as one that failed (`isError`),
with `kind` `size`.

A request is judged in this order: its `Origin`, its method, its token,
its length, and then its words. The token is judged before any of the
body has come.

The statuses for a header, a version, a request without what each bears,
an unknown method, an `Origin` and a notification are the
specification's. For any other error of the protocol it names no status,
and the reader's choice is in the table: 200 for an error that answers a
request, 400 for what is no message. It names 400 with `-32021` for a
request that needs something its client did not say it can do, which is
not the same as a request that does not say what its client can do at
all (the `-32602` above): the reader needs nothing of its client, and
never says `-32021`.

Not judged: `Content-Type` and `Accept`. The specification binds the
client in what it sends there; the reader reads neither, takes a body as
JSON whatever it is called, and answers `application/json` whatever was
asked for. Nor `Mcp-Session-Id`, nor any `Mcp-Param-` header.

**A call is ended by closing its connection**, or over HTTP/2 by
resetting its stream: the question ends, and its place is free, within
the time a question whose asker has gone is ended in. What still reads
for it has no turn at the scans' room or at a table's rate from the
moment the connection says so, wherever its answer was being read
([running.md](running.md#a-question-that-is-gone)). That holds while
the call waits to ask a busy reader again as well. `notifications/cancelled`
is taken and does nothing, since nothing is kept by which one request
could name another. The earlier revisions say that a connection that
closes is not by itself a cancel; here it is, and an answer whose asker
has gone is not worked out.

### What a call may take

| | unless said | a call may ask up to | set by |
|---|---|---|---|
| rows | 100 | 10,000 | `--mcp-max-rows` |
| bytes of rows | 32,768 | 1,048,576 | `--mcp-max-bytes` |
| seconds | 30 | 300 | the reader's `--max-seconds` |

These are `siglake query`'s flags; what a call takes unless it says is
not set here, and is no more than the most. A reader started with
`--max-seconds 0` lets a call ask for 300 seconds. A message may be as
long as a question may be (`--max-question-bytes`) and 16 KiB more, for
the protocol's own words around the SQL.

A call is told that its time is over when a question at `/api/v1/sql`
is, within a tenth of a second of it, whatever the threads questions are
answered on are doing: its time is kept where requests are taken. (The
making of a plan ends then between two of its steps, and a step that is
long goes on to its end, on one processor.) That is so of each call of a
request that holds several: each
is asked, and what the reader first says of it is read, where requests are
taken, and the message after it is begun there; and their answers wait no
more than a tenth of a second for those threads before they are put
together where requests are taken.

A call that finds every place taken asks again as `siglake mcp` does,
twice, each time after the second the reader tells it to wait
(`Retry-After: 1`), and is then a failure of kind `busy`: so it may be
two seconds and more before a call says so.

**What an answer holds.** An answer is made whole before it is sent, and
has its rows twice, as text and as structured content. The bytes a call
asks for are counted of the rows as the structured content writes them.
The text is that JSON inside a JSON string, where each quote and each
backslash is written twice, the quotes around each text among them: so
an answer as sent is its rows between 2.0 and 3.0 times over, 2.0 where
they are numbers or long plain texts and toward 3.0 where they are many
short texts or texts full of quotes and backslashes, with the names of
its columns and less than a KiB of the protocol's around them. One that
holds the most bytes of rows a call may ask for, 1 MiB, was 2.0 MiB as
sent of rows of one long plain text and 3.0 MiB of rows that are quotes
throughout (measured).

While it is made the reader holds more than it sends: the rows as lines,
the two copies of them, and the answer written out and copied once into
its message, which by the code is four times the rows of plain text at
one moment and six times rows that are escaped throughout. A reader
asked once for each held 7 MiB more at the most while it answered the
first and 14 MiB more for the second (measured as the most resident
memory it had, over what it held before, on a reader started for it);
asked twenty times over, 11 and 31 MiB more, since a reader keeps for a
time what it has held. Messages several together hold their answers
until the last is made: eight such calls in one request were 16.0 and
24.0 MiB as sent, and the reader held about 60 and 80 MiB more while it
answered them, and up to 130 MiB more asked twenty times over.

What the question itself holds is beside this and is the question's: a
call that takes 1 MiB of a question of ten thousand such rows has the
reader read a record batch of them, as an asker at `/api/v1/sql` has, and
the reader held 27 and 53 MiB more for it, about what it held for the
question asked there with every row taken. Of that the tool reads what
it is given 64 KiB at a time.

**How many answers are held.** As many answers may be held for their
askers as the reader answers questions at once (`--max-questions`, 64 on
16 processors; on a reader told of no most of questions, four a
processor). What is counted is exact: a call that has asked the reader
anything, from when it first asks until the last piece of its answer has
been handed to its connection or the answer is let go of. Not counted:
what a connection holds of an answer that has been handed to it and is
not yet sent (up to 0.4 MiB a connection over HTTP/1.1), and the answers
that ask the reader nothing (`tools/list`, the guide, `ping`, a
refusal). Those are not always short: an id is said back as it was
written, so the answer to a request whose id is as long as a body may be
is as long. Such an answer is held as any reply the reader sends whole
is, until its connection has taken it, and is no longer than a body may
be (`--max-question-bytes` and 16 KiB) and the guide after it. A call
beyond the most is told `busy` without the reader
being asked: in a question's words, or, on a reader that has no most of
questions and so turns none away, in words of its own that say what it
holds no more of. That is 192 MiB of answers at the most where every
call asks for the most bytes of rows that are escaped throughout, 128 MiB
of plain text, and more while they are made: with 64 askers each asking
for the most bytes of plain text as fast as it was answered, a reader on
16 processors held 0.45 GiB at the most where it holds 0.15 GiB at rest
(measured). These bytes are in the memory the reader holds, which its
marks watch (`--memory-high-mib`, `--memory-full-mib`), and in no
question's count; `--mcp-max-bytes` and `--max-questions` bound them.

**An answer that is not taken.** A call's answer of which its asker
takes no piece for 30 seconds is let go of, and so is one its asker has
not taken whole 30 seconds after its question's time was to be over (30
seconds after it was made, where it asked no question): an asker that
takes it a little at a time has as long as one has for a reply sent in
parts at `/api/v1/sql`, and holds an answer no longer. Over HTTP/1.1 its
connection is then closed. Over HTTP/2 the answer ends short and is
counted among the connection's untaken replies, for which the connection
is closed when it carries nothing else or too many of them. The answers
that ask the reader nothing are not watched so: they are in no count and
stay with their connections, as a reply sent whole at the reader's other
addresses does.

**What a call costs.** More than the question it asks: the rows are
read as JSON and written as JSON twice, four to five thousandths of a
second of a processor beyond the question's own for an answer of the
most bytes. The threads that take requests read a request's words, keep
its question's time and answer what asks the reader nothing; the rows of
a call are read and its answer made on the threads questions are
answered on, where the answering goes when the rows begin, and from
where it is taken back when the question's time is over; and an answer
goes to its connection in pieces of 64 KiB, one each time the connection
asks (which over HTTP/1.1 may be twice in a turn of its task). A plan or
a list of tables longer than 64 KiB goes the same way, though the reader
sends it whole: it is read, and a plan written out twice, on the threads
questions are answered on. The answers of a request that holds several
calls, where they are longer than 64 KiB together, are put together
there as well. Neither is a question, and neither waits for those
threads as one does: a tenth of a second after it was given to them it
is taken back, and what is left of it is done where requests are taken.
So what calls are answered does not keep other requests from being taken
while a thread that answers questions is free, and with none free a
call's answer waits a tenth of a second for one and no longer. Measured
on 16 processors
with the askers on the same machine, each asking for the most bytes as
fast as it was answered: 64 askers were answered 2,140 calls a second
with 12.0 processors busy in the reader, where the same question asked
at `/api/v1/sql` was answered 5,020 times a second with 5.5. Beside the
calls a request for `/readyz` was answered in 0.8 ms at the median and
`select 1` in 1.8 ms; beside the questions, in 0.2 ms and 0.6 ms; with
nothing else asked, in 0.05 ms and 0.16 ms. Beside 64 askers each
calling `explain_query` for a short question whose plan is 1 MiB, about
1,850 calls a second, they were answered in 0.7 ms and 1.7 ms.

What does keep a request waiting is a long question, here as at the
reader's other addresses: a request's words are read where requests are
taken, and on a reader with tokens its SQL is read there for the
workspaces it names. With 64 askers each sending a question of 1 MiB
whose plan is as long, `/readyz` was answered in 7.5 ms at the median
beside calls of `explain_query`, and in 44 ms beside the same question
asked at `/api/v1/explain` (measured the same way).

### What to watch

`/metrics` counts the requests that reached the protocol by era
(`modern` for revision `2026-07-28`, `legacy` for the others), method and
outcome, and those turned away before that by why:

```
siglake_query_mcp_requests{era="legacy",method="tools/call",outcome="ok"} 41
siglake_query_mcp_requests{era="legacy",method="tools/call",outcome="tool_error"} 3
siglake_query_mcp_refused{why="token"} 2
siglake_query_mcp_answers_on_their_way 0
siglake_query_mcp_answers_on_their_way_limit 64
```

`answers_on_their_way` is the calls that have asked the reader anything
and whose answers have not yet been handed whole to their connections:
not what a connection has still to send, and not the answers that asked
the reader nothing. A reader that is never asked at `/mcp` has ten of
these lines in each scrape, all zeros but the limit.

`outcome` is `ok`, `tool_error` (a call's result that says it failed),
`error` (an error of the protocol) or `accepted` (nothing to answer). A
method the server does not have is counted as `other` and a notification
as `notification`, whatever it names; `why` is `method`, `origin`,
`token`, `size`, `body`, `parse`, `batch` or `header`. Every name in these
lines is the reader's own, and none is of a workspace, a table or an
asker: they are in a scrape that bears no token. The calls themselves are
in the reader's counts of questions.

### What it has been asked by

`curl`, over HTTP/1.1 and over HTTP/2, in revision `2026-07-28`
and in `2025-11-25`: each status in the table above, the tools and the
guide, a reader with tokens and one without, one told of an origin and
one told not to answer the protocol. A call whose connection is closed
under it, and one whose stream is reset beside another call on the same
connection: the question is ended and its place free, read from the
reader's own counts, and the other call goes on. A call that waits to
ask a busy reader again and whose asker goes: it asks no more. A call
that finds every place taken: told `busy` after two seconds. A `GET` and
a `DELETE` from a page the reader was not told of: 403. A request with
no token, none of whose body had come: 401. Two calls together at a
reader that holds one answer at once: the second told so at once.

Not asked from outside: a call whose time is over while every thread
questions are answered on is taken. Questions give their threads back
many times a second, so nothing asked of a reader takes them all; tests
inside the reader take them and hold what is said above.

The official Python SDK's client, `mcp` 2.3.0, over Streamable HTTP with
the token in a header, in each mode it has: begun with `initialize` it
spoke revision `2025-11-25`; told the later revision it spoke
`2026-07-28`; left to find out, it spoke `2026-07-28`. In each it listed
the tools and called every one, was told of a question that is wrong and
of a table its token is not for as the call's failing result, read the
guide whole, and was refused a tool that is not there. Without a token it
was answered nothing.

No agent's host has asked it: the command below for Claude Code is
written from its documentation and has not been run.

### What it does not do

No OAuth, and no word of where a token is to be had. No stream of events,
so no notifications from the server, no subscriptions to a resource and no
progress. No tasks and no prompts. No requests from the server to its
client (sampling, elicitation, roots). No headers for a page of an origin
the reader was not told of (`--allow`). The transport of revision
`2024-11-05`, with its two addresses, is not served; that revision's
messages are answered when they are posted here.

## Adding it to a host

**A host that reaches a server by its address** is given the reader's,
ending in `/mcp`, and a header with a token that may ask. For Claude Code
([its documentation](https://code.claude.com/docs/en/mcp)):

```sh
claude mcp add --transport http siglake https://ask.example.com/mcp \
  --header "Authorization: Bearer your-token"
```

Any host that takes an address and a header for a server over HTTP is set
the same way. The token is then in the host's settings, where a profile
would have kept it out of them: give such a host a token of its own, for
the workspaces its agent is to ask of and no more
([running.md](running.md#tokens)).

**A host that starts a program** is given `siglake`. On a developer's machine the
client alone is enough, a few megabytes for Linux or macOS
([cli.md](cli.md) says how it is had); where the full program is
installed, its `siglake mcp` is the same server.

Keep the reader's address and token in a profile first, so that neither
host's settings hold a token:

```sh
siglake profile set work --endpoint https://ask.example.com --token-stdin < token.txt
siglake status --profile work
```

**Claude Code** ([its documentation](https://code.claude.com/docs/en/mcp)):

```sh
claude mcp add --transport stdio siglake -- siglake mcp --profile work
claude mcp get siglake
```

`--scope user` keeps it for every project and `--scope project` writes it to
the project's `.mcp.json` for the team. In that file, or for any host that
reads an `mcpServers` block (Claude Desktop's `claude_desktop_config.json`
among them), the same is:

```json
{
  "mcpServers": {
    "siglake": {
      "command": "siglake",
      "args": ["mcp", "--profile", "work"]
    }
  }
}
```

**Codex** ([its documentation](https://developers.openai.com/codex/mcp)):
`codex mcp add siglake -- siglake mcp --profile work`, or in
`~/.codex/config.toml`:

```toml
[mcp_servers.siglake]
command = "siglake"
args = ["mcp", "--profile", "work"]
```

Where a profile does not suit, the address and the token are the
environment's, which every host above can set for a server it starts:
`SIGLAKE_ENDPOINT` and `SIGLAKE_TOKEN`. `--token-stdin` is refused here:
standard input is the protocol's.

To hold an agent to less than the defaults, say so where the server is
started: `siglake mcp --profile work --max-rows 1000 --max-bytes 65536
--max-seconds 60`.

The configurations above are written from each host's own documentation.
What has been run against the server is named under
[The protocol](#the-protocol): of the hosts, Claude Code's two commands
that start the program. The command that gives Claude Code the reader's
address has not been run; what has asked the reader over HTTP is under
[What it has been asked by](#what-it-has-been-asked-by).
