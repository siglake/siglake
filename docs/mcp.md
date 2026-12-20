# The MCP server

`siglake mcp` is a [Model Context Protocol](https://modelcontextprotocol.io)
server on standard input and output: an agent's host starts it, and the
agent asks a reader ([docs/sql-endpoint.md](sql-endpoint.md)) through four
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

`list_tables`, `describe_table` and `explain_query` take no limits of their
own: each is cut at the most bytes a call may ask for (`--max-bytes`) and
says so in `truncated`, and is given the seconds a question has unless said.
A plan is read as far as those bytes. The reader's list of tables is read
whole before it is cut, 64 MiB of it at the most.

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
have been asked again `--retry` times before they are said. A failed call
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

A call of a tool is the question it would be had its asker sent it to
`/api/v1/sql`, `/api/v1/explain` or `/api/v1/tables` with the same header:
the reader gives the request to itself with the header as it came, and
nothing else says who asks. So a token is held to its workspaces in a
call as in a question, a call takes one of the reader's places
(`--max-questions`), runs as long as a question may, holds memory as a
question does, and is counted as one (`siglake_query_questions` and the
rest). No other address of the reader is asked on a tool's behalf.

There is no OAuth: nothing is served under `/.well-known/`, and a 401
says no more than `Bearer`. A host that reaches a server only through an
authorization server is not served by this.

A request that names an `Origin`, as a browser does for a page, is
refused (403) unless the reader was told of that origin
(`--mcp-origin https://app.example.com`, which may be given more than
once). A request that names none is answered: an agent's client names
none. No header is sent that lets a page read an answer across origins.
It is the `Origin` that is held to this and not the request's `Host`: a
name made to lead to the reader's address has the reader's address as its
host too.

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
method the server has not is 404 with `-32601`. A notification is asked
for its version's header and no other; where it names its method in
`Mcp-Method` the two are held to each other. `Mcp-Param-` headers are not
read: no tool here asks for one.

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
the header names that revision or is not there: eight at the most,
answered one after another in the order they came, their answers
together. Anywhere else a request holds one message.

| what was sent | status |
|---|---|
| a request that is answered; a call whose tool failed (`isError`) | 200 |
| a request refused by the protocol with an error the specification names no status for (`-32602` and the like) | 200, the error its body |
| a notification; an answer posted by a client of an earlier revision | 202, no body |
| what is not JSON (`-32700`); what is no message (`-32600`); several messages where one may come (`-32600`); in revision `2026-07-28`, an answer posted (`-32600`) | 400 |
| a header that is missing or says what the request does not (`-32020`); a version that is not served (`-32022`) | 400 |
| no token, or one the reader does not know | 401 |
| a token that may ask of no workspace; an `Origin` the reader was not told of | 403 |
| a method the server has not, in revision `2026-07-28` (`-32601`) | 404; 200 in the earlier revisions |
| any method but `POST` | 405 |
| a message longer than a question may be (`--max-question-bytes`) and 16 KiB | 413 |

The statuses for a header, a version, an unknown method and a
notification are the specification's. On the status of any other error of
the protocol it is silent, and the reader's choice is in the table: 200
for an error that answers a request, 400 for what is no message.

**A call is ended by closing its connection**, or over HTTP/2 by
resetting its stream: the question ends, and its place is free, within
the time a question whose asker has gone is ended in. That holds while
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

A call that finds every place taken asks again as `siglake mcp` does,
twice, each time after the second the reader tells it to wait
(`Retry-After: 1`), and is then a failure of kind `busy`: so it may be
two seconds and more before a call says so.

An answer is made whole before it is sent, and is the rows twice over,
as text and as structured content: one that holds the most bytes of rows
a call may ask for, 1 MiB, is 2.0 MiB as sent. As many answers may be on
their way to their askers as the reader answers questions at once
(`--max-questions`, 64 on 16 processors): a call beyond that is told
`busy` in a question's words, without the reader being asked. That is
128 MiB of answers at the most where every call asks for the most bytes
a call may, and more while they are made: with 64 askers each asking for
the most as fast as it was answered, a reader on 16 processors held
0.5 GiB at the most where it holds 0.15 GiB at rest (measured). These
bytes are in the memory the reader holds, which its marks watch
(`--memory-high-mib`, `--memory-full-mib`), and in no question's count;
`--mcp-max-bytes` and `--max-questions` bound them. An answer of which
its asker takes no part for 30 seconds is let go of and its connection
closed, as a reply sent in parts is when its asker stops taking it.

A call costs the reader more than the question it asks: the rows are
read as JSON and written as JSON twice, about four thousandths of a
second of a processor beyond the question's own for an answer of the
most bytes. Past its token and its size a request is answered on the
threads questions are answered on, and an answer goes to its connection
a piece at a time, so that calls do not keep other requests from being
taken. Measured on 16 processors with the askers on the same machine,
each asking for the most bytes as fast as it was answered: 64 askers were
answered 2,190 calls a second with 11.7 processors busy in the reader,
where the same question asked at `/api/v1/sql` was answered 5,050 times a
second with 5.7. Beside the calls a request for `/readyz` was answered in
0.7 ms at the median and `select 1` in 1.5 ms; beside the questions, in
0.2 ms and 0.6 ms; with nothing else asked, in 0.05 ms and 0.16 ms.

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

`outcome` is `ok`, `tool_error` (a call's result that says it failed),
`error` (an error of the protocol) or `accepted` (nothing to answer). A
method the server does not have is counted as `other` and a notification
as `notification`, whatever it names; `why` is `method`, `origin`,
`token`, `size`, `body`, `parse`, `batch` or `header`. Every name in these
lines is the reader's own, and none is of a workspace, a table or an
asker: they are in a scrape that bears no token. The calls themselves are
in the reader's counts of questions.

### What it has been asked by

`curl` 8.21.0, over HTTP/1.1 and over HTTP/2, in revision `2026-07-28`
and in `2025-11-25`: each status in the table above, the tools and the
guide, a reader with tokens and one without, one told of an origin and
one told not to answer the protocol. A call whose connection is closed
under it, and one whose stream is reset beside another call on the same
connection: the question is ended and its place free, read from the
reader's own counts, and the other call goes on. A call that waits to
ask a busy reader again and whose asker goes: it asks no more. A call
that finds every place taken: told `busy` after two seconds.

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
client (sampling, elicitation, roots). No headers for a page of another
origin. The transport of revision `2024-11-05`, with its two addresses,
is not served; that revision's messages are answered when they are posted
here.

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
