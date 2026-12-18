# The MCP server

`siglake mcp` is a [Model Context Protocol](https://modelcontextprotocol.io)
server on standard input and output: an agent's host starts it, and the
agent asks a reader ([docs/sql-endpoint.md](sql-endpoint.md)) through four
tools. It only reads. It is a command of the same program as the
command-line client ([docs/cli.md](cli.md)), of the full `siglake` and of
the client alone, which is all an agent's machine needs, and finds its
reader and its token the same way.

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

## Adding it to a host

The program a host starts is `siglake`. On a developer's machine the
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
[The protocol](#the-protocol): of the hosts, Claude Code's two commands.
