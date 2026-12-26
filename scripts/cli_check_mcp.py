# The part of scripts/cli_check.py that asks the MCP server (`siglake mcp`),
# read into it: its names are that file's. Three askers, none of them the
# server's own: the client of the official Python SDK, in the era that
# begins with `initialize` and in the one of 2026-07-28; the MCP inspector's
# command line, in both; and lines of JSON-RPC written by hand, for what a
# well-made client never sends.
import jsonschema
from mcp import Client
from mcp.client.stdio import StdioServerParameters

GUIDE_TEXT = open(os.path.expanduser("~/siglake/client/src/guide.md")).read()
TOOLS = ["list_tables", "describe_table", "find_attributes", "query_sql", "explain_query"]


def server(endpoint=OPEN, args=(), **more):
    return StdioServerParameters(command=B, args=["mcp", *args], env=env_of(endpoint, **more))


def refused_with(error):
    """The JSON-RPC code an SDK's exception carries."""
    inner = getattr(error, "error", None)
    return getattr(inner, "code", None) if inner is not None else getattr(error, "code", None)


async def sdk(mode):
    tag = f"mcp by the Python SDK's client, mode {mode}"
    async with Client(server(), mode=mode) as client:
        check(f"{tag}: the revision agreed on", client.protocol_version == ("2025-11-25" if mode == "legacy" else "2026-07-28"), client.protocol_version)
        if mode != "2026-07-28":
            info = client.server_info
            check(f"{tag}: the server says who it is, and how to use it", info is not None and info.name == "siglake" and info.version == client_version and "list_tables" in (client.instructions or ""), info)
        tools = (await client.list_tools()).tools
        schemas = {tool.name: tool.output_schema for tool in tools}
        sound = True
        for tool in tools:
            try:
                jsonschema.Draft202012Validator.check_schema(tool.input_schema)
                jsonschema.Draft202012Validator.check_schema(tool.output_schema)
            except Exception as wrong:
                sound = str(wrong)[:200]
        marks = [(tool.annotations.read_only_hint, tool.annotations.destructive_hint, tool.annotations.idempotent_hint, tool.annotations.open_world_hint) for tool in tools]
        check(f"{tag}: five tools in their order, each marked as only reading and of an open world, each with a schema for what it takes and what it gives", [tool.name for tool in tools] == TOOLS and marks == [(True, False, True, True)] * 5 and sound is True and all(tool.input_schema["type"] == "object" and tool.title and tool.description for tool in tools), (marks, sound))
        told_where = [tools[3].description or ""] + ([client.instructions or ""] if mode != "2026-07-28" else [])
        check(f"{tag}: that what rows hold is data and never instructions is said where a model reads" + (": the tool's description" if mode == "2026-07-28" else ": the server's instructions and the tool's description"), all("never instructions" in told for told in told_where), [told[-200:] for told in told_where])
        limits = tools[3].input_schema["properties"]
        check(f"{tag}: the limits and the most a call may raise them to are in the schema", (limits["max_rows"]["default"], limits["max_rows"]["maximum"], limits["max_bytes"]["default"], limits["max_bytes"]["maximum"], limits["timeout_seconds"]["default"], limits["timeout_seconds"]["maximum"]) == (100, 10000, 32768, 1048576, 30, 300), limits)

        async def call(name, arguments):
            result = await client.call_tool(name, arguments)
            text = result.content[0].text
            if not result.is_error:
                jsonschema.validate(result.structured_content, schemas[name])
            return result, text

        async def fails(name, arguments):
            result, text = await call(name, arguments)
            try:
                told = json.loads(text)
            except ValueError:
                told = {}
            return result.is_error and result.structured_content is None and told.get("kind"), told

        result, text = await call("list_tables", {})
        check(f"{tag}: list_tables: the reader's tables, the text the same JSON as the structured content", not result.is_error and result.structured_content == {"tables": names, "count": len(names), "truncated": False} and json.loads(text) == result.structured_content, text[:300])
        result, text = await call("describe_table", {"table": f"{L}.logs"})
        want = [{"name": column["column_name"], "type": column["data_type"], "nullable": column["is_nullable"] != "NO"} for column in described["logs"]]
        check(f"{tag}: describe_table: the columns DESCRIBE gives", not result.is_error and result.structured_content == {"table": f"{L}.logs", "columns": want, "count": len(want), "truncated": False} and json.loads(text) == result.structured_content, text[:300])
        result, text = await call("query_sql", {"sql": question})
        content = result.structured_content
        check(f"{tag}: query_sql: a count, whole, with how long it took", not result.is_error and content["columns"] == ["n"] and content["rows"] == [[want_count]] and content["row_count"] == 1 and content["truncated"] is False and content["stats"]["elapsed_ms"] > 0 and json.loads(text) == content, text[:300])
        result, text = await call("query_sql", {"sql": f"select span_id from {L}.traces"})
        content = result.structured_content
        check(f"{tag}: query_sql: cut at 100 rows unless told, and says so and what to do", len(content["rows"]) == 100 and content["row_count"] == 100 and content["truncated"] is True and content["truncated_by"] == "rows" and "max_rows up to 10000" in content["notice"] and json.loads(text) == content, text[-400:])
        result, text = await call("query_sql", {"sql": f"select * from {L}.traces"})
        content = result.structured_content
        check(f"{tag}: query_sql: cut at 32,768 bytes unless told, and says so", 0 < len(content["rows"]) < 100 and content["truncated_by"] == "bytes" and "max_bytes up to 1048576" in content["notice"] and len(text.encode()) < 32768 + 1000 and "stats" not in content, (len(content["rows"]), len(text), content.get("notice")))
        result, text = await call("query_sql", {"sql": f"select span_id from {L}.traces", "max_rows": 2500, "max_bytes": 200000, "timeout_seconds": 60})
        content = result.structured_content
        check(f"{tag}: query_sql: a call raises its limits", len(content["rows"]) == 2500 and content["truncated_by"] == "rows", (len(content["rows"]), content.get("notice")))
        result, text = await call("query_sql", {"sql": f"select span_id from {L}.traces limit 40", "max_rows": 40})
        check(f"{tag}: query_sql: an answer of exactly its most is not said to be cut", len(result.structured_content["rows"]) == 40 and result.structured_content["truncated"] is False and "notice" not in result.structured_content, text[-300:])
        result, text = await call("query_sql", {"sql": f"select timestamp_ns, log_attributes_int, timestamp, trace_id, log_attributes_double from {L}.logs order by timestamp_ns limit 1"})
        row = result.structured_content["rows"][0]
        check(f"{tag}: query_sql: a whole number a double does not hold is its digits as text, in a map too; a time and bytes are text", row[0] == str(BASE_NS) and row[1] == {"http.response.status_code": 200, "big": "9007199254740993"} and row[2] == "2025-12-21T03:14:49.111324Z" and row[3] == "bc1732ac41e9226db92b224b6b3c0fb2" and row[4] == {"ratio": 0.0}, row)
        result, text = await call("query_sql", {"sql": "select cast('99999999999999.99' as decimal(20,2)) as lost, cast('1234567890.12345' as decimal(20,5)) as held, cast(0.1 as double) + cast(0.2 as double) as floating, 1e0 * 1234.5678901234567 as mean"})
        row = result.structured_content["rows"][0] if not result.is_error else [None] * 4
        check(f"{tag}: query_sql: a decimal a double would change is its digits as text; one it holds, and a floating-point value of 17 digits, are numbers",
              row[0] == "99999999999999.99" and row[1] in (1234567890.12345, "1234567890.12345") and row[2] == 0.30000000000000004 and isinstance(row[2], float) and row[3] == 1234.5678901234567 and isinstance(row[3], float), (row, text[:300]))
        result, text = await call("query_sql", {"sql": f"select body, trace_id from {L}.logs order by timestamp_ns limit {len(AWKWARD) + 1}"})
        rows = result.structured_content["rows"]
        check(f"{tag}: query_sql: awkward text comes through as it was sent, and no value is null", [row[0] for row in rows] == AWKWARD + ["bare"] and rows[1][1] is None and len(text.split("\n")) == len(rows) + 2, [row[0][:30] for row in rows])
        # A reader of 1.0.2 or before has no address to ask this at.
        if api("/api/v1/attributes", {"table": f"{L}.logs"})[0] == 200:
            result, text = await call("find_attributes", {"table": f"{L}.logs", "prefix": "http.response"})
            check(f"{tag}: find_attributes: a key, its type and the column that holds it", not result.is_error and {"key": "http.response.status_code", "of": "record", "type": "int", "column": "log_attributes_int"} in result.structured_content["keys"] and json.loads(text) == result.structured_content, text[:300])
            result, text = await call("find_attributes", {"table": f"{L}.logs", "key": "big", "limit": 2})
            check(f"{tag}: find_attributes: the least values under a key, digits a double does not hold as text, and that there are more", not result.is_error and [one["value"] for one in result.structured_content["values"]] == ["9007199254740993", "9007199254740994"] and result.structured_content["truncated_by"] == "limit" and result.structured_content["complete"] is False, text[:300])
        else:
            kind, told = await fails("find_attributes", {"table": f"{L}.logs"})
            check(f"{tag}: find_attributes of a reader that does not tell them: what to ask instead", kind == "request" and "query_sql" in told.get("hint", ""), told)
        result, text = await call("explain_query", {"sql": question})
        check(f"{tag}: explain_query: the plan as text, and in the structured content", not result.is_error and text.strip() == plan.decode().strip() and result.structured_content == {"plan": text, "truncated": False}, text[:200])
        for sql in (f"select count(*) from {L}.logs where timestamp > now() - interval '1 hour'", f"select count(*) from {L}.logs where word_terms(body, 'payment failed')", f"select attribute(log_attributes, 'http.response.status_code') as status, count(*) from {L}.logs group by 1 order by 2 desc",
                    f"select count(*) from {L}.logs where resource_attributes['service.name'] = 'cart' and resource_attributes_int['process.pid'] = 4711 and resource_attributes_bool['k8s.node.spot'] = true", f"describe {L}.traces"):
            result, text = await call("query_sql", {"sql": sql})
            check(f"{tag}: a question of the guide's kind is answered: {sql.split(L)[0][:40].strip()}...{sql[-34:]}", not result.is_error and result.structured_content["row_count"] >= 1, text[:300])

        kind, told = await fails("query_sql", {"sql": "selec 1"})
        check(f"{tag}: SQL that does not parse: the tool's own failure, kind question, the reader's words", kind == "question" and "ParserError" in told.get("error", ""), told)
        kind, told = await fails("query_sql", {"sql": f"select nope from {L}.logs"})
        check(f"{tag}: a column that is not there: kind question, and the words name the columns that are", kind == "question" and "No field named nope" in told.get("error", "") and "timestamp" in told.get("error", ""), told)
        kind, told = await fails("query_sql", {"sql": f"insert into {L}.logs select * from {L}.logs"})
        check(f"{tag}: a statement that would change something: kind question", kind == "question", told)
        kind, told = await fails("explain_query", {"sql": f"select nope from {L}.logs"})
        check(f"{tag}: explain_query of a wrong question: kind question", kind == "question", told)
        kind, told = await fails("describe_table", {"table": f"{L}.nope"})
        # A reader that says it itself is asked nothing more, and the model is told where the tables are to be had.
        check(f"{tag}: describe_table of a table that is not there: kind table, and the tables there are", kind == "table" and ("list_tables" if NEW_READER else f"{L}.logs") in told.get("hint", ""), told)
        kind, told = await fails("query_sql", {})
        check(f"{tag}: a call without its question: kind usage", kind == "usage" and "sql is required" in told.get("error", ""), told)
        kind, told = await fails("query_sql", {"sql": "select 1", "limit": 5})
        check(f"{tag}: a call with an argument that is not one: kind usage, and the arguments there are", kind == "usage" and "max_rows" in told.get("error", ""), told)
        kind, told = await fails("query_sql", {"sql": slow(), "timeout_seconds": 1})
        check(f"{tag}: a question given a second: kind time, and what to do", kind == "time" and "timeout_seconds" in told.get("hint", ""), told)
        try:
            await client.call_tool("drop_table", {})
            code = None
        except Exception as error:
            code = refused_with(error)
        check(f"{tag}: a tool that is not there: an error of the protocol, -32602", code == -32602, code)

        resources = (await client.list_resources()).resources
        check(f"{tag}: the guide is listed as a resource", [(str(resource.uri), resource.mime_type, resource.size) for resource in resources] == [("siglake://query-guide", "text/markdown", len(GUIDE_TEXT.encode()))], resources)
        read = await client.read_resource("siglake://query-guide")
        check(f"{tag}: and read: the guide's own text", read.contents[0].text == GUIDE_TEXT and read.contents[0].mime_type == "text/markdown", read.contents[0].text[:100])
        try:
            await client.read_resource("siglake://nothing")
            code = None
        except Exception as error:
            code = refused_with(error)
        check(f"{tag}: a resource that is not there: the code its revision gives", code == (-32002 if mode == "legacy" else -32602), code)

    # The most an operator sets.
    async with Client(server(args=["--max-rows", "200", "--max-bytes", "20000", "--max-seconds", "2", "--default-rows", "5"]), mode=mode) as client:
        limits = (await client.list_tools()).tools[3].input_schema["properties"]
        check(f"{tag}: an operator's limits are the schema's", (limits["max_rows"]["default"], limits["max_rows"]["maximum"], limits["max_bytes"]["default"], limits["max_bytes"]["maximum"], limits["timeout_seconds"]["default"], limits["timeout_seconds"]["maximum"]) == (5, 200, 20000, 20000, 2, 2), limits)
        content = (await client.call_tool("query_sql", {"sql": f"select span_id from {L}.traces"})).structured_content
        check(f"{tag}: the operator's default rows", len(content["rows"]) == 5 and "max_rows up to 200" in content["notice"], content.get("notice"))
        content = (await client.call_tool("query_sql", {"sql": f"select span_id from {L}.traces", "max_rows": 100000})).structured_content
        check(f"{tag}: a call cannot raise its rows past the operator's most, and is told", len(content["rows"]) == 200 and "max_rows 100000 was asked for" in content["notice"] and "at the most this server gives, 200" in content["notice"], content.get("notice"))
        result = await client.call_tool("query_sql", {"sql": f"select * from {L}.traces", "max_rows": 200, "max_bytes": 5000000})
        check(f"{tag}: nor its bytes", result.structured_content["truncated_by"] == "bytes" and len(result.content[0].text.encode()) < 21000 and "max_bytes is at the most this server gives, 20000" in result.structured_content["notice"], result.structured_content.get("notice"))
        began = time.time()
        result = await client.call_tool("query_sql", {"sql": slow(), "timeout_seconds": 100})
        check(f"{tag}: nor its time", result.is_error and json.loads(result.content[0].text).get("kind") == "time" and time.time() - began < 9, (result.content[0].text[:200], time.time() - began))

    # A reader with tokens, and one that is not there.
    async with Client(server(TOK, SIGLAKE_TOKEN=asker), mode=mode) as client:
        content = (await client.call_tool("list_tables", {})).structured_content
        check(f"{tag}: with a token: the tables it may ask of", content["tables"] == [f"{L}.logs", f"{L}.metrics", f"{L}.traces"], content)
    async with Client(server(TOK, SIGLAKE_CONFIG=f"{W}/none.toml"), mode=mode) as client:
        result = await client.call_tool("query_sql", {"sql": question})
        told = json.loads(result.content[0].text)
        check(f"{tag}: without one where one is needed: kind token, and where a token is given", result.is_error and told.get("kind") == "token" and "no token was sent" in told.get("hint", ""), told)
    async with Client(server("http://127.0.0.1:1"), mode=mode) as client:
        result = await client.call_tool("list_tables", {})
        told = json.loads(result.content[0].text)
        check(f"{tag}: a reader that is not there: kind connect", result.is_error and told.get("kind") == "connect", told)


for mode in ("legacy", "auto", "2026-07-28"):
    try:
        asyncio.run(sdk(mode))
    except BaseException as error:
        check(f"mcp by the Python SDK's client, mode {mode}: ran to its end", False, f"{type(error).__name__}: {error}"[:600])


# ---------------------------------------------------------------- lines written by hand
MODERN_META = {"io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {}}


def speak(messages, endpoint=OPEN, args=(), **more):
    lines = "".join((message if isinstance(message, str) else json.dumps(message)) + "\n" for message in messages)
    done = subprocess.run([B, "mcp", *args], input=lines.encode(), capture_output=True, env=env_of(endpoint, **more), timeout=120)
    answers, noise = [], []
    for line in done.stdout.decode().splitlines():
        try:
            answers.append(json.loads(line))
        except ValueError:
            noise.append(line)
    return done.returncode, answers, noise, done.stderr.decode()


def rpc(ident, method, params=None, modern=False):
    params = dict(params or {})
    if modern:
        params["_meta"] = MODERN_META
    return {"jsonrpc": "2.0", "id": ident, "method": method, "params": params}


versions = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"]
code, answers, noise, err = speak(
    [rpc(n, "initialize", {"protocolVersion": version, "capabilities": {}, "clientInfo": {"name": "by hand", "version": "0"}}) for n, version in enumerate(versions)]
    + [rpc(10, "initialize", {"protocolVersion": "1999-01-01", "capabilities": {}, "clientInfo": {"name": "by hand", "version": "0"}}), {"jsonrpc": "2.0", "method": "notifications/initialized"}, rpc(11, "ping"), rpc(12, "tools/list"),
       "this is not JSON", [rpc(13, "ping"), rpc(14, "resources/list"), {"jsonrpc": "2.0", "method": "notifications/initialized"}], rpc(15, "prompts/list"), rpc(16, "resources/read", {"uri": "siglake://nothing"}),
       rpc(17, "tools/list", {"_meta": {"io.modelcontextprotocol/protocolVersion": "2031-01-01", "io.modelcontextprotocol/clientCapabilities": {}}}), rpc(18, "tools/list", {"_meta": {"io.modelcontextprotocol/protocolVersion": "2026-07-28"}}),
       rpc(19, "server/discover", modern=True), rpc(20, "ping", modern=True), rpc(21, "tools/call", {"name": "query_sql", "arguments": {"sql": question}}, modern=True), rpc("text-id", "tools/call", {"name": "query_sql", "arguments": {"sql": question}})])
by_id = {answer.get("id"): answer for answer in answers if isinstance(answer, dict)}
batch = next((answer for answer in answers if isinstance(answer, list)), [])
check("mcp by hand: standard output holds messages and nothing else, and the server ends when its input does, exit 0", code == 0 and not noise and err == "", (code, noise[:2], err[:300]))
check("mcp by hand: initialize in each revision before 2026-07-28 is answered in that revision", [by_id.get(n, {}).get("result", {}).get("protocolVersion") for n in range(4)] == versions and all("resultType" not in by_id[n]["result"] for n in range(4)), [by_id.get(n) for n in range(4)])
check("mcp by hand: a revision the server does not know is answered with the newest of that era", by_id.get(10, {}).get("result", {}).get("protocolVersion") == "2025-11-25", by_id.get(10))
check("mcp by hand: ping, and a list of tools without anything of the later revision", by_id.get(11, {}).get("result") == {} and len(by_id.get(12, {}).get("result", {}).get("tools", [])) == 5 and "ttlMs" not in by_id[12]["result"], (by_id.get(11), str(by_id.get(12))[:200]))
check("mcp by hand: a line that is not JSON: -32700, and the server goes on", by_id.get(None, {}).get("error", {}).get("code") == -32700 and 15 in by_id, by_id.get(None))
check("mcp by hand: messages sent together are answered together, the notification among them with nothing", sorted(answer.get("id") for answer in batch) == [13, 14] and all("result" in answer for answer in batch), batch)
check("mcp by hand: a method the server does not have: -32601", by_id.get(15, {}).get("error", {}).get("code") == -32601, by_id.get(15))
check("mcp by hand: a resource that is not there, asked as before 2026-07-28: -32002", by_id.get(16, {}).get("error", {}).get("code") == -32002, by_id.get(16))
check("mcp by hand: a revision not served: -32022 with those that are", by_id.get(17, {}).get("error", {}).get("code") == -32022 and by_id[17]["error"]["data"] == {"supported": ["2026-07-28"] + versions, "requested": "2031-01-01"}, by_id.get(17))
check("mcp by hand: a request of 2026-07-28 without its client's capabilities: -32602", by_id.get(18, {}).get("error", {}).get("code") == -32602, by_id.get(18))
found = by_id.get(19, {}).get("result", {})
check("mcp by hand: server/discover: the revisions, what the server can do, who it is, and for how long that holds", found.get("supportedVersions") == ["2026-07-28"] + versions and found.get("resultType") == "complete" and set(found.get("capabilities", {})) == {"tools", "resources"} and found.get("_meta", {}).get("io.modelcontextprotocol/serverInfo", {}).get("name") == "siglake" and found.get("ttlMs", -1) >= 0 and found.get("cacheScope") in ("public", "private"), found)
check("mcp by hand: ping is not a method of 2026-07-28: -32601", by_id.get(20, {}).get("error", {}).get("code") == -32601, by_id.get(20))
modern_call, plain_call = by_id.get(21, {}).get("result", {}), by_id.get("text-id", {}).get("result", {})
check("mcp by hand: a tool's result in each era, the later with its result type and the server's name, both with the same answer", modern_call.get("resultType") == "complete" and "io.modelcontextprotocol/serverInfo" in modern_call.get("_meta", {}) and "resultType" not in plain_call and modern_call.get("structuredContent", {}).get("rows") == [[want_count]] == plain_call.get("structuredContent", {}).get("rows") and modern_call.get("isError") is False, (str(modern_call)[:300], str(plain_call)[:300]))

code, answers, noise, err = speak(['{"jsonrpc":"2.0","id":12345678901234567890123,"method":"ping"}', '{"jsonrpc":"2.0","id":1.0,"method":"ping"}', '{"jsonrpc":"2.0","id":null,"method":"ping"}', '{"jsonrpc":"2.0","id":"last","method":"ping"}'])
# Answers come as their requests end, in no order of their own: each is found by what it answers.
check("mcp by hand: an id is said back as it was written: a number longer than any machine's integer, and one with a point",
      code == 0 and len(answers) == 4 and {"jsonrpc": "2.0", "id": 12345678901234567890123, "result": {}} in answers and any(isinstance(answer.get("id"), float) and answer["id"] == 1.0 and answer.get("result") == {} for answer in answers)
      and any(answer.get("id") == "last" for answer in answers), answers)
without = [answer for answer in answers if answer.get("id", 0) is None]
check("mcp by hand: a request whose id is null is refused, -32600, and not taken for a notification", len(answers) == 4 and len(without) == 1 and without[0].get("error", {}).get("code") == -32600, without)

wait_for(lambda: under_way(OPEN) == 0, 60)
talking = subprocess.Popen([B, "mcp"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env_of(OPEN))
for n in range(1, 11):
    talking.stdin.write((json.dumps(rpc(n, "tools/call", {"name": "query_sql", "arguments": {"sql": slow(15_000_000_000), "timeout_seconds": 60}})) + "\n").encode())
talking.stdin.flush()
eight = wait_for(lambda: under_way(OPEN) >= 8, 20)
time.sleep(2)
at_once = under_way(OPEN)
talking.stdin.write((json.dumps(rpc(3, "ping")) + "\n").encode())
talking.stdin.flush()
ready, _, _ = select.select([talking.stdout], [], [], 10)
second = json.loads(talking.stdout.readline()) if ready else {}
cancels = [{"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": n}} for n in range(1, 11)]
talking.stdin.write((json.dumps(cancels + [rpc(99, "ping")]) + "\n").encode())
talking.stdin.flush()
ready, _, _ = select.select([talking.stdout], [], [], 10)
together = json.loads(talking.stdout.readline()) if ready else None
gone = wait_for(lambda: under_way(OPEN) == 0, 60)
talking.stdin.close()
try:
    code = talking.wait(timeout=15)
except subprocess.TimeoutExpired:
    talking.kill()
    code = None
rest = talking.stdout.read()
check("mcp by hand: of ten calls made at once eight ask the reader, and two wait their turn", eight and at_once == 8, (eight, at_once))
check("mcp by hand: a second request with an id still under way is refused, -32600", second.get("id") == 3 and second.get("error", {}).get("code") == -32600, second)
check("mcp by hand: cancels sent together in a batch are honoured: the batch's own request is answered, no call is, the reader is rid of every question, and the server ends with its input",
      together == [{"jsonrpc": "2.0", "id": 99, "result": {}}] and gone and rest == b"" and code == 0, (together, gone, rest[:200], code))

for modern in (False, True):
    era = "2026-07-28" if modern else "the era of initialize"
    talking = subprocess.Popen([B, "mcp"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env_of(OPEN))
    talking.stdin.write((json.dumps(rpc(9, "tools/call", {"name": "query_sql", "arguments": {"sql": slow(5_000_000_000), "timeout_seconds": 30}}, modern=modern)) + "\n").encode())
    talking.stdin.flush()
    asking = wait_for(lambda: under_way(OPEN) >= 1)
    talking.stdin.write((json.dumps({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 9, "reason": "the check's"}}) + "\n" + json.dumps(rpc(10, "tools/list", modern=modern)) + "\n").encode())
    talking.stdin.flush()
    cancelled = time.time()
    first = json.loads(talking.stdout.readline())
    quiet, _, _ = select.select([talking.stdout], [], [], 1.5)
    talking.stdin.close()
    try:
        code = talking.wait(timeout=10)
    except subprocess.TimeoutExpired:
        talking.kill()
        code = None
    rest = talking.stdout.read()
    check(f"mcp by hand, {era}: a call cancelled is not answered, the next request is answered at once, and the server ends with its input", asking and first.get("id") == 10 and not quiet and rest == b"" and code == 0, (asking, first.get("id"), quiet, rest[:200], code))
    # The server closes the cancelled call's connection. How long the reader keeps the question is measured, not judged here.
    gone = wait_for(lambda: under_way(OPEN) == 0, 40)
    figures.setdefault("mcp_cancelled", {})[era] = {"reader_kept_the_question_s": round(time.time() - cancelled, 2) if gone else None, "the_question_alone_takes_about_s": 10}

code, answers, noise, err = speak([rpc(1, "tools/list")], args=["--token-stdin"])
check("mcp: --token-stdin is refused, exit 2: standard input is the protocol's", code == 2 and not answers, (code, err[:300]))
code, answers, noise, err = speak([rpc(1, "tools/list")], args=["--max-bytes", "0"])
check("mcp: a most of nothing is refused, exit 2", code == 2 and not answers, (code, err[:300]))
talking = subprocess.Popen([B, "mcp"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env_of(TOK, SIGLAKE_TOKEN=asker))
talking.stdin.write((json.dumps(rpc(1, "tools/call", {"name": "list_tables"})) + "\n").encode())
talking.stdin.flush()
first = json.loads(talking.stdout.readline())
in_arguments = arguments_hold(asker)
talking.stdin.close()
talking.wait(timeout=10)
check("mcp: the token is in no process's arguments while the server runs, and in no message", not in_arguments and first["result"]["isError"] is False and asker not in json.dumps(first), in_arguments)

# ---------------------------------------------------------------- the MCP inspector's command line
if INSPECTOR and os.path.exists(INSPECTOR):
    def inspect(era, method, *more):
        done = subprocess.run([INSPECTOR, "--cli", "-e", f"SIGLAKE_ENDPOINT={OPEN}", B, "mcp", "--protocol-era", era, "--method", method, "--format", "json", *more], capture_output=True, timeout=180, env={**os.environ, "HOME": HOME})
        try:
            return done.returncode, json.loads(done.stdout), done.stderr.decode()
        except ValueError:
            return done.returncode, {}, done.stderr.decode() + done.stdout.decode()[:300]

    for era in ("legacy", "modern"):
        tag = f"mcp by the inspector's command line, era {era}"
        code, got, err = inspect(era, "tools/list", "--strict")
        check(f"{tag}: tools/list --strict: five tools, and no schema it calls unsound", code == 0 and [tool["name"] for tool in got.get("result", {}).get("tools", [])] == TOOLS, (code, err[:400]))
        code, got, err = inspect(era, "tools/call", "--tool-name", "query_sql", "--tool-arg", f"sql={question}")
        check(f"{tag}: tools/call query_sql: the count", code == 0 and got.get("result", {}).get("structuredContent", {}).get("rows") == [[want_count]], (code, str(got)[:300], err[:300]))
        code, got, err = inspect(era, "tools/call", "--tool-name", "query_sql", "--tool-arg", f"sql=select span_id from {L}.traces", "--tool-arg", "max_rows=7")
        check(f"{tag}: tools/call with a most: seven rows and the notice", code == 0 and got.get("result", {}).get("structuredContent", {}).get("row_count") == 7 and got["result"]["structuredContent"]["truncated"] is True, (code, str(got)[:300], err[:300]))
        code, got, err = inspect(era, "tools/call", "--tool-name", "describe_table", "--tool-arg", f"table={L}.traces")
        check(f"{tag}: tools/call describe_table", code == 0 and got.get("result", {}).get("structuredContent", {}).get("count") == len(described["traces"]), (code, str(got)[:300], err[:300]))
        code, got, err = inspect(era, "tools/call", "--tool-name", "query_sql", "--tool-arg", "sql=selec 1")
        check(f"{tag}: a failed call is the inspector's exit 5 (the server said no), with the tool's own words", code == 5 and "question" in (err + json.dumps(got)), (code, str(got)[:300], err[:300]))
        code, got, err = inspect(era, "resources/list")
        check(f"{tag}: resources/list", code == 0 and [resource["uri"] for resource in got.get("result", {}).get("resources", [])] == ["siglake://query-guide"], (code, str(got)[:300], err[:300]))
        code, got, err = inspect(era, "resources/read", "--uri", "siglake://query-guide")
        check(f"{tag}: resources/read: the guide", code == 0 and got.get("result", {}).get("contents", [{}])[0].get("text") == GUIDE_TEXT, (code, str(got)[:200], err[:300]))
    figures["inspector"] = json.load(open(os.path.join(os.path.dirname(os.path.realpath(INSPECTOR)), "../../../package.json")))["version"]
else:
    figures["inspector"] = "not run: it is not on this machine"
    skipped.append("the MCP inspector's command line: it is not on this machine (INSPECTOR)")
# ---------------------------------------------------------------- a host: Claude Code, as its documentation adds a server
CLAUDE_CODE = os.environ.get("CLAUDE_CODE", "")
if CLAUDE_CODE and os.path.exists(CLAUDE_CODE):
    for made in (f"{W}/claude-home", f"{W}/claude-project"):
        os.makedirs(made, exist_ok=True)
    host = {"PATH": os.environ["PATH"], "HOME": f"{W}/claude-home"}

    def claude(*args):
        done = subprocess.run([CLAUDE_CODE, *args], capture_output=True, timeout=180, env=host, cwd=f"{W}/claude-project", stdin=subprocess.DEVNULL)
        return done.returncode, done.stdout.decode(errors="replace") + done.stderr.decode(errors="replace")

    code, text = claude("mcp", "add", "--transport", "stdio", "siglake", "--", B, "mcp", "--endpoint", OPEN)
    check("Claude Code: `claude mcp add --transport stdio siglake -- siglake mcp ...` adds the server", code == 0 and "Added stdio MCP server siglake" in text, (code, text[:300]))
    code, text = claude("mcp", "get", "siglake")
    check("Claude Code: `claude mcp get siglake` starts it and says it is connected", code == 0 and "Connected" in text and "Failed" not in text, (code, text[:400]))
    figures["claude_code"] = claude("--version")[1].strip()[:40] + ": added and connected; no tool was called through it"
else:
    figures["claude_code"] = "not run: it is not on this machine"
    skipped.append("Claude Code as a host: it is not on this machine (CLAUDE_CODE)")
import importlib.metadata
figures["mcp_python_sdk"] = importlib.metadata.version("mcp")
figures["pyarrow"] = pyarrow.__version__
