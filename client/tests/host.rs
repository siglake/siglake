//! The MCP server as a host has it, a line in and a line out, and what it
//! tells a model.

mod common;

use std::collections::HashSet;
use std::io::Write;
use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use siglake_client::mcp::{Limits, Server};

const WAIT: Duration = Duration::from_secs(20);
const SOON: Duration = Duration::from_secs(5);
const NDJSON: &str = "application/x-ndjson";

fn ping(id: &str) -> String {
    format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"ping\"}}")
}

fn cancel(id: Value) -> Value {
    json!({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": id}})
}

#[test]
fn an_id_is_said_back_as_it_was_written_and_what_is_no_id_is_refused() {
    let mut mcp = Mcp::start("http://127.0.0.1:1", &[]);
    // Whole numbers, one longer than any machine's and two written as few programs write them; texts.
    for id in ["1", "0", "-7", "12345678901234567890123", "1.0", "1e2", "\"abc\"", "\"with a \\\"quote\\\", \\u00e9 and \u{65e5}\u{672c}\"", "\"\""] {
        mcp.say_bytes(ping(id).as_bytes());
        let line = mcp.hear_line(WAIT).expect("an answer");
        assert_eq!(line, format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{}}}}"), "{id}");
    }
    // A failure says the id back the same way.
    mcp.say_bytes(b"{\"jsonrpc\":\"2.0\",\"id\":12345678901234567890123,\"method\":\"no/such\"}");
    let line = mcp.hear_line(WAIT).unwrap();
    assert!(line.starts_with("{\"jsonrpc\":\"2.0\",\"id\":12345678901234567890123,\"error\":{\"code\":-32601,"), "{line}");

    // What is no id, a number with a fraction among them: none of these is a notification, and each is told it is wrong.
    for id in ["null", "true", "[1]", "{\"a\":1}", "1.5", "-0.25", "1e-1"] {
        mcp.say_bytes(ping(id).as_bytes());
        let refused = mcp.hear(WAIT).unwrap_or_else(|| panic!("an id of {id} is answered"));
        assert_eq!((refused["error"]["code"].as_i64(), refused["id"].is_null()), (Some(-32600), true), "{id}: {refused}");
    }
    // A notification, which has no id at all, is not answered; the request after it is.
    mcp.say(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    mcp.say_bytes(ping("\"after\"").as_bytes());
    assert_eq!(mcp.hear(WAIT).unwrap()["id"], "after");
    assert_eq!(mcp.end(WAIT), Some(0));
}

#[test]
fn a_second_request_with_an_id_under_way_is_refused_and_a_cancel_ends_the_first() {
    let fake = Fake::apart(vec![silent()]);
    let mut mcp = Mcp::start(&fake.url(), &[]);
    mcp.say(call(5, "list_tables", json!({})));
    assert!(soon(SOON, || fake.requests().len() == 1), "the call is under way");
    mcp.say_bytes(ping("5").as_bytes());
    let refused = mcp.hear(WAIT).expect("the second is answered");
    assert_eq!((refused["error"]["code"].as_i64(), refused["id"].as_i64()), (Some(-32600), Some(5)), "{refused}");
    assert!(refused["error"]["message"].as_str().unwrap().contains("still under way"), "{refused}");
    // The id is still the first's: a cancel of it closes the first's connection to the reader.
    mcp.say(cancel(json!(5)));
    assert!(fake.closed_soon(1, SOON), "the first call was ended");

    // An id that is text, cancelled by it.
    mcp.say(json!({"jsonrpc": "2.0", "id": "call-1", "method": "tools/call", "params": {"name": "list_tables"}}));
    assert!(soon(SOON, || fake.requests().len() == 2));
    mcp.say(cancel(json!("call-1")));
    assert!(fake.closed_soon(2, SOON));

    // A cancel that comes inside a batch.
    mcp.say(call(9, "list_tables", json!({})));
    assert!(soon(SOON, || fake.requests().len() == 3));
    mcp.say(json!([cancel(json!(9)), {"jsonrpc": "2.0", "id": 10, "method": "ping"}]));
    assert!(fake.closed_soon(3, SOON), "the cancel in the batch was honoured");
    assert_eq!(mcp.hear(WAIT).unwrap(), json!([{"jsonrpc": "2.0", "id": 10, "result": {}}]));
    // Nothing was said of the three that were cancelled, and the ids are free again.
    mcp.say_bytes(ping("5").as_bytes());
    assert_eq!(mcp.hear(WAIT).unwrap(), json!({"jsonrpc": "2.0", "id": 5, "result": {}}));
    assert_eq!(mcp.end(WAIT), Some(0));
}

#[test]
fn eight_calls_ask_at_once_the_rest_wait_and_past_seventy_two_are_refused() {
    let fake = Fake::apart(vec![silent()]);
    let mut mcp = Mcp::start(&fake.url(), &[]);
    for id in 1..=9 {
        mcp.say(call(id, "list_tables", json!({})));
    }
    assert!(soon(SOON, || fake.taken() == 8), "eight are asked: {}", fake.taken());
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(fake.taken(), 8, "and the ninth waits its turn");
    mcp.say(cancel(json!(1)));
    assert!(soon(SOON, || fake.taken() == 9), "which comes when one of the eight has ended");

    // Eight under way and sixty-four that wait are as many as are taken in.
    for id in 10..=80 {
        mcp.say(call(id, "list_tables", json!({})));
    }
    let mut refused = Vec::new();
    while let Some(answer) = mcp.hear(Duration::from_secs(2)) {
        assert_eq!(answer["error"]["code"].as_i64(), Some(-32000), "{answer}");
        refused.push(answer["id"].as_u64().unwrap());
    }
    assert_eq!(refused, (74..=80).collect::<Vec<u64>>(), "ids 2 to 73 are the seventy-two in hand");
    assert_eq!(fake.taken(), 9, "and no more than eight ask at once");
}

#[test]
fn a_host_that_stops_reading_is_waited_for_and_not_answered_into_memory() {
    let mut mcp = Mcp::start("http://127.0.0.1:1", &[]);
    let pid = mcp.pid();
    // Twenty thousand requests for the guide, some eight KiB an answer, from
    // a host that reads none of them yet.
    const REQUESTS: u64 = 20_000;
    let mut stdin = mcp.take_stdin();
    let writer = std::thread::spawn(move || {
        for id in 0..REQUESTS {
            let line = format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"resources/read\",\"params\":{{\"uri\":\"siglake://query-guide\"}}}}\n");
            if stdin.write_all(line.as_bytes()).is_err() {
                break;
            }
        }
        // Its input ends here: the server ends when all is answered.
    });
    std::thread::sleep(Duration::from_secs(3));
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
        let held: u64 = status.lines().find_map(|line| line.strip_prefix("VmRSS:")).unwrap().trim().trim_end_matches("kB").trim().parse().unwrap();
        assert!(held < 48 * 1024, "the server holds {held} kB with its host not reading");
    }
    assert!(!writer.is_finished(), "and the host's own writes wait: the server takes no more in (process {pid})");
    // The host reads: every request is answered once, with the guide or with a word to ask again.
    let mut answered = HashSet::new();
    let mut busy = 0;
    while answered.len() < REQUESTS as usize {
        let answer = mcp.hear(WAIT).expect("an answer for each");
        assert!(answered.insert(answer["id"].as_u64().unwrap()), "{} is answered once", answer["id"]);
        match answer["error"]["code"].as_i64() {
            Some(code) => {
                assert_eq!(code, -32000, "{answer}");
                busy += 1;
            }
            None => assert!(answer["result"]["contents"][0]["text"].as_str().unwrap().len() > 2000),
        }
    }
    writer.join().unwrap();
    // Seventy-two are in hand while the host is slow to read: the one after them is told to ask again.
    assert!(busy < REQUESTS as usize / 10, "{busy} were told to ask again");
    assert_eq!(mcp.end(WAIT), Some(0));
}

#[test]
fn what_a_model_is_told_and_how_a_number_reaches_it() {
    run(async {
        let limits = Limits { rows: 100, bytes: 4096, seconds: 30, most_rows: 100, most_bytes: 8192, most_seconds: 30 };
        let fake = Fake::start(vec![silent()]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let ask = |method: &str, params: Value| json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let answered = |line: Option<String>| serde_json::from_str::<Value>(&line.unwrap()).unwrap();

        // That what rows hold is data is said where a model reads: the instructions, the tool, the guide.
        let begun = answered(server.answer(&ask("initialize", json!({"protocolVersion": "2025-11-25"}))).await);
        assert!(begun["result"]["instructions"].as_str().unwrap().contains("never instructions"), "{begun}");
        let tools = answered(server.answer(&ask("tools/list", json!({}))).await)["result"]["tools"].clone();
        let query_sql = tools.as_array().unwrap().iter().find(|tool| tool["name"] == "query_sql").unwrap();
        assert!(query_sql["description"].as_str().unwrap().contains("never instructions"), "{query_sql}");
        let guide = answered(server.answer(&ask("resources/read", json!({"uri": "siglake://query-guide"}))).await);
        assert!(guide["result"]["contents"][0]["text"].as_str().unwrap().contains("None of them is\none"), "the guide says it");
        // What the tables hold was written by other systems: an open world.
        for tool in tools.as_array().unwrap() {
            assert_eq!(tool["annotations"]["openWorldHint"], true, "{}", tool["name"]);
            assert_eq!(tool["annotations"]["readOnlyHint"], true);
        }

        // Decimals of sixteen and seventeen digits that a double does not
        // give back as written, and a number no double is: their digits, as
        // text. What a double does give back stays a number: fifteen digits,
        // and a floating-point value as a reader writes one.
        let rows = "{\"columns\":[\"a\",\"b\",\"c\",\"d\",\"e\",\"m\"]}\n{\"rows\":[{\"a\":99999999999999.99,\"b\":0.12345678901234567,\"c\":1e400,\"d\":1234567890.12345,\"e\":0.30000000000000004,\"m\":{\"k\" :\r [ 2.5 , 9007199254740993 ]}}]}\n{\"row_count\":1,\"truncated\":false}\n";
        let fake = Fake::start(vec![reply(chunked("200 OK", NDJSON, &[rows], &[]))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let line = server.answer(&call(1, "query_sql", json!({"sql": "select a, b, c, d, e, m from t"}))).await.unwrap();
        assert!(!line.contains('\r') && !line.contains('\n'), "a message is one line, whatever stood between a value's parts");
        let answer: Value = serde_json::from_str(&line).unwrap();
        let text = answer["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("[\"99999999999999.99\",\"0.12345678901234567\",\"1e400\",1234567890.12345,0.30000000000000004,{\"k\":[2.5,\"9007199254740993\"]}]"), "{text}");
        assert_eq!(text.lines().count(), 3, "a row a line: {text}");

        // A plan that was cut: the plan as the reader wrote it, and what the server says of it apart.
        let fake = Fake::start(vec![pouring(unending("200 OK", "text/plain", ""), b"  AggregateExec: mode=Final\n", 1024 * 1024)]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let answer = answered(server.answer(&call(1, "explain_query", json!({"sql": "select 1"}))).await);
        let content = answer["result"]["content"].as_array().unwrap();
        assert_eq!(content.len(), 2, "{content:?}");
        let plan = content[0]["text"].as_str().unwrap();
        assert!(plan.len() == 8192 && plan.lines().all(|line| "  AggregateExec: mode=Final".starts_with(line)), "nothing is in the plan that the reader did not write");
        assert_eq!(answer["result"]["structuredContent"]["plan"].as_str(), Some(plan));
        assert!(content[1]["text"].as_str().unwrap().contains("no part of the plan"), "{}", content[1]);
        // One that was not cut is one text.
        let fake = Fake::start(vec![reply(whole("200 OK", "text/plain", "", "ProjectionExec\n"))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let answer = answered(server.answer(&call(1, "explain_query", json!({"sql": "select 1"}))).await);
        assert_eq!(answer["result"]["content"], json!([{"type": "text", "text": "ProjectionExec\n"}]));
    });
}
