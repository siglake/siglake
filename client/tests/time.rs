//! The commands and the MCP server against a peer that takes a request and
//! says nothing: each ends, and the peer sees its connection closed.

mod common;

use std::time::Duration;

use common::*;
use serde_json::json;
use siglake_client::ask::{self, Rows};
use siglake_client::failure::Failure;
use siglake_client::mcp::{Limits, Server};

const NDJSON: &str = "application/x-ndjson";
const SOON: Duration = Duration::from_secs(3);
const NO_TABLE: &str = "{\"error\":\"table 'acme.log' not found\",\"kind\":\"question\"}";

#[test]
fn a_request_given_up_by_its_asker_closes_its_connection() {
    run(async {
        // As the MCP server ends a call that was cancelled: while it waits for a reply to begin,
        let fake = Fake::start(vec![silent()]).await;
        let client = fake.client(None);
        let call = tokio::spawn(async move { ask::tables(&client, 0).await.map(|_| ()) });
        while fake.requests().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        call.abort();
        assert!(fake.closed_within(1, SOON).await, "the reader sees the connection close");

        // and while an answer arrives.
        let fake = Fake::start(vec![holding(cut_short(NDJSON, &["{\"columns\":[\"a\"]}\n{\"rows\":[{\"a\":1}]}\n"]))]).await;
        let client = fake.client(None);
        let call = tokio::spawn(async move {
            let mut rows = Rows::open(&client, &asked(None), 0).await?;
            while rows.next().await?.is_some() {}
            Ok::<(), Failure>(())
        });
        while fake.requests().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        call.abort();
        assert!(fake.closed_within(1, SOON).await);
    });
}

#[test]
fn status_and_tables_end_on_a_peer_that_says_nothing() {
    let fake = Fake::apart(vec![silent()]);
    for command in ["status", "tables"] {
        let ran = ran(siglake(&[command, "--endpoint", &fake.url(), "--timeout", "300ms", "--errors", "json"]), Duration::from_secs(20));
        assert_eq!(ran.code, Some(7), "{command}: {ran:?}");
        let failure = ran.failure();
        assert_eq!(failure["kind"], "time", "{command}: {failure}");
        assert!(failure["error"].as_str().unwrap().contains("no reply from") && ran.took < Duration::from_secs(5), "{command}: {ran:?}");
        assert!(ran.out.is_empty(), "{command}: {ran:?}");
    }
    assert!(fake.closed_soon(2, SOON), "and each closed its connection");
    // Unless told, each waits a short while.
    for (command, time) in [("status", "[default: 10s]"), ("tables", "[default: 30s]")] {
        let help = ran(siglake(&[command, "--help"]), Duration::from_secs(20)).out();
        let said = help.lines().skip_while(|line| !line.contains("--timeout")).take(5).collect::<Vec<_>>().join(" ");
        assert!(said.contains(time), "{command}: {said}");
    }
}

#[test]
fn a_refused_describe_does_not_wait_without_end_for_the_list_of_tables() {
    run(async {
        // The question is refused, and then the reader's list of tables does not come.
        let limits = Limits { seconds: 1, most_seconds: 1, ..Limits::default() };
        let fake = Fake::start(vec![reply(whole("400 Bad Request", "application/json", "", NO_TABLE)), silent()]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let answered = tokio::time::timeout(Duration::from_secs(8), called(&server, "describe_table", json!({"table": "acme.log"}))).await;
        let (result, said) = answered.expect("the call ends");
        assert_eq!(result["isError"], true);
        assert_eq!((said["kind"].as_str(), said["error"].as_str()), (Some("question"), Some("table 'acme.log' not found")), "the reader's own words stand: {said}");
        assert!(fake.closed_within(1, SOON).await, "and the connection that was waited on is closed");
    });
}

#[test]
fn the_server_ends_with_its_input_though_a_reader_says_nothing() {
    let fake = Fake::apart(vec![reply(whole("400 Bad Request", "application/json", "", NO_TABLE)), silent()]);
    let mut mcp = Mcp::start(&fake.url(), &["--default-seconds", "1", "--max-seconds", "1"]);
    mcp.say(call(1, "describe_table", json!({"table": "acme.log"})));
    assert!(soon(SOON, || fake.taken() == 2), "the list of tables has been asked for");
    let heard = mcp.hear(Duration::from_secs(8)).expect("the call is answered");
    assert_eq!(heard["result"]["isError"], true, "{heard}");
    assert_eq!(mcp.end(Duration::from_secs(8)), Some(0));
}
