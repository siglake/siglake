//! What is held of a reply, and of a message, has a most, whatever is sent.

mod common;

use std::time::Duration;

use common::*;
use serde_json::json;
use siglake_client::ask::{self, Rows};
use siglake_client::failure::Kind;
use siglake_client::mcp::{Limits, Server};

const MIB: usize = 1024 * 1024;
const NDJSON: &str = "application/x-ndjson";

fn more() -> Vec<u8> {
    vec![b'x'; 64 * 1024]
}

#[test]
fn a_line_and_a_row_that_do_not_end_are_refused_and_not_held() {
    run(async {
        // A line that is not a line of rows, and never ends.
        let fake = Fake::start(vec![pouring(unending("200 OK", NDJSON, "{\"columns\":[\""), &more(), 96 * MIB)]).await;
        let failure = Rows::open(&fake.client(None), &asked(None), 0).await.err().unwrap();
        assert_eq!(failure.kind, Kind::Reply, "{failure:?}");
        assert!(failure.message.contains("a line of the answer is longer than 67108864 bytes"), "{failure:?}");
        assert!(fake.closed_within(1, Duration::from_secs(5)).await, "the connection is closed");
        assert!(fake.poured() < 80 * MIB, "no more is read: {} bytes were taken", fake.poured());

        // A row that never ends, after one that did.
        let fake = Fake::start(vec![pouring(unending("200 OK", NDJSON, "{\"columns\":[\"a\"]}\n{\"rows\":[{\"a\":1},{\"a\":\""), &more(), 96 * MIB)]).await;
        let client = fake.client(None);
        let mut rows = Rows::open(&client, &asked(None), 0).await.ok().unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().len(), 1, "the row that came whole is given");
        let failure = rows.next().await.unwrap_err();
        assert_eq!(failure.kind, Kind::Reply, "{failure:?}");
        assert!(failure.message.contains("a row of the answer is longer than 67108864 bytes"), "{failure:?}");
        drop(rows);
        assert!(fake.closed_within(1, Duration::from_secs(5)).await);
        assert!(fake.poured() < 80 * MIB, "{} bytes were taken", fake.poured());
    });
}

#[test]
fn the_bytes_of_a_call_bound_what_is_held_of_its_answer() {
    run(async {
        let limits = Limits { rows: 100, bytes: 4096, seconds: 30, most_rows: 100, most_bytes: 8192, most_seconds: 30 };

        // A second row longer than the call may have: the answer is cut
        // before it, as by any row that does not fit, and it is not read to
        // its end to be measured.
        let begun = "{\"columns\":[\"n\",\"body\"]}\n{\"rows\":[{\"n\":1,\"body\":\"a\"},{\"n\":2,\"body\":\"";
        let fake = Fake::start(vec![pouring(unending("200 OK", NDJSON, begun), &more(), 48 * MIB)]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (result, said) = called(&server, "query_sql", json!({"sql": "select n, body from t"})).await;
        assert_eq!(result["isError"], false, "{result}");
        assert_eq!(said["rows"], json!([[1, "a"]]));
        assert_eq!((said["truncated"].as_bool(), said["truncated_by"].as_str()), (Some(true), Some("bytes")));
        assert!(said["notice"].as_str().unwrap().contains("cut at 1 rows by max_bytes 4096"), "{said}");
        assert!(fake.closed_within(1, Duration::from_secs(5)).await);
        assert!(fake.poured() < 24 * MIB, "{} bytes were taken", fake.poured());

        // The first row alone.
        let fake = Fake::start(vec![pouring(unending("200 OK", NDJSON, "{\"columns\":[\"n\",\"body\"]}\n{\"rows\":[{\"n\":1,\"body\":\""), &more(), 48 * MIB)]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (result, said) = called(&server, "query_sql", json!({"sql": "select n, body from t"})).await;
        assert_eq!(result["isError"], false, "{result}");
        assert_eq!((said["rows"].as_array().unwrap().len(), said["truncated_by"].as_str()), (0, Some("bytes")));
        assert!(said["notice"].as_str().unwrap().contains("the first row alone is more than max_bytes 4096"), "{said}");
        assert!(fake.poured() < 24 * MIB, "{} bytes were taken", fake.poured());

        // A row whose values are within the bytes is given, though with its
        // columns' names it is longer than they are as the reader writes it.
        let named = "{\"columns\":[\"a_column_with_a_rather_long_name_0\",\"a_column_with_a_rather_long_name_1\",\"a_column_with_a_rather_long_name_2\"]}\n{\"rows\":[{\"a_column_with_a_rather_long_name_0\":1,\"a_column_with_a_rather_long_name_1\":2,\"a_column_with_a_rather_long_name_2\":3}]}\n{\"row_count\":1,\"truncated\":false}\n";
        let fake = Fake::start(vec![reply(chunked("200 OK", NDJSON, &[named], &[]))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (_, said) = called(&server, "query_sql", json!({"sql": "select * from t", "max_bytes": 16})).await;
        assert_eq!((said["rows"].clone(), said["truncated"].as_bool()), (json!([[1, 2, 3]]), Some(false)), "{said}");

        // A line that is not rows and does not end: no call holds it.
        for (tool, arguments) in [("query_sql", json!({"sql": "select 1"})), ("describe_table", json!({"table": "acme.logs"}))] {
            let fake = Fake::start(vec![pouring(unending("200 OK", NDJSON, "{\"columns\":[\""), &more(), 48 * MIB)]).await;
            let server = Server::new(fake.client(None), limits, 0);
            let (result, said) = called(&server, tool, arguments).await;
            assert_eq!((result["isError"].as_bool(), said["kind"].as_str()), (Some(true), Some("reply")), "{tool}: {said}");
            assert!(fake.closed_within(1, Duration::from_secs(5)).await, "{tool}");
            assert!(fake.poured() < 24 * MIB, "{tool}: {} bytes were taken", fake.poured());
        }

        // Nor a list of attributes longer than so many keys can be.
        let fake = Fake::start(vec![pouring(unending("200 OK", "application/json", "{\"keys\":[\""), &more(), 48 * MIB)]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (result, said) = called(&server, "find_attributes", json!({"table": "acme.logs"})).await;
        assert_eq!((result["isError"].as_bool(), said["kind"].as_str()), (Some(true), Some("reply")), "{said}");
        assert!(fake.closed_within(1, Duration::from_secs(5)).await);
        assert!(fake.poured() < 24 * MIB, "{} bytes were taken", fake.poured());

        // A plan longer than a call may have is read as far as that.
        let fake = Fake::start(vec![pouring(unending("200 OK", "text/plain", "ProjectionExec: expr=[count(*)]\n"), b"  AggregateExec: mode=Final\n", 48 * MIB)]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let line = server.answer(&call(1, "explain_query", json!({"sql": "select count(*) from t"}))).await.unwrap();
        let answer: serde_json::Value = serde_json::from_str(&line).unwrap();
        let told = &answer["result"]["structuredContent"];
        assert_eq!((told["truncated"].as_bool(), told["truncated_by"].as_str()), (Some(true), Some("bytes")), "{told}");
        assert_eq!(told["plan"].as_str().unwrap().len(), 8192);
        assert!(fake.closed_within(1, Duration::from_secs(5)).await);
        assert!(fake.poured() < 24 * MIB, "{} bytes were taken", fake.poured());
    });
}

#[test]
fn a_refusal_is_read_as_far_as_a_readers_words_go_and_no_further() {
    run(async {
        // A reader names the columns there are to one who asked for another: of a wide table that is long.
        let words = format!("Schema error: No field named nope. Valid fields are {}.", (0..6000).map(|n| format!("acme.logs.column_{n:05}")).collect::<Vec<_>>().join(", "));
        assert!(words.len() > 128 * 1024);
        let fake = Fake::start(vec![reply(whole("400 Bad Request", "application/json", "", &json!({"error": words, "kind": "question"}).to_string()))]).await;
        let failure = ask::tables(&fake.client(None), 0).await.unwrap_err();
        assert_eq!((failure.kind, failure.status), (Kind::Question, Some(400)), "{}", failure.kind.name());
        assert_eq!(failure.message, words);

        // A refusal without end is not a reader's, and is not held.
        let fake = Fake::start(vec![pouring(unending("400 Bad Request", "application/json", "{\"error\":\""), &more(), 48 * MIB)]).await;
        let failure = ask::tables(&fake.client(None), 0).await.unwrap_err();
        assert_eq!((failure.kind, failure.status), (Kind::Reply, Some(400)), "{}", failure.kind.name());
        assert!(!failure.to_json().contains("xxxx") && failure.to_json().len() < 400, "{}", failure.to_json());
        assert!(fake.closed_within(1, Duration::from_secs(5)).await);
        assert!(fake.poured() < 24 * MIB, "{} bytes were taken", fake.poured());
    });
}

#[test]
fn a_message_longer_than_one_may_be_is_refused_and_the_next_is_answered() {
    let mut mcp = Mcp::start("http://127.0.0.1:1", &[]);
    let hear = |mcp: &Mcp| mcp.hear(Duration::from_secs(20)).expect("an answer");

    // Sound JSON, and 5 MiB of it on one line.
    let mut long = br#"{"jsonrpc":"2.0","id":1,"method":"ping","params":{"pad":""#.to_vec();
    long.extend(std::iter::repeat(b'x').take(5 * MIB));
    long.extend_from_slice(b"\"}}");
    mcp.say_bytes(&long);
    let refused = hear(&mcp);
    assert_eq!((refused["error"]["code"].as_i64(), refused["id"].is_null()), (Some(-32600), true), "{refused}");
    assert!(refused["error"]["message"].as_str().unwrap().contains("4194304 bytes"), "{refused}");

    mcp.say(json!({"jsonrpc": "2.0", "id": 2, "method": "ping"}));
    assert_eq!(hear(&mcp), json!({"jsonrpc": "2.0", "id": 2, "result": {}}));

    // A line that is not text.
    mcp.say_bytes(b"{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"pi\xffng\"}");
    let refused = hear(&mcp);
    assert_eq!((refused["error"]["code"].as_i64(), refused["id"].is_null()), (Some(-32700), true), "{refused}");
    mcp.say(json!({"jsonrpc": "2.0", "id": 4, "method": "ping"}));
    assert_eq!(hear(&mcp)["id"], 4);
    assert_eq!(mcp.end(Duration::from_secs(10)), Some(0), "and it ends when its input does");
}
