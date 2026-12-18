//! What the pages say of the client and no other test holds it to.

mod common;

use std::time::{Duration, Instant};

use common::*;
use serde_json::{json, Value};
use siglake_client::mcp::{Limits, Server};

const WAIT: Duration = Duration::from_secs(20);
const TOKEN: &str = "sk-test-0123456789abcdef";
const NDJSON: &str = "application/x-ndjson";

fn csv() -> Canned {
    reply(whole("200 OK", "text/csv", "", "n\n1\n"))
}

#[test]
fn the_names_that_say_a_form_and_the_name_that_is_standard_output() {
    let dir = scratch_dir("names");
    // -o - is standard output.
    let fake = Fake::apart(vec![csv()]);
    let ran_dash = ran(siglake(&["sql", "select 1", "--format", "csv", "-o", "-", "--endpoint", &fake.url()]), WAIT);
    assert_eq!((ran_dash.code, ran_dash.out().as_str()), (Some(0), "n\n1\n"), "{ran_dash:?}");
    assert!(!std::path::Path::new("-").exists());

    // What a file's name says, by what the reader is asked for.
    for (name, accept) in [("a.csv", "text/csv"), ("a.json", "application/json"), ("a.ndjson", NDJSON), ("a.jsonl", NDJSON), ("a.arrow", "application/vnd.apache.arrow.stream"), ("a.arrows", "application/vnd.apache.arrow.stream"), ("a.parquet", "application/vnd.apache.parquet"), ("A.CSV", "text/csv")] {
        let fake = Fake::apart(vec![reply(whole("406 Not Acceptable", "application/json", "", "{\"error\":\"not here\",\"kind\":\"question\"}"))]);
        let _ = ran(siglake(&["sql", "select 1", "-o", dir.join(name).to_str().unwrap(), "--endpoint", &fake.url()]), WAIT);
        let request = fake.requests().remove(0).to_lowercase();
        assert!(request.contains(&format!("accept: {accept}\r\n")), "{name}: {}", request.lines().filter(|line| line.starts_with("accept")).collect::<String>());
    }
    // .txt is a table, drawn from lines of JSON.
    let rows = "{\"columns\":[\"n\"]}\n{\"rows\":[{\"n\":1}]}\n{\"row_count\":1,\"truncated\":false}\n";
    let fake = Fake::apart(vec![reply(chunked("200 OK", NDJSON, &[rows], &[]))]);
    let table = dir.join("a.txt");
    assert_eq!(ran(siglake(&["sql", "select 1", "-o", table.to_str().unwrap(), "--endpoint", &fake.url()]), WAIT).code, Some(0));
    let drawn = std::fs::read_to_string(&table).unwrap();
    assert!(drawn.lines().count() >= 3 && drawn.lines().next().unwrap().trim() == "n", "{drawn}");
    // A name that says none is refused, and nothing is asked.
    let fake = Fake::apart(vec![csv()]);
    let unsaid = ran(siglake(&["sql", "select 1", "-o", dir.join("answer").to_str().unwrap(), "--endpoint", &fake.url()]), WAIT);
    assert_eq!((unsaid.code, fake.requests().len()), (Some(2), 0), "{unsaid:?}");
    assert!(unsaid.failure()["error"].as_str().unwrap().contains("--format"), "{}", unsaid.err);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn connect_timeout_is_how_long_a_connection_may_take() {
    // An address of the range kept for examples: nothing is there to answer.
    let began = Instant::now();
    let ran = ran(siglake(&["sql", "select 1", "--endpoint", "http://192.0.2.1:9", "--connect-timeout", "400ms", "--errors", "json"]), WAIT);
    assert_eq!((ran.code, ran.failure()["kind"].as_str()), (Some(12), Some("connect")), "{ran:?}");
    assert!(began.elapsed() < Duration::from_secs(5), "{:?}", began.elapsed());
    // Unless said it is ten seconds.
    let help = ran_help(&["sql", "--help"]);
    assert!(help.contains("--connect-timeout <TIME>") && help.contains("[default: 10s]"), "{help}");
}

fn ran_help(args: &[&str]) -> String {
    ran(siglake(args), WAIT).out()
}

#[test]
fn status_asks_four_things_and_the_question_among_them_is_select_1_as_one() {
    let ready = reply(whole("200 OK", "text/plain", "", "ok"));
    let version = reply(whole("200 OK", "application/json", "", "{\"program\":\"siglake-query\",\"version\":\"1.0.1\",\"commit\":\"abc1234\"}"));
    let tables = reply(whole("200 OK", "application/json", "", "{\"tables\":[{\"name\":\"acme.logs\"}]}"));
    let one = reply(chunked("200 OK", "text/csv", &["one\n1\n"], &[("siglake-row-count", "1"), ("siglake-truncated", "false")]));
    let fake = Fake::apart(vec![ready, version, tables, one]);
    let mut command = siglake(&["status", "--json", "--endpoint", &fake.url()]);
    command.env("SIGLAKE_TOKEN", TOKEN);
    let ran = ran(command, WAIT);
    assert_eq!(ran.code, Some(0), "{ran:?}");
    let requests = fake.requests();
    let firsts: Vec<&str> = requests.iter().map(|request| request.lines().next().unwrap()).collect();
    // Of a reader of 1.0.0 it asks a fifth, its release at /metrics: tests/releases.rs.
    assert_eq!(firsts, ["GET /readyz HTTP/1.1", "GET /api/v1/version HTTP/1.1", "GET /api/v1/tables HTTP/1.1", "POST /api/v1/sql HTTP/1.1"]);
    let question: Value = serde_json::from_str(requests[3].split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!((question["query"].as_str(), question["max_rows"].as_u64()), (Some("select 1 as one"), Some(1)), "{question}");
    // And nothing it says holds the token it asked with.
    assert!(!ran.out().contains(TOKEN) && !ran.err.contains(TOKEN), "{ran:?}");
    let said: Value = serde_json::from_str(&ran.out()).unwrap();
    assert_eq!(said["trailers"], true, "{said}");
}

#[test]
fn in_the_mcp_server_the_rows_are_the_readers_to_keep_and_the_bytes_are_its_own() {
    run(async {
        let limits = Limits { rows: 2, bytes: 4096, seconds: 30, most_rows: 2, most_bytes: 4096, most_seconds: 30 };
        // A reader that does not keep to the rows it was asked for: five, where two were.
        let rows = "{\"columns\":[\"n\"]}\n{\"rows\":[{\"n\":1},{\"n\":2},{\"n\":3},{\"n\":4},{\"n\":5}]}\n{\"row_count\":5,\"truncated\":false}\n";
        let fake = Fake::start(vec![reply(chunked("200 OK", NDJSON, &[rows], &[]))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (result, _) = called(&server, "query_sql", json!({"sql": "select n from t"})).await;
        let sent: Value = serde_json::from_str(fake.requests()[0].split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(sent["max_rows"], 2, "the most rows are sent to the reader");
        assert_eq!(result["structuredContent"]["rows"].as_array().unwrap().len(), 5, "and are the reader's to keep: the server does not count them");

        // The bytes it counts itself, whatever the reader sends.
        let many: String = (0..2000).map(|n| format!("{{\"n\":{n},\"t\":\"some text of a row\"}}")).collect::<Vec<_>>().join(",");
        let rows = format!("{{\"columns\":[\"n\",\"t\"]}}\n{{\"rows\":[{many}]}}\n{{\"row_count\":2000,\"truncated\":false}}\n");
        let fake = Fake::start(vec![reply(chunked("200 OK", NDJSON, &[&rows], &[]))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (result, _) = called(&server, "query_sql", json!({"sql": "select n, t from t"})).await;
        let answer = &result["structuredContent"];
        assert_eq!((answer["truncated"].as_bool(), answer["truncated_by"].as_str()), (Some(true), Some("bytes")), "{answer}");
        assert!(result["content"][0]["text"].as_str().unwrap().len() < 4096 + 1024);
    });
}
