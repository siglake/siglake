//! A reader of 1.0.1 and a reader of 1.0.0, each asked the same: where a
//! reader says its release, and how a table that is not there is told.
//!
//! From 1.0.1 a reader says its release at `GET /api/v1/version` and refuses
//! a question that names a table that is not there with 404 and the kind
//! `table` (`docs/sql-endpoint.md`). A reader of 1.0.0 has no such path,
//! says its release only at `/metrics`, and refuses such a question as any
//! other it cannot answer: 400, `question`.

mod common;

use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use siglake_client::mcp::{Limits, Server};

const WAIT: Duration = Duration::from_secs(20);
const TOKEN: &str = "sk-test-0123456789abcdef";

fn ready() -> Canned {
    reply(whole("200 OK", "text/plain", "", "ok"))
}

fn listed() -> Canned {
    reply(whole("200 OK", "application/json", "", "{\"tables\":[{\"name\":\"acme.logs\"},{\"name\":\"acme.traces\"}]}"))
}

fn one() -> Canned {
    reply(chunked("200 OK", "text/csv", &["one\n1\n"], &[("siglake-row-count", "1"), ("siglake-truncated", "false")]))
}

/// What a reader of 1.0.0 answers at a path it does not have.
fn no_such_path() -> Canned {
    reply(whole("404 Not Found", "application/json", "", "{\"error\":\"no such path\",\"kind\":\"request\"}"))
}

/// A table that is not there, as a reader from 1.0.1 says it.
fn no_table() -> Canned {
    reply(whole("404 Not Found", "application/json", "", "{\"error\":\"Error during planning: table 'siglake.acme.nope' not found\",\"kind\":\"table\"}"))
}

/// And as a reader of 1.0.0 says it: a question it could not answer.
fn no_answer() -> Canned {
    reply(whole("400 Bad Request", "application/json", "", "{\"error\":\"Error during planning: table 'siglake.acme.nope' not found\",\"kind\":\"question\"}"))
}

fn firsts(fake: &Fake) -> Vec<String> {
    fake.requests().iter().map(|request| request.lines().next().unwrap().to_string()).collect()
}

#[test]
fn a_reader_from_1_0_1_says_its_release_at_a_path_of_its_own() {
    let version = reply(whole("200 OK", "application/json", "", "{\"program\":\"siglake-query\",\"version\":\"1.0.1\",\"commit\":\"abc1234\"}"));
    let fake = Fake::apart(vec![ready(), version, listed(), one()]);
    let mut command = siglake(&["status", "--json", "--endpoint", &fake.url()]);
    command.env("SIGLAKE_TOKEN", TOKEN);
    let ran = ran(command, WAIT);
    assert_eq!(ran.code, Some(0), "{ran:?}");
    // Four things are asked, and `/metrics` is not among them.
    assert_eq!(firsts(&fake), ["GET /readyz HTTP/1.1", "GET /api/v1/version HTTP/1.1", "GET /api/v1/tables HTTP/1.1", "POST /api/v1/sql HTTP/1.1"]);
    let said: Value = serde_json::from_str(&ran.out()).unwrap();
    assert_eq!(said["reader"], json!({"version": "1.0.1", "commit": "abc1234"}), "{said}");
    assert!(!ran.out().contains(TOKEN) && !ran.err.contains(TOKEN), "{ran:?}");

    // A build that was told no commit says none, and none is shown.
    let version = reply(whole("200 OK", "application/json", "", "{\"program\":\"siglake-query\",\"version\":\"1.0.1\",\"commit\":null}"));
    let fake = Fake::apart(vec![ready(), version, listed(), one()]);
    let ran = common::ran(siglake(&["status", "--endpoint", &fake.url()]), WAIT);
    assert_eq!(ran.code, Some(0), "{ran:?}");
    assert!(ran.out().lines().any(|line| line == "reader    1.0.1"), "{}", ran.out());
}

#[test]
fn a_reader_of_1_0_0_has_no_such_path_and_is_asked_at_metrics() {
    let metrics = reply(whole("200 OK", "text/plain", "", "# TYPE siglake_query_build_info gauge\nsiglake_query_build_info{version=\"1.0.0\",commit=\"d228566\"} 1\n"));
    let fake = Fake::apart(vec![ready(), no_such_path(), metrics, listed(), one()]);
    let ran = ran(siglake(&["status", "--json", "--endpoint", &fake.url()]), WAIT);
    assert_eq!(ran.code, Some(0), "{ran:?}");
    assert_eq!(firsts(&fake), ["GET /readyz HTTP/1.1", "GET /api/v1/version HTTP/1.1", "GET /metrics HTTP/1.1", "GET /api/v1/tables HTTP/1.1", "POST /api/v1/sql HTTP/1.1"]);
    let said: Value = serde_json::from_str(&ran.out()).unwrap();
    assert_eq!(said["reader"], json!({"version": "1.0.0", "commit": "d228566"}), "{said}");

    // Where neither says it, the rest of what status says is said all the same.
    let fake = Fake::apart(vec![ready(), no_such_path(), no_such_path(), listed(), one()]);
    let ran = common::ran(siglake(&["status", "--endpoint", &fake.url()]), WAIT);
    assert_eq!(ran.code, Some(0), "{ran:?}");
    assert!(ran.out().contains("reader    does not say its release") && ran.out().contains("ready     yes"), "{}", ran.out());
}

#[test]
fn what_answers_for_the_release_and_is_no_reader_is_not_believed() {
    // Something in front that answers every path with a page of its own: no release is read out of it,
    // and it is not asked a second time at `/metrics`.
    let page = reply(whole("200 OK", "text/html", "", "<html>sign in</html>"));
    let fake = Fake::apart(vec![ready(), page, listed(), one()]);
    let ran = ran(siglake(&["status", "--json", "--endpoint", &fake.url()]), WAIT);
    assert_eq!(ran.code, Some(0), "{ran:?}");
    assert_eq!(firsts(&fake).len(), 4, "{:?}", firsts(&fake));
    let said: Value = serde_json::from_str(&ran.out()).unwrap();
    assert_eq!(said["reader"], Value::Null, "{said}");

    // A release longer than a release is: 64 characters of it are kept.
    let long = format!("{{\"program\":\"siglake-query\",\"version\":\"{}\",\"commit\":\"{}\"}}", "9".repeat(500), "c".repeat(500));
    let fake = Fake::apart(vec![ready(), reply(whole("200 OK", "application/json", "", &long)), listed(), one()]);
    let ran = common::ran(siglake(&["status", "--json", "--endpoint", &fake.url()]), WAIT);
    let said: Value = serde_json::from_str(&ran.out()).unwrap();
    assert_eq!((said["reader"]["version"].as_str().map(str::len), said["reader"]["commit"].as_str().map(str::len)), (Some(64), Some(64)), "{said}");
}

#[test]
fn a_table_that_is_not_there_as_a_reader_from_1_0_1_says_it() {
    // To a program: the reader has said it, and nothing more is asked.
    let fake = Fake::apart(vec![no_table(), listed()]);
    let ran = ran(siglake(&["describe", "acme.nope", "--endpoint", &fake.url()]), WAIT);
    let said = ran.failure();
    assert_eq!((ran.code, said["kind"].as_str(), said["exit"].as_u64(), said["status"].as_u64()), (Some(18), Some("table"), Some(18), Some(404)), "{ran:?}");
    assert_eq!((said["error"].as_str(), said["hint"].as_str()), (Some("no table named \"acme.nope\""), Some("siglake tables lists the tables there are")), "{said}");
    assert!(said.get("reader_kind").is_none(), "the reader's word is the client's own: {said}");
    assert_eq!(firsts(&fake), ["POST /api/v1/sql HTTP/1.1"]);
    assert!(ran.out.is_empty());

    // To a person: the tables there are, for one request more.
    let fake = Fake::apart(vec![no_table(), listed()]);
    let ran = common::ran(siglake(&["describe", "acme.nope", "--errors", "text", "--endpoint", &fake.url()]), WAIT);
    assert_eq!(ran.code, Some(18), "{ran:?}");
    assert!(ran.err.contains("siglake: no table named \"acme.nope\"") && ran.err.contains("the tables are: acme.logs, acme.traces"), "{}", ran.err);
    assert_eq!(firsts(&fake), ["POST /api/v1/sql HTTP/1.1", "GET /api/v1/tables HTTP/1.1"]);

    // And where the list is then refused, where the tables are to be had is said in its place.
    let fake = Fake::apart(vec![no_table(), no_such_path()]);
    let ran = common::ran(siglake(&["describe", "acme.nope", "--errors", "text", "--endpoint", &fake.url()]), WAIT);
    assert_eq!(ran.code, Some(18), "{ran:?}");
    assert!(ran.err.contains("no table named \"acme.nope\"") && ran.err.contains("siglake tables lists the tables there are"), "{}", ran.err);

    // A question and a plan that name such a table: the same kind and exit code, in the reader's words, which name the table.
    for command in [vec!["sql", "select count(*) from acme.nope"], vec!["explain", "select count(*) from acme.nope"]] {
        let fake = Fake::apart(vec![no_table()]);
        let ran = common::ran(siglake(&[&command[..], &["--endpoint", &fake.url()]].concat()), WAIT);
        let said = ran.failure();
        assert_eq!((ran.code, said["kind"].as_str(), said["status"].as_u64()), (Some(18), Some("table"), Some(404)), "{command:?}: {ran:?}");
        assert!(said["error"].as_str().unwrap().contains("'siglake.acme.nope' not found"), "{command:?}: {said}");
        assert_eq!(said["hint"], "siglake tables lists the tables there are", "{command:?}");
        assert_eq!(firsts(&fake).len(), 1, "{command:?}");
    }
}

#[test]
fn a_table_that_is_not_there_as_a_reader_of_1_0_0_says_it() {
    // A question it could not answer: the reader's list says whether it was the table, to a program as to a person.
    for more in [vec![], vec!["--errors", "json"]] {
        let fake = Fake::apart(vec![no_answer(), listed()]);
        let ran = ran(siglake(&[&["describe", "acme.nope", "--endpoint", &fake.url()], &more[..]].concat()), WAIT);
        let said = ran.failure();
        assert_eq!((ran.code, said["kind"].as_str(), said["reader_kind"].as_str(), said["status"].as_u64()), (Some(18), Some("table"), Some("question"), Some(400)), "{ran:?}");
        assert_eq!(said["error"], "no table named \"acme.nope\"", "{said}");
        assert!(said["hint"].as_str().unwrap().contains("acme.logs, acme.traces"), "{said}");
        assert_eq!(firsts(&fake), ["POST /api/v1/sql HTTP/1.1", "GET /api/v1/tables HTTP/1.1"]);
    }
    // A table that is there, described and refused for something else: the reader's own words stand.
    let fake = Fake::apart(vec![reply(whole("400 Bad Request", "application/json", "", "{\"error\":\"the reader's own words\",\"kind\":\"question\"}")), listed()]);
    let ran = ran(siglake(&["describe", "acme.logs", "--endpoint", &fake.url()]), WAIT);
    assert_eq!((ran.code, ran.failure()["error"].as_str()), (Some(3), Some("the reader's own words")), "{ran:?}");
    // And a question that names such a table is a question it could not answer, as it was.
    let fake = Fake::apart(vec![no_answer()]);
    let ran = common::ran(siglake(&["sql", "select count(*) from acme.nope", "--endpoint", &fake.url()]), WAIT);
    assert_eq!((ran.code, ran.failure()["kind"].as_str()), (Some(3), Some("question")), "{ran:?}");
}

#[test]
fn the_mcp_server_tells_a_model_of_a_table_that_is_not_there_from_either_reader() {
    run(async {
        // From 1.0.1: one request, and where the tables are to be had.
        let fake = Fake::start(vec![no_table(), listed()]).await;
        let server = Server::new(fake.client(None), Limits::default(), 0);
        let (result, said) = called(&server, "describe_table", json!({"table": "acme.nope"})).await;
        assert_eq!((result["isError"].as_bool(), said["kind"].as_str(), said["error"].as_str()), (Some(true), Some("table"), Some("no table named \"acme.nope\"")), "{said}");
        assert_eq!(said["hint"], "list_tables has them all", "{said}");
        assert_eq!(fake.requests().len(), 1);

        // A question or a plan that names it: the reader's words, and the same kind.
        for (tool, arguments) in [("query_sql", json!({"sql": "select count(*) from acme.nope"})), ("explain_query", json!({"sql": "select count(*) from acme.nope"}))] {
            let fake = Fake::start(vec![no_table()]).await;
            let server = Server::new(fake.client(None), Limits::default(), 0);
            let (result, said) = called(&server, tool, arguments).await;
            assert_eq!((result["isError"].as_bool(), said["kind"].as_str()), (Some(true), Some("table")), "{tool}: {said}");
            assert!(said["error"].as_str().unwrap().contains("'siglake.acme.nope' not found") && said["hint"].as_str().unwrap().contains("list_tables"), "{tool}: {said}");
            assert_eq!(fake.requests().len(), 1, "{tool}");
        }

        // The list of attributes is asked for at a path neither has: what to ask instead is said.
        let fake = Fake::start(vec![no_such_path(), no_table()]).await;
        let server = Server::new(fake.client(None), Limits::default(), 0);
        let (_, said) = called(&server, "find_attributes", json!({"table": "acme.logs"})).await;
        assert!(said["kind"] == "request" && said["hint"].as_str().unwrap().contains("query_sql"), "{said}");
        let (_, said) = called(&server, "find_attributes", json!({"table": "acme.nope"})).await;
        assert_eq!((said["kind"].as_str(), said["error"].as_str()), (Some("table"), Some("no table named \"acme.nope\"")), "{said}");

        // From 1.0.0: the reader's list says it was the table, and the tables there are go with it.
        let fake = Fake::start(vec![no_answer(), listed()]).await;
        let server = Server::new(fake.client(None), Limits::default(), 0);
        let (result, said) = called(&server, "describe_table", json!({"table": "acme.nope"})).await;
        assert_eq!((result["isError"].as_bool(), said["kind"].as_str(), said["reader_kind"].as_str()), (Some(true), Some("table"), Some("question")), "{said}");
        assert!(said["hint"].as_str().unwrap().contains("acme.logs, acme.traces"), "{said}");
        assert_eq!(fake.requests().len(), 2);
    });
}

#[test]
fn a_table_drawn_for_a_person_says_how_long_it_keeps_its_rows_where_the_reader_does() {
    let columns = || {
        let lines = "{\"columns\":[\"column_name\",\"data_type\",\"is_nullable\"]}\n{\"rows\":[{\"column_name\":\"body\",\"data_type\":\"Utf8\",\"is_nullable\":\"NO\"}]}\n{\"row_count\":1,\"truncated\":false,\"stats\":{}}\n";
        reply(chunked("200 OK", "application/x-ndjson", &[lines], &[]))
    };
    let kept = |seconds: &str| reply(whole("200 OK", "application/json", "", &format!("{{\"name\":\"acme.logs\",\"workspace\":\"acme\",\"table\":\"logs\",\"retention_seconds\":{seconds}}}")));
    let asks = |fake: &Fake, more: &[&str]| ran(siglake(&[&["describe", "acme.logs", "--endpoint", &fake.url()], more].concat()), WAIT);
    for (seconds, said) in [("2592000", "the table keeps its rows for 30 days"), ("0", "the table keeps its rows for ever"), ("null", "does not say how long it keeps its rows")] {
        let fake = Fake::apart(vec![columns(), kept(seconds)]);
        let ran = asks(&fake, &["--format", "table", "--errors", "text"]);
        assert!(ran.code == Some(0) && ran.out().contains("body") && ran.err.contains(said), "{seconds}: {ran:?}");
        assert_eq!(firsts(&fake), ["POST /api/v1/sql HTTP/1.1", "GET /api/v1/tables/acme.logs HTTP/1.1"]);
    }
    // The name is the table's own, whatever letters a path has a use for are in it.
    let fake = Fake::apart(vec![columns(), kept("3600")]);
    let ran = ran(siglake(&["describe", "acme.a/b 5%?", "--endpoint", &fake.url(), "--format", "table", "--errors", "text"]), WAIT);
    assert!(ran.code == Some(0) && ran.err.contains("for 1 hour"), "{ran:?}");
    assert_eq!(firsts(&fake), ["POST /api/v1/sql HTTP/1.1", "GET /api/v1/tables/acme.a%2Fb%205%25%3F HTTP/1.1"]);
    let fake = Fake::apart(vec![columns(), kept("3600")]);
    let ran = asks(&fake, &["--format", "table", "--errors", "json"]);
    let said: Value = serde_json::from_str(ran.err.trim()).unwrap();
    assert_eq!((said["notice"].as_str(), said["retention_seconds"].as_u64()), (Some("retention"), Some(3600)), "{ran:?}");
    // A reader before 1.0.3 has no such address: the columns are there, and nothing is made up.
    let no_such_path = reply(whole("404 Not Found", "application/json", "", "{\"error\":\"no such path\",\"kind\":\"request\"}"));
    let fake = Fake::apart(vec![columns(), no_such_path]);
    let ran = asks(&fake, &["--format", "table", "--errors", "text"]);
    assert!(ran.code == Some(0) && ran.out().contains("body") && ran.err.is_empty(), "{ran:?}");
    // To a program, and to one who wants to be told nothing, one request and the columns.
    for more in [&["--format", "ndjson"][..], &["--format", "table", "--quiet"]] {
        let fake = Fake::apart(vec![columns(), kept("3600")]);
        let ran = asks(&fake, more);
        assert!(ran.code == Some(0) && ran.err.is_empty() && fake.requests().len() == 1, "{more:?}: {ran:?}");
    }
}
