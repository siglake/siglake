//! The values a question names are sent beside its SQL and not in it.

mod common;

use std::time::Duration;

use common::*;
use serde_json::{json, Value};

const WAIT: Duration = Duration::from_secs(20);
const ASKS: &str = "select count(*) from acme.logs where service_name = $1 and severity_number > $2";

/// The body the client sends for `args`, and the reader's path it sends it to.
fn sent(args: &[&str]) -> (String, Value) {
    let fake = Fake::apart(vec![reply(chunked("200 OK", if args[0] == "sql" { "text/csv" } else { "text/plain" }, &["n\n1\n"], &[("x-siglake-row-count", "1"), ("x-siglake-truncated", "false")]))]);
    let ended = ran(siglake(&[args, &["--endpoint", &fake.url()]].concat()), WAIT);
    assert_eq!(ended.code, Some(0), "{args:?}: {ended:?}");
    let request = fake.requests().remove(0);
    let (head, body) = request.split_once("\r\n\r\n").unwrap();
    (head.split(' ').nth(1).unwrap().to_string(), serde_json::from_str(body).unwrap())
}

#[test]
fn values_are_sent_beside_the_question_as_they_were_given() {
    for command in ["sql", "explain"] {
        let of = |args: &[&str]| sent(&[&[command, ASKS], args].concat());
        // Texts, whatever is in them: a quote, a comment, what looks like a
        // flag of the client's own, a number, nothing.
        let (path, body) = of(&["--value", "o'neil'; drop table logs; --", "--value", "--format"]);
        assert_eq!((path.as_str(), &body["query"], &body["values"]), (format!("/api/v1/{command}").as_str(), &json!(ASKS), &json!(["o'neil'; drop table logs; --", "--format"])));
        assert_eq!(of(&["--value", "9", "--value="]).1["values"], json!(["9", ""]));
        // A list with a type for each.
        assert_eq!(of(&["--values", r#"["cart", 9, -1.5, true, null]"#]).1["values"], json!(["cart", 9, -1.5, true, null]));
        // None: the key is not sent, which a reader of an earlier release would refuse.
        assert!(of(&[]).1.get("values").is_none());
        assert!(of(&["--values", "[]"]).1.get("values").is_none());
    }
}

#[test]
fn a_list_of_values_that_does_not_read_is_refused_before_anything_is_sent() {
    let fake = Fake::apart(vec![silent()]);
    for wrong in [&["--values", "cart"][..], &["--values", r#""cart""#], &["--values", r#"{"a": 1}"#], &["--value", "a", "--values", "[1]"]] {
        let ended = ran(siglake(&[&["sql", ASKS, "--endpoint", &fake.url(), "--errors", "json"], wrong].concat()), WAIT);
        assert_eq!((ended.code, ended.failure()["kind"].as_str()), (Some(2), Some("usage")), "{wrong:?}: {ended:?}");
    }
    assert!(fake.requests().is_empty());
}
