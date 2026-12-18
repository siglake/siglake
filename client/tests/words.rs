//! What a reader says is written by other systems: nothing of it that a
//! terminal would act on or hide is written for a person as itself.

mod common;

use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use siglake_client::failure::{Failure, Kind};
use siglake_client::render::plain;

const WAIT: Duration = Duration::from_secs(20);
/// An escape that clears a terminal, the same begun by its one 8-bit
/// character, text turned around, and a character that takes no room.
const AWKWARD: &str = "\u{1b}[2J\u{9b}31m \u{202e}txt.exe\u{200b}";

/// Nothing a terminal acts on or hides is in `text` but the ends of its lines.
fn fit_for_a_terminal(text: &str) -> bool {
    !text.chars().any(|c| (c.is_control() && c != '\n') || matches!(c, '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}' | '\u{feff}'))
}

#[test]
fn text_turned_around_and_text_that_takes_no_room_are_shown_as_escapes() {
    assert_eq!(plain("evil\u{202e}txt.exe a\u{200b}b\u{2066}c\u{2069}\u{feff}"), "evil\\u{202e}txt.exe a\\u{200b}b\\u{2066}c\\u{2069}\\u{feff}");
    assert_eq!(plain("a\u{9b}31mb\u{85}c\u{7f}"), "a\\u{9b}31mb\\u{85}c\\u{7f}");
}

#[test]
fn a_failures_words_are_fit_for_a_terminal_in_words_and_as_json() {
    let message = format!("Schema error: no field named {AWKWARD}\nValid fields are a, b");
    let failure = Failure::new(Kind::Question, message.clone()).hint(format!("the tables are: acme.{AWKWARD}, acme.logs\u{7f}\u{85}"));
    let text = failure.to_text();
    assert!(fit_for_a_terminal(&text), "{text:?}");
    assert_eq!(text.lines().count(), 2, "the words on one line and the hint on its own: {text:?}");
    assert!(text.contains("\\u{1b}[2J\\u{9b}31m \\u{202e}txt.exe\\u{200b}\\nValid fields"), "{text:?}");

    let line = failure.to_json();
    assert!(fit_for_a_terminal(&line) && !line.contains('\n'), "{line:?}");
    assert!(line.contains("\\u001b[2J\\u009b31m \\u202etxt.exe\\u200b") && line.contains("\\u007f\\u0085"), "{line}");
    let said: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(said["error"].as_str(), Some(message.as_str()), "and the line says what was said");
}

#[test]
fn a_readers_refusal_is_fit_for_a_terminal_whichever_way_it_is_said() {
    let words = format!("SQL error: {AWKWARD} is not a statement");
    let refusal = whole("400 Bad Request", "application/json", "", &json!({"error": words, "kind": "question"}).to_string());
    let fake = Fake::apart(vec![reply(refusal)]);
    for command in [vec!["sql", "selec 1"], vec!["explain", "selec 1"], vec!["describe", "acme.logs"], vec!["tables"]] {
        let in_words = ran(siglake(&[&command[..], &["--endpoint", &fake.url(), "--errors", "text"]].concat()), WAIT);
        assert_eq!(in_words.code, Some(3), "{command:?}: {in_words:?}");
        assert!(fit_for_a_terminal(&in_words.err), "{command:?}: {:?}", in_words.err);
        assert!(in_words.err.contains("SQL error: \\u{1b}[2J\\u{9b}31m \\u{202e}txt.exe\\u{200b} is not a statement"), "{command:?}: {:?}", in_words.err);

        let as_json = ran(siglake(&[&command[..], &["--endpoint", &fake.url(), "--errors", "json"]].concat()), WAIT);
        assert_eq!(as_json.code, Some(3), "{command:?}: {as_json:?}");
        assert!(fit_for_a_terminal(&as_json.err), "{command:?}: {:?}", as_json.err);
        assert_eq!(as_json.failure()["error"].as_str(), Some(words.as_str()), "{command:?}");
    }
}

#[test]
fn status_shows_a_readers_words_on_a_line_each_and_a_short_piece_of_what_is_not_ready() {
    // What answers 503 in plain text at /readyz may be a reader, and may be
    // something in front of one, with a page of its own.
    let page = format!("upstream connect error {AWKWARD}\n{}", "the gateway's own long account of itself. ".repeat(60));
    let not_ready = whole("503 Service Unavailable", "text/plain", "", &page);
    let metrics = whole("200 OK", "text/plain", "", &format!("siglake_query_build_info{{version=\"1.0.1{AWKWARD}\",commit=\"abc\u{1b}]0;title\u{7}\"}} 1\n"));
    let refusal = whole("401 Unauthorized", "application/json", "", &json!({"error": format!("no token {AWKWARD}"), "kind": "token"}).to_string());
    // A reader from 1.0.1 says its release at a path of its own, and a reader of 1.0.0, which has no such path,
    // at /metrics: what either says is shown the same way.
    let version = whole("200 OK", "application/json", "", &json!({"program": "siglake-query", "version": format!("1.0.1{AWKWARD}"), "commit": "abc\u{1b}]0;title\u{7}"}).to_string());
    let no_such_path = whole("404 Not Found", "application/json", "", &json!({"error": "no such path", "kind": "request"}).to_string());
    let replies = |of_1_0_0: bool| match of_1_0_0 {
        false => vec![reply(not_ready.clone()), reply(version.clone()), reply(refusal.clone())],
        true => vec![reply(not_ready.clone()), reply(no_such_path.clone()), reply(metrics.clone()), reply(refusal.clone())],
    };

    for of_1_0_0 in [false, true] {
        let fake = Fake::apart(replies(of_1_0_0));
        let ran_text = ran(siglake(&["status", "--endpoint", &fake.url(), "--errors", "text"]), WAIT);
        assert_eq!(ran_text.code, Some(16), "{ran_text:?}");
        let out = ran_text.out();
        assert!(fit_for_a_terminal(&out) && fit_for_a_terminal(&ran_text.err), "{out:?} {:?}", ran_text.err);
        assert_eq!(out.lines().count(), 5, "a line each: {out}");
        let ready = out.lines().find(|line| line.starts_with("ready ")).unwrap();
        assert!(ready.starts_with("ready     no: upstream connect error \\u{1b}[2J") && ready.ends_with('…'), "{ready}");
        assert!(ready.chars().count() < 260, "a short piece of it: {} characters", ready.chars().count());
        assert!(out.contains("reader    1.0.1\\u{1b}[2J") && out.contains("(abc\\u{1b}]0;title\\u{7})"), "{out}");
        assert!(out.contains("asking    refused without a token: no token \\u{1b}[2J"), "{out}");
        assert!(ran_text.err.contains("is not ready: upstream connect error \\u{1b}[2J") && ran_text.err.len() < 600, "{:?}", ran_text.err);
    }

    let fake = Fake::apart(replies(false));
    let ran_json = ran(siglake(&["status", "--json", "--endpoint", &fake.url(), "--errors", "json"]), WAIT);
    assert_eq!(ran_json.code, Some(16), "{ran_json:?}");
    assert!(fit_for_a_terminal(&ran_json.out()) && fit_for_a_terminal(&ran_json.err), "{:?} {:?}", ran_json.out(), ran_json.err);
    let said: Value = serde_json::from_str(&ran_json.out()).unwrap();
    assert_eq!(said["reader"]["version"].as_str(), Some(format!("1.0.1{AWKWARD}").as_str()), "the object says what the reader said");
    assert_eq!(said["not_ready"].as_str().unwrap().chars().count(), 161, "160 characters and the mark that there were more");
}

#[test]
fn what_is_not_for_a_person_is_the_readers_bytes() {
    // Standard output that is not a terminal: a program reads it, and is given what the reader sent.
    let plan = format!("ProjectionExec: expr=[{AWKWARD}]\n  AggregateExec\r\n");
    let fake = Fake::apart(vec![reply(whole("200 OK", "text/plain", "", &plan))]);
    let ran = ran(siglake(&["explain", "select 1", "--endpoint", &fake.url()]), WAIT);
    assert_eq!((ran.code, ran.out()), (Some(0), plan));
}
