//! Tests of what a question at fault is told, and of questions in order that
//! were told they had failed.

use std::sync::Arc;

use siglake::batch::Shape;

use crate::short::tests::{made, put_as, records};
use crate::{Engine, Options, Unanswered, Within};

/// A reader of a table `logs` of forty rows, and where the table is.
async fn reader(what: &str) -> (Arc<Engine>, std::path::PathBuf) {
    let dir = crate::kept::tests::scratch(what);
    let (location, store, mut table) = made(&dir, "logs").await;
    put_as(&store, &mut table, "only", &records(0, 40, "prompt"), Shape::Otel, false, &siglake::parquet_out::ParquetOptions::default()).await;
    (Arc::new(Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap()), dir)
}

/// A fault of the question's is told as one, in words that say what it is,
/// also where DataFusion says of it that it is a fault of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_question_at_fault_is_told_what_its_fault_is() {
    let (engine, dir) = reader("at-fault").await;
    for (sql, words) in [
        ("select severity_number between false and true as x from logs", "Failed to coerce types"),
        ("select body from logs where timestamp between 1 and 2", "BETWEEN"),
        ("select log_attributes between 1 and 2 as x from logs", "BETWEEN"),
        ("select [1] between 1 and 2 as x", "BETWEEN"),
        ("select array_slice([1, 2, 3], 1, 3, 2147483648) as x", "array_slice got invalid stride"),
        ("select array_slice([1, 2, 3], 1, 3, cast(severity_number as bigint) * 1000000000) as x from logs", "array_slice got invalid stride"),
        ("select nth_value(severity_number, 0) as x from logs", "nth_value counts from 1"),
        ("select nth_value(body, 0 order by timestamp) as x from logs group by service_name", "nth_value counts from 1"),
        ("select max(log_attributes) as x from logs", "want values that have an order"),
        ("select service_name, min(log_attributes) as x from logs group by service_name", "want values that have an order"),
        ("select min(map([1], [2])) as x", "want values that have an order"),
        ("select * from (values ((select 1)), (1)) t", "a query in the place of one value"),
        ("select * from (values ((select count(*) from logs)), (1)) t", "a query in the place of one value"),
        ("select map([1], ['a']) as m", "\"m\" has a map whose keys are Int64"),
        ("select map([severity_number], [body]) as m from logs", "whose keys are"),
        ("select [map([true], ['a'])] as m", "whose keys are Boolean"),
        ("select named_struct('of', map([1], ['a'])) as m", "whose keys are Int64"),
        ("select map(['a'], [map([1], ['b'])]) as m", "whose keys are Int64"),
    ] {
        for _ in 0..2 {
            let why = engine.run_within(sql, Within::default()).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
            assert!(matches!(why, Unanswered::Question(_)), "{sql}: {why:?}");
            let said = why.to_string();
            assert!(said.contains(words) && !said.contains("DataFusion's code"), "{sql}: {said}");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Nothing is wrong with these, and each was told that it had failed.
#[tokio::test(flavor = "multi_thread")]
async fn a_question_in_order_is_answered_whatever_its_functions_are_given() {
    let (engine, dir) = reader("in-order").await;
    for (sql, rows) in [
        ("select count(*) as n from logs where cardinality(map_entries(log_attributes)) = 4", r#"[{"n":40}]"#),
        ("select max(map_entries(resource_attributes)[1]['value']) as x from logs", r#"[{"x":"host-3"}]"#),
        ("select distinct e['key'] as k from (select unnest(map_entries(log_attributes)) as e from logs) q order by k", r#"[{"k":"model"},{"k":"prompt"},{"k":"sometimes"},{"k":"tool"}]"#),
        ("select map_entries(map(['a', 'b'], [1, null])) as x", r#"[{"x":[{"key":"a","value":1},{"key":"b"}]}]"#),
        ("select map_entries(resource_attributes) as x from logs order by timestamp limit 1", r#"[{"x":[{"key":"host.name","value":"host-0"}]}]"#),
        // A length below nothing is no text, whatever is constant and whatever is a column.
        ("select distinct lpad('a', -1, 'b') as a, lpad(body, -1, body) as b, rpad(body, severity_number - 100) as c, rpad(body, severity_number - 10, 'xy') as d from logs", r#"[{"a":"","b":"","c":"","d":""}]"#),
        ("select lpad(body, severity_number + 13, service_name) as l, rpad(body, severity_number + 13, service_name) as r, lpad(body, severity_number - 5, body) as c from logs order by timestamp limit 1", r#"[{"l":"svcall 000000 answered","r":"call 000000 answeredsv","c":"call"}]"#),
        // One that only cuts, and one that makes nothing: no room is wanted for it.
        ("select distinct length(lpad(body, cast(severity_number as bigint) * 200000000, '')) as l, lpad(body, cast(severity_number as bigint) * 200000000, null) as n, lpad(null, severity_number * 1000, body) as o from logs", r#"[{"l":20}]"#),
        ("select lpad('a', -1, null) as x, length(rpad('ä', 20000, 'é')) as l", r#"[{"l":20000}]"#),
        // As JSON is as text, of a column that is never null and of one that may be.
        ("select x, count(*) as n from (select cast(cast(severity_number as JSON) as bigint) as x from logs) q group by x", r#"[{"x":9,"n":40}]"#),
        ("select distinct cast(cast(severity_number as JSON) as varchar) as x from logs", r#"[{"x":"9"}]"#),
        ("select max(x) as x, count(x) as n from (select cast(cast(body as JSON) as varchar) as x from logs) q", r#"[{"x":"call 000039 answered","n":40}]"#),
        ("select cast('{\"a\":1}' as JSON) as x", r#"[{"x":"{\"a\":1}"}]"#),
        // What is grouped by a map's keys may be asked for with keys of text.
        ("select map([cast(1 as varchar)], ['a']) as m", r#"[{"m":{"1":"a"}}]"#),
    ] {
        for _ in 0..2 {
            let answer = engine.run_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{sql}: {why:?}")).to_json().unwrap();
            let (is, wanted): (serde_json::Value, serde_json::Value) = (serde_json::from_str(&answer).unwrap(), serde_json::from_str(rows).unwrap());
            assert_eq!(is["rows"], wanted, "{sql}");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A text padded to more than there is room for is refused before room for it
/// is asked for: one such question ended the reader.
#[tokio::test(flavor = "multi_thread")]
async fn a_text_padded_past_what_there_is_room_for_is_refused() {
    let (engine, dir) = reader("padded").await;
    for (sql, at_fault) in [
        ("select lpad(body, cast(severity_number as bigint) * 1000000000000000, body) as x from logs", true),
        ("select rpad(body, cast(severity_number as bigint) * 1000000000) as x from logs", true),
        ("select lpad(body, cast(severity_number as bigint) * 100000000, body) as x from logs", false),
        ("select rpad(body, 900000000, service_name) as x from logs", false),
    ] {
        let why = engine.run_within(sql, Within::default()).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
        let said = match at_fault {
            true => matches!(why, Unanswered::Question(_)) && why.to_string().contains("too large, maximum allowed length"),
            // More than a column holds of rows that are each in order is the reader's to refuse.
            false => matches!(why, Unanswered::Memory(_)) && why.to_string().starts_with(crate::TOO_MUCH_TEXT),
        };
        assert!(said, "{sql}: {why:?}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
