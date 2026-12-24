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
        // A zone nobody knows, whatever first has to do with it.
        ("select from_unixtime(severity_number, 'Europe/Pariss') as t from logs", "Europe/Pariss"),
        ("select [from_unixtime(severity_number, 'Europe/Pariss')] as t from logs", "Europe/Pariss"),
        ("select arrow_cast(timestamp, 'Timestamp(Microsecond, Some(\"Europe/Pariss\"))') as t from logs", "Europe/Pariss"),
        ("select max(arrow_cast(timestamp, 'Timestamp(Microsecond, Some(\"nowhere\"))')) as t from logs", "nowhere"),
        ("select timestamp at time zone 'nowhere' as t from logs", "nowhere"),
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

/// A fault of the reader's own is not told to the asker as theirs, however
/// like it is said: the words of each kind that is theirs are looked for whole.
#[test]
fn a_fault_of_the_readers_is_not_told_as_the_questions() {
    use datafusion::error::DataFusionError as E;
    for (said, askers) in [
        ("Failed to coerce types Int64 and Boolean in BETWEEN expression", true),
        ("Failed to coerce types Int64, Boolean and Utf8 in BETWEEN expression", true),
        ("Failed to coerce types of a join's sides", false),
        ("array_slice got invalid stride: 2147483648", true),
        ("array_slice got invalid stride: 0, and lost its list", false),
        ("Assertion failed: n != 0: Nth value indices are 1 based. 0 is invalid index", true),
        ("Nth value indices are 1 based", false),
        ("Min/Max accumulator not implemented for type Map(\"entries\": non-null Struct(), unsorted)", true),
        ("Min/Max accumulator not implemented for type Decimal256(76, 0)", false),
        // Said of any plan whose queries were not run before it: told as the question's only where a row of `values` has one.
        ("ScalarSubqueryExpr evaluated before the subquery was executed", false),
        ("could not cast array of type LargeUtf8 to arrow_array::array::byte_array::GenericByteArray<arrow_array::types::GenericStringType<i32>>", false),
    ] {
        let why = Unanswered::of(E::Internal(said.to_string()));
        assert_eq!(matches!(why, Unanswered::Question(_)), askers, "{said}: {why:?}");
        assert!(askers || matches!(why, Unanswered::Failed(_)), "{said}: {why:?}");
    }
}

/// A query's value wanted before the query was run is the question's fault
/// where a row of its `values` has the query, and nowhere else.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_row_of_values_with_a_query_wants_it_too_early() {
    use datafusion::error::DataFusionError as E;
    let (engine, dir) = reader("too-early").await;
    for (sql, its_own) in [
        ("select * from (values ((select 1)), (1)) t", true),
        ("select * from logs where severity_number in (select x from (values (1), (length((select max(body) from logs)))) t(x))", true),
        ("select (select 1) as x, * from (values (1), (2)) t", false),
        ("select (select max(body) from logs) as x", false),
    ] {
        let plan = engine.ctx.state().create_logical_plan(sql).await.unwrap();
        let early = E::Internal("ScalarSubqueryExpr evaluated before the subquery was executed".to_string());
        assert_eq!(crate::wants_a_query_first(&early, &plan), its_own, "{sql}");
        assert!(!crate::wants_a_query_first(&E::Internal("another".to_string()), &plan), "{sql}");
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
        // Of a text that is null there is none to pad, whatever it was to be padded to and with.
        ("select lpad(null, 3000000000 + severity_number) as x, rpad(body, 3000000000 + severity_number, null) as y, body from logs order by timestamp limit 1", r#"[{"body":"call 000000 answered"}]"#),
        ("select lpad(cast(null as varchar), 3000000000) as x, length(lpad(body, 5, 'é')) as l, rpad(body, 23, '😀é') as r, lpad('aé', 4, '日') as c from logs order by timestamp limit 1", r#"[{"l":5,"r":"call 000000 answered😀é😀","c":"日日aé"}]"#),
        // As JSON is as text, of a column that is never null and of one that may be.
        ("select x, count(*) as n from (select cast(cast(severity_number as JSON) as bigint) as x from logs) q group by x", r#"[{"x":9,"n":40}]"#),
        ("select distinct cast(cast(severity_number as JSON) as varchar) as x from logs", r#"[{"x":"9"}]"#),
        ("select max(x) as x, count(x) as n from (select cast(cast(body as JSON) as varchar) as x from logs) q", r#"[{"x":"call 000039 answered","n":40}]"#),
        ("select cast('{\"a\":1}' as JSON) as x", r#"[{"x":"{\"a\":1}"}]"#),
        // Two kinds of text are compared as one, whichever comes first.
        ("select levenshtein(body, arrow_cast('call 000000', 'LargeUtf8')) as a, levenshtein(arrow_cast('call 000000', 'LargeUtf8'), body) as b, levenshtein('kitten', arrow_cast('sitting', 'LargeUtf8')) as c, levenshtein(arrow_cast(body, 'Utf8View'), arrow_cast('x', 'LargeUtf8')) as d, levenshtein(body, arrow_cast(null, 'LargeUtf8')) as e from logs order by timestamp limit 1", r#"[{"a":9,"b":9,"c":3,"d":20}]"#),
        ("select distinct levenshtein(arrow_cast(body, 'LargeUtf8'), body) as a from logs", r#"[{"a":0}]"#),
        ("select from_unixtime(severity_number, 'Europe/Paris') as t from logs limit 1", r#"[{"t":"1970-01-01T01:00:09+01:00"}]"#),
        ("select count(*) as n from (select from_unixtime(severity_number, 'Europe/Pariss') as t from logs) q", r#"[{"n":40}]"#),
        ("select * from (values ((select 1)), (1)) t limit 0", "[]"),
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
        // Fewer characters than a column holds bytes, and more bytes.
        ("select count(x) as n from (select lpad(body, 15000000, '😀') as x from logs) q", false),
        ("select count(x) as n from (select lpad(body, 30000000, 'é') as x from logs) q", false),
        ("select count(x) as n from (select rpad(body, 20000000, '日') as x from logs) q", false),
        ("select count(x) as n from (select lpad(body, 2500000 * severity_number, 'a😀') as x from logs) q", false),
        ("select length(rpad('a', 600000000, '😀')) as x", false),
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

/// What is damaged in the store is named to whoever asks: the data file whose
/// page cannot be read, whichever step of the question reads it, and the
/// index whose footer does not say where the index is.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_file_is_named_where_a_question_fails_by_it() {
    use parquet::file::metadata::ParquetMetaDataReader;
    let (engine, dir) = reader("damaged-page").await;
    let at = dir.join("logs/data/only.parquet");
    let file = std::fs::read(&at).unwrap();
    let footer = ParquetMetaDataReader::new().parse_and_finish(&bytes::Bytes::from(file.clone())).unwrap();
    let damaged = |column: &str| {
        let mut file = file.clone();
        for column in footer.row_groups().iter().flat_map(|group| group.columns()).filter(|of| of.column_path().string() == column) {
            let (from, len) = column.byte_range();
            // The page itself, after its header.
            file[(from + len / 2) as usize..(from + len) as usize].fill(0xa5);
        }
        file
    };
    // A fault of the question's, met while the file is read, is not the file's.
    let why = engine.run_within("select body from logs where cast(body as bigint) = 1", Within::default()).await.err().unwrap();
    assert!(matches!(why, Unanswered::Question(_)) && !why.to_string().contains("only.parquet"), "{why:?}");
    for (column, sql) in [
        ("body", "select body from logs"),
        ("body", "select severity_number from logs where length(body) = 3"),
        ("body", "select body from logs order by timestamp desc limit 3"),
        ("body", "select count(distinct body) as n from logs"),
        ("timestamp", "select timestamp from logs order by timestamp"),
        ("timestamp", "select body from logs order by timestamp desc limit 3"),
        ("service_name", "select service_name, count(*) as n from logs group by service_name"),
    ] {
        std::fs::write(&at, damaged(column)).unwrap();
        // A reader that kept nothing of the file as it was.
        let engine = Engine::with_catalog(&[("logs".to_string(), format!("file://{}", dir.join("logs").display()))], &Options::default(), None).unwrap();
        let why = engine.run_within(sql, Within::default()).await.err().unwrap_or_else(|| panic!("{sql} was answered of a damaged {column}"));
        assert!(matches!(why, Unanswered::Failed(_)), "{sql}: {why:?}");
        assert_eq!(why.to_string().matches("data/only.parquet").count(), 1, "{sql}: {why}");
    }
    std::fs::write(&at, &file).unwrap();
    let index = dir.join("logs/index/only.puffin");
    let whole = std::fs::read(&index).unwrap();
    for key in ["\"offset\"", "\"length\"", "\"blobs\"", "\"type\""] {
        let mut file = whole.clone();
        let at = (0..file.len() - key.len()).rev().filter(|at| &file[*at..at + key.len()] == key.as_bytes()).last().unwrap();
        file[at + 2] ^= 1;
        std::fs::write(&index, file).unwrap();
        let engine = Engine::with_catalog(&[("logs".to_string(), format!("file://{}", dir.join("logs").display()))], &Options::default(), None).unwrap();
        let why = engine.run_within("select body from logs where word_terms(body, 'answered 000007')", Within::default()).await.err().unwrap_or_else(|| panic!("answered with {key} damaged"));
        assert!(matches!(why, Unanswered::Failed(_)) && why.to_string().contains("index/only.puffin"), "{key}: {why:?}");
    }
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}
