//! Tests of the numbers of a typed attribute that SQL holds equal and an
//! index lists apart: a zero is one number, and is stored with the sign it
//! was sent with.

use std::path::Path;

use siglake::batch::{col, typed_base, Shape, Signal};
use siglake::iceberg::TableOptions;
use siglake::index::Attributes;
use siglake::parquet_out::ParquetOptions;

use crate::short::tests::{made_as, put_with};
use crate::{Engine, Options};

/// Twenty rows of each ratio: an index lists the rows of a value of an
/// attribute under a term where sixteen hold it.
const ROWS: usize = 160;
const FIRST_NS: i64 = 1_700_000_000_000_000_000;
/// What a row's attribute `ratio` is: the next of these, and in every eighth
/// row there is none.
const RATIOS: [Option<f64>; 8] = [Some(0.0), Some(-0.0), Some(1.5), Some(f64::NAN), Some(f64::INFINITY), Some(f64::NEG_INFINITY), Some(-1.5), None];

/// The rows whose ratio is one `of` is true of, of those that have one that
/// is a number.
fn where_ratio(of: fn(f64) -> bool) -> Vec<usize> {
    (0..ROWS).filter(|row| RATIOS[row % 8].is_some_and(|ratio| !ratio.is_nan() && of(ratio))).collect()
}

/// `ROWS` rows of `signal`, each under a resource and a scope of its own that
/// say the attributes the row says. The first two say `once` as well, a zero
/// of each sign: too few rows for an index to list them under a term.
fn request(signal: Signal) -> String {
    let number = |value: f64| match value {
        _ if value.is_nan() => serde_json::json!({"doubleValue": "NaN"}),
        _ if value.is_infinite() => serde_json::json!({"doubleValue": if value > 0.0 { "Infinity" } else { "-Infinity" }}),
        _ => serde_json::json!({"doubleValue": value}),
    };
    let each: Vec<serde_json::Value> = (0..ROWS)
        .map(|row| {
            let mut said = Vec::new();
            if let Some(ratio) = RATIOS[row % 8] {
                said.push(serde_json::json!({"key": "ratio", "value": number(ratio)}));
            }
            if row < 2 {
                said.push(serde_json::json!({"key": "once", "value": number([0.0, -0.0][row])}));
            }
            let at = (FIRST_NS + row as i64 * 1_000_000_000).to_string();
            let (resource, scope) = (serde_json::json!({"attributes": said}), serde_json::json!({"name": "s", "attributes": said}));
            match signal {
                Signal::Logs => serde_json::json!({"resource": resource, "scopeLogs": [{"scope": scope, "logRecords": [{"timeUnixNano": at, "severityText": "INFO", "severityNumber": 9, "body": {"stringValue": format!("row {row}")}, "attributes": said}]}]}),
                Signal::Traces => serde_json::json!({"resource": resource, "scopeSpans": [{"scope": scope, "spans": [{"traceId": format!("{:032x}", row + 1), "spanId": format!("{:016x}", row + 1), "name": "GET /", "startTimeUnixNano": at, "endTimeUnixNano": at, "attributes": said}]}]}),
                Signal::Metrics => serde_json::json!({"resource": resource, "scopeMetrics": [{"scope": scope, "metrics": [{"name": "m", "gauge": {"dataPoints": [{"timeUnixNano": at, "asDouble": 1.0, "attributes": said}]}}]}]}),
            }
        })
        .collect();
    let of = match signal {
        Signal::Logs => "resourceLogs",
        Signal::Traces => "resourceSpans",
        Signal::Metrics => "resourceMetrics",
    };
    serde_json::json!({of: each}).to_string()
}

/// A reader of a table `t` of the rows of `signal`, whose index holds the
/// values of every attribute or of none, and the maps of doubles it has.
async fn reader(dir: &Path, signal: Signal, shape: Shape, indexed: bool) -> (Engine, Vec<String>) {
    let mut rows = siglake::otlp::Rows::new(shape);
    assert_eq!(rows.decode(&siglake::otlp_json::to_protobuf(signal, request(signal).as_bytes()).unwrap()), ROWS);
    let rows = rows.finish().0;
    let attributes = if indexed { Attributes::All } else { Attributes::None };
    let (location, store, mut table) = made_as(dir, "t", TableOptions { shape, fields: true, attributes, ..TableOptions::default() }).await;
    let set = format!("time-buckets,group-counts,seg3,positions,fields,minutes{}", if indexed { ",attributes" } else { "" });
    put_with(&store, &mut table, "only", &rows, shape, false, &ParquetOptions::default(), &set).await;
    let named = |of: Shape| if shape == of { vec!["t".to_string()] } else { Vec::new() };
    let options = Options { traces_tables: named(Shape::Traces), metrics_tables: named(Shape::Metrics), ..Options::default() };
    let maps = shape.schema().fields().iter().map(|field| field.name().clone()).filter(|name| name.ends_with("_double") && typed_base(name).is_some()).collect();
    (Engine::with_catalog(&[("t".to_string(), location)], &options, None).unwrap(), maps)
}

/// The rows of `t` that `condition` holds of, by themselves and counted.
async fn found(engine: &Engine, condition: &str) -> Vec<usize> {
    let ask = async |sql: String| {
        let answer = engine.run(&sql).await.unwrap_or_else(|why| panic!("{sql}: {why:#}")).to_json().unwrap();
        serde_json::from_str::<serde_json::Value>(&answer).unwrap()["rows"].take()
    };
    let number = |value: &serde_json::Value| value.as_i64().or_else(|| value.as_str()?.parse().ok()).expect("a number");
    let rows = ask(format!("select {at} as at from t where {condition} order by at", at = col::TIMESTAMP_NS)).await;
    let rows: Vec<usize> = rows.as_array().unwrap().iter().map(|row| ((number(&row["at"]) - FIRST_NS) / 1_000_000_000) as usize).collect();
    let counted = ask(format!("select count(*) as n from t where {condition}")).await;
    assert_eq!(number(&counted[0]["n"]) as usize, rows.len(), "{condition}: counted and listed");
    rows
}

/// Each condition of `asked`, with `{}` for the attribute, of each map of
/// doubles of a table of each kind: it finds the rows it is true of where an
/// index holds the values, and those with it where none does. A NaN is found
/// where the rows say so.
async fn hold(what: &str, asked: &[(&str, fn(f64) -> bool)]) {
    for (signal, shape) in [(Signal::Logs, Shape::Otel), (Signal::Traces, Shape::Traces), (Signal::Metrics, Shape::Metrics)] {
        let dir = crate::kept::tests::scratch(&format!("{what}-{shape:?}"));
        let (by_index, maps) = reader(&dir.join("indexed"), signal, shape, true).await;
        let (by_rows, _) = reader(&dir.join("plain"), signal, shape, false).await;
        assert_eq!(maps.len(), 3, "{maps:?}");
        for map in &maps {
            for (condition, holds) in asked {
                let condition = condition.replace("{}", &format!("{map}['ratio']"));
                let read = found(&by_rows, &condition).await;
                let numbers: Vec<usize> = read.iter().copied().filter(|row| !RATIOS[row % 8].is_some_and(f64::is_nan)).collect();
                assert_eq!(numbers, where_ratio(*holds), "{shape:?}: {condition}, by the rows");
                assert_eq!(found(&by_index, &condition).await, read, "{shape:?}: {condition}, by the index");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// `0.0 = -0.0` is true, so a zero asked for with either sign is found with
/// both, whatever answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_zero_asked_for_with_either_sign_is_found_with_both() {
    hold(
        "zeros",
        &[
            ("{} = 0.0", |x| x == 0.0),
            ("{} = -0.0", |x| x == 0.0),
            ("{} = 0", |x| x == 0.0),
            ("0.0 = {}", |x| x == 0.0),
            ("{} in (0.0, 1.5)", |x| x == 0.0 || x == 1.5),
            ("{} in (-0.0, 1.5, -1.5)", |x| x == 0.0 || x.abs() == 1.5),
            ("{} in (0.0)", |x| x == 0.0),
            ("{} between 0.0 and 0.0", |x| x == 0.0),
            ("{} between -0.0 and -0.0", |x| x == 0.0),
            ("{} >= 0.0 and {} <= 0.0", |x| x == 0.0),
            ("{} >= -0.0 and {} <= -0.0", |x| x == 0.0),
            ("{} = 0.0 or {} = 1.5", |x| x == 0.0 || x == 1.5),
            ("{} = 0.0 and {} is not null", |x| x == 0.0),
            ("not ({} != 0.0)", |x| x == 0.0),
            ("not ({} <> -0.0)", |x| x == 0.0),
        ],
    )
    .await;
}

/// What was right of a zero, and of the other numbers, is so still.
#[tokio::test(flavor = "multi_thread")]
async fn other_conditions_on_an_attribute_that_is_a_double_find_what_they_found() {
    hold(
        "numbers",
        &[
            ("{} in (0.0, -0.0)", |x| x == 0.0),
            ("{} = 0.0 or {} = -0.0", |x| x == 0.0),
            ("{} + 0.0 = 0.0", |x| x == 0.0),
            ("{} between -0.0 and 0.0", |x| x == 0.0),
            ("{} between 0.0 and -0.0", |x| x == 0.0),
            ("{} is not distinct from 0.0", |x| x == 0.0),
            ("{} is distinct from 0.0 and {} is not null", |x| x != 0.0),
            ("{} != 0.0", |x| x != 0.0),
            ("{} != -0.0", |x| x != 0.0),
            ("not ({} = 0.0)", |x| x != 0.0),
            ("not ({} = -0.0)", |x| x != 0.0),
            ("not ({} = 0)", |x| x != 0.0),
            ("{} not in (0.0)", |x| x != 0.0),
            ("{} not in (0.0, 1.5)", |x| x != 0.0 && x != 1.5),
            ("{} not in (-0.0, 0.0)", |x| x != 0.0),
            ("not ({} in (-0.0, 1.5))", |x| x != 0.0 && x != 1.5),
            ("not ({} between 0.0 and 0.0)", |x| x != 0.0),
            ("{} not between 0.0 and 0.0", |x| x != 0.0),
            ("not ({} = 0.0 or {} = 1.5)", |x| x != 0.0 && x != 1.5),
            ("not ({} = 0.0 and {} is null)", |_| true),
            ("{} <= 0.0", |x| x <= 0.0),
            ("{} >= 0.0", |x| x >= 0.0),
            ("{} > 0.0", |x| x > 0.0),
            ("{} > -0.0", |x| x > 0.0),
            ("{} < 0.0", |x| x < 0.0),
            ("{} < -0.0", |x| x < 0.0),
            ("{} = 1.5", |x| x == 1.5),
            ("{} != 1.5", |x| x != 1.5),
            ("{} not in (1.5)", |x| x != 1.5),
            ("not ({} = 1.5)", |x| x != 1.5),
            ("{} in (1.5, -1.5)", |x| x.abs() == 1.5),
            ("{} = cast('infinity' as double)", |x| x == f64::INFINITY),
            ("{} = cast('-infinity' as double)", |x| x == f64::NEG_INFINITY),
            ("{} in (cast('-infinity' as double), 1.5)", |x| x == f64::NEG_INFINITY || x == 1.5),
            ("{} = cast('nan' as double)", |_| false),
            ("{} in (cast('nan' as double), 1.5)", |x| x == 1.5),
            ("{} != cast('nan' as double)", |_| true),
        ],
    )
    .await;
}

/// A zero that few rows hold is in no term of the index, and is found by the
/// file's keys: with either sign too. And the index answers for the rows it
/// lists: they are not read to be checked.
#[tokio::test(flavor = "multi_thread")]
async fn a_zero_that_few_rows_hold_is_found_with_either_sign() {
    let dir = crate::kept::tests::scratch("zeros-few");
    let (engine, maps) = reader(&dir, Signal::Logs, Shape::Otel, true).await;
    for map in &maps {
        for condition in ["{} = 0.0", "{} = -0.0", "{} in (0.0, 7.0)", "{} between 0.0 and 0.0"] {
            let few = condition.replace("{}", &format!("{map}['once']"));
            assert_eq!(found(&engine, &few).await, [0, 1], "{few}");
            let many = format!("select count(*) as n from t where {}", condition.replace("{}", &format!("{map}['ratio']")));
            let plan = engine.explained(&many, None).await.unwrap();
            assert!(!plan.contains("FilterExec"), "{many}\n{plan}");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
