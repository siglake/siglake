//! One request written twice from the same words, as protobuf and as JSON, by what is written here and not by the product: both have to be
//! the same rows, and each row what was said. What a decoder gets wrong the same way however it is asked shows here only.

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Float64Type, Int64Type};
use siglake::batch::Signal;
use siglake::otlp::Rows;

use crate::{put_number, Drawn};

const NUMBERS: [i64; 12] = [0, 1, -1, 255, 1 << 31, (1 << 53) - 1, 1 << 53, (1 << 53) + 1, -(1 << 53) - 1, 1_234_567_890_123_456_789, i64::MAX, i64::MIN];
const TIME: i64 = 1_760_000_000_000_000_000;

/// A message as both forms have it: its bytes, and what stands between its braces.
#[derive(Default)]
struct Both {
    bytes: Vec<u8>,
    json: String,
}

impl Both {
    fn name(&mut self, name: &str) {
        self.json.push_str(if self.json.is_empty() { "" } else { "," });
        self.json.push_str(&format!("\"{name}\":"));
    }

    fn bytes(&mut self, number: u8, body: &[u8]) {
        put_number(&mut self.bytes, u64::from(number) << 3 | 2);
        put_number(&mut self.bytes, body.len() as u64);
        self.bytes.extend_from_slice(body);
    }

    fn text(&mut self, number: u8, name: &str, text: &str) {
        self.bytes(number, text.as_bytes());
        self.name(name);
        self.json.push_str(&serde_json::to_string(text).unwrap());
    }

    fn message(&mut self, number: u8, name: &str, inner: &Both) {
        self.bytes(number, &inner.bytes);
        self.name(name);
        self.json.push_str(&format!("{{{}}}", inner.json));
    }

    fn messages(&mut self, number: u8, name: &str, inner: &[Both]) {
        if inner.is_empty() {
            return;
        }
        inner.iter().for_each(|one| self.bytes(number, &one.bytes));
        self.name(name);
        self.json.push_str(&format!("[{}]", inner.iter().map(|one| format!("{{{}}}", one.json)).collect::<Vec<_>>().join(",")));
    }

    fn eight(&mut self, number: u8, name: &str, value: u64, said: &str) {
        put_number(&mut self.bytes, u64::from(number) << 3 | 1);
        self.bytes.extend_from_slice(&value.to_le_bytes());
        self.name(name);
        self.json.push_str(said);
    }

    fn time(&mut self, number: u8, name: &str, at: i64) {
        self.eight(number, name, at as u64, &format!("\"{at}\""));
    }

    fn whole(&mut self, number: u8, name: &str, value: i64, as_text: bool) {
        put_number(&mut self.bytes, u64::from(number) << 3);
        put_number(&mut self.bytes, value as u64);
        self.name(name);
        self.json.push_str(&if as_text { format!("\"{value}\"") } else { value.to_string() });
    }
}

/// What a row has to have.
struct Row {
    service: String,
    at: i64,
    length: i64,
    wholes: Vec<(String, i64)>,
    value: Option<i64>,
}

fn whole(d: &mut Drawn) -> i64 {
    let which = d.below(16);
    NUMBERS.get(which).copied().unwrap_or_else(|| (d.number() as i64) >> d.below(64))
}

/// An attribute whose value is a whole number, or another whose type the rows are not asked for.
fn attribute(d: &mut Drawn, key: &str, wholes: &mut Vec<(String, i64)>) -> Both {
    let (mut value, mut out) = (Both::default(), Both::default());
    match d.below(4) {
        0 | 1 => {
            let n = whole(d);
            value.whole(3, "intValue", n, d.byte() & 1 == 0);
            wholes.push((key.to_owned(), n));
        }
        2 => value.text(1, "stringValue", &"some words".repeat(d.below(4))),
        _ => {
            let n = d.below(1000) as f64 / 8.0;
            value.eight(4, "doubleValue", n.to_bits(), &format!("{n:?}"));
        }
    }
    out.text(1, "key", key);
    out.message(2, "value", &value);
    out
}

fn attributes(d: &mut Drawn, wholes: &mut Vec<(String, i64)>) -> Vec<Both> {
    (0..d.below(4)).map(|i| attribute(d, ["a", "status", "size"][i], wholes)).collect()
}

/// A request of a signal, and its rows in their order.
fn request(d: &mut Drawn, signal: Signal) -> (Both, Vec<Row>) {
    let (mut resources, mut rows) = (Vec::new(), Vec::<Row>::new());
    for _ in 0..1 + d.below(4) {
        let (mut of, mut service) = (Both::default(), String::new());
        let named = d.below(4);
        if named > 0 {
            let mut resource = attributes(d, &mut Vec::new());
            if named > 1 {
                service = ["cart", "", "a longer name of a service"][d.below(3)].to_owned();
                let (mut value, mut own) = (Both::default(), Both::default());
                value.text(1, "stringValue", &service);
                own.text(1, "key", "service.name");
                own.message(2, "value", &value);
                resource.insert(d.below(resource.len() + 1), own);
            }
            let mut inner = Both::default();
            inner.messages(1, "attributes", &resource);
            of.message(1, "resource", &inner);
        }
        let mut scopes = Vec::new();
        for _ in 0..1 + d.below(3) {
            let mut said = Vec::new();
            for _ in 0..d.below(5) {
                let at = TIME + rows.len() as i64;
                let mut row = Row { service: service.clone(), at, length: 0, wholes: Vec::new(), value: None };
                let mut own = Both::default();
                match signal {
                    Signal::Logs => {
                        own.time(1, "timeUnixNano", at);
                        own.messages(6, "attributes", &attributes(d, &mut row.wholes));
                    }
                    Signal::Traces => {
                        row.length = (d.number() >> (2 + d.below(60))) as i64;
                        own.time(7, "startTimeUnixNano", at);
                        own.time(8, "endTimeUnixNano", at + row.length);
                        own.messages(9, "attributes", &attributes(d, &mut row.wholes));
                    }
                    _ => {
                        let mut point = Both::default();
                        point.time(3, "timeUnixNano", at);
                        point.messages(7, "attributes", &attributes(d, &mut row.wholes));
                        let n = whole(d);
                        point.eight(6, "asInt", n as u64, &format!("\"{n}\""));
                        row.value = Some(n);
                        let mut gauge = Both::default();
                        gauge.messages(1, "dataPoints", &[point]);
                        own.text(1, "name", "m");
                        own.message(5, "gauge", &gauge);
                    }
                }
                said.push(own);
                rows.push(row);
            }
            let mut scope = Both::default();
            scope.messages(2, match signal { Signal::Logs => "logRecords", Signal::Traces => "spans", _ => "metrics" }, &said);
            scopes.push(scope);
        }
        of.messages(2, match signal { Signal::Logs => "scopeLogs", Signal::Traces => "scopeSpans", _ => "scopeMetrics" }, &scopes);
        resources.push(of);
    }
    let mut whole = Both::default();
    whole.messages(1, match signal { Signal::Logs => "resourceLogs", Signal::Traces => "resourceSpans", _ => "resourceMetrics" }, &resources);
    (whole, rows)
}

fn check(form: &str, batch: &RecordBatch, rows: &[Row], signal: Signal) {
    assert_eq!(batch.num_rows(), rows.len(), "rows of a request sent as {form}");
    let column = |name: &str| batch.column_by_name(name).unwrap_or_else(|| panic!("no column {name}"));
    let whole = |name: &str| column(name).as_primitive::<Int64Type>().clone();
    let texts = |of: &ArrayRef| arrow::compute::cast(of, &DataType::Utf8).expect("a text, however a batch holds one that repeats");
    let services = texts(column("service_name"));
    let (services, times) = (services.as_string::<i32>(), whole("timestamp_ns"));
    let own = batch.column_by_name(match signal { Signal::Logs => "log_attributes_int", Signal::Traces => "span_attributes_int", _ => "point_attributes_int" });
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(times.value(i), row.at, "SAID the time of row {i} sent as {form}");
        assert_eq!(services.value(i), row.service, "SAID the service of row {i} sent as {form}");
        let mut have: Vec<(String, i64)> = own.map(|own| own.as_map()).filter(|own| own.is_valid(i)).map(|own| own.value(i)).map_or(Vec::new(), |held| {
            let (keys, values) = (texts(held.column(0)).as_string::<i32>().clone(), held.column(1).as_primitive::<Int64Type>().clone());
            (0..held.len()).map(|at| (keys.value(at).to_owned(), values.value(at))).collect()
        });
        have.sort();
        let mut want = row.wholes.clone();
        want.sort();
        assert_eq!(have, want, "SAID the whole numbers of row {i} sent as {form}");
        match signal {
            Signal::Traces => {
                assert_eq!(whole("duration_ns").value(i), row.length, "SAID the length of span {i} sent as {form}");
                assert_eq!(whole("end_timestamp_ns").value(i), row.at + row.length, "SAID the end of span {i} sent as {form}");
            }
            Signal::Metrics => {
                let values = whole("value_int");
                assert_eq!(values.is_valid(i).then(|| values.value(i)), row.value, "SAID the value of point {i} sent as {form}");
                assert!(column("value_double").as_primitive::<Float64Type>().is_null(i), "a whole number is a decimal too");
            }
            _ => {}
        }
    }
}

pub fn said(data: &[u8]) {
    let mut d = Drawn(data);
    let signal = [Signal::Logs, Signal::Traces, Signal::Metrics][d.below(3)];
    let (request, rows) = request(&mut d, signal);
    let decoded = |body: &[u8]| {
        let mut rows = Rows::new(signal.shape());
        rows.decode(body);
        rows.finish().0
    };
    assert_eq!(signal.shape().count(&request.bytes).expect("a request that is whole").rows, rows.len() as u64, "SAID how many rows a request has");
    check("protobuf", &decoded(&request.bytes), &rows, signal);
    let of_json = siglake::otlp_json::to_protobuf(signal, format!("{{{}}}", request.json).as_bytes()).expect("JSON that is whole");
    check("JSON", &decoded(&of_json), &rows, signal);
}
