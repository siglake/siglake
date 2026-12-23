//! Requests that are not what they should be, by the thousand.
//!
//! A server acknowledges a request by its count
//! ([`crate::batch::Shape::count_rows`]), which reads the framing down to
//! each row and nothing inside one, and decodes it afterwards, on another
//! thread, when its sender has its answer. So the two have to agree on every
//! sequence of bytes there is: a request the count takes for n rows is n
//! rows of the table with nothing in them that an Arrow reader would refuse,
//! and no sequence of bytes stops either of them, since what stops the
//! decoder stops a server whose senders were told their rows are safe.
//!
//! The tests here hold them to that on requests made wrong on purpose. A
//! request with every field of every message of its kind is cut at every
//! length, has every byte changed a dozen ways, and is changed tens of
//! thousands of ways drawn from a fixed seed, a changed request that was
//! taken being changed again. The same is done to the JSON a request may be
//! sent as, which is to be refused or to come out as a request the count
//! takes. Then what a sender can nest without end, and what it can say in
//! the fewest bytes.

use crate::batch::{Shape, Signal};
use crate::otlp::Rows;
use crate::otlp_json::tests::{logs, metrics, traces};
use crate::otlp_json::to_protobuf;
use crate::pb::{put_bytes, put_tag, put_varint, varint_len};
use prost::Message as _;

/// Numbers in an order that is the same at every run.
struct Drawn(u64);

impl Drawn {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Says which body was being read when a test ends in a panic: the decoder's
/// own would not say.
struct Reading<'a>(&'a dyn Fn() -> String);

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("while given: {}", (self.0)());
        }
    }
}

/// What takes the requests of one table as a worker does: the rows of
/// several requests in one batch.
struct Table {
    shape: Shape,
    rows: Rows,
    /// Rows decoded and not yet made a batch of.
    waiting: u64,
    /// The most they may have added to any column, by what each is let in
    /// by ([`crate::room::Room`]).
    most: usize,
    taken: u64,
    refused: u64,
    /// What was mended inside records, by [`crate::repairs::Repair`].
    mended: [u64; 3],
}

impl Table {
    fn new(shape: Shape) -> Table {
        crate::repairs::take();
        Table { shape, rows: Rows::new(shape), waiting: 0, most: 0, taken: 0, refused: 0, mended: [0; 3] }
    }

    /// One body as a server is given it: counted, and decoded if the count
    /// took it. The rows it was acknowledged for, or `None` for one refused.
    fn give(&mut self, body: &[u8], what: &dyn Fn() -> String) -> Option<u64> {
        let _reading = Reading(what);
        let Ok(crate::room::Counted { rows: counted, repeated, .. }) = self.shape.count(body) else {
            self.refused += 1;
            return None;
        };
        let decoded = self.rows.decode(body) as u64;
        self.most += crate::room::adds(self.shape, repeated as usize, body.len()) + counted as usize * crate::room::adds(self.shape, 0, 0);
        assert_eq!(decoded, counted, "acknowledged for {counted} rows and decoded to {decoded}");
        self.waiting += counted;
        assert_eq!(self.rows.rows() as u64, self.waiting);
        self.taken += 1;
        if self.waiting >= 512 {
            self.written();
        }
        Some(counted)
    }

    /// The rows that wait as the batch a file is written from: as many as
    /// were acknowledged, and every column what Arrow says a column is
    /// (offsets in order and in their buffers, text that is UTF-8, keys of a
    /// dictionary among its values).
    fn written(&mut self) {
        for (had, more) in self.mended.iter_mut().zip(crate::repairs::take()) {
            *had += more;
        }
        if self.waiting == 0 {
            return;
        }
        let (batch, info) = self.rows.finish();
        assert_eq!((batch.num_rows() as u64, info.rows as u64), (self.waiting, self.waiting));
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            if let Err(err) = column.to_data().validate_full() {
                panic!("column {} of a batch is not valid: {err}", field.name());
            }
        }
        let widest = crate::room::tests::widest(&batch);
        assert!(widest <= self.most, "{widest} bytes in a column, of rows taken for {}", self.most);
        (self.waiting, self.most) = (0, 0);
    }
}

/// A body changed in one to three places, as drawn.
fn changed(drawn: &mut Drawn, body: &[u8]) -> Vec<u8> {
    let mut out = body.to_vec();
    for _ in 0..1 + drawn.below(3) {
        if out.is_empty() {
            out.push(drawn.next() as u8);
            continue;
        }
        let at = drawn.below(out.len());
        match drawn.below(8) {
            0 => out[at] = drawn.next() as u8,
            1 => out[at] ^= 1 << drawn.below(8),
            // Bytes that were not there.
            2 => {
                let more: Vec<u8> = (0..1 + drawn.below(8)).map(|_| drawn.next() as u8).collect();
                out.splice(at..at, more);
            }
            // Bytes that were there, gone.
            3 => {
                let n = (1 + drawn.below(16)).min(out.len() - at);
                out.drain(at..at + n);
            }
            // A run from elsewhere, here as well.
            4 => {
                let from = drawn.below(out.len());
                let run = out[from..(from + 1 + drawn.below(64)).min(out.len())].to_vec();
                out.splice(at..at, run);
            }
            // A run from elsewhere, over what was here.
            5 => {
                let from = drawn.below(out.len());
                let n = (1 + drawn.below(32)).min(out.len() - from).min(out.len() - at);
                out.copy_within(from..from + n, at);
            }
            // A length or a number as large as one can be written, or longer than one may be.
            6 => {
                let mut large = vec![0xff; [1, 2, 5, 9, 10, 11][drawn.below(6)]];
                if drawn.below(2) == 0 {
                    *large.last_mut().unwrap() = 0x01;
                }
                let end = (at + large.len()).min(out.len());
                out.splice(at..end, large);
            }
            _ => out.truncate(at),
        }
    }
    out
}

/// How many bodies are drawn for each kind of table, and for each kind as JSON.
const DRAWN: usize = 60_000;

/// A request of `rows` rows, wrong in every way tried here: taken for what
/// it is decoded to, or refused.
fn held_to(shape: Shape, sample: &[u8], rows: u64) {
    let mut table = Table::new(shape);
    assert_eq!(table.give(sample, &|| format!("{shape:?}, as it is")), Some(rows));
    // Cut at every length.
    for end in 0..sample.len() {
        table.give(&sample[..end], &|| format!("{shape:?} cut at {end} of {}: {}", sample.len(), hex(&sample[..end])));
    }
    // Every byte another byte: the ends of what a byte can be, one bit of a
    // number, of a field's number and of what kind of field it is, and the
    // bit that says a number goes on.
    let mut body = sample.to_vec();
    for at in 0..sample.len() {
        let was = sample[at];
        for now in [0x00, 0x01, 0x7f, 0x80, 0xff, was ^ 0x01, was ^ 0x02, was ^ 0x04, was ^ 0x08, was ^ 0x80, was.wrapping_add(1), was.wrapping_sub(1)] {
            if now == was {
                continue;
            }
            body[at] = now;
            table.give(&body, &|| format!("{shape:?} with byte {at} {now:#04x} for {was:#04x}: {}", hex(&body)));
        }
        body[at] = was;
    }
    let (taken, refused) = (table.taken, table.refused);
    // Drawn changes: three in four to the last changed body that was taken,
    // which goes further from a request than one change does.
    let mut drawn = Drawn(0x9e37_79b9_7f4a_7c15 ^ (shape as u64 + 1));
    let mut last: Option<Vec<u8>> = None;
    for n in 0..DRAWN {
        let from = match &last {
            Some(last) if n % 4 != 0 && last.len() < 4 * sample.len() => last.as_slice(),
            _ => sample,
        };
        let body = changed(&mut drawn, from);
        if table.give(&body, &|| format!("{shape:?} drawn {n}: {}", hex(&body))).is_some() {
            last = Some(body);
        }
    }
    table.written();
    // Both were met in number, or the changes say little: bodies the count
    // refuses, and bodies it takes whose records the decoder has to mend.
    assert!(taken > 100 && refused > 100, "{shape:?}: {taken} taken and {refused} refused of what was cut and changed byte by byte");
    assert!(table.taken - taken > 1000 && table.refused - refused > 1000, "{shape:?}: {} taken and {} refused of {DRAWN} drawn", table.taken - taken, table.refused - refused);
    assert!(table.mended[1] > 100, "{shape:?}: {:?} mended", table.mended);
    eprintln!("{shape:?}: {} bodies taken and {} refused; mended {:?} (text, cut, ids)", table.taken, table.refused, table.mended);
}

#[test]
fn log_records_made_wrong_are_rows_as_counted_or_refused() {
    let sample = logs().encode_to_vec();
    held_to(Shape::Otel, &sample, 3);
    held_to(Shape::Events, &sample, 3);
}

#[test]
fn spans_made_wrong_are_rows_as_counted_or_refused() {
    held_to(Shape::Traces, &traces().encode_to_vec(), 2);
}

#[test]
fn data_points_made_wrong_are_rows_as_counted_or_refused() {
    held_to(Shape::Metrics, &metrics().encode_to_vec(), 7);
}

/// The values of a JSON document, counted as [`put`] numbers them.
fn values(value: &serde_json::Value) -> usize {
    1 + match value {
        serde_json::Value::Array(items) => items.iter().map(values).sum(),
        serde_json::Value::Object(map) => map.values().map(values).sum(),
        _ => 0,
    }
}

/// Put `with` where the value numbered `at` is.
fn put(value: &mut serde_json::Value, at: &mut usize, with: &serde_json::Value) -> bool {
    if *at == 0 {
        *value = with.clone();
        return true;
    }
    *at -= 1;
    match value {
        serde_json::Value::Array(items) => items.iter_mut().any(|item| put(item, at, with)),
        serde_json::Value::Object(map) => map.values_mut().any(|item| put(item, at, with)),
        _ => false,
    }
}

/// A request as JSON, wrong in every way tried here: refused, or rewritten
/// as a request that the count takes and that decodes to as many rows.
fn json_held_to(signal: Signal, shape: Shape, sample: &[u8], rows: u64) {
    let mut table = Table::new(shape);
    let (mut rewritten, mut refused) = (0u64, 0u64);
    let mut give = |table: &mut Table, body: &[u8], what: &dyn Fn() -> String| -> bool {
        let protobuf = {
            let _reading = Reading(what);
            to_protobuf(signal, body)
        };
        let Ok(protobuf) = protobuf else {
            refused += 1;
            return false;
        };
        rewritten += 1;
        let counted = table.give(&protobuf, what);
        assert!(counted.is_some(), "rewritten as what the count refuses ({}): {}", hex(&protobuf), what());
        true
    };
    let text = |body: &[u8]| String::from_utf8_lossy(body).into_owned();
    assert!(give(&mut table, sample, &|| format!("{signal:?} as JSON, as it is")));
    assert_eq!(table.waiting, rows);
    // Cut at every length.
    for end in 0..sample.len() {
        give(&mut table, &sample[..end], &|| format!("{signal:?} as JSON cut at {end}: {}", text(&sample[..end])));
    }
    // Every byte another: what JSON is punctuated with, digits and what a
    // number has beside them, and bytes that are no text.
    let mut body = sample.to_vec();
    for at in 0..sample.len() {
        let was = sample[at];
        for now in *b"\"{}[],:09-+.eE\\ nt\x00\x1f\x7f\x80\xff" {
            if now == was {
                continue;
            }
            body[at] = now;
            give(&mut table, &body, &|| format!("{signal:?} as JSON with byte {at} {:?} for {:?}: {}", now as char, was as char, text(&body)));
        }
        body[at] = was;
    }
    // Every value another value: of another type, of the type's ends, and
    // text that is no number, no id and no base64 where one is wanted.
    let whole: serde_json::Value = serde_json::from_slice(sample).unwrap();
    let others: Vec<serde_json::Value> = [
        "null", "true", "false", "0", "-1", "1.5", "-0.0", "1e308", "4294967296", "18446744073709551615", "18446744073709551616", "-9223372036854775809",
        r#""""#, r#""x""#, r#""0""#, r#""-1""#, r#""1.5""#, r#""18446744073709551616""#, r#""NaN""#, r#""Infinity""#, r#""-Infinity""#, r#""1e400""#, r#""0x10""#,
        r#"" 7""#, r#""zz""#, r#""AQID""#, r#""00f067aa0ba902b7""#, r#""4bf92f3577b34da6a3ce929d0e0e4736""#, r#""4bf92f3577b34da6a3ce929d0e0e473""#, r#""😀""#,
        "[]", "[null]", "[[]]", "[0]", r#"["x"]"#, "[{}]", "{}", r#"{"a": 1}"#, r#"{"stringValue": 7}"#, r#"{"intValue": "x"}"#, r#"{"values": [{}]}"#,
        r#"{"arrayValue": {"values": [{"kvlistValue": {"values": [{"key": "k", "value": {"bytesValue": "!"}}]}}]}}"#, r#"{"key": 1, "value": []}"#,
    ]
    .iter()
    .map(|other| serde_json::from_str(other).unwrap())
    .collect();
    for at in 0..values(&whole) {
        for other in &others {
            let mut value = whole.clone();
            assert!(put(&mut value, &mut at.clone(), other));
            let body = serde_json::to_vec(&value).unwrap();
            give(&mut table, &body, &|| format!("{signal:?} as JSON with value {at} {other}: {}", text(&body)));
        }
    }
    // Drawn changes, three in four to the last changed body that was rewritten.
    let mut drawn = Drawn(0xd1b5_4a32_d192_ed03 ^ (signal as u64 + 1));
    let mut last: Option<Vec<u8>> = None;
    for n in 0..DRAWN {
        let from = match &last {
            Some(last) if n % 4 != 0 && last.len() < 4 * sample.len() => last.as_slice(),
            _ => sample,
        };
        let body = changed(&mut drawn, from);
        if give(&mut table, &body, &|| format!("{signal:?} as JSON drawn {n}: {}", text(&body))) {
            last = Some(body);
        }
    }
    table.written();
    assert!(rewritten > 1000 && refused > 1000, "{signal:?} as JSON: {rewritten} rewritten and {refused} refused");
    eprintln!("{signal:?} as JSON: {rewritten} bodies rewritten and {refused} refused; mended {:?} (text, cut, ids)", table.mended);
}

#[test]
fn log_records_as_json_made_wrong_are_refused_or_a_request() {
    json_held_to(Signal::Logs, Shape::Otel, &serde_json::to_vec(&logs()).unwrap(), 3);
}

#[test]
fn spans_as_json_made_wrong_are_refused_or_a_request() {
    json_held_to(Signal::Traces, Shape::Traces, &serde_json::to_vec(&traces()).unwrap(), 2);
}

#[test]
fn data_points_as_json_made_wrong_are_refused_or_a_request() {
    json_held_to(Signal::Metrics, Shape::Metrics, &serde_json::to_vec(&metrics()).unwrap(), 7);
}

/// `inner` as the one field `number` of each of the messages named from the
/// outside in: `&[1, 2, 2]` makes a request of one resource's one scope's one
/// record.
fn inside(numbers: &[u32], inner: Vec<u8>) -> Vec<u8> {
    numbers.iter().rev().fold(inner, |inner, &number| {
        let mut outer = Vec::with_capacity(inner.len() + 6);
        put_bytes(&mut outer, number, &inner);
        outer
    })
}

/// An attribute value that is a list in a list, `depth` times, around a
/// string: of `ArrayValue` (the fields 5 and 1) or of `KeyValueList` (6, 1
/// and a `KeyValue`'s 2).
fn nested(depth: usize, list: bool) -> Vec<u8> {
    let around: &[u32] = if list { &[6, 1, 2] } else { &[5, 1] };
    let mut innermost = Vec::new();
    put_bytes(&mut innermost, 1, b"the end");
    // The length of each message from the inside out, then the messages from the outside in.
    let mut lengths = vec![innermost.len()];
    for level in 0..depth * around.len() {
        let inner = lengths[level];
        lengths.push(1 + varint_len(inner as u64) + inner);
    }
    let mut out = Vec::with_capacity(*lengths.last().unwrap());
    for level in (0..depth * around.len()).rev() {
        put_tag(&mut out, around[level % around.len()], 2);
        put_varint(&mut out, lengths[level] as u64);
    }
    out.extend_from_slice(&innermost);
    assert_eq!(out.len(), *lengths.last().unwrap());
    out
}

/// A sender may nest a value as deep as a request is long. Reading one
/// takes no more of the thread's stack for that: the row is there, with the
/// value told as far down as values are told.
#[test]
fn a_value_nested_without_end_is_a_row_and_stops_nothing() {
    for list in [false, true] {
        let mut attribute = Vec::new();
        put_bytes(&mut attribute, 1, b"deep");
        put_bytes(&mut attribute, 2, &nested(300_000, list));
        assert!(attribute.len() > 2 << 20);
        // An attribute of a log record, of a span, of a data point of a gauge; of each one's resource; a log's body.
        let record = inside(&[1, 2, 2, 6], attribute.clone());
        let span = inside(&[1, 2, 2, 9], attribute.clone());
        let point = inside(&[1, 2, 2, 5, 1, 7], attribute.clone());
        let resource = |row: &[u32]| {
            let mut of_resource = inside(&[1, 1], attribute.clone());
            of_resource.extend_from_slice(&inside(&row[1..], Vec::new()));
            inside(&[1], of_resource)
        };
        let body = inside(&[1, 2, 2, 5], nested(300_000, list));
        for (shape, request) in [
            (Shape::Otel, record.clone()),
            (Shape::Events, record),
            (Shape::Traces, span),
            (Shape::Metrics, point),
            (Shape::Otel, resource(&[1, 2, 2])),
            (Shape::Traces, resource(&[1, 2, 2])),
            (Shape::Metrics, resource(&[1, 2, 2, 5, 1])),
            (Shape::Otel, body.clone()),
            (Shape::Events, body),
        ] {
            let mut table = Table::new(shape);
            assert_eq!(table.give(&request, &|| format!("{shape:?} with a value nested 300,000 deep, list {list}")), Some(1));
            table.written();
        }
    }
    // As JSON the rewriter refuses it, long before the stack is short.
    for (open, close) in [(r#"{"arrayValue":{"values":["#, "]}}"), (r#"{"kvlistValue":{"values":[{"key":"k","value":"#, "}]}}")] {
        let value = format!("{}{}{}", open.repeat(100_000), r#"{"stringValue":"the end"}"#, close.repeat(100_000));
        let request = format!(r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[{{"body":{value}}}]}}]}}]}}"#);
        assert!(to_protobuf(Signal::Logs, request.as_bytes()).is_err());
    }
    // And under a key that names no field, which is passed over however deep what it holds goes.
    for (open, close) in [("[", "]"), (r#"{"a":"#, "}")] {
        let request = format!("{}1{}", open.repeat(1_000_000), close.repeat(1_000_000));
        let under = format!(r#"{{"resourceLogs":[{{"notAField":{request}}}]}}"#);
        for signal in Signal::ALL {
            match to_protobuf(signal, request.as_bytes()) {
                Ok(protobuf) => assert!(open != "[" && protobuf.is_empty(), "{signal:?} {open}"),
                Err(_) => {}
            }
        }
        assert_eq!(to_protobuf(Signal::Logs, under.as_bytes()), Ok(vec![10, 0]));
    }
}

/// What rows of nothing cost: a record is two bytes of a request where its
/// sender says nothing in it, and a row of every column in the batch a file
/// is written from. Run with `-- --ignored --nocapture`.
#[test]
#[ignore]
fn what_rows_of_nothing_cost() {
    for (shape, around, row) in [(Shape::Otel, &[1u32, 2][..], 2u32), (Shape::Events, &[1, 2], 2), (Shape::Traces, &[1, 2], 2), (Shape::Metrics, &[1, 2, 2, 5], 1)] {
        for rows in [1usize << 20, 4 << 20] {
            let mut records = Vec::with_capacity(2 * rows);
            for _ in 0..rows {
                put_bytes(&mut records, row, &[]);
            }
            let request = inside(around, records);
            let began = std::time::Instant::now();
            assert_eq!(shape.count_rows(&request).unwrap(), rows as u64);
            let counted = began.elapsed();
            let mut table = Rows::new(shape);
            assert_eq!(table.decode(&request), rows);
            let decoded = began.elapsed() - counted;
            let (batch, _) = table.finish();
            let largest = crate::room::tests::widest(&batch);
            eprintln!(
                "{shape:?}: {rows} rows of nothing in a request of {} bytes: counted in {:.1} ms, decoded in {:.1} ms, a batch of {:.1} MiB ({:.0} bytes a row), its widest column {:.1} MiB",
                request.len(),
                counted.as_secs_f64() * 1e3,
                decoded.as_secs_f64() * 1e3,
                batch.get_array_memory_size() as f64 / 1048576.0,
                batch.get_array_memory_size() as f64 / rows as f64,
                largest as f64 / 1048576.0
            );
        }
    }
    // One row that holds a great many of something said in the fewest bytes.
    let many = 4usize << 20;
    let of = |number: u32, bytes: &[u8]| {
        let mut out = Vec::with_capacity(many * (2 + bytes.len()));
        for _ in 0..many {
            put_bytes(&mut out, number, bytes);
        }
        out
    };
    let ones = vec![1u8; many];
    let mut packed = Vec::new();
    put_bytes(&mut packed, 2, &ones);
    let mut exponential = Vec::new();
    put_bytes(&mut exponential, 8, &packed);
    let mut unpacked = Vec::with_capacity(2 * many);
    for _ in 0..many / 2 {
        crate::pb::put_varint_field(&mut unpacked, 2, 1);
    }
    let mut exponential_unpacked = Vec::new();
    put_bytes(&mut exponential_unpacked, 8, &unpacked);
    for (what, shape, request) in [
        ("empty attributes of a log record", Shape::Otel, inside(&[1, 2, 2], of(6, &[]))),
        ("empty attributes of a log record", Shape::Events, inside(&[1, 2, 2], of(6, &[]))),
        ("attributes of a log record with a key of one byte each", Shape::Otel, inside(&[1, 2, 2], of(6, &[10, 1, b'k']))),
        ("empty attributes of a resource of logs", Shape::Otel, {
            let mut resource_logs = inside(&[1], of(1, &[]));
            resource_logs.extend_from_slice(&inside(&[2, 2], Vec::new()));
            inside(&[1], resource_logs)
        }),
        ("empty values of a list that is a log record's body", Shape::Otel, inside(&[1, 2, 2, 5, 5], of(1, &[]))),
        ("empty attributes of a span", Shape::Traces, inside(&[1, 2, 2], of(9, &[]))),
        ("empty events of a span", Shape::Traces, inside(&[1, 2, 2], of(11, &[]))),
        ("empty links of a span", Shape::Traces, inside(&[1, 2, 2], of(13, &[]))),
        ("empty attributes of a data point", Shape::Metrics, inside(&[1, 2, 2, 5, 1], of(7, &[]))),
        ("empty exemplars of a data point", Shape::Metrics, inside(&[1, 2, 2, 5, 1], of(5, &[]))),
        ("packed bucket counts of one byte each of an exponential histogram's point", Shape::Metrics, inside(&[1, 2, 2, 10, 1], exponential)),
        ("half as many bucket counts, not packed, of two bytes each", Shape::Metrics, inside(&[1, 2, 2, 10, 1], exponential_unpacked)),
        ("empty quantiles of a summary's point", Shape::Metrics, inside(&[1, 2, 2, 11, 1], of(6, &[]))),
    ] {
        let began = std::time::Instant::now();
        assert_eq!(shape.count_rows(&request).unwrap(), 1, "{what}");
        let mut table = Rows::new(shape);
        assert_eq!(table.decode(&request), 1, "{what}");
        let decoded = began.elapsed();
        let (batch, _) = table.finish();
        let largest = crate::room::tests::widest(&batch);
        eprintln!(
            "{shape:?}: one row of {many} {what}, a request of {} bytes: decoded in {:.1} ms, a batch of {:.1} MiB ({:.1} bytes for each byte of the request), its widest column {:.1} MiB",
            request.len(),
            decoded.as_secs_f64() * 1e3,
            batch.get_array_memory_size() as f64 / 1048576.0,
            batch.get_array_memory_size() as f64 / request.len() as f64,
            largest as f64 / 1048576.0
        );
    }
}
