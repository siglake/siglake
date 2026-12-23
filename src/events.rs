//! siglake 0.5's `events` table: its schema, column buffers for it, and siglake 0.5's
//! mapping from an OTLP log record to an events row.
//!
//! This is the table siglake 0.5's query server and compactor read. A row has
//! five string columns (`host`, `source`, `sourcetype`, `index`, `raw`), the
//! two timestamps, and `attributes`: one JSON object, as a string, holding
//! everything else the record carried. The mapping follows
//! `siglake-ingest/src/otlp.rs` field for field, working on the protobuf
//! bytes instead of decoded structs.
//!
//! Where the two differ: siglake 0.5 refuses a request holding invalid UTF-8 or a
//! timestamp past the year 2262; here invalid sequences are replaced and the
//! timestamp is clamped, because the request has already been acknowledged.

use std::io::Write as _;
use std::sync::Arc;

use ahash::{AHashMap, AHashSet};
use arrow::array::{ArrayRef, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};

use crate::batch::{field, BatchInfo, Shape, StrCol};
use crate::pb::{Reader, Value};
use crate::room::{Place, Room, COLUMN_BYTES};

/// Column names, in schema order. Field ids are 1..=8 in the same order.
pub mod col {
    pub const TIMESTAMP: &str = "timestamp";
    pub const HOST: &str = "host";
    pub const SOURCE: &str = "source";
    pub const SOURCETYPE: &str = "sourcetype";
    pub const INDEX: &str = "index";
    pub const RAW: &str = "raw";
    pub const TIMESTAMP_NS: &str = "timestamp_ns";
    pub const ATTRIBUTES: &str = "attributes";
}

pub const TIMESTAMP_FIELD_ID: i32 = 1;
/// Iceberg field id of `raw`, which the text indexes cover.
pub const RAW_FIELD_ID: i32 = 6;
pub const TIMESTAMP_NS_FIELD_ID: i32 = 7;
/// siglake 0.5 spells UTC this way in its Arrow schema.
const TIMESTAMP_TZ: &str = "+00:00";

/// siglake 0.5's `events_schema()`.
pub fn events_schema() -> SchemaRef {
    use col::*;
    Arc::new(Schema::new(vec![
        field(TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, Some(TIMESTAMP_TZ.into())), false, TIMESTAMP_FIELD_ID),
        field(HOST, DataType::Utf8, false, 2),
        field(SOURCE, DataType::Utf8, false, 3),
        field(SOURCETYPE, DataType::Utf8, false, 4),
        field(INDEX, DataType::Utf8, false, 5),
        field(RAW, DataType::Utf8, false, RAW_FIELD_ID),
        field(TIMESTAMP_NS, DataType::Int64, false, TIMESTAMP_NS_FIELD_ID),
        field(ATTRIBUTES, DataType::Utf8, true, 8),
    ]))
}

/// Decoded rows of the events table, one buffer per column.
pub struct EventsBatchBuilder {
    schema: SchemaRef,
    pub ts_ns: Vec<i64>,
    pub host: StrCol,
    pub source: StrCol,
    pub sourcetype: StrCol,
    pub index: StrCol,
    pub raw: StrCol,
    attributes: StrCol,
    attributes_valid: Vec<bool>,
    attributes_nulls: usize,
    /// Encoded OTLP bytes decoded into this batch.
    pub raw_bytes: usize,
    sorted: bool,
    last_ts: i64,
}

impl Default for EventsBatchBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl EventsBatchBuilder {
    pub fn new() -> Self {
        EventsBatchBuilder {
            schema: events_schema(),
            ts_ns: Vec::new(),
            host: StrCol::default(),
            source: StrCol::default(),
            sourcetype: StrCol::default(),
            index: StrCol::default(),
            raw: StrCol::default(),
            attributes: StrCol::default(),
            attributes_valid: Vec::new(),
            attributes_nulls: 0,
            raw_bytes: 0,
            sorted: true,
            last_ts: i64::MIN,
        }
    }

    #[inline]
    pub fn rows(&self) -> usize {
        self.ts_ns.len()
    }

    /// The bytes its strings take together ([`crate::room`]).
    pub fn bytes(&self) -> usize {
        [&self.host, &self.source, &self.sourcetype, &self.index, &self.raw, &self.attributes].map(StrCol::data_len).iter().sum()
    }

    /// Those of them that are its rows' attributes.
    pub(crate) fn attributes_bytes(&self) -> usize {
        self.attributes.data_len()
    }

    #[inline]
    pub fn push_timestamp(&mut self, ts_ns: i64) {
        if ts_ns < self.last_ts {
            self.sorted = false;
        }
        self.last_ts = ts_ns;
        self.ts_ns.push(ts_ns);
    }

    /// The buffer the row's attributes are written into. Follow with
    /// [`Self::end_attributes`].
    #[inline]
    pub fn attributes_buf(&mut self) -> &mut Vec<u8> {
        self.attributes.buf()
    }

    /// Close the row's attributes: what was written since the last row, or
    /// null when the row has none.
    #[inline]
    pub fn end_attributes(&mut self, present: bool) {
        self.attributes.commit();
        self.attributes_valid.push(present);
        self.attributes_nulls += usize::from(!present);
    }

    /// Turn the buffered rows into a `RecordBatch` and reset the builder.
    pub fn finish(&mut self) -> (RecordBatch, BatchInfo) {
        let rows = self.rows();
        let (mut min_ts, mut max_ts) = (i64::MAX, i64::MIN);
        for &t in &self.ts_ns {
            min_ts = min_ts.min(t);
            max_ts = max_ts.max(t);
        }
        let info = BatchInfo { rows, raw_bytes: self.raw_bytes, min_ts_ns: min_ts, max_ts_ns: max_ts, sorted: self.sorted };

        let hint = rows + rows / 8;
        let ts_ns = std::mem::replace(&mut self.ts_ns, Vec::with_capacity(hint));
        let ts_us: Vec<i64> = ts_ns.iter().map(|v| v.div_euclid(1000)).collect();
        let valid = std::mem::replace(&mut self.attributes_valid, Vec::with_capacity(hint));
        let nulls = (self.attributes_nulls > 0).then(|| NullBuffer::from(valid));
        self.attributes_nulls = 0;

        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMicrosecondArray::from(ts_us).with_timezone(TIMESTAMP_TZ)),
            Arc::new(self.host.finish()),
            Arc::new(self.source.finish()),
            Arc::new(self.sourcetype.finish()),
            Arc::new(self.index.finish()),
            Arc::new(self.raw.finish()),
            Arc::new(Int64Array::from(ts_ns)),
            Arc::new(self.attributes.finish_nullable(nulls)),
        ];
        self.raw_bytes = 0;
        self.sorted = true;
        self.last_ts = i64::MIN;
        let batch = RecordBatch::try_new(self.schema.clone(), columns).expect("columns match the schema");
        (batch, info)
    }
}

// --- reading OTLP values ------------------------------------------------------

/// What an `AnyValue` holds. `value` is a oneof: the last field on the wire wins.
#[derive(Clone, Copy)]
enum Any<'a> {
    Str(&'a [u8]),
    Bool(bool),
    Int(i64),
    Double(f64),
    Array(&'a [u8]),
    Kvlist(&'a [u8]),
    Bytes(&'a [u8]),
    Empty,
}

#[inline]
fn any_of(any: &[u8]) -> Any<'_> {
    let mut last = Any::Empty;
    let mut r = Reader::new(any);
    while let Some(fv) = r.next_or_end() {
        last = match fv {
            (1, Value::Bytes(s)) => Any::Str(s),
            (2, Value::Varint(b)) => Any::Bool(b != 0),
            (3, Value::Varint(i)) => Any::Int(i as i64),
            (4, Value::Fixed64(bits)) => Any::Double(f64::from_bits(bits)),
            (5, Value::Bytes(a)) => Any::Array(a),
            (6, Value::Bytes(l)) => Any::Kvlist(l),
            (7, Value::Bytes(b)) => Any::Bytes(b),
            _ => continue,
        };
    }
    last
}

/// A `KeyValue`'s key and its value. The value is `None` when the message
/// carries no value field at all, which siglake 0.5 records as "missing".
#[inline]
fn key_value(kv: &[u8]) -> (&[u8], Option<&[u8]>) {
    let (mut key, mut value): (&[u8], Option<&[u8]>) = (&[], None);
    let mut r = Reader::new(kv);
    while let Some((f, v)) = r.next_or_end() {
        match (f, v) {
            (1, Value::Bytes(b)) => key = b,
            (2, Value::Bytes(b)) => value = Some(b),
            _ => {}
        }
    }
    (key, value)
}

/// The messages in `field` of `msg`.
fn repeated(msg: &[u8], field: u32) -> impl Iterator<Item = &[u8]> {
    let mut r = Reader::new(msg);
    std::iter::from_fn(move || {
        while let Some((f, v)) = r.next_or_end() {
            if let (true, Value::Bytes(b)) = (f == field, v) {
                return Some(b);
            }
        }
        None
    })
}

/// Deeper nesting than a protobuf decoder accepts is written as null.
const MAX_DEPTH: u32 = 100;

/// What a column can hold ([`COLUMN_BYTES`]), and no more is written: the
/// tests say less, and see what is made of a row that is more.
#[inline]
fn most() -> usize {
    #[cfg(test)]
    return tests::MOST.with(std::cell::Cell::get);
    #[cfg(not(test))]
    COLUMN_BYTES
}

/// Whether what is written is past what a column can hold: nothing more is
/// put then. No row a table takes comes to that. One that is measured to
/// know ([`crate::room::too_large`]) may, and is not to take the memory of
/// all it would be. `out` is a column, or what goes into one: a row is
/// measured in a column with little before it.
#[inline]
fn past(out: &[u8]) -> bool {
    out.len() > most()
}

/// Put `more`, which is written already, after what is in `out`, and no
/// more of it than makes that [`past`] what a column can hold.
#[inline]
fn put(out: &mut Vec<u8>, more: &[u8]) {
    let room = (most() + 1).saturating_sub(out.len());
    out.extend_from_slice(&more[..more.len().min(room)]);
}

// --- writing JSON the way siglake 0.5 writes it -------------------------------------

/// A JSON string, with siglake 0.5's escapes (which are also serde_json's).
fn json_str(out: &mut Vec<u8>, s: &[u8]) {
    let lossy;
    let s: &[u8] = if simdutf8::basic::from_utf8(s).is_ok() {
        s
    } else {
        lossy = String::from_utf8_lossy(s).into_owned();
        lossy.as_bytes()
    };
    out.push(b'"');
    if s.iter().all(|&b| b >= 0x20 && b != b'"' && b != b'\\') {
        out.extend_from_slice(s);
    } else {
        let mut start = 0;
        for (i, &b) in s.iter().enumerate() {
            let escape: &[u8] = match b {
                b'"' => b"\\\"",
                b'\\' => b"\\\\",
                b'\n' => b"\\n",
                b'\r' => b"\\r",
                b'\t' => b"\\t",
                0x08 => b"\\b",
                0x0c => b"\\f",
                0x00..=0x1f => {
                    out.extend_from_slice(&s[start..i]);
                    const HEX: &[u8; 16] = b"0123456789abcdef";
                    out.extend_from_slice(&[b'\\', b'u', b'0', b'0', HEX[(b >> 4) as usize], HEX[(b & 15) as usize]]);
                    start = i + 1;
                    continue;
                }
                _ => continue,
            };
            out.extend_from_slice(&s[start..i]);
            out.extend_from_slice(escape);
            start = i + 1;
        }
        out.extend_from_slice(&s[start..]);
    }
    out.push(b'"');
}

fn json_hex(out: &mut Vec<u8>, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 15) as usize]);
    }
    out.push(b'"');
}

#[inline]
fn json_int(out: &mut Vec<u8>, v: impl itoa::Integer) {
    out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
}

/// A double as Rust's `Display` prints it, which is how siglake 0.5 writes one
/// into the attributes.
fn display_f64(out: &mut Vec<u8>, v: f64) {
    let _ = write!(out, "{v}");
}

/// An `AnyValue` as plain JSON: the form the attributes object holds. Returns
/// whether that form loses something of the value (its type, or that it was
/// there at all), in which case siglake 0.5 also writes it in typed form.
fn plain_json(out: &mut Vec<u8>, any: &[u8], depth: u32) -> bool {
    match any_of(any) {
        Any::Str(s) => {
            json_str(out, s);
            false
        }
        Any::Bool(b) => {
            out.extend_from_slice(if b { b"true" } else { b"false" });
            false
        }
        Any::Int(i) => {
            json_int(out, i);
            false
        }
        Any::Double(d) => {
            if d.is_finite() {
                display_f64(out, d);
            } else {
                out.extend_from_slice(b"null");
            }
            !d.is_finite()
        }
        Any::Bytes(b) => {
            json_hex(out, b);
            true
        }
        Any::Array(array) if depth < MAX_DEPTH => {
            let mut lossy = false;
            out.push(b'[');
            for (i, item) in repeated(array, 1).enumerate() {
                if past(out) {
                    break;
                }
                if i > 0 {
                    out.push(b',');
                }
                lossy |= plain_json(out, item, depth + 1);
            }
            out.push(b']');
            lossy
        }
        Any::Kvlist(list) if depth < MAX_DEPTH => {
            let mut lossy = false;
            let mut first = true;
            // The keys before this one, once they are many: looked through
            // for each, a list of 100,000 was seconds. Made only then: every
            // set that is made adds to one count that all threads share.
            let mut many: Option<AHashSet<&[u8]>> = None;
            out.push(b'{');
            for (i, kv) in repeated(list, 1).enumerate() {
                if past(out) {
                    break;
                }
                let (key, value) = key_value(kv);
                // A key seen earlier in the list: the object keeps only one.
                let earlier = || repeated(list, 1).take(i).map(|earlier| key_value(earlier).0);
                lossy |= if i < 32 {
                    earlier().any(|earlier| earlier == key)
                } else {
                    !many.get_or_insert_with(|| earlier().collect()).insert(key)
                };
                let Some(value) = value else {
                    lossy = true;
                    continue;
                };
                if !std::mem::take(&mut first) {
                    out.push(b',');
                }
                json_str(out, key);
                out.push(b':');
                lossy |= plain_json(out, value, depth + 1);
            }
            out.push(b'}');
            lossy
        }
        _ => {
            out.extend_from_slice(b"null");
            true
        }
    }
}

/// Whether [`plain_json`] would lose something of this value.
fn is_lossy(any: &[u8]) -> bool {
    fn within(any: &[u8], depth: u32) -> bool {
        match any_of(any) {
            Any::Str(_) | Any::Bool(_) | Any::Int(_) => false,
            Any::Double(d) => !d.is_finite(),
            Any::Array(array) if depth < MAX_DEPTH => repeated(array, 1).any(|item| within(item, depth + 1)),
            Any::Kvlist(list) if depth < MAX_DEPTH => {
                let mut keys = AHashSet::new();
                repeated(list, 1).map(key_value).any(|(key, value)| !keys.insert(key) || value.is_none_or(|value| within(value, depth + 1)))
            }
            _ => true,
        }
    }
    within(any, 0)
}

fn typed_prefix(out: &mut Vec<u8>, kind: &str) {
    out.extend_from_slice(b"\"type\":\"");
    out.extend_from_slice(kind.as_bytes());
    out.extend_from_slice(b"\",\"value\":");
}

fn typed_key_values<'a>(out: &mut Vec<u8>, entries: impl Iterator<Item = (&'a [u8], Option<&'a [u8]>)>, depth: u32) {
    out.push(b'[');
    for (i, (key, value)) in entries.enumerate() {
        if past(out) {
            break;
        }
        if i > 0 {
            out.push(b',');
        }
        out.extend_from_slice(b"{\"key\":");
        json_str(out, key);
        out.extend_from_slice(b",\"value\":");
        match value {
            Some(value) => typed_json(out, value, depth + 1),
            None => out.extend_from_slice(b"{\"type\":\"missing\"}"),
        }
        out.push(b'}');
    }
    out.push(b']');
}

/// An `AnyValue` with its type spelled out, for the values plain JSON loses.
fn typed_json(out: &mut Vec<u8>, any: &[u8], depth: u32) {
    out.push(b'{');
    match any_of(any) {
        Any::Str(s) => {
            typed_prefix(out, "string");
            json_str(out, s);
        }
        Any::Bool(b) => {
            typed_prefix(out, "bool");
            out.extend_from_slice(if b { b"true" } else { b"false" });
        }
        Any::Int(i) => {
            typed_prefix(out, "int");
            json_int(out, i);
        }
        Any::Double(d) => {
            typed_prefix(out, "double");
            if d.is_finite() {
                display_f64(out, d);
            } else {
                out.extend_from_slice(if d.is_nan() {
                    b"\"NaN\"" as &[u8]
                } else if d.is_sign_positive() {
                    b"\"Infinity\""
                } else {
                    b"\"-Infinity\""
                });
            }
        }
        Any::Bytes(b) => {
            out.extend_from_slice(b"\"type\":\"bytes\",\"hex\":");
            json_hex(out, b);
        }
        Any::Array(array) if depth < MAX_DEPTH => {
            typed_prefix(out, "array");
            out.push(b'[');
            for (i, item) in repeated(array, 1).enumerate() {
                if past(out) {
                    break;
                }
                if i > 0 {
                    out.push(b',');
                }
                typed_json(out, item, depth + 1);
            }
            out.push(b']');
        }
        Any::Kvlist(list) if depth < MAX_DEPTH => {
            typed_prefix(out, "kvlist");
            typed_key_values(out, repeated(list, 1).map(key_value), depth);
        }
        _ => out.extend_from_slice(b"\"type\":\"empty\""),
    }
    out.push(b'}');
}

/// A body that is not a string, as siglake 0.5 stores it in `raw`: its own
/// `AnyValue` struct through serde, every field named and the unset ones null.
fn body_json(out: &mut Vec<u8>, any: &[u8], depth: u32) {
    let value = any_of(any);
    let field = |out: &mut Vec<u8>, name: &str, this: bool| -> bool {
        out.extend_from_slice(if name == "stringValue" { b"{\"" } else { b",\"" });
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(b"\":");
        if !this {
            out.extend_from_slice(b"null");
        }
        this
    };
    if field(out, "stringValue", matches!(value, Any::Str(_))) {
        let Any::Str(s) = value else { unreachable!() };
        json_str(out, s);
    }
    if field(out, "boolValue", matches!(value, Any::Bool(_))) {
        let Any::Bool(b) = value else { unreachable!() };
        out.extend_from_slice(if b { b"true" } else { b"false" });
    }
    if field(out, "intValue", matches!(value, Any::Int(_))) {
        let Any::Int(i) = value else { unreachable!() };
        json_int(out, i);
    }
    if field(out, "doubleValue", matches!(value, Any::Double(_))) {
        let Any::Double(d) = value else { unreachable!() };
        // serde_json's own spelling of a double (`1e+21`, `-0.0`), and its
        // null for one that is not finite.
        serde_json::to_writer(&mut *out, &d).expect("writing to a Vec cannot fail");
    }
    let nested = depth < MAX_DEPTH;
    if field(out, "arrayValue", nested && matches!(value, Any::Array(_))) {
        let Any::Array(array) = value else { unreachable!() };
        out.extend_from_slice(b"{\"values\":[");
        for (i, item) in repeated(array, 1).enumerate() {
            if past(out) {
                break;
            }
            if i > 0 {
                out.push(b',');
            }
            body_json(out, item, depth + 1);
        }
        out.extend_from_slice(b"]}");
    }
    if field(out, "kvlistValue", nested && matches!(value, Any::Kvlist(_))) {
        let Any::Kvlist(list) = value else { unreachable!() };
        out.extend_from_slice(b"{\"values\":[");
        for (i, kv) in repeated(list, 1).enumerate() {
            if past(out) {
                break;
            }
            if i > 0 {
                out.push(b',');
            }
            let (key, value) = key_value(kv);
            out.extend_from_slice(b"{\"key\":");
            json_str(out, key);
            out.extend_from_slice(b",\"value\":");
            match value {
                Some(value) => body_json(out, value, depth + 1),
                None => out.extend_from_slice(b"null"),
            }
            out.push(b'}');
        }
        out.extend_from_slice(b"]}");
    }
    if field(out, "bytesValue", matches!(value, Any::Bytes(_))) {
        let Any::Bytes(b) = value else { unreachable!() };
        json_hex(out, b);
    }
    out.push(b'}');
}

// --- the mapping ---------------------------------------------------------------

const HOST_KEY: &[u8] = b"host.name";
const SERVICE_KEY: &[u8] = b"service.name";

/// What a record needs to know about the `ResourceLogs` it came in.
#[derive(Default)]
struct ResourceState {
    host: Vec<u8>,
    service: Option<Vec<u8>>,
    /// `"key":value,…` for the attributes that are not `host.name` or
    /// `service.name`, rendered once.
    fragment: Vec<u8>,
    /// The keys in `fragment`, end to end, and where each ends.
    key_data: Vec<u8>,
    key_ends: Vec<u32>,
    dropped: u64,
    /// An attribute plain JSON cannot hold; and those that are such with
    /// their types, kept where they are little of the message ([`typed`]).
    lossy: bool,
    typed: Option<Vec<u8>>,
}

/// The resource itself, as it was sent.
struct Resource<'a> {
    message: &'a [u8],
    schema_url: &'a [u8],
    /// Its keys once they are many and one was asked for: gone through for
    /// each attribute of each record, 30 MB of keys were hours. Made only
    /// then: every set that is made adds to one count that all threads share,
    /// and one for each resource cost a server four in a hundred more.
    keys: Option<AHashSet<&'a [u8]>>,
    /// Its attributes, once a record's own hide one and where they are
    /// little of the message, so that it is not gone through for each.
    kept: Option<Vec<(&'a [u8], &'a [u8])>>,
}

impl ResourceState {
    fn has_key(&self, key: &[u8], resource: &mut Resource<'_>) -> bool {
        if self.key_ends.len() > 32 {
            return resource.keys.get_or_insert_with(|| kept_attributes(resource.message).map(|(key, _)| key).collect()).contains(key);
        }
        let mut start = 0usize;
        self.key_ends.iter().any(|&end| {
            let found = &self.key_data[start..end as usize] == key;
            start = end as usize;
            found
        })
    }
}

/// The same for its `ScopeLogs`.
#[derive(Default)]
struct ScopeState {
    source: Vec<u8>,
    /// `"scope":{…}`, rendered once, empty when the context names no scope.
    fragment: Vec<u8>,
    /// The scope alone is reason to write a context for every record.
    forces_context: bool,
    lossy: bool,
    typed: Option<Vec<u8>>,
}

/// Reusable decode state for the events table. One per worker thread.
#[derive(Default)]
pub struct EventsDecoder {
    resource: ResourceState,
    scope: ScopeState,
    /// The record's own attributes as `"key":value,…`.
    attrs: Vec<u8>,
}

/// One record's scalar fields.
#[derive(Default)]
struct Record<'a> {
    time: u64,
    observed: u64,
    severity_number: i32,
    severity_text: &'a [u8],
    body: Option<&'a [u8]>,
    dropped: u64,
    flags: u32,
    trace_id: &'a [u8],
    span_id: &'a [u8],
    event_name: &'a [u8],
}

fn now_ns() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos() as i64).unwrap_or(0)
}

impl EventsDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Ask for the room that one row of a request of so many `bytes` may
    /// need, where there is as much to be had: what grows as it is written is
    /// held twice each time it does. Room nothing is written to is no memory.
    pub(crate) fn make_room(&mut self, out: &mut EventsBatchBuilder, bytes: usize) {
        let room = bytes.saturating_mul(crate::room::EVENTS_GROW).min(most() + 1_024);
        for part in [&mut self.resource.fragment, &mut self.scope.fragment, &mut self.attrs, out.raw.buf(), out.attributes.buf()] {
            let _ = part.try_reserve(room);
        }
    }

    /// Decode one `ExportLogsServiceRequest` into `out`. Returns the number of
    /// rows appended. Every record appends exactly one value per column.
    pub fn decode(&mut self, payload: &[u8], out: &mut EventsBatchBuilder) -> usize {
        let mut room = Room::new(Shape::Events, Place::default(), COLUMN_BYTES);
        let rows = self.decode_from(payload, &mut room, out);
        assert!(!room.full(), "a request with more rows than there was room for beside those before it");
        rows
    }

    /// The same of the rows of the request there is `room` for.
    pub(crate) fn decode_from(&mut self, payload: &[u8], room: &mut Room, out: &mut EventsBatchBuilder) -> usize {
        let (before, first) = (out.rows(), room.first());
        let now = now_ns();
        let (mut req, mut at) = room.from(0, payload);
        while let Some((f, v)) = req.next_or_end() {
            if let (1, Value::Bytes(resource_logs)) = (f, v) {
                self.resource_logs(resource_logs, now, room, out);
                if room.full() {
                    room.left(0, at);
                    break;
                }
            }
            at = req.position();
        }
        // Counted with the first of its rows, or with none where it has none.
        out.raw_bytes += if first && (out.rows() > before || !room.full()) { payload.len() } else { 0 };
        out.rows() - before
    }

    fn resource_logs(&mut self, rl: &[u8], now: i64, room: &mut Room, out: &mut EventsBatchBuilder) {
        let mut resource: &[u8] = &[];
        let mut schema_url: &[u8] = &[];
        let mut r = Reader::new(rl);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(b)) => resource = b,
                (3, Value::Bytes(b)) => schema_url = b,
                _ => {}
            }
        }

        room.under(0, resource.len() + schema_url.len());
        let st = &mut self.resource;
        st.host.clear();
        st.service = None;
        st.fragment.clear();
        st.key_data.clear();
        st.key_ends.clear();
        st.dropped = 0;
        st.lossy = false;
        let mut host_found = false;
        let mut r = Reader::new(resource);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(kv)) => {
                    let (key, value) = key_value(kv);
                    let core = key == HOST_KEY || key == SERVICE_KEY;
                    let Some(value) = value else {
                        st.lossy = true;
                        continue;
                    };
                    if core {
                        // The first of each that is a string is the one used.
                        if let Any::Str(s) = any_of(value) {
                            if key == HOST_KEY && !host_found {
                                host_found = true;
                                st.host.extend_from_slice(String::from_utf8_lossy(s).as_bytes());
                            } else if key == SERVICE_KEY && st.service.is_none() {
                                st.service = Some(String::from_utf8_lossy(s).into_owned().into_bytes());
                            }
                        }
                        st.lossy |= is_lossy(value);
                        continue;
                    }
                    if !st.fragment.is_empty() {
                        st.fragment.push(b',');
                    }
                    if past(&st.fragment) {
                        break;
                    }
                    json_str(&mut st.fragment, key);
                    st.fragment.push(b':');
                    st.lossy |= plain_json(&mut st.fragment, value, 0);
                    st.key_data.extend_from_slice(key);
                    st.key_ends.push(st.key_data.len() as u32);
                }
                (2, Value::Varint(n)) => st.dropped = n,
                _ => {}
            }
        }
        if !host_found {
            st.host.extend_from_slice(b"unknown");
        }
        st.typed = None;
        // Which a record writes once more where its own hide them.
        room.may_add(0, st.fragment.len());

        let mut resource = Resource { message: resource, schema_url, keys: None, kept: None };
        let (mut r, mut at) = room.from(1, rl);
        while let Some((f, v)) = r.next_or_end() {
            if let (2, Value::Bytes(scope_logs)) = (f, v) {
                self.scope_logs(scope_logs, &mut resource, now, room, out);
                if room.full() {
                    room.left(1, at);
                    break;
                }
            }
            at = r.position();
        }
    }

    fn scope_logs(&mut self, sl: &[u8], resource: &mut Resource<'_>, now: i64, room: &mut Room, out: &mut EventsBatchBuilder) {
        let mut scope: Option<&[u8]> = None;
        let mut schema_url: &[u8] = &[];
        let mut r = Reader::new(sl);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(b)) => scope = Some(b),
                (3, Value::Bytes(b)) => schema_url = b,
                _ => {}
            }
        }
        let (mut name, mut version): (&[u8], &[u8]) = (&[], &[]);
        let mut dropped = 0u64;
        let mut has_attributes = false;
        let mut r = Reader::new(scope.unwrap_or(&[]));
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(b)) => name = b,
                (2, Value::Bytes(b)) => version = b,
                (3, Value::Bytes(_)) => has_attributes = true,
                (4, Value::Varint(n)) => dropped = n,
                _ => {}
            }
        }

        room.under(1, scope.map_or(0, <[u8]>::len) + schema_url.len());
        let st = &mut self.scope;
        st.source.clear();
        match (&self.resource.service, name.is_empty()) {
            (Some(service), _) => st.source.extend_from_slice(service),
            (None, false) => st.source.extend_from_slice(String::from_utf8_lossy(name).as_bytes()),
            (None, true) => st.source.extend_from_slice(b"otel"),
        }
        st.forces_context = !schema_url.is_empty() || !version.is_empty() || has_attributes || dropped != 0;
        st.lossy = false;
        st.fragment.clear();
        if scope.is_some() || !schema_url.is_empty() {
            let f = &mut st.fragment;
            f.extend_from_slice(b"\"scope\":{");
            let open = f.len();
            let member = |f: &mut Vec<u8>, name: &str| {
                if f.len() > open {
                    f.push(b',');
                }
                f.push(b'"');
                f.extend_from_slice(name.as_bytes());
                f.extend_from_slice(b"\":");
            };
            if !name.is_empty() {
                member(f, "name");
                json_str(f, name);
            }
            if !version.is_empty() {
                member(f, "version");
                json_str(f, version);
            }
            if has_attributes {
                member(f, "attributes");
                f.push(b'{');
                let mut first = true;
                for kv in repeated(scope.unwrap_or(&[]), 3) {
                    let (key, value) = key_value(kv);
                    let Some(value) = value else {
                        st.lossy = true;
                        continue;
                    };
                    if !std::mem::take(&mut first) {
                        f.push(b',');
                    }
                    if past(f) {
                        break;
                    }
                    json_str(f, key);
                    f.push(b':');
                    st.lossy |= plain_json(f, value, 0);
                }
                f.push(b'}');
            }
            if dropped != 0 {
                member(f, "dropped_attributes_count");
                json_int(f, dropped as u32);
            }
            if !schema_url.is_empty() {
                member(f, "schema_url");
                json_str(f, schema_url);
            }
            f.push(b'}');
        }
        st.typed = None;
        // Which only a record with a context writes.
        room.may_add(1, if st.forces_context { 0 } else { st.fragment.len() });

        let (mut r, mut at) = room.from(2, sl);
        while let Some((f, v)) = r.next_or_end() {
            if let (2, Value::Bytes(record)) = (f, v) {
                if !room.takes(record, || (out.rows(), out.bytes())) {
                    return room.left(2, at);
                }
                self.record(record, resource, scope, now, out);
            }
            at = r.position();
        }
    }

    #[inline]
    fn record(
        &mut self,
        lr: &[u8],
        resource: &mut Resource<'_>,
        scope: Option<&[u8]>,
        now: i64,
        out: &mut EventsBatchBuilder,
    ) {
        let mut rec = Record::default();
        let (mut sourcetype, mut index): (Option<&[u8]>, Option<&[u8]>) = (None, None);
        // A record attribute plain JSON cannot hold, and one whose key a
        // resource attribute also has.
        let (mut lossy, mut shadows) = (false, false);
        self.attrs.clear();

        let mut r = Reader::new(lr);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Fixed64(t)) => rec.time = t,
                (2, Value::Varint(n)) => rec.severity_number = n as i32,
                (3, Value::Bytes(b)) => rec.severity_text = b,
                (5, Value::Bytes(b)) => rec.body = Some(b),
                (6, Value::Bytes(kv)) => {
                    let (key, value) = key_value(kv);
                    let Some(value) = value else {
                        lossy = true;
                        continue;
                    };
                    // `sourcetype` and `index` are columns when they are
                    // strings; the last of each wins.
                    if key == b"sourcetype" || key == b"index" {
                        if let Any::Str(s) = any_of(value) {
                            if key.len() == 5 {
                                index = Some(s);
                            } else {
                                sourcetype = Some(s);
                            }
                            continue;
                        }
                    }
                    if !self.attrs.is_empty() {
                        self.attrs.push(b',');
                    }
                    if past(&self.attrs) {
                        break;
                    }
                    json_str(&mut self.attrs, key);
                    self.attrs.push(b':');
                    lossy |= plain_json(&mut self.attrs, value, 0);
                    shadows |= !self.resource.key_ends.is_empty() && self.resource.has_key(key, resource);
                }
                (7, Value::Varint(n)) => rec.dropped = n,
                (8, Value::Fixed32(x)) => rec.flags = x,
                (9, Value::Bytes(b)) => rec.trace_id = b,
                (10, Value::Bytes(b)) => rec.span_id = b,
                (11, Value::Fixed64(t)) => rec.observed = t,
                (12, Value::Bytes(b)) => rec.event_name = b,
                _ => {}
            }
        }

        let clamp = |t: u64| t.min(i64::MAX as u64) as i64;
        out.push_timestamp(if rec.time != 0 {
            clamp(rec.time)
        } else if rec.observed != 0 {
            clamp(rec.observed)
        } else {
            now
        });
        out.host.push_valid(&self.resource.host);
        out.source.push_valid(&self.scope.source);
        out.sourcetype.push(sourcetype.unwrap_or(b"otel:logs"));
        out.index.push(index.unwrap_or(b"main"));
        let body_lossy = match rec.body.map(|body| (body, any_of(body))) {
            Some((_, Any::Str(s))) => {
                out.raw.push(s);
                false
            }
            Some((body, _)) => {
                body_json(out.raw.buf(), body, 0);
                out.raw.commit();
                is_lossy(body)
            }
            None => {
                out.raw.push_valid(b"");
                false
            }
        };
        let any_lossy = body_lossy || lossy || self.resource.lossy || self.scope.lossy;
        let resource_context = !resource.schema_url.is_empty() || self.resource.dropped != 0 || shadows;
        let context = rec.observed != 0
            || rec.severity_number != 0
            || !rec.severity_text.is_empty()
            || rec.dropped != 0
            || rec.flags != 0
            || !rec.trace_id.is_empty()
            || !rec.span_id.is_empty()
            || !rec.event_name.is_empty()
            || resource_context
            || self.scope.forces_context
            || any_lossy;

        let fragment = &self.resource.fragment;
        if !context && fragment.is_empty() && self.attrs.is_empty() {
            out.end_attributes(false);
            return;
        }
        let o = out.attributes_buf();
        o.push(b'{');
        if context {
            o.extend_from_slice(b"\"otel\":{");
            if rec.severity_number != 0 {
                o.extend_from_slice(b"\"severity_number\":");
                json_int(o, rec.severity_number);
                o.push(b',');
            }
            if !rec.severity_text.is_empty() {
                o.extend_from_slice(b"\"severity_text\":");
                json_str(o, rec.severity_text);
                o.push(b',');
            }
            if !rec.trace_id.is_empty() {
                o.extend_from_slice(b"\"trace_id\":");
                json_hex(o, rec.trace_id);
                o.push(b',');
            }
            if !rec.span_id.is_empty() {
                o.extend_from_slice(b"\"span_id\":");
                json_hex(o, rec.span_id);
                o.push(b',');
            }
            if rec.flags != 0 {
                o.extend_from_slice(b"\"flags\":");
                json_int(o, rec.flags);
                o.push(b',');
            }
            if rec.observed != 0 {
                o.extend_from_slice(b"\"observed_time_unix_nano\":");
                json_int(o, rec.observed);
                o.push(b',');
            }
            if !rec.event_name.is_empty() {
                o.extend_from_slice(b"\"event_name\":");
                json_str(o, rec.event_name);
                o.push(b',');
            }
            if rec.dropped != 0 {
                o.extend_from_slice(b"\"dropped_attributes_count\":");
                json_int(o, rec.dropped as u32);
                o.push(b',');
            }
            o.extend_from_slice(b"\"timestamp_source\":\"");
            o.extend_from_slice(if rec.time != 0 {
                b"time_unix_nano" as &[u8]
            } else if rec.observed != 0 {
                b"observed_time_unix_nano"
            } else {
                b"ingest_time"
            });
            o.push(b'"');
            if any_lossy {
                o.extend_from_slice(b",\"any_values\":");
                typed_values(o, rec.body.filter(|_| body_lossy), (resource.message, &mut self.resource.typed), (scope.unwrap_or(&[]), &mut self.scope.typed), lr);
            }
            if resource_context {
                o.extend_from_slice(b",\"resource\":{");
                let open = o.len();
                if !resource.schema_url.is_empty() {
                    o.extend_from_slice(b"\"schema_url\":");
                    json_str(o, resource.schema_url);
                }
                if self.resource.dropped != 0 {
                    if o.len() > open {
                        o.push(b',');
                    }
                    o.extend_from_slice(b"\"dropped_attributes_count\":");
                    json_int(o, self.resource.dropped as u32);
                }
                if shadows {
                    if o.len() > open {
                        o.push(b',');
                    }
                    o.extend_from_slice(b"\"attributes\":{");
                    // As long as what is written of it, or gone through once.
                    if resource.kept.is_none() && resource.message.len() > fragment.len() + 32 * self.resource.key_ends.len() {
                        resource.kept = Some(kept_attributes(resource.message).collect());
                    }
                    match &resource.kept {
                        Some(kept) => shadowed_attributes(o, kept.iter().copied(), lr),
                        None => shadowed_attributes(o, kept_attributes(resource.message), lr),
                    }
                    o.push(b'}');
                }
                o.push(b'}');
            }
            if !self.scope.fragment.is_empty() {
                o.push(b',');
                put(o, &self.scope.fragment);
            }
            o.push(b'}');
        }
        // The resource's attributes, then the record's: a reader that keeps
        // the last of two equal keys keeps the record's.
        let mut first = !context;
        for part in [fragment, &self.attrs] {
            if !part.is_empty() {
                if !std::mem::take(&mut first) {
                    o.push(b',');
                }
                put(o, part);
            }
        }
        o.push(b'}');
        out.end_attributes(true);
    }
}

/// The attributes of a `resource` that are written with each record: those
/// with a value, but for the two that are columns.
fn kept_attributes(resource: &[u8]) -> impl Iterator<Item = (&[u8], &[u8])> {
    repeated(resource, 1).map(key_value).filter_map(|(key, value)| (key != HOST_KEY && key != SERVICE_KEY).then_some((key, value?)))
}

/// The keys of the attributes a record writes as its own.
fn own_keys(lr: &[u8]) -> AHashSet<&[u8]> {
    let column = |key: &[u8], value| (key == b"sourcetype" || key == b"index") && matches!(any_of(value), Any::Str(_));
    repeated(lr, 6).map(key_value).filter(|&(key, value)| value.is_some_and(|value| !column(key, value))).map(|(key, _)| key).collect()
}

/// What the attributes of a `resource` are as JSON, by their keys: what a
/// record writes once more of those its own hide ([`hidden`]).
pub(crate) fn by_key(resource: &[u8]) -> AHashMap<&[u8], usize> {
    let (mut bytes, mut json) = (AHashMap::new(), Vec::new());
    for (key, value) in kept_attributes(resource) {
        json.clear();
        json_str(&mut json, key);
        plain_json(&mut json, value, 0);
        *bytes.entry(key).or_default() += json.len() + 2;
    }
    bytes
}

/// The bytes the record `lr` writes of the attributes its own hide.
pub(crate) fn hidden(lr: &[u8], by_key: &AHashMap<&[u8], usize>) -> usize {
    own_keys(lr).iter().filter_map(|key| by_key.get(key)).sum()
}

/// The resource attributes a record attribute of the same key hides, as
/// `"key":value,…`: the object keeps the record's, the context keeps these.
fn shadowed_attributes<'a>(out: &mut Vec<u8>, resource: impl Iterator<Item = (&'a [u8], &'a [u8])>, lr: &[u8]) {
    let (own, mut first) = (own_keys(lr), true);
    for (key, value) in resource.filter(|(key, _)| own.contains(key)) {
        if past(out) {
            break;
        }
        if !std::mem::take(&mut first) {
            out.push(b',');
        }
        json_str(out, key);
        out.push(b':');
        plain_json(out, value, 0);
    }
}

/// The values plain JSON loses, typed: `{"body":…,"resource_attributes":[…],
/// "scope_attributes":[…],"record_attributes":[…]}` with only the parts that
/// have any. The resource and the scope are given with what was kept of
/// them for the record before ([`typed`]).
fn typed_values(out: &mut Vec<u8>, body: Option<&[u8]>, resource: (&[u8], &mut Option<Vec<u8>>), scope: (&[u8], &mut Option<Vec<u8>>), lr: &[u8]) {
    out.push(b'{');
    let open = out.len();
    if let Some(body) = body {
        out.extend_from_slice(b"\"body\":");
        typed_json(out, body, 0);
    }
    let first = |out: &Vec<u8>| out.len() == open;
    typed(out, first(out), "resource_attributes", resource, 1);
    typed(out, first(out), "scope_attributes", scope, 3);
    typed(out, first(out), "record_attributes", (lr, &mut None), 6);
    out.push(b'}');
}

/// `"name":[…]`, after a comma where it is not the `first`, with the
/// attributes of a message, each a `field` of it, that plain JSON loses; and
/// nothing where it has none. What is written is `kept` for the next where
/// the message is longer than that: one of 10 MB that said nothing was gone
/// through for each of a million records, which was hours, and 14 KB to send.
fn typed(out: &mut Vec<u8>, first: bool, name: &str, (message, kept): (&[u8], &mut Option<Vec<u8>>), field: u32) {
    let comma = |out: &mut Vec<u8>| out.extend_from_slice(if first { b"" } else { b"," });
    if let Some(kept) = kept {
        if !kept.is_empty() {
            comma(out);
            put(out, kept);
        }
        return;
    }
    let mut from = out.len();
    let mut lossy = repeated(message, field).map(key_value).filter(|(_, value)| value.is_none_or(is_lossy)).peekable();
    if lossy.peek().is_some() {
        comma(out);
        from = out.len();
        out.push(b'"');
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(b"\":");
        typed_key_values(out, lossy, 0);
    }
    if out.len() - from < message.len() && !past(out) {
        *kept = Some(out[from..].to_vec());
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::Int64Type;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList};
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use prost::Message;

    thread_local! {
        /// What a column can hold, for a test that says less ([`most`]).
        pub(crate) static MOST: std::cell::Cell<usize> = const { std::cell::Cell::new(COLUMN_BYTES) };
    }

    fn s(v: &str) -> Option<AnyValue> {
        Some(AnyValue { value: Some(any_value::Value::StringValue(v.to_string())) })
    }

    fn kv(k: &str, v: any_value::Value) -> KeyValue {
        KeyValue { key: k.to_string(), value: Some(AnyValue { value: Some(v) }), ..Default::default() }
    }

    fn text(k: &str, v: &str) -> KeyValue {
        kv(k, any_value::Value::StringValue(v.to_string()))
    }

    fn request(resource: Option<Resource>, scope: Option<InstrumentationScope>, records: Vec<LogRecord>) -> Vec<u8> {
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource,
                scope_logs: vec![ScopeLogs { scope, log_records: records, schema_url: String::new() }],
                schema_url: String::new(),
            }],
        }
        .encode_to_vec()
    }

    /// Decode and return each row as (host, source, sourcetype, index, raw, attributes).
    fn rows(payload: &[u8]) -> Vec<[Option<String>; 6]> {
        let mut out = EventsBatchBuilder::new();
        EventsDecoder::new().decode(payload, &mut out);
        let (batch, _) = out.finish();
        assert_eq!(batch.schema(), events_schema());
        (0..batch.num_rows())
            .map(|row| {
                [col::HOST, col::SOURCE, col::SOURCETYPE, col::INDEX, col::RAW, col::ATTRIBUTES].map(|name| {
                    let array = batch.column_by_name(name).unwrap().as_string::<i32>();
                    array.is_valid(row).then(|| array.value(row).to_string())
                })
            })
            .collect()
    }

    fn some(v: &str) -> Option<String> {
        Some(v.to_string())
    }

    #[test]
    fn a_bare_record_has_defaults_and_no_attributes() {
        let payload = request(None, None, vec![LogRecord { time_unix_nano: 5_000, body: s("hello"), ..Default::default() }]);
        assert_eq!(rows(&payload), vec![[some("unknown"), some("otel"), some("otel:logs"), some("main"), some("hello"), None]]);

        let mut out = EventsBatchBuilder::new();
        EventsDecoder::new().decode(&payload, &mut out);
        let (batch, info) = out.finish();
        assert_eq!(batch.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<Int64Type>().value(0), 5_000);
        assert_eq!((info.min_ts_ns, info.max_ts_ns, info.rows), (5_000, 5_000, 1));
        assert_eq!(batch.column_by_name(col::ATTRIBUTES).unwrap().null_count(), 1);
    }

    #[test]
    fn core_keys_become_columns_and_the_rest_one_object() {
        let resource = Resource {
            attributes: vec![text("service.name", "checkout"), text("host.name", "h1"), text("region", "us-west-2")],
            ..Default::default()
        };
        let scope = InstrumentationScope { name: "lib".into(), ..Default::default() };
        let record = LogRecord {
            time_unix_nano: 1,
            body: s("b"),
            attributes: vec![
                text("sourcetype", "nginx"),
                text("index", "web"),
                kv("status", any_value::Value::IntValue(200)),
                kv("ok", any_value::Value::BoolValue(true)),
                kv("ratio", any_value::Value::DoubleValue(0.5)),
                kv("whole", any_value::Value::DoubleValue(2.0)),
                text("path", "/a\"b\\c\n\u{8}\u{1}"),
            ],
            ..Default::default()
        };
        assert_eq!(
            rows(&request(Some(resource.clone()), Some(scope.clone()), vec![record])),
            vec![[
                some("h1"),
                some("checkout"),
                some("nginx"),
                some("web"),
                some("b"),
                some(r#"{"region":"us-west-2","status":200,"ok":true,"ratio":0.5,"whole":2,"path":"/a\"b\\c\n\b\u0001"}"#),
            ]]
        );

        // No service name: the scope's name is the source. A sourcetype that
        // is not a string stays in the object.
        let resource = Resource { attributes: vec![text("host.name", "h2")], ..Default::default() };
        let record = LogRecord {
            time_unix_nano: 1,
            body: s("b"),
            attributes: vec![kv("sourcetype", any_value::Value::BoolValue(true))],
            ..Default::default()
        };
        assert_eq!(
            rows(&request(Some(resource), Some(scope), vec![record])),
            vec![[some("h2"), some("lib"), some("otel:logs"), some("main"), some("b"), some(r#"{"sourcetype":true}"#)]]
        );
    }

    #[test]
    fn otel_fields_go_into_a_context_object() {
        let record = LogRecord {
            time_unix_nano: 2_000,
            observed_time_unix_nano: 2_005,
            severity_number: 9,
            severity_text: "INFO".into(),
            body: s("second"),
            attributes: vec![
                kv("http.status_code", any_value::Value::IntValue(200)),
                kv("tags", any_value::Value::ArrayValue(ArrayValue { values: vec![s("a").unwrap(), s("b\"c").unwrap()] })),
                kv("nested", any_value::Value::KvlistValue(KeyValueList { values: vec![kv("depth", any_value::Value::IntValue(1))] })),
                kv("blob", any_value::Value::BytesValue(vec![1, 2, 3, 0xab])),
            ],
            flags: 1,
            trace_id: vec![0xab; 16],
            span_id: vec![0xcd; 8],
            ..Default::default()
        };
        let payload = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![text("service.name", "checkout"), text("host.name", "h1")],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    scope: Some(InstrumentationScope { name: "lib".into(), version: "1.2".into(), ..Default::default() }),
                    log_records: vec![record],
                    schema_url: "scope-url".into(),
                }],
                schema_url: "res-url".into(),
            }],
        }
        .encode_to_vec();
        let expected = concat!(
            r#"{"otel":{"severity_number":9,"severity_text":"INFO","#,
            r#""trace_id":"abababababababababababababababab","span_id":"cdcdcdcdcdcdcdcd","#,
            r#""flags":1,"observed_time_unix_nano":2005,"timestamp_source":"time_unix_nano","#,
            r#""any_values":{"record_attributes":[{"key":"blob","value":{"type":"bytes","hex":"010203ab"}}]},"#,
            r#""resource":{"schema_url":"res-url"},"#,
            r#""scope":{"name":"lib","version":"1.2","schema_url":"scope-url"}},"#,
            r#""http.status_code":200,"tags":["a","b\"c"],"nested":{"depth":1},"blob":"010203ab"}"#,
        );
        assert_eq!(rows(&payload)[0][5].as_deref(), Some(expected));
    }

    /// The keys of a resource are told apart as well by a set of them, once
    /// they are many, as one by one; and many of a record's with many of its
    /// resource's are not gone through once for each other.
    #[test]
    fn many_attributes_that_hide_many_are_found_in_no_time() {
        let of = |keys: usize| (0..keys).map(|i| text(&format!("k{i}"), "of the resource")).chain([text("host.name", "h"), text("service.name", "s")]).collect::<Vec<_>>();
        let own = || vec![text("k3", "own"), text("host.name", "own"), text("unknown", "own"), text("sourcetype", "k4")];
        for keys in [5, 40] {
            let row = &rows(&request(Some(Resource { attributes: of(keys), ..Default::default() }), None, vec![LogRecord { attributes: own(), ..Default::default() }]))[0];
            assert!(row[5].as_ref().unwrap().contains(r#""resource":{"attributes":{"k3":"of the resource"}}"#), "{keys}: {row:?}");
        }
        let began = std::time::Instant::now();
        let many = of(250_000);
        let row = &rows(&request(Some(Resource { attributes: many.clone(), ..Default::default() }), None, vec![LogRecord { attributes: many, ..Default::default() }]))[0];
        assert_eq!(row[5].as_ref().unwrap().matches("of the resource").count(), 750_000);
        assert!(began.elapsed().as_secs() < 20, "{:?}", began.elapsed());
    }

    /// A resource and a scope that are long and say little are gone through
    /// once and not for each record, and each record is as it was: 14 KB
    /// sent, a resource of 10 MB of nothing over a million records with an
    /// empty body, were hours.
    #[test]
    fn a_long_resource_that_says_nothing_is_not_gone_through_for_each_record() {
        use crate::room::tests::{attribute, message, saying, text};
        const ROWS: usize = 6_000;
        // Fields that none of them has.
        let nothing = b"\x78\x00".repeat(10_000_000);
        let said = message(&[(1, &attribute(b"k", &text(b"of the resource"))), (1, &message(&[(1, b"lost")]))]);
        let scope = message(&[(3, &message(&[(1, b"lost too")]))]);
        // What it loses of its body, of its attributes, and one that hides.
        for own in [message(&[(5, b"")]), message(&[(6, &message(&[(1, b"mine")]))]), message(&[(5, b""), (6, &attribute(b"k", &text(b"mine")))])] {
            for (resource, scope) in [(&said[..], &scope[..]), (&said, b""), (b"", &scope), (b"", b"")] {
                let rows = |rows: usize, more: &[u8]| {
                    let body = saying(Shape::Events, &[&[], &message(&[(1, &[resource, more].concat())]), &message(&[(1, &[scope, more].concat())]), &[]], rows, &own);
                    let mut held = crate::otlp::Rows::new(Shape::Events);
                    assert_eq!(held.decode(&body), rows);
                    let batch = held.finish().0;
                    let attributes = batch.column_by_name("attributes").unwrap().as_string::<i32>();
                    (0..rows).map(|row| attributes.value(row).to_string()).collect::<Vec<_>>()
                };
                let (began, once) = (std::time::Instant::now(), rows(1, b"").remove(0));
                assert!(serde_json::from_str::<serde_json::Value>(&once).is_ok() && once.contains("any_values"), "{once}");
                assert!(rows(ROWS, &nothing).iter().all(|row| *row == once), "{once}");
                assert!(began.elapsed().as_secs() < 5, "{:?}", began.elapsed());
            }
        }
    }

    /// What plain JSON loses of a value is known without writing it.
    #[test]
    fn what_plain_json_loses_is_told_as_it_is_written() {
        use crate::room::tests::{attribute, message, text};
        let nan = message(&[(1, &{
            let mut out = Vec::new();
            crate::pb::put_fixed64(&mut out, 4, f64::NAN.to_bits());
            out
        })]);
        let list = |items: &[u8]| message(&[(5, items)]);
        let map = |entries: &[Vec<u8>]| message(&[(6, &entries.iter().flat_map(|entry| message(&[(1, entry)])).collect::<Vec<_>>())]);
        let mut deep = text(b"a");
        for _ in 0..101 {
            deep = list(&message(&[(1, &deep)]));
        }
        let plain = [text(b"a"), list(&message(&[(1, &text(b"a"))])), map(&[attribute(b"k", &text(b"a")), attribute(b"l", &list(b""))])];
        let lossy = [
            Vec::new(),
            message(&[(7, b"\x01")]),
            list(&nan),
            list(&message(&[(1, b"")])),
            map(&[attribute(b"k", &text(b"a")), message(&[(1, b"l")])]),
            map(&[attribute(b"k", &text(b"a")), attribute(b"l", &text(b"a")), attribute(b"k", &text(b"a"))]),
            map(&[attribute(b"k", &map(&[attribute(b"k", &list(&nan))]))]),
            deep,
        ];
        for (value, loses) in plain.iter().map(|value| (value, false)).chain(lossy.iter().map(|value| (value, true))) {
            assert_eq!((is_lossy(value), plain_json(&mut Vec::new(), value, 0)), (loses, loses), "{value:?}");
        }
    }

    #[test]
    fn a_record_attribute_that_hides_a_resource_attribute_keeps_both() {
        let resource = Resource { attributes: vec![text("env", "prod"), text("zone", "a")], ..Default::default() };
        let record = LogRecord { time_unix_nano: 1, body: s("b"), attributes: vec![text("env", "dev")], ..Default::default() };
        assert_eq!(
            rows(&request(Some(resource), None, vec![record]))[0][5].as_deref(),
            Some(r#"{"otel":{"timestamp_source":"time_unix_nano","resource":{"attributes":{"env":"prod"}}},"env":"prod","zone":"a","env":"dev"}"#)
        );
    }

    #[test]
    fn a_body_that_is_not_a_string_is_stored_as_json() {
        let record = |body: any_value::Value| LogRecord {
            observed_time_unix_nano: 7,
            body: Some(AnyValue { value: Some(body) }),
            ..Default::default()
        };
        let got = rows(&request(
            None,
            None,
            vec![
                record(any_value::Value::IntValue(-3)),
                record(any_value::Value::KvlistValue(KeyValueList { values: vec![kv("k", any_value::Value::DoubleValue(1.0))] })),
                LogRecord::default(),
            ],
        ));
        assert_eq!(
            got[0][4].as_deref(),
            Some(r#"{"stringValue":null,"boolValue":null,"intValue":-3,"doubleValue":null,"arrayValue":null,"kvlistValue":null,"bytesValue":null}"#)
        );
        assert_eq!(got[0][5].as_deref(), Some(r#"{"otel":{"observed_time_unix_nano":7,"timestamp_source":"observed_time_unix_nano"}}"#));
        assert_eq!(
            got[1][4].as_deref(),
            Some(concat!(
                r#"{"stringValue":null,"boolValue":null,"intValue":null,"doubleValue":null,"arrayValue":null,"#,
                r#""kvlistValue":{"values":[{"key":"k","value":{"stringValue":null,"boolValue":null,"intValue":null,"#,
                r#""doubleValue":1.0,"arrayValue":null,"kvlistValue":null,"bytesValue":null}}]},"bytesValue":null}"#,
            ))
        );
        // No body and nothing else: an empty raw and no attributes.
        assert_eq!(got[2][4].as_deref(), Some(""));
        assert_eq!(got[2][5], None);
    }

    #[test]
    fn values_json_cannot_hold_are_kept_typed() {
        let record = LogRecord {
            time_unix_nano: 1,
            body: Some(AnyValue { value: Some(any_value::Value::BytesValue(vec![0xff])) }),
            attributes: vec![
                kv("nan", any_value::Value::DoubleValue(f64::NAN)),
                KeyValue { key: "gone".into(), value: None, ..Default::default() },
                KeyValue { key: "empty".into(), value: Some(AnyValue { value: None }), ..Default::default() },
                kv(
                    "twice",
                    any_value::Value::KvlistValue(KeyValueList {
                        values: vec![kv("k", any_value::Value::IntValue(1)), kv("k", any_value::Value::IntValue(2))],
                    }),
                ),
            ],
            ..Default::default()
        };
        let expected = concat!(
            r#"{"otel":{"timestamp_source":"time_unix_nano","any_values":{"#,
            r#""body":{"type":"bytes","hex":"ff"},"#,
            r#""record_attributes":[{"key":"nan","value":{"type":"double","value":"NaN"}},"#,
            r#"{"key":"gone","value":{"type":"missing"}},"#,
            r#"{"key":"empty","value":{"type":"empty"}},"#,
            r#"{"key":"twice","value":{"type":"kvlist","value":[{"key":"k","value":{"type":"int","value":1}},{"key":"k","value":{"type":"int","value":2}}]}}]}},"#,
            r#""nan":null,"empty":null,"twice":{"k":1,"k":2}}"#,
        );
        assert_eq!(rows(&request(None, None, vec![record]))[0][5].as_deref(), Some(expected));
    }
}
