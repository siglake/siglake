//! OTLP as JSON, turned into the protobuf the rest of the server takes.
//!
//! OTLP over HTTP has two encodings of the same export request: protobuf, and
//! the JSON the OTLP specification lays down ("JSON Protobuf Encoding").
//! The server's decoders read protobuf, so a JSON body is rewritten here as
//! the bytes a protobuf sender would have sent, and from there on nothing
//! knows the difference: the write-ahead log holds the protobuf, and the
//! rows are the same rows.
//!
//! What the specification asks of a receiver, and what is done here:
//!
//! - A key is the field's name in lowerCamelCase (`timeUnixNano`). The name
//!   as the .proto file has it (`time_unix_nano`) is taken too.
//! - A key that names no field is passed over, with its value.
//! - A 64-bit whole number is a string of digits or a number; both are taken
//!   for every whole number.
//! - `traceId`, `spanId` and `parentSpanId` are hexadecimal, in either case.
//!   Every other field of bytes is base64.
//! - An enum is its number; the names (`SPAN_KIND_SERVER`) are taken too.
//! - A decimal is a number, or one of the strings `NaN`, `Infinity` and
//!   `-Infinity`.
//! - `null` is a field left out.
//!
//! The JSON is read once, front to back, and nothing of it is kept but the
//! protobuf being written. A message's fields are written in the order of
//! their numbers whatever order the JSON has them in, and a field that
//! holds its default (0, false, an empty string) is left out, both as a
//! protobuf encoder does it.
//!
//! Rewriting a request's JSON costs a server as much as what it then does
//! with the rows, or more, so it is kept spare. The request's protobuf is
//! written into one buffer: a message goes straight after the
//! room left for its length, which is as many bytes as the last message of
//! its kind took, and is moved only when it takes more or fewer. A key is
//! compared with names made when the program was compiled. The order of a
//! message's fields is looked at only where a key came out of it. And the
//! body is checked to be UTF-8 once, whole, where the JSON reader would
//! check each string.

use crate::batch::Signal;
use crate::pb::{put_bytes, put_fixed32, put_fixed64, put_tag, put_varint, put_varint_field, varint_len, Reader, Value};
use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use std::fmt;
use std::sync::atomic::{AtomicU8, Ordering};

/// What a field holds, as its .proto file says it.
#[derive(Clone, Copy)]
enum Kind {
    Str,
    Bool,
    Uint32,
    Uint64,
    Int64,
    Sint32,
    Fixed32,
    Fixed64,
    Sfixed64,
    Double,
    /// An enum, with the names its numbers have.
    Enum(&'static [(&'static str, u64)]),
    /// Bytes that OTLP writes as hexadecimal: the ids of traces and spans.
    Hex,
    /// Bytes as protobuf's JSON writes them.
    Base64,
    Message(&'static Message),
}

impl Kind {
    fn wants(self) -> &'static str {
        match self {
            Kind::Str => "a string",
            Kind::Bool => "true or false",
            Kind::Uint32 | Kind::Uint64 | Kind::Fixed32 | Kind::Fixed64 => "a whole number that is not negative, or one as a string",
            Kind::Int64 | Kind::Sint32 | Kind::Sfixed64 => "a whole number, or one as a string",
            Kind::Double => "a number",
            Kind::Enum(_) => "an enum's number or name",
            Kind::Hex => "a string of hexadecimal digits",
            Kind::Base64 => "a string of base64",
            Kind::Message(_) => "an object",
        }
    }
}

/// How many values a field has, and how protobuf writes them.
#[derive(Clone, Copy, PartialEq)]
enum Rep {
    /// One value, left out when it is the default (0, false, nothing), as
    /// a protobuf encoder leaves it out.
    One,
    /// One value that is there or is not, so that 0 is written: one of
    /// several a message has one of, or a field its .proto calls optional.
    Set,
    /// Repeated, each value a field of its own: messages.
    Many,
    /// Repeated numbers, written together as one field.
    Packed,
}

impl Rep {
    fn many(self) -> bool {
        matches!(self, Rep::Many | Rep::Packed)
    }
}

struct Field {
    /// The name the .proto file has, from which the JSON name follows.
    name: &'static str,
    /// The name in lowerCamelCase, as OTLP writes a key, and how long it is.
    camel: ([u8; NAME], u8),
    number: u32,
    kind: Kind,
    rep: Rep,
}

impl Field {
    fn camel(&self) -> &[u8] {
        &self.camel.0[..usize::from(self.camel.1)]
    }
}

struct Message {
    /// How many bytes the length of the last message of this kind took: the
    /// room left for the next one's. It is a guess and no more, so that
    /// threads which write it over each other do no harm.
    room: AtomicU8,
    fields: &'static [Field],
}

impl Message {
    /// The field a JSON key says: by its lowerCamelCase name, as OTLP
    /// writes it, or by the name the .proto file has.
    fn field(&'static self, key: &str) -> Option<&'static Field> {
        let key = key.as_bytes();
        self.fields.iter().find(|field| key == field.camel() || key == field.name.as_bytes())
    }
}

/// More letters than any field's name has. A longer name does not compile.
const NAME: usize = 32;

/// A field's name in lowerCamelCase: each underscore gone and the letter
/// after it a capital.
const fn camel(name: &str) -> ([u8; NAME], u8) {
    let name = name.as_bytes();
    let mut out = [0u8; NAME];
    let (mut at, mut len, mut upper) = (0, 0, false);
    while at < name.len() {
        let c = name[at];
        at += 1;
        if c == b'_' {
            upper = true;
            continue;
        }
        out[len] = if upper { c.to_ascii_uppercase() } else { c };
        upper = false;
        len += 1;
    }
    (out, len as u8)
}

macro_rules! field {
    ($name:literal, $number:literal, $kind:expr) => {
        Field { name: $name, camel: camel($name), number: $number, kind: $kind, rep: Rep::One }
    };
    ($name:literal, $number:literal, $kind:expr, $rep:ident) => {
        Field { name: $name, camel: camel($name), number: $number, kind: $kind, rep: Rep::$rep }
    };
}

// opentelemetry/proto/common/v1/common.proto and resource/v1/resource.proto

static ANY_VALUE: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("string_value", 1, Kind::Str, Set),
        field!("bool_value", 2, Kind::Bool, Set),
        field!("int_value", 3, Kind::Int64, Set),
        field!("double_value", 4, Kind::Double, Set),
        field!("array_value", 5, Kind::Message(&ARRAY_VALUE)),
        field!("kvlist_value", 6, Kind::Message(&KEY_VALUE_LIST)),
        field!("bytes_value", 7, Kind::Base64, Set),
    ],
};
static ARRAY_VALUE: Message = Message { room: AtomicU8::new(1), fields: &[field!("values", 1, Kind::Message(&ANY_VALUE), Many)] };
static KEY_VALUE_LIST: Message = Message { room: AtomicU8::new(1), fields: &[field!("values", 1, Kind::Message(&KEY_VALUE), Many)] };
static KEY_VALUE: Message = Message { room: AtomicU8::new(1), fields: &[field!("key", 1, Kind::Str), field!("value", 2, Kind::Message(&ANY_VALUE))] };
static SCOPE: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("name", 1, Kind::Str),
        field!("version", 2, Kind::Str),
        field!("attributes", 3, Kind::Message(&KEY_VALUE), Many),
        field!("dropped_attributes_count", 4, Kind::Uint32),
    ],
};
static RESOURCE: Message =
    Message { room: AtomicU8::new(1), fields: &[field!("attributes", 1, Kind::Message(&KEY_VALUE), Many), field!("dropped_attributes_count", 2, Kind::Uint32)] };

// opentelemetry/proto/logs/v1/logs.proto

static SEVERITY_NUMBER: [(&str, u64); 25] = [
    ("SEVERITY_NUMBER_UNSPECIFIED", 0),
    ("SEVERITY_NUMBER_TRACE", 1),
    ("SEVERITY_NUMBER_TRACE2", 2),
    ("SEVERITY_NUMBER_TRACE3", 3),
    ("SEVERITY_NUMBER_TRACE4", 4),
    ("SEVERITY_NUMBER_DEBUG", 5),
    ("SEVERITY_NUMBER_DEBUG2", 6),
    ("SEVERITY_NUMBER_DEBUG3", 7),
    ("SEVERITY_NUMBER_DEBUG4", 8),
    ("SEVERITY_NUMBER_INFO", 9),
    ("SEVERITY_NUMBER_INFO2", 10),
    ("SEVERITY_NUMBER_INFO3", 11),
    ("SEVERITY_NUMBER_INFO4", 12),
    ("SEVERITY_NUMBER_WARN", 13),
    ("SEVERITY_NUMBER_WARN2", 14),
    ("SEVERITY_NUMBER_WARN3", 15),
    ("SEVERITY_NUMBER_WARN4", 16),
    ("SEVERITY_NUMBER_ERROR", 17),
    ("SEVERITY_NUMBER_ERROR2", 18),
    ("SEVERITY_NUMBER_ERROR3", 19),
    ("SEVERITY_NUMBER_ERROR4", 20),
    ("SEVERITY_NUMBER_FATAL", 21),
    ("SEVERITY_NUMBER_FATAL2", 22),
    ("SEVERITY_NUMBER_FATAL3", 23),
    ("SEVERITY_NUMBER_FATAL4", 24),
];
static LOG_RECORD: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("time_unix_nano", 1, Kind::Fixed64),
        field!("severity_number", 2, Kind::Enum(&SEVERITY_NUMBER)),
        field!("severity_text", 3, Kind::Str),
        field!("body", 5, Kind::Message(&ANY_VALUE)),
        field!("attributes", 6, Kind::Message(&KEY_VALUE), Many),
        field!("dropped_attributes_count", 7, Kind::Uint32),
        field!("flags", 8, Kind::Fixed32),
        field!("trace_id", 9, Kind::Hex),
        field!("span_id", 10, Kind::Hex),
        field!("observed_time_unix_nano", 11, Kind::Fixed64),
        field!("event_name", 12, Kind::Str),
    ],
};
static SCOPE_LOGS: Message = Message {
    room: AtomicU8::new(1),
    fields: &[field!("scope", 1, Kind::Message(&SCOPE)), field!("log_records", 2, Kind::Message(&LOG_RECORD), Many), field!("schema_url", 3, Kind::Str)],
};
static RESOURCE_LOGS: Message = Message {
    room: AtomicU8::new(1),
    fields: &[field!("resource", 1, Kind::Message(&RESOURCE)), field!("scope_logs", 2, Kind::Message(&SCOPE_LOGS), Many), field!("schema_url", 3, Kind::Str)],
};
static LOGS_REQUEST: Message = Message { room: AtomicU8::new(1), fields: &[field!("resource_logs", 1, Kind::Message(&RESOURCE_LOGS), Many)] };

// opentelemetry/proto/trace/v1/trace.proto

static SPAN_KIND: [(&str, u64); 6] = [
    ("SPAN_KIND_UNSPECIFIED", 0),
    ("SPAN_KIND_INTERNAL", 1),
    ("SPAN_KIND_SERVER", 2),
    ("SPAN_KIND_CLIENT", 3),
    ("SPAN_KIND_PRODUCER", 4),
    ("SPAN_KIND_CONSUMER", 5),
];
static STATUS_CODE: [(&str, u64); 3] = [("STATUS_CODE_UNSET", 0), ("STATUS_CODE_OK", 1), ("STATUS_CODE_ERROR", 2)];
static SPAN_STATUS: Message = Message { room: AtomicU8::new(1), fields: &[field!("message", 2, Kind::Str), field!("code", 3, Kind::Enum(&STATUS_CODE))] };
static SPAN_EVENT: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("time_unix_nano", 1, Kind::Fixed64),
        field!("name", 2, Kind::Str),
        field!("attributes", 3, Kind::Message(&KEY_VALUE), Many),
        field!("dropped_attributes_count", 4, Kind::Uint32),
    ],
};
static SPAN_LINK: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("trace_id", 1, Kind::Hex),
        field!("span_id", 2, Kind::Hex),
        field!("trace_state", 3, Kind::Str),
        field!("attributes", 4, Kind::Message(&KEY_VALUE), Many),
        field!("dropped_attributes_count", 5, Kind::Uint32),
        field!("flags", 6, Kind::Fixed32),
    ],
};
static SPAN: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("trace_id", 1, Kind::Hex),
        field!("span_id", 2, Kind::Hex),
        field!("trace_state", 3, Kind::Str),
        field!("parent_span_id", 4, Kind::Hex),
        field!("name", 5, Kind::Str),
        field!("kind", 6, Kind::Enum(&SPAN_KIND)),
        field!("start_time_unix_nano", 7, Kind::Fixed64),
        field!("end_time_unix_nano", 8, Kind::Fixed64),
        field!("attributes", 9, Kind::Message(&KEY_VALUE), Many),
        field!("dropped_attributes_count", 10, Kind::Uint32),
        field!("events", 11, Kind::Message(&SPAN_EVENT), Many),
        field!("dropped_events_count", 12, Kind::Uint32),
        field!("links", 13, Kind::Message(&SPAN_LINK), Many),
        field!("dropped_links_count", 14, Kind::Uint32),
        field!("status", 15, Kind::Message(&SPAN_STATUS)),
        field!("flags", 16, Kind::Fixed32),
    ],
};
static SCOPE_SPANS: Message =
    Message { room: AtomicU8::new(1), fields: &[field!("scope", 1, Kind::Message(&SCOPE)), field!("spans", 2, Kind::Message(&SPAN), Many), field!("schema_url", 3, Kind::Str)] };
static RESOURCE_SPANS: Message = Message {
    room: AtomicU8::new(1),
    fields: &[field!("resource", 1, Kind::Message(&RESOURCE)), field!("scope_spans", 2, Kind::Message(&SCOPE_SPANS), Many), field!("schema_url", 3, Kind::Str)],
};
static TRACES_REQUEST: Message = Message { room: AtomicU8::new(1), fields: &[field!("resource_spans", 1, Kind::Message(&RESOURCE_SPANS), Many)] };

// opentelemetry/proto/metrics/v1/metrics.proto

static AGGREGATION_TEMPORALITY: [(&str, u64); 3] =
    [("AGGREGATION_TEMPORALITY_UNSPECIFIED", 0), ("AGGREGATION_TEMPORALITY_DELTA", 1), ("AGGREGATION_TEMPORALITY_CUMULATIVE", 2)];
static EXEMPLAR: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("time_unix_nano", 2, Kind::Fixed64),
        field!("as_double", 3, Kind::Double, Set),
        field!("span_id", 4, Kind::Hex),
        field!("trace_id", 5, Kind::Hex),
        field!("as_int", 6, Kind::Sfixed64, Set),
        field!("filtered_attributes", 7, Kind::Message(&KEY_VALUE), Many),
    ],
};
static NUMBER_POINT: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("start_time_unix_nano", 2, Kind::Fixed64),
        field!("time_unix_nano", 3, Kind::Fixed64),
        field!("as_double", 4, Kind::Double, Set),
        field!("exemplars", 5, Kind::Message(&EXEMPLAR), Many),
        field!("as_int", 6, Kind::Sfixed64, Set),
        field!("attributes", 7, Kind::Message(&KEY_VALUE), Many),
        field!("flags", 8, Kind::Uint32),
    ],
};
static HISTOGRAM_POINT: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("start_time_unix_nano", 2, Kind::Fixed64),
        field!("time_unix_nano", 3, Kind::Fixed64),
        field!("count", 4, Kind::Fixed64),
        field!("sum", 5, Kind::Double, Set),
        field!("bucket_counts", 6, Kind::Fixed64, Packed),
        field!("explicit_bounds", 7, Kind::Double, Packed),
        field!("exemplars", 8, Kind::Message(&EXEMPLAR), Many),
        field!("attributes", 9, Kind::Message(&KEY_VALUE), Many),
        field!("flags", 10, Kind::Uint32),
        field!("min", 11, Kind::Double, Set),
        field!("max", 12, Kind::Double, Set),
    ],
};
static BUCKETS: Message = Message { room: AtomicU8::new(1), fields: &[field!("offset", 1, Kind::Sint32), field!("bucket_counts", 2, Kind::Uint64, Packed)] };
static EXPONENTIAL_POINT: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("attributes", 1, Kind::Message(&KEY_VALUE), Many),
        field!("start_time_unix_nano", 2, Kind::Fixed64),
        field!("time_unix_nano", 3, Kind::Fixed64),
        field!("count", 4, Kind::Fixed64),
        field!("sum", 5, Kind::Double, Set),
        field!("scale", 6, Kind::Sint32),
        field!("zero_count", 7, Kind::Fixed64),
        field!("positive", 8, Kind::Message(&BUCKETS)),
        field!("negative", 9, Kind::Message(&BUCKETS)),
        field!("flags", 10, Kind::Uint32),
        field!("exemplars", 11, Kind::Message(&EXEMPLAR), Many),
        field!("min", 12, Kind::Double, Set),
        field!("max", 13, Kind::Double, Set),
        field!("zero_threshold", 14, Kind::Double),
    ],
};
static QUANTILE: Message = Message { room: AtomicU8::new(1), fields: &[field!("quantile", 1, Kind::Double), field!("value", 2, Kind::Double)] };
static SUMMARY_POINT: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("start_time_unix_nano", 2, Kind::Fixed64),
        field!("time_unix_nano", 3, Kind::Fixed64),
        field!("count", 4, Kind::Fixed64),
        field!("sum", 5, Kind::Double),
        field!("quantile_values", 6, Kind::Message(&QUANTILE), Many),
        field!("attributes", 7, Kind::Message(&KEY_VALUE), Many),
        field!("flags", 8, Kind::Uint32),
    ],
};
static GAUGE: Message = Message { room: AtomicU8::new(1), fields: &[field!("data_points", 1, Kind::Message(&NUMBER_POINT), Many)] };
static SUM: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("data_points", 1, Kind::Message(&NUMBER_POINT), Many),
        field!("aggregation_temporality", 2, Kind::Enum(&AGGREGATION_TEMPORALITY)),
        field!("is_monotonic", 3, Kind::Bool),
    ],
};
static HISTOGRAM: Message = Message {
    room: AtomicU8::new(1),
    fields: &[field!("data_points", 1, Kind::Message(&HISTOGRAM_POINT), Many), field!("aggregation_temporality", 2, Kind::Enum(&AGGREGATION_TEMPORALITY))],
};
static EXPONENTIAL_HISTOGRAM: Message = Message {
    room: AtomicU8::new(1),
    fields: &[field!("data_points", 1, Kind::Message(&EXPONENTIAL_POINT), Many), field!("aggregation_temporality", 2, Kind::Enum(&AGGREGATION_TEMPORALITY))],
};
static SUMMARY: Message = Message { room: AtomicU8::new(1), fields: &[field!("data_points", 1, Kind::Message(&SUMMARY_POINT), Many)] };
static METRIC: Message = Message {
    room: AtomicU8::new(1),
    fields: &[
        field!("name", 1, Kind::Str),
        field!("description", 2, Kind::Str),
        field!("unit", 3, Kind::Str),
        field!("gauge", 5, Kind::Message(&GAUGE)),
        field!("sum", 7, Kind::Message(&SUM)),
        field!("histogram", 9, Kind::Message(&HISTOGRAM)),
        field!("exponential_histogram", 10, Kind::Message(&EXPONENTIAL_HISTOGRAM)),
        field!("summary", 11, Kind::Message(&SUMMARY)),
        field!("metadata", 12, Kind::Message(&KEY_VALUE), Many),
    ],
};
static SCOPE_METRICS: Message =
    Message { room: AtomicU8::new(1), fields: &[field!("scope", 1, Kind::Message(&SCOPE)), field!("metrics", 2, Kind::Message(&METRIC), Many), field!("schema_url", 3, Kind::Str)] };
static RESOURCE_METRICS: Message = Message {
    room: AtomicU8::new(1),
    fields: &[field!("resource", 1, Kind::Message(&RESOURCE)), field!("scope_metrics", 2, Kind::Message(&SCOPE_METRICS), Many), field!("schema_url", 3, Kind::Str)],
};
static METRICS_REQUEST: Message = Message { room: AtomicU8::new(1), fields: &[field!("resource_metrics", 1, Kind::Message(&RESOURCE_METRICS), Many)] };

/// An export request of one kind of telemetry, sent as JSON, as the
/// protobuf it is. An error says what is wrong with the JSON and where, in
/// words for whoever sent it.
pub fn to_protobuf(signal: Signal, json: &[u8]) -> Result<Vec<u8>, String> {
    let request: &'static Message = match signal {
        Signal::Logs => &LOGS_REQUEST,
        Signal::Traces => &TRACES_REQUEST,
        Signal::Metrics => &METRICS_REQUEST,
    };
    // The protobuf of a request is shorter than its JSON.
    let mut out = Vec::with_capacity(json.len() / 2);
    // A body that is UTF-8 throughout, as JSON is, is read as text, and its
    // strings are not each checked again. One that is not is read as
    // before, which says where it is wrong, or takes it where the bytes
    // that are no text are in a value that is passed over.
    match std::str::from_utf8(json) {
        Ok(text) => whole(request, serde_json::Deserializer::from_str(text), &mut out)?,
        Err(_) => whole(request, serde_json::Deserializer::from_slice(json), &mut out)?,
    }
    Ok(out)
}

fn whole<'de, R: serde_json::de::Read<'de>>(request: &'static Message, mut json: serde_json::Deserializer<R>, out: &mut Vec<u8>) -> Result<(), String> {
    Whole { message: request, out }.deserialize(&mut json).map_err(|err| err.to_string())?;
    json.end().map_err(|err| err.to_string())
}

/// The request itself: an object.
struct Whole<'a> {
    message: &'static Message,
    out: &'a mut Vec<u8>,
}

impl<'de> DeserializeSeed<'de> for Whole<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for Whole<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an export request, which is an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<(), A::Error> {
        message(self.message, map, self.out)
    }
}

/// A key of an object, as the field of the message that it names, if any.
struct Key(&'static Message);

impl<'de> DeserializeSeed<'de> for Key {
    type Value = Option<&'static Field>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for Key {
    type Value = Option<&'static Field>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a key")
    }

    fn visit_str<E: de::Error>(self, key: &str) -> Result<Self::Value, E> {
        Ok(self.0.field(key))
    }
}

/// Write an object's fields to `out` as the fields of a message, in the
/// order of their numbers.
fn message<'de, A: MapAccess<'de>>(message: &'static Message, mut map: A, out: &mut Vec<u8>) -> Result<(), A::Error> {
    let start = out.len();
    // The number of the field written last, and whether every field so far
    // came after one of a number no greater.
    let (mut last, mut ordered) = (0, true);
    while let Some(field) = map.next_key_seed(Key(message))? {
        let Some(field) = field else {
            map.next_value::<IgnoredAny>()?;
            continue;
        };
        let from = out.len();
        map.next_value_seed(Slot { field, out: &mut *out, element: false })?;
        if out.len() > from {
            ordered &= field.number >= last;
            last = field.number;
        }
    }
    // JSON written by an OTLP encoder has its keys in the fields' order, or
    // nearly; what is not is put in order here.
    if !ordered {
        put_in_order(out, start);
    }
    Ok(())
}

/// The fields of the message written from `start` on, put in the order of
/// their numbers, those of one number in the order they came in.
#[cold]
fn put_in_order(out: &mut Vec<u8>, start: usize) {
    let body = out[start..].to_vec();
    // Each field as it was written: its number and where its bytes are.
    let mut written: Vec<(u32, usize, usize)> = Vec::new();
    let mut reader = Reader::new(&body);
    loop {
        let from = reader.position();
        match reader.next() {
            Ok(Some((number, _))) => written.push((number, from, reader.position())),
            Ok(None) => break,
            // What was written here is protobuf.
            Err(_) => return,
        }
    }
    written.sort_by_key(|part| part.0);
    out.truncate(start);
    for (_, from, to) in written {
        out.extend_from_slice(&body[from..to]);
    }
}

/// Write the length of what was written to `out` after the `room` bytes
/// left for it at `at`, and say how many bytes the length took. What was
/// written is moved where that is more or fewer than the room.
fn put_length(out: &mut Vec<u8>, at: usize, room: usize) -> usize {
    let len = out.len() - at - room;
    let took = varint_len(len as u64);
    if took != room {
        if took > room {
            out.resize(out.len() + took - room, 0);
        }
        out.copy_within(at + room..at + room + len, at + took);
        out.truncate(at + took + len);
    }
    let mut left = len as u64;
    for byte in &mut out[at..at + took - 1] {
        *byte = (left as u8) | 0x80;
        left >>= 7;
    }
    out[at + took - 1] = left as u8;
    took
}

/// The value of a field, or with `element` one value of a repeated field.
struct Slot<'a> {
    field: &'static Field,
    out: &'a mut Vec<u8>,
    element: bool,
}

/// A value that is not a list or an object.
enum Token<'a> {
    Bool(bool),
    Unsigned(u64),
    Signed(i64),
    Float(f64),
    Str(&'a str),
}

impl Slot<'_> {
    fn one<E: de::Error>(self, token: Token<'_>) -> Result<(), E> {
        if !self.element && self.field.rep.many() {
            return Err(E::custom(format!("{} is a list", self.field.name)));
        }
        write(self.field, self.element, self.out, token).map_err(E::custom)
    }
}

impl<'de> DeserializeSeed<'de> for Slot<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Slot<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} for {}", self.field.kind.wants(), self.field.name)
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        self.one(Token::Bool(v))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        self.one(Token::Unsigned(v))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        self.one(Token::Signed(v))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        self.one(Token::Float(v))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        self.one(Token::Str(v))
    }

    /// `null`: the field is left out.
    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        match self.element {
            true => Err(E::custom(format!("null in the list {}", self.field.name))),
            false => Ok(()),
        }
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let Slot { field, out, element } = self;
        if element || !field.rep.many() {
            return Err(de::Error::custom(format!("a list where {} takes {}", field.name, field.kind.wants())));
        }
        if field.rep == Rep::Many {
            while seq.next_element_seed(Slot { field, out: &mut *out, element: true })?.is_some() {}
            return Ok(());
        }
        // The numbers together, after their length; none, and the field is
        // left out.
        let start = out.len();
        put_tag(out, field.number, 2);
        let at = out.len();
        out.push(0);
        while seq.next_element_seed(Slot { field, out: &mut *out, element: true })?.is_some() {}
        match out.len() == at + 1 {
            true => out.truncate(start),
            false => {
                put_length(out, at, 1);
            }
        }
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<(), A::Error> {
        let field = self.field;
        let Kind::Message(inner) = field.kind else {
            return Err(de::Error::custom(format!("an object where {} takes {}", field.name, field.kind.wants())));
        };
        if !self.element && field.rep.many() {
            return Err(de::Error::custom(format!("{} is a list", field.name)));
        }
        // A message is written after its length, which is not known until
        // it is written: room is left for it, as much as the last message
        // of this kind took. An empty one is still written: it says that
        // it is there.
        let out = self.out;
        put_tag(out, field.number, 2);
        let at = out.len();
        let room = usize::from(inner.room.load(Ordering::Relaxed)).clamp(1, 10);
        out.extend_from_slice(&[0; 10][..room]);
        message(inner, map, out)?;
        let took = put_length(out, at, room);
        if took != room {
            inner.room.store(took as u8, Ordering::Relaxed);
        }
        Ok(())
    }
}

fn unsigned(token: &Token<'_>, most: u64) -> Option<u64> {
    let v = match *token {
        Token::Unsigned(v) => v,
        Token::Signed(v) => u64::try_from(v).ok()?,
        Token::Float(v) if v.fract() == 0.0 && (0.0..18_446_744_073_709_551_616.0).contains(&v) => v as u64,
        Token::Str(s) => s.parse().ok()?,
        _ => return None,
    };
    (v <= most).then_some(v)
}

fn signed(token: &Token<'_>) -> Option<i64> {
    match *token {
        Token::Unsigned(v) => i64::try_from(v).ok(),
        Token::Signed(v) => Some(v),
        Token::Float(v) if v.fract() == 0.0 && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&v) => Some(v as i64),
        Token::Str(s) => s.parse().ok(),
        _ => None,
    }
}

fn double(token: &Token<'_>) -> Option<f64> {
    match *token {
        Token::Float(v) => Some(v),
        Token::Unsigned(v) => Some(v as f64),
        Token::Signed(v) => Some(v as f64),
        Token::Str("NaN") => Some(f64::NAN),
        Token::Str("Infinity") => Some(f64::INFINITY),
        Token::Str("-Infinity") => Some(f64::NEG_INFINITY),
        Token::Str(s) => s.parse().ok(),
        Token::Bool(_) => None,
    }
}

/// What each byte is worth as a hexadecimal digit, in either case; 255 for
/// one that is none.
const HEX: [u8; 256] = {
    let mut worth = [255u8; 256];
    let mut c = 0;
    while c < 256 {
        worth[c] = match c as u8 {
            b'0'..=b'9' => c as u8 - b'0',
            b'a'..=b'f' => c as u8 - b'a' + 10,
            b'A'..=b'F' => c as u8 - b'A' + 10,
            _ => 255,
        };
        c += 1;
    }
    worth
};

/// The bytes a string of hexadecimal digits says, written to `out` as the
/// field `number`: an id, which is 8 or 16 bytes where it is rightly made.
/// None where the string is not pairs of such digits; `out` is then of no
/// use, as it is after any error.
fn put_hex(out: &mut Vec<u8>, number: u32, s: &str) -> Option<()> {
    let s = s.as_bytes();
    if s.len() % 2 != 0 {
        return None;
    }
    put_tag(out, number, 2);
    put_varint(out, (s.len() / 2) as u64);
    out.reserve(s.len() / 2);
    for pair in s.chunks_exact(2) {
        let (high, low) = (HEX[usize::from(pair[0])], HEX[usize::from(pair[1])]);
        if (high | low) > 15 {
            return None;
        }
        out.push(high << 4 | low);
    }
    Some(())
}

/// Base64 as protobuf's JSON takes it: either alphabet, padded or not.
fn base64(s: &str) -> Option<Vec<u8>> {
    let s = s.trim_end_matches('=').as_bytes();
    if s.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let (mut held, mut bits) = (0u32, 0u32);
    for &c in s {
        let six = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        held = (held << 6) | u32::from(six);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((held >> bits) as u8);
        }
    }
    Some(out)
}

/// Write one value of a field: the field whole, or with `element` one of
/// the values of a repeated field, which for packed numbers is the value
/// alone, to stand among the others of its field.
fn write(field: &Field, element: bool, out: &mut Vec<u8>, token: Token<'_>) -> Result<(), String> {
    let number = field.number;
    let packed = element && field.rep == Rep::Packed;
    // A single value that is the default is left out, unless the field is
    // one that is there or is not.
    let kept = element || field.rep == Rep::Set;
    let wrong = || format!("{} takes {}", field.name, field.kind.wants());
    match field.kind {
        Kind::Str => match token {
            Token::Str(s) if kept || !s.is_empty() => put_bytes(out, number, s.as_bytes()),
            Token::Str(_) => {}
            _ => return Err(wrong()),
        },
        Kind::Bool => match token {
            Token::Bool(v) if kept || v => put_varint_field(out, number, u64::from(v)),
            Token::Bool(_) => {}
            _ => return Err(wrong()),
        },
        Kind::Uint32 | Kind::Uint64 | Kind::Int64 | Kind::Sint32 | Kind::Enum(_) => {
            let v = match field.kind {
                Kind::Uint32 => unsigned(&token, u64::from(u32::MAX)),
                Kind::Uint64 => unsigned(&token, u64::MAX),
                Kind::Int64 => signed(&token).map(|v| v as u64),
                // Zigzag: the sign in the lowest bit.
                Kind::Sint32 => signed(&token).and_then(|v| i32::try_from(v).ok()).map(|v| u64::from(((v << 1) ^ (v >> 31)) as u32)),
                Kind::Enum(names) => match token {
                    Token::Str(name) => names.iter().find(|(known, _)| *known == name).map(|(_, v)| *v).or_else(|| name.parse::<u32>().ok().map(u64::from)),
                    ref token => unsigned(token, i32::MAX as u64),
                },
                _ => None,
            }
            .ok_or_else(wrong)?;
            match packed {
                true => put_varint(out, v),
                false if kept || v != 0 => put_varint_field(out, number, v),
                false => {}
            }
        }
        Kind::Fixed32 => {
            let v = unsigned(&token, u64::from(u32::MAX)).ok_or_else(wrong)? as u32;
            if kept || v != 0 {
                put_fixed32(out, number, v);
            }
        }
        Kind::Fixed64 | Kind::Sfixed64 | Kind::Double => {
            let v = match field.kind {
                Kind::Fixed64 => unsigned(&token, u64::MAX),
                Kind::Sfixed64 => signed(&token).map(|v| v as u64),
                _ => double(&token).map(f64::to_bits),
            }
            .ok_or_else(wrong)?;
            // A decimal's default is zero of either sign.
            let default = v == 0 || (matches!(field.kind, Kind::Double) && f64::from_bits(v) == 0.0);
            match packed {
                true => out.extend_from_slice(&v.to_le_bytes()),
                false if kept || !default => put_fixed64(out, number, v),
                false => {}
            }
        }
        Kind::Hex => {
            let Token::Str(s) = token else { return Err(wrong()) };
            // An id that is not there is written by some as an empty string.
            if kept || !s.is_empty() {
                put_hex(out, number, s).ok_or_else(wrong)?;
            }
        }
        Kind::Base64 => {
            let Token::Str(s) = token else { return Err(wrong()) };
            let bytes = base64(s).ok_or_else(wrong)?;
            if kept || !bytes.is_empty() {
                put_bytes(out, number, &bytes);
            }
        }
        Kind::Message(_) => return Err(wrong()),
    }
    Ok(())
}

/// An export request of one kind of telemetry, given as protobuf, as the
/// JSON the OTLP specification lays down for it: keys in lowerCamelCase, a
/// 64-bit whole number as a string of digits, the ids of traces and spans
/// in hexadecimal and other bytes in base64, an enum as its number, and a
/// decimal that is no number as one of the three strings. A field the
/// protobuf does not hold is left out, as is one it holds as the default a
/// protobuf encoder need not write (0, false, nothing), and one this does
/// not know is passed over.
///
/// A server has no use for this. The load generator's JSON payload files
/// are made with it (`siglake payload-json`), so that what a server does
/// with JSON is measured on the requests its protobuf is measured on.
pub fn to_json(signal: Signal, protobuf: &[u8]) -> Result<Vec<u8>, String> {
    let request: &'static Message = match signal {
        Signal::Logs => &LOGS_REQUEST,
        Signal::Traces => &TRACES_REQUEST,
        Signal::Metrics => &METRICS_REQUEST,
    };
    // The JSON of a request is some three times its protobuf.
    let mut out = Vec::with_capacity(protobuf.len() * 3);
    object(request, protobuf, &mut out)?;
    Ok(out)
}

/// A message as an object: each field it holds once, under its name, in
/// the order of the fields' numbers, and a repeated field as a list.
fn object(message: &'static Message, bytes: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
    let mut held: Vec<(&'static Field, Value<'_>)> = Vec::new();
    let mut reader = Reader::new(bytes);
    while let Some((number, value)) = reader.next().map_err(|err| err.0.to_string())? {
        if let Some(field) = message.fields.iter().find(|field| field.number == number) {
            held.push((field, value));
        }
    }
    // An encoder writes a message's fields in order. What is not is put in
    // order, the values of a field kept as they came.
    if held.windows(2).any(|pair| pair[0].0.number > pair[1].0.number) {
        held.sort_by_key(|(field, _)| field.number);
    }
    out.push(b'{');
    let mut rest = held.as_slice();
    let mut first = true;
    while let Some(&(field, _)) = rest.first() {
        let run = rest.iter().take_while(|(other, _)| other.number == field.number).count();
        let (values, after) = rest.split_at(run);
        rest = after;
        // A default that need not have been written is not written here:
        // nor is it kept when the JSON is read.
        if field.rep == Rep::One && defaulted(field.kind, values[run - 1].1) {
            continue;
        }
        if !std::mem::replace(&mut first, false) {
            out.push(b',');
        }
        key(field.name, out);
        if field.rep.many() {
            out.push(b'[');
            let mut any = false;
            for &(_, value) in values {
                elements(field, value, &mut any, out)?;
            }
            out.push(b']');
        } else {
            // Of a field written more than once the last stands.
            one(field, values[run - 1].1, out)?;
        }
    }
    out.push(b'}');
    Ok(())
}

/// Whether a value is its kind's default: 0, false, nothing. A message is
/// never: an empty one says that it is there.
fn defaulted(kind: Kind, value: Value<'_>) -> bool {
    match (kind, value) {
        (Kind::Message(_), _) => false,
        (Kind::Double, Value::Fixed64(bits)) => f64::from_bits(bits) == 0.0,
        (_, Value::Varint(v)) | (_, Value::Fixed64(v)) => v == 0,
        (_, Value::Fixed32(v)) => v == 0,
        (_, Value::Bytes(bytes)) => bytes.is_empty(),
    }
}

/// A field's name as a key: lowerCamelCase, and the colon after it.
fn key(name: &str, out: &mut Vec<u8>) {
    out.push(b'"');
    let mut upper = false;
    for c in name.bytes() {
        match c {
            b'_' => upper = true,
            c if std::mem::replace(&mut upper, false) => out.push(c.to_ascii_uppercase()),
            c => out.push(c),
        }
    }
    out.extend_from_slice(b"\":");
}

/// What one field of a repeated one holds, as values of a list: one value,
/// or for numbers written together each of them.
fn elements(field: &'static Field, value: Value<'_>, any: &mut bool, out: &mut Vec<u8>) -> Result<(), String> {
    let mut element = |value: Value<'_>, out: &mut Vec<u8>| {
        if std::mem::replace(any, true) {
            out.push(b',');
        }
        one(field, value, out)
    };
    let (Rep::Packed, Value::Bytes(mut together)) = (field.rep, value) else {
        return element(value, out);
    };
    let cut = || format!("the numbers of {} are cut short", field.name);
    match field.kind {
        Kind::Fixed64 | Kind::Sfixed64 | Kind::Double => {
            if together.len() % 8 != 0 {
                return Err(cut());
            }
            for eight in together.chunks_exact(8) {
                element(Value::Fixed64(u64::from_le_bytes(eight.try_into().expect("eight bytes"))), out)?;
            }
        }
        Kind::Fixed32 => {
            if together.len() % 4 != 0 {
                return Err(cut());
            }
            for four in together.chunks_exact(4) {
                element(Value::Fixed32(u32::from_le_bytes(four.try_into().expect("four bytes"))), out)?;
            }
        }
        _ => {
            while !together.is_empty() {
                let (mut v, mut used) = (0u64, 0usize);
                loop {
                    let Some(&byte) = together.get(used) else { return Err(cut()) };
                    v |= u64::from(byte & 0x7f) << (7 * used);
                    used += 1;
                    if byte & 0x80 == 0 {
                        break;
                    }
                    if used == 10 {
                        return Err(cut());
                    }
                }
                together = &together[used..];
                element(Value::Varint(v), out)?;
            }
        }
    }
    Ok(())
}

/// One value of a field, as JSON.
fn one(field: &'static Field, value: Value<'_>, out: &mut Vec<u8>) -> Result<(), String> {
    use std::io::Write as _;
    const HEX: &[u8; 16] = b"0123456789abcdef";
    const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    match (field.kind, value) {
        (Kind::Str, Value::Bytes(text)) => {
            let text = std::str::from_utf8(text).map_err(|_| format!("{} is not UTF-8", field.name))?;
            serde_json::to_writer(&mut *out, text).map_err(|err| err.to_string())?;
        }
        (Kind::Bool, Value::Varint(v)) => out.extend_from_slice(if v != 0 { b"true" } else { b"false" }),
        (Kind::Uint32, Value::Varint(v)) => {
            let _ = write!(out, "{}", v as u32);
        }
        // An enum is a whole number of 32 bits, which below zero fills ten bytes.
        (Kind::Enum(_), Value::Varint(v)) => {
            let _ = write!(out, "{}", v as i32);
        }
        // Zigzag: the sign in the lowest bit.
        (Kind::Sint32, Value::Varint(v)) => {
            let v = v as u32;
            let _ = write!(out, "{}", ((v >> 1) as i32) ^ -((v & 1) as i32));
        }
        (Kind::Uint64, Value::Varint(v)) | (Kind::Fixed64, Value::Fixed64(v)) => {
            let _ = write!(out, "\"{v}\"");
        }
        (Kind::Int64, Value::Varint(v)) | (Kind::Sfixed64, Value::Fixed64(v)) => {
            let _ = write!(out, "\"{}\"", v as i64);
        }
        (Kind::Fixed32, Value::Fixed32(v)) => {
            let _ = write!(out, "{v}");
        }
        (Kind::Double, Value::Fixed64(bits)) => match f64::from_bits(bits) {
            v if v.is_nan() => out.extend_from_slice(b"\"NaN\""),
            v if v.is_infinite() => out.extend_from_slice(if v > 0.0 { &b"\"Infinity\""[..] } else { &b"\"-Infinity\""[..] }),
            v => serde_json::to_writer(&mut *out, &v).map_err(|err| err.to_string())?,
        },
        (Kind::Hex, Value::Bytes(bytes)) => {
            out.push(b'"');
            for byte in bytes {
                out.extend_from_slice(&[HEX[usize::from(byte >> 4)], HEX[usize::from(byte & 15)]]);
            }
            out.push(b'"');
        }
        (Kind::Base64, Value::Bytes(bytes)) => {
            out.push(b'"');
            for three in bytes.chunks(3) {
                let n = u32::from(three[0]) << 16 | u32::from(*three.get(1).unwrap_or(&0)) << 8 | u32::from(*three.get(2).unwrap_or(&0));
                let six = |shift: u32| BASE64[(n >> shift) as usize & 63];
                out.extend_from_slice(&[six(18), six(12), if three.len() > 1 { six(6) } else { b'=' }, if three.len() > 2 { six(0) } else { b'=' }]);
            }
            out.push(b'"');
        }
        (Kind::Message(inner), Value::Bytes(bytes)) => object(inner, bytes, out)?,
        _ => return Err(format!("{} is not written as protobuf writes {}", field.name, field.kind.wants())),
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList};
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::metrics::v1::{
        exemplar, exponential_histogram_data_point::Buckets, metric::Data, number_data_point, summary_data_point::ValueAtQuantile, Exemplar, ExponentialHistogram,
        ExponentialHistogramDataPoint, Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, Summary, SummaryDataPoint,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{span, ResourceSpans, ScopeSpans, Span, Status};
    use prost::Message as _;

    fn any(value: any_value::Value) -> Option<AnyValue> {
        Some(AnyValue { value: Some(value) })
    }

    fn kv(key: &str, value: any_value::Value) -> KeyValue {
        KeyValue { key: key.into(), value: any(value), ..Default::default() }
    }

    fn text(key: &str, value: &str) -> KeyValue {
        kv(key, any_value::Value::StringValue(value.into()))
    }

    /// One of every kind of attribute value, nested ones among them.
    fn every_value() -> Vec<KeyValue> {
        vec![
            text("service.name", "checkout"),
            text("empty", ""),
            kv("http.response.status_code", any_value::Value::IntValue(503)),
            kv("below", any_value::Value::IntValue(-7)),
            kv("ratio", any_value::Value::DoubleValue(0.25)),
            kv("sampled", any_value::Value::BoolValue(true)),
            kv("not", any_value::Value::BoolValue(false)),
            kv("raw", any_value::Value::BytesValue(vec![0, 1, 2, 250, 251, 252, 253])),
            kv(
                "tags",
                any_value::Value::ArrayValue(ArrayValue {
                    values: vec![any(any_value::Value::StringValue("a".into())).unwrap(), any(any_value::Value::IntValue(2)).unwrap()],
                }),
            ),
            kv(
                "nested",
                any_value::Value::KvlistValue(KeyValueList {
                    values: vec![kv("depth", any_value::Value::IntValue(1)), kv("inner", any_value::Value::KvlistValue(KeyValueList { values: vec![text("k", "v")] }))],
                }),
            ),
        ]
    }

    fn resource() -> Option<Resource> {
        Some(Resource { attributes: every_value(), dropped_attributes_count: 2, ..Default::default() })
    }

    fn scope() -> Option<InstrumentationScope> {
        Some(InstrumentationScope { name: "lib".into(), version: "1.2".into(), attributes: vec![text("build", "abc")], dropped_attributes_count: 1, ..Default::default() })
    }

    /// A request with every field of every message of logs, which [`crate::malformed`] makes wrong.
    pub(crate) fn logs() -> ExportLogsServiceRequest {
        let record = LogRecord {
            time_unix_nano: 1_797_524_338_159_618_965,
            observed_time_unix_nano: u64::MAX,
            severity_number: 17,
            severity_text: "ERROR".into(),
            body: any(any_value::Value::StringValue("charge failed: \"card\" declined\n".into())),
            attributes: every_value(),
            dropped_attributes_count: 3,
            flags: 1,
            trace_id: (1..=16).collect(),
            span_id: (200..208).collect(),
            event_name: "charge".into(),
        };
        let bare = LogRecord { time_unix_nano: 5, body: any(any_value::Value::KvlistValue(KeyValueList { values: vec![text("msg", "hello")] })), ..Default::default() };
        ExportLogsServiceRequest {
            resource_logs: vec![
                ResourceLogs {
                    resource: resource(),
                    scope_logs: vec![
                        ScopeLogs { scope: scope(), log_records: vec![record, bare], schema_url: "https://opentelemetry.io/schemas/1.34.0".into() },
                        ScopeLogs { scope: None, log_records: vec![LogRecord { time_unix_nano: 6, ..Default::default() }], schema_url: String::new() },
                    ],
                    schema_url: "https://opentelemetry.io/schemas/1.34.0".into(),
                },
                ResourceLogs { resource: None, scope_logs: vec![], schema_url: String::new() },
            ],
        }
    }

    pub(crate) fn traces() -> ExportTraceServiceRequest {
        let root = Span {
            trace_id: vec![7; 16],
            span_id: vec![1; 8],
            trace_state: "vendor=a".into(),
            parent_span_id: vec![],
            flags: 0x101,
            name: "GET /cart".into(),
            kind: 2,
            start_time_unix_nano: 1_797_524_407_563_675_080,
            end_time_unix_nano: 1_797_524_407_563_743_940,
            attributes: every_value(),
            dropped_attributes_count: 3,
            events: vec![
                span::Event { time_unix_nano: 1_797_524_407_563_700_000, name: "cache miss".into(), attributes: vec![text("key", "cart:17")], dropped_attributes_count: 1 },
                span::Event { time_unix_nano: 2_200, name: "retry".into(), ..Default::default() },
            ],
            dropped_events_count: 4,
            links: vec![span::Link {
                trace_id: vec![9; 16],
                span_id: vec![8; 8],
                trace_state: "vendor=b".into(),
                attributes: vec![text("reason", "batch")],
                dropped_attributes_count: 2,
                flags: 256,
            }],
            dropped_links_count: 5,
            status: Some(Status { message: "upstream timed out".into(), code: 2 }),
        };
        let child = Span { trace_id: vec![7; 16], span_id: vec![2; 8], parent_span_id: vec![1; 8], name: "SELECT carts".into(), kind: 3, ..Default::default() };
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: resource(),
                scope_spans: vec![ScopeSpans { scope: scope(), spans: vec![root, child], schema_url: "https://opentelemetry.io/schemas/1.34.0".into() }],
                schema_url: String::new(),
            }],
        }
    }

    pub(crate) fn metrics() -> ExportMetricsServiceRequest {
        let metric = |name: &str, data: Data| Metric { name: name.into(), description: format!("what {name} is"), unit: "By".into(), data: Some(data), metadata: vec![text("origin", "test")] };
        let exemplar = Exemplar {
            filtered_attributes: vec![text("user", "u-9")],
            time_unix_nano: 5_900,
            span_id: vec![2; 8],
            trace_id: vec![3; 16],
            value: Some(exemplar::Value::AsInt(-1)),
        };
        let gauge = Gauge {
            data_points: vec![
                NumberDataPoint { attributes: every_value(), time_unix_nano: 5_000, value: Some(number_data_point::Value::AsInt(-712)), ..Default::default() },
                NumberDataPoint { attributes: vec![text("state", "free")], time_unix_nano: 5_000, value: Some(number_data_point::Value::AsDouble(0.0)), flags: 1, ..Default::default() },
            ],
        };
        let sum = Sum {
            data_points: vec![NumberDataPoint {
                attributes: vec![text("order.type", "express")],
                start_time_unix_nano: 1_000,
                time_unix_nano: 6_000,
                value: Some(number_data_point::Value::AsInt(0)),
                exemplars: vec![exemplar.clone(), Exemplar { time_unix_nano: 1, value: Some(exemplar::Value::AsDouble(1.5)), ..Default::default() }],
                flags: 0,
            }],
            aggregation_temporality: 2,
            is_monotonic: true,
        };
        let histogram = Histogram {
            data_points: vec![
                HistogramDataPoint {
                    attributes: vec![text("http.route", "/cart")],
                    start_time_unix_nano: 1_000,
                    time_unix_nano: 6_000,
                    count: 7,
                    sum: Some(0.0),
                    bucket_counts: vec![1, 0, 4, u64::MAX],
                    explicit_bounds: vec![0.005, 0.25, 10.0],
                    exemplars: vec![exemplar.clone()],
                    flags: 0,
                    min: Some(-0.5),
                    max: Some(9.75),
                },
                HistogramDataPoint { time_unix_nano: 6_000, count: 0, ..Default::default() },
            ],
            aggregation_temporality: 1,
        };
        let exponential = ExponentialHistogram {
            data_points: vec![ExponentialHistogramDataPoint {
                attributes: vec![text("rpc.method", "Charge")],
                start_time_unix_nano: 1_000,
                time_unix_nano: 6_000,
                count: 9,
                sum: Some(12.5),
                scale: -3,
                zero_count: 2,
                positive: Some(Buckets { offset: -4, bucket_counts: vec![1, 2, 300, 1 << 40] }),
                negative: Some(Buckets { offset: 5, bucket_counts: vec![] }),
                flags: 0,
                exemplars: vec![exemplar],
                min: Some(0.0),
                max: Some(8.0),
                zero_threshold: 0.001,
            }],
            aggregation_temporality: 2,
        };
        let summary = Summary {
            data_points: vec![SummaryDataPoint {
                attributes: vec![text("pool", "db")],
                start_time_unix_nano: 1_000,
                time_unix_nano: 6_000,
                count: 11,
                sum: 4.5,
                quantile_values: vec![ValueAtQuantile { quantile: 0.5, value: 0.1 }, ValueAtQuantile { quantile: 0.99, value: 2.5 }],
                flags: 0,
            }],
        };
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: resource(),
                scope_metrics: vec![ScopeMetrics {
                    scope: scope(),
                    metrics: vec![
                        metric("memory.used", Data::Gauge(gauge)),
                        metric("orders", Data::Sum(sum)),
                        metric("http.server.request.duration", Data::Histogram(histogram)),
                        metric("rpc.server.duration", Data::ExponentialHistogram(exponential)),
                        metric("pool.wait", Data::Summary(summary)),
                    ],
                    schema_url: "https://opentelemetry.io/schemas/1.34.0".into(),
                }],
                schema_url: String::new(),
            }],
        }
    }

    /// The JSON that the OpenTelemetry project's own encoder writes for a
    /// request, rewritten here, is the request again: every field of every
    /// message of the three kinds.
    #[test]
    fn what_the_reference_encoder_writes_comes_back_as_the_request() {
        let request = logs();
        let json = serde_json::to_vec(&request).unwrap();
        let bytes = to_protobuf(Signal::Logs, &json).unwrap();
        assert_eq!(ExportLogsServiceRequest::decode(bytes.as_slice()).unwrap(), request, "{}", String::from_utf8_lossy(&json));
        assert_eq!(crate::otlp::count_log_records(&bytes).unwrap(), 3);

        let request = traces();
        let json = serde_json::to_vec(&request).unwrap();
        let bytes = to_protobuf(Signal::Traces, &json).unwrap();
        assert_eq!(ExportTraceServiceRequest::decode(bytes.as_slice()).unwrap(), request, "{}", String::from_utf8_lossy(&json));
        assert_eq!(crate::otlp::count_log_records(&bytes).unwrap(), 2);

        let request = metrics();
        let json = serde_json::to_vec(&request).unwrap();
        let bytes = to_protobuf(Signal::Metrics, &json).unwrap();
        assert_eq!(ExportMetricsServiceRequest::decode(bytes.as_slice()).unwrap(), request, "{}", String::from_utf8_lossy(&json));
        assert_eq!(crate::points::count_data_points(&bytes).unwrap(), 7);
    }

    /// What is rewritten is what a protobuf encoder writes, to the byte:
    /// the fields in the order of their numbers and defaults left out.
    /// Logs and traces; metrics are compared as messages, above.
    #[test]
    fn the_protobuf_is_the_reference_encoders_to_the_byte() {
        let request = traces();
        let bytes = to_protobuf(Signal::Traces, &serde_json::to_vec(&request).unwrap()).unwrap();
        assert_eq!(bytes, request.encode_to_vec());
        let request = logs();
        let bytes = to_protobuf(Signal::Logs, &serde_json::to_vec(&request).unwrap()).unwrap();
        assert_eq!(bytes, request.encode_to_vec());
    }

    /// A request's protobuf written as JSON is, rewritten here, the protobuf
    /// again, and the reference decoder reads the JSON as the request:
    /// every field of every message of the three kinds.
    #[test]
    fn protobuf_written_as_json_comes_back_as_the_request() {
        let request = logs();
        let protobuf = request.encode_to_vec();
        let json = to_json(Signal::Logs, &protobuf).unwrap();
        assert_eq!(to_protobuf(Signal::Logs, &json).unwrap(), protobuf, "{}", String::from_utf8_lossy(&json));
        assert_eq!(serde_json::from_slice::<ExportLogsServiceRequest>(&json).unwrap(), request, "{}", String::from_utf8_lossy(&json));

        let request = traces();
        let protobuf = request.encode_to_vec();
        let json = to_json(Signal::Traces, &protobuf).unwrap();
        assert_eq!(to_protobuf(Signal::Traces, &json).unwrap(), protobuf, "{}", String::from_utf8_lossy(&json));
        assert_eq!(serde_json::from_slice::<ExportTraceServiceRequest>(&json).unwrap(), request, "{}", String::from_utf8_lossy(&json));

        // Metrics as messages: the reference encoder does not write every
        // message of theirs in the order of its fields' numbers.
        let request = metrics();
        let json = to_json(Signal::Metrics, &request.encode_to_vec()).unwrap();
        let again = to_protobuf(Signal::Metrics, &json).unwrap();
        assert_eq!(ExportMetricsServiceRequest::decode(again.as_slice()).unwrap(), request, "{}", String::from_utf8_lossy(&json));
        assert_eq!(serde_json::from_slice::<ExportMetricsServiceRequest>(&json).unwrap(), request, "{}", String::from_utf8_lossy(&json));
        // And written twice it is the same JSON: nothing is lost on the way.
        assert_eq!(to_json(Signal::Metrics, &again).unwrap(), json);
    }

    /// Protobuf as another encoder may write it: a message's fields out of
    /// their order, one this does not know, a repeated number's values each
    /// by itself or together; and what the JSON has as strings.
    #[test]
    fn protobuf_written_another_way_is_the_same_json() {
        let mut record = Vec::new();
        put_bytes(&mut record, 99, b"not known");
        put_bytes(&mut record, 9, &[0x4b, 0xf9, 0x2f, 0x00]);
        put_varint_field(&mut record, 2, 9);
        put_fixed64(&mut record, 1, 1_766_000_000_000_000_000);
        let (mut scope_logs, mut resource_logs, mut request) = (Vec::new(), Vec::new(), Vec::new());
        put_bytes(&mut scope_logs, 2, &record);
        put_bytes(&mut resource_logs, 2, &scope_logs);
        put_bytes(&mut request, 1, &resource_logs);
        let json = to_json(Signal::Logs, &request).unwrap();
        assert_eq!(
            String::from_utf8(json).unwrap(),
            r#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"1766000000000000000","severityNumber":9,"traceId":"4bf92f00"}]}]}]}"#
        );

        let mut point = Vec::new();
        let mut bounds = Vec::new();
        for bound in [0.5, f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            bounds.extend_from_slice(&bound.to_bits().to_le_bytes());
        }
        put_bytes(&mut point, 7, &bounds);
        put_fixed64(&mut point, 6, 1);
        put_fixed64(&mut point, 6, u64::MAX);
        put_fixed64(&mut point, 5, 0f64.to_bits());
        let mut out = Vec::new();
        object(&HISTOGRAM_POINT, &point, &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), r#"{"sum":0.0,"bucketCounts":["1","18446744073709551615"],"explicitBounds":[0.5,"Infinity","-Infinity","NaN"]}"#);

        let mut buckets = Vec::new();
        put_varint_field(&mut buckets, 1, 5); // zigzag of -3
        let mut counts = Vec::new();
        for count in [0u64, 300, u64::MAX] {
            put_varint(&mut counts, count);
        }
        put_bytes(&mut buckets, 2, &counts);
        let mut out = Vec::new();
        object(&BUCKETS, &buckets, &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), r#"{"offset":-3,"bucketCounts":["0","300","18446744073709551615"]}"#);

        // A default an encoder wrote all the same is left out; one of a field that is there or is not, never.
        let mut sum = Vec::new();
        put_varint_field(&mut sum, 2, 2);
        put_varint_field(&mut sum, 3, 0);
        let mut out = Vec::new();
        object(&SUM, &sum, &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), r#"{"aggregationTemporality":2}"#);
        let mut value = Vec::new();
        put_varint_field(&mut value, 3, 0);
        let mut out = Vec::new();
        object(&ANY_VALUE, &value, &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), r#"{"intValue":"0"}"#);

        // Bytes that are no id are base64, padded.
        for (bytes, written) in [(&b"a"[..], "YQ=="), (b"ab", "YWI="), (b"abc", "YWJj"), (&[0xfb, 0xff, 0xfe][..], "+//+")] {
            let mut value = Vec::new();
            put_bytes(&mut value, 7, bytes);
            let mut out = Vec::new();
            object(&ANY_VALUE, &value, &mut out).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), format!(r#"{{"bytesValue":"{written}"}}"#));
            assert_eq!(base64(written).as_deref(), Some(bytes));
        }

        // What is no protobuf, or not the protobuf of the kind, is said.
        assert!(to_json(Signal::Logs, &[0x0a, 0x05, 0x01]).is_err());
        let mut wrong = Vec::new();
        put_varint_field(&mut wrong, 1, 7);
        assert_eq!(to_json(Signal::Logs, &wrong).unwrap_err(), "resource_logs is not written as protobuf writes an object");
    }

    /// JSON as a person or another encoder may write it: keys in any order,
    /// in either spelling, numbers as numbers or strings, enums by name,
    /// ids in capitals, keys this does not know, and null.
    #[test]
    fn json_written_another_way_is_the_same_request() {
        let json = r#"{
          "resource_logs": [{
            "futureField": {"anything": [1, {"a": null}]},
            "scopeLogs": [{
              "log_records": [{
                "body": {"stringValue": "hello"},
                "attributes": [
                  {"value": {"intValue": 200}, "key": "code"},
                  {"key": "big", "value": {"int_value": "-9223372036854775808"}},
                  {"key": "pi", "value": {"doubleValue": "3.5"}},
                  {"key": "whole", "value": {"doubleValue": 2}},
                  {"key": "nan", "value": {"doubleValue": "NaN"}},
                  {"key": "raw", "value": {"bytesValue": "AAEC-v8"}},
                  {"key": "nothing", "value": null}
                ],
                "severityNumber": "SEVERITY_NUMBER_WARN",
                "severity_text": "WARN",
                "spanId": "00F067AA0BA902B7",
                "traceId": "4BF92F3577B34DA6A3CE929D0E0E4736",
                "flags": 1.0,
                "eventName": null,
                "observedTimeUnixNano": 1797524338159618966,
                "timeUnixNano": "1797524338159618965"
              }],
              "scope": {"version": "1", "name": "lib"}
            }],
            "resource": {"droppedAttributesCount": "2", "attributes": [{"key": "service.name", "value": {"stringValue": "cart"}}]}
          }]
        }"#;
        let bytes = to_protobuf(Signal::Logs, json.as_bytes()).unwrap();
        let request = ExportLogsServiceRequest::decode(bytes.as_slice()).unwrap();
        let resource_logs = &request.resource_logs[0];
        let resource = resource_logs.resource.as_ref().unwrap();
        assert_eq!((resource.attributes[0].key.as_str(), resource.dropped_attributes_count), ("service.name", 2));
        let scope_logs = &resource_logs.scope_logs[0];
        assert_eq!(scope_logs.scope.as_ref().map(|scope| (scope.name.as_str(), scope.version.as_str())), Some(("lib", "1")));
        let record = &scope_logs.log_records[0];
        assert_eq!(record.time_unix_nano, 1_797_524_338_159_618_965);
        assert_eq!(record.observed_time_unix_nano, 1_797_524_338_159_618_966);
        assert_eq!((record.severity_number, record.severity_text.as_str(), record.flags), (13, "WARN", 1));
        assert_eq!(record.trace_id, [0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36]);
        assert_eq!(record.span_id, [0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7]);
        assert_eq!(record.event_name, "");
        assert_eq!(record.body, any(any_value::Value::StringValue("hello".into())));
        let value = |key: &str| record.attributes.iter().find(|kv| kv.key == key).unwrap().value.clone();
        assert_eq!(value("code"), any(any_value::Value::IntValue(200)));
        assert_eq!(value("big"), any(any_value::Value::IntValue(i64::MIN)));
        assert_eq!(value("pi"), any(any_value::Value::DoubleValue(3.5)));
        assert_eq!(value("whole"), any(any_value::Value::DoubleValue(2.0)));
        assert!(matches!(value("nan"), Some(AnyValue { value: Some(any_value::Value::DoubleValue(v)) }) if v.is_nan()));
        assert_eq!(value("raw"), any(any_value::Value::BytesValue(vec![0, 1, 2, 250, 255])));
        assert_eq!(value("nothing"), None);
        // The fields are in the order of their numbers, whatever order the JSON had.
        assert_eq!(bytes, request.encode_to_vec());
        // And what the server's own decoder counts of it.
        assert_eq!(crate::otlp::count_log_records(&bytes).unwrap(), 1);
    }

    #[test]
    fn numbers_of_metrics_as_json_has_them() {
        let json = r#"{"resourceMetrics": [{"scopeMetrics": [{"metrics": [
          {"name": "a", "sum": {"isMonotonic": true, "aggregationTemporality": "AGGREGATION_TEMPORALITY_DELTA",
            "dataPoints": [{"asInt": "-5", "timeUnixNano": "9", "startTimeUnixNano": 3, "flags": 1}]}},
          {"name": "b", "gauge": {"dataPoints": [{"asDouble": "-Infinity", "timeUnixNano": "9"}, {"asDouble": 1e3, "timeUnixNano": "9"}]}},
          {"name": "c", "exponentialHistogram": {"aggregationTemporality": 2, "dataPoints": [{
            "count": "4", "scale": -2, "zeroCount": 1, "positive": {"offset": -1, "bucketCounts": ["1", 2]}, "negative": {}, "timeUnixNano": "9"}]}},
          {"name": "d", "histogram": {"dataPoints": [{"count": 3, "bucketCounts": [1, "2"], "explicitBounds": [0.5], "timeUnixNano": "9"}]}}
        ]}]}]}"#;
        let bytes = to_protobuf(Signal::Metrics, json.as_bytes()).unwrap();
        let request = ExportMetricsServiceRequest::decode(bytes.as_slice()).unwrap();
        let metrics = &request.resource_metrics[0].scope_metrics[0].metrics;
        let Some(Data::Sum(sum)) = &metrics[0].data else { panic!("{:?}", metrics[0]) };
        assert_eq!((sum.is_monotonic, sum.aggregation_temporality), (true, 1));
        let point = &sum.data_points[0];
        assert_eq!((point.value, point.time_unix_nano, point.start_time_unix_nano, point.flags), (Some(number_data_point::Value::AsInt(-5)), 9, 3, 1));
        let Some(Data::Gauge(gauge)) = &metrics[1].data else { panic!("{:?}", metrics[1]) };
        assert_eq!(gauge.data_points[0].value, Some(number_data_point::Value::AsDouble(f64::NEG_INFINITY)));
        assert_eq!(gauge.data_points[1].value, Some(number_data_point::Value::AsDouble(1000.0)));
        let Some(Data::ExponentialHistogram(exponential)) = &metrics[2].data else { panic!("{:?}", metrics[2]) };
        let point = &exponential.data_points[0];
        assert_eq!((point.count, point.scale, point.zero_count, point.sum), (4, -2, 1, None));
        assert_eq!(point.positive, Some(Buckets { offset: -1, bucket_counts: vec![1, 2] }));
        assert_eq!(point.negative, Some(Buckets { offset: 0, bucket_counts: vec![] }));
        let Some(Data::Histogram(histogram)) = &metrics[3].data else { panic!("{:?}", metrics[3]) };
        let point = &histogram.data_points[0];
        assert_eq!((point.count, point.bucket_counts.as_slice(), point.explicit_bounds.as_slice(), point.min), (3, &[1u64, 2][..], &[0.5][..], None));
        assert_eq!(crate::points::count_data_points(&bytes).unwrap(), 5);
    }

    #[test]
    fn an_empty_request_is_an_empty_request() {
        for signal in Signal::ALL {
            assert_eq!(to_protobuf(signal, b"{}").unwrap(), Vec::<u8>::new());
            assert_eq!(to_protobuf(signal, b" {\"unknown\": [1, 2, {\"x\": \"y\"}]} \n").unwrap(), Vec::<u8>::new());
        }
        assert_eq!(to_protobuf(Signal::Logs, br#"{"resourceLogs": []}"#).unwrap(), Vec::<u8>::new());
        assert_eq!(to_protobuf(Signal::Logs, br#"{"resourceLogs": [{}]}"#).unwrap(), vec![0x0a, 0x00]);
    }

    #[test]
    fn what_is_wrong_is_said() {
        let wrong = |json: &str| to_protobuf(Signal::Logs, json.as_bytes()).unwrap_err();
        // Not JSON, not an object, more after the object.
        assert!(wrong("").contains("EOF"), "{}", wrong(""));
        assert!(wrong("[]").contains("an export request"), "{}", wrong("[]"));
        assert!(wrong("{} {}").contains("trailing"), "{}", wrong("{} {}"));
        assert!(wrong(r#"{"resourceLogs": [{"scopeLogs": [{"logRecords": [{"timeUnixNano": "soon"}]}]}]}"#).contains("time_unix_nano takes a whole number"));
        assert!(wrong(r#"{"resourceLogs": [{"scopeLogs": [{"logRecords": [{"timeUnixNano": -1}]}]}]}"#).contains("time_unix_nano"));
        assert!(wrong(r#"{"resourceLogs": [{"scopeLogs": [{"logRecords": [{"traceId": "S/kvNXezTaajzpKdDg5HNg=="}]}]}]}"#).contains("trace_id takes a string of hexadecimal digits"));
        assert!(wrong(r#"{"resourceLogs": [{"scopeLogs": [{"logRecords": [{"severityNumber": "LOUD"}]}]}]}"#).contains("severity_number"));
        assert!(wrong(r#"{"resourceLogs": {"scopeLogs": []}}"#).contains("resource_logs is a list"));
        assert!(wrong(r#"{"resourceLogs": [null]}"#).contains("null in the list resource_logs"));
        assert!(wrong(r#"{"resourceLogs": [[]]}"#).contains("a list where resource_logs takes an object"));
        assert!(wrong(r#"{"resourceLogs": [{"resource": []}]}"#).contains("a list where resource takes an object"));
        assert!(wrong(r#"{"resourceLogs": [{"schemaUrl": {}}]}"#).contains("an object where schema_url takes a string"));
        assert!(wrong(r#"{"resourceLogs": [{"schemaUrl": 5}]}"#).contains("schema_url takes a string"));
        // Where it is wrong is said too.
        assert!(wrong("{\n\"resourceLogs\": 5}").contains("line 2"), "{}", wrong("{\n\"resourceLogs\": 5}"));
    }

    /// How fast JSON is rewritten. Not a test: run by hand, with
    /// `cargo test --release rate_of_rewriting -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn rate_of_rewriting() {
        let mut request = logs();
        let record = request.resource_logs[0].scope_logs[0].log_records[0].clone();
        request.resource_logs[0].scope_logs[0].log_records = vec![record; 20_000];
        let json = serde_json::to_vec(&request).unwrap();
        let protobuf = request.encode_to_vec();
        let (mut written, mut counted) = (0, 0);
        let started = std::time::Instant::now();
        for _ in 0..10 {
            written += to_protobuf(Signal::Logs, &json).unwrap().len();
        }
        let rewriting = started.elapsed().as_secs_f64();
        let started = std::time::Instant::now();
        for _ in 0..10 {
            counted += crate::otlp::count_log_records(&protobuf).unwrap();
        }
        let counting = started.elapsed().as_secs_f64();
        // The 20,000, and the one record of the request's other scope.
        assert_eq!((written, counted), (10 * protobuf.len(), 200_010));
        println!(
            "a request of 20,001 records: {} bytes as JSON, {} as protobuf; rewritten at {:.0} MiB/s of JSON, {:.0} MiB/s of protobuf, {:.0} records/s; the protobuf is checked and counted at {:.0} MiB/s",
            json.len(),
            protobuf.len(),
            10.0 * json.len() as f64 / rewriting / 1_048_576.0,
            written as f64 / rewriting / 1_048_576.0,
            counted as f64 / rewriting,
            10.0 * protobuf.len() as f64 / counting / 1_048_576.0,
        );
    }

    /// A decimal sent as JSON is the number its digits say, to the last
    /// bit, where the digits are as many as a double has: sixteen or
    /// seventeen, as a mean or a share has them. serde_json reads such a
    /// number to a double that may be the next one unless it is told to
    /// take the care (`float_roundtrip` in Cargo.toml).
    #[test]
    fn a_decimal_is_the_number_its_digits_say() {
        for digits in ["213.24929859719438", "0.9259338926496359", "1.5860846119992697e-265", "0.30000000000000004", "5e-324", "1.7976931348623157e308", "-0.1", "17"] {
            let json = format!(r#"{{"resourceMetrics":[{{"scopeMetrics":[{{"metrics":[{{"gauge":{{"dataPoints":[{{"asDouble":{digits}}}]}}}}]}}]}}]}}"#);
            let request = ExportMetricsServiceRequest::decode(to_protobuf(Signal::Metrics, json.as_bytes()).unwrap().as_slice()).unwrap();
            let Some(Data::Gauge(gauge)) = &request.resource_metrics[0].scope_metrics[0].metrics[0].data else { panic!("{request:?}") };
            assert_eq!(gauge.data_points[0].value, Some(number_data_point::Value::AsDouble(digits.parse().unwrap())), "{digits}");
            // And as the value of an attribute.
            let json = format!(r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[{{"attributes":[{{"key":"k","value":{{"doubleValue":{digits}}}}}]}}]}}]}}]}}"#);
            let request = ExportLogsServiceRequest::decode(to_protobuf(Signal::Logs, json.as_bytes()).unwrap().as_slice()).unwrap();
            assert_eq!(request.resource_logs[0].scope_logs[0].log_records[0].attributes[0].value, any(any_value::Value::DoubleValue(digits.parse().unwrap())), "{digits}");
        }
    }

    /// How many decimals do not come back from their JSON as the number
    /// they were, by the bits:
    /// `cargo test --release decimals_from_json -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn decimals_from_json() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        // Of any size; of a few digits; a mean of whole numbers; a share of one.
        let mut kinds = [("any bits", 0u64, 0u64, String::new()), ("three decimals", 0, 0, String::new()), ("a quotient", 0, 0, String::new()), ("of one", 0, 0, String::new())];
        for _ in 0..3_000_000 {
            let values = [f64::from_bits(next()), (next() % 1_000_000_000) as f64 / 1000.0, (next() % 1_000_000) as f64 / ((next() % 9973) + 1) as f64, next() as f64 / u64::MAX as f64];
            for (kind, v) in kinds.iter_mut().zip(values) {
                if !v.is_finite() {
                    continue;
                }
                let mut point = Vec::new();
                put_fixed64(&mut point, 4, v.to_bits());
                let mut request = Vec::new();
                for field in [1u32, 5, 2, 2, 1] {
                    // In a gauge, a metric, a scope's metrics, a resource's, a request.
                    request.clear();
                    put_bytes(&mut request, field, &point);
                    point = request.clone();
                }
                let json = to_json(Signal::Metrics, &request).unwrap();
                kind.1 += 1;
                if to_protobuf(Signal::Metrics, &json).unwrap() != request {
                    kind.2 += 1;
                    if kind.3.is_empty() {
                        kind.3 = String::from_utf8(json).unwrap();
                    }
                }
            }
        }
        for (name, asked, other, first) in kinds {
            println!("{name}: {other} of {asked} came back another number; the first: {first}");
        }
    }

    #[test]
    fn a_key_is_the_fields_name_either_way() {
        let named = |key: &str| LOG_RECORD.field(key).map(|field| field.name);
        assert_eq!(named("timeUnixNano"), Some("time_unix_nano"));
        assert_eq!(named("time_unix_nano"), Some("time_unix_nano"));
        assert_eq!(named("droppedAttributesCount"), Some("dropped_attributes_count"));
        assert_eq!(named("body"), Some("body"));
        for none in ["timeunixnano", "TimeUnixNano", "timeUnixNanos", "timeUnix", "time_unixNano", "timeUnix_nano", "", "Body", "bod", "body\0"] {
            assert_eq!(named(none), None, "{none:?}");
        }
        // Every field of every message is found by both of its names, and
        // by no other field's.
        let mut messages: Vec<&'static Message> = vec![&LOGS_REQUEST, &TRACES_REQUEST, &METRICS_REQUEST];
        let (mut at, mut fields) = (0, 0);
        while at < messages.len() {
            let message = messages[at];
            at += 1;
            for field in message.fields {
                let camel = std::str::from_utf8(field.camel()).unwrap();
                assert!(!camel.contains('_') && camel.len() == field.name.len() - field.name.matches('_').count(), "{camel}");
                for key in [camel, field.name] {
                    assert_eq!(message.field(key).map(|found| found.number), Some(field.number), "{key}");
                }
                fields += 1;
                if let Kind::Message(inner) = field.kind {
                    if !messages.iter().any(|known| std::ptr::eq(*known, inner)) {
                        messages.push(inner);
                    }
                }
            }
        }
        assert!(messages.len() >= 33 && fields >= 144, "{} messages, {fields} fields", messages.len());
    }

    /// A message is written after the room left for its length, which is
    /// what the last message of its kind took: here each kind's lengths go
    /// from one byte to two, three and four and back, and what is written
    /// is the reference encoder's to the byte each time.
    #[test]
    fn a_length_of_any_size_after_any_other() {
        let sizes = [0, 1, 100, 127, 128, 129, 5, 16_383, 16_384, 3, 300, 2_097_151, 2_097_152, 0, 70_000, 127, 128];
        let record = |size: usize| LogRecord {
            time_unix_nano: 7,
            body: any(any_value::Value::StringValue("b".repeat(size))),
            attributes: vec![text("k", &"v".repeat(size)), kv("list", any_value::Value::ArrayValue(ArrayValue { values: vec![any(any_value::Value::StringValue("a".repeat(size))).unwrap()] }))],
            ..Default::default()
        };
        // Each size alone, so that the request's own messages change their
        // lengths with it, and then all in one request.
        let mut requests: Vec<ExportLogsServiceRequest> = sizes
            .iter()
            .map(|size| ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs { resource: resource(), scope_logs: vec![ScopeLogs { scope: scope(), log_records: vec![record(*size)], ..Default::default() }], ..Default::default() }],
            })
            .collect();
        requests.push(ExportLogsServiceRequest {
            resource_logs: sizes
                .iter()
                .map(|size| ResourceLogs { resource: None, scope_logs: vec![ScopeLogs { scope: None, log_records: vec![record(*size), record(1)], ..Default::default() }], ..Default::default() })
                .collect(),
        });
        for _ in 0..2 {
            for request in &requests {
                let bytes = to_protobuf(Signal::Logs, &serde_json::to_vec(request).unwrap()).unwrap();
                assert!(bytes == request.encode_to_vec(), "a request of {} bytes is not the reference encoder's", bytes.len());
            }
        }
        // Packed numbers, which have a length too: none, a few, and more
        // than 127 bytes of them.
        for counts in [0usize, 1, 15, 16, 17, 400, 2] {
            let point = HistogramDataPoint { time_unix_nano: 9, count: 3, bucket_counts: (0..counts as u64).map(|n| n * 1_000_003).collect(), explicit_bounds: (0..counts).map(|n| n as f64 + 0.5).collect(), ..Default::default() };
            let metric = Metric { name: "h".into(), data: Some(Data::Histogram(Histogram { data_points: vec![point], aggregation_temporality: 2 })), ..Default::default() };
            let request = ExportMetricsServiceRequest { resource_metrics: vec![ResourceMetrics { scope_metrics: vec![ScopeMetrics { metrics: vec![metric], ..Default::default() }], ..Default::default() }] };
            let bytes = to_protobuf(Signal::Metrics, &serde_json::to_vec(&request).unwrap()).unwrap();
            assert_eq!(ExportMetricsServiceRequest::decode(&bytes[..]).unwrap(), request, "{counts} buckets");
        }
    }

    /// Keys out of the order of their fields, at every depth and with a
    /// field that comes twice: the fields are put in order, those of one
    /// number as they came.
    #[test]
    fn fields_out_of_order_at_any_depth() {
        let json = r#"{"resourceLogs": [
          {"schemaUrl": "u", "scopeLogs": [
            {"schemaUrl": "s", "logRecords": [
              {"eventName": "e", "attributes": [{"value": {"stringValue": "1"}, "key": "a"}], "body": {"stringValue": "x"}, "timeUnixNano": "5",
               "attributes": [{"key": "b", "value": {"kvlistValue": {"values": [{"value": {"intValue": "2"}, "key": "c"}]}}}]},
              {"timeUnixNano": "6", "body": {"stringValue": "in order"}}
            ], "scope": {"version": "2", "name": "lib"}}
          ], "resource": {"droppedAttributesCount": 1, "attributes": [{"key": "service.name", "value": {"stringValue": "cart"}}]}}
        ]}"#;
        let record = LogRecord {
            time_unix_nano: 5,
            body: any(any_value::Value::StringValue("x".into())),
            attributes: vec![text("a", "1"), kv("b", any_value::Value::KvlistValue(KeyValueList { values: vec![kv("c", any_value::Value::IntValue(2))] }))],
            event_name: "e".into(),
            ..Default::default()
        };
        let second = LogRecord { time_unix_nano: 6, body: any(any_value::Value::StringValue("in order".into())), ..Default::default() };
        let request = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource { attributes: vec![text("service.name", "cart")], dropped_attributes_count: 1, ..Default::default() }),
                scope_logs: vec![ScopeLogs { scope: Some(InstrumentationScope { name: "lib".into(), version: "2".into(), ..Default::default() }), log_records: vec![record, second], schema_url: "s".into() }],
                schema_url: "u".into(),
            }],
        };
        assert_eq!(to_protobuf(Signal::Logs, json.as_bytes()).unwrap(), request.encode_to_vec());
    }

    /// A body that is not UTF-8: where the bytes are in a string that is
    /// kept, it is refused and the place is said; where they are in the
    /// value of a key that names no field, the request is taken, as it was
    /// before the body was checked whole.
    #[test]
    fn a_body_that_is_not_utf8() {
        let mut kept = br#"{"resourceLogs": [{"schemaUrl": "ab"}]}"#.to_vec();
        let at = kept.windows(4).position(|four| four == b"\"ab\"").unwrap();
        kept[at + 1] = 0xff;
        let said = to_protobuf(Signal::Logs, &kept).unwrap_err();
        assert!(said.contains("line 1"), "{said}");
        let mut passed = br#"{"resourceLogs": [{"later": "ab", "schemaUrl": "u"}]}"#.to_vec();
        let at = passed.windows(4).position(|four| four == b"\"ab\"").unwrap();
        passed[at + 1] = 0xff;
        let request = ExportLogsServiceRequest { resource_logs: vec![ResourceLogs { schema_url: "u".into(), ..Default::default() }] };
        assert_eq!(to_protobuf(Signal::Logs, &passed).unwrap(), request.encode_to_vec());
    }

    #[test]
    fn bytes_from_their_two_writings() {
        let hex = |s: &str| {
            let mut out = Vec::new();
            // After the field's tag and the length, a byte each here.
            put_hex(&mut out, 1, s).map(|()| (out[1], out[2..].to_vec()))
        };
        assert_eq!(hex("00ff7A"), Some((3, vec![0, 255, 0x7a])));
        assert_eq!(hex("4BF92F3577B34DA6A3CE929D0E0E4736"), Some((16, vec![0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36])));
        assert_eq!(hex(""), Some((0, vec![])));
        for wrong in ["abc", "zz", "0g", "g0", "0 ", "+1", "0x", "\u{e9}"] {
            assert_eq!(hex(wrong), None, "{wrong:?}");
        }
        assert_eq!(base64("aGVsbG8="), Some(b"hello".to_vec()));
        assert_eq!(base64("aGVsbG8"), Some(b"hello".to_vec()));
        assert_eq!(base64("-_-_"), Some(vec![0xfb, 0xff, 0xbf]));
        assert_eq!(base64("+/+/"), Some(vec![0xfb, 0xff, 0xbf]));
        assert_eq!(base64(""), Some(vec![]));
        assert_eq!(base64("a"), None);
        assert_eq!(base64("a b="), None);
    }
}
