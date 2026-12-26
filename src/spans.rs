//! OTLP traces: the table of spans, its column buffers and its decoder.
//!
//! One row per span, one column per OTLP field, as the logs table has one
//! row per log record. The columns the two tables share have the same names
//! and types: `timestamp` and `timestamp_ns`, here the time the span
//! started, `trace_id`, `span_id`, `trace_flags`, `service_name` and the
//! resource and scope columns. A span's events and links are lists of
//! structs in their row.
//!
//! `ExportTraceServiceRequest` is decoded as the logs request is, by walking
//! the protobuf bytes: see [`crate::otlp`]. Field numbers below are from
//! `opentelemetry/proto/trace/v1/trace.proto`.

use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, Int64Array, ListArray, RecordBatch, StructArray, TimestampMicrosecondArray};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};

use crate::batch::{field, map_type, typed_fields, with_sources, BatchInfo, FixedCol, MapCol, MapTemplate, SaidCol, Saying, Shape, StrCol};
use crate::otlp::{load_template, now_ns, push_key_value, push_key_value_typed, Templates, TypedMaps};
use crate::pb::{Reader, Value};
use crate::room::{Place, Room, COLUMN_BYTES};

/// Column names, in schema order.
pub mod col {
    pub use crate::batch::col::{
        RESOURCE_ATTRIBUTES, RESOURCE_ATTRIBUTES_TYPED, RESOURCE_SCHEMA_URL, SCOPE_ATTRIBUTES, SCOPE_ATTRIBUTES_TYPED, SCOPE_NAME, SCOPE_SCHEMA_URL, SCOPE_VERSION,
        SERVICE_NAME, SPAN_ID, TIMESTAMP, TIMESTAMP_NS, TRACE_FLAGS, TRACE_ID,
    };
    pub const END_TIMESTAMP_NS: &str = "end_timestamp_ns";
    pub const DURATION_NS: &str = "duration_ns";
    pub const PARENT_SPAN_ID: &str = "parent_span_id";
    pub const TRACE_STATE: &str = "trace_state";
    pub const SPAN_NAME: &str = "span_name";
    pub const SPAN_KIND: &str = "span_kind";
    pub const STATUS_CODE: &str = "status_code";
    pub const STATUS_MESSAGE: &str = "status_message";
    pub const SPAN_ATTRIBUTES: &str = "span_attributes";
    /// The span's attributes sent as whole numbers, as decimals and as
    /// booleans ([`crate::batch::TYPED_ENDINGS`]): after the other columns
    /// of the table, in this order, and before the resource's and the
    /// scope's.
    pub const SPAN_ATTRIBUTES_TYPED: [&str; 3] = ["span_attributes_int", "span_attributes_double", "span_attributes_bool"];
    pub const DROPPED_ATTRIBUTES_COUNT: &str = "dropped_attributes_count";
    pub const EVENTS: &str = "events";
    pub const DROPPED_EVENTS_COUNT: &str = "dropped_events_count";
    pub const LINKS: &str = "links";
    pub const DROPPED_LINKS_COUNT: &str = "dropped_links_count";
    /// Fields of an event and of a link.
    pub const TIME_NS: &str = "time_ns";
    pub const NAME: &str = "name";
    pub const ATTRIBUTES: &str = "attributes";
}

/// Field ids of `timestamp` and `timestamp_ns`, as in the logs table.
pub const TIMESTAMP_FIELD_ID: i32 = 1;
pub const TIMESTAMP_NS_FIELD_ID: i32 = 2;
/// Field id of the span's name, which the text index covers.
pub const SPAN_NAME_FIELD_ID: i32 = 10;
/// The field id of the trace a span belongs to.
pub const TRACE_ID_FIELD_ID: i32 = 5;

/// A list of structs, each element with the id `element_id`.
fn list_type(element_id: i32, fields: Vec<Field>) -> DataType {
    DataType::List(Arc::new(field("element", DataType::Struct(Fields::from(fields)), false, element_id)))
}

/// The traces table schema. Field ids 1..=48, including the elements of
/// lists, their fields, and map keys and values, and 49..=75 the maps of
/// typed attribute values: a span's own, its resource's and its scope's.
pub fn traces_schema() -> SchemaRef {
    use col::*;
    let events = vec![
        field(TIME_NS, DataType::Int64, false, 31),
        field(NAME, DataType::Utf8, false, 32),
        field(ATTRIBUTES, map_type(34, 35), false, 33),
        field(DROPPED_ATTRIBUTES_COUNT, DataType::Int32, false, 36),
    ];
    let links = vec![
        field(TRACE_ID, DataType::FixedSizeBinary(16), true, 40),
        field(SPAN_ID, DataType::FixedSizeBinary(8), true, 41),
        field(TRACE_STATE, DataType::Utf8, false, 42),
        field(ATTRIBUTES, map_type(44, 45), false, 43),
        field(DROPPED_ATTRIBUTES_COUNT, DataType::Int32, false, 46),
        field(TRACE_FLAGS, DataType::Int32, false, 47),
    ];
    let mut fields = vec![
        field(TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false, TIMESTAMP_FIELD_ID),
        field(TIMESTAMP_NS, DataType::Int64, false, TIMESTAMP_NS_FIELD_ID),
        field(END_TIMESTAMP_NS, DataType::Int64, false, 3),
        field(DURATION_NS, DataType::Int64, false, 4),
        field(TRACE_ID, DataType::FixedSizeBinary(16), true, 5),
        field(SPAN_ID, DataType::FixedSizeBinary(8), true, 6),
        field(PARENT_SPAN_ID, DataType::FixedSizeBinary(8), true, 7),
        field(TRACE_STATE, DataType::Utf8, false, 8),
        field(TRACE_FLAGS, DataType::Int32, false, 9),
        field(SPAN_NAME, DataType::Utf8, false, SPAN_NAME_FIELD_ID),
        field(SPAN_KIND, DataType::Int32, false, 11),
        field(STATUS_CODE, DataType::Int32, false, 12),
        field(STATUS_MESSAGE, DataType::Utf8, false, 13),
        field(SERVICE_NAME, DataType::Utf8, false, 14),
        field(RESOURCE_SCHEMA_URL, DataType::Utf8, false, 15),
        field(RESOURCE_ATTRIBUTES, map_type(17, 18), false, 16),
        field(SCOPE_SCHEMA_URL, DataType::Utf8, false, 19),
        field(SCOPE_NAME, DataType::Utf8, false, 20),
        field(SCOPE_VERSION, DataType::Utf8, false, 21),
        field(SCOPE_ATTRIBUTES, map_type(23, 24), false, 22),
        field(SPAN_ATTRIBUTES, map_type(26, 27), false, 25),
        field(DROPPED_ATTRIBUTES_COUNT, DataType::Int32, false, 28),
        field(EVENTS, list_type(30, events), false, 29),
        field(DROPPED_EVENTS_COUNT, DataType::Int32, false, 37),
        field(LINKS, list_type(39, links), false, 38),
        field(DROPPED_LINKS_COUNT, DataType::Int32, false, 48),
    ];
    typed_fields(&mut fields, SPAN_ATTRIBUTES_TYPED, 49);
    typed_fields(&mut fields, RESOURCE_ATTRIBUTES_TYPED, 58);
    typed_fields(&mut fields, SCOPE_ATTRIBUTES_TYPED, 67);
    Arc::new(Schema::new(fields))
}

/// The element of the list column `name`, and the entries of the
/// `attributes` map of its struct.
fn list_parts(schema: &Schema, name: &str) -> (Arc<Field>, Fields, Arc<Field>) {
    let DataType::List(element) = schema.field_with_name(name).expect("schema column").data_type() else { unreachable!("{name} is a list column") };
    let DataType::Struct(fields) = element.data_type() else { unreachable!("{name} is a list of structs") };
    let entries = match fields.find(col::ATTRIBUTES).expect("attributes of a list's struct").1.data_type() {
        DataType::Map(entries, _) => entries.clone(),
        _ => unreachable!("attributes are a map"),
    };
    (element.clone(), fields.clone(), entries)
}

fn map_entries(schema: &Schema, name: &str) -> Arc<Field> {
    match schema.field_with_name(name).expect("schema column").data_type() {
        DataType::Map(entries, _) => entries.clone(),
        _ => unreachable!("{name} is a map column"),
    }
}

/// How many elements each row's list has had, as the offsets of a list.
pub(crate) fn list_offsets(offsets: &mut Vec<i32>) -> OffsetBuffer<i32> {
    let rows = offsets.len() - 1;
    let taken = std::mem::replace(offsets, vec![0]);
    offsets.reserve(rows + rows / 8);
    // SAFETY: the offsets start at 0 and each is the count of elements
    // pushed so far, which never goes down.
    unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(taken)) }
}

/// What an event takes beside its name and its attributes: its time, its
/// places among the names and the attributes, and what it dropped.
const EVENT: usize = 8 + 4 + 4 + 4;

/// What a link takes beside its trace state and its attributes: the ids of
/// its trace and its span and whether each is there, its places among the
/// states and the attributes, what it dropped, and its flags.
const LINK: usize = 17 + 9 + 4 + 4 + 4 + 4;

/// The events of spans: a list of structs in each row.
pub struct EventsCol {
    offsets: Vec<i32>,
    time_ns: Vec<i64>,
    name: StrCol,
    attrs: MapCol,
    dropped: Vec<i32>,
}

impl EventsCol {
    fn new() -> Self {
        EventsCol { offsets: vec![0], time_ns: Vec::new(), name: StrCol::default(), attrs: MapCol::new(), dropped: Vec::new() }
    }

    /// Append one `Span.Event` to the row being read.
    #[inline]
    fn push(&mut self, event: &[u8], scratch: &mut Vec<u8>) {
        let (mut time, mut dropped) = (0u64, 0u64);
        let mut name: &[u8] = &[];
        let mut r = Reader::new(event);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Fixed64(t)) => time = t,
                (2, Value::Bytes(b)) => name = b,
                (3, Value::Bytes(kv)) => push_key_value(&mut self.attrs, kv, scratch),
                (4, Value::Varint(n)) => dropped = n,
                _ => {}
            }
        }
        self.attrs.end_row();
        self.time_ns.push(time as i64);
        self.name.push(name);
        self.dropped.push(dropped as i32);
    }

    /// Close the row: the events pushed since the last call are its own.
    #[inline]
    fn end_row(&mut self) {
        self.offsets.push(self.time_ns.len() as i32);
    }

    fn finish(&mut self, (element, fields, entries): &(Arc<Field>, Fields, Arc<Field>)) -> ListArray {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(std::mem::take(&mut self.time_ns))),
            Arc::new(self.name.finish()),
            Arc::new(self.attrs.finish(entries)),
            Arc::new(Int32Array::from(std::mem::take(&mut self.dropped))),
        ];
        let values = StructArray::new(fields.clone(), columns, None);
        ListArray::new(element.clone(), list_offsets(&mut self.offsets), Arc::new(values), None)
    }
}

/// The links of spans: a list of structs in each row.
pub struct LinksCol {
    offsets: Vec<i32>,
    trace_id: FixedCol<16>,
    span_id: FixedCol<8>,
    trace_state: StrCol,
    attrs: MapCol,
    dropped: Vec<i32>,
    flags: Vec<i32>,
}

impl LinksCol {
    fn new() -> Self {
        LinksCol {
            offsets: vec![0],
            trace_id: FixedCol::default(),
            span_id: FixedCol::default(),
            trace_state: StrCol::default(),
            attrs: MapCol::new(),
            dropped: Vec::new(),
            flags: Vec::new(),
        }
    }

    /// Append one `Span.Link` to the row being read.
    #[inline]
    fn push(&mut self, link: &[u8], scratch: &mut Vec<u8>) {
        let (mut dropped, mut flags) = (0u64, 0u32);
        let (mut trace_id, mut span_id, mut trace_state): (&[u8], &[u8], &[u8]) = (&[], &[], &[]);
        let mut r = Reader::new(link);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(b)) => trace_id = b,
                (2, Value::Bytes(b)) => span_id = b,
                (3, Value::Bytes(b)) => trace_state = b,
                (4, Value::Bytes(kv)) => push_key_value(&mut self.attrs, kv, scratch),
                (5, Value::Varint(n)) => dropped = n,
                (6, Value::Fixed32(x)) => flags = x,
                _ => {}
            }
        }
        self.attrs.end_row();
        self.trace_id.push(trace_id);
        self.span_id.push(span_id);
        self.trace_state.push(trace_state);
        self.dropped.push(dropped as i32);
        self.flags.push(flags as i32);
    }

    #[inline]
    fn end_row(&mut self) {
        self.offsets.push(self.flags.len() as i32);
    }

    fn finish(&mut self, (element, fields, entries): &(Arc<Field>, Fields, Arc<Field>)) -> ListArray {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.trace_id.finish()),
            Arc::new(self.span_id.finish()),
            Arc::new(self.trace_state.finish()),
            Arc::new(self.attrs.finish(entries)),
            Arc::new(Int32Array::from(std::mem::take(&mut self.dropped))),
            Arc::new(Int32Array::from(std::mem::take(&mut self.flags))),
        ];
        let values = StructArray::new(fields.clone(), columns, None);
        ListArray::new(element.clone(), list_offsets(&mut self.offsets), Arc::new(values), None)
    }
}

/// Decoded spans, one buffer per column.
pub struct SpanBatchBuilder {
    schema: SchemaRef,
    pub ts_ns: Vec<i64>,
    pub end_ns: Vec<i64>,
    pub trace_id: FixedCol<16>,
    pub span_id: FixedCol<8>,
    pub parent_span_id: FixedCol<8>,
    pub trace_state: StrCol,
    pub flags: Vec<i32>,
    pub name: StrCol,
    pub kind: Vec<i32>,
    pub status_code: Vec<i32>,
    pub status_message: StrCol,
    pub service: SaidCol,
    pub res_schema_url: SaidCol,
    pub res_attrs: MapCol,
    pub scope_schema_url: SaidCol,
    pub scope_name: SaidCol,
    pub scope_version: SaidCol,
    pub scope_attrs: MapCol,
    pub span_attrs: MapCol,
    /// The attributes sent as numbers and booleans
    /// ([`crate::batch::TYPED_ENDINGS`]): the span's own, its resource's
    /// and its scope's.
    pub span_typed: TypedMaps,
    pub res_typed: TypedMaps,
    pub scope_typed: TypedMaps,
    pub dropped_attrs: Vec<i32>,
    pub events: EventsCol,
    pub dropped_events: Vec<i32>,
    pub links: LinksCol,
    pub dropped_links: Vec<i32>,
    /// Encoded OTLP bytes decoded into this batch.
    pub raw_bytes: usize,
    sorted: bool,
    last_ts: i64,
}

impl Default for SpanBatchBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl SpanBatchBuilder {
    pub fn new() -> Self {
        SpanBatchBuilder {
            schema: traces_schema(),
            ts_ns: Vec::new(),
            end_ns: Vec::new(),
            trace_id: FixedCol::default(),
            span_id: FixedCol::default(),
            parent_span_id: FixedCol::default(),
            trace_state: StrCol::default(),
            flags: Vec::new(),
            name: StrCol::default(),
            kind: Vec::new(),
            status_code: Vec::new(),
            status_message: StrCol::default(),
            service: SaidCol::default(),
            res_schema_url: SaidCol::default(),
            res_attrs: MapCol::new(),
            scope_schema_url: SaidCol::default(),
            scope_name: SaidCol::default(),
            scope_version: SaidCol::default(),
            scope_attrs: MapCol::new(),
            span_attrs: MapCol::new(),
            span_typed: TypedMaps::default(),
            res_typed: TypedMaps::default(),
            scope_typed: TypedMaps::default(),
            dropped_attrs: Vec::new(),
            events: EventsCol::new(),
            dropped_events: Vec::new(),
            links: LinksCol::new(),
            dropped_links: Vec::new(),
            raw_bytes: 0,
            sorted: true,
            last_ts: i64::MIN,
        }
    }

    #[inline]
    pub fn rows(&self) -> usize {
        self.ts_ns.len()
    }

    /// The bytes its strings and the entries of its maps and lists take
    /// together ([`crate::room`]).
    pub fn bytes(&self) -> usize {
        self.said().map(SaidCol::data_len).iter().sum::<usize>()
            + [&self.trace_state, &self.name, &self.status_message, &self.events.name, &self.links.trace_state].map(StrCol::data_len).iter().sum::<usize>()
            + [&self.res_attrs, &self.scope_attrs, &self.span_attrs, &self.events.attrs, &self.links.attrs].map(MapCol::bytes).iter().sum::<usize>()
            + [&self.span_typed, &self.res_typed, &self.scope_typed].map(TypedMaps::bytes).iter().sum::<usize>()
            + EVENT * self.events.time_ns.len()
            + LINK * self.links.flags.len()
    }

    /// The columns of what a request says once for many rows.
    fn said(&self) -> [&SaidCol; 5] {
        [&self.service, &self.res_schema_url, &self.scope_schema_url, &self.scope_name, &self.scope_version]
    }

    /// See [`MapCol::beside`].
    pub(crate) fn beside(&self) -> usize {
        self.said().map(SaidCol::beside).iter().sum::<usize>() + [&self.res_attrs, &self.scope_attrs, &self.span_attrs, &self.events.attrs, &self.links.attrs].map(MapCol::beside).iter().sum::<usize>() + [&self.span_typed, &self.res_typed, &self.scope_typed].map(TypedMaps::beside).iter().sum::<usize>()
    }

    #[inline]
    fn push_timestamp(&mut self, ts_ns: i64) {
        if ts_ns < self.last_ts {
            self.sorted = false;
        }
        self.last_ts = ts_ns;
        self.ts_ns.push(ts_ns);
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Note where the rows of the resource's and the scope's maps come from
    /// ([`MapCol::note_sources`]): the batches then say so in a column after
    /// the table's own for each. And keep once what a request says once for
    /// many rows ([`SaidCol`]).
    pub fn note_sources(&mut self) {
        self.res_attrs.note_sources();
        self.scope_attrs.note_sources();
        [&mut self.service, &mut self.res_schema_url, &mut self.scope_schema_url, &mut self.scope_name, &mut self.scope_version].into_iter().for_each(SaidCol::keep_once);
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
        let numbers = |taken: &mut Vec<i32>| Int32Array::from(std::mem::replace(taken, Vec::with_capacity(hint)));
        let ts_ns = std::mem::replace(&mut self.ts_ns, Vec::with_capacity(hint));
        let end_ns = std::mem::replace(&mut self.end_ns, Vec::with_capacity(hint));
        let ts_us: Vec<i64> = ts_ns.iter().map(|v| v.div_euclid(1000)).collect();
        // A span that ends before it starts has no length.
        let duration: Vec<i64> = ts_ns.iter().zip(&end_ns).map(|(start, end)| end.saturating_sub(*start).max(0)).collect();

        let schema = self.schema.clone();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMicrosecondArray::from(ts_us).with_timezone("UTC")),
            Arc::new(Int64Array::from(ts_ns)),
            Arc::new(Int64Array::from(end_ns)),
            Arc::new(Int64Array::from(duration)),
            Arc::new(self.trace_id.finish()),
            Arc::new(self.span_id.finish()),
            Arc::new(self.parent_span_id.finish()),
            Arc::new(self.trace_state.finish()),
            Arc::new(numbers(&mut self.flags)),
            Arc::new(self.name.finish()),
            Arc::new(numbers(&mut self.kind)),
            Arc::new(numbers(&mut self.status_code)),
            Arc::new(self.status_message.finish()),
            self.service.finish(),
            self.res_schema_url.finish(),
            Arc::new(self.res_attrs.finish(&map_entries(&schema, col::RESOURCE_ATTRIBUTES))),
            self.scope_schema_url.finish(),
            self.scope_name.finish(),
            self.scope_version.finish(),
            Arc::new(self.scope_attrs.finish(&map_entries(&schema, col::SCOPE_ATTRIBUTES))),
            Arc::new(self.span_attrs.finish(&map_entries(&schema, col::SPAN_ATTRIBUTES))),
            Arc::new(numbers(&mut self.dropped_attrs)),
            Arc::new(self.events.finish(&list_parts(&schema, col::EVENTS))),
            Arc::new(numbers(&mut self.dropped_events)),
            Arc::new(self.links.finish(&list_parts(&schema, col::LINKS))),
            Arc::new(numbers(&mut self.dropped_links)),
        ];
        let (mut columns, mut absent) = (columns, Vec::new());
        self.span_typed.finish(rows, col::SPAN_ATTRIBUTES_TYPED, col::SPAN_ATTRIBUTES_TYPED.map(|name| map_entries(&schema, name)), &mut columns, &mut absent);
        self.res_typed.finish(rows, col::RESOURCE_ATTRIBUTES_TYPED, col::RESOURCE_ATTRIBUTES_TYPED.map(|name| map_entries(&schema, name)), &mut columns, &mut absent);
        self.scope_typed.finish(rows, col::SCOPE_ATTRIBUTES_TYPED, col::SCOPE_ATTRIBUTES_TYPED.map(|name| map_entries(&schema, name)), &mut columns, &mut absent);
        self.raw_bytes = 0;
        self.sorted = true;
        self.last_ts = i64::MIN;
        let sources = [(col::RESOURCE_ATTRIBUTES, self.res_attrs.finish_sources()), (col::SCOPE_ATTRIBUTES, self.scope_attrs.finish_sources())];
        let (schema, columns) = with_sources(schema, columns, sources, &absent);
        let batch = RecordBatch::try_new(schema, columns).expect("columns match the schema");
        (batch, info)
    }
}

/// Reusable decode state. One per worker thread.
#[derive(Default)]
pub struct SpanDecoder {
    res: Templates,
    scope: MapTemplate,
    service: Saying,
    res_schema_url: Saying,
    scope_schema_url: Saying,
    scope_name: Saying,
    scope_version: Saying,
    scratch: Vec<u8>,
}

impl SpanDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Decode one `ExportTraceServiceRequest` into `out`. Returns the number
    /// of rows appended.
    ///
    /// Decoding is lenient, as it is for logs: the accept path has checked
    /// the framing down to each span, and anything malformed inside a span
    /// ends that field early. Every span appends exactly one value per column.
    pub fn decode(&mut self, payload: &[u8], out: &mut SpanBatchBuilder) -> usize {
        let mut room = Room::new(Shape::Traces, Place::default(), COLUMN_BYTES);
        let rows = self.decode_from(payload, &mut room, out);
        assert!(!room.full(), "a request with more rows than there was room for beside those before it");
        rows
    }

    /// The same of the rows of the request there is `room` for.
    pub(crate) fn decode_from(&mut self, payload: &[u8], room: &mut Room, out: &mut SpanBatchBuilder) -> usize {
        let (before, first) = (out.rows(), room.first());
        let now = now_ns();
        let (mut req, mut at) = room.from(0, payload);
        while let Some((f, v)) = req.next_or_end() {
            if let (1, Value::Bytes(resource_spans)) = (f, v) {
                self.resource_spans(resource_spans, now, room, out);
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

    fn resource_spans(&mut self, rs: &[u8], now: i64, room: &mut Room, out: &mut SpanBatchBuilder) {
        // The resource normally precedes the scopes, but field order is not
        // guaranteed on the wire, so find it first.
        let mut resource: &[u8] = &[];
        let mut schema_url: &[u8] = &[];
        let mut r = Reader::new(rs);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(b)) => resource = b,
                (3, Value::Bytes(b)) => schema_url = b,
                _ => {}
            }
        }
        room.under(0, resource.len() + schema_url.len());
        self.res.load(resource, 1, &mut self.scratch);
        self.service.set(self.res.service().unwrap_or_default());
        self.res_schema_url.set(schema_url);

        let (mut r, mut at) = room.from(1, rs);
        while let Some((f, v)) = r.next_or_end() {
            if let (2, Value::Bytes(scope_spans)) = (f, v) {
                self.scope_spans(scope_spans, now, room, out);
                if room.full() {
                    room.left(1, at);
                    break;
                }
            }
            at = r.position();
        }
    }

    fn scope_spans(&mut self, ss: &[u8], now: i64, room: &mut Room, out: &mut SpanBatchBuilder) {
        let mut scope: &[u8] = &[];
        let mut schema_url: &[u8] = &[];
        let mut r = Reader::new(ss);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(b)) => scope = b,
                (3, Value::Bytes(b)) => schema_url = b,
                _ => {}
            }
        }
        let (mut name, mut version): (&[u8], &[u8]) = (&[], &[]);
        let mut r = Reader::new(scope);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(b)) => name = b,
                (2, Value::Bytes(b)) => version = b,
                _ => {}
            }
        }
        room.under(1, scope.len() + schema_url.len());
        load_template(&mut self.scope, scope, 3, &mut self.scratch);
        self.scope_name.set(name);
        self.scope_version.set(version);
        self.scope_schema_url.set(schema_url);

        let (mut r, mut at) = room.from(2, ss);
        while let Some((f, v)) = r.next_or_end() {
            if let (2, Value::Bytes(span)) = (f, v) {
                if !room.takes(span, || (out.rows(), out.bytes())) {
                    return room.left(2, at);
                }
                self.span(span, now, out);
            }
            at = r.position();
        }
    }

    #[inline]
    fn span(&mut self, span: &[u8], now: i64, out: &mut SpanBatchBuilder) {
        let (mut start, mut end) = (0u64, 0u64);
        let (mut kind, mut flags) = (0u64, 0u32);
        let (mut dropped_attrs, mut dropped_events, mut dropped_links) = (0u64, 0u64, 0u64);
        let (mut trace_id, mut span_id, mut parent, mut trace_state, mut name, mut status): (&[u8], &[u8], &[u8], &[u8], &[u8], &[u8]) =
            (&[], &[], &[], &[], &[], &[]);

        let mut r = Reader::new(span);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(b)) => trace_id = b,
                (2, Value::Bytes(b)) => span_id = b,
                (3, Value::Bytes(b)) => trace_state = b,
                (4, Value::Bytes(b)) => parent = b,
                (5, Value::Bytes(b)) => name = b,
                (6, Value::Varint(n)) => kind = n,
                (7, Value::Fixed64(t)) => start = t,
                (8, Value::Fixed64(t)) => end = t,
                (9, Value::Bytes(kv)) => push_key_value_typed(&mut out.span_attrs, &mut out.span_typed, kv, &mut self.scratch),
                (10, Value::Varint(n)) => dropped_attrs = n,
                (11, Value::Bytes(event)) => out.events.push(event, &mut self.scratch),
                (12, Value::Varint(n)) => dropped_events = n,
                (13, Value::Bytes(link)) => out.links.push(link, &mut self.scratch),
                (14, Value::Varint(n)) => dropped_links = n,
                (15, Value::Bytes(b)) => status = b,
                (16, Value::Fixed32(x)) => flags = x,
                _ => {}
            }
        }
        out.span_attrs.end_row();
        out.span_typed.end_row();
        out.events.end_row();
        out.links.end_row();

        let (mut status_code, mut status_message): (u64, &[u8]) = (0, &[]);
        let mut r = Reader::new(status);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (2, Value::Bytes(b)) => status_message = b,
                (3, Value::Varint(n)) => status_code = n,
                _ => {}
            }
        }

        // A span is placed in time by its start: without one, by its end.
        let ts = if start != 0 {
            start as i64
        } else if end != 0 {
            end as i64
        } else {
            now
        };
        out.push_timestamp(ts);
        out.end_ns.push(if end != 0 { end as i64 } else { ts });
        out.trace_id.push(trace_id);
        out.span_id.push(span_id);
        out.parent_span_id.push(parent);
        out.trace_state.push(trace_state);
        out.flags.push(flags as i32);
        out.name.push(name);
        out.kind.push(kind as i32);
        out.status_code.push(status_code as i32);
        out.status_message.push(status_message);
        out.service.say(&self.service);
        out.res_schema_url.say(&self.res_schema_url);
        let resource = self.res.current();
        out.res_attrs.push_template(resource);
        out.res_typed.push_template(resource);
        out.scope_schema_url.say(&self.scope_schema_url);
        out.scope_name.say(&self.scope_name);
        out.scope_version.say(&self.scope_version);
        out.scope_attrs.push_template(&self.scope);
        out.scope_typed.push_template(&self.scope);
        out.dropped_attrs.push(dropped_attrs as i32);
        out.dropped_events.push(dropped_events as i32);
        out.dropped_links.push(dropped_links as i32);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{Int32Type, Int64Type};
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, InstrumentationScope, KeyValue};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{span, ResourceSpans, ScopeSpans, Span, Status};
    use prost::Message;

    fn kv(key: &str, value: &str) -> KeyValue {
        KeyValue { key: key.into(), value: Some(AnyValue { value: Some(any_value::Value::StringValue(value.into())) }), ..Default::default() }
    }

    fn sample_request() -> ExportTraceServiceRequest {
        let root = Span {
            trace_id: vec![7; 16],
            span_id: vec![1; 8],
            name: "GET /cart".into(),
            kind: 2,
            start_time_unix_nano: 2_000,
            end_time_unix_nano: 9_500,
            attributes: vec![kv("http.method", "GET"), kv("http.route", "/cart")],
            dropped_attributes_count: 3,
            events: vec![
                span::Event { time_unix_nano: 2_100, name: "cache miss".into(), attributes: vec![kv("key", "cart:17")], dropped_attributes_count: 1 },
                span::Event { time_unix_nano: 2_200, name: "retry".into(), ..Default::default() },
            ],
            dropped_events_count: 4,
            status: Some(Status { message: "upstream timed out".into(), code: 2 }),
            flags: 1,
            ..Default::default()
        };
        let child = Span {
            trace_id: vec![7; 16],
            span_id: vec![2; 8],
            parent_span_id: vec![1; 8],
            trace_state: "vendor=a".into(),
            name: "SELECT carts".into(),
            kind: 3,
            start_time_unix_nano: 1_000,
            end_time_unix_nano: 900,
            links: vec![span::Link {
                trace_id: vec![9; 16],
                span_id: vec![8; 8],
                trace_state: "vendor=b".into(),
                attributes: vec![kv("reason", "batch")],
                dropped_attributes_count: 2,
                flags: 256,
            }],
            dropped_links_count: 5,
            ..Default::default()
        };
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource { attributes: vec![kv("service.name", "checkout"), kv("host.name", "web-1")], ..Default::default() }),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope { name: "lib".into(), version: "1.2".into(), attributes: vec![kv("build", "abc")], ..Default::default() }),
                    spans: vec![root, child],
                    schema_url: "scope-url".into(),
                }],
                schema_url: "res-url".into(),
            }],
        }
    }

    #[test]
    fn a_trace_request_is_counted_as_a_logs_request_is() {
        // ResourceSpans, ScopeSpans and Span sit under the field numbers of
        // ResourceLogs, ScopeLogs and LogRecord.
        let bytes = sample_request().encode_to_vec();
        assert_eq!(crate::otlp::count_log_records(&bytes).unwrap(), 2);
        assert!(crate::otlp::count_log_records(&bytes[..bytes.len() - 3]).is_err());
    }

    #[test]
    fn decodes_every_column_of_a_span() {
        let bytes = sample_request().encode_to_vec();
        let mut out = SpanBatchBuilder::new();
        assert_eq!(SpanDecoder::new().decode(&bytes, &mut out), 2);
        let (batch, info) = out.finish();
        assert_eq!((info.rows, info.raw_bytes), (2, bytes.len()));
        assert!(!info.sorted, "the second span starts before the first");
        assert_eq!((info.min_ts_ns, info.max_ts_ns), (1_000, 2_000));
        let batch = crate::batch::with_typed(&batch, &traces_schema()).unwrap();
        assert_eq!(crate::parquet_out::plain_schema(&batch.schema()), traces_schema());

        let text = |name: &str, row: usize| batch.column_by_name(name).unwrap().as_string::<i32>().value(row).to_string();
        let long = |name: &str, row: usize| batch.column_by_name(name).unwrap().as_primitive::<Int64Type>().value(row);
        let int = |name: &str, row: usize| batch.column_by_name(name).unwrap().as_primitive::<Int32Type>().value(row);
        let fixed = |name: &str| batch.column_by_name(name).unwrap().as_fixed_size_binary().clone();
        assert_eq!(batch.column_by_name(col::TIMESTAMP).unwrap().as_primitive::<arrow::datatypes::TimestampMicrosecondType>().values(), &[2, 1]);
        assert_eq!((long(col::TIMESTAMP_NS, 0), long(col::END_TIMESTAMP_NS, 0), long(col::DURATION_NS, 0)), (2_000, 9_500, 7_500));
        // A span that ends before it starts has no length.
        assert_eq!((long(col::TIMESTAMP_NS, 1), long(col::END_TIMESTAMP_NS, 1), long(col::DURATION_NS, 1)), (1_000, 900, 0));
        assert_eq!((fixed(col::TRACE_ID).value(0), fixed(col::SPAN_ID).value(1)), (&[7u8; 16][..], &[2u8; 8][..]));
        assert!(fixed(col::PARENT_SPAN_ID).is_null(0));
        assert_eq!(fixed(col::PARENT_SPAN_ID).value(1), &[1u8; 8]);
        assert_eq!((text(col::TRACE_STATE, 0), text(col::TRACE_STATE, 1)), (String::new(), "vendor=a".to_string()));
        assert_eq!((int(col::TRACE_FLAGS, 0), int(col::SPAN_KIND, 0), int(col::SPAN_KIND, 1)), (1, 2, 3));
        assert_eq!((text(col::SPAN_NAME, 0), text(col::SPAN_NAME, 1)), ("GET /cart".to_string(), "SELECT carts".to_string()));
        assert_eq!((int(col::STATUS_CODE, 0), text(col::STATUS_MESSAGE, 0)), (2, "upstream timed out".to_string()));
        assert_eq!((int(col::STATUS_CODE, 1), text(col::STATUS_MESSAGE, 1)), (0, String::new()));
        for row in 0..2 {
            assert_eq!(text(col::SERVICE_NAME, row), "checkout");
            assert_eq!((text(col::RESOURCE_SCHEMA_URL, row), text(col::SCOPE_SCHEMA_URL, row)), ("res-url".to_string(), "scope-url".to_string()));
            assert_eq!((text(col::SCOPE_NAME, row), text(col::SCOPE_VERSION, row)), ("lib".to_string(), "1.2".to_string()));
        }
        assert_eq!((int(col::DROPPED_ATTRIBUTES_COUNT, 0), int(col::DROPPED_EVENTS_COUNT, 0), int(col::DROPPED_LINKS_COUNT, 1)), (3, 4, 5));

        let pairs = |map: &arrow::array::MapArray, row: usize| -> Vec<(String, String)> {
            let entries = map.value(row);
            let (keys, values) = (entries.column(0).as_string::<i32>(), entries.column(1).as_string::<i32>());
            (0..entries.len()).map(|i| (keys.value(i).to_string(), values.value(i).to_string())).collect()
        };
        let own = |pairs: &[(&str, &str)]| -> Vec<(String, String)> { pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect() };
        let map = |name: &str| batch.column_by_name(name).unwrap().as_map().clone();
        assert_eq!(pairs(&map(col::RESOURCE_ATTRIBUTES), 1), own(&[("service.name", "checkout"), ("host.name", "web-1")]));
        assert_eq!(pairs(&map(col::SCOPE_ATTRIBUTES), 0), own(&[("build", "abc")]));
        assert_eq!(pairs(&map(col::SPAN_ATTRIBUTES), 0), own(&[("http.method", "GET"), ("http.route", "/cart")]));
        assert!(pairs(&map(col::SPAN_ATTRIBUTES), 1).is_empty());

        // Two events in the first span, none in the second.
        let events = batch.column_by_name(col::EVENTS).unwrap().as_list::<i32>();
        assert_eq!((events.value_length(0), events.value_length(1)), (2, 0));
        let of = events.value(0);
        let of = of.as_struct();
        assert_eq!(of.column_by_name(col::TIME_NS).unwrap().as_primitive::<Int64Type>().values(), &[2_100, 2_200]);
        assert_eq!(of.column_by_name(col::NAME).unwrap().as_string::<i32>().iter().flatten().collect::<Vec<_>>(), ["cache miss", "retry"]);
        let attributes = of.column_by_name(col::ATTRIBUTES).unwrap().as_map();
        assert_eq!((pairs(attributes, 0), pairs(attributes, 1)), (own(&[("key", "cart:17")]), Vec::new()));
        assert_eq!(of.column_by_name(col::DROPPED_ATTRIBUTES_COUNT).unwrap().as_primitive::<Int32Type>().values(), &[1, 0]);

        // One link in the second span.
        let links = batch.column_by_name(col::LINKS).unwrap().as_list::<i32>();
        assert_eq!((links.value_length(0), links.value_length(1)), (0, 1));
        let of = links.value(1);
        let of = of.as_struct();
        assert_eq!(of.column_by_name(col::TRACE_ID).unwrap().as_fixed_size_binary().value(0), &[9u8; 16]);
        assert_eq!(of.column_by_name(col::SPAN_ID).unwrap().as_fixed_size_binary().value(0), &[8u8; 8]);
        assert_eq!(of.column_by_name(col::TRACE_STATE).unwrap().as_string::<i32>().value(0), "vendor=b");
        assert_eq!(pairs(of.column_by_name(col::ATTRIBUTES).unwrap().as_map(), 0), own(&[("reason", "batch")]));
        assert_eq!(of.column_by_name(col::DROPPED_ATTRIBUTES_COUNT).unwrap().as_primitive::<Int32Type>().value(0), 2);
        assert_eq!(of.column_by_name(col::TRACE_FLAGS).unwrap().as_primitive::<Int32Type>().value(0), 256);

        // The builder is as new: a second request makes the same batch.
        assert_eq!(SpanDecoder::new().decode(&bytes, &mut out), 2);
        assert_eq!(crate::batch::with_typed(&out.finish().0, &traces_schema()).unwrap(), batch);
    }

    #[test]
    fn attribute_values_keep_their_types() {
        let any = |key: &str, value: any_value::Value| KeyValue { key: key.into(), value: Some(AnyValue { value: Some(value) }), ..Default::default() };
        let mut request = sample_request();
        let spans = &mut request.resource_spans[0].scope_spans[0].spans;
        spans[0].attributes = vec![
            kv("http.method", "GET"),
            any("http.response.status_code", any_value::Value::IntValue(503)),
            any("sampled", any_value::Value::BoolValue(true)),
            any("queue.wait", any_value::Value::DoubleValue(0.25)),
            any("db.rows", any_value::Value::IntValue(-4)),
            any("tags", any_value::Value::ArrayValue(opentelemetry_proto::tonic::common::v1::ArrayValue { values: vec![AnyValue { value: Some(any_value::Value::IntValue(7)) }] })),
        ];
        spans[1].attributes = vec![any("http.response.status_code", any_value::Value::StringValue("200".into()))];
        request.resource_spans[0].resource.as_mut().unwrap().attributes.push(any("process.pid", any_value::Value::IntValue(4711)));
        request.resource_spans[0].scope_spans[0].scope.as_mut().unwrap().attributes.push(any("debug", any_value::Value::BoolValue(true)));
        let bytes = request.encode_to_vec();
        let pairs = |map: &arrow::array::MapArray, row: usize| -> Vec<(String, String)> {
            let (keys, values) = (map.keys().as_string::<i32>(), map.values().as_string::<i32>());
            (map.value_offsets()[row] as usize..map.value_offsets()[row + 1] as usize).map(|i| (keys.value(i).to_string(), values.value(i).to_string())).collect()
        };
        let own = |pairs: &[(&str, &str)]| -> Vec<(String, String)> { pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect() };

        // A number, a decimal and a boolean each in the map of its type,
        // and strings and everything else in the map of strings.
        let mut typed = SpanBatchBuilder::new();
        assert_eq!(SpanDecoder::new().decode(&bytes, &mut typed), 2);
        let (made, _) = typed.finish();
        // A map no span of the batch was sent a value of is no column of
        // it: put beside the others, it is one no row has.
        let absent: Vec<String> = traces_schema().fields().iter().map(|f| f.name().clone()).filter(|name| made.column_by_name(name).is_none()).collect();
        assert_eq!(absent, [col::RESOURCE_ATTRIBUTES_TYPED[1], col::RESOURCE_ATTRIBUTES_TYPED[2], col::SCOPE_ATTRIBUTES_TYPED[0], col::SCOPE_ATTRIBUTES_TYPED[1]]);
        let batch = crate::batch::with_typed(&made, &traces_schema()).unwrap();
        assert_eq!(crate::parquet_out::plain_schema(&batch.schema()), traces_schema());
        assert_eq!(batch.column_by_name(col::SCOPE_ATTRIBUTES_TYPED[0]).unwrap().null_count(), 2);
        let texts = pairs(batch.column_by_name(col::SPAN_ATTRIBUTES).unwrap().as_map(), 0);
        assert_eq!(texts.iter().map(|(key, _)| key.as_str()).collect::<Vec<_>>(), ["http.method", "tags"]);
        // A key sent as a string in another span is a string there.
        assert_eq!(pairs(batch.column_by_name(col::SPAN_ATTRIBUTES).unwrap().as_map(), 1), own(&[("http.response.status_code", "200")]));
        let [ints, doubles, bools] = col::SPAN_ATTRIBUTES_TYPED;
        let entries = |name: &str, row: usize| {
            let map = batch.column_by_name(name).unwrap().as_map();
            let (from, to) = (map.value_offsets()[row] as usize, map.value_offsets()[row + 1] as usize);
            (crate::batch::map_keys(map), map.values().clone(), from, to)
        };
        let (keys, values, from, to) = entries(ints, 0);
        let got: Vec<(&str, i64)> = (from..to).map(|i| (keys.value(i), values.as_primitive::<Int64Type>().value(i))).collect();
        assert_eq!(got, [("http.response.status_code", 503), ("db.rows", -4)]);
        let (keys, values, from, to) = entries(doubles, 0);
        let got: Vec<(&str, f64)> = (from..to).map(|i| (keys.value(i), values.as_primitive::<arrow::datatypes::Float64Type>().value(i))).collect();
        assert_eq!(got, [("queue.wait", 0.25)]);
        let (keys, values, from, to) = entries(bools, 0);
        let got: Vec<(&str, bool)> = (from..to).map(|i| (keys.value(i), values.as_boolean().value(i))).collect();
        assert_eq!(got, [("sampled", true)]);
        for name in col::SPAN_ATTRIBUTES_TYPED {
            let (_, _, from, to) = entries(name, 1);
            assert_eq!(from, to, "{name}: the second span sent no such value");
        }
        // The resource's and the scope's, given to each of their spans.
        for row in 0..2 {
            let (keys, values, from, to) = entries(col::RESOURCE_ATTRIBUTES_TYPED[0], row);
            assert_eq!((from..to).map(|i| (keys.value(i), values.as_primitive::<Int64Type>().value(i))).collect::<Vec<_>>(), [("process.pid", 4711)]);
            let (keys, values, from, to) = entries(col::SCOPE_ATTRIBUTES_TYPED[2], row);
            assert_eq!((from..to).map(|i| (keys.value(i), values.as_boolean().value(i))).collect::<Vec<_>>(), [("debug", true)]);
            for name in [col::RESOURCE_ATTRIBUTES_TYPED[1], col::RESOURCE_ATTRIBUTES_TYPED[2], col::SCOPE_ATTRIBUTES_TYPED[0], col::SCOPE_ATTRIBUTES_TYPED[1]] {
                let (_, _, from, to) = entries(name, row);
                assert_eq!(from, to, "{name}");
            }
            assert!(pairs(batch.column_by_name(col::RESOURCE_ATTRIBUTES).unwrap().as_map(), row).iter().all(|(key, _)| key != "process.pid"));
        }

        // The builder is as new: a second request makes the same batch.
        assert_eq!(SpanDecoder::new().decode(&bytes, &mut typed), 2);
        assert_eq!(typed.finish().0, made);

        // Rows put in another order are gathered as Arrow gathers them: the
        // maps of typed values too, and where no row named has an entry.
        for rows in [vec![1u32, 0, 0, 1], vec![1, 1], vec![0]] {
            let rows = arrow::array::UInt32Array::from(rows);
            for batch in [&made, &batch] {
                assert_eq!(crate::parquet_out::take_rows(batch, &rows).unwrap(), arrow::compute::take_record_batch(batch, &rows).unwrap());
            }
        }

        // The maps of typed values are the table's last columns: the
        // span's own, the resource's, the scope's.
        let names: Vec<String> = traces_schema().fields().iter().skip(26).map(|f| f.name().clone()).collect();
        assert_eq!(names, [col::SPAN_ATTRIBUTES_TYPED, col::RESOURCE_ATTRIBUTES_TYPED, col::SCOPE_ATTRIBUTES_TYPED].concat());
    }

    #[test]
    fn every_field_of_the_traces_schema_has_its_own_id() {
        fn ids(field: &Field, out: &mut Vec<i32>) {
            out.push(field.metadata()[crate::batch::PARQUET_FIELD_ID].parse().unwrap());
            match field.data_type() {
                DataType::List(inner) => {
                    out.push(inner.metadata()[crate::batch::PARQUET_FIELD_ID].parse().unwrap());
                    let DataType::Struct(fields) = inner.data_type() else { unreachable!() };
                    fields.iter().for_each(|f| ids(f, out));
                }
                DataType::Map(entries, _) => {
                    let DataType::Struct(fields) = entries.data_type() else { unreachable!() };
                    fields.iter().for_each(|f| ids(f, out));
                }
                _ => {}
            }
        }
        let mut seen = Vec::new();
        traces_schema().fields().iter().for_each(|f| ids(f, &mut seen));
        seen.sort_unstable();
        assert_eq!(seen, (1..=75).collect::<Vec<i32>>());
    }
}
