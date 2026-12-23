//! OTLP logs on the wire: counting, decoding into columns, and encoding.
//!
//! `ExportLogsServiceRequest` is decoded by walking the protobuf bytes. Each
//! log record's fields are appended to the column buffers as they are read.
//! Resource and scope attributes are rendered once per `ResourceLogs` /
//! `ScopeLogs` into a template and then copied per row.
//!
//! Field numbers below are from `opentelemetry/proto/logs/v1/logs.proto` and
//! `common/v1/common.proto`.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::batch::{LogBatchBuilder, MapCol, MapTemplate, Shape, StrCol};
use crate::pb::{PbResult, Reader, Value};
use crate::room::{Counted, Place, Room, COLUMN_BYTES};

/// Check the request's framing down to each log record, and count the
/// records and what stands around them.
///
/// This is the only work the accept path does on a payload before it
/// acknowledges: it reads field tags and lengths and skips every value.
pub fn count_records(payload: &[u8]) -> PbResult<Counted> {
    let mut counted = Counted::default();
    let mut req = Reader::new(payload);
    while let Some((f, v)) = req.next()? {
        let (1, Value::Bytes(resource_logs)) = (f, v) else { continue };
        let (before, mut around) = (counted.rows, 0);
        let mut rl = Reader::new(resource_logs);
        while let Some((f, v)) = rl.next()? {
            let Value::Bytes(scope_logs) = v else { continue };
            if f != 2 {
                around += scope_logs.len();
                continue;
            }
            let (before, mut around) = (counted.rows, 0);
            let mut sl = Reader::new(scope_logs);
            while let Some((f, v)) = sl.next()? {
                match (f, v) {
                    (2, Value::Bytes(record)) => counted.row(record),
                    (_, Value::Bytes(bytes)) => around += bytes.len(),
                    _ => {}
                }
            }
            counted.under(counted.rows - before, around);
        }
        counted.under(counted.rows - before, around);
    }
    Ok(counted)
}

/// The records of [`count_records`].
pub fn count_log_records(payload: &[u8]) -> PbResult<u64> {
    count_records(payload).map(|counted| counted.rows)
}

pub(crate) fn now_ns() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as i64).unwrap_or(0)
}

/// The decoder and the column buffers for the table being written.
pub enum Rows {
    Otel(Decoder, LogBatchBuilder),
    Events(crate::events::EventsDecoder, crate::events::EventsBatchBuilder),
    Traces(crate::spans::SpanDecoder, crate::spans::SpanBatchBuilder),
    Metrics(crate::points::PointDecoder, crate::points::PointBatchBuilder),
}

impl Rows {
    pub fn new(shape: crate::batch::Shape) -> Rows {
        match shape {
            crate::batch::Shape::Otel => Rows::Otel(Decoder::new(), LogBatchBuilder::new()),
            crate::batch::Shape::Events => {
                Rows::Events(crate::events::EventsDecoder::new(), crate::events::EventsBatchBuilder::new())
            }
            crate::batch::Shape::Traces => Rows::Traces(crate::spans::SpanDecoder::new(), crate::spans::SpanBatchBuilder::new()),
            crate::batch::Shape::Metrics => Rows::Metrics(crate::points::PointDecoder::new(), crate::points::PointBatchBuilder::new()),
        }
    }

    /// Decode one export request of the table's signal: an
    /// `ExportLogsServiceRequest`, for the traces table an
    /// `ExportTraceServiceRequest`, for the metrics table an
    /// `ExportMetricsServiceRequest`. Returns the rows appended, which are
    /// all of the request's.
    #[inline]
    pub fn decode(&mut self, payload: &[u8]) -> usize {
        let (rows, whole) = self.decode_from(payload, &mut Place::default(), COLUMN_BYTES);
        assert!(whole, "a request with more rows than there was room for beside those before it");
        rows
    }

    /// Decode such a request from `place` on, for as long as there is room
    /// for its rows in columns that may hold `most` bytes together
    /// ([`Room`]). Returns the rows appended, and whether they are the last:
    /// if not, the rows held are to be taken ([`Rows::finish`]) and the rest
    /// asked for from `place`, which is moved to where it begins. At least
    /// one is appended to a batch that has none.
    #[inline]
    pub fn decode_from(&mut self, payload: &[u8], place: &mut Place, most: usize) -> (usize, bool) {
        let mut room = Room::new(self.shape(), *place, most);
        let rows = match self {
            Rows::Otel(decoder, batch) => decoder.decode_from(payload, &mut room, batch),
            Rows::Events(decoder, batch) => decoder.decode_from(payload, &mut room, batch),
            Rows::Traces(decoder, batch) => decoder.decode_from(payload, &mut room, batch),
            Rows::Metrics(decoder, batch) => decoder.decode_from(payload, &mut room, batch),
        };
        *place = room.place(rows);
        (rows, !room.full())
    }

    fn shape(&self) -> Shape {
        match self {
            Rows::Otel(..) => Shape::Otel,
            Rows::Events(..) => Shape::Events,
            Rows::Traces(..) => Shape::Traces,
            Rows::Metrics(..) => Shape::Metrics,
        }
    }

    pub fn rows(&self) -> usize {
        match self {
            Rows::Otel(_, batch) => batch.rows(),
            Rows::Events(_, batch) => batch.rows(),
            Rows::Traces(_, batch) => batch.rows(),
            Rows::Metrics(_, batch) => batch.rows(),
        }
    }

    /// Encoded OTLP bytes decoded since the last `finish`.
    pub fn raw_bytes(&self) -> usize {
        match self {
            Rows::Otel(_, batch) => batch.raw_bytes,
            Rows::Events(_, batch) => batch.raw_bytes,
            Rows::Traces(_, batch) => batch.raw_bytes,
            Rows::Metrics(_, batch) => batch.raw_bytes,
        }
    }

    /// The bytes the columns' strings, and the entries of their maps and
    /// lists, take together: more than any one column's offsets count.
    pub fn bytes(&self) -> usize {
        match self {
            Rows::Otel(_, batch) => batch.bytes(),
            Rows::Events(_, batch) => batch.bytes(),
            Rows::Traces(_, batch) => batch.bytes(),
            Rows::Metrics(_, batch) => batch.bytes(),
        }
    }

    /// What the maps of the rows held count for beside their bytes where a
    /// request is measured ([`crate::batch::MapCol::beside`]). The events
    /// table has none.
    pub(crate) fn beside(&self) -> usize {
        match self {
            Rows::Otel(_, batch) => batch.beside(),
            Rows::Events(..) => 0,
            Rows::Traces(_, batch) => batch.beside(),
            Rows::Metrics(_, batch) => batch.beside(),
        }
    }

    /// Note where the rows of the resource's and the scope's maps come from,
    /// for whoever builds an index of their attributes
    /// ([`crate::batch::MapCol::note_sources`]).
    pub fn note_sources(&mut self) {
        match self {
            Rows::Otel(_, batch) => batch.note_sources(),
            Rows::Events(..) => {}
            Rows::Traces(_, batch) => batch.note_sources(),
            Rows::Metrics(_, batch) => batch.note_sources(),
        }
    }

    pub fn finish(&mut self) -> (arrow::array::RecordBatch, crate::batch::BatchInfo) {
        match self {
            Rows::Otel(_, batch) => batch.finish(),
            Rows::Events(_, batch) => batch.finish(),
            Rows::Traces(_, batch) => batch.finish(),
            Rows::Metrics(_, batch) => batch.finish(),
        }
    }
}

/// Reusable decode state. One per worker thread.
#[derive(Default)]
pub struct Decoder {
    res: Templates,
    scope: MapTemplate,
    service: Vec<u8>,
    res_schema_url: Vec<u8>,
    scope_schema_url: Vec<u8>,
    scope_name: Vec<u8>,
    scope_version: Vec<u8>,
    scratch: Vec<u8>,
}

pub(crate) fn set_utf8(dst: &mut Vec<u8>, src: &[u8]) {
    dst.clear();
    if crate::batch::valid_utf8(src) {
        dst.extend_from_slice(src);
    } else {
        dst.extend_from_slice(crate::batch::mended_utf8(src).as_bytes());
    }
}

impl Decoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Decode one `ExportLogsServiceRequest` into `out`. Returns the number of
    /// rows appended.
    ///
    /// Decoding is lenient: the accept path has already checked the framing
    /// down to each record, and anything malformed inside a record ends that
    /// field early. Every record always appends exactly one value per column.
    pub fn decode(&mut self, payload: &[u8], out: &mut LogBatchBuilder) -> usize {
        let mut room = Room::new(Shape::Otel, Place::default(), COLUMN_BYTES);
        let rows = self.decode_from(payload, &mut room, out);
        assert!(!room.full(), "a request with more rows than there was room for beside those before it");
        rows
    }

    /// The same of the rows of the request there is `room` for.
    pub(crate) fn decode_from(&mut self, payload: &[u8], room: &mut Room, out: &mut LogBatchBuilder) -> usize {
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

    fn resource_logs(&mut self, rl: &[u8], now: i64, room: &mut Room, out: &mut LogBatchBuilder) {
        // The resource normally precedes the scopes, but field order is not
        // guaranteed on the wire, so find it first. This pass only reads tags
        // and lengths.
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
        self.res.load(resource, 1, &mut self.scratch);
        self.service.clear();
        if let Some(v) = self.res.service() {
            self.service.extend_from_slice(v);
        }
        set_utf8(&mut self.res_schema_url, schema_url);

        let (mut r, mut at) = room.from(1, rl);
        while let Some((f, v)) = r.next_or_end() {
            if let (2, Value::Bytes(scope_logs)) = (f, v) {
                self.scope_logs(scope_logs, now, room, out);
                if room.full() {
                    room.left(1, at);
                    break;
                }
            }
            at = r.position();
        }
    }

    fn scope_logs(&mut self, sl: &[u8], now: i64, room: &mut Room, out: &mut LogBatchBuilder) {
        let mut scope: &[u8] = &[];
        let mut schema_url: &[u8] = &[];
        let mut r = Reader::new(sl);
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
        set_utf8(&mut self.scope_name, name);
        set_utf8(&mut self.scope_version, version);
        set_utf8(&mut self.scope_schema_url, schema_url);

        let (mut r, mut at) = room.from(2, sl);
        while let Some((f, v)) = r.next_or_end() {
            if let (2, Value::Bytes(record)) = (f, v) {
                if !room.takes(record, || (out.rows(), out.bytes())) {
                    return room.left(2, at);
                }
                self.record(record, now, out);
            }
            at = r.position();
        }
    }

    #[inline]
    fn record(&mut self, lr: &[u8], now: i64, out: &mut LogBatchBuilder) {
        let mut time = 0u64;
        let mut observed = 0u64;
        let mut sev_num = 0i32;
        let mut flags = 0u32;
        let mut sev_text: &[u8] = &[];
        let mut body: &[u8] = &[];
        let mut trace_id: &[u8] = &[];
        let mut span_id: &[u8] = &[];
        let mut event_name: &[u8] = &[];

        let mut r = Reader::new(lr);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Fixed64(t)) => time = t,
                (2, Value::Varint(n)) => sev_num = n as i32,
                (3, Value::Bytes(b)) => sev_text = b,
                (5, Value::Bytes(b)) => body = b,
                (6, Value::Bytes(kv)) => push_key_value_typed(&mut out.log_attrs, &mut out.log_typed, kv, &mut self.scratch),
                (8, Value::Fixed32(x)) => flags = x,
                (9, Value::Bytes(b)) => trace_id = b,
                (10, Value::Bytes(b)) => span_id = b,
                (11, Value::Fixed64(t)) => observed = t,
                (12, Value::Bytes(b)) => event_name = b,
                _ => {}
            }
        }
        out.log_attrs.end_row();
        out.log_typed.end_row();

        let ts = if time != 0 {
            time as i64
        } else if observed != 0 {
            observed as i64
        } else {
            now
        };
        out.push_timestamp(ts);
        out.observed_ns.push(observed as i64);
        out.trace_id.push(trace_id);
        out.span_id.push(span_id);
        out.flags.push(flags as i32);
        out.sev_text.push(sev_text);
        out.sev_num.push(sev_num);
        out.service.push_valid(&self.service);
        push_any_as_string(&mut out.body, body, &mut self.scratch);
        out.res_schema_url.push_valid(&self.res_schema_url);
        let resource = self.res.current();
        out.res_attrs.push_template(resource);
        out.res_typed.push_template(resource);
        out.scope_schema_url.push_valid(&self.scope_schema_url);
        out.scope_name.push_valid(&self.scope_name);
        out.scope_version.push_valid(&self.scope_version);
        out.scope_attrs.push_template(&self.scope);
        out.scope_typed.push_template(&self.scope);
        out.event_name.push(event_name);
    }
}

/// Render the `KeyValue`s found in `field` of `msg` into a template: a
/// value sent as a whole number, a decimal or a boolean among its typed
/// entries, every other as [`push_key_value_typed`] puts it.
pub(crate) fn load_template(t: &mut MapTemplate, msg: &[u8], field: u32, scratch: &mut Vec<u8>) {
    t.clear();
    let mut r = Reader::new(msg);
    while let Some((f, v)) = r.next_or_end() {
        let Value::Bytes(kv) = v else { continue };
        if f != field {
            continue;
        }
        let (key, value) = split_key_value(kv);
        match last_field(value) {
            Some((2, Value::Varint(b))) => t.push_bool(key, b != 0),
            Some((3, Value::Varint(i))) => t.push_int(key, i as i64),
            Some((4, Value::Fixed64(bits))) => t.push_double(key, f64::from_bits(bits)),
            _ => {
                t.push_key(key);
                push_any_as_string(t.values(), value, scratch);
            }
        }
    }
}

/// The string an `AnyValue` is, where the message is that one field and
/// nothing after it: its tag, a length of one or two bytes, and the string
/// to the end. Any other message is told by [`last_field`].
#[inline]
fn lone_string(any: &[u8]) -> Option<&[u8]> {
    let (&tag, rest) = any.split_first()?;
    if tag != 0x0a {
        return None;
    }
    let (&low, rest) = rest.split_first()?;
    let (len, rest) = if low < 0x80 {
        (low as usize, rest)
    } else {
        let (&high, rest) = rest.split_first()?;
        if high >= 0x80 {
            return None;
        }
        ((low & 0x7f) as usize | (high as usize) << 7, rest)
    };
    (rest.len() == len).then_some(rest)
}

/// The field of an `AnyValue` that says what it is. `value` is a oneof: the
/// last field on the wire wins.
#[inline]
fn last_field(any: &[u8]) -> Option<(u32, Value<'_>)> {
    let mut last = None;
    let mut r = Reader::new(any);
    while let Some(fv) = r.next_or_end() {
        last = Some(fv);
    }
    last
}

/// The templates a decoder has loaded from one kind of message, kept by the
/// bytes they came in. A resource's attributes come in request after request
/// as the same bytes, and one met before is taken as it was read then:
/// nothing of it is read, checked or copied again, and a map column knows it
/// by its stamp. Where hardly a message comes twice, none is looked for or
/// kept for a while.
pub struct Templates {
    by_hash: ahash::AHashMap<u64, u32>,
    kept: Vec<KeptTemplate>,
    /// The messages of the templates kept, one after another.
    data: Vec<u8>,
    /// The template of a message that is not kept.
    spare: MapTemplate,
    /// The one last loaded: its place among those kept, or none for the spare.
    current: u32,
    /// Messages looked for since the count began, and those found.
    tried: u32,
    found: u32,
    /// Messages still to load without looking.
    resting: u32,
}

struct KeptTemplate {
    template: MapTemplate,
    data: usize,
    bytes: usize,
    /// The place of its `service.name`, if it has one.
    service: Option<usize>,
    /// The next one kept whose message has the same hash.
    next: u32,
}

impl Default for Templates {
    fn default() -> Self {
        Templates { by_hash: ahash::AHashMap::new(), kept: Vec::new(), data: Vec::new(), spare: MapTemplate::default(), current: Self::NONE, tried: 0, found: 0, resting: 0 }
    }
}

impl Templates {
    /// Templates kept, and the bytes of their messages: past either, all
    /// are forgotten and keeping begins again.
    const KEPT: usize = 1 << 12;
    const KEPT_BYTES: usize = 4 << 20;
    /// Messages looked for before it is asked how many were found, and how
    /// many are then loaded without looking where few were.
    const TRIED: u32 = 1 << 12;
    const REST: u32 = 1 << 16;
    const NONE: u32 = u32::MAX;

    /// Make the template of the `KeyValue`s found in `field` of `msg` the
    /// current one.
    pub(crate) fn load(&mut self, msg: &[u8], field: u32, scratch: &mut Vec<u8>) {
        if self.tried == Self::TRIED {
            if self.found < Self::TRIED / 8 {
                self.forget();
                self.resting = Self::REST;
            }
            (self.tried, self.found) = (0, 0);
        }
        if self.resting > 0 || msg.is_empty() {
            self.resting = self.resting.saturating_sub(1);
            self.current = Self::NONE;
            load_template(&mut self.spare, msg, field, scratch);
            return;
        }
        self.tried += 1;
        let hash = crate::keys::seeded_hash(0x2545_f491_4f6c_dd1d ^ u64::from(field), msg);
        let mut at = self.by_hash.get(&hash).copied().unwrap_or(Self::NONE);
        while at != Self::NONE {
            let kept = &self.kept[at as usize];
            if self.data[kept.data..kept.data + kept.bytes] == *msg {
                self.found += 1;
                self.current = at;
                return;
            }
            at = kept.next;
        }
        load_template(&mut self.spare, msg, field, scratch);
        if self.kept.len() >= Self::KEPT || self.data.len() + msg.len() > Self::KEPT_BYTES {
            self.forget();
        }
        let at = self.kept.len() as u32;
        let next = self.by_hash.insert(hash, at).unwrap_or(Self::NONE);
        self.kept.push(KeptTemplate { template: self.spare.keep(), data: self.data.len(), bytes: msg.len(), service: self.spare.place(b"service.name"), next });
        self.data.extend_from_slice(msg);
        self.current = at;
    }

    fn forget(&mut self) {
        self.by_hash.clear();
        self.kept.clear();
        self.data.clear();
        self.current = Self::NONE;
    }

    /// The template last loaded.
    #[inline]
    pub(crate) fn current(&self) -> &MapTemplate {
        match self.kept.get(self.current as usize) {
            Some(kept) => &kept.template,
            None => &self.spare,
        }
    }

    /// The `service.name` of the template last loaded, if it has one.
    pub(crate) fn service(&self) -> Option<&[u8]> {
        match self.kept.get(self.current as usize) {
            Some(kept) => kept.service.map(|place| kept.template.value(place)),
            None => self.spare.get(b"service.name"),
        }
    }
}

#[inline]
fn split_key_value(kv: &[u8]) -> (&[u8], &[u8]) {
    let (mut key, mut value): (&[u8], &[u8]) = (&[], &[]);
    let mut r = Reader::new(kv);
    while let Some((f, v)) = r.next_or_end() {
        match (f, v) {
            (1, Value::Bytes(b)) => key = b,
            (2, Value::Bytes(b)) => value = b,
            _ => {}
        }
    }
    (key, value)
}

#[inline]
pub(crate) fn push_key_value(map: &mut MapCol, kv: &[u8], scratch: &mut Vec<u8>) {
    let (key, value) = split_key_value(kv);
    map.keys().push(key);
    push_any_as_string(map.values(), value, scratch);
}

/// The attribute maps of one kind that keep a value's type: whole numbers,
/// decimals and booleans, beside the map of strings.
#[derive(Default)]
pub struct TypedMaps {
    pub ints: crate::batch::KeyedCol<i64>,
    pub doubles: crate::batch::KeyedCol<f64>,
    pub bools: crate::batch::KeyedCol<bool>,
}

impl TypedMaps {
    #[inline]
    pub fn end_row(&mut self) {
        self.ints.end_row();
        self.doubles.end_row();
        self.bools.end_row();
    }

    /// Close rows until there are `rows` ([`crate::batch::KeyedCol::rows_to`]).
    pub(crate) fn rows_to(&mut self, rows: usize) {
        self.ints.rows_to(rows);
        self.doubles.rows_to(rows);
        self.bools.rows_to(rows);
    }

    pub(crate) fn bytes(&self) -> usize {
        self.ints.bytes() + self.doubles.bytes() + self.bools.bytes()
    }

    pub(crate) fn beside(&self) -> usize {
        self.ints.beside() + self.doubles.beside() + self.bools.beside()
    }

    /// Append one row holding the typed entries of a template: a resource's
    /// or a scope's, given to every row it sent.
    #[inline]
    pub fn push_template(&mut self, template: &crate::batch::MapTemplate) {
        let (entries, stamp) = (template.typed(), template.stamp());
        self.ints.push_template(&entries.ints, stamp);
        self.doubles.push_template(&entries.doubles, stamp);
        self.bools.push_template(&entries.bools, stamp);
    }

    /// The three maps of `rows` rows after `columns`, their entries as
    /// `entries` says, and the buffers ready for the next batch. A map no
    /// row was given an entry of is not made: its name, of `names`, goes
    /// to `absent`.
    pub(crate) fn finish(&mut self, rows: usize, names: [&'static str; 3], entries: [std::sync::Arc<arrow::datatypes::Field>; 3], columns: &mut Vec<arrow::array::ArrayRef>, absent: &mut Vec<&'static str>) {
        self.rows_to(rows);
        let [ints, doubles, bools] = entries;
        for (name, map) in names.into_iter().zip([self.ints.finish(&ints), self.doubles.finish(&doubles), self.bools.finish(&bools)]) {
            match map {
                Some(map) => columns.push(std::sync::Arc::new(map)),
                None => absent.push(name),
            }
        }
    }
}

/// As [`push_key_value`], with a value sent as a whole number, a decimal or
/// a boolean put into the map of its type and not into `map` as text. A
/// string goes into `map` as it is, and an array, a list of keys and values
/// or bytes as the text they are written as today.
#[inline]
pub(crate) fn push_key_value_typed(map: &mut MapCol, typed: &mut TypedMaps, kv: &[u8], scratch: &mut Vec<u8>) {
    let (key, value) = split_key_value(kv);
    // Nearly every value is a string and nothing else, which is told
    // without reading the message field by field.
    if let Some(s) = lone_string(value) {
        map.keys().push(key);
        map.values().push(s);
        return;
    }
    match last_field(value) {
        // Most values are strings: no second look at the value for those.
        Some((1, Value::Bytes(s))) => {
            map.keys().push(key);
            map.values().push(s);
        }
        Some((2, Value::Varint(b))) => typed.bools.push(key, b != 0),
        Some((3, Value::Varint(i))) => typed.ints.push(key, i as i64),
        Some((4, Value::Fixed64(bits))) => typed.doubles.push(key, f64::from_bits(bits)),
        _ => {
            map.keys().push(key);
            push_any_as_string(map.values(), value, scratch);
        }
    }
}

/// Append an `AnyValue` as a string, the way the collector's `AsString` does:
/// strings as they are, scalars formatted, bytes as base64, and arrays and
/// key-value lists as JSON.
#[inline]
fn push_any_as_string(col: &mut StrCol, any: &[u8], scratch: &mut Vec<u8>) {
    // `value` is a oneof: the last field on the wire wins.
    let mut last: Option<(u32, Value<'_>)> = None;
    let mut r = Reader::new(any);
    while let Some(fv) = r.next_or_end() {
        last = Some(fv);
    }
    match last {
        Some((1, Value::Bytes(s))) => col.push(s),
        Some((2, Value::Varint(b))) => col.push_valid(if b != 0 { b"true" } else { b"false" }),
        Some((3, Value::Varint(i))) => col.push_valid(itoa::Buffer::new().format(i as i64).as_bytes()),
        Some((4, Value::Fixed64(bits))) => {
            col.push_valid(ryu::Buffer::new().format(f64::from_bits(bits)).as_bytes())
        }
        Some((5, Value::Bytes(_))) | Some((6, Value::Bytes(_))) => {
            scratch.clear();
            write_json_any(scratch, any, 0);
            col.push_valid(scratch);
        }
        Some((7, Value::Bytes(b))) => {
            scratch.clear();
            write_base64(scratch, b);
            col.push_valid(scratch);
        }
        _ => col.push_valid(b""),
    }
}

const MAX_JSON_DEPTH: u32 = 32;

fn write_json_any(out: &mut Vec<u8>, any: &[u8], depth: u32) {
    let mut last: Option<(u32, Value<'_>)> = None;
    let mut r = Reader::new(any);
    while let Some(fv) = r.next_or_end() {
        last = Some(fv);
    }
    match last {
        Some((1, Value::Bytes(s))) => write_json_string(out, s),
        Some((2, Value::Varint(b))) => out.extend_from_slice(if b != 0 { b"true" } else { b"false" }),
        Some((3, Value::Varint(i))) => out.extend_from_slice(itoa::Buffer::new().format(i as i64).as_bytes()),
        Some((4, Value::Fixed64(bits))) => {
            let v = f64::from_bits(bits);
            if v.is_finite() {
                out.extend_from_slice(ryu::Buffer::new().format_finite(v).as_bytes());
            } else {
                out.extend_from_slice(b"null");
            }
        }
        Some((5, Value::Bytes(array))) if depth < MAX_JSON_DEPTH => {
            out.push(b'[');
            let mut first = true;
            let mut r = Reader::new(array);
            while let Some((f, v)) = r.next_or_end() {
                if let (1, Value::Bytes(item)) = (f, v) {
                    if !std::mem::take(&mut first) {
                        out.push(b',');
                    }
                    write_json_any(out, item, depth + 1);
                }
            }
            out.push(b']');
        }
        Some((6, Value::Bytes(list))) if depth < MAX_JSON_DEPTH => {
            out.push(b'{');
            let mut first = true;
            let mut r = Reader::new(list);
            while let Some((f, v)) = r.next_or_end() {
                if let (1, Value::Bytes(kv)) = (f, v) {
                    if !std::mem::take(&mut first) {
                        out.push(b',');
                    }
                    let (key, value) = split_key_value(kv);
                    write_json_string(out, key);
                    out.push(b':');
                    write_json_any(out, value, depth + 1);
                }
            }
            out.push(b'}');
        }
        Some((7, Value::Bytes(b))) => {
            out.push(b'"');
            write_base64(out, b);
            out.push(b'"');
        }
        _ => out.extend_from_slice(b"null"),
    }
}

fn write_json_string(out: &mut Vec<u8>, s: &[u8]) {
    let lossy;
    let s: &[u8] = if crate::batch::valid_utf8(s) {
        s
    } else {
        lossy = crate::batch::mended_utf8(s);
        lossy.as_bytes()
    };
    out.push(b'"');
    let mut start = 0;
    for (i, &b) in s.iter().enumerate() {
        let esc: &[u8] = match b {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0x00..=0x1f => {
                out.extend_from_slice(&s[start..i]);
                const HEX: &[u8; 16] = b"0123456789abcdef";
                out.extend_from_slice(&[b'\\', b'u', b'0', b'0', HEX[(b >> 4) as usize], HEX[(b & 15) as usize]]);
                start = i + 1;
                // Six for one: a value too long for its row is known by now.
                if out.len() > crate::room::most() {
                    return;
                }
                continue;
            }
            _ => continue,
        };
        out.extend_from_slice(&s[start..i]);
        out.extend_from_slice(esc);
        start = i + 1;
    }
    out.extend_from_slice(&s[start..]);
    out.push(b'"');
}

fn write_base64(out: &mut Vec<u8>, bytes: &[u8]) {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for chunk in bytes.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (b[0] as u32) << 16 | (b[1] as u32) << 8 | b[2] as u32;
        out.push(T[(n >> 18) as usize & 63]);
        out.push(T[(n >> 12) as usize & 63]);
        out.push(if chunk.len() > 1 { T[(n >> 6) as usize & 63] } else { b'=' });
        out.push(if chunk.len() > 2 { T[n as usize & 63] } else { b'=' });
    }
}

/// Encoding OTLP log requests from string-valued rows. Used by the corpus
/// converter and by tests; the server never encodes.
pub mod enc {
    use crate::pb::{put_bytes, put_fixed32, put_fixed64, put_tag, put_varint, put_varint_field, varint_len};

    /// Append `KeyValue { key, value: AnyValue { string_value } }` as `field`.
    #[inline]
    pub fn key_value(out: &mut Vec<u8>, field: u32, key: &[u8], value: &[u8]) {
        let any_len = 1 + varint_len(value.len() as u64) + value.len();
        let kv_len = 1 + varint_len(key.len() as u64) + key.len() + 1 + varint_len(any_len as u64) + any_len;
        put_tag(out, field, 2);
        put_varint(out, kv_len as u64);
        put_bytes(out, 1, key);
        put_tag(out, 2, 2);
        put_varint(out, any_len as u64);
        put_bytes(out, 1, value);
    }

    /// Append `KeyValue { key, value }` as `field`, where `any` is an already
    /// encoded `AnyValue` (see the `any_*` helpers).
    #[inline]
    pub fn key_any(out: &mut Vec<u8>, field: u32, key: &[u8], any: &[u8]) {
        let kv_len = 1 + varint_len(key.len() as u64) + key.len() + 1 + varint_len(any.len() as u64) + any.len();
        put_tag(out, field, 2);
        put_varint(out, kv_len as u64);
        put_bytes(out, 1, key);
        put_bytes(out, 2, any);
    }

    pub fn any_string(out: &mut Vec<u8>, v: &[u8]) {
        put_bytes(out, 1, v);
    }

    pub fn any_bool(out: &mut Vec<u8>, v: bool) {
        put_varint_field(out, 2, v as u64);
    }

    pub fn any_int(out: &mut Vec<u8>, v: i64) {
        put_varint_field(out, 3, v as u64);
    }

    pub fn any_double(out: &mut Vec<u8>, v: f64) {
        put_fixed64(out, 4, v.to_bits());
    }

    /// One log record's scalar fields. Attributes are appended separately.
    #[derive(Default, Clone, Copy)]
    pub struct Record<'a> {
        pub time_unix_nano: u64,
        pub observed_time_unix_nano: u64,
        pub severity_number: u32,
        pub severity_text: &'a [u8],
        pub body: &'a [u8],
        pub flags: u32,
        pub trace_id: &'a [u8],
        pub span_id: &'a [u8],
    }

    /// Start a `LogRecord` in `out` (which must be empty scratch). Follow with
    /// [`key_value`] calls on field 6 for attributes, then wrap the buffer with
    /// `put_bytes(scope_logs, 2, &out)`.
    pub fn record_start(out: &mut Vec<u8>, r: &Record<'_>) {
        if r.time_unix_nano != 0 {
            put_fixed64(out, 1, r.time_unix_nano);
        }
        if r.severity_number != 0 {
            put_varint_field(out, 2, r.severity_number as u64);
        }
        if !r.severity_text.is_empty() {
            put_bytes(out, 3, r.severity_text);
        }
        // body = AnyValue { string_value }
        let any_len = 1 + varint_len(r.body.len() as u64) + r.body.len();
        put_tag(out, 5, 2);
        put_varint(out, any_len as u64);
        put_bytes(out, 1, r.body);
        if r.flags != 0 {
            put_fixed32(out, 8, r.flags);
        }
        if !r.trace_id.is_empty() {
            put_bytes(out, 9, r.trace_id);
        }
        if !r.span_id.is_empty() {
            put_bytes(out, 10, r.span_id);
        }
        if r.observed_time_unix_nano != 0 {
            put_fixed64(out, 11, r.observed_time_unix_nano);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::col;
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::Int64Type;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{
        any_value, AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList,
    };
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use prost::Message;

    fn s(v: &str) -> Option<AnyValue> {
        Some(AnyValue { value: Some(any_value::Value::StringValue(v.to_string())) })
    }

    fn kv(k: &str, v: any_value::Value) -> KeyValue {
        KeyValue { key: k.to_string(), value: Some(AnyValue { value: Some(v) }), ..Default::default() }
    }

    fn sample_request() -> ExportLogsServiceRequest {
        let record = |ts: u64, body: &str| LogRecord {
            time_unix_nano: ts,
            observed_time_unix_nano: ts + 5,
            severity_number: 9,
            severity_text: "INFO".into(),
            body: s(body),
            attributes: vec![
                kv("http.status_code", any_value::Value::IntValue(200)),
                kv("ok", any_value::Value::BoolValue(true)),
                kv("ratio", any_value::Value::DoubleValue(0.5)),
                kv(
                    "tags",
                    any_value::Value::ArrayValue(ArrayValue { values: vec![s("a").unwrap(), s("b\"c").unwrap()] }),
                ),
                kv(
                    "nested",
                    any_value::Value::KvlistValue(KeyValueList {
                        values: vec![kv("depth", any_value::Value::IntValue(1))],
                    }),
                ),
                kv("blob", any_value::Value::BytesValue(vec![1, 2, 3, 4])),
            ],
            flags: 1,
            trace_id: vec![0xab; 16],
            span_id: vec![0xcd; 8],
            ..Default::default()
        };
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![
                        kv("service.name", any_value::Value::StringValue("checkout".into())),
                        kv("host.name", any_value::Value::StringValue("h1".into())),
                    ],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    scope: Some(InstrumentationScope {
                        name: "lib".into(),
                        version: "1.2".into(),
                        ..Default::default()
                    }),
                    log_records: vec![record(2_000, "second"), record(1_000, "first")],
                    schema_url: "scope-url".into(),
                }],
                schema_url: "res-url".into(),
            }],
        }
    }

    /// A record with something malformed inside is a row all the same, and what was mended is counted.
    #[test]
    fn what_is_malformed_inside_a_record_is_mended_and_counted() {
        fn field(out: &mut Vec<u8>, number: u8, bytes: &[u8]) {
            assert!(number < 16 && bytes.len() < 128);
            out.extend_from_slice(&[(number << 3) | 2, bytes.len() as u8]);
            out.extend_from_slice(bytes);
        }
        let body = |text: &[u8]| {
            let (mut any, mut record) = (Vec::new(), Vec::new());
            field(&mut any, 1, text);
            field(&mut record, 5, &any);
            record
        };
        // A body that is not UTF-8.
        let text = body(&[0xff, 0xfe, b'a']);
        // A trace id of five bytes, beside a span id of its eight.
        let mut id = body(b"an id of five");
        field(&mut id, 9, &[1, 2, 3, 4, 5]);
        field(&mut id, 10, &[7; 8]);
        // An attribute that says it is 127 bytes long where one is left.
        let mut cut = body(b"kept");
        cut.extend_from_slice(&[(6 << 3) | 2, 127, 1]);
        let mut scope_logs = Vec::new();
        for record in [&text, &id, &cut] {
            field(&mut scope_logs, 2, record);
        }
        let (mut resource_logs, mut request) = (Vec::new(), Vec::new());
        field(&mut resource_logs, 2, &scope_logs);
        field(&mut request, 1, &resource_logs);
        // The framing down to each record is right, so the door takes it.
        assert_eq!(count_log_records(&request).unwrap(), 3);
        crate::repairs::take();
        let mut out = LogBatchBuilder::new();
        assert_eq!(Decoder::new().decode(&request, &mut out), 3);
        assert_eq!(crate::repairs::take(), [1, 1, 1]);
        let (batch, _) = out.finish();
        let bodies = batch.column_by_name(col::BODY).unwrap().as_string::<i32>();
        assert_eq!((bodies.value(0), bodies.value(1), bodies.value(2)), ("\u{fffd}\u{fffd}a", "an id of five", "kept"));
        let (traces, spans) = (batch.column_by_name(col::TRACE_ID).unwrap(), batch.column_by_name(col::SPAN_ID).unwrap());
        assert!(traces.is_null(1) && spans.is_valid(1) && traces.is_null(0) && spans.is_null(2));
        // A record with no id has nothing to mend.
        assert_eq!(Decoder::new().decode(&sample_request().encode_to_vec(), &mut LogBatchBuilder::new()), 2);
        assert_eq!(crate::repairs::take(), [0, 0, 0]);
    }

    #[test]
    fn counts_records() {
        let bytes = sample_request().encode_to_vec();
        assert_eq!(count_log_records(&bytes).unwrap(), 2);
        assert!(count_log_records(&bytes[..bytes.len() - 3]).is_err());
    }

    #[test]
    fn decodes_every_column() {
        let bytes = sample_request().encode_to_vec();
        let mut out = LogBatchBuilder::new();
        assert_eq!(Decoder::new().decode(&bytes, &mut out), 2);
        let (batch, info) = out.finish();
        assert_eq!(info.rows, 2);
        assert!(!info.sorted, "second record is older than the first");
        assert_eq!((info.min_ts_ns, info.max_ts_ns), (1_000, 2_000));

        let str_col = |name: &str, row: usize| -> String {
            batch.column_by_name(name).unwrap().as_string::<i32>().value(row).to_string()
        };
        assert_eq!(batch.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<Int64Type>().value(0), 2_000);
        assert_eq!(str_col(col::BODY, 0), "second");
        assert_eq!(str_col(col::BODY, 1), "first");
        assert_eq!(str_col(col::SERVICE_NAME, 1), "checkout");
        assert_eq!(str_col(col::SEVERITY_TEXT, 0), "INFO");
        assert_eq!(str_col(col::SCOPE_NAME, 0), "lib");
        assert_eq!(str_col(col::SCOPE_VERSION, 0), "1.2");
        assert_eq!(str_col(col::RESOURCE_SCHEMA_URL, 0), "res-url");
        assert_eq!(str_col(col::SCOPE_SCHEMA_URL, 0), "scope-url");

        let trace = batch.column_by_name(col::TRACE_ID).unwrap().as_fixed_size_binary();
        assert_eq!(trace.value(0), &[0xab; 16]);

        let map_row = |name: &str, row: usize| -> Vec<(String, String)> {
            let map = batch.column_by_name(name).unwrap().as_map();
            let entries = map.value(row);
            let keys = entries.column(0).as_string::<i32>();
            let vals = entries.column(1).as_string::<i32>();
            (0..entries.len()).map(|i| (keys.value(i).to_string(), vals.value(i).to_string())).collect()
        };
        for row in 0..2 {
            assert_eq!(
                map_row(col::RESOURCE_ATTRIBUTES, row),
                vec![("service.name".into(), "checkout".into()), ("host.name".into(), "h1".into())]
            );
            assert!(map_row(col::SCOPE_ATTRIBUTES, row).is_empty());
            // The values sent as a number, a boolean and a decimal are in
            // the maps of their types, see the next test.
            assert_eq!(
                map_row(col::LOG_ATTRIBUTES, row),
                vec![("tags".to_string(), r#"["a","b\"c"]"#.to_string()), ("nested".into(), r#"{"depth":1}"#.into()), ("blob".into(), "AQIDBA==".into())]
            );
        }
    }

    /// Attribute values keep their types: a whole number, a decimal and a
    /// boolean each in the map of its type beside the map of strings, for a
    /// record's own attributes, its resource's and its scope's; everything
    /// else in the map of strings; and the ids of the schema's fields each
    /// its own.
    #[test]
    fn a_value_that_is_one_string_is_told_without_its_fields() {
        let string = |s: &[u8]| {
            let mut any = Vec::new();
            crate::pb::put_bytes(&mut any, 1, s);
            any
        };
        for s in [&b""[..], b"a", &[b'x'; 127], &[b'y'; 128], &[b'z'; 16_383]] {
            assert_eq!(lone_string(&string(s)), Some(s));
        }
        // A longer one, one with a field after it and one that is no
        // string are read field by field, to the same end.
        let long = string(&[b'w'; 16_384]);
        assert_eq!(lone_string(&long), None);
        assert!(matches!(last_field(&long), Some((1, Value::Bytes(s))) if s.len() == 16_384));
        let mut twice = string(b"a");
        twice.extend(string(b"b"));
        assert_eq!(lone_string(&twice), None);
        assert!(matches!(last_field(&twice), Some((1, Value::Bytes(b"b")))));
        let mut number = Vec::new();
        crate::pb::put_tag(&mut number, 3, 0);
        crate::pb::put_varint(&mut number, 7);
        assert_eq!(lone_string(&number), None);
        for cut in [&[][..], &[0x0a], &[0x0a, 0x85], &[0x0a, 0x02, b'a']] {
            assert_eq!(lone_string(cut), None);
        }
    }

    #[test]
    fn attribute_values_keep_their_types() {
        let mut request = sample_request();
        let of = &mut request.resource_logs[0];
        of.resource.as_mut().unwrap().attributes.extend([
            kv("process.pid", any_value::Value::IntValue(4711)),
            kv("host.cpu.share", any_value::Value::DoubleValue(0.25)),
            kv("k8s.preemptible", any_value::Value::BoolValue(false)),
            kv("zone", any_value::Value::StringValue("b".into())),
        ]);
        of.scope_logs[0].scope.as_mut().unwrap().attributes.push(kv("build", any_value::Value::IntValue(7)));
        let bytes = request.encode_to_vec();
        let mut out = LogBatchBuilder::new();
        assert_eq!(Decoder::new().decode(&bytes, &mut out), 2);
        // A row added without a word of the typed maps holds nothing in them.
        out.push_timestamp(3_000);
        out.observed_ns.push(3_000);
        out.trace_id.push(&[]);
        out.span_id.push(&[]);
        out.flags.push(0);
        out.sev_text.push(b"");
        out.sev_num.push(0);
        out.service.push(b"");
        out.body.push(b"third");
        out.res_schema_url.push(b"");
        out.res_attrs.end_row();
        out.scope_schema_url.push(b"");
        out.scope_name.push(b"");
        out.scope_version.push(b"");
        out.scope_attrs.end_row();
        out.log_attrs.end_row();
        out.event_name.push(b"");
        let (made, info) = out.finish();
        assert_eq!((info.rows, made.num_rows()), (3, 3));
        // The scope was sent no decimal and no boolean: the batch is
        // without those two maps, which put beside the others no row has.
        let absent: Vec<String> = crate::batch::logs_schema().fields().iter().map(|f| f.name().clone()).filter(|name| made.column_by_name(name).is_none()).collect();
        assert_eq!(absent, col::SCOPE_ATTRIBUTES_TYPED[1..]);
        let batch = crate::batch::with_typed(&made, &crate::batch::logs_schema()).unwrap();
        assert_eq!(crate::parquet_out::plain_schema(&batch.schema()), crate::batch::logs_schema());

        let keys_of = |name: &str, row: usize| -> Vec<String> {
            let map = batch.column_by_name(name).unwrap().as_map();
            let keys = crate::batch::map_keys(map);
            (map.value_offsets()[row] as usize..map.value_offsets()[row + 1] as usize).map(|i| keys.value(i).to_string()).collect()
        };
        let value = |name: &str| batch.column_by_name(name).unwrap().as_map().values().clone();
        let [ints, doubles, bools] = col::LOG_ATTRIBUTES_TYPED;
        let [resource_ints, resource_doubles, resource_bools] = col::RESOURCE_ATTRIBUTES_TYPED;
        let [scope_ints, scope_doubles, scope_bools] = col::SCOPE_ATTRIBUTES_TYPED;
        for row in 0..2 {
            assert_eq!(keys_of(col::LOG_ATTRIBUTES, row), ["tags", "nested", "blob"]);
            assert_eq!(keys_of(ints, row), ["http.status_code"]);
            assert_eq!(keys_of(doubles, row), ["ratio"]);
            assert_eq!(keys_of(bools, row), ["ok"]);
            // The resource's, given to each of its rows; and the scope's.
            assert_eq!(keys_of(col::RESOURCE_ATTRIBUTES, row), ["service.name", "host.name", "zone"]);
            assert_eq!(keys_of(resource_ints, row), ["process.pid"]);
            assert_eq!(keys_of(resource_doubles, row), ["host.cpu.share"]);
            assert_eq!(keys_of(resource_bools, row), ["k8s.preemptible"]);
            assert!(keys_of(col::SCOPE_ATTRIBUTES, row).is_empty());
            assert_eq!(keys_of(scope_ints, row), ["build"]);
            assert!(keys_of(scope_doubles, row).is_empty() && keys_of(scope_bools, row).is_empty());
            assert_eq!(value(resource_ints).as_primitive::<Int64Type>().value(row), 4711);
            assert_eq!(value(resource_doubles).as_primitive::<arrow::datatypes::Float64Type>().value(row), 0.25);
            assert!(!value(resource_bools).as_boolean().value(row));
            assert_eq!(value(scope_ints).as_primitive::<Int64Type>().value(row), 7);
        }
        for name in [col::LOG_ATTRIBUTES, ints, doubles, bools, col::RESOURCE_ATTRIBUTES, resource_ints, resource_doubles, resource_bools, col::SCOPE_ATTRIBUTES, scope_ints, scope_doubles, scope_bools] {
            assert!(keys_of(name, 2).is_empty(), "{name}");
        }
        assert_eq!(value(ints).as_primitive::<Int64Type>().value(0), 200);
        assert_eq!(value(doubles).as_primitive::<arrow::datatypes::Float64Type>().value(0), 0.5);
        assert!(value(bools).as_boolean().value(0));

        // The builder is as new: the request again makes the same rows, and
        // a resource met before is given as it was read then.
        let mut decoder = Decoder::new();
        let mut again = LogBatchBuilder::new();
        assert_eq!((decoder.decode(&bytes, &mut again), decoder.decode(&bytes, &mut again)), (2, 2));
        let (twice, _) = again.finish();
        assert_eq!(twice.slice(0, 2), made.slice(0, 2));
        assert_eq!(twice.slice(2, 2), made.slice(0, 2));

        fn ids(field: &arrow::datatypes::Field, out: &mut Vec<i32>) {
            out.push(field.metadata()[crate::batch::PARQUET_FIELD_ID].parse().unwrap());
            if let arrow::datatypes::DataType::Map(entries, _) = field.data_type() {
                let arrow::datatypes::DataType::Struct(fields) = entries.data_type() else { unreachable!() };
                fields.iter().for_each(|f| ids(f, out));
            }
        }
        let mut seen = Vec::new();
        crate::batch::logs_schema().fields().iter().for_each(|f| ids(f, &mut seen));
        seen.sort_unstable();
        assert_eq!(seen, (1..=51).collect::<Vec<i32>>());
        // The maps of typed values are the table's last columns, and each
        // is known by its name for the map it stands beside.
        let names: Vec<String> = crate::batch::logs_schema().fields().iter().skip(18).map(|f| f.name().clone()).collect();
        assert_eq!(names, [col::LOG_ATTRIBUTES_TYPED, col::RESOURCE_ATTRIBUTES_TYPED, col::SCOPE_ATTRIBUTES_TYPED].concat());
        assert_eq!(names.iter().map(|name| crate::batch::typed_base(name).unwrap()).collect::<Vec<_>>(), [[col::LOG_ATTRIBUTES; 3], [col::RESOURCE_ATTRIBUTES; 3], [col::SCOPE_ATTRIBUTES; 3]].concat());
        assert!(crate::batch::logs_schema().fields().iter().take(18).all(|f| crate::batch::typed_base(f.name()).is_none()));
        assert_eq!(crate::batch::typed_names(col::LOG_ATTRIBUTES).to_vec(), col::LOG_ATTRIBUTES_TYPED);
        assert_eq!(crate::batch::typed_base("value_int"), None);
    }

    /// Resources that come again as the same bytes, one that comes between
    /// them and one with no attributes: the rows are those of a decoder that
    /// reads each anew, with the sources of the maps noted or not, in the
    /// batch they are first met in and in the next.
    #[test]
    fn a_resource_met_before_gives_the_same_rows() {
        let mut req = sample_request();
        let first = req.resource_logs[0].clone();
        let mut other = first.clone();
        other.resource.as_mut().unwrap().attributes[1] = kv("host.name", any_value::Value::StringValue("h2".into()));
        let mut bare = first.clone();
        bare.resource = None;
        req.resource_logs = vec![first.clone(), other.clone(), first.clone(), bare.clone(), other, first, bare];
        let bytes = req.encode_to_vec();
        for noted in [false, true] {
            let decode = |decoder: &mut Decoder| {
                let mut out = LogBatchBuilder::new();
                if noted {
                    out.note_sources();
                }
                assert_eq!(decoder.decode(&bytes, &mut out) + decoder.decode(&bytes, &mut out), 28);
                let batch = out.finish().0;
                assert_eq!(decoder.decode(&bytes, &mut out), 14);
                (batch, out.finish().0)
            };
            let (mut kept, mut plain) = (Decoder::new(), Decoder::new());
            plain.res.resting = u32::MAX;
            assert_eq!(decode(&mut kept), decode(&mut plain), "noted {noted}");
            assert_eq!((kept.res.kept.len(), kept.res.found, plain.res.found), (2, 13, 0));
        }
    }

    #[test]
    fn missing_ids_are_null() {
        let mut req = sample_request();
        let rec = &mut req.resource_logs[0].scope_logs[0].log_records[0];
        rec.trace_id.clear();
        rec.span_id = vec![0; 8];
        let mut out = LogBatchBuilder::new();
        Decoder::new().decode(&req.encode_to_vec(), &mut out);
        let (batch, _) = out.finish();
        assert!(batch.column_by_name(col::TRACE_ID).unwrap().is_null(0));
        assert!(batch.column_by_name(col::SPAN_ID).unwrap().is_null(0));
        assert!(batch.column_by_name(col::TRACE_ID).unwrap().is_valid(1));
    }

    #[test]
    fn encoder_output_matches_prost() {
        let mut rec = Vec::new();
        enc::record_start(
            &mut rec,
            &enc::Record {
                time_unix_nano: 42,
                observed_time_unix_nano: 43,
                severity_number: 17,
                severity_text: b"ERROR",
                body: b"boom",
                flags: 1,
                trace_id: &[7; 16],
                span_id: &[9; 8],
            },
        );
        enc::key_value(&mut rec, 6, b"k", b"v");
        let got = LogRecord::decode(rec.as_slice()).unwrap();
        assert_eq!(got.time_unix_nano, 42);
        assert_eq!(got.observed_time_unix_nano, 43);
        assert_eq!(got.severity_number, 17);
        assert_eq!(got.severity_text, "ERROR");
        assert_eq!(got.body, s("boom"));
        assert_eq!(got.flags, 1);
        assert_eq!(got.trace_id, vec![7; 16]);
        assert_eq!(got.span_id, vec![9; 8]);
        assert_eq!(got.attributes, vec![kv("k", any_value::Value::StringValue("v".into()))]);
    }
}
