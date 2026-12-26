//! OTLP metrics: the table of data points, its column buffers and its decoder.
//!
//! One row per data point of a metric of any kind, one column per OTLP
//! field, as the logs table has one row per log record and the traces table
//! one per span. The columns the tables share have the same names and
//! types: `timestamp` and `timestamp_ns`, here the time the point was
//! taken at, `service_name` and the resource and scope columns. A gauge's
//! or a sum's point has its value in `value_int` or `value_double`; a
//! histogram's, an exponential histogram's and a summary's have theirs in
//! the columns of their kind, and every other kind's columns are null or
//! empty in the row. A point's exemplars are a list of structs in its row.
//!
//! `ExportMetricsServiceRequest` is decoded as the logs request is, by
//! walking the protobuf bytes: see [`crate::otlp`]. Field numbers below are
//! from `opentelemetry/proto/metrics/v1/metrics.proto`.

use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, Int32Array, Int64Array, ListArray, PrimitiveArray, RecordBatch, StructArray, TimestampMicrosecondArray};
use arrow::buffer::{NullBuffer, ScalarBuffer};
use arrow::datatypes::{ArrowPrimitiveType, DataType, Field, Fields, Float64Type, Int32Type, Int64Type, Schema, SchemaRef, TimeUnit};

use crate::batch::{field, map_type, with_sources, BatchInfo, FixedCol, MapCol, MapTemplate, SaidCol, Saying, Shape, StrCol};
use crate::otlp::{load_template, now_ns, push_key_value, push_key_value_typed, set_utf8, Templates, TypedMaps};
use crate::pb::{PbResult, Reader, Value};
use crate::room::{Counted, Place, Room, COLUMN_BYTES};
use crate::spans::list_offsets;

/// Column names, in schema order.
pub mod col {
    pub use crate::batch::col::{
        RESOURCE_ATTRIBUTES, RESOURCE_ATTRIBUTES_TYPED, RESOURCE_SCHEMA_URL, SCOPE_ATTRIBUTES, SCOPE_ATTRIBUTES_TYPED, SCOPE_NAME, SCOPE_SCHEMA_URL, SCOPE_VERSION,
        SERVICE_NAME, SPAN_ID, TIMESTAMP, TIMESTAMP_NS, TRACE_ID,
    };
    pub const START_TIMESTAMP_NS: &str = "start_timestamp_ns";
    pub const METRIC_NAME: &str = "metric_name";
    pub const METRIC_DESCRIPTION: &str = "metric_description";
    pub const METRIC_UNIT: &str = "metric_unit";
    pub const METRIC_TYPE: &str = "metric_type";
    pub const AGGREGATION_TEMPORALITY: &str = "aggregation_temporality";
    pub const IS_MONOTONIC: &str = "is_monotonic";
    pub const POINT_ATTRIBUTES: &str = "point_attributes";
    /// The point's attributes sent as whole numbers, as decimals and as
    /// booleans ([`crate::batch::TYPED_ENDINGS`]): after the other columns
    /// of the table, in this order, and before the resource's and the
    /// scope's.
    pub const POINT_ATTRIBUTES_TYPED: [&str; 3] = ["point_attributes_int", "point_attributes_double", "point_attributes_bool"];
    pub const FLAGS: &str = "flags";
    pub const VALUE_INT: &str = "value_int";
    pub const VALUE_DOUBLE: &str = "value_double";
    pub const COUNT: &str = "count";
    pub const SUM: &str = "sum";
    pub const MIN: &str = "min";
    pub const MAX: &str = "max";
    pub const EXPLICIT_BOUNDS: &str = "explicit_bounds";
    pub const BUCKET_COUNTS: &str = "bucket_counts";
    pub const SCALE: &str = "scale";
    pub const ZERO_COUNT: &str = "zero_count";
    pub const ZERO_THRESHOLD: &str = "zero_threshold";
    pub const POSITIVE_OFFSET: &str = "positive_offset";
    pub const POSITIVE_COUNTS: &str = "positive_counts";
    pub const NEGATIVE_OFFSET: &str = "negative_offset";
    pub const NEGATIVE_COUNTS: &str = "negative_counts";
    pub const QUANTILES: &str = "quantiles";
    pub const QUANTILE_VALUES: &str = "quantile_values";
    pub const EXEMPLARS: &str = "exemplars";
    /// Fields of an exemplar.
    pub const TIME_NS: &str = "time_ns";
    pub const FILTERED_ATTRIBUTES: &str = "filtered_attributes";
}

/// Field ids of `timestamp` and `timestamp_ns`, as in the logs table.
pub const TIMESTAMP_FIELD_ID: i32 = 1;
pub const TIMESTAMP_NS_FIELD_ID: i32 = 2;
/// Field id of the metric's name, which the text index covers.
pub const METRIC_NAME_FIELD_ID: i32 = 4;
/// Field ids of the three maps of attributes.
pub const POINT_ATTRIBUTES_FIELD_ID: i32 = 10;
pub const RESOURCE_ATTRIBUTES_FIELD_ID: i32 = 49;
pub const SCOPE_ATTRIBUTES_FIELD_ID: i32 = 55;

/// What `metric_type` holds for each kind of metric.
pub const GAUGE: &str = "gauge";
pub const SUM: &str = "sum";
pub const HISTOGRAM: &str = "histogram";
pub const EXPONENTIAL_HISTOGRAM: &str = "exponential_histogram";
pub const SUMMARY: &str = "summary";

/// A list of numbers, each element with the id `element_id`.
fn numbers_type(element: DataType, element_id: i32) -> DataType {
    DataType::List(Arc::new(field("element", element, false, element_id)))
}

/// The metrics table schema. Field ids 1..=57, including the elements of
/// lists, the fields of an exemplar, and map keys and values, and 58..=84
/// the maps of typed attribute values: a point's own, its resource's and
/// its scope's.
pub fn metrics_schema() -> SchemaRef {
    use col::*;
    let exemplar = vec![
        field(TIME_NS, DataType::Int64, false, 39),
        field(VALUE_INT, DataType::Int64, true, 40),
        field(VALUE_DOUBLE, DataType::Float64, true, 41),
        field(TRACE_ID, DataType::FixedSizeBinary(16), true, 42),
        field(SPAN_ID, DataType::FixedSizeBinary(8), true, 43),
        field(FILTERED_ATTRIBUTES, map_type(45, 46), false, 44),
    ];
    let mut fields = vec![
        field(TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false, TIMESTAMP_FIELD_ID),
        field(TIMESTAMP_NS, DataType::Int64, false, TIMESTAMP_NS_FIELD_ID),
        field(START_TIMESTAMP_NS, DataType::Int64, false, 3),
        field(METRIC_NAME, DataType::Utf8, false, METRIC_NAME_FIELD_ID),
        field(METRIC_DESCRIPTION, DataType::Utf8, false, 5),
        field(METRIC_UNIT, DataType::Utf8, false, 6),
        field(METRIC_TYPE, DataType::Utf8, false, 7),
        field(AGGREGATION_TEMPORALITY, DataType::Int32, false, 8),
        field(IS_MONOTONIC, DataType::Boolean, false, 9),
        field(POINT_ATTRIBUTES, map_type(11, 12), false, POINT_ATTRIBUTES_FIELD_ID),
        field(FLAGS, DataType::Int32, false, 13),
        field(VALUE_INT, DataType::Int64, true, 14),
        field(VALUE_DOUBLE, DataType::Float64, true, 15),
        field(COUNT, DataType::Int64, true, 16),
        field(SUM, DataType::Float64, true, 17),
        field(MIN, DataType::Float64, true, 18),
        field(MAX, DataType::Float64, true, 19),
        field(EXPLICIT_BOUNDS, numbers_type(DataType::Float64, 21), false, 20),
        field(BUCKET_COUNTS, numbers_type(DataType::Int64, 23), false, 22),
        field(SCALE, DataType::Int32, true, 24),
        field(ZERO_COUNT, DataType::Int64, true, 25),
        field(ZERO_THRESHOLD, DataType::Float64, true, 26),
        field(POSITIVE_OFFSET, DataType::Int32, true, 27),
        field(POSITIVE_COUNTS, numbers_type(DataType::Int64, 29), false, 28),
        field(NEGATIVE_OFFSET, DataType::Int32, true, 30),
        field(NEGATIVE_COUNTS, numbers_type(DataType::Int64, 32), false, 31),
        field(QUANTILES, numbers_type(DataType::Float64, 34), false, 33),
        field(QUANTILE_VALUES, numbers_type(DataType::Float64, 36), false, 35),
        field(EXEMPLARS, DataType::List(Arc::new(field("element", DataType::Struct(Fields::from(exemplar)), false, 38))), false, 37),
        field(SERVICE_NAME, DataType::Utf8, false, 47),
        field(RESOURCE_SCHEMA_URL, DataType::Utf8, false, 48),
        field(RESOURCE_ATTRIBUTES, map_type(50, 51), false, RESOURCE_ATTRIBUTES_FIELD_ID),
        field(SCOPE_SCHEMA_URL, DataType::Utf8, false, 52),
        field(SCOPE_NAME, DataType::Utf8, false, 53),
        field(SCOPE_VERSION, DataType::Utf8, false, 54),
        field(SCOPE_ATTRIBUTES, map_type(56, 57), false, SCOPE_ATTRIBUTES_FIELD_ID),
    ];
    crate::batch::typed_fields(&mut fields, POINT_ATTRIBUTES_TYPED, 58);
    crate::batch::typed_fields(&mut fields, RESOURCE_ATTRIBUTES_TYPED, 67);
    crate::batch::typed_fields(&mut fields, SCOPE_ATTRIBUTES_TYPED, 76);
    Arc::new(Schema::new(fields))
}

fn map_entries(schema: &Schema, name: &str) -> Arc<Field> {
    match schema.field_with_name(name).expect("schema column").data_type() {
        DataType::Map(entries, _) => entries.clone(),
        _ => unreachable!("{name} is a map column"),
    }
}

fn list_element(schema: &Schema, name: &str) -> Arc<Field> {
    match schema.field_with_name(name).expect("schema column").data_type() {
        DataType::List(element) => element.clone(),
        _ => unreachable!("{name} is a list column"),
    }
}

/// A column of numbers that a row may be without.
pub struct OptCol<T: ArrowPrimitiveType> {
    values: Vec<T::Native>,
    valid: Vec<bool>,
    nulls: usize,
}

impl<T: ArrowPrimitiveType> Default for OptCol<T> {
    fn default() -> Self {
        OptCol { values: Vec::new(), valid: Vec::new(), nulls: 0 }
    }
}

impl<T: ArrowPrimitiveType> OptCol<T> {
    #[inline]
    pub fn push(&mut self, value: Option<T::Native>) {
        match value {
            Some(value) => {
                self.values.push(value);
                self.valid.push(true);
            }
            None => {
                self.values.push(T::Native::default());
                self.valid.push(false);
                self.nulls += 1;
            }
        }
    }

    fn finish(&mut self) -> PrimitiveArray<T> {
        let rows = self.values.len();
        let values = std::mem::replace(&mut self.values, Vec::with_capacity(rows + rows / 8));
        let valid = std::mem::replace(&mut self.valid, Vec::with_capacity(rows + rows / 8));
        let nulls = if self.nulls == 0 { None } else { Some(NullBuffer::from(valid)) };
        self.nulls = 0;
        PrimitiveArray::<T>::new(ScalarBuffer::from(values), nulls)
    }
}

/// A list of numbers in each row: the counts of a histogram's buckets.
pub struct ListCol<T: ArrowPrimitiveType> {
    offsets: Vec<i32>,
    values: Vec<T::Native>,
}

impl<T: ArrowPrimitiveType> Default for ListCol<T> {
    fn default() -> Self {
        ListCol { offsets: vec![0], values: Vec::new() }
    }
}

impl<T: ArrowPrimitiveType> ListCol<T> {
    #[inline]
    pub fn push(&mut self, value: T::Native) {
        self.values.push(value);
    }

    /// Close the row: the numbers pushed since the last call are its own.
    #[inline]
    pub fn end_row(&mut self) {
        self.offsets.push(self.values.len() as i32);
    }

    fn finish(&mut self, element: &Arc<Field>) -> ListArray {
        let held = self.values.len();
        let values = std::mem::replace(&mut self.values, Vec::with_capacity(held + held / 8));
        let values = PrimitiveArray::<T>::new(ScalarBuffer::from(values), None);
        ListArray::new(element.clone(), list_offsets(&mut self.offsets), Arc::new(values), None)
    }
}

/// What an exemplar takes beside its attributes: its time, its values, the
/// ids of its trace and its span and whether each is there, and its place
/// among the attributes.
const ENTRY: usize = 8 + 2 * 9 + 17 + 9 + 4;

/// The exemplars of points: a list of structs in each row.
pub struct ExemplarsCol {
    offsets: Vec<i32>,
    time_ns: Vec<i64>,
    value_int: OptCol<Int64Type>,
    value_double: OptCol<Float64Type>,
    trace_id: FixedCol<16>,
    span_id: FixedCol<8>,
    attrs: MapCol,
}

impl ExemplarsCol {
    fn new() -> Self {
        ExemplarsCol {
            offsets: vec![0],
            time_ns: Vec::new(),
            value_int: OptCol::default(),
            value_double: OptCol::default(),
            trace_id: FixedCol::default(),
            span_id: FixedCol::default(),
            attrs: MapCol::new(),
        }
    }

    /// Append one `Exemplar` to the row being read.
    #[inline]
    fn push(&mut self, exemplar: &[u8], scratch: &mut Vec<u8>) {
        let mut time = 0u64;
        let (mut as_int, mut as_double): (Option<i64>, Option<f64>) = (None, None);
        let (mut trace_id, mut span_id): (&[u8], &[u8]) = (&[], &[]);
        let mut r = Reader::new(exemplar);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (2, Value::Fixed64(t)) => time = t,
                (3, Value::Fixed64(x)) => as_double = Some(f64::from_bits(x)),
                (4, Value::Bytes(b)) => span_id = b,
                (5, Value::Bytes(b)) => trace_id = b,
                (6, Value::Fixed64(x)) => as_int = Some(x as i64),
                (7, Value::Bytes(kv)) => push_key_value(&mut self.attrs, kv, scratch),
                _ => {}
            }
        }
        self.attrs.end_row();
        self.time_ns.push(time as i64);
        self.value_int.push(as_int);
        self.value_double.push(as_double);
        self.trace_id.push(trace_id);
        self.span_id.push(span_id);
    }

    /// Close the row: the exemplars pushed since the last call are its own.
    #[inline]
    fn end_row(&mut self) {
        self.offsets.push(self.time_ns.len() as i32);
    }

    fn finish(&mut self, element: &Arc<Field>) -> ListArray {
        let DataType::Struct(fields) = element.data_type() else { unreachable!("exemplars are a list of structs") };
        let entries = match fields.find(col::FILTERED_ATTRIBUTES).expect("attributes of an exemplar").1.data_type() {
            DataType::Map(entries, _) => entries.clone(),
            _ => unreachable!("attributes are a map"),
        };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(std::mem::take(&mut self.time_ns))),
            Arc::new(self.value_int.finish()),
            Arc::new(self.value_double.finish()),
            Arc::new(self.trace_id.finish()),
            Arc::new(self.span_id.finish()),
            Arc::new(self.attrs.finish(&entries)),
        ];
        let values = StructArray::new(fields.clone(), columns, None);
        ListArray::new(element.clone(), list_offsets(&mut self.offsets), Arc::new(values), None)
    }
}

/// Decoded data points, one buffer per column.
pub struct PointBatchBuilder {
    schema: SchemaRef,
    pub ts_ns: Vec<i64>,
    pub start_ns: Vec<i64>,
    pub name: StrCol,
    pub description: SaidCol,
    pub unit: SaidCol,
    pub kind: SaidCol,
    pub temporality: Vec<i32>,
    pub monotonic: Vec<bool>,
    pub point_attrs: MapCol,
    pub flags: Vec<i32>,
    pub value_int: OptCol<Int64Type>,
    pub value_double: OptCol<Float64Type>,
    pub count: OptCol<Int64Type>,
    pub sum: OptCol<Float64Type>,
    pub min: OptCol<Float64Type>,
    pub max: OptCol<Float64Type>,
    pub bounds: ListCol<Float64Type>,
    pub bucket_counts: ListCol<Int64Type>,
    pub scale: OptCol<Int32Type>,
    pub zero_count: OptCol<Int64Type>,
    pub zero_threshold: OptCol<Float64Type>,
    pub positive_offset: OptCol<Int32Type>,
    pub positive_counts: ListCol<Int64Type>,
    pub negative_offset: OptCol<Int32Type>,
    pub negative_counts: ListCol<Int64Type>,
    pub quantiles: ListCol<Float64Type>,
    pub quantile_values: ListCol<Float64Type>,
    pub exemplars: ExemplarsCol,
    pub service: SaidCol,
    pub res_schema_url: SaidCol,
    pub res_attrs: MapCol,
    pub scope_schema_url: SaidCol,
    pub scope_name: SaidCol,
    pub scope_version: SaidCol,
    pub scope_attrs: MapCol,
    /// The attributes sent as numbers and booleans
    /// ([`crate::batch::TYPED_ENDINGS`]): the point's own, its resource's
    /// and its scope's.
    pub point_typed: TypedMaps,
    pub res_typed: TypedMaps,
    pub scope_typed: TypedMaps,
    /// Encoded OTLP bytes decoded into this batch.
    pub raw_bytes: usize,
    sorted: bool,
    last_ts: i64,
}

impl Default for PointBatchBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl PointBatchBuilder {
    pub fn new() -> Self {
        PointBatchBuilder {
            schema: metrics_schema(),
            ts_ns: Vec::new(),
            start_ns: Vec::new(),
            name: StrCol::default(),
            description: SaidCol::default(),
            unit: SaidCol::default(),
            kind: SaidCol::default(),
            temporality: Vec::new(),
            monotonic: Vec::new(),
            point_attrs: MapCol::new(),
            flags: Vec::new(),
            value_int: OptCol::default(),
            value_double: OptCol::default(),
            count: OptCol::default(),
            sum: OptCol::default(),
            min: OptCol::default(),
            max: OptCol::default(),
            bounds: ListCol::default(),
            bucket_counts: ListCol::default(),
            scale: OptCol::default(),
            zero_count: OptCol::default(),
            zero_threshold: OptCol::default(),
            positive_offset: OptCol::default(),
            positive_counts: ListCol::default(),
            negative_offset: OptCol::default(),
            negative_counts: ListCol::default(),
            quantiles: ListCol::default(),
            quantile_values: ListCol::default(),
            exemplars: ExemplarsCol::new(),
            service: SaidCol::default(),
            res_schema_url: SaidCol::default(),
            res_attrs: MapCol::new(),
            scope_schema_url: SaidCol::default(),
            scope_name: SaidCol::default(),
            scope_version: SaidCol::default(),
            scope_attrs: MapCol::new(),
            point_typed: TypedMaps::default(),
            res_typed: TypedMaps::default(),
            scope_typed: TypedMaps::default(),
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
        self.name.data_len()
            + self.said().map(SaidCol::data_len).iter().sum::<usize>()
            + [&self.res_attrs, &self.scope_attrs, &self.point_attrs, &self.exemplars.attrs].map(MapCol::bytes).iter().sum::<usize>()
            + [&self.point_typed, &self.res_typed, &self.scope_typed].map(TypedMaps::bytes).iter().sum::<usize>()
            + 8 * [&self.bucket_counts, &self.positive_counts, &self.negative_counts].map(|list| list.values.len()).iter().sum::<usize>()
            + 8 * [&self.bounds, &self.quantiles, &self.quantile_values].map(|list| list.values.len()).iter().sum::<usize>()
            + ENTRY * self.exemplars.time_ns.len()
    }

    /// The columns of what a request says once for many rows.
    fn said(&self) -> [&SaidCol; 8] {
        [&self.description, &self.unit, &self.kind, &self.service, &self.res_schema_url, &self.scope_schema_url, &self.scope_name, &self.scope_version]
    }

    /// See [`MapCol::beside`].
    pub(crate) fn beside(&self) -> usize {
        self.said().map(SaidCol::beside).iter().sum::<usize>() + [&self.res_attrs, &self.scope_attrs, &self.point_attrs, &self.exemplars.attrs].map(MapCol::beside).iter().sum::<usize>() + [&self.point_typed, &self.res_typed, &self.scope_typed].map(TypedMaps::beside).iter().sum::<usize>()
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
        [&mut self.description, &mut self.unit, &mut self.kind, &mut self.service, &mut self.res_schema_url, &mut self.scope_schema_url, &mut self.scope_name, &mut self.scope_version].into_iter().for_each(SaidCol::keep_once);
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
        let start_ns = std::mem::replace(&mut self.start_ns, Vec::with_capacity(hint));
        let monotonic = std::mem::replace(&mut self.monotonic, Vec::with_capacity(hint));
        let ts_us: Vec<i64> = ts_ns.iter().map(|v| v.div_euclid(1000)).collect();

        let schema = self.schema.clone();
        let element = |name: &str| list_element(&schema, name);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMicrosecondArray::from(ts_us).with_timezone("UTC")),
            Arc::new(Int64Array::from(ts_ns)),
            Arc::new(Int64Array::from(start_ns)),
            Arc::new(self.name.finish()),
            self.description.finish(),
            self.unit.finish(),
            self.kind.finish(),
            Arc::new(numbers(&mut self.temporality)),
            Arc::new(BooleanArray::from(monotonic)),
            Arc::new(self.point_attrs.finish(&map_entries(&schema, col::POINT_ATTRIBUTES))),
            Arc::new(numbers(&mut self.flags)),
            Arc::new(self.value_int.finish()),
            Arc::new(self.value_double.finish()),
            Arc::new(self.count.finish()),
            Arc::new(self.sum.finish()),
            Arc::new(self.min.finish()),
            Arc::new(self.max.finish()),
            Arc::new(self.bounds.finish(&element(col::EXPLICIT_BOUNDS))),
            Arc::new(self.bucket_counts.finish(&element(col::BUCKET_COUNTS))),
            Arc::new(self.scale.finish()),
            Arc::new(self.zero_count.finish()),
            Arc::new(self.zero_threshold.finish()),
            Arc::new(self.positive_offset.finish()),
            Arc::new(self.positive_counts.finish(&element(col::POSITIVE_COUNTS))),
            Arc::new(self.negative_offset.finish()),
            Arc::new(self.negative_counts.finish(&element(col::NEGATIVE_COUNTS))),
            Arc::new(self.quantiles.finish(&element(col::QUANTILES))),
            Arc::new(self.quantile_values.finish(&element(col::QUANTILE_VALUES))),
            Arc::new(self.exemplars.finish(&element(col::EXEMPLARS))),
            self.service.finish(),
            self.res_schema_url.finish(),
            Arc::new(self.res_attrs.finish(&map_entries(&schema, col::RESOURCE_ATTRIBUTES))),
            self.scope_schema_url.finish(),
            self.scope_name.finish(),
            self.scope_version.finish(),
            Arc::new(self.scope_attrs.finish(&map_entries(&schema, col::SCOPE_ATTRIBUTES))),
        ];
        let (mut columns, mut absent) = (columns, Vec::new());
        self.point_typed.finish(rows, col::POINT_ATTRIBUTES_TYPED, col::POINT_ATTRIBUTES_TYPED.map(|name| map_entries(&schema, name)), &mut columns, &mut absent);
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

/// Check the request's framing down to each data point, and count the
/// points and what stands around them: what [`crate::otlp::count_records`]
/// does for logs. A metric holds its points in whichever of its five kinds
/// it is.
pub fn count_points(payload: &[u8]) -> PbResult<Counted> {
    let mut counted = Counted::default();
    let mut req = Reader::new(payload);
    while let Some((f, v)) = req.next()? {
        let (1, Value::Bytes(resource_metrics)) = (f, v) else { continue };
        let (before, mut around) = (counted.rows, 0);
        let mut rm = Reader::new(resource_metrics);
        while let Some((f, v)) = rm.next()? {
            let Value::Bytes(scope_metrics) = v else { continue };
            if f != 2 {
                around += scope_metrics.len();
                continue;
            }
            let (before, mut around) = (counted.rows, 0);
            let mut sm = Reader::new(scope_metrics);
            while let Some((f, v)) = sm.next()? {
                let Value::Bytes(metric) = v else { continue };
                if f != 2 {
                    around += metric.len();
                    continue;
                }
                let (before, mut around) = (counted.rows, 0);
                let mut m = Reader::new(metric);
                while let Some((f, v)) = m.next()? {
                    let Value::Bytes(data) = v else { continue };
                    if Kind::of(f).is_none() {
                        around += data.len();
                        continue;
                    }
                    let mut d = Reader::new(data);
                    while let Some((f, v)) = d.next()? {
                        if let (1, Value::Bytes(point)) = (f, v) {
                            counted.row(point);
                        }
                    }
                }
                counted.under(counted.rows - before, around);
            }
            counted.under(counted.rows - before, around);
        }
        counted.under(counted.rows - before, around);
    }
    Ok(counted)
}

/// The points of [`count_points`].
pub fn count_data_points(payload: &[u8]) -> PbResult<u64> {
    count_points(payload).map(|counted| counted.rows)
}

/// The kind of a metric: which field of `Metric` holds its points.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Gauge,
    Sum,
    Histogram,
    ExponentialHistogram,
    Summary,
}

impl Kind {
    fn of(field: u32) -> Option<Kind> {
        Some(match field {
            5 => Kind::Gauge,
            7 => Kind::Sum,
            9 => Kind::Histogram,
            10 => Kind::ExponentialHistogram,
            11 => Kind::Summary,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Kind::Gauge => GAUGE,
            Kind::Sum => SUM,
            Kind::Histogram => HISTOGRAM,
            Kind::ExponentialHistogram => EXPONENTIAL_HISTOGRAM,
            Kind::Summary => SUMMARY,
        }
    }
}

/// What one point holds besides its attributes, its lists and its
/// exemplars, which go to their columns as they are read.
#[derive(Default)]
struct Point {
    start: u64,
    time: u64,
    flags: u64,
    value_int: Option<i64>,
    value_double: Option<f64>,
    count: Option<i64>,
    sum: Option<f64>,
    min: Option<f64>,
    max: Option<f64>,
    scale: Option<i32>,
    zero_count: Option<i64>,
    zero_threshold: Option<f64>,
    positive_offset: Option<i32>,
    negative_offset: Option<i32>,
}

/// A `sint32` from its varint.
#[inline]
fn zigzag(n: u64) -> i32 {
    ((n >> 1) as i64 ^ -((n & 1) as i64)) as i32
}

/// Each of a packed field's varints.
fn varints(mut bytes: &[u8], mut each: impl FnMut(u64)) {
    while !bytes.is_empty() {
        let (mut value, mut shift, mut read) = (0u64, 0u32, 0usize);
        loop {
            let Some(&byte) = bytes.get(read) else { return };
            read += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift >= 64 {
                return;
            }
        }
        each(value);
        bytes = &bytes[read..];
    }
}

/// Each of a packed field's 64-bit numbers.
#[inline]
fn fixed64s(bytes: &[u8], mut each: impl FnMut(u64)) {
    for chunk in bytes.chunks_exact(8) {
        each(u64::from_le_bytes(chunk.try_into().expect("eight bytes")));
    }
}

/// The offset and the counts of an exponential histogram's `Buckets`.
fn buckets(message: &[u8], counts: &mut ListCol<Int64Type>) -> i32 {
    let mut offset = 0;
    let mut r = Reader::new(message);
    while let Some((f, v)) = r.next_or_end() {
        match (f, v) {
            (1, Value::Varint(n)) => offset = zigzag(n),
            (2, Value::Bytes(packed)) => varints(packed, |n| counts.push(n as i64)),
            (2, Value::Varint(n)) => counts.push(n as i64),
            _ => {}
        }
    }
    offset
}

/// Reusable decode state. One per worker thread.
#[derive(Default)]
pub struct PointDecoder {
    res: Templates,
    scope: MapTemplate,
    service: Saying,
    res_schema_url: Saying,
    scope_schema_url: Saying,
    scope_name: Saying,
    scope_version: Saying,
    name: Vec<u8>,
    description: Saying,
    unit: Saying,
    scratch: Vec<u8>,
}

impl PointDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Decode one `ExportMetricsServiceRequest` into `out`. Returns the
    /// number of rows appended.
    ///
    /// Decoding is lenient, as it is for logs: the accept path has checked
    /// the framing down to each point, and anything malformed inside a point
    /// ends that field early. Every point appends exactly one value per
    /// column.
    pub fn decode(&mut self, payload: &[u8], out: &mut PointBatchBuilder) -> usize {
        let mut room = Room::new(Shape::Metrics, Place::default(), COLUMN_BYTES);
        let rows = self.decode_from(payload, &mut room, out);
        assert!(!room.full(), "a request with more rows than there was room for beside those before it");
        rows
    }

    /// The same of the rows of the request there is `room` for.
    pub(crate) fn decode_from(&mut self, payload: &[u8], room: &mut Room, out: &mut PointBatchBuilder) -> usize {
        let (before, first) = (out.rows(), room.first());
        let now = now_ns();
        let (mut req, mut at) = room.from(0, payload);
        while let Some((f, v)) = req.next_or_end() {
            if let (1, Value::Bytes(resource_metrics)) = (f, v) {
                self.resource_metrics(resource_metrics, now, room, out);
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

    fn resource_metrics(&mut self, rm: &[u8], now: i64, room: &mut Room, out: &mut PointBatchBuilder) {
        // The resource normally precedes the scopes, but field order is not
        // guaranteed on the wire, so find it first.
        let mut resource: &[u8] = &[];
        let mut schema_url: &[u8] = &[];
        let mut r = Reader::new(rm);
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

        let (mut r, mut at) = room.from(1, rm);
        while let Some((f, v)) = r.next_or_end() {
            if let (2, Value::Bytes(scope_metrics)) = (f, v) {
                self.scope_metrics(scope_metrics, now, room, out);
                if room.full() {
                    room.left(1, at);
                    break;
                }
            }
            at = r.position();
        }
    }

    fn scope_metrics(&mut self, sm: &[u8], now: i64, room: &mut Room, out: &mut PointBatchBuilder) {
        let mut scope: &[u8] = &[];
        let mut schema_url: &[u8] = &[];
        let mut r = Reader::new(sm);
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

        let (mut r, mut at) = room.from(2, sm);
        while let Some((f, v)) = r.next_or_end() {
            if let (2, Value::Bytes(metric)) = (f, v) {
                self.metric(metric, now, room, out);
                if room.full() {
                    room.left(2, at);
                    break;
                }
            }
            at = r.position();
        }
    }

    fn metric(&mut self, metric: &[u8], now: i64, room: &mut Room, out: &mut PointBatchBuilder) {
        // The name follows the points on no wire seen yet, but may.
        let (mut name, mut description, mut unit): (&[u8], &[u8], &[u8]) = (&[], &[], &[]);
        let mut r = Reader::new(metric);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(b)) => name = b,
                (2, Value::Bytes(b)) => description = b,
                (3, Value::Bytes(b)) => unit = b,
                _ => {}
            }
        }
        room.under(2, name.len() + description.len() + unit.len());
        set_utf8(&mut self.name, name);
        self.description.set(description);
        self.unit.set(unit);

        let (mut r, mut at) = room.from(3, metric);
        while let Some((f, v)) = r.next_or_end() {
            if let (Some(kind), Value::Bytes(data)) = (Kind::of(f), v) {
                self.points(data, kind, now, room, out);
                if room.full() {
                    room.left(3, at);
                    break;
                }
            }
            at = r.position();
        }
    }

    /// The points of one metric: `data` is its `Gauge`, `Sum`, `Histogram`,
    /// `ExponentialHistogram` or `Summary`.
    fn points(&mut self, data: &[u8], kind: Kind, now: i64, room: &mut Room, out: &mut PointBatchBuilder) {
        // How the points add up is said once for all of them, after them.
        let (mut temporality, mut monotonic) = (0u64, false);
        let mut r = Reader::new(data);
        while let Some((f, v)) = r.next_or_end() {
            match (kind, f, v) {
                (Kind::Sum | Kind::Histogram | Kind::ExponentialHistogram, 2, Value::Varint(n)) => temporality = n,
                (Kind::Sum, 3, Value::Varint(n)) => monotonic = n != 0,
                _ => {}
            }
        }
        let (mut r, mut at) = room.from(4, data);
        while let Some((f, v)) = r.next_or_end() {
            let (1, Value::Bytes(point)) = (f, v) else {
                at = r.position();
                continue;
            };
            if !room.takes(point, || (out.rows(), out.bytes())) {
                return room.left(4, at);
            }
            at = r.position();
            let p = match kind {
                Kind::Gauge | Kind::Sum => self.number(point, out),
                Kind::Histogram => self.histogram(point, out),
                Kind::ExponentialHistogram => self.exponential(point, out),
                Kind::Summary => self.summary(point, out),
            };
            // A point is placed in time by when it was taken: without that,
            // by when its series started.
            let ts = if p.time != 0 {
                p.time as i64
            } else if p.start != 0 {
                p.start as i64
            } else {
                now
            };
            out.push_timestamp(ts);
            out.start_ns.push(p.start as i64);
            out.name.push_valid(&self.name);
            out.description.say(&self.description);
            out.unit.say(&self.unit);
            out.kind.push_valid(kind.name().as_bytes());
            out.temporality.push(temporality as i32);
            out.monotonic.push(monotonic);
            out.point_attrs.end_row();
            out.point_typed.end_row();
            out.flags.push(p.flags as i32);
            out.value_int.push(p.value_int);
            out.value_double.push(p.value_double);
            out.count.push(p.count);
            out.sum.push(p.sum);
            out.min.push(p.min);
            out.max.push(p.max);
            out.bounds.end_row();
            out.bucket_counts.end_row();
            out.scale.push(p.scale);
            out.zero_count.push(p.zero_count);
            out.zero_threshold.push(p.zero_threshold);
            out.positive_offset.push(p.positive_offset);
            out.positive_counts.end_row();
            out.negative_offset.push(p.negative_offset);
            out.negative_counts.end_row();
            out.quantiles.end_row();
            out.quantile_values.end_row();
            out.exemplars.end_row();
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
        }
    }

    /// A `NumberDataPoint`: a gauge's or a sum's.
    #[inline]
    fn number(&mut self, point: &[u8], out: &mut PointBatchBuilder) -> Point {
        let mut p = Point::default();
        let mut r = Reader::new(point);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (2, Value::Fixed64(t)) => p.start = t,
                (3, Value::Fixed64(t)) => p.time = t,
                (4, Value::Fixed64(x)) => p.value_double = Some(f64::from_bits(x)),
                (5, Value::Bytes(exemplar)) => out.exemplars.push(exemplar, &mut self.scratch),
                (6, Value::Fixed64(x)) => p.value_int = Some(x as i64),
                (7, Value::Bytes(kv)) => push_key_value_typed(&mut out.point_attrs, &mut out.point_typed, kv, &mut self.scratch),
                (8, Value::Varint(n)) => p.flags = n,
                _ => {}
            }
        }
        p
    }

    /// A `HistogramDataPoint`.
    #[inline]
    fn histogram(&mut self, point: &[u8], out: &mut PointBatchBuilder) -> Point {
        let mut p = Point { count: Some(0), ..Default::default() };
        let mut r = Reader::new(point);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (2, Value::Fixed64(t)) => p.start = t,
                (3, Value::Fixed64(t)) => p.time = t,
                (4, Value::Fixed64(n)) => p.count = Some(n as i64),
                (5, Value::Fixed64(x)) => p.sum = Some(f64::from_bits(x)),
                (6, Value::Bytes(packed)) => fixed64s(packed, |n| out.bucket_counts.push(n as i64)),
                (6, Value::Fixed64(n)) => out.bucket_counts.push(n as i64),
                (7, Value::Bytes(packed)) => fixed64s(packed, |x| out.bounds.push(f64::from_bits(x))),
                (7, Value::Fixed64(x)) => out.bounds.push(f64::from_bits(x)),
                (8, Value::Bytes(exemplar)) => out.exemplars.push(exemplar, &mut self.scratch),
                (9, Value::Bytes(kv)) => push_key_value_typed(&mut out.point_attrs, &mut out.point_typed, kv, &mut self.scratch),
                (10, Value::Varint(n)) => p.flags = n,
                (11, Value::Fixed64(x)) => p.min = Some(f64::from_bits(x)),
                (12, Value::Fixed64(x)) => p.max = Some(f64::from_bits(x)),
                _ => {}
            }
        }
        p
    }

    /// An `ExponentialHistogramDataPoint`.
    #[inline]
    fn exponential(&mut self, point: &[u8], out: &mut PointBatchBuilder) -> Point {
        let mut p = Point { count: Some(0), scale: Some(0), zero_count: Some(0), zero_threshold: Some(0.0), positive_offset: Some(0), negative_offset: Some(0), ..Default::default() };
        let mut r = Reader::new(point);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (1, Value::Bytes(kv)) => push_key_value_typed(&mut out.point_attrs, &mut out.point_typed, kv, &mut self.scratch),
                (2, Value::Fixed64(t)) => p.start = t,
                (3, Value::Fixed64(t)) => p.time = t,
                (4, Value::Fixed64(n)) => p.count = Some(n as i64),
                (5, Value::Fixed64(x)) => p.sum = Some(f64::from_bits(x)),
                (6, Value::Varint(n)) => p.scale = Some(zigzag(n)),
                (7, Value::Fixed64(n)) => p.zero_count = Some(n as i64),
                (8, Value::Bytes(positive)) => p.positive_offset = Some(buckets(positive, &mut out.positive_counts)),
                (9, Value::Bytes(negative)) => p.negative_offset = Some(buckets(negative, &mut out.negative_counts)),
                (10, Value::Varint(n)) => p.flags = n,
                (11, Value::Bytes(exemplar)) => out.exemplars.push(exemplar, &mut self.scratch),
                (12, Value::Fixed64(x)) => p.min = Some(f64::from_bits(x)),
                (13, Value::Fixed64(x)) => p.max = Some(f64::from_bits(x)),
                (14, Value::Fixed64(x)) => p.zero_threshold = Some(f64::from_bits(x)),
                _ => {}
            }
        }
        p
    }

    /// A `SummaryDataPoint`.
    #[inline]
    fn summary(&mut self, point: &[u8], out: &mut PointBatchBuilder) -> Point {
        let mut p = Point { count: Some(0), sum: Some(0.0), ..Default::default() };
        let mut r = Reader::new(point);
        while let Some((f, v)) = r.next_or_end() {
            match (f, v) {
                (2, Value::Fixed64(t)) => p.start = t,
                (3, Value::Fixed64(t)) => p.time = t,
                (4, Value::Fixed64(n)) => p.count = Some(n as i64),
                (5, Value::Fixed64(x)) => p.sum = Some(f64::from_bits(x)),
                (6, Value::Bytes(at)) => {
                    let (mut quantile, mut value) = (0u64, 0u64);
                    let mut r = Reader::new(at);
                    while let Some((f, v)) = r.next_or_end() {
                        match (f, v) {
                            (1, Value::Fixed64(x)) => quantile = x,
                            (2, Value::Fixed64(x)) => value = x,
                            _ => {}
                        }
                    }
                    out.quantiles.push(f64::from_bits(quantile));
                    out.quantile_values.push(f64::from_bits(value));
                }
                (7, Value::Bytes(kv)) => push_key_value_typed(&mut out.point_attrs, &mut out.point_typed, kv, &mut self.scratch),
                (8, Value::Varint(n)) => p.flags = n,
                _ => {}
            }
        }
        p
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, AsArray};
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, InstrumentationScope, KeyValue};
    use opentelemetry_proto::tonic::metrics::v1::{
        exemplar, exponential_histogram_data_point::Buckets, metric::Data, number_data_point, summary_data_point::ValueAtQuantile, Exemplar, ExponentialHistogram,
        ExponentialHistogramDataPoint, Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, Summary, SummaryDataPoint,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use prost::Message;

    fn kv(key: &str, value: &str) -> KeyValue {
        KeyValue { key: key.into(), value: Some(AnyValue { value: Some(any_value::Value::StringValue(value.into())) }), ..Default::default() }
    }

    fn metric(name: &str, unit: &str, data: Data) -> Metric {
        Metric { name: name.into(), description: format!("what {name} is"), unit: unit.into(), data: Some(data), ..Default::default() }
    }

    fn sample_request() -> ExportMetricsServiceRequest {
        let gauge = Gauge {
            data_points: vec![
                NumberDataPoint { attributes: vec![kv("state", "used")], time_unix_nano: 5_000, value: Some(number_data_point::Value::AsInt(712)), ..Default::default() },
                NumberDataPoint { attributes: vec![kv("state", "free")], time_unix_nano: 5_000, value: Some(number_data_point::Value::AsDouble(0.25)), flags: 1, ..Default::default() },
            ],
        };
        let sum = Sum {
            data_points: vec![NumberDataPoint {
                attributes: vec![kv("order.type", "express")],
                start_time_unix_nano: 1_000,
                time_unix_nano: 6_000,
                value: Some(number_data_point::Value::AsInt(41)),
                exemplars: vec![Exemplar {
                    filtered_attributes: vec![kv("user", "u-9")],
                    time_unix_nano: 5_900,
                    span_id: vec![2; 8],
                    trace_id: vec![3; 16],
                    value: Some(exemplar::Value::AsInt(1)),
                }],
                ..Default::default()
            }],
            aggregation_temporality: 2,
            is_monotonic: true,
        };
        let histogram = Histogram {
            data_points: vec![HistogramDataPoint {
                attributes: vec![kv("http.route", "/cart"), kv("http.request.method", "GET")],
                start_time_unix_nano: 1_000,
                time_unix_nano: 7_000,
                count: 9,
                sum: Some(1.75),
                bucket_counts: vec![1, 5, 3],
                explicit_bounds: vec![0.1, 0.5],
                min: Some(0.01),
                max: Some(0.9),
                exemplars: vec![Exemplar { time_unix_nano: 6_500, value: Some(exemplar::Value::AsDouble(0.9)), ..Default::default() }],
                ..Default::default()
            }],
            aggregation_temporality: 1,
        };
        let exponential = ExponentialHistogram {
            data_points: vec![ExponentialHistogramDataPoint {
                attributes: vec![kv("rpc.method", "Charge")],
                start_time_unix_nano: 1_000,
                time_unix_nano: 8_000,
                count: 12,
                sum: Some(30.5),
                scale: -2,
                zero_count: 1,
                positive: Some(Buckets { offset: -3, bucket_counts: vec![4, 0, 300] }),
                negative: Some(Buckets { offset: 5, bucket_counts: vec![7] }),
                zero_threshold: 0.001,
                ..Default::default()
            }],
            aggregation_temporality: 2,
        };
        let summary = Summary {
            data_points: vec![SummaryDataPoint {
                attributes: vec![kv("gc", "young")],
                // No time of its own: it is placed by when its series started.
                start_time_unix_nano: 4_000,
                count: 3,
                sum: 0.6,
                quantile_values: vec![ValueAtQuantile { quantile: 0.5, value: 0.1 }, ValueAtQuantile { quantile: 0.99, value: 0.4 }],
                ..Default::default()
            }],
        };
        let scope = |name: &str, metrics: Vec<Metric>| ScopeMetrics {
            scope: Some(InstrumentationScope { name: name.into(), version: "1.2".into(), attributes: vec![kv("lib", "x")], ..Default::default() }),
            metrics,
            schema_url: "https://opentelemetry.io/schemas/1.34.0".into(),
        };
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource { attributes: vec![kv("service.name", "checkout"), kv("host.name", "h-1")], ..Default::default() }),
                scope_metrics: vec![
                    scope("runtime", vec![metric("system.memory.usage", "By", Data::Gauge(gauge)), metric("app.orders", "{order}", Data::Sum(sum))]),
                    scope(
                        "http",
                        vec![
                            metric("http.server.request.duration", "s", Data::Histogram(histogram)),
                            metric("rpc.server.duration", "ms", Data::ExponentialHistogram(exponential)),
                            metric("gc.pause", "s", Data::Summary(summary)),
                        ],
                    ),
                ],
                schema_url: "https://opentelemetry.io/schemas/1.30.0".into(),
            }],
        }
    }

    fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Vec<&'a str> {
        batch.column_by_name(name).unwrap().as_string::<i32>().iter().map(|v| v.unwrap()).collect()
    }

    fn longs(batch: &RecordBatch, name: &str) -> Vec<Option<i64>> {
        batch.column_by_name(name).unwrap().as_primitive::<Int64Type>().iter().collect()
    }

    fn ints(batch: &RecordBatch, name: &str) -> Vec<Option<i32>> {
        batch.column_by_name(name).unwrap().as_primitive::<Int32Type>().iter().collect()
    }

    fn doubles(batch: &RecordBatch, name: &str) -> Vec<Option<f64>> {
        batch.column_by_name(name).unwrap().as_primitive::<Float64Type>().iter().collect()
    }

    fn long_lists(batch: &RecordBatch, name: &str) -> Vec<Vec<i64>> {
        let list = batch.column_by_name(name).unwrap().as_list::<i32>();
        (0..list.len()).map(|i| list.value(i).as_primitive::<Int64Type>().values().to_vec()).collect()
    }

    fn double_lists(batch: &RecordBatch, name: &str) -> Vec<Vec<f64>> {
        let list = batch.column_by_name(name).unwrap().as_list::<i32>();
        (0..list.len()).map(|i| list.value(i).as_primitive::<Float64Type>().values().to_vec()).collect()
    }

    fn entries(batch: &RecordBatch, name: &str, row: usize) -> Vec<(String, String)> {
        let map = batch.column_by_name(name).unwrap().as_map();
        let row = map.value(row);
        let (keys, values) = (row.column(0).as_string::<i32>(), row.column(1).as_string::<i32>());
        (0..row.len()).map(|i| (keys.value(i).to_string(), values.value(i).to_string())).collect()
    }

    #[test]
    fn every_kind_of_point_is_a_row_with_its_own_columns() {
        let payload = sample_request().encode_to_vec();
        assert_eq!(count_data_points(&payload).unwrap(), 6);
        let (mut decoder, mut builder) = (PointDecoder::new(), PointBatchBuilder::new());
        assert_eq!(decoder.decode(&payload, &mut builder), 6);
        let (batch, info) = builder.finish();
        let batch = crate::batch::with_typed(&batch, &metrics_schema()).unwrap();
        assert_eq!(crate::parquet_out::plain_schema(&batch.schema()), metrics_schema());
        assert_eq!((info.rows, info.min_ts_ns, info.max_ts_ns, info.sorted), (6, 4_000, 8_000, false));

        assert_eq!(strings(&batch, col::METRIC_TYPE), [GAUGE, GAUGE, SUM, HISTOGRAM, EXPONENTIAL_HISTOGRAM, SUMMARY]);
        assert_eq!(
            strings(&batch, col::METRIC_NAME),
            ["system.memory.usage", "system.memory.usage", "app.orders", "http.server.request.duration", "rpc.server.duration", "gc.pause"]
        );
        assert_eq!(strings(&batch, col::METRIC_UNIT), ["By", "By", "{order}", "s", "ms", "s"]);
        assert_eq!(strings(&batch, col::METRIC_DESCRIPTION)[2], "what app.orders is");
        assert_eq!(longs(&batch, col::TIMESTAMP_NS), [5_000, 5_000, 6_000, 7_000, 8_000, 4_000].map(Some));
        assert_eq!(longs(&batch, col::START_TIMESTAMP_NS), [0, 0, 1_000, 1_000, 1_000, 4_000].map(Some));
        assert_eq!(ints(&batch, col::AGGREGATION_TEMPORALITY), [0, 0, 2, 1, 2, 0].map(Some));
        let monotonic = batch.column_by_name(col::IS_MONOTONIC).unwrap().as_boolean();
        assert_eq!(monotonic.iter().map(|v| v.unwrap()).collect::<Vec<_>>(), [false, false, true, false, false, false]);
        assert_eq!(ints(&batch, col::FLAGS), [0, 1, 0, 0, 0, 0].map(Some));

        // A number is in the column of its type, and no other kind has one.
        assert_eq!(longs(&batch, col::VALUE_INT), [Some(712), None, Some(41), None, None, None]);
        assert_eq!(doubles(&batch, col::VALUE_DOUBLE), [None, Some(0.25), None, None, None, None]);
        assert_eq!(longs(&batch, col::COUNT), [None, None, None, Some(9), Some(12), Some(3)]);
        assert_eq!(doubles(&batch, col::SUM), [None, None, None, Some(1.75), Some(30.5), Some(0.6)]);
        assert_eq!(doubles(&batch, col::MIN), [None, None, None, Some(0.01), None, None]);
        assert_eq!(doubles(&batch, col::MAX), [None, None, None, Some(0.9), None, None]);
        assert_eq!(double_lists(&batch, col::EXPLICIT_BOUNDS), [vec![], vec![], vec![], vec![0.1, 0.5], vec![], vec![]]);
        assert_eq!(long_lists(&batch, col::BUCKET_COUNTS), [vec![], vec![], vec![], vec![1, 5, 3], vec![], vec![]]);
        assert_eq!(ints(&batch, col::SCALE), [None, None, None, None, Some(-2), None]);
        assert_eq!(longs(&batch, col::ZERO_COUNT), [None, None, None, None, Some(1), None]);
        assert_eq!(doubles(&batch, col::ZERO_THRESHOLD), [None, None, None, None, Some(0.001), None]);
        assert_eq!(ints(&batch, col::POSITIVE_OFFSET), [None, None, None, None, Some(-3), None]);
        assert_eq!(long_lists(&batch, col::POSITIVE_COUNTS)[4], [4, 0, 300]);
        assert_eq!(ints(&batch, col::NEGATIVE_OFFSET), [None, None, None, None, Some(5), None]);
        assert_eq!(long_lists(&batch, col::NEGATIVE_COUNTS)[4], [7]);
        assert_eq!(double_lists(&batch, col::QUANTILES)[5], [0.5, 0.99]);
        assert_eq!(double_lists(&batch, col::QUANTILE_VALUES)[5], [0.1, 0.4]);
        assert!(double_lists(&batch, col::QUANTILES)[..5].iter().all(|row| row.is_empty()));

        // Attributes of the point, the resource and the scope.
        assert_eq!(entries(&batch, col::POINT_ATTRIBUTES, 0), [("state".to_string(), "used".to_string())]);
        assert_eq!(
            entries(&batch, col::POINT_ATTRIBUTES, 3),
            [("http.route".to_string(), "/cart".to_string()), ("http.request.method".to_string(), "GET".to_string())]
        );
        assert_eq!(entries(&batch, col::POINT_ATTRIBUTES, 4), [("rpc.method".to_string(), "Charge".to_string())]);
        assert_eq!(strings(&batch, col::SERVICE_NAME), ["checkout"; 6]);
        assert_eq!(entries(&batch, col::RESOURCE_ATTRIBUTES, 5), [("service.name".to_string(), "checkout".to_string()), ("host.name".to_string(), "h-1".to_string())]);
        assert_eq!(strings(&batch, col::SCOPE_NAME), ["runtime", "runtime", "runtime", "http", "http", "http"]);
        assert_eq!(strings(&batch, col::SCOPE_VERSION), ["1.2"; 6]);
        assert_eq!(entries(&batch, col::SCOPE_ATTRIBUTES, 1), [("lib".to_string(), "x".to_string())]);
        assert_eq!(strings(&batch, col::RESOURCE_SCHEMA_URL), ["https://opentelemetry.io/schemas/1.30.0"; 6]);
        assert_eq!(strings(&batch, col::SCOPE_SCHEMA_URL), ["https://opentelemetry.io/schemas/1.34.0"; 6]);

        // Exemplars: the sum's has its trace, the histogram's a double.
        let exemplars = batch.column_by_name(col::EXEMPLARS).unwrap().as_list::<i32>();
        assert_eq!((0..6).map(|i| exemplars.value(i).len()).collect::<Vec<_>>(), [0, 0, 1, 1, 0, 0]);
        let all = exemplars.values().as_struct();
        assert_eq!(all.column_by_name(col::TIME_NS).unwrap().as_primitive::<Int64Type>().values(), &[5_900, 6_500]);
        assert_eq!(all.column_by_name(col::VALUE_INT).unwrap().as_primitive::<Int64Type>().iter().collect::<Vec<_>>(), [Some(1), None]);
        assert_eq!(all.column_by_name(col::VALUE_DOUBLE).unwrap().as_primitive::<Float64Type>().iter().collect::<Vec<_>>(), [None, Some(0.9)]);
        let traces = all.column_by_name(col::TRACE_ID).unwrap().as_fixed_size_binary();
        assert_eq!((traces.value(0), traces.is_null(1)), (&[3u8; 16][..], true));
        let spans = all.column_by_name(col::SPAN_ID).unwrap().as_fixed_size_binary();
        assert_eq!((spans.value(0), spans.is_null(1)), (&[2u8; 8][..], true));
        let filtered = all.column_by_name(col::FILTERED_ATTRIBUTES).unwrap().as_map();
        assert_eq!((filtered.value(0).len(), filtered.value(1).len()), (1, 0));

        // The builder is empty again and takes the same request again.
        assert_eq!(builder.rows(), 0);
        assert_eq!(decoder.decode(&payload, &mut builder), 6);
        assert_eq!(crate::batch::with_typed(&builder.finish().0, &metrics_schema()).unwrap(), batch);
    }

    #[test]
    fn a_request_cut_short_is_refused_by_the_count() {
        let payload = sample_request().encode_to_vec();
        assert!(count_data_points(&payload[..payload.len() - 3]).is_err());
        assert_eq!(count_data_points(&[]).unwrap(), 0);
    }

    #[test]
    fn numbers_not_packed_are_read_as_the_packed_are() {
        // A histogram's bucket counts and bounds one field each, and an
        // exponential histogram's counts one varint each.
        let mut point = Vec::new();
        crate::pb::put_fixed64(&mut point, 3, 9_000);
        crate::pb::put_fixed64(&mut point, 6, 2);
        crate::pb::put_fixed64(&mut point, 6, 8);
        crate::pb::put_fixed64(&mut point, 7, 0.5f64.to_bits());
        let mut histogram = Vec::new();
        crate::pb::put_bytes(&mut histogram, 1, &point);
        let mut positive = Vec::new();
        crate::pb::put_varint_field(&mut positive, 1, 7); // zigzag of -4
        crate::pb::put_varint_field(&mut positive, 2, 300);
        crate::pb::put_varint_field(&mut positive, 2, 1);
        let mut point = Vec::new();
        crate::pb::put_fixed64(&mut point, 3, 9_500);
        crate::pb::put_bytes(&mut point, 8, &positive);
        let mut exponential = Vec::new();
        crate::pb::put_bytes(&mut exponential, 1, &point);
        let mut scope_metrics = Vec::new();
        for (field, data) in [(9, &histogram), (10, &exponential)] {
            let mut metric = Vec::new();
            crate::pb::put_bytes(&mut metric, 1, b"m");
            crate::pb::put_bytes(&mut metric, field, data);
            crate::pb::put_bytes(&mut scope_metrics, 2, &metric);
        }
        let mut resource_metrics = Vec::new();
        crate::pb::put_bytes(&mut resource_metrics, 2, &scope_metrics);
        let mut request = Vec::new();
        crate::pb::put_bytes(&mut request, 1, &resource_metrics);

        let (mut decoder, mut builder) = (PointDecoder::new(), PointBatchBuilder::new());
        assert_eq!(decoder.decode(&request, &mut builder), 2);
        let batch = builder.finish().0;
        assert_eq!(long_lists(&batch, col::BUCKET_COUNTS), [vec![2, 8], vec![]]);
        assert_eq!(double_lists(&batch, col::EXPLICIT_BOUNDS), [vec![0.5], vec![]]);
        assert_eq!(long_lists(&batch, col::POSITIVE_COUNTS), [vec![], vec![300, 1]]);
        assert_eq!(ints(&batch, col::POSITIVE_OFFSET), [None, Some(-4)]);
        assert_eq!(strings(&batch, col::SERVICE_NAME), ["", ""]);
    }
}
