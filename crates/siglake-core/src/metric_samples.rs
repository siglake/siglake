//! Arrow layouts for persisted OTLP metric samples.

use std::sync::{Arc, OnceLock};

use arrow_array::builder::{
    FixedSizeBinaryBuilder, Float64Builder, Int32Builder, Int64Builder, ListBuilder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use crate::{
    micros_from_nanos, timestamp_data_type, with_field_id, TIMESTAMP_NS_COLUMN, TIMESTAMP_TZ,
};

pub const METRIC_POINTS_TABLE: &str = "metric_points";
pub const METRIC_HISTOGRAMS_TABLE: &str = "metric_histograms";
pub const METRIC_EXEMPLARS_TABLE: &str = "metric_exemplars";
pub const METRIC_SERIES_BUCKETS: u32 = 8;

const SERIES_KEY_BYTES: i32 = 16;
const TRACE_ID_BYTES: i32 = 16;
const SPAN_ID_BYTES: i32 = 8;

/// A scalar metric value. Integer samples stay integers on disk.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ScalarSample {
    Int(i64),
    Double(f64),
}

fn list_type(item_type: DataType, item_id: i32) -> DataType {
    DataType::List(Arc::new(with_field_id(
        Field::new("item", item_type, true),
        item_id,
    )))
}

pub fn metric_points_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                with_field_id(Field::new("timestamp", timestamp_data_type(), false), 1),
                with_field_id(Field::new(TIMESTAMP_NS_COLUMN, DataType::Int64, false), 2),
                with_field_id(
                    Field::new(
                        "series_key",
                        DataType::FixedSizeBinary(SERIES_KEY_BYTES),
                        false,
                    ),
                    3,
                ),
                with_field_id(Field::new("metric_name", DataType::Utf8, false), 4),
                with_field_id(Field::new("start_time_ns", DataType::Int64, true), 5),
                with_field_id(Field::new("value_int", DataType::Int64, true), 6),
                with_field_id(Field::new("value_double", DataType::Float64, true), 7),
                with_field_id(Field::new("flags", DataType::Int32, false), 8),
            ]))
        })
        .clone()
}

pub fn metric_histograms_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                with_field_id(Field::new("timestamp", timestamp_data_type(), false), 1),
                with_field_id(Field::new(TIMESTAMP_NS_COLUMN, DataType::Int64, false), 2),
                with_field_id(
                    Field::new(
                        "series_key",
                        DataType::FixedSizeBinary(SERIES_KEY_BYTES),
                        false,
                    ),
                    3,
                ),
                with_field_id(Field::new("metric_name", DataType::Utf8, false), 4),
                with_field_id(Field::new("start_time_ns", DataType::Int64, true), 5),
                with_field_id(Field::new("kind", DataType::Int32, false), 6),
                with_field_id(Field::new("count", DataType::Int64, false), 7),
                with_field_id(Field::new("sum", DataType::Float64, true), 8),
                with_field_id(Field::new("min", DataType::Float64, true), 9),
                with_field_id(Field::new("max", DataType::Float64, true), 10),
                with_field_id(
                    Field::new("explicit_bounds", list_type(DataType::Float64, 23), true),
                    11,
                ),
                with_field_id(
                    Field::new("bucket_counts", list_type(DataType::Int64, 24), true),
                    12,
                ),
                with_field_id(Field::new("scale", DataType::Int32, true), 13),
                with_field_id(Field::new("zero_count", DataType::Int64, true), 14),
                with_field_id(Field::new("zero_threshold", DataType::Float64, true), 15),
                with_field_id(Field::new("positive_offset", DataType::Int32, true), 16),
                with_field_id(
                    Field::new("positive_counts", list_type(DataType::Int64, 25), true),
                    17,
                ),
                with_field_id(Field::new("negative_offset", DataType::Int32, true), 18),
                with_field_id(
                    Field::new("negative_counts", list_type(DataType::Int64, 26), true),
                    19,
                ),
                with_field_id(
                    Field::new("quantiles", list_type(DataType::Float64, 27), true),
                    20,
                ),
                with_field_id(
                    Field::new("quantile_values", list_type(DataType::Float64, 28), true),
                    21,
                ),
                with_field_id(Field::new("flags", DataType::Int32, false), 22),
            ]))
        })
        .clone()
}

pub fn metric_exemplars_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                with_field_id(Field::new("timestamp", timestamp_data_type(), false), 1),
                with_field_id(Field::new(TIMESTAMP_NS_COLUMN, DataType::Int64, false), 2),
                with_field_id(
                    Field::new(
                        "series_key",
                        DataType::FixedSizeBinary(SERIES_KEY_BYTES),
                        false,
                    ),
                    3,
                ),
                with_field_id(Field::new("metric_name", DataType::Utf8, false), 4),
                with_field_id(Field::new("point_timestamp_ns", DataType::Int64, false), 5),
                with_field_id(Field::new("value_int", DataType::Int64, true), 6),
                with_field_id(Field::new("value_double", DataType::Float64, true), 7),
                with_field_id(
                    Field::new("trace_id", DataType::FixedSizeBinary(TRACE_ID_BYTES), true),
                    8,
                ),
                with_field_id(
                    Field::new("span_id", DataType::FixedSizeBinary(SPAN_ID_BYTES), true),
                    9,
                ),
                with_field_id(Field::new("filtered_attributes", DataType::Utf8, true), 10),
            ]))
        })
        .clone()
}

fn append_scalar(value: ScalarSample, ints: &mut Int64Builder, doubles: &mut Float64Builder) {
    match value {
        ScalarSample::Int(value) => {
            ints.append_value(value);
            doubles.append_null();
        }
        ScalarSample::Double(value) => {
            ints.append_null();
            doubles.append_value(value);
        }
    }
}

pub struct MetricPointsBuilder {
    timestamp: TimestampMicrosecondBuilder,
    timestamp_ns: Int64Builder,
    series_key: FixedSizeBinaryBuilder,
    metric_name: StringBuilder,
    start_time_ns: Int64Builder,
    value_int: Int64Builder,
    value_double: Float64Builder,
    flags: Int32Builder,
}

impl MetricPointsBuilder {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            timestamp: TimestampMicrosecondBuilder::with_capacity(capacity)
                .with_timezone(TIMESTAMP_TZ),
            timestamp_ns: Int64Builder::with_capacity(capacity),
            series_key: FixedSizeBinaryBuilder::with_capacity(capacity, SERIES_KEY_BYTES),
            metric_name: StringBuilder::with_capacity(capacity, capacity * 32),
            start_time_ns: Int64Builder::with_capacity(capacity),
            value_int: Int64Builder::with_capacity(capacity),
            value_double: Float64Builder::with_capacity(capacity),
            flags: Int32Builder::with_capacity(capacity),
        }
    }

    pub fn append_point(
        &mut self,
        time_unix_nano: i64,
        series_key: &[u8; 16],
        metric_name: &str,
        start_time_ns: Option<i64>,
        value: ScalarSample,
        flags: i32,
    ) {
        self.timestamp
            .append_value(micros_from_nanos(time_unix_nano));
        self.timestamp_ns.append_value(time_unix_nano);
        self.series_key
            .append_value(series_key)
            .expect("a series key is exactly 16 bytes");
        self.metric_name.append_value(metric_name);
        self.start_time_ns.append_option(start_time_ns);
        append_scalar(value, &mut self.value_int, &mut self.value_double);
        self.flags.append_value(flags);
    }

    pub fn finish(mut self) -> RecordBatch {
        RecordBatch::try_new(
            metric_points_schema(),
            vec![
                Arc::new(self.timestamp.finish()),
                Arc::new(self.timestamp_ns.finish()),
                Arc::new(self.series_key.finish()),
                Arc::new(self.metric_name.finish()),
                Arc::new(self.start_time_ns.finish()),
                Arc::new(self.value_int.finish()),
                Arc::new(self.value_double.finish()),
                Arc::new(self.flags.finish()),
            ],
        )
        .expect("metric points builders match the declared schema")
    }
}

type FloatListBuilder = ListBuilder<Float64Builder>;
type IntListBuilder = ListBuilder<Int64Builder>;

fn float_list_builder(schema: &Schema, name: &str, capacity: usize) -> FloatListBuilder {
    let DataType::List(item) = schema.field_with_name(name).unwrap().data_type() else {
        unreachable!("{name} is a list")
    };
    ListBuilder::with_capacity(Float64Builder::new(), capacity).with_field(item.clone())
}

fn int_list_builder(schema: &Schema, name: &str, capacity: usize) -> IntListBuilder {
    let DataType::List(item) = schema.field_with_name(name).unwrap().data_type() else {
        unreachable!("{name} is a list")
    };
    ListBuilder::with_capacity(Int64Builder::new(), capacity).with_field(item.clone())
}

fn append_float_list(builder: &mut FloatListBuilder, values: Option<&[f64]>) {
    if let Some(values) = values {
        builder.values().append_slice(values);
        builder.append(true);
    } else {
        builder.append(false);
    }
}

fn append_int_list(builder: &mut IntListBuilder, values: Option<&[i64]>) {
    if let Some(values) = values {
        builder.values().append_slice(values);
        builder.append(true);
    } else {
        builder.append(false);
    }
}

pub struct MetricHistogramsBuilder {
    timestamp: TimestampMicrosecondBuilder,
    timestamp_ns: Int64Builder,
    series_key: FixedSizeBinaryBuilder,
    metric_name: StringBuilder,
    start_time_ns: Int64Builder,
    kind: Int32Builder,
    count: Int64Builder,
    sum: Float64Builder,
    min: Float64Builder,
    max: Float64Builder,
    explicit_bounds: FloatListBuilder,
    bucket_counts: IntListBuilder,
    scale: Int32Builder,
    zero_count: Int64Builder,
    zero_threshold: Float64Builder,
    positive_offset: Int32Builder,
    positive_counts: IntListBuilder,
    negative_offset: Int32Builder,
    negative_counts: IntListBuilder,
    quantiles: FloatListBuilder,
    quantile_values: FloatListBuilder,
    flags: Int32Builder,
}

impl MetricHistogramsBuilder {
    pub fn with_capacity(capacity: usize) -> Self {
        let schema = metric_histograms_schema();
        Self {
            timestamp: TimestampMicrosecondBuilder::with_capacity(capacity)
                .with_timezone(TIMESTAMP_TZ),
            timestamp_ns: Int64Builder::with_capacity(capacity),
            series_key: FixedSizeBinaryBuilder::with_capacity(capacity, SERIES_KEY_BYTES),
            metric_name: StringBuilder::with_capacity(capacity, capacity * 32),
            start_time_ns: Int64Builder::with_capacity(capacity),
            kind: Int32Builder::with_capacity(capacity),
            count: Int64Builder::with_capacity(capacity),
            sum: Float64Builder::with_capacity(capacity),
            min: Float64Builder::with_capacity(capacity),
            max: Float64Builder::with_capacity(capacity),
            explicit_bounds: float_list_builder(&schema, "explicit_bounds", capacity),
            bucket_counts: int_list_builder(&schema, "bucket_counts", capacity),
            scale: Int32Builder::with_capacity(capacity),
            zero_count: Int64Builder::with_capacity(capacity),
            zero_threshold: Float64Builder::with_capacity(capacity),
            positive_offset: Int32Builder::with_capacity(capacity),
            positive_counts: int_list_builder(&schema, "positive_counts", capacity),
            negative_offset: Int32Builder::with_capacity(capacity),
            negative_counts: int_list_builder(&schema, "negative_counts", capacity),
            quantiles: float_list_builder(&schema, "quantiles", capacity),
            quantile_values: float_list_builder(&schema, "quantile_values", capacity),
            flags: Int32Builder::with_capacity(capacity),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn append_row(
        &mut self,
        time_unix_nano: i64,
        series_key: &[u8; 16],
        metric_name: &str,
        start_time_ns: Option<i64>,
        kind: i32,
        count: i64,
        sum: Option<f64>,
        min: Option<f64>,
        max: Option<f64>,
        explicit_bounds: Option<&[f64]>,
        bucket_counts: Option<&[i64]>,
        scale: Option<i32>,
        zero_count: Option<i64>,
        zero_threshold: Option<f64>,
        positive_offset: Option<i32>,
        positive_counts: Option<&[i64]>,
        negative_offset: Option<i32>,
        negative_counts: Option<&[i64]>,
        quantiles: Option<&[f64]>,
        quantile_values: Option<&[f64]>,
        flags: i32,
    ) {
        self.timestamp
            .append_value(micros_from_nanos(time_unix_nano));
        self.timestamp_ns.append_value(time_unix_nano);
        self.series_key
            .append_value(series_key)
            .expect("a series key is exactly 16 bytes");
        self.metric_name.append_value(metric_name);
        self.start_time_ns.append_option(start_time_ns);
        self.kind.append_value(kind);
        self.count.append_value(count);
        self.sum.append_option(sum);
        self.min.append_option(min);
        self.max.append_option(max);
        append_float_list(&mut self.explicit_bounds, explicit_bounds);
        append_int_list(&mut self.bucket_counts, bucket_counts);
        self.scale.append_option(scale);
        self.zero_count.append_option(zero_count);
        self.zero_threshold.append_option(zero_threshold);
        self.positive_offset.append_option(positive_offset);
        append_int_list(&mut self.positive_counts, positive_counts);
        self.negative_offset.append_option(negative_offset);
        append_int_list(&mut self.negative_counts, negative_counts);
        append_float_list(&mut self.quantiles, quantiles);
        append_float_list(&mut self.quantile_values, quantile_values);
        self.flags.append_value(flags);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn append_explicit(
        &mut self,
        time_unix_nano: i64,
        series_key: &[u8; 16],
        metric_name: &str,
        start_time_ns: Option<i64>,
        count: i64,
        sum: Option<f64>,
        min: Option<f64>,
        max: Option<f64>,
        explicit_bounds: &[f64],
        bucket_counts: &[i64],
        flags: i32,
    ) {
        self.append_row(
            time_unix_nano,
            series_key,
            metric_name,
            start_time_ns,
            1,
            count,
            sum,
            min,
            max,
            Some(explicit_bounds),
            Some(bucket_counts),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            flags,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub fn append_exponential(
        &mut self,
        time_unix_nano: i64,
        series_key: &[u8; 16],
        metric_name: &str,
        start_time_ns: Option<i64>,
        count: i64,
        sum: Option<f64>,
        min: Option<f64>,
        max: Option<f64>,
        scale: i32,
        zero_count: i64,
        zero_threshold: f64,
        positive_offset: i32,
        positive_counts: &[i64],
        negative_offset: i32,
        negative_counts: &[i64],
        flags: i32,
    ) {
        self.append_row(
            time_unix_nano,
            series_key,
            metric_name,
            start_time_ns,
            2,
            count,
            sum,
            min,
            max,
            None,
            None,
            Some(scale),
            Some(zero_count),
            Some(zero_threshold),
            Some(positive_offset),
            Some(positive_counts),
            Some(negative_offset),
            Some(negative_counts),
            None,
            None,
            flags,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub fn append_summary(
        &mut self,
        time_unix_nano: i64,
        series_key: &[u8; 16],
        metric_name: &str,
        start_time_ns: Option<i64>,
        count: i64,
        sum: Option<f64>,
        quantiles: &[f64],
        quantile_values: &[f64],
        flags: i32,
    ) {
        self.append_row(
            time_unix_nano,
            series_key,
            metric_name,
            start_time_ns,
            3,
            count,
            sum,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(quantiles),
            Some(quantile_values),
            flags,
        );
    }

    pub fn finish(mut self) -> RecordBatch {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.timestamp_ns.finish()),
            Arc::new(self.series_key.finish()),
            Arc::new(self.metric_name.finish()),
            Arc::new(self.start_time_ns.finish()),
            Arc::new(self.kind.finish()),
            Arc::new(self.count.finish()),
            Arc::new(self.sum.finish()),
            Arc::new(self.min.finish()),
            Arc::new(self.max.finish()),
            Arc::new(self.explicit_bounds.finish()),
            Arc::new(self.bucket_counts.finish()),
            Arc::new(self.scale.finish()),
            Arc::new(self.zero_count.finish()),
            Arc::new(self.zero_threshold.finish()),
            Arc::new(self.positive_offset.finish()),
            Arc::new(self.positive_counts.finish()),
            Arc::new(self.negative_offset.finish()),
            Arc::new(self.negative_counts.finish()),
            Arc::new(self.quantiles.finish()),
            Arc::new(self.quantile_values.finish()),
            Arc::new(self.flags.finish()),
        ];
        RecordBatch::try_new(metric_histograms_schema(), arrays)
            .expect("metric histogram builders match the declared schema")
    }
}

pub struct MetricExemplarsBuilder {
    timestamp: TimestampMicrosecondBuilder,
    timestamp_ns: Int64Builder,
    series_key: FixedSizeBinaryBuilder,
    metric_name: StringBuilder,
    point_timestamp_ns: Int64Builder,
    value_int: Int64Builder,
    value_double: Float64Builder,
    trace_id: FixedSizeBinaryBuilder,
    span_id: FixedSizeBinaryBuilder,
    filtered_attributes: StringBuilder,
}

impl MetricExemplarsBuilder {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            timestamp: TimestampMicrosecondBuilder::with_capacity(capacity)
                .with_timezone(TIMESTAMP_TZ),
            timestamp_ns: Int64Builder::with_capacity(capacity),
            series_key: FixedSizeBinaryBuilder::with_capacity(capacity, SERIES_KEY_BYTES),
            metric_name: StringBuilder::with_capacity(capacity, capacity * 32),
            point_timestamp_ns: Int64Builder::with_capacity(capacity),
            value_int: Int64Builder::with_capacity(capacity),
            value_double: Float64Builder::with_capacity(capacity),
            trace_id: FixedSizeBinaryBuilder::with_capacity(capacity, TRACE_ID_BYTES),
            span_id: FixedSizeBinaryBuilder::with_capacity(capacity, SPAN_ID_BYTES),
            filtered_attributes: StringBuilder::with_capacity(capacity, capacity * 64),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn append_exemplar(
        &mut self,
        time_unix_nano: i64,
        series_key: &[u8; 16],
        metric_name: &str,
        point_timestamp_ns: i64,
        value: ScalarSample,
        trace_id: Option<&[u8; 16]>,
        span_id: Option<&[u8; 8]>,
        filtered_attributes: Option<&str>,
    ) {
        self.timestamp
            .append_value(micros_from_nanos(time_unix_nano));
        self.timestamp_ns.append_value(time_unix_nano);
        self.series_key
            .append_value(series_key)
            .expect("a series key is exactly 16 bytes");
        self.metric_name.append_value(metric_name);
        self.point_timestamp_ns.append_value(point_timestamp_ns);
        append_scalar(value, &mut self.value_int, &mut self.value_double);
        if let Some(trace_id) = trace_id {
            self.trace_id
                .append_value(trace_id)
                .expect("a trace id is exactly 16 bytes");
        } else {
            self.trace_id.append_null();
        }
        if let Some(span_id) = span_id {
            self.span_id
                .append_value(span_id)
                .expect("a span id is exactly 8 bytes");
        } else {
            self.span_id.append_null();
        }
        self.filtered_attributes.append_option(filtered_attributes);
    }

    pub fn finish(mut self) -> RecordBatch {
        RecordBatch::try_new(
            metric_exemplars_schema(),
            vec![
                Arc::new(self.timestamp.finish()),
                Arc::new(self.timestamp_ns.finish()),
                Arc::new(self.series_key.finish()),
                Arc::new(self.metric_name.finish()),
                Arc::new(self.point_timestamp_ns.finish()),
                Arc::new(self.value_int.finish()),
                Arc::new(self.value_double.finish()),
                Arc::new(self.trace_id.finish()),
                Arc::new(self.span_id.finish()),
                Arc::new(self.filtered_attributes.finish()),
            ],
        )
        .expect("metric exemplar builders match the declared schema")
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use arrow_array::{
        Array, FixedSizeBinaryArray, Float64Array, Int64Array, TimestampMicrosecondArray,
    };

    use super::*;
    use crate::PARQUET_FIELD_ID_KEY;

    fn contains_unsigned(data_type: &DataType) -> bool {
        match data_type {
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => true,
            DataType::List(item) => contains_unsigned(item.data_type()),
            _ => false,
        }
    }

    #[test]
    fn metric_samples_schemas_pin_fields_and_types() {
        for schema in [
            metric_points_schema(),
            metric_histograms_schema(),
            metric_exemplars_schema(),
        ] {
            let mut names = HashSet::new();
            for (position, field) in schema.fields().iter().enumerate() {
                assert!(
                    names.insert(field.name()),
                    "duplicate field {}",
                    field.name()
                );
                assert_eq!(
                    field.metadata().get(PARQUET_FIELD_ID_KEY),
                    Some(&(position + 1).to_string()),
                    "field {}",
                    field.name()
                );
                assert!(
                    !contains_unsigned(field.data_type()),
                    "field {}",
                    field.name()
                );
            }
            let timestamp = schema.field_with_name("timestamp").unwrap();
            assert_eq!(timestamp.data_type(), &timestamp_data_type());
            assert!(!timestamp.is_nullable());
            let timestamp_ns = schema.field_with_name(TIMESTAMP_NS_COLUMN).unwrap();
            assert_eq!(timestamp_ns.data_type(), &DataType::Int64);
            assert!(!timestamp_ns.is_nullable());
            let series_key = schema.field_with_name("series_key").unwrap();
            assert_eq!(series_key.data_type(), &DataType::FixedSizeBinary(16));
            assert!(!series_key.is_nullable());
        }
    }

    #[test]
    fn metric_samples_point_builder_preserves_scalar_variants_and_time() {
        let nanos = 1_700_000_000_123_456_789;
        let key = [7_u8; 16];
        let mut builder = MetricPointsBuilder::with_capacity(2);
        builder.append_point(nanos, &key, "requests", None, ScalarSample::Int(3), 0);
        builder.append_point(
            nanos + 1,
            &key,
            "requests",
            Some(10),
            ScalarSample::Double(3.0),
            1,
        );
        let batch = builder.finish();
        assert_eq!(batch.schema(), metric_points_schema());

        let timestamp = batch
            .column_by_name("timestamp")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let timestamp_ns = batch
            .column_by_name(TIMESTAMP_NS_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let starts = batch
            .column_by_name("start_time_ns")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ints = batch
            .column_by_name("value_int")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let doubles = batch
            .column_by_name("value_double")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        assert_eq!(timestamp.value(0), 1_700_000_000_123_456);
        assert_eq!(timestamp_ns.value(0), nanos);
        assert!(starts.is_null(0));
        assert_eq!(ints.value(0), 3);
        assert!(doubles.is_null(0));
        assert!(ints.is_null(1));
        assert_eq!(doubles.value(1), 3.0);
    }

    #[test]
    fn metric_samples_exemplar_builder_preserves_ids_and_null_pair() {
        let key = [1_u8; 16];
        let trace_id = [2_u8; 16];
        let span_id = [3_u8; 8];
        let mut builder = MetricExemplarsBuilder::with_capacity(2);
        builder.append_exemplar(
            20,
            &key,
            "latency",
            10,
            ScalarSample::Double(1.5),
            Some(&trace_id),
            Some(&span_id),
            Some(r#"{"http.method":"GET"}"#),
        );
        builder.append_exemplar(
            21,
            &key,
            "latency",
            11,
            ScalarSample::Int(2),
            None,
            None,
            None,
        );
        let batch = builder.finish();
        assert_eq!(batch.schema(), metric_exemplars_schema());
        let traces = batch
            .column_by_name("trace_id")
            .unwrap()
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        let spans = batch
            .column_by_name("span_id")
            .unwrap()
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        assert_eq!(traces.value(0), trace_id);
        assert_eq!(spans.value(0), span_id);
        assert!(traces.is_null(1));
        assert!(spans.is_null(1));
    }
}
