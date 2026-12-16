use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess as ProtoExportMetricsPartialSuccess,
    ExportMetricsServiceRequest as ProtoExportMetricsServiceRequest,
    ExportMetricsServiceResponse as ProtoExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{
    any_value::Value as ProtoAttributeValue, AnyValue as ProtoAnyValue, KeyValue as ProtoKeyValue,
};
use opentelemetry_proto::tonic::metrics::v1::{
    exemplar::Value as ProtoExemplarValue, metric::Data as ProtoMetricData,
    number_data_point::Value as ProtoNumberValue, AggregationTemporality, DataPointFlags,
    Exemplar as ProtoExemplar, ExponentialHistogramDataPoint, HistogramDataPoint, NumberDataPoint,
    SummaryDataPoint,
};
use prost::Message;
use serde_json::Value;

pub type ExportMetricsServiceRequest = ProtoExportMetricsServiceRequest;
pub type ExportMetricsServiceResponse = ProtoExportMetricsServiceResponse;
pub type ExportMetricsPartialSuccess = ProtoExportMetricsPartialSuccess;

#[derive(Clone, Debug, PartialEq)]
pub struct MetricPoint {
    pub resource_attributes: Vec<Attribute>,
    pub scope_name: String,
    pub scope_version: String,
    pub scope_attributes: Vec<Attribute>,
    pub name: String,
    pub description: String,
    pub unit: String,
    pub kind: MetricKind,
    pub start_time_unix_nano: Option<u64>,
    pub time_unix_nano: u64,
    pub attributes: Vec<Attribute>,
    pub no_recorded_value: bool,
    pub exemplars: Vec<Exemplar>,
    pub value: MetricValue,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Attribute {
    pub key: String,
    pub value: Option<AttributeValue>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum AttributeValue {
    String(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
    Array(Vec<Option<AttributeValue>>),
    KvList(Vec<Attribute>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetricKind {
    Gauge,
    Sum {
        temporality: Temporality,
        monotonic: bool,
    },
    Histogram {
        temporality: Temporality,
    },
    ExponentialHistogram {
        temporality: Temporality,
    },
    Summary,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Temporality {
    Delta,
    Cumulative,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Exemplar {
    pub value: Option<Number>,
    pub time_unix_nano: u64,
    pub filtered_attributes: Vec<Attribute>,
    pub trace_id: Vec<u8>,
    pub span_id: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Number {
    Int(i64),
    Double(f64),
}

#[derive(Clone, Debug, PartialEq)]
pub enum MetricValue {
    Number(Number),
    Histogram {
        count: u64,
        sum: Option<f64>,
        bucket_counts: Vec<u64>,
        explicit_bounds: Vec<f64>,
        min: Option<f64>,
        max: Option<f64>,
    },
    ExponentialHistogram {
        count: u64,
        sum: Option<f64>,
        scale: i32,
        zero_count: u64,
        zero_threshold: f64,
        positive: Option<ExponentialBuckets>,
        negative: Option<ExponentialBuckets>,
        min: Option<f64>,
        max: Option<f64>,
    },
    Summary {
        count: u64,
        sum: f64,
        quantiles: Vec<(f64, f64)>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExponentialBuckets {
    pub offset: i32,
    pub counts: Vec<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rejections {
    pub rejected_data_points: i64,
    pub error_message: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DecodedMetrics {
    pub points: Vec<MetricPoint>,
    pub rejected: Rejections,
}

pub fn parse_otlp_json(buf: &mut [u8]) -> Result<ExportMetricsServiceRequest, String> {
    let mut value: Value = simd_json::serde::from_slice(buf).map_err(|e| e.to_string())?;
    normalize_metrics_json(&mut value);
    serde_json::from_value(value).map_err(|e| e.to_string())
}

pub fn decode_export_metrics_service_request_protobuf(
    bytes: &[u8],
) -> Result<ExportMetricsServiceRequest, String> {
    ProtoExportMetricsServiceRequest::decode(bytes)
        .map_err(|e| format!("protobuf decode error: {e}"))
}

pub fn export_metrics_service_success_response(
    decoded: &DecodedMetrics,
) -> ExportMetricsServiceResponse {
    let partial_success =
        (decoded.rejected.rejected_data_points > 0).then(|| ExportMetricsPartialSuccess {
            rejected_data_points: decoded.rejected.rejected_data_points,
            error_message: decoded.rejected.error_message.clone(),
        });
    ExportMetricsServiceResponse { partial_success }
}

pub fn encode_export_metrics_service_response_protobuf(
    response: &ExportMetricsServiceResponse,
) -> Vec<u8> {
    response.encode_to_vec()
}

pub fn otlp_metrics_to_points(req: ExportMetricsServiceRequest) -> DecodedMetrics {
    let mut decoded = DecodedMetrics::default();

    for resource_metrics in req.resource_metrics {
        let resource_attributes = resource_metrics
            .resource
            .map(|resource| convert_attributes(resource.attributes))
            .unwrap_or_default();

        for scope_metrics in resource_metrics.scope_metrics {
            let (scope_name, scope_version, scope_attributes) = scope_metrics
                .scope
                .map(|scope| {
                    (
                        scope.name,
                        scope.version,
                        convert_attributes(scope.attributes),
                    )
                })
                .unwrap_or_default();

            for metric in scope_metrics.metrics {
                let data_point_count = metric
                    .data
                    .as_ref()
                    .map(metric_data_point_count)
                    .unwrap_or(1);
                if metric.name.is_empty() {
                    decoded
                        .rejected
                        .add(data_point_count.max(1), "metric name is empty");
                    continue;
                }

                let context = PointContext {
                    resource_attributes: resource_attributes.clone(),
                    scope_name: scope_name.clone(),
                    scope_version: scope_version.clone(),
                    scope_attributes: scope_attributes.clone(),
                    name: metric.name,
                    description: metric.description,
                    unit: metric.unit,
                };

                let Some(data) = metric.data else {
                    decoded.rejected.add(1, "metric data is missing");
                    continue;
                };
                decode_metric_data(data, &context, &mut decoded);
            }
        }
    }

    decoded
}

#[derive(Clone)]
struct PointContext {
    resource_attributes: Vec<Attribute>,
    scope_name: String,
    scope_version: String,
    scope_attributes: Vec<Attribute>,
    name: String,
    description: String,
    unit: String,
}

impl PointContext {
    fn point(&self, kind: MetricKind, data: PointData) -> MetricPoint {
        MetricPoint {
            resource_attributes: self.resource_attributes.clone(),
            scope_name: self.scope_name.clone(),
            scope_version: self.scope_version.clone(),
            scope_attributes: self.scope_attributes.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            unit: self.unit.clone(),
            kind,
            start_time_unix_nano: (data.start_time_unix_nano != 0)
                .then_some(data.start_time_unix_nano),
            time_unix_nano: data.time_unix_nano,
            attributes: convert_attributes(data.attributes),
            no_recorded_value: data.flags & DataPointFlags::NoRecordedValueMask as u32 != 0,
            exemplars: data.exemplars.into_iter().map(convert_exemplar).collect(),
            value: data.value,
        }
    }
}

struct PointData {
    start_time_unix_nano: u64,
    time_unix_nano: u64,
    attributes: Vec<ProtoKeyValue>,
    flags: u32,
    exemplars: Vec<ProtoExemplar>,
    value: MetricValue,
}

fn decode_metric_data(data: ProtoMetricData, context: &PointContext, decoded: &mut DecodedMetrics) {
    match data {
        ProtoMetricData::Gauge(gauge) => {
            for point in gauge.data_points {
                decode_number_point(point, MetricKind::Gauge, context, decoded);
            }
        }
        ProtoMetricData::Sum(sum) => {
            let temporality = match temporality(sum.aggregation_temporality) {
                Some(value) => value,
                None => {
                    decoded.rejected.add(
                        sum.data_points.len(),
                        "sum aggregation temporality is unspecified",
                    );
                    return;
                }
            };
            let kind = MetricKind::Sum {
                temporality,
                monotonic: sum.is_monotonic,
            };
            for point in sum.data_points {
                decode_number_point(point, kind.clone(), context, decoded);
            }
        }
        ProtoMetricData::Histogram(histogram) => {
            let temporality = match temporality(histogram.aggregation_temporality) {
                Some(value) => value,
                None => {
                    decoded.rejected.add(
                        histogram.data_points.len(),
                        "histogram aggregation temporality is unspecified",
                    );
                    return;
                }
            };
            let kind = MetricKind::Histogram { temporality };
            for point in histogram.data_points {
                decode_histogram_point(point, kind.clone(), context, decoded);
            }
        }
        ProtoMetricData::ExponentialHistogram(histogram) => {
            let temporality = match temporality(histogram.aggregation_temporality) {
                Some(value) => value,
                None => {
                    decoded.rejected.add(
                        histogram.data_points.len(),
                        "exponential histogram aggregation temporality is unspecified",
                    );
                    return;
                }
            };
            let kind = MetricKind::ExponentialHistogram { temporality };
            for point in histogram.data_points {
                decode_exponential_histogram_point(point, kind.clone(), context, decoded);
            }
        }
        ProtoMetricData::Summary(summary) => {
            for point in summary.data_points {
                decode_summary_point(point, context, decoded);
            }
        }
    }
}

fn decode_number_point(
    point: NumberDataPoint,
    kind: MetricKind,
    context: &PointContext,
    decoded: &mut DecodedMetrics,
) {
    if point.time_unix_nano == 0 {
        decoded
            .rejected
            .add(1, "metric data point time_unix_nano is zero");
        return;
    }
    let Some(value) = point.value.map(convert_number) else {
        decoded
            .rejected
            .add(1, "number data point value is missing");
        return;
    };
    decoded.points.push(context.point(
        kind,
        PointData {
            start_time_unix_nano: point.start_time_unix_nano,
            time_unix_nano: point.time_unix_nano,
            attributes: point.attributes,
            flags: point.flags,
            exemplars: point.exemplars,
            value: MetricValue::Number(value),
        },
    ));
}

fn decode_histogram_point(
    point: HistogramDataPoint,
    kind: MetricKind,
    context: &PointContext,
    decoded: &mut DecodedMetrics,
) {
    if point.time_unix_nano == 0 {
        decoded
            .rejected
            .add(1, "metric data point time_unix_nano is zero");
        return;
    }
    if (!point.bucket_counts.is_empty() || !point.explicit_bounds.is_empty())
        && point.bucket_counts.len() != point.explicit_bounds.len() + 1
    {
        decoded.rejected.add(
            1,
            "histogram bucket_counts length must equal explicit_bounds length plus one",
        );
        return;
    }
    let value = MetricValue::Histogram {
        count: point.count,
        sum: point.sum,
        bucket_counts: point.bucket_counts,
        explicit_bounds: point.explicit_bounds,
        min: point.min,
        max: point.max,
    };
    decoded.points.push(context.point(
        kind,
        PointData {
            start_time_unix_nano: point.start_time_unix_nano,
            time_unix_nano: point.time_unix_nano,
            attributes: point.attributes,
            flags: point.flags,
            exemplars: point.exemplars,
            value,
        },
    ));
}

fn decode_exponential_histogram_point(
    point: ExponentialHistogramDataPoint,
    kind: MetricKind,
    context: &PointContext,
    decoded: &mut DecodedMetrics,
) {
    if point.time_unix_nano == 0 {
        decoded
            .rejected
            .add(1, "metric data point time_unix_nano is zero");
        return;
    }
    if !(-10..=20).contains(&point.scale) {
        decoded
            .rejected
            .add(1, "exponential histogram scale is outside -10..=20");
        return;
    }
    let value = MetricValue::ExponentialHistogram {
        count: point.count,
        sum: point.sum,
        scale: point.scale,
        zero_count: point.zero_count,
        zero_threshold: point.zero_threshold,
        positive: point.positive.map(convert_buckets),
        negative: point.negative.map(convert_buckets),
        min: point.min,
        max: point.max,
    };
    decoded.points.push(context.point(
        kind,
        PointData {
            start_time_unix_nano: point.start_time_unix_nano,
            time_unix_nano: point.time_unix_nano,
            attributes: point.attributes,
            flags: point.flags,
            exemplars: point.exemplars,
            value,
        },
    ));
}

fn decode_summary_point(
    point: SummaryDataPoint,
    context: &PointContext,
    decoded: &mut DecodedMetrics,
) {
    if point.time_unix_nano == 0 {
        decoded
            .rejected
            .add(1, "metric data point time_unix_nano is zero");
        return;
    }
    let value = MetricValue::Summary {
        count: point.count,
        sum: point.sum,
        quantiles: point
            .quantile_values
            .into_iter()
            .map(|value| (value.quantile, value.value))
            .collect(),
    };
    decoded.points.push(context.point(
        MetricKind::Summary,
        PointData {
            start_time_unix_nano: point.start_time_unix_nano,
            time_unix_nano: point.time_unix_nano,
            attributes: point.attributes,
            flags: point.flags,
            exemplars: Vec::new(),
            value,
        },
    ));
}

impl Rejections {
    fn add(&mut self, count: usize, reason: &str) {
        if count == 0 {
            return;
        }
        self.rejected_data_points = self
            .rejected_data_points
            .saturating_add(i64::try_from(count).unwrap_or(i64::MAX));
        if self.error_message.is_empty() {
            self.error_message = reason.to_string();
        }
    }
}

fn metric_data_point_count(data: &ProtoMetricData) -> usize {
    match data {
        ProtoMetricData::Gauge(data) => data.data_points.len(),
        ProtoMetricData::Sum(data) => data.data_points.len(),
        ProtoMetricData::Histogram(data) => data.data_points.len(),
        ProtoMetricData::ExponentialHistogram(data) => data.data_points.len(),
        ProtoMetricData::Summary(data) => data.data_points.len(),
    }
}

fn temporality(value: i32) -> Option<Temporality> {
    match AggregationTemporality::try_from(value).ok()? {
        AggregationTemporality::Delta => Some(Temporality::Delta),
        AggregationTemporality::Cumulative => Some(Temporality::Cumulative),
        AggregationTemporality::Unspecified => None,
    }
}

fn convert_number(value: ProtoNumberValue) -> Number {
    match value {
        ProtoNumberValue::AsInt(value) => Number::Int(value),
        ProtoNumberValue::AsDouble(value) => Number::Double(value),
    }
}

fn convert_exemplar(exemplar: ProtoExemplar) -> Exemplar {
    let value = exemplar.value.map(|value| match value {
        ProtoExemplarValue::AsInt(value) => Number::Int(value),
        ProtoExemplarValue::AsDouble(value) => Number::Double(value),
    });
    Exemplar {
        value,
        time_unix_nano: exemplar.time_unix_nano,
        filtered_attributes: convert_attributes(exemplar.filtered_attributes),
        trace_id: exemplar.trace_id,
        span_id: exemplar.span_id,
    }
}

fn convert_buckets(
    buckets: opentelemetry_proto::tonic::metrics::v1::exponential_histogram_data_point::Buckets,
) -> ExponentialBuckets {
    ExponentialBuckets {
        offset: buckets.offset,
        counts: buckets.bucket_counts,
    }
}

fn convert_attributes(attributes: Vec<ProtoKeyValue>) -> Vec<Attribute> {
    attributes
        .into_iter()
        .map(|attribute| Attribute {
            key: attribute.key,
            value: attribute.value.and_then(convert_any_value),
        })
        .collect()
}

fn convert_any_value(value: ProtoAnyValue) -> Option<AttributeValue> {
    match value.value? {
        ProtoAttributeValue::StringValue(value) => Some(AttributeValue::String(value)),
        ProtoAttributeValue::BoolValue(value) => Some(AttributeValue::Bool(value)),
        ProtoAttributeValue::IntValue(value) => Some(AttributeValue::Int(value)),
        ProtoAttributeValue::DoubleValue(value) => Some(AttributeValue::Double(value)),
        ProtoAttributeValue::BytesValue(value) => Some(AttributeValue::Bytes(value)),
        ProtoAttributeValue::ArrayValue(value) => Some(AttributeValue::Array(
            value.values.into_iter().map(convert_any_value).collect(),
        )),
        ProtoAttributeValue::KvlistValue(value) => {
            Some(AttributeValue::KvList(convert_attributes(value.values)))
        }
        ProtoAttributeValue::StringValueStrindex(_) => None,
    }
}

fn normalize_metrics_json(value: &mut Value) {
    match value {
        Value::Array(values) => {
            for value in values {
                normalize_metrics_json(value);
            }
        }
        Value::Object(object) => {
            normalize_exemplar_values(object);
            if let Some(value) = object.get_mut("aggregationTemporality") {
                normalize_aggregation_temporality(value);
            }
            if let Some(value) = object.get_mut("asInt") {
                normalize_i64_string(value);
            }
            for value in object.values_mut() {
                normalize_metrics_json(value);
            }
        }
        _ => {}
    }
}

fn normalize_exemplar_values(object: &mut serde_json::Map<String, Value>) {
    let Some(exemplars) = object.get_mut("exemplars").and_then(Value::as_array_mut) else {
        return;
    };
    for exemplar in exemplars {
        let Some(exemplar) = exemplar.as_object_mut() else {
            continue;
        };
        if exemplar.contains_key("value") {
            continue;
        }
        let value = exemplar
            .remove("asInt")
            .map(|value| ("asInt", value))
            .or_else(|| exemplar.remove("asDouble").map(|value| ("asDouble", value)));
        if let Some((name, value)) = value {
            exemplar.insert(
                "value".to_string(),
                Value::Object([(name.to_string(), value)].into_iter().collect()),
            );
        }
    }
}

fn normalize_aggregation_temporality(value: &mut Value) {
    let Some(name) = value.as_str() else {
        return;
    };
    let value_number = AggregationTemporality::from_str_name(name)
        .unwrap_or(AggregationTemporality::Unspecified) as i32;
    *value = Value::Number(value_number.into());
}

fn normalize_i64_string(value: &mut Value) {
    let Some(number) = value.as_str().and_then(|value| value.parse::<i64>().ok()) else {
        return;
    };
    *value = Value::Number(number.into());
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{
        any_value::Value as ProtoAttributeValue, AnyValue as ProtoAnyValue, InstrumentationScope,
        KeyValue as ProtoKeyValue,
    };
    use opentelemetry_proto::tonic::metrics::v1::{
        exponential_histogram_data_point::Buckets, metric::Data,
        summary_data_point::ValueAtQuantile, ExponentialHistogram, Metric, ResourceMetrics,
        ScopeMetrics, Summary,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;

    const PROBE_REQUEST: &str = r#"
{
  "resourceMetrics": [
    {
      "resource": {
        "attributes": [
          {
            "key": "service.name",
            "value": {
              "stringValue": "metrics-probe"
            }
          }
        ]
      },
      "scopeMetrics": [
        {
          "scope": {
            "name": "signal-capability-check"
          },
          "metrics": [
            {
              "name": "diagnostic.queue.depth",
              "unit": "{item}",
              "gauge": {
                "dataPoints": [
                  {
                    "timeUnixNano": "1796835179422689117",
                    "asInt": "17",
                    "attributes": [
                      {
                        "key": "pool",
                        "value": {
                          "stringValue": "east"
                        }
                      }
                    ]
                  },
                  {
                    "timeUnixNano": "1796835179422689117",
                    "asInt": "23",
                    "attributes": [
                      {
                        "key": "pool",
                        "value": {
                          "stringValue": "west"
                        }
                      }
                    ]
                  }
                ]
              }
            },
            {
              "name": "diagnostic.requests",
              "unit": "{request}",
              "sum": {
                "dataPoints": [
                  {
                    "startTimeUnixNano": "1796835119422689117",
                    "timeUnixNano": "1796835179422689117",
                    "asInt": "13"
                  }
                ],
                "aggregationTemporality": "AGGREGATION_TEMPORALITY_DELTA",
                "isMonotonic": true
              }
            },
            {
              "name": "diagnostic.latency",
              "unit": "ms",
              "histogram": {
                "dataPoints": [
                  {
                    "startTimeUnixNano": "1796835119422689117",
                    "timeUnixNano": "1796835179422689117",
                    "count": "3",
                    "sum": 44.0,
                    "bucketCounts": [
                      "1",
                      "2",
                      "0"
                    ],
                    "explicitBounds": [
                      10.0,
                      25.0
                    ]
                  }
                ],
                "aggregationTemporality": "AGGREGATION_TEMPORALITY_DELTA"
              }
            }
          ]
        }
      ]
    }
  ]
}
"#;

    #[test]
    fn probe_json_and_protobuf_decode_to_equal_typed_points() {
        let mut json = PROBE_REQUEST.as_bytes().to_vec();
        let request = parse_otlp_json(&mut json).unwrap();
        let decoded = otlp_metrics_to_points(request.clone());

        assert_eq!(decoded.rejected.rejected_data_points, 0);
        assert_eq!(decoded.points.len(), 4);
        assert_eq!(decoded.points[0].time_unix_nano, 1_796_835_179_422_689_117);
        assert_eq!(
            decoded.points[0].value,
            MetricValue::Number(Number::Int(17))
        );
        assert_eq!(
            decoded.points[1].value,
            MetricValue::Number(Number::Int(23))
        );
        assert_eq!(
            attribute(&decoded.points[0].attributes, "pool"),
            Some(&AttributeValue::String("east".to_string()))
        );
        assert_eq!(
            attribute(&decoded.points[1].attributes, "pool"),
            Some(&AttributeValue::String("west".to_string()))
        );
        assert_eq!(
            decoded.points[2].kind,
            MetricKind::Sum {
                temporality: Temporality::Delta,
                monotonic: true,
            }
        );
        assert_eq!(
            decoded.points[2].value,
            MetricValue::Number(Number::Int(13))
        );
        assert_eq!(
            decoded.points[2].start_time_unix_nano,
            Some(1_796_835_119_422_689_117)
        );
        assert_eq!(
            decoded.points[3].value,
            MetricValue::Histogram {
                count: 3,
                sum: Some(44.0),
                bucket_counts: vec![1, 2, 0],
                explicit_bounds: vec![10.0, 25.0],
                min: None,
                max: None,
            }
        );

        let protobuf = request.encode_to_vec();
        let protobuf_request = decode_export_metrics_service_request_protobuf(&protobuf).unwrap();
        assert_eq!(
            otlp_metrics_to_points(protobuf_request).points,
            decoded.points
        );
    }

    #[test]
    fn number_zero_values_remain_distinct_from_missing_value() {
        let decoded = decode_json(
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"values","gauge":{"dataPoints":[{"timeUnixNano":"1","asInt":"0"},{"timeUnixNano":"2","asDouble":0.0},{"timeUnixNano":"3"}]}}]}]}]}"#,
        );

        assert_eq!(decoded.points.len(), 2);
        assert_eq!(decoded.points[0].value, MetricValue::Number(Number::Int(0)));
        assert_eq!(
            decoded.points[1].value,
            MetricValue::Number(Number::Double(0.0))
        );
        assert_eq!(decoded.rejected.rejected_data_points, 1);
        assert_eq!(
            decoded.rejected.error_message,
            "number data point value is missing"
        );
    }

    #[test]
    fn histogram_optional_sum_and_start_time_preserve_presence() {
        let decoded = decode_json(
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"latency","histogram":{"aggregationTemporality":"AGGREGATION_TEMPORALITY_CUMULATIVE","dataPoints":[{"timeUnixNano":"1","count":"0"},{"timeUnixNano":"2","count":"0","sum":0.0}]}}]}]}]}"#,
        );

        assert_eq!(decoded.points.len(), 2);
        assert_eq!(decoded.points[0].start_time_unix_nano, None);
        assert!(matches!(
            decoded.points[0].value,
            MetricValue::Histogram { sum: None, .. }
        ));
        assert!(matches!(
            decoded.points[1].value,
            MetricValue::Histogram { sum: Some(0.0), .. }
        ));
    }

    #[test]
    fn no_recorded_value_flag_keeps_the_point() {
        let decoded = decode_json(
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"flagged","gauge":{"dataPoints":[{"timeUnixNano":"1","asInt":"7","flags":1}]}}]}]}]}"#,
        );

        assert_eq!(decoded.points.len(), 1);
        assert!(decoded.points[0].no_recorded_value);
    }

    #[test]
    fn exemplar_ids_and_integer_value_survive() {
        let decoded = decode_json(
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"with.exemplar","gauge":{"dataPoints":[{"timeUnixNano":"10","asDouble":1.5,"exemplars":[{"filteredAttributes":[{"key":"filtered","value":{"stringValue":"yes"}}],"timeUnixNano":"9","traceId":"000102030405060708090a0b0c0d0e0f","spanId":"1011121314151617","asInt":"4"}]}]}}]}]}]}"#,
        );
        let exemplar = &decoded.points[0].exemplars[0];
        assert_eq!(exemplar.value, Some(Number::Int(4)));
        assert_eq!(exemplar.time_unix_nano, 9);
        assert_eq!(exemplar.trace_id, (0_u8..16).collect::<Vec<_>>());
        assert_eq!(exemplar.span_id, (16_u8..24).collect::<Vec<_>>());
        assert_eq!(
            attribute(&exemplar.filtered_attributes, "filtered"),
            Some(&AttributeValue::String("yes".to_string()))
        );
    }

    #[test]
    fn exponential_histogram_and_summary_keep_all_fields() {
        let request = request_with_metrics(vec![
            Metric {
                name: "exponential".to_string(),
                data: Some(Data::ExponentialHistogram(ExponentialHistogram {
                    aggregation_temporality: AggregationTemporality::Delta as i32,
                    data_points: vec![ExponentialHistogramDataPoint {
                        attributes: vec![proto_string("route", "/checkout")],
                        start_time_unix_nano: 10,
                        time_unix_nano: 20,
                        count: 8,
                        sum: Some(12.5),
                        scale: 3,
                        zero_count: 2,
                        positive: Some(Buckets {
                            offset: -2,
                            bucket_counts: vec![1, 3],
                        }),
                        negative: Some(Buckets {
                            offset: 4,
                            bucket_counts: vec![2],
                        }),
                        flags: 1,
                        exemplars: vec![ProtoExemplar {
                            time_unix_nano: 19,
                            value: Some(ProtoExemplarValue::AsDouble(2.5)),
                            ..Default::default()
                        }],
                        min: Some(-4.0),
                        max: Some(7.0),
                        zero_threshold: 0.01,
                    }],
                })),
                ..Default::default()
            },
            Metric {
                name: "summary".to_string(),
                data: Some(Data::Summary(Summary {
                    data_points: vec![SummaryDataPoint {
                        attributes: vec![proto_string("route", "/cart")],
                        start_time_unix_nano: 30,
                        time_unix_nano: 40,
                        count: 5,
                        sum: 15.0,
                        quantile_values: vec![
                            ValueAtQuantile {
                                quantile: 0.5,
                                value: 2.0,
                            },
                            ValueAtQuantile {
                                quantile: 0.99,
                                value: 7.5,
                            },
                        ],
                        flags: 1,
                    }],
                })),
                ..Default::default()
            },
        ]);

        let decoded = otlp_metrics_to_points(request);
        assert_eq!(decoded.points.len(), 2);
        assert_eq!(
            decoded.points[0].kind,
            MetricKind::ExponentialHistogram {
                temporality: Temporality::Delta,
            }
        );
        assert_eq!(decoded.points[0].start_time_unix_nano, Some(10));
        assert_eq!(decoded.points[0].time_unix_nano, 20);
        assert!(decoded.points[0].no_recorded_value);
        assert_eq!(
            decoded.points[0].exemplars[0].value,
            Some(Number::Double(2.5))
        );
        assert_eq!(
            decoded.points[0].value,
            MetricValue::ExponentialHistogram {
                count: 8,
                sum: Some(12.5),
                scale: 3,
                zero_count: 2,
                zero_threshold: 0.01,
                positive: Some(ExponentialBuckets {
                    offset: -2,
                    counts: vec![1, 3],
                }),
                negative: Some(ExponentialBuckets {
                    offset: 4,
                    counts: vec![2],
                }),
                min: Some(-4.0),
                max: Some(7.0),
            }
        );
        assert_eq!(decoded.points[1].kind, MetricKind::Summary);
        assert_eq!(decoded.points[1].start_time_unix_nano, Some(30));
        assert_eq!(decoded.points[1].time_unix_nano, 40);
        assert!(decoded.points[1].no_recorded_value);
        assert_eq!(
            decoded.points[1].value,
            MetricValue::Summary {
                count: 5,
                sum: 15.0,
                quantiles: vec![(0.5, 2.0), (0.99, 7.5)],
            }
        );
    }

    #[test]
    fn mixed_valid_and_invalid_points_report_first_reason() {
        let decoded = decode_json(
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"valid","gauge":{"dataPoints":[{"timeUnixNano":"1","asInt":"1"}]}},{"name":"bad.sum","sum":{"aggregationTemporality":"AGGREGATION_TEMPORALITY_UNSPECIFIED","dataPoints":[{"timeUnixNano":"2","asInt":"2"}]}},{"name":"bad.histogram","histogram":{"aggregationTemporality":"AGGREGATION_TEMPORALITY_DELTA","dataPoints":[{"timeUnixNano":"3","count":"3","bucketCounts":["1","1","1"],"explicitBounds":[1.0,2.0,3.0]}]}}]}]}]}"#,
        );

        assert_eq!(decoded.points.len(), 1);
        assert_eq!(decoded.rejected.rejected_data_points, 2);
        assert!(decoded.rejected.error_message.contains("temporality"));

        let response = export_metrics_service_success_response(&decoded);
        let partial = response.partial_success.as_ref().unwrap();
        assert_eq!(partial.rejected_data_points, 2);
        assert_eq!(partial.error_message, decoded.rejected.error_message);
        let bytes = encode_export_metrics_service_response_protobuf(&response);
        assert_eq!(
            ExportMetricsServiceResponse::decode(bytes.as_slice()).unwrap(),
            response
        );
    }

    #[test]
    fn malformed_metric_shapes_are_counted_per_data_point() {
        let decoded = decode_json(
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"","gauge":{"dataPoints":[{"timeUnixNano":"1","asInt":"1"},{"timeUnixNano":"2","asInt":"2"}]}},{"name":"missing.data"},{"name":"missing.time","gauge":{"dataPoints":[{"asInt":"3"}]}},{"name":"bad.scale","exponentialHistogram":{"aggregationTemporality":"AGGREGATION_TEMPORALITY_DELTA","dataPoints":[{"timeUnixNano":"4","scale":21}]}}]}]}]}"#,
        );

        assert!(decoded.points.is_empty());
        assert_eq!(decoded.rejected.rejected_data_points, 5);
        assert_eq!(decoded.rejected.error_message, "metric name is empty");
    }

    #[test]
    fn all_attribute_value_kinds_round_trip_typed() {
        let json = serde_json::json!({
            "resourceMetrics": [{
                "resource": { "attributes": [
                    { "key": "resource", "value": { "boolValue": true } }
                ]},
                "scopeMetrics": [{
                    "scope": {
                        "name": "scope",
                        "version": "1.2.3",
                        "attributes": [
                            { "key": "scope", "value": { "intValue": "9" } }
                        ]
                    },
                    "metrics": [{
                        "name": "attributes",
                        "gauge": { "dataPoints": [{
                            "timeUnixNano": "1",
                            "asInt": "1",
                            "attributes": [
                                { "key": "string", "value": { "stringValue": "value" } },
                                { "key": "bool", "value": { "boolValue": true } },
                                { "key": "int", "value": { "intValue": "-7" } },
                                { "key": "double", "value": { "doubleValue": 1.25 } },
                                { "key": "bytes", "value": { "bytesValue": "AQID" } },
                                { "key": "array", "value": { "arrayValue": { "values": [
                                    { "stringValue": "nested" }, { "intValue": "3" }
                                ]}}},
                                { "key": "kvlist", "value": { "kvlistValue": { "values": [
                                    { "key": "inside", "value": { "boolValue": false } }
                                ]}}}
                            ]
                        }]}
                    }]
                }]
            }]
        });
        let mut json = serde_json::to_vec(&json).unwrap();
        let request = parse_otlp_json(&mut json).unwrap();
        let first = otlp_metrics_to_points(request.clone());
        let protobuf =
            decode_export_metrics_service_request_protobuf(&request.encode_to_vec()).unwrap();
        let second = otlp_metrics_to_points(protobuf);

        assert_eq!(first.points, second.points);
        let point = &first.points[0];
        assert_eq!(point.scope_name, "scope");
        assert_eq!(point.scope_version, "1.2.3");
        assert_eq!(
            attribute(&point.resource_attributes, "resource"),
            Some(&AttributeValue::Bool(true))
        );
        assert_eq!(
            attribute(&point.scope_attributes, "scope"),
            Some(&AttributeValue::Int(9))
        );
        assert_eq!(
            attribute(&point.attributes, "string"),
            Some(&AttributeValue::String("value".to_string()))
        );
        assert_eq!(
            attribute(&point.attributes, "bool"),
            Some(&AttributeValue::Bool(true))
        );
        assert_eq!(
            attribute(&point.attributes, "int"),
            Some(&AttributeValue::Int(-7))
        );
        assert_eq!(
            attribute(&point.attributes, "double"),
            Some(&AttributeValue::Double(1.25))
        );
        assert_eq!(
            attribute(&point.attributes, "bytes"),
            Some(&AttributeValue::Bytes(vec![1, 2, 3]))
        );
        assert_eq!(
            attribute(&point.attributes, "array"),
            Some(&AttributeValue::Array(vec![
                Some(AttributeValue::String("nested".to_string())),
                Some(AttributeValue::Int(3)),
            ]))
        );
        assert_eq!(
            attribute(&point.attributes, "kvlist"),
            Some(&AttributeValue::KvList(vec![Attribute {
                key: "inside".to_string(),
                value: Some(AttributeValue::Bool(false)),
            }]))
        );
    }

    fn decode_json(json: &str) -> DecodedMetrics {
        let mut bytes = json.as_bytes().to_vec();
        let request = parse_otlp_json(&mut bytes).unwrap();
        otlp_metrics_to_points(request)
    }

    fn request_with_metrics(metrics: Vec<Metric>) -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![proto_string("service.name", "test")],
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    scope: Some(InstrumentationScope {
                        name: "tests".to_string(),
                        version: "1.0".to_string(),
                        attributes: vec![proto_string("scope.attr", "present")],
                        ..Default::default()
                    }),
                    metrics,
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    fn proto_string(key: &str, value: &str) -> ProtoKeyValue {
        ProtoKeyValue {
            key: key.to_string(),
            value: Some(ProtoAnyValue {
                value: Some(ProtoAttributeValue::StringValue(value.to_string())),
            }),
            ..Default::default()
        }
    }

    fn attribute<'a>(attributes: &'a [Attribute], key: &str) -> Option<&'a AttributeValue> {
        attributes
            .iter()
            .find(|attribute| attribute.key == key)
            .and_then(|attribute| attribute.value.as_ref())
    }
}
