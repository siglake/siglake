//! Move the times of an export request to now.
//!
//! A payload file holds requests as they were made, so a load that replays
//! one for hours sends the same span of time over and over, and nothing
//! that depends on time going by is exercised: the newest rows, a table's
//! days, what retention takes away. The times of an OTLP request are fixed
//! 64-bit fields, so they are rewritten where they lie without re-encoding
//! anything around them ([`crate::stretch`] does the same to a file): every
//! time of a request is moved by one amount, which puts its latest at now.
//! What lay between two times of a request, a span's duration or a series'
//! start before its point, stays as it was.
//!
//! Moved: a log record's time and observed time; a span's start and end and
//! its events' times; a data point's start and time, of every kind of
//! metric. An exemplar's time is left where it is.

use crate::batch::Signal;
use crate::pb::{PbResult, Reader, Value};

/// Each message of `message` under `field`.
fn each<'a>(message: &'a [u8], field: u32, mut then: impl FnMut(&'a [u8]) -> PbResult<()>) -> PbResult<()> {
    let mut reader = Reader::new(message);
    while let Some(got) = reader.next()? {
        if let (at, Value::Bytes(inner)) = got {
            if at == field {
                then(inner)?;
            }
        }
    }
    Ok(())
}

/// Where the values of the fixed 64-bit `fields` of `message` start within
/// the payload that begins at `base`. Each field's number is under 16, so
/// its tag is one byte.
fn fixed_at(base: usize, message: &[u8], fields: &[u32], out: &mut Vec<usize>) -> PbResult<()> {
    let start = message.as_ptr() as usize - base;
    let mut reader = Reader::new(message);
    loop {
        let at = reader.position();
        match reader.next()? {
            Some((field, Value::Fixed64(_))) if fields.contains(&field) => out.push(start + at + 1),
            Some(_) => {}
            None => return Ok(()),
        }
    }
}

/// Where each time of an export request of the kind `signal` starts within
/// `payload`.
pub fn time_offsets(signal: Signal, payload: &[u8], out: &mut Vec<usize>) -> PbResult<()> {
    let base = payload.as_ptr() as usize;
    // Resource, then scope, then the rows: fields 1, 2 and 2 of all three.
    each(payload, 1, |resource| {
        each(resource, 2, |scope| {
            each(scope, 2, |row| match signal {
                // time_unix_nano and observed_time_unix_nano.
                Signal::Logs => fixed_at(base, row, &[1, 11], out),
                // start_time_unix_nano and end_time_unix_nano, and each event's time_unix_nano.
                Signal::Traces => {
                    fixed_at(base, row, &[7, 8], out)?;
                    each(row, 11, |event| fixed_at(base, event, &[1], out))
                }
                // A metric's gauge, sum, histogram, exponential histogram or
                // summary; of each of its data points, start_time_unix_nano
                // and time_unix_nano.
                Signal::Metrics => {
                    for data in [5, 7, 9, 10, 11] {
                        each(row, data, |points| each(points, 1, |point| fixed_at(base, point, &[2, 3], out)))?;
                    }
                    Ok(())
                }
            })
        })
    })
}

fn time_at(payload: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(payload[offset..offset + 8].try_into().expect("eight bytes"))
}

/// Move every time at `offsets` by one amount, which puts the latest of
/// them at `now_ns`.
pub fn to_now(payload: &mut [u8], offsets: &[usize], now_ns: u64) {
    to_now_within(payload, offsets, now_ns, None);
}

/// As [`to_now`], and with `within_ns` no time is left farther than that
/// before the latest: where the earliest would be, every time's distance
/// from the latest is made smaller in the one proportion that puts the
/// earliest that far before it, so the order of the times stays. A payload
/// file's request may hold rows a day apart, where a sender's are moments
/// old.
pub fn to_now_within(payload: &mut [u8], offsets: &[usize], now_ns: u64, within_ns: Option<u64>) {
    let Some(latest) = offsets.iter().map(|&offset| time_at(payload, offset)).max() else { return };
    let span = latest - offsets.iter().map(|&offset| time_at(payload, offset)).min().unwrap_or(latest);
    let nearer = within_ns.filter(|&within| span > within);
    for &offset in offsets {
        let before = latest - time_at(payload, offset);
        let before = nearer.map_or(before, |within| (u128::from(before) * u128::from(within) / u128::from(span)) as u64);
        payload[offset..offset + 8].copy_from_slice(&now_ns.wrapping_sub(before).to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    const NOW: u64 = 1_800_000_000_000_000_000;

    fn moved(signal: Signal, mut payload: Vec<u8>) -> (usize, Vec<u8>) {
        let mut offsets = Vec::new();
        time_offsets(signal, &payload, &mut offsets).unwrap();
        to_now(&mut payload, &offsets, NOW);
        (offsets.len(), payload)
    }

    #[test]
    fn times_far_before_the_latest_are_brought_within_a_span_of_it() {
        let at = |times: &[u64], within: Option<u64>| {
            let mut payload: Vec<u8> = times.iter().flat_map(|time| time.to_le_bytes()).collect();
            let offsets: Vec<usize> = (0..times.len()).map(|i| i * 8).collect();
            to_now_within(&mut payload, &offsets, NOW, within);
            offsets.iter().map(|&offset| time_at(&payload, offset)).collect::<Vec<u64>>()
        };
        let day = 86_400_000_000_000u64;
        let times = [5 * day, 4 * day, 5 * day - 1_000, 4 * day + day / 2];
        // With no span given, and with one the times are within already,
        // each keeps its distance from the latest.
        let kept = vec![NOW, NOW - day, NOW - 1_000, NOW - day / 2];
        assert_eq!(at(&times, None), kept);
        assert_eq!(at(&times, Some(day)), kept);
        assert_eq!(at(&times, Some(2 * day)), kept);
        // A day brought within ten seconds: the earliest ten seconds before
        // the latest, the one in the middle five, and the order as it was.
        let second = 1_000_000_000u64;
        assert_eq!(at(&times, Some(10 * second)), vec![NOW, NOW - 10 * second, NOW, NOW - 5 * second]);
        assert_eq!(at(&[7, 7, 7], Some(0)), vec![NOW, NOW, NOW]);
        assert_eq!(at(&[], Some(second)), Vec::<u64>::new());
    }

    #[test]
    fn a_log_records_times_are_moved_and_what_lay_between_them_stays() {
        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
        use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue};
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
        let record = |time: u64, observed: u64| LogRecord {
            time_unix_nano: time,
            observed_time_unix_nano: observed,
            body: Some(AnyValue { value: Some(any_value::Value::StringValue("x".repeat(300))) }),
            ..Default::default()
        };
        let scope = |records| ScopeLogs { log_records: records, ..Default::default() };
        let request = ExportLogsServiceRequest {
            resource_logs: vec![
                ResourceLogs { scope_logs: vec![scope(vec![record(1_000, 1_005), record(0, 0)]), scope(vec![record(4_000, 0)])], ..Default::default() },
                ResourceLogs { scope_logs: vec![scope(vec![record(2_500, 2_600)])], ..Default::default() },
            ],
        };
        // A record with no time has no field to move.
        let (found, payload) = moved(Signal::Logs, request.encode_to_vec());
        assert_eq!(found, 5);
        let after = ExportLogsServiceRequest::decode(payload.as_slice()).unwrap();
        let times: Vec<(u64, u64)> = after.resource_logs.iter().flat_map(|r| &r.scope_logs).flat_map(|s| &s.log_records).map(|r| (r.time_unix_nano, r.observed_time_unix_nano)).collect();
        assert_eq!(times, vec![(NOW - 3_000, NOW - 2_995), (0, 0), (NOW, 0), (NOW - 1_500, NOW - 1_400)]);
        assert_eq!(after.resource_logs[0].scope_logs[0].log_records[0].body, request.resource_logs[0].scope_logs[0].log_records[0].body);
    }

    #[test]
    fn a_spans_start_end_and_events_are_moved_together() {
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
        use opentelemetry_proto::tonic::trace::v1::{span::Event, ResourceSpans, ScopeSpans, Span};
        let span = |start: u64, end: u64, event: u64| Span {
            trace_id: vec![7; 16],
            span_id: vec![3; 8],
            name: "GET /".into(),
            start_time_unix_nano: start,
            end_time_unix_nano: end,
            events: vec![Event { time_unix_nano: event, name: "retry".into(), ..Default::default() }],
            ..Default::default()
        };
        let request = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans { scope_spans: vec![ScopeSpans { spans: vec![span(10_000, 10_900, 10_400), span(10_100, 12_000, 11_000)], ..Default::default() }], ..Default::default() }],
        };
        let (found, payload) = moved(Signal::Traces, request.encode_to_vec());
        assert_eq!(found, 6);
        let after = ExportTraceServiceRequest::decode(payload.as_slice()).unwrap();
        let spans = &after.resource_spans[0].scope_spans[0].spans;
        let times: Vec<(u64, u64, u64)> = spans.iter().map(|s| (s.start_time_unix_nano, s.end_time_unix_nano, s.events[0].time_unix_nano)).collect();
        assert_eq!(times, vec![(NOW - 2_000, NOW - 1_100, NOW - 1_600), (NOW - 1_900, NOW, NOW - 1_000)]);
        assert_eq!((spans[0].trace_id.as_slice(), spans[0].name.as_str()), (&[7u8; 16][..], "GET /"));
    }

    #[test]
    fn a_data_points_start_and_time_are_moved_whatever_kind_its_metric_is() {
        use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
        use opentelemetry_proto::tonic::metrics::v1::{metric, number_data_point, Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, Summary, SummaryDataPoint};
        let number = |start: u64, time: u64| NumberDataPoint { start_time_unix_nano: start, time_unix_nano: time, value: Some(number_data_point::Value::AsDouble(1.5)), ..Default::default() };
        let metric = |name: &str, data| Metric { name: name.into(), data: Some(data), ..Default::default() };
        let request = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![
                        metric("depth", metric::Data::Gauge(Gauge { data_points: vec![number(0, 5_000), number(0, 6_000)] })),
                        metric("requests", metric::Data::Sum(Sum { data_points: vec![number(1_000, 6_000)], ..Default::default() })),
                        metric("latency", metric::Data::Histogram(Histogram { data_points: vec![HistogramDataPoint { start_time_unix_nano: 1_000, time_unix_nano: 5_500, count: 3, ..Default::default() }], ..Default::default() })),
                        metric("pause", metric::Data::Summary(Summary { data_points: vec![SummaryDataPoint { start_time_unix_nano: 2_000, time_unix_nano: 4_000, count: 2, ..Default::default() }] })),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let (found, payload) = moved(Signal::Metrics, request.encode_to_vec());
        assert_eq!(found, 8);
        let after = ExportMetricsServiceRequest::decode(payload.as_slice()).unwrap();
        let metrics = &after.resource_metrics[0].scope_metrics[0].metrics;
        let Some(metric::Data::Gauge(gauge)) = &metrics[0].data else { panic!("a gauge") };
        assert_eq!(gauge.data_points.iter().map(|p| (p.start_time_unix_nano, p.time_unix_nano)).collect::<Vec<_>>(), vec![(0, NOW - 1_000), (0, NOW)]);
        assert_eq!(gauge.data_points[0].value, Some(number_data_point::Value::AsDouble(1.5)));
        let Some(metric::Data::Sum(sum)) = &metrics[1].data else { panic!("a sum") };
        assert_eq!((sum.data_points[0].start_time_unix_nano, sum.data_points[0].time_unix_nano), (NOW - 5_000, NOW));
        let Some(metric::Data::Histogram(histogram)) = &metrics[2].data else { panic!("a histogram") };
        assert_eq!((histogram.data_points[0].start_time_unix_nano, histogram.data_points[0].time_unix_nano, histogram.data_points[0].count), (NOW - 5_000, NOW - 500, 3));
        let Some(metric::Data::Summary(summary)) = &metrics[3].data else { panic!("a summary") };
        assert_eq!((summary.data_points[0].start_time_unix_nano, summary.data_points[0].time_unix_nano), (NOW - 4_000, NOW - 2_000));
    }

    #[test]
    fn a_request_of_no_rows_is_left_as_it_is() {
        let (found, payload) = moved(Signal::Logs, Vec::new());
        assert_eq!((found, payload.len()), (0, 0));
    }
}
