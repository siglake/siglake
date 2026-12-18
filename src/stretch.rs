//! Rewrite a payload file so that its records' times span many days.
//!
//! The datasets each cover a few seconds or hours of one day, which never
//! exercises a table divided by day. `time_unix_nano` is a fixed 64-bit field,
//! so it can be rewritten in place without re-encoding anything around it:
//! every time is moved along the line from the file's first time, keeping the
//! order of the records.

use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::Args;

use crate::batch::DAY_NS;
use crate::bench::compress;
use crate::payload_file::{Encoding, PayloadFile, PayloadWriter};
use crate::pb::{PbResult, Reader, Value};

#[derive(Args, Debug)]
pub struct StretchArgs {
    /// Uncompressed payload file to read.
    #[arg(long)]
    pub payloads: PathBuf,
    /// Payload file to write.
    #[arg(long)]
    pub out: PathBuf,
    /// Days the rewritten file's times span.
    #[arg(long)]
    pub days: f64,
    /// Compress each request body of the output: none, gzip or zstd.
    #[arg(long, default_value = "none")]
    pub encoding: Encoding,
}

/// Where each log record's `time_unix_nano` value starts within `payload`.
fn time_offsets(payload: &[u8], out: &mut Vec<usize>) -> PbResult<()> {
    let base = payload.as_ptr() as usize;
    let mut request = Reader::new(payload);
    while let Some(field) = request.next()? {
        let (1, Value::Bytes(resource_logs)) = field else { continue };
        let mut resource_logs = Reader::new(resource_logs);
        while let Some(field) = resource_logs.next()? {
            let (2, Value::Bytes(scope_logs)) = field else { continue };
            let mut scope_logs = Reader::new(scope_logs);
            while let Some(field) = scope_logs.next()? {
                let (2, Value::Bytes(record)) = field else { continue };
                let start = record.as_ptr() as usize - base;
                let mut reader = Reader::new(record);
                loop {
                    let at = reader.position();
                    match reader.next()? {
                        // Field 1 as fixed64 has a one-byte tag.
                        Some((1, Value::Fixed64(_))) => out.push(start + at + 1),
                        Some(_) => {}
                        None => break,
                    }
                }
            }
        }
    }
    Ok(())
}

fn time_at(payload: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(payload[offset..offset + 8].try_into().expect("eight bytes"))
}

pub fn run_stretch(args: StretchArgs) -> Result<()> {
    let payloads = PayloadFile::open(&args.payloads)?;
    if payloads.encoding != Encoding::Identity {
        bail!("this reads uncompressed payload files; {} is {:?}", args.payloads.display(), payloads.encoding);
    }
    let mut offsets = Vec::new();
    let (mut first, mut last) = (u64::MAX, 0u64);
    for i in 0..payloads.len() {
        let body = payloads.frame(i).body;
        offsets.clear();
        time_offsets(&body, &mut offsets).with_context(|| format!("request {i}"))?;
        for &offset in &offsets {
            let t = time_at(&body, offset);
            first = first.min(t);
            last = last.max(t);
        }
    }
    if first >= last {
        bail!("the file's records all carry one time, or none");
    }
    let factor = args.days * DAY_NS as f64 / (last - first) as f64;

    let mut writer = PayloadWriter::create(&args.out, args.encoding)?;
    let mut rows = 0u64;
    for i in 0..payloads.len() {
        let frame = payloads.frame(i);
        let mut body = frame.body.to_vec();
        offsets.clear();
        time_offsets(&body, &mut offsets).with_context(|| format!("request {i}"))?;
        for &offset in &offsets {
            let moved = first + ((time_at(&body, offset) - first) as f64 * factor) as u64;
            body[offset..offset + 8].copy_from_slice(&moved.to_le_bytes());
        }
        rows += frame.rows as u64;
        let raw_len = body.len() as u32;
        let stored = if args.encoding == Encoding::Identity { body } else { compress(args.encoding, &body)? };
        writer.write(&stored, frame.rows, raw_len)?;
    }
    let requests = writer.frames;
    writer.finish()?;
    println!(
        "{}",
        serde_json::json!({
            "out": args.out,
            "requests": requests,
            "rows": rows,
            "first_time_ns": first,
            "seconds_before": (last - first) as f64 / 1e9,
            "days_after": args.days,
            "first_day": first as i64 / DAY_NS,
            "last_day": (first as f64 + (last - first) as f64 * factor) as i64 / DAY_NS,
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue};
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use prost::Message;

    #[test]
    fn finds_each_records_time_where_it_lies() {
        let record = |t: u64| LogRecord {
            time_unix_nano: t,
            observed_time_unix_nano: 77,
            body: Some(AnyValue { value: Some(any_value::Value::StringValue("x".repeat(200))) }),
            ..Default::default()
        };
        let request = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: None,
                scope_logs: vec![ScopeLogs { scope: None, log_records: vec![record(5), record(0), record(u64::MAX / 3)], schema_url: String::new() }],
                schema_url: String::new(),
            }],
        };
        let mut payload = request.encode_to_vec();
        let mut offsets = Vec::new();
        time_offsets(&payload, &mut offsets).unwrap();
        // A record without a time has no field to rewrite.
        assert_eq!(offsets.iter().map(|&o| time_at(&payload, o)).collect::<Vec<_>>(), vec![5, u64::MAX / 3]);

        payload[offsets[0]..offsets[0] + 8].copy_from_slice(&9_000u64.to_le_bytes());
        let rewritten = ExportLogsServiceRequest::decode(payload.as_slice()).unwrap();
        let records = &rewritten.resource_logs[0].scope_logs[0].log_records;
        assert_eq!((records[0].time_unix_nano, records[0].observed_time_unix_nano), (9_000, 77));
        assert_eq!(records[2].time_unix_nano, u64::MAX / 3);
    }
}
