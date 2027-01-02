//! `siglake prep-ndjson`: turn JSON log documents into OTLP requests.
//!
//! The benchmark corpora that stress an ingest path hardest are NDJSON: one
//! JSON object per line, with nested objects for the host, the agent, the
//! cloud account and so on. As OTLP, the fields that describe the sender
//! become resource attributes and the rest become log record attributes.
//! When those sender fields vary from document to document, as they do in
//! these corpora, nearly every record carries its own resource, which is the
//! opposite of the Hippodrome data and much harder on the encoder.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use clap::Args;
use serde_json::Value;

use crate::bench::compress;
use crate::otlp::enc;
use crate::payload_file::{Encoding, PayloadWriter};
use crate::pb::put_bytes;

#[derive(Args, Debug, Clone)]
pub struct NdjsonArgs {
    /// NDJSON files, plain or gzip-compressed (.gz, all members).
    #[arg(long, num_args = 1.., required = true)]
    pub input: Vec<PathBuf>,
    /// Payload file to write.
    #[arg(long)]
    pub out: PathBuf,
    /// Documents per request.
    #[arg(long, default_value_t = 2000)]
    pub batch_rows: usize,
    /// Request body compression: none, gzip or zstd.
    #[arg(long, default_value = "none")]
    pub encoding: Encoding,
    #[arg(long, default_value_t = 8)]
    pub threads: usize,
    /// Top-level keys that describe the sender. Their fields become resource
    /// attributes; every other field becomes a log record attribute.
    #[arg(long, value_delimiter = ',', default_value = "service,region,agent,cloud,host")]
    pub resource_keys: Vec<String>,
    /// Resource attributes to store under another name, as `from=to`, where
    /// `from` is the flattened dotted key. For corpora whose sender fields
    /// are not named the OTel way: `beat.hostname=host.name`.
    #[arg(long, value_delimiter = ',')]
    pub rename: Vec<String>,
    /// Field holding the time: epoch seconds, or RFC 3339 with Z or a numeric offset.
    /// Earliest: 1970-01-01T00:00:00.000000001Z. Zero means missing in OTLP.
    #[arg(long, default_value = "timestamp")]
    pub timestamp_field: String,
    #[arg(long, default_value = "message")]
    pub body_field: String,
    /// Build the body from other fields instead: text in which each
    /// `{dotted.path}` is replaced by that field's value, or `-` when the
    /// field is absent. The fields stay in the document. Use this to send
    /// parsed access logs with the original log line as the body.
    #[arg(long)]
    pub body_template: Option<String>,
    #[arg(long, default_value = "level")]
    pub severity_field: String,
    /// Top-level field to take as `service.name` even if not listed in
    /// --resource-keys. Unless given, rename `service` among the resource keys.
    #[arg(long)]
    pub service_field: Option<String>,
    /// Dotted path of the hex trace id.
    #[arg(long, default_value = "trace.id")]
    pub trace_id_field: String,
    /// Dotted path of the hex span id.
    #[arg(long, default_value = "trace.span_id")]
    pub span_id_field: String,
    /// Stop after this many documents per input file.
    #[arg(long)]
    pub max_docs_per_file: Option<u64>,
}

fn hex(s: &str, out: &mut Vec<u8>) -> bool {
    out.clear();
    if s.len() % 2 != 0 {
        return false;
    }
    for pair in s.as_bytes().chunks(2) {
        let nibble = |c: u8| (c as char).to_digit(16);
        match (nibble(pair[0]), nibble(pair[1])) {
            (Some(hi), Some(lo)) => out.push((hi * 16 + lo) as u8),
            _ => return false,
        }
    }
    true
}

/// Validate the calendar date and apply its offset before checking the epoch.
fn rfc3339_ns(s: &str) -> Option<u64> {
    let time = chrono::DateTime::parse_from_rfc3339(s).ok()?;
    // Chrono represents :60 as an extra second of nanoseconds. Do not
    // silently turn it into the next minute in the Unix timestamp.
    if time.timestamp_subsec_nanos() >= 1_000_000_000 {
        return None;
    }
    u64::try_from(time.timestamp_nanos_opt()?).ok()
}

// The JSON parser has already checked the number's syntax. Move the decimal
// point to nanoseconds before reading the digits, dropping finer fractions
// as for RFC 3339. The reader stores nanoseconds in a signed 64-bit column.
fn decimal_ns(text: &str) -> Option<u64> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().ok()?),
        None => (text, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let places = usize::try_from(whole.len() as i64 + 9 + i64::from(exponent)).ok()?;
    let digits = whole.bytes().chain(fraction.bytes());
    let zeros = places.saturating_sub(whole.len() + fraction.len());
    let mut ns = 0i64;
    for digit in digits.take(places) {
        let digit = (digit as char).to_digit(10)?; // also rejects a leading minus
        ns = ns.checked_mul(10)?.checked_add(i64::from(digit))?;
    }
    let scale = 10i64.checked_pow(zeros.try_into().ok()?)?;
    Some(ns.checked_mul(scale)? as u64)
}

// Only a decimal or exponent needs a second look at the line. Follow the
// same dotted path and last-key-wins rule as `take`, including escaped keys.
fn raw_number<'a>(line: &'a [u8], path: &str) -> Result<&'a str> {
    use serde_json::value::RawValue;
    // Skip other fields without allocating keys for the common case. A
    // duplicate timestamp fails this fast path and uses the map below.
    #[derive(serde::Deserialize)]
    struct Time<'a> {
        #[serde(borrow)]
        timestamp: &'a RawValue,
    }
    if path == "timestamp" {
        if let Ok(time) = serde_json::from_slice::<Time>(line) {
            return Ok(time.timestamp.get());
        }
    }
    let mut raw = std::str::from_utf8(line)?;
    for key in path.split('.') {
        let object: BTreeMap<String, &RawValue> = serde_json::from_str(raw)?;
        raw = object.get(key).context("missing timestamp")?.get();
    }
    Ok(raw)
}

fn timestamp_ns(line: &[u8], path: &str, value: Value) -> Result<u64> {
    let ns = match value {
        Value::Number(n) if n.is_f64() => {
            let text = raw_number(line, path)?;
            decimal_ns(text).with_context(|| format!("unparsed timestamp {text}"))?
        }
        Value::Number(n) => n.as_u64()
            .and_then(|s| s.checked_mul(1_000_000_000))
            .filter(|&ns| ns <= i64::MAX as u64)
            .with_context(|| format!("unparsed timestamp {n}"))?,
        Value::String(s) => rfc3339_ns(&s).with_context(|| format!("unparsed timestamp {s:?}"))?,
        _ => return Ok(0),
    };
    if ns == 0 {
        return Err(anyhow!("unparsed timestamp: OTLP reserves zero for missing time; earliest is 1970-01-01T00:00:00.000000001Z"));
    }
    Ok(ns)
}

fn severity_number(text: &str) -> u32 {
    match text.to_ascii_lowercase().as_str() {
        "trace" => 1,
        "debug" => 5,
        "info" | "information" | "notice" => 9,
        "warn" | "warning" => 13,
        "error" | "err" => 17,
        "fatal" | "critical" | "crit" | "alert" | "emerg" => 21,
        _ => 0,
    }
}

/// Append `value` as one or more `KeyValue` fields, flattening objects into
/// dotted keys. A flattened key found in `renames` is stored under its new name.
fn put_attrs(out: &mut Vec<u8>, field: u32, key: &mut String, value: &Value, any: &mut Vec<u8>, renames: &HashMap<String, String>) {
    any.clear();
    match value {
        Value::Null => return,
        Value::Object(map) => {
            let base = key.len();
            for (k, v) in map {
                if base > 0 {
                    key.push('.');
                }
                key.push_str(k);
                put_attrs(out, field, key, v, any, renames);
                key.truncate(base);
            }
            return;
        }
        Value::String(s) => enc::any_string(any, s.as_bytes()),
        Value::Bool(b) => enc::any_bool(any, *b),
        Value::Number(n) => match n.as_i64() {
            Some(i) => enc::any_int(any, i),
            None => enc::any_double(any, n.as_f64().unwrap_or(0.0)),
        },
        // Arrays keep their JSON text.
        Value::Array(_) => enc::any_string(any, value.to_string().as_bytes()),
    }
    let name = renames.get(key.as_str()).map_or(key.as_str(), String::as_str);
    enc::key_any(out, field, name.as_bytes(), any);
}

/// A body template, split into literal text and field paths.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Text(String),
    Field(String),
}

fn parse_template(template: &str) -> Result<Vec<Part>> {
    let mut parts = Vec::new();
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        if open > 0 {
            parts.push(Part::Text(rest[..open].to_string()));
        }
        let close = rest[open..].find('}').with_context(|| format!("unclosed {{ in body template {template:?}"))? + open;
        parts.push(Part::Field(rest[open + 1..close].to_string()));
        rest = &rest[close + 1..];
    }
    if !rest.is_empty() {
        parts.push(Part::Text(rest.to_string()));
    }
    Ok(parts)
}

fn lookup<'a>(doc: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.').try_fold(doc, |value, key| value.get(key))
}

fn render(parts: &[Part], doc: &Value, out: &mut String) {
    use std::fmt::Write;
    out.clear();
    for part in parts {
        match part {
            Part::Text(text) => out.push_str(text),
            Part::Field(path) => match lookup(doc, path) {
                Some(Value::String(s)) => out.push_str(s),
                Some(Value::Null) | None => out.push('-'),
                Some(other) => write!(out, "{other}").expect("write to a string"),
            },
        }
    }
}

/// Remove the value at a dotted path, dropping objects it leaves empty.
fn take(doc: &mut Value, path: &str) -> Option<Value> {
    match path.split_once('.') {
        None => doc.as_object_mut()?.remove(path),
        Some((head, rest)) => {
            let child = doc.get_mut(head)?;
            let taken = take(child, rest);
            if child.as_object().is_some_and(|m| m.is_empty()) {
                doc.as_object_mut()?.remove(head);
            }
            taken
        }
    }
}

struct Group {
    resource: Vec<u8>,
    records: Vec<u8>,
}

/// Builds requests from documents, grouping records by resource.
struct RequestBuilder<'a> {
    args: &'a NdjsonArgs,
    template: Option<Vec<Part>>,
    renames: HashMap<String, String>,
    no_renames: HashMap<String, String>,
    index: HashMap<Vec<u8>, usize>,
    groups: Vec<Group>,
    docs: usize,
    // Scratch.
    resource: Vec<u8>,
    record: Vec<u8>,
    any: Vec<u8>,
    key: String,
    trace: Vec<u8>,
    span: Vec<u8>,
    resources_seen: u64,
}

impl<'a> RequestBuilder<'a> {
    fn new(args: &'a NdjsonArgs) -> Result<Self> {
        let mut renames = HashMap::new();
        for pair in &args.rename {
            let (from, to) = pair.split_once('=').with_context(|| format!("--rename wants from=to, got {pair:?}"))?;
            renames.insert(from.to_string(), to.to_string());
        }
        Ok(RequestBuilder {
            args,
            renames,
            no_renames: HashMap::new(),
            template: args.body_template.as_deref().map(parse_template).transpose()?,
            index: HashMap::new(),
            groups: Vec::new(),
            docs: 0,
            resource: Vec::new(),
            record: Vec::new(),
            any: Vec::new(),
            key: String::new(),
            trace: Vec::new(),
            span: Vec::new(),
            resources_seen: 0,
        })
    }

    fn add(&mut self, line: &[u8]) -> Result<()> {
        let mut doc: Value = serde_json::from_slice(line).context("bad JSON line")?;
        let a = self.args;
        // Before anything is taken out: the template may name any field.
        let mut templated = String::new();
        if let Some(parts) = &self.template {
            render(parts, &doc, &mut templated);
        }
        let time = match take(&mut doc, &a.timestamp_field) {
            Some(value) => timestamp_ns(line, &a.timestamp_field, value)?,
            None => 0,
        };
        let body = match (&self.template, take(&mut doc, &a.body_field)) {
            (Some(_), _) => templated,
            (None, Some(Value::String(s))) => s,
            (None, Some(other)) => other.to_string(),
            (None, None) => String::new(),
        };
        let severity = match take(&mut doc, &a.severity_field) {
            Some(Value::String(s)) => s,
            _ => String::new(),
        };
        let trace_ok = matches!(take(&mut doc, &a.trace_id_field), Some(Value::String(s)) if hex(&s, &mut self.trace) && self.trace.len() == 16);
        let span_ok = matches!(take(&mut doc, &a.span_id_field), Some(Value::String(s)) if hex(&s, &mut self.span) && self.span.len() == 8);

        // Resource { attributes = 1 }
        self.resource.clear();
        let service = a.service_field.as_deref().unwrap_or("service");
        // Taking a key removes it, so an explicitly listed service is emitted once.
        for name in a.resource_keys.iter().chain(&a.service_field) {
            let Some(value) = doc.as_object_mut().and_then(|m| m.remove(name)) else { continue };
            self.key.clear();
            self.key.push_str(if name == service { "service.name" } else { name });
            put_attrs(&mut self.resource, 1, &mut self.key, &value, &mut self.any, &self.renames);
        }

        self.record.clear();
        enc::record_start(
            &mut self.record,
            &enc::Record {
                time_unix_nano: time,
                observed_time_unix_nano: 0,
                severity_number: severity_number(&severity),
                severity_text: severity.as_bytes(),
                body: body.as_bytes(),
                flags: 0,
                trace_id: if trace_ok { &self.trace } else { &[] },
                span_id: if span_ok { &self.span } else { &[] },
            },
        );
        self.key.clear();
        put_attrs(&mut self.record, 6, &mut self.key, &doc, &mut self.any, &self.no_renames);

        let group = match self.index.get(&self.resource) {
            Some(&g) => g,
            None => {
                let g = self.groups.len();
                self.index.insert(self.resource.clone(), g);
                self.groups.push(Group { resource: self.resource.clone(), records: Vec::new() });
                g
            }
        };
        put_bytes(&mut self.groups[group].records, 2, &self.record);
        self.docs += 1;
        Ok(())
    }

    /// The buffered documents as one `ExportLogsServiceRequest`.
    fn finish(&mut self) -> (Vec<u8>, u32) {
        let mut out = Vec::new();
        let (mut rl, mut res) = (Vec::new(), Vec::new());
        for group in &self.groups {
            rl.clear();
            res.clear();
            res.extend_from_slice(&group.resource);
            put_bytes(&mut rl, 1, &res);
            // ScopeLogs { log_records = 2 }: the records are already framed.
            put_bytes(&mut rl, 2, &group.records);
            put_bytes(&mut out, 1, &rl);
        }
        let docs = self.docs as u32;
        self.resources_seen += self.groups.len() as u64;
        self.index.clear();
        self.groups.clear();
        self.docs = 0;
        (out, docs)
    }
}

fn read_input(path: &Path) -> Result<Bytes> {
    let raw = Bytes::from(std::fs::read(path).with_context(|| format!("read {}", path.display()))?);
    if path.extension().is_none_or(|e| e != "gz") {
        return Ok(raw);
    }
    // A file may be several members. The last trailer sizes only the last one.
    let limit = crate::wire::held_at_most(&raw);
    crate::wire::inflate(Encoding::Gzip, raw, limit).map_err(|e| anyhow!("{}: gzip: {e:?}", path.display()))
}

type Frames = Vec<(Vec<u8>, u32, u32)>;

pub fn run_prep_ndjson(args: NdjsonArgs) -> Result<()> {
    let started = Instant::now();
    let args = Arc::new(args);
    let next = Arc::new(AtomicUsize::new(0));
    let resources = Arc::new(AtomicU64::new(0));
    let (tx, rx) = flume::bounded::<(usize, Frames)>(2);
    let mut handles = Vec::new();
    for _ in 0..args.threads.clamp(1, args.input.len()) {
        let (args, next, resources, tx) = (args.clone(), next.clone(), resources.clone(), tx.clone());
        handles.push(std::thread::spawn(move || -> Result<()> {
            loop {
                let i = next.fetch_add(1, Relaxed);
                let Some(path) = args.input.get(i) else { return Ok(()) };
                let data = read_input(path)?;
                let mut builder = RequestBuilder::new(&args)?;
                let mut frames: Frames = Vec::new();
                let mut emit = |builder: &mut RequestBuilder<'_>| -> Result<()> {
                    let (payload, docs) = builder.finish();
                    let raw_len = payload.len() as u32;
                    let body = if args.encoding == Encoding::Identity { payload } else { compress(args.encoding, &payload)? };
                    frames.push((body, docs, raw_len));
                    Ok(())
                };
                let mut docs = 0u64;
                for line in data.split(|&b| b == b'\n') {
                    if line.iter().all(u8::is_ascii_whitespace) {
                        continue;
                    }
                    if args.max_docs_per_file.is_some_and(|max| docs >= max) {
                        break;
                    }
                    builder.add(line).with_context(|| path.display().to_string())?;
                    docs += 1;
                    if builder.docs >= args.batch_rows {
                        emit(&mut builder)?;
                    }
                }
                if builder.docs > 0 {
                    emit(&mut builder)?;
                }
                resources.fetch_add(builder.resources_seen, Relaxed);
                if tx.send((i, frames)).is_err() {
                    return Ok(());
                }
            }
        }));
    }
    drop(tx);

    let mut writer = PayloadWriter::create(&args.out, args.encoding)?;
    let mut waiting: BTreeMap<usize, Frames> = BTreeMap::new();
    let (mut want, mut rows, mut raw) = (0usize, 0u64, 0u64);
    for (i, frames) in rx {
        waiting.insert(i, frames);
        while let Some(frames) = waiting.remove(&want) {
            for (body, docs, raw_len) in &frames {
                rows += *docs as u64;
                raw += *raw_len as u64;
                writer.write(body, *docs, *raw_len)?;
            }
            want += 1;
        }
    }
    for h in handles {
        h.join().map_err(|_| anyhow!("converter thread panicked"))??;
    }
    let (requests, stored) = (writer.frames, writer.bytes);
    writer.finish()?;
    let secs = started.elapsed().as_secs_f64();
    println!(
        "{}",
        serde_json::json!({
            "out": args.out,
            "files": args.input.len(),
            "rows": rows,
            "requests": requests,
            "otlp_bytes": raw,
            "otlp_bytes_per_row": raw as f64 / rows.max(1) as f64,
            "resources_per_request": resources.load(Relaxed) as f64 / requests.max(1) as f64,
            "stored_bytes": stored,
            "seconds": secs,
            "rows_per_s": rows as f64 / secs,
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::LogBatchBuilder;
    use crate::otlp::Decoder;
    use arrow::array::{Array, AsArray};
    use clap::Parser;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: NdjsonArgs,
    }

    #[test]
    fn parses_rfc3339() {
        assert_eq!(rfc3339_ns("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(rfc3339_ns("2023-01-01T07:58:37.000Z"), Some(1_672_559_917_000_000_000));
        assert_eq!(rfc3339_ns("2024-02-29T23:59:59.5Z"), Some(1_709_251_199_500_000_000));
        assert_eq!(rfc3339_ns("2023-01-01 07:58:37"), None);
    }

    #[test]
    fn invalid_dates_and_times_are_not_normalized() {
        for time in ["2023-02-29", "2024-04-31", "2024-13-01", "2024-01-00"] {
            assert_eq!(rfc3339_ns(&format!("{time}T00:00:00Z")), None, "{time}");
        }
        for time in ["24:00:00", "00:60:00", "00:00:60", "00:00:61"] {
            assert_eq!(rfc3339_ns(&format!("2024-01-01T{time}Z")), None, "{time}");
        }
    }

    #[test]
    fn offsets_are_applied_before_counting_nanoseconds() {
        for time in ["2024-01-01T05:30:00.123456789+05:30", "2023-12-31T19:00:00.123456789-05:00"] {
            assert_eq!(rfc3339_ns(time), Some(1_704_067_200_123_456_789), "{time}");
        }
        for offset in ["+24:00", "-01:60", "+01", "+0100"] {
            assert_eq!(rfc3339_ns(&format!("2024-01-01T00:00:00{offset}")), None, "{offset}");
        }
        assert_eq!(rfc3339_ns("1970-01-01T00:00:00+01:00"), None);
    }

    #[test]
    fn numeric_times_agree_with_their_rfc3339_forms() {
        let defaults = Cli::parse_from(["x", "--input", "in", "--out", "out"]).args;
        let mut builder = RequestBuilder::new(&defaults).unwrap();
        builder.add(br#"{"timestamp":1704067200.0000000019}"#).unwrap();
        let numeric = builder.finish();
        builder.add(br#"{"timestamp":"2024-01-01T00:00:00.000000001Z"}"#).unwrap();
        assert_eq!(numeric, builder.finish());

        let args = Cli::parse_from(["x", "--input", "in", "--out", "out", "--timestamp-field", "event.time"]).args;
        let mut builder = RequestBuilder::new(&args).unwrap();
        let cases = [
            ("1704067200", "2024-01-01T00:00:00Z", 1_704_067_200_000_000_000i64),
            ("1704067200.125", "2024-01-01T00:00:00.125Z", 1_704_067_200_125_000_000),
            ("1704067200.000001", "2024-01-01T00:00:00.000001Z", 1_704_067_200_000_001_000),
            ("1704067200.000000001", "2024-01-01T00:00:00.000000001Z", 1_704_067_200_000_000_001),
            ("1.704067200001E+9", "2024-01-01T00:00:00.001Z", 1_704_067_200_001_000_000),
            ("1e-9", "1970-01-01T00:00:00.000000001Z", 1),
            ("9223372036.854775807", "2262-04-11T23:47:16.854775807Z", i64::MAX),
        ];
        for (number, date, _) in cases {
            // The last key wins, even when escaped. Ignore unrelated keys of the same name.
            builder.add(format!(r#"{{"time":2,"event":{{"time":3,"t\u0069me":{number}}}}}"#).as_bytes()).unwrap();
            builder.add(format!(r#"{{"time":2,"event":{{"time":"{date}"}}}}"#).as_bytes()).unwrap();
        }
        let mut batch = LogBatchBuilder::new();
        Decoder::new().decode(&builder.finish().0, &mut batch);
        let (rows, _) = batch.finish();
        let times = rows.column_by_name("timestamp_ns").unwrap().as_primitive::<arrow::datatypes::Int64Type>();
        for (i, (number, _, expected)) in cases.iter().enumerate() {
            assert_eq!(&times.values()[2 * i..2 * i + 2], &[*expected, *expected], "{number}");
        }
    }

    #[test]
    fn an_explicit_time_must_fit_and_cannot_mean_missing() {
        let args = Cli::parse_from(["x", "--input", "in", "--out", "out"]).args;
        let mut builder = RequestBuilder::new(&args).unwrap();
        for t in [
            "0", "0.0", "-1", "-0.125", "1e-10", "1e30", "9223372037", "9223372036.854775808",
            r#""1970-01-01T00:00:00Z""#, r#""1970-01-01T01:00:00+01:00""#,
        ] {
            let err = builder.add(format!(r#"{{"timestamp":{t}}}"#).as_bytes()).unwrap_err();
            assert!(err.to_string().contains("unparsed timestamp"), "{t}: {err}");
        }
        builder.add(br#"{"message":"no timestamp"}"#).unwrap();
        assert_eq!(builder.finish().1, 1);
    }

    #[test]
    fn a_gzip_file_is_all_its_members_or_an_error() {
        let path = std::env::temp_dir().join(format!("siglake-ndjson-{}.gz", uuid::Uuid::now_v7()));
        let read = |raw: &[u8]| {
            std::fs::write(&path, raw).unwrap();
            let data = read_input(&path);
            std::fs::remove_file(&path).unwrap();
            data
        };
        let gzip = |data: &[u8]| compress(Encoding::Gzip, data).unwrap();
        let mut raw = gzip(b"{}\n");
        assert_eq!(&read(&raw).unwrap()[..], b"{}\n");
        raw.extend(gzip(b"{}\n"));
        assert_eq!(&read(&raw).unwrap()[..], b"{}\n{}\n");
        raw.extend(gzip(b""));
        raw.extend(gzip(b"{\"a\":1}\n"));
        assert_eq!(&read(&raw).unwrap()[..], b"{}\n{}\n{\"a\":1}\n");
        raw.extend(gzip(b"{}\n"));
        assert_eq!(&read(&raw).unwrap()[..], b"{}\n{}\n{\"a\":1}\n{}\n");
        raw.pop();
        assert!(read(&raw).is_err());
    }

    #[test]
    fn a_service_field_need_not_be_named_twice() {
        for keys in ["region", "region,app"] {
            let args = Cli::parse_from(["x", "--input", "in.ndjson", "--out", "out.otlp", "--service-field", "app", "--resource-keys", keys]).args;
            let mut builder = RequestBuilder::new(&args).unwrap();
            builder.add(br#"{"app": "cart"}"#).unwrap();
            builder.add(br#"{"message": "no service"}"#).unwrap();
            let mut batch = LogBatchBuilder::new();
            assert_eq!(Decoder::new().decode(&builder.finish().0, &mut batch), 2);
            let (rows, _) = batch.finish();
            let resources = rows.column_by_name("resource_attributes").unwrap().as_map();
            assert_eq!(rows.column_by_name("service_name").unwrap().as_string::<i32>().value(0), "cart");
            assert_eq!(resources.value(0).len(), 1);
            assert_eq!(resources.value(1).len(), 0);
            assert_eq!(rows.column_by_name("log_attributes").unwrap().as_map().value(0).len(), 0);
        }
    }

    #[test]
    fn documents_become_records_grouped_by_resource() {
        let args = Cli::parse_from(["x", "--input", "in.ndjson", "--out", "out.otlp"]).args;
        let mut builder = RequestBuilder::new(&args).unwrap();
        let docs = [
            r#"{"timestamp":1704067200,"message":"a","level":"debug","region":"r1","service":"search","host":{"name":"h1","ip":"10.0.0.1"},"http":{"status_code":200,"path":"/x"},"trace":{"id":"4737819096da1dac72ff5d2a386ecbe0","span_id":"de8a774bcf36d58b"}}"#,
            r#"{"timestamp":1704067201,"message":"b","level":"error","region":"r1","service":"search","host":{"name":"h2","ip":"10.0.0.2"},"http":{"status_code":500,"path":"/y"}}"#,
            r#"{"timestamp":1704067202,"message":"c","level":"info","region":"r1","service":"search","host":{"name":"h1","ip":"10.0.0.1"},"ok":true}"#,
        ];
        for doc in docs {
            builder.add(doc.as_bytes()).unwrap();
        }
        let (payload, n) = builder.finish();
        assert_eq!(n, 3);
        assert_eq!(builder.resources_seen, 2);
        assert_eq!(crate::otlp::count_log_records(&payload).unwrap(), 3);

        let mut batch = LogBatchBuilder::new();
        assert_eq!(Decoder::new().decode(&payload, &mut batch), 3);
        let (rows, _) = batch.finish();
        let col = |name: &str| rows.column_by_name(name).unwrap().clone();
        // Records come out grouped by resource: h1's two, then h2's.
        let body = col("body");
        let body = body.as_string::<i32>();
        assert_eq!((body.value(0), body.value(1), body.value(2)), ("a", "c", "b"));
        let service = col("service_name");
        assert_eq!(service.as_string::<i32>().value(0), "search");
        let severity = col("severity_number");
        assert_eq!(severity.as_primitive::<arrow::datatypes::Int32Type>().values(), &[5, 9, 17]);
        assert!(col("trace_id").is_valid(0) && col("trace_id").is_null(1));

        let entries = |name: &str, row: usize| -> Vec<(String, String)> {
            let map = col(name);
            let map = map.as_map();
            let kv = map.value(row);
            let (k, v) = (kv.column(0).as_string::<i32>(), kv.column(1).as_string::<i32>());
            (0..kv.len()).map(|i| (k.value(i).to_string(), v.value(i).to_string())).collect()
        };
        assert_eq!(
            entries("resource_attributes", 0),
            [("service.name", "search"), ("region", "r1"), ("host.ip", "10.0.0.1"), ("host.name", "h1")]
                .map(|(k, v)| (k.to_string(), v.to_string()))
        );
        // A number and a boolean of a document are sent as what they are,
        // and kept in the maps of their types.
        assert_eq!(entries("log_attributes", 0), [("http.path".to_string(), "/x".to_string())]);
        assert!(entries("log_attributes", 1).is_empty());
        let typed = |name: &str, row: usize| -> Vec<String> {
            let map = col(name);
            let map = map.as_map();
            let keys = crate::batch::map_keys(map);
            (map.value_offsets()[row] as usize..map.value_offsets()[row + 1] as usize).map(|i| keys.value(i).to_string()).collect()
        };
        assert_eq!((typed("log_attributes_int", 0), typed("log_attributes_bool", 1)), (vec!["http.status_code".to_string()], vec!["ok".to_string()]));
        assert_eq!(col("log_attributes_int").as_map().values().as_primitive::<arrow::datatypes::Int64Type>().value(0), 200);
        assert!(col("log_attributes_bool").as_map().values().as_boolean().value(0));
    }

    #[test]
    fn body_template_rebuilds_the_log_line() {
        let template = r#"{nginx.access.remote_ip} - {nginx.access.user_name} [{@timestamp}] "{nginx.access.method} {nginx.access.url} HTTP/{nginx.access.http_version}" {nginx.access.response_code} {nginx.access.body_sent.bytes} "{missing.field}""#;
        let args = Cli::parse_from([
            "x", "--input", "in.ndjson", "--out", "out.otlp", "--timestamp-field", "@timestamp", "--resource-keys", "beat,source", "--body-template", template,
            "--rename", "beat.hostname=host.name,source=service.name",
        ])
        .args;
        let mut builder = RequestBuilder::new(&args).unwrap();
        let doc = r#"{"@timestamp":"2026-01-01T00:00:01.000Z","source":"/var/log/nginx/access.log","beat":{"hostname":"web-1"},"nginx":{"access":{"user_name":"-","remote_ip":"195.38.12.0","url":"/a.png","body_sent":{"bytes":781},"method":"GET","response_code":304,"http_version":"1.1"}}}"#;
        builder.add(doc.as_bytes()).unwrap();
        let (payload, _) = builder.finish();
        let mut batch = LogBatchBuilder::new();
        assert_eq!(Decoder::new().decode(&payload, &mut batch), 1);
        let (rows, _) = batch.finish();
        let body = rows.column_by_name("body").unwrap().clone();
        assert_eq!(
            body.as_string::<i32>().value(0),
            r#"195.38.12.0 - - [2026-01-01T00:00:01.000Z] "GET /a.png HTTP/1.1" 304 781 "-""#
        );
        // The fields the template read are still attributes: five of them
        // text, and the response code and the bytes sent numbers.
        let attributes = rows.column_by_name("log_attributes").unwrap().clone();
        assert_eq!(attributes.as_map().value(0).len(), 5);
        let numbers = rows.column_by_name("log_attributes_int").unwrap().clone();
        assert_eq!(numbers.as_map().values().as_primitive::<arrow::datatypes::Int64Type>().values(), &[781, 304]);
        let timestamp = rows.column_by_name("timestamp_ns").unwrap().clone();
        assert_eq!(timestamp.as_primitive::<arrow::datatypes::Int64Type>().value(0), 1_767_225_601_000_000_000);
        assert!(parse_template("{open").is_err());
        // The renamed resource attributes are where the OTel columns look.
        let service = rows.column_by_name("service_name").unwrap().clone();
        assert_eq!(service.as_string::<i32>().value(0), "/var/log/nginx/access.log");
        let resource = rows.column_by_name("resource_attributes").unwrap().clone();
        let entry = resource.as_map().value(0);
        let keys: Vec<&str> = entry.column(0).as_string::<i32>().iter().flatten().collect();
        assert!(keys.contains(&"host.name") && !keys.contains(&"beat.hostname"), "{keys:?}");
    }
}
