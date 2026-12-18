//! A payload file's requests written again as OTLP's JSON.
//!
//! What a server does with a request sent as JSON is measured on the
//! requests its protobuf is measured on: each request of a payload file is
//! written as the JSON the OTLP specification lays down
//! ([`crate::otlp_json::to_json`]) into a payload file that says its
//! requests are JSON, which the load generator then sends as
//! `application/json`. Each is read back the way a server reads it, and
//! those that do not come back as the request they were written from are
//! counted: the same protobuf to the byte, or, where the file's encoder
//! wrote a message's fields out of their order or a default that need not
//! be written, protobuf that is the same JSON again.

use std::path::PathBuf;
use std::time::Instant;

use anyhow::{anyhow, bail, Context, Result};
use clap::Args;

use crate::batch::Signal;
use crate::bench::compress;
use crate::payload_file::{Encoding, Form, PayloadFile, PayloadWriter};

#[derive(Args, Debug)]
pub struct PayloadJsonArgs {
    /// Payload file to read: protobuf requests, stored plain or as zstd.
    #[arg(long)]
    pub payloads: PathBuf,
    /// Payload file to write.
    #[arg(long)]
    pub out: PathBuf,
    /// What the requests are: `otel` for logs, `traces` or `metrics`.
    #[arg(long, default_value = "otel")]
    pub shape: crate::batch::Shape,
    /// Compress each request body of the output: none, gzip or zstd.
    #[arg(long, default_value = "zstd")]
    pub encoding: Encoding,
    /// Stop once at least this many rows are written.
    #[arg(long)]
    pub max_rows: Option<u64>,
    /// Threads that rewrite.
    #[arg(long, default_value_t = 8)]
    pub threads: usize,
    /// Keep in this directory the first request that did not come back as
    /// the request it was written from: `original.pb`, `request.json` and
    /// `again.pb`.
    #[arg(long)]
    pub keep_different: Option<PathBuf>,
}

/// One request, rewritten.
struct Rewritten {
    stored: Vec<u8>,
    rows: u32,
    protobuf_len: usize,
    json_len: usize,
    /// Whether the JSON, read as a server reads it, is the request it was written from.
    same: bool,
    /// Whether it is so to the byte.
    same_bytes: bool,
    /// Where it is not: the protobuf, its JSON and what the JSON was read as.
    different: Option<[Vec<u8>; 3]>,
}

fn rewrite(payloads: &PayloadFile, signal: Signal, encoding: Encoding, i: usize) -> Result<Rewritten> {
    let frame = payloads.frame(i);
    let protobuf = match payloads.encoding {
        Encoding::Identity => frame.body.to_vec(),
        Encoding::Zstd => zstd::bulk::decompress(&frame.body, frame.raw_len as usize).with_context(|| format!("request {i}"))?,
        Encoding::Gzip => bail!("this reads payload files stored plain or as zstd"),
    };
    let json = crate::otlp_json::to_json(signal, &protobuf).map_err(|err| anyhow!("request {i} is no export request of {signal}: {err}"))?;
    let again = crate::otlp_json::to_protobuf(signal, &json).map_err(|err| anyhow!("request {i}, its JSON read back: {err}"))?;
    let same_bytes = again == protobuf;
    // Not to the byte: what was read back says the same, if it is the same JSON.
    let same = same_bytes || crate::otlp_json::to_json(signal, &again).is_ok_and(|said| said == json);
    let (stored, protobuf_len, json_len) = (compress(encoding, &json)?, protobuf.len(), json.len());
    Ok(Rewritten { same, same_bytes, stored, rows: frame.rows, protobuf_len, json_len, different: (!same).then(|| [protobuf, json, again]) })
}

pub fn run_payload_json(args: PayloadJsonArgs) -> Result<()> {
    let payloads = PayloadFile::open(&args.payloads)?;
    let signal = args.shape.signal();
    let threads = args.threads.max(1);
    let mut writer = PayloadWriter::create_as(&args.out, args.encoding, Form::Json)?;
    let (mut rows, mut protobuf_bytes, mut json_bytes, mut not_the_same, mut other_bytes) = (0u64, 0u64, 0u64, 0u64, 0u64);
    let started = Instant::now();
    let mut next = 0usize;
    // A few requests a thread at a time, written in the order they are in.
    while next < payloads.len() && args.max_rows.is_none_or(|most| rows < most) {
        let window: Vec<usize> = (next..payloads.len().min(next + threads * 4)).collect();
        next += window.len();
        let rewritten: Vec<Result<Rewritten>> = std::thread::scope(|scope| {
            let payloads = &payloads;
            let parts: Vec<_> = window.chunks(4).map(|part| scope.spawn(move || part.iter().map(|&i| rewrite(payloads, signal, args.encoding, i)).collect::<Vec<_>>())).collect();
            parts.into_iter().flat_map(|part| part.join().expect("a thread that rewrites")).collect()
        });
        for one in rewritten {
            let one = one?;
            if args.max_rows.is_some_and(|most| rows >= most) {
                break;
            }
            rows += u64::from(one.rows);
            protobuf_bytes += one.protobuf_len as u64;
            json_bytes += one.json_len as u64;
            if let (true, Some(dir), Some([protobuf, json, again])) = (not_the_same == 0, &args.keep_different, &one.different) {
                std::fs::create_dir_all(dir)?;
                std::fs::write(dir.join("original.pb"), protobuf)?;
                std::fs::write(dir.join("request.json"), json)?;
                std::fs::write(dir.join("again.pb"), again)?;
            }
            not_the_same += u64::from(!one.same);
            other_bytes += u64::from(!one.same_bytes);
            writer.write(&one.stored, one.rows, u32::try_from(one.json_len).context("a request of more than 4 GiB as JSON")?)?;
        }
    }
    let (requests, stored_bytes) = (writer.frames, writer.bytes);
    writer.finish()?;
    println!(
        "{}",
        serde_json::json!({
            "out": args.out,
            "kind": signal.to_string(),
            "encoding": format!("{:?}", args.encoding).to_lowercase(),
            "requests": requests,
            "rows": rows,
            "protobuf_bytes": protobuf_bytes,
            "json_bytes": json_bytes,
            "json_over_protobuf": json_bytes as f64 / protobuf_bytes.max(1) as f64,
            "stored_bytes": stored_bytes,
            "requests_not_the_same": not_the_same,
            "requests_the_same_in_other_bytes": other_bytes - not_the_same,
            "seconds": started.elapsed().as_secs_f64(),
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Generated spans written as a JSON payload file: every request comes
    /// back as its protobuf, the file says it is JSON, only the load
    /// generator's way of opening takes it, and its frames are the JSON.
    #[test]
    fn a_payload_file_is_written_again_as_json() {
        let dir = std::env::temp_dir().join(format!("siglake-payload-json-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (protobuf, json) = (dir.join("spans.otlp"), dir.join("spans.json.otlp"));
        let mut writer = PayloadWriter::create(&protobuf, Encoding::Zstd).unwrap();
        let mut requests = Vec::new();
        for n in 0..9u64 {
            let mut span = Vec::new();
            crate::pb::put_bytes(&mut span, 1, &[n as u8 + 1; 16]);
            crate::pb::put_bytes(&mut span, 2, &[n as u8 + 1; 8]);
            crate::pb::put_bytes(&mut span, 5, format!("span \"{n}\"").as_bytes());
            crate::pb::put_fixed64(&mut span, 7, 1_766_000_000_000_000_000 + n);
            let (mut scope_spans, mut resource_spans, mut request) = (Vec::new(), Vec::new(), Vec::new());
            crate::pb::put_bytes(&mut scope_spans, 2, &span);
            crate::pb::put_bytes(&mut resource_spans, 2, &scope_spans);
            crate::pb::put_bytes(&mut request, 1, &resource_spans);
            writer.write(&compress(Encoding::Zstd, &request).unwrap(), 1, request.len() as u32).unwrap();
            requests.push(request);
        }
        writer.finish().unwrap();
        let args = |max_rows| PayloadJsonArgs { payloads: protobuf.clone(), out: json.clone(), shape: crate::batch::Shape::Traces, encoding: Encoding::Identity, max_rows, threads: 2, keep_different: None };
        run_payload_json(args(None)).unwrap();
        assert!(PayloadFile::open(&json).is_err_and(|err| err.to_string().contains("as json")));
        let written = PayloadFile::open_any(&json).unwrap();
        assert_eq!((written.form, written.encoding, written.len(), written.total_rows()), (Form::Json, Encoding::Identity, 9, 9));
        for (i, request) in requests.iter().enumerate() {
            let frame = written.frame(i);
            assert_eq!(frame.raw_len as usize, frame.body.len());
            assert!(frame.body.starts_with(br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":""#), "{}", String::from_utf8_lossy(&frame.body));
            assert_eq!(&crate::otlp_json::to_protobuf(Signal::Traces, &frame.body).unwrap(), request);
        }
        // The file it was written from is protobuf still, and a part of it can be written.
        assert_eq!(PayloadFile::open(&protobuf).unwrap().form, Form::Protobuf);
        run_payload_json(args(Some(4))).unwrap();
        assert_eq!(PayloadFile::open_any(&json).unwrap().total_rows(), 4);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
