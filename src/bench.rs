//! `siglake prep` and `siglake bench`: build a payload file from the source
//! corpus, and drive the worker pool from memory with no network in the way.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use clap::Args;
use serde::Serialize;

use crate::convert::{Converter, SourceFile};
use crate::engine::{Engine, EngineArgs};
use crate::metrics::{rates, spawn_reporter, Metrics, Snapshot};
use crate::payload_file::{Encoding, PayloadFile, PayloadWriter};
use crate::pipeline::Segment;

#[derive(Args, Debug)]
pub struct PrepArgs {
    /// Source Parquet file in the ClickHouse `otel_logs` layout.
    #[arg(long)]
    pub parquet: PathBuf,
    /// Payload file to write.
    #[arg(long)]
    pub out: PathBuf,
    /// Log records per request.
    #[arg(long, default_value_t = 2000)]
    pub batch_rows: usize,
    /// First source row group to convert.
    #[arg(long, default_value_t = 0)]
    pub first_row_group: usize,
    /// Number of source row groups to convert.
    #[arg(long, default_value_t = 16)]
    pub row_groups: usize,
    /// Converter threads.
    #[arg(long, default_value_t = 8)]
    pub threads: usize,
    /// Compress each request body: none, gzip or zstd.
    #[arg(long, default_value = "none")]
    pub encoding: Encoding,
}

pub fn compress(encoding: Encoding, payload: &[u8]) -> Result<Vec<u8>> {
    Ok(match encoding {
        Encoding::Identity => payload.to_vec(),
        Encoding::Zstd => zstd::bulk::compress(payload, 1)?,
        Encoding::Gzip => {
            // Level 6 is what the collector's gzip exporter uses by default.
            let mut c = libdeflater::Compressor::new(libdeflater::CompressionLvl::new(6).expect("valid level"));
            let mut out = vec![0u8; c.gzip_compress_bound(payload.len())];
            let n = c.gzip_compress(payload, &mut out).map_err(|e| anyhow::anyhow!("gzip: {e}"))?;
            out.truncate(n);
            out
        }
    })
}

pub fn run_prep(args: PrepArgs) -> Result<()> {
    let source = Arc::new(SourceFile::open(&args.parquet)?);
    let end = (args.first_row_group + args.row_groups).min(source.row_groups());
    if args.first_row_group >= end {
        bail!("no row groups selected: the file has {}", source.row_groups());
    }
    let next = Arc::new(AtomicUsize::new(args.first_row_group));
    // Converted row groups come back out of order; write them in order so the
    // payload file is the same on every run.
    let (tx, rx) = flume::bounded::<(usize, Vec<(Vec<u8>, u32, u32)>)>(args.threads);
    let started = Instant::now();
    let threads: Vec<_> = (0..args.threads)
        .map(|_| {
            let (source, next, tx) = (source.clone(), next.clone(), tx.clone());
            let (batch_rows, encoding) = (args.batch_rows, args.encoding);
            std::thread::spawn(move || -> Result<()> {
                let mut conv = Converter::new();
                loop {
                    let rg = next.fetch_add(1, Relaxed);
                    if rg >= end {
                        return Ok(());
                    }
                    let mut frames = Vec::new();
                    let mut failed = None;
                    source.convert_row_group(rg, batch_rows, &mut conv, |payload, n| {
                        let raw_len = payload.len() as u32;
                        let body = if encoding == Encoding::Identity { Ok(payload) } else { compress(encoding, &payload) };
                        match body {
                            Ok(body) => frames.push((body, n, raw_len)),
                            Err(err) => failed = Some(err),
                        }
                        failed.is_none()
                    })?;
                    if let Some(err) = failed {
                        return Err(err);
                    }
                    if conv.bad_ids > 0 {
                        bail!("row group {rg}: {} trace or span ids were not valid hex", conv.bad_ids);
                    }
                    if tx.send((rg, frames)).is_err() {
                        return Ok(());
                    }
                }
            })
        })
        .collect();
    drop(tx);

    let mut writer = PayloadWriter::create(&args.out, args.encoding)?;
    let mut waiting: BTreeMap<usize, Vec<(Vec<u8>, u32, u32)>> = BTreeMap::new();
    let mut want = args.first_row_group;
    let (mut rows, mut raw) = (0u64, 0u64);
    for (rg, frames) in rx {
        waiting.insert(rg, frames);
        while let Some(frames) = waiting.remove(&want) {
            for (body, n, raw_len) in &frames {
                rows += *n as u64;
                raw += *raw_len as u64;
                writer.write(body, *n, *raw_len)?;
            }
            want += 1;
        }
    }
    for t in threads {
        t.join().expect("converter thread panicked")?;
    }
    if want != end {
        bail!("converted row groups up to {want}, expected {end}");
    }
    let (frames, stored) = (writer.frames, writer.bytes);
    writer.finish()?;
    let secs = started.elapsed().as_secs_f64();
    println!(
        "{}",
        serde_json::json!({
            "out": args.out,
            "row_groups": end - args.first_row_group,
            "rows": rows,
            "requests": frames,
            "otlp_bytes": raw,
            "stored_bytes": stored,
            "otlp_bytes_per_row": raw as f64 / rows as f64,
            "seconds": secs,
            "rows_per_s": rows as f64 / secs,
        })
    );
    Ok(())
}

#[derive(Args, Debug)]
pub struct BenchArgs {
    /// Uncompressed payload file written by `siglake prep`.
    #[arg(long)]
    pub payloads: PathBuf,
    /// Threads that replay payloads into the segment queue. Each does the
    /// accept path's work (frame check and record count) on every payload.
    #[arg(long, default_value_t = 2)]
    pub feeders: usize,
    /// MiB of payload per segment.
    #[arg(long, default_value_t = 32)]
    pub segment_mb: usize,
    /// Seconds to run before measuring.
    #[arg(long, default_value_t = 5.0)]
    pub warmup_secs: f64,
    /// Seconds to measure.
    #[arg(long, default_value_t = 20.0)]
    pub seconds: f64,
    /// Free-form name recorded with the result.
    #[arg(long, default_value = "")]
    pub label: String,
    /// Append the result as a JSON line to this file.
    #[arg(long)]
    pub out: Option<PathBuf>,
    #[command(flatten)]
    pub engine: EngineArgs,
}

/// One measured window of a run, in the shape its result line keeps.
#[derive(Debug, Serialize)]
pub struct WindowResult {
    pub label: String,
    pub mode: String,
    pub workers: usize,
    pub stage: String,
    pub codec: String,
    pub sort: bool,
    pub order: String,
    pub sink: String,
    pub seconds: f64,
    pub rows_per_s: f64,
    pub otlp_mb_per_s: f64,
    pub parquet_mb_per_s: f64,
    pub cpu_cores: f64,
    pub cpu_sys_cores: f64,
    pub rows_per_cpu_s: f64,
    pub decode_ns_per_row: f64,
    pub sort_ns_per_row: f64,
    pub encode_ns_per_row: f64,
    pub index_ns_per_row: f64,
    pub index_time_buckets_ns_per_row: f64,
    pub index_group_counts_ns_per_row: f64,
    pub index_trigram_ns_per_row: f64,
    pub index_inverted_ns_per_row: f64,
    pub index_term_bloom_ns_per_row: f64,
    pub upload_wait_ns_per_row: f64,
    pub otlp_bytes_per_row: f64,
    pub parquet_bytes_per_row: f64,
    pub index_footer_bytes_per_row: f64,
    pub index_sidecar_bytes_per_row: f64,
    pub index_terms_per_file: f64,
    pub index_postings_per_row: f64,
    /// With positions: words indexed per row, and the bytes of the sidecar
    /// that are positions.
    pub index_words_per_row: f64,
    pub index_positions_bytes_per_row: f64,
    /// With column values as terms: the time to list each value's rows.
    pub index_fields_ns_per_row: f64,
    pub index: String,
    pub shape: String,
    pub partition: String,
    pub files: u64,
    pub rss_gb: f64,
}

pub fn window_result(label: &str, mode: &str, args: &EngineArgs, a: &Snapshot, b: &Snapshot) -> WindowResult {
    let r = rates(a, b);
    let d = |x: u64, y: u64| y.saturating_sub(x) as f64;
    // Rows that completed the last stage this run executes.
    let rows = match args.stage {
        crate::pipeline::Stage::Decode => d(a.rows_decoded, b.rows_decoded),
        crate::pipeline::Stage::Encode => d(a.rows_encoded, b.rows_encoded),
        crate::pipeline::Stage::Full => d(a.rows_uploaded, b.rows_uploaded),
    };
    let decoded = d(a.rows_decoded, b.rows_decoded).max(1.0);
    let encoded = d(a.rows_encoded, b.rows_encoded).max(1.0);
    let index_label = args.index_set().to_string();
    WindowResult {
        label: label.to_string(),
        mode: mode.to_string(),
        workers: args.workers,
        stage: format!("{:?}", args.stage).to_lowercase(),
        codec: format!("{:?}", args.codec).to_lowercase(),
        sort: args.row_order() != crate::parquet_out::RowOrder::Arrival,
        order: args.row_order().to_string(),
        sink: format!("{:?}", args.sink),
        seconds: r.seconds,
        rows_per_s: rows / r.seconds,
        otlp_mb_per_s: d(a.bytes_decoded, b.bytes_decoded) / 1e6 / r.seconds,
        parquet_mb_per_s: r.parquet_mb_per_s,
        cpu_cores: r.cpu_cores,
        cpu_sys_cores: r.cpu_sys_cores,
        rows_per_cpu_s: rows / (r.cpu_cores * r.seconds).max(1e-9),
        decode_ns_per_row: d(a.decode_ns, b.decode_ns) / decoded,
        sort_ns_per_row: d(a.sort_ns, b.sort_ns) / encoded,
        encode_ns_per_row: d(a.encode_ns, b.encode_ns) / encoded,
        index_ns_per_row: d(a.index_ns, b.index_ns) / encoded,
        index_time_buckets_ns_per_row: d(a.index_time_buckets_ns, b.index_time_buckets_ns) / encoded,
        index_group_counts_ns_per_row: d(a.index_group_counts_ns, b.index_group_counts_ns) / encoded,
        index_trigram_ns_per_row: d(a.index_trigram_ns, b.index_trigram_ns) / encoded,
        index_inverted_ns_per_row: d(a.index_inverted_ns, b.index_inverted_ns) / encoded,
        index_term_bloom_ns_per_row: d(a.index_term_bloom_ns, b.index_term_bloom_ns) / encoded,
        upload_wait_ns_per_row: d(a.upload_wait_ns, b.upload_wait_ns) / encoded,
        otlp_bytes_per_row: d(a.bytes_decoded, b.bytes_decoded) / decoded,
        parquet_bytes_per_row: d(a.parquet_bytes, b.parquet_bytes) / encoded,
        index_footer_bytes_per_row: d(a.index_footer_bytes, b.index_footer_bytes) / encoded,
        index_sidecar_bytes_per_row: d(a.index_sidecar_bytes, b.index_sidecar_bytes) / encoded,
        index_terms_per_file: d(a.index_terms, b.index_terms) / d(a.files_encoded, b.files_encoded).max(1.0),
        index_postings_per_row: d(a.index_postings, b.index_postings) / encoded,
        index_words_per_row: d(a.index_words, b.index_words) / encoded,
        index_positions_bytes_per_row: d(a.index_positions_bytes, b.index_positions_bytes) / encoded,
        index_fields_ns_per_row: d(a.index_fields_ns, b.index_fields_ns) / encoded,
        index: index_label,
        shape: args.shape.to_string(),
        partition: args.partition.to_string(),
        files: b.files_encoded.saturating_sub(a.files_encoded),
        rss_gb: b.rss_bytes as f64 / 1e9,
    }
}

pub fn append_result(out: &Option<PathBuf>, result: &impl Serialize) -> Result<()> {
    use std::io::Write;
    let line = serde_json::to_string(result)?;
    // The file first: it is the record. Stdout may be a pipe that has closed.
    if let Some(path) = out {
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
        writeln!(f, "{line}")?;
    }
    let _ = writeln!(std::io::stdout(), "{line}");
    Ok(())
}

pub fn run_bench(args: BenchArgs) -> Result<()> {
    let payloads = Arc::new(PayloadFile::open(&args.payloads)?);
    if payloads.encoding != Encoding::Identity {
        bail!("bench replays uncompressed payloads; this file is {:?}", payloads.encoding);
    }
    if payloads.is_empty() {
        bail!("payload file has no frames");
    }
    let metrics = Arc::new(Metrics::default());
    let engine = Engine::start(&args.engine, metrics.clone())?;
    let stop = Arc::new(AtomicBool::new(false));
    let segment_bytes = args.segment_mb << 20;
    let shape = args.engine.shape;

    let feeders: Vec<_> = (0..args.feeders)
        .map(|k| {
            let (payloads, stop, sender, metrics) = (payloads.clone(), stop.clone(), engine.sender(), metrics.clone());
            let stride = args.feeders;
            std::thread::Builder::new()
                .name(format!("feeder-{k}"))
                .spawn(move || {
                    let mut i = k;
                    while !stop.load(Relaxed) {
                        let mut segment = Segment {
                            payloads: Vec::new(),
                            from: Vec::new(),
                            keys: Vec::new(),
                            bytes: 0,
                            records: 0,
                            created: Instant::now(),
                            wal_path: None,
                            logged: 0,
                            permit: None,
                            synced: None,
                        };
                        while segment.bytes < segment_bytes {
                            let payload = payloads.frame(i % payloads.len()).body;
                            i += stride;
                            segment.records += shape.count_rows(&payload).expect("payload file holds valid requests");
                            segment.bytes += payload.len();
                            segment.payloads.push(payload);
                        }
                        metrics.requests.fetch_add(segment.payloads.len() as u64, Relaxed);
                        metrics.records_in.fetch_add(segment.records, Relaxed);
                        metrics.bytes_in.fetch_add(segment.bytes as u64, Relaxed);
                        if !sender.send(segment) {
                            break;
                        }
                    }
                })
                .expect("spawn feeder")
        })
        .collect();

    let reporter = spawn_reporter(metrics.clone(), Duration::from_secs(1), None);
    std::thread::sleep(Duration::from_secs_f64(args.warmup_secs));
    let a = metrics.snapshot();
    std::thread::sleep(Duration::from_secs_f64(args.seconds));
    let b = metrics.snapshot();

    stop.store(true, Relaxed);
    reporter.store(true, Relaxed);
    for f in feeders {
        let _ = f.join();
    }
    engine.shutdown()?;
    append_result(&args.out, &window_result(&args.label, "bench", &args.engine, &a, &b))
}
