//! `siglake index-bench`: time the text-index builders alone, on real bodies.
//!
//! Files are decoded and sorted once, exactly as a worker would, and then each
//! builder runs over them repeatedly with nothing else on the core. Two floors
//! run beside them: reading every body byte, and finding every term without
//! recording it.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{bail, Result};
use arrow::array::{Array, AsArray, RecordBatch, StringArray};
use clap::Args;
use serde::Serialize;

use crate::batch::{col, LogBatchBuilder, Shape};
use crate::bench::append_result;
use crate::index::{self, Flavor, IndexSet, IndexStats, Scratch, MAX_TOKENS_PER_ROW, MIN_TOKEN_LEN};
use crate::otlp::Decoder;
use crate::parquet_out::sort_by_time;
use crate::payload_file::{Encoding, PayloadFile};

#[derive(Args, Debug)]
pub struct IndexBenchArgs {
    /// Payload file written by `siglake prep`.
    #[arg(long)]
    pub payloads: PathBuf,
    /// Rows per file.
    #[arg(long, default_value_t = 1 << 19)]
    pub rows: usize,
    /// Files to build and index.
    #[arg(long, default_value_t = 4)]
    pub files: usize,
    /// Passes over the files; the fastest pass is reported.
    #[arg(long, default_value_t = 5)]
    pub reps: usize,
    /// Threads indexing the same files at once, each with its own buffers.
    #[arg(long, default_value_t = 1)]
    pub threads: usize,
    /// Rows per Parquet row group, which is the unit of the row-group blooms.
    #[arg(long, default_value_t = 1 << 20)]
    pub row_group_rows: usize,
    /// Also time siglake 0.5's algorithms.
    #[arg(long)]
    pub with_reference: bool,
    /// Run only these variants, comma-separated: scan, tokenize, trigram,
    /// inverted, term-bloom, seg2, seg2-bloom, inverted-bloom, trigram-ref,
    /// inverted-ref. `lookup` and `prune` are run only when
    /// named: what a reader pays to find one term in one file's inverted
    /// index, and how often a file's trigram bloom rules out a term the file
    /// does not hold.
    #[arg(long, value_delimiter = ',')]
    pub only: Vec<String>,
    /// zstd level for the inverted index sidecar.
    #[arg(long)]
    pub sidecar_zstd_level: Option<i32>,
    #[arg(long, default_value = "")]
    pub label: String,
    #[arg(long)]
    pub out: Option<PathBuf>,
}

/// What the bodies look like to the two text indexes.
#[derive(Serialize, Debug, Default, Clone)]
pub struct TextShape {
    pub rows: u64,
    pub body_bytes_per_row: f64,
    /// Share of body bytes that are ASCII letters or digits.
    pub alnum_share: f64,
    pub rows_not_ascii_pct: f64,
    /// Runs of letters and digits at least three bytes long, before the cap.
    pub tokens_per_row: f64,
    /// Rows holding more such runs than the index records.
    pub rows_over_token_cap_pct: f64,
    pub tokens_dropped_by_cap_pct: f64,
    pub tokens_3_to_8_bytes_pct: f64,
    pub tokens_9_to_16_bytes_pct: f64,
    pub tokens_over_16_bytes_pct: f64,
    pub mean_token_bytes: f64,
}

#[derive(Serialize, Debug, Default, Clone)]
pub struct IndexBenchResult {
    pub label: String,
    pub variant: String,
    pub threads: usize,
    pub rows_per_file: usize,
    pub files: usize,
    pub reps: usize,
    pub ns_per_row: f64,
    pub ns_per_row_median: f64,
    pub ns_per_body_byte: f64,
    pub ns_per_token: Option<f64>,
    pub ns_per_posting: Option<f64>,
    pub phase_ns_per_row: std::collections::BTreeMap<String, f64>,
    pub terms_per_file: f64,
    pub postings_per_row: f64,
    pub trigrams_per_file: f64,
    pub raw_bytes_per_row: f64,
    pub stored_bytes_per_row: f64,
    /// Of the stored bytes: the index file beside the data file.
    pub sidecar_bytes_per_row: f64,
    /// The term bloom before it is written as hex, which doubles it.
    pub term_bloom_bytes_per_row: f64,
    pub shape: TextShape,
}

fn load_files(args: &IndexBenchArgs) -> Result<Vec<RecordBatch>> {
    load(&args.payloads, args.rows, args.files)
}

/// The first `count` files' worth of rows from a payload file, each of at
/// least `rows` rows and sorted by time, as a worker would hand them to the
/// index builders.
pub fn load(path: &std::path::Path, rows: usize, count: usize) -> Result<Vec<RecordBatch>> {
    let payloads = PayloadFile::open(path)?;
    if payloads.is_empty() {
        bail!("{} holds no requests", path.display());
    }
    let mut decoder = Decoder::new();
    let mut builder = LogBatchBuilder::new();
    let mut files = Vec::with_capacity(count);
    let mut i = 0usize;
    while files.len() < count {
        let frame = payloads.frame(i % payloads.len());
        i += 1;
        match payloads.encoding {
            Encoding::Identity => decoder.decode(&frame.body, &mut builder),
            Encoding::Zstd => decoder.decode(&zstd::bulk::decompress(&frame.body, frame.raw_len as usize)?, &mut builder),
            Encoding::Gzip => bail!("index-bench reads plain or zstd payload files"),
        };
        if builder.rows() >= rows {
            let (batch, info) = builder.finish();
            files.push(if info.sorted { batch } else { sort_by_time(&batch)? });
        }
    }
    Ok(files)
}

fn body(batch: &RecordBatch) -> &StringArray {
    batch.column_by_name(col::BODY).expect("body column").as_string::<i32>()
}

fn shape(files: &[RecordBatch]) -> TextShape {
    let (mut rows, mut bytes, mut alnum, mut not_ascii) = (0u64, 0u64, 0u64, 0u64);
    let (mut tokens, mut over_cap, mut dropped, mut token_bytes) = (0u64, 0u64, 0u64, 0u64);
    let mut by_len = [0u64; 3];
    for file in files {
        let body = body(file);
        for i in 0..body.len() {
            let raw = body.value(i).as_bytes();
            rows += 1;
            bytes += raw.len() as u64;
            not_ascii += u64::from(!raw.is_ascii());
            alnum += raw.iter().filter(|b| b.is_ascii_alphanumeric()).count() as u64;
            let mut in_row = 0u64;
            for piece in raw.split(|b| !b.is_ascii_alphanumeric()).filter(|p| p.len() >= MIN_TOKEN_LEN) {
                in_row += 1;
                token_bytes += piece.len() as u64;
                by_len[match piece.len() {
                    0..=8 => 0,
                    9..=16 => 1,
                    _ => 2,
                }] += 1;
            }
            tokens += in_row;
            if in_row > MAX_TOKENS_PER_ROW as u64 {
                over_cap += 1;
                dropped += in_row - MAX_TOKENS_PER_ROW as u64;
            }
        }
    }
    let pct = |part: u64, whole: u64| if whole == 0 { 0.0 } else { 100.0 * part as f64 / whole as f64 };
    TextShape {
        rows,
        body_bytes_per_row: bytes as f64 / rows.max(1) as f64,
        alnum_share: alnum as f64 / bytes.max(1) as f64,
        rows_not_ascii_pct: pct(not_ascii, rows),
        tokens_per_row: tokens as f64 / rows.max(1) as f64,
        rows_over_token_cap_pct: pct(over_cap, rows),
        tokens_dropped_by_cap_pct: pct(dropped, tokens),
        tokens_3_to_8_bytes_pct: pct(by_len[0], tokens),
        tokens_9_to_16_bytes_pct: pct(by_len[1], tokens),
        tokens_over_16_bytes_pct: pct(by_len[2], tokens),
        mean_token_bytes: token_bytes as f64 / tokens.max(1) as f64,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Variant {
    /// Read every body byte.
    Scan,
    /// Find every term and hash it, recording nothing.
    Tokenize,
    Index(IndexSet),
}

/// One pass over one file: nanoseconds, and the builder's own account of it.
fn run_once(variant: Variant, file: &RecordBatch, row_group_rows: usize, scratch: &mut Scratch) -> Result<(u64, IndexStats)> {
    let body = body(file);
    let t = Instant::now();
    match variant {
        Variant::Scan => {
            let mut sum = 0u64;
            for i in 0..body.len() {
                for chunk in body.value(i).as_bytes().chunks(8) {
                    let mut word = [0u8; 8];
                    word[..chunk.len()].copy_from_slice(chunk);
                    sum = sum.wrapping_add(u64::from_le_bytes(word));
                }
            }
            std::hint::black_box(sum);
            Ok((t.elapsed().as_nanos() as u64, IndexStats::default()))
        }
        Variant::Tokenize => {
            let (data, offsets) = (body.value_data(), body.value_offsets());
            let mut finder = index::RowTerms::default();
            let mut sum = 0u64;
            for row in 0..body.len() {
                for i in 0..finder.find(data, offsets[row] as usize, offsets[row + 1] as usize) {
                    let (start, len) = (finder.starts[i] as usize, finder.lens[i] as usize);
                    if len <= index::PACKED_TERM_MAX {
                        sum = sum.wrapping_add(index::hash_term(index::pack_term(data, start, len)));
                    }
                }
            }
            std::hint::black_box(sum);
            Ok((t.elapsed().as_nanos() as u64, IndexStats::default()))
        }
        Variant::Index(set) => {
            let built = index::build(file, Shape::Otel, &set, row_group_rows, scratch)?;
            let ns = t.elapsed().as_nanos() as u64;
            std::hint::black_box(&built.footer);
            Ok((ns, built.stats))
        }
    }
}

#[derive(Serialize, Debug)]
struct LookupResult {
    label: String,
    variant: &'static str,
    rows: usize,
    terms: u64,
    postings: u64,
    stored_bytes: usize,
    raw_bytes: usize,
    /// Undoing the compression of the whole index.
    decompress_ms: f64,
    /// Reading from the first term to the last.
    walk_ms: f64,
}

/// One file's inverted index as it is stored: the Puffin file, where its
/// blob lies in it, and the blob's size once decompressed.
fn stored_inverted(file: &RecordBatch, row_group_rows: usize) -> Result<(Vec<u8>, std::ops::Range<usize>, usize)> {
    let set = IndexSet { inverted: Some(Flavor::Fast), ..Default::default() };
    let built = index::build(file, Shape::Otel, &set, row_group_rows, &mut Scratch::default())?;
    let Some(puffin) = built.sidecar else {
        bail!("this file's inverted index is small enough to sit in the footer");
    };
    let footer_len = u32::from_le_bytes(puffin[puffin.len() - 12..puffin.len() - 8].try_into()?) as usize;
    let footer: serde_json::Value = serde_json::from_slice(&puffin[puffin.len() - 12 - footer_len..puffin.len() - 12])?;
    let blob = &footer["blobs"][0];
    let offset = blob["offset"].as_u64().unwrap_or(0) as usize;
    let length = blob["length"].as_u64().unwrap_or(0) as usize;
    Ok((puffin.to_vec(), offset..offset + length, built.stats.inverted_raw_bytes as usize))
}

/// What it takes to find one term in one file's inverted index: the whole
/// blob is decompressed and read through, because nothing says where a term
/// is.
fn lookup(args: &IndexBenchArgs, file: &RecordBatch) -> Result<()> {
    let (puffin, blob, raw_bytes) = stored_inverted(file, args.row_group_rows)?;
    let fastest = |f: &mut dyn FnMut()| {
        (0..args.reps.max(1))
            .map(|_| {
                let t = Instant::now();
                f();
                t.elapsed().as_secs_f64() * 1e3
            })
            .fold(f64::INFINITY, f64::min)
    };
    let mut raw = Vec::new();
    let decompress_ms = fastest(&mut || raw = zstd::bulk::decompress(&puffin[blob.clone()], raw_bytes).expect("zstd blob"));
    let mut seen = (0, 0);
    let walk_ms = fastest(&mut || seen = index::walk_inverted(&raw).expect("a whole index"));
    let result = LookupResult {
        label: args.label.clone(),
        variant: "lookup",
        rows: file.num_rows(),
        terms: seen.0,
        postings: seen.1,
        stored_bytes: puffin.len(),
        raw_bytes,
        decompress_ms,
        walk_ms,
    };
    eprintln!(
        "       lookup: {:.1} MB stored, {:.1} MB raw, {:.1} ms to decompress, {:.1} ms to read through",
        puffin.len() as f64 / 1e6,
        raw_bytes as f64 / 1e6,
        decompress_ms,
        walk_ms
    );
    append_result(&args.out, &result)
}

#[derive(Serialize, Debug, Default)]
struct PruneBucket {
    term_bytes: &'static str,
    absent_terms: usize,
    ruled_out_by_trigram_bloom: usize,
}

#[derive(Serialize, Debug)]
struct PruneResult {
    label: String,
    variant: &'static str,
    /// Rows the blooms cover: a whole file, or its first rows.
    rows: usize,
    distinct_trigrams: usize,
    trigram_bloom_bytes: usize,
    distinct_terms: usize,
    term_bloom_bytes: usize,
    /// Filling the term bloom from terms already known to be distinct.
    term_bloom_ns_per_row: f64,
    /// Terms found in the files read that these rows do not hold.
    absent_terms: usize,
    ruled_out_by_trigram_set_pct: f64,
    ruled_out_by_trigram_bloom_pct: f64,
    ruled_out_by_term_bloom_pct: f64,
    by_length: Vec<PruneBucket>,
}

/// Every term in these rows, with no cap per row: what the text holds.
fn terms_of(text: &StringArray, rows: std::ops::Range<usize>) -> ahash::AHashSet<Vec<u8>> {
    let mut terms = ahash::AHashSet::new();
    for row in rows {
        for piece in text.value(row).as_bytes().split(|b| !b.is_ascii_alphanumeric()) {
            if piece.len() >= MIN_TOKEN_LEN {
                let term = piece.to_ascii_lowercase();
                if !terms.contains(&term) {
                    terms.insert(term);
                }
            }
        }
    }
    terms
}

/// How often a bloom can say that a term is not in the rows it covers, which
/// is all it is for. The terms asked about are real ones: every term of the
/// files read that those rows do not hold. A trigram bloom as written today,
/// and a bloom of whole terms beside it, over the first file and over
/// shorter runs of its rows.
fn prune(args: &IndexBenchArgs, files: &[RecordBatch]) -> Result<()> {
    if files.len() < 2 {
        bail!("prune needs --files 2 or more");
    }
    let mut known: ahash::AHashSet<Vec<u8>> = ahash::AHashSet::new();
    for file in files {
        let text = body(file);
        known.extend(terms_of(text, 0..text.len()));
    }
    let text = body(&files[0]);
    for rows in [text.len(), 1 << 17, 1 << 14, 1 << 11] {
        if rows > text.len() {
            continue;
        }
        let present = terms_of(text, 0..rows);
        let mut bits = index::TrigramBits::default();
        for row in 0..rows {
            bits.add(text.value(row).as_bytes());
        }
        let Some(trigram_bloom) = bits.bloom() else { bail!("these rows have no trigrams") };
        let mut trigram_set: ahash::AHashSet<Vec<u8>> = ahash::AHashSet::new();
        bits.for_each(|trigram| {
            trigram_set.insert(trigram.to_vec());
        });
        let started = Instant::now();
        let mut term_bloom = index::TokenBloom::with_capacity(present.len(), 0.01);
        for term in &present {
            term_bloom.insert(term);
        }
        let term_bloom_ns_per_row = started.elapsed().as_nanos() as f64 / rows as f64;
        let mut buckets = ["3 to 5", "6 to 8", "9 to 16", "over 16"].map(|term_bytes| PruneBucket { term_bytes, ..Default::default() });
        let (mut absent, mut by_set, mut by_trigrams, mut by_terms) = (0usize, 0usize, 0usize, 0usize);
        for term in known.iter().filter(|term| !present.contains(*term)) {
            let bucket = &mut buckets[match term.len() {
                0..=5 => 0,
                6..=8 => 1,
                9..=16 => 2,
                _ => 3,
            }];
            let ruled_out = term.windows(3).any(|w| !trigram_bloom.maybe_contains(w));
            absent += 1;
            bucket.absent_terms += 1;
            bucket.ruled_out_by_trigram_bloom += usize::from(ruled_out);
            by_trigrams += usize::from(ruled_out);
            by_set += usize::from(term.windows(3).any(|w| !trigram_set.contains(w)));
            by_terms += usize::from(!term_bloom.maybe_contains(term));
        }
        let pct = |part: usize| if absent == 0 { 0.0 } else { 100.0 * part as f64 / absent as f64 };
        let result = PruneResult {
            label: args.label.clone(),
            variant: "prune",
            rows,
            distinct_trigrams: bits.len(),
            trigram_bloom_bytes: trigram_bloom.to_bytes().len(),
            distinct_terms: present.len(),
            term_bloom_bytes: term_bloom.to_bytes().len(),
            term_bloom_ns_per_row,
            absent_terms: absent,
            ruled_out_by_trigram_set_pct: pct(by_set),
            ruled_out_by_trigram_bloom_pct: pct(by_trigrams),
            ruled_out_by_term_bloom_pct: pct(by_terms),
            by_length: buckets.into(),
        };
        eprintln!(
            "        prune: {:>7} rows, {:>6} trigrams, {:>7} absent terms: trigram bloom rules out {:.1}% ({:.1}% exact set, {} bytes), term bloom {:.1}% ({} bytes)",
            rows,
            result.distinct_trigrams,
            absent,
            result.ruled_out_by_trigram_bloom_pct,
            result.ruled_out_by_trigram_set_pct,
            result.trigram_bloom_bytes,
            result.ruled_out_by_term_bloom_pct,
            result.term_bloom_bytes
        );
        append_result(&args.out, &result)?;
    }
    Ok(())
}

pub fn run_index_bench(args: IndexBenchArgs) -> Result<()> {
    let files = Arc::new(load_files(&args)?);
    let shape = shape(&files);
    let rows: u64 = files.iter().map(|f| f.num_rows() as u64).sum();
    eprintln!(
        "{} files, {} rows, {:.0} body bytes/row, {:.1} tokens/row ({:.2}% of rows over the cap)",
        files.len(),
        rows,
        shape.body_bytes_per_row,
        shape.tokens_per_row,
        shape.rows_over_token_cap_pct
    );

    let only = |trigram, inverted| Variant::Index(IndexSet { trigram, inverted, ..Default::default() });
    let mut variants = vec![
        ("scan", Variant::Scan),
        ("tokenize", Variant::Tokenize),
        ("trigram", only(Some(Flavor::Fast), None)),
        ("inverted", only(None, Some(Flavor::Fast))),
        // The whole-term bloom alone, the segmented index over every term,
        // the two together, and the bloom beside siglake 0.5's `KIDX` index.
        ("term-bloom", Variant::Index("term-bloom".parse()?)),
        ("seg2", Variant::Index("seg2".parse()?)),
        ("seg2-bloom", Variant::Index("term-bloom,seg2".parse()?)),
        ("inverted-bloom", Variant::Index("inverted,term-bloom".parse()?)),
    ];
    if args.with_reference || args.only.iter().any(|v| v.ends_with("-ref")) {
        variants.push(("trigram-ref", only(Some(Flavor::Reference), None)));
        variants.push(("inverted-ref", only(None, Some(Flavor::Reference))));
    }
    if !args.only.is_empty() {
        variants.retain(|(name, _)| args.only.iter().any(|v| v == name));
    }
    if let Some(level) = args.sidecar_zstd_level {
        index::SIDECAR_ZSTD_LEVEL.store(level, std::sync::atomic::Ordering::Relaxed);
    }

    if args.only.iter().any(|v| v == "lookup") {
        lookup(&args, &files[0])?;
    }
    if args.only.iter().any(|v| v == "prune") {
        prune(&args, &files)?;
    }

    for (name, variant) in variants {
        // Each thread: per pass, total nanoseconds and the summed stats.
        let threads: Vec<_> = (0..args.threads.max(1))
            .map(|_| {
                let files = files.clone();
                let (reps, row_group_rows) = (args.reps.max(1), args.row_group_rows);
                std::thread::spawn(move || -> Result<Vec<(u64, IndexStats)>> {
                    let mut scratch = Scratch::default();
                    let mut passes = Vec::with_capacity(reps);
                    for _ in 0..reps {
                        let mut total = 0u64;
                        let mut sum = IndexStats::default();
                        for file in files.iter() {
                            let (ns, stats) = run_once(variant, file, row_group_rows, &mut scratch)?;
                            total += ns;
                            sum.add(&stats);
                        }
                        passes.push((total, sum));
                    }
                    Ok(passes)
                })
            })
            .collect();
        let mut fastest = Vec::new();
        let mut medians = Vec::new();
        let mut stats = IndexStats::default();
        for thread in threads {
            let mut passes = thread.join().expect("index thread")?;
            passes.sort_by_key(|p| p.0);
            fastest.push(passes[0].0 as f64);
            medians.push(passes[passes.len() / 2].0 as f64);
            stats = passes[0].1;
        }
        let mean = |v: &[f64]| v.iter().sum::<f64>() / v.len() as f64;
        let per_row = |ns: f64| ns / rows as f64;
        let ns_per_row = per_row(mean(&fastest));
        let tokens = shape.tokens_per_row * (1.0 - shape.tokens_dropped_by_cap_pct / 100.0);
        let has_terms = matches!(variant, Variant::Tokenize) || stats.postings > 0;
        let phases = [
            ("trigram_scan", stats.trigram_scan_ns),
            ("trigram_bloom", stats.trigram_bloom_ns),
            ("inverted_terms", stats.inverted_terms_ns),
            ("inverted_postings", stats.inverted_postings_ns),
            ("inverted_order", stats.inverted_order_ns),
            ("inverted_wrap", stats.inverted_wrap_ns),
            ("term_bloom", stats.term_bloom_ns),
        ];
        let result = IndexBenchResult {
            label: args.label.clone(),
            variant: name.to_string(),
            threads: args.threads.max(1),
            rows_per_file: args.rows,
            files: files.len(),
            reps: args.reps.max(1),
            ns_per_row,
            ns_per_row_median: per_row(mean(&medians)),
            ns_per_body_byte: ns_per_row / shape.body_bytes_per_row.max(1.0),
            ns_per_token: has_terms.then(|| ns_per_row / tokens.max(1.0)),
            ns_per_posting: (stats.postings > 0).then(|| ns_per_row * rows as f64 / stats.postings as f64),
            phase_ns_per_row: phases.iter().filter(|p| p.1 > 0).map(|p| (p.0.to_string(), per_row(p.1 as f64))).collect(),
            terms_per_file: stats.terms as f64 / files.len() as f64,
            postings_per_row: stats.postings as f64 / rows as f64,
            trigrams_per_file: stats.trigrams as f64 / files.len() as f64,
            raw_bytes_per_row: stats.inverted_raw_bytes as f64 / rows as f64,
            stored_bytes_per_row: (stats.footer_bytes + stats.sidecar_bytes) as f64 / rows as f64,
            sidecar_bytes_per_row: stats.sidecar_bytes as f64 / rows as f64,
            term_bloom_bytes_per_row: stats.term_bloom_bytes as f64 / rows as f64,
            shape: shape.clone(),
        };
        eprintln!(
            "{:>13} x{:<2} {:>8.1} ns/row  {:>6.3} ns/body byte  {}",
            result.variant,
            result.threads,
            result.ns_per_row,
            result.ns_per_body_byte,
            result.phase_ns_per_row.iter().map(|(k, v)| format!("{k}={v:.0}")).collect::<Vec<_>>().join(" ")
        );
        append_result(&args.out, &result)?;
    }
    Ok(())
}
