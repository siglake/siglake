//! Turning the Hippodrome OTel logs Parquet file back into OTLP requests.
//!
//! The source file is ClickHouse's `otel_logs` export: one row per log record
//! with resource, scope and record attributes as `map<string, string>`. Each
//! request holds `batch_rows` consecutive rows, grouped by resource and then
//! by scope in order of first appearance, which is what an OpenTelemetry SDK
//! or collector produces for a batch of records.

use std::collections::HashMap;
use std::fs::File;
use std::hash::{BuildHasher, Hasher};

use anyhow::{anyhow, bail, Context, Result};
use arrow::array::{Array, AsArray, MapArray, RecordBatch, StringArray};
use arrow::datatypes::{DataType, TimeUnit, TimestampNanosecondType, UInt8Type};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ProjectionMask;

use crate::otlp::enc;
use crate::pb::put_bytes;

struct MapCols<'a> {
    offsets: &'a [i32],
    keys: &'a StringArray,
    vals: &'a StringArray,
}

impl<'a> MapCols<'a> {
    fn new(map: &'a MapArray) -> Result<Self> {
        let keys = map.keys().as_string_opt::<i32>().ok_or_else(|| anyhow!("map keys are not utf8"))?;
        let vals = map.values().as_string_opt::<i32>().ok_or_else(|| anyhow!("map values are not utf8"))?;
        Ok(MapCols { offsets: map.value_offsets(), keys, vals })
    }

    #[inline]
    fn range(&self, row: usize) -> (usize, usize) {
        (self.offsets[row] as usize, self.offsets[row + 1] as usize)
    }

    fn hash_row(&self, h: &mut impl Hasher, row: usize) {
        let (s, e) = self.range(row);
        h.write_usize(e - s);
        let (ko, vo) = (self.keys.value_offsets(), self.vals.value_offsets());
        for i in s..e {
            h.write_i32(ko[i + 1] - ko[i]);
            h.write_i32(vo[i + 1] - vo[i]);
        }
        h.write(&self.keys.value_data()[ko[s] as usize..ko[e] as usize]);
        h.write(&self.vals.value_data()[vo[s] as usize..vo[e] as usize]);
    }
}

/// Borrowed, typed views of the source columns of one batch.
pub struct SourceCols<'a> {
    ts: &'a [i64],
    trace_id: &'a StringArray,
    span_id: &'a StringArray,
    flags: &'a [u8],
    sev_text: &'a StringArray,
    sev_num: &'a [u8],
    service: &'a StringArray,
    body: &'a StringArray,
    res_schema_url: &'a StringArray,
    res_attrs: MapCols<'a>,
    scope_schema_url: &'a StringArray,
    scope_name: &'a StringArray,
    scope_version: &'a StringArray,
    scope_attrs: MapCols<'a>,
    log_attrs: MapCols<'a>,
    rows: usize,
}

impl<'a> SourceCols<'a> {
    pub fn new(batch: &'a RecordBatch) -> Result<Self> {
        let column = |name: &str| {
            let schema = batch.schema_ref();
            let idx = schema
                .fields()
                .iter()
                .position(|f| f.name().eq_ignore_ascii_case(name))
                .ok_or_else(|| anyhow!("source file has no {name} column"))?;
            Ok::<_, anyhow::Error>(batch.column(idx))
        };
        let string = |name: &str| {
            column(name)?.as_string_opt::<i32>().ok_or_else(|| anyhow!("{name} is not a utf8 column"))
        };
        let uint8 = |name: &str| {
            Ok::<_, anyhow::Error>(
                column(name)?
                    .as_primitive_opt::<UInt8Type>()
                    .ok_or_else(|| anyhow!("{name} is not a uint8 column"))?
                    .values()
                    .as_ref(),
            )
        };
        let map = |name: &str| {
            MapCols::new(column(name)?.as_map_opt().ok_or_else(|| anyhow!("{name} is not a map column"))?)
        };
        let ts_col = column("Timestamp")?;
        if !matches!(ts_col.data_type(), DataType::Timestamp(TimeUnit::Nanosecond, _)) {
            bail!("Timestamp is {:?}, expected nanoseconds", ts_col.data_type());
        }
        Ok(SourceCols {
            ts: ts_col.as_primitive::<TimestampNanosecondType>().values().as_ref(),
            trace_id: string("TraceId")?,
            span_id: string("SpanId")?,
            flags: uint8("TraceFlags")?,
            sev_text: string("SeverityText")?,
            sev_num: uint8("SeverityNumber")?,
            service: string("ServiceName")?,
            body: string("Body")?,
            res_schema_url: string("ResourceSchemaUrl")?,
            res_attrs: map("ResourceAttributes")?,
            scope_schema_url: string("ScopeSchemaUrl")?,
            scope_name: string("ScopeName")?,
            scope_version: string("ScopeVersion")?,
            scope_attrs: map("ScopeAttributes")?,
            log_attrs: map("LogAttributes")?,
            rows: batch.num_rows(),
        })
    }

    pub fn rows(&self) -> usize {
        self.rows
    }
}

#[derive(Default)]
struct ScopeGroup {
    first_row: usize,
    rows: Vec<u32>,
}

#[derive(Default)]
struct ResGroup {
    first_row: usize,
    scopes: Vec<u32>,
}

/// Reusable encoder state. One per converter thread.
pub struct Converter {
    hash_a: ahash::RandomState,
    hash_b: ahash::RandomState,
    res_index: HashMap<u128, u32>,
    scope_index: HashMap<(u32, u128), u32>,
    res_groups: Vec<ResGroup>,
    scope_groups: Vec<ScopeGroup>,
    rl: Vec<u8>,
    sl: Vec<u8>,
    rec: Vec<u8>,
    inner: Vec<u8>,
    /// Trace or span ids that were not valid hex and were left out.
    pub bad_ids: u64,
}

impl Default for Converter {
    fn default() -> Self {
        Self::new()
    }
}

fn hex_val(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

fn hex_decode<const N: usize>(s: &[u8]) -> Option<[u8; N]> {
    if s.len() != N * 2 {
        return None;
    }
    let mut out = [0u8; N];
    for (i, pair) in s.chunks_exact(2).enumerate() {
        out[i] = hex_val(pair[0])? << 4 | hex_val(pair[1])?;
    }
    Some(out)
}

impl Converter {
    pub fn new() -> Self {
        Converter {
            // Fixed seeds: grouping must not vary between runs.
            hash_a: ahash::RandomState::with_seeds(1, 2, 3, 4),
            hash_b: ahash::RandomState::with_seeds(5, 6, 7, 8),
            res_index: HashMap::new(),
            scope_index: HashMap::new(),
            res_groups: Vec::new(),
            scope_groups: Vec::new(),
            rl: Vec::new(),
            sl: Vec::new(),
            rec: Vec::new(),
            inner: Vec::new(),
            bad_ids: 0,
        }
    }

    fn hash128(&self, write: impl Fn(&mut ahash::AHasher)) -> u128 {
        let mut a = self.hash_a.build_hasher();
        write(&mut a);
        let mut b = self.hash_b.build_hasher();
        write(&mut b);
        (a.finish() as u128) << 64 | b.finish() as u128
    }

    /// Encode rows `start..end` as one `ExportLogsServiceRequest` appended to
    /// `out`.
    pub fn encode_request(&mut self, c: &SourceCols<'_>, start: usize, end: usize, out: &mut Vec<u8>) {
        self.res_index.clear();
        self.scope_index.clear();
        self.res_groups.clear();
        self.scope_groups.clear();

        for row in start..end {
            let res_key = self.hash128(|h| {
                h.write(c.res_schema_url.value(row).as_bytes());
                h.write_u8(0xff);
                h.write(c.service.value(row).as_bytes());
                h.write_u8(0xff);
                c.res_attrs.hash_row(h, row);
            });
            let next_res = self.res_groups.len() as u32;
            let res = *self.res_index.entry(res_key).or_insert(next_res);
            if res == next_res {
                self.res_groups.push(ResGroup { first_row: row, scopes: Vec::new() });
            }
            let scope_key = self.hash128(|h| {
                for s in [c.scope_name.value(row), c.scope_version.value(row), c.scope_schema_url.value(row)] {
                    h.write(s.as_bytes());
                    h.write_u8(0xff);
                }
                c.scope_attrs.hash_row(h, row);
            });
            let next_scope = self.scope_groups.len() as u32;
            let scope = *self.scope_index.entry((res, scope_key)).or_insert(next_scope);
            if scope == next_scope {
                self.scope_groups.push(ScopeGroup { first_row: row, rows: Vec::new() });
                self.res_groups[res as usize].scopes.push(scope);
            }
            self.scope_groups[scope as usize].rows.push(row as u32);
        }

        let (rl, sl, rec, inner) = (&mut self.rl, &mut self.sl, &mut self.rec, &mut self.inner);
        for res in &self.res_groups {
            rl.clear();
            let row = res.first_row;

            // Resource { attributes = 1 }
            inner.clear();
            let (s, e) = c.res_attrs.range(row);
            // The ServiceName column says which service a row is of. A
            // corpus made by rewriting that column leaves the attribute as
            // it was, so where the two differ the column's is the one sent.
            let service = c.service.value(row);
            let mut has_service = false;
            for i in s..e {
                let key = c.res_attrs.keys.value(i).as_bytes();
                let named = key == b"service.name";
                has_service |= named;
                let value = if named && !service.is_empty() { service.as_bytes() } else { c.res_attrs.vals.value(i).as_bytes() };
                enc::key_value(inner, 1, key, value);
            }
            if !has_service && !service.is_empty() {
                enc::key_value(inner, 1, b"service.name", service.as_bytes());
            }
            put_bytes(rl, 1, inner);

            for &scope_id in &res.scopes {
                let scope = &self.scope_groups[scope_id as usize];
                let row = scope.first_row;
                sl.clear();

                // InstrumentationScope { name = 1, version = 2, attributes = 3 }
                inner.clear();
                let (name, version) = (c.scope_name.value(row), c.scope_version.value(row));
                if !name.is_empty() {
                    put_bytes(inner, 1, name.as_bytes());
                }
                if !version.is_empty() {
                    put_bytes(inner, 2, version.as_bytes());
                }
                let (s, e) = c.scope_attrs.range(row);
                for i in s..e {
                    enc::key_value(inner, 3, c.scope_attrs.keys.value(i).as_bytes(), c.scope_attrs.vals.value(i).as_bytes());
                }
                if !inner.is_empty() {
                    put_bytes(sl, 1, inner);
                }

                for &row in &scope.rows {
                    let row = row as usize;
                    rec.clear();
                    let trace_hex = c.trace_id.value(row).as_bytes();
                    let span_hex = c.span_id.value(row).as_bytes();
                    let trace = hex_decode::<16>(trace_hex);
                    let span = hex_decode::<8>(span_hex);
                    self.bad_ids += (trace.is_none() && !trace_hex.is_empty()) as u64;
                    self.bad_ids += (span.is_none() && !span_hex.is_empty()) as u64;
                    enc::record_start(
                        rec,
                        &enc::Record {
                            time_unix_nano: c.ts[row] as u64,
                            time_unix_nano_present: false,
                            observed_time_unix_nano: 0,
                            severity_number: c.sev_num[row] as u32,
                            severity_text: c.sev_text.value(row).as_bytes(),
                            body: c.body.value(row).as_bytes(),
                            flags: c.flags[row] as u32,
                            trace_id: trace.as_ref().map_or(&[][..], |t| &t[..]),
                            span_id: span.as_ref().map_or(&[][..], |s| &s[..]),
                        },
                    );
                    let (s, e) = c.log_attrs.range(row);
                    for i in s..e {
                        enc::key_value(rec, 6, c.log_attrs.keys.value(i).as_bytes(), c.log_attrs.vals.value(i).as_bytes());
                    }
                    put_bytes(sl, 2, rec);
                }
                let url = c.scope_schema_url.value(row);
                if !url.is_empty() {
                    put_bytes(sl, 3, url.as_bytes());
                }
                put_bytes(rl, 2, sl);
            }
            let url = c.res_schema_url.value(row);
            if !url.is_empty() {
                put_bytes(rl, 3, url.as_bytes());
            }
            put_bytes(out, 1, rl);
        }
    }
}

/// An opened source file whose footer is parsed once and shared by every
/// thread reading row groups from it.
pub struct SourceFile {
    path: std::path::PathBuf,
    metadata: ArrowReaderMetadata,
    projection: Vec<usize>,
}

impl SourceFile {
    pub fn open(path: &std::path::Path) -> Result<Self> {
        let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
        let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())?;
        // Everything except TimestampTime, which repeats Timestamp at
        // millisecond precision.
        let projection = metadata
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| !f.name().eq_ignore_ascii_case("TimestampTime"))
            .map(|(i, _)| i)
            .collect();
        Ok(SourceFile { path: path.to_path_buf(), metadata, projection })
    }

    pub fn row_groups(&self) -> usize {
        self.metadata.metadata().num_row_groups()
    }

    pub fn rows(&self) -> i64 {
        self.metadata.metadata().file_metadata().num_rows()
    }

    pub fn row_group_rows(&self, rg: usize) -> i64 {
        self.metadata.metadata().row_group(rg).num_rows()
    }

    /// Convert one row group, calling `emit(request bytes, rows)` for each
    /// request of up to `batch_rows` rows. Stops early when `emit` returns
    /// false.
    pub fn convert_row_group(
        &self,
        rg: usize,
        batch_rows: usize,
        conv: &mut Converter,
        mut emit: impl FnMut(Vec<u8>, u32) -> bool,
    ) -> Result<()> {
        // A fresh open per reader: `File::try_clone` shares one file offset,
        // and readers on different threads would seek under each other.
        let file = File::open(&self.path).with_context(|| format!("open {}", self.path.display()))?;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, self.metadata.clone());
        let mask = ProjectionMask::roots(builder.parquet_schema(), self.projection.iter().copied());
        // Read several requests' worth per Arrow batch: decoding map columns
        // has a fixed cost per batch.
        let reader = builder.with_row_groups(vec![rg]).with_projection(mask).with_batch_size(batch_rows * 8).build()?;
        let mut size_hint = 0usize;
        for batch in reader {
            let batch = batch?;
            let cols = SourceCols::new(&batch)?;
            let mut start = 0;
            while start < cols.rows() {
                let end = (start + batch_rows).min(cols.rows());
                let mut out = Vec::with_capacity(size_hint + size_hint / 8);
                conv.encode_request(&cols, start, end, &mut out);
                size_hint = out.len();
                if !emit(out, (end - start) as u32) {
                    return Ok(());
                }
                start = end;
            }
        }
        Ok(())
    }
}
