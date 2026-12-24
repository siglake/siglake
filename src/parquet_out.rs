//! Sorting a decoded batch and encoding it as one Parquet file in memory.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use ahash::AHashMap;
use arrow::array::{Array, ArrayRef, AsArray, DictionaryArray, Int32Array, MapArray, RecordBatch, StringArray, StructArray, UInt32Array};
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Int32Type, Int64Type};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::{KeyValue, ParquetMetaData, SortingColumn};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterPropertiesBuilder, WriterVersion};
use parquet::schema::types::ColumnPath;

use crate::batch::{col, same, Shape, Texts};
use crate::events;
use crate::points;
use crate::spans;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    Zstd(i32),
    Snappy,
    Lz4,
    None,
}

impl FromStr for Codec {
    type Err = anyhow::Error;

    /// `zstd` (level 1), `zstd:3`, `snappy`, `lz4` or `none`.
    fn from_str(s: &str) -> Result<Self> {
        Ok(match s {
            "none" | "uncompressed" => Codec::None,
            "snappy" => Codec::Snappy,
            "lz4" => Codec::Lz4,
            "zstd" => Codec::Zstd(1),
            other => match other.strip_prefix("zstd:") {
                Some(level) => Codec::Zstd(level.parse().context("zstd level")?),
                None => bail!("unknown codec {other:?}: use zstd[:level], snappy, lz4 or none"),
            },
        })
    }
}

/// The order a file's rows are stored in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RowOrder {
    /// By timestamp.
    #[default]
    Time,
    /// As they arrived: what Quickwit keeps in a split.
    Arrival,
    /// By service name, and by timestamp within a service.
    Service,
    /// By service name, then severity number, then timestamp: the rows of
    /// one severity of a service lie together.
    ServiceSeverity,
    /// By service name, severity number, severity text, then timestamp: two
    /// texts that share a number are two runs.
    ServiceSeverityText,
    /// By service name, severity number, severity text, then by how the text
    /// begins once the words that hold a digit are left out, then timestamp:
    /// lines written from one template lie together whatever numbers and
    /// identifiers they carry, so a word of the template is in a run of rows.
    ServiceSeverityBody,
    /// By service name, scope name, severity number, severity text, then
    /// timestamp: the order OTLP nests records in, resource then scope, with
    /// each scope's rows by severity.
    ServiceScopeSeverity,
}

impl RowOrder {
    /// The order of a table of `shape` where nobody said one. The events
    /// table has no column for a service.
    pub fn unsaid(shape: Shape) -> RowOrder {
        match shape {
            Shape::Events => RowOrder::Time,
            _ => RowOrder::ServiceSeverityBody,
        }
    }
}

impl FromStr for RowOrder {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        Ok(match s {
            "time" => RowOrder::Time,
            "arrival" => RowOrder::Arrival,
            "service" => RowOrder::Service,
            "service-severity" => RowOrder::ServiceSeverity,
            "service-severity-text" => RowOrder::ServiceSeverityText,
            "service-severity-body" => RowOrder::ServiceSeverityBody,
            "service-scope-severity" => RowOrder::ServiceScopeSeverity,
            other => bail!("unknown row order {other:?}: use time, arrival, service, service-severity, service-severity-text, service-severity-body or service-scope-severity"),
        })
    }
}

impl std::fmt::Display for RowOrder {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(match self {
            RowOrder::Time => "time",
            RowOrder::Arrival => "arrival",
            RowOrder::Service => "service",
            RowOrder::ServiceSeverity => "service-severity",
            RowOrder::ServiceSeverityText => "service-severity-text",
            RowOrder::ServiceSeverityBody => "service-severity-body",
            RowOrder::ServiceScopeSeverity => "service-scope-severity",
        })
    }
}

#[derive(Debug, Clone)]
pub struct ParquetOptions {
    pub codec: Codec,
    /// Rows per row group.
    pub row_group_rows: usize,
    /// Rows per data page.
    pub page_rows: usize,
    /// Rows per data page of the maps of attributes.
    pub map_page_rows: usize,
    /// Whether the map of a record's own attributes has pages of
    /// `map_page_rows` as its resource's and its scope's do: not where the
    /// index holds the resource's and the scope's alone.
    pub record_map_pages: bool,
    /// Keep the least and greatest key and value of each map of attributes,
    /// and how many are missing, for each column chunk. They are the least
    /// and greatest of every key of every row, or of every value under any
    /// key, and tell a reader nothing it can leave a file out by; keeping
    /// them is a comparison or two for every entry of every row.
    pub map_statistics: bool,
    /// The most bytes of distinct values a column chunk's dictionary may
    /// hold. A column whose values outgrow it within a row group has the
    /// rest of that row group's values written each in full.
    pub dictionary_page_bytes: usize,
    /// The order the rows are in, recorded in the footer.
    pub order: RowOrder,
}

impl Default for ParquetOptions {
    fn default() -> Self {
        ParquetOptions { codec: Codec::Zstd(1), row_group_rows: 1 << 20, page_rows: 20_000, map_page_rows: 20_000, record_map_pages: true, map_statistics: false, dictionary_page_bytes: 8 << 20, order: RowOrder::Time }
    }
}

pub fn writer_properties(opts: &ParquetOptions, shape: Shape) -> Result<WriterProperties> {
    Ok(writer_properties_builder(opts, shape)?.build())
}

/// [`writer_properties`] before they are made, for whoever has more to say
/// of a file: a merge that writes row groups again takes the compression
/// its sources have.
pub fn writer_properties_builder(opts: &ParquetOptions, shape: Shape) -> Result<WriterPropertiesBuilder> {
    let compression = match opts.codec {
        Codec::Zstd(level) => Compression::ZSTD(ZstdLevel::try_new(level)?),
        Codec::Snappy => Compression::SNAPPY,
        Codec::Lz4 => Compression::LZ4_RAW,
        Codec::None => Compression::UNCOMPRESSED,
    };
    let path = |name: &str| ColumnPath::from(name);
    let mut b = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(compression)
        .set_max_row_group_row_count(Some(opts.row_group_rows))
        .set_data_page_row_count_limit(opts.page_rows)
        .set_data_page_size_limit(1 << 20)
        .set_dictionary_page_size_limit(opts.dictionary_page_bytes.max(1))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_created_by(concat!("siglake ", env!("CARGO_PKG_VERSION")).to_string());
    // The columns that hold times, the columns too varied for a dictionary,
    // and the positions of the columns the rows are sorted by.
    let (times, varied, sorting): (&[&str], &[&str], &[i32]) = match shape {
        Shape::Otel => {
            (&[col::TIMESTAMP, col::TIMESTAMP_NS, col::OBSERVED_TIMESTAMP_NS], &[col::BODY, col::TRACE_ID, col::SPAN_ID], &[1])
        }
        // siglake 0.5 declares the order (timestamp, timestamp_ns). Rows sorted by
        // the nanoseconds are in that order too.
        Shape::Events => (&[events::col::TIMESTAMP, events::col::TIMESTAMP_NS], &[events::col::RAW], &[0, 6]),
        // A span's length is as varied as its ids.
        Shape::Traces => (
            &[col::TIMESTAMP, col::TIMESTAMP_NS, spans::col::END_TIMESTAMP_NS],
            &[col::TRACE_ID, col::SPAN_ID, spans::col::PARENT_SPAN_ID, spans::col::DURATION_NS],
            &[1],
        ),
        // When a series started is one of a few times, which a dictionary
        // holds: only when a point was taken is a run of near-even steps.
        Shape::Metrics => (&[col::TIMESTAMP, col::TIMESTAMP_NS], &[], &[1]),
    };
    // Timestamps in a sorted file are near-constant deltas.
    for &name in times {
        b = b.set_column_dictionary_enabled(path(name), false).set_column_encoding(path(name), Encoding::DELTA_BINARY_PACKED);
    }
    // High-cardinality columns never benefit from a dictionary; skip the
    // attempt (and its hashing) instead of falling back mid-chunk.
    for &name in varied {
        b = b.set_column_dictionary_enabled(path(name), false);
    }
    // The maps of attributes. No least and greatest value is kept of
    // their pages, which would tell a reader nothing of a map's keys or
    // values, and none of their column chunks unless it is asked for. And
    // their pages may hold fewer rows than the other columns': a reader
    // after one row's attributes reads the page it is in.
    let maps: &[&str] = match shape {
        Shape::Otel => &[col::LOG_ATTRIBUTES, col::RESOURCE_ATTRIBUTES, col::SCOPE_ATTRIBUTES],
        Shape::Traces => &[col::RESOURCE_ATTRIBUTES, col::SCOPE_ATTRIBUTES, spans::col::SPAN_ATTRIBUTES],
        Shape::Metrics => &[points::col::POINT_ATTRIBUTES, col::RESOURCE_ATTRIBUTES, col::SCOPE_ATTRIBUTES],
        Shape::Events => &[],
    };
    // The maps of typed values that stand beside each are written as it
    // is, and so is the copy of the record's own without its long values.
    let typed: Vec<String> = maps.iter().flat_map(|base| crate::batch::typed_names(base)).chain(crate::batch::own_attributes(shape).map(crate::batch::short_name)).collect();
    for name in maps.iter().copied().chain(typed.iter().map(String::as_str)) {
        let base = crate::batch::typed_base(name).or(crate::batch::short_base(name)).unwrap_or(name);
        for leaf in ["key", "value"] {
            let leaf = ColumnPath::new(vec![name.to_string(), "key_value".to_string(), leaf.to_string()]);
            b = b.set_column_statistics_enabled(leaf.clone(), if opts.map_statistics { EnabledStatistics::Chunk } else { EnabledStatistics::None });
            if opts.map_page_rows < opts.page_rows && crate::index::attribute_columns_of(shape, opts.record_map_pages).iter().any(|(indexed, _)| *indexed == base) {
                b = b.set_column_data_page_row_count_limit(leaf, opts.map_page_rows);
            }
        }
    }
    // Positions of the leaf columns the rows are in order of.
    let sorting: Vec<i32> = match (opts.order, shape) {
        (RowOrder::Time, _) => sorting.to_vec(),
        (RowOrder::Arrival, _) => Vec::new(),
        // service_name, then timestamp_ns.
        (RowOrder::Service, Shape::Otel) => vec![8, 1],
        // service_name, severity_number, then timestamp_ns.
        (RowOrder::ServiceSeverity, Shape::Otel) => vec![8, 7, 1],
        // service_name, severity_number, severity_text, then timestamp_ns.
        (RowOrder::ServiceSeverityText, Shape::Otel) => vec![8, 7, 6, 1],
        // service_name, severity_number, severity_text. What follows is the
        // start of the text and no column, so the file says no more.
        (RowOrder::ServiceSeverityBody, Shape::Otel) => vec![8, 7, 6],
        // service_name, scope_name, severity_number, severity_text, then
        // timestamp_ns.
        (RowOrder::ServiceScopeSeverity, Shape::Otel) => vec![8, 14, 7, 6, 1],
        (RowOrder::Service | RowOrder::ServiceSeverity | RowOrder::ServiceSeverityText | RowOrder::ServiceSeverityBody | RowOrder::ServiceScopeSeverity, Shape::Events) => {
            bail!("rows in order of service need the table with a column per field")
        }
        // Spans: service_name, then timestamp_ns.
        (RowOrder::Service, Shape::Traces) => vec![13, 1],
        // Spans have no severity: service_name, span_name, then timestamp_ns,
        // see [`sort_spans_apart`].
        (RowOrder::ServiceSeverity | RowOrder::ServiceSeverityText | RowOrder::ServiceSeverityBody | RowOrder::ServiceScopeSeverity, Shape::Traces) => vec![13, 9, 1],
        // Points: metric_name, service_name, then timestamp_ns, whichever
        // order of logs is named, see [`sort_points_apart`].
        (RowOrder::Service | RowOrder::ServiceSeverity | RowOrder::ServiceSeverityText | RowOrder::ServiceSeverityBody | RowOrder::ServiceScopeSeverity, Shape::Metrics) => {
            vec![3, 36, 1]
        }
    };
    if !sorting.is_empty() {
        let columns = sorting.iter().map(|&column_idx| SortingColumn { column_idx, descending: false, nulls_first: false });
        b = b.set_sorting_columns(Some(columns.collect()));
    }
    Ok(b)
}

/// Reorder the batch by `timestamp_ns` ascending.
pub fn sort_by_time(batch: &RecordBatch) -> Result<RecordBatch> {
    Ok(sort_by_time_apart(batch, None)?.0)
}

/// `batch` with its rows in `order`, as a worker of a table of `shape`
/// puts the rows of a file: for whoever writes rows of the table again.
pub fn in_order(batch: &RecordBatch, shape: Shape, order: RowOrder) -> Result<RecordBatch> {
    Ok(match order {
        RowOrder::Arrival => batch.clone(),
        RowOrder::Time => sort_by_time(batch)?,
        RowOrder::Service | RowOrder::ServiceSeverity | RowOrder::ServiceSeverityText | RowOrder::ServiceSeverityBody | RowOrder::ServiceScopeSeverity => match shape {
            Shape::Traces => sort_spans_apart(batch, order, None)?.0,
            Shape::Metrics => sort_points_apart(batch, order, None)?.0,
            Shape::Otel | Shape::Events => sort_by_service_apart(batch, order, None)?.0,
        },
    })
}

/// [`sort_by_time`], with the rows `late` marks put after the others, each
/// part in time order: the batch, and how many rows the first part has.
pub fn sort_by_time_apart(batch: &RecordBatch, late: Option<&[bool]>) -> Result<(RecordBatch, usize)> {
    let ts = batch.column_by_name(col::TIMESTAMP_NS).context("timestamp_ns column")?.as_primitive::<Int64Type>();
    let is_late = |i: usize| late.is_some_and(|late| late[i]);
    // Sort (part, timestamp, row) so equal timestamps keep arrival order
    // without paying for a stable sort.
    let mut keys: Vec<(bool, i64, u32)> = ts.values().iter().enumerate().map(|(i, &t)| (is_late(i), t, i as u32)).collect();
    keys.sort_unstable();
    let first = keys.partition_point(|key| !key.0);
    let indices = UInt32Array::from_iter_values(keys.into_iter().map(|(_, _, i)| i));
    Ok((take_rows(batch, &indices)?, first))
}

/// The batch with the rows `late` marks put after the others, each part in
/// the order its rows came in, and how many rows the first part has.
pub fn late_rows_apart(batch: &RecordBatch, late: &[bool]) -> Result<(RecordBatch, usize)> {
    let mut indices: Vec<u32> = (0..batch.num_rows() as u32).filter(|&i| !late[i as usize]).collect();
    let first = indices.len();
    indices.extend((0..batch.num_rows() as u32).filter(|&i| late[i as usize]));
    Ok((take_rows(batch, &UInt32Array::from(indices))?, first))
}

/// The rank of each key among `keys` in their order: where the key that was
/// seen `i`th stands once they are sorted.
fn ranks<K: Ord + Copy>(keys: &[K]) -> Vec<u32> {
    let mut by_key: Vec<u32> = (0..keys.len() as u32).collect();
    by_key.sort_unstable_by_key(|&id| keys[id as usize]);
    let mut rank = vec![0u32; keys.len()];
    for (position, &id) in by_key.iter().enumerate() {
        rank[id as usize] = position as u32;
    }
    rank
}

/// The bits that number `n` things from zero.
fn bits_for(n: usize) -> u32 {
    if n <= 1 {
        0
    } else {
        usize::BITS - (n - 1).leading_zeros()
    }
}

/// Bytes of a row's text that place it among the rows of its service and
/// severity, in the order that goes by the text.
pub const TEXT_START_BYTES: usize = 64;

/// How a row's text begins, for putting like lines together: its first
/// [`TEXT_START_BYTES`] bytes, with every run of letters and digits that
/// holds a digit left out. Numbers, times and identifiers are such runs, so
/// two lines written from one template begin alike.
fn text_start(text: &[u8]) -> [u8; TEXT_START_BYTES] {
    let mut start = [0u8; TEXT_START_BYTES];
    // Bytes kept so far, where the word being read began among them, and
    // whether a digit has been met in it. A word goes on being read past the
    // room there is, for a digit late in it takes all of it out.
    let (mut kept, mut word, mut numbered) = (0usize, 0usize, false);
    for &byte in text {
        if byte.is_ascii_alphanumeric() {
            if numbered {
                continue;
            }
            if byte.is_ascii_digit() {
                numbered = true;
                kept = word;
                continue;
            }
            if kept < TEXT_START_BYTES {
                start[kept] = byte;
            }
            kept += 1;
        } else {
            if kept >= TEXT_START_BYTES {
                break;
            }
            numbered = false;
            start[kept] = byte;
            kept += 1;
            word = kept;
        }
    }
    // What a word left out had written past the end.
    for byte in &mut start[kept.min(TEXT_START_BYTES)..] {
        *byte = 0;
    }
    start
}

/// Where each row's text stands among the texts of `body` by how it begins,
/// see [`text_start`], and how many places there are. Strings that begin alike
/// share a place. A file's lines come from a few hundred templates, so the
/// starts are ranked, not the rows.
fn text_ranks(body: &StringArray) -> (Vec<u32>, usize) {
    let (offsets, data) = (body.value_offsets(), body.value_data());
    let mut starts: Vec<[u8; TEXT_START_BYTES]> = Vec::new();
    let mut seen: AHashMap<[u8; TEXT_START_BYTES], u32> = AHashMap::new();
    let rows = offsets.len().saturating_sub(1);
    let mut ids: Vec<u32> = Vec::with_capacity(rows);
    for row in 0..rows {
        let start = text_start(&data[offsets[row] as usize..offsets[row + 1] as usize]);
        let id = *seen.entry(start).or_insert_with(|| {
            starts.push(start);
            starts.len() as u32 - 1
        });
        ids.push(id);
    }
    let rank = ranks(&starts);
    (ids.into_iter().map(|id| rank[id as usize]).collect(), starts.len())
}

/// Reorder the batch by `service_name`, then by the columns `order` names,
/// then by `timestamp_ns`. The rows of one service lie together, and within
/// it the rows of one scope or one severity, each run in time order. The
/// order that goes by the text puts the lines of a severity that begin alike
/// together, and those in time order.
pub fn sort_by_service(batch: &RecordBatch, order: RowOrder) -> Result<RecordBatch> {
    Ok(sort_by_service_apart(batch, order, None)?.0)
}

/// [`sort_by_service`], with the rows `late` marks put after the others,
/// each part in the order: the batch, and how many rows the first part has.
pub fn sort_by_service_apart(batch: &RecordBatch, order: RowOrder, late: Option<&[bool]>) -> Result<(RecordBatch, usize)> {
    let (by_scope, by_severity, by_text, by_body) = match order {
        RowOrder::Service => (false, false, false, false),
        RowOrder::ServiceSeverity => (false, true, false, false),
        RowOrder::ServiceSeverityText => (false, true, true, false),
        RowOrder::ServiceSeverityBody => (false, true, true, true),
        RowOrder::ServiceScopeSeverity => (true, true, true, false),
        RowOrder::Time | RowOrder::Arrival => bail!("rows in {order} order are not sorted by service"),
    };
    sort_by_runs(batch, col::SERVICE_NAME, by_scope.then_some(col::SCOPE_NAME), by_severity, by_text, by_body, late)
}

/// The spans of a batch in order of `service_name` and `timestamp_ns`, and
/// for every order of logs that names more than the service, of `span_name`
/// between the two: the spans of one operation of one service lie together,
/// in the order they started. The rows `late` marks are put after the
/// others, as [`sort_by_service_apart`] puts them.
pub fn sort_spans_apart(batch: &RecordBatch, order: RowOrder, late: Option<&[bool]>) -> Result<(RecordBatch, usize)> {
    let by_name = match order {
        RowOrder::Service => false,
        RowOrder::ServiceSeverity | RowOrder::ServiceSeverityText | RowOrder::ServiceSeverityBody | RowOrder::ServiceScopeSeverity => true,
        RowOrder::Time | RowOrder::Arrival => bail!("rows in {order} order are not sorted by service"),
    };
    sort_by_runs(batch, col::SERVICE_NAME, by_name.then_some(spans::col::SPAN_NAME), false, false, false, late)
}

/// The data points of a batch in order of `metric_name`, `service_name`
/// and `timestamp_ns`, for every order of logs that goes by the service:
/// the points of one metric lie together, one service's after another's,
/// in the order they were taken. A question about a metric then reads one
/// stretch of a file. The rows `late` marks are put after the others, as
/// [`sort_by_service_apart`] puts them.
pub fn sort_points_apart(batch: &RecordBatch, order: RowOrder, late: Option<&[bool]>) -> Result<(RecordBatch, usize)> {
    if matches!(order, RowOrder::Time | RowOrder::Arrival) {
        bail!("rows in {order} order are not sorted by metric");
    }
    sort_by_runs(batch, points::col::METRIC_NAME, Some(col::SERVICE_NAME), false, false, false, late)
}

/// The batch in order of the column `first`, which is `service_name` for
/// logs and spans, then of the column `second` when one is named, then of
/// the severity and the text as asked, then of `timestamp_ns`.
fn sort_by_runs(batch: &RecordBatch, first: &str, second: Option<&str>, by_severity: bool, by_text: bool, by_body: bool, late: Option<&[bool]>) -> Result<(RecordBatch, usize)> {
    let rows = batch.num_rows();
    let ts = batch.column_by_name(col::TIMESTAMP_NS).context("timestamp_ns column")?.as_primitive::<Int64Type>().values();
    // None of these columns holds nulls: a row without a service, a scope or
    // a severity text has an empty one.
    let service = Texts::named(batch, first)?;
    let scope = second.map(|name| Texts::named(batch, name)).transpose()?;
    let number = if by_severity { Some(batch.column_by_name(col::SEVERITY_NUMBER).context("severity_number column")?.as_primitive::<Int32Type>().values()) } else { None };
    let text = if by_text { Some(batch.column_by_name(col::SEVERITY_TEXT).context("severity_text column")?.as_string::<i32>()) } else { None };

    // Where a row came from, its service and its scope, gets a number in
    // order of first appearance, and the numbers are ranked afterwards. Rows
    // arrive in runs of one service and scope, so most rows only compare
    // with the row before.
    let mut source_ids: Vec<u32> = Vec::with_capacity(rows);
    let mut sources: Vec<(&str, &str)> = Vec::new();
    let mut seen: HashMap<(&str, &str), u32> = HashMap::new();
    let mut last: Option<((&str, &str), u32)> = None;
    for i in 0..rows {
        let source = (service.value(i), scope.map_or("", |scope| scope.value(i)));
        let id = match last {
            Some((previous, id)) if same(previous.0, source.0) && same(previous.1, source.1) => id,
            _ => *seen.entry(source).or_insert_with(|| {
                sources.push(source);
                sources.len() as u32 - 1
            }),
        };
        last = Some((source, id));
        source_ids.push(id);
    }
    // A severity is its number and, when the order names it, its text: two
    // texts under one number are two runs. A file holds a handful.
    let mut severity_ids: Vec<u32> = Vec::new();
    let mut severities: Vec<(i32, &str)> = Vec::new();
    if let Some(number) = number {
        severity_ids.reserve(rows);
        let mut seen: HashMap<(i32, &str), u32> = HashMap::new();
        let mut last: Option<((i32, &str), u32)> = None;
        for (i, &number) in number.iter().enumerate() {
            let severity = (number, text.map_or("", |text| text.value(i)));
            let id = match last {
                Some((previous, id)) if previous == severity => id,
                _ => *seen.entry(severity).or_insert_with(|| {
                    severities.push(severity);
                    severities.len() as u32 - 1
                }),
            };
            last = Some((severity, id));
            severity_ids.push(id);
        }
    }
    let (source_rank, severity_rank) = (ranks(&sources), ranks(&severities));
    let severity_of = |i: usize| severity_ids.get(i).map_or(0, |&id| severity_rank[id as usize]);

    // Where a row's text stands among the texts, when the order goes by it.
    let (text_rank, texts) = match by_body {
        true => text_ranks(batch.column_by_name(col::BODY).context("body column")?.as_string::<i32>()),
        false => (Vec::new(), 1),
    };
    let text_of = |i: usize| text_rank.get(i).copied().unwrap_or(0);

    let (severity_bits, text_bits) = (bits_for(severities.len()), bits_for(texts));
    // The part a row is of comes before all else, in the one bit above the
    // rest of its run.
    let part_bits = u32::from(late.is_some());
    let is_late = |i: usize| late.is_some_and(|late| late[i]);
    let run_bits = severity_bits + text_bits + bits_for(sources.len());
    let (indices, first): (Vec<u32>, usize) = if run_bits + part_bits <= 32 {
        // One integer per row: part, source, severity, text, time, row.
        // Equal times keep arrival order.
        let mut keys: Vec<u128> = (0..rows)
            .map(|i| {
                let run = u128::from(source_rank[source_ids[i] as usize]) << severity_bits | u128::from(severity_of(i));
                let run = run << text_bits | u128::from(text_of(i));
                let run = u128::from(is_late(i)) << run_bits | run;
                run << 96 | u128::from((ts[i] as u64) ^ (1 << 63)) << 32 | i as u128
            })
            .collect();
        keys.sort_unstable();
        let first = keys.partition_point(|key| key >> (96 + run_bits) == 0);
        (keys.into_iter().map(|key| key as u32).collect(), first)
    } else {
        // More sources, severities and texts than one integer numbers,
        // nearly every row its own: compare the parts.
        let mut indices: Vec<u32> = (0..rows as u32).collect();
        indices.sort_unstable_by_key(|&i| (is_late(i as usize), source_rank[source_ids[i as usize] as usize], severity_of(i as usize), text_of(i as usize), ts[i as usize], i));
        let first = indices.partition_point(|&i| !is_late(i as usize));
        (indices, first)
    };
    Ok((take_rows(batch, &UInt32Array::from(indices))?, first))
}

/// The rows of `batch` that `rows` names, in that order. A map of strings
/// is gathered here: a row's entries are a run of its keys and a run of its
/// values, each copied as one, where Arrow's kernel takes a map entry by
/// entry through a builder made for any type.
pub fn take_rows(batch: &RecordBatch, rows: &UInt32Array) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .map(|column| match column.as_map_opt().and_then(|map| take_map(map, rows.values())) {
            Some(taken) => Ok(taken),
            None => Ok(arrow::compute::take(column.as_ref(), rows, None)?),
        })
        .collect::<Result<Vec<ArrayRef>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// The rows of `map` that `rows` names, where it is a map this gathers: no
/// row of it missing, and its keys and its values strings, strings kept
/// once each with a number for each entry, or (the values of attributes
/// that keep their types) whole numbers, decimals or booleans, none of
/// those missing either.
fn take_map(map: &MapArray, rows: &[u32]) -> Option<ArrayRef> {
    let DataType::Map(field, sorted) = map.data_type() else { return None };
    let DataType::Struct(fields) = field.data_type() else { return None };
    if map.null_count() > 0 || map.entries().null_count() > 0 {
        return None;
    }
    let offsets = map.value_offsets();
    let mut ends: Vec<i32> = Vec::with_capacity(rows.len() + 1);
    let mut total = 0i32;
    ends.push(0);
    for &row in rows {
        total += offsets[row as usize + 1] - offsets[row as usize];
        ends.push(total);
    }
    let children = map.entries().columns().iter().map(|child| take_entries(child, offsets, rows, total as usize)).collect::<Option<Vec<ArrayRef>>>()?;
    // SAFETY: the ends begin at nought and none is less than the one before.
    let ends = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(ends)) };
    Some(Arc::new(MapArray::new(field.clone(), ends, StructArray::new(fields.clone(), children, None), None, *sorted)))
}

/// The keys of a map, or its values, for the rows `rows` names: `total`
/// entries, those of a row being the ones between its two `offsets`.
fn take_entries(child: &ArrayRef, offsets: &[i32], rows: &[u32], total: usize) -> Option<ArrayRef> {
    let entries = |row: u32| (offsets[row as usize] as usize, offsets[row as usize + 1] as usize);
    if child.null_count() > 0 {
        return None;
    }
    // No row named has an entry: a map no request filled, as the maps of
    // typed values mostly are.
    if total == 0 && child.as_dictionary_opt::<Int32Type>().is_none() {
        return Some(child.slice(0, 0));
    }
    fn numbers<T: arrow::datatypes::ArrowPrimitiveType>(of: &arrow::array::PrimitiveArray<T>, rows: &[u32], total: usize, entries: impl Fn(u32) -> (usize, usize)) -> ArrayRef {
        let mut taken: Vec<T::Native> = Vec::with_capacity(total);
        for &row in rows {
            let (from, to) = entries(row);
            taken.extend_from_slice(&of.values()[from..to]);
        }
        Arc::new(arrow::array::PrimitiveArray::<T>::new(ScalarBuffer::from(taken), None).with_data_type(of.data_type().clone()))
    }
    if let Some(of) = child.as_primitive_opt::<Int64Type>() {
        return Some(numbers(of, rows, total, entries));
    }
    if let Some(of) = child.as_primitive_opt::<arrow::datatypes::Float64Type>() {
        return Some(numbers(of, rows, total, entries));
    }
    if let Some(of) = child.as_boolean_opt() {
        let mut taken = arrow::array::BooleanBufferBuilder::new(total);
        for &row in rows {
            let (from, to) = entries(row);
            taken.append_buffer(&of.values().slice(from, to - from));
        }
        return Some(Arc::new(arrow::array::BooleanArray::new(taken.finish(), None)));
    }
    if let Some(kept) = child.as_dictionary_opt::<Int32Type>() {
        let numbers = kept.keys().values();
        let mut taken: Vec<i32> = Vec::with_capacity(total);
        for &row in rows {
            let (from, to) = entries(row);
            taken.extend_from_slice(&numbers[from..to]);
        }
        // SAFETY: each number is one the same strings were already numbered by.
        return Some(Arc::new(unsafe { DictionaryArray::<Int32Type>::new_unchecked(Int32Array::from(taken), kept.values().clone()) }));
    }
    let strings = child.as_string_opt::<i32>()?;
    let (ends, bytes) = (strings.value_offsets(), strings.value_data());
    let size: usize = rows.iter().map(|&row| entries(row)).map(|(from, to)| (ends[to] - ends[from]) as usize).sum();
    let mut taken_ends: Vec<i32> = Vec::with_capacity(total + 1);
    let mut taken: Vec<u8> = Vec::with_capacity(size);
    taken_ends.push(0);
    for &row in rows {
        let (from, to) = entries(row);
        let shift = taken.len() as i32 - ends[from];
        taken_ends.extend(ends[from + 1..=to].iter().map(|end| end + shift));
        taken.extend_from_slice(&bytes[ends[from] as usize..ends[to] as usize]);
    }
    // SAFETY: the bytes are strings of the column, cut where it cut them.
    Some(Arc::new(unsafe { StringArray::new_unchecked(OffsetBuffer::new_unchecked(ScalarBuffer::from(taken_ends)), Buffer::from_vec(taken), None) }))
}

/// One encoded Parquet file, still in memory.
pub struct EncodedFile {
    pub bytes: Bytes,
    pub metadata: Arc<ParquetMetaData>,
    pub rows: usize,
}

/// Encode `batch` as one Parquet file. `footer` is written as key-value
/// metadata, which is where the per-file indexes and summaries live.
/// `field` as a table has it: one whose strings a batch keeps once each,
/// as a dictionary, is a field of strings.
fn plain(field: &arrow::datatypes::Field) -> arrow::datatypes::Field {
    fn of(data_type: &DataType) -> DataType {
        match data_type {
            DataType::Dictionary(_, value) => of(value),
            DataType::Map(entries, sorted) => DataType::Map(Arc::new(plain(entries)), *sorted),
            DataType::Struct(fields) => DataType::Struct(fields.iter().map(|field| Arc::new(plain(field))).collect()),
            other => other.clone(),
        }
    }
    field.clone().with_data_type(of(field.data_type()))
}

/// `schema` as a table has it ([`plain`]).
pub(crate) fn plain_schema(schema: &arrow::datatypes::Schema) -> arrow::datatypes::SchemaRef {
    Arc::new(arrow::datatypes::Schema::new_with_metadata(schema.fields().iter().map(|field| plain(field)).collect::<Vec<_>>(), schema.metadata().clone()))
}

/// A map of typed values as a file has it ([`crate::batch::typed_fields`]):
/// none (null) in the rows that have no entry, and None where no row has
/// one, which is a column the file leaves out. However the rows came to
/// be put together, a row with nothing of a type reads the same.
fn typed_as_written(field: &arrow::datatypes::Field, map: &MapArray) -> Option<(arrow::datatypes::Field, ArrayRef)> {
    let offsets = map.value_offsets();
    if offsets[offsets.len() - 1] == offsets[0] {
        return None;
    }
    let DataType::Map(entries, sorted) = map.data_type() else { unreachable!("a map is of the type of maps") };
    let held = arrow::buffer::BooleanBuffer::collect_bool(map.len(), |row| offsets[row + 1] > offsets[row]);
    let nulls = Some(arrow::buffer::NullBuffer::new(held)).filter(|nulls| nulls.null_count() > 0);
    let written = MapArray::new(entries.clone(), map.offsets().clone(), map.entries().clone(), nulls, *sorted);
    Some((field.clone().with_nullable(true), Arc::new(written)))
}

/// `batch` with the copy of each map of a record's own attributes that a
/// file of it is to have ([`crate::batch::short_copy`]), after its other
/// columns, and for each the keys the copy is without. None where it is
/// to have none, as mostly.
fn with_short_copies(batch: &RecordBatch) -> Result<Option<(RecordBatch, Vec<(String, Vec<String>)>)>> {
    let schema = batch.schema();
    let (mut added, mut long_keys) = (Vec::new(), Vec::new());
    for own in [Shape::Otel, Shape::Traces, Shape::Metrics].into_iter().filter_map(crate::batch::own_attributes) {
        let Some((at, field)) = schema.column_with_name(own) else { continue };
        let Some(map) = batch.column(at).as_map_opt() else { continue };
        if let Some((field, copy, keys)) = crate::batch::short_copy(field, map) {
            added.push((Arc::new(field), Arc::new(copy) as ArrayRef));
            long_keys.push((own.to_string(), keys));
        }
    }
    if added.is_empty() {
        return Ok(None);
    }
    let (mut fields, mut columns): (Vec<Arc<arrow::datatypes::Field>>, Vec<ArrayRef>) = (schema.fields().iter().cloned().collect(), batch.columns().to_vec());
    for (field, column) in added {
        fields.push(field);
        columns.push(column);
    }
    let with = RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new_with_metadata(fields, schema.metadata().clone())), columns)?;
    Ok(Some((with, long_keys)))
}

/// What a file's footer says of its copies of short attributes
/// ([`crate::batch::ShortFooter`]), where it says anything that holds of
/// the file.
pub fn short_footer(footer: &ParquetMetaData) -> Option<crate::batch::ShortFooter> {
    let text = footer.file_metadata().key_value_metadata()?.iter().find(|kv| kv.key == crate::batch::SHORT_FOOTER_KEY)?.value.as_deref()?;
    let columns = footer.file_metadata().schema().get_fields();
    crate::batch::ShortFooter::read(text, footer.num_row_groups(), |name| columns.iter().any(|column| column.name() == name))
}

/// How the rows of a file are written: where its row groups end, and by which
/// properties.
#[derive(Debug, Clone)]
pub struct Groups {
    /// The rows before the end of each row group.
    pub ends: Vec<usize>,
    pub props: WriterProperties,
}

impl Groups {
    /// Those of the file's first `rows` rows, which are a file of their own.
    pub fn first(mut self, rows: usize) -> Groups {
        self.ends.retain(|&end| end < rows);
        self.ends.push(rows);
        self
    }

    /// How the rows of `batch` are written where `props` would have a file
    /// write in each row a long string that the batch keeps once. A
    /// dictionary longer than its limit is given up, and the strings that
    /// come after are written each in full; and of strings that come numbered
    /// the writer asks after every 1,024 how long the page has become. So a
    /// value of 50 MB that a resource says was 50 GB of memory before the
    /// first page of it ended, and of the rows of a thousand pods with 10 KB
    /// of their own each a file was 7.5 GB, where of 8 KB each, a dictionary
    /// just within its limit, it was 18 MB.
    ///
    /// So a row group ends before the strings its rows say, each once, are
    /// longer than that limit, and its dictionary is never given up. Whoever
    /// reads one row of it reads the dictionary first, whole: a row group is
    /// never let hold a longer one for being smaller on disk, but up to
    /// [`LONGER`] times the limit, where its rows say too little again within
    /// it. Where that is so of rows that say too little again in any case, a
    /// column is written in full past the limit, as any other is, if its
    /// strings are not long ([`in_full_is_little`]); of long ones as many are
    /// kept as it takes.
    pub fn of(batch: &RecordBatch, props: &WriterProperties) -> Groups {
        let each = props.max_row_group_row_count().unwrap_or(usize::MAX).max(1);
        let rows = batch.num_rows();
        let mut ends = even(rows, each);
        let mut made: Option<WriterPropertiesBuilder> = None;
        for (path, said) in Said::of(batch) {
            if let Some(cut) = said.cut(props.column_dictionary_page_size_limit(&path).max(1), each) {
                made = Some(made.unwrap_or_else(|| props.clone().into_builder()).set_column_dictionary_page_size_limit(path, usize::MAX));
                ends.extend(cut);
            }
        }
        ends.sort_unstable();
        ends.dedup();
        Groups { ends, props: made.map_or_else(|| props.clone(), WriterPropertiesBuilder::build) }
    }
}

/// The ends of row groups of `each` rows.
pub fn even(rows: usize, each: usize) -> Vec<usize> {
    (1..=rows.div_ceil(each)).map(|group| group.saturating_mul(each).min(rows)).collect()
}

/// The bytes from which a string is long: a row group ends for a dictionary
/// that is mostly of such. The names, versions and ids of a fleet, however many
/// they are, are written in full past the limit as they always were: that is
/// little, and packs well.
pub(crate) const LONG: usize = 512;

/// How many times the limit of a dictionary one may be, at most, where rows
/// say again too little within the limit and enough within more.
pub(crate) const LONGER: usize = 4;

/// The fewest rows a row group has on average where row groups end for what a
/// dictionary holds and could be larger if it were given up.
const GROUP_ROWS_LEAST: usize = 4 << 10;

/// Whether strings that come to `in_full` bytes written each in its row are
/// little enough to be written so: as much as a batch holds in any case, or
/// what rows with no long string come to.
fn in_full_is_little(in_full: usize, rows: usize) -> bool {
    in_full <= crate::room::BATCH_BYTES.max(rows.saturating_mul(crate::batch::REPEATED_BYTES))
}

/// The strings of a column of a map, or of a column ([`crate::batch::SaidCol`]),
/// as a batch keeps them: once each, and of each row the numbers of its own.
struct Said<'a> {
    /// Where those of each row are; None where each has one.
    of_rows: Option<&'a [i32]>,
    numbers: &'a [i32],
    lengths: &'a [i32],
}

impl<'a> Said<'a> {
    /// Those of `batch`, each by its place in a file.
    fn of(batch: &'a RecordBatch) -> impl Iterator<Item = (ColumnPath, Said<'a>)> {
        let columns = batch.schema_ref().fields().iter().zip(batch.columns()).filter_map(|(field, column)| {
            let Texts { strings, numbers } = Texts::of(column)?;
            Some((ColumnPath::new(vec![field.name().clone()]), Said { of_rows: None, numbers: numbers?.values(), lengths: strings.value_offsets() }))
        });
        let maps = batch.schema_ref().fields().iter().zip(batch.columns()).filter_map(|(field, column)| Some((field, column.as_map_opt()?)));
        columns.chain(maps.flat_map(|(field, map)| [("key", map.keys()), ("value", map.values())].map(|(leaf, strings)| (field, map, leaf, strings))).filter_map(|(field, map, leaf, strings)| {
            let strings = strings.as_dictionary_opt::<Int32Type>()?;
            let kept = strings.values().as_string_opt::<i32>()?;
            let path = ColumnPath::new(vec![field.name().clone(), "key_value".to_string(), leaf.to_string()]);
            Some((path, Said { of_rows: Some(map.value_offsets()), numbers: strings.keys().values(), lengths: kept.value_offsets() }))
        }))
    }

    /// What all the strings come to in a dictionary's page.
    fn whole(&self) -> usize {
        (self.lengths[self.lengths.len() - 1] - self.lengths[0]) as usize + 4 * (self.lengths.len() - 1)
    }

    /// What those come to of them that are long by themselves ([`LONG`]).
    fn long(&self) -> usize {
        self.lengths.windows(2).map(|ends| (ends[1] - ends[0]) as usize).filter(|&bytes| bytes >= LONG).sum()
    }

    /// The strings of these rows.
    fn numbers(&self, rows: std::ops::Range<usize>) -> &'a [i32] {
        let at = |row: usize| self.of_rows.map_or(row, |ends| ends[row] as usize);
        &self.numbers[at(rows.start)..at(rows.end)]
    }

    fn rows(&self) -> usize {
        self.of_rows.map_or(self.numbers.len(), |ends| ends.len() - 1)
    }

    /// A string's bytes in a dictionary's page: its own and its length's.
    fn length(&self, number: i32) -> usize {
        (self.lengths[number as usize + 1] - self.lengths[number as usize]) as usize + 4
    }

    /// What the strings of these rows come to, written each in its row.
    fn in_full(&self, rows: std::ops::Range<usize>) -> usize {
        self.numbers(rows).iter().map(|&number| self.length(number)).sum()
    }

    /// The ends of the row groups whose dictionaries are kept ([`Groups::of`])
    /// where one is mostly let be `limit` bytes long. None where they are as
    /// any column's.
    fn cut(&self, limit: usize, each: usize) -> Option<Vec<usize>> {
        let (rows, whole) = (self.rows(), self.whole());
        if whole < limit {
            return None;
        }
        let in_full = self.in_full(0..rows);
        let little = in_full_is_little(in_full, rows);
        if little && self.long() < whole / 2 {
            return None;
        }
        let mut most = limit;
        loop {
            let (cut, written) = self.once_within(most, each);
            let pays = in_full >= REPEATED * written && (!little || cut.len() * GROUP_ROWS_LEAST <= rows.max(GROUP_ROWS_LEAST));
            if pays || (!little && most > whole) {
                return Some(cut);
            }
            if little && most >= limit.saturating_mul(LONGER) {
                return None;
            }
            most = most.saturating_mul(2);
        }
    }

    /// The ends of row groups of `each` rows at most whose strings, once
    /// each, are no more than `most` bytes, or are one row's; and what those
    /// of all the row groups come to.
    fn once_within(&self, most: usize, each: usize) -> (Vec<usize>, usize) {
        let mut met = vec![0u32; self.lengths.len() - 1];
        let (mut ends, mut first, mut held, mut written) = (Vec::new(), 0, 0, 0);
        let mut more = |row: usize, group: usize| {
            let mut more = 0;
            for &number in self.numbers(row..row + 1) {
                if std::mem::replace(&mut met[number as usize], group as u32 + 1) != group as u32 + 1 {
                    more += self.length(number);
                }
            }
            more
        };
        for row in 0..self.rows() {
            let mut its = more(row, ends.len());
            if row - first == each || (held + its > most && held > 0) {
                ends.push(row);
                (first, held) = (row, 0);
                its = more(row, ends.len());
            }
            held += its;
            written += its;
        }
        ends.push(self.rows());
        (ends, written)
    }
}

/// The columns of a string that is said once for many rows
/// ([`crate::batch::SaidCol`]) and may be long.
pub(crate) const SAID: [&str; 7] = [col::SERVICE_NAME, col::RESOURCE_SCHEMA_URL, col::SCOPE_SCHEMA_URL, col::SCOPE_NAME, col::SCOPE_VERSION, points::col::METRIC_DESCRIPTION, points::col::METRIC_UNIT];

/// `batch` with what its resources and scopes say kept once each, as a
/// worker's batch has it, where that may be long strings which a file is to
/// say once ([`Groups::of`]): for whoever has read the rows from files, each
/// with its strings in full. As it is where a file says them in full past a
/// dictionary of `limit` bytes all the same, which nothing is looked up for.
pub fn said_once(batch: &RecordBatch, limit: usize) -> Result<RecordBatch> {
    let schema = batch.schema();
    let (mut fields, mut columns) = (schema.fields().to_vec(), batch.columns().to_vec());
    let kept = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let may_be_long = |strings: &StringArray| {
        let lengths = || strings.value_offsets().windows(2).map(|ends| (ends[1] - ends[0]) as usize);
        let in_full = lengths().sum::<usize>() + 4 * strings.len();
        in_full >= limit && (!in_full_is_little(in_full, batch.num_rows()) || lengths().filter(|&bytes| bytes >= LONG).sum::<usize>() >= limit / 2)
    };
    for (at, column) in batch.columns().iter().enumerate() {
        let field = &schema.fields()[at];
        if SAID.contains(&field.name().as_str()) && column.as_string_opt::<i32>().is_some_and(may_be_long) {
            fields[at] = Arc::new(field.as_ref().clone().with_data_type(kept.clone()));
            columns[at] = arrow::compute::cast(column, &kept)?;
        }
        let Some(map) = column.as_map_opt().filter(|_| [col::RESOURCE_ATTRIBUTES, col::SCOPE_ATTRIBUTES].contains(&field.name().as_str())) else { continue };
        let may_be = [map.keys(), map.values()].into_iter().filter_map(|strings| strings.as_string_opt::<i32>()).any(may_be_long);
        let (DataType::Map(entries, ordered), true) = (field.data_type(), may_be) else { continue };
        let strings = [map.keys(), map.values()].map(|strings| arrow::compute::cast(strings, &kept)).into_iter().collect::<Result<Vec<ArrayRef>, _>>()?;
        let leaves: arrow::datatypes::Fields = map.entries().fields().iter().map(|leaf| leaf.as_ref().clone().with_data_type(kept.clone())).collect();
        let entry = Arc::new(entries.as_ref().clone().with_data_type(DataType::Struct(leaves.clone())));
        fields[at] = Arc::new(field.as_ref().clone().with_data_type(DataType::Map(entry.clone(), *ordered)));
        columns[at] = Arc::new(MapArray::try_new(entry, map.offsets().clone(), StructArray::try_new(leaves, strings, None)?, map.nulls().cloned(), *ordered)?);
    }
    Ok(RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new_with_metadata(fields, schema.metadata().clone())), columns)?)
}

/// What a file of the rows of `batch` in row groups with these ends says of
/// its long columns ([`crate::room::WIDE_KEY`]): of those that a row group
/// holds more of than a batch does once it is read, how many rows are read at
/// one time. A batch holds no more itself but of what it keeps once.
fn long_rows(batch: &RecordBatch, ends: &[usize]) -> Vec<(usize, Vec<(String, usize)>)> {
    let most = crate::room::BATCH_BYTES;
    let mut long: Vec<(usize, Vec<(String, usize)>)> = Vec::new();
    for (path, said) in Said::of(batch) {
        // As good as no batch is asked more than this.
        let longest = (1..said.lengths.len()).map(|number| said.length(number as i32 - 1)).max().unwrap_or(0);
        if said.numbers.len().saturating_mul(longest) <= most {
            continue;
        }
        for (group, &end) in ends.iter().enumerate() {
            let rows = if group > 0 { ends[group - 1] } else { 0 }..end;
            if said.in_full(rows.clone()) > most {
                let held = rows.map(|row| (said.in_full(row..row + 1) - 4 * said.numbers(row..row + 1).len()) as u64).collect();
                long.push((group, vec![(path.string(), crate::room::fit_of(held, crate::room::READ_ROWS))]));
            }
        }
    }
    long
}

/// How often each string of a column is said on average where a file keeps its
/// dictionary past the limit of one ([`Groups::of`]).
pub(crate) const REPEATED: usize = 4;

pub fn encode(batch: &RecordBatch, props: &WriterProperties, size_hint: usize, footer: Vec<(String, String)>) -> Result<EncodedFile> {
    encode_as(batch, props, size_hint, footer, crate::batch::short_copies_made())
}

/// The same, with a copy of the record's own attributes without the long
/// ones where the file is to have one ([`crate::batch::short_copy`]), or,
/// without `copies`, as a writer that makes none writes it.
pub fn encode_as(batch: &RecordBatch, props: &WriterProperties, size_hint: usize, footer: Vec<(String, String)>, copies: bool) -> Result<EncodedFile> {
    encode_in(batch, &Groups::of(batch, props), size_hint, footer, copies)
}

/// The same in the row groups that `groups` says, which are those of the
/// indexes that `footer` has.
pub fn encode_in(batch: &RecordBatch, groups: &Groups, size_hint: usize, footer: Vec<(String, String)>, copies: bool) -> Result<EncodedFile> {
    // What says where the rows of a map came from is for whoever builds an
    // index of them, and no column of the table. A map of typed values is
    // a column of the file where a row of it has an entry.
    let schema = batch.schema();
    let typed = |c: usize| crate::batch::typed_base(schema.field(c).name()).is_some();
    let projected;
    let batch = if (0..batch.num_columns()).any(|c| typed(c) || schema.field(c).name().starts_with(crate::batch::SOURCE_PREFIX)) {
        let (mut fields, mut columns): (Vec<Arc<arrow::datatypes::Field>>, Vec<ArrayRef>) = (Vec::new(), Vec::new());
        for c in (0..batch.num_columns()).filter(|&c| !schema.field(c).name().starts_with(crate::batch::SOURCE_PREFIX)) {
            match batch.column(c).as_map_opt().filter(|_| typed(c)) {
                Some(map) => {
                    if let Some((field, column)) = typed_as_written(schema.field(c), map) {
                        fields.push(Arc::new(field));
                        columns.push(column);
                    }
                }
                None => {
                    fields.push(schema.fields()[c].clone());
                    columns.push(batch.column(c).clone());
                }
            }
        }
        projected = RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new_with_metadata(fields, schema.metadata().clone())), columns)?;
        &projected
    } else {
        batch
    };
    // The record's own attributes a second time without the long ones,
    // where long ones are most of what they hold
    // ([`crate::batch::short_copy`]): after every column of the table.
    let copied;
    let (batch, long_keys) = match if copies { with_short_copies(batch)? } else { None } {
        Some((with, long_keys)) => {
            copied = with;
            (&copied, long_keys)
        }
        None => (batch, Vec::new()),
    };
    // A column whose strings the batch keeps once each is a column of
    // strings in the file, as the table has it: the writer takes the
    // strings by their numbers, and no string is looked up twice.
    let as_written = plain_schema(&batch.schema());
    let mut buf: Vec<u8> = Vec::with_capacity(size_hint);
    let mut writer = ArrowWriter::try_new(&mut buf, as_written, Some(groups.props.clone()))?;
    let mut start = 0;
    for &end in &groups.ends {
        writer.write(&batch.slice(start, end - start))?;
        // One that is as many rows as a row group may have has ended.
        writer.flush()?;
        start = end;
    }
    for (key, value) in footer {
        writer.append_key_value_metadata(KeyValue::new(key, value));
    }
    if let Some(said) = crate::room::fits_said(&long_rows(batch, &groups.ends)) {
        writer.append_key_value_metadata(KeyValue::new(crate::room::WIDE_KEY.to_string(), said));
    }
    if !long_keys.is_empty() {
        // Every row group of the file has the copy, and the footer says
        // of each what the copy is without.
        let groups = writer.flushed_row_groups().len();
        let of = |long_keys: Vec<String>| crate::batch::ShortCopy { row_groups: vec![Some((0..long_keys.len() as u32).collect()); groups], long_keys };
        let said = crate::batch::ShortFooter { maps: long_keys.into_iter().map(|(map, keys)| (map, of(keys))).collect() };
        writer.append_key_value_metadata(KeyValue::new(crate::batch::SHORT_FOOTER_KEY.to_string(), said.json()));
    }
    let metadata = writer.close()?;
    Ok(EncodedFile { bytes: Bytes::from(buf), metadata: Arc::new(metadata), rows: batch.num_rows() })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::LogBatchBuilder;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    fn batch_of(timestamps: &[i64]) -> RecordBatch {
        services_of(&timestamps.iter().map(|&ts| ("svc", ts)).collect::<Vec<_>>())
    }

    /// A file of spans or of data points whose own attributes are mostly
    /// long values has a copy of the short ones, as a file of log records
    /// has: of the record's own map and no other, after every column of
    /// the table, and the table is told nothing of it. With nothing long
    /// the file is the one a writer that makes no copies writes.
    #[test]
    fn spans_and_data_points_have_a_copy_of_their_own_short_attributes() {
        let read = |bytes: &Bytes| -> RecordBatch {
            let batches: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(bytes.clone()).unwrap().with_batch_size(1 << 20).build().unwrap().map(|batch| batch.unwrap()).collect();
            arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
        };
        for (shape, batch) in [(Shape::Traces, crate::spangen::generated(3_000, 5)), (Shape::Metrics, crate::pointgen::generated(3_000, 3).0)] {
            let own = crate::batch::own_attributes(shape).unwrap();
            let short = crate::batch::short_name(own);
            let props = writer_properties(&ParquetOptions { row_group_rows: 1000, ..ParquetOptions::default() }, shape).unwrap();
            let (plain, never) = (encode_as(&batch, &props, 0, Vec::new(), true).unwrap(), encode_as(&batch, &props, 0, Vec::new(), false).unwrap());
            assert!(plain.bytes == never.bytes && short_footer(&plain.metadata).is_none(), "{shape:?}");

            let long = crate::batch::with_entries(&batch, own, |row| vec![("model", format!("m{}", row % 3)), ("messages", crate::batch::noise(row, 900)), ("tool", format!("t{}", row % 5))]);
            let (file, without) = (encode_as(&long, &props, 0, Vec::new(), true).unwrap(), encode_as(&long, &props, 0, Vec::new(), false).unwrap());
            let groups = file.metadata.num_row_groups();
            assert!(groups >= 3, "{shape:?}: {groups} row groups");
            let said = short_footer(&file.metadata).unwrap();
            assert_eq!(said.maps.keys().map(String::as_str).collect::<Vec<_>>(), [own], "{shape:?}");
            assert_eq!((&said.maps[own].long_keys, &said.maps[own].row_groups), (&vec!["messages".to_string()], &vec![Some(vec![0]); groups]), "{shape:?}");
            assert!(said.maps[own].holds(0, ["model", "tool"]) && !said.maps[own].holds(0, ["messages"]));
            // The copy is the last column, and holds the short entries of
            // each row; every other column is as a file without it has it.
            let back = read(&file.bytes);
            assert_eq!(back.schema().fields().last().unwrap().name(), &short, "{shape:?}");
            let (all, kept) = crate::batch::entries_of(&back, own);
            assert!(all.iter().all(|row| row.len() == 3) && kept.iter().all(|row| row.len() == 2), "{shape:?}");
            assert_eq!(crate::batch::entries_of(&back, &short).0, kept, "{shape:?}");
            let table: Vec<usize> = (0..back.num_columns() - 1).collect();
            assert!(back.project(&table).unwrap() == read(&without.bytes), "{shape:?}: the columns of the table");
            assert!(short_footer(&without.metadata).is_none());
            assert!(crate::iceberg::ColumnStats::from_footer(&file.metadata).sizes.iter().all(|(id, _)| *id < crate::batch::SHORT_FIELD_IDS), "{shape:?}");
        }
    }

    /// A long string that a batch keeps once is once in its file, whatever a
    /// dictionary may be long: in each of 3,000 rows this one was 300 MB
    /// of pages, and one of 50 MB the end of the server. Short ones are once
    /// in it too where they are said often.
    #[test]
    fn what_a_batch_keeps_once_is_written_once_however_long_it_is() {
        use crate::room::tests::{attribute, message, saying, text};
        const ROWS: usize = 3_000;
        const LONG: usize = 100_000;
        let long = b"w".repeat(LONG);
        let number = [3 << 3, 7];
        let said = [("resource_attributes", text(&long)), ("resource_attributes_int", number.to_vec()), ("scope_attributes", text(&long)), ("scope_attributes_int", number.to_vec())];
        let opts = ParquetOptions { dictionary_page_bytes: 50_000, codec: Codec::None, ..ParquetOptions::default() };
        for shape in [Shape::Otel, Shape::Traces, Shape::Metrics] {
            let props = writer_properties(&opts, shape).unwrap();
            for (column, value) in &said {
                let key: &[u8] = if value.len() > LONG { b"k" } else { &long };
                let whose = usize::from(column.starts_with("scope")) + 1;
                let says = message(&[(1, &message(&[(2 * whose as u32 - 1, &attribute(key, value))]))]);
                let mut around: [&[u8]; 4] = [&[]; 4];
                around[whose] = &says;
                let mut rows = crate::otlp::Rows::new(shape);
                rows.note_sources();
                rows.decode(&saying(shape, &around, ROWS, &[]));
                let batch = rows.finish().0;
                let file = encode(&batch, &props, 0, Vec::new()).unwrap();
                assert!(file.bytes.len() < 4 * LONG, "{shape}, {column}: a file of {} bytes", file.bytes.len());
                let columns = file.metadata.row_groups().iter().flat_map(|group| group.columns());
                let longest = columns.max_by_key(|column| column.uncompressed_size()).unwrap();
                assert!(longest.column_path().string().starts_with(&format!("{column}.")) && longest.uncompressed_size() < 3 * LONG as i64, "{shape}, {column}: {} of {} bytes", longest.column_path(), longest.uncompressed_size());
                // And every row has it.
                let mut read = 0;
                for back in ParquetRecordBatchReaderBuilder::try_new(file.bytes.clone()).unwrap().with_batch_size(500).build().unwrap() {
                    let back = back.unwrap();
                    let map = back.column_by_name(column).unwrap().as_map();
                    let strings = if value.len() > LONG { map.values() } else { map.keys() }.as_string::<i32>();
                    assert!(strings.len() == back.num_rows() && strings.iter().all(|one| one.unwrap().as_bytes() == long));
                    read += back.num_rows();
                }
                assert_eq!(read, ROWS);
            }
            // And of the strings that are a column of their own.
            let of_scope = |field: u32| message(&[(1, &message(&[(field, &long)]))]);
            let service = message(&[(1, &message(&[(1, &attribute(b"service.name", &text(&long)))]))]);
            let own = [("service_name", 1, service), ("resource_schema_url", 1, message(&[(3, &long)])), ("scope_schema_url", 2, message(&[(3, &long)])), ("scope_name", 2, of_scope(1)), ("scope_version", 2, of_scope(2)), ("metric_description", 3, message(&[(2, &long)])), ("metric_unit", 3, message(&[(3, &long)]))];
            assert_eq!(own.each_ref().map(|(column, ..)| *column), SAID);
            for (column, whose, says) in own.iter().filter(|(_, whose, _)| *whose < 3 || shape == Shape::Metrics) {
                let mut around: [&[u8]; 4] = [&[]; 4];
                around[*whose] = says;
                let mut rows = crate::otlp::Rows::new(shape);
                rows.note_sources();
                rows.decode(&saying(shape, &around, ROWS, &[]));
                let batch = rows.finish().0;
                assert!(batch.column_by_name(column).unwrap().get_array_memory_size() < 2 * LONG, "{shape}, {column}");
                let file = encode(&batch, &props, 0, Vec::new()).unwrap();
                assert!(file.bytes.len() < 4 * LONG, "{shape}, {column}: a file of {} bytes", file.bytes.len());
                let back = ParquetRecordBatchReaderBuilder::try_new(file.bytes.clone()).unwrap().with_batch_size(500).build().unwrap().map(|back| back.unwrap());
                let rows = back.map(|back| back.column_by_name(column).unwrap().as_string::<i32>().iter().filter(|one| one.unwrap().as_bytes() == long).count());
                assert_eq!(rows.sum::<usize>(), ROWS, "{shape}, {column}");
            }
            // Five of them that only together are past the limit.
            let five: Vec<u8> = [b"a", b"b", b"c", b"d", b"e"].iter().flat_map(|letter| saying(shape, &[&[], &message(&[(1, &message(&[(1, &attribute(b"k", &text(&letter.repeat(LONG / 4))))]))]), &[], &[]], ROWS, &[])).collect();
            let mut rows = crate::otlp::Rows::new(shape);
            rows.note_sources();
            rows.decode(&five);
            let file = encode(&rows.finish().0, &props, 0, Vec::new()).unwrap();
            assert!(file.metadata.file_metadata().num_rows() == 5 * ROWS as i64 && file.bytes.len() < 4 * LONG, "{shape}: a file of {} bytes", file.bytes.len());
            // And one among many that are said once each is none to keep
            // them for: they are written as any other column's.
            let resource = |i: usize, long: usize| saying(shape, &[&[], &message(&[(1, &message(&[(1, &attribute(b"k", &text(&crate::batch::noise(i, long).into_bytes())))]))]), &[], &[]], 1, &[]);
            let mut rows = crate::otlp::Rows::new(shape);
            rows.note_sources();
            rows.decode(&(0..200).flat_map(|i| resource(i, if i == 100 { 20_000 } else { 1_000 })).collect::<Vec<u8>>());
            let groups = Groups::of(&rows.finish().0, &props);
            let path = ColumnPath::from("resource_attributes.key_value.value");
            assert_eq!((groups.ends, groups.props.column_dictionary_page_size_limit(&path)), (vec![200], 50_000), "{shape}");
        }
    }

    /// A dictionary is as long as one mostly is and row groups end for it,
    /// or somewhat longer, where that is a few times less than the strings
    /// in every row. Of long ones that come to more than a batch holds it is
    /// as long as it takes.
    #[test]
    fn row_groups_end_where_the_strings_they_keep_once_are_a_dictionary_full() {
        const LIMIT: usize = 8 << 20;
        // `strings` of `long` bytes, the row's each time `of` says.
        let cut = |strings: usize, long: usize, rows: usize, of: &dyn Fn(usize) -> usize| {
            let of_rows: Vec<i32> = (0..=rows as i32).collect();
            let numbers: Vec<i32> = (0..rows).map(|row| of(row) as i32).collect();
            let lengths: Vec<i32> = (0..=strings).map(|i| (i * long) as i32).collect();
            Said { of_rows: Some(&of_rows), numbers: &numbers, lengths: &lengths }.cut(LIMIT, 1 << 20)
        };
        // Within the limit there is nothing to say.
        assert_eq!(cut(1_000, 8_000, 100_000, &|row| row / 100), None);
        // Each 1,048 are one of them: in four rows and in three.
        assert_eq!(cut(5_000, 8_000, 500_000, &|row| row / 100), Some(vec![104_800, 209_600, 314_400, 419_200, 500_000]));
        assert_eq!((cut(100_000, 1_000, 400_000, &|row| row / 4).map(|cut| cut.len()), cut(100_000, 1_000, 300_000, &|row| row / 3)), (Some(12), None));
        // Nor of short ones, however often they are said.
        assert_eq!(cut(100_000, 500, 1_000_000, &|row| row / 10), None);
        assert!(cut(100_000, 512, 1_000_000, &|row| row / 10).is_some());
        // Of 698 strings in four rows each a row group would have 2,792: it
        // has twice as many.
        assert_eq!(cut(5_000, 12_000, 20_000, &|row| row / 4), Some(vec![5_588, 11_176, 16_764, 20_000]));
        // Said once or twice each they are written as any others, however
        // long one of them is.
        let lengths: Vec<i32> = (0..=20_000).map(|i| i * 1_000 + if i > 9 { 1 << 20 } else { 0 }).collect();
        let each: Vec<i32> = (0..=20_000).collect();
        assert_eq!(Said { of_rows: Some(&each), numbers: &each[..20_000], lengths: &lengths }.cut(LIMIT, 1 << 20), None);
        assert_eq!(cut(20_000, 8_000, 20_000, &|row| row * 7_919 % 20_000), None);
        assert_eq!(cut(5_000, 8_000, 10_000, &|row| row / 2), None);
        // One after another and round again: a thousand rows would be a
        // dictionary full, with no more said again in them than that; three
        // times as long a one says each as often as it is said.
        assert_eq!(cut(3_000, 8_000, 100_000, &|row| row * 7_919 % 3_000), Some(vec![100_000]));
        // Four gigabytes of long ones, said twice; and a hundred gigabytes of
        // a hundred, one after another.
        assert_eq!(cut(2_000, 1_000_000, 4_000, &|row| row / 2), Some(vec![4_000]));
        assert_eq!(cut(100, 10_000_000, 10_000, &|row| row % 100), Some(vec![10_000]));
        assert_eq!(cut(100, 10_000_000, 10_000, &|row| row / 100).map(|cut| cut.len()), Some(100));
    }

    fn services_of(rows: &[(&str, i64)]) -> RecordBatch {
        let rows: Vec<(&str, i32, i64)> = rows.iter().map(|&(service, ts)| (service, 9, ts)).collect();
        severities_of(&rows)
    }

    fn severities_of(rows: &[(&str, i32, i64)]) -> RecordBatch {
        let rows: Vec<(&str, &str, i32, &str, i64)> = rows.iter().map(|&(service, severity, ts)| (service, "", severity, "INFO", ts)).collect();
        sources_of(&rows)
    }

    /// Rows of a service, a scope, a severity number and text, and a time.
    fn sources_of(rows: &[(&str, &str, i32, &str, i64)]) -> RecordBatch {
        let mut b = LogBatchBuilder::new();
        for (i, &(service, scope, severity, text, ts)) in rows.iter().enumerate() {
            b.push_timestamp(ts);
            b.observed_ns.push(0);
            b.trace_id.push(&[(i % 250) as u8 + 1; 16]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(text.as_bytes());
            b.sev_num.push(severity);
            b.service.push(service.as_bytes());
            b.body.push(format!("row {i}").as_bytes());
            b.res_schema_url.push(b"");
            b.res_attrs.keys().push(b"k");
            b.res_attrs.values().push(b"v");
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(scope.as_bytes());
            b.scope_version.push(b"");
            b.scope_attrs.end_row();
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        b.finish().0
    }

    #[test]
    fn rows_of_a_service_lie_together_in_time_order() {
        let batch = services_of(&[("cart", 30), ("cart", 10), ("ad", 20), ("cart", 10), ("ad", 5), ("web", 1)]);
        let sorted = sort_by_service(&batch, RowOrder::Service).unwrap();
        let bodies: Vec<&str> = (0..6).map(|i| sorted.column_by_name(col::BODY).unwrap().as_string::<i32>().value(i)).collect();
        assert_eq!(bodies, ["row 4", "row 2", "row 1", "row 3", "row 0", "row 5"]);
        let props = writer_properties(&ParquetOptions { order: RowOrder::Service, ..Default::default() }, Shape::Otel).unwrap();
        let file = encode(&sorted, &props, 0, vec![]).unwrap();
        let sorting = file.metadata.row_group(0).sorting_columns().unwrap();
        let schema = file.metadata.file_metadata().schema_descr();
        let names: Vec<String> = sorting.iter().map(|s| schema.column(s.column_idx as usize).name().to_string()).collect();
        assert_eq!(names, [col::SERVICE_NAME, col::TIMESTAMP_NS]);
    }

    #[test]
    fn spans_lie_by_service_and_name_and_are_written_with_their_lists() {
        let batch = crate::spangen::generated(4_000, 3);
        let text = |batch: &RecordBatch, name: &str| batch.column_by_name(name).unwrap().as_string::<i32>().clone();
        for (order, names) in [
            (RowOrder::Service, vec![col::SERVICE_NAME, col::TIMESTAMP_NS]),
            (RowOrder::ServiceSeverityBody, vec![col::SERVICE_NAME, spans::col::SPAN_NAME, col::TIMESTAMP_NS]),
        ] {
            let (sorted, own) = sort_spans_apart(&batch, order, None).unwrap();
            assert_eq!((own, sorted.num_rows()), (batch.num_rows(), batch.num_rows()));
            let (service, name) = (text(&sorted, col::SERVICE_NAME), text(&sorted, spans::col::SPAN_NAME));
            let ts = sorted.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<Int64Type>().values().clone();
            let key = |i: usize| (service.value(i), if names.len() == 3 { name.value(i) } else { "" }, ts[i]);
            assert!((1..sorted.num_rows()).all(|i| key(i - 1) <= key(i)), "{order}");

            let props = writer_properties(&ParquetOptions { order, ..Default::default() }, Shape::Traces).unwrap();
            let file = encode(&sorted, &props, 0, vec![]).unwrap();
            let schema = file.metadata.file_metadata().schema_descr();
            let said: Vec<String> = file.metadata.row_group(0).sorting_columns().unwrap().iter().map(|s| schema.column(s.column_idx as usize).name().to_string()).collect();
            assert_eq!(said, names);
            // Every leaf has the id the table's schema gives it: those of
            // the lists' structs and of the maps too. The other ids are of
            // the maps, the lists and their elements.
            let mut ids: Vec<i32> = (0..schema.num_columns()).map(|i| schema.column(i).self_type().get_basic_info().id()).collect();
            ids.sort_unstable();
            let groups = [16, 22, 25, 29, 30, 33, 38, 39, 43, 49, 52, 55, 58, 61, 64, 67, 70, 73];
            // A map of typed values no span was sent a value of is left
            // out: its keys and its values have the two ids after its own.
            let traces = crate::spans::traces_schema();
            let left_out: Vec<&str> = traces.fields().iter().map(|f| f.name().as_str()).filter(|name| sorted.column_by_name(name).is_none()).collect();
            assert_eq!(left_out, ["span_attributes_double", "span_attributes_bool", "scope_attributes_double", "scope_attributes_bool"]);
            let none: Vec<i32> = left_out.iter().map(|name| traces.field_with_name(name).unwrap().metadata()[crate::batch::PARQUET_FIELD_ID].parse::<i32>().unwrap()).flat_map(|id| [id + 1, id + 2]).collect();
            assert_eq!(ids, (1..=75).filter(|id| !groups.contains(id) && !none.contains(id)).collect::<Vec<i32>>());
            // Read back, the rows are the rows written.
            let mut reader = ParquetRecordBatchReaderBuilder::try_new(file.bytes.clone()).unwrap().with_batch_size(1 << 16).build().unwrap();
            let read = reader.next().unwrap().unwrap();
            assert_eq!(read.num_rows(), sorted.num_rows());
            assert_eq!(read.num_columns(), sorted.num_columns());
            for ((read, written), field) in read.columns().iter().zip(sorted.columns()).zip(sorted.schema().fields()) {
                // A map that keeps each of its keys once is written with
                // the keys as they are, and a map of typed values as none
                // in the rows that have no entry.
                let written: ArrayRef = match written.as_map_opt() {
                    Some(map) if map.data_type() != read.data_type() => {
                        let DataType::Map(entries, sorted) = read.data_type() else { panic!("a map read as {}", read.data_type()) };
                        let DataType::Struct(fields) = entries.data_type() else { panic!("a map of {}", entries.data_type()) };
                        let children = vec![arrow::compute::cast(map.keys(), fields[0].data_type()).unwrap(), arrow::compute::cast(map.values(), fields[1].data_type()).unwrap()];
                        let offsets = map.value_offsets();
                        let held = arrow::buffer::NullBuffer::new(arrow::buffer::BooleanBuffer::collect_bool(map.len(), |row| offsets[row + 1] > offsets[row]));
                        let nulls = Some(held).filter(|nulls| nulls.null_count() > 0 && crate::batch::typed_base(field.name()).is_some());
                        assert_eq!(read.null_count(), nulls.as_ref().map_or(0, |nulls| nulls.null_count()), "{}", field.name());
                        Arc::new(MapArray::new(entries.clone(), map.offsets().clone(), StructArray::new(fields.clone(), children, None), nulls, *sorted))
                    }
                    _ => written.clone(),
                };
                assert_eq!(read.to_data().child_data().len(), written.to_data().child_data().len());
                assert_eq!(format!("{:?}", read.slice(0, 50)), format!("{:?}", written.slice(0, 50)));
            }
        }
        // Rows marked late go after the others.
        let late: Vec<bool> = (0..batch.num_rows()).map(|i| i % 7 == 0).collect();
        let (sorted, own) = sort_spans_apart(&batch, RowOrder::ServiceSeverityBody, Some(&late)).unwrap();
        assert_eq!((own, sorted.num_rows()), (late.iter().filter(|late| !**late).count(), batch.num_rows()));
        assert!(sort_spans_apart(&batch, RowOrder::Time, None).is_err());
    }

    #[test]
    fn rows_of_a_severity_lie_together_within_a_service() {
        let batch = severities_of(&[("cart", 9, 30), ("cart", 17, 10), ("ad", 9, 20), ("cart", 9, 10), ("ad", 5, 25), ("cart", 17, 5)]);
        let sorted = sort_by_service(&batch, RowOrder::ServiceSeverity).unwrap();
        let bodies: Vec<&str> = (0..6).map(|i| sorted.column_by_name(col::BODY).unwrap().as_string::<i32>().value(i)).collect();
        assert_eq!(bodies, ["row 4", "row 2", "row 3", "row 0", "row 5", "row 1"]);
        let props = writer_properties(&ParquetOptions { order: RowOrder::ServiceSeverity, ..Default::default() }, Shape::Otel).unwrap();
        let file = encode(&sorted, &props, 0, vec![]).unwrap();
        let sorting = file.metadata.row_group(0).sorting_columns().unwrap();
        let schema = file.metadata.file_metadata().schema_descr();
        let names: Vec<String> = sorting.iter().map(|s| schema.column(s.column_idx as usize).name().to_string()).collect();
        assert_eq!(names, [col::SERVICE_NAME, col::SEVERITY_NUMBER, col::TIMESTAMP_NS]);
    }

    /// The rows of `batch` in order of `key`, then time, then arrival: what
    /// each order promises, worked out the slow way.
    fn in_order_of<K: Ord>(batch: &RecordBatch, key: impl Fn(&str, &str, i32, &str) -> K) -> Vec<String> {
        let column = |name: &str| batch.column_by_name(name).unwrap().as_string::<i32>();
        let (service, scope, text, body) = (column(col::SERVICE_NAME), column(col::SCOPE_NAME), column(col::SEVERITY_TEXT), column(col::BODY));
        let number = batch.column_by_name(col::SEVERITY_NUMBER).unwrap().as_primitive::<Int32Type>();
        let ts = batch.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<Int64Type>();
        let mut rows: Vec<usize> = (0..batch.num_rows()).collect();
        rows.sort_by_key(|&i| (key(service.value(i), scope.value(i), number.value(i), text.value(i)), ts.value(i), i));
        rows.into_iter().map(|i| body.value(i).to_string()).collect()
    }

    fn bodies(batch: &RecordBatch) -> Vec<String> {
        batch.column_by_name(col::BODY).unwrap().as_string::<i32>().iter().map(|body| body.unwrap().to_string()).collect()
    }

    #[test]
    fn every_order_by_service_is_the_order_it_names() {
        // Severity numbers outside OTLP's range, texts that share a number,
        // scopes that share a name across services, and equal times.
        let services = ["cart", "ad", "web", "", "cart-2"];
        let scopes = ["", "http", "db", "http.client"];
        let severities = [(9, "info"), (9, "information"), (17, "error"), (0, "error"), (0, "info"), (-3, "odd"), (300, "loud"), (13, "")];
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |n: usize| {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % n
        };
        let rows: Vec<(&str, &str, i32, &str, i64)> = (0..5000)
            .map(|_| {
                let (number, text) = severities[next(severities.len())];
                (services[next(services.len())], scopes[next(scopes.len())], number, text, next(40) as i64 - 20)
            })
            .collect();
        let batch = sources_of(&rows);
        let sorted = |order| bodies(&sort_by_service(&batch, order).unwrap());
        assert_eq!(sorted(RowOrder::Service), in_order_of(&batch, |service, _, _, _| service.to_string()));
        assert_eq!(sorted(RowOrder::ServiceSeverity), in_order_of(&batch, |service, _, number, _| (service.to_string(), number)));
        assert_eq!(sorted(RowOrder::ServiceSeverityText), in_order_of(&batch, |service, _, number, text| (service.to_string(), number, text.to_string())));
        assert_eq!(
            sorted(RowOrder::ServiceScopeSeverity),
            in_order_of(&batch, |service, scope, number, text| (service.to_string(), scope.to_string(), number, text.to_string()))
        );
        assert!(sort_by_service(&batch, RowOrder::Time).is_err());

        // The columns each order declares in the file, by name.
        for (order, columns) in [
            (RowOrder::ServiceSeverityText, vec![col::SERVICE_NAME, col::SEVERITY_NUMBER, col::SEVERITY_TEXT, col::TIMESTAMP_NS]),
            (RowOrder::ServiceScopeSeverity, vec![col::SERVICE_NAME, col::SCOPE_NAME, col::SEVERITY_NUMBER, col::SEVERITY_TEXT, col::TIMESTAMP_NS]),
        ] {
            assert_eq!(order.to_string().parse::<RowOrder>().unwrap(), order);
            let props = writer_properties(&ParquetOptions { order, ..Default::default() }, Shape::Otel).unwrap();
            let file = encode(&sort_by_service(&batch, order).unwrap(), &props, 0, vec![]).unwrap();
            let schema = file.metadata.file_metadata().schema_descr();
            let names: Vec<String> = file.metadata.row_group(0).sorting_columns().unwrap().iter().map(|s| schema.column(s.column_idx as usize).name().to_string()).collect();
            assert_eq!(names, columns);
        }
    }

    #[test]
    fn a_text_starts_as_its_template_does() {
        let start = |text: &str| {
            let start = text_start(text.as_bytes());
            let end = start.iter().position(|&b| b == 0).unwrap_or(start.len());
            String::from_utf8(start[..end].to_vec()).unwrap()
        };
        // Numbers, times and identifiers are left out whole; what is between them stays.
        assert_eq!(start("GetCartAsync called with userId=0650382c-9a6d-11f0-a593-1e18b38d367b"), "GetCartAsync called with userId=----");
        assert_eq!(start("GetCartAsync called with userId=b155b056-98da-11f0-aa16-ba2277eb1212"), "GetCartAsync called with userId=----");
        assert_eq!(start("[2025-09-23 00:09:11+00:00] \"POST /getquote HTTP/1.1\" 200 5"), "[-- ::+:] \"POST /getquote HTTP/.\"  ");
        assert_eq!(start("took 12ms"), "took ");
        assert_eq!(start(""), "");
        // A word of letters alone that a UUID happens to hold stays: the lines still begin alike before it.
        assert_eq!(start("id=adefbbfa-1"), "id=adefbbfa-");
        // No more than the room there is, and a word cut by it is kept as far as it goes...
        let long = "word ".repeat(40);
        assert_eq!(start(&long).len(), TEXT_START_BYTES);
        assert_eq!(start(&format!("{}{}", "x".repeat(60), "abcdefgh rest")), format!("{}abcd", "x".repeat(60)));
        // ...unless a digit later in it takes it out.
        assert_eq!(start(&format!("{}{}", "x".repeat(60), " abcdefgh9 rest")), format!("{} ", "x".repeat(60)) + " re");
    }

    #[test]
    fn lines_that_begin_alike_lie_together_within_a_severity() {
        let texts = ["charge request received", "GetCartAsync called with userId=", "failed to place order", "cache full: cannot add item "];
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = |n: usize| {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % n
        };
        // (service, severity number, text, an identifier, time)
        let rows: Vec<(&str, i32, &str, usize, i64)> = (0..3000).map(|_| (["cart", "ad"][next(2)], [9, 17][next(2)], texts[next(texts.len())], next(100_000), next(50) as i64)).collect();
        let mut b = LogBatchBuilder::new();
        for &(service, severity, text, id, ts) in &rows {
            b.push_timestamp(ts);
            b.observed_ns.push(0);
            b.trace_id.push(&[1; 16]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(b"x");
            b.sev_num.push(severity);
            b.service.push(service.as_bytes());
            b.body.push(format!("{text}{id:05}").as_bytes());
            b.res_schema_url.push(b"");
            b.res_attrs.keys().push(b"k");
            b.res_attrs.values().push(b"v");
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(b"");
            b.scope_version.push(b"");
            b.scope_attrs.end_row();
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        let batch = b.finish().0;
        let sorted = bodies(&sort_by_service(&batch, RowOrder::ServiceSeverityBody).unwrap());
        // The slow way: service, severity, the text without its identifier, time, arrival.
        let mut expected: Vec<usize> = (0..rows.len()).collect();
        expected.sort_by_key(|&i| (rows[i].0, rows[i].1, rows[i].2, rows[i].4, i));
        let expected: Vec<String> = expected.into_iter().map(|i| format!("{}{:05}", rows[i].2, rows[i].3)).collect();
        assert_eq!(sorted, expected);

        assert_eq!("service-severity-body".parse::<RowOrder>().unwrap(), RowOrder::ServiceSeverityBody);
        assert_eq!(RowOrder::ServiceSeverityBody.to_string(), "service-severity-body");
        let props = writer_properties(&ParquetOptions { order: RowOrder::ServiceSeverityBody, ..Default::default() }, Shape::Otel).unwrap();
        let file = encode(&sort_by_service(&batch, RowOrder::ServiceSeverityBody).unwrap(), &props, 0, vec![]).unwrap();
        let schema = file.metadata.file_metadata().schema_descr();
        let names: Vec<String> = file.metadata.row_group(0).sorting_columns().unwrap().iter().map(|s| schema.column(s.column_idx as usize).name().to_string()).collect();
        assert_eq!(names, [col::SERVICE_NAME, col::SEVERITY_NUMBER, col::SEVERITY_TEXT]);
    }

    #[test]
    fn a_file_of_rows_each_from_its_own_source_and_severity_is_still_sorted() {
        // 70,000 services and 70,000 severity texts take 34 bits to number,
        // more than the sort's integer has room for.
        let names: Vec<(String, String)> = (0..70_000u32).map(|i| (format!("svc-{:05}", i.wrapping_mul(7919) % 70_000), format!("sev-{:05}", i.wrapping_mul(104_729) % 70_000))).collect();
        let rows: Vec<(&str, &str, i32, &str, i64)> = names.iter().enumerate().map(|(i, (service, text))| (service.as_str(), "", 9, text.as_str(), (i % 100) as i64)).collect();
        let batch = sources_of(&rows);
        let sorted = bodies(&sort_by_service(&batch, RowOrder::ServiceSeverityText).unwrap());
        assert_eq!(sorted, in_order_of(&batch, |service, _, number, text| (service.to_string(), number, text.to_string())));
    }

    #[test]
    fn late_rows_come_after_the_others_each_part_in_its_order() {
        // (service, time): rows 1 and 4 are late.
        let rows = [("b", 50), ("a", 5), ("a", 40), ("b", 30), ("b", 1), ("a", 20)];
        let late = [false, true, false, false, true, false];
        let batch = services_of(&rows);
        let times = |batch: &RecordBatch| batch.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<Int64Type>().values().to_vec();

        let (sorted, first) = sort_by_service_apart(&batch, RowOrder::ServiceSeverityBody, Some(&late)).unwrap();
        assert_eq!((times(&sorted), first), (vec![20, 40, 30, 50, 5, 1], 4));
        let (sorted, first) = sort_by_time_apart(&batch, Some(&late)).unwrap();
        assert_eq!((times(&sorted), first), (vec![20, 30, 40, 50, 1, 5], 4));
        let (sorted, first) = late_rows_apart(&batch, &late).unwrap();
        assert_eq!((times(&sorted), first), (vec![50, 40, 30, 20, 5, 1], 4));
        // No row late: one part, as without.
        let (sorted, first) = sort_by_service_apart(&batch, RowOrder::ServiceSeverityBody, Some(&[false; 6])).unwrap();
        assert_eq!((times(&sorted), first), (times(&sort_by_service(&batch, RowOrder::ServiceSeverityBody).unwrap()), 6));
        assert_eq!(sort_by_time_apart(&batch, None).unwrap().1, 6);
        // A part of the sorted batch is a file like any other.
        let props = writer_properties(&ParquetOptions::default(), Shape::Otel).unwrap();
        let (sorted, first) = sort_by_service_apart(&batch, RowOrder::ServiceSeverityBody, Some(&late)).unwrap();
        let file = encode(&sorted.slice(first, 2), &props, 0, vec![]).unwrap();
        assert_eq!(file.metadata.file_metadata().num_rows(), 2);
    }

    #[test]
    fn sorts_and_round_trips_through_parquet() {
        let batch = batch_of(&[30, 10, 20, 10]);
        let sorted = sort_by_time(&batch).unwrap();
        let bodies: Vec<&str> = (0..4).map(|i| sorted.column_by_name(col::BODY).unwrap().as_string::<i32>().value(i)).collect();
        assert_eq!(bodies, ["row 1", "row 3", "row 2", "row 0"]);

        let props = writer_properties(&ParquetOptions::default(), Shape::Otel).unwrap();
        let file = encode(&sorted, &props, 0, vec![("siglake.test".to_string(), "kept".to_string())]).unwrap();
        assert_eq!(file.metadata.file_metadata().num_rows(), 4);
        let kv = file.metadata.file_metadata().key_value_metadata().unwrap();
        assert!(kv.iter().any(|kv| kv.key == "siglake.test" && kv.value.as_deref() == Some("kept")));

        let reader = ParquetRecordBatchReaderBuilder::try_new(file.bytes.clone()).unwrap().build().unwrap();
        let read: Vec<RecordBatch> = reader.collect::<Result<_, _>>().unwrap();
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].num_rows(), 4);
        let ts = read[0].column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<Int64Type>();
        assert_eq!(ts.values().to_vec(), vec![10, 10, 20, 30]);
        let attrs = read[0].column_by_name(col::RESOURCE_ATTRIBUTES).unwrap().as_map();
        assert_eq!(attrs.value(0).len(), 1);
        assert!(read[0].column_by_name(col::SPAN_ID).unwrap().is_null(0));
    }

    /// Rows whose resource maps repeat, some given a template and some
    /// their entries one by one; with the sources of the maps noted or not.
    fn repeating(noted: bool) -> RecordBatch {
        repeating_rows(noted, 4_000, 40)
    }

    fn repeating_rows(noted: bool, rows: usize, own: usize) -> RecordBatch {
        let template = |pairs: &[(&str, &str)]| {
            let mut t = crate::batch::MapTemplate::default();
            for (key, value) in pairs {
                t.push_key(key.as_bytes());
                t.values().push(value.as_bytes());
            }
            t
        };
        let mut templates = vec![template(&[("pod", "a-1"), ("zone", "west")]), template(&[("pod", "b-2"), ("zone", "west")]), template(&[]), template(&[("zone", "west"), ("pod", "a-1")])];
        // More of them where there are more rows, as a fleet has.
        for n in 0..rows / 400 {
            let (pod, node, image) = (format!("checkout-{n:05}-{:x}", n * 2654435761), format!("ip-10-0-{}-{}.internal", n % 250, n % 13), format!("registry.example/checkout:{}", n % 17));
            templates.push(template(&[("k8s.pod.name", &pod), ("k8s.node.name", &node), ("container.image", &image), ("zone", "west")]));
        }
        let mut b = LogBatchBuilder::new();
        if noted {
            b.note_sources();
        }
        for i in 0..rows {
            b.push_timestamp(((i * 7919) % rows) as i64);
            b.observed_ns.push(0);
            b.trace_id.push(&[]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(b"INFO");
            b.sev_num.push(9);
            b.service.push(format!("svc-{}", i % 3).as_bytes());
            b.body.push(format!("row {i}").as_bytes());
            b.res_schema_url.push(b"");
            if i % 5 == 4 {
                b.res_attrs.keys().push(b"pod");
                b.res_attrs.values().push(format!("own-{}", i % own).as_bytes());
                b.res_attrs.keys().push(b"zone");
                b.res_attrs.values().push(b"west");
                b.res_attrs.end_row();
            } else {
                b.res_attrs.push_template(&templates[(i / 3) % templates.len()]);
            }
            b.scope_schema_url.push(b"");
            b.scope_name.push(b"");
            b.scope_version.push(b"");
            b.scope_attrs.push_template(&templates[2 + i % 2]);
            b.log_attrs.keys().push(b"n");
            b.log_attrs.values().push(format!("{}", i % 11).as_bytes());
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        b.finish().0
    }

    #[test]
    fn maps_whose_strings_are_kept_once_are_written_as_the_same_file() {
        let props = writer_properties(&ParquetOptions::default(), Shape::Otel).unwrap();
        let files: Vec<EncodedFile> = [false, true]
            .into_iter()
            .map(|noted| {
                let batch = repeating(noted);
                let resources = batch.column_by_name(col::RESOURCE_ATTRIBUTES).unwrap().as_map();
                assert_eq!(matches!(resources.keys().data_type(), arrow::datatypes::DataType::Dictionary(..)), noted);
                encode(&sort_by_service(&batch, RowOrder::Service).unwrap(), &props, 0, vec![]).unwrap()
            })
            .collect();
        // The file is the table's, with no sign of how the batch held its
        // strings: the same bytes either way.
        assert!(files[0].bytes == files[1].bytes, "{} and {} bytes", files[0].bytes.len(), files[1].bytes.len());
        let read: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(files[1].bytes.clone()).unwrap().build().unwrap().collect::<Result<_, _>>().unwrap();
        let rows: usize = read.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, 4_000);
        let resources = read[0].column_by_name(col::RESOURCE_ATTRIBUTES).unwrap().as_map();
        assert_eq!(resources.keys().data_type(), &arrow::datatypes::DataType::Utf8);
        // No row was sent a number or a boolean: the file is without the
        // nine maps of those.
        assert_eq!(read[0].num_columns(), LogBatchBuilder::new().schema().fields().len() - 9);
    }

    #[test]
    fn rows_are_gathered_as_arrow_gathers_them() {
        for noted in [false, true] {
            let batch = repeating(noted);
            let rows = UInt32Array::from_iter_values((0..batch.num_rows() as u32).map(|i| (i * 7919 + 13) % batch.num_rows() as u32).chain([0, 0, 3999]));
            let (ours, arrows) = (take_rows(&batch, &rows).unwrap(), arrow::compute::take_record_batch(&batch, &rows).unwrap());
            assert_eq!(ours, arrows);
            // And of a part of the batch.
            let sliced = batch.slice(5, 100);
            let rows = UInt32Array::from(vec![99, 0, 50, 50]);
            assert_eq!(take_rows(&sliced, &rows).unwrap(), arrow::compute::take_record_batch(&sliced, &rows).unwrap());
        }
    }

    /// The same at the size of a file as ingest writes one, where the
    /// strings kept are too many for a dictionary page and the values are
    /// written plain after the first of them.
    #[test]
    fn maps_whose_strings_are_kept_once_are_written_as_the_same_large_file() {
        let props = writer_properties(&ParquetOptions::default(), Shape::Otel).unwrap();
        let sizes: Vec<(usize, Bytes)> = [false, true]
            .into_iter()
            .map(|noted| {
                let batch = repeating_rows(noted, 600_000, 200_000);
                let file = encode(&sort_by_service(&batch, RowOrder::Service).unwrap(), &props, 0, vec![]).unwrap();
                let schema = file.metadata.file_metadata().schema_descr();
                for c in 0..schema.num_columns() {
                    let column = file.metadata.row_group(0).column(c);
                    if schema.column(c).path().string().starts_with("resource_attributes") {
                        eprintln!("noted {noted} {} {} bytes, {:?}", schema.column(c).path().string(), column.compressed_size(), column.encodings().collect::<Vec<_>>());
                    }
                }
                (file.bytes.len(), file.bytes)
            })
            .collect();
        assert!(sizes[0].1 == sizes[1].1, "{} and {} bytes", sizes[0].0, sizes[1].0);
    }

    /// The first million rows of a payload file of logs, named by
    /// SIGLAKE_TEST_PAYLOADS, from its frame SIGLAKE_TEST_SKIP: decoded with
    /// the maps of a resource carried each string once and not, and written
    /// as a file each. Nothing is checked where no file is named.
    #[test]
    fn a_payload_file_is_written_as_the_same_file_either_way() {
        let Ok(path) = std::env::var("SIGLAKE_TEST_PAYLOADS") else { return };
        let skip: usize = std::env::var("SIGLAKE_TEST_SKIP").ok().and_then(|n| n.parse().ok()).unwrap_or(0);
        let payloads = crate::payload_file::PayloadFile::open(std::path::Path::new(&path)).unwrap();
        let props = writer_properties(&ParquetOptions { order: RowOrder::ServiceSeverityBody, ..Default::default() }, Shape::Otel).unwrap();
        let files: Vec<EncodedFile> = [false, true]
            .into_iter()
            .map(|noted| {
                let mut rows = crate::otlp::Rows::new(Shape::Otel);
                if noted {
                    rows.note_sources();
                }
                let mut next = skip;
                while rows.rows() < 1_000_000 && next < payloads.len() {
                    let frame = payloads.frame(next);
                    let raw = match payloads.encoding {
                        crate::payload_file::Encoding::Zstd => zstd::bulk::decompress(&frame.body, frame.raw_len as usize).unwrap(),
                        _ => frame.body.to_vec(),
                    };
                    rows.decode(&raw);
                    next += 1;
                }
                let batch = rows.finish().0;
                encode(&sort_by_service(&batch, RowOrder::ServiceSeverityBody).unwrap(), &props, 0, vec![]).unwrap()
            })
            .collect();
        let schema = files[0].metadata.file_metadata().schema_descr();
        for c in 0..schema.num_columns() {
            let sizes: Vec<i64> = files.iter().map(|file| file.metadata.row_groups().iter().map(|group| group.column(c).compressed_size()).sum()).collect();
            if sizes[0] != sizes[1] {
                eprintln!("{} {} and {} bytes", schema.column(c).path().string(), sizes[0], sizes[1]);
            }
        }
        eprintln!("{} rows, {} and {} bytes", files[0].rows, files[0].bytes.len(), files[1].bytes.len());
        assert!(files[0].bytes == files[1].bytes, "{} and {} bytes", files[0].bytes.len(), files[1].bytes.len());
    }

    #[test]
    fn parses_codecs() {
        assert_eq!("zstd".parse::<Codec>().unwrap(), Codec::Zstd(1));
        assert_eq!("zstd:3".parse::<Codec>().unwrap(), Codec::Zstd(3));
        assert_eq!("snappy".parse::<Codec>().unwrap(), Codec::Snappy);
        assert!("brotli".parse::<Codec>().is_err());
    }
}
