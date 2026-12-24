//! Indexes and summaries built for each file while it is written.
//!
//! These are the structures siglake 0.5 builds when it drains its write-ahead log
//! into Parquet, in the same on-disk formats, so the work measured here is the
//! same work:
//!
//! * a row count per minute (`siglake.time_buckets.v1`, JSON),
//! * row counts per distinct value of a few low-cardinality columns
//!   (`siglake.group_counts.v1`),
//! * a bloom filter over the character trigrams of the body, for the file and
//!   for each row group (`siglake.raw_trigram_bloom.v1`,
//!   `siglake.raw_trigram_rowgroup_blooms.v1`),
//! * an inverted index from body terms to row ordinals (`KIDX`), in the
//!   footer when small and in a Puffin file beside the data file otherwise.
//!
//! Two more that siglake 0.5's write path does not build, because the two text
//! structures above give a reader little:
//!
//! * a bloom filter over the whole terms of the body
//!   (`siglake.raw_token_bloom.v1`, a key siglake 0.5 does not read today), which
//!   tells a reader that a file does not hold a term without fetching its
//!   index;
//! * the inverted index in siglake 0.5's segmented layout (`KIDS` version 2, blob
//!   type `siglake-inverted-seg-v2`), where a directory at the end says which
//!   few kilobytes hold a term. It indexes every term of a row, not the first
//!   64.
//!
//! The trigram and inverted builders each have a `Reference` flavor that
//! follows siglake 0.5's implementation step for step. Both flavors produce the
//! same bytes. The reference exists to check the fast builder and to show what
//! the original approach costs in this pipeline.

use std::collections::{BTreeMap, HashSet};
use std::str::FromStr;
use std::time::Instant;

use ahash::{AHashMap, AHashSet};
use anyhow::{bail, Context, Result};
use arrow::array::{Array, AsArray, MapArray, RecordBatch, StringArray};
use arrow::datatypes::{Int32Type, Int64Type, TimestampMicrosecondType};
use bytes::Bytes;

use crate::batch::{col, Shape};
use crate::parquet_out::even;
use crate::keys::{key_hash, seeded_hash, BuiltKeys, KeysBuilder, KEYS_BLOB_TYPE, KEYS_TABLE_BLOB_TYPE, KEY_ROW_BITS};

pub const TIME_BUCKETS_KEY: &str = "siglake.time_buckets.v1";
pub const GROUP_COUNTS_KEY: &str = "siglake.group_counts.v1";
pub const TRIGRAM_BLOOM_KEY: &str = "siglake.raw_trigram_bloom.v1";
pub const TRIGRAM_ROWGROUP_BLOOMS_KEY: &str = "siglake.raw_trigram_rowgroup_blooms.v1";
pub const INVERTED_INDEX_KEY: &str = "siglake.inverted_index.v1";
pub const INVERTED_INDEX_CRC32_KEY: &str = "siglake.inverted_index.crc32.v1";
pub const INVERTED_INDEX_BLOB_TYPE: &str = "siglake-inverted-v1";
/// Footer key of the bloom over whole terms. Not one of siglake 0.5's keys: it
/// removed a token bloom before its first release, in favour of trigrams.
pub const TERM_BLOOM_KEY: &str = "siglake.raw_token_bloom.v1";
pub const SEG2_BLOB_TYPE: &str = "siglake-inverted-seg-v2";
/// siglake's own layout of the segmented index, not one of siglake 0.5's: see
/// [`Seg2Writer`].
pub const SEG3_BLOB_TYPE: &str = "siglake-inverted-seg-v3";
/// That layout with every word of a row a term, however short, and beside a
/// term's rows the places it has in each: see [`Seg2Writer`].
pub const SEG4_BLOB_TYPE: &str = "siglake-inverted-seg-v4";
/// The property of an index blob that names the columns whose values are
/// terms of it, separated by commas.
pub const FIELDS_PROPERTY: &str = "fields";
/// What a dictionary block of the newer layout is cut at. Larger than
/// siglake 0.5's: the directory a reader keeps names every block.
pub const SEG3_BLOCK_BYTES: usize = 16 << 10;
/// Postings at least this long, before compression, are stored on their own,
/// so that a reader fetches a common term's postings and nothing else.
pub const SEG3_LARGE_BYTES: u32 = 512;
/// The values of columns that keep their rows apart however few rows hold
/// them, in one row group. They are few, and with all of them listed a
/// directory says of a value it does not list that no row holds it. Past this
/// many the rest are stored as words are, and the directory does not say so.
pub const SEG3_OWN_VALUES: u64 = 4096;
/// A word or a value that at least one row in this many of its row group
/// holds is listed in the directory with its count and where its rows are,
/// whether or not anything of it is stored on its own. Whether postings are
/// stored on their own goes by their length ([`SEG3_LARGE_BYTES`]), which in
/// ten million rows is reached by a term in a row of some twenty thousand
/// and in a million rows by one in a row of four thousand: a small file
/// listed fewer of its terms than a large one, and a question about a word
/// asked it for a dictionary block where the large files answered from their
/// directories. By share, a file lists what the others do.
pub const SEG3_LISTED_SHARE: u64 = 16_384;
/// And no term in fewer rows than this is listed for its share, or a file
/// of few rows would list its whole dictionary.
pub const SEG3_LISTED_ROWS: u32 = 64;

/// One row in how many lists a term: [`SEG3_LISTED_SHARE`], or what
/// `SIGLAKE_LIST_SHARE` says for a trial, where 0 lists no term for its
/// share.
fn listed_share() -> u64 {
    static SHARE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *SHARE.get_or_init(|| std::env::var("SIGLAKE_LIST_SHARE").ok().and_then(|v| v.parse().ok()).unwrap_or(SEG3_LISTED_SHARE))
}

/// Whether a term that `count` of its row group's `n_rows` rows hold is
/// listed in the directory for that alone. An attribute never is: a file
/// has thousands of them.
pub fn listed_for_rows(term: &[u8], count: u32, n_rows: u32) -> bool {
    let share = listed_share();
    term.first() != Some(&ATTRIBUTE_BYTE) && share != 0 && count >= SEG3_LISTED_ROWS && u64::from(count) * share >= u64::from(n_rows)
}
/// The rows of the attributes of one dictionary block take about this many
/// bytes before compression, or are those of one attribute: what a reader
/// brings with the rows of the attribute it asked for.
pub const SEG3_ATTRIBUTE_BLOCK_BYTES: usize = 128 << 10;
/// A term's rows as differences, compressed.
pub const SEG3_ROWS: u8 = 0;
/// A term's rows as one bit per row of the row group, compressed.
pub const SEG3_BITMAP: u8 = 1;
/// What a dictionary block of the segmented layout is cut at, as siglake 0.5 cuts
/// it: the terms' lengths plus six bytes each.
pub const SEG2_BLOCK_BYTES: usize = 4096;
const SEG2_ZSTD_LEVEL: i32 = 3;
pub const TERM_BLOOM_FPP: f64 = 0.01;

/// Width of a time bucket: one minute, aligned to the epoch.
pub const TIME_BUCKET_BASE_NS: i64 = 60_000_000_000;
/// Width of the buckets the per-value counts are split into for the table's
/// aggregates.
pub const HOUR_NS: i64 = 3_600_000_000_000;
/// Distinct values per column per file before the column is left out.
pub const GROUP_COUNT_CAP: usize = 1024;
/// The bytes those values may be together before the column is left out: as
/// many names of a kilobyte. The counts stand in the file's footer, and are
/// held for each file until its commit. A service's name of nine megabytes,
/// said once for two thousand rows, was seventy files of one commit with a
/// copy in each.
pub const GROUP_COUNT_BYTES: usize = 1 << 20;
/// The resource attribute counted as the host column.
pub const HOST_ATTRIBUTE: &str = "host.name";
pub const TRIGRAM_FPP: f64 = 0.01;
pub const MIN_TOKEN_LEN: usize = 3;
/// The columns whose values are terms of an index built with `fields`, in
/// byte order: the ones nearly every search of logs filters or groups by.
pub const FIELD_COLUMNS: [&str; 3] = [col::SCOPE_NAME, col::SERVICE_NAME, col::SEVERITY_TEXT];

/// The same for the traces table: a span has a name where a log record has
/// a severity. In order, as [`FIELD_COLUMNS`] are.
pub const SPAN_FIELD_COLUMNS: [&str; 3] = [col::SCOPE_NAME, col::SERVICE_NAME, crate::spans::col::SPAN_NAME];

/// The same for the metrics table: a data point has its metric's name.
pub const POINT_FIELD_COLUMNS: [&str; 3] = [crate::points::col::METRIC_NAME, col::SCOPE_NAME, col::SERVICE_NAME];

/// Every column whose values the index of some table holds as terms. A
/// table's metadata names which of them its own indexes hold.
pub const KNOWN_FIELD_COLUMNS: [&str; 5] = [col::SCOPE_NAME, col::SERVICE_NAME, col::SEVERITY_TEXT, crate::spans::col::SPAN_NAME, crate::points::col::METRIC_NAME];

/// The columns of a table of `shape` whose values an index holds as terms.
pub fn field_columns_of(shape: Shape) -> &'static [&'static str] {
    match shape {
        Shape::Otel | Shape::Events => &FIELD_COLUMNS,
        Shape::Traces => &SPAN_FIELD_COLUMNS,
        Shape::Metrics => &POINT_FIELD_COLUMNS,
    }
}
/// What the rows of each minute are listed under, in the way a column's
/// values are: a minute's term is this name and the minute's number. It is
/// not the name of a column, so it is none of [`FIELD_COLUMNS`].
pub const MINUTE_FIELD: &str = "timestamp/minute";
/// Microseconds in a minute: the time column counts microseconds.
pub const MINUTE_US: i64 = 60_000_000;
/// The longest column value that is a term. Rows with a longer one share the
/// column's [`field_rest_term`].
pub const FIELD_VALUE_MAX: usize = 1024;
pub const MAX_TOKENS_PER_ROW: usize = 64;
/// The first byte of a term that is an attribute of a row: a key of one of
/// its maps with the value under it. No word begins with it. Nor does a
/// column's value: those begin with zero, so they come before every
/// attribute and keep the places kept for them ([`SEG3_OWN_VALUES`]).
pub const ATTRIBUTE_BYTE: u8 = 1;
/// The longest value of an attribute that is a term. An attribute with a
/// longer one is found through the file's keys, however many rows hold it.
pub const ATTRIBUTE_VALUE_MAX: usize = 256;
/// How many rows of a file must hold an attribute for it to be a term of the
/// file's index. One that fewer hold is found through the file's keys
/// ([`crate::keys`]): a request's id is in a row or two, and as a term it
/// would cost its own length in the dictionary of every file it is in.
pub static ATTRIBUTE_TERM_ROWS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(16);
/// Whose attribute values the indexes of a table's files hold, and with
/// them the file's keys and the maps the table names as indexed. A value of
/// the table and not of the process: a compactor works on tables of each
/// kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Attributes {
    /// None.
    #[default]
    None,
    /// A resource's and a scope's (`resource-attributes`). They are the
    /// same for row after row, and cost a small part of what a record's
    /// own do.
    Resource,
    /// Those of a record's own map too (`attributes`).
    All,
}

impl Attributes {
    pub fn any(self) -> bool {
        self != Attributes::None
    }

    /// The maps of a table of `shape` whose entries they are, in byte order,
    /// each with its field id.
    pub fn maps(self, shape: Shape) -> &'static [(&'static str, i32)] {
        match self {
            Attributes::None => &[],
            Attributes::Resource => attribute_columns_of(shape, false),
            Attributes::All => attribute_columns_of(shape, true),
        }
    }
}
/// The property of a file's keys that names the maps whose attributes are
/// among them, separated by commas. Its name says how an attribute is
/// hashed ([`attribute_hash`]): a file that named them under another was
/// written with another hash, and is read as holding none among its keys.
pub const ATTRIBUTES_PROPERTY: &str = "seeded-attributes";
/// An inverted index larger than this goes to a sidecar file.
pub const INDEX_FOOTER_MAX_BYTES: usize = 1 << 20;
/// zstd level of the inverted index sidecar. siglake 0.5 writes level 3.
pub static SIDECAR_ZSTD_LEVEL: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(3);
const GROUP_COUNTS_ZSTD_LEVEL: i32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavor {
    Fast,
    /// siglake 0.5's algorithm, step for step.
    Reference,
}

/// Which structures a worker builds for each file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexSet {
    pub time_buckets: bool,
    pub group_counts: bool,
    pub trigram: Option<Flavor>,
    /// siglake 0.5's `KIDX` index: the first 64 terms of each row, one blob.
    pub inverted: Option<Flavor>,
    /// A bloom over every term of the body.
    pub term_bloom: bool,
    /// The inverted index in the segmented layout, over every term.
    pub seg2: bool,
    /// The same index in siglake's layout: larger dictionary blocks, and the
    /// postings of common terms stored one by one.
    pub seg3: bool,
    /// With `seg3`: every word of a row is a term, however short, and the
    /// index says where in its rows a term stands, which is what answers a
    /// phrase without reading the rows.
    pub positions: bool,
    /// With `seg3`: the values of [`FIELD_COLUMNS`] are terms too, so that a
    /// filter on one of those columns is answered like a word, and rows are
    /// counted per value, without reading the column.
    pub fields: bool,
    /// With `seg3`: the minute of a row's time is a term too, under
    /// [`MINUTE_FIELD`], so that rows are counted by minute, hour or day
    /// without reading the time column.
    pub minutes: bool,
    /// With `seg3`, in a table whose rows are asked for by a column few rows
    /// share a value of ([`Shape::key_column`]): the rows of each value, see
    /// [`crate::keys`]. For spans, the rows of each trace.
    pub keys: bool,
    /// With `seg3`: the attributes of a row are found without reading the
    /// rows. An attribute is a key of one of the row's maps with the value
    /// under it; one that many rows of a file hold is a term of the file's
    /// index, and one that few hold is among the file's keys
    /// ([`ATTRIBUTE_TERM_ROWS`]).
    pub attributes: bool,
    /// With `attributes`: those of a record's own map too, and not only its
    /// resource's and its scope's ([`Attributes`]).
    pub record_attributes: bool,
    /// With `seg3`: a word is a run of letters and digits of any script,
    /// lowercased by Unicode's rules ([`any_script_words`]), and not of
    /// ASCII letters and digits alone. Every table a server makes has it,
    /// whatever list the server is given; a table's own list is without it
    /// where the table was made by a release whose words were ASCII, and
    /// whoever writes that table again writes its words as they were.
    pub any_script: bool,
}

impl IndexSet {
    /// The set as a server is asked for it: with the words of any script
    /// that every table a server makes has, where there are words at all.
    pub fn asked(list: &str) -> Result<IndexSet> {
        let mut set: IndexSet = list.parse()?;
        set.any_script = set.seg3;
        Ok(set)
    }

    /// Whose attribute values the index holds.
    pub fn attributes_of(&self) -> Attributes {
        match (self.attributes, self.record_attributes) {
            (false, _) => Attributes::None,
            (true, false) => Attributes::Resource,
            (true, true) => Attributes::All,
        }
    }

    pub fn any(&self) -> bool {
        self.time_buckets || self.group_counts || self.trigram.is_some() || self.inverted.is_some() || self.term_bloom || self.seg2 || self.seg3
    }
}

impl std::fmt::Display for IndexSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let flavored = |name: &'static str, reference: &'static str, flavor: Option<Flavor>| match flavor {
            Some(Flavor::Fast) => Some(name),
            Some(Flavor::Reference) => Some(reference),
            None => None,
        };
        let parts: Vec<&str> = [
            self.time_buckets.then_some("time-buckets"),
            self.group_counts.then_some("group-counts"),
            flavored("trigram", "trigram-ref", self.trigram),
            flavored("inverted", "inverted-ref", self.inverted),
            self.term_bloom.then_some("term-bloom"),
            self.seg2.then_some("seg2"),
            self.seg3.then_some("seg3"),
            self.positions.then_some("positions"),
            self.fields.then_some("fields"),
            self.minutes.then_some("minutes"),
            self.keys.then_some("keys"),
            self.attributes.then_some(if self.record_attributes { "attributes" } else { "resource-attributes" }),
            self.any_script.then_some("any-script"),
        ]
        .into_iter()
        .flatten()
        .collect();
        if parts.is_empty() {
            f.write_str("none")
        } else {
            f.write_str(&parts.join(","))
        }
    }
}

impl FromStr for IndexSet {
    type Err = anyhow::Error;

    /// `none`, `all` (what siglake 0.5's write path builds), `next` (the counts,
    /// the term bloom and the segmented index), or a comma-separated list of
    /// `time-buckets`, `group-counts`, `trigram`, `trigram-ref`, `inverted`,
    /// `inverted-ref`, `term-bloom`, `seg2`, `seg3`, `positions`, `fields`,
    /// `minutes`, `keys`, `attributes`, `resource-attributes`, `any-script`.
    fn from_str(s: &str) -> Result<Self> {
        let mut set = IndexSet::default();
        for part in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            match part {
                "none" => {}
                "all" => {
                    set = IndexSet {
                        time_buckets: true,
                        group_counts: true,
                        trigram: Some(Flavor::Fast),
                        inverted: Some(Flavor::Fast),
                        ..Default::default()
                    }
                }
                "next" => set = IndexSet { time_buckets: true, group_counts: true, term_bloom: true, seg2: true, ..Default::default() },
                "term-bloom" => set.term_bloom = true,
                "seg2" => set.seg2 = true,
                "seg3" => set.seg3 = true,
                "positions" => set.positions = true,
                "fields" => set.fields = true,
                "minutes" => set.minutes = true,
                "keys" => set.keys = true,
                "attributes" => (set.attributes, set.record_attributes) = (true, true),
                "resource-attributes" => set.attributes = true,
                "any-script" => set.any_script = true,
                "time-buckets" => set.time_buckets = true,
                "group-counts" => set.group_counts = true,
                "trigram" => set.trigram = Some(Flavor::Fast),
                "trigram-ref" => set.trigram = Some(Flavor::Reference),
                "inverted" => set.inverted = Some(Flavor::Fast),
                "inverted-ref" => set.inverted = Some(Flavor::Reference),
                other => bail!(
                    "unknown index {other:?}: use none, all, next, or any of time-buckets, group-counts, trigram, trigram-ref, inverted, inverted-ref, term-bloom, seg2, seg3, positions, fields, minutes, keys, attributes, resource-attributes, any-script"
                ),
            }
        }
        if usize::from(set.seg2) + usize::from(set.seg3) + usize::from(set.inverted.is_some()) > 1 {
            bail!("a file has one index sidecar: choose one of inverted, seg2, seg3");
        }
        if set.positions && !set.seg3 {
            bail!("positions are kept in the seg3 index: add seg3");
        }
        if set.fields && !set.seg3 {
            bail!("column values are kept in the seg3 index: add seg3");
        }
        if set.minutes && !set.seg3 {
            bail!("the rows of each minute are kept in the seg3 index: add seg3");
        }
        if set.keys && !set.seg3 {
            bail!("the rows of each key are kept in the file of the seg3 index: add seg3");
        }
        if set.attributes && !set.seg3 {
            bail!("attributes are kept in the seg3 index and beside it: add seg3");
        }
        if set.any_script && !set.seg3 {
            bail!("words of any script are terms of the seg3 index: add seg3");
        }
        Ok(set)
    }
}

/// Time and size of one file's index build.
#[derive(Debug, Default, Clone, Copy)]
pub struct IndexStats {
    pub time_buckets_ns: u64,
    pub group_counts_ns: u64,
    pub trigram_ns: u64,
    pub inverted_ns: u64,
    /// Bytes added to the Parquet footer (keys and values).
    pub footer_bytes: u64,
    /// Bytes of the sidecar file, after compression.
    pub sidecar_bytes: u64,
    /// Bytes of the inverted index before compression.
    pub inverted_raw_bytes: u64,
    pub terms: u64,
    pub postings: u64,
    pub trigrams: u64,
    /// Where the trigram time went: reading the bodies, then building and
    /// encoding the blooms.
    pub trigram_scan_ns: u64,
    pub trigram_bloom_ns: u64,
    /// Where the inverted index time went: finding and counting terms,
    /// placing postings, ordering terms, and wrapping the result.
    pub inverted_terms_ns: u64,
    pub inverted_postings_ns: u64,
    pub inverted_order_ns: u64,
    pub inverted_wrap_ns: u64,
    pub term_bloom_ns: u64,
    /// Bytes of the term bloom before it is written as hex.
    pub term_bloom_bytes: u64,
    /// Words whose place in their row the index holds, and the bytes those
    /// places take before compression and as stored.
    pub words: u64,
    pub positions_raw_bytes: u64,
    pub positions_bytes: u64,
    /// Terms that are values of columns, and the time to list their rows.
    pub field_terms: u64,
    pub fields_ns: u64,
    /// Keys ([`crate::keys`]), the bytes they and their rows take, and the
    /// time to gather them.
    pub keys: u64,
    pub keys_bytes: u64,
    pub keys_ns: u64,
    /// Attributes that are terms, the rows listed under those, the rows
    /// listed under an attribute among the keys, and the time to list them.
    pub attribute_terms: u64,
    pub attribute_rows: u64,
    pub attribute_keyed_rows: u64,
    pub attributes_ns: u64,
    /// The most different terms the text of one row group held, as the
    /// bound of a table's terms counts them, a term longer than sixteen
    /// bytes as [`LONG_TERM_COUNTS`]: what its table of terms was filled
    /// with ([`build_within`]).
    pub table_terms: u64,
}

impl IndexStats {
    pub fn add(&mut self, other: &IndexStats) {
        self.time_buckets_ns += other.time_buckets_ns;
        self.group_counts_ns += other.group_counts_ns;
        self.trigram_ns += other.trigram_ns;
        self.inverted_ns += other.inverted_ns;
        self.footer_bytes += other.footer_bytes;
        self.sidecar_bytes += other.sidecar_bytes;
        self.inverted_raw_bytes += other.inverted_raw_bytes;
        self.terms += other.terms;
        self.postings += other.postings;
        self.trigrams += other.trigrams;
        self.trigram_scan_ns += other.trigram_scan_ns;
        self.trigram_bloom_ns += other.trigram_bloom_ns;
        self.inverted_terms_ns += other.inverted_terms_ns;
        self.inverted_postings_ns += other.inverted_postings_ns;
        self.inverted_order_ns += other.inverted_order_ns;
        self.inverted_wrap_ns += other.inverted_wrap_ns;
        self.term_bloom_ns += other.term_bloom_ns;
        self.term_bloom_bytes += other.term_bloom_bytes;
        self.words += other.words;
        self.positions_raw_bytes += other.positions_raw_bytes;
        self.positions_bytes += other.positions_bytes;
        self.field_terms += other.field_terms;
        self.fields_ns += other.fields_ns;
        self.keys += other.keys;
        self.keys_bytes += other.keys_bytes;
        self.keys_ns += other.keys_ns;
        self.attribute_terms += other.attribute_terms;
        self.attribute_rows += other.attribute_rows;
        self.attribute_keyed_rows += other.attribute_keyed_rows;
        self.attributes_ns += other.attributes_ns;
        self.table_terms = self.table_terms.max(other.table_terms);
    }
}

/// One file's counts, in a form the committer can add up across files.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct FileSummary {
    pub rows: u64,
    /// Rows per minute, keyed by the start of the minute in nanoseconds.
    pub minutes: BTreeMap<i64, u64>,
    /// For each counted column: rows per distinct value within each hour,
    /// keyed by the start of the hour.
    pub groups: BTreeMap<String, BTreeMap<i64, ColumnCounts>>,
    /// Counted columns with more distinct values in this file than the cap.
    pub overflowed: Vec<String>,
}

/// What a worker attaches to one data file.
#[derive(Default)]
pub struct FileIndexes {
    /// Key-value pairs for the Parquet footer.
    pub footer: Vec<(String, String)>,
    /// The counts behind the time-bucket and group-count footers, present
    /// when both were built.
    pub summary: Option<FileSummary>,
    /// The inverted index as a Puffin file, when it is too large for the footer.
    pub sidecar: Option<Bytes>,
    pub stats: IndexStats,
}

/// The start of every term that is a value of `column`. A word is letters
/// and digits, so no word begins with the zero byte.
pub fn field_prefix(column: &str) -> Vec<u8> {
    let mut term = Vec::with_capacity(column.len() + 2);
    term.push(0);
    term.extend_from_slice(column.as_bytes());
    term.push(0);
    term
}

/// The term the rows whose `column` is `value` are listed under.
pub fn field_term(column: &str, value: &[u8]) -> Vec<u8> {
    let mut term = field_prefix(column);
    term.extend_from_slice(value);
    term
}

/// The term for the rows whose value of `column` is longer than
/// [`FIELD_VALUE_MAX`]. It sorts after every value's term and is none of them.
pub fn field_rest_term(column: &str) -> Vec<u8> {
    let mut term = field_prefix(column);
    *term.last_mut().expect("a prefix ends in its separator") = 1;
    term
}

/// One value of a column in a row group: its term, how many rows hold it, and
/// their ordinals as differences, each a LEB128 number.
pub struct FieldTerm {
    pub term: Vec<u8>,
    pub count: u32,
    pub rows: Vec<u8>,
}

/// The values of `columns` in `rows` as terms, in byte order. Every row is
/// under exactly one term of each column.
pub fn field_terms(columns: &[(&str, &StringArray)], rows: std::ops::Range<usize>) -> Vec<FieldTerm> {
    let mut out: Vec<FieldTerm> = Vec::new();
    for &(column, values) in columns {
        let first = out.len();
        let mut places: AHashMap<&[u8], usize> = AHashMap::new();
        let mut last_rows: Vec<u32> = Vec::new();
        let mut rest: Option<usize> = None;
        // Rows come in runs of one value, so most only compare with the row before.
        let mut previous: Option<(&[u8], usize)> = None;
        for (row, i) in rows.clone().enumerate() {
            let value = values.value(i).as_bytes();
            let at = match previous {
                Some((seen, at)) if seen == value => at,
                _ => {
                    let mut add = |term: Vec<u8>| {
                        out.push(FieldTerm { term, count: 0, rows: Vec::new() });
                        last_rows.push(0);
                        out.len() - 1
                    };
                    if value.len() > FIELD_VALUE_MAX {
                        *rest.get_or_insert_with(|| add(field_rest_term(column)))
                    } else {
                        *places.entry(value).or_insert_with(|| add(field_term(column, value)))
                    }
                }
            };
            previous = Some((value, at));
            let row = row as u32;
            let term = &mut out[at];
            put_uvarint(&mut term.rows, u64::from(row - last_rows[at - first]));
            last_rows[at - first] = row;
            term.count += 1;
        }
    }
    out.sort_unstable_by(|a, b| a.term.cmp(&b.term));
    out
}

/// Whether a term is a word of the text: not a column's value, and not an
/// attribute.
pub fn is_word(term: &[u8]) -> bool {
    term.first().is_some_and(|&first| first > ATTRIBUTE_BYTE)
}

/// The maps of a table of `shape` whose entries are attributes, in byte
/// order, each with its field id: with the map of a record's own, or the
/// resource's and the scope's alone.
pub fn attribute_columns_of(shape: Shape, record: bool) -> &'static [(&'static str, i32)] {
    match (shape, record) {
        (Shape::Otel, true) => &[(col::LOG_ATTRIBUTES, 21), (col::RESOURCE_ATTRIBUTES, 12), (col::SCOPE_ATTRIBUTES, 18)],
        (Shape::Otel, false) => &[(col::RESOURCE_ATTRIBUTES, 12), (col::SCOPE_ATTRIBUTES, 18)],
        (Shape::Traces, true) => &[(col::RESOURCE_ATTRIBUTES, 16), (col::SCOPE_ATTRIBUTES, 22), (crate::spans::col::SPAN_ATTRIBUTES, 25)],
        (Shape::Traces, false) => &[(col::RESOURCE_ATTRIBUTES, 16), (col::SCOPE_ATTRIBUTES, 22)],
        (Shape::Metrics, true) => &[
            (crate::points::col::POINT_ATTRIBUTES, crate::points::POINT_ATTRIBUTES_FIELD_ID),
            (col::RESOURCE_ATTRIBUTES, crate::points::RESOURCE_ATTRIBUTES_FIELD_ID),
            (col::SCOPE_ATTRIBUTES, crate::points::SCOPE_ATTRIBUTES_FIELD_ID),
        ],
        (Shape::Metrics, false) => &[(col::RESOURCE_ATTRIBUTES, crate::points::RESOURCE_ATTRIBUTES_FIELD_ID), (col::SCOPE_ATTRIBUTES, crate::points::SCOPE_ATTRIBUTES_FIELD_ID)],
        (Shape::Events, _) => &[],
    }
}

/// Every map whose entries the index of some table holds as attributes.
pub const KNOWN_ATTRIBUTE_COLUMNS: [&str; 5] =
    [col::LOG_ATTRIBUTES, col::RESOURCE_ATTRIBUTES, col::SCOPE_ATTRIBUTES, crate::spans::col::SPAN_ATTRIBUTES, crate::points::col::POINT_ATTRIBUTES];

/// Whether an entry under `key` is an attribute the index knows of. A key
/// holding a zero byte is not: its term would read as another key's.
pub fn attribute_key(key: &[u8]) -> bool {
    !key.contains(&0)
}

/// The term the rows holding `value` under `key` in `map` are listed under,
/// when they are listed under a term; and what is hashed for the key they
/// are listed under among a file's keys, when they are listed there.
pub fn attribute_term(map: &str, key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut term = Vec::with_capacity(map.len() + key.len() + value.len() + 3);
    term.push(ATTRIBUTE_BYTE);
    term.extend_from_slice(map.as_bytes());
    term.push(0);
    term.extend_from_slice(key);
    term.push(0);
    term.extend_from_slice(value);
    term
}

/// What the hash of an attribute under `key` in `map` is begun from: the
/// hash of what its term would be, up to where its value begins.
pub fn attribute_seed(map: &str, key: &[u8]) -> u64 {
    key_hash(&attribute_term(map, key, b""))
}

/// The hash the rows of an attribute are listed under among a file's keys,
/// from what its term would be: a hash of the value, begun from that of its
/// map and key ([`attribute_seed`]). A writer hashes each key it meets once,
/// and of each entry only the value.
pub fn attribute_hash(term: &[u8]) -> u64 {
    // Neither the map's name nor a key holds a zero byte: the value begins
    // after the second.
    let value = term.iter().enumerate().filter(|(_, byte)| **byte == 0).nth(1).map_or(term.len(), |(at, _)| at + 1);
    seeded_hash(key_hash(&term[..value]), &term[value..])
}

/// The strings of a map's keys, or of its values: where each ends, and their
/// bytes one after another.
///
/// Or each string once, and for each key or value its number among them:
/// so a decoder hands on the maps that repeat
/// ([`crate::batch::MapCol::note_sources`]).
#[derive(Clone, Copy)]
struct Strings<'a> {
    ends: &'a [i32],
    bytes: &'a [u8],
    numbers: Option<&'a [i32]>,
}

impl<'a> Strings<'a> {
    fn of(array: &'a StringArray) -> Self {
        Strings { ends: array.value_offsets(), bytes: array.value_data(), numbers: None }
    }

    #[inline]
    fn get(&self, i: usize) -> &'a [u8] {
        let i = match self.numbers {
            Some(numbers) => numbers[i] as usize,
            None => i,
        };
        &self.bytes[self.ends[i] as usize..self.ends[i + 1] as usize]
    }

    /// What tells the string from the others: its number, where each is kept
    /// once, and else itself.
    #[inline]
    fn told(&self, i: usize) -> (i32, &'a [u8]) {
        match self.numbers {
            Some(numbers) => (numbers[i], &[]),
            None => (0, self.get(i)),
        }
    }

    /// A hash of the `n` strings from `first`, the same for the same
    /// strings.
    fn hash(&self, hasher: &ahash::RandomState, first: usize, n: usize) -> u64 {
        match self.numbers {
            Some(numbers) => hasher.hash_one((n, &numbers[first..first + n])),
            None => hasher.hash_one((n, self.run(first, n))),
        }
    }

    /// The bytes of the `n` strings from `first`.
    #[inline]
    fn run(&self, first: usize, n: usize) -> &'a [u8] {
        &self.bytes[self.ends[first] as usize..self.ends[first + n] as usize]
    }

    /// Whether the `n` strings from `a` are the `n` from `b`. Of strings by
    /// their numbers: whether the numbers are the same, which is the same
    /// thing where each string is kept once. Were one kept twice, two maps
    /// that are the same could be taken for two, and no two for one.
    fn same(&self, a: usize, b: usize, n: usize) -> bool {
        if let Some(numbers) = self.numbers {
            return numbers[a..a + n] == numbers[b..b + n];
        }
        let (at_a, at_b) = (self.ends[a], self.ends[b]);
        self.run(a, n) == self.run(b, n) && (1..n).all(|j| self.ends[a + j] - at_a == self.ends[b + j] - at_b)
    }
}

/// One attribute as its map holds it.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Pair<'a> {
    key: &'a [u8],
    value: &'a [u8],
}

/// The rows of a row group that hold one attribute: how many, the last, and
/// all of them as differences.
#[derive(Default)]
struct PairRows {
    count: u32,
    last: u32,
    rows: Vec<u8>,
}

impl PairRows {
    #[inline]
    fn push(&mut self, row: u32) {
        put_uvarint(&mut self.rows, u64::from(row - self.last));
        self.last = row;
        self.count += 1;
    }
}

/// The attributes of a row group being read, each with its rows.
struct Pairs<'a> {
    places: AHashMap<Pair<'a>, u32>,
    held: Vec<PairRows>,
}

impl<'a> Pairs<'a> {
    #[inline]
    fn place(&mut self, pair: Pair<'a>) -> u32 {
        let held = &mut self.held;
        *self.places.entry(pair).or_insert_with(|| {
            held.push(PairRows::default());
            (held.len() - 1) as u32
        })
    }
}

/// Tells the first entry under each key of a row from the later ones: a
/// row's value under a key is the one its first entry gives. Rows are asked
/// about one after another, and the entries of each in their order.
///
/// A row has a few entries, and each is set beside those before it. Where it
/// has many the keys met are kept: a resource of 30,000 keys took a worker a
/// minute with each set beside every other, and every row that came to it
/// meanwhile waited as long.
#[derive(Default)]
struct Firsts<'a> {
    from: usize,
    to: usize,
    met: ahash::AHashSet<(i32, &'a [u8])>,
}

impl<'a> Firsts<'a> {
    const FEW: usize = 32;

    /// Whether `entry` is the first under its key of those `from` there on.
    #[inline]
    fn is_first(&mut self, keys: &Strings<'a>, from: usize, entry: usize) -> bool {
        if entry - from >= Self::FEW {
            return self.is_new(keys, from, entry);
        }
        let key = keys.told(entry);
        !(from..entry).any(|earlier| keys.told(earlier) == key)
    }

    #[cold]
    fn is_new(&mut self, keys: &Strings<'a>, from: usize, entry: usize) -> bool {
        if self.from != from || self.to <= from {
            *self = Firsts { from, to: from, met: Default::default() };
        }
        self.met.extend((self.to..entry).map(|earlier| keys.told(earlier)));
        self.to = entry + 1;
        self.met.insert(keys.told(entry))
    }
}

/// The entries of one row that are its attributes: the first under each key,
/// when the key is one the index knows of and the entry has a value.
#[inline]
fn attributes_of<'a>(keys: Strings<'a>, values: Strings<'a>, nulls: Option<&'a arrow::buffer::NullBuffer>, entries: std::ops::Range<usize>) -> impl Iterator<Item = Pair<'a>> + 'a {
    let (first, mut firsts) = (entries.start, Firsts::default());
    entries.filter_map(move |entry| {
        let key = keys.get(entry);
        if !firsts.is_first(&keys, first, entry) || !attribute_key(key) || nulls.is_some_and(|nulls| nulls.is_null(entry)) {
            return None;
        }
        Some(Pair { key, value: values.get(entry) })
    })
}

/// Lists the rows of each attribute of a map whose rows repeat whole maps: a
/// resource's attributes are those of every record it sent. Each row is
/// listed once, under its map: a row whose map is the one before costs a
/// comparison and a step, and nothing is hashed entry by entry. The rows of
/// an attribute are then those of the maps that hold it, and most are held
/// by one map, or by every map of a run of rows.
///
/// With `sources`, a number for each row that rows share only when their
/// maps are the same ([`crate::batch::MapCol::note_sources`]), a map is
/// read once for each number, and for the other rows not at all.
///
/// `pairs` holds nothing yet: its places are this map's.
fn list_whole_maps<'a>(offsets: &[i32], keys: Strings<'a>, values: Strings<'a>, sources: Option<&[u32]>, rows: std::ops::Range<usize>, pairs: &mut Pairs<'a>) {
    /// A map met in the row group: its entries, the places of its
    /// attributes, the next map met with the same hash, and its rows.
    struct Whole {
        first: usize,
        n: usize,
        places: std::ops::Range<usize>,
        next: u32,
        first_row: u32,
        held: PairRows,
    }
    const NONE: u32 = u32::MAX;
    assert!(pairs.held.is_empty(), "attributes listed before a map's own");
    let hasher = ahash::RandomState::new();
    let mut wholes: Vec<Whole> = Vec::new();
    let mut by_hash: AHashMap<u64, u32> = AHashMap::new();
    let mut places: Vec<u32> = Vec::new();
    let mut previous = NONE;
    let same = |whole: &Whole, first: usize, n: usize| whole.n == n && values.same(whole.first, first, n) && keys.same(whole.first, first, n);
    // The map of each source met, by its number less the lowest here.
    let (lowest, mut known): (u32, Vec<u32>) = match sources.map(|sources| &sources[rows.clone()]) {
        Some(sources) if !sources.is_empty() => {
            let (lowest, highest) = sources.iter().fold((u32::MAX, 0), |(lowest, highest), &source| (lowest.min(source), highest.max(source)));
            (lowest, vec![NONE; (highest - lowest) as usize + 1])
        }
        _ => (0, Vec::new()),
    };
    for i in rows.clone() {
        let (first, end) = (offsets[i] as usize, offsets[i + 1] as usize);
        let n = end - first;
        if n == 0 {
            continue;
        }
        let source = sources.map(|sources| (sources[i] - lowest) as usize);
        let met = source.map_or(NONE, |source| known[source]);
        let whole = if met != NONE {
            met
        } else if previous != NONE && same(&wholes[previous as usize], first, n) {
            // Rows come in runs of one resource, so many are the map before.
            previous
        } else {
            let hash = values.hash(&hasher, first, n);
            let mut at = by_hash.get(&hash).copied().unwrap_or(NONE);
            while at != NONE && !same(&wholes[at as usize], first, n) {
                at = wholes[at as usize].next;
            }
            if at == NONE {
                let start = places.len();
                places.extend(attributes_of(keys, values, None, first..end).map(|pair| pairs.place(pair)));
                at = wholes.len() as u32;
                let next = by_hash.insert(hash, at).unwrap_or(NONE);
                wholes.push(Whole { first, n, places: start..places.len(), next, first_row: 0, held: PairRows::default() });
            }
            at
        };
        if let Some(source) = source {
            known[source] = whole;
        }
        previous = whole;
        let row = (i - rows.start) as u32;
        let whole = &mut wholes[whole as usize];
        if whole.held.count == 0 {
            whole.first_row = row;
        }
        whole.held.push(row);
    }

    // The maps that hold each attribute, in the order they were met: the
    // first of them is the one with the earliest row.
    let n_pairs = pairs.held.len();
    let mut starts = vec![0u32; n_pairs + 1];
    for &place in &places {
        starts[place as usize + 1] += 1;
    }
    for place in 0..n_pairs {
        starts[place + 1] += starts[place];
    }
    let mut holders = vec![0u32; places.len()];
    let mut next = starts.clone();
    for (w, whole) in wholes.iter().enumerate() {
        for &place in &places[whole.places.clone()] {
            holders[next[place as usize] as usize] = w as u32;
            next[place as usize] += 1;
        }
    }
    // Attributes held by the same maps have the same rows: a service's
    // name and its version, a pod's name and its address.
    let mut alike: AHashMap<&[u32], u32> = AHashMap::new();
    let mut bits: Vec<u64> = Vec::new();
    let mut gathered: Vec<u32> = Vec::new();
    for place in 0..n_pairs {
        let held_by = &holders[starts[place] as usize..starts[place + 1] as usize];
        let listed = match held_by {
            [] => continue,
            [one] => {
                let held = &wholes[*one as usize].held;
                PairRows { count: held.count, last: held.last, rows: held.rows.clone() }
            }
            _ => {
                let count: u32 = held_by.iter().map(|&w| wholes[w as usize].held.count).sum();
                let first = wholes[held_by[0] as usize].first_row;
                let last = held_by.iter().map(|&w| wholes[w as usize].held.last).max().unwrap_or(first);
                if count == last - first + 1 {
                    // Every row from the first to the last: a step of one
                    // after the first.
                    let mut rows = Vec::with_capacity(count as usize + 4);
                    put_uvarint(&mut rows, u64::from(first));
                    rows.resize(rows.len() + count as usize - 1, 1);
                    PairRows { count, last, rows }
                } else if let Some(&like) = alike.get(held_by) {
                    let like = &pairs.held[like as usize];
                    PairRows { count: like.count, last: like.last, rows: like.rows.clone() }
                } else {
                    // The rows of the maps, put in order: marked where they
                    // are many among those they lie between, sorted where
                    // they are few.
                    let mut merged = PairRows { count: 0, last: 0, rows: Vec::with_capacity(count as usize + 4) };
                    let span = (last - first + 1) as usize;
                    let marked = span / 1024 < count as usize;
                    if marked {
                        bits.clear();
                        bits.resize(span.div_ceil(64), 0);
                    } else {
                        gathered.clear();
                    }
                    for &w in held_by {
                        let held = &wholes[w as usize].held.rows;
                        let (mut at, mut row) = (0usize, 0u32);
                        while at < held.len() {
                            let (mut step, mut shift) = (0u32, 0);
                            loop {
                                let byte = held[at];
                                at += 1;
                                step |= u32::from(byte & 0x7f) << shift;
                                if byte < 0x80 {
                                    break;
                                }
                                shift += 7;
                            }
                            row += step;
                            if marked {
                                let bit = (row - first) as usize;
                                bits[bit / 64] |= 1 << (bit % 64);
                            } else {
                                gathered.push(row);
                            }
                        }
                    }
                    if marked {
                        for (w, &word) in bits.iter().enumerate() {
                            let mut word = word;
                            while word != 0 {
                                merged.push(first + (w * 64) as u32 + word.trailing_zeros());
                                word &= word - 1;
                            }
                        }
                    } else {
                        gathered.sort_unstable();
                        for &row in &gathered {
                            merged.push(row);
                        }
                    }
                    alike.insert(held_by, place as u32);
                    merged
                }
            }
        };
        pairs.held[place] = listed;
    }
}

/// Whether the maps of `rows` are few maps repeated, as far as `sources`
/// says, a number for each row that rows share only when their maps are the
/// same: so when at most one row in eight has a number no row before it
/// has. A resource has a few attributes that are its own and many it shares,
/// and where each sender is its own resource the maps of a file are as many
/// as its rows: then they are read entry by entry, as a record's are.
/// Without numbers the maps are taken to repeat.
fn maps_repeat(sources: Option<&[u32]>, rows: std::ops::Range<usize>) -> bool {
    let Some(sources) = sources.map(|sources| &sources[rows]).filter(|sources| !sources.is_empty()) else { return true };
    let (lowest, highest) = sources.iter().fold((u32::MAX, 0), |(lowest, highest), &source| (lowest.min(source), highest.max(source)));
    let (span, few) = ((highest - lowest) as usize + 1, sources.len() / 8);
    if span <= few {
        return true;
    }
    let mut met = vec![0u64; span.div_ceil(64)];
    let mut distinct = 0usize;
    for &source in sources {
        let bit = (source - lowest) as usize;
        let (word, mask) = (&mut met[bit / 64], 1u64 << (bit % 64));
        distinct += usize::from(*word & mask == 0);
        *word |= mask;
    }
    distinct <= few
}

/// Lists the rows of each attribute of a map whose rows hold entries of
/// their own, as a record's attributes are: a request's id, a user, a path.
/// Most of the distinct attributes of such a map are in a row or two, and
/// those are never terms. So the entries are first counted, each under a
/// few bits of the hash its key among the file's keys is cut from; an
/// attribute counted fewer than `term_rows` times, with whatever shared its
/// counter, is in fewer rows than that, and its rows go to `keyed` at once.
/// Only the others are told apart and gathered in `pairs`, which holds
/// nothing yet.
#[allow(clippy::too_many_arguments)]
fn list_entries<'a>(
    name: &str,
    offsets: &[i32],
    keys: Strings<'a>,
    values: Strings<'a>,
    nulls: Option<&'a arrow::buffer::NullBuffer>,
    rows: std::ops::Range<usize>,
    term_rows: u32,
    pairs: &mut Pairs<'a>,
    keyed: &mut KeysBuilder,
    counts: &mut AttributeCounts,
) {
    let (first, end) = (offsets[rows.start] as usize, offsets[rows.end] as usize);
    // About a counter for every two entries, and no more of them than a
    // processor's own cache holds.
    let bits = ((end - first) / 2).max(1).next_power_of_two().trailing_zeros().clamp(12, 20);
    let mut seen = vec![0u8; 1 << bits];
    let counter = |hash: u64| (hash >> (64 - bits)) as usize;
    // A counter stops at 255: with a higher bar every attribute that
    // reaches it is told apart.
    let bar = term_rows.min(255) as u8;
    assert!(pairs.held.is_empty(), "attributes listed before a map's own");
    let mut hashes: Vec<u64> = Vec::with_capacity(end - first);
    let mut at: Vec<u32> = Vec::with_capacity(end - first);
    /// The last entry met at a place in its row: its key, what an
    /// attribute's hash under that key is begun from, whether it was the
    /// row's first entry under the key and so an attribute, and the value
    /// and hash of the last attribute there, once there has been one.
    struct Known<'k> {
        key: &'k [u8],
        seed: u64,
        counts: bool,
        value: Option<&'k [u8]>,
        hash: u64,
    }
    /// Marks an entry that is the attribute last met at its place.
    const AGAIN: u32 = 1 << 31;
    // Rows of one kind hold the same keys in the same order, and many hold
    // the same value under a key as the row before. So an entry is set
    // beside the last one at its place first: where every key of the row so
    // far is the row before's, what is known of that entry's key is true
    // of this one's, and where the value is the same too nothing is hashed.
    let mut before: Vec<Known<'a>> = Vec::new();
    let mut seeds: AHashMap<&'a [u8], u64> = AHashMap::new();
    let mut firsts = Firsts::default();
    for i in rows.clone() {
        let (from, to) = (offsets[i] as usize, offsets[i + 1] as usize);
        let mut alike = true;
        for entry in from..to {
            let key = keys.get(entry);
            let place = entry - from;
            if !(alike && before.get(place).is_some_and(|known| known.key == key)) {
                alike = false;
                let counts = attribute_key(key) && firsts.is_first(&keys, from, entry);
                let seed = *seeds.entry(key).or_insert_with(|| attribute_seed(name, key));
                let known = Known { key, seed, counts, value: None, hash: 0 };
                match before.get_mut(place) {
                    Some(held) => *held = known,
                    None => before.push(known),
                }
            }
            let known = &mut before[place];
            if !known.counts || nulls.is_some_and(|nulls| nulls.is_null(entry)) {
                continue;
            }
            let value = values.get(entry);
            let again = known.value == Some(value);
            if !again {
                (known.value, known.hash) = (Some(value), seeded_hash(known.seed, value));
            }
            let n = &mut seen[counter(known.hash)];
            *n = n.saturating_add(1);
            hashes.push(known.hash);
            at.push((entry - first) as u32 | if again { AGAIN } else { 0 });
        }
        before.truncate(to - from);
    }
    // The attributes told apart are found by their hashes. Two with one
    // hash are not both told apart: the rows of the later one go to the
    // keys, where a row is read before it is believed. An attribute met
    // again at its place goes where it went.
    const KEYED: u32 = u32::MAX;
    let mut places: AHashMap<u64, u32> = AHashMap::with_capacity(1024);
    let mut owners: Vec<Pair<'a>> = Vec::new();
    let mut went: Vec<u32> = Vec::new();
    let mut next = 0;
    for i in rows.clone() {
        let (from, to) = (offsets[i] as usize - first, offsets[i + 1] as usize - first);
        while next < at.len() && ((at[next] & !AGAIN) as usize) < to {
            let (hash, within, again) = (hashes[next], (at[next] & !AGAIN) as usize, at[next] & AGAIN != 0);
            next += 1;
            let place = within - from;
            if !again {
                let entry = first + within;
                let pair = Pair { key: keys.get(entry), value: values.get(entry) };
                let told = if seen[counter(hash)] < bar || pair.value.len() > ATTRIBUTE_VALUE_MAX {
                    KEYED
                } else {
                    match places.entry(hash) {
                        std::collections::hash_map::Entry::Occupied(held) => Some(*held.get()).filter(|told| owners[*told as usize] == pair).unwrap_or(KEYED),
                        std::collections::hash_map::Entry::Vacant(free) => {
                            owners.push(pair);
                            *free.insert(pairs.place(pair))
                        }
                    }
                };
                if went.len() <= place {
                    went.resize(place + 1, KEYED);
                }
                went[place] = told;
            }
            match went[place] {
                KEYED => {
                    keyed.push_key(hash >> KEY_ROW_BITS, i as u64);
                    counts.keyed_rows += 1;
                }
                told => pairs.held[told as usize].push((i - rows.start) as u32),
            }
        }
    }
}

/// Lists the rows of each attribute of a map whose strings are kept once
/// each, an entry being the numbers of its key and of its value among them
/// ([`crate::batch::MapCol::note_sources`]): what [`list_entries`] lists,
/// with an attribute known by its two numbers. A value in fewer entries
/// than `term_rows` is of no attribute in that many rows, and its rows go
/// to `keyed` at once; an entry that is the one last met at its place in a
/// row goes where that went; and nothing is hashed but a key the first time
/// it is met, and the value of an entry sent to the keys.
///
/// `pairs` holds nothing yet: its places are this map's.
#[allow(clippy::too_many_arguments)]
fn list_numbered<'a>(name: &str, offsets: &[i32], keys: Strings<'a>, values: Strings<'a>, rows: std::ops::Range<usize>, term_rows: u32, pairs: &mut Pairs<'a>, keyed: &mut KeysBuilder, counts: &mut AttributeCounts) {
    let (Some(key_numbers), Some(value_numbers)) = (keys.numbers, values.numbers) else { unreachable!("a map listed by numbers it has none of") };
    assert!(pairs.held.is_empty(), "attributes listed before a map's own");
    let (first, end) = (offsets[rows.start] as usize, offsets[rows.end] as usize);
    let mut entries_of = vec![0u32; values.ends.len() - 1];
    for &value in &value_numbers[first..end] {
        entries_of[value as usize] += 1;
    }
    /// What is known of a key once it is met: whether its entries are
    /// attributes, what an attribute's hash under it is begun from, and
    /// the last row with an entry under it, counted from one.
    #[derive(Clone, Copy, Default)]
    struct Key {
        met: bool,
        counts: bool,
        seed: u64,
        row: u32,
    }
    /// The attribute last met at a place in its row, and where its rows
    /// go: a place among the pairs, or the keys under its hash.
    #[derive(Clone, Copy)]
    struct Last {
        key: i32,
        value: i32,
        went: u32,
        hash: u64,
    }
    const KEYED: u32 = u32::MAX;
    let mut of_keys = vec![Key::default(); keys.ends.len() - 1];
    let mut before: Vec<Last> = Vec::new();
    let mut places: AHashMap<u64, u32> = AHashMap::with_capacity(1024);
    for i in rows.clone() {
        let (from, to) = (offsets[i] as usize, offsets[i + 1] as usize);
        let row = (i - rows.start) as u32;
        if before.len() < to - from {
            before.resize(to - from, Last { key: -1, value: -1, went: KEYED, hash: 0 });
        }
        for entry in from..to {
            let (key, value) = (key_numbers[entry], value_numbers[entry]);
            let of_key = &mut of_keys[key as usize];
            if !of_key.met {
                let bytes = keys.get(entry);
                *of_key = Key { met: true, counts: attribute_key(bytes), seed: attribute_seed(name, bytes), row: 0 };
            }
            // A row's value under a key is the one its first entry gives.
            if !of_key.counts || of_key.row == row + 1 {
                continue;
            }
            of_key.row = row + 1;
            let last = &mut before[entry - from];
            if last.key != key || last.value != value {
                let bytes = values.get(entry);
                let (went, hash) = if entries_of[value as usize] < term_rows || bytes.len() > ATTRIBUTE_VALUE_MAX {
                    (KEYED, seeded_hash(of_key.seed, bytes))
                } else {
                    (*places.entry((key as u64) << 32 | u64::from(value as u32)).or_insert_with(|| pairs.place(Pair { key: keys.get(entry), value: bytes })), 0)
                };
                *last = Last { key, value, went, hash };
            }
            match last.went {
                KEYED => {
                    keyed.push_key(last.hash >> KEY_ROW_BITS, i as u64);
                    counts.keyed_rows += 1;
                }
                went => pairs.held[went as usize].push(row),
            }
        }
    }
}

/// The strings of a map's keys or values, and which of them are missing
/// when any are.
fn map_strings<'a>(array: &'a arrow::array::ArrayRef, map: &str, what: &str) -> Result<(Strings<'a>, Option<&'a arrow::buffer::NullBuffer>)> {
    if let Some(kept) = array.as_dictionary_opt::<Int32Type>() {
        let strings = kept.values().as_string_opt::<i32>().with_context(|| format!("the {what} of {map} are not strings"))?;
        let strings = Strings { numbers: Some(&kept.keys().values()[..]), ..Strings::of(strings) };
        return Ok((strings, kept.keys().nulls().filter(|nulls| nulls.null_count() > 0)));
    }
    let array = array.as_string_opt::<i32>().with_context(|| format!("the {what} of {map} are not strings"))?;
    Ok((Strings::of(array), array.nulls().filter(|nulls| nulls.null_count() > 0)))
}

/// What listing the attributes of rows came to.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AttributeCounts {
    /// Attributes that are terms, and the rows listed under them.
    pub terms: u64,
    pub rows: u64,
    /// Rows listed under an attribute among the file's keys.
    pub keyed_rows: u64,
}

/// The attributes of `rows`, rows of a file from its row `rows.start`, in
/// `maps`: each map with its name. An attribute that `term_rows` of the rows
/// or more hold, and whose value is no longer than [`ATTRIBUTE_VALUE_MAX`],
/// is a term, and the terms are returned in byte order. The rows of every
/// other go to `keys`, under the key of what would have been its term.
///
/// Each row of an attribute is in one of the two, so a reader that asks both
/// misses none. What the keys say needs checking against the rows, as ever:
/// a key is a hash.
pub fn attribute_terms(maps: &[(&str, &MapArray, Option<&[u32]>)], rows: std::ops::Range<usize>, term_rows: u32, keys: &mut KeysBuilder, counts: &mut AttributeCounts) -> Result<Vec<FieldTerm>> {
    let mut out: Vec<FieldTerm> = Vec::new();
    for &(name, map, sources) in maps {
        let offsets = map.value_offsets();
        let (first, end) = (offsets[rows.start] as usize, offsets[rows.end] as usize);
        if first == end {
            continue;
        }
        let (keys_of, _) = map_strings(map.keys(), name, "keys")?;
        let (values_of, nulls) = map_strings(map.values(), name, "values")?;
        let mut pairs = Pairs { places: AHashMap::with_capacity(1024), held: Vec::new() };
        // The maps of a resource and of a scope are whole ones repeated row
        // after row, unless they are seen not to be; a record's own are its
        // own.
        if nulls.is_none() && (name == col::RESOURCE_ATTRIBUTES || name == col::SCOPE_ATTRIBUTES) && maps_repeat(sources, rows.clone()) {
            list_whole_maps(offsets, keys_of, values_of, sources, rows.clone(), &mut pairs);
        } else if nulls.is_none() && keys_of.numbers.is_some() && values_of.numbers.is_some() {
            list_numbered(name, offsets, keys_of, values_of, rows.clone(), term_rows, &mut pairs, keys, counts);
        } else {
            list_entries(name, offsets, keys_of, values_of, nulls, rows.clone(), term_rows, &mut pairs, keys, counts);
        }
        let Pairs { places, mut held } = pairs;
        for (pair, place) in places {
            let listed = &mut held[place as usize];
            let term = attribute_term(name, pair.key, pair.value);
            if listed.count >= term_rows && pair.value.len() <= ATTRIBUTE_VALUE_MAX {
                counts.terms += 1;
                counts.rows += u64::from(listed.count);
                out.push(FieldTerm { term, count: listed.count, rows: std::mem::take(&mut listed.rows) });
                continue;
            }
            counts.keyed_rows += u64::from(listed.count);
            let key = attribute_hash(&term) >> KEY_ROW_BITS;
            let (mut at, mut row) = (0usize, rows.start as u64);
            while at < listed.rows.len() {
                let (mut step, mut shift) = (0u64, 0);
                loop {
                    let byte = listed.rows[at];
                    at += 1;
                    step |= u64::from(byte & 0x7f) << shift;
                    if byte < 0x80 {
                        break;
                    }
                    shift += 7;
                }
                row += step;
                keys.push_key(key, row);
            }
        }
    }
    out.sort_unstable_by(|a, b| a.term.cmp(&b.term));
    Ok(out)
}

/// The values of a map of typed values ([`crate::batch::TYPED_ENDINGS`]).
enum Typed<'a> {
    Ints(&'a [i64]),
    Doubles(&'a [f64]),
    Bools(&'a arrow::array::BooleanArray),
}

impl Typed<'_> {
    /// What tells one value from another: two values written as the same
    /// text are one, as every decimal that is no number is.
    #[inline]
    fn bits(&self, entry: usize) -> u64 {
        match self {
            Typed::Ints(values) => values[entry] as u64,
            Typed::Doubles(values) if values[entry].is_nan() => f64::NAN.to_bits(),
            Typed::Doubles(values) => values[entry].to_bits(),
            Typed::Bools(values) => u64::from(values.value(entry)),
        }
    }

    /// The value as text, which is what the index lists it under.
    fn text(&self, entry: usize, out: &mut Vec<u8>) {
        out.clear();
        match self {
            Typed::Ints(values) => out.extend_from_slice(itoa::Buffer::new().format(values[entry]).as_bytes()),
            Typed::Doubles(values) => out.extend_from_slice(ryu::Buffer::new().format(values[entry]).as_bytes()),
            Typed::Bools(values) => out.extend_from_slice(if values.value(entry) { b"true" } else { b"false" }),
        }
    }
}

/// The text the index lists an attribute sent as a whole number under.
pub fn int_text(value: i64) -> String {
    itoa::Buffer::new().format(value).to_string()
}

/// The text the index lists an attribute sent as a decimal under: the
/// shortest that reads back as the same number, with a decimal point or
/// an exponent (`1.0`, `0.25`, `1e21`).
pub fn double_text(value: f64) -> String {
    ryu::Buffer::new().format(value).to_string()
}

/// The text the index lists an attribute sent as a boolean under.
pub fn bool_text(value: bool) -> &'static str {
    if value {
        "true"
    } else {
        "false"
    }
}

/// The attributes of `rows` in the maps of typed values `typed`, each map
/// with its name: added to `out` and to `keys` as [`attribute_terms`] adds
/// those of a map of strings, a number or a boolean under its text
/// ([`int_text`], [`double_text`], [`bool_text`]) and the map of its type's
/// own name. So the rows of a value are found by the type it was sent as,
/// as they are read: `span_attributes_int` holds what was sent as a whole
/// number under a span's attributes, and `span_attributes` what was sent as
/// a string. Returns whether it added a term, after which `out` is not in
/// order.
///
/// A row whose entries are those of the row before costs a comparison for
/// each: a resource's are those of every row it sent.
pub fn typed_attribute_terms(typed: &[(String, &MapArray)], rows: std::ops::Range<usize>, term_rows: u32, keys: &mut KeysBuilder, counts: &mut AttributeCounts, out: &mut Vec<FieldTerm>) -> Result<bool> {
    let mut added = false;
    let mut text: Vec<u8> = Vec::new();
    for (name, map) in typed {
        let offsets = map.value_offsets();
        let (first, end) = (offsets[rows.start] as usize, offsets[rows.end] as usize);
        if first == end {
            continue;
        }
        let (keys_of, key_nulls) = map_strings(map.keys(), name, "keys")?;
        let values = if let Some(values) = map.values().as_primitive_opt::<Int64Type>() {
            Typed::Ints(values.values())
        } else if let Some(values) = map.values().as_primitive_opt::<arrow::datatypes::Float64Type>() {
            Typed::Doubles(values.values())
        } else if let Some(values) = map.values().as_boolean_opt() {
            Typed::Bools(values)
        } else {
            bail!("the values of {name} are {}, and neither numbers nor booleans", map.values().data_type());
        };
        let nulls = map.values().nulls().filter(|nulls| nulls.null_count() > 0);
        let mut firsts = Firsts::default();
        // Each attribute met: its key's number and what tells its value
        // from another, with an entry that holds it and the place of its
        // rows. The number is the map's own for the key where it keeps
        // each key once, and one given here otherwise.
        let mut numbered: AHashMap<&[u8], u32> = AHashMap::new();
        let mut places: AHashMap<(u32, u64), (usize, u32)> = AHashMap::new();
        let mut held: Vec<PairRows> = Vec::new();
        // The entry at each place of the row before, and where its rows go.
        const NONE: usize = usize::MAX;
        let mut before: Vec<(usize, u32)> = Vec::new();
        for i in rows.clone() {
            let (from, to) = (offsets[i] as usize, offsets[i + 1] as usize);
            if before.len() < to - from {
                before.resize(to - from, (NONE, 0));
            }
            for entry in from..to {
                let last = &mut before[entry - from];
                // The entry of the row before at this place, where it is
                // the same attribute: nothing of it is looked at again.
                let bits = values.bits(entry);
                if last.0 != NONE && values.bits(last.0) == bits && keys_of.told(last.0) == keys_of.told(entry) && nulls.is_none() && firsts.is_first(&keys_of, from, entry) {
                    held[last.1 as usize].push((i - rows.start) as u32);
                    continue;
                }
                let key = keys_of.get(entry);
                if !attribute_key(key) || key_nulls.is_some_and(|nulls| nulls.is_null(entry)) || nulls.is_some_and(|nulls| nulls.is_null(entry)) || !firsts.is_first(&keys_of, from, entry) {
                    last.0 = NONE;
                    continue;
                }
                let number = match keys_of.numbers {
                    Some(numbers) => numbers[entry] as u32,
                    None => {
                        let next = numbered.len() as u32;
                        *numbered.entry(key).or_insert(next)
                    }
                };
                let place = places.entry((number, bits)).or_insert_with(|| {
                    held.push(PairRows::default());
                    (entry, (held.len() - 1) as u32)
                });
                *last = (entry, place.1);
                held[last.1 as usize].push((i - rows.start) as u32);
            }
        }
        for (entry, place) in places.into_values() {
            let listed = &mut held[place as usize];
            let key = keys_of.get(entry);
            values.text(entry, &mut text);
            let term = attribute_term(name, key, &text);
            if listed.count >= term_rows && text.len() <= ATTRIBUTE_VALUE_MAX {
                counts.terms += 1;
                counts.rows += u64::from(listed.count);
                out.push(FieldTerm { term, count: listed.count, rows: std::mem::take(&mut listed.rows) });
                added = true;
                continue;
            }
            counts.keyed_rows += u64::from(listed.count);
            let key = attribute_hash(&term) >> KEY_ROW_BITS;
            let (mut at, mut row) = (0usize, rows.start as u64);
            while let Some(step) = read_uvarint(&listed.rows, &mut at) {
                row += step;
                keys.push_key(key, row);
            }
        }
    }
    Ok(added)
}

/// The maps of typed values in `batch` that stand beside the maps `of`
/// ([`crate::batch::TYPED_ENDINGS`]), each with its name: where a map's
/// attributes are indexed, so are those of the three beside it. A file
/// written before attribute values kept their types has none.
fn typed_attribute_maps<'a>(batch: &'a RecordBatch, of: &[(&'static str, i32)]) -> Result<Vec<(String, &'a MapArray)>> {
    let mut maps = Vec::new();
    for &(base, _) in of {
        for name in crate::batch::typed_names(base) {
            let Some(column) = batch.column_by_name(&name) else { continue };
            let map = column.as_map_opt().with_context(|| format!("the {name} column is not a map"))?;
            maps.push((name, map));
        }
    }
    Ok(maps)
}

/// The maps `of` in `batch`, whose entries are the attributes to index:
/// each with where its rows came from, when the batch says
/// ([`crate::batch::source_column`]).
fn attribute_maps<'a>(batch: &'a RecordBatch, of: &[(&'static str, i32)]) -> Result<Vec<(&'static str, &'a MapArray, Option<&'a [u32]>)>> {
    of.iter()
        .map(|&(name, _)| {
            let column = batch.column_by_name(name).with_context(|| format!("no {name} column to index the attributes of"))?;
            let sources = match batch.column_by_name(&crate::batch::source_column(name)) {
                Some(sources) => {
                    let sources = sources.as_primitive_opt::<arrow::datatypes::UInt32Type>().with_context(|| format!("the sources of {name} are not numbers"))?;
                    Some(&sources.values()[..])
                }
                None => None,
            };
            Ok((name, column.as_map_opt().with_context(|| format!("the {name} column is not a map"))?, sources))
        })
        .collect()
}

/// What an index of a table of `shape` names as holding the values of: the
/// columns, with the severity number where rows have one, the minutes when
/// it lists rows by minute, and the maps when it holds their attributes.
pub fn indexed_fields(shape: Shape, fields: bool, minutes: bool, attributes: Attributes) -> Vec<&'static str> {
    let mut named: Vec<&'static str> = if fields { field_columns_of(shape).to_vec() } else { Vec::new() };
    if fields && !matches!(shape, Shape::Traces | Shape::Metrics) {
        named.push(SEVERITY_FIELD);
    }
    if minutes {
        named.push(MINUTE_FIELD);
    }
    named.extend(attributes.maps(shape).iter().map(|(name, _)| *name));
    named
}

/// The minute a time in microseconds falls in, counted from 1970.
pub fn minute_of(time_us: i64) -> i64 {
    time_us.div_euclid(MINUTE_US)
}

/// A minute as the value its rows are listed under: ten digits, so that the
/// minutes of our era are in time order as terms.
pub fn minute_value(minute: i64) -> String {
    format!("{minute:010}")
}

/// The minute a value of [`MINUTE_FIELD`] names.
pub fn value_minute(value: &str) -> Option<i64> {
    value.parse().ok()
}

/// What an index lists the rows of each severity number under. Not the name
/// of a column, since the values are not all the column's own: a number from
/// 0 to [`SEVERITY_MAX`], which is every one OpenTelemetry defines, is under
/// its two digits, any below under `<` and any above under `>`. So a
/// comparison of the number with a constant in that range is a few terms,
/// whatever numbers the rows hold.
pub const SEVERITY_FIELD: &str = "severity_number/level";

/// The largest severity number OpenTelemetry defines.
pub const SEVERITY_MAX: i64 = 24;

/// The value a severity number is listed under.
pub fn severity_value(number: i64) -> String {
    match number {
        ..0 => "<".to_string(),
        0..=SEVERITY_MAX => format!("{number:02}"),
        _ => ">".to_string(),
    }
}

/// How a column compares with a constant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compare {
    Eq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

/// The values of [`SEVERITY_FIELD`] whose rows together are exactly the rows
/// with a severity number that compares so with `number`. None when no set
/// of values is that: the numbers below 0 are listed as one, and those above
/// [`SEVERITY_MAX`] as one, so a comparison that divides either is not
/// answered by the index.
pub fn severity_values(compare: Compare, number: i64) -> Option<Vec<String>> {
    // The numbers that compare so, as a range with its ends; no end where
    // the comparison sets none.
    let (low, high) = match compare {
        Compare::Eq => (Some(number), Some(number)),
        Compare::GtEq => (Some(number), None),
        Compare::Gt => (Some(number.checked_add(1)?), None),
        Compare::LtEq => (None, Some(number)),
        Compare::Lt => (None, Some(number.checked_sub(1)?)),
    };
    // The same range in what the index lists: -1 for every number below 0,
    // one more than the largest for every number above it.
    let low = match low {
        None => -1,
        Some(low) if (0..=SEVERITY_MAX + 1).contains(&low) => low,
        Some(_) => return None,
    };
    let high = match high {
        None => SEVERITY_MAX + 1,
        Some(high) if (-1..=SEVERITY_MAX).contains(&high) => high,
        Some(_) => return None,
    };
    Some((low..=high).map(severity_value).collect())
}

/// The rows of a row group as terms of `field`, in byte order, built as
/// [`field_terms`] builds a column's: `keys` gives a number for each row and
/// `value` what a number is listed under, and every row is under one term.
fn keyed_terms(field: &str, keys: impl Iterator<Item = i64>, value: fn(i64) -> String) -> Vec<FieldTerm> {
    let mut out: Vec<FieldTerm> = Vec::new();
    let mut places: AHashMap<i64, usize> = AHashMap::new();
    let mut last_rows: Vec<u32> = Vec::new();
    // Rows of one number come in runs, so most only compare with the row before.
    let mut previous: Option<(i64, usize)> = None;
    for (row, key) in keys.enumerate() {
        let at = match previous {
            Some((seen, at)) if seen == key => at,
            _ => *places.entry(key).or_insert_with(|| {
                out.push(FieldTerm { term: field_term(field, value(key).as_bytes()), count: 0, rows: Vec::new() });
                last_rows.push(0);
                out.len() - 1
            }),
        };
        previous = Some((key, at));
        let row = row as u32;
        let term = &mut out[at];
        put_uvarint(&mut term.rows, u64::from(row - last_rows[at]));
        last_rows[at] = row;
        term.count += 1;
    }
    out.sort_unstable_by(|a, b| a.term.cmp(&b.term));
    out
}

/// The minutes of `rows` as terms: every row is under the term of its minute.
pub fn minute_terms(times_us: &[i64], rows: std::ops::Range<usize>) -> Vec<FieldTerm> {
    keyed_terms(MINUTE_FIELD, rows.map(|i| minute_of(times_us[i])), minute_value)
}

/// The severity numbers of `rows` as terms: every row is under the term of
/// its number, or of the numbers below or above those it has a term for.
pub fn severity_terms(numbers: &[i32], rows: std::ops::Range<usize>) -> Vec<FieldTerm> {
    keyed_terms(SEVERITY_FIELD, rows.map(|i| i64::from(numbers[i]).clamp(-1, SEVERITY_MAX + 1)), severity_value)
}

/// The columns of `batch`, rows of a table of `shape`, whose values are terms.
fn field_columns(batch: &RecordBatch, shape: Shape) -> Result<Vec<(&'static str, &StringArray)>> {
    field_columns_of(shape)
        .iter()
        .map(|&name| {
            let column = batch.column_by_name(name).with_context(|| format!("no {name} column to index the values of"))?;
            Ok((name, column.as_string_opt::<i32>().with_context(|| format!("the {name} column is not of strings"))?))
        })
        .collect()
}

/// Buffers a worker keeps between files.
#[derive(Default)]
pub struct Scratch {
    group: Option<TrigramBits>,
    file: Option<TrigramBits>,
    inverted: InvertedScratch,
}

/// Build the selected structures for `batch`, whose rows are already in the
/// order they will have in the file.
pub fn build(batch: &RecordBatch, shape: Shape, set: &IndexSet, row_group_rows: usize, scratch: &mut Scratch) -> Result<FileIndexes> {
    Ok(build_rows(batch, shape, set, &even(batch.num_rows(), row_group_rows.max(1)), 0, scratch)?.0)
}

/// [`build`] for a file whose row groups end after the rows that `ends` says
/// ([`crate::parquet_out::Groups`]) and whose index of terms is built from a table of no
/// more than `most_terms` different terms: the structures of the batch's
/// first rows, and how many rows those are. All of them, unless the text of
/// a row group held as many terms as that with rows still unread: then the
/// rows before the first of those, which are a file of their own, and what
/// is left of the batch is for whoever asked to build again.
///
/// The table is what a build holds that grows with the terms and not with
/// the rows: 32 bytes a place, with a place in two or more empty, and as
/// much again to put the terms in order and to place their rows. Rows whose
/// words are mostly their own (ids, addresses, encoded bytes) fill it by the
/// row, where the words of ordinary text are met again and again; a batch
/// of such rows, cut by its rows as every batch is, would have a table of
/// gigabytes in each worker at once. Zero is no bound. A term longer than
/// sixteen bytes has no place in that table and holds several times one
/// in a map beside it, so it is counted as [`LONG_TERM_COUNTS`] terms. The
/// table is found
/// full before a row is read and never within one: a file's last row is
/// read whole, so its table holds up to the bound and that row's terms,
/// and a row that alone holds more than the bound ends the file it is in,
/// or is a file of its own where it is a file's first. The words of rows
/// that are cut off are read twice: once to find where, once for their
/// file.
///
/// Only that table is bounded: the terms of the shape's text column, by
/// the row group, in the index of words by row group (`seg2`, `seg3`).
/// The index asked for as `inverted` reads a table of the whole batch
/// with no bound, as does the filter of terms of a file of several row
/// groups, and the values of attributes and of fields have tables of
/// their own that nothing bounds. [`build`] has no bound at all, and is
/// what the fold of late rows builds its files with ([`crate::fold`]).
pub fn build_within(batch: &RecordBatch, shape: Shape, set: &IndexSet, ends: &[usize], most_terms: usize, scratch: &mut Scratch) -> Result<(FileIndexes, usize)> {
    let (indexes, rows) = build_rows(batch, shape, set, ends, most_terms, scratch)?;
    if rows == batch.num_rows() {
        return Ok((indexes, rows));
    }
    // The same rows read the same way stop nowhere sooner.
    let ends: Vec<usize> = ends.iter().copied().filter(|&end| end < rows).chain([rows]).collect();
    let (indexes, again) = build_rows(&batch.slice(0, rows), shape, set, &ends, most_terms, scratch)?;
    anyhow::ensure!(again == rows, "the {rows} rows a table of {most_terms} terms holds were cut again, at {again}");
    Ok((indexes, rows))
}

/// What [`build_within`] does, once: the structures and the batch's rows,
/// or nothing of use and the row at which the table of terms was full.
fn build_rows(batch: &RecordBatch, shape: Shape, set: &IndexSet, ends: &[usize], most_terms: usize, scratch: &mut Scratch) -> Result<(FileIndexes, usize)> {
    let mut out = FileIndexes::default();
    if !set.any() || batch.num_rows() == 0 {
        return Ok((out, batch.num_rows()));
    }
    let ts = batch.column_by_name(col::TIMESTAMP_NS).context("timestamp_ns column")?.as_primitive::<Int64Type>().values();
    let mut summary = FileSummary { rows: batch.num_rows() as u64, ..Default::default() };
    if set.time_buckets {
        let t = Instant::now();
        summary.minutes = count_minutes(ts);
        out.footer.push((TIME_BUCKETS_KEY.to_string(), minutes_json(&summary.minutes)));
        out.stats.time_buckets_ns = t.elapsed().as_nanos() as u64;
    }
    if set.group_counts {
        let t = Instant::now();
        // Counted per hour, which is what the table's aggregates need; the
        // footer gets the sum over the file's hours.
        let mut columns: BTreeMap<String, ColumnCounts> = BTreeMap::new();
        let mut counted = |name: &str, by_hour: Option<BTreeMap<i64, ColumnCounts>>| match by_hour {
            Some(by_hour) => {
                columns.insert(name.to_string(), sum_hours(&by_hour));
                summary.groups.insert(name.to_string(), by_hour);
            }
            None => summary.overflowed.push(name.to_string()),
        };
        let columns_counted: &[&str] = match shape {
            Shape::Otel => &[col::SERVICE_NAME, col::SEVERITY_TEXT],
            // The four columns siglake 0.5 counts for its events table.
            Shape::Events => {
                &[crate::events::col::HOST, crate::events::col::SOURCE, crate::events::col::SOURCETYPE, crate::events::col::INDEX]
            }
            Shape::Traces => &[col::SERVICE_NAME, crate::spans::col::SPAN_NAME],
            Shape::Metrics => &[col::SERVICE_NAME, crate::points::col::METRIC_NAME],
        };
        for &name in columns_counted {
            let array = batch.column_by_name(name).with_context(|| format!("{name} column"))?.as_string::<i32>();
            counted(name, count_values_by_hour(array.iter(), ts, GROUP_COUNT_CAP));
        }
        if shape != Shape::Events {
            let resources = batch.column_by_name(col::RESOURCE_ATTRIBUTES).context("resource_attributes column")?.as_map();
            counted(HOST_ATTRIBUTE, count_values_by_hour(map_values(resources, HOST_ATTRIBUTE), ts, GROUP_COUNT_CAP));
        }
        if let Some(blob) = encode_group_counts(&columns)? {
            out.footer.push((GROUP_COUNTS_KEY.to_string(), blob));
        }
        out.stats.group_counts_ns = t.elapsed().as_nanos() as u64;
    }
    if set.time_buckets && set.group_counts {
        out.summary = Some(summary);
    }

    let (text_column, text_field_id) = shape.text_column();
    let body = batch.column_by_name(text_column).with_context(|| format!("{text_column} column"))?.as_string::<i32>();
    if let Some(flavor) = set.trigram {
        let t = Instant::now();
        let mut scan_ns = 0u64;
        let (file_bloom, group_blooms, distinct) = match flavor {
            Flavor::Fast => trigram_blooms(Text::of(body), ends, scratch, &mut scan_ns),
            Flavor::Reference => reference::trigram_blooms(body, ends),
        };
        if let Some(bloom) = file_bloom {
            out.footer.push((TRIGRAM_BLOOM_KEY.to_string(), hex(&bloom.to_bytes())));
            out.footer.push((TRIGRAM_ROWGROUP_BLOOMS_KEY.to_string(), hex(&rowgroup_blooms_bytes(&group_blooms))));
        }
        out.stats.trigrams = distinct as u64;
        out.stats.trigram_ns = t.elapsed().as_nanos() as u64;
        out.stats.trigram_scan_ns = scan_ns;
        out.stats.trigram_bloom_ns = out.stats.trigram_ns.saturating_sub(scan_ns);
    }
    let text = Text::of(body);
    // Set once the bloom of the file's terms has been taken from a table that
    // was being filled anyway.
    let mut term_bloom_done = false;
    let add_term_bloom = |out: &mut FileIndexes, s: &InvertedScratch| {
        let t = Instant::now();
        if let Some(bloom) = term_bloom(s) {
            let bytes = bloom.to_bytes();
            out.stats.term_bloom_bytes = bytes.len() as u64;
            out.footer.push((TERM_BLOOM_KEY.to_string(), hex(&bytes)));
        }
        out.stats.term_bloom_ns += t.elapsed().as_nanos() as u64;
    };
    if let Some(flavor) = set.inverted {
        let t = Instant::now();
        let built = match flavor {
            Flavor::Fast => {
                let built = inverted_index(text, set.term_bloom, &mut scratch.inverted);
                if set.term_bloom {
                    add_term_bloom(&mut out, &scratch.inverted);
                    term_bloom_done = true;
                }
                built
            }
            Flavor::Reference => reference::inverted_index((0..body.len()).map(|i| body.value(i))),
        };
        out.stats.terms = built.terms;
        out.stats.postings = built.postings;
        out.stats.inverted_raw_bytes = built.bytes.len() as u64;
        out.stats.inverted_terms_ns = built.terms_ns;
        out.stats.inverted_postings_ns = built.postings_ns;
        out.stats.inverted_order_ns = built.order_ns;
        let wrap = Instant::now();
        if built.bytes.len() <= INDEX_FOOTER_MAX_BYTES {
            out.footer.push((INVERTED_INDEX_KEY.to_string(), hex(&built.bytes)));
            out.footer.push((INVERTED_INDEX_CRC32_KEY.to_string(), format!("{:08x}", crc32fast::hash(&built.bytes))));
        } else {
            let properties = [
                ("column", text_column.to_string()),
                ("rows", body.len().to_string()),
                ("terms", built.terms.to_string()),
                ("raw-bytes", built.bytes.len().to_string()),
                ("crc32", format!("{:08x}", crc32fast::hash(&built.bytes))),
            ];
            let level = SIDECAR_ZSTD_LEVEL.load(std::sync::atomic::Ordering::Relaxed);
            let file = puffin_file(INVERTED_INDEX_BLOB_TYPE, text_field_id, &built.bytes, Some(level), &properties)?;
            out.stats.sidecar_bytes = file.len() as u64;
            out.sidecar = Some(Bytes::from(file));
        }
        out.stats.inverted_wrap_ns = wrap.elapsed().as_nanos() as u64;
        out.stats.inverted_ns = t.elapsed().as_nanos() as u64 - out.stats.term_bloom_ns;
    }
    if (set.fields || set.minutes || set.attributes) && shape == Shape::Events {
        bail!("column values, minutes and attributes are indexed for the tables with a column per field");
    }
    if set.seg2 || set.seg3 {
        let t = Instant::now();
        let columns = if set.fields { field_columns(batch, shape)? } else { Vec::new() };
        // A span has no severity, and neither has a data point.
        let numbers = match set.fields && !matches!(shape, Shape::Traces | Shape::Metrics) {
            true => {
                let column = batch.column_by_name(col::SEVERITY_NUMBER).context("no severity_number column to index the values of")?;
                Some(column.as_primitive_opt::<Int32Type>().context("the severity_number column is not of 32-bit numbers")?.values())
            }
            false => None,
        };
        // The time as the table's time column holds it, so that a minute
        // here is the minute a query finds there.
        let times = match set.minutes {
            true => {
                let column = batch.column_by_name(col::TIMESTAMP).context("no timestamp column to index the minutes of")?;
                Some(column.as_primitive_opt::<TimestampMicrosecondType>().context("the timestamp column does not count microseconds")?.values())
            }
            false => None,
        };
        let maps = attribute_maps(batch, set.attributes_of().maps(shape))?;
        let typed = typed_attribute_maps(batch, set.attributes_of().maps(shape))?;
        // The file's keys: the attributes too few rows hold to be terms, and
        // the values of the column rows are asked for by.
        let key_column = shape.key_column().filter(|_| set.keys);
        let mut keys = (set.attributes || key_column.is_some()).then(|| KeysBuilder::with_capacity(if key_column.is_some() { body.len() } else { 0 }));
        let term_rows = ATTRIBUTE_TERM_ROWS.load(std::sync::atomic::Ordering::Relaxed);
        let s = &mut scratch.inverted;
        s.any_script = set.any_script;
        let mut writer = match (set.seg3, set.positions) {
            (true, true) => Seg2Writer::new_v4(SEG3_BLOCK_BYTES)?,
            (true, false) => Seg2Writer::new_v3(SEG3_BLOCK_BYTES)?,
            _ => Seg2Writer::new()?,
        };
        let mut bloom_ns = 0;
        let mut start = 0;
        for &end in ends {
            let pass = Instant::now();
            let read = match set.positions {
                true => read_words_within(text, start..end, most_terms, s),
                false => read_terms_within(text, start..end, false, false, true, most_terms, s),
            };
            if read < end {
                // The table is full with rows of the group unread: the file
                // ends before them, and nothing built so far is that file's.
                return Ok((FileIndexes::default(), read));
            }
            out.stats.table_terms = out.stats.table_terms.max(s.weighed(s.terms as u32));
            out.stats.inverted_terms_ns += pass.elapsed().as_nanos() as u64;
            let pass = Instant::now();
            order_terms(s);
            out.stats.inverted_order_ns += pass.elapsed().as_nanos() as u64;
            let pass = Instant::now();
            let mut fields = field_terms(&columns, start..end);
            if let Some(numbers) = numbers {
                fields.extend(severity_terms(numbers, start..end));
            }
            if let Some(times) = times {
                fields.extend(minute_terms(times, start..end));
            }
            if numbers.is_some() || times.is_some() {
                fields.sort_unstable_by(|a, b| a.term.cmp(&b.term));
            }
            out.stats.fields_ns += pass.elapsed().as_nanos() as u64;
            out.stats.field_terms += fields.len() as u64;
            if let Some(keys) = keys.as_mut().filter(|_| !maps.is_empty()) {
                let pass = Instant::now();
                let mut counts = AttributeCounts::default();
                // An attribute's term begins with a byte past a value's, so
                // they follow the values in order.
                let mut attributes = attribute_terms(&maps, start..end, term_rows, keys, &mut counts)?;
                if typed_attribute_terms(&typed, start..end, term_rows, keys, &mut counts, &mut attributes)? {
                    attributes.sort_unstable_by(|a, b| a.term.cmp(&b.term));
                }
                fields.extend(attributes);
                out.stats.attribute_terms += counts.terms;
                out.stats.attribute_rows += counts.rows;
                out.stats.attribute_keyed_rows += counts.keyed_rows;
                out.stats.attributes_ns += pass.elapsed().as_nanos() as u64;
            }
            writer.push_group(end - start, s, &fields)?;
            if set.term_bloom && ends.len() == 1 {
                // The group's terms are the file's.
                add_term_bloom(&mut out, s);
                bloom_ns = out.stats.term_bloom_ns;
                term_bloom_done = true;
            }
            start = end;
        }
        out.stats.terms = writer.terms;
        out.stats.postings = writer.postings;
        out.stats.inverted_raw_bytes = writer.raw_bytes;
        out.stats.inverted_postings_ns = writer.postings_ns;
        out.stats.inverted_wrap_ns = writer.wrap_ns;
        out.stats.words = writer.words;
        out.stats.positions_raw_bytes = writer.positions_raw_bytes;
        out.stats.positions_bytes = writer.positions_bytes;
        let wrap = Instant::now();
        let (blob_type, format, tokenizer) = match (set.seg3, set.positions) {
            (true, true) => (SEG4_BLOB_TYPE, "seg4", tokenizer_name(true, set.any_script)),
            (true, false) => (SEG3_BLOB_TYPE, "seg3", tokenizer_name(false, set.any_script)),
            _ => (SEG2_BLOB_TYPE, "seg2", "default"),
        };
        let blob = writer.finish();
        let mut properties = vec![
            ("column", text_column.to_string()),
            ("tokenizer", tokenizer.to_string()),
            ("format", format.to_string()),
            ("rows", body.len().to_string()),
            ("terms", out.stats.terms.to_string()),
            ("crc32", format!("{:08x}", crc32fast::hash(&blob))),
        ];
        let named = indexed_fields(shape, set.fields, set.minutes, set.attributes_of());
        if !named.is_empty() {
            properties.push((FIELDS_PROPERTY, named.join(",")));
        }
        out.stats.inverted_wrap_ns += wrap.elapsed().as_nanos() as u64;
        // The rows of each key, in the same file.
        let keyed = match keys {
            Some(mut keys) => {
                let gathering = Instant::now();
                if let Some((column, _)) = key_column {
                    push_keys_of(batch, column, &mut keys)?;
                }
                let built = keys.finish(body.len() as u64);
                out.stats.keys_ns = gathering.elapsed().as_nanos() as u64;
                if let Some(built) = &built {
                    out.stats.keys = built.keys;
                    out.stats.keys_bytes = (built.buckets.len() + built.table.len()) as u64;
                }
                built
            }
            None => None,
        };
        let of_attributes = maps.iter().map(|(name, ..)| *name).collect::<Vec<_>>().join(",");
        let keyed = keyed.as_ref().map(|built| Keyed {
            column: key_column.map(|(column, _)| column),
            attributes: &of_attributes,
            field_id: key_column.map(|(_, field_id)| field_id).or(set.attributes_of().maps(shape).first().map(|(_, field_id)| *field_id)).unwrap_or(text_field_id),
            built,
        });
        let wrap = Instant::now();
        // The blob is compressed block by block inside, so that a reader can
        // fetch a range of it; the Puffin file stores it as it is.
        let file = puffin_index_file(blob_type, text_field_id, &blob, &properties, keyed)?;
        out.stats.sidecar_bytes = file.len() as u64;
        out.sidecar = Some(Bytes::from(file));
        out.stats.inverted_wrap_ns += wrap.elapsed().as_nanos() as u64;
        out.stats.inverted_ns = t.elapsed().as_nanos() as u64 - bloom_ns - out.stats.keys_ns;
    }
    if set.term_bloom && !term_bloom_done {
        // No table of the whole file's terms was filled above: read them.
        let t = Instant::now();
        scratch.inverted.any_script = set.any_script;
        read_terms(text, 0..body.len(), false, false, false, &mut scratch.inverted);
        let read_ns = t.elapsed().as_nanos() as u64;
        add_term_bloom(&mut out, &scratch.inverted);
        out.stats.term_bloom_ns += read_ns;
        if out.stats.terms == 0 {
            out.stats.terms = scratch.inverted.terms as u64;
        }
    }
    out.stats.footer_bytes = out.footer.iter().map(|(k, v)| (k.len() + v.len()) as u64).sum();
    Ok((out, batch.num_rows()))
}

/// The keys of `column`, whose values are of one length, over the rows of
/// `batch` in the order they have there. None for more rows than a file
/// with keys holds.
fn push_keys_of(batch: &RecordBatch, column: &str, builder: &mut KeysBuilder) -> Result<()> {
    let values = batch.column_by_name(column).with_context(|| format!("no {column} column to list the rows of each value of"))?;
    let values = values.as_fixed_size_binary_opt().with_context(|| format!("the {column} column does not hold values of one length"))?;
    for (row, value) in values.iter().enumerate() {
        // A row without a value is under no key.
        if let Some(value) = value {
            builder.push(row as u64, value);
        }
    }
    Ok(())
}

// --- time buckets ------------------------------------------------------------

/// `{"base_ns":…,"buckets":{"<bucket start in ns>":rows,…},"nulls":0}`.
pub fn time_buckets_json(ts_ns: &[i64]) -> String {
    minutes_json(&count_minutes(ts_ns))
}

/// Rows per minute, keyed by the start of the minute.
pub fn count_minutes(ts_ns: &[i64]) -> BTreeMap<i64, u64> {
    let mut buckets: BTreeMap<i64, u64> = BTreeMap::new();
    // Rows are usually in time order, so count runs and touch the map once per run.
    let (mut current, mut run) = (0i64, 0u64);
    for &ts in ts_ns {
        let bucket = ts.div_euclid(TIME_BUCKET_BASE_NS) * TIME_BUCKET_BASE_NS;
        if run > 0 && bucket == current {
            run += 1;
            continue;
        }
        if run > 0 {
            *buckets.entry(current).or_insert(0) += run;
        }
        (current, run) = (bucket, 1);
    }
    if run > 0 {
        *buckets.entry(current).or_insert(0) += run;
    }
    buckets
}

/// Read back what [`minutes_json`] wrote.
pub fn decode_minutes(json: &str) -> Result<BTreeMap<i64, u64>> {
    let doc: serde_json::Value = serde_json::from_str(json).context("parse time buckets")?;
    if doc.get("base_ns").and_then(serde_json::Value::as_i64) != Some(TIME_BUCKET_BASE_NS) {
        bail!("time buckets of another width");
    }
    let buckets = doc.get("buckets").and_then(serde_json::Value::as_object).context("time buckets without buckets")?;
    buckets
        .iter()
        .map(|(start, rows)| Ok((start.parse::<i64>().context("a bucket's start")?, rows.as_u64().context("a bucket's rows")?)))
        .collect()
}

pub fn minutes_json(buckets: &BTreeMap<i64, u64>) -> String {
    let map: serde_json::Map<String, serde_json::Value> =
        buckets.iter().map(|(start, rows)| (start.to_string(), serde_json::Value::from(*rows))).collect();
    serde_json::json!({"base_ns": TIME_BUCKET_BASE_NS, "buckets": map, "nulls": 0}).to_string()
}

// --- group counts ------------------------------------------------------------

/// One column's rows per distinct value, and its null rows.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ColumnCounts {
    pub values: BTreeMap<String, u64>,
    pub nulls: u64,
}

impl ColumnCounts {
    /// The bytes its values are together.
    pub fn bytes(&self) -> usize {
        self.values.keys().map(String::len).sum()
    }
}

/// Count rows per distinct value. `None` once the column has more than `cap`
/// distinct values: a partial count would be wrong, so the column is left out.
pub fn count_values<'a>(values: impl Iterator<Item = Option<&'a str>>, cap: usize) -> Option<ColumnCounts> {
    let mut counts: AHashMap<&'a str, u64> = AHashMap::new();
    let mut nulls = 0u64;
    // Equal values come in runs (one service, one host), so look the value up
    // once per run.
    let mut run: Option<(&'a str, u64)> = None;
    let close = |counts: &mut AHashMap<&'a str, u64>, value: &'a str, rows: u64| -> bool {
        if let Some(count) = counts.get_mut(value) {
            *count += rows;
        } else if counts.len() < cap {
            counts.insert(value, rows);
        } else {
            return false;
        }
        true
    };
    for value in values {
        let Some(value) = value else {
            nulls += 1;
            continue;
        };
        if let Some((current, rows)) = &mut run {
            if *current == value {
                *rows += 1;
                continue;
            }
        }
        if let Some((previous, rows)) = run.replace((value, 1)) {
            if !close(&mut counts, previous, rows) {
                return None;
            }
        }
    }
    if let Some((previous, rows)) = run {
        if !close(&mut counts, previous, rows) {
            return None;
        }
    }
    Some(ColumnCounts { values: counts.into_iter().map(|(value, rows)| (value.to_string(), rows)).collect(), nulls })
}

/// `count_values`, split by the hour each row falls in. `ts_ns` has one
/// timestamp per value. The cap is on the distinct values of the whole column,
/// as in `count_values`, so the hours always add up to a column the footer
/// can hold; and those are no more than [`GROUP_COUNT_BYTES`] together.
pub fn count_values_by_hour<'a>(
    values: impl Iterator<Item = Option<&'a str>>,
    ts_ns: &[i64],
    cap: usize,
) -> Option<BTreeMap<i64, ColumnCounts>> {
    struct Hour<'a> {
        start: i64,
        counts: AHashMap<&'a str, u64>,
        nulls: u64,
    }
    let mut hours: Vec<Hour<'a>> = Vec::new();
    let mut distinct: AHashSet<&'a str> = AHashSet::new();
    // The hour of the previous row, as a range and as a position in `hours`.
    // Rows are usually in time order, so this changes a handful of times.
    let (mut lo, mut hi, mut at) = (0i64, 0i64, 0usize);
    let mut run: Option<(&'a str, u64)> = None;
    let mut bytes = 0;
    let mut close = |hour: &mut Hour<'a>, distinct: &mut AHashSet<&'a str>, value: &'a str, rows: u64| -> bool {
        if let Some(count) = hour.counts.get_mut(value) {
            *count += rows;
            return true;
        }
        hour.counts.insert(value, rows);
        if distinct.insert(value) {
            bytes += value.len();
        }
        distinct.len() <= cap && bytes <= GROUP_COUNT_BYTES
    };
    for (value, &ts) in values.zip(ts_ns) {
        if ts < lo || ts >= hi {
            // The run in progress belongs to the hour being left.
            if let Some((previous, rows)) = run.take() {
                if !close(&mut hours[at], &mut distinct, previous, rows) {
                    return None;
                }
            }
            lo = ts.div_euclid(HOUR_NS) * HOUR_NS;
            hi = lo.saturating_add(HOUR_NS);
            at = match hours.iter().rposition(|hour| hour.start == lo) {
                Some(found) => found,
                None => {
                    hours.push(Hour { start: lo, counts: AHashMap::new(), nulls: 0 });
                    hours.len() - 1
                }
            };
        }
        let Some(value) = value else {
            hours[at].nulls += 1;
            continue;
        };
        if let Some((current, rows)) = &mut run {
            if *current == value {
                *rows += 1;
                continue;
            }
        }
        if let Some((previous, rows)) = run.replace((value, 1)) {
            if !close(&mut hours[at], &mut distinct, previous, rows) {
                return None;
            }
        }
    }
    if let Some((previous, rows)) = run {
        if !close(&mut hours[at], &mut distinct, previous, rows) {
            return None;
        }
    }
    Some(
        hours
            .into_iter()
            .map(|hour| {
                let values = hour.counts.into_iter().map(|(value, rows)| (value.to_string(), rows)).collect();
                (hour.start, ColumnCounts { values, nulls: hour.nulls })
            })
            .collect(),
    )
}

/// A column's counts over all of its hours.
pub fn sum_hours(by_hour: &BTreeMap<i64, ColumnCounts>) -> ColumnCounts {
    let mut total = ColumnCounts::default();
    for counts in by_hour.values() {
        total.nulls += counts.nulls;
        for (value, rows) in &counts.values {
            *total.values.entry(value.clone()).or_insert(0) += rows;
        }
    }
    total
}

/// The keys of a map column, or its values: a string for each entry, or
/// strings kept apart and for each entry the number of its own among them.
#[derive(Clone, Copy)]
struct EntryStrings<'a> {
    strings: &'a StringArray,
    numbers: Option<&'a arrow::array::Int32Array>,
}

impl<'a> EntryStrings<'a> {
    fn of(array: &'a arrow::array::ArrayRef) -> Self {
        match array.as_dictionary_opt::<Int32Type>() {
            Some(kept) => EntryStrings { strings: kept.values().as_string::<i32>(), numbers: Some(kept.keys()) },
            None => EntryStrings { strings: array.as_string::<i32>(), numbers: None },
        }
    }

    #[inline]
    fn get(&self, entry: usize) -> Option<&'a str> {
        match self.numbers {
            Some(numbers) => numbers.is_valid(entry).then(|| self.strings.value(numbers.value(entry) as usize)),
            None => self.strings.is_valid(entry).then(|| self.strings.value(entry)),
        }
    }
}

/// For each row of a string-to-string map column, the value stored under `key`.
pub fn map_values<'a>(map: &'a MapArray, key: &'a str) -> impl Iterator<Item = Option<&'a str>> + 'a {
    let (keys, values) = (EntryStrings::of(map.keys()), EntryStrings::of(map.values()));
    // Where the keys are kept apart, which of them are the one sought is
    // found once, and an entry is a number to look up.
    let sought: Vec<bool> = match keys.numbers {
        Some(_) => keys.strings.iter().map(|kept| kept == Some(key)).collect(),
        None => Vec::new(),
    };
    let offsets = map.value_offsets();
    (0..map.len()).map(move |row| {
        (offsets[row] as usize..offsets[row + 1] as usize)
            .find(|&entry| match keys.numbers {
                Some(numbers) => numbers.is_valid(entry) && sought[numbers.value(entry) as usize],
                None => keys.strings.value(entry) == key,
            })
            .and_then(|entry| values.get(entry))
    })
}

/// `"LGCF" | version | codec | payload`, base64. The payload is the body, or a
/// zstd frame of it when that is smaller. Body: column count, then per column
/// its name, null rows, value count, and the values in order, each as the
/// length of the prefix shared with the previous value, the rest, and its rows.
pub fn encode_group_counts(columns: &BTreeMap<String, ColumnCounts>) -> Result<Option<String>> {
    if columns.is_empty() {
        return Ok(None);
    }
    let mut body = Vec::new();
    put_uvarint(&mut body, columns.len() as u64);
    for (name, column) in columns {
        put_bytes(&mut body, name.as_bytes());
        put_uvarint(&mut body, column.nulls);
        put_uvarint(&mut body, column.values.len() as u64);
        let mut previous: &[u8] = b"";
        for (value, rows) in &column.values {
            let value = value.as_bytes();
            let shared = previous.iter().zip(value).take_while(|(a, b)| a == b).count();
            put_uvarint(&mut body, shared as u64);
            put_bytes(&mut body, &value[shared..]);
            put_uvarint(&mut body, *rows);
            previous = value;
        }
    }
    let compressed = zstd::encode_all(body.as_slice(), GROUP_COUNTS_ZSTD_LEVEL)?;
    let (codec, payload) = if compressed.len() < body.len() { (1u8, compressed) } else { (0u8, body) };
    let mut blob = Vec::with_capacity(6 + payload.len());
    blob.extend_from_slice(b"LGCF");
    blob.push(1);
    blob.push(codec);
    blob.extend_from_slice(&payload);
    Ok(Some(base64(&blob)))
}

/// Read back what [`encode_group_counts`] wrote.
pub fn decode_group_counts(blob: &str) -> Result<BTreeMap<String, ColumnCounts>> {
    let blob = unbase64(blob).context("group counts are not base64")?;
    if blob.len() < 6 || &blob[..4] != b"LGCF" || blob[4] != 1 {
        bail!("group counts in an unknown format");
    }
    let body = match blob[5] {
        0 => blob[6..].to_vec(),
        1 => zstd::decode_all(&blob[6..]).context("decompress group counts")?,
        other => bail!("group counts with unknown codec {other}"),
    };
    let mut pos = 0usize;
    let number = |pos: &mut usize| read_uvarint(&body, pos).context("group counts end early");
    let mut columns = BTreeMap::new();
    for _ in 0..number(&mut pos)? {
        let len = number(&mut pos)? as usize;
        let name = std::str::from_utf8(body.get(pos..pos + len).context("group counts end early")?).context("a column name")?.to_string();
        pos += len;
        let mut column = ColumnCounts { nulls: number(&mut pos)?, ..Default::default() };
        let mut previous: Vec<u8> = Vec::new();
        for _ in 0..number(&mut pos)? {
            let shared = number(&mut pos)? as usize;
            let len = number(&mut pos)? as usize;
            let rest = body.get(pos..pos + len).context("group counts end early")?;
            pos += len;
            previous.truncate(shared);
            previous.extend_from_slice(rest);
            let rows = number(&mut pos)?;
            column.values.insert(String::from_utf8(previous.clone()).context("a counted value")?, rows);
        }
        columns.insert(name, column);
    }
    Ok(columns)
}

// --- trigram blooms ----------------------------------------------------------

/// A bloom filter over short strings: FNV-1a with two seeds, double hashing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenBloom {
    bits: Vec<u8>,
    k: u8,
}

impl TokenBloom {
    /// Sized for `expected` distinct tokens at false-positive rate `fpp`.
    pub fn with_capacity(expected: usize, fpp: f64) -> Self {
        let n = expected.max(1);
        let fpp = fpp.clamp(1e-6, 0.5);
        let ln2 = std::f64::consts::LN_2;
        let m_bits = ((-(n as f64) * fpp.ln() / (ln2 * ln2)).ceil() as usize).max(64);
        let bytes = m_bits.div_ceil(8);
        let k = (((bytes * 8) as f64 / n as f64) * ln2).round().clamp(1.0, 16.0) as u8;
        TokenBloom { bits: vec![0u8; bytes], k }
    }

    #[inline]
    pub fn insert(&mut self, token: &[u8]) {
        let nbits = (self.bits.len() * 8) as u64;
        let (h1, h2) = double_hash(token);
        for i in 0..u64::from(self.k) {
            let bit = h1.wrapping_add(i.wrapping_mul(h2)) % nbits;
            self.bits[(bit / 8) as usize] |= 1u8 << (bit % 8);
        }
    }

    /// False only when the token was certainly never inserted.
    pub fn maybe_contains(&self, token: &[u8]) -> bool {
        let nbits = (self.bits.len() * 8) as u64;
        let (h1, h2) = double_hash(token);
        (0..u64::from(self.k)).all(|i| {
            let bit = h1.wrapping_add(i.wrapping_mul(h2)) % nbits;
            self.bits[(bit / 8) as usize] & (1u8 << (bit % 8)) != 0
        })
    }

    /// `"LKBF" | version | k | bits`.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.bits.len() + 6);
        out.extend_from_slice(b"LKBF");
        out.push(1);
        out.push(self.k);
        out.extend_from_slice(&self.bits);
        out
    }
}

/// `"LKBL" | version | count u32 | (length u32 | bloom)*`, in row-group order.
pub fn rowgroup_blooms_bytes(blooms: &[TokenBloom]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"LKBL");
    out.push(1);
    out.extend_from_slice(&(blooms.len() as u32).to_le_bytes());
    for bloom in blooms {
        let bytes = bloom.to_bytes();
        out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&bytes);
    }
    out
}

fn fnv1a(data: &[u8], seed: u64) -> u64 {
    let mut hash = seed;
    for &byte in data {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn double_hash(token: &[u8]) -> (u64, u64) {
    (fnv1a(token, 0xcbf2_9ce4_8422_2325), fnv1a(token, 0x1000_0000_0000_01b3) | 1)
}

const TRIGRAM_KEYS: usize = 1 << 21;
const HI: u64 = 0x8080_8080_8080_8080;

const fn splat(byte: u8) -> u64 {
    u64::from_ne_bytes([byte; 8])
}

/// Eight bytes of `data` from `at`, first byte lowest. Bytes past the end of
/// `data` read as zero.
#[inline(always)]
fn word_at(data: &[u8], at: usize) -> u64 {
    match data.get(at..at + 8) {
        Some(bytes) => u64::from_le_bytes(bytes.try_into().expect("eight bytes")),
        None => word_at_end(data, at),
    }
}

#[cold]
fn word_at_end(data: &[u8], at: usize) -> u64 {
    let tail = &data[at.min(data.len())..];
    let mut word = [0u8; 8];
    word[..tail.len()].copy_from_slice(tail);
    u64::from_le_bytes(word)
}

/// The low `bytes` bytes of a word, for `bytes` below eight.
#[inline(always)]
fn low_bytes(bytes: usize) -> u64 {
    (1u64 << (8 * bytes)) - 1
}

/// The bodies of a file: one buffer, and where each row starts in it. The
/// builders read the buffer a word at a time, which may take in the first
/// bytes of the next row; those are masked off.
#[derive(Clone, Copy)]
pub struct Text<'a> {
    array: &'a StringArray,
    data: &'a [u8],
    offsets: &'a [i32],
}

impl<'a> Text<'a> {
    pub fn of(array: &'a StringArray) -> Self {
        Text { array, data: array.value_data(), offsets: array.value_offsets() }
    }

    pub fn rows(&self) -> usize {
        self.array.len()
    }

    #[inline(always)]
    fn bounds(&self, row: usize) -> (usize, usize) {
        (self.offsets[row] as usize, self.offsets[row + 1] as usize)
    }
}

/// The lowercase form of each ASCII byte.
const LOWER: [u8; 256] = {
    let mut table = [0u8; 256];
    let mut byte = 0;
    while byte < 128 {
        table[byte] = (byte as u8).to_ascii_lowercase();
        byte += 1;
    }
    table
};

/// The distinct trigrams of many strings. A trigram is three consecutive
/// characters after ASCII lowercasing, spaces and punctuation included.
///
/// Three ASCII characters are 21 bits, so there is one byte for each ASCII
/// trigram, two megabytes in all, and seeing a trigram is one store with
/// nothing to read first. Each trigram's place comes from three table
/// lookups, so no step waits on the one before. The rare trigram with a
/// non-ASCII character goes to a hash set.
pub struct TrigramBits {
    seen: Box<[u8; TRIGRAM_KEYS]>,
    /// Three characters, 21 bits each, first character highest.
    other: AHashSet<u64>,
}

impl Default for TrigramBits {
    fn default() -> Self {
        let seen = vec![0u8; TRIGRAM_KEYS].into_boxed_slice().try_into().expect("map size");
        TrigramBits { seen, other: AHashSet::new() }
    }
}

impl TrigramBits {
    pub fn clear(&mut self) {
        self.seen.fill(0);
        self.other.clear();
    }

    /// Add the trigrams of one row.
    #[inline]
    pub fn add(&mut self, row: &[u8]) {
        if row.is_ascii() {
            Self::mark(&mut self.seen, row);
        } else {
            self.add_mixed(row);
        }
    }

    /// Mark every trigram of an all-ASCII stretch.
    #[inline(always)]
    fn mark(seen: &mut [u8; TRIGRAM_KEYS], text: &[u8]) {
        let [first, second, rest @ ..] = text else { return };
        let (mut c0, mut c1) = (usize::from(LOWER[usize::from(*first)]), usize::from(LOWER[usize::from(*second)]));
        for &byte in rest {
            let c2 = usize::from(LOWER[usize::from(byte)]);
            seen[(c0 | (c1 << 7) | (c2 << 14)) & (TRIGRAM_KEYS - 1)] = 1;
            c0 = c1;
            c1 = c2;
        }
    }

    /// A row with non-ASCII characters: its ASCII stretches the fast way, and
    /// then every window that holds a non-ASCII character.
    #[cold]
    fn add_mixed(&mut self, row: &[u8]) {
        for stretch in row.split(|byte| *byte >= 0x80) {
            Self::mark(&mut self.seen, stretch);
        }
        let lossy;
        let text = match std::str::from_utf8(row) {
            Ok(text) => text,
            Err(_) => {
                lossy = String::from_utf8_lossy(row);
                &lossy
            }
        };
        // The window as one number, 21 bits a character, and one bit for
        // each of its characters that is not ASCII.
        let (mut window, mut wide) = (0u64, 0u8);
        for (i, c) in text.chars().enumerate() {
            window = ((window << 21) | u64::from(u32::from(c.to_ascii_lowercase()))) & ((1 << 63) - 1);
            wide = ((wide << 1) | u8::from(!c.is_ascii())) & 0b111;
            if wide != 0 && i >= 2 {
                self.other.insert(window);
            }
        }
    }

    pub fn len(&self) -> usize {
        self.seen.iter().map(|&mark| usize::from(mark)).sum::<usize>() + self.other.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn merge(&mut self, from: &TrigramBits) {
        for (to, mark) in self.seen.iter_mut().zip(from.seen.iter()) {
            *to |= mark;
        }
        self.other.extend(from.other.iter().copied());
    }

    pub fn for_each(&self, mut f: impl FnMut(&[u8])) {
        for (i, marks) in self.seen.chunks_exact(8).enumerate() {
            if u64::from_ne_bytes(marks.try_into().expect("eight bytes")) == 0 {
                continue;
            }
            for (j, _) in marks.iter().enumerate().filter(|(_, mark)| **mark != 0) {
                let key = i * 8 + j;
                f(&[(key & 0x7f) as u8, ((key >> 7) & 0x7f) as u8, (key >> 14) as u8]);
            }
        }
        let mut gram = String::with_capacity(12);
        for window in &self.other {
            gram.clear();
            for shift in [42, 21, 0] {
                gram.push(char::from_u32((window >> shift) as u32 & 0x1f_ffff).expect("packed from a char"));
            }
            f(gram.as_bytes());
        }
    }

    pub fn bloom(&self) -> Option<TokenBloom> {
        let distinct = self.len();
        if distinct == 0 {
            return None;
        }
        let mut bloom = TokenBloom::with_capacity(distinct, TRIGRAM_FPP);
        self.for_each(|gram| bloom.insert(gram));
        Some(bloom)
    }
}

/// The file's bloom, one bloom per row group, and the file's distinct trigram
/// count, from one pass over the bodies.
fn trigram_blooms(
    text: Text<'_>,
    ends: &[usize],
    scratch: &mut Scratch,
    scan_ns: &mut u64,
) -> (Option<TokenBloom>, Vec<TokenBloom>, usize) {
    let group = scratch.group.get_or_insert_with(TrigramBits::default);
    let rows = text.rows();
    let mut scan = |group: &mut TrigramBits, from: usize, to: usize| {
        let t = Instant::now();
        group.clear();
        for row in from..to {
            let (a, b) = text.bounds(row);
            group.add(&text.data[a..b]);
        }
        *scan_ns += t.elapsed().as_nanos() as u64;
    };
    if ends.len() <= 1 {
        scan(group, 0, rows);
        let bloom = group.bloom();
        return (bloom.clone(), bloom.into_iter().collect(), group.len());
    }
    let file = scratch.file.get_or_insert_with(TrigramBits::default);
    file.clear();
    let mut blooms = Vec::new();
    let mut start = 0;
    for &end in ends {
        scan(group, start, end);
        // A row group with no trigrams still needs its slot in the list.
        blooms.push(group.bloom().unwrap_or_else(|| TokenBloom::with_capacity(1, TRIGRAM_FPP)));
        file.merge(group);
        start = end;
    }
    (file.bloom(), blooms, file.len())
}

// --- inverted index ----------------------------------------------------------

pub struct Inverted {
    /// The serialized index: `"KIDX" | version | rows | terms | (term, postings)*`.
    pub bytes: Vec<u8>,
    pub terms: u64,
    pub postings: u64,
    pub terms_ns: u64,
    pub postings_ns: u64,
    pub order_ns: u64,
}

/// Bit 7 of each byte set where that byte of `word` is an ASCII letter or
/// digit.
#[inline(always)]
fn alnum_bits(word: u64) -> u64 {
    let low = word & !HI;
    let digit = (low + splat(0x80 - b'0')) & !(low + splat(0x80 - (b'9' + 1)));
    let folded = low | splat(0x20);
    let letter = (folded + splat(0x80 - b'a')) & !(folded + splat(0x80 - (b'z' + 1)));
    (digit | letter) & !word & HI
}

/// Words classified before their runs are paired up. Positions inside a
/// block are kept in one byte each, which is why it is not 32.
const BLOCK_WORDS: usize = 31;
const EDGE_ROOM: usize = BLOCK_WORDS * 8 + 16;
const TERM_ROOM: usize = MAX_TOKENS_PER_ROW + BLOCK_WORDS * 4 + 8;

/// For each pattern of boundaries in eight bytes: where they are, lowest
/// first, one position per byte.
const EDGE_POSITIONS: [u64; 256] = {
    let mut table = [0u64; 256];
    let mut pattern = 0;
    while pattern < 256 {
        let (mut packed, mut count, mut bit) = (0u64, 0, 0);
        while bit < 8 {
            if pattern >> bit & 1 == 1 {
                packed |= (bit as u64) << (8 * count);
                count += 1;
            }
            bit += 1;
        }
        table[pattern] = packed;
        pattern += 1;
    }
    table
};

/// How many boundaries each pattern has. A lookup, because the count decides
/// where the next word's list goes and the bit-count instruction takes its
/// time coming back from the vector registers.
const EDGE_COUNTS: [u8; 256] = {
    let mut table = [0u8; 256];
    let mut pattern = 0;
    while pattern < 256 {
        table[pattern] = (pattern as u8).count_ones() as u8;
        pattern += 1;
    }
    table
};

/// Finds the terms of one row: the runs of ASCII letters and digits at least
/// `MIN_TOKEN_LEN` bytes long, or every run when words are what is wanted, a
/// batch of them at a time.
///
/// Eight bytes are classified at once into one bit each. A run boundary is a
/// byte whose class differs from the byte before it, and the boundaries of a
/// word come from a table, already listed, so listing them is one lookup and
/// one store however many there are. Boundaries alternate between starts and
/// ends, so the list is then read back in pairs. Nothing on this path depends
/// on where the runs fall, which is what a branch predictor cannot learn from
/// log text.
pub struct RowTerms {
    edges: [u8; EDGE_ROOM],
    pub starts: [u32; TERM_ROOM],
    pub lens: [u32; TERM_ROOM],
    /// Where the next batch starts.
    block: usize,
    /// Where a run that reaches the end of the last batch began.
    open: usize,
    /// The class of the last byte of the last batch.
    before: u64,
    /// The shortest run that is a term.
    min_len: usize,
    /// The high bit of every byte where the words wanted are of any script,
    /// and nothing where they are of ASCII letters and digits alone.
    high: u64,
    /// Set when a batch stopped short at text that is not ASCII: the row
    /// from [`RowTerms::rest`] on is for [`any_script_words`].
    pub wide: bool,
}

impl Default for RowTerms {
    fn default() -> Self {
        RowTerms { edges: [0; EDGE_ROOM], starts: [0; TERM_ROOM], lens: [0; TERM_ROOM], block: 0, open: usize::MAX, before: 0, min_len: MIN_TOKEN_LEN, high: 0, wide: false }
    }
}

impl RowTerms {
    /// A finder of every run of letters and digits, however short.
    pub fn words() -> Self {
        RowTerms { min_len: 1, ..Default::default() }
    }

    /// The same finder, which with `on` stops at text that is not ASCII
    /// and leaves the rest of the row to [`any_script_words`]: a letter of
    /// another script is no letter to it, and it does not say so of one.
    pub fn any_script(mut self, on: bool) -> Self {
        self.high = if on { HI } else { 0 };
        self
    }

    /// Where the row's text not yet given up as terms begins, after a batch
    /// that stopped short ([`RowTerms::wide`]): at the word the text that
    /// is not ASCII may go on, if it follows one.
    pub fn rest(&self) -> usize {
        if self.open == usize::MAX {
            self.block
        } else {
            self.open
        }
    }

    /// Fill `starts` and `lens` with the first terms of `data[a..b]`, at most
    /// `MAX_TOKENS_PER_ROW` of them, and return how many there are.
    #[inline(always)]
    pub fn find(&mut self, data: &[u8], a: usize, b: usize) -> usize {
        self.begin(a);
        self.more(data, b).min(MAX_TOKENS_PER_ROW)
    }

    /// Start on the row that begins at `a`.
    #[inline(always)]
    pub fn begin(&mut self, a: usize) {
        self.block = a;
        self.open = usize::MAX;
        self.before = 0;
        self.wide = false;
    }

    /// Whether the row ending at `b` has text the batches so far did not reach.
    #[inline(always)]
    pub fn unfinished(&self, b: usize) -> bool {
        self.block < b
    }

    /// Fill `starts` and `lens` with the next terms of the row ending at `b`
    /// and return how many: `MAX_TOKENS_PER_ROW` or more unless the row ends
    /// first, and never more than there is room for.
    #[inline(always)]
    pub fn more(&mut self, data: &[u8], b: usize) -> usize {
        let mut terms = 0usize;
        let min_len = self.min_len;
        let high = self.high;
        let (mut open, mut before, mut block) = (self.open, self.before, self.block);
        while block < b && terms < MAX_TOKENS_PER_ROW {
            let stop = b.min(block + 8 * BLOCK_WORDS);
            let mut n = 0usize;
            // The word's position in the block, in every byte.
            let mut base = 0u64;
            let mut at = block;
            // The class the block is entered with, and every byte of it.
            let entered = before;
            let mut bytes = 0u64;
            while at < stop {
                let mut word = word_at(data, at);
                if b - at < 8 {
                    word &= low_bytes(b - at);
                }
                bytes |= word;
                let bits = alnum_bits(word);
                // Bit 7 of each byte, gathered into one byte.
                let class = (bits >> 7).wrapping_mul(0x0102_0408_1020_4080) >> 56;
                let edges = ((class ^ ((class << 1) | before)) & 0xff) as usize;
                before = class >> 7;
                self.edges[n..n + 8].copy_from_slice(&(EDGE_POSITIONS[edges] + base).to_le_bytes());
                n += usize::from(EDGE_COUNTS[edges]);
                base += splat(8);
                at += 8;
            }
            if bytes & high != 0 {
                // Text that is not ASCII, where a letter may be of any
                // script: the block is left as it was found.
                before = entered;
                self.wide = true;
                break;
            }
            if stop == b && before != 0 {
                // The row ends inside a run.
                self.edges[n] = (b - block) as u8;
                n += 1;
            }
            let mut i = 0;
            if open != usize::MAX && n > 0 {
                let len = block + usize::from(self.edges[0]) - open;
                self.starts[terms] = open as u32;
                self.lens[terms] = len as u32;
                terms += usize::from(len >= min_len);
                open = usize::MAX;
                i = 1;
            }
            while i + 1 < n {
                let len = self.edges[i + 1] - self.edges[i];
                self.starts[terms] = (block + usize::from(self.edges[i])) as u32;
                self.lens[terms] = u32::from(len);
                terms += usize::from(usize::from(len) >= min_len);
                i += 2;
            }
            if i < n {
                open = block + usize::from(self.edges[i]);
            }
            block = stop;
        }
        self.open = open;
        self.before = before;
        self.block = block;
        terms
    }
}

/// For each term length up to sixteen: which bytes of two words are the term.
const TERM_MASKS: [[u64; 2]; PACKED_TERM_MAX + 1] = {
    let mut masks = [[0u64; 2]; PACKED_TERM_MAX + 1];
    let mut len = 0;
    while len <= PACKED_TERM_MAX {
        let first = if len >= 8 { u64::MAX } else { (1u64 << (8 * len)) - 1 };
        let second = if len <= 8 {
            0
        } else if len == 16 {
            u64::MAX
        } else {
            (1u64 << (8 * (len - 8))) - 1
        };
        masks[len] = [first, second];
        len += 1;
    }
    masks
};

/// A term of up to sixteen bytes, lowercased, as two words with the first
/// byte lowest and zeros after the last. Letters and digits all carry the
/// lowercase bit already except uppercase letters, so lowercasing is one OR.
#[inline(always)]
pub fn pack_term(data: &[u8], start: usize, len: usize) -> [u64; 2] {
    let mask = TERM_MASKS[len];
    [(word_at(data, start) | splat(0x20)) & mask[0], (word_at(data, start + 8) | splat(0x20)) & mask[1]]
}

/// A term of up to sixteen bytes that is lowercase already, as [`pack_term`]
/// has one. The bytes are kept as they are, which those of a letter that is
/// not ASCII have to be.
#[inline]
fn pack_lowered(term: &[u8]) -> [u64; 2] {
    let mut bytes = [0u8; 16];
    bytes[..term.len()].copy_from_slice(term);
    [u64::from_le_bytes(bytes[..8].try_into().expect("eight bytes")), u64::from_le_bytes(bytes[8..].try_into().expect("eight bytes"))]
}

/// What a file's index says its words are, in its footer: `default` for
/// runs of three or more ASCII letters and digits and `words` for every
/// such run, as the releases before words of any script wrote them, and
/// the two names for the same of letters and digits of any script.
pub fn tokenizer_name(positions: bool, any_script: bool) -> &'static str {
    match (positions, any_script) {
        (false, false) => "default",
        (true, false) => "words",
        (false, true) => ANY_SCRIPT_TOKENIZER,
        (true, true) => ANY_SCRIPT_WORDS_TOKENIZER,
    }
}

pub const ANY_SCRIPT_TOKENIZER: &str = "any-script";
pub const ANY_SCRIPT_WORDS_TOKENIZER: &str = "any-script-words";

/// The words of `text` where letters and digits of any script make them,
/// each given to `each` in order, lowercase.
///
/// A word is a run of characters that are letters or digits as Unicode has
/// them (`char::is_alphanumeric`), and it is lowercased a character at a
/// time by Unicode's rules (`char::to_lowercase`), which is what Quickwit's
/// default tokenizer does. Unlike it, a word is kept however long it is.
/// Bytes that are not UTF-8 stand between words as a space does. Text is
/// not cut where a script writes its words together: a run of Chinese or
/// Japanese is one word.
///
/// This is the whole of what a word is, for the index and for whoever asks
/// it: [`RowTerms`] finds the same words in text that is ASCII, faster.
/// `lower` is where a word is put together, and is left empty.
pub fn any_script_words(text: &[u8], lower: &mut Vec<u8>, mut each: impl FnMut(&[u8])) {
    let table = lowered_table();
    lower.clear();
    let mut at = 0;
    while at < text.len() {
        let first = text[at];
        let (letter, len) = if first < 0x80 {
            if first.is_ascii_alphanumeric() {
                lower.push(first.to_ascii_lowercase());
            }
            (first.is_ascii_alphanumeric(), 1)
        } else if let Some((code, len)) = short_char(&text[at..]) {
            match table[code] {
                0 => (false, len),
                SLOWLY => {
                    lower_slowly(char::from_u32(code as u32).expect("a character of three bytes"), lower);
                    (true, len)
                }
                lowered => {
                    // Three bytes whatever it has, and what it has kept: no
                    // call to copy a length known only here.
                    let held = lower.len();
                    lower.extend_from_slice(&lowered.to_le_bytes()[..3]);
                    lower.truncate(held + (lowered >> 24) as usize);
                    (true, len)
                }
            }
        } else {
            match wide_char(&text[at..]) {
                Some((c, len)) if c.is_alphanumeric() => {
                    lower_slowly(c, lower);
                    (true, len)
                }
                Some((_, len)) => (false, len),
                None => (false, 1),
            }
        };
        if !letter && !lower.is_empty() {
            each(lower.as_slice());
            lower.clear();
        }
        at += len;
    }
    if !lower.is_empty() {
        each(lower.as_slice());
        lower.clear();
    }
}

/// In [`lowered_table`]: a letter whose lowercase is not one character of
/// up to three bytes, which is lowercased by Rust's own tables each time.
const SLOWLY: u32 = u32::MAX;

/// What [`any_script_words`] does with each character below U+10000, those
/// of two and three bytes of UTF-8: nought where it is no letter or digit,
/// and otherwise its lowercase as UTF-8 in the low three bytes, first byte
/// lowest, with how many bytes that is in the highest; [`SLOWLY`] for the
/// letter whose lowercase is two characters.
///
/// It is made once, from what Rust says of each character
/// (`char::is_alphanumeric`, `char::to_lowercase`), so it says the same.
/// Asking Rust of every character as it came took a third of a server's
/// processor time on text that is not ASCII: 21% in the lookup of a
/// lowercase and 13% in that of a letter, loading a corpus of thirteen
/// languages, which then loaded at half the rate of the same words in
/// ASCII letters.
fn lowered_table() -> &'static [u32; 0x1_0000] {
    static TABLE: std::sync::OnceLock<Box<[u32; 0x1_0000]>> = std::sync::OnceLock::new();
    TABLE.get_or_init(|| {
        let mut table = vec![0u32; 0x1_0000].into_boxed_slice();
        for code in 0x80..0x1_0000u32 {
            let Some(c) = char::from_u32(code).filter(|c| c.is_alphanumeric()) else { continue };
            let mut lowered = c.to_lowercase();
            table[code as usize] = match (lowered.next(), lowered.next()) {
                (Some(one), None) if one.len_utf8() <= 3 => {
                    let mut utf8 = [0u8; 4];
                    one.encode_utf8(&mut utf8);
                    u32::from_le_bytes(utf8) | (one.len_utf8() as u32) << 24
                }
                _ => SLOWLY,
            };
        }
        table.try_into().expect("as long as it was made")
    })
}

/// The lowercase of `c` put after what `lower` holds, by Rust's own tables.
#[cold]
fn lower_slowly(c: char, lower: &mut Vec<u8>) {
    let mut utf8 = [0u8; 4];
    for lowered in c.to_lowercase() {
        lower.extend_from_slice(lowered.encode_utf8(&mut utf8).as_bytes());
    }
}

/// The character `bytes` begin with, as its number, and how many of them
/// it takes, where it is one of two or three bytes of UTF-8. `None` for a
/// character of four bytes and for what is not UTF-8.
#[inline(always)]
fn short_char(bytes: &[u8]) -> Option<(usize, usize)> {
    let first = bytes[0] as usize;
    if (0xc2..=0xdf).contains(&first) {
        let second = *bytes.get(1)? as usize;
        (second & 0xc0 == 0x80).then_some(((first & 0x1f) << 6 | second & 0x3f, 2))
    } else if (0xe0..=0xef).contains(&first) {
        let (second, third) = (*bytes.get(1)? as usize, *bytes.get(2)? as usize);
        let code = (first & 0x0f) << 12 | (second & 0x3f) << 6 | third & 0x3f;
        // Not a longer way to write a character of two bytes, and not half
        // of a pair that UTF-16 writes a character with.
        (second & 0xc0 == 0x80 && third & 0xc0 == 0x80 && code >= 0x800 && !(0xd800..0xe000).contains(&code)).then_some((code, 3))
    } else {
        None
    }
}

/// The character `bytes` begin with and how many of them it takes, where
/// the first is not ASCII. `None` where they do not begin with UTF-8.
#[inline]
fn wide_char(bytes: &[u8]) -> Option<(char, usize)> {
    let len = match bytes[0] {
        0xc2..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf4 => 4,
        _ => return None,
    };
    std::str::from_utf8(bytes.get(..len)?).ok()?.chars().next().map(|c| (c, len))
}

#[inline(always)]
pub fn hash_term(key: [u64; 2]) -> u64 {
    let product = u128::from(key[0] ^ 0x9e37_79b9_7f4a_7c15) * u128::from(key[1] ^ 0xd6e8_feb8_6659_fd93);
    (product as u64) ^ ((product >> 64) as u64)
}

/// Bytes a row ordinal difference takes as a varint.
#[inline(always)]
fn varint_len(value: u32) -> u32 {
    (38 - (value | 1).leading_zeros()) / 7
}

pub const PACKED_TERM_MAX: usize = 16;

/// What a term longer than sixteen bytes counts as toward the bound of a
/// table's terms ([`build_within`]): four terms.
///
/// By what it is: such a term has no place in the table of short terms.
/// It is an entry of a map, 25 bytes a bucket with seven buckets in eight
/// taken at the most and half of that after the map has doubled, its own
/// bytes in an allocation of their own, its counts in a vector that
/// doubles (16 bytes) and its place in the list the long terms are put in
/// order from (16): 115 to 150 bytes and its length over sixteen, where a
/// short term is a place of 32 bytes in a table half full at the bound.
/// The table of short terms stays beside the map at the size the last
/// file's count of terms gave it, whichever kind they were.
///
/// By what was measured: under rows of 64 words of 32 hexadecimal digits
/// each, a server of nine workers held 28.6 GiB at the most where it held
/// 17.7 to 17.9 GiB under rows of 64 words of sixteen, with the count of
/// terms alone bounded and the same in both. That is 1.2 GiB a worker
/// more, 307 bytes for each of the 4.19 million terms of a table, the
/// rows' own longer bytes among them.
///
/// At four, a table of long terms ends at a quarter as many and holds
/// about what a table of short terms does. A long term's own bytes are
/// not weighed: the terms of a batch hold no more bytes together than
/// its text does, which a batch's bytes bound.
pub const LONG_TERM_COUNTS: usize = 4;

/// What is known about a term while rows are read.
#[derive(Clone, Copy, Default)]
struct TermStat {
    /// The last row the term was seen in, so a row counts it once.
    last_row: u32,
    /// Rows containing it.
    count: u32,
    /// Bytes its postings will take.
    bytes: u32,
    /// Order of first appearance.
    id: u32,
}

impl TermStat {
    /// Note the term in `row`. Returns its id unless the row already had it.
    #[inline(always)]
    fn see(&mut self, row: u32, next_id: &mut u32) -> Option<u32> {
        let delta = if self.count == 0 {
            self.id = *next_id;
            *next_id += 1;
            row
        } else if self.last_row == row {
            return None;
        } else {
            row - self.last_row
        };
        self.last_row = row;
        self.count += 1;
        self.bytes += varint_len(delta);
        Some(self.id)
    }

    /// Note the term in `row`. Returns its id, with [`FIRST`] set unless the
    /// row already had it.
    #[inline(always)]
    fn see_each(&mut self, row: u32, next_id: &mut u32) -> u32 {
        let delta = if self.count == 0 {
            self.id = *next_id;
            *next_id += 1;
            row
        } else if self.last_row == row {
            return self.id;
        } else {
            row - self.last_row
        };
        self.last_row = row;
        self.count += 1;
        self.bytes += varint_len(delta);
        self.id | FIRST
    }
}

/// Set on a word's term id when the row had not held the term before.
const FIRST: u32 = 1 << 31;

/// One place in the table of short terms. A key of zero is an empty place.
#[derive(Clone, Copy, Default)]
#[repr(C, align(32))]
struct Slot {
    key: [u64; 2],
    stat: TermStat,
}

/// A term ready to be put in order.
#[derive(Clone, Copy)]
struct TermRef {
    /// The first sixteen bytes, first byte highest, so comparing the numbers
    /// compares the text.
    head: [u64; 2],
    /// One more than the term's place in `long_stats`, or zero for a term of
    /// sixteen bytes or fewer.
    long: u32,
    id: u32,
    count: u32,
    bytes: u32,
}

#[derive(Clone, Copy, Default)]
struct Cursor {
    at: u32,
    last_row: u32,
}

/// Where the next row of a term goes, and its next position in a row.
#[derive(Clone, Copy, Default)]
struct WordCursor {
    at: u32,
    last_row: u32,
    position_at: u32,
}

#[derive(Default)]
struct InvertedScratch {
    /// Terms of up to sixteen bytes: open addressing, linear probing.
    slots: Vec<Slot>,
    used: usize,
    /// Longer terms, which are rare.
    long: AHashMap<Box<[u8]>, u32>,
    long_stats: Vec<TermStat>,
    lower: Vec<u8>,
    /// Term ids row by row, each row's terms distinct. When positions are
    /// kept it is every word of the row in order, with [`FIRST`] set where
    /// the row meets the term.
    row_terms: Vec<u32>,
    row_ends: Vec<u32>,
    refs: Vec<TermRef>,
    cursors: Vec<Cursor>,
    /// By term id, the bytes its positions will take.
    position_bytes: Vec<u32>,
    word_cursors: Vec<WordCursor>,
    /// Terms found past a row's first 64 when only those are indexed,
    /// lowercased. They belong in the term bloom all the same.
    extra: AHashSet<Box<[u8]>>,
    /// Distinct terms in the table.
    terms: usize,
    /// Terms in the previous file, which sizes the table for the next.
    previous_terms: usize,
    /// Whether the words read are of letters and digits of any script: what
    /// whoever reads rows into the table says first, and no reset undoes.
    any_script: bool,
}

impl InvertedScratch {
    /// A scratch that reads words of any script.
    fn of_any_script() -> Self {
        InvertedScratch { any_script: true, ..Default::default() }
    }

    /// Empty, with a table for as many terms as were read the last time,
    /// though not for more than `most`, which the rows about to be read
    /// are held to ([`most_of`]).
    fn reset(&mut self, most: u64) {
        let want = (self.previous_terms.min(most.min(1 << 31) as usize) * 2).next_power_of_two().max(1 << 12);
        if self.slots.len() == want {
            self.slots.fill(Slot::default());
        } else {
            self.slots = vec![Slot::default(); want];
        }
        self.used = 0;
        self.long.clear();
        self.long_stats.clear();
        self.row_terms.clear();
        self.row_ends.clear();
        self.refs.clear();
        self.cursors.clear();
        self.position_bytes.clear();
        self.word_cursors.clear();
        self.extra.clear();
        self.terms = 0;
    }

    /// The `terms` different terms the table holds, as its bound counts
    /// them: each that is longer than sixteen bytes as
    /// [`LONG_TERM_COUNTS`]. Those are the terms of the map, by whichever
    /// road they came to it: ASCII or not, a row's terms or its words.
    #[inline(always)]
    fn weighed(&self, terms: u32) -> u64 {
        terms as u64 + self.long_stats.len() as u64 * (LONG_TERM_COUNTS as u64 - 1)
    }

    /// Record the word at `at` of `row_terms`, which `position` words of its
    /// row come before.
    #[inline(always)]
    fn note_word(&mut self, at: usize, position: u32, seen: u32) {
        self.row_terms[at] = seen;
        let id = (seen & !FIRST) as usize;
        if id == self.position_bytes.len() {
            self.position_bytes.push(0);
        }
        self.position_bytes[id] += varint_len(position << 1 | seen >> 31);
    }

    /// The place of `key` searching from `at`: the one holding it, or the
    /// empty one where it now belongs.
    #[inline(always)]
    fn place(&mut self, key: [u64; 2], mut at: usize) -> usize {
        let mask = self.slots.len() - 1;
        loop {
            let found = self.slots[at].key;
            if found == key {
                return at;
            }
            if found[0] == 0 {
                self.slots[at].key = key;
                self.used += 1;
                return at;
            }
            at = (at + 1) & mask;
        }
    }

    #[cold]
    fn grow(&mut self) {
        let larger = vec![Slot::default(); self.slots.len() * 2];
        let old = std::mem::replace(&mut self.slots, larger);
        let mask = self.slots.len() - 1;
        for slot in old.into_iter().filter(|slot| slot.key[0] != 0) {
            let mut at = hash_term(slot.key) as usize & mask;
            while self.slots[at].key[0] != 0 {
                at = (at + 1) & mask;
            }
            self.slots[at] = slot;
        }
    }

    /// What is known of `term`, which is lowercase already and may be of
    /// letters that are not ASCII. A term the table has not held is given
    /// its place.
    fn stat_of(&mut self, term: &[u8]) -> &mut TermStat {
        if term.len() > PACKED_TERM_MAX {
            let at = match self.long.get(term) {
                Some(&at) => at,
                None => {
                    let at = self.long_stats.len() as u32;
                    self.long.insert(term.into(), at);
                    self.long_stats.push(TermStat::default());
                    at
                }
            };
            return &mut self.long_stats[at as usize];
        }
        // As a batch of terms leaves the table: with room for the next.
        if (self.used + TERM_ROOM) * 4 >= self.slots.len() * 3 {
            self.grow();
        }
        let key = pack_lowered(term);
        let at = hash_term(key) as usize & (self.slots.len() - 1);
        let place = self.place(key, at);
        &mut self.slots[place].stat
    }

    /// The words of a row from `from` to `b`, where its text is not ASCII
    /// and words are of any script: each recorded as [`read_words`] records
    /// a word, after those of the row that `row_terms` holds from
    /// `row_start` on.
    #[inline(never)]
    fn words_past_ascii(&mut self, data: &[u8], from: usize, b: usize, ordinal: u32, row_start: usize, next_id: &mut u32) {
        let mut lower = std::mem::take(&mut self.lower);
        any_script_words(&data[from..b], &mut lower, |term| {
            let seen = self.stat_of(term).see_each(ordinal, next_id);
            let at = self.row_terms.len();
            self.row_terms.push(0);
            self.note_word(at, (at - row_start) as u32, seen);
        });
        self.lower = lower;
    }

    /// The same for [`read_terms`]: the words of three bytes or more, each
    /// once a row.
    #[inline(never)]
    fn terms_past_ascii(&mut self, data: &[u8], from: usize, b: usize, ordinal: u32, keep_rows: bool, next_id: &mut u32) {
        let mut lower = std::mem::take(&mut self.lower);
        any_script_words(&data[from..b], &mut lower, |term| {
            if term.len() >= MIN_TOKEN_LEN {
                if let Some(id) = self.stat_of(term).see(ordinal, next_id) {
                    if keep_rows {
                        self.row_terms.push(id);
                    }
                }
            }
        });
        self.lower = lower;
    }

    /// Whether the table holds `term`, which is already lowercase.
    fn holds(&self, term: &[u8]) -> bool {
        if term.len() > PACKED_TERM_MAX {
            return self.long.contains_key(term);
        }
        let key = pack_lowered(term);
        let mask = self.slots.len() - 1;
        let mut at = hash_term(key) as usize & mask;
        loop {
            let found = self.slots[at].key;
            if found == key {
                return true;
            }
            if found[0] == 0 {
                return false;
            }
            at = (at + 1) & mask;
        }
    }

    /// Keep the terms of a row that the index leaves out: those of the last
    /// batch from `from` on, and every later batch.
    #[cold]
    fn note_rest(&mut self, data: &[u8], finder: &mut RowTerms, mut from: usize, mut found: usize, b: usize) {
        loop {
            for i in from..found {
                let (start, len) = (finder.starts[i] as usize, finder.lens[i] as usize);
                self.lower.clear();
                self.lower.extend(data[start..start + len].iter().map(|byte| byte | 0x20));
                if !self.extra.contains(self.lower.as_slice()) {
                    self.extra.insert(self.lower.as_slice().into());
                }
            }
            if !finder.unfinished(b) {
                return;
            }
            found = finder.more(data, b);
            from = 0;
        }
    }

    #[cold]
    fn long_stat(&mut self, term: &[u8]) -> &mut TermStat {
        self.lower.clear();
        self.lower.extend(term.iter().map(|b| b | 0x20));
        let at = match self.long.get(self.lower.as_slice()) {
            Some(&at) => at,
            None => {
                let at = self.long_stats.len() as u32;
                self.long.insert(self.lower.as_slice().into(), at);
                self.long_stats.push(TermStat::default());
                at
            }
        };
        &mut self.long_stats[at as usize]
    }
}

/// Read `rows` of `text` into the term table. A term is a run of ASCII
/// letters and digits at least three bytes long, lowercased. Row ordinals
/// count from the first row read.
///
/// Each term is looked up in a table whose places hold the term itself and
/// the counts that say how many bytes its postings will take, so a term costs
/// one cache line. With `keep_rows` each row's distinct terms are also listed,
/// for the pass that writes postings.
///
/// With `capped` only the first 64 terms of a row are recorded, which is what
/// siglake 0.5's `KIDX` index holds; the rest are kept aside when `note_rest`.
fn read_terms(text: Text<'_>, rows: std::ops::Range<usize>, capped: bool, note_rest: bool, keep_rows: bool, s: &mut InvertedScratch) {
    read_terms_within(text, rows, capped, note_rest, keep_rows, 0, s);
}

/// `most` different terms as the number a table's count of them is held
/// against ([`InvertedScratch::weighed`]). Zero is no bound: the count
/// never reaches the number given.
fn most_of(most: usize) -> u64 {
    match most {
        0 => u64::MAX,
        most => most as u64,
    }
}

/// [`read_terms`] into a table of no more than `most` different terms, a
/// term longer than sixteen bytes counted as [`LONG_TERM_COUNTS`]: a table
/// that holds as many when a row begins takes no row further, and the row
/// where the reading stopped is given, the end of `rows` if nowhere. At
/// least one row is read, whatever it holds.
fn read_terms_within(text: Text<'_>, rows: std::ops::Range<usize>, capped: bool, note_rest: bool, keep_rows: bool, most: usize, s: &mut InvertedScratch) -> usize {
    let most = most_of(most);
    s.reset(most);
    let data = text.data;
    let mut next_id = 0u32;
    // A batch of terms is found first and recorded after. Finding one reads
    // its place in the table, and since no read waits on another, the misses
    // of a whole batch overlap instead of queueing.
    let mut keys = [[0u64; 2]; TERM_ROOM];
    let mut places = [0u32; TERM_ROOM];
    let mut held = [[0u64; 2]; TERM_ROOM];
    let mut long = [(0u32, 0u32); TERM_ROOM];
    // siglake 0.5's index of a row's first terms is of ASCII words as it was.
    let mut finder = RowTerms::default().any_script(s.any_script && !capped);
    let (first, mut read) = (rows.start, rows.end);
    for row in rows {
        if s.weighed(next_id) >= most && row > first {
            read = row;
            break;
        }
        let (a, b) = text.bounds(row);
        let ordinal = (row - first) as u32;
        finder.begin(a);
        loop {
            // Room for every term this batch could add, so that places hold
            // still while it is recorded.
            if (s.used + TERM_ROOM) * 4 >= s.slots.len() * 3 {
                s.grow();
            }
            let found = finder.more(data, b);
            let take = if capped { found.min(MAX_TOKENS_PER_ROW) } else { found };
            let slots = &s.slots[..];
            let mask = slots.len() - 1;
            let (mut short, mut longer) = (0usize, 0usize);
            for i in 0..take {
                let (start, len) = (finder.starts[i] as usize, finder.lens[i] as usize);
                if len <= PACKED_TERM_MAX {
                    let key = pack_term(data, start, len);
                    let place = hash_term(key) as usize & mask;
                    keys[short] = key;
                    places[short] = place as u32;
                    held[short] = slots[place].key;
                    short += 1;
                } else {
                    long[longer] = (start as u32, (start + len) as u32);
                    longer += 1;
                }
            }
            for i in 0..short {
                let place = if held[i] == keys[i] { places[i] as usize } else { s.place(keys[i], places[i] as usize) };
                if let Some(id) = s.slots[place].stat.see(ordinal, &mut next_id) {
                    if keep_rows {
                        s.row_terms.push(id);
                    }
                }
            }
            for &(start, end) in &long[..longer] {
                if let Some(id) = s.long_stat(&data[start as usize..end as usize]).see(ordinal, &mut next_id) {
                    if keep_rows {
                        s.row_terms.push(id);
                    }
                }
            }
            if finder.wide {
                s.terms_past_ascii(data, finder.rest(), b, ordinal, keep_rows, &mut next_id);
                break;
            }
            if capped {
                if note_rest && (found > take || finder.unfinished(b)) {
                    s.note_rest(data, &mut finder, take, found, b);
                }
                break;
            }
            if !finder.unfinished(b) {
                break;
            }
        }
        if keep_rows {
            s.row_ends.push(s.row_terms.len() as u32);
        }
    }
    s.terms = next_id as usize;
    s.previous_terms = next_id as usize;
    read
}

/// Read `rows` of `text` into the term table with every word a term, however
/// short, and list each row's words in order: what an index that knows where
/// a term stands in its rows is written from.
///
/// A word's position is how many words of its row come before it. It is
/// stored with the term as one number, twice the position plus one when the
/// word is the term's first in the row, so the bytes a term's positions take
/// are counted here and each is written straight to where it belongs after.
fn read_words(text: Text<'_>, rows: std::ops::Range<usize>, s: &mut InvertedScratch) {
    read_words_within(text, rows, 0, s);
}

/// [`read_words`] into a table of no more than `most` different terms, as
/// [`read_terms_within`] reads terms into one.
fn read_words_within(text: Text<'_>, rows: std::ops::Range<usize>, most: usize, s: &mut InvertedScratch) -> usize {
    let most = most_of(most);
    s.reset(most);
    let data = text.data;
    let mut next_id = 0u32;
    let mut keys = [[0u64; 2]; TERM_ROOM];
    let mut places = [0u32; TERM_ROOM];
    let mut held = [[0u64; 2]; TERM_ROOM];
    // Which word of the batch each short term is, and each long one.
    let mut nth = [0u32; TERM_ROOM];
    let mut long = [(0u32, 0u32, 0u32); TERM_ROOM];
    let mut finder = RowTerms::words().any_script(s.any_script);
    let (first, mut read) = (rows.start, rows.end);
    for row in rows {
        if s.weighed(next_id) >= most && row > first {
            read = row;
            break;
        }
        let (a, b) = text.bounds(row);
        let ordinal = (row - first) as u32;
        let row_start = s.row_terms.len();
        finder.begin(a);
        loop {
            if (s.used + TERM_ROOM) * 4 >= s.slots.len() * 3 {
                s.grow();
            }
            let found = finder.more(data, b);
            let batch = s.row_terms.len();
            s.row_terms.resize(batch + found, 0);
            // Words of the row before this batch.
            let before = (batch - row_start) as u32;
            let slots = &s.slots[..];
            let mask = slots.len() - 1;
            let (mut short, mut longer) = (0usize, 0usize);
            for i in 0..found {
                let (start, len) = (finder.starts[i] as usize, finder.lens[i] as usize);
                if len <= PACKED_TERM_MAX {
                    let key = pack_term(data, start, len);
                    let place = hash_term(key) as usize & mask;
                    keys[short] = key;
                    places[short] = place as u32;
                    held[short] = slots[place].key;
                    nth[short] = i as u32;
                    short += 1;
                } else {
                    long[longer] = (start as u32, (start + len) as u32, i as u32);
                    longer += 1;
                }
            }
            for i in 0..short {
                let place = if held[i] == keys[i] { places[i] as usize } else { s.place(keys[i], places[i] as usize) };
                let seen = s.slots[place].stat.see_each(ordinal, &mut next_id);
                s.note_word(batch + nth[i] as usize, before + nth[i], seen);
            }
            for &(start, end, i) in &long[..longer] {
                let seen = s.long_stat(&data[start as usize..end as usize]).see_each(ordinal, &mut next_id);
                s.note_word(batch + i as usize, before + i, seen);
            }
            if finder.wide {
                s.words_past_ascii(data, finder.rest(), b, ordinal, row_start, &mut next_id);
                break;
            }
            if !finder.unfinished(b) {
                break;
            }
        }
        s.row_ends.push(s.row_terms.len() as u32);
    }
    s.terms = next_id as usize;
    s.previous_terms = next_id as usize;
    read
}

/// The long terms, by their place in `long_stats`.
fn long_terms(long: &AHashMap<Box<[u8]>, u32>) -> Vec<&[u8]> {
    let mut terms: Vec<&[u8]> = vec![&[]; long.len()];
    for (term, &at) in long {
        terms[at as usize] = term;
    }
    terms
}

/// The text of a term of sixteen bytes or fewer, from its ordered form.
#[inline(always)]
fn short_term(head: [u64; 2]) -> ([u8; PACKED_TERM_MAX], usize) {
    let mut term = [0u8; PACKED_TERM_MAX];
    term[..8].copy_from_slice(&head[0].to_be_bytes());
    term[8..].copy_from_slice(&head[1].to_be_bytes());
    let len = if head[1] == 0 { 8 - head[0].trailing_zeros() as usize / 8 } else { 16 - head[1].trailing_zeros() as usize / 8 };
    (term, len)
}

/// List the table's terms in `refs`, in byte order.
fn order_terms(s: &mut InvertedScratch) {
    s.refs.clear();
    s.refs.reserve(s.terms);
    for slot in s.slots.iter().filter(|slot| slot.key[0] != 0) {
        let head = [slot.key[0].swap_bytes(), slot.key[1].swap_bytes()];
        s.refs.push(TermRef { head, long: 0, id: slot.stat.id, count: slot.stat.count, bytes: slot.stat.bytes });
    }
    let long_terms = long_terms(&s.long);
    for (term, &at) in &s.long {
        let stat = s.long_stats[at as usize];
        let head = [
            u64::from_be_bytes(term[..8].try_into().expect("eight bytes")),
            u64::from_be_bytes(term[8..16].try_into().expect("eight bytes")),
        ];
        s.refs.push(TermRef { head, long: at + 1, id: stat.id, count: stat.count, bytes: stat.bytes });
    }
    s.refs.sort_unstable_by(|x, y| {
        x.head.cmp(&y.head).then_with(|| match (x.long, y.long) {
            // Equal heads: the shorter term is the sixteen-byte one.
            (0, 0) => std::cmp::Ordering::Equal,
            (0, _) => std::cmp::Ordering::Less,
            (_, 0) => std::cmp::Ordering::Greater,
            (x, y) => long_terms[x as usize - 1].cmp(long_terms[y as usize - 1]),
        })
    });
}

/// Write each posting where it belongs: `cursors[id].at` is where the next
/// posting of term `id` goes in `out`.
fn place_postings(out: &mut [u8], row_ends: &[u32], row_terms: &[u32], cursors: &mut [Cursor]) {
    let mut begin = 0usize;
    for (row, &end) in row_ends.iter().enumerate() {
        for &id in &row_terms[begin..end as usize] {
            let cursor = &mut cursors[id as usize];
            let mut delta = row as u32 - cursor.last_row;
            cursor.last_row = row as u32;
            let mut at = cursor.at as usize;
            while delta >= 0x80 {
                out[at] = delta as u8 | 0x80;
                delta >>= 7;
                at += 1;
            }
            out[at] = delta as u8;
            cursor.at = at as u32 + 1;
        }
        begin = end as usize;
    }
}

/// Write each row of each term where it belongs, and each position a term
/// has in a row: `row_terms` lists every word of every row in order.
fn place_words(rows_out: &mut [u8], positions_out: &mut [u8], row_ends: &[u32], row_terms: &[u32], cursors: &mut [WordCursor]) {
    let mut begin = 0usize;
    for (row, &end) in row_ends.iter().enumerate() {
        for (position, &seen) in row_terms[begin..end as usize].iter().enumerate() {
            let cursor = &mut cursors[(seen & !FIRST) as usize];
            let first = seen >> 31;
            if first != 0 {
                let mut delta = row as u32 - cursor.last_row;
                cursor.last_row = row as u32;
                let mut at = cursor.at as usize;
                while delta >= 0x80 {
                    rows_out[at] = delta as u8 | 0x80;
                    delta >>= 7;
                    at += 1;
                }
                rows_out[at] = delta as u8;
                cursor.at = at as u32 + 1;
            }
            let mut value = (position as u32) << 1 | first;
            let mut at = cursor.position_at as usize;
            while value >= 0x80 {
                positions_out[at] = value as u8 | 0x80;
                value >>= 7;
                at += 1;
            }
            positions_out[at] = value as u8;
            cursor.position_at = at as u32 + 1;
        }
        begin = end as usize;
    }
}

/// siglake 0.5's `KIDX` index of the rows' text: the first 64 terms of each row.
/// The row ordinal is the position in `text`.
///
/// The rows are read once into the term table. The terms are then put in
/// order, which fixes where every posting goes in the output, and a second
/// pass over the term ids writes each posting straight to its place.
///
/// With `note_rest` the terms past a row's 64th are kept in the scratch, for
/// a term bloom taken from it afterwards.
fn inverted_index(text: Text<'_>, note_rest: bool, s: &mut InvertedScratch) -> Inverted {
    let started = Instant::now();
    let n_rows = text.rows();
    read_terms(text, 0..n_rows, true, note_rest, true, s);
    let terms_ns = started.elapsed().as_nanos() as u64;

    let started = Instant::now();
    order_terms(s);
    let order_ns = started.elapsed().as_nanos() as u64;

    // Lay the output out: every term and its count, with room for its
    // postings, in order.
    let started = Instant::now();
    let long_terms = long_terms(&s.long);
    let total_postings = s.row_terms.len() as u64;
    let posting_bytes: u64 = s.refs.iter().map(|r| u64::from(r.bytes)).sum();
    // At most: a length, sixteen bytes and a count for each term, the long
    // terms' own bytes, and the postings.
    let long_bytes: u64 = s.long.keys().map(|term| term.len() as u64).sum();
    let bound = 32 + posting_bytes + long_bytes + s.refs.len() as u64 * (PACKED_TERM_MAX as u64 + 10);
    if bound > u64::from(u32::MAX) {
        // Positions are 32 bits here. Nothing a worker flushes comes close.
        return reference::inverted_index((0..text.rows()).map(|row| text.array.value(row)));
    }
    let mut out = Vec::with_capacity(bound as usize);
    out.extend_from_slice(b"KIDX");
    out.push(1);
    put_uvarint(&mut out, n_rows as u64);
    put_uvarint(&mut out, s.refs.len() as u64);
    s.cursors.resize(s.refs.len(), Cursor::default());
    for r in &s.refs {
        if r.long == 0 {
            let (term, len) = short_term(r.head);
            put_bytes(&mut out, &term[..len]);
        } else {
            put_bytes(&mut out, long_terms[r.long as usize - 1]);
        }
        put_uvarint(&mut out, u64::from(r.count));
        s.cursors[r.id as usize] = Cursor { at: out.len() as u32, last_row: 0 };
        out.resize(out.len() + r.bytes as usize, 0);
    }
    place_postings(&mut out, &s.row_ends, &s.row_terms, &mut s.cursors);
    let postings_ns = started.elapsed().as_nanos() as u64;
    Inverted { bytes: out, terms: s.refs.len() as u64, postings: total_postings, terms_ns, postings_ns, order_ns }
}

/// A bloom of every term in the table, and of the terms kept aside when the
/// table holds only each row's first 64. Sized for the number of distinct
/// terms at a 1% error rate, like siglake 0.5's blooms, and in its encoding.
fn term_bloom(s: &InvertedScratch) -> Option<TokenBloom> {
    let extra: Vec<&[u8]> = s.extra.iter().map(|term| &**term).filter(|term| !s.holds(term)).collect();
    let distinct = s.terms + extra.len();
    if distinct == 0 {
        return None;
    }
    let mut bloom = TokenBloom::with_capacity(distinct, TERM_BLOOM_FPP);
    for slot in s.slots.iter().filter(|slot| slot.key[0] != 0) {
        let mut term = [0u8; PACKED_TERM_MAX];
        term[..8].copy_from_slice(&slot.key[0].to_le_bytes());
        term[8..].copy_from_slice(&slot.key[1].to_le_bytes());
        let len = if slot.key[1] == 0 { 8 - slot.key[0].leading_zeros() as usize / 8 } else { 16 - slot.key[1].leading_zeros() as usize / 8 };
        bloom.insert(&term[..len]);
    }
    for term in s.long.keys() {
        bloom.insert(term);
    }
    for term in extra {
        bloom.insert(term);
    }
    Some(bloom)
}

/// One dictionary block of the segmented layout and the postings of its
/// terms, as the directory describes them.
struct Seg2Block {
    first_term: Box<[u8]>,
    /// The block within the group's dictionary, before compression.
    dict: std::ops::Range<usize>,
    /// Bytes of its postings before compression.
    span: usize,
    /// Where it lies among the group's dictionary blocks as stored, each
    /// followed by the postings its terms share, and how long it is there.
    /// The place is 64 bits: the one group of a merged file of very many
    /// terms holds more than 4 GiB of them. The directory writes it as a
    /// number of any length, and a reader takes it into 64 bits
    /// ([`crate::seg2::Span`]).
    offset: u64,
    len: u32,
    crc: u32,
    postings_offset: u64,
    postings_len: u32,
    postings_crc: u32,
    /// Where the postings its terms store one by one begin, within the
    /// group's, and how long they are together.
    large_offset: u64,
    large_len: u64,
    /// Version 4. The positions its terms share one frame for: where the
    /// frame is within the group's, its length there and before compression,
    /// and its checksum. Then the positions its terms store one by one.
    positions_offset: u64,
    positions_len: u32,
    positions_span: u32,
    positions_crc: u32,
    large_positions_offset: u64,
    large_positions_len: u64,
    /// Which characters its words hold between them, see
    /// [`crate::seg2::chars_of`].
    chars: u64,
}

struct Seg2Group {
    first_row: u32,
    n_rows: u32,
    dict_offset: u64,
    dict_len: u64,
    postings_offset: u64,
    postings_len: u64,
    large_offset: u64,
    large_len: u64,
    large_positions_offset: u64,
    large_positions_len: u64,
    positions_offset: u64,
    positions_len: u64,
    blocks: Vec<Seg2Block>,
    /// The terms that store postings or positions on their own, as the
    /// directory lists them, and how many.
    own: Vec<u8>,
    own_terms: u64,
    /// Every value of a column among its terms is one of those.
    values_listed: bool,
    /// The last of its terms ([`crate::seg2::SECTION_LAST`]).
    last_term: Vec<u8>,
}

/// Writes the segmented inverted index (`KIDS`), one row group at a time,
/// from the term table.
///
/// Version 2 is siglake 0.5's layout, byte for byte:
///
/// ```text
/// "KIDS" 2
/// per row group:  postings, one zstd frame per dictionary block
///                 dictionary blocks, one zstd frame each
/// directory:      rows, groups; per group its rows and sections; per block
///                 its first term, where it and its postings are, their
///                 sizes before compression and their checksums
/// trailer:        directory offset, length and checksum, 2, "KIDS"
/// ```
///
/// A dictionary block lists its terms in order, each as the length it shares
/// with the term before, the rest of its bytes, the number of rows holding it
/// and the bytes its postings take. Postings are row ordinals within the row
/// group, as differences. A reader fetches the directory, picks the block by
/// first term, and fetches that block and its postings: a few kilobytes for a
/// rare term. For a common one it is the postings of every term of the block,
/// since they are one frame, and common terms have common neighbours.
///
/// Version 3 is siglake's:
///
/// ```text
/// "KIDS" 3
/// per row group:  long postings, one zstd frame per term
///                 per dictionary block: the block, then the short postings
///                 of its terms, one zstd frame each
/// directory, trailer: as above, with where each block's long postings are
/// ```
///
/// Postings of [`SEG3_LARGE_BYTES`] or more are stored on their own, and as a
/// bitmap of the row group when that is the shorter. A term's entry says, in
/// the low bit of its postings length, which it is; for a term stored on its
/// own the entry goes on with how it is encoded, its stored length and the
/// checksum of what it decompresses to. Its place is after the long postings
/// of the terms before it in the block. A block and its short postings lie
/// together, so one read answers for a rare term; a common one costs that
/// read and its own postings, however common its neighbours are. The
/// directory ends with a list of the terms stored on their own
/// ([`crate::seg2::SECTION_OWN`]): for one of those a reader needs no
/// dictionary block, and fetches its postings as soon as it has the
/// directory.
///
/// Version 4 is version 3 with every word of a row a term, however short,
/// and with each term's positions:
///
/// ```text
/// "KIDS" 4
/// per row group:  as version 3, then
///                 long positions, one zstd frame or more per term
///                 short positions, one zstd frame per dictionary block
/// directory, trailer: as above, with where each block's positions are
/// ```
///
/// A word's position is how many words of its row come before it. A term's
/// positions are one number per word, in the order of its rows and within a
/// row ascending: twice the position, plus one when the word is the term's
/// first in that row, which is what says where a row's positions end. They
/// are stored apart from the rows, long ones on their own and short ones a
/// frame per block, like the rows: a question about single words reads none
/// of them, and a phrase reads those of its words. A term's entry goes on
/// with the bytes its positions take and, in the low bit, whether they are on
/// their own; if so, their stored length and checksum follow. Long positions
/// may be several frames one after another, which is how an index made from
/// other indexes carries them over.
pub struct Seg2Writer {
    out: Vec<u8>,
    groups: Vec<Seg2Group>,
    next_row: u32,
    zstd: zstd::bulk::Compressor<'static>,
    postings_raw: Vec<u8>,
    positions_raw: Vec<u8>,
    dict: Vec<u8>,
    entries: Vec<u8>,
    version: u8,
    block_bytes: usize,
    pub terms: u64,
    pub postings: u64,
    /// Words whose positions are held, and the bytes the positions take
    /// before compression and as stored.
    pub words: u64,
    pub positions_raw_bytes: u64,
    pub positions_bytes: u64,
    /// Terms whose postings are stored on their own, and those of them
    /// stored as a bitmap.
    pub large_terms: u64,
    pub bitmap_terms: u64,
    /// Dictionary and postings bytes before compression.
    pub raw_bytes: u64,
    pub postings_ns: u64,
    pub wrap_ns: u64,
}

/// One row group of the version 3 layout, built from its terms in order.
struct Seg3Group {
    n_rows: u32,
    block_bytes: usize,
    blocks: Vec<Seg2Block>,
    /// The long postings as stored, and the dictionary blocks as stored, each
    /// followed by the short postings of its terms.
    large: Spool,
    frames: Spool,
    /// The block being filled: its entries, its short postings, its first
    /// term, the term before the next, and where its long postings began.
    entries: Vec<u8>,
    small: Vec<u8>,
    first: Vec<u8>,
    previous: Vec<u8>,
    block_terms: u64,
    estimate: usize,
    large_start: u64,
    /// Which characters the words of the block being filled hold.
    chars: u64,
    bitmap: Vec<u8>,
    terms: u64,
    large_terms: u64,
    bitmap_terms: u64,
    /// Dictionary bytes before compression.
    dict_raw: u64,
    /// Whether terms come with their positions (version 4): the long ones as
    /// stored, each block's short ones as stored, those of the block being
    /// filled, and where its long ones began.
    positions: bool,
    large_positions: Spool,
    position_frames: Spool,
    small_positions: Vec<u8>,
    large_positions_start: u64,
    /// Position bytes before compression.
    positions_raw_bytes: u64,
    /// The terms that store postings or positions on their own and those in
    /// many rows ([`SEG3_LISTED_SHARE`]), as the directory lists them
    /// ([`crate::seg2::SECTION_OWN`]), and how many; and the term being
    /// added, as it would be listed.
    own: Vec<u8>,
    own_terms: u64,
    listing: Vec<u8>,
    /// The values of columns among the terms so far, and whether one of them
    /// shares its block's postings: past [`SEG3_OWN_VALUES`] they do.
    values: u64,
    shared_values: bool,
}

/// What passes through to `to`, counted and checksummed.
struct Passing {
    to: Box<dyn std::io::Write + Send>,
    len: u64,
    crc: crc32fast::Hasher,
}

impl std::io::Write for Passing {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.to.write_all(data)?;
        self.crc.update(data);
        self.len += data.len() as u64;
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The bytes of one section of a row group as they are made. A row group's
/// sections lie one after another in the index and grow side by side as its
/// terms are added, so only the first can go out as it grows: the others
/// wait their turn, in memory or in a file.
enum Spool {
    Held(Vec<u8>),
    /// In a file that has no name any more: it is gone when it is let go.
    Filed { file: std::io::BufWriter<ScratchFile>, len: u64 },
    /// Sent on as they come, after the `from` bytes sent before them.
    Sent { to: Passing, from: u64 },
    /// Where they belong already: this many.
    There(u64),
    /// For a test: begun `before` bytes in, of which none is held. What is
    /// put after them is held, and is all that is poured.
    #[cfg(test)]
    Begun { before: u64, held: Vec<u8> },
}

/// A new file in `dir` that has no name any more, to write and read back:
/// it is gone when it is let go.
pub(crate) fn scratch_file(dir: &std::path::Path) -> Result<ScratchFile> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    std::fs::create_dir_all(dir).with_context(|| format!("make {}", dir.display()))?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |since| since.as_nanos());
    let path = dir.join(format!("siglake-{}-{}-{now}.section", std::process::id(), NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)));
    let file = std::fs::OpenOptions::new().read(true).write(true).create_new(true).open(&path).with_context(|| format!("make {}", path.display()))?;
    std::fs::remove_file(&path).with_context(|| format!("unlink {}", path.display()))?;
    Ok(ScratchFile { file, counted: crate::merge::in_memory(dir).then_some(&PUT_BY_IN_MEMORY), bytes: 0 })
}

/// What the files of [`scratch_file`] hold where that is in memory.
static PUT_BY_IN_MEMORY: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The memory that what the process has put by takes, where the directory
/// for it is on a file system that is held there (tmpfs): a container is
/// charged for it as for any other, and it is in no figure of the process.
pub(crate) fn put_by_in_memory() -> u64 {
    PUT_BY_IN_MEMORY.load(std::sync::atomic::Ordering::Relaxed)
}

/// A file of [`scratch_file`], written once from its beginning on.
pub(crate) struct ScratchFile {
    file: std::fs::File,
    /// Where what it holds is counted, if it is, and what that is.
    counted: Option<&'static std::sync::atomic::AtomicU64>,
    bytes: u64,
}

impl std::io::Write for ScratchFile {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.file.write(bytes)?;
        if let Some(all) = self.counted {
            self.bytes += written as u64;
            all.fetch_add(written as u64, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

impl std::io::Read for ScratchFile {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        self.file.read(into)
    }
}

impl std::io::Seek for ScratchFile {
    fn seek(&mut self, to: std::io::SeekFrom) -> std::io::Result<u64> {
        self.file.seek(to)
    }
}

impl Drop for ScratchFile {
    fn drop(&mut self) {
        if let Some(all) = self.counted {
            all.fetch_sub(self.bytes, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

impl Spool {
    /// In a new file in `dir`, or in memory when there is no such place.
    fn in_dir(dir: Option<&std::path::Path>) -> Result<Spool> {
        let Some(dir) = dir else { return Ok(Spool::Held(Vec::new())) };
        Ok(Spool::Filed { file: std::io::BufWriter::with_capacity(1 << 20, scratch_file(dir)?), len: 0 })
    }

    fn len(&self) -> u64 {
        match self {
            Spool::Held(bytes) => bytes.len() as u64,
            Spool::Filed { len, .. } => *len,
            Spool::Sent { to, from } => to.len - from,
            Spool::There(len) => *len,
            #[cfg(test)]
            Spool::Begun { before, held } => before + held.len() as u64,
        }
    }

    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        use std::io::Write;
        match self {
            Spool::Held(held) => held.extend_from_slice(bytes),
            Spool::Filed { file, len } => {
                file.write_all(bytes).context("write a section of an index to its file")?;
                *len += bytes.len() as u64;
            }
            Spool::Sent { to, .. } => to.write_all(bytes).context("send a section of an index")?,
            Spool::There(_) => bail!("a section of an index that is closed"),
            #[cfg(test)]
            Spool::Begun { held, .. } => held.extend_from_slice(bytes),
        }
        Ok(())
    }

    /// Its bytes into `to`, where its turn has come.
    fn pour(self, to: &mut dyn std::io::Write) -> Result<()> {
        use std::io::{Read, Seek, Write};
        match self {
            Spool::Held(held) => to.write_all(&held).context("write a section of an index")?,
            Spool::Filed { file, len } => {
                let mut file = file.into_inner().map_err(|err| err.into_error()).context("write a section of an index to its file")?;
                file.flush()?;
                file.seek(std::io::SeekFrom::Start(0))?;
                let mut part = vec![0u8; 1 << 20];
                let mut left = len;
                while left > 0 {
                    let take = part.len().min(usize::try_from(left).unwrap_or(usize::MAX));
                    file.read_exact(&mut part[..take]).context("read a section of an index back from its file")?;
                    to.write_all(&part[..take]).context("write a section of an index")?;
                    left -= take as u64;
                }
            }
            Spool::Sent { .. } => bail!("a section of an index still being sent"),
            Spool::There(_) => {}
            #[cfg(test)]
            Spool::Begun { held, .. } => to.write_all(&held).context("write a section of an index")?,
        }
        Ok(())
    }
}

/// Whether sections of an index can be put by in `dir`: a file is made
/// there and let go.
pub(crate) fn can_put_by(dir: &std::path::Path) -> Result<()> {
    Spool::in_dir(Some(dir)).map(drop)
}

/// A term's positions, for [`Seg3Group::term`].
#[derive(Clone, Copy)]
pub enum Positions<'a> {
    /// As numbers, not compressed.
    Raw(&'a [u8]),
    /// As stored on their own in another index: frames that decompress to
    /// `raw_len` bytes with this checksum.
    Stored { frames: &'a [u8], raw_len: u32, crc: u32 },
}

impl Seg3Group {
    fn new(n_rows: u32, block_bytes: usize, positions: bool) -> Self {
        Self::spooled(n_rows, block_bytes, positions, [Spool::Held(Vec::new()), Spool::Held(Vec::new()), Spool::Held(Vec::new()), Spool::Held(Vec::new())])
    }

    /// A row group whose sections go where `sections` says, in the order
    /// they lie in: its long postings, its dictionary blocks, its long
    /// positions and its blocks' short positions.
    fn spooled(n_rows: u32, block_bytes: usize, positions: bool, sections: [Spool; 4]) -> Self {
        let [large, frames, large_positions, position_frames] = sections;
        Seg3Group {
            positions,
            large_positions,
            position_frames,
            small_positions: Vec::new(),
            large_positions_start: 0,
            positions_raw_bytes: 0,
            own: Vec::new(),
            own_terms: 0,
            listing: Vec::new(),
            values: 0,
            shared_values: false,
            n_rows,
            block_bytes,
            blocks: Vec::new(),
            large,
            frames,
            entries: Vec::new(),
            small: Vec::new(),
            first: Vec::new(),
            previous: Vec::new(),
            block_terms: 0,
            estimate: 2,
            large_start: 0,
            chars: 0,
            bitmap: Vec::new(),
            terms: 0,
            large_terms: 0,
            bitmap_terms: 0,
            dict_raw: 0,
        }
    }

    /// Add the next term: the `count` rows holding it, as differences, and
    /// its positions in them when the index keeps positions.
    fn term(&mut self, zstd: &mut zstd::bulk::Compressor<'static>, term: &[u8], count: u32, rows: &[u8], positions: Option<Positions<'_>>) -> Result<()> {
        // An attribute's rows are among its block's, however many there
        // are: the directory lists what is stored on its own, a file has
        // thousands of attributes, and a reader keeps directories. Their
        // blocks are cut instead where the rows together grow long, so that
        // one read for a block and its rows answers for an attribute
        // without bringing much else; and no block holds attributes with
        // words, whose rows are found the other way.
        let attribute = term.first() == Some(&ATTRIBUTE_BYTE);
        if self.block_terms > 0 && (attribute != (self.previous.first() == Some(&ATTRIBUTE_BYTE)) || (attribute && self.small.len() + rows.len() > SEG3_ATTRIBUTE_BLOCK_BYTES)) {
            self.close_block(zstd)?;
        }
        if self.block_terms == 0 {
            self.first.clear();
            self.first.extend_from_slice(term);
            self.previous.clear();
            self.large_start = self.large.len();
            self.large_positions_start = self.large_positions.len();
        }
        // A column's value is no word, nor is an attribute, and no pattern
        // is matched against either.
        if is_word(term) {
            self.chars |= crate::seg2::chars_of(term);
        }
        let shared = self.previous.iter().zip(term).take_while(|(x, y)| x == y).count();
        put_uvarint(&mut self.entries, shared as u64);
        put_bytes(&mut self.entries, &term[shared..]);
        put_uvarint(&mut self.entries, u64::from(count));
        self.previous.clear();
        self.previous.extend_from_slice(term);
        let bytes = u32::try_from(rows.len()).context("the postings of one term take more than four gigabytes")?;
        // What the directory would say of the term, should it be listed
        // there: which of its postings and positions are on their own.
        self.listing.clear();
        let mut apart = 0u8;
        // A column's value keeps its rows apart however few they are, so
        // that the directory lists every value there is.
        let value = term.first() == Some(&0);
        if value {
            self.values += 1;
        }
        let alone = !attribute && (bytes >= SEG3_LARGE_BYTES || (value && self.values <= SEG3_OWN_VALUES));
        self.shared_values |= value && !alone;
        if !alone {
            put_uvarint(&mut self.entries, u64::from(bytes) << 1);
            put_uvarint(&mut self.listing, self.small.len() as u64);
            put_uvarint(&mut self.listing, u64::from(bytes));
            self.small.extend_from_slice(rows);
        } else {
            put_uvarint(&mut self.entries, u64::from(bytes) << 1 | 1);
            // One bit per row is shorter once a term is in more than one row
            // in eight or so.
            let bitmap_len = (self.n_rows as usize).div_ceil(8);
            let (encoding, raw): (u8, &[u8]) = if rows.len() > bitmap_len {
                self.bitmap.clear();
                self.bitmap.resize(bitmap_len, 0);
                let (mut pos, mut row) = (0usize, 0u32);
                while pos < rows.len() {
                    let (mut delta, mut shift) = (0u32, 0);
                    loop {
                        let byte = rows[pos];
                        pos += 1;
                        delta |= u32::from(byte & 0x7f) << shift;
                        if byte < 0x80 {
                            break;
                        }
                        shift += 7;
                    }
                    row += delta;
                    self.bitmap[(row / 8) as usize] |= 1 << (row % 8);
                }
                self.bitmap_terms += 1;
                (SEG3_BITMAP, self.bitmap.as_slice())
            } else {
                (SEG3_ROWS, rows)
            };
            let stored = zstd.compress(raw)?;
            let crc = crc32fast::hash(raw).to_le_bytes();
            self.entries.push(encoding);
            put_uvarint(&mut self.entries, stored.len() as u64);
            self.entries.extend_from_slice(&crc);
            self.large.put(&stored)?;
            self.large_terms += 1;
            apart |= crate::seg2::OWN_POSTINGS;
            self.listing.push(encoding);
            put_uvarint(&mut self.listing, u64::from(bytes));
            put_uvarint(&mut self.listing, stored.len() as u64);
            self.listing.extend_from_slice(&crc);
        }
        if self.positions {
            match positions.context("a term without positions in an index that keeps them")? {
                Positions::Raw(raw) => {
                    let bytes = u32::try_from(raw.len()).context("the positions of one term take more than four gigabytes")?;
                    if bytes < SEG3_LARGE_BYTES {
                        put_uvarint(&mut self.entries, u64::from(bytes) << 1);
                        put_uvarint(&mut self.listing, self.small_positions.len() as u64);
                        put_uvarint(&mut self.listing, u64::from(bytes));
                        self.small_positions.extend_from_slice(raw);
                    } else {
                        let stored = zstd.compress(raw)?;
                        let crc = crc32fast::hash(raw).to_le_bytes();
                        put_uvarint(&mut self.entries, u64::from(bytes) << 1 | 1);
                        put_uvarint(&mut self.entries, stored.len() as u64);
                        self.entries.extend_from_slice(&crc);
                        self.large_positions.put(&stored)?;
                        apart |= crate::seg2::OWN_POSITIONS;
                        put_uvarint(&mut self.listing, u64::from(bytes));
                        put_uvarint(&mut self.listing, stored.len() as u64);
                        self.listing.extend_from_slice(&crc);
                    }
                    self.positions_raw_bytes += u64::from(bytes);
                }
                Positions::Stored { frames, raw_len, crc } => {
                    put_uvarint(&mut self.entries, u64::from(raw_len) << 1 | 1);
                    put_uvarint(&mut self.entries, frames.len() as u64);
                    self.entries.extend_from_slice(&crc.to_le_bytes());
                    self.large_positions.put(frames)?;
                    self.positions_raw_bytes += u64::from(raw_len);
                    apart |= crate::seg2::OWN_POSITIONS;
                    put_uvarint(&mut self.listing, u64::from(raw_len));
                    put_uvarint(&mut self.listing, frames.len() as u64);
                    self.listing.extend_from_slice(&crc.to_le_bytes());
                }
            }
        }
        // A term in many of the row group's rows is listed too, with its
        // rows and positions where its block's terms share them: its count
        // is then known from the directory, and its rows without its block.
        if apart != 0 || listed_for_rows(term, count, self.n_rows) {
            put_bytes(&mut self.own, term);
            put_uvarint(&mut self.own, u64::from(count));
            self.own.push(apart);
            self.own.extend_from_slice(&self.listing);
            self.own_terms += 1;
        }
        self.block_terms += 1;
        self.terms += 1;
        // Each term adds its length plus six bytes to a block.
        self.estimate += term.len() + 6;
        if self.estimate >= self.block_bytes {
            self.close_block(zstd)?;
        }
        Ok(())
    }

    /// End the block being filled, if it holds anything.
    fn close_block(&mut self, zstd: &mut zstd::bulk::Compressor<'static>) -> Result<()> {
        if self.block_terms == 0 {
            return Ok(());
        }
        let mut raw = Vec::with_capacity(self.entries.len() + 5);
        put_uvarint(&mut raw, self.block_terms);
        raw.extend_from_slice(&self.entries);
        let dict = zstd.compress(&raw)?;
        let shared = zstd.compress(&self.small)?;
        let offset = self.frames.len();
        self.frames.put(&dict)?;
        let postings_offset = self.frames.len();
        self.frames.put(&shared)?;
        let (mut positions_offset, mut positions_len, mut positions_crc) = (0u64, 0u32, 0u32);
        if self.positions {
            let stored = zstd.compress(&self.small_positions)?;
            positions_offset = self.position_frames.len();
            positions_len = stored.len() as u32;
            positions_crc = crc32fast::hash(&self.small_positions);
            self.position_frames.put(&stored)?;
        }
        self.blocks.push(Seg2Block {
            first_term: self.first.as_slice().into(),
            dict: 0..raw.len(),
            span: self.small.len(),
            offset,
            len: dict.len() as u32,
            crc: crc32fast::hash(&raw),
            postings_offset,
            postings_len: shared.len() as u32,
            postings_crc: crc32fast::hash(&self.small),
            large_offset: self.large_start,
            large_len: self.large.len() - self.large_start,
            positions_offset,
            positions_len,
            positions_span: u32::try_from(self.small_positions.len()).context("the short positions of one block take more than four gigabytes")?,
            positions_crc,
            large_positions_offset: self.large_positions_start,
            large_positions_len: self.large_positions.len() - self.large_positions_start,
            chars: self.chars,
        });
        self.dict_raw += raw.len() as u64;
        self.entries.clear();
        self.small.clear();
        self.small_positions.clear();
        self.chars = 0;
        self.block_terms = 0;
        self.estimate = 2;
        Ok(())
    }
}

impl Seg2Writer {
    /// A writer of siglake 0.5's layout.
    pub fn new() -> Result<Self> {
        Self::with_layout(2, SEG2_BLOCK_BYTES)
    }

    /// A writer of siglake's layout, with dictionary blocks cut at `block_bytes`.
    pub fn new_v3(block_bytes: usize) -> Result<Self> {
        Self::with_layout(3, block_bytes)
    }

    /// A writer of siglake's layout with every word a term and its positions.
    pub fn new_v4(block_bytes: usize) -> Result<Self> {
        Self::with_layout(4, block_bytes)
    }

    fn with_layout(version: u8, block_bytes: usize) -> Result<Self> {
        let mut out = Vec::new();
        out.extend_from_slice(b"KIDS");
        out.push(version);
        Ok(Seg2Writer {
            out,
            groups: Vec::new(),
            next_row: 0,
            zstd: zstd::bulk::Compressor::new(SEG2_ZSTD_LEVEL)?,
            postings_raw: Vec::new(),
            positions_raw: Vec::new(),
            dict: Vec::new(),
            entries: Vec::new(),
            version,
            block_bytes: block_bytes.max(64),
            terms: 0,
            postings: 0,
            words: 0,
            positions_raw_bytes: 0,
            positions_bytes: 0,
            large_terms: 0,
            bitmap_terms: 0,
            raw_bytes: 0,
            postings_ns: 0,
            wrap_ns: 0,
        })
    }

    /// Add a row group of `n_rows` rows whose words [`read_words`] left in
    /// `s`, in order: each term's rows and its positions in them.
    fn push_words(&mut self, n_rows: usize, s: &mut InvertedScratch, fields: &[FieldTerm]) -> Result<()> {
        let started = Instant::now();
        let long_terms = long_terms(&s.long);
        let total: u64 = s.refs.iter().map(|r| u64::from(r.bytes)).sum();
        let positions_total: u64 = s.position_bytes.iter().map(|&bytes| u64::from(bytes)).sum();
        if total > u64::from(u32::MAX) || positions_total > u64::from(u32::MAX) {
            bail!("the postings of one row group take {total} bytes and its positions {positions_total}; places in them are 32 bits");
        }
        if s.position_bytes.len() != s.refs.len() {
            bail!("the words of a row group were not read with their positions");
        }
        self.postings_raw.clear();
        self.postings_raw.resize(total as usize, 0);
        self.positions_raw.clear();
        self.positions_raw.resize(positions_total as usize, 0);
        s.word_cursors.clear();
        s.word_cursors.resize(s.refs.len(), WordCursor::default());
        // Where every term's rows go, and its positions.
        let (mut at, mut position_at) = (0u32, 0u32);
        for r in &s.refs {
            s.word_cursors[r.id as usize] = WordCursor { at, last_row: 0, position_at };
            at += r.bytes;
            position_at += s.position_bytes[r.id as usize];
        }
        place_words(&mut self.postings_raw, &mut self.positions_raw, &s.row_ends, &s.row_terms, &mut s.word_cursors);
        self.postings_ns += started.elapsed().as_nanos() as u64;

        let started = Instant::now();
        self.postings += s.refs.iter().map(|r| u64::from(r.count)).sum::<u64>();
        self.words += s.row_terms.len() as u64;
        let mut group = Seg3Group::new(n_rows as u32, self.block_bytes, true);
        // Column values sort before every word, and stand nowhere in the text.
        for field in fields {
            group.term(&mut self.zstd, &field.term, field.count, &field.rows, Some(Positions::Raw(&[])))?;
        }
        self.note_fields(fields);
        let (mut at, mut position_at) = (0usize, 0usize);
        for r in &s.refs {
            let (short, len) = short_term(r.head);
            let term: &[u8] = if r.long != 0 { long_terms[r.long as usize - 1] } else { &short[..len] };
            let bytes = s.position_bytes[r.id as usize] as usize;
            let positions = Positions::Raw(&self.positions_raw[position_at..position_at + bytes]);
            group.term(&mut self.zstd, term, r.count, &self.postings_raw[at..at + r.bytes as usize], Some(positions))?;
            at += r.bytes as usize;
            position_at += bytes;
        }
        self.raw_bytes += self.postings_raw.len() as u64;
        self.push_built(group)?;
        self.wrap_ns += started.elapsed().as_nanos() as u64;
        Ok(())
    }

    fn note_fields(&mut self, fields: &[FieldTerm]) {
        self.postings += fields.iter().map(|f| u64::from(f.count)).sum::<u64>();
        self.raw_bytes += fields.iter().map(|f| f.rows.len() as u64).sum::<u64>();
    }

    /// Add a row group of `n_rows` rows whose terms are in `s`, in order,
    /// and the terms that are values of its columns, in order.
    fn push_group(&mut self, n_rows: usize, s: &mut InvertedScratch, fields: &[FieldTerm]) -> Result<()> {
        if self.version >= 4 {
            return self.push_words(n_rows, s, fields);
        }
        if self.version < 3 && !fields.is_empty() {
            bail!("column values are terms only in siglake's layouts of the index");
        }
        let started = Instant::now();
        let long_terms = long_terms(&s.long);
        let total: u64 = s.refs.iter().map(|r| u64::from(r.bytes)).sum();
        if total > u64::from(u32::MAX) {
            bail!("the postings of one row group take {total} bytes; positions are 32 bits");
        }
        self.postings_raw.clear();
        self.postings_raw.resize(total as usize, 0);
        s.cursors.resize(s.refs.len(), Cursor::default());
        let term_of = |r: &TermRef| -> ([u8; PACKED_TERM_MAX], usize, Option<&[u8]>) {
            let (short, len) = short_term(r.head);
            (short, len, (r.long != 0).then(|| long_terms[r.long as usize - 1]))
        };

        // Where every term's postings go.
        let mut at = 0u32;
        for r in &s.refs {
            s.cursors[r.id as usize] = Cursor { at, last_row: 0 };
            at += r.bytes;
        }
        place_postings(&mut self.postings_raw, &s.row_ends, &s.row_terms, &mut s.cursors);
        self.postings_ns += started.elapsed().as_nanos() as u64;

        let started = Instant::now();
        self.postings += s.row_terms.len() as u64;
        if self.version >= 3 {
            let mut group = Seg3Group::new(n_rows as u32, self.block_bytes, false);
            for field in fields {
                group.term(&mut self.zstd, &field.term, field.count, &field.rows, None)?;
            }
            self.note_fields(fields);
            let mut at = 0usize;
            for r in &s.refs {
                let (short, len, long) = term_of(r);
                let term: &[u8] = long.unwrap_or(&short[..len]);
                group.term(&mut self.zstd, term, r.count, &self.postings_raw[at..at + r.bytes as usize], None)?;
                at += r.bytes as usize;
            }
            self.raw_bytes += self.postings_raw.len() as u64;
            self.push_built(group)?;
            self.wrap_ns += started.elapsed().as_nanos() as u64;
            return Ok(());
        }

        // Version 2. Where the dictionary is cut into blocks: each term adds
        // its length plus six bytes to a block.
        self.dict.clear();
        let mut ends: Vec<usize> = Vec::new();
        let mut estimate = 2usize;
        for (i, r) in s.refs.iter().enumerate() {
            let (_, len, long) = term_of(r);
            estimate += long.map_or(len, <[u8]>::len) + 6;
            if estimate >= self.block_bytes || i + 1 == s.refs.len() {
                ends.push(i + 1);
                estimate = 2;
            }
        }
        // Each block's dictionary entries and postings. The postings are
        // compressed here; the dictionary blocks follow them in the file.
        let postings_offset = self.out.len() as u64;
        let mut blocks: Vec<Seg2Block> = Vec::with_capacity(ends.len());
        let mut previous: Vec<u8> = Vec::new();
        let (mut start, mut span_at) = (0usize, 0usize);
        for &end in &ends {
            self.entries.clear();
            previous.clear();
            let span_start = span_at;
            let mut first: Box<[u8]> = Box::default();
            for (i, r) in s.refs[start..end].iter().enumerate() {
                let (short, len, long) = term_of(r);
                let term: &[u8] = long.unwrap_or(&short[..len]);
                if i == 0 {
                    first = term.into();
                }
                let shared = previous.iter().zip(term).take_while(|(x, y)| x == y).count();
                put_uvarint(&mut self.entries, shared as u64);
                put_bytes(&mut self.entries, &term[shared..]);
                put_uvarint(&mut self.entries, u64::from(r.count));
                put_uvarint(&mut self.entries, u64::from(r.bytes));
                previous.clear();
                previous.extend_from_slice(term);
                span_at += r.bytes as usize;
            }
            let raw = &self.postings_raw[span_start..span_at];
            let stored = self.zstd.compress(raw)?;
            let dict_start = self.dict.len();
            put_uvarint(&mut self.dict, (end - start) as u64);
            self.dict.extend_from_slice(&self.entries);
            blocks.push(Seg2Block {
                first_term: first,
                dict: dict_start..self.dict.len(),
                span: raw.len(),
                offset: 0,
                len: 0,
                crc: 0,
                postings_offset: self.out.len() as u64 - postings_offset,
                postings_len: stored.len() as u32,
                postings_crc: crc32fast::hash(raw),
                large_offset: 0,
                large_len: 0,
                positions_offset: 0,
                positions_len: 0,
                positions_span: 0,
                positions_crc: 0,
                large_positions_offset: 0,
                large_positions_len: 0,
                chars: crate::seg2::ANY_CHARS,
            });
            self.out.extend_from_slice(&stored);
            start = end;
        }
        let postings_len = self.out.len() as u64 - postings_offset;
        let dict_offset = self.out.len() as u64;
        for block in &mut blocks {
            let raw = &self.dict[block.dict.clone()];
            let stored = self.zstd.compress(raw)?;
            block.offset = self.out.len() as u64 - dict_offset;
            block.len = stored.len() as u32;
            block.crc = crc32fast::hash(raw);
            self.out.extend_from_slice(&stored);
        }
        let dict_len = self.out.len() as u64 - dict_offset;
        self.terms += s.refs.len() as u64;
        self.raw_bytes += (self.postings_raw.len() + self.dict.len()) as u64;
        self.groups.push(Seg2Group {
            first_row: self.next_row,
            n_rows: n_rows as u32,
            dict_offset,
            dict_len,
            postings_offset,
            postings_len,
            large_offset: 0,
            large_len: 0,
            large_positions_offset: 0,
            large_positions_len: 0,
            positions_offset: 0,
            positions_len: 0,
            blocks,
            own: Vec::new(),
            own_terms: 0,
            values_listed: false,
            last_term: Vec::new(),
        });
        self.next_row += n_rows as u32;
        self.wrap_ns += started.elapsed().as_nanos() as u64;
        Ok(())
    }

    /// Add a row group of the version 3 layout: its long postings, then its
    /// dictionary blocks, each with its short postings. In version 4 its
    /// positions follow, the long ones and then each block's short ones.
    fn push_built(&mut self, mut group: Seg3Group) -> Result<()> {
        group.close_block(&mut self.zstd)?;
        let mut out = std::mem::take(&mut self.out);
        let placed = self.place(group, out.len() as u64, &mut out);
        self.out = out;
        placed.map(|_| ())
    }

    /// Take a built row group whose sections lie one after another from
    /// byte `at` of the index, writing to `out` those that are not there
    /// yet. Returns where the last ends.
    fn place(&mut self, group: Seg3Group, at: u64, out: &mut dyn std::io::Write) -> Result<u64> {
        let (large_offset, large_len) = (at, group.large.len());
        group.large.pour(out)?;
        let (dict_offset, dict_len) = (large_offset + large_len, group.frames.len());
        group.frames.pour(out)?;
        let (large_positions_offset, large_positions_len) = (dict_offset + dict_len, group.large_positions.len());
        group.large_positions.pour(out)?;
        let (positions_offset, positions_len) = (large_positions_offset + large_positions_len, group.position_frames.len());
        group.position_frames.pour(out)?;
        self.positions_raw_bytes += group.positions_raw_bytes;
        self.positions_bytes += large_positions_len + positions_len;
        self.terms += group.terms;
        self.large_terms += group.large_terms;
        self.bitmap_terms += group.bitmap_terms;
        self.raw_bytes += group.dict_raw;
        self.groups.push(Seg2Group {
            first_row: self.next_row,
            n_rows: group.n_rows,
            dict_offset,
            dict_len,
            // The short postings lie among the dictionary blocks.
            postings_offset: dict_offset,
            postings_len: dict_len,
            large_offset,
            large_len,
            large_positions_offset,
            large_positions_len,
            positions_offset,
            positions_len,
            blocks: group.blocks,
            own: group.own,
            own_terms: group.own_terms,
            values_listed: !group.shared_values,
            // The term added last, which the next would have been set against.
            last_term: group.previous,
        });
        self.next_row += group.n_rows;
        Ok(positions_offset + positions_len)
    }

    /// Append the directory and the trailer.
    pub fn finish(mut self) -> Vec<u8> {
        let tail = self.tail(self.out.len() as u64);
        self.out.extend_from_slice(&tail);
        self.out
    }

    /// No fewer bytes than the directory and the trailer take, and few more.
    /// Where the terms are long the directory of ten million rows is most of
    /// a gigabyte, and a buffer that grew as it was written would hold it
    /// twice.
    fn tail_most(&self) -> usize {
        // Beside its first term a block has thirteen numbers, three
        // checksums and what characters it holds, and its run four numbers.
        let of = |group: &Seg2Group| {
            let runs = group.blocks.iter().step_by(crate::seg2::RUN_BLOCKS).map(|block| block.first_term.len() + 40).sum::<usize>();
            group.blocks.iter().map(|block| block.first_term.len() + 170).sum::<usize>() + runs + group.own.len() + 2 * group.last_term.len() + 400
        };
        self.groups.iter().map(of).sum::<usize>() + 200
    }

    /// The directory and the trailer of an index whose row groups end at
    /// byte `dir_offset`.
    fn tail(&self, dir_offset: u64) -> Vec<u8> {
        let (v3, v4) = (self.version >= 3, self.version >= 4);
        let mut dir = Vec::with_capacity(self.tail_most());
        put_uvarint(&mut dir, u64::from(self.next_row));
        put_uvarint(&mut dir, self.groups.len() as u64);
        // The directory's first level, which a reader can take without the
        // rest ([`crate::seg2::SECTION_FIRST`]): what the directory says of
        // each row group, and of every run of blocks its first term, where
        // its blocks' entries are in the directory and where its first
        // dictionary block is.
        let mut first = Vec::new();
        for group in &self.groups {
            let head = dir.len();
            put_uvarint(&mut dir, u64::from(group.first_row));
            put_uvarint(&mut dir, u64::from(group.n_rows));
            put_uvarint(&mut dir, group.dict_offset);
            put_uvarint(&mut dir, group.dict_len);
            put_uvarint(&mut dir, group.postings_offset);
            put_uvarint(&mut dir, group.postings_len);
            if v3 {
                put_uvarint(&mut dir, group.large_offset);
                put_uvarint(&mut dir, group.large_len);
            }
            if v4 {
                put_uvarint(&mut dir, group.large_positions_offset);
                put_uvarint(&mut dir, group.large_positions_len);
                put_uvarint(&mut dir, group.positions_offset);
                put_uvarint(&mut dir, group.positions_len);
            }
            first.extend_from_slice(&dir[head..]);
            put_uvarint(&mut dir, group.blocks.len() as u64);
            let entries = dir.len();
            let mut runs = Vec::new();
            for (b, block) in group.blocks.iter().enumerate() {
                if b % crate::seg2::RUN_BLOCKS == 0 {
                    put_bytes(&mut runs, &block.first_term);
                    put_uvarint(&mut runs, (dir.len() - entries) as u64);
                    put_uvarint(&mut runs, block.offset);
                    put_uvarint(&mut runs, group.blocks[b..].iter().take(crate::seg2::RUN_BLOCKS).fold(0, |all, block| all | block.chars));
                }
                put_bytes(&mut dir, &block.first_term);
                put_uvarint(&mut dir, block.offset);
                put_uvarint(&mut dir, u64::from(block.len));
                put_uvarint(&mut dir, block.dict.len() as u64);
                put_uvarint(&mut dir, block.postings_offset);
                put_uvarint(&mut dir, u64::from(block.postings_len));
                put_uvarint(&mut dir, block.span as u64);
                if v3 {
                    put_uvarint(&mut dir, block.large_offset);
                    put_uvarint(&mut dir, block.large_len);
                }
                if v4 {
                    put_uvarint(&mut dir, block.positions_offset);
                    put_uvarint(&mut dir, u64::from(block.positions_len));
                    put_uvarint(&mut dir, u64::from(block.positions_span));
                    put_uvarint(&mut dir, block.large_positions_offset);
                    put_uvarint(&mut dir, block.large_positions_len);
                }
                dir.extend_from_slice(&block.postings_crc.to_le_bytes());
                dir.extend_from_slice(&block.crc.to_le_bytes());
                if v4 {
                    dir.extend_from_slice(&block.positions_crc.to_le_bytes());
                }
            }
            put_uvarint(&mut first, group.blocks.len() as u64);
            put_uvarint(&mut first, entries as u64);
            put_uvarint(&mut first, (dir.len() - entries) as u64);
            put_bytes(&mut first, &group.last_term);
            first.extend_from_slice(&runs);
        }
        if v3 {
            // Which characters the words of each block hold, so that a
            // pattern with no fixed beginning is looked for only where every
            // character it names occurs.
            let mut chars = Vec::new();
            for block in self.groups.iter().flat_map(|group| &group.blocks) {
                put_uvarint(&mut chars, block.chars);
            }
            put_uvarint(&mut dir, crate::seg2::SECTION_CHARS);
            put_bytes(&mut dir, &chars);
            // The terms that store postings or positions on their own, with
            // where those are: the terms in many rows, which a reader then
            // finds without their dictionary block.
            let mut own = Vec::new();
            for group in &self.groups {
                put_uvarint(&mut own, group.own_terms);
                own.extend_from_slice(&group.own);
            }
            put_uvarint(&mut dir, crate::seg2::SECTION_OWN);
            put_bytes(&mut dir, &own);
            // What is true of the whole index: whether that list holds every
            // value of a column, so that a value it lacks is in no row.
            let mut flags = Vec::new();
            put_uvarint(&mut flags, if self.groups.iter().all(|group| group.values_listed) { crate::seg2::VALUES_LISTED } else { 0 });
            put_uvarint(&mut dir, crate::seg2::SECTION_FLAGS);
            put_bytes(&mut dir, &flags);
            // The last term of each row group: a term after it is in no
            // row, and a reader with the directory alone can say so.
            let mut last = Vec::new();
            for group in &self.groups {
                put_bytes(&mut last, &group.last_term);
            }
            put_uvarint(&mut dir, crate::seg2::SECTION_LAST);
            put_bytes(&mut dir, &last);
            // The first level, last: a reader that has the end of the index
            // finds it by its last bytes and needs nothing before it.
            let mut level = Vec::with_capacity(first.len() + 16);
            put_uvarint(&mut level, crate::seg2::RUN_BLOCKS as u64);
            put_uvarint(&mut level, u64::from(self.next_row));
            put_uvarint(&mut level, self.groups.len() as u64);
            level.extend_from_slice(&first);
            if let Ok(len) = u32::try_from(level.len()) {
                let crc = crc32fast::hash(&level);
                level.extend_from_slice(&len.to_le_bytes());
                level.extend_from_slice(&crc.to_le_bytes());
                level.extend_from_slice(crate::seg2::FIRST_MAGIC);
                put_uvarint(&mut dir, crate::seg2::SECTION_FIRST);
                put_bytes(&mut dir, &level);
            }
        }
        let (len, crc) = (dir.len() as u64, crc32fast::hash(&dir));
        dir.extend_from_slice(&dir_offset.to_le_bytes());
        dir.extend_from_slice(&len.to_le_bytes());
        dir.extend_from_slice(&crc.to_le_bytes());
        dir.push(self.version);
        dir.extend_from_slice(b"KIDS");
        dir
    }
}

/// An index that went out as it was made ([`Seg3Builder::sending`]).
pub struct SentIndex {
    /// Where it went, for what follows it in its file.
    pub out: Box<dyn std::io::Write + Send>,
    /// Its length, its checksum, and where its directory begins in it.
    pub len: u64,
    pub crc: u32,
    pub dir_offset: u64,
    pub terms: u64,
}

/// Writes a version 3 index of one row group from its terms, given in order
/// with their rows: how an index is made from other indexes, without the text
/// they were built from.
pub struct Seg3Builder {
    writer: Seg2Writer,
    group: Seg3Group,
}

impl Seg3Builder {
    /// An index over `n_rows` rows: version 4 when terms will come with
    /// their positions, version 3 otherwise.
    pub fn new(n_rows: u32, positions: bool) -> Result<Self> {
        let writer = if positions { Seg2Writer::new_v4(SEG3_BLOCK_BYTES)? } else { Seg2Writer::new_v3(SEG3_BLOCK_BYTES)? };
        Ok(Seg3Builder { writer, group: Seg3Group::new(n_rows, SEG3_BLOCK_BYTES, positions) })
    }

    /// Add the next term in byte order: `rows` rows hold it, and `postings`
    /// is their ordinals as differences, each a LEB128 number. `positions`
    /// are the term's, in an index that keeps them.
    pub fn term(&mut self, term: &[u8], rows: u32, postings: &[u8], positions: Option<Positions<'_>>) -> Result<()> {
        self.writer.postings += u64::from(rows);
        self.writer.raw_bytes += postings.len() as u64;
        self.group.term(&mut self.writer.zstd, term, rows, postings, positions)
    }

    /// The same index, written to `out` as it is made and not held. Its long
    /// postings, which lie first, go out as each term is added; the three
    /// sections after them wait in files in `scratch`, or in memory when
    /// there is no such place, and follow when the last term has come.
    pub fn sending(n_rows: u32, positions: bool, out: Box<dyn std::io::Write + Send>, scratch: Option<&std::path::Path>) -> Result<Self> {
        use std::io::Write;
        let writer = if positions { Seg2Writer::new_v4(SEG3_BLOCK_BYTES)? } else { Seg2Writer::new_v3(SEG3_BLOCK_BYTES)? };
        let mut to = Passing { to: out, len: 0, crc: crc32fast::Hasher::new() };
        // What an index begins with.
        to.write_all(&writer.out).context("send an index")?;
        let from = to.len;
        let sections = [Spool::Sent { to, from }, Spool::in_dir(scratch)?, Spool::in_dir(scratch)?, Spool::in_dir(scratch)?];
        Ok(Seg3Builder { writer, group: Seg3Group::spooled(n_rows, SEG3_BLOCK_BYTES, positions, sections) })
    }

    /// End an index that is being sent: the sections that waited, the
    /// directory and the trailer go out, in that order.
    pub fn finish_sent(mut self) -> Result<SentIndex> {
        use std::io::Write;
        self.group.close_block(&mut self.writer.zstd)?;
        let large_len = self.group.large.len();
        let Spool::Sent { mut to, from } = std::mem::replace(&mut self.group.large, Spool::There(large_len)) else { bail!("an index that is not being sent") };
        let dir_offset = self.writer.place(self.group, from, &mut to)?;
        to.write_all(&self.writer.tail(dir_offset)).context("send an index")?;
        Ok(SentIndex { out: to.to, len: to.len, crc: to.crc.finalize(), dir_offset, terms: self.writer.terms })
    }

    /// Compress `raw` as one frame of the kind long positions are stored in.
    pub fn frame(&mut self, raw: &[u8]) -> Result<Vec<u8>> {
        Ok(self.writer.zstd.compress(raw)?)
    }

    /// The index, and how many terms it holds.
    pub fn finish(mut self) -> Result<(Vec<u8>, u64)> {
        self.writer.push_built(self.group)?;
        let terms = self.writer.terms;
        Ok((self.writer.finish(), terms))
    }
}

/// The segmented index of `body`, in groups of `row_group_rows` rows.
pub fn seg2_index(body: &StringArray, row_group_rows: usize) -> Result<Vec<u8>> {
    segmented_index(body, row_group_rows, Seg2Writer::new()?, InvertedScratch::default())
}

/// The same index in siglake's layout, with dictionary blocks cut at `block_bytes`.
pub fn seg3_index(body: &StringArray, row_group_rows: usize, block_bytes: usize) -> Result<Vec<u8>> {
    segmented_index(body, row_group_rows, Seg2Writer::new_v3(block_bytes)?, InvertedScratch::of_any_script())
}

/// That index with every word a term and its positions.
pub fn seg4_index(body: &StringArray, row_group_rows: usize, block_bytes: usize) -> Result<Vec<u8>> {
    let text = Text::of(body);
    let mut s = InvertedScratch::of_any_script();
    let mut writer = Seg2Writer::new_v4(block_bytes)?;
    let mut start = 0;
    while start < body.len() {
        let end = (start + row_group_rows.max(1)).min(body.len());
        read_words(text, start..end, &mut s);
        order_terms(&mut s);
        writer.push_group(end - start, &mut s, &[])?;
        start = end;
    }
    Ok(writer.finish())
}

/// [`seg3_index`], or with `positions` [`seg4_index`], in which the values of
/// `columns` are terms as well.
pub fn index_with_fields(body: &StringArray, columns: &[(&str, &StringArray)], row_group_rows: usize, block_bytes: usize, positions: bool) -> Result<Vec<u8>> {
    let text = Text::of(body);
    let mut s = InvertedScratch::of_any_script();
    let mut writer = if positions { Seg2Writer::new_v4(block_bytes)? } else { Seg2Writer::new_v3(block_bytes)? };
    let mut start = 0;
    while start < body.len() {
        let end = (start + row_group_rows.max(1)).min(body.len());
        if positions {
            read_words(text, start..end, &mut s);
        } else {
            read_terms(text, start..end, false, false, true, &mut s);
        }
        order_terms(&mut s);
        writer.push_group(end - start, &mut s, &field_terms(columns, start..end))?;
        start = end;
    }
    Ok(writer.finish())
}

fn segmented_index(body: &StringArray, row_group_rows: usize, mut writer: Seg2Writer, mut s: InvertedScratch) -> Result<Vec<u8>> {
    let text = Text::of(body);
    let mut start = 0;
    while start < body.len() {
        let end = (start + row_group_rows.max(1)).min(body.len());
        read_terms(text, start..end, false, false, true, &mut s);
        order_terms(&mut s);
        writer.push_group(end - start, &mut s, &[])?;
        start = end;
    }
    Ok(writer.finish())
}

fn read_uvarint(bytes: &[u8], pos: &mut usize) -> Option<u64> {
    let (mut value, mut shift) = (0u64, 0);
    loop {
        let byte = *bytes.get(*pos)?;
        *pos += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Some(value);
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}

/// Read a `KIDX` index from its first term to its last, which is what finding
/// one term takes: the format has no directory, and a term's postings can
/// only be passed by reading them. Returns the terms and postings seen.
pub fn walk_inverted(bytes: &[u8]) -> Option<(u64, u64)> {
    if bytes.get(..5)? != b"KIDX\x01" {
        return None;
    }
    let mut pos = 5;
    read_uvarint(bytes, &mut pos)?;
    let terms = read_uvarint(bytes, &mut pos)?;
    let mut postings = 0u64;
    for _ in 0..terms {
        pos += read_uvarint(bytes, &mut pos)? as usize;
        let count = read_uvarint(bytes, &mut pos)?;
        for _ in 0..count {
            read_uvarint(bytes, &mut pos)?;
        }
        postings += count;
    }
    (pos == bytes.len()).then_some((terms, postings))
}

/// A Puffin file holding one blob, zstd-compressed at `zstd_level` if given.
///
/// `"PFA1" | blob | "PFA1" | footer JSON | footer length u32 | flags u32 | "PFA1"`.
pub fn puffin_file(blob_type: &str, field_id: i32, payload: &[u8], zstd_level: Option<i32>, properties: &[(&str, String)]) -> Result<Vec<u8>> {
    let compressed = match zstd_level {
        Some(level) => std::borrow::Cow::Owned(zstd::bulk::compress(payload, level)?),
        None => std::borrow::Cow::Borrowed(payload),
    };
    let mut out = Vec::with_capacity(compressed.len() + 512);
    out.extend_from_slice(b"PFA1");
    let offset = out.len();
    out.extend_from_slice(&compressed);
    let blob_properties: serde_json::Map<String, serde_json::Value> =
        properties.iter().map(|(k, v)| (k.to_string(), serde_json::Value::from(v.as_str()))).collect();
    let mut blob = serde_json::json!({
        "type": blob_type,
        "fields": [field_id],
        // Not known when the file is written: the commit comes later.
        "snapshot-id": -1,
        "sequence-number": -1,
        "offset": offset,
        "length": compressed.len(),
        "properties": blob_properties,
    });
    if zstd_level.is_some() {
        blob["compression-codec"] = "zstd".into();
    }
    let footer = serde_json::json!({
        "blobs": [blob],
        "properties": {"created-by": concat!("siglake ", env!("CARGO_PKG_VERSION"))},
    })
    .to_string();
    out.extend_from_slice(b"PFA1");
    out.extend_from_slice(footer.as_bytes());
    out.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(b"PFA1");
    Ok(out)
}

/// What a Puffin file's footer says of one blob that is not compressed.
pub fn puffin_blob_entry(blob_type: &str, field_id: i32, offset: u64, length: u64, properties: serde_json::Map<String, serde_json::Value>) -> serde_json::Value {
    serde_json::json!({
        "type": blob_type,
        "fields": [field_id],
        // Not known when the file is written: the commit comes later.
        "snapshot-id": -1,
        "sequence-number": -1,
        "offset": offset,
        "length": length,
        "properties": properties,
    })
}

/// The end of a Puffin file that holds `blobs`: from the footer's magic on.
pub fn puffin_footer(blobs: Vec<serde_json::Value>) -> Vec<u8> {
    let footer = serde_json::json!({
        "blobs": blobs,
        "properties": {"created-by": concat!("siglake ", env!("CARGO_PKG_VERSION"))},
    })
    .to_string();
    let mut out = Vec::with_capacity(footer.len() + 16);
    out.extend_from_slice(b"PFA1");
    out.extend_from_slice(footer.as_bytes());
    out.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(b"PFA1");
    out
}

/// What a Puffin file's footer says of an index's own properties.
pub fn puffin_properties(properties: &[(&str, String)]) -> serde_json::Map<String, serde_json::Value> {
    properties.iter().map(|(k, v)| (k.to_string(), serde_json::Value::from(v.as_str()))).collect()
}

impl Keyed<'_> {
    /// What a Puffin file's footer says of the keys' two blobs.
    pub fn properties(&self) -> serde_json::Map<String, serde_json::Value> {
        keys_properties(self.column, self.attributes, self.built.keys, self.built.listed)
    }
}

/// What a Puffin file's footer says of the two blobs of its keys: the
/// column and the maps they are of, how many there are and the rows they
/// list.
pub fn keys_properties(column: Option<&str>, attributes: &str, keys: u64, listed: u64) -> serde_json::Map<String, serde_json::Value> {
    [
        column.map(|column| ("column", column.to_string())),
        (!attributes.is_empty()).then(|| (ATTRIBUTES_PROPERTY, attributes.to_string())),
        Some(("keys", keys.to_string())),
        Some(("rows-listed", listed.to_string())),
    ]
    .into_iter()
    .flatten()
    .map(|(k, v)| (k.to_string(), serde_json::Value::from(v)))
    .collect()
}

/// The keys of a column, to go into the file of an index.
pub struct Keyed<'a> {
    /// The column whose values are among the keys, when one's are.
    pub column: Option<&'a str>,
    /// The maps whose attributes are among the keys, separated by commas:
    /// nothing when none are.
    pub attributes: &'a str,
    pub field_id: i32,
    pub built: &'a BuiltKeys,
}

/// A Puffin file holding an index as it is, and with it the keys of a column
/// when there are any ([`crate::keys`]).
///
/// The buckets of keys come first and the table that places them last, after
/// the index: what a reader asks for to have the index's directory, the end
/// of the file from where the directory begins, then holds the table too.
/// The footer lists the index first, as a file without keys does.
pub fn puffin_index_file(blob_type: &str, field_id: i32, payload: &[u8], properties: &[(&str, String)], keyed: Option<Keyed<'_>>) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(payload.len() + keyed.as_ref().map_or(0, |keyed| keyed.built.buckets.len() + keyed.built.table.len()) + 1024);
    out.extend_from_slice(b"PFA1");
    let Some(keyed) = keyed else {
        let index_blob = puffin_blob_entry(blob_type, field_id, out.len() as u64, payload.len() as u64, puffin_properties(properties));
        out.extend_from_slice(payload);
        out.extend_from_slice(&puffin_footer(vec![index_blob]));
        return Ok(out);
    };
    let (buckets, table) = (&keyed.built.buckets, &keyed.built.table);
    let of_keys = keyed.properties();
    let buckets_blob = puffin_blob_entry(KEYS_BLOB_TYPE, keyed.field_id, out.len() as u64, buckets.len() as u64, of_keys.clone());
    out.extend_from_slice(buckets);
    let index_blob = puffin_blob_entry(blob_type, field_id, out.len() as u64, payload.len() as u64, puffin_properties(properties));
    out.extend_from_slice(payload);
    let table_blob = puffin_blob_entry(KEYS_TABLE_BLOB_TYPE, keyed.field_id, out.len() as u64, table.len() as u64, of_keys);
    out.extend_from_slice(table);
    out.extend_from_slice(&puffin_footer(vec![index_blob, buckets_blob, table_blob]));
    Ok(out)
}

/// The keys in a Puffin file written by [`puffin_index_file`], if it holds
/// any: their table and their buckets, as stored.
pub fn puffin_keys(file: &[u8]) -> Result<Option<(&[u8], &[u8])>> {
    let n = file.len();
    if n < 20 || &file[..4] != b"PFA1" || &file[n - 4..] != b"PFA1" {
        bail!("not a Puffin file");
    }
    let footer_len = u32::from_le_bytes(file[n - 12..n - 8].try_into().expect("four bytes")) as usize;
    let footer_start = (n - 12).checked_sub(footer_len).context("Puffin footer longer than the file")?;
    let footer: serde_json::Value = serde_json::from_slice(&file[footer_start..n - 12])?;
    let of = |kind: &str| -> Result<Option<&[u8]>> {
        let Some(blob) = footer["blobs"].as_array().and_then(|blobs| blobs.iter().find(|blob| blob["type"] == kind)) else { return Ok(None) };
        let offset = blob["offset"].as_u64().context("blob offset")? as usize;
        let length = blob["length"].as_u64().context("blob length")? as usize;
        Ok(Some(file.get(offset..offset + length).context("blob outside the file")?))
    };
    Ok(of(KEYS_TABLE_BLOB_TYPE)?.zip(of(KEYS_BLOB_TYPE)?))
}

/// What the keys in a Puffin file written by [`puffin_index_file`] are of,
/// if it holds any: the column whose values are among them, and the maps
/// whose attributes are, as the file says ([`ATTRIBUTES_PROPERTY`]).
pub fn puffin_keys_of(file: &[u8]) -> Result<Option<(Option<String>, String)>> {
    let n = file.len();
    if n < 20 || &file[..4] != b"PFA1" || &file[n - 4..] != b"PFA1" {
        bail!("not a Puffin file");
    }
    let footer_len = u32::from_le_bytes(file[n - 12..n - 8].try_into().expect("four bytes")) as usize;
    let footer_start = (n - 12).checked_sub(footer_len).context("Puffin footer longer than the file")?;
    let footer: serde_json::Value = serde_json::from_slice(&file[footer_start..n - 12])?;
    let Some(table) = footer["blobs"].as_array().and_then(|blobs| blobs.iter().find(|blob| blob["type"] == KEYS_TABLE_BLOB_TYPE)) else { return Ok(None) };
    let named = |name: &str| table["properties"][name].as_str().filter(|value| !value.is_empty()).map(str::to_string);
    Ok(Some((named("column"), named(ATTRIBUTES_PROPERTY).unwrap_or_default())))
}

/// The one blob of a Puffin file written by [`puffin_file`]: its footer entry
/// and its bytes as stored. Of a file with keys, the index.
pub fn puffin_blob(file: &[u8]) -> Result<(serde_json::Value, &[u8])> {
    let n = file.len();
    if n < 20 || &file[..4] != b"PFA1" || &file[n - 4..] != b"PFA1" {
        bail!("not a Puffin file");
    }
    let footer_len = u32::from_le_bytes(file[n - 12..n - 8].try_into().expect("four bytes")) as usize;
    let footer_start = (n - 12).checked_sub(footer_len).context("Puffin footer longer than the file")?;
    let footer: serde_json::Value = serde_json::from_slice(&file[footer_start..n - 12])?;
    let blob = footer["blobs"].get(0).context("Puffin file without a blob")?.clone();
    let offset = blob["offset"].as_u64().context("blob offset")? as usize;
    let length = blob["length"].as_u64().context("blob length")? as usize;
    let bytes = file.get(offset..offset + length).context("blob outside the file")?;
    Ok((blob, bytes))
}

/// How many bytes at the end of an index file, as [`puffin_file`] writes
/// one, hold its directory and all that follows: what a reader that is told
/// asks for in one request, and has the directory. 0 for a file that is not
/// a segmented index.
pub fn index_tail(file: &[u8]) -> u64 {
    let Ok((blob, bytes)) = puffin_blob(file) else { return 0 };
    if blob.get("compression-codec").is_some() {
        return 0;
    }
    match (crate::seg2::Trailer::parse(bytes), blob["offset"].as_u64()) {
        (Ok(trailer), Some(offset)) => (file.len() as u64).saturating_sub(offset + trailer.dir_offset),
        _ => 0,
    }
}

/// One Puffin file holding the index of every data file of a commit, and the
/// entry that lists it in the table's statistics.
pub struct StatisticsPuffin {
    pub file: Vec<u8>,
    /// From the footer's magic to the end of the file.
    pub footer_bytes: usize,
    /// One entry per blob for the statistics list: type, fields, properties.
    pub blobs: Vec<serde_json::Value>,
}

/// Gather the index files of one commit into the single file siglake 0.5's reader
/// looks in. It finds a data file's index through the table's statistics
/// list, which holds one Puffin file per snapshot, and inside that file by
/// the blob's `data_file` and `column` properties. Each entry is a data
/// file's URL, the one-blob Puffin file its worker built, and the rows of the
/// data file's first row group.
pub fn statistics_puffin<'a>(
    snapshot_id: i64,
    sequence_number: i64,
    entries: impl Iterator<Item = (&'a str, &'a [u8], u64)>,
) -> Result<StatisticsPuffin> {
    let mut file = Vec::new();
    file.extend_from_slice(b"PFA1");
    let mut footer_blobs = Vec::new();
    let mut blobs = Vec::new();
    for (data_file, sidecar, row_group_rows) in entries {
        let (blob, bytes) = puffin_blob(sidecar)?;
        let mut properties = blob["properties"].as_object().cloned().unwrap_or_default();
        properties.insert("data_file".into(), data_file.into());
        properties.entry("tokenizer").or_insert_with(|| "default".into());
        if blob["type"] == INVERTED_INDEX_BLOB_TYPE {
            // siglake 0.5 uses the index only when every row group but the last
            // has exactly this many rows.
            properties.insert("row_group_size".into(), row_group_rows.to_string().into());
            properties.insert("format".into(), "v1".into());
        }
        let mut entry = serde_json::json!({
            "type": blob["type"],
            "fields": blob["fields"],
            "snapshot-id": snapshot_id,
            "sequence-number": sequence_number,
            "properties": properties,
        });
        blobs.push(entry.clone());
        entry["offset"] = file.len().into();
        entry["length"] = bytes.len().into();
        if let Some(codec) = blob.get("compression-codec") {
            entry["compression-codec"] = codec.clone();
        }
        footer_blobs.push(entry);
        file.extend_from_slice(bytes);
    }
    let footer = serde_json::json!({
        "blobs": footer_blobs,
        "properties": {"created-by": concat!("siglake ", env!("CARGO_PKG_VERSION"))},
    })
    .to_string();
    file.extend_from_slice(b"PFA1");
    file.extend_from_slice(footer.as_bytes());
    file.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    file.extend_from_slice(&0u32.to_le_bytes());
    file.extend_from_slice(b"PFA1");
    Ok(StatisticsPuffin { file, footer_bytes: footer.len() + 16, blobs })
}

// --- encodings ---------------------------------------------------------------

fn put_uvarint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_uvarint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = Vec::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX[usize::from(byte >> 4)]);
        out.push(HEX[usize::from(byte & 0x0f)]);
    }
    String::from_utf8(out).expect("hex digits are ASCII")
}

/// Standard base64 with padding.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = Vec::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = (u32::from(chunk[0]) << 16) | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8) | u32::from(*chunk.get(2).unwrap_or(&0));
        out.push(ALPHABET[(n >> 18) as usize & 63]);
        out.push(ALPHABET[(n >> 12) as usize & 63]);
        out.push(if chunk.len() > 1 { ALPHABET[(n >> 6) as usize & 63] } else { b'=' });
        out.push(if chunk.len() > 2 { ALPHABET[n as usize & 63] } else { b'=' });
    }
    String::from_utf8(out).expect("base64 is ASCII")
}

fn unbase64(text: &str) -> Option<Vec<u8>> {
    let value = |c: u8| -> Option<u32> {
        Some(match c {
            b'A'..=b'Z' => u32::from(c - b'A'),
            b'a'..=b'z' => u32::from(c - b'a') + 26,
            b'0'..=b'9' => u32::from(c - b'0') + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        })
    };
    let bytes = text.as_bytes();
    if bytes.len() % 4 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let pad = chunk.iter().rev().take_while(|&&c| c == b'=').count();
        if pad > 2 {
            return None;
        }
        let mut n = 0u32;
        for &c in &chunk[..4 - pad] {
            n = (n << 6) | value(c)?;
        }
        n <<= 6 * pad as u32;
        out.push((n >> 16) as u8);
        if pad < 2 {
            out.push((n >> 8) as u8);
        }
        if pad < 1 {
            out.push(n as u8);
        }
    }
    Some(out)
}

/// siglake 0.5's builders, transcribed. Slower by construction: a hash lookup per
/// character for trigrams, and a string allocation per token plus an ordered
/// map lookup for terms.
pub mod reference {
    use super::*;

    #[derive(Default)]
    struct TrigramSet {
        grams: HashSet<Box<str>>,
        chars: Vec<char>,
        gram: String,
    }

    impl TrigramSet {
        fn add(&mut self, value: &str) {
            self.chars.clear();
            self.chars.extend(value.chars().map(|c| c.to_ascii_lowercase()));
            if self.chars.len() < 3 {
                return;
            }
            for w in self.chars.windows(3) {
                self.gram.clear();
                self.gram.extend(w.iter());
                if !self.grams.contains(self.gram.as_str()) {
                    self.grams.insert(self.gram.as_str().into());
                }
            }
        }

        fn bloom(&self) -> Option<TokenBloom> {
            if self.grams.is_empty() {
                return None;
            }
            let mut bloom = TokenBloom::with_capacity(self.grams.len(), TRIGRAM_FPP);
            for gram in &self.grams {
                bloom.insert(gram.as_bytes());
            }
            Some(bloom)
        }
    }

    /// One pass for the file's bloom and another for the row groups', as the
    /// original does in two separate places.
    pub fn trigram_blooms(body: &StringArray, ends: &[usize]) -> (Option<TokenBloom>, Vec<TokenBloom>, usize) {
        let mut file = TrigramSet::default();
        for i in 0..body.len() {
            file.add(body.value(i));
        }
        let mut blooms = Vec::new();
        let mut start = 0;
        for &end in ends {
            let mut group = TrigramSet::default();
            for i in start..end {
                group.add(body.value(i));
            }
            blooms.push(group.bloom().unwrap_or_else(|| TokenBloom::with_capacity(1, TRIGRAM_FPP)));
            start = end;
        }
        (file.bloom(), blooms, file.grams.len())
    }

    pub fn tokenize(raw: &str) -> Vec<String> {
        raw.split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|piece| piece.len() >= MIN_TOKEN_LEN)
            .take(MAX_TOKENS_PER_ROW)
            .map(str::to_ascii_lowercase)
            .collect()
    }

    /// Every term of a row: `tokenize` without its limit of 64.
    pub fn all_terms(raw: &str) -> Vec<String> {
        raw.split(|c: char| !c.is_ascii_alphanumeric()).filter(|piece| piece.len() >= MIN_TOKEN_LEN).map(str::to_ascii_lowercase).collect()
    }

    /// siglake 0.5's `SegmentedWriter::new_v2`, transcribed, over every term of
    /// each row instead of the first 64.
    pub fn seg2_index(rows: &[&str], group_rows: usize) -> Vec<u8> {
        let mut out = b"KIDS\x02".to_vec();
        let mut groups = Vec::new();
        let mut n_groups = 0u64;
        let mut next_row = 0u64;
        for group in rows.chunks(group_rows.max(1)) {
            let mut postings: BTreeMap<String, Vec<u32>> = BTreeMap::new();
            for (row, raw) in group.iter().enumerate() {
                let mut seen = all_terms(raw);
                seen.sort();
                seen.dedup();
                for token in seen {
                    postings.entry(token).or_default().push(row as u32);
                }
            }
            let mut raw_postings = Vec::new();
            let mut entries: Vec<(&str, u32, u32)> = Vec::new();
            for (term, rows) in &postings {
                let start = raw_postings.len();
                let mut previous = 0u32;
                for &row in rows {
                    put_uvarint(&mut raw_postings, u64::from(row - previous));
                    previous = row;
                }
                entries.push((term, rows.len() as u32, (raw_postings.len() - start) as u32));
            }
            // A block: its first term, its bytes, and its terms' postings.
            let mut blocks: Vec<(&str, Vec<u8>, usize, usize)> = Vec::new();
            let encode = |terms: &[(&str, u32, u32)]| {
                let mut block = Vec::new();
                put_uvarint(&mut block, terms.len() as u64);
                let mut previous: &str = "";
                for &(term, rows, bytes) in terms {
                    let shared = previous.bytes().zip(term.bytes()).take_while(|(x, y)| x == y).count();
                    put_uvarint(&mut block, shared as u64);
                    put_bytes(&mut block, &term.as_bytes()[shared..]);
                    put_uvarint(&mut block, u64::from(rows));
                    put_uvarint(&mut block, u64::from(bytes));
                    previous = term;
                }
                block
            };
            let mut block_terms: Vec<(&str, u32, u32)> = Vec::new();
            let (mut cursor, mut base) = (0usize, 0usize);
            for entry in entries {
                block_terms.push(entry);
                cursor += entry.2 as usize;
                let estimate = block_terms.iter().map(|(term, _, _)| term.len() + 6).sum::<usize>() + 2;
                if estimate >= SEG2_BLOCK_BYTES {
                    blocks.push((block_terms[0].0, encode(&block_terms), base, cursor));
                    block_terms.clear();
                    base = cursor;
                }
            }
            if !block_terms.is_empty() {
                blocks.push((block_terms[0].0, encode(&block_terms), base, cursor));
            }
            let postings_offset = out.len();
            let mut spans = Vec::new();
            for (_, _, start, end) in &blocks {
                let span = &raw_postings[*start..*end];
                let stored = zstd::bulk::compress(span, 3).expect("zstd");
                spans.push((out.len() - postings_offset, stored.len(), span.len(), crc32fast::hash(span)));
                out.extend_from_slice(&stored);
            }
            let postings_len = out.len() - postings_offset;
            let dict_offset = out.len();
            let mut dir = Vec::new();
            for ((first, block, _, _), (span_offset, span_len, span_raw, span_crc)) in blocks.iter().zip(&spans) {
                let stored = zstd::bulk::compress(block, 3).expect("zstd");
                put_bytes(&mut dir, first.as_bytes());
                put_uvarint(&mut dir, (out.len() - dict_offset) as u64);
                put_uvarint(&mut dir, stored.len() as u64);
                put_uvarint(&mut dir, block.len() as u64);
                put_uvarint(&mut dir, *span_offset as u64);
                put_uvarint(&mut dir, *span_len as u64);
                put_uvarint(&mut dir, *span_raw as u64);
                dir.extend_from_slice(&span_crc.to_le_bytes());
                dir.extend_from_slice(&crc32fast::hash(block).to_le_bytes());
                out.extend_from_slice(&stored);
            }
            put_uvarint(&mut groups, next_row);
            put_uvarint(&mut groups, group.len() as u64);
            put_uvarint(&mut groups, dict_offset as u64);
            put_uvarint(&mut groups, (out.len() - dict_offset) as u64);
            put_uvarint(&mut groups, postings_offset as u64);
            put_uvarint(&mut groups, postings_len as u64);
            put_uvarint(&mut groups, blocks.len() as u64);
            groups.extend_from_slice(&dir);
            next_row += group.len() as u64;
            n_groups += 1;
        }
        let mut dir = Vec::new();
        put_uvarint(&mut dir, next_row);
        put_uvarint(&mut dir, n_groups);
        dir.extend_from_slice(&groups);
        let dir_offset = out.len() as u64;
        out.extend_from_slice(&dir);
        out.extend_from_slice(&dir_offset.to_le_bytes());
        out.extend_from_slice(&(dir.len() as u64).to_le_bytes());
        out.extend_from_slice(&crc32fast::hash(&dir).to_le_bytes());
        out.push(2);
        out.extend_from_slice(b"KIDS");
        out
    }

    pub fn inverted_index<'a>(rows: impl Iterator<Item = &'a str>) -> Inverted {
        let mut postings: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        let mut n_rows = 0u32;
        for raw in rows {
            let mut seen = tokenize(raw);
            seen.sort();
            seen.dedup();
            for token in seen {
                postings.entry(token).or_default().push(n_rows);
            }
            n_rows += 1;
        }
        let mut out = Vec::new();
        out.extend_from_slice(b"KIDX");
        out.push(1);
        put_uvarint(&mut out, u64::from(n_rows));
        put_uvarint(&mut out, postings.len() as u64);
        let mut total = 0u64;
        for (term, rows) in &postings {
            put_bytes(&mut out, term.as_bytes());
            put_uvarint(&mut out, rows.len() as u64);
            total += rows.len() as u64;
            let mut previous = 0u32;
            for &row in rows {
                put_uvarint(&mut out, u64::from(row - previous));
                previous = row;
            }
        }
        Inverted { bytes: out, terms: postings.len() as u64, postings: total, terms_ns: 0, postings_ns: 0, order_ns: 0 }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROWS: &[&str] = &[
        "GET /api/v1/cart status=500 OK",
        "get /API/v1/Cart status=200 ok in 12ms",
        "",
        "ab",
        "payment failed: card declined for user 4411 (retry 3 of 3)",
        "naïve café déjà vu — latency 99ms",
        "日本語のログ error code=E42",
        "error error ERROR Error errors",
        "a-b-c-d ee ff ggg",
    ];

    fn body(rows: &[&str]) -> StringArray {
        StringArray::from(rows.to_vec())
    }

    /// Rows of ordinary text, each with `own(row)` words no other row has.
    fn rows_with_words_of_their_own(rows: usize, own: impl Fn(usize) -> usize) -> RecordBatch {
        rows_with_words(rows, own, |row, word| format!("r{row:05}w{word:03}"))
    }

    /// Rows of ordinary text, each with `own(row)` words after it, which
    /// `word` gives by the row and the word's place.
    fn rows_with_words(rows: usize, own: impl Fn(usize) -> usize, word: impl Fn(usize, usize) -> String) -> RecordBatch {
        let mut b = crate::batch::LogBatchBuilder::new();
        for i in 0..rows {
            b.log_typed.end_row();
            b.push_timestamp(1_700_000_000_000_000_000 + i as i64 * 1_000_000);
            b.observed_ns.push(0);
            b.trace_id.push(&[]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(b"INFO");
            b.sev_num.push(9);
            b.service.push(b"svc");
            let words: Vec<String> = (0..own(i)).map(|at| word(i, at)).collect();
            b.body.push(format!("request from host-{:02} took {}ms {}", i % 7, i % 10, words.join(" ")).as_bytes());
            b.res_schema_url.push(b"");
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(b"");
            b.scope_version.push(b"");
            b.scope_attrs.end_row();
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        b.finish().0
    }

    #[test]
    fn a_file_ends_at_the_row_where_its_table_of_terms_is_full() {
        let same = |a: &FileIndexes, b: &FileIndexes| a.sidecar == b.sidecar && a.footer == b.footer && a.summary == b.summary;
        for names in [crate::engine::DEFAULT_INDEX, "time-buckets,group-counts,seg3,fields,minutes,keys"] {
            let set: IndexSet = names.parse().unwrap();
            let batch = rows_with_words_of_their_own(1000, |_| 16);
            let mut scratch = Scratch::default();
            let build_within = |batch: &RecordBatch, most: usize, scratch: &mut Scratch| build_within(batch, Shape::Otel, &set, &even(batch.num_rows(), 1 << 20), most, scratch).unwrap();
            let alone = |batch: &RecordBatch| build(batch, Shape::Otel, &set, 1 << 20, &mut Scratch::default()).unwrap();
            // Without a bound, and under one the rows do not reach: the index
            // of every row, as it is built with no word of a bound.
            let whole = alone(&batch);
            assert!(whole.stats.table_terms > 16_000 && whole.stats.table_terms < 16_100, "{names}: {}", whole.stats.table_terms);
            for most in [0, 1 << 22, whole.stats.table_terms as usize + 1] {
                let (built, rows) = build_within(&batch, most, &mut scratch);
                assert!(rows == 1000 && same(&built, &whole) && built.stats.table_terms == whole.stats.table_terms, "{names}: {most}");
            }
            // A bound of 4,000 terms: the file ends before the first row
            // that begins with as many in the table, and its index is the
            // index of its rows built alone.
            let (head, rows) = build_within(&batch, 4000, &mut scratch);
            assert!((240..=250).contains(&rows), "{names}: {rows}");
            assert!(same(&head, &alone(&batch.slice(0, rows))), "{names}");
            assert!((4000..4016).contains(&head.stats.table_terms), "{names}: {}", head.stats.table_terms);
            assert!(alone(&batch.slice(0, rows - 1)).stats.table_terms < 4000, "{names}");
            // What is left is built the same way until nothing is: every
            // row in one file, each file but the last full, and the same
            // rows cut at the same rows every time.
            let files = |scratch: &mut Scratch| {
                let (mut at, mut files) = (0, Vec::new());
                while at < 1000 {
                    let (built, rows) = build_within(&batch.slice(at, 1000 - at), 4000, scratch);
                    assert!(rows >= 1 && (at + rows == 1000 || built.stats.table_terms >= 4000), "{names}: {at} {rows}");
                    files.push(rows);
                    at += rows;
                }
                files
            };
            let cut = files(&mut scratch);
            assert!((4..=5).contains(&cut.len()) && cut.iter().sum::<usize>() == 1000 && cut[0] == rows, "{names}: {cut:?}");
            assert_eq!(files(&mut Scratch::default()), cut, "{names}");
            // A first row that alone holds more than may be is a file of
            // its own; one further on is its file's last (see the pipeline's
            // test of a worker whose file was cut).
            assert_eq!(build_within(&batch, 8, &mut scratch).1, 1, "{names}");
            // Row groups have a table each. Here the first group's rows hold
            // few terms and the second's many: the file ends in the second,
            // with the first whole.
            let batch = rows_with_words_of_their_own(400, |row| if row < 150 { 0 } else { 16 });
            let grouped = |batch: &RecordBatch, most: usize| crate::index::build_within(batch, Shape::Otel, &set, &even(batch.num_rows(), 100), most, &mut Scratch::default()).unwrap();
            let (head, rows) = grouped(&batch, 500);
            assert!((175..=185).contains(&rows), "{names}: {rows}");
            assert!(same(&head, &grouped(&batch.slice(0, rows), 0).0), "{names}");
        }
    }

    /// A term longer than sixteen bytes is counted as [`LONG_TERM_COUNTS`]
    /// toward the bound of a table's terms, by whichever road it is read:
    /// rows of such words are a file at a quarter of the rows that rows of
    /// as many short words are.
    #[test]
    fn a_term_longer_than_sixteen_bytes_counts_as_several_toward_the_bound() {
        let same = |a: &FileIndexes, b: &FileIndexes| a.sidecar == b.sidecar && a.footer == b.footer && a.summary == b.summary;
        // Twelve letters that are not ASCII, 24 bytes, from the digits of
        // the row and of the word's place.
        let greek = |row: usize, word: usize| format!("{row:07}{word:05}").bytes().map(|digit| char::from_u32(0x3b1 + (digit - b'0') as u32).unwrap()).collect::<String>();
        // The index of words with their places and the index of terms
        // without them are read by two readers, and words that are not
        // ASCII by a road of their own in each.
        for names in [crate::engine::DEFAULT_INDEX, "time-buckets,group-counts,seg3,fields,minutes,keys,any-script"] {
            let set: IndexSet = names.parse().unwrap();
            let within = |batch: &RecordBatch, most: usize| build_within(batch, Shape::Otel, &set, &even(batch.num_rows(), 1 << 20), most, &mut Scratch::default()).unwrap();
            // Sixteen words of its own a row and a bound of 4,000 terms:
            // the rows of the first file, and what its table held as the
            // bound counts it.
            let cut = |word: &dyn Fn(usize, usize) -> String| {
                let batch = rows_with_words(1000, |_| 16, word);
                let (head, rows) = within(&batch, 4000);
                assert!(same(&head, &within(&batch.slice(0, rows), 0).0), "{names}");
                assert_eq!(within(&batch, 0).1, 1000, "{names}");
                (rows, head.stats.table_terms)
            };
            // Of sixteen bytes: a term each. 250 rows fill the table.
            let (short, held) = cut(&|row, word| format!("r{row:07}w{word:07}"));
            assert!((240..=250).contains(&short) && (4000..4016).contains(&held), "{names}: {short} {held}");
            // Of seventeen bytes, of 32, and of 24 that are not ASCII: each
            // counts as four, and a quarter of the rows fill it.
            let long: [&dyn Fn(usize, usize) -> String; 3] = [&|row, word| format!("r{row:07}w{word:08}"), &|row, word| format!("r{row:015}w{word:015}"), &greek];
            for (at, word) in long.into_iter().enumerate() {
                let (rows, held) = cut(word);
                assert!((60..=63).contains(&rows) && short.abs_diff(rows * LONG_TERM_COUNTS) < LONG_TERM_COUNTS, "{names}: {at}: {rows} against {short}");
                assert!((4000..4008 + 16 * LONG_TERM_COUNTS as u64).contains(&held), "{names}: {at}: {held}");
            }
            // Eight of each kind a row: forty a row.
            let (mixed, _) = cut(&|row, word| if word % 2 == 0 { format!("r{row:07}w{word:07}") } else { format!("r{row:015}w{word:015}") });
            assert!((97..=100).contains(&mixed), "{names}: {mixed}");
        }
    }

    /// A table of terms begins at the size the terms of the file before it
    /// ask for, and at no more than its own bound asks: a file of few
    /// terms after one of many has a table of twice its bound at the most,
    /// and of twice the file before where there is no bound, or one above
    /// what the file before held.
    #[test]
    fn a_table_of_terms_begins_no_larger_than_its_bound_asks() {
        for names in [crate::engine::DEFAULT_INDEX, "time-buckets,group-counts,seg3,fields,minutes,keys"] {
            let set: IndexSet = names.parse().unwrap();
            let many = rows_with_words_of_their_own(1000, |_| 16);
            let few = rows_with_words_of_their_own(10, |_| 0);
            let mut scratch = Scratch::default();
            // The places of the table after a file of all of `batch`'s rows.
            let mut places = |batch: &RecordBatch, most: usize| {
                let (_, rows) = build_within(batch, Shape::Otel, &set, &even(batch.num_rows(), 1 << 20), most, &mut scratch).unwrap();
                assert_eq!(rows, batch.num_rows(), "{names}: {most}");
                scratch.inverted.slots.len()
            };
            // Some 16,000 terms: a table of 32,768 places, which the file
            // after it begins with where nothing holds it to fewer.
            let mut bounds = vec![0, 1 << 22];
            #[cfg(target_pointer_width = "64")]
            bounds.push(1 << 33);
            for most in bounds {
                assert_eq!(places(&many, 0), 1 << 15, "{names}: {most}");
                assert_eq!(places(&few, most), 1 << 15, "{names}: {most}");
                // And the one after that with what its few terms ask.
                assert_eq!(places(&few, most), 1 << 12, "{names}: {most}");
            }
            // Held to 4,000 terms, it begins with 8,192 places and not
            // with the 32,768 of the file before.
            assert_eq!(places(&many, 0), 1 << 15, "{names}");
            assert_eq!(places(&few, 4000), 1 << 13, "{names}");
        }
    }

    /// The row groups of a file have a table each, and a term longer than
    /// sixteen bytes is weighed in every one of them, by both readers: a
    /// file is ended in its second row group at a quarter of the rows of
    /// long words that it is of short ones. The bound is of a row group
    /// and not of a file: where no group's rows reach it nothing is cut,
    /// though the file's rows hold several times as much together.
    #[test]
    fn long_terms_are_weighed_in_every_row_group_of_a_file() {
        let same = |a: &FileIndexes, b: &FileIndexes| a.sidecar == b.sidecar && a.footer == b.footer && a.summary == b.summary;
        for names in [crate::engine::DEFAULT_INDEX, "time-buckets,group-counts,seg3,fields,minutes,keys,any-script"] {
            let set: IndexSet = names.parse().unwrap();
            let grouped = |batch: &RecordBatch, most: usize| build_within(batch, Shape::Otel, &set, &even(batch.num_rows(), 100), most, &mut Scratch::default()).unwrap();
            // 400 rows in groups of 100: no word of its own in the first
            // 150, sixteen in each of the others, of 16 bytes and of 26.
            let own = |row: usize| if row < 150 { 0 } else { 16 };
            let short = rows_with_words(400, own, |row, word| format!("r{row:07}w{word:07}"));
            let long = rows_with_words(400, own, |row, word| format!("r{row:012}w{word:012}"));
            let (_, of_short) = grouped(&short, 500);
            let (head, of_long) = grouped(&long, 500);
            assert!((175..=185).contains(&of_short), "{names}: {of_short}");
            assert!((156..=159).contains(&of_long) && (of_short - 150).abs_diff((of_long - 150) * LONG_TERM_COUNTS) < LONG_TERM_COUNTS, "{names}: {of_long} against {of_short}");
            assert!(same(&head, &grouped(&long.slice(0, of_long), 0).0), "{names}");
            assert!((500..500 + 16 * LONG_TERM_COUNTS as u64 + 8).contains(&head.stats.table_terms), "{names}: {}", head.stats.table_terms);
            // What is left is cut the same way, group by group, until
            // nothing is: every row in one file.
            let (mut at, mut files) = (0, Vec::new());
            while at < 400 {
                let (_, rows) = grouped(&long.slice(at, 400 - at), 500);
                files.push(rows);
                at += rows;
            }
            assert!(files[0] == of_long && files.iter().sum::<usize>() == 400 && files[1..files.len() - 1].iter().all(|rows| (7..=8).contains(rows)), "{names}: {files:?}");
            // A group of 100 such rows counts some 6,400: under a bound of
            // 7,000 no group is full and the file is whole, with 16,000
            // counted in its rows together.
            let (whole, rows) = grouped(&long, 7000);
            assert!(rows == 400 && (6400..6500).contains(&whole.stats.table_terms), "{names}: {rows} {}", whole.stats.table_terms);
        }
    }

    fn uvarint(buf: &[u8], pos: &mut usize) -> u64 {
        let (mut value, mut shift) = (0u64, 0);
        loop {
            let byte = buf[*pos];
            *pos += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return value;
            }
            shift += 7;
        }
    }

    fn decode_index(bytes: &[u8]) -> (u64, BTreeMap<String, Vec<u32>>) {
        assert_eq!(&bytes[..5], b"KIDX\x01");
        let mut pos = 5;
        let rows = uvarint(bytes, &mut pos);
        let terms = uvarint(bytes, &mut pos);
        let mut out = BTreeMap::new();
        for _ in 0..terms {
            let len = uvarint(bytes, &mut pos) as usize;
            let term = String::from_utf8(bytes[pos..pos + len].to_vec()).unwrap();
            pos += len;
            let count = uvarint(bytes, &mut pos);
            let mut row = 0u32;
            let postings = (0..count)
                .map(|_| {
                    row += uvarint(bytes, &mut pos) as u32;
                    row
                })
                .collect();
            out.insert(term, postings);
        }
        assert_eq!(pos, bytes.len());
        (rows, out)
    }

    #[test]
    fn parses_index_sets() {
        assert_eq!("none".parse::<IndexSet>().unwrap(), IndexSet::default());
        assert!(!IndexSet::default().any());
        let all: IndexSet = "all".parse().unwrap();
        assert!(all.time_buckets && all.group_counts && all.trigram == Some(Flavor::Fast) && all.inverted == Some(Flavor::Fast));
        let some: IndexSet = "time-buckets, inverted-ref".parse().unwrap();
        assert_eq!(some, IndexSet { time_buckets: true, inverted: Some(Flavor::Reference), ..Default::default() });
        assert!("bm25".parse::<IndexSet>().is_err());
        assert_eq!(all.to_string(), "time-buckets,group-counts,trigram,inverted");
        assert_eq!(some.to_string(), "time-buckets,inverted-ref");
        assert_eq!(IndexSet::default().to_string(), "none");
    }

    #[test]
    fn time_buckets_count_rows_per_minute() {
        let minute = TIME_BUCKET_BASE_NS;
        let json = time_buckets_json(&[5, minute - 1, minute, minute + 7, 3 * minute + 1, 2]);
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["base_ns"], minute);
        assert_eq!(v["nulls"], 0);
        assert_eq!(v["buckets"]["0"], 3);
        assert_eq!(v["buckets"][minute.to_string()], 2);
        assert_eq!(v["buckets"][(3 * minute).to_string()], 1);
        assert_eq!(v["buckets"].as_object().unwrap().len(), 3);
        assert!(json.starts_with(r#"{"base_ns":60000000000,"buckets":{"0":3,"#), "{json}");
    }

    #[test]
    fn hourly_counts_add_up_to_the_column() {
        let values = ["cart", "cart", "frontend", "cart", "checkout", "checkout", "cart"];
        // Two hours, the first one visited again at the end.
        let ts = [10, 20, HOUR_NS + 1, HOUR_NS + 2, HOUR_NS + 3, 2 * HOUR_NS - 1, 30, 40];
        let rows = || values.iter().map(|v| Some(*v)).chain([None]);
        let by_hour = count_values_by_hour(rows(), &ts, 1024).unwrap();
        assert_eq!(by_hour.len(), 2);
        assert_eq!(by_hour[&0], ColumnCounts { values: BTreeMap::from([("cart".to_string(), 3)]), nulls: 1 });
        assert_eq!(
            by_hour[&HOUR_NS].values,
            BTreeMap::from([("cart".to_string(), 1), ("checkout".to_string(), 2), ("frontend".to_string(), 1)])
        );
        assert_eq!(sum_hours(&by_hour), count_values(rows(), 1024).unwrap());
        // The cap is on the distinct values of the column, not of one hour.
        assert!(count_values_by_hour(rows(), &ts, 2).is_none());
        assert!(count_values_by_hour(rows(), &ts, 3).is_some());
        // And on their bytes, each value's once: two of half of them, over
        // hours that hold both, and a letter more.
        let half = ["a".repeat(GROUP_COUNT_BYTES / 2), "b".repeat(GROUP_COUNT_BYTES / 2)];
        let long = || (0..8).map(|row| Some(half[row % 2].as_str()));
        assert_eq!(count_values_by_hour(long(), &ts, 1024).map(|hours| sum_hours(&hours).values.into_values().collect()), Some(vec![4, 4]));
        assert!(count_values_by_hour(long().take(7).chain([Some("c")]), &ts, 1024).is_none());
        // Times before the epoch fall in the hour that ends at it.
        let before = count_values_by_hour([Some("a")].into_iter(), &[-1], 8).unwrap();
        assert_eq!(before.keys().copied().collect::<Vec<_>>(), vec![-HOUR_NS]);
    }

    #[test]
    fn group_counts_round_trip_and_respect_the_cap() {
        let values = ["cart", "cart", "frontend", "cart", "checkout", "checkout"];
        let counts = count_values(values.iter().map(|v| Some(*v)).chain([None]), 1024).unwrap();
        assert_eq!(counts.nulls, 1);
        assert_eq!(counts.values, BTreeMap::from([("cart".to_string(), 3), ("checkout".to_string(), 2), ("frontend".to_string(), 1)]));
        assert!(count_values(values.iter().map(|v| Some(*v)), 2).is_none());
        assert!(count_values(values.iter().map(|v| Some(*v)), 3).is_some());

        let columns = BTreeMap::from([("service_name".to_string(), counts.clone())]);
        let blob = encode_group_counts(&columns).unwrap().unwrap();
        // Decode by hand: base64, header, then the front-coded body.
        let raw = {
            let lookup = |c: u8| b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".iter().position(|&a| a == c).unwrap() as u32;
            let mut out = Vec::new();
            for chunk in blob.as_bytes().chunks(4) {
                let pad = chunk.iter().filter(|&&c| c == b'=').count();
                let n = chunk.iter().fold(0u32, |n, &c| (n << 6) | if c == b'=' { 0 } else { lookup(c) });
                out.extend_from_slice(&n.to_be_bytes()[1..4 - pad]);
            }
            out
        };
        assert_eq!(&raw[..5], b"LGCF\x01");
        let body = if raw[5] == 1 { zstd::decode_all(&raw[6..]).unwrap() } else { raw[6..].to_vec() };
        let mut pos = 0;
        assert_eq!(uvarint(&body, &mut pos), 1);
        let name_len = uvarint(&body, &mut pos) as usize;
        assert_eq!(&body[pos..pos + name_len], b"service_name");
        pos += name_len;
        assert_eq!(uvarint(&body, &mut pos), 1, "nulls");
        assert_eq!(uvarint(&body, &mut pos), 3, "values");
        let mut previous = Vec::new();
        let mut decoded = BTreeMap::new();
        for _ in 0..3 {
            let shared = uvarint(&body, &mut pos) as usize;
            let len = uvarint(&body, &mut pos) as usize;
            previous.truncate(shared);
            previous.extend_from_slice(&body[pos..pos + len]);
            pos += len;
            decoded.insert(String::from_utf8(previous.clone()).unwrap(), uvarint(&body, &mut pos));
        }
        assert_eq!(decoded, counts.values);
        assert_eq!(pos, body.len());
    }

    #[test]
    fn base64_matches_known_vectors() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foobar"), "Zm9vYmFy");
        assert_eq!(hex(&[0x00, 0xab, 0xff]), "00abff");
    }

    #[test]
    fn fast_trigrams_equal_the_reference() {
        for row_group_rows in [1 << 20, 4, 1] {
            let array = body(ROWS);
            let mut scratch = Scratch::default();
            let fast = trigram_blooms(Text::of(&array), &even(array.len(), row_group_rows), &mut scratch, &mut 0);
            let slow = reference::trigram_blooms(&array, &even(array.len(), row_group_rows));
            assert_eq!(fast.2, slow.2, "distinct trigrams");
            assert_eq!(fast.0, slow.0, "file bloom, groups of {row_group_rows}");
            assert_eq!(fast.1, slow.1, "row group blooms, groups of {row_group_rows}");
            assert_eq!(fast.1.len(), ROWS.len().div_ceil(row_group_rows));
        }
        // A second file through the same scratch must not see the first.
        let mut scratch = Scratch::default();
        trigram_blooms(Text::of(&body(ROWS)), &[ROWS.len()], &mut scratch, &mut 0);
        let again = trigram_blooms(Text::of(&body(&["xyz"])), &[1], &mut scratch, &mut 0);
        assert_eq!(again.2, 1);
    }

    #[test]
    fn bloom_holds_every_trigram_and_few_others() {
        let mut scratch = Scratch::default();
        let rows: Vec<String> = (0..2000).map(|i| format!("request {i} completed in {}ms for user-{}", i * 7 % 311, i % 97)).collect();
        let refs: Vec<&str> = rows.iter().map(String::as_str).collect();
        let (bloom, groups, distinct) = trigram_blooms(Text::of(&body(&refs)), &[refs.len()], &mut scratch, &mut 0);
        let bloom = bloom.unwrap();
        assert_eq!(groups, vec![bloom.clone()]);
        assert!(distinct > 500);
        for row in &rows {
            for w in row.to_ascii_lowercase().as_bytes().windows(3) {
                assert!(bloom.maybe_contains(w));
            }
        }
        let absent = (0..5000).filter(|i| bloom.maybe_contains(format!("Q{i:04}").as_bytes())).count();
        assert!(absent < 150, "{absent} of 5000 absent strings reported present");
        let bytes = bloom.to_bytes();
        assert_eq!(&bytes[..5], b"LKBF\x01");
        assert_eq!(bytes[5], 7, "seven probes at a 1% false-positive rate");
        let list = rowgroup_blooms_bytes(&groups);
        assert_eq!(&list[..5], b"LKBL\x01");
        assert_eq!(list[5..9], 1u32.to_le_bytes());
        assert_eq!(list[9..13], (bytes.len() as u32).to_le_bytes());
    }

    #[test]
    fn fast_inverted_index_equals_the_reference() {
        let long: String = (0..80).map(|i| format!("tok{i:03} ")).collect();
        let mut rows: Vec<&str> = ROWS.to_vec();
        rows.push(&long);
        let mut scratch = InvertedScratch::default();
        let fast = inverted_index(Text::of(&body(&rows)), false, &mut scratch);
        let slow = reference::inverted_index(rows.iter().copied());
        assert_eq!(fast.bytes, slow.bytes);
        assert_eq!((fast.terms, fast.postings), (slow.terms, slow.postings));

        let (n_rows, index) = decode_index(&fast.bytes);
        assert_eq!(n_rows, rows.len() as u64);
        assert_eq!(index["error"], vec![6, 7]);
        assert_eq!(index["status"], vec![0, 1]);
        assert_eq!(index["api"], vec![0, 1]);
        assert_eq!(index["ggg"], vec![8]);
        assert!(!index.contains_key("ok") && !index.contains_key("v1"), "short tokens are not indexed");
        assert!(index.contains_key("tok063") && !index.contains_key("tok064"), "only the first 64 tokens of a row");
        assert!(index.contains_key("caf") && !index.contains_key("na"), "non-ASCII characters split terms");
    }

    /// Rows from a small alphabet with every awkward thing in it: runs that
    /// end on and across word boundaries, terms of exactly 8 and 16 bytes and
    /// longer, uppercase, multi-byte characters, and empty rows.
    fn random_rows(seed: u64, count: usize) -> Vec<String> {
        const PIECES: &[&str] = &[
            "a", "B", "c", "D", "7", "0", "x", "Y", "z", "9", " ", " ", "-", "/", "=", ".", "é", "日", "ß", "_", ":",
            "abcdefgh", "ABCDEFGH12345678", "0123456789abcdefXYZ", "Error", "status",
        ];
        let mut state = seed;
        let mut next = move |below: usize| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) as usize % below
        };
        (0..count)
            .map(|_| {
                let pieces = match next(8) {
                    0 => 0,
                    1 => next(4),
                    2 => 200 + next(200),
                    _ => next(40),
                };
                (0..pieces).map(|_| PIECES[next(PIECES.len())]).collect()
            })
            .collect()
    }

    #[test]
    fn random_rows_match_the_reference() {
        for seed in 1..=6u64 {
            let rows = random_rows(seed, 700);
            let refs: Vec<&str> = rows.iter().map(String::as_str).collect();
            let array = body(&refs);
            // A slice, so the builders see offsets that do not start at zero.
            let array = array.slice(3, array.len() - 5);
            let strs = || (0..array.len()).map(|i| array.value(i));

            let mut scratch = InvertedScratch::default();
            for _ in 0..2 {
                let fast = inverted_index(Text::of(&array), false, &mut scratch);
                let slow = reference::inverted_index(strs());
                assert!(fast.bytes == slow.bytes, "inverted index differs, seed {seed}");
                assert_eq!((fast.terms, fast.postings), (slow.terms, slow.postings));
            }

            for row_group_rows in [1 << 20, 97] {
                let mut scratch = Scratch::default();
                let fast = trigram_blooms(Text::of(&array), &even(array.len(), row_group_rows), &mut scratch, &mut 0);
                let slow = reference::trigram_blooms(&array, &even(array.len(), row_group_rows));
                assert_eq!(fast.2, slow.2, "distinct trigrams, seed {seed}");
                assert!(fast.0 == slow.0 && fast.1 == slow.1, "trigram blooms differ, seed {seed}");
            }
        }
    }

    /// Read a segmented index back the way its directory says to: every term
    /// and the rows holding it, with rows counted from the start of the file.
    fn decode_seg2(blob: &[u8]) -> (u64, BTreeMap<String, Vec<u32>>) {
        assert_eq!(&blob[..5], b"KIDS\x02");
        let trailer = &blob[blob.len() - 25..];
        let dir_offset = u64::from_le_bytes(trailer[..8].try_into().unwrap()) as usize;
        let dir_len = u64::from_le_bytes(trailer[8..16].try_into().unwrap()) as usize;
        let dir_crc = u32::from_le_bytes(trailer[16..20].try_into().unwrap());
        assert_eq!((trailer[20], &trailer[21..]), (2, &b"KIDS"[..]));
        assert_eq!(dir_offset + dir_len + 25, blob.len());
        let dir = &blob[dir_offset..dir_offset + dir_len];
        assert_eq!(crc32fast::hash(dir), dir_crc);
        let mut pos = 0;
        let n_rows = uvarint(dir, &mut pos);
        let n_groups = uvarint(dir, &mut pos);
        let mut found: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        // The sections tile the blob from the header to the directory.
        let mut body_at = 5u64;
        let mut next_row = 0u64;
        for _ in 0..n_groups {
            let first_row = uvarint(dir, &mut pos);
            let rows = uvarint(dir, &mut pos);
            let dict_offset = uvarint(dir, &mut pos);
            let dict_len = uvarint(dir, &mut pos);
            let postings_offset = uvarint(dir, &mut pos);
            let postings_len = uvarint(dir, &mut pos);
            assert_eq!(first_row, next_row);
            assert_eq!(postings_offset, body_at);
            assert_eq!(dict_offset, postings_offset + postings_len);
            body_at = dict_offset + dict_len;
            next_row += rows;
            let (mut dict_at, mut span_at) = (0u64, 0u64);
            let mut previous_term = String::new();
            for _ in 0..uvarint(dir, &mut pos) {
                let first_len = uvarint(dir, &mut pos) as usize;
                let first_term = std::str::from_utf8(&dir[pos..pos + first_len]).unwrap().to_string();
                pos += first_len;
                let offset = uvarint(dir, &mut pos);
                let len = uvarint(dir, &mut pos);
                let raw_len = uvarint(dir, &mut pos) as usize;
                let span_offset = uvarint(dir, &mut pos);
                let span_len = uvarint(dir, &mut pos);
                let span_raw = uvarint(dir, &mut pos) as usize;
                let span_crc = u32::from_le_bytes(dir[pos..pos + 4].try_into().unwrap());
                let crc = u32::from_le_bytes(dir[pos + 4..pos + 8].try_into().unwrap());
                pos += 8;
                assert_eq!((offset, span_offset), (dict_at, span_at));
                dict_at += len;
                span_at += span_len;
                let stored = &blob[(dict_offset + offset) as usize..(dict_offset + offset + len) as usize];
                let block = zstd::bulk::decompress(stored, raw_len).unwrap();
                assert_eq!((block.len(), crc32fast::hash(&block)), (raw_len, crc));
                let stored = &blob[(postings_offset + span_offset) as usize..(postings_offset + span_offset + span_len) as usize];
                let span = zstd::bulk::decompress(stored, span_raw).unwrap();
                assert_eq!((span.len(), crc32fast::hash(&span)), (span_raw, span_crc));
                let (mut at, mut span_pos) = (0, 0);
                let mut term = String::new();
                for i in 0..uvarint(&block, &mut at) {
                    let shared = uvarint(&block, &mut at) as usize;
                    let rest = uvarint(&block, &mut at) as usize;
                    term.truncate(shared);
                    term.push_str(std::str::from_utf8(&block[at..at + rest]).unwrap());
                    at += rest;
                    let count = uvarint(&block, &mut at);
                    let bytes = uvarint(&block, &mut at) as usize;
                    if i == 0 {
                        assert_eq!(term, first_term);
                    }
                    assert!(term > previous_term, "terms ascend: {previous_term:?} then {term:?}");
                    previous_term.clone_from(&term);
                    let end = span_pos + bytes;
                    let mut row = first_row as u32;
                    let rows_of = found.entry(term.clone()).or_default();
                    for n in 0..count {
                        let delta = uvarint(&span, &mut span_pos) as u32;
                        assert!(n == 0 || delta > 0);
                        row += delta;
                        assert!(u64::from(row) < first_row + rows);
                        rows_of.push(row);
                    }
                    assert_eq!(span_pos, end);
                }
                assert_eq!((at, span_pos), (block.len(), span.len()));
            }
            assert_eq!((dict_at, span_at), (dict_len, postings_len));
        }
        assert_eq!((pos, next_row, body_at), (dir.len(), n_rows, dir_offset as u64));
        (n_rows, found)
    }

    /// Rows with more terms than siglake 0.5's index keeps for a row, among them
    /// long terms, mixed case, and a term other rows have early on.
    fn add_long_rows(rows: &mut Vec<String>, seed: u64) {
        for (at, terms) in [(5usize, 64usize), (17, 65), (300, 200), (301, 131), (640, 400)] {
            let row: String = (0..terms)
                .map(|i| match i % 7 {
                    3 => format!("Long{seed}Term{at}Number{i:04}xyz="),
                    5 => "Common ".to_string(),
                    _ => format!("r{at}s{seed}t{i} "),
                })
                .collect();
            rows.insert(at, row);
        }
    }

    #[test]
    fn segmented_index_holds_every_term() {
        for seed in 1..=4u64 {
            let mut rows = random_rows(seed, 900);
            add_long_rows(&mut rows, seed);
            let refs: Vec<&str> = rows.iter().map(String::as_str).collect();
            let array = body(&refs);
            let array = array.slice(2, array.len() - 3);
            let strs: Vec<&str> = (0..array.len()).map(|i| array.value(i)).collect();
            let mut expected: BTreeMap<String, Vec<u32>> = BTreeMap::new();
            for (row, raw) in strs.iter().enumerate() {
                let mut terms = reference::all_terms(raw);
                terms.sort();
                terms.dedup();
                for term in terms {
                    expected.entry(term).or_default().push(row as u32);
                }
            }
            assert!(strs.iter().any(|raw| reference::all_terms(raw).len() > MAX_TOKENS_PER_ROW), "a row past the old limit");
            for group_rows in [1 << 20, 97, 1] {
                let blob = seg2_index(&array, group_rows).unwrap();
                let (n_rows, found) = decode_seg2(&blob);
                assert_eq!(n_rows as usize, array.len());
                assert!(found == expected, "terms or rows differ, seed {seed}, groups of {group_rows}");
                assert!(blob == reference::seg2_index(&strs, group_rows), "bytes differ from siglake 0.5's writer, seed {seed}, groups of {group_rows}");
            }
        }
        // Many terms, so that the dictionary takes several blocks.
        let rows: Vec<String> = (0..3000).map(|i| format!("id{i:05}x{} shared term{}", i * 7919 % 10007, i % 13)).collect();
        let refs: Vec<&str> = rows.iter().map(String::as_str).collect();
        let array = body(&refs);
        let blob = seg2_index(&array, 1 << 20).unwrap();
        let (_, found) = decode_seg2(&blob);
        assert_eq!(found["shared"].len(), 3000);
        assert_eq!(found[&format!("id02999x{}", 2999 * 7919 % 10007)], [2999]);
        assert!(found.len() > 3000, "several dictionary blocks");
        assert!(blob == reference::seg2_index(&refs, 1 << 20));
        // No rows, and rows with no terms.
        let (n_rows, found) = decode_seg2(&seg2_index(&body(&[]), 8).unwrap());
        assert_eq!((n_rows, found.len()), (0, 0));
        let (n_rows, found) = decode_seg2(&seg2_index(&body(&["-- ..", "", "ab"]), 2).unwrap());
        assert_eq!((n_rows, found.len()), (3, 0));
    }

    #[test]
    fn term_bloom_covers_every_term_of_every_row() {
        for seed in 1..=4u64 {
            let mut rows = random_rows(seed, 900);
            add_long_rows(&mut rows, seed);
            let refs: Vec<&str> = rows.iter().map(String::as_str).collect();
            let array = body(&refs);
            let array = array.slice(1, array.len() - 2);
            let mut terms: Vec<String> = (0..array.len()).flat_map(|i| reference::all_terms(array.value(i))).collect();
            terms.sort();
            terms.dedup();
            let mut expected = TokenBloom::with_capacity(terms.len(), TERM_BLOOM_FPP);
            for term in &terms {
                expected.insert(term.as_bytes());
            }
            let mut s = InvertedScratch::default();
            // From a table of every term.
            read_terms(Text::of(&array), 0..array.len(), false, false, false, &mut s);
            assert_eq!(s.terms, terms.len());
            assert!(term_bloom(&s) == Some(expected.clone()), "seed {seed}");
            // From the table siglake 0.5's index is built from, which stops at a
            // row's 64th term: the rest must be in the bloom all the same.
            let capped = inverted_index(Text::of(&array), true, &mut s);
            assert!((capped.terms as usize) < terms.len(), "some terms are past a row's 64th");
            assert!(term_bloom(&s) == Some(expected.clone()), "seed {seed}, capped");
            for term in &terms {
                assert!(expected.maybe_contains(term.as_bytes()));
            }
        }
        assert!(term_bloom(&InvertedScratch::default()).is_none());
    }

    #[test]
    fn index_sets_parse() {
        let next: IndexSet = "next".parse().unwrap();
        assert!(next.time_buckets && next.group_counts && next.term_bloom && next.seg2 && next.trigram.is_none() && next.inverted.is_none());
        assert_eq!(next.to_string(), "time-buckets,group-counts,term-bloom,seg2");
        assert_eq!("all".parse::<IndexSet>().unwrap().to_string(), "time-buckets,group-counts,trigram,inverted");
        assert!("inverted,seg2".parse::<IndexSet>().is_err());
        // The values of columns are terms of siglake's own layout.
        let fields: IndexSet = "seg3,positions,fields".parse().unwrap();
        assert!(fields.seg3 && fields.positions && fields.fields);
        assert_eq!(fields.to_string().parse::<IndexSet>().unwrap(), fields);
        assert!("seg2,fields".parse::<IndexSet>().is_err() && "fields".parse::<IndexSet>().is_err());
        // Words of any script: what a server is asked for always has them
        // where it has words, and a table's own list says so or does not.
        assert!(!fields.any_script && "seg2,any-script".parse::<IndexSet>().is_err());
        let asked = IndexSet::asked("seg3,positions,fields").unwrap();
        assert!(asked.any_script && asked.to_string() == "seg3,positions,fields,any-script");
        assert_eq!(asked.to_string().parse::<IndexSet>().unwrap(), asked);
        assert!(!IndexSet::asked("time-buckets,seg2").unwrap().any_script && !IndexSet::asked("none").unwrap().any_script);
        assert_eq!((tokenizer_name(true, true), tokenizer_name(false, true), tokenizer_name(true, false), tokenizer_name(false, false)), ("any-script-words", "any-script", "words", "default"));
    }

    /// The words of `text` as Rust's own functions over characters say them.
    fn naive_words(text: &str, min_len: usize) -> Vec<String> {
        text.split(|c: char| !c.is_alphanumeric()).map(|word| word.chars().flat_map(char::to_lowercase).collect::<String>()).filter(|word| !word.is_empty() && word.len() >= min_len).collect()
    }

    /// [`any_script_words`] as it is defined, a character at a time by
    /// Rust's own tables and with no table of its own.
    fn words_plainly(text: &[u8]) -> Vec<Vec<u8>> {
        let (mut words, mut word, mut at) = (Vec::new(), Vec::new(), 0);
        while at < text.len() {
            let len = match text[at] {
                0..=0x7f => 1,
                0xc2..=0xdf => 2,
                0xe0..=0xef => 3,
                0xf0..=0xf4 => 4,
                _ => 0,
            };
            let c = text.get(at..at + len).and_then(|bytes| std::str::from_utf8(bytes).ok()).and_then(|s| s.chars().next());
            match c {
                Some(c) if c.is_alphanumeric() => word.extend(c.to_lowercase().collect::<String>().bytes()),
                _ if !word.is_empty() => words.push(std::mem::take(&mut word)),
                _ => {}
            }
            at += if c.is_some() { len } else { 1 };
        }
        if !word.is_empty() {
            words.push(word);
        }
        words
    }

    /// The table a character is looked up in says of every character what
    /// Rust says of it, and of every string of bytes that is not UTF-8.
    #[test]
    fn every_character_is_of_a_word_or_not_as_rust_has_it() {
        fn words(text: &[u8]) -> Vec<Vec<u8>> {
            let (mut lower, mut found) = (Vec::new(), Vec::new());
            any_script_words(text, &mut lower, |word| found.push(word.to_vec()));
            found
        }
        // Every character there is: by itself between two letters, where a
        // letter joins them and anything else parts them.
        let (mut letters, mut slowly) = (0u32, Vec::new());
        for c in (0..=0x10_ffffu32).filter_map(char::from_u32) {
            let text = format!("a{c}B {c}{c}");
            assert_eq!(words(text.as_bytes()), words_plainly(text.as_bytes()), "U+{:04X}", c as u32);
            letters += u32::from(c.is_alphanumeric());
            if (c as u32) < 0x1_0000 && lowered_table()[c as usize] == SLOWLY {
                slowly.push(c);
            }
        }
        assert!(letters > 140_000, "{letters}");
        assert_eq!(slowly, ['\u{130}']);
        // Every two bytes, and three and four that begin as a character of
        // three or four does: most of them are not UTF-8.
        for first in 0..=0xffu8 {
            for second in 0..=0xffu8 {
                let two = [b'x', first, second, b'y'];
                assert_eq!(words(&two), words_plainly(&two), "{two:x?}");
                if first >= 0xe0 {
                    for third in [0x00, 0x41, 0x7f, 0x80, 0x9f, 0xa0, 0xbf, 0xc0, 0xff] {
                        for end in [&[][..], &[0x80][..], &[0xbf, b'z'][..], &[b'z'][..]] {
                            let more = [&[b'x', first, second, third][..], end].concat();
                            assert_eq!(words(&more), words_plainly(&more), "{more:x?}");
                        }
                    }
                }
            }
        }
        // Text that ends in the middle of a character.
        for cut in ["é", "日", "𝔘"] {
            for len in 1..cut.len() {
                let text = [&b"ab"[..], &cut.as_bytes()[..len]].concat();
                assert_eq!(words(&text), words_plainly(&text), "{text:x?}");
            }
        }
    }

    #[test]
    fn words_of_any_script_are_found_and_lowercased() {
        fn words(text: &[u8]) -> Vec<String> {
            let (mut lower, mut found) = (b"left over".to_vec(), Vec::new());
            any_script_words(text, &mut lower, |word| found.push(String::from_utf8(word.to_vec()).unwrap()));
            assert!(lower.is_empty());
            found
        }
        let mixed = "Écoute: Straße-ΑΒΓ, Привет МИР! 日本語のログ x9";
        assert_eq!(words(mixed.as_bytes()), ["écoute", "straße", "αβγ", "привет", "мир", "日本語のログ", "x9"]);
        // A sign that is a letter joins what it stands between, and one that is none parts it.
        assert_eq!(words("duration: 194.44µs ⨯ {code:14}".as_bytes()), ["duration", "194", "44µs", "code", "14"]);
        // Digits of another script; a letter whose lowercase is two
        // characters, and one whose lowercase is ASCII; each character
        // lowercased on its own, so a last sigma is as any other.
        assert_eq!(words("٣٤ İstanbul \u{212a}elvin ΟΔΟΣ".as_bytes()), ["٣٤", "i\u{307}stanbul", "kelvin", "οδοσ"]);
        // What is not UTF-8 stands between words.
        assert_eq!(words(b"ab\xffcd \xe6\x97 ef\xc3"), ["ab", "cd", "ef"]);
        assert_eq!(words(b""), [] as [&str; 0]);
        assert_eq!(words("⨯ — …".as_bytes()), [] as [&str; 0]);
        for text in [mixed, "duration: 194.44µs ⨯ {code:14}", "٣٤ İstanbul \u{212a}elvin ΟΔΟΣ", "Ünïcödé", "a", "é", "-é-", "x\u{301}y"] {
            assert_eq!(words(text.as_bytes()), naive_words(text, 1), "{text}");
        }
        for seed in 1..=4u64 {
            for row in random_rows(seed, 400) {
                assert_eq!(words(row.as_bytes()), naive_words(&row, 1));
            }
        }
        assert_eq!(pack_lowered(b"ab1"), pack_term(b"Ab1", 0, 3));
        assert_eq!(pack_lowered("44µs".as_bytes()), [u64::from_le_bytes(*b"44\xc2\xb5s\0\0\0"), 0]);
    }

    #[test]
    fn a_row_that_is_not_ascii_gives_its_words_in_two_parts() {
        // The finder's own terms of the ASCII a row begins with, then the
        // words of the rest: together, what the whole row has.
        fn found(text: &str, mut finder: RowTerms) -> (Vec<String>, bool) {
            let data = text.as_bytes();
            let min_len = finder.min_len;
            let mut all = Vec::new();
            finder.begin(0);
            loop {
                let n = finder.more(data, data.len());
                all.extend((0..n).map(|i| text[finder.starts[i] as usize..(finder.starts[i] + finder.lens[i]) as usize].to_ascii_lowercase()));
                if finder.wide {
                    let mut lower = Vec::new();
                    any_script_words(&data[finder.rest()..], &mut lower, |word| {
                        if word.len() >= min_len {
                            all.push(String::from_utf8(word.to_vec()).unwrap());
                        }
                    });
                    return (all, true);
                }
                if !finder.unfinished(data.len()) {
                    return (all, false);
                }
            }
        }
        let check = |text: &str| {
            let wide = !text.is_ascii();
            assert_eq!(found(text, RowTerms::words().any_script(true)), (naive_words(text, 1), wide), "{text}");
            assert_eq!(found(text, RowTerms::default().any_script(true)), (naive_words(text, MIN_TOKEN_LEN), wide), "{text}");
            // A finder of ASCII words never stops short.
            assert!(!found(text, RowTerms::words()).1 && !found(text, RowTerms::default()).1);
        };
        for text in ["", "é", "éa", "aé", "ab cd", "duration: 194.44µs", "Привет МИР abc", "abc Привет", "a-é-b", "x9 日本語のログ x9"] {
            check(text);
        }
        // Where the text stops being ASCII: in a word that began blocks
        // before, at a block's edge, after a word that ends there, far on.
        for before in (0..40).chain(236..262).chain(480..512) {
            for (head, tail) in [("a", "é b c"), ("ab ", "Éa1 b"), ("- ", "日本 x"), ("w", "µs tail99")] {
                check(&format!("{}{tail}", head.repeat(before)));
                check(&format!("{}{} {tail}", "lead ".repeat(3), head.repeat(before)));
            }
        }
        // More terms than a batch holds before the text that is not ASCII.
        let long: String = (0..300).map(|i| format!("w{i:04}x ")).collect();
        check(&format!("{long}Ünïcödé {long}"));
        for seed in 1..=6u64 {
            for row in random_rows(seed, 600) {
                check(&row);
            }
        }
    }

    #[test]
    fn an_index_of_ascii_text_is_the_same_whichever_words_it_is_told_to_find() {
        for seed in 1..=3u64 {
            let mut rows: Vec<String> = random_rows(seed, 900).into_iter().map(|row| row.replace(|c: char| !c.is_ascii(), "-")).collect();
            add_long_rows(&mut rows, seed);
            let array = StringArray::from(rows);
            for group_rows in [1 << 20, 97] {
                let any = segmented_index(&array, group_rows, Seg2Writer::new_v3(1024).unwrap(), InvertedScratch::of_any_script()).unwrap();
                let ascii = segmented_index(&array, group_rows, Seg2Writer::new_v3(1024).unwrap(), InvertedScratch::default()).unwrap();
                assert!(any == ascii, "seed {seed}, groups of {group_rows}");
            }
        }
    }

    #[test]
    fn terms_are_found_wherever_they_fall() {
        fn terms(text: &str, a: usize, b: usize) -> Vec<&str> {
            let mut finder = RowTerms::default();
            let n = finder.find(text.as_bytes(), a, b);
            (0..n).map(|i| &text[finder.starts[i] as usize..(finder.starts[i] + finder.lens[i]) as usize]).collect()
        }
        let text = "abcdefgh ijklmnopqrstuvwx-12 é7Z9 a b c d e f g h i j kkk";
        assert_eq!(terms(text, 0, text.len()), ["abcdefgh", "ijklmnopqrstuvwx", "7Z9", "kkk"]);
        // The row ends inside a word and inside a run; what follows is not its text.
        assert_eq!(terms(text, 2, 12), ["cdefgh", "ijk"]);
        assert_eq!(terms(text, 8, 9), [] as [&str; 0]);
        assert_eq!(terms(text, 0, 8), ["abcdefgh"]);
        assert_eq!(terms(text, 9, 25), ["ijklmnopqrstuvwx"]);
        assert_eq!(terms(text, 5, 5), [] as [&str; 0]);

        // Rows longer than one block, with runs across the block's edge, and
        // more terms than are kept.
        let long: String = (0..300).map(|i| format!("w{i:04}x ")).collect();
        let found = terms(&long, 3, long.len());
        assert_eq!(found.len(), MAX_TOKENS_PER_ROW);
        assert_eq!(found[0], "00x");
        assert_eq!(found[63], "w0063x");
        let sparse = format!("{}tail99", "- ".repeat(700));
        assert_eq!(terms(&sparse, 0, sparse.len()), ["tail99"]);
        // Batch by batch, a row gives up every term it has.
        let mut finder = RowTerms::default();
        let mut all = Vec::new();
        finder.begin(3);
        loop {
            let n = finder.more(long.as_bytes(), long.len());
            assert!(n <= TERM_ROOM);
            all.extend((0..n).map(|i| &long[finder.starts[i] as usize..(finder.starts[i] + finder.lens[i]) as usize]));
            if !finder.unfinished(long.len()) {
                break;
            }
        }
        assert_eq!(all, reference::all_terms(&long[3..]));
        assert_eq!(all.len(), 300);

        assert_eq!(pack_term(b"Ab1", 0, 3), [u64::from_le_bytes(*b"ab1\0\0\0\0\0"), 0]);
        assert_eq!(pack_term(b"ABCDEFGH", 0, 8), [u64::from_le_bytes(*b"abcdefgh"), 0]);
        assert_eq!(pack_term(b"ABCDEFGHIJ--", 0, 10), [u64::from_le_bytes(*b"abcdefgh"), u64::from_le_bytes(*b"ij\0\0\0\0\0\0")]);
        for value in [0u32, 1, 127, 128, 16_383, 16_384, 2_097_151, 2_097_152, 268_435_455, 268_435_456, u32::MAX] {
            let mut bytes = Vec::new();
            put_uvarint(&mut bytes, u64::from(value));
            assert_eq!(varint_len(value) as usize, bytes.len(), "{value}");
        }
    }

    /// What is put by on a file system in memory is counted for as long as
    /// it is there, and what is put by on a disk is not.
    #[test]
    fn what_is_put_by_in_memory_is_counted_while_it_is_there() {
        use std::io::{Read, Seek, Write};
        use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
        static ALL: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!("siglake-put-by-{}", uuid::Uuid::now_v7().simple()));
        let mut files = [scratch_file(&dir).unwrap(), scratch_file(&dir).unwrap()];
        for file in &mut files {
            assert_eq!(file.counted.is_some(), crate::merge::in_memory(&dir));
            file.counted = Some(&ALL);
            file.write_all(&[7; 10_000]).unwrap();
        }
        assert_eq!(ALL.load(Relaxed), 20_000);
        let [mut one, two] = files;
        drop(two);
        let mut back = Vec::new();
        one.rewind().unwrap();
        one.read_to_end(&mut back).unwrap();
        assert_eq!((back, ALL.load(Relaxed)), (vec![7; 10_000], 10_000));
        drop(one);
        assert_eq!(ALL.load(Relaxed), 0);
        // Where there is such a file system for certain.
        let shared = std::path::Path::new("/dev/shm");
        assert!(!crate::merge::in_memory(shared) || scratch_file(shared).unwrap().counted.is_some());
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn scratch_is_clean_between_files() {
        let mut scratch = InvertedScratch::default();
        inverted_index(Text::of(&body(ROWS)), false, &mut scratch);
        let second = inverted_index(Text::of(&body(&["alpha beta", "beta"])), false, &mut scratch);
        let (_, index) = decode_index(&second.bytes);
        assert_eq!(index, BTreeMap::from([("alpha".to_string(), vec![0]), ("beta".to_string(), vec![0, 1])]));
    }

    #[test]
    fn a_commits_index_files_become_one_puffin_file() {
        let first = puffin_file(INVERTED_INDEX_BLOB_TYPE, 6, b"the first index", Some(3), &[("column", "raw".to_string())]).unwrap();
        let second = puffin_file(SEG2_BLOB_TYPE, 6, b"the second index, stored as it is", None, &[("column", "raw".to_string()), ("format", "seg2".to_string())]).unwrap();
        let all = statistics_puffin(77, 9, [("s3://b/t/data/a.parquet", &first[..], 500), ("s3://b/t/data/b.parquet", &second[..], 600)].into_iter()).unwrap();

        // Each blob is found again by its data file, and holds the bytes the
        // worker stored.
        let file = &all.file;
        assert_eq!((&file[..4], &file[file.len() - 4..]), (&b"PFA1"[..], &b"PFA1"[..]));
        let footer_len = u32::from_le_bytes(file[file.len() - 12..file.len() - 8].try_into().unwrap()) as usize;
        assert_eq!(all.footer_bytes, footer_len + 16);
        assert_eq!(&file[file.len() - all.footer_bytes..][..4], b"PFA1");
        let footer: serde_json::Value = serde_json::from_slice(&file[file.len() - 12 - footer_len..file.len() - 12]).unwrap();
        let listed = footer["blobs"].as_array().unwrap();
        assert_eq!(listed.len(), 2);
        for (blob, sidecar) in listed.iter().zip([&first, &second]) {
            let (offset, length) = (blob["offset"].as_u64().unwrap() as usize, blob["length"].as_u64().unwrap() as usize);
            assert_eq!(&file[offset..offset + length], puffin_blob(sidecar).unwrap().1);
            assert_eq!((blob["snapshot-id"].as_i64(), blob["sequence-number"].as_i64()), (Some(77), Some(9)));
        }
        assert_eq!(zstd::bulk::decompress(&file[4..4 + listed[0]["length"].as_u64().unwrap() as usize], 100).unwrap(), b"the first index");
        assert_eq!(listed[0]["compression-codec"], "zstd");
        assert!(listed[1].get("compression-codec").is_none());

        // What siglake 0.5's reader matches on.
        let v1 = &all.blobs[0]["properties"];
        assert_eq!(v1["data_file"], "s3://b/t/data/a.parquet");
        assert_eq!(v1["column"], "raw");
        assert_eq!(v1["tokenizer"], "default");
        assert_eq!(v1["row_group_size"], "500");
        assert_eq!(v1["format"], "v1");
        let seg2 = &all.blobs[1]["properties"];
        assert_eq!(seg2["data_file"], "s3://b/t/data/b.parquet");
        assert_eq!(seg2["format"], "seg2");
        assert!(seg2.get("row_group_size").is_none());
        assert!(all.blobs[0].get("offset").is_none());
    }

    #[test]
    fn puffin_file_has_a_readable_footer() {
        let payload = vec![7u8; 10_000];
        let file = puffin_file(INVERTED_INDEX_BLOB_TYPE, 10, &payload, Some(3), &[("rows", "3".to_string())]).unwrap();
        assert_eq!(&file[..4], b"PFA1");
        assert_eq!(&file[file.len() - 4..], b"PFA1");
        let footer_len = u32::from_le_bytes(file[file.len() - 12..file.len() - 8].try_into().unwrap()) as usize;
        let footer_start = file.len() - 12 - footer_len;
        assert_eq!(&file[footer_start - 4..footer_start], b"PFA1");
        let footer: serde_json::Value = serde_json::from_slice(&file[footer_start..footer_start + footer_len]).unwrap();
        let blob = &footer["blobs"][0];
        assert_eq!(blob["type"], INVERTED_INDEX_BLOB_TYPE);
        assert_eq!(blob["compression-codec"], "zstd");
        assert_eq!(blob["properties"]["rows"], "3");
        let (offset, length) = (blob["offset"].as_u64().unwrap() as usize, blob["length"].as_u64().unwrap() as usize);
        assert_eq!(offset + length + 4, footer_start);
        assert_eq!(zstd::decode_all(&file[offset..offset + length]).unwrap(), payload);
    }

    /// A directory of long first terms is made in a buffer of its size.
    #[test]
    fn a_directory_of_long_terms_is_held_once() {
        const ROWS: u32 = 3000;
        for letters in [1, 900, 20_000] {
            let mut builder = Seg3Builder::new(ROWS, true).unwrap();
            for row in 0..ROWS {
                let (term, mut rows) = (format!("{row:05}{}", "x".repeat(letters)), Vec::new());
                put_uvarint(&mut rows, u64::from(row));
                builder.term(term.as_bytes(), 1, &rows, Some(Positions::Raw(&[1]))).unwrap();
            }
            builder.writer.push_built(builder.group).unwrap();
            let most = builder.writer.tail_most();
            let tail = builder.writer.tail(0);
            assert!(tail.len() <= most && tail.capacity() == most, "{} bytes in a buffer of {}, {most} asked for", tail.len(), tail.capacity());
            assert!(letters < 900 || most < tail.len() * 5 / 4, "{} bytes in a buffer of {most}", tail.len());
        }
    }

    /// The one row group of a merged file holds the dictionary blocks of
    /// all its terms, and past 4 GiB of them a block's place no longer fits
    /// 32 bits. Here a group's dictionary section is begun past 4 GiB with
    /// nothing held of what lies before, so that every block is placed
    /// where the blocks of such a file are: the directory says those places,
    /// and what reads a directory (whole, as a reader keeps it, and by its
    /// first level) finds each block there, with its terms and their rows.
    #[test]
    fn a_dictionary_block_past_four_gigabytes_lies_where_its_directory_says() {
        use crate::seg2::{Directory, Held, Place, PositionsPlace, Terms, Trailer, RUN_BLOCKS, TRAILER_LEN};
        const BEFORE: u64 = (1 << 32) + 77;
        const ROWS: u32 = 6_000;
        let mut writer = Seg2Writer::new_v4(256).unwrap();
        let sections = [Spool::Held(Vec::new()), Spool::Begun { before: BEFORE, held: Vec::new() }, Spool::Held(Vec::new()), Spool::Held(Vec::new())];
        let mut group = Seg3Group::spooled(ROWS, 256, true, sections);
        // A word in every row and one in every tenth, whose rows and
        // positions are stored on their own, before and after the
        // dictionary; and a word of each row's own, which share their
        // blocks' rows and positions.
        let mut wanted: Vec<(Vec<u8>, Vec<u32>)> = vec![(b"all".to_vec(), (0..ROWS).collect()), (b"tenth".to_vec(), (0..ROWS).step_by(10).collect())];
        let differences = |rows: &[u32]| {
            let (mut out, mut last) = (Vec::new(), 0u32);
            for &row in rows {
                put_uvarint(&mut out, u64::from(row - last));
                last = row;
            }
            out
        };
        // A row's one occurrence of a word, the first in it: a byte.
        let stands = |rows: usize| vec![1u8; rows];
        for (term, rows) in &wanted {
            group.term(&mut writer.zstd, term, rows.len() as u32, &differences(rows), Some(Positions::Raw(&stands(rows.len())))).unwrap();
        }
        for row in 0..ROWS {
            let term = format!("word{row:05}").into_bytes();
            group.term(&mut writer.zstd, &term, 1, &differences(&[row]), Some(Positions::Raw(&stands(1)))).unwrap();
            wanted.push((term, vec![row]));
        }
        group.close_block(&mut writer.zstd).unwrap();
        let n_blocks = group.blocks.len();
        assert!(n_blocks > 3 * RUN_BLOCKS && n_blocks % RUN_BLOCKS != 0, "{n_blocks} blocks");
        // Every block's place is past what 32 bits hold, the first where
        // the section was begun and each where the last one's rows end.
        assert_eq!(group.blocks[0].offset, BEFORE);
        for pair in group.blocks.windows(2) {
            assert_eq!(pair[1].offset, pair[0].postings_offset + u64::from(pair[0].postings_len));
            assert_eq!(pair[0].postings_offset, pair[0].offset + u64::from(pair[0].len));
        }
        assert!(group.large.len() > 0 && group.large_positions.len() > 0 && group.position_frames.len() > 0);

        // The index as it would lie in its file, without the 4 GiB that are
        // not held: they are missing at `hole`, where the dictionary begins.
        let mut out = std::mem::take(&mut writer.out);
        let (hole, dictionary) = (out.len() as u64 + group.large.len(), group.frames.len());
        let end = writer.place(group, out.len() as u64, &mut out).unwrap();
        assert_eq!(end, out.len() as u64 + BEFORE);
        let held = |range: std::ops::Range<u64>| -> &[u8] {
            assert!(range.end <= hole || range.start >= hole + BEFORE, "{range:?} is read where nothing is held");
            let less = if range.start >= hole { BEFORE } else { 0 };
            &out[(range.start - less) as usize..(range.end - less) as usize]
        };
        let most = writer.tail_most();
        let tail = writer.tail(end);
        assert!(tail.len() <= most && tail.capacity() == most);
        let trailer = Trailer::parse(&tail).unwrap();
        let dir = &tail[..tail.len() - TRAILER_LEN];
        assert_eq!((trailer.dir_offset, trailer.dir_len), (end, dir.len() as u64));

        // The directory whole: every block is read from where it says, and
        // the terms are the terms that went in, each with its rows.
        let directory = Directory::parse(dir, &trailer).unwrap();
        let [of_group] = directory.groups.as_slice() else { panic!("{} groups", directory.groups.len()) };
        assert_eq!(of_group.blocks.len(), n_blocks);
        let mut read: Vec<(Vec<u8>, Vec<u32>)> = Vec::new();
        for block in &of_group.blocks {
            assert!(block.dict.offset >= hole + BEFORE && block.postings.offset > block.dict.offset && block.positions.offset > block.postings.offset);
            let shared = block.postings.open(held(block.postings.range())).unwrap();
            let shared_positions = block.positions.open(held(block.positions.range())).unwrap();
            let mut terms = Terms::new(block.dict.open(held(block.dict.range())).unwrap(), directory.version, of_group, block).unwrap();
            while let Some(entry) = terms.next().unwrap() {
                let mut rows = Vec::new();
                match &entry.place {
                    Place::Shared(_) => entry.for_each_row(of_group, &shared, |row| rows.push(row)).unwrap(),
                    // Stored on their own, before the dictionary.
                    Place::Own { range, .. } => {
                        assert!(range.end <= hole);
                        entry.for_each_row(of_group, held(range.clone()), |row| rows.push(row)).unwrap();
                    }
                }
                let positions = match entry.positions.as_ref().unwrap() {
                    PositionsPlace::Shared(range) => shared_positions[range.clone()].to_vec(),
                    // Stored on their own, after the dictionary.
                    PositionsPlace::Own { range, raw_len, .. } => {
                        assert!(range.start >= hole + BEFORE);
                        crate::seg2::unzstd(held(range.clone()), *raw_len as usize).unwrap()
                    }
                };
                assert_eq!(positions, stands(rows.len()), "{}", String::from_utf8_lossy(terms.term()));
                read.push((terms.term().to_vec(), rows));
            }
        }
        assert!(read == wanted, "{} terms read of {}", read.len(), wanted.len());
        // The two it lists as stored on their own are where their blocks say.
        let listed = of_group.own.as_ref().unwrap();
        assert_eq!(listed.iter().map(|own| &*own.term).collect::<Vec<_>>(), [&b"all"[..], b"tenth"]);
        for own in listed {
            let Some(PositionsPlace::Own { range, raw_len, .. }) = &own.entry.positions else { panic!("positions that are not on their own") };
            assert!(range.start >= hole + BEFORE);
            assert_eq!(crate::seg2::unzstd(held(range.clone()), *raw_len as usize).unwrap(), stands(own.entry.rows as usize));
        }

        // As a reader keeps it: the same blocks at the same places.
        let kept = Held::parse(dir, &trailer).unwrap();
        for (b, block) in of_group.blocks.iter().enumerate() {
            let of_kept = kept.groups[0].block(b);
            assert_eq!((of_kept.dict, of_kept.postings, of_kept.positions), (block.dict, block.postings, block.positions), "block {b}");
            assert_eq!(kept.groups[0].first_term(b), Some(&*block.first_term));
        }
        // By its first level: each run of blocks begins where its first
        // block lies and ends where the next begins, the last where the
        // dictionary ends; and the run's entries, read from the directory
        // where the first level says they are, give its blocks.
        let first = Held::parse_first(dir, &trailer).unwrap().expect("a first level");
        let dictionary_ends = hole + dictionary;
        let runs = n_blocks.div_ceil(RUN_BLOCKS);
        assert_eq!(first.groups[0].n_blocks(), n_blocks);
        for m in 0..runs {
            let (entries, frames) = first.groups[0].run_places(m);
            let next = of_group.blocks.get((m + 1) * RUN_BLOCKS).map_or(dictionary_ends, |block| block.dict.offset);
            assert_eq!(frames, of_group.blocks[m * RUN_BLOCKS].dict.offset..next, "run {m}");
            let entries = &dir[(entries.start - trailer.dir_offset) as usize..(entries.end - trailer.dir_offset) as usize];
            let with = first.groups[0].with_runs([(m, entries)]).unwrap();
            for b in with.run_blocks(m) {
                let (of_run, block) = (with.block(b), &of_group.blocks[b]);
                assert_eq!((of_run.dict, of_run.postings, of_run.positions), (block.dict, block.postings, block.positions), "block {b} of run {m}");
            }
        }
    }

    /// A row's value under a key is the one its first entry gives, however
    /// many entries it has: found in no time, where each was set beside every
    /// one before it. A resource's, a scope's and a record's, as text and as
    /// numbers, with what a resource says kept once and written in each row;
    /// and those of one row are none of the next.
    #[test]
    fn the_first_under_each_of_many_keys_is_found_in_no_time() {
        use crate::room::tests::{attribute, message, saying, text};
        const KEYS: usize = 150_000;
        let entries = |field: u32| -> Vec<u8> {
            let entry = |key: usize, value: &[u8]| message(&[(field, &attribute(format!("k{key}").as_bytes(), value))]);
            let first = (0..KEYS).flat_map(|key| [entry(key, &text(b"first")), entry(key, &[3 << 3, 7])].concat());
            first.chain((0..KEYS).step_by(1_000).flat_map(|key| [entry(key, &text(b"again")), entry(key, &[3 << 3, 8])].concat())).collect()
        };
        let body = saying(Shape::Otel, &[&[], &message(&[(1, &entries(1))]), &message(&[(1, &entries(3))]), &[]], 2, &entries(6));
        let began = std::time::Instant::now();
        for once in [false, true] {
            let mut rows = crate::otlp::Rows::new(Shape::Otel);
            if once {
                rows.note_sources();
            }
            rows.decode(&body);
            let (batch, maps) = (rows.finish().0, Attributes::All.maps(Shape::Otel));
            let (mut keys, mut counts) = (KeysBuilder::with_capacity(0), AttributeCounts::default());
            let mut terms = attribute_terms(&attribute_maps(&batch, maps).unwrap(), 0..2, 1, &mut keys, &mut counts).unwrap();
            typed_attribute_terms(&typed_attribute_maps(&batch, maps).unwrap(), 0..2, 1, &mut keys, &mut counts, &mut terms).unwrap();
            assert_eq!((maps.len(), counts.terms, terms.len()), (3, 6 * KEYS as u64, 6 * KEYS));
            assert!(terms.iter().all(|term| term.count == 2 && (term.term.ends_with(b"first") || term.term.ends_with(b"7"))));
        }
        assert!(began.elapsed().as_secs() < 20, "{:?}", began.elapsed());
    }
}
