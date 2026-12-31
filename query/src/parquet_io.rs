//! How DataFusion's Parquet reader reaches a data file.
//!
//! The file's size comes from the table's manifests, so nothing is asked of
//! the store before the first read, and a footer is read once: it is kept, as
//! long as the process runs, without the entries of its key-value metadata
//! that only a writer's other readers use.
//!
//! A footer with its page indexes is a megabyte or so of a merged file and
//! twice that as a scan reads it: an entry for every column of every row
//! group and one for every page. So it is read without what it says of the
//! values of columns no question is narrowed by, see [`narrowing_leaves`],
//! and kept a second time written out again and compressed, a ninth of the
//! first: when memory is short the first form goes and is made again from
//! the second, with no request to the store.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Relaxed, SeqCst},
};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use arrow::datatypes::{DataType, Schema};
use tokio::sync::OnceCell;

use bytes::Bytes;
use datafusion::datasource::physical_plan::parquet::{ParquetFileReaderFactory, RowGroupAccess};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::future::BoxFuture;
use futures::FutureExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::parted::Parted;
use crate::store::Slices;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, RowSelection};
use parquet::arrow::async_reader::{AsyncFileReader, MetadataFetch};
use parquet::errors::{ParquetError, Result};
use parquet::schema::types::ColumnDescriptor;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::file::metadata::{ColumnChunkMask, KeyValue, PageIndexPolicy, ParquetMetaData, ParquetMetaDataOptions, ParquetMetaDataReader, ParquetMetaDataWriter, ParquetStatisticsPolicy};

/// Of a large data file this share is read from its end, which holds its
/// footer and the page indexes before it in one request: together they are
/// a 440th to a 490th of the files siglake writes and merges, measured from
/// 77 MB to 1.3 GB.
const FOOTER_SHARE: u64 = 384;
const FOOTER_MAX: u64 = 8 << 20;

/// How many Parquet leaf columns `data_type` flattens into.
fn field_leaves(data_type: &DataType) -> usize {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => field_leaves(field.data_type()),
        DataType::Struct(fields) => fields.iter().map(|field| field_leaves(field.data_type())).sum(),
        DataType::Dictionary(_, value) => field_leaves(value),
        _ => 1,
    }
}

/// Whether `data_type` holds binary bytes whose min/max bounds are not kept.
fn is_bytes(data_type: &DataType) -> bool {
    match data_type {
        DataType::FixedSizeBinary(_) | DataType::Binary | DataType::LargeBinary | DataType::BinaryView => true,
        DataType::Dictionary(_, value) => is_bytes(value),
        DataType::RunEndEncoded(_, field) => is_bytes(field.data_type()),
        _ => false,
    }
}

/// The leaf columns of a table with `schema` that a footer is read with all
/// it says of: the columns whose least and greatest value in a row group or
/// a page can tell a question that its rows are not there. That is every
/// plain column but `text`, which the index covers, the ids, and nested
/// columns (`Map`, `List`, `Struct`): of those a footer says where their
/// pages are and no more. Were a file's schema to differ, a column would be
/// read with more or less than it needs, never wrongly.
pub fn narrowing_leaves(schema: &Schema, text: &str) -> Vec<usize> {
    let mut leaves = Vec::new();
    let mut leaf = 0;
    for field in schema.fields() {
        let count = field_leaves(field.data_type());
        if !field.data_type().is_nested() && !is_bytes(field.data_type()) && field.name() != text {
            leaves.push(leaf);
        }
        leaf += count;
    }
    leaves
}

/// A footer as it is kept when the form a scan reads is let go: written out
/// as a file's footer is, its page indexes before it, and compressed.
fn pack(metadata: &ParquetMetaData) -> Result<Bytes> {
    let mut raw = Vec::new();
    // Where the file keeps a page index this footer was read without is not
    // written: the places would be read as places in these bytes.
    ParquetMetaDataWriter::new(&mut raw, metadata).with_preserve_page_index_locations(false).finish()?;
    zstd::stream::encode_all(&raw[..], 1).map(Bytes::from).map_err(|err| ParquetError::External(Box::new(err)))
}

fn unpack(packed: &[u8]) -> Result<ParquetMetaData> {
    let raw = Bytes::from(zstd::stream::decode_all(packed).map_err(|err| ParquetError::External(Box::new(err)))?);
    ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional).parse_and_finish(&raw)
}

/// What a footer held says of its file's dictionaries: the ones that do not
/// hold everything, each as `row group.leaf`, and the row groups the file's
/// own footer says nothing of, each as its number. No file has an entry of
/// the name: it is made as the footer is read.
pub(crate) const SPILLED: &str = "siglake-query.spilled";

/// Whether a leaf may have a dictionary that is asked what the column holds
/// ([`crate::provider::attributes`]): the keys of a map, and a table's own
/// column of texts or small numbers.
fn listed_by_its_dictionary(leaf: &ColumnDescriptor) -> bool {
    match leaf.path().parts() {
        [_] => matches!(leaf.physical_type(), PhysicalType::BYTE_ARRAY | PhysicalType::INT32),
        [_, _, key] => key == "key",
        _ => false,
    }
}

/// The entry [`SPILLED`] of the footer `metadata` as it was just read. The
/// writer of a column begins with a dictionary and gives it up where its
/// entries outgrow what they may take: the pages from there on have their
/// values in full. A footer says in which encodings the pages are, unless a
/// merge copied the row group into its file: then only the pages do
/// ([`of_its_dictionary`]).
fn spilled_of(metadata: &ParquetMetaData) -> KeyValue {
    let leaves: Vec<usize> = metadata.file_metadata().schema_descr().columns().iter().enumerate().filter(|(_, leaf)| listed_by_its_dictionary(leaf)).map(|(at, _)| at).collect();
    let mut said = String::new();
    for (g, group) in metadata.row_groups().iter().enumerate() {
        let of_dictionary = leaves.iter().filter(|&&leaf| group.column(leaf).dictionary_page_offset().is_some());
        let pages: Option<Vec<_>> = of_dictionary.map(|&leaf| group.column(leaf).page_encoding_stats_mask().map(|pages| (leaf, pages))).collect();
        let Some(pages) = pages else {
            said.push_str(&format!("{g} "));
            continue;
        };
        for (leaf, _) in pages.iter().filter(|(_, pages)| !pages.encodings().all(|encoding| matches!(encoding, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY))) {
            said.push_str(&format!("{g}.{leaf} "));
        }
    }
    KeyValue::new(SPILLED.to_string(), said)
}

/// Which dictionaries of a data file hold all their column chunks do.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Spilled {
    chunks: ahash::AHashSet<(usize, usize)>,
    unsaid: ahash::AHashSet<usize>,
}

impl Spilled {
    /// What the footer says of its dictionaries, of the leaves that are
    /// asked ([`listed_by_its_dictionary`]). `None` where it was not read
    /// by [`Footers::get`].
    pub(crate) fn of(footer: &ParquetMetaData) -> Option<Spilled> {
        let said = footer.file_metadata().key_value_metadata()?.iter().find(|kv| kv.key == SPILLED)?.value.as_deref()?;
        let mut spilled = Spilled::default();
        for one in said.split_ascii_whitespace() {
            match one.split_once('.') {
                Some((group, leaf)) => drop(spilled.chunks.insert((group.parse().ok()?, leaf.parse().ok()?))),
                None => drop(spilled.unsaid.insert(one.parse().ok()?)),
            }
        }
        Some(spilled)
    }

    /// Whether the dictionary of a column chunk holds everything the chunk
    /// does, where the footer says.
    pub(crate) fn whole(&self, group: usize, leaf: usize) -> Option<bool> {
        (!self.unsaid.contains(&group)).then(|| !self.chunks.contains(&(group, leaf)))
    }
}

/// The bytes a page begins with that [`of_its_dictionary`] takes: more than
/// its header has up to what is asked of it.
pub(crate) const PAGE_HEADER: u64 = 64;

/// A number of a page's header, which is written in Thrift's compact
/// protocol: a field is a byte of how far its number is from the one before
/// and of its type, and a number is a varint.
fn number(page: &mut &[u8]) -> Option<u64> {
    let mut number = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = page.split_first()?;
        *page = rest;
        number |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(number);
        }
    }
    None
}

/// How many bytes a page comes to once it is opened, by the header it begins
/// with; `None` where that does not say. It is the header's second number,
/// behind the page's kind, and opening it makes room for as much.
pub(crate) fn opens_to(page: &[u8]) -> Option<usize> {
    let mut page = page;
    let mut next = || {
        let (&byte, rest) = page.split_first()?;
        page = rest;
        // Written doubled, as every signed number is.
        (byte == 0x15).then(|| number(&mut page)).flatten().filter(|number| number % 2 == 0).map(|number| number / 2)
    };
    next()?;
    usize::try_from(next()?).ok()
}

/// Whether the values of a data page are entries of the chunk's dictionary,
/// by the header it begins with; `None` where that does not say. A writer
/// that gives a dictionary up does not come back to it, so the dictionary
/// holds the whole chunk where the last page is of it.
pub(crate) fn of_its_dictionary(page: &[u8]) -> Option<bool> {
    let mut page = page;
    // A header has a header in it, of the page's kind, and that the encoding.
    let (mut field, mut within) = (0u8, None);
    loop {
        let (&byte, rest) = page.split_first()?;
        page = rest;
        let (further, kind) = (byte >> 4, byte & 0x0f);
        if further == 0 {
            return None;
        }
        field = field.checked_add(further)?;
        match (kind, within) {
            (5, _) => {
                let value = number(&mut page)?;
                if matches!((within, field), (Some(5), 2) | (Some(8), 4)) {
                    // Written doubled, as every signed number is: 2 and 8 are
                    // the two names of the encoding by a dictionary.
                    return Some(matches!(value, 4 | 16));
                }
            }
            (12, None) => (field, within) = (0, Some(field)),
            _ => return None,
        }
    }
}

/// A data file's footer, and what the plan of every scan of the file asks of
/// it that takes a look at the names of all its columns, or at what the file says
/// beside them. That is found once, as the footer is read: a plan over 4,096 files
/// spent 3 of its 12 ms looking.
#[derive(Debug, Clone)]
pub struct Footer {
    whole: Arc<ParquetMetaData>,
    /// Which of [`Footers::roots`] are its columns.
    roots: u32,
    /// Whether some of its rows may be read fewer at a time than others:
    /// [`LONG_KEY`], [`siglake::room::WIDE_KEY`].
    pub long: bool,
}

impl Footer {
    /// What tells its columns from those of files written otherwise.
    pub fn columns(&self) -> u32 {
        self.roots
    }

    /// For tests: a footer that no cache holds.
    #[cfg(test)]
    pub fn by_itself(whole: Arc<ParquetMetaData>) -> Footer {
        Footers::new(0).told(whole)
    }
}

impl std::ops::Deref for Footer {
    type Target = Arc<ParquetMetaData>;

    fn deref(&self) -> &Arc<ParquetMetaData> {
        &self.whole
    }
}

/// What is held of one data file's footer.
#[derive(Debug, Default)]
struct HeldFooter {
    /// As a scan reads it: read from the store or made from `packed`, once,
    /// however many ask at that time. With the bytes it takes in memory,
    /// counted where it is made and by whoever makes it: counting walks
    /// every column of every row group and its pages, and
    /// [`Footers::asked`], which is called under the cache's lock at the
    /// beginning and the end of every question, is not to walk a thousand
    /// footers another question has just read.
    whole: Arc<OnceCell<(Footer, usize)>>,
    /// As it is kept when `whole` is let go, see [`pack`].
    packed: Option<Bytes>,
    /// `whole` as the scans that read a map of attributes by key read it
    /// ([`crate::short::view`]), the last few ways it was read so, each
    /// with what it is read from and the bytes it takes beside `whole`.
    views: Vec<(crate::short::Way, Arc<ParquetMetaData>, usize)>,
    /// When it was last asked for ([`crate::index::asked_now`]).
    asked: u64,
}

impl HeldFooter {
    /// The bytes in memory of the forms a scan reads.
    fn scanned(&self) -> usize {
        self.whole.get().map_or(0, |(_, bytes)| *bytes) + self.views.iter().map(|(_, _, bytes)| bytes).sum::<usize>()
    }

    /// The bytes it is kept packed in.
    fn kept(&self) -> usize {
        self.packed.as_ref().map_or(0, |packed| packed.len())
    }
}

/// The ways a footer is kept as scans by key read it: a scan mostly reads
/// every row group that has a copy from the copy, whatever its keys.
const VIEWS_KEPT: usize = 2;

/// The footers read so far, and those being read.
#[derive(Debug)]
pub struct Footers {
    held: Arc<Mutex<HashMap<Path, HeldFooter>>>,
    /// The columns that the leaves of the files' row groups belong to, leaf by
    /// leaf, each list once: files written alike have the same, and a table's
    /// mostly are.
    roots: Mutex<Vec<Arc<[String]>>>,
    /// The least bytes read from the end of a data file in the hope of
    /// holding its footer and page indexes.
    hint: usize,
    pub read: AtomicU64,
    /// Footers made again from what was kept of them packed, and the time
    /// packing and unpacking took.
    pub unpacked: AtomicU64,
    pub pack_ns: Arc<AtomicU64>,
    pub unpack_ns: AtomicU64,
    /// Reads of column data a scan made, and the time from asking for the
    /// ranges to holding their bytes, summed.
    pub scan_reads: AtomicU64,
    pub scan_read_ns: AtomicU64,
    /// What scans read of the columns, kept between questions, and the
    /// longest range kept so (0: of any length).
    slices: Option<Arc<Slices>>,
    slice_most: u64,
    /// Whether a footer is read with what its file says of the values in
    /// each page of each column, the column index, beside where the pages
    /// are.
    column_index: bool,
    /// The leaf columns a footer is read with all it says of, see
    /// [`narrowing_leaves`], each footer then kept packed as well. `None`:
    /// every column, and no footer is kept packed.
    narrow: Option<Arc<[usize]>>,
}

impl Footers {
    pub fn new(hint: usize) -> Self {
        Footers {
            held: Default::default(),
            roots: Default::default(),
            hint,
            read: AtomicU64::new(0),
            unpacked: AtomicU64::new(0),
            pack_ns: Default::default(),
            unpack_ns: AtomicU64::new(0),
            scan_reads: AtomicU64::new(0),
            scan_read_ns: AtomicU64::new(0),
            slices: None,
            slice_most: 0,
            column_index: true,
            narrow: None,
        }
    }

    /// The same, reading a footer with what it says of the values of the
    /// columns `leaves` alone, and keeping each footer packed beside the
    /// form a scan reads.
    pub fn compact(self, leaves: Vec<usize>) -> Self {
        Footers { narrow: Some(leaves.into()), ..self }
    }

    /// The same, keeping in `slices` what scans read of the data files'
    /// columns, for the questions after them.
    pub fn keeping_slices(self, slices: Option<Arc<Slices>>) -> Self {
        Footers { slices, ..self }
    }

    /// The same, keeping no range longer than `bytes` of what scans read.
    /// A column of a row group read whole is megabytes; a scan of a table
    /// reads more of them than may be kept, each one kept pushes out what
    /// the questions that read little come back to, and memory of that
    /// size taken and let go at the rate a scan reads is given back to the
    /// machine late. 0: a range of any length is kept.
    pub fn keeping_ranges_up_to(self, bytes: u64) -> Self {
        Footers { slice_most: bytes, ..self }
    }

    /// Whether what a scan read of `range` is kept.
    fn keeps(&self, range: &Range<u64>) -> bool {
        self.slice_most == 0 || range.end - range.start <= self.slice_most
    }

    /// The same, reading of a file's page indexes only where its pages are.
    pub fn without_column_index(self) -> Self {
        Footers { column_index: false, ..self }
    }

    /// What the footers held are made of, summed: their bytes in memory,
    /// the same without anything of the pages, row groups, column chunks,
    /// and pages.
    pub fn shape(&self) -> [u64; 5] {
        let held: Vec<Arc<ParquetMetaData>> = self.held.lock().expect("footer cache").values().filter_map(|footer| footer.whole.get().map(|(footer, _)| footer.whole.clone())).collect();
        let mut shape = [0u64; 5];
        for footer in held {
            shape[0] += footer.memory_size() as u64;
            shape[1] += ParquetMetaData::clone(&footer).into_builder().set_page_index(None).build().memory_size() as u64;
            shape[2] += footer.num_row_groups() as u64;
            for (g, group) in footer.row_groups().iter().enumerate() {
                shape[3] += group.num_columns() as u64;
                let pages = footer.page_index_for_row_group(g);
                shape[4] += (0..group.num_columns()).map(|column| pages.page_locations(column).map_or(0, |pages| pages.len() as u64)).sum::<u64>();
            }
        }
        shape
    }

    /// The footers held as a scan reads them, and the bytes of all that is held:
    /// what [`Footers::asked`] says of each, without a list of them.
    pub fn held(&self) -> (usize, u64) {
        let held = self.held.lock().expect("footer cache");
        held.values().fold((0, 0), |(footers, bytes), footer| (footers + usize::from(footer.whole.initialized()), bytes + (footer.scanned() + footer.kept()) as u64))
    }

    /// The footers kept packed, and their bytes.
    pub fn packed(&self) -> (usize, u64) {
        let held = self.held.lock().expect("footer cache");
        held.values().filter_map(|footer| footer.packed.as_ref()).fold((0, 0), |(n, bytes), packed| (n + 1, bytes + packed.len() as u64))
    }

    /// Each footer held: when it was last asked for, the bytes in memory of
    /// the form a scan reads, and the bytes it is kept packed in.
    pub fn asked(&self) -> Vec<(u64, Path, usize, usize)> {
        let held = self.held.lock().expect("footer cache");
        held.iter().map(|(path, footer)| (footer.asked, path.clone(), footer.scanned(), footer.kept())).filter(|(_, _, whole, packed)| whole + packed > 0).collect()
    }

    /// The bytes of the footers held, in the forms they are held in.
    pub(crate) fn held_bytes(&self) -> usize {
        let held = self.held.lock().expect("footer cache");
        held.values().map(|footer| footer.whole.get().map_or(0, |(_, bytes)| *bytes) + footer.views.iter().map(|(_, _, bytes)| bytes).sum::<usize>() + footer.packed.as_ref().map_or(0, |packed| packed.len())).sum()
    }

    /// Whether nothing is under way that may yet put a footer here, or a
    /// packed form of one, but for whoever else holds this.
    pub(crate) fn still(&self) -> bool {
        Arc::strong_count(&self.held) == 1
    }

    /// Let go of the footers of the data files `keep` does not want. They
    /// are taken out of the cache here and freed by the caller, where what
    /// is returned is dropped: see [`Parted`].
    pub fn retain(&self, keep: impl Fn(&Path) -> bool) -> Parted {
        let gone: Vec<(Path, HeldFooter)> = self.held.lock().expect("footer cache").extract_if(|path, _| !keep(path)).collect();
        Parted::of(gone)
    }

    /// For tests: the packed form of the footer held at `location` lands
    /// now, as its packing lands it ([`Footers::get`]).
    #[cfg(test)]
    pub(crate) fn pack_lands(&self, location: &Path) {
        let mut held = self.held.lock().expect("footer cache");
        let footer = held.get_mut(location).expect("a footer held");
        footer.packed = Some(pack(&footer.whole.get().expect("a footer read").0).expect("a footer packed"));
    }

    /// Of the footers `let_go` names keep what is packed alone: a scan that
    /// asks for one again has it made from that. What a scan reads of them
    /// is taken out of the cache here and freed by the caller, where what
    /// is returned is dropped: see [`Parted`].
    pub fn hold_packed(&self, let_go: impl Fn(&Path) -> bool) -> Parted {
        let mut gone = Vec::new();
        self.held.lock().expect("footer cache").retain(|path, footer| {
            if !let_go(path) {
                return true;
            }
            gone.push((std::mem::take(&mut footer.whole), std::mem::take(&mut footer.views)));
            footer.packed.is_some()
        });
        Parted::of(gone)
    }

    /// `whole`, with what is asked of it by every scan.
    fn told(&self, whole: Arc<ParquetMetaData>) -> Footer {
        let columns = whole.file_metadata().schema_descr().columns();
        let of = || columns.iter().map(|leaf| leaf.path().parts().first().map_or("", String::as_str));
        let mut roots = self.roots.lock().expect("columns of footers");
        let at = roots.iter().position(|roots| roots.len() == columns.len() && roots.iter().map(String::as_str).eq(of())).unwrap_or_else(|| {
            roots.push(of().map(str::to_string).collect());
            roots.len() - 1
        });
        let long = whole.file_metadata().key_value_metadata().is_some_and(|said| said.iter().any(|said| said.key == LONG_KEY || said.key == siglake::room::WIDE_KEY));
        Footer { roots: at as u32, long, whole }
    }

    /// The leaves of `footer`'s row groups that belong to the columns named in
    /// `columns`, or all of them when there is no list. They are the same for
    /// every footer of the same columns ([`Footer::columns`]).
    pub fn leaves(&self, footer: &Footer, columns: Option<&HashSet<String>>) -> Vec<usize> {
        let roots = self.roots.lock().expect("columns of footers")[footer.roots as usize].clone();
        (0..roots.len()).filter(|leaf| columns.is_none_or(|columns| columns.contains(&roots[*leaf]))).collect()
    }

    /// The footers of the data files at `locations` that are held as a scan
    /// reads them, each as [`Footers::get`] gives it.
    pub fn those_held<'a>(&self, locations: impl Iterator<Item = &'a Path>) -> Vec<Option<Footer>> {
        let mut held = self.held.lock().expect("footer cache");
        let mut one = |location| {
            let entry = held.get_mut(location)?;
            let (footer, _) = entry.whole.get()?;
            entry.asked = crate::index::asked_now();
            Some(footer.clone())
        };
        locations.map(&mut one).collect()
    }

    /// The footer of the data file at `location`, read from the store the
    /// first time it is asked for: once, however many ask at that time.
    pub async fn get(&self, store: &dyn ObjectStore, location: &Path, size: u64) -> Result<Footer> {
        let (footer, packed) = {
            let mut held = self.held.lock().expect("footer cache");
            let entry = held.entry(location.clone()).or_default();
            entry.asked = crate::index::asked_now();
            (entry.whole.clone(), entry.packed.clone())
        };
        let read = footer.get_or_try_init(|| async {
            #[cfg(test)]
            assert!(!crate::home::is_away(), "a footer that others may wait for is read at home");
            // Let go since it was read, and kept packed: made again from that.
            if let Some(packed) = packed {
                let started = Instant::now();
                if let Ok(metadata) = unpack(&packed) {
                    self.unpacked.fetch_add(1, Relaxed);
                    self.unpack_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
                    let bytes = metadata.memory_size();
                    return Ok((self.told(Arc::new(metadata)), bytes));
                }
            }
            let hint = self.hint.max((size / FOOTER_SHARE).min(FOOTER_MAX) as usize);
            let mut reader = ParquetMetaDataReader::new()
                .with_offset_index_policy(PageIndexPolicy::Optional)
                .with_column_index_policy(if self.column_index { PageIndexPolicy::Optional } else { PageIndexPolicy::Skip })
                .with_prefetch_hint(Some(hint));
            if let Some(leaves) = &self.narrow {
                let options = ParquetMetaDataOptions::new().with_column_stats_policy(ParquetStatisticsPolicy::skip_except(leaves)).with_size_stats_policy(ParquetStatisticsPolicy::SkipAll);
                reader = reader.with_column_index_mask(ColumnChunkMask::columns(leaves.iter().copied())).with_metadata_options(Some(options));
            }
            let metadata = reader.load_and_finish(Ranges { store, location }, size).await?;
            // Keep what a reader of the columns needs. The rest can be large:
            // summaries and filters other readers take from the footer.
            // And what the file says of its copies of short attributes,
            // without which a copy is not read ([`crate::short`]), of how
            // many rows of a long column may be read at one time, and of
            // which dictionaries hold everything, which is said by what is
            // lost when a footer is packed ([`Spilled`]).
            let mut kept = metadata.file_metadata().key_value_metadata().map(|all| all.iter().filter(|kv| kv.key == "ARROW:schema" || kv.key == siglake::batch::SHORT_FOOTER_KEY || kv.key == siglake::room::WIDE_KEY).cloned().collect::<Vec<_>>());
            // And whether its rows are to be read fewer at a time, which is
            // asked of the footer once and not by every question.
            if siglake::room::wide(&metadata) {
                kept.get_or_insert_default().push(KeyValue::new(siglake::room::WIDE_KEY.to_string(), None));
            }
            if (0..metadata.num_row_groups()).any(|row_group| !long_texts(&metadata, row_group, None, None).is_empty()) {
                kept.get_or_insert_default().push(KeyValue::new(LONG_KEY.to_string(), None));
            }
            kept.get_or_insert_default().push(spilled_of(&metadata));
            self.read.fetch_add(1, Relaxed);
            let metadata = Arc::new(metadata.into_builder().set_key_value_metadata(kept).build());
            if self.narrow.is_some() {
                // Packed beside the question that read it, not within it.
                let (held, pack_ns, metadata, location) = (self.held.clone(), self.pack_ns.clone(), metadata.clone(), location.clone());
                tokio::task::spawn_blocking(move || {
                    let started = Instant::now();
                    if let Ok(packed) = pack(&metadata) {
                        // Let go altogether since: then there is nothing to keep it beside.
                        if let Some(entry) = held.lock().expect("footer cache").get_mut(&location) {
                            entry.packed = Some(packed);
                        }
                    }
                    pack_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
                });
            }
            let bytes = metadata.memory_size();
            Ok::<_, ParquetError>((self.told(metadata), bytes))
        });
        Ok(read.await?.0.clone())
    }

    /// [`Footers::get`], for a question. Whoever asks for a footer that is
    /// being read waits for whoever reads it, so for a part of another
    /// reader's question one that is not held is read at home
    /// ([`crate::home`]).
    pub async fn of_file(self: &Arc<Self>, store: Arc<dyn ObjectStore>, location: &Path, size: u64) -> Result<Footer> {
        if !crate::home::is_away() {
            return self.get(store.as_ref(), location, size).await;
        }
        if let Some(entry) = self.held.lock().expect("footer cache").get_mut(location) {
            if let Some((held, _)) = entry.whole.get() {
                entry.asked = crate::index::asked_now();
                return Ok(held.clone());
            }
        }
        let (footers, location) = (self.clone(), location.clone());
        crate::home::at_home(async move { footers.get(store.as_ref(), &location, size).await }).await.map_err(|gone| ParquetError::External(Box::new(gone)))?
    }

    /// `footer`, of the data file at `location`, as a scan that asks
    /// `asked` of its maps of attributes is to read it by: with what it
    /// says of a file's copy of the short ones where the map's is, in the
    /// row groups whose copy holds all that is asked, and with a list of
    /// the keys where a map is of which nothing else is asked. The footer
    /// itself where neither is so, as of a file without a copy.
    pub fn by_key(&self, location: &Path, footer: Arc<ParquetMetaData>, asked: &crate::short::Asked) -> Arc<ParquetMetaData> {
        let Some(way) = crate::short::way(&footer, asked) else { return footer };
        let kept = |held: &HashMap<Path, HeldFooter>| held.get(location).and_then(|entry| entry.views.iter().find(|(of, ..)| *of == way).map(|(_, view, _)| view.clone()));
        if let Some(view) = kept(&self.held.lock().expect("footer cache")) {
            return view;
        }
        let Ok(view) = crate::short::view(&footer, &way) else { return footer };
        // What it takes beside the footer: all it says of the row groups
        // a second time. Where the pages are is the footer's own.
        let bytes = view.memory_size();
        let view = Arc::new(view);
        let mut held = self.held.lock().expect("footer cache");
        // Kept beside the footer it was made of, while that is held.
        if let Some(entry) = held.get_mut(location).filter(|entry| entry.whole.get().is_some_and(|(held, _)| Arc::ptr_eq(held, &footer))) {
            if let Some((_, first, _)) = entry.views.iter().find(|(of, ..)| *of == way) {
                return first.clone();
            }
            entry.views.insert(0, (way, view.clone(), bytes));
            entry.views.truncate(VIEWS_KEPT);
        }
        view
    }

    /// `ranges` of the data file at `location`, short ones: kept between
    /// questions as what a scan reads of its columns is.
    pub(crate) async fn ranges(&self, store: &dyn ObjectStore, location: &Path, ranges: &[Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        match &self.slices {
            Some(slices) => slices.read(store, location, ranges, 0, |i| self.keeps(&ranges[i])).await,
            None => crate::store::read_ranges(ranges, |range| store.get_range(location, range), 0).await,
        }
    }

    /// Ask for a footer that will be wanted shortly, and do not wait for it.
    pub fn ahead(self: &Arc<Self>, store: Arc<dyn ObjectStore>, location: Path, size: u64) {
        if self.held.lock().expect("footer cache").get(&location).is_some_and(|footer| footer.whole.initialized()) {
            return;
        }
        let footers = self.clone();
        tokio::spawn(async move {
            // Whoever wants the footer asks again, and hears of a failure then.
            let _ = footers.get(store.as_ref(), &location, size).await;
        });
    }
}

/// What scans hold of the row groups they are reading is counted in pieces
/// of this many bytes.
const ROOM_PIECE: u64 = 4 << 10;

/// The rows of a batch a scan hands on: DataFusion's, which a reader keeps.
const BATCH_ROWS: u64 = 8192;

/// The batches of a row group's rows taken to be in memory at once while it
/// is read: the one being made and one on its way to whoever counts its
/// rows or keeps them. With this the room taken is above what was measured
/// held, by seven parts in ten or more: a scan of one column of text in 128
/// streams over 500 million rows took 806 MiB of room and held 436 to 469
/// MiB with nothing kept between questions, about 3.5 MiB a stream, less
/// than the 3.8 MiB fetched of a row group since not every stream holds
/// one at once.
const BATCHES_HELD: u64 = 2;

/// The least a row of a column is taken to be in memory: a column whose
/// values repeat is small in its file and is a value a row once read.
const ROW_LEAST: u64 = 8;

/// The text of the rows of one batch, about, at the most, in the columns
/// read: 4 KiB a row of [`BATCH_ROWS`], and as many rows as hold this much
/// where they hold more.
pub(crate) const BATCH_TEXT: u64 = 32 << 20;

/// The most a row of a page holds of a column whose texts are not long.
pub(crate) const LONGEST_SHORT: u64 = BATCH_TEXT / BATCH_ROWS;

/// The entry kept with the footer of a file that has rows of more text than
/// that ([`long_texts`]): of any other a scan asks nothing more.
pub(crate) const LONG_KEY: &str = "siglake.long";

/// The text of one column of a row group as it is once read, each row's own
/// copy of what the file may keep once for all of them.
struct Texts {
    rows: u64,
    bytes: u64,
    /// The rows of its pages whose rows hold more than 4 KiB each, on the
    /// average of the page, and what those hold.
    long: (u64, u64),
    /// What a row of any other page holds, on the average of the page that
    /// has the most.
    short: u64,
}

impl Texts {
    /// Of column `leaf` of row group `row_group`, by its pages: the files of
    /// every release say it of each. None for a column that is not of text,
    /// and where the file does not say.
    ///
    /// Of `chosen` rows, those of the pages that hold one of them.
    fn of(footer: &ParquetMetaData, row_group: usize, leaf: usize, chosen: Option<&RowSelection>) -> Option<Texts> {
        let group = footer.row_group(row_group);
        let (column, rows) = (group.column(leaf), group.num_rows().max(0) as u64);
        if column.column_type() != parquet::basic::Type::BYTE_ARRAY {
            return None;
        }
        let mut texts = Texts { rows, bytes: 0, long: (0, 0), short: 0 };
        let mut holds = |rows: u64, bytes: u64| {
            texts.bytes += bytes;
            if bytes > rows * LONGEST_SHORT {
                texts.long = (texts.long.0 + rows, texts.long.1 + bytes);
            } else {
                texts.short = texts.short.max(bytes.div_ceil(rows.max(1)));
            }
        };
        let index = footer.page_index_for_row_group(row_group);
        match index.offset_index(leaf).and_then(|pages| Some((pages.page_locations(), pages.unencoded_byte_array_data_bytes()?))) {
            Some((pages, bytes)) => {
                let ends = pages.iter().skip(1).map(|page| page.first_row_index.max(0) as u64).chain([rows]);
                let read = chosen.map(|chosen| chosen.scan_ranges(pages));
                let mut read = read.as_ref().map(|read| read.iter().peekable());
                for ((page, end), bytes) in pages.iter().zip(ends).zip(bytes) {
                    if read.as_mut().is_none_or(|read| read.next_if(|read| read.start == page.offset as u64).is_some()) {
                        holds(end.saturating_sub(page.first_row_index.max(0) as u64), (*bytes).max(0) as u64);
                    }
                }
            }
            None => holds(rows, column.unencoded_byte_array_data_bytes()?.max(0) as u64),
        }
        Some(texts)
    }

    /// The most any `n` of its rows hold, about: its long ones first.
    fn most(&self, n: u64) -> u64 {
        let share = |bytes: u64, of: u64, n: u64| (bytes as u128 * n.min(of) as u128 / of.max(1) as u128) as u64;
        let (rows, bytes) = self.long;
        share(bytes, rows, n) + share(self.bytes - bytes, self.rows - rows, n.saturating_sub(rows))
    }
}

/// The leaves of `group` that belong to the columns named in `columns`, or
/// all of them when there is no list.
fn leaves_of<'a>(group: &'a parquet::file::metadata::RowGroupMetaData, columns: Option<&'a HashSet<String>>) -> impl Iterator<Item = usize> + 'a {
    (0..group.num_columns()).filter(move |leaf| columns.is_none_or(|columns| group.column(*leaf).column_path().parts().first().is_some_and(|root| columns.contains(root))))
}

/// The long rows of row group `row_group` ([`Texts::long`]) and what they
/// hold, of each column named in `columns` that has any, or of every one
/// when there is no list, in the pages with a `chosen` row, where not every
/// row is read.
pub(crate) fn long_texts(footer: &ParquetMetaData, row_group: usize, columns: Option<&HashSet<String>>, chosen: Option<&RowSelection>) -> Vec<(u64, u64)> {
    leaves_of(footer.row_group(row_group), columns).filter_map(|leaf| Texts::of(footer, row_group, leaf, chosen)).map(|texts| texts.long).filter(|(rows, _)| *rows > 0).collect()
}

/// How long a text of row group `row_group` may be that is not one of its
/// long ones, on the average of a page, and what all such hold: of the
/// columns named in `columns`, or of every one when there is no list. Where a
/// column does not say, as long as one can be that is not long.
pub(crate) fn short_texts(footer: &ParquetMetaData, row_group: usize, columns: Option<&HashSet<String>>) -> (u64, u64) {
    let group = footer.row_group(row_group);
    let texts = leaves_of(group, columns).filter(|leaf| group.column(*leaf).column_type() == parquet::basic::Type::BYTE_ARRAY);
    let of_each = texts.map(|leaf| match Texts::of(footer, row_group, leaf, None) {
        Some(texts) => (texts.short, texts.bytes - texts.long.1),
        None => (LONGEST_SHORT, LONGEST_SHORT * group.num_rows().max(0) as u64),
    });
    of_each.fold((0, 0), |(longest, all), (long, bytes)| (longest.max(long), all + bytes))
}

/// What the columns named in `columns` hold of text in row group `row_group`,
/// or every column when there is no list, in the pages with a `chosen` row,
/// where not every row is read. None where one does not say.
pub(crate) fn text_of(footer: &ParquetMetaData, row_group: usize, columns: Option<&HashSet<String>>, chosen: Option<&RowSelection>) -> Option<u64> {
    let group = footer.row_group(row_group);
    let texts = leaves_of(group, columns).filter(|leaf| group.column(*leaf).column_type() == parquet::basic::Type::BYTE_ARRAY);
    texts.map(|leaf| Texts::of(footer, row_group, leaf, chosen).map(|texts| texts.bytes)).sum()
}

/// The most rows a batch can be of, up to [`BATCH_ROWS`], and hold no more
/// than `most` bytes of the long texts of `long`, each so many rows and
/// what they hold: whichever rows are in it, so the longest come first.
pub(crate) fn rows_holding(long: &mut [(u64, u64)], mut most: u64) -> u64 {
    long.sort_unstable_by_key(|(rows, bytes)| std::cmp::Reverse(bytes / rows.max(&1)));
    let mut fit = 0;
    for &(rows, bytes) in long.iter() {
        if bytes > most {
            return (fit + (rows as u128 * most as u128 / bytes as u128) as u64).clamp(1, BATCH_ROWS);
        }
        (fit, most) = (fit + rows, most - bytes);
    }
    BATCH_ROWS
}

/// The room a reader's scans have, all its tables' together, for the row
/// groups they are reading.
///
/// A question's scan reads its row groups in many streams
/// ([`crate::Options::scan_partitions`]), and each stream holds, of the row
/// group it is on, the bytes fetched, a page of each column opened, and
/// the batches of rows on their way to whoever counts them or keeps them.
/// None of that is in what the questions are counted to hold
/// ([`crate::Options::questions_memory_bytes`]): the scans of one question
/// about a column of a table of 500 million rows held 2 GiB, and
/// forty-eight such questions at once ended a reader that had 8 GiB. So a
/// row group is read when there is room for what reading it holds
/// ([`held_reading`]) and waits its turn until then.
/// Nothing is given up for want of room: a question with many row groups to
/// read reads fewer of them at once while others are reading, and the time
/// it waits is its own.
///
/// While there is room and no row group waits, a row group takes its room
/// as it comes and gives it back as it is let go, counted to its question
/// ([`RoomShare`]) and without the line: a question that asks alone pays for
/// the turns with nothing but that count.
///
/// The row groups that wait are in a line, and whose turn it is goes by
/// question. In a line of first come a search of long text that reads two
/// thousand row groups by a hundred streams has a hundred waiting at any
/// time, and a question about one row group waited for them all: six
/// seconds on a machine of sixteen processors, where it takes a tenth of
/// one alone. The rules, each as [`Line::turns`] keeps it:
///
/// 1. A question's row groups have their room in the order they came, so
///    a question alone is read as it came, as before there were turns. Of
///    each question the first that waits is the one that has a turn.
/// 2. The turn is first that of a question passed over: one whose row
///    group has waited [`PASSED_OVER`] with none of its row groups given
///    room meanwhile, the one passed over the longest first. Then that of
///    the question that holds the least room; of those that hold as much,
///    the one given room the longest ago; and then the one whose row group
///    came first.
/// 3. The row group whose turn it is has its room if there is room for it,
///    and the turn goes on to the next.
/// 4. One that needs more than the room less what its own question holds
///    can be given that room by its own question alone. It has no turn
///    until its question has let go of enough, and is in no other
///    question's way; its question's later row groups wait behind it.
/// 5. One that there is no room for, and that all the room that may yet be
///    given back would make room for, waits and none after it in the
///    turns is given room: so one that needs much is not kept waiting for
///    ever by many that need little.
/// 6. What may yet be given back is all that is held, until nothing has
///    been given back for [`PASSED_OVER`] while such a row group waited.
///    Then all the room held at that moment is taken to be stuck, each
///    piece of it until it is given back: its askers have stopped taking
///    rows, or read slower than that. A row group that needs more than the
///    room less what is stuck keeps its place in the turns and is passed
///    by those there is room for.
/// 7. A turn that time alone brings, as a question's being passed over
///    for long enough or the half second with nothing given back, is
///    taken when it falls due: a timer is set for the earliest such time
///    while a row group waits that it would give room to or let others
///    pass, and for no other.
///
/// What that comes to, for a row group that waits of a question that
/// holds nothing. Ahead of it in the turns is one row group at the most
/// of each other question that waits: a question given room then holds
/// more than it does, was passed over later than it, and was given room
/// later, whichever of the three its next turn goes by. If there is room
/// for it when its turn comes it has it then. If there is not, no
/// question is given room for another row group until there is (rule
/// 5), so it has its room when the row groups being read have been let
/// go: as long as the slowest of them takes, which is no time the room
/// can bound, and no longer while they are let go (rule 6 is what
/// happens when they are not). A question that holds room already is
/// passed by those that hold less for [`PASSED_OVER`] at the most, and
/// then has ahead of it one row group at the most of each question
/// passed over before it.
///
/// And for a row group there is room for: it waits behind one there is no
/// room for (rule 5) for [`PASSED_OVER`] after room was last given back
/// and no longer, whoever holds the rest and whether or not they ever let
/// go of it (rule 6). Each time some of the stuck room is given back
/// after that, the one that needs it may again be one none passes, for
/// as long again at the most.
///
/// What the turns do not do. Rule 6 cannot tell an asker that has stopped
/// from row groups that each take longer than [`PASSED_OVER`] to read with
/// none let go meanwhile: where the only row groups being read are few and
/// that slow, one that waits for the room they hold is passed by those
/// there is room for, and is passed again each time, for as long as such
/// come. No rule can wait for a slow asker without waiting as long for one
/// that has stopped. A question whose asker takes its rows slowly gives
/// back none of what its streams hold: with no other asking it is given
/// all that its streams can read. The turns are of the room alone: a
/// question's row group given room reads at the store's pace and by the
/// processors like any other. And the second rule, below, is one line
/// still: past the mark a row group stands behind all that came to it
/// before.
///
/// A stream reads one row group at a time and takes room once for each, so
/// none waits for room while it holds some. The scans' streams are in no
/// order, so nothing above them waits for one stream while it keeps
/// another from going on.
///
/// A row group whose reading was let go of ([`Reading`]) has no turn. What
/// waits for its room is ended by a thread of the runtime it runs on, when
/// one next takes it, and until then it would stand in the line as one
/// that waits: given room that none reads in, or kept as the one none may
/// pass. It is taken out of the line when it is the first of its
/// question's, and one that comes afterwards is turned away. What such a
/// reading holds already is given back as it was: when its tasks end.
///
/// A turn that time alone brings (rule 7, and the half second of rule 6)
/// is brought by a timer, on the runtime the questions are answered on
/// where the reader has said which that is ([`ScanRoom::answers_on`]), and
/// otherwise on the one that looked at the line: never on whichever
/// runtime's row group happened to look where the reader knows better,
/// since that may be one whose few threads are all at other work, and the
/// turn then waits for one of them.
///
/// The room is told from the files' footers, and much of what a reader
/// holds is in no count at all: what each stream of each question has set
/// up, what is being fetched, what the allocator has not given back. So the
/// room has a second rule, which goes by what the process is seen to hold:
/// past a mark ([`ScanRoom::watching`]) no row group is started while
/// another is being read. The scans then wait for memory to be given back,
/// one row group at a time going on so that they are never all stopped by
/// what something else holds. A row group is held to this rule once it has
/// its room, so that those that waited for room are held to it as well.
#[derive(Debug)]
pub struct ScanRoom {
    line: Mutex<Line>,
    /// In pieces.
    most: u32,
    /// In pieces: what of the room no row group has. Counted down by
    /// whoever finds enough in it, with the line or without.
    free: AtomicU64,
    /// The row groups in the line and the pieces taken to be stuck, as
    /// the line has them: while both are nothing there are no turns to
    /// take, and room is taken and given back without the line.
    waiting: AtomicU64,
    stuck: AtomicU64,
    /// Counted up each time the room held is taken to be stuck. A row
    /// group given room keeps the count it was given it at, and says by
    /// it whether its room is of what was held then ([`Taken`]).
    marked: AtomicU64,
    held: AtomicU64,
    held_most: AtomicU64,
    /// Row groups that waited for room, and for how long, summed.
    pub waits: AtomicU64,
    pub wait_ns: AtomicU64,
    /// The most questions that had row groups waiting at once.
    pub questions_most: AtomicU64,
    /// The bytes of memory the process holds past which no row group is
    /// started while another is being read (0: no such mark), what reads
    /// them, and the last reading with when it was taken.
    high: u64,
    memory: crate::held::Memory,
    /// Row groups that waited for the process to hold less, and for how
    /// long, summed.
    pub eased: AtomicU64,
    pub eased_ns: AtomicU64,
    /// The row groups being read, and the line of those that wait for the
    /// process to hold less: the first of the line looks, the others wait
    /// for their turn.
    reading: AtomicU64,
    turn: tokio::sync::Mutex<()>,
    /// The same line of the row groups that parts of other readers'
    /// questions wait to read: whoever is first in a line looks on the
    /// threads it was asked on, and those that parts have may all be in
    /// long turns ([`crate::home`]).
    turn_of_parts: tokio::sync::Mutex<()>,
    /// What the room's time is counted from.
    began: tokio::time::Instant,
    /// The runtime the questions are answered on, where the reader has
    /// said ([`ScanRoom::answers_on`]): the line's timer rings there. And
    /// whether a timer set there was let go of unrung, as by a runtime
    /// that has ended.
    home: std::sync::OnceLock<tokio::runtime::Handle>,
    home_gone: AtomicBool,
    /// How long after it fell due the line's timer rang, summed
    /// ([`ScanRoom::late_us`]).
    late_ns: AtomicU64,
}

/// Room taken for a row group, given back when it is let go.
#[derive(Debug)]
pub(crate) struct Taken {
    room: Arc<ScanRoom>,
    pieces: u32,
    share: Arc<RoomShare>,
    /// The room's count when it was given ([`ScanRoom::marked`]).
    marked: u64,
}

impl Drop for Taken {
    fn drop(&mut self) {
        self.room.held.fetch_sub(u64::from(self.pieces), Relaxed);
        self.room.reading.fetch_sub(1, Relaxed);
        self.room.give_back(self.pieces, self.marked, &self.share);
    }
}

/// How long a question with a row group waiting may be given no room
/// before the next turn is its own, whatever it holds; and how long
/// nothing may be given back, while a row group waits that none may pass,
/// before the room held is taken to be stuck ([`ScanRoom`]).
const PASSED_OVER: std::time::Duration = std::time::Duration::from_millis(500);

/// What one question holds of the room, by which the row groups that wait
/// take their turns ([`ScanRoom`]), and what its plan was planned to
/// read. Every scan of a question's plan has the question's
/// ([`RoomShare::of_the_plan`]).
#[derive(Debug, Default)]
pub struct RoomShare {
    /// In pieces.
    held: AtomicU64,
    /// When it was last given room from the line, in the room's time
    /// ([`ScanRoom::now`]).
    given: AtomicU64,
    /// What its plan's scans were planned to read, by table
    /// ([`RoomShare::plans`]).
    planned: Mutex<Vec<(usize, [u64; 5])>>,
    /// The reading the scans of its plan are of: each plan's own
    /// ([`RoomShare::plans_again`]).
    reading: Mutex<Arc<Reading>>,
    /// The work the question is asked by was let go of
    /// ([`RoomShare::let_go`]): a plan made for it after that is of a
    /// reading that is gone from its start.
    left: AtomicBool,
}

/// One reading of a question's plan: the scans the plan was made with,
/// what they wait for and what they ask of the store.
///
/// A reading is let go of when its rows are
/// ([`crate::lanes::Lanes::let_go_with`]): the question failed, its time is
/// over, its asker has gone, or it has its answer. What still reads for it
/// then is ended by the runtime it runs on, each task when a thread next
/// takes it, and a runtime of a few threads that are all at other work, as
/// the long questions' own can be, takes it late. Until then a row group
/// of it that waits for room, and a read of it that waits at the store's
/// pace, would have their turns as if someone waited for them. So the
/// reading is marked as gone the moment its rows are let go of, and from
/// then on its row groups have no turn in the room's line ([`ScanRoom`])
/// and its scans' reads none at the pace ([`crate::store::Scanning`]),
/// whichever thread has or has not come to end them.
///
/// Rows are let go of by the task that holds them, when a thread runs
/// it. A question asked of the server is let go of by whoever began its
/// work, on another thread: its asker went, or its time was over. The
/// task that holds its rows is told to end then and may wait for a
/// thread as long as any, so whoever lets go of the work marks the
/// reading too, in that moment ([`RoomShare::let_go`],
/// [`crate::held::Leave`]).
///
/// The mark is of one reading and not of the question: a question whose
/// table moved under it is planned and read again, with the same share
/// of the room and a reading of its own. And it is of the plan's scans
/// alone. What a plan's making asks of the indexes and the footers on
/// tasks of its own is not ended with the question, reads on, and has the
/// question's turn at the pace as before.
#[derive(Debug, Default)]
pub struct Reading {
    gone: AtomicBool,
}

impl Reading {
    /// Whether it was let go of.
    pub fn is_gone(&self) -> bool {
        self.gone.load(SeqCst)
    }

    /// The reading is let go of, before what reads for it is ended. `room`
    /// is the scans' room where they have one: its line is looked at now,
    /// for a row group of this reading may be the one none might pass, or
    /// the next to be given room that others wait for.
    pub fn let_go(&self, room: Option<&Arc<ScanRoom>>) {
        self.gone.store(true, SeqCst);
        if let Some(room) = room {
            room.looks();
        }
    }
}

tokio::task_local! {
    /// The share of the question whose plan this task is making.
    pub static PLANNED_FOR: Arc<RoomShare>;
}

impl RoomShare {
    /// The share of the question whose plan is being made by this task,
    /// which its scans are made in; a scan made for no question has one of
    /// its own.
    pub fn of_the_plan() -> Arc<RoomShare> {
        RoomShare::planned_for().unwrap_or_default()
    }

    /// The share of the question whose plan this task is making, where it
    /// is making one.
    pub fn planned_for() -> Option<Arc<RoomShare>> {
        PLANNED_FOR.try_with(Arc::clone).ok()
    }

    /// Count `more` to what the question's plan is planned to read of the
    /// table told apart by `table`: files, row groups, rows, bytes, and
    /// the bytes at the most.
    pub fn plans(&self, table: usize, more: [u64; 5]) {
        let mut planned = self.planned.lock().expect("planned");
        let at = match planned.iter().position(|(of, _)| *of == table) {
            Some(at) => at,
            None => {
                planned.push((table, [0; 5]));
                planned.len() - 1
            }
        };
        for (sum, more) in planned[at].1.iter_mut().zip(more) {
            *sum += more;
        }
    }

    /// What the question's plan is planned to read of the table told
    /// apart by `table`, or of every table: files, row groups, rows,
    /// bytes, and the bytes at the most. Nothing of any other question's
    /// plan is in it.
    pub fn planned(&self, table: Option<usize>) -> [u64; 5] {
        let planned = self.planned.lock().expect("planned");
        planned.iter().filter(|(of, _)| table.is_none_or(|table| *of == table)).fold([0; 5], |mut sum, (_, planned)| {
            for (sum, planned) in sum.iter_mut().zip(planned) {
                *sum += planned;
            }
            sum
        })
    }

    /// The question's plan is made again, as when its table has moved:
    /// what the plan before was planned to read is not counted with it,
    /// and its scans are of a reading of their own, which the letting go
    /// of the one before does not mark. Where the work the question is
    /// asked by was let go of ([`RoomShare::let_go`]), that reading is
    /// gone from its start: no one waits for the rows of a plan made
    /// then.
    pub fn plans_again(&self) {
        self.planned.lock().expect("planned").clear();
        let reading: Arc<Reading> = Arc::default();
        *self.reading.lock().expect("reading") = reading.clone();
        // Looked at once the reading is in its place: whoever lets go of
        // the work in this moment finds this reading there, or has said
        // so by now. The race this order closes is with the work let go
        // of while a plan is made again ([`RoomShare::let_go`]), which
        // says so and then looks for the reading. Looked at first and
        // put in its place after, a letting go that came between the two
        // would mark the reading before this one and say so too late for
        // this look: the new plan's scans would have every turn.
        if self.left.load(SeqCst) {
            reading.let_go(None);
        }
    }

    /// The work the question is asked by is let go of, by whoever began
    /// it ([`crate::held::Leave`]): the reading of its plan is let go of
    /// now ([`Reading::let_go`]), with the line of `room` looked at, and
    /// a plan made for the question after this is of a reading that is
    /// gone.
    pub(crate) fn let_go(&self, room: Option<&Arc<ScanRoom>>) {
        // Said before the reading is looked for: the other half of the
        // order in [`RoomShare::plans_again`], and the same race. Looked
        // for first and said after, a plan made again between the two
        // would put its reading there unmarked and not find this said.
        self.left.store(true, SeqCst);
        self.reading().let_go(room);
    }

    /// The reading the scans of the plan being made, or just made, are of.
    pub fn reading(&self) -> Arc<Reading> {
        self.reading.lock().expect("reading").clone()
    }
}

/// The row groups that wait for room.
#[derive(Debug)]
struct Line {
    /// The questions with row groups waiting, each with its own in the
    /// order they came.
    waiting: Vec<Asks>,
    came: u64,
    /// When room was last given back with the line held, in the room's
    /// time.
    back: u64,
    /// The pieces taken to be stuck, and the room's count
    /// ([`ScanRoom::marked`]) below which the room given is of them.
    stuck: u64,
    stuck_below: u64,
    /// When the timer that is set falls due, in the room's time, and
    /// which it is: one set for a sooner time takes its place.
    timer: Option<u64>,
    timers: u64,
}

/// A question's row groups in the line.
#[derive(Debug)]
struct Asks {
    share: Arc<RoomShare>,
    waits: std::collections::VecDeque<Waits>,
}

#[derive(Debug)]
struct Waits {
    came: u64,
    /// When, in the room's time.
    since: u64,
    pieces: u32,
    /// The reading it is of: let go of, it has no turn ([`Line::passes`]).
    reading: Arc<Reading>,
    /// Told the room's count with its room ([`ScanRoom::marked`]). One
    /// that is passed is told nothing, and hears that from this going.
    go: tokio::sync::oneshot::Sender<u64>,
}

/// A timer for the line to be set: when it falls due, in the room's time,
/// and which it is.
#[derive(Debug)]
struct Due {
    at: u64,
    nth: u64,
}

impl Line {
    /// Give room to those whose turn it is, while there is room for them,
    /// by the rules of [`ScanRoom`]. What is returned is the timer to set
    /// for a turn that time alone brings, where none is set that falls
    /// due as soon ([`ScanRoom::set`]).
    fn turns(&mut self, room: &ScanRoom) -> Option<Due> {
        self.passes(room);
        let (now, most, passed_over) = (room.now(), u64::from(room.most), PASSED_OVER.as_micros() as u64);
        let sooner = |due: &mut Option<u64>, at: u64| *due = Some(due.map_or(at, |due| due.min(at)));
        let due = 'turns: loop {
            // The first that waits of each question, in the order of
            // their turns (rules 1 and 2).
            let mut turns: Vec<((u8, u64, u64, u64), usize, u64)> = self
                .waiting
                .iter()
                .enumerate()
                .map(|(at, asks)| {
                    let first = asks.waits.front().expect("a question in the line has a row group waiting");
                    let (held, given) = (asks.share.held.load(Relaxed), asks.share.given.load(Relaxed));
                    // Since its question was last given room, or since this one came.
                    let passed_since = given.max(first.since);
                    let turn = match now.saturating_sub(passed_since) > passed_over {
                        true => (0, passed_since, 0, first.came),
                        false => (1, held, given, first.came),
                    };
                    (turn, at, passed_since)
                })
                .collect();
            turns.sort_unstable();
            let mut due: Option<u64> = None;
            // Whether one waits that none after it may pass (rule 5).
            let mut none_pass = false;
            for ((class, ..), at, passed_since) in turns {
                let asks = &self.waiting[at];
                let first = asks.waits.front().expect("a question in the line has a row group waiting");
                let pieces = u64::from(first.pieces);
                // Rule 4: it waits for its own question's room.
                if pieces + asks.share.held.load(Relaxed) > most {
                    continue;
                }
                if none_pass {
                    // There is room for it, and it will be before the one
                    // none passes once it has been passed over for long
                    // enough: time alone brings that (rule 7).
                    if class == 1 && pieces <= room.free.load(SeqCst) {
                        sooner(&mut due, passed_since + passed_over + 1);
                    }
                    continue;
                }
                // Rule 3.
                if room.takes(first.pieces) {
                    self.give(room, at, now);
                    continue 'turns;
                }
                // Rule 6: what it needs is more than may yet be given back.
                if pieces > most.saturating_sub(self.stuck) {
                    continue;
                }
                let quiet_since = first.since.max(self.back);
                if now.saturating_sub(quiet_since) > passed_over {
                    // Nothing has been given back for so long while it
                    // waited: all that is held is taken to be stuck, and
                    // it needs more than the rest, for there was no room
                    // for it.
                    self.stuck = most.saturating_sub(room.free.load(SeqCst));
                    self.stuck_below = room.marked.fetch_add(1, SeqCst) + 1;
                    room.stuck.store(self.stuck, SeqCst);
                    continue;
                }
                // Rule 5, until that time comes (rule 7).
                none_pass = true;
                sooner(&mut due, quiet_since + passed_over + 1);
            }
            break due;
        };
        match due {
            Some(at) if self.timer.is_none_or(|set| at < set) => {
                self.timer = Some(at);
                self.timers += 1;
                Some(Due { at, nth: self.timers })
            }
            _ => None,
        }
    }

    /// Tell the first row group that waits of the question at `at` that
    /// it has its room, which was taken for it.
    fn give(&mut self, room: &ScanRoom, at: usize, now: u64) {
        let asks = &mut self.waiting[at];
        let next = asks.waits.pop_front().expect("a question in the line has a row group waiting");
        asks.share.held.fetch_add(u64::from(next.pieces), Relaxed);
        asks.share.given.store(now, Relaxed);
        if asks.waits.is_empty() {
            self.waiting.swap_remove(at);
        }
        room.waiting.fetch_sub(1, SeqCst);
        // One that has stopped waiting gives it back ([`Waiting`]).
        let _ = next.go.send(room.marked.load(SeqCst));
    }

    /// Take out of the line the row groups whose reading was let go of
    /// ([`Reading`]), each question's from the front: they came before
    /// those of a reading begun since. One that stands behind a row group
    /// that waits still has no turn there either, and goes when it comes
    /// to the front or when its task is ended.
    fn passes(&mut self, room: &ScanRoom) {
        self.waiting.retain_mut(|asks| {
            while asks.waits.front().is_some_and(|first| first.reading.is_gone()) {
                asks.waits.pop_front();
                room.waiting.fetch_sub(1, SeqCst);
            }
            !asks.waits.is_empty()
        });
    }

    /// Take the row group that came as `came`, of the question whose
    /// share is `share`, out of the line. Whether it was in it.
    fn leaves(&mut self, room: &ScanRoom, share: &Arc<RoomShare>, came: u64) -> bool {
        let Some(at) = self.waiting.iter().position(|asks| Arc::ptr_eq(&asks.share, share)) else { return false };
        let Some(nth) = self.waiting[at].waits.iter().position(|waits| waits.came == came) else { return false };
        self.waiting[at].waits.remove(nth);
        if self.waiting[at].waits.is_empty() {
            self.waiting.swap_remove(at);
        }
        room.waiting.fetch_sub(1, SeqCst);
        true
    }
}

/// The timer of a room's line ([`ScanRoom::set`]): it looks at the turns
/// when it falls due. One let go of before that, as a runtime that ends
/// lets go of its tasks, leaves the line free to set another.
struct Timer {
    room: std::sync::Weak<ScanRoom>,
    nth: u64,
    rang: bool,
    /// On the runtime the reader said ([`ScanRoom::answers_on`]).
    at_home: bool,
}

impl Timer {
    async fn rings(mut self, at: tokio::time::Instant) {
        tokio::time::sleep_until(at).await;
        let late = at.elapsed();
        self.rang = true;
        let Some(room) = self.room.upgrade() else { return };
        let due = {
            let mut line = room.line.lock().expect("room");
            // One set for a sooner time has taken its place.
            if line.timers != self.nth {
                return;
            }
            line.timer = None;
            line.turns(&room)
        };
        room.late_ns.fetch_add(late.as_nanos() as u64, Relaxed);
        room.set(due);
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        if self.rang {
            return;
        }
        let Some(room) = self.room.upgrade() else { return };
        // Home has ended: the next is set where the line is looked at.
        if self.at_home {
            room.home_gone.store(true, Relaxed);
        }
        let mut line = room.line.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if line.timers == self.nth {
            line.timer = None;
        }
    }
}

/// A row group that waits for room or has been given it and is not yet
/// counted among those read ([`Taken`]): one that stops waiting leaves the
/// line, or gives back what it was given.
struct Waiting<'a> {
    room: &'a Arc<ScanRoom>,
    pieces: u32,
    share: &'a Arc<RoomShare>,
    at: At,
    /// The room is the row group's own ([`Taken`]).
    taken: bool,
}

/// Where a row group that came for room is.
enum At {
    /// In the line, as the one that came so manieth, to be told when it
    /// has its room.
    Line(u64, tokio::sync::oneshot::Receiver<u64>),
    /// Given its room, at this count of the room's ([`ScanRoom::marked`]).
    Given(u64),
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if self.taken {
            return;
        }
        let marked = match &mut self.at {
            At::Given(marked) => *marked,
            At::Line(came, told) => {
                let left = {
                    let mut line = self.room.line.lock().expect("room");
                    // It may have been the one none might pass.
                    line.leaves(self.room, self.share, *came).then(|| line.turns(self.room))
                };
                match left {
                    Some(due) => return self.room.set(due),
                    // Given its room meanwhile, and told so; or passed, as
                    // one of a reading let go of, and given none.
                    None => match told.try_recv() {
                        Ok(marked) => marked,
                        Err(_) => return,
                    },
                }
            }
        };
        self.room.give_back(self.pieces, marked, self.share);
    }
}

impl ScanRoom {
    /// Room for `bytes`.
    pub fn of(bytes: usize) -> Arc<ScanRoom> {
        ScanRoom::watching(bytes, 0, || 0)
    }

    /// Room for `bytes`, in which no row group is started while another is
    /// being read and `memory` says the process holds more than `high`
    /// bytes. 0: whatever it holds.
    pub fn watching(bytes: usize, high: u64, memory: fn() -> u64) -> Arc<ScanRoom> {
        let most = (bytes as u64 / ROOM_PIECE).clamp(1, u64::from(u32::MAX)) as u32;
        Arc::new(ScanRoom {
            line: Mutex::new(Line { waiting: Vec::new(), came: 0, back: 0, stuck: 0, stuck_below: 0, timer: None, timers: 0 }),
            most,
            free: AtomicU64::new(u64::from(most)),
            waiting: AtomicU64::new(0),
            stuck: AtomicU64::new(0),
            marked: AtomicU64::new(1),
            held: AtomicU64::new(0),
            held_most: AtomicU64::new(0),
            waits: AtomicU64::new(0),
            wait_ns: AtomicU64::new(0),
            questions_most: AtomicU64::new(0),
            high,
            memory: crate::held::Memory::read_by(memory),
            eased: AtomicU64::new(0),
            eased_ns: AtomicU64::new(0),
            reading: AtomicU64::new(0),
            turn: tokio::sync::Mutex::new(()),
            turn_of_parts: tokio::sync::Mutex::new(()),
            began: tokio::time::Instant::now(),
            home: Default::default(),
            home_gone: Default::default(),
            late_ns: AtomicU64::new(0),
        })
    }

    /// Say which runtime the questions are answered on
    /// ([`crate::Engine::answers_on`]): the line's timer rings there from
    /// then on. Said once: a second saying changes nothing.
    pub fn answers_on(&self, runtime: tokio::runtime::Handle) {
        let _ = self.home.set(runtime);
    }

    /// The mark, see [`ScanRoom::watching`].
    pub fn high(&self) -> u64 {
        self.high
    }

    /// How long after it fell due the line's timer rang, in microseconds,
    /// summed over the times it rang. It rings on a thread of the runtime
    /// the reader said ([`ScanRoom::answers_on`]), and while those are all
    /// at other work the turn it brings waits for one of them: that wait
    /// is here. The runtime's own timers are a millisecond coarse, which
    /// is in it as well.
    pub fn late_us(&self) -> u64 {
        self.late_ns.load(Relaxed) / 1000
    }

    /// Count a row group among those being read, after waiting while the
    /// process holds more than the mark and another is being read.
    async fn eased(&self) {
        if self.high == 0 || self.memory.now() <= self.high {
            self.reading.fetch_add(1, Relaxed);
            return;
        }
        // Past the mark, and the only one: it goes on.
        let alone = || self.reading.compare_exchange(0, 1, Relaxed, Relaxed).is_ok();
        if alone() {
            return;
        }
        let began = Instant::now();
        self.eased.fetch_add(1, Relaxed);
        {
            let _turn = if crate::home::is_away() { &self.turn_of_parts } else { &self.turn }.lock().await;
            loop {
                if self.memory.now() <= self.high {
                    self.reading.fetch_add(1, Relaxed);
                    break;
                }
                if alone() {
                    break;
                }
                tokio::time::sleep(crate::held::Memory::EVERY).await;
            }
        }
        self.eased_ns.fetch_add(began.elapsed().as_nanos() as u64, Relaxed);
    }

    /// The bytes there is room for.
    pub fn most(&self) -> u64 {
        u64::from(self.most) * ROOM_PIECE
    }

    /// The bytes taken now, and the most that were taken at once.
    pub fn held(&self) -> u64 {
        self.held.load(Relaxed) * ROOM_PIECE
    }

    pub fn held_most(&self) -> u64 {
        self.held_most.load(Relaxed) * ROOM_PIECE
    }

    /// The bytes of the room that no row group has been given, and how
    /// many row groups wait for some now: with nothing read, all of it
    /// and none.
    pub fn free_and_waiting(&self) -> (u64, usize) {
        (self.free.load(SeqCst) * ROOM_PIECE, self.waiting.load(SeqCst) as usize)
    }

    /// The bytes of the room taken to be stuck now ([`ScanRoom`], rule 6).
    pub fn stuck(&self) -> u64 {
        self.stuck.load(SeqCst) * ROOM_PIECE
    }

    /// The room's time: microseconds since it was made, and never 0.
    fn now(&self) -> u64 {
        self.began.elapsed().as_micros() as u64 + 1
    }

    /// Take `pieces` of what is free, if there is as much.
    fn takes(&self, pieces: u32) -> bool {
        self.free.try_update(SeqCst, SeqCst, |free| free.checked_sub(u64::from(pieces))).is_ok()
    }

    /// For a test: all the room there is, held until what is returned is
    /// let go, as a question of its own holds it.
    #[cfg(test)]
    pub(crate) async fn all(self: &Arc<Self>) -> impl Send + 'static {
        self.take(u64::MAX, &Arc::default()).await
    }

    /// [`ScanRoom::take_of`], for a row group of the reading the question's
    /// plan is of now, which the tests of the turns do not let go of.
    #[cfg(test)]
    async fn take(self: &Arc<Self>, bytes: u64, share: &Arc<RoomShare>) -> Taken {
        self.take_of(bytes, share, &share.reading()).await.expect("room for a row group of a reading that none let go of")
    }

    /// Wait for room for `bytes` and take it, for a row group of
    /// `reading`, of the question whose share of the room `share` is. What
    /// needs more than all the room there is takes all of it, and is read
    /// alone. `None` where the reading was let go of ([`Reading`]): a row
    /// group that comes after that is given no room, and one that waited
    /// in the line is passed there.
    pub(crate) async fn take_of(self: &Arc<Self>, bytes: u64, share: &Arc<RoomShare>, reading: &Arc<Reading>) -> Option<Taken> {
        if reading.is_gone() {
            return None;
        }
        let pieces = bytes.div_ceil(ROOM_PIECE).clamp(1, u64::from(self.most)) as u32;
        // Read before the room is taken. Were the room held taken to be
        // stuck between the two, this row group's would be counted off
        // what is stuck when it is given back and was never counted in:
        // less is then held to be stuck than is, until the next half
        // second with nothing given back counts it again. Read after,
        // room counted stuck could be given back and never counted off.
        let marked = self.marked.load(SeqCst);
        // No row group waits and there is room: it is taken as it was
        // before there were turns, and counted to its question. One that
        // comes to wait at this moment counts itself before it looks at
        // what is free ([`ScanRoom::give_back`] has the other half).
        let at = match self.waiting.load(SeqCst) == 0 && self.takes(pieces) {
            true => {
                share.held.fetch_add(u64::from(pieces), Relaxed);
                At::Given(marked)
            }
            // It joins the line, and has its room at once if its turn is now.
            false => {
                let (came, told, due) = {
                    let mut line = self.line.lock().expect("room");
                    let (came, since, (go, told)) = (line.came, self.now(), tokio::sync::oneshot::channel());
                    line.came += 1;
                    self.waiting.fetch_add(1, SeqCst);
                    let waits = Waits { came, since, pieces, reading: reading.clone(), go };
                    match line.waiting.iter_mut().find(|asks| Arc::ptr_eq(&asks.share, share)) {
                        Some(asks) => asks.waits.push_back(waits),
                        None => {
                            line.waiting.push(Asks { share: share.clone(), waits: [waits].into() });
                            self.questions_most.fetch_max(line.waiting.len() as u64, Relaxed);
                        }
                    }
                    (came, told, line.turns(self))
                };
                self.set(due);
                At::Line(came, told)
            }
        };
        let mut waiting = Waiting { room: self, pieces, share, at, taken: false };
        let told = match &mut waiting.at {
            At::Line(_, told) => Some(told),
            At::Given(_) => None,
        };
        if let Some(told) = told {
            use tokio::sync::oneshot::error::TryRecvError;
            let marked = match told.try_recv() {
                Ok(marked) => marked,
                // Its reading was let go of as it came, and it is passed.
                Err(TryRecvError::Closed) => return None,
                Err(TryRecvError::Empty) => {
                    let began = Instant::now();
                    self.waits.fetch_add(1, Relaxed);
                    // It is told when it has its room, and its place in
                    // the line is not let go of before that: but where
                    // its reading is let go of, when it is passed and
                    // told nothing.
                    let marked = told.await.ok();
                    self.wait_ns.fetch_add(began.elapsed().as_nanos() as u64, Relaxed);
                    marked?
                }
            };
            waiting.at = At::Given(marked);
        }
        // Nothing waits between the row group being counted among those
        // read and `Taken`, which takes it out of the count again: one
        // that stops waiting here is in no count.
        self.eased().await;
        let held = self.held.fetch_add(u64::from(pieces), Relaxed) + u64::from(pieces);
        self.held_most.fetch_max(held, Relaxed);
        let marked = match waiting.at {
            At::Given(marked) => marked,
            At::Line(..) => unreachable!("a row group has its room before it is read"),
        };
        waiting.taken = true;
        Some(Taken { room: self.clone(), pieces, share: share.clone(), marked })
    }

    /// Look at the line, as when a reading is let go of ([`Reading::let_go`]):
    /// its row groups are passed, and room is given to those whose turn
    /// it then is. Asked as rows are let go of, wherever that is.
    fn looks(self: &Arc<Self>) {
        if self.waiting.load(SeqCst) == 0 {
            return;
        }
        let due = self.line.lock().unwrap_or_else(std::sync::PoisonError::into_inner).turns(self);
        self.set(due);
    }

    /// Give back `pieces` that a row group of the question whose share is
    /// `share` was given at the room's count `marked`, and give room to
    /// those whose turn it then is.
    fn give_back(self: &Arc<Self>, pieces: u32, marked: u64, share: &RoomShare) {
        share.held.fetch_sub(u64::from(pieces), Relaxed);
        self.free.fetch_add(u64::from(pieces), SeqCst);
        // No row group waits and no room is taken to be stuck: there are
        // no turns to take, and it is given back as it was before there
        // were any. One that comes to wait at this moment counted itself
        // before it looked at what is free, so it either is seen here or
        // saw this; and room is taken to be stuck only while one waits.
        if self.waiting.load(SeqCst) == 0 && self.stuck.load(SeqCst) == 0 {
            return;
        }
        let due = {
            let mut line = self.line.lock().expect("room");
            line.back = self.now();
            if line.stuck > 0 {
                // Of the room taken to be stuck, and it is not. No more is
                // stuck than is held, whatever was counted.
                let of_it = if marked < line.stuck_below { u64::from(pieces) } else { 0 };
                let held = u64::from(self.most).saturating_sub(self.free.load(SeqCst));
                line.stuck = line.stuck.saturating_sub(of_it).min(held);
                self.stuck.store(line.stuck, SeqCst);
            }
            line.turns(self)
        };
        self.set(due);
    }

    /// Set the line's timer where a look at the line asked for one
    /// ([`Line::turns`]): at home while there is one
    /// ([`ScanRoom::answers_on`]), and else on the runtime this is asked
    /// on. A long question's row group looks at the line from a thread of
    /// the long questions' own, and a timer set there rings when one of
    /// those threads is free to ring it, which with all of them at other
    /// work is late: the turn it brings is for whichever question waits,
    /// and a later look sets no timer that is not sooner. Set nowhere
    /// where there is no home and this is asked on no runtime, as when
    /// what a question held is let go of by a thread that is no
    /// runtime's: the turn it would have brought is then taken when room
    /// is next asked for or given back.
    ///
    /// A home that has ended lets go of the timer as it is given it,
    /// which is found here, and the timer is set where this is asked
    /// instead, as every one after it is. A home that ends while it has
    /// the timer lets go of it later, on a thread of its own, and that
    /// timer is lost as one set nowhere is: the reader's home ends when
    /// the reader does.
    fn set(self: &Arc<Self>, due: Option<Due>) {
        let Some(Due { at, nth }) = due else { return };
        // The room's time is a microsecond ahead of what has gone by.
        let rings = |at_home: bool| Timer { room: Arc::downgrade(self), nth, rang: false, at_home }.rings(self.began + std::time::Duration::from_micros(at));
        if let Some(home) = self.home.get().filter(|_| !self.home_gone.load(Relaxed)) {
            drop(home.spawn(rings(true)));
            if !self.home_gone.load(Relaxed) {
                return;
            }
            // Let go of unrung, which left the line with no timer
            // ([`Timer`]): unless another has been set since, or this one
            // is at home still and it was another that was let go of.
            let mut line = self.line.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if line.timers != nth || line.timer.is_some() {
                return;
            }
            line.timer = Some(at);
        }
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn(rings(false))),
            Err(_) => drop(rings(false)),
        }
    }
}

/// The bytes reading row group `row_group` of a file with `footer` is taken
/// to hold at once: of each column named in `columns` (every column when
/// there is no list), what is fetched of it, a page of it opened, its
/// dictionary, and [`BATCHES_HELD`] batches of its rows as they are in
/// memory, `at_once` rows each, or all the rows read if they are fewer. All
/// the row group's rows are read, or `chosen` of them: then no more pages
/// are fetched than rows are chosen, where the footer says where the pages
/// are. It is told from the footer alone, and is no more than an estimate.
///
/// A dictionary is in memory whole before the first row is read, however
/// few rows are, and twice while it is taken in ([`dictionary_of`]): the
/// page as it was opened, and what the rows are made from. It was not
/// counted before, and is small in most files. In one of a fleet whose
/// 50,000 pods each say a command line of their own it was 220 MB a row
/// group, of a file of 20: sixteen questions about the latest rows, counted
/// to hold 1.4 GiB, held 6 GiB of dictionaries.
///
/// And the rows are as long as the texts in them, not as what the file
/// keeps of texts that repeat.
pub fn held_reading(footer: &ParquetMetaData, row_group: usize, chosen: Option<u64>, columns: Option<&HashSet<String>>, at_once: u64) -> u64 {
    let Some(group) = footer.row_groups().get(row_group) else { return 0 };
    let rows = group.num_rows().max(1) as u64;
    let read = chosen.map_or(rows, |chosen| chosen.min(rows));
    let pages = footer.page_index_for_row_group(row_group);
    let (mut held, mut taken_in) = (0u64, 0u64);
    let at_once = read.min(BATCHES_HELD * at_once);
    for leaf in leaves_of(group, columns) {
        let column = group.column(leaf);
        let (stored, plain) = (column.compressed_size().max(0) as u64, column.uncompressed_size().max(0) as u64);
        let (kept, dictionary) = dictionary_of(column);
        let n_pages = pages.page_locations(leaf).map_or(0, |pages| pages.len() as u64);
        let fetched = match chosen {
            Some(_) if n_pages > read => kept + (stored - kept) * read / n_pages,
            _ => stored,
        };
        let of_rows = plain.saturating_sub(dictionary);
        let page = if n_pages > 0 { of_rows / n_pages } else { of_rows.min(1 << 20) };
        // Each value of a text has its place among the others beside it.
        let texts = Texts::of(footer, row_group, leaf, None).map_or(0, |texts| texts.most(at_once) + 4 * column.num_values().max(0) as u64 * at_once / rows);
        held += fetched + page + dictionary + texts.max((of_rows / rows).max(ROW_LEAST) * at_once);
        // The columns are read one after another: one dictionary at a time
        // is there twice.
        taken_in = taken_in.max(dictionary);
    }
    held + taken_in
}

/// The bytes the dictionary of `column` is stored in, and what it holds once
/// it is read, about; none of either where it has none. The footer says
/// where the dictionary ends and the pages of rows begin, and how large all
/// of it is opened, and not how large the dictionary is. Where every page of
/// rows is by the dictionary, what is not theirs is the dictionary's, and
/// they are no smaller opened than stored. Where the dictionary was given up
/// for a part of the rows, whose values are then written out as the
/// dictionary's are, it is as much of the whole as it is of what is stored.
fn dictionary_of(column: &parquet::file::metadata::ColumnChunkMetaData) -> (u64, u64) {
    let stored = column.compressed_size().max(0) as u64;
    let begins = column.dictionary_page_offset().filter(|begins| (0..column.data_page_offset()).contains(begins));
    let Some(kept) = begins.map(|begins| (column.data_page_offset() - begins) as u64).filter(|kept| *kept <= stored) else { return (0, 0) };
    let plain = column.uncompressed_size().max(0) as u64;
    let by_it = column.page_encoding_stats_mask().is_some_and(|encodings| encodings.encodings().all(|encoding| matches!(encoding, parquet::basic::Encoding::RLE_DICTIONARY | parquet::basic::Encoding::PLAIN_DICTIONARY)));
    match by_it {
        true => (kept, plain.saturating_sub(stored - kept).max(kept)),
        false => (kept, (plain as u128 * kept as u128 / stored.max(1) as u128) as u64),
    }
}

/// The bytes a scan fetches of row group `row_group` of a file with
/// `footer` to read the rows `access` says, of the columns named in
/// `columns` (every column when there is no list), before anything it
/// reads lets it pass a page by: of each column the pages that hold a row
/// read, with what the column keeps before its pages of rows, where the
/// footer says where the pages are, and all of the column where it does
/// not or every row is read. [`held_reading`] reckons what is held at once
/// from how many rows are read; this is told from which they are, since
/// rows that lie together are in a page or two of a column and as many
/// that lie apart are in all its pages.
pub fn fetched_reading(footer: &ParquetMetaData, row_group: usize, access: &RowGroupAccess, columns: Option<&HashSet<String>>) -> u64 {
    let Some(group) = footer.row_groups().get(row_group) else { return 0 };
    let chosen = match access {
        RowGroupAccess::Skip => return 0,
        RowGroupAccess::Scan => None,
        RowGroupAccess::Selection(chosen) => Some(chosen),
    };
    let pages = footer.page_index_for_row_group(row_group);
    let mut fetched = 0u64;
    for (leaf, column) in group.columns().iter().enumerate() {
        if columns.is_some_and(|columns| !column.column_path().parts().first().is_some_and(|root| columns.contains(root))) {
            continue;
        }
        let stored = column.compressed_size().max(0) as u64;
        fetched += match (chosen, pages.page_locations(leaf)) {
            (Some(chosen), Some(pages)) => {
                let held: u64 = chosen.scan_ranges(pages).iter().map(|page| (page.end - page.start) as u64).sum();
                let all: u64 = pages.iter().map(|page| page.compressed_page_size.max(0) as u64).sum();
                if held == 0 { 0 } else { held + stored.saturating_sub(all) }
            }
            _ => stored,
        };
    }
    fetched
}

#[derive(Debug)]
pub struct Factory {
    store: Arc<dyn ObjectStore>,
    footers: Arc<Footers>,
    room: Option<Arc<ScanRoom>>,
    columns: Option<Arc<HashSet<String>>>,
    /// What the question the scan is of holds of the room.
    share: Arc<RoomShare>,
    /// The reading the scan is of.
    reading: Arc<Reading>,
    /// What the scan's plan is counted to hold, given back with it.
    #[allow(dead_code)]
    held: Option<datafusion::execution::memory_pool::MemoryReservation>,
}

/// Beside each file a scan is given, the row group of it that is read: the
/// scan's reader waits for the room of that one, and of as many of its rows
/// as are `chosen` where not all are.
#[derive(Debug, Clone)]
pub(crate) struct Reads {
    pub row_group: usize,
    pub chosen: Option<u64>,
    /// The long rows of the whole scan, where it has any: the same beside
    /// every file.
    pub long: Option<Arc<crate::provider::LongRows>>,
    /// How long its other texts are, which is looked up when it is asked.
    pub texts: Arc<crate::provider::ShortTexts>,
}

impl Factory {
    pub fn new(store: Arc<dyn ObjectStore>, footers: Arc<Footers>) -> Self {
        Factory { store, footers, room: None, columns: None, share: Arc::default(), reading: Arc::default(), held: None }
    }

    /// The same, reading a row group when `room` has room for what reading
    /// `columns` of it holds: every column when there is no list. Its row
    /// groups take their turns as those of the question whose plan is
    /// being made ([`RoomShare::of_the_plan`]), and they and its reads of
    /// the store are of that plan's reading ([`Reading`]): let go of, they
    /// have no turn.
    pub fn waiting_for(self, room: Option<Arc<ScanRoom>>, columns: Option<HashSet<String>>) -> Self {
        let Factory { store, footers, held, .. } = self;
        let share = RoomShare::of_the_plan();
        let reading = share.reading();
        Factory { store: Arc::new(crate::store::Scanning::new(store, reading.clone())), footers, room, columns: columns.map(Arc::new), share, reading, held }
    }

    /// The same, with what its scan's plan is counted to hold.
    pub(crate) fn holding(self, held: Option<datafusion::execution::memory_pool::MemoryReservation>) -> Self {
        Factory { held, ..self }
    }
}

impl ParquetFileReaderFactory for Factory {
    fn create_reader(
        &self,
        _partition_index: usize,
        file: PartitionedFile,
        _metadata_size_hint: Option<usize>,
        _metrics: &ExecutionPlanMetricsSet,
    ) -> datafusion::error::Result<Box<dyn AsyncFileReader + Send>> {
        let admission = self.room.as_ref().map(|room| Admission {
            room: room.clone(),
            share: self.share.clone(),
            reading: self.reading.clone(),
            columns: self.columns.clone(),
            at_once: file.extension::<Reads>().and_then(|reads| reads.long.as_ref()).map_or(BATCH_ROWS, |long| long.at_once() as u64),
            reads: file.extension::<Reads>().map(|reads| vec![(reads.row_group, reads.chosen)]),
            taken: None,
        });
        // What the scan reads of its maps of attributes by key alone,
        // where it said so ([`crate::short::ByKey`]).
        let asked = file.extension::<Arc<crate::short::Asked>>().cloned();
        Ok(Box::new(Reader { store: self.store.clone(), location: file.object_meta.location.clone(), size: file.object_meta.size, footers: self.footers.clone(), admission, asked }))
    }
}

struct Reader {
    store: Arc<dyn ObjectStore>,
    location: Path,
    size: u64,
    footers: Arc<Footers>,
    /// With room to wait for: see [`ScanRoom`].
    admission: Option<Admission>,
    /// The maps of attributes the scan reads by key alone, with the keys.
    asked: Option<Arc<crate::short::Asked>>,
}

/// What a file's reader waits for before it reads, and holds until it is
/// let go.
struct Admission {
    room: Arc<ScanRoom>,
    share: Arc<RoomShare>,
    reading: Arc<Reading>,
    columns: Option<Arc<HashSet<String>>>,
    /// How many rows it hands on at one time.
    at_once: u64,
    /// The row groups it reads, each with how many of its rows where they
    /// are chosen. `None`: all of them, whole.
    reads: Option<Vec<(usize, Option<u64>)>>,
    taken: Option<Taken>,
}

impl Reader {
    /// Wait for the room reading this file's row groups takes, the first
    /// time anything of them is fetched. They are read one after another,
    /// so the room is what the one that holds the most takes, taken once.
    async fn admit(&mut self) -> Result<()> {
        if !self.admission.as_ref().is_some_and(|admission| admission.taken.is_none()) {
            return Ok(());
        }
        // As it is read: a map read from a file's copy of its short
        // entries holds what the copy does, not what the map does.
        let footer = self.footer().await?;
        let Some(admission) = self.admission.as_mut() else { return Ok(()) };
        let columns = admission.columns.as_deref();
        let most = match &admission.reads {
            Some(reads) => reads.iter().map(|&(row_group, chosen)| held_reading(&footer, row_group, chosen, columns, admission.at_once)).max(),
            None => (0..footer.num_row_groups()).map(|row_group| held_reading(&footer, row_group, None, columns, admission.at_once)).max(),
        };
        // No room for a row group of a reading that was let go of: no one
        // waits for its rows, and what asks here is about to be ended.
        let taken = admission.room.take_of(most.unwrap_or(0), &admission.share, &admission.reading).await;
        admission.taken = Some(taken.ok_or_else(|| ParquetError::General("the question this row group was to be read for is gone".to_string()))?);
        Ok(())
    }

    /// The file's footer as this scan reads it ([`Footers::by_key`]).
    async fn footer(&self) -> Result<Arc<ParquetMetaData>> {
        let footer = self.footers.of_file(self.store.clone(), &self.location, self.size).await?.whole;
        Ok(match &self.asked {
            Some(asked) => self.footers.by_key(&self.location, footer, asked),
            None => footer,
        })
    }
}

fn external(err: object_store::Error) -> ParquetError {
    ParquetError::External(Box::new(err))
}

struct Ranges<'a> {
    store: &'a dyn ObjectStore,
    location: &'a Path,
}

impl MetadataFetch for Ranges<'_> {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes>> {
        async move { self.store.get_range(self.location, range).await.map_err(external) }.boxed()
    }
}

impl AsyncFileReader for Reader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes>> {
        async move {
            self.admit().await?;
            let started = std::time::Instant::now();
            let bytes = match &self.footers.slices {
                Some(slices) => slices.read(self.store.as_ref(), &self.location, std::slice::from_ref(&range), 0, |_| self.footers.keeps(&range)).await.map(|mut all| all.pop().unwrap_or_default()),
                None => self.store.get_range(&self.location, range).await,
            }
            .map_err(external);
            self.footers.scan_reads.fetch_add(1, Relaxed);
            self.footers.scan_read_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
            bytes
        }
        .boxed()
    }

    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, Result<Vec<Bytes>>> {
        async move {
            self.admit().await?;
            let started = std::time::Instant::now();
            let bytes = match &self.footers.slices {
                Some(slices) => slices.read(self.store.as_ref(), &self.location, &ranges, object_store::OBJECT_STORE_COALESCE_DEFAULT, |i| self.footers.keeps(&ranges[i])).await,
                None => self.store.get_ranges(&self.location, &ranges).await,
            }
            .map_err(external);
            self.footers.scan_reads.fetch_add(1, Relaxed);
            self.footers.scan_read_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
            bytes
        }
        .boxed()
    }

    fn get_metadata<'a>(&'a mut self, _options: Option<&'a ArrowReaderOptions>) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>> {
        async move { self.footer().await }.boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, FixedSizeBinaryArray, Int64Array, MapBuilder, RecordBatch, StringArray, StringBuilder};
    use arrow::datatypes::Field;
    use object_store::memory::InMemory;
    use object_store::PutPayload;
    use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelector};
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};

    /// A thousand rows in four row groups of five pages: a time, a name, a
    /// text, an id and a map.
    fn file() -> (RecordBatch, Bytes) {
        let rows = 1000i64;
        let mut attrs = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        for row in 0..rows {
            attrs.keys().append_value("k");
            attrs.values().append_value(format!("v{row}"));
            attrs.append(true).unwrap();
        }
        let attrs = attrs.finish();
        let ids: Vec<[u8; 8]> = (0..rows).map(|row| (row as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15).to_be_bytes()).collect();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("at", Arc::new(Int64Array::from_iter_values(0..rows))),
            ("name", Arc::new(StringArray::from_iter_values((0..rows).map(|row| format!("svc-{}", row / 100))))),
            ("body", Arc::new(StringArray::from_iter_values((0..rows).map(|row| format!("line {row} of the text"))))),
            ("id", Arc::new(FixedSizeBinaryArray::try_from_iter(ids.iter()).unwrap())),
            ("attrs", Arc::new(attrs)),
        ];
        let schema = Arc::new(Schema::new(columns.iter().map(|(name, column)| Field::new(*name, column.data_type().clone(), false)).collect::<Vec<_>>()));
        let batch = RecordBatch::try_new(schema.clone(), columns.into_iter().map(|(_, column)| column).collect()).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(250))
            .set_data_page_row_count_limit(50)
            .set_write_batch_size(50)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        (batch, Bytes::from(out))
    }

    /// A page of a data file may carry a checksum of its bytes, which no
    /// writer of this program gives one. Of a page that does, bytes that are
    /// not what was written are refused, where without it they are read.
    #[test]
    fn a_page_that_carries_a_checksum_is_held_to_it() {
        use parquet::column::page::{Page, PageReader};
        use parquet::file::serialized_reader::SerializedPageReader;
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new("n", DataType::Int64, false)]));
        let rows = arrow::array::RecordBatch::try_new(schema.clone(), vec![Arc::new(arrow::array::Int64Array::from_iter_values(0..1000))]).unwrap();
        let mut file = Vec::new();
        let how = parquet::file::properties::WriterProperties::builder().set_dictionary_enabled(false).build();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut file, schema, Some(how)).unwrap();
        writer.write(&rows).unwrap();
        let footer = writer.close().unwrap();
        let column = footer.row_group(0).column(0);
        let (from, len) = column.byte_range();
        let chunk = &file[from as usize..(from + len) as usize];
        // The header of its one page: the kind of page and its two lengths,
        // a number each, and what is said of a page of its kind. The checksum
        // goes between, which has the field after it one nearer.
        let mut at = 0;
        for _ in 0..3 {
            assert_eq!(chunk[at], 0x15);
            at += 1 + chunk[at + 1..].iter().position(|byte| byte & 0x80 == 0).unwrap() + 1;
        }
        assert_eq!(chunk[at], 0x2c);
        let page = &chunk[chunk.len() - 8000..];
        let sum = crc32fast::hash(page) as i32;
        let (mut number, mut left) = (vec![0x15], ((sum << 1) ^ (sum >> 31)) as u32);
        while left >= 0x80 {
            number.push(left as u8 | 0x80);
            left >>= 7;
        }
        number.push(left as u8);
        let summed = [&chunk[..at], &number, &[0x1c], &chunk[at + 1..]].concat();
        let read = |chunk: Vec<u8>| {
            let column = column.clone().into_builder().set_data_page_offset(0).set_total_compressed_size(chunk.len() as i64).build().unwrap();
            let page = SerializedPageReader::new(Arc::new(Bytes::from(chunk)), &column, 1000, None).unwrap().get_next_page();
            page.map(|page| match page {
                Some(Page::DataPage { buf, .. }) => buf,
                other => panic!("{other:?}"),
            })
        };
        assert!(read(chunk.to_vec()).unwrap() == page && read(summed.clone()).unwrap() == page);
        for (mut damaged, refused) in [(chunk.to_vec(), false), (summed, true)] {
            let last = damaged.len() - 1000;
            damaged[last] ^= 4;
            match read(damaged) {
                Ok(read) => assert!(!refused && read != page),
                Err(why) => assert!(refused && why.to_string().contains("CRC"), "{why}"),
            }
        }
    }

    #[tokio::test]
    async fn a_footer_let_go_is_made_again_from_what_was_kept_of_it() {
        let (batch, bytes) = file();
        // The time and the name: not the text, the id, or the map's keys and values.
        let leaves = narrowing_leaves(&batch.schema(), "body");
        assert_eq!(leaves, [0, 1]);
        let store = InMemory::new();
        let path = Path::from("data/a.parquet");
        store.put(&path, PutPayload::from(bytes.clone())).await.unwrap();
        let size = bytes.len() as u64;

        let all = Footers::new(1 << 10).get(&store, &path, size).await.unwrap();
        let footers = Footers::new(1 << 10).compact(leaves);
        let first = footers.get(&store, &path, size).await.unwrap();
        assert_eq!(first.num_row_groups(), 4);
        for group in 0..4 {
            for leaf in 0..6 {
                let (narrow, whole) = (first.page_index().unwrap(), all.page_index().unwrap());
                // Where the pages are: of every column.
                assert!(narrow.page_locations(group, leaf).is_some_and(|pages| pages.len() == 5));
                assert_eq!(narrow.page_locations(group, leaf), whole.page_locations(group, leaf));
                // What their values are: of the columns that narrow a question.
                assert_eq!(narrow.column_index(group, leaf).is_some(), leaf < 2, "column {leaf}");
                assert_eq!(first.row_group(group).column(leaf).statistics().is_some(), leaf < 2, "column {leaf}");
                assert!(whole.column_index(group, leaf).is_some() && all.row_group(group).column(leaf).statistics().is_some());
            }
        }
        assert!(first.memory_size() < all.memory_size());
        // It is packed beside the ask that read it.
        while footers.packed().0 == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!((footers.packed().0, footers.read.load(Relaxed)), (1, 1));
        let (_, _, whole, packed) = footers.asked().pop().unwrap();
        assert_eq!(footers.held(), (1, (whole + packed) as u64));
        assert!(packed * 4 < whole, "{packed} bytes packed of {whole}");
        // Its size was counted when it was made and is said the same after.
        assert_eq!((whole, footers.asked().pop().unwrap().2), (first.memory_size(), whole));

        // Let go: what is packed stays, and the footer is made from it, the same.
        // What a scan read is out of the cache, and is freed after the
        // cache's lock, where what was let go of is dropped: nobody who
        // asks the cache for a footer waits for the freeing.
        // (What packed it holds it a moment longer than it takes to pack.)
        while Arc::strong_count(&first) > 2 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let gone = footers.hold_packed(|_| true);
        assert_eq!((footers.held(), footers.packed().0), ((0, packed as u64), 1));
        assert!(footers.held.try_lock().is_ok() && Arc::strong_count(&first) == 2, "freed under the cache's lock");
        drop(gone);
        assert_eq!(Arc::strong_count(&first), 1);
        assert_eq!(footers.asked().pop().unwrap().2, 0);
        let again = footers.get(&store, &path, size).await.unwrap();
        // Made again, its size is counted again: not what the first took.
        assert_eq!(footers.asked().pop().unwrap().2, again.memory_size());
        assert_eq!((footers.read.load(Relaxed), footers.unpacked.load(Relaxed), footers.held().0), (1, 1, 1));
        assert!(!Arc::ptr_eq(&first, &again));
        assert_eq!(again.file_metadata().num_rows(), 1000);
        // Either way it says what its rows hold, and that any number of
        // them can be read at one time.
        assert!(!siglake::room::wide(&first) && !siglake::room::wide(&again));
        for group in 0..4 {
            let (a, b) = (first.row_group(group), again.row_group(group));
            assert_eq!((a.num_rows(), a.total_byte_size(), a.file_offset()), (b.num_rows(), b.total_byte_size(), b.file_offset()));
            for leaf in 0..6 {
                let (a, b) = (a.column(leaf), b.column(leaf));
                assert_eq!(
                    (a.byte_range(), a.data_page_offset(), a.dictionary_page_offset(), a.num_values(), a.compression(), a.statistics()),
                    (b.byte_range(), b.data_page_offset(), b.dictionary_page_offset(), b.num_values(), b.compression(), b.statistics())
                );
                let (a, b) = (first.page_index().unwrap(), again.page_index().unwrap());
                assert_eq!(a.page_locations(group, leaf), b.page_locations(group, leaf));
                assert_eq!(a.column_index(group, leaf), b.column_index(group, leaf));
            }
        }
        // Rows are read with it as with the first, pages passed by.
        let selection = RowSelection::from(vec![RowSelector::skip(333), RowSelector::select(5), RowSelector::skip(400), RowSelector::select(3), RowSelector::skip(259)]);
        let read = |footer: &Arc<ParquetMetaData>| {
            let metadata = ArrowReaderMetadata::try_new(footer.clone(), ArrowReaderOptions::new()).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(bytes.clone(), metadata).with_row_selection(selection.clone()).build().unwrap();
            let batches = reader.collect::<std::result::Result<Vec<_>, _>>().unwrap();
            arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
        };
        let expected = arrow::compute::concat_batches(&batch.schema(), &[batch.slice(333, 5), batch.slice(738, 3)]).unwrap();
        for footer in [&all, &first, &again] {
            assert_eq!(read(footer).columns(), expected.columns());
        }

        // Let go altogether: read from the store again. Freed after the
        // cache's lock as well, both its forms.
        assert_eq!(Arc::strong_count(&again), 2);
        let gone = footers.retain(|_| false);
        assert_eq!((footers.held().0, footers.packed().0), (0, 0));
        assert!(footers.held.try_lock().is_ok() && Arc::strong_count(&again) == 2, "freed under the cache's lock");
        drop(gone);
        assert_eq!(Arc::strong_count(&again), 1);
        footers.get(&store, &path, size).await.unwrap();
        assert_eq!((footers.read.load(Relaxed), footers.unpacked.load(Relaxed)), (2, 1));
        // And one let go before it was packed is read again as well.
        let unpacked = Footers::new(1 << 10).compact(vec![0, 1]);
        unpacked.get(&store, &path, size).await.unwrap();
        drop(unpacked.hold_packed(|_| true));
        unpacked.get(&store, &path, size).await.unwrap();
        assert_eq!(unpacked.read.load(Relaxed) + unpacked.unpacked.load(Relaxed), 2);

        // Read whole, nothing is kept packed and letting go lets go of all.
        let whole = Footers::new(1 << 10);
        whole.get(&store, &path, size).await.unwrap();
        assert_eq!((whole.held().0, whole.packed().0), (1, 0));
        drop(whole.hold_packed(|_| true));
        assert!(whole.asked().is_empty());
    }

    #[test]
    fn narrowing_leaves_matches_parquet_leaf_positions_across_shapes() {
        use arrow::datatypes::Field;
        use parquet::arrow::ArrowSchemaConverter;
        use siglake::batch::Shape;

        let leaf_names = |schema: &Schema| -> Vec<Vec<String>> {
            ArrowSchemaConverter::new()
                .convert(schema)
                .unwrap()
                .columns()
                .iter()
                .map(|col| col.path().parts().to_vec())
                .collect()
        };

        for shape in [Shape::Otel, Shape::Traces, Shape::Metrics] {
            let schema = shape.schema();
            let text = shape.text_column().0;
            let leaves = narrowing_leaves(&schema, text);
            let paths = leaf_names(&schema);
            let expected: Vec<usize> = schema
                .fields()
                .iter()
                .filter(|f| !f.data_type().is_nested() && !is_bytes(f.data_type()) && f.name() != text)
                .map(|f| paths.iter().position(|path| path.as_slice() == [f.name().as_str()]).unwrap())
                .collect();
            assert_eq!(leaves, expected, "shape {shape:?}");

            let kept_names: HashSet<&str> = leaves.iter().map(|&at| paths[at][0].as_str()).collect();
            assert!(!kept_names.contains(text), "shape {shape:?} should skip text column {text}");
            match shape {
                Shape::Traces => {
                    for name in [siglake::spans::col::DROPPED_EVENTS_COUNT, siglake::spans::col::DROPPED_LINKS_COUNT, siglake::spans::col::DURATION_NS, siglake::batch::col::SERVICE_NAME, siglake::batch::col::SCOPE_NAME] {
                        assert!(kept_names.contains(name), "traces missing {name}");
                    }
                    for name in [siglake::spans::col::EVENTS, siglake::spans::col::LINKS, siglake::batch::col::TRACE_ID, siglake::batch::col::SPAN_ID, siglake::spans::col::PARENT_SPAN_ID] {
                        assert!(!kept_names.contains(name), "traces kept {name}");
                    }
                }
                Shape::Metrics => {
                    for name in [
                        siglake::batch::col::SERVICE_NAME,
                        siglake::batch::col::RESOURCE_SCHEMA_URL,
                        siglake::batch::col::SCOPE_SCHEMA_URL,
                        siglake::batch::col::SCOPE_NAME,
                        siglake::batch::col::SCOPE_VERSION,
                        siglake::points::col::VALUE_DOUBLE,
                        siglake::points::col::IS_MONOTONIC,
                    ] {
                        assert!(kept_names.contains(name), "metrics missing {name}");
                    }
                    for name in [
                        siglake::points::col::EXEMPLARS,
                        siglake::points::col::EXPLICIT_BOUNDS,
                        siglake::points::col::BUCKET_COUNTS,
                        siglake::points::col::QUANTILES,
                    ] {
                        assert!(!kept_names.contains(name), "metrics kept {name}");
                    }
                }
                Shape::Otel => {}
            }
        }

        // General nested Arrow types: LargeList, FixedSizeList, Struct, Dictionary, RunEndEncoded.
        let nested_struct = DataType::Struct(
            vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Utf8, true),
                Field::new(
                    "m",
                    DataType::Map(
                        Arc::new(Field::new(
                            "key_value",
                            DataType::Struct(vec![Field::new("key", DataType::Utf8, false), Field::new("value", DataType::Utf8, true)].into()),
                            false,
                        )),
                        false,
                    ),
                    false,
                ),
            ]
            .into(),
        );
        let synthetic = Schema::new(vec![
            Field::new("text_col", DataType::Utf8, false),
            Field::new("large_list", DataType::LargeList(Arc::new(Field::new("item", nested_struct.clone(), true))), true),
            Field::new("fixed_list", DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int64, false)), 2), false),
            Field::new("dict_scalar", DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int32)), false),
            Field::new("dict_bytes", DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)), false),
            Field::new("dict_struct", DataType::Dictionary(Box::new(DataType::Int32), Box::new(nested_struct)), false),
            Field::new("ree_text", DataType::RunEndEncoded(Arc::new(Field::new("run_ends", DataType::Int32, false)), Arc::new(Field::new("values", DataType::Utf8, true))), true),
            Field::new("trailing_metric", DataType::Float64, false),
        ]);
        let paths = leaf_names(&synthetic);
        let leaves = narrowing_leaves(&synthetic, "text_col");
        let expected: Vec<usize> = ["dict_scalar", "ree_text", "trailing_metric"]
            .into_iter()
            .map(|name| paths.iter().position(|path| path.as_slice() == [name]).unwrap())
            .collect();
        assert_eq!(leaves, expected);
    }

    #[tokio::test]
    async fn compacted_footers_preserve_stats_after_nested_lists_for_traces_and_metrics() {
        use siglake::batch::Shape;
        use siglake::parquet_out::{encode, writer_properties, ParquetOptions};

        let opts = ParquetOptions { row_group_rows: 500, page_rows: 100, ..ParquetOptions::default() };
        for (shape, batch, expected_kept) in [
            (
                Shape::Traces,
                siglake::spangen::generated(2_000, 3),
                vec![
                    siglake::spans::col::DROPPED_EVENTS_COUNT,
                    siglake::spans::col::DROPPED_LINKS_COUNT,
                    siglake::batch::col::SERVICE_NAME,
                    siglake::batch::col::SCOPE_NAME,
                ],
            ),
            (
                Shape::Metrics,
                siglake::pointgen::generated(2_000, 3).0,
                vec![
                    siglake::batch::col::SERVICE_NAME,
                    siglake::batch::col::RESOURCE_SCHEMA_URL,
                    siglake::batch::col::SCOPE_SCHEMA_URL,
                    siglake::batch::col::SCOPE_NAME,
                    siglake::batch::col::SCOPE_VERSION,
                ],
            ),
        ] {
            let schema = shape.schema();
            let text = shape.text_column().0;
            let leaves = narrowing_leaves(&schema, text);
            let props = writer_properties(&opts, shape).unwrap();
            let encoded = encode(&batch, &props, 0, Vec::new()).unwrap();
            let store = InMemory::new();
            let path = Path::from(format!("data/{shape}.parquet"));
            let size = encoded.bytes.len() as u64;
            store.put(&path, PutPayload::from(encoded.bytes)).await.unwrap();

            let whole = Footers::new(1 << 10).get(&store, &path, size).await.unwrap();
            let compact = Footers::new(1 << 10).compact(leaves.clone()).get(&store, &path, size).await.unwrap();
            let file_cols = compact.file_metadata().schema_descr().columns();
            let kept_set: HashSet<usize> = leaves.iter().copied().collect();

            let mut stripped_nested = 0usize;
            for (leaf, col) in file_cols.iter().enumerate() {
                let path_parts = col.path().parts();
                let top = path_parts[0].as_str();
                if kept_set.contains(&leaf) {
                    assert_eq!(compact.row_group(0).column(leaf).statistics(), whole.row_group(0).column(leaf).statistics(), "{shape}: {path_parts:?}");
                    assert_eq!(
                        compact.page_index().unwrap().column_index(0, leaf),
                        whole.page_index().unwrap().column_index(0, leaf),
                        "{shape}: {path_parts:?}"
                    );
                } else {
                    assert!(compact.row_group(0).column(leaf).statistics().is_none(), "{shape}: {path_parts:?} unexpectedly kept chunk stats");
                    assert!(compact.page_index().unwrap().column_index(0, leaf).is_none(), "{shape}: {path_parts:?} unexpectedly kept column index");
                }
                if top == siglake::spans::col::EVENTS || top == siglake::spans::col::LINKS || top == siglake::points::col::EXEMPLARS || top == text {
                    assert!(!kept_set.contains(&leaf), "{shape}: {path_parts:?} should not be in narrowing_leaves");
                    if top != text && (0..whole.num_row_groups()).any(|rg| whole.row_group(rg).column(leaf).statistics().is_some()) {
                        stripped_nested += 1;
                    }
                }
            }
            assert!(stripped_nested > 0, "{shape}: expected nested list leaves to have stats before compaction");
            for name in expected_kept {
                let leaf = file_cols.iter().position(|col| col.path().parts() == [name]).unwrap();
                assert!(compact.row_group(0).column(leaf).statistics().is_some(), "{shape}: {name} missing row-group statistics");
                assert!(compact.page_index().unwrap().column_index(0, leaf).is_some(), "{shape}: {name} missing column index");
            }
        }
    }

    /// The room a row group that waited is given: one left waiting fails
    /// its test and does not hold it up. The tests of the turns are on a
    /// clock that is stepped: a wait in them is as long as it says to the
    /// millisecond, whatever the machine is doing, and none is without an
    /// end.
    async fn in_turn(waiting: tokio::task::JoinHandle<Taken>) -> Taken {
        tokio::time::timeout(std::time::Duration::from_secs(60), waiting).await.expect("room for the row group whose turn it is").unwrap()
    }

    /// Told by its waits: until so many row groups have begun to wait.
    /// No time goes by meanwhile, and one that never does fails its test.
    async fn waits(room: &ScanRoom, many: u64) {
        for _ in 0..100_000 {
            if room.waits.load(Relaxed) >= many {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("{} row groups began to wait, of {many}", room.waits.load(Relaxed));
    }

    /// What is free of the room, in pieces.
    fn free(room: &ScanRoom) -> u64 {
        room.free_and_waiting().0 / ROOM_PIECE
    }

    /// A runtime of one thread, as the reader's, or the long questions'
    /// own where they have one thread.
    fn one_thread() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap()
    }

    /// Keep the one thread of `runtime` at other work until what is
    /// returned is let go of: nothing given to that runtime is run
    /// meanwhile, no task and no timer.
    fn kept_at_other_work(runtime: &tokio::runtime::Runtime) -> std::sync::mpsc::Sender<()> {
        let (free, kept) = std::sync::mpsc::channel::<()>();
        let (there, at_it) = std::sync::mpsc::channel();
        runtime.spawn(async move {
            let _ = there.send(());
            let _ = kept.recv();
        });
        at_it.recv().unwrap();
        free
    }

    /// Until `there` says so. The tests of two runtimes go by the
    /// machine's clock, since a stepped clock is one runtime's: what they
    /// wait for is there in a fraction of the time allowed, or never.
    fn until(what: &str, there: impl Fn() -> bool) {
        let began = std::time::Instant::now();
        while !there() {
            assert!(began.elapsed() < std::time::Duration::from_secs(5), "{what}");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_row_groups_that_wait_for_room_take_turns_by_question() {
        let a_while = std::time::Duration::from_millis(20);
        let room = ScanRoom::of(64 << 10);
        let (long, short): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let waiting = |bytes: u64, share: &Arc<RoomShare>| {
            let (room, share) = (room.clone(), share.clone());
            tokio::spawn(async move { room.take(bytes, &share).await })
        };
        // A question with many row groups to read holds what there is room
        // for, and three more of its row groups wait.
        let first = room.take(40 << 10, &long).await;
        let more = [waiting(40 << 10, &long), waiting(40 << 10, &long), waiting(40 << 10, &long)];
        waits(&room, 3).await;
        assert_eq!((room.free_and_waiting().1, room.questions_most.load(Relaxed)), (3, 1));
        // Another question's row group, which there is room for, is read
        // at once: it does not stand behind the three.
        let one = tokio::time::timeout(a_while, room.take(16 << 10, &short)).await.expect("a turn for the question that holds nothing");
        assert_eq!((room.held(), room.waits.load(Relaxed), room.questions_most.load(Relaxed)), (56 << 10, 3, 2));
        // Its next has the next turn, for it still holds the less, and
        // waits for room: 8 KiB are free.
        let next = waiting(16 << 10, &short);
        waits(&room, 4).await;
        // The first question's row group ends. It holds nothing now, so
        // the turn is its own, and its row groups go as they came.
        drop(first);
        let [second, third, fourth] = more;
        let second = in_turn(second).await;
        tokio::time::sleep(a_while).await;
        assert!(!next.is_finished() && !third.is_finished());
        assert_eq!(room.held(), 56 << 10);
        // The other's ends, and the turn is the other's again.
        drop(one);
        let next = in_turn(next).await;
        drop(second);
        let third = in_turn(third).await;
        tokio::time::sleep(a_while).await;
        assert!(!fourth.is_finished());
        drop((next, third));
        drop(in_turn(fourth).await);
        assert_eq!((room.held(), room.held_most()), (0, 56 << 10));
        assert_eq!((long.held.load(Relaxed), short.held.load(Relaxed), room.free_and_waiting()), (0, 0, (64 << 10, 0)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_question_passed_over_too_long_has_the_next_turn_whatever_it_holds() {
        let room = ScanRoom::of(64 << 10);
        let long: Arc<RoomShare> = Arc::default();
        let waiting = |bytes: u64, share: &Arc<RoomShare>| {
            let (room, share) = (room.clone(), share.clone());
            tokio::spawn(async move { room.take(bytes, &share).await })
        };
        // A question that holds most of the room waits for more, and other
        // questions come one after another, each holding nothing.
        let held = [room.take(24 << 10, &long).await, room.take(24 << 10, &long).await];
        let before = room.take(8 << 10, &Arc::default()).await;
        let passed = waiting(16 << 10, &long);
        waits(&room, 1).await;
        let first = waiting(16 << 10, &Arc::default());
        waits(&room, 2).await;
        // Room for one row group: the turn is that of the question that holds nothing.
        drop(before);
        let first = in_turn(first).await;
        assert!(!passed.is_finished());
        // And it would be the next such question's, were the one that
        // holds much not passed over for as long as a question may be.
        tokio::time::sleep(PASSED_OVER + std::time::Duration::from_millis(50)).await;
        let second = waiting(16 << 10, &Arc::default());
        waits(&room, 3).await;
        drop(first);
        let passed = in_turn(passed).await;
        assert!(!second.is_finished());
        assert_eq!((long.held.load(Relaxed), free(&room)), (16, 0));
        // Given room, it is passed again by those that hold less.
        let again = waiting(16 << 10, &long);
        waits(&room, 4).await;
        drop(passed);
        let second = in_turn(second).await;
        assert!(!again.is_finished());
        drop((held, second));
        drop(in_turn(again).await);
        assert_eq!((room.held(), free(&room), room.stuck()), (0, 16, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn of_the_questions_that_hold_as_much_the_one_given_room_the_longest_ago_has_the_turn() {
        // Room for one row group at a time. A question has had it again
        // and again, and three more of its row groups wait.
        let room = ScanRoom::of(4 << 10);
        let (many, came): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let waiting = |share: &Arc<RoomShare>| {
            let (room, share) = (room.clone(), share.clone());
            tokio::spawn(async move { room.take(4 << 10, &share).await })
        };
        let reading = room.take(4 << 10, &many).await;
        let [second, third, fourth] = [waiting(&many), waiting(&many), waiting(&many)];
        waits(&room, 3).await;
        drop(reading);
        let second = in_turn(second).await;
        // A question comes that has been given nothing. When the room is
        // let go the first holds nothing either, and its row groups came
        // before: the turn is the newcomer's all the same, and it is not
        // behind all that the other has waiting.
        let new = waiting(&came);
        waits(&room, 4).await;
        drop(second);
        let new = in_turn(new).await;
        assert!(!third.is_finished() && !fourth.is_finished());
        // Then the first again, as its row groups came.
        drop(new);
        let third = in_turn(third).await;
        assert!(!fourth.is_finished());
        drop(third);
        drop(in_turn(fourth).await);
        assert_eq!((room.held(), free(&room)), (0, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_question_alone_is_read_in_the_order_its_row_groups_came() {
        let a_while = std::time::Duration::from_millis(20);
        let room = ScanRoom::of(64 << 10);
        let alone: Arc<RoomShare> = Arc::default();
        let waiting = |bytes: u64| {
            let (room, alone) = (room.clone(), alone.clone());
            tokio::spawn(async move { room.take(bytes, &alone).await })
        };
        // A question holds twelve of the room's sixteen pieces in three
        // row groups. Its next needs eight, and one after that two: there
        // is room for the second and not for the first, and the second
        // does not go ahead of it. Nor does it when the first is one that
        // waits for its own question's room, as it is here.
        let held = [room.take(16 << 10, &alone).await, room.take(16 << 10, &alone).await, room.take(16 << 10, &alone).await];
        let large = waiting(32 << 10);
        waits(&room, 1).await;
        let small = waiting(8 << 10);
        waits(&room, 2).await;
        tokio::time::sleep(a_while).await;
        assert!(!large.is_finished() && !small.is_finished());
        assert_eq!((free(&room), room.free_and_waiting().1), (4, 2));
        // Long enough for the room held to be taken to be stuck, were
        // there one that none might pass: there is none, and nothing is.
        tokio::time::sleep(PASSED_OVER * 2).await;
        assert!(!large.is_finished() && !small.is_finished());
        assert_eq!(room.stuck(), 0);
        // One row group is let go: the large one has its room, and the
        // small one waits for the next.
        let [one, other, last] = held;
        drop(one);
        let large = in_turn(large).await;
        assert!(!small.is_finished());
        assert_eq!(free(&room), 0);
        drop(other);
        let small = in_turn(small).await;
        drop((last, large, small));
        assert_eq!((room.held(), free(&room), alone.held.load(Relaxed)), (0, 16, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn askers_that_take_no_more_rows_keep_no_other_questions_row_group_waiting() {
        let a_while = std::time::Duration::from_millis(20);
        let room = ScanRoom::of(64 << 10);
        let (a, b, third): (Arc<RoomShare>, Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        // Two askers take no more rows. What their questions hold, eight
        // pieces of the room's sixteen and four, is not let go, and a row
        // group of the first that needs eight more is in the line and is
        // polled no more. It is not one that waits for its own question's
        // room: eight and eight are the room.
        let (held_a, held_b) = (room.take(32 << 10, &a).await, room.take(16 << 10, &b).await);
        let mut unpolled = Box::pin(room.take(32 << 10, &a));
        assert!(tokio::time::timeout(a_while, unpolled.as_mut()).await.is_err());
        // Passed over for as long as a question may be, the turn is its
        // own; there is no room for it, and nothing has been given back.
        tokio::time::sleep(PASSED_OVER + std::time::Duration::from_millis(50)).await;
        // A third question's row groups are read as they come, in the four
        // pieces that are free,
        let one = tokio::time::timeout(a_while, room.take(4 << 10, &third)).await.expect("room for a question beside those whose askers take no more rows");
        assert_eq!((room.stuck(), free(&room)), (48 << 10, 3));
        let two = tokio::time::timeout(a_while, room.take(8 << 10, &third)).await.expect("room for its next row group");
        // and one that has to wait for room has it when there is some.
        let waiting = tokio::spawn({
            let (room, third) = (room.clone(), third.clone());
            async move { room.take(8 << 10, &third).await }
        });
        waits(&room, 2).await;
        tokio::time::sleep(a_while).await;
        assert!(!waiting.is_finished());
        drop(one);
        let waiting = in_turn(waiting).await;
        assert_eq!((room.held(), free(&room)), (64 << 10, 0));
        // The second asker's question ends: what it held is stuck no
        // more, and the first's row group has its room when the third
        // question has let go of as much again, with nothing passing it
        // meanwhile though there would be room.
        drop(held_b);
        assert_eq!((room.stuck(), free(&room)), (32 << 10, 4));
        assert!(tokio::time::timeout(a_while, room.take(4 << 10, &third)).await.is_err());
        drop((two, waiting));
        let all = tokio::time::timeout(a_while, unpolled).await.expect("the room the first asker's row group waited for");
        assert_eq!((a.held.load(Relaxed), third.held.load(Relaxed), room.stuck(), free(&room)), (16, 0, 32 << 10, 0));
        drop((held_a, all));
        assert_eq!((room.held(), free(&room), room.stuck(), room.free_and_waiting().1), (0, 16, 0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_question_that_holds_nothing_waits_for_no_more_than_may_be_given_back() {
        let a_while = std::time::Duration::from_millis(20);
        let room = ScanRoom::of(64 << 10);
        let (a, b): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let waiting = |bytes: u64| {
            let room = room.clone();
            tokio::spawn(async move {
                let began = tokio::time::Instant::now();
                (room.take(bytes, &Arc::default()).await, began.elapsed())
            })
        };
        let in_turn = |waiting: tokio::task::JoinHandle<(Taken, std::time::Duration)>| async move { tokio::time::timeout(std::time::Duration::from_secs(60), waiting).await.expect("room for the row group whose turn it is").unwrap() };
        // Two askers take no more rows, and their questions hold twelve of
        // the room's sixteen pieces. A question that holds nothing needs
        // eight: none of what is held is its own, and for all the room
        // knows it will be given back.
        let (held_a, held_b) = (room.take(32 << 10, &a).await, room.take(16 << 10, &b).await);
        let large = waiting(32 << 10);
        waits(&room, 1).await;
        // So another that comes after it, and that there is room for,
        // waits behind it:
        tokio::time::sleep(a_while).await;
        let small = waiting(4 << 10);
        waits(&room, 2).await;
        tokio::time::sleep(a_while).await;
        assert!(!small.is_finished() && !large.is_finished());
        // for the half second from when the large one came, with nothing
        // given back, and no longer. Nothing is asked of the room and
        // nothing given back at that moment: the time alone brings it.
        let (small, waited) = in_turn(small).await;
        assert!(waited > PASSED_OVER - a_while * 2 && waited <= PASSED_OVER, "{waited:?}");
        assert_eq!((room.stuck(), free(&room)), (48 << 10, 3));
        // What comes then is read beside it as it comes.
        let (next, waited) = in_turn(waiting(4 << 10)).await;
        assert_eq!(waited, std::time::Duration::ZERO);
        // Some of what was stuck is given back, and with it there is as
        // much as the large one needs, if those that passed it let go of
        // theirs: none passes it now,
        drop(held_b);
        assert_eq!((room.stuck(), free(&room)), (32 << 10, 6));
        let behind = waiting(4 << 10);
        waits(&room, 3).await;
        tokio::time::sleep(a_while).await;
        assert!(!behind.is_finished() && !large.is_finished());
        // and it has its room when they have.
        drop((small, next));
        let (large, _) = in_turn(large).await;
        assert!(!behind.is_finished());
        drop(large);
        let (behind, _) = in_turn(behind).await;
        drop((held_a, behind));
        assert_eq!((room.held(), free(&room), room.stuck(), room.free_and_waiting().1), (0, 16, 0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_large_row_group_beside_steady_small_ones_has_its_room_within_a_bound() {
        let reads = std::time::Duration::from_millis(100);
        let room = ScanRoom::of(64 << 10);
        // Small row groups come without end, each of a question of its
        // own that holds nothing: four at a time, each read for a tenth
        // of a second and the next of its kind begun as it is let go.
        let small: Vec<_> = (0..4u32)
            .map(|nth| {
                let room = room.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(reads / 4 * nth).await;
                    loop {
                        let taken = room.take(8 << 10, &Arc::default()).await;
                        tokio::time::sleep(reads).await;
                        drop(taken);
                    }
                })
            })
            .collect();
        tokio::time::sleep(reads * 10).await;
        assert_eq!(free(&room), 8);
        // A row group that needs twelve of the sixteen pieces, of a
        // question that holds nothing. There is never room for it while
        // the small ones are read. It has its room within the time the
        // row groups being read when it came take to be let go, for none
        // is begun meanwhile.
        let large: Arc<RoomShare> = Arc::default();
        let began = tokio::time::Instant::now();
        let first = tokio::time::timeout(reads * 100, room.take(48 << 10, &large)).await.expect("room for the large row group");
        assert!(began.elapsed() <= reads, "{:?}", began.elapsed());
        // The next of the same question, which holds twelve now, needs the
        // four that are left. The small ones' questions hold less and
        // have the turns before it, and there is never room for it when
        // one is let go. Passed over for as long as a question may be,
        // the turn is its own: it has its room within that and the time
        // of the row groups then being read, twice over, since one may
        // have been begun as that time ran out.
        let began = tokio::time::Instant::now();
        let second = tokio::time::timeout(reads * 100, room.take(16 << 10, &large)).await.expect("room for the question's next row group");
        let waited = began.elapsed();
        assert!(waited > PASSED_OVER && waited <= PASSED_OVER + reads * 2, "{waited:?}");
        assert_eq!((large.held.load(Relaxed), room.stuck()), (16, 0));
        // With it let go the small ones go on.
        drop((first, second));
        tokio::time::sleep(reads * 10).await;
        assert_eq!((free(&room), room.stuck()), (8, 0));
        for small in &small {
            small.abort();
        }
        for small in small {
            assert!(small.await.is_err());
        }
        assert_eq!((room.held(), free(&room), room.free_and_waiting().1), (0, 16, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_turn_that_time_alone_brings_is_taken_when_it_falls_due() {
        let a_while = std::time::Duration::from_millis(20);
        let room = ScanRoom::of(64 << 10);
        let (s, q, p): (Arc<RoomShare>, Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let waiting = |bytes: u64, share: &Arc<RoomShare>| {
            let (room, share) = (room.clone(), share.clone());
            tokio::spawn(async move { room.take(bytes, &share).await })
        };
        // One question holds twelve of the room's sixteen pieces in two
        // row groups and another holds two. A row group of the second
        // that needs four waits.
        let (one, other, held) = (room.take(24 << 10, &s).await, room.take(24 << 10, &s).await, room.take(8 << 10, &q).await);
        let began = tokio::time::Instant::now();
        let fits = waiting(16 << 10, &q);
        waits(&room, 1).await;
        // A third question's row group comes that needs twelve. Its
        // question holds nothing, so the turn is its own, and there is no
        // room for it: none passes it.
        tokio::time::sleep(a_while).await;
        let large = waiting(48 << 10, &p);
        waits(&room, 2).await;
        // Six pieces are let go. Eight are free: room for the one that
        // needs four, and it waits behind the one that needs twelve.
        drop(one);
        tokio::time::sleep(a_while).await;
        assert!(!fits.is_finished() && !large.is_finished());
        assert_eq!(free(&room), 8);
        // Nothing more is asked of the room and nothing given back. Half a
        // second after it came, the one that needs four has been passed
        // over for as long as a question may be, and the other for less:
        // the turn is its own, and it is taken then.
        tokio::time::sleep(PASSED_OVER + a_while - began.elapsed()).await;
        assert!(fits.is_finished() && !large.is_finished(), "{:?}", began.elapsed());
        assert_eq!((free(&room), q.held.load(Relaxed)), (4, 6));
        let fits = in_turn(fits).await;
        // The rest of what the two held before is let go, and with that
        // there is room for the one that needs twelve.
        drop((other, held));
        let large = in_turn(large).await;
        assert_eq!((free(&room), p.held.load(Relaxed)), (0, 12));
        drop((fits, large));
        assert_eq!((room.held(), free(&room), room.stuck(), room.free_and_waiting().1), (0, 16, 0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_row_group_that_waits_for_its_own_questions_room_is_in_no_others_way() {
        let a_while = std::time::Duration::from_millis(20);
        let room = ScanRoom::of(64 << 10);
        let (stalled, other): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        // A question holds twelve of the room's sixteen pieces and its
        // asker takes no more rows: what it holds is not let go, and a row
        // group of it that needs all the room is in the line and is
        // polled no more.
        let held = room.take(48 << 10, &stalled).await;
        let mut unpolled = Box::pin(room.take(64 << 10, &stalled));
        assert!(tokio::time::timeout(a_while, unpolled.as_mut()).await.is_err());
        assert_eq!((room.waits.load(Relaxed), room.free_and_waiting().1), (1, 1));
        let one = tokio::time::timeout(a_while, room.take(4 << 10, &other)).await.expect("room for another question's row group");
        // Passed over for as long as a question may be, it would have the
        // next turn whatever its question holds; there is no room for it,
        // and room has just been given back, after which one that waits
        // for the room of others is not passed. But the room it needs is
        // its own question's to let go: another question's row groups
        // are read meanwhile, as they come, and none of the room held is
        // taken to be stuck for it,
        tokio::time::sleep(PASSED_OVER + std::time::Duration::from_millis(50)).await;
        drop(one);
        let one = tokio::time::timeout(a_while, room.take(4 << 10, &other)).await.expect("room for a question beside the one that waits for its own");
        let next = tokio::time::timeout(a_while, room.take(8 << 10, &other)).await.expect("room for its next row group");
        assert_eq!(room.stuck(), 0);
        // and one that has to wait for room has it when there is some.
        let waiting = tokio::spawn({
            let (room, other) = (room.clone(), other.clone());
            async move { room.take(8 << 10, &other).await }
        });
        waits(&room, 2).await;
        tokio::time::sleep(a_while).await;
        assert!(!waiting.is_finished());
        drop(one);
        let waiting = in_turn(waiting).await;
        assert_eq!((room.held(), free(&room)), (64 << 10, 0));
        // Its own question lets go of what it held. The turn is then its
        // own, as one passed over, and none passes it though there is
        // room: a question that needs much is not kept waiting by those
        // that need little once it is theirs to give.
        drop(held);
        assert!(tokio::time::timeout(a_while, room.take(4 << 10, &other)).await.is_err());
        assert_eq!(free(&room), 12);
        drop((next, waiting));
        let all = tokio::time::timeout(a_while, unpolled).await.expect("all the room for the one that waited for its own");
        assert_eq!((room.held(), stalled.held.load(Relaxed), other.held.load(Relaxed)), (room.most(), 16, 0));
        drop(all);
        assert_eq!((room.held(), free(&room), room.free_and_waiting().1), (0, 16, 0));
    }

    /// The turn of the test before this, where the row group it is for
    /// came to wait on a thread of the long questions' own, and that
    /// thread is at other work when the turn falls due.
    #[test]
    fn a_turn_that_time_alone_brings_is_taken_though_the_thread_that_looked_at_the_line_is_at_other_work() {
        let a_while = std::time::Duration::from_millis(20);
        // Two runtimes, and the reader has said the first is where its
        // questions are answered.
        let (home, long) = (one_thread(), one_thread());
        let room = ScanRoom::of(64 << 10);
        room.answers_on(home.handle().clone());
        let (s, q, p): (Arc<RoomShare>, Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let waiting = |on: &tokio::runtime::Runtime, bytes: u64, share: &Arc<RoomShare>| {
            let (room, share) = (room.clone(), share.clone());
            on.spawn(async move { room.take(bytes, &share).await })
        };
        // One question holds twelve of the room's sixteen pieces in two
        // row groups and another holds two.
        let (one, other, held) = home.block_on(async { (room.take(24 << 10, &s).await, room.take(24 << 10, &s).await, room.take(8 << 10, &q).await) });
        // A row group of the second that needs four comes on the long
        // questions' thread and waits: the look at the line that sets the
        // timer for its turn is that thread's. The thread is then kept at
        // other work.
        let began = std::time::Instant::now();
        let fits = waiting(&long, 16 << 10, &q);
        until("the row group that needs four waits", || room.waits.load(Relaxed) == 1);
        let free_it = kept_at_other_work(&long);
        // A third question's row group comes that needs twelve, and none
        // passes it. Six pieces are let go, by a thread that is no
        // runtime's and sets no timer: eight are free, room for the one
        // that needs four, which waits behind the one that needs twelve.
        std::thread::sleep(a_while);
        let large = waiting(&home, 48 << 10, &p);
        until("the row group that needs twelve waits", || room.waits.load(Relaxed) == 2);
        drop(one);
        // Half a second after it came the turn is its own, and it is
        // given its room then: the timer rings where the questions are
        // answered, and the thread that looked is at other work still.
        until("the turn that time alone brings, with the thread that looked at other work", || q.held.load(Relaxed) == 6);
        assert!(began.elapsed() >= PASSED_OVER && !fits.is_finished(), "{:?}", began.elapsed());
        assert_eq!((free(&room), room.free_and_waiting().1), (4, 1));
        // The thread is free, and the row group is read. The rest of what
        // the two held before is let go, and with that there is room for
        // the one that needs twelve.
        drop(free_it);
        let fits = home.block_on(in_turn(fits));
        drop((other, held));
        let large = home.block_on(in_turn(large));
        assert_eq!((free(&room), p.held.load(Relaxed)), (0, 12));
        drop((fits, large));
        assert_eq!((room.held(), free(&room), room.stuck(), room.free_and_waiting().1), (0, 16, 0, 0));
        assert!(!room.home_gone.load(Relaxed));

        // Where the runtime the reader said has ended, it lets go of the
        // timer as it is given it, and the timer is set where the line
        // was looked at, as those after it are: a question holds fourteen
        // pieces that it does not let go, and half a second after a row
        // group came that needs four they are taken to be stuck. One row
        // group waits and no other comes: the look that found home ended
        // is the only look there is.
        let ended = one_thread();
        let room = ScanRoom::of(64 << 10);
        room.answers_on(ended.handle().clone());
        drop(ended);
        let (s, q): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let held = home.block_on(room.take(56 << 10, &s));
        let only = home.spawn({
            let (room, q) = (room.clone(), q.clone());
            async move { room.take(16 << 10, &q).await }
        });
        until("the row group waits", || room.waits.load(Relaxed) == 1);
        assert!(room.home_gone.load(Relaxed));
        until("the room held is taken to be stuck", || room.stuck() == 56 << 10);
        assert_eq!(room.free_and_waiting().1, 1);
        drop(held);
        drop(home.block_on(in_turn(only)));
        assert_eq!((room.held(), free(&room), room.stuck()), (0, 16, 0));
    }

    /// The line's timer rings where the questions are answered, and
    /// with every thread there at other work when it falls due it rings
    /// late: how late is counted.
    #[test]
    fn how_late_the_lines_timer_rang_is_counted() {
        let (home, other) = (one_thread(), one_thread());
        let room = ScanRoom::of(64 << 10);
        room.answers_on(home.handle().clone());
        let (s, q): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        // A question holds fourteen of the sixteen pieces, and a row
        // group of another that needs four waits: the timer for what
        // half a second with nothing given back brings is at home.
        let held = other.block_on(room.take(56 << 10, &s));
        let waits = other.spawn({
            let (room, q) = (room.clone(), q.clone());
            async move { room.take(16 << 10, &q).await }
        });
        until("the row group waits", || room.waits.load(Relaxed) == 1);
        // Home's one thread is kept at other work from here until three
        // tenths of a second after the timer fell due, and no later look
        // comes: the timer has not rung, and nothing is counted.
        let free_it = kept_at_other_work(&home);
        let kept = std::time::Instant::now();
        std::thread::sleep(PASSED_OVER + std::time::Duration::from_millis(300));
        assert_eq!((room.stuck(), room.late_us()), (0, 0));
        drop(free_it);
        until("the room held is taken to be stuck", || room.stuck() == 56 << 10);
        // It rang three tenths of a second late or more, and no later
        // than it has been since the thread was taken.
        let late = std::time::Duration::from_micros(room.late_us());
        assert!(late >= std::time::Duration::from_millis(290) && late <= kept.elapsed(), "{late:?}");
        drop(held);
        drop(other.block_on(in_turn(waits)));
        assert_eq!((room.held(), free(&room), room.stuck()), (0, 16, 0));
    }

    /// The look at the line as a reading is let go of sets the timer for
    /// the turn that time alone brings to what is left in the line. Here
    /// none was set before, the row groups having come on threads that
    /// are no runtime's, and no other look comes.
    #[test]
    fn the_look_at_the_line_as_a_reading_is_let_go_of_sets_the_timer_for_what_is_left_waiting() {
        let room = ScanRoom::of(64 << 10);
        let (s, gone, other): (Arc<RoomShare>, Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let reading = gone.reading();
        // A question holds fourteen of the sixteen pieces. A row group of
        // the reading that needs four waits, and then one of another
        // question that needs four: each came on a thread of its own that
        // is no runtime's, where no timer is set.
        let held = futures::executor::block_on(room.take(56 << 10, &s));
        let comes = |share: &Arc<RoomShare>, reading: Arc<Reading>| {
            let (room, share) = (room.clone(), share.clone());
            std::thread::spawn(move || futures::executor::block_on(async move { room.take_of(16 << 10, &share, &reading).await }))
        };
        let passed = comes(&gone, reading.clone());
        until("the reading's row group waits", || room.waits.load(Relaxed) == 1);
        let waits = comes(&other, other.reading());
        until("the other question's row group waits", || room.waits.load(Relaxed) == 2);
        assert!(room.line.lock().unwrap().timer.is_none());
        // The reading is let go of on a runtime's thread: its row group
        // is passed, and what waited for it hears so.
        let looked = one_thread();
        looked.block_on(async { reading.let_go(Some(&room)) });
        assert!(passed.join().unwrap().is_none());
        assert_eq!(room.free_and_waiting().1, 1);
        // Half a second after the other's came, with nothing given back,
        // the room held is taken to be stuck: by the timer that look set,
        // for nothing else looks at the line.
        until("the room held is taken to be stuck", || room.stuck() == 56 << 10);
        drop(held);
        drop(waits.join().unwrap().expect("room for the row group that waited"));
        assert_eq!((room.held(), free(&room), room.stuck(), room.free_and_waiting().1), (0, 16, 0, 0));
    }

    /// A row group that waits in the line when its reading is let go of
    /// is passed there. What waited for it is not ended here: it runs
    /// again, and is told that the row group has no room.
    #[tokio::test]
    async fn a_row_group_passed_while_it_waited_is_given_no_room_and_what_waited_for_it_is_told_so() {
        let room = ScanRoom::of(64 << 10);
        let (gone, other): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let reading = gone.reading();
        // Another question holds twelve of the sixteen pieces, and a row
        // group of the reading that needs twelve stands in the line.
        let held = room.take(48 << 10, &other).await;
        let passed = tokio::spawn({
            let (room, gone, reading) = (room.clone(), gone.clone(), reading.clone());
            async move { room.take_of(48 << 10, &gone, &reading).await.is_none() }
        });
        waits(&room, 1).await;
        assert_eq!(room.free_and_waiting().1, 1);
        reading.let_go(Some(&room));
        assert_eq!(room.free_and_waiting().1, 0);
        assert!(passed.await.expect("what waited for a row group that was passed ends of itself"));
        // It was given nothing, and nothing of it is left.
        assert_eq!((gone.held.load(Relaxed), other.held.load(Relaxed), free(&room)), (0, 12, 4));
        drop(held);
        assert_eq!((room.held(), free(&room), room.free_and_waiting().1), (0, 16, 0));
    }

    /// The work a question is asked by is let go of by whoever began it:
    /// the reading of its plan is gone, and so is the reading of a plan
    /// made for it after that.
    #[tokio::test]
    async fn a_plan_made_for_a_question_whose_work_was_let_go_of_is_of_a_reading_that_is_gone() {
        let room = ScanRoom::of(64 << 10);
        let (left, other): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let first = left.reading();
        // Another question holds twelve of the sixteen pieces, and a row
        // group of the question that needs twelve waits.
        let held = room.take(48 << 10, &other).await;
        let passed = tokio::spawn({
            let (room, left, first) = (room.clone(), left.clone(), first.clone());
            async move { room.take_of(48 << 10, &left, &first).await.is_none() }
        });
        waits(&room, 1).await;
        // The work is let go of: the reading is gone and its row group
        // out of the line, before anything of the question is run.
        left.let_go(Some(&room));
        assert!(first.is_gone());
        assert_eq!(room.free_and_waiting().1, 0);
        assert!(passed.await.unwrap());
        // Its plan is made again, as when its table has moved: that
        // plan's reading is another, and gone as it is made. A row group
        // of it is given no room.
        left.plans_again();
        let again = left.reading();
        assert!(!Arc::ptr_eq(&first, &again) && again.is_gone());
        assert!(room.take_of(4 << 10, &left, &again).await.is_none());
        left.plans_again();
        assert!(left.reading().is_gone());
        // Another question's plan made again is of a reading that reads.
        other.plans_again();
        assert!(!other.reading().is_gone());
        drop(held);
        assert_eq!((room.held(), free(&room), room.free_and_waiting().1), (0, 16, 0));
    }

    /// A question read on threads of its own is let go of with those
    /// threads at other work: what waited for its row groups' room is
    /// told to end and no thread comes to end it.
    #[test]
    fn the_row_groups_of_a_reading_let_go_of_have_no_turn_though_no_thread_has_ended_what_waits_for_them() {
        // The reader's runtime, and the long questions' one thread.
        let (home, long) = (one_thread(), one_thread());
        let room = ScanRoom::of(64 << 10);
        let (gone, other): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let reading = gone.reading();
        // Another question holds twelve of the room's sixteen pieces. A
        // row group of a long question that needs twelve waits, on the
        // long questions' thread, and after it came one of the other
        // question that needs eight.
        let held = home.block_on(room.take(48 << 10, &other));
        let waits = long.spawn({
            let (room, gone, reading) = (room.clone(), gone.clone(), reading.clone());
            async move { room.take_of(48 << 10, &gone, &reading).await }
        });
        until("the long question's row group waits", || room.waits.load(Relaxed) == 1);
        let next = home.spawn({
            let (room, other) = (room.clone(), other.clone());
            async move { room.take(32 << 10, &other).await }
        });
        until("the other question's row group waits", || room.waits.load(Relaxed) == 2);
        // The long thread is kept at other work, and the long question is
        // let go of: its reading is marked as gone, and what waits for
        // its row group is told to end, which no thread is free to do.
        let free_it = kept_at_other_work(&long);
        reading.let_go(Some(&room));
        waits.abort();
        // The row group is out of the line at once.
        assert_eq!(room.free_and_waiting().1, 1);
        // The room is given back. The turn would have been the long
        // question's, which holds nothing and came first, and the other's
        // row group would have waited for the room given to a row group
        // that none reads: the other's has it.
        drop(held);
        let next = home.block_on(in_turn(next));
        assert_eq!((gone.held.load(Relaxed), other.held.load(Relaxed), free(&room), room.free_and_waiting().1), (0, 8, 8, 0));
        // A row group of that reading that comes now is given none, and
        // one of the reading of the question's next plan waits and reads
        // as any.
        assert!(home.block_on(room.take_of(4 << 10, &gone, &reading)).is_none());
        gone.plans_again();
        let again = home.block_on(room.take(4 << 10, &gone));
        // The thread is free: what waited is ended, having been given
        // nothing, and nothing of it is left.
        drop(free_it);
        assert!(!matches!(home.block_on(waits), Ok(Some(_))));
        drop((next, again));
        assert_eq!((room.held(), gone.held.load(Relaxed), free(&room), room.free_and_waiting().1), (0, 0, 16, 0));
    }

    /// A scan is made for a question's plan, and is of that plan's
    /// reading: its row groups and its reads of the store.
    #[tokio::test]
    async fn a_scan_is_of_the_reading_of_the_plan_it_was_made_for() {
        let (_, bytes) = file();
        let (inner, path) = (InMemory::new(), Path::from("data/a.parquet"));
        inner.put(&path, PutPayload::from(bytes.clone())).await.unwrap();
        // A store with a pace, where a scan's reads say which reading
        // they are of.
        let reads = Arc::new(crate::store::Reads::default());
        let store: Arc<dyn ObjectStore> = Arc::new(crate::store::Counted::new(Arc::new(inner), reads.clone()).with_pace(Some(1 << 30), 0));
        let footers = Arc::new(Footers::new(1 << 10));
        let room = ScanRoom::of(64 << 10);
        let share: Arc<RoomShare> = Arc::default();
        // A scan of the plan being made for the question, with room to
        // wait for and with none, and a reader of its file.
        let scan = |room: Option<Arc<ScanRoom>>| PLANNED_FOR.sync_scope(share.clone(), || Factory::new(store.clone(), footers.clone()).waiting_for(room, None));
        let reader = |scan: &Factory| scan.create_reader(0, PartitionedFile::new(path.to_string(), bytes.len() as u64), None, &ExecutionPlanMetricsSet::new()).unwrap();
        let (with_room, without) = (scan(Some(room.clone())), scan(None));
        // While the question is, they read.
        let (mut first, mut second) = (reader(&with_room), reader(&without));
        let fetched = first.get_bytes(4..40).await.unwrap();
        assert_eq!(second.get_bytes(4..40).await.unwrap(), fetched);
        let held = room.held();
        assert!(held > 0);
        // The reading is let go of. A row group of it is given no room,
        // and a read of it is not sent: nothing more is asked of the
        // store.
        share.reading().let_go(Some(&room));
        let asked = reads.bytes.load(Relaxed);
        assert!(reader(&with_room).get_bytes(4..40).await.is_err());
        assert!(reader(&without).get_bytes(40..80).await.is_err());
        assert!(second.get_bytes(80..120).await.is_err());
        assert_eq!((room.held(), reads.bytes.load(Relaxed)), (held, asked));
        drop(first);
        assert_eq!(room.held(), 0);
        // The question's plan is made again, as when its table has
        // moved: a scan of that plan reads.
        share.plans_again();
        let again = scan(Some(room.clone()));
        assert_eq!(reader(&again).get_bytes(4..40).await.unwrap(), fetched);
    }

    /// A footer first asked for by a scan of a reading that was let go
    /// of is not read, and is not kept as one that could not be: the
    /// next that asks for it reads it.
    #[tokio::test]
    async fn a_footer_refused_to_a_reading_let_go_of_is_read_by_the_next_that_asks() {
        let (_, bytes) = file();
        let (inner, path) = (InMemory::new(), Path::from("data/a.parquet"));
        inner.put(&path, PutPayload::from(bytes.clone())).await.unwrap();
        // A store with a pace, where a read of a reading let go of is
        // turned away.
        let reads = Arc::new(crate::store::Reads::default());
        let store: Arc<dyn ObjectStore> = Arc::new(crate::store::Counted::new(Arc::new(inner), reads.clone()).with_pace(Some(1 << 30), 0));
        let footers = Footers::new(1 << 10);
        let (gone, next): (Arc<Reading>, Arc<Reading>) = Default::default();
        let (of_gone, of_next) = (crate::store::Scanning::new(store.clone(), gone.clone()), crate::store::Scanning::new(store.clone(), next));
        // The reading is let go of, and a scan of it asks for the file's
        // footer: nothing is asked of the store, and no footer is held.
        gone.let_go(None);
        assert!(footers.get(&of_gone, &path, bytes.len() as u64).await.is_err());
        assert_eq!((footers.held().0, footers.read.load(Relaxed), reads.gets.load(Relaxed)), (0, 0, 0));
        // A scan of another reading asks for it, and has it read.
        let footer = footers.get(&of_next, &path, bytes.len() as u64).await.unwrap();
        assert_eq!((footers.held().0, footers.read.load(Relaxed), footer.num_row_groups() > 0), (1, 1, true));
        // It is held from then on, and no one's asking reads it again:
        // the scan of the reading let go of has it as any has.
        let asked = reads.gets.load(Relaxed);
        assert!(asked > 0);
        assert!(Arc::ptr_eq(&footers.get(&of_gone, &path, bytes.len() as u64).await.unwrap(), &footer));
        assert_eq!((footers.read.load(Relaxed), reads.gets.load(Relaxed)), (1, asked));
    }

    #[test]
    fn with_none_waiting_room_is_taken_and_given_back_without_the_line() {
        let room = ScanRoom::of(64 << 10);
        let share: Arc<RoomShare> = Arc::default();
        // The line is held by this thread for as long as another takes
        // room and gives it back: it does neither by the line, and what it
        // took is counted to its question meanwhile.
        let line = room.line.lock().unwrap();
        let (done, told) = std::sync::mpsc::channel();
        let taking = std::thread::spawn({
            let (room, share) = (room.clone(), share.clone());
            move || {
                let taken = room.take(40 << 10, &share).now_or_never().expect("room with none waiting");
                let _ = done.send((share.held.load(Relaxed), room.free_and_waiting()));
                drop(taken);
                let _ = done.send((share.held.load(Relaxed), room.free_and_waiting()));
            }
        });
        let within = std::time::Duration::from_secs(20);
        assert_eq!(told.recv_timeout(within).expect("room taken without the line"), (10, (24 << 10, 0)));
        assert_eq!(told.recv_timeout(within).expect("room given back without the line"), (0, (64 << 10, 0)));
        drop(line);
        taking.join().unwrap();
        assert_eq!((room.held(), room.waits.load(Relaxed)), (0, 0));
    }

    /// What the room takes of a question that asks alone, and what the
    /// line takes to say whose turn it is with many waiting: it looks at
    /// the first of every question that waits each time a row group is
    /// let go or comes, with the line held. Printed, not judged: `cargo
    /// test --release --lib the_line_with_sixty_four -- --ignored
    /// --nocapture`.
    #[tokio::test]
    #[ignore = "a measurement, run by name"]
    async fn the_line_with_sixty_four_questions_of_128_streams_waiting() {
        const QUESTIONS: usize = 64;
        const STREAMS: usize = 128;
        const TIMES: u32 = 2000;
        // A question alone, with room for all it asks: a row group's room
        // taken and given back.
        let alone = ScanRoom::of(STREAMS * (64 << 10));
        let share: Arc<RoomShare> = Arc::default();
        let others: Vec<Taken> = futures::future::join_all((1..STREAMS).map(|_| alone.take(64 << 10, &share))).await;
        let began = Instant::now();
        for _ in 0..TIMES * 100 {
            drop(alone.take(64 << 10, &share).await);
        }
        let uncontended = began.elapsed() / (TIMES * 100);
        drop(others);
        // Each question holds what one of its streams reads, which fills
        // the room, and a row group of each of its streams waits.
        let room = ScanRoom::of(QUESTIONS * (64 << 10));
        let shares: Vec<Arc<RoomShare>> = (0..QUESTIONS).map(|_| Arc::default()).collect();
        let (given, mut read) = tokio::sync::mpsc::unbounded_channel();
        let waiting = |share: &Arc<RoomShare>| {
            let (room, share, given) = (room.clone(), share.clone(), given.clone());
            tokio::spawn(async move {
                let _ = given.send(room.take(64 << 10, &share).await);
            });
        };
        let mut held = std::collections::VecDeque::new();
        for share in &shares {
            held.push_back(room.take(64 << 10, share).await);
        }
        for share in shares.iter().cycle().take(QUESTIONS * STREAMS) {
            waiting(share);
        }
        let mut in_line = (QUESTIONS * STREAMS) as u64;
        waits(&room, in_line).await;
        // A look that gives no one room: there is none.
        let began = Instant::now();
        for _ in 0..TIMES {
            let _ = room.line.lock().unwrap().turns(&room);
        }
        let look = began.elapsed() / TIMES;
        // A row group let go, and the next given its room: a look, and
        // one taken out of the line.
        let mut let_go = std::time::Duration::ZERO;
        for at in 0..TIMES as usize {
            let taken = held.pop_front().unwrap();
            let began = Instant::now();
            drop(taken);
            let_go += began.elapsed();
            held.push_back(read.recv().await.unwrap());
            waiting(&shares[at % QUESTIONS]);
            in_line += 1;
            waits(&room, in_line).await;
        }
        let waiting_now = room.free_and_waiting().1;
        eprintln!(
            "a question alone of {STREAMS} streams: a row group's room taken and given back {uncontended:?}; the line with {waiting_now} row groups of {QUESTIONS} questions waiting: a look for whose turn it is {look:?}; a row group let go and the next given room {:?}",
            let_go / TIMES
        );
        assert_eq!(waiting_now, QUESTIONS * STREAMS);
    }

    #[tokio::test(start_paused = true)]
    async fn a_row_group_that_stops_waiting_leaves_the_line_to_the_next() {
        let room = ScanRoom::of(64 << 10);
        let (one, other): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let held = room.take(40 << 10, &other).await;
        // The one whose turn it is needs more than is free, and one of
        // the question that holds more waits behind it.
        let first = tokio::spawn({
            let (room, one) = (room.clone(), one.clone());
            async move { room.take(40 << 10, &one).await }
        });
        waits(&room, 1).await;
        let behind = tokio::spawn({
            let (room, other) = (room.clone(), other.clone());
            async move { room.take(16 << 10, &other).await }
        });
        waits(&room, 2).await;
        assert!(!behind.is_finished());
        // The first is let go of, as a question that is given up is: the
        // one behind it is read.
        first.abort();
        let behind = in_turn(behind).await;
        assert_eq!((room.held(), one.held.load(Relaxed)), (56 << 10, 0));
        // One given its room and let go of before it knew gives it back.
        drop((held, behind));
        let all = room.take(64 << 10, &one).await;
        let given = tokio::spawn({
            let (room, other) = (room.clone(), other.clone());
            async move { room.take(64 << 10, &other).await }
        });
        waits(&room, 3).await;
        drop(all);
        assert_eq!(other.held.load(Relaxed), 16);
        given.abort();
        assert!(given.await.is_err());
        assert_eq!((room.free_and_waiting(), other.held.load(Relaxed), room.held()), ((64 << 10, 0), 0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn room_for_a_row_group_is_waited_for_and_given_back() {
        let room = ScanRoom::of(64 << 10);
        assert_eq!((room.most(), room.held(), room.held_most()), (64 << 10, 0, 0));
        let first = room.take(40 << 10, &Arc::default()).await;
        assert_eq!((room.held(), room.waits.load(Relaxed)), (40 << 10, 0));
        // No room for as much again while the first is held: it waits, and
        // one that stops waiting has taken nothing.
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20), room.take(40 << 10, &Arc::default())).await.is_err());
        assert_eq!((room.held(), room.waits.load(Relaxed), room.free_and_waiting()), (40 << 10, 1, (24 << 10, 0)));
        // What fits beside it does not wait.
        let beside = room.take(20 << 10, &Arc::default()).await;
        assert_eq!((room.held(), room.waits.load(Relaxed)), (60 << 10, 1));
        // One that waits is given the room when it is given back.
        let waiting = tokio::spawn({
            let room = room.clone();
            async move { room.take(40 << 10, &Arc::default()).await }
        });
        waits(&room, 2).await;
        drop(first);
        let second = in_turn(waiting).await;
        assert_eq!((room.held(), room.held_most()), (60 << 10, 60 << 10));
        assert!(room.wait_ns.load(Relaxed) > 0);
        drop((second, beside));
        assert_eq!(room.held(), 0);
        // What needs more than all the room takes all of it, and what
        // needs none takes a piece.
        let all = room.take(1 << 30, &Arc::default()).await;
        assert_eq!(room.held(), room.most());
        drop(all);
        let least = room.take(0, &Arc::default()).await;
        assert_eq!(room.held(), ROOM_PIECE);
        drop(least);
        assert_eq!((room.held(), room.held_most()), (0, 64 << 10));
    }

    #[tokio::test]
    async fn no_row_group_is_started_while_the_process_holds_too_much_and_another_is_read() {
        static HELD: AtomicU64 = AtomicU64::new(0);
        fn held() -> u64 {
            HELD.load(Relaxed)
        }
        let a_while = std::time::Duration::from_millis(40);
        let room = ScanRoom::watching(64 << 10, 1000, held);
        assert_eq!(room.high(), 1000);
        // Past the mark with nothing being read: one goes on.
        HELD.store(2000, Relaxed);
        let first = room.take(4 << 10, &Arc::default()).await;
        assert_eq!((room.held(), room.eased.load(Relaxed)), (4 << 10, 0));
        // A second waits, though there is room, and one that stops waiting
        // has taken nothing.
        assert!(tokio::time::timeout(a_while, room.take(4 << 10, &Arc::default())).await.is_err());
        assert_eq!((room.held(), room.eased.load(Relaxed), room.waits.load(Relaxed)), (4 << 10, 1, 0));
        // It goes on when the process holds less,
        let waiting = tokio::spawn({
            let room = room.clone();
            async move { room.take(4 << 10, &Arc::default()).await }
        });
        tokio::time::sleep(a_while).await;
        assert!(!waiting.is_finished());
        HELD.store(500, Relaxed);
        let second = waiting.await.unwrap();
        assert_eq!((room.held(), room.eased.load(Relaxed)), (8 << 10, 2));
        // or when nothing is being read any more. (What the process holds
        // is read again once the last reading has gone by.)
        HELD.store(2000, Relaxed);
        tokio::time::sleep(crate::held::Memory::EVERY * 2).await;
        let waiting = tokio::spawn({
            let room = room.clone();
            async move { room.take(4 << 10, &Arc::default()).await }
        });
        tokio::time::sleep(a_while).await;
        assert!(!waiting.is_finished());
        drop((first, second));
        let third = waiting.await.unwrap();
        assert_eq!((room.held(), room.eased.load(Relaxed), room.waits.load(Relaxed)), (4 << 10, 3, 0));
        assert!(room.eased_ns.load(Relaxed) > 0);
        drop(third);
        // With no mark, what the process holds is not asked.
        let unwatched = ScanRoom::of(64 << 10);
        let (one, other) = (unwatched.take(4 << 10, &Arc::default()).await, unwatched.take(4 << 10, &Arc::default()).await);
        assert_eq!((unwatched.held(), unwatched.eased.load(Relaxed)), (8 << 10, 0));
        drop((one, other));
    }

    #[tokio::test]
    async fn what_reading_a_row_group_holds_is_told_from_its_footer() {
        let (_, bytes) = file();
        let store = InMemory::new();
        let path = Path::from("data/a.parquet");
        store.put(&path, PutPayload::from(bytes.clone())).await.unwrap();
        let footer = Footers::new(1 << 10).get(&store, &path, bytes.len() as u64).await.unwrap();
        let named = |names: &[&str]| -> HashSet<String> { names.iter().map(|name| name.to_string()).collect() };
        let group = footer.row_group(1);
        let whole = held_reading(&footer, 1, None, None, BATCH_ROWS);
        // Every column: what is stored of each, and its 250 rows in memory
        // at no less than eight bytes a row a leaf.
        let stored: u64 = group.columns().iter().map(|column| column.compressed_size() as u64).sum();
        assert!(whole >= stored + 6 * 250 * ROW_LEAST, "{whole} for {stored} stored");
        // The columns named, a map by its name: together what all are.
        let (text, rest) = (held_reading(&footer, 1, None, Some(&named(&["body"])), BATCH_ROWS), held_reading(&footer, 1, None, Some(&named(&["at", "name", "id", "attrs"])), BATCH_ROWS));
        // But for the one dictionary that is there twice, the largest, which each has of its own.
        let largest = |leaves: &[usize]| leaves.iter().map(|leaf| dictionary_of(group.column(*leaf)).1).max().unwrap();
        assert!(text > 0 && rest > 0 && text + rest == whole + largest(&[2]).min(largest(&[0, 1, 3, 4, 5])), "{text} + {rest} of {whole}");
        assert_eq!(held_reading(&footer, 1, None, Some(&named(&[])), BATCH_ROWS), 0);
        assert_eq!(held_reading(&footer, 1, None, Some(&named(&["not_there"])), BATCH_ROWS), 0);
        // Two rows chosen of 250, in five pages: two pages fetched at the
        // most, and two rows in memory.
        let (few, body) = (held_reading(&footer, 1, Some(2), Some(&named(&["body"])), BATCH_ROWS), group.column(2));
        let (stored, (kept, dictionary)) = (body.compressed_size() as u64, dictionary_of(body));
        let (page, a_row) = ((body.uncompressed_size() as u64 - dictionary) / 5, "line 250 of the text".len() as u64 + 4);
        assert!(dictionary >= 250 * a_row && kept > 0);
        assert_eq!(few, kept + (stored - kept) * 2 / 5 + page + 2 * dictionary + a_row * 2);
        assert!(few < text);
        // More rows chosen than there are pages: every page.
        assert_eq!(held_reading(&footer, 1, Some(100), Some(&named(&["body"])), BATCH_ROWS), stored + page + 2 * dictionary + a_row * 100);
        // A row group the file has not: nothing.
        assert_eq!(held_reading(&footer, 4, None, None, BATCH_ROWS), 0);
        // What a scan fetches: of every row, every column's bytes, or the named columns'.
        let all: u64 = group.columns().iter().map(|column| column.compressed_size() as u64).sum();
        let (every, text) = (RowGroupAccess::Scan, named(&["body"]));
        assert_eq!(fetched_reading(&footer, 1, &every, None), all);
        assert_eq!(fetched_reading(&footer, 1, &every, Some(&text)), stored);
        assert_eq!(fetched_reading(&footer, 1, &every, Some(&text)) + fetched_reading(&footer, 1, &every, Some(&named(&["at", "name", "id", "attrs"]))), all);
        // Of rows chosen, the pages that hold one, and what the column keeps before its five pages
        // of fifty rows: two rows of the second page, a row of the first and one of the last, a row
        // of each page, and none.
        let pages: Vec<u64> = footer.page_index_for_row_group(1).page_locations(2).unwrap().iter().map(|page| page.compressed_page_size as u64).collect();
        let before = stored - pages.iter().sum::<u64>();
        let chosen = |rows: Vec<RowSelector>| RowGroupAccess::Selection(RowSelection::from(rows));
        let (skip, select) = (RowSelector::skip, RowSelector::select);
        assert_eq!(pages.len(), 5);
        assert_eq!(fetched_reading(&footer, 1, &chosen(vec![skip(60), select(2), skip(188)]), Some(&text)), before + pages[1]);
        assert_eq!(fetched_reading(&footer, 1, &chosen(vec![select(1), skip(248), select(1)]), Some(&text)), before + pages[0] + pages[4]);
        assert_eq!(fetched_reading(&footer, 1, &chosen(vec![select(1), skip(49), select(1), skip(49), select(1), skip(49), select(1), skip(49), select(1), skip(49)]), Some(&text)), stored);
        assert_eq!(fetched_reading(&footer, 1, &chosen(vec![skip(250)]), Some(&text)), 0);
        assert_eq!(fetched_reading(&footer, 1, &RowGroupAccess::Skip, None), 0);
        assert_eq!((fetched_reading(&footer, 1, &every, Some(&named(&["not_there"]))), fetched_reading(&footer, 4, &every, None)), (0, 0));
    }

    /// The dictionary of a column is counted to what reading its row group
    /// holds, twice, however few of its rows are read and however small it
    /// is stored; and rows made from it as long as they are.
    #[tokio::test]
    async fn a_dictionary_is_counted_to_what_reading_a_row_group_holds() {
        use parquet::basic::{Compression, ZstdLevel};
        const ROWS: usize = 2_000;
        const TEXTS: usize = 500;
        const LONG: usize = 8_000;
        let texts: Vec<String> = (0..TEXTS).map(|text| crate::short::tests::noise(text, LONG)).collect();
        let column: ArrayRef = Arc::new(StringArray::from_iter_values((0..ROWS).map(|row| &texts[row % TEXTS])));
        let batch = RecordBatch::try_from_iter([("cmd", column)]).unwrap();
        let named: HashSet<String> = HashSet::from(["cmd".to_string()]);
        let dictionary = (TEXTS * (LONG + 4)) as u64;
        let near = |bytes: u64, wanted: u64| (wanted - wanted / 100..=wanted + wanted / 20).contains(&bytes);
        for (most, compression) in [(64 << 20, Compression::UNCOMPRESSED), (64 << 20, Compression::ZSTD(ZstdLevel::try_new(1).unwrap())), (1 << 20, Compression::UNCOMPRESSED), (1 << 20, Compression::ZSTD(ZstdLevel::try_new(1).unwrap())), (0, Compression::UNCOMPRESSED)] {
            let how = WriterProperties::builder().set_dictionary_enabled(most > 0).set_dictionary_page_size_limit(most.max(1)).set_write_batch_size(50).set_data_page_row_count_limit(100).set_compression(compression).set_statistics_enabled(EnabledStatistics::Page).build();
            let mut out = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(how)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let store = InMemory::new();
            let path = Path::from("data/d.parquet");
            let size = out.len() as u64;
            store.put(&path, PutPayload::from(Bytes::from(out))).await.unwrap();
            let footer = Footers::new(1 << 10).get(&store, &path, size).await.unwrap();
            let (stored, kept) = (footer.row_group(0).column(0).compressed_size() as u64, dictionary_of(footer.row_group(0).column(0)));
            assert_eq!(long_texts(&footer, 0, Some(&named), None), [(ROWS as u64, (ROWS * LONG) as u64)]);
            let all = held_reading(&footer, 0, None, Some(&named), BATCH_ROWS);
            let ten = held_reading(&footer, 0, Some(10), Some(&named), BATCH_ROWS);
            let rows = |rows: usize| (rows * (LONG + 4)) as u64;
            if most > 1 << 20 {
                // Every row by the dictionary: what is fetched is hardly more than it.
                assert!(near(kept.1, dictionary) && near(all, stored + 2 * dictionary + rows(ROWS)), "{kept:?}, {all}");
                assert!(near(ten, kept.0 + 2 * dictionary + rows(10)), "{ten} with {kept:?}");
                // As many rows as are handed on at one time, twice.
                assert!(near(held_reading(&footer, 0, None, Some(&named), 100), stored + 2 * dictionary + rows(200)));
            } else if most == 0 {
                assert_eq!(kept, (0, 0));
                assert!(near(all, stored + rows(ROWS)), "{all} for {stored} stored");
            } else {
                // A dictionary given up at a mebibyte, and the rest written out.
                assert!((900 << 10..1200 << 10).contains(&kept.1), "{kept:?}");
                assert!(all >= stored + 2 * kept.1 + rows(ROWS) && all < stored + 4 * (1 << 20) + rows(ROWS), "{all} with {kept:?}");
            }
        }
    }

    #[tokio::test]
    async fn a_row_group_is_read_when_there_is_room_for_it() {
        let (_, bytes) = file();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("data/a.parquet");
        store.put(&path, PutPayload::from(bytes.clone())).await.unwrap();
        let footers = Arc::new(Footers::new(1 << 10));
        // Room for one piece: whatever is read takes all of it.
        let room = ScanRoom::of(1);
        let reader = |row_group: usize| Reader {
            store: store.clone(),
            location: path.clone(),
            size: bytes.len() as u64,
            footers: footers.clone(),
            admission: Some(Admission { room: room.clone(), share: Arc::default(), reading: Arc::default(), columns: None, at_once: BATCH_ROWS, reads: Some(vec![(row_group, None)]), taken: None }),
            asked: None,
        };
        let mut first = reader(0);
        assert_eq!(room.held(), 0, "nothing is taken until something is fetched");
        let fetched = first.get_byte_ranges(vec![4..40, 40..80]).await.unwrap();
        assert_eq!((fetched.len(), room.held()), (2, room.most()));
        // The same reader fetches again without waiting for more.
        first.get_bytes(80..120).await.unwrap();
        assert_eq!(room.waits.load(Relaxed), 0);
        // Another waits while the first is read, however long what was
        // fetched is kept, and reads when the first is let go.
        let mut second = reader(1);
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20), second.get_bytes(4..40)).await.is_err());
        drop(first);
        assert_eq!(second.get_bytes(4..40).await.unwrap(), fetched[0]);
        assert_eq!((room.held(), room.waits.load(Relaxed)), (room.most(), 1));
        drop(second);
        assert_eq!(room.held(), 0);
        // A reader with no room to wait for reads at once.
        let mut free = Reader { store: store.clone(), location: path.clone(), size: bytes.len() as u64, footers: footers.clone(), admission: None, asked: None };
        let held = room.take(1, &Arc::default()).await;
        assert_eq!(free.get_bytes(4..40).await.unwrap(), fetched[0]);
        drop(held);
    }

    #[tokio::test]
    async fn what_a_scan_reads_is_kept_up_to_a_length() {
        let (_, bytes) = file();
        let reads = Arc::new(crate::store::Reads::default());
        let store: Arc<dyn ObjectStore> = Arc::new(crate::store::Counted::new(Arc::new(InMemory::new()), reads.clone()));
        let path = Path::from("data/a.parquet");
        store.put(&path, PutPayload::from(bytes.clone())).await.unwrap();
        let gets = || reads.gets.load(Relaxed);
        let reader = |footers: &Arc<Footers>| Reader { store: store.clone(), location: path.clone(), size: bytes.len() as u64, footers: footers.clone(), admission: None, asked: None };
        // Ranges of up to a hundred bytes are kept: a longer one is read
        // from the store each time, alone or among others. (The two are
        // near enough to come in one request.)
        let slices = Arc::new(Slices::new(1 << 20, reads.clone()));
        let footers = Arc::new(Footers::new(1 << 10).keeping_slices(Some(slices.clone())).keeping_ranges_up_to(100));
        let mut scan = reader(&footers);
        let before = gets();
        let first = scan.get_byte_ranges(vec![4..104, 2000..2101]).await.unwrap();
        assert_eq!((first[0].len(), first[1].len(), gets() - before, slices.held().0), (100, 101, 1, 1));
        assert_eq!(scan.get_byte_ranges(vec![4..104, 2000..2101]).await.unwrap(), first);
        assert_eq!((gets() - before, slices.held().0), (2, 1));
        scan.get_bytes(2000..2101).await.unwrap();
        scan.get_bytes(4..104).await.unwrap();
        assert_eq!((gets() - before, slices.held().0), (3, 1));
        // Told no length, a range of any length is kept.
        let slices = Arc::new(Slices::new(1 << 20, reads.clone()));
        let footers = Arc::new(Footers::new(1 << 10).keeping_slices(Some(slices.clone())));
        let mut scan = reader(&footers);
        let before = gets();
        scan.get_byte_ranges(vec![4..104, 2000..2101]).await.unwrap();
        scan.get_bytes(2000..2101).await.unwrap();
        assert_eq!((gets() - before, slices.held().0), (1, 2));
    }
}
