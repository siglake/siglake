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
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use arrow::datatypes::{DataType, Schema};
use tokio::sync::OnceCell;

use bytes::Bytes;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, ParquetFileReaderFactory, RowGroupAccess};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::future::BoxFuture;
use futures::FutureExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::store::Slices;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::{AsyncFileReader, MetadataFetch};
use parquet::errors::{ParquetError, Result};
use parquet::file::metadata::{ColumnChunkMask, PageIndexPolicy, ParquetMetaData, ParquetMetaDataOptions, ParquetMetaDataReader, ParquetMetaDataWriter, ParquetStatisticsPolicy};

/// Of a large data file this share is read from its end, which holds its
/// footer and the page indexes before it in one request: together they are
/// a 440th to a 490th of the files siglake writes and merges, measured from
/// 77 MB to 1.3 GB.
const FOOTER_SHARE: u64 = 384;
const FOOTER_MAX: u64 = 8 << 20;

/// The leaf columns of a table with `schema` that a footer is read with all
/// it says of: the columns whose least and greatest value in a row group or
/// a page can tell a question that its rows are not there. That is every
/// column but `text`, which the index covers, the ids, and the keys and
/// values of the maps: of those a footer says where their pages are and no
/// more. The schema is of plain columns and maps of strings; were it not,
/// a column would be read with more or less than it needs, never wrongly.
pub fn narrowing_leaves(schema: &Schema, text: &str) -> Vec<usize> {
    let mut leaves = Vec::new();
    let mut leaf = 0;
    for field in schema.fields() {
        match field.data_type() {
            DataType::Map(..) => leaf += 2,
            DataType::FixedSizeBinary(_) | DataType::Binary | DataType::LargeBinary => leaf += 1,
            _ if field.name() == text => leaf += 1,
            _ => {
                leaves.push(leaf);
                leaf += 1;
            }
        }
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

/// What is held of one data file's footer.
#[derive(Debug, Default)]
struct HeldFooter {
    /// As a scan reads it: read from the store or made from `packed`, once,
    /// however many ask at that time.
    whole: Arc<OnceCell<Arc<ParquetMetaData>>>,
    /// The bytes `whole` takes in memory, counted the first time they are
    /// asked for: counting walks every column of every row group and its
    /// pages, and [`Footers::asked`] is called before each question.
    bytes: std::sync::OnceLock<usize>,
    /// As it is kept when `whole` is let go, see [`pack`].
    packed: Option<Bytes>,
    /// `whole` as the scans that read a map of attributes by key read it
    /// ([`crate::short::view`]), the last few ways it was read so, each
    /// with what it is read from and the bytes it takes beside `whole`.
    views: Vec<(Vec<crate::short::Swap>, Arc<ParquetMetaData>, usize)>,
    /// When it was last asked for ([`crate::index::asked_now`]).
    asked: u64,
}

/// The ways a footer is kept as scans by key read it: a scan mostly reads
/// every row group that has a copy from the copy, whatever its keys.
const VIEWS_KEPT: usize = 2;

/// The footers read so far, and those being read.
#[derive(Debug)]
pub struct Footers {
    held: Arc<Mutex<HashMap<Path, HeldFooter>>>,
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
        let held: Vec<Arc<ParquetMetaData>> = self.held.lock().expect("footer cache").values().filter_map(|footer| footer.whole.get().cloned()).collect();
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

    /// The footers held as a scan reads them.
    pub fn held(&self) -> usize {
        self.held.lock().expect("footer cache").values().filter(|footer| footer.whole.initialized()).count()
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
        held.iter()
            .map(|(path, footer)| {
                let views: usize = footer.views.iter().map(|(_, _, bytes)| bytes).sum();
                (footer.asked, path.clone(), footer.whole.get().map_or(0, |whole| *footer.bytes.get_or_init(|| whole.memory_size())) + views, footer.packed.as_ref().map_or(0, |packed| packed.len()))
            })
            .filter(|(_, _, whole, packed)| whole + packed > 0)
            .collect()
    }

    /// Let go of the footers of the data files `keep` does not want.
    pub fn retain(&self, keep: impl Fn(&Path) -> bool) {
        self.held.lock().expect("footer cache").retain(|path, _| keep(path));
    }

    /// Of the footers `let_go` names keep what is packed alone: a scan that
    /// asks for one again has it made from that.
    pub fn hold_packed(&self, let_go: impl Fn(&Path) -> bool) {
        self.held.lock().expect("footer cache").retain(|path, footer| {
            if !let_go(path) {
                return true;
            }
            footer.whole = Default::default();
            footer.bytes = Default::default();
            footer.views = Vec::new();
            footer.packed.is_some()
        });
    }

    /// The footer of the data file at `location`, read from the store the
    /// first time it is asked for: once, however many ask at that time.
    pub async fn get(&self, store: &dyn ObjectStore, location: &Path, size: u64) -> Result<Arc<ParquetMetaData>> {
        let (footer, packed) = {
            let mut held = self.held.lock().expect("footer cache");
            let entry = held.entry(location.clone()).or_default();
            entry.asked = crate::index::asked_now();
            (entry.whole.clone(), entry.packed.clone())
        };
        let read = footer.get_or_try_init(|| async {
            // Let go since it was read, and kept packed: made again from that.
            if let Some(packed) = packed {
                let started = Instant::now();
                if let Ok(metadata) = unpack(&packed) {
                    self.unpacked.fetch_add(1, Relaxed);
                    self.unpack_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
                    return Ok(Arc::new(metadata));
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
            // without which a copy is not read ([`crate::short`]).
            let kept = metadata.file_metadata().key_value_metadata().map(|all| all.iter().filter(|kv| kv.key == "ARROW:schema" || kv.key == siglake::batch::SHORT_FOOTER_KEY).cloned().collect::<Vec<_>>());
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
            Ok::<_, ParquetError>(metadata)
        });
        Ok(read.await?.clone())
    }

    /// `footer`, of the data file at `location`, as a scan that asks
    /// `asked` of its maps of attributes is to read it by: with what it
    /// says of a file's copy of the short ones where the map's is, in the
    /// row groups whose copy holds all that is asked. The footer itself
    /// for a file without a copy, as most are.
    pub fn by_key(&self, location: &Path, footer: Arc<ParquetMetaData>, asked: &crate::short::Asked) -> Arc<ParquetMetaData> {
        let Some(swaps) = crate::short::swaps(&footer, asked) else { return footer };
        let kept = |held: &HashMap<Path, HeldFooter>| held.get(location).and_then(|entry| entry.views.iter().find(|(of, ..)| *of == swaps).map(|(_, view, _)| view.clone()));
        if let Some(view) = kept(&self.held.lock().expect("footer cache")) {
            return view;
        }
        let Ok(view) = crate::short::view(&footer, &swaps) else { return footer };
        // What it takes beside the footer: all it says of the row groups
        // a second time. Where the pages are is the footer's own.
        let bytes = view.memory_size();
        let view = Arc::new(view);
        let mut held = self.held.lock().expect("footer cache");
        // Kept beside the footer it was made of, while that is held.
        if let Some(entry) = held.get_mut(location).filter(|entry| entry.whole.get().is_some_and(|whole| Arc::ptr_eq(whole, &footer))) {
            if let Some((_, first, _)) = entry.views.iter().find(|(of, ..)| *of == swaps) {
                return first.clone();
            }
            entry.views.insert(0, (swaps, view.clone(), bytes));
            entry.views.truncate(VIEWS_KEPT);
        }
        view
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
/// Whose turn it is goes by question ([`Share`]): of the row groups that
/// wait, the next to be read is one of the question that holds the least
/// room, and of that question's the one that came first. So a question's
/// row group waits behind one row group of another question at the most,
/// and not behind all that the other has waiting: a search of long text
/// that reads two thousand row groups by a hundred streams has a hundred
/// waiting at any time, and in one line a question about one row group
/// waited for them all, six seconds on a machine of sixteen processors
/// where it takes a tenth of one alone. The row group whose turn it is
/// waits for the room it needs and none passes it meanwhile, so one that
/// needs much is not kept waiting by many that need little. A question
/// alone is read as it came, as before, and the questions that read at
/// once hold as much of the room as one another.
///
/// A question that holds much is passed by every question that holds less,
/// and questions enough that each hold little could pass it for ever. So a
/// question whose row group has waited [`PASSED_OVER`] with none of its
/// row groups given room meanwhile has the next turn whatever it holds,
/// the one passed over the longest first: it is given a row group in each
/// such while at the least.
///
/// A row group that needs more than the room less what its own question
/// holds can be given room by its own question's row groups alone, when
/// they are let go. It has no turn until then and is in no other
/// question's way. At the head of the line it kept every question's row
/// groups waiting for room that none of them could give it, and where
/// its question's asker had stopped taking rows, so that nothing of the
/// question's was let go, nothing was read by anyone until the question
/// ended.
///
/// What the turns do not do. "One row group of another question at the
/// most" is so while the questions that wait are given room more often
/// than every [`PASSED_OVER`]. In a room so full that each waits longer
/// every one of them is passed over, the turn is that of the one given
/// room the longest ago, and a question that comes then holding nothing
/// waits that long itself and then for a row group of each of the others.
/// The row group in each such while is a question's and not a row
/// group's: a search of two thousand row groups that a steady stream of
/// questions holding less passes is read two row groups a second, and
/// its time limit ends it long before its last. A question whose asker
/// takes its rows slowly gives back none of what its streams hold: with
/// no other asking it is given all that its streams can read, and what
/// comes then waits for room until it ends, as in one line. And the
/// second rule, below, is one line still: past the mark a row group
/// stands behind all that came to it before.
///
/// A stream reads one row group at a time and takes room once for each, so
/// none waits for room while it holds some. The scans' streams are in no
/// order, so nothing above them waits for one stream while it keeps
/// another from going on.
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
    held: AtomicU64,
    held_most: AtomicU64,
    /// Row groups that waited for room, and for how long, summed.
    pub waits: AtomicU64,
    pub wait_ns: AtomicU64,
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
}

/// Room taken for a row group, given back when it is let go.
#[derive(Debug)]
struct Taken {
    room: Arc<ScanRoom>,
    pieces: u32,
    share: Arc<Share>,
}

impl Drop for Taken {
    fn drop(&mut self) {
        self.room.held.fetch_sub(u64::from(self.pieces), Relaxed);
        self.room.reading.fetch_sub(1, Relaxed);
        self.room.line.lock().expect("room").give_back(self.pieces, &self.share);
    }
}

/// How long a question with a row group waiting may be given no room
/// before the next turn is its own, whatever it holds ([`ScanRoom`]).
const PASSED_OVER: std::time::Duration = std::time::Duration::from_millis(500);

/// What one question holds of the room, by which the row groups that wait
/// take their turns ([`ScanRoom`]). Every scan of a question's plan has the
/// question's ([`Share::of_the_plan`]).
#[derive(Debug, Default)]
pub struct Share {
    /// In pieces. Changed with the room's line held.
    held: AtomicU64,
    /// When it was last given room, in the room's time ([`Line::now`]).
    given: AtomicU64,
}

tokio::task_local! {
    /// The share of the question whose plan this task is making.
    pub static PLANNED_FOR: Arc<Share>;
}

impl Share {
    /// The share of the question whose plan is being made by this task,
    /// which its scans are made in; a scan made for no question has one of
    /// its own.
    pub fn of_the_plan() -> Arc<Share> {
        Share::planned_for().unwrap_or_default()
    }

    /// The share of the question whose plan this task is making, where it
    /// is making one.
    pub fn planned_for() -> Option<Arc<Share>> {
        PLANNED_FOR.try_with(Arc::clone).ok()
    }
}

/// The room that is free and the row groups that wait for some.
#[derive(Debug)]
struct Line {
    /// In pieces: the room, and what of it no row group has been given.
    most: u32,
    free: u32,
    /// As they came, each with the number it came with.
    waiting: Vec<Waits>,
    came: u64,
    /// What the room's time is counted from.
    began: Instant,
}

#[derive(Debug)]
struct Waits {
    came: u64,
    /// When, in the room's time.
    since: u64,
    pieces: u32,
    share: Arc<Share>,
    go: tokio::sync::oneshot::Sender<()>,
}

impl Waits {
    /// Whether it needs more than the room less what its own question
    /// holds: room that every other question could let go of and it would
    /// still not have.
    fn for_its_own(&self, most: u32) -> bool {
        u64::from(self.pieces) + self.share.held.load(Relaxed) > u64::from(most)
    }
}

impl Line {
    /// The room's time: milliseconds since it was made, and never 0.
    fn now(&self) -> u64 {
        self.began.elapsed().as_millis() as u64 + 1
    }

    /// Give room to those whose turn it is, while there is room for them:
    /// first one of a question passed over too long ([`PASSED_OVER`]), the
    /// longest first; then the one whose question holds the least, and of
    /// a question's the one that came first. One that does not fit waits,
    /// and none passes it. One that waits for its own question's room
    /// ([`Waits::for_its_own`]) has no turn: it has one again when its
    /// question has let go of enough, which is told here as all that is
    /// let go is ([`Line::give_back`]).
    fn turns(&mut self) {
        loop {
            let (now, most) = (self.now(), self.most);
            let turn = |waits: &Waits| {
                // Since it was last given room, or since this one came.
                let passed_since = waits.share.given.load(Relaxed).max(waits.since);
                match now.saturating_sub(passed_since) > PASSED_OVER.as_millis() as u64 {
                    true => (0, passed_since, waits.came),
                    false => (1, waits.share.held.load(Relaxed), waits.came),
                }
            };
            let Some(at) = (0..self.waiting.len()).filter(|&at| !self.waiting[at].for_its_own(most)).min_by_key(|&at| turn(&self.waiting[at])) else { return };
            if self.waiting[at].pieces > self.free {
                return;
            }
            let next = self.waiting.remove(at);
            self.free -= next.pieces;
            next.share.held.fetch_add(u64::from(next.pieces), Relaxed);
            next.share.given.store(now, Relaxed);
            // One that has stopped waiting gives it back ([`Waiting`]).
            let _ = next.go.send(());
        }
    }

    fn give_back(&mut self, pieces: u32, share: &Share) {
        self.free += pieces;
        share.held.fetch_sub(u64::from(pieces), Relaxed);
        self.turns();
    }
}

/// A row group in the room's line, or with room it has not yet been given
/// to read with: one that stops waiting leaves the line, or gives back
/// what it was given meanwhile.
struct Waiting<'a> {
    room: &'a ScanRoom,
    came: u64,
    pieces: u32,
    share: &'a Arc<Share>,
    /// The room is the row group's own ([`Taken`]).
    taken: bool,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if self.taken {
            return;
        }
        let mut line = self.room.line.lock().expect("room");
        match line.waiting.iter().position(|waits| waits.came == self.came) {
            // It may have been the one none might pass.
            Some(at) => {
                line.waiting.remove(at);
                line.turns();
            }
            None => line.give_back(self.pieces, self.share),
        }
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
            line: Mutex::new(Line { most, free: most, waiting: Vec::new(), came: 0, began: Instant::now() }),
            most,
            held: AtomicU64::new(0),
            held_most: AtomicU64::new(0),
            waits: AtomicU64::new(0),
            wait_ns: AtomicU64::new(0),
            high,
            memory: crate::held::Memory::read_by(memory),
            eased: AtomicU64::new(0),
            eased_ns: AtomicU64::new(0),
            reading: AtomicU64::new(0),
            turn: tokio::sync::Mutex::new(()),
        })
    }

    /// The mark, see [`ScanRoom::watching`].
    pub fn high(&self) -> u64 {
        self.high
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
            let _turn = self.turn.lock().await;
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
        let line = self.line.lock().expect("room");
        (u64::from(line.free) * ROOM_PIECE, line.waiting.len())
    }

    /// Wait for room for `bytes` and take it, for a row group of the
    /// question whose share of the room `share` is. What needs more than
    /// all the room there is takes all of it, and is read alone.
    async fn take(self: &Arc<Self>, bytes: u64, share: &Arc<Share>) -> Taken {
        let pieces = bytes.div_ceil(ROOM_PIECE).clamp(1, u64::from(self.most)) as u32;
        // It joins the line, and has its room at once if its turn is now.
        let (came, mut go) = {
            let mut line = self.line.lock().expect("room");
            let (came, since, (go, told)) = (line.came, line.now(), tokio::sync::oneshot::channel());
            line.came += 1;
            line.waiting.push(Waits { came, since, pieces, share: share.clone(), go });
            line.turns();
            (came, told)
        };
        let mut waiting = Waiting { room: self, came, pieces, share, taken: false };
        if go.try_recv().is_err() {
            let began = Instant::now();
            self.waits.fetch_add(1, Relaxed);
            // It is told when it has its room, and its place in the line
            // is not let go of before that.
            let _ = (&mut go).await;
            self.wait_ns.fetch_add(began.elapsed().as_nanos() as u64, Relaxed);
        }
        // Nothing waits between the row group being counted among those
        // read and `Taken`, which takes it out of the count again: one
        // that stops waiting here is in no count.
        self.eased().await;
        let held = self.held.fetch_add(u64::from(pieces), Relaxed) + u64::from(pieces);
        self.held_most.fetch_max(held, Relaxed);
        waiting.taken = true;
        Taken { room: self.clone(), pieces, share: share.clone() }
    }
}

/// The bytes reading row group `row_group` of a file with `footer` is taken
/// to hold at once: of each column named in `columns` (every column when
/// there is no list), what is fetched of it, a page of it opened, and
/// [`BATCHES_HELD`] batches of its rows as they are in memory, or all the
/// rows read if they are fewer. All the row group's rows are read, or
/// `chosen` of them: then no more pages are fetched than rows are chosen,
/// where the footer says where the pages are. It is told from the footer
/// alone, and is no more than an estimate.
pub fn held_reading(footer: &ParquetMetaData, row_group: usize, chosen: Option<u64>, columns: Option<&HashSet<String>>) -> u64 {
    let Some(group) = footer.row_groups().get(row_group) else { return 0 };
    let rows = group.num_rows().max(1) as u64;
    let read = chosen.map_or(rows, |chosen| chosen.min(rows));
    let pages = footer.page_index_for_row_group(row_group);
    let mut held = 0u64;
    for (leaf, column) in group.columns().iter().enumerate() {
        if columns.is_some_and(|columns| !column.column_path().parts().first().is_some_and(|root| columns.contains(root))) {
            continue;
        }
        let (stored, plain) = (column.compressed_size().max(0) as u64, column.uncompressed_size().max(0) as u64);
        let n_pages = pages.page_locations(leaf).map_or(0, |pages| pages.len() as u64);
        let fetched = match chosen {
            Some(_) if n_pages > read => stored * read / n_pages,
            _ => stored,
        };
        let page = if n_pages > 0 { plain / n_pages } else { plain.min(1 << 20) };
        let a_row = (plain / rows).max(ROW_LEAST);
        held += fetched + page + a_row * read.min(BATCHES_HELD * BATCH_ROWS);
    }
    held
}

#[derive(Debug)]
pub struct Factory {
    store: Arc<dyn ObjectStore>,
    footers: Arc<Footers>,
    room: Option<Arc<ScanRoom>>,
    columns: Option<Arc<HashSet<String>>>,
    /// What the question the scan is of holds of the room.
    share: Arc<Share>,
}

impl Factory {
    pub fn new(store: Arc<dyn ObjectStore>, footers: Arc<Footers>) -> Self {
        Factory { store, footers, room: None, columns: None, share: Arc::default() }
    }

    /// The same, reading a row group when `room` has room for what reading
    /// `columns` of it holds: every column when there is no list. Its row
    /// groups take their turns as those of the question whose plan is
    /// being made ([`Share::of_the_plan`]).
    pub fn waiting_for(self, room: Option<Arc<ScanRoom>>, columns: Option<HashSet<String>>) -> Self {
        Factory { room, columns: columns.map(Arc::new), share: Share::of_the_plan(), ..self }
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
            columns: self.columns.clone(),
            reads: file.extension::<ParquetAccessPlan>().map(|plan| {
                let read = plan.inner().iter().enumerate().filter_map(|(row_group, access)| match access {
                    RowGroupAccess::Skip => None,
                    RowGroupAccess::Scan => Some((row_group, None)),
                    RowGroupAccess::Selection(rows) => Some((row_group, Some(rows.row_count() as u64))),
                });
                read.collect()
            }),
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
    share: Arc<Share>,
    columns: Option<Arc<HashSet<String>>>,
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
            Some(reads) => reads.iter().map(|&(row_group, chosen)| held_reading(&footer, row_group, chosen, columns)).max(),
            None => (0..footer.num_row_groups()).map(|row_group| held_reading(&footer, row_group, None, columns)).max(),
        };
        admission.taken = Some(admission.room.take(most.unwrap_or(0), &admission.share).await);
        Ok(())
    }

    /// The file's footer as this scan reads it ([`Footers::by_key`]).
    async fn footer(&self) -> Result<Arc<ParquetMetaData>> {
        let footer = self.footers.get(self.store.as_ref(), &self.location, self.size).await?;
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
    use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector};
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
        assert_eq!((footers.held(), footers.packed().0, footers.read.load(Relaxed)), (1, 1, 1));
        let (_, _, whole, packed) = footers.asked().pop().unwrap();
        assert!(packed * 4 < whole, "{packed} bytes packed of {whole}");
        // Its size is counted once and said the same after.
        assert_eq!((whole, footers.asked().pop().unwrap().2), (first.memory_size(), whole));

        // Let go: what is packed stays, and the footer is made from it, the same.
        footers.hold_packed(|_| true);
        assert_eq!((footers.held(), footers.packed().0), (0, 1));
        assert_eq!(footers.asked().pop().unwrap().2, 0);
        let again = footers.get(&store, &path, size).await.unwrap();
        // Made again, its size is counted again: not what the first took.
        assert_eq!(footers.asked().pop().unwrap().2, again.memory_size());
        assert_eq!((footers.read.load(Relaxed), footers.unpacked.load(Relaxed), footers.held()), (1, 1, 1));
        assert!(!Arc::ptr_eq(&first, &again));
        assert_eq!(again.file_metadata().num_rows(), 1000);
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

        // Let go altogether: read from the store again.
        footers.retain(|_| false);
        assert_eq!((footers.held(), footers.packed().0), (0, 0));
        footers.get(&store, &path, size).await.unwrap();
        assert_eq!((footers.read.load(Relaxed), footers.unpacked.load(Relaxed)), (2, 1));
        // And one let go before it was packed is read again as well.
        let unpacked = Footers::new(1 << 10).compact(vec![0, 1]);
        unpacked.get(&store, &path, size).await.unwrap();
        unpacked.hold_packed(|_| true);
        unpacked.get(&store, &path, size).await.unwrap();
        assert_eq!(unpacked.read.load(Relaxed) + unpacked.unpacked.load(Relaxed), 2);

        // Read whole, nothing is kept packed and letting go lets go of all.
        let whole = Footers::new(1 << 10);
        whole.get(&store, &path, size).await.unwrap();
        assert_eq!((whole.held(), whole.packed().0), (1, 0));
        whole.hold_packed(|_| true);
        assert!(whole.asked().is_empty());
    }

    /// The room a row group that waited is given: one left waiting fails
    /// its test and does not hold it up.
    async fn in_turn(waiting: tokio::task::JoinHandle<Taken>) -> Taken {
        tokio::time::timeout(std::time::Duration::from_secs(5), waiting).await.expect("room for the row group whose turn it is").unwrap()
    }

    /// Told by its waits: how many row groups have begun to wait.
    async fn waits(room: &ScanRoom, many: u64) {
        while room.waits.load(Relaxed) < many {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    #[tokio::test]
    async fn the_row_groups_that_wait_for_room_take_turns_by_question() {
        let a_while = std::time::Duration::from_millis(20);
        let room = ScanRoom::of(64 << 10);
        let (long, short): (Arc<Share>, Arc<Share>) = Default::default();
        let waiting = |bytes: u64, share: &Arc<Share>| {
            let (room, share) = (room.clone(), share.clone());
            tokio::spawn(async move { room.take(bytes, &share).await })
        };
        // A question with many row groups to read holds what there is room
        // for, and three more of its row groups wait.
        let first = room.take(40 << 10, &long).await;
        let more = [waiting(40 << 10, &long), waiting(40 << 10, &long), waiting(40 << 10, &long)];
        waits(&room, 3).await;
        // Another question's row group, which there is room for, is read
        // at once: it does not stand behind the three.
        let one = tokio::time::timeout(a_while, room.take(16 << 10, &short)).await.expect("a turn for the question that holds nothing");
        assert_eq!((room.held(), room.waits.load(Relaxed)), (56 << 10, 3));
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
        assert_eq!((long.held.load(Relaxed), short.held.load(Relaxed), room.line.lock().unwrap().free), (0, 0, 16));
    }

    #[tokio::test]
    async fn a_question_passed_over_too_long_has_the_next_turn_whatever_it_holds() {
        let room = ScanRoom::of(64 << 10);
        let long: Arc<Share> = Arc::default();
        let waiting = |bytes: u64, share: &Arc<Share>| {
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
        assert_eq!((long.held.load(Relaxed), room.line.lock().unwrap().free), (16, 0));
        // Given room, it is passed again by those that hold less.
        let again = waiting(16 << 10, &long);
        waits(&room, 4).await;
        drop(passed);
        let second = in_turn(second).await;
        assert!(!again.is_finished());
        drop((held, second));
        drop(in_turn(again).await);
        assert_eq!(room.held(), 0);
    }

    #[tokio::test]
    async fn a_row_group_that_needs_most_of_the_room_has_it_though_others_keep_coming() {
        let a_while = std::time::Duration::from_millis(20);
        let room = ScanRoom::of(64 << 10);
        let long: Arc<Share> = Arc::default();
        let waiting = |bytes: u64, share: &Arc<Share>| {
            let (room, share) = (room.clone(), share.clone());
            tokio::spawn(async move { room.take(bytes, &share).await })
        };
        // A question holds some of the room and so does another, and a row
        // group of the first needs all the room that its own does not hold.
        let (own, other) = (room.take(16 << 10, &long).await, room.take(16 << 10, &Arc::default()).await);
        let much = waiting(48 << 10, &long);
        waits(&room, 1).await;
        // A question that holds nothing comes: there is room for it, and
        // the turn is its own.
        let came = tokio::time::timeout(a_while, room.take(16 << 10, &Arc::default())).await.expect("a turn for the question that holds nothing");
        // Passed over for as long as a question may be, the one that needs
        // much has the next turn, and what comes then waits behind it
        // though there is room for it.
        tokio::time::sleep(PASSED_OVER + std::time::Duration::from_millis(50)).await;
        let behind = waiting(16 << 10, &Arc::default());
        waits(&room, 2).await;
        tokio::time::sleep(a_while).await;
        assert!(!behind.is_finished() && !much.is_finished());
        assert_eq!(room.line.lock().unwrap().free, 4);
        // So what the others hold is given back with nothing new begun,
        // and it has its room when the last of that is.
        drop(other);
        tokio::time::sleep(a_while).await;
        assert!(!much.is_finished() && !behind.is_finished());
        drop(came);
        let much = in_turn(much).await;
        assert_eq!((room.held(), room.line.lock().unwrap().free), (room.most(), 0));
        assert!(!behind.is_finished());
        // Then the one behind it.
        drop((own, much));
        drop(in_turn(behind).await);
        let line = room.line.lock().unwrap();
        assert_eq!((room.held(), line.free, line.waiting.len(), long.held.load(Relaxed)), (0, 16, 0, 0));
    }

    #[tokio::test]
    async fn a_row_group_that_waits_for_its_own_questions_room_is_in_no_others_way() {
        let a_while = std::time::Duration::from_millis(20);
        let room = ScanRoom::of(64 << 10);
        let (stalled, other): (Arc<Share>, Arc<Share>) = Default::default();
        // A question holds twelve of the room's sixteen pieces and its
        // asker takes no more rows: what it holds is not let go, and a row
        // group of it that needs all the room is in the line and is
        // polled no more.
        let held = room.take(48 << 10, &stalled).await;
        let mut unpolled = Box::pin(room.take(64 << 10, &stalled));
        assert!(tokio::time::timeout(a_while, unpolled.as_mut()).await.is_err());
        assert_eq!((room.waits.load(Relaxed), room.line.lock().unwrap().waiting.len()), (1, 1));
        // Passed over for as long as a question may be, it would have the
        // next turn whatever its question holds, and nothing fits it. But
        // the room it needs is its own question's to let go: another
        // question's row groups are read meanwhile, as they come,
        tokio::time::sleep(PASSED_OVER + std::time::Duration::from_millis(50)).await;
        let one = tokio::time::timeout(a_while, room.take(4 << 10, &other)).await.expect("room for a question beside the one that waits for its own");
        let next = tokio::time::timeout(a_while, room.take(8 << 10, &other)).await.expect("room for its next row group");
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
        assert_eq!((room.held(), room.line.lock().unwrap().free), (64 << 10, 0));
        // Its own question lets go of what it held. The turn is then its
        // own, as one passed over, and none passes it though there is
        // room: a question that needs much is not kept waiting by those
        // that need little once it is theirs to give.
        drop(held);
        assert!(tokio::time::timeout(a_while, room.take(4 << 10, &other)).await.is_err());
        assert_eq!(room.line.lock().unwrap().free, 12);
        drop((next, waiting));
        let all = tokio::time::timeout(a_while, unpolled).await.expect("all the room for the one that waited for its own");
        assert_eq!((room.held(), stalled.held.load(Relaxed), other.held.load(Relaxed)), (room.most(), 16, 0));
        drop(all);
        let line = room.line.lock().unwrap();
        assert_eq!((room.held(), line.free, line.waiting.len()), (0, 16, 0));
    }

    /// What the line takes to say whose turn it is with many waiting: it
    /// looks at every one of them, and takes one out of the middle, each
    /// time a row group is let go or comes, with the line held. Printed,
    /// not judged: `cargo test --release --lib the_line_with_sixty_four --
    /// --ignored --nocapture`.
    #[tokio::test]
    #[ignore = "a measurement, run by name"]
    async fn the_line_with_sixty_four_questions_of_128_streams_waiting() {
        const QUESTIONS: usize = 64;
        const STREAMS: usize = 128;
        const TIMES: u32 = 2000;
        // Each question holds what one of its streams reads, which fills
        // the room, and a row group of each of its streams waits.
        let room = ScanRoom::of(QUESTIONS * (64 << 10));
        let shares: Vec<Arc<Share>> = (0..QUESTIONS).map(|_| Arc::default()).collect();
        let (given, mut read) = tokio::sync::mpsc::unbounded_channel();
        let waiting = |share: &Arc<Share>| {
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
        // A look that gives no one room: the one whose turn it is does not fit.
        let began = Instant::now();
        for _ in 0..TIMES {
            room.line.lock().unwrap().turns();
        }
        let look = began.elapsed() / TIMES;
        // A row group let go, and the next given its room: two looks, and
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
        let waiting_now = room.line.lock().unwrap().waiting.len();
        eprintln!("the line with {waiting_now} row groups of {QUESTIONS} questions waiting: a look for whose turn it is {look:?}; a row group let go and the next given room {:?}", let_go / TIMES);
        assert_eq!(waiting_now, QUESTIONS * STREAMS);
    }

    #[tokio::test]
    async fn a_row_group_that_stops_waiting_leaves_the_line_to_the_next() {
        let room = ScanRoom::of(64 << 10);
        let (one, other): (Arc<Share>, Arc<Share>) = Default::default();
        let held = room.take(40 << 10, &other).await;
        // The one whose turn it is needs more than is free, and one of the
        // question that holds more waits behind it.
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
        let line = room.line.lock().unwrap();
        assert_eq!((line.free, line.waiting.len(), other.held.load(Relaxed), room.held()), (16, 0, 0, 0));
    }

    #[tokio::test]
    async fn room_for_a_row_group_is_waited_for_and_given_back() {
        let room = ScanRoom::of(64 << 10);
        assert_eq!((room.most(), room.held(), room.held_most()), (64 << 10, 0, 0));
        let first = room.take(40 << 10, &Arc::default()).await;
        assert_eq!((room.held(), room.waits.load(Relaxed)), (40 << 10, 0));
        // No room for as much again while the first is held: it waits, and
        // one that stops waiting has taken nothing.
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20), room.take(40 << 10, &Arc::default())).await.is_err());
        assert_eq!((room.held(), room.waits.load(Relaxed)), (40 << 10, 1));
        // What fits beside it does not wait.
        let beside = room.take(20 << 10, &Arc::default()).await;
        assert_eq!((room.held(), room.waits.load(Relaxed)), (60 << 10, 1));
        // One that waits is given the room when it is given back.
        let waiting = tokio::spawn({
            let room = room.clone();
            async move { room.take(40 << 10, &Arc::default()).await }
        });
        while room.waits.load(Relaxed) < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        drop(first);
        let second = waiting.await.unwrap();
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
        let whole = held_reading(&footer, 1, None, None);
        // Every column: what is stored of each, and its 250 rows in memory
        // at no less than eight bytes a row a leaf.
        let stored: u64 = group.columns().iter().map(|column| column.compressed_size() as u64).sum();
        assert!(whole >= stored + 6 * 250 * ROW_LEAST, "{whole} for {stored} stored");
        // The columns named, a map by its name: together what all are.
        let (text, rest) = (held_reading(&footer, 1, None, Some(&named(&["body"]))), held_reading(&footer, 1, None, Some(&named(&["at", "name", "id", "attrs"]))));
        assert!(text > 0 && rest > 0 && text + rest == whole, "{text} + {rest} of {whole}");
        assert_eq!(held_reading(&footer, 1, None, Some(&named(&[]))), 0);
        assert_eq!(held_reading(&footer, 1, None, Some(&named(&["not_there"]))), 0);
        // Two rows chosen of 250, in five pages: two pages fetched at the
        // most, and two rows in memory.
        let (few, body) = (held_reading(&footer, 1, Some(2), Some(&named(&["body"]))), group.column(2));
        let (stored, plain) = (body.compressed_size() as u64, body.uncompressed_size() as u64);
        assert_eq!(few, stored * 2 / 5 + plain / 5 + (plain / 250).max(ROW_LEAST) * 2);
        assert!(few < text);
        // More rows chosen than there are pages: every page.
        assert_eq!(held_reading(&footer, 1, Some(100), Some(&named(&["body"]))), stored + plain / 5 + (plain / 250).max(ROW_LEAST) * 100);
        // A row group the file has not: nothing.
        assert_eq!(held_reading(&footer, 4, None, None), 0);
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
            admission: Some(Admission { room: room.clone(), share: Arc::default(), columns: None, reads: Some(vec![(row_group, None)]), taken: None }),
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
