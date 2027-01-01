//! The logs table, as DataFusion sees it.
//!
//! A scan is planned in three steps. The table's manifests give the data
//! files and the time each covers, which drops the files outside the query's
//! time range. Each remaining file's index is asked which rows match the
//! query's text questions. What is left for Parquet is those rows of those
//! files, and when the query only counts, nothing at all: the index's answer
//! is the count.
//!
//! Parquet reads a row group at a time, and each read waits on the store far
//! longer than it works. So the scan is cut into row groups, each with its
//! own rows to read, and they are dealt to many more streams than there are
//! cores: what bounds a scan is how many reads are in the air at once.
//!
//! What DataFusion is told about each filter:
//!
//! * text questions the index answers exactly, comparisons of the time
//!   column with a constant, and whether a column whose values the index
//!   holds is or is not a given value: handled here, and not checked again;
//! * a text question the index can only narrow (a phrase, a word too short
//!   for it): the scan returns candidates and DataFusion checks each row;
//! * a comparison of another plain column with a constant: given to the
//!   Parquet reader to skip with, and checked again by DataFusion;
//! * anything else: DataFusion's alone.
//!
//! A query that counts rows by columns whose values the index holds reads no
//! rows at all: see [`LogsTable::count_by`] and `counts`.
//!
//! A query that keeps a few rows does not need every file. The files are in
//! time order, each a short stretch of it, so the newest few are asked first
//! and the rest only when those do not hold enough: for a query that takes
//! any rows up to a limit, and for one that takes the rows with the latest
//! times or the earliest, which `newest` hands to [`LogsTable::scan_rows`].

use std::collections::{BTreeMap, HashMap};
use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The clock the versions kept for parts of questions are aged by
/// ([`Told`]): the runtime's, which a test moves without waiting.
type ToldAt = tokio::time::Instant;

use anyhow::Context;
use arrow::array::{AsArray, RecordBatch, RecordBatchOptions, StringArray};
use arrow::datatypes::{DataType, Int64Type, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, ScalarValue, Statistics};
use datafusion::common::stats::Precision;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, ParquetRowSelection, RowGroupAccess};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::expr::{Cast, InList, TryCast};
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{replace_children_if_necessary, Boundedness, EmissionType};
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning, PlanProperties};
use futures::StreamExt;
use object_store::path::Path;
use object_store::ObjectMeta;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::statistics::Statistics as ParquetStatistics;
use siglake::batch::{col, Shape};
use siglake::index::{attribute_key, bool_text, double_text, int_text, minute_of, minute_value, severity_values, value_minute, Compare, FIELD_VALUE_MAX, MINUTE_FIELD, SEVERITY_FIELD};
use siglake::room::READ_ROWS;
use siglake::sink::Store;

use crate::bound::{Counted, Said, TimesRead, TimesUnread};
use crate::index::{Bitmap, Indexes, Matched, Node};
use crate::pack::{Overlays, PackAt, Packs, Tallied};
use crate::parquet_io::{long_texts, rows_holding, short_texts, Factory, Footer, Footers, Reads, RoomShare, LONGEST_SHORT};
use crate::text::{Indexed, Text, ATTRIBUTE, FUNCTIONS};
use crate::udf::literal_string;

pub mod attributes;

/// What each of `asks` gives, in their order, with at most `limit` of them
/// in the air at once.
///
/// Not the stream's own `buffered`, which starts another only when the
/// earliest still running has finished: of 800 files asked 256 at a time,
/// each needing one request of the store, the answer then waits for the
/// slowest request of four lots one after another. Here a slow one holds
/// back nothing but itself.
async fn in_order<T, F>(asks: impl futures::Stream<Item = F>, limit: usize) -> Result<Vec<T>>
where
    F: std::future::Future<Output = Result<T>>,
{
    let asks: Vec<F> = asks.collect().await;
    let mut out: Vec<Option<T>> = Vec::with_capacity(asks.len());
    out.resize_with(asks.len(), || None);
    let mut waiting = asks.into_iter().enumerate();
    let mut running = futures::stream::FuturesUnordered::new();
    loop {
        while running.len() < limit.max(1) {
            let Some((n, ask)) = waiting.next() else { break };
            running.push(Numbered { n, ask: Box::pin(ask) });
        }
        let Some((n, result)) = running.next().await else { break };
        out[n] = Some(result?);
    }
    Ok(out.into_iter().flatten().collect())
}

/// A future and which of several it is.
struct Numbered<F> {
    n: usize,
    ask: std::pin::Pin<Box<F>>,
}

impl<F: std::future::Future> std::future::Future for Numbered<F> {
    type Output = (usize, F::Output);

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        let n = self.n;
        self.ask.as_mut().poll(cx).map(|out| (n, out))
    }
}

/// A lookup in a table's index for the question `own` is of, on a task of
/// its own: the room it asks for there is counted to that question
/// ([`crate::held::counted`]). Every lookup made for a question is begun
/// here.
fn looked_up<T: Send + 'static>(own: Option<Arc<crate::held::Own>>, lookup: impl std::future::Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T> {
    // Some kilobytes, which `counted` would hold in three places and a task copies
    // whenever it is moved: put in one, where it stays.
    tokio::spawn(crate::held::counted(own, Box::pin(lookup)))
}

fn df(err: anyhow::Error) -> DataFusionError {
    // The catalog being away stays known for what it is: see
    // `Unanswered::of`.
    match siglake::catalog::away(&err) {
        true => DataFusionError::External(Box::new(siglake::catalog::Away::said(format!("{err:#}")))),
        // So does an index's part of an answer for which the questions
        // under way left no room: the question is given up as one that
        // would hold too much is.
        false if err.chain().any(|cause| cause.is::<crate::held::NoRoom>()) => DataFusionError::ResourcesExhausted(format!("{err:#}")),
        false => DataFusionError::External(err.into()),
    }
}

/// A data file of the table and where its index is.
#[derive(Debug, Clone)]
struct File {
    key: Path,
    size: u64,
    rows: u64,
    min_ts_ns: i64,
    max_ts_ns: i64,
    index: Option<(Path, u64)>,
    /// The bytes at the end of its index that hold the index's directory,
    /// where the table says and the reader goes by what it says
    /// ([`ScanOptions::index_tails`]): 0 where not.
    tail: u64,
}

/// What a question is forecast to take of a table, from the table's list
/// alone ([`LogsTable::forecast`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Forecast {
    /// The bytes of the files whose times it does not leave out.
    pub(crate) bytes: u64,
    /// Of a count that the dictionaries of the files' indexes alone tell:
    /// how many indexes it asks, which is all its work.
    pub(crate) indexes: Option<usize>,
}

#[derive(Debug)]
struct Loaded {
    version: u64,
    rows: u64,
    files: Vec<File>,
    /// The files came from the version's file list, not from its manifests.
    listed: bool,
    /// What the table says its files' indexes hold.
    indexed: Indexed,
    /// The table's term packs, as the table names them.
    packs: Vec<PackAt>,
    /// The gathered manifests the version's list names apart, whose files
    /// the process keeps once read ([`siglake::iceberg::Snapshot::gathered`]).
    gathered: Vec<String>,
    /// What the parts of questions are told from of this version's files
    /// ([`crate::shared::Ranked`]): made when the first part is planned at
    /// the version, and never for a reader that plans no part.
    ranked: OnceLock<Arc<crate::shared::Ranked>>,
    /// Where the version's metadata is, of a table kept in a catalog.
    metadata: Option<Box<str>>,
}

impl Loaded {
    /// What a reader holds of a version of the table at `store`, from the
    /// version as the store gave it: each file's place, sizes and times,
    /// what the table says its indexes hold, and its term packs.
    fn of(store: &Store, shape: Shape, options: &ScanOptions, snapshot: siglake::iceberg::Snapshot) -> anyhow::Result<Arc<Loaded>> {
        let root = store.url.trim_end_matches('/');
        let key = |url: &str| -> anyhow::Result<Path> {
            let relative = url.strip_prefix(root).with_context(|| format!("{url} is outside the table location"))?;
            Ok(store.key(relative.trim_start_matches('/')))
        };
        let mut files = Vec::with_capacity(snapshot.files.len());
        for f in &snapshot.files {
            let (index, tail) = match &f.index {
                Some(index) => (Some((key(&index.path)?, index.size)), if options.index_tails { index.tail } else { 0 }),
                None => (None, 0),
            };
            files.push(File { key: key(&f.path)?, size: f.size, rows: f.rows, min_ts_ns: f.min_ts_ns, max_ts_ns: f.max_ts_ns, index, tail });
        }
        // Newest first: a query for the latest rows meets them early.
        files.sort_by_key(|f| std::cmp::Reverse(f.max_ts_ns));
        let mut indexed = if snapshot.positions { Indexed::POSITIONS } else { Indexed::WORDS }.with_fields(&snapshot.fields).of_text(shape.text_column().0).of_key(shape.key_column().map(|(column, _)| column));
        indexed.severity &= options.severity;
        let packs = snapshot
            .packs
            .iter()
            .map(|pack| Ok(PackAt { key: key(&pack.path)?, size: pack.size, tail: pack.tail, tally: pack.tally.map(|(offset, length)| offset..offset + length), least: pack.least }))
            .collect::<anyhow::Result<Vec<PackAt>>>()?;
        Ok(Arc::new(Loaded { version: snapshot.version, rows: snapshot.rows, files, listed: snapshot.listed, indexed, packs, gathered: snapshot.gathered, ranked: OnceLock::new(), metadata: snapshot.metadata.map(String::into_boxed_str) }))
    }

    /// The bytes it is reckoned to hold, with the ranking of its files made:
    /// what its files, their names and the ranking ask of the allocator, and
    /// a fourth more, which is by how much more a process was seen to grow
    /// (`a_kept_version_and_its_ranking_hold`).
    fn holds(&self) -> u64 {
        let names = |file: &File| 2 * AsRef::<str>::as_ref(&file.key).len() + file.index.as_ref().map_or(0, |(key, _)| AsRef::<str>::as_ref(key).len());
        let asks = self.files.iter().map(names).sum::<usize>() + self.files.capacity() * std::mem::size_of::<File>() + crate::shared::Ranked::table_of(self.files.len());
        (asks + asks / 4) as u64
    }

    /// What the parts of questions are told from of this version's files:
    /// made once for the version, by whichever part asks first.
    fn ranked(&self) -> Arc<crate::shared::Ranked> {
        self.ranked.get_or_init(|| Arc::new(crate::shared::Ranked::of(self.files.iter().map(|file| (&file.key, file.size, file.rows, file.min_ts_ns, file.max_ts_ns))))).clone()
    }

    /// Where the directories of the version's index files lie, as the table
    /// says: each index file with the bytes at its end that hold it.
    fn tails(&self) -> impl Iterator<Item = (Path, u64)> + '_ {
        self.files.iter().filter(|file| file.tail > 0).filter_map(|file| file.index.as_ref().map(|(key, _)| (key.clone(), file.tail)))
    }

    /// The version's index files.
    fn indexes(&self) -> impl Iterator<Item = &Path> {
        self.files.iter().filter_map(|file| file.index.as_ref().map(|(key, _)| key))
    }
}

/// The most versions of a table a reader keeps beside the one it answers
/// its own questions from, see [`Told`].
const TOLD_MOST: usize = 4;
/// How long such a version is kept after a part was last planned at it.
const TOLD_FOR: Duration = Duration::from_secs(60);
/// The most versions of a table that are read at once for parts of
/// questions ([`LogsTable::read_at`]): as many as are kept, since what one
/// more read came to would take the place of one of theirs. A part told a
/// version past them is refused, and the reader that asked runs it.
pub(crate) const TOLD_READ_AT_ONCE: usize = TOLD_MOST;
/// How far behind this reader a reader that asks it for a part may be in
/// following their table, their clocks' difference with it: a part is
/// planned at no version earlier than the one this reader answered from so
/// long before the part's question was asked ([`LogsTable::not_before`]).
/// A reader looks at its table every second unless told otherwise, and
/// reads a version in less: a minute is for the look that failed, the list
/// that was slow to come and the reader that looks less often.
pub(crate) const TOLD_BEHIND: Duration = Duration::from_secs(60);
/// The most versions a reader remembers having left ([`Told::left`]).
const LEFT_MOST: usize = 1024;

/// The versions of a table a reader keeps beside the one it answers its own
/// questions from: those that parts of questions were told to be planned at
/// ([`crate::shared`]), each with when a part was last planned at it.
///
/// Readers of a table that is being written hold different versions most of
/// the time, and the parts of one question are of one version's rows: so a
/// reader that is asked for a part at a version it does not hold reads that
/// version's list of files, and keeps it here for the parts that follow,
/// which are mostly of the same few versions. So it keeps the version it
/// leaves when it follows the table to a later one, where parts are planned
/// of the table at all: that is the version the readers that have not
/// followed so far still ask at. A version kept is never the one the
/// reader's own questions are answered from ([`Told::held`]), and those are
/// answered from the newest the reader has followed the table to, whatever
/// is kept here.
///
/// What is kept is bounded in number: [`TOLD_MOST`] versions at the most,
/// the one a part was planned at longest ago making room for another. And a
/// version that no part was planned at for [`TOLD_FOR`] is let go, the next
/// time a part of a question is planned of the table, at whatever version,
/// or the table is looked at for a newer one ([`crate::Engine::follow`]). A
/// plan that was made at a version keeps that version's list for itself:
/// letting go here ends nothing that is under way.
///
/// A version earlier than the one held is planned at for a while only.
/// Every part planned at a version keeps it for [`TOLD_FOR`] more, and a
/// kept version is planned at without a look at the store: but a part is
/// planned at no version earlier than the one this reader answered its own
/// questions from [`TOLD_BEHIND`] before the part's question was asked
/// ([`LogsTable::not_before`]), kept or not, and a server holds that
/// instant to be no longer ago than a question may run
/// ([`crate::shared::Sent::asked_lately`]). So the parts told a version
/// stop being planned that long after this reader went on from it, and the
/// version is let go [`TOLD_FOR`] after the last of them.
///
/// A version later than the one held is not bounded in time: it stays
/// kept for as long as parts are planned at it more often than every
/// [`TOLD_FOR`], which they are only while this reader and the readers
/// that ask all stand still, and then also after the table's upkeep has
/// taken the version out of the store. A part planned at it then reads
/// what this reader still holds of its files and is told by the store that
/// the rest are gone, which fails it; it is not answered short of rows.
/// What ends it is the readers that ask: each asks at the version it
/// holds, and follows the table.
///
/// What a kept version holds in memory is its list of files and, once a
/// part is planned at it, the ranking of them. Of 190,000 files whose
/// names are a hundred bytes each, the list asks 54 MB of the allocator
/// and the ranking 26 MB, and the process grew by 100 MB for the two
/// (`a_kept_version_and_its_ranking_hold` among the tests measures it):
/// so four kept versions of such a table are 400 MB. It is not counted
/// against the metadata the reader may keep, and has a most of its own over
/// all the reader's tables ([`KeptForParts`],
/// [`crate::Options::versions_for_parts_bytes`]). A version for which there is
/// no room is not kept, once those of its own table have made what they can,
/// and a part that is asked at it is refused: the reader that asked runs it.
#[derive(Debug, Default)]
struct Told {
    /// The version the reader answers its own questions from, once it has
    /// read one: it is not kept here, whoever asks.
    held: Option<u64>,
    versions: Vec<(ToldAt, Arc<Loaded>, RoomKept)>,
    /// The room there is for them, with those of the reader's other tables.
    room: Arc<KeptForParts>,
    /// The versions being read for parts now, each with where its read
    /// says what it came to ([`LogsTable::read_at`]): one read a version,
    /// and no more than [`TOLD_READ_AT_ONCE`] of them.
    reading: Vec<(u64, Reading)>,
    /// Versions were let go since anyone forgot what was kept for them
    /// ([`LogsTable::forget`]): the gathered manifests they named.
    gone: Option<Vec<String>>,
    /// The versions this reader answered its own questions from before the
    /// one it holds, oldest first, each with the instant it left it for a
    /// later one, by the clock the instant of a question is said by: what
    /// a part's version is held to ([`LogsTable::not_before`]). The last
    /// [`LEFT_MOST`] of them; of an instant before those, the earliest of
    /// them is the one said, which is a later version than the true one
    /// and so refuses more.
    left: VecDeque<(u64, SystemTime)>,
}

/// What the versions that are kept for parts of questions hold ([`Told`]),
/// of all the tables of a reader together, and the most they may hold.
#[derive(Debug, Default)]
pub struct KeptForParts {
    /// 0: no most.
    most: u64,
    held: AtomicU64,
}

impl KeptForParts {
    /// No more than `most` bytes; 0 for no most.
    pub fn of(most: u64) -> KeptForParts {
        KeptForParts { most, held: AtomicU64::new(0) }
    }

    /// The bytes they hold now, as they are reckoned ([`Loaded::holds`]).
    pub fn held(&self) -> u64 {
        self.held.load(Relaxed)
    }

    /// Room for `bytes` more, where there is as much.
    fn takes(self: &Arc<Self>, bytes: u64) -> Option<RoomKept> {
        let more = |held: u64| Some(held + bytes).filter(|all| self.most == 0 || *all <= self.most);
        self.held.try_update(Relaxed, Relaxed, more).ok().map(|_| RoomKept(self.clone(), bytes))
    }
}

/// The room of one version, given back when it is kept no longer.
#[derive(Debug)]
struct RoomKept(Arc<KeptForParts>, u64);

impl Drop for RoomKept {
    fn drop(&mut self) {
        self.0.held.fetch_sub(self.1, Relaxed);
    }
}

/// There is no room for a version that is to be kept for parts: it holds so
/// many bytes, of so many that all of them may.
#[derive(Debug, Clone, Copy, PartialEq)]
struct NoRoomKept {
    holds: u64,
    most: u64,
}

/// Where the read of a version for parts of questions says what it came
/// to, once, to every part that waits for it.
type Reading = tokio::sync::watch::Receiver<Option<std::result::Result<Arc<Loaded>, NotRead>>>;

/// Why a version a part was told was not read.
#[derive(Debug, Clone)]
enum NotRead {
    /// The store has no such version ([`siglake::iceberg::ReadAt::Gone`]).
    Gone,
    /// This program cannot name the version's metadata to look for it, and
    /// does not say whether the store has it
    /// ([`siglake::iceberg::ReadAt::Unnamed`]).
    Unnamed,
    /// It was read, and there is no room to keep it ([`KeptForParts`]).
    NoRoom(NoRoomKept),
    /// The read failed: what the store or the version said, and whether
    /// it failed of the table's catalog being away
    /// ([`siglake::catalog::away`]), which is told as that.
    Failed(String, bool),
}

impl NotRead {
    fn failed(err: anyhow::Error) -> NotRead {
        NotRead::Failed(format!("{err:#}"), siglake::catalog::away(&err))
    }
}

impl Told {
    /// Lets go of each version no part was planned at for [`TOLD_FOR`].
    fn let_go(&mut self, now: ToldAt) {
        let (kept, gone): (Vec<_>, Vec<_>) = std::mem::take(&mut self.versions).into_iter().partition(|(planned, ..)| now.saturating_duration_since(*planned) < TOLD_FOR);
        self.versions = kept;
        gone.iter().for_each(|(_, version, _)| self.gone(version));
    }

    /// `version` is kept no longer: what was kept for it is to be forgotten.
    fn gone(&mut self, version: &Loaded) {
        self.gone.get_or_insert_with(Vec::new).extend(version.gathered.iter().cloned());
    }

    /// The version, if it is kept: a part is planned at it now.
    fn get(&mut self, version: u64, now: ToldAt) -> Option<Arc<Loaded>> {
        self.let_go(now);
        let (planned, loaded, _) = self.versions.iter_mut().find(|(_, loaded, _)| loaded.version == version)?;
        *planned = now;
        Some(loaded.clone())
    }

    /// Keeps `loaded`, a part being planned at it now: unless it is the
    /// version the reader answers its own questions from, which it holds
    /// without this. Says whether it is kept; or that there is no room for
    /// it, with every other version of the table let go.
    fn keep(&mut self, loaded: Arc<Loaded>, now: ToldAt) -> std::result::Result<bool, NoRoomKept> {
        self.let_go(now);
        if self.held == Some(loaded.version) {
            return Ok(false);
        }
        self.versions.retain(|(_, kept, _)| kept.version != loaded.version);
        let holds = loaded.holds();
        loop {
            let room = if self.versions.len() < TOLD_MOST { self.room.takes(holds) } else { None };
            if let Some(room) = room {
                self.versions.push((now, loaded, room));
                return Ok(true);
            }
            let Some(longest_ago) = (0..self.versions.len()).min_by_key(|&at| self.versions[at].0) else {
                self.gone(&loaded);
                return Err(NoRoomKept { holds, most: self.room.most });
            };
            let (_, gone, _) = self.versions.swap_remove(longest_ago);
            self.gone(&gone);
        }
    }

    /// The reader leaves `version` at `now`, for a later one.
    fn leaves(&mut self, version: u64, now: SystemTime) {
        // In the order they were left, whatever the clock has been set to
        // since: no earlier than the one before it.
        let now = self.left.back().map_or(now, |(_, before)| now.max(*before));
        if self.left.len() >= LEFT_MOST {
            self.left.pop_front();
        }
        self.left.push_back((version, now));
    }

    /// The version the reader answered its own questions from at `then`,
    /// where it has left that version since: the first it left after
    /// `then`, which for an instant before it read the table at all is the
    /// first it read. `None`: the one it holds.
    fn answered_from(&self, then: SystemTime) -> Option<u64> {
        let at = self.left.partition_point(|(_, left)| *left <= then);
        self.left.get(at).map(|(version, _)| *version)
    }

    /// The versions kept now, but for `version`, which the reader is about
    /// to answer its own questions from and so keeps without this.
    fn beside(&mut self, version: u64, now: ToldAt) -> Vec<Arc<Loaded>> {
        self.let_go(now);
        self.versions.retain(|(_, kept, _)| kept.version != version);
        self.versions.iter().map(|(_, kept, _)| kept.clone()).collect()
    }
}

/// The read of a version for parts of questions has ended, however it did:
/// no part that comes after waits for it.
struct Ended {
    told: Arc<Mutex<Told>>,
    version: u64,
}

impl Drop for Ended {
    fn drop(&mut self) {
        if let Ok(mut told) = self.told.lock() {
            told.reading.retain(|(of, _)| *of != self.version);
        }
    }
}

const TOLD: &str = "the versions kept for parts of questions";

/// `loaded`, a version a part of a question is asked at, where it says of
/// its indexes what `held` says, the version the reader holds: what a
/// plan's rules do with a question is decided from the version held
/// ([`LogsTable::indexed`]), before any scan is planned, and a scan of a
/// version whose indexes hold something else would not be the scan those
/// rules counted on. Looked at each time a version is given to a part,
/// kept or newly read: the reader may hold another version than it did the
/// last time.
fn agreed(loaded: Arc<Loaded>, held: &Loaded) -> Result<Arc<Loaded>> {
    if loaded.indexed != held.indexed {
        return Err(crate::shared::refused(format!("the question is asked at version {} of a table whose indexes say other things of themselves there than at version {}, which this reader holds", loaded.version, held.version)));
    }
    Ok(loaded)
}

/// What a part is told whose version, `version` of the table at `table`,
/// was not read by a reader that holds version `held`: a refusal where the
/// store has no such version, and where this reader cannot name what it
/// would read of it, which says nothing of what the store has; a failure
/// where the read failed, in the words it failed with.
fn not_read(why: NotRead, version: u64, held: u64, table: &str) -> DataFusionError {
    match why {
        NotRead::Gone => crate::shared::refused(format!("the question is asked at version {version} of a table that this reader holds at version {held}, and the store has no version {version} for it to read")),
        NotRead::Unnamed => crate::shared::refused(format!(
            "the question is asked at version {version} of a table that this reader holds at version {held}, and this reader cannot read version {version}: it found no list of that version's files, and the table is kept in a catalog, where a version's metadata is not named by its number, and this reader does not know its name. The table's upkeep may have taken the version out, or the store may have it"
        )),
        NotRead::NoRoom(NoRoomKept { holds, most }) => crate::shared::refused(format!(
            "the question is asked at version {version} of a table that this reader holds at version {held}, and the list of that version's files takes {} MiB, of {} MiB that this reader keeps of such versions of all its tables (--parts-versions-mib)",
            holds.div_ceil(1 << 20),
            most >> 20
        )),
        NotRead::Failed(why, away) => {
            let said = format!("version {version} of the table at {table}, which a part of a question is asked at, was not read: {why}");
            match away {
                true => df(anyhow::Error::new(siglake::catalog::Away::said(said))),
                false => df(anyhow::anyhow!(said)),
            }
        }
    }
}

/// What a part is told whose version, `version` of a table its reader
/// holds at version `held`, is neither kept nor being read while as many
/// versions are being read for parts as are read at once: a refusal, with
/// the versions being read (`reading`).
fn reading_most(version: u64, held: u64, reading: impl Iterator<Item = u64>) -> DataFusionError {
    let reading: Vec<String> = reading.map(|version| version.to_string()).collect();
    crate::shared::refused(format!(
        "the question is asked at version {version} of a table that this reader holds at version {held}, and this reader is reading {} other versions of the table for parts of questions, as many as it reads at once ({}): it starts no read of version {version} beside them",
        reading.len(),
        reading.join(", ")
    ))
}

/// Lets go of what the process keeps of the gathered manifests at `gone`,
/// which versions named that a reader keeps no longer, but for those a
/// version of `wanted` names: the version held and the versions still
/// kept.
fn forget_gathered<'a>(gone: &[String], wanted: impl Iterator<Item = &'a Arc<Loaded>>) {
    let wanted: HashSet<&str> = wanted.flat_map(|version| &version.gathered).map(String::as_str).collect();
    siglake::iceberg::forget_gathered_at(gone.iter().map(String::as_str), |path| wanted.contains(path));
}

/// What a table takes in a reader's memory with nothing read of its files:
/// its columns, its client of the store, its counters and its caches.
/// Measured, of 4,096 tables of one small file, at 49 KiB each, and
/// counted at a fifth more.
const TABLE_BYTES: usize = 60 << 10;

#[derive(Debug, Clone)]
pub struct ScanOptions {
    /// Streams a scan reads its row groups in.
    pub partitions: usize,
    /// The room the reader's scans have for the row groups they are
    /// reading, which a row group waits for. `None`: each is read as its
    /// stream comes to it.
    pub room: Option<Arc<crate::parquet_io::ScanRoom>>,
    /// The bytes a row group's reader may keep of the columns a pushed
    /// filter looked at ([`crate::Options::predicate_cache_bytes`]).
    pub predicate_cache: Option<usize>,
    /// The text that a batch of long rows is to hold ([`crate::Options::batch_text_bytes`]).
    pub batch_text: u64,
    /// The most groups that are kept as the best of a grouping
    /// ([`crate::Options::best_groups`]).
    pub best_groups: usize,
    /// Index files asked at once.
    pub lookups: usize,
    /// Take the table's files from the version's file list when it has one.
    pub file_list: bool,
    /// Answer a comparison of the severity number from the indexes of a
    /// table that lists its rows by it.
    pub severity: bool,
    /// For a query that keeps the rows with the latest times or the
    /// earliest, leave out the row groups whose times stop short of them.
    pub row_group_times: bool,
    /// For such a query, leave out of the row groups that are read the
    /// pages whose times stop short of the rows it keeps.
    pub page_times: bool,
    /// For such a query, read the times of the row groups that end latest
    /// when it is planned, and then only the rows at or past the time that
    /// enough of them reach ([`crate::bound`]). Only with the two above:
    /// what is told to read every row group, or every chosen row of those
    /// that reach, reads no times first.
    pub read_times: bool,
    /// The times are read so for a scan of no more than
    /// [`READ_FROM_ROW_GROUPS`] row groups only where it would otherwise
    /// fetch this many bytes ([`LogsTable::read_first`]): `u64::MAX`,
    /// which a reader is started with, for none of them.
    pub read_times_from: u64,
    /// Read a table for the first time from the file list its writer keeps
    /// under a fixed name, one round of requests, when there is one.
    pub first_list: bool,
    /// Ask for the footers of a few files beside their indexes, when their
    /// rows will be read.
    pub footers_ahead: bool,
    /// Ask the index of a file a time range cuts through which of its rows
    /// lie in the range's minutes, where the indexes list rows by the
    /// minute.
    pub minute_ranges: bool,
    /// Answer from the table's term packs where they hold a question's
    /// terms, see [`crate::pack`].
    pub term_packs: bool,
    /// Count from the packs' tallies where they answer.
    pub tallies: bool,
    /// Open each index file with one request for the bytes the table says
    /// hold its directory, where it says.
    pub index_tails: bool,
    /// The room the reader has for the versions of its tables that it keeps
    /// for parts of questions ([`crate::Options::versions_for_parts_bytes`]).
    pub versions_for_parts: Arc<KeptForParts>,
}

/// A question that asks fewer files than this, or a smaller share of the
/// table's than one in this many, asks the files themselves: a pack holds a
/// term's rows for every file, and reading them for a few is the long way.
/// The number is the one below which `siglake pack` gathers no pack.
const PACK_FILES_MIN: usize = siglake::pack::FILES_LEAST;
const PACK_FILES_SHARE: usize = 4;

/// How many files a count is held to, for the tallies of the term packs:
/// `of_all`, the files the whole question counts inside its range of
/// time, told before a part's own were taken from them, where `own` of
/// them are this scan's to count; and none where none is, a part with no
/// file of its own to count asking no tally. For a question that is not a
/// part the two are one count.
///
/// The tallies of the term packs are asked when a question counts a fourth
/// of the table's files or more ([`LogsTable::through_tallies`]). A part
/// counts its own files, and held to that count one part among five or
/// more never asks the tallies: it asks each of its files' indexes by
/// itself, where a tally the reader keeps answers for every file its pack
/// was gathered from. So the count a part is held to, for the tallies, is
/// the whole question's. Measured on a table of 412 files with a pack of
/// 36 of them, among seven readers that had each answered a part of
/// another count: the six counts the tallies answer read 126 MB held to
/// their own files and 26 MB held to the whole question's, which is what
/// one reader reads, in the same time; a count the tallies do not answer
/// read and waited the same. What it costs a reader is paid once for a
/// pack: the pack's directory (half a megabyte there) is read before the
/// part's files are asked, and the tally (a fifth of one) where it
/// answers. Nothing a key chooses comes into it: rows chosen by a key are
/// not counted from the tallies, by a part or by the whole question.
///
/// For the packs themselves, and for which of its files are asked first,
/// a part is held to its own files, as any question is
/// ([`LogsTable::through_packs`], [`LogsTable::unpacked`]). A pack answers
/// with a term's rows in every file it was gathered from, and each part
/// that asks it reads all of that for the files that are its own: on the
/// same table, sixteen parts held to the whole question's files read
/// 1,093 MB where they read 199 MB of their files' own indexes, and the
/// slowest part took longer. And files asked first by the whole
/// question's count wait for nothing where the tally does not answer:
/// the same bytes, and a third more time.
fn counted_of_all(of_all: usize, own: usize) -> usize {
    if own == 0 { 0 } else { of_all }
}

/// What scans have done since the process started.
#[derive(Debug, Default)]
pub struct ScanWork {
    pub scans: AtomicU64,
    pub files_in_range: AtomicU64,
    pub files_asked: AtomicU64,
    /// Files a time range cuts through whose indexes said which of their
    /// rows lie in the range's minutes.
    pub files_by_minute: AtomicU64,
    pub files_to_read: AtomicU64,
    pub row_groups_to_read: AtomicU64,
    pub rows_from_index: AtomicU64,
    pub rows_to_read: AtomicU64,
    /// The bytes the columns to read take in the row groups to read, by
    /// the files' footers ([`Unit::bytes`]): known when a question is
    /// planned.
    pub bytes_to_read: AtomicU64,
    /// The same with every row group that is read in part counted whole.
    pub bytes_to_read_at_most: AtomicU64,
    /// Row groups with rows the filters chose that were left unread because
    /// their times stop short of the rows a query keeps.
    pub row_groups_out_of_reach: AtomicU64,
    /// Row groups whose times were read when a question was planned, to
    /// find the rows it keeps among theirs, and how many rows' times.
    pub row_groups_read_for_times: AtomicU64,
    pub rows_read_for_times: AtomicU64,
    /// Row groups of files a time range cuts through, with rows the filters
    /// chose, whose times the range leaves out; and those it takes whole,
    /// whose rows were counted or read with no check of their times.
    pub row_groups_out_of_range: AtomicU64,
    pub row_groups_in_range: AtomicU64,
    /// Time a scan spent asking indexes, all its files together, and then
    /// finding the row groups of the files it reads, which takes a footer.
    pub lookups_ns: AtomicU64,
    pub footers_ns: AtomicU64,
    /// Versions of the table read after the first, as it changed.
    pub versions_followed: AtomicU64,
    /// Reads begun of a version that a part of a question was told and
    /// this reader neither held nor kept ([`LogsTable::read_at`]).
    pub versions_read_for_parts: AtomicU64,
    /// Parts refused because as many versions were being read for parts
    /// as are read at once ([`TOLD_READ_AT_ONCE`]).
    pub parts_refused_at_reads: AtomicU64,
    /// Parts refused because they were told a version earlier than this
    /// reader answered from when their question was asked
    /// ([`LogsTable::not_before`]).
    pub parts_refused_at_versions_left: AtomicU64,
    /// Looks for a newer version that found none.
    pub looks_in_vain: AtomicU64,
}

/// What is not yet known, or not yet done, of a table read for the first
/// time from its file list: see [`LogsTable::settle`].
#[derive(Debug)]
enum Unsettled {
    /// Whether there is a version after the one it was read at: looked
    /// for, and not yet said.
    Looking(tokio::task::JoinHandle<anyhow::Result<bool>>),
    /// There is one, and it is not read yet.
    Later,
}

/// A table's [`Unsettled`] in the hands of the question that settles it.
/// A question may be let go of wherever it waits, as one is whose time is
/// over or whose asker has gone: what it held then is put back, for the
/// next question to wait for, and not lost with it.
struct Settling<'a> {
    kept: &'a Mutex<Option<Unsettled>>,
    held: Option<Unsettled>,
}

impl Drop for Settling<'_> {
    fn drop(&mut self) {
        if let Some(held) = self.held.take() {
            self.kept.lock().expect("the look for a later version").get_or_insert(held);
        }
    }
}

#[derive(Debug)]
pub struct LogsTable {
    store: Store,
    /// The same store without the counting of a question's requests, for
    /// following the table between questions.
    plain: Store,
    url: ObjectStoreUrl,
    /// Whether the table holds log records or spans, and its columns.
    shape: Shape,
    schema: SchemaRef,
    /// The version of the table questions are answered from, and a lock one
    /// reader of a version holds at a time.
    loaded: RwLock<Option<Arc<Loaded>>>,
    reading: tokio::sync::Mutex<()>,
    /// The versions kept beside that one for parts of questions that were
    /// asked at them, and those being read for them. See [`Told`].
    told: Arc<Mutex<Told>>,
    /// A part of a question was planned of this table: by this reader, of
    /// this table, parts are asked.
    parts: AtomicBool,
    /// A look for the version after the one the table was first read at,
    /// when that read did not look itself. See [`LogsTable::settle`].
    unsettled: Mutex<Option<Unsettled>>,
    pub indexes: Arc<Indexes>,
    pub footers: Arc<Footers>,
    pub packs: Arc<Packs>,
    options: ScanOptions,
    pub work: ScanWork,
    /// Its store's place among DataFusion's, given back with the table.
    #[allow(dead_code)]
    registered: Option<Registered>,
}

/// A table's store among those DataFusion finds by their addresses, from
/// when this is made until it is dropped: a plan finds the store there each
/// time a stream of a scan begins, so whoever runs one holds the table.
#[derive(Debug)]
pub(crate) struct Registered {
    stores: Arc<dyn datafusion::execution::object_store::ObjectStoreRegistry>,
    url: ObjectStoreUrl,
}

impl Registered {
    pub(crate) fn of(stores: Arc<dyn datafusion::execution::object_store::ObjectStoreRegistry>, url: ObjectStoreUrl, store: Arc<dyn object_store::ObjectStore>) -> Registered {
        stores.register_store(url.as_ref(), store);
        Registered { stores, url }
    }
}

impl Drop for Registered {
    fn drop(&mut self) {
        let _ = self.stores.deregister_store(self.url.as_ref());
    }
}

impl LogsTable {
    /// The table at `store`, whose object store DataFusion knows as `url`.
    /// Nothing is read until the first query. `plain` is the same store as
    /// the table is followed through, see [`LogsTable::follow`]. `shape`
    /// says what the table holds: log records, or spans.
    pub fn new(store: Store, plain: Store, url: ObjectStoreUrl, shape: Shape, indexes: Arc<Indexes>, footers: Arc<Footers>, packs: Arc<Packs>, options: ScanOptions) -> Self {
        LogsTable { store, plain, url, shape, schema: read_schema(shape), loaded: RwLock::new(None), reading: tokio::sync::Mutex::new(()), told: Arc::new(Mutex::new(Told { room: options.versions_for_parts.clone(), ..Told::default() })), parts: AtomicBool::new(false), unsettled: Mutex::new(None), indexes, footers, packs, options, work: ScanWork::default(), registered: None }
    }

    /// The address DataFusion finds the table's store by.
    #[cfg(test)]
    pub(crate) fn url(&self) -> &ObjectStoreUrl {
        &self.url
    }

    /// The same, with its store's place among DataFusion's to give back.
    pub(crate) fn registered(self, registered: Registered) -> Self {
        LogsTable { registered: Some(registered), ..self }
    }

    /// What the table's term packs hold of each index file for `question`
    /// counted by `by`, when `asked` files are to be asked and the packs
    /// answer for it: see [`Packs::prepare`].
    async fn through_packs(&self, loaded: &Loaded, question: &Node, by: &[String], need_rows: bool, asked: usize) -> Result<Option<Arc<Overlays>>> {
        if !self.options.term_packs || loaded.packs.is_empty() || asked < PACK_FILES_MIN || asked * PACK_FILES_SHARE < loaded.files.len() {
            return Ok(None);
        }
        let key_of = |path: &str| self.store.key(path);
        let over = self.packs.prepare(self.asking().as_ref(), &loaded.packs, key_of, loaded.indexed.positions, question, by, need_rows).await.map_err(df)?;
        Ok(over.map(Arc::new))
    }

    /// Says of a file whether no term pack of the table was gathered from
    /// it, as far as the table tells: it has fewer rows than any pack takes
    /// files of. Such a file is asked itself, and at once, so that its
    /// rounds of requests run beside the packs' and not after them. No file
    /// is one when the packs are not asked, see [`LogsTable::through_packs`].
    fn unpacked(&self, loaded: &Loaded, asked: usize) -> impl Fn(&File) -> bool {
        let packed = self.options.term_packs && !loaded.packs.is_empty() && asked >= PACK_FILES_MIN && asked * PACK_FILES_SHARE >= loaded.files.len();
        let least = if packed { loaded.packs.iter().map(|pack| pack.least).min().unwrap_or(0) } else { 0 };
        move |file: &File| file.rows < least && file.index.is_some()
    }

    /// What the tallies of the table's term packs say of each index file
    /// for `question` counted by `by`, when `asked` files are to be asked
    /// for counts and the tallies answer: see [`Packs::tallied`].
    async fn through_tallies(&self, loaded: &Loaded, question: &Node, by: &[String], asked: usize) -> Result<Option<Arc<Tallied>>> {
        if !self.options.term_packs || !self.options.tallies || loaded.packs.is_empty() || asked < PACK_FILES_MIN || asked * PACK_FILES_SHARE < loaded.files.len() {
            return Ok(None);
        }
        let key_of = |path: &str| self.store.key(path);
        let tallied = self.packs.tallied(self.asking().as_ref(), &loaded.packs, key_of, question, by).await.map_err(df)?;
        Ok(tallied.map(Arc::new))
    }

    fn current(&self) -> Option<Arc<Loaded>> {
        self.loaded.read().expect("the table's version").clone()
    }

    /// Read the table's newest version through `store`.
    /// Read the table's newest version. `first` is the read of a server
    /// that knows nothing of the table yet: one round of requests where the
    /// table's writer keeps its newest file list under a fixed name. Says
    /// with the version whether the version after it was looked for.
    async fn read(&self, store: &Store, first: bool) -> anyhow::Result<(Arc<Loaded>, bool)> {
        let (snapshot, looked) = match (self.options.file_list, first && self.options.first_list) {
            (true, true) => match siglake::iceberg::read_snapshot_first(store, self.shape).await? {
                Some((snapshot, looked)) => (Some(snapshot), looked),
                None => (None, true),
            },
            (true, false) => (siglake::iceberg::read_snapshot(store, self.shape).await?, true),
            (false, _) => (siglake::iceberg::read_snapshot_from_manifests(store, self.shape).await?, true),
        };
        let snapshot = snapshot.with_context(|| format!("there is no table at {}", self.store.url))?;
        Ok((Loaded::of(&self.store, self.shape, &self.options, snapshot)?, looked))
    }

    /// The version questions are answered from and the table's place in a
    /// catalog, for a table that has been read and is kept in one: what
    /// many tables are asked after at once with ([`crate::Engine::follow`]).
    pub(crate) fn followed(&self) -> Option<(u64, &Arc<siglake::catalog::Pointer>)> {
        Some((self.current()?.version, self.plain.pointer.as_ref()?))
    }

    pub(crate) fn shape(&self) -> Shape {
        self.shape
    }

    /// Where the metadata of the version questions are answered from is, of
    /// a table kept in a catalog, once it has been read: all that is needed
    /// to read that version again without the catalog
    /// ([`LogsTable::load_seen`]).
    pub(crate) fn seen(&self) -> Option<(Box<str>, Shape)> {
        Some((self.current()?.metadata.clone()?, self.shape))
    }

    /// Read the version whose metadata is at `metadata`, unless the table
    /// has been read: for a table whose catalog cannot be asked which its
    /// newest is. The look for a later one goes on asking.
    pub(crate) async fn load_seen(&self, metadata: &str) -> anyhow::Result<()> {
        #[cfg(test)]
        assert!(!crate::home::is_away(), "a table that others may wait for is read at home");
        let _one = self.reading.lock().await;
        if self.current().is_some() {
            return Ok(());
        }
        let name = &self.plain.pointer.as_ref().context("the table is kept in no catalog")?.table;
        // A catalog of this one table, which says what the table's own said last.
        let of_one = siglake::catalog::Catalog::memory();
        of_one.swap(name, None, metadata).await?;
        let (loaded, _) = self.read(&self.store.clone().in_catalog(of_one, name.clone()), false).await?;
        // Held as [`LogsTable::loaded`] holds the version it read: its
        // indexes' directories told, and kept for no part beside itself.
        self.indexes.tell_tails(loaded.tails());
        let mut told = self.told.lock().expect(TOLD);
        told.held = Some(loaded.version);
        *self.loaded.write().expect("the table's version") = Some(loaded);
        Ok(())
    }

    /// Look whether the table has a version after the one questions are
    /// answered from, and if it has, read the newest and answer from that
    /// from now on. A question under way keeps the version it began with.
    /// Does nothing for a table no question has read yet. Returns the
    /// versions it went from and to.
    ///
    /// A look costs one request, for the metadata file the next commit
    /// would write. What is kept of files the table no longer holds, their
    /// footers and the directories of their indexes, is let go.
    pub async fn follow(&self) -> anyhow::Result<Option<(u64, u64)>> {
        let Some(held) = self.current() else { return Ok(None) };
        if !siglake::iceberg::has_version(&self.plain, held.version + 1).await? {
            // No newer version: unless this reader stood still for so long
            // that upkeep has taken the next one out of the store, and then
            // the one it holds is gone as well. Looked for now and then.
            let looks = self.work.looks_in_vain.fetch_add(1, Relaxed) + 1;
            if looks % 30 != 0 || siglake::iceberg::has_version(&self.plain, held.version).await? {
                return Ok(None);
            }
        }
        let _one = self.reading.lock().await;
        let (loaded, _) = self.read(&self.plain, false).await?;
        Ok(self.hold(loaded).map(|version| (held.version, version)))
    }

    /// What is held of the table's files that the reader keeps within
    /// [`crate::Options::metadata_cache_bytes`]: index directories and
    /// footers.
    pub(crate) fn metadata_bytes(&self) -> u64 {
        (self.indexes.held().1 + self.footers.held_bytes()) as u64
    }

    /// What is held of the table beside that for as long as it is kept:
    /// what every table takes ([`TABLE_BYTES`]), its list of files, and what
    /// is kept of its term packs.
    pub(crate) fn own_bytes(&self) -> u64 {
        // A text on its own is held in no fewer than its bytes rounded up.
        let text = |path: &Path| path.as_ref().len() + 16;
        let listed = |loaded: Arc<Loaded>| {
            loaded.files.capacity() * std::mem::size_of::<File>() + loaded.files.iter().map(|file| text(&file.key) + file.index.as_ref().map_or(0, |(key, _)| text(key))).sum::<usize>()
        };
        (TABLE_BYTES + self.current().map_or(0, listed) + self.packs.held().1) as u64
    }

    /// Whether nothing under way holds anything of the table, a question or
    /// what one left to be done after it: then what is held of it stays as
    /// it is until a question names it again or a later version is found.
    /// `kept_by`: how many hold the table while nothing is under way.
    pub(crate) fn still(self: &Arc<Self>, kept_by: usize) -> bool {
        [Arc::strong_count(self), Arc::strong_count(&self.indexes), Arc::strong_count(&self.footers), Arc::strong_count(&self.packs)] == [kept_by, 1, 1, 1] && self.footers.still()
    }

    /// Answer from `loaded` from now on, if it is a later version than the
    /// one held, and let go of what is kept of files it no longer holds.
    /// Returns its version if so.
    ///
    /// The version left is kept for a while among those parts of questions
    /// are planned at ([`Told`]), where parts are planned of this table at
    /// all: it is the version the readers that have not followed the table
    /// this far still ask at. A reader that plans no part keeps nothing of
    /// it.
    fn hold(&self, loaded: Arc<Loaded>) -> Option<u64> {
        // One at a time with the keeping of a version read for parts
        // ([`LogsTable::read_at`]): a version is not kept beside itself.
        let mut told = self.told.lock().expect(TOLD);
        let left = self.current();
        if left.as_ref().is_some_and(|held| loaded.version <= held.version) {
            return None;
        }
        let (version, now) = (loaded.version, ToldAt::now());
        told.held = Some(version);
        // When it was left: what a part told an earlier version is held to
        // ([`LogsTable::not_before`]).
        if let Some(left) = &left {
            told.leaves(left.version, SystemTime::now());
        }
        if let Some(left) = left.filter(|_| self.parts.load(Relaxed)) {
            // Where there is no room for it, a part asked at it reads it, or is refused.
            let _ = told.keep(left, now);
        }
        let mut gone;
        {
            // With what the versions kept for parts of questions hold: a
            // part planned at one of them reads its files' footers and
            // indexes as any question does.
            let beside = told.beside(version, now);
            let versions = || std::iter::once(&loaded).chain(&beside);
            let data: HashSet<&Path> = versions().flat_map(|version| &version.files).map(|file| &file.key).collect();
            let indexes: HashSet<&Path> = versions().flat_map(|version| version.indexes()).collect();
            // Freed here, by whoever looked for the later version, and
            // under none of the locks a question takes to ask for a
            // footer or a directory, nor under the one a part takes to
            // ask for the version it is told.
            gone = self.footers.retain(|path| data.contains(path));
            gone.add(self.indexes.retain(|path| indexes.contains(path)));
            gone.add(self.packs.retain(|path| versions().flat_map(|version| &version.packs).any(|pack| pack.key == *path)));
            // Where the directories of the index files lie: this version's,
            // from which alone it is decided how index files are opened;
            // and of what was said before, the kept versions'.
            self.indexes.tell_tails_keeping(loaded.tails(), |path| indexes.contains(path));
            // A version let go here, to make room for the one left, has
            // what else was kept for it forgotten when the table is next
            // looked at or a part is next planned of it
            // ([`LogsTable::forget`]).
        }
        *self.loaded.write().expect("the table's version") = Some(loaded);
        self.work.versions_followed.fetch_add(1, Relaxed);
        drop(told);
        drop(gone);
        Some(version)
    }

    /// Ask the table's store for an object that is not there, outside the
    /// table: what a server does before it listens to know that it can
    /// reach its store. The request fetches the credentials, finds the
    /// store's addresses and leaves a connection open; nothing of the table
    /// is asked for or learnt. Returns what the store said when it was
    /// anything but that there is no such object.
    pub async fn reach(&self) -> Option<String> {
        use object_store::ObjectStoreExt;
        match self.plain.store.head(&Path::from("siglake-query-reach")).await {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => None,
            Err(err) => Some(err.to_string()),
        }
    }

    /// For a test: the look for a later version of this table is one that
    /// failed, as a look does whose store is away, and nothing has been
    /// told of it yet.
    #[cfg(test)]
    pub(crate) fn look_failed(&self, why: &'static str) {
        *self.unsettled.lock().expect("the look for a later version") = Some(Unsettled::Looking(tokio::spawn(async move { Err(anyhow::anyhow!(why)) })));
    }

    /// Whether the table had moved on from the version it was first read
    /// at. A first read takes the file list the table's writer keeps under
    /// a fixed name, one round of requests, and that list can be a commit
    /// behind: the version after it is looked for while the first question
    /// is answered. If it is there, the newest version is read and held,
    /// and the caller answers again. Nothing is asked once the look has
    /// said what it found and what it found is read.
    ///
    /// One question waits for it, the first to ask; the others go on. If
    /// that question is let go of while it waits, for the look or for the
    /// newest version to be read, what it waited for is still there for the
    /// next question, which waits for the same look or reads the version
    /// the look found: a table is not left a commit behind because the
    /// question that would have settled it was ended.
    pub async fn settle(&self) -> anyhow::Result<bool> {
        let held = self.unsettled.lock().expect("the look for a later version").take();
        if held.is_none() {
            return Ok(false);
        }
        let mut settling = Settling { kept: &self.unsettled, held };
        if let Some(Unsettled::Looking(look)) = settling.held.as_mut() {
            let found = look.await;
            // The look has said what it found, or failed: it is not asked again.
            settling.held = None;
            if !found.context("the look for a later version of the table")?? {
                return Ok(false);
            }
            settling.held = Some(Unsettled::Later);
        }
        let read = async {
            #[cfg(test)]
            assert!(!crate::home::is_away(), "a table that others may wait for is read at home");
            let _one = self.reading.lock().await;
            let (loaded, _) = self.read(&self.plain, false).await?;
            self.hold(loaded);
            anyhow::Ok(true)
        }
        .await;
        // Read, or failed to be, which this question is told: not left for the next.
        settling.held = None;
        read
    }

    /// A look put in the table's hands, and whether one is there, for a
    /// test that ends a question while it waits.
    #[cfg(test)]
    pub(crate) fn look_with(&self, look: tokio::task::JoinHandle<anyhow::Result<bool>>) {
        *self.unsettled.lock().expect("the look for a later version") = Some(Unsettled::Looking(look));
    }

    #[cfg(test)]
    pub(crate) fn unsettled(&self) -> bool {
        self.unsettled.lock().expect("the look for a later version").is_some()
    }

    /// The lock one reader of a version holds, held by a test.
    #[cfg(test)]
    pub(crate) async fn reading(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.reading.lock().await
    }

    async fn loaded(&self) -> Result<Arc<Loaded>> {
        if let Some(loaded) = self.current() {
            return Ok(loaded);
        }
        #[cfg(test)]
        assert!(!crate::home::is_away(), "a table that others may wait for is read at home");
        let _one = self.reading.lock().await;
        if let Some(loaded) = self.current() {
            return Ok(loaded);
        }
        let (loaded, looked) = self.read(&self.store, true).await.map_err(df)?;
        if !looked {
            // Looked for while the first question is answered, which asks
            // what was found before it replies.
            let (plain, next) = (self.plain.clone(), loaded.version + 1);
            *self.unsettled.lock().expect("the look for a later version") = Some(Unsettled::Looking(tokio::spawn(async move { siglake::iceberg::has_version(&plain, next).await })));
        }
        self.indexes.tell_tails(loaded.tails());
        let mut told = self.told.lock().expect(TOLD);
        told.held = Some(loaded.version);
        *self.loaded.write().expect("the table's version") = Some(loaded.clone());
        Ok(loaded)
    }

    /// Read the table's snapshot unless that is done. A query is planned
    /// with what the table says its indexes hold, so this comes first.
    pub async fn load(&self) -> Result<()> {
        self.loaded().await.map(|_| ())
    }

    /// The version of the table a question is planned from: the one this
    /// reader answers from; or, for a part of a question that was asked at
    /// another version ([`crate::shared::Share::told`]), that one, read
    /// beside it, where it is no earlier than this reader answered from
    /// when the question was asked ([`LogsTable::not_before`]). A question
    /// that is not a part is planned from the version held and touches
    /// nothing that is kept for parts.
    async fn loaded_of(&self, share: Option<&crate::shared::Share>) -> Result<Arc<Loaded>> {
        let held = self.loaded().await?;
        let Some(share) = share else { return Ok(held) };
        self.parts.store(true, Relaxed);
        match share.told(&self.store.url) {
            Some(version) if version != held.version => {
                self.not_before(version, share.asked(), &held)?;
                self.at(version, &held).await
            }
            _ => {
                self.let_go_of_told();
                Ok(held)
            }
        }
    }

    /// Refuses a part told `version` where that is earlier than the
    /// version this reader answered its own questions from
    /// [`TOLD_BEHIND`] before the part's question was asked, at `asked`.
    ///
    /// A question that is no part is planned at the version its reader
    /// holds then and at no earlier one. Rows that have left the table
    /// since an earlier version are not its to read, though the store
    /// keeps that version's files until the table's upkeep takes them out,
    /// half an hour on and more. A part is held to the same, by what this
    /// reader has itself answered from: the version it held at the instant
    /// the part's question was asked, less what the reader that asks may
    /// be behind this one in following the table ([`TOLD_BEHIND`]), or any
    /// later version. Which version that was it tells from the versions it
    /// has left and when ([`Told::left`]), with no look at the store: the
    /// rule is of what this reader could have answered itself, and of
    /// nothing a version's metadata or the store's clock says. For an
    /// instant before it read the table at all, that is the first version
    /// it read: a reader that has just started plans no part at a version
    /// earlier than the one it started at. A version later than the one
    /// held is refused by nothing here: it is later than any this reader
    /// answers from. Whether the version was kept changes nothing.
    ///
    /// `asked` is the word of the reader that asks. A server holds it to
    /// its own clock before a part is planned at all
    /// ([`crate::shared::Sent::asked_lately`]): no longer ago than a
    /// question may run. So the earliest version a part is planned at is
    /// the one this reader answered from that long ago and [`TOLD_BEHIND`]
    /// more; a question of its own that was asked then and is still being
    /// answered reads as early a version, but for the [`TOLD_BEHIND`].
    ///
    /// Refused, and counted ([`ScanWork::parts_refused_at_versions_left`]):
    /// the reader that asked runs the part. Readers that follow their
    /// table more than [`TOLD_BEHIND`] apart, or not at all, so answer
    /// each other's parts in one direction only, from the earlier version
    /// to the later.
    fn not_before(&self, version: u64, asked: SystemTime, held: &Loaded) -> Result<()> {
        let then = asked.checked_sub(TOLD_BEHIND).unwrap_or(UNIX_EPOCH);
        let from = self.told.lock().expect(TOLD).answered_from(then).unwrap_or(held.version);
        if version >= from {
            return Ok(());
        }
        self.work.parts_refused_at_versions_left.fetch_add(1, Relaxed);
        Err(crate::shared::refused(format!(
            "the question is asked at version {version} of a table that this reader holds at version {}: a part is planned at no version earlier than {from}, which this reader answered from {} s before the question was asked, or is the first it read",
            held.version,
            TOLD_BEHIND.as_secs()
        )))
    }

    /// Version `version` of the table, which a part of a question is asked
    /// at and this reader, answering from `held`, does not hold: kept from
    /// an earlier part or from before the reader followed the table on
    /// ([`Told`]), or read now, one request where the version has a list of
    /// its files, and kept for the parts that follow. The version the
    /// reader answers its own questions from stays as it is, whether
    /// `version` is before it or after it.
    ///
    /// The part is refused where the store has no such version: the table's
    /// upkeep has taken it out, as it does once another has stood in its
    /// place for the grace period, or it never was. It is not planned from
    /// another version in its place, and not from no files. It is refused
    /// where this reader cannot name what it would read of the version: a
    /// table kept in a catalog, and a version of which no list of files is
    /// there and this reader does not know the metadata's name: one that
    /// upkeep has taken out, whether this reader held it once or not, or
    /// one the store holds without its list. And it
    /// is refused where the version says other things of its indexes than
    /// the version held does ([`agreed`]), whether the version was kept or
    /// is read now.
    ///
    /// A version is read once for all the parts that want it while it is
    /// read ([`LogsTable::read_at`]), and a part waits for the read of its
    /// own version alone: parts told other versions are planned meanwhile,
    /// each from its own. What the read comes to is the answer of every
    /// part that waited for it, a failure and a refusal as well; the next
    /// part to come after a read that failed reads again. So what bounds a
    /// part's wait here is one read's time: a GET of the version's list,
    /// whole, which the store's client gives two minutes a try and does not
    /// try again once two minutes have passed since the first; and, where
    /// the version has no list, its metadata and its manifests likewise.
    /// Nothing sends that GET a second time while the first is slow, and
    /// nothing shorter than the client's time ends it.
    ///
    /// A read is of no question: it goes on when the parts that waited for
    /// it are let go of, holds none of the places a reader has for
    /// questions, and what it reads is held by no question's count. So the
    /// reads are bounded by themselves: [`TOLD_READ_AT_ONCE`] of a table at
    /// once, each a version's list at the most. A part told a version that
    /// is neither kept nor being read while so many are being read is
    /// refused, in words that say so, and the reader that asked for it runs
    /// it; it starts no read and waits for none. Both are counted
    /// ([`ScanWork::versions_read_for_parts`],
    /// [`ScanWork::parts_refused_at_reads`]). Where a store is slow enough
    /// to hold that many reads for their two minutes, the parts told other
    /// versions are their own readers' for as long.
    async fn at(&self, version: u64, held: &Loaded) -> Result<Arc<Loaded>> {
        let mut reading = {
            let mut told = self.told.lock().expect(TOLD);
            let kept = told.get(version, ToldAt::now());
            self.forget(&mut told);
            if let Some(loaded) = kept {
                return agreed(loaded, held);
            }
            match told.reading.iter().find(|(of, _)| *of == version) {
                Some((_, reading)) => reading.clone(),
                None if told.reading.len() >= TOLD_READ_AT_ONCE => {
                    self.work.parts_refused_at_reads.fetch_add(1, Relaxed);
                    return Err(reading_most(version, held.version, told.reading.iter().map(|(of, _)| *of)));
                }
                None => {
                    self.work.versions_read_for_parts.fetch_add(1, Relaxed);
                    let reading = self.read_at(version);
                    told.reading.push((version, reading.clone()));
                    reading
                }
            }
        };
        let read = match reading.wait_for(Option::is_some).await {
            Ok(read) => (*read).clone().expect("what the read came to"),
            Err(_) => Err(NotRead::Failed("the read ended before it said what it found".to_string(), false)),
        };
        match read {
            Ok(loaded) => agreed(loaded, held),
            Err(why) => Err(not_read(why, version, held.version, &self.store.url)),
        }
    }

    /// Starts the read of version `version` for the parts that want it, and
    /// gives where it says what it came to.
    ///
    /// The read is a task of its own, so that it is the parts' together and
    /// no part's own: a part that is let go of while it waits takes nothing
    /// from the others, and where every part that waited is let go of, the
    /// read ends all the same and what it read is kept for the next. When
    /// it ends it is waited for no longer; the version, where there is one,
    /// is kept ([`Told::keep`]) and the indexes are told where the
    /// directories of its files lie, beside what they were told of the
    /// version held, which goes on deciding how index files are opened.
    fn read_at(&self, version: u64) -> Reading {
        let (said, reading) = tokio::sync::watch::channel(None);
        let (store, shape, options, told, indexes) = (self.store.clone(), self.shape, self.options.clone(), self.told.clone(), self.indexes.clone());
        tokio::spawn(async move {
            let ended = Ended { told: told.clone(), version };
            let mut read = match siglake::iceberg::read_snapshot_at(&store, shape, version, options.file_list).await {
                Ok(siglake::iceberg::ReadAt::Read(snapshot)) => Loaded::of(&store, shape, &options, snapshot).map_err(NotRead::failed),
                Ok(siglake::iceberg::ReadAt::Gone) => Err(NotRead::Gone),
                Ok(siglake::iceberg::ReadAt::Unnamed) => Err(NotRead::Unnamed),
                Err(err) => Err(NotRead::failed(err)),
            };
            if let Ok(loaded) = &read {
                let tails: Vec<(Path, u64)> = loaded.tails().collect();
                let mut told = told.lock().expect(TOLD);
                match told.keep(loaded.clone(), ToldAt::now()) {
                    Ok(true) => indexes.tell_tails_beside(tails),
                    Ok(false) => {}
                    Err(none) => read = Err(NotRead::NoRoom(none)),
                }
            }
            // Waited for by no part that comes from here on, and then said
            // to those that waited: a part that comes now finds the version
            // kept, or reads again.
            drop(ended);
            let _ = said.send(Some(read));
        });
        reading
    }

    /// Forgets what was kept for versions that have been let go
    /// ([`Told::gone`]) and that neither the version held nor a version
    /// still kept names: where the directories of their index files lie,
    /// and what the process keeps of their gathered manifests. Neither is
    /// counted against the metadata a reader may keep, and neither would
    /// be let go otherwise by a reader that follows its table no further.
    /// What was read of such a version's files, their footers and the
    /// directories of their indexes, is counted against that, and goes
    /// with the next version the reader follows the table to.
    fn forget(&self, told: &mut Told) {
        let Some(gone) = told.gone.take() else { return };
        let Some(held) = self.current() else { return };
        let kept: Vec<Arc<Loaded>> = told.versions.iter().map(|(_, kept, _)| kept.clone()).collect();
        let versions = || std::iter::once(&held).chain(&kept);
        let indexes: HashSet<&Path> = versions().flat_map(|version| version.indexes()).collect();
        self.indexes.forget_tails(|path| indexes.contains(path));
        forget_gathered(&gone, versions());
    }

    /// The version of the table a reader that asks has the parts of a
    /// question planned at: the one it answers from, by the table's name
    /// among readers, with how many files that version lists and the digest
    /// of the list as this reader holds it ([`crate::shared::At`]). The
    /// readers of the other parts are told all of it, and one that holds
    /// another list of the version refuses its part.
    pub(crate) async fn asked_at(&self) -> Result<(String, crate::shared::At)> {
        let held = self.loaded().await?;
        Ok((crate::shared::named(&self.store.url), held.ranked().at(held.version)))
    }

    /// What a question whose scan of this table is left with `filters` is
    /// forecast to take, at the version held. Told from the version's list
    /// alone, with nothing asked of the store and no index looked at: a
    /// reader that asks its peers for the parts of a question goes by it
    /// before it asks ([`crate::asking`]). `rows_alone` says that of the
    /// rows the scan finds nothing is wanted but how many they are
    /// ([`crate::shared::counts_rows_alone`]).
    ///
    /// Its bytes are those of the files whose times the question's
    /// comparisons of time overlap, as a scan leaves out the others. That
    /// is the most the scans could read, every column of every such file: a
    /// question that an index answers reads far less, and is forecast as
    /// large as one that reads the rows. How many indexes it asks is said
    /// of the one kind of question whose whole work that number tells
    /// ([`LogsTable::told_by_dictionaries`]).
    pub(crate) async fn forecast(&self, filters: &[Expr], rows_alone: bool) -> Result<Forecast> {
        let loaded = self.loaded().await?;
        let mut time = TimeRange::ALL;
        let mut questions = Vec::new();
        for filter in filters {
            match classify(filter, &self.schema, loaded.indexed) {
                Class::Time(range) => time = time.and(range),
                Class::Text { node, .. } => questions.push(node),
                // As a scan does: a comparison of `timestamp_ns` that none
                // of `timestamp` says exactly still says which microseconds
                // its rows are in.
                Class::Column => {
                    if let Some((wider, _)) = of_nanoseconds(filter, &self.schema) {
                        if let Class::Time(range) = classify(&wider, &self.schema, loaded.indexed) {
                            time = time.and(range);
                        }
                    }
                }
                Class::Key(_) | Class::Other => {}
            }
        }
        let bytes = loaded.files.iter().filter(|file| time.overlaps(file)).map(|file| file.size).sum();
        // Every condition is one that the scan answers exactly then: one it
        // does not is asked again of the rows it finds, above it.
        let indexes = if rows_alone { self.told_by_dictionaries(&loaded, time, &Node::And(questions).simplify()) } else { None };
        Ok(Forecast { bytes, indexes })
    }

    /// [`LogsTable::forecast`] of the rows that `filters` choose, counted
    /// by the values of one column or by stretches of minutes
    /// ([`crate::counts::of_one_grouping`]), where the filters say a time
    /// and nothing else. `None` where they say more.
    ///
    /// Such a count asks the dictionary of each file the time holds how
    /// many rows each value has, and reads the rows of a file it cuts
    /// through for the one column. So it is the work of the part of each
    /// file that lies in the time ([`TimeRange::bytes_of`]), and not that
    /// of a file whose first minute it takes.
    pub(crate) async fn forecast_of_groups(&self, filters: &[Expr]) -> Result<Option<Forecast>> {
        let loaded = self.loaded().await?;
        let mut time = TimeRange::ALL;
        for filter in filters {
            let Class::Time(range) = classify(filter, &self.schema, loaded.indexed) else { return Ok(None) };
            time = time.and(range);
        }
        Ok(Some(Forecast { bytes: loaded.files.iter().map(|file| time.bytes_of(file)).sum(), indexes: None }))
    }

    /// How many files' indexes are asked for a count of the rows that
    /// `question` chooses in `time`, where their dictionaries alone tell it:
    /// each says how many of its file's rows hold a term, in a request a
    /// file or in none, and no list of rows is read, no row and no time.
    /// `None` of any other question. [`LogsTable::scan_rows`] does what is
    /// said here, and a test holds the one to the other.
    ///
    /// - One word or one value of a column, or the rows without it, in
    ///   files that `time` cuts none of: each file in the range is asked.
    ///   Of a file the range cuts, which rows they are is wanted, and their
    ///   times.
    /// - The time alone: the files wholly inside are counted from the list,
    ///   and those the range cuts through are asked by the minute, where it
    ///   ends with a minute at either end. A minute it ends within has its
    ///   rows looked up and their times read.
    ///
    /// Not a value of an attribute: a file has the values that few of its
    /// rows hold among its keys, and rows found by those are read.
    fn told_by_dictionaries(&self, loaded: &Loaded, time: TimeRange, question: &Node) -> Option<usize> {
        let mut cut = loaded.files.iter().filter(|file| time.overlaps(file) && !time.holds(file));
        if *question != Node::True {
            let one_term = !question.has_attributes() && question.counted().is_some();
            return (one_term && cut.next().is_none()).then(|| loaded.files.iter().filter(|file| time.overlaps(file)).count());
        }
        let by_the_minute = self.options.minute_ranges && loaded.indexed.minutes;
        cut.try_fold(0, |asked, file| (by_the_minute && file.index.is_some() && ByMinute::of(time, file)?.edge.is_none()).then_some(asked + 1))
    }

    /// Version `version` of the table as the parts of a question are asked
    /// at it, read beside the one held where it is another, for a test of
    /// a table whose earlier version no reader at hand holds.
    #[cfg(test)]
    pub(crate) async fn asked_at_version(&self, version: u64) -> Result<(String, crate::shared::At)> {
        let held = self.loaded().await?;
        let loaded = if version == held.version { held } else { self.at(version, &held).await? };
        Ok((crate::shared::named(&self.store.url), loaded.ranked().at(version)))
    }

    /// Lets go of the versions kept for parts of questions that no part was
    /// planned at for a while ([`Told`]): called each time the reader's
    /// tables are looked at for newer versions ([`crate::Engine::follow`]),
    /// whether this one has moved or not, and each time a part is planned
    /// of the table at the version held.
    pub(crate) fn let_go_of_told(&self) {
        let mut told = self.told.lock().expect(TOLD);
        told.let_go(ToldAt::now());
        self.forget(&mut told);
    }

    /// Lets go of what the process keeps of the gathered manifests the
    /// table's versions name: the version held, those kept for parts of
    /// questions, and those let go of whose manifests are not forgotten
    /// yet ([`Told::gone`]). For a table the reader lets go of whole
    /// ([`crate::kept::Registry::let_go`]): its versions go with it, and
    /// what the process keeps of their manifests would stay for as long as
    /// it runs, counted against nothing. A question that names the table
    /// again reads them again.
    pub(crate) fn let_go_of_gathered(&self) {
        let mut told = self.told.lock().expect(TOLD);
        let gone = told.gone.take().unwrap_or_default();
        let versions = self.current().into_iter().chain(told.versions.iter().map(|(_, kept, _)| kept.clone()));
        let named: Vec<String> = versions.flat_map(|version| version.gathered.clone()).chain(gone).collect();
        drop(told);
        siglake::iceberg::forget_gathered_at(named.iter().map(String::as_str), |_| false);
    }

    /// This table through another store, for a test: one that holds a read
    /// back, or fails it. `through` is given the store this table reads its
    /// versions by. Nothing of the table is read yet, and what is read of
    /// its files is kept apart from what this table keeps. It has left the
    /// versions this table has, when this table did ([`Told::left`]).
    #[cfg(test)]
    pub(crate) fn through(&self, through: impl FnOnce(Arc<dyn object_store::ObjectStore>) -> Arc<dyn object_store::ObjectStore>) -> LogsTable {
        let store = Store { store: through(self.store.store.clone()), ..self.store.clone() };
        let table = LogsTable::new(store, self.plain.clone(), self.url.clone(), self.shape, Arc::new(Indexes::new(48 << 10)), Arc::new(Footers::new(64 << 10)), Arc::new(Packs::new()), self.options.clone());
        table.told.lock().expect(TOLD).left = self.told.lock().expect(TOLD).left.clone();
        table
    }

    /// For a test of something else than which versions a part may be told
    /// ([`LogsTable::not_before`]): this reader as one that answered from
    /// `version` and from no other before the one it holds, and leaves it
    /// at `at`. A part whose question was asked before `at` is then
    /// planned at `version` and at any later one.
    #[cfg(test)]
    pub(crate) fn left_at(&self, version: u64, at: SystemTime) {
        self.told.lock().expect(TOLD).left = VecDeque::from([(version, at)]);
    }

    /// The version the versions kept for parts of questions know the
    /// reader to answer from ([`Told::held`]), for a test.
    #[cfg(test)]
    pub(crate) fn told_held(&self) -> Option<u64> {
        self.told.lock().expect(TOLD).held
    }

    /// The versions kept for parts of questions, for a test.
    #[cfg(test)]
    pub(crate) fn told_versions(&self) -> Vec<u64> {
        let mut versions: Vec<u64> = self.told.lock().expect(TOLD).versions.iter().map(|(_, kept, _)| kept.version).collect();
        versions.sort_unstable();
        versions
    }

    /// The versions, of the one held and those kept for parts of questions,
    /// whose files have been ranked for parts, for a test.
    #[cfg(test)]
    pub(crate) fn ranked_versions(&self) -> Vec<u64> {
        let kept: Vec<Arc<Loaded>> = self.told.lock().expect(TOLD).versions.iter().map(|(_, kept, _)| kept.clone()).collect();
        let mut versions: Vec<u64> = self.current().iter().chain(&kept).filter(|loaded| loaded.ranked.get().is_some()).map(|loaded| loaded.version).collect();
        versions.sort_unstable();
        versions
    }

    /// The part of this table a question planned for `share` is of, as a
    /// scan of the table finds it, for a test.
    #[cfg(test)]
    pub(crate) async fn part_of(&self, share: &crate::shared::Share) -> Result<Arc<crate::shared::Part>> {
        let loaded = self.loaded_of(Some(share)).await?;
        Ok(self.part(Some(share), &loaded)?.expect("a part"))
    }

    /// How long the table keeps its rows by its own word: read of its newest
    /// version each time it is asked, for what the reader holds of a table
    /// (its files) does not say it.
    pub(crate) async fn retention(&self) -> anyhow::Result<siglake::iceberg::Retention> {
        siglake::iceberg::Table::retention_at(&self.plain).await?.with_context(|| format!("there is no table at {}", self.store.url))
    }

    /// Whether the table's files came from its file list. `None` until the
    /// table has been read.
    pub fn listed(&self) -> Option<bool> {
        self.current().map(|loaded| loaded.listed)
    }

    /// What the table's indexes hold, as far as is known: until the table
    /// has been read, the least an index holds.
    pub(crate) fn indexed(&self) -> Indexed {
        self.current().map_or(Indexed::WORDS.of_text(self.shape.text_column().0).of_key(self.shape.key_column().map(|(column, _)| column)), |loaded| loaded.indexed)
    }

    /// The table's columns.
    pub(crate) fn columns(&self) -> &SchemaRef {
        &self.schema
    }

    /// Whether every row a scan returns is one `filter` holds for, and none
    /// it holds for is left out: what [`LogsTable::answers`] says, and the
    /// attributes besides, whose rows a scan finds and checks itself.
    pub(crate) fn scans_exactly(&self, filter: &Expr) -> bool {
        matches!(classify(filter, &self.schema, self.indexed()), Class::Text { exact: true, .. } | Class::Time(_))
    }

    /// Whether `filter` is a bound of the time to the nanosecond that a
    /// scan does not answer exactly ([`bound_in_nanoseconds`]): a scan may
    /// return a row it refuses, out of a row group it ends within, and
    /// whoever asked checks each row against it. No row of a file or a row
    /// group wholly within it is such a row, and those are the rows a scan
    /// counts when it looks for the latest ([`Newest`]).
    pub(crate) fn bounds_the_time(&self, filter: &Expr) -> bool {
        classify(filter, &self.schema, self.indexed()) == Class::Column && bound_in_nanoseconds(filter, &self.schema).is_some()
    }

    /// Whether the table answers `filter` itself, so that no row it returns
    /// or counts needs checking against it.
    pub(crate) fn answers(&self, filter: &Expr) -> bool {
        match classify(filter, &self.schema, self.indexed()) {
            // An attribute is answered by a scan, which reads the rows its
            // files' keys name: nothing that only counts terms answers it.
            Class::Text { exact: true, node } => !node.has_attributes(),
            Class::Time(_) => true,
            _ => false,
        }
    }

    /// The table's metadata version, row count and file count, once read.
    pub fn snapshot(&self) -> Option<(u64, u64, usize)> {
        self.current().map(|l| (l.version, l.rows, l.files.len()))
    }

    fn column_index(&self, name: &str) -> usize {
        self.schema.index_of(name).expect("a column of the logs table")
    }

    /// Whether the table's time column counts in a coarser unit than the
    /// nanosecond, or in one that is not known: a sort by `timestamp_ns`
    /// then tells apart rows that are at one time in it.
    pub(crate) fn counts_coarser(&self) -> bool {
        self.time_unit_ns() != Some(1)
    }

    /// Nanoseconds to one unit of the time column, in which a footer gives a
    /// row group's times.
    pub(crate) fn time_unit_ns(&self) -> Option<i64> {
        match self.schema.field(self.column_index(col::TIMESTAMP)).data_type() {
            DataType::Timestamp(TimeUnit::Second, _) => Some(1_000_000_000),
            DataType::Timestamp(TimeUnit::Millisecond, _) => Some(1_000_000),
            DataType::Timestamp(TimeUnit::Microsecond, _) => Some(1_000),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => Some(1),
            _ => None,
        }
    }

    /// Of each of `files` that lists its rows by value of `column`: the rows
    /// that may hold, for each list of `keys`, one of its values. All the
    /// files are asked at once.
    async fn rows_by_key<'a>(&self, column: &'static str, files: impl Iterator<Item = &'a File>, keys: Vec<Vec<Vec<u8>>>) -> Result<HashMap<Path, Bitmap>> {
        let lookups = self.options.lookups.max(1);
        let keys = Arc::new(keys);
        let indexed: Vec<(Path, (Path, u64))> = files.filter_map(|file| Some((file.key.clone(), file.index.clone()?))).collect();
        let found: Vec<Option<(Path, Bitmap)>> = in_order(futures::stream::iter(indexed.into_iter().map(|(data, (key, size))| {
            let (indexes, store, keys) = (self.indexes.clone(), self.asking(), keys.clone());
            async move {
                tokio::spawn(async move {
                    let mut rows: Option<Bitmap> = None;
                    for values in keys.iter() {
                        let Some(held) = indexes.key_rows(store.as_ref(), &key, size, column, values).await? else { continue };
                        match &mut rows {
                            Some(rows) => rows.and(&held),
                            None => rows = Some(held),
                        }
                    }
                    anyhow::Ok(rows.map(|rows| (data, rows)))
                })
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?
                .map_err(df)
            }
        })), lookups)
        .await?;
        Ok(found.into_iter().flatten().collect())
    }

    /// Of each of `files`: the rows its keys list under one of `attributes`,
    /// see [`Indexes::attribute_rows`], and `None` where they cannot say and
    /// any row may hold one. All the files are asked at once.
    async fn rows_by_attribute(&self, files: Vec<File>, attributes: Arc<Vec<(String, Vec<u8>)>>) -> Result<Vec<(File, Option<Bitmap>)>> {
        let lookups = self.options.lookups.max(1);
        in_order(futures::stream::iter(files.into_iter().map(|file| {
            let (indexes, store, attributes) = (self.indexes.clone(), self.asking(), attributes.clone());
            async move {
                let Some((key, size)) = file.index.clone() else { return Ok((file, None)) };
                let rows = tokio::spawn(async move { indexes.attribute_rows(store.as_ref(), &key, size, &attributes).await })
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
                    .map_err(df)?;
                Ok::<_, DataFusionError>((file, rows))
            }
        })), lookups)
        .await
    }

    /// The row groups to read of each file, in the files' order: a file's
    /// footer says where its row groups begin, and the index's answer is cut
    /// there.
    async fn units(&self, files: Vec<(File, Option<Bitmap>)>) -> Result<Vec<Unit>> {
        self.units_of(files, None).await
    }

    /// [`LogsTable::units`], of the row groups that are `of`'s where a part
    /// of the table is given ([`crate::shared`]).
    async fn units_of(&self, files: Vec<(File, Option<Bitmap>)>, of: Option<Arc<crate::shared::Part>>) -> Result<Vec<Unit>> {
        Ok(self.placed_units(files, None, of).await?.0.into_iter().map(|(_, unit)| unit).collect())
    }

    /// The part of this table a question planned for `share` is of, when
    /// it is of a part ([`crate::shared`]): told from every file of
    /// `loaded`, the version the part is planned at
    /// ([`LogsTable::loaded_of`]).
    fn part(&self, share: Option<&crate::shared::Share>, loaded: &Loaded) -> Result<Option<Arc<crate::shared::Part>>> {
        match share {
            Some(share) => Ok(Some(Arc::new(share.table(&self.store.url, loaded.version, || loaded.ranked())?))),
            None => Ok(None),
        }
    }

    /// Each of `units` with the pages of its times, where its file's footer
    /// says them. The footers are held already: they gave the units.
    async fn with_pages(&self, units: Vec<Unit>) -> Result<Vec<(Unit, Option<Pages>)>> {
        let mut out = Vec::with_capacity(units.len());
        for unit in units {
            let footer = self.footers.of_file(self.asking(), &unit.file.key, unit.file.size).await.with_context(|| format!("read the footer of {}", unit.file.key)).map_err(df)?;
            let pages = Pages::of(&footer, unit.row_group);
            out.push((unit, pages));
        }
        Ok(out)
    }

    /// Each of `units` with the pages of its times where the pages' times
    /// are gone by, and without them where they are not.
    async fn paged(&self, units: Vec<Unit>) -> Result<Vec<(Unit, Option<Pages>)>> {
        match self.options.page_times {
            true => self.with_pages(units).await,
            false => Ok(units.into_iter().map(|unit| (unit, None)).collect()),
        }
    }

    /// The times of the rows `units` read, in the time column's own unit:
    /// of each unit those on the side `newest` keeps of `floor`, or all of
    /// them where there is none, and no more of them than the sort keeps,
    /// the furthest that way ([`Counted`]), each beside its place among
    /// the rows the unit reads. They are read as a scan reads them
    /// ([`LogsTable::parquet`]), that column alone, by as many tasks as a
    /// scan has streams ([`LogsTable::streams`]).
    ///
    /// Each row group is a scan of its own. The streams of one scan share
    /// its files between them, whichever is idle taking the next, so the
    /// stream a batch comes from does not say whose rows it holds.
    ///
    /// The scans are made here, in the task that makes the plan, and only
    /// run in tasks of their own: a scan reads as the question's whose
    /// plan was being made where the scan was made, at the scans' room and
    /// at the store's pace ([`LogsTable::parquet`]), and one made in a
    /// task begun here would be nobody's. They are run with `task`, the
    /// question's ([`crate::held::task_of`]), and are no part of what the
    /// plan is planned to read: that is said of the scans the plan keeps.
    ///
    /// What the row groups may hold while they are read ([`held_reading`])
    /// is asked of the question's count here, through `counted`, before
    /// any is read. Each row group's part of it is its own from then on,
    /// and goes where its rows go ([`Counted`]): the task that reads the
    /// row group holds both until it hands them back, and gives the count
    /// back when it lets the rows go, as one does that is ended with a
    /// row group unread, whenever a thread next comes to it.
    async fn times_of(&self, task: &Arc<datafusion::execution::TaskContext>, units: &[Unit], newest: Newest, floor: Option<i64>, counted: &datafusion::execution::memory_pool::MemoryReservation) -> Result<Vec<Counted>> {
        let time = self.column_index(col::TIMESTAMP);
        let streams = self.streams().clamp(1, units.len().max(1));
        let spawned = |e: tokio::task::JoinError| DataFusionError::External(Box::new(e));
        counted.try_grow(units.iter().map(|unit| held_reading(unit.rows, newest.rows)).fold(0, usize::saturating_add))?;
        let mut reading = tokio::task::JoinSet::new();
        for stream in 0..streams {
            // Unit `i` is read by task `i % streams`, each task's in their order: its scan, and its part of the count.
            let mut scans: Vec<(u64, Arc<dyn ExecutionPlan>, datafusion::execution::memory_pool::MemoryReservation)> = Vec::new();
            for unit in units.iter().skip(stream).step_by(streams) {
                let scan = self.parquet_of(vec![unit.clone()], Some(vec![time]), None, None, None, None, None)?;
                scans.push((unit.rows, crate::named::naming(scan)?, counted.split(held_reading(unit.rows, newest.rows))));
            }
            let context = task.clone();
            reading.spawn(crate::whose::done_for_this(async move {
                let mut found: Vec<Counted> = Vec::with_capacity(scans.len());
                for (rows, scan, count) in scans {
                    let kept = Counted::reading(newest.rows, newest.latest, rows, count);
                    found.push(read_times(scan.execute(0, context.clone())?, rows, newest, floor, kept).await?);
                }
                Ok::<_, DataFusionError>((stream, found))
            }));
        }
        let mut found: Vec<Option<Counted>> = units.iter().map(|_| None).collect();
        while let Some(read) = reading.join_next().await {
            let (stream, times) = read.map_err(spawned)??;
            for (at, times) in times.into_iter().enumerate() {
                found[stream + at * streams] = Some(times);
            }
        }
        found.into_iter().map(|read| read.ok_or_else(|| DataFusionError::Internal("a row group's times were not read with those of its round".to_string()))).collect()
    }

    /// Which of `units` are read first for their times ([`first_read`]),
    /// for a scan that reads `columns` of them, where any are: none where
    /// the table's time may be missing from a row, and none where the scan
    /// is small as it is planned.
    ///
    /// Reading the times is a round of requests before the scan's own, and
    /// a second where more row groups reach what the first give. A scan of
    /// more than [`READ_FROM_ROW_GROUPS`] row groups is held to a few
    /// streams under such a sort ([`crate::soon`]) and has rounds of its
    /// own, one row group after another on each stream, and the times
    /// leave it a few row groups: they are read for it. A scan of no more
    /// than that keeps the streams it was planned with, one for each row
    /// group where the reader has as many (128 unless it is told), and
    /// then asks for all its row groups at once: the times save it bytes
    /// and no round, and they are read for it only where a reader is told
    /// from how many bytes ([`ScanOptions::read_times_from`]), which are
    /// those of the pages that hold its rows as the scan is planned
    /// ([`crate::parquet_io::fetched_reading`]). The count is of row
    /// groups, whatever the streams are: a scan of no more than that
    /// whose reader has fewer streams than it has row groups, as one told
    /// fewer has and a long question's may, reads them in rounds of its
    /// own, and no times are read for it either unless the reader is
    /// told. Nothing was measured of such a scan.
    ///
    /// Nor of a question that bounds the time inside a file. `units` are
    /// then the row groups its range holds whole, and the count is of
    /// those alone, while the streams are settled for them together with
    /// the row groups the range ends within, a scan of their own: it may
    /// be held to the few streams and have no times read
    /// ([`READ_FROM_ROW_GROUPS`]).
    ///
    /// Measured with a reader that keeps nothing of the data, on sixteen
    /// processors beside the store, each question asked again. Of ten
    /// billion rows in three tables, the hundred latest rows that hold a
    /// common word are left 151 to 193 row groups by the footers, and
    /// took 326 to 344 ms reading 138 to 148 MiB in 89 to 92 requests;
    /// with the times of four row groups read they are in three or four,
    /// and take 270 to 280 ms reading 13 to 17 MiB in 39 to 42. A billion
    /// rows leave the same question 24 row groups of 134 MiB, asked for
    /// at once: read first, 235 ms became 205 and 134 MiB 19, but the
    /// thousand latest took 230 ms and then 286, and the hundred thousand
    /// 315 and then 370, a round or two of times before a scan of 34 to
    /// 92 MiB where 130 MiB came in one. With the data kept the same
    /// five questions of a billion rows took 36 to 89 ms and then 27 to
    /// 67. And of a table of 13 row groups and 6 to 21 MiB a question,
    /// the hundred latest rows of eight questions took 98 to 128 ms as
    /// they are planned and 118 to 181 ms with the times read first. So
    /// a scan of few row groups is left as it is planned unless the
    /// reader is told otherwise.
    async fn read_first(&self, units: &[Unit], newest: Newest, columns: Option<&HashSet<String>>) -> Result<Option<(Vec<usize>, usize)>> {
        let Some(first) = first_read_of(self.schema.field(self.column_index(col::TIMESTAMP)), units, newest) else {
            return Ok(None);
        };
        if units.len() <= READ_FROM_ROW_GROUPS {
            if self.options.read_times_from == u64::MAX {
                return Ok(None);
            }
            let mut fetched = 0u64;
            for unit in units {
                if fetched >= self.options.read_times_from {
                    break;
                }
                let footer = self.footers.of_file(self.asking(), &unit.file.key, unit.file.size).await.with_context(|| format!("read the footer of {}", unit.file.key)).map_err(df)?;
                fetched += crate::parquet_io::fetched_reading(&footer, unit.row_group, &unit.access, columns);
            }
            if fetched < self.options.read_times_from {
                return Ok(None);
            }
        }
        Ok(Some(first))
    }

    /// Of `units`, every row of which is one the query's filters choose:
    /// the rows at or past the time that as many of them as `newest` keeps
    /// reach, found by reading times, and what was read. See
    /// [`crate::bound`].
    ///
    /// The row groups that end latest are read first, [`READ_FIRST`] of
    /// them or as many as hold the rows kept. The time the last of those
    /// rows has among theirs is a bound: what is unread and stops short of
    /// it is left out, pages and row groups as [`pages_within_reach`]
    /// leaves them out, and what goes past it is read in its turn, no more
    /// row groups at once than a scan has streams. After each lot the
    /// bound is found again among the rows then held, where it was or
    /// further on. What reaches the bound and goes no further is not read: it
    /// holds no row past the bound's time, and as many rows as are kept
    /// are in hand at that time or past it. So the rounds are the first
    /// and as many as it takes to read the row groups that go past the
    /// bound, a scan's streams of them a round at the most. The row groups
    /// of a round are chosen by the bound as it stood before the round:
    /// the first of them may give a time the others stop short of, and
    /// their times are read all the same, as a scan's streams begin row
    /// groups together that the sort's own word would have passed by had
    /// they been read one after another. Rows that are all at one time are
    /// a round, however many row groups they are in.
    ///
    /// When nothing unread goes past the bound, each row group read is cut
    /// to its rows at or past it, with the times of those rows beside it
    /// in the place of its footer's. Of the rows at the bound itself:
    ///
    /// * Under a sort by the table's time they are ties, and any of them
    ///   is the sort's. After each round as many are kept as the sort
    ///   wants beyond the rows past the bound and no more: those in row
    ///   groups that hold a row past the bound first, which the scan reads
    ///   in any case, then those in the others, in the order the row
    ///   groups were read and in each the order of its rows.
    /// * Under a sort by `timestamp_ns`, where the table's time counts in
    ///   a coarser unit, they are not ties: their times in the table's
    ///   column do not say which of them the sort keeps. Every one that
    ///   was read is given to the scan. A row group that reaches the bound
    ///   and goes no further is given to it unread, its pages that reach
    ///   the bound. And a row group read that holds more rows at the bound
    ///   or past it than the sort keeps, so that some of its rows at the
    ///   bound were not held ([`Counted::let_go`]), is given as it was
    ///   read, the rows past the bound with those at it: three past it
    ///   and three at it, under a sort that keeps five, are such a row
    ///   group. The scan reads those under the sort's own word, and no
    ///   round is spent on them.
    ///
    /// The units come back as they were, and nothing is read, when they
    /// hold no more rows than are kept, when a row group's footer does not
    /// say its times or the table's time may be missing from a row, when
    /// the rows kept are spread over more than [`READ_FIRST_MOST`] of the
    /// row groups that end latest (they are then in most of the row
    /// groups there are, and finding that out is a round of requests for
    /// rows that are nearly all read anyway), and when the scan is of few
    /// row groups and the reader was not told to read the times for the
    /// bytes it would fetch of `columns` ([`LogsTable::read_first`]).
    ///
    /// What planning holds of the times: of each row group read, no more
    /// rows than the sort keeps, 16 bytes a row, and while it is being
    /// read twice as many, or 64 where that is more, and no more than the
    /// row group has ([`Counted`], which takes that room once and holds
    /// nothing beside it). The first round is of four row groups where one
    /// of them holds the rows kept, and otherwise of row groups that hold
    /// little more than those rows between them: 128 bytes at the most
    /// for each row the sort keeps, or 4 KiB where it keeps fewer than
    /// 32. A later
    /// round is of no more row groups than may hold [`HELD_A_ROUND`]
    /// between them while they are read, and of one at the least
    /// ([`a_round_of`]). When a round has been read, the times of the rows
    /// then held are gathered to find the bound among them, 8 bytes a row
    /// until it is found. Between rounds what is held is the rows at or
    /// past the bound: no more than the sort keeps under a sort by the
    /// table's time, and under `timestamp_ns` those and the rows at the
    /// bound of each row group read. A hundred rows kept are 12.5 KiB in
    /// the first round and 400 KiB in a round of 128 row groups (12,800
    /// and 409,600 bytes), and 3.1 KiB and 100 KiB more while their times
    /// are gathered.
    ///
    /// It is counted to the question the plan is made for, as what a step
    /// of its plan holds is ([`crate::held::task_of`]): for a round, what
    /// its row groups may hold while they are read ([`held_reading`]),
    /// asked for before any is, each row group's part of it its own from
    /// then on and with its rows wherever they are ([`Counted`]); the
    /// gathered times, before they are gathered and until the bound is
    /// found among them; between rounds, the room the rows held have. A
    /// question that is refused the room is refused as one whose scan
    /// was. What was counted is given back as the rows are let go, and
    /// not before: when the rows to read are found, and, where the
    /// planning ends before that, at a read that failed or with its
    /// question, as each task that read for it is let go of, which is
    /// when a thread next comes to it. Until then the question holds
    /// what those hold, and what waits for all it held to be back
    /// ([`crate::held`]) waits for them.
    ///
    /// Not counted: beside the rows of each row group read, how many the
    /// sort keeps, what was let go and the count itself, which is under a
    /// hundred bytes for each row group read and is of no row, every row
    /// held being counted; and the rows as the scans of the times hand
    /// them on, a batch at a time, which are the scans' and wait for the
    /// scans' room as any scan's do.
    async fn found_by_reading(&self, state: &dyn Session, units: Vec<Unit>, newest: Newest, columns: Option<&HashSet<String>>) -> Result<(Vec<Unit>, Option<TimesRead>)> {
        let Some((order, first)) = self.read_first(&units, newest, columns).await? else {
            return Ok((units, None));
        };
        let before = units.len();
        let unit_ns = self.time_unit_ns().unwrap_or(1);
        let apart = newest.finer;
        let mut slots: Vec<Option<Unit>> = units.into_iter().map(Some).collect();
        let mut wave: Vec<Unit> = order.into_iter().map(|at| slots[at].take().expect("each row group once")).collect();
        let mut unread = wave.split_off(first);
        // No more row groups at once than a scan has streams, nor than planning may hold the times of.
        let most = a_round_of(self.streams(), newest.rows);
        let mut read: Vec<(Unit, Counted)> = Vec::new();
        // What is held of the times is the question's, and what the reading of them holds: each row
        // group's rows with a count of their own ([`Counted`]), and here the times gathered of a round.
        let task = crate::held::task_of(state);
        let counted = datafusion::execution::memory_pool::MemoryConsumer::new("the times read to plan a scan").register(task.memory_pool());
        // Unread row groups that reach a bound and go no further, for a sort that tells their rows apart.
        let mut level: Vec<Unit> = Vec::new();
        let (mut row_groups, mut rows, mut rounds) = (0u64, 0u64, 0u32);
        let mut bound: Option<i64> = None;
        while !wave.is_empty() {
            // Of a row group read after the first, the rows past the bound, and those at it where they are not ties.
            let floor = bound.and_then(|at| if apart { Some(at) } else { newest.past(at) });
            let found = self.times_of(&task, &wave, newest, floor, &counted).await?;
            rounds += 1;
            row_groups += wave.len() as u64;
            rows += wave.iter().map(|unit| unit.rows).sum::<u64>();
            read.extend(wave.into_iter().zip(found));
            // The times of the rows held, gathered to find the time the last of the rows kept has
            // among them: 8 bytes a row, counted before they are gathered and for as long as they are.
            let held: usize = read.iter().map(|(_, kept)| kept.rows().len()).sum();
            counted.try_grow(held.saturating_mul(std::mem::size_of::<i64>()))?;
            let mut times: Vec<i64> = Vec::with_capacity(held);
            times.extend(read.iter().flat_map(|(_, kept)| kept.rows().iter().map(|&(_, time)| time)));
            let at = crate::bound::reached(&mut times, newest.rows, newest.latest).ok_or_else(|| DataFusionError::Internal(format!("{held} rows were read for their times where {} are kept", newest.rows)))?;
            // The gathered times are gone, and then their count.
            drop(times);
            counted.resize(0);
            bound = Some(at);
            // The rows held on, and no more, each row group's counted with it ([`Counted::retain`]).
            for (_, kept) in &mut read {
                kept.retain(|&(_, time)| newest.reaches((time, time), at));
            }
            if !apart {
                ties_wanted(&mut read, newest, at);
            }
            // What is unread and goes past the bound, in the order of their ends: the next round is of
            // those, and what reaches the bound and goes no further is the scan's, unread.
            let (mut reaching, no_further) = past_the_bound(self.paged(std::mem::take(&mut unread)).await?, newest, at, apart);
            level.extend(no_further);
            unread = reaching.split_off(reaching.len().min(most));
            wave = reaching;
        }
        let Some(bound) = bound else { return Err(DataFusionError::Internal("no row group was read for its times".to_string())) };
        let mut found: Vec<Unit> = Vec::new();
        let mut whole = 0u64;
        for (mut unit, kept) in read {
            let Some(&(_, one)) = kept.rows().first() else { continue };
            if apart && kept.let_go() == Some(bound) {
                // More rows at the bound than were held: which of them the sort keeps was not read.
                whole += 1;
                found.push(unit);
                continue;
            }
            let (first, last) = kept.rows().iter().fold((one, one), |(first, last), &(_, time)| (first.min(time), last.max(time)));
            if (kept.rows().len() as u64) < unit.rows {
                let places: Vec<u64> = kept.rows().iter().map(|&(place, _)| place).collect();
                unit.access = crate::bound::narrowed(&unit.access, unit.rows, &places);
                unit.rows = kept.rows().len() as u64;
            }
            unit.times = Some((first, last));
            found.push(unit);
        }
        // What reached a bound and went no further, where it reaches the last: the scan's, unread.
        let level = if apart && !level.is_empty() { pages_within_reach(self.paged(level).await?, newest, bound) } else { Vec::new() };
        let unread_at_bound = level.len() as u64;
        found.extend(level);
        self.work.row_groups_read_for_times.fetch_add(row_groups, Relaxed);
        self.work.rows_read_for_times.fetch_add(rows, Relaxed);
        self.work.row_groups_out_of_reach.fetch_add((before - found.len()) as u64, Relaxed);
        Ok((found, Some(TimesRead { row_groups, rows, rounds, bound, unit_ns, latest: newest.latest, unread_at_bound, whole_at_bound: whole })))
    }

    /// The same for files a time range cuts through, each row group with
    /// where its footer says it lies in the range `(range, the time
    /// column's unit in nanoseconds, whether the rows are only counted)`.
    /// A row group wholly outside the range is not returned: how many of
    /// them hold chosen rows is, second. And only a row group that will be
    /// read is given the rows to read of it: one wholly outside the range,
    /// or wholly inside it when its rows are only counted, has its chosen
    /// rows counted, so that a file of many days costs a question about one
    /// of them that day's rows and not the file's. Such a unit says
    /// [`RowGroupAccess::Skip`] and is for its count alone. Without a
    /// range every row group is one the range ends within. With `of`, a
    /// part of the table ([`crate::shared`]), the row groups that are not
    /// the part's are left out, and are not counted either.
    async fn placed_units(&self, files: Vec<(File, Option<Bitmap>)>, placing: Option<(TimeRange, i64, bool)>, of: Option<Arc<crate::shared::Part>>) -> Result<(Vec<(Place, Unit)>, u64)> {
        // A file whose footer is held waits for nothing, and it takes half a
        // microsecond to say what is read of it: less than a task of its own
        // does. Such files are gone through many to a task, side by side where
        // there are many, and here where they are few.
        let mut held: Vec<Option<Footer>> = Vec::with_capacity(files.len());
        for some in files.chunks(LOOKED_UP_AT_ONCE) {
            held.extend(self.footers.those_held(some.iter().map(|(file, _)| &file.key)));
        }
        let much = |chosen: &Option<Bitmap>, footer: &Footer| footer.num_row_groups() + chosen.as_ref().map_or(0, |chosen| chosen.count() as usize / 16);
        let all: usize = files.iter().zip(&held).filter_map(|((_, chosen), footer)| Some(much(chosen, footer.as_ref()?))).sum();
        let mut lots: Vec<Lot> = Vec::new();
        let mut left = 0;
        for ((file, chosen), footer) in files.into_iter().zip(held) {
            let Some(footer) = footer else {
                lots.push(Lot::Unread(file, chosen));
                left = 0;
                continue;
            };
            let its = much(&chosen, &footer);
            match lots.last_mut() {
                Some(Lot::Held(lot)) if left > 0 => lot.push((file, chosen, footer)),
                _ => {
                    lots.push(Lot::Held(vec![(file, chosen, footer)]));
                    left = A_LOT;
                }
            }
            left = left.saturating_sub(its);
        }
        let few = all <= A_LOT && lots.iter().all(|lot| matches!(lot, Lot::Held(_)));
        let lookups = self.options.lookups.max(1);
        let placed: Vec<Placed> = in_order(futures::stream::iter(lots.into_iter().map(|lot| {
            let (footers, store, of) = (self.footers.clone(), self.asking(), of.clone());
            async move {
                let work = async move {
                    match lot {
                        Lot::Held(files) => {
                            let mut placed = (Vec::with_capacity(files.len()), 0);
                            for (file, chosen, footer) in files {
                                let (units, outside) = units_in(file, chosen, footer, placing, of.as_deref())?;
                                placed.0.extend(units);
                                placed.1 += outside;
                            }
                            anyhow::Ok(placed)
                        }
                        Lot::Unread(file, chosen) => {
                            let footer = footers.of_file(store.clone(), &file.key, file.size).await.with_context(|| format!("read the footer of {}", file.key))?;
                            units_in(file, chosen, footer, placing, of.as_deref())
                        }
                    }
                };
                match few {
                    true => work.await,
                    false => tokio::spawn(work).await.map_err(|e| DataFusionError::External(Box::new(e)))?,
                }
                .map_err(df)
            }
        })), lookups)
        .await?;
        let outside = placed.iter().map(|(_, outside)| outside).sum();
        Ok((placed.into_iter().flat_map(|(units, _)| units).collect(), outside))
    }

    /// The table's store as the question whose plan is being made reads
    /// it ([`crate::lanes::Question::planning`]): what its indexes and
    /// footers take of the store while the plan is made is counted to it,
    /// as its scans' reads are. The store as it is where no question's is.
    fn asking(&self) -> Arc<dyn object_store::ObjectStore> {
        match crate::lanes::Question::planning() {
            Some(question) => Arc::new(crate::store::Asking::new(self.store.store.clone(), question)),
            None => self.store.store.clone(),
        }
    }

    /// How many streams a scan made now has at the most: the table's, or
    /// those of the question the plan is made for where it is one's and
    /// says so, since a long question may be given fewer streams than
    /// another ([`crate::lanes::Question::scan_streams`]).
    fn streams(&self) -> usize {
        crate::lanes::Question::planning().and_then(|question| question.scan_streams()).unwrap_or(self.options.partitions)
    }

    /// Count `more` to what is planned to be read of this table: files,
    /// row groups, rows, bytes, and the bytes at the most. To the table's
    /// sums since the process started, which every question's plans are
    /// in, and to the question whose plan this task is making
    /// ([`RoomShare::plans`]): what a question is told its plan was planned
    /// to read is its own count, with nothing in it of a question planned
    /// beside it, and a question is long or not by its own
    /// ([`crate::lanes::Lanes::class`]).
    fn plans(&self, more: [u64; 5]) {
        let work = &self.work;
        for (sum, more) in [&work.files_to_read, &work.row_groups_to_read, &work.rows_to_read, &work.bytes_to_read, &work.bytes_to_read_at_most].into_iter().zip(more) {
            sum.fetch_add(more, Relaxed);
        }
        if let Some(share) = RoomShare::planned_for() {
            share.plans(self.planned_as(), more);
        }
    }

    /// What tells this table from the others in a question's count of
    /// what its plan was planned to read ([`RoomShare::planned`]).
    pub fn planned_as(&self) -> usize {
        std::ptr::from_ref(&self.work) as usize
    }

    /// A Parquet scan of `units`: each a row group, with the rows of it the
    /// index chose. `known` is what is known of the rows it gives without
    /// reading them ([`known`]), for a scan of every row of its files. Any
    /// other scan says how many rows it gives at the most ([`at_most`]).
    fn parquet(&self, state: &dyn Session, units: Vec<Unit>, projection: Option<Vec<usize>>, predicate: Option<Arc<dyn PhysicalExpr>>, limit: Option<usize>, known: Option<Statistics>) -> Result<Arc<dyn ExecutionPlan>> {
        self.plans_to_read(&units, projection.as_deref(), predicate.as_ref());
        self.parquet_of(units, projection, predicate, limit, known, None, Some(state))
    }

    /// The columns a scan reads: the ones wanted and the ones the predicate
    /// looks at. None said: every one.
    fn columns_read(&self, projection: Option<&[usize]>, predicate: Option<&Arc<dyn PhysicalExpr>>) -> Option<HashSet<String>> {
        projection.map(|wanted| {
            let mut columns: HashSet<String> = wanted.iter().map(|&at| self.schema.field(at).name().clone()).collect();
            if let Some(predicate) = predicate {
                columns.extend(datafusion::physical_expr::utils::collect_columns(predicate).into_iter().map(|column| column.name().to_string()));
            }
            columns
        })
    }

    /// Count what the question is planned to read by a scan of `units`,
    /// said before a row is read: the bytes as they are reckoned, and at the
    /// most.
    fn plans_to_read(&self, units: &[Unit], projection: Option<&[usize]>, predicate: Option<&Arc<dyn PhysicalExpr>>) {
        let columns = self.columns_read(projection, predicate);
        let (bytes, most) = self.bytes_of(units, columns.as_ref());
        self.plans([0, 0, 0, bytes, most]);
    }

    /// The bytes that `units` are reckoned to be read of for `columns`, and at the
    /// most ([`Unit::bytes`]). Which leaves the columns are is looked for once for
    /// all files of the same columns.
    fn bytes_of(&self, units: &[Unit], columns: Option<&HashSet<String>>) -> (u64, u64) {
        let mut leaves: Option<(u32, Vec<usize>)> = None;
        let (mut bytes, mut most) = (0u64, 0u64);
        for unit in units {
            let Some(footer) = &unit.footer else { continue };
            let (_, leaves) = match &mut leaves {
                Some(known) if known.0 == footer.columns() => known,
                other => other.insert((footer.columns(), self.footers.leaves(footer, columns))),
            };
            let of_it = unit.bytes(leaves);
            (bytes, most) = (bytes + of_it.0, most + of_it.1);
        }
        (bytes, most)
    }

    /// [`LogsTable::parquet`], with what `times` says beside each row group:
    /// what was read when the rows to read of `units` were found by reading
    /// their times ([`LogsTable::found_by_reading`]), or what would be,
    /// for a plan that is not run. And the session the scan is
    /// `of_the_plan` of: one that reads rows' times while the plan is made
    /// is of none. What the scan holds to say what it is to read
    /// ([`Unit::held`]) is counted to the question for as long as the plan
    /// is held, and a question it is too much for is refused here. What it
    /// reads is counted by whoever makes it: to what the plan is planned to
    /// read ([`LogsTable::plans_to_read`]), or, of the rows a look at the
    /// table's attributes leaves to be read, by the look ([`attributes`]).
    #[allow(clippy::too_many_arguments)]
    fn parquet_of(&self, units: Vec<Unit>, projection: Option<Vec<usize>>, predicate: Option<Arc<dyn PhysicalExpr>>, limit: Option<usize>, known: Option<Statistics>, times: Option<Said>, of_the_plan: Option<&dyn Session>) -> Result<Arc<dyn ExecutionPlan>> {
        let n_groups = self.streams().clamp(1, units.len().max(1));
        let mut groups: Vec<Vec<PartitionedFile>> = (0..n_groups).map(|_| Vec::with_capacity(units.len().div_ceil(n_groups))).collect();
        let said = known.unwrap_or_else(|| at_most(&self.schema, units.iter().map(|unit| unit.rows).sum()));
        // What reading a row group holds is told from the columns read: the
        // ones wanted and the ones the predicate looks at.
        let columns = self.columns_read(projection.as_deref(), predicate.as_ref());
        let long = LongRows::of(&units, columns.as_ref(), &self.footers, self.options.batch_text);
        let texts = Arc::new(ShortTexts { groups: units.iter().filter_map(|unit| Some((Arc::downgrade(unit.footer.as_ref()?), unit.row_group))).collect(), columns: columns.clone(), said: Default::default() });
        let held = match of_the_plan.and_then(|state| crate::held::own_of(state.config())) {
            Some(own) => {
                let held = datafusion::execution::memory_pool::MemoryConsumer::new("what a scan is to read").register(&(own as Arc<dyn datafusion::execution::memory_pool::MemoryPool>));
                held.try_grow(units.iter().map(Unit::held).sum())?;
                Some(held)
            }
            None => None,
        };
        // Dealt in turn, so the streams begin with the newest row groups and
        // a file's row groups are read side by side.
        for (i, unit) in units.into_iter().enumerate() {
            let meta = ObjectMeta { location: unit.file.key.clone(), last_modified: Default::default(), size: unit.file.size, e_tag: None, version: None };
            let chosen = matches!(unit.access, RowGroupAccess::Selection(_)).then_some(unit.rows);
            let file = PartitionedFile::new_from_meta(meta).with_extension(Reads { row_group: unit.row_group, chosen, long: long.clone(), texts: texts.clone() });
            let between = unit.times;
            let file = unit.told(file)?;
            let file = match times {
                Some(Said::Read(read)) => file.with_extension(read),
                Some(Said::Unread(unread)) => file.with_extension(unread),
                None => file,
            };
            // With its times beside it where they are known: a sort that
            // keeps a few rows by time has them read in that order
            // ([`crate::soon`]).
            groups[i % n_groups].push(match between {
                Some((first, last)) => file.with_extension(Times { first, last, unit_ns: self.time_unit_ns() }),
                None => file,
            });
        }
        let files = groups.into_iter().map(FileGroup::new).collect();
        let files = match of_the_plan {
            Some(state) => crate::later::stood_in_for(files, state),
            None => files,
        };
        let factory = Arc::new(Factory::new(self.asking(), self.footers.clone()).waiting_for(self.options.room.clone(), columns).holding(held));
        let mut source = ParquetSource::new(self.schema.clone()).with_parquet_file_reader_factory(factory).with_pushdown_filters(true).with_enable_page_index(true);
        if let Some(bytes) = self.options.predicate_cache {
            let mut told = source.table_parquet_options().clone();
            told.global.max_predicate_cache_size = Some(bytes);
            source = source.with_table_parquet_options(told);
        }
        if let Some(predicate) = predicate {
            source = source.with_predicate(predicate);
        }
        let config = FileScanConfigBuilder::new(self.url.clone(), Arc::new(source))
            .with_file_groups(files)
            .with_projection_indices(projection)?
            .with_limit(limit)
            .with_batch_size(long.and_then(|long| long.read()))
            .with_statistics(said);
        Ok(DataSourceExec::from_data_source(config.build()))
    }
}

/// What is known of the rows a scan gives when something is asked of them,
/// or an index chose them, or they are not every row of their files: that
/// they are `rows` at the most, the rows it is to read of its row groups. A
/// comparison the scan is given may still refuse some of them and a limit
/// may end it sooner, so the figure is said as one that is not exact, and
/// nothing is said of the rows' bytes or of any column. No count is answered
/// from it: DataFusion answers one from an exact figure alone ([`known`]).
///
/// It is said for the joins. DataFusion puts the smaller side of a join
/// where the join holds it whole (`JoinSelection`), and holds a side whole
/// in one place only when it is small, but only for sides that say how many
/// rows they have. A scan that said nothing left a join as it was written:
/// a table crossed with fifteen rows of values, written with the table
/// first, had the table's rows gathered into one stream and held, and the
/// fifteen rows set against them on one thread. Bytes are not said: what
/// is known is the rows' size in the file, which is not their size held.
/// DataFusion goes by rows where a side says no bytes, and reckons bytes
/// from the rows itself where every column read is of a fixed width.
fn at_most(schema: &Schema, rows: u64) -> Statistics {
    let mut said = Statistics::new_unknown(schema);
    said.num_rows = Precision::Inexact(rows as usize);
    said
}

/// What is known of `rows` rows without reading one of them, when they are
/// every row of files whose times lie between `times`, the earliest and
/// the latest in nanoseconds, and each of the two is a row's: how many
/// they are, and the least and the greatest of the two columns that hold
/// a row's time. A scan that says so lets a count, an earliest or a latest
/// time asked of the whole table, alone or together, be answered when the
/// question is planned and the scan never run (DataFusion's
/// `AggregateStatistics`); the files' own figures are in the table's list
/// of them. Asked together they were otherwise read from every row: 41
/// seconds and 52 GB of a table of ten billion rows.
fn known(schema: &Schema, rows: u64, times: (i64, i64)) -> Statistics {
    let mut known = Statistics::new_unknown(schema);
    known.num_rows = Precision::Exact(rows as usize);
    for (index, field) in schema.fields().iter().enumerate() {
        let of = |ns: i64| match (field.name().as_str(), field.data_type()) {
            (col::TIMESTAMP_NS, DataType::Int64) => Some(ScalarValue::Int64(Some(ns))),
            // As the writer makes them: a row's nanoseconds, rounded down.
            (col::TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, zone)) => Some(ScalarValue::TimestampMicrosecond(Some(ns.div_euclid(1000)), zone.clone())),
            _ => None,
        };
        if let (Some(least), Some(greatest)) = (of(times.0), of(times.1)) {
            let column = &mut known.column_statistics[index];
            column.min_value = Precision::Exact(least);
            column.max_value = Precision::Exact(greatest);
            if !field.is_nullable() {
                column.null_count = Precision::Exact(0);
            }
        }
    }
    known
}

impl LogsTable {
    /// Of the files `cut` that a time range cuts through, each with the
    /// rows its index chose, or none when nothing was asked of it: the
    /// rows of those that lie in the minutes wholly inside the range,
    /// added to `inside`, and the files that are still to be read for
    /// their times, with the rows to read. A file is asked by its minutes
    /// when the question is the range alone and only a count is wanted,
    /// which the dictionary gives in the place of the file's times. With
    /// rows chosen already, or rows to read, asking is a round of requests
    /// more: the files' footers say which row groups the range ends within,
    /// so how much of each file would be read for its times, and the
    /// indexes are asked when that is likely to save more than the round
    /// costs, see [`ByMinute::saves`].
    async fn by_minute(&self, own: Option<Arc<crate::held::Own>>, time: TimeRange, mut inside: Vec<(File, Option<Matched>)>, cut: Vec<(File, Option<Matched>)>, count_only: bool) -> Result<(Vec<(File, Option<Matched>)>, Vec<(File, Option<Matched>)>)> {
        let mut kept: Vec<(File, Option<Matched>)> = Vec::with_capacity(cut.len());
        let mut wanted: Vec<(File, Option<Bitmap>, ByMinute)> = Vec::new();
        for (file, matched) in cut {
            let chosen = matched.as_ref().map_or(file.rows, Matched::count);
            let ask = ByMinute::of(time, &file).filter(|_| chosen > 0 && file.index.is_some());
            match (ask, matched) {
                (Some(ask), None) => wanted.push((file, None, ask)),
                (Some(ask), Some(Matched::Rows(rows))) => wanted.push((file, Some(rows), ask)),
                (_, matched) => kept.push((file, matched)),
            }
        }
        let counting = count_only && wanted.iter().all(|(_, chosen, _)| chosen.is_none());
        let asked = if counting {
            wanted
        } else {
            let unit_ns = self.time_unit_ns().filter(|_| self.options.row_group_times);
            let pages: Vec<u64> = futures::future::try_join_all(wanted.iter().map(|(file, chosen, _)| async move {
                let footer = self.footers.of_file(self.asking(), &file.key, file.size).await.with_context(|| format!("read the footer of {}", file.key)).map_err(df)?;
                let column = footer.file_metadata().schema_descr().columns().iter().position(|column| column.path().string() == col::TIMESTAMP);
                let groups: Vec<(u64, Place)> = footer
                    .row_groups()
                    .iter()
                    .map(|group| {
                        let times = match column.and_then(|column| group.column(column).statistics()) {
                            Some(ParquetStatistics::Int64(times)) => times.min_opt().copied().zip(times.max_opt().copied()),
                            _ => None,
                        };
                        (group.num_rows() as u64, times.zip(unit_ns).map_or(Place::Cut, |(times, unit_ns)| time.place(times, unit_ns)))
                    })
                    .collect();
                Ok::<_, DataFusionError>(cut_pages(&groups, chosen.as_ref()))
            }))
            .await?;
            let saves: Vec<u64> = wanted.iter().zip(&pages).map(|((file, chosen, ask), pages)| ask.saves(file, chosen.as_ref().map_or(file.rows, Bitmap::count), *pages, !count_only)).collect();
            let worth = saves.iter().sum::<u64>() >= ROUND_BYTES;
            let mut asked = Vec::new();
            for ((file, chosen, ask), saves) in wanted.into_iter().zip(saves) {
                if worth && saves > 0 {
                    asked.push((file, chosen, ask));
                } else {
                    kept.push((file, chosen.map(Matched::Rows)));
                }
            }
            asked
        };
        let mut asked = asked;
        if asked.is_empty() {
            return Ok((inside, kept));
        }
        self.work.files_by_minute.fetch_add(asked.len() as u64, Relaxed);
        // Each file's questions: the rows that are sure, which a count
        // will do for when nothing else chose rows and none are read, and
        // the rows of the minutes at the range's ends.
        let mut asks: Vec<(usize, bool, Node, bool)> = Vec::new();
        for (i, (_, chosen, ask)) in asked.iter_mut().enumerate() {
            let counting = chosen.is_none() && count_only;
            if let Some(node) = ask.sure.take() {
                asks.push((i, false, node, !counting));
            }
            if let Some(node) = ask.edge.take() {
                asks.push((i, true, node, true));
            }
        }
        let answers = in_order(
            futures::stream::iter(asks.into_iter().map(|(i, edge, node, need_rows)| {
                let (indexes, store, index, name, own) = (self.indexes.clone(), self.asking(), asked[i].0.index.clone(), asked[i].0.key.clone(), own.clone());
                async move {
                    let (key, size) = index.with_context(|| format!("{name} has no index file")).map_err(df)?;
                    let matched = looked_up(own, async move { indexes.ask(store.as_ref(), &key, size, &node, need_rows).await })
                        .await
                        .map_err(|e| DataFusionError::External(Box::new(e)))?
                        .map_err(df)?;
                    if need_rows && !matches!(matched, Matched::Rows(_)) {
                        return Err(DataFusionError::Internal(format!("the index of {name} was asked for rows and gave a count")));
                    }
                    Ok::<_, DataFusionError>((i, edge, matched))
                }
            })),
            self.options.lookups.max(1),
        )
        .await?;
        let mut parts: Vec<[Option<Matched>; 2]> = asked.iter().map(|_| [None, None]).collect();
        for (i, edge, matched) in answers {
            parts[i][usize::from(edge)] = Some(matched);
        }
        for ((file, chosen, _), [sure, edge]) in asked.into_iter().zip(parts) {
            // Of the rows the question chose, where it chose any.
            let of_chosen = |matched: Matched| match (matched, &chosen) {
                (Matched::Rows(mut rows), Some(chosen)) => {
                    rows.and(chosen);
                    Matched::Rows(rows)
                }
                (matched, _) => matched,
            };
            if let Some(sure) = sure.map(&of_chosen).filter(|sure| sure.count() > 0) {
                inside.push((file.clone(), Some(sure)));
            }
            if let Some(edge) = edge.map(&of_chosen).filter(|edge| edge.count() > 0) {
                kept.push((file, Some(edge)));
            }
        }
        Ok((inside, kept))
    }

    /// A plan that reads the columns `wanted` of the chosen rows of `files`
    /// and returns those of them that pass `time_filters`: the time is read
    /// with the wanted columns, the rows in range are kept, and it is dropped
    /// again. `column_filters` let the reader skip, and are not checked.
    async fn read_checked(&self, state: &dyn Session, files: Vec<(File, Option<Bitmap>)>, wanted: Vec<usize>, time_filters: &[Expr], column_filters: &[Expr]) -> Result<Arc<dyn ExecutionPlan>> {
        self.plans([files.len() as u64, 0, 0, 0, 0]);
        let units = self.units(files).await?;
        self.read_units_checked(state, units, wanted, time_filters, column_filters)
    }

    /// A scan of `units` that returns, of their chosen rows, the ones every
    /// one of `filters` holds for, with the columns `wanted`: the filters
    /// are ones DataFusion was told are taken care of.
    fn read_units_holding(&self, state: &dyn Session, units: Vec<Unit>, wanted: Vec<usize>, filters: &[Expr], column_filters: &[Expr]) -> Result<Arc<dyn ExecutionPlan>> {
        self.plans([0, units.len() as u64, units.iter().map(|unit| unit.rows).sum::<u64>(), 0, 0]);
        let table_schema = DFSchema::try_from(self.schema.clone())?;
        // What the filters look at is read with what is wanted.
        let mut read = wanted.clone();
        for filter in filters {
            for column in filter.column_refs() {
                let at = self.schema.index_of(&column.name)?;
                if !read.contains(&at) {
                    read.push(at);
                }
            }
        }
        let scan = self.parquet(state, units, Some(read.clone()), physical(state, column_filters, &table_schema)?, None, None)?;
        let read_schema = DFSchema::try_from(Arc::new(self.schema.project(&read)?))?;
        let Some(holds) = physical(state, filters, &read_schema)? else { return Ok(scan) };
        let filter = FilterExecBuilder::new(holds, scan).apply_projection(Some((0..wanted.len()).collect()))?.build()?;
        Ok(Arc::new(filter))
    }

    /// [`LogsTable::read_checked`] of row groups already found.
    fn read_units_checked(&self, state: &dyn Session, units: Vec<Unit>, wanted: Vec<usize>, time_filters: &[Expr], column_filters: &[Expr]) -> Result<Arc<dyn ExecutionPlan>> {
        self.plans([0, units.len() as u64, units.iter().map(|unit| unit.rows).sum::<u64>(), 0, 0]);
        let table_schema = DFSchema::try_from(self.schema.clone())?;
        if time_filters.is_empty() {
            return self.parquet(state, units, Some(wanted), physical(state, column_filters, &table_schema)?, None, None);
        }
        let ts = self.column_index(col::TIMESTAMP);
        let mut read = wanted.clone();
        if !read.contains(&ts) {
            read.push(ts);
        }
        // What the filter below asks is `timestamp`, the time to the
        // microsecond. Under a bound of `timestamp_ns` whose number is
        // inside a microsecond, a row group the bound ends within may hold
        // rows of that microsecond on both sides of the number, and the
        // filter keeps them all. What tells them apart is the bound
        // itself, among `column_filters`, in the scan's predicate: the
        // scan's Parquet reader asks its predicate of each row
        // ([`LogsTable::parquet`] sets it so), and nothing over the plan
        // asks again, since the reader sets Parquet's pushdown of filters
        // for the session ([`crate::Engine::with_catalog`]) and DataFusion
        // then hands the filter it kept over the scans to the scans and
        // keeps none of its own. So a scan's predicate is the one check
        // of the nanosecond, and was before a sort's rows were looked for
        // under such a bound: it is not only what the reader skips by.
        // The test of two rows in one microsecond, in `soon`, holds this
        // from the question to the answer.
        let both: Vec<Expr> = time_filters.iter().chain(column_filters).cloned().collect();
        let scan = self.parquet(state, units, Some(read.clone()), physical(state, &both, &table_schema)?, None, None)?;
        let read_schema = DFSchema::try_from(Arc::new(self.schema.project(&read)?))?;
        let in_range = physical(state, time_filters, &read_schema)?.expect("there are time filters");
        let filter = FilterExecBuilder::new(in_range, scan).apply_projection(Some((0..wanted.len()).collect()))?.build()?;
        Ok(Arc::new(filter))
    }

    /// How many of the rows `filters` choose hold each value of `columns`,
    /// or each pair of values of two: the answer to a query that groups by
    /// those columns and counts. Every filter must be one the table answers
    /// (see [`LogsTable::answers`]), and the table's indexes must hold the
    /// values of each column.
    ///
    /// Each file's index lists the rows of every value, so a file is counted
    /// without reading a row of it. Two kinds of file are read instead, the
    /// columns of their chosen rows only: one whose index cannot say (a value
    /// too long to be a term), and one the time range cuts through, since
    /// the index does not know the time of a row.
    pub(crate) async fn count_by(&self, state: &dyn Session, columns: &[String], filters: &[Expr]) -> Result<HashMap<Vec<String>, u64>> {
        let wanted: Vec<usize> = columns.iter().map(|name| self.column_index(name)).collect();
        self.count_by_terms::<ValueTally>(state, columns, filters, wanted).await
    }

    /// How many of the rows `filters` choose fall in each minute, counted
    /// from 1970: the answer to a query that groups by the time cut to
    /// minutes, or to a whole number of them, and counts. As
    /// [`LogsTable::count_by`], with the minutes the indexes list rows under
    /// in the place of a column's values; a file that is read is read for
    /// its times.
    pub(crate) async fn count_by_minute(&self, state: &dyn Session, filters: &[Expr]) -> Result<BTreeMap<i64, u64>> {
        let by = [MINUTE_FIELD.to_string()];
        let counted = self.count_by_terms::<MinuteTally>(state, &by, filters, vec![self.column_index(col::TIMESTAMP)]).await?;
        let mut minutes: BTreeMap<i64, u64> = BTreeMap::new();
        for (value, rows) in counted {
            let minute = value.first().and_then(|value| value_minute(value)).ok_or_else(|| DataFusionError::Internal(format!("an index lists rows under {value:?}, which is not a minute")))?;
            *minutes.entry(minute).or_default() += rows;
        }
        Ok(minutes)
    }

    /// [`LogsTable::count_by`] for `columns` as the indexes name them. A
    /// file that has to be read is read for the columns `wanted`, and its
    /// rows are counted into a `T` by each task that reads some of them.
    async fn count_by_terms<T: Tally>(
        &self,
        state: &dyn Session,
        columns: &[String],
        filters: &[Expr],
        wanted: Vec<usize>,
    ) -> Result<HashMap<Vec<String>, u64>> {
        let share = crate::shared::Share::of(state);
        let loaded = self.loaded_of(share.as_deref()).await?;
        self.work.scans.fetch_add(1, Relaxed);
        let mut questions: Vec<Node> = Vec::new();
        let mut time = TimeRange::ALL;
        let mut time_filters: Vec<Expr> = Vec::new();
        for filter in filters {
            match classify(filter, &self.schema, loaded.indexed) {
                Class::Text { node, exact: true } => questions.push(node),
                Class::Time(range) => {
                    time = time.and(range);
                    time_filters.push(time_filter(filter, &self.schema));
                }
                _ => return Err(DataFusionError::Internal(format!("the table does not answer {filter} by itself"))),
            }
        }
        let question = Arc::new(Node::And(questions).simplify());
        let (mut inside, mut cut): (Vec<File>, Vec<File>) = (Vec::new(), Vec::new());
        for file in loaded.files.iter().filter(|f| time.overlaps(f)) {
            if time.holds(file) { &mut inside } else { &mut cut }.push(file.clone());
        }
        // Of a part of the table ([`crate::shared`]): rows are counted file
        // by file, so of the files the part owns. How many files the whole
        // question counts is told before the part's own are taken: whether
        // the packs' tallies are asked goes by that ([`counted_of_all`]).
        let of_all = inside.len();
        if let Some(part) = self.part(share.as_deref(), &loaded)? {
            part.dealt(crate::shared::Dealt::Files);
            inside.retain(|file| part.owns(&file.key));
            cut.retain(|file| part.owns(&file.key));
        }
        self.work.files_in_range.fetch_add((inside.len() + cut.len()) as u64, Relaxed);
        self.work.files_asked.fetch_add((inside.len() + if *question == Node::True { 0 } else { cut.len() }) as u64, Relaxed);
        let lookups = self.options.lookups.max(1);
        let no_index = |file: &File| df(anyhow::anyhow!("{} has no index file: the table was written without --index seg2", file.key));
        let spawned = |e: tokio::task::JoinError| DataFusionError::External(Box::new(e));

        // A file inside the time range is asked for its counts.
        let asking = Instant::now();
        // Through the table's term packs, where they hold what the question
        // needs: then no index file is read.
        let asked = inside.len() + if *question == Node::True { 0 } else { cut.len() };
        // The packs' tallies count the files inside the time range without
        // a row read, where they answer. The terms' rows are then wanted
        // only for the files the range cuts through.
        // A file no pack was gathered from is asked itself, beside the
        // packs and not after them. A part with no file of its own to
        // count asks no tally.
        let n_inside = counted_of_all(of_all, inside.len());
        let unpacked = self.unpacked(&loaded, asked);
        let (early_inside, inside): (Vec<File>, Vec<File>) = inside.into_iter().partition(|file| unpacked(file));
        let (early_cut, cut): (Vec<File>, Vec<File>) = cut.into_iter().partition(|file| unpacked(file));
        let no_cut = cut.is_empty();
        let through = async {
            let tallied = self.through_tallies(&loaded, &question, columns, n_inside).await?;
            let over = match tallied.is_some() && (no_cut || *question == Node::True) {
                true => None,
                false => self.through_packs(&loaded, &question, columns, true, asked).await?,
            };
            Ok::<_, DataFusionError>((tallied, over))
        };
        // What the indexes hold of their answers is counted to the question the plan is made for.
        let own = crate::held::own_of(state.config());
        let count_inside = |files: Vec<File>, over: Option<Arc<Overlays>>, tallied: Option<Arc<Tallied>>| {
            let (question, this, own) = (&question, self, &own);
            in_order(futures::stream::iter(files.into_iter().map(move |file| {
            let (question, indexes, store, columns, over, tallied, own) = (question.clone(), this.indexes.clone(), this.asking(), columns.to_vec(), over.clone(), tallied.clone(), own.clone());
            async move {
                let Some((key, size)) = file.index.clone() else {
                    // Every row of a file without an index can still be read.
                    if *question != Node::True {
                        return Err(no_index(&file));
                    }
                    let rows = file.rows;
                    return Ok((file, Matched::Count(rows), None));
                };
                if let Some((rows, Some(counts))) = tallied.and_then(|tallied| tallied.of(&key)) {
                    return Ok((file, Matched::Count(rows), Some(counts)));
                }
                let through = over.and_then(|over| over.of(&key));
                let (matched, counts) = looked_up(own, async move { indexes.count_by_over(store.as_ref(), &key, size, &question, &columns, through.as_deref()).await }).await.map_err(spawned)?.map_err(df)?;
                Ok::<_, DataFusionError>((file, matched, counts))
            }
            })), lookups)
        };
        // One the range cuts through, for the rows the question chooses.
        let ask_cut = |files: Vec<File>, over: Option<Arc<Overlays>>| {
            let (question, this, own) = (&question, self, &own);
            in_order(futures::stream::iter(files.into_iter().map(move |file| {
            let (question, indexes, store, over, own) = (question.clone(), this.indexes.clone(), this.asking(), over.clone(), own.clone());
            async move {
                if *question == Node::True {
                    let rows = file.rows;
                    return Ok((file, Matched::Count(rows)));
                }
                let (key, size) = file.index.clone().ok_or_else(|| no_index(&file))?;
                let through = over.and_then(|over| over.of(&key));
                let matched = looked_up(own, async move { indexes.ask_over(store.as_ref(), &key, size, &question, true, through.as_deref()).await }).await.map_err(spawned)?.map_err(df)?;
                Ok::<_, DataFusionError>((file, matched))
            }
            })), lookups)
        };
        let (through, early_inside, early_cut) = futures::join!(through, count_inside(early_inside, None, None), ask_cut(early_cut, None));
        let (tallied, over) = through?;
        let (mut counted, mut cut_asked) = (early_inside?, early_cut?);
        counted.extend(count_inside(inside, over.clone(), tallied).await?);
        cut_asked.extend(ask_cut(cut, over).await?);
        let cut = cut_asked;
        self.work.lookups_ns.fetch_add(asking.elapsed().as_nanos() as u64, Relaxed);

        // With rows wanted, a count stands for every row of the file.
        let to_read = |file: File, matched: Matched| match matched {
            Matched::Rows(rows) => (rows.count() > 0).then_some((file, Some(rows))),
            Matched::Count(rows) => (rows > 0).then_some((file, None)),
        };
        let mut totals: HashMap<Vec<String>, u64> = HashMap::new();
        let mut unsaid: Vec<(File, Option<Bitmap>)> = Vec::new();
        let mut from_index = 0u64;
        for (file, matched, counts) in counted {
            match counts {
                Some(counts) => {
                    for (values, rows) in counts {
                        *totals.entry(values).or_default() += rows;
                        from_index += rows;
                    }
                }
                None => unsaid.extend(to_read(file, matched)),
            }
        }
        self.work.rows_from_index.fetch_add(from_index, Relaxed);
        let cut: Vec<(File, Option<Bitmap>)> = cut.into_iter().filter_map(|(file, matched)| to_read(file, matched)).collect();
        let unchecked: &[Expr] = &[];
        for (files, time_filters) in [(unsaid, unchecked), (cut, time_filters.as_slice())] {
            if files.is_empty() {
                continue;
            }
            // It is run as it is: no rule of a plan's is to come to it.
            let plan = crate::later::named(self.read_checked(state, files, wanted.clone(), time_filters, &[]).await?)?;
            // What the reading holds is counted to the question the plan is made for.
            let (plan, task) = few_at_once(crate::named::naming(plan)?, crate::held::task_of(state), self.options.best_groups)?;
            // The plan's streams are counted as their rows arrive, by twice
            // as many tasks as the session has processors for, each with
            // the streams dealt to it: no rows are held, and the counting
            // is spread over the processors as the reading is. A task for
            // every stream spreads it best and is fastest where the values
            // are few; where they are many, every task holds most of them,
            // and fewer tasks are faster. Measured at 16, 32, 64 and 128 on
            // sixteen processors: two a processor loses least either way.
            let streams = datafusion::physical_plan::ExecutionPlanProperties::output_partitioning(&plan).partition_count();
            let tasks = (2 * state.config().target_partitions()).clamp(1, streams.max(1));
            let mut dealt: Vec<Vec<SendableRecordBatchStream>> = (0..tasks).map(|_| Vec::new()).collect();
            for partition in 0..streams {
                dealt[partition % tasks].push(plan.execute(partition, task.clone())?);
            }
            let mut counting = tokio::task::JoinSet::new();
            for streams in dealt {
                counting.spawn(crate::whose::done_for_this(async move {
                    let mut tally = T::default();
                    let mut rows = futures::stream::select_all(streams);
                    while let Some(batch) = rows.next().await {
                        tally.add(&batch?)?;
                    }
                    Ok::<_, DataFusionError>(tally)
                }));
            }
            while let Some(tally) = counting.join_next().await {
                tally.map_err(spawned)??.into_totals(&mut totals)?;
            }
        }
        Ok(totals)
    }
}

/// `filters` joined by and, as an expression over rows of `schema`.
fn physical(state: &dyn Session, filters: &[Expr], schema: &DFSchema) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    match filters.iter().cloned().reduce(|a, b| a.and(b)) {
        Some(all) => Ok(Some(state.create_physical_expr(all, schema)?)),
        None => Ok(None),
    }
}

/// What the rows read of a table's files are counted into. Each task that
/// reads rows has one of its own, and adds it to the totals when its rows
/// end.
trait Tally: Default + Send + 'static {
    /// Count the rows of `batch`.
    fn add(&mut self, batch: &RecordBatch) -> Result<()>;
    /// Add what was counted to `totals`, under the values an index lists
    /// the same rows under.
    fn into_totals(self, totals: &mut HashMap<Vec<String>, u64>) -> Result<()>;
}

/// Rows under the values of their columns, which are strings. A key is a
/// row's values one after another, each behind its length, so that the rows
/// of a value seen before are added without the value being copied.
#[derive(Default)]
struct ValueTally {
    rows: HashMap<Vec<u8>, u64>,
    key: Vec<u8>,
}

impl ValueTally {
    /// Add `rows` rows with the values of row `row` of `columns`.
    fn count(&mut self, columns: &[&StringArray], row: usize, rows: u64) {
        self.key.clear();
        for column in columns {
            let value = column.value(row).as_bytes();
            self.key.extend_from_slice(&(value.len() as u32).to_le_bytes());
            self.key.extend_from_slice(value);
        }
        match self.rows.get_mut(self.key.as_slice()) {
            Some(held) => *held += rows,
            None => {
                self.rows.insert(self.key.clone(), rows);
            }
        }
    }
}

impl Tally for ValueTally {
    fn add(&mut self, batch: &RecordBatch) -> Result<()> {
        let columns: Vec<&StringArray> = batch
            .columns()
            .iter()
            .map(|column| column.as_string_opt::<i32>().ok_or_else(|| DataFusionError::Internal(format!("a column of {} where values were read", column.data_type()))))
            .collect::<Result<_>>()?;
        // Rows come in runs of the same values: the row a run began at, and
        // how many rows it is.
        let mut run: Option<(usize, u64)> = None;
        for row in 0..batch.num_rows() {
            if let Some((first, rows)) = run {
                if columns.iter().all(|column| column.value(row) == column.value(first)) {
                    run = Some((first, rows + 1));
                    continue;
                }
                self.count(&columns, first, rows);
            }
            run = Some((row, 1));
        }
        if let Some((first, rows)) = run {
            self.count(&columns, first, rows);
        }
        Ok(())
    }

    fn into_totals(self, totals: &mut HashMap<Vec<String>, u64>) -> Result<()> {
        for (key, rows) in self.rows {
            let mut values = Vec::new();
            let mut rest = key.as_slice();
            while !rest.is_empty() {
                let (len, after) = rest.split_at(4);
                let (value, after) = after.split_at(u32::from_le_bytes(len.try_into().expect("four bytes")) as usize);
                values.push(String::from_utf8(value.to_vec()).map_err(|e| DataFusionError::Internal(format!("a value counted that is not text: {e}")))?);
                rest = after;
            }
            *totals.entry(values).or_default() += rows;
        }
        Ok(())
    }
}

/// Rows under the minutes of their times, which are the batch's one column.
#[derive(Default)]
struct MinuteTally(HashMap<i64, u64>);

impl Tally for MinuteTally {
    fn add(&mut self, batch: &RecordBatch) -> Result<()> {
        let times = batch.column(0).as_primitive_opt::<TimestampMicrosecondType>().ok_or_else(|| DataFusionError::Internal(format!("a column of {} where times were read", batch.column(0).data_type())))?;
        // Rows come in runs of the same minute.
        let mut run: Option<(i64, u64)> = None;
        for &time in times.values() {
            let minute = minute_of(time);
            match &mut run {
                Some((seen, rows)) if *seen == minute => *rows += 1,
                _ => {
                    if let Some((minute, rows)) = run.take() {
                        *self.0.entry(minute).or_default() += rows;
                    }
                    run = Some((minute, 1));
                }
            }
        }
        if let Some((minute, rows)) = run {
            *self.0.entry(minute).or_default() += rows;
        }
        Ok(())
    }

    fn into_totals(self, totals: &mut HashMap<Vec<String>, u64>) -> Result<()> {
        for (minute, rows) in self.0 {
            *totals.entry(vec![minute_value(minute)]).or_default() += rows;
        }
        Ok(())
    }
}

/// Between which times a row group's rows lie, both included, in the time
/// column's own unit, and the nanoseconds to that unit where the column is
/// one of times: beside each row group a scan is given, where its file's
/// footer says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Times {
    pub first: i64,
    pub last: i64,
    pub unit_ns: Option<i64>,
}

/// The part of what the rows chosen of a row group take, in bytes, that a
/// list of its file's row groups may take beside them ([`Unit::told`]).
const LISTED: usize = 16;

/// Between which times the rows of each row group of a file lie, in the
/// time column's own unit, where its footer says.
fn times_said(footer: &ParquetMetaData) -> Vec<Option<(i64, i64)>> {
    let time = footer.file_metadata().schema_descr().columns().iter().position(|column| column.path().string() == col::TIMESTAMP);
    let of = |group: &parquet::file::metadata::RowGroupMetaData| match time.and_then(|time| group.column(time).statistics()) {
        Some(ParquetStatistics::Int64(times)) => times.min_opt().copied().zip(times.max_opt().copied()),
        _ => None,
    };
    footer.row_groups().iter().map(of).collect()
}

/// One row group of a data file, and what to read of it.
#[derive(Debug, Clone)]
struct Unit {
    file: Arc<File>,
    row_group: usize,
    /// The row of its file it begins at.
    begins: u64,
    access: RowGroupAccess,
    /// How many rows that reads.
    rows: u64,
    /// The earliest and the latest time of the row group's rows, in the
    /// time column's own unit, when the file's footer has them.
    times: Option<(i64, i64)>,
    /// The file's footer, which says how many bytes each column of the row
    /// group takes in the file. None for a unit made up in a test.
    footer: Option<Footer>,
}

impl Unit {
    /// `file`, its file as a scan is given it, with what of it reading this
    /// reads: the rows before it passed over, its own as they are chosen,
    /// and those after it passed over. The reader makes of it what it does
    /// with each row group of the file, once the file is opened. A list of
    /// the file's row groups for each of them grew with their square: of
    /// 12,000, a question that read them all held gigabytes before it read
    /// a row.
    ///
    /// Such a list is given where it is short beside the rows chosen
    /// ([`Unit::listed`]), and those are handed on as they are. To say the
    /// file's other rows around them, their list is gone through and made
    /// anew, and once more when the file is opened: of a million rows an
    /// index chose here and there, that was a third of the plan's time.
    fn told(self, file: PartitionedFile) -> Result<PartitionedFile> {
        if let Some(row_groups) = self.listed() {
            let mut plan = ParquetAccessPlan::new_none(row_groups);
            plan.set(self.row_group, self.access);
            return Ok(file.with_extension(plan));
        }
        let footer = self.footer.as_ref().ok_or_else(|| DataFusionError::Internal("a row group without its file's footer".to_string()))?;
        let rows = footer.row_group(self.row_group).num_rows() as usize;
        let mut told = vec![RowSelector::skip(self.begins as usize)];
        match self.access {
            RowGroupAccess::Skip => told.push(RowSelector::skip(rows)),
            RowGroupAccess::Scan => told.push(RowSelector::select(rows)),
            RowGroupAccess::Selection(chosen) => told.extend(Vec::from(chosen)),
        }
        let so_far: usize = told.iter().map(|selector| selector.row_count).sum();
        told.push(RowSelector::skip((footer.file_metadata().num_rows() as usize).saturating_sub(so_far)));
        Ok(file.with_extension(ParquetRowSelection::new(RowSelection::from(told))))
    }

    /// How many row groups its file has, where rows of this one are chosen
    /// and to name all of them takes no more than a [`LISTED`]th of what
    /// those rows take.
    fn listed(&self) -> Option<usize> {
        let RowGroupAccess::Selection(chosen) = &self.access else { return None };
        let row_groups = self.footer.as_ref()?.num_row_groups();
        (row_groups * std::mem::size_of::<RowGroupAccess>() * LISTED <= chosen.iter().count() * std::mem::size_of::<RowSelector>()).then_some(row_groups)
    }

    /// The bytes a scan holds, about, to say that it is to read this
    /// ([`LogsTable::parquet_of`]): the file as it is named there and its
    /// name, and what is said beside it, a table of some hundreds of bytes
    /// with the rows chosen in it, and what is said of the file's others.
    fn held(&self) -> usize {
        let chosen = match &self.access {
            RowGroupAccess::Selection(chosen) => chosen.iter().count(),
            _ => 1,
        };
        let others = match self.listed() {
            Some(row_groups) => row_groups * (std::mem::size_of::<RowGroupAccess>() + 1),
            None => 2 * std::mem::size_of::<RowSelector>(),
        };
        std::mem::size_of::<PartitionedFile>() + self.file.key.as_ref().len() + 512 + chosen * std::mem::size_of::<RowSelector>() + others
    }

    /// The bytes the chunks of `leaves` take in this row group, by what the
    /// file's footer says of them: two figures. The second is the chunks
    /// whole, the most that reading them takes from the store. The first is the same but of a row
    /// group an index chose some rows of, where it is as much of that as
    /// the rows to read are of its rows. That share is a reckoning and no
    /// bound: the pages the chosen rows lie in are fetched whole, which
    /// is nearer the second where the rows are spread over the row group
    /// and can be less than the first where they lie together in small
    /// pages.
    fn bytes(&self, leaves: &[usize]) -> (u64, u64) {
        let Some(footer) = &self.footer else { return (0, 0) };
        let group = footer.row_group(self.row_group);
        let chunks: u64 = leaves.iter().map(|leaf| group.column(*leaf).compressed_size().max(0) as u64).sum();
        match group.num_rows() as u64 {
            rows if rows > self.rows => ((chunks as u128 * self.rows as u128 / rows as u128) as u64, chunks),
            _ => (chunks, chunks),
        }
    }

    /// Its footer, where it may have rows that are read fewer at a time than
    /// others ([`Footer::long`]).
    fn long(&self) -> Option<&Arc<ParquetMetaData>> {
        self.footer.as_ref().filter(|footer| footer.long).map(|footer| &**footer)
    }
}

/// What is known of the long rows of a scan, and how many rows are read and
/// put together at one time for them. None is made for a scan without any,
/// as nearly every one is.
///
/// It is kept beside the scan's files ([`Reads`]), for what comes after the
/// scan was made: the rule that finds that a map is read by its keys alone,
/// and so from a copy that holds no long value ([`LongRows::asked`]), and
/// the steps over the scan ([`few_at_once`]).
#[derive(Debug)]
pub(crate) struct LongRows {
    /// The row groups that may have some, each with its file's footer and
    /// which of its rows are read, where not all are; and the rows of all
    /// row groups.
    groups: Vec<(Path, Arc<ParquetMetaData>, usize, Option<RowSelection>)>,
    rows: u64,
    columns: Option<HashSet<String>>,
    footers: Arc<Footers>,
    /// The text a batch of them is to hold.
    batch_text: u64,
    batches: Batches,
}

impl LongRows {
    /// Of a scan of `units` for `columns`, every column without a list.
    fn of(units: &[Unit], columns: Option<&HashSet<String>>, footers: &Arc<Footers>, batch_text: u64) -> Option<Arc<LongRows>> {
        let chosen = |unit: &Unit| match &unit.access {
            RowGroupAccess::Selection(chosen) => Some(chosen.clone()),
            _ => None,
        };
        let groups: Vec<_> = units.iter().filter_map(|unit| Some((unit.file.key.clone(), unit.long()?.clone(), unit.row_group, chosen(unit)))).collect();
        if groups.is_empty() {
            return None;
        }
        LongRows { groups, rows: units.iter().map(|unit| unit.rows).sum(), columns: columns.cloned(), footers: footers.clone(), batch_text, batches: Batches::default() }.reckoned()
    }

    /// The same of a scan that reads maps of attributes as `asked` says: in
    /// a file that keeps a copy of a map's short entries, by what the copy
    /// holds where it is read in the map's place.
    pub(crate) fn asked(&self, asked: &crate::short::Asked) -> Option<Arc<LongRows>> {
        // Of each file once: that is a look at all its row groups.
        let mut seen: HashMap<&Path, Arc<ParquetMetaData>> = HashMap::new();
        let mut by_key = |file, footer: &Arc<ParquetMetaData>| seen.entry(file).or_insert_with(|| self.footers.by_key(file, footer.clone(), asked)).clone();
        let groups = self.groups.iter().map(|(file, footer, group, chosen)| (file.clone(), by_key(file, footer), *group, chosen.clone())).collect();
        LongRows { groups, rows: self.rows, columns: self.columns.clone(), footers: self.footers.clone(), batch_text: self.batch_text, batches: Batches::default() }.reckoned()
    }

    fn reckoned(mut self) -> Option<Arc<LongRows>> {
        self.batches = Batches::of(self.rows, BATCHES, self.batch_text, self.texts());
        // The steps over the scan put no more of such rows together again
        // than it hands on: as few as it reads they cost no more than that does.
        for (_, footer, group, chosen) in &self.groups {
            if let Some(fits) = self.fits(footer, *group, chosen.as_ref()) {
                (self.batches.read, self.batches.steps) = (self.batches.read.min(fits), self.batches.steps.min(fits));
            }
        }
        (self.batches != Batches::default()).then(|| Arc::new(self))
    }

    /// The most rows of a row group that can be read at one time, where a
    /// column would hold more of a batch than it can. That is asked only of
    /// one that holds a gibibyte of text in the pages that are read, or does
    /// not say: one of less has no batch that a column cannot hold. The latest
    /// five rows are in a page or two, and were looked for seven at a time for
    /// long ones in the others.
    fn fits(&self, footer: &ParquetMetaData, group: usize, chosen: Option<&RowSelection>) -> Option<usize> {
        let columns = self.columns.as_ref();
        let asked = crate::parquet_io::text_of(footer, group, columns, chosen).is_none_or(|text| text > 1 << 30);
        asked.then(|| siglake::room::rows_at_once(footer, group, |column| columns.is_none_or(|wanted| wanted.contains(column)), READ_ROWS)).filter(|fits| *fits < READ_ROWS)
    }

    /// The long texts of each of its row groups, by its pages; and of one
    /// that is read so many rows at one time for them, by that: the long ones
    /// may lie together among many that are not, and a page says only how long
    /// they are on the average.
    fn texts(&self) -> impl Iterator<Item = Vec<(u64, u64)>> + '_ {
        self.groups.iter().map(|(_, footer, group, chosen)| {
            let its = long_texts(footer, *group, self.columns.as_ref(), chosen.as_ref());
            match self.fits(footer, *group, chosen.as_ref()) {
                Some(fits) if !its.is_empty() => {
                    let text = its.iter().map(|(_, bytes)| bytes).sum::<u64>();
                    vec![((text / ((64 << 20) / fits as u64)).max(1), text)]
                }
                _ => its,
            }
        })
    }

    /// The rows the scan reads at one time, where they are fewer than any
    /// scan does.
    pub(crate) fn read(&self) -> Option<usize> {
        (self.batches.read < READ_ROWS).then_some(self.batches.read)
    }

    /// The most rows it hands on at one time.
    pub(crate) fn at_once(&self) -> usize {
        self.batches.read.min(self.batches.steps)
    }
}

/// The texts a scan reads that are not long, for a grouping that keeps some
/// of them ([`few_at_once`]): told by the footers of its files, and looked at
/// only when it is asked, which few questions do. The footers are not kept for
/// it: of one that is let go of by then nothing is known.
#[derive(Debug)]
pub(crate) struct ShortTexts {
    groups: Vec<(std::sync::Weak<ParquetMetaData>, usize)>,
    columns: Option<HashSet<String>>,
    said: std::sync::OnceLock<(u64, u64)>,
}

impl ShortTexts {
    /// How long one is at the most, on the average of a page, and what all of
    /// them hold.
    fn said(&self) -> (u64, u64) {
        let of_one = |(footer, group): &(std::sync::Weak<ParquetMetaData>, usize)| footer.upgrade().map_or((LONGEST_SHORT, u64::MAX), |footer| short_texts(&footer, *group, self.columns.as_ref()));
        *self.said.get_or_init(|| self.groups.iter().map(of_one).fold((0, 0), |(longest, all), (long, bytes)| (longest.max(long), all.saturating_add(bytes))))
    }
}

/// `scan`, which reads its maps of attributes as `asked` says, with what is
/// known of its long rows by that.
pub(crate) fn asked_of_long_rows(scan: FileScanConfig, asked: &crate::short::Asked) -> FileScanConfig {
    let Some(long) = scan.file_groups.iter().flat_map(|files| files.iter()).next().and_then(|file| file.extension::<Reads>()?.long.clone()) else { return scan };
    let long = long.asked(asked);
    let told = |file: &PartitionedFile| match file.extension::<Reads>() {
        Some(reads) => file.clone().with_extension(Reads { long: long.clone(), ..reads.clone() }),
        None => file.clone(),
    };
    let files = scan.file_groups.iter().map(|files| FileGroup::new(files.iter().map(told).collect())).collect();
    let read = long.as_ref().and_then(|long| long.read());
    FileScanConfigBuilder::from(scan).with_file_groups(files).with_batch_size(read).build()
}

/// Into how many batches a scan's rows are put for its long ones, at the most
/// and for each GiB of their texts.
const BATCHES: u64 = 4096;

/// How many rows are read and put together at one time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Batches {
    /// By the scan,
    read: usize,
    /// and by the steps over it.
    steps: usize,
    /// The text of its longest rows, on the average of a page, and that of
    /// all its long rows together.
    longest: u64,
    text: u64,
}

impl Default for Batches {
    fn default() -> Batches {
        Batches { read: READ_ROWS, steps: READ_ROWS, longest: 0, text: 0 }
    }
}

impl Batches {
    /// Of a scan of `rows` rows in row groups that each have such `long` ones:
    /// so many rows, and what they hold.
    ///
    /// A step that shares rows out among threads, or puts what a filter or a
    /// join leaves into batches again, holds some of them where no count of the
    /// questions' sees them, and goes by how many rows they are: of rows of 100
    /// KB a batch of 8,192 is 800 MB. So where rows are long a batch is of as
    /// many as hold `batch_text` bytes ([`crate::Options::batch_text_bytes`]).
    ///
    /// But one long row among a million others is not to have the million read
    /// and grouped a few at a time. One row of 9 MB had, by sevens, and every
    /// question that read its column took from six times as long to two hundred.
    /// So nothing is changed for long texts that are few: those of a row group
    /// that has twice that of them or less, for its reading, or eight
    /// times of all of them, for the steps. And for what is changed, the
    /// scan's rows are to be no more than some 4,000 batches ([`BATCHES`]), and
    /// as many again for each GiB of the long texts, which are to be read too
    /// and take longer than the batches. A quarter of that for the steps over
    /// several scans ([`few_at_once`]): most of what they are given may be the
    /// rows of the one that has no long ones, which had to wait for no text.
    ///
    /// A batch of the steps' may then hold more long texts than a column can
    /// ([`crate::Unanswered`] says what is told then), and is to be of fewer
    /// rows as long as they do not come to 65,536 batches by that.
    fn of(rows: u64, batches: u64, batch_text: u64, long: impl Iterator<Item = Vec<(u64, u64)>>) -> Batches {
        let (mut read, mut all) = (READ_ROWS as u64, Vec::new());
        for mut its in long {
            if its.iter().map(|(_, bytes)| bytes).sum::<u64>() > batch_text.saturating_mul(2) {
                read = read.min(rows_holding(&mut its, batch_text));
            }
            all.append(&mut its);
        }
        let text: u64 = all.iter().map(|(_, bytes)| bytes).sum();
        let least = (rows / (batches + text / ((1 << 30) / batches))).min(READ_ROWS as u64);
        let mut steps = READ_ROWS as u64;
        if text > batch_text.saturating_mul(8) {
            let held = rows_holding(&mut all, 1 << 30).max(rows / (1 << 16));
            steps = rows_holding(&mut all, batch_text).max(least.min(held)).min(READ_ROWS as u64);
        }
        let longest = all.iter().map(|(rows, bytes)| bytes / rows.max(&1)).max().unwrap_or(0);
        Batches { read: read.max(least) as usize, steps: steps as usize, longest, text }
    }
}

/// What one of the best groups of a grouping is reckoned to take on a thread
/// beside its texts ([`few_at_once`]): 550 bytes before the first row, not
/// all of which are touched.
const BEST_GROUP: u64 = 576;

/// What is known of the scans under a step.
#[derive(Default)]
struct Under {
    /// Their rows, at the most, and what is known of those that have long ones.
    rows: u64,
    long: Vec<Arc<LongRows>>,
    /// Their other texts. None of a scan that says nothing of them.
    texts: Vec<Option<Arc<ShortTexts>>>,
    /// How many rows the step puts together, and how long they may be: of
    /// one scan what is known of it, and of several what would be of one of
    /// all their rows.
    batches: Batches,
}

/// `plan` and what it is run with, where not as it was planned.
///
/// Where a scan of it has many long rows ([`Batches`]), the steps over it,
/// which put rows together until they have a batch of them, are told that
/// fewer are one. Those over it alone: where a join, a union or a question
/// within the question has another scan beside it, that one's steps go by
/// their own rows ([`BatchesOf`]), and the steps over both by the rows of
/// both. Three hundred values of 3 MB had ten million rows of another table
/// numbered eleven at a time. What such a scan hands on has no room left
/// over for texts it does not hold ([`Fitted`]).
///
/// And where a grouping is to keep only its best groups, as in `select
/// distinct v ... order by v limit k` and `select v, max(t) ... group by v
/// order by max(t) desc limit k`, what they may take is counted to the
/// question for as long as it is run ([`BestGroups`]). DataFusion counts
/// nothing of it (`GroupedTopKAggregateStream`): room for all `k` of them,
/// those of an offset too, on each stream before the first row, 550 bytes
/// each, whatever the table holds, and then each one's text twice. A limit of
/// 10 past an offset of a million over a few hundred services ended a reader
/// of 8 GiB, and 6,000 values of 3 MB one of 48 GiB. A text is reckoned as
/// long as those are that the scan reads ([`short_of`]): ten thousand of 3,900
/// bytes, one question's, ended a reader of 4 GiB. They are kept on no more
/// streams than they need ([`on_fewer`]). Where they are too many, or there is
/// not that much room, or all the groups may take less ([`worth_keeping`]),
/// the grouping keeps its groups as any other does, all of them and counted,
/// and the sort over it chooses. The best alone are worth having: the latest
/// hundred of ten million different texts are found in 0.4 GiB, and in 3 GiB
/// where every group is kept.
///
/// Any other plan is run as it is, but for the steps of it that may make much
/// of each row ([`crate::made`]).
pub(crate) fn few_at_once(plan: Arc<dyn ExecutionPlan>, task: Arc<TaskContext>, best_groups: usize) -> Result<(Arc<dyn ExecutionPlan>, Arc<TaskContext>)> {
    let (plan, task) = few_of_long_rows(plan, task, best_groups)?;
    Ok((crate::made::few_rows(plan, &task)?, task))
}

fn few_of_long_rows(plan: Arc<dyn ExecutionPlan>, task: Arc<TaskContext>, best_groups: usize) -> Result<(Arc<dyn ExecutionPlan>, Arc<TaskContext>)> {
    let mut any = false;
    plan.apply(|step| {
        any |= long_rows_of(step).is_some() || best_of(step) > 0;
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    if !any {
        return Ok((plan, task));
    }
    let how = How { room: task.memory_pool(), best_groups, threads: task.session_config().target_partitions() };
    let (plan, under) = each_by_its_own(plan, &how)?;
    let rows = under.batches.steps;
    Ok((plan, if rows == READ_ROWS { task } else { in_batches_of(rows, &task) }))
}

/// What the question is counted by, the most groups it may keep as the best
/// of a grouping, and the threads it is planned for.
struct How<'a> {
    room: &'a Arc<dyn MemoryPool>,
    best_groups: usize,
    threads: usize,
}

/// `step` over its own scans, and what is known of them.
fn each_by_its_own(step: Arc<dyn ExecutionPlan>, how: &How) -> Result<(Arc<dyn ExecutionPlan>, Under)> {
    let below = step.children().into_iter().map(|child| each_by_its_own(child.clone(), how)).collect::<Result<Vec<_>>>()?;
    if below.is_empty() {
        let long = long_rows_of(&step);
        let rows = match &long {
            Some(long) => long.rows,
            None => StatisticsContext::new().compute(step.as_ref(), &StatisticsArgs::new()).ok().and_then(|said| said.num_rows.get_value().copied()).unwrap_or(0) as u64,
        };
        let batches = long.as_ref().map_or(Batches::default(), |long| long.batches);
        let texts = vec![reads_of(&step).map(|reads| reads.texts.clone())];
        let step = match &long {
            Some(long) => Arc::new(Fitted { input: step, most: usize::try_from(long.batch_text).unwrap_or(usize::MAX) }) as Arc<dyn ExecutionPlan>,
            None => step,
        };
        return Ok((step, Under { rows, long: long.into_iter().collect(), texts, batches }));
    }
    let under = match below.as_slice() {
        [(_, one)] => Under { rows: one.rows, long: one.long.clone(), texts: one.texts.clone(), batches: one.batches },
        several => {
            let rows = several.iter().map(|(_, under)| under.rows).fold(0, u64::saturating_add);
            let long: Vec<_> = several.iter().flat_map(|(_, under)| under.long.iter().cloned()).collect();
            let batches = match long.iter().map(|long| long.batch_text).min() {
                Some(text) => Batches::of(rows, BATCHES / 4, text, long.iter().flat_map(|long| long.texts())),
                None => Batches::default(),
            };
            let texts = several.iter().flat_map(|(_, under)| under.texts.iter().cloned()).collect();
            Under { rows, long, texts, batches }
        }
    };
    let rows = under.batches.steps;
    let children = below.into_iter().map(|(child, its)| if its.batches.steps == rows { child } else { BatchesOf::over(child, its.batches.steps) }).collect();
    let step = replace_children_if_necessary(step, children)?;
    // A filter was told when it was made, and the others ask what they are run with.
    if let Some(filter) = step.downcast_ref::<FilterExec>().filter(|filter| filter.batch_size() > rows) {
        return Ok((Arc::new(filter.with_batch_size(rows)?), under));
    }
    let kept = best_of(&step);
    if kept == 0 {
        return Ok((step, under));
    }
    if kept <= how.best_groups {
        let best = on_fewer(step.clone(), kept, how.threads)?;
        let streams = best.output_partitioning().partition_count();
        let bytes = worth_keeping(kept, streams, under.rows, &under.batches).map(|bytes| bytes.saturating_add(short_of(&best, kept as u64 * streams as u64, &under.texts)));
        let count = MemoryConsumer::new("the best groups of a grouping").register(how.room);
        if bytes.is_some_and(|bytes| count.try_grow(bytes).is_ok()) {
            return Ok((Arc::new(BestGroups { grouping: best, count: Arc::new(count) }), under));
        }
    }
    // Every group, and as it was planned: its streams are for the rows there are.
    let Some(groups) = step.downcast_ref::<AggregateExec>() else { return Ok((step, under)) };
    #[allow(deprecated)]
    let every = groups.with_new_limit_options(None);
    Ok((Arc::new(every), under))
}

/// `step`, a grouping that keeps its best `kept` groups, over fewer streams
/// where that is worth it: the first over a scan over three quarters as many
/// as there are `threads`, and the one that puts what those kept together
/// over an eighth.
///
/// Such a grouping makes room for all it may keep on each stream of its input
/// before the first row comes, and a scan has many more streams than there
/// are threads to follow them. The first 10,000 of six million values took
/// 0.7 GiB so on the 128 of one, and sixteen that asked for them at once ended
/// a reader of 8 GiB in a tenth of a second.
fn on_fewer(step: Arc<dyn ExecutionPlan>, kept: usize, threads: usize) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(mode) = step.downcast_ref::<AggregateExec>().map(|groups| *groups.mode()) else { return Ok(step) };
    let input = step.children()[0].clone();
    let streams = input.output_partitioning().partition_count();
    if (kept as u64).saturating_mul(streams as u64).saturating_mul(BEST_GROUP) < FEWER_FROM || input.output_ordering().is_some() {
        return Ok(step);
    }
    let (first, last) = ((threads - threads / 4).max(1), threads.div_ceil(8).max(1));
    let gathered = match (mode, input.downcast_ref::<RepartitionExec>()) {
        (AggregateMode::Partial, _) if streams > first => RepartitionExec::try_new(input, Partitioning::RoundRobinBatch(first))?,
        (AggregateMode::FinalPartitioned, Some(shared)) => match shared.partitioning() {
            Partitioning::Hash(by, streams) if *streams > last => RepartitionExec::try_new(shared.input().clone(), Partitioning::Hash(by.clone(), last))?,
            _ => return Ok(step),
        },
        _ => return Ok(step),
    };
    replace_children_if_necessary(step, vec![Arc::new(gathered)])
}

/// What the best groups are to take on the streams a grouping has for them to
/// be kept on fewer ([`on_fewer`]).
const FEWER_FROM: u64 = 32 << 20;

/// What the scan `step` is knows of its long rows, where it is one and has some.
fn long_rows_of(step: &Arc<dyn ExecutionPlan>) -> Option<Arc<LongRows>> {
    reads_of(step)?.long.clone()
}

/// What the scan `step` is reads, by the first of its files: what is said of
/// all of it is beside every one.
fn reads_of(step: &Arc<dyn ExecutionPlan>) -> Option<&Reads> {
    let scan = step.downcast_ref::<DataSourceExec>()?.data_source().downcast_ref::<FileScanConfig>()?;
    scan.file_groups.iter().flat_map(|files| files.iter()).next()?.extension::<Reads>()
}

/// How many groups `step` keeps, where it is a grouping that keeps the best
/// alone: none where it is not.
fn best_of(step: &Arc<dyn ExecutionPlan>) -> usize {
    step.downcast_ref::<AggregateExec>().and_then(|groups| groups.limit_options()).filter(|kept| kept.descending().is_some()).map_or(0, |kept| kept.limit())
}

/// What the best `kept` groups may take on `threads` threads, where they are
/// to be kept alone: over so many `rows`, of which some are `long`. Of the
/// long texts they may be as many as there are groups, each on one thread,
/// and each is there twice; where every group is kept it is there once, with
/// all the short ones.
fn worth_keeping(kept: usize, threads: usize, rows: u64, long: &Batches) -> Option<usize> {
    let all = (kept as u64).saturating_mul(threads as u64);
    let texts = long.text.min(all.saturating_mul(long.longest)).saturating_mul(2);
    let every = rows.saturating_mul(256).saturating_add(long.text);
    (texts == 0 || texts <= every).then(|| usize::try_from(all.saturating_mul(BEST_GROUP).saturating_add(texts)).unwrap_or(usize::MAX))
}

/// What the best groups of `step`, `all` of them on all its streams, may take
/// for the texts they have that are not long: the key, and what is the most
/// or the least of it, where they are texts. Each is there twice, and is as
/// long as the longest on the average of a page. A scan that says nothing of
/// its texts may have any.
fn short_of(step: &Arc<dyn ExecutionPlan>, all: u64, under: &[Option<Arc<ShortTexts>>]) -> usize {
    let of_step = step.schema().fields().iter().filter(|field| matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)).count() as u64;
    if of_step == 0 {
        return 0;
    }
    let said = under.iter().map(|texts| texts.as_ref().map_or((LONGEST_SHORT, u64::MAX), |texts| texts.said()));
    let (longest, bytes) = said.fold((0, 0u64), |(longest, all), (long, bytes)| (longest.max(long), all.saturating_add(bytes)));
    usize::try_from(all.saturating_mul(longest).min(bytes).saturating_mul(2 * of_step)).unwrap_or(usize::MAX)
}

/// `task` with batches of `rows` rows.
fn in_batches_of(rows: usize, task: &TaskContext) -> Arc<TaskContext> {
    let config = task.session_config().clone().with_batch_size(rows);
    let functions = (task.scalar_functions().clone(), task.higher_order_functions().clone(), task.aggregate_functions().clone(), task.window_functions().clone());
    Arc::new(TaskContext::new(task.task_id(), task.session_id(), config, functions.0, functions.1, functions.2, functions.3, task.runtime_env()))
}

/// A step that is its input in all but one thing.
macro_rules! as_its_input {
    ($step:ident, $input:ident, |$the:ident, $its:ident| $over:expr) => {
        impl DisplayAs for $step {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                write!(f, stringify!($step))
            }
        }

        impl ExecutionPlan for $step {
            fn name(&self) -> &str {
                stringify!($step)
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                self.$input.properties()
            }

            fn maintains_input_order(&self) -> Vec<bool> {
                vec![true]
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![&self.$input]
            }

            fn apply_expressions(&self, _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }

            fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
                match children.pop() {
                    Some($its) if children.is_empty() => {
                        let $the = self;
                        Ok(Arc::new($over))
                    }
                    _ => Err(DataFusionError::Internal(concat!(stringify!($step), " has one input").to_string())),
                }
            }

            fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
                self.run(partition, context)
            }
        }
    };
}

pub(crate) use as_its_input;

/// Its input, run in batches of so many rows whatever the step over it is
/// run in: see [`few_at_once`].
#[derive(Debug)]
struct BatchesOf {
    input: Arc<dyn ExecutionPlan>,
    rows: usize,
}

impl BatchesOf {
    fn over(input: Arc<dyn ExecutionPlan>, rows: usize) -> Arc<dyn ExecutionPlan> {
        Arc::new(BatchesOf { input, rows })
    }

    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, in_batches_of(self.rows, &context))
    }
}

as_its_input!(BatchesOf, input, |this, input| BatchesOf { input, rows: this.rows });

/// A scan with long rows, whose batches of more than `most` bytes give back
/// the room they have no text in before a step over it counts them.
///
/// Parquet's reader makes room for the texts of a batch before it reads
/// them, for as many bytes as are left of the page on the average. Four
/// hundred and eighty rows of 8 MB in the pages of 355,000 short ones had
/// batches without a long one take up to 700 MB each, all of it empty, and a
/// step that counts what it is given (`RepartitionExec`) was refused memory
/// that nobody held.
#[derive(Debug)]
struct Fitted {
    input: Arc<dyn ExecutionPlan>,
    most: usize,
}

impl Fitted {
    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (read, most) = (self.input.execute(partition, context)?, self.most);
        Ok(Box::pin(RecordBatchStreamAdapter::new(read.schema(), read.map(move |batch| {
            let batch = batch?;
            if batch.get_array_memory_size() <= most {
                return Ok(batch);
            }
            let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
            let (schema, mut columns, _) = batch.into_parts();
            columns.iter_mut().for_each(arrow::array::Array::shrink_to_fit);
            Ok(RecordBatch::try_new_with_options(schema, columns, &rows)?)
        }))))
    }
}

as_its_input!(Fitted, input, |this, input| Fitted { input, most: this.most });

/// A grouping that keeps its best groups alone, with what they may take
/// counted until the plan is let go of: see [`few_at_once`].
#[derive(Debug)]
struct BestGroups {
    grouping: Arc<dyn ExecutionPlan>,
    count: Arc<MemoryReservation>,
}

impl BestGroups {
    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.grouping.execute(partition, context)
    }
}

as_its_input!(BestGroups, grouping, |this, grouping| BestGroups { grouping, count: this.count.clone() });

/// Of `units` and `checked`, those that can hold a row `newest` keeps. Every
/// row of `units` is one the query's filters choose; a row of `checked` may
/// be outside the query's time range. A row group's rows all lie between its
/// two times, so once the row groups of `units` that reach past some time
/// hold enough rows, one that stops short of that time holds no row the
/// query keeps. All of them stay when any of `units` does not say its times,
/// and one of `checked` that does not say its times stays.
fn within_reach(units: Vec<Unit>, checked: Vec<Unit>, newest: Newest) -> (Vec<Unit>, Vec<Unit>) {
    let stretches: Option<Vec<(i64, i64, u64)>> = units.iter().map(|unit| unit.times.map(|(first, last)| (first, last, unit.rows))).collect();
    let Some(bound) = stretches.and_then(|stretches| newest.bound(stretches.into_iter())) else {
        return (units, checked);
    };
    let reaches = |unit: &Unit, unsaid: bool| unit.times.map_or(unsaid, |times| newest.reaches(times, bound));
    (units.into_iter().filter(|unit| reaches(unit, false)).collect(), checked.into_iter().filter(|unit| reaches(unit, true)).collect())
}

/// Of `maybe`, row groups whose chosen rows may not be ones the query's
/// filters choose, those that can hold a row `newest` keeps: going by the
/// rows of `units`, as [`within_reach`] does.
fn maybe_within_reach(units: &[Unit], maybe: Vec<Unit>, newest: Newest) -> Vec<Unit> {
    let stretches: Option<Vec<(i64, i64, u64)>> = units.iter().map(|unit| unit.times.map(|(first, last)| (first, last, unit.rows))).collect();
    let Some(bound) = stretches.and_then(|stretches| newest.bound(stretches.into_iter())) else {
        return maybe;
    };
    maybe.into_iter().filter(|unit| unit.times.is_none_or(|times| newest.reaches(times, bound))).collect()
}

/// A page of a row group's time column: which of the row group's rows it
/// holds, and the earliest and the latest of their times.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PageTimes {
    first_row: u64,
    rows: u64,
    times: (i64, i64),
}

/// The pages of the time column of one row group, and how many rows the row
/// group has.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Pages {
    pages: Vec<PageTimes>,
    group_rows: u64,
}

impl Pages {
    /// Of row group `row_group` of the file with `footer`, where the footer
    /// says where the pages of its times are and what times each holds.
    fn of(footer: &ParquetMetaData, row_group: usize) -> Option<Pages> {
        let column = footer.file_metadata().schema_descr().columns().iter().position(|column| column.path().string() == col::TIMESTAMP)?;
        let group_rows = footer.row_groups().get(row_group)?.num_rows() as u64;
        let index = footer.page_index_for_row_group(row_group);
        let places = index.page_locations(column)?;
        let ColumnIndexMetaData::INT64(times) = index.column_index(column)? else { return None };
        if times.min_values().len() != places.len() || times.max_values().len() != places.len() {
            return None;
        }
        let mut pages = Vec::with_capacity(places.len());
        for (i, place) in places.iter().enumerate() {
            let first_row = place.first_row_index as u64;
            let next = places.get(i + 1).map_or(group_rows, |next| next.first_row_index as u64);
            pages.push(PageTimes { first_row, rows: next.checked_sub(first_row)?, times: (*times.min_value(i)?, *times.max_value(i)?) });
        }
        Some(Pages { pages, group_rows })
    }

    /// The stretches of rows `access` reads, as (first row, the row after
    /// the last), in order.
    fn runs(&self, access: &RowGroupAccess) -> Vec<(u64, u64)> {
        match access {
            RowGroupAccess::Scan => vec![(0, self.group_rows)],
            RowGroupAccess::Skip => Vec::new(),
            RowGroupAccess::Selection(selection) => {
                let mut at = 0u64;
                let mut runs = Vec::new();
                for selector in selection.iter() {
                    let to = at + selector.row_count as u64;
                    if !selector.skip && to > at {
                        runs.push((at, to));
                    }
                    at = to;
                }
                runs
            }
        }
    }

    /// How many of the rows `access` reads lie in each page.
    fn chosen(&self, access: &RowGroupAccess) -> Vec<u64> {
        let mut chosen = vec![0u64; self.pages.len()];
        let mut page = 0usize;
        for (from, to) in self.runs(access) {
            // The pages are in the order of their rows, as the runs are.
            while page < self.pages.len() && self.pages[page].first_row + self.pages[page].rows <= from {
                page += 1;
            }
            let mut at = page;
            while at < self.pages.len() && self.pages[at].first_row < to {
                let (first, end) = (self.pages[at].first_row, self.pages[at].first_row + self.pages[at].rows);
                chosen[at] += to.min(end).saturating_sub(from.max(first));
                at += 1;
            }
        }
        chosen
    }

    /// `access` cut down to the rows in the pages `kept` names.
    fn within(&self, access: &RowGroupAccess, kept: &[bool]) -> RowGroupAccess {
        let mut selectors: Vec<RowSelector> = Vec::new();
        let mut covered = 0u64;
        let mut page = 0usize;
        for (from, to) in self.runs(access) {
            while page < self.pages.len() && self.pages[page].first_row + self.pages[page].rows <= from {
                page += 1;
            }
            let mut at = page;
            while at < self.pages.len() && self.pages[at].first_row < to {
                let (first, end) = (self.pages[at].first_row, self.pages[at].first_row + self.pages[at].rows);
                let (start, stop) = (from.max(first), to.min(end));
                if kept[at] && stop > start {
                    if start > covered {
                        selectors.push(RowSelector::skip((start - covered) as usize));
                    }
                    selectors.push(RowSelector::select((stop - start) as usize));
                    covered = stop;
                }
                at += 1;
            }
        }
        if covered < self.group_rows {
            selectors.push(RowSelector::skip((self.group_rows - covered) as usize));
        }
        RowGroupAccess::Selection(RowSelection::from(selectors))
    }
}

/// The time the pages of `units` give a query that keeps the rows `newest`
/// says: every row `units` read is one the query's filters choose, so a
/// page holds that many rows at or past its earliest time, and, when all of
/// its rows are read, one row at its latest. A row group whose pages are
/// not known counts as one stretch of its times. `None` when a row group
/// says no times at all, or there are not that many rows.
fn page_bound(units: &[(Unit, Option<Pages>)], newest: Newest) -> Option<i64> {
    let mut stretches: Vec<(i64, i64, u64)> = Vec::new();
    for (unit, pages) in units {
        match pages {
            Some(pages) => {
                for (page, chosen) in pages.pages.iter().zip(pages.chosen(&unit.access)) {
                    let (first, last) = page.times;
                    if chosen == page.rows && chosen > 0 {
                        // The row with the page's latest time, or its earliest, is read.
                        let end = if newest.latest { last } else { first };
                        stretches.push((end, end, 1));
                        stretches.push((first, last, chosen - 1));
                    } else if chosen > 0 {
                        stretches.push((first, last, chosen));
                    }
                }
            }
            None => {
                let (first, last) = unit.times?;
                stretches.push((first, last, unit.rows));
            }
        }
    }
    newest.bound(stretches.into_iter())
}

/// Whether `unit` can hold a row at or past `bound` on the side `newest`
/// keeps, by the times of the pages its rows are read of, or by its own
/// where its pages are not known: whether [`pages_within_reach`] keeps it.
fn goes_as_far(unit: &Unit, pages: Option<&Pages>, newest: Newest, bound: i64) -> bool {
    match pages.filter(|_| !matches!(unit.access, RowGroupAccess::Skip)) {
        Some(pages) => pages.pages.iter().zip(pages.chosen(&unit.access)).any(|(page, chosen)| chosen > 0 && newest.reaches(page.times, bound)),
        None => unit.times.is_none_or(|times| newest.reaches(times, bound)),
    }
}

/// The times `batches` give of the `rows` rows read of one row group, its
/// time column alone, taken in by `kept` in the order they come: those on
/// the side `newest` keeps of `floor`, or all of them where there is none,
/// each at its place among the rows read. Every row is to have a time, and
/// the rows are to be as many as were chosen of the row group: batches
/// that say otherwise give no bound to find rows by, and fail what they
/// are read for.
async fn read_times(mut batches: SendableRecordBatchStream, rows: u64, newest: Newest, floor: Option<i64>, mut kept: Counted) -> Result<Counted> {
    let mut place = 0u64;
    while let Some(batch) = batches.next().await {
        let batch = batch?;
        let read = arrow::compute::cast(batch.column(0), &DataType::Int64)?;
        let times = read.as_primitive_opt::<Int64Type>().filter(|_| read.null_count() == 0).ok_or_else(|| DataFusionError::Internal(format!("a column of {} where times were read, or rows of no time", batch.column(0).data_type())))?;
        for &time in times.values() {
            if floor.is_none_or(|floor| newest.reaches((time, time), floor)) {
                kept.read(place, time);
            }
            place += 1;
        }
    }
    if place != rows {
        return Err(DataFusionError::Internal(format!("the times of {place} rows were read of a row group {rows} rows were chosen of")));
    }
    Ok(kept.done())
}

/// Of the rows at `bound` that `read` holds, only as many as the sort
/// still wants beyond the rows past it: under a sort by the table's time
/// they are ties. Those of row groups that hold a row past the bound are
/// kept first, then those of the others, in the order of `read` and in
/// each row group the order of its rows. Every row held is at `bound` or
/// past it.
fn ties_wanted(read: &mut [(Unit, Counted)], newest: Newest, bound: i64) {
    let past: u64 = read.iter().map(|(_, kept)| kept.rows().iter().filter(|&&(_, time)| time != bound).count() as u64).sum();
    let mut wanted = newest.rows.saturating_sub(past);
    for with_a_row_past in [true, false] {
        for (_, kept) in read.iter_mut() {
            if kept.rows().iter().any(|&(_, time)| time != bound) != with_a_row_past {
                continue;
            }
            kept.retain(|&(_, time)| {
                if time != bound {
                    return true;
                }
                let keep = wanted > 0;
                wanted -= u64::from(keep);
                keep
            });
        }
    }
}

/// Bytes of times planning holds of the row groups of one round after the
/// first while they are read, at the most where the round is of more than
/// one row group: see [`a_round_of`].
const HELD_A_ROUND: usize = 32 << 20;

/// Bytes planning holds of one row whose time it read: its place among
/// the rows read of its row group, and its time.
const HELD_A_ROW: usize = 16;

/// Bytes planning may hold of a row group of `rows` chosen rows while
/// their times are read, for a sort that keeps `kept` rows: twice the rows
/// kept and no fewer than 64 ([`Counted`]), and no more than the row
/// group has.
fn held_reading(rows: u64, kept: u64) -> usize {
    usize::try_from(rows.min(kept.saturating_mul(2).max(64))).unwrap_or(usize::MAX).saturating_mul(HELD_A_ROW)
}

/// How many row groups are read for their times in one round after the
/// first, for a sort that keeps `rows` rows and a scan of `streams`
/// streams: no more than the streams, and no more than may hold
/// [`HELD_A_ROUND`] between them while they are read, each what
/// [`held_reading`] says of a row group of any number of rows. Up to
/// 8,192 rows kept that is the streams, 128 of them; a hundred thousand
/// are ten row groups a round. And one at the least: a sort that keeps
/// more than 524,288 rows has its row groups read one a round, and
/// planning then holds of each what [`held_reading`] says of it. That is
/// more than [`HELD_A_ROUND`] only where the sort keeps more than
/// 1,048,576 rows and the row group has more than 2,097,152 chosen: 16
/// bytes for each of those at the most.
fn a_round_of(streams: usize, rows: u64) -> usize {
    let each = held_reading(u64::MAX, rows).max(1);
    streams.max(1).min((HELD_A_ROUND / each).max(1))
}

/// Of `units`, what can hold a row at or past `bound` on the side `newest`
/// keeps: the rows of the pages whose times reach it. A row group whose
/// pages are not known stays as it is when its times reach, or are not
/// known either.
fn pages_within_reach(units: Vec<(Unit, Option<Pages>)>, newest: Newest, bound: i64) -> Vec<Unit> {
    let mut out = Vec::with_capacity(units.len());
    for (mut unit, pages) in units {
        let Some(pages) = pages.filter(|_| !matches!(unit.access, RowGroupAccess::Skip)) else {
            if unit.times.is_none_or(|times| newest.reaches(times, bound)) {
                out.push(unit);
            }
            continue;
        };
        let chosen = pages.chosen(&unit.access);
        let kept: Vec<bool> = pages.pages.iter().zip(&chosen).map(|(page, &chosen)| chosen > 0 && newest.reaches(page.times, bound)).collect();
        let rows: u64 = chosen.iter().zip(&kept).filter(|(_, kept)| **kept).map(|(chosen, _)| chosen).sum();
        if rows == 0 {
            continue;
        }
        if rows < chosen.iter().sum::<u64>() {
            unit.access = pages.within(&unit.access, &kept);
            unit.rows = rows;
        }
        out.push(unit);
    }
    out
}

/// Of the row groups still unread when a round gave `bound`: those read
/// for their times in their turn, and those the scan is given unread.
///
/// Read in their turn are the ones that go past the bound, in the order
/// they are given, each cut to the pages whose rows are read: under a sort
/// that tells rows at the bound `apart` the pages that reach it, and where
/// they are ties the pages that go past it, since a row at the bound is
/// not kept of a row group read after the first ([`read_times`]). The
/// others go no further than the bound. Where the sort tells rows at the
/// bound apart they are handed back, and what reaches the last bound of
/// them is the scan's, unread ([`LogsTable::found_by_reading`]); where
/// rows at the bound are ties none is wanted of them. At the end of what
/// a time can be, the latest there is under a sort that keeps the latest
/// and the earliest under one that keeps the earliest, no time is past
/// the bound and nothing goes past it.
fn past_the_bound(unread: Vec<(Unit, Option<Pages>)>, newest: Newest, bound: i64, apart: bool) -> (Vec<Unit>, Vec<Unit>) {
    let (further, no_further): (Vec<_>, Vec<_>) = match newest.past(bound) {
        Some(past) => unread.into_iter().partition(|(unit, pages)| goes_as_far(unit, pages.as_ref(), newest, past)),
        None => (Vec::new(), unread),
    };
    let reach = if apart { Some(bound) } else { newest.past(bound) };
    let read = reach.map_or_else(Vec::new, |reach| pages_within_reach(further, newest, reach));
    (read, if apart { no_further.into_iter().map(|(unit, _)| unit).collect() } else { Vec::new() })
}

/// Of row groups that are another scan's of the question, those a time
/// range ends within and those a file's keys name, what can still hold a
/// row the sort keeps when `bound` was read of the rows found: as many
/// rows as are kept are in hand at the bound or past it. Where the sort
/// tells rows at the bound `apart`, what reaches it; where they are ties,
/// only what goes past it, which at the end of what a time can be is
/// nothing.
fn beside_the_bound(units: Vec<(Unit, Option<Pages>)>, newest: Newest, bound: i64, apart: bool) -> Vec<Unit> {
    match if apart { Some(bound) } else { newest.past(bound) } {
        Some(reach) => pages_within_reach(units, newest, reach),
        None => Vec::new(),
    }
}

/// The row groups to read, each with where it lies in a time range, and how many
/// that hold chosen rows lie outside it ([`LogsTable::placed_units`]).
type Placed = (Vec<(Place, Unit)>, u64);

/// Files that one task goes through ([`LogsTable::placed_units`]).
enum Lot {
    Held(Vec<(File, Option<Bitmap>, Footer)>),
    /// Its footer is to be read first.
    Unread(File, Option<Bitmap>),
}

/// How many row groups' worth of files is a lot, some hundred microseconds; and
/// how many files' footers are looked up at a time, with nobody else at them.
const A_LOT: usize = 256;
const LOOKED_UP_AT_ONCE: usize = 256;

/// The row groups of `file` to read, by what its `footer` says of them.
fn units_in(file: File, chosen: Option<Bitmap>, footer: Footer, placing: Option<(TimeRange, i64, bool)>, of: Option<&crate::shared::Part>) -> anyhow::Result<Placed> {
    let sizes: Vec<u64> = footer.row_groups().iter().map(|group| group.num_rows() as u64).collect();
    // The row groups that are the part's, each by the row it begins at: told
    // only where the scan is of a part.
    let held: Option<Vec<bool>> = of.map(|part| {
        let mut at = 0u64;
        sizes
            .iter()
            .map(|rows| {
                let held = part.holds(&file.key, file.size, file.rows, at);
                at += rows;
                held
            })
            .collect()
    });
    let times = times_said(&footer);
    let places: Vec<Place> = times.iter().map(|times| times.zip(placing).map_or(Place::Cut, |(times, (range, unit_ns, _))| range.place(times, unit_ns))).collect();
    let counted: Vec<bool> = places.iter().map(|place| *place == Place::Outside || (*place == Place::Inside && placing.is_some_and(|(_, _, count_only)| count_only))).collect();
    let accesses = row_group_accesses(&sizes, chosen.as_ref(), &counted).with_context(|| format!("choose the rows of {}", file.key))?;
    let file = Arc::new(file);
    let mut outside = 0u64;
    let mut units: Vec<(Place, Unit)> = Vec::new();
    let begin: Vec<u64> = sizes.iter().scan(0u64, |next, rows| Some(std::mem::replace(next, *next + rows))).collect();
    for (row_group, (access, rows)) in accesses.into_iter().enumerate().filter(|(row_group, (_, rows))| *rows > 0 && held.as_ref().is_none_or(|held| held[*row_group])) {
        match places[row_group] {
            Place::Outside => outside += 1,
            place => units.push((place, Unit { file: file.clone(), row_group, begins: begin[row_group], access, rows, times: times[row_group], footer: Some(footer.clone()) })),
        }
    }
    Ok((units, outside))
}

/// What to read of each row group of a file whose row groups hold `sizes`
/// rows, and how many rows that is: all of it, or the rows `chosen` holds.
/// A row group `counted` names is not going to be read: how many rows
/// `chosen` holds of it is said and which they are is not, the access a
/// skip, since walking the rows of a row group is most of this work.
fn row_group_accesses(sizes: &[u64], chosen: Option<&Bitmap>, counted: &[bool]) -> anyhow::Result<Vec<(RowGroupAccess, u64)>> {
    let Some(chosen) = chosen else {
        return Ok(sizes.iter().map(|&rows| (RowGroupAccess::Scan, rows)).collect());
    };
    let total: u64 = sizes.iter().sum();
    anyhow::ensure!(u64::from(chosen.rows()) == total, "its index covers {} rows and its footer {}", chosen.rows(), total);
    let mut out: Vec<(RowGroupAccess, u64)> = Vec::with_capacity(sizes.len());
    let mut from = 0u32;
    for (row_group, &size) in sizes.iter().enumerate() {
        let to = from + size as u32;
        let taken = chosen.count_in(from, to);
        let access = match taken {
            0 => RowGroupAccess::Skip,
            _ if counted.get(row_group).copied().unwrap_or(false) => RowGroupAccess::Skip,
            n if n == size => RowGroupAccess::Scan,
            _ => {
                let mut selectors: Vec<RowSelector> = Vec::new();
                chosen.runs_in(from, to, |selected, len| selectors.push(if selected { RowSelector::select(len as usize) } else { RowSelector::skip(len as usize) }));
                RowGroupAccess::Selection(RowSelection::from(selectors))
            }
        };
        out.push((access, taken));
        from = to;
    }
    Ok(out)
}

/// The first of `units` that together read `limit` rows, the last of them
/// cut down to the rows still wanted. For a scan that may return any `limit`
/// of its rows.
fn first_rows(units: Vec<Unit>, limit: u64) -> Vec<Unit> {
    let mut out = Vec::new();
    let mut wanted = limit;
    for mut unit in units {
        if wanted == 0 {
            break;
        }
        if unit.rows > wanted {
            let whole: Vec<RowSelector> = match &unit.access {
                RowGroupAccess::Selection(selection) => selection.iter().copied().collect(),
                _ => vec![RowSelector::select(unit.rows as usize)],
            };
            let size: usize = whole.iter().map(|selector| selector.row_count).sum();
            let mut selectors = Vec::new();
            let (mut covered, mut still) = (0usize, wanted as usize);
            for selector in whole {
                if still == 0 {
                    break;
                }
                let n = if selector.skip { selector.row_count } else { selector.row_count.min(still) };
                selectors.push(if selector.skip { RowSelector::skip(n) } else { RowSelector::select(n) });
                covered += n;
                if !selector.skip {
                    still -= n;
                }
            }
            if covered < size {
                selectors.push(RowSelector::skip(size - covered));
            }
            unit.access = RowGroupAccess::Selection(RowSelection::from(selectors));
            unit.rows = wanted;
        }
        wanted -= unit.rows;
        out.push(unit);
    }
    out
}

/// A range of the time column, in nanoseconds, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TimeRange {
    lo: i64,
    hi: i64,
}

impl TimeRange {
    const ALL: TimeRange = TimeRange { lo: i64::MIN, hi: i64::MAX };

    fn and(self, other: TimeRange) -> TimeRange {
        TimeRange { lo: self.lo.max(other.lo), hi: self.hi.min(other.hi) }
    }

    fn overlaps(&self, file: &File) -> bool {
        file.max_ts_ns >= self.lo && file.min_ts_ns <= self.hi
    }

    fn holds(&self, file: &File) -> bool {
        file.min_ts_ns >= self.lo && file.max_ts_ns <= self.hi
    }

    /// The bytes of `file` that lie in the range, if each of its
    /// nanoseconds had as many: all of a file it holds, none of one it
    /// leaves out. The list says no more of a file's rows than the first
    /// and the last time among them.
    fn bytes_of(&self, file: &File) -> u64 {
        let nanoseconds = |from: i64, to: i64| (i128::from(to) - i128::from(from) + 1).max(0);
        let within = nanoseconds(self.lo.max(file.min_ts_ns), self.hi.min(file.max_ts_ns));
        // A file's last time is not before its first, so it has one at least.
        (i128::from(file.size) * within / nanoseconds(file.min_ts_ns, file.max_ts_ns).max(1)) as u64
    }

    /// Where the times from `first` to `last`, both included and each
    /// `unit_ns` nanoseconds to the unit, lie. A row at a time may be
    /// anywhere in that time's unit, so the rows at `last` reach to the
    /// end of its unit: a range that ends within that unit ends within
    /// the stretch, and one that begins within it does not leave the
    /// stretch outside. For a range that begins and ends where units do,
    /// which is every range a comparison of the time column gives, this
    /// says what the beginnings of the two units say.
    fn place(&self, (first, last): (i64, i64), unit_ns: i64) -> Place {
        let (first, last) = (first.saturating_mul(unit_ns), last.saturating_mul(unit_ns).saturating_add(unit_ns.saturating_sub(1)));
        if last < self.lo || first > self.hi {
            Place::Outside
        } else if first >= self.lo && last <= self.hi {
            Place::Inside
        } else {
            Place::Cut
        }
    }
}

/// Where a stretch of time lies in a [`TimeRange`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// All of it in the range.
    Inside,
    /// None of it.
    Outside,
    /// The range ends within it.
    Cut,
}

/// How one filter is handled.
#[derive(Debug, Clone, PartialEq)]
enum Class {
    /// Asked of the index: text questions, and comparisons with the values
    /// it holds. `exact` when its answer is the filter's.
    Text { node: Node, exact: bool },
    Time(TimeRange),
    /// The column the table's files list their rows by is one of these
    /// values: each file's keys say which rows may hold one, and what is
    /// read of those rows says which do.
    Key(Vec<Vec<u8>>),
    /// A comparison the Parquet reader can skip with.
    Column,
    Other,
}

fn as_column(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column(column) => Some(column.name.as_str()),
        _ => None,
    }
}

fn as_literal(expr: &Expr) -> Option<&ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value),
        _ => None,
    }
}

/// The column an expression is, as it stands or cast to another type of
/// bytes: a column of sixteen bytes is compared with a constant of any
/// number of them through such a cast.
fn as_bytes_column(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) if matches!(field.data_type(), DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)) => as_column(expr),
        other => as_column(other),
    }
}

/// The bytes a constant is.
fn literal_bytes(expr: &Expr) -> Option<Vec<u8>> {
    match as_literal(expr)? {
        ScalarValue::Binary(Some(bytes)) | ScalarValue::LargeBinary(Some(bytes)) | ScalarValue::BinaryView(Some(bytes)) | ScalarValue::FixedSizeBinary(_, Some(bytes)) => Some(bytes.clone()),
        _ => None,
    }
}

/// The values `expr` says the column a table's files list their rows by is
/// one of: the column equal to a constant, or in a list of them.
fn key_values(expr: &Expr, indexed: Indexed) -> Option<Vec<Vec<u8>>> {
    let key = indexed.key?;
    let is_key = |expr: &Expr| as_bytes_column(expr) == Some(key);
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) if is_key(left) => Some(vec![literal_bytes(right)?]),
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) if is_key(right) => Some(vec![literal_bytes(left)?]),
        Expr::InList(InList { expr, list, negated: false }) if !list.is_empty() && is_key(expr) => list.iter().map(literal_bytes).collect(),
        _ => None,
    }
}

/// What the keys chose of each file, of what its index chose: a file with
/// keys is read for the rows both chose.
fn by_key(files: Vec<(File, Option<Matched>)>, keyed: &HashMap<Path, Bitmap>) -> Vec<(File, Option<Matched>)> {
    files
        .into_iter()
        .map(|(file, matched)| match keyed.get(&file.key) {
            Some(rows) => {
                let mut rows = rows.clone();
                match &matched {
                    Some(Matched::Rows(chosen)) => rows.and(chosen),
                    Some(Matched::Count(0)) => rows = Bitmap::empty(rows.rows()),
                    _ => {}
                }
                (file, Some(Matched::Rows(rows)))
            }
            None => (file, matched),
        })
        .collect()
}

/// The question a comparison of `column` with `value` is, for an index that
/// holds the values of the columns `indexed` says. A value too long to be a
/// term is not one the index can be asked for.
fn value_node(column: &Expr, value: &Expr, indexed: Indexed) -> Option<Node> {
    let (column, value) = (as_column(column)?, literal_string(as_literal(value)?)?);
    (indexed.field(column) && value.len() <= FIELD_VALUE_MAX).then(|| Node::Value { column: column.to_string(), value: value.to_string() })
}

/// The columns a table of `shape` is read with: the table's, with the maps
/// of typed values ([`siglake::batch::TYPED_ENDINGS`]) allowed to be
/// missing. A table made before attribute values kept their types has
/// none, and a row of it holds nothing in them.
pub fn read_schema(shape: Shape) -> SchemaRef {
    let schema = shape.schema();
    let fields: Vec<Arc<arrow::datatypes::Field>> = schema
        .fields()
        .iter()
        .map(|field| match siglake::batch::typed_base(field.name()) {
            Some(_) => Arc::new(field.as_ref().clone().with_nullable(true)),
            None => field.clone(),
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// The question a comparison of an entry of a map with `value` is, for an
/// index that finds the rows of the map's attributes: `map['key'] = 'value'`,
/// which is the function `get_field` of the map and the key. Of a map of
/// typed values the constant is a number or a boolean, and the index lists
/// its rows under its text: `span_attributes_int['http.status'] = 500`.
///
/// And of the function that reads a key whichever type it was sent as
/// ([`ATTRIBUTE`]): the rows that hold the text, and those that hold the
/// number or the boolean the text is. A row may hold a key under two
/// types, of which the function reads one, so what the index says of it
/// is checked row by row: see [`reads_any_type`].
fn attribute_node(entry: &Expr, value: &Expr, indexed: Indexed) -> Option<Node> {
    let Expr::ScalarFunction(call) = entry else { return None };
    let attribute = |map: &str, key: &str, value: String| Node::Attribute { map: map.to_string(), key: key.to_string(), value };
    let value = as_literal(value)?;
    match (call.func.name(), call.args.as_slice()) {
        ("get_field", [map, key]) => {
            let (map, key) = (as_column(map)?, literal_string(as_literal(key)?)?);
            if !indexed.attribute(map) || !attribute_key(key.as_bytes()) {
                return None;
            }
            let [ints, doubles, bools] = siglake::batch::TYPED_ENDINGS;
            let text = match siglake::batch::typed_base(map).map(|base| &map[base.len()..]) {
                None => literal_string(value)?.to_string(),
                Some(ending) if ending == ints => int_text(literal_int(value)?),
                // What is no number is told from itself by more than its
                // text, so the rows are read for it. A zero is one number
                // with two texts, and is asked for under both.
                Some(ending) if ending == doubles => match value {
                    ScalarValue::Float64(Some(number)) if *number == 0.0 => return Some(Node::Or([0.0, -0.0].map(|zero| attribute(map, key, double_text(zero))).into())),
                    ScalarValue::Float64(Some(number)) if !number.is_nan() => double_text(*number),
                    _ => return None,
                },
                Some(ending) if ending == bools => match value {
                    ScalarValue::Boolean(Some(truth)) => bool_text(*truth).to_string(),
                    _ => return None,
                },
                Some(_) => return None,
            };
            Some(attribute(map, key, text))
        }
        (ATTRIBUTE, [map, .., key]) => {
            let (map, key, text) = (as_column(map)?, literal_string(as_literal(key)?)?, literal_string(value)?);
            if !indexed.attribute(map) || !attribute_key(key.as_bytes()) || siglake::batch::typed_base(map).is_some() {
                return None;
            }
            let [ints, doubles, bools] = siglake::batch::typed_names(map);
            let mut any = vec![attribute(map, key, text.to_string())];
            if text.parse::<i64>().is_ok_and(|number| int_text(number) == text) {
                any.push(attribute(&ints, key, text.to_string()));
            }
            if text.parse::<f64>().is_ok_and(|number| double_text(number) == text) {
                any.push(attribute(&doubles, key, text.to_string()));
            }
            if text == bool_text(true) || text == bool_text(false) {
                any.push(attribute(&bools, key, text.to_string()));
            }
            Some(Node::Or(any))
        }
        _ => None,
    }
}

/// The whole number a constant is.
fn literal_int(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::Int8(Some(n)) => Some(i64::from(*n)),
        ScalarValue::Int16(Some(n)) => Some(i64::from(*n)),
        ScalarValue::Int32(Some(n)) => Some(i64::from(*n)),
        ScalarValue::Int64(Some(n)) => Some(*n),
        ScalarValue::UInt8(Some(n)) => Some(i64::from(*n)),
        ScalarValue::UInt16(Some(n)) => Some(i64::from(*n)),
        ScalarValue::UInt32(Some(n)) => Some(i64::from(*n)),
        ScalarValue::UInt64(Some(n)) => i64::try_from(*n).ok(),
        _ => None,
    }
}

/// Whether a filter reads an attribute whichever type it was sent as
/// ([`ATTRIBUTE`]). The rows an index lists for such a filter hold the
/// value under one type or another, and a row that holds the key under two
/// is read as one of them: so the filter is checked against the rows.
fn reads_any_type(expr: &Expr) -> bool {
    use datafusion::common::tree_node::TreeNode;
    expr.exists(|inner| Ok(matches!(inner, Expr::ScalarFunction(call) if call.func.name() == ATTRIBUTE))).unwrap_or(true)
}

/// The question a comparison of the severity number with a constant is, for
/// an index that lists its rows by severity number: the rows of the numbers
/// that compare so. None for a constant the index cannot answer exactly, see
/// [`severity_values`]; the comparison is then checked row by row.
fn severity_node(left: &Expr, op: Operator, right: &Expr, indexed: Indexed) -> Option<Node> {
    if !indexed.severity {
        return None;
    }
    // column <op> constant, either way round.
    let (op, value) = match (as_column(left), as_literal(right), as_literal(left), as_column(right)) {
        (Some(col::SEVERITY_NUMBER), Some(value), _, _) => (op, value),
        (_, _, Some(value), Some(col::SEVERITY_NUMBER)) => (op.swap()?, value),
        _ => return None,
    };
    let number = match value {
        ScalarValue::Int8(Some(n)) => i64::from(*n),
        ScalarValue::Int16(Some(n)) => i64::from(*n),
        ScalarValue::Int32(Some(n)) => i64::from(*n),
        ScalarValue::Int64(Some(n)) => *n,
        ScalarValue::UInt8(Some(n)) => i64::from(*n),
        ScalarValue::UInt16(Some(n)) => i64::from(*n),
        ScalarValue::UInt32(Some(n)) => i64::from(*n),
        _ => return None,
    };
    let (compare, not) = match op {
        Operator::Eq => (Compare::Eq, false),
        Operator::NotEq => (Compare::Eq, true),
        Operator::Lt => (Compare::Lt, false),
        Operator::LtEq => (Compare::LtEq, false),
        Operator::Gt => (Compare::Gt, false),
        Operator::GtEq => (Compare::GtEq, false),
        _ => return None,
    };
    let any = Node::Or(severity_values(compare, number)?.into_iter().map(|value| Node::Value { column: SEVERITY_FIELD.to_string(), value }).collect());
    Some(if not { Node::Not(Box::new(any)) } else { any })
}

/// The question a filter asks of the index, when it is made only of text
/// search functions over the body and of comparisons of columns whose values
/// the index holds, joined by and, or, not.
fn text_node(expr: &Expr, indexed: Indexed) -> Option<Node> {
    if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr {
        if let Some(node) = severity_node(left, *op, right, indexed) {
            return Some(node);
        }
    }
    // An entry of a map of booleans standing by itself is the rows where it
    // is true, and under a NOT those where it is false: which is what is
    // left of `map['key'] = true` and `= false` once they are simplified.
    // A row without the entry is neither.
    let truth = |entry: &Expr, value: bool| attribute_node(entry, &datafusion::logical_expr::lit(value), indexed);
    match expr {
        Expr::ScalarFunction(_) => {
            if let Some(node) = truth(expr, true) {
                return Some(node);
            }
        }
        Expr::Not(inner) => {
            if let Some(node) = truth(inner, false) {
                return Some(node);
            }
        }
        _ => {}
    }
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op: op @ (Operator::Eq | Operator::NotEq), right }) => {
            // An entry of a map = value. A row without the entry is neither
            // equal nor unequal, so only the rows that are equal are asked for.
            if let Some(node) = attribute_node(left, right, indexed).or_else(|| attribute_node(right, left, indexed)).filter(|_| *op == Operator::Eq) {
                return Some(node);
            }
            // column = value, either way round. No row is without a value.
            let node = value_node(left, right, indexed).or_else(|| value_node(right, left, indexed))?;
            Some(if *op == Operator::Eq { node } else { Node::Not(Box::new(node)) })
        }
        Expr::InList(InList { expr, list, negated }) if !list.is_empty() => {
            if let Some(any) = list.iter().map(|value| attribute_node(expr, value, indexed)).collect::<Option<Vec<Node>>>().filter(|_| !*negated) {
                return Some(Node::Or(any));
            }
            let any = Node::Or(list.iter().map(|value| value_node(expr, value, indexed)).collect::<Option<Vec<Node>>>()?);
            Some(if *negated { Node::Not(Box::new(any)) } else { any })
        }
        Expr::ScalarFunction(call) if FUNCTIONS.contains(&call.func.name()) => {
            let [column, argument] = call.args.as_slice() else { return None };
            if as_column(column)? != indexed.text {
                return None;
            }
            Text::parse(call.func.name(), literal_string(as_literal(argument)?)?).ok().map(Node::Leaf)
        }
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::And, right }) => Some(Node::And(vec![text_node(left, indexed)?, text_node(right, indexed)?])),
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => Some(Node::Or(vec![text_node(left, indexed)?, text_node(right, indexed)?])),
        // The rows an index lists under an attribute's term are not all
        // that hold it, so the rest are not the rows without it.
        Expr::Not(inner) => Some(Node::Not(Box::new(text_node(inner, indexed).filter(|node| !node.has_attributes())?))),
        _ => None,
    }
}

/// The question to ask an index holding `indexed` for `node`: one whose
/// answer holds every row that matches `node`, and whether it holds only
/// those.
fn index_question(node: &Node, indexed: Indexed) -> (Node, bool) {
    match node {
        Node::True => (Node::True, true),
        // Asked only of an index that holds the column's values.
        Node::Value { .. } | Node::Between { .. } => (node.clone(), true),
        // Exact with the rows the files' keys add, which the scan reads and
        // checks itself.
        Node::Attribute { .. } => (node.clone(), true),
        Node::Leaf(text) if text.indexed(indexed) => (node.clone(), true),
        // A phrase's rows hold each of its words; the index knows the longer ones.
        Node::Leaf(Text::Phrase(words)) => {
            let long: Vec<String> = words.iter().filter(|w| w.len() >= indexed.min_word).cloned().collect();
            (if long.is_empty() { Node::True } else { Node::Leaf(Text::All(long)) }, false)
        }
        Node::Leaf(Text::All(words)) => {
            let long: Vec<String> = words.iter().filter(|w| w.len() >= indexed.min_word).cloned().collect();
            (if long.is_empty() { Node::True } else { Node::Leaf(Text::All(long)) }, false)
        }
        Node::Leaf(_) => (Node::True, false),
        Node::And(children) => {
            let (nodes, exact): (Vec<Node>, Vec<bool>) = children.iter().map(|child| index_question(child, indexed)).unzip();
            (Node::And(nodes), exact.into_iter().all(|e| e))
        }
        Node::Or(children) => {
            let (nodes, exact): (Vec<Node>, Vec<bool>) = children.iter().map(|child| index_question(child, indexed)).unzip();
            (Node::Or(nodes), exact.into_iter().all(|e| e))
        }
        // The rows outside a wider answer are too few: only an exact answer
        // can be turned around.
        Node::Not(child) => match index_question(child, indexed) {
            (question, true) => (Node::Not(Box::new(question)), true),
            _ => (Node::True, false),
        },
    }
}

/// What a comparison of `timestamp_ns` with a number says of `timestamp`.
/// A row's `timestamp` is its `timestamp_ns` cut to the microsecond, so
/// every row the comparison chooses passes a comparison of `timestamp`
/// with that microsecond. That comparison, and whether it chooses those
/// rows and no others: the number is where a microsecond begins or ends.
/// None for anything else, and where `timestamp` is not in microseconds.
fn of_nanoseconds(expr: &Expr, schema: &Schema) -> Option<(Expr, bool)> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else { return None };
    let (column, op, value) = match (left.as_ref(), as_literal(right), as_literal(left), right.as_ref()) {
        (Expr::Column(column), Some(value), _, _) => (column, *op, value),
        (_, _, Some(value), Expr::Column(column)) => (column, op.swap()?, value),
        _ => return None,
    };
    if column.name != col::TIMESTAMP_NS {
        return None;
    }
    let ScalarValue::Int64(Some(ns)) = value else { return None };
    let DataType::Timestamp(TimeUnit::Microsecond, zone) = schema.field_with_name(col::TIMESTAMP).ok()?.data_type() else { return None };
    // As a comparison that takes in its end: at or after, at or before.
    let (op, end, exact) = match op {
        Operator::GtEq => (Operator::GtEq, *ns, ns.rem_euclid(1000) == 0),
        Operator::Gt => (Operator::GtEq, ns.checked_add(1)?, ns.rem_euclid(1000) == 999),
        Operator::LtEq => (Operator::LtEq, *ns, ns.rem_euclid(1000) == 999),
        Operator::Lt => (Operator::LtEq, ns.checked_sub(1)?, ns.rem_euclid(1000) == 0),
        Operator::Eq => (Operator::Eq, *ns, false),
        _ => return None,
    };
    let mut time = column.clone();
    time.name = col::TIMESTAMP.to_string();
    let at = datafusion::logical_expr::lit(ScalarValue::TimestampMicrosecond(Some(end.div_euclid(1000)), zone.clone()));
    Some((Expr::BinaryExpr(BinaryExpr::new(Box::new(Expr::Column(time)), op, Box::new(at))), exact))
}

/// The times a bound of `timestamp_ns` holds for, to the nanosecond: the
/// column before a number or after it, with the number or without, either
/// way round. None for anything else, a certain time among them, and where
/// `timestamp` is not in microseconds, as for [`of_nanoseconds`].
///
/// A scan does not answer such a bound exactly where the number is inside
/// a microsecond, since the rows it reads for their times are asked the
/// microsecond ([`time_filter`]). It still knows, of every file and row
/// group, whether all of its rows are within the bound, none of them, or
/// some: the files' times are in nanoseconds, and a row group's last
/// microsecond is counted to its end ([`TimeRange::place`]).
fn bound_in_nanoseconds(expr: &Expr, schema: &Schema) -> Option<TimeRange> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else { return None };
    let (column, op, value) = match (left.as_ref(), as_literal(right), as_literal(left), right.as_ref()) {
        (Expr::Column(column), Some(value), _, _) => (column, *op, value),
        (_, _, Some(value), Expr::Column(column)) => (column, op.swap()?, value),
        _ => return None,
    };
    if column.name != col::TIMESTAMP_NS {
        return None;
    }
    let ScalarValue::Int64(Some(ns)) = value else { return None };
    let DataType::Timestamp(TimeUnit::Microsecond, _) = schema.field_with_name(col::TIMESTAMP).ok()?.data_type() else { return None };
    match op {
        Operator::GtEq => Some(TimeRange { lo: *ns, ..TimeRange::ALL }),
        Operator::Gt => Some(TimeRange { lo: ns.checked_add(1)?, ..TimeRange::ALL }),
        Operator::LtEq => Some(TimeRange { hi: *ns, ..TimeRange::ALL }),
        Operator::Lt => Some(TimeRange { hi: ns.checked_sub(1)?, ..TimeRange::ALL }),
        _ => None,
    }
}

/// A filter on the time as the scan checks it row by row, which reads
/// `timestamp`: the filter itself, or what one on `timestamp_ns` says of
/// `timestamp`.
fn time_filter(filter: &Expr, schema: &Schema) -> Expr {
    of_nanoseconds(filter, schema).map_or_else(|| filter.clone(), |(time, _)| time)
}

fn classify(expr: &Expr, schema: &Schema, indexed: Indexed) -> Class {
    if let Some(values) = key_values(expr, indexed) {
        return Class::Key(values);
    }
    // A comparison of `timestamp_ns` that one of `timestamp` says exactly
    // is that one.
    if let Some((time, true)) = of_nanoseconds(expr, schema) {
        return classify(&time, schema, indexed);
    }
    if let Some(node) = text_node(expr, indexed) {
        let (question, exact) = index_question(&node, indexed);
        let exact = exact && !reads_any_type(expr);
        return match question.simplify() {
            Node::True => Class::Other,
            node => Class::Text { node, exact },
        };
    }
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else { return Class::Other };
    // column <op> constant, either way round.
    let (name, op, value) = match (as_column(left), as_literal(right), as_literal(left), as_column(right)) {
        (Some(name), Some(value), _, _) => (name, *op, value),
        (_, _, Some(value), Some(name)) => match op.swap() {
            Some(op) => (name, op, value),
            None => return Class::Other,
        },
        _ => return Class::Other,
    };
    if !matches!(op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq) || value.is_null() {
        return Class::Other;
    }
    let Ok(field) = schema.field_with_name(name) else { return Class::Other };
    if name == col::TIMESTAMP {
        // The column is in microseconds; the files' bounds are in nanoseconds.
        if let ScalarValue::TimestampMicrosecond(Some(us), _) = value {
            let first = us.saturating_mul(1000);
            let last = first.saturating_add(999);
            let range = match op {
                Operator::Eq => Some(TimeRange { lo: first, hi: last }),
                Operator::GtEq => Some(TimeRange { lo: first, ..TimeRange::ALL }),
                Operator::Gt => Some(TimeRange { lo: last.saturating_add(1), ..TimeRange::ALL }),
                Operator::LtEq => Some(TimeRange { hi: last, ..TimeRange::ALL }),
                Operator::Lt => Some(TimeRange { hi: first.saturating_sub(1), ..TimeRange::ALL }),
                _ => None,
            };
            if let Some(range) = range {
                return Class::Time(range);
            }
        }
    }
    match field.data_type() {
        DataType::Utf8 | DataType::Int32 | DataType::Int64 | DataType::Timestamp(_, _) => Class::Column,
        _ => Class::Other,
    }
}

#[async_trait]
impl TableProvider for LogsTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| match classify(filter, &self.schema, self.indexed()) {
                Class::Text { exact: true, .. } | Class::Time(_) => TableProviderFilterPushDown::Exact,
                Class::Text { exact: false, .. } | Class::Column | Class::Key(_) => TableProviderFilterPushDown::Inexact,
                Class::Other => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        crate::still_asked::still()?;
        self.scan_rows(state, projection, filters, limit, None).await
    }
}

/// A minute, in nanoseconds.
const MINUTE_NS: i64 = 60_000_000_000;

/// The most minutes of one file a time range is asked of its index for: a
/// range that needs more has the file's times read. Ninety-one days: a
/// file of rows that came late spans weeks, and what asking it costs is
/// weighed by [`ByMinute::saves`], not by this.
const LISTED_MINUTES: i64 = 1 << 17;

/// What reading the times of a file's rows takes of the file: a page of the
/// time column holds this many rows in about this many bytes, and a row
/// that is wanted has its page read.
const TIME_PAGE_ROWS: u64 = 20_000;
const TIME_PAGE_BYTES: u64 = 84 << 10;

/// What an index takes to say which rows lie in some minutes: about this
/// many bytes for each row it lists, and of the dictionary of each million
/// rows this many, and this many more for each minute named.
const MINUTE_ROW_BYTES: u64 = 2;
const MINUTE_GROUP_BYTES: u64 = 16 << 10;
const MINUTE_TERM_BYTES: u64 = 12;

/// What asking the indexes after a question's rows are known must save of
/// the files for the round of requests it adds to be worth making.
const ROUND_BYTES: u64 = 8 << 20;

/// The rows a query that reads rows would still read of a file, to a page
/// its chosen rows lie in, for the asking to save it pages: rows in the
/// range by the hundred to a page leave no page out.
const ROWS_LEFT_A_PAGE: u64 = 16;

/// How many pages of the time column hold a chosen row in the row groups
/// of a file that a time range ends within: the pages read for the times
/// of the file's rows. `groups` are the file's row groups in order, each
/// with how many rows it has and where it lies in the range; with nothing
/// chosen every row is.
fn cut_pages(groups: &[(u64, Place)], chosen: Option<&Bitmap>) -> u64 {
    let row = |row: u64| row.min(u64::from(u32::MAX)) as u32;
    let (mut first, mut pages) = (0u64, 0u64);
    for (rows, place) in groups {
        if *place == Place::Cut {
            let in_group = rows.div_ceil(TIME_PAGE_ROWS);
            pages += match chosen {
                None => in_group,
                Some(chosen) => (0..in_group).filter(|page| chosen.count_in(row(first + page * TIME_PAGE_ROWS), row((first + (page + 1) * TIME_PAGE_ROWS).min(first + rows))) > 0).count() as u64,
            };
        }
        first += rows;
    }
    pages
}

/// How a time range that cuts through a file is asked of the file's index,
/// which lists the file's rows by the minute of their times.
#[derive(Debug, Clone, PartialEq)]
struct ByMinute {
    /// The rows of the minutes that lie wholly in the range, every one of
    /// which is in it: asked for as those minutes' rows or, where the
    /// file's other minutes are fewer, as the rows of none of those. None
    /// when no minute of the file's lies wholly in the range.
    sure: Option<Node>,
    /// The rows of a minute the range stops within, one at either end at
    /// most: their times say which of them are in the range.
    edge: Option<Node>,
    /// How many minutes the questions name.
    listed: i64,
    /// How many of the file's minutes hold a time of the range, and how
    /// many minutes the file's times span.
    inside: i64,
    minutes: i64,
}

impl ByMinute {
    /// How `time` is asked of the index of `file`, which it overlaps and
    /// does not hold: nothing when the index cannot be asked, for the
    /// file's times or the number of minutes it would take.
    fn of(time: TimeRange, file: &File) -> Option<ByMinute> {
        let (first, last) = (file.min_ts_ns.div_euclid(MINUTE_NS), file.max_ts_ns.div_euclid(MINUTE_NS));
        // Minutes are listed under ten digits, in order from 1970 on.
        if first < 0 || last < first || last >= 9_999_999_999 || time.lo > time.hi || !time.overlaps(file) {
            return None;
        }
        // The first minute all of whose rows are at the range's start or
        // past it, and the minute before when the range starts within that
        // one. No row of the file is before the file's first time.
        let (from, starts_in) = if time.lo <= file.min_ts_ns {
            (first, None)
        } else {
            let minute = time.lo.div_euclid(MINUTE_NS);
            if time.lo.rem_euclid(MINUTE_NS) == 0 { (minute, None) } else { (minute + 1, Some(minute)) }
        };
        // The minute after the last all of whose rows are at the range's end
        // or before it, which is the one the range ends within when it ends
        // within one.
        let (to, ends_in) = if time.hi >= file.max_ts_ns {
            (last + 1, None)
        } else {
            let minute = time.hi.div_euclid(MINUTE_NS);
            if time.hi.rem_euclid(MINUTE_NS) == MINUTE_NS - 1 { (minute + 1, None) } else { (minute, Some(minute)) }
        };
        let between = |from: i64, to: i64| Node::Between { column: MINUTE_FIELD.to_string(), from: minute_value(from), to: minute_value(to) };
        let mut edges: Vec<i64> = starts_in.into_iter().chain(ends_in).collect();
        edges.dedup();
        let edge = match edges.as_slice() {
            [] => None,
            [one] => Some(between(*one, one + 1)),
            both => Some(Node::Or(both.iter().map(|minute| between(*minute, minute + 1)).collect())),
        };
        let whole = (to - from).max(0);
        // The file's minutes that hold a time of the range, from `low` up to
        // `high`, and how many it has before them and after.
        let (low, high) = (starts_in.unwrap_or(from), ends_in.map_or(to, |minute| minute + 1));
        let outside = (low - first) + (last + 1 - high);
        let (sure, listed) = if outside < whole {
            let mut others: Vec<Node> = Vec::new();
            if low > first {
                others.push(between(first, low));
            }
            if high <= last {
                others.push(between(high, last + 1));
            }
            others.extend(edges.iter().map(|minute| between(*minute, minute + 1)));
            let others = match others.len() {
                // The range holds the whole file.
                0 => return None,
                1 => others.pop().expect("one"),
                _ => Node::Or(others),
            };
            (Some(Node::Not(Box::new(others))), outside)
        } else {
            ((whole > 0).then(|| between(from, to)), whole)
        };
        let listed = listed + edges.len() as i64;
        (listed <= LISTED_MINUTES && (sure.is_some() || edge.is_some())).then_some(ByMinute { sure, edge, listed, inside: high - low, minutes: last - first + 1 })
    }

    /// How many bytes less asking is likely to read than the times of a
    /// file's rows, `chosen` of which a question chose, where those times
    /// are in `pages` pages: the pages, less what the index takes to list
    /// the rows of the minutes named, which are taken to be the file's
    /// rows in the measure of the minutes. Nothing where the rows in the
    /// range are read anyway (`rows_read`) and are too many to leave
    /// pages out.
    fn saves(&self, file: &File, chosen: u64, pages: u64, rows_read: bool) -> u64 {
        let part = |rows: u64, minutes: i64| (u128::from(rows) * minutes as u128 / self.minutes.max(1) as u128) as u64;
        let asking = part(file.rows, self.listed) * MINUTE_ROW_BYTES + (file.rows >> 20).max(1) * (MINUTE_GROUP_BYTES + self.listed.max(0) as u64 * MINUTE_TERM_BYTES);
        if rows_read && part(chosen, self.inside) > pages * ROWS_LEFT_A_PAGE {
            return 0;
        }
        (pages * TIME_PAGE_BYTES).saturating_sub(asking)
    }
}

/// Files asked before any others by a scan that may not need them all.
const FIRST_FILES: usize = 4;

/// Files asked together whose footers are asked for at the same time: a
/// footer of a file the index then chooses no row of is read for nothing.
const FOOTERS_AHEAD: usize = 8;

/// Row groups whose times are read first for a query that keeps the latest
/// rows or the earliest, the ones that end latest: see
/// [`LogsTable::found_by_reading`]. More are read first where it takes
/// more to hold the rows kept.
///
/// By one, two, four, eight and sixteen read first, the hundred latest
/// rows of five kinds of question of three tables of ten billion rows and
/// one of a billion took, against none read and as a mean of each table's
/// questions asked again, 0.89 to 1.09 of the time, 0.84 to 1.02, 0.89 to
/// 0.98, 0.88 to 0.96 and 0.86 to 1.01: two, four and eight are not told
/// apart by the time. By the bytes they are: a word's hundred latest rows
/// of a billion read 9.5 MiB, 10.6, 12.9, 18.3 and 31.9, since the times
/// of a row group that holds none of the rows kept are read for nothing.
/// One read first leaves a bound that more row groups reach, and a second
/// round to read them in.
const READ_FIRST: usize = 4;

/// The most row groups that are read first: where the rows kept are spread
/// over more of them, none is read.
///
/// A rare word's hundred latest rows lie in 33 to 37 row groups of the 41
/// to 74 the footers leave. Of a billion rows they are 41, asked for at
/// once: with the times of 35 read first the question took 292 ms where
/// it took 226. Of ten billion they are 67 to 74, read one after another
/// by the few streams such a scan has: with the times of 38 to 40 read
/// first, three tables measured three times, the question asked again
/// took 392 to 432 ms where it took 421 to 530, and read 66 to 71 MiB
/// where it read 160 to 211, but asked for the first time of a reader
/// just started it took 0.81 to 1.36 s where it took 0.78 to 1.22, the
/// slower in seven of the nine. So such a question is left as it is
/// planned.
const READ_FIRST_MOST: usize = 16;

/// A scan left more row groups than this has the times read first: see
/// [`LogsTable::read_first`]. It is the count up to which the scans under
/// such a sort keep the streams they were planned with ([`crate::soon`]),
/// which are one for each row group, all asked for at once, where the
/// reader has as many streams; scans of more are held to a few streams
/// there, which read one row group after another.
///
/// The two are not counted alike. This mark counts the row groups of
/// the one scan whose rows are read for their times: those a question's
/// time range holds whole, which are all there are where it bounds no
/// time inside a file. The streams are settled for the sort's scans
/// together, that one with the scan of the row groups the range ends
/// within. So a question whose range ends inside files may be held to the
/// few streams, with more than this many row groups between its scans,
/// and have no times read, with no more than this many held whole:
/// thirty of each is such a question. It is planned as it was before
/// times were read at all. The reason above is not its reason, and what
/// the times would save it was not measured.
const READ_FROM_ROW_GROUPS: usize = 48;

/// Which of `units` are read first for their times, for a query that keeps
/// what `newest` says of their rows: the places of all of them in the
/// order of their ends, latest first or earliest, and how many from the
/// front are read first. Those are `first` of them, or as many as hold the
/// rows kept. `None` when none is to be read: the units hold no more rows
/// than are kept, one of them does not say its times or is not to be read,
/// or more than `most` would be read first. See
/// [`LogsTable::found_by_reading`].
fn first_read(units: &[Unit], newest: Newest, first: usize, most: usize) -> Option<(Vec<usize>, usize)> {
    let chosen: u64 = units.iter().map(|unit| unit.rows).sum();
    if newest.rows == 0 || chosen <= newest.rows || units.iter().any(|unit| unit.times.is_none() || matches!(unit.access, RowGroupAccess::Skip)) {
        return None;
    }
    let end = |unit: &Unit| unit.times.map_or(0, |(first, last)| if newest.latest { last } else { first });
    let mut order: Vec<usize> = (0..units.len()).collect();
    order.sort_by(|&a, &b| match newest.latest {
        true => end(&units[b]).cmp(&end(&units[a])),
        false => end(&units[a]).cmp(&end(&units[b])),
    });
    let (mut read, mut held) = (0usize, 0u64);
    while read < order.len() && (read < first || held < newest.rows) {
        held += units[order[read]].rows;
        read += 1;
    }
    (read <= most).then_some((order, read))
}

/// [`first_read`] for a table whose time column is `time`, as a scan reads
/// times first: [`READ_FIRST`] row groups, and no more than
/// [`READ_FIRST_MOST`]. None where the column may be without a value in a
/// row: a row without a time is at no time, the sort puts it first or
/// last by a rule of its own, and rows found by a bound read of the other
/// rows' times would leave it out. No table has such a column today, a
/// time being asked of every row of each kind of table there is.
fn first_read_of(time: &arrow::datatypes::Field, units: &[Unit], newest: Newest) -> Option<(Vec<usize>, usize)> {
    if time.is_nullable() {
        return None;
    }
    first_read(units, newest, READ_FIRST, READ_FIRST_MOST)
}

/// The rows a query keeps of those its filters choose: the `rows` with the
/// latest times, or the earliest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Newest {
    pub rows: u64,
    /// The latest: the query sorts by time, descending.
    pub latest: bool,
    /// Rows at one time of the table's time column are not ties to the
    /// sort: which of them it keeps, their times in that column do not
    /// tell. It goes by `timestamp_ns`, the time to the nanosecond, where
    /// that column counts in a coarser unit; or it goes on by another
    /// column after the time.
    pub finer: bool,
    /// Nanoseconds within which two rows are at one time to the sort's
    /// first column and yet are no ties: the unit of the table's time
    /// column, where the sort goes by that column and then on by another.
    /// What a file says of its times, which it does to the nanosecond, is
    /// compared in whole ones of these. 1 where a nanosecond apart is one
    /// row before the other, to a sort by `timestamp_ns`, and where rows
    /// at one time are ties whichever of them are kept.
    pub level_ns: i64,
}

impl Newest {
    /// A time that at least `rows` of the rows wanted reach, given stretches
    /// of time (first, last, both included) and how many such rows each
    /// holds: a row before it, or after it when the earliest are kept, is
    /// not one the query keeps. `None` when there are not that many rows.
    fn bound(&self, stretches: impl Iterator<Item = (i64, i64, u64)>) -> Option<i64> {
        let mut ends: Vec<(i64, u64)> = stretches.map(|(first, last, rows)| (if self.latest { first } else { last }, rows)).collect();
        ends.sort_unstable_by_key(|&(end, _)| end);
        if self.latest {
            ends.reverse();
        }
        let mut rows = 0u64;
        ends.into_iter().find_map(|(end, held)| {
            rows += held;
            (rows >= self.rows).then_some(end)
        })
    }

    /// Whether a stretch of time holds any time on the kept side of `bound`.
    fn reaches(&self, (first, last): (i64, i64), bound: i64) -> bool {
        if self.latest {
            last >= bound
        } else {
            first <= bound
        }
    }

    /// Whether `file` may hold a row on the kept side of `bound`, a time to
    /// the nanosecond as the file's own are. One that ends short of the
    /// bound within the bound's own microsecond holds rows that are at the
    /// bound to a sort by the microsecond, and which of those it keeps its
    /// next column says ([`Newest::level_ns`]).
    fn file_reaches(&self, file: &File, bound: i64) -> bool {
        let level = |time: i64| time.div_euclid(self.level_ns);
        self.reaches((level(file.min_ts_ns), level(file.max_ts_ns)), level(bound))
    }

    /// The first time past `bound` on the kept side: what reaches it goes
    /// past `bound`. `None` where no time is past it.
    fn past(&self, bound: i64) -> Option<i64> {
        if self.latest {
            bound.checked_add(1)
        } else {
            bound.checked_sub(1)
        }
    }
}

impl LogsTable {
    /// The plan of a scan: what [`TableProvider::scan`] returns. With
    /// `newest`, the query above keeps only that many of the rows, by time,
    /// and the plan may leave out any row that cannot be one of them.
    pub(crate) async fn scan_rows(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>, newest: Option<Newest>) -> Result<Arc<dyn ExecutionPlan>> {
        let share = crate::shared::Share::of(state);
        let loaded = self.loaded_of(share.as_deref()).await?;
        self.work.scans.fetch_add(1, Relaxed);

        let mut questions: Vec<Node> = Vec::new();
        let mut time = TimeRange::ALL;
        let mut time_filters: Vec<Expr> = Vec::new();
        let mut column_filters: Vec<Expr> = Vec::new();
        let mut keys: Vec<Vec<Vec<u8>>> = Vec::new();
        // The attributes asked for, and the filters DataFusion is told are
        // taken care of: rows found through a file's keys are checked
        // against those here.
        let mut attributes: Vec<(String, Vec<u8>)> = Vec::new();
        let mut exact_filters: Vec<Expr> = Vec::new();
        let mut all_exact = true;
        // Every filter is answered exactly or is a bound of the time to the
        // nanosecond ([`bound_in_nanoseconds`]), which is answered exactly
        // for every row but those of the row groups it ends within.
        let mut exact_but_bounds = true;
        for filter in filters {
            match classify(filter, &self.schema, loaded.indexed) {
                Class::Text { node, exact } => {
                    node.attributes(&mut attributes);
                    if exact {
                        exact_filters.push(filter.clone());
                    }
                    questions.push(node);
                    all_exact &= exact;
                    exact_but_bounds &= exact;
                }
                // The rows a file's keys name may be another value's too.
                Class::Key(values) => {
                    keys.push(values);
                    all_exact = false;
                    exact_but_bounds = false;
                }
                Class::Time(range) => {
                    time = time.and(range);
                    time_filters.push(time_filter(filter, &self.schema));
                }
                Class::Column => {
                    // A comparison of `timestamp_ns` that none of
                    // `timestamp` says exactly still says which
                    // microseconds its rows are in. Files and row groups
                    // outside those are left out, and the comparison itself
                    // is checked row by row as any column's is.
                    // A bound, before a number or after it, says the
                    // nanoseconds as well: a file or a row group wholly
                    // within them holds no row the comparison refuses, and
                    // one they end within is read for its times, so that
                    // the rows a sort keeps can still be told from the
                    // times of files and row groups ([`Newest`]).
                    let mut bound = false;
                    if let Some((wider, _)) = of_nanoseconds(filter, &self.schema) {
                        if let Class::Time(range) = classify(&wider, &self.schema, loaded.indexed) {
                            let within = bound_in_nanoseconds(filter, &self.schema);
                            bound = within.is_some();
                            time = time.and(within.unwrap_or(range));
                            time_filters.push(wider);
                        }
                    }
                    column_filters.push(filter.clone());
                    all_exact = false;
                    exact_but_bounds &= bound;
                }
                Class::Other => {
                    all_exact = false;
                    exact_but_bounds = false;
                }
            }
        }
        let question = match Node::And(questions).simplify() {
            Node::True => None,
            node => Some(Arc::new(node)),
        };
        let projected: SchemaRef = match projection {
            Some(columns) => Arc::new(self.schema.project(columns)?),
            None => self.schema.clone(),
        };
        // Nothing of the rows is wanted but how many there are.
        let count_only = all_exact && projection.is_some_and(|p| p.is_empty());

        // Files wholly inside the time range need no check of the time; the
        // ones the range cuts through do.
        let (mut inside, mut cut): (Vec<File>, Vec<File>) = (Vec::new(), Vec::new());
        for file in loaded.files.iter().filter(|f| time.overlaps(f)) {
            if time.holds(file) { &mut inside } else { &mut cut }.push(file.clone());
        }
        // Of a part of the table ([`crate::shared`]): the files a row group
        // of the part may be in, and nothing is asked of any other.
        let part = self.part(share.as_deref(), &loaded)?;
        // Whether a file the scan reads is one whose row groups are dealt
        // among the parts: told of every part's files, before this part's
        // are taken from them.
        let apart = part.as_ref().is_some_and(|part| inside.iter().chain(&cut).any(|file| part.deals_apart(file.size)));
        // How many files the whole question has inside its range of time,
        // told before the part's own are taken: whether the packs' tallies
        // are asked goes by the files the whole question counts
        // ([`counted_of_all`]).
        let of_all = inside.len();
        if let Some(part) = &part {
            inside.retain(|file| part.reaches(&file.key, file.size));
            cut.retain(|file| part.reaches(&file.key, file.size));
        }
        self.work.files_in_range.fetch_add((inside.len() + cut.len()) as u64, Relaxed);

        // Rows asked for by the column the files list their rows by: each
        // file's keys say which of its rows may hold the value, and a file
        // none of whose rows can is asked nothing more.
        let keyed: Option<HashMap<Path, Bitmap>> = match loaded.indexed.key.filter(|_| !keys.is_empty()) {
            Some(column) => Some(self.rows_by_key(column, inside.iter().chain(&cut), keys).await?),
            None => None,
        };
        if let Some(keyed) = &keyed {
            let may_hold = |file: &File| keyed.get(&file.key).is_none_or(|rows| rows.count() > 0);
            inside.retain(may_hold);
            cut.retain(may_hold);
        }

        // Ask each file's index, all of `files` at once. A file is asked for
        // a count when that is all the query needs of it, and for its rows
        // otherwise.
        let asked_files = AtomicU64::new(0);
        // The rows with the latest times are told from the files' times only
        // when every row they are counted by is one the query would keep:
        // every filter is answered exactly, or is a bound of the time to
        // the nanosecond. Under such a bound the rows counted are those of
        // the files and row groups wholly within it, and a row group it
        // ends within is read for its times and counted for nothing, as
        // one a range of whole microseconds ends within is.
        let newest = newest.filter(|_| exact_but_bounds && !count_only);
        let enough = if count_only { None } else { limit.map(|n| n as u64) };
        // Of a part of the table: a scan that reads rows to their end is of
        // the part's row groups, in whatever file they are. What is counted,
        // and a scan that stops when it has rows enough, is told of files as
        // wholes, so it is of the files the part owns.
        let by_row_groups = part.clone().filter(|_| !count_only && enough.is_none() && newest.is_none());
        // Which of the two it is follows this reader's settings as well as
        // the question, so the part says it among its terms.
        if let Some(part) = &part {
            part.dealt(if by_row_groups.is_some() && apart { crate::shared::Dealt::RowGroups } else { crate::shared::Dealt::Files });
        }
        if let Some(part) = part.as_ref().filter(|_| by_row_groups.is_none()) {
            inside.retain(|file| part.owns(&file.key));
            cut.retain(|file| part.owns(&file.key));
        }
        // A question asked of every file in the time range goes through the
        // table's term packs, where they hold what it needs. One that stops
        // at the first files with enough rows asks those files themselves.
        // A count of the files inside the time range comes from the packs'
        // tallies, where they answer, and then the terms' rows are wanted
        // only for the files the range cuts through.
        // A file no pack was gathered from is asked itself, beside the packs
        // and not after them.
        let whole = question.is_some() && newest.is_none() && enough.is_none();
        let (n_inside, n_cut) = (inside.len(), cut.len());
        // Where rows are only counted, no key chose among the files, and
        // the tallies go by the files the whole question counts.
        let counted = if count_only { counted_of_all(of_all, n_inside) } else { n_inside };
        let unpacked = self.unpacked(&loaded, n_inside + n_cut);
        let (early_inside, inside): (Vec<File>, Vec<File>) = inside.into_iter().partition(|file| whole && unpacked(file));
        let (early_cut, cut): (Vec<File>, Vec<File>) = cut.into_iter().partition(|file| whole && unpacked(file));
        let no_cut = cut.is_empty();
        let through = async {
            let tallied = match (&question, count_only && whole) {
                (Some(question), true) => self.through_tallies(&loaded, question, &[], counted).await?,
                _ => None,
            };
            let over = match (&question, whole) {
                (Some(_), true) if tallied.is_some() && no_cut => None,
                (Some(question), true) => self.through_packs(&loaded, question, &[], !count_only || !no_cut, n_inside + n_cut).await?,
                _ => None,
            };
            Ok::<_, DataFusionError>((tallied, over))
        };
        let ask_with = |files: Vec<File>, need_rows: bool, over: Option<Arc<Overlays>>, tallied: Option<Arc<Tallied>>| {
            let (question, indexes, store, own) = (question.clone(), self.indexes.clone(), self.asking(), crate::held::own_of(state.config()));
            let lookups = self.options.lookups.max(1);
            if question.is_some() {
                asked_files.fetch_add(files.len() as u64, Relaxed);
            }
            // A few files whose rows will be read: their footers are asked
            // for now, beside their indexes, and not after them.
            if self.options.footers_ahead && need_rows && !count_only && files.len() <= FOOTERS_AHEAD {
                for file in &files {
                    self.footers.ahead(self.asking(), file.key.clone(), file.size);
                }
            }
            async move {
                let Some(question) = question else {
                    return Ok::<_, DataFusionError>(files.into_iter().map(|f| (f, None)).collect::<Vec<(File, Option<Matched>)>>());
                };
                in_order(futures::stream::iter(files.into_iter().map(|file| {
                    let (question, indexes, store, over, tallied, own) = (question.clone(), indexes.clone(), store.clone(), over.clone(), tallied.clone(), own.clone());
                    async move {
                        let (key, size) = file.index.clone().with_context(|| format!("{} has no index file: the table was written without --index seg2", file.key)).map_err(df)?;
                        if !need_rows {
                            if let Some((rows, _)) = tallied.and_then(|tallied| tallied.of(&key)) {
                                return Ok((file, Some(Matched::Count(rows))));
                            }
                        }
                        let through = over.and_then(|over| over.of(&key));
                        let matched = looked_up(own, async move { indexes.ask_over(store.as_ref(), &key, size, &question, need_rows, through.as_deref()).await })
                            .await
                            .map_err(|e| DataFusionError::External(Box::new(e)))?
                            .map_err(df)?;
                        Ok::<_, DataFusionError>((file, Some(matched)))
                    }
                })), lookups)
                .await
            }
        };
        let rows_of = |file: &File, matched: &Option<Matched>| matched.as_ref().map_or(file.rows, Matched::count);
        let asking = Instant::now();
        let (through, early_cut, early_inside) = futures::join!(through, ask_with(early_cut, true, None, None), ask_with(early_inside, !count_only, None, None));
        let (tallied, over) = through?;
        let (early_cut, early_inside) = (early_cut?, early_inside?);
        let ask = |files: Vec<File>, need_rows: bool| ask_with(files, need_rows, over.clone(), tallied.clone());
        let mut cut = ask(cut, true).await?;
        cut.extend(early_cut);
        let inside = match (newest, enough) {
            // The latest rows, or the earliest. Each file inside the time
            // range says how many of its rows the filters choose, and all of
            // them are in its stretch of time: once the files asked hold
            // enough rows at or past some time, no file that stops short of
            // that time matters. The files nearest that end are asked first,
            // then whichever others reach the time they give, or the
            // microsecond it is in where the sort goes by that and then by
            // another column ([`Newest::file_reaches`]).
            (Some(newest), _) => {
                let mut rest = inside;
                if !newest.latest {
                    rest.sort_by_key(|f| f.min_ts_ns);
                }
                let mut answered: Vec<(File, Option<Matched>)> = Vec::new();
                let stretch = |(file, matched): &(File, Option<Matched>)| (file.min_ts_ns, file.max_ts_ns, rows_of(file, matched));
                let mut first = FIRST_FILES;
                let mut bound = None;
                while !rest.is_empty() && bound.is_none() {
                    let later = rest.split_off(first.min(rest.len()));
                    answered.extend(ask(rest, true).await?);
                    rest = later;
                    bound = newest.bound(answered.iter().map(&stretch));
                    first = usize::MAX;
                }
                if let Some(time) = bound {
                    rest.retain(|f| newest.file_reaches(f, time));
                    if !rest.is_empty() {
                        answered.extend(ask(rest, true).await?);
                    }
                    // More rows are known now, so the time may be a nearer one.
                    let time = newest.bound(answered.iter().map(&stretch)).unwrap_or(time);
                    answered.retain(|(f, _)| newest.file_reaches(f, time));
                    cut.retain(|(f, _)| newest.file_reaches(f, time));
                }
                answered
            }
            // Any rows up to a limit: the newest files first, and the rest
            // only when those do not hold that many.
            (None, Some(enough)) => {
                let mut rest = inside;
                let mut answered: Vec<(File, Option<Matched>)> = Vec::new();
                let mut first = FIRST_FILES;
                let mut found = 0u64;
                while !rest.is_empty() && found < enough {
                    let later = rest.split_off(first.min(rest.len()));
                    for (file, matched) in ask(rest, true).await? {
                        if found < enough {
                            found += rows_of(&file, &matched);
                            answered.push((file, matched));
                        }
                    }
                    rest = later;
                    first = usize::MAX;
                }
                answered
            }
            (None, None) => {
                let mut asked = ask(inside, !count_only).await?;
                asked.extend(early_inside);
                asked
            }
        };
        // A file the time range cuts through, of a table whose indexes list
        // rows by the minute: the index says which of the file's rows lie in
        // the minutes wholly inside the range, and those are as the rows of
        // a file inside it, counted or read with no look at their times.
        // Not where a file's keys name rows too, nor for a query that takes
        // the first rows it finds: that one stops reading as soon as it has
        // them, and rows picked out by the minute are further apart.
        let (inside, cut) = if self.options.minute_ranges && loaded.indexed.minutes && keyed.is_none() && attributes.is_empty() && !cut.is_empty() && enough.is_none() {
            self.by_minute(crate::held::own_of(state.config()), time, inside, cut, count_only).await?
        } else {
            (inside, cut)
        };
        self.work.files_asked.fetch_add(asked_files.load(Relaxed), Relaxed);
        self.work.lookups_ns.fetch_add(asking.elapsed().as_nanos() as u64, Relaxed);
        let (inside, cut) = match &keyed {
            Some(keyed) => (by_key(inside, keyed), by_key(cut, keyed)),
            None => (inside, cut),
        };
        // An attribute few rows of a file hold is no term of its index: its
        // rows are among the file's keys, with whatever shares a key with
        // it. Those rows are read and checked here against every filter
        // DataFusion takes as answered. Not when the rows the terms list
        // already fill a limit.
        let filled_by_terms = limit.is_some_and(|limit| !count_only && inside.iter().map(|(file, matched)| rows_of(file, matched)).sum::<u64>() >= limit as u64);
        let mut by_keys: Vec<(File, Option<Bitmap>)> = Vec::new();
        if !attributes.is_empty() && !filled_by_terms {
            let asked: Vec<File> = inside.iter().chain(&cut).map(|(file, _)| file.clone()).collect();
            let found = self.rows_by_attribute(asked, Arc::new(std::mem::take(&mut attributes))).await?;
            let mut named: Vec<(File, Bitmap, &Option<Matched>)> = Vec::new();
            for ((file, listed), (_, matched)) in found.into_iter().zip(inside.iter().chain(&cut)) {
                let rows = u32::try_from(file.rows).map_err(|_| DataFusionError::Internal(format!("{} holds more rows than an index numbers", file.key)))?;
                match listed {
                    Some(listed) if listed.count() == 0 => {}
                    Some(listed) => named.push((file, listed, matched)),
                    // Its keys cannot say: any row may hold one.
                    None => named.push((file, Bitmap::full(rows), matched)),
                }
            }
            // A file whose index was asked only how many rows its terms list
            // is asked which, when its keys name rows too: those the terms
            // list are in the answer already. All such files at once.
            let counted: Vec<File> = named.iter().filter(|(_, _, matched)| matches!(matched, Some(Matched::Count(n)) if *n > 0)).map(|(file, _, _)| file.clone()).collect();
            let mut listed_by_terms: HashMap<Path, Bitmap> = HashMap::new();
            if !counted.is_empty() {
                for (file, matched) in ask_with(counted, true, None, None).await? {
                    match matched {
                        Some(Matched::Rows(chosen)) => {
                            listed_by_terms.insert(file.key.clone(), chosen);
                        }
                        _ => return Err(DataFusionError::Internal(format!("the index of {} was asked for rows and gave a count", file.key))),
                    }
                }
            }
            for (file, mut maybe, matched) in named {
                let rows = maybe.rows();
                let mut others = match matched {
                    Some(Matched::Rows(chosen)) => chosen.clone(),
                    Some(Matched::Count(0)) | None => Bitmap::empty(rows),
                    Some(Matched::Count(_)) => listed_by_terms.remove(&file.key).ok_or_else(|| DataFusionError::Internal(format!("the index of {} did not say which rows its terms list", file.key)))?,
                };
                others.not();
                maybe.and(&others);
                // Nor a row the file's keys rule out for the column it lists
                // its rows by.
                if let Some(rows) = keyed.as_ref().and_then(|keyed| keyed.get(&file.key)) {
                    maybe.and(rows);
                }
                if maybe.count() > 0 {
                    by_keys.push((file, Some(maybe)));
                }
            }
        }

        let with_rows = |files: Vec<(File, Option<Matched>)>| -> Vec<(File, Option<Bitmap>)> {
            files
                .into_iter()
                .filter(|(file, matched)| rows_of(file, matched) > 0)
                .map(|(file, matched)| match matched {
                    Some(Matched::Rows(rows)) => (file, Some(rows)),
                    _ => (file, None),
                })
                .collect()
        };
        self.work.rows_from_index.fetch_add(inside.iter().chain(&cut).filter(|(_, m)| m.is_some()).map(|(f, m)| rows_of(f, m)).sum::<u64>(), Relaxed);

        let table_schema = DFSchema::try_from(self.schema.clone())?;
        let mut plans: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        // Whether the rows that need no check of their times fill the limit.
        let mut filled = false;
        let rows_in = |units: &[Unit]| units.iter().map(|unit| unit.rows).sum::<u64>();
        let mut counted: u64 = 0;
        let mut units: Vec<Unit> = Vec::new();
        if count_only {
            counted = inside.iter().map(|(file, matched)| rows_of(file, matched)).sum();
        } else {
            let files = with_rows(inside);
            if !files.is_empty() {
                self.plans([files.len() as u64, 0, 0, 0, 0]);
                let reading = Instant::now();
                units = self.units_of(files, by_row_groups.clone()).await?;
                self.work.footers_ns.fetch_add(reading.elapsed().as_nanos() as u64, Relaxed);
            }
            filled = limit.is_some_and(|limit| rows_in(&units) >= limit as u64);
        }
        // The files the time range cuts through, by their row groups. A row
        // group's footer says between which times its rows lie: one wholly
        // in the range is as a file wholly in it, its chosen rows counted
        // or read with no check; one wholly outside holds no row of the
        // answer; and only one the range ends within is read for its times.
        let cut = if filled { Vec::new() } else { with_rows(cut) };
        let mut checked: Vec<Unit> = Vec::new();
        if !cut.is_empty() {
            self.plans([cut.len() as u64, 0, 0, 0, 0]);
            let reading = Instant::now();
            let unit_ns = self.time_unit_ns().filter(|_| self.options.row_group_times);
            let (placed, outside) = self.placed_units(cut, unit_ns.map(|unit_ns| (time, unit_ns, count_only)), by_row_groups.clone()).await?;
            self.work.row_groups_out_of_range.fetch_add(outside, Relaxed);
            for (place, unit) in placed {
                match place {
                    Place::Outside => {
                        self.work.row_groups_out_of_range.fetch_add(1, Relaxed);
                    }
                    Place::Inside => {
                        self.work.row_groups_in_range.fetch_add(1, Relaxed);
                        if count_only {
                            counted += unit.rows;
                        } else {
                            units.push(unit);
                        }
                    }
                    Place::Cut => checked.push(unit),
                }
            }
            self.work.footers_ns.fetch_add(reading.elapsed().as_nanos() as u64, Relaxed);
        }
        // The rows the files' keys name: which of them hold what was asked
        // for is found by reading them.
        let mut keyed_units: Vec<Unit> = Vec::new();
        if !by_keys.is_empty() && !filled {
            self.plans([by_keys.len() as u64, 0, 0, 0, 0]);
            let reading = Instant::now();
            keyed_units = self.units_of(by_keys, by_row_groups.clone()).await?;
            self.work.footers_ns.fetch_add(reading.elapsed().as_nanos() as u64, Relaxed);
        }
        if count_only {
            // Of a part the count is not said to be exact: said so, a
            // count of every row is put in the plan in the aggregate's
            // place, and a number in a plan is nothing the parts of a
            // question are added up from.
            let counted = RowCountExec::new(projected.clone(), counted);
            plans.push(Arc::new(if part.is_some() { counted.of_a_part() } else { counted }));
        } else {
            // The latest rows, or the earliest: the row groups that reach
            // them. A merged file's row groups are the files ingest wrote,
            // each a short stretch of the file's time.
            if let Some(newest) = newest.filter(|_| self.options.row_group_times) {
                let before = units.len() + checked.len() + keyed_units.len();
                keyed_units = maybe_within_reach(&units, keyed_units, newest);
                (units, checked) = within_reach(units, checked, newest);
                self.work.row_groups_out_of_reach.fetch_add((before - units.len() - checked.len() - keyed_units.len()) as u64, Relaxed);
            }
            // And of those row groups the pages that reach them: a row
            // group's rows are in the order of other columns, so each page
            // of its times is a stretch of its own.
            if let Some(newest) = newest.filter(|_| self.options.page_times && !units.is_empty()) {
                let paged = self.with_pages(units).await?;
                match page_bound(&paged, newest) {
                    Some(bound) => {
                        units = pages_within_reach(paged, newest, bound);
                        checked = pages_within_reach(self.with_pages(checked).await?, newest, bound);
                        keyed_units = pages_within_reach(self.with_pages(keyed_units).await?, newest, bound);
                    }
                    None => units = paged.into_iter().map(|(unit, _)| unit).collect(),
                }
            }
            // And of those pages the rows: the times of the row groups
            // that end latest are read, and say which rows they are. Not
            // for a plan that is not run, which reads no row: it says which
            // would be read first.
            let mut times_said: Option<Said> = None;
            // Only for a reader that leaves out row groups and pages by their times: told to read
            // every row group, or every chosen row of those that reach, it reads them.
            if let Some(newest) = newest.filter(|_| self.options.read_times && self.options.row_group_times && self.options.page_times) {
                // What the scan reads of its row groups: the columns asked for, and the time to the
                // nanosecond where a bound of it inside a microsecond is asked of each row.
                let read_of: Option<HashSet<String>> = projection.map(|wanted| wanted.iter().map(|&at| self.schema.field(at).name().clone()).chain(column_filters.iter().flat_map(|filter| filter.column_refs().into_iter().map(|column| column.name.clone()))).collect());
                if crate::bound::not_run(state) {
                    let first = self.read_first(&units, newest, read_of.as_ref()).await?;
                    times_said = first.map(|(_, first)| Said::Unread(TimesUnread { row_groups: first as u64, latest: newest.latest }));
                } else {
                    let read;
                    (units, read) = self.found_by_reading(state, units, newest, read_of.as_ref()).await?;
                    if let Some(read) = read {
                        let before = checked.len() + keyed_units.len();
                        // As many rows as are kept are in hand at the bound or past it. Where rows at
                        // the bound are ties, only what goes past it can still hold a row kept.
                        let apart = newest.finer;
                        checked = beside_the_bound(self.paged(checked).await?, newest, read.bound, apart);
                        keyed_units = beside_the_bound(self.paged(keyed_units).await?, newest, read.bound, apart);
                        self.work.row_groups_out_of_reach.fetch_add((before - checked.len() - keyed_units.len()) as u64, Relaxed);
                        times_said = Some(Said::Read(read));
                    }
                }
            }
            // DataFusion gives a limit only when every row the scan returns
            // is one of the answer's: then the first rows will do.
            if let Some(limit) = limit {
                units = first_rows(units, limit as u64);
                filled = rows_in(&units) >= limit as u64;
            }
            if !units.is_empty() {
                self.plans([0, units.len() as u64, rows_in(&units), 0, 0]);
                // Every row of the table, with nothing asked of them: how
                // many they are and between which times they lie is known
                // from the list of the table's files.
                // Not of a part of the table: what a part says exactly is put in its plan, as above.
                let every = part.is_none() && filters.is_empty() && limit.is_none() && newest.is_none() && checked.is_empty() && keyed_units.is_empty();
                let all_rows = loaded.files.iter().map(|file| file.rows).sum::<u64>();
                let said = (every && rows_in(&units) == all_rows).then(|| {
                    let times = loaded.files.iter().filter(|file| file.rows > 0).fold((i64::MAX, i64::MIN), |(first, last), file| (first.min(file.min_ts_ns), last.max(file.max_ts_ns)));
                    known(&self.schema, all_rows, times)
                });
                // The comparisons of other columns let the reader skip pages
                // and rows; DataFusion checks them again above the scan.
                let predicate = physical(state, &column_filters, &table_schema)?;
                self.plans_to_read(&units, projection, predicate.as_ref());
                plans.push(self.parquet_of(units, projection.map(<[usize]>::to_vec), predicate, limit, said, times_said, Some(state))?);
            }
        }
        if !checked.is_empty() && !filled {
            // These row groups hold rows outside the time range, and
            // DataFusion was told the range is taken care of.
            let wanted: Vec<usize> = projection.map_or_else(|| (0..self.schema.fields().len()).collect(), <[usize]>::to_vec);
            plans.push(self.read_units_checked(state, checked, wanted, &time_filters, &column_filters)?);
        }
        if !keyed_units.is_empty() && !filled {
            let wanted: Vec<usize> = projection.map_or_else(|| (0..self.schema.fields().len()).collect(), <[usize]>::to_vec);
            let holding: Vec<Expr> = time_filters.iter().chain(&exact_filters).cloned().collect();
            plans.push(self.read_units_holding(state, keyed_units, wanted, &holding, &column_filters)?);
        }
        Ok(match plans.len() {
            // Of a part, nothing to read is not said to be no rows exactly
            // either: this part's plan would then be made without the
            // steps the other parts' plans have, and the parts of a
            // question are put together step for step.
            0 if part.is_some() => Arc::new(RowCountExec::new(projected, 0).of_a_part()),
            0 => Arc::new(EmptyExec::new(projected)),
            // Nor is a part's one scan left by itself where the rows it
            // reads are still asked their time. The question's columns are
            // put in such a step as it has them, in its order and by the
            // names it gives them, and so under a sort; of several scans,
            // and of none, they are named above the sort. The parts of one
            // question would name their columns otherwise where their plans
            // are cut. So every part that asks that has more than one.
            1 if part.is_some() && plans[0].is::<FilterExec>() => {
                plans.push(Arc::new(RowCountExec::new(projected, 0).of_a_part()));
                UnionExec::try_new(plans)?
            }
            1 => plans.pop().expect("one plan"),
            _ => UnionExec::try_new(plans)?,
        })
    }
}

/// A scan whose rows nobody looks at: only how many there are is known, and
/// that is all the query wants.
#[derive(Debug)]
pub struct RowCountExec {
    schema: SchemaRef,
    rows: u64,
    /// The rows are those of a part of the table ([`crate::shared`]).
    of_a_part: bool,
    properties: Arc<PlanProperties>,
}

/// Rows per batch. An aggregate above builds an array a batch long.
const COUNT_BATCH_ROWS: u64 = 1 << 20;

impl RowCountExec {
    pub fn new(schema: SchemaRef, rows: u64) -> Self {
        let properties = PlanProperties::new(EquivalenceProperties::new(schema.clone()), Partitioning::UnknownPartitioning(1), EmissionType::Incremental, Boundedness::Bounded);
        RowCountExec { schema, rows, of_a_part: false, properties: Arc::new(properties) }
    }

    /// The same, of a part of the table: how many rows it gives is then
    /// said as a figure that is not exact.
    fn of_a_part(self) -> Self {
        RowCountExec { of_a_part: true, ..self }
    }
}

impl DisplayAs for RowCountExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "RowCountExec: rows={}", self.rows)
    }
}

impl ExecutionPlan for RowCountExec {
    fn name(&self) -> &str {
        "RowCountExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(&self, _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, _children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(&self, _partition: usize, _context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (schema, rows) = (self.schema.clone(), self.rows);
        let batches = (0..rows.div_ceil(COUNT_BATCH_ROWS)).map(move |i| {
            let n = COUNT_BATCH_ROWS.min(rows - i * COUNT_BATCH_ROWS) as usize;
            Ok(RecordBatch::try_new_with_options(schema.clone(), vec![], &RecordBatchOptions::new().with_row_count(Some(n)))?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), futures::stream::iter(batches))))
    }

    #[allow(deprecated)]
    fn partition_statistics(&self, _partition: Option<usize>) -> Result<Arc<Statistics>> {
        // Exact, so that a plain count(*) is answered without running this.
        let mut statistics = Statistics::new_unknown(&self.schema);
        statistics.num_rows = if self.of_a_part { Precision::Inexact(self.rows as usize) } else { Precision::Exact(self.rows as usize) };
        Ok(Arc::new(statistics))
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Not;

    use datafusion::logical_expr::{col as column, lit, ScalarUDF};
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};

    use super::*;

    fn function(name: &str) -> ScalarUDF {
        crate::udf::all().into_iter().find(|f| f.name() == name).unwrap()
    }

    fn call(name: &str, argument: &str) -> Expr {
        function(name).call(vec![column(col::BODY), lit(argument)])
    }

    fn all(words: &[&str]) -> Node {
        Node::Leaf(Text::All(words.iter().map(|w| w.to_string()).collect()))
    }

    #[test]
    fn a_count_is_held_to_the_files_the_whole_question_counts_for_the_tallies() {
        // A question that is not a part counts every file in its range of time: its own count.
        for in_range in [0, 1, 7, 3_810] {
            assert_eq!(counted_of_all(in_range, in_range), in_range);
        }
        // A part is held to the whole question's, however few of the files are its own,
        for (in_range, own) in [(16, 4), (16, 2), (3_810, 545), (3_810, 1), (296, 19)] {
            assert_eq!(counted_of_all(in_range, own), in_range);
        }
        // and to none where it has no file to count.
        assert_eq!((counted_of_all(16, 0), counted_of_all(3_810, 0), counted_of_all(0, 0)), (0, 0, 0));
    }

    #[test]
    fn a_comparison_of_an_attribute_is_a_question_for_the_index() {
        use datafusion::functions::core::expr_fn::get_field;

        let spans = read_schema(Shape::Traces);
        let indexed = Indexed::WORDS.of_text("span_name").with_fields(&[col::SERVICE_NAME, "span_attributes", "resource_attributes"]);
        assert!(indexed.attribute("span_attributes") && indexed.attribute("resource_attributes") && !indexed.attribute("scope_attributes") && !indexed.attribute(col::SERVICE_NAME));
        // The maps of typed values are found where the map they stand
        // beside is, and may be missing from a table's files.
        assert!(indexed.attribute("span_attributes_int") && indexed.attribute("resource_attributes_bool") && !indexed.attribute("scope_attributes_double"));
        assert!(spans.field_with_name("span_attributes_int").unwrap().is_nullable() && !spans.field_with_name("span_attributes").unwrap().is_nullable());
        assert_eq!(spans.fields().len(), Shape::Traces.schema().fields().len());
        let class = |expr: Expr| classify(&expr, &spans, indexed);
        let attribute = |map: &str, key: &str, value: &str| Node::Attribute { map: map.to_string(), key: key.to_string(), value: value.to_string() };
        let status = || get_field(column("span_attributes"), "http.response.status_code");
        let is = |value: &str| attribute("span_attributes", "http.response.status_code", value);
        assert_eq!(class(status().eq(lit("500"))), Class::Text { node: is("500"), exact: true });
        assert_eq!(class(lit("500").eq(status())), Class::Text { node: is("500"), exact: true });
        assert_eq!(class(status().in_list(vec![lit("500"), lit("503")], false)), Class::Text { node: Node::Or(vec![is("500"), is("503")]), exact: true });
        assert_eq!(
            class(get_field(column("resource_attributes"), "k8s.pod.name").eq(lit("cart-0")).or(status().eq(lit("500")))),
            Class::Text { node: Node::Or(vec![attribute("resource_attributes", "k8s.pod.name", "cart-0"), is("500")]), exact: true }
        );
        assert_eq!(
            class(status().eq(lit("500")).and(column(col::SERVICE_NAME).eq(lit("cart")))),
            Class::Text { node: Node::And(vec![is("500"), Node::Value { column: col::SERVICE_NAME.to_string(), value: "cart".to_string() }]), exact: true }
        );
        // A value of any length: one too long to be a term is among the keys.
        let long = "v".repeat(5000);
        assert_eq!(class(status().eq(lit(long.clone()))), Class::Text { node: is(&long), exact: true });
        // A row without the entry is neither equal nor unequal, and the rows
        // an index lists under an attribute are not all that hold it: what
        // asks for the rows without one is for whoever reads the rows.
        let asked_of_the_index = |expr: Expr| matches!(class(expr), Class::Text { .. });
        assert!(!asked_of_the_index(status().not_eq(lit("500"))));
        assert!(!asked_of_the_index(status().in_list(vec![lit("500")], true)));
        assert!(!asked_of_the_index(status().eq(lit("500")).not()));
        assert!(!asked_of_the_index(status().eq(lit("500")).or(column(col::SERVICE_NAME).eq(lit("cart"))).not()));
        // A map whose attributes the index does not find, a key no term
        // holds, a value that is not text, an index without attributes.
        assert!(!asked_of_the_index(get_field(column("scope_attributes"), "build").eq(lit("abc"))));
        assert!(!asked_of_the_index(get_field(column("span_attributes"), "odd\0key").eq(lit("x"))));
        assert!(!asked_of_the_index(status().eq(lit(500))));
        assert!(!matches!(classify(&status().eq(lit("500")), &spans, Indexed::WORDS), Class::Text { .. }));
        // Nothing that only counts terms answers one.
        assert!(Node::And(vec![is("500"), all(&["orders"])]).has_attributes() && !all(&["orders"]).has_attributes());

        // A value sent as a number or a boolean is asked for by the map of
        // its type, and the index lists it under its text.
        let typed = |ending: &str| get_field(column(format!("span_attributes{ending}")), "http.response.status_code");
        let of = |ending: &str, value: &str| attribute(&format!("span_attributes{ending}"), "http.response.status_code", value);
        assert_eq!(class(typed("_int").eq(lit(500i64))), Class::Text { node: of("_int", "500"), exact: true });
        assert_eq!(class(lit(-3i32).eq(typed("_int"))), Class::Text { node: of("_int", "-3"), exact: true });
        assert_eq!(class(typed("_int").in_list(vec![lit(500i64), lit(503i64)], false)), Class::Text { node: Node::Or(vec![of("_int", "500"), of("_int", "503")]), exact: true });
        assert_eq!(class(typed("_double").eq(lit(0.25f64))), Class::Text { node: of("_double", "0.25"), exact: true });
        assert_eq!(class(typed("_double").eq(lit(2f64))), Class::Text { node: of("_double", "2.0"), exact: true });
        for zero in [0.0f64, -0.0f64] {
            assert_eq!(class(typed("_double").eq(lit(zero))), Class::Text { node: Node::Or(vec![of("_double", "0.0"), of("_double", "-0.0")]), exact: true });
        }
        assert_eq!(class(typed("_bool").eq(lit(true))), Class::Text { node: of("_bool", "true"), exact: true });
        // An entry of a map of booleans by itself, which is what is left of
        // `= true` once it is simplified, and under a NOT, of `= false`.
        assert_eq!(class(typed("_bool")), Class::Text { node: of("_bool", "true"), exact: true });
        assert_eq!(class(typed("_bool").not()), Class::Text { node: of("_bool", "false"), exact: true });
        assert_eq!(class(typed("_bool").eq(lit(false))), Class::Text { node: of("_bool", "false"), exact: true });
        assert!(!asked_of_the_index(typed("_int").not()) && !asked_of_the_index(typed("_double").eq(lit(f64::NAN))));
        // A constant of another type than the map's is for whoever reads
        // the rows, as a comparison that is not equality is.
        assert!(!asked_of_the_index(typed("_int").eq(lit("500"))) && !asked_of_the_index(typed("_double").eq(lit(2i64))) && !asked_of_the_index(typed("_bool").eq(lit("true"))));
        assert!(!asked_of_the_index(typed("_int").gt_eq(lit(500i64))) && !asked_of_the_index(typed("_int").not_eq(lit(500i64))));

        // The function that reads a key whichever type it was sent as asks
        // for the rows that hold the text, and for those that hold the
        // number or the boolean it is; and its rows are checked.
        let function = crate::udf::attribute();
        let any = |maps: &[&str], key: &str| {
            let mut args: Vec<Expr> = maps.iter().map(|map| column(*map)).collect();
            args.push(lit(key));
            function.call(args)
        };
        let read = || any(&["span_attributes", "span_attributes_int", "span_attributes_double", "span_attributes_bool"], "http.response.status_code");
        assert_eq!(class(read().eq(lit("500"))), Class::Text { node: Node::Or(vec![is("500"), of("_int", "500")]), exact: false });
        assert_eq!(class(read().eq(lit("0.5"))), Class::Text { node: Node::Or(vec![is("0.5"), of("_double", "0.5")]), exact: false });
        assert_eq!(class(read().eq(lit("true"))), Class::Text { node: Node::Or(vec![is("true"), of("_bool", "true")]), exact: false });
        assert_eq!(class(read().eq(lit("GET"))), Class::Text { node: Node::Or(vec![is("GET")]).simplify(), exact: false });
        // Text that is no number as a number is written is text alone.
        assert_eq!(class(read().eq(lit("0500"))), Class::Text { node: Node::Or(vec![is("0500")]).simplify(), exact: false });
        assert_eq!(class(read().eq(lit("NaN"))), Class::Text { node: Node::Or(vec![is("NaN"), of("_double", "NaN")]), exact: false });
        assert_eq!(
            class(read().in_list(vec![lit("500"), lit("x")], false)),
            Class::Text { node: Node::Or(vec![Node::Or(vec![is("500"), of("_int", "500")]), Node::Or(vec![is("x")])]).simplify(), exact: false }
        );
        // Of the map alone, as a table made before values kept their types
        // is read, it asks the same.
        assert_eq!(class(any(&["span_attributes"], "http.response.status_code").eq(lit("500"))), Class::Text { node: Node::Or(vec![is("500"), of("_int", "500")]), exact: false });
        // And with another filter the whole is checked.
        assert!(matches!(class(read().eq(lit("500")).and(column(col::SERVICE_NAME).eq(lit("cart")))), Class::Text { exact: false, .. }));
        assert!(!asked_of_the_index(any(&["scope_attributes"], "build").eq(lit("abc"))) && !asked_of_the_index(read().not_eq(lit("500"))));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn zero_of_either_sign_in_a_typed_double_attribute_matches_both() {
        use crate::short::tests::{made_as, put_with};
        use crate::{Engine, Options};
        use siglake::batch::LogBatchBuilder;
        use siglake::iceberg::TableOptions;
        use siglake::index::Attributes;
        use siglake::parquet_out::ParquetOptions;

        let dir = std::env::temp_dir().join(format!("siglake-neg-zero-double-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (logs, store, mut table) = made_as(&dir, "logs", TableOptions { shape: Shape::Otel, fields: true, attributes: Attributes::All, ..TableOptions::default() }).await;

        let mut b = LogBatchBuilder::new();
        for i in 0..48 {
            let value = match i % 3 {
                0 => 0.0,
                1 => -0.0,
                _ => 1.5,
            };
            b.log_typed.doubles.push(b"ratio", value);
            if i < 2 {
                b.log_typed.doubles.push(b"once", if i == 0 { 0.0 } else { -0.0 });
            }
            b.log_typed.end_row();
            b.push_timestamp(1_700_000_000_000_000_000 + i as i64 * 1_000_000_000);
            b.observed_ns.push(0);
            b.trace_id.push(&[1; 16]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(b"INFO");
            b.sev_num.push(9);
            b.service.push(b"svc");
            b.body.push(format!("row-{i:02}").as_bytes());
            b.res_schema_url.push(b"");
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(b"");
            b.scope_version.push(b"");
            b.scope_attrs.end_row();
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        let batch = b.finish().0;
        put_with(&store, &mut table, "logs0", &batch, Shape::Otel, false, &ParquetOptions::default(), "time-buckets,group-counts,seg3,positions,fields,minutes,attributes").await;

        let engine = Engine::with_catalog(&[("logs".to_string(), logs)], &Options::default(), None).unwrap();
        async fn bodies(engine: &Engine, sql: &str) -> Vec<String> {
            let answer = engine.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err:#}"));
            let reply: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
            let mut got: Vec<String> = reply["rows"].as_array().unwrap().iter().map(|row| row["body"].as_str().unwrap().to_string()).collect();
            got.sort();
            got
        }
        let expected_zero: Vec<String> = (0..48).filter(|i| i % 3 != 2).map(|i| format!("row-{i:02}")).collect();

        for sql in [
            "select body from logs where log_attributes_double['ratio'] = 0.0",
            "select body from logs where log_attributes_double['ratio'] = -0.0",
            "select body from logs where log_attributes_double['ratio'] = 0",
        ] {
            let plan = engine.explained(sql, None).await.unwrap();
            assert!(!plan.contains("FilterExec"), "{sql}\n{plan}");
            assert_eq!(bodies(&engine, sql).await, expected_zero, "{sql}");
        }
        for sql in [
            "select body from logs where log_attributes_double['once'] = 0.0",
            "select body from logs where log_attributes_double['once'] = -0.0",
        ] {
            assert_eq!(bodies(&engine, sql).await, ["row-00", "row-01"], "{sql}");
        }
        let count: serde_json::Value = serde_json::from_str(&engine.run("select count(*) as n from logs where log_attributes_double['ratio'] = 0.0").await.unwrap().to_json().unwrap()).unwrap();
        assert_eq!(count["rows"][0]["n"], 32);

        assert_eq!(bodies(&engine, "select body from logs where log_attributes_double['ratio'] in (0.0, 1.5)").await.len(), 48);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn filters_are_sorted_into_what_can_answer_them() {
        let schema = Shape::Otel.schema();
        let class = |expr: Expr| classify(&expr, &schema, Indexed::WORDS);
        assert_eq!(class(call("word_terms", "failed order")), Class::Text { node: all(&["failed", "order"]), exact: true });
        assert_eq!(
            class(call("word_terms", "error").and(call("word_terms", "cache").not())),
            Class::Text { node: Node::And(vec![all(&["error"]), Node::Not(Box::new(all(&["cache"])))]), exact: true }
        );
        // A phrase narrows to the rows holding its longer words.
        assert_eq!(class(call("word_phrase", "failed to place order")), Class::Text { node: all(&["failed", "place", "order"]), exact: false });
        assert_eq!(
            class(call("word_phrase", "place order").or(call("word_terms", "charge"))),
            Class::Text { node: Node::Or(vec![all(&["place", "order"]), all(&["charge"])]), exact: false }
        );
        // Nothing to narrow with: a short word, a phrase turned around.
        assert_eq!(class(call("word_terms", "to")), Class::Other);
        assert_eq!(class(call("word_phrase", "place order").not()), Class::Other);
        assert_eq!(class(call("word_terms", "go to").and(call("word_terms", "error"))), Class::Text { node: all(&["error"]), exact: false });
        // An index of every word and where it stands answers each of those.
        let with_positions = |expr: Expr| classify(&expr, &schema, Indexed::POSITIONS);
        let phrase = |words: &[&str]| Node::Leaf(Text::Phrase(words.iter().map(|w| w.to_string()).collect()));
        assert_eq!(with_positions(call("word_phrase", "failed to place order")), Class::Text { node: phrase(&["failed", "to", "place", "order"]), exact: true });
        assert_eq!(with_positions(call("word_terms", "to")), Class::Text { node: all(&["to"]), exact: true });
        assert_eq!(with_positions(call("word_phrase", "place order").not()), Class::Text { node: Node::Not(Box::new(phrase(&["place", "order"]))), exact: true });
        assert_eq!(
            with_positions(call("word_phrase", "place order").or(call("word_terms", "charge"))),
            Class::Text { node: Node::Or(vec![phrase(&["place", "order"]), all(&["charge"])]), exact: true }
        );
        // Another column's text is not the body's.
        assert_eq!(class(function("word_terms").call(vec![column(col::SERVICE_NAME), lit("cart")])), Class::Other);

        let at = |us: i64| lit(ScalarValue::TimestampMicrosecond(Some(us), Some("UTC".into())));
        assert_eq!(class(column(col::TIMESTAMP).gt_eq(at(5))), Class::Time(TimeRange { lo: 5000, hi: i64::MAX }));
        // The time to the nanosecond, compared where a microsecond begins
        // or ends, is the same comparison of the time.
        let nanos = |ns: i64| lit(ScalarValue::Int64(Some(ns)));
        assert_eq!(class(column(col::TIMESTAMP_NS).gt_eq(nanos(5000))), Class::Time(TimeRange { lo: 5000, hi: i64::MAX }));
        assert_eq!(class(column(col::TIMESTAMP_NS).gt(nanos(5999))), Class::Time(TimeRange { lo: 6000, hi: i64::MAX }));
        assert_eq!(class(column(col::TIMESTAMP_NS).lt_eq(nanos(5999))), Class::Time(TimeRange { lo: i64::MIN, hi: 5999 }));
        assert_eq!(class(column(col::TIMESTAMP_NS).lt(nanos(5000))), Class::Time(TimeRange { lo: i64::MIN, hi: 4999 }));
        assert_eq!(class(nanos(5000).lt_eq(column(col::TIMESTAMP_NS))), Class::Time(TimeRange { lo: 5000, hi: i64::MAX }));
        assert_eq!(class(column(col::TIMESTAMP_NS).gt_eq(nanos(-1000))), Class::Time(TimeRange { lo: -1000, hi: i64::MAX }));
        assert_eq!(class(column(col::TIMESTAMP_NS).gt(nanos(-1))), Class::Time(TimeRange { lo: 0, hi: i64::MAX }));
        // Anywhere else it is a column's comparison, which says a wider
        // range of the time: the microseconds its rows are in.
        let wider = |expr: Expr| {
            let (time, exact) = of_nanoseconds(&expr, &schema).expect("a comparison of timestamp_ns");
            assert!(!exact);
            class(time)
        };
        for expr in [column(col::TIMESTAMP_NS).gt_eq(nanos(5001)), column(col::TIMESTAMP_NS).gt(nanos(5000)), column(col::TIMESTAMP_NS).lt_eq(nanos(5000)), column(col::TIMESTAMP_NS).lt(nanos(5001)), column(col::TIMESTAMP_NS).eq(nanos(5000))] {
            assert_eq!(class(expr), Class::Column);
        }
        assert_eq!(wider(column(col::TIMESTAMP_NS).gt_eq(nanos(5001))), Class::Time(TimeRange { lo: 5000, hi: i64::MAX }));
        assert_eq!(wider(column(col::TIMESTAMP_NS).gt(nanos(5000))), Class::Time(TimeRange { lo: 5000, hi: i64::MAX }));
        assert_eq!(wider(column(col::TIMESTAMP_NS).lt_eq(nanos(5000))), Class::Time(TimeRange { lo: i64::MIN, hi: 5999 }));
        assert_eq!(wider(column(col::TIMESTAMP_NS).lt(nanos(5001))), Class::Time(TimeRange { lo: i64::MIN, hi: 5999 }));
        assert_eq!(wider(column(col::TIMESTAMP_NS).lt(nanos(-999))), Class::Time(TimeRange { lo: i64::MIN, hi: -1 }));
        assert_eq!(wider(column(col::TIMESTAMP_NS).eq(nanos(5432))), Class::Time(TimeRange { lo: 5000, hi: 5999 }));
        // A bound says its nanoseconds too, wherever the number is: before
        // it or after it, with it or without. A certain time says none, nor
        // does anything asked of another column.
        let bound = |expr: Expr| bound_in_nanoseconds(&expr, &schema);
        assert_eq!(bound(column(col::TIMESTAMP_NS).lt(nanos(5001))), Some(TimeRange { lo: i64::MIN, hi: 5000 }));
        assert_eq!(bound(column(col::TIMESTAMP_NS).lt_eq(nanos(5001))), Some(TimeRange { lo: i64::MIN, hi: 5001 }));
        assert_eq!(bound(column(col::TIMESTAMP_NS).gt(nanos(5001))), Some(TimeRange { lo: 5002, hi: i64::MAX }));
        assert_eq!(bound(column(col::TIMESTAMP_NS).gt_eq(nanos(5001))), Some(TimeRange { lo: 5001, hi: i64::MAX }));
        assert_eq!(bound(nanos(5001).gt(column(col::TIMESTAMP_NS))), Some(TimeRange { lo: i64::MIN, hi: 5000 }));
        assert_eq!(bound(column(col::TIMESTAMP_NS).lt(nanos(-999))), Some(TimeRange { lo: i64::MIN, hi: -1000 }));
        assert_eq!(bound(column(col::TIMESTAMP_NS).eq(nanos(5432))), None);
        assert_eq!(bound(column(col::TIMESTAMP_NS).not_eq(nanos(5432))), None);
        assert_eq!(bound(column(col::TIMESTAMP).gt_eq(at(5))), None);
        assert_eq!(bound(column(col::OBSERVED_TIMESTAMP_NS).lt(nanos(5001))), None);
        assert_eq!(bound(column(col::TIMESTAMP_NS).gt(nanos(i64::MAX))), None);
        assert_eq!(bound(column(col::TIMESTAMP_NS).lt(nanos(i64::MIN))), None);
        assert_eq!(of_nanoseconds(&column(col::TIMESTAMP_NS).not_eq(nanos(5000)), &schema), None);
        assert_eq!(of_nanoseconds(&column(col::TIMESTAMP).gt_eq(at(5)), &schema), None);
        assert_eq!(of_nanoseconds(&column(col::TIMESTAMP_NS).gt(nanos(i64::MAX)), &schema), None);
        assert_eq!(class(column(col::TIMESTAMP).gt(at(5))), Class::Time(TimeRange { lo: 6000, hi: i64::MAX }));
        assert_eq!(class(column(col::TIMESTAMP).lt_eq(at(5))), Class::Time(TimeRange { lo: i64::MIN, hi: 5999 }));
        assert_eq!(class(column(col::TIMESTAMP).lt(at(5))), Class::Time(TimeRange { lo: i64::MIN, hi: 4999 }));
        assert_eq!(class(at(5).lt(column(col::TIMESTAMP))), Class::Time(TimeRange { lo: 6000, hi: i64::MAX }));
        assert_eq!(class(column(col::SERVICE_NAME).eq(lit("cart"))), Class::Column);
        assert_eq!(class(column(col::SEVERITY_NUMBER).gt_eq(lit(13))), Class::Column);
        assert_eq!(class(column(col::SERVICE_NAME).like(lit("c%"))), Class::Other);

        // A table of spans lists its rows by trace: a trace asked for by its
        // id, or several, is found through each file's keys.
        let spans = Shape::Traces.schema();
        let keyed = |expr: Expr| classify(&expr, &spans, Indexed::WORDS.of_text("span_name").of_key(Some(col::TRACE_ID)));
        let id = |byte: u8| lit(ScalarValue::Binary(Some(vec![byte; 16])));
        assert_eq!(keyed(column(col::TRACE_ID).eq(id(1))), Class::Key(vec![vec![1; 16]]));
        assert_eq!(keyed(id(2).eq(column(col::TRACE_ID))), Class::Key(vec![vec![2; 16]]));
        assert_eq!(keyed(datafusion::logical_expr::cast(column(col::TRACE_ID), DataType::Binary).eq(id(1))), Class::Key(vec![vec![1; 16]]));
        assert_eq!(keyed(column(col::TRACE_ID).eq(lit(ScalarValue::FixedSizeBinary(16, Some(vec![4; 16]))))), Class::Key(vec![vec![4; 16]]));
        assert_eq!(keyed(column(col::TRACE_ID).in_list(vec![id(1), id(3)], false)), Class::Key(vec![vec![1; 16], vec![3; 16]]));
        assert_eq!(keyed(column(col::TRACE_ID).in_list(vec![id(1)], true)), Class::Other);
        assert_eq!(keyed(column(col::TRACE_ID).not_eq(id(1))), Class::Other);
        assert_eq!(keyed(column(col::SPAN_ID).eq(lit(ScalarValue::Binary(Some(vec![1; 8]))))), Class::Other);
        // In a table that does not, the rows are read for it.
        assert_eq!(classify(&column(col::TRACE_ID).eq(id(1)), &spans, Indexed::WORDS), Class::Other);

        // An index that holds the values of a column is asked which rows
        // hold one, and its answer needs no checking.
        let fields = Indexed::WORDS.with_fields(&[col::SERVICE_NAME, col::SEVERITY_TEXT]);
        assert!(fields.field(col::SERVICE_NAME) && fields.field(col::SEVERITY_TEXT) && !fields.field(col::SCOPE_NAME) && !fields.field(col::BODY));
        let with_fields = |expr: Expr| classify(&expr, &schema, fields);
        let value = |column: &str, value: &str| Node::Value { column: column.to_string(), value: value.to_string() };
        let not = |node: Node| Node::Not(Box::new(node));
        assert_eq!(with_fields(column(col::SERVICE_NAME).eq(lit("cart"))), Class::Text { node: value(col::SERVICE_NAME, "cart"), exact: true });
        assert_eq!(with_fields(lit("cart").eq(column(col::SERVICE_NAME))), Class::Text { node: value(col::SERVICE_NAME, "cart"), exact: true });
        assert_eq!(with_fields(column(col::SEVERITY_TEXT).not_eq(lit("INFO"))), Class::Text { node: not(value(col::SEVERITY_TEXT, "INFO")), exact: true });
        assert_eq!(
            with_fields(column(col::SEVERITY_TEXT).in_list(vec![lit("ERROR"), lit("FATAL")], false)),
            Class::Text { node: Node::Or(vec![value(col::SEVERITY_TEXT, "ERROR"), value(col::SEVERITY_TEXT, "FATAL")]), exact: true }
        );
        assert_eq!(with_fields(column(col::SEVERITY_TEXT).in_list(vec![lit("INFO")], true)), Class::Text { node: not(value(col::SEVERITY_TEXT, "INFO")), exact: true });
        assert_eq!(
            with_fields(column(col::SERVICE_NAME).eq(lit("cart")).and(call("word_terms", "error")).or(column(col::SEVERITY_TEXT).eq(lit("FATAL")))),
            Class::Text { node: Node::Or(vec![Node::And(vec![value(col::SERVICE_NAME, "cart"), all(&["error"])]), value(col::SEVERITY_TEXT, "FATAL")]), exact: true }
        );
        // Joined with a question the index only narrows, the whole is
        // checked again.
        assert_eq!(
            with_fields(column(col::SERVICE_NAME).eq(lit("cart")).and(call("word_phrase", "place order"))),
            Class::Text { node: Node::And(vec![value(col::SERVICE_NAME, "cart"), all(&["place", "order"])]), exact: false }
        );
        // A column whose values the index does not hold, a value too long to
        // be a term, a value that is not text, another comparison.
        assert_eq!(with_fields(column(col::SCOPE_NAME).eq(lit("cart"))), Class::Column);
        assert_eq!(with_fields(column(col::SERVICE_NAME).eq(lit("c".repeat(FIELD_VALUE_MAX + 1)))), Class::Column);
        assert_eq!(with_fields(column(col::SERVICE_NAME).eq(lit(5))), Class::Column);
        assert_eq!(with_fields(column(col::SERVICE_NAME).gt(lit("cart"))), Class::Column);
        assert_eq!(with_fields(column(col::SERVICE_NAME).in_list(vec![lit("cart"), lit(5)], false)), Class::Other);

        // An index that lists its rows by severity number is asked for the
        // rows of the numbers a comparison keeps, whichever way round it is
        // written.
        let levels = Indexed::POSITIONS.with_fields(&[SEVERITY_FIELD]);
        assert!(levels.severity && !Indexed::POSITIONS.severity && !fields.severity);
        let with_levels = |expr: Expr| classify(&expr, &schema, levels);
        let level = |values: &[&str]| Node::Or(values.iter().map(|v| value(SEVERITY_FIELD, v)).collect());
        assert_eq!(with_levels(column(col::SEVERITY_NUMBER).gt_eq(lit(22))), Class::Text { node: level(&["22", "23", "24", ">"]), exact: true });
        assert_eq!(with_levels(lit(22i64).lt_eq(column(col::SEVERITY_NUMBER))), Class::Text { node: level(&["22", "23", "24", ">"]), exact: true });
        assert_eq!(with_levels(column(col::SEVERITY_NUMBER).eq(lit(9))), Class::Text { node: value(SEVERITY_FIELD, "09"), exact: true });
        assert_eq!(with_levels(column(col::SEVERITY_NUMBER).not_eq(lit(9))), Class::Text { node: not(value(SEVERITY_FIELD, "09")), exact: true });
        assert_eq!(with_levels(column(col::SEVERITY_NUMBER).lt(lit(1))), Class::Text { node: level(&["<", "00"]), exact: true });
        assert_eq!(
            with_levels(call("word_terms", "error").and(column(col::SEVERITY_NUMBER).gt(lit(23)))),
            Class::Text { node: Node::And(vec![all(&["error"]), level(&["24", ">"])]), exact: true }
        );
        // A number the index does not list on its own is compared row by
        // row, as is text, and any number where the index has no such list.
        assert_eq!(with_levels(column(col::SEVERITY_NUMBER).gt_eq(lit(30))), Class::Column);
        assert_eq!(with_levels(column(col::SEVERITY_NUMBER).eq(lit("9"))), Class::Column);
        assert_eq!(with_fields(column(col::SEVERITY_NUMBER).gt_eq(lit(22))), Class::Column);
    }

    #[test]
    fn an_index_answer_is_cut_at_the_row_groups() {
        let (select, skip) = (RowSelector::select, RowSelector::skip);
        let selection = |selectors: Vec<RowSelector>| RowGroupAccess::Selection(RowSelection::from(selectors));
        let mut chosen = Bitmap::empty(10);
        for row in [0, 1, 4, 5, 6, 7] {
            chosen.set(row);
        }
        // Row groups of rows 0 to 2, none, 3, 4 to 7, 8 and 9.
        assert_eq!(
            row_group_accesses(&[3, 0, 1, 4, 2], Some(&chosen), &[]).unwrap(),
            vec![(selection(vec![select(2), skip(1)]), 2), (RowGroupAccess::Skip, 0), (RowGroupAccess::Skip, 0), (RowGroupAccess::Scan, 4), (RowGroupAccess::Skip, 0)]
        );
        assert_eq!(row_group_accesses(&[10], Some(&chosen), &[]).unwrap(), vec![(selection(vec![select(2), skip(2), select(4), skip(2)]), 6)]);
        assert_eq!(row_group_accesses(&[2, 4, 4], Some(&chosen), &[]).unwrap(), vec![(RowGroupAccess::Scan, 2), (selection(vec![skip(2), select(2)]), 2), (selection(vec![select(2), skip(2)]), 2)]);
        assert_eq!(row_group_accesses(&[3, 2], None, &[]).unwrap(), vec![(RowGroupAccess::Scan, 3), (RowGroupAccess::Scan, 2)]);
        // Row groups that will not be read: their chosen rows are counted
        // and no more, whether some of the rows are chosen or all.
        assert_eq!(
            row_group_accesses(&[3, 0, 1, 4, 2], Some(&chosen), &[true, true, true, true, false]).unwrap(),
            vec![(RowGroupAccess::Skip, 2), (RowGroupAccess::Skip, 0), (RowGroupAccess::Skip, 0), (RowGroupAccess::Skip, 4), (RowGroupAccess::Skip, 0)]
        );
        assert_eq!(row_group_accesses(&[2, 4, 4], Some(&chosen), &[false, true]).unwrap(), vec![(RowGroupAccess::Scan, 2), (RowGroupAccess::Skip, 2), (selection(vec![select(2), skip(2)]), 2)]);
        // An index of another file's rows.
        assert!(row_group_accesses(&[3, 2], Some(&chosen), &[]).is_err());
    }

    #[test]
    fn a_scan_of_every_row_says_how_many_they_are_and_between_which_times() {
        use arrow::datatypes::Field;
        let schema = Schema::new(vec![
            Field::new(col::TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
            Field::new(col::TIMESTAMP_NS, DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
        ]);
        // A time before 1970 rounds down, as the writer's microseconds do.
        let said = known(&schema, 12, (-1_500, 2_999));
        assert_eq!(said.num_rows, Precision::Exact(12));
        let zone = || Some("UTC".into());
        let (time, ns, body) = (&said.column_statistics[0], &said.column_statistics[1], &said.column_statistics[2]);
        assert_eq!((&time.min_value, &time.max_value), (&Precision::Exact(ScalarValue::TimestampMicrosecond(Some(-2), zone())), &Precision::Exact(ScalarValue::TimestampMicrosecond(Some(2), zone()))));
        assert_eq!((&ns.min_value, &ns.max_value), (&Precision::Exact(ScalarValue::Int64(Some(-1_500))), &Precision::Exact(ScalarValue::Int64(Some(2_999)))));
        assert_eq!((&time.null_count, &ns.null_count), (&Precision::Exact(0), &Precision::Exact(0)));
        // Nothing is said of any other column.
        assert_eq!((&body.min_value, &body.max_value, &body.null_count), (&Precision::Absent, &Precision::Absent, &Precision::Absent));
    }

    #[test]
    fn a_limit_takes_the_first_rows() {
        let (select, skip) = (RowSelector::select, RowSelector::skip);
        let selection = |selectors: Vec<RowSelector>| RowGroupAccess::Selection(RowSelection::from(selectors));
        let file = Arc::new(File { key: Path::from("f"), size: 1, rows: 30, min_ts_ns: 0, max_ts_ns: 1, index: None, tail: 0 });
        let unit = |row_group, access, rows| Unit { file: file.clone(), row_group, begins: 0, access, rows, times: None, footer: None };
        let units = || vec![unit(0, selection(vec![skip(2), select(3), skip(1), select(4)]), 7), unit(1, RowGroupAccess::Scan, 10), unit(2, RowGroupAccess::Scan, 10)];
        let read = |units: &[Unit]| units.iter().map(|u| (u.row_group, u.access.clone(), u.rows)).collect::<Vec<_>>();
        assert_eq!(read(&first_rows(units(), 4)), vec![(0, selection(vec![skip(2), select(3), skip(1), select(1), skip(3)]), 4)]);
        assert_eq!(read(&first_rows(units(), 7)), vec![(0, selection(vec![skip(2), select(3), skip(1), select(4)]), 7)]);
        assert_eq!(read(&first_rows(units(), 12)), vec![(0, selection(vec![skip(2), select(3), skip(1), select(4)]), 7), (1, selection(vec![select(5), skip(5)]), 5)]);
        assert_eq!(first_rows(units(), 100).len(), 3);
        assert!(first_rows(units(), 0).is_empty());
    }

    #[test]
    fn of_ties_at_the_bound_as_many_are_kept_as_the_sort_still_wants() {
        let file = Arc::new(File { key: Path::from("f"), size: 0, rows: 0, min_ts_ns: 0, max_ts_ns: 0, index: None, tail: 0 });
        let read = |row_group: usize, rows: &[(u64, i64)], most: u64, latest: bool| {
            let mut held = Counted::reading(most, latest, rows.len() as u64, count_of(&nobodys()));
            for &(place, time) in rows {
                held.read(place, time);
            }
            (Unit { file: file.clone(), row_group, begins: 0, access: RowGroupAccess::Scan, rows: rows.len() as u64, times: None, footer: None }, held.done())
        };
        let held = |read: &[(Unit, Counted)]| read.iter().map(|(_, kept)| kept.rows().to_vec()).collect::<Vec<_>>();
        // Five rows kept, the latest, and the bound at 7. Two rows are past it, so three of the six at it are wanted:
        // the two of the row groups that hold a row past it first, then one of the first other row group read.
        let latest = Newest { rows: 5, latest: true, finer: false, level_ns: 1 };
        let mut four = vec![read(0, &[(0, 7), (1, 7)], 5, true), read(1, &[(0, 7), (1, 9)], 5, true), read(2, &[(0, 7), (1, 7)], 5, true), read(3, &[(0, 8), (1, 7)], 5, true)];
        ties_wanted(&mut four, latest, 7);
        assert_eq!(held(&four), [vec![(0, 7)], vec![(0, 7), (1, 9)], vec![], vec![(0, 8), (1, 7)]]);
        // Asked again of what is left, nothing changes.
        ties_wanted(&mut four, latest, 7);
        assert_eq!(held(&four), [vec![(0, 7)], vec![(0, 7), (1, 9)], vec![], vec![(0, 8), (1, 7)]]);
        // The earliest: past the bound is before it.
        let earliest = Newest { rows: 2, latest: false, finer: false, level_ns: 1 };
        let mut two = vec![read(0, &[(0, 7), (1, 7)], 2, false), read(1, &[(0, 3), (1, 7)], 2, false)];
        ties_wanted(&mut two, earliest, 7);
        assert_eq!(held(&two), [vec![], vec![(0, 3), (1, 7)]]);
        // Every row at one time: as many as are kept, from the first row groups read.
        let mut level = vec![read(0, &[(0, 7), (1, 7)], 3, true), read(1, &[(0, 7), (1, 7)], 3, true), read(2, &[(0, 7), (1, 7)], 3, true)];
        ties_wanted(&mut level, Newest { rows: 3, latest: true, finer: false, level_ns: 1 }, 7);
        assert_eq!(held(&level), [vec![(0, 7), (1, 7)], vec![(0, 7)], vec![]]);
    }

    /// A count of what nobody's question holds, which refuses nothing.
    fn nobodys() -> Arc<dyn datafusion::execution::memory_pool::MemoryPool> {
        Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default())
    }

    /// A part of that count for a test's rows, with nothing counted yet.
    fn count_of(pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>) -> datafusion::execution::memory_pool::MemoryReservation {
        datafusion::execution::memory_pool::MemoryConsumer::new("the times of a test").register(pool)
    }

    /// What reads a row group's times takes the room that was counted for
    /// it ([`held_reading`]) before it reads a row, and holds that and no
    /// more to the last row: twice the rows the sort keeps, 64 where that
    /// is more, the row group's own where they are fewer. The count is its
    /// own part of what was asked for the round, and stays so when the row
    /// group is read. When the rows are cut to those held on, the count is
    /// of the room they have, and when they are let go nothing is counted.
    #[test]
    fn what_reads_a_row_groups_times_holds_the_room_that_was_counted_for_it() {
        let pool = nobodys();
        let round = count_of(&pool);
        for (rows, kept) in [(50u64, 5u64), (64, 5), (65, 5), (1_000, 5), (10, 100), (150, 100), (200, 100), (5_000, 100), (1, 1)] {
            let bytes = held_reading(rows, kept);
            round.try_grow(bytes).unwrap();
            let mut reading = Counted::reading(kept, true, rows, round.split(bytes));
            assert_eq!((reading.held(), round.size(), pool.reserved()), ((bytes, bytes), 0, bytes), "{rows} rows of which {kept} are kept, before one is read");
            for place in 0..rows {
                reading.read(place, (place % 7) as i64);
                assert_eq!(reading.held(), (bytes, bytes), "{rows} rows of which {kept} are kept, at row {place}");
            }
            let mut read = reading.done();
            assert!(read.held().0 <= bytes && read.held().1 == bytes && pool.reserved() == bytes, "{rows} rows of which {kept} are kept: {:?} when read", read.held());
            read.retain(|&(place, _)| place % 2 == 0);
            assert_eq!((read.held().1, pool.reserved()), (read.held().0, read.held().0), "{rows} rows of which {kept} are kept, cut to the rows held on");
            assert_eq!(read.held().0, read.rows().len() * 16);
            drop(read);
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// The times of one row group are taken from the batches of its time
    /// column in the order they come, each at its place among the rows
    /// read, and with a floor only those at it or past it. They are the
    /// row group's or they are nothing: batches that hold a row more or a
    /// row fewer than were chosen of it, or a row without a time, fail the
    /// reading, and no bound is found by them.
    #[tokio::test]
    async fn the_times_of_a_row_group_are_read_whole_or_the_reading_fails() {
        let pool = nobodys();
        let batches = |may_be_missing: bool, times: Vec<Vec<Option<i64>>>| -> SendableRecordBatchStream {
            let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(col::TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), may_be_missing)]));
            let batches: Vec<Result<RecordBatch>> = times.into_iter().map(|times| Ok(RecordBatch::try_new(schema.clone(), vec![Arc::new(arrow::array::TimestampMicrosecondArray::from(times).with_timezone("UTC"))]).unwrap())).collect();
            Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter(batches)))
        };
        let five = || vec![vec![Some(5), Some(9), Some(7)], vec![Some(9), Some(1)]];
        let latest = |rows| Newest { rows, latest: true, finer: false, level_ns: 1 };
        let reading = |most: u64, rows: u64| Counted::reading(most, true, rows, count_of(&pool));
        // The two latest of five rows in two batches, each at its place among the five.
        let read = read_times(batches(false, five()), 5, latest(2), None, reading(2, 5)).await.unwrap();
        assert_eq!(read.rows(), [(1, 9), (3, 9)]);
        // With a floor, the rows at it or past it, at the places they have among all five.
        let read = read_times(batches(false, five()), 5, latest(5), Some(7), reading(5, 5)).await.unwrap();
        assert_eq!(read.rows(), [(1, 9), (2, 7), (3, 9)]);
        // A row fewer than were chosen of the row group, and a row more.
        for chosen in [6, 4] {
            let said = read_times(batches(false, five()), chosen, latest(2), None, reading(2, chosen)).await.unwrap_err().to_string();
            assert!(said.contains(&format!("the times of 5 rows were read of a row group {chosen} rows were chosen of")), "{said}");
        }
        // A row without a time.
        let said = read_times(batches(true, vec![vec![Some(5), None, Some(7)]]), 3, latest(2), None, reading(2, 3)).await.unwrap_err().to_string();
        assert!(said.contains("rows of no time"), "{said}");
        // A column that may be without one and is not: its times are read.
        let read = read_times(batches(true, vec![vec![Some(5), Some(9), Some(7)]]), 3, latest(2), None, reading(2, 3)).await.unwrap();
        assert_eq!(read.rows(), [(1, 9), (2, 7)]);
    }

    /// At the end of what a time can be no time is past a bound, and no
    /// row group goes past it: none is read for its times in its turn.
    /// Where the sort tells rows at the bound apart the unread row groups
    /// are all handed back for the scan, which is given those that reach
    /// the bound; where rows at the bound are ties none of them is wanted,
    /// nor any row group of the question's other scans. One step from the
    /// end a row group still goes past the bound.
    #[test]
    fn at_the_end_of_time_nothing_goes_past_a_bound() {
        let file = Arc::new(File { key: Path::from("f"), size: 0, rows: 0, min_ts_ns: 0, max_ts_ns: 0, index: None, tail: 0 });
        let three = |times: [(i64, i64); 3]| -> Vec<(Unit, Option<Pages>)> {
            times.iter().enumerate().map(|(row_group, &times)| (Unit { file: file.clone(), row_group, begins: 0, access: RowGroupAccess::Scan, rows: 40, times: Some(times), footer: None }, None)).collect()
        };
        let which = |units: Vec<Unit>| units.iter().map(|unit| unit.row_group).collect::<Vec<_>>();
        let both = |(read, unread): (Vec<Unit>, Vec<Unit>)| (which(read), which(unread));
        let (latest, earliest) = (Newest { rows: 5, latest: true, finer: false, level_ns: 1 }, Newest { rows: 5, latest: false, finer: false, level_ns: 1 });
        let (last, first) = (i64::MAX, i64::MIN);
        // A bound with times past it: what goes past it is read, and what goes no further is handed
        // back where rows at the bound are told apart.
        assert_eq!(both(past_the_bound(three([(0, 60), (0, 50), (0, 40)]), latest, 50, true)), (vec![0], vec![1, 2]));
        assert_eq!(both(past_the_bound(three([(0, 60), (0, 50), (0, 40)]), latest, 50, false)), (vec![0], vec![]));
        assert_eq!(both(past_the_bound(three([(40, 90), (50, 90), (60, 90)]), earliest, 50, true)), (vec![0], vec![1, 2]));
        // The latest time there is, and the earliest.
        assert_eq!(both(past_the_bound(three([(0, last), (0, last), (0, 40)]), latest, last, true)), (vec![], vec![0, 1, 2]));
        assert_eq!(both(past_the_bound(three([(0, last), (0, last), (0, 40)]), latest, last, false)), (vec![], vec![]));
        assert_eq!(both(past_the_bound(three([(first, 9), (first, 9), (5, 9)]), earliest, first, true)), (vec![], vec![0, 1, 2]));
        assert_eq!(both(past_the_bound(three([(first, 9), (first, 9), (5, 9)]), earliest, first, false)), (vec![], vec![]));
        // One before the latest: the row group that reaches the latest goes past it.
        assert_eq!(both(past_the_bound(three([(0, last), (0, last - 1), (0, 40)]), latest, last - 1, false)), (vec![0], vec![]));
        assert_eq!(both(past_the_bound(three([(0, last), (0, last - 1), (0, 40)]), latest, last - 1, true)), (vec![0], vec![1, 2]));
        // The row groups of the question's other scans: what reaches the bound where its rows are told
        // apart, what goes past it where they are ties, and at the end nothing does.
        assert_eq!(which(beside_the_bound(three([(0, 60), (0, 50), (0, 40)]), latest, 50, true)), [0, 1]);
        assert_eq!(which(beside_the_bound(three([(0, 60), (0, 50), (0, 40)]), latest, 50, false)), [0]);
        assert_eq!(which(beside_the_bound(three([(0, last), (0, last), (0, 40)]), latest, last, true)), [0, 1]);
        assert!(beside_the_bound(three([(0, last), (0, last), (0, 40)]), latest, last, false).is_empty());
        assert_eq!(which(beside_the_bound(three([(first, 9), (first, 9), (5, 9)]), earliest, first, true)), [0, 1]);
        assert!(beside_the_bound(three([(first, 9), (first, 9), (5, 9)]), earliest, first, false).is_empty());
    }

    /// No times are read first of a table whose time column may be without
    /// a value in a row, whatever its row groups are: of one whose rows all
    /// have a time, the row groups that end latest.
    #[test]
    fn no_times_are_read_first_where_a_row_may_be_without_a_time() {
        let file = Arc::new(File { key: Path::from("f"), size: 0, rows: 0, min_ts_ns: 0, max_ts_ns: 0, index: None, tail: 0 });
        let units: Vec<Unit> = (0..6).map(|row_group| Unit { file: file.clone(), row_group, begins: 0, access: RowGroupAccess::Scan, rows: 40, times: Some((0, 10 * row_group as i64)), footer: None }).collect();
        let time = |may_be_missing: bool| arrow::datatypes::Field::new(col::TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), may_be_missing);
        let latest = Newest { rows: 5, latest: true, finer: false, level_ns: 1 };
        assert_eq!(first_read_of(&time(false), &units, latest), Some((vec![5, 4, 3, 2, 1, 0], 4)));
        assert_eq!(first_read_of(&time(true), &units, latest), None);
    }

    #[test]
    fn a_round_is_of_no_more_row_groups_than_planning_may_hold_the_times_of() {
        // Up to 8,192 rows kept, a round is of as many row groups as a scan has streams.
        assert_eq!((a_round_of(128, 5), a_round_of(128, 100), a_round_of(128, 8_192), a_round_of(16, 100)), (128, 128, 128, 16));
        // Past that, of as many as hold 32 MiB at 32 bytes a row kept, and of one at the least.
        assert_eq!((a_round_of(128, 8_193), a_round_of(128, 100_000), a_round_of(128, 1_000_000), a_round_of(128, u64::MAX)), (127, 10, 1, 1));
        assert_eq!((a_round_of(0, 5), a_round_of(128, 0)), (1, 128));
        // What goes past a time is the next time on the side kept, where there is one.
        let (latest, earliest) = (Newest { rows: 1, latest: true, finer: false, level_ns: 1 }, Newest { rows: 1, latest: false, finer: false, level_ns: 1 });
        assert_eq!((latest.past(7), earliest.past(7), latest.past(i64::MAX), earliest.past(i64::MIN)), (Some(8), Some(6), None, None));
    }

    #[test]
    fn the_row_groups_read_first_for_their_times_are_those_that_end_latest() {
        let file = Arc::new(File { key: Path::from("f"), size: 0, rows: 0, min_ts_ns: 0, max_ts_ns: 0, index: None, tail: 0 });
        let unit = |row_group: usize, times: Option<(i64, i64)>, rows: u64| Unit { file: file.clone(), row_group, begins: 0, access: RowGroupAccess::Scan, rows, times, footer: None };
        let (latest, earliest) = (|rows| Newest { rows, latest: true, finer: false, level_ns: 1 }, |rows| Newest { rows, latest: false, finer: false, level_ns: 1 });
        // Six row groups that span one another, ten rows each, as a table gives them.
        let six = || vec![unit(0, Some((0, 95)), 10), unit(1, Some((5, 99)), 10), unit(2, Some((2, 90)), 10), unit(3, Some((9, 97)), 10), unit(4, Some((1, 99)), 10), unit(5, Some((7, 60)), 10)];
        // Two are read first, the two that end latest: of two that end together, the one the table gave first.
        assert_eq!(first_read(&six(), latest(5), 2, 4), Some((vec![1, 4, 3, 0, 2, 5], 2)));
        // The earliest are in those that begin earliest.
        assert_eq!(first_read(&six(), earliest(5), 2, 4), Some((vec![0, 4, 2, 1, 5, 3], 2)));
        // As many as hold the rows kept, where that is more: 25 rows are in three row groups, 31 in four.
        assert_eq!(first_read(&six(), latest(25), 2, 4).map(|(_, first)| first), Some(3));
        assert_eq!(first_read(&six(), latest(30), 2, 4).map(|(_, first)| first), Some(3));
        assert_eq!(first_read(&six(), latest(31), 2, 4).map(|(_, first)| first), Some(4));
        // In more row groups than are read first at the most: none is read.
        assert_eq!(first_read(&six(), latest(41), 2, 4), None);
        assert_eq!(first_read(&six(), latest(31), 2, 3), None);
        // No more of them than there are.
        assert_eq!(first_read(&six(), latest(5), 8, 8).map(|(_, first)| first), Some(6));
        // Every row is kept, or more rows than there are, or none: nothing to find.
        assert_eq!(first_read(&six(), latest(60), 2, 8), None);
        assert_eq!(first_read(&six(), latest(61), 2, 8), None);
        assert_eq!(first_read(&six(), latest(0), 2, 8), None);
        assert_eq!(first_read(&[], latest(5), 2, 8), None);
        // A row group whose footer does not say its times, wherever it is: none is read.
        let mut unsaid = six();
        unsaid[5].times = None;
        assert_eq!(first_read(&unsaid, latest(5), 2, 4), None);
        assert_eq!(first_read(&unsaid, earliest(5), 2, 4), None);
        // And one that is only counted.
        let mut counted = six();
        counted[0].access = RowGroupAccess::Skip;
        assert_eq!(first_read(&counted, latest(5), 2, 4), None);
    }

    #[test]
    fn the_newest_rows_need_only_the_row_groups_that_reach_them() {
        let file = Arc::new(File { key: Path::from("f"), size: 0, rows: 0, min_ts_ns: 0, max_ts_ns: 0, index: None, tail: 0 });
        let unit = |row_group: usize, times: Option<(i64, i64)>, rows: u64| Unit { file: file.clone(), row_group, begins: 0, access: RowGroupAccess::Scan, rows, times, footer: None };
        let kept = |units: Vec<Unit>, newest: Newest| within_reach(units, Vec::new(), newest).0.iter().map(|unit| unit.row_group).collect::<Vec<usize>>();
        let (latest, earliest) = (|rows| Newest { rows, latest: true, finer: false, level_ns: 1 }, |rows| Newest { rows, latest: false, finer: false, level_ns: 1 });
        // Four row groups whose times overlap, as the files of one commit do.
        let four = || vec![unit(0, Some((0, 50)), 10), unit(1, Some((20, 70)), 10), unit(2, Some((40, 90)), 10), unit(3, Some((60, 100)), 10)];
        // The latest ten are at or after 60, where the last row group begins: the first stops short of it.
        assert_eq!(kept(four(), latest(10)), vec![1, 2, 3]);
        // Eleven need the row group that begins at 40, and every one reaches 40.
        assert_eq!(kept(four(), latest(11)), vec![0, 1, 2, 3]);
        // The earliest ten are at or before 50, where the first row group ends.
        assert_eq!(kept(four(), earliest(10)), vec![0, 1, 2]);
        // More rows than there are: all of them.
        assert_eq!(kept(four(), latest(41)), vec![0, 1, 2, 3]);
        // A row group that does not say its times keeps them all.
        let mut silent = four();
        silent[3].times = None;
        assert_eq!(kept(silent, latest(10)), vec![0, 1, 2, 3]);
        // A row group that ends exactly at the time is kept: its last row may tie.
        assert_eq!(kept(vec![unit(0, Some((0, 60)), 5), unit(1, Some((60, 100)), 10)], latest(10)), vec![0, 1]);

        // Row groups a time range ends within: their rows may be outside it,
        // so they count for nothing towards the time, and one is read only
        // when it reaches the time the others give.
        let both = |units: Vec<Unit>, checked: Vec<Unit>, newest: Newest| {
            let (units, checked) = within_reach(units, checked, newest);
            (units.iter().map(|unit| unit.row_group).collect::<Vec<usize>>(), checked.iter().map(|unit| unit.row_group).collect::<Vec<usize>>())
        };
        let cut = || vec![unit(4, Some((0, 55)), 1000), unit(5, Some((90, 200)), 1000), unit(6, None, 1000)];
        // The latest ten are at or after 60: the one that ends at 55 is left, the one that reaches 200 and the one that does not say are read.
        assert_eq!(both(four(), cut(), latest(10)), (vec![1, 2, 3], vec![5, 6]));
        // With no time to go by, every one of them is read.
        assert_eq!(both(four(), cut(), latest(41)), (vec![0, 1, 2, 3], vec![4, 5, 6]));
        assert_eq!(both(Vec::new(), cut(), latest(10)), (vec![], vec![4, 5, 6]));
    }

    #[test]
    fn the_newest_rows_need_only_the_pages_that_reach_them() {
        let file = Arc::new(File { key: Path::from("f"), size: 0, rows: 0, min_ts_ns: 0, max_ts_ns: 0, index: None, tail: 0 });
        // Row groups of four pages of ten rows, in the order of some other
        // column: every page spans most of the row group's time.
        let pages = |times: [(i64, i64); 4]| Pages { pages: times.iter().enumerate().map(|(i, &times)| PageTimes { first_row: i as u64 * 10, rows: 10, times }).collect(), group_rows: 40 };
        let unit = |row_group: usize, access: RowGroupAccess, rows: u64| Unit { file: file.clone(), row_group, begins: 0, access, rows, times: Some((0, 100)), footer: None };
        let two = || vec![(unit(0, RowGroupAccess::Scan, 40), Some(pages([(0, 100), (5, 90), (10, 95), (20, 99)]))), (unit(1, RowGroupAccess::Scan, 40), Some(pages([(1, 98), (2, 97), (3, 50), (4, 96)])))];
        let (latest, earliest) = (|rows| Newest { rows, latest: true, finer: false, level_ns: 1 }, |rows| Newest { rows, latest: false, finer: false, level_ns: 1 });
        let selectors = |unit: &Unit| match &unit.access {
            RowGroupAccess::Selection(selection) => selection.iter().map(|selector| (selector.skip, selector.row_count)).collect::<Vec<_>>(),
            RowGroupAccess::Scan => vec![(false, unit.rows as usize)],
            RowGroupAccess::Skip => vec![],
        };
        // Every page holds a row at its latest time: the latest three rows
        // are at or after 98, the third of those times.
        assert_eq!(page_bound(&two(), latest(3)), Some(98));
        let kept = pages_within_reach(two(), latest(3), 98);
        assert_eq!(kept.iter().map(|unit| (unit.row_group, unit.rows, selectors(unit))).collect::<Vec<_>>(), vec![(0, 20, vec![(false, 10), (true, 20), (false, 10)]), (1, 10, vec![(false, 10), (true, 30)])]);
        // The latest five: at or after 96, which five pages reach.
        assert_eq!(page_bound(&two(), latest(5)), Some(96));
        assert_eq!(pages_within_reach(two(), latest(5), 96).iter().map(|unit| (unit.row_group, unit.rows)).collect::<Vec<_>>(), vec![(0, 20), (1, 30)]);
        // More than a row a page: the rest of a page's rows are known only to be at or after its earliest time.
        assert_eq!(page_bound(&two(), latest(9)), Some(20));
        assert_eq!(page_bound(&two(), latest(80)), Some(0));
        assert_eq!(page_bound(&two(), latest(81)), None);
        // The earliest three are at or before 2.
        assert_eq!(page_bound(&two(), earliest(3)), Some(2));
        assert_eq!(pages_within_reach(two(), earliest(3), 2).iter().map(|unit| (unit.row_group, unit.rows)).collect::<Vec<_>>(), vec![(0, 10), (1, 20)]);

        // Rows an index chose: five of the page that ends at 99, and the
        // row at 99 may not be one of them, so they count from 20.
        let chosen = || RowGroupAccess::Selection(RowSelection::from(vec![RowSelector::skip(8), RowSelector::select(4), RowSelector::skip(20), RowSelector::select(5), RowSelector::skip(3)]));
        let some = || vec![(unit(0, chosen(), 9), Some(pages([(0, 100), (5, 90), (10, 95), (20, 99)])))];
        assert_eq!(some()[0].1.as_ref().unwrap().chosen(&chosen()), vec![2, 2, 0, 5]);
        assert_eq!(page_bound(&some(), latest(5)), Some(20));
        assert_eq!(page_bound(&some(), latest(6)), Some(5));
        // Past 96 only the two pages that reach it, and of them the rows chosen.
        let kept = pages_within_reach(some(), latest(5), 96);
        assert_eq!(kept.iter().map(|unit| (unit.rows, selectors(unit))).collect::<Vec<_>>(), vec![(7, vec![(true, 8), (false, 2), (true, 22), (false, 5), (true, 3)])]);
        // Every page with a chosen row reaches 20: nothing changes.
        let kept = pages_within_reach(some(), latest(5), 5);
        assert_eq!(kept.iter().map(|unit| (unit.rows, selectors(unit))).collect::<Vec<_>>(), vec![(9, vec![(true, 8), (false, 4), (true, 20), (false, 5), (true, 3)])]);
        // No page reaches: the row group is not read.
        assert!(pages_within_reach(some(), latest(5), 101).is_empty());

        // A row group whose pages are not known is one stretch of its times, and stays whole.
        let plain = || vec![(unit(0, RowGroupAccess::Scan, 40), None), (unit(1, RowGroupAccess::Scan, 40), Some(pages([(1, 98), (2, 97), (3, 50), (4, 96)])))];
        assert_eq!(page_bound(&plain(), latest(3)), Some(96));
        assert_eq!(pages_within_reach(plain(), latest(3), 96).iter().map(|unit| (unit.row_group, unit.rows)).collect::<Vec<_>>(), vec![(0, 40), (1, 30)]);
        let mut silent = plain();
        silent[0].0.times = None;
        assert_eq!(page_bound(&silent, latest(3)), None);
        assert_eq!(pages_within_reach(silent, latest(3), 99).iter().map(|unit| (unit.row_group, unit.rows)).collect::<Vec<_>>(), vec![(0, 40)]);
    }

    #[test]
    fn a_row_group_lies_in_a_time_range_outside_it_or_across_an_end() {
        // From 5,000 to 9,999 nanoseconds, and times in microseconds.
        let range = TimeRange { lo: 5_000, hi: 9_999 };
        assert_eq!(range.place((5, 9), 1_000), Place::Inside);
        assert_eq!(range.place((5, 10), 1_000), Place::Cut);
        assert_eq!(range.place((4, 9), 1_000), Place::Cut);
        assert_eq!(range.place((0, 4), 1_000), Place::Outside);
        assert_eq!(range.place((10, 20), 1_000), Place::Outside);
        assert_eq!(range.place((0, 20), 1_000), Place::Cut);
        // The same times in nanoseconds are all before the range.
        assert_eq!(range.place((5, 9), 1), Place::Outside);
        // A range that ends inside a microsecond ends within the row group
        // whose last rows are in that microsecond, and one that begins
        // inside a microsecond does not leave such a row group outside: a
        // row of it may be on either side of the number.
        let range = TimeRange { lo: 5_500, hi: 9_499 };
        assert_eq!(range.place((6, 8), 1_000), Place::Inside);
        assert_eq!(range.place((6, 9), 1_000), Place::Cut);
        assert_eq!(range.place((5, 8), 1_000), Place::Cut);
        assert_eq!(range.place((0, 5), 1_000), Place::Cut);
        assert_eq!(range.place((0, 4), 1_000), Place::Outside);
        assert_eq!(range.place((9, 20), 1_000), Place::Cut);
        assert_eq!(range.place((10, 20), 1_000), Place::Outside);
        // In nanoseconds a time is one nanosecond, and nothing is added.
        assert_eq!(range.place((5_500, 9_499), 1), Place::Inside);
        assert_eq!(range.place((5_500, 9_500), 1), Place::Cut);
        assert_eq!(range.place((9_500, 9_600), 1), Place::Outside);
        // No range at all holds any times, however far off.
        assert_eq!(TimeRange::ALL.place((i64::MIN / 2, i64::MAX / 2), 1_000), Place::Inside);
    }

    #[test]
    fn the_newest_rows_need_only_the_files_that_reach_them() {
        // Stretches of time and the rows each holds, newest first.
        let stretches = [(90, 100, 5), (70, 95, 10), (60, 80, 100), (10, 50, 1000)];
        let latest = |rows| Newest { rows, latest: true, finer: false, level_ns: 1 };
        let earliest = |rows| Newest { rows, latest: false, finer: false, level_ns: 1 };
        // Five rows are at 90 or later, fifteen at 70 or later.
        assert_eq!(latest(5).bound(stretches.into_iter()), Some(90));
        assert_eq!(latest(6).bound(stretches.into_iter()), Some(70));
        assert_eq!(latest(15).bound(stretches.into_iter()), Some(70));
        assert_eq!(latest(16).bound(stretches.into_iter()), Some(60));
        assert_eq!(latest(1115).bound(stretches.into_iter()), Some(10));
        assert_eq!(latest(1116).bound(stretches.into_iter()), None);
        // The stretch that ends at 95 may hold a row later than 90, the one that ends at 80 cannot.
        assert!(latest(5).reaches((70, 95), 90) && latest(5).reaches((90, 100), 90) && !latest(5).reaches((60, 80), 90));
        // The earliest: a thousand rows are at 50 or before.
        assert_eq!(earliest(1000).bound(stretches.into_iter()), Some(50));
        assert_eq!(earliest(1001).bound(stretches.into_iter()), Some(80));
        assert_eq!(earliest(1116).bound(stretches.into_iter()), None);
        assert!(earliest(1000).reaches((10, 50), 50) && earliest(1000).reaches((50, 80), 50) && !earliest(1000).reaches((60, 80), 50));
        // Times at both ends of what a column can hold.
        let wide = [(i64::MIN, i64::MAX, 1), (i64::MIN, -1, 1)];
        assert_eq!(latest(2).bound(wide.into_iter()), Some(i64::MIN));
        assert_eq!(earliest(2).bound(wide.into_iter()), Some(i64::MAX));
        assert_eq!(earliest(1).bound(wide.into_iter()), Some(-1));
    }

    #[test]
    fn times_are_counted_by_their_minutes() {
        use arrow::array::{Array, TimestampMicrosecondArray};
        // Two rows in the minute before 1970, three in its first, one an hour on.
        let times = TimestampMicrosecondArray::from(vec![-2, -1, 0, 1, 59_999_999, 3_600_000_000]).with_timezone("UTC");
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(col::TIMESTAMP, times.data_type().clone(), false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(times)]).unwrap();
        let (mut tally, mut totals) = (MinuteTally::default(), HashMap::new());
        tally.add(&batch).unwrap();
        tally.add(&batch).unwrap();
        tally.into_totals(&mut totals).unwrap();
        let by_minute: BTreeMap<i64, u64> = totals.iter().map(|(value, rows)| (value_minute(&value[0]).unwrap(), *rows)).collect();
        assert_eq!(by_minute, BTreeMap::from([(-1, 4), (0, 6), (60, 2)]));
    }

    #[test]
    fn rows_are_counted_by_their_values() {
        // Runs of the same values, a value that comes back, an empty one,
        // and two rows that differ only in where one value ends.
        let services = StringArray::from(vec!["cart", "cart", "cart", "pay", "cart", "", "ab", "a"]);
        let levels = StringArray::from(vec!["INFO", "INFO", "ERROR", "INFO", "INFO", "", "c", "bc"]);
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new("service", DataType::Utf8, false), arrow::datatypes::Field::new("level", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(services), Arc::new(levels)]).unwrap();
        // Counted by two tasks, each with a tally of its own, into totals
        // that hold rows from an index already.
        let mut totals: HashMap<Vec<String>, u64> = HashMap::from([(vec!["cart".to_string(), "INFO".to_string()], 10)]);
        for _ in 0..2 {
            let mut tally = ValueTally::default();
            tally.add(&batch).unwrap();
            tally.add(&batch).unwrap();
            tally.into_totals(&mut totals).unwrap();
        }
        let of = |service: &str, level: &str| totals.get(&vec![service.to_string(), level.to_string()]).copied();
        assert_eq!((of("cart", "INFO"), of("cart", "ERROR"), of("pay", "INFO")), (Some(22), Some(4), Some(4)));
        assert_eq!((of("", ""), of("ab", "c"), of("a", "bc"), of("a", "c")), (Some(4), Some(4), Some(4), None));
        assert_eq!(totals.len(), 6);
        // No column at all: every row is counted under no value.
        let none = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &RecordBatchOptions::new().with_row_count(Some(3))).unwrap();
        let (mut tally, mut totals) = (ValueTally::default(), HashMap::new());
        tally.add(&none).unwrap();
        tally.into_totals(&mut totals).unwrap();
        assert_eq!(totals, HashMap::from([(Vec::new(), 3)]));
    }

    #[tokio::test]
    async fn asks_come_back_in_order_and_a_slow_one_holds_back_none() {
        // Twelve asks, three at a time. The first does not finish until the
        // last has started, which asks let through only as the earliest
        // finishes would never see.
        let started = Arc::new(AtomicU64::new(0));
        let asks = futures::stream::iter((0..12u64).map(|n| {
            let started = started.clone();
            async move {
                started.fetch_add(1, Relaxed);
                while n == 0 && started.load(Relaxed) < 12 {
                    tokio::task::yield_now().await;
                }
                Ok::<_, DataFusionError>(n * 10)
            }
        }));
        let out = tokio::time::timeout(std::time::Duration::from_secs(20), in_order(asks, 3)).await.expect("the first ask holds back the rest").unwrap();
        assert_eq!(out, (0..12).map(|n| n * 10).collect::<Vec<u64>>());
        let failing = futures::stream::iter((0..4u64).map(|n| async move { if n == 2 { Err(DataFusionError::Internal("no".into())) } else { Ok(n) } }));
        assert!(in_order(failing, 2).await.is_err());
    }

    /// A row at a time, as a question about minutes lists it or does not.
    fn lists(node: &Node, time: i64) -> bool {
        match node {
            Node::Between { column, from, to } => {
                assert_eq!(column, MINUTE_FIELD);
                (from.as_str()..to.as_str()).contains(&minute_value(time.div_euclid(MINUTE_NS)).as_str())
            }
            Node::Or(children) => children.iter().any(|child| lists(child, time)),
            Node::Not(child) => !lists(child, time),
            other => panic!("{other:?} is no question about minutes"),
        }
    }

    #[test]
    fn a_time_range_is_asked_of_a_file_by_its_minutes() {
        let file = |min, max| File { key: Path::from("f"), size: 1, rows: 1_000_000, min_ts_ns: min, max_ts_ns: max, index: None, tail: 0 };
        let between = |from: i64, to: i64| Node::Between { column: MINUTE_FIELD.to_string(), from: minute_value(from), to: minute_value(to) };
        let (minute, second, micro) = (MINUTE_NS, 1_000_000_000i64, 1000i64);
        let start = 29_000_000i64;
        let base = start * minute;

        // An hour of a file of ten: its sixty minutes, and no time to read.
        let ten_hours = file(base + 5 * micro, base + 600 * minute - micro);
        let hour = TimeRange { lo: base + 120 * minute, hi: base + 180 * minute - 1 };
        assert_eq!(ByMinute::of(hour, &ten_hours), Some(ByMinute { sure: Some(between(start + 120, start + 180)), edge: None, listed: 60, inside: 60, minutes: 600 }));
        // All of it but the first hour and a half: the other minutes are
        // fewer, and the minute the range starts within is read.
        let most = TimeRange { lo: base + 90 * minute + 30 * second, hi: i64::MAX };
        let others = Node::Or(vec![between(start, start + 90), between(start + 90, start + 91)]);
        assert_eq!(ByMinute::of(most, &ten_hours), Some(ByMinute { sure: Some(Node::Not(Box::new(others))), edge: Some(between(start + 90, start + 91)), listed: 91, inside: 510, minutes: 600 }));
        // A range within one minute: nothing is sure.
        let within = TimeRange { lo: base + 7 * minute + second, hi: base + 7 * minute + 2 * second };
        assert_eq!(ByMinute::of(within, &ten_hours), Some(ByMinute { sure: None, edge: Some(between(start + 7, start + 8)), listed: 1, inside: 1, minutes: 600 }));
        // A range that holds the file, one that misses it, one the wrong way
        // round, a file that does not say its times and one of too many
        // minutes on both sides of the range.
        assert_eq!(ByMinute::of(TimeRange::ALL, &ten_hours), None);
        assert_eq!(ByMinute::of(TimeRange { lo: base + 601 * minute, hi: i64::MAX }, &ten_hours), None);
        assert_eq!(ByMinute::of(TimeRange { lo: base + 180 * minute, hi: base + 120 * minute }, &ten_hours), None);
        assert_eq!(ByMinute::of(hour, &file(i64::MIN, i64::MAX)), None);
        let long = file(base, base + 400_000 * minute);
        assert_eq!(ByMinute::of(TimeRange { lo: base + 150_000 * minute, hi: base + 300_000 * minute - 1 }, &long), None);
        assert_eq!(ByMinute::of(TimeRange { lo: base + 10_000 * minute, hi: base + 30_000 * minute - 1 }, &long).map(|ask| ask.listed), Some(20_000));
        assert!(ByMinute::of(TimeRange { lo: base + 10_000 * minute, hi: base + 10_060 * minute - 1 }, &long).is_some());

        // Whatever the range and the file, a row the questions call sure is
        // in the range, and a row in the range is sure or in a minute whose
        // times are read, never both.
        for (min, max) in [(base + 5 * micro, base + 10 * minute + 7 * micro), (base, base + 3 * minute - micro), (base + 30 * second, base + 500 * minute), (base + minute - micro, base + minute), (base + 40 * second, base + 50 * second)] {
            let f = file(min, max);
            let mut times = vec![min, max];
            let mut at = min - min.rem_euclid(minute);
            while at <= max {
                times.extend([at, at + micro, at + 30 * second, at + minute - micro].into_iter().filter(|time| (min..=max).contains(time)));
                at += minute;
            }
            let ends = [min, max, base + minute, base + 2 * minute, base + 5 * minute + 30 * second, base + 7 * minute, base + 45 * second];
            for lo in ends.iter().flat_map(|end| [end - 1, *end, end + micro]).chain([i64::MIN]) {
                for hi in ends.iter().flat_map(|end| [end - micro, end - 1, *end, end + 999]).chain([i64::MAX]) {
                    let time = TimeRange { lo, hi };
                    let Some(ask) = ByMinute::of(time, &f) else {
                        assert!(lo > hi || !time.overlaps(&f) || time.holds(&f), "{time:?} of {min} to {max}");
                        continue;
                    };
                    assert!(time.overlaps(&f) && !time.holds(&f), "{time:?} of {min} to {max}");
                    for &at in &times {
                        let sure = ask.sure.as_ref().is_some_and(|node| lists(node, at));
                        let edge = ask.edge.as_ref().is_some_and(|node| lists(node, at));
                        let within = lo <= at && at <= hi;
                        assert!(!(sure && edge) && (!sure || within) && (!within || sure || edge), "{time:?} of {min} to {max}: a row at {at} is sure {sure}, at an end {edge}");
                    }
                }
            }
        }

        // Asking pays when it reads less than the rows' times would.
        // What asking saves: a tenth of a million rows are listed here, at
        // two bytes each beside some of the dictionary and its entries for
        // sixty minutes, and a page of times is saved for each page that
        // would be read.
        let ask = ByMinute::of(hour, &ten_hours).unwrap();
        let asking = 100_000 * MINUTE_ROW_BYTES + MINUTE_GROUP_BYTES + 60 * MINUTE_TERM_BYTES;
        assert_eq!(ask.saves(&ten_hours, 1_000_000, 51, false), 51 * TIME_PAGE_BYTES - asking);
        assert_eq!((ask.saves(&ten_hours, 300, 3, false), ask.saves(&ten_hours, 300, 2, false)), (3 * TIME_PAGE_BYTES - asking, 0));
        // Rows that are read anyway must be few to the page.
        assert_eq!((ask.saves(&ten_hours, 1_000_000, 51, true), ask.saves(&ten_hours, 8000, 51, true)), (0, 51 * TIME_PAGE_BYTES - asking));
        // The pages read for a file's times: those its chosen rows lie in,
        // of the row groups the range ends within.
        let groups = [(40_000, Place::Cut), (40_000, Place::Inside), (30_000, Place::Cut), (5_000, Place::Outside)];
        let mut rows = Bitmap::empty(115_000);
        [0, 39_999, 50_000, 80_000, 112_000].into_iter().for_each(|row| rows.set(row));
        assert_eq!((cut_pages(&groups, None), cut_pages(&groups, Some(&rows)), cut_pages(&groups, Some(&Bitmap::empty(115_000)))), (4, 3, 0));
        rows.set(109_999);
        assert_eq!(cut_pages(&groups, Some(&rows)), 4);
    }

    /// A file of a few kilobytes whose rows each say the same megabyte is
    /// read, as few rows at a time as a column can hold, by every road:
    /// those of 1.0.1 and earlier were made by requests of a kilobyte, and
    /// no question of that column was answered from then on.
    #[tokio::test(flavor = "multi_thread")]
    async fn rows_that_say_long_things_once_are_read() {
        let rows = crate::short::tests::of_a_long_value(0..2_100);
        let dir = std::env::temp_dir().join(format!("siglake-wide-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = crate::short::tests::made(&dir, "wide").await;
        crate::short::tests::put_as(&store, &mut table, "wide0", &rows, Shape::Otel, false, &siglake::parquet_out::ParquetOptions::default()).await;
        let (beside, store, mut other) = crate::short::tests::made(&dir, "other").await;
        crate::short::tests::put_as(&store, &mut other, "f0", &crate::short::tests::records(0, 3_000, "prompt"), Shape::Otel, true, &siglake::parquet_out::ParquetOptions::default()).await;
        let engine = crate::Engine::with_catalog(&[("wide".to_string(), location), ("other".to_string(), beside)], &crate::Options::default(), None).unwrap();
        for (sql, answer) in [
            ("select count(*) as n, max(length(resource_attributes['k'])) as l from wide", r#"[{"n":2100,"l":1048576}]"#),
            // Through a step that puts rows together before it hands them on: a filter, and a join.
            ("select count(*) as n, sum(length(resource_attributes['k'])) as l from wide where random() < 2", r#"[{"n":2100,"l":2202009600}]"#),
            ("select count(*) as n, sum(length(resource_attributes['k'])) as l from wide join (values ('record'), ('other')) as few(says) on substr(body, 1, 6) = says", r#"[{"n":2100,"l":2202009600}]"#),
            ("select count(*) as n from wide where length(resource_attributes['k']) > 5", r#"[{"n":2100}]"#),
            ("select body, length(resource_attributes['k']) as l from wide order by timestamp_ns desc limit 1", r#"[{"body":"record 2099","l":1048576}]"#),
            ("select length(resource_attributes['k']) as l from wide where body = 'record 7'", r#"[{"l":1048576}]"#),
            ("select count(*) as n from wide where body like 'record %'", r#"[{"n":2100}]"#),
        ] {
            let said = engine.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err:#}")).to_json().unwrap();
            let said: serde_json::Value = serde_json::from_str(&said).unwrap();
            assert_eq!(said["rows"], serde_json::from_str::<serde_json::Value>(answer).unwrap(), "{sql}");
        }
        // The steps put as many of them together as hold 32 MiB, and as many
        // rows as ever where the long column is not read.
        let (rows, kept, _) = run_with(&engine, "select distinct resource_attributes['k'] as k from wide order by k limit 20").await;
        assert!(rows == 32 && !kept.is_empty(), "{rows}, {kept:?}");
        let (rows, kept, _) = run_with(&engine, "select distinct body from wide order by body limit 20").await;
        assert!(rows == READ_ROWS && !kept.is_empty(), "{rows}, {kept:?}");
        // Another table beside it goes by its own rows, whatever puts the two together; so does this one.
        let long = "select length(resource_attributes['k']) as l from wide where random() < 2";
        for sql in [
            format!("select count(*) as n, (select max(l) from ({long})) as l from (select row_number() over (partition by service_name order by timestamp_ns desc) as rn from other) where rn = 1"),
            format!("select count(*) as n, max(l) as l from (select row_number() over (partition by service_name order by timestamp_ns desc) as rn from other) o left join ({long}) w on o.rn = w.l"),
            format!("select count(*) as n, max(l) as l from (select row_number() over (partition by service_name order by timestamp_ns desc) as l from other union all {long})"),
        ] {
            let mine = engine.mine();
            let (state, question) = crate::Engine::of_question(engine.asked(&sql, None).await.unwrap(), &mine).into_parts();
            let (plan, task) = few_at_once(state.create_physical_plan(&question).await.unwrap(), crate::held::task_of(&state), 10_000).unwrap();
            let mut its = Vec::new();
            plan.apply(|step| {
                if let Some(apart) = step.downcast_ref::<BatchesOf>() {
                    let of = datafusion::physical_plan::displayable(apart.input.as_ref()).indent(false).to_string();
                    its.push((apart.rows, of.contains("WindowAggExec"), of.contains("random()")));
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            let both = task.session_config().batch_size();
            assert!(both < 100 && its == [(READ_ROWS, true, false)], "{sql}: {both}, {its:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn rows_are_read_fewer_at_a_time_as_they_are_longer_and_not_for_a_few_among_many() {
        // `n` row groups of `rows` each, all of them long.
        let of = |n: usize, rows: u64, each: u64| std::iter::repeat_n((rows, if each > 0 { vec![(rows, rows * each)] } else { vec![] }), n);
        let both = |groups: &mut dyn Iterator<Item = (u64, Vec<(u64, u64)>)>| {
            let groups: Vec<_> = groups.collect();
            let batches = Batches::of(groups.iter().map(|(rows, _)| rows).sum(), BATCHES, crate::parquet_io::BATCH_TEXT, groups.into_iter().map(|(_, long)| long));
            (batches.read, batches.steps)
        };
        const MB: u64 = 1_000_000;
        assert_eq!((both(&mut of(0, 0, 0)), both(&mut of(10_000, 100_000, 0))), ((READ_ROWS, READ_ROWS), (READ_ROWS, READ_ROWS)));
        // As many as hold 32 MiB, and a long one by itself.
        assert_eq!(both(&mut of(14, 71_428, 8 << 10)), (4_096, 4_096));
        assert_eq!(both(&mut of(20, 9_000, MB / 10)), (335, 335));
        assert_eq!(both(&mut of(33, 180, 3 * MB)), (11, 11));
        assert_eq!(both(&mut of(2, 10, 1 << 30)), (1, 1));
        // One a row group: each is read by itself, and few are put together.
        assert_eq!(both(&mut of(6_000, 1, 3 * MB)), (READ_ROWS, 11));
        // One long row among a million, and some tens of them.
        assert_eq!(both(&mut of(10, 100_000, 0).chain(of(1, 1, 9 * MB))), (READ_ROWS, READ_ROWS));
        assert_eq!(both(&mut of(10, 100_000, 0).chain(of(25, 1, 9 * MB))), (READ_ROWS, READ_ROWS));
        // Many among a million: no more batches than are worth their reading,
        let (read, steps) = both(&mut of(10, 100_000, 0).chain(of(1, 180, 3 * MB)));
        assert!((150..=200).contains(&read) && read == steps, "{read}, {steps}");
        // and as many as a column can hold, where that is not too few for a large table.
        assert_eq!(both(&mut of(10, 1_000_000, 0).chain(of(6, 180, 3 * MB))), (607, 357));
        assert_eq!(both(&mut of(1_000, 1_000_000, 0).chain(of(6, 180, 3 * MB))), (READ_ROWS, READ_ROWS));
        let few = Batches::of(1_000_002, BATCHES, crate::parquet_io::BATCH_TEXT, [vec![(1, 9 * MB)], vec![(1, 9 * MB)]].into_iter());
        assert_eq!(few, Batches { longest: 9 * MB, text: 18 * MB, ..Batches::default() });
        // Which groups are kept alone, and what they are reckoned to take.
        let long = |longest, text| Batches { longest, text, ..Batches::default() };
        assert_eq!((worth_keeping(10_000, 16, 300, &long(0, 0)), worth_keeping(usize::MAX, 16, 300, &long(MB, MB))), (Some(92_160_000), None));
        // Two hundred texts of 150 KB among ten million: a hundred groups may be of any of them on each of many threads;
        assert_eq!(worth_keeping(100, 16, 10_000_000, &long(150_000, 30 * MB)), Some(921_600 + 60_000_000));
        assert_eq!(worth_keeping(1, 16, 10_000_000, &long(150_000, 30 * MB)), Some(9_216 + 4_800_000));
        // two hundred of 3 MB among ten thousand are less when each is held once;
        assert_eq!((worth_keeping(200, 16, 10_000, &long(3 * MB, 600 * MB)), worth_keeping(5, 16, 10_000, &long(3 * MB, 600 * MB))), (None, Some(46_080 + 480_000_000)));
        assert_eq!(worth_keeping(1, 1, u64::MAX, &long(u64::MAX, u64::MAX)), Some(usize::MAX));
    }

    /// `rows` with the text `body` gives each one's number in place of its body.
    fn with_bodies(rows: &RecordBatch, body: impl Fn(usize) -> String) -> RecordBatch {
        let at = rows.schema().index_of(col::BODY).unwrap();
        let mut columns = rows.columns().to_vec();
        let texts = arrow::array::StringArray::from_iter_values((0..rows.num_rows()).map(body));
        columns[at] = arrow::compute::cast(&texts, columns[at].data_type()).unwrap();
        RecordBatch::try_new(rows.schema(), columns).unwrap()
    }

    /// What `sql` is run with: how many rows a batch is of, and of how many
    /// groups each step that keeps the best of a grouping, or any few of
    /// one, is to keep.
    async fn run_with(engine: &crate::Engine, sql: &str) -> (usize, Vec<usize>, Vec<usize>) {
        let mine = engine.mine();
        let (state, question) = crate::Engine::of_question(engine.asked(sql, None).await.unwrap(), &mine).into_parts();
        let plan = state.create_physical_plan(&question).await.unwrap();
        let (plan, task) = few_at_once(plan, crate::held::task_of(&state), 10_000).unwrap();
        let (mut best, mut any) = (Vec::new(), Vec::new());
        plan.apply(|step| {
            if let Some(kept) = step.downcast_ref::<AggregateExec>().and_then(|groups| groups.limit_options()) {
                if kept.descending().is_some() { best.push(kept.limit()) } else { any.push(kept.limit()) }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        (task.session_config().batch_size(), best, any)
    }

    /// The best groups of a grouping are kept alone where they are few and
    /// short, and with all the others, which are counted, where they are
    /// not. The answers are the same.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_best_groups_alone_are_kept_where_they_are_few_and_short() {
        use crate::short::tests::{made, put_as, records};
        let dir = std::env::temp_dir().join(format!("siglake-best-groups-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let how = siglake::parquet_out::ParquetOptions { row_group_rows: 1_000, ..Default::default() };
        let mut at = Vec::new();
        let (short, long) = (records(0, 300, "prompt"), with_bodies(&records(0, 3_000, "prompt"), |i| format!("{i:06}{}", "x".repeat(16 << 10))));
        for (name, rows) in [("short", &short), ("long", &long)] {
            let (location, store, mut table) = made(&dir, name).await;
            put_as(&store, &mut table, "f0", rows, Shape::Otel, true, &how).await;
            at.push((name.to_string(), location));
        }
        let reader = |questions_memory_bytes| crate::Engine::with_catalog(&at, &crate::Options { target_partitions: 4, questions_memory_bytes, ..crate::Options::default() }, None).unwrap();
        let engine = reader(0);
        let services = "select distinct service_name as v from short order by v limit";
        let last_seen = "select service_name as v, max(timestamp_ns) as m from short group by 1 order by m desc limit";
        for best in [services, last_seen] {
            for few in [1, 20, 10_000] {
                let (rows, kept, _) = run_with(&engine, &format!("{best} {few}")).await;
                assert!(rows == READ_ROWS && !kept.is_empty() && kept.iter().all(|kept| *kept == few), "{best} {few}: {kept:?}");
            }
            // An offset's are kept too.
            for many in ["10001", "10 offset 9991", "10 offset 1000000", "1000000000000", "9223372036854775807", "9223372036854775807 offset 9223372036854775807"] {
                assert_eq!(run_with(&engine, &format!("{best} {many}")).await, (READ_ROWS, vec![], vec![]), "{best} {many}");
            }
        }
        // Any few groups, in no order, take no room before they are there.
        let (_, best, any) = run_with(&engine, "select distinct service_name from short limit 1000000000").await;
        assert!(best.is_empty() && any.iter().all(|kept| *kept == 1_000_000_000) && !any.is_empty(), "{any:?}");
        // Long texts: where the best of them, twice, are less than all of them, once. Of a column that is not long as of any.
        let longest = "select distinct body as v from long order by v limit";
        for (sql, are) in [(format!("{longest} 300"), true), (format!("{longest} 800"), false), ("select distinct service_name as v from long order by v limit 800".to_string(), true)] {
            let (rows, kept, _) = run_with(&engine, &sql).await;
            assert!(rows == READ_ROWS && kept.is_empty() != are, "{sql}: {rows}, {kept:?}");
        }
        // What they may take is the question's until it is over, and where there is not that much every group is kept, and counted.
        let small = reader(100 << 20);
        for (few, held, are) in [(300, 40 << 20..80 << 20, true), (20, 2 << 20..10 << 20, true), (800, 0..1 << 20, false)] {
            let mine = small.mine();
            let (state, question) = crate::Engine::of_question(small.asked(&format!("{longest} {few}"), None).await.unwrap(), &mine).into_parts();
            let before = small.questions_memory();
            let (plan, _) = few_at_once(state.create_physical_plan(&question).await.unwrap(), crate::held::task_of(&state), 10_000).unwrap();
            let best = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string().contains("BestGroups");
            let its = small.questions_memory() - before;
            assert!(best == are && held.contains(&its), "{few}: {best}, {its} bytes");
            drop((plan, question, state, mine));
        }
        assert_eq!(small.questions_memory(), 0);
        let (_, kept, _) = run_with(&reader(20 << 20), &format!("{longest} 300")).await;
        assert!(kept.is_empty(), "{kept:?}");

        let services_of = r#"[{"v":"svc-0"},{"v":"svc-1"},{"v":"svc-2"}]"#;
        let seen = r#"[{"v":"svc-2","m":1700000299000000000},{"v":"svc-1","m":1700000298000000000},{"v":"svc-0","m":1700000297000000000}]"#;
        let joined = "select distinct v from (select a.service_name as v from short a join short b on a.body = b.body where b.severity_number * 2 = 18) order by v limit";
        for (sql, answer) in [
            (format!("{services} 10000"), services_of),
            (format!("{services} 1000000000"), services_of),
            (format!("{services} {}", i64::MAX), services_of),
            (format!("{joined} 5"), services_of),
            (format!("{joined} 1000000000"), services_of),
            (format!("{last_seen} 10000"), seen),
            (format!("{last_seen} {}", i64::MAX), seen),
            ("select count(*) as n, min(l) as l from (select length(v) as l from (select distinct body as v from long order by v limit 700))".into(), r#"[{"n":700,"l":16390}]"#),
            ("select count(*) as n, min(l) as l from (select length(v) as l from (select distinct body as v from long order by v limit 2900))".into(), r#"[{"n":2900,"l":16390}]"#),
            ("select substr(max(v), 1, 6) as v from (select distinct body as v from long where length(body) % 2 = 0 order by v limit 2900)".into(), r#"[{"v":"002899"}]"#),
        ] {
            let said = engine.run(&sql).await.unwrap_or_else(|err| panic!("{sql}: {err:#}")).to_json().unwrap();
            let said: serde_json::Value = serde_json::from_str(&said).unwrap();
            assert_eq!(said["rows"], serde_json::from_str::<serde_json::Value>(answer).unwrap(), "{sql}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn many_best_groups_are_kept_on_no_more_streams_than_there_are_threads() {
        use crate::short::tests::{made, put_as, records};
        let dir = std::env::temp_dir().join(format!("siglake-fewer-streams-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let how = siglake::parquet_out::ParquetOptions { row_group_rows: 100, ..Default::default() };
        let (location, store, mut table) = made(&dir, "many").await;
        for file in 0..4 {
            put_as(&store, &mut table, &format!("f{file}"), &with_bodies(&records(0, 1_000, "prompt"), |i| format!("{:06}", i * 4 + file)), Shape::Otel, true, &how).await;
        }
        let at = [("many".to_string(), location)];
        let engine = crate::Engine::with_catalog(&at, &crate::Options { target_partitions: 4, questions_memory_bytes: 1 << 30, ..crate::Options::default() }, None).unwrap();
        let first = "select distinct body as v from many order by v limit";
        for (few, streams, last, gathered) in [(4_000, 3, 4, true), (100, 40, 4, false)] {
            let mine = engine.mine();
            let (state, question) = crate::Engine::of_question(engine.asked(&format!("{first} {few}"), None).await.unwrap(), &mine).into_parts();
            let before = engine.questions_memory();
            let (plan, _) = few_at_once(state.create_physical_plan(&question).await.unwrap(), crate::held::task_of(&state), 10_000).unwrap();
            let steps = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
            // What the scan's streams keep, and what is kept of all of theirs,
            // with each of the 4,000 texts of six letters twice; and a little
            // for what the scan reads.
            let of = |streams: usize| few * streams * BEST_GROUP as usize + 2 * 6 * (few * streams).min(4_000);
            let (held, most) = (engine.questions_memory() - before, of(streams) + of(last));
            assert!((most..most + (1 << 20)).contains(&held), "{held} bytes: {steps}");
            assert_eq!(steps.contains("RoundRobinBatch(3), input_partitions=40"), gathered, "{steps}");
        }
        // Where every group is kept, for their number or for want of room, it is on the streams it was planned for.
        let small = crate::Engine::with_catalog(&at, &crate::Options { target_partitions: 4, questions_memory_bytes: 1 << 20, ..crate::Options::default() }, None).unwrap();
        for (engine, few) in [(&engine, 10_001), (&small, 4_000)] {
            let mine = engine.mine();
            let (state, question) = crate::Engine::of_question(engine.asked(&format!("{first} {few}"), None).await.unwrap(), &mine).into_parts();
            let plan = state.create_physical_plan(&question).await.unwrap();
            let streams = |plan: &Arc<dyn ExecutionPlan>| {
                let mut each = Vec::new();
                plan.apply(|step| {
                    each.extend(step.is::<AggregateExec>().then(|| step.output_partitioning().partition_count()));
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
                each
            };
            let planned = streams(&plan);
            let (plan, _) = few_at_once(plan, crate::held::task_of(&state), 10_000).unwrap();
            let steps = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
            assert!(streams(&plan) == planned && planned.contains(&40) && !steps.contains("BestGroups") && !steps.contains("RoundRobin"), "{few}: {planned:?}: {steps}");
        }
        let said = engine.run(&format!("select count(*) as n, min(v) as l, max(v) as m from ({first} 3900)")).await.unwrap().to_json().unwrap();
        assert!(said.contains(r#"[{"n":3900,"l":"000000","m":"003899"}]"#), "{said}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Rows are read few at a time for the long ones in the pages that are
    /// read, and not for those in the others.
    #[tokio::test]
    async fn long_rows_in_pages_that_are_not_read_do_not_count() {
        use crate::short::tests::{made, put_as, records};
        const ROWS: usize = 3_000;
        let dir = std::env::temp_dir().join(format!("siglake-long-elsewhere-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "t").await;
        // The oldest 300 are long.
        let rows = with_bodies(&records(0, ROWS, "prompt"), |i| if i < 300 { format!("{i:06}{}", "x".repeat(40_000)) } else { format!("{i:06}") });
        let how = siglake::parquet_out::ParquetOptions { page_rows: 100, map_page_rows: 100, ..Default::default() };
        put_as(&store, &mut table, "f0", &rows, Shape::Otel, true, &how).await;
        let engine = crate::Engine::with_catalog(&[("t".to_string(), location)], &crate::Options { target_partitions: 4, batch_text_bytes: 1 << 20, ..crate::Options::default() }, None).unwrap();
        for (sql, long) in [("select * from t order by timestamp_ns desc limit 5", false), ("select * from t order by timestamp_ns limit 5", true), ("select max(length(body)) as n from t", true), ("select max(length(service_name)) as n from t", false)] {
            let mine = engine.mine();
            let (state, question) = crate::Engine::of_question(engine.asked(sql, None).await.unwrap(), &mine).into_parts();
            let plan = state.create_physical_plan(&question).await.unwrap();
            let mut read = Vec::new();
            plan.apply(|step| {
                read.extend(step.downcast_ref::<DataSourceExec>().and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>()).map(|scan| scan.batch_size.unwrap_or(READ_ROWS)));
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert!(read.len() == 1 && if long { read[0] < 100 } else { read[0] == READ_ROWS }, "{sql}: {read:?}");
        }
        let said = engine.run("select body from t order by timestamp_ns desc limit 2").await.unwrap().to_json().unwrap();
        assert!(said.contains(r#"[{"body":"002999"},{"body":"002998"}]"#), "{said}");
        // And of a row group's texts those of the pages with a row chosen.
        let footer = engine_footer(&dir);
        let of = |chosen: Option<Vec<RowSelector>>| {
            let (chosen, body) = (chosen.map(RowSelection::from), HashSet::from([col::BODY.to_string()]));
            let long: Vec<_> = long_texts(&footer, 0, Some(&body), chosen.as_ref()).iter().map(|(_, bytes)| *bytes).collect();
            (crate::parquet_io::text_of(&footer, 0, Some(&body), chosen.as_ref()).unwrap(), long)
        };
        let all = (300 * 40_006 + 2_700 * 6) as u64;
        assert!(of(None).0 == all && of(None).1 == of(Some(vec![RowSelector::select(ROWS)])).1);
        assert_eq!(of(Some(vec![RowSelector::skip(ROWS)])), (0, vec![]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A batch of a scan with long rows is counted as what it holds, also
    /// one of the short rows before them in their page.
    #[tokio::test]
    async fn a_batch_has_no_room_for_long_texts_that_are_not_in_it() {
        use crate::short::tests::{made, put_as, records};
        const ROWS: usize = 3_000;
        let dir = std::env::temp_dir().join(format!("siglake-fitted-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "t").await;
        // In the midst of a page, and each written in full.
        let rows = with_bodies(&records(0, ROWS, "prompt"), |i| if (1_400..1_700).contains(&i) { format!("{i:06}{}", "x".repeat(40_000)) } else { format!("{i:06}") });
        let how = siglake::parquet_out::ParquetOptions { page_rows: ROWS, map_page_rows: ROWS, dictionary_page_bytes: 1, ..Default::default() };
        put_as(&store, &mut table, "f0", &rows, Shape::Otel, true, &how).await;
        let engine = crate::Engine::with_catalog(&[("t".to_string(), location)], &crate::Options { target_partitions: 4, batch_text_bytes: 1 << 20, ..crate::Options::default() }, None).unwrap();
        let mine = engine.mine();
        let (state, question) = crate::Engine::of_question(engine.asked("select * from t", None).await.unwrap(), &mine).into_parts();
        let (plan, task) = few_at_once(state.create_physical_plan(&question).await.unwrap(), crate::held::task_of(&state), 10_000).unwrap();
        let (mut all, mut text) = (0, 0);
        for partition in 0..plan.output_partitioning().partition_count() {
            let mut read = plan.execute(partition, task.clone()).unwrap();
            while let Some(batch) = read.next().await {
                let batch = batch.unwrap();
                let its = batch.column_by_name(col::BODY).unwrap().as_string::<i32>().value_data().len();
                let counted = batch.get_array_memory_size();
                assert!(counted <= (1 << 20) || counted < its + (1 << 20), "{} rows: {counted} counted, {its} of text", batch.num_rows());
                (all, text) = (all + batch.num_rows(), text + its);
            }
        }
        assert_eq!((all, text), (ROWS, 300 * 40_006 + 2_700 * 6));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A number of rows that is made for the longest of a row group is the
    /// most of them that are read at one time, and fewer are where the reader
    /// is told to put less text in a batch.
    #[test]
    fn the_readers_own_setting_bounds_a_number_that_is_said_of_a_row_group() {
        use arrow::array::{DictionaryArray, Int32Array};
        use arrow::datatypes::Int32Type;
        // Two hundred of 8 MB among forty thousand, each stored once.
        let keys = Int32Array::from_iter_values((0..40_200).map(|row| i32::from((20_000..20_200).contains(&row))));
        let texts = arrow::array::StringArray::from(vec!["short".to_string(), "x".repeat(8_000_000)]);
        let big: arrow::array::ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(keys, Arc::new(texts)).unwrap());
        let rows = RecordBatch::try_from_iter([("big", big)]).unwrap();
        let how = parquet::file::properties::WriterProperties::builder().set_write_batch_size(10).set_data_page_row_count_limit(1_000).set_dictionary_page_size_limit(64 << 20).build();
        let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), rows.schema(), Some(how)).unwrap();
        writer.write(&rows).unwrap();
        let file = bytes::Bytes::from(writer.into_inner().unwrap());
        let footer = Arc::new(ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Required).parse_and_finish(&file).unwrap());
        let of = |chosen: Option<Vec<RowSelector>>, batch_text| {
            let groups = vec![(Path::from("f"), footer.clone(), 0, chosen.map(RowSelection::from))];
            LongRows { groups, rows: 40_200, columns: None, footers: Arc::new(Footers::new(1 << 20)), batch_text, batches: Batches::default() }.reckoned().map(|long| (long.batches.read, long.batches.steps))
        };
        let said = siglake::room::rows_at_once(&footer, 0, |_| true, READ_ROWS);
        assert!(said < READ_ROWS);
        assert_eq!(of(None, 1 << 30), Some((said, said)));
        // It is of 64 MiB.
        let [(half, steps), (least, _)] = [32 << 20, 1 << 20].map(|batch_text| of(None, batch_text).unwrap());
        assert!((said / 2 - 1..=said / 2).contains(&half) && (half..=said).contains(&steps) && least < half / 8, "{said}: {half}, {steps}, {least}");
        // It is for the pages that hold them: not where others alone are read,
        assert_eq!(of(Some(vec![RowSelector::skip(30_000), RowSelector::select(10_200)]), 32 << 20), None);
        // and those that are read of few of them go by the text of a batch.
        let (read, _) = of(Some(vec![RowSelector::skip(20_100), RowSelector::select(50), RowSelector::skip(20_050)]), 32 << 20).unwrap();
        assert!((1..READ_ROWS).contains(&read), "{read}");
    }

    /// What is read of files is told in the files' order and the same, whether
    /// their footers are held and they are gone through many to a task, or one of
    /// them is still to be read. And a scan's columns are found by their names in
    /// each file, whatever others it has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn files_gone_through_many_to_a_task_are_told_as_each_by_itself() {
        use crate::short::tests::{made, put_as, records};
        let dir = std::env::temp_dir().join(format!("siglake-provider-lots-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "logs").await;
        // 520 row groups in seven files, a second to a row, of which every other file has copies of the short attributes: columns more.
        for file in 0..7 {
            let rows = if file == 3 { 1_600 } else { 400 };
            let how = siglake::parquet_out::ParquetOptions { row_group_rows: if file == 3 { 4 } else { 20 }, ..Default::default() };
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 10_000, rows, "prompt"), Shape::Otel, file % 2 == 0, &how).await;
        }
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), location)], &crate::Options::default(), None).unwrap();
        engine.run("select max(body) as b from logs").await.unwrap();
        let logs = engine.tables().remove(0).1;
        let mut files: Vec<(File, Option<Bitmap>)> = logs.current().unwrap().files.iter().map(|file| (file.clone(), None)).collect();
        for (n, (file, chosen)) in files.iter_mut().enumerate().filter(|(n, _)| n % 3 > 0) {
            let rows = chosen.insert(Bitmap::empty(file.rows as u32));
            (0..file.rows as u32).filter(|row| (row / 30 + row % 3) as usize % (n + 1) == 0).for_each(|row| rows.set(row));
        }
        // It ends within the third file and within the sixth.
        let (lo, hi) = (1_700_000_000_000_000_000 + 20_111 * 1_000_000_000, 1_700_000_000_000_000_000 + 50_111 * 1_000_000_000);
        let placing = Some((TimeRange { lo, hi }, logs.time_unit_ns().unwrap(), false));
        let said = |placed: &[(Place, Unit)]| placed.iter().map(|(place, unit)| format!("{place:?} {} {} {} {:?} {} {:?}", unit.file.key, unit.row_group, unit.begins, unit.access, unit.rows, unit.times)).collect::<Vec<_>>();
        let forget = |keep: &dyn Fn(usize) -> bool| drop(logs.footers.retain(|path| files.iter().position(|(file, _)| file.key == *path).is_none_or(keep)));
        for few in [files.len(), 2] {
            let files = &files[..few];
            for held in [&|_| true, &|n| n % 2 == 0, &|_| false] as [&dyn Fn(usize) -> bool; 3] {
                let (mut each, mut outside) = (Vec::new(), 0);
                for (file, chosen) in files {
                    let footer = logs.footers.get(logs.asking().as_ref(), &file.key, file.size).await.unwrap();
                    let (units, beyond) = units_in(file.clone(), chosen.clone(), footer, placing, None).unwrap();
                    each.extend(units);
                    outside += beyond;
                }
                assert!(each.len() > 10 && outside > 10 || few == 2);
                forget(held);
                let (placed, beyond) = logs.placed_units(files.to_vec(), placing, None).await.unwrap();
                assert_eq!((said(&placed), beyond), (said(&each), outside));
            }
        }
        // By name, whatever columns the file before had.
        let mut kinds = HashSet::new();
        for wanted in [None, Some(HashSet::from(["body".to_string()])), Some(HashSet::from(["log_attributes".to_string(), "severity_number".to_string()])), Some(HashSet::new())] {
            let (units, mut by_name) = (logs.placed_units(files.clone(), None, None).await.unwrap().0.into_iter().map(|(_, unit)| unit).collect::<Vec<_>>(), (0, 0));
            for unit in &units {
                let footer = unit.footer.as_ref().unwrap();
                kinds.insert(footer.columns());
                let group = footer.row_group(unit.row_group);
                let bytes: u64 = group.columns().iter().filter(|leaf| wanted.as_ref().is_none_or(|wanted| wanted.contains(&leaf.column_path().parts()[0]))).map(|leaf| leaf.compressed_size() as u64).sum();
                by_name = (by_name.0 + bytes * unit.rows / group.num_rows() as u64, by_name.1 + bytes);
            }
            assert_eq!(logs.bytes_of(&units, wanted.as_ref()), by_name, "{wanted:?}");
        }
        assert_eq!(kinds.len(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The footer of the only data file under `dir`.
    fn engine_footer(dir: &std::path::Path) -> ParquetMetaData {
        let mut dirs = vec![dir.to_path_buf()];
        while let Some(dir) = dirs.pop() {
            for at in std::fs::read_dir(dir).unwrap().map(|at| at.unwrap().path()) {
                if at.is_dir() {
                    dirs.push(at);
                } else if at.extension().is_some_and(|kind| kind == "parquet") {
                    return ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Required).parse_and_finish(&std::fs::File::open(at).unwrap()).unwrap();
                }
            }
        }
        panic!("no data file")
    }

    /// The best groups of a text are reckoned as long as the texts are, of any
    /// length, before one of them is read: where there is not that much every
    /// group is kept, and counted. The answer is the same.
    #[tokio::test]
    async fn the_best_groups_are_reckoned_as_long_as_their_texts() {
        use crate::short::tests::{made, put_as, records};
        const ROWS: usize = 2_000;
        let dir = std::env::temp_dir().join(format!("siglake-best-texts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut at = Vec::new();
        let widths = [24, 250, 3_900, 64_000];
        for width in widths {
            let (location, store, mut table) = made(&dir, &format!("t{width}")).await;
            let rows = with_bodies(&records(0, ROWS, "prompt"), |i| format!("{i:06}{}", "x".repeat(width - 6)));
            put_as(&store, &mut table, "f0", &rows, Shape::Otel, true, &Default::default()).await;
            at.push((format!("t{width}"), location));
        }
        let reader = |questions_memory_bytes| crate::Engine::with_catalog(&at, &crate::Options { target_partitions: 1, questions_memory_bytes, ..crate::Options::default() }, None).unwrap();
        let (engine, small) = (reader(1 << 30), reader(8 << 20));
        // What each step that keeps the best of `sql` is counted.
        async fn counted(engine: &crate::Engine, sql: &str) -> Vec<usize> {
            let mine = engine.mine();
            let (state, question) = crate::Engine::of_question(engine.asked(sql, None).await.unwrap(), &mine).into_parts();
            let (plan, _) = few_at_once(state.create_physical_plan(&question).await.unwrap(), crate::held::task_of(&state), 10_000).unwrap();
            let mut counts = Vec::new();
            plan.apply(|step| {
                counts.extend(step.downcast_ref::<BestGroups>().map(|best| best.count.size()));
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            counts
        }
        for width in widths {
            for (sql, texts) in [("select distinct body as v from t order by v limit", 1), ("select severity_number % 1 as v, max(body) as m from t group by 1 order by m desc limit", 1), ("select body as v, max(body) as m from t group by 1 order by m desc limit", 2)] {
                for few in [10, 10_000] {
                    let sql = format!("{} {few}", sql.replace("from t", &format!("from t{width}")));
                    let each = counted(&engine, &sql).await;
                    let most = few * (BEST_GROUP as usize + 2 * texts * width);
                    if width > LONGEST_SHORT as usize {
                        // Long ones are, once more, where they are worth it: see above.
                        assert!(few > 10 || each.iter().all(|its| (few * width * 2..=few * (BEST_GROUP as usize + 2 * texts * width) + (1 << 20)).contains(its)), "{sql}: {each:?}");
                    } else {
                        let all = few * BEST_GROUP as usize + 2 * texts * ROWS * width;
                        assert!(!each.is_empty() && each.iter().all(|its| *its == most.min(all)), "{sql}: {each:?}, not {most} or {all}");
                    }
                    let kept = counted(&small, &sql).await;
                    assert!(kept.iter().sum::<usize>() <= 8 << 20 && (few > 10 || width > 24 || !kept.is_empty()), "{sql}: {kept:?}");
                    let whole = format!("select count(*) as n, min(l) as l, max(l) as m from (select length(m) as l from ({}))", if sql.contains(" as m ") { sql.clone() } else { sql.replace(" as v from", " as m from").replace("by v", "by m") });
                    let groups = if sql.contains("% 1") { 1 } else { few.min(ROWS) };
                    let said = engine.run(&whole).await.unwrap().to_json().unwrap();
                    assert!(said.contains(&format!(r#"[{{"n":{groups},"l":{width},"m":{width}}}]"#)), "{sql}: {said}");
                }
            }
        }
        // Of a scan that says nothing, or whose footers are no longer there, as long as one can be that is not long.
        let gone = ShortTexts { groups: vec![(std::sync::Weak::new(), 0)], columns: None, said: Default::default() };
        assert_eq!(gone.said(), (LONGEST_SHORT, u64::MAX));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_versions_kept_for_parts_of_questions_are_few_and_let_go_by_their_age() {
        // As the words on what is kept say: four versions, and a minute.
        assert_eq!((TOLD_MOST, TOLD_FOR), (4, Duration::from_secs(60)));
        let version = |version: u64| Arc::new(Loaded { version, rows: 0, files: Vec::new(), listed: true, indexed: Indexed::WORDS, packs: Vec::new(), gathered: Vec::new(), ranked: OnceLock::new(), metadata: None });
        let kept = |told: &Told| {
            let mut versions: Vec<u64> = told.versions.iter().map(|(_, kept, _)| kept.version).collect();
            versions.sort_unstable();
            versions
        };
        let start = ToldAt::now();
        let at = |seconds: u64| start + Duration::from_secs(seconds);

        // As many as that are kept, each given back as it was kept, and a
        // version that was not kept is not there.
        let mut told = Told::default();
        let first = version(11);
        told.keep(first.clone(), at(0)).unwrap();
        for (n, later) in [12, 13, 14].into_iter().enumerate() {
            told.keep(version(later), at(1 + n as u64)).unwrap();
        }
        assert_eq!(kept(&told), [11, 12, 13, 14]);
        assert!(told.get(11, at(4)).is_some_and(|given| Arc::ptr_eq(&given, &first)));
        assert!(told.get(15, at(4)).is_none());
        // One more: the version a part was planned at longest ago makes
        // room, which is 12, since a part was planned at 11 again just now.
        told.keep(version(15), at(5)).unwrap();
        assert_eq!(kept(&told), [11, 13, 14, 15]);
        // A version kept again is kept once, and makes no other leave.
        told.keep(version(13), at(6)).unwrap();
        assert_eq!(kept(&told), [11, 13, 14, 15]);

        // A version no part was planned at for a minute is let go, by the
        // look at the table and by the next part planned or kept: 14 was
        // planned at second 3, 11 at 4, 15 at 5 and 13 at 6.
        told.let_go(at(62));
        assert_eq!(kept(&told), [11, 13, 14, 15]);
        told.let_go(at(63));
        assert_eq!(kept(&told), [11, 13, 15]);
        assert!(told.get(11, at(64)).is_none() && told.get(15, at(64)).is_some());
        assert_eq!(kept(&told), [13, 15]);
        told.keep(version(16), at(66)).unwrap();
        assert_eq!(kept(&told), [15, 16]);
        // A part planned at a version keeps it a minute more from then.
        assert!(told.get(15, at(120)).is_some() && told.get(15, at(179)).is_some() && told.get(15, at(239)).is_none());
        assert!(kept(&told).is_empty());

        // The versions kept beside the one the reader comes to answer from:
        // that one is not among them, and is kept here no longer; nor is
        // one let go by its age.
        for later in [21, 22, 23] {
            told.keep(version(later), at(300 + later)).unwrap();
        }
        assert_eq!(told.beside(22, at(330)).iter().map(|kept| kept.version).collect::<Vec<_>>(), [21, 23]);
        assert_eq!(kept(&told), [21, 23]);
        assert_eq!(told.beside(9, at(382)).iter().map(|kept| kept.version).collect::<Vec<_>>(), [23]);
        assert!(told.beside(9, at(400)).is_empty() && kept(&told).is_empty());

        // The version the reader answers its own questions from is not kept,
        // whoever asks: it is held without this.
        told.held = Some(31);
        assert!(told.keep(version(31), at(500)) == Ok(false) && kept(&told).is_empty());
        assert_eq!((told.keep(version(30), at(500)), told.keep(version(32), at(500))), (Ok(true), Ok(true)));
        assert_eq!(kept(&told), [30, 32]);

        // What was kept for a version that is let go is to be forgotten: by
        // its age, or to make room. Not so of one that is kept again, or
        // that the reader comes to answer from.
        let naming = |version: u64, gathered: &[&str]| Arc::new(Loaded { version, rows: 0, files: Vec::new(), listed: true, indexed: Indexed::WORDS, packs: Vec::new(), gathered: gathered.iter().map(|name| name.to_string()).collect(), ranked: OnceLock::new(), metadata: None });
        let mut told = Told::default();
        told.keep(naming(41, &["a"]), at(600)).unwrap();
        told.keep(naming(42, &["a", "b"]), at(601)).unwrap();
        told.keep(naming(41, &["a"]), at(602)).unwrap();
        assert!(told.beside(42, at(603)).len() == 1 && told.gone.is_none());
        for (n, later) in [43, 44, 45, 46].into_iter().enumerate() {
            told.keep(naming(later, &["c"]), at(610 + n as u64)).unwrap();
        }
        assert_eq!((kept(&told), told.gone.take()), (vec![43, 44, 45, 46], Some(vec!["a".to_string()])));
        told.let_go(at(671));
        assert_eq!((kept(&told), told.gone.take()), (vec![45, 46], Some(vec!["c".to_string(), "c".to_string()])));
    }

    #[test]
    fn a_version_that_was_not_read_is_refused_or_failed_in_words_that_say_which() {
        let said = |why: NotRead| not_read(why, 7, 9, "s3://bucket/table").to_string();
        // The store has no such version: refused, and said so.
        let gone = said(NotRead::Gone);
        assert!(gone.contains(crate::shared::REFUSED) && gone.contains("the store has no version 7") && gone.contains("holds at version 9"), "{gone}");
        // A version this reader cannot name the metadata of, whether it held
        // the version once and upkeep has taken it out since, or it never
        // did: refused, in words that are true of both.
        let unnamed = said(NotRead::Unnamed);
        assert!(unnamed.contains(crate::shared::REFUSED) && unnamed.contains("does not know its name") && unnamed.contains("may have taken the version out, or the store may have it") && !unnamed.contains("the store has no version"), "{unnamed}");
        // A read that failed: a failure, with what it failed of.
        let failed = said(NotRead::Failed("the store is away".to_string(), false));
        assert!(!failed.contains(crate::shared::REFUSED) && failed.contains("the store is away") && failed.contains("version 7 of the table at s3://bucket/table"), "{failed}");
        // And one that failed of the table's catalog being away is told as
        // that, as it is where a question's own read fails of it.
        let is_away = |why: NotRead| matches!(not_read(why, 7, 9, "s3://bucket/table"), DataFusionError::External(of) if of.is::<siglake::catalog::Away>());
        assert!(is_away(NotRead::failed(anyhow::Error::new(siglake::catalog::Away::said("no catalog")).context("read the version"))));
        assert!(!is_away(NotRead::Failed("the store is away".to_string(), false)) && !is_away(NotRead::Gone));
    }

    #[test]
    fn a_reader_tells_the_version_it_answered_from_at_an_instant_by_the_versions_it_has_left() {
        let at = |seconds: u64| UNIX_EPOCH + Duration::from_secs(1_000_000 + seconds);
        let mut told = Told::default();
        // It has left no version: whenever, it answered from the one it holds.
        assert_eq!((told.answered_from(UNIX_EPOCH), told.answered_from(at(1_000))), (None, None));
        // It left version 3 at 10 s and version 4 at 20 s, and passed 5 by.
        told.leaves(3, at(10));
        told.leaves(4, at(20));
        // Before it left the first, which is also before it read the table at all: the first.
        for then in [UNIX_EPOCH, at(0), at(9)] {
            assert_eq!(told.answered_from(then), Some(3), "{then:?}");
        }
        // From the instant it left a version, the next; and from the instant it left the last, the one it holds.
        assert_eq!((told.answered_from(at(10)), told.answered_from(at(19))), (Some(4), Some(4)));
        assert_eq!((told.answered_from(at(20)), told.answered_from(at(1_000))), (None, None));
        // A clock that was set back says no earlier leaving than the one before it: the versions
        // stay in the order they were left in.
        told.leaves(6, at(15));
        assert_eq!(told.left.back(), Some(&(6, at(20))));
        assert_eq!((told.answered_from(at(19)), told.answered_from(at(20))), (Some(4), None));
        // So many are remembered and no more. Of an instant before those, the earliest of them is
        // said: a later version than the true one.
        let mut told = Told::default();
        for version in 0..LEFT_MOST as u64 + 10 {
            told.leaves(version, at(version));
        }
        assert_eq!((told.left.len(), told.left.front()), (LEFT_MOST, Some(&(10, at(10)))));
        assert_eq!((told.answered_from(at(0)), told.answered_from(at(10)), told.answered_from(at(LEFT_MOST as u64 + 9))), (Some(10), Some(11), None));
    }

    /// What the versions kept for parts hold is held to one most over all of
    /// a reader's tables: a table's own make room first, the one planned at
    /// longest ago before the others, and none of another table's; one there
    /// is no room for is not kept; and what one held is given back however
    /// it is let go.
    #[test]
    fn the_versions_kept_for_parts_hold_no_more_than_the_reader_gives_them() {
        let version = |version: u64, files: usize| {
            let files = (0..files).map(|at| File { key: Path::from(format!("data/{at:040}.parquet")), size: 1, rows: 1, min_ts_ns: 0, max_ts_ns: 1, index: None, tail: 0 }).collect();
            Arc::new(Loaded { version, rows: 0, files, listed: true, indexed: Indexed::WORDS, packs: Vec::new(), gathered: vec![format!("of {version}")], ranked: OnceLock::new(), metadata: None })
        };
        let one = version(1, 1_000).holds();
        assert!(one > 100_000 && version(1, 2_000).holds() > one * 3 / 2);
        let room = Arc::new(KeptForParts::of(3 * one));
        let table = || Told { room: room.clone(), ..Told::default() };
        let kept = |told: &Told| told.versions.iter().map(|(_, kept, _)| kept.version).collect::<Vec<_>>();
        let start = ToldAt::now();
        let at = |seconds: u64| start + Duration::from_secs(seconds);
        let (mut told, mut other) = (table(), table());
        assert_eq!((told.keep(version(1, 1_000), at(0)), told.keep(version(2, 1_000), at(1)), other.keep(version(9, 1_000), at(1))), (Ok(true), Ok(true), Ok(true)));
        assert_eq!(room.held(), 3 * one);
        // Full: the table's own that was planned at longest ago goes, and is to be forgotten.
        assert_eq!(told.keep(version(3, 1_000), at(2)), Ok(true));
        assert_eq!((kept(&told), kept(&other), told.gone.take(), room.held()), (vec![2, 3], vec![9], Some(vec!["of 1".to_string()]), 3 * one));
        // One that has no room with all of its table's gone is not kept, nor what was read of it.
        let long = version(4, 4_000);
        assert_eq!(told.keep(long.clone(), at(3)), Err(NoRoomKept { holds: long.holds(), most: 3 * one }));
        assert_eq!((kept(&told), kept(&other), room.held()), (vec![], vec![9], one));
        assert_eq!(told.gone.take(), Some(vec!["of 2".to_string(), "of 3".to_string(), "of 4".to_string()]));
        // Given back by its age, by the reader coming to answer from it, and with the table.
        other.let_go(at(100));
        assert_eq!(room.held(), 0);
        assert_eq!((told.keep(version(5, 1_000), at(100)), told.keep(version(6, 1_000), at(100))), (Ok(true), Ok(true)));
        told.beside(6, at(101));
        assert_eq!(room.held(), one);
        assert_eq!(told.keep(version(5, 1_000), at(102)), Ok(true));
        assert_eq!(room.held(), one);
        drop(told);
        assert_eq!(room.held(), 0);
        // And where there is no most, any is kept.
        let mut any = Told::default();
        assert_eq!(any.keep(long.clone(), at(0)), Ok(true));
        assert_eq!(any.room.held(), long.holds());
    }

    /// What a reader keeps of a version it keeps for parts of questions,
    /// measured: the list of its files, and the ranking of them that parts
    /// are told from. Of 190,000 files, each with an index, named as a
    /// table's files are under a prefix of forty characters. Counted two
    /// ways: the bytes its vectors, its names and its table of ranks ask of
    /// the allocator, which is the least it takes; and by how much the
    /// process grew while it was made. Run by itself, since the second is
    /// the whole process's:
    ///
    ///     cargo test --release --lib -- --ignored --exact --nocapture provider::tests::a_kept_version_and_its_ranking_hold
    #[test]
    #[ignore = "a measurement: run by itself"]
    fn a_kept_version_and_its_ranking_hold() {
        fn resident() -> u64 {
            let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
            statm.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() * 4096
        }
        const FILES: usize = 190_000;
        let name = |kind: &str, ending: &str, at: usize| format!("tables/production/logs-0123456789abcdef/{kind}/{:032x}-{:016x}.{ending}", at as u128 * 0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835, at);
        let before = resident();
        let files: Vec<File> = (0..FILES)
            .map(|at| File { key: Path::from(name("data", "parquet", at)), size: 64 << 20, rows: 1_000_000, min_ts_ns: at as i64, max_ts_ns: at as i64 + 1, index: Some((Path::from(name("index", "puffin", at)), 8 << 20)), tail: 400_000 })
            .collect();
        let loaded = Arc::new(Loaded { version: 7, rows: FILES as u64 * 1_000_000, files, listed: true, indexed: Indexed::WORDS, packs: Vec::new(), gathered: Vec::new(), ranked: OnceLock::new(), metadata: None });
        let listed = resident();
        let ranked = loaded.ranked();
        let with_ranking = resident();
        // The least it takes: what is asked of the allocator.
        let names: usize = loaded.files.iter().map(|file| AsRef::<str>::as_ref(&file.key).len() + file.index.as_ref().map_or(0, |(key, _)| AsRef::<str>::as_ref(key).len())).sum();
        let list_asks = loaded.files.capacity() * std::mem::size_of::<File>() + names;
        let ranking_asks = ranked.asks_of_the_allocator();
        let mb = |bytes: u64| bytes as f64 / (1u64 << 20) as f64;
        println!(
            "a kept version of {FILES} files: its list asks {:.1} MB of the allocator and its ranking {:.1} MB, {:.1} MB together, {} bytes a file; the process grew by {:.1} MB for the list and {:.1} MB for the ranking, {:.1} MB together; a file's names are {} bytes, and what is kept of a file beside them {} bytes",
            mb(list_asks as u64),
            mb(ranking_asks as u64),
            mb((list_asks + ranking_asks) as u64),
            (list_asks + ranking_asks) / FILES,
            mb(listed.saturating_sub(before)),
            mb(with_ranking.saturating_sub(listed)),
            mb(with_ranking.saturating_sub(before)),
            names / FILES,
            std::mem::size_of::<File>(),
        );
        println!("it is reckoned at {:.1} MB", mb(loaded.holds()));
        // The ranking is made anew for each version a part is asked at.
        let mut took: Vec<f64> = (0..9)
            .map(|_| {
                let began = Instant::now();
                std::hint::black_box(crate::shared::Ranked::of(loaded.files.iter().map(|file| (&file.key, file.size, file.rows, file.min_ts_ns, file.max_ts_ns))));
                began.elapsed().as_secs_f64() * 1e3
            })
            .collect();
        took.sort_by(f64::total_cmp);
        println!("a ranking takes {:.0} ms, the middle of nine ({:.0} to {:.0})", took[4], took[0], took[8]);
        assert!(list_asks + ranking_asks > 0 && loaded.tails().count() == FILES);
        // Reckoned at no less than it asks for, and no more than a half more.
        assert!((list_asks + ranking_asks) as u64 <= loaded.holds() && loaded.holds() <= (list_asks + ranking_asks) as u64 * 3 / 2);
    }

    #[test]
    fn a_time_range_sorts_files() {
        let file = |min, max| File { key: Path::from("f"), size: 1, rows: 1, min_ts_ns: min, max_ts_ns: max, index: None, tail: 0 };
        let range = TimeRange { lo: 1000, hi: 1999 };
        assert!(range.holds(&file(1000, 1999)));
        assert!(range.overlaps(&file(1999, 5000)) && !range.holds(&file(1999, 5000)));
        assert!(!range.overlaps(&file(2000, 5000)));
        assert!(!range.overlaps(&file(0, 999)));
        assert_eq!(TimeRange::ALL.and(range), range);
    }

    #[test]
    fn a_file_has_the_bytes_of_a_time_range_that_its_times_lie_in() {
        let file = |min, max| File { key: Path::from("f"), size: 7_000, rows: 1, min_ts_ns: min, max_ts_ns: max, index: None, tail: 0 };
        let range = TimeRange { lo: 1000, hi: 1999 };
        // Held, and held by a hair; the half of it; its first nanosecond and its last; and none of it.
        for (min, max, bytes) in [(1000, 1999, 7_000), (1500, 1500, 7_000), (500, 1499, 3_500), (1999, 2998, 7), (1, 1000, 7), (2000, 2999, 0), (0, 999, 0), (999, 999, 0)] {
            assert_eq!(range.bytes_of(&file(min, max)), bytes, "{min} to {max}");
        }
        // A range within the file, one of no time at all, and a file as large and as long as can be told.
        assert_eq!(range.bytes_of(&file(0, 9_999)), 700);
        assert_eq!(range.and(TimeRange { lo: 2_500, ..TimeRange::ALL }).bytes_of(&file(0, 9_999)), 0);
        let longest = File { size: u64::MAX >> 1, ..file(i64::MIN, i64::MAX) };
        assert_eq!(TimeRange::ALL.bytes_of(&longest), longest.size);
        assert_eq!(TimeRange { lo: 0, hi: i64::MAX }.bytes_of(&longest), longest.size / 2);
    }

    /// What a plan holds to say what it is to read of a file of thousands
    /// of row groups, all of them read, grows with the row groups and not
    /// with their square, and is counted to its question: three stretches
    /// of the file's rows at the most for each row group, 2 KiB of the
    /// count, and none of it left once the plan is let go of. A question
    /// that may not hold so much is told so, and one that may is answered
    /// with every row.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_plan_over_a_file_of_thousands_of_row_groups_holds_no_more_than_so_much_for_each() {
        use crate::short::tests::{made, put_as, records};
        use crate::{Engine, Options, Unanswered};
        use datafusion::datasource::physical_plan::FileScanConfig;
        const GROUPS: usize = 3_000;
        let dir = std::env::temp_dir().join(format!("siglake-provider-many-groups-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "logs").await;
        let how = siglake::parquet_out::ParquetOptions { row_group_rows: 1, ..Default::default() };
        put_as(&store, &mut table, "f0", &records(0, GROUPS, "prompt"), Shape::Otel, true, &how).await;
        let reader = |questions_memory_bytes: usize| Engine::with_catalog(&[("logs".to_string(), location.clone())], &Options { questions_memory_bytes, ..Options::default() }, None).unwrap();

        let engine = reader(0);
        engine.run("select count(*) from logs").await.unwrap();
        let mine = engine.mine();
        let (state, question) = Engine::of_question(engine.asked("select body from logs", None).await.unwrap(), &mine).into_parts();
        let plan = state.create_physical_plan(&question).await.unwrap();
        let (mut read, mut stretches) = (Vec::new(), 0);
        datafusion::common::tree_node::TreeNode::apply(&plan, |node| {
            if let Some(config) = node.downcast_ref::<DataSourceExec>().and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>()) {
                for file in config.file_groups.iter().flat_map(|group| group.iter()) {
                    let said = file.extension::<ParquetRowSelection>().expect("the rows it reads");
                    let most = said.selection().iter().count();
                    assert!(most <= 3, "{most} stretches for one row group");
                    stretches += most;
                    read.push(file.extension::<Reads>().expect("the row group it reads").row_group);
                }
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
        read.sort_unstable();
        assert_eq!(read, (0..GROUPS).collect::<Vec<_>>());
        let held = mine.own().held();
        assert!((GROUPS * std::mem::size_of::<PartitionedFile>()..=GROUPS * (2 << 10)).contains(&held), "{held} bytes counted for {stretches} stretches");
        drop(plan);
        assert_eq!(mine.own().held(), 0);

        // Read, they are the file's rows, every one once.
        let answer = |engine: Engine| async move { engine.run_within("select count(distinct body) as rows, count(body) as with_one from logs", crate::Within::default()).await };
        let reply: serde_json::Value = serde_json::from_str(&answer(engine).await.unwrap().to_json().unwrap()).unwrap();
        assert_eq!(reply["rows"], serde_json::json!([{"rows": GROUPS, "with_one": GROUPS}]));
        let refused = answer(reader(1 << 20)).await.err();
        assert!(matches!(&refused, Some(Unanswered::Memory(why)) if format!("{why:#}").contains("what a scan is to read")), "{refused:?}");

        // A question planned a second time, as a long one is, is counted for
        // the plan it is answered by and not for both.
        let lanes = crate::lanes::Settings { long_bytes: 1, partitions: 1, ..Default::default() };
        let long = Engine::with_catalog(&[("logs".to_string(), location.clone())], &Options { questions_memory_bytes: held * 3 / 2, lanes, ..Options::default() }, None).unwrap();
        assert_eq!(long.run("select body from logs").await.unwrap().rows, GROUPS);
        // Nor does one that is begun again, for a table that moved on, wait
        // for what its first plan is counted to hold.
        long.tables().remove(0).1.look_with(tokio::spawn(async { Ok(true) }));
        let mut rows = tokio::time::timeout(std::time::Duration::from_secs(20), long.rows_within("select body from logs", crate::Within::default())).await.expect("a wait for a plan that is not run").unwrap();
        let mut read = 0;
        while let Some(batch) = rows.next().await {
            read += batch.unwrap().num_rows();
        }
        assert_eq!((read, &rows.stats(&long)["answered_again"]), (GROUPS, &serde_json::json!(1)));
        drop(rows);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What a scan is told to read of a row group is the rows chosen of it
    /// and none of another's, in either way it is told ([`Unit::told`]).
    /// Many rows chosen are handed on in the list they came in, which is
    /// not made anew, beside a list of the file's row groups, and both are
    /// counted. Few are said among the file's rows, in two stretches more
    /// than their own however many row groups the file has.
    #[tokio::test]
    async fn the_rows_chosen_of_a_row_group_are_the_ones_its_scan_is_told_to_read() {
        use crate::short::tests::{made_with_fields, put_as, records};
        use datafusion::datasource::physical_plan::FileScanConfig;
        let dir = std::env::temp_dir().join(format!("siglake-provider-told-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (select, skip) = (RowSelector::select, RowSelector::skip);
        let stretch = std::mem::size_of::<RowSelector>();
        for (name, each, groups) in [("few", 1_000, 3), ("thousands", 4, 2_000)] {
            let (location, store, mut table) = made_with_fields(&dir.join(name), "t").await;
            let how = siglake::parquet_out::ParquetOptions { row_group_rows: each, ..Default::default() };
            put_as(&store, &mut table, "f0", &records(0, each * groups, "prompt"), Shape::Otel, true, &how).await;
            let footer = Arc::new(engine_footer(&dir.join(name)));
            assert_eq!(footer.num_row_groups(), groups);
            let file = Arc::new(File { key: Path::from("f0"), size: 1, rows: (each * groups) as u64, min_ts_ns: 0, max_ts_ns: 1, index: None, tail: 0 });
            let few = vec![skip(each / 4), select(each / 2), skip(each / 4)];
            let many: Vec<RowSelector> = (0..each / 2).flat_map(|_| [skip(1), select(1)]).collect();
            for row_group in [0, 1, groups - 1] {
                for chosen in [None, Some(few.clone()), Some(many.clone())] {
                    let its = chosen.as_ref().map_or(1, Vec::len);
                    let listed = groups == 3 && its == each;
                    let access = chosen.map_or(RowGroupAccess::Scan, |chosen| RowGroupAccess::Selection(RowSelection::from(chosen)));
                    let rows = if its == 1 { each } else { each / 2 } as u64;
                    let place = |access: &RowGroupAccess| match access {
                        RowGroupAccess::Selection(chosen) => chosen.iter().next().map(std::ptr::from_ref),
                        _ => None,
                    };
                    let mut wanted = ParquetAccessPlan::new_none(groups);
                    wanted.set(row_group, access.clone());
                    let unit = Unit { file: file.clone(), row_group, begins: (row_group * each) as u64, access, rows, times: None, footer: Some(Footer::by_itself(footer.clone())) };
                    let (came, held) = (place(&unit.access), unit.held() - std::mem::size_of::<PartitionedFile>() - "f0".len() - 512);
                    let told = unit.told(PartitionedFile::new("f0", 1)).unwrap();
                    let said = match (told.extension::<ParquetAccessPlan>(), told.extension::<ParquetRowSelection>()) {
                        (Some(plan), None) if listed => {
                            assert_eq!(place(&plan.inner()[row_group]), came);
                            assert_eq!(held, its * stretch + std::mem::size_of_val(plan.inner()) + groups);
                            plan.clone()
                        }
                        (None, Some(of_the_file)) if !listed => {
                            assert!(of_the_file.selection().iter().count() <= its + 2);
                            assert_eq!(held, (its + 2) * stretch);
                            ParquetAccessPlan::try_new_from_overall_row_selection(of_the_file.selection().clone(), footer.row_groups()).unwrap()
                        }
                        _ => panic!("row group {row_group} of {groups}, {its} stretches: not told in the way it should be"),
                    };
                    assert_eq!(said, wanted, "row group {row_group} of {groups}, {its} stretches");
                }
            }
            if groups != 3 {
                continue;
            }
            // Asked: what the scan says of each row group beside that, and the rows it gives.
            let engine = crate::Engine::with_catalog(&[("t".to_string(), location)], &crate::Options::default(), None).unwrap();
            for (sql, wanted, listed) in [("select body from t where service_name = 'svc-1'", vec![(0, Some(333)), (1, Some(334)), (2, Some(333))], true), ("select body from t where word_terms(body, '001500')", vec![(1, Some(1))], false)] {
                let mine = engine.mine();
                let (state, question) = crate::Engine::of_question(engine.asked(sql, None).await.unwrap(), &mine).into_parts();
                let plan = state.create_physical_plan(&question).await.unwrap();
                let mut said = Vec::new();
                plan.apply(|step| {
                    if let Some(scan) = step.downcast_ref::<DataSourceExec>().and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>()) {
                        for file in scan.file_groups.iter().flat_map(|files| files.iter()) {
                            assert_eq!(file.extension::<ParquetAccessPlan>().is_some(), listed, "{sql}");
                            let reads = file.extension::<Reads>().unwrap();
                            said.push((reads.row_group, reads.chosen));
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
                said.sort_unstable();
                assert_eq!(said, wanted, "{sql}");
                let rows: u64 = wanted.iter().filter_map(|(_, rows)| *rows).sum();
                let answer = engine.run(&format!("select count(distinct body) as n, count(body) as m from ({sql})")).await.unwrap().to_json().unwrap();
                assert!(answer.contains(&format!(r#"[{{"n":{rows},"m":{rows}}}]"#)), "{sql}: {answer}");
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What the tests of the joins' sides read: `few`, 600 log records in
    /// one file of six row groups, and `many`, 6,000 in one file of twelve.
    /// A record's body is its own and no other's, and the records of `few`
    /// are records 3,000 to 3,599 of `many` again.
    mod sides {
        use datafusion::execution::SessionStateBuilder;
        use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec};
        use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
        use datafusion::prelude::SessionContext;
        use siglake::parquet_out::ParquetOptions;

        use super::super::*;
        use crate::short::tests::{made, put_as, records};
        use crate::{Engine, Options, Unanswered, Within};

        const FEW: std::ops::Range<usize> = 3_000..3_600;
        const MANY: usize = 6_000;

        /// When record `row` is of.
        fn time(row: usize) -> i64 {
            1_700_000_000_000_000_000 + row as i64 * 1_000_000_000
        }

        /// A reader of the two tables, made under `dir`, that has read their
        /// lists of files, with `options` but for the processors it plans for.
        async fn reader(dir: &std::path::Path, options: Options) -> Engine {
            let _ = std::fs::remove_dir_all(dir);
            let (few, store, mut table) = made(dir, "few").await;
            put_as(&store, &mut table, "few0", &records(FEW.start, FEW.len(), "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 100, ..ParquetOptions::default() }).await;
            let (many, store, mut table) = made(dir, "many").await;
            put_as(&store, &mut table, "many0", &records(0, MANY, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
            let engine = Engine::with_catalog(&[("few".to_string(), few), ("many".to_string(), many)], &Options { target_partitions: 4, ..options }, None).unwrap();
            for table in ["few", "many"] {
                engine.run(&format!("select count(*) from {table}")).await.unwrap();
            }
            engine
        }

        /// The table `sql` reads, as the making of its plan asks it: with
        /// the session of the question `mine` is of, and the columns and
        /// filters its scan is given.
        async fn asked_of(engine: &Engine, mine: &crate::held::Mine, sql: &str) -> (datafusion::execution::session_state::SessionState, Arc<dyn datafusion::catalog::TableProvider>, Option<Vec<usize>>, Vec<datafusion::logical_expr::Expr>) {
            let frame = Engine::of_question(engine.asked(sql, None).await.unwrap(), mine);
            let (state, plan) = frame.into_parts();
            let plan = state.optimize(&plan).unwrap();
            let mut scans = Vec::new();
            datafusion::common::tree_node::TreeNode::apply(&plan, |node| {
                if let datafusion::logical_expr::LogicalPlan::TableScan(scan) = node {
                    scans.push((datafusion::datasource::source_as_provider(&scan.source)?, scan.projection.clone(), datafusion::logical_expr::expr_rewriter::unnormalize_cols(scan.filters.iter().cloned())));
                }
                Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert_eq!(scans.len(), 1, "{sql}: {}", plan.display_indent());
            let (table, projection, filters) = scans.pop().unwrap();
            (state, table, projection, filters)
        }

        async fn planned(ctx: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
            ctx.sql(sql).await.unwrap_or_else(|err| panic!("{sql}: {err}")).create_physical_plan().await.unwrap_or_else(|err| panic!("{sql}: {err}"))
        }

        fn words(plan: &Arc<dyn ExecutionPlan>) -> String {
            datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string()
        }

        /// The join nearest the top of `plan`: what it says of itself, the
        /// side it holds whole and the side it is handed rows of.
        fn join(plan: &Arc<dyn ExecutionPlan>) -> Option<(String, Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)> {
            if plan.is::<HashJoinExec>() || plan.is::<CrossJoinExec>() || plan.is::<NestedLoopJoinExec>() {
                let sides = plan.children();
                return Some((datafusion::physical_plan::displayable(plan.as_ref()).one_line().to_string(), sides[0].clone(), sides[1].clone()));
            }
            plan.children().into_iter().find_map(join)
        }

        /// The scans of data files under `plan`, the first of them first.
        fn scans(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
            let files = plan.downcast_ref::<DataSourceExec>().is_some_and(|scan| crate::named::parquet(scan).is_some());
            match files {
                true => vec![plan.clone()],
                false => plan.children().into_iter().flat_map(scans).collect(),
            }
        }

        /// Which of the two tables `plan` reads: the names of their files.
        fn reads(plan: &Arc<dyn ExecutionPlan>) -> Vec<&'static str> {
            let mut read = Vec::new();
            for scan in scans(plan) {
                let (config, _) = crate::named::parquet(scan.downcast_ref::<DataSourceExec>().unwrap()).unwrap();
                for file in config.file_groups.iter().flat_map(FileGroup::iter) {
                    let table = ["few0", "many0"].into_iter().find(|name| file.object_meta.location.as_ref().contains(*name)).expect("a file of one of the two");
                    if !read.contains(&table) {
                        read.push(table);
                    }
                }
            }
            read
        }

        /// How many rows `plan` says it gives, as DataFusion's rules are told.
        fn said(plan: &Arc<dyn ExecutionPlan>) -> Precision<usize> {
            StatisticsContext::new().compute_arc(plan, &StatisticsArgs::new()).unwrap().num_rows
        }

        /// The rows that answer `sql`, in an order of their own.
        async fn rows(engine: &Engine, sql: &str) -> Vec<String> {
            let answer = engine.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err:#}"));
            let reply: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
            let mut rows: Vec<String> = reply["rows"].as_array().unwrap().iter().map(|row| row.to_string()).collect();
            rows.sort();
            rows
        }

        /// The one number that answers `sql`.
        async fn number(engine: &Engine, sql: &str) -> i64 {
            let rows = rows(engine, sql).await;
            assert_eq!(rows.len(), 1, "{sql}");
            let row: serde_json::Value = serde_json::from_str(&rows[0]).unwrap();
            row.as_object().unwrap().values().next().unwrap().as_i64().unwrap_or_else(|| panic!("{sql}: {row}"))
        }

        #[test]
        fn a_scan_that_is_asked_something_says_its_rows_at_the_most_and_no_more() {
            use arrow::datatypes::Field;
            let schema = Schema::new(vec![Field::new(col::TIMESTAMP_NS, DataType::Int64, false), Field::new("body", DataType::Utf8, true)]);
            let told = at_most(&schema, 42);
            assert_eq!((told.num_rows, told.total_byte_size), (Precision::Inexact(42), Precision::Absent));
            assert_eq!(told.column_statistics.len(), 2);
            for column in &told.column_statistics {
                assert_eq!((&column.min_value, &column.max_value, &column.null_count, &column.distinct_count), (&Precision::Absent, &Precision::Absent, &Precision::Absent, &Precision::Absent));
            }
            assert_eq!(at_most(&schema, 0).num_rows, Precision::Inexact(0));
        }

        /// A table crossed with a few rows of values has the values held and
        /// the table's rows handed to the join on the scan's own streams,
        /// whichever is written first; and the rows are the same.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_table_crossed_with_a_few_values_is_not_the_side_held() {
            let dir = std::env::temp_dir().join(format!("siglake-sides-cross-{}", std::process::id()));
            let engine = reader(&dir, Options::default()).await;
            let values = "(values (1, 0.5), (2, 1.0), (3, 2.5)) as v(i, hi)";
            let (from, chosen) = (time(2_750), "f.log_attributes['tool'] = 't1'");
            // The table asked: a range of time that cuts a row group, which is two scans put together;
            // a comparison left to the scan; comparisons DataFusion makes above a scan of every row
            // (such a scan said how many rows it has before this, and its table was not held then
            // either); and the shape of a quantile from histograms' buckets, which groups what the
            // join hands on.
            let asked = [
                ("f.body, v.hi".to_string(), "many", format!("f.timestamp_ns >= {from}"), String::new(), (MANY - 2_750) * 3),
                ("f.body, v.i".to_string(), "many", "f.service_name = 'svc-1'".to_string(), String::new(), MANY / 3 * 3),
                ("f.body, v.i".to_string(), "few", "length(f.body) >= 0".to_string(), String::new(), FEW.len() * 3),
                ("f.body, v.i".to_string(), "many", chosen.to_string(), String::new(), MANY / 5 * 3),
                ("f.service_name, v.i, count(*), max(f.timestamp_ns) filter (where v.hi > 0.75)".to_string(), "many", format!("f.timestamp_ns >= {from} and {chosen}"), " group by f.service_name, v.i".to_string(), 9),
            ];
            for (columns, table, holds, groups, answer) in asked {
                let ways = [format!("select {columns} from {table} f cross join {values} where {holds}{groups}"), format!("select {columns} from {values} cross join {table} f where {holds}{groups}")];
                for sql in &ways {
                    let plan = planned(&engine.ctx, sql).await;
                    let (kind, held, handed) = join(&plan).unwrap_or_else(|| panic!("no join in {}", words(&plan)));
                    assert!(kind.starts_with("CrossJoinExec"), "{sql}:\n{}", words(&plan));
                    assert!(reads(&held).is_empty() && reads(&handed) == [&format!("{table}0")[..]], "{sql}:\n{}", words(&plan));
                }
                let (first, second) = (rows(&engine, &ways[0]).await, rows(&engine, &ways[1]).await);
                assert_eq!(first.len(), answer, "{}", ways[0]);
                assert!(first == second, "{} and {} differ", ways[0], ways[1]);
            }
            // A table that has no row in the range is no scan, and the join has no rows.
            let none = format!("select f.body, v.i from many f cross join {values} where f.timestamp_ns > {}", time(MANY));
            assert!(scans(&planned(&engine.ctx, &none).await).is_empty() && rows(&engine, &none).await.is_empty());
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// Of two tables joined by a column, the one with fewer rows to read
        /// is the side the join holds, whichever is written first: held in
        /// one place where it is small, and dealt out by the column, as the
        /// other side then is, where neither is. The fewer rows are the
        /// scans' own figures: `many` read from a time that leaves it one
        /// row group is the side held, and `few` is not. A side that is two
        /// scans, of the row groups a range cuts and of those inside it,
        /// says the sum of the two.
        #[tokio::test(flavor = "multi_thread")]
        async fn of_two_tables_joined_the_one_with_fewer_rows_to_read_is_held() {
            let dir = std::env::temp_dir().join(format!("siglake-sides-hash-{}", std::process::id()));
            let engine = reader(&dir, Options::default()).await;
            // The same reader with no side small enough to be held in one place.
            let dealing = {
                let state = engine.ctx.state();
                let mut config = state.config().clone().with_create_default_catalog_and_schema(false);
                config.options_mut().optimizer.hash_join_single_partition_threshold = 0;
                config.options_mut().optimizer.hash_join_single_partition_threshold_rows = 0;
                SessionContext::new_with_state(SessionStateBuilder::new_from_existing(state).with_config(config).build())
            };
            let few = format!("f.timestamp_ns >= {}", time(FEW.start));
            // (what `many` is asked, the side held, the rows of the join by the body)
            // The third is two scans of `many` put together, a row group the range cuts and a row group
            // inside it, each of fewer rows than `few` and the two of more: it is their sum a join goes by.
            let cut_and_whole = format!("m.timestamp_ns >= {} and m.timestamp_ns < {}", time(2_750), time(3_500));
            let asked = [
                (format!("m.timestamp_ns >= {}", time(2_750)), "few0", FEW.len()),
                (format!("m.timestamp_ns >= {}", time(5_750)), "many0", 0),
                (cut_and_whole.clone(), "few0", 500),
            ];
            for (many, held_side, answer) in asked {
                let handed_side = if held_side == "few0" { "many0" } else { "few0" };
                let ways = [
                    format!("select f.body as a, m.service_name as b from few f join many m on f.body = m.body where {few} and {many}"),
                    format!("select f.body as a, m.service_name as b from many m join few f on f.body = m.body where {few} and {many}"),
                ];
                for sql in &ways {
                    for (ctx, mode) in [(&engine.ctx, "mode=CollectLeft"), (&dealing, "mode=Partitioned")] {
                        let plan = planned(ctx, sql).await;
                        let (kind, held, handed) = join(&plan).unwrap_or_else(|| panic!("no join in {}", words(&plan)));
                        assert!(kind.starts_with("HashJoinExec") && kind.contains(mode), "{sql}: {mode}:\n{}", words(&plan));
                        assert!(reads(&held) == [held_side] && reads(&handed) == [handed_side], "{sql}: {mode}:\n{}", words(&plan));
                        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
                        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), answer, "{sql}: {mode}");
                    }
                }
                let (first, second) = (rows(&engine, &ways[0]).await, rows(&engine, &ways[1]).await);
                assert!(first.len() == answer && first == second, "{} and {} differ", ways[0], ways[1]);
            }
            // By a condition alone, the same: 600 rows are held and not 3,250.
            let later = format!("m.timestamp_ns > f.timestamp_ns + {}", 2_398 * 1_000_000_000i64);
            let many = format!("m.timestamp_ns >= {}", time(2_750));
            for sql in [format!("select count(*) from few f join many m on {later} where {few} and {many}"), format!("select count(*) from many m join few f on {later} where {few} and {many}")] {
                let plan = planned(&engine.ctx, &sql).await;
                let (kind, held, handed) = join(&plan).unwrap_or_else(|| panic!("no join in {}", words(&plan)));
                assert!(kind.starts_with("NestedLoopJoinExec") && reads(&held) == ["few0"] && reads(&handed) == ["many0"], "{sql}:\n{}", words(&plan));
                assert_eq!(number(&engine, &sql).await, 180_900, "{sql}");
            }
            // What the two sides say. `few` from its first time on is every row group of it, one scan.
            // `many` from within its sixth row group is two scans put together: the six row groups
            // inside the range, and the one the range cuts. What a join is told of the side is the
            // two figures added.
            let one = planned(&engine.ctx, &format!("select f.body from few f where {few}")).await;
            let two = planned(&engine.ctx, &format!("select m.body from many m where {many}")).await;
            let mut told: Vec<Precision<usize>> = scans(&two).iter().map(said).collect();
            told.sort_by_key(|rows| *rows.get_value().unwrap());
            let three = planned(&engine.ctx, &format!("select m.body from many m where {cut_and_whole}")).await;
            let seen = (scans(&one).iter().map(said).collect::<Vec<_>>(), told, said(&two), scans(&three).iter().map(said).collect::<Vec<_>>(), said(&three));
            let most = Precision::Inexact;
            assert_eq!(seen, (vec![most(FEW.len())], vec![most(500), most(3_000)], most(3_500), vec![most(500), most(500)], most(1_000)), "{}\n{}\n{}", words(&one), words(&two), words(&three));
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// No count is answered from what a scan says it gives at the most:
        /// each is the count of the rows, with something asked of them, under
        /// a limit and past an offset, and of what a join hands on. And a
        /// scan says an exact figure only where it gives every row of its
        /// table, the table asked nothing.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_count_is_of_the_rows_and_not_of_what_a_scan_says_at_the_most() {
            let dir = std::env::temp_dir().join(format!("siglake-sides-count-{}", std::process::id()));
            let engine = reader(&dir, Options::default()).await;
            let (from, fifth) = (time(2_750), "length(log_attributes['sometimes']) > 1");
            // Of every row with nothing asked: answered as it was.
            assert_eq!(number(&engine, "select count(*) from many").await, MANY as i64);
            let counts = [
                (format!("select count(*) from many where timestamp_ns >= {from}"), MANY - 2_750),
                (format!("select count(*) from many where {fifth}"), MANY / 5),
                (format!("select count(*) from many where not ({fifth})"), MANY / 5 * 4),
                ("select count(*) from many where length(body) > 1000".to_string(), 0),
                ("select count(*) from many where log_attributes['tool'] = 't1'".to_string(), MANY / 5),
                // Under a limit and past an offset: where DataFusion reckons fewer rows pass than do,
                // and where it reckons more.
                (format!("select count(*) from (select body from many where not ({fifth}) limit 100 offset 1300)"), 100),
                (format!("select count(*) from (select body from many where not ({fifth}) offset 4790)"), 10),
                (format!("select count(*) from (select body from many where {fifth} limit 100 offset 1195)"), 5),
                (format!("select count(*) from (select body from many where {fifth} offset 1200)"), 0),
                (format!("select count(*) from (select body from many where timestamp_ns >= {from} limit 7)"), 7),
                (format!("select count(*) from (select body from many where timestamp_ns >= {from} offset 3245)"), 5),
                ("select count(*) from (select body from many limit 7 offset 5998)".to_string(), 2),
                // Of joins, and of two scans put together.
                (format!("select count(*) from few f join many m on f.body = m.body where f.timestamp_ns >= {} and m.timestamp_ns >= {from}", time(FEW.start)), FEW.len()),
                (format!("select count(*) from few f cross join (values (1), (2), (3)) as v(i) where f.timestamp_ns >= {}", time(FEW.start + 100)), 1_500),
                (format!("select count(*) from (select body from few where timestamp_ns >= {} union all select body from many where {fifth})", time(FEW.start)), FEW.len() + MANY / 5),
            ];
            for (sql, answer) in &counts {
                assert_eq!(number(&engine, sql).await, *answer as i64, "{sql}");
                // A scan says an exact figure only where it gives every row of its table: one that
                // the table is asked nothing of, whatever a filter above it then asks.
                let plan = planned(&engine.ctx, sql).await;
                for scan in scans(&plan) {
                    let whole = if reads(&scan) == ["few0"] { FEW.len() } else { MANY };
                    assert!(matches!(said(&scan), Precision::Inexact(rows) if rows <= whole) || said(&scan) == Precision::Exact(whole), "{sql}: {:?} of\n{}", said(&scan), words(&plan));
                }
            }
            // The least and the greatest time with a count, where the scan says neither.
            let sql = format!("select count(*) as n, min(timestamp_ns) as first, max(timestamp_ns) as last from many where timestamp_ns >= {from}");
            let row: serde_json::Value = serde_json::from_str(&rows(&engine, &sql).await[0]).unwrap();
            assert_eq!((row["n"].as_i64(), row["first"].as_i64(), row["last"].as_i64()), (Some(3_250), Some(from), Some(time(MANY - 1))), "{sql}");
            // A scan of every row with nothing asked says how many they are, as it did.
            let plan = planned(&engine.ctx, "select body from many").await;
            assert_eq!(scans(&plan).iter().map(said).collect::<Vec<_>>(), [Precision::Exact(MANY)], "{}", words(&plan));
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// What a scan says it gives at the most is the rows it is to read:
        /// the rows an index chose where one did, the row groups' rows
        /// where a comparison is left to the scan, and the rows a limit
        /// leaves where any rows will do. It is never fewer than the rows
        /// that come.
        #[tokio::test(flavor = "multi_thread")]
        async fn what_a_scan_says_is_the_rows_it_is_to_read() {
            let dir = std::env::temp_dir().join(format!("siglake-sides-rows-{}", std::process::id()));
            let engine = reader(&dir, Options::default()).await;
            // (the question, the rows that come, what its scans say they give, the least first)
            let exact = Precision::Exact;
            let most = Precision::Inexact;
            let asked = [
                // Every row of the table, whatever a filter above the scan asks: exact, as it was.
                ("select body from many where length(log_attributes['sometimes']) > 1".to_string(), MANY / 5, vec![exact(MANY)]),
                // A comparison the scan is left to make: every row group's rows.
                ("select body from many where service_name = 'svc-1'".to_string(), MANY / 3, vec![most(MANY)]),
                // A time range that cuts a row group: the row groups inside it, and the one it cuts.
                (format!("select body from many where timestamp_ns >= {} and length(body) >= 0", time(2_750)), MANY - 2_750, vec![most(500), most(3_000)]),
                // Rows an index chose: those rows.
                ("select body from many where word_terms(body, '000042')".to_string(), 1, vec![most(1)]),
                // Under a limit, where any rows will do: the rows the limit leaves to read.
                ("select body from many limit 5".to_string(), 5, vec![most(5)]),
                (format!("select body from many where timestamp_ns >= {} limit 5", time(3_000)), 5, vec![most(5)]),
                // No row group to read: no scan.
                (format!("select body from many where timestamp_ns >= {}", time(MANY)), 0, vec![]),
            ];
            let mut seen = Vec::new();
            let mut expected = Vec::new();
            for (sql, come, say) in asked {
                let plan = planned(&engine.ctx, &sql).await;
                let mut told: Vec<Precision<usize>> = scans(&plan).iter().map(said).collect();
                told.sort_by_key(|rows| *rows.get_value().unwrap());
                let answer = engine.run(&sql).await.unwrap_or_else(|err| panic!("{sql}: {err:#}"));
                let reply: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
                let came = reply["rows"].as_array().unwrap().len();
                // Never fewer than the rows that come, and what the reader says it read for the answer.
                let all: usize = told.iter().map(|rows| *rows.get_value().unwrap()).sum();
                let read: u64 = answer.stats.as_object().unwrap().iter().filter(|(key, _)| key.ends_with("rows_to_read")).filter_map(|(_, rows)| rows.as_u64()).sum();
                seen.push((sql.clone(), came, told, came <= all, read));
                expected.push((sql, come, say, true, all as u64));
            }
            assert_eq!(seen, expected);
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// A side a join holds whole is counted with what the question
        /// holds: a join that would hold more than questions may is given
        /// up for memory. A table crossed with a few values is no longer
        /// held, so a question that holds the values is answered by a
        /// reader that could not have held the table's rows.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_side_held_whole_is_counted_with_what_questions_hold() {
            let dir = std::env::temp_dir().join(format!("siglake-sides-held-{}", std::process::id()));
            // 600 rows of `few` with their long text are a megabyte and a half.
            let engine = reader(&dir, Options { questions_memory_bytes: 1 << 20, ..Options::default() }).await;
            let few = format!("f.timestamp_ns >= {}", time(FEW.start));
            let crossed = format!("select f.log_attributes['prompt'] as p, v.i from few f cross join (values (1), (2)) as v(i) where {few}");
            assert_eq!(rows(&engine, &crossed).await.len(), FEW.len() * 2);
            let joined = format!("select f.log_attributes['prompt'] as p, m.service_name from few f join many m on f.body = m.body where {few} and m.timestamp_ns >= {}", time(2_750));
            let plan = planned(&engine.ctx, &joined).await;
            let (kind, held, _) = join(&plan).unwrap();
            assert!(kind.contains("mode=CollectLeft") && reads(&held) == ["few0"], "{}", words(&plan));
            assert!(matches!(engine.run_within(&joined, Within::default()).await, Err(Unanswered::Memory(_))), "{joined}");
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// What a question's plan holds is counted to the question itself
        /// as it is to every question's together: by the steps of its
        /// plan, by a file's index for the rows it chose, and by what is
        /// run with the session the plan is made in. The reader goes by
        /// the question's own count when it waits for what a question held
        /// ([`crate::held::Mine::back`]): a plan that counted past it would
        /// be waited for by no reply.
        #[tokio::test(flavor = "multi_thread")]
        async fn what_a_questions_plan_holds_is_counted_to_the_question() {
            use datafusion::execution::memory_pool::MemoryConsumer;
            use std::time::Duration;
            let dir = std::env::temp_dir().join(format!("siglake-sides-own-{}", std::process::id()));
            let engine = reader(&dir, Options::default()).await;
            // What the question holds and what every question holds, once
            // they are the same twice over: the tasks of a plan whose rows
            // are not taken come to rest.
            async fn at_rest(engine: &Engine, rows: &crate::Rows) -> (usize, usize) {
                let (began, mut last) = (Instant::now(), (usize::MAX, usize::MAX));
                loop {
                    let now = (rows.mine.own().held(), engine.questions_memory());
                    if (now == last && now.0 == now.1 && now.0 > 0) || began.elapsed() > Duration::from_secs(10) {
                        return now;
                    }
                    last = now;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            // The steps of a plan: groups held while the first of them are given.
            let sql = "select value % 200000 as k, count(*) as n from generate_series(1, 1000000) group by 1";
            let mut rows = engine.rows_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{sql}: {why:?}"));
            assert!(rows.next().await.is_some_and(|batch| batch.is_ok_and(|batch| batch.num_rows() > 0)), "{sql}");
            let (own, all) = at_rest(&engine, &rows).await;
            assert!(own > 0 && own == all, "{sql}: the question holds {own} bytes of the {all} that questions hold");
            // Let go of, it holds what its tasks hold until they have ended, and then nothing.
            let own = rows.mine.own();
            drop(rows);
            let ended = Instant::now();
            while (own.held() > 0 || engine.questions_memory() > 0) && ended.elapsed() < Duration::from_secs(10) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!((own.held(), engine.questions_memory(), engine.questions_memory_returning()), (0, 0, 0), "{sql}");
            // The rows a file's index chooses: their room is asked of the
            // question's count too, on the tasks the lookups are given, and
            // is given back once the rows to read are known. So a question
            // the reader has let go of is refused it there, as that and not
            // as one for which there was no room; one it has not let go of
            // is given it.
            let chosen = "select body from many where word_terms(body, '000042')";
            let from = time(2_750);
            let mut given = Vec::new();
            for asked in [chosen.to_string(), format!("select count(*) from many where timestamp_ns >= {from} and word_terms(body, 'zzzzzz')")] {
                let leave = Arc::<crate::held::Leave>::default();
                leave.gone();
                let outcome = crate::held::leaving(leave, async {
                    match engine.rows_within(&asked, Within::default()).await {
                        Err(why) => format!("{why:#}"),
                        Ok(mut rows) => loop {
                            match rows.next().await {
                                Some(Ok(_)) => {}
                                Some(Err(why)) => break format!("{why:#}"),
                                None => break "answered".to_string(),
                            }
                        },
                    }
                })
                .await;
                if !outcome.contains("the reader has let go of the question") {
                    given.push(format!("{asked}, let go of: {outcome}"));
                }
                assert_eq!((engine.questions_memory(), engine.questions_memory_returning()), (0, 0), "{asked}");
            }
            assert_eq!(self::rows(&engine, chosen).await.len(), 1);
            // And the lookups a count is answered by while its plan is
            // made. They are asked here of the table as the plan's making
            // asks it, with the question's session and what its scan is
            // given, and nothing is run after them: the step that counts
            // rows asks for memory too, and would be refused whatever the
            // lookups were given. By a column: of a file the question's
            // times take whole, and of one they cut through, whose rows the
            // index chooses and which is then read for their times.
            for (chosen, of) in [
                ("word_terms(body, '000042')".to_string(), "a file taken whole"),
                (format!("timestamp_ns >= {from} and word_terms(body, 'zzzzzz')"), "a file cut through, no row chosen"),
                (format!("timestamp_ns >= {from} and word_terms(body, '002800')"), "a file cut through, a row chosen"),
            ] {
                for let_go in [true, false] {
                    let mine = engine.mine();
                    let (state, table, _, filters) = asked_of(&engine, &mine, &format!("select service_name from many where {chosen}")).await;
                    if let_go {
                        mine.own().let_go();
                    }
                    let outcome = match table.downcast_ref::<LogsTable>().expect("the table").count_by(&state, &[col::SERVICE_NAME.to_string()], &filters).await {
                        Ok(counts) => format!("counted {}", counts.values().sum::<u64>()),
                        Err(why) => why.to_string(),
                    };
                    if outcome.contains("the reader has let go of the question") != let_go {
                        given.push(format!("counted by a column, {of}, let go of {let_go}: {outcome}"));
                    }
                    drop(mine);
                    assert_eq!((engine.questions_memory(), engine.questions_memory_returning()), (0, 0), "{chosen}");
                }
            }
            // Within a time alone, of a table whose indexes are known to
            // list their rows by the minute: of a file the time cuts
            // through, the rows of the minute at the range's end.
            let listed = {
                let location = format!("file://{}", dir.join("listed").display());
                let store = Store::open(&location.parse().unwrap(), "us-west-2").unwrap().unwrap();
                let how = siglake::iceberg::TableOptions { shape: Shape::Otel, fields: true, minutes: true, ..Default::default() };
                let mut table = siglake::iceberg::Table::open_or_create(store.clone(), how).await.unwrap();
                put_as(&store, &mut table, "listed0", &records(0, MANY, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
                let listed = Engine::with_catalog(&[("listed".to_string(), location)], &Options { target_partitions: 4, ..Options::default() }, None).unwrap();
                assert_eq!(self::rows(&listed, "select count(*) from listed").await.len(), 1);
                listed
            };
            for let_go in [true, false] {
                let mine = listed.mine();
                let (state, table, projection, filters) = asked_of(&listed, &mine, &format!("select count(*) from listed where timestamp_ns >= {from}")).await;
                if let_go {
                    mine.own().let_go();
                }
                let by_minute = || table.downcast_ref::<LogsTable>().expect("the table").work.files_by_minute.load(Relaxed);
                let before = by_minute();
                let outcome = match table.scan(&state, projection.as_deref(), &filters, None).await {
                    Ok(_) => "planned".to_string(),
                    Err(why) => why.to_string(),
                };
                assert_eq!(by_minute() - before, 1, "the file was not asked by the minute");
                if outcome.contains("the reader has let go of the question") != let_go {
                    given.push(format!("counted within a time by the minute, let go of {let_go}: {outcome}"));
                }
                drop(mine);
                assert_eq!((listed.questions_memory(), listed.questions_memory_returning()), (0, 0));
            }
            assert!(given.is_empty(), "lookups for a question let go of were given room, or one not let go of was refused: {given:#?}");
            // What is run while a plan is made is run with the session the
            // plan is made in, which is the question's.
            let mine = engine.mine();
            let frame = Engine::of_question(engine.asked("select service_name, count(*) from many group by 1", None).await.unwrap(), &mine);
            let (state, _) = frame.into_parts();
            let task = crate::held::task_of(&state);
            let step = MemoryConsumer::new("a count").register(task.memory_pool());
            step.try_grow(4096).expect("no most");
            assert_eq!((mine.own().held(), engine.questions_memory()), (4096, 4096));
            drop(step);
            assert_eq!((mine.own().held(), engine.questions_memory()), (0, 0));
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// That what a question asks of the scans' room and of a table's
    /// store is asked as that question's, from the engine down: the room
    /// and the pace take turns by asker, and are first come among those
    /// they are not told of. The tests are on a clock that is stepped:
    /// the store is files on this machine, read as fast as they are, and
    /// the times are the pace's.
    mod askers {
        use std::time::Duration;

        use siglake::catalog::{Catalog, TableName};
        use siglake::iceberg::{Table, TableOptions};
        use siglake::parquet_out::ParquetOptions;
        use siglake::sink::{SinkSpec, Store};

        use super::super::*;
        use crate::short::tests::{made, made_as, put_as, records, records_at};
        use crate::{Engine, Options, Within};

        /// A question that reads a long attribute of every record, more
        /// than a hundred kilobytes of it in a row group, and one that
        /// reads the one record an index names. Each has one row.
        const LONG: &str = "select count(*) from logs where length(log_attributes['prompt']) > 100000";
        const SHORT: &str = "select body from logs where word_terms(body, '000042')";
        /// A question that reads a short column of every record, a few
        /// hundred bytes of it in a row group. It has one row.
        const SMALL: &str = "select count(*) from logs where length(body) > 100000";
        /// A count by a column's values from a time inside the table's one
        /// file, which a table whose indexes are known to hold that
        /// column's values answers while its plan is made ([`counts`]):
        /// the indexes count no file a time cuts through, so its rows are
        /// read then ([`LogsTable::count_by`]).
        const COUNTED: &str = "select service_name, count(*) as n from logs where timestamp_ns >= 1700000000500000000 group by 1";

        /// A table of logs whose indexes are known to hold the values of
        /// its columns.
        fn counts() -> TableOptions {
            TableOptions { shape: Shape::Otel, fields: true, ..TableOptions::default() }
        }

        fn scratch(what: &str) -> std::path::PathBuf {
            let dir = std::env::temp_dir().join(format!("siglake-askers-{what}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            dir
        }

        /// A reader of `logs`, 6,000 log records in one file of sixty row
        /// groups, that has read its list of files.
        async fn reader(dir: &std::path::Path, options: Options) -> Arc<Engine> {
            reader_of(dir, options, TableOptions { shape: Shape::Otel, ..TableOptions::default() }).await
        }

        /// The same, of a table that is as `how` says.
        async fn reader_of(dir: &std::path::Path, options: Options, how: TableOptions) -> Arc<Engine> {
            let (logs, store, mut table) = made_as(dir, "logs", how).await;
            put_as(&store, &mut table, "logs0", &records(0, 6_000, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 100, ..ParquetOptions::default() }).await;
            let engine = Engine::with_catalog(&[("logs".to_string(), logs)], &Options { target_partitions: 4, ..options }, None).unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            Arc::new(engine)
        }

        /// How many rows answer `sql`: answered whole, or as its rows come.
        async fn rows_of(engine: &Engine, sql: &str, as_they_come: bool) -> usize {
            if !as_they_come {
                let answer = engine.run_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
                return answer.rows();
            }
            let mut rows = engine.rows_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
            let mut came = 0;
            while let Some(batch) = rows.next().await {
                came += batch.unwrap_or_else(|why| panic!("{sql}: {why}")).num_rows();
            }
            came
        }

        /// The long question and, `after` that long, the short one: how
        /// long each took, the short one first. The long one is still
        /// being answered when the short one has been. `then` is called
        /// as the short one is asked.
        async fn beside(engine: &Arc<Engine>, as_they_come: bool, after: Duration, then: impl FnOnce()) -> (Duration, Duration) {
            beside_of(engine, SHORT, as_they_come, after, then).await
        }

        /// The same, with `short` for the short question.
        async fn beside_of(engine: &Arc<Engine>, short: &'static str, as_they_come: bool, after: Duration, then: impl FnOnce()) -> (Duration, Duration) {
            let asked = |sql: &'static str| {
                let engine = engine.clone();
                tokio::spawn(async move {
                    let began = tokio::time::Instant::now();
                    assert_eq!(rows_of(&engine, sql, as_they_come).await, 1, "{sql}");
                    began.elapsed()
                })
            };
            let long = asked(LONG);
            tokio::time::sleep(after).await;
            then();
            let short = asked(short).await.unwrap();
            assert!(!long.is_finished(), "the short question was answered in {short:?}, and the long one before it");
            (short, long.await.unwrap())
        }

        #[tokio::test(start_paused = true)]
        async fn the_scans_of_one_question_wait_for_room_as_one_question() {
            // A question of two scans, each of the table's sixty row groups.
            let sql = "select count(*) from (select body from logs where length(log_attributes['prompt']) > 100000 union all select body from logs where length(log_attributes['sometimes']) > 100000)";
            for as_they_come in [false, true] {
                let dir = scratch(if as_they_come { "one-as-they-come" } else { "one" });
                // Room for one row group at a time, whatever it holds.
                let engine = reader(&dir, Options { scans_memory_bytes: 1, ..Options::default() }).await;
                let room = engine.scan_room.clone().expect("the scans' room");
                assert_eq!(rows_of(&engine, sql, as_they_come).await, 1);
                // The row groups of both scans waited, and as those of the
                // one question they are of: of scans not told whose they
                // are, each is an asker of its own.
                let waited = room.waits.load(Relaxed);
                assert!(waited > 60, "{waited} row groups waited for room, as they come: {as_they_come}");
                assert_eq!(room.questions_most.load(Relaxed), 1, "as they come: {as_they_come}");
                let _ = std::fs::remove_dir_all(&dir);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn two_questions_take_turns_for_the_scans_room() {
            let dir = scratch("room");
            // Room for one row group at a time, and half a megabyte a
            // second of the table's store: a row group of the long
            // question is a quarter of a second and more in the reading,
            // and its sixty a quarter of a minute.
            let engine = reader(&dir, Options { scans_memory_bytes: 1, store_bytes_a_second: 1 << 19, store_burst_bytes: 0, ..Options::default() }).await;
            let room = engine.scan_room.clone().expect("the scans' room");
            // The short question comes a second on, when the long one's
            // row groups are being read: one that came with it would be
            // answered before the long one had read its plan's part of
            // the store, its few small reads being sent first at the
            // pace.
            // That it is so then is held: all but a few of the long
            // one's sixty row groups have come to wait for room, which
            // none does before its plan is made.
            let (short, long) = beside(&engine, false, Duration::from_secs(1), || {
                let waited = room.waits.load(Relaxed);
                assert!(waited >= 50, "{waited} row groups had waited for room a second on: the long question's plan was not made yet");
            })
            .await;
            // Row groups of both waited for room at once. The short
            // question's waited for the one being read and no more: not
            // for the fifty and more of the long question that had come
            // before it, which is all of the long question's time.
            assert_eq!(room.questions_most.load(Relaxed), 2);
            assert!(long > Duration::from_secs(5) && short * 4 < long, "the short question in {short:?}, the long one in {long:?}");
            let _ = std::fs::remove_dir_all(&dir);
        }

        #[tokio::test(start_paused = true)]
        async fn two_questions_reads_take_turns_at_a_tables_pace() {
            for as_they_come in [false, true] {
                let dir = scratch(if as_they_come { "pace-as-they-come" } else { "pace" });
                // Half a megabyte a second of the table's store, and room
                // for every row group: the long question asks for its
                // quarter of a minute of reads at once.
                let engine = reader(&dir, Options { store_bytes_a_second: 1 << 19, store_burst_bytes: 0, ..Options::default() }).await;
                let (short, long) = beside(&engine, as_they_come, Duration::from_millis(100), || ()).await;
                // Reads of both waited at the pace at once, and it was told
                // whose each was: two askers, where reads that do not say
                // whose they are would be one.
                assert_eq!(engine.reads.pace_questions_most.load(Relaxed), 2, "as they come: {as_they_come}");
                assert!(long > Duration::from_secs(5) && short * 4 < long, "the short question in {short:?}, the long one in {long:?}, as they come: {as_they_come}");
                // How many reads were sent for having been passed is said
                // with the reader's own sums: the count itself.
                let passed = engine.reads.pace_passed.fetch_add(3, Relaxed) + 3;
                assert_eq!(engine.totals()["pace_passed"].as_u64(), Some(passed), "as they come: {as_they_come}");
                let _ = std::fs::remove_dir_all(&dir);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn a_question_of_small_reads_is_not_behind_a_read_of_a_long_one_for_each_of_its_own() {
            let dir = scratch("pace-small");
            // Half a megabyte a second of the table's store, and room for
            // every row group: the long question asks for its sixty reads
            // at once, a quarter of a second each, and the other for its
            // sixty of a few hundred bytes while they wait.
            let engine = reader(&dir, Options { store_bytes_a_second: 1 << 19, store_burst_bytes: 0, ..Options::default() }).await;
            let gets = engine.reads.gets.load(Relaxed);
            let (small, long) = beside_of(&engine, SMALL, false, Duration::from_millis(100), || ()).await;
            let gets = engine.reads.gets.load(Relaxed) - gets;
            assert_eq!(engine.reads.pace_questions_most.load(Relaxed), 2);
            assert!(gets > 100, "{gets} reads of the two");
            // The turns are by what each question has had, in bytes: all
            // that the small one reads is less than one read of the long
            // one's, and it waits for those of the long one's that had
            // their times when its own came and for no other: 0.4 s here,
            // beside the long one's 14.6. With a read of each question in
            // turn it waits behind one of the long one's for each of its
            // own, and is answered when the long one is: in 14.3 s.
            assert!(long > Duration::from_secs(5) && small * 8 < long, "the question of small reads in {small:?}, the long one in {long:?}");
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// The five latest rows of a table, by its time to the nanosecond.
        const LATEST: &str = "select timestamp_ns from logs order by timestamp_ns desc limit 5";

        /// A reader of `logs`, `rows` log records in one file, in row
        /// groups of a hundred whose times span one another: record `i`
        /// is at the second `(i % 100) * 10 + i / 100`, so that the latest
        /// record of each row group is a second after that of the row
        /// group before. The latest few records are one in each of the
        /// last row groups, and which they are is found by reading the
        /// times of four row groups at once while the plan is made, and
        /// then of those that reach what the four give
        /// ([`crate::bound`]): the reader reads them however little its
        /// scan would read without them.
        async fn spanning(dir: &std::path::Path, rows: usize, options: Options) -> Arc<Engine> {
            let (logs, store, mut table) = made(dir, "logs").await;
            let at = |i: usize| 1_700_000_000_000_000_000 + ((i % 100) * 10 + i / 100) as i64 * 1_000_000_000;
            put_as(&store, &mut table, "logs0", &records_at(0, rows, "prompt", at), Shape::Otel, true, &ParquetOptions { row_group_rows: 100, ..ParquetOptions::default() }).await;
            let engine = Engine::with_catalog(&[("logs".to_string(), logs)], &Options { target_partitions: 4, read_times_from_bytes: 0, ..options }, None).unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            Arc::new(engine)
        }

        /// The times read to make a plan are read by scans of one row
        /// group each, run in tasks of their own, and wait for the scans'
        /// room as the question's whose plan it is: the scans are made in
        /// the task that makes the plan, which is where a scan is told
        /// whose it is. Made in the tasks that run them they would be
        /// nobody's, each an asker of its own.
        #[tokio::test(start_paused = true)]
        async fn the_times_read_to_make_a_plan_wait_for_room_as_their_question() {
            let dir = scratch("times-room");
            // Room for one row group at a time, whatever it holds.
            let engine = spanning(&dir, 600, Options { scans_memory_bytes: 1, ..Options::default() }).await;
            let room = engine.scan_room.clone().expect("the scans' room");
            // The plan and no more: nothing but the times is read for it.
            let plan = engine.plan_run(LATEST).await.unwrap();
            assert!(plan.contains("TimesReadExec: read when planned: the times of "), "{plan}");
            // Four row groups' times were asked for at once, and three of
            // them waited: as one asker's.
            let waited = room.waits.load(Relaxed);
            assert!(waited >= 3, "{waited} row groups' times waited for room");
            assert_eq!(room.questions_most.load(Relaxed), 1);
            let _ = std::fs::remove_dir_all(&dir);
            // And the question whole, its times and then its scan's row groups.
            for as_they_come in [false, true] {
                let dir = scratch(if as_they_come { "times-room-as-they-come" } else { "times-room-whole" });
                let engine = spanning(&dir, 600, Options { scans_memory_bytes: 1, ..Options::default() }).await;
                let room = engine.scan_room.clone().expect("the scans' room");
                assert_eq!(rows_of(&engine, LATEST, as_they_come).await, 5);
                let waited = room.waits.load(Relaxed);
                assert!(waited >= 3, "{waited} row groups waited for room, as they come: {as_they_come}");
                assert_eq!(room.questions_most.load(Relaxed), 1, "as they come: {as_they_come}");
                let _ = std::fs::remove_dir_all(&dir);
            }
        }

        /// And they are read of the table's store as that question's,
        /// byte for byte: counted to it, and paced as its reads are.
        #[tokio::test(start_paused = true)]
        async fn the_times_read_to_make_a_plan_are_read_of_the_store_as_their_question() {
            let dir = scratch("times-read");
            let engine = spanning(&dir, 600, Options::default()).await;
            // The bytes read of the store while a plan of the question is
            // made, and how many of them were read as the question's.
            let planned = |run: bool| {
                let engine = engine.clone();
                async move {
                    let frame = engine.asked(LATEST, None).await.unwrap();
                    let question = engine.lanes.question();
                    let before = engine.reads.bytes.load(Relaxed);
                    crate::parquet_io::PLANNED_FOR.scope(question.share().clone(), crate::lanes::QUESTION.scope(question.clone(), crate::plan_of(frame, run))).await.unwrap();
                    (engine.reads.bytes.load(Relaxed) - before, question.bytes_read())
                }
            };
            // A plan that is not run reads the file's footer and no times,
            // and made again it reads no more than it did.
            let first = planned(false).await;
            let unread = planned(false).await;
            assert!(first.0 > 0 && first.0 == first.1 && unread.0 <= first.0 && unread.0 == unread.1, "{first:?} {unread:?}");
            // The plan a question is run by reads the times as well, and
            // every byte of them as the question's.
            let (read, as_the_questions) = planned(true).await;
            assert!(read > unread.0 && as_the_questions == read, "{read} bytes were read of the store to make the plan, {as_the_questions} of them as the question's, and {} for a plan that is not run", unread.0);
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// A question whose plan reads times, asked beside one that reads
        /// for a quarter of a minute: its reads, those of its times among
        /// them, take their turns at the table's pace, and it is answered
        /// long before the other.
        #[tokio::test(start_paused = true)]
        async fn a_question_whose_plan_reads_times_takes_its_turns_at_a_tables_pace() {
            for as_they_come in [false, true] {
                let dir = scratch(if as_they_come { "times-pace-as-they-come" } else { "times-pace" });
                // Half a megabyte a second of the table's store, and room
                // for every row group.
                let engine = spanning(&dir, 6_000, Options { store_bytes_a_second: 1 << 19, store_burst_bytes: 0, ..Options::default() }).await;
                let long = tokio::spawn({
                    let engine = engine.clone();
                    async move {
                        let began = tokio::time::Instant::now();
                        assert_eq!(rows_of(&engine, LONG, as_they_come).await, 1, "{LONG}");
                        began.elapsed()
                    }
                });
                tokio::time::sleep(Duration::from_millis(100)).await;
                let began = tokio::time::Instant::now();
                assert_eq!(rows_of(&engine, LATEST, as_they_come).await, 5, "{LATEST}");
                let short = began.elapsed();
                assert!(!long.is_finished(), "the latest rows were answered in {short:?}, and the long question before them");
                let long = long.await.unwrap();
                assert_eq!(engine.reads.pace_questions_most.load(Relaxed), 2, "as they come: {as_they_come}");
                assert!(long > Duration::from_secs(5) && short * 2 < long, "the latest rows in {short:?}, the long question in {long:?}, as they come: {as_they_come}");
                let _ = std::fs::remove_dir_all(&dir);
            }
        }

        /// The making of a plan reads rows, with all the scans' room held
        /// by another question so that their row groups wait. The file is
        /// taken away and the room given back: the row group given room
        /// fails, the making ends with that when it next runs, and lets
        /// go of the plan's reading as it ends ([`Engine::made_for`]). In
        /// that moment, with nothing run since and no task ended, no row
        /// group of the others waits for room. The runtime has one
        /// thread, which is here, and looks at the making after every
        /// step of a task.
        #[test]
        fn a_plans_making_that_fails_lets_go_of_what_is_read_for_it_as_it_ends() {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().event_interval(1).build().unwrap();
            runtime.block_on(async {
                let dir = scratch("making-fails");
                let engine = reader_of(&dir, Options { scans_memory_bytes: 1, ..Options::default() }, counts()).await;
                let room = engine.scan_room.clone().expect("the scans' room");
                let free = room.free_and_waiting().0;
                let other: Arc<crate::parquet_io::RoomShare> = Arc::default();
                let all = room.take_of(room.most(), &other, &other.reading()).await.unwrap();
                let question = engine.lanes.question();
                let mine = engine.mine();
                let frame = Engine::of_question(engine.asked(COUNTED, None).await.unwrap(), &mine);
                let mut planned = Box::pin(crate::parquet_io::PLANNED_FOR.scope(question.share().clone(), engine.planned_for(frame, &question, &mine, None)));
                let mut turns = 0;
                while room.free_and_waiting().1 < 4 {
                    assert!(futures::poll!(planned.as_mut()).is_pending(), "a plan made with no room to read its rows in");
                    tokio::task::yield_now().await;
                    turns += 1;
                    assert!(turns < 10_000_000, "four row groups and more were to wait for room while the plan was made, and {} do", room.free_and_waiting().1);
                }
                let reading = question.share().reading();
                assert!(!reading.is_gone());
                std::fs::remove_file(dir.join("logs").join("data").join("logs0.parquet")).unwrap();
                drop(all);
                // The making is run until it has ended, which the failure does.
                let failed = loop {
                    if let std::task::Poll::Ready(made) = futures::poll!(planned.as_mut()) {
                        break made.map(|_| ()).expect_err("a plan made of rows that could not be read");
                    }
                    tokio::task::yield_now().await;
                };
                let (gone, waiting) = (reading.is_gone(), room.free_and_waiting().1);
                assert!(failed.to_string().contains("logs0.parquet"), "{failed}");
                assert!(gone && waiting == 0, "the plan's reading gone: {gone}; {waiting} row groups of what was read for the plan wait for room, as its making ended with: {failed}");
                // What read for it is ended when the thread comes to it, and gives back what it held.
                drop(planned);
                let began = std::time::Instant::now();
                while room.held() > 0 || room.free_and_waiting() != (free, 0) {
                    assert!(began.elapsed() < Duration::from_secs(30), "{} bytes of the room held, {:?} free and waiting", room.held(), room.free_and_waiting());
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                let _ = std::fs::remove_dir_all(&dir);
            });
        }

        /// A plan that is asked for is made as its question's would be,
        /// and what is read to make it is let go of as a question's is:
        /// by whoever began the work, the moment it lets go of the work
        /// ([`crate::held::Leave`]), with nothing of the making run or
        /// ended since. The row groups that waited are out of the line,
        /// and none is given the room when it comes back.
        #[tokio::test(flavor = "multi_thread")]
        async fn what_is_read_to_make_a_plan_that_was_asked_for_is_let_go_of_with_the_work() {
            let dir = scratch("explained");
            let engine = reader_of(&dir, Options { scans_memory_bytes: 1, ..Options::default() }, counts()).await;
            let room = engine.scan_room.clone().expect("the scans' room");
            let free = room.free_and_waiting().0;
            let other: Arc<crate::parquet_io::RoomShare> = Arc::default();
            let all = room.take_of(room.most(), &other, &other.reading()).await.unwrap();
            let leave = Arc::<crate::held::Leave>::default();
            let mut asked = Box::pin(crate::held::leaving(leave.clone(), engine.explained(COUNTED, None)));
            let began = std::time::Instant::now();
            while room.free_and_waiting().1 < 4 {
                assert!(futures::poll!(asked.as_mut()).is_pending(), "a plan made with no room to read its rows in");
                assert!(began.elapsed() < Duration::from_secs(30), "four row groups and more were to wait for room while the plan was made, and {} do", room.free_and_waiting().1);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // The work is let go of, as the threads that take requests let go of it when an asker goes.
            leave.gone();
            assert_eq!(room.free_and_waiting().1, 0);
            drop(all);
            assert_eq!((room.held(), room.free_and_waiting()), (0, (free, 0)));
            drop(asked);
            let _ = std::fs::remove_dir_all(&dir);
        }

        #[tokio::test(start_paused = true)]
        async fn a_question_begun_again_says_what_the_plan_it_was_answered_by_was_to_read() {
            let dir = scratch("again");
            let (logs, store, mut table) = made(&dir, "logs").await;
            put_as(&store, &mut table, "logs0", &records(0, 600, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 100, ..ParquetOptions::default() }).await;
            let engine = Engine::with_catalog(&[("logs".to_string(), logs)], &Options::default(), None).unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            let table = engine.tables().remove(0).1;
            let sql = "select body from logs where service_name = 'svc-1'";
            let figures = |stats: &serde_json::Value| ["files_to_read", "row_groups_to_read", "rows_to_read", "bytes_to_read"].map(|key| stats[key].as_u64().unwrap_or(0));
            let once = engine.run(sql).await.unwrap().stats;
            assert!(once.get("answered_again").is_none() && figures(&once)[..3] == [1, 6, 600] && figures(&once)[3] > 0, "{once}");
            for as_they_come in [false, true] {
                // The table is found to have moved on while the question
                // is answered, and the question is begun again: a plan is
                // made twice, and what the question says it was planned
                // to read is of the second, which it was answered by.
                table.look_with(tokio::spawn(async { Ok(true) }));
                let again = match as_they_come {
                    false => engine.run(sql).await.unwrap().stats,
                    true => engine.rows_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{sql}: {why}")).stats(&engine),
                };
                assert_eq!((&again["answered_again"], figures(&again)), (&serde_json::json!(1), figures(&once)), "as they come: {as_they_come}: {again}");
            }
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// A table of log records kept in `catalog` as `name`, under
        /// `dir`: `rows` records from the one numbered `first`, in row
        /// groups of a hundred.
        async fn kept(catalog: &Arc<Catalog>, dir: &std::path::Path, name: &str, first: usize, rows: usize) {
            let location = format!("file://{}", dir.join(name.replace('.', "/")).display());
            let spec: SinkSpec = location.parse().unwrap();
            let store = Store::open(&spec, "us-west-2").unwrap().unwrap().in_catalog(catalog.clone(), TableName::parse(name).unwrap());
            let mut table = Table::open_or_create(store.clone(), TableOptions { shape: Shape::Otel, ..TableOptions::default() }).await.unwrap();
            put_as(&store, &mut table, "rows0", &records(first, rows, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 100, ..ParquetOptions::default() }).await;
        }

        #[tokio::test(start_paused = true)]
        async fn what_a_question_is_told_its_plan_was_to_read_is_its_own_and_no_other_questions() {
            let dir = scratch("own");
            let catalog = Catalog::memory();
            kept(&catalog, &dir, "acme.logs", 0, 600).await;
            kept(&catalog, &dir, "other.logs", 600, 1_200).await;
            // A megabyte a second of each table's store, so that a plan
            // that reads of an index is a while in the making and an
            // answer that reads a long attribute longer; and nothing of an
            // index, a footer or the rows kept from one question to the
            // next, so that each reads them.
            let options = Options { store_bytes_a_second: 1 << 20, store_burst_bytes: 0, metadata_cache_bytes: 0, keep_data: false, target_partitions: 4, ..Options::default() };
            let engine = Arc::new(Engine::with_catalog(&[], &options, Some(catalog.clone())).unwrap());
            for table in ["acme.logs", "other.logs"] {
                engine.run(&format!("select count(*) from {table}")).await.unwrap();
            }
            let acme = vec!["acme".to_string()];
            let (of_acme, of_other) = ("select body from acme.logs where word_terms(body, 'answered')", "select body from other.logs where service_name = 'svc-1'");
            // What an explained plan says it was planned to read.
            let planned = |plan: String| plan.lines().last().unwrap().to_string();
            // Each with no other asking.
            let alone = planned(engine.explained(of_acme, Some(&acme[..])).await.unwrap());
            let others = planned(engine.explained(of_other, None).await.unwrap());
            assert!(alone.starts_with("planned: 1 files, 6 row groups, 600 rows, ") && others.starts_with("planned: 1 files, 12 row groups, 1200 rows, "), "{alone} {others}");
            // Acme's plan is made again, by an asker whose token is for
            // acme alone, with what the plan before it read forgotten as
            // the next question's beginning forgets it. A millisecond on
            // it waits at the pace for what it reads of the index, and
            // the other workspace's question is planned meanwhile, whole.
            engine.run("select 1").await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            let held_open = tokio::spawn({
                let (engine, acme) = (engine.clone(), acme.clone());
                async move { engine.explained(of_acme, Some(&acme[..])).await.map_err(|why| why.to_string()) }
            });
            tokio::time::sleep(Duration::from_millis(1)).await;
            let meanwhile = planned(engine.explained(of_other, None).await.unwrap());
            assert!(!held_open.is_finished(), "acme's plan was being made while the other's was");
            // Acme's asker is told what acme's plan was planned to read, to
            // the unit, and nothing of the other's.
            assert_eq!((planned(held_open.await.unwrap().unwrap()), meanwhile), (alone, others));

            // The same of an answer's figures. A question of acme's that
            // reads a long attribute is more than half a second in the
            // answering, and another asker's question of the same table
            // is planned meanwhile.
            let within = Within { workspaces: Some(acme.clone().into()), ..Within::default() };
            let long = "select count(*) from acme.logs where length(log_attributes['prompt']) > 100000";
            let figures = |stats: &serde_json::Value| ["files_to_read", "row_groups_to_read", "rows_to_read", "bytes_to_read"].map(|key| stats[format!("acme.logs.{key}").as_str()].as_u64().unwrap_or(0));
            let alone = figures(&engine.run_within(long, within.clone()).await.unwrap().stats);
            assert!(alone[..3] == [1, 6, 600] && alone[3] > 600 << 10, "{alone:?}");
            tokio::time::sleep(Duration::from_secs(1)).await;
            let held_open = tokio::spawn({
                let (engine, within) = (engine.clone(), within.clone());
                async move { engine.run_within(long, within).await.map(|answer| answer.stats).map_err(|why| why.to_string()) }
            });
            tokio::time::sleep(Duration::from_millis(100)).await;
            let meanwhile = planned(engine.explained("select body from acme.logs where service_name = 'svc-1'", None).await.unwrap());
            assert!(!held_open.is_finished() && meanwhile.starts_with("planned: 1 files, 6 row groups, 600 rows, "), "{meanwhile}");
            assert_eq!(figures(&held_open.await.unwrap().unwrap()), alone);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Spans asked for by their trace. Each file of spans lists its rows by
    /// trace, and the plan goes by that ([`LogsTable::rows_by_key`],
    /// [`by_key`]): a file whose keys list no row for the trace is read no
    /// further, and of the others the rows the keys name are read. A row
    /// the keys left out would be a span missing from its trace, with
    /// nothing to say so.
    mod by_key {
        use std::collections::{BTreeMap, BTreeSet};

        use siglake::iceberg::TableOptions;
        use siglake::parquet_out::ParquetOptions;

        use super::super::*;
        use crate::short::tests::{made_as, put_with};
        use crate::{Engine, Options};

        /// What a server builds beside a file of spans, and the same with
        /// no rows listed by trace: a file written before files had keys.
        const KEYED: &str = "time-buckets,group-counts,seg3,positions,fields,minutes,keys,resource-attributes";
        const UNKEYED: &str = "time-buckets,group-counts,seg3,positions,fields,minutes";
        /// The one of the table's five files that is written so.
        const UNKEYED_FILE: usize = 3;

        /// A span as it was written, and the file it is in.
        struct Span {
            trace: Vec<u8>,
            id: Vec<u8>,
            at: i64,
            service: String,
            file: usize,
        }

        fn bytes(column: &arrow::array::ArrayRef) -> Vec<Vec<u8>> {
            let column = arrow::compute::cast(column, &DataType::Binary).unwrap();
            column.as_binary::<i32>().iter().map(|value| value.unwrap_or_default().to_vec()).collect()
        }

        /// A trace as a question writes it.
        fn x(trace: &[u8]) -> String {
            format!("X'{}'", hex(trace).to_uppercase())
        }

        /// A trace or a span's name as an answer writes it.
        fn hex(id: &[u8]) -> String {
            id.iter().map(|byte| format!("{byte:02x}")).collect()
        }

        /// The one column of an answer's rows.
        fn column(answer: &crate::Answer) -> Vec<serde_json::Value> {
            let said: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
            said["rows"].as_array().unwrap().iter().map(|row| row.as_object().unwrap().values().next().unwrap().clone()).collect()
        }

        /// Every answer is worked out from the spans as they were written,
        /// by nothing of the reader's, and the reader's is to be the same:
        /// of a trace in one file, of one whose spans are in two, of one
        /// with spans in the file that lists none by trace, of the traces
        /// of a file's first and last rows and of its least and greatest,
        /// of a trace no file holds, of several at once, of two conditions
        /// on the trace at once, and with a time that cuts through files, a
        /// value of a column the index holds, a count and a limit beside
        /// it. And the keys did choose: of a trace in one file, the rows
        /// the plan has from the indexes are that trace's and few more.
        #[tokio::test(flavor = "multi_thread")]
        async fn spans_asked_for_by_trace_are_the_spans_the_rows_themselves_say() {
            let dir = std::env::temp_dir().join(format!("siglake-by-key-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            // The generator's spans come a request at a time, some five hundred
            // to a request and within it by service, so a trace's spans are
            // apart: a file that begins in the middle of a request shares
            // traces with the file before it.
            let all = siglake::spangen::generated(6_000, 11);
            let (traces, ids) = (bytes(all.column_by_name(col::TRACE_ID).unwrap()), bytes(all.column_by_name(col::SPAN_ID).unwrap()));
            let times = all.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<Int64Type>().values().to_vec();
            let services = arrow::compute::cast(all.column_by_name(col::SERVICE_NAME).unwrap(), &DataType::Utf8).unwrap();
            let services = services.as_string::<i32>();
            let begins = [0, 1_250, 2_250, 3_750, 4_750, all.num_rows()];
            let (location, store, mut table) = made_as(&dir, "spans", TableOptions { shape: Shape::Traces, fields: true, ..TableOptions::default() }).await;
            let how = ParquetOptions { row_group_rows: 200, ..ParquetOptions::default() };
            let mut spans = Vec::new();
            for (file, rows) in begins.windows(2).enumerate() {
                let set = if file == UNKEYED_FILE { UNKEYED } else { KEYED };
                put_with(&store, &mut table, &format!("spans{file}"), &all.slice(rows[0], rows[1] - rows[0]), Shape::Traces, false, &how, set).await;
                spans.extend((rows[0]..rows[1]).map(|row| Span { trace: traces[row].clone(), id: ids[row].clone(), at: times[row], service: services.value(row).to_string(), file }));
            }

            // The traces asked for, each chosen by where its spans are.
            let mut held: BTreeMap<&[u8], BTreeSet<usize>> = BTreeMap::new();
            for span in &spans {
                held.entry(span.trace.as_slice()).or_default().insert(span.file);
            }
            let in_files = |files: &[usize]| -> Vec<u8> {
                let found = held.iter().find(|(_, held)| held.iter().copied().eq(files.iter().copied()));
                found.unwrap_or_else(|| panic!("no trace has its spans in the files {files:?} and no other")).0.to_vec()
            };
            let (single, across, across_unkeyed, unkeyed_alone) = (in_files(&[1]), in_files(&[1, 2]), in_files(&[2, UNKEYED_FILE]), in_files(&[UNKEYED_FILE]));
            let of_file = |file: usize| spans.iter().filter(move |span| span.file == file);
            let (first, last) = (of_file(2).next().unwrap().trace.clone(), of_file(2).last().unwrap().trace.clone());
            let (least, greatest) = (of_file(0).map(|span| &span.trace).min().unwrap().clone(), of_file(0).map(|span| &span.trace).max().unwrap().clone());
            let absent = vec![0xEE; 16];
            assert!(!held.contains_key(absent.as_slice()));
            let service = spans.iter().find(|span| span.trace == across).unwrap().service.clone();
            let mut times_across: Vec<i64> = spans.iter().filter(|span| span.trace == across).map(|span| span.at).collect();
            times_across.sort_unstable();
            let middle = times_across[times_across.len() / 2];

            let engine = Engine::with_catalog(&[("spans".to_string(), location)], &Options { traces_tables: vec!["spans".to_string()], ..Options::default() }, None).unwrap();
            engine.run("select count(*) from spans").await.unwrap();
            let said = |answer: &crate::Answer| -> Vec<String> {
                assert!(!answer.truncated);
                let mut ids: Vec<String> = column(answer).iter().map(|id| id.as_str().unwrap().to_string()).collect();
                ids.sort();
                ids
            };
            let written = |holds: &dyn Fn(&Span) -> bool| -> Vec<String> {
                let mut ids: Vec<String> = spans.iter().filter(|span| holds(*span)).map(|span| hex(&span.id)).collect();
                ids.sort();
                ids
            };

            let several = [&single, &across, &across_unkeyed, &absent, &last];
            let among = |traces: &[&Vec<u8>], span: &Span| traces.iter().any(|trace| **trace == span.trace);
            let mut asked: Vec<(String, Box<dyn Fn(&Span) -> bool + '_>)> = Vec::new();
            for trace in [&single, &across, &across_unkeyed, &unkeyed_alone, &first, &last, &least, &greatest, &absent] {
                asked.push((format!("trace_id = {}", x(trace)), Box::new(move |span: &Span| span.trace == *trace)));
            }
            asked.push((format!("{} = trace_id", x(&across)), Box::new(|span: &Span| span.trace == across)));
            asked.push((format!("trace_id in ({})", several.iter().map(|trace| x(trace)).collect::<Vec<_>>().join(", ")), Box::new(|span: &Span| among(&several, span))));
            asked.push((format!("trace_id in ({}, {}) and trace_id = {}", x(&single), x(&across), x(&across)), Box::new(|span: &Span| span.trace == across)));
            asked.push((format!("trace_id = {} and trace_id = {}", x(&single), x(&across)), Box::new(|_: &Span| false)));
            asked.push((format!("trace_id in ({}, {}, {}) and timestamp_ns >= {middle}", x(&single), x(&across), x(&across_unkeyed)), Box::new(|span: &Span| among(&[&single, &across, &across_unkeyed], span) && span.at >= middle)));
            asked.push((format!("trace_id = {} and timestamp_ns < {middle}", x(&across)), Box::new(|span: &Span| span.trace == across && span.at < middle)));
            asked.push((format!("trace_id = {} and service_name = '{service}'", x(&across)), Box::new(|span: &Span| span.trace == across && span.service == service)));
            asked.push((format!("trace_id = {} and service_name = 'no-such-service'", x(&across)), Box::new(|_: &Span| false)));
            asked.push((format!("trace_id = {} order by timestamp_ns", x(&across_unkeyed)), Box::new(|span: &Span| span.trace == across_unkeyed)));
            for (condition, holds) in &asked {
                let sql = format!("select span_id from spans where {condition}");
                let answer = engine.run(&sql).await.unwrap_or_else(|why| panic!("{sql}: {why:#}"));
                let (told, wrote) = (said(&answer), written(holds.as_ref()));
                assert!(told == wrote, "{sql}: {} spans said, {} written; {}", told.len(), wrote.len(), answer.stats);
                // The same counted, and the first of them a limit lets through.
                let sql = format!("select count(*) from spans where {}", condition.split(" order by ").next().unwrap());
                let answer = engine.run(&sql).await.unwrap_or_else(|why| panic!("{sql}: {why:#}"));
                let counted = column(&answer);
                assert!(counted == [serde_json::json!(wrote.len())], "{sql}: {counted:?} counted, {} written; {}", wrote.len(), answer.stats);
                let sql = format!("select span_id from spans where {condition} limit 2");
                let answer = engine.run(&sql).await.unwrap_or_else(|why| panic!("{sql}: {why:#}"));
                let few = said(&answer);
                assert!(few.len() == wrote.len().min(2) && few.iter().all(|id| wrote.contains(id)), "{sql}: {few:?}; {}", answer.stats);
            }
            // A trace that is not asked for, which no key answers: every span of the others.
            let answer = engine.run(&format!("select span_id from spans where trace_id <> {}", x(&single))).await.unwrap();
            assert_eq!(said(&answer).len(), spans.iter().filter(|span| span.trace != single).count());

            // Two conditions on the trace at once: the rows both name, which
            // are fewer than the first names alone.
            let named = |condition: String| {
                let engine = &engine;
                async move { engine.run(&format!("select span_id from spans where {condition}")).await.unwrap().stats["rows_from_index"].as_u64().unwrap_or(0) }
            };
            let (either, one) = (named(format!("trace_id in ({}, {})", x(&single), x(&across))).await, named(format!("trace_id = {}", x(&across))).await);
            let both = named(format!("trace_id in ({}, {}) and cast(trace_id as bytea) = {}", x(&single), x(&across), x(&across))).await;
            assert!(both == one && one < either, "{both} rows by both, {one} by the one, {either} by either");

            // The keys chose. Of a trace in one file the indexes name that
            // trace's rows and few beside them (a key is shared by what
            // hashes alike), in no file but the one without keys is
            // anything else to be read, and nothing is asked of the three
            // files whose keys hold nothing of it.
            let answer = engine.run(&format!("select span_id from spans where trace_id = {}", x(&single))).await.unwrap();
            let (of_trace, unkeyed) = (said(&answer).len() as u64, of_file(UNKEYED_FILE).count() as u64);
            let figure = |name: &str| answer.stats[name].as_u64().unwrap_or(0);
            assert!(of_trace > 0 && figure("rows_from_index") >= of_trace && figure("rows_from_index") < of_trace + 200, "{}", answer.stats);
            assert!(figure("rows_to_read") >= of_trace && figure("rows_to_read") <= unkeyed + of_trace + 400 && figure("files_to_read") == 2, "{}", answer.stats);
            let service = &spans.iter().find(|span| span.trace == single).unwrap().service;
            let answer = engine.run(&format!("select span_id from spans where trace_id = {} and service_name = '{service}'", x(&single))).await.unwrap();
            assert!(answer.stats["files_asked"].as_u64() == Some(2), "{}", answer.stats);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Queries with `Exact`, `Inexact`, and `Unsupported` pushdown answered
    /// through [`LogsTable`] (and its optimizer rules `CountByValues`,
    /// `CountByMinute`, `NewestFirst`, and `short::ByKey`) must produce the
    /// same rows as plain row-by-row DataFusion execution over an unindexed
    /// `MemTable` holding the same batches.
    mod against_memtable {
        use arrow::array::{Array, RecordBatch};
        use datafusion::datasource::MemTable;
        use datafusion::execution::FunctionRegistry;
        use datafusion::execution::SessionStateBuilder;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use siglake::batch::{LogBatchBuilder, Shape, LONG_VALUE};
        use siglake::iceberg::TableOptions;
        use siglake::index::Attributes;
        use siglake::parquet_out::ParquetOptions;

        use super::super::*;
        use crate::short::tests::{made_as, noise, put_with};
        use crate::{gathered, Engine, Options, Within};

        const BASE_NS: i64 = 1_700_000_040_000_000_000;
        const FULL_INDEX: &str = "time-buckets,group-counts,seg3,positions,fields,minutes,attributes";
        const WORDS_ONLY_INDEX: &str = "time-buckets,group-counts,seg3,minutes";

        fn scratch(what: &str) -> std::path::PathBuf {
            let dir = std::env::temp_dir().join(format!("siglake-diff-{what}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            dir
        }

        /// A plain DataFusion context with Siglake's scalar UDFs and attribute
        /// map rewrite, without [`LogsTable`] optimizer rules or index pruning.
        fn mem_context(tables: &[(&str, Shape, &[RecordBatch])]) -> SessionContext {
            let mut config = SessionConfig::new().with_target_partitions(4).with_information_schema(false);
            let own = config.options().catalog.default_catalog.clone();
            config = config.with_default_catalog_and_schema(own, siglake::server::DEFAULT_WORKSPACE);
            config.options_mut().execution.parquet.schema_force_view_types = false;
            let state = SessionStateBuilder::new()
                .with_config(config)
                .with_type_planner(Arc::new(crate::udf::JsonIsText))
                .with_default_features()
                .build();
            let ctx = SessionContext::new_with_state(state);
            for function in crate::udf::all() {
                ctx.register_udf(function);
            }
            {
                let mut reg = ctx.clone();
                reg.register_function_rewrite(Arc::new(crate::udf::AttributeMaps)).unwrap();
            }
            for &(name, shape, batches) in tables {
                let schema = read_schema(shape);
                let typed: Vec<RecordBatch> = batches
                    .iter()
                    .map(|batch| {
                        let padded = siglake::batch::with_typed(batch, &schema).unwrap();
                        let columns: Vec<arrow::array::ArrayRef> = padded
                            .columns()
                            .iter()
                            .zip(schema.fields())
                            .map(|(col, field)| {
                                if col.data_type() == field.data_type() {
                                    return col.clone();
                                }
                                if let (DataType::Map(..), DataType::Map(entries, ordered)) = (col.data_type(), field.data_type()) {
                                    let map = col.as_map();
                                    let DataType::Struct(parts) = entries.data_type() else { unreachable!() };
                                    let keys = arrow::compute::cast(map.keys(), parts[0].data_type()).unwrap();
                                    let entries_array = arrow::array::StructArray::try_new(parts.clone(), vec![keys, map.values().clone()], None).unwrap();
                                    return Arc::new(arrow::array::MapArray::try_new(entries.clone(), map.offsets().clone(), entries_array, map.nulls().cloned(), *ordered).unwrap());
                                }
                                arrow::compute::cast(col, field.data_type()).unwrap()
                            })
                            .collect();
                        RecordBatch::try_new(schema.clone(), columns).unwrap()
                    })
                    .collect();
                let mem = MemTable::try_new(schema, vec![typed]).unwrap();
                ctx.register_table(name, Arc::new(mem)).unwrap();
            }
            ctx
        }

        async fn engine_rows(engine: &Engine, sql: &str) -> Vec<serde_json::Value> {
            let answer = engine.run(sql).await.unwrap_or_else(|err| panic!("engine failed for {sql}: {err:#}"));
            assert!(!answer.truncated, "engine truncated result for {sql}");
            let reply: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
            reply["rows"].as_array().unwrap().clone()
        }

        async fn mem_rows(ctx: &SessionContext, sql: &str) -> Vec<serde_json::Value> {
            let frame = ctx.sql(sql).await.unwrap_or_else(|err| panic!("mem sql failed for {sql}: {err:#}"));
            let stream = frame.execute_stream().await.unwrap_or_else(|err| panic!("mem exec failed for {sql}: {err:#}"));
            let (written, _, truncated) = gathered(stream, &Within::default(), Instant::now()).await.unwrap_or_else(|err| panic!("mem gather failed for {sql}: {err:?}"));
            assert!(!truncated, "mem truncated result for {sql}");
            serde_json::from_slice(&written.concat()).unwrap()
        }

        fn canonical(mut rows: Vec<serde_json::Value>) -> Vec<String> {
            rows.sort_by_cached_key(|row| serde_json::to_string(row).unwrap());
            rows.into_iter().map(|row| serde_json::to_string(&row).unwrap()).collect()
        }

        async fn mismatch(engine: &Engine, mem: &SessionContext, sql: &str, ordered: bool) -> Option<String> {
            let got = engine_rows(engine, sql).await;
            let expected = mem_rows(mem, sql).await;
            if ordered {
                (got != expected).then(|| format!("ordered mismatch for {sql}:\n  engine: {got:?}\n  mem:    {expected:?}"))
            } else {
                let (left, right) = (canonical(got), canonical(expected));
                (left != right).then(|| format!("set mismatch for {sql}:\n  engine: {left:?}\n  mem:    {right:?}"))
            }
        }

        async fn assert_all_match(engine: &Engine, mem: &SessionContext, queries: &[String], ordered: bool) {
            let mut mismatches = Vec::new();
            for sql in queries {
                if let Some(why) = mismatch(engine, mem, sql, ordered).await {
                    mismatches.push(why);
                }
            }
            assert!(mismatches.is_empty(), "{} differential mismatches:\n{}", mismatches.len(), mismatches.join("\n"));
        }

        /// One synthetic log row with optional typed, missing, rare, empty,
        /// long, and multi-type attributes.
        struct RowSpec<'a> {
            ts_ns: i64,
            sev_num: i32,
            sev_text: &'a str,
            service: &'a str,
            scope: &'a str,
            body: &'a str,
            model: &'a str,
            hot: Option<bool>,
            kind: Option<&'a str>,
            rare: Option<&'a str>,
            overlong: Option<&'a str>,
            empty_key: Option<&'a str>,
            blank_val: bool,
            prompt: bool,
            pod: Option<&'a str>,
            build: Option<&'a str>,
            dup_str: Option<&'a str>,
            dup_int: Option<i64>,
            code: Option<i64>,
            ratio: Option<f64>,
            once_zero: Option<f64>,
            ok: Option<bool>,
        }

        fn push_row(b: &mut LogBatchBuilder, row: RowSpec<'_>, id: usize) {
            b.push_timestamp(row.ts_ns);
            b.observed_ns.push(row.ts_ns + 7);
            b.trace_id.push(&[(id % 250) as u8 + 1; 16]);
            b.span_id.push(&[(id % 250) as u8 + 1; 8]);
            b.flags.push(1);
            b.sev_text.push(row.sev_text.as_bytes());
            b.sev_num.push(row.sev_num);
            b.service.push(row.service.as_bytes());
            b.body.push(row.body.as_bytes());
            b.res_schema_url.push(b"");
            if let Some(pod) = row.pod {
                b.res_attrs.keys().push(b"k8s.pod.name");
                b.res_attrs.values().push(pod.as_bytes());
            }
            b.res_attrs.end_row();
            b.res_typed.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(row.scope.as_bytes());
            b.scope_version.push(b"1.0");
            if let Some(build) = row.build {
                b.scope_attrs.keys().push(b"build");
                b.scope_attrs.values().push(build.as_bytes());
            }
            b.scope_attrs.end_row();
            b.scope_typed.end_row();
            b.log_attrs.keys().push(b"model");
            b.log_attrs.values().push(row.model.as_bytes());
            if row.hot.is_some() {
                b.log_attrs.keys().push(b"hot");
                b.log_attrs.values().push(b"yes");
            }
            if let Some(kind) = row.kind {
                b.log_attrs.keys().push(b"kind");
                b.log_attrs.values().push(kind.as_bytes());
            }
            if let Some(rare) = row.rare {
                b.log_attrs.keys().push(b"rare");
                b.log_attrs.values().push(rare.as_bytes());
            }
            if let Some(overlong) = row.overlong {
                b.log_attrs.keys().push(b"overlong");
                b.log_attrs.values().push(overlong.as_bytes());
            }
            if let Some(empty_key) = row.empty_key {
                b.log_attrs.keys().push(b"");
                b.log_attrs.values().push(empty_key.as_bytes());
            }
            if row.blank_val {
                b.log_attrs.keys().push(b"blank");
                b.log_attrs.values().push(b"");
            }
            if row.prompt {
                b.log_attrs.keys().push(b"prompt");
                b.log_attrs.values().push(noise(id, 2_400).as_bytes());
            }
            if let Some(dup_str) = row.dup_str {
                b.log_attrs.keys().push(b"dup");
                b.log_attrs.values().push(dup_str.as_bytes());
            }
            b.log_attrs.end_row();
            if let Some(even) = row.hot {
                b.log_typed.ints.push(b"hot_int", 500);
                b.log_typed.doubles.push(b"hot_zero", if even { 0.0 } else { -0.0 });
                b.log_typed.bools.push(b"hot_ok", even);
            }
            if let Some(dup_int) = row.dup_int {
                b.log_typed.ints.push(b"dup", dup_int);
            }
            if let Some(code) = row.code {
                b.log_typed.ints.push(b"code", code);
            }
            if let Some(ratio) = row.ratio {
                b.log_typed.doubles.push(b"ratio", ratio);
            }
            if let Some(once_zero) = row.once_zero {
                b.log_typed.doubles.push(b"once_zero", once_zero);
            }
            if let Some(ok) = row.ok {
                b.log_typed.bools.push(b"ok", ok);
            }
            b.log_typed.end_row();
            b.event_name.push(b"");
        }

        fn build_logs_batches() -> (Vec<(RecordBatch, bool)>, String, String) {
            let long_svc = format!("svc-{}", "x".repeat(FIELD_VALUE_MAX + 5));
            let long_attr = format!("longattr-{}", "a".repeat(LONG_VALUE + 40));
            let bodies = [
                "error failed to place order timeout",
                "failed to failed to place order",
                "failed to failed to stop",
                "ordered Zürich cache error",
                "to go",
                "Error",
                "",
                "   ",
            ];
            let sevs = [
                (-1, "TRACE"),
                (0, "TRACE"),
                (1, "DEBUG"),
                (5, "INFO"),
                (9, "INFO"),
                (13, "WARN"),
                (21, "ERROR"),
                (22, "FATAL"),
                (23, "FATAL"),
                (24, "FATAL"),
                (25, ""),
                (30, "WARN"),
            ];

            let mut files = Vec::new();
            // File 0: minute 0..1 with sub-microsecond remainders, typed attrs, +0.0 once_zero, and short copies.
            let mut b0 = LogBatchBuilder::new();
            for i in 0..48 {
                let offset_ns = match i % 4 {
                    0 => 0,
                    1 => 1,
                    2 => 500,
                    _ => 999,
                };
                let (sev_num, sev_text) = sevs[i % sevs.len()];
                let body = match bodies[i % bodies.len()] {
                    "" => String::new(),
                    "   " => "   ".to_string(),
                    text => format!("r{i:03} {text}"),
                };
                push_row(
                    &mut b0,
                    RowSpec {
                        ts_ns: BASE_NS + (i as i64) * 1_500_000_000 + offset_ns,
                        sev_num,
                        sev_text,
                        service: match i % 4 {
                            0 => "svc-0",
                            1 => "svc-1",
                            2 => "svc-2",
                            _ => "",
                        },
                        scope: if i % 2 == 0 { "s0" } else { "s1" },
                        body: &body,
                        model: if i % 3 == 0 { "m0" } else if i % 3 == 1 { "m1" } else { "" },
                        hot: (i < 36).then_some(i % 2 == 0),
                        kind: (i % 3 == 0).then_some("a"),
                        rare: None,
                        overlong: None,
                        empty_key: None,
                        blank_val: i % 10 == 0,
                        prompt: true,
                        pod: (i % 2 == 0).then_some("pod-0"),
                        build: (i % 3 == 0).then_some("b0"),
                        dup_str: None,
                        dup_int: None,
                        code: match i % 5 {
                            0 => Some(500),
                            1 => Some(-3),
                            2 => Some(0),
                            3 => Some(503),
                            _ => None,
                        },
                        ratio: match i % 6 {
                            0 => Some(0.0),
                            1 => Some(-0.0),
                            2 => Some(0.25),
                            3 => Some(1.5),
                            4 => Some(f64::NAN),
                            _ => None,
                        },
                        once_zero: (i == 0).then_some(0.0),
                        ok: match i % 3 {
                            0 => Some(true),
                            1 => Some(false),
                            _ => None,
                        },
                    },
                    i,
                );
            }
            files.push((b0.finish().0, true));

            // File 1: overlaps f0..f2 (minute 0..2), -0.0 once_zero, rare/overlong/empty keys, long_svc, multi-type dup.
            let mut b1 = LogBatchBuilder::new();
            for j in 0..48 {
                let i = 48 + j;
                let (sev_num, sev_text) = sevs[j % sevs.len()];
                let body = format!("r{i:03} {}", bodies[(j + 1) % bodies.len()]);
                push_row(
                    &mut b1,
                    RowSpec {
                        ts_ns: BASE_NS + 25_000_000_000 + (j as i64) * 2_000_000_000 + (j as i64 % 3) * 500,
                        sev_num,
                        sev_text,
                        service: if j == 7 { &long_svc } else { ["svc-0", "svc-1", "svc-2"][j % 3] },
                        scope: if j % 2 == 0 { "s0" } else { "s1" },
                        body: &body,
                        model: if j % 2 == 0 { "m1" } else { "m2" },
                        hot: None,
                        kind: (j % 4 == 0).then_some("a"),
                        rare: (j == 3 || j == 29).then_some("only-twice"),
                        overlong: (j == 11 || j == 37).then_some(long_attr.as_str()),
                        empty_key: (j == 5).then_some("empty-key"),
                        blank_val: j == 6,
                        prompt: false,
                        pod: (j % 3 == 0).then_some("pod-1"),
                        build: (j % 2 == 0).then_some("b1"),
                        dup_str: (j % 4 == 0 || j % 4 == 1).then_some("7"),
                        dup_int: match j % 4 {
                            0 => Some(9),
                            2 => Some(7),
                            _ => None,
                        },
                        code: (j % 2 == 0).then_some(500),
                        ratio: match j % 4 {
                            0 => Some(-0.0),
                            1 => Some(0.0),
                            2 => Some(2.0),
                            _ => None,
                        },
                        once_zero: (j == 1).then_some(-0.0),
                        ok: match j % 4 {
                            0 => Some(false),
                            1 => Some(true),
                            _ => None,
                        },
                    },
                    i,
                );
            }
            files.push((b1.finish().0, false));

            // File 2: minute 2..3 WITHOUT any typed maps written into the Parquet file.
            let mut b2 = LogBatchBuilder::new();
            for j in 0..32 {
                let i = 96 + j;
                let (sev_num, sev_text) = sevs[j % sevs.len()];
                let body = format!("r{i:03} answered {}", bodies[(j + 2) % bodies.len()]);
                push_row(
                    &mut b2,
                    RowSpec {
                        ts_ns: BASE_NS + 120_000_000_000 + (j as i64) * 2_500_000_000,
                        sev_num,
                        sev_text,
                        service: ["svc-0", "svc-1", "svc-2"][j % 3],
                        scope: "s0",
                        body: &body,
                        model: ["m0", "m1", "m2"][j % 3],
                        hot: None,
                        kind: (j % 2 == 0).then_some("b"),
                        rare: None,
                        overlong: None,
                        empty_key: None,
                        blank_val: false,
                        prompt: false,
                        pod: (j % 2 == 0).then_some("pod-0"),
                        build: None,
                        dup_str: (j == 0).then_some("7"),
                        dup_int: None,
                        code: None,
                        ratio: None,
                        once_zero: None,
                        ok: None,
                    },
                    i,
                );
            }
            files.push((b2.finish().0, false));

            // File 3: minute 1..3 including identical microsecond tie-breakers at the tail.
            let mut b3 = LogBatchBuilder::new();
            for j in 0..32 {
                let i = 128 + j;
                let ts_ns = match j {
                    30 => BASE_NS + 225_000_000_000,
                    31 => BASE_NS + 225_000_000_500,
                    _ => BASE_NS + 75_000_000_000 + (j as i64) * 4_500_000_000 + (j as i64 % 2) * 999,
                };
                let (sev_num, sev_text) = sevs[j % sevs.len()];
                let body = format!("r{i:03} answered {}", bodies[j % bodies.len()]);
                push_row(
                    &mut b3,
                    RowSpec {
                        ts_ns,
                        sev_num,
                        sev_text,
                        service: ["svc-0", "svc-1", "svc-2"][j % 3],
                        scope: "s1",
                        body: &body,
                        model: if j % 2 == 0 { "m0" } else { "m1" },
                        hot: None,
                        kind: None,
                        rare: None,
                        overlong: None,
                        empty_key: None,
                        blank_val: false,
                        prompt: false,
                        pod: None,
                        build: Some("b0"),
                        dup_str: None,
                        dup_int: Some(500),
                        code: Some(200),
                        ratio: Some(0.25),
                        once_zero: None,
                        ok: Some(j % 2 == 0),
                    },
                    i,
                );
            }
            files.push((b3.finish().0, false));
            (files, long_svc, long_attr)
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn logs_pushdown_matches_memtable() {
            let dir = scratch("logs");
            let (logs, store, mut table) = made_as(&dir, "logs", TableOptions { shape: Shape::Otel, positions: true, fields: true, minutes: true, attributes: Attributes::All, ..TableOptions::default() }).await;
            let (files, long_svc, long_attr) = build_logs_batches();
            let f0_how = ParquetOptions { row_group_rows: 48, map_page_rows: 4, ..ParquetOptions::default() };
            let how = ParquetOptions { row_group_rows: 12, map_page_rows: 4, ..ParquetOptions::default() };
            let mut batches = Vec::with_capacity(files.len());
            for (n, (batch, copies)) in files.into_iter().enumerate() {
                let opts = if n == 0 { &f0_how } else { &how };
                put_with(&store, &mut table, &format!("f{n}"), &batch, Shape::Otel, copies, opts, FULL_INDEX).await;
                batches.push(batch);
            }

            let engine = Engine::with_catalog(&[("logs".to_string(), logs.clone())], &Options::default(), None).unwrap();
            let plain_copies = Engine::with_catalog(&[("logs".to_string(), logs)], &Options { short_copies: false, ..Options::default() }, None).unwrap();
            let mem = mem_context(&[("logs", Shape::Otel, &batches)]);

            let t_mid_0 = BASE_NS + 30_000_000_000; // rem == 0
            let t_mid_1 = BASE_NS + 210_000_000_000; // rem == 0
            let t_us_end = BASE_NS + 1_500_000_999; // rem == 999
            let t_sub_us = BASE_NS + 500; // inside microsecond

            // Representative Exact pushdown queries without key-bucket fallbacks must
            // elide DataFusion FilterExec (and Parquet row predicates unless cutting a
            // boundary row group by time).
            for exact_sql in [
                "select body from logs where word_terms(body, 'error failed')",
                "select body from logs where word_phrase(body, 'failed to place order')",
                "select body from logs where service_name = 'svc-1'",
                "select body from logs where severity_number >= 22",
                "select body from logs where log_attributes['hot'] = 'yes'",
                "select body from logs where log_attributes_int['hot_int'] = 500",
                "select body from logs where log_attributes_double['hot_zero'] = 0.0",
                "select body from logs where log_attributes_double['hot_zero'] = -0.0",
                "select body from logs where log_attributes_bool['hot_ok']",
                "select body from logs where NOT log_attributes_bool['hot_ok']",
            ] {
                let plan = engine.explained(exact_sql, None).await.unwrap();
                assert!(!plan.contains("FilterExec") && !plan.contains("predicate="), "{exact_sql}\n{plan}");
            }
            let cut_plan = engine.explained(&format!("select body from logs where timestamp >= to_timestamp_nanos({t_mid_0}) and timestamp < to_timestamp_nanos({t_mid_1})"), None).await.unwrap();
            assert!(!cut_plan.contains("FilterExec"), "{cut_plan}");
            let count_plan = engine.explained("select count(*) from logs where word_terms(body, 'error')", None).await.unwrap();
            assert!(!count_plan.contains("DataSourceExec") && !count_plan.contains("FilterExec"), "{count_plan}");
            let by_values_plan = engine.explained("select service_name, count(*) from logs where word_terms(body, 'error') group by service_name", None).await.unwrap();
            assert!(by_values_plan.contains("CountsExec") && !by_values_plan.contains("DataSourceExec"), "{by_values_plan}");
            let by_minute_plan = engine.explained("select date_trunc('minute', timestamp), count(*) from logs where word_terms(body, 'answered') group by 1", None).await.unwrap();
            assert!(by_minute_plan.contains("CountsExec") && !by_minute_plan.contains("DataSourceExec"), "{by_minute_plan}");

            let mut unordered: Vec<String> = [
                // Text search & boolean pushdowns (with positions index).
                "select timestamp_ns, body from logs where word_terms(body, 'error failed')",
                "select timestamp_ns, body from logs where word_terms(body, 'to')",
                "select timestamp_ns, body from logs where word_any(body, 'error timeout missing')",
                "select timestamp_ns, body from logs where word_prefix(body, 'ord')",
                "select timestamp_ns, body from logs where word_pattern(body, 'o?der*')",
                "select timestamp_ns, body from logs where word_pattern(body, '*dered')",
                "select timestamp_ns, body from logs where word_phrase(body, 'failed to place order')",
                "select timestamp_ns, body from logs where word_phrase(body, 'failed to stop')",
                "select timestamp_ns, body from logs where NOT word_terms(body, 'error')",
                "select timestamp_ns, body from logs where NOT word_phrase(body, 'failed to place order')",
                "select timestamp_ns, body from logs where NOT (word_terms(body, 'error') and word_terms(body, 'cache'))",
                "select timestamp_ns, body from logs where NOT (word_terms(body, 'error') or word_prefix(body, 'ord'))",
                "select timestamp_ns, body from logs where word_terms(body, 'nonexistentwordxyz')",
                // Field & severity index pushdowns, boundaries, and unindexed fallbacks.
                "select timestamp_ns, body from logs where service_name = 'svc-1'",
                "select timestamp_ns, body from logs where 'svc-1' = service_name",
                "select timestamp_ns, body from logs where service_name = ''",
                "select timestamp_ns, body from logs where service_name <> 'svc-1'",
                "select timestamp_ns, body from logs where service_name in ('svc-0', 'svc-2')",
                "select timestamp_ns, body from logs where service_name not in ('svc-1')",
                "select timestamp_ns, body from logs where scope_name = 's0'",
                "select timestamp_ns, body from logs where severity_number = 9",
                "select timestamp_ns, body from logs where severity_number <> 9",
                "select timestamp_ns, body from logs where severity_number < 1",
                "select timestamp_ns, body from logs where severity_number <= 0",
                "select timestamp_ns, body from logs where severity_number >= 22",
                "select timestamp_ns, body from logs where 22 <= severity_number",
                "select timestamp_ns, body from logs where severity_number > 23",
                "select timestamp_ns, body from logs where severity_number >= 30",
                "select timestamp_ns, body from logs where severity_number = -1",
                "select timestamp_ns, body from logs where NOT (service_name = 'svc-1' and severity_number = 9)",
                "select timestamp_ns, body from logs where word_terms(body, 'error') and service_name = 'svc-0' and severity_number >= 22",
                // Attributes: string, typed (_int/_double/_bool), short_copies, missing-key NOT/ne, rare/empty, multi-type attribute().
                "select timestamp_ns, body from logs where log_attributes['hot'] = 'yes'",
                "select timestamp_ns, body from logs where log_attributes_int['hot_int'] = 500",
                "select timestamp_ns, body from logs where log_attributes_double['hot_zero'] = 0.0",
                "select timestamp_ns, body from logs where log_attributes_double['hot_zero'] = -0.0",
                "select timestamp_ns, body from logs where log_attributes_bool['hot_ok']",
                "select timestamp_ns, body from logs where NOT log_attributes_bool['hot_ok']",
                "select timestamp_ns, body from logs where service_name = 'svc-0' and log_attributes_bool['hot_ok']",
                "select timestamp_ns, body from logs where NOT (log_attributes_bool['hot_ok'] and service_name = 'svc-0')",
                "select timestamp_ns, body from logs where word_terms(body, 'error') or scope_name = 's0'",
                "select timestamp_ns, body from logs where log_attributes['hot'] = 'yes' or severity_number >= 30",
                "select timestamp_ns, body from logs where NOT (word_terms(body, 'error') or NOT word_terms(body, 'cache'))",
                "select timestamp_ns, body from logs where log_attributes['kind'] is null",
                "select timestamp_ns, body from logs where log_attributes['kind'] is not null",
                "select timestamp_ns, body from logs where log_attributes_bool['hot_ok'] is null",
                "select timestamp_ns, body, log_attributes['model'] as model from logs where word_terms(body, 'error')",
                "select timestamp_ns, body, log_attributes['tool'] as tool from logs where log_attributes['model'] = 'm1'",
                "select timestamp_ns, body from logs where log_attributes['model'] = 'm1'",
                "select timestamp_ns, body from logs where 'm1' = log_attributes['model']",
                "select timestamp_ns, body from logs where log_attributes['model'] in ('m0', 'm2')",
                "select timestamp_ns, body from logs where log_attributes['kind'] = 'a'",
                "select timestamp_ns, body from logs where log_attributes['kind'] <> 'a'",
                "select timestamp_ns, body from logs where NOT (log_attributes['kind'] = 'a')",
                "select timestamp_ns, body from logs where log_attributes['kind'] not in ('a')",
                "select timestamp_ns, body from logs where log_attributes['rare'] = 'only-twice'",
                "select timestamp_ns, body from logs where log_attributes[''] = 'empty-key'",
                "select timestamp_ns, body from logs where log_attributes['blank'] = ''",
                "select timestamp_ns, body from logs where resource_attributes['k8s.pod.name'] = 'pod-0'",
                "select timestamp_ns, body from logs where scope_attributes['build'] = 'b0'",
                "select timestamp_ns, body from logs where log_attributes_int['code'] = 500",
                "select timestamp_ns, body from logs where log_attributes_int['code'] = -3",
                "select timestamp_ns, body from logs where 500 = log_attributes_int['code']",
                "select timestamp_ns, body from logs where log_attributes_int['code'] in (500, -3)",
                "select timestamp_ns, body from logs where log_attributes_int['code'] <> 500",
                "select timestamp_ns, body from logs where log_attributes_int['code'] >= 500",
                "select timestamp_ns, body from logs where NOT (log_attributes_int['code'] = 500)",
                "select timestamp_ns, body from logs where log_attributes_double['ratio'] = 0.0",
                "select timestamp_ns, body from logs where log_attributes_double['ratio'] = -0.0",
                "select timestamp_ns, body from logs where log_attributes_double['ratio'] = 0",
                "select timestamp_ns, body from logs where log_attributes_double['ratio'] <> 0.0",
                "select timestamp_ns, body from logs where log_attributes_double['ratio'] = 0.25",
                "select timestamp_ns, body from logs where log_attributes_double['ratio'] in (0.0, 1.5)",
                "select timestamp_ns, body from logs where log_attributes_double['ratio'] between 0.0 and 0.0",
                "select timestamp_ns, body from logs where log_attributes_double['once_zero'] = 0.0",
                "select timestamp_ns, body from logs where log_attributes_double['once_zero'] = -0.0",
                "select timestamp_ns, body from logs where log_attributes_bool['ok'] = true",
                "select timestamp_ns, body from logs where log_attributes_bool['ok'] = false",
                "select timestamp_ns, body from logs where log_attributes_bool['ok']",
                "select timestamp_ns, body from logs where NOT log_attributes_bool['ok']",
                "select timestamp_ns, body from logs where attribute(log_attributes, 'dup') = '7'",
                "select timestamp_ns, body from logs where attribute(log_attributes, 'dup') = '9'",
                "select timestamp_ns, body from logs where attribute(log_attributes, 'ratio') = '0.25'",
                "select timestamp_ns, body from logs where attribute(log_attributes, 'ok') = 'true'",
                "select timestamp_ns, body from logs where log_attributes['model'] = 'm1' and service_name = 'svc-0' and NOT word_terms(body, 'timeout')",
                // Aggregations: count(*), CountByValues, CountByMinute.
                "select count(*) as n from logs where word_terms(body, 'error')",
                "select count(*) as n from logs where log_attributes['hot'] = 'yes'",
                "select count(*) as n from logs where log_attributes_bool['hot_ok']",
                "select count(*) as n from logs where NOT log_attributes_bool['hot_ok']",
                "select count(*) as n from logs",
                "select count(*) as n from logs where log_attributes['rare'] = 'only-twice'",
                "select service_name, count(*) as n from logs where word_terms(body, 'error') group by service_name",
                "select service_name, severity_text, count(*) as n from logs where log_attributes['model'] = 'm1' group by 1, 2",
                "select date_trunc('minute', timestamp) as m, count(*) as n from logs where word_terms(body, 'answered') group by 1",
                "select date_trunc('hour', timestamp) as h, count(*) as n from logs where service_name = 'svc-0' group by 1",
            ]
            .into_iter()
            .map(str::to_string)
            .collect();
            unordered.extend([
                format!("select timestamp_ns, body from logs where service_name = '{long_svc}'"),
                format!("select timestamp_ns, body from logs where log_attributes['overlong'] = '{long_attr}'"),
                // Timestamp & nanosecond bounds (exact boundaries, by_minute cut, sub-us inexact).
                format!("select timestamp_ns, body from logs where timestamp >= to_timestamp_nanos({t_mid_0}) and timestamp < to_timestamp_nanos({t_mid_1})"),
                format!("select timestamp_ns, body from logs where to_timestamp_nanos({t_mid_0}) <= timestamp"),
                format!("select timestamp_ns, body from logs where timestamp = to_timestamp_nanos({BASE_NS})"),
                format!("select timestamp_ns, body from logs where timestamp <> to_timestamp_nanos({BASE_NS})"),
                format!("select timestamp_ns, body from logs where timestamp_ns >= {t_mid_0} and timestamp_ns <= {t_us_end}"),
                format!("select timestamp_ns, body from logs where timestamp_ns > {t_us_end} and timestamp_ns < {t_mid_1}"),
                format!("select timestamp_ns, body from logs where timestamp_ns >= {t_sub_us}"),
                format!("select timestamp_ns, body from logs where timestamp_ns < {t_sub_us}"),
                format!("select timestamp_ns, body from logs where timestamp_ns = {t_sub_us}"),
                format!("select timestamp_ns, body from logs where timestamp >= to_timestamp_nanos({t_mid_0}) and word_terms(body, 'error') and severity_number = 13"),
                format!("select count(*) as n from logs where timestamp >= to_timestamp_nanos({t_mid_0}) and timestamp < to_timestamp_nanos({t_mid_1}) and service_name = 'svc-1'"),
                format!("select count(distinct service_name) as n from logs where timestamp >= to_timestamp_nanos({t_mid_0})"),
            ]);
            assert_all_match(&engine, &mem, &unordered, false).await;
            assert_all_match(
                &plain_copies,
                &mem,
                &[
                    "select timestamp_ns, body from logs where log_attributes['model'] = 'm1'".to_string(),
                    "select timestamp_ns, body from logs where log_attributes['rare'] = 'only-twice'".to_string(),
                    "select timestamp_ns, body from logs where log_attributes['model'] = 'm1' and log_attributes_int['code'] = 500".to_string(),
                ],
                false,
            )
            .await;

            // NewestFirst + time-tie & nanosecond-bound limit pushdowns (order-sensitive).
            let cut_bound = BASE_NS + 225_000_000_250;
            let ordered = [
                "select timestamp_ns, body from logs where word_terms(body, 'answered') order by timestamp desc, timestamp_ns desc, body desc limit 7".to_string(),
                "select timestamp_ns, body from logs where log_attributes['model'] = 'm1' order by timestamp asc, timestamp_ns asc, body asc limit 5".to_string(),
                "select timestamp_ns, body from logs where service_name = 'svc-0' order by timestamp desc, body desc limit 3".to_string(),
                format!("select timestamp_ns, body from logs where timestamp_ns < {cut_bound} and service_name = 'svc-1' order by timestamp_ns desc, body desc limit 4"),
            ];
            assert_all_match(&engine, &mem, &ordered, true).await;
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// When indexes hold only longer body words and minutes (without
        /// `positions`, `fields`, or `attributes`), widened text filters and
        /// unindexed predicates fall back cleanly and match `MemTable`.
        #[tokio::test(flavor = "multi_thread")]
        async fn words_only_index_pushdown_matches_memtable() {
            let dir = scratch("words-only");
            let (logs, store, mut table) = made_as(&dir, "logs", TableOptions { shape: Shape::Otel, positions: false, ..TableOptions::default() }).await;
            let (files, _, _) = build_logs_batches();
            let how = ParquetOptions { row_group_rows: 16, map_page_rows: 4, ..ParquetOptions::default() };
            let mut batches = Vec::with_capacity(files.len());
            for (n, (batch, _)) in files.into_iter().enumerate() {
                put_with(&store, &mut table, &format!("w{n}"), &batch, Shape::Otel, false, &how, WORDS_ONLY_INDEX).await;
                batches.push(batch);
            }

            let engine = Engine::with_catalog(&[("logs".to_string(), logs)], &Options::default(), None).unwrap();
            let mem = mem_context(&[("logs", Shape::Otel, &batches)]);

            for inexact_sql in [
                "select body from logs where word_terms(body, 'to')",
                "select body from logs where word_phrase(body, 'failed to place order')",
                "select body from logs where NOT word_phrase(body, 'failed to place order')",
                "select body from logs where service_name = 'svc-1'",
            ] {
                let plan = engine.explained(inexact_sql, None).await.unwrap();
                assert!(plan.contains("FilterExec") || plan.contains("predicate="), "{inexact_sql}\n{plan}");
            }
            let queries: Vec<String> = [
                "select timestamp_ns, body from logs where word_terms(body, 'error')",
                "select timestamp_ns, body from logs where word_terms(body, 'to')",
                "select timestamp_ns, body from logs where word_terms(body, 'go to') and word_terms(body, 'error')",
                "select timestamp_ns, body from logs where word_phrase(body, 'failed to place order')",
                "select timestamp_ns, body from logs where NOT word_phrase(body, 'failed to place order')",
                "select timestamp_ns, body from logs where word_terms(body, 'error') and service_name = 'svc-1'",
                "select timestamp_ns, body from logs where severity_number >= 22",
                "select timestamp_ns, body from logs where log_attributes['model'] = 'm1'",
                "select timestamp_ns, body from logs where log_attributes_bool['ok']",
                "select count(*) as n from logs where word_terms(body, 'error')",
                "select service_name, count(*) as n from logs where word_terms(body, 'error') group by 1",
                "select date_trunc('minute', timestamp) as m, count(*) as n from logs where word_terms(body, 'error') group by 1",
            ]
            .into_iter()
            .map(str::to_string)
            .collect();
            assert_all_match(&engine, &mem, &queries, false).await;
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// Spans with trace-keyed and unkeyed files match `MemTable` across
        /// `Class::Key`, `Exact`, and `Inexact` predicates.
        #[tokio::test(flavor = "multi_thread")]
        async fn traces_pushdown_matches_memtable() {
            let dir = scratch("traces");
            let (spans, store, mut table) = made_as(&dir, "spans", TableOptions { shape: Shape::Traces, positions: true, fields: true, minutes: true, attributes: Attributes::All, ..TableOptions::default() }).await;
            let all = siglake::spangen::generated(1_200, 7);
            let f0 = all.slice(0, 650);
            let f1 = all.slice(650, all.num_rows() - 650);
            let how = ParquetOptions { row_group_rows: 150, ..ParquetOptions::default() };
            put_with(&store, &mut table, "spans0", &f0, Shape::Traces, false, &how, &format!("{FULL_INDEX},keys")).await;
            put_with(&store, &mut table, "spans1", &f1, Shape::Traces, false, &how, "time-buckets,group-counts,seg3,positions,fields,minutes").await;

            let traces_col = arrow::compute::cast(all.column_by_name(col::TRACE_ID).unwrap(), &DataType::Binary).unwrap();
            let traces = traces_col.as_binary::<i32>();
            let t0 = traces.value(0);
            let t1 = traces.value(700);
            let hex_lit = |bytes: &[u8]| format!("X'{}'", bytes.iter().map(|b| format!("{b:02X}")).collect::<String>());
            let service_col = arrow::compute::cast(all.column_by_name(col::SERVICE_NAME).unwrap(), &DataType::Utf8).unwrap();
            let service = service_col.as_string::<i32>().value(0).to_string();

            let engine = Engine::with_catalog(&[("spans".to_string(), spans)], &Options { traces_tables: vec!["spans".to_string()], ..Options::default() }, None).unwrap();
            let mem = mem_context(&[("spans", Shape::Traces, &[f0, f1])]);

            let (x0, x1) = (hex_lit(t0), hex_lit(t1));
            let queries = [
                format!("select timestamp_ns, encode(span_id, 'hex') as span_id from spans where trace_id = {x0}"),
                format!("select timestamp_ns, encode(span_id, 'hex') as span_id from spans where {x1} = trace_id"),
                format!("select timestamp_ns, encode(span_id, 'hex') as span_id from spans where trace_id in ({x0}, {x1})"),
                format!("select timestamp_ns, encode(span_id, 'hex') as span_id from spans where cast(trace_id as bytea) = {x0} and service_name = '{service}'"),
                format!("select timestamp_ns, encode(span_id, 'hex') as span_id from spans where trace_id <> {x0}"),
                format!("select count(*) as n from spans where trace_id in ({x0}, {x1})"),
                format!("select count(*) as n from spans where service_name = '{service}'"),
            ];
            assert_all_match(&engine, &mem, &queries, false).await;
            let ordered = [format!("select timestamp_ns, encode(span_id, 'hex') as span_id from spans where service_name = '{service}' order by timestamp desc, timestamp_ns desc, span_id desc limit 5")];
            assert_all_match(&engine, &mem, &ordered, true).await;
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
