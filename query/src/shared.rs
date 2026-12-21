//! What a question answered by several readers together stands on, each
//! reader for a part of the tables' rows. No reader asks another yet, and
//! no question is planned or answered through anything here: it is the
//! ground, laid before the asking, and its tests need one reader only.
//!
//! **A part of a table** ([`Share`], [`Part`]). A question planned for part
//! `k` of `n` is told that the tables hold that part's rows alone, and so
//! asks the indexes of its own part of the files. The part is found from a
//! table's list of files and the files' own footers, so any reader that
//! holds the version can plan any part, and the parts together are the
//! table's rows, each once. What a part's plan stands on beside the
//! question's words is said in the part's terms ([`Share::terms`]): how
//! many parts the rows are dealt among and the sizes a large file is dealt
//! by, the instant the question was asked, which is every part's `now()`,
//! the time zone of the session it was planned in, the version each table
//! was read at with a digest of its list of files, whether a scan dealt the
//! table's rows by files or by row groups, which follows a reader's
//! settings as well as the question, and each table whose version was told
//! and that the plan did not read. Parts planned on other terms are not put
//! together.
//!
//! **The version a part is of.** A reader answers its own questions from
//! one version of a table, the newest it has followed, and readers of a
//! table that is being written hold different versions most of the time. So
//! a part is planned at the version it is told, whichever its reader holds:
//! the reader reads that version's list of files beside the one it answers
//! from, once for all the parts that want it, and keeps a few such lists,
//! each until no part has been planned at it for a minute; with them the
//! version it left when it last followed the table, which other readers
//! still ask at. It refuses the part where the store no longer has the
//! version ([`crate::provider::LogsTable`]). A version's files are ranked,
//! and its list digested for the terms, once for the version ([`Ranked`]),
//! by the first part planned at it. A question that is not a part is
//! planned as it was before any of this, from the version its reader
//! holds, and nothing kept for parts is touched by it.
//!
//! What this leaves to the asking, which is not built. Nothing here makes a
//! caller hold the parts' terms to one another before it puts them together
//! ([`Share::holds_to`] and [`Cut::over`] are two calls): the asking should
//! have one way to put parts together, which takes each part's terms and
//! cut with its rows. And a part costs what one reader's plan does not: the
//! term packs are asked only when a scan asks a fourth of the whole table's
//! files, which one part among five or more never does of files dealt whole
//! (a scan by row groups reaches every file large enough to have a stretch
//! for each part, and of a table of such files it asks the packs), and a
//! sort that keeps every row sends every row.
//!
//! **The cut** ([`cut_of`]). A plan made of a part has a place below which
//! rows are only handed on one by one, so that what the parts give there,
//! taken together, is what one reader would have there of all the rows.
//! Every reader runs its plan up to that place; what is above it is run
//! once, over the parts together. Where the cut may be, looking from the
//! top of the plan down:
//!
//! * rows with one limit at most, which is held to once more;
//! * an aggregate's first step over such rows: what the parts give is
//!   DataFusion's own state of each aggregate (a sum and a count for an
//!   average, the set of values for a count of distinct ones), and the last
//!   step is run once;
//! * a sort over such rows: each part comes sorted, cut to the rows the
//!   sort keeps if it keeps a few, and they are merged and cut once;
//! * the counts the indexes give by a column's values or by the minute
//!   ([`crate::counts`]), which are added up by their values.
//!
//! A plan with no such place has no cut, and is one reader's: a join of two
//! tables, a table read twice, a limit under an aggregate, an aggregate that
//! stops at a count of groups, a limit within a limit, rows left out of the
//! start of an answer that is in no order. What is above the cut (a HAVING,
//! a second aggregate, a window, the limit) is run once, over what was put
//! together.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow::datatypes::SchemaRef;
use arrow::row::{RowConverter, SortField};
use datafusion::catalog::Session;
use datafusion::common::alias::AliasGenerator;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::JoinType;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{replace_children_if_necessary, EmissionType};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning, PlanProperties};
use object_store::path::Path;

/// What a refusal of a part says first, wherever it is said.
pub(crate) const REFUSED: &str = "a part of the question was refused";

#[derive(Debug)]
struct Refused(String);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{REFUSED}: {}", self.0)
    }
}

impl std::error::Error for Refused {}

pub(crate) fn refused(why: impl Into<String>) -> DataFusionError {
    DataFusionError::External(Box::new(Refused(why.into())))
}

/// The bytes of a file below which it is one part's whole.
const WHOLE_BELOW: u64 = 1 << 30;
/// The bytes of a larger file that make a stretch of its rows, each
/// stretch one part's.
const STRETCH: u64 = 64 << 20;
/// The most parts a question is of.
const MOST_PARTS: usize = 4096;

/// A table as readers name it to one another: not where it is, which is
/// not every asker's to know. The same on every reader of every build.
fn named(location: &str) -> String {
    format!("{:016x}", fnv(FNV, location.trim_end_matches('/').bytes()))
}

/// FNV-1a, 64 bits: where it starts, and `hash` carried on over `bytes`.
const FNV: u64 = 0xcbf2_9ce4_8422_2325;

fn fnv(hash: u64, bytes: impl IntoIterator<Item = u8>) -> u64 {
    bytes.into_iter().fold(hash, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3))
}

/// How a scan deals a table's rows among the parts of a question.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Dealt {
    /// By files, each one part's whole.
    Files,
    /// By row groups, a large file's among several parts.
    RowGroups,
}

impl fmt::Display for Dealt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Dealt::Files => "files",
            Dealt::RowGroups => "row groups",
        })
    }
}

/// What a part's plan was made on, as far as it has been planned.
#[derive(Debug, Default)]
struct Seen {
    /// The time zone of the session it was planned in.
    zone: Option<String>,
    /// Each table read, by its name among readers.
    tables: BTreeMap<String, Read>,
}

/// A table as a part's plan read it.
#[derive(Debug)]
struct Read {
    /// The version it was read at.
    version: u64,
    /// How many files that version lists, a digest of the list, and each
    /// file's rank in it. The rows are dealt by each file's name, bytes and
    /// rows and a scan chooses its files by the times of their rows, and a
    /// version's list comes to a reader one of several ways (the list its
    /// writer keeps, or the table's manifests): so the digest is of all of
    /// these, and is among the terms.
    ranked: Arc<Ranked>,
    /// How its scans dealt its rows.
    dealt: BTreeSet<Dealt>,
}

const SEEN: &str = "what a part's plan was made on";

/// A file as a version of a table lists it: its name, its bytes, its rows,
/// and the earliest and the latest time of its rows.
pub(crate) type Listed<'a> = (&'a Path, u64, u64, i64, i64);

/// What the parts of every question are told from of one version of a
/// table: how many files the version lists, a digest of the list, and each
/// file's rank among them by its name. It is the same for every part
/// planned at the version, so a reader makes it once for the version, when
/// the first part is planned at it, and keeps it with the version's list. A
/// question that is not a part needs none of it, and none is made for it.
#[derive(Debug)]
pub(crate) struct Ranked {
    /// How many files the version lists.
    files: usize,
    /// The digest of the list: each file's name, bytes and rows and the
    /// times its rows lie between, in the order of the names.
    list: u64,
    /// Each file's rank among them, by its name.
    ranks: Arc<HashMap<Path, usize>>,
}

impl Ranked {
    /// The bytes the ranking asks of the allocator, for a test that
    /// measures what a kept version holds: the table of ranks as its
    /// capacity is, and the names in it.
    #[cfg(test)]
    pub(crate) fn asks_of_the_allocator(&self) -> usize {
        self.ranks.capacity() * (std::mem::size_of::<(Path, usize)>() + 1) + self.ranks.keys().map(|name| AsRef::<str>::as_ref(name).len()).sum::<usize>()
    }

    /// Of `files`, every file of the version, in whatever order.
    pub(crate) fn of<'a>(files: impl Iterator<Item = Listed<'a>>) -> Ranked {
        let mut listed: Vec<Listed<'_>> = files.collect();
        listed.sort_unstable();
        let list = listed.iter().fold(FNV, |hash, (name, bytes, rows, earliest, latest)| {
            let (sizes, times) = (bytes.to_le_bytes().into_iter().chain(rows.to_le_bytes()), earliest.to_le_bytes().into_iter().chain(latest.to_le_bytes()));
            fnv(hash, AsRef::<str>::as_ref(*name).bytes().chain([0]).chain(sizes).chain(times))
        });
        let ranks = Arc::new(listed.iter().enumerate().map(|(rank, (name, ..))| ((*name).clone(), rank)).collect());
        Ranked { files: listed.len(), list, ranks }
    }
}

/// A part of every table's rows: part `part` of `of`. A question's plan is
/// made of it when the session it is planned in was told of it
/// ([`Share::told_to`]): a table then gives the part's rows alone, wherever
/// the plan asks what the table holds ([`crate::provider::LogsTable`]).
///
/// A share is made for one planning of one question, and every planning
/// takes a share of its own. It keeps what its plan was made on, for its
/// terms, and nothing stops a second planning with it: what that one deals
/// is said with what the first dealt, and the time zone said is the
/// second's. What is held is that a table it has read at one version it
/// does not read at another: planned with again once the reader has
/// followed the table to a later version, it is refused.
#[derive(Debug)]
pub(crate) struct Share {
    part: usize,
    of: usize,
    whole_below: u64,
    stretch: u64,
    /// The instant the question was asked, which is every part's `now()`.
    asked: SystemTime,
    /// The versions the tables are to be read at, where that is said.
    told: BTreeMap<String, u64>,
    seen: Arc<Mutex<Seen>>,
}

/// What a reader that asks for a part, or is asked for one, does with it.
/// No reader does yet. So each of these says by itself that it expects to
/// be unused outside the tests, and when its own first caller comes the
/// expectation is not met: a warning of a plain build, and the failure of
/// one that refuses warnings, as the repository's checks do. What they call
/// in turn says no such thing, and is in the program unused until then: the
/// compiler takes an item that is expected to be unused as a use of what it
/// calls.
impl Share {
    /// Part `part` of `of`, counted from 0, of a question asked at the
    /// instant `asked`, with the versions the tables are to be read at, by
    /// their names among readers, where that is said.
    #[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
    pub(crate) fn new(part: usize, of: usize, asked: SystemTime, told: BTreeMap<String, u64>) -> Result<Arc<Share>> {
        Share::with_grain(part, of, asked, told, WHOLE_BELOW, STRETCH)
    }

    /// `state` as a question of this part is planned in. It is said in the
    /// session and not kept beside the task that plans: a task begun while
    /// a plan is made would not have it, and a plan made without it is of
    /// the whole table and says nothing of that.
    ///
    /// A session stamps the instant it was made, and `now()` in a question
    /// is that instant: each reader's own, were it left so. Every part is
    /// planned at the instant the question was asked, so that the last
    /// quarter of an hour is one range of time for all of them.
    ///
    /// The names DataFusion makes up for columns while it plans are counted
    /// on from the last plan made in the session. A part is planned from
    /// their start, so that every part's plan names its columns as the
    /// others do, whatever its reader planned before.
    #[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
    pub(crate) fn told_to(self: &Arc<Self>, mut state: SessionState) -> SessionState {
        state.config_mut().set_extension(self.clone());
        let stamped = state.execution_props_mut();
        stamped.query_execution_start_time = Some(self.asked.into());
        stamped.alias_generator = Arc::new(AliasGenerator::new());
        self.seen.lock().expect(SEEN).zone = Some(format!("{:?}", state.config().options().execution.time_zone));
        state
    }

    /// The versions the part's tables were read at, by their names among
    /// readers: what a reader that asks tells the readers of the other
    /// parts, having planned its own.
    #[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
    pub(crate) fn versions(&self) -> BTreeMap<String, u64> {
        self.seen.lock().expect(SEEN).tables.iter().map(|(table, read)| (table.clone(), read.version)).collect()
    }

    /// The terms the part was planned on, in words: how many parts the
    /// rows are dealt among, the bytes a file is dealt by its row groups
    /// from and the bytes of a stretch of it, the instant the question was
    /// asked, the time zone of the session, each table read (the version it
    /// was read at, how many files that version lists and a digest of them,
    /// and how a scan dealt its rows), and each table whose version was
    /// told and that was not read. The part's own number is not among them:
    /// they are the same for every part of one question. Two
    /// readers hold these to one another, as they do the words of the cut
    /// ([`Cut::reads`]), before the parts they planned are put together.
    #[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
    pub(crate) fn terms(&self) -> String {
        self.worded()
    }

    /// Refuses a part that was planned on other terms than this one's,
    /// `theirs` being that part's [`Share::terms`]: it is of another
    /// question, or of rows dealt otherwise, and its rows with this part's
    /// would be some twice and some not at all.
    #[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
    pub(crate) fn holds_to(&self, theirs: &str) -> Result<()> {
        let ours = self.worded();
        match ours == theirs {
            true => Ok(()),
            false => Err(refused(format!("the parts were planned on other terms: [{theirs}] and [{ours}]"))),
        }
    }
}

impl Share {
    fn with_grain(part: usize, of: usize, asked: SystemTime, told: BTreeMap<String, u64>, whole_below: u64, stretch: u64) -> Result<Arc<Share>> {
        if part >= of || of > MOST_PARTS {
            return Err(refused(format!("there is no part {part} of {of}: a question is of {MOST_PARTS} parts at the most, counted from 0")));
        }
        // `now()` is the instant in nanoseconds from the first of 1970, and
        // what gives DataFusion the instant ([`Share::told_to`]) fails on
        // one too far from it to be a date.
        let from_1970 = asked.duration_since(UNIX_EPOCH).unwrap_or_else(|before| before.duration());
        if from_1970.as_nanos() > i64::MAX as u128 {
            return Err(refused("the question was asked at an instant no time in nanoseconds says: it is more than 292 years from 1970"));
        }
        Ok(Arc::new(Share { part, of, whole_below, stretch: stretch.max(1), asked, told, seen: Arc::default() }))
    }

    /// The part the question planned in `state` is of, if it is of one.
    pub(crate) fn of(state: &dyn Session) -> Option<Arc<Share>> {
        state.config().get_extension::<Share>()
    }

    fn worded(&self) -> String {
        let seen = self.seen.lock().expect(SEEN);
        // In nanoseconds from the first of 1970, as far as an instant says.
        let asked = match self.asked.duration_since(UNIX_EPOCH) {
            Ok(since) => since.as_nanos().to_string(),
            Err(before) => format!("-{}", before.duration().as_nanos()),
        };
        let mut terms = vec![
            format!("{} parts", self.of),
            format!("a file of {} bytes or more by stretches of {} bytes", self.whole_below, self.stretch),
            format!("asked at {asked}"),
            format!("time zone {}", seen.zone.as_deref().unwrap_or("of no session")),
        ];
        for (table, read) in &seen.tables {
            let list = format!("of {} files {:016x}", read.ranked.files, read.ranked.list);
            let dealt: Vec<String> = read.dealt.iter().map(Dealt::to_string).collect();
            terms.push(format!("{table}@{} {list} by {}", read.version, if dealt.is_empty() { "nothing".to_string() } else { dealt.join(" and ") }));
        }
        for (table, version) in self.told.iter().filter(|(table, _)| !seen.tables.contains_key(*table)) {
            terms.push(format!("{table}@{version} not read"));
        }
        terms.join("; ")
    }

    /// The version the table at `location` is to be read at for this
    /// part, where the question was asked at one: the reader plans the part
    /// from that version's list of files, whichever version it answers its
    /// own questions from.
    pub(crate) fn told(&self, location: &str) -> Option<u64> {
        // Nothing was told of any table: no name is made to look for one.
        if self.told.is_empty() {
            return None;
        }
        self.told.get(&named(location)).copied()
    }

    /// The part's own of the table at `location`, which this reader has
    /// read at `version`, `ranked` giving what the parts are told from of
    /// that version's files ([`Ranked`]): asked for when the plan first
    /// reads the table, and not where the part is refused. Refused where
    /// the question was asked at another version: a part is of the rows the
    /// other parts leave, and they are told from one list of files. Refused
    /// too where versions were told and this table's was not: it is a table
    /// the reader that asked does not read, or names otherwise, and nobody
    /// held its list of files to another's.
    pub(crate) fn table(&self, location: &str, version: u64, ranked: impl FnOnce() -> Arc<Ranked>) -> Result<Part> {
        let table = named(location);
        match self.told.get(&table) {
            Some(told) if *told != version => return Err(refused(format!("a part was planned at version {version} of a table the question is asked at version {told} of"))),
            None if !self.told.is_empty() => return Err(refused("the question reads a table here that is not among the tables whose versions it was asked at")),
            _ => {}
        }
        let mut seen = self.seen.lock().expect(SEEN);
        match seen.tables.get(&table) {
            Some(read) if read.version != version => return Err(refused(format!("one part of a question read a table at version {} and at version {version}", read.version))),
            // Read already for this plan, by another scan.
            Some(_) => {}
            None => {
                seen.tables.insert(table.clone(), Read { version, ranked: ranked(), dealt: BTreeSet::new() });
            }
        }
        let read = &seen.tables[&table];
        Ok(Part { part: self.part, of: self.of, whole_below: self.whole_below, stretch: self.stretch, ranks: read.ranked.ranks.clone(), table, seen: self.seen.clone() })
    }
}

/// A part of one table's files and row groups.
///
/// The table's files are counted off in the order of their names, the file
/// at rank `r` being of part `r mod n` for whatever is counted of a file as
/// a whole (what the indexes say of it), and for a scan that stops when it
/// has rows enough. A scan that reads rows to their end is of row groups: a
/// file under 1 GiB is still one part's whole; a larger one is so many
/// stretches of rows as it has 64 MiB for, stretch `s` being of part
/// `(r + s) mod n`, and a row group is of the stretch its first row is in.
/// A file that is not in the table's list is nobody's, so that a fault
/// leaves rows out, which is seen, and never counts them twice.
#[derive(Debug)]
pub(crate) struct Part {
    part: usize,
    of: usize,
    whole_below: u64,
    stretch: u64,
    /// Each file's rank among its table's, by its name.
    ranks: Arc<HashMap<Path, usize>>,
    /// The table, by its name among readers, and where what is planned of
    /// it is said.
    table: String,
    seen: Arc<Mutex<Seen>>,
}

impl Part {
    /// Whether this part and `other` are told from one ranking of a
    /// version's files, made once, and not from two that say the same.
    #[cfg(test)]
    pub(crate) fn ranked_as(&self, other: &Part) -> bool {
        Arc::ptr_eq(&self.ranks, &other.ranks)
    }

    /// The part the file's first stretch is of.
    fn first(&self, file: &Path) -> Option<usize> {
        self.ranks.get(file).map(|rank| rank % self.of)
    }

    fn stretches(&self, size: u64) -> u64 {
        if size < self.whole_below { 1 } else { (size / self.stretch).max(1) }
    }

    /// Says how a scan deals the table's rows to this part. Which it is
    /// follows the reader's settings as well as the question: whether a
    /// scan counts, stops at rows enough or takes the newest files first
    /// is each reader's to find. Parts of which one was dealt files and
    /// another row groups would hold a large file's rows twice or not at
    /// all, so it is among the terms the parts are held to one another by
    /// ([`Share::terms`]). A scan of row groups that reads no file large
    /// enough for its row groups to be dealt apart ([`Part::deals_apart`])
    /// deals every file whole as any other scan does, and says files:
    /// readers that differ in their settings then plan on the same terms.
    pub(crate) fn dealt(&self, by: Dealt) {
        if let Some(read) = self.seen.lock().expect(SEEN).tables.get_mut(&self.table) {
            read.dealt.insert(by);
        }
    }

    /// Whether a file of `size` bytes is one whose row groups are dealt
    /// among several parts, where a scan deals by row groups.
    pub(crate) fn deals_apart(&self, size: u64) -> bool {
        self.stretches(size) > 1
    }

    /// Whether the file is this part's where a file is one part's whole.
    pub(crate) fn owns(&self, file: &Path) -> bool {
        self.first(file) == Some(self.part)
    }

    /// Whether a row group of the file, which is `size` bytes, may be this
    /// part's.
    pub(crate) fn reaches(&self, file: &Path, size: u64) -> bool {
        let stretches = self.stretches(size);
        self.first(file).is_some_and(|first| stretches >= self.of as u64 || (((self.part + self.of - first) % self.of) as u64) < stretches)
    }

    /// Whether the row group that begins at row `at` of the file, which is
    /// `size` bytes and `rows` rows, is this part's.
    pub(crate) fn holds(&self, file: &Path, size: u64, rows: u64, at: u64) -> bool {
        let stretches = self.stretches(size);
        let stretch = (at / rows.div_ceil(stretches).max(1)).min(stretches - 1);
        self.first(file).is_some_and(|first| (first as u64 + stretch) % self.of as u64 == self.part as u64)
    }
}

/// What is above a cut, over what the parts give there together.
type Above = Box<dyn FnOnce(Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> + Send>;

/// The places a plan made of a part is cut at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Rows, with one limit at most.
    Rows,
    /// The states of an aggregate's first step.
    States,
    /// A sort, of all its rows or of the few it keeps.
    Sorted,
    /// The counts the indexes give by value.
    Counts,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Kind::Rows => "rows",
            Kind::States => "states",
            Kind::Sorted => "sorted",
            Kind::Counts => "counts",
        })
    }
}

/// Where a plan made of a part of the tables' rows is cut ([`cut_of`]).
pub(crate) struct Cut {
    kind: Kind,
    /// What every reader runs of its part.
    below: Arc<dyn ExecutionPlan>,
    /// What the cut is, in words that are the same for every part of a
    /// question that is cut at the same place.
    reads: String,
    above: Above,
    /// The order each part comes in, and the rows kept of it, at a sort.
    sorted: Option<(LexOrdering, Option<usize>)>,
}

/// What a reader that asks for the parts of a question, or is asked for
/// one, does with the cut of its plan. Each expects by itself to be unused
/// outside the tests until a reader asks, as the part's own do ([`Share`]).
impl Cut {
    /// Which of the places the plan is cut at.
    #[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
    pub(crate) fn kind(&self) -> Kind {
        self.kind
    }

    /// What the cut is, in words. Every reader makes its own plan of a
    /// question, and the plans of the parts must be one plan: two readers
    /// hold these words to one another before what they ran is put together.
    #[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
    pub(crate) fn reads(&self) -> &str {
        &self.reads
    }

    /// What a reader runs of its part, as it stands in the part's plan.
    #[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
    pub(crate) fn below(&self) -> &Arc<dyn ExecutionPlan> {
        &self.below
    }

    /// What a reader hands on of its part: [`Cut::below`], as one stream in
    /// the sort's order where the cut is a sort, and with each group's
    /// states put together across the reader's streams where it is an
    /// aggregate's first step (every stream of a first step says each group
    /// it met, so a group met in sixteen would be handed on sixteen times).
    /// `streams` is how many the groups are put together in.
    #[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
    pub(crate) fn given(&self, streams: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let below = self.below.clone();
        let many = below.output_partitioning().partition_count() > 1;
        if let Some((by, fetch)) = self.sorted.as_ref().filter(|_| many) {
            return Ok(Arc::new(SortPreservingMergeExec::new(by.clone(), below).with_fetch(*fetch)));
        }
        match below.downcast_ref::<AggregateExec>() {
            Some(first) if *first.mode() == AggregateMode::Partial && many => reduced(first, below.clone(), streams),
            _ => Ok(below),
        }
    }

    /// The plan of what is above the cut, over `together`: what every part
    /// gives at the cut, each part in streams of its own ([`Cut::given`] of
    /// it, or its [`Cut::below`] as it stands), and every stream in the
    /// sort's order where the cut is a sort.
    #[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
    pub(crate) fn over(self, together: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        (self.above)(together)
    }
}

fn reads(kind: Kind, schema: &SchemaRef, more: &str) -> String {
    let columns: Vec<String> = schema.fields().iter().map(|field| format!("{} {}", field.name(), field.data_type())).collect();
    format!("{kind} {more} | {}", columns.join(", "))
}

/// A scan of a table's files as a table of ours plans it
/// ([`crate::provider`]).
fn scan_of_ours(node: &Arc<dyn ExecutionPlan>) -> bool {
    let scan = node.downcast_ref::<DataSourceExec>().and_then(|scan| scan.downcast_to_file_source::<ParquetSource>());
    scan.is_some_and(|(config, _)| config.object_store_url.as_str().starts_with("siglake://"))
}

/// A scan of a table's files, or of none of them.
fn leaf_of_ours(node: &Arc<dyn ExecutionPlan>) -> bool {
    scan_of_ours(node) || node.is::<crate::provider::RowCountExec>() || node.is::<EmptyExec>()
}

/// A node that hands its inputs' rows on one by one, or leaves some out.
fn hands_rows_on(node: &Arc<dyn ExecutionPlan>) -> bool {
    node.is::<FilterExec>()
        || node.is::<ProjectionExec>()
        || node.is::<RepartitionExec>()
        || node.is::<CoalescePartitionsExec>()
        || node.is::<CooperativeExec>()
        || node.is::<UnionExec>()
        // Around a join, and under it: they end its turns ([`crate::paced`]).
        || node.is::<crate::paced::PacedExec>()
        || node.is::<crate::paced::TurnExec>()
        // Over a scan of rows found by reading their times, which a part
        // finds among its own: what the plan says of it ([`crate::bound`]).
        || node.is::<crate::bound::TimesReadExec>()
}

/// Whether `plan` reads nothing of a table: its rows are given in the
/// question itself.
fn reads_nothing(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let reads = scan_of_ours(plan) || plan.is::<crate::provider::RowCountExec>() || plan.is::<crate::counts::CountsExec>();
    !reads && plan.children().into_iter().all(reads_nothing)
}

/// Whether `node` is a join of a table's rows with rows that are of no
/// table: rows given in the question itself (a list of values, as the
/// bounds of a histogram's buckets are), set against every row of a table
/// or against those that match them. Each row of the table then makes its
/// rows of the join whichever part it is of, so the join of a part is the
/// part of the join. Only a join that keeps the pairs that match: one that
/// also keeps a row for which nothing matched would keep, in every part,
/// the given rows nothing in that part matched.
fn set_against_what_is_given(node: &Arc<dyn ExecutionPlan>) -> bool {
    let pairs = node.is::<CrossJoinExec>()
        || node.downcast_ref::<NestedLoopJoinExec>().is_some_and(|join| *join.join_type() == JoinType::Inner)
        || node.downcast_ref::<HashJoinExec>().is_some_and(|join| *join.join_type() == JoinType::Inner);
    let children = node.children();
    let [left, right] = children.as_slice() else { return false };
    pairs && ((reads_nothing(left) && row_by_row(right)) || (reads_nothing(right) && row_by_row(left)))
}

/// Whether `node` gives, of a part of a table, the rows it would give of
/// the whole table that come of that part: scans of ours under nodes that
/// hand rows on, and nowhere a count of rows to stop at.
fn row_by_row(node: &Arc<dyn ExecutionPlan>) -> bool {
    if node.fetch().is_some() {
        return false;
    }
    let children = node.children();
    if children.is_empty() { leaf_of_ours(node) } else { set_against_what_is_given(node) || (hands_rows_on(node) && children.into_iter().all(row_by_row)) }
}

/// [`row_by_row`], but for the counts of rows to stop at, which are put in
/// `limits`; none of them after rows left out of the start.
fn rows_within_limits(node: &Arc<dyn ExecutionPlan>, limits: &mut Vec<usize>) -> bool {
    limits.extend(node.fetch());
    if node.downcast_ref::<GlobalLimitExec>().is_some_and(|limit| limit.skip() != 0) {
        return false;
    }
    let children = node.children();
    if children.is_empty() {
        return leaf_of_ours(node);
    }
    (hands_rows_on(node) || node.is::<GlobalLimitExec>() || node.is::<LocalLimitExec>()) && children.into_iter().all(|child| rows_within_limits(child, limits))
}

fn states_of(aggregate: &AggregateExec) -> String {
    let by: Vec<String> = aggregate.group_expr().expr().iter().map(|(expr, name)| format!("{expr} as {name}")).collect();
    let of: Vec<String> = aggregate
        .aggr_expr()
        .iter()
        .map(|of| format!("{}{}({})", of.name(), if of.is_distinct() { " distinct" } else { "" }, of.expressions().iter().map(|expr| expr.to_string()).collect::<Vec<_>>().join(", ")))
        .collect();
    format!("by [{}] of [{}]", by.join(", "), of.join(", "))
}

/// The parts together, in streams as the part's own came at the cut where
/// what is above may count on them. A last step that was planned over one
/// stream finishes each stream it is given by itself: given a stream for
/// each part, a group would come out once for every part that holds it,
/// and nothing would say so. And a step planned over streams that each
/// hold all of a group's rows needs the parts' rows dealt so again.
fn streamed_as(planned: &Partitioning, together: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(match planned {
        Partitioning::Hash(by, streams) => Arc::new(RepartitionExec::try_new(together, Partitioning::Hash(by.clone(), *streams))?),
        one if one.partition_count() == 1 => Arc::new(CoalescePartitionsExec::new(together)),
        _ => together,
    })
}

/// The cut at `node` itself, if it is a place for one. `merged` is how many
/// rows a merge above `node` keeps of its streams, where there is one with
/// nothing between that does more than hand each row on in its place.
fn here(node: &Arc<dyn ExecutionPlan>, merged: Option<Option<usize>>) -> Result<Option<Cut>> {
    if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
        // One that stops at a count of groups is left to one reader: every
        // part would stop at groups of its own. So is one over rows that
        // stop at a count.
        if aggregate.limit_options().is_some() || !row_by_row(aggregate.input()) {
            return Ok(None);
        }
        let said = states_of(aggregate);
        return Ok(match aggregate.mode() {
            AggregateMode::Partial => {
                let planned = node.output_partitioning().clone();
                let above: Above = Box::new(move |together| streamed_as(&planned, together));
                Some(Cut { kind: Kind::States, reads: reads(Kind::States, &node.schema(), &said), below: node.clone(), above, sorted: None })
            }
            // One step where the part's rows came in one stream: its first
            // step is every reader's, and its last is run once.
            AggregateMode::Single | AggregateMode::SinglePartitioned => {
                let first: Arc<dyn ExecutionPlan> =
                    Arc::new(AggregateExec::try_new(AggregateMode::Partial, aggregate.group_expr().clone(), aggregate.aggr_expr().to_vec(), aggregate.filter_expr().to_vec(), aggregate.input().clone(), aggregate.input_schema())?);
                let (by, of, rows) = (aggregate.group_expr().as_final(), aggregate.aggr_expr().to_vec(), aggregate.input_schema());
                let above: Above = Box::new(move |together| {
                    let unfiltered = vec![None; of.len()];
                    Ok(Arc::new(AggregateExec::try_new(AggregateMode::Final, by, of, unfiltered, Arc::new(CoalescePartitionsExec::new(together)), rows)?))
                });
                Some(Cut { kind: Kind::States, reads: reads(Kind::States, &first.schema(), &said), below: first, above, sorted: None })
            }
            _ => None,
        });
    }
    if let Some(sort) = node.downcast_ref::<SortExec>().filter(|sort| row_by_row(sort.input())) {
        let (by, fetch) = (sort.expr().clone(), sort.fetch());
        // A sort that keeps a few rows of each of several streams is of the
        // rows a merge above it keeps of them all, and of nothing without
        // one: so many rows a stream are one reader's streams and no
        // others'. The merge is found here whichever of the nodes that only
        // hand rows on DataFusion put between the two, so that the plans of
        // two parts, made with those in other places, are cut at one place.
        let kept_of_all = |kept: usize| node.output_partitioning().partition_count() == 1 || merged.is_some_and(|merged| merged.is_some_and(|merged| merged <= kept));
        if fetch.is_some_and(|kept| !kept_of_all(kept)) {
            return Ok(None);
        }
        let merging = by.clone();
        let above: Above = Box::new(move |together| Ok(Arc::new(SortPreservingMergeExec::new(merging, together).with_fetch(fetch))));
        return Ok(Some(Cut { kind: Kind::Sorted, reads: reads(Kind::Sorted, &node.schema(), &format!("by [{by}] fetch {fetch:?}")), below: node.clone(), above, sorted: Some((by, fetch)) }));
    }
    if let Some(counts) = node.downcast_ref::<crate::counts::CountsExec>() {
        // Added up by their values, so every value's column must be there.
        let schema = node.schema();
        let values = schema.fields().iter().filter(|field| field.name() != crate::counts::ROWS).count();
        if values == 0 || values != counts.by().len() {
            return Ok(None);
        }
        let above: Above = Box::new(|together| Ok(Arc::new(SummedExec::new(together))));
        return Ok(Some(Cut { kind: Kind::Counts, reads: reads(Kind::Counts, &schema, &counts.by().join(", ")), below: node.clone(), above, sorted: None }));
    }
    Ok(None)
}

/// The highest cut in the one line of nodes from `node` down, and what is
/// above it made again over the parts together. `merged` is as [`here`]
/// takes it.
fn under(node: &Arc<dyn ExecutionPlan>, merged: Option<Option<usize>>) -> Result<Option<Cut>> {
    if let Some(found) = here(node, merged)? {
        return Ok(Some(found));
    }
    let children = node.children();
    let [child] = children.as_slice() else { return Ok(None) };
    let merged = match node.downcast_ref::<SortPreservingMergeExec>() {
        Some(merge) => Some(merge.fetch()),
        None if node.is::<ProjectionExec>() || node.is::<CooperativeExec>() => merged,
        None => None,
    };
    let Some(Cut { kind, below, reads, above, sorted }) = under(child, merged)? else { return Ok(None) };
    let node = node.clone();
    Ok(Some(Cut { kind, below, reads, sorted, above: Box::new(move |together| replace_children_if_necessary(node, vec![above(together)?])) }))
}

/// Whether what a part gives at a cut comes in an order that the parts
/// taken together do not come in. A sort's order is made again where its
/// parts are merged; any other is lost, and whatever above the cut was
/// planned to find its rows in that order (a step that needs it, or the
/// answer itself, where a sort was left out because the rows came sorted)
/// would be wrong over the parts and say nothing.
fn loses_an_order(sorted: bool, below: &Arc<dyn ExecutionPlan>) -> bool {
    !sorted && below.output_ordering().is_some()
}

/// Where `plan`, which was made of a part of the tables' rows for
/// `question`, is cut, if anywhere.
#[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet"))]
pub(crate) fn cut_of(question: &LogicalPlan, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Cut>> {
    // A question that reads two tables, or one twice, is one reader's: a
    // row of one part would have to meet the rows of every part. The plan
    // does not say which it is, since a table may plan one reading of it as
    // several scans; the question does.
    //
    // The rule carries one thing more. Rows a function makes
    // (`generate_series(now() - interval '1 hour', now(), ...)`) are a table
    // to the question, and what the function is given is worked out when
    // the question's words are read, at the reader's own instant, before a
    // part's instant can be told to the session ([`Share::told_to`]). Set
    // against a table's rows, each part would have rows of its own made;
    // counted as a second table, such a question has no cut.
    let mut tables = 0usize;
    question.apply_with_subqueries(|node| {
        tables += usize::from(matches!(node, LogicalPlan::TableScan(_)));
        Ok(TreeNodeRecursion::Continue)
    })?;
    if tables != 1 {
        return Ok(None);
    }
    let mut limits = Vec::new();
    let found = if rows_within_limits(plan, &mut limits) {
        // One limit, said wherever DataFusion pushed it to; two that
        // differ are a limit within a limit, which one reader answers.
        let fetch = limits.first().copied();
        if limits.iter().any(|limit| Some(*limit) != fetch) {
            return Ok(None);
        }
        let above: Above = Box::new(move |together| {
            Ok(match fetch {
                Some(fetch) => Arc::new(GlobalLimitExec::new(Arc::new(CoalescePartitionsExec::new(together)), 0, Some(fetch))),
                None => together,
            })
        });
        Some(Cut { kind: Kind::Rows, reads: reads(Kind::Rows, &plan.schema(), &format!("fetch {fetch:?}")), below: plan.clone(), above, sorted: None })
    } else {
        under(plan, None)?
    };
    Ok(found.filter(|cut| !loses_an_order(cut.sorted.is_some(), &cut.below)))
}

/// The states of a reader's first step, each group's put together across
/// the reader's streams. They are states as before (DataFusion's
/// `PartialReduce`), so the last step takes them as it takes the first
/// step's.
fn reduced(first: &AggregateExec, states: Arc<dyn ExecutionPlan>, streams: usize) -> Result<Arc<dyn ExecutionPlan>> {
    let (by, of) = (first.group_expr().as_final(), first.aggr_expr().to_vec());
    let together: Arc<dyn ExecutionPlan> = if by.is_empty() {
        Arc::new(CoalescePartitionsExec::new(states))
    } else {
        Arc::new(RepartitionExec::try_new(states, Partitioning::Hash(by.input_exprs(), streams.max(1)))?)
    };
    let unfiltered = vec![None; of.len()];
    Ok(Arc::new(AggregateExec::try_new(AggregateMode::PartialReduce, by, of, unfiltered, together, first.input_schema())?))
}

/// The counts of every part, added up by their values.
#[derive(Debug)]
struct SummedExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl SummedExec {
    fn new(input: Arc<dyn ExecutionPlan>) -> SummedExec {
        let properties = PlanProperties::new(EquivalenceProperties::new(input.schema()), Partitioning::UnknownPartitioning(1), EmissionType::Final, input.boundedness());
        SummedExec { input, properties: Arc::new(properties) }
    }
}

impl DisplayAs for SummedExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SummedExec")
    }
}

impl ExecutionPlan for SummedExec {
    fn name(&self) -> &str {
        "SummedExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(&self, _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match children.pop() {
            Some(input) if children.is_empty() => Ok(Arc::new(SummedExec::new(input))),
            _ => Err(DataFusionError::Internal("SummedExec has one input".to_string())),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!("SummedExec has no stream {partition}")));
        }
        let (schema, input) = (self.schema(), self.input.clone());
        let summed = async move {
            let batches = datafusion::physical_plan::collect(input, context).await?;
            summed(&schema, &batches)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), futures::stream::once(summed))))
    }
}

/// One row for each set of values in `batches`, in the order of the
/// values, with the sum of its counts where the counts are among the columns.
fn summed(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<RecordBatch> {
    let all = arrow::compute::concat_batches(schema, batches)?;
    let counted = schema.index_of(crate::counts::ROWS).ok();
    let values: Vec<usize> = (0..schema.fields().len()).filter(|at| Some(*at) != counted).collect();
    let converter = RowConverter::new(values.iter().map(|at| SortField::new(schema.field(*at).data_type().clone())).collect())?;
    let rows = converter.convert_columns(&values.iter().map(|at| all.column(*at).clone()).collect::<Vec<_>>())?;
    let counts = match counted {
        Some(at) => Some(all.column(at).as_any().downcast_ref::<Int64Array>().ok_or_else(|| DataFusionError::Internal("counts that are not whole numbers".to_string()))?.clone()),
        None => None,
    };
    let mut sums: BTreeMap<arrow::row::Row<'_>, (u32, i64)> = BTreeMap::new();
    for (at, row) in rows.iter().enumerate() {
        let sum = sums.entry(row).or_insert((at as u32, 0));
        sum.1 += counts.as_ref().map_or(0, |counts| counts.value(at));
    }
    let first = UInt32Array::from_iter_values(sums.values().map(|(at, _)| *at));
    let columns = (0..schema.fields().len())
        .map(|at| match Some(at) == counted {
            true => Ok(Arc::new(Int64Array::from_iter_values(sums.values().map(|(_, sum)| *sum))) as ArrayRef),
            false => Ok(arrow::compute::take(all.column(at), &first, None)?),
        })
        .collect::<Result<Vec<ArrayRef>>>()?;
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;
    use std::sync::atomic::Ordering::Relaxed;
    use std::time::{Duration, Instant};

    use arrow::array::{Array, Float64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    use datafusion::common::stats::Precision;
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::dataframe::DataFrame;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::FileScanConfigBuilder;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use futures::StreamExt;
    use siglake::batch::Shape;
    use siglake::iceberg::{LiveFile, ManifestRef, Table, TableOptions};
    use siglake::index::IndexSet;
    use siglake::parquet_out::ParquetOptions;
    use siglake::sink::{SinkSpec, Store};

    use super::*;
    use crate::provider::LogsTable;
    use crate::short::tests::{made_as, put_as, put_with, records};
    use crate::{Engine, Options};

    /// The instant the tests' questions are asked at, where they do not say.
    fn when() -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_800_000_000)
    }

    fn part(part: usize, of: usize, names: &[&str]) -> Part {
        let names: Vec<Path> = names.iter().map(|name| Path::from(*name)).collect();
        Share::new(part, of, when(), BTreeMap::new()).unwrap().table("s3://bucket/table", 1, listed(&names)).unwrap()
    }

    /// A list of files by their names alone, where a test has nothing to
    /// say of their bytes, their rows and their times: what the parts are
    /// told from of it, as a share asks for it.
    fn listed(names: &[Path]) -> impl FnOnce() -> Arc<Ranked> + '_ {
        || Arc::new(Ranked::of(names.iter().map(|name| (name, 0, 0, 0, 0))))
    }

    /// A table's files: the name, the bytes, and the rows of each row group.
    fn files() -> Vec<(&'static str, u64, Vec<u64>)> {
        vec![
            // Under the size a file is one part's whole.
            ("a", 200 << 20, vec![100_000; 10]),
            // 464 stretches, and more row groups than stretches.
            ("b", 29 << 30, vec![8_421; 475]),
            // Just over the size: 16 stretches for ten row groups.
            ("c", (1 << 30) + 1, vec![100; 10]),
            // Large, and one row group.
            ("d", 3 << 30, vec![5]),
        ]
    }

    #[test]
    fn every_row_group_is_one_parts_however_many_parts_there_are() {
        let files = files();
        let names: Vec<&str> = files.iter().map(|(name, _, _)| *name).collect();
        for of in [1usize, 2, 3, 4, 7, 32, 128, 4096] {
            let parts: Vec<Part> = (0..of).map(|at| part(at, of, &names)).collect();
            for (name, size, groups) in &files {
                let name = &Path::from(*name);
                let owners: Vec<usize> = (0..of).filter(|at| parts[*at].owns(name)).collect();
                assert_eq!(owners.len(), 1, "{name} of {of}");
                let (rows, mut at) = (groups.iter().sum::<u64>(), 0u64);
                for group in groups {
                    let holders: Vec<usize> = (0..of).filter(|part| parts[*part].holds(name, *size, rows, at)).collect();
                    assert_eq!(holders.len(), 1, "the row group at {at} of {name}, of {of} parts");
                    assert!(parts[holders[0]].reaches(name, *size), "the part that holds a row group of {name} is not said to reach it, of {of}");
                    // A file under the size is its owner's, every row group of it.
                    if *size < 1 << 30 {
                        assert_eq!(holders, owners, "{name} of {of}");
                    }
                    at += group;
                }
            }
        }
    }

    #[test]
    fn a_large_file_is_spread_among_the_parts() {
        let files = files();
        let names: Vec<&str> = files.iter().map(|(name, _, _)| *name).collect();
        let (name, size, groups) = &files[1];
        let name = &Path::from(*name);
        let rows = groups.iter().sum::<u64>();
        for (of, least, most) in [(4usize, 100usize, 140usize), (128, 1, 8)] {
            for at in 0..of {
                let share = part(at, of, &names);
                let held = (0..groups.len() as u64).filter(|group| share.holds(name, *size, rows, group * 8_421)).count();
                assert!((least..=most).contains(&held), "part {at} of {of} holds {held} row groups of {}", groups.len());
            }
        }
    }

    #[test]
    fn a_file_that_is_not_in_the_list_is_nobodys() {
        let share = part(0, 2, &["a", "b"]);
        let (a, b, z) = (Path::from("a"), Path::from("b"), Path::from("z"));
        assert!(share.owns(&a) && !share.owns(&b));
        assert!(!share.owns(&z) && !share.reaches(&z, 1 << 40) && !share.holds(&z, 1 << 40, 100, 0));
    }

    #[test]
    fn the_files_are_counted_off_by_their_names_in_whatever_order_they_are_listed() {
        let listed = |names: &[&str]| -> Vec<bool> { ["a", "b", "c", "d"].iter().map(|name| part(1, 2, names).owns(&Path::from(*name))).collect() };
        assert_eq!(listed(&["a", "b", "c", "d"]), [false, true, false, true]);
        assert_eq!(listed(&["d", "b", "a", "c"]), [false, true, false, true]);
    }

    #[test]
    fn there_is_no_part_beyond_the_parts() {
        for (at, of) in [(0usize, 0usize), (2, 2), (7, 3), (0, 4097)] {
            let said = Share::new(at, of, when(), BTreeMap::new()).unwrap_err().to_string();
            assert!(said.contains(REFUSED), "{at} of {of}: {said}");
        }
        assert!(Share::new(4095, 4096, when(), BTreeMap::new()).is_ok() && Share::new(0, 1, when(), BTreeMap::new()).is_ok());
    }

    #[tokio::test]
    async fn an_instant_no_time_in_nanoseconds_says_is_refused() {
        // Further from 1970 than a time in nanoseconds says, either way: what gives DataFusion the
        // instant would fail on the furthest of these, and `now()` would be no time on the nearest.
        let most = Duration::from_nanos(i64::MAX as u64);
        for asked in [UNIX_EPOCH + Duration::from_secs(1 << 60), UNIX_EPOCH - Duration::from_secs(1 << 60), UNIX_EPOCH + most + Duration::from_nanos(1), UNIX_EPOCH - most - Duration::from_nanos(1)] {
            let refused = Share::new(0, 1, asked, BTreeMap::new()).unwrap_err().to_string();
            assert!(refused.contains(REFUSED) && refused.contains("no time in nanoseconds"), "{asked:?}: {refused}");
        }
        // The last instants one says, and one before 1970, are a question's as any other: a part is
        // planned at each, and `now()` is that instant.
        let dir = std::env::temp_dir().join(format!("siglake-shared-instants-{}", std::process::id()));
        let engine = reader(&dir).await;
        for asked in [UNIX_EPOCH + most, UNIX_EPOCH - most] {
            let share = Share::new(0, 1, asked, BTreeMap::new()).unwrap();
            let (_, plan) = planned(&engine, "select body from logs", Some(&share)).await;
            assert_eq!(given(&engine, plan).await.len(), ROWS, "{asked:?}");
        }
        for (asked, rows) in [(UNIX_EPOCH - Duration::from_secs(86_400), ROWS), (UNIX_EPOCH + Duration::from_secs(7_000_000_000), 0)] {
            let share = Share::new(0, 1, asked, BTreeMap::new()).unwrap();
            let (_, plan) = planned(&engine, "select body from logs where timestamp > now()", Some(&share)).await;
            assert_eq!(given(&engine, plan).await.len(), rows, "{asked:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_share_reads_a_table_at_one_version() {
        let none: [Path; 0] = [];
        let share = Share::new(0, 2, when(), BTreeMap::new()).unwrap();
        // A table read by two scans of one plan is read at one version; so is one read by a second
        // planning with the share, which nothing stops.
        assert!(share.table("s3://bucket/t", 4, listed(&none)).is_ok() && share.table("s3://bucket/t", 4, listed(&none)).is_ok());
        // The reader has followed the table since. This share read it at version 4, and a part is of one
        // version's rows.
        let refused = share.table("s3://bucket/t", 5, listed(&none)).unwrap_err().to_string();
        assert!(refused.contains(REFUSED) && refused.contains("at version 4 and at version 5"), "{refused}");
        // Another planning takes a share of its own.
        assert!(Share::new(0, 2, when(), BTreeMap::new()).unwrap().table("s3://bucket/t", 5, listed(&none)).is_ok());
    }

    #[test]
    fn parts_of_lists_of_files_that_differ_are_on_other_terms() {
        let names = [Path::from("data/a.parquet"), Path::from("data/b.parquet"), Path::from("data/c.parquet")];
        let read = |list: &[Listed<'_>]| {
            let share = Share::new(0, 2, when(), BTreeMap::new()).unwrap();
            share.table("s3://bucket/t", 5, || Arc::new(Ranked::of(list.iter().copied()))).unwrap();
            share
        };
        let (first, second) = ((&names[0], 10, 1, -5, 9), (&names[1], 20, 2, 7, 8));
        let ours = read(&[first, second]);
        assert!(ours.terms().contains("@5 of 2 files "), "{}", ours.terms());
        // In whatever order a reader came by the list, it is one list.
        assert!(ours.holds_to(&read(&[second, first]).terms()).is_ok());
        // One version, and lists that differ in a file, in a file's name, in its bytes, in its rows: the
        // rows are dealt by all of these. Or in the earliest or the latest of its rows' times: a scan
        // chooses its files by those.
        for other in [None, Some((&names[2], 20, 2, 7, 8)), Some((&names[1], 21, 2, 7, 8)), Some((&names[1], 20, 3, 7, 8)), Some((&names[1], 20, 2, 6, 8)), Some((&names[1], 20, 2, 7, 10))] {
            let theirs = read(&[first].into_iter().chain(other).collect::<Vec<_>>()).terms();
            assert!(ours.holds_to(&theirs).unwrap_err().to_string().contains(REFUSED), "[{theirs}] and [{}]", ours.terms());
        }
    }

    #[test]
    fn a_part_is_of_the_versions_it_was_asked_at() {
        let none: [Path; 0] = [];
        let (t, u, v, w) = (named("s3://bucket/t"), named("s3://bucket/u"), named("s3://bucket/v"), named("s3://bucket/w"));
        let share = Share::new(1, 2, when(), BTreeMap::from([(t.clone(), 7), (u.clone(), 3), (w.clone(), 1)])).unwrap();
        // However the place is written, it is one table.
        assert!(share.table("s3://bucket/t/", 7, listed(&none)).is_ok() && share.table("s3://bucket/u", 3, listed(&none)).is_ok());
        assert!(share.table("s3://bucket/t", 8, listed(&none)).unwrap_err().to_string().contains(REFUSED));
        // A part that is refused asks for no ranking of the version's files, nor does a second scan of
        // a table the plan has read: the ranking is asked for once, when the plan first reads the table.
        let unasked = || -> Arc<Ranked> { panic!("a ranking was asked for") };
        assert!(share.table("s3://bucket/t", 8, unasked).is_err() && share.table("s3://bucket/v", 1, unasked).is_err());
        assert!(share.table("s3://bucket/t", 7, unasked).is_ok());
        // The version a table is to be read at is the one told, and a table that was not told has none.
        assert_eq!((share.told("s3://bucket/t"), share.told("s3://bucket/t/"), share.told("s3://bucket/u"), share.told("s3://bucket/v")), (Some(7), Some(7), Some(3), None));
        assert_eq!(Share::new(1, 2, when(), BTreeMap::new()).unwrap().told("s3://bucket/t"), None);
        // A table that is read and was not told is refused: nobody held its list of files to another's.
        assert!(share.table("s3://bucket/v", 1, listed(&none)).unwrap_err().to_string().contains(REFUSED));
        assert_eq!(share.versions(), BTreeMap::from([(t.clone(), 7), (u.clone(), 3)]));
        // And a table that was told and is not read is said.
        assert!(share.terms().contains(&format!("{w}@1 not read")) && !share.terms().contains(&v), "{}", share.terms());
        // Told no versions, a part reads what its reader holds and says it.
        let share = Share::new(1, 2, when(), BTreeMap::new()).unwrap();
        assert!(share.table("s3://bucket/v", 4, listed(&none)).is_ok());
        assert_eq!(share.versions(), BTreeMap::from([(v, 4)]));
        // The name a table has among readers is the same on every reader, of every build.
        assert_eq!(t, "aa1103a2c16504b0");
    }

    /// Record `row`'s time, as [`records`] makes it.
    fn time(row: usize) -> i64 {
        1_700_000_000_000_000_000 + row as i64 * 1_000_000_000
    }

    /// The rows of the table the tests of the parts read.
    const ROWS: usize = 2_300;

    /// A reader of `logs`, 2,300 log records in five files of 300 to 700
    /// rows in row groups of 97, made under `dir`, that has read the
    /// table's list of files. The table is one whose indexes hold the values
    /// of its columns and list its rows by the minute, as its files' do.
    async fn reader(dir: &std::path::Path) -> Engine {
        reader_of(dir, 4).await
    }

    /// The same, by a reader whose plans are of `streams` streams.
    async fn reader_of(dir: &std::path::Path, streams: usize) -> Engine {
        made(dir).await;
        opened(dir, of_streams(streams)).await
    }

    /// The table `logs`, made under `dir`.
    async fn made(dir: &std::path::Path) {
        let _ = std::fs::remove_dir_all(dir);
        let logs = format!("file://{}", dir.join("logs").display());
        let store = Store::open(&logs.parse::<SinkSpec>().unwrap(), "us-west-2").unwrap().unwrap();
        let index: IndexSet = "time-buckets,group-counts,seg3,positions,fields,minutes".parse().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions { positions: true, fields: true, minutes: true, index: Some(index), ..TableOptions::default() }).await.unwrap();
        let mut first = 0;
        // Not in the order of their names, nor in the order of their times.
        for (name, rows) in [("c", 500), ("a", 300), ("e", 700), ("b", 400), ("d", 400)] {
            put_as(&store, &mut table, name, &records(first, rows, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
            first += rows;
        }
        assert_eq!(first, ROWS);
    }

    /// The settings of a reader whose plans are of `streams` streams. With
    /// one, its scans read in one stream too.
    fn of_streams(streams: usize) -> Options {
        let scan_partitions = if streams == 1 { 1 } else { Options::default().scan_partitions };
        Options { target_partitions: streams, scan_partitions, ..Options::default() }
    }

    /// A reader, set so, of the table made under `dir`, that has read the
    /// table's list of files.
    async fn opened(dir: &std::path::Path, options: Options) -> Engine {
        let logs = format!("file://{}", dir.join("logs").display());
        let engine = Engine::with_catalog(&[("logs".to_string(), logs)], &options, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        engine
    }

    /// The grains the tests deal the table by: as a reader does, where every
    /// file of the tests is one part's whole, and with every file large and
    /// every row a stretch, so that a file's row groups are dealt among the
    /// parts: the row group that begins at row `at` of the file at rank `r`
    /// is of part `(r + at) mod n`, and a row group is 97 rows.
    const GRAINS: [(u64, u64); 2] = [(WHOLE_BELOW, STRETCH), (1, 1)];

    /// Every part of `of`, at a grain.
    fn parts(of: usize, (whole_below, stretch): (u64, u64)) -> Vec<Arc<Share>> {
        (0..of).map(|at| Share::with_grain(at, of, when(), BTreeMap::new(), whole_below, stretch).unwrap()).collect()
    }

    /// The question `sql`, as a reader takes one.
    async fn asked(engine: &Engine, sql: &str) -> DataFrame {
        engine.load_named(sql).await.unwrap();
        engine.asked(sql, None).await.unwrap_or_else(|err| panic!("{sql}: {err}"))
    }

    /// The question asked as `frame` and its plan, made of `share` where
    /// one is given. The parts of a question are planned of one asking of
    /// it, so that they are of one question, asked at one time.
    async fn planned_of(frame: &DataFrame, share: Option<&Arc<Share>>) -> Result<(LogicalPlan, Arc<dyn ExecutionPlan>)> {
        let (state, question) = frame.clone().into_parts();
        let state = match share {
            Some(share) => share.told_to(state),
            None => state,
        };
        let plan = state.create_physical_plan(&question).await?;
        Ok((question, plan))
    }

    /// The question `sql` and its plan, made of `share` where one is given.
    async fn planned(engine: &Engine, sql: &str, share: Option<&Arc<Share>>) -> (LogicalPlan, Arc<dyn ExecutionPlan>) {
        planned_of(&asked(engine, sql).await, share).await.unwrap_or_else(|err| panic!("{sql}: {err}"))
    }

    /// The rows `plan` gives, each as a line of text, in the order given.
    async fn given(engine: &Engine, plan: Arc<dyn ExecutionPlan>) -> Vec<String> {
        let batches = datafusion::physical_plan::collect(plan, engine.ctx.task_ctx()).await.unwrap();
        lines(&batches)
    }

    /// The rows of `batches`, each as a line of text. A decimal is said to
    /// nine digits: a sum of decimals comes out by the order its rows came in.
    fn lines(batches: &[RecordBatch]) -> Vec<String> {
        let mut lines = Vec::new();
        for batch in batches {
            let options = FormatOptions::default().with_null("null");
            let columns: Vec<ArrayFormatter<'_>> = batch.columns().iter().map(|column| ArrayFormatter::try_new(column.as_ref(), &options).unwrap()).collect();
            let decimals: Vec<Option<&Float64Array>> = batch.columns().iter().map(|column| column.as_any().downcast_ref::<Float64Array>()).collect();
            for row in 0..batch.num_rows() {
                let mut line = String::new();
                for (at, column) in columns.iter().enumerate() {
                    if at > 0 {
                        line.push_str(" | ");
                    }
                    match decimals[at].filter(|decimals| decimals.is_valid(row)) {
                        Some(decimals) => write!(line, "{:.8e}", decimals.value(row)).unwrap(),
                        None => write!(line, "{}", column.value(row)).unwrap(),
                    }
                }
                lines.push(line);
            }
        }
        lines
    }

    fn sorted(mut lines: Vec<String>) -> Vec<String> {
        lines.sort();
        lines
    }

    /// What the reader's table has been asked and read since it was made.
    fn work(engine: &Engine) -> (u64, u64) {
        let table = &engine.tables()[0].1;
        (table.work.files_asked.load(Relaxed), table.work.files_to_read.load(Relaxed))
    }

    /// The questions whose rows are the table's rows, or some of them: a
    /// scan to its end, of a range of time that cuts through files, of rows
    /// an index chose, and of both.
    fn scans() -> Vec<String> {
        let between = format!("timestamp_ns >= {} and timestamp_ns < {}", time(250), time(1_650));
        vec![
            "select body from logs".to_string(),
            "select body, service_name, timestamp_ns from logs".to_string(),
            format!("select body from logs where {between}"),
            "select body from logs where word_terms(body, 'answered')".to_string(),
            "select body from logs where service_name = 'svc-1'".to_string(),
            format!("select body from logs where service_name = 'svc-2' and {between}"),
            "select body from logs where body like '%00012%'".to_string(),
        ]
    }

    #[tokio::test]
    async fn the_parts_of_a_scan_are_the_tables_rows_each_once() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-scan-{}", std::process::id()));
        let engine = reader(&dir).await;
        for sql in scans() {
            let (_, whole) = planned(&engine, &sql, None).await;
            let whole = sorted(given(&engine, whole).await);
            assert!(!whole.is_empty(), "{sql}");
            for grain in GRAINS {
                for of in [1usize, 2, 3, 7] {
                    let mut together = Vec::new();
                    let mut held = 0;
                    for share in parts(of, grain) {
                        let (_, plan) = planned(&engine, &sql, Some(&share)).await;
                        let rows = given(&engine, plan).await;
                        held += usize::from(!rows.is_empty());
                        together.extend(rows);
                    }
                    // None twice, none left out: the rows are no two alike.
                    assert_eq!(sorted(together), whole, "{sql}, {of} parts at {grain:?}");
                    // And with the files dealt by row groups, more parts hold rows than there are files.
                    if grain.0 == 1 && of == 7 && whole.len() == ROWS {
                        assert_eq!(held, 7, "{sql}");
                    }
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_parts_of_a_count_add_up_to_the_count() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-count-{}", std::process::id()));
        let engine = reader(&dir).await;
        let between = format!("timestamp_ns >= {} and timestamp_ns < {}", time(250), time(1_650));
        // A count from the list of files, from the indexes, and of a range of time that cuts through files.
        for (filter, rows) in [("true".to_string(), ROWS as i64), ("word_terms(body, 'answered')".to_string(), ROWS as i64), ("service_name = 'svc-1'".to_string(), 767), (between, 1_400)] {
            let sql = format!("select count(*) from logs where {filter}");
            let (_, whole) = planned(&engine, &sql, None).await;
            assert_eq!(given(&engine, whole).await, [rows.to_string()], "{sql}");
            for grain in GRAINS {
                for of in [1usize, 2, 3, 7] {
                    let mut counted = 0i64;
                    for share in parts(of, grain) {
                        // A part is never said to be so many rows exactly, so the count is run and not put in the plan.
                        let (_, plan) = planned(&engine, &sql, Some(&share)).await;
                        let said = given(&engine, plan).await;
                        assert_eq!(said.len(), 1, "{sql}");
                        counted += said[0].parse::<i64>().unwrap();
                    }
                    assert_eq!(counted, rows, "{sql}, {of} parts at {grain:?}");
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The nodes of `plan` that have nothing under them.
    fn leaves(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
        let under = plan.children();
        match under.is_empty() {
            true => vec![plan.clone()],
            false => under.into_iter().flat_map(leaves).collect(),
        }
    }

    #[tokio::test]
    async fn a_part_never_says_how_many_rows_it_is_exactly() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-exact-{}", std::process::id()));
        let engine = reader(&dir).await;
        let rows = |plan: &Arc<dyn ExecutionPlan>| StatisticsContext::new().compute_arc(plan, &StatisticsArgs::new()).unwrap().num_rows;
        // Every row of the table is so many exactly, from the list of its files.
        let (_, whole) = planned(&engine, "select body from logs", None).await;
        assert_eq!(rows(&whole), Precision::Exact(ROWS));
        // Of a part, nothing is: not of one that reads rows, and not of one with nothing to read, as two of
        // seven parts of five files are.
        for sql in ["select body from logs", "select body from logs where word_terms(body, 'answered')", "select body from logs where service_name = 'svc-1'"] {
            for (at, share) in parts(7, GRAINS[0]).iter().enumerate() {
                let (_, plan) = planned(&engine, sql, Some(share)).await;
                for leaf in leaves(&plan) {
                    assert!(!matches!(rows(&leaf), Precision::Exact(_)), "{sql}, part {at} of 7: {:?}\n{}", rows(&leaf), words(&plan));
                }
                assert_eq!(given(&engine, plan).await.is_empty(), at >= 5, "{sql}, part {at} of 7");
            }
        }
        // What one reader answers from what the files say of themselves (how many rows, the least and the
        // most of a column) is a number in its plan, and no step of the plan counts. A count said exactly
        // by a part would be put in the part's plan so, in the place of the steps the parts of a question
        // are put together at: a part's plan keeps the steps, and what it reads says nothing exactly.
        for sql in ["select count(*) from logs", "select count(*) as n, min(timestamp_ns) as oldest, max(timestamp_ns) as newest from logs"] {
            let (_, whole) = planned(&engine, sql, None).await;
            assert!(!words(&whole).contains("AggregateExec"), "{sql}:\n{}", words(&whole));
            for grain in GRAINS {
                for (at, share) in [1usize, 2, 7].into_iter().flat_map(|of| parts(of, grain)).enumerate() {
                    let (_, plan) = planned(&engine, sql, Some(&share)).await;
                    assert!(words(&plan).contains("AggregateExec"), "{sql}, part {at} at {grain:?}:\n{}", words(&plan));
                    for leaf in leaves(&plan) {
                        assert!(!matches!(rows(&leaf), Precision::Exact(_)), "{sql}, part {at} at {grain:?}: {:?}\n{}", rows(&leaf), words(&plan));
                    }
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_parts_of_the_counts_by_value_add_up_to_the_counts() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-values-{}", std::process::id()));
        let engine = reader(&dir).await;
        let between = format!("timestamp_ns >= {} and timestamp_ns < {}", time(250), time(1_650));
        let questions = [
            "select service_name, count(*) from logs group by service_name".to_string(),
            "select service_name, severity_text, count(*) from logs where word_terms(body, 'answered') group by service_name, severity_text".to_string(),
            format!("select service_name, count(*) from logs where {between} group by service_name"),
            "select date_trunc('minute', timestamp), count(*) from logs group by date_trunc('minute', timestamp)".to_string(),
        ];
        for sql in questions {
            let (_, whole) = planned(&engine, &sql, None).await;
            assert!(words(&whole).contains("CountsExec"), "{sql}:\n{}", words(&whole));
            let whole = sorted(given(&engine, whole).await);
            for grain in GRAINS {
                for of in [1usize, 2, 3, 7] {
                    let mut counts: BTreeMap<String, i64> = BTreeMap::new();
                    for share in parts(of, grain) {
                        let (_, plan) = planned(&engine, &sql, Some(&share)).await;
                        for line in given(&engine, plan).await {
                            let (values, rows) = line.rsplit_once(" | ").unwrap();
                            *counts.entry(values.to_string()).or_default() += rows.parse::<i64>().unwrap();
                        }
                    }
                    let together: Vec<String> = counts.into_iter().map(|(values, rows)| format!("{values} | {rows}")).collect();
                    assert_eq!(sorted(together), whole, "{sql}, {of} parts at {grain:?}");
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn words(plan: &Arc<dyn ExecutionPlan>) -> String {
        datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string()
    }

    #[tokio::test]
    async fn the_indexes_are_asked_of_the_parts_files_only() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-asked-{}", std::process::id()));
        let engine = reader(&dir).await;
        // Every file is asked by one reader, and by the parts together no more: a file is one part's whole.
        for sql in ["select body from logs where word_terms(body, 'answered')", "select count(*) from logs where service_name = 'svc-1'", "select service_name, count(*) from logs where word_terms(body, 'answered') group by service_name"] {
            let before = work(&engine);
            planned(&engine, sql, None).await;
            let alone = work(&engine).0 - before.0;
            assert_eq!(alone, 5, "{sql}");
            for of in [2usize, 3, 7] {
                let mut asked = Vec::new();
                for share in parts(of, GRAINS[0]) {
                    let before = work(&engine);
                    planned(&engine, sql, Some(&share)).await;
                    asked.push(work(&engine).0 - before.0);
                }
                assert_eq!(asked.iter().sum::<u64>(), alone, "{sql}, {of} parts: {asked:?}");
                assert!(*asked.iter().max().unwrap() <= alone.div_ceil(of as u64), "{sql}, {of} parts: {asked:?}");
            }
        }
        // Dealt by row groups, a part asks the files a row group of its own may be in, and reads those.
        let sql = "select body from logs where word_terms(body, 'answered')";
        for share in parts(7, GRAINS[1]) {
            let before = work(&engine);
            planned(&engine, sql, Some(&share)).await;
            let after = work(&engine);
            assert!((1..=5).contains(&(after.0 - before.0)) && after.1 - before.1 <= after.0 - before.0, "{sql}: {before:?} to {after:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_says_the_version_it_read_and_is_refused_at_a_version_that_is_not_there() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-version-{}", std::process::id()));
        let engine = reader(&dir).await;
        let version = engine.tables()[0].1.snapshot().unwrap().0;
        for sql in ["select body from logs", "select count(*) from logs", "select service_name, count(*) from logs group by service_name"] {
            let frame = asked(&engine, sql).await;
            let plan = |told: BTreeMap<String, u64>| {
                let share = Share::new(0, 2, when(), told).unwrap();
                let frame = &frame;
                async move {
                    let planned = planned_of(frame, Some(&share)).await;
                    (planned.map(|_| ()).map_err(|err| err.to_string()), share.versions(), share.terms())
                }
            };
            // Told no version, a part says the one it read, by the table's name among readers.
            let (planned, read, _) = plan(BTreeMap::new()).await;
            assert!(planned.is_ok(), "{sql}: {planned:?}");
            let table = read.keys().next().cloned().unwrap_or_else(|| panic!("{sql}: a part that read no table"));
            assert_eq!(read, BTreeMap::from([(table.clone(), version)]), "{sql}");
            let (planned, again, _) = plan(read.clone()).await;
            assert!(planned.is_ok() && again == read, "{sql}: {planned:?}, {again:?}");
            // Told a version the table has not come to, it is refused, and says which the reader holds.
            let (planned, read, _) = plan(BTreeMap::from([(table.clone(), version + 1)])).await;
            assert!(planned.as_ref().is_err_and(|said| said.contains(REFUSED) && said.contains(&format!("holds at version {version}")) && said.contains(&format!("the store has no version {}", version + 1))), "{sql}: {planned:?}");
            assert!(read.is_empty(), "{sql}: {read:?}");
            // Told the version of another table and not of this one, it is refused, and has read nothing:
            // the table is one the reader that asked does not read, or names otherwise. The table it
            // was told and did not read is said.
            let other = named("s3://x");
            let (planned, read, terms) = plan(BTreeMap::from([(other.clone(), 1)])).await;
            assert!(planned.as_ref().is_err_and(|said| said.contains(REFUSED)) && read.is_empty(), "{sql}: {planned:?}, {read:?}");
            assert!(terms.contains(&format!("{other}@1 not read")), "{sql}: {terms}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The table `logs` under `dir` at three of its versions, and a reader
    /// opened at each, which answers from that version from then on (nothing
    /// makes it look for a later one unless a test does): with the files c,
    /// a and e, 1,500 rows; with b and d as well, 2,300 rows; and without c,
    /// which a commit took out of the table, 1,800 rows. With them the
    /// table's handle and its store.
    async fn at_three_versions(dir: &std::path::Path) -> ([Engine; 3], Table, Store) {
        let _ = std::fs::remove_dir_all(dir);
        let logs = format!("file://{}", dir.join("logs").display());
        let store = Store::open(&logs.parse::<SinkSpec>().unwrap(), "us-west-2").unwrap().unwrap();
        let index: IndexSet = "time-buckets,group-counts,seg3,positions,fields,minutes".parse().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions { positions: true, fields: true, minutes: true, index: Some(index), ..TableOptions::default() }).await.unwrap();
        let how = ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() };
        let mut first = 0;
        for (name, rows) in [("c", 500), ("a", 300), ("e", 700)] {
            put_as(&store, &mut table, name, &records(first, rows, "prompt"), Shape::Otel, true, &how).await;
            first += rows;
        }
        let early = opened(dir, of_streams(4)).await;
        for (name, rows) in [("b", 400), ("d", 400)] {
            put_as(&store, &mut table, name, &records(first, rows, "prompt"), Shape::Otel, true, &how).await;
            first += rows;
        }
        let middle = opened(dir, of_streams(4)).await;
        let listed = table.list_files().await.unwrap();
        let of_c = listed.iter().position(|files| files.iter().any(|file| file.path.ends_with("/c.parquet"))).unwrap();
        let dropped: Vec<(ManifestRef, Vec<LiveFile>)> = vec![(table.manifests()[of_c].clone(), listed[of_c].as_ref().clone())];
        table.drop_files(&dropped).await.unwrap();
        let late = opened(dir, of_streams(4)).await;
        ([early, middle, late], table, store)
    }

    /// The rows each of the three versions holds.
    const AT_THREE: [usize; 3] = [1_500, 2_300, 1_800];

    /// The version a reader answers its own questions from.
    fn held(engine: &Engine) -> u64 {
        engine.tables()[0].1.snapshot().unwrap().0
    }

    /// The name of the tests' table among readers, as a part read it.
    async fn name_of(engine: &Engine) -> String {
        let share = Share::new(0, 1, when(), BTreeMap::new()).unwrap();
        planned(engine, "select body from logs", Some(&share)).await;
        share.versions().into_keys().next().unwrap()
    }

    /// The answer to `sql` by `of` parts planned by `engine`, each told to
    /// read `table` at `version`, put together: its rows as lines, in
    /// their order. With the shares the parts were planned of.
    async fn in_parts_at(engine: &Engine, sql: &str, of: usize, table: &str, version: u64) -> Result<(Vec<String>, Vec<Arc<Share>>)> {
        let frame = asked(engine, sql).await;
        let shares: Vec<Arc<Share>> = (0..of).map(|at| Share::new(at, of, when(), BTreeMap::from([(table.to_string(), version)])).unwrap()).collect();
        let (_, _, plan) = in_parts(&frame, &shares, false).await?.unwrap_or_else(|| panic!("{sql}: no place to cut"));
        let batches = datafusion::physical_plan::collect(plan, engine.ctx.task_ctx()).await?;
        Ok((sorted(lines(&batches)), shares))
    }

    #[tokio::test]
    async fn a_part_is_planned_at_the_version_it_is_told_whichever_its_reader_holds() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-told-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        assert!(versions[0] < versions[1] && versions[1] < versions[2], "{versions:?}");
        let table = name_of(&readers[0]).await;
        let mut questions = scans();
        questions.extend(["select count(*) from logs", "select service_name, count(*) from logs group by service_name", "select count(*) from logs where word_terms(body, 'answered')", "select date_trunc('minute', timestamp) as minute, count(*) from logs group by 1"].map(String::from));
        // What the reader of each version answers, whole.
        let mut whole = Vec::new();
        for reader in &readers {
            let mut answers = Vec::new();
            for sql in &questions {
                answers.push(sorted(given(reader, planned(reader, sql, None).await.1).await));
            }
            whole.push(answers);
        }
        // Each question by itself tells the three versions apart by its rows, so that the parts'
        // answer to it below says which version they were planned at: but for the one whose rows
        // are all in files the earliest version and the one after it both have.
        let mut alike = Vec::new();
        for (at, sql) in questions.iter().enumerate() {
            for (one, other) in [(0, 1), (1, 2), (0, 2)] {
                if whole[one][at] == whole[other][at] {
                    alike.push((sql.as_str(), one, other));
                }
            }
        }
        assert_eq!(alike, [("select body from logs where body like '%00012%'", 0, 1)]);
        for (asked, reader) in readers.iter().enumerate() {
            let logs = reader.tables()[0].1.clone();
            for (told, version) in versions.iter().enumerate() {
                for (sql, whole) in questions.iter().zip(&whole[told]) {
                    for of in [1, 2, 3] {
                        // The parts are of the version told: together they answer as its own reader does,
                        // whether the reader that plans them holds an earlier version or a later one.
                        let (parts, shares) = in_parts_at(reader, sql, of, &table, *version).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
                        assert_eq!(&parts, whole, "{sql}: {of} parts at version {version}, planned by the reader of version {}", versions[asked]);
                        // And each says that version, in what it read and in its terms.
                        for share in &shares {
                            assert_eq!(share.versions(), BTreeMap::from([(table.clone(), *version)]), "{sql}");
                            assert!(share.terms().contains(&format!("{table}@{version} of ")), "{sql}: {}", share.terms());
                        }
                    }
                }
            }
            // The reader answers its own questions from the version it held before, and keeps the two
            // others beside it.
            assert_eq!(held(reader), versions[asked]);
            assert_eq!(given(reader, planned(reader, "select count(*) from logs", None).await.1).await, [AT_THREE[asked].to_string()]);
            let others: Vec<u64> = versions.iter().copied().filter(|version| *version != versions[asked]).collect();
            assert_eq!(logs.told_versions(), others);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_told_a_version_the_store_no_longer_has_is_refused() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-gone-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let (early, late) = (&readers[0], &readers[2]);
        let name = name_of(late).await;
        // The table's upkeep takes out every version another has taken the place of: the snapshots
        // leave the metadata in a commit that adds nothing, and then the versions leave the store.
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
        table.expire(now + 1).await.unwrap().unwrap();
        let newest = table.version();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut report = siglake::upkeep::Report::default();
        siglake::upkeep::retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
        assert_eq!(siglake::iceberg::versions(&store).await.unwrap(), [newest]);
        let logs = late.tables()[0].1.clone();
        for sql in ["select body from logs", "select count(*) from logs", "select service_name, count(*) from logs group by service_name"] {
            // A version that was, and one that never was: the part is refused, in words that say the
            // version, and is not planned of the newest version's rows or of none.
            for gone in [versions[0], versions[1], newest + 5] {
                let refused = in_parts_at(late, sql, 2, &name, gone).await.unwrap_err().to_string();
                assert!(refused.contains(REFUSED) && refused.contains(&format!("the store has no version {gone}")), "{sql}: {refused}");
            }
            // Nothing is kept of a version that was refused.
            assert!(logs.told_versions().iter().all(|kept| *kept == newest), "{sql}: {:?}", logs.told_versions());
            // The newest version, which neither reader holds, is read by both: by the one whose own
            // version has left the store as well.
            for reader in [early, late] {
                let (parts, _) = in_parts_at(reader, sql, 2, &name, newest).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
                let whole = sorted(given(late, planned(late, sql, None).await.1).await);
                assert_eq!(parts, whole, "{sql}");
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_at_a_version_whose_files_are_leaving_fails_and_is_never_short_of_rows() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-leaving-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let (middle, late) = (&readers[1], &readers[2]);
        let name = name_of(late).await;
        let mut questions = scans();
        questions.extend(["select count(*) from logs", "select service_name, count(*) from logs group by service_name", "select count(*) from logs where word_terms(body, 'answered')"].map(String::from));
        // What the version's own reader answers, while its files are all there.
        let mut whole = Vec::new();
        for sql in &questions {
            whole.push(sorted(given(middle, planned(middle, sql, None).await.1).await));
        }
        // A version leaves the store its files first and its list last. Between the two its list is
        // there and a file it names is not: here the file the latest version no longer has, and its
        // index. The reader of the latest version has read neither.
        for gone in ["data/c.parquet", "index/c.puffin"] {
            std::fs::remove_file(dir.join("logs").join(gone)).unwrap();
        }
        let mut failed = Vec::new();
        for (sql, whole) in questions.iter().zip(&whole) {
            for of in [1, 2, 3] {
                // Parts at that version come to the store's word that a file is gone, which is a
                // failure and no refusal; or, where what is asked needs nothing of that file but what
                // the list says of it, to the answer of the version whole. Never to fewer rows.
                match in_parts_at(late, sql, of, &name, versions[1]).await {
                    Err(said) => {
                        assert!(!said.to_string().contains(REFUSED), "{sql}: {said}");
                        failed.push((sql.as_str(), of));
                    }
                    Ok((parts, _)) => assert_eq!(&parts, whole, "{sql}: {of} parts of a version whose file is gone"),
                }
            }
        }
        // Every question that reads the table's rows to their end is among those that failed.
        for of in [1, 2, 3] {
            assert!(failed.contains(&("select body from logs", of)) && failed.contains(&("select body, service_name, timestamp_ns from logs", of)), "{failed:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_at_a_version_whose_indexes_say_other_things_than_the_readers_own_is_refused() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-indexes-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let (middle, late) = (&readers[1], &readers[2]);
        let name = name_of(late).await;
        // The earliest version without its list of files is read from its metadata and its manifests.
        let metadata = dir.join("logs/metadata");
        std::fs::remove_file(metadata.join(format!("v{}.files.json.zst", versions[0]))).unwrap();
        let (parts, _) = in_parts_at(middle, "select count(*) from logs", 2, &name, versions[0]).await.unwrap();
        assert_eq!(parts, [AT_THREE[0].to_string()]);
        // Had the table's indexes not listed where words stand at that version: what this reader's
        // rules decide of a question, they decide from the version it holds, whose indexes do.
        let at = metadata.join(format!("v{}.metadata.json", versions[0]));
        let mut said: serde_json::Value = serde_json::from_slice(&std::fs::read(&at).unwrap()).unwrap();
        assert_eq!(said["properties"]["siglake.index.positions"], "true");
        said["properties"].as_object_mut().unwrap().remove("siglake.index.positions");
        std::fs::write(&at, serde_json::to_vec(&said).unwrap()).unwrap();
        let mut read = Vec::new();
        for sql in ["select body from logs", "select count(*) from logs", "select count(*) from logs where word_phrase(body, 'call 000012')"] {
            let before = late.reads.snapshot().0;
            let refused = in_parts_at(late, sql, 2, &name, versions[0]).await.unwrap_err().to_string();
            assert!(refused.contains(REFUSED) && refused.contains("indexes say other things"), "{sql}: {refused}");
            read.push(late.reads.snapshot().0 - before);
        }
        // The version was read once, for the first of them: it is kept, and given to no part.
        assert_eq!(late.tables()[0].1.told_versions(), [versions[0]]);
        assert!(read[0] >= 1 && read[1..] == [0, 0], "{read:?}");
        // The version between the two says what the reader's own does, and is planned at.
        assert_eq!(in_parts_at(late, "select count(*) from logs", 2, &name, versions[1]).await.unwrap().0, [AT_THREE[1].to_string()]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_files_of_a_version_are_ranked_once_for_the_parts_planned_at_it_and_never_for_a_whole_question() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-ranked-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let late = &readers[2];
        let (name, logs) = (name_of(&readers[0]).await, late.tables()[0].1.clone());
        // Questions that are not parts rank no version's files and read no version but the reader's own.
        for sql in scans().iter().map(String::as_str).chain(["select count(*) from logs", "select service_name, count(*) from logs group by service_name"]) {
            late.run(sql).await.unwrap();
        }
        assert!(logs.ranked_versions().is_empty() && logs.told_versions().is_empty());
        let share = |part: usize, told: Option<u64>| Share::new(part, 2, when(), told.map(|version| (name.clone(), version)).into_iter().collect()).unwrap();
        // Two parts, of shares of their own as the parts of two questions are, at the version the
        // reader holds: told from one ranking of its files.
        let (first, second) = (logs.part_of(&share(0, None)).await.unwrap(), logs.part_of(&share(1, None)).await.unwrap());
        assert!(first.ranked_as(&second));
        assert_eq!(logs.ranked_versions(), [versions[2]]);
        // And at a version told: from one ranking of that version's files, which is not the other's.
        let (third, fourth) = (logs.part_of(&share(0, Some(versions[0]))).await.unwrap(), logs.part_of(&share(1, Some(versions[0]))).await.unwrap());
        assert!(third.ranked_as(&fourth) && !third.ranked_as(&first));
        assert_eq!((logs.ranked_versions(), logs.told_versions()), (vec![versions[0], versions[2]], vec![versions[0]]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A store for the tests of versions read for parts of questions: the
    /// reads of the objects whose names end as a test says are held until
    /// it lets them go, and counted, and fail where it says.
    #[derive(Debug)]
    struct Holding {
        inner: Arc<dyn object_store::ObjectStore>,
        held: Mutex<Vec<(String, Arc<tokio::sync::Semaphore>)>>,
        asked: Mutex<Vec<String>>,
        fails: Mutex<Vec<(String, Fails)>>,
    }

    /// How a read fails: the store says it is away; or the read ends with
    /// nothing said, as one does whose task has come to its end.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Fails {
        Away,
        Ends,
    }

    impl Holding {
        /// `logs` read through a store of this kind, which has read its
        /// table's newest version, and that store.
        async fn of(logs: &LogsTable) -> (LogsTable, Arc<Holding>) {
            let mut holding = None;
            let through = logs.through(|inner| {
                let store = Arc::new(Holding { inner, held: Mutex::default(), asked: Mutex::default(), fails: Mutex::default() });
                holding = Some(store.clone());
                store
            });
            through.load().await.unwrap();
            (through, holding.expect("a store"))
        }

        /// Holds every read of an object whose name ends with `end`, from
        /// now until it is let go.
        fn hold(&self, end: &str) {
            self.held.lock().unwrap().push((end.to_string(), Arc::new(tokio::sync::Semaphore::new(0))));
        }

        fn let_go(&self, end: &str) {
            self.held.lock().unwrap().retain(|(held, gate)| {
                if held == end {
                    gate.close();
                }
                held != end
            });
        }

        /// Reads of objects whose names end with `end` fail so from now
        /// on, or with `None` no longer.
        fn fail(&self, end: &str, how: Option<Fails>) {
            let mut fails = self.fails.lock().unwrap();
            fails.retain(|(of, _)| of != end);
            fails.extend(how.map(|how| (end.to_string(), how)));
        }

        /// How many reads were asked of objects whose names end with `end`.
        fn asked(&self, end: &str) -> usize {
            self.asked.lock().unwrap().iter().filter(|name| name.ends_with(end)).count()
        }
    }

    impl fmt::Display for Holding {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "holding({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for Holding {
        async fn put_opts(&self, location: &Path, payload: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(&self, location: &Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &Path, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            let name = location.to_string();
            self.asked.lock().unwrap().push(name.clone());
            let gate = self.held.lock().unwrap().iter().find(|(end, _)| name.ends_with(end)).map(|(_, gate)| gate.clone());
            if let Some(gate) = gate {
                // Let go of by being closed.
                let _ = gate.acquire().await;
            }
            let fails = self.fails.lock().unwrap().iter().find(|(end, _)| name.ends_with(end)).map(|(_, how)| *how);
            match fails {
                Some(Fails::Away) => Err(object_store::Error::Generic { store: "test", source: "the store is away".into() }),
                Some(Fails::Ends) => panic!("a read that ends with nothing said"),
                None => self.inner.get_opts(location, options).await,
            }
        }

        fn delete_stream(&self, locations: futures::stream::BoxStream<'static, object_store::Result<Path>>) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: object_store::CopyOptions) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// The end of the name of the list of files of version `version`.
    fn list_of(version: u64) -> String {
        format!("/v{version}.files.json.zst")
    }

    /// Waits until `met` holds, for what is nobody's to wait for: a read
    /// that goes on by itself.
    async fn until(what: &str, met: impl Fn() -> bool) {
        let started = Instant::now();
        while !met() {
            assert!(started.elapsed() < Duration::from_secs(30), "waited for {what}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Three parts planned at once by `logs`, whose store holds the object
    /// named `list` back until each of the three has been planned as far
    /// as it goes without it: what each came to, a failure in its words.
    /// While they wait the store was asked for `list` once.
    async fn three_at_once(logs: &LogsTable, store: &Holding, list: &str, shares: &[Arc<Share>]) -> Vec<std::result::Result<(), String>> {
        store.hold(list);
        let asked = store.asked(list);
        let (first, second, third) = (logs.part_of(&shares[0]), logs.part_of(&shares[1]), logs.part_of(&shares[2]));
        tokio::pin!(first, second, third);
        assert!(futures::poll!(&mut first).is_pending() && futures::poll!(&mut second).is_pending() && futures::poll!(&mut third).is_pending());
        until("the version's list to be asked for", || store.asked(list) > asked).await;
        // Whatever else was begun for these parts has had its turn by now.
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert!(futures::poll!(&mut first).is_pending() && futures::poll!(&mut second).is_pending() && futures::poll!(&mut third).is_pending());
        assert_eq!(store.asked(list) - asked, 1, "three parts at one version asked for its list more than once");
        store.let_go(list);
        let (first, second, third) = tokio::join!(first, second, third);
        [first, second, third].into_iter().map(|part| part.map(|_| ()).map_err(|err| err.to_string())).collect()
    }

    #[tokio::test]
    async fn parts_told_one_version_at_once_read_its_list_of_files_once() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-once-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let (middle, late) = (&readers[1], &readers[2]);
        let name = name_of(&readers[0]).await;
        let share = |part: usize| Share::new(part, 3, when(), BTreeMap::from([(name.clone(), versions[0])])).unwrap();
        let requests = |engine: &Engine| engine.reads.snapshot().0;
        // One part alone, by one reader: what reading the version's list takes.
        let before = requests(middle);
        middle.tables()[0].1.part_of(&share(0)).await.unwrap();
        let alone = requests(middle) - before;
        assert!(alone >= 1);
        // Three at once, by another, whose store holds the list back until each of the three has
        // come to wait for it: no more than that, by one read.
        let (logs, store) = Holding::of(&late.tables()[0].1).await;
        let (list, at_once) = (list_of(versions[0]), requests(late));
        let came = three_at_once(&logs, &store, &list, &[share(0), share(1), share(2)]).await;
        assert!(came.iter().all(|part| part.is_ok()), "{came:?}");
        assert_eq!((store.asked(&list), requests(late) - at_once), (1, alone));
        // And those that follow read nothing.
        let before = requests(late);
        logs.part_of(&share(1)).await.unwrap();
        assert_eq!((store.asked(&list), requests(late) - before), (1, 0));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_does_not_wait_for_the_read_of_a_version_it_was_not_told() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-others-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let name = name_of(&readers[0]).await;
        let share = |version: u64| Share::new(0, 1, when(), BTreeMap::from([(name.clone(), version)])).unwrap();
        let (logs, store) = Holding::of(&readers[2].tables()[0].1).await;
        // A part told the earliest version waits for that version's list, which the store holds back.
        let (list, slow) = (list_of(versions[0]), share(versions[0]));
        store.hold(&list);
        let waiting = logs.part_of(&slow);
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        until("the version's list to be asked for", || store.asked(&list) == 1).await;
        // Meanwhile a part told the version after it is planned, of that version, and one at the
        // version the reader holds: neither waits for a list that is not its own.
        for version in [versions[1], versions[2]] {
            let other = share(version);
            let planned = tokio::time::timeout(Duration::from_secs(20), logs.part_of(&other)).await;
            assert!(planned.expect("a part waited for the read of a version it was not told").is_ok());
            assert_eq!(other.versions(), BTreeMap::from([(name.clone(), version)]));
        }
        assert_eq!(logs.told_versions(), [versions[1]]);
        assert!(futures::poll!(&mut waiting).is_pending());
        store.let_go(&list);
        waiting.await.unwrap();
        assert_eq!((slow.versions(), logs.told_versions()), (BTreeMap::from([(name.clone(), versions[0])]), vec![versions[0], versions[1]]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_read_of_a_version_goes_on_when_the_part_that_began_it_is_let_go_of() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-let-go-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let (name, late) = (name_of(&readers[0]).await, &readers[2]);
        let share = |part: usize| Share::new(part, 2, when(), BTreeMap::from([(name.clone(), versions[0])])).unwrap();
        let (logs, store) = Holding::of(&late.tables()[0].1).await;
        let list = list_of(versions[0]);
        store.hold(&list);
        {
            let begun = share(0);
            let part = logs.part_of(&begun);
            tokio::pin!(part);
            assert!(futures::poll!(&mut part).is_pending());
            until("the version's list to be asked for", || store.asked(&list) == 1).await;
        }
        // The part is let go of while the store still holds the list: no part waits for it now.
        // The store answers, and what was read is kept for the part that comes next.
        assert!(logs.told_versions().is_empty());
        store.let_go(&list);
        until("the version to be kept", || logs.told_versions() == [versions[0]]).await;
        let before = late.reads.snapshot().0;
        logs.part_of(&share(1)).await.unwrap();
        assert_eq!((store.asked(&list), late.reads.snapshot().0 - before), (1, 0));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn what_the_read_of_a_version_comes_to_is_the_answer_of_every_part_that_waited_for_it() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-waited-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let name = name_of(&readers[0]).await;
        let three = |version: u64| -> Vec<Arc<Share>> { (0..3).map(|part| Share::new(part, 3, when(), BTreeMap::from([(name.clone(), version)])).unwrap()).collect() };
        let (logs, store) = Holding::of(&readers[2].tables()[0].1).await;
        // The store is away for the version's list. Each of the three parts that waited for the
        // one read is told so, in the store's words: a failure, and no refusal. Nothing is kept.
        let list = list_of(versions[0]);
        store.fail(&list, Some(Fails::Away));
        let came = three_at_once(&logs, &store, &list, &three(versions[0])).await;
        for part in &came {
            let said = part.as_ref().unwrap_err();
            assert!(said.contains("the store is away") && said.contains(&format!("version {}", versions[0])) && !said.contains(REFUSED), "{said}");
        }
        assert!(logs.told_versions().is_empty());
        // The part that comes after it reads again, and with the store back it is planned.
        store.fail(&list, None);
        logs.part_of(&three(versions[0])[0]).await.unwrap();
        assert_eq!((store.asked(&list), logs.told_versions()), (2, vec![versions[0]]));
        // A version the store has not: each of the three is refused, of one look.
        let never = versions[2] + 5;
        let came = three_at_once(&logs, &store, &list_of(never), &three(never)).await;
        for part in &came {
            let said = part.as_ref().unwrap_err();
            assert!(said.contains(REFUSED) && said.contains(&format!("the store has no version {never}")), "{said}");
        }
        assert_eq!(store.asked(&list_of(never)), 1);
        // A read that ends with nothing said: the part that waited is told that, which is a
        // failure, and the next reads again.
        let (list, shares) = (list_of(versions[1]), three(versions[1]));
        store.fail(&list, Some(Fails::Ends));
        let said = logs.part_of(&shares[0]).await.unwrap_err().to_string();
        assert!(said.contains("ended before it said what it found") && !said.contains(REFUSED), "{said}");
        store.fail(&list, None);
        logs.part_of(&shares[1]).await.unwrap();
        assert_eq!((store.asked(&list), logs.told_versions()), (2, vec![versions[0], versions[1]]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_version_is_not_kept_beside_itself_when_the_reader_comes_to_hold_it_while_it_is_read() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-itself-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let name = name_of(&readers[0]).await;
        let (logs, holding) = Holding::of(&readers[2].tables()[0].1).await;
        // The table takes a commit, and a part is told the new version before the reader has
        // followed the table to it: the version's list is asked for, and the store holds it back.
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
        let (newest, share) = (table.version(), |version: u64| Share::new(0, 2, when(), BTreeMap::from([(name.clone(), version)])).unwrap());
        let (list, told) = (list_of(newest), share(newest));
        holding.hold(&list);
        let part = logs.part_of(&told);
        tokio::pin!(part);
        assert!(futures::poll!(&mut part).is_pending());
        until("the version's list to be asked for", || holding.asked(&list) == 1).await;
        // The reader follows the table meanwhile, and answers from that version now.
        assert_eq!(logs.follow().await.unwrap(), Some((versions[2], newest)));
        // The store lets the list go. The part is planned, of the version it was told; and that
        // version, which the reader holds, is not among those it keeps beside the one it holds.
        // The one it left is.
        holding.let_go(&list);
        part.await.unwrap();
        assert_eq!((told.versions(), logs.told_versions()), (BTreeMap::from([(name.clone(), newest)]), vec![versions[2]]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// So many seconds pass on the clock the kept versions are aged by,
    /// without the test waiting for them.
    async fn seconds_pass(seconds: u64) {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::resume();
    }

    /// A minute and a second pass on that clock.
    async fn a_minute_passes() {
        seconds_pass(61).await;
    }

    #[tokio::test]
    async fn a_reader_that_follows_its_table_keeps_what_the_versions_kept_for_parts_read() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-follows-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let late = &readers[2];
        let (name, logs) = (name_of(&readers[0]).await, late.tables()[0].1.clone());
        let how = ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() };
        // The footers read of the table's files, and the index files opened.
        let read = || (logs.footers.read.load(Relaxed), logs.indexes.work.opened.load(Relaxed));
        // Parts at the version between read the footer of the file the reader's own version lacks,
        // and open its index.
        let (rows, counted) = ("select body from logs", "select count(*) from logs where word_terms(body, 'answered')");
        let before = read();
        assert_eq!(in_parts_at(late, rows, 2, &name, versions[1]).await.unwrap().0.len(), AT_THREE[1]);
        let answered = in_parts_at(late, counted, 2, &name, versions[1]).await.unwrap().0;
        assert!(read().0 > before.0 && read().1 >= before.1 + 5, "{before:?} {:?}", read());
        // The table takes a commit and the reader follows it: what it holds of files its new version
        // does not name is let go, but not what a version kept for parts names. The same parts
        // read no footer again and open no index again. With that version the reader keeps the
        // one it left.
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &how).await;
        assert_eq!(logs.follow().await.unwrap().map(|(from, _)| from), Some(versions[2]));
        let before = read();
        assert_eq!(in_parts_at(late, rows, 2, &name, versions[1]).await.unwrap().0.len(), AT_THREE[1]);
        assert_eq!(in_parts_at(late, counted, 2, &name, versions[1]).await.unwrap().0, answered);
        assert_eq!(read(), before);
        assert_eq!(logs.told_versions(), [versions[1], versions[2]]);
        // A minute after the last part was planned at them the versions are let go, when the reader
        // next looks at its tables, and what one of them alone named goes at the next version
        // followed: the footer and the index of the one file no later version has.
        a_minute_passes().await;
        assert_eq!(logs.told_versions(), [versions[1], versions[2]]);
        logs.let_go_of_told();
        assert!(logs.told_versions().is_empty());
        put_as(&store, &mut table, "g", &records(2_400, 100, "prompt"), Shape::Otel, true, &how).await;
        assert!(logs.follow().await.unwrap().is_some());
        let before = read();
        assert_eq!(in_parts_at(late, rows, 2, &name, versions[1]).await.unwrap().0.len(), AT_THREE[1]);
        assert_eq!(in_parts_at(late, counted, 2, &name, versions[1]).await.unwrap().0, answered);
        assert_eq!(read(), (before.0 + 1, before.1 + 1));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_reader_that_follows_its_table_keeps_the_term_packs_of_the_versions_kept_for_parts() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-follows-packs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        // Sixteen files, each one row group: a pack is gathered from indexes of one.
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions { positions: true, fields: true, minutes: true, index: Some(set.parse().unwrap()), ..TableOptions::default() }).await;
        for file in 0..16 {
            put_with(&store, &mut table, &format!("f{file:02}"), &records(file * 150, 150, "prompt"), Shape::Otel, true, &ParquetOptions::default(), set).await;
        }
        // A reader of the table as it is before it has a pack.
        let engine = Engine::with_catalog(&[("logs".to_string(), location.clone())], &of_streams(4), None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let (name, logs, unpacked) = (name_of(&engine).await, engine.tables()[0].1.clone(), held(&engine));
        // The table is given a pack, which is a version of it.
        let gather = |remove: bool| siglake::pack::PackArgs {
            table: location.parse().unwrap(),
            region: "us-west-2".into(),
            shape: Shape::Otel,
            partition: Default::default(),
            min_rows: 0,
            min_files: siglake::pack::FILES_LEAST,
            fetches: 8,
            tally_terms: siglake::pack::TALLY_TERMS,
            tally_bytes: siglake::pack::TALLY_BYTES,
            remove,
        };
        let packed = siglake::pack::pack_table(store.clone(), &gather(false)).await.unwrap();
        assert!(packed["pack"].is_string() && packed["files"] == 16, "{packed}");
        let with_pack = siglake::iceberg::versions(&store).await.unwrap().into_iter().max().unwrap();
        assert!(with_pack > unpacked);
        // One part of one, told that version by a reader that holds the one before it, asks all
        // sixteen files: the pack's tally, or the pack, which are read from the store.
        let read = || logs.packs.work.directories.load(Relaxed) + logs.packs.work.tallies.load(Relaxed);
        let sql = "select count(*) from logs where service_name = 'svc-1'";
        let before = read();
        let counted = in_parts_at(&engine, sql, 1, &name, with_pack).await.unwrap().0;
        assert!(read() > before, "the part asked neither the pack nor its tally");
        // The table's pack is taken out of it again, which is one more version, naming none; and
        // the reader follows the table to that. What it read of the pack it keeps, for the version
        // kept for parts that names it: the same part reads nothing of the pack again.
        let removed = siglake::pack::pack_table(store.clone(), &gather(true)).await.unwrap();
        assert_eq!(removed["removed"], true, "{removed}");
        let newest = logs.follow().await.unwrap().map(|(_, to)| to).unwrap();
        assert!(newest > with_pack);
        assert_eq!(logs.told_versions(), [unpacked, with_pack]);
        let before = read();
        assert_eq!(in_parts_at(&engine, sql, 1, &name, with_pack).await.unwrap().0, counted);
        assert_eq!(read(), before);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_kept_version_is_refused_once_the_reader_holds_a_version_whose_indexes_say_other_things() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-disagrees-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let late = &readers[2];
        let (name, logs) = (name_of(&readers[0]).await, late.tables()[0].1.clone());
        // A version is kept that says of its indexes what the reader's own does: parts are
        // planned at it.
        let questions = ["select body from logs", "select count(*) from logs", "select count(*) from logs where word_phrase(body, 'call 000012')"];
        for sql in questions {
            in_parts_at(late, sql, 2, &name, versions[1]).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
        }
        assert_eq!(logs.told_versions(), [versions[1]]);
        // The table takes a commit whose version says its indexes do not list where words stand
        // (it has no list of files, and its metadata does not say so), and the reader follows the
        // table to it.
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
        let (newest, metadata) = (table.version(), dir.join("logs/metadata"));
        std::fs::remove_file(metadata.join(format!("v{newest}.files.json.zst"))).unwrap();
        let at = metadata.join(format!("v{newest}.metadata.json"));
        let mut said: serde_json::Value = serde_json::from_slice(&std::fs::read(&at).unwrap()).unwrap();
        assert_eq!(said["properties"]["siglake.index.positions"], "true");
        said["properties"].as_object_mut().unwrap().remove("siglake.index.positions");
        std::fs::write(&at, serde_json::to_vec(&said).unwrap()).unwrap();
        assert_eq!(logs.follow().await.unwrap(), Some((versions[2], newest)));
        // The versions kept are as they were read, while the reader held a version they agreed
        // with: the one kept for parts, and the one the reader left. Neither is given to a part
        // now, whose plan's rules go by the version held; and no request is made to say so.
        assert_eq!(logs.told_versions(), [versions[1], versions[2]]);
        let before = late.reads.snapshot().0;
        for told in [versions[1], versions[2]] {
            for sql in questions {
                let refused = in_parts_at(late, sql, 2, &name, told).await.unwrap_err().to_string();
                assert!(refused.contains(REFUSED) && refused.contains("indexes say other things") && refused.contains(&format!("at version {told} ")), "{sql}: {refused}");
            }
        }
        assert_eq!(late.reads.snapshot().0, before);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_reader_keeps_the_version_it_leaves_where_parts_are_planned_of_its_table() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-left-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let (middle, late) = (&readers[1], &readers[2]);
        let name = name_of(&readers[0]).await;
        let (asked_parts, asked_none) = (late.tables()[0].1.clone(), middle.tables()[0].1.clone());
        let share = |version: u64| Share::new(0, 2, when(), BTreeMap::from([(name.clone(), version)])).unwrap();
        // One reader has planned a part of the table, at the version it holds, which keeps
        // nothing. The other has answered questions and planned no part.
        asked_parts.part_of(&share(versions[2])).await.unwrap();
        middle.run("select count(*) from logs where word_terms(body, 'answered')").await.unwrap();
        assert!(asked_parts.told_versions().is_empty() && asked_none.told_versions().is_empty());
        // The table takes a commit, and both follow it.
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
        let newest = table.version();
        assert_eq!(asked_parts.follow().await.unwrap(), Some((versions[2], newest)));
        assert_eq!(asked_none.follow().await.unwrap(), Some((versions[1], newest)));
        // The first keeps the version it left, and the second keeps nothing.
        assert_eq!((asked_parts.told_versions(), asked_none.told_versions()), (vec![versions[2]], vec![]));
        // A part told the version left, as a reader asks that has not followed the table yet, is
        // planned with no request, of that version's rows.
        let before = late.reads.snapshot().0;
        asked_parts.part_of(&share(versions[2])).await.unwrap();
        assert_eq!(late.reads.snapshot().0, before);
        assert_eq!(in_parts_at(late, "select count(*) from logs", 2, &name, versions[2]).await.unwrap().0, [AT_THREE[2].to_string()]);
        // It is kept as any version a part was planned at. A minute on, a question that is no
        // part lets go of nothing, and a part planned at the version the reader holds does.
        a_minute_passes().await;
        late.run("select count(*) from logs").await.unwrap();
        assert_eq!(asked_parts.told_versions(), [versions[2]]);
        asked_parts.part_of(&share(newest)).await.unwrap();
        assert!(asked_parts.told_versions().is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_planned_at_another_version_changes_nothing_of_the_readers_own_questions() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-own-{}", std::process::id()));
        let (readers, _table, store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let name = name_of(&readers[0]).await;
        // What the table says the directories of a version's index files come to, together: more
        // at the latest version, which has four files, than at the earliest, which has three.
        let mut tails = Vec::new();
        for version in [versions[0], versions[2]] {
            let read = siglake::iceberg::read_snapshot_at(&store, Shape::Otel, version, true).await.unwrap().read().unwrap();
            tails.push(read.files.iter().map(|file| file.index.as_ref().unwrap().tail).sum::<u64>());
        }
        assert!(tails[0] > 0 && tails[0] < tails[1], "{tails:?}");
        // Readers of the latest version: as a reader is set unless told, and set to open index
        // files by their first levels once the directories come to more than a number between
        // the two, which the latest version's do and the earliest's do not.
        let sql = "select count(*) from logs where word_terms(body, 'answered')";
        for (options, by_first) in [(of_streams(4), false), (Options { index_first_past_bytes: (tails[0] + tails[1]) / 2, ..of_streams(4) }, true)] {
            let (plain, told) = (opened(&dir, options.clone()).await, opened(&dir, options).await);
            let logs = told.tables()[0].1.clone();
            assert_eq!(logs.indexes.tails_told(), (4, by_first));
            // One of them plans a part at the earliest version, which has a file the latest has
            // not and lacks two that it has. How its index files are opened is as it was, and
            // what the table says of its own version's index files is all there, with the one
            // file's more.
            logs.part_of(&Share::new(0, 2, when(), BTreeMap::from([(name.clone(), versions[0])])).unwrap()).await.unwrap();
            assert_eq!((logs.told_versions(), logs.indexes.tails_told()), (vec![versions[0]], (5, by_first)));
            // Then both answer a question of their own that opens the index of every file of
            // their version: the same answer, for the same requests and the same bytes.
            let mut took = Vec::new();
            for reader in [&plain, &told] {
                let before = reader.reads.snapshot();
                let answer = given(reader, planned(reader, sql, None).await.1).await;
                let after = reader.reads.snapshot();
                took.push((answer, after.0 - before.0, after.1 - before.1));
            }
            assert!(took[0].1 >= 4 && took[0] == took[1], "{took:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn parts_at_a_kept_version_open_its_index_files_as_its_own_reader_does() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-tails-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let name = name_of(&readers[0]).await;
        let share = |version: u64| Share::new(0, 1, when(), BTreeMap::from([(name.clone(), version)])).unwrap();
        // What one part of one at the version between asks of the store, the version's list
        // apart: the requests and the bytes, with the answer. It opens the index of each of the
        // version's five files.
        let sql = "select count(*) from logs where word_terms(body, 'answered')";
        async fn asks(reader: &Engine, sql: &str, table: &str, version: u64) -> (Vec<String>, u64, u64) {
            let before = reader.reads.snapshot();
            let (answer, _) = in_parts_at(reader, sql, 1, table, version).await.unwrap();
            let after = reader.reads.snapshot();
            (answer, after.0 - before.0, after.1 - before.1)
        }
        // By the version's own reader, which was told where the directories of its index files
        // lie when it read the version.
        let own = asks(&readers[1], sql, &name, versions[1]).await;
        assert!(own.1 >= 5, "{own:?}");
        // By a reader of the latest version, which lacks one of those files: the same, once it
        // has the version's list.
        let late = &readers[2];
        late.tables()[0].1.part_of(&share(versions[1])).await.unwrap();
        assert_eq!(asks(late, sql, &name, versions[1]).await, own);
        // And by another, which read the version's list, then followed its table to a later
        // version, and only then opens the version's index files.
        let followed = opened(&dir, of_streams(4)).await;
        let logs = followed.tables()[0].1.clone();
        logs.part_of(&share(versions[1])).await.unwrap();
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
        assert_eq!(logs.follow().await.unwrap().map(|(from, _)| from), Some(versions[2]));
        assert_eq!(asks(&followed, sql, &name, versions[1]).await, own);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn what_is_kept_for_a_version_is_forgotten_when_the_version_is_let_go() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-forgets-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let late = &readers[2];
        let (name, logs) = (name_of(&readers[0]).await, late.tables()[0].1.clone());
        let (earliest, middle) = (held(&readers[0]), held(&readers[1]));
        // The table gathers its manifests into one, whose files its list names apart; takes a
        // file beside that; and gathers again. Three versions: the first two name one gathered
        // manifest, the third another. The reader holds the version before them all, which names
        // none, and follows its table no further.
        let sources = table.manifests().to_vec();
        let first = table.regather(&sources, 10, &|_| false).await.unwrap().unwrap().version;
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
        let second = table.version();
        let sources = table.manifests().to_vec();
        let third = table.regather(&sources, 10, &|_| false).await.unwrap().unwrap().version;
        let mut named = Vec::new();
        for version in [first, second, third] {
            named.push(siglake::iceberg::read_snapshot_at(&store, Shape::Otel, version, true).await.unwrap().read().unwrap().gathered);
        }
        assert!(named[0].len() == 1 && named[1] == named[0] && named[2].len() == 1 && named[2] != named[0], "{named:?}");
        // What this process keeps of the table's gathered manifests: nothing to begin with (the
        // table's writer, which is this process too, has read them).
        let kept = || siglake::iceberg::gathered_kept(&store).0;
        siglake::iceberg::forget_gathered_at(named.iter().flatten().map(String::as_str), |_| false);
        assert_eq!(kept(), 0);
        let part_at = |version: u64| {
            let (logs, share) = (logs.clone(), Share::new(0, 2, when(), BTreeMap::from([(name.clone(), version)])).unwrap());
            async move { logs.part_of(&share).await.map(|_| ()) }
        };
        let held_tails = logs.indexes.tails_told().0;
        // A part told the first: its gathered manifest's files are kept by the process. Its
        // files are the reader's own version's.
        part_at(first).await.unwrap();
        assert_eq!((kept(), logs.indexes.tails_told().0), (1, held_tails));
        // Half a minute on, a part told the second, which names the same manifest, and has a
        // file more: the indexes are told where that file's directory lies.
        seconds_pass(30).await;
        part_at(second).await.unwrap();
        assert_eq!((kept(), logs.told_versions(), logs.indexes.tails_told().0), (1, vec![first, second], held_tails + 1));
        // Half a minute more and the first is let go, by its age. The manifest it named is still
        // named by the second, which is kept: it stays.
        seconds_pass(31).await;
        logs.let_go_of_told();
        assert_eq!((kept(), logs.told_versions(), logs.indexes.tails_told().0), (1, vec![second], held_tails + 1));
        // A part told the third: both manifests are kept now.
        part_at(third).await.unwrap();
        assert_eq!((kept(), logs.told_versions()), (2, vec![second, third]));
        // A minute on both versions are let go, and nothing is kept for them: not the manifests,
        // which the version the reader holds does not name, and not what the table said of the
        // index of the file it does not have.
        a_minute_passes().await;
        logs.let_go_of_told();
        assert_eq!((kept(), logs.told_versions(), logs.indexes.tails_told().0), (0, vec![], held_tails));
        // The same of a version let go to make room: four are kept at the most. Parts told the
        // third, then the two versions before the reader's own, then the first: four versions are
        // kept, and both manifests. A part told the second, which names the first's manifest: the
        // third, planned at longest ago, is let go, and when the table is next looked at what the
        // process kept of its manifest is forgotten.
        part_at(third).await.unwrap();
        for at in [earliest, middle, first] {
            seconds_pass(1).await;
            part_at(at).await.unwrap();
        }
        assert_eq!((kept(), logs.told_versions()), (2, vec![earliest, middle, first, third]));
        seconds_pass(1).await;
        part_at(second).await.unwrap();
        logs.let_go_of_told();
        assert_eq!((kept(), logs.told_versions()), (1, vec![earliest, middle, first, second]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_look_for_newer_versions_lets_go_of_the_versions_kept_for_parts() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-looks-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let late = &readers[2];
        let (name, logs) = (name_of(&readers[0]).await, late.tables()[0].1.clone());
        in_parts_at(late, "select count(*) from logs", 2, &name, versions[0]).await.unwrap();
        assert_eq!(logs.told_versions(), [versions[0]]);
        // The reader looks at its tables every few milliseconds. Within the minute the version stays.
        let looking = late.follow(Duration::from_millis(5));
        let looks = || logs.work.looks_in_vain.load(Relaxed);
        let looked = |times: u64| {
            let from = looks();
            async move {
                let started = Instant::now();
                while looks() < from + times {
                    assert!(started.elapsed() < Duration::from_secs(60), "the reader does not look at its table");
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        };
        looked(3).await;
        assert_eq!(logs.told_versions(), [versions[0]]);
        // Past it, the next looks let it go.
        a_minute_passes().await;
        looked(3).await;
        assert!(logs.told_versions().is_empty());
        looking.abort();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn every_part_of_a_question_has_the_now_it_was_asked_at() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-now-{}", std::process::id()));
        let engine = reader(&dir).await;
        // Asked a quarter of an hour after record 1,000's time: the last quarter of an hour is the rows
        // after that record, whichever reader plans a part of them and whenever.
        let asked = UNIX_EPOCH + Duration::from_nanos(time(1_000) as u64) + Duration::from_secs(900);
        let sql = "select body from logs where timestamp > now() - interval '15 minutes'";
        let (_, alone) = planned(&engine, &format!("select body from logs where timestamp > {}", at(1_000)), None).await;
        let alone = sorted(given(&engine, alone).await);
        assert_eq!(alone.len(), ROWS - 1_001);
        for grain in GRAINS {
            let (mut together, mut terms) = (Vec::new(), Vec::new());
            for part in 0..2 {
                // Each part is planned in a session of its own, made later than the last: as another reader's is.
                tokio::time::sleep(Duration::from_millis(20)).await;
                let share = Share::with_grain(part, 2, asked, BTreeMap::new(), grain.0, grain.1).unwrap();
                let (_, plan) = planned(&engine, sql, Some(&share)).await;
                together.extend(given(&engine, plan).await);
                terms.push(share.terms());
            }
            assert_eq!(sorted(together), alone, "at {grain:?}");
            assert!(terms[0] == terms[1] && terms[0].contains(&format!("asked at {};", time(1_000) + 900_000_000_000)), "{terms:?}");
        }
        // A part asked at another instant is of another question.
        let (first, later) = (Share::new(0, 2, asked, BTreeMap::new()).unwrap(), Share::new(1, 2, asked + Duration::from_nanos(1), BTreeMap::new()).unwrap());
        planned(&engine, sql, Some(&first)).await;
        planned(&engine, sql, Some(&later)).await;
        assert!(first.holds_to(&later.terms()).unwrap_err().to_string().contains(REFUSED));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn readers_that_deal_a_table_otherwise_plan_on_other_terms() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-dealt-{}", std::process::id()));
        made(&dir).await;
        // One reader takes the newest rows from the newest files and stops, so its scan is of files as
        // wholes; one told not to sorts every row, so its scan is of row groups. Every file is dealt by
        // its row groups here: a part of the one and a part of the other would hold rows twice, and others
        // not at all.
        let newest_first = opened(&dir, Options::default()).await;
        let to_the_end = opened(&dir, Options { newest_first: false, ..Options::default() }).await;
        let sql = "select timestamp, body from logs order by timestamp desc limit 100";
        let part = |part: usize| Share::with_grain(part, 2, when(), BTreeMap::new(), 1, 1).unwrap();
        let (first, second, alike) = (part(0), part(1), part(1));
        planned(&newest_first, sql, Some(&first)).await;
        planned(&to_the_end, sql, Some(&second)).await;
        planned(&newest_first, sql, Some(&alike)).await;
        assert!(first.terms().ends_with("by files") && second.terms().ends_with("by row groups"), "[{}] and [{}]", first.terms(), second.terms());
        assert!(first.holds_to(&second.terms()).unwrap_err().to_string().contains(REFUSED));
        // Two readers set alike plan on the same terms.
        assert!(first.holds_to(&alike.terms()).is_ok(), "[{}] and [{}]", first.terms(), alike.terms());
        // At the sizes a reader deals by, no file of this table is dealt by its row groups: a scan of row
        // groups deals every file whole, as the other reader's does. The two plan on the same terms, and
        // their parts hold the newest hundred rows between them.
        let (first, second) = (Share::new(0, 2, when(), BTreeMap::new()).unwrap(), Share::new(1, 2, when(), BTreeMap::new()).unwrap());
        let (_, of_first) = planned(&newest_first, sql, Some(&first)).await;
        let (_, of_second) = planned(&to_the_end, sql, Some(&second)).await;
        assert!(first.terms().ends_with("by files") && first.holds_to(&second.terms()).is_ok(), "[{}] and [{}]", first.terms(), second.terms());
        let whole = given(&newest_first, planned(&newest_first, sql, None).await.1).await;
        let mut together = given(&newest_first, of_first).await;
        together.extend(given(&to_the_end, of_second).await);
        together.sort_by(|one, other| other.cmp(one));
        together.truncate(100);
        assert_eq!((whole.len(), together), (100, whole.clone()));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_that_reaches_no_file_dealt_apart_plans_on_the_terms_of_the_parts_that_do() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-apart-{}", std::process::id()));
        let engine = reader(&dir).await;
        // The table's largest file in two stretches and every other file whole. Of three parts, two
        // hold a stretch of it each and the third reaches it not at all.
        let bytes = |name: &str| std::fs::metadata(dir.join(format!("logs/data/{name}.parquet"))).unwrap().len();
        let largest = bytes("e");
        assert!(["a", "b", "c", "d"].iter().all(|name| bytes(name) < largest));
        let shares: Vec<Arc<Share>> = (0..3).map(|at| Share::with_grain(at, 3, when(), BTreeMap::new(), largest, largest / 2).unwrap()).collect();
        let names: Vec<Path> = ["a", "b", "c", "d", "e"].iter().map(|name| Path::from(*name)).collect();
        let reaches = |at: usize| Share::with_grain(at, 3, when(), BTreeMap::new(), largest, largest / 2).unwrap().table("s3://bucket/table", 1, listed(&names)).unwrap().reaches(&names[4], largest);
        assert_eq!([reaches(0), reaches(1), reaches(2)], [false, true, true]);
        // A scan to its end says how it dealt the table by every part's files, before its own are
        // taken from them: the part that reaches no such file says row groups as the others do, and
        // is put together with them. Told by its own files, it would say files, and be refused.
        let sql = "select body from logs";
        let whole = sorted(given(&engine, planned(&engine, sql, None).await.1).await);
        let mut together = Vec::new();
        for share in &shares {
            let (_, plan) = planned(&engine, sql, Some(share)).await;
            together.extend(given(&engine, plan).await);
        }
        for (at, share) in shares.iter().enumerate() {
            assert!(share.terms().ends_with("by row groups"), "part {at}: {}", share.terms());
            assert!(shares[0].holds_to(&share.terms()).is_ok(), "part {at}: [{}] and [{}]", shares[0].terms(), share.terms());
        }
        assert_eq!(sorted(together), whole);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn parts_of_other_dealings_of_the_rows_are_on_other_terms() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-dealings-{}", std::process::id()));
        let engine = reader(&dir).await;
        let mut terms = Vec::new();
        // Part 0 of two, part 1 of two, and part 1 of three: of five files, the one at rank 4 is in part
        // 0 of two and in part 1 of three, and the one at rank 3 in neither. Then part 1 of two as readers
        // of other builds might deal it: a file dealt by its row groups from other bytes, or by other
        // stretches.
        for share in [
            Share::new(0, 2, when(), BTreeMap::new()).unwrap(),
            Share::new(1, 2, when(), BTreeMap::new()).unwrap(),
            Share::new(1, 3, when(), BTreeMap::new()).unwrap(),
            Share::with_grain(1, 2, when(), BTreeMap::new(), WHOLE_BELOW / 2, STRETCH).unwrap(),
            Share::with_grain(1, 2, when(), BTreeMap::new(), WHOLE_BELOW, STRETCH / 2).unwrap(),
        ] {
            planned(&engine, "select body from logs", Some(&share)).await;
            terms.push((share.clone(), share.terms()));
        }
        let ours = &terms[0].0;
        assert!(ours.holds_to(&terms[1].1).is_ok(), "[{}] and [{}]", terms[0].1, terms[1].1);
        for (_, theirs) in &terms[2..] {
            assert!(ours.holds_to(theirs).unwrap_err().to_string().contains(REFUSED), "[{}] and [{theirs}]", terms[0].1);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_count_the_indexes_give_says_how_it_dealt_the_table() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-counted-{}", std::process::id()));
        let engine = reader(&dir).await;
        // Counted file by file, whatever the sizes a file is dealt by its row groups from: by files.
        for sql in ["select service_name, count(*) as n from logs group by service_name", "select date_trunc('minute', timestamp) as minute, count(*) as n from logs group by 1"] {
            for share in parts(2, GRAINS[1]) {
                let (question, plan) = planned(&engine, sql, Some(&share)).await;
                assert_eq!(cut_of(&question, &plan).unwrap().map(|cut| cut.kind()), Some(Kind::Counts), "{sql}:\n{}", words(&plan));
                assert!(share.terms().ends_with(" by files"), "{sql}: {}", share.terms());
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn parts_planned_in_sessions_of_other_time_zones_are_on_other_terms() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-zones-{}", std::process::id()));
        let engine = reader(&dir).await;
        let frame = asked(&engine, "select body from logs").await;
        // No reader's session has a time zone but DataFusion's own, and no question can set one. Were one
        // set, a time said without a zone would be another instant to that reader.
        let mut shares = Vec::new();
        for (part, zone) in [(0, None), (1, None), (1, Some("+08:00"))] {
            let share = parts(2, GRAINS[0]).remove(part);
            let (mut state, question) = frame.clone().into_parts();
            if let Some(zone) = zone {
                state.config_mut().options_mut().set("datafusion.execution.time_zone", zone).unwrap();
            }
            share.told_to(state).create_physical_plan(&question).await.unwrap();
            shares.push(share);
        }
        assert!(shares[2].terms().contains("+08:00") && !shares[0].terms().contains("+08:00"), "[{}] and [{}]", shares[0].terms(), shares[2].terms());
        assert!(shares[0].holds_to(&shares[1].terms()).is_ok());
        assert!(shares[0].holds_to(&shares[2].terms()).unwrap_err().to_string().contains(REFUSED));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_date_and_the_time_of_day_are_of_the_instant_asked() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-day-{}", std::process::id()));
        let engine = reader(&dir).await;
        // Asked at eight in the morning of the 15th of January 2027, whenever a part is planned.
        let frame = asked(&engine, "select current_date as day, current_time as at, count(*) as n from logs").await;
        for grain in GRAINS {
            for of in [1usize, 3] {
                let (_, _, plan) = in_parts(&frame, &parts(of, grain), true).await.unwrap().expect("a place to cut");
                assert_eq!(given(&engine, plan).await, [format!("2027-01-15 | 08:00:00 | {ROWS}")], "{of} parts at {grain:?}");
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // The cut.

    /// The plan that answers `frame` in the parts `shares`, and where it
    /// was cut: each part's plan cut, what is below the cuts put together,
    /// and what is above one of them put over that. `None` where no part's
    /// plan has a place to cut, and an error where the parts' plans are not
    /// cut alike. The first part is put as it stands in its plan, as a
    /// reader that asks has its own; with `handed`, as a reader hands a
    /// part on, like the rest.
    async fn in_parts(frame: &DataFrame, shares: &[Arc<Share>], handed: bool) -> Result<Option<(Kind, String, Arc<dyn ExecutionPlan>)>> {
        let streams = frame.clone().into_parts().0.config().target_partitions();
        let (mut cuts, mut plans) = (Vec::new(), Vec::new());
        for share in shares {
            let (question, plan) = planned_of(frame, Some(share)).await?;
            cuts.push(cut_of(&question, &plan)?);
            plans.push(plan);
        }
        // Parts planned on other terms are not put together. These are planned by one reader from one
        // question, so this holds only that planning them sets their terms alike: where terms differ is
        // held by the tests of the terms themselves.
        for share in shares {
            shares[0].holds_to(&share.terms())?;
        }
        if cuts.iter().all(Option::is_none) {
            return Ok(None);
        }
        let unlike = |why: String| DataFusionError::Internal(format!("the parts are not cut alike: {why}"));
        if let (Some(uncut), Some(cut)) = (cuts.iter().position(Option::is_none), cuts.iter().position(Option::is_some)) {
            return Err(unlike(format!("of {} parts, part {uncut} has no place to cut:\n{}and part {cut} has one:\n{}", shares.len(), words(&plans[uncut]), words(&plans[cut]))));
        }
        let cuts: Vec<Cut> = cuts.into_iter().flatten().collect();
        let (kind, reads) = (cuts[0].kind(), cuts[0].reads().to_string());
        let mut given = Vec::new();
        for (at, cut) in cuts.iter().enumerate() {
            if cut.reads() != reads {
                return Err(unlike(format!("part {at} reads [{}] and part 0 [{reads}]", cut.reads())));
            }
            given.push(if at == 0 && !handed { cut.below().clone() } else { cut.given(streams)? });
        }
        let together = if given.len() == 1 { given.remove(0) } else { UnionExec::try_new(given)? };
        let first = cuts.into_iter().next().expect("a part");
        Ok(Some((kind, reads, first.over(together)?)))
    }

    /// Whether the question says an order for its answer.
    fn ordered(question: &LogicalPlan) -> bool {
        match question {
            LogicalPlan::Sort(_) => true,
            LogicalPlan::Projection(above) => ordered(&above.input),
            LogicalPlan::Limit(above) => ordered(&above.input),
            LogicalPlan::SubqueryAlias(above) => ordered(&above.input),
            _ => false,
        }
    }

    /// What is asked of a question's answer in parts.
    enum Held {
        /// The whole plan's rows, in its order where the question says one.
        Same,
        /// As many rows as the whole plan gives, none twice, each a row of
        /// this question, which is the same without its limit: a limit with
        /// no order keeps whichever rows come first.
        Of(String),
    }

    /// Record `row`'s time as the table's `timestamp` has it, for a question.
    fn at(row: usize) -> String {
        format!("to_timestamp_micros({})", time(row) / 1_000)
    }

    /// The shapes of question a plan is cut for, and where: those the check
    /// of the SQL endpoint asks, and those that are hard to answer in parts
    /// (exact distinct counts and an exact median, an aggregate of an
    /// aggregate, a HAVING, a sort that keeps a few rows, counts by value
    /// and by the minute, rows with a limit, a join with rows given in the
    /// question).
    fn shapes() -> Vec<(String, Kind, Held)> {
        let between = format!("timestamp_ns >= {} and timestamp_ns < {}", time(250), time(1_650));
        let late = format!("timestamp_ns > {}", time(2_240));
        let seconds = "(timestamp_ns - 1700000000000000000) / 1000000000";
        let same = |sql: &str, kind: Kind| (sql.to_string(), kind, Held::Same);
        let of = |sql: &str, kind: Kind, limit: &str| (format!("{sql} {limit}"), kind, Held::Of(sql.to_string()));
        vec![
            // What the check of the SQL endpoint asks.
            of("select * from logs", Kind::Rows, "limit 3"),
            same("select count(*) as n, min(timestamp_ns) as oldest, max(timestamp_ns) as newest from logs", Kind::States),
            same("select count(*) as n from logs", Kind::States),
            same("select timestamp_ns from logs order by timestamp_ns limit 1", Kind::Sorted),
            same("select timestamp_ns from logs order by timestamp_ns desc limit 1", Kind::Sorted),
            same("select timestamp_ns, severity_text from logs", Kind::Rows),
            same(&format!("select count(*) as n from logs where {late}"), Kind::States),
            same(&format!("select timestamp_ns, service_name, severity_text, body from logs where {late}"), Kind::Rows),
            same(&format!("select service_name, severity_text, count(*) as n, min(timestamp_ns) as first from logs where {between} group by service_name, severity_text"), Kind::States),
            same("select count(distinct body) as n from logs", Kind::States),
            same("select timestamp_ns, body from logs", Kind::Rows),
            same("select * from logs", Kind::Rows),
            same(&format!("select * from logs where {late}"), Kind::Rows),
            of("select trace_id, '' as a_blank, cast(null as varchar) as no_value, severity_text, 'a \"b\", c' as in_quotes from logs", Kind::Rows, "limit 4"),
            // An exact count of distinct values by group, and two of them with a count.
            same(&format!("select service_name, count(distinct trace_id) as traces from logs where {between} group by 1 order by 1"), Kind::States),
            same(&format!("select count(distinct service_name) as services, count(distinct trace_id) as traces, count(*) as n from logs where {between}"), Kind::States),
            same("select count(distinct trace_id) as traces, count(*) as n from logs where log_attributes['model'] = 'm1'", Kind::States),
            // An exact median by group.
            same(&format!("select resource_attributes['host.name'] as host, median(timestamp_ns) as middle, count(*) as n from logs where {between} group by 1 order by 1"), Kind::States),
            // A HAVING and a second aggregate over a count by group; an aggregate of an aggregate.
            same("select count(*) as busy, max(records) as most from (select trace_id, count(*) as records from logs group by trace_id having count(*) > 9)", Kind::States),
            same("select max(n) as most, min(n) as least, count(*) as groups from (select trace_id, count(*) as n from logs group by trace_id)", Kind::States),
            same("select service_name, sum(length(body)) as letters, avg(severity_number) as level, max(timestamp_ns) as last from logs group by service_name order by service_name", Kind::States),
            // What is above the cut is run once: a window over the groups, and the groups kept by what was counted of them.
            same("select service_name, n, longest, sum(n) over (order by service_name) as so_far from (select service_name, count(*) as n, max(length(body)) as longest from logs group by service_name) order by service_name", Kind::States),
            same("select service_name, n, sum(n) over (order by service_name) as so_far from (select service_name, count(*) as n from logs group by service_name) order by service_name", Kind::Counts),
            same("select trace_id, count(*) as n, max(timestamp_ns) as last from logs group by trace_id order by last desc limit 5", Kind::States),
            // A sort that keeps a few rows, by the time and not; one that keeps them all; the top twenty.
            same("select timestamp, service_name, severity_text, body from logs where word_terms(body, 'answered') order by timestamp desc limit 100", Kind::Sorted),
            // Of a range of time that cuts through files, where one part reads files within it and another files it cuts.
            same(&format!("select timestamp, service_name, severity_text, body from logs where word_terms(body, 'answered') and timestamp >= {} and timestamp < {} order by timestamp desc limit 100", at(250), at(1_650)), Kind::Sorted),
            same(&format!("select timestamp, body from logs where timestamp >= {} order by timestamp limit 25", at(1_000)), Kind::Sorted),
            same("select body, length(body) as letters from logs where service_name = 'svc-1' order by body desc limit 20", Kind::Sorted),
            same("select body from logs where service_name = 'svc-2' order by body", Kind::Sorted),
            // Rows left out of the start of a sorted answer are left out once, above the sort.
            same("select body from logs order by body limit 5 offset 3", Kind::Sorted),
            // A limit over a sort is a sort's; an aggregate over that is run once, above it.
            same("select count(*) as n, min(body) as first, max(body) as last from (select body from logs order by body limit 50)", Kind::Sorted),
            // Counts by value and by the minute, from the indexes.
            same("select service_name, count(*) as cnt from logs group by service_name order by cnt desc, service_name limit 20", Kind::Counts),
            same("select severity_text, service_name, count(*) as cnt from logs where word_terms(body, 'answered') group by severity_text, service_name", Kind::Counts),
            same("select count(distinct service_name) as services from logs", Kind::Counts),
            same("select distinct service_name from logs", Kind::Counts),
            same("select date_trunc('minute', timestamp) as minute, count(*) as cnt from logs group by minute order by minute", Kind::Counts),
            same(&format!("select date_trunc('minute', timestamp) as minute, count(*) as cnt from logs where word_terms(body, 'answered') and timestamp >= {} group by minute order by minute", at(1_000)), Kind::Counts),
            // Rows with a limit.
            of("select timestamp, service_name, severity_text, body from logs where word_terms(body, 'answered')", Kind::Rows, "limit 100"),
            of(&format!("select body from logs where {between}"), Kind::Rows, "limit 7"),
            // A join with rows given in the question: by a range, by a value, and every row with every one.
            same(&format!("select b.name, count(*) as n from logs join (values ('early', 0, 1000), ('late', 1000, 5000)) as b(name, lo, hi) on {seconds} >= b.lo and {seconds} < b.hi group by b.name order by b.name"), Kind::States),
            same("select v.label, count(*) as n from logs join (values ('svc-0', 'zero'), ('svc-2', 'two')) as v(service, label) on logs.service_name = v.service group by v.label order by v.label", Kind::States),
            same("select v.k, count(*) as n, max(timestamp_ns) as last from logs cross join (values (1), (2)) as v(k) group by v.k order by v.k", Kind::States),
        ]
    }

    /// Every shape, planned as 1, 2, 3 and 7 parts by a reader of `streams`
    /// streams: what the parts give below the cut, put together and run
    /// through what is above it, is what the plan gives run whole.
    async fn the_shapes_in_parts(streams: usize) {
        let dir = std::env::temp_dir().join(format!("siglake-shared-shapes-{streams}-{}", std::process::id()));
        let engine = reader_of(&dir, streams).await;
        let mut wrong = Vec::new();
        'shapes: for (sql, kind, held) in shapes() {
            let frame = asked(&engine, &sql).await;
            let (question, whole) = planned_of(&frame, None).await.unwrap();
            let (in_order, whole) = (ordered(&question), given(&engine, whole).await);
            let all = match &held {
                Held::Of(all) => Some(sorted(given(&engine, planned(&engine, all, None).await.1).await)),
                Held::Same => None,
            };
            if whole.is_empty() {
                wrong.push(format!("{sql}: no rows to hold the parts to"));
            }
            for grain in GRAINS {
                for of in [1usize, 2, 3, 7] {
                    for handed in [false, true] {
                        let how = format!("{sql}\n  as {of} parts at {grain:?} by a reader of {streams} streams, the first handed on: {handed}");
                        let (cut, plan) = match in_parts(&frame, &parts(of, grain), handed).await {
                            Ok(Some((cut, _, plan))) => (cut, plan),
                            Ok(None) => {
                                wrong.push(format!("{how}\n  no place to cut:\n{}", words(&planned_of(&frame, Some(&parts(of, grain)[0])).await.unwrap().1)));
                                continue 'shapes;
                            }
                            Err(err) => {
                                wrong.push(format!("{how}\n  {err}"));
                                continue 'shapes;
                            }
                        };
                        if cut != kind {
                            wrong.push(format!("{how}\n  cut at {cut} and not at {kind}:\n{}", words(&plan)));
                            continue 'shapes;
                        }
                        let rows = match datafusion::physical_plan::collect(plan.clone(), engine.ctx.task_ctx()).await {
                            Ok(batches) => lines(&batches),
                            Err(err) => {
                                wrong.push(format!("{how}\n  {err}:\n{}", words(&plan)));
                                continue 'shapes;
                            }
                        };
                        let same = match &all {
                            None if in_order => rows == whole,
                            None => sorted(rows.clone()) == sorted(whole.clone()),
                            Some(all) => {
                                let mut once = sorted(rows.clone());
                                once.dedup();
                                rows.len() == whole.len() && once.len() == rows.len() && rows.iter().all(|row| all.binary_search(row).is_ok())
                            }
                        };
                        if !same {
                            wrong.push(format!("{how}\n  {} rows where the whole plan gives {}: first {:?} and {:?}\n{}", rows.len(), whole.len(), rows.first(), whole.first(), words(&plan)));
                            continue 'shapes;
                        }
                    }
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(wrong.is_empty(), "{} of the shapes:\n\n{}", wrong.len(), wrong.join("\n\n"));
    }

    #[tokio::test]
    async fn the_parts_of_a_question_put_together_answer_as_the_whole_plan() {
        the_shapes_in_parts(4).await;
    }

    #[tokio::test]
    async fn the_parts_of_a_question_planned_in_one_stream_answer_as_the_whole_plan() {
        the_shapes_in_parts(1).await;
    }

    /// The questions whose plans have no place to cut, and why.
    fn uncut() -> Vec<(String, &'static str)> {
        let late = format!("timestamp_ns > {}", time(2_240));
        vec![
            ("select count(*) as n from (select body from logs limit 10)".to_string(), "a limit under an aggregate"),
            ("select service_name, count(*) as n from (select service_name from logs where word_terms(body, 'answered') limit 40) group by service_name".to_string(), "a limit under an aggregate"),
            ("select distinct trace_id from logs limit 5".to_string(), "an aggregate that stops at a count of groups"),
            ("select body from (select body from logs where word_terms(body, 'answered') limit 20) where body like '%1%' limit 5".to_string(), "a limit within a limit"),
            ("select body from logs limit 5 offset 3".to_string(), "rows left out of the start of an answer"),
            ("select count(*) as n from logs a join logs b on a.trace_id = b.trace_id".to_string(), "a join of a table with itself"),
            ("select count(*) as n from logs union all select count(*) from logs".to_string(), "two aggregates side by side"),
            ("with busy as (select trace_id, count(*) as n from logs group by trace_id) select count(*) from busy a join busy b on a.n = b.n".to_string(), "a join of an aggregate with itself"),
            ("select count(*) as n from logs where timestamp_ns = (select max(timestamp_ns) from logs)".to_string(), "a table read again for a value to hold its rows to"),
            (format!("select body from logs where {late} union all select body from logs where service_name = 'svc-1'"), "a table read twice"),
            ("select v.service, count(l.body) as n from (values ('svc-0'), ('svc-9')) as v(service) left join logs l on l.service_name = v.service group by v.service".to_string(), "a join that keeps what nothing matched"),
            ("select 1 as one".to_string(), "no table read"),
            ("select length('xxxx') as n".to_string(), "no table read"),
        ]
    }

    /// The latest rows of a part are found by reading the times of its own
    /// files, and the parts together answer as the whole plan. A question
    /// that keeps the latest few rows is dealt by files, whatever the
    /// grain. Each part's plan is made with its share told to the session:
    /// the times read for it are of one row group, the last of the latest
    /// file that is the part's, and the bound its line says is the time of
    /// the fifth latest of the part's own rows, which is the whole table's
    /// for the one part whose file holds those. Run alone, a part's plan
    /// gives the five latest of its own rows; put together, the parts give
    /// the five the whole plan gives, whose times were read of the last
    /// file alone.
    #[tokio::test]
    async fn a_parts_latest_rows_are_found_by_reading_the_times_of_its_own_files() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-times-{}", std::process::id()));
        made(&dir).await;
        // A reader that reads the times however little the scan would fetch without them.
        let engine = opened(&dir, Options { read_times_from_bytes: 0, ..of_streams(4) }).await;
        let sql = "select timestamp_ns, body from logs order by timestamp_ns desc limit 5";
        let line = |plan: &Arc<dyn ExecutionPlan>| words(plan).lines().map(str::trim).filter(|line| line.starts_with("TimesReadExec")).map(str::to_string).collect::<Vec<_>>();
        let said = |rows: u64, from: i64| format!("TimesReadExec: read when planned: the times of rows={rows} in row_groups=1, rounds=1; the scan reads the rows at or after {} us", from / 1_000);
        let times_read = |engine: &Engine| {
            let work = &engine.tables()[0].1.work;
            (work.row_groups_read_for_times.load(Relaxed), work.rows_read_for_times.load(Relaxed))
        };
        // The whole: the five latest rows are in the last row group of the last file, which has twelve.
        let before = times_read(&engine);
        let (_, whole) = planned(&engine, sql, None).await;
        let after = times_read(&engine);
        assert_eq!((after.0 - before.0, after.1 - before.1), (1, 12));
        assert_eq!(line(&whole), [said(12, time(ROWS - 5))]);
        let whole = given(&engine, whole).await;
        assert_eq!(whole.len(), 5);
        // The files in the order of their rows: the row each ends at, and how many rows its last row group has.
        let last_row_groups = [(499usize, 15u64), (799, 9), (1_499, 21), (1_899, 12), (2_299, 12)];
        for of in [2usize, 3] {
            let shares = parts(of, GRAINS[0]);
            let mut bounds = Vec::new();
            for share in &shares {
                // The part's rows, as its own scan of the table gives them: every file is one part's whole.
                let (_, own) = planned(&engine, "select timestamp_ns from logs", Some(share)).await;
                let mut own: Vec<i64> = given(&engine, own).await.iter().map(|time| time.parse().unwrap()).collect();
                own.sort_unstable_by(|a, b| b.cmp(a));
                let before = times_read(&engine);
                let (_, plan) = planned(&engine, sql, Some(share)).await;
                let after = times_read(&engine);
                let read = (after.0 - before.0, after.1 - before.1);
                let Some(&latest) = own.first() else {
                    assert!(line(&plan).is_empty() && read == (0, 0), "{of} parts: {}", words(&plan));
                    continue;
                };
                let (_, rows) = last_row_groups.iter().find(|(end, _)| time(*end) == latest).unwrap_or_else(|| panic!("a part whose latest row is at {latest}"));
                assert_eq!(read, (1, *rows), "{of} parts");
                assert_eq!(line(&plan), [said(*rows, own[4])], "{of} parts");
                let alone: Vec<i64> = given(&engine, plan).await.iter().map(|row| row.split(" | ").next().unwrap().parse().unwrap()).collect();
                assert_eq!(alone, own[..5], "{of} parts");
                bounds.push(own[4]);
            }
            // One part's bound is the whole's, and the others' are their own.
            assert_eq!(bounds.iter().filter(|bound| **bound == time(ROWS - 5)).count(), 1, "{of} parts: {bounds:?}");
            assert!(bounds.len() > 1, "{of} parts: {bounds:?}");
        }
        for grain in GRAINS {
            for of in [2usize, 3, 7] {
                for handed in [false, true] {
                    let (_, _, together) = in_parts(&asked(&engine, sql).await, &parts(of, grain), handed).await.unwrap().expect("a place to cut");
                    assert_eq!(given(&engine, together).await, whole, "{of} parts at {grain:?}, handed {handed}");
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_plan_with_no_place_to_cut_has_no_cut() {
        let mut wrong = Vec::new();
        for streams in [4usize, 1] {
            let dir = std::env::temp_dir().join(format!("siglake-shared-uncut-{streams}-{}", std::process::id()));
            let engine = reader_of(&dir, streams).await;
            for (sql, why) in uncut() {
                let frame = asked(&engine, &sql).await;
                for grain in GRAINS {
                    for share in [1usize, 2, 7].into_iter().flat_map(|of| parts(of, grain)) {
                        let (question, plan) = planned_of(&frame, Some(&share)).await.unwrap();
                        if let Some(cut) = cut_of(&question, &plan).unwrap() {
                            wrong.push(format!("{sql}\n  ({why}) is cut at {} by a reader of {streams} streams, {share:?}:\n{}", cut.kind(), words(&plan)));
                            break;
                        }
                    }
                }
            }
            std::fs::remove_dir_all(&dir).unwrap();
        }
        assert!(wrong.is_empty(), "{} of the questions:\n\n{}", wrong.len(), wrong.join("\n\n"));
    }

    #[tokio::test]
    async fn every_part_of_a_question_is_cut_at_the_same_place() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-alike-{}", std::process::id()));
        let engine = reader(&dir).await;
        // Two of seven parts of five files have nothing to read, and a part of a narrow range of time has
        // little: their plans are cut where the others' are, and read as theirs do.
        let late = format!("timestamp_ns > {}", time(2_240));
        for sql in [
            "select count(*) as n from logs".to_string(),
            format!("select count(*) as n, max(length(body)) as longest from logs where {late}"),
            format!("select service_name, count(distinct trace_id) as traces from logs where {late} group by service_name"),
            format!("select body from logs where {late} order by body desc limit 3"),
            // One part reads files within the range of time and another files it cuts: DataFusion puts the
            // columns in the order asked for above the merge in the one plan and under it in the other.
            format!("select timestamp, service_name, severity_text, body from logs where word_terms(body, 'answered') and timestamp >= {} and timestamp < {} order by timestamp desc limit 100", at(250), at(1_650)),
            format!("select body from logs where {late}"),
            format!("select service_name, count(*) as n from logs where {late} group by service_name"),
            // DataFusion makes up a name for the column the groups are of.
            format!("select resource_attributes['host.name'] as host, count(*) as n, max(length(body)) as longest from logs where {late} group by 1"),
        ] {
            let frame = asked(&engine, &sql).await;
            let mut reads = Vec::new();
            for share in [1usize, 2, 3, 7].into_iter().flat_map(|of| parts(of, GRAINS[0])) {
                let (question, plan) = planned_of(&frame, Some(&share)).await.unwrap();
                let cut = cut_of(&question, &plan).unwrap().unwrap_or_else(|| panic!("{sql}: no place to cut for {share:?}:\n{}", words(&plan)));
                reads.push(cut.reads().to_string());
            }
            reads.dedup();
            assert_eq!(reads.len(), 1, "{sql}: {reads:#?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_sketchs_answer_in_parts_is_one_readers_where_the_sketch_keeps_every_value() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-near-{}", std::process::id()));
        let engine = reader(&dir).await;
        // An answer that is near and not exact comes of a sketch of the values, and what the parts give
        // is sketches, put together in whatever order they come. Of more values than a sketch keeps,
        // its answer follows which stream each row came in by, within one reader as among several, and
        // the engine promises nothing in numbers of how far two such answers lie apart: none is held to
        // another here. The parts are held to one reader where the streams cannot tell: over groups of
        // fifty values at the most. DataFusion's sketch is of a hundred points
        // (datafusion-functions-aggregate 56.0.0, approx_percentile_cont.rs:338). It joins a value to
        // the point before it only while the values counted so far are within what `k_to_q` gives the
        // point, which for the k-th of a hundred is 2(k/100)^2 of the count and so, of fifty values, is
        // under k + 1 for every k: each value stays a point of its own, however the values come
        // (datafusion-functions-aggregate-common 56.0.0, tdigest.rs:175-183, and the two places that
        // join, :272 for values and :422 for sketches put together). Its answer is then told from the
        // values alone, and lies between the values on either side of the one at the rank (:449-526).
        let seconds = "(timestamp_ns - 1700000000000000000) / 1000000000";
        let stretch = format!("{seconds} / 150");
        let mut values: BTreeMap<(String, String), Vec<f64>> = BTreeMap::new();
        for line in given(&engine, planned(&engine, &format!("select service_name, {stretch}, {seconds} from logs"), None).await.1).await {
            let said: Vec<&str> = line.split(" | ").collect();
            values.entry((said[0].to_string(), said[1].to_string())).or_default().push(said[2].parse().unwrap());
        }
        for of in values.values_mut() {
            of.sort_by(f64::total_cmp);
        }
        // Three services in sixteen stretches of time, the fullest of fifty rows, and stretches that lie
        // in two files, and in several row groups, so that a group's values come from several parts.
        assert_eq!((values.len(), values.values().map(Vec::len).max(), values.values().map(Vec::len).sum::<usize>()), (48, Some(50), ROWS));
        for (rank, said) in [(0.5, "0.5"), (0.99, "0.99")] {
            let frame = asked(&engine, &format!("select service_name, {stretch} as stretch, approx_percentile_cont({said}) within group (order by {seconds}) as near from logs group by 1, 2 order by 1, 2")).await;
            let whole = given(&engine, planned_of(&frame, None).await.unwrap().1).await;
            assert_eq!(whole.len(), values.len(), "rank {rank}");
            for line in &whole {
                let said: Vec<&str> = line.split(" | ").collect();
                let (of, answer) = (&values[&(said[0].to_string(), said[1].to_string())], said[2].parse::<f64>().unwrap());
                let at = ((of.len() as f64 * rank).floor() as usize).min(of.len() - 1);
                assert!(of[at.saturating_sub(1)] <= answer && answer <= of[(at + 1).min(of.len() - 1)], "the whole plan, rank {rank}: {line}, of {of:?}");
            }
            for grain in GRAINS {
                for of in [2usize, 3, 7] {
                    let (cut, _, plan) = in_parts(&frame, &parts(of, grain), true).await.unwrap().expect("a place to cut");
                    assert_eq!(cut, Kind::States);
                    assert_eq!(given(&engine, plan).await, whole, "{of} parts at {grain:?}, rank {rank}");
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_last_step_planned_over_one_stream_takes_the_parts_as_one() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-one-stream-{}", std::process::id()));
        let engine = reader_of(&dir, 1).await;
        let frame = asked(&engine, "select service_name, count(*) as n, max(length(body)) as longest from logs group by service_name").await;
        // The two steps of an aggregate with one stream between them and nothing else: where DataFusion
        // made one step of the two, they are taken apart again.
        let two_steps = |plan: Arc<dyn ExecutionPlan>| {
            let apart = plan.transform_up(|node| {
                let Some(one) = node.downcast_ref::<AggregateExec>().filter(|one| *one.mode() == AggregateMode::Single) else { return Ok(Transformed::no(node)) };
                let first = Arc::new(AggregateExec::try_new(AggregateMode::Partial, one.group_expr().clone(), one.aggr_expr().to_vec(), one.filter_expr().to_vec(), one.input().clone(), one.input_schema())?);
                let last = AggregateExec::try_new(AggregateMode::Final, one.group_expr().as_final(), one.aggr_expr().to_vec(), vec![None; one.aggr_expr().len()], first, one.input_schema())?;
                Ok(Transformed::yes(Arc::new(last) as Arc<dyn ExecutionPlan>))
            });
            apart.unwrap().data
        };
        let (question, whole) = planned_of(&frame, None).await.unwrap();
        let whole = sorted(given(&engine, whole).await);
        assert_eq!(whole.len(), 3);
        let mut cuts = Vec::new();
        for share in parts(3, GRAINS[0]) {
            let plan = two_steps(planned_of(&frame, Some(&share)).await.unwrap().1);
            let said = words(&plan);
            assert!(said.contains("mode=Final,") && said.contains("mode=Partial,") && !said.contains("Repartition") && !said.contains("Coalesce"), "{said}");
            cuts.push(cut_of(&question, &plan).unwrap().expect("a place to cut"));
        }
        // Each part as it stands, in a stream of its own: three streams under a step that reads one.
        let together = UnionExec::try_new(cuts.iter().map(|cut| cut.below().clone()).collect()).unwrap();
        assert_eq!(together.output_partitioning().partition_count(), 3);
        let plan = cuts.remove(0).over(together).unwrap();
        assert_eq!(sorted(given(&engine, plan).await), whole);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn an_order_the_parts_together_do_not_come_in_is_no_cut() {
        // On a scan made up for it: no table says its rows come in an order, so no plan a reader makes
        // has a cut to refuse for one.
        let dir = std::env::temp_dir().join(format!("siglake-shared-order-{}", std::process::id()));
        let engine = reader(&dir).await;
        let (question, _) = planned(&engine, "select body from logs", None).await;
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let by = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("n", 0)))]).expect("an order");
        let scan = |in_order: bool| -> Arc<dyn ExecutionPlan> {
            let scan = FileScanConfigBuilder::new(ObjectStoreUrl::parse("siglake://made-up").unwrap(), Arc::new(ParquetSource::new(schema.clone())));
            let scan = if in_order { scan.with_output_ordering(vec![by.clone()]) } else { scan };
            DataSourceExec::from_data_source(scan.build())
        };
        let (rows, in_order) = (scan(false), scan(true));
        assert!(rows.output_ordering().is_none() && in_order.output_ordering().is_some());
        let cut = |plan: &Arc<dyn ExecutionPlan>| cut_of(&question, plan).unwrap().map(|cut| cut.kind());
        // Rows in no order are cut as rows.
        assert_eq!(cut(&rows), Some(Kind::Rows));
        // Rows that come in an order, where the cut is not a sort that made it: the parts together would
        // not come in it, and what is above was planned to find them so.
        assert_eq!(cut(&in_order), None);
        // A sort's parts are merged in its order, whatever order its rows came in.
        let sorted = |rows: &Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> { Arc::new(SortExec::new(by.clone(), rows.clone())) };
        assert_eq!((cut(&sorted(&rows)), cut(&sorted(&in_order))), (Some(Kind::Sorted), Some(Kind::Sorted)));
        assert!(loses_an_order(false, &in_order) && !loses_an_order(true, &in_order) && !loses_an_order(false, &rows));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn counts_by_value_from_the_parts_are_added_up() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("service", DataType::Utf8, true), Field::new(crate::counts::ROWS, DataType::Int64, false)]));
        let batch = |services: &[&str], rows: &[i64]| RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(services.to_vec())) as ArrayRef, Arc::new(Int64Array::from(rows.to_vec())) as ArrayRef]).unwrap();
        let all = summed(&schema, &[batch(&["b", "a"], &[2, 1]), batch(&["a", "c"], &[10, 5]), batch(&[], &[])]).unwrap();
        assert_eq!(lines(&[all]), ["a | 11", "b | 2", "c | 5"]);
        // Values with no counts beside them are each said once.
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("service", DataType::Utf8, true)]));
        let batch = |services: &[&str]| RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(services.to_vec())) as ArrayRef]).unwrap();
        assert_eq!(lines(&[summed(&schema, &[batch(&["b", "a"]), batch(&["a", "c"])]).unwrap()]), ["a", "b", "c"]);
    }

    #[tokio::test]
    async fn a_question_that_reads_a_table_twice_is_one_readers_whatever_its_plan() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-twice-{}", std::process::id()));
        let engine = reader(&dir).await;
        let late = format!("timestamp_ns > {}", time(2_240));
        // A table may plan one reading of it as several scans, so a plan does not say that its question
        // reads a table twice. Each of these plans has a place to cut, taken as the plan of a question
        // that reads the table once; and the last, cut there, would keep five rows of the ten.
        let (once, _) = planned(&engine, "select body from logs", None).await;
        for sql in [
            format!("select body from logs where {late} union all select body from logs where service_name = 'svc-1'"),
            "select count(*) as n from (select body from logs union all select body from logs)".to_string(),
            "(select body from logs limit 5) union all (select body from logs limit 5)".to_string(),
        ] {
            for share in parts(2, GRAINS[1]) {
                let (question, plan) = planned(&engine, &sql, Some(&share)).await;
                assert!(cut_of(&once, &plan).unwrap().is_some(), "{sql}: no place to cut, taken as one reading:\n{}", words(&plan));
                assert!(cut_of(&question, &plan).unwrap().is_none(), "{sql}");
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The rows `plan` gives, dealt again among four streams, a quarter of
    /// them each. A table as small as the tests' comes to a plan in whichever
    /// of its streams asks first, and may come all in one.
    async fn in_four(engine: &Engine, plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let schema = plan.schema();
        let batches = datafusion::physical_plan::collect(plan.clone(), engine.ctx.task_ctx()).await.unwrap();
        let all = arrow::compute::concat_batches(&schema, &batches).unwrap();
        let quarter = all.num_rows().div_ceil(4);
        let streams: Vec<Vec<RecordBatch>> = (0..4).map(|at| vec![all.slice(at * quarter, quarter.min(all.num_rows() - at * quarter))]).collect();
        MemorySourceConfig::try_new_exec(&streams, schema, None).unwrap()
    }

    /// `plan`, over `rows` in the place of what it reads.
    fn over_rows(plan: &Arc<dyn ExecutionPlan>, rows: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let under = plan.children();
        match under.is_empty() {
            true => rows.clone(),
            false => replace_children_if_necessary(plan.clone(), under.into_iter().map(|under| over_rows(under, rows)).collect()).unwrap(),
        }
    }

    #[tokio::test]
    async fn rows_a_function_makes_are_a_second_table_and_the_question_one_readers() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-made-{}", std::process::id()));
        let engine = reader(&dir).await;
        let (once, _) = planned(&engine, "select body from logs", None).await;
        // What the function is given is worked out as the question's words are read, at this reader's own
        // instant and not the one the question was asked at: each part would have rows of its own made.
        // The plans do have a place to cut, taken as one reading of one table, as a join with rows the
        // question gives has; the question says a second table, and there is none.
        for sql in [
            "select made.value, count(*) as n, max(timestamp_ns) as last from logs cross join generate_series(1, 2) as made group by made.value",
            "select made.value, count(*) as n, max(timestamp_ns) as last from logs join generate_series(now() - interval '1 hour', now(), interval '30 minutes') as made on logs.timestamp < made.value group by made.value",
        ] {
            for share in parts(2, GRAINS[1]) {
                let (question, plan) = planned(&engine, sql, Some(&share)).await;
                assert!(cut_of(&once, &plan).unwrap().is_some(), "{sql}: no place to cut, taken as one reading of one table:\n{}", words(&plan));
                assert!(cut_of(&question, &plan).unwrap().is_none(), "{sql}");
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_reader_hands_each_group_on_once_and_a_sort_as_one_stream() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-handed-{}", std::process::id()));
        let engine = reader(&dir).await;
        // At the grain that deals a file's row groups, where a part's plan reads the table in many streams.
        let share = &parts(1, GRAINS[1])[0];
        // Every stream of an aggregate's first step says each group it met: three groups, in each of four
        // streams. What a reader hands on says each once, and its states are still states.
        let frame = asked(&engine, "select service_name, count(*) as n, max(length(body)) as longest from logs group by service_name").await;
        let whole = sorted(given(&engine, planned_of(&frame, None).await.unwrap().1).await);
        let (question, plan) = planned_of(&frame, Some(share)).await.unwrap();
        let cut = cut_of(&question, &plan).unwrap().expect("a place to cut");
        assert_eq!(cut.kind(), Kind::States);
        assert!(cut.below().output_partitioning().partition_count() > 1, "{}", words(cut.below()));
        let rows = in_four(&engine, &leaves(cut.below())[0]).await;
        let groups = |rows: &[String]| sorted(rows.iter().map(|row| row.split(" | ").next().unwrap().to_string()).collect());
        let as_it_stands = given(&engine, over_rows(cut.below(), &rows)).await;
        assert_eq!(as_it_stands.len(), 12, "{as_it_stands:?}");
        // Made twice, to be run twice: a plan that deals rows by their group is run once.
        let (handed, again) = (over_rows(&cut.given(4).unwrap(), &rows), over_rows(&cut.given(4).unwrap(), &rows));
        assert_eq!(groups(&given(&engine, handed.clone()).await), ["svc-0", "svc-1", "svc-2"], "{}", words(&handed));
        assert_eq!(sorted(given(&engine, cut.over(again).unwrap()).await), whole);
        // A sort's streams are handed on as one, in the sort's order, cut to the rows it keeps. How many
        // rows its streams keep between them, as they stand, is not told: each leaves out what another
        // has already kept better than.
        let frame = asked(&engine, "select body from logs order by body desc limit 3").await;
        let whole = given(&engine, planned_of(&frame, None).await.unwrap().1).await;
        let (question, plan) = planned_of(&frame, Some(share)).await.unwrap();
        let cut = cut_of(&question, &plan).unwrap().expect("a place to cut");
        assert_eq!(cut.kind(), Kind::Sorted);
        assert!(cut.below().output_partitioning().partition_count() > 1, "{}", words(cut.below()));
        let rows = in_four(&engine, &leaves(cut.below())[0]).await;
        let handed = over_rows(&cut.given(4).unwrap(), &rows);
        assert_eq!(handed.output_partitioning().partition_count(), 1, "{}", words(&handed));
        assert_eq!((whole.len(), given(&engine, handed).await), (3, whole.clone()));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_sort_that_keeps_a_few_rows_of_each_stream_is_cut_only_under_a_merge_that_keeps_no_more() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-few-{}", std::process::id()));
        let engine = reader(&dir).await;
        // Made of a reader's own rows, in several streams: no plan a reader makes today keeps a few rows of
        // each stream and merges more of them, or none.
        let (question, rows) = planned(&engine, "select timestamp_ns, body from logs", Some(&parts(2, GRAINS[1])[0])).await;
        assert!(rows.output_partitioning().partition_count() > 1, "{}", words(&rows));
        let by = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("timestamp_ns", 0)))]).expect("an order");
        let sort = |kept: Option<usize>| -> Arc<dyn ExecutionPlan> { Arc::new(SortExec::new(by.clone(), rows.clone()).with_fetch(kept).with_preserve_partitioning(true)) };
        let merged = |kept: Option<usize>, sort: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> { Arc::new(SortPreservingMergeExec::new(by.clone(), sort).with_fetch(kept)) };
        let cut = |plan: Arc<dyn ExecutionPlan>| cut_of(&question, &plan).unwrap().map(|cut| cut.kind());
        // Five rows of each stream, and nothing over them that keeps five of them all: so many rows a
        // stream are one reader's streams and no others'.
        assert_eq!(cut(Arc::new(CoalescePartitionsExec::new(sort(Some(5))))), None);
        assert_eq!(cut(merged(None, sort(Some(5)))), None);
        assert_eq!(cut(merged(Some(9), sort(Some(5)))), None);
        // Under a merge that keeps no more than each stream does, the sort is the place; so is one that
        // keeps every row.
        assert_eq!(cut(merged(Some(5), sort(Some(5)))), Some(Kind::Sorted));
        assert_eq!(cut(merged(Some(3), sort(Some(5)))), Some(Kind::Sorted));
        assert_eq!(cut(merged(None, sort(None))), Some(Kind::Sorted));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The first step of the aggregate in `plan`.
    fn first_step(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        match plan.downcast_ref::<AggregateExec>() {
            Some(step) if *step.mode() == AggregateMode::Partial => Some(plan.clone()),
            _ => plan.children().into_iter().find_map(first_step),
        }
    }

    #[tokio::test]
    async fn an_aggregate_over_rows_dealt_by_their_group_is_cut_and_its_parts_dealt_so_again() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-by-group-{}", std::process::id()));
        let engine = reader(&dir).await;
        let frame = asked(&engine, "select service_name, count(*) as n, max(length(body)) as longest from logs group by service_name").await;
        let (question, whole) = planned_of(&frame, None).await.unwrap();
        let whole = sorted(given(&engine, whole).await);
        assert_eq!(whole.len(), 3);
        // Made of a reader's own plan: its rows dealt among four streams by the group they are of, under
        // an aggregate in two steps with nothing between them, or in one. DataFusion plans both where
        // rows come dealt so, and a table's do not today.
        let step = |first: &AggregateExec, mode: AggregateMode, input: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            let (by, filters) = match mode {
                AggregateMode::FinalPartitioned => (first.group_expr().as_final(), vec![None; first.aggr_expr().len()]),
                _ => (first.group_expr().clone(), first.filter_expr().to_vec()),
            };
            Arc::new(AggregateExec::try_new(mode, by, first.aggr_expr().to_vec(), filters, input, first.input_schema()).unwrap())
        };
        let dealt_by_group = |plan: &Arc<dyn ExecutionPlan>, one_step: bool| -> Arc<dyn ExecutionPlan> {
            let found = first_step(plan).expect("an aggregate's first step");
            let first = found.downcast_ref::<AggregateExec>().expect("an aggregate");
            let dealt: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(first.input().clone(), Partitioning::Hash(first.group_expr().input_exprs(), 4)).unwrap());
            match one_step {
                true => step(first, AggregateMode::SinglePartitioned, dealt),
                false => step(first, AggregateMode::FinalPartitioned, step(first, AggregateMode::Partial, dealt)),
            }
        };
        for one_step in [false, true] {
            for handed in [false, true] {
                let mut cuts = Vec::new();
                for share in parts(3, GRAINS[1]) {
                    let plan = dealt_by_group(&planned_of(&frame, Some(&share)).await.unwrap().1, one_step);
                    if !one_step {
                        // The first step's streams each hold all of a group, and the last counts on it.
                        assert!(matches!(first_step(&plan).expect("a first step").output_partitioning(), Partitioning::Hash(_, 4)), "{}", words(&plan));
                    }
                    let cut = cut_of(&question, &plan).unwrap().unwrap_or_else(|| panic!("no place to cut:\n{}", words(&plan)));
                    assert_eq!(cut.kind(), Kind::States);
                    cuts.push(cut);
                }
                let crossing: Vec<Arc<dyn ExecutionPlan>> = cuts.iter().map(|cut| if handed { cut.given(4).unwrap() } else { cut.below().clone() }).collect();
                let plan = cuts.remove(0).over(UnionExec::try_new(crossing).unwrap()).unwrap();
                assert_eq!(sorted(given(&engine, plan.clone()).await), whole, "in one step: {one_step}, handed on: {handed}\n{}", words(&plan));
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What `plan` gives, run by `engine`: its rows as they cross to another
    /// reader, with nothing of the plan they came of.
    async fn crossed(engine: &Engine, plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let schema = plan.schema();
        let batches = datafusion::physical_plan::collect(plan, engine.ctx.task_ctx()).await.unwrap();
        MemorySourceConfig::try_new_exec(&[batches], schema, None).unwrap()
    }

    #[tokio::test]
    async fn a_reader_of_one_stream_and_a_reader_of_many_answer_one_question_between_them() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-beside-{}", std::process::id()));
        made(&dir).await;
        let (many, one) = (opened(&dir, of_streams(4)).await, opened(&dir, of_streams(1)).await);
        let sql = "select service_name, count(*) as n, max(length(body)) as longest from logs group by service_name";
        let whole = sorted(given(&many, planned(&many, sql, None).await.1).await);
        assert_eq!(whole.len(), 3);
        for grain in GRAINS {
            // Part 0 by the reader of many streams, whose aggregate is in two steps; part 1 by the reader
            // of one, as a machine of one processor is, whose aggregate is one step.
            let shares = parts(2, grain);
            let (question, of_many) = planned(&many, sql, Some(&shares[0])).await;
            let (_, of_one) = planned(&one, sql, Some(&shares[1])).await;
            assert!(words(&of_many).contains("mode=Partial") && words(&of_one).contains("mode=Single"), "{}\n{}", words(&of_many), words(&of_one));
            let (first, second) = (cut_of(&question, &of_many).unwrap().expect("a place to cut"), cut_of(&question, &of_one).unwrap().expect("a place to cut"));
            assert_eq!(first.reads(), second.reads());
            assert!(shares[0].holds_to(&shares[1].terms()).is_ok(), "[{}] and [{}]", shares[0].terms(), shares[1].terms());
            // What each hands on, run by its own reader, under the last steps of the one and of the other.
            let handed = [crossed(&many, first.given(4).unwrap()).await, crossed(&one, second.given(1).unwrap()).await];
            let together = || -> Arc<dyn ExecutionPlan> { UnionExec::try_new(handed.to_vec()).unwrap() };
            assert_eq!(sorted(given(&many, first.over(together()).unwrap()).await), whole, "asked of the reader of many streams, at {grain:?}");
            assert_eq!(sorted(given(&one, second.over(together()).unwrap()).await), whole, "asked of the reader of one stream, at {grain:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // On tables that are there already.

    /// What a plan gave: how many rows, a sum of them that is the same in
    /// whatever order they come, and the rows themselves while they are
    /// few, each with the values it is ordered by.
    struct Gave {
        rows: u64,
        sum: u64,
        lines: Option<Vec<(String, String)>>,
        seconds: f64,
    }

    /// `plan` run, every stream of it at once, for no longer than `within`;
    /// no more than `most` rows are held. `keys` are the columns the answer
    /// is ordered by.
    async fn gave(plan: Arc<dyn ExecutionPlan>, context: Arc<TaskContext>, keys: &[usize], most: usize, within: Duration) -> std::result::Result<Gave, String> {
        let began = Instant::now();
        let mut streams = tokio::task::JoinSet::new();
        for stream in 0..plan.output_partitioning().partition_count() {
            let (plan, context, keys) = (plan.clone(), context.clone(), keys.to_vec());
            streams.spawn(async move {
                let mut batches = plan.execute(stream, context)?;
                let (mut rows, mut sum, mut held) = (0u64, 0u64, Some(Vec::new()));
                while let Some(batch) = batches.next().await {
                    let batch = batch?;
                    let by = match keys.is_empty() {
                        true => vec![String::new(); batch.num_rows()],
                        false => lines(&[batch.project(&keys)?]),
                    };
                    for (line, by) in lines(&[batch]).into_iter().zip(by) {
                        rows += 1;
                        sum = sum.wrapping_add(line.bytes().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)));
                        if held.as_ref().is_some_and(|held| held.len() >= most) {
                            held = None;
                        }
                        if let Some(held) = &mut held {
                            held.push((by, line));
                        }
                    }
                }
                Ok::<_, DataFusionError>((stream, rows, sum, held))
            });
        }
        let all = async {
            let mut ended = Vec::new();
            while let Some(stream) = streams.join_next().await {
                ended.push(stream.map_err(|err| err.to_string())?.map_err(|err| err.to_string())?);
            }
            Ok::<_, String>(ended)
        };
        let mut ended = match tokio::time::timeout(within, all).await {
            Ok(ended) => ended?,
            Err(_) => return Err(format!("not answered within {} s", within.as_secs())),
        };
        ended.sort_by_key(|(stream, ..)| *stream);
        let (mut rows, mut sum, mut lines) = (0u64, 0u64, Some(Vec::new()));
        for (_, of_rows, of_sum, held) in ended {
            (rows, sum) = (rows + of_rows, sum.wrapping_add(of_sum));
            lines = match (lines, held) {
                (Some(mut lines), Some(held)) if lines.len() + held.len() <= most => {
                    lines.extend(held);
                    Some(lines)
                }
                _ => None,
            };
        }
        Ok(Gave { rows, sum, lines, seconds: began.elapsed().as_secs_f64() })
    }

    /// The order a question says for its answer.
    enum Order {
        /// None: its rows come as they come.
        Unsaid,
        /// By these of its columns.
        By(Vec<usize>),
        /// By what is not among its columns.
        ByOthers,
    }

    /// The order `question` says for its answer, and whether it keeps a
    /// count of rows and no more.
    fn order_of(question: &LogicalPlan) -> (Order, bool) {
        let (mut node, mut kept, mut columns_as_sorted) = (question, false, true);
        loop {
            match node {
                LogicalPlan::Projection(above) => (node, columns_as_sorted) = (above.input.as_ref(), false),
                LogicalPlan::SubqueryAlias(above) => node = above.input.as_ref(),
                LogicalPlan::Limit(above) => (node, kept) = (above.input.as_ref(), true),
                LogicalPlan::Sort(sort) => {
                    let keys: Option<Vec<usize>> = sort
                        .expr
                        .iter()
                        .map(|by| match &by.expr {
                            datafusion::logical_expr::Expr::Column(column) if columns_as_sorted => sort.input.schema().index_of_column(column).ok(),
                            _ => None,
                        })
                        .collect();
                    return (keys.map_or(Order::ByOthers, Order::By), kept || sort.fetch.is_some());
                }
                _ => return (Order::Unsaid, kept),
            }
        }
    }

    /// Whether what the parts gave together is what the whole plan gave,
    /// and how it was told.
    fn held_to(whole: &Gave, parts: &Gave, order: &Order, kept: bool) -> (bool, String) {
        if whole.rows != parts.rows {
            return (false, format!("{} rows where the whole plan gives {}", parts.rows, whole.rows));
        }
        let whichever = kept && matches!(order, Order::Unsaid);
        let (Some(a), Some(b)) = (&whole.lines, &parts.lines) else {
            return match (whichever, whole.sum == parts.sum) {
                (true, _) => (true, "as many rows, whichever came first".to_string()),
                (false, true) => (true, "as many rows, and the same sum of them".to_string()),
                (false, false) => (false, "as many rows, and another sum of them".to_string()),
            };
        };
        if a == b {
            return (true, "the same rows in the same order".to_string());
        }
        let rows = |lines: &[(String, String)]| sorted(lines.iter().map(|(_, line)| line.clone()).collect());
        let keys = |lines: &[(String, String)]| lines.iter().map(|(by, _)| by.clone()).collect::<Vec<_>>();
        match order {
            Order::Unsaid if whichever => (true, "as many rows, whichever came first".to_string()),
            Order::Unsaid => match rows(a) == rows(b) {
                true => (true, "the same rows in another order, where none is said".to_string()),
                false => (false, "other rows".to_string()),
            },
            Order::By(_) if keys(a) != keys(b) => (false, "other values of what the answer is ordered by".to_string()),
            Order::By(_) if rows(a) == rows(b) => (true, "the same rows, in another order among those that are equal in what the answer is ordered by".to_string()),
            Order::By(_) => {
                // An answer that keeps a count of rows keeps whichever of those equal to its last.
                let last = a.last().map(|(by, _)| by.clone()).unwrap_or_default();
                let before = |lines: &[(String, String)]| sorted(lines.iter().filter(|(by, _)| *by != last).map(|(_, line)| line.clone()).collect());
                match kept && before(a) == before(b) {
                    true => (true, "the same rows, but for which are kept of those equal to the last in what the answer is ordered by".to_string()),
                    false => (false, "other rows with the same values of what the answer is ordered by".to_string()),
                }
            }
            Order::ByOthers => (false, format!("another order, by what is not among the columns; the same rows: {}", rows(a) == rows(b))),
        }
    }

    /// Questions of a table that is there already, each planned as 1, 2, 3
    /// and 7 parts by this one reader and the parts' answer held to the
    /// whole plan's. Nothing is written to the table, and nothing is
    /// registered anywhere.
    ///
    /// `SIGLAKE_PARTS_TABLE` is the table, as `name=location`, under the
    /// name the questions call it by. `SIGLAKE_PARTS_QUESTIONS` is a file
    /// of them: a JSON list of objects with an `id` and the `sql`.
    /// `SIGLAKE_PARTS_OUT` is a file a line of JSON is added to for each:
    /// where its plan is cut, how many rows it gave whole and in parts, and
    /// what came of it (`outcome`: `equal` or `differs` where the two were
    /// compared, `no cut`, `the whole plan failed`, `failed`), with the first
    /// rows of the whole plan's answer. `SIGLAKE_PARTS_ONLY` names the ids to
    /// ask, where not all. An answer of more rows than
    /// `SIGLAKE_PARTS_MOST_ROWS` (200,000) is held by the count of its rows
    /// and a sum of them; a whole plan that has not answered within
    /// `SIGLAKE_PARTS_MOST_SECONDS` (300) is not held to anything, nor is
    /// one given up for needing more memory than `SIGLAKE_PARTS_MOST_BYTES`
    /// (no most, unless told), which is what the questions may hold.
    ///
    /// With `SIGLAKE_PARTS_WHOLE_AT`, the location of a table at rest that
    /// is the table as it was at an earlier version (that version being its
    /// newest): the whole plan is of that table, by a reader of its own, and
    /// the parts are planned of the table itself, which their reader holds
    /// at a later version, each told the earlier one. A line then says the
    /// version the parts were told (`at`) and the one their reader holds
    /// (`held`).
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "reads the table SIGLAKE_PARTS_TABLE names"]
    async fn the_parts_of_questions_of_a_table_that_is_there_answer_as_the_whole_plan() {
        let said = |name: &str| std::env::var(name).ok().filter(|said| !said.trim().is_empty());
        let table = said("SIGLAKE_PARTS_TABLE").expect("SIGLAKE_PARTS_TABLE: the table, as name=location");
        let (name, location) = table.split_once('=').expect("SIGLAKE_PARTS_TABLE: name=location");
        let questions = std::fs::read_to_string(said("SIGLAKE_PARTS_QUESTIONS").expect("SIGLAKE_PARTS_QUESTIONS: a file of questions")).unwrap();
        let questions: Vec<serde_json::Value> = serde_json::from_str(&questions).expect("a JSON list of questions");
        let only: Option<Vec<String>> = said("SIGLAKE_PARTS_ONLY").map(|only| only.split(',').map(|id| id.trim().to_string()).collect());
        let most: usize = said("SIGLAKE_PARTS_MOST_ROWS").map_or(200_000, |most| most.parse().expect("SIGLAKE_PARTS_MOST_ROWS: a count of rows"));
        let within = Duration::from_secs(said("SIGLAKE_PARTS_MOST_SECONDS").map_or(300, |most| most.parse().expect("SIGLAKE_PARTS_MOST_SECONDS: seconds")));
        let mut out = said("SIGLAKE_PARTS_OUT").map(|out| std::fs::OpenOptions::new().create(true).append(true).open(out).unwrap());
        let bytes: usize = said("SIGLAKE_PARTS_MOST_BYTES").map_or(0, |most| most.parse().expect("SIGLAKE_PARTS_MOST_BYTES: bytes"));
        let engine = Engine::with_catalog(&[(name.to_string(), location.to_string())], &Options { questions_memory_bytes: bytes, ..Options::default() }, None).unwrap();
        let earlier = said("SIGLAKE_PARTS_WHOLE_AT").map(|location| Engine::with_catalog(&[(name.to_string(), location)], &Options { questions_memory_bytes: bytes, ..Options::default() }, None).unwrap());
        let mut differing = Vec::new();
        for question in &questions {
            let (id, sql) = (question["id"].as_str().expect("a question's id"), question["sql"].as_str().expect("a question's sql"));
            if only.as_ref().is_some_and(|only| !only.iter().any(|only| only == id)) {
                continue;
            }
            let mut line = serde_json::json!({"id": id, "sql": sql, "table": location});
            let ended = async {
                engine.load_named(sql).await.map_err(|err| format!("{err:#}"))?;
                let frame = engine.asked(sql, None).await.map_err(|err| err.to_string())?;
                // The whole plan: this reader's own, or the plan of the reader of the table as it was.
                let (of_whole, whole_frame) = match &earlier {
                    Some(earlier) => {
                        earlier.load_named(sql).await.map_err(|err| format!("{err:#}"))?;
                        (earlier, earlier.asked(sql, None).await.map_err(|err| err.to_string())?)
                    }
                    None => (&engine, frame.clone()),
                };
                let (question, whole) = planned_of(&whole_frame, None).await.map_err(|err| err.to_string())?;
                // Every part is asked at the instant the whole plan was, and at the versions the first
                // read: or, of the table as it was, at the version that one is at.
                let asked_at: SystemTime = whole_frame.clone().into_parts().0.execution_props().query_execution_start_time.map_or_else(SystemTime::now, SystemTime::from);
                let first = Share::new(0, 1, asked_at, BTreeMap::new()).map_err(|err| err.to_string())?;
                planned_of(&frame, Some(&first)).await.map_err(|err| err.to_string())?;
                let told = match &earlier {
                    Some(earlier) => {
                        let (at, held) = (earlier.tables()[0].1.snapshot().expect("the table as it was, read").0, engine.tables()[0].1.snapshot().expect("the table, read").0);
                        (line["at"], line["held"]) = (at.into(), held.into());
                        first.versions().into_keys().map(|table| (table, at)).collect()
                    }
                    None => first.versions(),
                };
                let mut plans = Vec::new();
                let mut terms = String::new();
                for of in [1usize, 2, 3, 7] {
                    let shares: Vec<Arc<Share>> = (0..of).map(|at| Share::new(at, of, asked_at, told.clone())).collect::<Result<_>>().map_err(|err| err.to_string())?;
                    plans.push((of, in_parts(&frame, &shares, of % 2 == 1).await.map_err(|err| err.to_string())?));
                    if of == 1 {
                        terms = shares[0].terms();
                    }
                }
                let cuts: Vec<Option<(Kind, &str)>> = plans.iter().map(|(_, cut)| cut.as_ref().map(|(kind, reads, _)| (*kind, reads.as_str()))).collect();
                if cuts.iter().any(|cut| *cut != cuts[0]) {
                    return Err(format!("cut otherwise as more parts or fewer: {cuts:?}"));
                }
                match cuts[0] {
                    Some((kind, reads)) => (line["cut"], line["reads"], line["terms"]) = (kind.to_string().into(), reads.into(), terms.into()),
                    None => line["cut"] = "none".into(),
                }
                let (order, kept) = order_of(&question);
                let keys = match &order {
                    Order::By(keys) => keys.clone(),
                    _ => Vec::new(),
                };
                // The whole plan is run where there is no cut too: its rows are then all there is to say.
                let whole = match gave(whole, of_whole.ctx.task_ctx(), &keys, most, within).await {
                    Ok(whole) => whole,
                    Err(why) => {
                        line["whole"] = serde_json::json!({"failed": why});
                        return Ok("the whole plan failed");
                    }
                };
                let shown: Option<Vec<&String>> = whole.lines.as_ref().map(|lines| lines.iter().take(3).map(|(_, line)| line).collect());
                line["whole"] = serde_json::json!({"rows": whole.rows, "seconds": whole.seconds, "first": shown});
                if cuts[0].is_none() {
                    return Ok("no cut");
                }
                let mut same = true;
                for (of, plan) in plans {
                    let (_, _, plan) = plan.expect("a cut");
                    let (held, how, rows, seconds) = match gave(plan, engine.ctx.task_ctx(), &keys, most, within * 4).await {
                        Ok(parts) => {
                            let (held, how) = held_to(&whole, &parts, &order, kept);
                            (held, how, Some(parts.rows), Some(parts.seconds))
                        }
                        Err(why) => (false, why, None, None),
                    };
                    same &= held;
                    line[format!("parts_{of}")] = serde_json::json!({"same": held, "how": how, "rows": rows, "seconds": seconds});
                }
                Ok(if same { "equal" } else { "differs" })
            };
            // What came of it: the parts' answer compared with the whole plan's and equal, or not; no
            // cut to compare at; no answer of the whole plan to compare with; or no plan at all.
            let outcome = match ended.await {
                Ok(outcome) => outcome,
                Err(why) => {
                    line["failed"] = why.into();
                    "failed"
                }
            };
            line["outcome"] = outcome.into();
            if matches!(outcome, "differs" | "failed") {
                differing.push(line.to_string());
            }
            println!("{line}");
            if let Some(out) = &mut out {
                use std::io::Write as _;
                writeln!(out, "{line}").unwrap();
            }
        }
        assert!(differing.is_empty(), "{} of the questions were not answered in parts as whole:\n{}", differing.len(), differing.join("\n"));
    }

    /// What it costs a reader to read a version of a table that is there
    /// already beside the one it holds, READ ONLY. `SIGLAKE_PARTS_TABLE` is
    /// the table, as `name=location`, and `SIGLAKE_PARTS_VERSION` the
    /// version. A line of JSON is printed: the seconds and the requests of
    /// the reader's own first read of the table; of a part planned at the
    /// version the reader holds, which ranks that version's files; of the
    /// first part planned at the version told, which reads its list and
    /// ranks its files; and of a second, which does neither. With the terms
    /// of each, which say how many files the version lists.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "reads the table SIGLAKE_PARTS_TABLE names"]
    async fn what_a_version_read_beside_the_one_held_costs() {
        let said = |name: &str| std::env::var(name).ok().filter(|said| !said.trim().is_empty());
        let table = said("SIGLAKE_PARTS_TABLE").expect("SIGLAKE_PARTS_TABLE: the table, as name=location");
        let (name, location) = table.split_once('=').expect("SIGLAKE_PARTS_TABLE: name=location");
        let version: u64 = said("SIGLAKE_PARTS_VERSION").expect("SIGLAKE_PARTS_VERSION: a version").parse().expect("SIGLAKE_PARTS_VERSION: a version");
        let engine = Engine::with_catalog(&[(name.to_string(), location.to_string())], &Options::default(), None).unwrap();
        let logs = engine.tables()[0].1.clone();
        let (started, before) = (Instant::now(), engine.reads.snapshot());
        logs.load().await.unwrap();
        let mut line = serde_json::json!({"table": location, "own_read": {"seconds": started.elapsed().as_secs_f64(), "requests": engine.reads.snapshot().0 - before.0, "bytes": engine.reads.snapshot().1 - before.1}});
        let held = logs.snapshot().unwrap().0;
        (line["held"], line["told"]) = (held.into(), version.into());
        let own = Share::new(0, 4, SystemTime::now(), BTreeMap::new()).unwrap();
        let started = Instant::now();
        logs.part_of(&own).await.unwrap();
        line["a_part_at_the_version_held"] = serde_json::json!({"seconds": started.elapsed().as_secs_f64(), "terms": own.terms()});
        let named = own.versions().into_keys().next().unwrap();
        for what in ["the_first_part_at_the_version_told", "the_second"] {
            let share = Share::new(1, 4, SystemTime::now(), BTreeMap::from([(named.clone(), version)])).unwrap();
            let (started, before) = (Instant::now(), engine.reads.snapshot());
            logs.part_of(&share).await.unwrap();
            line[what] = serde_json::json!({"seconds": started.elapsed().as_secs_f64(), "requests": engine.reads.snapshot().0 - before.0, "bytes": engine.reads.snapshot().1 - before.1, "terms": share.terms()});
        }
        println!("{line}");
    }
}
