//! What a question answered by several readers together stands on, each
//! reader for a part of the tables' rows. A reader answers a part that is
//! sent to it, where it was told that it has peers ([`Peers`], [`Sent`]),
//! and asks its peers for the parts of its own questions where it was told
//! who they are ([`crate::asking`]). A reader that was told neither plans
//! and answers no question through anything here.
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
//! **Putting the parts together** ([`Gathering`]) is the one way to what is
//! above a cut: it takes each part with its number, its terms, the words of
//! its cut and what it gives, refuses a part on other terms, cut elsewhere
//! or come twice, and has no plan of the answer until every part has come.
//!
//! **The questions left to one reader** ([`alone`], [`answered_whole`]).
//! A part costs what one reader's plan does not where every row found
//! crosses from the reader that found it to the reader that was asked (a
//! sort that keeps every row, rows with nothing to stop at, a window over
//! the rows), and gains nothing where a few rows of the table answer (the
//! latest rows, a count of rows to stop at). Those are told from the
//! question as it is asked, before any plan is made, and are left to the
//! reader that was asked. Where the question tells nothing, its table's
//! rows being set against rows given in it, the cut of the asked reader's
//! own part tells the same ([`Cut::alone`]). One row of a whole table (how many rows, between
//! which times) is planned whole first: where that plan reads nothing it
//! is the answer, which no part's plan is.
//!
//! **The term packs under a part** ([`crate::provider`]). The packs and
//! their tallies are asked when a question asks a fourth of the table's
//! files or more. For the tallies a part is held to the files the whole
//! question counts and not to its own, so the parts of a question ask the
//! tallies where one reader would: a tally is small, a reader keeps it,
//! and it answers for every file its pack was gathered from. For the packs
//! a part is held to its own files, as any question is: a pack answers
//! with a term's rows in every file, each part that asked it would read
//! all of that, and n parts read it n times.
//!
//! **A part that is sent** ([`Sent`]). A reader that was told it has peers
//! takes, beside the words of a question, which part of it to answer: the
//! part and of how many, the instant the question was asked, the versions its
//! tables are to be read at, each with the list of its files, and the
//! build that asks. Of the lane the whole question is of it is told
//! nothing: it tells that from the part it plans
//! ([`crate::lanes::Lanes::class_among`]). It answers
//! with what its part gives at the cut ([`Cut::given`]) and says beside
//! the columns the terms it planned on and the words of its cut, for the
//! reader that asked to hold to its own. A part it will not answer it
//! refuses in words that begin alike ([`REFUSED`]), which a reader that
//! asks tells from a failure: asked by another build, at a version the
//! store no longer has or at another list of one, or of a plan with no
//! place to cut. Only readers of one deployment ask one another: each
//! shows the other that it was started with the deployment's secret
//! ([`Peers`]) before anything of a question is said, and what is said then
//! is sealed ([`crate::door`]).
//!
//! What is not known: rows chosen by a filter with nothing to stop at are
//! left to one reader although their scan, divided, might gain where few
//! rows are found; and the rows of a part are trusted to come in the
//! sort's order where the cut is a sort.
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
//!   sort keeps if it keeps a few, and they are merged and cut once. A
//!   part of a sort that keeps a few reads by its share of a scan's
//!   streams ([`Cut::begun_as_one_of`]);
//! * the counts the indexes give by a column's values or by the minute
//!   ([`crate::counts`]), which are added up by their values.
//!
//! A plan with no such place has no cut, and is one reader's: a join of two
//! tables, a table read twice, a limit under an aggregate, an aggregate that
//! stops at a count of groups, a limit within a limit, rows left out of the
//! start of an answer that is in no order. What is above the cut (a HAVING,
//! a second aggregate, a window, the limit) is run once, over what was put
//! together.
//!
//! A reader that asks leaves some questions to itself though they have a
//! cut, for what they cost in parts ([`alone`], [`alone_as_arranged`],
//! [`Cut::alone`]).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::{ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow::datatypes::{DataType, FieldRef, SchemaRef};
use arrow::row::{RowConverter, SortField};
use datafusion::catalog::Session;
use datafusion::common::alias::AliasGenerator;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::utils::memory::get_record_batch_memory_size;
use datafusion::common::{DFSchema, JoinType};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::source_as_provider;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::function::StateFieldsArgs;
use datafusion::logical_expr::{Aggregate, Expr, ExprSchemable, LogicalPlan, TableScan};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{replace_children_if_necessary, EmissionType};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning, PlanProperties};
use futures::StreamExt;
use object_store::path::Path;

use crate::door::Door;

/// What a refusal of a part says first, wherever it is said.
pub(crate) const REFUSED: &str = "a part of the question was refused";

/// A part that is not answered as it was asked, and is nobody's failure:
/// told from one by this type wherever it is among an error's causes.
#[derive(Debug)]
pub(crate) struct Refused(String);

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
pub(crate) const MOST_PARTS: usize = 4096;

/// How much longer a part may take than its question has left. The reader
/// that was asked the question is the one that says its time is over, and
/// it lets go of every part then; a part's own time is for a reader that
/// asked and is gone without a word. So a part is told the time its
/// question has left and this much more ([`crate::asking::Asks::ask`]),
/// and the reader that answers it gives a part this much more than a
/// question of its own: more than a reader takes to say that a question's
/// time is over ([`crate::server::LATE`]), and to be heard a network's hop
/// away. Without it the two times are over within a millisecond of each
/// other, and by which came first the question's reader was told `time` by
/// its peer or let go of it.
pub const PART_OVER: Duration = Duration::from_secs(1);

/// How far apart the clocks of two readers of one deployment may be for
/// one to answer the other's parts ([`Sent::asked_lately`]).
pub(crate) const CLOCKS_APART: Duration = Duration::from_secs(5);

/// A table as readers name it to one another: not where it is, which is
/// not every asker's to know. The same on every reader of every build.
pub(crate) fn named(location: &str) -> String {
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

/// A version of a table as a question is asked at it: its number, how many
/// files it lists, and the digest of the list ([`Ranked`]). The reader
/// that asks tells every part all three, so that a reader whose list of
/// that version's files is another list refuses its part when its plan
/// first reads the table, before anything is asked of the store for it: the
/// parts are told from one list, and a version's list comes to a reader one
/// of several ways.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct At {
    pub(crate) version: u64,
    pub(crate) files: usize,
    pub(crate) list: u64,
}

impl fmt::Display for At {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} of {} files {:016x}", self.version, self.files, self.list)
    }
}

impl Ranked {
    /// The bytes the ranking asks of the allocator, for a test that
    /// measures what a kept version holds: the table of ranks as its
    /// capacity is, and the names in it.
    #[cfg(test)]
    pub(crate) fn asks_of_the_allocator(&self) -> usize {
        self.ranks.capacity() * (std::mem::size_of::<(Path, usize)>() + 1) + self.ranks.keys().map(|name| AsRef::<str>::as_ref(name).len()).sum::<usize>()
    }

    /// The bytes that the table of the ranks of `files` files takes, but for
    /// their names: eight places for every seven files, and as many as the
    /// next power of two, each with a byte beside it.
    pub(crate) fn table_of(files: usize) -> usize {
        (files * 8).div_ceil(7).next_power_of_two() * (std::mem::size_of::<(Path, usize)>() + 1)
    }

    /// The version these are the files of, as a question is asked at it.
    pub(crate) fn at(&self, version: u64) -> At {
        At { version, files: self.files, list: self.list }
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
/// takes a share of its own: it is told to one session, once
/// ([`Share::told_to`]), and keeps what the plan made there was made on,
/// for its terms. A table it has read at one version it does not read at
/// another: planned with again in that session once the reader has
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
    told: BTreeMap<String, At>,
    seen: Arc<Mutex<Seen>>,
}

/// What a reader that asks for a part, or is asked for one, does with it:
/// each plans its part with these ([`made`]).
impl Share {
    /// Part `part` of `of`, counted from 0, of a question asked at the
    /// instant `asked`, with the versions the tables are to be read at, by
    /// their names among readers, where that is said: each with the list
    /// of its files as the reader that asks holds it ([`At`]).
    pub(crate) fn new(part: usize, of: usize, asked: SystemTime, told: BTreeMap<String, At>) -> Result<Arc<Share>> {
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
    ///
    /// A share is told to one session, once. Told to a second it is
    /// refused: what a plan made there dealt would be said with what the
    /// first dealt, and the time zone said would be the second's, so its
    /// terms would be of neither planning.
    pub(crate) fn told_to(self: &Arc<Self>, mut state: SessionState) -> Result<SessionState> {
        {
            let mut seen = self.seen.lock().expect(SEEN);
            if seen.zone.is_some() {
                return Err(refused("a part of a question is planned in one session, once, and this one was told to a session before"));
            }
            seen.zone = Some(format!("{:?}", state.config().options().execution.time_zone));
        }
        state.config_mut().set_extension(self.clone());
        let stamped = state.execution_props_mut();
        stamped.query_execution_start_time = Some(self.asked.into());
        stamped.alias_generator = Arc::new(AliasGenerator::new());
        Ok(state)
    }

    /// The versions the part's tables were read at, by their names among
    /// readers, each with the list of its files as this reader holds it:
    /// what a reader that has planned a part can tell the readers of the
    /// other parts.
    #[cfg(test)]
    pub(crate) fn versions(&self) -> BTreeMap<String, At> {
        self.seen.lock().expect(SEEN).tables.iter().map(|(table, read)| (table.clone(), read.ranked.at(read.version))).collect()
    }

    /// The terms the part was planned on, in words: how many parts the
    /// rows are dealt among, the bytes a file is dealt by its row groups
    /// from and the bytes of a stretch of it, the instant the question was
    /// asked, the time zone of the session, each table read (the version it
    /// was read at, how many files that version lists and a digest of them,
    /// and how a scan dealt its rows), and each table whose version was
    /// told and that was not read. The part's own number is not among them:
    /// they are the same for every part of one question. The reader that
    /// asks holds every part's to its own, as it does the words of the cut
    /// ([`Cut::reads`]), where the parts are put together ([`Gathering`]).
    pub(crate) fn terms(&self) -> String {
        self.worded()
    }
}

impl Share {
    /// Refuses a part that was planned on other terms than this one's,
    /// `theirs` being that part's [`Share::terms`]: it is of another
    /// question, or of rows dealt otherwise, and its rows with this part's
    /// would be some twice and some not at all. The parts of a question
    /// are held to one another where they are put together, and nowhere
    /// else ([`Gathering::take`]).
    fn holds_to(&self, theirs: &str) -> Result<()> {
        let ours = self.worded();
        match ours == theirs {
            true => Ok(()),
            false => Err(refused(format!("the parts were planned on other terms: [{theirs}] and [{ours}]"))),
        }
    }

    fn with_grain(part: usize, of: usize, asked: SystemTime, told: BTreeMap<String, At>, whole_below: u64, stretch: u64) -> Result<Arc<Share>> {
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
            let dealt: Vec<String> = read.dealt.iter().map(Dealt::to_string).collect();
            terms.push(format!("{table}@{} by {}", read.ranked.at(read.version), if dealt.is_empty() { "nothing".to_string() } else { dealt.join(" and ") }));
        }
        for (table, at) in self.told.iter().filter(|(table, _)| !seen.tables.contains_key(*table)) {
            terms.push(format!("{table}@{} not read", at.version));
        }
        terms.join("; ")
    }

    /// The instant the question was asked, as the reader that asked says
    /// it: every part's `now()`, and what the version a part is told is
    /// held to ([`crate::provider`]).
    pub(crate) fn asked(&self) -> SystemTime {
        self.asked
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
        self.told.get(&named(location)).map(|at| at.version)
    }

    /// The part's own of the table at `location`, which this reader has
    /// read at `version`, `ranked` giving what the parts are told from of
    /// that version's files ([`Ranked`]): asked for when the plan first
    /// reads the table, and not where the part is refused for its version.
    /// Refused where the question was asked at another version: a part is
    /// of the rows the other parts leave, and they are told from one list
    /// of files. Refused where it was asked at this version and at another
    /// list of its files than this reader's ([`At`]): here, when the plan
    /// first reads the table, and not when the part has been run and its
    /// terms are held to the others'. Refused too where versions were told
    /// and this table's was not: it is a table the reader that asked does
    /// not read, or names otherwise, and nobody held its list of files to
    /// another's.
    pub(crate) fn table(&self, location: &str, version: u64, ranked: impl FnOnce() -> Arc<Ranked>) -> Result<Part> {
        let table = named(location);
        let told = self.told.get(&table);
        match told {
            Some(told) if told.version != version => return Err(refused(format!("a part was planned at version {version} of a table the question is asked at version {} of", told.version))),
            None if !self.told.is_empty() => return Err(refused("the question reads a table here that is not among the tables whose versions it was asked at")),
            _ => {}
        }
        let mut seen = self.seen.lock().expect(SEEN);
        match seen.tables.get(&table) {
            Some(read) if read.version != version => return Err(refused(format!("one part of a question read a table at version {} and at version {version}", read.version))),
            // Read already for this plan, by another scan.
            Some(_) => {}
            None => {
                let ranked = ranked();
                if let Some(told) = told.filter(|told| **told != ranked.at(version)) {
                    return Err(refused(format!("the question is asked at version {told} of a table, and this reader's list of that version is another: {}", ranked.at(version))));
                }
                seen.tables.insert(table.clone(), Read { version, ranked, dealt: BTreeSet::new() });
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
    /// The count of rows the question stops at, where the cut is of rows
    /// and the question has one.
    stops_at: Option<usize>,
}

/// What a reader that asks for the parts of a question, or is asked for
/// one, does with the cut of its plan.
impl Cut {
    /// Which of the places the plan is cut at.
    #[cfg(test)]
    pub(crate) fn kind(&self) -> Kind {
        self.kind
    }

    /// What the cut is, in words. Every reader makes its own plan of a
    /// question, and the plans of the parts must be one plan: two readers
    /// hold these words to one another before what they ran is put together.
    pub(crate) fn reads(&self) -> &str {
        &self.reads
    }

    /// What a reader runs of its part, as it stands in the part's plan.
    pub(crate) fn below(&self) -> &Arc<dyn ExecutionPlan> {
        &self.below
    }

    /// The order every part comes in, where the cut is a sort: what a part
    /// that comes from another reader is said to be in, in the plan of the
    /// answer ([`crate::asking::PartExec`]).
    pub(crate) fn order(&self) -> Option<&LexOrdering> {
        self.sorted.as_ref().map(|(by, _)| by)
    }

    /// Whether the cut is a sort that keeps a few rows. A part of one
    /// gives nothing until it has read all it reads, and then its few
    /// rows and its end, one after the other
    /// ([`crate::asking::Divided::at_their_ends`]).
    pub(crate) fn keeps_a_few(&self) -> bool {
        matches!(self.sorted, Some((_, Some(_))))
    }

    /// What the cut says of the question's cost in parts: whether it is
    /// one that is left to the reader it was asked of, and why. The rules
    /// are [`alone`]'s, which tells the same from the question as it was
    /// asked wherever it tells anything, before a plan is made or a reader
    /// asked. Of a question whose table's rows are set against rows given
    /// in it, that tells nothing: there a reader that asks looks here,
    /// once the plan of its own part is made. A reader that is asked for a
    /// part does not look: it answers the part it was asked for.
    pub(crate) fn alone(&self) -> Option<Alone> {
        match (self.kind, &self.sorted) {
            // Rows as they are found: all of them, or the first few.
            (Kind::Rows, _) => Some(if self.stops_at.is_some() { Alone::AFewRows } else { Alone::EveryRow }),
            // A sort that keeps a few: by the table's time they are a few
            // rows of the files that can hold them, and by anything else
            // each part's own few of all it reads, which is the work
            // divided.
            (Kind::Sorted, Some((by, Some(_)))) => {
                let first = by.first().expr.downcast_ref::<datafusion::physical_expr::expressions::Column>();
                first.is_some_and(|first| crate::newest::is_a_time(first.name())).then_some(Alone::AFewRows)
            }
            // And one that keeps every row.
            (Kind::Sorted, _) => Some(Alone::EveryRow),
            // The states of its groups, unless one of them is a list of
            // what the group's rows held.
            (Kind::States, _) => {
                let first = self.below.downcast_ref::<AggregateExec>()?;
                let keeps = |of: &Arc<AggregateFunctionExpr>| of.state_fields().map_or(true, |state| keeps_what_it_is_given(of.fun().name(), of.expressions().len(), &state));
                first.aggr_expr().iter().any(keeps).then_some(Alone::EveryValue)
            }
            (Kind::Counts, _) => None,
        }
    }

    /// What a reader hands on of its part: [`Cut::below`], as one stream in
    /// the sort's order where the cut is a sort, and with each group's
    /// states put together across the reader's streams where it is an
    /// aggregate's first step (every stream of a first step says each group
    /// it met, so a group met in sixteen would be handed on sixteen times).
    /// `streams` is how many the groups are put together in.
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
}

impl Cut {
    /// The cut of one of `of` parts as the part is run: where it is a sort
    /// that keeps a few rows, the scans under it read by their share of
    /// the streams they were planned with, a stream at the least.
    ///
    /// Every stream of a scan begins a row group before the sort over it
    /// holds rows enough to say which row groups it no longer wants, so a
    /// sort that is full with the first rows it is given still costs the
    /// row groups its scan's streams began: 128 of them, in a reader as it
    /// is set unless told. Each part has a sort of its own, which is told
    /// nothing of what the others hold. Planned with the streams of a
    /// whole question, every part began that many row groups, and the
    /// question asked the store for as many times what one reader asks it
    /// for as it had parts: measured on a table of a thousand million
    /// rows, the five rows last by a column that not every row has were
    /// 281 MiB of the store in one reader, 539 MiB in two parts and 1,060
    /// MiB in four. With its share of the streams each, the parts
    /// begin no more row groups between them than one reader does, as
    /// long as there are no more parts than streams.
    ///
    /// A sort that goes on to read every row group has then, in all its
    /// parts together, the reads under way at once that it has in one
    /// reader, and the processors and the pace of every reader that runs a
    /// part. The row groups are read in the order they were planned in: a
    /// scan's streams take them from one line, each the next when it is
    /// free ([`crate::soon`]), and fewer streams take them from the same
    /// line.
    ///
    /// A sort that keeps every row begins no row group for nothing, and
    /// nor does an aggregate's first step: their scans keep their streams.
    fn begun_as_one_of(mut self, of: usize) -> Result<Cut> {
        if !matches!(self.sorted, Some((_, Some(_)))) {
            return Ok(self);
        }
        self.below = self
            .below
            .transform_up(|node| {
                Ok(match in_a_share_of_its_streams(&node, of) {
                    Some(fewer) => Transformed::yes(fewer),
                    None => Transformed::no(node),
                })
            })
            .data()?;
        Ok(self)
    }
}

/// `node` in one part's share of its streams, where it is a scan of a
/// table's row groups planned with more than that: the same row groups in
/// the same order, in the streams it was planned with divided by `of`, one
/// at the least ([`Cut::begun_as_one_of`]).
fn in_a_share_of_its_streams(node: &Arc<dyn ExecutionPlan>, of: usize) -> Option<Arc<dyn ExecutionPlan>> {
    let scan = node.downcast_ref::<DataSourceExec>().filter(|_| scan_of_ours(node))?;
    let (config, _) = crate::named::parquet(scan)?;
    let planned = config.file_groups.len();
    let share = (planned / of.max(1)).max(1);
    if share >= planned {
        return None;
    }
    // One run of them after another, as even as they go: the order the
    // streams take them in is the order of the runs.
    let row_groups: Vec<PartitionedFile> = config.file_groups.iter().flat_map(FileGroup::iter).cloned().collect();
    let (each, more) = (row_groups.len() / share, row_groups.len() % share);
    let mut row_groups = row_groups.into_iter();
    let runs: Vec<FileGroup> = (0..share).map(|run| FileGroup::new(row_groups.by_ref().take(each + usize::from(run < more)).collect())).collect();
    let told = FileScanConfigBuilder::from(config.clone()).with_file_groups(runs).build();
    Some(Arc::new(scan.clone().with_data_source(Arc::new(told))))
}

impl Cut {
    /// The plan of what is above the cut, over `together`: what every part
    /// gives at the cut, each part in streams of its own ([`Cut::given`] of
    /// it, or its [`Cut::below`] as it stands), and every stream in the
    /// sort's order where the cut is a sort. Reached through a
    /// [`Gathering`], which has held every part to the others first.
    fn over(self, together: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        (self.above)(together)
    }
}

/// The parts of one question as they are put together: the only way to the
/// plan of what is above the cut.
///
/// The reader that is asked begins it with its own part, the share its
/// plan was made of and where that plan is cut. Each other part is taken
/// with its number, the terms it was planned on, the words of its cut, and
/// what it gives at the cut. A part is refused, with both sides said, where
/// its terms are not this reader's (it is of another question, another
/// version or list of a table's files, or of rows dealt otherwise), where
/// its plan is cut elsewhere (its reader's rules are set otherwise, or its
/// build plans otherwise), where it gives other columns than the cut says,
/// and where its number is beyond the parts or came before: a part's number
/// is not among its terms, which are the same for every part, so two
/// answers to one part would otherwise be put together as two parts, and
/// that part's rows counted twice while another's were left out. And there
/// is no plan of the answer until every part from the first to the last
/// has been taken once.
pub(crate) struct Gathering {
    /// The asked reader's own part, whose terms every part is held to.
    share: Arc<Share>,
    /// Where its plan is cut, whose words every part's cut is held to.
    cut: Cut,
    /// What each part gives at the cut, by its number.
    taken: Vec<Option<Arc<dyn ExecutionPlan>>>,
}

/// What a reader that asks for the parts of a question does with them.
impl Gathering {
    /// Begun with the asked reader's own part: `share`, which its plan was
    /// made of, and `cut`, where that plan is cut. Its part is taken as it
    /// stands in its plan, and is run with the answer's plan: once, as a
    /// plan that deals rows among streams is.
    pub(crate) fn of(share: &Arc<Share>, cut: Cut) -> Gathering {
        let mut taken = vec![None; share.of];
        taken[share.part] = Some(cut.below.clone());
        Gathering { share: share.clone(), cut, taken }
    }

    /// Which of the places the question's plan is cut at.
    pub(crate) fn kind(&self) -> Kind {
        self.cut.kind
    }

    /// The words of the cut every part's is held to.
    pub(crate) fn reads(&self) -> &str {
        &self.cut.reads
    }

    /// Takes part `part` of the question: `terms`, which it was planned
    /// on ([`Share::terms`]); `reads`, the words of its cut
    /// ([`Cut::reads`]); and `rows`, what it gives at the cut, in streams
    /// of its own, each in the sort's order where the cut is a sort
    /// ([`Cut::given`] of it, on the reader that ran it). Refused as the
    /// type says, and then nothing of the part is kept: the same part may
    /// be taken again, from whoever plans it on these terms.
    pub(crate) fn take(&mut self, part: usize, terms: &str, reads: &str, rows: Arc<dyn ExecutionPlan>) -> Result<()> {
        let of = self.taken.len();
        match self.taken.get(part) {
            None => return Err(refused(format!("there is no part {part} of {of} to put with the others: they are counted from 0"))),
            Some(Some(_)) => return Err(refused(format!("part {part} of {of} came twice"))),
            Some(None) => {}
        }
        self.share.holds_to(terms)?;
        if reads != self.cut.reads {
            return Err(refused(format!("the parts are not cut alike: part {part} reads [{reads}] and the part they are put together with [{}]", self.cut.reads)));
        }
        let columns = |schema: &SchemaRef| -> Vec<String> { schema.fields().iter().map(|field| format!("{} {}", field.name(), field.data_type())).collect() };
        let (theirs, ours) = (columns(&rows.schema()), columns(&self.cut.below.schema()));
        if theirs != ours {
            return Err(refused(format!("part {part} gives other columns than its cut says: [{}] where the cut is of [{}]", theirs.join(", "), ours.join(", "))));
        }
        self.taken[part] = Some(rows);
        Ok(())
    }

    /// The plan of the question's answer: what is above the cut, over what
    /// every part gives at it. An error until every part has been taken,
    /// and not a refusal of a part: whoever asked the parts has not waited
    /// for them.
    pub(crate) fn over(self) -> Result<Arc<dyn ExecutionPlan>> {
        let of = self.taken.len();
        let missing: Vec<String> = self.taken.iter().enumerate().filter(|(_, taken)| taken.is_none()).map(|(part, _)| part.to_string()).collect();
        if !missing.is_empty() {
            let which = if missing.len() == 1 { "part" } else { "parts" };
            return Err(DataFusionError::Internal(format!("the parts of a question were put together before every part had come: of {of}, {which} {} had not", missing.join(", "))));
        }
        let mut given: Vec<Arc<dyn ExecutionPlan>> = self.taken.into_iter().flatten().collect();
        let together = if given.len() == 1 { given.remove(0) } else { UnionExec::try_new(given)? };
        self.cut.over(together)
    }
}

/// Beside the columns of a part's reply: the terms the part was planned
/// on ([`Share::terms`]).
pub(crate) const TERMS: &str = "siglake.part.terms";
/// Beside the columns of a part's reply: the words of its cut
/// ([`Cut::reads`]).
pub(crate) const CUT: &str = "siglake.part.cut";

/// The header in which a request of another reader shows that it is one of
/// the deployment's ([`crate::door`]): the bytes it asks with and a proof
/// made of them and of the secret, or those bytes and the ones it was given
/// for them.
pub const PEER: &str = "siglake-peer";

/// The path at which the readers of a deployment speak to each other
/// ([`crate::asking`]). By `GET` a reader says which reader it is
/// ([`Peers::who`]), and by `POST` it answers a part of a question. It is
/// the readers' own and no part of the API: what is asked and said there
/// may change from one release to the next.
pub const WHO: &str = "/peer";

/// What follows [`WHO`] and a question mark where a reader asks another,
/// aside from any question, whether it answers parts: its threads for them
/// are to take up what they are given.
pub(crate) const TAKES_PARTS: &str = "parts";

/// What a reply that a reader sealed for the one that asked says it is.
pub(crate) const SEALED: &str = "application/vnd.siglake.sealed";

/// The environment variable that names the file of that secret when
/// `--peer-secret` does not. It names a file and says so; and what it
/// holds is never said back, in an error or anywhere: where someone took
/// the variable for the secret's own, that would be the secret in a log.
pub const PEER_SECRET_ENV: &str = "SIGLAKE_PEER_SECRET_FILE";

/// The fewest bytes a deployment's secret is of. Whoever has it may ask
/// the readers for parts of questions, so it is to be as hard to guess as
/// a key: 32 bytes from a generator of random ones are, and a word is not.
pub const SECRET_LEAST: usize = 32;

/// What a reader knows of the readers it answers parts to: that they are
/// of its own deployment, which each shows by the secret that every reader
/// of the deployment was started with (a file, as a Kubernetes Secret is
/// mounted), and shows without saying it ([`crate::door`]). A reader given
/// none was not told that it has peers, and answers no part: it does not
/// know [`WHO`].
///
/// The secret is one line of [`SECRET_LEAST`] bytes or more, none of them
/// below a space; a reader does not start with another. It is made into
/// keys when the reader starts, and is not kept.
///
/// The secret is not the asker's token, and no reader is sent that by
/// another. The reader a question was asked of holds it to its token, and
/// says with each part which workspaces its asker may read
/// ([`crate::Within::workspaces`]): the part's plan is held to those where
/// the part is answered, as any question's is. A reader takes that at its
/// peer's word, so whoever has the secret may read every table of every
/// reader of the deployment: it is to be kept as a token for every
/// workspace is.
///
/// A reader that has peers is one of them, and is told from the others by
/// an id it makes when it starts: random, and its own until it ends. Which
/// reader answers at an address is said by the id and by nothing of the
/// address, which a network may lay as it likes: an address that reaches
/// this reader itself says this reader's id, and two addresses of one
/// reader say one id ([`Peers::who`]). A reader asks no part of its own id:
/// it would wait for its own part.
///
/// This is the one place that says who may ask a part.
pub struct Peers {
    door: Arc<Door>,
    /// 32 hex digits, of 16 random bytes.
    id: String,
}

impl fmt::Debug for Peers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Peers(a secret)")
    }
}

impl Peers {
    /// Of the secret in the file `given`, or in `of_the_environment`, the
    /// one the environment names ([`PEER_SECRET_ENV`]), when none is
    /// given. `None`: no file is named, and the reader was not told that
    /// it has peers. The file is read once, here.
    ///
    /// Where the file is not read, or holds no secret that is taken, a
    /// file the reader was given is said by its name, and the one the
    /// environment names by the variable alone ([`PEER_SECRET_ENV`]).
    pub fn named(given: Option<&std::path::Path>, of_the_environment: Option<&std::path::Path>) -> anyhow::Result<Option<Arc<Peers>>> {
        use anyhow::Context as _;
        let (path, at) = match (given, of_the_environment) {
            (Some(path), _) => (path, path.display().to_string()),
            (None, Some(path)) => (path, format!("the file that {PEER_SECRET_ENV} names")),
            (None, None) => return Ok(None),
        };
        let secret = std::fs::read(path).with_context(|| format!("read the peers' secret at {at}"))?;
        Ok(Some(Arc::new(Peers::of(&secret).with_context(|| format!("the peers' secret at {at}"))?)))
    }

    /// Of `secret`, as its file has it: without the space around it, which
    /// a file ends with as often as not. Nothing that is said of a secret
    /// that is not taken says any of it.
    pub fn of(secret: &[u8]) -> anyhow::Result<Peers> {
        let secret = secret.trim_ascii();
        anyhow::ensure!(!secret.is_empty(), "the secret is empty");
        anyhow::ensure!(
            secret.len() >= SECRET_LEAST,
            "the secret is of fewer than {SECRET_LEAST} bytes, and is not taken: whoever has it may ask the readers for parts of questions of every table, so it is to be as hard to guess as a key (`openssl rand -hex 32` makes one)"
        );
        // A file of two secrets, or of something else, would be taken for one that no other reader has.
        anyhow::ensure!(secret.iter().all(|byte| *byte >= b' ' && *byte != 127), "the secret is not one line: it is to have no byte below a space, and not the byte 127");
        let mut id = [0u8; 16];
        aws_lc_rs::rand::fill(&mut id).map_err(|_| anyhow::anyhow!("no random bytes were given for the reader's id among its peers"))?;
        Ok(Peers { door: Arc::new(Door::of(secret)?), id: id.iter().map(|byte| format!("{byte:02x}")).collect() })
    }

    /// The id this reader made when it started ([`Peers`]).
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    /// What this reader shows its peers with, and holds them to.
    pub(crate) fn door(&self) -> &Arc<Door> {
        &self.door
    }

    /// What this reader says of itself at [`WHO`] to a reader that asked
    /// with `asks`: its id and its build ([`build`]), and that it has the
    /// secret. A reader asks it of each address that a name of its peers
    /// answers, and of each peer before it asks that one for a part: the
    /// one that says the asker's own id is the asker, and one of another
    /// build would refuse every part.
    pub(crate) fn who(&self, asks: &crate::door::Asks) -> String {
        self.door.answers(asks, &self.id, build(), std::time::Instant::now()).to_string()
    }
}

/// The release of this reader, and its commit where its build was told
/// the commit; the release alone where it was not. What a reader that
/// asks for a part says it is, and what a reader that is asked holds that
/// to: so two builds of one release that were both told no commit pass
/// for one.
pub(crate) fn build() -> &'static str {
    siglake::version::version()
}

/// What a request says of the part it asks for: `"share"` in the body of
/// a question, beside its words.
///
/// - `part` and `of`: which part, counted from 0, and of how many.
/// - `asked_ns`: the instant the question was asked, in nanoseconds from
///   the first of 1970, which is every part's `now()`. No instant too far
///   from 1970 to be a date can be said so. The reader that is asked holds
///   it to its own clock: no longer ago than a question may run there, and
///   not after now ([`Sent::asked_lately`]).
/// - `versions`: the version each table is to be read at, by the table's
///   name among readers ([`named`]), with how many files the version lists
///   and the digest of the list as the reader that asks holds it ([`At`]).
///   With none said, the part is planned at the version its reader holds,
///   and says which in its terms. A version earlier than its reader
///   answered from when the question was asked is refused
///   ([`crate::provider`]): a part reads no rows that had left the table
///   before its question was asked.
/// - `build`: the build that asks ([`build`]): its release, and the commit
///   it was built from where its build was told that. Functions, the
///   plan's rules and DataFusion itself are a build's, so a part is
///   answered to a reader that says what this one says of itself, and
///   refused to any other before anything is read or planned for it. A
///   build that was told no commit says its release alone, and two such
///   of one release are not told apart: the readers of a deployment are of
///   builds that were told theirs, as the image's and the release's are.
///
/// Every key is said, and a key that is not known is refused, as in the
/// body itself: a request is one build's, and says all of it.
///
/// Nothing is said of the lane the whole question is of
/// ([`crate::lanes`]). A reader that asks does so before it plans its own
/// part, and a question's lane is told from a plan: so every reader
/// classes the part it plans by the whole question as that part forecasts
/// it, with `of` ([`Sent::parts`], [`crate::lanes::Lanes::class_among`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Sent {
    part: usize,
    of: usize,
    asked: SystemTime,
    versions: BTreeMap<String, At>,
    build: String,
}

/// What a request whose `"share"` is not read is told.
const SENT: &str = r#""share" is {"part": k, "of": n, "asked_ns": t, "versions": {"<table>": {"version": v, "files": f, "list": "<16 hex digits>"}}, "build": "..."}"#;

/// The versions a request says its tables are to be read at.
fn told_of(said: &serde_json::Value) -> Option<BTreeMap<String, At>> {
    let at = |at: &serde_json::Value| -> Option<At> {
        let at = at.as_object().filter(|at| at.len() == 3)?;
        let list = at.get("list")?.as_str().filter(|list| list.len() == 16 && list.bytes().all(|digit| digit.is_ascii_hexdigit()))?;
        Some(At { version: at.get("version")?.as_u64()?, files: usize::try_from(at.get("files")?.as_u64()?).ok()?, list: u64::from_str_radix(list, 16).ok()? })
    };
    said.as_object()?.iter().map(|(table, said)| Some((table.clone(), at(said)?))).collect()
}

impl Sent {
    /// What `said`, the `"share"` of a request's body, says: or why it is
    /// not read, in words for whoever sent it.
    pub(crate) fn of(said: &serde_json::Value) -> std::result::Result<Sent, String> {
        let wrong = |what: &str| format!("{what}: {SENT}");
        let Some(said) = said.as_object() else { return Err(wrong("it is not read")) };
        let (mut part, mut of, mut asked, mut versions, mut build) = (None, None, None, None, None);
        for (key, value) in said {
            match key.as_str() {
                "part" => part = Some(value.as_u64().ok_or_else(|| wrong(r#""part" must be a whole number, 0 or more"#))?),
                "of" => of = Some(value.as_u64().ok_or_else(|| wrong(r#""of" must be a whole number above 0"#))?),
                "asked_ns" => asked = Some(value.as_i64().ok_or_else(|| wrong(r#""asked_ns" must be an instant in whole nanoseconds from 1970, which says none more than 292 years from it"#))?),
                "versions" => versions = Some(told_of(value).ok_or_else(|| wrong(r#""versions" must say of each table its version, how many files that lists and the digest of the list"#))?),
                "build" => build = Some(value.as_str().filter(|build| !build.is_empty()).ok_or_else(|| wrong(r#""build" must say the build of the reader that asks"#))?.to_string()),
                other => return Err(wrong(&format!("it has {other:?}, which is not known"))),
            }
        }
        let (Some(part), Some(of), Some(asked), Some(versions), Some(build)) = (part, of, asked, versions, build) else { return Err(wrong("it does not say all it must")) };
        if part >= of || of > MOST_PARTS as u64 {
            return Err(format!("there is no part {part} of {of}: a question is of {MOST_PARTS} parts at the most, counted from 0"));
        }
        let from_1970 = Duration::from_nanos(asked.unsigned_abs());
        let asked = if asked < 0 { UNIX_EPOCH.checked_sub(from_1970) } else { UNIX_EPOCH.checked_add(from_1970) };
        let asked = asked.ok_or_else(|| wrong(r#""asked_ns" is an instant this reader's clock does not say"#))?;
        Ok(Sent { part: part as usize, of: of as usize, asked, versions, build })
    }

    /// Refuses a part asked by a reader of another build than this one:
    /// before anything is read or planned for it, so that a fleet in the
    /// middle of an upgrade answers as readers without peers do.
    pub(crate) fn of_this_build(&self) -> Result<()> {
        match self.build == build() {
            true => Ok(()),
            false => Err(refused(format!("this reader is of the build [{}] and the question is asked by one of [{}]", build(), self.build))),
        }
    }

    /// Refuses a part whose question was not asked lately by this reader's
    /// clock, `now`: longer ago than a question may run here (`longest`,
    /// where this reader holds questions to a time), or after now, give or
    /// take [`CLOCKS_APART`].
    ///
    /// The instant is the word of the reader that asks, and more than the
    /// part's `now()` is told from it: the version a part is planned at is
    /// held to what its reader answered from at that instant
    /// ([`crate::provider`]), so that a part reads no rows that had left
    /// the table before its question was asked. An instant long past would
    /// make that any version the reader remembers. A reader asks for the
    /// parts of a question the moment it takes the question, and a question
    /// may run for `longest`: no part of it is asked for later than that.
    ///
    /// Refused, and not failed: the reader that asked runs the part. Two
    /// readers whose clocks are further apart than [`CLOCKS_APART`] answer
    /// no part of each other's questions, and every question still.
    pub(crate) fn asked_lately(&self, longest: Option<Duration>, now: SystemTime) -> Result<()> {
        match (now.duration_since(self.asked), longest) {
            (Ok(ago), Some(longest)) if ago > longest.saturating_add(CLOCKS_APART) => Err(refused(format!(
                "the question was asked {} s ago by this reader's clock, and a question may run {} s here: no part is planned of one asked longer ago",
                ago.as_secs(),
                longest.as_secs_f64()
            ))),
            (Err(ahead), _) if ahead.duration() > CLOCKS_APART => Err(refused(format!(
                "the question was asked {} s from now by this reader's clock: the clocks of two readers that answer each other's parts are no more than {} s apart",
                ahead.duration().as_secs(),
                CLOCKS_APART.as_secs()
            ))),
            _ => Ok(()),
        }
    }

    /// How many parts the question is asked in: the part's own plan is of
    /// one in so many of the question's work.
    pub(crate) fn parts(&self) -> usize {
        self.of
    }

    /// The plan of this part of `question`, made in `state`, which is the
    /// session the question was read in: what the reader runs of the part
    /// and what its reply says of it.
    ///
    /// The plan is made in the session the part was told to
    /// ([`Share::told_to`]) and in no other: one taken from the reader's
    /// context again would be stamped with the reader's own clock, and its
    /// `now()` would be another instant than the other parts'. Each
    /// planning takes a share of its own, so a question whose plan is made
    /// a second time calls this a second time.
    ///
    /// Refused where the plan has no place to cut: what the whole plan
    /// would give is one reader's to work out, and a part of it is nothing
    /// the reader that asked could put with the others.
    pub(crate) async fn planned(&self, state: SessionState, question: &LogicalPlan) -> Result<Planned> {
        let Made { share, cut, state } = made(self.part, self.of, self.asked, self.versions.clone(), state, question)
            .await?
            .ok_or_else(|| refused("this reader finds no place to cut the question's plan at, so no part of it is asked for: it is one reader's to answer"))?;
        let gives = cut.given(state.config().target_partitions())?;
        let said = HashMap::from([(TERMS.to_string(), share.terms()), (CUT.to_string(), cut.reads().to_string())]);
        Ok(Planned { gives, said, task: TaskContext::from(&state) })
    }

    /// What a request says to ask for part `part` of `of` of a question
    /// asked at `asked_ns`, with its tables at `versions`: the `"share"`
    /// of its body, which [`Sent::of`] reads.
    pub(crate) fn said(part: usize, of: usize, asked_ns: i64, versions: &BTreeMap<String, At>) -> serde_json::Value {
        let versions: serde_json::Map<String, serde_json::Value> =
            versions.iter().map(|(table, at)| (table.clone(), serde_json::json!({"version": at.version, "files": at.files, "list": format!("{:016x}", at.list)}))).collect();
        serde_json::json!({"part": part, "of": of, "asked_ns": asked_ns, "versions": versions, "build": build()})
    }
}

/// A part of a question as its plan was made ([`made`]).
pub(crate) struct Made {
    /// The share the plan was made of, which says its terms.
    pub(crate) share: Arc<Share>,
    /// Where the plan is cut.
    pub(crate) cut: Cut,
    /// The session the plan was made in, which the part was told to.
    pub(crate) state: SessionState,
}

/// The plan of part `part` of `of` of `question`, asked at the instant
/// `asked` with its tables at `versions`, made in `state` and cut: what a
/// reader that is asked for a part makes of it ([`Sent::planned`]), and
/// what a reader that asks makes of its own part and of each part it runs
/// in a peer's place ([`crate::asking`]). `state` is the session the
/// question was read in, and is told the part here: each planning takes a
/// share of its own. `None` where the plan has no place to cut. The cut is
/// as one part of `of` runs it ([`Cut::begun_as_one_of`]).
pub(crate) async fn made(part: usize, of: usize, asked: SystemTime, versions: BTreeMap<String, At>, state: SessionState, question: &LogicalPlan) -> Result<Option<Made>> {
    let share = Share::new(part, of, asked, versions)?;
    let mut state = share.told_to(state)?;
    // By the one way a question's plan is made here, so that a part's is
    // held to what planning may take as any question's is.
    let plan = crate::plan_in(&mut state, question, true).await?;
    match cut_of(question, &plan)? {
        Some(cut) => Ok(Some(Made { share, cut: cut.begun_as_one_of(of)?, state })),
        None => Ok(None),
    }
}

/// A part that was sent, planned ([`Sent::planned`]).
pub(crate) struct Planned {
    /// What the reader hands on of its part ([`Cut::given`]).
    pub(crate) gives: Arc<dyn ExecutionPlan>,
    /// What the reply says beside its columns: the terms the part was
    /// planned on ([`TERMS`]) and the words of its cut ([`CUT`]).
    pub(crate) said: HashMap<String, String>,
    /// What the part is run with, of the session it was planned in.
    pub(crate) task: TaskContext,
}

fn reads(kind: Kind, schema: &SchemaRef, more: &str) -> String {
    let columns: Vec<String> = schema.fields().iter().map(|field| format!("{} {}", field.name(), field.data_type())).collect();
    format!("{kind} {more} | {}", columns.join(", "))
}

/// A scan of a table's files as a table of ours plans it
/// ([`crate::provider`]).
fn scan_of_ours(node: &Arc<dyn ExecutionPlan>) -> bool {
    let scan = node.downcast_ref::<DataSourceExec>().and_then(crate::named::parquet);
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

/// `rows` in the columns of `columns`, which are its own by their names, in
/// whatever order: as it stands where they are in that order already.
fn in_columns(rows: Arc<dyn ExecutionPlan>, columns: &SchemaRef) -> Result<Arc<dyn ExecutionPlan>> {
    let has = rows.schema();
    if has.fields().iter().map(|field| field.name()).eq(columns.fields().iter().map(|field| field.name())) {
        return Ok(rows);
    }
    let each = columns.fields().iter().map(|field| Ok(ProjectionExpr { expr: Arc::new(Column::new_with_schema(field.name(), &has)?), alias: field.name().clone() })).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(ProjectionExec::try_new(each, rows)?))
}

/// The sort `sort`, which sorts by `by`, with its columns in the order of
/// their names, and what it sorts by told of them there.
///
/// Which order a sort has its columns in is nothing of the question's, and
/// two parts of one question may have them in two: where the table is
/// joined to rows that the question gives, or to each of them, one part's
/// plan was seen to have the columns of those before the table's own and
/// another's after them. They came in columns of the same names and types
/// and were not put together. In the order of their names they come in one.
///
/// The names themselves are one in every part: a part's rows are read so
/// that what the question calls its columns is put to them over the sort,
/// or under it in every part where a condition is left to be looked at
/// above the scan, whatever the part has to read ([`crate::provider`]).
///
/// Where two columns have one name, which a question may not ask of one
/// table, the sort is left as it is.
fn by_their_names(sort: &Arc<dyn ExecutionPlan>, by: LexOrdering) -> Result<(Arc<dyn ExecutionPlan>, LexOrdering)> {
    let has = sort.schema();
    let mut places: Vec<usize> = (0..has.fields().len()).collect();
    places.sort_by_key(|place| has.field(*place).name());
    if places.windows(2).any(|two| has.field(two[0]).name() == has.field(two[1]).name()) {
        return Ok((sort.clone(), by));
    }
    // A column is told by its place: the name a plan has for it beside that may be another than its own.
    let told = |expr: Arc<dyn PhysicalExpr>| {
        expr.transform_down(|expr| match expr.downcast_ref::<Column>() {
            Some(column) => {
                let place = places.iter().position(|place| *place == column.index()).ok_or_else(|| DataFusionError::Internal(format!("a sort by a column it does not have: {column}")))?;
                Ok(Transformed::yes(Arc::new(Column::new(has.field(column.index()).name(), place)) as Arc<dyn PhysicalExpr>))
            }
            None => Ok(Transformed::no(expr)),
        })
        .data()
    };
    let by = by.iter().map(|by| Ok(PhysicalSortExpr::new(told(by.expr.clone())?, by.options))).collect::<Result<Vec<_>>>()?;
    let by = LexOrdering::new(by).ok_or_else(|| DataFusionError::Internal("a sort by nothing".to_string()))?;
    Ok((in_columns(sort.clone(), &Arc::new(has.project(&places)?))?, by))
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
                Some(Cut { kind: Kind::States, reads: reads(Kind::States, &node.schema(), &said), below: node.clone(), above, sorted: None, stops_at: None })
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
                Some(Cut { kind: Kind::States, reads: reads(Kind::States, &first.schema(), &said), below: first, above, sorted: None, stops_at: None })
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
        let (below, by) = by_their_names(node, by)?;
        let (merging, planned) = (by.clone(), node.schema());
        let above: Above = Box::new(move |together| in_columns(Arc::new(SortPreservingMergeExec::new(merging, together).with_fetch(fetch)), &planned));
        return Ok(Some(Cut { kind: Kind::Sorted, reads: reads(Kind::Sorted, &below.schema(), &format!("by [{by}] fetch {fetch:?}")), below, above, sorted: Some((by, fetch)), stops_at: None }));
    }
    if let Some(counts) = node.downcast_ref::<crate::counts::CountsExec>() {
        // Added up by their values, so every value's column must be there.
        let schema = node.schema();
        let values = schema.fields().iter().filter(|field| field.name() != crate::counts::ROWS).count();
        if values == 0 || values != counts.by().len() {
            return Ok(None);
        }
        let above: Above = Box::new(|together| Ok(Arc::new(SummedExec::new(together))));
        return Ok(Some(Cut { kind: Kind::Counts, reads: reads(Kind::Counts, &schema, &counts.by().join(", ")), below: node.clone(), above, sorted: None, stops_at: None }));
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
    let Some(Cut { kind, below, reads, above, sorted, stops_at }) = under(child, merged)? else { return Ok(None) };
    let node = node.clone();
    Ok(Some(Cut { kind, below, reads, sorted, stops_at, above: Box::new(move |together| replace_children_if_necessary(node, vec![above(together)?])) }))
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
        Some(Cut { kind: Kind::Rows, reads: reads(Kind::Rows, &plan.schema(), &format!("fetch {fetch:?}")), below: plan.clone(), above, sorted: None, stops_at: fetch })
    } else {
        under(plan, None)?
    };
    Ok(found.filter(|cut| !loses_an_order(cut.sorted.is_some(), &cut.below)))
}

/// Why a question is left to the reader it was asked of, where that is told
/// from the question itself ([`alone`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Alone {
    /// It reads no table, or two, or one twice. A row of one part would
    /// have to meet the rows of every part, and a plan of such a question
    /// has no place to cut ([`cut_of`]).
    NotOneTable,
    /// It keeps a few rows of the table's: as many as it says, whichever
    /// come first, or the latest or the earliest by the table's time. One
    /// reader stops when it has them, or reads only the files that can
    /// hold them ([`crate::newest`]); every part would find as many of its
    /// own, of files the whole question never reads.
    AFewRows,
    /// Every row it finds crosses to the reader that was asked: rows with
    /// no count to stop at, sorted or not, and the rows a window, or an
    /// aggregate that takes its rows in an order, is worked out of.
    EveryRow,
    /// What crosses of a group is every value its rows held, or a list as
    /// long as they are: an aggregate one of whose functions keeps what it
    /// is given ([`keeps_what_it_is_given`]). The asked reader would take
    /// from every part, in one row for each group, what one reader keeps
    /// once.
    EveryValue,
    /// It asks how the reader that is asked would answer a question, or
    /// how it does (`EXPLAIN`, `EXPLAIN ANALYZE`): what is told is of that
    /// reader's plan.
    OfAPlan,
}

impl fmt::Display for Alone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Alone::NotOneTable => "not one table read once",
            Alone::AFewRows => "a few rows of the table",
            Alone::EveryRow => "every row found crosses",
            Alone::EveryValue => "every value of a group crosses",
            Alone::OfAPlan => "of a plan",
        })
    }
}

/// Whether `question` is left to the reader it was asked of, and why: told
/// from the question as it was asked, before any reader is asked for a
/// part of it and before any plan of it is made. These are rules of what a
/// question costs in parts and not of what it answers: a plan made of a
/// part is cut wherever it can be ([`cut_of`]), and its parts put together
/// answer as one reader does, for the questions left alone here as for the
/// rest. Told from the plan made for a part, the same would be known only
/// after every reader had asked its indexes.
///
/// What is looked at is what is first done with the table's rows once they
/// are chosen: the place a plan of the question is cut at.
///
/// - Nothing, or a sort that keeps them all: every row found crosses.
/// - A count of rows to stop at: a few rows, whichever come first.
/// - A sort that keeps a few: by the table's time they are a few rows of
///   the files that can hold them; by anything else every part keeps its
///   own few of all it reads, which is the work divided, and the question
///   is not left alone.
/// - A window, or an aggregate one of whose functions takes its rows in an
///   order: the rows cross sorted, and what is worked out of them is the
///   asked reader's work as before.
/// - Any other aggregate: its first step is every part's own, and only the
///   groups cross. Not left alone from here; one that keeps every value it
///   is given is, once the plan's own rules have arranged the question
///   ([`alone_as_arranged`]).
///
/// Where the table's rows are set against rows given in the question, or
/// the table is read by a question within the question, nothing is told
/// from here and the plan's cut decides.
pub(crate) fn alone(question: &LogicalPlan) -> Result<Option<Alone>> {
    if matches!(question, LogicalPlan::Explain(_) | LogicalPlan::Analyze(_)) {
        return Ok(Some(Alone::OfAPlan));
    }
    let mut tables = 0usize;
    question.apply_with_subqueries(|node| {
        tables += usize::from(matches!(node, LogicalPlan::TableScan(_)));
        Ok(TreeNodeRecursion::Continue)
    })?;
    if tables != 1 {
        return Ok(Some(Alone::NotOneTable));
    }
    // The one line of nodes from the question's top down to the table.
    let mut line = vec![question];
    while let Some(node) = line.last().copied().filter(|node| !matches!(node, LogicalPlan::TableScan(_))) {
        let inputs = node.inputs();
        let [input] = inputs.as_slice() else { return Ok(None) };
        line.push(*input);
    }
    // From the table up: what only chooses rows and names them is passed.
    let mut above = line.iter().rev().skip(1).copied().skip_while(|node| matches!(node, LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_)));
    Ok(match above.next() {
        None => Some(Alone::EveryRow),
        Some(LogicalPlan::Limit(limit)) => limit.fetch.as_ref().map(|_| Alone::AFewRows),
        Some(LogicalPlan::Sort(sort)) => {
            // The rows it keeps are said by the sort itself, or by a count
            // of rows straight above it.
            let limited = above.find(|node| !matches!(node, LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_)));
            let keeps = sort.fetch.is_some() || matches!(limited, Some(LogicalPlan::Limit(limit)) if limit.fetch.is_some());
            let by_time = matches!(sort.expr.first().map(|by| &by.expr), Some(Expr::Column(by)) if crate::newest::is_a_time(&by.name));
            match (keeps, by_time) {
                (false, _) => Some(Alone::EveryRow),
                (true, true) => Some(Alone::AFewRows),
                (true, false) => None,
            }
        }
        Some(LogicalPlan::Window(_)) => Some(Alone::EveryRow),
        Some(LogicalPlan::Aggregate(aggregate)) if takes_rows_in_an_order(aggregate) => Some(Alone::EveryRow),
        Some(_) => None,
    })
}

/// Whether one of the aggregate's functions takes its rows in an order
/// (`array_agg(body order by timestamp)`): the rows are then sorted under
/// it, and a plan of it is cut at that sort.
fn takes_rows_in_an_order(aggregate: &Aggregate) -> bool {
    aggregate.aggr_expr.iter().any(|expr| expr.exists(|expr| Ok(matches!(expr, Expr::AggregateFunction(function) if !function.params.order_by.is_empty()))).unwrap_or(true))
}

/// The functions of an aggregate that hand on a list for a group and keep
/// no more in it than so much, whatever the group has of rows, each with
/// the most it may be given for that: the sketch a quantile is told from is
/// of 100 values at the most unless the question says another number, which
/// is one more thing given.
const KEEPS_SO_MUCH: [(&str, usize); 3] = [("approx_percentile_cont", 2), ("approx_percentile_cont_with_weight", 3), ("approx_median", 1)];

/// Whether what an aggregate's first step hands on for a group grows with
/// the group's rows, for the function `name`, which is given `given` things
/// and whose state is of the columns `state`: a list of the values it was
/// given, or of those that differ (`count(distinct ..)` beside another
/// aggregate, `array_agg`, `median`). Told from the state's own type, so
/// that a function nobody thought of here is told with the others, but for
/// the texts that `string_agg` puts together, whose state is one text.
///
/// Such a state is one value in one row of a batch, as long as all the rows
/// of its group in the part. Nothing counts it while it is made ready to be
/// sent, or while it is read, and the reader that asked holds that of every
/// part at once: over 125 million rows, questions of two distinct counts by
/// a few groups that one reader of 8 GiB refuses ended the asked reader of
/// three, and peers with it.
fn keeps_what_it_is_given(name: &str, given: usize, state: &[FieldRef]) -> bool {
    fn a_list(of: &DataType) -> bool {
        match of {
            DataType::List(_) | DataType::LargeList(_) | DataType::ListView(_) | DataType::LargeListView(_) | DataType::FixedSizeList(..) | DataType::Map(..) => true,
            DataType::Struct(of) => of.iter().any(|of| a_list(of.data_type())),
            DataType::Dictionary(_, of) => a_list(of),
            DataType::RunEndEncoded(_, of) => a_list(of.data_type()),
            _ => false,
        }
    }
    let keeps_so_much = KEEPS_SO_MUCH.iter().any(|(of, most)| *of == name && given <= *most);
    !keeps_so_much && (name == "string_agg" || state.iter().any(|of| a_list(of.data_type())))
}

/// [`alone`], of a question as the plan's own rules have arranged it: for
/// what is not told from it as it was asked. A single distinct count is a
/// grouping by then, whose groups cross and no list, and two of them are
/// what they were ([`Alone::EveryValue`]). Looked at is the aggregate that
/// is over the table's rows; what is above it is worked out by the reader
/// that was asked, in parts as alone.
pub(crate) fn alone_as_arranged(arranged: &LogicalPlan) -> Result<Option<Alone>> {
    let mut found = None;
    arranged.apply_with_subqueries(|node| {
        let LogicalPlan::Aggregate(aggregate) = node else { return Ok(TreeNodeRecursion::Continue) };
        if aggregate.input.exists(|under| Ok(matches!(under, LogicalPlan::Aggregate(_))))? {
            return Ok(TreeNodeRecursion::Continue);
        }
        let mut keeps = false;
        for expr in &aggregate.aggr_expr {
            expr.apply(|expr| {
                if let Expr::AggregateFunction(function) = expr {
                    keeps |= keeps_by_its_words(function, aggregate.input.schema())?;
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        if keeps {
            found = Some(Alone::EveryValue);
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

/// [`keeps_what_it_is_given`], of a function as the question calls it, over
/// rows of `rows`.
fn keeps_by_its_words(function: &AggregateFunction, rows: &DFSchema) -> Result<bool> {
    let of = &function.params;
    let given = of.args.iter().map(|arg| Ok(arg.to_field(rows)?.1)).collect::<Result<Vec<_>>>()?;
    let ordered = of.order_by.iter().map(|by| Ok(by.expr.to_field(rows)?.1)).collect::<Result<Vec<_>>>()?;
    let gives = function.func.return_field(&given)?;
    let state = function.func.state_fields(StateFieldsArgs { name: function.func.name(), input_fields: &given, return_field: gives, ordering_fields: &ordered, is_distinct: of.distinct })?;
    Ok(keeps_what_it_is_given(function.func.name(), given.len(), &state))
}

/// Whether the question asks one row of a whole table that the table's
/// list of files may answer: how many rows there are, the least and the
/// most of a column, with no groups and no rows chosen.
fn one_row_of_a_whole_table(question: &LogicalPlan) -> bool {
    one_row_of(question, false).is_some_and(|scan| scan.filters.is_empty())
}

/// Whether all that the question, as the plan's own rules have arranged it,
/// wants of the rows its scan finds is how many they are: a count of them,
/// with no groups, straight over the table's own scan, which is to give no
/// column. A count over anything else has something done for each row,
/// though it takes no column of them either: rows chosen by chance, each
/// set against rows given in the question, or a value made for each, as by
/// `random()`. So has the most or the least of one value. And a grouping that the indexes
/// count is by then the scan of a table of its own ([`crate::counts`]): its
/// rows are groups, and what was asked of the table's rows is not in it.
pub(crate) fn counts_rows_alone(arranged: &LogicalPlan) -> bool {
    let of_the_table = |scan: &&TableScan| source_as_provider(&scan.source).is_ok_and(|provider| provider.downcast_ref::<crate::provider::LogsTable>().is_some());
    let Some(scan) = one_row_of(arranged, true).filter(of_the_table) else { return false };
    scan.projection.as_ref().is_some_and(Vec::is_empty)
}

/// The table's scan under a question of one row, which says how many rows
/// the scan finds, or the least and the most of a column of theirs
/// ([`said_by_the_list`]). `rows_alone`: only under a count of the rows
/// that has nothing made for each of them, but also under one that gives
/// its row or none, by what is in it ([`counts_rows_alone`]).
fn one_row_of(question: &LogicalPlan, rows_alone: bool) -> Option<&TableScan> {
    let (mut node, mut counted) = (question, false);
    loop {
        match node {
            LogicalPlan::Projection(projection) if !(rows_alone && counted) => node = projection.input.as_ref(),
            LogicalPlan::SubqueryAlias(named) => node = named.input.as_ref(),
            LogicalPlan::Sort(sort) if !counted => node = sort.input.as_ref(),
            LogicalPlan::Limit(limit) if !counted => node = limit.input.as_ref(),
            LogicalPlan::Filter(filter) if rows_alone && !counted => node = filter.input.as_ref(),
            LogicalPlan::Aggregate(of) if !counted && of.group_expr.is_empty() && of.aggr_expr.iter().all(|expr| said_by_the_list(expr, rows_alone)) => (node, counted) = (of.input.as_ref(), true),
            LogicalPlan::TableScan(scan) => return counted.then_some(scan),
            _ => return None,
        }
    }
}

/// A count of rows, or the least or the most of a column: of every row,
/// each once. `rows_alone`: a count and no other.
fn said_by_the_list(expr: &Expr, rows_alone: bool) -> bool {
    let expr = match expr {
        Expr::Alias(named) => named.expr.as_ref(),
        other => other,
    };
    let Expr::AggregateFunction(function) = expr else { return false };
    let of = &function.params;
    let plain = !of.distinct && of.filter.is_none() && of.order_by.is_empty();
    let rows_or_a_column = of.args.iter().all(|arg| matches!(arg, Expr::Column(_) | Expr::Literal(..)));
    let name = function.func.name();
    plain && rows_or_a_column && (name == "count" || !rows_alone && matches!(name, "min" | "max"))
}

/// The plan of `question` made of the whole table, where that plan is the
/// answer: the question asks one row of a whole table
/// ([`one_row_of_a_whole_table`]) and its plan reads nothing, the numbers
/// having been put in it from what the list says of the table's files. A
/// reader that is asked looks here before it asks anyone: under a part
/// the same question reads the column, since a part of a file's rows is
/// said by no list (measured before this was built: 28 s and 26 GB read
/// in parts for what one reader answers with no row read).
///
/// Only a question of that shape is planned whole first. Planning it asks
/// the store for nothing where rows alone are counted, and where a column
/// is asked for the end of each file the reader has not kept the end of,
/// one request a file: what the reader would ask to answer the question
/// alone, and what it keeps for the part it plans next. A question with
/// groups, or with a word to find, may be answered from the indexes while
/// its plan is made, so that planning it whole first would be all its
/// work, done once more (counts by two columns took 5.7 s more, measured).
pub(crate) async fn answered_whole(state: &SessionState, question: &LogicalPlan) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if !one_row_of_a_whole_table(question) {
        return Ok(None);
    }
    let whole = crate::plan_in(&mut state.clone(), question, true).await?;
    Ok(reads_nothing(&whole).then_some(whole))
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
        let room = MemoryConsumer::new(self.name()).register(context.memory_pool());
        let summed = async move {
            let (mut coming, mut batches) = (datafusion::physical_plan::execute_stream(input, context)?, Vec::new());
            while let Some(batch) = coming.next().await.transpose()? {
                // All of them are held until the last has come, and then once more as one and
                // once as what they are compared by.
                room.try_grow(3 * get_record_batch_memory_size(&batch))?;
                batches.push(batch);
            }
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
pub(crate) mod tests {
    use std::fmt::Write as _;
    use std::sync::atomic::Ordering::Relaxed;
    use std::time::{Duration, Instant};

    use arrow::array::{Array, Float64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    use datafusion::common::stats::Precision;
    use datafusion::dataframe::DataFrame;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::parquet::ParquetAccessPlan;
    use datafusion::execution::object_store::ObjectStoreUrl;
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

    /// The instant the tests' questions are asked at, where they do not
    /// say: after every row of the tests' tables, and before any reader of
    /// a test read its table, as a question is asked before its parts are
    /// planned.
    pub(crate) fn when() -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_750_000_000)
    }

    /// An hour from now: when a reader of the tests leaves a version that
    /// a test says it answered from ([`LogsTable::left_at`]), which is
    /// after any instant a test says a question was asked at.
    pub(crate) fn an_hour_on() -> SystemTime {
        SystemTime::now() + Duration::from_secs(3_600)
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
        // A table read by two scans of one plan is read at one version.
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
        let of_none = |version: u64| Ranked::of(std::iter::empty()).at(version);
        let share = Share::new(1, 2, when(), BTreeMap::from([(t.clone(), of_none(7)), (u.clone(), of_none(3)), (w.clone(), of_none(1))])).unwrap();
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
        assert_eq!(share.versions(), BTreeMap::from([(t.clone(), of_none(7)), (u.clone(), of_none(3))]));
        // And a table that was told and is not read is said.
        assert!(share.terms().contains(&format!("{w}@1 not read")) && !share.terms().contains(&v), "{}", share.terms());
        // Told no versions, a part reads what its reader holds and says it.
        let share = Share::new(1, 2, when(), BTreeMap::new()).unwrap();
        assert!(share.table("s3://bucket/v", 4, listed(&none)).is_ok());
        assert_eq!(share.versions(), BTreeMap::from([(v, of_none(4))]));
        // The name a table has among readers is the same on every reader, of every build.
        assert_eq!(t, "aa1103a2c16504b0");
    }

    #[test]
    fn a_part_asked_at_another_list_of_a_version_is_refused_when_its_plan_first_reads_the_table() {
        let names = [Path::from("data/a.parquet"), Path::from("data/b.parquet"), Path::from("data/c.parquet")];
        let t = named("s3://bucket/t");
        let (first, second) = ((&names[0], 10, 1, -5, 9), (&names[1], 20, 2, 7, 8));
        // The reader that asks holds version 5 as these two files, and says so with the version.
        let asked = Ranked::of([first, second].into_iter()).at(5);
        assert_eq!(asked.to_string(), format!("5 of 2 files {:016x}", asked.list));
        let read = |list: Vec<Listed<'_>>| {
            let share = Share::new(1, 2, when(), BTreeMap::from([(t.clone(), asked)])).unwrap();
            let part = share.table("s3://bucket/t", 5, || Arc::new(Ranked::of(list.into_iter())));
            (part.map(|_| ()).map_err(|err| err.to_string()), share)
        };
        // A reader that holds the same list, in whatever order it came by it, plans its part and says
        // what it was asked at.
        let (planned, share) = read(vec![second, first]);
        assert!(planned.is_ok(), "{planned:?}");
        assert_eq!(share.versions(), BTreeMap::from([(t.clone(), asked)]));
        // One whose list of that version differs, in a file, in a file's name, its bytes, its rows or
        // the times of its rows, is refused there, in words that say both lists; and it has read no table.
        for other in [None, Some((&names[2], 20, 2, 7, 8)), Some((&names[1], 21, 2, 7, 8)), Some((&names[1], 20, 3, 7, 8)), Some((&names[1], 20, 2, 6, 8)), Some((&names[1], 20, 2, 7, 10))] {
            let theirs: Vec<Listed<'_>> = [first].into_iter().chain(other).collect();
            let here = Ranked::of(theirs.iter().copied()).at(5);
            let (planned, share) = read(theirs);
            let refused = planned.unwrap_err();
            assert!(refused.contains(REFUSED) && refused.contains(&format!("asked at version {asked} of a table")) && refused.contains(&format!("is another: {here}")), "{refused}");
            assert!(share.versions().is_empty() && share.terms().contains(&format!("{t}@5 not read")), "{}", share.terms());
        }
    }

    /// What a reader that asks says of the part it asks for, `"share"` in
    /// its request's body: part `part` of `of` of a question asked at
    /// `asked`, its tables to be read at `versions`, by a reader of this
    /// build.
    pub(crate) fn said(part: usize, of: usize, asked: SystemTime, versions: &BTreeMap<String, At>) -> serde_json::Value {
        let asked_ns = match asked.duration_since(UNIX_EPOCH) {
            Ok(since) => since.as_nanos() as i64,
            Err(before) => -(before.duration().as_nanos() as i64),
        };
        Sent::said(part, of, asked_ns, versions)
    }

    #[test]
    fn what_a_request_says_of_its_part_is_read_or_refused() {
        use serde_json::{json, Value};
        let at = At { version: 7, files: 412, list: 0x0123_4567_89ab_cdef };
        let told = BTreeMap::from([("89abcdef01234567".to_string(), at)]);
        let whole = said(1, 4, when(), &told);
        let sent = Sent::of(&whole).unwrap();
        assert_eq!((sent.part, sent.parts(), sent.asked, sent.build.as_str()), (1, 4, when(), build()));
        assert_eq!(sent.versions, told);
        sent.of_this_build().unwrap();
        // With one key changed, or taken away.
        let with = |key: &str, value: Value| {
            let mut said = whole.as_object().unwrap().clone();
            said.insert(key.to_string(), value);
            Sent::of(&Value::Object(said))
        };
        let without = |key: &str| {
            let mut said = whole.as_object().unwrap().clone();
            said.remove(key);
            Sent::of(&Value::Object(said))
        };
        // The one part of one, no version told, an instant before 1970 and the digest in capitals: all read.
        assert_eq!(with("part", json!(0)).map(|sent| sent.part), Ok(0));
        assert_eq!(Sent::of(&json!({"part": 0, "of": 1, "asked_ns": 0, "versions": {}, "build": "b"})).map(|sent| (sent.of, sent.asked, sent.versions.len())), Ok((1, UNIX_EPOCH, 0)));
        assert_eq!(with("asked_ns", json!(-1_500_000_000)).map(|sent| sent.asked), Ok(UNIX_EPOCH - Duration::from_millis(1_500)));
        assert_eq!(with("versions", json!({"t": {"version": 7, "files": 412, "list": "0123456789ABCDEF"}})).map(|sent| sent.versions["t"]), Ok(at));
        // Every instant nanoseconds in 64 bits say is one a reader's clock says: none is refused here
        // for where it is, and the one too far to be a date is refused where the part is planned.
        for asked_ns in [i64::MAX, i64::MIN] {
            assert!(with("asked_ns", json!(asked_ns)).is_ok(), "{asked_ns}");
        }
        // What is not read is refused in words that say what is wrong and what is read.
        let wrong: Vec<(&str, std::result::Result<Sent, String>, &str)> = vec![
            ("a number", Sent::of(&json!(3)), "it is not read"),
            ("a list", Sent::of(&json!([1, 4])), "it is not read"),
            ("words", Sent::of(&json!("part 1 of 4")), "it is not read"),
            ("no part", without("part"), "it does not say all it must"),
            ("no count of parts", without("of"), "it does not say all it must"),
            ("no instant", without("asked_ns"), "it does not say all it must"),
            ("no versions", without("versions"), "it does not say all it must"),
            ("no build", without("build"), "it does not say all it must"),
            ("a key that is not known", with("parts", json!(4)), r#"it has "parts", which is not known"#),
            ("a part below 0", with("part", json!(-1)), r#""part" must be"#),
            ("a part and a half", with("part", json!(1.5)), r#""part" must be"#),
            ("a part in words", with("part", json!("1")), r#""part" must be"#),
            ("a part beyond the parts", with("part", json!(4)), "there is no part 4 of 4"),
            ("no parts", with("of", json!(0)), "there is no part 1 of 0"),
            ("more parts than a question is of", with("of", json!(MOST_PARTS + 1)), "4096 parts at the most"),
            ("an instant and a half", with("asked_ns", json!(1.5)), r#""asked_ns" must be"#),
            ("an instant in words", with("asked_ns", json!("now")), r#""asked_ns" must be"#),
            ("an instant more than 292 years from 1970", with("asked_ns", json!(u64::MAX)), "292 years"),
            ("versions in a list", with("versions", json!([7])), r#""versions" must say"#),
            ("a version alone", with("versions", json!({"t": 7})), r#""versions" must say"#),
            ("a version without its list", with("versions", json!({"t": {"version": 7, "files": 412}})), r#""versions" must say"#),
            ("a version with more than is known", with("versions", json!({"t": {"version": 7, "files": 412, "list": "0123456789abcdef", "rows": 9}})), r#""versions" must say"#),
            ("a version below 0", with("versions", json!({"t": {"version": -7, "files": 412, "list": "0123456789abcdef"}})), r#""versions" must say"#),
            ("files and a half", with("versions", json!({"t": {"version": 7, "files": 1.5, "list": "0123456789abcdef"}})), r#""versions" must say"#),
            ("a digest that is a number", with("versions", json!({"t": {"version": 7, "files": 412, "list": 81985529216486895u64}})), r#""versions" must say"#),
            ("a digest of fifteen digits", with("versions", json!({"t": {"version": 7, "files": 412, "list": "0123456789abcde"}})), r#""versions" must say"#),
            ("a digest of seventeen digits", with("versions", json!({"t": {"version": 7, "files": 412, "list": "0123456789abcdef0"}})), r#""versions" must say"#),
            ("a digest of other letters", with("versions", json!({"t": {"version": 7, "files": 412, "list": "0123456789abcdeg"}})), r#""versions" must say"#),
            ("a digest with a sign", with("versions", json!({"t": {"version": 7, "files": 412, "list": "+123456789abcdef"}})), r#""versions" must say"#),
            ("a build of no words", with("build", json!("")), r#""build" must say"#),
            ("a build that is a number", with("build", json!(102)), r#""build" must say"#),
            // Nothing is said of a lane: each reader tells the whole question's from its own part.
            ("the lane of the whole question", with("long_by", json!("rows")), "which is not known"),
        ];
        for (what, read, why) in wrong {
            let refused = read.map(|_| ()).expect_err(what);
            assert!(refused.contains(why), "{what}: {refused}");
            // But for a part that is none of the parts, what `"share"` is read as is said with it.
            assert!(refused.contains(SENT) || refused.starts_with("there is no part "), "{what}: {refused}");
        }
        // A part asked by another build is refused, in the words every refusal of a part begins with.
        let another = with("build", json!("0.0.0 (another)")).unwrap().of_this_build().unwrap_err().to_string();
        assert!(another.contains(REFUSED) && another.contains("[0.0.0 (another)]") && another.contains(&format!("[{}]", build())), "{another}");
    }

    #[test]
    fn a_part_is_of_a_question_asked_lately_by_its_readers_clock() {
        let now = UNIX_EPOCH + Duration::from_secs(1_900_000_000);
        let (longest, apart, nanosecond) = (Duration::from_secs(300), CLOCKS_APART, Duration::from_nanos(1));
        let lately = |asked: SystemTime, longest: Option<Duration>| Sent::of(&said(0, 2, asked, &BTreeMap::new())).unwrap().asked_lately(longest, now).map_err(|err| err.to_string());
        // Asked now, a moment ago, and as long ago as a question may run here with what two readers'
        // clocks may be apart.
        for asked in [now, now - Duration::from_millis(3), now - longest, now - longest - apart] {
            assert_eq!(lately(asked, Some(longest)), Ok(()), "{asked:?}");
        }
        // A nanosecond longer ago, it is refused: in words that say both times.
        let long_ago = lately(now - longest - apart - nanosecond, Some(longest)).unwrap_err();
        assert!(long_ago.contains(REFUSED) && long_ago.contains("asked 305 s ago by this reader's clock") && long_ago.contains("may run 300 s here"), "{long_ago}");
        // A reader that lets a question run as long as it takes holds the instant to no time before now.
        for asked in [now - longest - apart - nanosecond, UNIX_EPOCH, UNIX_EPOCH - Duration::from_secs(200 * 365 * 86_400)] {
            assert_eq!(lately(asked, None), Ok(()), "{asked:?}");
        }
        // After now: as far as two clocks may be apart and no further, whatever a question's time.
        for longest in [Some(longest), None] {
            assert_eq!(lately(now + apart, longest), Ok(()));
            let ahead = lately(now + apart + nanosecond, longest).unwrap_err();
            assert!(ahead.contains(REFUSED) && ahead.contains("asked 5 s from now by this reader's clock") && ahead.contains("no more than 5 s apart"), "{ahead}");
        }
    }

    #[test]
    fn a_part_is_asked_with_the_deployments_secret_and_with_nothing_near_it() {
        // As a file has it, with the end of its line.
        let peers = Peers::of(b"  among the readers of one deployment\n").unwrap();
        // What a reader that was started with `secret` asks with shows that it is one of theirs.
        let is_one = |peers: &Peers, secret: &[u8]| peers.door().asked(Door::of(secret).unwrap().asks().1.as_bytes(), std::time::Instant::now(), SystemTime::now()).is_ok();
        let admits = |secret: &[u8]| is_one(&peers, secret);
        assert!(admits(b"among the readers of one deployment"));
        // Nothing near it is the secret: nothing, the secret's first bytes, and the secret with more
        // after it.
        let near: [&[u8]; 8] = [
            b"",
            b"a",
            b"among the readers of one deployment\0",
            b"among the readers of one deploymen",
            b"among the readers of one deployment!",
            b"Among the readers of one deployment",
            b"among the readers of one deploymenu",
            b"among the readers of one  deployment",
        ];
        for other in near {
            assert!(!admits(other), "{}", String::from_utf8_lossy(other));
        }
        // The secret itself shows nothing, and is none to send.
        assert!(peers.door().asked(b"among the readers of one deployment", std::time::Instant::now(), SystemTime::now()).is_err());
        // It is never printed.
        assert_eq!(format!("{peers:?}"), "Peers(a secret)");
        // No secret, and one that is not a line, are no setting: the reader does not start with
        // them. A tab is a byte below a space wherever it stands in the secret.
        let of_a_length = |with: &str| format!("a secret that is long enough {with} to be one");
        assert!(Peers::of(of_a_length("and is one line").as_bytes()).is_ok());
        for none in [String::new(), " \n\t".to_string(), of_a_length("in two\nlines"), of_a_length("with a\ttab"), of_a_length("with the byte \x7f"), of_a_length("with the byte \0")] {
            assert!(Peers::of(none.as_bytes()).is_err(), "{none:?}");
        }
        // Nor is one of fewer bytes than a secret is of: the shortest that is taken, with and without
        // space around it, and those a byte shorter. What is said of them says nothing of them.
        let least = "k".repeat(SECRET_LEAST);
        assert!(Peers::of(least.as_bytes()).is_ok() && Peers::of(format!("  {least}\n").as_bytes()).is_ok());
        for few in [least[1..].to_string(), format!(" {} \n", &least[1..]), "a word".to_string()] {
            let refused = Peers::of(few.as_bytes()).unwrap_err().to_string();
            assert!(refused.contains("fewer than 32 bytes") && !refused.contains(few.trim()), "{refused}");
        }
        // Named by its file, which has to be there: the one the reader is started with, and without
        // it the one the environment names. With neither, the reader was not told that it has peers.
        let (path, other) = (std::env::temp_dir().join(format!("siglake-shared-secret-{}", std::process::id())), std::env::temp_dir().join(format!("siglake-shared-secret-of-the-environment-{}", std::process::id())));
        let (kept, named): (&[u8], &[u8]) = (b"kept in a file, as a deployment keeps its secret", b"named by the environment, where the reader was given none");
        std::fs::write(&path, [kept, b"\n"].concat()).unwrap();
        std::fs::write(&other, [named, b"\n"].concat()).unwrap();
        let admitted = |given: Option<&std::path::Path>, of_the_environment: Option<&std::path::Path>, borne: &[u8]| Peers::named(given, of_the_environment).unwrap().is_some_and(|peers| is_one(&peers, borne));
        assert!(admitted(Some(&path), None, kept) && !admitted(Some(&path), None, &[kept, b" and more"].concat()));
        assert!(admitted(Some(&path), Some(&other), kept) && !admitted(Some(&path), Some(&other), named));
        assert!(admitted(None, Some(&other), named) && !admitted(None, Some(&other), kept));
        assert!(Peers::named(None, None).unwrap().is_none());
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_file(&other).unwrap();
        // A file that is not there. One the reader was given is said by its name.
        for of_the_environment in [None, Some(other.as_path())] {
            let missing = format!("{:#}", Peers::named(Some(&path), of_the_environment).unwrap_err());
            assert!(missing.contains(&format!("read the peers' secret at {}", path.display())), "{missing}");
        }
        // One the environment names is said by the variable alone, which names a file: what the
        // variable holds is not said, in the words or in what is written of the error for a log.
        // Where someone took the variable for the secret's own, that would be the secret.
        let taken_for_it = std::path::Path::new("the secret itself, put where the name of its file goes");
        let missing = Peers::named(None, Some(taken_for_it)).unwrap_err();
        for said in [format!("{missing:#}"), format!("{missing:?}")] {
            assert!(said.contains("read the peers' secret at the file that SIGLAKE_PEER_SECRET_FILE names") && !said.contains("the secret itself"), "{said}");
        }
        // A file that holds no secret, or one of too few bytes, is no setting either: said in the
        // same way, with why.
        for (held, why) in [(" \n", "the secret is empty"), ("a word\n", "fewer than 32 bytes")] {
            std::fs::write(&path, held).unwrap();
            let given = format!("{:#}", Peers::named(Some(&path), None).unwrap_err());
            assert!(given.contains(&format!("the peers' secret at {}", path.display())) && given.contains(why), "{given}");
            let of_the_environment = format!("{:#}", Peers::named(None, Some(&path)).unwrap_err());
            assert!(of_the_environment.contains("the peers' secret at the file that SIGLAKE_PEER_SECRET_FILE names") && of_the_environment.contains(why), "{of_the_environment}");
            assert!(!of_the_environment.contains(&path.display().to_string()) && !of_the_environment.contains("a word"), "{of_the_environment}");
        }
        std::fs::remove_file(&path).unwrap();
    }

    /// Record `row`'s time, as [`records`] makes it.
    pub(crate) fn time(row: usize) -> i64 {
        1_700_000_000_000_000_000 + row as i64 * 1_000_000_000
    }

    /// The rows of the table the tests of the parts read.
    pub(crate) const ROWS: usize = 2_300;

    /// A reader of `logs`, 2,300 log records in five files of 300 to 700
    /// rows in row groups of 97, made under `dir`, that has read the
    /// table's list of files. The table is one whose indexes hold the values
    /// of its columns and list its rows by the minute, as its files' do.
    pub(crate) async fn reader(dir: &std::path::Path) -> Engine {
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
    /// one, its scans read in one stream too. No read of the store is sent
    /// a second time for being slow, as a reader does unless told
    /// ([`Options::second_request_ms`]): the tests count the requests a
    /// reader makes, and on a busy machine a read of a local file is slow
    /// often enough to be asked for twice.
    pub(crate) fn of_streams(streams: usize) -> Options {
        let scan_partitions = if streams == 1 { 1 } else { Options::default().scan_partitions };
        Options { target_partitions: streams, scan_partitions, second_request_ms: 0, ..Options::default() }
    }

    /// A reader, set so, of the table made under `dir`, that has read the
    /// table's list of files.
    pub(crate) async fn opened(dir: &std::path::Path, options: Options) -> Engine {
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
    pub(crate) async fn asked(engine: &Engine, sql: &str) -> DataFrame {
        engine.load_named(sql).await.unwrap();
        engine.asked(sql, None).await.unwrap_or_else(|err| panic!("{sql}: {err}"))
    }

    /// The question asked as `frame` and its plan, made of `share` where
    /// one is given. The parts of a question are planned of one asking of
    /// it, so that they are of one question, asked at one time.
    pub(crate) async fn planned_of(frame: &DataFrame, share: Option<&Arc<Share>>) -> Result<(LogicalPlan, Arc<dyn ExecutionPlan>)> {
        let (state, question) = frame.clone().into_parts();
        let state = match share {
            Some(share) => share.told_to(state)?,
            None => state,
        };
        let plan = state.create_physical_plan(&question).await?;
        Ok((question, plan))
    }

    /// The question `sql` and its plan, made of `share` where one is given.
    pub(crate) async fn planned(engine: &Engine, sql: &str, share: Option<&Arc<Share>>) -> (LogicalPlan, Arc<dyn ExecutionPlan>) {
        planned_of(&asked(engine, sql).await, share).await.unwrap_or_else(|err| panic!("{sql}: {err}"))
    }

    /// The rows `plan` gives, each as a line of text, in the order given.
    pub(crate) async fn given(engine: &Engine, plan: Arc<dyn ExecutionPlan>) -> Vec<String> {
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

    pub(crate) fn sorted(mut lines: Vec<String>) -> Vec<String> {
        lines.sort();
        lines
    }

    /// What the reader's table has been asked and read since it was made.
    pub(crate) fn work(engine: &Engine) -> (u64, u64) {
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
            let plan = |told: BTreeMap<String, At>| {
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
            // With the list of its files, as the reader says them of the version it would ask parts at.
            let at = read[&table];
            assert_eq!((at.version, (table.clone(), at)), (version, engine.tables()[0].1.asked_at().await.unwrap()), "{sql}");
            let (planned, again, _) = plan(read.clone()).await;
            assert!(planned.is_ok() && again == read, "{sql}: {planned:?}, {again:?}");
            // Told a version the table has not come to, it is refused, and says which the reader holds.
            let (planned, read, _) = plan(BTreeMap::from([(table.clone(), At { version: version + 1, ..at })])).await;
            assert!(planned.as_ref().is_err_and(|said| said.contains(REFUSED) && said.contains(&format!("holds at version {version}")) && said.contains(&format!("the store has no version {}", version + 1))), "{sql}: {planned:?}");
            assert!(read.is_empty(), "{sql}: {read:?}");
            // Told the version of another table and not of this one, it is refused, and has read nothing:
            // the table is one the reader that asked does not read, or names otherwise. The table it
            // was told and did not read is said.
            let other = named("s3://x");
            let (planned, read, terms) = plan(BTreeMap::from([(other.clone(), At { version: 1, ..at })])).await;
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
    ///
    /// A part is planned at no version earlier than its reader answered
    /// from when the part's question was asked. The readers of the two
    /// later versions are as readers that answered from the earliest and
    /// went on from it an hour from now ([`LogsTable::left_at`]): a part
    /// told an earlier version is theirs to plan whenever a test says its
    /// question was asked. What holds a part to that has tests of its own.
    pub(crate) async fn at_three_versions(dir: &std::path::Path) -> ([Engine; 3], Table, Store) {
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
        let earliest = held(&early);
        for later in [&middle, &late] {
            later.tables()[0].1.left_at(earliest, an_hour_on());
        }
        ([early, middle, late], table, store)
    }

    /// The rows each of the three versions holds.
    pub(crate) const AT_THREE: [usize; 3] = [1_500, 2_300, 1_800];

    /// The version a reader answers its own questions from.
    fn held(engine: &Engine) -> u64 {
        engine.tables()[0].1.snapshot().unwrap().0
    }

    /// The name of the tests' table among readers, and the version `engine`
    /// answers from as it would ask the parts of a question at it.
    pub(crate) async fn asked_at(engine: &Engine) -> (String, At) {
        engine.tables()[0].1.asked_at().await.unwrap()
    }

    /// The name of the tests' table among readers, and the version each of
    /// `readers` answers from, as it would ask the parts of a question at it.
    async fn asked_at_each(readers: &[Engine]) -> (String, Vec<At>) {
        let mut ats = Vec::new();
        for reader in readers {
            ats.push(asked_at(reader).await.1);
        }
        (asked_at(&readers[0]).await.0, ats)
    }

    /// The version the tests' table under `dir` is at now, as a reader
    /// opened for that would ask the parts of a question at it: for a test
    /// that tells a part a version none of its readers holds.
    async fn asked_at_newest(dir: &std::path::Path) -> At {
        asked_at(&opened(dir, of_streams(4)).await).await.1
    }

    /// The answer to `sql` by `of` parts planned by `engine`, each told to
    /// read `table` at the version `at`, put together: its rows as lines,
    /// in their order. With the shares the parts were planned of.
    async fn in_parts_at(engine: &Engine, sql: &str, of: usize, table: &str, at: At) -> Result<(Vec<String>, Vec<Arc<Share>>)> {
        let frame = asked(engine, sql).await;
        let shares: Vec<Arc<Share>> = (0..of).map(|part| Share::new(part, of, when(), BTreeMap::from([(table.to_string(), at)])).unwrap()).collect();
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
        // Each version as its own reader would ask parts at it.
        let (table, mut ats) = (asked_at(&readers[0]).await.0, Vec::new());
        for reader in &readers {
            ats.push(asked_at(reader).await.1);
        }
        assert_eq!(ats.iter().map(|at| at.version).collect::<Vec<_>>(), versions);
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
            for (told, at) in ats.iter().enumerate() {
                for (sql, whole) in questions.iter().zip(&whole[told]) {
                    for of in [1, 2, 3] {
                        // The parts are of the version told: together they answer as its own reader does,
                        // whether the reader that plans them holds an earlier version or a later one.
                        let (parts, shares) = in_parts_at(reader, sql, of, &table, *at).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
                        assert_eq!(&parts, whole, "{sql}: {of} parts at version {at}, planned by the reader of version {}", versions[asked]);
                        // And each says that version and its list, in what it read and in its terms.
                        for share in &shares {
                            assert_eq!(share.versions(), BTreeMap::from([(table.clone(), *at)]), "{sql}");
                            assert!(share.terms().contains(&format!("{table}@{at} by ")), "{sql}: {}", share.terms());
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
        let (early, late) = (&readers[0], &readers[2]);
        // Each version as its own reader would ask parts at it, while the store has them all.
        let (name, mut ats) = (asked_at(late).await.0, Vec::new());
        for reader in &readers {
            ats.push(asked_at(reader).await.1);
        }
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
            for gone in [ats[0], ats[1], At { version: newest + 5, ..ats[2] }] {
                let refused = in_parts_at(late, sql, 2, &name, gone).await.unwrap_err().to_string();
                assert!(refused.contains(REFUSED) && refused.contains(&format!("the store has no version {}", gone.version)), "{sql}: {refused}");
            }
            // Nothing is kept of a version that was refused.
            assert!(logs.told_versions().iter().all(|kept| *kept == newest), "{sql}: {:?}", logs.told_versions());
            // The newest version, which neither reader holds, is read by both: by the one whose own
            // version has left the store as well. It lists the files the latest of the three did.
            for reader in [early, late] {
                let (parts, _) = in_parts_at(reader, sql, 2, &name, At { version: newest, ..ats[2] }).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
                let whole = sorted(given(late, planned(late, sql, None).await.1).await);
                assert_eq!(parts, whole, "{sql}");
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The number of a version that upkeep has taken out may come to be
    /// another version's: what a writer that was silent for too long puts at
    /// the freed name. It is read as that number, and a part that was told
    /// the version there was is refused, for its list is another.
    #[tokio::test]
    async fn a_part_told_a_version_whose_number_is_another_versions_now_is_refused() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-freed-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let (early, late) = (&readers[0], &readers[2]);
        let (name, was) = asked_at(early).await;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
        table.expire(now + 1).await.unwrap().unwrap();
        let newest = table.version();
        tokio::time::sleep(Duration::from_millis(20)).await;
        siglake::upkeep::retire(&store, Shape::Otel, Duration::ZERO, false, &mut siglake::upkeep::Report::default()).await.unwrap();
        assert_eq!(siglake::iceberg::versions(&store).await.unwrap(), [newest]);
        let metadata = dir.join("logs/metadata");
        std::fs::copy(metadata.join(format!("v{newest}.metadata.json")), metadata.join(format!("v{}.metadata.json", was.version))).unwrap();
        let read = siglake::iceberg::read_snapshot_at(&store, Shape::Otel, was.version, true).await.unwrap().read().unwrap();
        assert!(read.version == was.version && read.files.len() != was.files, "{} files, where there were {}", read.files.len(), was.files);
        for sql in ["select body from logs", "select count(*) from logs", "select service_name, count(*) from logs group by service_name"] {
            let refused = in_parts_at(late, sql, 2, &name, was).await.unwrap_err().to_string();
            assert!(refused.contains(REFUSED) && refused.contains("list of that version is another"), "{sql}: {refused}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A reader keeps no more of the versions that parts are asked at than it
    /// has room for: a part asked at one there is none for is refused, in
    /// words that say how much it takes and what gives more, and the reader's
    /// own questions are answered as ever.
    #[tokio::test]
    async fn a_part_told_a_version_there_is_no_room_to_keep_is_refused() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-no-room-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let (name, was) = asked_at(&readers[0]).await;
        let sql = "select service_name, count(*) from logs group by service_name";
        for (most, keeps) in [(1, false), (1 << 20, true), (0, true)] {
            let late = opened(&dir, crate::Options { versions_for_parts_bytes: most, ..of_streams(4) }).await;
            let whole = sorted(given(&late, planned(&late, sql, None).await.1).await);
            // It has left every version before the one it holds a moment ago.
            late.tables()[0].1.left_at(was.version, SystemTime::now() + Duration::from_secs(60));
            let part = in_parts_at(&late, sql, 2, &name, was).await;
            assert_eq!(late.versions_for_parts() > 0, keeps);
            match part {
                Ok(_) => assert!(keeps),
                Err(refused) => {
                    let refused = refused.to_string();
                    assert!(!keeps && refused.contains(REFUSED) && refused.contains("takes 1 MiB, of 0 MiB") && refused.contains("--parts-versions-mib"), "{refused}");
                }
            }
            assert_eq!(sorted(given(&late, planned(&late, sql, None).await.1).await), whole);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_at_a_version_whose_files_are_leaving_fails_and_is_never_short_of_rows() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-leaving-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let (middle, late) = (&readers[1], &readers[2]);
        let (name, between) = asked_at(middle).await;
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
                match in_parts_at(late, sql, of, &name, between).await {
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
        let ((name, earliest), between) = (asked_at(&readers[0]).await, asked_at(middle).await.1);
        // The earliest version without its list of files is read from its metadata and its manifests,
        // which say the files the list said: the part is asked at the list, and is not refused.
        let metadata = dir.join("logs/metadata");
        std::fs::remove_file(metadata.join(format!("v{}.files.json.zst", versions[0]))).unwrap();
        let (parts, _) = in_parts_at(middle, "select count(*) from logs", 2, &name, earliest).await.unwrap();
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
            let refused = in_parts_at(late, sql, 2, &name, earliest).await.unwrap_err().to_string();
            assert!(refused.contains(REFUSED) && refused.contains("indexes say other things"), "{sql}: {refused}");
            read.push(late.reads.snapshot().0 - before);
        }
        // The version was read once, for the first of them: it is kept, and given to no part.
        assert_eq!(late.tables()[0].1.told_versions(), [versions[0]]);
        assert!(read[0] >= 1 && read[1..] == [0, 0], "{read:?}");
        // The version between the two says what the reader's own does, and is planned at.
        assert_eq!(in_parts_at(late, "select count(*) from logs", 2, &name, between).await.unwrap().0, [AT_THREE[1].to_string()]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_files_of_a_version_are_ranked_once_for_the_parts_planned_at_it_and_never_for_a_whole_question() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-ranked-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let late = &readers[2];
        let ((name, earliest), logs) = (asked_at(&readers[0]).await, late.tables()[0].1.clone());
        // Questions that are not parts rank no version's files and read no version but the reader's own.
        for sql in scans().iter().map(String::as_str).chain(["select count(*) from logs", "select service_name, count(*) from logs group by service_name"]) {
            late.run(sql).await.unwrap();
        }
        assert!(logs.ranked_versions().is_empty() && logs.told_versions().is_empty());
        let share = |part: usize, told: Option<At>| Share::new(part, 2, when(), told.map(|at| (name.clone(), at)).into_iter().collect()).unwrap();
        // Two parts, of shares of their own as the parts of two questions are, at the version the
        // reader holds: told from one ranking of its files.
        let (first, second) = (logs.part_of(&share(0, None)).await.unwrap(), logs.part_of(&share(1, None)).await.unwrap());
        assert!(first.ranked_as(&second));
        assert_eq!(logs.ranked_versions(), [versions[2]]);
        // And at a version told: from one ranking of that version's files, which is not the other's.
        let (third, fourth) = (logs.part_of(&share(0, Some(earliest))).await.unwrap(), logs.part_of(&share(1, Some(earliest))).await.unwrap());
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
        let (middle, late) = (&readers[1], &readers[2]);
        let (name, earliest) = asked_at(&readers[0]).await;
        let share = |part: usize| Share::new(part, 3, when(), BTreeMap::from([(name.clone(), earliest)])).unwrap();
        let requests = |engine: &Engine| engine.reads.snapshot().0;
        // One part alone, by one reader: what reading the version's list takes.
        let before = requests(middle);
        middle.tables()[0].1.part_of(&share(0)).await.unwrap();
        let alone = requests(middle) - before;
        assert!(alone >= 1);
        // Three at once, by another, whose store holds the list back until each of the three has
        // come to wait for it: no more than that, by one read.
        let (logs, store) = Holding::of(&late.tables()[0].1).await;
        let (list, at_once) = (list_of(earliest.version), requests(late));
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
        let (name, ats) = asked_at_each(&readers).await;
        let share = |at: At| Share::new(0, 1, when(), BTreeMap::from([(name.clone(), at)])).unwrap();
        let (logs, store) = Holding::of(&readers[2].tables()[0].1).await;
        // A part told the earliest version waits for that version's list, which the store holds back.
        let (list, slow) = (list_of(versions[0]), share(ats[0]));
        store.hold(&list);
        let waiting = logs.part_of(&slow);
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        until("the version's list to be asked for", || store.asked(&list) == 1).await;
        // Meanwhile a part told the version after it is planned, of that version, and one at the
        // version the reader holds: neither waits for a list that is not its own.
        for at in [ats[1], ats[2]] {
            let other = share(at);
            let planned = tokio::time::timeout(Duration::from_secs(20), logs.part_of(&other)).await;
            assert!(planned.expect("a part waited for the read of a version it was not told").is_ok());
            assert_eq!(other.versions(), BTreeMap::from([(name.clone(), at)]));
        }
        assert_eq!(logs.told_versions(), [versions[1]]);
        assert!(futures::poll!(&mut waiting).is_pending());
        store.let_go(&list);
        waiting.await.unwrap();
        assert_eq!((slow.versions(), logs.told_versions()), (BTreeMap::from([(name.clone(), ats[0])]), vec![versions[0], versions[1]]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn no_more_versions_are_read_at_once_for_parts_than_a_reader_keeps() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-reads-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let name = asked_at(&readers[0]).await.0;
        let (logs, holding) = Holding::of(&readers[2].tables()[0].1).await;
        let most = crate::provider::TOLD_READ_AT_ONCE;
        // The table takes one commit more than a reader reads versions at once, and this reader
        // follows it to none of them: so many versions after the one it holds, each as a reader
        // that holds it would ask parts at it.
        let how = ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() };
        let mut ats = Vec::new();
        for at in 0..=most {
            put_as(&store, &mut table, &format!("f{at}"), &records(2_300 + 100 * at, 100, "prompt"), Shape::Otel, true, &how).await;
            ats.push(asked_at_newest(&dir).await);
        }
        let lists: Vec<String> = ats.iter().map(|at| list_of(at.version)).collect();
        let share = |at: At| Share::new(0, 1, when(), BTreeMap::from([(name.clone(), at)])).unwrap();
        let (read, refused_at) = (|| logs.work.versions_read_for_parts.load(Relaxed), || logs.work.parts_refused_at_reads.load(Relaxed));
        assert_eq!((read(), refused_at()), (0, 0));
        // The store holds every list back. A part told each of the first so many waits for the read
        // of its own version.
        lists.iter().for_each(|list| holding.hold(list));
        let shares: Vec<Arc<Share>> = ats.iter().map(|at| share(*at)).collect();
        let mut waiting: Vec<_> = shares[..most].iter().map(|share| Box::pin(logs.part_of(share))).collect();
        for part in waiting.iter_mut() {
            assert!(futures::poll!(part.as_mut()).is_pending());
        }
        for list in &lists[..most] {
            until("each version's list to be asked for", || holding.asked(list) == 1).await;
        }
        assert_eq!((read(), refused_at()), (most as u64, 0));
        // A part told one version more is refused, in words that say the versions being read. No
        // read is begun for it and nothing is asked of the store; it does not wait.
        let refused = tokio::time::timeout(Duration::from_secs(20), logs.part_of(&shares[most])).await.expect("a part told one version more than are read at once waited for a read").unwrap_err().to_string();
        let being_read = ats[..most].iter().map(|at| at.version.to_string()).collect::<Vec<_>>().join(", ");
        assert!(refused.contains(REFUSED) && refused.contains(&format!("is reading {most} other versions")) && refused.contains(&format!("({being_read})")), "{refused}");
        assert!(refused.contains(&format!("it starts no read of version {}", ats[most].version)), "{refused}");
        assert_eq!((read(), refused_at(), holding.asked(&lists[most])), (most as u64, 1, 0));
        // A part told a version that is being read waits for that read and begins none; and one at
        // the version the reader holds is planned.
        let joined = share(ats[0]);
        let joins = logs.part_of(&joined);
        tokio::pin!(joins);
        assert!(futures::poll!(&mut joins).is_pending());
        logs.part_of(&Share::new(0, 1, when(), BTreeMap::new()).unwrap()).await.unwrap();
        assert_eq!((read(), refused_at()), (most as u64, 1));
        // One read ends: the two parts that waited for it are planned, of one asking for the list.
        // Now the version that was refused is read.
        holding.let_go(&lists[0]);
        waiting.remove(0).await.unwrap();
        joins.await.unwrap();
        assert_eq!(holding.asked(&lists[0]), 1);
        let again = share(ats[most]);
        let last = logs.part_of(&again);
        tokio::pin!(last);
        assert!(futures::poll!(&mut last).is_pending());
        until("the list of the version that was refused to be asked for", || holding.asked(&lists[most]) == 1).await;
        assert_eq!((read(), refused_at()), (most as u64 + 1, 1));
        // The store lets go of the rest, and every part is planned of the version it was told.
        lists[1..].iter().for_each(|list| holding.let_go(list));
        for part in waiting {
            part.await.unwrap();
        }
        last.await.unwrap();
        for (share, at) in shares[..most].iter().chain([&again]).zip(ats[..most].iter().chain([&ats[most]])) {
            assert_eq!(share.versions(), BTreeMap::from([(name.clone(), *at)]));
        }
        assert_eq!((read(), refused_at()), (most as u64 + 1, 1));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_is_planned_at_no_version_earlier_than_its_reader_answered_from_when_its_question_was_asked() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-not-before-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let (_, store, mut table) = made_as(&dir, "logs", TableOptions { positions: true, fields: true, minutes: true, index: Some(set.parse().unwrap()), ..TableOptions::default() }).await;
        let how = ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() };
        put_as(&store, &mut table, "a", &records(0, 300, "prompt"), Shape::Otel, true, &how).await;
        // A reader that reads the table at its first version. The table takes two commits, and the
        // reader goes on to the second of them: it leaves the first version and passes one by.
        let follows = opened(&dir, of_streams(4)).await;
        let logs = follows.tables()[0].1.clone();
        let (name, first) = asked_at(&follows).await;
        put_as(&store, &mut table, "b", &records(300, 300, "prompt"), Shape::Otel, true, &how).await;
        let second = asked_at_newest(&dir).await;
        put_as(&store, &mut table, "c", &records(600, 300, "prompt"), Shape::Otel, true, &how).await;
        let before = SystemTime::now();
        assert_eq!(logs.follow().await.unwrap(), Some((first.version, table.version())));
        let after = SystemTime::now();
        let third = asked_at(&follows).await.1;
        assert!(first.version < second.version && second.version < third.version);
        let behind = crate::provider::TOLD_BEHIND;
        let share = |asked: SystemTime, at: At| Share::new(0, 2, asked, BTreeMap::from([(name.clone(), at)])).unwrap();
        let (refusals, requests) = (|| logs.work.parts_refused_at_versions_left.load(Relaxed), || follows.reads.snapshot().0);

        // A question asked before the reader went on, or after by less than a reader that asks may
        // be behind: its parts are planned at the version this reader answered from then, though it
        // has left it since, and at the version it passed by, which is later than that.
        let while_held = before + behind - Duration::from_secs(1);
        for at in [first, second] {
            let told = share(while_held, at);
            logs.part_of(&told).await.unwrap_or_else(|err| panic!("version {}: {err}", at.version));
            assert_eq!(told.versions(), BTreeMap::from([(name.clone(), at)]));
        }
        assert_eq!((refusals(), logs.told_versions()), (0, vec![first.version, second.version]));

        // A question asked later than that: by then this reader answered from the version it holds,
        // and no part of the question is planned at an earlier one, though the reader keeps both.
        // Refused, in words that say the versions; counted; and nothing is asked of the store.
        let since = after + behind + Duration::from_secs(1);
        let read = requests();
        for at in [first, second] {
            let refused = logs.part_of(&share(since, at)).await.unwrap_err().to_string();
            assert!(refused.contains(REFUSED) && refused.contains(&format!("asked at version {} of a table that this reader holds at version {}", at.version, third.version)), "{refused}");
            assert!(refused.contains(&format!("no version earlier than {}, which this reader answered from {} s before", third.version, behind.as_secs())), "{refused}");
        }
        assert_eq!((refusals(), requests(), logs.told_versions()), (2, read, vec![first.version, second.version]));

        // The version it holds, and a later one that it has not followed its table to, are planned
        // at whenever the question was asked.
        put_as(&store, &mut table, "d", &records(900, 300, "prompt"), Shape::Otel, true, &how).await;
        let fourth = asked_at_newest(&dir).await;
        for asked in [when(), while_held, since, since + Duration::from_secs(86_400)] {
            for at in [third, fourth] {
                logs.part_of(&share(asked, at)).await.unwrap_or_else(|err| panic!("version {}: {err}", at.version));
            }
        }
        assert_eq!(refusals(), 2);

        // A reader that began at a later version answered from no earlier one, and plans no part at
        // one whenever the question is said to have been asked: the first it read is the earliest.
        let began_late = opened(&dir, of_streams(4)).await;
        let late = began_late.tables()[0].1.clone();
        assert_eq!(asked_at(&began_late).await.1, fourth);
        for asked in [when(), while_held, since] {
            for at in [first, third] {
                let refused = late.part_of(&share(asked, at)).await.unwrap_err().to_string();
                assert!(refused.contains(REFUSED) && refused.contains(&format!("no version earlier than {}", fourth.version)) && refused.contains("or is the first it read"), "{refused}");
            }
        }
        assert_eq!((late.work.parts_refused_at_versions_left.load(Relaxed), late.told_versions()), (6, vec![]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_read_of_a_version_goes_on_when_the_part_that_began_it_is_let_go_of() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-let-go-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let ((name, earliest), late) = (asked_at(&readers[0]).await, &readers[2]);
        let share = |part: usize| Share::new(part, 2, when(), BTreeMap::from([(name.clone(), earliest)])).unwrap();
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
        let (name, ats) = asked_at_each(&readers).await;
        let three = |at: At| -> Vec<Arc<Share>> { (0..3).map(|part| Share::new(part, 3, when(), BTreeMap::from([(name.clone(), at)])).unwrap()).collect() };
        let (logs, store) = Holding::of(&readers[2].tables()[0].1).await;
        // The store is away for the version's list. Each of the three parts that waited for the
        // one read is told so, in the store's words: a failure, and no refusal. Nothing is kept.
        let list = list_of(versions[0]);
        store.fail(&list, Some(Fails::Away));
        let came = three_at_once(&logs, &store, &list, &three(ats[0])).await;
        for part in &came {
            let said = part.as_ref().unwrap_err();
            assert!(said.contains("the store is away") && said.contains(&format!("version {}", versions[0])) && !said.contains(REFUSED), "{said}");
        }
        assert!(logs.told_versions().is_empty());
        // The part that comes after it reads again, and with the store back it is planned.
        store.fail(&list, None);
        logs.part_of(&three(ats[0])[0]).await.unwrap();
        assert_eq!((store.asked(&list), logs.told_versions()), (2, vec![versions[0]]));
        // A version the store has not: each of the three is refused, of one look.
        let never = versions[2] + 5;
        let came = three_at_once(&logs, &store, &list_of(never), &three(At { version: never, ..ats[2] })).await;
        for part in &came {
            let said = part.as_ref().unwrap_err();
            assert!(said.contains(REFUSED) && said.contains(&format!("the store has no version {never}")), "{said}");
        }
        assert_eq!(store.asked(&list_of(never)), 1);
        // A read that ends with nothing said: the part that waited is told that, which is a
        // failure, and the next reads again.
        let (list, shares) = (list_of(versions[1]), three(ats[1]));
        store.fail(&list, Some(Fails::Ends));
        let said = logs.part_of(&shares[0]).await.unwrap_err().to_string();
        assert!(said.contains("ended before it said what it found") && !said.contains(REFUSED), "{said}");
        store.fail(&list, None);
        logs.part_of(&shares[1]).await.unwrap();
        assert_eq!((store.asked(&list), logs.told_versions()), (2, vec![versions[0], versions[1]]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_asked_at_another_list_of_a_version_asks_nothing_of_the_tables_files() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-list-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let (middle, late) = (&readers[1], &readers[2]);
        let ((name, between), latest) = (asked_at(middle).await, asked_at(late).await.1);
        let (requests, logs) = (|engine: &Engine| engine.reads.snapshot().0, late.tables()[0].1.clone());
        let another = "this reader's list of that version is another";
        let mut questions = scans();
        questions.extend(["select count(*) from logs", "select service_name, count(*) from logs group by service_name", "select count(*) from logs where word_terms(body, 'answered')"].map(String::from));
        for sql in &questions {
            // Asked at the version the reader holds, as another list of it, of other files or of as
            // many: refused when the plan first reads the table, and nothing was asked of the store or
            // of an index for it.
            for other in [At { list: latest.list ^ 1, ..latest }, At { files: latest.files + 1, ..latest }] {
                let before = (requests(late), work(late));
                let refused = in_parts_at(late, sql, 2, &name, other).await.unwrap_err().to_string();
                assert!(refused.contains(REFUSED) && refused.contains(another) && refused.contains(&format!("asked at version {other} of a table")), "{sql}: {refused}");
                assert_eq!((requests(late), work(late)), before, "{sql}");
            }
        }
        // Asked at a version it does not hold, it reads that version's list, which is how it knows:
        // that and no more, as its reader took to read another version's.
        let before = requests(middle);
        middle.tables()[0].1.part_of(&Share::new(0, 2, when(), BTreeMap::from([(name.clone(), latest)])).unwrap()).await.unwrap();
        let alone = requests(middle) - before;
        for (at, sql) in questions.iter().enumerate() {
            let before = (requests(late), work(late));
            let refused = in_parts_at(late, sql, 2, &name, At { list: between.list ^ 1, ..between }).await.unwrap_err().to_string();
            assert!(refused.contains(REFUSED) && refused.contains(another), "{sql}: {refused}");
            // The list is kept from the first that asked, for the parts that follow.
            assert_eq!((requests(late) - before.0, work(late)), (if at == 0 { alone } else { 0 }, before.1), "{sql}");
        }
        assert_eq!(logs.told_versions(), [between.version]);
        // Asked at the list it has, the reader plans its part.
        assert_eq!(in_parts_at(late, "select count(*) from logs", 2, &name, between).await.unwrap().0, [AT_THREE[1].to_string()]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_share_is_told_to_one_session_once() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-once-told-{}", std::process::id()));
        let engine = reader(&dir).await;
        let frame = asked(&engine, "select body from logs where word_terms(body, 'answered')").await;
        let share = Share::new(0, 2, when(), BTreeMap::new()).unwrap();
        let (state, _) = frame.clone().into_parts();
        assert!(share.told_to(state.clone()).is_ok());
        let refused = share.told_to(state).unwrap_err().to_string();
        assert!(refused.contains(REFUSED) && refused.contains("told to a session before"), "{refused}");
        // So a second planning of a question with a share is refused, and the share's terms stay those
        // of the first: what a second dealt would have been said with them, in the second's time zone.
        let share = Share::new(1, 2, when(), BTreeMap::new()).unwrap();
        assert!(planned_of(&frame, Some(&share)).await.is_ok());
        let terms = share.terms();
        assert!(terms.contains(" by "), "{terms}");
        assert!(planned_of(&frame, Some(&share)).await.unwrap_err().to_string().contains(REFUSED));
        assert_eq!(share.terms(), terms);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_version_is_not_kept_beside_itself_when_the_reader_comes_to_hold_it_while_it_is_read() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-itself-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let name = asked_at(&readers[0]).await.0;
        let (logs, holding) = Holding::of(&readers[2].tables()[0].1).await;
        // The table takes a commit, and a part is told the new version before the reader has
        // followed the table to it: the version's list is asked for, and the store holds it back.
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
        let (newest, asked) = (table.version(), asked_at_newest(&dir).await);
        let (list, told) = (list_of(newest), Share::new(0, 2, when(), BTreeMap::from([(name.clone(), asked)])).unwrap());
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
        assert_eq!((told.versions(), logs.told_versions()), (BTreeMap::from([(name.clone(), asked)]), vec![versions[2]]));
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
        let ((name, between), logs) = (asked_at(&readers[1]).await, late.tables()[0].1.clone());
        let how = ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() };
        // The footers read of the table's files, and the index files opened.
        let read = || (logs.footers.read.load(Relaxed), logs.indexes.work.opened.load(Relaxed));
        // Parts at the version between read the footer of the file the reader's own version lacks,
        // and open its index.
        let (rows, counted) = ("select body from logs", "select count(*) from logs where word_terms(body, 'answered')");
        let before = read();
        assert_eq!(in_parts_at(late, rows, 2, &name, between).await.unwrap().0.len(), AT_THREE[1]);
        let answered = in_parts_at(late, counted, 2, &name, between).await.unwrap().0;
        assert!(read().0 > before.0 && read().1 >= before.1 + 5, "{before:?} {:?}", read());
        // The table takes a commit and the reader follows it: what it holds of files its new version
        // does not name is let go, but not what a version kept for parts names. The same parts
        // read no footer again and open no index again. With that version the reader keeps the
        // one it left.
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &how).await;
        assert_eq!(logs.follow().await.unwrap().map(|(from, _)| from), Some(versions[2]));
        let before = read();
        assert_eq!(in_parts_at(late, rows, 2, &name, between).await.unwrap().0.len(), AT_THREE[1]);
        assert_eq!(in_parts_at(late, counted, 2, &name, between).await.unwrap().0, answered);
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
        assert_eq!(in_parts_at(late, rows, 2, &name, between).await.unwrap().0.len(), AT_THREE[1]);
        assert_eq!(in_parts_at(late, counted, 2, &name, between).await.unwrap().0, answered);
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
        let (name, logs, unpacked) = (asked_at(&engine).await.0, engine.tables()[0].1.clone(), held(&engine));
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
        let asked = asked_at_newest(&dir).await;
        assert_eq!(asked.version, with_pack);
        // One part of one, told that version by a reader that holds the one before it, asks all
        // sixteen files: the pack's tally, or the pack, which are read from the store.
        let read = || logs.packs.work.directories.load(Relaxed) + logs.packs.work.tallies.load(Relaxed);
        let sql = "select count(*) from logs where service_name = 'svc-1'";
        let before = read();
        let counted = in_parts_at(&engine, sql, 1, &name, asked).await.unwrap().0;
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
        assert_eq!(in_parts_at(&engine, sql, 1, &name, asked).await.unwrap().0, counted);
        assert_eq!(read(), before);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_kept_version_is_refused_once_the_reader_holds_a_version_whose_indexes_say_other_things() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-disagrees-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let late = &readers[2];
        let ((name, ats), logs) = (asked_at_each(&readers).await, late.tables()[0].1.clone());
        // A version is kept that says of its indexes what the reader's own does: parts are
        // planned at it.
        let questions = ["select body from logs", "select count(*) from logs", "select count(*) from logs where word_phrase(body, 'call 000012')"];
        for sql in questions {
            in_parts_at(late, sql, 2, &name, ats[1]).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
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
        for told in [ats[1], ats[2]] {
            for sql in questions {
                let refused = in_parts_at(late, sql, 2, &name, told).await.unwrap_err().to_string();
                assert!(refused.contains(REFUSED) && refused.contains("indexes say other things") && refused.contains(&format!("at version {} ", told.version)), "{sql}: {refused}");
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
        let (name, ats) = asked_at_each(&readers).await;
        let (asked_parts, asked_none) = (late.tables()[0].1.clone(), middle.tables()[0].1.clone());
        let share = |at: At| Share::new(0, 2, when(), BTreeMap::from([(name.clone(), at)])).unwrap();
        // One reader has planned a part of the table, at the version it holds, which keeps
        // nothing. The other has answered questions and planned no part.
        asked_parts.part_of(&share(ats[2])).await.unwrap();
        middle.run("select count(*) from logs where word_terms(body, 'answered')").await.unwrap();
        assert!(asked_parts.told_versions().is_empty() && asked_none.told_versions().is_empty());
        // The table takes a commit, and both follow it.
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
        let (newest, asked) = (table.version(), asked_at_newest(&dir).await);
        assert_eq!(asked_parts.follow().await.unwrap(), Some((versions[2], newest)));
        assert_eq!(asked_none.follow().await.unwrap(), Some((versions[1], newest)));
        // The first keeps the version it left, and the second keeps nothing.
        assert_eq!((asked_parts.told_versions(), asked_none.told_versions()), (vec![versions[2]], vec![]));
        // A part told the version left, as a reader asks that has not followed the table yet, is
        // planned with no request, of that version's rows.
        let before = late.reads.snapshot().0;
        asked_parts.part_of(&share(ats[2])).await.unwrap();
        assert_eq!(late.reads.snapshot().0, before);
        assert_eq!(in_parts_at(late, "select count(*) from logs", 2, &name, ats[2]).await.unwrap().0, [AT_THREE[2].to_string()]);
        // It is kept as any version a part was planned at. A minute on, a question that is no
        // part lets go of nothing, and a part planned at the version the reader holds does.
        a_minute_passes().await;
        late.run("select count(*) from logs").await.unwrap();
        assert_eq!(asked_parts.told_versions(), [versions[2]]);
        asked_parts.part_of(&share(asked)).await.unwrap();
        assert!(asked_parts.told_versions().is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_planned_at_another_version_changes_nothing_of_the_readers_own_questions() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-own-{}", std::process::id()));
        let (readers, _table, store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let (name, earliest) = asked_at(&readers[0]).await;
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
            // As a reader that answered from the earliest version before this one.
            logs.left_at(versions[0], an_hour_on());
            assert_eq!(logs.indexes.tails_told(), (4, by_first));
            // One of them plans a part at the earliest version, which has a file the latest has
            // not and lacks two that it has. How its index files are opened is as it was, and
            // what the table says of its own version's index files is all there, with the one
            // file's more.
            logs.part_of(&Share::new(0, 2, when(), BTreeMap::from([(name.clone(), earliest)])).unwrap()).await.unwrap();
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
        let (name, between) = asked_at(&readers[1]).await;
        let share = || Share::new(0, 1, when(), BTreeMap::from([(name.clone(), between)])).unwrap();
        // What one part of one at the version between asks of the store, the version's list
        // apart: the requests and the bytes, with the answer. It opens the index of each of the
        // version's five files.
        let sql = "select count(*) from logs where word_terms(body, 'answered')";
        async fn asks(reader: &Engine, sql: &str, table: &str, at: At) -> (Vec<String>, u64, u64) {
            let before = reader.reads.snapshot();
            let (answer, _) = in_parts_at(reader, sql, 1, table, at).await.unwrap();
            let after = reader.reads.snapshot();
            (answer, after.0 - before.0, after.1 - before.1)
        }
        // By the version's own reader, which was told where the directories of its index files
        // lie when it read the version.
        let own = asks(&readers[1], sql, &name, between).await;
        assert!(own.1 >= 5, "{own:?}");
        // By a reader of the latest version, which lacks one of those files: the same, once it
        // has the version's list.
        let late = &readers[2];
        late.tables()[0].1.part_of(&share()).await.unwrap();
        assert_eq!(asks(late, sql, &name, between).await, own);
        // And by another, which read the version's list, then followed its table to a later
        // version, and only then opens the version's index files.
        let followed = opened(&dir, of_streams(4)).await;
        let logs = followed.tables()[0].1.clone();
        logs.left_at(versions[1], an_hour_on());
        logs.part_of(&share()).await.unwrap();
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
        assert_eq!(logs.follow().await.unwrap().map(|(from, _)| from), Some(versions[2]));
        assert_eq!(asks(&followed, sql, &name, between).await, own);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn what_is_kept_for_a_version_is_forgotten_when_the_version_is_let_go() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-forgets-{}", std::process::id()));
        let (readers, mut table, store) = at_three_versions(&dir).await;
        let late = &readers[2];
        let ((name, earliest), middle, logs) = (asked_at(&readers[0]).await, asked_at(&readers[1]).await.1, late.tables()[0].1.clone());
        // The table gathers its manifests into one, whose files its list names apart; takes a
        // file beside that; and gathers again. Three versions: the first two name one gathered
        // manifest, the third another. The reader holds the version before them all, which names
        // none, and follows its table no further.
        let sources = table.manifests().to_vec();
        let first = table.regather(&sources, 10, &|_| false).await.unwrap().unwrap().version;
        let mut ats = vec![asked_at_newest(&dir).await];
        put_as(&store, &mut table, "f", &records(2_300, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
        let second = table.version();
        ats.push(asked_at_newest(&dir).await);
        let sources = table.manifests().to_vec();
        let third = table.regather(&sources, 10, &|_| false).await.unwrap().unwrap().version;
        ats.push(asked_at_newest(&dir).await);
        assert_eq!(ats.iter().map(|at| at.version).collect::<Vec<u64>>(), [first, second, third]);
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
        let part_at = |at: At| {
            let (logs, share) = (logs.clone(), Share::new(0, 2, when(), BTreeMap::from([(name.clone(), at)])).unwrap());
            async move { logs.part_of(&share).await.map(|_| ()) }
        };
        let held_tails = logs.indexes.tails_told().0;
        // A part told the first: its gathered manifest's files are kept by the process. Its
        // files are the reader's own version's.
        part_at(ats[0]).await.unwrap();
        assert_eq!((kept(), logs.indexes.tails_told().0), (1, held_tails));
        // Half a minute on, a part told the second, which names the same manifest, and has a
        // file more: the indexes are told where that file's directory lies.
        seconds_pass(30).await;
        part_at(ats[1]).await.unwrap();
        assert_eq!((kept(), logs.told_versions(), logs.indexes.tails_told().0), (1, vec![first, second], held_tails + 1));
        // Half a minute more and the first is let go, by its age. The manifest it named is still
        // named by the second, which is kept: it stays.
        seconds_pass(31).await;
        logs.let_go_of_told();
        assert_eq!((kept(), logs.told_versions(), logs.indexes.tails_told().0), (1, vec![second], held_tails + 1));
        // A part told the third: both manifests are kept now.
        part_at(ats[2]).await.unwrap();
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
        part_at(ats[2]).await.unwrap();
        for at in [earliest, middle, ats[0]] {
            seconds_pass(1).await;
            part_at(at).await.unwrap();
        }
        assert_eq!((kept(), logs.told_versions()), (2, vec![earliest.version, middle.version, first, third]));
        seconds_pass(1).await;
        part_at(ats[1]).await.unwrap();
        logs.let_go_of_told();
        assert_eq!((kept(), logs.told_versions()), (1, vec![earliest.version, middle.version, first, second]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_look_for_newer_versions_lets_go_of_the_versions_kept_for_parts() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-looks-{}", std::process::id()));
        let (readers, _table, _store) = at_three_versions(&dir).await;
        let versions: Vec<u64> = readers.iter().map(held).collect();
        let late = &readers[2];
        let ((name, earliest), logs) = (asked_at(&readers[0]).await, late.tables()[0].1.clone());
        in_parts_at(late, "select count(*) from logs", 2, &name, earliest).await.unwrap();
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
            share.told_to(state).unwrap().create_physical_plan(&question).await.unwrap();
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
        // Asked at 15:06:40 on the 15th of June 2025, whenever a part is planned.
        let frame = asked(&engine, "select current_date as day, current_time as at, count(*) as n from logs").await;
        for grain in GRAINS {
            for of in [1usize, 3] {
                let (_, _, plan) = in_parts(&frame, &parts(of, grain), true).await.unwrap().expect("a place to cut");
                assert_eq!(given(&engine, plan).await, [format!("2025-06-15 | 15:06:40 | {ROWS}")], "{of} parts at {grain:?}");
            }
        }
        // That is the date and the time of day as the plan above the cut says them, which is the
        // asked reader's. They are every part's own as well: said in each of a part's rows as its
        // reader gives them below the cut, looked at before any is put with another's. Each part is
        // planned in a session of its own, made later than the last, as another reader's is.
        let sql = "select current_date as day, current_time as at, service_name from logs";
        for grain in GRAINS {
            let mut rows = 0;
            for share in parts(3, grain) {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let (cut, _) = part_of(&engine, sql, &share).await;
                assert_eq!(cut.kind(), Kind::Rows);
                let own = given(&engine, cut.below().clone()).await;
                assert!(!own.is_empty() && own.iter().all(|row| row.starts_with("2025-06-15 | 15:06:40 | svc-")), "part {} at {grain:?}: {:?}", share.part, own.first());
                rows += own.len();
            }
            assert_eq!(rows, ROWS, "at {grain:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // The cut.

    /// A gathering begun with the asked reader's own part put as a reader
    /// hands a part on, and not as it stands in its plan: what is above a
    /// cut takes either.
    fn handed(share: &Arc<Share>, cut: Cut, streams: usize) -> Result<Gathering> {
        let given = cut.given(streams)?;
        let mut gathering = Gathering::of(share, cut);
        gathering.taken[share.part] = Some(given);
        Ok(gathering)
    }

    /// The cuts of the parts `shares`, put together as a reader that asks
    /// puts them ([`Gathering`]), the first being its own. `own` and
    /// `others` say how the asked reader's part and the others' are put: as
    /// they stand in their plans, or, with a count of streams, as a reader
    /// hands a part on in so many ([`Cut::given`]).
    fn gathered(shares: &[Arc<Share>], cuts: Vec<Cut>, own: Option<usize>, others: Option<usize>) -> Result<Gathering> {
        let mut cuts = cuts.into_iter();
        let first = cuts.next().expect("a part");
        let mut gathering = match own {
            Some(streams) => handed(&shares[0], first, streams)?,
            None => Gathering::of(&shares[0], first),
        };
        for (share, cut) in shares[1..].iter().zip(cuts) {
            let rows = match others {
                Some(streams) => cut.given(streams)?,
                None => cut.below().clone(),
            };
            gathering.take(share.part, &share.terms(), cut.reads(), rows)?;
        }
        Ok(gathering)
    }

    /// The plan that answers `frame` in the parts `shares`, and where it
    /// was cut: each part's plan cut, and the parts put together as a
    /// reader that asks puts them ([`Gathering`]), which holds each to the
    /// first's terms and cut. `None` where no part's plan has a place to
    /// cut, and an error where some have one and some none. The first part
    /// is put as it stands in its plan, as a reader that asks has its own;
    /// with `handed_on`, as a reader hands a part on, like the rest.
    async fn in_parts(frame: &DataFrame, shares: &[Arc<Share>], handed_on: bool) -> Result<Option<(Kind, String, Arc<dyn ExecutionPlan>)>> {
        let streams = frame.clone().into_parts().0.config().target_partitions();
        let (mut cuts, mut plans) = (Vec::new(), Vec::new());
        for share in shares {
            let (question, plan) = planned_of(frame, Some(share)).await?;
            cuts.push(cut_of(&question, &plan)?);
            plans.push(plan);
        }
        if cuts.iter().all(Option::is_none) {
            return Ok(None);
        }
        if let (Some(uncut), Some(cut)) = (cuts.iter().position(Option::is_none), cuts.iter().position(Option::is_some)) {
            return Err(DataFusionError::Internal(format!("the parts are not cut alike: of {} parts, part {uncut} has no place to cut:\n{}and part {cut} has one:\n{}", shares.len(), words(&plans[uncut]), words(&plans[cut]))));
        }
        let gathering = gathered(shares, cuts.into_iter().flatten().collect(), handed_on.then_some(streams), Some(streams))?;
        let (kind, reads) = (gathering.kind(), gathering.reads().to_string());
        Ok(Some((kind, reads, gathering.over()?)))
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

    /// A part of `sql` as `engine` plans it of `share`: where its plan is
    /// cut, and what its reader hands on of it.
    async fn part_of(engine: &Engine, sql: &str, share: &Arc<Share>) -> (Cut, Arc<dyn ExecutionPlan>) {
        let (question, plan) = planned(engine, sql, Some(share)).await;
        let cut = cut_of(&question, &plan).unwrap().unwrap_or_else(|| panic!("{sql}: no place to cut"));
        let rows = cut.given(4).unwrap();
        (cut, rows)
    }

    /// A part as it comes to the reader that asked: its number, the terms
    /// it was planned on, the words of its cut, and what it gives there.
    type Came = (usize, String, String, Arc<dyn ExecutionPlan>);

    /// The three parts of `sql` at `grain`, as the reader of part `own`
    /// has them when it has asked: its own part's gathering, and the two
    /// others as they come.
    async fn begun(engine: &Engine, sql: &str, grain: (u64, u64), own: usize) -> (Gathering, Vec<Came>) {
        let (mut mine, mut others) = (None, Vec::new());
        for share in parts(3, grain) {
            let (cut, rows) = part_of(engine, sql, &share).await;
            match share.part == own {
                true => mine = Some(Gathering::of(&share, cut)),
                false => others.push((share.part, share.terms(), cut.reads().to_string(), rows)),
            }
        }
        (mine.expect("the reader's own part"), others)
    }

    /// A question cut at each of the four places, and another cut at the
    /// same place that is not the same question.
    pub(crate) const GATHERED: [(Kind, &str, &str); 4] = [
        (Kind::Rows, "select timestamp_ns, severity_text from logs", "select timestamp_ns, body from logs"),
        (
            Kind::States,
            "select service_name, sum(length(body)) as letters, max(timestamp_ns) as last from logs group by service_name",
            "select service_name, sum(length(body)) as letters, min(timestamp_ns) as last from logs group by service_name",
        ),
        (
            Kind::Sorted,
            "select body, length(body) as letters from logs where service_name = 'svc-1' order by body desc limit 20",
            "select body, length(body) as letters from logs where service_name = 'svc-1' order by body desc limit 21",
        ),
        (
            Kind::Counts,
            "select date_trunc('minute', timestamp) as minute, count(*) as cnt from logs group by minute order by minute",
            "select service_name, count(*) as cnt from logs group by service_name order by cnt desc, service_name limit 20",
        ),
    ];

    #[tokio::test]
    async fn the_parts_of_a_question_are_put_together_when_each_has_come_once() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-gathered-{}", std::process::id()));
        let engine = reader(&dir).await;
        for (kind, sql, _) in GATHERED {
            let whole = sorted(given(&engine, planned(&engine, sql, None).await.1).await);
            assert!(!whole.is_empty(), "{sql}");
            for grain in GRAINS {
                for own in 0..3 {
                    // Whichever part is the asked reader's own, and in whichever order the others come.
                    for backwards in [false, true] {
                        let (mut gathering, mut others) = begun(&engine, sql, grain, own).await;
                        assert_eq!(gathering.kind(), kind, "{sql}");
                        if backwards {
                            others.reverse();
                        }
                        for (part, terms, reads, rows) in others {
                            assert_eq!(reads, gathering.reads(), "{sql}");
                            gathering.take(part, &terms, &reads, rows).unwrap_or_else(|err| panic!("{sql}: {err}"));
                        }
                        assert_eq!(sorted(given(&engine, gathering.over().unwrap()).await), whole, "{sql}: asked of the reader of part {own} at {grain:?}");
                    }
                }
                // There is no plan of the answer before every part has come, and what is said names
                // the parts that have not.
                let (gathering, _) = begun(&engine, sql, grain, 1).await;
                let early = gathering.over().map(|_| ()).unwrap_err().to_string();
                assert!(early.contains("before every part had come") && early.contains("of 3, parts 0, 2 "), "{sql}: {early}");
                let (mut gathering, mut others) = begun(&engine, sql, grain, 0).await;
                let (part, terms, reads, rows) = others.remove(1);
                gathering.take(part, &terms, &reads, rows).unwrap();
                let early = gathering.over().map(|_| ()).unwrap_err().to_string();
                assert!(early.contains("before every part had come") && early.contains("of 3, part 1 "), "{sql}: {early}");
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_that_came_before_or_that_is_none_of_the_questions_parts_is_refused() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-came-twice-{}", std::process::id()));
        let engine = reader(&dir).await;
        for (kind, sql, _) in GATHERED {
            let whole = sorted(given(&engine, planned(&engine, sql, None).await.1).await);
            for grain in GRAINS {
                let (mut gathering, others) = begun(&engine, sql, grain, 0).await;
                let [first, second] = others.as_slice() else { panic!("two other parts") };
                let take = |gathering: &mut Gathering, part: usize, came: &Came| gathering.take(part, &came.1, &came.2, came.3.clone()).map_err(|err| err.to_string());
                assert_eq!((first.0, second.0), (1, 2));
                assert!(take(&mut gathering, 1, first).is_ok());
                // A part's number is not among its terms, which are every part's: nothing but the
                // count kept here tells a second answer to part 1 from the answer to part 2. Came
                // again, from whoever answered it, it is refused: so is the asked reader's own number.
                for (part, again) in [(1, first), (1, second), (0, first), (0, second)] {
                    let refused = take(&mut gathering, part, again).unwrap_err();
                    assert!(refused.contains(REFUSED) && refused.contains(&format!("part {part} of 3 came twice")), "{sql}: {refused}");
                }
                // A number beyond the parts is none of them.
                for part in [3, 4, usize::MAX] {
                    let refused = take(&mut gathering, part, second).unwrap_err();
                    assert!(refused.contains(REFUSED) && refused.contains(&format!("there is no part {part} of 3")), "{sql}: {refused}");
                }
                // Nothing was kept of what was refused: the part still to come is taken, and the
                // answer is the whole plan's.
                assert!(take(&mut gathering, 2, second).is_ok());
                assert_eq!(sorted(given(&engine, gathering.over().unwrap()).await), whole, "{sql} at {grain:?}");
            }
            // What the count shuts: part 1 put where part 2 belongs answers otherwise than the whole
            // plan, with nothing to say so. Shown of rows, where every part has some of its own.
            if kind == Kind::Rows {
                let mut cuts = Vec::new();
                for share in parts(3, GRAINS[0]) {
                    cuts.push(part_of(&engine, sql, &share).await);
                }
                let twice = UnionExec::try_new(vec![cuts[0].1.clone(), cuts[1].1.clone(), cuts[1].1.clone()]).unwrap();
                let wrong = sorted(given(&engine, cuts.remove(0).0.over(twice).unwrap()).await);
                assert!(wrong != whole && wrong.len() != whole.len(), "{sql}: {} rows and {}", wrong.len(), whole.len());
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_on_other_terms_cut_elsewhere_or_of_other_columns_is_refused_where_parts_are_put_together() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-unlike-{}", std::process::id()));
        let engine = reader(&dir).await;
        for (at, (_, sql, another)) in GATHERED.into_iter().enumerate() {
            let whole = sorted(given(&engine, planned(&engine, sql, None).await.1).await);
            for (grain, other_grain) in [(GRAINS[0], GRAINS[1]), (GRAINS[1], GRAINS[0])] {
                let (mut gathering, others) = begun(&engine, sql, grain, 0).await;
                let [first, second] = others.as_slice() else { panic!("two other parts") };
                // Part 1 of the same words, planned on other terms: asked an instant later, dealt among
                // four, dealt at another grain.
                let unlike = [
                    Share::with_grain(1, 3, when() + Duration::from_nanos(1), BTreeMap::new(), grain.0, grain.1).unwrap(),
                    Share::with_grain(1, 4, when(), BTreeMap::new(), grain.0, grain.1).unwrap(),
                    Share::with_grain(1, 3, when(), BTreeMap::new(), other_grain.0, other_grain.1).unwrap(),
                ];
                for share in unlike {
                    let (cut, rows) = part_of(&engine, sql, &share).await;
                    assert_eq!(cut.reads(), gathering.reads(), "{sql}");
                    let refused = gathering.take(1, &share.terms(), cut.reads(), rows).unwrap_err().to_string();
                    assert!(refused.contains(REFUSED) && refused.contains("planned on other terms") && refused.contains(&share.terms()) && refused.contains(&first.1), "{sql}: {refused}");
                }
                // Part 1 of another question, on the same terms: its plan is cut at the same kind of
                // place, and the words of its cut are others.
                let share = Share::with_grain(1, 3, when(), BTreeMap::new(), grain.0, grain.1).unwrap();
                let (cut, rows) = part_of(&engine, another, &share).await;
                assert_eq!((cut.kind(), share.terms()), (gathering.kind(), first.1.clone()), "{another}");
                let refused = gathering.take(1, &share.terms(), cut.reads(), rows).unwrap_err().to_string();
                assert!(refused.contains(REFUSED) && refused.contains("not cut alike") && refused.contains(cut.reads()) && refused.contains(&first.2), "{sql}: {refused}");
                // A part that says this question's cut and gives the columns of another's.
                let (_, of_another, _) = GATHERED[(at + 1) % GATHERED.len()];
                let share = Share::with_grain(1, 3, when(), BTreeMap::new(), grain.0, grain.1).unwrap();
                let (_, rows) = part_of(&engine, of_another, &share).await;
                let refused = gathering.take(1, &first.1, &first.2, rows).unwrap_err().to_string();
                assert!(refused.contains(REFUSED) && refused.contains("part 1 gives other columns than its cut says"), "{sql}: {refused}");
                // Nothing was kept of any of them: the question's own parts are taken, and answer.
                for (part, terms, reads, rows) in [first, second] {
                    gathering.take(*part, terms, reads, rows.clone()).unwrap_or_else(|err| panic!("{sql}: {err}"));
                }
                assert_eq!(sorted(given(&engine, gathering.over().unwrap()).await), whole, "{sql} at {grain:?}");
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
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
    pub(crate) fn at(row: usize) -> String {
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
        let few = format!("timestamp_ns >= {} and timestamp_ns < {}", time(900), time(1_950));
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
            // Of a time that begins and ends inside files and reaches into few: of three parts one reads a single row group that
            // the time cuts. Its plan has the same columns at the sort as the others' all the same, by the table's names and not
            // by those the question gives them; or, where given rows are joined, in another order.
            same(&format!("select body, service_name from logs where {few} order by body limit 7"), Kind::Sorted),
            same(&format!("select body as message, service_name as service from logs where {few} order by message limit 7"), Kind::Sorted),
            same(&format!("select service_name as body, body as service_name from logs where {few} order by service_name limit 7"), Kind::Sorted),
            same(&format!("select l.body, v.n, l.service_name from logs as l cross join (values (2), (1)) as v(n) where {few} order by l.body, v.n desc limit 7"), Kind::Sorted),
            same(&format!("select body from logs where {few} order by service_name, body limit 7"), Kind::Sorted),
            same(&format!("select severity_text, body, service_name from logs where {few} order by severity_number, timestamp_ns desc limit 7"), Kind::Sorted),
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
    pub(crate) fn uncut() -> Vec<(String, &'static str)> {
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
            for (share, alike) in shares.iter().zip(parts(of, GRAINS[0])) {
                // The part's rows, as its own scan of the table gives them: every file is one part's whole.
                // A share is told to one session, so the scan has one alike.
                let (_, own) = planned(&engine, "select timestamp_ns from logs", Some(&alike)).await;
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

    /// The sort a plan is cut at, as it was planned: the first there is
    /// under what the cut puts over it.
    fn sort_of(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        match plan.is::<SortExec>() {
            true => plan.clone(),
            false => sort_of(plan.children()[0]),
        }
    }

    /// Two plans of one sorted question may have the same columns at the
    /// sort in two orders, as those of a table joined to given rows do here.
    /// What a part gives there is in the order of the columns' names, and so
    /// is what is said of it. Of the table alone they have them in one, by
    /// the table's names, also where all that a part reads is one row group
    /// that the time cuts and the question names them otherwise.
    #[tokio::test]
    async fn the_parts_of_a_sort_have_their_columns_in_one_order_however_each_is_planned() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-orders-{}", std::process::id()));
        let engine = reader(&dir).await;
        let names = |plan: &Arc<dyn ExecutionPlan>| -> Vec<String> { plan.schema().fields().iter().map(|field| field.name().clone()).collect() };
        let few = |of: &str| format!("{of}timestamp_ns >= {} and {of}timestamp_ns < {}", time(900), time(1_950));
        let given = "(values ('svc-0', 'zero', 3), ('svc-1', 'one', 2), ('svc-2', 'two', 1))";
        for (sql, orders, at_the_cut) in [
            (format!("select * from logs as l join {given} as v(k, word, n) on l.service_name = v.k where {} order by l.body limit 7", few("l.")), 2, ""),
            (format!("select l.body, v.n, l.service_name from logs as l cross join (values (2), (1)) as v(n) where {} order by l.body, v.n desc limit 7", few("l.")), 2, ""),
            (format!("select body, service_name from logs where {} order by body limit 7", few("")), 1, "body Utf8, service_name Utf8"),
            (format!("select body as message, service_name as service from logs where {} order by message limit 7", few("")), 1, "body Utf8, service_name Utf8"),
            (format!("select severity_text, body, service_name from logs where {} order by body limit 7", few("")), 1, "body Utf8, service_name Utf8, severity_text Utf8"),
        ] {
            let (mut planned, mut given, mut reads) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
            for share in parts(3, GRAINS[0]) {
                let (cut, rows) = part_of(&engine, &sql, &share).await;
                planned.insert(names(&sort_of(cut.below())));
                given.insert(names(&rows));
                reads.insert(cut.reads().to_string());
            }
            assert_eq!((planned.len(), given.len(), reads.len()), (orders, 1, 1), "{sql}: {planned:?} {given:?} {reads:?}");
            assert!(reads.first().unwrap().ends_with(at_the_cut), "{sql}: {reads:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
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

    /// The scans of a table's row groups under `plan`: the streams each
    /// reads in, and its row groups in the order the streams take them.
    fn scans_under(plan: &Arc<dyn ExecutionPlan>) -> (Vec<usize>, Vec<String>) {
        let (mut streams, mut row_groups) = (Vec::new(), Vec::new());
        plan.apply(|node| {
            if let Some((config, _)) = node.downcast_ref::<DataSourceExec>().filter(|_| scan_of_ours(node)).and_then(crate::named::parquet) {
                streams.push(config.file_groups.len());
                row_groups.extend(config.file_groups.iter().flat_map(FileGroup::iter).map(|file| format!("{} {:?}", file.object_meta.location, file.extension::<ParquetAccessPlan>())));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        (streams, row_groups)
    }

    #[tokio::test]
    async fn the_parts_of_a_sort_that_keeps_a_few_rows_read_by_a_share_of_the_streams_each() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-begun-{}", std::process::id()));
        made(&dir).await;
        // A reader whose scans are of four streams, asked in one part to seven: every file of the tests' table
        // has four row groups or more. And one whose scans are of six, asked in two parts: three streams a
        // part, among which the row groups of one part at the least do not go evenly, the table having 28.
        let mut uneven = 0;
        for (wide, parts) in [(4usize, &[1usize, 2, 3, 4, 7][..]), (6, &[2][..])] {
            let engine = opened(&dir, Options { scan_partitions: wide, ..of_streams(4) }).await;
            let scan_reads = || engine.tables()[0].1.footers.scan_reads.load(Relaxed);
            // Each with whether its parts have a share of the streams, and whether its sort refuses row groups:
            // the one by time does, by the times a table's scan is given beside each row group.
            for (sql, shared, refuses) in [
                ("select body from logs order by body desc limit 5", true, false),
                ("select timestamp_ns, body from logs where length(body) > 0 order by timestamp_ns desc limit 5", true, true),
                // A sort that keeps every row, and an aggregate's first step, begin no row group for nothing.
                ("select body from logs order by body desc", false, false),
                ("select service_name, max(length(body)) as longest from logs group by service_name", false, false),
            ] {
                let frame = asked(&engine, sql).await;
                let (state, question) = frame.clone().into_parts();
                let whole = state.create_physical_plan(&question).await.unwrap();
                assert_eq!(scans_under(&whole).0, [wide], "{sql}:\n{}", words(&whole));
                let answer = given(&engine, whole).await;
                for &of in parts {
                    let share = if shared { (wide / of).max(1) } else { wide };
                    let (mut shares, mut cuts, mut begun, mut theirs) = (Vec::new(), Vec::new(), 0, 0);
                    for part in 0..of {
                        // The part as its plan is cut, and as it is run.
                        let (_, plan) = planned_of(&frame, Some(&Share::new(part, of, when(), BTreeMap::new()).unwrap())).await.unwrap();
                        let planned = cut_of(&question, &plan).unwrap().unwrap_or_else(|| panic!("{sql}: no place to cut"));
                        let run = super::made(part, of, when(), BTreeMap::new(), frame.clone().into_parts().0, &question).await.unwrap().unwrap_or_else(|| panic!("{sql}: no place to cut"));
                        let ((streams_planned, row_groups_planned), (streams, row_groups)) = (scans_under(planned.below()), scans_under(run.cut.below()));
                        assert!(streams_planned.iter().all(|streams| *streams == wide), "{sql}: part {part} of {of} was planned with {streams_planned:?} streams");
                        assert!(streams.iter().all(|streams| *streams == share), "{sql}: part {part} of {of} is run with {streams:?} streams and its share is {share}");
                        assert_eq!(row_groups, row_groups_planned, "{sql}: part {part} of {of} reads other row groups, or in another order, than it was planned to");
                        // Where its streams are fewer than it was planned with, and its row groups more than they take evenly.
                        uneven += usize::from(streams.first().zip(streams_planned.first()).is_some_and(|(run_with, planned_with)| run_with < planned_with && row_groups.len() % run_with != 0));
                        assert_eq!(run.cut.reads(), planned.reads(), "{sql}: part {part} of {of}");
                        begun += streams.iter().sum::<usize>();
                        theirs += row_groups.len();
                        shares.push(run.share);
                        cuts.push(run.cut);
                    }
                    if shared {
                        assert!(begun <= wide.max(of), "{sql}: the {of} parts begin {begun} row groups between them and one reader {wide}");
                        // The parts put together answer as one reader, and the sort's word still reaches the scan
                        // it is over: the parts do not read every row group they have.
                        let before = scan_reads();
                        let together = gathered(&shares, cuts, None, Some(4)).unwrap().over().unwrap();
                        assert_eq!(given(&engine, together).await, answer, "{sql} in {of} parts");
                        let read = (scan_reads() - before) as usize;
                        assert!(!refuses || of > 2 || read < theirs, "{sql}: the {of} parts read {read} times for their {theirs} row groups");
                    }
                }
            }
        }
        // A part's row groups were more than its share of the streams takes evenly: its first streams have
        // one more each, and none is left out.
        assert!(uneven > 0, "no part's row groups were uneven among its share of the streams");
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
        let (shares, mut cuts) = (parts(3, GRAINS[0]), Vec::new());
        for share in &shares {
            let plan = two_steps(planned_of(&frame, Some(share)).await.unwrap().1);
            let said = words(&plan);
            assert!(said.contains("mode=Final,") && said.contains("mode=Partial,") && !said.contains("Repartition") && !said.contains("Coalesce"), "{said}");
            cuts.push(cut_of(&question, &plan).unwrap().expect("a place to cut"));
        }
        // Each part as it stands, in a stream of its own: three streams under a step that reads one.
        assert!(cuts.iter().all(|cut| cut.below().output_partitioning().partition_count() == 1));
        let plan = gathered(&shares, cuts, None, None).unwrap().over().unwrap();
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
            let scan = FileScanConfigBuilder::new(ObjectStoreUrl::parse("siglake://made-up").unwrap(), Arc::new(datafusion::datasource::physical_plan::ParquetSource::new(schema.clone())));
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

    /// The counts that wait for the last part are the question's to hold.
    #[tokio::test]
    async fn the_counts_of_parts_are_added_up_within_what_the_question_may_hold() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("service", DataType::Utf8, true), Field::new(crate::counts::ROWS, DataType::Int64, false)]));
        // Of three parts, each of a thousand services, half of which the next one has as well.
        let part = |first: i64| {
            let services = StringArray::from_iter_values((first..first + 1_000).map(|n| format!("a service of a long name, the number {n}")));
            vec![RecordBatch::try_new(schema.clone(), vec![Arc::new(services) as ArrayRef, Arc::new(Int64Array::from(vec![1; 1_000]))]).unwrap()]
        };
        let parts: Vec<_> = [0, 500, 1_000].map(part).into();
        let held: usize = parts.iter().flatten().map(get_record_batch_memory_size).sum();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(SummedExec::new(datafusion::datasource::memory::MemorySourceConfig::try_new_exec(&parts, schema.clone(), None).unwrap()));
        // Room for all of it as often as it is held, for the parts and nothing made of them, and for none.
        for (room, fits) in [(3 * held, true), (held, false), (1, false)] {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(room));
            let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new().with_memory_pool(pool.clone()).build_arc().unwrap();
            let counts = datafusion::physical_plan::collect(plan.clone(), Arc::new(TaskContext::default().with_runtime(runtime))).await;
            match counts {
                Ok(counts) => assert!(fits && counts[0].num_rows() == 2_000, "{room}"),
                Err(why) => assert!(!fits && matches!(why.find_root(), DataFusionError::ResourcesExhausted(_)), "{room}: {why}"),
            }
            assert_eq!(pool.reserved(), 0, "{room}");
        }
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
        let share = &parts(1, GRAINS[1])[0];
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
                let (shares, mut cuts) = (parts(3, GRAINS[1]), Vec::new());
                for share in &shares {
                    let plan = dealt_by_group(&planned_of(&frame, Some(share)).await.unwrap().1, one_step);
                    if !one_step {
                        // The first step's streams each hold all of a group, and the last counts on it.
                        assert!(matches!(first_step(&plan).expect("a first step").output_partitioning(), Partitioning::Hash(_, 4)), "{}", words(&plan));
                    }
                    let cut = cut_of(&question, &plan).unwrap().unwrap_or_else(|| panic!("no place to cut:\n{}", words(&plan)));
                    assert_eq!(cut.kind(), Kind::States);
                    cuts.push(cut);
                }
                let plan = gathered(&shares, cuts, handed.then_some(4), handed.then_some(4)).unwrap().over().unwrap();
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
            // Each reader asked in its turn. The reader asked has its own part as it stands in its
            // plan, under its own last steps, to be run once as any plan is; the other's part comes
            // as its reader handed it on, with the words it came with.
            for asked_of in [0, 1] {
                // Part 0 by the reader of many streams, whose aggregate is in two steps; part 1 by the
                // reader of one, as a machine of one processor is, whose aggregate is one step.
                let shares = parts(2, grain);
                let (question, of_many) = planned(&many, sql, Some(&shares[0])).await;
                let (_, of_one) = planned(&one, sql, Some(&shares[1])).await;
                assert!(words(&of_many).contains("mode=Partial") && words(&of_one).contains("mode=Single"), "{}\n{}", words(&of_many), words(&of_one));
                let (first, second) = (cut_of(&question, &of_many).unwrap().expect("a place to cut"), cut_of(&question, &of_one).unwrap().expect("a place to cut"));
                let (terms, reads) = ([shares[0].terms(), shares[1].terms()], [first.reads().to_string(), second.reads().to_string()]);
                let answer = if asked_of == 0 {
                    let came = crossed(&one, second.given(1).unwrap()).await;
                    let mut gathering = Gathering::of(&shares[0], first);
                    gathering.take(1, &terms[1], &reads[1], came).unwrap();
                    given(&many, gathering.over().unwrap()).await
                } else {
                    let came = crossed(&many, first.given(4).unwrap()).await;
                    let mut gathering = Gathering::of(&shares[1], second);
                    gathering.take(0, &terms[0], &reads[0], came).unwrap();
                    given(&one, gathering.over().unwrap()).await
                };
                assert_eq!(sorted(answer), whole, "asked of the reader of {}, at {grain:?}", ["many streams", "one stream"][asked_of]);
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A table `name` of `shape` under `dir`, a file to each of `files`,
    /// indexed as `set` says, with a pack gathered from every one of them;
    /// and a reader of it. Each file is one row group: a pack is gathered
    /// from indexes of one.
    async fn packed(dir: &std::path::Path, name: &str, shape: Shape, files: &[RecordBatch], set: &str) -> Engine {
        let _ = std::fs::remove_dir_all(dir);
        let index: IndexSet = set.parse().unwrap();
        let (location, store, mut table) = made_as(dir, name, TableOptions { shape, positions: true, fields: true, minutes: true, index: Some(index), ..TableOptions::default() }).await;
        // Logs as the tests make them have long attributes, and their files a copy without them
        // as the other tests' tables do; spans as their generator makes them have none.
        let copies = shape == Shape::Otel;
        for (file, rows) in files.iter().enumerate() {
            put_with(&store, &mut table, &format!("f{file:02}"), rows, shape, copies, &ParquetOptions::default(), set).await;
        }
        let gather = siglake::pack::PackArgs {
            table: location.parse().unwrap(),
            region: "us-west-2".into(),
            shape,
            partition: Default::default(),
            min_rows: 0,
            min_files: siglake::pack::FILES_LEAST,
            fetches: 8,
            tally_terms: siglake::pack::TALLY_TERMS,
            tally_bytes: siglake::pack::TALLY_BYTES,
            remove: false,
        };
        let packed = siglake::pack::pack_table(store.clone(), &gather).await.unwrap();
        assert!(packed["pack"].is_string() && packed["files"] == files.len(), "{packed}");
        let traces_tables = if shape == Shape::Traces { vec![name.to_string()] } else { Vec::new() };
        let engine = Engine::with_catalog(&[(name.to_string(), location)], &Options { traces_tables, ..of_streams(4) }, None).unwrap();
        engine.run(&format!("select count(*) from {name}")).await.unwrap();
        engine
    }

    /// What a table's term packs have been asked: questions put to them
    /// for their terms' rows, and counts put to their tallies, whether they
    /// answered or passed them to the files; and of each, those answered.
    fn of_packs(engine: &Engine) -> [u64; 4] {
        let logs = engine.tables()[0].1.clone();
        let work = &logs.packs.work;
        let (answered, tallied) = (work.answered.load(Relaxed), work.tallied.load(Relaxed));
        [answered + work.passed.load(Relaxed), tallied + work.tally_passed.load(Relaxed), answered, tallied]
    }

    /// Which of [`of_packs`] have grown since `before`.
    fn asked_since(engine: &Engine, before: [u64; 4]) -> [bool; 4] {
        let now = of_packs(engine);
        [0, 1, 2, 3].map(|at| now[at] > before[at])
    }

    #[tokio::test]
    async fn a_part_asks_the_tallies_where_the_whole_question_would_and_the_term_packs_by_its_own_files() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-packs-{}", std::process::id()));
        let files: Vec<RecordBatch> = (0..16).map(|file| records(file * 150, 150, "prompt")).collect();
        let engine = packed(&dir, "logs", Shape::Otel, &files, "time-buckets,group-counts,seg3,positions,fields,minutes").await;
        // The files a question has asked: a part's own, where it is dealt files as wholes.
        let of_files = || engine.tables()[0].1.work.files_asked.load(Relaxed);
        let mut seen = Vec::new();
        for sql in [
            "select count(*) from logs where word_terms(body, 'answered')",
            "select count(*) from logs where service_name = 'svc-1'",
            "select severity_text, count(*) as n from logs where word_terms(body, 'answered') group by severity_text",
            "select body from logs where word_terms(body, 'answered')",
            "select timestamp_ns, body from logs where service_name = 'svc-1' and word_terms(body, 'answered')",
        ] {
            // One reader asks all sixteen files, which is a fourth of the table and more: the packs,
            // or their tallies.
            let before = of_packs(&engine);
            let whole = sorted(given(&engine, planned(&engine, sql, None).await.1).await);
            let alone = asked_since(&engine, before);
            assert!((alone[0] || alone[1]) && !whole.is_empty(), "{sql}: the whole question asked neither the packs nor their tallies");
            seen.push((sql, alone));
            let frame = asked(&engine, sql).await;
            for of in [2usize, 4, 7, 32] {
                for share in parts(of, GRAINS[0]) {
                    let before = (of_packs(&engine), of_files());
                    let (_, plan) = planned_of(&frame, Some(&share)).await.unwrap();
                    given(&engine, plan).await;
                    let packs = asked_since(&engine, before.0);
                    let said = format!("{sql}: part {} of {of}", share.part);
                    match (of, of_files() > before.1) {
                        // A part of two asks eight files, the fewest a pack is asked for and half
                        // the table: the packs and their tallies, as the whole question does.
                        (2, _) => assert_eq!(packs, alone, "{said}"),
                        // A part of four asks four files, and a part of seven two or three, which
                        // are too few for the packs. Their tallies it asks where the whole
                        // question does, which counts all sixteen, and is answered where that is.
                        (4 | 7, _) | (_, true) => assert_eq!(packs, [false, alone[1], false, alone[3]], "{said}"),
                        // And a part with no file of its own asks nothing.
                        (_, false) => assert_eq!(packs, [false; 4], "{said}"),
                    }
                }
                let (_, _, plan) = in_parts(&frame, &parts(of, GRAINS[0]), false).await.unwrap().expect("a place to cut");
                assert_eq!(sorted(given(&engine, plan).await), whole, "{sql}: {of} parts");
            }
            // A count is dealt by files as wholes whatever a scan is dealt by. Where a scan's
            // parts each reach every file, for the row groups dealt among them, a part of a count
            // still asks the tallies only for a file of its own: one with none asks nothing.
            if alone[1] {
                let mut with_none = 0;
                for share in parts(32, GRAINS[1]) {
                    let before = (of_packs(&engine), of_files());
                    let (_, plan) = planned_of(&frame, Some(&share)).await.unwrap();
                    given(&engine, plan).await;
                    let own = of_files() > before.1;
                    assert_eq!(asked_since(&engine, before.0), if own { [false, true, false, alone[3]] } else { [false; 4] }, "{sql}: part {} of 32, every file reached", share.part);
                    with_none += usize::from(!own);
                }
                assert_eq!(with_none, 16, "{sql}");
            }
        }
        // Both were met: a question put to the packs for its terms' rows, and a count their tallies
        // gave. (Of files this small a pack holds the values of columns and no word, so a word put
        // to it is passed on to the files: whether it answers is the pack's, and the same for a part.)
        assert!(seen.iter().any(|(_, alone)| alone[0]) && seen.iter().any(|(_, alone)| alone[3]), "{seen:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_of_a_count_that_few_files_answer_leaves_the_tallies_as_the_whole_question_does() {
        // Sixteen files of spans, which list their rows by trace. One trace of the fourteenth file,
        // with a span that calls another service: no other file has a span of it.
        let dir = std::env::temp_dir().join(format!("siglake-shared-packs-keyed-{}", std::process::id()));
        let files: Vec<RecordBatch> = (0..16).map(|file| siglake::spangen::generated(300, 40 + file)).collect();
        let said = |file: &RecordBatch, column: &str| -> Vec<String> {
            let values = file.column_by_name(column).unwrap_or_else(|| panic!("no column {column}"));
            let said = ArrayFormatter::try_new(values.as_ref(), &FormatOptions::default()).unwrap();
            (0..file.num_rows()).map(|row| said.value(row).to_string()).collect()
        };
        let (traces, names) = (said(&files[13], "trace_id"), said(&files[13], "span_name"));
        let trace = traces[names.iter().position(|name| name == "POST").expect("a span that calls")].clone();
        let calls = traces.iter().zip(&names).filter(|(of, name)| **of == trace && *name == "POST").count();
        assert_eq!((0..16).filter(|file| said(&files[*file], "trace_id").contains(&trace)).collect::<Vec<_>>(), [13]);
        let engine = packed(&dir, "spans", Shape::Traces, &files, "time-buckets,group-counts,seg3,positions,fields,minutes,keys").await;
        // The spans of the trace that call, and how many they are.
        for (sql, answer) in [
            (format!("select count(*) from spans where trace_id = X'{trace}' and word_terms(span_name, 'POST')"), vec![calls.to_string()]),
            (format!("select span_name from spans where trace_id = X'{trace}' and word_terms(span_name, 'POST')"), vec!["POST".to_string(); calls]),
        ] {
            // The whole question asks that one file itself, and neither the packs nor their tallies.
            let before = of_packs(&engine);
            let whole = given(&engine, planned(&engine, &sql, None).await.1).await;
            assert_eq!(whole, answer, "{sql}");
            assert_eq!(asked_since(&engine, before), [false; 4], "{sql}");
            // Nor does any part of four: rows chosen by a key are not counted from the tallies,
            // by a part or by the whole question, and of a part's own files the keys leave one
            // or none, as they leave one of all, which is too few for the packs.
            let frame = asked(&engine, &sql).await;
            for share in parts(4, GRAINS[0]) {
                let before = of_packs(&engine);
                let (_, plan) = planned_of(&frame, Some(&share)).await.unwrap();
                given(&engine, plan).await;
                assert_eq!(asked_since(&engine, before), [false; 4], "{sql}: part {} of 4", share.part);
            }
            let (_, _, plan) = in_parts(&frame, &parts(4, GRAINS[0]), false).await.unwrap().expect("a place to cut");
            assert_eq!(given(&engine, plan).await, whole, "{sql}");
        }
        // Without the trace, the same count is asked of the tallies, by the whole question and by a
        // part of four; and the word's rows of the packs by the whole question, and by a part of
        // two, whose own files are enough for them.
        let sql = "select count(*) from spans where word_terms(span_name, 'POST')";
        let before = of_packs(&engine);
        given(&engine, planned(&engine, sql, None).await.1).await;
        let alone = asked_since(&engine, before);
        assert!(alone[1], "{alone:?}");
        let before = of_packs(&engine);
        given(&engine, planned(&engine, sql, Some(&parts(4, GRAINS[0])[2])).await.1).await;
        assert_eq!(asked_since(&engine, before), [false, true, false, alone[3]]);
        let sql = "select span_name from spans where word_terms(span_name, 'POST')";
        let before = of_packs(&engine);
        given(&engine, planned(&engine, sql, None).await.1).await;
        let alone = asked_since(&engine, before);
        assert!(alone[0], "{alone:?}");
        for (of, asks) in [(2, alone), (4, [false; 4])] {
            let before = of_packs(&engine);
            given(&engine, planned(&engine, sql, Some(&parts(of, GRAINS[0])[1])).await.1).await;
            assert_eq!(asked_since(&engine, before), asks, "a part of {of}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_asks_the_term_packs_and_the_tallies_of_the_version_it_is_told() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-packs-told-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        // Sixteen files, each one row group; a reader of the table as it is before it has a pack;
        // the pack, which is a version of the table; and a reader of that.
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions { positions: true, fields: true, minutes: true, index: Some(set.parse().unwrap()), ..TableOptions::default() }).await;
        for file in 0..16 {
            put_with(&store, &mut table, &format!("f{file:02}"), &records(file * 150, 150, "prompt"), Shape::Otel, true, &ParquetOptions::default(), set).await;
        }
        let without = opened(&dir, of_streams(4)).await;
        let gather = siglake::pack::PackArgs {
            table: location.parse().unwrap(),
            region: "us-west-2".into(),
            shape: Shape::Otel,
            partition: Default::default(),
            min_rows: 0,
            min_files: siglake::pack::FILES_LEAST,
            fetches: 8,
            tally_terms: siglake::pack::TALLY_TERMS,
            tally_bytes: siglake::pack::TALLY_BYTES,
            remove: false,
        };
        let packed = siglake::pack::pack_table(store.clone(), &gather).await.unwrap();
        assert!(packed["pack"].is_string() && packed["files"] == 16, "{packed}");
        let with = opened(&dir, of_streams(4)).await;
        let ((name, unpacked), packed) = (asked_at(&without).await, asked_at(&with).await.1);
        assert!(packed.version > unpacked.version);
        // The reader of the later version as one that answered from the earlier before it.
        with.tables()[0].1.left_at(unpacked.version, an_hour_on());
        let mut seen = Vec::new();
        for sql in [
            "select count(*) from logs where service_name = 'svc-1'",
            "select severity_text, count(*) as n from logs where word_terms(body, 'answered') group by severity_text",
            "select body from logs where word_terms(body, 'answered')",
        ] {
            // What the whole question asks of the packs, by the reader of each version: the one
            // whose version has a pack asks it or its tally, and the other has none to ask.
            let before = (of_packs(&with), of_packs(&without));
            let whole = sorted(given(&with, planned(&with, sql, None).await.1).await);
            assert_eq!(sorted(given(&without, planned(&without, sql, None).await.1).await), whole, "{sql}");
            let alone = asked_since(&with, before.0);
            assert!((alone[0] || alone[1]) && asked_since(&without, before.1) == [false; 4], "{sql}: {alone:?}");
            seen.push(alone);
            // The reader whose version has no pack, told the version that has: one part of one
            // asks what the whole question does there, and four parts ask its tallies.
            let before = of_packs(&without);
            assert_eq!(in_parts_at(&without, sql, 1, &name, packed).await.unwrap().0, whole, "{sql}");
            assert_eq!(asked_since(&without, before), alone, "{sql}: told the version that has a pack");
            let before = of_packs(&without);
            assert_eq!(in_parts_at(&without, sql, 4, &name, packed).await.unwrap().0, whole, "{sql}");
            assert_eq!(asked_since(&without, before), [false, alone[1], false, alone[3]], "{sql}: four parts told the version that has a pack");
            // And the reader whose version has the pack, told the version before it: its parts
            // ask no pack and no tally, the version they are of having none.
            for of in [1, 4] {
                let before = of_packs(&with);
                assert_eq!(in_parts_at(&with, sql, of, &name, unpacked).await.unwrap().0, whole, "{sql}");
                assert_eq!(asked_since(&with, before), [false; 4], "{sql}: {of} told the version that has no pack");
            }
        }
        assert!(seen.iter().any(|alone| alone[0]) && seen.iter().any(|alone| alone[3]), "{seen:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // The questions left to one reader.

    /// What the place a plan is cut at says of the question's cost in
    /// parts, from the kind of the cut and its words: why it is left to
    /// one reader, where it is.
    fn left_alone_by(kind: Kind, reads: &str) -> Option<Alone> {
        let keeps = !reads.contains("fetch None");
        match kind {
            Kind::Rows => Some(if keeps { Alone::AFewRows } else { Alone::EveryRow }),
            Kind::Sorted if !keeps => Some(Alone::EveryRow),
            // By the first thing the rows are sorted by, as the cut names it.
            Kind::Sorted => {
                let first = reads.split("by [").nth(1).and_then(|by| by.split('@').next()).unwrap_or_default();
                crate::newest::is_a_time(first).then_some(Alone::AFewRows)
            }
            // By the names of the columns of its groups' states, which say of a list what it is of.
            Kind::States => ["[count distinct]", "[array_agg]", "[percentile_cont]", "[string_agg]", "Int64(100000))[centroids]"].iter().any(|list| reads.contains(list)).then_some(Alone::EveryValue),
            Kind::Counts => None,
        }
    }

    #[tokio::test]
    async fn what_is_told_of_a_question_before_it_is_planned_is_what_its_cut_says() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-alone-{}", std::process::id()));
        let engine = reader(&dir).await;
        let (few, every, values) = (Some(Alone::AFewRows), Some(Alone::EveryRow), Some(Alone::EveryValue));
        // Questions said here one by one, with what is told of each; then every shape the cut is
        // tested on. Of each, what is told from the question is held to where a part's plan is cut.
        let mut questions: Vec<(String, Option<Option<Alone>>)> = [
            // Rows, with nothing to stop at: all the table's, those a word chooses, and sorted.
            ("select body from logs", every),
            ("select * from logs where word_terms(body, 'answered')", every),
            ("select body from logs where service_name = 'svc-1' order by timestamp desc", every),
            ("select body, severity_text from logs order by severity_text, timestamp", every),
            // A few rows: whichever come first, and the latest or the earliest by either of the table's times.
            ("select body from logs limit 10", few),
            ("select body from logs where word_terms(body, 'answered') limit 10", few),
            ("select body from logs order by timestamp limit 10", few),
            ("select body, timestamp_ns from logs where service_name = 'svc-1' order by timestamp_ns desc limit 10", few),
            ("select l.body from logs as l order by l.timestamp desc limit 10", few),
            ("select body from (select body, timestamp from logs where service_name = 'svc-1') order by timestamp desc limit 10", few),
            // A few rows by anything else are every part's own few: not left alone.
            ("select body from logs order by body limit 10", None),
            ("select body from logs order by severity_number, timestamp desc limit 10", None),
            ("select body, length(body) as letters from logs order by letters desc limit 10", None),
            // A window over the table's rows, and an aggregate that takes its rows in an order.
            ("select body, row_number() over (order by timestamp_ns) as nth from logs where service_name = 'svc-2'", every),
            ("select body, row_number() over (partition by service_name order by timestamp_ns) as nth from logs", every),
            ("select service_name, array_agg(severity_text order by timestamp_ns) as levels from logs group by service_name", every),
            ("select array_agg(severity_text order by timestamp_ns desc) as levels from logs where service_name = 'svc-1'", every),
            // Any other aggregate, and what is above one.
            ("select service_name, count(*) as n from logs group by service_name", None),
            ("select count(*) from logs", None),
            ("select max(n) from (select trace_id, count(*) as n from logs group by trace_id)", None),
            ("select service_name, n, rank() over (order by n desc) as nth from (select service_name, count(*) as n from logs group by service_name)", None),
            ("select trace_id, count(*) as n from logs group by trace_id order by n desc limit 5", None),
            // One that keeps every value it is given, for a group or for all: two distinct counts, and one
            // beside a mean. A distinct count alone or beside a count of rows is a grouping, and one above a
            // grouping is the asked reader's to work out of the groups.
            ("select severity_text, count(distinct body) as bodies, count(distinct trace_id) as traces from logs group by severity_text", values),
            ("select count(distinct trace_id) as traces, avg(severity_number) as mean from logs", values),
            ("select count(distinct trace_id) as traces, count(*) as n from logs", None),
            ("select service_name, median(severity_number) as middle from logs group by service_name", values),
            ("select service_name, array_agg(trace_id) as traces from logs group by service_name", values),
            ("select service_name, string_agg(body, ' ') as bodies from logs group by service_name", values),
            ("select service_name, count(distinct trace_id) as traces from logs group by service_name", None),
            ("select count(distinct service_name) as services, count(distinct n) as counts from (select service_name, trace_id, count(*) as n from logs group by service_name, trace_id)", None),
            // The sketch of a quantile is of so many values and no more, unless it is told how many.
            ("select service_name, approx_percentile_cont(severity_number, 0.95) as high from logs group by service_name", None),
            ("select service_name, approx_percentile_cont(severity_number, 0.95, 100000) as high from logs group by service_name", values),
            // An aggregate over a few rows is of those rows.
            ("select count(*) as n from (select body from logs limit 50)", few),
            ("select count(*) as n, min(body) as first from (select body from logs order by timestamp desc limit 50)", few),
            ("select count(*) as n, min(body) as first from (select body from logs order by body limit 50)", None),
            // No table, two, or one read twice.
            ("select 1 as one", Some(Alone::NotOneTable)),
            ("select count(*) from logs as a join logs as b on a.trace_id = b.trace_id", Some(Alone::NotOneTable)),
            ("select count(*) from logs where timestamp_ns > (select min(timestamp_ns) from logs)", Some(Alone::NotOneTable)),
            ("select body from logs where service_name = 'svc-0' union all select body from logs where service_name = 'svc-1'", Some(Alone::NotOneTable)),
            // The table's rows set against rows given in the question: nothing is told.
            ("select v.label, count(*) as n from logs join (values ('svc-0', 'zero'), ('svc-2', 'two')) as v(service, label) on logs.service_name = v.service group by v.label", None),
        ]
        .into_iter()
        .map(|(sql, told)| (sql.to_string(), Some(told)))
        .collect();
        questions.extend(shapes().into_iter().map(|(sql, ..)| (sql, None)));
        let (mut wrong, mut cut_at) = (Vec::new(), BTreeMap::new());
        for (sql, expected) in &questions {
            let frame = asked(&engine, sql).await;
            // As it was asked, and then as the plan's own rules arrange it: as a reader looks that asks.
            let (state, question) = frame.clone().into_parts();
            let told = alone(&question).unwrap().or_else(|| alone_as_arranged(&state.optimize(&question).unwrap()).unwrap());
            if expected.is_some_and(|expected| expected != told) {
                wrong.push(format!("{sql}\n  told {told:?} and not {:?}", expected.unwrap()));
            }
            // Where a part's plan is cut, at either grain: what the cut says of the cost.
            for grain in GRAINS {
                let (question, plan) = planned_of(&frame, Some(&parts(3, grain)[1])).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
                match cut_of(&question, &plan).unwrap() {
                    Some(cut) => {
                        *cut_at.entry((cut.kind().to_string(), told.map(|told| told.to_string()))).or_insert(0usize) += 1;
                        if left_alone_by(cut.kind(), cut.reads()) != told {
                            wrong.push(format!("{sql}\n  told {told:?}, and its plan is cut at [{}]", cut.reads()));
                        }
                        // And what the cut says of itself, which a reader that asks goes by where the
                        // question told nothing ([`Cut::alone`]), is what its words say.
                        if cut.alone() != left_alone_by(cut.kind(), cut.reads()) {
                            wrong.push(format!("{sql}\n  its cut says {:?} of itself, and is [{}]", cut.alone(), cut.reads()));
                        }
                    }
                    // A question with no place to cut is one reader's whatever is told of it.
                    None => *cut_at.entry(("none".to_string(), told.map(|told| told.to_string()))).or_insert(0usize) += 1,
                }
            }
        }
        // The table's rows set against rows given in the question: the question tells nothing, and
        // where a part's plan has a cut, the cut tells what the question would of rows of the table
        // alone. Sorted by the table's time and a few kept: a few rows of the table. Sorted and all
        // kept: every row crosses. A few kept by anything else: neither, and the work is divided.
        // With nothing done to the pairs but handing them on, the plan has no place to cut.
        //
        // The sort that keeps all is by a column of the given rows first: one by the table's columns
        // alone is made under the join, of the table's rows before they are set against anything, and
        // such a plan has no place to cut either.
        let against = "select l.body from logs as l join (values ('svc-0', 'zero'), ('svc-2', 'two')) as v(service, label) on l.service_name = v.service";
        for (sql, of_the_cut) in [
            (format!("{against} order by l.timestamp_ns desc limit 10"), Some((Kind::Sorted, few))),
            (format!("{against} order by v.label, l.body"), Some((Kind::Sorted, every))),
            (format!("{against} order by l.body limit 10"), Some((Kind::Sorted, None))),
            (against.to_string(), None),
            (format!("{against} limit 10"), None),
        ] {
            let frame = asked(&engine, &sql).await;
            assert_eq!(alone(frame.logical_plan()).unwrap(), None, "{sql}");
            let (question, plan) = planned_of(&frame, Some(&parts(3, GRAINS[0])[1])).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
            let cut = cut_of(&question, &plan).unwrap();
            let said = cut.as_ref().map(|cut| (cut.kind(), cut.alone()));
            assert_eq!(said, of_the_cut, "{sql}: cut at {:?} of the plan\n{}", cut.as_ref().map(|cut| cut.reads().to_string()), datafusion::physical_plan::displayable(plan.as_ref()).indent(false));
        }
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(wrong.is_empty(), "{} of {} questions:\n\n{}", wrong.len(), questions.len(), wrong.join("\n\n"));
        // Every kind of cut was met, left alone and not.
        let met = |kind: Kind, told: Option<Alone>| cut_at.contains_key(&(kind.to_string(), told.map(|told| told.to_string())));
        assert!(met(Kind::Rows, few) && met(Kind::Rows, every) && met(Kind::Sorted, few) && met(Kind::Sorted, every) && met(Kind::Sorted, None) && met(Kind::States, None) && met(Kind::States, values) && met(Kind::Counts, None), "{cut_at:?}");
    }

    /// Every function an aggregate may be of, by what the first step of one
    /// hands on for one group of so many rows and of ten times as many:
    /// where that grows with the rows, the question is left to the reader it
    /// was asked of, whatever the function is called.
    #[tokio::test]
    async fn an_aggregate_whose_groups_grow_with_their_rows_is_left_to_one_reader() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-grows-{}", std::process::id()));
        let engine = reader(&dir).await;
        // Rows that all differ, in columns of whole numbers, of others, of texts and of yes and no.
        let rows = |many: usize| format!("(select value as i, cast(value as double) / 7 as f, concat('text ', cast(value as varchar)) as s, value % 2 = 0 as b from generate_series(1, {many}))");
        const GIVEN: [&str; 11] = ["i", "f", "s", "b", "i, f", "f, i", "f, 0.5", "f, i, 0.5", "f, 0.5, 5000", "s, ','", "i, 2"];
        let ctx = datafusion::prelude::SessionContext::new_with_state(engine.ctx.state());
        // `grouping` says which columns a row is grouped by, and is worked out of the groups.
        let mut names: Vec<String> = ctx.state().aggregate_functions().keys().filter(|name| *name != "grouping").cloned().collect();
        names.sort();
        let (mut grows, mut left, mut met) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        for name in &names {
            for given in GIVEN {
                for distinct in ["", "distinct "] {
                    let called = format!("{name}({distinct}{given})");
                    // The bytes the first step hands on, and whether the question is left alone for it.
                    let mut held = Vec::new();
                    for many in [1_000, 10_000] {
                        // Beside another, or a distinct count alone would be a grouping, whose groups cross.
                        let Ok(frame) = ctx.sql(&format!("select {called} as a, bool_or(b) as n from {}", rows(many))).await else { break };
                        let (state, question) = frame.into_parts();
                        let Ok(arranged) = state.optimize(&question) else { break };
                        let Ok(plan) = state.query_planner().create_physical_plan(&arranged, &state).await else { break };
                        let mut first = None;
                        plan.apply(|node| {
                            if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
                                first = Some(match aggregate.mode() {
                                    AggregateMode::Single | AggregateMode::SinglePartitioned => {
                                        Arc::new(AggregateExec::try_new(AggregateMode::Partial, aggregate.group_expr().clone(), aggregate.aggr_expr().to_vec(), aggregate.filter_expr().to_vec(), aggregate.input().clone(), aggregate.input_schema())?) as Arc<dyn ExecutionPlan>
                                    }
                                    _ => node.clone(),
                                });
                            }
                            Ok(TreeNodeRecursion::Continue)
                        })
                        .unwrap();
                        let Some(first) = first else { break };
                        let Ok(states) = datafusion::physical_plan::collect(first.clone(), ctx.task_ctx()).await else { break };
                        // As they are sent: what a batch holds beside its rows is not of them.
                        let mut sent = arrow::ipc::writer::StreamWriter::try_new(Vec::new(), &first.schema()).unwrap();
                        states.iter().for_each(|states| sent.write(states).unwrap());
                        held.push((sent.get_ref().len(), alone_as_arranged(&arranged).unwrap() == Some(Alone::EveryValue)));
                    }
                    let [(few, alone), (many, alone_too)] = held.as_slice() else { continue };
                    assert_eq!(alone, alone_too, "{called}");
                    met.insert(name.clone());
                    if *many > 4 * few {
                        grows.insert(called.clone());
                    }
                    if *alone {
                        left.insert(called);
                    }
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
        // None that grows is asked in parts, and among them are those known to.
        assert_eq!(grows.difference(&left).collect::<Vec<_>>(), Vec::<&String>::new(), "left alone: {left:?}");
        for known in ["count(distinct s)", "array_agg(s)", "string_agg(s, ',')", "median(i)", "approx_percentile_cont(f, 0.5, 5000)"] {
            assert!(grows.contains(known), "{known} does not grow: {grows:?}");
        }
        // Those everyone asks are not left alone, and each function was tried.
        for plain in ["count(i)", "sum(i)", "avg(f)", "min(s)", "max(i)", "stddev(f)", "bool_and(b)", "approx_distinct(s)", "approx_percentile_cont(f, 0.5)", "approx_median(f)", "first_value(s)"] {
            assert!(!left.contains(plain) && met.contains(plain.split('(').next().unwrap()), "{plain}: {left:?}");
        }
        let untried: Vec<&String> = names.iter().filter(|name| !met.contains(*name)).collect();
        assert!(untried.is_empty(), "never tried, for no way it is called here: {untried:?}");
    }

    #[tokio::test]
    async fn one_row_of_a_whole_table_is_answered_by_its_plan_where_the_plan_reads_nothing() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-whole-{}", std::process::id()));
        let engine = reader(&dir).await;
        let (store, read) = (|| engine.reads.snapshot(), || (engine.reads.snapshot(), work(&engine)));
        // The table is of five files. Planning a scan of a column asks for the end of each file the
        // reader has not kept, a request a file and no more: whichever of the questions below comes
        // first to a file pays it.
        let ends = |before: (u64, u64)| store().0 - before.0;
        // How many rows there are and between which times: the list of the table's files says, and
        // the plan made of the whole table holds the numbers. Run, it asks the store for nothing.
        for sql in [
            "select count(*) from logs",
            "select count(*) as n, min(timestamp_ns) as oldest, max(timestamp_ns) as newest from logs",
            "select min(timestamp_ns) from logs",
            "select max(timestamp_ns) as newest from logs limit 1",
            "select n + 1 as one_more from (select count(*) as n from logs) as counted",
        ] {
            let frame = asked(&engine, sql).await;
            let (state, question) = frame.clone().into_parts();
            let before = store();
            let whole = answered_whole(&state, &question).await.unwrap().unwrap_or_else(|| panic!("{sql}: not answered by its plan"));
            // Rows alone are counted from the list, with nothing asked.
            assert!(ends(before) <= if sql.contains("timestamp_ns") { 5 } else { 0 }, "{sql}: {} requests to plan it", ends(before));
            let planned = store();
            let answer = given(&engine, whole).await;
            assert_eq!(store(), planned, "{sql}");
            // It is what the parts answer, who read for it.
            let (_, _, parts) = in_parts(&frame, &parts(3, GRAINS[1]), false).await.unwrap().expect("a place to cut");
            assert_eq!(given(&engine, parts).await, answer, "{sql}");
            assert_eq!(alone(&question).unwrap(), None, "{sql}");
        }
        // Any other question is not planned whole to find out: with rows chosen, with groups, or of
        // what no list says. Planning such a question may be all its work.
        for sql in [
            "select count(*) from logs where word_terms(body, 'answered')",
            "select count(*) as n, max(timestamp_ns) as newest from logs where service_name = 'svc-1'",
            "select service_name, count(*) as n from logs group by service_name",
            "select count(distinct service_name) from logs",
            "select count(*) filter (where severity_number > 9) from logs",
            "select sum(length(body)) from logs",
            "select count(*) from (select body from logs limit 50)",
            "select body from logs limit 1",
        ] {
            let frame = asked(&engine, sql).await;
            let (state, question) = frame.into_parts();
            let before = read();
            assert!(answered_whole(&state, &question).await.unwrap().is_none(), "{sql}");
            assert_eq!(read(), before, "{sql}");
        }
        // One row of a whole table whose plan has to read: planned, found to read, and left to be
        // divided. Making its plan asked no more than the files' ends.
        let mut read_for = Vec::new();
        for sql in ["select min(body) as first, max(body) as last from logs", "select count(trace_id) from logs", "select max(log_attributes['model']) from logs"] {
            let frame = asked(&engine, sql).await;
            let (state, question) = frame.clone().into_parts();
            let before = store();
            let whole = answered_whole(&state, &question).await.unwrap();
            assert!(ends(before) <= 5, "{sql}: {} requests to plan it", ends(before));
            match whole {
                // A plan given as the answer reads nothing when it is run, either.
                Some(whole) => {
                    let planned = store();
                    let answer = given(&engine, whole).await;
                    assert_eq!(store(), planned, "{sql}");
                    let (_, _, parts) = in_parts(&frame, &parts(3, GRAINS[1]), false).await.unwrap().expect("a place to cut");
                    assert_eq!(given(&engine, parts).await, answer, "{sql}");
                }
                None => read_for.push(sql),
            }
        }
        // The least and the most of the rows' words are in no list: that plan reads, and is not given.
        assert!(read_for.contains(&"select min(body) as first, max(body) as last from logs"), "{read_for:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // On tables that are there already.

    /// What a plan gave: how many rows, a sum of them that is the same in
    /// whatever order they come, and the rows themselves while they are
    /// few, each with the values it is ordered by.
    pub(crate) struct Gave {
        pub(crate) rows: u64,
        sum: u64,
        lines: Option<Vec<(String, String)>>,
        pub(crate) seconds: f64,
    }

    /// `plan` run, every stream of it at once, for no longer than `within`;
    /// no more than `most` rows are held. `keys` are the columns the answer
    /// is ordered by.
    pub(crate) async fn gave(plan: Arc<dyn ExecutionPlan>, context: Arc<TaskContext>, keys: &[usize], most: usize, within: Duration) -> std::result::Result<Gave, String> {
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
    pub(crate) enum Order {
        /// None: its rows come as they come.
        Unsaid,
        /// By these of its columns.
        By(Vec<usize>),
        /// By what is not among its columns.
        ByOthers,
    }

    /// The order `question` says for its answer, and whether it keeps a
    /// count of rows and no more.
    pub(crate) fn order_of(question: &LogicalPlan) -> (Order, bool) {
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
    pub(crate) fn held_to(whole: &Gave, parts: &Gave, order: &Order, kept: bool) -> (bool, String) {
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
    /// rows of the whole plan's answer; and for each count of parts whether
    /// the parts asked the table's term packs and their tallies, and whether
    /// those answered (`packs`, as [`of_packs`] says them).
    /// `SIGLAKE_PARTS_ONLY` names the ids to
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
                        // This reader as one that answered from that version: a part is planned at
                        // no version earlier than its reader answered from when its question was asked.
                        engine.tables()[0].1.left_at(at, an_hour_on());
                        // The list of that version as this reader reads it: the copy's files are
                        // the same under another place, and a list's digest is of their places too.
                        let (table, at) = engine.tables()[0].1.asked_at_version(at).await.map_err(|err| err.to_string())?;
                        BTreeMap::from([(table, at)])
                    }
                    None => first.versions(),
                };
                let mut plans = Vec::new();
                let mut terms = String::new();
                // What the parts ask of the table's term packs and their tallies, where it has any:
                // while their plans are made, which is when a scan asks, and while they are run.
                let mut of_the_packs = Vec::new();
                for of in [1usize, 2, 3, 7] {
                    let shares: Vec<Arc<Share>> = (0..of).map(|at| Share::new(at, of, asked_at, told.clone())).collect::<Result<_>>().map_err(|err| err.to_string())?;
                    let before = of_packs(&engine);
                    plans.push((of, in_parts(&frame, &shares, of % 2 == 1).await.map_err(|err| err.to_string())?));
                    of_the_packs.push(asked_since(&engine, before));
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
                // What is told of the question before it is planned, whether a reader that asks would
                // leave it to itself, and whether that is what the cut says of it; and whether its
                // plan made whole is its answer. The parts are put together and compared all the same.
                let told = alone(&question).map_err(|err| err.to_string())?;
                line["alone"] = told.map(|told| told.to_string()).into();
                if let Some((kind, reads)) = cuts[0] {
                    line["told_as_cut"] = (left_alone_by(kind, reads) == told).into();
                }
                let (state, _) = whole_frame.clone().into_parts();
                line["whole_first"] = answered_whole(&state, &question).await.map_err(|err| err.to_string())?.is_some().into();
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
                for ((of, plan), planning) in plans.into_iter().zip(of_the_packs) {
                    let (_, _, plan) = plan.expect("a cut");
                    let before = of_packs(&engine);
                    let (held, how, rows, seconds) = match gave(plan, engine.ctx.task_ctx(), &keys, most, within * 4).await {
                        Ok(parts) => {
                            let (held, how) = held_to(&whole, &parts, &order, kept);
                            (held, how, Some(parts.rows), Some(parts.seconds))
                        }
                        Err(why) => (false, why, None, None),
                    };
                    same &= held;
                    // Whether the parts asked the packs for their terms' rows, and their tallies for
                    // counts; and whether either answered ([`of_packs`]).
                    let running = asked_since(&engine, before);
                    let packs: Vec<bool> = planning.iter().zip(running).map(|(planning, running)| *planning || running).collect();
                    line[format!("parts_{of}")] = serde_json::json!({"same": held, "how": how, "rows": rows, "seconds": seconds, "packs": packs});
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

    /// What the parts of a question ask of the store, each part planned and
    /// run by a reader of its own that has asked nothing before, READ ONLY.
    /// `SIGLAKE_PARTS_TABLE` is the table, as `name=location`;
    /// `SIGLAKE_PARTS_QUESTIONS` a file of questions as the census takes
    /// them, and `SIGLAKE_PARTS_ONLY` the ids to ask, where not all;
    /// `SIGLAKE_PARTS_OF` the counts of parts each is dealt among (1, 4, 7
    /// and 16 unless told). A line of JSON is printed for each question and
    /// each count, and added to `SIGLAKE_PARTS_OUT`: the requests and the
    /// bytes the parts asked of the store between them, the seconds of all
    /// the parts and of the slowest, the files whose indexes were asked,
    /// how many parts asked the term packs for their terms' rows and how
    /// many their tallies, and the rows the parts' plans gave between them.
    /// What a reader reads of a table before its first question (the list
    /// of its files) is not counted. Each part is asked of a reader that
    /// has asked nothing, and then of the same reader once more, under
    /// `again`: what a reader that keeps what it read of the table's packs
    /// and of its files' indexes and footers asks the second time, which
    /// is all kept by then. With `SIGLAKE_PARTS_WARMED_BY`, the id of
    /// another question of the file, each part is asked a third way, under
    /// `warmed`: of a new reader that has answered that part of the other
    /// question and nothing else, which is nearer what a reader that has
    /// been running asks of a question new to it. A question that asks
    /// neither the packs nor their tallies as one part is dealt no
    /// further. Before its parts, a question that asks one row of a whole
    /// table has a line of what planning it whole first asks of the store,
    /// by a reader that has asked nothing before, and whether that plan is
    /// its answer.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "reads the table SIGLAKE_PARTS_TABLE names"]
    async fn what_the_parts_of_a_question_ask_of_the_store() {
        let said = |name: &str| std::env::var(name).ok().filter(|said| !said.trim().is_empty());
        let table = said("SIGLAKE_PARTS_TABLE").expect("SIGLAKE_PARTS_TABLE: the table, as name=location");
        let (name, location) = table.split_once('=').expect("SIGLAKE_PARTS_TABLE: name=location");
        let questions = std::fs::read_to_string(said("SIGLAKE_PARTS_QUESTIONS").expect("SIGLAKE_PARTS_QUESTIONS: a file of questions")).unwrap();
        let questions: Vec<serde_json::Value> = serde_json::from_str(&questions).expect("a JSON list of questions");
        let only: Option<Vec<String>> = said("SIGLAKE_PARTS_ONLY").map(|only| only.split(',').map(|id| id.trim().to_string()).collect());
        let counts: Vec<usize> = said("SIGLAKE_PARTS_OF").map_or(vec![1, 4, 7, 16], |of| of.split(',').map(|of| of.trim().parse().expect("SIGLAKE_PARTS_OF: counts of parts")).collect());
        let warmed_by: Option<(String, String)> = said("SIGLAKE_PARTS_WARMED_BY").map(|id| {
            let sql = questions.iter().find(|question| question["id"] == id.as_str()).and_then(|question| question["sql"].as_str());
            (id.clone(), sql.expect("SIGLAKE_PARTS_WARMED_BY: the id of a question of the file").to_string())
        });
        let mut out = said("SIGLAKE_PARTS_OUT").map(|out| std::fs::OpenOptions::new().create(true).append(true).open(out).unwrap());
        // What one asking of a question as a part asked of the store, by a reader that is there.
        async fn as_part(engine: &Engine, sql: &str, part: usize, of: usize, asked_at: SystemTime) -> Result<(u64, u64, u64, u64, [bool; 4], f64), String> {
            let logs = engine.tables()[0].1.clone();
            let share = Share::new(part, of, asked_at, BTreeMap::new()).map_err(|err| err.to_string())?;
            let (read, asked, of_files, started) = (engine.reads.snapshot(), of_packs(engine), logs.work.files_asked.load(Relaxed), Instant::now());
            let frame = engine.asked(sql, None).await.map_err(|err| err.to_string())?;
            let (_, plan) = planned_of(&frame, Some(&share)).await.map_err(|err| err.to_string())?;
            let batches = datafusion::physical_plan::collect(plan, engine.ctx.task_ctx()).await.map_err(|err| err.to_string())?;
            let (took, now, asked) = (started.elapsed().as_secs_f64(), engine.reads.snapshot(), asked_since(engine, asked));
            Ok((now.0 - read.0, now.1 - read.1, logs.work.files_asked.load(Relaxed) - of_files, batches.iter().map(|batch| batch.num_rows() as u64).sum::<u64>(), asked, took))
        }
        for question in &questions {
            let (id, sql) = (question["id"].as_str().expect("a question's id"), question["sql"].as_str().expect("a question's sql"));
            if only.as_ref().is_some_and(|only| !only.iter().any(|only| only == id)) {
                continue;
            }
            let mut say = |line: serde_json::Value| {
                println!("{line}");
                if let Some(out) = &mut out {
                    use std::io::Write as _;
                    writeln!(out, "{line}").unwrap();
                }
            };
            let reader = || async {
                let engine = Engine::with_catalog(&[(name.to_string(), location.to_string())], &Options::default(), None).map_err(|err| format!("{err:#}"))?;
                engine.load_named(sql).await.map_err(|err| format!("{err:#}"))?;
                Ok::<_, String>(engine)
            };
            let whole_first = async {
                let engine = Engine::with_catalog(&[(name.to_string(), location.to_string())], &Options::default(), None).map_err(|err| format!("{err:#}"))?;
                engine.load_named(sql).await.map_err(|err| format!("{err:#}"))?;
                let (state, question) = engine.asked(sql, None).await.map_err(|err| err.to_string())?.into_parts();
                if !one_row_of_a_whole_table(&question) {
                    return Ok::<_, String>(None);
                }
                let (read, started) = (engine.reads.snapshot(), Instant::now());
                let answered = answered_whole(&state, &question).await.map_err(|err| err.to_string())?.is_some();
                let now = engine.reads.snapshot();
                Ok(Some((answered, now.0 - read.0, now.1 - read.1, started.elapsed().as_secs_f64())))
            };
            match whole_first.await {
                Ok(Some((answered, requests, bytes, seconds))) => say(serde_json::json!({"id": id, "table": location, "planned_whole_first": true, "answered_by_its_plan": answered, "requests": requests, "bytes": bytes, "seconds": seconds})),
                Ok(None) => {}
                Err(why) => say(serde_json::json!({"id": id, "table": location, "planned_whole_first": true, "failed": why})),
            }
            for of in &counts {
                let asked_at = SystemTime::now();
                // What the parts asked between them: of readers that had asked nothing, asked
                // again of those, and of readers that had answered a part of another question.
                #[derive(Default)]
                struct Asked {
                    requests: u64,
                    bytes: u64,
                    files: u64,
                    rows: u64,
                    packs: usize,
                    tallies: usize,
                    seconds: f64,
                    slowest: f64,
                }
                let (mut views, mut failed) = ([Asked::default(), Asked::default(), Asked::default()], None);
                for part in 0..*of {
                    let ran = async {
                        let engine = reader().await?;
                        let mut each = vec![as_part(&engine, sql, part, *of, asked_at).await?, as_part(&engine, sql, part, *of, asked_at).await?];
                        if let Some((_, other)) = &warmed_by {
                            let engine = reader().await?;
                            as_part(&engine, other, part, *of, asked_at).await?;
                            each.push(as_part(&engine, sql, part, *of, asked_at).await?);
                        }
                        Ok::<_, String>(each)
                    };
                    match ran.await {
                        Ok(each) => {
                            for (to, (asked, read, of_files, gave, of_the_packs, took)) in views.iter_mut().zip(each) {
                                (to.requests, to.bytes, to.files, to.rows) = (to.requests + asked, to.bytes + read, to.files + of_files, to.rows + gave);
                                (to.packs, to.tallies) = (to.packs + usize::from(of_the_packs[0]), to.tallies + usize::from(of_the_packs[1]));
                                (to.seconds, to.slowest) = (to.seconds + took, to.slowest.max(took));
                            }
                        }
                        Err(why) => {
                            failed = Some(format!("part {part}: {why}"));
                            break;
                        }
                    }
                }
                let said_of = |asked: &Asked| {
                    serde_json::json!({
                        "requests": asked.requests, "bytes": asked.bytes, "files_asked": asked.files, "parts_that_asked_the_packs": asked.packs,
                        "parts_that_asked_the_tallies": asked.tallies, "seconds": asked.seconds, "slowest_part_seconds": asked.slowest, "rows": asked.rows,
                    })
                };
                let (packs, tallies) = (views[0].packs, views[0].tallies);
                let mut line = said_of(&views[0]);
                (line["id"], line["table"], line["of"], line["failed"]) = (id.into(), location.into(), (*of).into(), failed.clone().into());
                line["again"] = said_of(&views[1]);
                if let Some((other, _)) = &warmed_by {
                    (line["warmed"], line["warmed_by"]) = (said_of(&views[2]), other.as_str().into());
                }
                let dealt_no_further = failed.is_some() || (*of == 1 && packs + tallies == 0);
                say(line);
                if dealt_no_further {
                    break;
                }
            }
        }
    }

    /// What it costs a reader to read a version of a table that is there
    /// already beside the one it holds, READ ONLY. `SIGLAKE_PARTS_TABLE` is
    /// the table, as `name=location`, and `SIGLAKE_PARTS_VERSION` the
    /// version. A line of JSON is printed: the seconds and the requests of
    /// the reader's own first read of the table; of a part planned at the
    /// version the reader holds, which ranks that version's files; of the
    /// version read beside it, its list read and its files ranked, as the
    /// first part told it has them read and ranked; and of a part planned
    /// at it then, and a second, which do neither. With the terms of the
    /// parts, which say how many files each version lists.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "reads the table SIGLAKE_PARTS_TABLE names"]
    async fn what_a_version_read_beside_the_one_held_costs() {
        let said = |name: &str| std::env::var(name).ok().filter(|said| !said.trim().is_empty());
        let table = said("SIGLAKE_PARTS_TABLE").expect("SIGLAKE_PARTS_TABLE: the table, as name=location");
        let (name, location) = table.split_once('=').expect("SIGLAKE_PARTS_TABLE: name=location");
        let version: u64 = said("SIGLAKE_PARTS_VERSION").expect("SIGLAKE_PARTS_VERSION: a version").parse().expect("SIGLAKE_PARTS_VERSION: a version");
        let engine = Engine::with_catalog(&[(name.to_string(), location.to_string())], &Options::default(), None).unwrap();
        let logs = engine.tables()[0].1.clone();
        let cost = |started: Instant, before: (u64, u64)| serde_json::json!({"seconds": started.elapsed().as_secs_f64(), "requests": engine.reads.snapshot().0 - before.0, "bytes": engine.reads.snapshot().1 - before.1});
        let (started, before) = (Instant::now(), engine.reads.snapshot());
        logs.load().await.unwrap();
        let mut line = serde_json::json!({"table": location, "own_read": cost(started, before)});
        let held = logs.snapshot().unwrap().0;
        (line["held"], line["told"]) = (held.into(), version.into());
        let own = Share::new(0, 4, SystemTime::now(), BTreeMap::new()).unwrap();
        let (started, before) = (Instant::now(), engine.reads.snapshot());
        logs.part_of(&own).await.unwrap();
        line["a_part_at_the_version_held"] = cost(started, before);
        line["a_part_at_the_version_held"]["terms"] = own.terms().into();
        let (started, before) = (Instant::now(), engine.reads.snapshot());
        // As a reader that answered from that version, where it is an earlier one.
        logs.left_at(version.min(held), an_hour_on());
        let (named, at) = logs.asked_at_version(version).await.unwrap();
        line["the_version_read_beside"] = cost(started, before);
        for what in ["a_part_at_the_version_told", "a_second"] {
            let share = Share::new(1, 4, SystemTime::now(), BTreeMap::from([(named.clone(), at)])).unwrap();
            let (started, before) = (Instant::now(), engine.reads.snapshot());
            logs.part_of(&share).await.unwrap();
            line[what] = cost(started, before);
            line[what]["terms"] = share.terms().into();
        }
        println!("{line}");
    }
}
