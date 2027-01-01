//! The read path over the tables siglake writes.
//!
//! SQL is DataFusion's. The table is the Iceberg table as siglake commits it:
//! its manifests list the data files, the time each covers, and each file's
//! index file. Text search (`word_terms` and its relatives, see [`text`]) is
//! answered from those index files where they can answer it, and what reaches
//! Parquet is the rows they chose. Where the index files hold the values of a
//! column, a filter on it is answered the same way, and rows are counted by
//! its values without reading any (see [`counts`]).

// The counts of one table are one `json!` object of more keys than the
// macro takes within the default limit.
#![recursion_limit = "256"]

pub mod asked;
pub mod asking;
pub mod bound;
pub mod chains;
pub mod counts;
#[cfg(test)]
#[allow(dead_code)]
#[path = "../../src/damaged.rs"]
mod damaged;
mod distinct;
mod door;
#[cfg(test)]
mod faults;
pub mod forms;
mod figures;
mod given_up;
mod giving;
mod grown;
mod handed;
pub mod held;
pub mod home;
pub mod index;
mod joined;
pub mod kept;
pub mod lanes;
mod later;
mod made;
pub mod made_first;
mod named;
pub mod newest;
pub mod pack;
pub mod paced;
pub mod parquet_io;
pub mod parted;
pub mod program;
pub mod provider;
pub mod server;
mod reckoned;
mod settle;
pub mod shared;
pub mod turns;
pub mod short;
pub mod soon;
mod still_asked;
pub mod store;
pub mod text;
pub mod udf;
mod unbroken;
mod united;
pub mod values;
pub mod whose;
mod written;
#[cfg(test)]
mod zeros;

/// The tests' own: as the program's, over the system's allocator.
#[cfg(test)]
#[global_allocator]
static GLOBAL: whose::Apart<std::alloc::System> = whose::Apart(std::alloc::System);

use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use arrow::array::RecordBatch;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::ObjectStore;
use serde_json::{json, Value};
use siglake::sink::{SinkSpec, Store, StoreOptions};

use crate::counts::{CountByMinute, CountByValues};
use crate::newest::NewestFirst;
use crate::index::Indexes;
use crate::kept::Registry;
use crate::parquet_io::Footers;
use crate::provider::attributes::{self, Look, RowsUnder};
use crate::provider::{LogsTable, Registered, ScanOptions};
use crate::store::{Counted, Reads, Slices};
use crate::values::Words;

/// What [`Options::tables_kept`] is unless told.
pub const TABLES_KEPT: usize = 4096;

#[derive(Debug, Clone)]
pub struct Options {
    pub region: String,
    /// Streams a scan reads its row groups in.
    pub scan_partitions: usize,
    /// Index files asked at once.
    pub lookups: usize,
    /// The least bytes read from the end of an index file to open it.
    pub index_tail_bytes: u64,
    /// Bytes read from the end of a data file for its footer.
    pub footer_hint_bytes: usize,
    /// DataFusion's partitions: the cores a query's operators use.
    pub target_partitions: usize,
    /// Send a ranged read of the store again when it has not finished after
    /// this many milliseconds, and use whichever finishes first. 0: never.
    pub second_request_ms: u64,
    /// One ranged read in this many may be sent a second time.
    pub second_request_share: u64,
    /// A read is sent again once it has taken longer than this many in a
    /// hundred of the recent reads did. 0: after `second_request_ms` always.
    pub second_request_percent: u64,
    /// Times the S3 client sends a failed request again before the query
    /// fails.
    pub store_retries: usize,
    /// Threads that do nothing but talk to the store. 0: requests are made
    /// on the threads that compute the answer.
    pub io_threads: usize,
    /// The bytes all the questions under way may hold together for what
    /// they work with: the groups they count, the rows they sort or join.
    /// One that needs more is given up, and nothing is put on a disk to
    /// hold more. What is read of the tables' files is not counted. 0: no
    /// most. The program gives a share of its memory unless told
    /// ([`held::most_for`]).
    pub questions_memory_bytes: usize,
    /// The bytes the scans of all the questions under way may hold together
    /// of the row groups they are reading: what is fetched of each, the
    /// pages opened and the batches of rows on their way. A row group
    /// waits for room, and no question is given up for want of it
    /// ([`parquet_io::ScanRoom`]). 0: no bound. The program gives a share
    /// of its memory unless told ([`held::scans_most_for`]).
    pub scans_memory_bytes: usize,
    /// The bytes of memory the reader holds past which its scans start no
    /// row group while another is being read: they wait for memory to be
    /// given back, whatever holds it. 0: no such mark. It goes with the
    /// scans' room and is nothing without it. The program gives a share of
    /// its memory unless told ([`held::high_for`]).
    pub memory_high_bytes: u64,
    /// The bytes of memory the reader holds past which no question is
    /// counted more for what it works with: the one that asks for more is
    /// given up (507, kind `memory`), so that the reader is not ended with
    /// every question it has under way. 0: no such mark. The program gives
    /// a share of its memory unless told ([`held::full_for`]).
    pub memory_full_bytes: u64,
    /// The most bytes that a function may be asked to make one value of, as
    /// `repeat` and `range` may ([`asked::longest_for`]). 0: as many as there is
    /// memory for.
    pub longest_value_bytes: u64,
    /// How many questions may wait for memory that others hold, and how long
    /// each may ([`turns`]). 0 of either: one that is refused is told so.
    pub memory_waiting: usize,
    pub memory_wait_ms: u64,
    /// The bytes of text a batch of long rows is to hold: as many rows are
    /// put together as hold so many, where a question reads many long ones.
    pub batch_text_bytes: u64,
    /// The most groups that a question that wants the best few of them by
    /// their order keeps alone; one that wants more keeps every group.
    pub best_groups: usize,
    /// Give a question up once the reader is past that mark, the one that
    /// holds the most, whether it asks for more or not ([`given_up`]).
    pub memory_watch: bool,
    /// How many milliseconds ahead the reader's memory is reckoned for it,
    /// at the pace it grows. 0: as it is.
    pub memory_ahead_ms: u64,
    /// The bytes a row group's reader may keep of the columns a pushed
    /// filter looked at, so as not to read them a second time for the
    /// answer. `None`: the Parquet reader's own, 100 MB a row group being
    /// read, which nothing counts: a question for the newest rows with long
    /// text, 128 row groups read at once, held 6.1 GiB with it and 2.2 GiB
    /// without, and took as long either way.
    pub predicate_cache_bytes: Option<usize>,
    /// Milliseconds the store's addresses are kept before they are asked
    /// for again. 0: they are asked for with each connection.
    pub addresses_kept_ms: u64,
    /// Connections to the store kept open with nothing to do.
    pub idle_connections: usize,
    /// Requests one read of an index file's ranges keeps out at once.
    pub ranges_at_once: usize,
    /// Ranged reads of the store out at once, over every question. 0: as
    /// many as are asked for. A read is a connection, and one past the
    /// idle connections kept is a connection made: a question that asks
    /// three thousand ranges at once took twice as long unbounded as bound
    /// to the connections kept.
    pub gets_at_once: usize,
    /// Take a table's files from the file list its commits write, two
    /// rounds of requests, and not from its manifests, four.
    pub file_list: bool,
    /// For a query that keeps the rows with the latest times or the
    /// earliest, read only the files that can hold them.
    pub newest_first: bool,
    /// For such a query, read of those files only the row groups whose
    /// times reach the rows it keeps.
    pub row_group_times: bool,
    /// And of those row groups only the pages whose times reach them.
    pub page_times: bool,
    /// And of those pages only the rows that are kept, found by reading
    /// the times of the row groups that end latest when the query is
    /// planned. Only with the two above: a reader that is to read every
    /// row group, or every chosen row of those whose times reach, reads no
    /// times first.
    pub read_times: bool,
    /// They are read so for a scan left more than 48 row groups; for one
    /// of fewer, only where it would otherwise fetch this many bytes, which
    /// as a reader is started is never
    /// ([`provider::ScanOptions::read_times_from`]).
    pub read_times_from_bytes: u64,
    /// Read a table for the first time from the file list its writer keeps
    /// under a fixed name, in one round of requests.
    pub first_list: bool,
    /// Ask for the footers of a few files beside their indexes, when their
    /// rows will be read.
    pub footers_ahead: bool,
    /// Ask the index of a file a time range cuts through which of its rows
    /// lie in the range's minutes, where the table's indexes list rows by
    /// the minute, and do not read their times.
    pub minute_ranges: bool,
    /// Count rows by minute, hour or day from the indexes of a table that
    /// lists its rows by minute, without reading the time column.
    pub minute_counts: bool,
    /// Answer a comparison of the severity number with a constant from the
    /// indexes of a table that lists its rows by severity number.
    pub severity_index: bool,
    /// Pass by the dictionary blocks whose words lack a character a prefix
    /// or pattern names, in an index that says which characters each holds.
    pub block_characters: bool,
    /// Find a term an index's directory lists, with where its postings are,
    /// from the directory and not from its dictionary block.
    pub own_terms: bool,
    /// Answer from a table's term packs the questions they hold the terms
    /// of, and not from each file's index.
    pub term_packs: bool,
    /// Count from the packs' tallies where they answer, and not from the
    /// terms' rows.
    pub tallies: bool,
    /// Open an index file with one request for the bytes the table says
    /// hold its directory, and not with a guess at how many those are.
    pub index_tails: bool,
    /// Bytes of dictionary blocks kept in memory between questions. 0: none.
    pub dictionary_cache_bytes: usize,
    /// Bytes of the other ranges questions read of index and data files
    /// kept in memory between questions. 0: none.
    pub storage_cache_bytes: u64,
    /// The longest range of a data file kept among them, see
    /// [`parquet_io::Footers::keeping_ranges_up_to`]. 0: of any length.
    pub storage_cache_range_bytes: u64,
    /// Keep between questions what a question reads of the contents of a
    /// table's data and index files: byte ranges and dictionary blocks.
    /// Without it a question asked again reads again from the store what
    /// it read of them the first time.
    pub keep_data: bool,
    /// Bytes of the files' metadata, which is index directories and Parquet
    /// footers, kept in memory between questions, whatever `keep_data`
    /// says: past it, those asked for longest ago are let go. 0: none, and
    /// only the table's version and its list of files outlive a question.
    pub metadata_cache_bytes: u64,
    /// The tables found in a catalog that are kept: past them those asked
    /// about longest ago are let go of when a question ends, with all that
    /// is held of them, and found again when they are asked about again
    /// ([`kept::Registry::let_go`]). 0: every one.
    pub tables_kept: usize,
    /// The bytes those may hold together of themselves, which is their
    /// lists of files and their term packs' directories and not what
    /// `metadata_cache_bytes` counts: past them the same is done, but for the
    /// sixteen asked about last. 0: any number.
    pub tables_kept_bytes: u64,
    /// Read with a data file's footer what the file says of the values in
    /// each page, its column index, and let a scan pass pages by with it.
    pub column_index: bool,
    /// Hold of every index directory the blocks as runs from the start,
    /// and not only once the metadata held is more than is allowed.
    pub index_runs: bool,
    /// Read every footer with all it says of every column, and keep none
    /// packed: what is held of a footer is let go whole when memory is short
    /// and read from the store again.
    pub whole_footers: bool,
    /// Read what is asked of a record's attributes by key from a file's
    /// copy of the short ones, where the file has one ([`short`]). Without
    /// it, as with `SIGLAKE_SHORT_ATTRIBUTES=off` in the reader's
    /// environment, no copy is read and every map is read from the map.
    pub short_copies: bool,
    /// Open index files by the first level of their directories (`true`) or
    /// by their whole directories (`false`). `None`: by the first level
    /// when the table's directories are together more than
    /// `index_first_past_bytes`.
    pub index_first: Option<bool>,
    /// How many bytes of index directories a table may have, together,
    /// and still have them read whole when `index_first` does not say.
    pub index_first_past_bytes: u64,
    /// The names of the tables that hold spans, and of those that hold
    /// metric data points. The others hold log records.
    pub traces_tables: Vec<String>,
    pub metrics_tables: Vec<String>,
    /// Bytes a second ranged reads are asked of the store at, and the bytes
    /// that may be asked for at once after a quiet spell. 0: unpaced.
    pub store_bytes_a_second: u64,
    pub store_burst_bytes: u64,
    /// How long questions are held apart from the others ([`lanes`]). As
    /// it is by default, none is.
    pub lanes: lanes::Settings,
    /// The seconds a question is reckoned to take to plan at the most
    /// ([`chains::Room`]). 0: as long as it takes.
    pub max_planning_seconds: f64,
    /// The bytes the versions of all tables may hold together that a reader
    /// keeps for parts of other readers' questions, beside the versions it
    /// answers its own from ([`provider::KeptForParts`]). 0: no most.
    pub versions_for_parts_bytes: u64,
    /// How many parts there may be to go through again for each file that a
    /// question opens, its filters with their columns written out among them,
    /// before the longest columns are made first and then asked
    /// ([`made_first`]). 0: any number.
    pub max_filter_parts: usize,
}

impl Default for Options {
    fn default() -> Self {
        Options { region: "us-west-2".into(), scan_partitions: 128, lookups: 256, index_tail_bytes: 48 << 10, footer_hint_bytes: 64 << 10, target_partitions: std::thread::available_parallelism().map_or(8, |n| n.get()), second_request_ms: 60, second_request_share: 5, second_request_percent: 90, store_retries: 6, io_threads: 0, questions_memory_bytes: 0, scans_memory_bytes: 0, memory_high_bytes: 0, memory_full_bytes: 0, longest_value_bytes: 0, memory_waiting: 0, memory_wait_ms: turns::LONGEST.as_millis() as u64, batch_text_bytes: parquet_io::BATCH_TEXT, best_groups: 10_000, memory_watch: true, memory_ahead_ms: 0, predicate_cache_bytes: Some(0), addresses_kept_ms: 5000, idle_connections: 1024, ranges_at_once: 64, gets_at_once: 1024, file_list: true, newest_first: true, row_group_times: true, page_times: true, first_list: true, footers_ahead: true, minute_ranges: true, minute_counts: true, severity_index: true, block_characters: true, own_terms: true, term_packs: true, tallies: true, index_tails: true, dictionary_cache_bytes: 256 << 20, storage_cache_bytes: 1500 << 20, storage_cache_range_bytes: 1 << 20, keep_data: true, metadata_cache_bytes: 500 << 20, tables_kept: TABLES_KEPT, tables_kept_bytes: 0, column_index: true, index_runs: false, index_first: None, index_first_past_bytes: 256 << 20, traces_tables: Vec::new(), metrics_tables: Vec::new(), whole_footers: false, short_copies: true, store_bytes_a_second: 1200 << 20, read_times: true, read_times_from_bytes: u64::MAX, store_burst_bytes: 16 << 20, lanes: lanes::Settings::default(), max_planning_seconds: chains::DEFAULT_SECONDS, versions_for_parts_bytes: 256 << 20, max_filter_parts: made_first::PARTS }
    }
}

/// A column's type as DESCRIBE says it: what a question can do with the
/// column, without the names and marks that Parquet and Iceberg keep
/// inside a map or a list, which are most of what the type is written as
/// otherwise.
fn type_said(data_type: &arrow::datatypes::DataType) -> String {
    use arrow::datatypes::DataType;
    match data_type {
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => format!("Map({}, {})", type_said(fields[0].data_type()), type_said(fields[1].data_type())),
            other => format!("Map({})", type_said(other)),
        },
        DataType::List(field) | DataType::LargeList(field) => format!("List({})", type_said(field.data_type())),
        DataType::Struct(fields) => {
            let fields: Vec<String> = fields.iter().map(|field| format!("{} {}", field.name(), type_said(field.data_type()))).collect();
            format!("Struct({})", fields.join(", "))
        }
        other => other.to_string(),
    }
}

/// What DESCRIBE answers for a table of this schema: a row a column, with
/// its name, its type and whether a row may be without it.
fn described(schema: &arrow::datatypes::Schema) -> datafusion::error::Result<RecordBatch> {
    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    let names: StringArray = schema.fields().iter().map(|field| Some(field.name().as_str())).collect();
    let types: StringArray = schema.fields().iter().map(|field| Some(type_said(field.data_type()))).collect();
    let nullable: StringArray = schema.fields().iter().map(|field| Some(if field.is_nullable() { "YES" } else { "NO" })).collect();
    let said = Schema::new(vec![Field::new("column_name", DataType::Utf8, false), Field::new("data_type", DataType::Utf8, false), Field::new("is_nullable", DataType::Utf8, false)]);
    let columns: Vec<ArrayRef> = vec![Arc::new(names), Arc::new(types), Arc::new(nullable)];
    Ok(RecordBatch::try_new(Arc::new(said), columns)?)
}

/// One query's result and what it cost.
pub struct Answer {
    /// Its rows, as a list of JSON objects: written as they were read
    /// ([`gathered`]), in pieces that follow one another.
    written: Vec<Vec<u8>>,
    rows: usize,
    pub columns: Vec<String>,
    /// The answer has more rows than the question might have
    /// ([`Within::rows`]): these are its first.
    pub truncated: bool,
    pub stats: Value,
}

impl Within {
    /// Whether its asker may be told of every workspace: one with no token
    /// to be held to, or with a token for all of them.
    fn of_every_workspace(&self) -> bool {
        self.workspaces.as_deref().is_none_or(|may| may.iter().any(|workspace| workspace == "*"))
    }
}

/// The plan of `frame`'s question. One that is not `run`, a plan that was
/// asked for, reads no row, and neither does the plan `EXPLAIN` gives of a
/// question when the two words are asked as a question: the session that
/// makes it says so to the tables ([`bound::NotRun`]), which then read no
/// times to make it. `EXPLAIN ANALYZE` runs the question.
async fn plan_of(frame: datafusion::dataframe::DataFrame, run: bool) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    let (mut state, plan) = frame.into_parts();
    plan_in(&mut state, &plan, run).await
}

/// [`plan_of`], for a question taken apart: the plan of `plan` made in
/// `state`, which is told where the plan is not run.
async fn plan_in(state: &mut datafusion::execution::session_state::SessionState, plan: &datafusion::logical_expr::LogicalPlan, run: bool) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    if !run || matches!(plan, datafusion::logical_expr::LogicalPlan::Explain(_)) {
        state.config_mut().set_extension(Arc::new(bound::NotRun));
    }
    let _turn = still_asked::turn(state).await;
    let plan = still_asked::aside(|| state.optimize(plan))?;
    written::arranged(&plan, chains::Room::of(state))?;
    let made = still_asked::aside_of(state.query_planner().create_physical_plan(&plan, state)).await;
    made.map_err(|err| if wants_a_query_first(&err, &plan) { datafusion::error::DataFusionError::Plan(VALUE_OF_A_QUERY.to_string()) } else { err })
}

/// Told of a row of `values` with a query in the place of a value.
const VALUE_OF_A_QUERY: &str = "a query in the place of one value is not taken where the value is wanted before the question is run, as in a row of `values`: write `select (select ...)`, with `union all` between the rows";

/// Whether `err` is that `plan` has such a row. DataFusion works out the
/// rows of `values` as it makes a plan, before any query is run, and says of
/// a query's value that is wanted before it was run no more than that: so it
/// would of a plan of our making that asked for one too early, and then it is
/// no fault of the question's.
fn wants_a_query_first(err: &datafusion::error::DataFusionError, plan: &datafusion::logical_expr::LogicalPlan) -> bool {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::error::DataFusionError as E;
    use datafusion::logical_expr::{Expr, LogicalPlan};
    if !matches!(err.find_root(), E::Internal(said) if said.starts_with("ScalarSubqueryExpr evaluated before the subquery was executed")) {
        return false;
    }
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Values(rows) = node {
            found |= rows.values.iter().flatten().any(|value| value.exists(|part| Ok(matches!(part, Expr::ScalarSubquery(_)))).unwrap_or(false));
        }
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    found
}

/// Why a reader does not start with a table named `<workspace>.<table>`.
pub const DOTTED: &str = "a table the reader is started with is named by one word and is of the default workspace; the tables of a workspace are the catalog's, and are asked for as <workspace>.<table> without the reader being told of them";

/// What a question may take, and of which workspaces it may read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Within {
    /// It is given up once it has run this long.
    pub time: Option<Duration>,
    /// Rows of its answer beyond this many are left out, and the answer
    /// says so. The rows are not read: the question ends at the last it
    /// may have.
    pub rows: Option<usize>,
    /// The most bytes of its rows where they are gathered to be sent
    /// whole, as they are written: an answer of more is
    /// [`Unanswered::Size`].
    pub bytes: Option<usize>,
    /// The workspaces whose tables it may read, as its asker's token names
    /// them: none said, every one's. Its plan is held to them once it is
    /// made and before anything is read for it, whatever its words were
    /// taken to name ([`Engine::workspaces_asked`]): a plan that reads a
    /// table of another workspace is [`Unanswered::NotFor`]. A part of the
    /// question that is asked of another reader is asked with them, and held
    /// to them there.
    pub workspaces: Option<Arc<[String]>>,
}

/// What is said of a request for the plan of what is not a question that
/// reads rows.
pub const PLAN_OF_A_QUERY: &str = "EXPLAIN is of a question that reads rows (a SELECT), and of nothing else: not of SHOW, of DESCRIBE or of another EXPLAIN";

/// What is said of a statement that would say what tables there are. It would
/// say those of every workspace this reader has read to whoever asked, or name
/// a table where [`Engine::workspaces_asked`] does not look for one.
pub const SHOW_IS_OFF: &str = "SHOW is off: GET /api/v1/tables lists the tables there are, and DESCRIBE <table> gives a table's columns";

/// What is said of a question when a task that worked on it ended without
/// its result, as one that panicked does: why is in the reader's log.
pub const TASK_ENDED: &str = "a part of the reader's work on the question ended without its result, by a fault of the reader's own: the reader's log says what";

/// What is said of a question its asker's token is not for.
pub const NOT_FOR: &str = "the token is not for asking of every workspace the question names";

/// A plan reads a table of a workspace its asker may not ask of: what
/// [`Engine::asked`] says of it, known again by [`Unanswered::of`].
#[derive(Debug)]
struct NotFor;

impl std::fmt::Display for NotFor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(NOT_FOR)
    }
}

impl std::error::Error for NotFor {}

/// The table of the reader's that `provider` reads: itself, or the one it
/// was made to answer of.
fn table_read(provider: &dyn datafusion::catalog::TableProvider) -> Option<&LogsTable> {
    let of_attributes = || provider.downcast_ref::<Look>().or_else(|| provider.downcast_ref::<RowsUnder>().map(|rows| rows.look.as_ref())).map(|look| look.table.as_ref());
    provider.downcast_ref::<LogsTable>().or_else(of_attributes)
}

/// Whether `provider`, which is no table of the reader's, is known to read
/// no table at all. There are two such in a plan as a question is taken for
/// it: the rows `range` and `generate_series` make, and what a recursive
/// query calls itself by, whose rows are those of its own terms, which are
/// in the plan beside it. Any other is one that nobody has said this of.
fn reads_no_table(provider: &dyn datafusion::catalog::TableProvider) -> bool {
    use datafusion::{datasource::cte_worktable::CteWorkTable, functions_table::generate_series::GenerateSeriesTable};
    provider.is::<GenerateSeriesTable>() || provider.is::<CteWorkTable>()
}

/// The workspace of the table `named` in a question: what stands before the
/// table's own name, and the default one where nothing does.
fn workspace_named(named: &datafusion::common::TableReference) -> &str {
    named.schema().unwrap_or(siglake::server::DEFAULT_WORKSPACE)
}

/// What is put to the reader. Whichever it is, it is planned, held to its
/// asker's token, run and counted in one way.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Put<'a> {
    /// A question in SQL, with the values it names where they were sent
    /// beside it.
    Sql(Words<'a>),
    /// One about the keys or the values of a table's attributes.
    Attributes(&'a Arc<attributes::Asked>),
}

/// A question in SQL, as its words and the values they name.
impl<'a> From<Words<'a>> for Put<'a> {
    fn from(words: Words<'a>) -> Self {
        Put::Sql(words)
    }
}

/// Why a question was not answered.
#[derive(Debug)]
pub enum Unanswered {
    /// For the question itself: it does not parse, names what is not there,
    /// is no question, or asks what cannot be worked out of the rows, as a
    /// division by zero.
    Question(anyhow::Error),
    /// It names a table that is not there: the question may be right and
    /// asked of the wrong place, or before the table was made.
    Table(anyhow::Error),
    /// It ran as long as it might.
    Time(Duration),
    /// It needed more than the questions under way may hold together
    /// ([`Options::questions_memory_bytes`]).
    Memory(anyhow::Error),
    /// Its answer, which was to be sent whole, is of more bytes than the
    /// reader holds of such an answer ([`Within::bytes`]), which are these.
    /// Told as [`Unanswered::Memory`] is.
    Size(usize),
    /// The answering failed: the reader itself.
    Failed(anyhow::Error),
    /// The store did not give what was read from it, after as many tries
    /// as its client makes. Nothing is wrong with the question, and it may
    /// be answered when it is asked again.
    Store(anyhow::Error),
    /// The catalog could not be reached to find or to read a table the
    /// question names. Nothing is wrong with the question, and it may be
    /// answered in a moment.
    Away(anyhow::Error),
    /// Its plan reads a table of a workspace its asker may not ask of
    /// ([`Within::workspaces`]). Nothing was read for it.
    NotFor,
    /// It is a long question, and as many of those were being answered as
    /// may be at once for as long as one waits ([`lanes`]). Nothing was
    /// read for it but what making its plan read, and it may be answered
    /// when it is asked again.
    Busy(anyhow::Error),
    /// It asks for a part of another reader's question, and this reader
    /// does not answer the part as it was asked ([`shared`]): the reader
    /// that asks is of another build, the table is asked at a version the
    /// store no longer has or at another list of its files, or the plan
    /// has no place to cut. Nothing is wrong with the question, which one
    /// reader may answer.
    Part(anyhow::Error),
    /// It was asked of the reader's peers in parts ([`asking`]), and a part
    /// was lost when some of its rows had been worked into the answer
    /// already: the peer went away, or failed. Nothing is wrong with the
    /// question. Where nothing of the answer had been given, the reader
    /// asks it again of itself alone and its asker is told nothing of the
    /// part: so this is told of an answer that was being sent, in the last
    /// of its reply where the form has a place for that. Asked again, the
    /// question is answered without the peer.
    Peer(anyhow::Error),
}

impl std::fmt::Display for Unanswered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unanswered::Question(why) | Unanswered::Table(why) | Unanswered::Failed(why) | Unanswered::Store(why) | Unanswered::Memory(why) | Unanswered::Away(why) | Unanswered::Busy(why) | Unanswered::Part(why) | Unanswered::Peer(why) => write!(f, "{why:#}"),
            Unanswered::Time(limit) => write!(f, "the question was given up after {} ms, as long as it might take", limit.as_millis()),
            Unanswered::Size(most) => write!(f, "the answer is of more than {most} bytes of rows, the most the reader holds of one that it sends whole: ask for fewer rows or columns. One sent as its rows are read (Accept: application/x-ndjson) may be of any length, and the reader holds about four batches of it, of up to 8192 rows each, until they are taken"),
            Unanswered::NotFor => f.write_str(NOT_FOR),
        }
    }
}

impl std::error::Error for Unanswered {}

/// The names a question calls for rows and nowhere names as a table:
/// `generate_series` in `from generate_series(1, 10)`. A name is one of
/// them only if all of this is so:
///
/// - where it is called it is one word, unquoted, and names a function
///   that makes rows which the reader has (`functions`), by the very text
///   the planner looks the function up by;
/// - every place in the statement where a relation is named by it is such
///   a call. A relation is what DataFusion's own
///   `resolve_table_references` takes for one (the same hook of the same
///   visitor), and names are compared as the planner normalises them (its
///   own function): `"logs"`, `LOGS` and `logs` are one name here because
///   they are one table there.
///
/// So a table of the name beside the call (`from "range" a, range(1) b`),
/// or in a part of the statement that is read but never planned, keeps the
/// name a table's. A statement that is not a question or its `EXPLAIN` has
/// no such name. This reads the question's words: what its plan reads is
/// checked again once the plan is made, see [`Engine::asked`].
fn called_for_rows(statement: &datafusion::sql::parser::Statement, normalize: bool, functions: &dyn Fn(&str) -> bool) -> datafusion::error::Result<std::collections::HashSet<datafusion::common::TableReference>> {
    let (relations, calls) = relations_and_calls(statement, normalize, functions)?;
    Ok(calls.into_iter().filter(|(name, calls)| relations.get(name) == Some(calls)).map(|(name, _)| name).collect())
}

/// The names of [`called_for_rows`] by which the statement names no table
/// in any other way either: in `from range(1) a, "datafusion"."default"."range" b`
/// the name alone is only called, and the table of the default workspace
/// is named in full beside it. `catalog` and `schema` are what a name alone
/// is taken to be of. These are the names a schema is asked for that no
/// table need be found for: see [`only_called`].
fn only_called_for_rows(statement: &datafusion::sql::parser::Statement, normalize: bool, functions: &dyn Fn(&str) -> bool, catalog: &str, schema: &str) -> std::collections::HashSet<String> {
    use datafusion::common::TableReference;
    let Ok((relations, calls)) = relations_and_calls(statement, normalize, functions) else { return Default::default() };
    let the_same = |named: &TableReference, called: &TableReference| named != called && named.table() == called.table() && named.schema().is_none_or(|of| of == schema) && named.catalog().is_none_or(|of| of == catalog);
    let only = |called: &TableReference, calls: usize| relations.get(called) == Some(&calls) && !relations.keys().any(|named| the_same(named, called));
    calls.iter().filter(|(called, calls)| only(called, **calls)).map(|(called, _)| called.table().to_string()).collect()
}

/// How often each name stands in a statement where a relation is named,
/// and how often of those it is a call of a function there is: what
/// [`called_for_rows`] goes by.
#[allow(clippy::type_complexity)]
fn relations_and_calls(statement: &datafusion::sql::parser::Statement, normalize: bool, functions: &dyn Fn(&str) -> bool) -> datafusion::error::Result<(std::collections::HashMap<datafusion::common::TableReference, usize>, std::collections::HashMap<datafusion::common::TableReference, usize>)> {
    use datafusion::common::TableReference;
    use datafusion::sql::parser::Statement;
    use datafusion::sql::planner::object_name_to_table_reference;
    use datafusion::sql::sqlparser::ast::{ObjectName, ShowCreateObject, Statement as Sql, TableFactor, Visit, Visitor};
    use std::collections::HashMap;
    use std::ops::ControlFlow;
    struct Named<'a> {
        /// How often each name stands where a relation is named.
        relations: HashMap<TableReference, usize>,
        /// And how often of those it is a call of a function there is.
        calls: HashMap<TableReference, usize>,
        normalize: bool,
        functions: &'a dyn Fn(&str) -> bool,
    }
    impl Named<'_> {
        fn counted(counts: &mut HashMap<TableReference, usize>, name: &ObjectName, normalize: bool) -> ControlFlow<datafusion::error::DataFusionError> {
            match object_name_to_table_reference(name.clone(), normalize) {
                Ok(named) => {
                    *counts.entry(named).or_default() += 1;
                    ControlFlow::Continue(())
                }
                Err(err) => ControlFlow::Break(err),
            }
        }
    }
    impl Visitor for Named<'_> {
        type Break = datafusion::error::DataFusionError;

        fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<Self::Break> {
            Named::counted(&mut self.relations, relation, self.normalize)
        }

        // The name of a table in FROM is visited as a relation as well,
        // after this: a call is counted in both.
        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
            let TableFactor::Table { name, args: Some(_), .. } = factor else { return ControlFlow::Continue(()) };
            let [part] = name.0.as_slice() else { return ControlFlow::Continue(()) };
            let Some(word) = part.as_ident() else { return ControlFlow::Continue(()) };
            // As the planner looks the function up: by the word as written.
            if word.quote_style.is_some() || !(self.functions)(&word.to_string()) {
                return ControlFlow::Continue(());
            }
            Named::counted(&mut self.calls, name, self.normalize)
        }

        // The one relation `resolve_table_references` takes from a
        // statement itself.
        fn pre_visit_statement(&mut self, statement: &Sql) -> ControlFlow<Self::Break> {
            match statement {
                Sql::ShowCreate { obj_type: ShowCreateObject::Table | ShowCreateObject::View, obj_name } => Named::counted(&mut self.relations, obj_name, self.normalize),
                _ => ControlFlow::Continue(()),
            }
        }
    }
    let mut named = Named { relations: HashMap::new(), calls: HashMap::new(), normalize, functions };
    let mut statement = statement;
    let visited = loop {
        match statement {
            Statement::Statement(statement) => break statement.as_ref().visit(&mut named),
            Statement::Explain(explain) => statement = explain.statement.as_ref(),
            _ => return Ok(Default::default()),
        }
    };
    if let ControlFlow::Break(err) = visited {
        return Err(err);
    }
    let Named { relations, calls, .. } = named;
    Ok((relations, calls))
}

tokio::task_local! {
    /// The names the statement being planned only calls for rows
    /// ([`called_for_rows`]). The planner asks a schema for every name a
    /// statement has where a relation is named, a function's among them,
    /// before it knows which is which: a schema that would go to the
    /// catalog for a name says at once that it has no such table when the
    /// name is one of these ([`kept`]).
    static ONLY_CALLED: std::collections::HashSet<String>;
}

/// Whether the statement being planned by this task only calls `name` for
/// rows, and so names no table by it.
pub(crate) fn only_called(name: &str) -> bool {
    ONLY_CALLED.try_with(|called| called.contains(name)).unwrap_or(false)
}

/// Whether `cause` is the store's: what its client says when a request
/// failed, also where that was handed on as a failure of input and output.
fn of_the_store(cause: &(dyn std::error::Error + 'static)) -> bool {
    let within = |cause: &std::io::Error| cause.get_ref().is_some_and(|within| within.is::<object_store::Error>());
    cause.is::<object_store::Error>() || cause.downcast_ref::<std::io::Error>().is_some_and(within)
}

/// Whether `err` is that a table a statement names is not there, as
/// DataFusion says it of a name it looked for among the tables and did not
/// find: of a function that makes rows it says otherwise. The tables of
/// `information_schema` are not tables that might be there: asking for
/// them is refused as a question.
pub(crate) fn no_such_table(err: &datafusion::error::DataFusionError) -> bool {
    let datafusion::error::DataFusionError::Plan(what) = err.find_root() else { return false };
    let Some(name) = what.strip_prefix("table '").and_then(|rest| rest.split_once("' not found")).map(|(name, _)| name) else { return false };
    !name.split('.').any(|part| part.eq_ignore_ascii_case("information_schema"))
}

impl Unanswered {
    /// Whose doing a failure of DataFusion's is: the asker's when the
    /// question could not be read, planned or worked out; the reader's or
    /// the store's otherwise.
    /// As it is told to its asker. One who may not be told of every
    /// workspace (`whole`) is not told, of a refusal of memory, what every
    /// question holds together or the most they may: what its own asked
    /// for, and that there is no more.
    fn to_its_asker(self, whole: bool) -> Unanswered {
        match self {
            Unanswered::Memory(said) if !whole => Unanswered::Memory(anyhow::Error::msg(held::of_its_own(&format!("{said:#}")).to_string())),
            other => other,
        }
    }

    /// As it is told of a question whose values were sent apart: what the
    /// engine refuses of one is told with what each of them is
    /// ([`Words::said_of`]).
    fn asked_with(self, words: Words<'_>) -> Unanswered {
        match self {
            Unanswered::Question(said) if !words.values.is_empty() => Unanswered::Question(anyhow::Error::msg(words.said_of(format!("{said:#}")))),
            other => other,
        }
    }

    fn of(err: datafusion::error::DataFusionError) -> Unanswered {
        use arrow::error::ArrowError;
        use datafusion::error::DataFusionError as E;
        let askers = match err.find_root() {
            E::SQL(..) | E::Plan(..) | E::SchemaError(..) | E::NotImplemented(..) | E::Execution(..) => true,
            E::ArrowError(arrow, _) => matches!(
                arrow.as_ref(),
                ArrowError::CastError(_) | ArrowError::ParseError(_) | ArrowError::DivideByZero | ArrowError::ArithmeticOverflow(_) | ArrowError::InvalidArgumentError(_) | ArrowError::ComputeError(_)
            ),
            _ => false,
        };
        // What it says of itself names what it was caused by: once, where
        // the chain of causes would say it again.
        let said = anyhow::Error::msg(err.to_string());
        let causes = || std::iter::successors(Some(&err as &(dyn std::error::Error + 'static)), |cause| cause.source());
        if causes().any(|cause| cause.is::<NotFor>()) {
            return Unanswered::NotFor;
        }
        // A part that a peer gave some of and not all, in words that name
        // the peer.
        if let Some(lost) = causes().find_map(|cause| cause.downcast_ref::<asking::Lost>()) {
            return Unanswered::Peer(anyhow::Error::msg(lost.to_string()));
        }
        // A part of another reader's question that is not answered as it
        // was asked, in the refusal's own words.
        if let Some(refused) = causes().find_map(|cause| cause.downcast_ref::<shared::Refused>()) {
            return Unanswered::Part(anyhow::Error::msg(refused.to_string()));
        }
        // A task that ended without its result, as one that panicked does:
        // what it says of itself is the panic's own words, which are the
        // reader's to read and not the asker's.
        if matches!(err.find_root(), E::ExecutionJoin(..)) || causes().any(|cause| cause.is::<tokio::task::JoinError>()) {
            eprintln!("a question failed by a fault of the reader's own: {said}");
            return Unanswered::Failed(anyhow::Error::msg(TASK_ENDED));
        }
        if let Some(refused) = causes().find_map(|cause| cause.downcast_ref::<asked::Refused>()) {
            let said = anyhow::Error::msg(refused.to_string());
            return match refused {
                asked::Refused::Memory(_) => Unanswered::Memory(said),
                asked::Refused::Question(_) => Unanswered::Question(said),
            };
        }
        if causes().any(|cause| cause.is::<siglake::catalog::Away>()) {
            return Unanswered::Away(said);
        }
        if causes().any(of_the_store) {
            return Unanswered::Store(said);
        }
        if matches!(err.find_root(), E::ResourcesExhausted(..)) {
            // A refusal the pool worded lists who holds the most memory,
            // other askers' operators among them: the reader's pool says
            // its own words in their place ([`held::Watched`]), and one
            // that reached here some other way is said in fixed words and
            // kept for the log.
            if held::names_others(&said.to_string()) {
                eprintln!("a question is given up for memory: {said}");
                return Unanswered::Memory(anyhow::Error::msg(held::NO_MORE));
            }
            return Unanswered::Memory(said);
        }
        let too_much = match err.find_root() {
            E::ArrowError(arrow, _) => too_much_text(arrow),
            // One column of a row group, of a file that does not say which of its rows are the long ones.
            E::ParquetError(parquet) => parquet.to_string().contains(TOO_MUCH_READ),
            // As some functions say it that put text together.
            E::Execution(said) => said.ends_with("offset overflow"),
            _ => false,
        };
        if too_much {
            return Unanswered::Memory(anyhow::Error::msg(format!("{TOO_MUCH_TEXT} ({said})")));
        }
        if no_such_table(&err) {
            return Unanswered::Table(said);
        }
        if let E::Internal(own) = err.find_root() {
            if let Some((_, words)) = SAID_AS_ITS_OWN.iter().find(|(says, _)| says(own)) {
                return Unanswered::Question(anyhow::Error::msg(if words.is_empty() { own.clone() } else { words.to_string() }));
            }
        }
        match askers {
            true => Unanswered::Question(said),
            false => Unanswered::Failed(said),
        }
    }
}

/// Whether what DataFusion says as of a fault of its own is of a question's
/// fault, by its words, and what the asker is told: its words without what
/// it adds of where to report it, or, where those are of its insides, others.
/// Each was met by a question that is at fault however it is asked again,
/// and is said in one place of DataFusion's, of nothing but what the
/// question gave: the types of the sides of its `between`; its stride; the
/// place it asks `nth_value` for; the map it asks the most or the least of.
/// An error of its own that is not one of these stays a failure of the
/// reader's.
type Says = fn(&str) -> bool;
const SAID_AS_ITS_OWN: [(Says, &str); 4] = [
    (|said| said.starts_with("Failed to coerce types ") && said.ends_with(" in BETWEEN expression"), ""),
    (|said| said.strip_prefix("array_slice got invalid stride: ").is_some_and(|stride| stride.parse::<i64>().is_ok()), ""),
    (|said| said.ends_with("Nth value indices are 1 based. 0 is invalid index"), "nth_value counts from 1 at the first value, or from -1 at the last: there is none at 0"),
    (|said| said.starts_with("Min/Max accumulator not implemented for type Map("), "min and max want values that have an order, and those of a map have none: ask for one of its entries (`max(m['key'])`)"),
];

/// Told of a question that failed because a step of it put more text into one
/// column of a batch than its 2 GiB ([`too_much_text`]).
const TOO_MUCH_TEXT: &str = "a step of the question had more than 2 GiB of text to hold in one column at one time, which is more than it can: ask for fewer rows, or for less of each";

/// What Parquet's reader says where the rows it reads at one time hold more
/// of a column than that.
const TOO_MUCH_READ: &str = "index overflow decoding byte array";

/// Whether `why` is that a column of a batch came to more text than its
/// offsets can tell apart, 2 GiB.
///
/// Which rows go into a batch is the reader's doing: a step that puts the
/// lists of `array_agg` together, or the rows a thread is to be given, asks
/// no one how long they are. So it is said as the refusal of memory it is.
/// A function that is asked for a text of more than that, as
/// `repeat('x', 3000000000)` is, refuses in words of its own, which are of
/// the question. The one text that cannot be told from a batch is what
/// `a || b` makes: Arrow says the same of either.
fn too_much_text(why: &arrow::error::ArrowError) -> bool {
    use arrow::error::ArrowError;
    match why {
        ArrowError::OffsetOverflowError(_) => true,
        ArrowError::ArithmeticOverflow(said) => said.ends_with("offset overflow"),
        ArrowError::ParquetError(said) => said.contains(TOO_MUCH_READ),
        ArrowError::ComputeError(said) => said.starts_with("Failed to concatenate column") && said.contains("ffset overflow"),
        _ => false,
    }
}

/// Told why a question has no answer the moment the reader knows it,
/// where its reply then waits for what the question held to be given back
/// ([`held::Mine::back`]): whoever watches the question's time meanwhile
/// tells a failure already known as itself.
pub(crate) type Told = Arc<dyn Fn(&Unanswered) + Send + Sync>;

impl Unanswered {
    /// The same said again, its kind and its words: for whoever tells it
    /// in the place of the one that holds it ([`Told`]).
    pub(crate) fn again(&self) -> Unanswered {
        let said = || anyhow::Error::msg(self.to_string());
        match self {
            Unanswered::Question(_) => Unanswered::Question(said()),
            Unanswered::Table(_) => Unanswered::Table(said()),
            Unanswered::Memory(_) => Unanswered::Memory(said()),
            Unanswered::Failed(_) => Unanswered::Failed(said()),
            Unanswered::Store(_) => Unanswered::Store(said()),
            Unanswered::Away(_) => Unanswered::Away(said()),
            Unanswered::Part(_) => Unanswered::Part(said()),
            Unanswered::Peer(_) => Unanswered::Peer(said()),
            Unanswered::Time(limit) => Unanswered::Time(*limit),
            Unanswered::Size(most) => Unanswered::Size(*most),
            Unanswered::NotFor => Unanswered::NotFor,
            // With when to ask again, which is told with it.
            Unanswered::Busy(full) => Unanswered::Busy(match full.downcast_ref::<lanes::Full>() {
                Some(full) => anyhow::Error::new(*full),
                None => said(),
            }),
        }
    }

    /// What went wrong, for a caller that does not tell the kinds apart.
    fn said(self) -> anyhow::Error {
        match self {
            Unanswered::Question(err) | Unanswered::Table(err) | Unanswered::Failed(err) | Unanswered::Store(err) | Unanswered::Memory(err) | Unanswered::Away(err) | Unanswered::Busy(err) | Unanswered::Part(err) | Unanswered::Peer(err) => err,
            why @ (Unanswered::Time(_) | Unanswered::Size(_) | Unanswered::NotFor) => anyhow::anyhow!("{why}"),
        }
    }

    /// A failure that is not DataFusion's: the reader's or the store's,
    /// unless it is the catalog that could not be reached.
    pub(crate) fn failed(err: anyhow::Error) -> Unanswered {
        if err.chain().any(|cause| cause.is::<tokio::task::JoinError>()) {
            eprintln!("a question failed by a fault of the reader's own: {err:#}");
            return Unanswered::Failed(anyhow::Error::msg(TASK_ENDED));
        }
        match siglake::catalog::away(&err) {
            true => Unanswered::Away(err),
            false if err.chain().any(|cause| cause.is::<held::NoRoom>()) => Unanswered::Memory(err),
            false if err.chain().any(of_the_store) => Unanswered::Store(err),
            false => Unanswered::Failed(err),
        }
    }
}

/// What is known of a question when its rows begin to be read.
struct Begun {
    /// The tables its plan scans, by the names the reader keeps them under
    /// ([`Engine::scanned`]): what its figures say of tables is of these.
    /// Held until it has ended: a table that a question holds is not let
    /// go of ([`kept::Registry::let_go`]), and a plan that runs finds the
    /// table's store for as long as the table is held
    /// ([`provider::Registered`]). Let go of before the question is told to
    /// have ended, which is when tables are let go of.
    tables: Vec<(String, Arc<LogsTable>)>,
    /// Dropped with this, which is when the question has ended, however
    /// it ended: the reader then lets go of what it does not keep between
    /// questions ([`settle::Ended`]).
    #[allow(dead_code)]
    ended: settle::Ended,
    /// The reader's sums before it, and what had been counted of each table
    /// its plan scans when it was first found to ([`Begun::scans`]).
    before: Value,
    /// When it began: before anything was done for it, [`Engine::begin`]
    /// included.
    started: Instant,
    /// How long beginning took, which is before anything of the question
    /// is read: what the reader lets go of there and what it counts.
    beginning: Duration,
    /// Until the tables' versions were read, the question was held as
    /// DataFusion first holds it, and its plan was made.
    loaded: Duration,
    framed: Duration,
    planned: Duration,
    /// How often it was begun again for a table that had moved on.
    again: u64,
    /// Whether its asker may be told what the whole reader did meanwhile:
    /// one whose token is for every workspace, or a reader without tokens.
    whole: bool,
    /// What the question holds of the scans' room, whichever of its scans
    /// holds it, with what its plan was planned to read
    /// ([`parquet_io::RoomShare`]); and of that, what of each table its plan
    /// scans, in their order: files, row groups, rows, bytes, and the
    /// bytes at the most.
    share: Arc<parquet_io::RoomShare>,
    to_read: Vec<[u64; 5]>,
    /// The question, as its scans and its reads of the store know it:
    /// what was read for it, and whether it was a long one.
    question: Option<Arc<lanes::Question>>,
    /// How it was asked of the reader's peers in parts, where it was
    /// ([`asking`]).
    divided: Option<Arc<asking::Divided>>,
    /// It was asked of the peers in parts, a part was lost, and it was
    /// asked again of this reader alone.
    alone: bool,
}

impl Begun {
    /// Its plan scans `tables`, and nothing of them has been read for it
    /// but their versions, which no figure of a question counts: they are
    /// held from here on, and its figures of them counted from here. Of a
    /// question begun again they stay counted from the first time.
    fn scans(&mut self, tables: &[(String, Arc<LogsTable>)]) {
        for (name, table) in tables {
            if self.before["tables"].get(name).is_none() {
                table.indexes.work.take_longest();
                self.before["tables"][name] = Engine::counted(table);
            }
        }
        self.tables = tables.to_vec();
    }
}

/// What an answer's `stats` say in place of the figures left out of them
/// (`left_out`), to an asker whose token is not for every workspace.
pub const STATS_LEFT_OUT: &str = "what the reader asked of the store while the question ran, and its slowest lookups: they count every asker's questions, and are for a token for every workspace";

/// A question answered a batch at a time: see [`Engine::rows_within`].
pub struct Rows {
    pub columns: Vec<String>,
    /// The columns' types, as the batches have them.
    pub schema: arrow::datatypes::SchemaRef,
    /// Let go once the answer has ended, been cut or failed.
    stream: Option<datafusion::execution::SendableRecordBatchStream>,
    /// What the stream gave first, where that was waited for before the
    /// answer was begun (a question asked in parts,
    /// [`Engine::rows_within`]): given before anything more is read.
    first: Option<Option<datafusion::error::Result<RecordBatch>>>,
    /// The question as it is watched: its rows are read as its work.
    watched: Arc<given_up::Question>,
    /// The rows it may still give, when there is a most.
    left: Option<usize>,
    /// When it is given up, and how long that was from its beginning.
    until: Option<(tokio::time::Instant, Duration)>,
    /// The answer has more rows than it might give.
    pub truncated: bool,
    /// The rows given so far.
    pub rows: usize,
    begun: Begun,
    /// The question's hold on what it is counted to hold: waited for when
    /// the reading is let go of ([`held::Mine::back`]).
    mine: held::Mine,
    /// Why there is no answer, kept while what the question held is waited
    /// for: a caller that lets go of [`Rows::next`] in that wait and asks
    /// again is told it then.
    failed: Option<Unanswered>,
    /// Told why there is no answer when it is known, before that wait.
    told: Option<Told>,
    /// What the question is counted to hold beside its plan
    /// ([`Rows::asks_beside`]). Let go of before what it held is waited for.
    beside: Option<datafusion::execution::memory_pool::MemoryReservation>,
}

impl Rows {
    /// The question is to hold `bytes` beside what its plan holds, for what
    /// its caller makes of its rows until that is sent: in all, whatever
    /// was said before. `Err`: it may hold no more.
    pub(crate) fn asks_beside(&mut self, bytes: usize) -> Result<(), Unanswered> {
        self.beside().try_resize(bytes).map_err(Unanswered::of)
    }

    /// It holds so much beside, which is there: counted, and not asked for.
    pub(crate) fn holds_beside(&mut self, bytes: usize) {
        self.beside().resize(bytes);
    }

    fn beside(&mut self) -> &mut datafusion::execution::memory_pool::MemoryReservation {
        let pool = &self.mine.env().memory_pool;
        self.beside.get_or_insert_with(|| datafusion::execution::memory_pool::MemoryConsumer::new("what is made of the rows until it is sent").register(pool))
    }

    /// The next rows of the answer, never none of them. `None` once it has
    /// ended or been cut at the most rows it might give; after a failure
    /// too, which is given once.
    pub async fn next(&mut self) -> Option<Result<RecordBatch, Unanswered>> {
        use futures::StreamExt;
        loop {
            // Why there is no answer is said once what the question held
            // has been given back: see [`held::Mine::back`].
            if self.failed.is_some() {
                self.given_up().await;
                return self.failed.take().map(Err);
            }
            let stream = self.stream.as_mut()?;
            let next = match (self.first.take(), self.until) {
                // What was read before the answer was begun.
                (Some(first), _) => Ok(first),
                // Rows that are ready are given without the clock being
                // looked at by the wait for them: so it is looked at here.
                (None, Some((at, limit))) if tokio::time::Instant::now() >= at => Err(Unanswered::Time(limit)),
                (None, Some((at, limit))) => tokio::time::timeout_at(at, self.watched.or_over(async { Ok(stream.next().await) })).await.unwrap_or(Err(Unanswered::Time(limit))),
                (None, None) => self.watched.or_over(async { Ok(stream.next().await) }).await,
            };
            let batch = match next.and_then(|next| next.transpose().map_err(Unanswered::of)) {
                Ok(Some(batch)) => batch,
                Err(why @ Unanswered::Time(_)) => {
                    self.stream = None;
                    return Some(Err(why));
                }
                Err(why) => {
                    self.stream = None;
                    let why = why.to_its_asker(self.begun.whole);
                    if let Some(told) = &self.told {
                        told(&why);
                    }
                    self.failed = Some(why);
                    continue;
                }
                Ok(None) => {
                    self.stream = None;
                    return None;
                }
            };
            if batch.num_rows() == 0 {
                continue;
            }
            if let Some(left) = self.left {
                if batch.num_rows() > left {
                    // Letting the stream go ends the reading for it.
                    (self.stream, self.truncated, self.left) = (None, true, Some(0));
                    self.rows += left;
                    return (left > 0).then(|| Ok(batch.slice(0, left)));
                }
                self.left = Some(left - batch.num_rows());
            }
            self.rows += batch.num_rows();
            return Some(Ok(batch));
        }
    }

    /// What answering took so far, as [`Answer::stats`] has it.
    pub fn stats(&self, engine: &Engine) -> Value {
        engine.stats(&self.begun)
    }

    /// Let go of the reading for an answer that will not be given, as one
    /// is that cannot be put in the form asked for, and wait for what the
    /// question held to be given back ([`held::Mine::back`]). Not for a
    /// question whose time is over, which is told so at once. Once that
    /// wait has run to its end it is not begun again, whoever asks.
    pub async fn given_up(&mut self) {
        (self.stream, self.beside) = (None, None);
        self.mine.back(self.until.map(|(at, _)| at)).await;
    }
}

/// The rows of an answer as they are written, and no more of them than
/// `most` bytes: what would go past that is not taken, and `past` is set.
/// In pieces, since one text that grows is held twice each time it moves,
/// and at that while the rows are being read.
struct Text {
    written: Vec<Vec<u8>>,
    bytes: usize,
    most: usize,
    past: bool,
}

impl Text {
    /// How many bytes more there may be.
    fn room(&self) -> usize {
        self.most - self.bytes
    }
}

impl std::io::Write for Text {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.past |= bytes.len() > self.room();
        if self.past {
            return Err(std::io::Error::other("more than an answer may be"));
        }
        if self.written.last().is_none_or(|last| last.capacity() - last.len() < bytes.len()) {
            self.written.push(Vec::with_capacity(bytes.len().max(self.bytes.min(1 << 20))));
        }
        self.written.last_mut().expect("there is one now").extend_from_slice(bytes);
        self.bytes += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// `column` as JSON is of no fewer bytes than this: its texts, what stands
/// in lists, structs and maps among them, and one for each value of a list.
/// A text that is held once and stands in many places is as many.
fn texts(column: &dyn arrow::array::Array) -> usize {
    use arrow::array::AsArray;
    use arrow::datatypes::DataType;
    fn of<'a>(texts: impl Iterator<Item = Option<&'a (impl AsRef<[u8]> + ?Sized + 'a)>>) -> usize {
        texts.flatten().map(|text| text.as_ref().len()).sum()
    }
    fn from_to<O: arrow::array::OffsetSizeTrait>(values: &arrow::array::ArrayRef, offsets: &[O]) -> arrow::array::ArrayRef {
        let (from, to) = (offsets[0].as_usize(), offsets[offsets.len() - 1].as_usize());
        values.slice(from, to - from)
    }
    let list = |values: &dyn arrow::array::Array| values.len() + texts(values);
    // What a null has under it is not written.
    if let Some(nulls) = column.nulls().filter(|nulls| nulls.null_count() > 0 && column.data_type().is_nested()) {
        return nulls.valid_slices().map(|(from, to)| texts(&column.slice(from, to - from))).sum();
    }
    match column.data_type() {
        DataType::Utf8 => of(column.as_string::<i32>().iter()),
        DataType::LargeUtf8 => of(column.as_string::<i64>().iter()),
        DataType::Utf8View => of(column.as_string_view().iter()),
        DataType::Binary => of(column.as_binary::<i32>().iter()),
        DataType::LargeBinary => of(column.as_binary::<i64>().iter()),
        DataType::BinaryView => of(column.as_binary_view().iter()),
        DataType::Dictionary(..) => {
            let kept = column.as_any_dictionary();
            if kept.values().is_empty() {
                return 0;
            }
            kept.normalized_keys().into_iter().enumerate().filter(|(row, _)| column.is_valid(*row)).map(|(_, key)| texts(&kept.values().slice(key, 1))).sum()
        }
        DataType::Struct(fields) => fields.iter().zip(column.as_struct().columns()).map(|(field, values)| (values.len() - values.logical_null_count()) * field.name().len() + texts(values)).sum(),
        DataType::List(_) => list(&from_to(column.as_list::<i32>().values(), column.as_list::<i32>().value_offsets())),
        DataType::LargeList(_) => list(&from_to(column.as_list::<i64>().values(), column.as_list::<i64>().value_offsets())),
        DataType::Map(..) => [column.as_map().keys(), column.as_map().values()].map(|of| texts(&from_to(of, column.as_map().value_offsets()))).iter().sum(),
        DataType::FixedSizeList(..) => list(column.as_fixed_size_list().values()),
        DataType::ListView(_) => (0..column.len()).map(|row| list(&column.as_list_view::<i32>().value(row))).sum(),
        DataType::LargeListView(_) => (0..column.len()).map(|row| list(&column.as_list_view::<i64>().value(row))).sum(),
        _ => 0,
    }
}

/// The rows of `stream` written as a list of JSON objects, how many they
/// are, and whether they were cut at the most of them: no more than are
/// `within` what the question may take, which it `began` to.
///
/// Each batch is written when it has been read, and let go of: an answer is
/// held as its text and nowhere beside it. The text is what is counted,
/// since nothing else says how long the answer is: a value kept once for
/// many rows is written in each of them, and so is every column's name.
/// Where it would be more than it may the reading ends, and what was
/// written is let go of.
async fn gathered(stream: datafusion::execution::SendableRecordBatchStream, within: &Within, began: Instant) -> Result<(Vec<Vec<u8>>, usize, bool), Unanswered> {
    use futures::StreamExt;
    let most = within.bytes.unwrap_or(usize::MAX);
    let mut writer = arrow::json::ArrayWriter::new(Text { written: Vec::new(), bytes: 0, most, past: false });
    let unwritten = |past: bool, err: arrow::error::ArrowError| if past { Unanswered::Size(most) } else { Unanswered::Failed(err.into()) };
    let (mut stream, mut have, mut truncated) = (Some(stream), 0usize, false);
    while let Some(reading) = &mut stream {
        let Some(batch) = reading.next().await else { break };
        let mut batch = batch.map_err(Unanswered::of)?;
        if let Some(most) = within.rows.filter(|most| have + batch.num_rows() > *most) {
            batch = batch.slice(0, most - have);
            // Letting the stream go ends the reading for it.
            (stream, truncated) = (None, true);
        }
        have += batch.num_rows();
        forms::as_text_may(&batch, true)?;
        // Rows whose texts alone are too many bytes are not begun with: the
        // writer makes a row whole before it gives any of it. A look at the
        // batch's own memory says of nearly every batch that it is none. But
        // a list of one text many times over takes little, however long.
        let room = writer.get_ref().room();
        if (batch.get_array_memory_size() > room || batch.columns().iter().any(|column| column.data_type().is_nested())) && batch.columns().iter().map(|column| texts(column)).sum::<usize>() > room {
            return Err(Unanswered::Size(most));
        }
        writer.write(&batch).map_err(|err| unwritten(writer.get_ref().past, err))?;
        // Writing takes time, which is the question's, and rows that are
        // ready are given without anyone looking at the clock.
        if let Some(limit) = within.time.filter(|limit| began.elapsed() > *limit) {
            return Err(Unanswered::Time(limit));
        }
    }
    writer.finish().map_err(|err| unwritten(writer.get_ref().past, err))?;
    Ok((writer.into_inner().written, have, truncated))
}

impl Answer {
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Its rows as they were written, in one piece.
    pub(crate) fn rows_written(&self) -> Vec<u8> {
        self.written.concat()
    }

    /// The reply the HTTP endpoint gives.
    pub fn to_json(&self) -> Result<String> {
        let before = format!(r#"{{"columns":{},"row_count":{},"truncated":{},"stats":{},"rows":"#, json!(self.columns), self.rows, self.truncated, self.stats);
        let mut reply = Vec::with_capacity(before.len() + self.written.iter().map(Vec::len).sum::<usize>() + 1);
        reply.extend_from_slice(before.as_bytes());
        self.written.iter().for_each(|piece| reply.extend_from_slice(piece));
        reply.push(b'}');
        Ok(String::from_utf8(reply)?)
    }
}

/// A table a question may name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    /// How a question names it: `workspace.table` for a table of the
    /// catalog, and the name alone for one the reader was started with.
    pub name: String,
    pub workspace: String,
    pub table: String,
}

/// Of the row groups a reader's scans are reading ([`Engine::scans_memory`]).
#[derive(Debug, Clone, Copy)]
pub struct ScansHeld {
    /// The bytes room is taken for now, the most there is room for, and the
    /// most taken at once since the reader started.
    pub held: u64,
    pub most: u64,
    pub peak: u64,
    /// How many row groups waited for room, and for how many seconds
    /// together.
    pub waited: (u64, f64),
    /// The bytes no row group has been given, and the row groups that wait
    /// for some now.
    pub free: u64,
    pub waiting: usize,
    /// The bytes of memory the reader holds past which no row group is
    /// started while another is read (0: no such mark), how many waited
    /// for it to hold less, and for how many seconds together.
    pub high: u64,
    pub eased: (u64, f64),
}

pub struct Engine {
    ctx: SessionContext,
    reads: Arc<Reads>,
    /// The tables it was started with, and those found in a catalog since.
    registry: Arc<Registry>,
    /// The names of the tables it was started with.
    started_with: Vec<String>,
    /// The catalog a question's `namespace.table` is found in, with one.
    catalog: Option<Arc<siglake::catalog::Catalog>>,
    started: Instant,
    /// What questions have read of the tables' files, kept for later ones.
    slices: Option<Arc<Slices>>,
    /// What outlives a question of what it read of the tables' files, and
    /// the letting go of the rest when a question has ended.
    settling: Arc<settle::Settling>,
    /// Set once [`Engine::read_tables`] has read every table.
    tables_read: std::sync::atomic::AtomicBool,
    /// The threads the store's requests run on, when they have their own.
    io: Option<tokio::runtime::Runtime>,
    /// What the questions under way hold together, the most they may and
    /// the most they have.
    held: Arc<held::Watched>,
    /// See [`Options::best_groups`].
    best_groups: usize,
    /// The questions let go of that hold something of it still.
    gone: Arc<held::Gone>,
    /// What gives questions up as the process comes near the most memory it
    /// may hold, whatever was counted ([`given_up`]).
    watch: Arc<given_up::Watch>,
    /// Those that wait for memory that others hold ([`turns`]).
    turns: turns::Turns,
    /// What a step asks before it makes much ([`asked`]).
    left: Arc<asked::Left>,
    /// The room the scans have for the row groups they are reading, where
    /// it is bounded.
    scan_room: Option<Arc<parquet_io::ScanRoom>>,
    /// What the versions kept for parts of questions hold, over all tables.
    versions_for_parts: Arc<provider::KeptForParts>,
    /// Its long questions and the others ([`lanes`]).
    lanes: Arc<lanes::Lanes>,
    /// The readers it asks for the parts of its questions, once it is told
    /// of them ([`Engine::asks_parts`]): until then, and for a reader that
    /// never is, every question is its own.
    asks: std::sync::OnceLock<Arc<asking::Asks>>,
    /// For a test of the plan's check by itself: a question's words are
    /// taken to name no workspace.
    #[cfg(test)]
    pub(crate) words_unread: std::sync::atomic::AtomicBool,
    /// For a test of what a question's time is counted from: beginning a
    /// question takes this long more.
    #[cfg(test)]
    pub(crate) slow_to_begin: std::sync::Mutex<Option<Duration>>,
    /// For a test of the words' check by itself: a plan is taken to read
    /// of no workspace its asker may not ask of.
    #[cfg(test)]
    pub(crate) plan_unread: std::sync::atomic::AtomicBool,
    /// For a test of what is told of a fault of the reader's own: what is
    /// asked of the reader panics as its work begins.
    #[cfg(test)]
    pub(crate) faults: std::sync::atomic::AtomicBool,
    /// For a test of a reply that waits for what its question holds: each
    /// question holds this many bytes from its beginning, until this long
    /// after the reader has let go of it, as a task of it does that is
    /// slow to end.
    #[cfg(test)]
    pub(crate) held_after: std::sync::Mutex<Option<(usize, Duration)>>,
    /// For the same: told so, one task that holds a question's bytes so
    /// gives them back without waiting any longer.
    #[cfg(test)]
    pub(crate) held_no_longer: Arc<tokio::sync::Notify>,
    /// For a test of what a table's store is made with.
    #[cfg(test)]
    pub(crate) maker: Arc<Maker>,
}

/// What a reader makes a table with: its settings, what its tables share,
/// and where their stores are registered.
pub(crate) struct Maker {
    options: Options,
    reads: Arc<Reads>,
    slices: Option<Arc<Slices>>,
    /// The dictionary blocks its tables keep, all of them together.
    dictionaries: Arc<index::DictionaryBlocks>,
    store_options: StoreOptions,
    env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    /// The room its tables' scans share for the row groups they read.
    room: Option<Arc<parquet_io::ScanRoom>>,
    /// And the room for the versions of them that are kept for parts of
    /// questions.
    versions_for_parts: Arc<provider::KeptForParts>,
    /// How many tables it has made: each has a store address of its own.
    made: std::sync::atomic::AtomicUsize,
    /// The store of the first table found in each bucket, whose client the
    /// others there are read with ([`Maker::store_in`]).
    buckets: std::sync::Mutex<std::collections::HashMap<String, Store>>,
}

impl Maker {
    /// The store of the table at `location`.
    pub(crate) fn store(&self, location: &str) -> Result<Store> {
        let spec: SinkSpec = location.parse()?;
        Store::open_with(&spec, &self.options.region, &self.store_options)?.with_context(|| format!("{location} is not a table location"))
    }

    /// The store of the table at `location` that `catalog` keeps as `name`:
    /// with the client of the other tables of its bucket that were found
    /// so. With one of its own each table would hold a client's memory and
    /// begin with connections of its own, the first question about it
    /// waiting for them, and a reader finds many tables and lets go of many.
    pub(crate) fn store_in(&self, location: &str, catalog: &Arc<siglake::catalog::Catalog>, name: &siglake::catalog::TableName) -> Result<Store> {
        let store = match location.parse()? {
            SinkSpec::S3 { bucket, prefix } => self.of_bucket(location, format!("s3://{bucket}"), prefix)?,
            SinkSpec::Gcs { bucket, prefix } => self.of_bucket(location, format!("gs://{bucket}"), prefix)?,
            SinkSpec::Null | SinkSpec::Local(_) => self.store(location)?,
        };
        Ok(store.in_catalog(catalog.clone(), name.clone()))
    }

    fn of_bucket(&self, location: &str, bucket: String, prefix: String) -> Result<Store> {
        let mut buckets = self.buckets.lock().expect("the buckets' stores");
        if let Some(first) = buckets.get(&bucket) {
            return Ok(Store { url: format!("{bucket}/{prefix}"), prefix, ..first.clone() });
        }
        let store = self.store(location)?;
        buckets.insert(bucket, store.clone());
        Ok(store)
    }

    /// The table of `shape` in `store`. Nothing of it is read yet.
    pub(crate) fn make(&self, store: Store, shape: siglake::batch::Shape) -> Result<Arc<LogsTable>> {
        let (options, reads, slices) = (&self.options, &self.reads, &self.slices);
        let i = self.made.fetch_add(1, Relaxed);
        let second_after = (options.second_request_ms > 0).then(|| std::time::Duration::from_millis(options.second_request_ms));
        let counted: Arc<dyn ObjectStore> = Arc::new(Counted::new(store.store.clone(), reads.clone()).with_second_after(second_after).with_second_share(options.second_request_share).with_second_sooner(options.second_request_percent).with_pace(Some(options.store_bytes_a_second), options.store_burst_bytes).with_at_once(options.gets_at_once));
        let (plain, store_at) = (store.clone(), store.url.clone());
        let store = Store { store: counted.clone(), ..store };
        let url = ObjectStoreUrl::parse(format!("siglake://table{i}"))?;
        let registered = Registered::of(self.env.object_store_registry.clone(), url.clone(), counted);
        let table = Arc::new(LogsTable::new(
            store,
            plain,
            url,
            shape,
            Arc::new(
                match (options.block_characters, options.own_terms, options.index_runs) {
                    (true, true, false) => Indexes::new(options.index_tail_bytes),
                    (false, true, false) => Indexes::new(options.index_tail_bytes).without_block_characters(),
                    (true, false, false) => Indexes::new(options.index_tail_bytes).without_own_terms(),
                    (false, false, false) => Indexes::new(options.index_tail_bytes).without_block_characters().without_own_terms(),
                    (true, true, true) => Indexes::new(options.index_tail_bytes).in_runs(),
                    (false, true, true) => Indexes::new(options.index_tail_bytes).without_block_characters().in_runs(),
                    (true, false, true) => Indexes::new(options.index_tail_bytes).without_own_terms().in_runs(),
                    (false, false, true) => Indexes::new(options.index_tail_bytes).without_block_characters().without_own_terms().in_runs(),
                }
                .opening(match options.index_first {
                    Some(true) => index::Open::First,
                    Some(false) => index::Open::Whole,
                    None => index::Open::FirstPast(options.index_first_past_bytes),
                })
                .at(&store_at)
                .sharing_dictionary_blocks(self.dictionaries.clone())
                .keeping_slices(slices.clone())
                .counting(self.env.memory_pool.clone()),
            ),
            Arc::new({
                let footers = Footers::new(options.footer_hint_bytes);
                let footers = if options.column_index { footers } else { footers.without_column_index() };
                let footers = if options.whole_footers { footers } else { footers.compact(parquet_io::narrowing_leaves(&shape.schema(), shape.text_column().0)) };
                footers.keeping_slices(slices.clone()).keeping_ranges_up_to(options.storage_cache_range_bytes)
            }),
            Arc::new(pack::Packs::new().keeping_slices(slices.clone())),
            ScanOptions { room: self.room.clone(), predicate_cache: options.predicate_cache_bytes, term_packs: options.term_packs && options.own_terms, tallies: options.tallies, index_tails: options.index_tails, partitions: options.scan_partitions, batch_text: options.batch_text_bytes, best_groups: options.best_groups, lookups: options.lookups, file_list: options.file_list, severity: options.severity_index, row_group_times: options.row_group_times, page_times: options.page_times, read_times: options.read_times, read_times_from: options.read_times_from_bytes, first_list: options.first_list, footers_ahead: options.footers_ahead, minute_ranges: options.minute_ranges, versions_for_parts: self.versions_for_parts.clone() },
        ).registered(registered));
        Ok(table)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        if let Some(io) = self.io.take() {
            joined::end(io, joined::WITHIN);
        }
    }
}

impl Engine {
    /// The tables it has now, each with its name: held, as a question holds
    /// those it reads. What goes through all of them holds none
    /// ([`Registry::all`]).
    pub(crate) fn tables(&self) -> Vec<(String, Arc<LogsTable>)> {
        self.registry.all().iter().map(|kept| (kept.name.clone(), kept.table.clone())).collect()
    }

    /// An engine over `tables`, each a name and a location (`s3://bucket/prefix`,
    /// `gs://bucket/prefix` or `file:///dir`) or the name a catalog keeps it under. No table is
    /// read until the first query.
    pub fn new(tables: &[(String, String)], options: &Options) -> Result<Engine> {
        Engine::with_catalog(tables, options, siglake::catalog::Catalog::from_env()?)
    }

    /// The same with the catalog given, where [`Engine::new`] takes the one
    /// the environment names. With one, a question may name any table it
    /// keeps as `namespace.table`: see [`kept`].
    pub fn with_catalog(tables: &[(String, String)], options: &Options, catalog: Option<Arc<siglake::catalog::Catalog>>) -> Result<Engine> {
        let reads = Arc::new(Reads::default());
        let mut config = SessionConfig::new().with_target_partitions(options.target_partitions.max(1)).with_information_schema(false);
        // The tables a reader is started with are of the default workspace,
        // and the schema they are in is named as it is: `default.logs` is
        // the `logs` a question names alone. DataFusion's own name for that
        // schema, `public`, is then a workspace's name like any other, and
        // `public.logs` is that workspace's table or none.
        let own = config.options().catalog.default_catalog.clone();
        config = config.with_default_catalog_and_schema(own, siglake::server::DEFAULT_WORKSPACE);
        config.set_extension(Arc::new(chains::Room::of_seconds(options.max_planning_seconds)));
        config.set_extension(Arc::new(made_first::Parts::of(options.max_filter_parts)));
        config.set_extension(Arc::new(still_asked::Turns::of(options.target_partitions)));
        let left = asked::Left::of(options.memory_full_bytes, options.longest_value_bytes, options.batch_text_bytes, siglake::metrics::rss_bytes, || _ = siglake::heap::collect(siglake::heap::Give::All));
        config.set_extension(left.clone());
        config.options_mut().execution.parquet.pushdown_filters = true;
        // The table deals its row groups to the streams itself, more streams
        // than cores: DataFusion would gather them into one stream a core.
        config.options_mut().optimizer.repartition_file_scans = false;
        config.options_mut().execution.parquet.schema_force_view_types = false;
        // What the questions hold is counted with a most and without one,
        // and the most they have held is remembered.
        let held = {
            use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, TrackConsumersPool, UnboundedMemoryPool};
            let pool: Arc<dyn MemoryPool> = match options.questions_memory_bytes {
                0 => Arc::new(UnboundedMemoryPool::default()),
                most => Arc::new(TrackConsumersPool::new(GreedyMemoryPool::new(most), std::num::NonZeroUsize::new(5).expect("five"))),
            };
            Arc::new(held::Watched::watching(pool, options.memory_full_bytes, siglake::metrics::rss_bytes))
        };
        let ctx = {
            use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
            let env = datafusion::execution::runtime_env::RuntimeEnvBuilder::new().with_memory_pool(held.clone());
            // With a most, a reader keeps nothing on a disk: a question
            // that needs more than there is to hold is given up, not spilt.
            let env = match options.questions_memory_bytes {
                0 => env,
                _ => env.with_disk_manager_builder(DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled)),
            };
            // As `SessionContext::new_with_config_rt` makes it, with rules of
            // the reader's own. Those that put a question's conditions into
            // its scans say them in a few words where they are long
            // ([`written::SaidShort`]), and the one that takes a `limit` down
            // is kept from columns that are made first
            // ([`made_first::Limits`]). The one that takes columns out of a
            // plan's lower steps leaves a plan it would break as it was
            // ([`unbroken`]). None goes on for a question that is given up
            // ([`still_asked`]). After DataFusion's, one that names the
            // files of the scans of many ([`later`]), one that tells each scan
            // which maps of attributes it reads by key alone
            // ([`short::ByKey`]), and one by which a sort that keeps a few
            // rows is handed them as they are found ([`soon::KeptSoon`]).
            // Then joins give their thread back, and what hands on rows it
            // holds is counted ([`paced`]); and the last a plan is made by
            // has a scan name the file it could not read ([`named`]).
            let state = datafusion::execution::SessionStateBuilder::new()
                .with_config(config)
                .with_runtime_env(env.build_arc()?)
                .with_analyzer_rules(still_asked::analyzing(datafusion::optimizer::Analyzer::new().rules))
                .with_optimizer_rules(still_asked::optimizing(united::Said::behind(made_first::Limits::of(asked::StillAsked::between(datafusion::optimizer::Optimizer::new().rules)))))
                .with_physical_optimizer_rules(still_asked::arranging(unbroken::Unbroken::of(written::SaidShort::of(PhysicalOptimizer::new().rules))))
                .with_type_planner(Arc::new(udf::JsonIsText))
                .with_default_features()
                // What comes after it goes by what is beside each file of a scan.
                .with_physical_optimizer_rule(Arc::new(later::Named));
            // Not by a reader told to read no copies: no scan is then told
            // what it reads by key, and every map is read from the map.
            let state = match options.short_copies && siglake::batch::short_copies_made() {
                true => state.with_physical_optimizer_rule(Arc::new(short::ByKey)),
                false => state,
            };
            let state = state.with_physical_optimizer_rule(Arc::new(soon::KeptSoon)).with_physical_optimizer_rule(Arc::new(bound::SaidOfTheTimes)).with_physical_optimizer_rule(Arc::new(paced::PacedJoins)).with_physical_optimizer_rule(Arc::new(named::NamedFiles)).build();
            SessionContext::new_with_state(state)
        };
        for function in udf::all() {
            ctx.register_udf(function);
        }
        {
            use datafusion::execution::FunctionRegistry;
            let mut ctx = ctx.clone();
            ctx.register_function_rewrite(Arc::new(udf::AttributeMaps))?;
        }
        reckoned::register(&ctx, &left)?;
        let io = match options.io_threads {
            0 => None,
            threads => Some(tokio::runtime::Builder::new_multi_thread().worker_threads(threads).thread_name("siglake-io").enable_all().build()?),
        };
        let store_options = StoreOptions {
            retries: options.store_retries,
            io: io.as_ref().map(|io| io.handle().clone()),
            addresses_kept: (options.addresses_kept_ms > 0).then(|| std::time::Duration::from_millis(options.addresses_kept_ms)),
            idle_connections: options.idle_connections,
        };
        let slices = (options.keep_data && options.storage_cache_bytes > 0).then(|| Arc::new(Slices::new(options.storage_cache_bytes, reads.clone())));
        crate::store::ranges_at_once(options.ranges_at_once);
        let scan_room = (options.scans_memory_bytes > 0).then(|| parquet_io::ScanRoom::watching(options.scans_memory_bytes, options.memory_high_bytes, siglake::metrics::rss_bytes));
        let lanes = lanes::Lanes::new(options.lanes.clone())?;
        let versions_for_parts = Arc::new(provider::KeptForParts::of(options.versions_for_parts_bytes));
        let maker = Arc::new(Maker { versions_for_parts: versions_for_parts.clone(), options: options.clone(), reads: reads.clone(), slices: slices.clone(), dictionaries: index::DictionaryBlocks::of(if options.keep_data { options.dictionary_cache_bytes } else { 0 }), store_options, env: ctx.runtime_env(), room: scan_room.clone(), made: Default::default(), buckets: Default::default() });
        let registry = Arc::new(Registry::keeping(options.tables_kept, options.tables_kept_bytes));
        for (name, location) in tables {
            // A table the reader is started with is of the default
            // workspace and named by one word. A name with a dot in it
            // would be read as a workspace's and a table's: 1.0.0 took
            // `public.x` for `x`, `public` being what its own tables'
            // schema was called, and failed to start on any other. Now
            // that `public` is a workspace's name like any other, none is
            // taken: a workspace's tables are the catalog's.
            anyhow::ensure!(!name.contains('.'), "{}: {name}", DOTTED);
            // A table is told by where it is, or by the name a catalog
            // keeps it under: the catalog then says where it is.
            let store = match location.contains("://") {
                true => maker.store(location)?,
                false => {
                    let catalog = catalog.clone().with_context(|| format!("{location} names a table of a catalog, and SIGLAKE_CATALOG names none"))?;
                    let table = siglake::catalog::TableName::parse(location)?;
                    maker.store(&siglake::catalog::located(&catalog, &table)?)?.in_catalog(catalog, table)
                }
            };
            let shape = if options.traces_tables.contains(name) {
                siglake::batch::Shape::Traces
            } else if options.metrics_tables.contains(name) {
                siglake::batch::Shape::Metrics
            } else {
                siglake::batch::Shape::Otel
            };
            let table = maker.make(store, shape)?;
            ctx.register_table(name.as_str(), table.clone())?;
            registry.add(name.clone(), siglake::server::DEFAULT_WORKSPACE.to_string(), table);
        }
        let started_with = tables.iter().map(|(name, _)| name.clone()).collect();
        let listed_in = catalog.clone();
        // With a catalog, a question may also name any table it keeps, as
        // namespace.table: see [`kept`].
        if let Some(catalog) = catalog {
            let default = ctx.state().config_options().catalog.default_catalog.clone();
            let inner = ctx.catalog(&default).with_context(|| format!("no catalog {default}"))?;
            ctx.register_catalog(default, Arc::new(kept::Namespaces::new(inner, catalog, maker.clone(), registry.clone())));
        }
        ctx.add_optimizer_rule(Arc::new(CountByValues::over(registry.clone())));
        if options.minute_counts {
            ctx.add_optimizer_rule(Arc::new(CountByMinute::over(registry.clone())));
        }
        if options.newest_first {
            ctx.add_optimizer_rule(Arc::new(NewestFirst::over(registry.clone())));
        }
        let watch = {
            let (registry, slices) = (registry.clone(), slices.clone());
            given_up::Watch::new(if options.memory_watch { options.memory_full_bytes } else { 0 }, Duration::from_millis(options.memory_ahead_ms), siglake::metrics::rss_bytes, move |kept| {
                if kept {
                    for table in registry.all().iter().map(|kept| &kept.table) {
                        drop((table.packs.forget(), table.indexes.retain(|_| false), table.footers.retain(|_| false)));
                    }
                    for kept in &registry.all() {
                        registry.touch(kept);
                    }
                    slices.iter().for_each(|slices| slices.let_go());
                }
                siglake::heap::collect(siglake::heap::Give::All);
            })
        };
        let settling = settle::Settling::of(registry.clone(), options.keep_data, options.metadata_cache_bytes, giving::Giving::new());
        let turns = {
            let counted = held.clone();
            let has = turns::Has { most: turns::Holds { counted: held.limit() as u64, taken: options.memory_full_bytes }, held: Box::new(move || turns::Holds { counted: datafusion::execution::memory_pool::MemoryPool::reserved(counted.as_ref()) as u64, taken: siglake::metrics::rss_bytes() }) };
            turns::Turns::of(options.memory_waiting, Duration::from_millis(options.memory_wait_ms), has)
        };
        Ok(Engine { lanes, asks: Default::default(), versions_for_parts, scan_room, turns, watch, best_groups: options.best_groups, left, ctx, reads, registry, started_with, catalog: listed_in, started: Instant::now(), slices, settling, tables_read: Default::default(), io, held, gone: Arc::new(held::Gone::past(options.memory_full_bytes)), #[cfg(test)] words_unread: Default::default(), #[cfg(test)] slow_to_begin: Default::default(), #[cfg(test)] plan_unread: Default::default(), #[cfg(test)] faults: Default::default(), #[cfg(test)] held_after: Default::default(), #[cfg(test)] held_no_longer: Default::default(), #[cfg(test)] maker })
    }

    /// See that each table's store can be reached, [`LogsTable::reach`],
    /// all at once. Returns the time it took, and what a store said that
    /// could not be asked.
    pub async fn reach_stores(&self) -> (std::time::Duration, Vec<String>) {
        let started = Instant::now();
        let tables = self.tables();
        let said = futures::future::join_all(tables.iter().map(|(name, table)| async move { table.reach().await.map(|said| format!("table {name}: {said}")) })).await;
        (started.elapsed(), said.into_iter().flatten().collect())
    }

    /// From now on, look every `every` whether a table has a newer version
    /// and answer from it when it has, see [`LogsTable::follow`]. Call it on
    /// the runtime that is to do the looking.
    ///
    /// The tables kept in a catalog are asked after together, one
    /// statement for all of them each time ([`Engine::moved`]): a reader of
    /// hundreds of tables asks the catalog twice a second, not twice a
    /// second for each, and only a table that has moved on is looked at.
    pub fn follow(&self, every: std::time::Duration) -> tokio::task::JoinHandle<()> {
        let tables = self.registry.clone();
        tokio::spawn(async move {
            // A table that could not be looked at is said once, and then
            // once a minute while that lasts: a catalog away for an hour
            // is looked for seven thousand times, for each table.
            let mut unseen: std::collections::HashMap<String, Instant> = Default::default();
            loop {
                tokio::time::sleep(every).await;
                let all = tables.all();
                let moved = Engine::moved(&all).await;
                for (kept, moved) in all.iter().zip(moved) {
                    let (name, table) = (&kept.name, &kept.table);
                    // What a table keeps of other versions, for parts of
                    // questions, is let go by its age here.
                    table.let_go_of_told();
                    let looked = match moved {
                        Ok(true) => table.follow().await,
                        Ok(false) => Ok(None),
                        Err(err) => Err(err),
                    };
                    match looked {
                        Ok(newer) => {
                            // It may hold more files than when it was last measured.
                            if newer.is_some() {
                                tables.touch(kept);
                            }
                            if unseen.remove(name.as_str()).is_some() {
                                eprintln!("table {name}: looked for a newer version again");
                            }
                        }
                        Err(err) => {
                            if unseen.get(name.as_str()).is_none_or(|at| at.elapsed() >= std::time::Duration::from_secs(60)) {
                                eprintln!("table {name}: could not look for a newer version, and looks again each time: {err:#}");
                                unseen.insert(name.to_string(), Instant::now());
                            }
                        }
                    }
                }
                // One that was let go of is not remembered for not having
                // been seen.
                if !unseen.is_empty() {
                    let names: std::collections::HashSet<&str> = all.iter().map(|kept| kept.name.as_str()).collect();
                    unseen.retain(|name, _| names.contains(name.as_str()));
                }
            }
        })
    }

    /// Whether each of `tables` may have a version after the one it
    /// answers from, in their order. A table that is in no catalog, or
    /// that no question has read, says for itself when it is looked at.
    /// Those kept in a catalog are asked after with one statement for each
    /// catalog, which names their namespaces: one whose version there is
    /// the one held has not moved, and is not looked at. Where the catalog
    /// could not be asked, each of its tables is told what it said, and
    /// none of them is asked after one by one.
    pub(crate) async fn moved(tables: &[Arc<kept::Kept>]) -> Vec<anyhow::Result<bool>> {
        use std::collections::{HashMap, HashSet};
        let mut catalogs: Vec<(Arc<siglake::catalog::Catalog>, HashSet<String>)> = Vec::new();
        for kept in tables {
            let Some((_, pointer)) = kept.table.followed() else { continue };
            let at = catalogs.iter().position(|(catalog, _)| Arc::ptr_eq(catalog, &pointer.catalog)).unwrap_or_else(|| {
                catalogs.push((pointer.catalog.clone(), HashSet::new()));
                catalogs.len() - 1
            });
            if !catalogs[at].1.contains(&pointer.table.namespace) {
                catalogs[at].1.insert(pointer.table.namespace.clone());
            }
        }
        let mut newest: Vec<Result<HashMap<siglake::catalog::TableName, u64>, String>> = Vec::new();
        for (catalog, namespaces) in &catalogs {
            let namespaces: Vec<String> = namespaces.iter().cloned().collect();
            newest.push(match catalog.currents(&namespaces).await {
                Ok(all) => Ok(all.into_iter().filter_map(|(name, location)| Some((name, siglake::catalog::version_of(&location)?))).collect()),
                Err(err) => Err(format!("{err:#}")),
            });
        }
        tables
            .iter()
            .map(|kept| {
                let Some((held, pointer)) = kept.table.followed() else { return Ok(true) };
                let Some(at) = catalogs.iter().position(|(catalog, _)| Arc::ptr_eq(catalog, &pointer.catalog)) else { return Ok(true) };
                match &newest[at] {
                    // One the catalog no longer has says so itself.
                    Ok(newest) => Ok(newest.get(&pointer.table).is_none_or(|version| *version > held)),
                    Err(said) => Err(anyhow::anyhow!("{said}")),
                }
            })
            .collect()
    }

    /// What is held of each table's files, and what that is made of. It is
    /// counted when asked for, which copies the footers: not for every question.
    pub fn held(&self) -> Value {
        let mut tables = serde_json::Map::new();
        for (name, table) in self.registry.all().iter().map(|kept| (&kept.name, &kept.table)) {
            let (directories, directory_bytes) = table.indexes.held();
            let (in_runs, list_bytes) = table.indexes.held_parts();
            let [stored, groups, blocks, first_term_bytes, listed, listed_term_bytes] = table.indexes.shape();
            let [footer_bytes, footer_bytes_without_pages, row_groups, column_chunks, pages] = table.footers.shape();
            let (footers_packed, footer_packed_bytes) = table.footers.packed();
            tables.insert(
                name.clone(),
                json!({
                    "directories": directories, "directory_bytes": directory_bytes, "directory_bytes_stored": stored, "directories_in_runs": in_runs, "list_bytes": list_bytes,
                    "index_row_groups": groups, "blocks": blocks, "first_term_bytes": first_term_bytes, "listed_terms": listed, "listed_term_bytes": listed_term_bytes,
                    "footers": table.footers.held().0, "footer_bytes": footer_bytes, "footer_bytes_without_pages": footer_bytes_without_pages,
                    "footers_packed": footers_packed, "footer_packed_bytes": footer_packed_bytes,
                    "row_groups": row_groups, "column_chunks": column_chunks, "pages": pages,
                }),
            );
        }
        json!({"tables": tables})
    }

    /// Say which runtime the questions are answered on, as the reader's
    /// endpoint does when it begins: what works for every question's
    /// reads of a table runs there from then on, and not on the runtime
    /// of whichever question's read came first ([`store::Reads::home`]).
    /// So does the timer of the scans' room, which brings a turn that
    /// time alone brings ([`parquet_io::ScanRoom::answers_on`]).
    /// Said once: a second saying changes nothing.
    pub fn answers_on(&self, runtime: tokio::runtime::Handle) {
        if let Some(room) = &self.scan_room {
            room.answers_on(runtime.clone());
        }
        let _ = self.reads.home.set(runtime);
    }

    /// The reader is told which readers are its peers: from here on a
    /// question that gains by it is asked of them in parts ([`asking`]).
    /// Told once: a second telling changes nothing.
    pub fn asks_parts(&self, asks: Arc<asking::Asks>) {
        let _ = self.asks.set(asks);
    }

    /// The bytes the versions of all tables hold that are kept for parts of
    /// other readers' questions ([`Options::versions_for_parts_bytes`]).
    pub(crate) fn versions_for_parts(&self) -> u64 {
        self.versions_for_parts.held()
    }

    /// Whether the reader was told peers to ask ([`Engine::asks_parts`]).
    pub(crate) fn asks_peers(&self) -> bool {
        self.asks.get().is_some()
    }

    /// How many peers a question asked now would be asked of, and how many
    /// lookups of the peers' name gave no answer: noughts for a reader that
    /// asks nobody.
    pub(crate) fn peers_counted(&self) -> (usize, u64) {
        self.asks.get().map_or((0, 0), |asks| asks.counted())
    }

    /// What the reader has asked of its peers since it started: the
    /// questions it asked in parts, the parts of those that it asked of
    /// peers, those of them it ran in the peer's place, and those that
    /// were lost ([`asking::Asks::asked`]). Noughts for a reader that
    /// asks nobody.
    pub(crate) fn parts_asked(&self) -> [u64; 4] {
        self.asks.get().map_or([0; 4], |asks| asks.asked())
    }

    /// The parts that its peers did not give, by what each lacked, as
    /// `/metrics` names that ([`asking::Lacks`]).
    pub(crate) fn parts_not_given(&self) -> [(&'static str, u64); asking::Lacks::ALL.len()] {
        let counted = self.asks.get().map_or([0; asking::Lacks::ALL.len()], |asks| asks.not_given());
        std::array::from_fn(|nth| (asking::Lacks::ALL[nth].name(), counted[nth]))
    }

    /// What the process has done so far.
    pub fn totals(&self) -> Value {
        let mut tables = serde_json::Map::new();
        for kept in &self.registry.all() {
            let table = &kept.table;
            let (index_files, directory_bytes) = table.indexes.held();
            let (footers_held, footer_bytes) = table.footers.held();
            let mut said = Engine::counted(table);
            for (key, value) in [
                ("snapshot", json!(table.snapshot().map(|(version, rows, files)| json!({"metadata_version": version, "rows": rows, "files": files})))),
                ("index_directories_held", json!(index_files)),
                ("index_directory_bytes", json!(directory_bytes)),
                ("footers_held", json!(footers_held)),
                ("footer_bytes", json!(footer_bytes)),
            ] {
                said[key] = value;
            }
            tables.insert(kept.name.clone(), said);
        }
        let mut totals = self.sums();
        totals["tables"] = Value::Object(tables);
        totals
    }

    /// What has been counted on `table` since the reader has it. A
    /// question's figures are of these, of the tables it scans and of no
    /// other: a reader may have thousands, and what a question costs is not
    /// to go by how many.
    fn counted(table: &LogsTable) -> Value {
        let (work, index, packs) = (&table.work, &table.indexes.work, &table.packs.work);
        json!({
            "scans": work.scans.load(Relaxed),
            "files_in_range": work.files_in_range.load(Relaxed),
            "files_asked": work.files_asked.load(Relaxed),
            "files_by_minute": work.files_by_minute.load(Relaxed),
            "files_to_read": work.files_to_read.load(Relaxed),
            "row_groups_to_read": work.row_groups_to_read.load(Relaxed),
            "rows_from_index": work.rows_from_index.load(Relaxed),
            "rows_to_read": work.rows_to_read.load(Relaxed),
            "bytes_to_read": work.bytes_to_read.load(Relaxed),
            "bytes_to_read_at_most": work.bytes_to_read_at_most.load(Relaxed),
            "row_groups_out_of_reach": work.row_groups_out_of_reach.load(Relaxed),
            "row_groups_read_for_times": work.row_groups_read_for_times.load(Relaxed),
            "rows_read_for_times": work.rows_read_for_times.load(Relaxed),
            "row_groups_out_of_range": work.row_groups_out_of_range.load(Relaxed),
            "row_groups_in_range": work.row_groups_in_range.load(Relaxed),
            "lookups_us": work.lookups_ns.load(Relaxed) / 1000,
            "footers_us": work.footers_ns.load(Relaxed) / 1000,
            "versions_followed": work.versions_followed.load(Relaxed),
            "versions_read_for_parts": work.versions_read_for_parts.load(Relaxed),
            "parts_refused_at_reads": work.parts_refused_at_reads.load(Relaxed),
            "parts_refused_at_versions_left": work.parts_refused_at_versions_left.load(Relaxed),
            "index_files_opened": index.opened.load(Relaxed),
            "index_files_opened_first": index.opened_first.load(Relaxed),
            "index_first_levels_read_in_two": index.first_more.load(Relaxed),
            "index_open_us": index.open_ns.load(Relaxed) / 1000,
            "index_lookups": index.lookups.load(Relaxed),
            "dictionary_blocks": index.dictionary_blocks.load(Relaxed),
            "dictionary_blocks_kept": index.dictionary_blocks_kept.load(Relaxed),
            "postings_blocks": index.postings_blocks.load(Relaxed),
            "postings_rows": index.rows.load(Relaxed),
            "pack_answered": packs.answered.load(Relaxed),
            "pack_passed": packs.passed.load(Relaxed),
            "pack_directories_read": packs.directories.load(Relaxed),
            "pack_terms": packs.terms.load(Relaxed),
            "pack_directory_us": packs.directory_ns.load(Relaxed) / 1000,
            "pack_read_us": packs.read_ns.load(Relaxed) / 1000,
            "tally_answered": packs.tallied.load(Relaxed),
            "tally_passed": packs.tally_passed.load(Relaxed),
            "tallies_read": packs.tallies.load(Relaxed),
            "tally_us": packs.tally_ns.load(Relaxed) / 1000,
            "pack_terms_us": packs.terms_ns.load(Relaxed) / 1000,
            "footers_read": table.footers.read.load(Relaxed),
            "footers_unpacked": table.footers.unpacked.load(Relaxed),
            "footer_pack_us": table.footers.pack_ns.load(Relaxed) / 1000,
            "footer_unpack_us": table.footers.unpack_ns.load(Relaxed) / 1000,
            "scan_reads": table.footers.scan_reads.load(Relaxed),
            "scan_read_us": table.footers.scan_read_ns.load(Relaxed) / 1000,
        })
    }

    /// What has been counted on each of `tables`, in the place
    /// [`Engine::totals`] has it.
    fn counted_of(tables: &[(String, Arc<LogsTable>)]) -> Value {
        json!({"tables": tables.iter().map(|(name, table)| (name.clone(), Engine::counted(table))).collect::<serde_json::Map<String, Value>>()})
    }

    /// What the process has done so far whatever the table: the same work
    /// however many tables it has.
    fn sums(&self) -> Value {
        let (gets, bytes) = self.reads.snapshot();
        let mut totals = json!({"uptime_s": self.started.elapsed().as_secs_f64(), "gets": gets, "bytes": bytes, "get_wait_us": self.reads.wait_ns.load(Relaxed) / 1000, "tables": {}});
        totals["body_wait_us"] = json!(self.reads.body_ns.load(Relaxed) / 1000);
        totals["pace_wait_us"] = json!(self.reads.pace_ns.load(Relaxed) / 1000);
        totals["pace_late_us"] = json!(self.reads.pace_late_ns.load(Relaxed) / 1000);
        totals["pace_passed"] = json!(self.reads.pace_passed.load(Relaxed));
        if let Some(room) = &self.scan_room {
            totals["scans_late_us"] = json!(room.late_us());
        }
        for ((limit, count), body) in store::SLOW_MS.iter().zip(&self.reads.slow).zip(&self.reads.slow_body) {
            totals[format!("gets_over_{limit}ms")] = json!(count.load(Relaxed));
            totals[format!("bodies_over_{limit}ms")] = json!(body.load(Relaxed));
        }
        let (most, found, let_go) = self.registry.kept();
        totals["tables_kept_most"] = json!(most);
        totals["tables_kept"] = json!(found);
        totals["tables_let_go"] = json!(let_go);
        let (held, most) = self.registry.kept_bytes();
        totals["tables_kept_bytes"] = json!(held);
        totals["tables_kept_most_bytes"] = json!(most);
        totals["kept_reads"] = json!(self.reads.kept_reads.load(Relaxed));
        totals["kept_bytes"] = json!(self.reads.kept_bytes.load(Relaxed));
        if let Some(slices) = &self.slices {
            let (ranges, bytes) = slices.held();
            totals["ranges_held"] = json!(ranges);
            totals["range_bytes_held"] = json!(bytes);
        }
        totals["second_requests"] = json!(self.reads.second.load(Relaxed));
        totals["second_requests_first"] = json!(self.reads.second_won.load(Relaxed));
        // Faults put into the store's answers, when the environment asks
        // for them (`siglake::faults`): none otherwise.
        totals["store_faults"] = json!(siglake::faults::total());
        // What the allocator says it holds of the system's memory (on
        // Linux with what it has given back still counted), and the bytes
        // allocated and not freed when those are counted (`siglake::heap`).
        totals["heap_committed_bytes"] = json!(siglake::heap::committed_bytes());
        totals["heap_live_bytes"] = json!(siglake::heap::live_bytes());
        totals
    }

    /// Read each table's snapshot unless that is done. A query is planned
    /// with what a table says its indexes hold, so this comes before planning.
    async fn load(&self) -> Result<()> {
        for (_, table) in &self.tables() {
            table.load().await?;
        }
        Ok(())
    }

    /// Read each table's version and its list of files, unless that is done:
    /// what a server does before it says it is ready. Nothing of the files
    /// themselves is read.
    pub async fn read_tables(&self) -> Result<()> {
        self.load().await?;
        // A list of files names its version, and whether a later one has
        // come since is looked for apart: the first question would wait
        // for that look, so it is waited for here.
        for (_, table) in &self.tables() {
            table.settle().await?;
        }
        // With a catalog, the tables a question may name are found in it:
        // a reader that has never reached it can answer for none of them,
        // and one that has goes on answering for those it found.
        if let Some(catalog) = &self.catalog {
            catalog.reached().await?;
        }
        self.tables_read.store(true, Relaxed);
        Ok(())
    }

    /// Whether [`Engine::read_tables`] has read every table.
    pub fn tables_read(&self) -> bool {
        self.tables_read.load(Relaxed)
    }

    /// The tables a question may name, in the order of their names: those
    /// the reader was started with, which are of the default workspace and
    /// named alone, and with a catalog every table it keeps, named
    /// `namespace.table`, but for one of the default workspace that a
    /// table the reader was started with has the name of: the name finds
    /// the reader's own. Given `of`, only those of the workspaces it
    /// names, which is what an asker's token is for. The catalog is asked
    /// each time, so a table made a moment ago is among them, and no table
    /// is read for it.
    pub async fn listed(&self, of: Option<&[String]>) -> std::result::Result<Vec<Listed>, Unanswered> {
        #[cfg(test)]
        self.fault();
        let may = |workspace: &str| of.is_none_or(|of| of.iter().any(|named| named == workspace));
        let mut listed = Vec::new();
        if may(siglake::server::DEFAULT_WORKSPACE) {
            listed.extend(self.started_with.iter().map(|name| Listed { name: name.clone(), workspace: siglake::server::DEFAULT_WORKSPACE.to_string(), table: name.clone() }));
        }
        if let Some(catalog) = &self.catalog {
            let kept = match of {
                None => catalog.every_table().await.map_err(Unanswered::failed)?,
                Some(of) => {
                    let mut kept = Vec::new();
                    for workspace in of {
                        kept.extend(catalog.tables(workspace).await.map_err(Unanswered::failed)?.into_iter().map(|(table, _)| table));
                    }
                    kept
                }
            };
            // A table the reader was started with is the one its name
            // finds, alone or as `default.<name>`: the catalog's table of
            // that name in the default workspace cannot be asked for here,
            // and is not listed beside it.
            let hidden = |table: &siglake::catalog::TableName| table.namespace == siglake::server::DEFAULT_WORKSPACE && self.started_with.contains(&table.table);
            listed.extend(kept.into_iter().filter(|table| !hidden(table)).map(|table| Listed { name: table.to_string(), workspace: table.namespace, table: table.table }));
        }
        listed.sort_by(|a, b| a.name.cmp(&b.name));
        listed.dedup();
        Ok(listed)
    }

    /// The table a question names `name`, and how long it keeps its rows by
    /// its own word, as its newest version says. It is found, held to `may`
    /// and said not to be there as in `DESCRIBE` of it, and of its files
    /// nothing is read.
    pub async fn described(&self, name: &str, may: Option<&[String]>) -> Result<(Listed, siglake::iceberg::Retention), Unanswered> {
        let named = siglake_client::ask::quoted(name);
        let sql = format!("DESCRIBE {named}");
        let of = |err| self.unasked(&sql, err);
        self.load_named(&sql).await.map_err(Unanswered::failed)?;
        self.asked(&sql, may).await.map_err(of)?;
        let provider = self.ctx.table_provider(datafusion::common::TableReference::parse_str(&named)).await.map_err(of)?;
        let Some(table) = provider.downcast_ref::<LogsTable>() else { return Err(Unanswered::Table(anyhow::anyhow!("{name:?} is no table of the reader's"))) };
        let retention = table.retention().await.map_err(Unanswered::failed)?;
        let workspace = self.registry.workspace_of(table).unwrap_or_default();
        Ok((Listed { name: name.to_string(), table: name.rsplit('.').next().unwrap_or(name).to_string(), workspace }, retention))
    }

    /// The workspaces whose tables a question names: the namespace of each
    /// table named as `namespace.table`, and the default workspace for one
    /// named alone, which is a table the reader was started with or, with
    /// a catalog, one the catalog keeps in that workspace. What a
    /// token has to be for, for the question to be asked with it. Rows a
    /// function makes (`from generate_series(1, 10)`) are of no workspace,
    /// as a question that names no table is of none: see
    /// [`called_for_rows`] for when a name is taken for such a function.
    ///
    /// These are the question's words. A token is checked against them
    /// before the question is planned, so that nothing of another
    /// workspace's tables is looked for or said, and against what the plan
    /// reads once it is made ([`Within::workspaces`]).
    pub fn workspaces_asked(&self, sql: &str) -> Result<Vec<String>> {
        #[cfg(test)]
        if self.words_unread.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(Vec::new());
        }
        let state = self.ctx.state();
        let statement = chains::read(&state, sql)?;
        let functions = |name: &str| state.table_functions().contains_key(name);
        let made = called_for_rows(&statement, state.config_options().sql_parser.enable_ident_normalization, &functions)?;
        let named = state.resolve_table_references(&statement)?;
        let of_a_workspace = named.iter().filter(|table| !made.contains(*table));
        let mut workspaces: Vec<String> = of_a_workspace.map(|table| workspace_named(table).to_string()).collect();
        workspaces.sort();
        workspaces.dedup();
        Ok(workspaces)
    }

    /// Why no plan was made of `sql`. A statement that does not read is
    /// refused for that whatever it names: a table that is not there is
    /// said of a question, of its plan or of a table's description.
    fn unasked(&self, sql: &str, err: datafusion::error::DataFusionError) -> Unanswered {
        use datafusion::sql::parser::Statement;
        use datafusion::sql::sqlparser::ast::Statement as Sql;
        let state = self.ctx.state();
        let reads = match chains::read(&state, sql) {
            Ok(Statement::Statement(statement)) => matches!(statement.as_ref(), Sql::Query { .. } | Sql::Explain { .. } | Sql::ExplainTable { .. }),
            Ok(Statement::Explain(_)) => true,
            _ => false,
        };
        match Unanswered::of(err) {
            Unanswered::Table(said) if !reads => Unanswered::Question(said),
            why => why,
        }
    }

    /// Whether `plan`, made of `sql`, reads only of the workspaces `may`
    /// names: every table of the reader's in it, wherever in it and in a
    /// subquery of it as well, is of one of them. The reader's tables are
    /// the ones it was started with and the ones it found in the catalog
    /// ([`Registry`]), and each is of the workspace it was added as, which
    /// is not read from the name the question gave it. The two agree as far
    /// as is known (`default.logs` is the reader's own `logs`, and
    /// `public.logs` a table of the workspace `public`, where 1.0.0 took
    /// DataFusion's `public` for the reader's own tables); the plan is
    /// looked at so that it does not rest on that. What is no table of the
    /// reader's is of no workspace where it is known to read none
    /// ([`reads_no_table`]), and is refused where it is not known.
    async fn reads_within(&self, sql: impl Into<Words<'_>>, plan: &datafusion::logical_expr::LogicalPlan, may: &[String]) -> datafusion::error::Result<bool> {
        use datafusion::catalog::TableProvider;
        use datafusion::common::tree_node::TreeNodeRecursion;
        use datafusion::logical_expr::{LogicalPlan, Show, ShowKind};
        use datafusion::sql::parser::Statement;
        use datafusion::sql::sqlparser::ast::Statement as Sql;
        let sql = sql.into();
        let allowed = |provider: &Arc<dyn TableProvider>| match table_read(provider.as_ref()) {
            None => reads_no_table(provider.as_ref()),
            // One the reader does not know as its own is of no workspace
            // that may be asked of.
            Some(table) => self.registry.workspace_of(table).is_some_and(|workspace| may.iter().any(|named| named == "*" || *named == workspace)),
        };
        let scans_allowed = |plan: &LogicalPlan| -> datafusion::error::Result<bool> {
            let mut within = true;
            plan.apply_with_subqueries(|node| {
                if let LogicalPlan::TableScan(scan) = node {
                    within &= datafusion::datasource::source_as_provider(&scan.source).is_ok_and(|provider| allowed(&provider));
                }
                Ok(if within { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
            })?;
            Ok(within)
        };
        match plan {
            // A table's columns: the table is named, and not scanned.
            LogicalPlan::Show(Show { kind: ShowKind::Columns { table_ref, .. } | ShowKind::CreateTable { table_ref }, .. }) => Ok(allowed(&self.ctx.table_provider(table_ref.clone()).await?)),
            // A question's columns: DataFusion keeps them and not the plan
            // they are of, which is made once more here.
            LogicalPlan::Show(Show { kind: ShowKind::Describe { .. }, .. }) => {
                let state = self.ctx.state();
                let mut statement = chains::read(&state, sql.text)?;
                values::put(&mut statement, sql, chains::dialect_of(&state).as_ref())?;
                let Statement::Statement(statement) = statement else { return Ok(false) };
                let Sql::Explain { statement: described, .. } = *statement else { return Ok(false) };
                scans_allowed(&state.statement_to_plan(Statement::Statement(described)).await?)
            }
            plan => scans_allowed(plan),
        }
    }

    /// A question as DataFusion holds it. A question reads: one that would
    /// make, change or set anything is refused. So is one whose plan reads
    /// a table of a workspace that is not among `may`, when that is given:
    /// the plan decides what is read, and not the words it was made of.
    /// Nothing has been read of a table's rows or indexes by then.
    async fn asked(&self, sql: impl Into<Words<'_>>, may: Option<&[String]>) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
        let (state, sql) = (self.ctx.state(), sql.into());
        let mut statement = chains::read(&state, sql.text)?;
        // Refused by what is read of it, before a plan is made: a statement
        // that does not read, and EXPLAIN of one that is no question (of
        // SHOW, of DESCRIBE, of another EXPLAIN), whose plan has no scan of
        // the table it names for a token to be held to.
        chains::asks(&statement)?;
        // From here on the question is the one with its values written out:
        // what is measured of it is measured with them.
        values::put(&mut statement, sql, chains::dialect_of(&state).as_ref())?;
        let functions = |name: &str| state.table_functions().contains_key(name);
        let options = state.config_options();
        let lowered = options.sql_parser.enable_ident_normalization;
        self.measured(&state, &statement, chains::Room::of(&state)).await?;
        // While it is planned, the names it only calls for rows are known
        // to the schemas the planner asks for them.
        let called = only_called_for_rows(&statement, lowered, &functions, &options.catalog.default_catalog, &options.catalog.default_schema);
        ONLY_CALLED.scope(called, self.framed(sql, state, statement, may)).await
    }

    /// Refuse `statement` where a plan of it is more than `room` has for it,
    /// as it is written and by the columns of the tables it names
    /// ([`chains::measured`]).
    async fn measured(&self, state: &datafusion::execution::session_state::SessionState, statement: &datafusion::sql::parser::Statement, room: chains::Room) -> datafusion::error::Result<()> {
        let lowered = state.config_options().sql_parser.enable_ident_normalization;
        let mut columns = std::collections::HashMap::new();
        let another = |name: &str| {
            let name = name.to_ascii_lowercase();
            let own = state.scalar_functions().get(&name).map(|function| function.name()).or_else(|| state.higher_order_functions().get(&name).map(|function| function.name()));
            own.is_some_and(|own| own != name)
        };
        if chains::measured(statement, room, lowered, &columns, &another)? > chains::KNOWN_PAST {
            for table in state.resolve_table_references(statement)? {
                if let Ok(known) = self.ctx.table_provider(table.clone()).await {
                    let most = columns.entry(table.table().to_string()).or_default();
                    *most = known.schema().fields().len().max(*most);
                }
            }
            chains::measured(statement, room, lowered, &columns, &another)?;
        }
        Ok(())
    }

    /// [`Engine::asked`], with the names the statement only calls for rows
    /// known to this task.
    async fn framed(&self, sql: Words<'_>, state: datafusion::execution::session_state::SessionState, statement: datafusion::sql::parser::Statement, may: Option<&[String]>) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
        let reads = datafusion::execution::context::SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
        if matches!(statement, datafusion::sql::parser::Statement::Explain(_)) {
            whose::here().iter().for_each(|watched| watched.explains());
        }
        let plan = state.statement_to_plan(statement).await?;
        let (plan, size) = made_first::planned(plan, chains::Room::of(&state), made_first::Parts::told(&state))?;
        if size > still_asked::LONG {
            held::takes_long();
        }
        {
            let _turn = still_asked::turn(&state).await;
            still_asked::aside(|| reads.verify_plan(&plan))?;
        }
        let frame = datafusion::dataframe::DataFrame::new(state, plan);
        #[cfg(test)]
        let may = may.filter(|_| !self.plan_unread.load(std::sync::atomic::Ordering::Relaxed));
        if let Some(may) = may {
            if !self.reads_within(sql, frame.logical_plan(), may).await? {
                return Err(datafusion::error::DataFusionError::External(Box::new(NotFor)));
            }
        }
        // DESCRIBE, of a table or of a question, says a column's type as
        // a question meets it. Nothing else of SHOW's kind is answered.
        use datafusion::logical_expr::logical_plan::information_schema::ColumnsDetail;
        use datafusion::logical_expr::{LogicalPlan, Show, ShowKind};
        let said = match frame.logical_plan() {
            LogicalPlan::Show(Show { kind: ShowKind::Describe { schema }, .. }) => Some(described(schema)?),
            LogicalPlan::Show(Show { kind: ShowKind::Columns { table_ref, detail: ColumnsDetail::Describe }, .. }) => {
                Some(described(&self.ctx.table_provider(table_ref.clone()).await?.schema())?)
            }
            LogicalPlan::Show(_) => return Err(datafusion::error::DataFusionError::Plan(SHOW_IS_OFF.to_string())),
            _ => None,
        };
        match said {
            Some(batch) => self.ctx.read_batch(batch),
            None => Ok(frame),
        }
    }

    /// Of the tables found in the catalog: the most that are kept (0:
    /// every one), how many there are now, and how many were let go of.
    pub fn tables_kept(&self) -> (usize, usize, u64) {
        self.registry.kept()
    }

    /// What those hold of themselves ([`Options::tables_kept_bytes`]), and
    /// the most they may (0: any number).
    pub fn tables_kept_bytes(&self) -> (u64, u64) {
        self.registry.kept_bytes()
    }

    /// The bytes the questions under way hold for what they work with,
    /// as [`Options::questions_memory_bytes`] counts them.
    pub fn questions_memory(&self) -> usize {
        self.ctx.runtime_env().memory_pool.reserved()
    }

    /// Of that, what is held still by questions the reader has let go of:
    /// on its way back.
    pub fn questions_memory_returning(&self) -> usize {
        self.gone.held()
    }

    /// The waits there have been for it: replies that waited for what
    /// their question held, and the questions that held memory still
    /// [`held::BACK_WITHIN`] after the reader let go of them.
    pub fn memory_waited(&self) -> held::Waited {
        self.gone.waited()
    }

    /// The most they may hold together; 0 where there is no most.
    pub fn questions_memory_limit(&self) -> usize {
        self.held.limit()
    }

    /// The most they have held together since the reader started.
    pub fn questions_memory_peak(&self) -> usize {
        self.held.peak()
    }

    /// The bytes of memory the reader holds past which a question is given
    /// no more ([`Options::memory_full_bytes`]; 0: no such mark), and how
    /// many times more was asked for past it.
    pub fn memory_full(&self) -> (u64, usize) {
        self.held.full()
    }

    /// How many questions were given up for what the process held, whatever
    /// was counted, and how many times what the reader keeps was let go of
    /// for it ([`given_up`]).
    pub fn given_up(&self) -> (u64, u64) {
        self.watch.counted()
    }

    /// How many questions wait for memory that others hold, how many have
    /// waited, and how often one was begun again ([`turns`]).
    pub fn waits_for_memory(&self) -> (usize, u64, u64) {
        self.turns.counted()
    }

    /// How many times a step was refused what it was about to make
    /// ([`asked`]).
    pub fn steps_refused(&self) -> u64 {
        self.left.refused()
    }

    /// What the scans hold of the row groups they are reading, and how
    /// they have waited. `None` where their room is not bounded
    /// ([`Options::scans_memory_bytes`]).
    pub fn scans_memory(&self) -> Option<ScansHeld> {
        let room = self.scan_room.as_ref()?;
        let seconds = |ns: &std::sync::atomic::AtomicU64| ns.load(Relaxed) as f64 / 1e9;
        let (free, waiting) = room.free_and_waiting();
        Some(ScansHeld {
            free,
            waiting,
            held: room.held(),
            most: room.most(),
            peak: room.held_most(),
            waited: (room.waits.load(Relaxed), seconds(&room.wait_ns)),
            high: room.high(),
            eased: (room.eased.load(Relaxed), seconds(&room.eased_ns)),
        })
    }

    /// The reader's long questions and the others, with what is counted of
    /// each.
    pub fn lanes(&self) -> &lanes::Lanes {
        &self.lanes
    }

    /// The plan of `frame`, made for `question`: what its scans are left
    /// to read is counted to the question as the plan is made, and each
    /// scan reads as the question's. Where that makes it a long question
    /// ([`lanes`]), it has its place among the long ones first, which it
    /// may wait for and may not get ([`Unanswered::Busy`]); and its plan is
    /// made again for a long question's partitions, where those are fewer.
    /// With the plan, what it is run with.
    ///
    /// With `asking`, and in a reader that was told of its peers, the
    /// question is asked of them in parts where it gains by that
    /// ([`Engine::divided`]): the plan is then of the parts put together,
    /// and how the question was divided is given with it. Without, and
    /// wherever the question is left to this reader, the plan is the
    /// reader's own as it was before there were peers. Which it was, and
    /// why, is said to the question ([`lanes::Question::decided`]).
    async fn planned_for(
        &self,
        frame: datafusion::dataframe::DataFrame,
        question: &Arc<lanes::Question>,
        mine: &held::Mine,
        asking: Option<&asking::Asking<'_>>,
    ) -> Result<(Arc<dyn datafusion::physical_plan::ExecutionPlan>, Arc<datafusion::execution::TaskContext>, Option<Arc<asking::Divided>>), Unanswered> {
        question.undecided();
        if let (Some(asks), Some(asking)) = (self.asks.get(), asking) {
            match self.divided(asks, asking, &frame, question, mine).await {
                Ok(Some(divided)) => return Ok(divided),
                Ok(None) => {}
                // What stands in the way of a part is no fault of the
                // question's, and nothing its asker asked for: the
                // question is this reader's own. So it is where it has no
                // room in parts ([`asking::asked_again`]).
                Err(Unanswered::Part(_)) => question.left_to_one(asking::OneReader::Refused),
                Err(Unanswered::Memory(_)) => question.left_to_one(asking::OneReader::NoRoom),
                Err(why) => return Err(why),
            }
        }
        let settings = &self.lanes.settings;
        let again = (settings.on() && (settings.partitions > 0 || settings.scan_streams > 0)).then(|| frame.clone());
        // What the plan's steps hold is counted to the question.
        let task = Arc::new(frame.task_ctx().with_runtime(mine.env()));
        question.planned_again();
        let plan = self.made_for(question, lanes::QUESTION.scope(question.clone(), plan_of(frame, true))).await.map_err(Unanswered::of)?;
        // A question that became long while its plan was made, by what the
        // indexes read for it, keeps the plan it has.
        let Some(why) = self.lanes.class(question, lanes::Shape::of(&plan)) else { return Ok((plan, task, None)) };
        self.lanes.seat(question, why).await.map_err(|full| Unanswered::Busy(anyhow::Error::new(full)))?;
        let Some(frame) = again else { return Ok((plan, task, None)) };
        let (mut state, logical) = frame.into_parts();
        // What the first plan is counted to hold goes back before the second
        // is made, and not after.
        drop(plan);
        if settings.partitions > 0 {
            state.config_mut().options_mut().execution.target_partitions = settings.partitions;
        }
        // What the question has counted of its plan until here is the
        // first plan's, and so is what has been counted of the tables it
        // scans: what is said of this question's plan is counted from
        // here, and so said once ([`Engine::stats`]).
        question.planned_again_from(Engine::counted_of(&self.scanned(&logical)));
        // Where rows' times were read to make the first plan ([`bound`]),
        // they are read again to make this one: the tables keep nothing of
        // a plan between two makings of it, as they keep nothing of what
        // the indexes were asked. Both readings are the question's, at the
        // scans' room and at the store's pace, and are counted to it whole.
        let plan = self.made_for(question, lanes::QUESTION.scope(question.clone(), plan_in(&mut state, &logical, true))).await.map_err(Unanswered::of)?;
        Ok((plan, Arc::new(datafusion::execution::TaskContext::from(&state).with_runtime(mine.env())), None))
    }

    /// The plan of the question `frame` asks, asked of the reader's peers
    /// in parts ([`asking`]): the parts put together, with what the plan is
    /// run with and how the question was divided. `None` where the
    /// question is this reader's own, and nothing was asked of anybody:
    /// what it is tells so before any plan is made ([`shared::alone`]), it
    /// reads another table than one of the reader's, it is forecast to
    /// read less than the reader's floor, it is a count that the
    /// dictionaries of few indexes tell ([`asking::Asks::counting_from`]),
    /// no peer is at hand, or it is long to plan
    /// ([`asking::PLANNED_BY_EACH`]). And where the plan of its part has no
    /// place to cut, which the peers that were asked meanwhile find
    /// of theirs, or is cut where the parts cost more than one reader's plan
    /// ([`shared::Cut::alone`]). A question that the table's list answers is
    /// answered by its whole plan here, and is not divided either
    /// ([`shared::answered_whole`]).
    ///
    /// The order is the order of what each step costs. The peers are
    /// asked before this reader plans its own part: a question that the
    /// indexes answer is all planning. Its own part is part 0, planned and
    /// classed as a part sent to it would be ([`Engine::part_planned_for`]):
    /// by the whole question as its part forecasts it, with a place among
    /// the long questions where it is one, and planned again for their
    /// partitions. Then every peer's reply is waited for to begin, and
    /// each part is held to this reader's own, its terms and the words of
    /// its cut ([`shared::Gathering`]). A part that did not come so is
    /// planned here, at the same version and the same instant, and its
    /// peer left out for a while, unless what stood in the way is the
    /// question's own ([`asking::NoPart`]). Only then is there a plan of
    /// the answer.
    async fn divided(
        &self,
        asks: &Arc<asking::Asks>,
        asking: &asking::Asking<'_>,
        frame: &datafusion::dataframe::DataFrame,
        question: &Arc<lanes::Question>,
        mine: &held::Mine,
    ) -> Result<Option<(Arc<dyn datafusion::physical_plan::ExecutionPlan>, Arc<datafusion::execution::TaskContext>, Option<Arc<asking::Divided>>)>, Unanswered> {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::execution::TaskContext;
        use datafusion::logical_expr::LogicalPlan;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
        // The question is this reader's own, for what is said.
        let left_to_one = |why: asking::OneReader| {
            question.left_to_one(why);
            Ok(None)
        };
        let (state, logical) = frame.clone().into_parts();
        if shared::alone(&logical).map_err(Unanswered::of)?.is_some() {
            return left_to_one(asking::OneReader::Kind);
        }
        let scanned = self.scanned(&logical);
        let [(_, table)] = scanned.as_slice() else { return left_to_one(asking::OneReader::Kind) };
        // Every reader plans the whole question for its part, and what a
        // plan takes to be made nothing counts: one that is long to plan
        // is this reader's own, which refuses it where it is more than a
        // reader plans. It is told from its words where they show it, so
        // that its plan is not arranged once more for this.
        let few = chains::Room::of(&state).no_more_than(asking::PLANNED_BY_EACH);
        let mut statement = chains::read(&state, asking.words.text).map_err(Unanswered::of)?;
        values::put(&mut statement, asking.words, chains::dialect_of(&state).as_ref()).map_err(Unanswered::of)?;
        if self.measured(&state, &statement, few).await.is_err() || written::held(&logical, few, f64::INFINITY).is_err() {
            return left_to_one(asking::OneReader::LongToPlan);
        }
        // What its scan would be left with, as the plan's own rules leave
        // it: from that and the table's list, the most it could read.
        let arranged = state.optimize(&logical).map_err(Unanswered::of)?;
        if written::arranged(&arranged, few).is_err() {
            return left_to_one(asking::OneReader::LongToPlan);
        }
        if shared::alone_as_arranged(&arranged).map_err(Unanswered::of)?.is_some() {
            return left_to_one(asking::OneReader::Kind);
        }
        let mut filters = Vec::new();
        arranged.apply(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                filters.extend(scan.filters.iter().cloned());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(Unanswered::of)?;
        // A count that the indexes group is the scan of a table of its own,
        // which has its filters and hands none to the scan above: it is
        // forecast by them where they are a time alone, and as if it had
        // none, by every file of the table, where they are not.
        let of_groups = match counts::of_one_grouping(&arranged).map_err(Unanswered::of)? {
            Some(filters) => table.forecast_of_groups(&filters).await.map_err(Unanswered::of)?,
            None => None,
        };
        let forecast = match of_groups {
            Some(forecast) => forecast,
            None => table.forecast(&filters, shared::counts_rows_alone(&arranged)).await.map_err(Unanswered::of)?,
        };
        question.asks_indexes(forecast.indexes);
        if forecast.bytes < asks.floor() {
            return left_to_one(asking::OneReader::ReadsLittle);
        }
        if let Some(why) = forecast.indexes.and_then(|indexes| asks.counts_alone(indexes)) {
            return left_to_one(why);
        }
        let peers = asks.at_hand();
        if peers.is_empty() {
            return left_to_one(asking::OneReader::NoPeer);
        }
        let run_with = |state: &datafusion::execution::SessionState| Arc::new(TaskContext::from(state).with_runtime(mine.env()));
        question.planned_again();
        if let Some(whole) = self.made_for(question, lanes::QUESTION.scope(question.clone(), shared::answered_whole(&state, &logical))).await.map_err(Unanswered::of)? {
            // It reads nothing, and is long by nothing.
            self.lanes.class(question, lanes::Shape::of(&whole));
            question.left_to_one(asking::OneReader::List);
            return Ok(Some((whole, run_with(&state), None)));
        }
        // The instant every part's `now()` is, in whole nanoseconds, which
        // is how it is said to the peers: this reader's part is planned
        // at what they are told and not a fraction beside it.
        let asked_ns = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |since| i64::try_from(since.as_nanos()).unwrap_or(i64::MAX));
        let asked = std::time::UNIX_EPOCH + Duration::from_nanos(asked_ns as u64);
        let versions = std::collections::BTreeMap::from([table.asked_at().await.map_err(Unanswered::of)?]);
        let of = peers.len() + 1;
        let room = mine.env().memory_pool.clone();
        // Every peer at once, each for a part of its own, counted from 1.
        // Let go of, an asking ends, and the peer's work with it: so does
        // every return from here on that is not the plan of the parts.
        let sent: Vec<asking::Asked> = peers.iter().enumerate().map(|(nth, peer)| asks.ask(peer, asking, nth + 1, of, asked_ns, &versions, &room)).collect();
        // This reader's own part, as a part sent to it is planned.
        let settings = &self.lanes.settings;
        let own = |part: usize, state: datafusion::execution::SessionState| self.made_for(question, lanes::QUESTION.scope(question.clone(), shared::made(part, of, asked, versions.clone(), state, &logical)));
        // Counted alone: a whole plan that did not answer is not read.
        question.planned_again();
        let Some(mut made) = own(0, state.clone()).await.map_err(Unanswered::of)? else { return left_to_one(asking::OneReader::Kind) };
        // Where the question told nothing of its cost in parts, the cut of
        // its plan does: rows that would all cross to this reader, or a
        // few rows of the table, are this reader's own to find.
        if made.cut.alone().is_some() {
            return left_to_one(asking::OneReader::Kind);
        }
        let mut plain = state;
        if let Some(why) = self.lanes.class_among(question, lanes::Shape::of(made.cut.below()), of) {
            self.lanes.seat(question, why).await.map_err(|full| Unanswered::Busy(anyhow::Error::new(full)))?;
            if settings.partitions > 0 || settings.scan_streams > 0 {
                if settings.partitions > 0 {
                    plain.config_mut().options_mut().execution.target_partitions = settings.partitions;
                }
                // As in [`Engine::planned_for`]: what is said of the
                // question's plan is counted from here, and so said once.
                // What the first plan is counted to hold goes back before
                // the second is made.
                drop(made);
                question.planned_again_from(Engine::counted_of(&scanned));
                let Some(again) = own(0, plain.clone()).await.map_err(Unanswered::of)? else { return left_to_one(asking::OneReader::Kind) };
                made = again;
            }
        }
        let (task, streams) = (run_with(&made.state), made.state.config().target_partitions());
        let (columns, order, terms) = (made.cut.below().schema(), made.cut.order().cloned(), made.share.terms());
        let at_their_ends = made.cut.keeps_a_few();
        let mut gathering = shared::Gathering::of(&made.share, made.cut);
        let reads = gathering.reads().to_string();
        let divided = Arc::new(asking::Divided::of(of, gathering.kind(), at_their_ends));
        asks.in_parts(of);
        let best_groups = self.best_groups;
        let mut sent = sent.into_iter();
        while let Some(asked_of) = sent.next() {
            let (part, peer) = (asked_of.part, asked_of.peer.clone());
            // The part run by this reader, where the peer's is lost when
            // the answer is being worked out and none of it was handed
            // on: planned then, as this reader's own part was, held to
            // the same terms and the same cut, and run as one stream.
            let here: asking::Here = {
                let (plain, logical, versions, question, terms, reads) = (plain.clone(), logical.clone(), versions.clone(), question.clone(), terms.clone(), reads.clone());
                Arc::new(move |task: Arc<TaskContext>| -> std::pin::Pin<Box<dyn std::future::Future<Output = datafusion::error::Result<datafusion::execution::SendableRecordBatchStream>> + Send>> {
                    let (plain, logical, versions, question, terms, reads) = (plain.clone(), logical.clone(), versions.clone(), question.clone(), terms.clone(), reads.clone());
                    Box::pin(async move {
                        let planning = lanes::QUESTION.scope(question.clone(), shared::made(part, of, asked, versions, plain, &logical));
                        let made = parquet_io::PLANNED_FOR.scope(question.share().clone(), planning).await?.ok_or_else(|| shared::refused("this reader finds no place to cut the plan of a part it runs in a peer's place"))?;
                        if made.share.terms() != terms || made.cut.reads() != reads {
                            return Err(shared::refused("a part this reader runs in a peer's place is planned on other terms than its own part was, or cut elsewhere"));
                        }
                        let gives = made.cut.given(streams)?;
                        let gives: Arc<dyn ExecutionPlan> = if gives.output_partitioning().partition_count() > 1 { Arc::new(CoalescePartitionsExec::new(gives)) } else { gives };
                        // As the rows of any plan are read ([`Engine::rows_of`]).
                        let (gives, task) = provider::few_at_once(gives, task, best_groups)?;
                        gives.execute(0, task)
                    })
                })
            };
            let theirs = match asked_of.begun().await {
                Ok(coming) => {
                    let on_our_terms = coming.terms == terms;
                    asking::PartExec::new(coming, columns.clone(), order.as_ref(), here, divided.clone())
                        .and_then(|theirs| {
                            let (terms, reads) = (theirs.terms.clone(), theirs.cut.clone());
                            gathering.take(part, &terms, &reads, Arc::new(theirs))
                        })
                        .map_err(|refused| asking::NoPart::unfit(on_our_terms, refused))
                }
                Err(why) => Err(why),
            };
            // Refused, busy, away, of another build, on other terms or
            // cut elsewhere: the part is this reader's, planned now.
            if let Err(why) = theirs {
                if why.no_room {
                    // What the others hold is back before the question is
                    // begun again of this reader alone.
                    drop(gathering);
                    for other in sent {
                        other.let_go().await;
                    }
                    return Err(Unanswered::Memory(anyhow::Error::msg(why.why)));
                }
                asks.gave_none(&peer, &why);
                asks.runs_here(&divided);
                let Some(ours) = own(part, plain.clone()).await.map_err(Unanswered::of)? else { return left_to_one(asking::OneReader::Kind) };
                let gives = ours.cut.given(streams).map_err(Unanswered::of)?;
                gathering.take(part, &ours.share.terms(), ours.cut.reads(), gives).map_err(Unanswered::of)?;
            }
        }
        let plan = gathering.over().map_err(Unanswered::of)?;
        Ok(Some((plan, task, Some(divided))))
    }

    /// The plan `making` makes for `question`, with the reading the plan
    /// is of let go of where the making ends with no plan: where it
    /// fails, and where it is itself let go of, as a question's is whose
    /// time is over while its plan is made.
    ///
    /// A plan's making reads rows in two places: where a count is of rows
    /// the indexes do not count ([`provider::LogsTable::count_by`]), and
    /// where the rows asked for are the first of an order by time, the
    /// times of the row groups that may hold them ([`bound`]). Both by
    /// tasks of its own, whose scans are made in the making's own task
    /// and so are the question's and of the plan's reading: their row
    /// groups wait for the scans' room and their reads at a table's
    /// pace, and a row group of a reading that is gone is given no room
    /// and ends there. The making ends those tasks when it ends, and to end
    /// a task is to tell it to end when a thread next takes it. Until one
    /// does, a row group of its would stand in the room's line, and a
    /// read of its at the pace, as those of a question that still asks;
    /// and the reply to a question that failed waits for exactly those
    /// tasks ([`held::Mine::back`]), as a question begun again for a
    /// table that moved on does ([`held::Mine::back_before_again`]). With
    /// the reading let go of they have no turn from the moment the making
    /// ends ([`parquet_io::Reading`]), and what each holds is given back
    /// when its task is ended, as before. So where one of them fails: the
    /// failure ends the making when the making next runs, the making's
    /// end lets go of the reading, and the others have no turn from then
    /// on. Until the making has run they read on as they did.
    ///
    /// A plan made after that is of a reading of its own
    /// ([`parquet_io::RoomShare::plans_again`]), as the plan of a question
    /// begun again is. What a plan's making asks of the files' footers
    /// and indexes is of no reading, and is read to its end as it was.
    async fn made_for<T, E>(&self, question: &lanes::Question, making: impl std::future::Future<Output = Result<T, E>>) -> Result<T, E> {
        struct Making {
            reading: Arc<parquet_io::Reading>,
            room: Option<Arc<parquet_io::ScanRoom>>,
            made: bool,
        }
        impl Drop for Making {
            fn drop(&mut self) {
                if !self.made {
                    self.reading.let_go(self.room.as_ref());
                }
            }
        }
        let mut of = Making { reading: question.share().reading(), room: self.scan_room.clone(), made: false };
        let plan = making.await?;
        of.made = true;
        Ok(plan)
    }

    /// The plan of the part `sent` of the question `frame` asks, made for
    /// `question` as [`Engine::planned_for`] makes a whole question's, with
    /// what the reply says of the part beside its columns. Two things are
    /// not as there. The plan is made in the session the part is told to
    /// ([`shared::Sent::planned`]), at the instant the question was asked,
    /// and is held there to what planning may take as any question's is.
    /// And the part is classed by the whole question, as its own plan
    /// forecasts that ([`lanes::Lanes::class_among`]): the part of a long
    /// question has a place among those of the long parts, or is told at
    /// once that there is none ([`Unanswered::Busy`]), and its plan is made again
    /// for a long question's partitions, each time of a share of its own.
    async fn part_planned_for(
        &self,
        frame: datafusion::dataframe::DataFrame,
        sent: &shared::Sent,
        question: &Arc<lanes::Question>,
        mine: &held::Mine,
    ) -> Result<(Arc<dyn datafusion::physical_plan::ExecutionPlan>, Arc<datafusion::execution::TaskContext>, std::collections::HashMap<String, String>), Unanswered> {
        let settings = &self.lanes.settings;
        let (state, asked) = frame.into_parts();
        let again = (settings.on() && (settings.partitions > 0 || settings.scan_streams > 0)).then(|| state.clone());
        let handed = |planned: shared::Planned| (planned.gives, Arc::new(planned.task.with_runtime(mine.env())), planned.said);
        question.is_a_part();
        question.planned_again();
        let planned = self.made_for(question, lanes::QUESTION.scope(question.clone(), sent.planned(state, &asked))).await.map_err(Unanswered::of)?;
        let Some(why) = self.lanes.class_among(question, lanes::Shape::of(&planned.gives), sent.parts()) else { return Ok(handed(planned)) };
        self.lanes.seat(question, why).await.map_err(|full| Unanswered::Busy(anyhow::Error::new(full)))?;
        let Some(mut state) = again else { return Ok(handed(planned)) };
        // As in [`Engine::planned_for`]: what the first plan is counted to
        // hold goes back before the second is made.
        drop(planned);
        if settings.partitions > 0 {
            state.config_mut().options_mut().execution.target_partitions = settings.partitions;
        }
        // As in [`Engine::planned_for`]: what is said of the part's plan is
        // counted from here, and so said once.
        question.planned_again_from(Engine::counted_of(&self.scanned(&asked)));
        let planned = self.made_for(question, lanes::QUESTION.scope(question.clone(), sent.planned(state, &asked))).await.map_err(Unanswered::of)?;
        Ok(handed(planned))
    }

    /// The rows of `plan`, which is `question`'s: read on the long
    /// questions' threads where it is a long one and they have their own.
    /// Those are the reader's own askers' as its other threads are: the
    /// rows of a part of another reader's question (`of_a_part`) are read
    /// where the part is answered ([`home`]), long or not.
    /// When they are let go of, the reading the plan's scans are of is
    /// marked as gone, and has no turn from then on at the scans' room or
    /// at a table's pace ([`parquet_io::Reading`]).
    fn rows_of(&self, plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>, context: Arc<datafusion::execution::TaskContext>, question: &lanes::Question, of_a_part: bool) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
        // The reading of the plan just made, which is this one.
        let reading = question.share().reading();
        if let Some(watched) = whose::here() {
            watched.runs().map_err(|why| datafusion::error::DataFusionError::External(Box::new(why)))?;
        }
        let (plan, context) = provider::few_at_once(plan, context, self.best_groups)?;
        let plan = figures::in_turns(plan)?;
        let rows = match self.lanes.threads().filter(|_| question.is_long() && !of_a_part) {
            Some(threads) => lanes::Lanes::stream_on(threads, plan, context),
            None => match datafusion::physical_plan::execute_stream(plan, context) {
                Ok(rows) => rows,
                // A plan that could not be begun may have begun steps
                // before the one that failed, and those are told to end
                // as rows let go of are: its reading is let go of here,
                // as it is with them.
                Err(why) => {
                    reading.let_go(self.scan_room.as_ref());
                    return Err(why);
                }
            },
        };
        Ok(lanes::Lanes::let_go_with(rows, reading, self.scan_room.clone()))
    }

    /// Read the version and the list of files of each table `sql` names,
    /// unless that is done: a question is planned with what a table says
    /// its indexes hold. A table the question does not name is left alone,
    /// so that one that cannot be read fails the questions about it and no
    /// others. A question that does not parse names none here, and is told
    /// so when it is planned.
    async fn load_named(&self, sql: &str) -> Result<()> {
        let state = self.ctx.state();
        let Ok(statement) = chains::read(&state, sql) else { return Ok(()) };
        let Ok(named) = state.resolve_table_references(&statement) else { return Ok(()) };
        // A name the question only calls for rows (`range(1, 5)`) is SQL's
        // own, and no table: one of the reader's of that name is not read
        // for it.
        let functions = |name: &str| state.table_functions().contains_key(name);
        let called = called_for_rows(&statement, state.config_options().sql_parser.enable_ident_normalization, &functions).unwrap_or_default();
        // As the tables are kept: a name alone for one the reader was told,
        // `namespace.table` for one found in a catalog.
        let named = named
            .iter()
            .filter(|table| !called.contains(*table))
            .flat_map(|table| match table.schema() {
                // Named with the default workspace, it is the table the
                // reader was started with if there is one of the name.
                Some(namespace) if namespace == siglake::server::DEFAULT_WORKSPACE => vec![format!("{namespace}.{}", table.table()), table.table().to_string()],
                Some(namespace) => vec![format!("{namespace}.{}", table.table())],
                None => vec![table.table().to_string()],
            });
        for table in named.flat_map(|name| self.registry.called(&name)) {
            // Other questions wait for the one that reads it.
            home::at_home(async move { table.load().await }).await??;
        }
        Ok(())
    }

    /// The plan DataFusion would run for `sql`.
    pub async fn explain(&self, sql: &str) -> Result<String> {
        self.explained(sql, None).await.map_err(Unanswered::said)
    }

    /// The plan DataFusion would run for `sql`, or why there is none: told
    /// as it is told of the question itself, so that a statement that does
    /// not read is refused for that whatever it names, and what is not the
    /// asker's doing is not said to be. Given `may`, a plan that reads of
    /// a workspace not among them is refused as the question would be
    /// ([`Within::workspaces`]).
    pub async fn explained(&self, sql: impl Into<Words<'_>>, may: Option<&[String]>) -> Result<String, Unanswered> {
        let (question, mine) = (self.watch.begin(), self.mine());
        question.counts(&mine.own());
        let sql = sql.into();
        question.or_over(self.plan_told(sql, may)).await.map_err(|why| why.asked_with(sql))
    }

    async fn plan_told(&self, sql: Words<'_>, may: Option<&[String]>) -> Result<String, Unanswered> {
        #[cfg(test)]
        self.fault();
        // Making a plan reads of the files' metadata as a question does,
        // and it is a question to what the reader holds: under way while
        // the plan is made, and what it took past the allowance is let go
        // of when it has been made or given up ([`settle`]).
        let _ended = self.settling.begin();
        self.load_named(sql.text).await.map_err(Unanswered::failed)?;
        let frame = self.asked(sql, may).await.map_err(|err| self.unasked(sql.text, err))?;
        let _held = self.scanned(frame.logical_plan());
        // What the scans were planned to read, before any row is: the files,
        // row groups and rows the tables' lists, indexes and footers left,
        // and the bytes the columns asked for take in them, as they are
        // reckoned and at the most. Counted to this plan as its scans
        // were made ([`parquet_io::RoomShare::plans`]): nothing of a question
        // planned at the same instant is in it, whoever asked that one.
        let question = self.lanes.plan_only();
        // Rows are read to make it where it counts rows the indexes do
        // not ([`Engine::made_for`]), and their row groups wait for the
        // scans' room as a question's do: whoever began this work lets go
        // of them with it, as of a question's ([`held::reads_for`]). What
        // the work gives is the plan's words, and no row is read once it
        // has them.
        held::reads_for(question.share(), self.scan_room.as_ref());
        let plan = parquet_io::PLANNED_FOR.scope(question.share().clone(), self.made_for(&question, lanes::QUESTION.scope(question.clone(), plan_of(frame, false)))).await.map_err(Unanswered::of)?;
        let [files, row_groups, rows, bytes, most] = question.planned();
        let mut text = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        text.push_str(&format!("planned: {files} files, {row_groups} row groups, {rows} rows, {bytes} to {most} bytes\n"));
        // And which kind of question that makes it, where a reader holds
        // its long questions apart: said, and no place is taken.
        if self.lanes.settings.on() {
            let shape = lanes::Shape::of(&plan);
            let kind = match self.lanes.class(&question, shape) {
                Some(why) => format!("long, by its {}", why.name()),
                None if shape.few => "short: its scans stop at the few rows kept".to_string(),
                None => "short".to_string(),
            };
            text.push_str(&format!("kind: {kind}\n"));
        }
        Ok(text)
    }

    /// For a test: the plan `sql` is run by. It is not the plan
    /// [`Engine::explained`] gives where rows' times are read to make it
    /// ([`bound`]), and is read for as a question's own is: its making is a
    /// question's that takes no place among the long ones, and the reads
    /// it makes are that question's.
    #[cfg(test)]
    pub(crate) async fn plan_run(&self, sql: &str) -> Result<String> {
        self.load_named(sql).await?;
        let frame = self.asked(sql, None).await?;
        let question = self.lanes.plan_only();
        let plan = parquet_io::PLANNED_FOR.scope(question.share().clone(), lanes::QUESTION.scope(question.clone(), plan_of(frame, true))).await?;
        let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        Ok(text)
    }

    /// The answer to `sql`, however long it takes and however many rows it has.
    pub async fn run(&self, sql: &str) -> Result<Answer> {
        self.run_within(sql, Within::default()).await.map_err(Unanswered::said)
    }

    #[cfg(test)]
    fn fault(&self) {
        if self.faults.load(std::sync::atomic::Ordering::Relaxed) {
            panic!("a fault made for a test, with words of its own: /the/readers/own/path");
        }
    }

    /// The answer to `sql` within what a question may take, or why there is none.
    pub async fn run_within(&self, sql: &str, within: Within) -> Result<Answer, Unanswered> {
        self.run_known(Put::Sql(sql.into()), within, &|_| ()).await
    }

    /// The answer to what is `asked` of a table's attributes within what a
    /// question may take, as it is sent, or why there is none.
    pub async fn attributes_within(&self, asked: &Arc<attributes::Asked>, within: Within) -> Result<String, Unanswered> {
        let most = within.bytes;
        let answer = self.run_known(Put::Attributes(asked), within, &|_| ()).await?;
        attributes::told(asked, &answer, most)
    }

    /// [`Engine::run_within`], with `told` told why there is no answer the
    /// moment it is known, where the reply then waits ([`Told`]).
    pub(crate) async fn run_known(&self, put: impl Into<Put<'_>>, within: Within, told: &(dyn Fn(&Unanswered) + Send + Sync)) -> Result<Answer, Unanswered> {
        #[cfg(test)]
        self.fault();
        let put = put.into();
        let asked = tokio::time::Instant::now();
        let until = within.time.and_then(|limit| asked.checked_add(limit));
        let mut mine = self.mine();
        // When it was refused first, and how often it was begun again since.
        let (mut first, mut again, mut wanted) = (None, 0, turns::Holds::default());
        // The question as it was last begun: watched until its asker is told
        // and what it held is back, below, and not counted back by the watch
        // before that ([`given_up`]).
        let mut last = None;
        let answer = loop {
            let (question, began) = (self.watch.begin(), asked.elapsed());
            question.counts(&mine.own());
            let answer = question.or_over(self.answer(put, &within, &mut mine));
            let mut answer = match (until, within.time) {
                // Letting the question go ends the reading for it; what it has
                // asked of a file's index by then is answered and kept or let go.
                (Some(until), Some(limit)) => tokio::time::timeout_at(until, answer).await.unwrap_or(Err(Unanswered::Time(limit))),
                _ => answer.await,
            };
            if let (Ok(answer), 1..) = (&mut answer, again) {
                answer.stats["waited_for_memory_ms"] = json!(began.as_secs_f64() * 1e3);
            }
            let Err(Unanswered::Memory(why)) = answer else {
                last = Some(question);
                break answer;
            };
            // Refused, while others hold much: they are waited for, and it is
            // begun again ([`turns`]).
            let had = turns::Holds { counted: mine.own().most() as u64, taken: question.had() }.at_least(wanted);
            let others = turns::Holds { counted: (self.questions_memory() as u64).saturating_sub(mine.own().held() as u64), taken: self.watch.others(Some(&question)) };
            let said = why.to_string();
            let for_others = (mine.own().was_refused() || held::is_of_all(&said)) && !said.starts_with(TOO_MUCH_TEXT);
            if !for_others || first.is_none() && !self.turns.is_much(others) {
                last = Some(question);
                break Err(Unanswered::Memory(why));
            }
            let first = *first.get_or_insert_with(tokio::time::Instant::now);
            mine.back(until).await;
            drop(question);
            let next = self.mine();
            if !self.turns.wait_for(had, first, until, &next.own(), &|| self.watch.others(None)).await {
                break Err(Unanswered::Memory(turns::waited(why, first.elapsed(), again)));
            }
            (mine, again, wanted) = (next, again + 1, had.and_more());
        };
        // A question refused or failed, for whatever reason but its time:
        // the reading for it is let go of, and what it held is given back
        // as its tasks end, which is not at once. Let go of with its rows
        // ([`Engine::rows_of`]), or where the making of its plan ended
        // ([`Engine::made_for`]): before this wait either way, so that
        // none of those tasks is given room or a time at a pace while it
        // is waited for. Its asker is told once
        // that is done, and no later than the question's own time: so that
        // what is asked the moment the reply arrives is not refused for
        // what this question held. One out of time is told so when its
        // time is over, as it always was, and an answer is not kept from
        // its asker: what those hold still is on its way back, and nothing
        // waits for it ([`held::Gone`]).
        let answer = answer.map_err(|why| match (put, why) {
            (Put::Attributes(_), Unanswered::Size(most)) => attributes::too_long("what was found", most),
            (Put::Sql(words), why) => why.to_its_asker(within.of_every_workspace()).asked_with(words),
            (_, why) => why.to_its_asker(within.of_every_workspace()),
        });
        if let Err(why) = &answer {
            if !matches!(why, Unanswered::Time(_)) {
                told(why);
                mine.back(until).await;
            }
        }
        drop(last);
        answer
    }

    /// A question's hold on its own count of what the questions hold
    /// together.
    pub(crate) fn mine(&self) -> held::Mine {
        let mine = held::Mine::of(self.held.clone(), &self.ctx.runtime_env(), self.gone.clone());
        // Of a question begun again.
        if let Some(question) = whose::here() {
            question.counts(&mine.own());
        }
        #[cfg(test)]
        {
            let held_after = *self.held_after.lock().expect("a test's memory");
            if let Some((bytes, after)) = held_after {
                let step = datafusion::execution::memory_pool::MemoryConsumer::new("a task that is slow to end").register(&mine.env().memory_pool);
                step.grow(bytes);
                let (own, no_longer) = (mine.own(), self.held_no_longer.clone());
                tokio::spawn(async move {
                    while !own.was_let_go() {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    tokio::select! {
                        () = tokio::time::sleep(after) => {}
                        () = no_longer.notified() => {}
                    }
                    drop(step);
                });
            }
        }
        mine
    }

    /// `frame`, as the question `mine` is of asked it: what is made of its
    /// plan finds the question's count in its session ([`held::own_of`]).
    fn of_question(frame: datafusion::dataframe::DataFrame, mine: &held::Mine) -> datafusion::dataframe::DataFrame {
        let (mut state, plan) = frame.into_parts();
        state.config_mut().set_extension(mine.own());
        datafusion::dataframe::DataFrame::new(state, plan)
    }

    /// What a question's figures are counted from. What the reader does
    /// not keep between questions is let go of when a question ends, and by
    /// default nothing is let go of here: a reader told to keep nothing
    /// lets go of all of it here as well ([`settle`]).
    ///
    /// The question's clock starts before any of that: what beginning costs
    /// is waited for by the asker like the rest, so it is in the question's
    /// time and said by itself (`begin_ms`).
    fn begin(&self, within: &Within) -> Begun {
        let started = Instant::now();
        #[cfg(test)]
        if let Some(slow) = *self.slow_to_begin.lock().expect("a test's wait") {
            std::thread::sleep(slow);
        }
        let ended = self.settling.begin();
        self.reads.take_longest_gap();
        let whole = within.of_every_workspace();
        let before = self.sums();
        Begun { tables: Vec::new(), ended, before, started, beginning: started.elapsed(), loaded: Duration::ZERO, framed: Duration::ZERO, planned: Duration::ZERO, again: 0, whole, share: Arc::default(), to_read: Vec::new(), question: None, divided: None, alone: false }
    }

    /// The reader's tables that `plan` scans, wherever in it and in a
    /// subquery of it as well, each once and with the name it is kept
    /// under: the walk [`Engine::reads_within`] holds a token to.
    fn scanned(&self, plan: &datafusion::logical_expr::LogicalPlan) -> Vec<(String, Arc<LogsTable>)> {
        use datafusion::common::tree_node::TreeNodeRecursion;
        let mut scanned: Vec<(String, Arc<LogsTable>)> = Vec::new();
        let _ = plan.apply_with_subqueries(|node| {
            if let datafusion::logical_expr::LogicalPlan::TableScan(scan) = node {
                if let Ok(provider) = datafusion::datasource::source_as_provider(&scan.source) {
                    if let Some(kept) = table_read(provider.as_ref()).and_then(|table| self.registry.of_these(table)) {
                        self.registry.touch(&kept);
                        if !scanned.iter().any(|(_, table)| Arc::ptr_eq(table, &kept.table)) {
                            scanned.push((kept.name.clone(), kept.table.clone()));
                        }
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
        scanned
    }

    /// What is `put`, as DataFusion holds it.
    async fn frame_of(&self, put: Put<'_>, may: Option<&[String]>) -> Result<datafusion::dataframe::DataFrame, Unanswered> {
        match put {
            Put::Sql(sql) => self.asked(sql, may).await.map_err(|err| self.unasked(sql.text, err)),
            Put::Attributes(asked) => self.asked_of_attributes(asked, may).await.map_err(Unanswered::of),
        }
    }

    /// The plan of what is asked of a table's attributes. It is held to
    /// the workspaces `may` names as the plan of a question in SQL is:
    /// before the table is looked for, by the name it is asked under, and
    /// by the plan once it is made.
    async fn asked_of_attributes(&self, asked: &Arc<attributes::Asked>, may: Option<&[String]>) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
        use datafusion::error::DataFusionError;
        let not_for = || DataFusionError::External(Box::new(NotFor));
        let named = asked.reference();
        if may.is_some_and(|may| !may.iter().any(|workspace| workspace == "*" || workspace == workspace_named(&named))) {
            return Err(not_for());
        }
        let table = self.ctx.table_provider(named.clone()).await.map_err(|err| match err.find_root() {
            // In the words a question in SQL is told so.
            DataFusionError::Plan(_) => DataFusionError::Plan(format!("table '{named}' not found")),
            _ => err,
        })?;
        // The reader's schemas give no table but its own.
        let Ok(table) = (table as Arc<dyn std::any::Any + Send + Sync>).downcast::<LogsTable>() else {
            return Err(DataFusionError::Internal(format!("{} is no table of records", asked.table)));
        };
        let plan = attributes::plan(table, asked.clone())?;
        // It is held to what a question's plan may be, as any is, small as it is.
        let state = self.ctx.state();
        written::held(&plan, chains::Room::of(&state), f64::INFINITY)?;
        if let Some(may) = may {
            if !self.reads_within("", &plan, may).await? {
                return Err(not_for());
            }
        }
        Ok(datafusion::dataframe::DataFrame::new(state, plan))
    }

    async fn answer(&self, put: Put<'_>, within: &Within, mine: &mut held::Mine) -> Result<Answer, Unanswered> {
        let may = within.workspaces.as_deref();
        let mut begun = self.begin(within);
        let started = begun.started;
        // A look at attributes reads its table as its plan is made: nothing
        // of the plan rests on what the table's indexes hold.
        if let Put::Sql(sql) = put {
            self.load_named(sql.text).await.map_err(Unanswered::failed)?;
        }
        begun.loaded = started.elapsed();
        // What this question holds of the scans' room, whichever of its scans holds it.
        let share = begun.share.clone();
        // Whoever began this work lets go of what the question reads
        // the moment it lets go of the work ([`held::reads_for`]).
        held::reads_for(&share, self.scan_room.as_ref());
        let question = self.lanes.question_of(share.clone());
        // When the question is given up, for the parts of it that are
        // asked of the reader's peers ([`asking`]); and whether it was
        // asked again of this reader alone, a part having been lost.
        let until = within.time.and_then(|limit| tokio::time::Instant::now().checked_add(limit));
        let mut alone = false;
        let mut divided;
        let (columns, (written, rows, truncated)) = loop {
            // A plan made again is counted alone: what the one before it
            // was planned to read is not read.
            share.plans_again();
            divided = None;
            whose::here().iter().for_each(|watched| watched.plans());
            let mut scanned = Vec::new();
            let answer = async {
                let frame = Engine::of_question(self.frame_of(put, may).await?, mine);
                scanned = self.scanned(frame.logical_plan());
                begun.scans(&scanned);
                let framed = started.elapsed();
                let columns: Vec<String> = frame.schema().fields().iter().map(|f| f.name().clone()).collect();
                // What is asked of a table's attributes has no words in SQL that a peer
                // could be asked a part of: it is answered by this reader alone.
                let asking = match put {
                    Put::Sql(sql) if !alone => Some(asking::Asking { words: sql, workspaces: within.workspaces.as_deref(), until }),
                    _ => None,
                };
                let (plan, context, parts) = parquet_io::PLANNED_FOR.scope(share.clone(), self.planned_for(frame, &question, mine, asking.as_ref())).await?;
                divided = parts;
                let planned = started.elapsed();
                let gathered = gathered(self.rows_of(plan, context, &question, false).map_err(Unanswered::of)?, within, started).await?;
                Ok::<_, Unanswered>((columns, gathered, framed, planned))
            }
            .await;
            // A part of it was lost when some of the part had been worked
            // into the answer ([`asking::Lost`]), or there was no room for
            // the parts together ([`asking::asked_again`]). Nothing of the
            // answer was given, so the question is asked of this reader
            // alone, once: with a count of its own of what it holds, when
            // what the reading that is not kept held is back.
            if divided.is_some() && matches!(answer, Err(Unanswered::Peer(_) | Unanswered::Memory(_))) {
                (alone, begun.alone) = (true, true);
                mine.back_before_again().await;
                *mine = self.mine();
                continue;
            }
            // A table read for the first time may have been read a commit
            // behind, see [`LogsTable::settle`]: then the newest version is
            // held by now, and the answer, or the failure, is not kept.
            // Of the tables its plan scans, and of no other: a question
            // neither waits for the look at a table it does not read, of
            // another workspace it may be, nor is told that the look failed.
            let mut moved = false;
            for (_, table) in &scanned {
                moved |= table.settle().await.map_err(Unanswered::failed)?;
            }
            if !moved {
                let (columns, gathered, framed, planned) = answer?;
                (begun.framed, begun.planned) = (framed, planned);
                begun.to_read = scanned.iter().map(|(_, table)| share.planned(Some(table.planned_as()))).collect();
                break (columns, gathered);
            }
            begun.again += 1;
            // Begun again with a count of its own, once what the reading
            // that is not kept held has been given back: that reading is
            // let go of, and its tasks hold what they held until they have
            // ended. Were it not waited for, it could be what the reading
            // begun now is refused for, and it would be held still when
            // the reply is sent, which waits for the last reading's only.
            // Within the question's time, as all of this is: where that
            // reading has not given back what it held by then, the wait
            // ends with the question's time, and the question is out of
            // time.
            mine.back_before_again().await;
            *mine = self.mine();
        };
        begun.question = Some(question);
        begun.divided = divided;
        Ok(Answer { written, rows, columns, truncated, stats: self.stats(&begun) })
    }

    /// The answer to `sql` a batch at a time, within what a question may
    /// take: the time is counted to the last row, and of the rows no more
    /// than the most are given. What can be told of the question before any
    /// row is read is told here: that it does not parse, or names what is
    /// not there.
    pub async fn rows_within(&self, sql: &str, within: Within) -> Result<Rows, Unanswered> {
        self.rows_known(sql, within, None).await
    }

    /// [`Engine::rows_within`], with `told` told why there is no answer the
    /// moment it is known, here and as the rows are read ([`Told`]).
    pub(crate) async fn rows_known(&self, sql: impl Into<Words<'_>>, within: Within, told: Option<Told>) -> Result<Rows, Unanswered> {
        self.rows_begun(sql.into(), within, told, None).await
    }

    /// The part `sent` of the question `sql`, a batch at a time: what the
    /// part gives where the question's plan is cut, for the reader that
    /// asked for it to put with the other parts ([`shared`]). It is a
    /// question here as any is: within what one may take and of the
    /// workspaces its asker may read (`within`), with a count of its own of
    /// what it holds, and with its place among the questions answered at
    /// once, which whoever calls this gave it. [`Rows::schema`] says beside
    /// the columns the terms the part was planned on and the words of its
    /// cut. Refused, and not failed, where this reader does not answer the
    /// part as it was asked ([`Unanswered::Part`]).
    pub(crate) async fn part_known(&self, sql: impl Into<Words<'_>>, within: Within, sent: shared::Sent, told: Option<Told>) -> Result<Rows, Unanswered> {
        self.rows_begun(sql.into(), within, told, Some(sent)).await
    }

    /// [`Engine::rows_known`], or [`Engine::part_known`] where the question
    /// is asked for a `part` of it.
    async fn rows_begun(&self, sql: Words<'_>, within: Within, told: Option<Told>, part: Option<shared::Sent>) -> Result<Rows, Unanswered> {
        let until = within.time.map(|limit| (tokio::time::Instant::now() + limit, limit));
        let whole = within.of_every_workspace();
        let mut mine = self.mine();
        let watched = self.watch.begin();
        watched.counts(&mine.own());
        let begin = watched.or_over(async {
            let mut begun = self.begin(&within);
            let started = begun.started;
            // A part asked by a reader of another build is refused before
            // any table is read for it.
            if let Some(sent) = &part {
                sent.of_this_build().map_err(Unanswered::of)?;
            }
            self.load_named(sql.text).await.map_err(Unanswered::failed)?;
            begun.loaded = started.elapsed();
            // What this question holds of the scans' room, whichever of its scans holds it.
            let share = begun.share.clone();
            // As in [`Engine::answer`].
            held::reads_for(&share, self.scan_room.as_ref());
            let question = self.lanes.question_of(share.clone());
            // Asked again of this reader alone, a part of it having been
            // lost ([`asking`]).
            let mut alone = false;
            let (columns, schema, stream, first) = loop {
                // As in [`Engine::answer`].
                share.plans_again();
                whose::here().iter().for_each(|watched| watched.plans());
                let frame = Engine::of_question(self.asked(sql, within.workspaces.as_deref()).await.map_err(|err| self.unasked(sql.text, err))?, &mine);
                let scanned = self.scanned(frame.logical_plan());
                begun.scans(&scanned);
                begun.framed = started.elapsed();
                let columns: Vec<String> = frame.schema().fields().iter().map(|f| f.name().clone()).collect();
                let planned = async {
                    match &part {
                        // A part of another reader's question is this
                        // reader's alone. It is planned of a share of its
                        // own each time its plan is made, and says what
                        // it was planned on.
                        Some(sent) => self.part_planned_for(frame, sent, &question, &mine).await.map(|(plan, context, said)| (plan, context, Some(said), None)),
                        // A question of its own may be asked of its peers
                        // in parts, with what its request bore and the
                        // time it has left.
                        None => {
                            let asking = (!alone).then(|| asking::Asking { words: sql, workspaces: within.workspaces.as_deref(), until: until.map(|(at, _)| at) });
                            self.planned_for(frame, &question, &mine, asking.as_ref()).await.map(|(plan, context, divided)| (plan, context, None, divided))
                        }
                    }
                };
                let (plan, context, said, divided) = parquet_io::PLANNED_FOR.scope(share.clone(), planned).await?;
                begun.planned = started.elapsed();
                begun.to_read = scanned.iter().map(|(_, table)| share.planned(Some(table.planned_as()))).collect();
                // The look for a later version of a table read for the
                // first time is waited for before any row is given: a row
                // given cannot be taken back. Of the tables the plan
                // scans, as in [`Engine::answer`].
                let mut moved = false;
                for (_, table) in scanned {
                    moved |= home::at_home(async move { table.settle().await }).await.map_err(|gone| Unanswered::failed(gone.into()))?.map_err(Unanswered::failed)?;
                }
                if moved {
                    begun.again += 1;
                    // With a count of its own, once what the reading
                    // before held is back, as in [`Engine::answer`]. The
                    // plan made before is let go of first, and with it
                    // what was asked of the peers for it. A plan that is
                    // made and not run registers no step, so the wait is
                    // for what its making read and nothing else; were
                    // anything to register a step when a plan is made
                    // and keep it while the plan lives, every beginning
                    // again would wait here for as long as a wait may be.
                    drop((plan, context));
                    mine.back_before_again().await;
                    mine = self.mine();
                    continue;
                }
                let mut stream = self.rows_of(plan, context, &question, part.is_some()).map_err(Unanswered::of)?;
                // The first rows of a question asked in parts are waited
                // for here, where the question can still be begun again:
                // a part lost when some of it had been worked into the
                // answer is the question's failure ([`asking::Lost`]),
                // and until a row is given, a failure nobody was told of.
                // The question is then asked of this reader alone, once.
                // An aggregate gives its first rows when every part has
                // been read to its end, so for one every loss is met
                // here. After a row was given the loss is told.
                let first = match divided.is_some() {
                    true => {
                        use futures::StreamExt;
                        match stream.next().await {
                            Some(Err(why)) if asking::asked_again(&why) => {
                                drop(stream);
                                alone = true;
                                begun.alone = true;
                                mine.back_before_again().await;
                                mine = self.mine();
                                continue;
                            }
                            first => Some(first),
                        }
                    }
                    false => None,
                };
                begun.divided = divided;
                // What a part says of itself is said beside its columns.
                let schema = match said {
                    Some(said) => Arc::new(stream.schema().as_ref().clone().with_metadata(said)),
                    None => stream.schema(),
                };
                break (columns, schema, stream, first);
            };
            begun.question = Some(question);
            Ok((columns, schema, stream, first, begun))
        });
        let begun = match until {
            Some((at, limit)) => tokio::time::timeout_at(at, begin).await.unwrap_or(Err(Unanswered::Time(limit))),
            None => begin.await,
        };
        match begun {
            Ok((columns, schema, stream, first, begun)) => Ok(Rows { columns, schema, stream: Some(stream), first, watched, left: within.rows, until, truncated: false, rows: 0, begun, mine, failed: None, told, beside: None }),
            // As a question answered whole is told ([`Engine::run_within`]).
            Err(why) => {
                let why = why.to_its_asker(whole).asked_with(sql);
                if !matches!(why, Unanswered::Time(_)) {
                    if let Some(told) = &told {
                        told(&why);
                    }
                    mine.back(until.map(|(at, _)| at)).await;
                }
                Err(why)
            }
        }
    }

    /// What answering a question took, from what was counted when it began.
    fn stats(&self, begun: &Begun) -> Value {
        let Begun { tables, before, started, beginning, loaded, framed, planned, again, whole, to_read, question, divided, alone, .. } = begun;
        let (beginning, loaded, framed, planned, again) = (*beginning, *loaded, *framed, *planned, *again);
        let elapsed = started.elapsed();
        let after = {
            let mut after = self.sums();
            after["tables"] = Engine::counted_of(tables)["tables"].take();
            after
        };

        // What changed while the query ran. With one query at a time, that is
        // what the query did; with others beside it, theirs is in it as
        // well, which is why it is said only of the tables this one's plan
        // scanned, and the reader's own sums only to an asker who may be
        // told of every workspace.
        let delta = |path: &[&str]| -> Value {
            let get = |root: &Value| path.iter().fold(Some(root), |v, key| v?.get(key)).and_then(Value::as_u64).unwrap_or(0);
            json!(get(&after).saturating_sub(get(before)))
        };
        // What says how much a plan found to read, beside what it was
        // planned to read, which is the question's own count (below): of
        // a long question whose plan was made a second time, for fewer
        // partitions, this is the second plan's, counted on the table
        // from where that began. Counted from the question's beginning it
        // would be said twice over. The times and the reads of both plans
        // are the question's, and stay whole.
        const OF_THE_PLAN: [&str; 7] = ["files_in_range", "files_asked", "files_by_minute", "rows_from_index", "row_groups_out_of_reach", "row_groups_out_of_range", "row_groups_in_range"];
        let again_from = question.as_ref().and_then(|question| question.again_from());
        let of_the_plan = |path: &[&str]| -> Value {
            let get = |root: &Value| path.iter().fold(Some(root), |v, key| v?.get(key)).and_then(Value::as_u64).unwrap_or(0);
            json!(get(&after).saturating_sub(get(again_from.as_ref().unwrap_or(before))))
        };
        let mut stats = serde_json::Map::new();
        stats.insert("elapsed_ms".into(), json!(elapsed.as_secs_f64() * 1e3));
        // Before anything of the question was read: see [`Engine::begin`].
        // The question's time and the time to its plan are counted from
        // before it, and so hold it.
        stats.insert("begin_ms".into(), json!(beginning.as_secs_f64() * 1e3));
        stats.insert("plan_ms".into(), json!(planned.as_secs_f64() * 1e3));
        // Reading the tables' snapshots, which the first query does.
        stats.insert("load_ms".into(), json!(loaded.saturating_sub(beginning).as_secs_f64() * 1e3));
        // From there to the query as DataFusion first holds it, before any
        // file is asked anything.
        stats.insert("logical_ms".into(), json!(framed.saturating_sub(loaded).as_secs_f64() * 1e3));
        if again > 0 {
            stats.insert("answered_again".into(), json!(again));
        }
        // What this question's own scans were planned to read and what
        // was read of the store for it, which no other question's work is
        // counted in; and whether it was a long one, and why.
        //
        // Of a question asked of the reader's peers in parts, both are
        // sums: this reader's own, which has its part and the parts it
        // ran in a peer's place, and what each peer's part said it took
        // when its reply ended ([`asking::Divided::took`]). Each part
        // plans for itself, so the sums are what the parts planned and
        // not always what this reader would have alone: what a scan
        // weighs over all its files, as whether a round more of asking
        // the indexes is worth what it saves, a part weighs over its own.
        let (theirs, read_by_them) = divided.as_ref().map_or(([0; 5], 0), |divided| divided.took());
        if let Some(question) = question {
            let (own, shape) = (question.planned(), question.shape());
            let [files, row_groups, rows, bytes, most]: [u64; 5] = std::array::from_fn(|nth| own[nth] + theirs[nth]);
            stats.insert("planned".into(), json!({"files": files, "row_groups": row_groups, "rows": rows, "bytes": bytes, "bytes_at_most": most, "keeps_few": shape.few, "grouped": shape.grouped}));
            stats.insert("read_bytes".into(), json!(question.bytes_read() + read_by_them));
            if let Some(why) = question.long_by() {
                stats.insert("long_by".into(), json!(why.name()));
            }
        }
        // How the question was asked of the reader's peers in parts: how
        // many, where its plan was cut, how many of them this reader ran
        // in a peer's place, and how many of the peers' parts are in the
        // sums above: those whose replies had ended when the answer was
        // done. And whether it was asked again of this reader alone for a
        // part that was lost.
        if let Some(divided) = divided {
            stats.insert("parts".into(), divided.said());
        }
        if *alone {
            stats.insert("asked_again_alone".into(), json!(true));
        }
        // Of a reader that has peers, why it answered a question alone;
        // and in either case how many indexes a count has to ask that is no
        // work but that, which is what it is told by.
        let decided = question.as_ref().map(|question| question.decided()).unwrap_or_default();
        if let Some(why) = decided.one_reader {
            stats.insert("one_reader".into(), json!(why.name()));
        }
        if let Some(indexes) = decided.indexes {
            stats.insert("indexes_to_ask".into(), json!(indexes));
        }
        // Whether the files of every table the question scanned came from
        // its file list: of a question that scanned none there is nothing
        // to say, and the key is left out.
        if !tables.is_empty() {
            stats.insert("file_list".into(), json!(tables.iter().all(|(_, table)| table.listed() == Some(true))));
        }
        // What the whole reader asked of the store meanwhile, and its slowest
        // lookups: these count every asker's questions, of whatever
        // workspace, and are said to an asker who may be told of them all.
        if *whole {
            stats.insert("gets".into(), delta(&["gets"]));
            stats.insert("bytes".into(), delta(&["bytes"]));
            // Time waiting for response headers, summed over the requests, and
            // from there to the end of each body.
            stats.insert("get_wait_us".into(), delta(&["get_wait_us"]));
            stats.insert("body_wait_us".into(), delta(&["body_wait_us"]));
            if delta(&["pace_wait_us"]) != json!(0) {
                stats.insert("pace_wait_us".into(), delta(&["pace_wait_us"]));
            }
            // The longest a body stood still part way.
            stats.insert("longest_body_gap_ms".into(), json!(self.reads.take_longest_gap() as f64 / 1e6));
            // Each ranged read, when they are listed: its bytes, when it was
            // sent and how long it took in microseconds, when it was sent a
            // second time (0: it was not) and whether the second finished first.
            let listed = self.reads.take_listed();
            if !listed.is_empty() {
                let first = listed.iter().map(|read| read.sent_us).min().unwrap_or(0);
                let reads: Vec<Value> = listed.iter().map(|read| json!([read.bytes, read.sent_us - first, read.took_us, read.second_us.unwrap_or(0), read.second_won as u8])).collect();
                stats.insert("reads".into(), json!(reads));
            }
            // Requests slow to answer or to finish, and reads sent a second time
            // for it.
            let slow = store::SLOW_MS.iter().flat_map(|limit| [format!("gets_over_{limit}ms"), format!("bodies_over_{limit}ms")]);
            for key in slow.chain(["second_requests".to_string(), "second_requests_first".to_string(), "kept_reads".to_string(), "kept_bytes".to_string()]) {
                let value = delta(&[&key]);
                if value != json!(0) {
                    stats.insert(key, value);
                }
            }
            // The slowest file's lookup, and the slowest of each of its
            // parts, of the tables it scanned.
            let mut longest = [0u64; index::PARTS.len()];
            for (_, table) in tables {
                for (longest, took) in longest.iter_mut().zip(table.indexes.work.take_longest()) {
                    *longest = (*longest).max(took);
                }
            }
            if longest[0] > 0 {
                for (part, took) in index::PARTS.iter().zip(longest) {
                    stats.insert(format!("longest_{part}_ms"), json!(took as f64 / 1e6));
                }
            }
        } else {
            // What was listed is let go of all the same: nothing else takes it.
            let _ = self.reads.take_listed();
            stats.insert("left_out".into(), json!(STATS_LEFT_OUT));
        }
        // Of the tables the question's plan scanned and of no other: a
        // table of another workspace is not named here, whatever was read
        // of it meanwhile. A reader of one table says its keys alone, as it
        // did, to an asker who may know that it is one. What the plan was
        // planned to read of a table (`files_to_read`, `row_groups_to_read`,
        // `rows_to_read`, `bytes_to_read`, `bytes_to_read_at_most`) is the
        // question's own count,
        // of the plan it was answered by: nothing of another question is
        // in those, and a question begun again is counted once. The other
        // keys are what was counted on the table while the question ran,
        // other questions' with it.
        // Of a question asked in parts they are the sums that `planned`
        // has: such a question scans one table, and each of its parts
        // that table.
        let alone = *whole && self.registry.len() == 1;
        for ((name, _), own) in tables.iter().zip(to_read.iter().chain(std::iter::repeat(&[0u64; 5]))) {
            for key in ["files_in_range", "files_asked", "files_by_minute", "files_to_read", "row_groups_to_read", "rows_from_index", "rows_to_read", "bytes_to_read", "bytes_to_read_at_most", "row_groups_out_of_reach", "row_groups_read_for_times", "rows_read_for_times", "row_groups_out_of_range", "row_groups_in_range", "lookups_us", "footers_us", "index_files_opened", "index_open_us", "dictionary_blocks", "dictionary_blocks_kept", "postings_blocks", "postings_rows", "footers_read", "scan_reads", "scan_read_us", "pack_answered", "pack_passed", "pack_terms", "pack_directory_us", "pack_read_us", "pack_terms_us", "tally_answered", "tally_passed", "tallies_read", "tally_us"] {
                let value = match ["files_to_read", "row_groups_to_read", "rows_to_read", "bytes_to_read", "bytes_to_read_at_most"].iter().position(|planned| *planned == key) {
                    Some(nth) => json!(own[nth] + theirs[nth]),
                    None if OF_THE_PLAN.contains(&key) => of_the_plan(&["tables", name, key]),
                    None => delta(&["tables", name, key]),
                };
                if value != json!(0) {
                    let key = if alone { key.to_string() } else { format!("{name}.{key}") };
                    stats.insert(key, value);
                }
            }
        }
        Value::Object(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// More text than a column of a batch can hold is the reader's to say
    /// as a refusal of memory, wherever Arrow says it of a batch; a text of
    /// more than that which a question asks a function for is the asker's.
    #[tokio::test]
    async fn a_batch_of_more_text_than_a_column_can_hold_is_refused_for_memory() {
        use arrow::error::ArrowError;
        use datafusion::error::DataFusionError;
        let of = |why: ArrowError| Unanswered::of(DataFusionError::from(why).context("while the rows were put together"));
        for why in [ArrowError::OffsetOverflowError(2_240_440_400), ArrowError::ComputeError("Failed to concatenate column 'array_agg(t.body)': Offset overflow error: 2240440400".into())] {
            let said = of(why);
            assert!(matches!(said, Unanswered::Memory(_)) && said.to_string().starts_with(TOO_MUCH_TEXT) && said.to_string().contains("2240440400"), "{said:?}");
        }
        let read = || parquet::errors::ParquetError::General("index overflow decoding byte array".into());
        for why in [DataFusionError::from(ArrowError::ArithmeticOverflow("byte array offset overflow".into())), DataFusionError::from(ArrowError::from(read())), DataFusionError::from(read()), DataFusionError::Execution("byte array offset overflow".into())] {
            let said = Unanswered::of(why);
            assert!(matches!(said, Unanswered::Memory(_)) && said.to_string().starts_with(TOO_MUCH_TEXT), "{said:?}");
        }
        for why in [ArrowError::ComputeError("Failed to concatenate column 'b': Dictionary key bigger than the key type".into()), ArrowError::ComputeError("Offset overflow error".into()), ArrowError::DivideByZero] {
            assert!(matches!(of(why), Unanswered::Question(_)));
        }
        let ctx = datafusion::prelude::SessionContext::new();
        for own in ["repeat('x', 2999999999 + value)", "rpad('x', 2999999999 + value, 'y')"] {
            let why = ctx.sql(&format!("select length({own}) from generate_series(1, 1)")).await.unwrap().collect().await.unwrap_err();
            let said = Unanswered::of(why);
            assert!(matches!(said, Unanswered::Question(_)), "{own}: {said:?}");
        }
    }

    /// A question refused for what others hold gives back what it has, waits,
    /// and is begun again when they have let go of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_question_refused_for_what_others_hold_waits_and_is_answered_once_they_let_go_of_it() {
        use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
        const SQL: &str = "select count(*) as n from (select value % 400000 as k, count(*) as c from range(0, 800000) group by 1)";
        const HELD: usize = 60 << 20;
        let of = |memory_waiting, memory_wait_ms| {
            let options = Options { questions_memory_bytes: 64 << 20, memory_waiting, memory_wait_ms, target_partitions: 2, ..Options::default() };
            Arc::new(Engine::with_catalog(&[], &options, None).unwrap())
        };
        let another = |engine: &Engine| -> (held::Mine, MemoryReservation) {
            let mine = engine.mine();
            let holds = MemoryConsumer::new("another question").register(&mine.env().memory_pool);
            holds.grow(HELD);
            (mine, holds)
        };
        let refused = |answer: Result<Answer, Unanswered>| match answer {
            Err(Unanswered::Memory(why)) => why.to_string(),
            other => panic!("{:?}", other.map(|answer| answer.stats)),
        };
        // Told that none may wait, it is refused as it was.
        let engine = of(0, 60_000);
        let held = another(&engine);
        let said = refused(engine.run_within(SQL, Within::default()).await);
        assert!(!said.contains("had waited") && engine.waits_for_memory() == (0, 0, 0), "{said}");
        drop(held);
        // One that waited as long as it may is told so.
        let engine = of(1, 200);
        let held = another(&engine);
        let said = refused(engine.run_within(SQL, Within::default()).await);
        assert!(said.contains("after the question had waited 2") && engine.waits_for_memory() == (0, 1, 0), "{said}");
        drop(held);
        // So is each, whatever step of it was refused and in what words.
        let engine = of(1, 1);
        let held = another(&engine);
        let sorted = "select max(r) as r from (select row_number() over (order by value % 1000, value) as r from range(0, 4000000))";
        let joined = "select count(*) as n from range(0, 4000000) a join range(0, 4000000) b on a.value = b.value";
        for sql in [SQL, sorted, joined, SQL, sorted, joined] {
            let said = refused(engine.run_within(sql, Within::default()).await);
            assert!(said.contains("after the question had waited"), "{sql}: {said}");
        }
        drop(held);
        // It holds nothing as it waits, and is answered when there is room. It
        // stands in no line before a task of it that is slow to end has.
        let engine = of(1, 60_000);
        let held = another(&engine);
        *engine.held_after.lock().unwrap() = Some((1 << 20, Duration::from_secs(3600)));
        let asked = tokio::spawn({
            let engine = engine.clone();
            async move { engine.run_within(SQL, Within::default()).await }
        });
        while (engine.memory_waited().replies, engine.waits_for_memory().0) == (0, 0) && !asked.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!((engine.memory_waited().replies, engine.waits_for_memory().0), (1, 0));
        *engine.held_after.lock().unwrap() = None;
        engine.held_no_longer.notify_one();
        while engine.waits_for_memory().0 == 0 {
            if asked.is_finished() {
                panic!("it did not wait: {:?}, {:?}", asked.await.unwrap().map(|answer| answer.stats), engine.waits_for_memory());
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(engine.questions_memory(), HELD);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!asked.is_finished());
        drop(held);
        let answer = asked.await.unwrap().unwrap_or_else(|why| panic!("{why:?}"));
        assert!(answer.stats["waited_for_memory_ms"].as_f64().is_some_and(|ms| ms >= 50.0), "{}", answer.stats);
        assert_eq!(engine.waits_for_memory(), (0, 1, 1));
        // One that did not wait says nothing of it.
        let answer = engine.run_within(SQL, Within::default()).await.unwrap_or_else(|why| panic!("{why:?}"));
        assert!(answer.stats["waited_for_memory_ms"].is_null());
    }

    /// A rule of the planning that counts how often it is called, and refuses
    /// the question it is called for where told to.
    #[derive(Debug)]
    struct Last(Arc<std::sync::atomic::AtomicU64>, bool);

    impl datafusion::optimizer::OptimizerRule for Last {
        fn name(&self) -> &str {
            "last"
        }

        fn rewrite(&self, plan: datafusion::logical_expr::LogicalPlan, _config: &dyn datafusion::optimizer::OptimizerConfig) -> datafusion::error::Result<datafusion::common::tree_node::Transformed<datafusion::logical_expr::LogicalPlan>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(question) = whose::here().filter(|_| self.1) {
                question.refuse(asked::Refused::Memory("refused by the last rule".into()));
            }
            Ok(datafusion::common::tree_node::Transformed::no(plan))
        }
    }

    /// A question that is refused as its plan is made ends there: no rule of
    /// the planning after the one that refused it is called.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_refused_as_it_is_planned_is_planned_no_further() {
        let engine = Engine::with_catalog(&[], &Options { memory_full_bytes: 1 << 30, memory_watch: false, ..Options::default() }, None).unwrap();
        let called = Arc::new(std::sync::atomic::AtomicU64::new(0));
        engine.ctx.add_optimizer_rule(Arc::new(Last(called.clone(), false)));
        let calls = || called.load(std::sync::atomic::Ordering::SeqCst);
        engine.run("select value from range(0, 3)").await.unwrap();
        assert!(calls() > 0);
        let before = calls();
        // 20 MB of text, which its plan holds many times over.
        let Err(Unanswered::Memory(why)) = engine.run_within("select length(repeat('x', 20000000)) as n from range(0, 3)", Within::default()).await else { panic!("answered") };
        assert!(why.to_string().starts_with("the plan of the question, with the texts that repeat makes in it, was to make "), "{why}");
        assert_eq!(calls(), before, "{why}");
    }

    /// One refused by the last rule of its planning, after which none asks
    /// whether it still is, is not run: a function that counts the batches it
    /// is called for is called for none. (The rules are gone through once
    /// here: where they are gone through again, it is refused there.)
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_refused_after_its_plan_is_made_is_not_run() {
        let called = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let counted = {
            let called = called.clone();
            move |values: &[datafusion::logical_expr::ColumnarValue]| -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
                called.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(values[0].clone())
            }
        };
        let int = arrow::datatypes::DataType::Int64;
        let counted = datafusion::logical_expr::create_udf("counted", vec![int.clone()], int, datafusion::logical_expr::Volatility::Volatile, Arc::new(counted));
        let sql = "select counted(value) as v from range(0, 3)";
        let calls = || called.load(std::sync::atomic::Ordering::SeqCst);
        let once = || {
            let engine = Engine::with_catalog(&[], &Options { memory_watch: false, ..Options::default() }, None).unwrap();
            engine.ctx.register_udf(counted.clone());
            engine.ctx.state_ref().write().config_mut().options_mut().optimizer.max_passes = 1;
            engine
        };
        once().run(sql).await.unwrap();
        assert!(calls() > 0);
        let before = calls();
        let engine = once();
        engine.ctx.add_optimizer_rule(Arc::new(Last(Arc::default(), true)));
        match engine.run_within(sql, Within::default()).await {
            Err(Unanswered::Memory(why)) => assert!(why.to_string().contains("refused by the last rule"), "{why}"),
            other => panic!("{:?}", other.map(|answer| answer.stats)),
        }
        assert_eq!(calls(), before);
    }

    /// A question that is refused is watched until its asker is told and what
    /// it held is back: until then the watch does not count what it held as
    /// back, though no task of it is left.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_refused_is_watched_until_its_asker_is_told() {
        let engine = Engine::with_catalog(&[], &Options { memory_full_bytes: 1 << 30, ..Options::default() }, None).unwrap();
        let watched = std::sync::Mutex::new(None);
        let said = engine.run_known(Put::Sql("select length(repeat('x', 20000000)) as n from range(0, 3)".into()), Within::default(), &|_| *watched.lock().unwrap() = Some(engine.watch.under_way().len())).await;
        assert!(matches!(said, Err(Unanswered::Memory(_))), "{:?}", said.map(|answer| answer.stats));
        assert_eq!(*watched.lock().unwrap(), Some(1));
        // The watch holds the questions it looks at for as long as a look takes.
        let until = Instant::now() + Duration::from_secs(20);
        while !engine.watch.under_way().is_empty() {
            assert!(Instant::now() < until, "watched for ever");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "a question that is refused a second time waits for itself: known in 1.0.3, to be turned on with the mend, due in 1.0.4"]
    async fn a_question_refused_again_waits_for_as_much_as_before_and_not_for_itself() {
        use datafusion::execution::memory_pool::MemoryConsumer;
        // There is no room for all it needs at any time.
        const SQL: &str = "select count(*) as n from range(0, 8000000) a join range(0, 8000000) b on a.value = b.value";
        let options = Options { questions_memory_bytes: 64 << 20, memory_waiting: 1, memory_wait_ms: 60_000, target_partitions: 2, ..Options::default() };
        let engine = Arc::new(Engine::with_catalog(&[], &options, None).unwrap());
        let others_hold = |mib: usize| {
            let mine = engine.mine();
            let holds = MemoryConsumer::new("another question").register(&mine.env().memory_pool);
            holds.grow(mib << 20);
            (mine, holds)
        };
        let some = others_hold(30);
        *engine.slow_to_begin.lock().unwrap() = Some(Duration::from_millis(300));
        let asked = tokio::spawn({
            let engine = engine.clone();
            async move { engine.run_within(SQL, Within::default()).await }
        });
        let until = |counted: (usize, u64, u64)| {
            let (engine, asked) = (engine.clone(), &asked);
            async move {
                let began = Instant::now();
                while engine.waits_for_memory() != counted {
                    assert!(!asked.is_finished() && began.elapsed() < Duration::from_secs(10), "{:?} and not {counted:?}", engine.waits_for_memory());
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        };
        until((1, 1, 0)).await;
        drop(some);
        until((0, 1, 1)).await;
        // As it begins others take nearly all: it is refused with little had.
        let most = others_hold(62);
        until((1, 2, 1)).await;
        // It is not begun for as much as it had this time.
        let some = others_hold(30);
        drop(most);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(engine.waits_for_memory(), (1, 2, 1));
        // Nobody holds anything now: it is begun again.
        drop(some);
        until((0, 2, 2)).await;
        asked.abort();
    }

    /// Whatever holds a text, and however often: an answer is of no fewer
    /// bytes than are counted before it is written, and of few more where
    /// text is all there is.
    #[tokio::test]
    async fn what_is_counted_of_an_answer_is_in_it() {
        let ctx = datafusion::prelude::SessionContext::new();
        let text = "repeat('x', 1000 + value)";
        let view = format!("arrow_cast({text}, 'Utf8View')");
        let mut asked = Vec::new();
        for (column, near) in [
            (text.to_string(), true),
            (view.clone(), true),
            (format!("arrow_cast({text}, 'LargeUtf8')"), true),
            (format!("arrow_cast({text}, 'Dictionary(Int32, Utf8)')"), true),
            (format!("arrow_cast({text}, 'Binary')"), false),
            (format!("case when value % 2 = 0 then {text} end"), true),
            (format!("array_repeat({view}, 9)"), true),
            (format!("array_repeat(array_repeat({view}, 3), 9)"), true),
            (format!("arrow_cast(array_repeat({text}, 9), 'LargeList(Utf8)')"), true),
            (format!("arrow_cast([{text}, 'a'], 'FixedSizeList(2, Utf8)')"), true),
            (format!("arrow_cast([{text}, 'a'], 'ListView(Utf8)')"), true),
            (format!("case when value % 2 = 0 then array_repeat({view}, value) end"), true),
            (format!("[{text}, null, 'a']"), true),
            (format!("named_struct('a', {text}, 'b', null, 'c', array_repeat({view}, 3))"), true),
            (format!("case when value % 3 = 0 then named_struct('a', {text}) end"), true),
            (format!("array_repeat(named_struct('{}', value), 5)", "n".repeat(1_000)), true),
            (format!("map(['k', 'l'], [{text}, 'a'])"), true),
            (format!("map([{text}], [array_repeat({view}, 3)])"), true),
            ("array_repeat(null, 1000)".to_string(), false),
            ("array_repeat(value, 1000)".to_string(), false),
            ("value".to_string(), false),
        ] {
            let batches = ctx.sql(&format!("select {column} as c from range(0, 20)")).await.unwrap().collect().await.unwrap();
            asked.push((column, near, arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()));
        }
        // What a null has under it is not written, and may be there.
        let under = Arc::new(arrow::array::StringArray::from(vec!["x".repeat(1_000); 20]));
        let nulls = || Some(arrow::buffer::NullBuffer::from_iter((0..20).map(|row| row % 4 == 0)));
        let field = arrow::datatypes::Field::new("item", arrow::datatypes::DataType::Utf8, true);
        let list = arrow::array::ListArray::new(Arc::new(field.clone()), arrow::buffer::OffsetBuffer::from_lengths([1; 20]), under.clone(), nulls());
        let made = arrow::array::StructArray::new(vec![field].into(), vec![under], nulls());
        for (what, column) in [("a null list", Arc::new(list) as arrow::array::ArrayRef), ("a null struct", Arc::new(made))] {
            asked.push((what.into(), true, arrow::array::RecordBatch::try_from_iter([("c", column)]).unwrap()));
        }
        for (column, near, batch) in asked {
            for batch in [batch.clone(), batch.slice(3, 11), batch.slice(4, 1), batch.slice(0, 0)] {
                let mut writer = arrow::json::ArrayWriter::new(Vec::new());
                writer.write(&batch).unwrap();
                writer.finish().unwrap();
                let (counted, written) = (texts(batch.column(0)), writer.into_inner().len());
                assert!(counted <= written && (!near || counted * 10 >= written.saturating_sub(2 + 20 * batch.num_rows()) * 9), "{column}: {counted} of {written}");
            }
        }
    }
}
