//! The latest rows, found by reading the times.
//!
//! A question that keeps the few rows with the latest times, or the
//! earliest, of those its filters choose is planned from what the footers
//! say ([`crate::newest`]): a file, a row group or a page whose times stop
//! short of a time that enough rows reach holds none of the rows kept. What
//! a footer says of a page is the stretch between its earliest row and its
//! latest, and the rows of a row group are in the order of other columns,
//! so a page spans most of its row group's stretch and the row groups
//! written together span one another's. The footers then leave many row
//! groups, of which a few hold the rows kept, and the scan cannot tell
//! which before it has begun them ([`crate::soon`]).
//!
//! The times themselves tell. When such a question is planned, the times
//! of the rows chosen in the row groups that end latest are read, that
//! column and no other, and the time the last of the rows kept has among
//! them is a bound that no footer gives: what stops short of it is left
//! out as the footers' bound left out the rest, by the same functions, and
//! what goes past it is read for its times in its turn, as many row groups
//! a round as the scan has streams at the most, until nothing unread goes
//! past the bound. The scan is then given the rows past the bound and, of
//! the rows at it, as many as the sort still wants, each row group with
//! the times of those rows beside it: every row group read that it is
//! given holds a row at the bound or past it. Rows at the bound are ties
//! where the sort goes by the table's time column. Where it goes by
//! `timestamp_ns` and that column counts in a coarser unit they are not,
//! and the scan is given all of them to tell apart: those that were read,
//! the row groups that reach the bound and go no further unread, and a
//! row group whole of whose rows at the bound not all were held. Of those
//! last two kinds it reads rows short of the bound as well, under the
//! sort's own word, and where they are many it has the few streams of any
//! scan under such a sort and not a stream for each ([`crate::soon`]).
//! [`crate::provider::LogsTable::found_by_reading`] also says what bounds
//! the rounds and what planning holds.
//! [`crate::provider::LogsTable::scan_rows`] does the reading; here are
//! the reckoning, what a scan says of it, and the line the plan has for
//! it.
//!
//! The reading is the question's own. It is a scan of the table as any
//! other, of one column: it waits for the room the scans have and reads at
//! the store's pace, what it reads is counted with the question's reads
//! and kept as a scan's reads are. The tasks that read the times end when
//! the planning does, which is inside the time the question may take and
//! is let go of with it. That is said of those tasks and of no others:
//! what a plan's making has asked of an index or of a footer is read to
//! its end by a task of its own, as it was before any time was read. A
//! read of the times that fails fails the planning, and so the question,
//! as a scan's read fails it, and ends the other tasks that read times
//! for it when the planning next runs: one given the scans' room as the
//! failure came may have read its row group by then, and none of the
//! round's begins after. A task that is ended, here or with its
//! question, holds the rows it has until a thread next comes to it, and
//! what it holds is counted to the question until then ([`Counted`]): a
//! reply that waits for all its question held to be back waits for it.
//! It is given nothing more to read meanwhile. The readings are of the
//! reading the plan is of ([`crate::parquet_io::Reading`]), and that is
//! let go of where the planning ends with no plan, as it is where the
//! question's work is let go of ([`crate::Engine::made_for`],
//! [`crate::held::Leave`]): from that moment none of them is given the
//! scans' room or a time at the store's pace, whether or not a thread
//! has come to end it. And a question planned twice has
//! its times read twice: the first to read a table that had moved on
//! from the list it was first read at is answered again at the newer
//! version ([`crate::provider::LogsTable::settle`]).
//!
//! It is a round of requests before the scan's own, and is taken where it
//! saves the scan rounds of its own: for a scan left more than 48 row
//! groups, which under such a sort is held to a few streams and reads
//! them one after another. A scan of no more keeps the streams it was
//! planned with, a stream for each row group where the reader has as
//! many, and then asks for them all in one round: it is sooner read than
//! looked into first where the store is near, however many bytes the
//! times would save it. A reader may be told to read them for such a
//! scan from so many bytes. The mark is a count of row groups, whatever
//! the streams the reader has, and of the one scan whose times are read:
//! a question that bounds the time inside files has a scan beside it of
//! the row groups its range ends within, the streams are settled for the
//! two together, and it may be held to the few with no times read
//! ([`crate::provider::LogsTable::read_first`] has what was measured, and
//! what was not).
//!
//! A plan that is asked for and not run reads no row, and is not counted
//! among the questions for that: a row's time is of the row as the rest of
//! it is, and no times are read for such a plan ([`NotRun`]). It is the
//! plan the footers leave, with a line that says which times are read
//! first when the question is run; the plan of a question that is run,
//! which `EXPLAIN ANALYZE` gives, says what was read. [`TimesReadExec`] is
//! the line.

use std::fmt;
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::parquet::RowGroupAccess;
use datafusion::datasource::physical_plan::{FileGroup, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};

/// What was read when a question was planned to find the rows a scan
/// reads: beside each row group of that scan. A row group so marked whose
/// times were read is cut to its rows at or past `bound`, and holds one.
/// Under a sort that tells rows of one time apart, by the time to the
/// nanosecond or by another column after it, the scan is given row
/// groups beside those, marked the same and counted here, of which it
/// reads rows short of the bound too, under the sort's own word: the ones
/// left unread, their pages that reach the bound, and the ones given as
/// they were read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TimesRead {
    /// Row groups whose times were read, and how many rows' times.
    pub row_groups: u64,
    pub rows: u64,
    /// How many times row groups were read together, one lot after
    /// another.
    pub rounds: u32,
    /// The time that as many rows as the sort keeps reach, in the time
    /// column's own unit, how many nanoseconds that unit is, and whether
    /// the latest are kept.
    pub bound: i64,
    pub unit_ns: i64,
    pub latest: bool,
    /// Under a sort that tells rows of one time apart: row groups that reach
    /// the bound and go no further, given to the scan with their times
    /// unread, and row groups read that hold more rows at the bound or
    /// past it than the sort keeps, some of those at it not held, given to
    /// the scan as they were read. Under a sort by the table's time alone
    /// both are 0.
    pub unread_at_bound: u64,
    pub whole_at_bound: u64,
}

/// What would be read to find the rows a scan reads, beside each row group
/// of that scan in a plan that is not run ([`NotRun`]): nothing was read
/// for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TimesUnread {
    /// Row groups whose times are read first when the question is run,
    /// those that end latest or begin earliest.
    pub row_groups: u64,
    pub latest: bool,
}

/// What a plan says of the times: what was read, or what would be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Said {
    Read(TimesRead),
    Unread(TimesUnread),
}

/// Beside a session's settings while it makes a plan that is asked for and
/// not run: one a request for a plan is answered with, or `EXPLAIN` without
/// `ANALYZE`. No row is read for such a plan, the times of rows no more
/// than the rest of them.
#[derive(Debug)]
pub(crate) struct NotRun;

/// Whether the plan `state` makes is one that is not run.
pub(crate) fn not_run(state: &dyn Session) -> bool {
    state.config().get_extension::<NotRun>().is_some()
}

/// The time that `rows` of `times` reach: the latest of them that many are
/// at or after, or the earliest that many are at or before. `None` when
/// there are fewer, or none are wanted.
pub(crate) fn reached(times: &mut [i64], rows: u64, latest: bool) -> Option<i64> {
    if rows == 0 || (times.len() as u64) < rows {
        return None;
    }
    let at = rows as usize - 1;
    if latest {
        times.select_nth_unstable_by(at, |a, b| b.cmp(a));
    } else {
        times.select_nth_unstable(at);
    }
    Some(times[at])
}

/// The rows of one row group that can be among those a sort keeps, held as
/// the row group's times are read: no more of them than the sort keeps,
/// those furthest the way it keeps, and of rows at one time the first
/// read. A row is its place among the rows read and its time.
///
/// What is held while a row group is read is twice the rows the sort
/// keeps at the most, or 64 rows where that is more, 16 bytes a row, and
/// no more than the row group's own rows; once it is read, the rows kept
/// at the most. The rows are gathered to twice the count and then cut to
/// it, which is a sort for every count of rows read and not one for each
/// row. The room is taken once, before the first row is read
/// ([`Furthest::with_room_for`]), and given back down to the rows held when
/// the row group is read and whenever rows are let go after
/// ([`Furthest::retain`]): what is held is what [`Furthest::held`] says,
/// with nothing beside it that a list grown row by row would hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Furthest {
    rows: Vec<(u64, i64)>,
    most: usize,
    latest: bool,
    let_go: Option<i64>,
}

impl Furthest {
    /// For a sort that keeps `most` rows, the latest or the earliest.
    pub(crate) fn of(most: u64, latest: bool) -> Furthest {
        Furthest { rows: Vec::new(), most: usize::try_from(most).unwrap_or(usize::MAX).max(1), latest, let_go: None }
    }

    /// How many rows are gathered before they are cut to those kept.
    fn gathered(&self) -> usize {
        self.most.saturating_mul(2).max(64)
    }

    /// With room for the rows that may be held while a row group of `rows`
    /// rows is read, and for no more: as many as are gathered before a
    /// cut, or the row group's own where they are fewer.
    pub(crate) fn with_room_for(mut self, rows: u64) -> Furthest {
        self.rows.reserve_exact(usize::try_from(rows).unwrap_or(usize::MAX).min(self.gathered()));
        self
    }

    /// The bytes held: the room there is for rows, 16 bytes each.
    pub(crate) fn held(&self) -> usize {
        self.rows.capacity().saturating_mul(std::mem::size_of::<(u64, i64)>())
    }

    /// Whether time `a` is further the way the sort keeps than `b`.
    fn further(&self, a: i64, b: i64) -> bool {
        if self.latest {
            a > b
        } else {
            a < b
        }
    }

    /// The row read at `place`, at `time`.
    pub(crate) fn read(&mut self, place: u64, time: i64) {
        // As many rows as are kept are at or past what was let go: one no
        // further than that is not among those held.
        if self.let_go.is_some_and(|gone| !self.further(time, gone)) {
            return;
        }
        self.rows.push((place, time));
        if self.rows.len() >= self.gathered() {
            self.cut();
        }
    }

    /// Down to the rows kept, when more are held.
    fn cut(&mut self) {
        if self.rows.len() <= self.most {
            return;
        }
        let latest = self.latest;
        // Furthest first, and of one time the row read first.
        self.rows.sort_unstable_by(|a, b| if latest { b.1.cmp(&a.1) } else { a.1.cmp(&b.1) }.then(a.0.cmp(&b.0)));
        // What is let go is no further than the first row let go. And that row is at what was let
        // go before or past it, as every row held is: one no further than what was let go is not
        // taken in ([`Furthest::read`]), and the rows held since a cut were at its first row let
        // go or past it. So the first row let go now is the furthest of all that were.
        self.let_go = Some(self.rows[self.most].1);
        self.rows.truncate(self.most);
    }

    /// The row group is read: its rows held, in the order of their places.
    pub(crate) fn done(mut self) -> Furthest {
        self.cut();
        self.rows.sort_unstable_by_key(|&(place, _)| place);
        self.rows.shrink_to_fit();
        self
    }

    /// The rows held, each its place and its time, in the order of their
    /// places once the row group is read.
    pub(crate) fn rows(&self) -> &[(u64, i64)] {
        &self.rows
    }

    /// The time furthest the way the sort keeps of the rows that were let
    /// go, when any were: every row of the row group past it is held, and
    /// of the rows at it some are not.
    pub(crate) fn let_go(&self) -> Option<i64> {
        self.let_go
    }

    /// Only the rows `keep` says are held on, and room for no more.
    pub(crate) fn retain(&mut self, keep: impl FnMut(&(u64, i64)) -> bool) {
        self.rows.retain(keep);
        self.rows.shrink_to_fit();
    }
}

/// The rows held of one row group's times ([`Furthest`]) with the count of
/// the room they have, which is counted to the question they are read for
/// ([`crate::held`]). The two are one thing from before the first row is
/// read: what reads a row group's times has its own part of what planning
/// asked for the round, hands it on with the rows when the row group is
/// read, and whoever lets the rows go gives their count back then and not
/// before.
///
/// Planning that ends early, at a read that failed, or because its
/// question's time is over or its asker gone, ends what reads the times
/// for it, and each of those holds its rows until a thread next comes to
/// it. Until then they are counted: the question is one that still holds
/// something, and what waits for all it held to be back waits for them.
#[derive(Debug)]
pub(crate) struct Counted {
    // In this order: the rows are let go, and then their count is given back.
    kept: Furthest,
    count: MemoryReservation,
}

impl Counted {
    /// For a row group of `rows` rows whose times are about to be read, for
    /// a sort that keeps `most` of them, the latest or the earliest: the
    /// room for them is taken here, once ([`Furthest::with_room_for`]), and
    /// `count` is what was counted for it.
    pub(crate) fn reading(most: u64, latest: bool, rows: u64, count: MemoryReservation) -> Counted {
        Counted { kept: Furthest::of(most, latest).with_room_for(rows), count }
    }

    /// The time of the row at `place`, as [`Furthest::read`] takes it.
    pub(crate) fn read(&mut self, place: u64, time: i64) {
        self.kept.read(place, time);
    }

    /// The row group is read ([`Furthest::done`]). Its count stays what it
    /// was, the round's, until planning has cut the round's rows to those
    /// it holds on to ([`Counted::retain`]).
    pub(crate) fn done(self) -> Counted {
        Counted { kept: self.kept.done(), count: self.count }
    }

    /// The rows held, as [`Furthest::rows`] gives them.
    pub(crate) fn rows(&self) -> &[(u64, i64)] {
        self.kept.rows()
    }

    /// What was let go, as [`Furthest::let_go`] says it.
    pub(crate) fn let_go(&self) -> Option<i64> {
        self.kept.let_go()
    }

    /// Only the rows `keep` says are held on, and counted: the room of the
    /// others is given back, and then the count of it.
    pub(crate) fn retain(&mut self, keep: impl FnMut(&(u64, i64)) -> bool) {
        self.kept.retain(keep);
        self.count.shrink(self.count.size().saturating_sub(self.kept.held()));
    }

    /// Bytes of the room the rows have, and bytes counted for them.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, usize) {
        (self.kept.held(), self.count.size())
    }
}

/// `access` to a row group, which reads `rows` rows of it, cut down to the
/// rows `kept` names: each by its place among the rows `access` reads, in
/// their order.
pub(crate) fn narrowed(access: &RowGroupAccess, rows: u64, kept: &[u64]) -> RowGroupAccess {
    // The stretches of rows read, each as its first row and how many, and
    // how many rows the row group has.
    let (runs, total): (Vec<(u64, u64)>, u64) = match access {
        RowGroupAccess::Skip => return RowGroupAccess::Skip,
        RowGroupAccess::Scan => (vec![(0, rows)], rows),
        RowGroupAccess::Selection(selection) => {
            let (mut at, mut runs) = (0u64, Vec::new());
            for selector in selection.iter() {
                if !selector.skip && selector.row_count > 0 {
                    runs.push((at, selector.row_count as u64));
                }
                at += selector.row_count as u64;
            }
            (runs, at)
        }
    };
    let mut selectors: Vec<RowSelector> = Vec::new();
    // The rows of the row group said so far, and the rows read before this stretch.
    let (mut said, mut before) = (0u64, 0u64);
    let mut kept = kept.iter().copied().peekable();
    for (first, len) in runs {
        while let Some(place) = kept.next_if(|&place| place < before + len) {
            let row = first + (place - before);
            if row > said {
                selectors.push(RowSelector::skip((row - said) as usize));
            }
            selectors.push(RowSelector::select(1));
            said = row + 1;
        }
        before += len;
    }
    if said < total {
        selectors.push(RowSelector::skip((total - said) as usize));
    }
    RowGroupAccess::Selection(RowSelection::from(selectors))
}

/// What the scan under it reads was found by reading, or is when the
/// question is run: see the module. It hands on its input's rows as they
/// are.
#[derive(Debug)]
pub struct TimesReadExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
    said: Said,
}

impl TimesReadExec {
    pub(crate) fn new(input: Arc<dyn ExecutionPlan>, said: Said) -> TimesReadExec {
        let properties = input.properties().clone();
        TimesReadExec { input, properties, said }
    }
}

/// The unit a time column counts in, as a plan's line says it after a
/// time: so many nanoseconds each.
fn unit_said(unit_ns: i64) -> String {
    match unit_ns {
        1 => "ns".to_string(),
        1_000 => "us".to_string(),
        1_000_000 => "ms".to_string(),
        1_000_000_000 => "s".to_string(),
        other => format!("x {other} ns"),
    }
}

impl DisplayAs for TimesReadExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match self.said {
            Said::Read(TimesRead { row_groups, rows, rounds, bound, unit_ns, latest, unread_at_bound, whole_at_bound }) => {
                let side = if latest { "after" } else { "before" };
                write!(f, "TimesReadExec: read when planned: the times of rows={rows} in row_groups={row_groups}, rounds={rounds}; the scan reads the rows at or {side} {bound} {}", unit_said(unit_ns))?;
                if unread_at_bound > 0 || whole_at_bound > 0 {
                    write!(f, ", and for the sort to tell apart the rows at that time: unread_at_bound={unread_at_bound} row groups that reach it and go no further, whole_at_bound={whole_at_bound} that hold more rows at or {side} it than are kept")?;
                }
                Ok(())
            }
            Said::Unread(TimesUnread { row_groups, latest }) => {
                let (which, side) = if latest { ("end latest", "after") } else { ("begin earliest", "before") };
                write!(f, "TimesReadExec: not read for a plan: when the question is run, the times of its rows in the row_groups={row_groups} that {which} are read first, and the scan reads the rows at or {side} the time they give")
            }
        }
    }
}

impl ExecutionPlan for TimesReadExec {
    fn name(&self) -> &str {
        "TimesReadExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(&self, _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match children.pop() {
            Some(input) if children.is_empty() => Ok(Arc::new(TimesReadExec::new(input, self.said))),
            _ => Err(DataFusionError::Internal("TimesReadExec has one input".to_string())),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

/// What is beside every row group of `scan`, a table's scan, and the same
/// beside each.
fn beside<T: Copy + PartialEq + Send + Sync + 'static>(scan: &DataSourceExec) -> Option<T> {
    let (config, _) = scan.downcast_to_file_source::<ParquetSource>()?;
    let mut files = config.file_groups.iter().flat_map(FileGroup::iter);
    let one = *files.next()?.extension::<T>()?;
    files.all(|file| file.extension::<T>() == Some(&one)).then_some(one)
}

/// What was read to find the rows of `scan`, when it is a table's scan of
/// rows found so.
pub(crate) fn times_read(scan: &DataSourceExec) -> Option<TimesRead> {
    beside(scan)
}

/// What a plan says of the times above `scan`, when it says anything.
fn said_of(scan: &DataSourceExec) -> Option<Said> {
    times_read(scan).map(Said::Read).or_else(|| beside::<TimesUnread>(scan).map(Said::Unread))
}

/// The rule: a scan of rows found by reading the times has a line above it
/// in the plan that says what was read, and a scan of rows that are found
/// so when the question is run a line that says what is read then. It runs
/// after the rules that change a scan, and changes none.
#[derive(Debug, Default)]
pub struct SaidOfTheTimes;

impl PhysicalOptimizerRule for SaidOfTheTimes {
    fn name(&self) -> &str {
        "SaidOfTheTimes"
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_down(|node| {
            // Said already: what is under the line is left as it is.
            if node.is::<TimesReadExec>() {
                return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
            }
            let said: Option<Said> = node.downcast_ref::<DataSourceExec>().and_then(said_of);
            match said {
                Some(said) => Ok(Transformed::new(Arc::new(TimesReadExec::new(node, said)) as Arc<dyn ExecutionPlan>, true, TreeNodeRecursion::Jump)),
                None => Ok(Transformed::no(node)),
            }
        })
        .data()
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering::Relaxed;
    use std::time::Duration;

    use super::*;
    use siglake::batch::Shape;
    use siglake::iceberg::TableOptions;
    use siglake::index::Attributes;
    use siglake::parquet_out::ParquetOptions;

    use crate::short::tests::{asked_with, made_as, made_with_fields, put_as, put_with, records_at};
    use crate::{Engine, Options, Unanswered, Within};

    /// A directory of a test's own, empty when the test begins and removed
    /// when it is over, however it ends.
    struct Scratch(std::path::PathBuf);

    impl Scratch {
        fn new(name: &str) -> Scratch {
            let dir = std::env::temp_dir().join(format!("siglake-bound-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            Scratch(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// The time `seconds` after the first of a test's rows, in nanoseconds.
    fn second(seconds: i64) -> i64 {
        1_700_000_000_000_000_000 + seconds * 1_000_000_000
    }

    /// The same in the unit of a table's time column, as a plan says it.
    fn said(seconds: i64) -> i64 {
        second(seconds) / 1_000
    }

    /// Ten row groups of fifty rows that span one another: row `i` is in
    /// row group `i / 50`, at the second `(i % 50) * 10 + i / 50`. Each row
    /// group reaches from within the first ten seconds to within the last
    /// ten of the five hundred, the latest row of each a second after that
    /// of the row group before. Of rows an index chose some of, their
    /// footers leave out none.
    fn spread(i: usize) -> i64 {
        second(((i % 50) * 10 + i / 50) as i64)
    }

    /// A table of logs of five hundred rows in one file, row `i` at the time
    /// `at` gives it, in row groups of `each` rows; the long text of a row
    /// in pages of five rows.
    async fn logs(name: &str, each: usize, at: impl Fn(usize) -> i64) -> (Scratch, String) {
        logs_of(name, 500, each, at).await
    }

    /// The same of `rows` rows.
    async fn logs_of(name: &str, rows: usize, each: usize, at: impl Fn(usize) -> i64) -> (Scratch, String) {
        let dir = Scratch::new(name);
        let (location, store, mut table) = made_with_fields(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records_at(0, rows, "prompt", at), Shape::Otel, true, &ParquetOptions { row_group_rows: each, map_page_rows: 5, ..ParquetOptions::default() }).await;
        (dir, location)
    }

    /// The times of the rows of an answer in the table's time column, as
    /// the answer writes them.
    fn stamps(rows: &str) -> Vec<String> {
        serde_json::from_str::<serde_json::Value>(rows).unwrap().as_array().unwrap().iter().map(|row| row["timestamp"].to_string()).collect()
    }

    /// The times of the rows of an answer, in their order.
    fn times(rows: &str) -> Vec<i64> {
        serde_json::from_str::<serde_json::Value>(rows).unwrap().as_array().unwrap().iter().map(|row| row["timestamp_ns"].as_i64().unwrap()).collect()
    }

    /// What answering took: the row groups whose times were read when it
    /// was planned and how many rows' times, and the row groups its scans
    /// were given and how many rows of them.
    fn counts(took: &serde_json::Value) -> [Option<u64>; 4] {
        ["row_groups_read_for_times", "rows_read_for_times", "row_groups_to_read", "rows_to_read"].map(|key| took[key].as_u64())
    }

    /// A reader that reads the times first however little the scan would
    /// fetch without them: a test's table is a few kilobytes.
    fn always() -> Options {
        Options { read_times_from_bytes: 0, ..Options::default() }
    }

    /// The plan `sql` is run by, by a reader of the table at `at` with
    /// `options`: the times it says were read were read to make it.
    async fn planned(at: &str, sql: &str, options: &Options) -> String {
        let engine = Engine::with_catalog(&[("logs".to_string(), at.to_string())], options, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        engine.plan_run(sql).await.unwrap()
    }

    /// The plan's lines that say what was read when it was planned.
    fn lines(plan: &str) -> Vec<&str> {
        plan.lines().map(str::trim).filter(|line| line.starts_with("TimesReadExec")).collect()
    }

    /// How many streams each scan of `plan` has, as the plan says it.
    fn streams_of(plan: &str) -> Vec<usize> {
        let said = plan.lines().filter(|line| line.contains("DataSourceExec")).map(|line| line.split_once("file_groups={").expect("a scan's file groups").1);
        said.map(|groups| groups.split_once(" group").expect("how many groups").0.parse().expect("a count of groups")).collect()
    }

    /// One service's rows, a third of each row group, which an index
    /// chooses. The footers leave all ten row groups, 167 rows: each row
    /// group reaches past where any other begins. With the times of those
    /// rows read, the four row groups that end latest and then the six
    /// that reach what those give, the scan is given the five rows kept,
    /// each in a row group of its own; and the earliest five are found the
    /// same way from the other end. A reader told not to read the times
    /// is given the 167, and reads the long text of all ten row groups
    /// where this one reads it of five: a file this small is read in
    /// stretches wider than its pages, so the bytes say the row groups and
    /// not the pages.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_latest_rows_and_the_earliest_are_found_by_reading_the_times() {
        let (_dir, at) = logs("found", 50, spread).await;
        let reads = always();
        let reads_none = Options { read_times: false, ..Options::default() };
        for (order, side, kept, bound) in [("desc", "after", [499, 496, 493, 490, 488], 488), ("asc", "before", [2, 5, 8, 10, 13], 13)] {
            let sql = format!("select timestamp_ns, log_attributes['prompt'] as prompt from logs where service_name = 'svc-1' order by timestamp_ns {order} limit 5");
            let (rows, took) = asked_with(&at, "logs", &sql, &reads).await;
            assert_eq!(times(&rows), kept.map(second), "{sql}");
            assert_eq!(counts(&took), [Some(10), Some(167), Some(5), Some(5)], "{sql}: {took}");
            let plan = planned(&at, &sql, &reads).await;
            let line = format!("TimesReadExec: read when planned: the times of rows=167 in row_groups=10, rounds=2; the scan reads the rows at or {side} {} us", said(bound));
            assert_eq!(lines(&plan), [line.as_str()], "{plan}");
            assert_eq!(streams_of(&plan), [5], "{plan}");

            let (rows, all) = asked_with(&at, "logs", &sql, &reads_none).await;
            assert_eq!(times(&rows), kept.map(second), "{sql}");
            assert_eq!(counts(&all), [None, None, Some(10), Some(167)], "{sql}: {all}");
            let plan = planned(&at, &sql, &reads_none).await;
            assert!(lines(&plan).is_empty() && streams_of(&plan) == [10], "{plan}");
            let (read, every) = (took["bytes"].as_u64().unwrap(), all["bytes"].as_u64().unwrap());
            assert!(read * 3 < every * 2, "{sql}: {read} bytes read, and {every} without the times read first");
        }
    }

    /// With every row chosen, a page's footer says the time of one row,
    /// its latest, and the footers leave the five row groups whose latest
    /// rows are the five kept: 250 rows. Their times say which five.
    #[tokio::test(flavor = "multi_thread")]
    async fn of_the_row_groups_the_footers_leave_the_rows_kept_are_found() {
        let (_dir, at) = logs("pages", 50, spread).await;
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5";
        let (rows, took) = asked_with(&at, "logs", sql, &always()).await;
        assert_eq!(times(&rows), [499, 498, 497, 496, 495].map(second));
        assert_eq!(counts(&took), [Some(5), Some(250), Some(5), Some(5)], "{took}");
        let plan = planned(&at, sql, &always()).await;
        let line = format!("TimesReadExec: read when planned: the times of rows=250 in row_groups=5, rounds=2; the scan reads the rows at or after {} us", said(495));
        assert_eq!(lines(&plan), [line.as_str()], "{plan}");
        let (rows, all) = asked_with(&at, "logs", sql, &Options { read_times: false, ..Options::default() }).await;
        assert_eq!(times(&rows), [499, 498, 497, 496, 495].map(second));
        assert_eq!(counts(&all), [None, None, Some(5), Some(250)], "{all}");
        // What the plan is to read at the most is its scan's: the five row groups' chunks of the column
        // asked for, either way, with nothing in it of the times that were read to make the plan.
        let most = |took: &serde_json::Value| took["bytes_to_read_at_most"].as_u64();
        assert!(most(&took).is_some_and(|most| most > 0) && most(&took) == most(&all), "{took} {all}");
    }

    /// Under a bound of the time to the nanosecond whose number is inside a
    /// microsecond the rows kept are found the same way. The row groups
    /// wholly within the bound are those every row of which the question
    /// chooses: their times are read, five row groups in two rounds. The
    /// five the bound ends within are not read for their times, and the
    /// scan checks each of their rows in those that reach what the others'
    /// times give. Each row is some hundreds of nanoseconds into its
    /// second, and the bound is between the rows of one microsecond: the
    /// row at the second 495 is 500 ns into it and the bound 350, so the
    /// latest five before it are those at 494 to 490; the row at the
    /// second 4 is 400 ns into it, and the earliest five after 450 are
    /// those at 5 to 9. The rows are those of a reader told not to read
    /// the times, under a sort by either time.
    #[tokio::test(flavor = "multi_thread")]
    async fn under_a_bound_inside_a_microsecond_the_rows_kept_are_found_by_reading_the_times() {
        let (_dir, at) = logs("bound-inside", 50, |i| spread(i) + (i % 7) as i64 * 100).await;
        let reads_none = Options { read_times: false, ..Options::default() };
        for (order, bound, kept) in [("desc", format!("< {}", second(495) + 350), [(494, 400), (493, 300), (492, 200), (491, 100), (490, 0)]), ("asc", format!("> {}", second(4) + 450), [(5, 500), (6, 600), (7, 0), (8, 100), (9, 200)])] {
            for by in ["timestamp_ns", "timestamp"] {
                let sql = format!("select timestamp, timestamp_ns from logs where timestamp_ns {bound} order by {by} {order} limit 5");
                let (rows, took) = asked_with(&at, "logs", &sql, &always()).await;
                assert_eq!(times(&rows), kept.map(|(seconds, more)| second(seconds) + more), "{sql}");
                assert_eq!(counts(&took)[..2], [Some(5), Some(250)], "{sql}: {took}");
                let (same, all) = asked_with(&at, "logs", &sql, &reads_none).await;
                assert_eq!((rows, counts(&all)[0]), (same, None), "{sql}: {all}");
            }
        }
    }

    /// A reader told to read every row group of the files that can hold a
    /// question's rows, or every chosen row of the row groups whose times
    /// reach them, reads no times first, though it would read them from
    /// the first byte: it is given what the same reader is given that is
    /// told not to read them, and its plan has no line.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_times_are_read_by_a_reader_told_to_read_every_row_group_or_every_page() {
        let (_dir, at) = logs("told-every", 50, spread).await;
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5";
        let latest = [499, 498, 497, 496, 495].map(second);
        let (rows, took) = asked_with(&at, "logs", sql, &always()).await;
        assert_eq!((times(&rows), counts(&took)), (latest.to_vec(), [Some(5), Some(250), Some(5), Some(5)]), "{took}");
        for (every_row_group, every_page) in [(true, false), (false, true), (true, true)] {
            let told = |read_times: bool| Options { row_group_times: !every_row_group, page_times: !every_page, read_times, ..always() };
            let (rows, took) = asked_with(&at, "logs", sql, &told(true)).await;
            let (unread_rows, unread) = asked_with(&at, "logs", sql, &told(false)).await;
            assert_eq!((times(&rows), times(&unread_rows)), (latest.to_vec(), latest.to_vec()), "every row group {every_row_group}, every page {every_page}");
            assert_eq!(counts(&took), counts(&unread), "every row group {every_row_group}, every page {every_page}: {took}");
            assert_eq!(counts(&took)[..2], [None, None], "every row group {every_row_group}, every page {every_page}: {took}");
            assert!(lines(&planned(&at, sql, &told(true)).await).is_empty(), "every row group {every_row_group}, every page {every_page}");
        }
    }

    /// Rows at the bound, under each sort. Each pair of row groups holds
    /// the same times: the five latest rows are two at 498, two at 496 and
    /// one of the two at 494. A sort by `timestamp_ns` may tell the two
    /// apart where the table's time does not, and the scan is given all
    /// six. To a sort by the table's time they are ties: the scan is given
    /// five, the one at 494 in the row group that was read first of the
    /// two, and the other row group is not its to read.
    #[tokio::test(flavor = "multi_thread")]
    async fn of_rows_at_the_bound_a_sort_by_the_tables_time_is_given_as_many_as_it_keeps() {
        let (_dir, at) = logs("pairs", 50, |i| second(((i % 50) * 10 + i / 50 / 2 * 2) as i64)).await;
        for (key, given) in [("timestamp_ns", 6), ("timestamp", 5)] {
            let sql = format!("select timestamp, timestamp_ns from logs order by {key} desc limit 5");
            for options in [always(), Options { read_times: false, ..Options::default() }] {
                let (rows, _) = asked_with(&at, "logs", &sql, &options).await;
                assert_eq!(times(&rows), [498, 498, 496, 496, 494].map(second), "{sql}");
            }
            let (_, took) = asked_with(&at, "logs", &sql, &always()).await;
            assert_eq!(counts(&took), [Some(6), Some(300), Some(given), Some(given)], "{sql}: {took}");
            let plan = planned(&at, &sql, &always()).await;
            let line = format!("TimesReadExec: read when planned: the times of rows=300 in row_groups=6, rounds=2; the scan reads the rows at or after {} us", said(494));
            assert_eq!(lines(&plan), [line.as_str()], "{plan}");
        }
    }

    /// A thousand row groups of two rows, every row at one time. The four
    /// read first hold eight rows at that time, which is the bound, and no
    /// row group goes past it: one round, where there was a round for
    /// every 128 of the thousand. To a sort by the table's time the rows
    /// are ties, and the scan is given five of the eight, in three row
    /// groups with a stream each. A sort by `timestamp_ns` may tell rows
    /// of one microsecond apart: the scan is given the four row groups
    /// read and the 996 others unread, which its plan says, and reads
    /// them under the sort's own word, by the 32 streams a scan of a
    /// thousand row groups has under such a sort and not by a stream for
    /// each up to the reader's 128.
    #[tokio::test(flavor = "multi_thread")]
    async fn rows_all_at_one_time_are_read_for_in_one_round() {
        let (_dir, at) = logs_of("level", 2_000, 2, |_| second(7)).await;
        let reads_none = Options { read_times: false, ..Options::default() };
        for (order, side) in [("desc", "after"), ("asc", "before")] {
            let sql = format!("select timestamp, timestamp_ns from logs order by timestamp {order} limit 5");
            let (rows, took) = asked_with(&at, "logs", &sql, &Options::default()).await;
            assert_eq!(times(&rows), [7; 5].map(second), "{sql}");
            assert_eq!(counts(&took), [Some(4), Some(8), Some(3), Some(5)], "{sql}: {took}");
            let plan = planned(&at, &sql, &Options::default()).await;
            let line = format!("TimesReadExec: read when planned: the times of rows=8 in row_groups=4, rounds=1; the scan reads the rows at or {side} {} us", said(7));
            assert_eq!((lines(&plan), streams_of(&plan)), (vec![line.as_str()], vec![3]), "{plan}");
            let (_, all) = asked_with(&at, "logs", &sql, &reads_none).await;
            assert_eq!(counts(&all), [None, None, Some(1_000), Some(2_000)], "{sql}: {all}");

            let sql = format!("select timestamp, timestamp_ns from logs order by timestamp_ns {order} limit 5");
            let (rows, took) = asked_with(&at, "logs", &sql, &Options::default()).await;
            assert_eq!(times(&rows), [7; 5].map(second), "{sql}");
            assert_eq!(counts(&took), [Some(4), Some(8), Some(1_000), Some(2_000)], "{sql}: {took}");
            let plan = planned(&at, &sql, &Options::default()).await;
            let line = format!("{line}, and for the sort to tell apart the rows at that time: unread_at_bound=996 row groups that reach it and go no further, whole_at_bound=0 that hold more rows at or {side} it than are kept");
            // The 996 are not begun 128 at a time, as the four found alone would be: the scan has the few
            // streams, and the sort's own word passes by what is not begun when it has its five.
            assert_eq!((lines(&plan), streams_of(&plan)), (vec![line.as_str()], vec![32]), "{plan}");
            assert_eq!(streams_of(&planned(&at, &sql, &reads_none).await), [32], "{sql}");
        }
    }

    /// Rows some hundreds of nanoseconds apart inside the microsecond the
    /// bound is, in row groups that were read and in row groups that were
    /// not. A hundred row groups of five rows. The last holds the three
    /// latest rows and two inside one microsecond; the nine before it hold
    /// a row each inside that microsecond, the later in it the later the
    /// row group, and the first ten are the same from the other end. Of
    /// the ten row groups the footers leave, the four read first give the
    /// microsecond as the bound, and the six others reach it and go no
    /// further. A sort by `timestamp_ns` keeps the rows latest in that
    /// microsecond, which are in two of the six: the scan is given them
    /// unread, and the answer is the one a reader gives that reads no
    /// times. To a sort by the table's time the rows of the microsecond
    /// are ties, and the two in the row group read first are the scan's.
    #[tokio::test(flavor = "multi_thread")]
    async fn rows_apart_inside_the_bounds_microsecond_are_the_scans_to_tell() {
        let (late, early) = (second(1_000), second(100));
        let (_dir, at) = logs("apart", 5, |i| match (i / 5, i % 5) {
            (99, row @ 0..=2) => second(2_000 + row as i64),
            (99, row) => late + 50 + 100 * (row as i64 - 3),
            (group @ 90..=98, 4) => late + 100 * (group as i64 - 89),
            (0, row @ 0..=2) => second(10 + row as i64),
            (0, row) => early + 850 + 100 * (row as i64 - 3),
            (group @ 1..=9, 0) => early + 100 * (10 - group as i64),
            _ => second(200 + i as i64),
        })
        .await;
        let reads_none = Options { read_times: false, ..Options::default() };
        let latest = [second(2_002), second(2_001), second(2_000), late + 900, late + 800];
        let earliest = [second(10), second(11), second(12), early + 100, early + 200];
        for (order, side, kept, bound) in [("desc", "after", latest, late / 1_000), ("asc", "before", earliest, early / 1_000)] {
            let sql = format!("select timestamp, timestamp_ns from logs order by timestamp_ns {order} limit 5");
            let (rows, took) = asked_with(&at, "logs", &sql, &always()).await;
            assert_eq!(times(&rows), kept, "{sql}");
            assert_eq!(counts(&took), [Some(4), Some(20), Some(10), Some(38)], "{sql}: {took}");
            let plan = planned(&at, &sql, &always()).await;
            let line = format!("TimesReadExec: read when planned: the times of rows=20 in row_groups=4, rounds=1; the scan reads the rows at or {side} {bound} us");
            let unread = format!("{line}, and for the sort to tell apart the rows at that time: unread_at_bound=6 row groups that reach it and go no further, whole_at_bound=0 that hold more rows at or {side} it than are kept");
            assert_eq!(lines(&plan), [unread.as_str()], "{plan}");
            let (unread_rows, all) = asked_with(&at, "logs", &sql, &reads_none).await;
            assert_eq!((times(&unread_rows), counts(&all)), (kept.to_vec(), [None, None, Some(10), Some(50)]), "{sql}: {all}");

            let sql = format!("select timestamp, timestamp_ns from logs order by timestamp {order} limit 5");
            let (rows, took) = asked_with(&at, "logs", &sql, &always()).await;
            let (unread_rows, _) = asked_with(&at, "logs", &sql, &reads_none).await;
            assert_eq!(stamps(&rows), stamps(&unread_rows), "{sql}");
            assert_eq!(times(&rows)[..3], kept[..3], "{sql}");
            assert_eq!(counts(&took), [Some(4), Some(20), Some(1), Some(5)], "{sql}: {took}");
            assert_eq!(lines(&planned(&at, &sql, &always()).await), [line.as_str()], "{sql}");
        }
    }

    /// A row group that holds more rows at the bound or past it than the
    /// sort keeps, some of those at the bound not held. The last of ten
    /// row groups holds fifty rows inside one microsecond, ten nanoseconds
    /// apart in the order they lie, and they are the latest. Of a row
    /// group's rows no more are held than the sort keeps, the first read
    /// of those at one time: the five held are not the five latest to the
    /// nanosecond. So a sort by `timestamp_ns` is given the row group as
    /// it was read, which its plan says, and a sort by the table's time,
    /// to which the fifty are ties, the five that were held.
    ///
    /// And one with rows past the bound beside those at it: three rows
    /// two seconds later than the rest and, a second before those, three
    /// inside one microsecond, the later the row the earlier in it. The
    /// five held are the three and the first two read of the microsecond,
    /// which are its earliest: the third, let go, is one the sort keeps.
    /// The row group is the scan's whole, the rows past the bound with it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_row_group_of_more_rows_at_the_bound_than_are_kept_is_the_scans_whole() {
        let late = second(1_000);
        let level = |i: usize| if i >= 450 { late + 10 * (i as i64 - 450) } else { second(200 + i as i64) };
        let with_rows_past = |i: usize| match i {
            450..=452 => late + 100 * (i as i64 - 449),
            497..=499 => second(1_002 + i as i64 - 497),
            _ => second(200 + i as i64),
        };
        let kept_level = [490, 480, 470, 460, 450].map(|ns| late + ns);
        let kept_past = [second(1_004), second(1_003), second(1_002), late + 300, late + 200];
        for (name, at, kept) in [("whole", &level as &dyn Fn(usize) -> i64, kept_level), ("whole-past", &with_rows_past, kept_past)] {
            let (_dir, at) = logs(name, 50, at).await;
            let line = format!("TimesReadExec: read when planned: the times of rows=50 in row_groups=1, rounds=1; the scan reads the rows at or after {} us", late / 1_000);
            let sql = "select timestamp, timestamp_ns from logs order by timestamp_ns desc limit 5";
            for options in [always(), Options { read_times: false, ..Options::default() }] {
                let (rows, _) = asked_with(&at, "logs", sql, &options).await;
                assert_eq!(times(&rows), kept, "{name}");
            }
            let (_, took) = asked_with(&at, "logs", sql, &always()).await;
            assert_eq!(counts(&took), [Some(1), Some(50), Some(1), Some(50)], "{name}: {took}");
            let whole = format!("{line}, and for the sort to tell apart the rows at that time: unread_at_bound=0 row groups that reach it and go no further, whole_at_bound=1 that hold more rows at or after it than are kept");
            assert_eq!(lines(&planned(&at, sql, &always()).await), [whole.as_str()], "{name}");

            let sql = "select timestamp, timestamp_ns from logs order by timestamp desc limit 5";
            let (rows, took) = asked_with(&at, "logs", sql, &always()).await;
            assert_eq!(times(&rows).iter().map(|ns| ns / 1_000).collect::<Vec<_>>(), kept.map(|ns| ns / 1_000), "{name}");
            assert_eq!(counts(&took), [Some(1), Some(50), Some(1), Some(5)], "{name}: {took}");
            assert_eq!(lines(&planned(&at, sql, &always()).await), [line.as_str()], "{name}");
        }
    }

    /// A hundred row groups of five rows, the last row of each at the same
    /// time and the latest there is. The five latest rows are five of
    /// those hundred: all hundred are read, and each of their row groups
    /// has a stream, since none is begun for nothing. Left to what the
    /// footers say, the scan is given every row, and 32 streams.
    #[tokio::test(flavor = "multi_thread")]
    async fn row_groups_found_by_reading_each_have_a_stream() {
        let (_dir, at) = logs("tied", 5, |i| second(if i % 5 == 4 { 1_000 } else { i as i64 })).await;
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5";
        let (rows, took) = asked_with(&at, "logs", sql, &Options::default()).await;
        assert_eq!(times(&rows), [1_000; 5].map(second));
        assert_eq!(counts(&took), [Some(100), Some(500), Some(100), Some(100)], "{took}");
        let plan = planned(&at, sql, &Options::default()).await;
        let line = format!("TimesReadExec: read when planned: the times of rows=500 in row_groups=100, rounds=2; the scan reads the rows at or after {} us", said(1_000));
        assert_eq!((lines(&plan), streams_of(&plan)), (vec![line.as_str()], vec![100]), "{plan}");

        let reads_none = Options { read_times: false, ..Options::default() };
        let (rows, all) = asked_with(&at, "logs", sql, &reads_none).await;
        assert_eq!(times(&rows), [1_000; 5].map(second));
        assert_eq!(counts(&all), [None, None, Some(100), Some(500)], "{all}");
        assert_eq!(streams_of(&planned(&at, sql, &reads_none).await), [32]);
    }

    /// The times are read first for a scan left more than 48 row groups.
    /// For ten row groups a reader as it is started reads none and plans
    /// as one told not to, and a plan asked of it has no line; so does one
    /// told to read them from more bytes than the scan would fetch, and
    /// one told to read them from the first byte reads them. A scan of
    /// fifty row groups has them read whatever it would fetch, and one of
    /// 46 has not: there the reader goes by the bytes it was told.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_times_are_read_for_a_scan_that_is_small_as_planned() {
        let (_dir, at) = logs("small", 50, spread).await;
        let sql = "select timestamp_ns from logs where service_name = 'svc-1' order by timestamp_ns desc limit 5";
        let reads_none = Options { read_times: false, ..Options::default() };
        assert_eq!(Options::default().read_times_from_bytes, u64::MAX);
        for from in [64 << 20, u64::MAX] {
            let options = Options { read_times_from_bytes: from, ..Options::default() };
            let (rows, took) = asked_with(&at, "logs", sql, &options).await;
            assert_eq!(times(&rows), [499, 496, 493, 490, 488].map(second), "from {from}");
            assert_eq!(counts(&took), [None, None, Some(10), Some(167)], "from {from}: {took}");
            assert_eq!(planned(&at, sql, &options).await, planned(&at, sql, &reads_none).await, "from {from}");
            let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &options, None).unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            let plan = engine.explain(sql).await.unwrap();
            assert!(lines(&plan).is_empty(), "from {from}: {plan}");
        }
        for from in [0, 1] {
            let options = Options { read_times_from_bytes: from, ..Options::default() };
            let (rows, took) = asked_with(&at, "logs", sql, &options).await;
            assert_eq!(times(&rows), [499, 496, 493, 490, 488].map(second), "from {from}");
            assert_eq!(counts(&took), [Some(10), Some(167), Some(5), Some(5)], "from {from}: {took}");
        }
        // Row groups of ten rows that span one another, a third of each chosen, none of which the
        // footers leave out: row `i` is in row group `i / 10`, at the second `(i % 10) * 100 + i / 10`.
        // A scan left 48 of them has a stream for each, of this reader's 128, and asks for them all at
        // once: its times are not read. One left 49 has them read, the four that end latest and then
        // the 45 that go past what those give, and is given the five rows.
        let never = Options { read_times_from_bytes: u64::MAX, ..Options::default() };
        for (rows, row_groups, chosen, read) in [(480usize, 48u64, 160u64, false), (490, 49, 163, true)] {
            let (_dir, at) = logs_of(&format!("small-{rows}"), rows, 10, |i| second(((i % 10) * 100 + i / 10) as i64)).await;
            let unread = [None, None, Some(row_groups), Some(chosen)];
            let found = [Some(row_groups), Some(chosen), Some(5), Some(5)];
            let (latest, all) = asked_with(&at, "logs", sql, &reads_none).await;
            assert_eq!((times(&latest), counts(&all)), ([946, 943, 940, 937, 934].map(second).to_vec(), unread), "{rows}: {all}");
            let (rows_found, took) = asked_with(&at, "logs", sql, &never).await;
            assert_eq!((&rows_found, counts(&took)), (&latest, if read { found } else { unread }), "{rows}: {took}");
            let plan = planned(&at, sql, &never).await;
            let line = format!("TimesReadExec: read when planned: the times of rows={chosen} in row_groups={row_groups}, rounds=2; the scan reads the rows at or after {} us", said(934));
            assert_eq!(lines(&plan), if read { vec![line.as_str()] } else { Vec::new() }, "{rows}: {plan}");
            let (rows_found, took) = asked_with(&at, "logs", sql, &always()).await;
            assert_eq!((&rows_found, counts(&took)), (&latest, found), "{rows}: {took}");
        }
    }

    /// A round after the first is of no more row groups than the scan has
    /// streams. The first four row groups read leave six that go past
    /// what they give, and each lot read moves the bound no further than
    /// the next reaches: a reader of 128 streams reads the six in one
    /// round, one of two streams in three, two at a time, and one of one
    /// stream in six. The rows found are the same, and so is what was
    /// read for them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_round_of_times_is_of_no_more_row_groups_than_the_scan_has_streams() {
        let (_dir, at) = logs("rounds", 50, spread).await;
        for (order, side, kept, bound) in [("desc", "after", [499, 496, 493, 490, 488], 488), ("asc", "before", [2, 5, 8, 10, 13], 13)] {
            let sql = format!("select timestamp_ns from logs where service_name = 'svc-1' order by timestamp_ns {order} limit 5");
            for (streams, rounds) in [(128, 2), (2, 4), (1, 7)] {
                let options = Options { scan_partitions: streams, ..always() };
                let (rows, took) = asked_with(&at, "logs", &sql, &options).await;
                assert_eq!((times(&rows), counts(&took)), (kept.map(second).to_vec(), [Some(10), Some(167), Some(5), Some(5)]), "{streams} streams, {sql}: {took}");
                let plan = planned(&at, &sql, &options).await;
                let line = format!("TimesReadExec: read when planned: the times of rows=167 in row_groups=10, rounds={rounds}; the scan reads the rows at or {side} {} us", said(bound));
                assert_eq!(lines(&plan), [line.as_str()], "{streams} streams, {sql}: {plan}");
            }
        }
    }

    /// A second file, too few of whose rows hold the model for it to be a
    /// term of its index: the file's keys name the rows that may, and a
    /// scan of its own reads those and checks each. Its three row groups
    /// all reach what the first file's footers give. The first stops
    /// short of what the first file's times give, and is left out. The
    /// second goes past that, by rows that do not hold the model, and is
    /// read. The third holds rows in the bound's own microsecond and none
    /// past it. Under a sort by `timestamp_ns` it is read, since which of
    /// those rows the sort keeps the table's time does not say: the fifth
    /// row of the answer is one of its rows, some hundreds of nanoseconds
    /// after the first file's row of that microsecond. Under a sort by the
    /// table's time its rows are ties with that row, which is in hand,
    /// and it is left out as well. A reader told not to read the times
    /// reads all three beside the first file's ten.
    #[tokio::test(flavor = "multi_thread")]
    async fn row_groups_a_files_keys_name_rows_of_are_held_to_the_bound_that_was_read() {
        let dir = Scratch::new("keyed");
        let (at, store, mut table) = made_as(&dir.0, "logs", TableOptions { fields: true, attributes: Attributes::All, ..TableOptions::default() }).await;
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes,keys,attributes";
        let how = ParquetOptions { row_group_rows: 50, map_page_rows: 5, ..ParquetOptions::default() };
        put_with(&store, &mut table, "f0", &records_at(0, 500, "prompt", spread), Shape::Otel, true, &how, set).await;
        // Thirty rows in row groups of ten, ten of which hold the model. The first ten from the 100th
        // second, a second apart. Of the second ten, those that hold the model from the 410th second
        // and the others in the 495th. The last ten in the first microsecond of the 488th second, a
        // hundred nanoseconds apart.
        let few = |i: usize| {
            let k = i as i64 - 3_000;
            if k < 10 {
                second(100 + k)
            } else if k >= 20 {
                second(488) + (k - 20) * 100
            } else if i % 3 == 1 {
                second(400 + k)
            } else {
                second(495) + k * 1_000_000
            }
        };
        let tens = ParquetOptions { row_group_rows: 10, map_page_rows: 5, ..ParquetOptions::default() };
        put_with(&store, &mut table, "f1", &records_at(3_000, 30, "prompt", few), Shape::Otel, true, &tens, set).await;
        let (reads, reads_none) = (always(), Options { read_times: false, ..Options::default() });
        let micros = |rows: &str| times(rows).into_iter().map(|ns| ns / 1_000).collect::<Vec<i64>>();
        for (column, row_groups) in [("timestamp_ns", 7), ("timestamp", 6)] {
            let sql = format!("select timestamp, timestamp_ns from logs where log_attributes['model'] = 'm1' order by {column} desc limit 5");
            for (options, read) in [(&reads, [Some(10), Some(167), Some(row_groups)]), (&reads_none, [None, None, Some(13)])] {
                let (rows, took) = asked_with(&at, "logs", &sql, options).await;
                assert_eq!(micros(&rows), [499, 496, 493, 490, 488].map(said), "{sql}");
                if column == "timestamp_ns" {
                    assert_eq!(times(&rows)[4], second(488) + 800, "{sql}");
                }
                assert_eq!(counts(&took)[..3], read, "{sql}: {took}");
                assert_eq!(streams_of(&planned(&at, &sql, options).await).len(), 2, "{sql}");
            }
            assert_eq!(lines(&planned(&at, &sql, &reads).await).len(), 1, "{sql}");
        }
    }

    /// A sort that keeps as many rows as there are, or more, has nothing to
    /// find: no times are read, and the plan is the one a reader told not
    /// to read them makes. One row fewer and they are read, the ten row
    /// groups at once, since all of them hold the rows kept.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_times_are_read_for_a_sort_that_keeps_every_row() {
        let (_dir, at) = logs("every", 50, spread).await;
        let (reads, reads_none) = (always(), Options { read_times: false, ..Options::default() });
        for kept in [500, 501, 5_000] {
            let sql = format!("select timestamp_ns from logs order by timestamp_ns desc limit {kept}");
            let (rows, took) = asked_with(&at, "logs", &sql, &reads).await;
            assert_eq!(times(&rows), (0..500).rev().map(second).collect::<Vec<i64>>(), "{sql}");
            assert_eq!(counts(&took), [None, None, Some(10), Some(500)], "{sql}: {took}");
            assert_eq!(planned(&at, &sql, &reads).await, planned(&at, &sql, &reads_none).await, "{sql}");
        }
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 499";
        let (rows, took) = asked_with(&at, "logs", sql, &reads).await;
        assert_eq!(times(&rows), (1..500).rev().map(second).collect::<Vec<i64>>());
        assert_eq!(counts(&took), [Some(10), Some(500), Some(10), Some(499)], "{took}");
        let line = format!("TimesReadExec: read when planned: the times of rows=500 in row_groups=10, rounds=1; the scan reads the rows at or after {} us", said(1));
        assert_eq!(lines(&planned(&at, sql, &reads).await), [line.as_str()]);
    }

    /// The rows kept may lie in too many row groups for their times to be
    /// worth a round. Twenty row groups of 25 rows that span one another:
    /// sixteen of them hold the 400 latest rows whichever those are, and
    /// the times are read, of all twenty in the end; the 401 latest take a
    /// seventeenth, and none is read: the plan is the one a reader told not
    /// to read them makes. It is so of a scan left many row groups as
    /// well: of a hundred row groups of five rows, of which the footers
    /// leave more than 48, sixteen hold the 80 latest rows, and the 81
    /// latest take a seventeenth.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_times_are_read_where_the_rows_kept_are_in_more_than_sixteen_row_groups() {
        let reads_none = Options { read_times: false, ..Options::default() };
        for (each, many, reads, kept) in [(25usize, false, always(), [400usize, 401]), (5, true, Options::default(), [80, 81])] {
            let wide = 500 / each;
            let (_dir, at) = logs(&format!("most-{each}"), each, |i| second(((i % each) * wide + i / each) as i64)).await;
            for (kept, read) in [(kept[0], true), (kept[1], false)] {
                let sql = format!("select timestamp_ns from logs order by timestamp_ns desc limit {kept}");
                let (rows, all) = asked_with(&at, "logs", &sql, &reads_none).await;
                assert_eq!(counts(&all)[..2], [None, None], "{sql}: {all}");
                assert_eq!(counts(&all)[2].map(|left| left > 48), Some(many), "{sql}: {all}");
                let (found, took) = asked_with(&at, "logs", &sql, &reads).await;
                assert_eq!(found, rows, "{sql}");
                assert_eq!(counts(&took)[0].is_some(), read, "{sql}: {took}");
                if !read {
                    assert_eq!(counts(&took), counts(&all), "{sql}: {took}");
                    assert_eq!(planned(&at, &sql, &reads).await, planned(&at, &sql, &reads_none).await, "{sql}");
                }
            }
        }
    }

    /// With rows skipped before those given, the sort keeps the skipped and
    /// the given: the eight latest are found, and the answer is the fourth
    /// to the eighth of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_rows_an_offset_skips_are_found_with_the_rows_given() {
        let (_dir, at) = logs("offset", 50, spread).await;
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5 offset 3";
        for options in [always(), Options { read_times: false, ..Options::default() }] {
            let (rows, _) = asked_with(&at, "logs", sql, &options).await;
            assert_eq!(times(&rows), [496, 495, 494, 493, 492].map(second));
        }
        let (_, took) = asked_with(&at, "logs", sql, &always()).await;
        assert_eq!(counts(&took), [Some(8), Some(400), Some(8), Some(8)], "{took}");
        let line = format!("TimesReadExec: read when planned: the times of rows=400 in row_groups=8, rounds=2; the scan reads the rows at or after {} us", said(492));
        assert_eq!(lines(&planned(&at, sql, &always()).await), [line.as_str()]);
    }

    /// No times are read where the footers' bound is not gone by either: a
    /// sort by something else and then by the time, and a question with a
    /// comparison each row is read for, alone and beside one an index
    /// answers and an attribute the files' keys name. The plan of each is,
    /// word for word, the one a reader told not to read the times makes.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_times_are_read_where_the_rows_kept_are_not_known_from_the_times_alone() {
        let (_dir, at) = logs("unknown", 50, spread).await;
        let (reads, reads_none) = (always(), Options { read_times: false, ..Options::default() });
        let asked = [
            "select timestamp_ns from logs order by service_name, timestamp_ns desc limit 5",
            "select timestamp_ns from logs where service_name = 'svc-1' and log_attributes['model'] = 'm1' and log_attributes['prompt'] like '%a%' order by timestamp_ns desc limit 5",
            "select timestamp_ns from logs where log_attributes['prompt'] like '%a%' order by timestamp_ns desc limit 5",
        ];
        for sql in asked {
            let (rows, took) = asked_with(&at, "logs", sql, &reads).await;
            let (without, _) = asked_with(&at, "logs", sql, &reads_none).await;
            assert_eq!((times(&rows).len(), &rows), (5, &without), "{sql}");
            assert_eq!(counts(&took)[..2], [None::<u64>, None], "{sql}: {took}");
            let plan = planned(&at, sql, &reads).await;
            assert!(lines(&plan).is_empty(), "{sql}: {plan}");
            assert_eq!(plan, planned(&at, sql, &reads_none).await, "{sql}");
        }
    }

    /// A second file, of one row group that ends halfway through the
    /// first file's time. The footers leave it: it reaches past where the
    /// first file's row groups begin. It stops short of what the first
    /// four row groups read give, and its times are not read.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_row_group_that_stops_short_of_what_the_first_give_is_not_read() {
        let dir = Scratch::new("short");
        let (at, store, mut table) = made_with_fields(&dir.0, "logs").await;
        let how = ParquetOptions { row_group_rows: 50, map_page_rows: 5, ..ParquetOptions::default() };
        put_as(&store, &mut table, "f0", &records_at(0, 500, "prompt", spread), Shape::Otel, true, &how).await;
        // Fifty rows five seconds apart, from the first file's first second to its 245th.
        put_as(&store, &mut table, "f2", &records_at(2_000, 50, "prompt", |i| second((i as i64 - 2_000) * 5)), Shape::Otel, true, &how).await;
        let sql = "select timestamp_ns from logs where service_name = 'svc-1' order by timestamp_ns desc limit 5";
        let (rows, took) = asked_with(&at, "logs", sql, &always()).await;
        assert_eq!(times(&rows), [499, 496, 493, 490, 488].map(second));
        assert_eq!(counts(&took), [Some(10), Some(167), Some(5), Some(5)], "{took}");
        // Left to the footers: the eleven row groups, the first file's 167 rows and the second's 16.
        let (rows, all) = asked_with(&at, "logs", sql, &Options { read_times: false, ..Options::default() }).await;
        assert_eq!(times(&rows), [499, 496, 493, 490, 488].map(second));
        assert_eq!(counts(&all), [None, None, Some(11), Some(183)], "{all}");
    }

    /// A second file of two row groups: the first before every row asked
    /// for, the second from before the time asked since to a little into
    /// the first file's, so that it is read with a check of each row's
    /// time, by a scan of its own. It reaches what the first file's
    /// footers give, and a reader told not to read the times reads it. The
    /// latest rows are found in the first file by its times, which that
    /// row group stops short of: it is left out. The earliest are in it:
    /// it reaches what the first file's times give, and is read beside
    /// the five rows found there.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_row_group_a_time_range_cuts_is_held_to_the_bound_that_was_read() {
        let dir = Scratch::new("cut");
        let (at, store, mut table) = made_with_fields(&dir.0, "logs").await;
        let how = ParquetOptions { row_group_rows: 50, map_page_rows: 5, ..ParquetOptions::default() };
        put_as(&store, &mut table, "f0", &records_at(0, 500, "prompt", spread), Shape::Otel, true, &how).await;
        // Fifty rows from 300 seconds before the first file's, a second apart; and fifty from 150 seconds
        // before it to 95 seconds into it, five seconds apart.
        let earlier = |i: usize| second(if i < 1_050 { i as i64 - 1_300 } else { (i as i64 - 1_050) * 5 - 150 });
        put_as(&store, &mut table, "f1", &records_at(1_000, 100, "prompt", earlier), Shape::Otel, true, &how).await;
        let (reads, reads_none) = (always(), Options { read_times: false, ..Options::default() });
        let asked = [("desc", [499, 496, 493, 490, 488], [Some(10), Some(167), Some(5), Some(5)], 1), ("asc", [-115, -100, -85, -70, -55], [Some(10), Some(167), Some(6), Some(22)], 2)];
        for (order, kept, read, scans) in asked {
            let sql = format!("select timestamp_ns from logs where service_name = 'svc-1' and timestamp_ns >= {} order by timestamp_ns {order} limit 5", second(-125));
            let (rows, took) = asked_with(&at, "logs", &sql, &reads).await;
            assert_eq!(times(&rows), kept.map(second), "{sql}");
            assert_eq!(counts(&took), read, "{sql}: {took}");
            let plan = planned(&at, &sql, &reads).await;
            assert_eq!((lines(&plan).len(), streams_of(&plan).len()), (1, scans), "{sql}: {plan}");
            // Left to the footers: the ten row groups and the one the range cuts, 167 rows and 17.
            let (rows, all) = asked_with(&at, "logs", &sql, &reads_none).await;
            assert_eq!(times(&rows), kept.map(second), "{sql}");
            assert_eq!(counts(&all), [None, None, Some(11), Some(184)], "{sql}: {all}");
            assert_eq!(streams_of(&planned(&at, &sql, &reads_none).await).len(), 2, "{sql}");
        }
    }

    /// A row at the bound that a later round reads is kept under a sort by
    /// `timestamp_ns`, where it is no tie. One service's rows, a third of
    /// each row group, in six row groups. The four that end latest hold a
    /// row of the service each at the seconds 1,004 to 1,001 and one of
    /// them a fifth, 100 ns into the second 1,000: that microsecond is the
    /// bound the first round gives. The row group that ends next goes past
    /// it by a row of another service, and holds two of this one inside
    /// that microsecond, 200 and 300 ns into it, and none later: read in
    /// the second round, they move no bound, and the latest of them is the
    /// fifth row the sort keeps. The scan is given all three rows of the
    /// microsecond, to tell apart. To a sort by the table's time the three
    /// are ties: the second round keeps none of its two, the one in hand
    /// is the fifth, and that row group is not the scan's.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_row_at_the_bound_read_in_a_later_round_is_kept_where_it_is_no_tie() {
        let late = second(1_000);
        let (_dir, at) = logs_of("at-the-bound", 300, 50, |i| match i {
            298 => second(1_004),
            247 => second(1_003),
            199 => second(1_002),
            148 => second(1_001),
            295 => late + 100,
            94 => late + 200,
            97 => late + 300,
            98 => late + 500_000_000,
            _ => second(200 + i as i64),
        })
        .await;
        let reads_none = Options { read_times: false, ..Options::default() };
        let line = format!("TimesReadExec: read when planned: the times of rows=83 in row_groups=5, rounds=2; the scan reads the rows at or after {} us", late / 1_000);
        let sql = "select timestamp, timestamp_ns from logs where service_name = 'svc-1' order by timestamp_ns desc limit 5";
        let kept = [second(1_004), second(1_003), second(1_002), second(1_001), late + 300];
        let (rows, took) = asked_with(&at, "logs", sql, &always()).await;
        assert_eq!((times(&rows), counts(&took)), (kept.to_vec(), [Some(5), Some(83), Some(5), Some(7)]), "{took}");
        assert_eq!(lines(&planned(&at, sql, &always()).await), [line.as_str()]);
        let (unread_rows, _) = asked_with(&at, "logs", sql, &reads_none).await;
        assert_eq!(times(&unread_rows), kept);

        let sql = "select timestamp, timestamp_ns from logs where service_name = 'svc-1' order by timestamp desc limit 5";
        let (rows, took) = asked_with(&at, "logs", sql, &always()).await;
        assert_eq!((times(&rows)[..4].to_vec(), times(&rows)[4] / 1_000, counts(&took)), (kept[..4].to_vec(), late / 1_000, [Some(5), Some(83), Some(4), Some(5)]), "{took}");
        assert_eq!(lines(&planned(&at, sql, &always()).await), [line.as_str()]);
    }

    /// Of a row group read in a later round, the pages whose times are
    /// read are those that can hold a row kept: under a sort by the table's
    /// time the ones that go past the bound, since a row at it is a tie
    /// that is not wanted, and under a sort by `timestamp_ns` the ones that
    /// reach it. Five row groups of 2,048 rows, each in two pages of
    /// times, and one service's rows, a third of each. The four that end
    /// latest hold a row of the service each at the seconds 1,000 to 997,
    /// and one of them a fifth at the second 500, which is the bound the
    /// first round gives. The row group left has a row at 996 in its
    /// second page and one at 500, the latest of the page, in its first:
    /// to a sort by the table's time the first page holds nothing, and the
    /// 342 rows of the second are read where both pages' 683 were; a sort
    /// by `timestamp_ns` has the 683 read.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_page_that_reaches_the_bound_and_goes_no_further_is_not_read_for_ties() {
        let dir = Scratch::new("pages-at-the-bound");
        let (at, store, mut table) = made_with_fields(&dir.0, "logs").await;
        let when = |i: usize| match i {
            10_237 => second(1_000),
            8_191 => second(999),
            6_142 => second(998),
            4_093 => second(997),
            2_047 => second(996),
            10_234 | 1_021 => second(500),
            _ => second(100 + (i % 7) as i64),
        };
        put_as(&store, &mut table, "f0", &records_at(0, 10_240, "prompt", when), Shape::Otel, true, &ParquetOptions { row_group_rows: 2_048, page_rows: 1_024, ..ParquetOptions::default() }).await;
        let reads_none = Options { read_times: false, ..Options::default() };
        let kept = [1_000, 999, 998, 997, 996].map(second);
        for (key, read) in [("timestamp", 2_730 + 342), ("timestamp_ns", 2_730 + 683)] {
            let sql = format!("select timestamp, timestamp_ns from logs where service_name = 'svc-1' order by {key} desc limit 5");
            let (rows, took) = asked_with(&at, "logs", &sql, &always()).await;
            assert_eq!((times(&rows), counts(&took)), (kept.to_vec(), [Some(5), Some(read), Some(5), Some(5)]), "{sql}: {took}");
            let line = format!("TimesReadExec: read when planned: the times of rows={read} in row_groups=5, rounds=2; the scan reads the rows at or after {} us", said(996));
            assert_eq!(lines(&planned(&at, &sql, &always()).await), [line.as_str()], "{sql}");
            let (unread_rows, all) = asked_with(&at, "logs", &sql, &reads_none).await;
            assert_eq!((times(&unread_rows), counts(&all)[..2].to_vec()), (kept.to_vec(), vec![None, None]), "{sql}: {all}");
        }
    }

    /// A reading of the times that fails fails the question, and what read
    /// the other row groups' times for it is ended. Two files: the row
    /// group that ends latest is the second file's, and the three read
    /// beside it are the first's. The scans' room is for one row group at
    /// a time, and is held while the four come to wait for it in the order
    /// they are read; the second file is then taken from the store, and
    /// the room given back. The first in line reads a file that is not
    /// there. The question is told so, and the readings behind it are
    /// ended when its plan's making next runs: here before another has
    /// read, and when nothing holds the room any more, nothing reads on.
    ///
    /// The runtime is made for that. One of a single thread runs the
    /// tasks that are ready, 61 steps of them, before it looks again at
    /// what it was given to run, which here is the question: the reading
    /// given the room as the first failed is ready then, and where its
    /// bytes are there before the runtime has looked, it is done and the
    /// next given the room, all three it may be, on a machine with no
    /// processor to spare. A reader's runtime has threads that take the
    /// question up beside them. This one looks after every step.
    #[test]
    fn a_reading_of_the_times_that_fails_fails_the_question_and_ends_the_others() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().event_interval(1).build().unwrap();
        runtime.block_on(a_reading_that_fails());
    }

    async fn a_reading_that_fails() {
        let dir = Scratch::new("fails");
        let (at, store, mut table) = made_with_fields(&dir.0, "logs").await;
        let how = ParquetOptions { row_group_rows: 50, map_page_rows: 5, ..ParquetOptions::default() };
        put_as(&store, &mut table, "f0", &records_at(0, 500, "prompt", spread), Shape::Otel, true, &how).await;
        put_as(&store, &mut table, "f1", &records_at(500, 50, "prompt", |i| second(((i % 50) * 10 + 20) as i64)), Shape::Otel, true, &how).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scans_memory_bytes: 1, ..always() }, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let room = engine.scan_room.clone().expect("the scans' room");
        let reads = |engine: &Engine| engine.totals()["tables"]["logs"]["scan_reads"].as_u64().unwrap();
        let (holders, before) = (Arc::strong_count(&room), reads(&engine));
        let all = room.all().await;
        let failed = {
            let mut asked = Box::pin(engine.run("select timestamp_ns from logs order by timestamp_ns desc limit 5"));
            let mut turns = 0;
            while room.free_and_waiting().1 < 4 {
                assert!(futures::poll!(asked.as_mut()).is_pending(), "answered with no room to read in");
                tokio::task::yield_now().await;
                turns += 1;
                assert!(turns < 10_000_000, "four row groups' times were to wait for room, and {} do", room.free_and_waiting().1);
            }
            assert_eq!(reads(&engine), before);
            std::fs::remove_file(dir.0.join("logs").join("data").join("f1.parquet")).unwrap();
            drop(all);
            asked.await.map(|answer| answer.stats).unwrap_err()
        };
        let said = format!("{failed:#}");
        assert!(said.contains("f1.parquet"), "{said}");
        // Nothing of the question is left that holds the room or waits for it.
        let mut turns = 0;
        while Arc::strong_count(&room) > holders {
            tokio::time::sleep(Duration::from_millis(1)).await;
            turns += 1;
            assert!(turns < 20_000, "what read the times holds on to the room");
        }
        let after = reads(&engine);
        assert_eq!((room.held(), room.free_and_waiting().1), (0, 0));
        assert!(after - before <= 1, "{} row groups' times were read after one failed", after - before);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(reads(&engine), after);
    }

    /// The first question of a table that had moved on from the version
    /// it was first read at is answered again at the newer one
    /// ([`crate::provider::LogsTable::settle`]), and its times are read
    /// again to plan it there: a table keeps nothing of a plan between two
    /// makings of it, and the rows kept may be other rows. Here they are:
    /// a file of later rows is written after the reader has read the
    /// table, and the look for a later version says there is one. The
    /// answer is the newer version's, and both readings are the
    /// question's: five row groups of the first file for the plan that
    /// was not kept, and one of the second for the plan it was answered
    /// by.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_times_are_read_again_for_a_table_that_has_moved_on() {
        let dir = Scratch::new("moved-on");
        let (at, store, mut table) = made_with_fields(&dir.0, "logs").await;
        let how = ParquetOptions { row_group_rows: 50, map_page_rows: 5, ..ParquetOptions::default() };
        put_as(&store, &mut table, "f0", &records_at(0, 500, "prompt", spread), Shape::Otel, true, &how).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &always(), None).unwrap();
        /// The five latest rows' times as `engine` answers, and what answering took.
        async fn asked(engine: &Engine) -> (Vec<i64>, serde_json::Value) {
            let answer = engine.run("select timestamp_ns from logs order by timestamp_ns desc limit 5").await.unwrap_or_else(|err| panic!("{err:#}"));
            let rows: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
            (times(&rows["rows"].to_string()), answer.stats)
        }
        let (rows, took) = asked(&engine).await;
        assert_eq!((rows, counts(&took)[..2].to_vec(), took.get("answered_again")), ([499, 498, 497, 496, 495].map(second).to_vec(), vec![Some(5), Some(250)], None), "{took}");
        // A hundred rows a thousand seconds later, in two row groups: the footers leave the second of them.
        put_as(&store, &mut table, "f1", &records_at(500, 100, "prompt", |i| second(1_000 + i as i64)), Shape::Otel, true, &how).await;
        let (rows, took) = asked(&engine).await;
        assert_eq!((rows, counts(&took)[..2].to_vec(), took.get("answered_again")), ([499, 498, 497, 496, 495].map(second).to_vec(), vec![Some(5), Some(250)], None), "{took}");
        engine.tables().remove(0).1.look_with(tokio::spawn(async { Ok(true) }));
        let (rows, took) = asked(&engine).await;
        assert_eq!(rows, [1_599, 1_598, 1_597, 1_596, 1_595].map(second), "{took}");
        assert_eq!((counts(&took)[..2].to_vec(), &took["answered_again"]), (vec![Some(6), Some(300)], &serde_json::json!(1)), "{took}");
    }

    /// The rules of ours run after DataFusion's, and in this order. The
    /// streams of the scans under a sort that keeps a few are settled
    /// first ([`crate::soon`]): that rule knows a plan's nodes by their
    /// kind and goes no deeper than one it does not know, so it must come
    /// to a scan before a line stands over it, and tells a scan of rows
    /// found by their times from what is beside its row groups. Then the
    /// line is put over the scans ([`SaidOfTheTimes`]). Then what holds
    /// rows is paced ([`crate::paced`]), which wraps joins, sorts and
    /// aggregates and passes the line by, and each scan is made to name a
    /// file it cannot read ([`crate::named`]). What reads a plan once it is
    /// made knows the line: whether the question keeps a few
    /// ([`crate::lanes`]) and where it is cut for its parts
    /// ([`crate::shared`]).
    #[tokio::test]
    async fn the_line_is_put_over_a_scan_after_the_rule_that_settles_its_streams() {
        let (_dir, at) = logs("order", 50, spread).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), at)], &always(), None).unwrap();
        let state = engine.ctx.state();
        let names: Vec<&str> = state.physical_optimizers().iter().map(|rule| rule.name()).collect();
        let ours = [crate::soon::KeptSoon.name(), SaidOfTheTimes.name(), crate::paced::PacedJoins.name(), crate::named::NamedFiles.name()];
        assert!(names.ends_with(&ours), "{names:?}");
        assert_eq!(ours.map(|name| names.iter().filter(|rule| **rule == name).count()), [1, 1, 1, 1], "{names:?}");
    }

    /// A question let go of while the times are read for it reads no more.
    /// The scans' room is held, so the reading waits; the question is let
    /// go of, as it is when its asker goes or its time is over, and what
    /// read its times is ended with it: when the room is given back
    /// nothing is left to take it, and nothing was read of the table.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_let_go_of_while_its_times_are_read_reads_no_more() {
        let (_dir, at) = logs("let-go", 50, spread).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scans_memory_bytes: 64 << 20, ..always() }, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let room = engine.scan_room.clone().expect("the scans' room");
        let reads = |engine: &Engine| engine.totals()["tables"]["logs"]["scan_reads"].as_u64().unwrap();
        let (holders, waited, before) = (Arc::strong_count(&room), room.waits.load(Relaxed), reads(&engine));
        let all = room.all().await;
        {
            let mut asked = Box::pin(engine.run("select timestamp_ns from logs order by timestamp_ns desc limit 5"));
            let mut turns = 0;
            while room.waits.load(Relaxed) == waited {
                assert!(futures::poll!(asked.as_mut()).is_pending(), "answered with no room to read in");
                tokio::task::yield_now().await;
                turns += 1;
                assert!(turns < 10_000_000, "nothing waited for room");
            }
        }
        // What read the times is ended with the question, while the room is still held: a reading that
        // had not come to wait when the question was let go of comes to it, and is ended there. All
        // the room is one holder of it.
        let mut turns = 0;
        while Arc::strong_count(&room) > holders + 1 {
            tokio::task::yield_now().await;
            turns += 1;
            assert!(turns < 10_000_000, "what read the times holds on to the room");
        }
        drop(all);
        assert_eq!((reads(&engine), room.held(), Arc::strong_count(&room)), (before, 0, holders));
        // And asked again it is answered.
        let answer = engine.run("select timestamp_ns from logs order by timestamp_ns desc limit 5").await.unwrap();
        let reply: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
        assert_eq!(times(&reply["rows"].to_string()), [499, 498, 497, 496, 495].map(second));
    }

    /// The line a plan has for the times read is no step of its own to a
    /// question that is answered in parts ([`crate::shared`]): it hands its
    /// scan's rows on, and the plan is cut at the sort over it, where it is
    /// cut without the line.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_plan_whose_times_were_read_is_cut_for_its_parts_where_it_was() {
        let (_dir, at) = logs("parts", 50, spread).await;
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5";
        for options in [always(), Options { read_times: false, ..Options::default() }] {
            let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &options, None).unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            engine.load_named(sql).await.unwrap();
            let (state, question) = engine.asked(sql, None).await.unwrap().into_parts();
            let plan = state.create_physical_plan(&question).await.unwrap();
            let said = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
            assert_eq!(lines(&said).len(), usize::from(options.read_times), "{said}");
            assert!(crate::shared::cut_of(&question, &plan).unwrap().is_some(), "{said}");
        }
    }

    /// A plan that is asked for and not run reads no row, the times of rows
    /// no more than the rest: it is made with all the scans' room held,
    /// which reading the times waits for, and nothing is read of the table
    /// for it. It is the plan a reader told not to read the times makes,
    /// the row groups the footers leave and their streams (32 for the
    /// hundred that hold the latest rows, five for the five that hold the
    /// earliest), under a line that says which times are read first when
    /// the question is run.
    /// `EXPLAIN` asked as a question is such a plan; `EXPLAIN ANALYZE` runs
    /// the question, and its plan says what was read.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_plan_that_is_not_run_reads_no_times_and_says_which_would_be_read() {
        let (_dir, at) = logs("not-run", 5, |i| second(if i % 5 == 4 { 1_000 } else { i as i64 })).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scans_memory_bytes: 64 << 20, ..always() }, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let room = engine.scan_room.clone().expect("the scans' room");
        let reads = |engine: &Engine| engine.totals()["tables"]["logs"]["scan_reads"].as_u64().unwrap();
        let (waited, before) = (room.waits.load(Relaxed), reads(&engine));
        let reads_none = Options { read_times: false, ..Options::default() };
        for (order, which, side, streams) in [("desc", "end latest", "after", 32), ("asc", "begin earliest", "before", 5)] {
            let sql = format!("select timestamp_ns from logs order by timestamp_ns {order} limit 5");
            // Either plan is made at once: were it to wait for the room, it would wait until the test is over.
            let all = room.all().await;
            let plan = tokio::time::timeout(Duration::from_secs(60), engine.explain(&sql)).await.expect("a plan that is not run waited for room to read in").unwrap();
            let line = format!("TimesReadExec: not read for a plan: when the question is run, the times of its rows in the row_groups=4 that {which} are read first, and the scan reads the rows at or {side} the time they give");
            assert_eq!((lines(&plan), streams_of(&plan)), (vec![line.as_str()], vec![streams]), "{plan}");
            // The question's own EXPLAIN is a question, and its answer the same plan: it is planned
            // with the room held, and asked once it is given, since a question's answer is read for.
            let asked = format!("explain {sql}");
            let planned_as_asked = tokio::time::timeout(Duration::from_secs(60), engine.plan_run(&asked)).await.expect("the plan of an EXPLAIN waited for room to read in").unwrap();
            assert!(planned_as_asked.contains("ExplainExec"), "{planned_as_asked}");
            drop(all);
            let answer = engine.run(&asked).await.unwrap().to_json().unwrap();
            assert!(answer.contains(&line) && !answer.contains("read when planned"), "{answer}");
            assert_eq!((room.waits.load(Relaxed), reads(&engine)), (waited, before), "{sql}");
            // Under the line it is the plan made without the times.
            let without = Engine::with_catalog(&[("logs".to_string(), at.clone())], &reads_none, None).unwrap();
            without.run("select count(*) from logs").await.unwrap();
            let left: Vec<&str> = plan.lines().filter(|line| !line.trim().starts_with("TimesReadExec")).map(str::trim).collect();
            let plain = without.explain(&sql).await.unwrap();
            assert_eq!(left, plain.lines().map(str::trim).collect::<Vec<&str>>(), "{sql}");
        }
        // Run, the question reads its times, and the plan says what was read.
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5";
        let answer = engine.run(&format!("explain analyze {sql}")).await.unwrap().to_json().unwrap();
        assert!(answer.contains("TimesReadExec: read when planned: the times of rows=500 in row_groups=100, rounds=2") && !answer.contains("not read for a plan"), "{answer}");
        assert!(reads(&engine) > before);
    }

    /// The times are read where the scans read, in their room: with the
    /// room held, the plan a question is run by waits for it. And a
    /// question whose time is over while it waits there is told so,
    /// whatever its time was, since the room is not given. What read its
    /// times had come to wait for the room, and ends with the question
    /// while the room is still held: nothing of it is left to take the
    /// room when it is given back, and nothing was read of the table.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_out_of_time_while_its_times_are_read_is_told_so() {
        let (_dir, at) = logs("out-of-time", 50, spread).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scans_memory_bytes: 64 << 20, ..always() }, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let room = engine.scan_room.clone().expect("the scans' room");
        let reads = |engine: &Engine| engine.totals()["tables"]["logs"]["scan_reads"].as_u64().unwrap();
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5";
        let (holders, waited, before) = (Arc::strong_count(&room), room.waits.load(Relaxed), reads(&engine));
        let all = room.all().await;
        {
            let mut planned = Box::pin(engine.plan_run(sql));
            let mut turns = 0;
            while room.waits.load(Relaxed) == waited {
                assert!(futures::poll!(planned.as_mut()).is_pending(), "a plan made with no room to read the times in");
                tokio::task::yield_now().await;
                turns += 1;
                assert!(turns < 10_000_000, "nothing waited for room");
            }
        }
        // What read the times for that plan ended with it, the room still held: all the room is one
        // holder of it.
        let ended = || async {
            let mut turns = 0;
            while Arc::strong_count(&room) > holders + 1 {
                tokio::task::yield_now().await;
                turns += 1;
                assert!(turns < 10_000_000, "what read the times holds on to the room");
            }
        };
        ended().await;
        // A question with time to come to the room and none to be given it: asked with four times the
        // time until what reads its times had come to wait there when its time was over.
        let mut time = Duration::from_millis(20);
        loop {
            let waited = room.waits.load(Relaxed);
            let told = engine.run_within(sql, Within { time: Some(time), ..Within::default() }).await;
            assert!(matches!(told, Err(Unanswered::Time(_))), "{:?}", told.map(|_| ()));
            if room.waits.load(Relaxed) > waited {
                break;
            }
            time *= 4;
            assert!(time < Duration::from_secs(100), "nothing that reads the times came to wait for room");
        }
        // It was told, and what read its times is ended: none of it waits on, while nothing has been
        // given the room.
        ended().await;
        assert_eq!((reads(&engine), Arc::strong_count(&room)), (before, holders + 1));
        drop(all);
        assert_eq!((reads(&engine), room.held(), Arc::strong_count(&room)), (before, 0, holders));
        // And asked again with the room free it is answered.
        let answer = engine.run(sql).await.unwrap();
        let reply: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
        assert_eq!(times(&reply["rows"].to_string()), [499, 498, 497, 496, 495].map(second));
        assert!(reads(&engine) > before);
    }

    /// What planning holds of the times it reads is counted to the
    /// question the plan is made for, as what the steps of its plan hold
    /// is. Before a round is read, what its row groups may hold while they
    /// are: of the first four here fifty rows each, 16 bytes a row, which
    /// is counted while their reads still wait for the room. When the
    /// round is read each row group holds the five rows kept of it, and
    /// the times of those twenty rows are gathered to find the bound among
    /// them, 8 bytes each, counted beside what the round was counted to
    /// hold. After a round the rows held are counted and no more, five
    /// rows here, so that the second round, of one row group, is counted
    /// beside those and not beside the first round's two hundred: the most
    /// that was counted at once is the first round's with its gathered
    /// times. When the rows to read are found none of it is counted: what
    /// is then is what the scan holds to say which rows it is to read, for
    /// as long as the plan is there.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_times_held_while_a_plan_is_made_are_counted_to_its_question() {
        let (_dir, at) = logs("counted", 50, spread).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scans_memory_bytes: 64 << 20, ..always() }, None).unwrap();
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5";
        engine.load_named(sql).await.unwrap();
        let room = engine.scan_room.clone().expect("the scans' room");
        let mine = engine.mine();
        let frame = Engine::of_question(engine.asked(sql, None).await.unwrap(), &mine);
        let counted = || (mine.own().held(), engine.questions_memory());
        assert_eq!((counted(), engine.questions_memory_peak()), ((0, 0), 0));
        let all = room.all().await;
        let planned = tokio::spawn(crate::plan_of(frame, true));
        let mut turns = 0;
        while room.free_and_waiting().1 < 4 {
            assert!(!planned.is_finished(), "a plan made with no room to read the times in");
            tokio::task::yield_now().await;
            turns += 1;
            assert!(turns < 10_000_000, "four row groups' times were to wait for room, and {} do", room.free_and_waiting().1);
        }
        assert_eq!(counted(), (4 * 50 * 16, 4 * 50 * 16));
        // The room goes to the four in line, and after them to this test, which comes behind them.
        let mut next = Box::pin(room.all());
        assert!(futures::poll!(next.as_mut()).is_pending());
        drop(all);
        let all = next.await;
        let mut turns = 0;
        while room.free_and_waiting().1 < 1 {
            assert!(!planned.is_finished(), "a plan made with no room to read the second round's times in");
            tokio::task::yield_now().await;
            turns += 1;
            assert!(turns < 10_000_000, "the row group of the second round was to wait for room");
        }
        assert_eq!(engine.questions_memory_peak(), 4 * 50 * 16 + 4 * 5 * 8);
        drop(all);
        let plan = planned.await.unwrap().unwrap();
        let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        let line = format!("TimesReadExec: read when planned: the times of rows=250 in row_groups=5, rounds=2; the scan reads the rows at or after {} us", said(495));
        assert_eq!(lines(&text), [line.as_str()], "{text}");
        let told = counted();
        assert!(told.0 == told.1 && told.0 > 0 && told.0 <= 5 * 1024, "{told:?} bytes to say five row groups are to be read");
        drop(plan);
        assert_eq!(counted(), (0, 0));
    }

    /// The count of what a reading of the times holds is given back when
    /// its rows are, and not when the planning ends that it reads for. The
    /// table and the question of the test above, on a runtime of one
    /// thread that looks at this test after every step of a task
    /// ([`a_reading_of_the_times_that_fails_fails_the_question_and_ends_the_others`]
    /// has why), so that what is here sees each step.
    ///
    /// The first round is read, and the room is taken again behind it, so
    /// the one row group of the second round waits. Counted then: the five
    /// rows held of the first round, each row group's with its own, and
    /// the room of the row group about to be read; nothing of the times
    /// that were gathered to find the bound. The planning is then ended,
    /// as it is when its question's time is over. The rows it held go with
    /// it, and their count. What reads the times for it was told to end
    /// and no thread has come to it since: it waits for the room still,
    /// and holds the room it took for its rows, which the question is
    /// counted as holding. When a thread has come to it nothing is
    /// counted, and nothing waits.
    #[test]
    fn what_reads_the_times_is_counted_until_it_is_let_go_of() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().event_interval(1).build().unwrap();
        runtime.block_on(planning_that_ends_early());
    }

    async fn planning_that_ends_early() {
        let (_dir, at) = logs("ends-early", 50, spread).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scans_memory_bytes: 64 << 20, ..always() }, None).unwrap();
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5";
        engine.load_named(sql).await.unwrap();
        let room = engine.scan_room.clone().expect("the scans' room");
        let mine = engine.mine();
        let frame = Engine::of_question(engine.asked(sql, None).await.unwrap(), &mine);
        let counted = || (mine.own().held(), engine.questions_memory());
        let all = room.all().await;
        let planned = tokio::spawn(crate::plan_of(frame, true));
        let mut turns = 0;
        while room.free_and_waiting().1 < 4 {
            assert!(!planned.is_finished(), "a plan made with no room to read the times in");
            tokio::task::yield_now().await;
            turns += 1;
            assert!(turns < 10_000_000, "four row groups' times were to wait for room, and {} do", room.free_and_waiting().1);
        }
        assert_eq!(counted(), (4 * 50 * 16, 4 * 50 * 16));
        // The room goes to the four in line, and after them to this test, which came behind them.
        drop(all);
        let all = room.all().await;
        let mut turns = 0;
        while room.free_and_waiting().1 < 1 {
            assert!(!planned.is_finished(), "a plan made with no room to read the second round's times in");
            tokio::task::yield_now().await;
            turns += 1;
            assert!(turns < 10_000_000, "the row group of the second round was to wait for room");
        }
        assert_eq!(counted(), (5 * 16 + 50 * 16, 5 * 16 + 50 * 16));
        planned.abort();
        assert!(planned.await.unwrap_err().is_cancelled());
        assert_eq!((room.free_and_waiting().1, counted()), (1, (50 * 16, 50 * 16)));
        let mut turns = 0;
        while room.free_and_waiting().1 > 0 {
            tokio::task::yield_now().await;
            turns += 1;
            assert!(turns < 10_000_000, "what read the times was not ended");
        }
        assert_eq!(counted(), (0, 0));
        drop(all);
    }

    /// The rule that puts the line over a scan passes by a scan it has put
    /// one over. Run again over a plan it has been run over, it changes
    /// nothing, and the plan says once what was read.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_line_is_said_once_of_a_plan_the_rule_is_run_over_again() {
        let (_dir, at) = logs("said-once", 50, spread).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &always(), None).unwrap();
        let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5";
        engine.load_named(sql).await.unwrap();
        let mine = engine.mine();
        let plan = crate::plan_of(Engine::of_question(engine.asked(sql, None).await.unwrap(), &mine), true).await.unwrap();
        let said = |plan: &Arc<dyn ExecutionPlan>| datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        let once = said(&plan);
        assert_eq!(lines(&once).len(), 1, "{once}");
        let again = SaidOfTheTimes.optimize(plan, &ConfigOptions::default()).unwrap();
        assert_eq!(said(&again), once);
    }

    /// Under a sort by the table's time a row at the bound that a later
    /// round reads is not held: as many rows as the sort keeps were in
    /// hand at the bound or past it when the round was chosen, and of
    /// ties the one in hand does as well as one read after. One service's
    /// rows, a third of each row group. Of the four row groups that end
    /// latest, three hold a row of the service each, at the seconds 1,004,
    /// 1,002 and 1,001, and the fourth, which ends latest of all by a row
    /// of another service, holds two inside one microsecond at the second
    /// 1,000: that microsecond is the bound. The row group that ends next
    /// holds a row of the service half a second past the bound, and one
    /// more inside the bound's microsecond. Read in the second round, its
    /// row past the bound is the fourth the sort has, and the fifth is
    /// still a tie: the first that was in hand, in the row group read
    /// first, and not the one the second round passed by. (Held, that one
    /// would have been given in its place, its row group being the scan's
    /// for the row past the bound, and the scan given a row group fewer.)
    ///
    /// Each row group cut to rows found has the times of those rows beside
    /// it in the plan, in the place of its footer's
    /// ([`crate::provider::Times`]): the row group that ends latest of all
    /// by its footer is, by the row found in it, the one the sort wants
    /// last.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_tie_read_in_a_later_round_is_passed_by_for_the_one_in_hand() {
        let late = second(1_000);
        let (_dir, at) = logs_of("tie-in-hand", 300, 50, |i| match i {
            298 => second(1_004),
            247 => second(1_002),
            199 => second(1_001),
            145 => late + 200,
            148 => late + 100,
            149 => second(1_010),
            97 => late + 500_000_000,
            94 => late + 300,
            _ => second(200 + i as i64),
        })
        .await;
        let sql = "select timestamp, timestamp_ns from logs where service_name = 'svc-1' order by timestamp desc limit 5";
        let kept = [second(1_004), second(1_002), second(1_001), late + 500_000_000, late + 200];
        let (rows, took) = asked_with(&at, "logs", sql, &always()).await;
        assert_eq!((times(&rows), counts(&took)), (kept.to_vec(), [Some(5), Some(83), Some(5), Some(5)]), "{took}");
        let (unread_rows, _) = asked_with(&at, "logs", sql, &Options { read_times: false, ..Options::default() }).await;
        assert_eq!((times(&unread_rows)[..4].to_vec(), times(&unread_rows)[4] / 1_000), (kept[..4].to_vec(), late / 1_000));

        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &always(), None).unwrap();
        engine.load_named(sql).await.unwrap();
        let mine = engine.mine();
        let plan = crate::plan_of(Engine::of_question(engine.asked(sql, None).await.unwrap(), &mine), true).await.unwrap();
        let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        let line = format!("TimesReadExec: read when planned: the times of rows=83 in row_groups=5, rounds=2; the scan reads the rows at or after {} us", late / 1_000);
        assert_eq!(lines(&text), [line.as_str()], "{text}");
        let mut beside: Vec<(i64, i64)> = Vec::new();
        plan.apply(|node| {
            if let Some((config, _)) = node.downcast_ref::<DataSourceExec>().and_then(crate::named::parquet) {
                let times = |file: &datafusion::datasource::listing::PartitionedFile| file.extension::<crate::provider::Times>().map(|times| (times.first, times.last));
                beside.extend(config.file_groups.iter().flat_map(FileGroup::iter).map(|file| times(file).expect("a row group's times beside it")));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        beside.sort_unstable_by(|a, b| b.cmp(a));
        assert_eq!(beside, kept.map(|at| (at / 1_000, at / 1_000)), "{text}");
    }

    /// A long question whose plan is made again for the long questions'
    /// streams ([`crate::lanes`]) has its times read again to make it: a
    /// table keeps nothing of a plan between two makings of it. The
    /// question here is long by what its plan is to read and not by what
    /// the plan's making read, so its first plan is made as any
    /// question's, the ten row groups' times read in two rounds. The
    /// second reading is a long question's, of no more row groups a round
    /// than its scans have streams: four rounds, two row groups at a time
    /// after the first four. Both readings are the question's and are said
    /// whole, twenty row groups and 334 rows, and what its plan was to
    /// read is said once, of the plan it was answered by. Its rows are
    /// those a reader gives that holds no question apart.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_long_question_planned_again_reads_its_times_again_as_a_long_question() {
        use crate::lanes::{Settings, Why};
        /// Why `sql` is a long question to `engine`, where it is one; the plan it is answered by;
        /// the bytes read of the store to make its plans; and what the plan is to read at the most.
        async fn planned_as_asked(engine: &Engine, sql: &str) -> (Option<Why>, String, u64, u64) {
            let question = engine.lanes.question();
            crate::parquet_io::PLANNED_FOR
                .scope(question.share().clone(), async {
                    let mine = engine.mine();
                    let frame = engine.ctx.sql(sql).await.unwrap();
                    let (plan, ..) = engine.planned_for(frame, &question, &mine, None).await.unwrap_or_else(|err| panic!("{err}"));
                    let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
                    (question.long_by(), text, question.bytes_read(), question.planned()[4])
                })
                .await
        }
        /// A reader of the table at `at`, which has read its list of files.
        async fn reader(at: &str, options: &Options) -> Engine {
            let engine = Engine::with_catalog(&[("logs".to_string(), at.to_string())], options, None).unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            engine
        }
        let (_dir, at) = logs("planned-again", 50, spread).await;
        // The five latest rows of a service, beside a scan that reads the long text of every row.
        let sql = "(select timestamp_ns from logs where service_name = 'svc-1' order by timestamp_ns desc limit 5) union all (select timestamp_ns from logs where length(log_attributes['prompt']) > 100000)";
        let [in_two, in_four] = [2, 4].map(|rounds| format!("TimesReadExec: read when planned: the times of rows=167 in row_groups=10, rounds={rounds}; the scan reads the rows at or after {} us", said(488)));
        // To a reader that holds no question apart it is a question like another. Making its plan
        // reads less of the store than the plan is to read.
        let (why, plan, read, most) = planned_as_asked(&reader(&at, &always()).await, sql).await;
        assert_eq!((why, lines(&plan)), (None, vec![in_two.as_str()]), "{plan}");
        assert!(read > 0 && read < most, "{read} bytes were read to make a plan that is to read {most} at the most");
        // A reader to which a question is long from between the two: by its plan, when that is made.
        let apart = Options { lanes: Settings { long_bytes: (read + most) / 2, at_once: 1, partitions: 2, scan_streams: 2, ..Settings::default() }, ..always() };
        let (why, plan, ..) = planned_as_asked(&reader(&at, &apart).await, sql).await;
        assert_eq!((why, lines(&plan)), (Some(Why::Bytes), vec![in_four.as_str()]), "{plan}");
        let mut to_read = Vec::new();
        for (options, long, times_read) in [(always(), false, [10, 167]), (apart, true, [20, 334])] {
            let (rows, took) = asked_with(&at, "logs", sql, &options).await;
            assert_eq!(times(&rows), [499, 496, 493, 490, 488].map(second), "{rows}");
            assert_eq!((&counts(&took)[..2], took["long_by"].as_str()), (&times_read.map(Some)[..], long.then_some("bytes")), "{took}");
            to_read.push(counts(&took)[2..].to_vec());
        }
        assert!(to_read[0] == to_read[1] && to_read[0].iter().all(|said| said.is_some_and(|said| said > 0)), "{to_read:?}");
    }

    /// Wait, a millisecond at a time and half a minute at the most, until
    /// `there` says so; what `what` says is the failure's.
    async fn until(mut there: impl FnMut() -> bool, what: impl Fn() -> String) {
        let began = std::time::Instant::now();
        while !there() {
            assert!(began.elapsed() < Duration::from_secs(30), "{}", what());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// The readings of the times are of the reading of the plan they are
    /// read to make ([`crate::parquet_io::Reading`]). Whoever began a
    /// question's work lets go of that reading the moment it lets go of
    /// the work ([`crate::held::Leave`]), with nothing of the question run
    /// or ended since: the row groups whose times waited for the scans'
    /// room are out of the line at that moment, none is given the room
    /// when it comes back, and nothing is read of the table.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_times_read_for_a_question_whose_work_is_let_go_of_have_no_turn_at_the_scans_room() {
        let (_dir, at) = logs("gone-room", 50, spread).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scans_memory_bytes: 64 << 20, ..always() }, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let room = engine.scan_room.clone().expect("the scans' room");
        let reads = |engine: &Engine| engine.totals()["tables"]["logs"]["scan_reads"].as_u64().unwrap();
        let (holders, before, free) = (Arc::strong_count(&room), reads(&engine), room.free_and_waiting().0);
        let all = room.all().await;
        let leave = Arc::<crate::held::Leave>::default();
        let mut asked = Box::pin(crate::held::leaving(leave.clone(), engine.run("select timestamp_ns from logs order by timestamp_ns desc limit 5")));
        let mut turns = 0;
        while room.free_and_waiting().1 < 4 {
            assert!(futures::poll!(asked.as_mut()).is_pending(), "answered with no room to read in");
            tokio::task::yield_now().await;
            turns += 1;
            assert!(turns < 10_000_000, "four row groups' times were to wait for room, and {} do", room.free_and_waiting().1);
        }
        // The work is let go of, as the threads that take requests let go of it when an asker
        // goes. The question is not run again here, and nothing has ended what reads for it.
        leave.gone();
        assert_eq!(room.free_and_waiting().1, 0);
        // The room comes back while what read the times is there still: none of it is given any.
        drop(all);
        assert_eq!((room.held(), room.free_and_waiting()), (0, (free, 0)));
        // And when it has been ended, it has read nothing.
        drop(asked);
        until(|| Arc::strong_count(&room) == holders, || "what read the times holds on to the room".to_string()).await;
        assert_eq!((reads(&engine), room.held(), room.free_and_waiting()), (before, 0, (free, 0)));
    }

    /// And at a table's pace. Each row group of the times has its room
    /// and its read waits at the pace, which stands; the question's work
    /// is let go of. From that moment none of those reads has a turn at
    /// the pace, with nothing of the question run or ended since, and none
    /// is sent: the store is asked for nothing more, and the room their
    /// row groups held is given back, once.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_times_read_for_a_question_whose_work_is_let_go_of_are_not_sent_at_the_tables_pace() {
        let (_dir, at) = logs("gone-pace", 50, spread).await;
        let options = Options { scans_memory_bytes: 64 << 20, store_bytes_a_second: 64 << 20, store_burst_bytes: 0, ..always() };
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &options, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let room = engine.scan_room.clone().expect("the scans' room");
        let (holders, free) = (Arc::strong_count(&room), room.free_and_waiting().0);
        let all = room.all().await;
        let leave = Arc::<crate::held::Leave>::default();
        let mut asked = Box::pin(crate::held::leaving(leave.clone(), engine.run("select timestamp_ns from logs order by timestamp_ns desc limit 5")));
        let mut turns = 0;
        while room.free_and_waiting().1 < 4 {
            assert!(futures::poll!(asked.as_mut()).is_pending(), "answered with no room to read in");
            tokio::task::yield_now().await;
            turns += 1;
            assert!(turns < 10_000_000, "four row groups' times were to wait for room, and {} do", room.free_and_waiting().1);
        }
        // What making the plan asked of the store itself is asked by now. The pace stands from
        // here, and the four row groups are given their room: the read of each waits at the pace.
        engine.reads.paces_stand(Duration::from_secs(3_600));
        let sent = engine.reads.snapshot();
        drop(all);
        let began = std::time::Instant::now();
        while engine.reads.scans_reads_with_a_turn() < 4 {
            assert!(began.elapsed() < Duration::from_secs(20), "{} reads of the times wait at the pace as reads of the plan's reading, of four row groups that have their room: {} bytes of it", engine.reads.scans_reads_with_a_turn(), room.held());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(room.held() > 0 && room.free_and_waiting().1 == 0, "{} bytes held, {:?} free and waiting", room.held(), room.free_and_waiting());
        // Let go of: the reads that wait have no turn, with nothing of the question run or ended.
        leave.gone();
        assert_eq!(engine.reads.scans_reads_with_a_turn(), 0);
        // What read the times is ended: nothing more was asked of the store, and the room is back.
        drop(asked);
        until(|| Arc::strong_count(&room) == holders, || "what read the times holds on to the room".to_string()).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(engine.reads.snapshot(), sent);
        assert_eq!((room.held(), room.free_and_waiting()), (0, (free, 0)));
    }

    /// A question whose time is over while its plan is made is let go of
    /// by the reader itself, and the plan's making with it: what read the
    /// times for that plan is told to end, and until a thread has ended it
    /// it would stand in the room's line as what a question still waits
    /// for. The reading the plan is of is let go of as the making ends
    /// ([`Engine::made_for`]): the moment the question is told, with
    /// nothing run since, no row group of its waits for room. The runtime
    /// has one thread, which is here, so nothing has been ended yet.
    #[test]
    fn the_times_read_for_a_question_out_of_time_have_no_turn_from_the_moment_it_is_told() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let (_dir, at) = logs("time-room", 50, spread).await;
            let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scans_memory_bytes: 64 << 20, ..always() }, None).unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            let room = engine.scan_room.clone().expect("the scans' room");
            let reads = |engine: &Engine| engine.totals()["tables"]["logs"]["scan_reads"].as_u64().unwrap();
            let sql = "select timestamp_ns from logs order by timestamp_ns desc limit 5";
            let (holders, before, free) = (Arc::strong_count(&room), reads(&engine), room.free_and_waiting().0);
            let all = room.all().await;
            // Asked with four times the time until what reads its times had come to wait for the
            // room when its time was over.
            let mut time = Duration::from_millis(20);
            loop {
                let waited = room.waits.load(Relaxed);
                let told = engine.run_within(sql, Within { time: Some(time), ..Within::default() }).await;
                let waiting = room.free_and_waiting().1;
                assert!(matches!(told, Err(Unanswered::Time(_))), "{:?}", told.map(|_| ()));
                if room.waits.load(Relaxed) > waited {
                    assert_eq!(waiting, 0, "row groups whose times a question out of time was to read wait for room");
                    break;
                }
                time *= 4;
                assert!(time < Duration::from_secs(100), "nothing that reads the times came to wait for room");
            }
            // The room comes back before anything has been ended: none of it is taken.
            drop(all);
            assert_eq!((room.held(), room.free_and_waiting()), (0, (free, 0)));
            until(|| Arc::strong_count(&room) == holders, || "what read the times holds on to the room".to_string()).await;
            assert_eq!((reads(&engine), room.held(), room.free_and_waiting()), (before, 0, (free, 0)));
        });
    }

    /// One reading of the times fails. The failure ends the plan's making
    /// when the making next runs, and the making's end lets go of the
    /// plan's reading: from that moment, with nothing run since, no row
    /// group of the other readings waits for room, whether or not a thread
    /// has come to end them. What one of them held is given back when it
    /// is ended. The room is of one row group at a time, so the others
    /// wait while one reads; the runtime has one thread and looks at the
    /// making after every step of a task.
    #[test]
    fn when_a_reading_of_the_times_fails_the_others_have_no_turn_from_the_end_of_the_plans_making() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().event_interval(1).build().unwrap();
        runtime.block_on(async {
            let dir = Scratch::new("fails-gone");
            let (at, store, mut table) = made_with_fields(&dir.0, "logs").await;
            let how = ParquetOptions { row_group_rows: 50, map_page_rows: 5, ..ParquetOptions::default() };
            put_as(&store, &mut table, "f0", &records_at(0, 500, "prompt", spread), Shape::Otel, true, &how).await;
            put_as(&store, &mut table, "f1", &records_at(500, 50, "prompt", |i| second(((i % 50) * 10 + 20) as i64)), Shape::Otel, true, &how).await;
            let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scans_memory_bytes: 1, ..always() }, None).unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            let room = engine.scan_room.clone().expect("the scans' room");
            let reads = |engine: &Engine| engine.totals()["tables"]["logs"]["scan_reads"].as_u64().unwrap();
            let (holders, before, free) = (Arc::strong_count(&room), reads(&engine), room.free_and_waiting().0);
            let all = room.all().await;
            let question = engine.lanes.question();
            let mine = engine.mine();
            let frame = Engine::of_question(engine.asked("select timestamp_ns from logs order by timestamp_ns desc limit 5", None).await.unwrap(), &mine);
            let mut planned = Box::pin(crate::parquet_io::PLANNED_FOR.scope(question.share().clone(), engine.planned_for(frame, &question, &mine, None)));
            let mut turns = 0;
            while room.free_and_waiting().1 < 4 {
                assert!(futures::poll!(planned.as_mut()).is_pending(), "a plan made with no room to read the times in");
                tokio::task::yield_now().await;
                turns += 1;
                assert!(turns < 10_000_000, "four row groups' times were to wait for room, and {} do", room.free_and_waiting().1);
            }
            let reading = question.share().reading();
            std::fs::remove_file(dir.0.join("logs").join("data").join("f1.parquet")).unwrap();
            drop(all);
            // The making is run until it has ended, which the failure does.
            let failed = loop {
                if let std::task::Poll::Ready(made) = futures::poll!(planned.as_mut()) {
                    break made.map(|_| ()).expect_err("a plan made of times that could not be read");
                }
                tokio::task::yield_now().await;
            };
            let (gone, waiting, read) = (reading.is_gone(), room.free_and_waiting().1, reads(&engine) - before);
            assert!(format!("{failed:#}").contains("f1.parquet"), "{failed:#}");
            // The failure came while others waited: it was the first or the second given the room.
            assert!(read <= 1, "{read} row groups' times were read before one failed");
            assert!(gone && waiting == 0, "the plan's reading gone: {gone}; {waiting} row groups of the readings that were ended wait for room");
            drop(planned);
            until(|| Arc::strong_count(&room) == holders, || format!("what read the times holds on to the room: {} hold it, of {holders}", Arc::strong_count(&room))).await;
            assert_eq!((room.held(), room.free_and_waiting()), (0, (free, 0)));
        });
    }

    fn skip(rows: usize) -> RowSelector {
        RowSelector::skip(rows)
    }

    fn select(rows: usize) -> RowSelector {
        RowSelector::select(rows)
    }

    fn selection(selectors: Vec<RowSelector>) -> RowGroupAccess {
        RowGroupAccess::Selection(RowSelection::from(selectors))
    }

    #[test]
    fn of_a_row_groups_rows_no_more_are_held_than_the_sort_keeps() {
        let read = |most: u64, latest: bool, rows: &[(u64, i64)]| {
            let mut held = Furthest::of(most, latest);
            for &(place, time) in rows {
                held.read(place, time);
            }
            held.done()
        };
        let six = [(0, 5), (1, 9), (2, 7), (3, 9), (4, 1), (5, 7)];
        // The three latest, in the order of their places; of the two at 7 the first read. What was let go is at 7 and before.
        let latest = read(3, true, &six);
        assert_eq!((latest.rows(), latest.let_go()), (&[(1, 9), (2, 7), (3, 9)][..], Some(7)));
        let earliest = read(3, false, &six);
        assert_eq!((earliest.rows(), earliest.let_go()), (&[(0, 5), (2, 7), (4, 1)][..], Some(7)));
        // No more rows than are kept: all are held, and none was let go.
        let all = read(6, true, &six);
        assert_eq!((all.rows(), all.let_go()), (&six[..], None));
        let all = read(100, false, &six);
        assert_eq!((all.rows(), all.let_go()), (&six[..], None));
        // Many rows of one row group: what is held while they are read is cut to the rows kept time and
        // again, and comes to the same. Of twenty thousand rows four hundred are the latest, at one time.
        let many: Vec<(u64, i64)> = (0..20_000).map(|place| (place, (place % 50) as i64)).collect();
        let two = read(2, true, &many);
        assert_eq!((two.rows(), two.let_go()), (&[(49, 49), (99, 49)][..], Some(49)));
        // The room is taken once, for the rows gathered before a cut, and is all that is held however
        // many rows are read; the row group read holds the rows kept, and a row let go after gives its
        // room back. What was let go at each cut is no further than what is let go at the next.
        let mut held = Furthest::of(2, true).with_room_for(20_000);
        assert_eq!(held.held(), 64 * 16);
        let mut gone = None;
        for &(place, time) in &many {
            held.read(place, time);
            assert!(held.rows().len() < 64 && held.held() == 64 * 16, "{} rows held in {} bytes of a sort that keeps two", held.rows().len(), held.held());
            assert!(held.let_go() >= gone, "{:?} was let go after {gone:?}", held.let_go());
            gone = held.let_go();
        }
        let mut two = held.done();
        assert_eq!((two.rows(), two.held()), (&[(49, 49), (99, 49)][..], 2 * 16));
        two.retain(|&(place, _)| place == 99);
        assert_eq!((two.rows(), two.held()), (&[(99, 49)][..], 16));
        // For a row group of fewer rows than are gathered, room for its own; and none before any is asked for.
        assert_eq!([Furthest::of(2, true).with_room_for(10).held(), Furthest::of(100, true).with_room_for(1 << 40).held(), Furthest::of(100, true).held()], [10 * 16, 200 * 16, 0]);
        // The earliest two are rows 0 and 50, and what was let go reaches back to their time.
        let two = read(2, false, &many);
        assert_eq!((two.rows(), two.let_go()), (&[(0, 0), (50, 0)][..], Some(0)));
        // Only what is asked to stay is held on.
        let mut held = read(3, true, &six);
        held.retain(|&(_, time)| time >= 9);
        assert_eq!(held.rows(), [(1, 9), (3, 9)]);
    }

    #[test]
    fn the_time_enough_rows_reach_is_the_last_of_them() {
        let times = || vec![50, 10, 40, 40, 30, 20, 40];
        // The latest three are 50, 40 and 40: a third 40 is not one of them, and is at the bound.
        assert_eq!(reached(&mut times(), 1, true), Some(50));
        assert_eq!(reached(&mut times(), 3, true), Some(40));
        assert_eq!(reached(&mut times(), 4, true), Some(40));
        assert_eq!(reached(&mut times(), 5, true), Some(30));
        assert_eq!(reached(&mut times(), 7, true), Some(10));
        // The earliest.
        assert_eq!(reached(&mut times(), 1, false), Some(10));
        assert_eq!(reached(&mut times(), 4, false), Some(40));
        assert_eq!(reached(&mut times(), 7, false), Some(50));
        // More rows than there are, and none.
        assert_eq!(reached(&mut times(), 8, true), None);
        assert_eq!(reached(&mut times(), 0, true), None);
        assert_eq!(reached(&mut [], 1, false), None);
    }

    #[test]
    fn the_rows_kept_are_named_by_their_place_among_the_rows_read() {
        // A row group read whole: the places are its rows.
        assert_eq!(narrowed(&RowGroupAccess::Scan, 10, &[0, 1, 5, 9]), selection(vec![select(2), skip(3), select(1), skip(3), select(1)]));
        assert_eq!(narrowed(&RowGroupAccess::Scan, 10, &[3]), selection(vec![skip(3), select(1), skip(6)]));
        assert_eq!(narrowed(&RowGroupAccess::Scan, 10, &[]), selection(vec![skip(10)]));
        // Of the rows 2 to 4 and 8 to 11 of fifteen, seven rows: the fourth read is row 8.
        let some = selection(vec![skip(2), select(3), skip(3), select(4), skip(3)]);
        assert_eq!(narrowed(&some, 7, &[0, 3]), selection(vec![skip(2), select(1), skip(5), select(1), skip(6)]));
        assert_eq!(narrowed(&some, 7, &[2, 3, 6]), selection(vec![skip(4), select(1), skip(3), select(1), skip(2), select(1), skip(3)]));
        assert_eq!(narrowed(&some, 7, &[0, 1, 2, 3, 4, 5, 6]), some);
        // What is not read has no rows to name.
        assert_eq!(narrowed(&RowGroupAccess::Skip, 0, &[]), RowGroupAccess::Skip);
    }
}
