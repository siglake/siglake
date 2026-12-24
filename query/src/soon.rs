//! The rows a sort keeps, found without reading every row its filter looks at.
//!
//! A query such as
//!
//! ```text
//! SELECT timestamp, body FROM logs WHERE log_attributes['prompt'] LIKE '%refused%' ORDER BY timestamp DESC LIMIT 20
//! ```
//!
//! is planned by DataFusion as a sort that keeps twenty rows, over a filter
//! that reads each row to choose it, over a scan. The table cannot say
//! which files hold the rows chosen, so [`crate::newest`] has nothing to
//! leave out. The sort can: once it holds twenty rows it tells the scan the
//! time of the last of them, a row group that ends before that time is not
//! read, and nor is anything of an earlier row but its time. Two things
//! kept that from happening before nearly every row group had been read.
//! [`KeptSoon`] is the rule that sees to both, under a sort that keeps a
//! few rows:
//!
//! * A filter gathers the rows it keeps until it has a batch of them or
//!   its input ends, and one that keeps few never has a batch: the sort
//!   held nothing, and had no time to tell, until the scan was over. A
//!   filter under such a sort hands on what it keeps of each batch it is
//!   given, at once.
//! * The scan's row groups were not read in the order of their times, so
//!   the first twenty rows found were not near the twenty kept, and the
//!   time the sort told still left most row groups to read. Where the sort
//!   goes first by the table's time, the scan's row groups are put in that
//!   order, the latest first or the earliest. The scan's streams each take
//!   the next of them when they are free.
//!
//! A third thing undid both where the question bounds the time as well,
//! as the last hour's twenty do. A scan that finds, from a row group's
//! statistics, that every row of it passes what the scan is asked reads
//! the row group without asking its rows anything. What a scan under such
//! a sort is asked is the bound and the sort's word, and when the scan's
//! streams begin their first row groups the sort has said nothing yet:
//! those row groups were then read whole, whatever the sort told before
//! their turn came. So a scan under such a sort is not given a comparison
//! of time that the times of every row group it reads already answer. What
//! is left is the sort's word, asked of each row as it stands when the row
//! is read.
//!
//! None of this changes what a query answers: every row group is still the
//! scan's to read, the sort is handed every row the filter keeps, and a
//! comparison a scan is not given is one that every row it reads passes.

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::ScalarValue;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, DynamicFilterPhysicalExpr, Literal};
use datafusion::physical_expr::utils::{conjunction, split_conjunction};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::ExecutionPlan;

use crate::provider::Times;

/// The rule: under each sort that keeps a few rows, the filters hand on
/// what they keep at once, and a scan of a table whose time the sort goes
/// first by reads its row groups in the order of their times. It runs
/// after DataFusion's own rules, which have by then put the sort's word of
/// what it still wants into the scan.
#[derive(Debug, Default)]
pub struct KeptSoon;

impl PhysicalOptimizerRule for KeptSoon {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_down(|node| {
            let Some((sort, kept)) = node.downcast_ref::<SortExec>().and_then(|sort| Some((sort, sort.fetch()?))) else { return Ok(Transformed::no(node)) };
            let first = sort.expr().first();
            let key = first.expr.downcast_ref::<Column>().map(Column::index);
            // The scans by time under the sort are one question's: their
            // streams are counted together.
            let mut scans = Vec::new();
            scans_by_time(sort.input(), key, false, &mut scans);
            let mut streams = streams_for_a_few(&scans, kept).into_iter();
            let input = soon(sort.input().clone(), key, first.options.descending, &mut streams)?;
            // The two walks come to the same scans: a count left over, or
            // one wanting, is a scan read by streams meant for another.
            walks_agree(streams.next().is_none(), "more scans by time were counted under a sort than were come to");
            if Arc::ptr_eq(&input, sort.input()) {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(replace_children_if_necessary(node, vec![input])?))
        })
        .data()
    }

    fn name(&self) -> &str {
        "rows_kept_soon"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The scans by time under a sort are walked twice, to count their streams
/// together ([`scans_by_time`]) and to give each its count ([`soon`]), and
/// the two are to come to the same scans in the same order. Where they do
/// not, a test fails, and a build that checks itself; a release goes on,
/// and the scan the count did not come to keeps its plan: what is wrong is
/// then how soon an answer comes and not the answer.
fn walks_agree(agree: bool, how_not: &str) {
    if cfg!(any(test, debug_assertions)) {
        assert!(agree, "{how_not}");
    }
}

/// `node`, whose rows a sort that keeps a few is handed, with that seen to
/// in it and under it as far as rows are handed on as they are: through
/// filters, through projections, and through what gathers streams or deals
/// them out. `key` is where among `node`'s columns the sort's first key
/// is, when it is one of them, and `latest` whether the sort keeps the
/// rows that are last by it. `streams` are those of the scans by time
/// under the sort, in the order [`scans_by_time`] found them.
fn soon(node: Arc<dyn ExecutionPlan>, key: Option<usize>, latest: bool, streams: &mut impl Iterator<Item = usize>) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(scan) = node.downcast_ref::<DataSourceExec>() {
        return Ok(settled(scan, key, latest, streams).unwrap_or(node));
    }
    let Some(below) = key_below(&node, key) else { return Ok(node) };
    // A batch of one row is a batch of whatever the filter keeps of what it
    // is given: no row waits for another, and no batch is cut up. A filter
    // that stops at a count of its own is left as it is.
    let node = match node.downcast_ref::<FilterExec>().filter(|filter| filter.batch_size() != 1 && node.fetch().is_none()) {
        Some(filter) => Arc::new(filter.with_batch_size(1)?) as Arc<dyn ExecutionPlan>,
        None => node,
    };
    let under = node.children().into_iter().map(|child| soon(child.clone(), below, latest, streams)).collect::<Result<Vec<_>>>()?;
    replace_children_if_necessary(node, under)
}

/// Where the sort's key is among the columns of what is under `node`, when
/// it is one of them: for a node that hands rows on as they are, which is a
/// filter, a projection, and what gathers streams or deals them out. None
/// for any other node, and nothing under such a node is seen to.
fn key_below(node: &Arc<dyn ExecutionPlan>, key: Option<usize>) -> Option<Option<usize>> {
    if let Some(filter) = node.downcast_ref::<FilterExec>() {
        Some(match filter.projection() {
            Some(kept) => key.and_then(|at| kept.get(at).copied()),
            None => key,
        })
    } else if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
        // The key is followed where it is a column handed on as it is.
        Some(key.and_then(|at| projection.expr().get(at)).and_then(|of| of.expr.downcast_ref::<Column>()).map(Column::index))
    } else if node.is::<CooperativeExec>() || node.is::<CoalescePartitionsExec>() || node.is::<RepartitionExec>() || node.is::<UnionExec>() {
        Some(key)
    } else {
        None
    }
}

/// A scan that [`settled`] reads in the order of its row groups' times: the
/// streams it was planned with, its row groups, how many rows it says it
/// gives at the most, where it says, whether its rows are read for
/// something asked of them that is not their time (a comparison the scan
/// checks, or a filter over it), and whether its rows were found by
/// reading their times when the question was planned, with few row groups
/// beside those for the sort to tell apart ([`found_with_few_beside`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ByTime {
    streams: usize,
    row_groups: usize,
    rows: Option<usize>,
    checked: bool,
    found: bool,
}

/// The scans by time under `node`, in the order [`soon`] comes to them. A
/// question the table answers by more than one scan has them all here: the
/// row groups its time range holds whole, the ones the range ends within,
/// and the ones a file's keys name.
fn scans_by_time(node: &Arc<dyn ExecutionPlan>, key: Option<usize>, filtered: bool, found: &mut Vec<ByTime>) {
    if let Some(scan) = node.downcast_ref::<DataSourceExec>() {
        if let Some((config, source)) = scan.downcast_to_file_source::<ParquetSource>() {
            if read_by_time(source, key, config) {
                let rows = config.statistics().num_rows.get_value().copied();
                let row_groups = config.file_groups.iter().map(FileGroup::len).sum();
                found.push(ByTime { streams: config.file_groups.len(), row_groups, rows, checked: filtered || asks_of_rows(source), found: crate::bound::times_read(scan).is_some_and(|read| found_with_few_beside(&read)) });
            }
        }
        return;
    }
    if let Some(below) = key_below(node, key) {
        let filtered = filtered || node.is::<FilterExec>();
        for child in node.children() {
            scans_by_time(child, below, filtered, found);
        }
    }
}

/// Whether a scan of rows found by reading their times, of which `read`
/// says what was read, keeps the streams it was planned with
/// ([`streams_for_a_few`]). Each row group found so holds a row at the time
/// the sort keeps from or past it, and has a stream: none is begun that
/// holds no such row. Under a sort by the time to the nanosecond, or by
/// another column after the time, the scan is given row groups beside
/// those, whose rows at that time the table's column does not tell apart:
/// the ones that reach it and go no further, unread, and the ones read of
/// whose rows at that time some were not held, whole
/// ([`crate::bound::TimesRead`]). Those are read under the sort's own word,
/// which passes by the ones it has no more use for when they are begun a
/// few at a time, and by none of those begun together. So where they are
/// more than the few streams, a thousand row groups of rows inside one
/// microsecond it may be, the scan is held to the few as one left to the
/// footers is, its row groups in the order of their times.
fn found_with_few_beside(read: &crate::bound::TimesRead) -> bool {
    read.unread_at_bound.saturating_add(read.whole_at_bound) <= FEW_STREAMS as u64
}

/// Whether a scan checks its rows: it is given something to ask of them
/// that each row is read for. Two things it is given are not that. The
/// sort's own word of what it still wants, whatever its keys. And a
/// bound of the question's range, the table's time before a time or
/// after it ([`of_a_time`]): the table has left out what the times of
/// files, row groups and pages put outside it, and the rows are asked
/// only where the range ends within a row group. Anything else asked of
/// a time is taken for a check: that it be a certain time, the hour of
/// its day, what is left of it by a thousand. For the last two no index
/// answers, and every row is read as for a comparison of the text.
///
/// A known limit, not measured: where row groups lie over one another in
/// time a bound can end within many of them, and its form does not tell
/// how many. A range that no row is in, between two times that each of a
/// hundred row groups spans, is read for in every one of them by the
/// few, at the cost of a search for what is not there. That was so
/// before a scan's checks were looked at, and is so only where row groups
/// overlap widely.
fn asks_of_rows(source: &ParquetSource) -> bool {
    let Some(asked) = source.filter() else { return false };
    split_conjunction(&asked).into_iter().any(|part| !part.is::<DynamicFilterPhysicalExpr>() && of_a_time(part).is_none())
}

/// Whether a scan with `config` is read in the order of its row groups'
/// times: the column `key` of what it gives is the table's time, and a
/// table's scan is given each row group with its times beside it. The
/// column is asked after first, so that a sort by anything else looks at
/// no row group.
fn read_by_time(source: &ParquetSource, key: Option<usize>, config: &FileScanConfig) -> bool {
    by_time(source, key).is_some() && config.file_groups.iter().flat_map(FileGroup::iter).any(|file| file.extension::<Times>().is_some())
}

/// `scan` as a sort that keeps a few rows wants it, when it is a scan of a
/// table's row groups: without the comparisons of time that the times of
/// its row groups answer, and, where the column `key` of what it gives is
/// the table's time, read as the table has it, with its row groups in the
/// order of their times, by the next of `streams`.
fn settled(scan: &DataSourceExec, key: Option<usize>, latest: bool, streams: &mut impl Iterator<Item = usize>) -> Option<Arc<dyn ExecutionPlan>> {
    let (config, source) = scan.downcast_to_file_source::<ParquetSource>()?;
    let asked = unanswered(source, config.file_schema(), || config.file_groups.iter().flat_map(FileGroup::iter));
    let by_time = read_by_time(source, key, config);
    if asked.is_none() && !by_time {
        return None;
    }
    // What the scan is told is copied once, its row groups with it, and
    // they are put in their order out of that copy.
    let mut copy = config.clone();
    let files: Vec<PartitionedFile> = if by_time { std::mem::take(&mut copy.file_groups).into_iter().flat_map(FileGroup::into_inner).collect() } else { Vec::new() };
    let mut told = FileScanConfigBuilder::from(copy);
    if let Some(asked) = asked {
        told = told.with_source(Arc::new(source.with_predicate(asked)));
    }
    if by_time {
        let counted = streams.next();
        walks_agree(counted.is_some(), "a scan by time was come to under a sort that was not counted");
        let streams = counted.unwrap_or(config.file_groups.len()).max(1);
        told = told.with_file_groups(runs(in_order(files, latest), streams));
    }
    Some(Arc::new(scan.clone().with_data_source(Arc::new(told.build()))))
}

/// Whether the column `key` of what the scan gives is the table's time,
/// read as the table has it.
fn by_time(source: &ParquetSource, key: Option<usize>) -> Option<()> {
    let given = source.projection()?.iter().nth(key?)?;
    given.expr.downcast_ref::<Column>().filter(|column| crate::newest::is_a_time(column.name())).map(|_| ())
}

/// What the scan asks of its rows, less the comparisons of time that the
/// times of every row group in `files` answer. None where there is no such
/// comparison, and where nothing else is asked.
fn unanswered<'a, I: Iterator<Item = &'a PartitionedFile>>(source: &ParquetSource, schema: &Schema, files: impl Fn() -> I) -> Option<Arc<dyn PhysicalExpr>> {
    let asked = source.filter()?;
    let parts = split_conjunction(&asked);
    let all = parts.len();
    let left: Vec<Arc<dyn PhysicalExpr>> = parts.into_iter().filter(|part| !answered(part, schema, files())).cloned().collect();
    (left.len() < all && !left.is_empty()).then(|| conjunction(left))
}

/// Whether every row of every row group in `files` passes `comparison`,
/// as their times alone tell: a comparison of the table's time or of
/// `timestamp_ns` with a time, which the first and the last time of each
/// row group pass. A row's `timestamp_ns` is within a unit of its time in
/// the table's time column, on either side of it, and the comparison is
/// answered only if it holds wherever in that unit the row is. Of a column
/// that may be without a value nothing is answered: a row without one
/// passes no comparison.
fn answered<'a>(comparison: &Arc<dyn PhysicalExpr>, schema: &Schema, files: impl IntoIterator<Item = &'a PartitionedFile>) -> bool {
    let Some((column, op, asked)) = of_a_time(comparison) else { return false };
    if schema.field_with_name(column).map_or(true, |field| field.is_nullable()) {
        return false;
    }
    let finer = column == "timestamp_ns";
    let mut files = files.into_iter().peekable();
    files.peek().is_some()
        && files.all(|file| {
            let Some(times) = file.extension::<Times>() else { return false };
            let Some(unit) = times.unit_ns.map(i128::from) else { return false };
            let within = if finer { unit - 1 } else { 0 };
            let (first, last) = (i128::from(times.first) * unit - within, i128::from(times.last) * unit + within);
            match op {
                Operator::GtEq => first >= asked,
                Operator::Gt => first > asked,
                Operator::LtEq => last <= asked,
                Operator::Lt => last < asked,
                _ => false,
            }
        })
}

/// `comparison` as a comparison of the table's time, or of `timestamp_ns`,
/// with a time, before or after it and with or without the time itself:
/// the column, which way, and the time in nanoseconds. That is the form a
/// bound of a question's range has, and the one the times of row groups
/// can answer ([`answered`]). None for anything else, and for anything
/// else that is asked of a time.
fn of_a_time(comparison: &Arc<dyn PhysicalExpr>) -> Option<(&str, Operator, i128)> {
    let binary = comparison.downcast_ref::<BinaryExpr>()?;
    let (column, op, value) = match (binary.left().downcast_ref::<Column>(), binary.right().downcast_ref::<Literal>(), binary.left().downcast_ref::<Literal>(), binary.right().downcast_ref::<Column>()) {
        (Some(column), Some(value), _, _) => (column, Some(*binary.op()), value),
        (_, _, Some(value), Some(column)) => (column, binary.op().swap(), value),
        _ => return None,
    };
    let op = op.filter(|op| matches!(op, Operator::GtEq | Operator::Gt | Operator::LtEq | Operator::Lt))?;
    if !crate::newest::is_a_time(column.name()) {
        return None;
    }
    // The time asked of in nanoseconds: `timestamp_ns` is the finer column.
    let finer = column.name() == "timestamp_ns";
    let asked = match value.value() {
        ScalarValue::Int64(Some(at)) if finer => i128::from(*at),
        ScalarValue::TimestampSecond(Some(at), _) if !finer => i128::from(*at) * 1_000_000_000,
        ScalarValue::TimestampMillisecond(Some(at), _) if !finer => i128::from(*at) * 1_000_000,
        ScalarValue::TimestampMicrosecond(Some(at), _) if !finer => i128::from(*at) * 1_000,
        ScalarValue::TimestampNanosecond(Some(at), _) if !finer => i128::from(*at),
        _ => return None,
    };
    Some((column.name(), op, asked))
}

/// How many streams read each of `scans`, the scans by the table's time
/// under one sort that keeps `kept` rows.
///
/// Every stream begins a row group before the sort has said anything, and
/// what is begun is read as it was chosen. A row group begun for nothing
/// is bytes and requests the answer waits behind, and one that has to be
/// read and waits for a stream is a round of reads more. Which of the two
/// a row group is, the plan does not know. The table has by then left out
/// what the times of files, of row groups and of pages rule out; of what
/// is left, the hundred latest rows that hold a common word lie in the
/// first few row groups, and those of a rare word in nearly every one.
///
/// What was measured of rows the table chose by its indexes, a later
/// asking with nothing of the data kept, by 128 streams (a stream for each
/// row group, up to 128) and by 32, of the reader before this rule told of
/// each count:
///
/// * On sixteen processors, 41 row groups, 35 of which reach as late as
///   the hundredth row, a rare word in a billion rows: 217 ms by a stream
///   each, 253 ms by 32 streams, 321 ms by 16.
/// * On sixteen processors, of three tables of ten billion rows. Of a
///   common word, 525 ms by 128 streams and 379 by 32
///   (57 row groups, 272 MiB read and 143), 866 and 393 (150 row groups,
///   682 MiB and 138). Of a rare one, 501 ms and 448 (71 row groups, 243
///   MiB and 167); asked again, of the reader before the rule and of the
///   one with it, the same question took 0.44 to 0.49 s and 0.40 to 0.41
///   (239 to 243 MiB, and 140 to 149), which are the figures the
///   changelog gives. Of one service's rows, 12,000 in 208 row groups,
///   the same within what two askings differ by: 0.32 to 0.34 s, and 0.28
///   to 0.34 (55 MiB and 17).
/// * Held to eight processors, 16 streams, 32 and a stream each came in
///   the same order as on sixteen.
/// * On 32 processors, the same three tables by 32 streams, 64, 128 and
///   256. Of a common word, 315 to 321 ms, 483 to 512, 797 to 813 and 921
///   to 1,124 (151 and 193 row groups). Of a rare one, 386 to 532 ms by 32
///   and 437 to 508 by the others, 32 the fastest on two tables and the
///   slowest on the third (67 to 74 row groups). Of one service's rows,
///   293 to 307 ms by 32 and 259 to 277 by 256, which read 55 MiB for 17:
///   the one question a stream each answered sooner. And of a billion
///   rows and of fewer, 13 to 41 row groups, no count differed from
///   another by more than two askings do.
/// * On 64 processors, the same three tables by 32 streams, 64 and 128.
///   Of a common word, 369 to 375 ms, 517 to 557 and 823 to 891 (140 to
///   156 MiB, 315 to 342 and 719 to 723). Of a rare one, 434 to 537 ms,
///   433 to 481 and 447 to 476.
/// * A sort that keeps a hundred thousand rows, on sixteen processors. Of
///   a common word in ten billion rows: 1.31 s by 128 streams and 0.62 by
///   32. Of a rare word that 50,565 rows hold, in 117 row groups: 410 ms
///   by 128 streams and 506 by 32. Of one that 100,139 rows hold, in 255
///   row groups: 846 ms and 1,020.
///
/// What a stream waits for there is the store, and a machine of more
/// processors or of fewer wants the same streams: so the scans of rows the
/// table chose have [`FEW_STREAMS`] between them, whatever the reader's
/// threads.
///
/// A scan that checks its rows is left the streams it was planned with,
/// and takes no part in the few: one given something to ask of each row
/// that the table's indexes did not answer, and one under a filter. The
/// time before a time or after it is no such thing: it is a bound of
/// the question's range, which the times of files, row groups and pages
/// have answered but where the range ends within a row group. Anything
/// else asked of the time is one, the hour of its day or what is left of
/// it by a thousand, as is anything asked of another column
/// ([`asks_of_rows`]). Where an index's answer is not exact, the rows it
/// names are checked: a phrase where the index holds no positions, and a
/// short word, make every scan of the question one of this kind, and an
/// attribute a file's keys name the scan of those files. The few are not
/// for those, and nothing measured of a word the index answers holds for
/// them.
///
/// Whether the rows that pass lie in a scan's first row groups or in none
/// of them is not known before they are read, and the two want opposite
/// counts. By 32 streams, 64 and 128, of the reader before this
/// rule, the same on sixteen processors as on 64:
///
/// * Rows found early: the hundred latest of a common word with a
///   comparison of the text beside it, in 1,908 row groups of a billion
///   rows, 0.29 to 0.30 s, 0.44 to 0.47 and 0.77 to 0.85 (180 MiB read,
///   369 and 750); in 19,692 row groups of ten billion, 0.85 to 1.08 s,
///   1.05 to 1.09 and 1.39 to 1.63. A hundred thousand of them, of a
///   billion rows: 1.9 s, 3.4 and 5.6.
/// * Rows that are not there: a comparison of the text that no row
///   passes, so that every row group is read. Of a billion rows, 7.7 GiB
///   in 1,983 row groups: 9.4 to 10.1 s, 6.6 and 6.5 to 6.6. Of ten
///   billion, 76.6 GiB: 105 to 113 s, 65 and 64, which is the 1,200 MiB a
///   second the reader holds itself to, and 32 streams do not reach it.
///   The same of the service's name, a column of few bytes that is one
///   small request a row group: of a billion rows 3.8 to 3.9 s, 1.1 to
///   1.2 and 0.6 to 0.9; of ten billion, on sixteen processors, 63 s, 31
///   and 15.
/// * Spans with long text, of a word no call holds, 109 GiB in 1,899 row
///   groups: 94 s by each count on 64 processors, and 102 s by 32 and 101
///   by 128 on sixteen.
///
/// The few would save such a question half a second where its rows are
/// found early, and near four seconds of a hundred thousand rows. Where
/// its rows are not there they would cost a search of logs three seconds
/// to 48, on sixteen processors as on 64, and 64 streams in their place
/// would still cost the service's name of ten billion rows 16 s; the
/// logs' row groups are 4 MiB each of the text. The spans' are 59 MiB
/// each, 32 streams of them reach the reader's pace, and their search
/// cost the same by every count. A search for what is rare or not there
/// is an ordinary one, so it is read as it was before there was this
/// rule.
///
/// Of the other scans, two kinds of sort keep the streams they were
/// planned with, which is the plan they had before there was this rule:
///
/// * One whose scans have no more than half as many row groups again as
///   the few. Between 41 row groups and 57 nothing was measured: half as
///   many again is a count between the two and no more than that.
/// * One that keeps as many rows as its scans are given to read, or more:
///   it keeps every row, so no row group is begun for nothing. That is
///   the sort of 50,565 rows above. What a scan is given is what the
///   table chose for it, before the scan asks a row its time: every row
///   of a row group a range ends within is counted. (A scan that checks
///   its rows keeps its plan whatever the sort keeps.) One that keeps all
///   but a few of the rows is not told from one that keeps a few of
///   them, and is held to the few streams, as the sort of 100,139 rows
///   was; how many rows a sort keeps does not say which it is, since the
///   hundred thousand latest of a common word are still in the first row
///   groups.
///
/// The few are for a sort and not for each of its scans: a question that
/// bounds the time inside a file is answered by two scans, of the row
/// groups its range holds whole and of those it ends within, and one that
/// asks for an attribute a file's keys name by a third, which checks the
/// rows those keys name and so keeps its plan. Each scan has one stream
/// and the rest are dealt by their row groups, the stream left over to
/// the scan furthest from a whole one. A scan planned with no more than
/// its share keeps its plan, and what it leaves of the share is dealt
/// among the others in the same way, so that the few are all had where
/// the scans were planned with more, and scans planned with no more than
/// the few between them all keep their plan. As many scans as the few,
/// and more, have a stream each: a sort over a union of that many selects
/// is how they come about.
fn streams_for_a_few(scans: &[ByTime], kept: usize) -> Vec<usize> {
    let planned: Vec<usize> = scans.iter().map(|scan| scan.streams.max(1)).collect();
    // The scans the few are for: those whose rows are not read to be checked, and were not found by
    // reading their times with few row groups beside those ([`found_with_few_beside`]): each row
    // group found so holds a row at or past the time the sort keeps from.
    let mut cut: Vec<usize> = (0..scans.len()).filter(|&scan| !scans[scan].checked && !scans[scan].found).collect();
    let row_groups: usize = cut.iter().map(|&scan| scans[scan].row_groups).sum();
    let rows: Option<usize> = scans.iter().map(|scan| scan.rows).sum();
    if row_groups <= FEW_STREAMS + FEW_STREAMS / 2 || rows.is_some_and(|rows| rows <= kept) {
        return planned;
    }
    let mut dealt = planned.clone();
    if cut.len() >= FEW_STREAMS {
        for scan in cut {
            dealt[scan] = 1;
        }
        return dealt;
    }
    // The streams there still are for the scans still to be dealt to.
    let mut left = FEW_STREAMS;
    loop {
        // A stream each, and the rest by their row groups.
        let rest = left - cut.len();
        let among = cut.iter().map(|&scan| scans[scan].row_groups).sum::<usize>().max(1);
        let shares: Vec<(usize, usize)> = cut.iter().map(|&scan| (rest * scans[scan].row_groups / among, rest * scans[scan].row_groups % among)).collect();
        let mut share: Vec<usize> = shares.iter().map(|&(whole, _)| 1 + whole).collect();
        let over = rest - shares.iter().map(|&(whole, _)| whole).sum::<usize>();
        let mut furthest: Vec<usize> = (0..cut.len()).collect();
        furthest.sort_by_key(|&at| std::cmp::Reverse(shares[at].1));
        for at in furthest.into_iter().take(over) {
            share[at] += 1;
        }
        // A scan planned with no more than its share keeps its plan, and
        // what it leaves of the share is dealt among the others.
        let (kept_whole, still): (Vec<(usize, usize)>, Vec<(usize, usize)>) = cut.iter().copied().zip(share).partition(|&(scan, share)| planned[scan] <= share);
        if kept_whole.is_empty() {
            for (scan, share) in still {
                dealt[scan] = share;
            }
            return dealt;
        }
        left -= kept_whole.iter().map(|&(scan, _)| planned[scan]).sum::<usize>();
        cut = still.into_iter().map(|(scan, _)| scan).collect();
    }
}

/// The streams of the scans under a sort that keeps a few rows, all of
/// them together that do not check their rows. See [`streams_for_a_few`].
const FEW_STREAMS: usize = 32;

/// `files`, each a row group, in the order a sort wants them that keeps the
/// rows with the latest times, or the earliest: the row group that reaches
/// furthest that way first. One whose times are not known may hold any row,
/// and is before them all.
fn in_order(mut files: Vec<PartitionedFile>, latest: bool) -> Vec<PartitionedFile> {
    files.sort_by_cached_key(|file| match file.extension::<Times>() {
        None => (false, 0i128),
        Some(times) if latest => (true, -i128::from(times.last)),
        Some(times) => (true, i128::from(times.first)),
    });
    files
}

/// `files` as `groups` runs of them, one after another and as even as they
/// go. A scan's streams take their files from the first run on, whichever
/// stream is free the next file, so the files are read in their order by
/// as many streams as there are; and streams that each kept to a run of
/// their own would begin with the first file all the same.
fn runs(files: Vec<PartitionedFile>, groups: usize) -> Vec<FileGroup> {
    let groups = groups.max(1);
    let (each, more) = (files.len() / groups, files.len() % groups);
    let mut files = files.into_iter();
    (0..groups).map(|run| FileGroup::new(files.by_ref().take(each + usize::from(run < more)).collect())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, RecordBatch};
    use arrow::compute::SortOptions;
    use arrow::datatypes::{DataType, Field, TimeUnit};
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::prelude::SessionContext;
    use siglake::batch::Shape;
    use siglake::iceberg::TableOptions;
    use siglake::index::Attributes;
    use siglake::parquet_out::ParquetOptions;

    use crate::short::tests::{asked_with, made, made_as, noise, put_as, put_with, records, records_at};
    use crate::Options;

    /// A directory of a test's own, empty when the test begins and removed
    /// when it is over, however it ends.
    struct Scratch(std::path::PathBuf);

    impl Scratch {
        fn new(name: &str) -> Scratch {
            let dir = std::env::temp_dir().join(format!("siglake-soon-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            Scratch(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Three batches of the numbers 0 to 9 under `n`, as a plan that hands
    /// them on one by one.
    async fn tens() -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from((0..10).collect::<Vec<i64>>()))]).unwrap();
        SessionContext::new().read_batches(vec![batch.clone(), batch.clone(), batch]).unwrap().create_physical_plan().await.unwrap()
    }

    /// A filter over `input` that keeps the rows whose `n` is under `most`.
    fn under(most: i64, input: Arc<dyn ExecutionPlan>) -> FilterExec {
        let keeps = BinaryExpr::new(Arc::new(Column::new("n", 0)), Operator::Lt, Arc::new(Literal::new(ScalarValue::Int64(Some(most)))));
        FilterExec::try_new(Arc::new(keeps), input).unwrap()
    }

    /// How many rows each batch has that `plan` hands on.
    async fn handed_on(plan: Arc<dyn ExecutionPlan>) -> Vec<usize> {
        datafusion::physical_plan::collect(plan, Arc::new(TaskContext::default())).await.unwrap().iter().map(RecordBatch::num_rows).collect()
    }

    /// What the rule counts on of a filter: left to itself it hands on the
    /// rows it kept when its input is over, and with a batch of one row it
    /// hands on what it keeps of each batch as it comes, whole.
    #[tokio::test]
    async fn a_filter_told_so_hands_on_what_it_keeps_of_each_batch_at_once() {
        assert_eq!(handed_on(Arc::new(under(3, tens().await))).await, [9]);
        assert_eq!(handed_on(Arc::new(under(3, tens().await).with_batch_size(1).unwrap())).await, [3, 3, 3]);
        // Of batches it keeps every row of, and all but one.
        assert_eq!(handed_on(Arc::new(under(10, tens().await).with_batch_size(1).unwrap())).await, [10, 10, 10]);
        assert_eq!(handed_on(Arc::new(under(9, tens().await).with_batch_size(1).unwrap())).await, [9, 9, 9]);
    }

    /// The batch of the filter at the top of `plan`, or under its sort.
    fn batch_of(plan: &Arc<dyn ExecutionPlan>) -> usize {
        let filter = match plan.downcast_ref::<SortExec>() {
            Some(sort) => sort.input(),
            None => plan,
        };
        filter.downcast_ref::<FilterExec>().expect("a filter").batch_size()
    }

    #[tokio::test]
    async fn only_a_filter_under_a_sort_that_keeps_a_few_rows_is_told() {
        let by = || LexOrdering::new(vec![PhysicalSortExpr::new(Arc::new(Column::new("n", 0)), SortOptions { descending: true, nulls_first: false })]).unwrap();
        let rule = |plan: Arc<dyn ExecutionPlan>| KeptSoon.optimize(plan, &ConfigOptions::default()).unwrap();
        let filter: Arc<dyn ExecutionPlan> = Arc::new(under(3, tens().await));
        let usual = batch_of(&filter);
        assert!(usual > 1);
        let keeps_few: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(by(), filter.clone()).with_fetch(Some(2)));
        let told = rule(keeps_few);
        assert_eq!(batch_of(&told), 1);
        // And it answers as before.
        assert_eq!(handed_on(told).await, [2]);
        // A sort that keeps every row waits for them all whatever is done, and a filter under no sort is
        // someone else's to hand on from.
        assert_eq!(batch_of(&rule(Arc::new(SortExec::new(by(), filter.clone())))), usual);
        assert_eq!(batch_of(&rule(filter)), usual);
    }

    /// A row group as a scan is given it, with its times or without.
    fn row_group(name: &str, times: Option<(i64, i64)>) -> PartitionedFile {
        let file = PartitionedFile::new(name.to_string(), 1);
        match times {
            Some((first, last)) => file.with_extension(Times { first, last, unit_ns: Some(1_000) }),
            None => file,
        }
    }

    #[test]
    fn row_groups_are_put_in_the_order_of_their_times() {
        // As a table gives them: the newest file first, and each file's
        // row groups from its earliest, each beginning before the one
        // before it ends.
        let given = || vec![row_group("b0", Some((50, 60))), row_group("b1", Some((58, 70))), row_group("b2", Some((69, 80))), row_group("unsaid", None), row_group("a0", Some((0, 20))), row_group("a1", Some((15, 40))), row_group("a2", Some((35, 52)))];
        let names = |groups: Vec<FileGroup>| groups.iter().map(|group| group.iter().map(|file| file.object_meta.location.to_string()).collect::<Vec<_>>().join(" ")).collect::<Vec<String>>();
        assert_eq!(names(runs(in_order(given(), true), 3)), ["unsaid b2 b1", "b0 a2", "a1 a0"]);
        assert_eq!(names(runs(in_order(given(), false), 3)), ["unsaid a0 a1", "a2 b0", "b1 b2"]);
        // As many streams as row groups, and more.
        assert_eq!(names(runs(in_order(given(), true), 7)), ["unsaid", "b2", "b1", "b0", "a2", "a1", "a0"]);
        assert_eq!(names(runs(in_order(given(), true), 8)), ["unsaid", "b2", "b1", "b0", "a2", "a1", "a0", ""]);
        assert_eq!(names(runs(in_order(given(), true), 1)), ["unsaid b2 b1 b0 a2 a1 a0"]);
    }

    /// A file of twelve row groups, each a stretch of time after the one
    /// before, read by three streams. Nearly half its rows have the
    /// letters asked for in their long text, which only reading it tells.
    /// The five latest of them are in the last row group and the five
    /// earliest in the first: the three row groups the streams begin with
    /// are read, and of the rest no long text.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_latest_rows_a_filter_chooses_are_found_without_reading_every_row_group() {
        const ROWS: usize = 6_000;
        let dir = Scratch::new("latest");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 3, ..Options::default() };
        let chosen = |row: &usize| noise(*row, 2_400).contains("abc");
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let holds = "log_attributes['prompt'] like '%abc%'";

        let (rows, every) = asked_with(&at, "logs", &format!("select count(*) as n from logs where {holds}"), &options).await;
        let every = every["bytes"].as_u64().unwrap();
        assert_eq!(rows, format!(r#"[{{"n":{}}}]"#, (0..ROWS).filter(chosen).count()));
        assert!(every > 5_000_000, "{every} bytes read for every row");

        let latest: Vec<i64> = (0..ROWS).rev().filter(chosen).take(5).map(time).collect();
        let earliest: Vec<i64> = (0..ROWS).filter(chosen).take(5).map(time).collect();
        assert!(latest[4] > time(ROWS - 500) && earliest[4] < time(500));
        for (order, wanted) in [("desc", latest), ("asc", earliest)] {
            // By the time alone, and by the time and then something worked out of the row.
            for keys in [format!("timestamp_ns {order}"), format!("timestamp_ns {order}, upper(body)")] {
                let sql = format!("select timestamp_ns from logs where {holds} order by {keys} limit 5");
                let (rows, took) = asked_with(&at, "logs", &sql, &options).await;
                let rows: Vec<i64> = serde_json::from_str::<serde_json::Value>(&rows).unwrap().as_array().unwrap().iter().map(|row| row["timestamp_ns"].as_i64().unwrap()).collect();
                assert_eq!(rows, wanted, "{sql}");
                let bytes = took["bytes"].as_u64().unwrap();
                assert!(bytes * 2 < every, "{sql}: {bytes} bytes read, {every} for every row");
            }
        }
    }

    /// A scan as the rule counts it, that says how many rows it gives.
    fn scan(streams: usize, row_groups: usize, rows: usize) -> ByTime {
        ByTime { streams, row_groups, rows: Some(rows), checked: false, found: false }
    }

    #[test]
    fn the_scans_under_a_sort_that_keeps_a_few_rows_have_32_streams_between_them() {
        // One scan of many row groups, of many more rows than the sort keeps.
        assert_eq!(streams_for_a_few(&[scan(128, 1_000, 1_000_000)], 100), [32]);
        assert_eq!(streams_for_a_few(&[scan(400, 400, 1_000_000)], 100_000), [32]);
        // Half as many row groups again keep the streams of the plan, and one more do not.
        assert_eq!(streams_for_a_few(&[scan(41, 41, 18_780)], 100), [41]);
        assert_eq!(streams_for_a_few(&[scan(48, 48, 1_000_000)], 100), [48]);
        assert_eq!(streams_for_a_few(&[scan(49, 49, 1_000_000)], 100), [32]);
        assert_eq!(streams_for_a_few(&[scan(128, 48, 1_000_000)], 100), [128]);
        // A scan planned with fewer streams keeps them, and one is the least.
        assert_eq!(streams_for_a_few(&[scan(3, 1_000, 1_000_000)], 100), [3]);
        assert_eq!(streams_for_a_few(&[scan(0, 1_000, 1_000_000)], 100), [1]);
        assert_eq!(streams_for_a_few(&[scan(0, 16, 1_000)], 100), [1]);
        assert_eq!(streams_for_a_few(&[], 100), Vec::<usize>::new());
        // A sort that keeps as many rows as there are keeps the plan's streams, and one row fewer does not.
        assert_eq!(streams_for_a_few(&[scan(117, 117, 50_565)], 100_000), [117]);
        assert_eq!(streams_for_a_few(&[scan(117, 117, 50_565)], 50_565), [117]);
        assert_eq!(streams_for_a_few(&[scan(117, 117, 50_565)], 50_564), [32]);
        // A scan of rows found by reading their times keeps the plan's streams, with a row more than is
        // kept or many, and the few are for the scans beside it.
        let found = |streams, row_groups, rows| ByTime { found: true, ..scan(streams, row_groups, rows) };
        assert_eq!(streams_for_a_few(&[found(100, 100, 103)], 100), [100]);
        assert_eq!(streams_for_a_few(&[found(128, 300, 5_000)], 100), [128]);
        assert_eq!(streams_for_a_few(&[found(100, 100, 103), scan(128, 200, 1_000_000)], 100), [100, 32]);
        assert_eq!(streams_for_a_few(&[scan(128, 204, 1_000_000), found(60, 60, 100), scan(128, 135, 1_000_000)], 100), [19, 60, 13]);
        assert_eq!(streams_for_a_few(&[found(100, 100, 103), scan(40, 40, 1_000_000)], 100), [100, 40]);
        // It is one such only with no more row groups beside those found than the few streams: given 32 unread
        // or whole it keeps its plan, and given 33 it is held to the few as any scan.
        let read = |unread_at_bound, whole_at_bound| crate::bound::TimesRead { row_groups: 4, rows: 8, rounds: 1, bound: 7, unit_ns: 1_000, latest: true, unread_at_bound, whole_at_bound };
        assert_eq!([(0, 0), (32, 0), (0, 32), (20, 12), (33, 0), (0, 33), (20, 13), (996, 0)].map(|(unread, whole)| found_with_few_beside(&read(unread, whole))), [true, true, true, true, false, false, false, false]);
        // A scan that does not say its rows may give any number of them.
        assert_eq!(streams_for_a_few(&[ByTime { streams: 117, row_groups: 117, rows: None, checked: false, found: false }], usize::MAX), [32]);
        assert_eq!(streams_for_a_few(&[scan(100, 100, 10), ByTime { streams: 100, row_groups: 100, rows: None, checked: false, found: false }], 1_000), [16, 16]);

        // Two scans of one sort, and three: 32 between them, by their row groups.
        assert_eq!(streams_for_a_few(&[scan(79, 79, 3_950), scan(2, 2, 100)], 5), [30, 2]);
        assert_eq!(streams_for_a_few(&[scan(128, 204, 1_000_000), scan(128, 135, 1_000_000)], 100), [19, 13]);
        assert_eq!(streams_for_a_few(&[scan(128, 1_000, 1_000_000), scan(1, 1, 50), scan(1, 1, 50)], 100), [30, 1, 1]);
        assert_eq!(streams_for_a_few(&[scan(100, 100, 100_000), scan(100, 100, 100_000), scan(100, 100, 100_000)], 100), [11, 11, 10]);
        // No scan has more than it was planned with, and what it leaves of its share the others have.
        assert_eq!(streams_for_a_few(&[scan(5, 500, 1_000_000), scan(128, 500, 1_000_000)], 100), [5, 27]);
        assert_eq!(streams_for_a_few(&[scan(2, 300, 1_000_000), scan(128, 300, 1_000_000), scan(128, 100, 1_000_000)], 100), [2, 22, 8]);
        assert_eq!(streams_for_a_few(&[scan(128, 300, 1_000_000), scan(3, 300, 1_000_000), scan(4, 100, 1_000_000)], 100), [25, 3, 4]);
        // Scans planned with no more than 32 between them keep their plan, and with one more they do not.
        assert_eq!(streams_for_a_few(&[scan(5, 5, 1_000_000), scan(20, 500, 1_000_000)], 100), [5, 20]);
        assert_eq!(streams_for_a_few(&[scan(12, 500, 1_000_000), scan(20, 500, 1_000_000)], 100), [12, 20]);
        assert_eq!(streams_for_a_few(&[scan(13, 500, 1_000_000), scan(20, 500, 1_000_000)], 100), [13, 19]);
        // As many scans as 32 and more have a stream each; fewer have one each and the rest by their row groups.
        assert_eq!(streams_for_a_few(&[scan(4, 10, 1_000_000); 33], 100), [1; 33]);
        assert_eq!(streams_for_a_few(&[scan(4, 10, 1_000_000); 32], 100), [1; 32]);
        assert_eq!(streams_for_a_few(&[scan(4, 10, 1_000_000); 31], 100).iter().sum::<usize>(), 32);
        assert_eq!(streams_for_a_few(&[scan(1, 1, 1_000_000); 49], 100), [1; 49]);
        assert_eq!(streams_for_a_few(&[scan(2, 1, 1_000_000); 40], 100), [2; 40]);
        // A scan whose rows are read to be checked keeps its plan, whatever its row groups and whatever
        // the sort keeps short of every row; and the scans beside it have the 32 between them.
        let checked = |streams, row_groups| ByTime { checked: true, ..scan(streams, row_groups, 1_000_000) };
        assert_eq!(streams_for_a_few(&[checked(128, 1_000)], 100), [128]);
        assert_eq!(streams_for_a_few(&[checked(128, 1_000)], 999_999), [128]);
        assert_eq!(streams_for_a_few(&[checked(128, 1_000), checked(100, 100)], 100), [128, 100]);
        assert_eq!(streams_for_a_few(&[scan(128, 1_000, 1_000_000), checked(128, 3_000)], 100), [32, 128]);
        assert_eq!(streams_for_a_few(&[scan(79, 79, 3_950), scan(2, 2, 100), checked(60, 60)], 5), [30, 2, 60]);
        assert_eq!(streams_for_a_few(&[checked(60, 60), scan(128, 204, 1_000_000), checked(1, 1), scan(128, 135, 1_000_000)], 100), [60, 19, 1, 13]);
        assert_eq!(streams_for_a_few(&[scan(48, 48, 1_000_000), checked(128, 1_000)], 100), [48, 128]);
        assert_eq!(streams_for_a_few(&[scan(49, 49, 1_000_000), checked(128, 1_000)], 100), [32, 128]);
        // Their row groups are counted together: 30 and 30 are more than half as many again as 32,
        // 24 and 24 are not; and so are their rows.
        assert_eq!(streams_for_a_few(&[scan(30, 30, 1_000_000), scan(30, 30, 1_000_000)], 100), [16, 16]);
        assert_eq!(streams_for_a_few(&[scan(24, 24, 1_000_000), scan(24, 24, 1_000_000)], 100), [24, 24]);
        assert_eq!(streams_for_a_few(&[scan(60, 60, 600), scan(40, 40, 400)], 1_000), [60, 40]);
        assert_eq!(streams_for_a_few(&[scan(60, 60, 600), scan(40, 40, 401)], 1_000), [19, 13]);
        // Whatever is dealt, it is 32 where the scans were planned with more between them, and no scan
        // has more than its plan or less than one.
        for (first, second, third) in [(1, 1, 98), (1, 50, 50), (33, 33, 34), (7, 500, 2_000), (90, 5, 5)] {
            for plans in [[128, 128, 128], [1, 128, 128], [3, 40, 2], [128, 2, 9], [11, 11, 11]] {
                let scans = [scan(plans[0], first, 1_000_000), scan(plans[1], second, 1_000_000), scan(plans[2], third, 1_000_000)];
                let dealt = streams_for_a_few(&scans, 100);
                assert_eq!(dealt.iter().sum::<usize>(), 32, "{first}, {second} and {third} row groups planned with {plans:?}: {dealt:?}");
                assert!(dealt.iter().zip(plans).all(|(&streams, planned)| (1..=planned).contains(&streams)), "{plans:?}: {dealt:?}");
            }
        }
    }

    /// How many streams each scan of `plan` has, as the plan says it.
    fn streams_of(plan: &str) -> Vec<usize> {
        let said = plan.lines().filter(|line| line.contains("DataSourceExec")).map(|line| line.split_once("file_groups={").expect("a scan's file groups").1);
        said.map(|groups| groups.split_once(" group").expect("how many groups").0.parse().expect("a count of groups")).collect()
    }

    /// The plan `sql` is run by, by a reader of the table at `at` with
    /// `options`.
    async fn planned(at: &str, sql: &str, options: &Options) -> String {
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), at.to_string())], options, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        engine.plan_run(sql).await.unwrap()
    }

    /// A file of 256 row groups, and a scan told to read it by as many
    /// streams, by a reader that leaves every row group to the sort (the
    /// table leaves none out). Every stream begins a row group before the
    /// sort has said anything: with a stream a row group the whole file was
    /// read for the five latest rows, which the last row group holds. The
    /// plan has 32 streams, and under half the file is read. It has 32
    /// whatever threads the reader has. And a scan that checks each row it
    /// reads has the streams it was told of.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_latest_rows_are_not_looked_for_by_a_stream_for_every_row_group() {
        const ROW_GROUPS: usize = 256;
        const ROWS: usize = 50 * ROW_GROUPS;
        let dir = Scratch::new("streams");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: ROW_GROUPS, target_partitions: 16, newest_first: false, ..Options::default() };
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let holds = "log_attributes['prompt'] like '%abc%'";

        // The long text of every row.
        let (_, every) = asked_with(&at, "logs", &format!("select count(*) as n from logs where {holds}"), &options).await;
        let every = every["bytes"].as_u64().unwrap();
        let sql = "select timestamp_ns, log_attributes['prompt'] as prompt from logs order by timestamp_ns desc limit 5";
        let (found, took) = asked_with(&at, "logs", sql, &options).await;
        assert_eq!(column(&found, "timestamp_ns"), (ROWS - 5..ROWS).rev().map(time).collect::<Vec<i64>>());
        let bytes = took["bytes"].as_u64().unwrap();
        assert!(bytes * 2 < every, "{bytes} bytes read by {ROW_GROUPS} streams told of, {every} for every row");
        for threads in [1, 8, 16, 40, 64] {
            let plan = planned(&at, sql, &Options { target_partitions: threads, ..options.clone() }).await;
            assert_eq!(streams_of(&plan), [32], "{threads} threads: {plan}");
        }
        // A scan that checks the letters of each row it reads: the streams it was told of, whatever the threads.
        for threads in [1, 16, 64] {
            let sql = format!("select timestamp_ns from logs where {holds} order by timestamp_ns desc limit 5");
            let plan = planned(&at, &sql, &Options { target_partitions: threads, ..options.clone() }).await;
            assert_eq!(streams_of(&plan), [ROW_GROUPS], "{threads} threads: {plan}");
        }
        // Under a sort that keeps every row, and under none, the streams the scan was told of.
        for sql in ["select timestamp_ns from logs order by timestamp_ns desc", "select timestamp_ns from logs"] {
            let plan = planned(&at, sql, &options).await;
            assert_eq!(streams_of(&plan), [ROW_GROUPS], "{sql}: {plan}");
        }
    }

    /// The streams of a scan, as its plan says them, by its row groups, by
    /// a reader that leaves every row group to the sort. Under a sort that
    /// keeps the five latest rows or the five earliest: a stream for each
    /// of 48 row groups, and 32 for 49. And the five rows are the same by
    /// either count of streams.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_for_a_few_rows_has_a_stream_for_each_of_few_more_row_groups() {
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        for (row_groups, streams) in [(48, 48), (49, 32)] {
            let rows = 50 * row_groups;
            let dir = Scratch::new(&format!("few-more-{row_groups}"));
            let (at, store, mut table) = made(&dir.0, "logs").await;
            put_as(&store, &mut table, "f0", &records(0, rows, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
            let options = Options { scan_partitions: 128, target_partitions: 16, newest_first: false, ..Options::default() };
            for order in ["desc", "asc"] {
                let sql = format!("select timestamp_ns from logs order by timestamp_ns {order} limit 5");
                let plan = planned(&at, &sql, &options).await;
                assert_eq!(streams_of(&plan), [streams], "{row_groups} row groups, {order}: {plan}");
                let wanted: Vec<i64> = if order == "desc" { (rows - 5..rows).rev().map(time).collect() } else { (0..5).map(time).collect() };
                let (found, _) = asked_with(&at, "logs", &sql, &options).await;
                assert_eq!(column(&found, "timestamp_ns"), wanted, "{sql}");
            }
            // Told of fewer streams than 32, a scan has those under any sort.
            let options = Options { scan_partitions: 5, newest_first: false, ..Options::default() };
            for sql in ["select timestamp_ns from logs order by timestamp_ns desc limit 5", "select timestamp_ns from logs"] {
                let plan = planned(&at, sql, &options).await;
                assert_eq!(streams_of(&plan), [5], "{sql}: {plan}");
            }
        }
    }

    /// A file of a hundred row groups, of fifty rows each, by a reader told
    /// of 128 streams that leaves every row group to the sort.
    ///
    /// A question that bounds the time inside row groups is answered by
    /// two scans, of the 79 row groups its range holds whole and of the
    /// two it ends within: they have 32 streams between them, 30 and 2,
    /// where a stream for each row group was 79 and 2. The answer is the
    /// same rows.
    ///
    /// A sort that keeps as many rows as the scan is given to read, all
    /// 5,000 of them, reads every row group whatever it is told: it has
    /// the streams it was planned with, and one that keeps a row fewer has
    /// 32.
    ///
    /// And a scan that checks each row it reads keeps its plan, whatever
    /// the sort keeps: how many of the rows it is given pass, and where
    /// they lie, is not known before they are read.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_scans_of_one_sort_share_the_few_streams_and_a_sort_that_keeps_every_row_has_its_own() {
        const ROWS: usize = 5_000;
        let dir = Scratch::new("shared");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, newest_first: false, ..Options::default() };
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;

        // From within the eleventh row group to within the ninety-first.
        let within = format!("timestamp_ns >= {} and timestamp_ns < {}", time(525) + 500, time(4_525) + 500);
        for order in ["desc", "asc"] {
            let sql = format!("select timestamp_ns from logs where {within} order by timestamp_ns {order} limit 5");
            let plan = planned(&at, &sql, &options).await;
            assert_eq!(streams_of(&plan), [30, 2], "{order}: {plan}");
            let wanted: Vec<i64> = if order == "desc" { (4_521..4_526).rev().map(time).collect() } else { (526..531).map(time).collect() };
            let (found, _) = asked_with(&at, "logs", &sql, &options).await;
            assert_eq!(column(&found, "timestamp_ns"), wanted, "{sql}");
        }
        // The same bounds asked of the table's time as a question has them: times written out, and
        // BETWEEN, which takes in its last time. Each reaches the scan as the time before a time or after
        // it, and the scans are the same two.
        for said in ["timestamp >= '2023-11-14T22:22:05.5Z' and timestamp < '2023-11-14T23:28:45.5Z'", "timestamp between '2023-11-14T22:22:05.5Z' and '2023-11-14T23:28:45.5Z'"] {
            let sql = format!("select timestamp_ns from logs where {said} order by timestamp_ns desc limit 5");
            let plan = planned(&at, &sql, &options).await;
            assert_eq!(streams_of(&plan), [30, 2], "{said}: {plan}");
            let (found, _) = asked_with(&at, "logs", &sql, &options).await;
            assert_eq!(column(&found, "timestamp_ns"), (4_521..4_526).rev().map(time).collect::<Vec<i64>>(), "{sql}");
        }
        // And a time worked out from the clock's, which is one time by when the table is asked. Whatever
        // the clock says, every row is more than an hour before it, the rows being of 2023: from within
        // the eleventh row group to the last, 89 row groups whole and the one the range begins within.
        let sql = "select timestamp_ns from logs where timestamp >= '2023-11-14T22:22:05.5Z' and timestamp < now() - interval '1 hour' order by timestamp_ns desc limit 5";
        let plan = planned(&at, sql, &options).await;
        assert_eq!(streams_of(&plan), [31, 1], "{plan}");
        let (found, _) = asked_with(&at, "logs", sql, &options).await;
        assert_eq!(column(&found, "timestamp_ns"), (ROWS - 5..ROWS).rev().map(time).collect::<Vec<i64>>(), "{sql}");
        // Under no sort that keeps a few rows, the streams of each scan as it was planned.
        let plan = planned(&at, &format!("select timestamp_ns from logs where {within}"), &options).await;
        assert_eq!(streams_of(&plan), [79, 2], "{plan}");

        for (kept, streams) in [(ROWS + 1, 100), (ROWS, 100), (ROWS - 1, 32), (100, 32)] {
            let plan = planned(&at, &format!("select timestamp_ns from logs order by timestamp_ns desc limit {kept}"), &options).await;
            assert_eq!(streams_of(&plan), [streams], "a sort that keeps {kept} rows of {ROWS}: {plan}");
        }

        // Nearly half the rows have the letters in their long text, which only reading it tells.
        let holds = "log_attributes['prompt'] like '%abc%'";
        for kept in [5, 2_000, ROWS - 1, ROWS] {
            let plan = planned(&at, &format!("select timestamp_ns from logs where {holds} order by timestamp_ns desc limit {kept}"), &options).await;
            assert_eq!(streams_of(&plan), [100], "a sort that keeps {kept} of the rows a check passes: {plan}");
        }
        let plan = planned(&at, &format!("select timestamp_ns from logs where {holds} and {within} order by timestamp_ns desc limit 5"), &options).await;
        assert_eq!(streams_of(&plan), [79, 2], "{plan}");
    }

    /// Rows the table chose by its indexes, or every row, are not read to
    /// be checked: their scan has 32 streams whatever the reader's
    /// threads, and one that reads each row to check it has the streams it
    /// was planned with, whether what it checks is of the text or of the
    /// time: only that the time be before a time or after it is no check. The
    /// sort's own word of what it still wants is none either, though with
    /// a second key it names another column than the time. A hundred row
    /// groups that each span the same fifty seconds, so that none ends
    /// before the five latest rows of another and the table leaves none
    /// out; the reader does not read their times to find the rows, but
    /// where it says.
    #[tokio::test(flavor = "multi_thread")]
    async fn rows_the_table_chose_are_read_by_32_streams_whatever_the_threads() {
        let dir = Scratch::new("unchecked");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        let rows = records_at(0, 5_000, "prompt", |row| 1_700_000_000_000_000_000 + (row % 50) as i64 * 1_000_000_000);
        put_as(&store, &mut table, "f0", &rows, Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        for threads in [1, 16, 40, 64] {
            let options = Options { scan_partitions: 128, target_partitions: threads, read_times: false, ..Options::default() };
            for sql in ["select timestamp_ns from logs order by timestamp_ns desc limit 5", "select timestamp_ns from logs where word_terms(body, 'answered') order by timestamp_ns desc limit 5"] {
                let plan = planned(&at, sql, &options).await;
                assert_eq!(streams_of(&plan), [32], "{threads} threads, {sql}: {plan}");
            }
            // And with a filter over the scan that reads each row, the streams it was planned with.
            let plan = planned(&at, "select timestamp_ns from logs where length(body) > 0 order by timestamp_ns desc limit 5", &options).await;
            assert_eq!(streams_of(&plan), [100], "{threads} threads: {plan}");
        }
        // The reader as it is started reads the times of a scan left so many row groups when the
        // question is planned: of four row groups, and then of the 96 that go past what those give.
        // A hundred rows are at the time the fifth latest has, one in each row group. Under a sort by
        // `timestamp_ns` they are the scan's to tell apart, the table's time counting microseconds:
        // it is given all hundred, a stream for each. Under a sort by the table's time they are ties,
        // and it is given five of them, each in a row group of its own.
        let reads = Options { scan_partitions: 128, target_partitions: 16, ..Options::default() };
        let plan = planned(&at, "select timestamp_ns from logs order by timestamp_ns desc limit 5", &reads).await;
        assert_eq!(streams_of(&plan), [100], "{plan}");
        assert!(plan.contains("TimesReadExec: read when planned: the times of rows=5000 in row_groups=100, rounds=2; the scan reads the rows at or after 1700000049000000 us"), "{plan}");
        let plan = planned(&at, "select timestamp from logs order by timestamp desc limit 5", &reads).await;
        assert_eq!(streams_of(&plan), [5], "{plan}");
        assert!(plan.contains("TimesReadExec: read when planned: the times of rows=5000 in row_groups=100, rounds=2; the scan reads the rows at or after 1700000049000000 us"), "{plan}");
        let (found, _) = asked_with(&at, "logs", "select timestamp_ns from logs order by timestamp desc limit 5", &reads).await;
        assert_eq!(column(&found, "timestamp_ns"), [1_700_000_000_000_000_000 + 49 * 1_000_000_000i64; 5]);
        let options = Options { scan_partitions: 128, target_partitions: 16, read_times: false, ..Options::default() };
        // What is asked of the time, and is not that it be before a time or after it, is read for in every row: what
        // is left of it by a thousand, and the hour of its day.
        for check in ["timestamp_ns % 1000 = 0", "extract(hour from timestamp) < 24"] {
            let plan = planned(&at, &format!("select timestamp_ns from logs where {check} order by timestamp_ns desc limit 5"), &options).await;
            assert_eq!(streams_of(&plan), [100], "{check}: {plan}");
        }
        // The sort's word names the text as well where the sort has a second key, and is no check.
        let plan = planned(&at, "select timestamp_ns from logs order by timestamp_ns desc, upper(body) limit 5", &options).await;
        assert_eq!(streams_of(&plan), [32], "{plan}");
    }

    /// A sort under an OFFSET keeps the rows passed over as well as the
    /// rows asked for, and that is the count the rule goes by: three rows
    /// passed over of 5,000, the sort keeps every row where all but three
    /// are asked for. The answer is the rows it was.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sort_under_an_offset_keeps_the_rows_passed_over_as_well() {
        const ROWS: usize = 5_000;
        let dir = Scratch::new("offset");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, newest_first: false, ..Options::default() };
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        for (limit, streams) in [(5, 32), (ROWS - 4, 32), (ROWS - 3, 100)] {
            let sql = format!("select timestamp_ns from logs order by timestamp_ns desc limit {limit} offset 3");
            let plan = planned(&at, &sql, &options).await;
            assert_eq!(streams_of(&plan), [streams], "{sql}: {plan}");
        }
        let (found, _) = asked_with(&at, "logs", "select timestamp_ns from logs order by timestamp_ns desc limit 5 offset 3", &options).await;
        assert_eq!(column(&found, "timestamp_ns"), (ROWS - 8..ROWS - 3).rev().map(time).collect::<Vec<i64>>());
    }

    /// A sort over a join is handed rows the join made, and nothing under
    /// a join is seen to: the scans of its two sides have the streams they
    /// were planned with, and the answer is the rows it was.
    #[tokio::test(flavor = "multi_thread")]
    async fn nothing_under_a_join_is_seen_to() {
        const ROWS: usize = 5_000;
        let dir = Scratch::new("joined");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, newest_first: false, ..Options::default() };
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let joined = "select a.timestamp_ns from logs a join logs b on a.timestamp_ns = b.timestamp_ns";
        let unsorted = streams_of(&planned(&at, joined, &options).await);
        assert_eq!(unsorted, [100, 100]);
        let sql = format!("{joined} order by a.timestamp_ns desc limit 5");
        let plan = planned(&at, &sql, &options).await;
        assert_eq!(streams_of(&plan), unsorted, "{plan}");
        let (found, _) = asked_with(&at, "logs", &sql, &options).await;
        assert_eq!(column(&found, "timestamp_ns"), (ROWS - 5..ROWS).rev().map(time).collect::<Vec<i64>>());
    }

    /// The times of an answer's rows under `name`, in their order.
    fn column(rows: &str, name: &str) -> Vec<i64> {
        serde_json::from_str::<serde_json::Value>(rows).unwrap().as_array().unwrap().iter().map(|row| row[name].as_i64().unwrap()).collect()
    }

    /// A sort over a union of selects has the scan of each under it, by a
    /// reader that leaves every row group to the sort. Each here is of two
    /// row groups and planned with two streams. Up to 24 of
    /// them are of 48 row groups and keep their plan; 25 share the 32
    /// streams, a stream each and the seven over to the first seven; and
    /// 32 of them and 33 have a stream each, where 33 kept two each.
    #[tokio::test(flavor = "multi_thread")]
    async fn as_many_scans_under_one_sort_as_there_are_streams_have_one_each() {
        let dir = Scratch::new("many-scans");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, newest_first: false, ..Options::default() };
        let united = |selects: usize| format!("select timestamp_ns from ({}) order by timestamp_ns desc limit 5", vec!["select timestamp_ns from logs"; selects].join(" union all "));
        let seven_over: Vec<usize> = [vec![2; 7], vec![1; 18]].concat();
        for (selects, streams) in [(24, vec![2; 24]), (25, seven_over), (32, vec![1; 32]), (33, vec![1; 33])] {
            let plan = planned(&at, &united(selects), &options).await;
            assert_eq!(streams_of(&plan), streams, "{selects} selects: {plan}");
        }
        // Under no sort that keeps a few rows, each as it was planned.
        let plan = planned(&at, &vec!["select timestamp_ns from logs"; 33].join(" union all "), &options).await;
        assert_eq!(streams_of(&plan), vec![2; 33], "{plan}");
        // And the rows are the same: the latest row, from each of five selects.
        let (rows, _) = asked_with(&at, "logs", &united(33), &options).await;
        assert_eq!(column(&rows, "timestamp_ns"), [1_700_000_000_000_000_000 + 99 * 1_000_000_000i64; 5]);
    }

    /// A question the table answers by three scans: the model's rows
    /// since a time inside one row group and before a time inside another,
    /// of a file whose index lists them, are the 79 row groups the range
    /// holds whole and the two it ends within; and a second file, where
    /// too few rows hold the model for it to be listed, is read by the rows
    /// its keys name. Those rows are read to be checked, and their scan
    /// keeps the one stream it was planned with; the other two have the 32
    /// between them, 30 and two, where they were planned with 79 and two.
    /// And the rows are the same.
    #[tokio::test(flavor = "multi_thread")]
    async fn three_scans_of_one_sort_share_the_few_streams() {
        const ROWS: usize = 5_000;
        let dir = Scratch::new("three-scans");
        let (at, store, mut table) = made_as(&dir.0, "logs", TableOptions { fields: true, attributes: Attributes::All, ..TableOptions::default() }).await;
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes,keys,attributes";
        let how = ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() };
        put_with(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &how, set).await;
        // Thirty rows of the same times as thirty of the first file's: ten hold the model.
        put_with(&store, &mut table, "f1", &records(600, 30, "prompt"), Shape::Otel, true, &how, set).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, newest_first: false, ..Options::default() };
        let chosen = |row: &usize| row % 3 == 1;
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let (from, to) = (time(525) + 500, time(4_525) + 500);
        let asked = format!("select timestamp_ns from logs where log_attributes['model'] = 'm1' and timestamp_ns >= {from} and timestamp_ns < {to}");
        let plan = planned(&at, &asked, &options).await;
        assert_eq!(streams_of(&plan), [79, 2, 1], "{plan}");
        for order in ["desc", "asc"] {
            let sql = format!("{asked} order by timestamp_ns {order} limit 5");
            let plan = planned(&at, &sql, &options).await;
            assert_eq!(streams_of(&plan), [30, 2, 1], "{order}: {plan}");
            let mut wanted: Vec<i64> = (526..4_526).chain(600..630).filter(chosen).map(time).collect();
            wanted.sort();
            if order == "desc" {
                wanted.reverse();
            }
            wanted.truncate(5);
            let (rows, _) = asked_with(&at, "logs", &sql, &options).await;
            assert_eq!(column(&rows, "timestamp_ns"), wanted, "{sql}");
        }
    }

    /// Three selects under one sort, the second of which gives another
    /// column where the others give the table's time: its scan is not one
    /// the sort reads by time, and it keeps the 60 streams it was planned
    /// with, between two that have the 32 between them. Each is come to
    /// with its own count.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_that_is_not_by_time_is_passed_over_between_two_that_are() {
        const ROWS: usize = 3_000;
        let dir = Scratch::new("between");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, newest_first: false, ..Options::default() };
        let by = |column: &str| format!("select {column} as at from logs");
        let united = format!("{} union all {} union all {}", by("timestamp_ns"), by("observed_timestamp_ns"), by("timestamp_ns"));
        let plan = planned(&at, &format!("select at from ({united}) order by at desc limit 5"), &options).await;
        assert_eq!(streams_of(&plan), [16, 60, 16], "{plan}");
        let plan = planned(&at, &united, &options).await;
        assert_eq!(streams_of(&plan), [60, 60, 60], "{plan}");
        // The latest rows, from the two selects that give their times.
        let latest: Vec<i64> = (0..ROWS).rev().take(3).map(|row| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000).collect();
        let (rows, _) = asked_with(&at, "logs", &format!("select at from ({united}) order by at desc limit 5"), &options).await;
        assert_eq!(column(&rows, "at"), [latest[0], latest[0], latest[1], latest[1], latest[2]]);
    }

    /// A comparison of time is answered by the times of row groups that lie
    /// wholly on its side, and by no others; and what a scan asks is then
    /// left without it.
    #[test]
    fn a_comparison_the_times_of_every_row_group_answer_is_not_asked() {
        let schema = Schema::new(vec![
            Field::new("timestamp", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("timestamp_ns", DataType::Int64, false),
            Field::new("observed_timestamp_ns", DataType::Int64, true),
        ]);
        let of = |name: &str, op: Operator, value: ScalarValue| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(Arc::new(Column::new(name, schema.index_of(name).unwrap())), op, Arc::new(Literal::new(value))))
        };
        let ns = |at: i64| ScalarValue::Int64(Some(at));
        // Microseconds 2,000 to 3,999: nanoseconds 2,000,000 to 3,999,999, or 999 to either side of those.
        let files = vec![row_group("a", Some((2_000, 2_999))), row_group("b", Some((3_000, 3_999)))];
        for (op, value, said) in [
            (Operator::GtEq, 1_999_001, true),
            (Operator::GtEq, 1_999_002, false),
            (Operator::Gt, 1_999_000, true),
            (Operator::Gt, 1_999_001, false),
            (Operator::Lt, 4_000_000, true),
            (Operator::Lt, 3_999_999, false),
            (Operator::LtEq, 3_999_999, true),
            (Operator::LtEq, 3_999_998, false),
            (Operator::Eq, 3_000_000, false),
        ] {
            assert_eq!(answered(&of("timestamp_ns", op, ns(value)), &schema, &files), said, "{op} {value}");
        }
        // The time the other way about, and the table's own time, which is to the unit.
        let about: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(Arc::new(Literal::new(ns(4_000_000))), Operator::Gt, Arc::new(Column::new("timestamp_ns", 1))));
        assert!(answered(&about, &schema, &files));
        assert!(answered(&of("timestamp", Operator::GtEq, ScalarValue::TimestampMicrosecond(Some(2_000), None)), &schema, &files));
        assert!(!answered(&of("timestamp", Operator::GtEq, ScalarValue::TimestampMicrosecond(Some(2_001), None)), &schema, &files));
        assert!(!answered(&of("timestamp", Operator::GtEq, ns(2_000)), &schema, &files));
        // Not of a column that may be without a value, of row groups whose times are not known, or of none.
        assert!(!answered(&of("observed_timestamp_ns", Operator::GtEq, ns(0)), &schema, &files));
        assert!(!answered(&of("timestamp_ns", Operator::GtEq, ns(0)), &schema, &[row_group("a", Some((2_000, 2_999))), row_group("c", None)]));
        assert!(!answered(&of("timestamp_ns", Operator::GtEq, ns(0)), &schema, &[] as &[PartitionedFile]));

        let (from, other) = (of("timestamp_ns", Operator::GtEq, ns(1_000_000)), of("observed_timestamp_ns", Operator::Gt, ns(7)));
        let asking = |parts: Vec<Arc<dyn PhysicalExpr>>| ParquetSource::new(Arc::new(schema.clone())).with_predicate(conjunction(parts));
        let left = unanswered(&asking(vec![from.clone(), other.clone(), from.clone()]), &schema, || files.iter()).expect("a comparison answered");
        assert_eq!(left.to_string(), other.to_string());
        assert!(unanswered(&asking(vec![other.clone()]), &schema, || files.iter()).is_none());
        assert!(unanswered(&asking(vec![from.clone()]), &schema, || files.iter()).is_none());
        assert!(unanswered(&ParquetSource::new(Arc::new(schema.clone())), &schema, || files.iter()).is_none());
    }

    /// The scans of the plan an `EXPLAIN` gave, a line each.
    fn scans(explained: &str) -> Vec<String> {
        let rows: serde_json::Value = serde_json::from_str(explained).unwrap();
        let said = rows.as_array().unwrap().iter().flat_map(|row| row.as_object().unwrap().values().filter_map(|said| said.as_str()));
        said.flat_map(str::lines).filter(|line| line.contains("DataSourceExec")).map(str::to_string).collect()
    }

    /// The latest rows a filter chooses, and the earliest, within a range of
    /// `timestamp_ns` that ends inside row groups: the answer is the rows in
    /// the range, and of the two scans of the plan, the one of the row groups
    /// the range cuts through is asked the range and the one of the row
    /// groups inside it is not. A bound within a microsecond is still asked
    /// of the row group that begins in that microsecond.
    #[tokio::test(flavor = "multi_thread")]
    async fn within_a_range_of_time_the_row_groups_inside_it_are_asked_the_sorts_word_alone() {
        const ROWS: usize = 6_000;
        let dir = Scratch::new("range");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 3, ..Options::default() };
        let chosen = |row: &usize| noise(*row, 2_400).contains("abc");
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let holds = "log_attributes['prompt'] like '%abc%'";
        let times = |rows: &str| -> Vec<i64> { serde_json::from_str::<serde_json::Value>(rows).unwrap().as_array().unwrap().iter().map(|row| row["timestamp_ns"].as_i64().unwrap()).collect() };

        // From within the sixth row group of twelve, and from there to within the eleventh: times that are
        // within a microsecond, which the table's own time, kept to the microsecond, does not say exactly.
        let (from, to) = (time(2_750) + 500, time(5_250) + 500);
        for (range, within) in [(format!("timestamp_ns >= {from}"), 2_751..ROWS), (format!("timestamp_ns >= {from} and timestamp_ns < {to}"), 2_751..5_251)] {
            for order in ["desc", "asc"] {
                let sql = format!("select timestamp_ns from logs where {holds} and {range} order by timestamp_ns {order} limit 5");
                let mut wanted: Vec<i64> = within.clone().filter(chosen).map(time).collect();
                if order == "desc" {
                    wanted.reverse();
                }
                wanted.truncate(5);
                assert_eq!(wanted.len(), 5);
                let (rows, _) = asked_with(&at, "logs", &sql, &options).await;
                assert_eq!(times(&rows), wanted, "{sql}");
                let (plan, _) = asked_with(&at, "logs", &format!("explain {sql}"), &options).await;
                let read = scans(&plan);
                assert_eq!(read.len(), 2, "{plan}");
                assert_eq!(read.iter().filter(|scan| scan.contains(&from.to_string())).count(), 1, "{plan}");
                if range.contains('<') {
                    assert_eq!(read.iter().filter(|scan| scan.contains(&to.to_string())).count(), 1, "{plan}");
                }
            }
        }

        let within = time(3_000) + 500;
        for sql in [
            format!("select timestamp_ns from logs where timestamp_ns >= {within} order by timestamp_ns asc limit 5"),
            format!("select timestamp_ns from logs where length(body) >= 0 and timestamp_ns >= {within} order by timestamp_ns asc limit 5"),
        ] {
            let (rows, _) = asked_with(&at, "logs", &sql, &options).await;
            assert_eq!(times(&rows), (3_001..3_006).map(time).collect::<Vec<i64>>(), "{sql}");
        }
    }

    /// A bound of the time to the nanosecond, with its number inside a
    /// microsecond, is planned as its twin is whose number is where the
    /// next microsecond begins or this one ends: the two choose the same
    /// rows of a table that has none between the two numbers. The table
    /// leaves out the same row groups for the rows the sort keeps, the
    /// scans have the same streams, and the answer is the same rows.
    ///
    /// A file of a hundred row groups of fifty rows, a second from row to
    /// row, by a reader told of 128 streams. A bound before a number ends
    /// within the ninety-first row group and one after a number begins
    /// within the eleventh. The five latest rows before the number are in
    /// that ninety-first row group, which is read for its times and
    /// counted for nothing, so the one before it is read as well, and no
    /// other: two scans of a row group each. A reader that did not look
    /// for the latest rows under such a bound read ninety row groups by
    /// 31 streams and the one by another.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_bound_inside_a_microsecond_is_planned_as_one_at_its_end_is() {
        const ROWS: usize = 5_000;
        let dir = Scratch::new("bound-inside");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, ..Options::default() };
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let (before, after) = (time(4_525), time(525));
        let latest: Vec<i64> = (4_521..4_526).rev().map(time).collect();
        let earliest: Vec<i64> = (526..531).map(time).collect();
        // The bound inside a microsecond, its twin, the order, the rows wanted, and the row groups the table
        // leaves out as holding none of the rows kept.
        let asked = [
            (format!("timestamp_ns < {}", before + 1_500), format!("timestamp_ns < {}", before + 2_000), "desc", &latest, 89),
            (format!("timestamp_ns <= {}", before + 1_500), format!("timestamp_ns <= {}", before + 1_999), "desc", &latest, 89),
            (format!("{} > timestamp_ns", before + 1_500), format!("{} > timestamp_ns", before + 2_000), "desc", &latest, 89),
            (format!("timestamp_ns >= {}", after + 1_500), format!("timestamp_ns >= {}", after + 2_000), "asc", &earliest, 88),
            (format!("timestamp_ns > {}", after + 1_500), format!("timestamp_ns > {}", after + 1_999), "asc", &earliest, 88),
            (
                format!("timestamp_ns >= {} and timestamp_ns < {}", after + 1_500, before + 1_500),
                format!("timestamp_ns >= {} and timestamp_ns < {}", after + 2_000, before + 2_000),
                "desc",
                &latest,
                79,
            ),
        ];
        let counts = ["row_groups_to_read", "row_groups_out_of_reach", "row_groups_in_range", "row_groups_out_of_range"];
        for (inside, twin, order, wanted, out_of_reach) in asked {
            let sql = |bound: &str| format!("select timestamp_ns from logs where {bound} order by timestamp_ns {order} limit 5");
            let (plan, twin_plan) = (planned(&at, &sql(&inside), &options).await, planned(&at, &sql(&twin), &options).await);
            assert_eq!(streams_of(&plan), [1, 1], "{inside}: {plan}");
            assert_eq!(streams_of(&plan), streams_of(&twin_plan), "{inside} and {twin}: {plan}\n{twin_plan}");
            let (found, took) = asked_with(&at, "logs", &sql(&inside), &options).await;
            let (twin_found, twin_took) = asked_with(&at, "logs", &sql(&twin), &options).await;
            assert_eq!(column(&found, "timestamp_ns"), *wanted, "{inside}");
            assert_eq!(found, twin_found, "{inside} and {twin}");
            for count in counts {
                assert_eq!(took[count], twin_took[count], "{count} of {inside} and of {twin}");
            }
            assert_eq!((took["row_groups_to_read"].as_u64(), took["row_groups_out_of_reach"].as_u64()), (Some(2), Some(out_of_reach)), "{inside}: {took}");
        }
        // With a word the index answers beside the bound, as the latest rows of one service before a time are
        // asked for: every row holds the word, and the same two row groups are read.
        let sql = |bound: &str| format!("select timestamp_ns from logs where word_terms(body, 'answered') and {bound} order by timestamp_ns desc limit 5");
        let (inside, twin) = (format!("timestamp_ns < {}", before + 1_500), format!("timestamp_ns < {}", before + 2_000));
        let (found, took) = asked_with(&at, "logs", &sql(&inside), &options).await;
        let (twin_found, twin_took) = asked_with(&at, "logs", &sql(&twin), &options).await;
        assert_eq!(column(&found, "timestamp_ns"), latest, "{inside}");
        assert_eq!(found, twin_found, "{inside} and {twin}");
        for count in counts {
            assert_eq!(took[count], twin_took[count], "{count} of the word and {inside}, and of {twin}");
        }
        assert_eq!((took["row_groups_to_read"].as_u64(), took["row_groups_out_of_reach"].as_u64()), (Some(2), Some(89)), "the word and {inside}: {took}");
        // Something else asked of each row beside the bound, which no index answers and no scan is given: the
        // filter over the scan takes rows away that the scan would have counted, so the table is not asked for
        // the sort's rows and leaves the sort every row group the bound does not. One row in a hundred is at a
        // whole hundred seconds, and the five latest of those are in five row groups, every other one back
        // from the one the bound ends within.
        let sql = format!("select timestamp_ns from logs where timestamp_ns % 100000000000 = 0 and timestamp_ns < {} order by timestamp_ns desc limit 5", before + 1_500);
        let (found, took) = asked_with(&at, "logs", &sql, &options).await;
        assert_eq!(column(&found, "timestamp_ns"), [4_500, 4_400, 4_300, 4_200, 4_100].map(time), "{sql}");
        assert_eq!((took["row_groups_to_read"].as_u64(), took["row_groups_out_of_reach"].as_u64()), (Some(91), None), "{sql}: {took}");
        // Under no sort, and counted, the bound chooses the rows it chose: nothing is left out for a sort.
        for (bound, rows) in [(format!("timestamp_ns < {}", before + 1_500), 4_526), (format!("timestamp_ns >= {}", after + 1_500), ROWS - 526)] {
            let (found, _) = asked_with(&at, "logs", &format!("select count(*) as n from logs where {bound}"), &options).await;
            assert_eq!(column(&found, "n"), [rows as i64], "{bound}");
        }
    }

    /// Two rows in the very microsecond a bound is inside of, one on each
    /// side of its number, are told apart, and the row group that holds
    /// them is read for them and counted for nothing: its times, kept to
    /// the microsecond, do not say on which side its last rows are.
    ///
    /// The rows are a second apart but for two pairs, each 100 and 700
    /// nanoseconds into one microsecond: the last two rows of the
    /// ninety-first row group of a hundred, and the last two of the tenth.
    /// Before a number between the first pair, the fifty latest rows are 49
    /// of the ninety-first row group and one of the row group before it:
    /// counted as holding fifty such rows, the ninety-first would be the
    /// only one read and the answer a row short. At or after a number
    /// between the second pair, the earliest row is the tenth row group's
    /// last: taken by the microsecond its last time begins, that row group
    /// would be before the bound and left out.
    #[tokio::test(flavor = "multi_thread")]
    async fn rows_in_the_microsecond_a_bound_is_inside_of_are_told_apart() {
        const ROWS: usize = 5_000;
        let second = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let time = move |row: usize| match row {
            4_548 => second(4_548) + 100,
            4_549 => second(4_548) + 700,
            498 => second(498) + 100,
            499 => second(498) + 700,
            row => second(row),
        };
        let dir = Scratch::new("bound-pair");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records_at(0, ROWS, "prompt", time), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, ..Options::default() };

        let (before, after) = (second(4_548) + 500, second(498) + 500);
        let sql = format!("select timestamp_ns from logs where timestamp_ns < {before} order by timestamp_ns desc limit 50");
        let (found, took) = asked_with(&at, "logs", &sql, &options).await;
        assert_eq!(column(&found, "timestamp_ns"), (4_499..4_549).rev().map(time).collect::<Vec<i64>>(), "{sql}");
        assert_eq!(took["row_groups_to_read"].as_u64(), Some(2), "{sql}: {took}");
        for sql in [
            format!("select timestamp_ns from logs where timestamp_ns >= {after} order by timestamp_ns asc limit 5"),
            format!("select timestamp_ns from logs where timestamp_ns > {} order by timestamp_ns asc limit 5", after - 1),
        ] {
            let (found, took) = asked_with(&at, "logs", &sql, &options).await;
            assert_eq!(column(&found, "timestamp_ns"), (499..504).map(time).collect::<Vec<i64>>(), "{sql}");
            assert_eq!(took["row_groups_to_read"].as_u64(), Some(2), "{sql}: {took}");
        }
        // And the same rows are counted, and found by a reader that leaves every row group to the sort.
        for (bound, rows) in [(format!("timestamp_ns < {before}"), 4_549), (format!("timestamp_ns >= {after}"), ROWS - 499)] {
            let (found, _) = asked_with(&at, "logs", &format!("select count(*) as n from logs where {bound}"), &options).await;
            assert_eq!(column(&found, "n"), [rows as i64], "{bound}");
        }
        let unlooked = Options { newest_first: false, ..options.clone() };
        let (found, _) = asked_with(&at, "logs", &sql, &unlooked).await;
        assert_eq!(column(&found, "timestamp_ns"), (4_499..4_549).rev().map(time).collect::<Vec<i64>>(), "{sql}");
    }

    /// When row `row` of [`eight_files`] is: a second from row to row, but
    /// for two pairs of rows that share a microsecond, 100 and 700
    /// nanoseconds into it: the last two rows of the sixth file, and the
    /// first two of the third.
    fn in_eight_files(row: usize) -> i64 {
        let second = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        match row {
            1_000 => second(1_000) + 100,
            1_001 => second(1_000) + 700,
            2_998 => second(2_998) + 100,
            2_999 => second(2_998) + 700,
            row => second(row),
        }
    }

    /// A table of eight files, one after another in time, each of five
    /// hundred rows in ten row groups: file `n` holds rows `500 n` on.
    async fn eight_files(dir: &std::path::Path) -> String {
        let (at, store, mut table) = made(dir, "logs").await;
        for file in 0..8 {
            put_as(&store, &mut table, &format!("f{file}"), &records_at(file * 500, 500, "prompt", in_eight_files), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        }
        at
    }

    /// Under a bound of the time to the nanosecond, with its number inside
    /// a microsecond, the files of a table are placed by their own first
    /// and last times, which the table keeps to the nanosecond. A file
    /// whose last row is in the bound's microsecond and before its number
    /// is wholly within the bound: its rows are counted with no look at
    /// their times, as a twin bound at the microsecond's end counts them.
    /// One whose last row is after the number is read for the times of the
    /// row group the bound ends within, as a file the bound ends in the
    /// middle of is. And the files the bound takes whole are asked for the
    /// latest rows as under any bound: the four nearest it first, and no
    /// other when those hold the rows kept.
    ///
    /// Eight files of ten row groups ([`eight_files`]). Each question says
    /// the files in the range, the files and row groups it is to read, and
    /// the row groups left out as holding none of the rows kept, inside
    /// the range, and outside it.
    #[tokio::test(flavor = "multi_thread")]
    async fn files_under_a_bound_inside_a_microsecond_are_placed_by_their_nanoseconds() {
        let dir = Scratch::new("bound-files");
        let at = eight_files(&dir.0).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, ..Options::default() };
        let second = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let rows = |rows: &mut dyn Iterator<Item = usize>| rows.map(in_eight_files).collect::<Vec<i64>>();
        let counts = ["files_in_range", "files_to_read", "row_groups_to_read", "row_groups_out_of_reach", "row_groups_in_range", "row_groups_out_of_range"];
        // The bound, its twin where no row lies between the two numbers, the order, the rows wanted, the counts
        // and the streams of the scans.
        let asked: Vec<(String, Option<String>, &str, Vec<i64>, [Option<u64>; 6], Vec<usize>)> = vec![
            // Inside the seventh file, within its fifth row group: the six files before it are in the range, the
            // four nearest are asked and the nearest alone holds rows enough; of the seventh, four row groups are
            // inside the range and five outside. The last of the four is read, and the one the bound ends within.
            (
                format!("timestamp_ns < {}", second(3_225) + 1_500),
                Some(format!("timestamp_ns < {}", second(3_225) + 2_000)),
                "desc",
                rows(&mut (3_221..3_226).rev()),
                [Some(7), Some(2), Some(2), Some(13), Some(4), Some(5)],
                vec![1, 1],
            ),
            // At the sixth file's end, after both of its last rows: the file is wholly within the bound, and its
            // last row group is the one read, with no look at its times.
            (
                format!("timestamp_ns < {}", second(2_998) + 800),
                Some(format!("timestamp_ns < {}", second(2_998) + 1_000)),
                "desc",
                rows(&mut (2_995..3_000).rev()),
                [Some(6), Some(1), Some(1), Some(9), None, None],
                vec![1],
            ),
            // And between its last two rows: the bound ends within the file's last row group, which is read for
            // its times beside the one before it.
            (format!("timestamp_ns < {}", second(2_998) + 500), None, "desc", rows(&mut (2_994..2_999).rev()), [Some(6), Some(2), Some(2), Some(18), Some(9), None], vec![1, 1]),
            // Between the seventh file and the eighth: no file is cut through.
            (
                format!("timestamp_ns < {}", second(3_499) + 500_000_500),
                Some(format!("timestamp_ns < {}", second(3_499) + 500_001_000)),
                "desc",
                rows(&mut (3_495..3_500).rev()),
                [Some(7), Some(1), Some(1), Some(9), None, None],
                vec![1],
            ),
            // The earliest rows from the third file's beginning: before both of its first rows, and between them.
            (
                format!("timestamp_ns >= {}", second(1_000) + 50),
                Some(format!("timestamp_ns >= {}", second(1_000))),
                "asc",
                rows(&mut (1_000..1_005)),
                [Some(6), Some(1), Some(1), Some(9), None, None],
                vec![1],
            ),
            (format!("timestamp_ns >= {}", second(1_000) + 500), None, "asc", rows(&mut (1_001..1_006)), [Some(6), Some(2), Some(2), Some(18), Some(9), None], vec![1, 1]),
        ];
        for (bound, twin, order, wanted, took_wanted, streams) in &asked {
            let sql = |bound: &str| format!("select timestamp_ns from logs where {bound} order by timestamp_ns {order} limit 5");
            let plan = planned(&at, &sql(bound), &options).await;
            assert_eq!(streams_of(&plan), *streams, "{bound}: {plan}");
            // Nothing over the scans asks the bound again: the scans' own readers ask it of each row.
            assert!(!plan.contains("FilterExec: timestamp_ns"), "{bound}: {plan}");
            let (found, took) = asked_with(&at, "logs", &sql(bound), &options).await;
            assert_eq!(column(&found, "timestamp_ns"), *wanted, "{bound}");
            assert_eq!(counts.map(|count| took[count].as_u64()), *took_wanted, "{bound}: {took}");
            if let Some(twin) = twin {
                let twin_plan = planned(&at, &sql(twin), &options).await;
                assert_eq!(streams_of(&twin_plan), *streams, "{twin}: {twin_plan}");
                let (twin_found, twin_took) = asked_with(&at, "logs", &sql(twin), &options).await;
                assert_eq!(found, twin_found, "{bound} and {twin}");
                assert_eq!(counts.map(|count| twin_took[count].as_u64()), *took_wanted, "{twin}: {twin_took}");
            }
        }
        // Fifty rows from between a file's last two rows, and from between a file's first two: 49 of the row
        // group the bound ends within and one of the row group next to it. A file taken by the microsecond its
        // last row is in would be counted whole, its last row group as holding fifty such rows, and the answer
        // would be a row short.
        let sql = format!("select timestamp_ns from logs where timestamp_ns < {} order by timestamp_ns desc limit 50", second(2_998) + 500);
        let (found, took) = asked_with(&at, "logs", &sql, &options).await;
        assert_eq!(column(&found, "timestamp_ns"), rows(&mut (2_949..2_999).rev()), "{sql}");
        assert_eq!(took["row_groups_to_read"].as_u64(), Some(2), "{sql}: {took}");
        let sql = format!("select timestamp_ns from logs where timestamp_ns >= {} order by timestamp_ns asc limit 50", second(1_000) + 500);
        let (found, took) = asked_with(&at, "logs", &sql, &options).await;
        assert_eq!(column(&found, "timestamp_ns"), rows(&mut (1_001..1_051)), "{sql}");
        assert_eq!(took["row_groups_to_read"].as_u64(), Some(2), "{sql}: {took}");
        // With a word the index answers beside the bound, the files' indexes are asked which rows hold it: the
        // four files nearest the bound and the one it ends within, five of the seven in the range, as under the
        // twin. A reader that does not look for the latest rows asks all seven and reads every row group the
        // bound leaves.
        let sql = |bound: i64| format!("select timestamp_ns from logs where word_terms(body, 'answered') and timestamp_ns < {bound} order by timestamp_ns desc limit 5");
        let asks = |took: &serde_json::Value| ["files_asked", "files_to_read", "row_groups_to_read"].map(|count| took[count].as_u64());
        let (found, took) = asked_with(&at, "logs", &sql(second(3_225) + 1_500), &options).await;
        let (twin_found, twin_took) = asked_with(&at, "logs", &sql(second(3_225) + 2_000), &options).await;
        assert_eq!(column(&found, "timestamp_ns"), rows(&mut (3_221..3_226).rev()));
        assert_eq!(found, twin_found);
        assert_eq!((asks(&took), asks(&twin_took)), ([Some(5), Some(2), Some(2)], [Some(5), Some(2), Some(2)]), "{took}\n{twin_took}");
        let unlooked = Options { newest_first: false, ..options.clone() };
        let (found, took) = asked_with(&at, "logs", &sql(second(3_225) + 1_500), &unlooked).await;
        assert_eq!(column(&found, "timestamp_ns"), rows(&mut (3_221..3_226).rev()));
        assert_eq!(asks(&took), [Some(7), Some(7), Some(65)], "{took}");
        // And counted, each bound chooses the rows it chose.
        for (bound, chosen) in [
            (format!("timestamp_ns < {}", second(3_225) + 1_500), 3_226),
            (format!("timestamp_ns < {}", second(2_998) + 800), 3_000),
            (format!("timestamp_ns < {}", second(2_998) + 500), 2_999),
            (format!("timestamp_ns < {}", second(3_499) + 500_000_500), 3_500),
            (format!("timestamp_ns >= {}", second(1_000) + 50), 3_000),
            (format!("timestamp_ns >= {}", second(1_000) + 500), 2_999),
        ] {
            let (found, _) = asked_with(&at, "logs", &format!("select count(*) as n from logs where {bound}"), &options).await;
            assert_eq!(column(&found, "n"), [chosen as i64], "{bound}");
        }
    }

    /// What else a question under a bound inside a microsecond may be, and
    /// the table is still asked for the rows its sort keeps: something
    /// worked out of each row beside its time, which puts a projection
    /// between the sort and the filter; a sort by `timestamp`, the time to
    /// the microsecond; and a second bound, the two of them inside one
    /// microsecond. Beside a comparison that the table does not answer
    /// exactly and that is no bound of the time, it is not asked, and the
    /// answer is the same rows. The table is [`eight_files`].
    #[tokio::test(flavor = "multi_thread")]
    async fn under_a_bound_inside_a_microsecond_a_projection_either_time_and_two_bounds_are_seen_through() {
        let dir = Scratch::new("bound-forms");
        let at = eight_files(&dir.0).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, ..Options::default() };
        let second = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let (inside, twin) = (second(3_225) + 1_500, second(3_225) + 2_000);
        let latest: Vec<i64> = (3_221..3_226).rev().map(in_eight_files).collect();
        let read = |took: &serde_json::Value| (took["row_groups_to_read"].as_u64(), took["row_groups_out_of_reach"].as_u64());

        // The length of each row's body beside its time: the sort is over a projection over the filter.
        let sql = |bound: i64| format!("select timestamp_ns, length(body) as n from logs where timestamp_ns < {bound} order by timestamp_ns desc limit 5");
        let plan = planned(&at, &sql(inside), &options).await;
        assert!(plan.contains("ProjectionExec"), "{plan}");
        let (found, took) = asked_with(&at, "logs", &sql(inside), &options).await;
        let (twin_found, twin_took) = asked_with(&at, "logs", &sql(twin), &options).await;
        assert_eq!((column(&found, "timestamp_ns"), column(&found, "n")), (latest.clone(), vec![20; 5]));
        assert_eq!(found, twin_found);
        assert_eq!((read(&took), read(&twin_took)), ((Some(2), Some(13)), (Some(2), Some(13))), "{took}\n{twin_took}");

        // By the time to the microsecond, the latest before a number and the earliest from one.
        let sql = |bound: i64| format!("select timestamp_ns from logs where timestamp_ns < {bound} order by timestamp desc limit 5");
        let (found, took) = asked_with(&at, "logs", &sql(inside), &options).await;
        let (twin_found, twin_took) = asked_with(&at, "logs", &sql(twin), &options).await;
        assert_eq!(column(&found, "timestamp_ns"), latest);
        assert_eq!(found, twin_found);
        assert_eq!((read(&took), read(&twin_took)), ((Some(2), Some(13)), (Some(2), Some(13))), "{took}\n{twin_took}");
        let sql = format!("select timestamp_ns from logs where timestamp_ns >= {} order by timestamp asc limit 5", second(1_000) + 500);
        let (found, took) = asked_with(&at, "logs", &sql, &options).await;
        assert_eq!(column(&found, "timestamp_ns"), (1_001..1_006).map(in_eight_files).collect::<Vec<i64>>(), "{sql}");
        assert_eq!(read(&took), (Some(2), Some(18)), "{sql}: {took}");

        // Both bounds inside the one microsecond that the sixth file's last two rows are in, 100 and 700
        // nanoseconds into it: the rows between the two numbers and no other, from the one row group that
        // holds that microsecond, which is read for its times. The file's other nine are outside the range.
        let pair = second(2_998);
        let counts = ["files_in_range", "files_to_read", "row_groups_to_read", "row_groups_out_of_reach", "row_groups_in_range", "row_groups_out_of_range"];
        for (from, to, within) in [(50, 500, vec![100]), (200, 800, vec![700]), (50, 800, vec![700, 100]), (200, 600, vec![])] {
            let range = format!("timestamp_ns >= {} and timestamp_ns < {}", pair + from, pair + to);
            let wanted: Vec<i64> = within.iter().map(|ns| pair + ns).collect();
            let sql = format!("select timestamp_ns from logs where {range} order by timestamp_ns desc limit 5");
            let (found, took) = asked_with(&at, "logs", &sql, &options).await;
            assert_eq!(column(&found, "timestamp_ns"), wanted, "{sql}");
            assert_eq!(counts.map(|count| took[count].as_u64()), [Some(1), Some(1), Some(1), None, None, Some(9)], "{sql}: {took}");
            let (found, _) = asked_with(&at, "logs", &format!("select timestamp_ns from logs where {range} order by timestamp_ns asc limit 5"), &options).await;
            assert_eq!(column(&found, "timestamp_ns"), wanted.iter().rev().copied().collect::<Vec<i64>>(), "{range}, the earliest");
            let (found, _) = asked_with(&at, "logs", &format!("select count(*) as n from logs where {range}"), &options).await;
            assert_eq!(column(&found, "n"), [wanted.len() as i64], "{range}");
        }

        // Beside a comparison of another column, which the table does not answer exactly: the table is not
        // asked for the sort's rows, and every row group the bound leaves is the sort's, of all seven files.
        let sql = format!("select timestamp_ns from logs where severity_number > 8 and timestamp_ns < {inside} order by timestamp_ns desc limit 5");
        let (found, took) = asked_with(&at, "logs", &sql, &options).await;
        assert_eq!(column(&found, "timestamp_ns"), latest, "{sql}");
        assert_eq!((took["files_to_read"].as_u64(), read(&took)), (Some(7), (Some(65), None)), "{sql}: {took}");
        // And beside a certain time, in the bound's own microsecond: that time's row.
        let sql = format!("select timestamp_ns from logs where timestamp_ns = {} and timestamp_ns < {} order by timestamp_ns desc limit 5", pair + 100, pair + 500);
        let (found, took) = asked_with(&at, "logs", &sql, &options).await;
        assert_eq!(column(&found, "timestamp_ns"), [pair + 100], "{sql}");
        assert_eq!(read(&took), (Some(1), None), "{sql}: {took}");
    }

    /// What a scan of the one table of `engine` did, given `filters` and
    /// told what a sort over it keeps: how many row groups it is to read,
    /// and how many it left out as holding none of the rows kept.
    async fn scanned(engine: &crate::Engine, filters: &[datafusion::logical_expr::Expr], newest: Option<crate::provider::Newest>) -> (u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        let (_, table) = engine.tables().pop().expect("the table");
        let mine = engine.mine();
        let (state, _) = crate::Engine::of_question(engine.asked("select timestamp_ns from logs", None).await.unwrap(), &mine).into_parts();
        let work = || (table.work.row_groups_to_read.load(Relaxed), table.work.row_groups_out_of_reach.load(Relaxed));
        let before = work();
        let wanted = [table.columns().index_of(siglake::batch::col::TIMESTAMP_NS).unwrap()];
        table.scan_rows(&state, Some(&wanted[..]), filters, None, newest).await.unwrap();
        let after = work();
        (after.0 - before.0, after.1 - before.1)
    }

    /// A scan told what a sort keeps looks for those rows where every
    /// filter it was given is one it answers exactly or a bound of the
    /// time. Told so beside any other filter, which the rule over it does
    /// not do ([`crate::newest`]), it leaves the sort every row group: a
    /// row it counted might be one the other filter refuses.
    ///
    /// Of [`eight_files`], under a bound inside the seventh file, two row
    /// groups are read for the five latest rows and 65 without looking for
    /// them. And two files whose rows are all in one microsecond, three of
    /// them at one time in it and ten later: asked for the rows at that
    /// time, a scan that counted the ten as rows of the answer would leave
    /// the file of the three out, and the answer would be no row.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_told_what_a_sort_keeps_counts_no_row_that_another_filter_may_refuse() {
        use datafusion::logical_expr::{col as named, lit};
        let options = Options { scan_partitions: 128, target_partitions: 16, ..Options::default() };
        let second = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let latest = Some(crate::provider::Newest { rows: 5, latest: true, finer: true, level_ns: 1 });
        let dir = Scratch::new("bound-told");
        let at = eight_files(&dir.0).await;
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), at)], &options, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let (_, table) = engine.tables().pop().expect("the table");
        let bound = named("timestamp_ns").lt(lit(second(3_225) + 1_500));
        let severe = named("severity_number").gt(lit(8i32));
        let phrase = crate::udf::all().into_iter().find(|function| function.name() == "word_phrase").expect("the function").call(vec![named("body"), lit("call answered")]);
        // What each is to the table: a bound it does not answer exactly, and two filters that are neither.
        assert!(table.bounds_the_time(&bound) && !table.scans_exactly(&bound));
        assert!(!table.bounds_the_time(&severe) && !table.scans_exactly(&severe));
        assert!(!table.bounds_the_time(&phrase) && !table.scans_exactly(&phrase));
        assert_eq!(scanned(&engine, std::slice::from_ref(&bound), latest).await, (2, 13));
        assert_eq!(scanned(&engine, std::slice::from_ref(&bound), None).await, (65, 0));
        assert_eq!(scanned(&engine, &[bound.clone(), severe.clone()], latest).await, (65, 0));
        assert_eq!(scanned(&engine, &[severe, bound.clone()], latest).await, (65, 0));
        assert_eq!(scanned(&engine, &[bound.clone(), phrase], latest).await, (65, 0));

        // A certain time, with and without a bound in its microsecond.
        let dir = Scratch::new("bound-certain");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        let at_once = second(7);
        put_as(&store, &mut table, "f0", &records_at(0, 10, "prompt", |row| at_once + 500 + row as i64), Shape::Otel, true, &ParquetOptions::default()).await;
        put_as(&store, &mut table, "f1", &records_at(10, 3, "prompt", |_| at_once), Shape::Otel, true, &ParquetOptions::default()).await;
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), at.clone())], &options, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let certain = named("timestamp_ns").eq(lit(at_once));
        let before = named("timestamp_ns").lt(lit(at_once + 900));
        assert_eq!(scanned(&engine, std::slice::from_ref(&certain), latest).await, (2, 0));
        assert_eq!(scanned(&engine, &[certain, before], latest).await, (2, 0));
        for sql in [
            format!("select timestamp_ns from logs where timestamp_ns = {at_once} order by timestamp_ns desc limit 5"),
            format!("select timestamp_ns from logs where timestamp_ns = {at_once} and timestamp_ns < {} order by timestamp_ns desc limit 5", at_once + 900),
        ] {
            let (found, _) = asked_with(&at, "logs", &sql, &options).await;
            assert_eq!(column(&found, "timestamp_ns"), [at_once; 3], "{sql}");
        }
    }

    /// A file that a bound inside a microsecond cuts through is asked by
    /// its minutes as under any bound, where the table's indexes list
    /// rows by the minute and asking saves enough: the rows of the minutes
    /// wholly within the bound are read with no look at their times, and
    /// those of the minute the bound ends within are read for theirs and
    /// told apart to the nanosecond.
    ///
    /// A file of 160 row groups of ten rows. Its even rows are a second
    /// apart from row to row, and its odd rows are hours later, so every
    /// row group spans any bound among the even rows and would be read for
    /// its times. Rows 1,200 and 1,202 are 100 and 700 nanoseconds into
    /// one microsecond. Before a number between those two, the index is
    /// asked for the rows of the twenty minutes before the bound's own,
    /// 590 rows of 118 row groups, and for that minute's thirty, of which
    /// the fifteen in the three row groups that begin before the bound are
    /// read for their times: 121 row groups and 605 rows, where a reader
    /// that does not ask by the minute reads the 1,210 rows of those row
    /// groups.
    ///
    /// Those are a scan's of a reader told to read no times first. The 118
    /// row groups wholly within the bound are more than a scan is left to
    /// read one after another, so a reader as it is started reads the
    /// times of their 590 rows as it plans ([`crate::bound`]): the five
    /// latest are in one row group, and the scan is given those five
    /// beside the three row groups of the bound's minute, 4 row groups and
    /// 20 rows. The rows are the same.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_asked_by_its_minutes_under_a_bound_inside_a_microsecond_gives_the_same_rows() {
        const ROWS: usize = 1_600;
        let second = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let time = move |row: usize| match row {
            1_200 => second(1_200) + 100,
            1_202 => second(1_200) + 700,
            row if row % 2 == 0 => second(row),
            row => second(12_000 + row),
        };
        let dir = Scratch::new("bound-minutes");
        let (at, store, mut table) = made_as(&dir.0, "logs", TableOptions { fields: true, minutes: true, ..TableOptions::default() }).await;
        put_as(&store, &mut table, "f0", &records_at(0, ROWS, "prompt", time), Shape::Otel, true, &ParquetOptions { row_group_rows: 10, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 128, target_partitions: 16, ..Options::default() };
        // The same reader told to read no times first: what asking by the minute leaves a scan by itself.
        let unread = Options { read_times: false, ..options.clone() };
        let counts = ["files_by_minute", "files_to_read", "row_groups_to_read", "rows_to_read", "rows_from_index", "row_groups_out_of_range"];
        let times_read = ["row_groups_read_for_times", "rows_read_for_times"];
        let sql = |bound: i64| format!("select timestamp_ns from logs where timestamp_ns < {bound} order by timestamp_ns desc limit 5");

        // Between the two rows of the one microsecond.
        let between = second(1_200) + 500;
        let wanted: Vec<i64> = [1_200, 1_198, 1_196, 1_194, 1_192].map(time).to_vec();
        let (found, took) = asked_with(&at, "logs", &sql(between), &unread).await;
        assert_eq!(column(&found, "timestamp_ns"), wanted, "{took}");
        assert_eq!(counts.map(|count| took[count].as_u64()), [Some(1), Some(2), Some(121), Some(605), Some(620), Some(3)], "{took}");
        assert_eq!(times_read.map(|count| took[count].as_u64()), [None, None], "{took}");
        let (found, took) = asked_with(&at, "logs", &sql(between), &options).await;
        assert_eq!(column(&found, "timestamp_ns"), wanted, "{took}");
        assert_eq!(counts.map(|count| took[count].as_u64()), [Some(1), Some(2), Some(4), Some(20), Some(620), Some(3)], "{took}");
        assert_eq!(times_read.map(|count| took[count].as_u64()), [Some(118), Some(590)], "{took}");
        let (found, _) = asked_with(&at, "logs", &format!("select count(*) as n from logs where timestamp_ns < {between}"), &options).await;
        assert_eq!(column(&found, "n"), [601]);
        // The same rows by a reader that asks no file by its minutes.
        let unasked = Options { minute_ranges: false, ..options.clone() };
        let (found, took) = asked_with(&at, "logs", &sql(between), &unasked).await;
        assert_eq!(column(&found, "timestamp_ns"), wanted, "{took}");
        assert_eq!(counts.map(|count| took[count].as_u64()), [None, Some(1), Some(121), Some(1_210), None, Some(39)], "{took}");

        // Where no row lies between the two numbers, as the twin at the microsecond's end is asked.
        let (inside, twin) = (second(1_400) + 1_500, second(1_400) + 2_000);
        for (reader, to_read, read) in [(&unread, [Some(141), Some(705)], [None, None]), (&options, [Some(6), Some(30)], [Some(136), Some(680)])] {
            let (found, took) = asked_with(&at, "logs", &sql(inside), reader).await;
            let (twin_found, twin_took) = asked_with(&at, "logs", &sql(twin), reader).await;
            assert_eq!(column(&found, "timestamp_ns"), [1_400, 1_398, 1_396, 1_394, 1_392].map(time), "{took}");
            assert_eq!(found, twin_found);
            for took in [&took, &twin_took] {
                assert_eq!(counts.map(|count| took[count].as_u64()), [Some(1), Some(2), to_read[0], to_read[1], Some(710), Some(1)], "{took}");
                assert_eq!(times_read.map(|count| took[count].as_u64()), read, "{took}");
            }
        }
    }
}
