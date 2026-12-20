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
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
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
            scans_by_time(sort.input(), key, &mut scans);
            let mut streams = streams_for_a_few(&scans, kept).into_iter();
            let input = soon(sort.input().clone(), key, first.options.descending, &mut streams)?;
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
/// streams it was planned with, its row groups, and how many rows it says
/// it gives at the most, where it says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ByTime {
    streams: usize,
    row_groups: usize,
    rows: Option<usize>,
}

/// The scans by time under `node`, in the order [`soon`] comes to them. A
/// question the table answers by more than one scan has them all here: the
/// row groups its time range holds whole, the ones the range ends within,
/// and the ones a file's keys name.
fn scans_by_time(node: &Arc<dyn ExecutionPlan>, key: Option<usize>, found: &mut Vec<ByTime>) {
    if let Some(scan) = node.downcast_ref::<DataSourceExec>() {
        if let Some((config, source)) = scan.downcast_to_file_source::<ParquetSource>() {
            let files = row_groups(config);
            if read_by_time(source, key, &files) {
                let rows = config.statistics().num_rows.get_value().copied();
                found.push(ByTime { streams: config.file_groups.len(), row_groups: files.len(), rows });
            }
        }
        return;
    }
    if let Some(below) = key_below(node, key) {
        for child in node.children() {
            scans_by_time(child, below, found);
        }
    }
}

/// The row groups of a table's scan, each given as a file of its own.
fn row_groups(config: &FileScanConfig) -> Vec<PartitionedFile> {
    config.file_groups.iter().flat_map(FileGroup::iter).cloned().collect()
}

/// Whether a scan of `files` is read in the order of their times: the
/// column `key` of what it gives is the table's time, and a table's scan is
/// given each row group with its times beside it.
fn read_by_time(source: &ParquetSource, key: Option<usize>, files: &[PartitionedFile]) -> bool {
    by_time(source, key).is_some() && files.iter().any(|file| file.extension::<Times>().is_some())
}

/// `scan` as a sort that keeps a few rows wants it, when it is a scan of a
/// table's row groups: without the comparisons of time that the times of
/// its row groups answer, and, where the column `key` of what it gives is
/// the table's time, read as the table has it, with its row groups in the
/// order of their times, by the next of `streams`.
fn settled(scan: &DataSourceExec, key: Option<usize>, latest: bool, streams: &mut impl Iterator<Item = usize>) -> Option<Arc<dyn ExecutionPlan>> {
    let (config, source) = scan.downcast_to_file_source::<ParquetSource>()?;
    let files = row_groups(config);
    let asked = unanswered(source, config.file_schema(), &files);
    let by_time = read_by_time(source, key, &files);
    if asked.is_none() && !by_time {
        return None;
    }
    let mut told = FileScanConfigBuilder::from(config.clone());
    if let Some(asked) = asked {
        told = told.with_source(Arc::new(source.with_predicate(asked)));
    }
    if by_time {
        let streams = streams.next().unwrap_or(config.file_groups.len()).max(1);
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
fn unanswered(source: &ParquetSource, schema: &Schema, files: &[PartitionedFile]) -> Option<Arc<dyn PhysicalExpr>> {
    let asked = source.filter()?;
    let parts = split_conjunction(&asked);
    let all = parts.len();
    let left: Vec<Arc<dyn PhysicalExpr>> = parts.into_iter().filter(|part| !answered(part, schema, files)).cloned().collect();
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
fn answered(comparison: &Arc<dyn PhysicalExpr>, schema: &Schema, files: &[PartitionedFile]) -> bool {
    let Some(binary) = comparison.downcast_ref::<BinaryExpr>() else { return false };
    let (column, op, value) = match (binary.left().downcast_ref::<Column>(), binary.right().downcast_ref::<Literal>(), binary.left().downcast_ref::<Literal>(), binary.right().downcast_ref::<Column>()) {
        (Some(column), Some(value), _, _) => (column, Some(*binary.op()), value),
        (_, _, Some(value), Some(column)) => (column, binary.op().swap(), value),
        _ => return false,
    };
    if !crate::newest::is_a_time(column.name()) || schema.field_with_name(column.name()).map_or(true, |field| field.is_nullable()) {
        return false;
    }
    // The time asked of in nanoseconds, and whether the column is the finer one.
    let finer = column.name() == "timestamp_ns";
    let asked = match value.value() {
        ScalarValue::Int64(Some(at)) if finer => i128::from(*at),
        ScalarValue::TimestampSecond(Some(at), _) if !finer => i128::from(*at) * 1_000_000_000,
        ScalarValue::TimestampMillisecond(Some(at), _) if !finer => i128::from(*at) * 1_000_000,
        ScalarValue::TimestampMicrosecond(Some(at), _) if !finer => i128::from(*at) * 1_000,
        ScalarValue::TimestampNanosecond(Some(at), _) if !finer => i128::from(*at),
        _ => return false,
    };
    !files.is_empty()
        && files.iter().all(|file| {
            let Some(times) = file.extension::<Times>() else { return false };
            let Some(unit) = times.unit_ns.map(i128::from) else { return false };
            let within = if finer { unit - 1 } else { 0 };
            let (first, last) = (i128::from(times.first) * unit - within, i128::from(times.last) * unit + within);
            match op {
                Some(Operator::GtEq) => first >= asked,
                Some(Operator::Gt) => first > asked,
                Some(Operator::LtEq) => last <= asked,
                Some(Operator::Lt) => last < asked,
                _ => false,
            }
        })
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
/// What was measured, a later asking with nothing of the data kept, by
/// 128 streams (a stream for each row group, up to 128) and by 32:
///
/// * On sixteen processors, 41 row groups, 35 of which reach as late as
///   the hundredth row, a rare word in a billion rows: 217 ms by a stream
///   each, 253 ms by 32 streams, 321 ms by 16.
/// * On sixteen processors, 57 row groups to 209 of three tables of ten
///   billion rows. Of a common word, 525 ms by 128 streams and 379 by 32
///   (57 row groups, 272 MiB read and 143), 866 and 393 (150 row groups,
///   682 MiB and 138). Of a rare one, 501 ms and 448 (71 row groups, 243
///   MiB and 167). Of one service's rows, 12,000 in 208 row groups, the
///   same within what two askings differ by: 0.32 to 0.34 s, and 0.28 to
///   0.34 (55 MiB and 17).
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
/// * A sort that keeps a hundred thousand rows, on sixteen processors. Of
///   a word with a comparison beside it that the table cannot answer,
///   1,908 row groups of a billion rows: 5.6 s by 128 streams and 1.9 s by
///   32. Of a common word in ten billion rows: 1.31 s and 0.62. Of a rare
///   word that 50,565 rows hold, in 117 row groups: 410 ms by 128 streams
///   and 506 by 32. Of one that 100,139 rows hold, in 255 row groups: 846
///   ms and 1,020.
/// * A question with two scans, on sixteen processors: the hundred latest
///   rows since a time inside a file, of a word with a comparison beside
///   it. Of ten billion rows, 279 row groups: 1.36 s by 128 streams a
///   scan, 0.51 s by 32 a scan and 0.32 s by 32 between the two (1,155 MiB
///   read, 339 and 167). Of a billion, 63 row groups: 0.47 s by a stream
///   for each row group and 0.28 s by 32 between the two (355 MiB and
///   169).
///
/// What a stream waits for is the store, and a machine of more processors
/// or of fewer wants the same streams: so such scans have [`FEW_STREAMS`]
/// between them, whatever the reader's threads. Three kinds of sort keep
/// the streams their scans were planned with, which is the plan they had
/// before there was this rule:
///
/// * One whose scans have no more than half as many row groups again as
///   the few. Between 41 row groups and 57 nothing was measured: half as
///   many again is a count between the two and no more than that.
/// * One that keeps as many rows as its scans give at the most, or more:
///   it keeps every row, so no row group is begun for nothing. That is
///   the sort of 50,565 rows above. One that keeps all but a few of the
///   rows is not told from one that keeps a few of them, and is held to
///   the few streams, as the sort of 100,139 rows was; how many rows a
///   sort keeps does not say which it is, since the hundred thousand
///   latest of a common word are still in the first row groups.
/// * One whose scans were planned with fewer streams than the few.
///
/// The few are for a sort and not for each of its scans: a question that
/// bounds the time inside a file is answered by two scans, of the row
/// groups its range holds whole and of those it ends within, and one that
/// asks for an attribute a file's keys name by a third. Each scan has one
/// stream and the rest are dealt by their row groups, the stream left
/// over to the scan furthest from a whole one, and no scan has more than
/// it was planned with.
fn streams_for_a_few(scans: &[ByTime], kept: usize) -> Vec<usize> {
    let planned: Vec<usize> = scans.iter().map(|scan| scan.streams.max(1)).collect();
    let row_groups: usize = scans.iter().map(|scan| scan.row_groups).sum();
    let rows: Option<usize> = scans.iter().map(|scan| scan.rows).sum();
    if row_groups <= FEW_STREAMS + FEW_STREAMS / 2 || rows.is_some_and(|rows| rows <= kept) || scans.len() > FEW_STREAMS {
        return planned;
    }
    let rest = FEW_STREAMS - scans.len();
    let shares: Vec<(usize, usize)> = scans.iter().map(|scan| (rest * scan.row_groups / row_groups, rest * scan.row_groups % row_groups)).collect();
    let mut dealt: Vec<usize> = shares.iter().map(|&(whole, _)| 1 + whole).collect();
    let over = rest - shares.iter().map(|&(whole, _)| whole).sum::<usize>();
    let mut furthest: Vec<usize> = (0..scans.len()).collect();
    furthest.sort_by_key(|&scan| std::cmp::Reverse(shares[scan].1));
    for scan in furthest.into_iter().take(over) {
        dealt[scan] += 1;
    }
    dealt.into_iter().zip(planned).map(|(dealt, planned)| dealt.min(planned)).collect()
}

/// The streams of the scans under a sort that keeps a few rows, all of
/// them together. See [`streams_for_a_few`].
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
    use siglake::parquet_out::ParquetOptions;

    use crate::short::tests::{asked_with, made, noise, put_as, records};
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
        ByTime { streams, row_groups, rows: Some(rows) }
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
        // A scan that does not say its rows may give any number of them.
        assert_eq!(streams_for_a_few(&[ByTime { streams: 117, row_groups: 117, rows: None }], usize::MAX), [32]);
        assert_eq!(streams_for_a_few(&[scan(100, 100, 10), ByTime { streams: 100, row_groups: 100, rows: None }], 1_000), [16, 16]);

        // Two scans of one sort, and three: 32 between them, by their row groups.
        assert_eq!(streams_for_a_few(&[scan(79, 79, 3_950), scan(2, 2, 100)], 5), [30, 2]);
        assert_eq!(streams_for_a_few(&[scan(128, 204, 1_000_000), scan(128, 135, 1_000_000)], 100), [19, 13]);
        assert_eq!(streams_for_a_few(&[scan(128, 1_000, 1_000_000), scan(1, 1, 50), scan(1, 1, 50)], 100), [30, 1, 1]);
        assert_eq!(streams_for_a_few(&[scan(100, 100, 100_000), scan(100, 100, 100_000), scan(100, 100, 100_000)], 100), [11, 11, 10]);
        // No scan has more than it was planned with, and what it leaves is not dealt again.
        assert_eq!(streams_for_a_few(&[scan(5, 500, 1_000_000), scan(128, 500, 1_000_000)], 100), [5, 16]);
        // Their row groups are counted together: 30 and 30 are more than half as many again as 32,
        // 24 and 24 are not; and so are their rows.
        assert_eq!(streams_for_a_few(&[scan(30, 30, 1_000_000), scan(30, 30, 1_000_000)], 100), [16, 16]);
        assert_eq!(streams_for_a_few(&[scan(24, 24, 1_000_000), scan(24, 24, 1_000_000)], 100), [24, 24]);
        assert_eq!(streams_for_a_few(&[scan(60, 60, 600), scan(40, 40, 400)], 1_000), [60, 40]);
        assert_eq!(streams_for_a_few(&[scan(60, 60, 600), scan(40, 40, 401)], 1_000), [19, 13]);
        // Whatever is dealt, it is 32 where every scan was planned with its share or more.
        for (first, second, third) in [(1, 1, 98), (1, 50, 50), (33, 33, 34), (7, 500, 2_000), (90, 5, 5)] {
            let dealt = streams_for_a_few(&[scan(128, first, 1_000_000), scan(128, second, 1_000_000), scan(128, third, 1_000_000)], 100);
            assert_eq!(dealt.iter().sum::<usize>(), 32, "{first}, {second} and {third} row groups: {dealt:?}");
            assert!(dealt.iter().all(|&streams| streams >= 1), "{dealt:?}");
        }
    }

    /// How many streams each scan of `plan` has, as the plan says it.
    fn streams_of(plan: &str) -> Vec<usize> {
        let said = plan.lines().filter(|line| line.contains("DataSourceExec")).map(|line| line.split_once("file_groups={").expect("a scan's file groups").1);
        said.map(|groups| groups.split_once(" group").expect("how many groups").0.parse().expect("a count of groups")).collect()
    }

    /// The plan of `sql` by a reader of the table at `at` with `options`.
    async fn planned(at: &str, sql: &str, options: &Options) -> String {
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), at.to_string())], options, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        engine.explain(sql).await.unwrap()
    }

    /// A file of 256 row groups, and a scan told to read it by as many
    /// streams. Every stream begins a row group before the sort has said
    /// anything: with a stream a row group the whole file was read for the
    /// five latest rows, which the last row group holds. The plan has 32
    /// streams, and under half the file is read. And it has 32 whatever
    /// threads the reader has, which are not the machine's processors
    /// where it was told another count.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_latest_rows_are_not_looked_for_by_a_stream_for_every_row_group() {
        const ROW_GROUPS: usize = 256;
        const ROWS: usize = 50 * ROW_GROUPS;
        let dir = Scratch::new("streams");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: ROW_GROUPS, ..Options::default() };
        let chosen = |row: &usize| noise(*row, 2_400).contains("abc");
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let holds = "log_attributes['prompt'] like '%abc%'";

        let (_, every) = asked_with(&at, "logs", &format!("select count(*) as n from logs where {holds}"), &options).await;
        let every = every["bytes"].as_u64().unwrap();
        let latest: Vec<i64> = (0..ROWS).rev().filter(chosen).take(5).map(time).collect();
        assert!(latest[4] > time(ROWS - 50), "the five latest are in the last row group");
        let sql = format!("select timestamp_ns from logs where {holds} order by timestamp_ns desc limit 5");
        let (found, took) = asked_with(&at, "logs", &sql, &options).await;
        let found: Vec<i64> = serde_json::from_str::<serde_json::Value>(&found).unwrap().as_array().unwrap().iter().map(|row| row["timestamp_ns"].as_i64().unwrap()).collect();
        assert_eq!(found, latest);
        let bytes = took["bytes"].as_u64().unwrap();
        assert!(bytes * 2 < every, "{bytes} bytes read by {ROW_GROUPS} streams told of, {every} for every row");
        for threads in [1, 8, 16, 40, 64] {
            let plan = planned(&at, &sql, &Options { target_partitions: threads, ..options.clone() }).await;
            assert_eq!(streams_of(&plan), [32], "{threads} threads: {plan}");
        }
        // Under a sort that keeps every row, and under none, the streams the scan was told of.
        for sql in [format!("select timestamp_ns from logs where {holds} order by timestamp_ns desc"), format!("select timestamp_ns from logs where {holds}")] {
            let plan = planned(&at, &sql, &options).await;
            assert_eq!(streams_of(&plan), [ROW_GROUPS], "{sql}: {plan}");
        }
    }

    /// The streams of a scan, as its plan says them, by its row groups.
    /// Under a sort that keeps the five latest rows or the five earliest:
    /// a stream for each of 48 row groups, and 32 for 49. And the five rows
    /// are the same by either count of streams.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_for_a_few_rows_has_a_stream_for_each_of_few_more_row_groups() {
        let chosen = |row: &usize| noise(*row, 2_400).contains("abc");
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let holds = "log_attributes['prompt'] like '%abc%'";
        for (row_groups, streams) in [(48, 48), (49, 32)] {
            let rows = 50 * row_groups;
            let dir = Scratch::new(&format!("few-more-{row_groups}"));
            let (at, store, mut table) = made(&dir.0, "logs").await;
            put_as(&store, &mut table, "f0", &records(0, rows, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
            let options = Options { scan_partitions: 128, ..Options::default() };
            for order in ["desc", "asc"] {
                let sql = format!("select timestamp_ns from logs where {holds} order by timestamp_ns {order} limit 5");
                let plan = planned(&at, &sql, &options).await;
                assert_eq!(streams_of(&plan), [streams], "{row_groups} row groups, {order}: {plan}");
                let mut wanted: Vec<i64> = (0..rows).filter(chosen).map(time).collect();
                if order == "desc" {
                    wanted.reverse();
                }
                wanted.truncate(5);
                let (found, _) = asked_with(&at, "logs", &sql, &options).await;
                let found: Vec<i64> = serde_json::from_str::<serde_json::Value>(&found).unwrap().as_array().unwrap().iter().map(|row| row["timestamp_ns"].as_i64().unwrap()).collect();
                assert_eq!(found, wanted, "{sql}");
            }
            // Told of fewer streams than 32, a scan has those under any sort.
            let options = Options { scan_partitions: 5, ..Options::default() };
            for sql in [format!("select timestamp_ns from logs where {holds} order by timestamp_ns desc limit 5"), format!("select timestamp_ns from logs where {holds}")] {
                let plan = planned(&at, &sql, &options).await;
                assert_eq!(streams_of(&plan), [5], "{sql}: {plan}");
            }
        }
    }

    /// A file of a hundred row groups, of fifty rows each, by a reader told
    /// of 128 streams.
    ///
    /// A question that bounds the time inside row groups is answered by
    /// two scans, of the 79 row groups its range holds whole and of the
    /// two it ends within: they have 32 streams between them, 30 and 2,
    /// where a stream for each row group was 79 and 2. The answer is the
    /// same rows.
    ///
    /// And a sort that keeps as many rows as the scan gives, all 5,000 of
    /// them, reads every row group whatever it is told: it has the streams
    /// it was planned with, and one that keeps a row fewer has 32.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_scans_of_one_sort_share_the_few_streams_and_a_sort_that_keeps_every_row_has_its_own() {
        const ROWS: usize = 5_000;
        let dir = Scratch::new("shared");
        let (at, store, mut table) = made(&dir.0, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: 128, ..Options::default() };
        let chosen = |row: &usize| noise(*row, 2_400).contains("abc");
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let holds = "log_attributes['prompt'] like '%abc%'";

        // From within the eleventh row group to within the ninety-first.
        let (from, to) = (time(525) + 500, time(4_525) + 500);
        for order in ["desc", "asc"] {
            let sql = format!("select timestamp_ns from logs where {holds} and timestamp_ns >= {from} and timestamp_ns < {to} order by timestamp_ns {order} limit 5");
            let plan = planned(&at, &sql, &options).await;
            assert_eq!(streams_of(&plan), [30, 2], "{order}: {plan}");
            let mut wanted: Vec<i64> = (526..4_526).filter(chosen).map(time).collect();
            if order == "desc" {
                wanted.reverse();
            }
            wanted.truncate(5);
            let (found, _) = asked_with(&at, "logs", &sql, &options).await;
            let found: Vec<i64> = serde_json::from_str::<serde_json::Value>(&found).unwrap().as_array().unwrap().iter().map(|row| row["timestamp_ns"].as_i64().unwrap()).collect();
            assert_eq!(found, wanted, "{sql}");
        }
        // Under no sort that keeps a few rows, the streams of each scan as it was planned.
        let plan = planned(&at, &format!("select timestamp_ns from logs where {holds} and timestamp_ns >= {from} and timestamp_ns < {to}"), &options).await;
        assert_eq!(streams_of(&plan), [79, 2], "{plan}");

        for (kept, streams) in [(ROWS + 1, 100), (ROWS, 100), (ROWS - 1, 32), (100, 32)] {
            let plan = planned(&at, &format!("select timestamp_ns from logs where {holds} order by timestamp_ns desc limit {kept}"), &options).await;
            assert_eq!(streams_of(&plan), [streams], "a sort that keeps {kept} rows of {ROWS}: {plan}");
        }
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
        assert!(!answered(&of("timestamp_ns", Operator::GtEq, ns(0)), &schema, &[]));

        let (from, other) = (of("timestamp_ns", Operator::GtEq, ns(1_000_000)), of("observed_timestamp_ns", Operator::Gt, ns(7)));
        let asking = |parts: Vec<Arc<dyn PhysicalExpr>>| ParquetSource::new(Arc::new(schema.clone())).with_predicate(conjunction(parts));
        let left = unanswered(&asking(vec![from.clone(), other.clone(), from.clone()]), &schema, &files).expect("a comparison answered");
        assert_eq!(left.to_string(), other.to_string());
        assert!(unanswered(&asking(vec![other.clone()]), &schema, &files).is_none());
        assert!(unanswered(&asking(vec![from.clone()]), &schema, &files).is_none());
        assert!(unanswered(&ParquetSource::new(Arc::new(schema.clone())), &schema, &files).is_none());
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
}
