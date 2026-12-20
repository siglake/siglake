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
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, FileSource, ParquetSource};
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
            let Some(sort) = node.downcast_ref::<SortExec>().filter(|sort| sort.fetch().is_some()) else { return Ok(Transformed::no(node)) };
            let first = sort.expr().first();
            let key = first.expr.downcast_ref::<Column>().map(Column::index);
            let input = soon(sort.input().clone(), key, first.options.descending)?;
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
/// rows that are last by it.
fn soon(node: Arc<dyn ExecutionPlan>, key: Option<usize>, latest: bool) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(scan) = node.downcast_ref::<DataSourceExec>() {
        return Ok(settled(scan, key, latest).unwrap_or(node));
    }
    // Where the key is among the columns of what is under the node, and
    // the node as it is to be.
    let (below, told): (Option<usize>, Option<Arc<dyn ExecutionPlan>>) = if let Some(filter) = node.downcast_ref::<FilterExec>() {
        let below = match filter.projection() {
            Some(kept) => key.and_then(|at| kept.get(at).copied()),
            None => key,
        };
        // A batch of one row is a batch of whatever the filter keeps of
        // what it is given: no row waits for another, and no batch is cut
        // up. A filter that stops at a count of its own is left as it is.
        let told = match filter.batch_size() != 1 && node.fetch().is_none() {
            true => Some(Arc::new(filter.with_batch_size(1)?) as Arc<dyn ExecutionPlan>),
            false => None,
        };
        (below, told)
    } else if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
        // The key is followed where it is a column handed on as it is.
        (key.and_then(|at| projection.expr().get(at)).and_then(|of| of.expr.downcast_ref::<Column>()).map(Column::index), None)
    } else if node.is::<CooperativeExec>() || node.is::<CoalescePartitionsExec>() || node.is::<RepartitionExec>() || node.is::<UnionExec>() {
        (key, None)
    } else {
        return Ok(node);
    };
    let node = told.unwrap_or(node);
    let under = node.children().into_iter().map(|child| soon(child.clone(), below, latest)).collect::<Result<Vec<_>>>()?;
    replace_children_if_necessary(node, under)
}

/// `scan` as a sort that keeps a few rows wants it, when it is a scan of a
/// table's row groups: without the comparisons of time that the times of
/// its row groups answer, and, where the column `key` of what it gives is
/// the table's time, read as the table has it, with its row groups in the
/// order of their times.
fn settled(scan: &DataSourceExec, key: Option<usize>, latest: bool) -> Option<Arc<dyn ExecutionPlan>> {
    let (config, source) = scan.downcast_to_file_source::<ParquetSource>()?;
    let files: Vec<PartitionedFile> = config.file_groups.iter().flat_map(FileGroup::iter).cloned().collect();
    let asked = unanswered(source, config.file_schema(), &files);
    // A table's scan is given each row group with its times beside it.
    let by_time = by_time(source, key).is_some() && files.iter().any(|file| file.extension::<Times>().is_some());
    if asked.is_none() && !by_time {
        return None;
    }
    let mut told = FileScanConfigBuilder::from(config.clone());
    if let Some(asked) = asked {
        told = told.with_source(Arc::new(source.with_predicate(asked)));
    }
    if by_time {
        let processors = std::thread::available_parallelism().map_or(8, |n| n.get());
        let streams = streams_for_a_few(config.file_groups.len(), files.len(), processors);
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

/// How many streams read a scan under a sort that keeps a few rows by the
/// table's time: of the `streams` the scan was planned with, for its
/// `row_groups`, on a machine of `processors`.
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
/// What was measured, a later asking on sixteen processors with nothing of
/// the data kept, by 128 streams (a stream for each row group, up to 128)
/// and by 32:
///
/// * 41 row groups, 35 of which reach as late as the hundredth row, a
///   rare word in a billion rows: 217 ms by a stream each, 253 ms by 32
///   streams, 321 ms by 16.
/// * 57 row groups and more, as far as 209, of three tables of ten billion
///   rows: 32 streams were the faster for every question asked, of a common
///   word (525 ms to 379 of 57 row groups, 866 to 393 of 150) and of a
///   rare one (501 to 448 of 71), and read a half to a fifth of the bytes.
/// * Held to eight processors, 16 streams, 32 and a stream each came in
///   the same order as on sixteen: what a stream waits for is the store,
///   and a machine of fewer processors wants no fewer streams.
///
/// So such a scan has [`FEW_STREAMS`], or two a processor where that is
/// more: nothing was measured on more than sixteen processors, and there
/// it is the two a processor that read a table as fast as its processors
/// decode it. And a scan of no more than half as many row groups again
/// has the streams it was planned with, which is the plan it had before
/// there was this rule. Between 41 row groups and 57 nothing was measured:
/// half as many again is a count between the two and no more than that.
fn streams_for_a_few(streams: usize, row_groups: usize, processors: usize) -> usize {
    let few = FEW_STREAMS.max(2 * processors);
    let wanted = if row_groups <= few + few / 2 { streams } else { streams.min(few) };
    wanted.max(1)
}

/// The streams of a scan under a sort that keeps a few rows, on a machine
/// of sixteen processors or fewer. See [`streams_for_a_few`].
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
        let dir = std::env::temp_dir().join(format!("siglake-soon-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (at, store, mut table) = made(&dir, "logs").await;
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
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_scan_for_a_few_rows_has_few_streams_unless_its_row_groups_are_few_more() {
        // Thirty-two, or two a processor where that is more.
        assert_eq!(streams_for_a_few(128, 1_000, 16), 32);
        assert_eq!(streams_for_a_few(128, 1_000, 8), 32);
        assert_eq!(streams_for_a_few(128, 1_000, 1), 32);
        assert_eq!(streams_for_a_few(128, 1_000, 24), 48);
        // Half as many row groups again keep the streams of the plan, and one more do not.
        assert_eq!(streams_for_a_few(41, 41, 16), 41);
        assert_eq!(streams_for_a_few(48, 48, 16), 48);
        assert_eq!(streams_for_a_few(49, 49, 16), 32);
        assert_eq!((streams_for_a_few(72, 72, 24), streams_for_a_few(73, 73, 24)), (72, 48));
        // A scan with fewer streams keeps them, and one is the least.
        assert_eq!(streams_for_a_few(3, 1_000, 16), 3);
        assert_eq!(streams_for_a_few(3, 41, 16), 3);
        assert_eq!((streams_for_a_few(128, 1_000, 0), streams_for_a_few(0, 16, 16), streams_for_a_few(0, 1_000, 16)), (32, 1, 1));
        // Of half as many row groups again as the few, and of any fewer, a
        // scan has the streams it was planned with, whatever they are.
        for processors in [1, 8, 16, 24, 64] {
            let few = streams_for_a_few(usize::MAX, usize::MAX, processors);
            assert_eq!(few, 32_usize.max(2 * processors));
            for row_groups in 0..=few + few / 2 {
                for planned in [1, 5, few, row_groups.max(1), 128, 1_000] {
                    assert_eq!(streams_for_a_few(planned, row_groups, processors), planned, "{row_groups} row groups, {planned} streams, {processors} processors");
                }
            }
            assert_eq!(streams_for_a_few(few + few / 2 + 1, few + few / 2 + 1, processors), few);
            assert_eq!(streams_for_a_few(5, few + few / 2 + 1, processors), 5);
        }
    }

    /// How many streams each scan of `plan` has, as the plan says it.
    fn streams_of(plan: &str) -> Vec<usize> {
        let said = plan.lines().filter(|line| line.contains("DataSourceExec")).map(|line| line.split_once("file_groups={").expect("a scan's file groups").1);
        said.map(|groups| groups.split_once(" group").expect("how many groups").0.parse().expect("a count of groups")).collect()
    }

    /// A file of eight row groups for each stream a scan for a few rows
    /// has, and a scan told to read it by as many streams as it has row
    /// groups. Every stream begins a row group before the sort has said
    /// anything: with a stream a row group the whole file was read for the
    /// five latest rows, which the last row group holds. The plan has the
    /// few streams, and under half the file is read.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_latest_rows_are_not_looked_for_by_a_stream_for_every_row_group() {
        let processors = std::thread::available_parallelism().map_or(8, |n| n.get());
        let few = streams_for_a_few(usize::MAX, usize::MAX, processors);
        let row_groups = 8 * few;
        let rows = 50 * row_groups;
        let dir = std::env::temp_dir().join(format!("siglake-soon-streams-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (at, store, mut table) = made(&dir, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, rows, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let options = Options { scan_partitions: row_groups, ..Options::default() };
        let chosen = |row: &usize| noise(*row, 2_400).contains("abc");
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let holds = "log_attributes['prompt'] like '%abc%'";

        let (_, every) = asked_with(&at, "logs", &format!("select count(*) as n from logs where {holds}"), &options).await;
        let every = every["bytes"].as_u64().unwrap();
        let latest: Vec<i64> = (0..rows).rev().filter(chosen).take(5).map(time).collect();
        assert!(latest[4] > time(rows - 50), "the five latest are in the last row group");
        let sql = format!("select timestamp_ns from logs where {holds} order by timestamp_ns desc limit 5");
        let (found, took) = asked_with(&at, "logs", &sql, &options).await;
        let found: Vec<i64> = serde_json::from_str::<serde_json::Value>(&found).unwrap().as_array().unwrap().iter().map(|row| row["timestamp_ns"].as_i64().unwrap()).collect();
        assert_eq!(found, latest);
        let bytes = took["bytes"].as_u64().unwrap();
        assert!(bytes * 2 < every, "{bytes} bytes read by {row_groups} streams told of, {every} for every row");
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), at.clone())], &options, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let plan = engine.explain(&sql).await.unwrap();
        assert_eq!(streams_of(&plan), [few], "{row_groups} row groups: {plan}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The streams of a scan, as its plan says them, by its row groups.
    /// Under a sort that keeps the five latest rows or the five earliest:
    /// a stream for each of half as many row groups again as the few, and
    /// the few for one row group more. Under a sort that keeps every row,
    /// and under none, the streams the scan was told of. And the five rows
    /// are the same by either count of streams.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_for_a_few_rows_has_a_stream_for_each_of_few_more_row_groups() {
        let processors = std::thread::available_parallelism().map_or(8, |n| n.get());
        let few = streams_for_a_few(usize::MAX, usize::MAX, processors);
        let chosen = |row: &usize| noise(*row, 2_400).contains("abc");
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let holds = "log_attributes['prompt'] like '%abc%'";
        for (row_groups, streams) in [(few + few / 2, few + few / 2), (few + few / 2 + 1, few)] {
            let rows = 50 * row_groups;
            let dir = std::env::temp_dir().join(format!("siglake-soon-few-more-{}-{row_groups}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let (at, store, mut table) = made(&dir, "logs").await;
            put_as(&store, &mut table, "f0", &records(0, rows, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
            let options = Options { scan_partitions: 4 * few, ..Options::default() };
            let engine = crate::Engine::with_catalog(&[("logs".to_string(), at.clone())], &options, None).unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            for order in ["desc", "asc"] {
                let sql = format!("select timestamp_ns from logs where {holds} order by timestamp_ns {order} limit 5");
                let plan = engine.explain(&sql).await.unwrap();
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
            for sql in [format!("select timestamp_ns from logs where {holds} order by timestamp_ns desc"), format!("select timestamp_ns from logs where {holds}")] {
                let plan = engine.explain(&sql).await.unwrap();
                assert_eq!(streams_of(&plan), [row_groups], "{sql}: {plan}");
            }
            // Told of fewer streams than the few, a scan has those under any sort.
            let options = Options { scan_partitions: 5, ..Options::default() };
            let engine = crate::Engine::with_catalog(&[("logs".to_string(), at.clone())], &options, None).unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            for sql in [format!("select timestamp_ns from logs where {holds} order by timestamp_ns desc limit 5"), format!("select timestamp_ns from logs where {holds}")] {
                let plan = engine.explain(&sql).await.unwrap();
                assert_eq!(streams_of(&plan), [5], "{sql}: {plan}");
            }
            let _ = std::fs::remove_dir_all(&dir);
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
        let dir = std::env::temp_dir().join(format!("siglake-soon-range-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (at, store, mut table) = made(&dir, "logs").await;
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
        let _ = std::fs::remove_dir_all(&dir);
    }
}
