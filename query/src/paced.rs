//! Joins that give their processor back.
//!
//! The reader's threads are shared by taking turns: a task that has worked
//! for a while lets the next one work, and a question that is ended, because
//! its limit has passed or its asker has gone, is let go of at the end of a
//! turn and no sooner. DataFusion ends a turn by counting the batches that
//! come into a plan, 128 of them a turn, where they are read from a table
//! or passed between threads. That is a measure of the work when each batch
//! that comes in is worked with once.
//!
//! A join works with each batch as many times as it has rows on its other
//! side. A cross join makes one batch for each of them and hands each on, so
//! whatever takes them has all it wants without one more batch being read. A
//! join by nothing but a condition (`a join b on a.x like b.y`), or by a
//! column and a condition as well, sets each row it probes with against
//! every row held for it and hands on nothing while no pair passes: a
//! question of two hundred thousand rows against two million then holds
//! each thread for as long as it runs, minutes, with no turn ending in
//! between.
//!
//! [`PacedJoins`] is the rule that sees to both, last of the rules a plan is
//! made by. What a join hands on is counted as what comes into a plan is
//! (`CooperativeExec` above it), and the rows a join probes with are handed
//! to it by [`PacedExec`]: few enough at a time that it is back for more
//! within [`AIM`], which is learnt from how long it was the last time, and
//! with the thread given up once a turn has lasted [`TURN`]. Rows and their
//! order are as they were; only where one batch ends and the next begins is
//! not.
//!
//! The same rule counts what is handed on by an operator that holds rows
//! and hands them on once it has them all: a sort, groups, a window. None
//! of those reads a batch while it hands its rows on, so one above it that
//! takes them and hands nothing on itself (a window over a sort's rows
//! takes every one of them first) had the thread until the last: twelve
//! seconds for 120 million rows in order, measured.
//!
//! What is left is a step that is not made of batches. The least a join
//! can be handed is one row, set against every row held for it, and a row
//! that meets many times more pairs than the rows before it is worked with
//! once at the size the rows before it had earned. The first rows of an
//! order asked for with a large `LIMIT` or `OFFSET` are put in order in one
//! step, groups are made into columns in one, and so is the table a join
//! probes. All of these are over rows held in memory, so what questions
//! may hold bounds them, and a question in one is ended when the step is.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::error::Result;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::windows::WindowAggExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, ReplaceChildrenOptions};
use futures::{Stream, StreamExt};

/// How long a join is to be away with the rows it was handed.
pub const AIM: Duration = Duration::from_millis(1);

/// How long a turn lasts before the thread is given up. Short: the threads
/// look for what has arrived from the store and for whose time is over
/// once in 61 turns, so that is how often every other question hears of
/// either while joins have every thread.
pub const TURN: Duration = Duration::from_millis(1);

/// The rule: the output counted of each join and of each operator that
/// hands on rows it holds, and the rows a join probes with paced.
#[derive(Debug, Default)]
pub struct PacedJoins;

impl PhysicalOptimizerRule for PacedJoins {
    fn name(&self) -> &str {
        "PacedJoins"
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            // The two that work through pairs without handing anything on. Each probes with its second input.
            let probes = plan.is::<NestedLoopJoinExec>() || plan.is::<HashJoinExec>();
            // Those that hand on rows they hold, reading nothing meanwhile.
            let holds = plan.is::<SortExec>() || plan.is::<AggregateExec>() || plan.is::<WindowAggExec>();
            if !probes && !holds && !plan.is::<CrossJoinExec>() {
                return Ok(Transformed::no(plan));
            }
            let plan = match probes {
                true => {
                    let mut inputs: Vec<Arc<dyn ExecutionPlan>> = plan.children().into_iter().cloned().collect();
                    if inputs.len() == 2 && !inputs[1].is::<PacedExec>() {
                        let probe = inputs[1].clone();
                        inputs[1] = Arc::new(PacedExec::new(probe));
                    }
                    plan.replace_children(inputs, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))?
                }
                false => plan,
            };
            Ok(Transformed::yes(Arc::new(CooperativeExec::new(plan))))
        })
        .map(|plan| plan.data)
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Its input's rows, handed on a few at a time: see the module.
#[derive(Debug)]
pub struct PacedExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl PacedExec {
    pub fn new(input: Arc<dyn ExecutionPlan>) -> PacedExec {
        let properties = input.properties().clone();
        PacedExec { input, properties }
    }
}

impl DisplayAs for PacedExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "PacedExec")
    }
}

impl ExecutionPlan for PacedExec {
    fn name(&self) -> &str {
        "PacedExec"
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
            Some(input) if children.is_empty() => Ok(Arc::new(PacedExec::new(input))),
            _ => Err(datafusion::error::DataFusionError::Internal("PacedExec has one input".to_string())),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        Ok(Box::pin(Paced::new(self.input.execute(partition, context)?)))
    }
}

/// The stream of a [`PacedExec`].
pub(crate) struct Paced {
    input: SendableRecordBatchStream,
    /// What is left of the batch being handed on.
    left: Option<RecordBatch>,
    /// How many rows are handed on next: never more than `most`.
    rows: usize,
    /// The rows of the largest batch that has come in. More than that are
    /// never handed on at once, so more than that is never learnt.
    most: usize,
    /// When rows were last handed on and how many, until they are asked
    /// for again.
    handed: Option<(Instant, usize)>,
    /// When this turn began, as far as is known here.
    turn: Instant,
    /// The task has been away since the stream was last asked: a turn begins.
    away: bool,
}

impl Paced {
    pub(crate) fn new(input: SendableRecordBatchStream) -> Paced {
        // A row at first: nothing is known of the join's other side yet.
        Paced { input, left: None, rows: 1, most: 0, handed: None, turn: Instant::now(), away: true }
    }

    /// How many rows are handed on next, when `rows` were to be, `handed`
    /// were, and they took `took`. Fewer are handed than were to be where a
    /// batch, or what was left of one, held fewer; and what is learnt is of
    /// the rows handed, since it is they that took the time:
    ///
    /// - after a short time, twice as many as were handed, and no fewer
    ///   than were to be: a few rows taken at once say nothing against the
    ///   many that had been earned, and nothing for more than twice
    ///   themselves;
    /// - after a long time, as many as would have taken [`AIM`];
    /// - after about [`AIM`], as many again as were handed.
    ///
    /// Never more than `most`, the largest batch that has come in. Without
    /// that, and counting from `rows`, the number doubled each time a whole
    /// batch was taken at once, past any batch there is: when the rows
    /// then turned slow, six whole batches went by before it was back
    /// under the size of one. Now the first of them is the only one.
    fn learnt(rows: usize, handed: usize, took: Duration, most: usize) -> usize {
        if handed == 0 {
            // A batch of no rows took no time of the join's.
            return rows;
        }
        let next = if took < AIM / 2 {
            rows.max(handed.saturating_mul(2))
        } else if took > AIM * 2 {
            (handed as u128 * AIM.as_nanos() / took.as_nanos()) as usize
        } else {
            handed
        };
        next.clamp(1, most.max(1))
    }
}

impl Stream for Paced {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let now = Instant::now();
        if let Some((at, handed)) = this.handed.take() {
            this.rows = Paced::learnt(this.rows, handed, now.duration_since(at), this.most);
        }
        if std::mem::take(&mut this.away) {
            this.turn = now;
        } else if now.duration_since(this.turn) >= TURN {
            // The thread is given up: the task is asked again after the others that wait.
            this.away = true;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let batch = match this.left.take() {
            Some(batch) => batch,
            None => match this.input.poll_next_unpin(cx) {
                Poll::Ready(Some(Ok(batch))) => {
                    this.most = this.most.max(batch.num_rows());
                    batch
                }
                Poll::Ready(other) => return Poll::Ready(other),
                Poll::Pending => {
                    this.away = true;
                    return Poll::Pending;
                }
            },
        };
        let batch = match batch.num_rows() > this.rows {
            true => {
                this.left = Some(batch.slice(this.rows, batch.num_rows() - this.rows));
                batch.slice(0, this.rows)
            }
            false => batch,
        };
        this.handed = Some((Instant::now(), batch.num_rows()));
        Poll::Ready(Some(Ok(batch)))
    }
}

impl RecordBatchStream for Paced {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Engine, Options, Unanswered, Within};
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

    fn numbers(from: i64, rows: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(from..from + rows))]).unwrap()
    }

    #[test]
    fn how_many_rows_are_handed_on_is_learnt_from_how_long_the_last_took() {
        // As many handed as were to be, of batches of 8192 rows.
        let most = 8192;
        assert_eq!(Paced::learnt(1, 1, Duration::from_micros(10), most), 2);
        assert_eq!(Paced::learnt(2048, 2048, AIM / 3, most), 4096);
        assert_eq!(Paced::learnt(4096, 4096, AIM, most), 4096);
        assert_eq!(Paced::learnt(8192, 8192, AIM * 8, most), 1024);
        assert_eq!(Paced::learnt(3, 3, Duration::from_secs(5), most), 1);
        assert_eq!(Paced::learnt(1, 1, Duration::from_secs(5), most), 1);
        // Never more than the largest batch that has come in, however often rows are taken at once.
        assert_eq!(Paced::learnt(8192, 8192, Duration::ZERO, most), 8192);
        assert_eq!(Paced::learnt(6000, 6000, Duration::ZERO, most), 8192);
        assert_eq!(Paced::learnt(usize::MAX, usize::MAX, Duration::ZERO, most), 8192);
        assert_eq!(Paced::learnt(1, 1, Duration::ZERO, 0), 1);
        // Fewer handed than were to be, as where a batch ends. A few taken at once say nothing of more;
        assert_eq!(Paced::learnt(4096, 10, Duration::ZERO, most), 4096);
        assert_eq!(Paced::learnt(4096, 3000, Duration::ZERO, most), 6000);
        // a few that took long say how few, which is counted from them and not from what was to be handed;
        assert_eq!(Paced::learnt(8192, 100, AIM * 10, most), 10);
        assert_eq!(Paced::learnt(8192, 100, AIM, most), 100);
        // and a batch of no rows says nothing.
        assert_eq!(Paced::learnt(4096, 0, AIM * 10, most), 4096);
    }

    #[tokio::test]
    async fn the_rows_are_the_same_in_the_same_order_however_many_are_handed_on_at_a_time() {
        let batches = vec![numbers(0, 5000), numbers(5000, 0), numbers(5000, 1), numbers(5001, 8192)];
        let schema = batches[0].schema();
        let input = RecordBatchStreamAdapter::new(schema.clone(), futures::stream::iter(batches.into_iter().map(Ok)));
        let mut paced = Paced::new(Box::pin(input));
        assert_eq!(paced.schema(), schema);
        let (mut next, mut sizes) = (0i64, Vec::new());
        while let Some(batch) = paced.next().await {
            let batch = batch.unwrap();
            sizes.push(batch.num_rows());
            for value in batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values() {
                assert_eq!(*value, next);
                next += 1;
            }
        }
        assert_eq!(next, 13193);
        // A row first, then more each time while they are taken at once.
        assert_eq!(sizes[0], 1);
        assert!(sizes.iter().any(|rows| *rows > 1000) && sizes.len() < 100, "{sizes:?}");
    }

    #[test]
    fn rows_that_take_long_are_handed_on_fewer_at_a_time_and_the_thread_is_given_up() {
        let schema = numbers(0, 1).schema();
        let input = RecordBatchStreamAdapter::new(schema, futures::stream::iter((0..4).map(|batch| Ok(numbers(batch * 8192, 8192)))));
        let mut paced = Paced::new(Box::pin(input));
        // Asked by hand, to see each time the thread is given up.
        let (mut sizes, mut given_up, mut rows) = (Vec::new(), 0, 0);
        let nobody = futures::task::noop_waker();
        let mut asked = Context::from_waker(&nobody);
        loop {
            match Pin::new(&mut paced).poll_next(&mut asked) {
                Poll::Ready(Some(batch)) => {
                    let batch = batch.unwrap();
                    rows += batch.num_rows();
                    sizes.push(batch.num_rows());
                    // Each row costs 20 microseconds once there are a few of them.
                    if batch.num_rows() >= 64 {
                        std::thread::sleep(Duration::from_micros(20) * batch.num_rows() as u32);
                    }
                }
                Poll::Ready(None) => break,
                Poll::Pending => given_up += 1,
            }
        }
        assert_eq!(rows, 4 * 8192);
        // Fifty rows take the millisecond: never many times more at once.
        assert!(sizes.iter().all(|rows| *rows <= 512), "{sizes:?}");
        assert!(sizes.iter().filter(|rows| **rows >= 32).count() > sizes.len() / 2, "{sizes:?}");
        // 32,768 rows at 20 microseconds are 650 ms: a turn each millisecond or so, and none without rows handed on.
        assert!((100..=sizes.len()).contains(&given_up), "{given_up} in {sizes:?}");
    }

    #[test]
    fn rows_that_turn_slow_after_many_were_taken_at_once_go_by_whole_no_more_than_once() {
        // Eighty batches taken as fast as they come, then three of which each row costs 20 microseconds.
        let (quick, slow, each) = (80i64, 3i64, 8192i64);
        let schema = numbers(0, 1).schema();
        let input = RecordBatchStreamAdapter::new(schema, futures::stream::iter((0..quick + slow).map(move |batch| Ok(numbers(batch * each, each)))));
        let mut paced = Paced::new(Box::pin(input));
        let nobody = futures::task::noop_waker();
        let mut asked = Context::from_waker(&nobody);
        let (mut rows, mut whole_and_quick, mut whole_and_slow) = (0, 0, 0);
        loop {
            match Pin::new(&mut paced).poll_next(&mut asked) {
                Poll::Ready(Some(batch)) => {
                    let batch = batch.unwrap();
                    // What is handed on next is never more than a batch has held, however many were taken at once.
                    assert!(paced.rows <= each as usize, "{} rows are to be handed on next", paced.rows);
                    let first = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
                    let whole = usize::from(batch.num_rows() == each as usize);
                    rows += batch.num_rows();
                    match first < quick * each {
                        true => whole_and_quick += whole,
                        false => {
                            whole_and_slow += whole;
                            std::thread::sleep(Duration::from_micros(20) * batch.num_rows() as u32);
                        }
                    }
                }
                Poll::Ready(None) => break,
                Poll::Pending => {}
            }
        }
        assert_eq!(rows as i64, (quick + slow) * each);
        // Taken at once, batches went by whole: what was to be handed on had grown to a batch.
        assert!(whole_and_quick > 40, "{whole_and_quick} of {quick} went by whole while they were taken at once");
        // The first slow one is the last that does: its 164 ms say how few to hand on next.
        assert!(whole_and_slow <= 1, "{whole_and_slow} batches went by whole after the rows turned slow");
    }

    fn engine() -> Engine {
        Engine::with_catalog(&[], &Options::default(), None).unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn joins_are_planned_paced_and_answer_as_before() {
        let engine = engine();
        // By a condition alone; by a column and a condition; with no condition.
        let by_condition = "select count(*) as n from generate_series(1, 300) a join generate_series(1, 5000) b on a.value + b.value < 100";
        let by_column = "select count(*) as n from generate_series(1, 3000) a join generate_series(1, 5000) b on a.value % 10 = b.value % 10 and a.value + b.value < 100";
        let crossed = "select sum(a.value + b.value) as n from generate_series(1, 300) a cross join generate_series(1, 5000) b";
        for (sql, join, n) in [(by_condition, "NestedLoopJoinExec", 4851u64), (by_column, "HashJoinExec", 481), (crossed, "CrossJoinExec", 3_976_500_000)] {
            let plan = engine.explain(sql).await.unwrap();
            let lines: Vec<&str> = plan.lines().map(str::trim).collect();
            let at = lines.iter().position(|line| line.starts_with(join)).unwrap_or_else(|| panic!("no {join} in {plan}"));
            assert!(lines[at - 1].starts_with("CooperativeExec"), "{plan}");
            assert_eq!(lines.iter().filter(|line| line.starts_with("PacedExec")).count(), usize::from(join != "CrossJoinExec"), "{plan}");
            let answer = engine.run(sql).await.unwrap().to_json().unwrap();
            assert!(answer.contains(&format!(r#""n":{n}"#)), "{sql}: {answer}");
        }
        // A question with no join has no rows paced.
        let plain = engine.explain("select value % 7 as m, count(*) as n from generate_series(1, 300) group by 1 order by 1").await.unwrap();
        assert!(!plain.contains("PacedExec"), "{plain}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_hands_on_rows_it_holds_is_counted_and_answers_as_before() {
        let engine = engine();
        // Groups, put in order, and a sum over the whole of each of two windows of rows in order.
        let grouped = "select value % 7 as m, count(*) as n from generate_series(1, 300) group by 1 order by 2 desc, 1 limit 1";
        let windowed = "select max(s) as n from (select sum(value) over (partition by value % 2 order by value % 5 rows between unbounded preceding and unbounded following) as s from generate_series(1, 300))";
        for (sql, holders, answer) in [(grouped, &["AggregateExec", "SortExec"][..], r#"{"m":1,"n":43}"#), (windowed, &["SortExec", "WindowAggExec", "AggregateExec"][..], r#"{"n":22650}"#)] {
            let plan = engine.explain(sql).await.unwrap();
            let lines: Vec<&str> = plan.lines().map(str::trim).collect();
            for holder in holders {
                let at: Vec<usize> = lines.iter().enumerate().filter(|(_, line)| line.starts_with(holder)).map(|(at, _)| at).collect();
                assert!(!at.is_empty() && at.iter().all(|at| lines[at - 1].starts_with("CooperativeExec")), "{holder} in {plan}");
            }
            let said = engine.run(sql).await.unwrap().to_json().unwrap();
            assert!(said.contains(answer), "{sql}: {said}");
        }
    }

    /// Whether the join in `plan` says that it keeps the order of the rows
    /// it probes with, its second input's.
    fn keeps_order(plan: &Arc<dyn ExecutionPlan>) -> Option<bool> {
        match plan.is::<HashJoinExec>() || plan.is::<NestedLoopJoinExec>() {
            true => Some(plan.maintains_input_order()[1]),
            false => plan.children().into_iter().find_map(keeps_order),
        }
    }

    /// The plan of `sql` as `ctx` makes it, in words, whether its join
    /// keeps the order of the rows it probes with, and its rows in the
    /// order they come.
    async fn planned(ctx: &datafusion::prelude::SessionContext, sql: &str) -> (String, bool, RecordBatch) {
        let plan = ctx.sql(sql).await.unwrap_or_else(|err| panic!("{sql}: {err}")).create_physical_plan().await.unwrap_or_else(|err| panic!("{sql}: {err}"));
        let rows = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
        let rows = arrow::compute::concat_batches(&plan.schema(), &rows).unwrap();
        let words = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        let keeps = keeps_order(&plan).unwrap_or_else(|| panic!("no join in {words}"));
        (words, keeps, rows)
    }

    /// `rows` by the values of their columns, for rows that come in no
    /// order of their own.
    fn in_order(rows: &RecordBatch) -> RecordBatch {
        let by: Vec<_> = rows.columns().iter().map(|column| arrow::compute::SortColumn { values: column.clone(), options: None }).collect();
        arrow::compute::take_record_batch(rows, &arrow::compute::lexsort_to_indices(&by, None).unwrap()).unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn joins_of_every_kind_answer_row_for_row_as_the_same_plan_does_unpaced() {
        use datafusion::execution::session_state::SessionStateBuilder;
        // Each kind of join, what it may name of its two sides, and how many rows there are of 2000 and
        // 3000 joined where three times the one is twice the other: a thousand pairs.
        let kinds = [
            ("join", "a.value as x, b.value as y", "x, y", 1000),
            ("left join", "a.value as x, b.value as y", "x, y", 2000),
            ("right join", "a.value as x, b.value as y", "x, y", 3000),
            ("full join", "a.value as x, b.value as y", "x, y", 4000),
            ("left semi join", "a.value as x", "x", 1000),
            ("left anti join", "a.value as x", "x", 1000),
            ("right semi join", "b.value as y", "y", 1000),
            ("right anti join", "b.value as y", "y", 2000),
        ];
        // By a column; by a column and a condition besides; by a condition alone.
        let by = [
            ("a.value * 3 = b.value * 2", "HashJoinExec", true),
            ("a.value * 3 = b.value * 2 and (a.value + b.value) % 3 = 0", "HashJoinExec", false),
            ("a.value + b.value < 700 and (a.value * b.value) % 5 = 1", "NestedLoopJoinExec", false),
        ];
        // On one stream of rows, where a plan's rows come in one order whether paced or not: as they
        // come, and put in order. And on four streams, put in order.
        for (streams, ordered) in [(1, false), (1, true), (4, true)] {
            let engine = Engine::with_catalog(&[], &Options { target_partitions: streams, ..Options::default() }, None).unwrap();
            // The same reader without the rule: every other rule, in the same order.
            let state = engine.ctx.state();
            let rules: Vec<_> = state.physical_optimizers().iter().filter(|rule| rule.name() != "PacedJoins").cloned().collect();
            assert_eq!(rules.len() + 1, state.physical_optimizers().len());
            let unpaced = datafusion::prelude::SessionContext::new_with_state(SessionStateBuilder::new_from_existing(state).with_physical_optimizer_rules(rules).build());
            for (kind, columns, order, pairs) in kinds {
                for (on, join, counted) in by {
                    let sql = format!("select {columns} from generate_series(1, 2000) a {kind} generate_series(1, 3000) b on {on}{}", if ordered { format!(" order by {order}") } else { String::new() });
                    let (plan, keeps, rows) = planned(&engine.ctx, &sql).await;
                    let (plain, kept, same) = planned(&unpaced, &sql).await;
                    assert_eq!(keeps, kept, "{sql}");
                    // The same plan but for what the rule puts in: the join's second input paced, and
                    // what holds rows counted.
                    let without = |plan: &str| plan.lines().map(str::trim).filter(|line| !line.starts_with("PacedExec") && !line.starts_with("CooperativeExec")).map(str::to_string).collect::<Vec<_>>();
                    assert!(plan.contains(join) && plan.lines().filter(|line| line.trim().starts_with("PacedExec")).count() == 1 && !plain.contains("PacedExec"), "{sql}:\n{plan}\n{plain}");
                    assert_eq!(without(&plan), without(&plain), "{sql}");
                    assert!(rows.num_rows() > 0 && (!counted || rows.num_rows() == pairs), "{sql}: {} rows", rows.num_rows());
                    // Row for row as they come, where the question puts them in order or the join says
                    // that it keeps the order of the rows it probes with. Where it says that it does
                    // not (a join by a condition alone, which sets a batch of those rows against the
                    // rows it holds; a full join by a column, which hands on a batch's rows that met
                    // none after those that met some) the order its rows come in depends on where the
                    // batches end, without the rule as with it: those are compared as the same rows.
                    let (rows, same) = match ordered || keeps {
                        true => (rows, same),
                        false => (in_order(&rows), in_order(&same)),
                    };
                    assert!(rows == same, "{sql} on {streams}: {} rows paced and {} unpaced, or the same rows in another order", rows.num_rows(), same.num_rows());
                }
            }
            // A mark join has no words of its own in SQL: it is what a subquery beside another
            // condition is planned as, each row of the one side marked for whether it met any.
            for on in ["a.value * 3 = b.value * 2", "a.value * 3 = b.value * 2 and (a.value + b.value) % 3 = 0"] {
                let sql = format!("select a.value as x from generate_series(1, 2000) a where a.value % 7 = 0 or exists (select 1 from generate_series(1, 3000) b where {on}) order by x");
                let (plan, _, rows) = planned(&engine.ctx, &sql).await;
                let (plain, _, same) = planned(&unpaced, &sql).await;
                assert!(plan.contains("Mark") && plan.lines().filter(|line| line.trim().starts_with("PacedExec")).count() == 1 && !plain.contains("PacedExec"), "{sql}:\n{plan}\n{plain}");
                assert!(rows.num_rows() > 285 && rows == same, "{sql} on {streams}: {} rows paced and {} unpaced", rows.num_rows(), same.num_rows());
            }
        }
    }

    /// The tasks alive on this runtime, the one that asks among them.
    fn tasks() -> usize {
        tokio::runtime::Handle::current().metrics().num_alive_tasks()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_join_that_hands_nothing_on_is_ended_when_its_limit_passes() {
        let engine = Arc::new(engine());
        let before = tasks();
        // Forty thousand million pairs, of which none passes: minutes on two threads.
        for sql in [
            "select count(*) as n from generate_series(1, 20000) a join generate_series(1, 2000000) b on a.value + b.value < 0",
            "select count(*) as n from generate_series(1, 200000) a join generate_series(1, 200000) b on a.value % 2 = b.value % 2 and a.value + b.value < 0",
        ] {
            let began = Instant::now();
            let asked = {
                let (engine, sql) = (engine.clone(), sql.to_string());
                tokio::spawn(async move { engine.run_within(&sql, Within { time: Some(Duration::from_millis(400)), ..Within::default() }).await })
            };
            let told = tokio::time::timeout(Duration::from_secs(20), asked).await.expect("told within 20 s").unwrap();
            assert!(matches!(told, Err(Unanswered::Time(_))), "{sql}: {:?}", told.map(|_| ()));
            let told_after = began.elapsed();
            assert!(told_after < Duration::from_millis(1400), "{sql}: told after {told_after:?}");
            // And its tasks are gone, the threads with them.
            while tasks() > before {
                assert!(began.elapsed() < told_after + Duration::from_secs(1), "{sql}: {} tasks more than before, {:?} after the limit was told", tasks() - before, began.elapsed() - told_after);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
}
