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
//! made by. What a cross join hands on is counted as what comes into a plan
//! is (`CooperativeExec` above it). The rows a join probes with are handed
//! to it by [`PacedExec`], and what it hands on is taken by [`TurnExec`]:
//! between them they know when the join comes to a stop, which is where it
//! hands rows on or comes back for more, and at a stop the thread is given
//! up once the turn has lasted [`TURN`]. The join is handed few enough rows
//! at a time that it goes no longer than [`AIM`] without a stop, which is
//! learnt from the longest it went the last time. Rows and their order are
//! as they were; only where one batch ends and the next begins is not.
//!
//! So a join that hands rows on as it goes is handed whole batches: it
//! stops with each batch it hands on. And one that hands nothing on is
//! handed a row or a few, since with them it stops only when it comes back
//! for more. That costs it: DataFusion's join by a condition alone sets
//! each held row against a whole batch in one pass over the batch, but
//! given fewer than an eleventh of a batch's rows (745 of 8192) it makes
//! every pair as rows of its own first, at two and a half times the work a
//! pair where every pair passes and seven and a half times where none does
//! (measured, 100,000 rows a side). Before the stops were known from above the join,
//! all the time a join was away with its rows was taken for time without a
//! stop, and a join whose every pair passes was handed one row at a time:
//! 11.4 s for what takes 4.6 s. Where a pass of 745 rows would be no long
//! turn ([`PASS`], by what a row took), that many are handed and not fewer.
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

use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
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

/// How long a join is to go without a stop with the rows it was handed: a
/// stop is where it hands rows on or comes back for more.
pub const AIM: Duration = Duration::from_millis(1);

/// How long a turn lasts before the thread is given up. Short: the threads
/// look for what has arrived from the store and for whose time is over
/// once in 61 turns, so that is how often every other question hears of
/// either while joins have every thread.
pub const TURN: Duration = Duration::from_millis(1);

/// How long a join may go with as many rows as it takes in one pass over
/// them, where fewer would have it make every pair as rows of its own
/// first: see the module.
pub const PASS: Duration = Duration::from_millis(20);

/// What the two ends of a join know between them of one of its partitions:
/// the stream that hands it the rows it probes with ([`Paced`]) and the
/// stream that takes what it hands on ([`Turned`]). One task asks both, so
/// nothing waits for the other here.
#[derive(Debug)]
struct Pace {
    /// When this turn began, as far as is known here.
    turn: Instant,
    /// The task has been away since either end was last asked: a turn begins.
    away: bool,
    /// When the join last came to a stop: it was handed rows, or it handed
    /// rows on, or it asked for more.
    stopped: Instant,
    /// The longest it has gone without one since it was last handed rows.
    longest: Duration,
    /// There is a stream above the join that says when it hands rows on.
    seen: bool,
}

impl Pace {
    fn new(seen: bool) -> Pace {
        let now = Instant::now();
        Pace { turn: now, away: true, stopped: now, longest: Duration::ZERO, seen }
    }

    /// The join has come to a stop.
    fn stop(&mut self, now: Instant) {
        self.longest = self.longest.max(now.saturating_duration_since(self.stopped));
        self.stopped = now;
    }
}

/// The [`Pace`] of each partition of one join, for its two ends to find.
#[derive(Debug, Default)]
pub struct Paces(Mutex<HashMap<usize, Arc<Mutex<Pace>>>>);

fn held<T>(lock: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The rule: the rows a join probes with paced and its turn ended by the
/// clock where it hands rows on, and the output counted of a cross join
/// and of each operator that hands on rows it holds.
#[derive(Debug, Default)]
pub struct PacedJoins;

impl PhysicalOptimizerRule for PacedJoins {
    fn name(&self) -> &str {
        "PacedJoins"
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        // A join by a condition alone sets each held row against the whole of a batch it was handed, in one
        // pass over the batch, unless the batch has fewer rows than this (745 of 8192): then it makes every
        // pair as rows of its own first, at two and a half to eight times the work a pair (DataFusion 56,
        // `NestedLoopJoinStream::process_probe_batch`).
        let whole_pass = config.execution.batch_size.get() / 11 + 1;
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
                    // Paced already, by this rule: as it is.
                    if inputs.len() != 2 || inputs[1].is::<PacedExec>() {
                        return Ok(Transformed::no(plan));
                    }
                    let paces = Arc::new(Paces::default());
                    let floor = if plan.is::<NestedLoopJoinExec>() { whole_pass } else { 1 };
                    let probe = inputs[1].clone();
                    inputs[1] = Arc::new(PacedExec::new(probe, paces.clone(), floor));
                    let plan = plan.replace_children(inputs, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))?;
                    Arc::new(TurnExec::new(plan, paces)) as Arc<dyn ExecutionPlan>
                }
                // What it hands on is counted as what comes into a plan is.
                false => Arc::new(CooperativeExec::new(plan)),
            };
            Ok(Transformed::yes(plan))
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
    /// Where the stream above the join says when it hands rows on.
    paces: Arc<Paces>,
    /// The fewest rows the join above takes in one pass over them.
    floor: usize,
}

impl PacedExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, paces: Arc<Paces>, floor: usize) -> PacedExec {
        let properties = input.properties().clone();
        PacedExec { input, properties, paces, floor }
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
            Some(input) if children.is_empty() => Ok(Arc::new(PacedExec::new(input, self.paces.clone(), self.floor))),
            _ => Err(datafusion::error::DataFusionError::Internal("PacedExec has one input".to_string())),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        // The pace the stream above the join made for this partition, or one of this stream's own.
        let pace = held(&self.paces.0).get(&partition).cloned().unwrap_or_else(|| Arc::new(Mutex::new(Pace::new(false))));
        Ok(Box::pin(Paced::with(self.input.execute(partition, context)?, pace, self.floor)))
    }
}

/// A join whose turn is ended by the clock where it hands rows on, and
/// which says each time it does: see the module.
#[derive(Debug)]
pub struct TurnExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
    paces: Arc<Paces>,
}

impl TurnExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, paces: Arc<Paces>) -> TurnExec {
        let properties = input.properties().clone();
        TurnExec { input, properties, paces }
    }
}

impl DisplayAs for TurnExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TurnExec")
    }
}

impl ExecutionPlan for TurnExec {
    fn name(&self) -> &str {
        "TurnExec"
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
            Some(input) if children.is_empty() => Ok(Arc::new(TurnExec::new(input, self.paces.clone()))),
            _ => Err(datafusion::error::DataFusionError::Internal("TurnExec has one input".to_string())),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        // A join takes room as it is asked for its stream, on each thread, and many joins one after another
        // with no stop between them.
        if crate::whose::is_over() {
            return Err(datafusion::error::DataFusionError::ResourcesExhausted("the question was given up".to_string()));
        }
        // Made before the join is asked for its stream, which asks for the stream of the rows it probes with.
        let pace = Arc::new(Mutex::new(Pace::new(true)));
        held(&self.paces.0).insert(partition, pace.clone());
        Ok(Box::pin(Turned { input: self.input.execute(partition, context)?, pace, kept: None }))
    }
}

/// The stream of a [`TurnExec`].
struct Turned {
    input: SendableRecordBatchStream,
    pace: Arc<Mutex<Pace>>,
    /// Rows the join handed on as its turn ended: handed on when the next begins.
    kept: Option<RecordBatch>,
}

impl Stream for Turned {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let began = Instant::now();
        {
            let mut pace = held(&this.pace);
            if std::mem::take(&mut pace.away) {
                pace.turn = began;
            }
            // What takes the join's rows had the time since it was last here.
            pace.stopped = began;
        }
        if let Some(batch) = this.kept.take() {
            return Poll::Ready(Some(Ok(batch)));
        }
        let handed = this.input.poll_next_unpin(cx);
        let now = Instant::now();
        let mut pace = held(&this.pace);
        pace.stop(now);
        match handed {
            Poll::Ready(Some(Ok(batch))) if now.duration_since(pace.turn) >= TURN => {
                // The thread is given up: the task is asked again after the others that wait.
                pace.away = true;
                this.kept = Some(batch);
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Poll::Pending => {
                pace.away = true;
                Poll::Pending
            }
            other => other,
        }
    }
}

impl RecordBatchStream for Turned {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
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
    /// The turn, and when the join last came to a stop.
    pace: Arc<Mutex<Pace>>,
    /// The fewest rows the join takes in one pass over them.
    floor: usize,
    /// How long the join went with one row, the last time it was learnt.
    a_row: Option<Duration>,
}

impl Paced {
    #[cfg(test)]
    pub(crate) fn new(input: SendableRecordBatchStream) -> Paced {
        Paced::with(input, Arc::new(Mutex::new(Pace::new(false))), 1)
    }

    fn with(input: SendableRecordBatchStream, pace: Arc<Mutex<Pace>>, floor: usize) -> Paced {
        // A row at first: nothing is known of the join's other side yet.
        Paced { input, left: None, rows: 1, most: 0, handed: None, pace, floor, a_row: None }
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

    /// How many rows are handed on at once, when `rows` were learnt: those,
    /// or `floor`, as many as the join takes in one pass over them, where
    /// that is more and by what a row took the last time (`a_row`) would
    /// take no longer than [`PASS`]. What a row took is of the join making
    /// every pair as rows, which is the longer way: so this is on the side
    /// of a short turn.
    fn at_once(rows: usize, floor: usize, a_row: Option<Duration>) -> usize {
        match a_row {
            Some(a_row) if rows < floor && a_row.saturating_mul(floor as u32) <= PASS => floor,
            _ => rows,
        }
    }
}

impl Stream for Paced {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let now = Instant::now();
        {
            let mut pace = held(&this.pace);
            if let Some((at, handed)) = this.handed.take() {
                // How long the join went without a stop with them: all the time it had them, unless a stream
                // above it says when it handed rows on.
                let took = match pace.seen {
                    true => {
                        pace.stop(now);
                        pace.longest
                    }
                    false => now.duration_since(at),
                };
                this.rows = Paced::learnt(this.rows, handed, took, this.most);
                if handed > 0 {
                    this.a_row = Some(took / handed as u32);
                }
            }
            if std::mem::take(&mut pace.away) {
                pace.turn = now;
            } else if now.duration_since(pace.turn) >= TURN {
                // The thread is given up: the task is asked again after the others that wait.
                pace.away = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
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
                    held(&this.pace).away = true;
                    return Poll::Pending;
                }
            },
        };
        let rows = Paced::at_once(this.rows, this.floor, this.a_row);
        let batch = match batch.num_rows() > rows {
            true => {
                this.left = Some(batch.slice(rows, batch.num_rows() - rows));
                batch.slice(0, rows)
            }
            false => batch,
        };
        let at = Instant::now();
        this.handed = Some((at, batch.num_rows()));
        let mut pace = held(&this.pace);
        pace.stopped = at;
        pace.longest = Duration::ZERO;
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

    /// Asks `paced` until it ends or has handed on `most` batches, the join's part played by `with`, which is
    /// given each batch handed on: how many batches went by whole, of `each` rows, and how many rows in all.
    fn handed_whole(paced: &mut Paced, each: usize, most: usize, mut with: impl FnMut(&RecordBatch)) -> (usize, usize) {
        let nobody = futures::task::noop_waker();
        let mut asked = Context::from_waker(&nobody);
        let (mut whole, mut rows, mut handed) = (0, 0, 0);
        while handed < most {
            match Pin::new(&mut *paced).poll_next(&mut asked) {
                Poll::Ready(Some(batch)) => {
                    let batch = batch.unwrap();
                    whole += usize::from(batch.num_rows() == each);
                    rows += batch.num_rows();
                    handed += 1;
                    with(&batch);
                }
                Poll::Ready(None) => break,
                Poll::Pending => {}
            }
        }
        (whole, rows)
    }

    /// A join that is away four milliseconds or more with whatever it is handed, and of which a stop is said
    /// for every fifth of a millisecond of that, as of one that hands rows on with a stream above it to say
    /// so: `batches` of 8192 rows asked through until they end, or 200 pieces have been handed on (a few rows
    /// at a time it would be at it for minutes).
    ///
    /// The join's part is one sleep, and then its stops said by their instants, a fifth of a millisecond
    /// apart from when it was handed the rows until now. It is not twenty sleeps of a fifth of a millisecond
    /// with a stop said after each: how long such a sleep lasts is the machine's to say, beside other work
    /// several milliseconds at times, and then it is the machine that went long without a stop and the pieces
    /// are cut for it. A sleep that lasts longer than four milliseconds is only a join longer away.
    ///
    /// What is left to the clock is the moment between the last stop and `Paced` looking at it. So each piece
    /// is judged by when the next rows were here, which is no sooner than `Paced` looked: where that was
    /// within half of [`AIM`] of the last stop, as many rows are to be handed next as a short time earns
    /// ([`Paced::learnt`]) however long the join was away, and that is held here of every such piece. Where it
    /// was later the piece is counted as one the clock ran late with, and nothing is held of it.
    ///
    /// The batches that went by whole, the rows, the pieces, and the pieces judged with the clock on time.
    fn stopping_as_it_goes(batches: i64) -> (usize, usize, usize, usize) {
        let each = 8192;
        let input = RecordBatchStreamAdapter::new(numbers(0, 1).schema(), futures::stream::iter((0..batches).map(|batch| Ok(numbers(batch * 8192, 8192)))));
        let pace = Arc::new(Mutex::new(Pace::new(true)));
        let mut paced = Paced::with(Box::pin(input), pace.clone(), 1);
        let nobody = futures::task::noop_waker();
        let mut asked = Context::from_waker(&nobody);
        let (mut whole, mut rows, mut pieces, mut on_time) = (0, 0, 0, 0);
        // Of the piece the join has: its rows, how many were to be handed, when it was handed them, and the
        // last of its stops.
        let mut last: Option<(usize, usize, Instant, Instant)> = None;
        while pieces < 200 {
            let batch = match Pin::new(&mut paced).poll_next(&mut asked) {
                Poll::Ready(Some(batch)) => batch.unwrap(),
                Poll::Ready(None) => break,
                Poll::Pending => continue,
            };
            let here = Instant::now();
            if let Some((handed, were, began, stopped)) = last.take() {
                let away = here.duration_since(began);
                assert!(away >= Duration::from_millis(4), "the join was away {away:?}");
                if here.duration_since(stopped) < AIM / 2 {
                    on_time += 1;
                    let earned = Paced::learnt(were, handed, Duration::ZERO, each);
                    assert_eq!(paced.rows, earned, "rows to hand on after {handed} of {were}, with which the join was away {away:?} and stopped as it went");
                }
            }
            whole += usize::from(batch.num_rows() == each);
            rows += batch.num_rows();
            pieces += 1;
            let began = held(&pace).stopped;
            std::thread::sleep(Duration::from_millis(4));
            let stopped = Instant::now();
            let mut stop = began + Duration::from_micros(200);
            while stop < stopped {
                held(&pace).stop(stop);
                stop += Duration::from_micros(200);
            }
            held(&pace).stop(stopped);
            last = Some((batch.num_rows(), paced.rows, began, stopped));
        }
        (whole, rows, pieces, on_time)
    }

    #[test]
    fn a_join_that_stops_as_it_goes_is_handed_whole_batches_however_long_it_is_away() {
        let batches = |n: i64| RecordBatchStreamAdapter::new(numbers(0, 1).schema(), futures::stream::iter((0..n).map(|batch| Ok(numbers(batch * 8192, 8192)))));
        // Each piece the clock was on time with is held to the rule where it is handed on, and some piece
        // was: with none there is nothing here to say that the join was handed what it had earned.
        let (whole, rows, pieces, on_time) = stopping_as_it_goes(40);
        assert!(on_time > 0, "the clock ran late with each of {pieces} pieces");
        // And with the clock on time throughout, what the rule comes to: the rows double from one to a batch
        // within the first batch, which is thirteen pieces and its last row, and the other 39 go by whole.
        if on_time + 1 == pieces {
            assert_eq!((whole, rows, pieces), (39, 40 * 8192, 53));
        }
        // The same join with no word of its stops: all the time it is away is taken for time without one, and
        // it is handed a few rows at a time. No batch of 8192 takes it less than half of AIM.
        let mut paced = Paced::new(Box::pin(batches(3)));
        let (whole, rows) = handed_whole(&mut paced, 8192, usize::MAX, |batch| std::thread::sleep(Duration::from_micros(500) * (1 + batch.num_rows() as u32 / 1024)));
        assert_eq!((whole, rows), (0, 3 * 8192));
    }

    #[test]
    fn rows_short_of_a_pass_are_made_up_to_one_where_that_is_no_long_turn() {
        let floor = 745;
        // A row took ten millionths of a second: 745 of them are 7.45 ms, and are handed and not 8.
        assert_eq!(Paced::at_once(8, floor, Some(Duration::from_micros(10))), floor);
        assert_eq!(Paced::at_once(1, floor, Some(PASS / floor as u32)), floor);
        // A row took a tenth of a millisecond: 745 are too long a turn, and what was learnt stands.
        assert_eq!(Paced::at_once(8, floor, Some(Duration::from_micros(100))), 8);
        // Nothing is known of a row yet, or more than a pass was learnt, or the join has no such pass (a join by a column).
        assert_eq!(Paced::at_once(1, floor, None), 1);
        assert_eq!(Paced::at_once(4096, floor, Some(Duration::from_micros(10))), 4096);
        assert_eq!(Paced::at_once(8, 1, Some(Duration::from_micros(10))), 8);
    }

    #[test]
    fn a_join_that_hands_rows_on_gives_the_thread_up_by_the_clock_and_no_row_is_lost() {
        let input = RecordBatchStreamAdapter::new(numbers(0, 1).schema(), futures::stream::iter((0..8).map(|batch| Ok(numbers(batch * 100, 100)))));
        let mut turned = Turned { input: Box::pin(input), pace: Arc::new(Mutex::new(Pace::new(true))), kept: None };
        let nobody = futures::task::noop_waker();
        let mut asked = Context::from_waker(&nobody);
        let (mut next, mut given_up) = (0i64, 0);
        loop {
            match Pin::new(&mut turned).poll_next(&mut asked) {
                Poll::Ready(Some(batch)) => {
                    for value in batch.unwrap().column(0).as_any().downcast_ref::<Int64Array>().unwrap().values() {
                        assert_eq!(*value, next);
                        next += 1;
                    }
                    // What takes the rows is as long with them as a turn lasts.
                    std::thread::sleep(TURN);
                }
                Poll::Ready(None) => break,
                Poll::Pending => given_up += 1,
            }
        }
        assert_eq!(next, 800);
        // Each batch that came with the turn over was kept until the next turn: every other one, about.
        assert!((2..=8).contains(&given_up), "the thread was given up {given_up} times over 8 batches");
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
            // A cross join's output is counted; the two that probe have their turn ended by the clock above them
            // and the rows they probe with paced below.
            assert!(lines[at - 1].starts_with(if join == "CrossJoinExec" { "CooperativeExec" } else { "TurnExec" }), "{plan}");
            assert_eq!(lines.iter().filter(|line| line.starts_with("PacedExec")).count(), usize::from(join != "CrossJoinExec"), "{plan}");
            assert_eq!(lines.iter().filter(|line| line.starts_with("TurnExec")).count(), usize::from(join != "CrossJoinExec"), "{plan}");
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
                    let without = |plan: &str| plan.lines().map(str::trim).filter(|line| !line.starts_with("PacedExec") && !line.starts_with("TurnExec") && !line.starts_with("CooperativeExec")).map(str::to_string).collect::<Vec<_>>();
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
