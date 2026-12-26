//! A grouping's table is asked for before it grows, and its groups before they
//! are written out.
//!
//! A grouping by a column of many values is shared out among the threads, by
//! what the keys hash to: so the tables of all of them come to be full within
//! the same few batches, and double, and are there twice while they do; and all
//! come to their end at one time, and write out their groups, each beside the
//! table they are in. What they hold is counted once they have. `select
//! count(distinct span_id)` of 125 million rows went from 5 GiB to the 8 its
//! reader had in half a second at its end, with 2.8 counted.
//!
//! So a grouping is given a batch that a table of it may double with when the
//! reader has room for that ([`Part::may_make`]), and its end when there is room
//! for what it holds once more ([`Asks`]). While there is room for all its parts
//! to do so at once, none asks. Where there is not they take turns
//! ([`Left::room_in_turn`]), of some batches each ([`TURN`]), for a part is done
//! with its table in milliseconds; and a question is refused where there is no
//! room for one of them.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use arrow::array::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties};
use futures::StreamExt;

use crate::asked::{Left, Room, LEAST};
use crate::provider::as_its_input;

const WHAT: &str = "a grouping";

/// A table is counted by the places in use, at 16 bytes each: seven in eight of
/// those it has, of 17. So one that grew by 14 is of 34, and will be of 68.
const TIMES: u64 = 5;

/// So many batches a part is given before another has its turn.
const TURN: usize = 32;

/// What one part of a grouping holds, how many rows it was given and of how many
/// bytes, and what it grew by and with which row.
///
/// Whatever is in it grows by doubling: the table that finds a group by its hash,
/// and a list of each column. What grew by so many bytes had half its places in
/// so many, and is full again when as many groups more have come: so not before
/// as many rows have. It is then made anew, of twice the places, beside itself:
/// [`TIMES`] what it grew by.
#[derive(Debug, Default)]
struct Part {
    held: AtomicUsize,
    rows: AtomicUsize,
    bytes: AtomicUsize,
    grew: Mutex<Vec<(usize, usize)>>,
}

impl Part {
    fn held(&self) -> u64 {
        self.held.load(Relaxed) as u64
    }

    fn given(&self, rows: &RecordBatch) {
        self.rows.fetch_add(rows.num_rows(), Relaxed);
        self.bytes.fetch_add(rows.columns().iter().map(crate::made::bytes_of).sum(), Relaxed);
    }

    fn grows(&self, more: usize) {
        self.held.fetch_add(more, Relaxed);
        if more as u64 * TIMES >= LEAST {
            self.grew.lock().unwrap_or_else(PoisonError::into_inner).push((self.rows.load(Relaxed), more));
        }
    }

    fn shrinks(&self, less: usize) {
        self.held.fetch_sub(less, Relaxed);
        // It has handed on what it held, and begins again.
        self.grew.lock().unwrap_or_else(PoisonError::into_inner).clear();
    }

    /// The most that may be made with the rows it was given last.
    fn may_make(&self) -> u64 {
        let rows = self.rows.load(Relaxed);
        // A place of the table is of 17 bytes, seven in eight of them in use; one
        // of a list, of no more than the row is, and a little for how it is kept.
        let of_each = (self.bytes.load(Relaxed) / rows.max(1) * 5 / 4).max(20);
        let mut grew = self.grew.lock().unwrap_or_else(PoisonError::into_inner);
        let full = grew.iter().filter(|(at, by)| at + by / of_each <= rows).map(|(_, by)| *by).max().unwrap_or(0);
        grew.retain(|(at, by)| *by >= full || at + by / of_each > rows);
        full as u64 * TIMES
    }
}

/// The question's memory, with what each part of one grouping holds of it.
#[derive(Debug)]
struct Seen {
    pool: Arc<dyn MemoryPool>,
    parts: Vec<Part>,
}

impl Seen {
    fn of_all(&self) -> u64 {
        self.parts.iter().map(Part::held).sum()
    }

    /// The part that a count is of: a grouping's is named by its number.
    fn part(&self, count: &MemoryReservation) -> Option<&Part> {
        let (_, number) = count.consumer().name().rsplit_once('[')?;
        self.parts.get(number.strip_suffix(']')?.parse::<usize>().ok()?)
    }
}

impl std::fmt::Display for Seen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.pool)
    }
}

impl MemoryPool for Seen {
    fn name(&self) -> &str {
        self.pool.name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.pool.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.pool.unregister(consumer);
    }

    fn grow(&self, count: &MemoryReservation, more: usize) {
        self.pool.grow(count, more);
        if let Some(part) = self.part(count) {
            part.grows(more);
        }
    }

    fn shrink(&self, count: &MemoryReservation, less: usize) {
        self.pool.shrink(count, less);
        if let Some(part) = self.part(count) {
            part.shrinks(less);
        }
    }

    fn try_grow(&self, count: &MemoryReservation, more: usize) -> Result<()> {
        self.pool.try_grow(count, more)?;
        if let Some(part) = self.part(count) {
            part.grows(more);
        }
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.pool.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.pool.memory_limit()
    }
}

/// What a grouping and its input know of each other as they are run: what each
/// part holds, what the input is run with, and the room each part has for what it
/// is making. That ends with its turn, where its next batch is not there yet, and
/// when it hands any groups on: they are made by then, and the step they go to may
/// be waiting for room itself.
#[derive(Debug)]
struct Run {
    seen: Arc<Seen>,
    /// The question's, which the input is run with, and as the grouping is, whose
    /// memory is `seen`: one for all parts, for it is a copy of all that a
    /// question has, its functions among it.
    input: Arc<TaskContext>,
    grouping: Arc<TaskContext>,
    rooms: Vec<Mutex<Option<Room>>>,
}

/// A part's turn: what it held as it had it, and how many batches are left of it.
#[derive(Default)]
struct Turn {
    held: u64,
    left: usize,
}

impl Run {
    /// Room for what `partition` may make of its next batch, or of its end.
    async fn turn(&self, partition: usize, turn: &mut Turn, rows: Option<&RecordBatch>, left: &Arc<Left>) -> Result<()> {
        let Some(part) = self.seen.parts.get(partition) else { return Ok(()) };
        let held = part.held();
        rows.into_iter().for_each(|rows| part.given(rows));
        // Its table has not grown since it had room for that. At its end it is to
        // have room for all it holds, which is another matter.
        if rows.is_some() && turn.left > 0 && turn.held == held {
            turn.left -= 1;
            return Ok(());
        }
        self.has(partition, None);
        *turn = Turn::default();
        let (more, times) = if rows.is_some() { (part.may_make(), 2) } else { (held, 1) };
        // Many questions at once would each find room for itself, and all grow.
        let all = self.seen.of_all().max(self.seen.pool.reserved() as u64);
        if more < LEAST || left.has(all * times) {
            return Ok(());
        }
        self.has(partition, Some(left.room_in_turn(WHAT, more).await?));
        *turn = Turn { held, left: TURN };
        Ok(())
    }

    /// `partition` has this room from now on, and none that it had.
    fn has(&self, partition: usize, room: Option<Room>) {
        if let Some(had) = self.rooms.get(partition) {
            *had.lock().unwrap_or_else(PoisonError::into_inner) = room;
        }
    }
}

type Runs = Arc<Mutex<Weak<Run>>>;

/// `grouping`, which asks before its table grows.
pub(crate) fn asks(grouping: Arc<dyn ExecutionPlan>, input: Arc<dyn ExecutionPlan>, left: &Arc<Left>) -> Result<Arc<dyn ExecutionPlan>> {
    let runs = Runs::default();
    let input = Arc::new(Asks { input, left: left.clone(), runs: runs.clone() });
    Ok(Arc::new(Grows { grouping: replace_children_if_necessary(grouping, vec![input])?, runs }))
}

/// A grouping whose table is seen as it grows.
#[derive(Debug)]
pub(crate) struct Grows {
    grouping: Arc<dyn ExecutionPlan>,
    runs: Runs,
}

impl Grows {
    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let mut runs = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        let run = runs.upgrade().unwrap_or_else(|| {
            let parts = self.grouping.output_partitioning().partition_count();
            let seen = Arc::new(Seen { pool: context.memory_pool().clone(), parts: (0..parts).map(|_| Part::default()).collect() });
            let grouping = crate::held::with_memory(&context, seen.clone());
            Arc::new(Run { seen, input: context.clone(), grouping, rooms: (0..parts).map(|_| Mutex::default()).collect() })
        });
        *runs = Arc::downgrade(&run);
        drop(runs);
        let groups = self.grouping.execute(partition, run.grouping.clone())?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            groups.schema(),
            groups.map(move |rows| {
                run.has(partition, None);
                rows
            }),
        )))
    }
}

as_its_input!(Grows, grouping, |this, grouping| Grows { grouping, runs: this.runs.clone() });

/// The input of such a grouping.
#[derive(Debug)]
struct Asks {
    input: Arc<dyn ExecutionPlan>,
    left: Arc<Left>,
    runs: Runs,
}

impl Asks {
    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let Some(run) = self.runs.lock().unwrap_or_else(PoisonError::into_inner).upgrade() else { return self.input.execute(partition, context) };
        let input = self.input.execute(partition, run.input.clone())?;
        let (schema, left) = (input.schema(), self.left.clone());
        let given = futures::stream::unfold((input.fuse(), Turn::default(), false), move |(mut input, mut turn, over)| {
            let (run, left) = (run.clone(), left.clone());
            async move {
                if over {
                    return None;
                }
                let mut next = input.next();
                let rows = match futures::poll!(&mut next) {
                    std::task::Poll::Ready(rows) => rows,
                    std::task::Poll::Pending => {
                        run.has(partition, None);
                        turn = Turn::default();
                        next.await
                    }
                };
                match run.turn(partition, &mut turn, rows.as_ref().and_then(|rows| rows.as_ref().ok()), &left).await {
                    Ok(()) => rows.map(|rows| (rows, (input, turn, false))),
                    Err(why) => Some((Err(why), (input, turn, true))),
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, given)))
    }
}

as_its_input!(Asks, input, |this, input| Asks { input, left: this.left.clone(), runs: this.runs.clone() });

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

    const MIB: u64 = 1 << 20;

    /// The rows of `sql` on so many streams, with room asked of `left`.
    async fn rows(sql: &str, left: Option<&Arc<Left>>, streams: usize) -> Result<String> {
        let mut config = SessionConfig::new().with_target_partitions(streams);
        config.options_mut().execution.skip_partial_aggregation_probe_ratio_threshold = 2.0;
        if let Some(left) = left {
            config = config.with_extension(left.clone());
        }
        let asked = SessionContext::new_with_config(config).sql(sql).await?;
        let (task, mut plan) = (Arc::new(asked.task_ctx()), asked.create_physical_plan().await?);
        if left.is_some() {
            plan = crate::made::few_rows(plan, &task)?;
            assert!(format!("{plan:?}").contains("Grows"));
        }
        let within = std::time::Duration::from_secs(60);
        let rows = tokio::time::timeout(within, datafusion::physical_plan::collect(plan, task)).await.expect("the parts of a grouping wait for one another")?;
        Ok(arrow::util::pretty::pretty_format_batches(&rows)?.to_string())
    }

    const MANY: &str = "select count(*) c, sum(k) k, max(n) n from (select value * 7919 % 4000037 k, count(*) n from range(0, 6000000) group by 1)";

    #[tokio::test]
    async fn a_part_asks_where_there_is_room_for_its_question_and_not_for_what_all_of_them_hold() {
        let left = Left::of(50 * MIB, 0, 32 * MIB, || 0, || {});
        let task = SessionContext::new().task_ctx();
        let another = MemoryConsumer::new("another question").register(task.memory_pool());
        let seen = Arc::new(Seen { pool: task.memory_pool().clone(), parts: vec![Part::default()] });
        let run = Run { grouping: crate::held::with_memory(&task, seen.clone()), seen, input: task, rooms: vec![Mutex::default()] };
        let part = &run.seen.parts[0];
        part.rows.store(1_000_000, Relaxed);
        part.grows(4 << 20);
        part.rows.store(3_000_000, Relaxed);
        let rows = RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty()));
        // There is room for this one twice over, and for it with the other.
        another.grow(20 << 20);
        run.turn(0, &mut Turn::default(), Some(&rows), &left).await.unwrap();
        assert_eq!(left.promised(), 0);
        // Not where all may double.
        another.grow(10 << 20);
        run.turn(0, &mut Turn::default(), Some(&rows), &left).await.unwrap();
        assert_eq!(left.promised(), 4 * MIB * TIMES);
    }

    #[tokio::test]
    async fn a_part_asks_for_all_it_holds_at_its_end_though_its_turn_is_not_over() {
        let left = Left::of(50 * MIB, 0, 32 * MIB, || 0, || {});
        let task = SessionContext::new().task_ctx();
        let seen = Arc::new(Seen { pool: task.memory_pool().clone(), parts: vec![Part::default()] });
        let run = Run { grouping: crate::held::with_memory(&task, seen.clone()), seen, input: task, rooms: vec![Mutex::default()] };
        let part = &run.seen.parts[0];
        // It holds 40 MiB, of which a list of 4 may be full again.
        part.rows.store(1_000_000, Relaxed);
        part.grows(4 << 20);
        part.held.store(40 << 20, Relaxed);
        part.rows.store(3_000_000, Relaxed);
        let (rows, mut turn) = (RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty())), Turn::default());
        run.turn(0, &mut turn, Some(&rows), &left).await.unwrap();
        assert_eq!((left.promised(), turn.left), (4 * MIB * TIMES, TURN));
        run.turn(0, &mut turn, Some(&rows), &left).await.unwrap();
        assert_eq!((left.promised(), turn.left), (4 * MIB * TIMES, TURN - 1));
        // There is room for that beside what another was promised, and none for all it holds.
        let other = left.room("a list", 15 * MIB).unwrap();
        assert!(run.turn(0, &mut turn, None, &left).await.is_err());
        drop(other);
        run.turn(0, &mut turn, None, &left).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_parts_of_a_grouping_take_turns_where_there_is_no_room_for_all_at_once() {
        // A million groups in each of four parts, of some 45 MB: there is room
        // for one of them to double its table, and for two to write theirs out.
        for (streams, full) in [(4, 100), (1, 4000)] {
            let left = Left::of(full * MIB, 0, 32 * MIB, || 0, || {});
            assert_eq!(rows(MANY, Some(&left), streams).await.unwrap(), rows(MANY, None, streams).await.unwrap());
            assert_eq!((left.promised(), left.refused()), (0, 0));
        }
    }

    #[test]
    fn a_table_is_asked_for_only_where_the_rows_since_it_grew_may_fill_it() {
        let part = Part::default();
        let rows = |of: usize| part.rows.fetch_add(of, Relaxed);
        rows(1_000_000);
        part.bytes.store(16_000_000, Relaxed);
        // One of a million places in use, and a list of 8 bytes for each.
        part.grows(16_000_000);
        assert_eq!(part.may_make(), 0);
        rows(100_000);
        part.grows(8_000_000);
        assert_eq!(part.may_make(), 0);
        // The list may be full first, and then the table.
        rows(400_000);
        assert_eq!(part.may_make(), 8_000_000 * TIMES);
        rows(300_000);
        assert_eq!(part.may_make(), 16_000_000 * TIMES);
        // Once it is made anew it is not full before as many again have come.
        part.grows(32_000_000);
        rows(1_000_000);
        assert_eq!(part.may_make(), 16_000_000 * TIMES);
        rows(700_000);
        assert_eq!(part.may_make(), 32_000_000 * TIMES);
        // What little grows is not looked at, and what is handed on is forgotten.
        part.shrinks(56_000_000);
        part.grows(1 << 20);
        rows(10_000_000);
        assert_eq!((part.may_make(), part.held()), (0, 1 << 20));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_grouping_whose_table_the_reader_has_no_room_for_is_refused_before_that_grows() {
        static MOST: AtomicU64 = AtomicU64::new(0);
        let left = Left::of(30 * MIB, 0, 32 * MIB, || MOST.load(SeqCst), || {});
        let why = rows(MANY, Some(&left), 1).await.unwrap_err().to_string();
        assert!(why.contains("a grouping was to make"), "{why}");
        assert_eq!(left.promised(), 0);
        // One of few groups asks for nothing, whatever is held.
        MOST.store(1000 * MIB, SeqCst);
        rows("select value % 1000 k, count(*) n from range(0, 3000000) group by 1 order by 1 limit 3", Some(&left), 4).await.unwrap();
    }
}
