//! There is to be room for what one grouping hands on to the next.
//!
//! A grouping is made in two steps: on each thread, of the rows that thread
//! reads, and then of what those came to. Each step counts what it holds, and
//! neither counts what is between them. The first gives back its count when its
//! groups are made ready and before they are sent, and the step that shares
//! them out among the threads (`RepartitionExec`) keeps them, uncounted, until
//! it has a batch of 8,192 rows or the last has come, and then copies them into
//! one. Of most groupings that is little. But of `count(distinct ...)`, and of
//! any that holds the values themselves, a row is a list of them, of up to a
//! million: so all of them came to be kept there, 862 MB for 18.7 million rows,
//! and were copied, and were given to the second step at one time, which looked
//! at its count when it had them all in its own sets, a second later. A reader
//! of 8 GiB held 6 GiB then with nothing counted, and of half as many rows more
//! it was ended, whatever `--memory-full-mib` was.
//!
//! So before the first step hands a batch on ([`Hands`]) the reader is asked for
//! room for its copy, until the second has taken that ([`Takes`]). That does
//! where the second asks before it holds more, as the sets of [`crate::distinct`]
//! do. Of one that says what it holds once it does, what is on its way counts
//! among what the questions hold, until the next batch is asked for; and a
//! question is refused where that has no room for it and for the copy, which the
//! step between them counts when it is made. And the second is given as many
//! rows at a time as it makes a batch's bytes of ([`crate::made`]).

use std::sync::{Arc, Mutex, PoisonError, Weak};

use arrow::array::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::StreamExt;

use crate::asked::{Left, Room};
use crate::provider::as_its_input;

/// The count of what is on its way between two steps, for as long as a stream of
/// either is there.
type Way = Arc<Mutex<Weak<Count>>>;

const WHAT: &str = "what a grouping hands on";

#[derive(Debug)]
enum Count {
    /// To a step that asks before it holds more: the copy is, until it is made.
    Asked(Mutex<Room>),
    /// To one that says what it holds once it does: they are, and with them the
    /// copy until the next batch is asked for, among what the questions hold.
    Held(MemoryReservation, Arc<dyn MemoryPool>),
}

/// What is on its `way`, asked of what is `left` where that is told.
fn count(way: &Way, left: Option<&Arc<Left>>, context: &TaskContext) -> Result<Arc<Count>> {
    let mut way = way.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(count) = way.upgrade() {
        return Ok(count);
    }
    let count = Arc::new(match left {
        Some(left) => Count::Asked(Mutex::new(left.room(WHAT, 0)?)),
        None => Count::Held(MemoryConsumer::new(WHAT).register(context.memory_pool()), context.memory_pool().clone()),
    });
    *way = Arc::downgrade(&count);
    Ok(count)
}

impl Count {
    fn more(&self, bytes: usize) -> Result<()> {
        match self {
            Count::Asked(room) => room.lock().unwrap_or_else(PoisonError::into_inner).more(WHAT, bytes as u64),
            Count::Held(count, pool) => more(count, pool.as_ref(), bytes),
        }
    }

    /// `bytes` were taken, and what is left of them when the next are asked for.
    fn taken(&self, bytes: usize) -> usize {
        match self {
            Count::Asked(room) => {
                room.lock().unwrap_or_else(PoisonError::into_inner).less(bytes as u64);
                0
            }
            Count::Held(..) => bytes,
        }
    }

    fn done(&self, bytes: usize) {
        if let Count::Held(count, _) = self {
            less(count, bytes);
        }
    }
}

/// `bytes` more are on their way. All that are will be copied before the copy
/// is counted, on several threads at once: so there is to be room for that too,
/// which is looked at here and held by nobody.
fn more(count: &MemoryReservation, pool: &dyn MemoryPool, bytes: usize) -> Result<()> {
    let copy = count.size() + bytes;
    if let MemoryLimit::Finite(most) = pool.memory_limit() {
        if pool.reserved().saturating_add(bytes + copy) > most {
            // Refused in the pool's own words, or there is room by now.
            count.try_grow(bytes + copy)?;
            less(count, copy);
            return Ok(());
        }
    }
    count.try_grow(bytes)
}

fn less(count: &MemoryReservation, bytes: usize) {
    // What a dictionary holds may be told otherwise of the parts than of the whole.
    count.shrink(bytes.min(count.size()));
}

fn bytes_of(rows: &RecordBatch) -> usize {
    rows.columns().iter().map(crate::made::bytes_of).sum()
}

/// A grouping whose rows are lists of what it holds, and are counted as they
/// are handed on.
#[derive(Debug)]
pub(crate) struct Hands {
    grouping: Arc<dyn ExecutionPlan>,
    left: Option<Arc<Left>>,
    way: Way,
}

impl Hands {
    /// Where `left` is told, the grouping that takes them asks for what it holds.
    pub(crate) fn on(grouping: Arc<dyn ExecutionPlan>, left: Option<Arc<Left>>) -> Hands {
        Hands { grouping, left, way: Way::default() }
    }

    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let count = count(&self.way, self.left.as_ref(), &context)?;
        let groups = self.grouping.execute(partition, context)?;
        let handed = groups.map(move |rows| {
            let rows = rows?;
            count.more(bytes_of(&rows))?;
            Ok(rows)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.grouping.schema(), handed)))
    }
}

as_its_input!(Hands, grouping, |this, grouping| Hands { grouping, left: this.left.clone(), way: this.way.clone() });

/// The input of the grouping that takes them.
#[derive(Debug)]
pub(crate) struct Takes {
    input: Arc<dyn ExecutionPlan>,
    left: Option<Arc<Left>>,
    way: Way,
}

impl Takes {
    /// `input`, where what a grouping under it hands on comes through it.
    pub(crate) fn from(input: &Arc<dyn ExecutionPlan>) -> Option<Takes> {
        let mut under = input;
        while !under.is::<AggregateExec>() {
            if let Some(hands) = under.downcast_ref::<Hands>() {
                return Some(Takes { input: input.clone(), left: hands.left.clone(), way: hands.way.clone() });
            }
            under = match under.children().as_slice() {
                [under] => under,
                _ => return None,
            };
        }
        None
    }

    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let count = count(&self.way, self.left.as_ref(), &context)?;
        let input = self.input.execute(partition, context)?;
        let mut input = input.fuse();
        // What the step that shares them out counts of its copy it gives back
        // as that is taken, and what it was made of is gone by then: so this
        // is the copy's until the next is asked for.
        let mut last = 0;
        let taken = futures::stream::poll_fn(move |cx| {
            count.done(std::mem::take(&mut last));
            let rows = futures::ready!(input.poll_next_unpin(cx));
            if let Some(Ok(rows)) = &rows {
                last = count.taken(bytes_of(rows));
            }
            std::task::Poll::Ready(rows)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.input.schema(), taken)))
    }
}

as_its_input!(Takes, input, |this, input| Takes { input, left: this.left.clone(), way: this.way.clone() });

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    /// What is counted now for what is handed on, and the most that was; no
    /// more of it is given than `most`.
    #[derive(Debug)]
    struct Handed {
        now: AtomicUsize,
        peak: AtomicUsize,
        most: usize,
    }

    impl std::fmt::Display for Handed {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("handed")
        }
    }

    impl MemoryPool for Handed {
        fn name(&self) -> &str {
            "handed"
        }

        fn grow(&self, count: &MemoryReservation, more: usize) {
            if count.consumer().name() == "what a grouping hands on" {
                self.peak.fetch_max(self.now.fetch_add(more, SeqCst) + more, SeqCst);
            }
        }

        fn shrink(&self, count: &MemoryReservation, less: usize) {
            if count.consumer().name() == "what a grouping hands on" {
                self.now.fetch_sub(less, SeqCst);
            }
        }

        fn try_grow(&self, count: &MemoryReservation, more: usize) -> Result<()> {
            if count.consumer().name() == "what a grouping hands on" && self.now.load(SeqCst) + more > self.most {
                return Err(DataFusionError::ResourcesExhausted("no more is handed on".into()));
            }
            self.grow(count, more);
            Ok(())
        }

        fn reserved(&self) -> usize {
            self.now.load(SeqCst)
        }

        fn memory_limit(&self) -> MemoryLimit {
            MemoryLimit::Finite(self.most)
        }
    }

    async fn asked(sql: &str, most: usize) -> (Result<Vec<RecordBatch>>, Arc<Handed>, String) {
        let pool = Arc::new(Handed { now: AtomicUsize::new(0), peak: AtomicUsize::new(0), most });
        let env = RuntimeEnvBuilder::new().with_memory_pool(pool.clone()).build_arc().unwrap();
        let left = crate::asked::Left::of(0, 0, 32 << 20, || 0, || {});
        let ctx = SessionContext::new_with_config_rt(SessionConfig::new().with_target_partitions(4).with_extension(left), env);
        let asked = ctx.sql(sql).await.unwrap();
        let task = Arc::new(asked.task_ctx());
        let plan = crate::made::few_rows(asked.create_physical_plan().await.unwrap(), &task).unwrap();
        let said = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        (datafusion::physical_plan::collect(plan, task).await, pool, said)
    }

    #[tokio::test]
    async fn what_a_grouping_hands_on_is_counted_until_the_next_has_it() {
        // A list of the texts is DataFusion's own, which says what it holds once it does.
        const TEXTS: &str = "select value % 3 k, array_length(array_agg(distinct lpad(cast(value as varchar), 20))) a, count(distinct value % 50000) b from range(0, 200000) group by 1 order by 1";
        let (got, pool, plan) = asked(TEXTS, usize::MAX).await;
        let got = arrow::util::pretty::pretty_format_batches(&got.unwrap()).unwrap().to_string();
        let own = SessionContext::new().sql(TEXTS).await.unwrap().collect().await.unwrap();
        assert_eq!(got, arrow::util::pretty::pretty_format_batches(&own).unwrap().to_string());
        assert!(plan.contains("Hands") && plan.contains("Takes"), "{plan}");
        // 200,000 texts of 20 bytes and where each ends; and nothing once it is over.
        let peak = pool.peak.load(SeqCst);
        assert!((4_800_000..12_000_000).contains(&peak), "{peak}");
        assert_eq!(pool.now.load(SeqCst), 0);
        // One that finds no room is refused, and so is one that finds room for
        // them and none for their copy: before that is made.
        for most in [2_000_000, peak + peak / 4] {
            let (refused, pool, _) = asked(TEXTS, most).await;
            assert!(refused.unwrap_err().to_string().contains("no more is handed on"), "{most}");
            assert!(pool.peak.load(SeqCst) <= most * 3 / 4, "{} of {most}", pool.peak.load(SeqCst));
            assert_eq!(pool.now.load(SeqCst), 0);
        }
        assert!(asked(TEXTS, peak * 2 + 1_000_000).await.0.is_ok());
        // Where the next asks for what it holds, room is asked for the copies
        // alone, and none of what the questions may hold is taken.
        const NUMBERS: &str = "select value % 3 k, count(distinct value) a, count(distinct value % 7) b from range(0, 2000000) group by 1 order by 1";
        for (full, fits) in [(120 << 20, true), (12 << 20, false)] {
            let left = crate::asked::Left::of(full, 0, 32 << 20, || 0, || {});
            let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4).with_extension(left.clone()));
            let asked = ctx.sql(NUMBERS).await.unwrap();
            let (task, plan) = (Arc::new(asked.task_ctx()), asked.create_physical_plan().await.unwrap());
            let plan = crate::made::few_rows(plan, &task).unwrap();
            match datafusion::physical_plan::collect(plan, task).await {
                Ok(rows) => assert!(fits && rows.iter().map(|rows| rows.num_rows()).sum::<usize>() == 3),
                Err(why) => assert!(!fits && why.to_string().contains("was to make"), "{why}"),
            }
            assert_eq!(left.promised(), 0);
        }
        // A grouping that hands on no lists is not counted so.
        assert!(!asked("select value % 3 k, count(*) a, max(value) b from range(0, 20000) group by 1", usize::MAX).await.2.contains("Hands"));
    }

    #[tokio::test]
    async fn what_was_taken_is_not_counted_with_the_next() {
        let rows = arrow::record_batch::RecordBatch::try_from_iter([("n", Arc::new(arrow::array::Int64Array::from_iter_values(0..100_000)) as arrow::array::ArrayRef)]).unwrap();
        for asks in [true, false] {
            let pool = Arc::new(Handed { now: AtomicUsize::new(0), peak: AtomicUsize::new(0), most: usize::MAX });
            let left = crate::asked::Left::of(1 << 40, 0, 32 << 20, || 0, || {});
            let env = RuntimeEnvBuilder::new().with_memory_pool(pool.clone()).build_arc().unwrap();
            let task = SessionContext::new_with_config_rt(SessionConfig::new().with_batch_size(100_000), env).task_ctx();
            let batches = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(&[vec![rows.clone(); 4]], rows.schema(), None).unwrap();
            let hands: Arc<dyn ExecutionPlan> = Arc::new(Hands::on(batches, asks.then(|| left.clone())));
            let mut taken = Takes::from(&hands).unwrap().run(0, task).unwrap();
            for _ in 0..4 {
                assert_eq!(taken.next().await.unwrap().unwrap().num_rows(), 100_000);
                // One batch until the next is asked for, or none where the next step asks for its own.
                let counted = (pool.now.load(SeqCst), left.promised());
                assert_eq!(counted, if asks { (0, 0) } else { (800_000, 0) });
            }
            assert!(taken.next().await.is_none());
            assert_eq!((pool.now.load(SeqCst), left.promised()), (0, 0));
        }
    }
}
