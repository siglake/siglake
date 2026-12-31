//! Long questions beside short ones.
//!
//! A reader answers every question on the same threads, from the same
//! store at the same pace, and with the same room for the row groups its
//! scans read. A question that reads a hundred gigabytes takes all three
//! for as long as it runs, and a question that reads a megabyte waits
//! behind it: for a thread, for its turn at the store, for room.
//!
//! What a question will read is known when its plan is made and before a
//! row is read ([`Question::planned`]): the files, row groups, rows and
//! bytes its scans were left with by the table's list, its indexes and the
//! files' footers. The bytes are two figures: a reckoning, in which a
//! row group read in part counts by the share of its rows that are read,
//! and the most, in which it counts whole (it is read by whole pages).
//! The most is a ceiling: what is read of it depends on the plan above
//! the scans ([`Shape`]). So a question is
//! long by its plan ([`Lanes::class`]) when
//!
//! - its scans may read more than [`Settings::long_bytes`] at the most,
//!   unless every one of them sits under a sort or a limit that keeps a
//!   few rows, which stops them when it has those: the latest twenty of a
//!   table are planned as the whole table and read a hundredth of it;
//! - or a grouping sits over its scans and they hand it more rows than
//!   [`Settings::long_rows`]: a count by a key over ten billion rows reads
//!   megabytes and holds every processor for ten seconds.
//!
//! A plan is a forecast and can be wrong both ways, so a question is
//! counted again while it runs ([`Question::read`]): one that was not long
//! and has read as much as [`Settings::long_bytes`], or has run
//! [`Settings::long_after`], is long from then on, and what it reads from
//! there is a long question's. What it read while its plan was made, of
//! the indexes and the footers, is counted to it as well: a question
//! answered from the indexes is planned to read nothing, and is long by
//! what it reads there or not at all.
//!
//! What a reader may then do with its long questions, each by itself:
//!
//! - answer no more than [`Settings::at_once`] of them at once
//!   ([`Lanes::seat`]): one more waits [`Settings::wait`] for a place and
//!   is then told to come back, as a question is when the reader has as
//!   many as it may. The first long question never waits;
//! - plan them for fewer partitions than the reader has threads, and
//!   their scans for fewer streams ([`Settings::partitions`],
//!   [`Settings::scan_streams`]);
//! - answer them on threads of their own ([`Settings::threads`]), which may
//!   be given less of a processor than the reader's are
//!   ([`Settings::nice`]).
//!
//! The scans' room and the store's pace are not the lanes': the row groups
//! that wait for room and the reads that wait at the pace take turns by
//! question whatever kind it is ([`crate::parquet_io::ScanRoom`],
//! [`crate::store`]).
//!
//! A question that waits for a place among the long ones holds none among
//! the questions the reader answers at once, nor among its workspace's,
//! while it waits ([`ASIDE`]): a crowd of long questions that will be told
//! to come back is not in the way of a short one. Those told to come back
//! are told to at different times ([`AGAIN_AFTER`]), so that they do not
//! all come back together.
//!
//! What none of this does: a question that becomes long while it runs
//! stays on the threads it began on and keeps the partitions it was
//! planned for; and the work a plan's making does in the indexes is done
//! before the plan can say anything. And what a plan cannot say: a filter
//! between a limit and a scan keeps as many rows as it keeps, so a
//! question for the latest few rows that a filter lets through is short
//! by its plan whatever the filter keeps, and long by what it reads when
//! the filter keeps few ([`Shape::walk`]).

use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::asking::{Decided, OneReader};
use crate::parquet_io::{Reading, RoomShare, ScanRoom};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::ExecutionPlan;

/// How a reader holds its long questions apart from the others. As it is
/// by default, no question is long and nothing here does anything.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Settings {
    /// A question whose scans may read more bytes than this is long, and
    /// one that has read as many. 0: none is by its bytes.
    pub long_bytes: u64,
    /// A question whose scans hand a grouping more rows than this is long.
    /// 0: none is by its rows.
    pub long_rows: u64,
    /// And so is one that has run this long. `None`: none by its time.
    pub long_after: Option<Duration>,
    /// Long questions answered at once. 0: as many as come.
    pub at_once: usize,
    /// How long one more waits for a place before it is told to come back.
    pub wait: Duration,
    /// DataFusion's partitions for a long question. 0: as for any.
    pub partitions: usize,
    /// The streams a long question's scan reads its row groups in: its
    /// reads of the store in the air at once. 0: as for any.
    pub scan_streams: usize,
    /// Threads of their own for long questions. 0: the reader's.
    pub threads: usize,
    /// The niceness of those threads: 0 as the reader's, 19 the least of a
    /// processor another thread wants.
    pub nice: i32,
}

impl Settings {
    /// Whether any question is held apart.
    pub fn on(&self) -> bool {
        self.long_bytes > 0 || self.long_rows > 0 || self.long_after.is_some()
    }
}

/// Which of the two a question is, as an index of what is counted of each.
pub const SHORT: usize = 0;
pub const LONG: usize = 1;

/// The rows a sort or a limit keeps at the most for its scans to be ones
/// that stop early ([`Shape::few`]).
pub const FEW_ROWS: usize = 10_000;

/// Why a question is a long one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// By its plan: the bytes its scans may read.
    Bytes = 1,
    /// By its plan: the rows its scans hand a grouping.
    Rows = 2,
    /// By what it has read, whatever its plan said.
    Read = 3,
    /// By how long it has run.
    Time = 4,
}

impl Why {
    pub const ALL: [Why; 4] = [Why::Bytes, Why::Rows, Why::Read, Why::Time];

    pub fn name(self) -> &'static str {
        match self {
            Why::Bytes => "bytes",
            Why::Rows => "rows",
            Why::Read => "read",
            Why::Time => "time",
        }
    }
}

/// What of a plan's shape says how much of what its scans were planned to
/// read they will read, and what is done with the rows.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    /// Scans of a table's files in the plan.
    pub scans: usize,
    /// Every one of them sits under a sort or a limit that keeps no more
    /// than [`FEW_ROWS`], with nothing between that needs every row: what
    /// is planned for them is a ceiling they stop short of.
    pub few: bool,
    /// A grouping sits over a scan: every row the scan hands on is hashed.
    pub grouped: bool,
}

impl Shape {
    pub fn of(plan: &Arc<dyn ExecutionPlan>) -> Shape {
        let mut shape = Shape { scans: 0, few: true, grouped: false };
        shape.walk(plan, None, false);
        shape.few &= shape.scans > 0;
        shape
    }

    /// `keeps`: the fewest rows wanted of `node` by what is above it, where
    /// what is above hands rows on as they come.
    fn walk(&mut self, node: &Arc<dyn ExecutionPlan>, keeps: Option<usize>, grouped: bool) {
        let fewest = |keeps: Option<usize>, fetch: Option<usize>| match (keeps, fetch) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        if let Some(scan) = node.downcast_ref::<DataSourceExec>() {
            if crate::named::parquet(scan).is_some() {
                self.scans += 1;
                self.few &= fewest(keeps, node.fetch()).is_some_and(|rows| rows <= FEW_ROWS);
                self.grouped |= grouped;
            }
            return;
        }
        // A limit that skips rows wants those as well as the ones it keeps.
        let wanted = match node.downcast_ref::<GlobalLimitExec>() {
            Some(limit) => limit.fetch().map(|fetch| fetch.saturating_add(limit.skip())),
            None => node.fetch(),
        };
        // What hands its rows on as they come, or keeps a few of them and
        // says so to what is under it; anything else needs every row. A
        // sort that keeps a few says so to a scan only where it sorts by
        // the table's time, which the scan reads its row groups in the
        // order of ([`crate::soon`]): by anything else it reads every row
        // before it can say which it keeps. A filter hands on what it
        // keeps, which the plan does not know: under it a scan that is to
        // give a few rows may read all there are to find them. It is
        // counted as handing rows on all the same, for the latest few rows
        // of a service or a severity are the commonest short question
        // there is, and such a question is long by what it reads when its
        // filter keeps few ([`Question::read`]). The line a plan has over a
        // scan of rows found by reading their times ([`crate::bound`]) is
        // the scan's own word and hands its rows on: the question keeps a
        // few as it did before any time was read for it.
        let hands_on = node.is::<FilterExec>()
            || node.is::<crate::bound::TimesReadExec>()
            || node.is::<ProjectionExec>()
            || node.is::<CooperativeExec>()
            || node.is::<CoalescePartitionsExec>()
            || node.is::<RepartitionExec>()
            || node.is::<UnionExec>()
            || node.is::<SortPreservingMergeExec>()
            || node.is::<GlobalLimitExec>()
            || node.is::<LocalLimitExec>()
            || node.downcast_ref::<SortExec>().is_some_and(|sort| sort.fetch().is_some() && by_time(sort));
        let keeps = match hands_on {
            true => fewest(keeps, wanted),
            false => None,
        };
        let grouped = grouped || node.is::<AggregateExec>();
        for child in node.children() {
            self.walk(child, keeps, grouped);
        }
    }
}

/// Whether a sort's first key is a column that is a table's time, by its
/// name where the sort is.
fn by_time(sort: &SortExec) -> bool {
    sort.expr().first().expr.downcast_ref::<datafusion::physical_expr::expressions::Column>().is_some_and(|column| crate::newest::is_a_time(column.name()))
}

/// The seconds after which a long question told to come back is told to
/// ask again, one after another in turn: those refused together come back
/// apart, five and a half seconds on at the mean.
pub const AGAIN_AFTER: [u64; 6] = [3, 6, 4, 7, 5, 8];

tokio::task_local! {
    /// What whoever counts a question among those under way gives the
    /// task that answers it: called with `true` when the question begins
    /// to wait for a place among the long ones and with `false` when it
    /// waits no more, whichever way that ends.
    pub static ASIDE: Arc<dyn Fn(bool) + Send + Sync>;
}

/// A question out of the count of those under way for as long as this is
/// held ([`ASIDE`]).
pub(crate) struct Aside(Option<Arc<dyn Fn(bool) + Send + Sync>>);

impl Aside {
    pub(crate) fn stood() -> Aside {
        let told = ASIDE.try_with(Arc::clone).ok();
        if let Some(told) = &told {
            told(true);
        }
        Aside(told)
    }
}

impl Drop for Aside {
    fn drop(&mut self) {
        if let Some(told) = &self.0 {
            told(false);
        }
    }
}

/// What is counted of the two kinds of question.
#[derive(Debug, Default)]
pub struct Counted {
    /// Long questions, by why each was one ([`Why::ALL`]).
    pub long_by: [AtomicU64; 4],
    /// Long questions under way now.
    pub long_under_way: AtomicU64,
    /// Long questions that waited for a place, for how long together, and
    /// those told to come back.
    pub waited: AtomicU64,
    pub waited_ns: AtomicU64,
    pub refused: AtomicU64,
    /// Questions that became long with every place taken and went on
    /// without one. One that then had a place by its plan, or was told to
    /// come back, is not among them.
    pub over: AtomicU64,
    /// Bytes read of the store for each kind, and how long their reads
    /// waited for their turn at it.
    pub bytes: [AtomicU64; 2],
    pub pace_ns: [AtomicU64; 2],
}

/// A reader's two kinds of question.
pub struct Lanes {
    pub settings: Settings,
    seats: Option<Arc<tokio::sync::Semaphore>>,
    /// As many places again for parts of other readers' questions.
    seats_of_parts: Option<Arc<tokio::sync::Semaphore>>,
    threads: Option<tokio::runtime::Runtime>,
    pub counted: Counted,
}

impl std::fmt::Debug for Lanes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "lanes({:?})", self.settings)
    }
}

extern "C" {
    /// libc's: of the calling thread, on Linux, when `who` is 0.
    fn setpriority(which: i32, who: u32, priority: i32) -> i32;
}

impl Lanes {
    pub fn new(settings: Settings) -> std::io::Result<Arc<Lanes>> {
        let at_once = settings.at_once;
        let seats = || (at_once > 0).then(|| Arc::new(tokio::sync::Semaphore::new(at_once)));
        let threads = match settings.threads {
            0 => None,
            threads => {
                let nice = settings.nice;
                let mut builder = tokio::runtime::Builder::new_multi_thread();
                builder.worker_threads(threads).thread_name("siglake-long").thread_stack_size(crate::chains::STACK_BYTES).enable_all();
                if nice != 0 {
                    builder.on_thread_start(move || {
                        // Of this thread alone; a refusal leaves it as it was.
                        let _ = unsafe { setpriority(0, 0, nice) };
                    });
                }
                Some(builder.build()?)
            }
        };
        Ok(Arc::new(Lanes { settings, seats: seats(), seats_of_parts: seats(), threads, counted: Counted::default() }))
    }

    /// A reader that holds no question apart.
    pub fn none() -> Arc<Lanes> {
        Arc::new(Lanes { settings: Settings::default(), seats: None, seats_of_parts: None, threads: None, counted: Counted::default() })
    }

    /// A question begun: short until it is known to be long.
    pub fn question(self: &Arc<Self>) -> Arc<Question> {
        self.question_of(Arc::default())
    }

    /// The same, of the question that `share` is of: what its plan is
    /// planned to read is counted there as its scans are made
    /// ([`RoomShare::plans`]), and the question is long or not by that.
    pub fn question_of(self: &Arc<Self>, share: Arc<RoomShare>) -> Arc<Question> {
        Arc::new(Question { number: NUMBER.fetch_add(1, Relaxed), lanes: self.clone(), long: AtomicU8::new(0), began: Instant::now(), share, shape: Mutex::new(Shape::default()), read: AtomicU64::new(0), seat: Mutex::new(None), of_a_part: Default::default(), over: Default::default(), again_from: Default::default(), decided: Default::default(), plan_only: false })
    }

    /// One whose plan is made and no row read, as for `EXPLAIN`: what its
    /// plan's making reads is counted to it, and it is never a long
    /// question for that, takes no place and is in no count of them.
    pub fn plan_only(self: &Arc<Self>) -> Arc<Question> {
        Arc::new(Question { number: NUMBER.fetch_add(1, Relaxed), lanes: self.clone(), long: AtomicU8::new(0), began: Instant::now(), share: Arc::default(), shape: Mutex::new(Shape::default()), read: AtomicU64::new(0), seat: Mutex::new(None), of_a_part: Default::default(), over: Default::default(), again_from: Default::default(), decided: Default::default(), plan_only: true })
    }

    /// The places among the long questions that are taken now, those of
    /// parts of other readers' questions among them.
    pub fn places_taken(&self) -> usize {
        [&self.seats, &self.seats_of_parts].into_iter().flatten().map(|seats| self.settings.at_once.saturating_sub(seats.available_permits())).sum()
    }

    /// Whether `question`, whose plan of `shape` is made, is a long one by
    /// it, and why.
    pub fn class(&self, question: &Question, shape: Shape) -> Option<Why> {
        self.class_among(question, shape, 1)
    }

    /// [`Lanes::class`] where `question`'s plan is of one part in `parts`
    /// of a question's work: a part of another reader's question
    /// ([`crate::shared`]). Classed by its own figures, the part of a
    /// long question would be short on every reader that has one, so the
    /// part is classed by what it forecasts of the whole question: the
    /// rows and the bytes its scans were left with, `parts` times over,
    /// the tables' rows being dealt among the parts by files and by
    /// stretches of them. That is all of the whole question that is told
    /// here. The shape is the part's own plan's, and what was read while
    /// the plan was made is the part's own, counted once. And where the
    /// rows are dealt unevenly, as the few files of a small question are,
    /// the forecast is off by as much. So the readers of one question may
    /// class it differently, and differently from a reader that answered
    /// it alone: each holds its own part as its own figures say.
    pub(crate) fn class_among(&self, question: &Question, shape: Shape, parts: usize) -> Option<Why> {
        let settings = &self.settings;
        *question.shape.lock().expect("shape") = shape;
        // No scan is left in the plan: what the question reads was read
        // while its plan was made, and the answer is there. It is long by
        // that or not at all ([`Question::read`]); to wait for a place now,
        // or to be told to come back, would be after the work.
        if shape.scans == 0 {
            return None;
        }
        let [_, _, rows, _, most] = question.planned();
        let (rows, most) = (rows.saturating_mul(parts as u64), most.saturating_mul(parts as u64));
        if settings.long_bytes > 0 && !shape.few && most > settings.long_bytes {
            return Some(Why::Bytes);
        }
        if settings.long_rows > 0 && shape.grouped && rows > settings.long_rows {
            return Some(Why::Rows);
        }
        None
    }

    /// `question` is long, for `why`: counted as one, once.
    fn long_by(&self, question: &Question, why: Why) {
        if question.long.compare_exchange(0, why as u8, Relaxed, Relaxed).is_ok() {
            self.counted.long_by[why as usize - 1].fetch_add(1, Relaxed);
            self.counted.long_under_way.fetch_add(1, Relaxed);
        }
    }

    /// The places `question` has one of where it is long: those of the
    /// parts of other readers' questions, or those of the reader's own.
    fn seats_for(&self, question: &Question) -> Option<&Arc<tokio::sync::Semaphore>> {
        if question.of_a_part.load(Relaxed) { &self.seats_of_parts } else { &self.seats }.as_ref()
    }

    /// `question` is long, as its plan says (`why`): counted as one, and
    /// given its place among the long questions answered at once, which it
    /// waits for as long as one may. `Err` when it had none by then.
    ///
    /// A part of another reader's question has a place among as many that
    /// parts have to themselves, so that none of the reader's own askers
    /// waits for one a part has. It waits for none: the reader that asked
    /// for it waits meanwhile, and runs it itself where it is told that
    /// there is none.
    pub async fn seat(&self, question: &Question, why: Why) -> Result<(), Full> {
        self.long_by(question, why);
        if question.seat.lock().expect("seat").is_some() {
            return Ok(());
        }
        let Some(seats) = self.seats_for(question) else { return Ok(()) };
        let wait = if question.of_a_part.load(Relaxed) { Duration::ZERO } else { self.settings.wait };
        let seat = match seats.clone().try_acquire_owned() {
            Ok(seat) => seat,
            Err(_) => {
                let began = Instant::now();
                // Out of the questions under way while it waits, and back
                // among them however the wait ends.
                let aside = Aside::stood();
                self.counted.waited.fetch_add(1, Relaxed);
                let seat = tokio::time::timeout(wait, seats.clone().acquire_owned()).await;
                drop(aside);
                self.counted.waited_ns.fetch_add(began.elapsed().as_nanos() as u64, Relaxed);
                match seat {
                    Ok(Ok(seat)) => seat,
                    _ => {
                        let refused = self.counted.refused.fetch_add(1, Relaxed);
                        question.not_over();
                        return Err(Full { at_once: self.settings.at_once, waited: wait, again_after: AGAIN_AFTER[refused as usize % AGAIN_AFTER.len()] });
                    }
                }
            }
        };
        question.not_over();
        *question.seat.lock().expect("seat") = Some(seat);
        Ok(())
    }

    /// The threads long questions are answered on, where they have their own.
    pub fn threads(&self) -> Option<&tokio::runtime::Handle> {
        self.threads.as_ref().map(tokio::runtime::Runtime::handle)
    }

    /// `plan`'s rows, read on `threads`: what the plan begins when it is
    /// run and when its rows are asked for is begun there, and ended when
    /// the stream is let go of.
    pub fn stream_on(threads: &tokio::runtime::Handle, plan: Arc<dyn ExecutionPlan>, context: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = plan.schema();
        Lanes::read_on(threads, schema, move || datafusion::physical_plan::execute_stream(plan, context))
    }

    /// The rows of the stream `begun` makes, made and read on `threads`.
    /// A reading that a panic ends ends the rows with that as their
    /// error, as a panic on the reader's own threads ends the question:
    /// its channel closes as it does at the last row, and the rows read
    /// until then would be an answer, whole to all appearance.
    fn read_on(threads: &tokio::runtime::Handle, schema: arrow::datatypes::SchemaRef, begun: impl FnOnce() -> datafusion::error::Result<SendableRecordBatchStream> + Send + 'static) -> SendableRecordBatchStream {
        use futures::StreamExt;
        let (send, rows) = tokio::sync::mpsc::channel(2);
        let reading = threads.spawn(crate::whose::done_for_this(async move {
            let mut stream = match begun() {
                Ok(stream) => stream,
                Err(err) => {
                    let _ = send.send(Err(err)).await;
                    return;
                }
            };
            while let Some(next) = stream.next().await {
                if send.send(next).await.is_err() {
                    break;
                }
            }
        }));
        let rows = futures::stream::unfold((rows, Some(Ended(reading))), |(mut rows, mut reading)| async move {
            if let Some(next) = rows.recv().await {
                return Some((next, (rows, reading)));
            }
            // No more rows: the reading has ended, or a panic has ended it.
            let mut ended = reading.take()?;
            match (&mut ended.0).await {
                Err(gone) if gone.is_panic() => Some((Err(datafusion::error::DataFusionError::External(Box::new(gone))), (rows, None))),
                _ => None,
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, rows))
    }

    /// `rows`, which are the rows of `reading`: when they are let go of,
    /// at their end or before it, the reading is marked as gone
    /// ([`Reading::let_go`]) and the line of `room`, the scans' room where
    /// they have one, is looked at. That is done before what read the
    /// rows is let go of or told to end, and does not wait for it: rows
    /// read on threads of their own ([`Lanes::read_on`]) are ended when
    /// one of those threads next takes them, and where it is at other
    /// work the reading's row groups and reads would have their turns
    /// until then.
    pub fn let_go_with(rows: SendableRecordBatchStream, reading: Arc<Reading>, room: Option<Arc<ScanRoom>>) -> SendableRecordBatchStream {
        Box::pin(LetGo { reading, room, rows })
    }
}

/// Rows that mark their reading as gone when they are let go of
/// ([`Lanes::let_go_with`]).
struct LetGo {
    reading: Arc<Reading>,
    room: Option<Arc<ScanRoom>>,
    rows: SendableRecordBatchStream,
}

impl futures::Stream for LetGo {
    type Item = datafusion::error::Result<arrow::array::RecordBatch>;

    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Self::Item>> {
        self.rows.as_mut().poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.rows.size_hint()
    }
}

impl datafusion::execution::RecordBatchStream for LetGo {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.rows.schema()
    }
}

impl Drop for LetGo {
    fn drop(&mut self) {
        // Before the rows themselves go, which is after this.
        self.reading.let_go(self.room.as_ref());
    }
}

impl Drop for Lanes {
    fn drop(&mut self) {
        if let Some(threads) = self.threads.take() {
            crate::joined::end(threads, crate::joined::WITHIN);
        }
    }
}

/// A task ended when this is let go of.
struct Ended(tokio::task::JoinHandle<()>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Every place among the long questions was taken for as long as one waits.
#[derive(Debug, Clone, Copy)]
pub struct Full {
    pub at_once: usize,
    pub waited: Duration,
    /// The seconds after which to ask again ([`AGAIN_AFTER`]).
    pub again_after: u64,
}

impl std::fmt::Display for Full {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "as many long questions are being answered as may be at once ({}), and none ended in {} ms: ask again, or ask of less", self.at_once, self.waited.as_millis())
    }
}

impl std::error::Error for Full {}

/// One question, as its scans and its reads of the store know it.
pub struct Question {
    /// Its own ([`Question::number`]).
    number: usize,
    lanes: Arc<Lanes>,
    /// 0 while it is short, and then why it is long ([`Why`]).
    long: AtomicU8,
    began: Instant,
    /// What it holds of the scans' room, and what its plan was planned to
    /// read ([`RoomShare::planned`]).
    share: Arc<RoomShare>,
    shape: Mutex<Shape>,
    /// The bytes read of the store for it so far.
    read: AtomicU64,
    seat: Mutex<Option<tokio::sync::OwnedSemaphorePermit>>,
    /// It is a part of another reader's question ([`Question::is_a_part`]).
    of_a_part: std::sync::atomic::AtomicBool,
    /// It became long with every place taken and is counted as gone on
    /// without one ([`Counted::over`]).
    over: std::sync::atomic::AtomicBool,
    /// What the reader had counted of its tables when this question's
    /// plan was begun a second time ([`Question::planned_again_from`]).
    again_from: Mutex<Option<serde_json::Value>>,
    /// What was told of it where its reader has peers, before any was asked
    /// ([`Question::decided`]).
    decided: Mutex<Decided>,
    /// Its plan is made and no row read ([`Lanes::plan_only`]).
    plan_only: bool,
}

impl std::fmt::Debug for Question {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "question(long: {:?}, planned: {:?}, read: {})", self.long_by(), self.planned(), self.read.load(Relaxed))
    }
}

tokio::task_local! {
    /// The question a plan is being made for, known to the task that makes
    /// it: each scan of the plan takes it from here.
    pub static QUESTION: Arc<Question>;
}

/// The number the next question begun is given ([`Question::number`]): from
/// 1, a table's pace counting the reads that say whose they are not as 0's.
static NUMBER: AtomicUsize = AtomicUsize::new(1);

impl Question {
    /// Its number, which no other question has, begun before it or after.
    /// A table's pace keeps what a question had by it after the question
    /// has left its line ([`crate::store::Counted`]), and a question is
    /// often begun at the address of one that has ended.
    pub fn number(&self) -> usize {
        self.number
    }

    /// The question of the plan this task is making, where it is one's.
    pub fn planning() -> Option<Arc<Question>> {
        QUESTION.try_with(Arc::clone).ok()
    }

    pub fn is_long(&self) -> bool {
        self.long.load(Relaxed) != 0
    }

    /// Why it is long, where it is.
    pub fn long_by(&self) -> Option<Why> {
        Why::ALL.into_iter().find(|why| *why as u8 == self.long.load(Relaxed))
    }

    /// The shape of its plan, once that is made.
    pub fn shape(&self) -> Shape {
        *self.shape.lock().expect("shape")
    }

    /// [`SHORT`] or [`LONG`].
    pub fn kind(&self) -> usize {
        usize::from(self.is_long())
    }

    /// The streams its scans read in, where it is a long question and
    /// those are given fewer than another's.
    pub fn scan_streams(&self) -> Option<usize> {
        Some(self.lanes.settings.scan_streams).filter(|streams| *streams > 0 && self.is_long())
    }

    /// What it holds of the scans' room, which its scans are made with
    /// ([`crate::parquet_io::PLANNED_FOR`]).
    pub fn share(&self) -> &Arc<RoomShare> {
        &self.share
    }

    /// What its scans were planned to read, of every table: files, row
    /// groups, rows, the bytes as they are reckoned and the bytes at the
    /// most. Counted as its plan's scans are made, and nothing of another
    /// question's plan is in it.
    pub fn planned(&self) -> [u64; 5] {
        self.share.planned(None)
    }

    /// It is a part of another reader's question: said before its plan is
    /// made, and so before it is known to be long.
    pub fn is_a_part(&self) {
        self.of_a_part.store(true, Relaxed);
    }

    /// Its plan is made again: what the first one counted is forgotten.
    pub fn planned_again(&self) {
        self.share.plans_again();
    }

    /// Its plan is made again, and `counted` is what had been counted of
    /// the tables it scans until now: what is said of this question's
    /// plan that is not its own count ([`Question::planned`]) is counted
    /// from there, and so is the second plan's alone.
    pub fn planned_again_from(&self, counted: serde_json::Value) {
        self.planned_again();
        *self.again_from.lock().expect("again from") = Some(counted);
    }

    /// What had been counted of its tables when the plan was begun a
    /// second time, if it was.
    pub fn again_from(&self) -> Option<serde_json::Value> {
        self.again_from.lock().expect("again from").clone()
    }

    /// Its plan is being made, and nothing is told of it yet: what was told
    /// when its plan was made before is forgotten.
    pub(crate) fn undecided(&self) {
        *self.decided.lock().expect("decided") = Decided::default();
    }

    /// It is answered by the reader it was asked of and by none of that
    /// reader's peers, for `why`.
    pub(crate) fn left_to_one(&self, why: OneReader) {
        self.decided.lock().expect("decided").one_reader = Some(why);
    }

    /// How many indexes it has to ask, where that is all its work
    /// ([`crate::provider::Forecast::indexes`]).
    pub(crate) fn asks_indexes(&self, indexes: Option<usize>) {
        self.decided.lock().expect("decided").indexes = indexes;
    }

    /// What was told of it where its reader has peers. Nothing of a
    /// question of a reader that has none, of a part of another reader's
    /// question, or of one asked again of its reader alone.
    pub(crate) fn decided(&self) -> Decided {
        *self.decided.lock().expect("decided")
    }

    /// `bytes` were read of the store for it, after waiting `paced` for
    /// their turn. A question that has read as much as makes one long, or
    /// run as long, is long from here on.
    pub fn read(&self, bytes: u64, paced: Duration) {
        let counted = &self.lanes.counted;
        let kind = self.kind();
        counted.bytes[kind].fetch_add(bytes, Relaxed);
        counted.pace_ns[kind].fetch_add(paced.as_nanos() as u64, Relaxed);
        let read = self.read.fetch_add(bytes, Relaxed) + bytes;
        let settings = &self.lanes.settings;
        if kind == LONG || self.plan_only {
            return;
        }
        if settings.long_bytes > 0 && read > settings.long_bytes {
            self.becomes_long(Why::Read);
        } else if settings.long_after.is_some_and(|after| self.began.elapsed() > after) {
            self.becomes_long(Why::Time);
        }
    }

    /// The bytes read of the store for it so far.
    pub fn bytes_read(&self) -> u64 {
        self.read.load(Relaxed)
    }

    /// Long from here on. It takes a place among the long questions if one
    /// is free, and goes on without one if none is: it is not stopped for
    /// what it has turned out to be.
    pub fn becomes_long(&self, why: Why) {
        if self.long.compare_exchange(0, why as u8, Relaxed, Relaxed).is_err() {
            return;
        }
        let counted = &self.lanes.counted;
        counted.long_by[why as usize - 1].fetch_add(1, Relaxed);
        counted.long_under_way.fetch_add(1, Relaxed);
        if let Some(seats) = self.lanes.seats_for(self) {
            match seats.clone().try_acquire_owned() {
                Ok(seat) => *self.seat.lock().expect("seat") = Some(seat),
                Err(_) => {
                    self.over.store(true, Relaxed);
                    counted.over.fetch_add(1, Relaxed);
                }
            }
        }
    }

    /// It has a place by its plan, or is told to come back: not one that
    /// went on without a place, if it was counted as one.
    fn not_over(&self) {
        if self.over.swap(false, Relaxed) {
            self.lanes.counted.over.fetch_sub(1, Relaxed);
        }
    }
}

impl Drop for Question {
    fn drop(&mut self) {
        if self.is_long() {
            self.lanes.counted.long_under_way.fetch_sub(1, Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lanes(settings: Settings) -> Arc<Lanes> {
        Lanes::new(settings).unwrap()
    }

    #[test]
    fn a_question_has_a_number_that_no_later_question_has() {
        let lanes = Lanes::none();
        let first = lanes.question();
        let (number, other) = (first.number(), lanes.question().number());
        assert!(number != 0 && other != 0 && other != number);
        drop(first);
        // One begun where the first was, as the next often is, is another
        // question to a pace that keeps what the first had.
        for _ in 0..64 {
            assert_ne!(lanes.question().number(), number);
        }
    }

    /// A question whose plan is made, of scans left `rows` rows and `most`
    /// bytes at the most, and what the lanes make of it.
    fn planned(lanes: &Arc<Lanes>, rows: u64, most: u64, shape: Shape) -> (Arc<Question>, Option<Why>) {
        let question = lanes.question();
        // Of two tables.
        question.share().plans(1, [1, 2, rows, most / 4, most / 2]);
        question.share().plans(2, [1, 2, 0, most / 4, most - most / 2]);
        let why = lanes.class(&question, shape);
        (question, why)
    }

    const SCANNED: Shape = Shape { scans: 1, few: false, grouped: false };

    #[tokio::test]
    async fn a_question_is_long_by_what_its_plan_may_read_and_no_more_are_answered_at_once_than_may_be() {
        let lanes = lanes(Settings { long_bytes: 1000, at_once: 2, wait: Duration::from_millis(50), ..Settings::default() });
        let (short, why) = planned(&lanes, 10, 1000, SCANNED);
        assert!(why.is_none() && !short.is_long() && short.planned() == [2, 4, 10, 500, 1000]);
        let [(first, why), (second, _), (third, _)] = [(); 3].map(|()| planned(&lanes, 10, 1200, SCANNED));
        assert_eq!(why, Some(Why::Bytes));
        lanes.seat(&first, Why::Bytes).await.unwrap();
        lanes.seat(&second, Why::Bytes).await.unwrap();
        assert!((first.is_long(), first.kind(), short.kind(), first.long_by()) == (true, LONG, SHORT, Some(Why::Bytes)));
        // The third waits as long as one may, and is told to come back.
        let began = Instant::now();
        let full = lanes.seat(&third, Why::Bytes).await.unwrap_err();
        assert!(began.elapsed() >= Duration::from_millis(50) && full.to_string().contains("(2)"), "{full}");
        let counted = &lanes.counted;
        assert_eq!((counted.long_by[0].load(Relaxed), counted.long_under_way.load(Relaxed), counted.waited.load(Relaxed), counted.refused.load(Relaxed)), (3, 3, 1, 1));
        // A place given back is the next one's, which waits for it.
        let waiting = tokio::spawn({
            let lanes = lanes.clone();
            async move {
                let (fourth, _) = planned(&lanes, 1, 2000, SCANNED);
                lanes.seat(&fourth, Why::Bytes).await.map(|()| fourth)
            }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(first);
        let fourth = waiting.await.unwrap().unwrap();
        drop((second, third, fourth));
        assert_eq!((counted.long_under_way.load(Relaxed), counted.refused.load(Relaxed), counted.waited.load(Relaxed)), (0, 1, 2));
        // With no most, none waits.
        let any = Lanes::new(Settings { long_bytes: 1000, ..Settings::default() }).unwrap();
        let questions: Vec<_> = (0..50).map(|_| any.question()).collect();
        for question in &questions {
            any.seat(question, Why::Bytes).await.unwrap();
        }
        assert_eq!(any.counted.long_under_way.load(Relaxed), 50);
    }

    #[test]
    fn a_long_question_told_to_come_back_is_said_again_with_when_to_ask() {
        // Whoever tells it in the place of the one that holds it tells
        // the same: its kind, its words and the seconds to ask again after.
        let why = crate::Unanswered::Busy(anyhow::Error::new(Full { at_once: 2, waited: Duration::from_secs(2), again_after: 7 }));
        let crate::Unanswered::Busy(again) = why.again() else { panic!("its kind") };
        assert_eq!(again.to_string(), why.to_string());
        assert_eq!(again.downcast_ref::<Full>().map(|full| full.again_after), Some(7));
    }

    #[test]
    fn the_plan_says_more_than_its_bytes() {
        let lanes = lanes(Settings { long_bytes: 1000, long_rows: 500, ..Settings::default() });
        // The most its scans may read, and not the reckoning.
        assert_eq!(planned(&lanes, 10, 1001, SCANNED).1, Some(Why::Bytes));
        assert_eq!(planned(&lanes, 10, 1000, SCANNED).1, None);
        // Scans under a sort that keeps a few stop short of what is planned.
        assert_eq!(planned(&lanes, 10, 1 << 40, Shape { few: true, ..SCANNED }).1, None);
        // A grouping over many rows is long whatever they weigh, and many
        // rows that are not grouped are not.
        assert_eq!(planned(&lanes, 501, 10, Shape { grouped: true, ..SCANNED }).1, Some(Why::Rows));
        assert_eq!(planned(&lanes, 500, 10, Shape { grouped: true, ..SCANNED }).1, None);
        assert_eq!(planned(&lanes, 1 << 40, 10, SCANNED).1, None);
        // A grouping under the sort that keeps a few needs every row: the
        // scans are not ones that stop early, which the shape says.
        assert_eq!(planned(&lanes, 501, 2000, Shape { grouped: true, ..SCANNED }).1, Some(Why::Bytes));
        // And nothing is long where no question is held apart.
        let none = Lanes::none();
        assert!(!none.settings.on() && planned(&none, u64::MAX / 2, u64::MAX / 2, Shape { grouped: true, ..SCANNED }).1.is_none());
    }

    #[tokio::test]
    async fn a_question_that_reads_as_much_as_a_long_one_becomes_one_and_is_not_stopped() {
        let lanes = lanes(Settings { long_bytes: 1000, at_once: 1, wait: Duration::from_millis(10), ..Settings::default() });
        let (one, other) = (lanes.question(), lanes.question());
        one.read(600, Duration::ZERO);
        assert!(!one.is_long());
        one.read(600, Duration::from_millis(3));
        assert!(one.is_long() && one.long_by() == Some(Why::Read) && one.bytes_read() == 1200);
        // The place is taken: the other becomes long all the same, over the most.
        other.read(2000, Duration::ZERO);
        other.read(10, Duration::ZERO);
        let counted = &lanes.counted;
        assert_eq!((counted.long_by[Why::Read as usize - 1].load(Relaxed), counted.over.load(Relaxed), counted.long_under_way.load(Relaxed), counted.long_by[0].load(Relaxed)), (2, 1, 2, 0));
        assert_eq!((counted.bytes[SHORT].load(Relaxed), counted.bytes[LONG].load(Relaxed), counted.pace_ns[SHORT].load(Relaxed)), (3200, 10, 3_000_000));
        drop((one, other));
        assert_eq!(counted.long_under_way.load(Relaxed), 0);
        // By its time as well.
        let timed = Lanes::new(Settings { long_after: Some(Duration::from_millis(5)), ..Settings::default() }).unwrap();
        let slow = timed.question();
        slow.read(1, Duration::ZERO);
        assert!(!slow.is_long());
        tokio::time::sleep(Duration::from_millis(10)).await;
        slow.read(1, Duration::ZERO);
        assert_eq!(slow.long_by(), Some(Why::Time));
        // And none is long where no question is held apart.
        let none = Lanes::none();
        let question = none.question();
        question.read(u64::MAX / 2, Duration::ZERO);
        assert!(!question.is_long());
    }

    /// A file of twelve row groups read by a reader that holds its long
    /// questions apart: a megabyte its scans may read, or a thousand rows
    /// they hand a grouping, makes a question long, and one long question
    /// is answered at a time.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_tells_its_long_questions_by_their_plans_and_answers_as_many_at_once_as_it_may() {
        use crate::short::tests::{made, put_as, records};
        use crate::{Engine, Options, Unanswered, Within};
        use siglake::parquet_out::ParquetOptions;
        const ROWS: usize = 6_000;
        async fn stats(engine: &Engine, sql: &str) -> serde_json::Value {
            engine.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err:#}")).stats
        }
        let dir = std::env::temp_dir().join(format!("siglake-lanes-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (at, store, mut table) = made(&dir, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, ROWS, "prompt"), siglake::batch::Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
        let settings = Settings { long_bytes: 1 << 20, long_rows: 1_000, at_once: 1, wait: Duration::from_millis(30), partitions: 2, scan_streams: 2, ..Settings::default() };
        let engine = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scan_partitions: 3, lanes: settings, ..Options::default() }, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        // A reader of the same table that holds no question apart, and so
        // makes each plan once.
        let plain = Engine::with_catalog(&[("logs".to_string(), at)], &Options { scan_partitions: 3, ..Options::default() }, None).unwrap();
        plain.run("select count(*) from logs").await.unwrap();
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let holds = "log_attributes['prompt'] like '%abc%'";

        // A word in every row's long text: long by the bytes its plan may read.
        let every_sql = format!("select count(*) as n from logs where {holds}");
        let every = stats(&engine, &every_sql).await;
        let read = every["read_bytes"].as_u64().unwrap();
        assert_eq!(every["long_by"], "bytes", "{every}");
        // Its plan was made a second time, for a long question's
        // partitions: what its plan found to read is said once.
        let of_the_table = |key: &str| every.get(key).or_else(|| every.get(format!("logs.{key}"))).cloned().unwrap_or_default();
        assert_eq!((of_the_table("row_groups_to_read"), of_the_table("rows_to_read")), (every["planned"]["row_groups"].clone(), every["planned"]["rows"].clone()), "{every}");
        assert!(every["planned"]["bytes_at_most"].as_u64().unwrap() > 5_000_000 && every["planned"]["row_groups"] == 12 && every["planned"]["keeps_few"] == false, "{every}");
        assert!(read > 5_000_000, "{every}");
        // So is what else says how much a plan found, which is counted on
        // the table: as the reader that made the plan once says it.
        let once = stats(&plain, &every_sql).await;
        let found = |stats: &serde_json::Value| ["files_in_range", "files_asked", "files_by_minute", "rows_from_index", "row_groups_in_range", "row_groups_out_of_range"].map(|key| stats.get(key).or_else(|| stats.get(format!("logs.{key}"))).and_then(serde_json::Value::as_u64).unwrap_or(0));
        assert!(found(&every) == found(&once) && found(&once).iter().any(|found| *found > 0), "{every} {once}");
        let plan = engine.explained(&every_sql, None).await.unwrap();
        assert!(plan.contains("\nplanned: 1 files, 12 row groups, ") && plan.ends_with("\nkind: long, by its bytes\n"), "{plan}");

        // The latest five with the word: planned as much, under a sort that
        // keeps a few, and not long by its plan. It reads a part.
        let latest_sql = format!("select timestamp_ns from logs where {holds} order by timestamp_ns desc limit 5");
        let latest = stats(&engine, &latest_sql).await;
        assert!(latest["planned"]["keeps_few"] == true && latest["planned"]["bytes_at_most"].as_u64().unwrap() > 5_000_000 && latest["long_by"] != "bytes", "{latest}");
        assert!(latest["read_bytes"].as_u64().unwrap() * 2 < read, "{latest}");
        let plan = engine.explained(&latest_sql, None).await.unwrap();
        assert!(plan.ends_with("\nkind: short: its scans stop at the few rows kept\n"), "{plan}");

        // A grouping over every row of a small column: long by its rows.
        let grouped = stats(&engine, "select length(body) as l, count(*) as n from logs group by 1").await;
        assert!(grouped["planned"]["grouped"] == true && grouped["planned"]["rows"] == ROWS && grouped["planned"]["bytes_at_most"].as_u64().unwrap() < 1 << 20, "{grouped}");
        assert_eq!(grouped["long_by"], "rows", "{grouped}");

        // Ten rows by their time: short.
        let few_sql = format!("select body from logs where timestamp_ns >= {} and timestamp_ns < {}", time(100), time(110));
        let few = stats(&engine, &few_sql).await;
        assert!(few.get("long_by").is_none() && few["planned"]["rows"].as_u64().unwrap() <= 500, "{few}");

        // What the plan's shape says of a sort or a limit over a scan. A
        // sort by the table's time that keeps a few stops its scans early;
        // a sort by anything else reads every row to say which it keeps;
        // a limit that skips rows wants those as well; and a filter under
        // the sort is taken to hand rows on, whatever it keeps.
        let keeps_few = |stats: serde_json::Value| stats["planned"]["keeps_few"].clone();
        assert_eq!(keeps_few(stats(&engine, "select timestamp_ns from logs order by timestamp_ns desc limit 5").await), true);
        assert_eq!(keeps_few(stats(&engine, "select body from logs order by body limit 5").await), false);
        assert_eq!(keeps_few(stats(&engine, "select body from logs limit 5 offset 5").await), true);
        assert_eq!(keeps_few(stats(&engine, "select body from logs limit 5 offset 20000").await), false);
        assert_eq!(keeps_few(stats(&engine, "select timestamp_ns from logs where length(body) > 1000000 order by timestamp_ns desc limit 5").await), true);

        // One long question at a time: while one's rows are still to be
        // read another is told to come back, and a short one is answered.
        let held = engine.rows_within(&every_sql, Within::default()).await.unwrap_or_else(|err| panic!("{err}"));
        assert!(matches!(engine.run_within(&every_sql, Within::default()).await, Err(Unanswered::Busy(_))));
        stats(&engine, &few_sql).await;
        drop(held);
        stats(&engine, &every_sql).await;
        let lanes = engine.lanes();
        assert_eq!((lanes.counted.refused.load(Relaxed), lanes.counted.long_under_way.load(Relaxed)), (1, 0));
        // What a long question's scans read of the store is counted to
        // its kind; what was read for it while its plan was made, of the
        // footers and the index, was read before it was known to be one.
        let (long, short) = (lanes.counted.bytes[LONG].load(Relaxed), lanes.counted.bytes[SHORT].load(Relaxed));
        assert!(long > 4_000_000 && long + short >= read, "{long} and {short} of {read}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A question whose latest rows are found by reading their times
    /// ([`crate::bound`]) keeps a few, as it did before any time was read
    /// for it: the line its plan has over such a scan hands the scan's
    /// rows on. Taken for a node that needs every row, the line would make
    /// the question long by the bytes its plan may read, its explain say
    /// so, and a reader that holds long questions apart seat it among them
    /// and plan it again, its times read twice.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_whose_rows_are_found_by_their_times_keeps_a_few() {
        use crate::short::tests::{made, put_as, records};
        use crate::{Engine, Options};
        use siglake::parquet_out::ParquetOptions;
        let dir = std::env::temp_dir().join(format!("siglake-lanes-times-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (at, store, mut table) = made(&dir, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, 6_000, "prompt"), siglake::batch::Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
        // The times are read whatever the scan would fetch, and a plan that may read a quarter of a
        // megabyte makes a question long: the one row group this plan keeps is more.
        const LONG_FROM: u64 = 256 << 10;
        let options = Options { scan_partitions: 3, read_times_from_bytes: 0, ..Options::default() };
        let settings = Settings { long_bytes: LONG_FROM, at_once: 1, wait: Duration::from_millis(30), partitions: 2, scan_streams: 2, ..Settings::default() };
        let apart = Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { lanes: settings, ..options.clone() }, None).unwrap();
        let plain = Engine::with_catalog(&[("logs".to_string(), at)], &options, None).unwrap();
        let sql = "select timestamp_ns, log_attributes['prompt'] as prompt from logs order by timestamp_ns desc limit 5";
        let mut read = Vec::new();
        for engine in [&apart, &plain] {
            let answer = engine.run(sql).await.unwrap_or_else(|err| panic!("{err:#}"));
            let stats = &answer.stats;
            let of = |key: &str| stats.get(key).or_else(|| stats.get(format!("logs.{key}"))).and_then(serde_json::Value::as_u64).unwrap_or(0);
            // Its times were read; its plan may read more than the mark; and it keeps a few, so it is
            // not long by its plan. (It may become long by what it reads, as any question may: that
            // is told while it runs, and no plan is made again for it.)
            assert!(of("row_groups_read_for_times") > 0 && answer.rows() == 5, "{stats}");
            assert!(stats["planned"]["bytes_at_most"].as_u64().unwrap() > LONG_FROM && stats["planned"]["keeps_few"] == true, "{stats}");
            assert!(stats["long_by"] != "bytes", "{stats}");
            read.push((of("row_groups_read_for_times"), of("rows_read_for_times")));
            // The plan that is run has the line, and so has the plan asked for, which says the question short.
            let run = engine.plan_run(sql).await.unwrap();
            assert!(run.contains("TimesReadExec: read when planned: the times of rows="), "{run}");
        }
        // Read once where long questions are held apart, as where none is: the question was not planned again.
        assert_eq!(read[0], read[1]);
        let plan = apart.explained(sql, None).await.unwrap();
        assert!(plan.contains("TimesReadExec: not read for a plan") && plan.ends_with("\nkind: short: its scans stop at the few rows kept\n"), "{plan}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rows_read_on_threads_of_their_own_end_in_an_error_when_the_reading_panics() {
        use futures::StreamExt;
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new("n", arrow::datatypes::DataType::Int64, false)]));
        let batch = arrow::array::RecordBatch::try_new(schema.clone(), vec![Arc::new(arrow::array::Int64Array::from(vec![1, 2, 3]))]).unwrap();
        let lanes = lanes(Settings { long_bytes: 1, threads: 1, ..Settings::default() });
        let threads = lanes.threads().unwrap();
        let read = |panics: bool| {
            let (schema, batch) = (schema.clone(), batch.clone());
            Lanes::read_on(threads, schema.clone(), move || {
                let rows = futures::stream::unfold(0, move |at| {
                    let batch = batch.clone();
                    async move {
                        match at {
                            0 => Some((Ok::<_, datafusion::error::DataFusionError>(batch), 1)),
                            1 if panics => panic!("the reading of the second batch"),
                            _ => None,
                        }
                    }
                });
                Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)) as SendableRecordBatchStream)
            })
        };
        // Read to its end, the rows are the rows.
        let whole: Vec<_> = read(false).collect().await;
        assert!(whole.len() == 1 && whole[0].as_ref().is_ok_and(|batch| batch.num_rows() == 3));
        // A panic after the first batch: the batch, then an error, and no
        // more. Not the end of the rows.
        let cut: Vec<_> = read(true).collect().await;
        assert_eq!(cut.len(), 2, "{cut:?}");
        assert!(cut[0].is_ok() && cut[1].as_ref().is_err_and(|err| matches!(err, datafusion::error::DataFusionError::External(_))), "{cut:?}");
    }

    /// The reply to a question that failed waits for the steps registered
    /// with the question's count ([`crate::held::Mine::back`]). Those of a
    /// long question read on threads of its own are let go of there: the
    /// wait ends when a long thread has taken the end of the reading, and
    /// not before.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_reply_to_a_failed_long_question_waits_until_a_long_thread_has_let_its_steps_go() {
        use datafusion::execution::memory_pool::MemoryConsumer;
        use futures::StreamExt;
        let engine = crate::Engine::with_catalog(&[], &crate::Options { lanes: Settings { long_bytes: 1, threads: 1, ..Settings::default() }, ..crate::Options::default() }, None).unwrap();
        let threads = engine.lanes().threads().unwrap();
        let mine = engine.mine();
        let pool = mine.env().memory_pool.clone();
        let schema = Arc::new(arrow::datatypes::Schema::empty());
        // A reading with a step registered with the question's count, which
        // holds nothing: it fails, and does not end by itself.
        let mut rows = Lanes::read_on(threads, schema.clone(), move || {
            let step = MemoryConsumer::new("a step of a long question").register(&pool);
            let failed = futures::stream::once(async { Err::<arrow::array::RecordBatch, _>(datafusion::error::DataFusionError::Execution("the reading failed".to_string())) });
            let rows = failed.chain(futures::stream::pending()).map(move |next| {
                let _registered_while_the_rows_are = &step;
                next
            });
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)) as SendableRecordBatchStream)
        });
        assert!(rows.next().await.is_some_and(|failed| failed.is_err()));
        // The one long thread is kept at other work,
        let (free, kept) = std::sync::mpsc::channel::<()>();
        let (there, at_it) = tokio::sync::oneshot::channel();
        threads.spawn(async move {
            let _ = there.send(());
            let _ = kept.recv();
        });
        at_it.await.unwrap();
        // and the question lets go of its reading, as one that failed does.
        drop(rows);
        // The reply waits: no long thread has taken the reading's end, and
        // the step is registered still.
        assert!(tokio::time::timeout(Duration::from_millis(300), mine.back(None)).await.is_err(), "the reply did not wait for a step no long thread had let go of");
        // The thread is free: it takes the end, the step is let go of, and
        // the wait is over.
        drop(free);
        tokio::time::timeout(Duration::from_secs(20), mine.back(None)).await.expect("the reply's wait ends when a long thread has let the step go");
        let waited = engine.memory_waited();
        assert_eq!((waited.replies, waited.not_back), (1, 0), "{waited:?}");
    }

    /// A long question read on the one thread long questions have is let
    /// go of while that thread is at other work: what reads for it is told
    /// to end, and no thread comes to end it. Its row groups that waited
    /// for room have no turn from the moment it is let go of, and the room
    /// is another question's to take.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_long_question_let_go_of_has_no_turn_at_the_room_while_the_one_long_thread_is_at_other_work() {
        use crate::short::tests::{made, put_as, records};
        use crate::{Engine, Options, Within};
        use siglake::parquet_out::ParquetOptions;
        async fn until(what: &str, there: impl Fn() -> bool) {
            let began = Instant::now();
            while !there() {
                assert!(began.elapsed() < Duration::from_secs(20), "{what}");
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
        let dir = std::env::temp_dir().join(format!("siglake-lanes-let-go-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (at, store, mut table) = made(&dir, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, 6_000, "prompt"), siglake::batch::Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
        // Every question with a scan left is a long one, and the long
        // questions' rows are read on one thread.
        let settings = Settings { long_bytes: 1, threads: 1, ..Settings::default() };
        let engine = Arc::new(Engine::with_catalog(&[("logs".to_string(), at)], &Options { scans_memory_bytes: 16 << 20, lanes: settings, ..Options::default() }, None).unwrap());
        engine.run("select count(*) from logs").await.unwrap();
        let room = engine.scan_room.clone().expect("the scans' room");
        // Another question holds all the scans' room,
        let other: Arc<RoomShare> = Arc::default();
        let held = room.take_of(room.most(), &other, &other.reading()).await.unwrap();
        // so the row groups of a question that reads every row's long
        // text wait for it, on the long questions' thread.
        let asked = tokio::spawn({
            let engine = engine.clone();
            async move { engine.run_within("select count(*) as n from logs where log_attributes['prompt'] like '%abc%'", Within::default()).await.map(|answer| answer.stats) }
        });
        until("a row group of the long question waits for room", || room.free_and_waiting().1 > 0).await;
        // That thread is kept at other work,
        let (free, kept) = std::sync::mpsc::channel::<()>();
        let (there, at_it) = tokio::sync::oneshot::channel();
        engine.lanes().threads().unwrap().spawn(async move {
            let _ = there.send(());
            let _ = kept.recv();
        });
        at_it.await.unwrap();
        let waiting = room.free_and_waiting().1;
        assert!(waiting > 0);
        // and the question is let go of, as one whose asker has gone.
        asked.abort();
        assert!(asked.await.is_err_and(|ended| ended.is_cancelled()));
        // No thread has ended what waited for the row groups, and they
        // are out of the line.
        assert_eq!(room.free_and_waiting().1, 0, "of {waiting} that waited");
        // The room is given back: it is not given to row groups that none
        // reads, and is another question's to take, all of it, at once.
        drop(held);
        let all = tokio::time::timeout(Duration::from_secs(5), room.take_of(room.most(), &other, &other.reading())).await.expect("the room, with the long question gone").unwrap();
        drop(all);
        // The thread is free: what read for the question is ended, and
        // nothing of it is held.
        drop(free);
        until("what the question held is given back", || room.held() == 0 && room.free_and_waiting() == (room.most(), 0) && engine.questions_memory() == 0).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A plan whose rows cannot be begun: the reading it was made for is
    /// let go of there, as one whose rows are let go of is.
    #[tokio::test]
    async fn the_reading_of_a_plan_whose_rows_cannot_be_begun_is_let_go_of() {
        use crate::{Engine, Options};
        use datafusion::common::tree_node::TreeNodeRecursion;
        use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};
        /// A plan of one step, which fails as it is begun.
        #[derive(Debug)]
        struct Fails(Arc<PlanProperties>);
        impl DisplayAs for Fails {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                write!(f, "Fails")
            }
        }
        impl ExecutionPlan for Fails {
            fn name(&self) -> &str {
                "Fails"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.0
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }

            fn apply_expressions(&self, _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>) -> datafusion::error::Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }

            fn with_new_children(self: Arc<Self>, _children: Vec<Arc<dyn ExecutionPlan>>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }

            fn execute(&self, _partition: usize, _context: Arc<TaskContext>) -> datafusion::error::Result<SendableRecordBatchStream> {
                Err(datafusion::error::DataFusionError::Execution("a step that cannot be begun".to_string()))
            }
        }
        let engine = Engine::with_catalog(&[], &Options { scans_memory_bytes: 64 << 10, ..Options::default() }, None).unwrap();
        let room = engine.scan_room.clone().expect("the scans' room");
        let (share, other): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let question = engine.lanes.question_of(share.clone());
        let reading = share.reading();
        // Another question holds all the room, and a row group of the
        // plan's reading waits for some, as one of a step begun before
        // the one that fails would.
        let held = room.take_of(room.most(), &other, &other.reading()).await.unwrap();
        let passed = tokio::spawn({
            let (room, share, reading) = (room.clone(), share.clone(), reading.clone());
            async move { room.take_of(4 << 10, &share, &reading).await.is_none() }
        });
        while room.free_and_waiting().1 == 0 {
            tokio::task::yield_now().await;
        }
        let schema = Arc::new(arrow::datatypes::Schema::empty());
        let plan = Arc::new(Fails(Arc::new(PlanProperties::new(EquivalenceProperties::new(schema), Partitioning::UnknownPartitioning(1), EmissionType::Incremental, Boundedness::Bounded))));
        match engine.rows_of(plan, engine.ctx.task_ctx(), &question, false) {
            Err(why) => assert!(why.to_string().contains("cannot be begun"), "{why}"),
            Ok(_) => panic!("rows of a plan that cannot be begun"),
        }
        // The reading is gone and its row group out of the line.
        assert!(reading.is_gone());
        assert_eq!(room.free_and_waiting().1, 0);
        assert!(passed.await.unwrap());
        drop(held);
        assert_eq!(room.free_and_waiting(), (room.most(), 0));
    }

    #[tokio::test]
    async fn a_long_question_that_waits_for_a_place_stands_aside_and_those_told_to_come_back_are_told_apart() {
        let lanes = lanes(Settings { long_bytes: 1000, at_once: 1, wait: Duration::from_millis(40), ..Settings::default() });
        let (first, why) = planned(&lanes, 10, 1200, SCANNED);
        lanes.seat(&first, why.unwrap()).await.unwrap();
        assert_eq!(lanes.places_taken(), 1);
        // Whoever counts the questions under way is told when one begins
        // to wait and when it waits no more, here refused: out and in again.
        let told = Arc::new(Mutex::new(Vec::new()));
        let telling: Arc<dyn Fn(bool) + Send + Sync> = Arc::new({
            let told = told.clone();
            move |aside| told.lock().unwrap().push(aside)
        });
        let mut after = Vec::new();
        for _ in 0..AGAIN_AFTER.len() + 1 {
            let (next, why) = planned(&lanes, 10, 1200, SCANNED);
            let full = ASIDE.scope(telling.clone(), lanes.seat(&next, why.unwrap())).await.unwrap_err();
            after.push(full.again_after);
        }
        assert_eq!(*told.lock().unwrap(), [true, false].repeat(AGAIN_AFTER.len() + 1));
        // One after another is told another time to come back at, in turn.
        assert_eq!(after[..AGAIN_AFTER.len()], AGAIN_AFTER);
        assert_eq!(after[AGAIN_AFTER.len()], AGAIN_AFTER[0]);
        // One that waits and is given the place is told the same, and one
        // let go of while it waits is counted in again.
        told.lock().unwrap().clear();
        let (next, why) = planned(&lanes, 10, 1200, SCANNED);
        let waiting = tokio::spawn({
            let (lanes, telling, next) = (lanes.clone(), telling.clone(), next.clone());
            async move { ASIDE.scope(telling, lanes.seat(&next, why.unwrap())).await.is_ok() }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(first);
        assert!(waiting.await.unwrap());
        assert_eq!((*told.lock().unwrap()).clone(), [true, false]);
        let (last, why) = planned(&lanes, 10, 1200, SCANNED);
        let let_go = tokio::spawn({
            let (lanes, telling) = (lanes.clone(), telling.clone());
            async move { ASIDE.scope(telling, lanes.seat(&last, why.unwrap())).await.is_ok() }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        let_go.abort();
        assert!(let_go.await.is_err());
        assert_eq!((*told.lock().unwrap()).clone(), [true, false, true, false]);
        // With no one counting, nothing is told and nothing differs.
        let (alone, why) = planned(&lanes, 10, 1200, SCANNED);
        assert!(lanes.seat(&alone, why.unwrap()).await.is_err());
        drop(next);
        assert_eq!(lanes.places_taken(), 0);
    }

    #[tokio::test]
    async fn what_is_counted_of_long_questions_is_what_they_were() {
        let lanes = lanes(Settings { long_bytes: 1000, at_once: 1, wait: Duration::from_millis(20), ..Settings::default() });
        let (held, why) = planned(&lanes, 10, 1200, SCANNED);
        lanes.seat(&held, why.unwrap()).await.unwrap();
        // One that becomes long as it reads, with the place taken, goes on
        // and is counted as over.
        let ran = lanes.question();
        ran.read(2000, Duration::ZERO);
        assert_eq!((ran.long_by(), lanes.counted.over.load(Relaxed)), (Some(Why::Read), 1));
        // One that became long while its plan was made and is long by its
        // plan as well waits for a place like any other: told to come
        // back, it is not one that went on.
        let (planned_long, why) = planned(&lanes, 10, 1200, SCANNED);
        planned_long.read(2000, Duration::ZERO);
        assert_eq!(lanes.counted.over.load(Relaxed), 2);
        assert!(lanes.seat(&planned_long, why.unwrap()).await.is_err());
        assert_eq!((lanes.counted.over.load(Relaxed), lanes.counted.refused.load(Relaxed)), (1, 1));
        // A plan with no scan left in it is of a question answered while
        // its plan was made: not long by the plan, whatever the plan's
        // making counted, and it waits for nothing.
        let (answered, why) = planned(&lanes, 5000, 8000, Shape { scans: 0, ..SCANNED });
        assert_eq!(why, None);
        assert_eq!(lanes.class(&answered, SCANNED), Some(Why::Bytes));
        // A plan that is made and not run: what its making reads is
        // counted, and it is no long question for it.
        let explained = lanes.plan_only();
        explained.read(5000, Duration::ZERO);
        assert_eq!((explained.is_long(), explained.bytes_read(), lanes.counted.over.load(Relaxed)), (false, 5000, 1));
        drop((held, ran, planned_long));
        assert_eq!(lanes.places_taken(), 0);
    }

    /// A long question planned again for a long question's partitions has
    /// the answer it has on a reader that holds none apart, from a plan
    /// that is no wider than those partitions.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_long_question_planned_for_fewer_partitions_has_the_same_answer_from_a_narrower_plan() {
        use crate::short::tests::{made, put_as, records};
        use crate::{Engine, Options};
        use datafusion::physical_plan::ExecutionPlanProperties;
        use siglake::parquet_out::ParquetOptions;
        fn widest(plan: &Arc<dyn ExecutionPlan>) -> usize {
            plan.children().into_iter().map(widest).max().unwrap_or(0).max(plan.output_partitioning().partition_count())
        }
        async fn asked(engine: &Engine, sql: &str) -> (usize, bool, arrow::array::RecordBatch) {
            let question = engine.lanes.question();
            crate::parquet_io::PLANNED_FOR
                .scope(question.share().clone(), async {
                    // The question's count of what it holds, kept until its rows are read.
                    let mine = engine.mine();
                    let frame = engine.ctx.sql(sql).await.unwrap();
                    let (plan, context, _) = engine.planned_for(frame, &question, &mine, None).await.unwrap_or_else(|err| panic!("{err}"));
                    let (widest, schema) = (widest(&plan), plan.schema());
                    let batches = datafusion::physical_plan::collect(plan, context).await.unwrap();
                    (widest, question.is_long(), arrow::compute::concat_batches(&schema, &batches).unwrap())
                })
                .await
        }
        let dir = std::env::temp_dir().join(format!("siglake-lanes-narrower-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (at, store, mut table) = made(&dir, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, 6_000, "prompt"), siglake::batch::Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
        let reader = |lanes: Settings| Engine::with_catalog(&[("logs".to_string(), at.clone())], &Options { scan_partitions: 3, lanes, ..Options::default() }, None).unwrap();
        let (plain, apart) = (reader(Settings::default()), reader(Settings { long_bytes: 1 << 20, at_once: 1, partitions: 2, scan_streams: 2, ..Settings::default() }));
        let sql = "select length(body) as l, count(*) as n from logs where log_attributes['prompt'] like '%abc%' group by 1 order by 1";
        for engine in [&plain, &apart] {
            engine.run("select count(*) from logs").await.unwrap();
        }
        let (wide, long, whole) = asked(&plain, sql).await;
        assert!(!long && whole.num_rows() > 0, "{whole:?}");
        let (narrow, long, same) = asked(&apart, sql).await;
        assert!(long, "the question was to be a long one");
        assert_eq!(whole, same);
        assert!(narrow <= 2 && narrow <= wide, "{narrow} partitions at the widest, {wide} on a reader that holds no question apart");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn the_question_of_a_plan_is_known_to_the_task_that_makes_it() {
        assert!(Question::planning().is_none());
        let question = Lanes::none().question();
        let known = QUESTION.scope(question.clone(), async { Question::planning().is_some_and(|known| Arc::ptr_eq(&known, &question)) }).await;
        assert!(known);
    }
}
