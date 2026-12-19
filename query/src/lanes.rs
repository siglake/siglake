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
//! What none of this does: a question that becomes long while it runs
//! stays on the threads it began on and keeps the partitions it was
//! planned for; and the work a plan's making does in the indexes is done
//! before the plan can say anything.

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::parquet_io::RoomShare;
use datafusion::datasource::physical_plan::ParquetSource;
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
            if scan.downcast_to_file_source::<ParquetSource>().is_some() {
                self.scans += 1;
                self.few &= fewest(keeps, node.fetch()).is_some_and(|rows| rows <= FEW_ROWS);
                self.grouped |= grouped;
            }
            return;
        }
        // What hands its rows on as they come, or keeps a few of them and
        // says so to what is under it; anything else needs every row.
        let hands_on = node.is::<FilterExec>()
            || node.is::<ProjectionExec>()
            || node.is::<CooperativeExec>()
            || node.is::<CoalescePartitionsExec>()
            || node.is::<RepartitionExec>()
            || node.is::<UnionExec>()
            || node.is::<SortPreservingMergeExec>()
            || node.is::<GlobalLimitExec>()
            || node.is::<LocalLimitExec>()
            || (node.is::<SortExec>() && node.fetch().is_some());
        let keeps = match hands_on {
            true => fewest(keeps, node.fetch()),
            false => None,
        };
        let grouped = grouped || node.is::<AggregateExec>();
        for child in node.children() {
            self.walk(child, keeps, grouped);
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
    /// Questions that became long with every place taken: they go on.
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
        let seats = (settings.at_once > 0).then(|| Arc::new(tokio::sync::Semaphore::new(settings.at_once)));
        let threads = match settings.threads {
            0 => None,
            threads => {
                let nice = settings.nice;
                let mut builder = tokio::runtime::Builder::new_multi_thread();
                builder.worker_threads(threads).thread_name("siglake-long").enable_all();
                if nice != 0 {
                    builder.on_thread_start(move || {
                        // Of this thread alone; a refusal leaves it as it was.
                        let _ = unsafe { setpriority(0, 0, nice) };
                    });
                }
                Some(builder.build()?)
            }
        };
        Ok(Arc::new(Lanes { settings, seats, threads, counted: Counted::default() }))
    }

    /// A reader that holds no question apart.
    pub fn none() -> Arc<Lanes> {
        Arc::new(Lanes { settings: Settings::default(), seats: None, threads: None, counted: Counted::default() })
    }

    /// A question begun: short until it is known to be long.
    pub fn question(self: &Arc<Self>) -> Arc<Question> {
        self.question_of(Arc::default())
    }

    /// The same, of the question that `share` is of: what its plan is
    /// planned to read is counted there as its scans are made
    /// ([`RoomShare::plans`]), and the question is long or not by that.
    pub fn question_of(self: &Arc<Self>, share: Arc<RoomShare>) -> Arc<Question> {
        Arc::new(Question { lanes: self.clone(), long: AtomicU8::new(0), began: Instant::now(), share, shape: Mutex::new(Shape::default()), read: AtomicU64::new(0), seat: Mutex::new(None) })
    }

    /// Whether `question`, whose plan of `shape` is made, is a long one by
    /// it, and why.
    pub fn class(&self, question: &Question, shape: Shape) -> Option<Why> {
        let settings = &self.settings;
        *question.shape.lock().expect("shape") = shape;
        let [_, _, rows, _, most] = question.planned();
        if settings.long_bytes > 0 && !shape.few && most > settings.long_bytes {
            return Some(Why::Bytes);
        }
        if settings.long_rows > 0 && shape.grouped && rows > settings.long_rows {
            return Some(Why::Rows);
        }
        None
    }

    /// `question` is long, as its plan says (`why`): counted as one, and
    /// given its place among the long questions answered at once, which it
    /// waits for as long as one may. `Err` when it had none by then.
    pub async fn seat(&self, question: &Question, why: Why) -> Result<(), Full> {
        if question.long.compare_exchange(0, why as u8, Relaxed, Relaxed).is_ok() {
            self.counted.long_by[why as usize - 1].fetch_add(1, Relaxed);
            self.counted.long_under_way.fetch_add(1, Relaxed);
        }
        if question.seat.lock().expect("seat").is_some() {
            return Ok(());
        }
        let Some(seats) = &self.seats else { return Ok(()) };
        let seat = match seats.clone().try_acquire_owned() {
            Ok(seat) => seat,
            Err(_) => {
                let began = Instant::now();
                self.counted.waited.fetch_add(1, Relaxed);
                let seat = tokio::time::timeout(self.settings.wait, seats.clone().acquire_owned()).await;
                self.counted.waited_ns.fetch_add(began.elapsed().as_nanos() as u64, Relaxed);
                match seat {
                    Ok(Ok(seat)) => seat,
                    _ => {
                        self.counted.refused.fetch_add(1, Relaxed);
                        return Err(Full { at_once: self.settings.at_once, waited: self.settings.wait });
                    }
                }
            }
        };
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
        use futures::StreamExt;
        let schema = plan.schema();
        let (send, rows) = tokio::sync::mpsc::channel(2);
        let reading = threads.spawn(async move {
            let mut stream = match datafusion::physical_plan::execute_stream(plan, context) {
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
        });
        let rows = futures::stream::unfold((rows, Ended(reading)), |(mut rows, ended)| async move { rows.recv().await.map(|next| (next, (rows, ended))) });
        Box::pin(RecordBatchStreamAdapter::new(schema, rows))
    }
}

impl Drop for Lanes {
    fn drop(&mut self) {
        // It may be dropped on a runtime's thread, where a runtime may not
        // be waited for.
        if let Some(threads) = self.threads.take() {
            threads.shutdown_background();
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
}

impl std::fmt::Display for Full {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "as many long questions are being answered as may be at once ({}), and none ended in {} ms: ask again, or ask of less", self.at_once, self.waited.as_millis())
    }
}

impl std::error::Error for Full {}

/// One question, as its scans and its reads of the store know it.
pub struct Question {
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

impl Question {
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

    /// Its plan is made again: what the first one counted is forgotten.
    pub fn planned_again(&self) {
        self.share.plans_again();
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
        if kind == LONG {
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
        if let Some(seats) = &self.lanes.seats {
            match seats.clone().try_acquire_owned() {
                Ok(seat) => *self.seat.lock().expect("seat") = Some(seat),
                Err(_) => {
                    counted.over.fetch_add(1, Relaxed);
                }
            }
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
    fn a_long_question_told_to_come_back_is_said_again_as_it_was_told() {
        // Whoever tells it in the place of the one that holds it tells
        // the same: its kind, its words and what it was told of.
        let why = crate::Unanswered::Busy(anyhow::Error::new(Full { at_once: 2, waited: Duration::from_secs(2) }));
        let crate::Unanswered::Busy(again) = why.again() else { panic!("its kind") };
        assert_eq!(again.to_string(), why.to_string());
        assert_eq!(again.downcast_ref::<Full>().map(|full| (full.at_once, full.waited)), Some((2, Duration::from_secs(2))));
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
        let engine = Engine::with_catalog(&[("logs".to_string(), at)], &Options { scan_partitions: 3, lanes: settings, ..Options::default() }, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let time = |row: usize| 1_700_000_000_000_000_000 + row as i64 * 1_000_000_000;
        let holds = "log_attributes['prompt'] like '%abc%'";

        // A word in every row's long text: long by the bytes its plan may read.
        let every_sql = format!("select count(*) as n from logs where {holds}");
        let every = stats(&engine, &every_sql).await;
        let read = every["read_bytes"].as_u64().unwrap();
        assert_eq!(every["long_by"], "bytes", "{every}");
        assert!(every["planned"]["bytes_at_most"].as_u64().unwrap() > 5_000_000 && every["planned"]["row_groups"] == 12 && every["planned"]["keeps_few"] == false, "{every}");
        assert!(read > 5_000_000, "{every}");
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

    #[tokio::test]
    async fn the_question_of_a_plan_is_known_to_the_task_that_makes_it() {
        assert!(Question::planning().is_none());
        let question = Lanes::none().question();
        let known = QUESTION.scope(question.clone(), async { Question::planning().is_some_and(|known| Arc::ptr_eq(&known, &question)) }).await;
        assert!(known);
    }
}
