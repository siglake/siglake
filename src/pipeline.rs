//! The shared-nothing worker pool.
//!
//! A worker owns its decoder, its column buffers and its file sequence. It
//! takes a sealed segment off the queue, decodes it, and when its batch is
//! full it sorts the rows, encodes them as a Parquet file and hands that to
//! the uploader: one file, or one for each day of a table divided by day,
//! one more for the batch's late rows, and one more wherever a file's
//! table of terms was full ([`PipelineConfig::max_file_terms`]).
//! Workers never talk to each other; the segment queue is the only shared
//! structure, and it is touched once per segment.

use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::Ordering::{AcqRel, Relaxed, SeqCst};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Int64Type;
use bytes::Bytes;
use tokio::sync::OwnedSemaphorePermit;

use crate::batch::{date_of_day, day_runs, late_rows, BatchInfo, Partition, Shape};
use crate::held::Held;
use crate::index::{self, IndexSet};
use crate::metrics::Metrics;
use crate::otlp::Rows;
use crate::parquet_out::{encode_in, late_rows_apart, sort_by_service_apart, sort_by_time_apart, sort_points_apart, sort_spans_apart, writer_properties, Groups, ParquetOptions, RowOrder};
use crate::room::Place;
use crate::sink::{FileJob, Uploader};

/// A run of acknowledged request payloads from one ingest thread.
pub struct Segment {
    pub payloads: Vec<Bytes>,
    /// For each payload, where what is mended in it is kept for its sender
    /// to be told ([`crate::repairs::Untold`]), if it has one to tell:
    /// empty for a segment read back from the log.
    pub from: Vec<Option<Arc<crate::repairs::Untold>>>,
    /// What its requests are remembered by, where the server remembers
    /// them ([`crate::seen`]).
    pub keys: Vec<crate::seen::Key>,
    pub bytes: usize,
    pub records: u64,
    pub created: Instant,
    /// The write-ahead log file holding the same payloads, if the WAL is on.
    pub wal_path: Option<PathBuf>,
    /// The bytes of that file: none without one.
    pub logged: u64,
    /// Bounds the payload bytes held in memory; dropped once decoded.
    pub permit: Option<OwnedSemaphorePermit>,
    /// Its last frame in the log, where its writer may not have come to it
    /// yet: what a commit of its rows waits for ([`crate::wal::Synced`]).
    /// None for a segment read back from the log, and without a log.
    pub synced: Option<crate::wal::Synced>,
}

/// What remains of a segment after decoding: the claim on its WAL file.
/// The file is let go of when the rows are committed.
pub struct SegmentToken {
    wal_path: Option<PathBuf>,
    /// The bytes of that file.
    logged: u64,
    /// What the requests in it are remembered by.
    keys: Vec<crate::seen::Key>,
    /// Its last frame in the log ([`Segment::synced`]).
    synced: Option<crate::wal::Synced>,
}

/// Let go of the WAL files behind rows that go no further: a stage that
/// measures and keeps nothing.
fn let_go(tokens: &mut Vec<SegmentToken>) {
    let paths: Vec<PathBuf> = tokens.drain(..).filter_map(|token| token.wal_path).collect();
    crate::wal::let_go(&paths);
}

/// The WAL files behind the rows of one batch, shared by the files the batch
/// was written as. They are let go of when every one of those files has been
/// committed; a file that never is leaves them for the next start to replay.
pub struct BatchTokens {
    tokens: Mutex<Vec<SegmentToken>>,
    /// The files the batch was written as: one more than was first said
    /// for each of them that was cut in two as it was built
    /// ([`BatchTokens::another`]).
    files: AtomicUsize,
    uncommitted: AtomicUsize,
    /// The batch's place among those stored and not yet committed, given
    /// back with its last file's commit ([`crate::sink::Waiting`]).
    place: Mutex<Option<crate::sink::Place>>,
}

impl BatchTokens {
    pub fn new(tokens: Vec<SegmentToken>, files: usize, place: Option<crate::sink::Place>) -> Arc<Self> {
        Arc::new(BatchTokens { tokens: Mutex::new(tokens), files: AtomicUsize::new(files), uncommitted: AtomicUsize::new(files), place: Mutex::new(place) })
    }

    /// How many files the batch was written as: they go into the table in
    /// one commit.
    pub fn files(&self) -> usize {
        self.files.load(SeqCst)
    }

    /// The batch is written as one file more than was said: one of its
    /// files was cut in two as it was built. Its worker says so before it
    /// hands over the file ahead of the cut, so the files handed over are
    /// never all of the batch's while one is still to come, and the commit
    /// that takes the batch whole waits for the last.
    pub fn another(&self) {
        self.uncommitted.fetch_add(1, AcqRel);
        self.files.fetch_add(1, SeqCst);
    }

    /// The WAL files behind the batch's rows.
    pub fn wal_paths(&self) -> Vec<PathBuf> {
        self.tokens.lock().expect("no holder panics").iter().filter_map(|token| token.wal_path.clone()).collect()
    }

    /// What the requests behind the batch's rows are remembered by, given
    /// once: to the commit that puts them in the table, which keeps them
    /// beside the log before the log lets go of them.
    pub fn take_keys(&self) -> Vec<crate::seen::Key> {
        self.tokens.lock().expect("no holder panics").iter_mut().flat_map(|token| std::mem::take(&mut token.keys)).collect()
    }

    /// The last frames of the segments behind the batch's rows: the commit
    /// that puts the rows in the table waits until the log holds them
    /// ([`crate::wal::Synced`]).
    pub fn frames(&self) -> Vec<crate::wal::Synced> {
        self.tokens.lock().expect("no holder panics").iter().filter_map(|token| token.synced.clone()).collect()
    }

    /// One of the batch's files is in the table. With the last of them the
    /// batch's rows all are, and its WAL files are returned: they are the
    /// caller's to let go of ([`crate::wal::let_go`]).
    #[must_use]
    pub fn committed(&self) -> Vec<PathBuf> {
        if self.uncommitted.fetch_sub(1, AcqRel) == 1 {
            let tokens = std::mem::take(&mut *self.tokens.lock().expect("no holder panics"));
            drop(self.place.lock().expect("no holder panics").take());
            return tokens.into_iter().filter_map(|token| token.wal_path).collect();
        }
        Vec::new()
    }
}

/// For the test of a server that dies between two files of one request: the
/// tables, each by its address, whose batches hold no more than so many
/// bytes in a column, and the files that are handed over before the worker
/// stands still for good.
#[cfg(test)]
pub(crate) static STANDS_STILL_AFTER: Mutex<Vec<(String, usize, usize)>> = Mutex::new(Vec::new());

/// What [`STANDS_STILL_AFTER`] says of the table at `address`.
#[cfg(test)]
fn stands_still_after(address: &str) -> Option<(usize, usize)> {
    STANDS_STILL_AFTER.lock().expect("the tables whose worker is to stop").iter().find(|(table, ..)| table == address).map(|&(_, bytes, files)| (bytes, files))
}

/// How far a worker takes each batch. The shorter stages exist to measure
/// where the time goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    /// Decode into columns, then drop the batch.
    Decode,
    /// Decode, sort and encode Parquet, then drop the file.
    Encode,
    /// Everything, including handing the file to the uploader.
    Full,
}

impl FromStr for Stage {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        Ok(match s {
            "decode" => Stage::Decode,
            "encode" => Stage::Encode,
            "full" => Stage::Full,
            other => bail!("unknown stage {other:?}: use decode, encode or full"),
        })
    }
}

#[derive(Debug, Clone)]
pub struct PipelineConfig {
    /// The table the rows are written as.
    pub shape: Shape,
    /// How the table's files are divided.
    pub partition: Partition,
    pub workers: usize,
    /// Flush a batch at this many rows...
    pub batch_rows: usize,
    /// ...or this many decoded OTLP bytes...
    pub batch_bytes: usize,
    /// ...or when its oldest row has waited this long.
    pub max_batch_age: Duration,
    /// The order of the rows in each file.
    pub order: RowOrder,
    pub parquet: ParquetOptions,
    pub stage: Stage,
    /// Indexes and summaries to build for each file.
    pub index: IndexSet,
    /// The most different terms the text of one row group of a file may
    /// hold, which is of a file's rows where a file is one row group: a
    /// file is ended where its index's table of terms has as many, and the
    /// batch's other rows begin another ([`index::build_within`]). A term
    /// longer than sixteen bytes counts as [`index::LONG_TERM_COUNTS`].
    /// Zero is no bound.
    pub max_file_terms: usize,
    /// The table's place, for what a worker says of it in the log. Empty
    /// where there is no store.
    pub table: String,
    /// Segments queued ahead of the workers before producers block.
    pub queue_depth: usize,
    /// Write a batch's late rows to a file of their own
    /// ([`crate::batch::late_rows`]).
    pub late_files: bool,
    /// Carry the maps of a resource and a scope from the decoder to the
    /// file with each string kept once ([`crate::batch::MapCol::note_sources`]).
    pub repeated_maps: bool,
    /// The count of the workers that hold rows, where the tables of one
    /// server share it ([`Busy`]). Its own, when `None`.
    pub busy: Option<Arc<Busy>>,
    /// The memory that the server's tables are held to together. `None`
    /// for a pipeline by itself that is held to none.
    pub held: Option<Arc<Held>>,
    /// A worker that joined for a backlog ends when nothing has waited for
    /// it for this long, and begins again with the next backlog: the
    /// threads of a table follow what it is sent. Zero keeps every worker
    /// that has begun.
    pub leave: Duration,
    /// The bytes a batch's columns may hold together, whatever its rows:
    /// a request there is no room for the rest of goes on in another file
    /// ([`crate::room`]).
    pub column_bytes: usize,
    /// Where what is mended inside this table's records is counted for the
    /// table, beside the server's own count of it. `None` where the server
    /// writes one table and its count is the table's.
    pub mended: Option<Arc<crate::repairs::Mended>>,
}

/// The workers of one server that hold rows, whichever of its tables they
/// write. Every table a server writes has workers of its own, as many as a
/// server of one table has: what bounds the memory and the processors they
/// take together is that no more of them hold rows at once than the server
/// was given workers. A table's first worker is not held back by this, so
/// that no table waits for another to be done; the others begin a batch
/// only while fewer hold rows than that. A server that is stopping does
/// not hold its workers back: what they then take is what was queued, and
/// the server's memory for requests bounds that.
#[derive(Debug)]
pub struct Busy {
    now: AtomicUsize,
    most: usize,
}

impl Busy {
    pub fn new(most: usize) -> Arc<Busy> {
        Arc::new(Busy { now: AtomicUsize::new(0), most: most.max(1) })
    }

    /// A table's first worker begins a batch: counted, and never refused.
    fn begin(&self) {
        self.now.fetch_add(1, SeqCst);
    }

    /// Another worker begins a batch, if fewer hold rows than may.
    fn try_begin(&self) -> bool {
        self.now.try_update(SeqCst, SeqCst, |now| (now < self.most).then_some(now + 1)).is_ok()
    }

    /// A worker has written its rows out.
    fn end(&self) {
        self.now.fetch_sub(1, SeqCst);
    }

    /// How many hold rows now.
    pub fn now(&self) -> usize {
        self.now.load(SeqCst)
    }
}

/// The different terms the text of one file's rows may hold unless told
/// otherwise: ten times the most a file of Hippodrome's logs or of the hard
/// corpus's held with every term counted as one (393,216), and over two and
/// a half times what such a file counts were every one of its terms longer
/// than sixteen bytes, which count as [`index::LONG_TERM_COUNTS`] each. A
/// table of as many terms is a quarter of a GiB in each worker, half a GiB
/// with what puts its terms in order and places their rows. Rows with eight
/// words of their own each fill it in a batch of 524,288, and rows with two
/// words longer than sixteen bytes.
pub const MAX_FILE_TERMS: usize = 1 << 22;

/// The fewest `--max-file-terms` may be where it is not zero: more than
/// twice the different terms any file of Hippodrome's logs or of the hard
/// corpus's held (393,216 at the most, in files of half a million rows),
/// six times what a file of the first held on average (167,000) and ten
/// times one of the second (102,000). Those are counts with every term as
/// one, where the bound counts a term longer than sixteen bytes as
/// [`index::LONG_TERM_COUNTS`], and how many of those files' terms are
/// that long was not counted: a file of 393,216 terms reaches this floor
/// where five in nine of them are, and one of 167,000 or of 102,000 never
/// does (668,000 and 408,000 at the most). A bound near what ordinary
/// files hold ends every file early and leaves each worker with small
/// batches for good, and a bound of a few terms is a file for every row.
pub const LEAST_FILE_TERMS: usize = 1 << 20;

/// `--max-file-terms` as a server is asked for it: zero, which is no bound,
/// or no fewer than [`LEAST_FILE_TERMS`].
pub fn file_terms_asked(asked: &str) -> Result<usize> {
    let terms: usize = asked.parse().with_context(|| format!("{asked:?} is not a number of terms"))?;
    if terms != 0 && terms < LEAST_FILE_TERMS {
        bail!(
            "a file's rows may hold no fewer than {LEAST_FILE_TERMS} different terms, or 0 for no bound: files of ordinary logs hold a few hundred thousand, and a bound near what they hold ends every file early and leaves each worker with small batches"
        );
    }
    Ok(terms)
}

/// The fewest rows a worker's batches are cut at while its files are ended
/// by their terms: a sixty-fourth of `--batch-rows`, 8,192 rows of the
/// default. Rows that fill a file's table in fewer than that (512 terms of
/// its own in every row, at the defaults) have every batch cut from then
/// on, each file's table bounded as before. Without a floor, one row that
/// alone filled a table left its worker with batches of one row: a file
/// at every segment, and again at each doubling on the way back.
fn least_batch_rows(batch_rows: usize) -> usize {
    (batch_rows / 64).max(1)
}

/// Said in the server's log, and kept where a test asks what was said.
fn say(line: String) {
    #[cfg(test)]
    SAID.with(|said| said.borrow_mut().push(line.clone()));
    eprintln!("{line}");
}

#[cfg(test)]
thread_local! {
    /// What this thread's workers have said ([`say`]).
    static SAID: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

impl Default for PipelineConfig {
    fn default() -> Self {
        PipelineConfig {
            shape: Shape::Otel,
            partition: Partition::None,
            workers: std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4),
            batch_rows: 1 << 20,
            batch_bytes: 512 << 20,
            max_batch_age: Duration::from_secs(5),
            order: RowOrder::Time,
            parquet: ParquetOptions::default(),
            stage: Stage::Full,
            index: IndexSet::default(),
            max_file_terms: MAX_FILE_TERMS,
            table: String::new(),
            queue_depth: 64,
            late_files: true,
            repeated_maps: true,
            busy: None,
            held: None,
            leave: LEAVE,
            column_bytes: crate::room::BATCH_BYTES,
            mended: None,
        }
    }
}

/// Which workers begin a batch when few segments wait.
///
/// Every worker takes from one queue, and a queue hands a segment to
/// whichever worker has waited longest. At full rate that is what is
/// wanted. At a trickle it gives each worker a few rows in turn, and
/// every one of them writes a file of those few when they have aged:
/// sixteen files where one would hold them. So a worker that holds no
/// rows takes a segment only when as many wait as its place asks for,
/// and the first worker always: a trickle is then one worker's, and each
/// worker after it joins as the queue grows. A worker that holds rows
/// takes as before until it has written them.
///
/// A few segments queued in one moment are not a queue that grows: the
/// request threads close their segments on a clock, several can close
/// together, and the workers that hold rows have them decoded within
/// milliseconds. So below [`BACKLOG`] a worker watches the queue for
/// [`GRACE`] and joins only if segments waited all that time.
struct Turns {
    /// Each worker's thread, while it runs.
    threads: Vec<std::sync::Mutex<Option<std::thread::Thread>>>,
    /// The workers that wait for the queue to reach their depth.
    waiting: Vec<AtomicBool>,
    /// The server's workers that hold rows, these among them.
    busy: Arc<Busy>,
    /// Whether each worker has begun. The first has from the start; each
    /// of the others begins, a thread of its own, when the queue reaches
    /// its depth, and ends when nothing has waited for it for
    /// [`Turns::leave`]. A table that one worker keeps up with has one
    /// thread for its rows, and a server of hundreds of such tables has
    /// hundreds of threads, not thousands.
    begun: Vec<AtomicBool>,
    /// How long a worker that joined for a backlog waits for the next
    /// before it ends. Never, when `None`.
    leave: Option<Duration>,
    /// What a worker that begins is made of, until the pipeline stops.
    parts: std::sync::Mutex<Option<Parts>>,
    /// The threads of the workers that have begun.
    handles: std::sync::Mutex<Vec<JoinHandle<()>>>,
    /// The number of each worker's next file, which is part of the file's
    /// name. The pipeline's and not the thread's: a worker that ends and
    /// begins again goes on from where it was. One that began again at
    /// nought gave its files the names of those it had written before, and
    /// stored them in their place.
    files: Vec<AtomicU64>,
    /// Whether a worker has said that a file of the table was ended by its
    /// terms ([`Worker::flush`]). The pipeline's and not the worker's: it
    /// is said once for the pipeline, whichever worker is first and however
    /// often its thread ends and begins again. A table has a new pipeline
    /// each time its server starts, and each time the server opens it
    /// again after closing it for want of requests: it is said once more
    /// then.
    said_cut: AtomicBool,
    /// Whether one has said, in the same way, that a request was written as
    /// more files than one ([`crate::room`]).
    said_large: AtomicBool,
}

/// What every worker of a pipeline has: [`Worker`], but for its number.
struct Parts {
    node: String,
    cfg: PipelineConfig,
    props: parquet::file::properties::WriterProperties,
    rx: flume::Receiver<Segment>,
    uploader: Arc<Uploader>,
    metrics: Arc<Metrics>,
}

/// Segments waiting that are taken for a backlog at sight.
const BACKLOG: usize = 4;
/// How long a worker waits for the segment that begins its next batch
/// before it lets go of what it keeps between batches ([`Turns::first`]).
/// Longer than a segment is old when it is closed, so that the one worker
/// of a table with a trickle of rows keeps what it has.
const REST: Duration = Duration::from_secs(2);
/// How long a worker that joined for a backlog waits for the next before
/// its thread ends ([`PipelineConfig::leave`]). A table has a moment's
/// backlog now and then, whatever it is sent: when the store is slow for a
/// second, or a merge has the processors. Each such moment began a worker
/// that then stayed, and 300 small tables at a steady 500 rows a second
/// each had 2,900 threads after seven minutes and 5,200 after an hour.
pub const LEAVE: Duration = Duration::from_secs(30);
/// How long fewer than that are watched before a worker joins for them.
const GRACE: Duration = Duration::from_millis(20);

impl Turns {
    /// The turns of `workers` workers that whoever calls this has begun.
    fn new(workers: usize, busy: Arc<Busy>) -> Turns {
        Turns {
            threads: (0..workers).map(|_| std::sync::Mutex::new(None)).collect(),
            waiting: (0..workers).map(|_| AtomicBool::new(false)).collect(),
            busy,
            begun: (0..workers).map(|_| AtomicBool::new(true)).collect(),
            leave: None,
            parts: std::sync::Mutex::new(None),
            handles: std::sync::Mutex::new(Vec::new()),
            files: (0..workers).map(|_| AtomicU64::new(0)).collect(),
            said_cut: AtomicBool::new(false),
            said_large: AtomicBool::new(false),
        }
    }

    /// The name of worker `id`'s next file, without its directory and its
    /// ending: the pipeline's own name (`node`), the worker and the file's
    /// number, which no other file of the pipeline has. A file of late
    /// rows says so in its name: see `crate::batch::is_late`.
    fn file_name(&self, node: &str, id: usize, late: bool) -> String {
        format!("{}{}-{:02}-{:06}", if late { "late-" } else { "" }, node, id, self.files[id].fetch_add(1, Relaxed))
    }

    /// The turns of the workers made of `parts`, none of which has begun.
    fn of(parts: Parts, busy: Arc<Busy>) -> Turns {
        let mut turns = Turns::new(parts.cfg.workers, busy);
        turns.leave = (!parts.cfg.leave.is_zero()).then_some(parts.cfg.leave);
        turns.begun.iter().for_each(|begun| begun.store(false, SeqCst));
        *turns.parts.lock().expect("the workers' parts") = Some(parts);
        turns
    }

    /// Worker `id` begins, unless it has or the pipeline is stopping.
    fn begin(self: &Arc<Self>, id: usize) {
        let parts = self.parts.lock().expect("the workers' parts");
        let Some(parts) = parts.as_ref() else { return };
        if self.begun[id].swap(true, SeqCst) {
            return;
        }
        let worker = Worker {
            id,
            node: parts.node.clone(),
            cfg: parts.cfg.clone(),
            props: parts.props.clone(),
            rx: parts.rx.clone(),
            uploader: parts.uploader.clone(),
            metrics: parts.metrics.clone(),
            turns: self.clone(),
        };
        let handle = std::thread::Builder::new().name(format!("worker-{id}")).spawn(move || worker.run()).expect("spawn worker");
        let mut handles = self.handles.lock().expect("the workers' threads");
        // Those that have left need no waiting for.
        handles.retain(|handle| !handle.is_finished());
        handles.push(handle);
    }

    /// No worker begins from here on, and those that have are waited for:
    /// they end when the queue has no sender left and they have written
    /// their rows out.
    fn end(&self) {
        drop(self.parts.lock().expect("the workers' parts").take());
        loop {
            let Some(handle) = self.handles.lock().expect("the workers' threads").pop() else { break };
            let _ = handle.join();
        }
    }

    /// The segments that wait before worker `id` begins a batch: none for
    /// the first, one for the next four and two for the rest. No more than
    /// two, because a server lets only so many segments be open, queued
    /// and decoded at once, and two can always wait.
    fn depth(id: usize) -> usize {
        match id {
            0 => 0,
            1..=4 => 1,
            _ => 2,
        }
    }

    /// The segment that begins a batch of worker `id`, taken in its turn.
    /// The worker holds rows from then on, and is counted so
    /// ([`Turns::written`] when it has written them out).
    ///
    /// `rest` is called once if none has come after [`REST`], or if the
    /// server's memory has no room for a batch of this worker: a worker
    /// keeps room for a batch like its last, and the strings it has met,
    /// and one that has nothing to do is to hold neither. The workers that
    /// joined for a backlog would otherwise each keep a batch's worth for
    /// as long as the server runs.
    ///
    /// A worker other than the first has [`NoMore::Left`] when nothing has
    /// waited for it for [`Turns::leave`]: it is to end, and the queue's
    /// next reaching its depth begins it again.
    fn first<T>(&self, id: usize, rx: &flume::Receiver<T>, rest: &mut dyn FnMut(), holds: &mut crate::held::Batch) -> Result<T, NoMore> {
        let depth = Turns::depth(id);
        if depth == 0 {
            return match rx.recv_timeout(REST) {
                Ok(segment) => {
                    self.busy.begin();
                    Ok(segment)
                }
                Err(flume::RecvTimeoutError::Timeout) => {
                    rest();
                    rx.recv().inspect(|_| self.busy.begin()).map_err(|_| NoMore::Closed)
                }
                Err(flume::RecvTimeoutError::Disconnected) => Err(NoMore::Closed),
            };
        }
        let waiting = &self.waiting[id];
        let (from, mut rested) = (Instant::now(), false);
        loop {
            if !rested && from.elapsed() >= REST {
                rest();
                rested = true;
            }
            if rx.is_disconnected() {
                // The server is stopping: what is queued is anybody's.
                return rx.recv().inspect(|_| self.busy.begin()).map_err(|_| NoMore::Closed);
            }
            if self.leave.is_some_and(|leave| from.elapsed() >= leave) && rx.len() < depth {
                // Said before the thread ends, so that whoever queues next
                // finds this worker not begun.
                self.begun[id].store(false, SeqCst);
                return Err(NoMore::Left);
            }
            if rx.len() >= depth && self.stays(rx, depth) {
                let room = holds.joins();
                if !(room && self.busy.try_begin()) {
                    // As many of the server's workers hold rows as may,
                    // those of its other tables among them, or as its
                    // memory has room for: look again when some have had
                    // time to write theirs out. One that memory has no
                    // room for keeps none meanwhile.
                    holds.ended();
                    if !room && !std::mem::replace(&mut rested, true) {
                        rest();
                    }
                    std::thread::park_timeout(Duration::from_millis(5));
                    continue;
                }
                match rx.try_recv() {
                    Ok(segment) => return Ok(segment),
                    Err(flume::TryRecvError::Disconnected) => {
                        holds.ended();
                        self.busy.end();
                        return Err(NoMore::Closed);
                    }
                    Err(flume::TryRecvError::Empty) => {
                        holds.ended();
                        self.busy.end();
                    }
                }
            }
            // Say so before looking again, so that a sender that queues
            // between the look and the wait finds this worker waiting.
            waiting.store(true, SeqCst);
            if rx.len() < depth && !rx.is_disconnected() {
                std::thread::park_timeout(Duration::from_millis(250));
            }
            waiting.store(false, SeqCst);
        }
    }

    /// A worker that held rows has written them out.
    fn written(&self) {
        self.busy.end();
    }

    /// Whether the `depth` segments that wait are a backlog: there are
    /// [`BACKLOG`] of them, or as many are still there at every look for
    /// [`GRACE`].
    fn stays<T>(&self, rx: &flume::Receiver<T>, depth: usize) -> bool {
        let from = Instant::now();
        loop {
            let waits = rx.len();
            if waits >= BACKLOG || rx.is_disconnected() {
                return true;
            }
            if waits < depth {
                return false;
            }
            if from.elapsed() >= GRACE {
                return true;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// A segment was queued and `depth` now wait: wake the first waiting
    /// worker whose turn that is, or have the first that has not begun
    /// begin, which looks at the queue itself.
    fn queued(self: &Arc<Self>, depth: usize) {
        if depth == 0 {
            return;
        }
        for (id, waiting) in self.waiting.iter().enumerate().skip(1) {
            if Turns::depth(id) > depth {
                break;
            }
            if !self.begun[id].load(SeqCst) {
                self.begin(id);
                break;
            }
            if waiting.swap(false, SeqCst) {
                if let Some(thread) = self.threads[id].lock().expect("a worker's thread").as_ref() {
                    thread.unpark();
                }
                break;
            }
        }
    }
}

/// Why a worker has no segment to begin a batch with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NoMore {
    /// The pipeline is stopping, and nothing is queued.
    Closed,
    /// Nothing has waited for this worker for long enough: it ends.
    Left,
}

pub struct Pipeline {
    tx: flume::Sender<Segment>,
    metrics: Arc<Metrics>,
    turns: Arc<Turns>,
    refused: Arc<crate::sink::Refused>,
}

/// A pipeline's name out of the v7 UUID made for it, as its 32 characters:
/// the twelve of its millisecond and the last eight of its random ones.
fn pipeline_name(uuid: &str) -> String {
    format!("{}{}", &uuid[..12], &uuid[uuid.len() - 8..])
}

impl Pipeline {
    pub fn start(cfg: PipelineConfig, uploader: Arc<Uploader>, metrics: Arc<Metrics>) -> Result<Pipeline> {
        if cfg.partition == Partition::Day && cfg.order != RowOrder::Time {
            bail!("files divided by day are cut from rows in time order: --partition day needs --order time");
        }
        let (tx, rx) = flume::bounded::<Segment>(cfg.queue_depth);
        #[cfg(test)]
        let cfg = match stands_still_after(&cfg.table) {
            Some((column_bytes, _)) => PipelineConfig { column_bytes, ..cfg },
            None => cfg,
        };
        let mut parquet = cfg.parquet.clone();
        parquet.order = cfg.order;
        let props = writer_properties(&parquet, cfg.shape)?;
        // The pipeline's name, which begins the name of every file it
        // writes. A v7 UUID begins with the millisecond it was made in and
        // ends with random bits, and the name is both. The 32 random bits
        // alone would come up twice among ten thousand pipelines of a
        // table about one time in a hundred, and a table has a new
        // pipeline with every server that starts and every time it is
        // opened again after it was closed for want of requests: two of
        // one name give two files one name.
        let node = pipeline_name(&uuid::Uuid::now_v7().simple().to_string());
        let busy = cfg.busy.clone().unwrap_or_else(|| Busy::new(cfg.workers));
        let refused = uploader.refused().clone();
        let turns = Arc::new(Turns::of(Parts { node, cfg, props, rx, uploader, metrics: metrics.clone() }, busy));
        // The first worker takes what comes; the others begin when it is
        // more than the first keeps up with ([`Turns::queued`]).
        if !turns.begun.is_empty() {
            turns.begin(0);
        }
        Ok(Pipeline { tx, metrics, turns, refused })
    }

    /// A handle producers use to queue segments.
    pub fn sender(&self) -> SegmentSender {
        SegmentSender { tx: self.tx.clone(), metrics: self.metrics.clone(), turns: self.turns.clone(), refused: self.refused.clone() }
    }

    /// The table's place as this pipeline's workers say it in the log.
    #[cfg(test)]
    pub(crate) fn table(&self) -> String {
        self.turns.parts.lock().unwrap().as_ref().map_or(String::new(), |parts| parts.cfg.table.clone())
    }

    /// Stop accepting segments, let the workers flush, and wait for them.
    pub fn shutdown(self) {
        drop(self.tx);
        self.turns.end();
    }
}

#[derive(Clone)]
pub struct SegmentSender {
    tx: flume::Sender<Segment>,
    metrics: Arc<Metrics>,
    turns: Arc<Turns>,
    refused: Arc<crate::sink::Refused>,
}

/// A [`SegmentSender`] held weakly ([`SegmentSender::weak`]).
pub(crate) struct WeakSegmentSender {
    tx: flume::WeakSender<Segment>,
    metrics: Arc<Metrics>,
    turns: Arc<Turns>,
    refused: Arc<crate::sink::Refused>,
}

impl WeakSegmentSender {
    /// The sender, while another is there.
    pub(crate) fn upgrade(&self) -> Option<SegmentSender> {
        Some(SegmentSender { tx: self.tx.upgrade()?, metrics: self.metrics.clone(), turns: self.turns.clone(), refused: self.refused.clone() })
    }
}

impl SegmentSender {
    fn account(&self) {
        self.metrics.segments.fetch_add(1, Relaxed);
        self.metrics.queue_depth.fetch_add(1, Relaxed);
    }

    /// Whether the store takes the files the segments become.
    pub(crate) fn refused(&self) -> &crate::sink::Refused {
        &self.refused
    }

    /// One that keeps nobody's workers waiting for it: the pipeline's
    /// workers end when its other senders are gone, and it then sends
    /// nothing.
    pub(crate) fn weak(&self) -> WeakSegmentSender {
        WeakSegmentSender { tx: self.tx.downgrade(), metrics: self.metrics.clone(), turns: self.turns.clone(), refused: self.refused.clone() }
    }

    /// How many segments wait in the queue now: none where nobody is left
    /// to take them, as a send then ends at once.
    pub fn queued(&self) -> usize {
        if self.tx.is_disconnected() { 0 } else { self.tx.len() }
    }

    /// Queue a segment from a plain thread, blocking while the queue is full.
    pub fn send(&self, segment: Segment) -> bool {
        self.account();
        let sent = self.tx.send(segment).is_ok();
        self.turns.queued(self.tx.len());
        sent
    }

    /// Queue a segment from async code, waiting while the queue is full.
    ///
    /// The segment is on its way from the first poll, whatever becomes of
    /// the future: where the queue is full it waits on a task of its own,
    /// which this waits for. A request whose sender has gone is dropped
    /// where it waits, and the segment it was closing holds the rows of
    /// other requests, acknowledged ones among them.
    pub async fn send_async(&self, segment: Segment) -> bool {
        self.account();
        let segment = match self.tx.try_send(segment) {
            Ok(()) => {
                self.turns.queued(self.tx.len());
                return true;
            }
            Err(flume::TrySendError::Disconnected(_)) => return false,
            Err(flume::TrySendError::Full(segment)) => segment,
        };
        let handing = Handing::begin(&self.metrics);
        let (tx, turns) = (self.tx.clone(), self.turns.clone());
        let sent = tokio::spawn(async move {
            let _handing = handing;
            let sent = tx.send_async(segment).await.is_ok();
            turns.queued(tx.len());
            sent
        });
        sent.await.unwrap_or(false)
    }

    /// A sender into a queue of `depth` that nothing reads but the test.
    #[cfg(test)]
    pub(crate) fn to_a_queue(depth: usize) -> (SegmentSender, flume::Receiver<Segment>) {
        let (tx, rx) = flume::bounded(depth);
        let metrics = Arc::new(Metrics::default());
        let refused = crate::sink::Refused::new("a queue".into(), metrics.clone(), crate::sink::Waiting::new(1, 0, 1));
        (SegmentSender { tx, metrics, turns: Arc::new(Turns::new(1, Busy::new(1))), refused }, rx)
    }
}

/// A segment on its way into a full queue, counted for as long as it is.
struct Handing(Arc<Metrics>);

impl Handing {
    fn begin(metrics: &Arc<Metrics>) -> Handing {
        metrics.segments_handing.fetch_add(1, Relaxed);
        Handing(metrics.clone())
    }
}

impl Drop for Handing {
    fn drop(&mut self) {
        self.0.segments_handing.fetch_sub(1, Relaxed);
    }
}

struct Worker {
    id: usize,
    node: String,
    cfg: PipelineConfig,
    props: parquet::file::properties::WriterProperties,
    rx: flume::Receiver<Segment>,
    uploader: Arc<Uploader>,
    metrics: Arc<Metrics>,
    turns: Arc<Turns>,
}

impl Worker {
    /// A batch with nothing in it and nothing kept from those before.
    fn fresh(&self) -> Rows {
        let mut batch = Rows::new(self.cfg.shape);
        if self.cfg.repeated_maps {
            // A resource's map is a few numbers in each of its rows on the
            // way to the file, and whoever builds an index of its
            // attributes reads it once.
            batch.note_sources();
        }
        batch
    }

    fn run(self) {
        *self.turns.threads[self.id].lock().expect("a worker's thread") = Some(std::thread::current());
        let m = &self.metrics;
        let mut batch = self.fresh();
        let mut tokens: Vec<SegmentToken> = Vec::new();
        // The batch some of whose files are written while a segment of its
        // is still being decoded.
        let mut open: Option<Arc<BatchTokens>> = None;
        let mut oldest: Option<Instant> = None;
        let mut mended_said: Option<Instant> = None;
        // Compressed size of the previous file, to size the next output buffer.
        let mut size_hint = 0usize;
        let mut scratch = index::Scratch::default();
        // Workers that start together would fill and flush together, and
        // while they all encode nobody takes segments. Each worker cuts its
        // first batch at a different fraction, which spreads the flushes
        // evenly from then on.
        let mut share = (self.id + 1) as f64 / self.cfg.workers.max(1) as f64;
        // The rows this worker's batches are cut at: fewer than asked for
        // while its files are cut by their terms ([`Worker::flush`]). The
        // thread's and not the pipeline's: a worker that ends for want of
        // a backlog ([`LEAVE`]) begins again at what was asked, and its
        // first batch of such rows is cut once more.
        let mut batch_rows = self.cfg.batch_rows;
        // Whether this worker is counted among those that hold rows.
        let mut counted = false;
        // What it holds, in the count of the server's.
        let mut holds = self.cfg.held.clone().unwrap_or_else(|| Held::none(m.clone())).batch();

        loop {
            let idle = Instant::now();
            let received = match oldest {
                Some(t) => {
                    holds.rests();
                    self.rx.recv_timeout(self.cfg.max_batch_age.saturating_sub(t.elapsed()))
                }
                None => {
                    if std::mem::take(&mut counted) {
                        self.turns.written();
                    }
                    let mut rest = || {
                        // Room for a batch like the last, the maps and the
                        // strings met, what the indexes were built in.
                        batch = self.fresh();
                        scratch = index::Scratch::default();
                        m.workers_rested.fetch_add(1, Relaxed);
                    };
                    match self.turns.first(self.id, &self.rx, &mut rest, &mut holds) {
                        Ok(segment) => {
                            counted = true;
                            Ok(segment)
                        }
                        Err(NoMore::Closed) => Err(flume::RecvTimeoutError::Disconnected),
                        // It holds no rows, and is not counted as holding any.
                        Err(NoMore::Left) => {
                            m.workers_left.fetch_add(1, Relaxed);
                            return;
                        }
                    }
                }
            };
            m.idle_ns.fetch_add(idle.elapsed().as_nanos() as u64, Relaxed);

            let (mut closed, mut ends) = (false, false);
            match received {
                Ok(segment) => {
                    m.queue_depth.fetch_sub(1, Relaxed);
                    let Segment { payloads, from, permit, .. } = segment;
                    // The claim on the WAL file goes before the rows: a
                    // batch that is written before they are all decoded is
                    // of this segment too.
                    tokens.push(SegmentToken { wal_path: segment.wal_path, logged: segment.logged, keys: segment.keys, synced: segment.synced });
                    oldest.get_or_insert(segment.created);
                    let mut t = Instant::now();
                    let mut rows = 0usize;
                    let mut mended = [0u64; 3];
                    for (at, payload) in payloads.iter().enumerate() {
                        let mut put = 0usize;
                        // What was mended in this request, for its sender
                        // to be told when it next sends.
                        let mut here = [0u64; 3];
                        let mut place = Place::default();
                        loop {
                            let may_hold = crate::room::may_hold(batch.raw_bytes() + payload.len(), self.cfg.column_bytes);
                            let (more, whole) = batch.decode_from(payload, &mut place, may_hold);
                            put += more;
                            for (here, one) in here.iter_mut().zip(crate::repairs::take()) {
                                *here += one;
                            }
                            if whole {
                                break;
                            }
                            // The columns have no room for more of it: what
                            // they hold is written, and the rest goes to
                            // other files of the same commit, since a commit
                            // takes a segment whole.
                            // Said of a request that fills them by itself.
                            let alone = more > 0 && batch.rows() == more;
                            m.decode_ns.fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
                            holds.holds(crate::held::of_rows(batch.raw_bytes(), batch.bytes(), batch.rows()));
                            self.flush_or_stop(&mut batch, &mut holds, &mut tokens, &mut open, true, &mut size_hint, &mut scratch, &mut batch_rows);
                            // A batch is reckoned with a resource's attributes
                            // kept once, whatever this server is told
                            // (`--repeated-maps`): so they are from here on.
                            batch.note_sources();
                            m.files_cut_by_bytes.fetch_add(1, Relaxed);
                            if alone && !self.turns.said_large.swap(true, SeqCst) {
                                say(format!(
                                    "table {}: the rows of one request of {} bytes are more than the columns of one batch can hold, and were written as files of their own, in one commit. Something it says once is written in every row under it and is long, or its rows are. Said once each time the table is opened; counted at /metrics as siglake_files_cut_by_bytes.",
                                    if self.cfg.table.is_empty() { "(not stored)" } else { &self.cfg.table },
                                    payload.len()
                                ));
                            }
                            t = Instant::now();
                        }
                        rows += put;
                        if here != [0; 3] {
                            for (sum, one) in mended.iter_mut().zip(here) {
                                *sum += one;
                            }
                            if let Some(Some(untold)) = from.get(at) {
                                untold.add(here);
                            }
                        }
                    }
                    // What was malformed inside a record and mended: counted, and said
                    // in the log at most once a minute, for an operator whose
                    // senders say nothing of what they are told.
                    if mended != [0; 3] {
                        m.repaired_text.fetch_add(mended[0], Relaxed);
                        m.repaired_cut.fetch_add(mended[1], Relaxed);
                        m.repaired_ids.fetch_add(mended[2], Relaxed);
                        if let Some(table) = &self.cfg.mended {
                            table.add(mended);
                        }
                        if mended_said.map_or(true, |said| said.elapsed() >= Duration::from_secs(60)) {
                            mended_said = Some(Instant::now());
                            eprintln!(
                                "worker {}: records with something malformed inside were taken and mended: {} texts that are not UTF-8, {} fields cut short, {} ids of the wrong length (counted at /metrics as siglake_repaired_text, siglake_repaired_cut and siglake_repaired_ids; said here at most once a minute)",
                                self.id, mended[0], mended[1], mended[2]
                            );
                        }
                    }
                    m.decode_ns.fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
                    m.rows_decoded.fetch_add(rows as u64, Relaxed);
                    m.bytes_decoded.fetch_add(segment.bytes as u64, Relaxed);
                    // This frees the payloads and their permit; only the
                    // claim on the WAL file lives on.
                    drop((payloads, permit));
                    ends = holds.holds(crate::held::of_rows(batch.raw_bytes(), batch.bytes(), batch.rows()));
                }
                Err(flume::RecvTimeoutError::Timeout) => {}
                Err(flume::RecvTimeoutError::Disconnected) => closed = true,
            }

            let full = batch.rows() as f64 >= batch_rows as f64 * share
                || batch.raw_bytes() as f64 >= self.cfg.batch_bytes as f64 * share
                // Before a request finds no room and is cut in two.
                || batch.bytes() + self.cfg.column_bytes / 16 >= crate::room::may_hold(batch.raw_bytes(), self.cfg.column_bytes);
            let aged = oldest.is_some_and(|t| t.elapsed() >= self.cfg.max_batch_age);
            if batch.rows() > 0 && (full || aged || closed || ends || open.is_some()) {
                if ends && !(full || aged) {
                    m.batches_cut_by_memory.fetch_add(1, Relaxed);
                }
                self.flush_or_stop(&mut batch, &mut holds, &mut tokens, &mut open, false, &mut size_hint, &mut scratch, &mut batch_rows);
                oldest = None;
                share = 1.0;
            }
            if closed {
                if counted {
                    self.turns.written();
                }
                break;
            }
        }
    }

    /// [`Worker::flush`], which is not to fail.
    #[allow(clippy::too_many_arguments)]
    fn flush_or_stop(&self, builder: &mut Rows, holds: &mut crate::held::Batch, tokens: &mut Vec<SegmentToken>, open: &mut Option<Arc<BatchTokens>>, more: bool, size_hint: &mut usize, scratch: &mut index::Scratch, batch_rows: &mut usize) {
        if let Err(err) = self.flush(builder, holds, tokens, open, more, size_hint, scratch, batch_rows) {
            // Nothing sensible can continue from a failed encode: the rows
            // are acknowledged. Stop the process so the WAL replays them.
            eprintln!("worker {}: flush failed: {err:#}", self.id);
            std::process::abort();
        }
    }

    /// Write the rows held as files of one batch. With `more` to come of
    /// the segment decoded last, the batch is left `open`, and what is
    /// flushed next is files of it as well.
    #[allow(clippy::too_many_arguments)]
    fn flush(
        &self,
        builder: &mut Rows,
        holds: &mut crate::held::Batch,
        tokens: &mut Vec<SegmentToken>,
        open: &mut Option<Arc<BatchTokens>>,
        more: bool,
        size_hint: &mut usize,
        scratch: &mut index::Scratch,
        batch_rows: &mut usize,
    ) -> Result<()> {
        let m = &self.metrics;
        // What a batch was built in goes back to the allocator, which keeps
        // it for a second: long enough for a worker of long rows to have
        // taken three batches' memory. One that was ended by its bytes, which
        // none of ordinary rows is, and those that go on with its request
        // have it given back as they let go of it.
        let long = more || open.is_some();
        let give_back = || {
            if long {
                #[cfg(not(test))]
                crate::heap::collect(crate::heap::Give::All);
                #[cfg(test)]
                tests::GAVE_BACK.set(tests::GAVE_BACK.get() + 1);
            }
        };
        // No more batches are written at one time than there is room for.
        let mut writing = holds.writes();
        #[cfg(test)]
        tests::paused(&self.cfg.table);
        let (batch, info) = builder.finish();
        if self.cfg.stage == Stage::Decode {
            let_go(tokens);
            return Ok(());
        }

        // The batch's late rows, when it has any, apart from the rest: two
        // files. A table divided by day has a file for every day already.
        let late = match self.cfg.late_files && self.cfg.partition == Partition::None {
            true => {
                let t = Instant::now();
                let ts = batch.column_by_name(crate::batch::col::TIMESTAMP_NS).context("timestamp_ns column")?;
                let late = late_rows(ts.as_primitive::<Int64Type>().values(), info.min_ts_ns, info.max_ts_ns);
                m.late_ns.fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
                late
            }
            false => None,
        };
        // The rows in their order, the late ones after the others: the one
        // gather that orders the rows parts them too.
        let t = Instant::now();
        let arrived = batch;
        let (batch, own_rows) = match (self.cfg.order, late.as_deref()) {
            (RowOrder::Time, None) if info.sorted => (arrived.clone(), info.rows),
            (RowOrder::Time, late) => sort_by_time_apart(&arrived, late)?,
            (RowOrder::Service | RowOrder::ServiceSeverity | RowOrder::ServiceSeverityText | RowOrder::ServiceSeverityBody | RowOrder::ServiceScopeSeverity, late) => {
                match self.cfg.shape {
                    Shape::Traces => sort_spans_apart(&arrived, self.cfg.order, late)?,
                    Shape::Metrics => sort_points_apart(&arrived, self.cfg.order, late)?,
                    Shape::Otel => sort_by_service_apart(&arrived, self.cfg.order, late)?,
                }
            }
            (_, Some(late)) => late_rows_apart(&arrived, late)?,
            (_, None) => (arrived.clone(), info.rows),
        };
        // The rows as they arrived are let go of before their index is built
        // and their file written: held to the end of both they were as much
        // again as the batch.
        drop(arrived);
        give_back();
        m.sort_ns.fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
        let mut pieces: Vec<(RecordBatch, BatchInfo, bool)> = Vec::new();
        if late.is_none() || own_rows == 0 || own_rows == batch.num_rows() {
            pieces.push((batch, info, false));
        } else {
            let ts = batch.column_by_name(crate::batch::col::TIMESTAMP_NS).context("timestamp_ns column")?.as_primitive::<Int64Type>().values().clone();
            for (start, rows, is_late) in [(0, own_rows, false), (own_rows, batch.num_rows() - own_rows, true)] {
                let (min_ts_ns, max_ts_ns) = ts[start..start + rows].iter().fold((i64::MAX, i64::MIN), |(min, max), &t| (min.min(t), max.max(t)));
                let raw_bytes = (info.raw_bytes as u128 * rows as u128 / info.rows.max(1) as u128) as usize;
                pieces.push((batch.slice(start, rows), BatchInfo { rows, raw_bytes, min_ts_ns, max_ts_ns, ..info }, is_late));
            }
            m.late_rows.fetch_add((batch.num_rows() - own_rows) as u64, Relaxed);
        }

        let mut parts: Vec<(RecordBatch, BatchInfo, Option<i32>, bool)> = Vec::new();
        for (batch, info, late) in pieces {
            // A table divided by day gets one file per UTC day. The rows are in
            // time order, so a day is a run of them.
            match self.cfg.partition {
                Partition::None => parts.push((batch, info, None, late)),
                Partition::Day => {
                    let ts = batch.column_by_name(crate::batch::col::TIMESTAMP_NS).context("timestamp_ns column")?;
                    let ts = ts.as_primitive::<Int64Type>().values();
                    for (start, rows, day) in day_runs(ts) {
                        let info = BatchInfo { rows, min_ts_ns: ts[start], max_ts_ns: ts[start + rows - 1], ..info };
                        parts.push((batch.slice(start, rows), info, Some(day), late));
                    }
                }
            }
        }
        let full = self.cfg.stage == Stage::Full;
        // The batch's place among what waits for its commit comes first:
        // a worker waits here, its rows in hand, when a commit that cannot
        // be made has left as much of the log waiting as may.
        let logged: u64 = tokens.iter().map(|token| token.logged).sum();
        // One with more to come counts a file for it, so that it is never
        // all there before the last of it is.
        let files = parts.len() + usize::from(more);
        let shared = full.then(|| match open.take() {
            Some(shared) => {
                (1..files).for_each(|_| shared.another());
                shared
            }
            None => BatchTokens::new(std::mem::take(tokens), files, Some(self.uploader.place(logged, &mut || writing.aside()))),
        });
        writing.back();
        if more {
            open.clone_from(&shared);
        }

        // Where a file ends by its terms depends on the rows the worker had
        // in hand, which depends on what it took before: the same rows in
        // another batch would be other files. That is safe because no
        // batch is written twice. A flush that fails ends the process,
        // an upload tried again sends the bytes it sent before, and rows
        // read again from the log after a stop are known by their
        // segment's name in the commit that put them in the table.
        //
        // Files ended where their index's table of terms was full, the
        // fewest rows such a file was left, the most terms a table held,
        // and the rows and the terms of the first file that was ended so.
        let (mut cut, mut least, mut held) = (0u64, usize::MAX, 0u64);
        let mut first_cut: Option<(usize, u64)> = None;
        let mut parts = std::collections::VecDeque::from(parts);
        while let Some((batch, info, day, late)) = parts.pop_front() {
            // Indexes refer to rows by position, so they are built on the
            // rows in their final order.
            let t = Instant::now();
            let groups = Groups::of(&batch, &self.props);
            let (indexes, rows) = index::build_within(&batch, self.cfg.shape, &self.cfg.index, &groups.ends, self.cfg.max_file_terms, scratch)?;
            let groups = groups.first(rows);
            held = held.max(indexes.stats.table_terms);
            let (batch, info) = match rows < batch.num_rows() {
                false => (batch, info),
                // The index is of the first rows only: they are a file, and
                // those after them are built next, as another part of the
                // batch. One file more for the batch's commit to wait for.
                true => {
                    let ts = batch.column_by_name(crate::batch::col::TIMESTAMP_NS).context("timestamp_ns column")?.as_primitive::<Int64Type>().values().clone();
                    let part = |start: usize, rows: usize| {
                        let (min_ts_ns, max_ts_ns) = ts[start..start + rows].iter().fold((i64::MAX, i64::MIN), |(min, max), &t| (min.min(t), max.max(t)));
                        let raw_bytes = (info.raw_bytes as u128 * rows as u128 / info.rows.max(1) as u128) as usize;
                        (batch.slice(start, rows), BatchInfo { rows, raw_bytes, min_ts_ns, max_ts_ns, ..info })
                    };
                    let (rest, rest_info) = part(rows, batch.num_rows() - rows);
                    parts.push_front((rest, rest_info, day, late));
                    if let Some(shared) = &shared {
                        shared.another();
                    }
                    (cut, least) = (cut + 1, least.min(rows));
                    first_cut.get_or_insert((rows, indexes.stats.table_terms));
                    part(0, rows)
                }
            };
            if self.cfg.index.any() {
                let s = &indexes.stats;
                m.index_ns.fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
                m.index_time_buckets_ns.fetch_add(s.time_buckets_ns, Relaxed);
                m.index_group_counts_ns.fetch_add(s.group_counts_ns, Relaxed);
                m.index_trigram_ns.fetch_add(s.trigram_ns, Relaxed);
                m.index_inverted_ns.fetch_add(s.inverted_ns, Relaxed);
                m.index_term_bloom_ns.fetch_add(s.term_bloom_ns, Relaxed);
                m.index_footer_bytes.fetch_add(s.footer_bytes, Relaxed);
                m.index_sidecar_bytes.fetch_add(s.sidecar_bytes, Relaxed);
                m.index_terms.fetch_add(s.terms, Relaxed);
                m.index_postings.fetch_add(s.postings, Relaxed);
                m.index_words.fetch_add(s.words, Relaxed);
                m.index_positions_bytes.fetch_add(s.positions_bytes, Relaxed);
                m.index_fields_ns.fetch_add(s.fields_ns, Relaxed);
                m.index_attributes_ns.fetch_add(s.attributes_ns, Relaxed);
                m.index_attribute_terms.fetch_add(s.attribute_terms, Relaxed);
                m.index_attribute_rows.fetch_add(s.attribute_rows, Relaxed);
                m.index_attribute_keyed_rows.fetch_add(s.attribute_keyed_rows, Relaxed);
                m.index_keys_bytes.fetch_add(s.keys_bytes, Relaxed);
            }

            let t = Instant::now();
            let file = encode_in(&batch, &groups, *size_hint + *size_hint / 8, indexes.footer, crate::batch::short_copies_made())?;
            drop(batch);
            give_back();
            m.encode_ns.fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
            m.files_encoded.fetch_add(1, Relaxed);
            m.rows_encoded.fetch_add(info.rows as u64, Relaxed);
            m.parquet_bytes.fetch_add(file.bytes.len() as u64, Relaxed);
            *size_hint = file.bytes.len();

            let Some(shared) = &shared else { continue };
            let name = self.turns.file_name(&self.node, self.id, late);
            // Where siglake 0.5 and Iceberg's own writers put a day's files.
            let directory = day.map_or(String::new(), |day| format!("day_ts={}/", date_of_day(day)));
            let job = FileJob {
                relative_path: format!("data/{directory}{name}.parquet"),
                sidecar: indexes.sidecar.map(|bytes| (format!("index/{name}.puffin"), bytes)),
                summary: indexes.summary,
                bytes: file.bytes,
                metadata: file.metadata,
                rows: info.rows as u64,
                min_ts_ns: info.min_ts_ns,
                max_ts_ns: info.max_ts_ns,
                day,
                tokens: shared.clone(),
            };
            // A worker whose file waits for as long as the store refuses its
            // table's is none of those that hold rows meanwhile: it would
            // else leave the server's other tables one worker each.
            if parts.is_empty() {
                writing.done();
            }
            let busy = |aside: bool| match aside {
                true => self.turns.busy.end(),
                false => self.turns.busy.begin(),
            };
            self.uploader.submit(job, &busy, &mut || writing.aside());
            if !parts.is_empty() {
                writing.back();
            }
            #[cfg(test)]
            if stands_still_after(&self.cfg.table).is_some_and(|(_, files)| self.uploader.handed.lock().unwrap().len() >= files) {
                loop {
                    std::thread::park();
                }
            }
        }
        if cut > 0 {
            // Rows like these fill a file's table of terms before a batch
            // is full: the worker's next batches are of half the rows the
            // shortest file was left, since a batch ends with a segment of
            // the log (up to 32 MiB of requests) and is longer than asked
            // by what the segment holds. Never more rows than were asked
            // for, and no fewer than [`least_batch_rows`].
            *batch_rows = (least / 2).max(least_batch_rows(self.cfg.batch_rows)).min(self.cfg.batch_rows);
            m.files_cut_by_terms.fetch_add(cut, Relaxed);
            if let (Some((rows, terms)), false) = (first_cut, self.turns.said_cut.swap(true, SeqCst)) {
                say(format!(
                    "table {}: a file was ended at {rows} rows, where its index's table of terms held {terms} different terms of their text as --max-file-terms counts them ({}; a term longer than sixteen bytes is counted as {}), and the batch's rows after them were written as files of their own, in the same commit. Rows whose words are mostly their own do this. Worker {}'s batches are of {} rows from now on, and of more again when its files hold few terms. Said once each time the table is opened; counted at /metrics as siglake_files_cut_by_terms.",
                    if self.cfg.table.is_empty() { "(not stored)" } else { &self.cfg.table },
                    self.cfg.max_file_terms,
                    index::LONG_TERM_COUNTS,
                    self.id,
                    *batch_rows
                ));
            }
        } else if *batch_rows < self.cfg.batch_rows && held < self.cfg.max_file_terms as u64 / 4 {
            // Twice the rows hold at most twice the terms: half of what a
            // file may, and what the segment a batch ends with adds.
            *batch_rows = (*batch_rows * 2).min(self.cfg.batch_rows);
        }
        if !full {
            let_go(tokens);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_worker_is_woken_when_the_queue_reaches_its_depth() {
        assert_eq!((0..8).map(Turns::depth).collect::<Vec<_>>(), [0, 1, 1, 1, 1, 2, 2, 2]);
        let turns = Arc::new(Turns::new(8, Busy::new(8)));
        turns.waiting[2].store(true, SeqCst);
        turns.waiting[6].store(true, SeqCst);
        // Nothing waits: nobody is woken.
        turns.queued(0);
        assert!(turns.waiting[2].load(SeqCst) && turns.waiting[6].load(SeqCst));
        // One waits: the first waiting worker, and only that one.
        turns.queued(1);
        assert!(!turns.waiting[2].load(SeqCst) && turns.waiting[6].load(SeqCst));
        // One waits and the worker left waiting asks for two.
        turns.queued(1);
        assert!(turns.waiting[6].load(SeqCst));
        turns.queued(2);
        assert!(!turns.waiting[6].load(SeqCst));
    }

    /// What waits in the queue is none where nobody is left to take it: a
    /// start that waits for the workers to take all but a few of what it
    /// read back does not wait for workers that are gone.
    #[test]
    fn nothing_is_queued_for_workers_that_are_gone() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let metrics = Arc::new(Metrics::default());
        let (done, _files) = flume::unbounded();
        let uploader = Arc::new(Uploader::new(rt.handle().clone(), None, &crate::sink::UploadOptions::default(), metrics.clone(), done, crate::sink::Waiting::new(1 << 10, 0, 1 << 10)));
        let pipeline = Pipeline::start(PipelineConfig::default(), uploader, metrics).unwrap();
        let mut sender = pipeline.sender();
        let (tx, rx) = flume::bounded(4);
        sender.tx = tx;
        for number in 0..2u8 {
            assert!(sender.send(Segment { from: Vec::new(), keys: vec![[number; 16]], bytes: 0, records: 0, payloads: Vec::new(), created: Instant::now(), wal_path: None, logged: 0, permit: None, synced: None }));
        }
        assert_eq!(sender.queued(), 2);
        drop(rx);
        assert_eq!(sender.queued(), 0);
        drop(sender);
        pipeline.shutdown();
    }

    #[test]
    fn a_worker_that_joined_for_a_backlog_ends_when_none_comes_and_begins_again_with_the_next() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let metrics = Arc::new(Metrics::default());
        let (done, _files) = flume::unbounded();
        let uploader = Arc::new(Uploader::new(rt.handle().clone(), None, &crate::sink::UploadOptions::default(), metrics.clone(), done, crate::sink::Waiting::new(1 << 10, 0, 1 << 10)));
        let cfg = PipelineConfig { workers: 6, stage: Stage::Decode, leave: Duration::from_millis(300), ..PipelineConfig::default() };
        let pipeline = Pipeline::start(cfg, uploader, metrics.clone()).unwrap();
        let begun = || pipeline.turns.begun.iter().filter(|begun| begun.load(SeqCst)).count();
        let until = |what: &dyn Fn() -> bool| {
            let from = Instant::now();
            while !what() && from.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(10));
            }
            what()
        };
        pipeline.turns.queued(1);
        assert_eq!(begun(), 2);
        // Nothing waits for the second: it ends, its thread with it, and
        // the first stays whatever comes or does not.
        assert!(until(&|| begun() == 1), "{} begun", begun());
        assert!(until(&|| metrics.workers_left.load(Relaxed) == 1));
        assert!(until(&|| pipeline.turns.handles.lock().unwrap().iter().filter(|handle| !handle.is_finished()).count() == 1));
        std::thread::sleep(Duration::from_millis(500));
        assert!(pipeline.turns.begun[0].load(SeqCst));
        // The next backlog begins it again, and it leaves again.
        pipeline.turns.queued(1);
        assert_eq!(begun(), 2);
        assert!(until(&|| metrics.workers_left.load(Relaxed) == 2));
        // The threads that ended are not kept to be waited for.
        pipeline.turns.queued(1);
        assert!(pipeline.turns.handles.lock().unwrap().len() <= 2);
        let turns = pipeline.turns.clone();
        pipeline.shutdown();
        assert!(turns.handles.lock().unwrap().is_empty());
    }

    thread_local! {
        /// How often this thread's flushes had the allocator give back.
        pub(super) static GAVE_BACK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// The tables whose workers wait, once their batch is being written,
    /// for as long as a test names them here; and whether one has.
    static PAUSED: std::sync::Mutex<Vec<(String, bool)>> = std::sync::Mutex::new(Vec::new());

    pub(super) fn paused(table: &str) {
        loop {
            match PAUSED.lock().unwrap().iter_mut().find(|(paused, _)| paused == table) {
                Some((_, reached)) => *reached = true,
                None => return,
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// A worker of `table` held to a count of the server's that may hold
    /// `most`, with so many requests of 100 rows before it and no more; and
    /// what each of them holds in a batch.
    fn counted_worker(rt: &tokio::runtime::Runtime, most: u64, table: &str, requests: usize) -> (Worker, Arc<Held>, Arc<Metrics>, flume::Receiver<crate::sink::StoredFile>, u64) {
        let request = Bytes::from(crate::room::tests::request(Shape::Otel, 100, 100, &[]));
        let (mut worker, metrics, files) = worker_alone(rt, PipelineConfig { max_batch_age: Duration::from_secs(30), ..PipelineConfig::default() });
        let held = Held::new(most, metrics.clone(), || 0);
        (worker.cfg.held, worker.cfg.table) = (Some(held.clone()), table.to_string());
        let (tx, rx) = flume::bounded(32);
        worker.rx = rx;
        for number in 0..requests as u8 {
            metrics.queue_depth.fetch_add(1, Relaxed);
            tx.send(Segment { from: Vec::new(), keys: vec![[number; 16]], bytes: request.len(), records: 100, payloads: vec![request.clone()], created: Instant::now(), wal_path: Some(PathBuf::from(format!("segment-{number}"))), logged: 10, permit: None, synced: None }).unwrap();
        }
        (worker, held, metrics, files, crate::held::of_rows(request.len(), request.len(), 100))
    }

    /// A batch being written is one that the others wait for until it is
    /// written, where there is no room for two.
    #[test]
    fn a_batch_being_written_is_waited_for_by_the_others() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let table = "s3://bucket/a-batch-being-written";
        let (worker, held, _, files, _) = counted_worker(&rt, 1, table, 1);
        PAUSED.lock().unwrap().push((table.to_string(), false));
        let reached = || PAUSED.lock().unwrap().iter().any(|(paused, reached)| paused == table && *reached);
        let (waited, written) = std::thread::scope(|scope| {
            let works = scope.spawn(|| worker.run());
            let began = Instant::now();
            // In the writing of its batch.
            while !reached() && began.elapsed() < Duration::from_secs(20) {
                std::thread::sleep(Duration::from_millis(5));
            }
            let other = scope.spawn(|| {
                let mut other = held.batch();
                other.holds(100 << 10);
                drop(other.writes());
            });
            std::thread::sleep(Duration::from_millis(200));
            let waited = !other.is_finished();
            PAUSED.lock().unwrap().retain(|(paused, _)| paused != table);
            other.join().unwrap();
            works.join().unwrap();
            (waited, files.recv_timeout(Duration::from_secs(10)).map(|file| file.rows))
        });
        assert_eq!((waited, written.ok()), (true, Some(100)));
    }

    /// While the process holds far more than it may, and another batch is
    /// being written, a worker takes no more rows: it waits for that one.
    #[test]
    fn a_worker_takes_no_more_rows_while_the_process_is_far_past_and_another_is_written() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let (worker, held, metrics, files, _) = counted_worker(&rt, 100 << 20, "s3://bucket/far-past", 5);
        let mut other = held.batch();
        other.holds(100 << 10);
        let writing = other.writes();
        held.seen_for_tests((100 << 20) + (20 << 20));
        let (first, all) = std::thread::scope(|scope| {
            let works = scope.spawn(|| worker.run());
            let began = Instant::now();
            while metrics.rows_decoded.load(Relaxed) < 100 && began.elapsed() < Duration::from_secs(20) {
                std::thread::sleep(Duration::from_millis(5));
            }
            std::thread::sleep(Duration::from_millis(300));
            let first = metrics.rows_decoded.load(Relaxed);
            held.seen_for_tests(0);
            drop(writing);
            works.join().unwrap();
            (first, metrics.rows_decoded.load(Relaxed))
        });
        assert_eq!((first, all), (100, 500));
        let mut rows = 0;
        while rows < 500 {
            rows += files.recv_timeout(Duration::from_secs(10)).expect("a file").rows;
        }
    }

    /// A worker of `cfg` with nothing before it and no store behind it,
    /// its counts, and the files it hands over.
    fn worker_alone(rt: &tokio::runtime::Runtime, cfg: PipelineConfig) -> (Worker, Arc<Metrics>, flume::Receiver<crate::sink::StoredFile>) {
        let metrics = Arc::new(Metrics::default());
        let (done, files) = flume::unbounded();
        let options = crate::sink::UploadOptions { keep: true, ..Default::default() };
        let uploader = Arc::new(Uploader::new(rt.handle().clone(), None, &options, metrics.clone(), done, crate::sink::Waiting::new(1 << 10, 1 << 30, 1 << 10)));
        let cfg = PipelineConfig { workers: 1, index: crate::engine::DEFAULT_INDEX.parse().unwrap(), table: "s3://bucket/logs".into(), ..cfg };
        let mut parquet = cfg.parquet.clone();
        parquet.order = cfg.order;
        let props = writer_properties(&parquet, cfg.shape).unwrap();
        let (_tx, rx) = flume::bounded(1);
        let worker = Worker { id: 0, node: "ab12".into(), cfg, props, rx, uploader, metrics: metrics.clone(), turns: Arc::new(Turns::new(1, Busy::new(1))) };
        (worker, metrics, files)
    }

    /// A row of ordinary text with `own` words that no other row has.
    fn text_of(row: usize, own: usize) -> String {
        let words: Vec<String> = (0..own).map(|word| format!("r{row:05}w{word:04}")).collect();
        format!("request from host-{:02} took {}ms {}", row % 7, row % 10, words.join(" "))
    }

    /// A file that a flush made, as the worker handed it over: what it
    /// said of the file, and what the file's own bytes say.
    #[derive(Debug)]
    struct Made {
        path: String,
        rows: u64,
        day: Option<i32>,
        /// The least and the most time the worker said the file's rows have.
        span: (i64, i64),
        /// Each row's time and text, as read from the file.
        read: Vec<(i64, String)>,
    }

    impl Made {
        fn texts(made: &[Made]) -> Vec<String> {
            made.iter().flat_map(|file| file.read.iter().map(|row| row.1.clone())).collect()
        }

        /// The least and the most of the times the file's rows have.
        fn read_span(&self) -> (i64, i64) {
            self.read.iter().fold((i64::MAX, i64::MIN), |(least, most), row| (least.min(row.0), most.max(row.0)))
        }
    }

    /// A request whose rows are more than a batch's columns can hold is
    /// several files, and one commit takes them all: with the requests
    /// before it that were in the worker's hands, and those after it in its
    /// segment.
    #[test]
    fn a_request_larger_than_a_batch_can_hold_is_files_of_one_commit() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        for shape in crate::room::tests::SHAPES {
            said();
            let (mut worker, metrics, files) = worker_alone(&rt, PipelineConfig { shape, column_bytes: 1 << 20, ..PipelineConfig::default() });
            worker.cfg.index = IndexSet::default();
            let (tx, rx) = flume::bounded(8);
            worker.rx = rx;
            let request = |name, rows| Bytes::from(crate::room::tests::request(shape, name, rows, &[]));
            let segment = |number: u32, payloads: Vec<Bytes>| Segment {
                from: Vec::new(),
                keys: vec![[number as u8; 16]],
                bytes: payloads.iter().map(Bytes::len).sum(),
                records: payloads.iter().map(|payload| shape.count_rows(payload).unwrap()).sum(),
                payloads,
                created: Instant::now(),
                wal_path: Some(PathBuf::from(format!("segment-{number}"))),
                logged: 10,
                permit: None,
                synced: None,
            };
            // Four megabytes of texts in the second, one at a time; and a
            // segment after it that has nothing to do with it.
            for (number, payloads) in [(1, vec![request(10, 50)]), (2, vec![request(10, 7), crate::room::tests::long_rows(shape, 4_096, 1_000).into(), request(10, 3)]), (3, vec![request(10, 40)])] {
                metrics.queue_depth.fetch_add(1, Relaxed);
                tx.send(segment(number, payloads)).unwrap();
            }
            drop(tx);
            GAVE_BACK.take();
            worker.run();
            let gave_back = GAVE_BACK.take();
            let stored = |files: &flume::Receiver<crate::sink::StoredFile>| {
                let mut stored = Vec::new();
                while let Ok(file) = files.recv_timeout(Duration::from_secs(10)) {
                    stored.push(file);
                }
                stored
            };
            let mut stored = stored(&files);
            stored.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
            let after = stored.iter().position(|file| file.tokens.wal_paths() == [PathBuf::from("segment-3")]).expect("a file of the last segment's");
            let last = stored.remove(after);
            assert_eq!((last.rows, last.tokens.files()), (40, 1));
            // The others are one batch's, which says how many it is, and
            // names both of its segments.
            assert!((4..=35).contains(&stored.len()) && stored.iter().all(|file| Arc::ptr_eq(&file.tokens, &stored[0].tokens)), "{shape}: {} files", stored.len());
            assert_eq!(stored[0].tokens.files(), stored.len(), "{shape}");
            assert_eq!(stored.iter().map(|file| file.rows).sum::<u64>(), 50 + 7 + 1_000 + 3, "{shape}");
            assert_eq!(stored[0].tokens.wal_paths(), [PathBuf::from("segment-1"), PathBuf::from("segment-2")]);
            assert_eq!(stored[0].tokens.take_keys(), [[1; 16], [2; 16]]);
            // The log is let go of with the last of them, and not before.
            let gone: Vec<usize> = stored.iter().map(|file| file.tokens.committed().len()).collect();
            assert!(gone[..gone.len() - 1].iter().all(|&gone| gone == 0) && gone[gone.len() - 1] == 2, "{shape}: {gone:?}");
            assert_eq!(metrics.files_cut_by_bytes.load(Relaxed), stored.len() as u64 - 1, "{shape}");
            // Each of them had the allocator give back what its rows as they
            // arrived were in, and what it was made of; the last did not.
            assert_eq!(gave_back, 2 * stored.len(), "{shape}");
            assert_eq!((metrics.rows_decoded.load(Relaxed), metrics.rows_encoded.load(Relaxed)), (1_100, 1_100));
        }
    }

    /// Where a server's other parts leave its batches little room they are
    /// smaller, as many as it takes, and hold every row once; and where they
    /// leave enough, or nobody asked for a bound, one batch takes all.
    #[test]
    fn a_batch_ends_sooner_where_the_server_holds_as_much_as_it_may() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        // Twenty requests of 100 rows, some 30 KB each as they are counted.
        let request = Bytes::from(crate::room::tests::request(Shape::Otel, 100, 100, &[]));
        let one = crate::held::of_rows(request.len(), request.len(), 100);
        for (most, others, cut) in [(0, 0, false), (200 * one, 0, false), (200 * one, 160 * one, true), (200 * one, 1_000 * one, true)] {
            let (mut worker, metrics, files) = worker_alone(&rt, PipelineConfig::default());
            worker.cfg.held = Some(Held::new(most, metrics.clone(), move || others));
            let (tx, rx) = flume::bounded(32);
            worker.rx = rx;
            for number in 0..20u8 {
                metrics.queue_depth.fetch_add(1, Relaxed);
                let payloads = vec![request.clone()];
                tx.send(Segment { from: Vec::new(), keys: vec![[number; 16]], bytes: request.len(), records: 100, payloads, created: Instant::now(), wal_path: Some(PathBuf::from(format!("segment-{number}"))), logged: 10, permit: None, synced: None }).unwrap();
            }
            drop(tx);
            worker.run();
            let mut keys: Vec<[u8; 16]> = Vec::new();
            let (mut stored, mut rows) = (0, 0);
            while rows < 2_000 {
                let file = files.recv_timeout(Duration::from_secs(10)).expect("a file");
                (stored, rows) = (stored + 1, rows + file.rows);
                keys.extend(file.tokens.take_keys());
            }
            assert_eq!((rows, keys.len()), (2_000, 20), "{most} {others}");
            assert_eq!(stored > 1, cut, "{stored} files of {most} less {others}");
            assert_eq!(metrics.batches_cut_by_memory.load(Relaxed) > 0, cut);
            assert!(files.is_empty() && metrics.batches_held_bytes.load(Relaxed) == 0);
        }
    }

    /// What a request's rows hold more than was sent is cut at a quarter of
    /// what a batch may hold: a text that is written with escapes, and links
    /// that say nothing. What was sent is not, up to that most. And a request
    /// that there is no room for beside those before it is kept whole: they
    /// are written before it comes.
    #[test]
    fn a_batch_holds_little_more_than_was_sent() {
        use crate::room::tests::{attribute, long_rows, message, saying, text};
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let files_of = |shape, payloads: Vec<Vec<u8>>| {
            let (mut worker, metrics, files) = worker_alone(&rt, PipelineConfig { shape, column_bytes: 1 << 20, ..PipelineConfig::default() });
            worker.cfg.index = IndexSet::default();
            let (tx, rx) = flume::bounded(8);
            worker.rx = rx;
            for payload in payloads {
                metrics.queue_depth.fetch_add(1, Relaxed);
                let (bytes, records) = (payload.len(), shape.count_rows(&payload).unwrap());
                tx.send(Segment { from: Vec::new(), keys: Vec::new(), bytes, records, payloads: vec![payload.into()], created: Instant::now(), wal_path: None, logged: 0, permit: None, synced: None }).unwrap();
            }
            drop(tx);
            worker.run();
            (files.iter().map(|file| file.rows).collect::<Vec<_>>(), metrics.files_cut_by_bytes.load(Relaxed))
        };
        for shape in crate::room::tests::SHAPES {
            // Texts of four megabytes a thousand rows, a quarter of one and
            // what was sent at a time.
            let (rows, _) = files_of(shape, vec![long_rows(shape, 4_096, 200)]);
            assert!(rows.iter().sum::<u64>() == 200 && rows.iter().all(|&rows| rows <= 100), "{shape}: {rows:?}");
            // Two that are nearly a quarter each: nothing is asked of the
            // allocator for them.
            assert!(GAVE_BACK.take() > 0);
            assert_eq!(files_of(shape, vec![long_rows(shape, 4_096, 62), long_rows(shape, 4_096, 62)]), (vec![62; 2], 0), "{shape}");
            assert_eq!(GAVE_BACK.take(), 0);
        }
        let links = saying(Shape::Traces, &[&[], &[], &[], &[]], 1_000, &message(&[(13, &b""[..])]).repeat(30));
        let (rows, _) = files_of(Shape::Traces, vec![links]);
        assert!(rows.iter().sum::<u64>() == 1_000 && rows.iter().all(|&rows| (50..=270).contains(&rows) || rows == 1_000 % 270), "{rows:?}");
        // Nine tenths of the most a batch may hold, each byte of it sent.
        let said = saying(Shape::Otel, &[&[], &[], &[], &[]], 100, &message(&[(6, &attribute(b"own", &text(&b"t".repeat(9_000))))]));
        assert_eq!(files_of(Shape::Otel, vec![said]), (vec![100], 0));
    }

    /// Where row groups end for the strings they keep once the file's index is
    /// that of those row groups, each with its own bloom, and whoever cuts a
    /// file at what an index may hold cuts both alike.
    #[test]
    fn a_file_is_indexed_by_the_row_groups_it_has() {
        use crate::room::tests::{attribute, message, saying, text};
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let pod = |pod: usize| {
            let says = message(&[(1, &message(&[(1, &attribute(b"pod", &text(crate::batch::noise(pod, 2_000).as_bytes())))]))]);
            (0..40).map(|row| saying(Shape::Otel, &[&[], &says, &[], &[]], 1, &message(&[(5, &text(text_of(40 * pod + row, if pod < 300 { 3 } else { 4 }).as_bytes()))]))).collect::<Vec<_>>().concat()
        };
        // The second row group has more terms than that, and the first has not.
        for most_terms in [0, 35_000] {
            let parquet = ParquetOptions { dictionary_page_bytes: 500_000, ..ParquetOptions::default() };
            let (mut worker, metrics, files) = worker_alone(&rt, PipelineConfig { parquet, max_file_terms: most_terms, ..PipelineConfig::default() });
            worker.cfg.index.trigram = Some(index::Flavor::Fast);
            let set = worker.cfg.index.clone();
            let (tx, rx) = flume::bounded(1);
            worker.rx = rx;
            metrics.queue_depth.fetch_add(1, Relaxed);
            let payload: Vec<u8> = (0..1_000).flat_map(pod).collect();
            tx.send(Segment { from: Vec::new(), keys: Vec::new(), bytes: payload.len(), records: 40_000, payloads: vec![payload.into()], created: Instant::now(), wal_path: None, logged: 0, permit: None, synced: None }).unwrap();
            drop(tx);
            worker.run();
            let files: Vec<_> = files.iter().collect();
            assert_eq!((files.len() > 1, files.iter().map(|file| file.rows).sum::<u64>()), (most_terms > 0, 40_000));
            for (n, file) in files.into_iter().enumerate() {
                let (bytes, stored) = file.kept.clone().unwrap();
                let back = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().with_batch_size(1 << 20).build().unwrap();
                let back: Vec<_> = back.map(|batch| batch.unwrap()).collect();
                let back = arrow::compute::concat_batches(&back[0].schema(), &back).unwrap();
                let mut ends = Vec::new();
                for group in file.metadata.row_groups() {
                    ends.push(ends.last().unwrap_or(&0) + group.num_rows() as usize);
                }
                assert!(ends.len() >= 2 || n > 0, "{ends:?}");
                let said = file.metadata.file_metadata().key_value_metadata().unwrap();
                let (again, _) = index::build_within(&back, Shape::Otel, &set, &ends, 0, &mut index::Scratch::default()).unwrap();
                for (key, value) in &again.footer {
                    assert_eq!(said.iter().find(|said| said.key == *key).and_then(|said| said.value.as_ref()), Some(value), "{key}");
                }
                assert!(again.footer.iter().any(|(key, _)| key == index::TRIGRAM_ROWGROUP_BLOOMS_KEY) && stored.is_some());
            }
        }
    }

    /// What is malformed in a resource is mended for every file that its
    /// request's rows go to, and is one thing that its sender did.
    #[test]
    fn what_is_mended_in_a_request_is_counted_once_however_many_files_it_is() {
        use crate::room::tests::{attribute, escaped, message, saying, text};
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        for shape in crate::room::tests::SHAPES {
            let counted = |column_bytes| {
                let (mut worker, metrics, files) = worker_alone(&rt, PipelineConfig { shape, column_bytes, ..PipelineConfig::default() });
                worker.cfg.index = IndexSet::default();
                let (tx, rx) = flume::bounded(8);
                worker.rx = rx;
                // Two resources, each with a text that is none and an
                // attribute cut short, the second with rows that are long; a
                // scope's name that is none; and in every row one more.
                let resource = |name: &[u8]| message(&[(1, &[message(&[(1, &attribute(b"service.name", &text(name))), (1, &attribute(b"k", &text(b"\xff")))]), b"\x0a\x7fcut".to_vec()].concat())]);
                let scope = message(&[(1, &message(&[(1, b"scope \xfe")]))]);
                let key = if shape == Shape::Traces { 9 } else if shape == Shape::Metrics { 7 } else { 6 };
                let row = message(&[(key, &attribute(b"own", &text(b"\xfd")))]);
                let body = [saying(shape, &[&[], &resource(b"a"), &scope, b""], 100, &row), saying(shape, &[&[], &resource(b"b"), &scope, b""], 1_000, &[row, message(&[(key, &attribute(b"long", &escaped(4_096)))])].concat())].concat();
                let (told, untold) = (Arc::new(crate::repairs::Untold::default()), Arc::new(crate::repairs::Untold::default()));
                metrics.queue_depth.fetch_add(1, Relaxed);
                let (bytes, whole) = (2 * body.len(), saying(shape, &[&[], &[], &[], &[]], 1, &[]));
                tx.send(Segment { from: vec![Some(told.clone()), Some(untold.clone())], keys: Vec::new(), bytes, records: 1_101, payloads: vec![body.into(), whole.into()], created: Instant::now(), wal_path: None, logged: 0, permit: None, synced: None }).unwrap();
                drop(tx);
                worker.run();
                assert_eq!(files.iter().map(|file| file.rows).sum::<u64>(), 1_101);
                assert_eq!(untold.take(), None, "{shape}");
                let counts = [&metrics.repaired_text, &metrics.repaired_cut, &metrics.repaired_ids].map(|count| count.load(Relaxed));
                assert_eq!(told.take(), Some((1, counts)), "{shape}");
                (counts, metrics.files_cut_by_bytes.load(Relaxed))
            };
            let (at_once, in_pieces) = (counted(usize::MAX), counted(1 << 20));
            assert!(at_once.1 == 0 && in_pieces.1 >= 3, "{shape}: {} files more", in_pieces.1);
            assert!(at_once.0.iter().zip([1_100, 2, 0]).all(|(&count, least)| count >= least && count < least + 10), "{shape}: {:?}", at_once.0);
            assert_eq!(in_pieces.0, at_once.0, "{shape}");
        }
    }

    /// A server told not to keep a resource's attributes once does so all
    /// the same for the rest of a request that is more than a batch: how
    /// much a batch holds is reckoned so. And a request is no more files than
    /// it takes: a row was let in as six times what is said around it, and
    /// with 200 MB of it was a file. A scope's name is kept as they are.
    #[test]
    fn a_request_that_is_more_than_a_batch_keeps_a_resource_once_whatever_is_told() {
        use crate::room::tests::{attribute, message, saying, text};
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        // Four megabytes of the attributes of one resource, or of a scope's
        // name, and twenty of longer ones.
        let cases = [Shape::Otel, Shape::Traces, Shape::Metrics].map(|shape| [(shape, 1, 4_096, 1_000, 1..=1), (shape, 1, 200_000, 100, 1..=1), (shape, 2, 4_096, 1_000, 1..=1), (shape, 2, 200_000, 100, 1..=1)]);
        for (shape, whose, long, rows, cut) in cases.into_iter().flatten() {
            let (mut worker, metrics, files) = worker_alone(&rt, PipelineConfig { shape, column_bytes: 1 << 20, repeated_maps: false, ..PipelineConfig::default() });
            worker.cfg.index = IndexSet::default();
            let (tx, rx) = flume::bounded(8);
            worker.rx = rx;
            let long_one = b"v".repeat(long);
            let (attribute, name) = (attribute(b"k", &text(&long_one)), [(1, &long_one[..])]);
            let says = message(&[(1, &if whose == 1 { message(&[(1, &attribute)]) } else { message(&name) })]);
            let body = saying(shape, &[&[], if whose == 1 { &says } else { &[] }, if whose == 2 { &says } else { &[] }, &[]], rows, &[]);
            metrics.queue_depth.fetch_add(1, Relaxed);
            tx.send(Segment { from: Vec::new(), keys: Vec::new(), bytes: body.len(), records: rows as u64, payloads: vec![body.into()], created: Instant::now(), wal_path: None, logged: 0, permit: None, synced: None }).unwrap();
            drop(tx);
            worker.run();
            assert_eq!(files.iter().map(|file| file.rows).sum::<u64>(), rows as u64, "{shape}");
            let were = metrics.files_cut_by_bytes.load(Relaxed);
            assert!(cut.contains(&were), "{shape}: {were} files more for {rows} rows under {long} bytes of {whose}");
        }
    }

    /// What a file's table of terms held as `--max-file-terms` counts it,
    /// reckoned here from the file's own rows: the different words of
    /// letters and digits in their texts that are no shorter than `least`
    /// bytes, each longer than sixteen bytes as [`index::LONG_TERM_COUNTS`].
    /// An index of words with their places holds every word, and one
    /// without them the words of [`index::MIN_TOKEN_LEN`] bytes and more.
    fn counted_of(file: &Made, least: usize) -> u64 {
        let words: std::collections::HashSet<String> =
            file.read.iter().flat_map(|row| row.1.split(|c: char| !c.is_ascii_alphanumeric())).filter(|word| word.len() >= least).map(str::to_ascii_lowercase).collect();
        words.iter().map(|word| if word.len() > 16 { index::LONG_TERM_COUNTS as u64 } else { 1 }).sum()
    }

    /// The rows of a batch, each a time and a text.
    fn batch_of(worker: &Worker, rows: &[(i64, String)]) -> Rows {
        let mut batch = worker.fresh();
        let Rows::Otel(_, b) = &mut batch else { panic!("a table of logs") };
        for (ts, text) in rows {
            b.log_typed.end_row();
            b.push_timestamp(*ts);
            b.observed_ns.push(0);
            b.trace_id.push(&[]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(b"INFO");
            b.sev_num.push(9);
            b.service.push(b"svc");
            b.body.push(text.as_bytes());
            b.res_schema_url.push(b"");
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(b"");
            b.scope_version.push(b"");
            b.scope_attrs.end_row();
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        batch
    }

    /// One flush of `rows`, each a time and a text: the files it made in
    /// the order the worker made them, the files their commit waits for,
    /// and the files the batch counted at each hand-over.
    fn flush_of(worker: &Worker, files: &flume::Receiver<crate::sink::StoredFile>, rows: &[(i64, String)], batch_rows: &mut usize) -> (Vec<Made>, usize, Vec<usize>) {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let mut batch = batch_of(worker, rows);
        worker.flush(&mut batch, &mut Held::none(worker.metrics.clone()).batch(), &mut Vec::new(), &mut None, false, &mut 0, &mut index::Scratch::default(), batch_rows).unwrap();
        let handed = std::mem::take(&mut *worker.uploader.handed.lock().unwrap());
        let (mut made, mut waits_for, mut got) = (Vec::new(), 0, 0);
        while got < rows.len() as u64 {
            let file = files.recv_timeout(Duration::from_secs(30)).expect("a file");
            got += file.rows;
            waits_for = file.tokens.files();
            let (data, index) = file.kept.clone().expect("the file's bytes");
            assert!(index.is_some(), "{}: no index", file.relative_path);
            let mut read = Vec::new();
            for batch in ParquetRecordBatchReaderBuilder::try_new(data).unwrap().build().unwrap() {
                let batch = batch.unwrap();
                let ts = batch.column_by_name(crate::batch::col::TIMESTAMP_NS).unwrap().as_primitive::<Int64Type>().values().clone();
                let texts = batch.column_by_name(crate::batch::col::BODY).unwrap().as_string::<i32>();
                read.extend(ts.iter().zip(texts.iter()).map(|(ts, text)| (*ts, text.unwrap().to_string())));
            }
            assert_eq!(read.len() as u64, file.rows, "{}", file.relative_path);
            made.push(Made { path: file.relative_path.clone(), rows: file.rows, day: file.day, span: (file.min_ts_ns, file.max_ts_ns), read });
        }
        assert_eq!(handed.len(), made.len(), "a file handed over for each that arrived");
        // Files arrive in any order: by the numbers at their names' ends,
        // which the worker gives them as it makes them.
        made.sort_by_key(|file| file.path.rsplit('-').next().map(str::to_string));
        (made, waits_for, handed)
    }

    /// Where one batch is written at a time, a worker that waits with its
    /// rows in hand is waited for by no other: for its batch's place among
    /// what waits for a commit, and for the store to take the files it sent.
    #[test]
    fn a_worker_that_waits_for_a_commit_or_the_store_holds_up_no_other_batch() {
        use crate::sink::{tests::Sent, UploadOptions, Waiting};
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        for by_the_store in [false, true] {
            let partition = if by_the_store { Partition::Day } else { Partition::None };
            let (mut worker, metrics, _) = worker_alone(&rt, PipelineConfig { partition, ..PipelineConfig::default() });
            let (done, files) = flume::unbounded();
            // One batch may wait for its commit; or one file be on its way
            // to a store that refuses it, the first of three.
            let (store, sent) = Sent::over(u64::MAX);
            sent.refusing.store(by_the_store, Relaxed);
            let waiting = Waiting::new(if by_the_store { 1 << 10 } else { 1 }, 0, if by_the_store { 1 } else { 1 << 10 });
            worker.uploader = Arc::new(Uploader::new(rt.handle().clone(), by_the_store.then_some(store), &UploadOptions::default(), metrics.clone(), done, waiting));
            let rows: Vec<(i64, String)> = (0..300).map(|row| (T0 + if by_the_store { row as i64 % 3 * crate::batch::DAY_NS } else { 0 }, text_of(row, 3))).collect();
            let held = Held::new(1, metrics.clone(), || 0);
            let flush = || {
                let mut holds = held.batch();
                assert!(holds.holds(100 << 10));
                worker.flush(&mut batch_of(&worker, &rows), &mut holds, &mut Vec::new(), &mut None, false, &mut 0, &mut index::Scratch::default(), &mut 100_000).unwrap();
            };
            // The first of two batches is stored, and waits for its commit.
            let first = (!by_the_store).then(|| {
                flush();
                files.recv_timeout(Duration::from_secs(30)).expect("the first batch's file")
            });
            let (sorted, encoded) = (metrics.sort_ns.load(Relaxed), metrics.files_encoded.load(Relaxed));
            std::thread::scope(|scope| {
                let waits = scope.spawn(flush);
                let within = |is: &dyn Fn() -> bool| {
                    let began = Instant::now();
                    while !is() && began.elapsed() < Duration::from_secs(20) {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    is()
                };
                let waited = within(&|| metrics.sort_ns.load(Relaxed) > sorted && (!by_the_store || metrics.files_encoded.load(Relaxed) == encoded + 2));
                std::thread::sleep(Duration::from_millis(100));
                // Another batch is written meanwhile, and is still.
                let (began, release) = (flume::bounded(1), flume::bounded::<()>(1));
                let (theirs, says, waits_for) = (held.clone(), began.0.clone(), release.1.clone());
                let other = scope.spawn(move || {
                    let mut other = theirs.batch();
                    other.holds(100 << 10);
                    let writing = other.writes();
                    says.send(()).unwrap();
                    let _ = waits_for.recv();
                    drop(writing);
                });
                let went = began.1.recv_timeout(Duration::from_secs(20)).is_ok() && !waits.is_finished();
                // Whatever came of it, the worker goes on now, and with no
                // room for two it waits for that one to be written.
                sent.refusing.store(false, Relaxed);
                drop(first);
                let back = within(&|| metrics.batches_waiting.load(Relaxed) == 1) && !waits.is_finished();
                std::thread::sleep(Duration::from_millis(100));
                let still = !waits.is_finished();
                release.0.send(()).unwrap();
                other.join().unwrap();
                assert!(waited && went, "by the store {by_the_store}: another batch waits for a worker that waits");
                assert!(back && still, "by the store {by_the_store}: a worker that waited goes on beside the batch begun meanwhile");
            });
            let mut stored = 0;
            while stored < 300 {
                stored += files.recv_timeout(Duration::from_secs(60)).expect("a file").rows;
            }
            assert_eq!((stored, metrics.batches_held_bytes.load(Relaxed)), (300, 0));
        }
    }

    /// A flush lets go of its rows as they arrived once it has them in order,
    /// and a store that refuses its files again and again, or says it did
    /// when it took them, has all of them in the end: what is sent again is
    /// the file.
    #[test]
    fn a_flush_whose_store_fails_stores_every_row() {
        use crate::sink::{SinkSpec, Store, UploadOptions, Waiting};
        let dir = std::env::temp_dir().join(format!("siglake-flush-test-{}", uuid::Uuid::now_v7().simple()));
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        for (order, seed) in [(RowOrder::ServiceSeverityBody, 3), (RowOrder::Time, 4)] {
            let (mut worker, metrics, _) = worker_alone(&rt, PipelineConfig { order, late_files: true, ..PipelineConfig::default() });
            let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
            let failing = Store { store: crate::faults::failing(store.store.clone(), &format!("put=0.5,put-after=0.2,seed={seed}")), ..store };
            let (done, files) = flume::unbounded();
            worker.uploader = Arc::new(Uploader::new(rt.handle().clone(), Some(failing), &UploadOptions { keep: true, ..Default::default() }, metrics.clone(), done, Waiting::new(1 << 10, 1 << 30, 1)));
            // Out of order, and some of them two days late.
            let now = 1_798_000_000_000_000_000i64;
            let rows: Vec<(i64, String)> = (0..3_000usize).map(|row| (now + (row * 7919 % 3_000) as i64 * 1_000_000 - if row % 5 == 0 { 172_800_000_000_000 } else { 0 }, text_of(row, 3))).collect();
            let mut tries = 0;
            while tries < 10 && metrics.upload_retries.load(Relaxed) == 0 {
                let (made, ..) = flush_of(&worker, &files, &rows, &mut 100_000);
                let (mut read, mut sent) = (Made::texts(&made), rows.iter().map(|row| row.1.clone()).collect::<Vec<_>>());
                read.sort();
                sent.sort();
                assert!(!made.is_empty() && read == sent, "{order}: {} of {} rows", read.len(), sent.len());
                for file in &made {
                    let stored = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(dir.join(&file.path)).unwrap()).unwrap().build().unwrap();
                    assert_eq!(stored.map(|batch| batch.unwrap().num_rows() as u64).sum::<u64>(), file.rows, "{order}");
                }
                tries += 1;
            }
            assert!(metrics.upload_retries.load(Relaxed) > 0, "{order}: the store refused nothing");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What this thread's workers have said since this was last asked.
    fn said() -> Vec<String> {
        SAID.with(|said| std::mem::take(&mut *said.borrow_mut()))
    }

    /// Whether a batch counted each file it grew by before it handed over
    /// the file before it: at every hand-over but the last it is written
    /// as more files than have been handed over, so that the files arrived
    /// are never all of it until the last is, and at the last as just as
    /// many.
    fn counted_before_handed(handed: &[usize]) -> bool {
        let last = handed.len() - 1;
        handed.iter().enumerate().all(|(at, files)| if at < last { *files > at + 1 } else { *files == at + 1 })
    }

    const T0: i64 = 1_700_000_000_000_000_000;

    #[test]
    fn a_batch_whose_rows_fill_a_table_of_terms_is_written_as_several_files_in_one_commit() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let rows_of = |rows: usize, own: usize| (0..rows).map(|row| (T0 + row as i64 * 1_000_000, text_of(row, own))).collect::<Vec<_>>();
        said();
        // 2,000 rows of 16 words of their own, and files of 4,096 terms.
        let (worker, metrics, files) = worker_alone(&rt, PipelineConfig { max_file_terms: 4096, batch_rows: 4096, ..PipelineConfig::default() });
        let mut batch_rows = worker.cfg.batch_rows;
        let rows = rows_of(2000, 16);
        let (made, waits_for, handed) = flush_of(&worker, &files, &rows, &mut batch_rows);
        assert!(made.len() == 8 && made[..7].iter().all(|file| (250..=256).contains(&file.rows)), "{:?}", made.iter().map(|file| file.rows).collect::<Vec<_>>());
        // Every row once, in the order it had, and one commit for them
        // all: each file but the last was counted before the file before
        // it was handed over.
        assert_eq!(Made::texts(&made), rows.iter().map(|row| row.1.clone()).collect::<Vec<_>>());
        assert_eq!(waits_for, 8);
        assert_eq!(handed, [2, 3, 4, 5, 6, 7, 8, 8]);
        assert!(counted_before_handed(&handed));
        // Each file's own least and most time, which are those of the rows
        // it was left and not the batch's.
        let mut first = 0;
        for file in &made {
            let last = first + file.rows as usize - 1;
            assert_eq!(file.span, (rows[first].0, rows[last].0), "{}", file.path);
            assert_eq!(file.span, file.read_span(), "{}", file.path);
            first = last + 1;
        }
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), 7);
        assert_eq!(metrics.rows_encoded.load(Relaxed), 2000);
        // The worker's next batches are of half the rows the shortest of
        // the files that were cut held.
        let least = made[..7].iter().map(|file| file.rows).min().unwrap() as usize;
        assert_eq!(batch_rows, least / 2);
        // It says so, of the table and of the first file: its rows, and
        // the terms its table held, which are the bound and what the
        // file's last row added.
        let lines = said();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let line = &lines[0];
        assert!(line.starts_with(&format!("table s3://bucket/logs: a file was ended at {} rows, where", made[0].rows)), "{line}");
        let held: u64 = line.split(" held ").nth(1).and_then(|rest| rest.split(' ').next()).and_then(|terms| terms.parse().ok()).expect("the terms held");
        assert!(held == counted_of(&made[0], 1) && (4097..4096 + 32).contains(&held), "{line}: {}", counted_of(&made[0], 1));
        assert!(line.contains("as --max-file-terms counts them (4096; a term longer than sixteen bytes is counted as 4)") && line.contains(&format!("Worker 0's batches are of {} rows from now on", least / 2)), "{line}");
        // A batch of as many rows again, as a worker that began again
        // would take: cut as before, and nothing more is said.
        let mut again_rows = worker.cfg.batch_rows;
        let (again, waits_for, handed) = flush_of(&worker, &files, &rows, &mut again_rows);
        assert!(again.len() == 8 && waits_for == 8 && counted_before_handed(&handed) && again_rows == batch_rows);
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), 14);
        assert!(said().is_empty());
        // A batch of the rows learned is one file, and stays that size
        // while its file holds a quarter of the terms a file may or more.
        let (one, waits_for, handed) = flush_of(&worker, &files, &rows[..batch_rows], &mut batch_rows);
        assert_eq!((one.len(), one[0].rows as usize, waits_for, handed, batch_rows), (1, least / 2, 1, vec![1], least / 2));
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), 14);
        // Rows of few terms: twice the rows each batch, up to what was asked.
        let mut sizes = Vec::new();
        while batch_rows < worker.cfg.batch_rows && sizes.len() < 64 {
            flush_of(&worker, &files, &rows_of(100, 0), &mut batch_rows);
            sizes.push(batch_rows);
        }
        assert!(sizes.windows(2).all(|two| two[1] == (two[0] * 2).min(worker.cfg.batch_rows)) && batch_rows == worker.cfg.batch_rows, "{sizes:?}");
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), 14);
        assert!(said().is_empty());

        // Without the bound: one file, as before there was one.
        let (worker, metrics, files) = worker_alone(&rt, PipelineConfig { max_file_terms: 0, ..PipelineConfig::default() });
        let mut batch_rows = worker.cfg.batch_rows;
        let (made, waits_for, handed) = flush_of(&worker, &files, &rows, &mut batch_rows);
        assert_eq!((made.len(), made[0].rows, waits_for, handed, batch_rows), (1, 2000, 1, vec![1], worker.cfg.batch_rows));
        assert_eq!(Made::texts(&made), rows.iter().map(|row| row.1.clone()).collect::<Vec<_>>());
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), 0);
        assert!(said().is_empty());
    }

    /// Two workers of one table say it once between them, and a worker of
    /// another table says it of its own.
    #[test]
    fn a_table_says_once_that_its_files_are_ended_by_their_terms() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let rows: Vec<(i64, String)> = (0..600).map(|row| (T0 + row as i64, text_of(row, 16))).collect();
        said();
        let (mut first, _, files) = worker_alone(&rt, PipelineConfig { max_file_terms: 4096, ..PipelineConfig::default() });
        // Another worker of the same pipeline: the same turns.
        let (mut second, _, others) = worker_alone(&rt, PipelineConfig { max_file_terms: 4096, ..PipelineConfig::default() });
        let turns = Arc::new(Turns::new(2, Busy::new(2)));
        (first.turns, second.id, second.turns) = (turns.clone(), 1, turns);
        flush_of(&first, &files, &rows, &mut first.cfg.batch_rows.clone());
        flush_of(&second, &others, &rows, &mut second.cfg.batch_rows.clone());
        flush_of(&first, &files, &rows, &mut first.cfg.batch_rows.clone());
        let lines = said();
        assert!(lines.len() == 1 && lines[0].contains("Worker 0's batches"), "{lines:?}");
        // A table with no store says what it can of itself.
        let (mut other, _, files) = worker_alone(&rt, PipelineConfig { max_file_terms: 4096, ..PipelineConfig::default() });
        other.cfg.table = String::new();
        flush_of(&other, &files, &rows, &mut other.cfg.batch_rows.clone());
        let lines = said();
        assert!(lines.len() == 1 && lines[0].starts_with("table (not stored): a file was ended at "), "{lines:?}");
    }

    /// What a table says of its files ended by their terms is of the first
    /// of them: that file's rows, and what its table held. Here the first
    /// file is the longest by far, so its rows are not the fewest a file
    /// was left, and its table held more than the bound.
    #[test]
    fn what_a_table_says_is_of_the_first_file_that_was_ended() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        said();
        let (worker, metrics, files) = worker_alone(&rt, PipelineConfig { max_file_terms: 4096, batch_rows: 4096, ..PipelineConfig::default() });
        // 600 rows of 8 words of their own, then 600 of 16.
        let rows: Vec<(i64, String)> = (0..1200).map(|row| (T0 + row as i64 * 1_000_000, text_of(row, if row < 600 { 8 } else { 16 }))).collect();
        let mut batch_rows = worker.cfg.batch_rows;
        let (made, ..) = flush_of(&worker, &files, &rows, &mut batch_rows);
        assert_eq!(Made::texts(&made), rows.iter().map(|row| row.1.clone()).collect::<Vec<_>>());
        // Every file but the last was ended by its terms.
        let cut: Vec<usize> = made[..made.len() - 1].iter().map(|file| file.rows as usize).collect();
        let least = *cut.iter().min().unwrap();
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), cut.len() as u64);
        assert!(cut.len() >= 3 && (500..=512).contains(&cut[0]) && (250..=256).contains(&least), "{cut:?}");
        let held = counted_of(&made[0], 1);
        assert!((4097..4096 + 32).contains(&held), "{held}");
        let lines = said();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with(&format!("table s3://bucket/logs: a file was ended at {} rows, where its index's table of terms held {held} different terms of their text as --max-file-terms counts them (4096; ", cut[0])),
            "{}",
            lines[0]
        );
        // The worker's batches are of half the fewest rows a file was left.
        assert_eq!(batch_rows, least / 2);
        assert!(lines[0].contains(&format!("Worker 0's batches are of {} rows from now on", least / 2)), "{}", lines[0]);
    }

    /// Rows of words longer than sixteen bytes through a worker, by each of
    /// the two readers of a file's terms: such a word counts as four
    /// toward the bound, so their files are of a quarter of the rows that
    /// files of as many shorter words are, every row is in one of them, and
    /// what the worker says the first file's table held is that count.
    #[test]
    fn a_worker_ends_files_of_long_terms_at_a_quarter_of_the_rows() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        // Sixteen words of its own a row, of 11 bytes and of 26.
        let long_of = |row: usize| {
            let words: Vec<String> = (0..16).map(|word| format!("r{row:012}w{word:012}")).collect();
            format!("request from host-{:02} took {}ms {}", row % 7, row % 10, words.join(" "))
        };
        let short: Vec<(i64, String)> = (0..600).map(|row| (T0 + row as i64 * 1_000_000, text_of(row, 16))).collect();
        let long: Vec<(i64, String)> = (0..600).map(|row| (T0 + row as i64 * 1_000_000, long_of(row))).collect();
        for (names, least) in [(crate::engine::DEFAULT_INDEX, 1), ("time-buckets,group-counts,seg3,fields,minutes,keys,any-script", index::MIN_TOKEN_LEN)] {
            // The files of one batch of `rows`, what the worker's batches
            // are of after it, and what it said.
            let files_of = |rows: &[(i64, String)]| {
                said();
                let (mut worker, metrics, files) = worker_alone(&rt, PipelineConfig { max_file_terms: 4096, batch_rows: 4096, ..PipelineConfig::default() });
                worker.cfg.index = names.parse().unwrap();
                let mut batch_rows = worker.cfg.batch_rows;
                let (made, waits_for, handed) = flush_of(&worker, &files, rows, &mut batch_rows);
                assert_eq!(Made::texts(&made), rows.iter().map(|row| row.1.clone()).collect::<Vec<_>>(), "{names}");
                assert!(waits_for == made.len() && counted_before_handed(&handed), "{names}: {waits_for} {handed:?}");
                assert_eq!(metrics.files_cut_by_terms.load(Relaxed), made.len() as u64 - 1, "{names}");
                let lines = said();
                assert_eq!(lines.len(), 1, "{names}: {lines:?}");
                (made, batch_rows, lines[0].clone())
            };
            let (of_short, ..) = files_of(&short);
            let (of_long, batch_rows, line) = files_of(&long);
            let per_file = of_short[0].rows as usize;
            assert!((250..=256).contains(&per_file) && of_short.len() == 3, "{names}: {:?}", of_short.iter().map(|file| file.rows).collect::<Vec<_>>());
            // A quarter of the rows a file, and so four times the files.
            let cut = &of_long[..of_long.len() - 1];
            assert!(cut.len() >= 9 && cut.iter().all(|file| per_file.abs_diff(file.rows as usize * index::LONG_TERM_COUNTS) < 2 * index::LONG_TERM_COUNTS), "{names}: {:?}", of_long.iter().map(|file| file.rows).collect::<Vec<_>>());
            // The first file's table held the bound and what its last row
            // added, as the bound counts it: sixteen long words are 64.
            let held = counted_of(&of_long[0], least);
            assert!((4097..4096 + 64 + 32).contains(&held), "{names}: {held}");
            assert!(
                line.starts_with(&format!("table s3://bucket/logs: a file was ended at {} rows, where its index's table of terms held {held} different terms of their text as --max-file-terms counts them (4096; a term longer than sixteen bytes is counted as 4)", of_long[0].rows)),
                "{names}: {line}"
            );
            // Half the rows of the shortest file are fewer than a
            // sixty-fourth of what was asked: the worker keeps that.
            assert_eq!(batch_rows, 64, "{names}");
        }
    }

    #[test]
    fn a_worker_whose_file_was_cut_keeps_a_part_of_the_rows_it_was_asked_for() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        assert_eq!((least_batch_rows(1 << 19), least_batch_rows(4096), least_batch_rows(64), least_batch_rows(63), least_batch_rows(1)), (8192, 64, 1, 1, 1));
        // What a worker asked for `asked` rows a batch takes after a batch
        // of `rows` is cut where a table of 4,096 terms is full.
        let after = |asked: usize, rows: &[(i64, String)]| {
            let (worker, metrics, files) = worker_alone(&rt, PipelineConfig { max_file_terms: 4096, batch_rows: asked, ..PipelineConfig::default() });
            let mut batch_rows = worker.cfg.batch_rows;
            let (made, ..) = flush_of(&worker, &files, rows, &mut batch_rows);
            assert!(metrics.files_cut_by_terms.load(Relaxed) > 0);
            (made.iter().map(|file| file.rows).collect::<Vec<_>>(), batch_rows)
        };
        // Files of some 250 rows: half of that where it is more than a
        // sixty-fourth of what was asked, and the sixty-fourth where not.
        let rows: Vec<(i64, String)> = (0..600).map(|row| (T0 + row as i64, text_of(row, 16))).collect();
        let (made, batch_rows) = after(4096, &rows);
        assert!(made.len() == 3 && batch_rows == *made[..2].iter().min().unwrap() as usize / 2 && batch_rows > 64, "{made:?} {batch_rows}");
        assert_eq!(after(1 << 19, &rows).1, 8192);
        // Never more than was asked, however long the batch that was cut.
        assert_eq!(after(100, &rows).1, 100);
        // A row that alone fills the table is a file of one row where it
        // is the first, and the rows after it another: the worker is not
        // left with batches of no row or of one.
        let mut alone: Vec<(i64, String)> = vec![(T0, text_of(0, 5000))];
        alone.extend((1..11).map(|row| (T0 + row as i64, text_of(row, 0))));
        assert_eq!(after(1 << 19, &alone), (vec![1, 10], 8192));
        assert_eq!(after(4096, &alone), (vec![1, 10], 64));
        assert_eq!(after(64, &alone), (vec![1, 10], 1));
        // Where it is not the first it is the last of the file it is in,
        // whose table then holds more than the bound by that row's terms.
        let mut within: Vec<(i64, String)> = (0..10).map(|row| (T0 + row as i64, text_of(row, 0))).collect();
        within.push((T0 + 10, text_of(10, 5000)));
        within.extend((11..21).map(|row| (T0 + row as i64, text_of(row, 0))));
        assert_eq!(after(1 << 19, &within), (vec![11, 10], 8192));
    }

    #[test]
    fn a_file_is_ended_by_its_terms_inside_a_day_of_a_batch_and_among_its_late_rows() {
        use crate::batch::DAY_NS;
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let day_of = |ts: i64| ts.div_euclid(DAY_NS) as i32;
        let midnight = (T0.div_euclid(DAY_NS) + 1) * DAY_NS;

        // A table divided by day, and a batch of 600 rows of one day and
        // 400 of the next: three files of the first and two of the second.
        let (worker, metrics, files) = worker_alone(&rt, PipelineConfig { max_file_terms: 4096, batch_rows: 4096, partition: Partition::Day, ..PipelineConfig::default() });
        let rows: Vec<(i64, String)> = (0..1000).map(|row| (midnight + (row as i64 - 600) * 1_000_000, text_of(row, 16))).collect();
        let mut batch_rows = worker.cfg.batch_rows;
        let (mut made, waits_for, handed) = flush_of(&worker, &files, &rows, &mut batch_rows);
        made.sort_by_key(|file| (file.day, file.path.clone()));
        let of_day = |day: i32| made.iter().filter(|file| file.day == Some(day)).map(|file| file.rows).collect::<Vec<_>>();
        let (first, second) = (of_day(day_of(midnight) - 1), of_day(day_of(midnight)));
        assert!(first.len() == 3 && first.iter().sum::<u64>() == 600 && second.len() == 2 && second.iter().sum::<u64>() == 400, "{first:?} {second:?}");
        // One commit for the five, the two the batch began as and the
        // three it grew by.
        assert_eq!((waits_for, &handed[..]), (5, &[3, 4, 4, 5, 5][..]));
        assert!(counted_before_handed(&handed));
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), 3);
        // Each file in its day's directory, with the times of its own rows.
        for file in &made {
            let day = file.day.expect("a day");
            assert!(file.path.starts_with(&format!("data/day_ts={}/", date_of_day(day))), "{}", file.path);
            assert_eq!(file.span, file.read_span(), "{}", file.path);
            assert_eq!((day_of(file.span.0), day_of(file.span.1)), (day, day), "{}", file.path);
        }
        assert_eq!(Made::texts(&made), rows.iter().map(|row| row.1.clone()).collect::<Vec<_>>());
        // The files that were ended early: all but the last of each day.
        assert_eq!(batch_rows, [first[0], first[1], second[0]].into_iter().min().unwrap() as usize / 2);

        // A table not divided, its rows in the order of their text, which
        // begins in seven ways: 6,000 rows of a day and, among them, 300
        // of four days before, which are late and written apart. Both
        // parts are cut.
        let (worker, metrics, files) = worker_alone(&rt, PipelineConfig { max_file_terms: 4096, batch_rows: 4096, order: RowOrder::ServiceSeverityBody, ..PipelineConfig::default() });
        let is_late = |row: usize| row % 21 == 20;
        let rows: Vec<(i64, String)> = (0..6300).map(|row| (midnight + row as i64 * 1_000_000 - if is_late(row) { 4 * DAY_NS } else { 0 }, format!("{} {}", ["opened", "closed", "read", "wrote", "sent", "took", "left"][row % 7], text_of(row, 16)))).collect();
        let mut batch_rows = worker.cfg.batch_rows;
        let (made, waits_for, handed) = flush_of(&worker, &files, &rows, &mut batch_rows);
        let (late, own): (Vec<&Made>, Vec<&Made>) = made.iter().partition(|file| crate::batch::is_late(&file.path));
        assert!(late.len() == 2 && own.len() >= 23, "{} late, {} of the day", late.len(), own.len());
        assert_eq!((late.iter().map(|file| file.rows).sum::<u64>(), own.iter().map(|file| file.rows).sum::<u64>()), (300, 6000));
        assert_eq!(metrics.late_rows.load(Relaxed), 300);
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), made.len() as u64 - 2);
        assert!(waits_for == made.len() && counted_before_handed(&handed), "{handed:?}");
        // The late rows in the late files and no other, every row once.
        let sorted = |mut texts: Vec<String>| {
            texts.sort();
            texts
        };
        let texts_of = |files: &[&Made]| sorted(files.iter().flat_map(|file| file.read.iter().map(|row| row.1.clone())).collect());
        let asked = |late: bool| sorted(rows.iter().enumerate().filter(|(row, _)| is_late(*row) == late).map(|(_, row)| row.1.clone()).collect());
        assert!(texts_of(&late) == asked(true) && texts_of(&own) == asked(false));
        // Each file's least and most time are those of its own rows, which
        // are in the order of their text before that of their times: some
        // file's first and last rows are not its earliest and latest.
        for file in &made {
            assert_eq!(file.span, file.read_span(), "{}", file.path);
            assert!(day_of(file.span.0) == day_of(file.span.1) && (day_of(file.span.0) < day_of(midnight)) == crate::batch::is_late(&file.path), "{}", file.path);
        }
        assert!(made.iter().any(|file| file.span != (file.read[0].0, file.read[file.read.len() - 1].0)));
    }

    #[test]
    fn a_worker_that_begins_again_goes_on_numbering_its_files() {
        // The numbers are kept with the pipeline: whichever thread is
        // worker 1 next, its file has a name none has had.
        let turns = Arc::new(Turns::new(3, Busy::new(3)));
        assert_eq!(turns.file_name("ab12", 1, false), "ab12-01-000000");
        assert_eq!(turns.file_name("ab12", 1, true), "late-ab12-01-000001");
        assert_eq!(turns.file_name("ab12", 2, false), "ab12-02-000000");
        let again = turns.clone();
        let name = std::thread::spawn(move || again.file_name("ab12", 1, false)).join().unwrap();
        assert_eq!(name, "ab12-01-000002");
        assert!(crate::batch::is_late("late-ab12-01-000001.parquet") && !crate::batch::is_late(&format!("{name}.parquet")));
        // Two pipelines made in different milliseconds have different
        // names whatever their random bits, and two of one millisecond
        // have by those.
        assert_eq!(pipeline_name("0193d2a4b5c67def8123456789abcdef"), "0193d2a4b5c689abcdef");
        assert_ne!(pipeline_name("0193d2a4b5c67def8123456789abcdef"), pipeline_name("0193d2a4b5c77def8123456789abcdef"));
        assert_ne!(pipeline_name("0193d2a4b5c67def8123456789abcdef"), pipeline_name("0193d2a4b5c67def8123456789abcdee"));
    }

    #[test]
    fn a_worker_begins_when_the_queue_first_reaches_its_depth() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let metrics = Arc::new(Metrics::default());
        let (done, _files) = flume::unbounded();
        let uploader = Arc::new(Uploader::new(rt.handle().clone(), None, &crate::sink::UploadOptions::default(), metrics.clone(), done, crate::sink::Waiting::new(1 << 10, 0, 1 << 10)));
        let pipeline = Pipeline::start(PipelineConfig { workers: 6, stage: Stage::Decode, ..PipelineConfig::default() }, uploader, metrics).unwrap();
        let begun = || pipeline.turns.begun.iter().filter(|begun| begun.load(SeqCst)).count();
        // The first is there from the start, and alone while nothing waits.
        assert_eq!(begun(), 1);
        pipeline.turns.queued(0);
        assert_eq!(begun(), 1);
        // One waits: the second begins. However often one waits, no more
        // begin than the five whose turn that is.
        pipeline.turns.queued(1);
        assert_eq!(begun(), 2);
        for _ in 0..32 {
            pipeline.turns.queued(1);
        }
        assert!((2..=5).contains(&begun()), "{}", begun());
        assert!(!pipeline.turns.begun[5].load(SeqCst));
        // Stopped, those that began have ended and no other begins.
        let turns = pipeline.turns.clone();
        pipeline.shutdown();
        let had = turns.begun.iter().filter(|begun| begun.load(SeqCst)).count();
        turns.queued(2);
        assert_eq!(turns.begun.iter().filter(|begun| begun.load(SeqCst)).count(), had);
        assert!(turns.handles.lock().unwrap().is_empty());
    }

    #[test]
    fn the_tables_of_a_server_share_the_workers_that_hold_rows() {
        let busy = Busy::new(2);
        assert!(busy.try_begin() && busy.try_begin() && !busy.try_begin());
        // A table's first worker is counted and never refused.
        busy.begin();
        assert_eq!(busy.now(), 3);
        busy.end();
        assert!(!busy.try_begin());
        busy.end();
        assert!(busy.try_begin());
        busy.end();
        busy.end();
        assert_eq!(busy.now(), 0);

        // Two tables with three workers each, on a server of two workers,
        // and a backlog for both: every segment is taken, each table's
        // first worker takes some, and never more hold rows at once than
        // the server's two and the tables' first workers, which begin
        // whoever holds rows already.
        let most = Arc::new(AtomicUsize::new(0));
        let tables: Vec<_> = (0..2)
            .map(|_| {
                let (tx, rx) = flume::bounded::<u32>(64);
                let turns = Arc::new(Turns::new(3, busy.clone()));
                let took: Arc<Vec<AtomicUsize>> = Arc::new((0..3).map(|_| AtomicUsize::new(0)).collect());
                let workers: Vec<_> = (0..3)
                    .map(|id| {
                        let (rx, turns, took, busy, most) = (rx.clone(), turns.clone(), took.clone(), busy.clone(), most.clone());
                        std::thread::spawn(move || {
                            *turns.threads[id].lock().unwrap() = Some(std::thread::current());
                            while turns.first(id, &rx, &mut || {}, &mut Held::none(Default::default()).batch()).is_ok() {
                                most.fetch_max(busy.now(), SeqCst);
                                took[id].fetch_add(1, SeqCst);
                                std::thread::sleep(Duration::from_millis(10));
                                turns.written();
                            }
                        })
                    })
                    .collect();
                (tx, turns, took, workers)
            })
            .collect();
        std::thread::sleep(Duration::from_millis(50));
        for sent in 0..40 {
            for (tx, turns, _, _) in &tables {
                tx.send(sent).unwrap();
                turns.queued(tx.len());
            }
        }
        // All of it is taken while the tables are open: what is queued when
        // a server stops is anybody's, and is not what is measured here.
        let taken = |took: &Vec<AtomicUsize>| took.iter().map(|n| n.load(SeqCst)).sum::<usize>();
        let started = Instant::now();
        while tables.iter().any(|(_, _, took, _)| taken(took) < 40) && started.elapsed() < Duration::from_secs(20) {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!((2..=4).contains(&most.load(SeqCst)), "{most:?}");
        for (tx, _, took, workers) in tables {
            assert_eq!(taken(&took), 40, "{took:?}");
            assert!(took[0].load(SeqCst) > 0, "{took:?}");
            drop(tx);
            for worker in workers {
                worker.join().unwrap();
            }
        }
        assert_eq!(busy.now(), 0);
    }

    /// A worker that would join for a backlog and that memory has no room
    /// for lets go at once of what it keeps for its next batch, and begins
    /// when there is room.
    #[test]
    fn a_worker_that_memory_has_no_room_for_keeps_nothing_meanwhile() {
        let others = Arc::new(AtomicU64::new(900 << 10));
        let theirs = others.clone();
        let held = Held::new(1000 << 10, Default::default(), move || theirs.load(Relaxed));
        let mut first = held.batch();
        first.holds(100 << 10);
        let (tx, rx) = flume::bounded::<usize>(64);
        let turns = Turns::new(2, Busy::new(2));
        (0..BACKLOG).for_each(|n| tx.send(n).unwrap());
        let rested = AtomicUsize::new(0);
        let (began, let_go, took) = std::thread::scope(|scope| {
            let waits = scope.spawn(|| turns.first(1, &rx, &mut || { rested.fetch_add(1, SeqCst); }, &mut held.batch()));
            std::thread::sleep(REST / 10);
            let (began, let_go) = (waits.is_finished(), rested.load(SeqCst));
            others.store(0, Relaxed);
            (began, let_go, waits.join().unwrap())
        });
        assert_eq!((began, let_go, took.ok(), rested.load(SeqCst)), (false, 1, Some(0), 1));
    }

    #[test]
    fn a_trickle_is_one_workers_and_a_backlog_is_shared() {
        let (tx, rx) = flume::bounded::<u32>(64);
        let turns = Arc::new(Turns::new(4, Busy::new(4)));
        let took: Arc<Vec<AtomicUsize>> = Arc::new((0..4).map(|_| AtomicUsize::new(0)).collect());
        let slow = Arc::new(AtomicBool::new(false));
        let workers: Vec<_> = (0..4)
            .map(|id| {
                let (rx, turns, took, slow) = (rx.clone(), turns.clone(), took.clone(), slow.clone());
                std::thread::spawn(move || {
                    *turns.threads[id].lock().unwrap() = Some(std::thread::current());
                    while turns.first(id, &rx, &mut || {}, &mut Held::none(Default::default()).batch()).is_ok() {
                        took[id].fetch_add(1, SeqCst);
                        if slow.load(SeqCst) {
                            std::thread::sleep(Duration::from_millis(60));
                        }
                        turns.written();
                    }
                })
            })
            .collect();
        let taken = |took: &Vec<AtomicUsize>| took.iter().map(|n| n.load(SeqCst)).sum::<usize>();
        let wait_for = |n: usize| {
            let started = Instant::now();
            while taken(&took) < n && started.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        std::thread::sleep(Duration::from_millis(50));
        // One at a time, each after the last was taken: the first worker's,
        // but for one it may not have been back in time to take.
        for sent in 1..=20 {
            tx.send(sent).unwrap();
            turns.queued(tx.len());
            wait_for(sent as usize);
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(took[0].load(SeqCst) >= 18, "{took:?}");
        // A few in one moment, which the first worker has taken before the
        // others have watched them wait: still the first worker's.
        for burst in 0..5 {
            for sent in 0..3 {
                tx.send(sent).unwrap();
                turns.queued(tx.len());
            }
            wait_for(20 + 3 * (burst + 1));
            std::thread::sleep(Duration::from_millis(30));
        }
        assert!(took[0].load(SeqCst) >= 32, "{took:?}");
        // Many at once, to workers that are slow with each: the others join.
        slow.store(true, SeqCst);
        for sent in 0..12 {
            tx.send(sent).unwrap();
            turns.queued(tx.len());
        }
        wait_for(47);
        assert_eq!(taken(&took), 47);
        assert!(took[1..].iter().all(|n| n.load(SeqCst) > 0), "{took:?}");
        // The queue closed: every worker ends.
        drop(tx);
        for worker in workers {
            worker.join().unwrap();
        }
    }
}
