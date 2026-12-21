//! The shared-nothing worker pool.
//!
//! A worker owns its decoder, its column buffers and its file sequence. It
//! takes a sealed segment off the queue, decodes it, and when its batch is
//! full it sorts, encodes one Parquet file and hands it to the uploader.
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
use crate::index::{self, IndexSet};
use crate::metrics::Metrics;
use crate::otlp::Rows;
use crate::parquet_out::{encode, late_rows_apart, sort_by_service_apart, sort_by_time_apart, sort_points_apart, sort_spans_apart, writer_properties, ParquetOptions, RowOrder};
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
    /// The most different terms the text of one file's rows may hold: a
    /// file is ended where its index's table of terms has as many, and the
    /// batch's other rows begin another ([`index::build_within`]). Zero is
    /// no bound.
    pub max_file_terms: usize,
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
    /// A worker that joined for a backlog ends when nothing has waited for
    /// it for this long, and begins again with the next backlog: the
    /// threads of a table follow what it is sent. Zero keeps every worker
    /// that has begun.
    pub leave: Duration,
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
/// otherwise: ten times what a file of ordinary logs holds, and a table of
/// terms of a quarter of a GiB in each worker.
pub const MAX_FILE_TERMS: usize = 1 << 22;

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
            queue_depth: 64,
            late_files: true,
            repeated_maps: true,
            busy: None,
            leave: LEAVE,
            mended: None,
        }
    }
}

/// Arrow string offsets are 32-bit; flush well before any one buffer gets
/// there, whatever the configured batch size.
const MAX_COLUMN_BYTES: usize = 1 << 30;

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
    /// `rest` is called once if none has come after [`REST`]: a worker
    /// keeps room for a batch like its last, and the strings it has met,
    /// and one that has nothing to do is to hold neither. The workers that
    /// joined for a backlog would otherwise each keep a batch's worth for
    /// as long as the server runs.
    ///
    /// A worker other than the first has [`NoMore::Left`] when nothing has
    /// waited for it for [`Turns::leave`]: it is to end, and the queue's
    /// next reaching its depth begins it again.
    fn first<T>(&self, id: usize, rx: &flume::Receiver<T>, rest: &mut dyn FnMut()) -> Result<T, NoMore> {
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
                if !self.busy.try_begin() {
                    // As many of the server's workers hold rows as may,
                    // those of its other tables among them: look again
                    // when some have had time to write theirs out.
                    std::thread::park_timeout(Duration::from_millis(5));
                    continue;
                }
                match rx.try_recv() {
                    Ok(segment) => return Ok(segment),
                    Err(flume::TryRecvError::Disconnected) => {
                        self.busy.end();
                        return Err(NoMore::Closed);
                    }
                    Err(flume::TryRecvError::Empty) => self.busy.end(),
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
        let turns = Arc::new(Turns::of(Parts { node, cfg, props, rx, uploader, metrics: metrics.clone() }, busy));
        // The first worker takes what comes; the others begin when it is
        // more than the first keeps up with ([`Turns::queued`]).
        if !turns.begun.is_empty() {
            turns.begin(0);
        }
        Ok(Pipeline { tx, metrics, turns })
    }

    /// A handle producers use to queue segments.
    pub fn sender(&self) -> SegmentSender {
        SegmentSender { tx: self.tx.clone(), metrics: self.metrics.clone(), turns: self.turns.clone() }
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
}

impl SegmentSender {
    fn account(&self) {
        self.metrics.segments.fetch_add(1, Relaxed);
        self.metrics.queue_depth.fetch_add(1, Relaxed);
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
        (SegmentSender { tx, metrics: Arc::new(Metrics::default()), turns: Arc::new(Turns::new(1, Busy::new(1))) }, rx)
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
        // while its files are cut by their terms ([`Worker::flush`]).
        let mut batch_rows = self.cfg.batch_rows;
        // Whether this worker is counted among those that hold rows.
        let mut counted = false;

        loop {
            let idle = Instant::now();
            let received = match oldest {
                Some(t) => self.rx.recv_timeout(self.cfg.max_batch_age.saturating_sub(t.elapsed())),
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
                    match self.turns.first(self.id, &self.rx, &mut rest) {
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

            let mut closed = false;
            match received {
                Ok(segment) => {
                    m.queue_depth.fetch_sub(1, Relaxed);
                    let t = Instant::now();
                    let mut rows = 0usize;
                    let mut mended = [0u64; 3];
                    for (at, payload) in segment.payloads.iter().enumerate() {
                        rows += batch.decode(payload);
                        // What was mended in this request, for its sender
                        // to be told when it next sends.
                        let here = crate::repairs::take();
                        if here != [0; 3] {
                            for (sum, one) in mended.iter_mut().zip(here) {
                                *sum += one;
                            }
                            if let Some(Some(untold)) = segment.from.get(at) {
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
                    oldest.get_or_insert(segment.created);
                    // Dropping the segment frees the payloads and its permit;
                    // only the claim on the WAL file lives on.
                    tokens.push(SegmentToken { wal_path: segment.wal_path, logged: segment.logged, keys: segment.keys, synced: segment.synced });
                }
                Err(flume::RecvTimeoutError::Timeout) => {}
                Err(flume::RecvTimeoutError::Disconnected) => closed = true,
            }

            let full = batch.rows() as f64 >= batch_rows as f64 * share
                || batch.raw_bytes() as f64 >= self.cfg.batch_bytes as f64 * share
                || batch.max_buffer_bytes() >= MAX_COLUMN_BYTES;
            let aged = oldest.is_some_and(|t| t.elapsed() >= self.cfg.max_batch_age);
            if batch.rows() > 0 && (full || aged || closed) {
                if let Err(err) = self.flush(&mut batch, &mut tokens, &mut size_hint, &mut scratch, &mut batch_rows) {
                    // Nothing sensible can continue from a failed encode: the
                    // rows are acknowledged. Stop the process so the WAL
                    // replays them.
                    eprintln!("worker {}: flush failed: {err:#}", self.id);
                    std::process::abort();
                }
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

    fn flush(
        &self,
        builder: &mut Rows,
        tokens: &mut Vec<SegmentToken>,
        size_hint: &mut usize,
        scratch: &mut index::Scratch,
        batch_rows: &mut usize,
    ) -> Result<()> {
        let m = &self.metrics;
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
        let (batch, own_rows) = match (self.cfg.order, late.as_deref()) {
            (RowOrder::Time, None) if info.sorted => (batch, info.rows),
            (RowOrder::Time, late) => sort_by_time_apart(&batch, late)?,
            (RowOrder::Service | RowOrder::ServiceSeverity | RowOrder::ServiceSeverityText | RowOrder::ServiceSeverityBody | RowOrder::ServiceScopeSeverity, late) => {
                match self.cfg.shape {
                    Shape::Traces => sort_spans_apart(&batch, self.cfg.order, late)?,
                    Shape::Metrics => sort_points_apart(&batch, self.cfg.order, late)?,
                    Shape::Otel | Shape::Events => sort_by_service_apart(&batch, self.cfg.order, late)?,
                }
            }
            (_, Some(late)) => late_rows_apart(&batch, late)?,
            (_, None) => (batch, info.rows),
        };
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
        let shared = full.then(|| BatchTokens::new(std::mem::take(tokens), parts.len(), Some(self.uploader.place(logged))));

        // Files ended where their index's table of terms was full, the
        // fewest rows such a file was left, and the most terms a table held.
        let (mut cut, mut least, mut held) = (0u64, usize::MAX, 0u64);
        let mut parts = std::collections::VecDeque::from(parts);
        while let Some((batch, info, day, late)) = parts.pop_front() {
            // Indexes refer to rows by position, so they are built on the
            // rows in their final order.
            let t = Instant::now();
            let (indexes, rows) = index::build_within(&batch, self.cfg.shape, &self.cfg.index, self.cfg.parquet.row_group_rows, self.cfg.max_file_terms, scratch)?;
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
            let file = encode(&batch, &self.props, *size_hint + *size_hint / 8, indexes.footer)?;
            drop(batch);
            m.encode_ns.fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
            m.files_encoded.fetch_add(1, Relaxed);
            m.rows_encoded.fetch_add(info.rows as u64, Relaxed);
            m.parquet_bytes.fetch_add(file.bytes.len() as u64, Relaxed);
            *size_hint = file.bytes.len();

            let Some(shared) = &shared else { continue };
            let name = self.turns.file_name(&self.node, self.id, late);
            // Where siglake 0.5 and Iceberg's own writers put a day's files.
            let directory = day.map_or(String::new(), |day| format!("day_ts={}/", date_of_day(day)));
            self.uploader.submit(FileJob {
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
            });
        }
        if cut > 0 {
            // Rows like these fill a file's table of terms before a batch
            // is full: the worker's next batches are of half the rows the
            // shortest file was left, since a batch ends with a request
            // and is longer than asked by what the request holds.
            *batch_rows = (least / 2).max(1);
            if m.files_cut_by_terms.fetch_add(cut, Relaxed) == 0 {
                eprintln!(
                    "worker {}: a file was ended at {least} rows, where the text of its rows held {} different terms (--max-file-terms), and the rows after them were written as files of their own. Rows whose words are mostly their own do this. The worker's batches are of {} rows from now on, and of more again when its files hold few terms. Said once; counted at /metrics as siglake_files_cut_by_terms.",
                    self.id, self.cfg.max_file_terms, *batch_rows
                );
            }
        } else if *batch_rows < self.cfg.batch_rows && held < self.cfg.max_file_terms as u64 / 4 {
            // Twice the rows hold at most twice the terms: half of what a
            // file may, and the request a batch ends with.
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

    #[test]
    fn a_worker_that_joined_for_a_backlog_ends_when_none_comes_and_begins_again_with_the_next() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let metrics = Arc::new(Metrics::default());
        let (done, _files) = flume::unbounded();
        let uploader = Arc::new(Uploader::new(rt.handle().clone(), None, &crate::sink::UploadOptions::default(), metrics.clone(), done, crate::sink::Waiting::new(1 << 10, 0)));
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

    #[test]
    fn a_batch_whose_rows_fill_a_table_of_terms_is_written_as_several_files_in_one_commit() {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let worker_of = |max_file_terms: usize| {
            let metrics = Arc::new(Metrics::default());
            let (done, files) = flume::unbounded();
            let options = crate::sink::UploadOptions { keep: true, ..Default::default() };
            let uploader = Arc::new(Uploader::new(rt.handle().clone(), None, &options, metrics.clone(), done, crate::sink::Waiting::new(1 << 10, 1 << 30)));
            let cfg = PipelineConfig { workers: 1, index: crate::engine::DEFAULT_INDEX.parse().unwrap(), max_file_terms, ..PipelineConfig::default() };
            let mut parquet = cfg.parquet.clone();
            parquet.order = cfg.order;
            let props = writer_properties(&parquet, cfg.shape).unwrap();
            let (_tx, rx) = flume::bounded(1);
            let worker = Worker { id: 0, node: "ab12".into(), cfg, props, rx, uploader, metrics: metrics.clone(), turns: Arc::new(Turns::new(1, Busy::new(1))) };
            (worker, metrics, files)
        };
        // Rows of ordinary text with `own` words each that no other row has.
        let body = |row: usize, own: usize| {
            let words: Vec<String> = (0..own).map(|word| format!("r{row:05}w{word:03}")).collect();
            format!("request from host-{:02} took {}ms {}", row % 7, row % 10, words.join(" "))
        };
        let fill = |worker: &Worker, rows: usize, own: usize| {
            let mut batch = worker.fresh();
            let Rows::Otel(_, b) = &mut batch else { panic!("a table of logs") };
            for i in 0..rows {
                b.log_typed.end_row();
                b.push_timestamp(1_700_000_000_000_000_000 + i as i64 * 1_000_000);
                b.observed_ns.push(0);
                b.trace_id.push(&[]);
                b.span_id.push(&[]);
                b.flags.push(0);
                b.sev_text.push(b"INFO");
                b.sev_num.push(9);
                b.service.push(b"svc");
                b.body.push(body(i, own).as_bytes());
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
        };
        // One flush of `rows` such rows: the rows of each file it made, the
        // files its commit waits for, and the text of every row in the
        // order of the files.
        let flush = |worker: &Worker, files: &flume::Receiver<crate::sink::StoredFile>, rows: usize, own: usize, batch_rows: &mut usize| {
            let mut batch = fill(worker, rows, own);
            worker.flush(&mut batch, &mut Vec::new(), &mut 0, &mut index::Scratch::default(), batch_rows).unwrap();
            let (mut made, mut texts, mut waits_for, mut got) = (Vec::new(), Vec::new(), 0, 0);
            while got < rows as u64 {
                let file = files.recv_timeout(Duration::from_secs(30)).expect("a file");
                got += file.rows;
                made.push((file.relative_path.clone(), file.rows));
                waits_for = file.tokens.files();
                let (data, index) = file.kept.clone().expect("the file's bytes");
                assert!(index.is_some(), "{}: no index", file.relative_path);
                for read in ParquetRecordBatchReaderBuilder::try_new(data).unwrap().build().unwrap() {
                    let read = read.unwrap();
                    texts.push((file.relative_path.clone(), read.column_by_name(crate::batch::col::BODY).unwrap().as_string::<i32>().iter().map(|text| text.unwrap().to_string()).collect::<Vec<_>>()));
                }
            }
            // Files are handed over in any order: by their names, which the
            // worker numbers as it makes them.
            made.sort();
            texts.sort();
            let made: Vec<u64> = made.into_iter().map(|(_, rows)| rows).collect();
            (made, waits_for, texts.into_iter().flat_map(|(_, texts)| texts).collect::<Vec<_>>())
        };

        // 2,000 rows of 16 words of their own, and files of 4,096 terms.
        let (worker, metrics, files) = worker_of(4096);
        let mut batch_rows = worker.cfg.batch_rows;
        let (made, waits_for, texts) = flush(&worker, &files, 2000, 16, &mut batch_rows);
        assert!(made.len() == 8 && made[..7].iter().all(|rows| (250..=256).contains(rows)), "{made:?}");
        // Every row once, in the order it had, and one commit for them all.
        assert_eq!(texts, (0..2000).map(|row| body(row, 16)).collect::<Vec<_>>());
        assert_eq!(waits_for, made.len());
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), 7);
        assert_eq!(metrics.rows_encoded.load(Relaxed), 2000);
        // The worker's next batches are of half the rows the shortest of
        // the files that were cut held.
        let least = *made[..7].iter().min().unwrap() as usize;
        assert_eq!(batch_rows, least / 2);
        // The same rows again are the same files.
        let mut again_rows = worker.cfg.batch_rows;
        assert_eq!(flush(&worker, &files, 2000, 16, &mut again_rows).0, made);
        // A batch of the rows learned is one file, and stays that size
        // while its file holds a quarter of the terms a file may or more.
        let (one, waits_for, _) = flush(&worker, &files, batch_rows, 16, &mut batch_rows);
        assert_eq!((one, waits_for, batch_rows), (vec![least as u64 / 2], 1, least / 2));
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), 14);
        // Rows of few terms: twice the rows each batch, up to what was asked.
        let mut sizes = Vec::new();
        while batch_rows < worker.cfg.batch_rows && sizes.len() < 64 {
            flush(&worker, &files, 100, 0, &mut batch_rows);
            sizes.push(batch_rows);
        }
        assert!(sizes.windows(2).all(|two| two[1] == (two[0] * 2).min(worker.cfg.batch_rows)) && batch_rows == worker.cfg.batch_rows, "{sizes:?}");
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), 14);

        // Without the bound: one file, as before there was one.
        let (worker, metrics, files) = worker_of(0);
        let mut batch_rows = worker.cfg.batch_rows;
        let (made, waits_for, texts) = flush(&worker, &files, 2000, 16, &mut batch_rows);
        assert_eq!((made, waits_for, batch_rows), (vec![2000], 1, worker.cfg.batch_rows));
        assert_eq!(texts, (0..2000).map(|row| body(row, 16)).collect::<Vec<_>>());
        assert_eq!(metrics.files_cut_by_terms.load(Relaxed), 0);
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
        let uploader = Arc::new(Uploader::new(rt.handle().clone(), None, &crate::sink::UploadOptions::default(), metrics.clone(), done, crate::sink::Waiting::new(1 << 10, 0)));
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
                            while turns.first(id, &rx, &mut || {}).is_ok() {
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
                    while turns.first(id, &rx, &mut || {}).is_ok() {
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
