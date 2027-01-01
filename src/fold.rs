//! Late rows written again, each day's to files of its own.
//!
//! A worker writes the late rows of a batch, those of other days than
//! nearly all of the batch, to a file of their own
//! ([`crate::batch::late_rows`]), and merges put such files together with
//! one another only. That keeps the files of the rows that came on time to
//! short spans. The files of late rows are left spanning whatever days
//! their rows are of: a table whose senders are weeks late has files of
//! late rows that each cover weeks, a question about one day opens every
//! one of them that covers the day, and a table that keeps its rows for a
//! time cannot let such a file go until its newest row is past that time.
//!
//! A fold reads files of late rows of several days
//! ([`crate::batch::Lane::Mixed`]) and writes their rows again, each day's
//! to files of its own, in the place of the files read, in one snapshot.
//! It is the one work of the merges that reads rows: the rows of a day lie
//! all through its sources, so nothing can be copied. A file is built as a
//! worker builds one, the rows in the table's order and the index made of
//! them again. A day's files are then put together by merges that take
//! the late rows of that day and no others
//! ([`crate::batch::Lane::Day`]), which copy as every merge does.
//!
//! What it holds: the rows of a source are read a row group at a time and
//! put by on the scratch disk by their days, compressed, in files that
//! have no names and are gone with the fold; a day's are then read back a
//! file's worth at a time. With no scratch disk what is put by is held in
//! memory.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufReader, BufWriter, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use arrow::array::{AsArray, RecordBatch, UInt32Array};
use arrow::compute::{concat_batches, take_record_batch};
use arrow::datatypes::{Int64Type, SchemaRef};
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::ipc::CompressionType;
use bytes::Bytes;
use futures_util::FutureExt;
use object_store::ObjectStoreExt;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};

use crate::batch::{col, Shape, DAY_NS, THIN_PREFIX};
use crate::iceberg::{ColumnStats, DataFile, IndexFile};
use crate::index::{self, IndexSet};
use crate::merge::{fetch_footer, footer_of, in_memory, key_of, scratch, span_of, MergeSource, Merged, Window, FOOTER_READ};
use crate::metrics::Metrics;
use crate::parquet_out::{encode_in, in_order, said_once, writer_properties_builder, Groups, ParquetOptions};
use crate::room::held;
use crate::sink::{put_multipart, Store};
use crate::work::{goes_on, Work};

/// How the rows of a table are written again: what a worker of the table
/// builds a file by.
#[derive(Debug, Clone)]
pub struct Fold {
    /// What the index of each file holds, as the table says
    /// ([`crate::iceberg::INDEX_LIST_PROPERTY`]).
    pub index: IndexSet,
    /// How a file is encoded, and with `order` the order of its rows. The
    /// compression is that of the files read, whatever this says.
    pub parquet: ParquetOptions,
    /// The late rows a day a table is to hold for its late rows to be
    /// folded ([`crate::merge::late_rows_a_day`]). A day of fewer makes a
    /// small file, and a question about every day opens one more file for
    /// each day. On the hard corpus's billion rows, where a day has 390,000
    /// late rows, folding them all the same left 147 files where there
    /// were 32: the twenty questions bounded in time were answered 7 to
    /// 14% sooner together, warm, and the other 37 took 22 to 42% longer.
    pub day_rows: u64,
    /// What the folds of the process may have put by at one time.
    pub room: Arc<Room>,
}

/// What the folds of a process may have put by at one time, on its scratch
/// disk or in memory. A fold writes every row there in full, and what a file
/// of late rows has once for all of them once for each: a request of 2 MB
/// whose resource says a megabyte makes 40 GB of it. It is given a part of
/// the room before it reads a row ([`fold_files`]), and one whose part is not
/// free waits until others have ended: so many folds are made at once as have
/// their parts in the room together, however many have a place among the
/// merges of old files. One that has put by as much as its part writes the
/// files of the day it has the most of, and goes on.
///
/// That bounds what it puts by and not what it does. A fold of rows that
/// come to more than `full` in full, and to more than [`UNPACKED`] times what
/// they are stored, is not made, and they stay in the files they are in
/// ([`TooLong`]).
#[derive(Debug)]
pub struct Room {
    most: u64,
    full: u64,
    left: Arc<Semaphore>,
    /// Whose turn it is to take its part, and what the folds under way were
    /// given of the disk ([`put_by_in`]).
    turn: tokio::sync::Mutex<()>,
    given: Arc<AtomicU64>,
    /// The folds that wait for their part, and whether the log says that
    /// some do ([`part_of`]).
    waiting: Mutex<(usize, bool)>,
    /// What a test says is free where rows are put by.
    #[cfg(test)]
    pub(crate) free: AtomicU64,
    /// The files its folds have stored.
    #[cfg(test)]
    stored: AtomicU64,
    /// The row groups fetched and not yet read, at the most, how often its
    /// folds had the allocator give back, and the files whose rows were held
    /// as they were read when the file was done.
    #[cfg(test)]
    most_ahead: AtomicU64,
    #[cfg(test)]
    gave_back: AtomicU64,
    #[cfg(test)]
    held_twice: AtomicU64,
}

/// What a process's folds may put by at one time where it is not told: a
/// quarter of the scratch disk, up to the second of these and to half of the
/// memory the process may use, which is what so many folds at once need
/// besides ([`crate::merger::need_of`]). A fold of ten million ordinary rows
/// is given three to five gigabytes of it, so the first of these, which was
/// the most whatever the disk until 1.0.3, had them made one at a time. It is
/// no less than it was then: the first, or half of the disk where that is
/// less.
const ROOM: u64 = 8 << 30;
const ROOM_MOST: u64 = 32 << 30;

/// What the rows of one fold may be in full whatever its room, and how many
/// times its room they may be: ten million ordinary rows are ten gigabytes or
/// two.
const FULL: u64 = 64 << 30;
const PACKED: u64 = 8;

/// And how many times what they are stored, whatever they come to: ordinary
/// rows are ten to forty.
const UNPACKED: u64 = 64;

/// The part of its room a fold is given at the least, if its rows are as much,
/// and a quarter of it is what it begins with where the disk has no more.
const PART: u64 = 256 << 20;

impl Room {
    /// Room for `most` bytes, or more by less than a mebibyte.
    pub fn of(most: u64) -> Room {
        let mib = most.div_ceil(1 << 20).clamp(1, u32::MAX as u64);
        Room {
            most: mib << 20,
            full: FULL.max(PACKED * (mib << 20)),
            left: Arc::new(Semaphore::new(mib as usize)),
            turn: Default::default(),
            given: Default::default(),
            waiting: Default::default(),
            #[cfg(test)]
            free: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            stored: AtomicU64::new(0),
            #[cfg(test)]
            most_ahead: AtomicU64::new(0),
            #[cfg(test)]
            gave_back: AtomicU64::new(0),
            #[cfg(test)]
            held_twice: AtomicU64::new(0),
        }
    }

    /// Room where nothing was said of it: of the scratch disk what [`ROOM`]
    /// says, and where what is put by is held in memory an eighth of what the
    /// process may use of it, [`ROOM`] at the most. What the rows of one fold
    /// may be in full does not grow with it: that is a fold's work, and not
    /// how many are made at once.
    fn unsaid(disk: Option<u64>, in_memory: bool, memory: u64) -> Room {
        let least = ROOM.min(disk.map_or(u64::MAX, |bytes| bytes / 2));
        let most = match in_memory {
            true => least.min(memory / 8),
            false => least.max(ROOM_MOST.min(disk.unwrap_or(0) / 4).min(memory / 2)),
        };
        Room { full: FULL, ..Room::of(most) }
    }

    /// What is free now in `dir`, where rows are put by, as far as can be
    /// told, less what the merges and folds under way were given of it: and
    /// on the disk of the server's log, what that leaves the log
    /// ([`crate::merge::room_to_put_by`]).
    fn free_in(&self, dir: Option<&std::path::Path>) -> u64 {
        #[cfg(test)]
        if self.free.load(Relaxed) < u64::MAX {
            return self.free.load(Relaxed).saturating_sub(self.given.load(Relaxed));
        }
        dir.and_then(crate::merge::room_to_put_by).unwrap_or(u64::MAX)
    }

    /// What the rows of one fold may be in full.
    pub(crate) fn full(&self) -> u64 {
        self.full
    }

    /// What a test calls the folds that have this room ([`crate::stops`]).
    #[cfg(test)]
    fn name(&self) -> String {
        format!("{self:p}")
    }

    fn waiting(&self) -> std::sync::MutexGuard<'_, (usize, bool)> {
        self.waiting.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Wait for so many bytes of it, no more than all, and beside other
    /// folds until the disk has them free too ([`put_by_in`]), one fold
    /// after another as they came. The room is reckoned from the size of the
    /// disk and not from what is free of it: of a disk of 128 GiB that has 8
    /// left it is 32. A fold with no other beside it does not wait for the
    /// disk: nothing here will give any back, and it does with less.
    async fn take(&self, bytes: u64) -> Result<OwnedSemaphorePermit> {
        let bytes = bytes.min(self.most);
        let _turn = self.turn.lock().await;
        let part = self.left.clone().acquire_many_owned(bytes.div_ceil(1 << 20) as u32).await?;
        while self.given.load(Relaxed) > 0 && bytes > part_of_free(self.free_in(scratch())) {
            tokio::time::sleep(DISK_LOOK).await;
        }
        Ok(part)
    }
}

/// What folds take at the most of what is free of a disk: three quarters,
/// for others fill it too.
fn part_of_free(free: u64) -> u64 {
    free / 4 * 3
}

/// How often a fold that waits for the disk to have room beside others looks
/// whether it has.
const DISK_LOOK: Duration = if cfg!(test) { Duration::from_millis(20) } else { Duration::from_secs(1) };

/// How long a fold waits for its part before the log says so.
const SAID_AFTER: Duration = if cfg!(test) { Duration::from_millis(200) } else { Duration::from_secs(60) };

/// A fold's part of the room, waited for where it is not free. Those that
/// wait, and their rows, are counted meanwhile: they have a place among the
/// merges of old files, so nothing else says that they are not at work. The
/// log says it of the first that has waited for [`SAID_AFTER`], and not again
/// before none waits.
async fn part_of(room: &Room, bytes: u64, rows: u64, metrics: &Metrics) -> Result<OwnedSemaphorePermit> {
    let mut part = std::pin::pin!(room.take(bytes));
    if let Some(part) = part.as_mut().now_or_never() {
        return part;
    }
    let waits = Waits::of(room, metrics, rows);
    tokio::select! {
        biased;
        part = part.as_mut() => return part,
        _ = tokio::time::sleep(SAID_AFTER) => waits.say(bytes),
    }
    part.await
}

/// A fold that waits for its part of the room, counted for as long as this
/// is there.
struct Waits<'a> {
    room: &'a Room,
    metrics: &'a Metrics,
    rows: u64,
}

impl Waits<'_> {
    fn of<'a>(room: &'a Room, metrics: &'a Metrics, rows: u64) -> Waits<'a> {
        room.waiting().0 += 1;
        metrics.folds_waiting_for_room.fetch_add(1, Relaxed);
        metrics.fold_rows_waiting_for_room.fetch_add(rows, Relaxed);
        Waits { room, metrics, rows }
    }

    fn say(&self, bytes: u64) {
        let mut waiting = self.room.waiting();
        if !std::mem::replace(&mut waiting.1, true) {
            eprintln!(
                "a fold of {} late rows has waited {} s for its part of what folds may put by at one time, {} MiB of {} (--merge-fold-room-mib), or for the scratch disk to have as much free beside what others were given, and {} wait so: they are made as others end. It is one at a time where no two have their parts there together. Where the scratch disk (--scratch-dir) has more to give, more are made at once: \"Rows that come late\" in docs/running.md. This is said once, until none waits",
                self.rows,
                SAID_AFTER.as_secs(),
                bytes >> 20,
                self.room.most >> 20,
                waiting.0
            );
        }
    }
}

impl Drop for Waits<'_> {
    fn drop(&mut self) {
        self.metrics.folds_waiting_for_room.fetch_sub(1, Relaxed);
        self.metrics.fold_rows_waiting_for_room.fetch_sub(self.rows, Relaxed);
        let mut waiting = self.room.waiting();
        waiting.0 -= 1;
        waiting.1 &= waiting.0 > 0;
    }
}

static ROOM_SAID: OnceLock<Arc<Room>> = OnceLock::new();

/// Say how many bytes this process's folds may have put by at one time.
/// Counts when it is said before the first of its tables is opened.
pub fn set_room(bytes: u64) {
    let _ = ROOM_SAID.set(Arc::new(Room::of(bytes)));
}

/// The room this process's folds share.
pub(crate) fn room() -> Arc<Room> {
    ROOM_SAID.get_or_init(|| Arc::new(Room::unsaid(scratch().and_then(crate::wal::disk).map(|(bytes, _)| bytes), scratch().is_none_or(in_memory), crate::metrics::memory_bytes()))).clone()
}

/// What a fold is refused with whose rows are more in full than one writes
/// again ([`Room`]), or of which one is more than the room there is.
#[derive(Debug)]
pub(crate) struct TooLong {
    /// What the rows of each of its files are in full, by the files' paths.
    pub in_full: Vec<(String, u64)>,
    /// And what the files are.
    stored: u64,
    most: u64,
    one: bool,
}

impl std::fmt::Display for TooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let gib = |bytes: u64| bytes as f64 / (1u64 << 30) as f64;
        let whole = gib(self.in_full.iter().map(|(_, bytes)| bytes).sum());
        match self.one {
            false => {
                let (stored, most) = (gib(self.stored), gib(self.most));
                write!(f, "its rows are {whole:.1} GiB with every value written out, and {:.0} times what they are stored ({stored:.3} GiB): a fold writes again what comes to no more than {most:.1} GiB ({PACKED} times --merge-fold-room-mib, {} GiB at the least), or to no more than {UNPACKED} times what it is stored", whole / stored, FULL >> 30)
            }
            true => write!(f, "one of its rows is more than the {:.1} GiB there is room for (--merge-fold-room-mib)", gib(self.most)),
        }
    }
}

impl std::error::Error for TooLong {}

/// What a fold is put off with for which there is room, on a disk that is
/// too full to have it: nothing was read, and it is made once there is.
#[derive(Debug)]
pub(crate) struct Crowded {
    wanted: u64,
    free: u64,
}

impl std::fmt::Display for Crowded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "its rows may be {} MiB, put by, and that is more than three quarters of the {} MiB that are free where they would be (--scratch-dir)", self.wanted >> 20, self.free >> 20)
    }
}

impl std::error::Error for Crowded {}

/// What putting rows by ends with where one is more than all the room.
#[derive(Debug)]
struct Past;

impl std::fmt::Display for Past {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a row is more, put by, than the fold has room for")
    }
}

impl std::error::Error for Past {}

/// What the rows of a file are with every value written out, by its footer:
/// of a column that does not say it, what it is unpacked.
fn in_full(footer: &ParquetMetaData) -> u64 {
    (0..footer.num_row_groups()).map(|group| in_full_of(footer, group)).sum()
}

fn in_full_of(footer: &ParquetMetaData, group: usize) -> u64 {
    let strings: u64 = held(footer, group, |_| true).map(|(at, bytes)| bytes.unwrap_or(footer.row_group(group).column(at).uncompressed_size().max(0) as u64)).sum();
    let values: u64 = footer.row_group(group).columns().iter().map(|column| column.num_values().max(0) as u64).sum();
    strings + 8 * values
}

/// The sizes a fold goes by.
#[derive(Debug, Clone, Copy)]
struct Sizes {
    /// The days one fold gives files of their own, at most: the first it
    /// meets. The rows of any others go together into files of thin days
    /// ([`crate::batch::Lane::Thin`]), which are not written again. Late
    /// rows are of a few days, or of some weeks; a sender whose clock
    /// gives every row a day of its own is not to leave a file a row.
    days_most: usize,
    /// Rows of a file a fold writes, about: a day's are cut into as many.
    /// One such file is built at a time and held whole while it is.
    file_rows: usize,
    /// The bytes of a file's rows as they are held in memory
    /// ([`bytes_of`]) at which the file is full whatever its rows: what a
    /// worker's batch is cut at (`--batch-mb`), or less where there is less
    /// memory ([`Sizes::file_bytes_for`]). A file is one row group
    /// and is held whole, and rows that carry long values are that many
    /// bytes long before they are `file_rows`: of spans with what a model
    /// was asked and said, 262,144 are 17 GiB.
    file_bytes: usize,
    /// Rows read at a time of a source.
    read_rows: usize,
    /// The bytes read at a time of a source, about, by what its footer
    /// says its rows are in full, and the most put by at a time of more rows
    /// than one: fewer rows at a time where they are long.
    read_bytes: usize,
    /// The bytes the fold may put by.
    put_by: u64,
}

impl Default for Sizes {
    fn default() -> Self {
        Sizes { days_most: 128, file_rows: 1 << 18, file_bytes: 512 << 20, read_rows: 1 << 15, read_bytes: 64 << 20, put_by: u64::MAX }
    }
}

/// The bytes of a batch's rows as they are in memory: of the rows
/// themselves, whatever larger buffers they are slices of (what is read
/// back from the scratch disk is slices of what was read at once).
fn bytes_of(batch: &RecordBatch) -> usize {
    batch.columns().iter().map(|column| column.to_data().get_slice_memory_size().unwrap_or(0)).sum()
}

impl Sizes {
    /// The bytes a file is full at where the process may count on so much
    /// memory: a batch's, were it to have three workers. While one file is
    /// built another waits for the store and a third is on its way there.
    fn file_bytes_for(may_count_on: u64) -> usize {
        Sizes::default().file_bytes.min(crate::engine::batch_mb_for(3, may_count_on) << 20)
    }

    /// The rows to read at a time of a row group of `rows` rows that are
    /// `bytes` in full.
    fn read_rows_of(&self, rows: i64, bytes: u64) -> usize {
        let row_bytes = (bytes as usize).checked_div(rows.max(0) as usize).unwrap_or(0).max(1);
        self.read_rows.min((self.read_bytes / row_bytes).max(1))
    }
}

/// What a fold puts by of one day, or of the thin days together: in a
/// file of the scratch disk that has no name and is gone when it is let
/// go ([`index::scratch_file`]), or in memory where there is no such disk.
enum Put {
    Disk(StreamWriter<BufWriter<Counted>>),
    Memory(Vec<RecordBatch>, Taken),
}

/// A file of the scratch disk that takes no more than is left of what its
/// fold may put by.
struct Counted {
    file: index::ScratchFile,
    taken: Taken,
}

/// What a spill has taken of what its fold may put by, given back when it is
/// let go of.
struct Taken {
    left: Arc<AtomicU64>,
    bytes: u64,
    past: bool,
}

impl Taken {
    /// Take so many more, if they are left.
    fn take(&mut self, bytes: u64) -> bool {
        self.past |= self.left.try_update(Relaxed, Relaxed, |left| left.checked_sub(bytes)).is_err();
        self.bytes += if self.past { 0 } else { bytes };
        !self.past
    }
}

impl Drop for Taken {
    fn drop(&mut self) {
        self.left.fetch_add(self.bytes, Relaxed);
    }
}

impl Write for Counted {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if !self.taken.take(bytes.len() as u64) {
            return Err(std::io::Error::other(Past));
        }
        self.file.write_all(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

struct Spill {
    put: Put,
    rows: usize,
}

impl Spill {
    fn new(dir: Option<&Path>, schema: &SchemaRef, left: &Arc<AtomicU64>, held: usize) -> Result<Spill> {
        let taken = Taken { left: left.clone(), bytes: 0, past: false };
        let put = match dir {
            Some(dir) => {
                // Compressed lightly: text is most of a row, and the disk
                // is slower than the processor that packs it.
                let options = IpcWriteOptions::default().try_with_compression(Some(CompressionType::LZ4_FRAME))?;
                let file = BufWriter::with_capacity(held, Counted { file: index::scratch_file(dir)?, taken });
                Put::Disk(StreamWriter::try_new_with_options(file, schema, options)?)
            }
            None => Put::Memory(Vec::new(), taken),
        };
        Ok(Spill { put, rows: 0 })
    }

    fn taken(&self) -> &Taken {
        match &self.put {
            Put::Disk(writer) => &writer.get_ref().get_ref().taken,
            Put::Memory(_, taken) => taken,
        }
    }

    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.rows += batch.num_rows();
        match &mut self.put {
            Put::Disk(writer) => {
                let put = writer.write(&batch);
                self.put_by(put)
            }
            Put::Memory(batches, taken) => {
                ensure!(taken.take(bytes_of(&batch) as u64), Past);
                batches.push(batch);
                Ok(())
            }
        }
    }

    /// `put`, which may have failed for want of room.
    fn put_by(&self, put: Result<(), arrow::error::ArrowError>) -> Result<()> {
        ensure!(!self.taken().past, Past);
        put.context("put rows by on the scratch disk")
    }

    /// What was put by, to be read back in the order it was written.
    fn read(mut self) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> {
        if let Put::Disk(writer) = &mut self.put {
            // Everything written, which the reader's own reads then see.
            let put = writer.finish().and_then(|()| Ok(writer.get_mut().flush()?));
            self.put_by(put)?;
        }
        match self.put {
            Put::Disk(writer) => {
                let Counted { mut file, taken } = writer.into_inner()?.into_inner().map_err(|err| anyhow::anyhow!("put rows by on the scratch disk: {}", err.error()))?;
                file.seek(SeekFrom::Start(0)).context("read back what was put by")?;
                let reader = StreamReader::try_new(BufReader::with_capacity(256 << 10, file), None)?;
                Ok(Box::new(reader.map(move |batch| {
                    let _until_read = &taken;
                    batch.context("read back what was put by")
                })))
            }
            Put::Memory(batches, taken) => Ok(Box::new(batches.into_iter().map(move |batch| {
                let _until_read = &taken;
                Ok(batch)
            }))),
        }
    }
}

/// A row group of a source, for whoever puts its rows by.
struct Read {
    reader: ArrowReaderMetadata,
    group: usize,
    window: Window,
    path: Arc<str>,
    /// Its part of what may be fetched and not yet read.
    ahead: Option<Ahead>,
}

/// One row group's part of what may be fetched and not yet read.
struct Ahead {
    _permit: OwnedSemaphorePermit,
    /// The row groups that hold a part, counted for a test.
    #[cfg(test)]
    held: Arc<AtomicU64>,
}

/// Off the count before the permit is given back, as a value's own drop runs
/// before its fields': whoever waits for the permit counts this one no more.
/// The permits themselves do not tell. One gives its room back first and lets
/// go of the semaphore after that, so for a moment the next is seen beside
/// it, more often the busier the machine.
#[cfg(test)]
impl Drop for Ahead {
    fn drop(&mut self) {
        self.held.fetch_sub(1, Relaxed);
    }
}

/// One file of a fold, built and not yet stored.
struct Built {
    thin: bool,
    data: Bytes,
    metadata: Arc<ParquetMetaData>,
    sidecar: Option<Bytes>,
    rows: u64,
    min_ts_ns: i64,
    max_ts_ns: i64,
    index_ns: u64,
    build_ns: u64,
}

/// What a fold has put by: each day's rows apart, and the thin days' together.
struct Putting {
    days: BTreeMap<i64, Spill>,
    thin: Option<Spill>,
    /// The days that have files of their own, those written already among
    /// them.
    given: BTreeSet<i64>,
    left: Arc<AtomicU64>,
}

impl Putting {
    /// The spill that has taken the most, taken out: the last it is of the
    /// day where nothing more comes, and no small one where there is room for
    /// a few.
    fn largest(&mut self) -> Option<(Option<i64>, Spill)> {
        let day = self.days.iter().max_by_key(|(_, spill)| spill.taken().bytes).map(|(day, spill)| (*day, spill.taken().bytes));
        match (day, &self.thin) {
            (Some((_, bytes)), Some(thin)) if thin.taken().bytes > bytes => self.thin.take().map(|spill| (None, spill)),
            (Some((day, _)), _) => self.days.remove(&day).map(|spill| (Some(day), spill)),
            (None, _) => self.thin.take().map(|spill| (None, spill)),
        }
    }
}

/// The rows of the sources put by, each day's apart, and given to `build` in
/// the order of their days, last the thin days together when any row is of
/// one; those of the day that has taken the most before that, wherever what
/// comes next may be more than is left.
fn put_by(mut from: mpsc::Receiver<Read>, shape: Shape, dir: Option<&Path>, sizes: Sizes, build: &mut dyn FnMut(Option<i64>, Spill) -> Result<()>) -> Result<()> {
    let columns = shape.schema();
    let mut put = Putting { days: BTreeMap::new(), thin: None, given: BTreeSet::new(), left: Arc::new(AtomicU64::new(sizes.put_by)) };
    // What a spill holds before it is written, of which there may be as many
    // as days.
    let held = (sizes.put_by / 1024).clamp(1 << 10, 256 << 10) as usize;
    while let Some(Read { reader, group, window, path, ahead: _until_read }) = from.blocking_recv() {
        #[cfg(test)]
        crate::stops::here("a row group of a fold", &path);
        goes_on()?;
        let said = reader.metadata().row_group(group);
        let read_rows = sizes.read_rows_of(said.num_rows(), in_full_of(reader.metadata(), group));
        // Those bytes are of strings that are stored once for many rows.
        let fits = crate::room::fits_of(|| window.view(), reader.metadata(), group);
        let batches = crate::room::rows_of(window, reader, group, &fits, read_rows).with_context(|| format!("read row group {group} of {path}"))?;
        for batch in batches {
            let batch = batch.with_context(|| format!("read row group {group} of {path}"))?;
            if batch.num_rows() == 0 {
                continue;
            }
            // The files do not all have the same maps of typed values: the
            // rows are put by with each the table has, and the files
            // made of them leave out what none of their rows has.
            let batch = crate::batch::with_typed(&batch, &columns)?;
            let ts = batch.column_by_name(col::TIMESTAMP_NS).context("timestamp_ns column")?.as_primitive::<Int64Type>().values();
            // Mostly a stretch of rows is of few days.
            let first = ts[0].div_euclid(DAY_NS);
            let mut pieces: Vec<(i64, RecordBatch)> = Vec::new();
            if ts.iter().all(|t| t.div_euclid(DAY_NS) == first) {
                pieces.push((first, batch.clone()));
            } else {
                let mut rows: BTreeMap<i64, Vec<u32>> = BTreeMap::new();
                for (row, t) in ts.iter().enumerate() {
                    rows.entry(t.div_euclid(DAY_NS)).or_default().push(row as u32);
                }
                for (day, rows) in rows.into_iter().rev() {
                    pieces.push((day, take_record_batch(&batch, &UInt32Array::from(rows))?));
                }
            }
            // Long rows may stand together among short ones. A slice of a
            // map has all of its entries: they are copied.
            while let Some((day, piece)) = pieces.pop() {
                let rows = piece.num_rows() as u32;
                if rows > 1 && bytes_of(&piece) > sizes.read_bytes {
                    for half in [rows / 2..rows, 0..rows / 2] {
                        pieces.push((day, take_record_batch(&piece, &UInt32Array::from_iter_values(half))?));
                    }
                    continue;
                }
                // It is no more than this put by, with what each spill holds
                // and what is said of its columns.
                let bytes = (bytes_of(&piece) + bytes_of(&piece) / 64 + (64 << 10).min(16 * held) + (put.days.len() + 2) * held) as u64;
                while put.left.load(Relaxed) < bytes {
                    let Some((day, spill)) = put.largest() else { break };
                    build(day, spill)?;
                }
                let schema = piece.schema();
                let spill = match put.given.contains(&day) || put.given.len() < sizes.days_most {
                    true => {
                        put.given.insert(day);
                        match put.days.entry(day) {
                            std::collections::btree_map::Entry::Occupied(spill) => spill.into_mut(),
                            std::collections::btree_map::Entry::Vacant(place) => place.insert(Spill::new(dir, &schema, &put.left, held)?),
                        }
                    }
                    false => match &mut put.thin {
                        Some(spill) => spill,
                        None => put.thin.insert(Spill::new(dir, &schema, &put.left, held)?),
                    },
                };
                spill.write(piece)?;
            }
        }
    }
    for (day, spill) in put.days {
        build(Some(day), spill)?;
    }
    put.thin.map_or(Ok(()), |spill| build(None, spill))
}

/// The files of what was put by of a day, or of the thin ones, built one at
/// a time and handed on: its rows read back a file's worth at a time, put in
/// the table's order, their index made and the file encoded, as a worker does.
#[allow(clippy::too_many_arguments)]
fn build(day: Option<i64>, spill: Spill, shape: Shape, how: &Fold, properties: &WriterProperties, sizes: Sizes, buffers: &mut index::Scratch, to: &mpsc::Sender<Built>) -> Result<()> {
    let mut left = spill.rows;
    let mut held: Vec<RecordBatch> = Vec::new();
    let (mut rows, mut bytes) = (0usize, 0usize);
    let mut batches = spill.read()?.peekable();
    while let Some(batch) = batches.next() {
        goes_on()?;
        let batch = batch?;
        rows += batch.num_rows();
        bytes += bytes_of(&batch);
        left = left.saturating_sub(batch.num_rows());
        held.push(batch);
        // A file is full at its rows, unless what is left of the day
        // would be a small one by itself; and at its bytes whatever
        // is left, which is then no small one for its few rows.
        let full = (rows >= sizes.file_rows && left >= sizes.file_rows / 4) || bytes >= sizes.file_bytes;
        if !(full || batches.peek().is_none()) {
            continue;
        }
        #[cfg(test)]
        crate::stops::here("a file of a fold", &how.room.name());
        let started = Instant::now();
        let long = bytes >= sizes.file_bytes / 2;
        let give_back = || {
            if long {
                #[cfg(not(test))]
                crate::heap::collect(crate::heap::Give::All);
                #[cfg(test)]
                how.room.gave_back.fetch_add(1, Relaxed);
            }
        };
        let read = concat_batches(&held[0].schema(), &held)?;
        held.clear();
        (rows, bytes) = (0, 0);
        let batch = in_order(&read, shape, how.parquet.order)?;
        #[cfg(test)]
        crate::stops::here("a file of a fold, in order", &how.room.name());
        goes_on()?;
        // Nothing asks for them as they were read, which is as much again as
        // the file's rows. What long ones were held in goes back at once: the
        // allocator keeps it a second, and the next file is begun in less.
        #[cfg(test)]
        let as_read = Arc::downgrade(read.column(0));
        drop(read);
        give_back();
        let ts = batch.column_by_name(col::TIMESTAMP_NS).context("timestamp_ns column")?.as_primitive::<Int64Type>().values();
        let (min_ts_ns, max_ts_ns) = ts.iter().fold((i64::MAX, i64::MIN), |(min, max), &t| (min.min(t), max.max(t)));
        let indexing = Instant::now();
        let said = said_once(&batch, how.parquet.dictionary_page_bytes)?;
        let groups = Groups::of(&said, properties);
        let (indexes, _) = index::build_within(&batch, shape, &how.index, &groups.ends, 0, buffers)?;
        let index_ns = indexing.elapsed().as_nanos() as u64;
        #[cfg(test)]
        crate::stops::here("a file of a fold, indexed", &how.room.name());
        goes_on()?;
        let file = encode_in(&said, &groups, batch.num_rows() * 256, indexes.footer, crate::batch::short_copies_made())?;
        drop(said);
        let built = Built {
            thin: day.is_none(),
            data: file.bytes,
            metadata: file.metadata,
            sidecar: indexes.sidecar,
            rows: batch.num_rows() as u64,
            min_ts_ns,
            max_ts_ns,
            index_ns,
            build_ns: started.elapsed().as_nanos() as u64,
        };
        #[cfg(test)]
        how.room.held_twice.fetch_add(as_read.strong_count() as u64, Relaxed);
        drop(batch);
        give_back();
        #[cfg(test)]
        crate::stops::here("a file of a fold, made", &how.room.name());
        // Whoever stores the files says why, where it has stopped.
        to.blocking_send(built).ok().context("the fold's files are not taken")?;
    }
    Ok(())
}

/// Write the rows of `sources` again, each day's to files of its own, and
/// store the files and their indexes: what is put in the sources' place.
/// The files hold the sources' rows, every one once.
///
/// It waits for its part of what the folds of the process may put by
/// ([`Room`]): a third of what its rows are in full, which is more than
/// ordinary ones come to, or all there is. Where the disk is too full for a
/// part worth having it is put off ([`Crowded`]), and where its rows are more
/// in full than a fold writes again it is refused ([`TooLong`]): both before a
/// row is read. While it waits it is counted in `metrics` ([`part_of`]).
pub(crate) async fn fold_files(store: &Store, sources: Vec<MergeSource>, shape: Shape, column_stats: bool, how: &Fold, metrics: &Metrics) -> Result<Vec<Merged>> {
    let footers = footers_of(store, &sources).await?;
    let in_full: Vec<(String, u64)> = sources.iter().zip(&footers).map(|(source, footer)| (source.file.path.clone(), in_full(footer))).collect();
    let whole = in_full.iter().map(|(_, bytes)| bytes).sum::<u64>();
    let stored = sources.iter().map(|source| source.file.size).sum::<u64>();
    if whole > how.room.full.max(UNPACKED * stored) {
        return Err(TooLong { in_full, stored, most: how.room.full, one: false }.into());
    }
    // What says where they are comes to little beside them, but of few.
    let wanted = (whole / 3).max((whole + whole / 32 + (1 << 20)).min(PART)).min(how.room.most);
    // Its part of the room and what it is given of the disk are the fold's
    // until it has ended, and its thread, which holds what is put by there.
    let room = part_of(&how.room, wanted, sources.iter().map(|source| source.file.rows).sum(), metrics).await?;
    let (put_by, given) = put_by_in(&how.room, wanted, scratch())?;
    let work = Work::here().holding((given, room));
    let read_bytes = Sizes::default().read_bytes.min(put_by as usize / 8);
    let file_bytes = Sizes::file_bytes_for(crate::metrics::memory_bytes());
    match work.part(fold_as(store, &sources, &footers, shape, column_stats, how, Sizes { put_by, read_bytes, file_bytes, ..Sizes::default() })).await {
        Err(err) if err.is::<Past>() => Err(TooLong { in_full, stored, most: put_by, one: true }.into()),
        done => done,
    }
}

/// What a fold was given of the disk its rows are put by on, until it ends.
struct Given {
    of: Arc<AtomicU64>,
    put_by: crate::merge::PutBy,
    #[cfg(test)]
    room: String,
}

impl Given {
    fn of(room: &Room, dir: &std::path::Path, bytes: u64) -> Given {
        room.given.fetch_add(bytes, Relaxed);
        Given { of: room.given.clone(), put_by: crate::merge::PutBy::given(dir, bytes), #[cfg(test)] room: room.name() }
    }
}

impl Drop for Given {
    fn drop(&mut self) {
        #[cfg(test)]
        crate::stops::here("the disk of a fold, given back", &self.room);
        self.of.fetch_sub(self.put_by.bytes(), Relaxed);
    }
}

/// What a fold that wants `wanted` puts by in `dir`: three quarters at the
/// most of what is free there and was given to no other merge or fold
/// ([`part_of_free`]), and that given to it until it ends; put off
/// ([`Crowded`]) where it is less than a part worth having. Looked at and
/// given at once, as a merge's ([`crate::merge::taking`]).
fn put_by_in(room: &Room, wanted: u64, dir: Option<&std::path::Path>) -> Result<(u64, Option<Given>)> {
    let _taking = crate::merge::taking();
    let free = room.free_in(dir);
    #[cfg(test)]
    if let Some(dir) = dir {
        crate::merge::pause_after_look(dir);
    }
    let put_by = wanted.min(part_of_free(free));
    if put_by < wanted.min(PART / 4) {
        return Err(Crowded { wanted: wanted.min(PART / 4), free }.into());
    }
    Ok((put_by, dir.map(|dir| Given::of(room, dir, put_by))))
}

/// The footers of a fold's sources.
async fn footers_of(store: &Store, sources: &[MergeSource]) -> Result<Vec<Arc<ParquetMetaData>>> {
    let mut footers = Vec::with_capacity(sources.len());
    for MergeSource { file, kept } in sources {
        footers.push(Arc::new(match kept {
            Some((data, _)) => footer_of(data, &file.path)?,
            None => fetch_footer(store, &file.path, file.size, FOOTER_READ).await?,
        }));
    }
    Ok(footers)
}

/// [`fold_files`], by `sizes`.
async fn fold_as(store: &Store, sources: &[MergeSource], footers: &[Arc<ParquetMetaData>], shape: Shape, column_stats: bool, how: &Fold, sizes: Sizes) -> Result<Vec<Merged>> {
    let rows: u64 = sources.iter().map(|source| source.file.rows).sum();
    let (count, from_memory) = (sources.len(), sources.iter().filter(|source| source.kept.is_some()).count());
    let mut properties = writer_properties_builder(&how.parquet, shape)?;
    if let Some(column) = footers.iter().find_map(|footer| footer.row_groups().first()?.columns().first()) {
        properties = properties.set_compression(column.compression());
    }
    // The sources' rows, read a row group at a time and put by, and the
    // files, built one at a time.
    let work = Work::here();
    let (to, from) = mpsc::channel::<Read>(2);
    let mut to = Some(to);
    let (built, mut files_built) = mpsc::channel::<Built>(1);
    let working = work.on_a_thread({
        let (how, properties) = (how.clone(), properties.build());
        move || {
            let (started, mut buffers, mut rows, mut build_ns) = (Instant::now(), index::Scratch::default(), 0u64, 0u64);
            put_by(from, shape, scratch(), sizes, &mut |day, spill| {
                let building = Instant::now();
                rows += spill.rows as u64;
                build(day, spill, shape, &how, &properties, sizes, &mut buffers, &built)?;
                build_ns += building.elapsed().as_nanos() as u64;
                Ok(())
            })?;
            anyhow::Ok((rows, started.elapsed().as_nanos() as u64 - build_ns))
        }
    });
    // As many row groups are fetched before the one that is read as come to
    // what a file may be, or that one alone.
    let mib = |bytes: u64| bytes.div_ceil(1 << 20).max(1) as u32;
    let most_ahead = mib(sizes.file_bytes as u64);
    let ahead = Arc::new(Semaphore::new(most_ahead as usize));
    #[cfg(test)]
    let held: Arc<AtomicU64> = Default::default();
    let fetching = async {
        let Some(sending) = &to else { return Ok(()) };
        for (source, footer) in sources.iter().zip(footers) {
            let path: Arc<str> = Arc::from(source.file.path.as_str());
            ensure!(footer.file_metadata().num_rows() as u64 == source.file.rows, "{path} has {} rows as it is held here and the table says {}", footer.file_metadata().num_rows(), source.file.rows);
            let reader = ArrowReaderMetadata::try_new(footer.clone(), ArrowReaderOptions::new()).with_context(|| format!("read the columns of {path}"))?;
            let key = key_of(store, &path)?;
            for group in 0..footer.num_row_groups() {
                let span = span_of(footer, group);
                let (bytes, ahead) = match &source.kept {
                    Some((data, _)) => (data.slice(span.start as usize..span.end as usize), None),
                    None => {
                        let taken = Ahead {
                            _permit: ahead.clone().acquire_many_owned(mib(span.end - span.start).min(most_ahead)).await?,
                            #[cfg(test)]
                            held: held.clone(),
                        };
                        #[cfg(test)]
                        how.room.most_ahead.fetch_max(held.fetch_add(1, Relaxed) + 1, Relaxed);
                        (store.store.get_range(&key, span.clone()).await.with_context(|| format!("fetch row group {group} of {path}"))?, Some(taken))
                    }
                };
                if sending.send(Read { reader: reader.clone(), group, window: Window::at(span.start, bytes), path: path.clone(), ahead }).await.is_err() {
                    // Whoever puts the rows by has stopped, and says why.
                    return Ok(());
                }
            }
        }
        // All of them. Where they are not, the thread's end of this stays
        // open until the thread has been told: it would take what it has
        // put by for all there is, and build a day's file of it.
        to = None;
        Ok(())
    };
    // What of it the store may have, for where the fold fails.
    let stored: std::sync::Mutex<Vec<String>> = Default::default();
    let storing = async {
        let mut files: Vec<Merged> = Vec::new();
        while let Some(built) = files_built.recv().await {
            let storing = Instant::now();
            let name = format!("{}f-{}", if built.thin { THIN_PREFIX } else { "late-" }, uuid::Uuid::now_v7().simple());
            let (data_path, index_path) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
            let size = built.data.len() as u64;
            let stats = column_stats.then(|| ColumnStats::from_footer(&built.metadata));
            let (data_key, index_key) = (store.key(&data_path), store.key(&index_path));
            stored.lock().expect("nothing panics that holds it").extend([data_path.clone(), index_path.clone()]);
            #[cfg(test)]
            how.room.stored.fetch_add(1, Relaxed);
            let (index, index_bytes) = match built.sidecar {
                Some(sidecar) => {
                    let (index_bytes, tail) = (sidecar.len() as u64, index::index_tail(&sidecar));
                    // The index first, as a worker's files are stored.
                    put_multipart(store, &index_key, sidecar, 16 << 20, 8).await.with_context(|| format!("store {index_path}"))?;
                    (Some(IndexFile { path: store.url_for(&index_path), size: index_bytes, tail }), index_bytes)
                }
                None => (None, 0),
            };
            put_multipart(store, &data_key, built.data, 16 << 20, 8).await.with_context(|| format!("store {data_path}"))?;
            let file = DataFile { path: store.url_for(&data_path), size, rows: built.rows, min_ts_ns: built.min_ts_ns, max_ts_ns: built.max_ts_ns, sorted: false, day: None, stats, index, index_blob: None };
            // The first file answers for what was read.
            let first = files.is_empty();
            files.push(Merged {
                file,
                sources: if first { count } else { 0 },
                from_memory: if first { from_memory } else { 0 },
                index_bytes,
                terms: 0,
                fetch_ns: 0,
                splice_ns: built.build_ns.saturating_sub(built.index_ns),
                again_rows: built.rows,
                index_ns: built.index_ns,
                index_wait_ns: 0,
                index_pour_ns: 0,
                store_ns: storing.elapsed().as_nanos() as u64,
            });
        }
        anyhow::Ok(files)
    };
    let folded = async {
        let ((), mut files) = tokio::try_join!(fetching, storing)?;
        let (put_by, fetch_ns) = working.await.context("the fold stopped")??;
        ensure!(put_by == rows, "the fold read {put_by} rows of its sources and the table says {rows}");
        if let Some(first) = files.first_mut() {
            first.fetch_ns = fetch_ns;
        }
        let written: u64 = files.iter().map(|file| file.file.rows).sum();
        ensure!(written == rows, "the fold wrote {written} rows and its sources hold {rows}");
        Ok(files)
    }
    .await;
    if folded.is_err() {
        // Its thread may be at a file yet, or wait for rows.
        work.let_go();
        // It is tried again, and may fail again as late: what no table names
        // of each try would wait a day for upkeep's look. No table can: the
        // names are this try's own, and whoever commits them is given them by
        // a fold that has not failed. From there on nothing takes them out of
        // the store but that look, whatever becomes of the commit. Asked once:
        // the fold has its place and its room until this is done.
        let _ = crate::upkeep::delete_waiting(store, &mut Default::default(), stored.into_inner().expect("nothing panics that holds it"), &[]).await;
    }
    folded
}

#[cfg(test)]
mod tests {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::batch::{lane, Lane, LogBatchBuilder};
    use crate::iceberg::{LiveFile, Table, TableOptions};
    use crate::stops::ENDS_WITHIN;
    use crate::merge::Policy;
    use crate::merger::{MergeConfig, Merger};
    use crate::parquet_out::{encode, writer_properties, RowOrder};
    use crate::sink::SinkSpec;

    const DAY0: i64 = 20_000;

    /// The day of row `i`: of each 101 rows, 60 are of one day, 40 of the
    /// next and one of the third after it.
    fn day_of(i: usize) -> i64 {
        DAY0 + match i % 101 {
            0..=59 => 0,
            60..=99 => 1,
            _ => 3,
        }
    }

    fn batch(first: usize, rows: usize) -> RecordBatch {
        numbered_batch(first, rows, false)
    }

    /// The same rows, every fourth with its number among its own
    /// attributes, as a whole number, when `numbered`.
    fn numbered_batch(first: usize, rows: usize, numbered: bool) -> RecordBatch {
        let mut b = LogBatchBuilder::new();
        for i in first..first + rows {
            if numbered && i % 4 == 0 {
                b.log_typed.ints.push(b"row", i as i64);
            }
            b.log_typed.end_row();
            b.push_timestamp(day_of(i) * DAY_NS + (i as i64 * 1_000_000_007).rem_euclid(DAY_NS));
            b.observed_ns.push(0);
            b.trace_id.push(&[(i % 250) as u8 + 1; 16]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(if i % 9 == 0 { b"ERROR" } else { b"INFO" });
            b.sev_num.push(if i % 9 == 0 { 17 } else { 9 });
            b.service.push(format!("svc-{}", i % 3).as_bytes());
            b.body.push(format!("request {i:06} from host-{:03} took {}ms: Status_{} worker{}", i % 97, i * 7 % 1000, i % 5, i % 13).as_bytes());
            b.res_schema_url.push(b"");
            b.res_attrs.keys().push(b"host.name");
            b.res_attrs.values().push(format!("host-{}", i % 4).as_bytes());
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(b"");
            b.scope_version.push(b"");
            b.scope_attrs.end_row();
            if i % 5 == 0 {
                b.log_attrs.keys().push(b"attempt");
                b.log_attrs.values().push(format!("{}", i % 7).as_bytes());
            }
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        b.finish().0
    }

    fn how() -> Fold {
        let index: IndexSet = format!("{},resource-attributes", crate::engine::DEFAULT_INDEX).parse().unwrap();
        Fold { index, parquet: ParquetOptions { order: RowOrder::ServiceSeverityBody, ..ParquetOptions::default() }, day_rows: 0, room: Arc::new(Room::of(ROOM)) }
    }

    fn a_store() -> (std::path::PathBuf, Store) {
        let dir = std::env::temp_dir().join(format!("siglake-fold-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        (dir, store)
    }

    /// A file and its index as a worker writes them, with what the index's
    /// build left for the footer.
    fn written(batch: &RecordBatch, how: &Fold) -> (Bytes, Option<Bytes>, Vec<(String, String)>) {
        written_of(batch, how, Shape::Otel)
    }

    /// [`written`], of a table of `shape`.
    fn written_of(batch: &RecordBatch, how: &Fold, shape: Shape) -> (Bytes, Option<Bytes>, Vec<(String, String)>) {
        let batch = in_order(batch, shape, how.parquet.order).unwrap();
        let built = index::build(&batch, shape, &how.index, how.parquet.row_group_rows, &mut index::Scratch::default()).unwrap();
        let properties = writer_properties(&how.parquet, shape).unwrap();
        let file = encode(&batch, &properties, 0, built.footer.clone()).unwrap();
        (file.bytes, built.sidecar, built.footer)
    }

    fn read(data: &Bytes) -> RecordBatch {
        let reader = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap().with_batch_size(1 << 20).build().unwrap();
        let batches: Vec<RecordBatch> = reader.collect::<Result<_, _>>().unwrap();
        concat_batches(&batches[0].schema(), &batches).unwrap()
    }

    fn bodies(batch: &RecordBatch) -> Vec<String> {
        let mut bodies: Vec<String> = batch.column_by_name(col::BODY).unwrap().as_string::<i32>().iter().map(|body| body.unwrap().to_string()).collect();
        bodies.sort();
        bodies
    }

    /// The rows of `batch` that are of `day`, in their order.
    fn of_day(batch: &RecordBatch, day: i64) -> RecordBatch {
        let ts = batch.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<Int64Type>().values();
        let rows: Vec<u32> = ts.iter().enumerate().filter(|(_, t)| t.div_euclid(DAY_NS) == day).map(|(row, _)| row as u32).collect();
        take_record_batch(batch, &UInt32Array::from(rows)).unwrap()
    }

    /// What a fold builds its files from is what a worker built them from:
    /// rows read back from a file give the index, and the file, they were
    /// written as.
    #[test]
    fn rows_read_back_from_a_file_give_the_index_it_was_written_with() {
        let how = how();
        let (data, sidecar, footer) = written(&batch(0, 5050), &how);
        let back = read(&data);
        assert_eq!(back.num_rows(), 5050);
        let again = index::build(&back, Shape::Otel, &how.index, how.parquet.row_group_rows, &mut index::Scratch::default()).unwrap();
        assert!(sidecar.is_some() || !footer.is_empty());
        assert_eq!(again.sidecar, sidecar);
        assert_eq!(again.footer, footer);
        let properties = writer_properties(&how.parquet, Shape::Otel).unwrap();
        let file = encode(&back, &properties, 0, again.footer).unwrap();
        assert_eq!(file.metadata.file_metadata().schema(), footer_of(&data, "the file").unwrap().file_metadata().schema());
        assert_eq!(read(&file.bytes), back);
    }

    /// The rows of `batch` as a file of late rows a worker wrote, stored
    /// in the table's directory under `name`: the file as a table lists
    /// it, its rows as they lie in it, and its bytes with its index's.
    async fn stored_file(store: &Store, how: &Fold, name: &str, batch: &RecordBatch) -> (DataFile, RecordBatch, (Bytes, Option<Bytes>)) {
        stored_file_of(store, how, Shape::Otel, name, batch).await
    }

    /// [`stored_file`], of a table of `shape`.
    async fn stored_file_of(store: &Store, how: &Fold, shape: Shape, name: &str, batch: &RecordBatch) -> (DataFile, RecordBatch, (Bytes, Option<Bytes>)) {
        let (data, sidecar, _) = written_of(batch, how, shape);
        let (data_path, index_path) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
        store.store.put(&store.key(&data_path), data.clone().into()).await.unwrap();
        let index = match &sidecar {
            Some(sidecar) => {
                store.store.put(&store.key(&index_path), sidecar.clone().into()).await.unwrap();
                Some(IndexFile { path: store.url_for(&index_path), size: sidecar.len() as u64, tail: index::index_tail(sidecar) })
            }
            None => None,
        };
        let back = read(&data);
        let ts = back.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<Int64Type>().values().to_vec();
        let (min_ts_ns, max_ts_ns) = (*ts.iter().min().unwrap(), *ts.iter().max().unwrap());
        let file = DataFile { path: store.url_for(&data_path), size: data.len() as u64, rows: back.num_rows() as u64, min_ts_ns, max_ts_ns, sorted: false, day: None, stats: None, index, index_blob: None };
        (file, back, (data, sidecar))
    }

    /// What a file has once for many rows is read as each row's own, and so
    /// as few rows of it at a time as can be held.
    #[test]
    fn rows_that_say_long_things_once_are_read_a_few_at_a_time() {
        const LONG: usize = 200_000;
        let data = written_of(&crate::room::tests::said_by_resources(Shape::Otel, b"a", LONG, 1_000), &how(), Shape::Otel).0;
        assert!(data.len() < LONG, "{} bytes", data.len());
        let reader = ArrowReaderMetadata::try_new(Arc::new(footer_of(&data, "a source").unwrap()), ArrowReaderOptions::new()).unwrap();
        let (to, from) = mpsc::channel::<Read>(1);
        assert!(to.try_send(Read { reader, group: 0, window: Window::whole(data), path: Arc::from("a source"), ahead: None }).is_ok());
        drop(to);
        let mut days = Vec::new();
        put_by(from, Shape::Otel, None, Sizes::default(), &mut |day, spill| {
            days.push((day, spill));
            Ok(())
        })
        .unwrap();
        let rows: Vec<usize> = days.into_iter().flat_map(|(_, spill)| spill.read().unwrap()).map(|batch| batch.unwrap().num_rows()).collect();
        assert_eq!((rows.iter().sum::<usize>(), rows.iter().max()), (1_000, Some(&335)));
    }

    /// And it is once in the files a fold makes of such: past what a
    /// dictionary may mostly be as well, and in as many row groups as that
    /// takes, which are those of the index.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_the_sources_say_once_a_fold_says_once() {
        use crate::room::tests::{attribute, message, saying, text};
        let (dir, store) = a_store();
        // An index that has something of each row group by itself.
        let mut how = how();
        how.index.trigram = Some(index::Flavor::Fast);
        // The rows of each of so many resources or scopes, with a text of
        // their own.
        let rows_of = |whose: &[u8], long: usize, rows: usize, by_scope: bool| {
            let mut held = crate::otlp::Rows::new(Shape::Otel);
            held.note_sources();
            for letter in whose {
                let says = text(&[*letter].repeat(long));
                let (resource, scope) = match by_scope {
                    true => (Vec::new(), message(&[(1, &says)])),
                    false => (message(&[(1, &message(&[(1, &attribute(b"k", &says))]))]), Vec::new()),
                };
                held.decode(&saying(Shape::Otel, &[&[], &resource, &scope, &[]], rows, &message(&[(5, &text(&[*letter].repeat(5)))])));
            }
            held.finish().0
        };
        // 8 MB as they are read, of 80 kB; 16 of 160; and 18 of 16.
        let cases: [(usize, [&[u8]; 2], usize, usize, &[i64]); 3] =
            [(100_000, [b"ab", b"cd"], 20_000, 100, &[400]), (100_000, [b"abcd", b"efgh"], 20_000, 100, &[800]), (10_000, [b"abcd", b"efgh"], 2_000, 1_100, &[4_400, 4_400])];
        for (case, ((limit, letters, long, each, groups), by_scope)) in cases.into_iter().flat_map(|case| [(case, false), (case, true)]).enumerate() {
            how.parquet.dictionary_page_bytes = limit;
            how.parquet.order = RowOrder::Arrival;
            let mut sources = Vec::new();
            for (n, letters) in letters.into_iter().enumerate() {
                let (file, ..) = stored_file(&store, &how, &format!("late-ab{case}2-{n:02}-000000"), &rows_of(letters, long, each, by_scope)).await;
                let file = LiveFile { path: file.path, rows: file.rows, size: file.size, min_ts_ns: file.min_ts_ns, max_ts_ns: file.max_ts_ns, sorted: false, day: None, index: file.index };
                sources.push(MergeSource { file, kept: None });
            }
            let files = fold_files(&store, sources, Shape::Otel, true, &how, &Metrics::default()).await.unwrap();
            let data = stored(&store, &files[0].file.path).await;
            let footer = footer_of(&data, "the fold's").unwrap();
            assert_eq!((files.len(), footer.row_groups().iter().map(|group| group.num_rows()).collect::<Vec<_>>()), (1, groups.to_vec()));
            let unpacked: i64 = footer.row_groups().iter().map(|group| group.total_byte_size()).sum();
            assert!(unpacked < 400_000, "{unpacked} bytes");
            let ends: Vec<usize> = groups.iter().scan(0, |end, rows| { *end += *rows as usize; Some(*end) }).collect();
            let (built, _) = index::build_within(&read(&data), Shape::Otel, &how.index, &ends, 0, &mut index::Scratch::default()).unwrap();
            assert!(built.footer.iter().any(|(key, _)| key == index::TRIGRAM_ROWGROUP_BLOOMS_KEY));
            assert!(built.footer.iter().all(|(key, value)| footer.file_metadata().key_value_metadata().unwrap().iter().any(|said| said.key == *key && said.value.as_ref() == Some(value))));
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A file of late rows that says once for all of them what is long: so
    /// many rows of each of the days, under a resource of so many bytes that
    /// no compression makes less of.
    async fn long_late(store: &Store, how: &Fold, n: usize, days: &[i64], rows: usize, long: usize) -> DataFile {
        use crate::room::tests::{attribute, message, saying, text};
        let resource = message(&[(1, &message(&[(1, &attribute(b"k", &text(crate::batch::noise(n, long).as_bytes())))]))]);
        let mut held = crate::otlp::Rows::new(Shape::Otel);
        for day in days {
            let time = [&[9u8][..], &((day * DAY_NS + 5) as u64).to_le_bytes()].concat();
            held.decode(&saying(Shape::Otel, &[&[], &resource, &[], &[]], rows, &time));
        }
        stored_file(store, how, &format!("late-ab12-{n:02}-000000"), &held.finish().0).await.0
    }

    /// The files of late rows of a table, each with its lane and its rows.
    async fn late_files(table: &mut Table) -> Vec<(Lane, u64)> {
        let mut files: Vec<(Lane, u64)> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|file| (lane(&file.path, file.min_ts_ns, file.max_ts_ns), file.rows)).collect::<Vec<_>>()).collect();
        files.sort();
        files
    }

    /// A fold puts by no more than there is room for, on a disk or in memory:
    /// where that is taken it writes what it has of a day, and goes on. Every
    /// row is in its files once, in its day's. What is more in full than a
    /// fold writes again it does not begin, nor one row that is more than all
    /// the room.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fold_puts_by_no_more_than_there_is_room_for() {
        let (dir, store) = a_store();
        // 200 rows of 100,000 bytes each, which a megabyte or two hold.
        let file = long_late(&store, &how(), 0, &[DAY0, DAY0 + 1], 100, 100_000).await;
        let source = MergeSource { file: LiveFile { path: file.path, rows: file.rows, size: file.size, min_ts_ns: file.min_ts_ns, max_ts_ns: file.max_ts_ns, sorted: false, day: None, index: file.index }, kept: None };
        assert!(source.file.size < 200_000);
        let first = source.file.path.clone();
        let in_full = in_full(&footers_of(&store, std::slice::from_ref(&source)).await.unwrap()[0]);
        assert!((20_000_000..21_000_000).contains(&in_full), "{in_full}");
        let fold = async |room: Room| {
            let how = Fold { room: Arc::new(room), ..how() };
            let folded = fold_files(&store, vec![MergeSource { file: source.file.clone(), kept: None }], Shape::Otel, true, &how, &Metrics::default()).await;
            assert_eq!(how.room.left.available_permits() as u64, how.room.most >> 20);
            folded.map(|files| files.iter().map(|file| (lane(&file.file.path, file.file.min_ts_ns, file.file.max_ts_ns), file.file.rows)).collect::<Vec<_>>())
        };
        for (mib, least) in [(1, 10), (4, 5), (30, 2), (64, 2)] {
            let files = fold(Room::of(mib << 20)).await.unwrap();
            assert!(files.len() >= least && (files.len() == 2) == (mib >= 30), "{mib} MiB: {files:?}");
            for day in [DAY0, DAY0 + 1] {
                assert_eq!(files.iter().filter(|(lane, _)| *lane == Lane::Day(day)).map(|(_, rows)| rows).sum::<u64>(), 100);
            }
        }
        // What is free of the disk is as little room, and it is no refusal.
        let little = Room::of(64 << 20);
        little.free.store(100 << 20, Relaxed);
        assert_eq!(fold(little).await.unwrap().iter().map(|(_, rows)| rows).sum::<u64>(), 200);
        for (full, one, room) in [(in_full, false, 64), (in_full - 1, true, 64)] {
            let folded = fold(Room { full, ..Room::of(room << 20) }).await;
            let long = folded.as_ref().err().map(|err| err.downcast_ref::<TooLong>().unwrap());
            assert_eq!(long.map(|long| (long.most, long.one, long.in_full.as_slice())), one.then_some((full, false, [(source.file.path.clone(), in_full)].as_slice())));
        }
        let long = long_late(&store, &how(), 1, &[DAY0], 1, 3_000_000).await;
        let source = MergeSource { file: LiveFile { path: long.path, rows: long.rows, size: long.size, min_ts_ns: long.min_ts_ns, max_ts_ns: long.max_ts_ns, sorted: false, day: None, index: long.index }, kept: None };
        for (mib, one) in [(1, true), (5, false)] {
            let how = Fold { room: Arc::new(Room::of(mib << 20)), ..how() };
            let folded = fold_files(&store, vec![source.clone()], Shape::Otel, true, &how, &Metrics::default()).await;
            assert_eq!(folded.err().map(|err| err.downcast_ref::<TooLong>().unwrap().one), one.then_some(true));
        }
        // Where there is no disk it is held in memory, and to the same.
        for put_by in [4 << 20, 30 << 20] {
            let (to, from) = mpsc::channel(1);
            let bytes = stored(&store, &first).await;
            let reader = ArrowReaderMetadata::load(&bytes, ArrowReaderOptions::new()).unwrap();
            to.send(Read { reader, group: 0, window: Window::at(0, bytes), path: "a source".into(), ahead: None }).await.unwrap();
            drop(to);
            let built = tokio::task::spawn_blocking(move || {
                let mut built = Vec::new();
                super::put_by(from, Shape::Otel, None, Sizes { put_by, read_bytes: 1 << 20, ..Sizes::default() }, &mut |day, spill| {
                    assert!(spill.taken().bytes <= put_by);
                    built.push((day.unwrap(), spill.rows));
                    Ok(())
                })
                .map(|()| built)
            });
            let built = built.await.unwrap().unwrap();
            assert_eq!((built.len() == 2, built.iter().map(|(_, rows)| rows).sum::<usize>()), (put_by == 30 << 20, 200));
        }
        // Where nothing was said it is a part of the memory where it is held
        // there; and of a disk a quarter, up to 32 GiB and half of the memory,
        // but no less than 8, or half of a disk that is under 16. A fold's
        // rows are no more in full for it.
        let unsaid = |disk: Option<u64>, in_memory: bool, memory: u64| Room::unsaid(disk.map(|gib| gib << 30), in_memory, memory << 30);
        assert_eq!([unsaid(Some(1024), true, 3), unsaid(None, true, 1024), unsaid(None, false, 3)].map(|room| room.most), [384 << 20, 8 << 30, 8 << 30]);
        assert_eq!([1, 15, 16, 32, 50, 100, 128, 900].map(|gib| unsaid(Some(gib), false, 64)).map(|room| (room.most >> 20, room.full >> 30)), [512, 7680, 8192, 8192, 12_800, 25_600, 32_768, 32_768].map(|mib| (mib, 64)));
        assert_eq!([3, 8, 16, 24, 48].map(|memory| unsaid(Some(900), false, memory).most >> 30), [8, 8, 8, 12, 24]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Folds whose parts are in the room together are made together, and one
    /// whose part is not free waits for it: that is counted while it does, and
    /// said in the log once it has been long, once for all that wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fold_that_waits_for_its_part_of_the_room_is_counted_and_said() {
        let (room, metrics) = (Room::of(10 << 20), Metrics::default());
        let figures = || (metrics.folds_waiting_for_room.load(Relaxed), metrics.fold_rows_waiting_for_room.load(Relaxed));
        let said = || room.waiting().1;
        // Two that have their parts there wait for nothing.
        let first = part_of(&room, 4 << 20, 100, &metrics).await.unwrap();
        let second = part_of(&room, 4 << 20, 100, &metrics).await.unwrap();
        assert_eq!((figures(), said()), ((0, 0), false));
        let (mut third, mut fourth) = (Box::pin(part_of(&room, 4 << 20, 300, &metrics)), Box::pin(part_of(&room, 4 << 20, 500, &metrics)));
        assert!(tokio::time::timeout(SAID_AFTER / 4, third.as_mut()).await.is_err());
        assert_eq!((figures(), said()), ((1, 300), false));
        assert!(tokio::time::timeout(SAID_AFTER * 2, async { tokio::join!(third.as_mut(), fourth.as_mut()) }).await.is_err());
        assert_eq!((figures(), said()), ((2, 800), true));
        drop(first);
        let third = tokio::time::timeout(Duration::from_secs(30), third).await.expect("its part is free").unwrap();
        assert_eq!((figures(), said()), ((1, 500), true));
        // One that is given up waits no longer.
        drop(fourth);
        assert_eq!((figures(), said()), ((0, 0), false));
        drop((second, third));
        assert_eq!(room.left.available_permits(), 10);
    }

    /// Folds together are given no more than the scratch disk has free, on
    /// whatever disk that is, though the room for them, which follows the size
    /// of the disk, has space for more: another waits until there is as much
    /// free beside what those before it were given. One alone does with what
    /// there is. And what is given on a disk that no log is on is counted
    /// there, for whoever asks next what it has.
    #[tokio::test]
    async fn folds_are_given_no_more_than_the_scratch_disk_has_free() {
        const GIB: u64 = 1 << 30;
        let dir = std::env::temp_dir().join(format!("siglake-fold-free-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        assert!(crate::merge::beside_log(&dir).is_none());
        let room = Room::unsaid(Some(128 * GIB), false, 64 * GIB);
        room.free.store(8 * GIB, Relaxed);
        let wanted = 9 * GIB / 2;
        let first = (room.take(wanted).await.unwrap(), put_by_in(&room, wanted, Some(&dir)).unwrap());
        assert_eq!((room.most, first.1 .0), (32 * GIB, wanted));
        let (mut second, mut third) = (Box::pin(room.take(wanted)), Box::pin(room.take(GIB)));
        assert!(tokio::time::timeout(Duration::from_millis(200), async { tokio::join!(second.as_mut(), third.as_mut()) }).await.is_err());
        // Taken all the same it is given what is left, and no more.
        let least = put_by_in(&room, wanted, Some(&dir)).unwrap();
        assert_eq!(least.0, (8 * GIB - wanted) / 4 * 3);
        drop((first, least));
        // They have their turns as they came, and the third is small enough
        // to have its part beside the second.
        let part = tokio::time::timeout(Duration::from_secs(30), second).await.expect("the disk has room").unwrap();
        let (bytes, given) = put_by_in(&room, wanted, Some(&dir)).unwrap();
        let beside = tokio::time::timeout(Duration::from_secs(30), third).await.expect("the disk has room for both").unwrap();
        assert_eq!((bytes, put_by_in(&room, GIB, Some(&dir)).unwrap().0), (wanted, GIB));
        drop((part, given, beside));
        // One alone, on a disk with less than it wants.
        room.free.store(GIB, Relaxed);
        let _part = tokio::time::timeout(Duration::from_secs(30), room.take(wanted)).await.expect("nothing is to be waited for").unwrap();
        assert_eq!(put_by_in(&room, wanted, Some(&dir)).unwrap().0, 3 * GIB / 4);
        // Other tests write and fold meanwhile, and what is free changes.
        let took = |bytes: u64| {
            let before = crate::merge::room_to_put_by(&dir).unwrap();
            let _given = crate::merge::PutBy::given(&dir, bytes);
            before.saturating_sub(crate::merge::room_to_put_by(&dir).unwrap())
        };
        assert!((0..100).any(|_| took(GIB).abs_diff(GIB) < GIB / 8), "what was given is free to the next");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A table that takes no rows is not planned after a commit: a table at
    /// rest, or one whose senders are told to send again until fewer rows wait
    /// in it. Where its merges did not begin for want of the memory another
    /// table's fold had, they begin once that is free, whether the table is
    /// looked at once it is quiet or not, and whoever keeps it. A merge
    /// that failed is tried again there once its wait is over. And one that
    /// has begun and waits for its place, or as a fold for its part of the
    /// scratch disk, goes on as soon as it has it, and the rest behind it.
    #[test]
    fn a_table_that_takes_no_rows_has_its_merges_begin_once_other_tables_leave_them_room() {
        const HERE: i64 = 20_000 * DAY_NS;
        crate::metrics::MEMORY_HERE.set(8 << 30);
        let at_rest = Some(Duration::from_millis(100));
        for (quiet, looks, others, lacks) in [
            (None, None, false, "memory"),
            (at_rest, None, false, "memory"),
            (at_rest, Some(1), true, "memory"),
            (at_rest, Some(60), false, "memory"),
            (None, None, false, "a file"),
            (None, None, false, "a place"),
            (None, None, false, "room on the disk"),
        ] {
            let (fails, folds, memory) = (lacks == "a file", lacks == "room on the disk", matches!(lacks, "memory" | "a file"));
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let ((dir, store), (their_dir, theirs), how) = (a_store(), a_store(), how());
            let options = || TableOptions { index: Some(how.index), ..TableOptions::default() };
            let policy = Policy { target_rows: 100, old_target_rows: 1000, old_after_ns: DAY_NS, fold_late: true, ..Policy::default() };
            let cfg = |quiet| MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet, runtime: runtime.handle().clone(), fold: Some(how.clone()) };
            // Files of the first day, of late rows of three days where they
            // are named so, and one a hundred days on.
            let of = async |store: &Store, name: &str, files: usize| {
                let mut table = Table::open_or_create(store.clone(), options()).await.unwrap();
                for n in 0..=files {
                    let file = stored_file(store, &how, &format!("{}ab12-{n:02}-000000", if n < files { name } else { "" }), &batch(n * 450, 450)).await.0;
                    let (from, to) = match (n < files, name.is_empty()) {
                        (true, true) => (HERE + n as i64 * 1_000_000_000, HERE + n as i64 * 1_000_000_000 + 999),
                        (true, false) => (HERE, HERE + 2 * DAY_NS),
                        (false, _) => (HERE + 100 * DAY_NS, HERE + 100 * DAY_NS + 999),
                    };
                    table.append(&[DataFile { min_ts_ns: from, max_ts_ns: to, ..file }], None).await.unwrap();
                }
                table
            };
            let places = crate::merger::Places::new(1, 1);
            // The other table's fold is under way, and has all the memory
            // there is for such work, or only the place.
            let (mut other, place) = runtime.block_on(async {
                let mut table = of(&store, if folds { "late-" } else { "" }, 6).await;
                assert_eq!(others, others && table.keep_as("another server", Duration::from_secs(3600)).await.unwrap());
                let mut table = of(&theirs, "late-", 1).await;
                let place = if folds { None } else { Some(places.old_taken().await) };
                let mut other = Merger::new(cfg(None), theirs.clone(), Shape::Otel, false, Arc::default(), None);
                other.share(&places);
                if memory {
                    other.plan(&mut table).await;
                }
                assert_ne!(other.idle(), memory);
                (other, place)
            });
            // And another's folds have all that may be put by.
            let room = folds.then(|| runtime.block_on(how.room.take(u64::MAX)).unwrap());
            // A file that is not in the store for a while.
            let lost = store.key(&format!("data/{}ab12-01-000000.parquet", if folds { "late-" } else { "" }));
            let bytes = runtime.block_on(async {
                let bytes = store.store.get(&lost).await.unwrap().bytes().await.unwrap();
                if fails {
                    store.store.delete(&lost).await.unwrap();
                }
                bytes
            });
            let metrics = Arc::new(Metrics::default());
            let behind = Arc::new(crate::behind::Behind::said_after("the table".into(), crate::behind::By::Server(1), 500, crate::behind::Refusal { from: 500, after: Duration::ZERO }, Duration::from_secs(300), metrics.clone()));
            behind.look(0, 0, Instant::now());
            let commits = crate::commit::CommitConfig {
                interval: Duration::from_millis(20),
                catalog: true,
                sorted: true,
                shape: Shape::Otel,
                partition: crate::batch::Partition::None,
                column_stats: false,
                aggregates: false,
                positions: false,
                fields: false,
                minutes: false,
                attributes: Default::default(),
                index: Some(how.index),
                over_old: false,
                from_older: false,
                merge: Some(cfg(quiet)),
                upkeep: looks.map(|secs| crate::upkeep::UpkeepConfig { keep: Duration::from_secs(1920), interval: Duration::from_secs(secs), orphans_after: None, retention: None, anothers: false }),
                compactor: false,
                writer: None,
                log: None,
                sends: Default::default(),
                one_of_several: false,
                merge_places: Some(places.clone()),
                behind: Some(behind.clone()),
            };
            let (send, input) = flume::unbounded();
            let committer = crate::commit::spawn_committer(runtime.handle(), commits, Some(store.clone()), input, metrics.clone()).unwrap();
            runtime.block_on(async {
                let begun = Instant::now();
                while !behind.refuses() {
                    assert!(begun.elapsed() < Duration::from_secs(20), "the table is not planned as it is opened");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
                // A fold that waits for its part has its place, and its rows
                // are not among those that wait for one.
                let (waiting, begun) = if folds { (5 * 450, 1) } else { (6 * 450, u64::from(!memory)) };
                assert_eq!((behind.refuses(), metrics.old_rows_waiting.load(Relaxed), metrics.old_merges_in_flight.load(Relaxed)), (true, waiting, begun), "quiet {quiet:?}, looks {looks:?}, lacks {lacks}");
                assert_eq!(metrics.folds_waiting_for_room.load(Relaxed), u64::from(folds));
                other.leave();
                drop((other, place, room));
                let free = Instant::now();
                while fails && metrics.merge_failures.load(Relaxed) < 3 {
                    assert!(free.elapsed() < Duration::from_secs(20), "a merge that failed is not tried again: {} failures", metrics.merge_failures.load(Relaxed));
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                if fails {
                    assert!(behind.refuses());
                    store.store.put(&lost, bytes.into()).await.unwrap();
                }
                let made = || if folds { metrics.folds.load(Relaxed) / 6 } else { metrics.old_merges.load(Relaxed) / 2 };
                while behind.refuses() || made() == 0 || metrics.old_rows_waiting.load(Relaxed) > 0 {
                    assert!(free.elapsed() < Duration::from_secs(20), "quiet {quiet:?}, looks {looks:?}, lacks {lacks}: {} merges made and {} folds, {} rows wait, the senders told to send again {}", metrics.old_merges.load(Relaxed), metrics.folds.load(Relaxed), metrics.old_rows_waiting.load(Relaxed), behind.refuses());
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert_eq!((metrics.merge_failures.load(Relaxed) > 0, metrics.old_rows_waiting.load(Relaxed), metrics.old_rows_failed.load(Relaxed)), (fails, 0, 0));
            });
            drop(send);
            runtime.block_on(committer.join()).unwrap();
            for dir in [dir, their_dir] {
                std::fs::remove_dir_all(&dir).ok();
            }
        }
        crate::metrics::MEMORY_HERE.set(0);
    }

    /// The files of merges that did not go through here may have been merged by
    /// another server meanwhile, which took this one for gone, and have left
    /// the store since. The merges then fail for good, and what they were of
    /// waits for nothing: the table's senders are told to send again no more,
    /// and it is no longer said to be behind, with no commit of its own, and
    /// whether the table is in a catalog or not.
    #[test]
    fn a_table_whose_files_another_server_merged_meanwhile_is_owed_nothing_of_them() {
        use crate::behind::{Behind, By, Refusal};
        const HERE: i64 = 20_000 * DAY_NS;
        let second = Duration::from_secs(1);
        let mut stuck = Vec::new();
        let told = Refusal { from: 1000, after: Duration::ZERO };
        for (in_catalog, looks, refusal) in [(true, Some(second), told), (true, Some(second), Refusal::NEVER), (true, None, told), (false, Some(second), told), (false, None, told), (false, None, Refusal::NEVER)] {
            let case = format!("in a catalog {in_catalog}, looks {looks:?}, {refusal:?}");
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let ((dir, store), how) = (a_store(), how());
            let name = crate::catalog::TableName::parse(&format!("another_{}.logs", uuid::Uuid::now_v7().simple())).unwrap();
            let catalog = in_catalog.then(crate::catalog::Catalog::for_tests);
            let one = || match &catalog {
                Some(catalog) => store.clone().in_catalog(catalog.another(), name.clone()),
                None => store.clone(),
            };
            let policy = Policy { target_rows: 100, old_target_rows: 1000, old_after_ns: DAY_NS, ..Policy::default() };
            let cfg = |old_jobs| MergeConfig { policy, jobs: 1, old_jobs, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: runtime.handle().clone(), fold: None };
            let places = crate::merger::Places::new(1, 1);
            let (place, mut theirs) = runtime.block_on(async {
                let mut table = Table::open_or_create(one(), TableOptions { index: Some(how.index), ..TableOptions::default() }).await.unwrap();
                table.write_as(Some("a"));
                for n in 0..=6usize {
                    let file = stored_file(&store, &how, &format!("ab12-{n:02}-000000"), &batch(n * 450, 450)).await.0;
                    let from = if n < 6 { HERE + n as i64 * 1_000_000_000 } else { HERE + 100 * DAY_NS };
                    table.append(&[DataFile { min_ts_ns: from, max_ts_ns: from + 999, ..file }], None).await.unwrap();
                }
                // The other server keeps the table.
                assert!(table.keep_as("b", second * 3600).await.unwrap());
                (places.old_taken().await, table)
            });
            let metrics = Arc::new(Metrics::default());
            let behind = Arc::new(Behind::said_after("the table".into(), By::Server(1), 1000, refusal, Duration::ZERO, metrics.clone()));
            behind.look(0, 0, Instant::now());
            let commits = crate::commit::CommitConfig {
                interval: Duration::from_millis(20),
                catalog: true,
                sorted: true,
                shape: Shape::Otel,
                partition: crate::batch::Partition::None,
                column_stats: false,
                aggregates: false,
                positions: false,
                fields: false,
                minutes: false,
                attributes: Default::default(),
                index: Some(how.index),
                over_old: false,
                from_older: false,
                merge: Some(cfg(1)),
                upkeep: looks.map(|interval| crate::upkeep::UpkeepConfig { keep: Duration::from_secs(1920), interval, orphans_after: None, retention: None, anothers: false }),
                compactor: false,
                writer: Some("a".into()),
                log: None,
                sends: Default::default(),
                one_of_several: false,
                merge_places: Some(places.clone()),
                behind: Some(behind.clone()),
            };
            let (send, input) = flume::unbounded();
            let committer = crate::commit::spawn_committer(runtime.handle(), commits, Some(one()), input, metrics.clone()).unwrap();
            runtime.block_on(async {
                let begun = Instant::now();
                while metrics.tables_behind.load(Relaxed) == 0 {
                    assert!(begun.elapsed() < Duration::from_secs(20), "{case}: the table is not planned as it is opened");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert_eq!(behind.refuses(), refusal == told, "{case}");
                // The other server merges all there is of old files, and its
                // looks take what it merged out of the store.
                let mut other = Merger::new(cfg(4), one(), Shape::Otel, false, Arc::default(), None);
                loop {
                    other.plan(&mut theirs).await;
                    if other.idle() {
                        break;
                    }
                    other.drain_all(&mut theirs).await;
                }
                for n in 0..6 {
                    store.store.delete(&store.key(&format!("data/ab12-{n:02}-000000.parquet"))).await.unwrap();
                }
                drop(place);
                let free = Instant::now();
                let left = || (behind.refuses(), metrics.tables_behind.load(Relaxed), metrics.old_rows_waiting.load(Relaxed), metrics.old_rows_failed.load(Relaxed), metrics.merges_waiting_after_failure.load(Relaxed));
                while metrics.merge_failures.load(Relaxed) == 0 || left() != (false, 0, 0, 0, 0) {
                    if free.elapsed() > second * 20 {
                        stuck.push(format!("{case}: refuses, behind, rows waiting, of failed merges, merges to be tried again: {:?}, after {} failures", left(), metrics.merge_failures.load(Relaxed)));
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            });
            drop(send);
            runtime.block_on(committer.join()).unwrap();
            std::fs::remove_dir_all(&dir).ok();
        }
        assert!(stuck.is_empty(), "{stuck:#?}");
    }

    /// A table whose merges all fail has its senders told to send again once
    /// that has lasted for as long as the rows may stay as many, and no
    /// longer than until the first of them goes through, though more than may
    /// wait still do.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stall_that_is_over_has_the_senders_taken_again_before_fewer_rows_wait() {
        const HERE: i64 = 20_000 * DAY_NS;
        let ((dir, store), how, after) = (a_store(), how(), Duration::from_secs(1));
        let mut table = Table::open_or_create(store.clone(), TableOptions { index: Some(how.index), ..TableOptions::default() }).await.unwrap();
        for n in 0..10i64 {
            let file = stored_file(&store, &how, &format!("ab12-{n:02}-000000"), &batch(n as usize * 450, 450)).await.0;
            let from = if n < 9 { HERE + n * 1_000_000_000 } else { HERE + 100 * DAY_NS };
            table.append(&[DataFile { min_ts_ns: from, max_ts_ns: from + 999, ..file }], None).await.unwrap();
        }
        // One file of each of the three merges is not there.
        let mut lost = Vec::new();
        for n in [1, 4, 7] {
            let key = store.key(&format!("data/ab12-{n:02}-000000.parquet"));
            lost.push((key.clone(), store.store.get(&key).await.unwrap().bytes().await.unwrap()));
            store.store.delete(&key).await.unwrap();
        }
        let policy = Policy { target_rows: 100, old_target_rows: 1000, old_after_ns: DAY_NS, ..Policy::default() };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        let behind = crate::behind::Behind::new("the table".into(), crate::behind::By::Server(1), 0, crate::behind::Refusal { from: 1000, after }, metrics.clone());
        behind.look(0, 0, Instant::now());
        merger.watched(behind.clone());
        let owed = || metrics.old_rows_waiting.load(Relaxed) + metrics.old_rows_failed.load(Relaxed);
        // Until its senders are told so, and until they no longer are.
        let mut lifted = Instant::now();
        for (n, (key, bytes)) in lost.into_iter().enumerate() {
            let left = (3 - n as u64) * 1350;
            while !behind.refuses() {
                assert!(lifted.elapsed() < Duration::from_secs(20), "{left} rows are owed, and the senders are not told so");
                merger.plan(&mut table).await;
                assert!(!behind.refuses() || lifted.elapsed() >= after, "{left} rows are owed, for {:?}", lifted.elapsed());
                if let Ok(Ok(ended)) = tokio::time::timeout(Duration::from_millis(5), merger.done_rx.recv_async()).await {
                    merger.settle(&mut table, Some(ended)).await;
                }
            }
            assert_eq!((metrics.old_merges.load(Relaxed), metrics.merge_failures.load(Relaxed) > 0), (n as u64, true));
            store.store.put(&key, bytes.into()).await.unwrap();
            let there = Instant::now();
            while behind.refuses() {
                assert!(there.elapsed() < Duration::from_secs(20), "{left} rows are owed, and the merge does not go through");
                lifted = Instant::now();
                merger.plan(&mut table).await;
                if let Ok(Ok(ended)) = tokio::time::timeout(Duration::from_millis(5), merger.done_rx.recv_async()).await {
                    merger.settle(&mut table, Some(ended)).await;
                }
            }
            assert_eq!((metrics.old_merges.load(Relaxed), owed()), (n as u64 + 1, left - 1350));
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Three merges of old files and a fold go to the table in one change,
    /// and the answer to it is lost. Another writer commits a hundred times
    /// before the merger is told that much. Where the change was made each
    /// of the four is made, once, and where it never came to the catalog it
    /// is made again. Where the other writer has dropped it all, the newest
    /// version has nothing left of it, and the logs of those since still say
    /// that it was made: so the merger is told, and none of the rows is in
    /// the table again. Where upkeep has retired those as well that is not
    /// known, and the four are said to have failed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn merges_and_a_fold_put_in_together_are_settled_when_their_answer_is_lost_for_a_hundred_versions() {
        use crate::catalog::{Catalog, Fate, TableName};
        const HERE: i64 = 20_000 * DAY_NS;
        for (fate, dropped, retired) in [(Fate::Done, false, false), (Fate::NotDone, false, false), (Fate::Done, true, false), (Fate::Done, true, true)] {
            let case = format!("{fate:?}, dropped {dropped}, retired {retired}");
            let ((dir, store), how, catalog) = (a_store(), how(), Catalog::memory());
            let one = || store.clone().in_catalog(catalog.clone(), TableName { namespace: "tests".to_string(), table: "together".to_string() });
            let options = || TableOptions { index: Some(how.index), ..TableOptions::default() };
            let mut table = Table::open_or_create(one(), options()).await.unwrap();
            for n in 0..10i64 {
                let file = stored_file(&store, &how, &format!("ab12-{n:02}-000000"), &batch(n as usize * 450, 450)).await.0;
                let from = if n < 9 { HERE + n * 1_000_000_000 } else { HERE + 100 * DAY_NS };
                table.append(&[DataFile { min_ts_ns: from, max_ts_ns: from + 999, ..file }], None).await.unwrap();
            }
            for n in 0..2 {
                let file = stored_file(&store, &how, &format!("late-ab12-{n:02}-000000"), &batch(n * 1_010, 1_010)).await.0;
                table.append(&[file], None).await.unwrap();
            }
            let policy = Policy { target_rows: 100, old_target_rows: 1000, old_after_ns: DAY_NS, fold_late: true, ..Policy::default() };
            let cfg = MergeConfig { policy, jobs: 1, old_jobs: 4, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: Some(how.clone()) };
            let metrics = Arc::new(Metrics::default());
            let mut merger = Merger::new(cfg, one(), Shape::Otel, false, metrics.clone(), None);
            // As a compactor makes them, all that is due at once.
            merger.take(crate::merger::Scope::All, 1 << 40);
            merger.keeps(true);
            let begun = Instant::now();
            merger.plan(&mut table).await;
            while merger.done_rx.len() < 4 {
                assert!(begun.elapsed() < Duration::from_secs(60), "{case}: {} of the four have ended: {:?}", merger.done_rx.len(), merger.told);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let mut other = Table::open(one(), options()).await.unwrap().unwrap();
            let first = merger.done_rx.recv_async().await.unwrap();
            let tried = crate::stops::count("merges put in the table", &store.url);
            let answer = catalog.lose_an_answer(fate);
            let small = |n: i64| DataFile { path: store.url_for(&format!("data/cd34-{n:03}-000000.parquet")), size: 4096, rows: 1, min_ts_ns: HERE + 100 * DAY_NS, max_ts_ns: HERE + 100 * DAY_NS + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
            let meanwhile = async {
                answer.done().await;
                if dropped {
                    other.refresh().await.unwrap();
                    let groups = other.list_files().await.unwrap();
                    let all: Vec<_> = other.manifests().to_vec().into_iter().zip(groups).filter(|(_, files)| !files.is_empty()).map(|(manifest, files)| (manifest, files.as_ref().clone())).collect();
                    other.drop_files(&all).await.unwrap();
                }
                for n in 0..100 {
                    let file = small(n);
                    store.store.put(&store.key(&format!("data/cd34-{n:03}-000000.parquet")), vec![0u8; file.size as usize].into()).await.unwrap();
                    other.append(&[file], None).await.unwrap();
                }
                if retired {
                    retire(&mut other).await;
                }
                answer.over();
            };
            tokio::join!(merger.settle(&mut table, Some(first)), meanwhile);
            assert_eq!(tried.came(), 1, "{case}: how often they were put to the table");
            let made = [&metrics.old_merges, &metrics.folds, &metrics.merge_commits, &metrics.merge_failures].map(|count| count.load(Relaxed));
            let mut files: Vec<(String, u64)> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|file| (file.path.rsplit('/').next().unwrap().to_string(), file.rows)).collect::<Vec<_>>()).filter(|(name, _)| !name.starts_with("cd34-")).collect();
            files.sort();
            if retired {
                assert_eq!((made, files), ([0, 0, 0, 4], Vec::new()), "{case}: {:?}", merger.told);
                assert!(merger.told.len() == 4 && merger.told.iter().all(|said| said.contains("as far as can be told, and is not made again as it was") && said.contains("may be in the table or not")), "{case}: {:?}", merger.told);
            } else {
                assert_eq!((made, merger.told.len()), ([3, 1, 1, 0], 0), "{case}: {:?}", merger.told);
                if dropped {
                    assert_eq!(files, Vec::new(), "{case}");
                    std::fs::remove_dir_all(&dir).unwrap();
                    continue;
                }
                // Every row once, and of the files they came in those two
                // alone that were not due.
                assert_eq!(files.iter().map(|(_, rows)| rows).sum::<u64>(), 10 * 450 + 2 * 1_010, "{case}: {files:?}");
                let came_in: Vec<_> = files.iter().filter(|(name, _)| name.starts_with("ab12-") || name.starts_with("late-ab12-")).collect();
                assert_eq!(came_in, [&("ab12-09-000000.parquet".to_string(), 450), &("late-ab12-01-000000.parquet".to_string(), 1_010)], "{case}: {files:?}");
                retire(&mut other).await;
            }
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    /// The old snapshots leave the metadata, and every version but the
    /// newest the store, as upkeep does it with a keep of nought.
    async fn retire(table: &mut Table) {
        table.refresh().await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        table.expire(crate::metrics::unix_ms() as i64).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let keep = crate::upkeep::UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after: None, retention: None, anothers: false };
        let mut report = crate::upkeep::Report::default();
        crate::upkeep::run(table.store(), Shape::Otel, &keep, false, &mut report).await.unwrap();
        assert_eq!(report.versions_retired, table.version() - 1);
    }

    /// Late rows that are more in full than there is room for stay in the
    /// file they are in, and keep no others from their days.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn late_rows_too_long_to_put_by_stay_where_they_are_and_others_are_folded() {
        let (dir, store) = a_store();
        let how = Fold { room: Arc::new(Room { full: 20 << 20, ..Room::of(4 << 20) }), ..how() };
        let mut table = Table::open_or_create(store.clone(), TableOptions { index: Some(how.index), ..TableOptions::default() }).await.unwrap();
        for n in 0..3 {
            let file = match n {
                1 => long_late(&store, &how, n, &[DAY0, DAY0 + 1, DAY0 + 3], 100, 100_000).await,
                _ => stored_file(&store, &how, &format!("late-ab12-{n:02}-000000"), &batch(n * 1_010, 1_010)).await.0,
            };
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { target_rows: 500, old_after_ns: 3_600_000_000_000, old_target_rows: 1_000_000, fold_late: true, ..Policy::default() };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: Some(how.clone()) };
        // And so again of a server started again, that has them to try once.
        for (folds, before) in [(2, vec![(Lane::Mixed, 300), (Lane::Mixed, 1_010), (Lane::Mixed, 1_010)]), (0, Vec::new())] {
            if !before.is_empty() {
                assert_eq!(late_files(&mut table).await, before);
            }
            let metrics = Arc::new(crate::metrics::Metrics::default());
            let mut merger = Merger::new(cfg.clone(), store.clone(), Shape::Otel, false, metrics.clone(), None);
            for _ in 0..6 {
                merger.plan(&mut table).await;
                merger.drain_all(&mut table).await;
            }
            assert!(merger.idle());
            assert_eq!([&metrics.folds, &metrics.fold_rows, &metrics.folds_left, &metrics.fold_rows_left, &metrics.merge_failures].map(|count| count.load(Relaxed)), [folds, 1_010 * folds, 1, 300, 0]);
            assert_eq!(merger.told.len(), 1);
            assert!(merger.told[0].contains("300 late rows are not folded into their days (1 files") && merger.told[0].contains("--merge-fold-room-mib") && merger.told[0].contains("than 64 times what it is stored"), "{}", merger.told[0]);
            let files = late_files(&mut table).await;
            assert_eq!(files.iter().map(|(_, rows)| rows).sum::<u64>(), 2_320);
            assert_eq!(files.iter().filter(|(lane, _)| *lane == Lane::Mixed).collect::<Vec<_>>(), [&(Lane::Mixed, 300)]);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A fold that fails after it has stored files of some days has changed
    /// nothing of the table: it names its sources, each row once, and none
    /// of what was stored.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fold_that_fails_after_it_stored_files_leaves_the_table_as_it_was() {
        let (dir, store) = a_store();
        let how = Fold { room: Arc::new(Room::of(2 << 20)), ..how() };
        let mut table = Table::open_or_create(store.clone(), TableOptions { index: Some(how.index), ..TableOptions::default() }).await.unwrap();
        // Folded together, in the order of their days: of the second's rows
        // each is more than all the room.
        for (n, days, rows, long) in [(0, [DAY0, DAY0 + 1], 60, 100_000), (1, [DAY0 + 1, DAY0 + 2], 50, 3_000_000)] {
            table.append(&[long_late(&store, &how, n, &days, rows, long).await], None).await.unwrap();
        }
        let before = late_files(&mut table).await;
        assert_eq!(before, [(Lane::Mixed, 100), (Lane::Mixed, 120)]);
        // And it has taken from the store what it had put there.
        let left = || ["data", "index"].map(|under| std::fs::read_dir(dir.join(under)).unwrap().filter(|entry| entry.as_ref().unwrap().file_name().to_str().unwrap().starts_with("late-f-")).count());
        let policy = Policy { target_rows: 200, old_after_ns: 3_600_000_000_000, old_target_rows: 1_000_000, fold_late: true, ..Policy::default() };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: Some(how.clone()) };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        merger.plan(&mut table).await;
        merger.drain_all(&mut table).await;
        let stored = how.room.stored.load(Relaxed);
        assert!(stored > 2, "{stored}");
        assert_eq!(left(), [0, 0]);
        let mut again = Table::open(store.clone(), TableOptions { index: Some(how.index), ..TableOptions::default() }).await.unwrap().unwrap();
        assert_eq!((late_files(&mut again).await, metrics.folds.load(Relaxed)), (before, 0));
        // Each by itself then: the rows there is room for are folded.
        for _ in 0..4 {
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
        }
        let files = late_files(&mut table).await;
        assert_eq!([Lane::Day(DAY0), Lane::Day(DAY0 + 1), Lane::Mixed].map(|of| files.iter().filter(|(lane, _)| *lane == of).map(|(_, rows)| rows).sum::<u64>()), [60, 60, 100]);
        assert_eq!([&metrics.folds, &metrics.folds_left, &metrics.fold_rows_left, &metrics.merge_failures].map(|count| count.load(Relaxed)), [1, 1, 100, 0]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A fold that is let go of while its thread has rows put by builds no
    /// file of them, and the disk they are on is in the count of its room
    /// until the thread has ended: here as its table is closed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fold_let_go_of_builds_nothing_and_has_its_room_until_its_thread_has_ended() {
        a_fold_ends_with_a_thread_held(false).await;
    }

    /// So it is of one that the store does not give its last rows, which
    /// fails by itself.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fold_that_fails_builds_nothing_more_and_has_its_room_until_its_thread_has_ended() {
        a_fold_ends_with_a_thread_held(true).await;
    }

    /// A table with a fold that is due, of two files of late rows of two row
    /// groups each, its store and its merger, and how the fold is made.
    struct Due {
        dir: std::path::PathBuf,
        watched: Arc<crate::stops::Watched>,
        table: Table,
        merger: Merger,
        how: Fold,
        metrics: Arc<Metrics>,
        places: crate::merger::Places,
        /// The room of its folds, and how many had it before one began.
        room: usize,
        had: usize,
        sent: u64,
    }

    impl Due {
        async fn a_fold() -> Due {
            let (dir, store) = a_store();
            let (store, watched) = crate::stops::Watched::over(&store);
            let mut how = how();
            how.parquet.row_group_rows = 505;
            let mut table = Table::open_or_create(store.clone(), TableOptions { index: Some(how.index), ..TableOptions::default() }).await.unwrap();
            for n in 0..2 {
                let file = stored_file(&store, &how, &format!("late-ab12-{n:02}-000000"), &batch(n * 1_010, 1_010)).await.0;
                table.append(&[file], None).await.unwrap();
            }
            let policy = Policy { target_rows: 2_000, old_after_ns: 3_600_000_000_000, old_target_rows: 1_000_000, fold_late: true, ..Policy::default() };
            let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: Some(how.clone()) };
            let metrics = Arc::new(Metrics::default());
            let mut merger = Merger::new(cfg, store, Shape::Otel, false, metrics.clone(), None);
            let places = crate::merger::Places::new(1, 1);
            merger.share(&places);
            let (room, had, sent) = (how.room.left.available_permits(), Arc::strong_count(&how.room), watched.sent());
            Due { dir, watched, table, merger, how, metrics, places, room, had, sent }
        }

        /// The fold is begun.
        async fn begin(&mut self) {
            self.merger.plan(&mut self.table).await;
            assert_eq!((self.merger.folds_under_way(), self.metrics.old_merges_in_flight.load(Relaxed)), (1, 1));
        }

        /// What is counted of it: of the room, of the disk, and of the memory
        /// in both counts.
        fn counts(&self) -> [u64; 4] {
            [(self.room - self.how.room.left.available_permits()) as u64, self.how.room.given.load(Relaxed), self.places.old_need(), self.places.need()]
        }

        fn is_counted(&self) -> bool {
            self.counts().iter().all(|&count| count > 0)
        }

        /// How long it is until its thread has ended.
        async fn thread_ends(&self) -> Duration {
            let began = Instant::now();
            while Arc::strong_count(&self.how.room) > self.had {
                assert!(began.elapsed() < Duration::from_secs(60), "the fold's thread does not end");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            began.elapsed()
        }
    }

    async fn until(what: &str, is: impl Fn() -> bool) {
        let began = Instant::now();
        while !is() {
            assert!(began.elapsed() < Duration::from_secs(60), "{what}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// A fold that waits for rows the store does not give when it is let go
    /// of takes those it has put by for no whole, and builds nothing of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fold_let_go_of_while_it_waits_for_rows_builds_nothing_of_those_it_has() {
        let mut due = Due::a_fold().await;
        *due.watched.answers_of.lock().unwrap() = "late-ab12-01-".to_string();
        due.watched.answers.send_replace(false);
        let (groups, files) = (crate::stops::count("a row group of a fold", due.dir.to_str().unwrap()), crate::stops::count("a file of a fold", &due.how.room.name()));
        due.begin().await;
        until("the first file's rows are not put by", || groups.came() == 2 && due.watched.reading() == 1).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(due.is_counted(), "{:?}", due.counts());
        due.merger.close(&mut due.table).await;
        let took = due.thread_ends().await;
        assert!(due.merger.idle() && took < ENDS_WITHIN, "{took:?}");
        assert_eq!((due.counts(), files.came(), due.watched.sent() - due.sent, due.watched.reading()), ([0; 4], 0, 0, 0));
        std::fs::remove_dir_all(&due.dir).unwrap();
    }

    /// One that is let go of while its thread makes a file goes no further
    /// than the step it is at: with its rows in order it makes no index of
    /// them, and with their index no file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fold_let_go_of_at_a_file_goes_no_further_than_the_step_it_is_at() {
        for (at, next) in [("a file of a fold, in order", "a file of a fold, indexed"), ("a file of a fold, indexed", "a file of a fold, made")] {
            let mut due = Due::a_fold().await;
            let (held, next) = (crate::stops::hold(at, &due.how.room.name(), 1), crate::stops::count(next, &due.how.room.name()));
            due.begin().await;
            held.reached().await;
            due.merger.close(&mut due.table).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(due.merger.idle() && due.is_counted(), "{at}: {:?}", due.counts());
            held.let_go();
            let took = due.thread_ends().await;
            assert!(took < ENDS_WITHIN, "{at}: {took:?}");
            assert_eq!((due.counts(), next.came(), due.watched.sent() - due.sent), ([0; 4], 0, 0), "{at}");
            std::fs::remove_dir_all(&due.dir).unwrap();
        }
    }

    /// A fold a commit of which another writer has taken out of the table is
    /// ended at the next look at the table, and its part of the room and of
    /// the scratch disk is given back: what it would make could not be put in
    /// the table. It is no failure.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fold_a_commit_of_which_has_gone_is_ended_at_the_next_look() {
        let mut due = Due::a_fold().await;
        *due.watched.answers_of.lock().unwrap() = "late-ab12-01-".to_string();
        due.watched.answers.send_replace(false);
        let (groups, files) = (crate::stops::count("a row group of a fold", due.dir.to_str().unwrap()), crate::stops::count("a file of a fold", &due.how.room.name()));
        due.begin().await;
        until("the first file's rows are not put by", || groups.came() == 2 && due.watched.reading() == 1).await;
        assert!(due.is_counted(), "{:?}", due.counts());
        // Another writer drops the first commit, as one past its time.
        let mut other = Table::open(due.table.store().clone(), TableOptions::default()).await.unwrap().unwrap();
        let first = (other.manifests()[0].clone(), other.list_files().await.unwrap()[0].to_vec());
        other.drop_files(&[first]).await.unwrap();
        // A compactor's look: the newest version, and the merges that have ended.
        assert!(due.table.refresh().await.unwrap());
        let look = Instant::now();
        due.merger.settle(&mut due.table, None).await;
        while !due.merger.idle() && look.elapsed() < ENDS_WITHIN {
            tokio::time::sleep(Duration::from_millis(1)).await;
            due.merger.settle(&mut due.table, None).await;
        }
        let ended = (due.merger.idle(), due.counts());
        // One that goes on does so for as long as it takes.
        due.watched.answers.send_replace(true);
        due.merger.drain_all(&mut due.table).await;
        assert_eq!((ended, files.came(), due.metrics.merge_failures.load(Relaxed)), ((true, [0; 4]), 0, 0), "ended within {ENDS_WITHIN:?} of the look, with what still counted of the room, the disk and the memory; the files it made; and the folds that failed: {:?}", due.merger.told);
        assert!(due.metrics.merges_overtaken.load(Relaxed) == 1 && matches!(due.merger.told.as_slice(), [said] if said.starts_with("a fold of late rows is ended where it was: another writer has taken a commit of it out of the table")), "{:?}", due.merger.told);
        std::fs::remove_dir_all(&due.dir).unwrap();
    }

    /// It is under way until all that it held has been given back, and not
    /// only until its thread is about to: whoever is told that it has ended
    /// finds its part of the disk and of the room free.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fold_ended_for_a_lost_commit_is_under_way_until_its_room_is_given_back() {
        let mut due = Due::a_fold().await;
        *due.watched.answers_of.lock().unwrap() = "late-ab12-01-".to_string();
        due.watched.answers.send_replace(false);
        let groups = crate::stops::count("a row group of a fold", due.dir.to_str().unwrap());
        let held = crate::stops::hold("the disk of a fold, given back", &due.how.room.name(), 1);
        due.begin().await;
        until("the first file's rows are not put by", || groups.came() == 2 && due.watched.reading() == 1).await;
        let mut other = Table::open(due.table.store().clone(), TableOptions::default()).await.unwrap().unwrap();
        let first = (other.manifests()[0].clone(), other.list_files().await.unwrap()[0].to_vec());
        other.drop_files(&[first]).await.unwrap();
        assert!(due.table.refresh().await.unwrap());
        due.merger.settle(&mut due.table, None).await;
        held.reached().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        due.merger.settle(&mut due.table, None).await;
        assert!(!due.merger.idle() && due.counts()[..2].iter().all(|&count| count > 0), "{:?}", due.counts());
        held.let_go();
        let began = Instant::now();
        while !due.merger.idle() {
            assert!(began.elapsed() < ENDS_WITHIN, "it is under way for good");
            tokio::time::sleep(Duration::from_millis(1)).await;
            due.merger.settle(&mut due.table, None).await;
        }
        assert_eq!((due.counts(), due.metrics.merges_overtaken.load(Relaxed)), ([0; 4], 1));
        std::fs::remove_dir_all(&due.dir).unwrap();
    }

    /// Where the store does not take a file of a fold, the fold's thread makes
    /// no other: it is told before what the store may have of the first is
    /// deleted, however long that takes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fold_whose_file_is_not_taken_makes_no_other() {
        let mut due = Due::a_fold().await;
        due.watched.refuses_parts.store(true, Relaxed);
        due.watched.takes_parts.send_replace(false);
        due.watched.deletes.send_replace(false);
        let (held, indexed) = (crate::stops::hold("a file of a fold, in order", &due.how.room.name(), 2), crate::stops::count("a file of a fold, indexed", &due.how.room.name()));
        due.begin().await;
        held.reached().await;
        // The store says so of the first with the second begun.
        due.watched.takes_parts.send_replace(true);
        until("what was stored of the first file is not deleted", || due.watched.deleting() == 1).await;
        assert!(due.is_counted(), "{:?}", due.counts());
        // The fold is still there, and has its room, but for its thread.
        due.had = Arc::strong_count(&due.how.room) - 1;
        held.let_go();
        let took = due.thread_ends().await;
        assert!(took < ENDS_WITHIN, "{took:?}");
        assert_eq!((indexed.came(), due.metrics.merge_failures.load(Relaxed)), (1, 0));
        // The fold has its room until that is done.
        assert!(due.is_counted(), "{:?}", due.counts());
        due.watched.deletes.send_replace(true);
        due.merger.drain_all(&mut due.table).await;
        assert_eq!((due.counts(), due.metrics.merge_failures.load(Relaxed), due.metrics.folds.load(Relaxed)), ([0; 4], 1, 0));
        std::fs::remove_dir_all(&due.dir).unwrap();
    }

    async fn a_fold_ends_with_a_thread_held(fails: bool) {
        let mut due = Due::a_fold().await;
        // Its thread is held with the first file's last rows in hand, and
        // those before them on the disk.
        let (held, files) = (crate::stops::hold("a row group of a fold", due.dir.to_str().unwrap(), 2), crate::stops::count("a file of a fold", &due.how.room.name()));
        if fails {
            // The store refuses the second's, and not before that.
            *due.watched.refuses.lock().unwrap() = Some("late-ab12-01-".to_string());
            *due.watched.answers_of.lock().unwrap() = "late-ab12-01-".to_string();
            due.watched.answers.send_replace(false);
        }
        due.begin().await;
        held.reached().await;
        if fails {
            due.watched.answers.send_replace(true);
            due.merger.drain_all(&mut due.table).await;
        } else {
            // With the second's two on their way to it.
            until("the rows are not fetched", || due.how.room.most_ahead.load(Relaxed) >= 3).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(due.is_counted(), "{:?}", due.counts());
            let began = Instant::now();
            due.merger.close(&mut due.table).await;
            assert!(began.elapsed() < ENDS_WITHIN, "{:?}", began.elapsed());
        }
        assert_eq!((due.merger.idle(), due.metrics.merge_failures.load(Relaxed)), (true, u64::from(fails)));
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (counted, counts) = (due.is_counted(), due.counts());
        held.let_go();
        let took = due.thread_ends().await;
        assert!(counted && files.came() == 0, "with the thread held the room, the disk and the memory in both counts were {counts:?}, and {} files were built of the rows put by in the {took:?} after", files.came());
        assert_eq!((due.counts(), held.came(), due.watched.sent() - due.sent), ([0; 4], 2, 0));
        assert!(took < ENDS_WITHIN, "{took:?}");
        std::fs::remove_dir_all(&due.dir).unwrap();
    }

    /// Once its files are given to be put in the table a fold takes none of
    /// them out of the store: a commit that landed may be told to have
    /// failed, and what looks like a fold that came to nothing is then the
    /// only place its rows are.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fold_whose_commit_landed_and_was_told_to_have_failed_keeps_every_file() {
        let (dir, store) = a_store();
        let how = how();
        let options = || TableOptions { index: Some(how.index), ..TableOptions::default() };
        let mut table = Table::open_or_create(store.clone(), options()).await.unwrap();
        for n in 0..2 {
            let file = stored_file(&store, &how, &format!("late-ab12-{n:02}-000000"), &batch(n * 1_010, 1_010)).await.0;
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { target_rows: 2_000, old_after_ns: 3_600_000_000_000, old_target_rows: 1_000_000, fold_late: true, ..Policy::default() };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: Some(how.clone()) };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        merger.plan(&mut table).await;
        // The files are in the table by a commit this merger's table does not
        // know of, and its own is refused: their sources are no more there.
        let folded = merger.done_rx.recv_async().await.unwrap();
        let mut landed = Table::open(store.clone(), options()).await.unwrap().unwrap();
        let files: Vec<DataFile> = folded.2.as_ref().unwrap().iter().map(|merged| merged.file.clone()).collect();
        landed.replace(&folded.0.manifests, &files).await.unwrap();
        merger.settle(&mut table, Some(folded)).await;
        assert_eq!((metrics.folds.load(Relaxed), metrics.merge_failures.load(Relaxed), files.len()), (0, 1, 3));
        for _ in 0..2 {
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
        }
        let mut rows = 0;
        for file in Table::open(store.clone(), options()).await.unwrap().unwrap().list_files().await.unwrap().iter().flat_map(|files| files.iter()) {
            rows += read(&stored(&store, &file.path).await).num_rows();
        }
        assert_eq!((rows, files.iter().all(|file| std::path::Path::new(file.path.trim_start_matches("file://")).exists())), (2_020, true));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Beside the server's log, a fold takes three quarters at the most of
    /// what the log leaves there, not of what is free, and is given it until
    /// it ends.
    #[test]
    fn a_fold_beside_the_log_takes_of_what_the_log_leaves_and_is_given_it() {
        let _alone = crate::merge::BESIDE_TESTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = std::env::temp_dir().join(format!("siglake-fold-beside-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (_, free) = crate::wal::disk(&dir).unwrap();
        // The log may come to half of what is free, and has none of it.
        crate::merge::BESIDE_LOG_FOR.lock().unwrap().push((dir.clone(), crate::merge::Reserve { most: free / 2, ..crate::merge::Reserve::default() }, Arc::new(crate::metrics::Metrics::default())));
        let room = crate::merge::room_to_put_by(&dir).unwrap();
        let of = Room::of(ROOM);
        let (put_by, given) = put_by_in(&of, free, Some(&dir)).unwrap();
        assert!(put_by <= room / 4 * 3 + (64 << 20), "{put_by} put by, of {room} that the log leaves and {free} free");
        assert_eq!(given.as_ref().map(|given| given.put_by.bytes()), Some(put_by));
        drop(given);
        crate::merge::BESIDE_LOG_FOR.lock().unwrap().retain(|(beside, ..)| beside != &dir);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Two folds that look at the room beside the log at once take no more
    /// of it together than there is: the second looks once the first has
    /// been given its part.
    #[test]
    fn two_folds_take_no_more_of_the_room_beside_the_log_than_there_is() {
        let _alone = crate::merge::BESIDE_TESTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = std::env::temp_dir().join(format!("siglake-fold-two-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        crate::merge::BESIDE_LOG_FOR.lock().unwrap().push((dir.clone(), crate::merge::Reserve::default(), Arc::new(crate::metrics::Metrics::default())));
        crate::merge::PAUSE_AFTER_LOOK.lock().unwrap().push((dir.clone(), std::time::Duration::from_millis(300)));
        let room = crate::merge::room_to_put_by(&dir).unwrap();
        let wanted = room / 10 * 6;
        let rooms = Room::of(ROOM);
        let taken: Vec<u64> = std::thread::scope(|scope| {
            let takes: Vec<_> = (0..2)
                .map(|_| {
                    scope.spawn(|| match put_by_in(&rooms, wanted, Some(&dir)) {
                        Ok((put_by, given)) => {
                            // Held until both have taken theirs.
                            std::thread::sleep(std::time::Duration::from_millis(700));
                            drop(given);
                            put_by
                        }
                        Err(_) => 0,
                    })
                })
                .collect();
            takes.into_iter().map(|take| take.join().unwrap()).collect()
        });
        // What other tests write meanwhile may change what is free, by a little.
        assert!(taken.iter().sum::<u64>() <= room + (64 << 20), "{taken:?} taken of {room}");
        crate::merge::PAUSE_AFTER_LOOK.lock().unwrap().retain(|(paused, _)| paused != &dir);
        crate::merge::BESIDE_LOG_FOR.lock().unwrap().retain(|(beside, ..)| beside != &dir);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A scratch disk that is too full for a fold has it wait, and it is made
    /// once there is room. It is told of once however often it is looked at.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fold_waits_for_a_disk_that_is_too_full_and_is_told_of_once() {
        let (dir, store) = a_store();
        let how = how();
        let mut table = Table::open_or_create(store.clone(), TableOptions { index: Some(how.index), ..TableOptions::default() }).await.unwrap();
        for n in 0..2 {
            let file = stored_file(&store, &how, &format!("late-ab12-{n:02}-000000"), &batch(n * 1_010, 1_010)).await.0;
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { target_rows: 2_000, old_after_ns: 3_600_000_000_000, old_target_rows: 1_000_000, fold_late: true, ..Policy::default() };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: Some(how.clone()) };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        // A mebibyte is the least a fold asks for, and three quarters of this
        // are less.
        how.room.free.store(1_300_000, Relaxed);
        let mut begun = 0;
        for _ in 0..50 {
            merger.plan(&mut table).await;
            begun += usize::from(!merger.idle());
            merger.drain_all(&mut table).await;
        }
        assert!((1..10).contains(&begun), "{begun}");
        assert_eq!((metrics.folds.load(Relaxed), metrics.folds_left.load(Relaxed), late_files(&mut table).await.len()), (0, 0, 2));
        assert!(matches!(merger.told.as_slice(), [told] if told.contains("1 MiB that are free where they would be")), "{:?}", merger.told);
        how.room.free.store(3 << 20, Relaxed);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        for _ in 0..2 {
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
        }
        assert_eq!((metrics.fold_rows.load(Relaxed), merger.told.len()), (2_020, 1));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Two files as a worker writes them, each of rows of three days: the
    /// sources of a fold, the first with its bytes at hand.
    async fn sources(store: &Store, how: &Fold) -> (Vec<MergeSource>, Vec<RecordBatch>) {
        let (mut sources, mut rows) = (Vec::new(), Vec::new());
        for (n, first) in [0usize, 5050].into_iter().enumerate() {
            let (file, back, kept) = stored_file(store, how, &format!("late-ab12-{n:02}-000000"), &batch(first, 5050)).await;
            assert_eq!(lane(&file.path, file.min_ts_ns, file.max_ts_ns), Lane::Mixed);
            let file = LiveFile { path: file.path, rows: file.rows, size: file.size, min_ts_ns: file.min_ts_ns, max_ts_ns: file.max_ts_ns, sorted: false, day: None, index: file.index };
            sources.push(MergeSource { file, kept: (n == 0).then_some(kept) });
            rows.push(back);
        }
        (sources, rows)
    }

    /// The data files in the store, named by the table or not.
    async fn how_many(store: &Store) -> usize {
        use futures_util::TryStreamExt;
        let listed: Vec<_> = store.store.list(Some(&store.key("data"))).try_collect().await.unwrap();
        listed.len()
    }

    async fn stored(store: &Store, url: &str) -> Bytes {
        store.store.get(&key_of(store, url).unwrap()).await.unwrap().bytes().await.unwrap()
    }

    /// The sources of a fold need not have the same maps of typed values:
    /// each file made has the maps its rows have, and every row what it had.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn late_rows_of_files_with_other_maps_of_typed_values_are_folded() {
        let (dir, store) = a_store();
        let how = how();
        let mut sources = Vec::new();
        for (n, numbered) in [false, true, false].into_iter().enumerate() {
            let (file, back, _) = stored_file(&store, &how, &format!("late-cd34-{n:02}-000000"), &numbered_batch(n * 3030, 3030, numbered)).await;
            assert_eq!(back.column_by_name("log_attributes_int").is_some(), numbered);
            let file = LiveFile { path: file.path, rows: file.rows, size: file.size, min_ts_ns: file.min_ts_ns, max_ts_ns: file.max_ts_ns, sorted: false, day: None, index: file.index };
            sources.push(MergeSource { file, kept: None });
        }
        use arrow::array::Array;
        let files = fold_files(&store, sources, Shape::Otel, true, &how, &Metrics::default()).await.unwrap();
        assert_eq!(files.iter().map(|f| f.file.rows).collect::<Vec<_>>(), [5400, 3600, 90]);
        let mut seen = 0usize;
        for file in &files {
            let rows = read(&stored(&store, &file.file.path).await);
            let typed: Vec<&str> = rows.schema().fields().iter().map(|f| f.name().as_str()).filter(|name| crate::batch::typed_base(name).is_some()).map(|name| if name == "log_attributes_int" { "log_attributes_int" } else { "another" }).collect();
            assert_eq!(typed, ["log_attributes_int"]);
            let (bodies, numbers) = (rows.column_by_name(col::BODY).unwrap().as_string::<i32>(), rows.column_by_name("log_attributes_int").unwrap().as_map());
            let (keys, values) = (numbers.keys().as_string::<i32>(), numbers.values().as_primitive::<Int64Type>());
            for row in 0..rows.num_rows() {
                let i: usize = bodies.value(row)[8..14].parse().unwrap();
                let held: Vec<(&str, i64)> = (numbers.value_offsets()[row] as usize..numbers.value_offsets()[row + 1] as usize).map(|entry| (keys.value(entry), values.value(entry))).collect();
                match (3030..6060).contains(&i) && i % 4 == 0 {
                    true => assert_eq!((held, numbers.is_null(row)), (vec![("row", i as i64)], false)),
                    false => assert!(held.is_empty() && numbers.is_null(row), "row {i}"),
                }
                seen += 1;
            }
        }
        assert_eq!(seen, 9090);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn late_rows_of_several_days_are_written_again_a_day_to_a_file() {
        let (dir, store) = a_store();
        let how = how();
        let (sources, rows) = sources(&store, &how).await;
        let schema = footer_of(&stored(&store, &sources[0].file.path).await, "a source").unwrap();

        let files = fold_files(&store, sources, Shape::Otel, true, &how, &Metrics::default()).await.unwrap();
        // A file a day, the days in their order, with every row of the day.
        let days: Vec<(Lane, u64)> = files.iter().map(|f| (lane(&f.file.path, f.file.min_ts_ns, f.file.max_ts_ns), f.file.rows)).collect();
        assert_eq!(days, [(Lane::Day(DAY0), 6000), (Lane::Day(DAY0 + 1), 4000), (Lane::Day(DAY0 + 3), 100)]);
        assert_eq!((files[0].sources, files[1].sources, files[0].from_memory), (2, 0, 1));
        for (file, day) in files.iter().zip([DAY0, DAY0 + 1, DAY0 + 3]) {
            let name = file.file.path.rsplit('/').next().unwrap();
            assert!(name.starts_with("late-f-") && crate::batch::is_late(&file.file.path) && !crate::merge::was_merged(&file.file.path), "{name}");
            assert!(file.file.stats.is_some() && !file.file.sorted && file.file.day.is_none());
            let data = stored(&store, &file.file.path).await;
            assert_eq!(data.len() as u64, file.file.size);
            let footer = footer_of(&data, name).unwrap();
            // The columns of the table's other files, so that merges take
            // it with them, and their compression.
            assert_eq!(footer.file_metadata().schema(), schema.file_metadata().schema());
            assert_eq!(footer.row_group(0).column(0).compression(), schema.row_group(0).column(0).compression());
            // The day's rows of the first source and then of the second,
            // put in the table's order, and the index a worker makes of them.
            let of_the_day = concat_batches(&rows[0].schema(), &[of_day(&rows[0], day), of_day(&rows[1], day)]).unwrap();
            let back = read(&data);
            assert_eq!(bodies(&back), bodies(&of_the_day));
            let ordered = in_order(&of_the_day, Shape::Otel, how.parquet.order).unwrap();
            assert_eq!(back, ordered);
            let built = index::build(&ordered, Shape::Otel, &how.index, how.parquet.row_group_rows, &mut index::Scratch::default()).unwrap();
            match (&file.file.index, built.sidecar) {
                (Some(index), Some(sidecar)) => {
                    assert_eq!(stored(&store, &index.path).await, sidecar);
                    assert_eq!((index.size, index.tail), (sidecar.len() as u64, index::index_tail(&sidecar)));
                }
                (None, None) => {}
                (index, sidecar) => panic!("{name}: an index file {} and a worker's {}", index.is_some(), sidecar.is_some()),
            }
            let said: Vec<(String, String)> = footer.file_metadata().key_value_metadata().unwrap().iter().filter(|kv| built.footer.iter().any(|(key, _)| *key == kv.key)).map(|kv| (kv.key.clone(), kv.value.clone().unwrap())).collect();
            assert_eq!(said, built.footer);
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Spans and data points are folded as log records are: rows read back
    /// from a file of either give the index it was written with, and a
    /// fold writes a day's as a worker would have.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spans_and_data_points_are_folded_as_log_records_are() {
        // Row `i` moved on by `i % 3` days: rows of three days. Only the
        // nanoseconds say which day a row is of.
        fn over_three_days(batch: &RecordBatch) -> RecordBatch {
            let schema = batch.schema();
            let at = schema.index_of(col::TIMESTAMP_NS).unwrap();
            let moved: Vec<i64> = batch.column(at).as_primitive::<Int64Type>().values().iter().enumerate().map(|(i, t)| t + (i % 3) as i64 * DAY_NS).collect();
            let mut columns = batch.columns().to_vec();
            columns[at] = Arc::new(arrow::array::Int64Array::from(moved));
            RecordBatch::try_new(schema, columns).unwrap()
        }
        let spans = (Shape::Traces, over_three_days(&crate::spangen::generated(3_000, 5)), "resource-attributes");
        let points = (Shape::Metrics, over_three_days(&crate::pointgen::generated(3_000, 3).0), "attributes");
        for (shape, batch, attributes) in [spans, points] {
            let (dir, store) = a_store();
            let index: IndexSet = format!("{},{attributes}", crate::engine::DEFAULT_INDEX).parse().unwrap();
            let how = Fold { index, parquet: ParquetOptions { order: RowOrder::ServiceSeverityBody, record_map_pages: index.attributes_of() != crate::index::Attributes::Resource, ..ParquetOptions::default() }, day_rows: 0, room: Arc::new(Room::of(ROOM)) };
            let rows = batch.num_rows() as u64;

            // What a worker wrote, read back, gives the same index again.
            let (data, sidecar, footer) = written_of(&batch, &how, shape);
            let back = read(&data);
            let again = index::build(&back, shape, &how.index, how.parquet.row_group_rows, &mut index::Scratch::default()).unwrap();
            assert!(again.sidecar == sidecar, "{shape:?}: the index of rows read back is another");
            assert_eq!(again.footer, footer, "{shape:?}");

            let (file, back, _) = stored_file_of(&store, &how, shape, "late-ab12-00-000000", &batch).await;
            let first = file.min_ts_ns.div_euclid(DAY_NS);
            assert_eq!(lane(&file.path, file.min_ts_ns, file.max_ts_ns), Lane::Mixed);
            let schema = footer_of(&data, "the source").unwrap();
            let source = MergeSource { file: LiveFile { path: file.path, rows: file.rows, size: file.size, min_ts_ns: file.min_ts_ns, max_ts_ns: file.max_ts_ns, sorted: false, day: None, index: file.index }, kept: None };
            let files = fold_files(&store, vec![source], shape, true, &how, &Metrics::default()).await.unwrap();
            assert_eq!(files.iter().map(|f| lane(&f.file.path, f.file.min_ts_ns, f.file.max_ts_ns)).collect::<Vec<_>>(), [Lane::Day(first), Lane::Day(first + 1), Lane::Day(first + 2)], "{shape:?}");
            assert_eq!(files.iter().map(|f| f.file.rows).sum::<u64>(), rows);
            for (file, day) in files.iter().zip(first..) {
                let data = stored(&store, &file.file.path).await;
                let footer = footer_of(&data, "a day's file").unwrap();
                assert_eq!(footer.file_metadata().schema(), schema.file_metadata().schema(), "{shape:?}");
                let ordered = in_order(&of_day(&back, day), shape, how.parquet.order).unwrap();
                assert!(read(&data) == ordered, "{shape:?}: the rows of day {day} are others, or in another order");
                let built = index::build(&ordered, shape, &how.index, how.parquet.row_group_rows, &mut index::Scratch::default()).unwrap();
                match (&file.file.index, built.sidecar) {
                    (Some(index), Some(sidecar)) => assert!(stored(&store, &index.path).await == sidecar, "{shape:?}: the index of day {day} is another"),
                    (None, None) => {}
                    (index, sidecar) => panic!("{shape:?}: an index file {} and a worker's {}", index.is_some(), sidecar.is_some()),
                }
                let said: Vec<(String, String)> = footer.file_metadata().key_value_metadata().unwrap().iter().filter(|kv| built.footer.iter().any(|(key, _)| *key == kv.key)).map(|kv| (kv.key.clone(), kv.value.clone().unwrap())).collect();
                assert_eq!(said, built.footer, "{shape:?}");
            }
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// Late spans and data points whose own attributes are mostly long
    /// values are folded with the copy of the short ones: their file has
    /// one, its rows are put by without it, and each day's file is given
    /// its own, as a worker gives a file one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn late_rows_are_folded_with_the_copy_of_their_short_attributes() {
        for (shape, batch) in [(Shape::Traces, crate::spangen::generated(3_000, 5)), (Shape::Metrics, crate::pointgen::generated(3_000, 3).0)] {
            let own = crate::batch::own_attributes(shape).unwrap();
            let short = crate::batch::short_name(own);
            // Row `i` moved on by `i % 3` days, with a long value of its own.
            let schema = batch.schema();
            let at = schema.index_of(col::TIMESTAMP_NS).unwrap();
            let moved: Vec<i64> = batch.column(at).as_primitive::<Int64Type>().values().iter().enumerate().map(|(i, t)| t + (i % 3) as i64 * DAY_NS).collect();
            let mut columns = batch.columns().to_vec();
            columns[at] = Arc::new(arrow::array::Int64Array::from(moved));
            let batch = crate::batch::with_entries(&RecordBatch::try_new(schema, columns).unwrap(), own, |row| vec![("model", format!("m{}", row % 3)), ("messages", crate::batch::noise(row, 900)), ("tool", format!("t{}", row % 5))]);

            let (dir, store) = a_store();
            let index: IndexSet = crate::engine::DEFAULT_INDEX.parse().unwrap();
            let how = Fold { index, parquet: ParquetOptions { order: RowOrder::ServiceSeverityBody, ..ParquetOptions::default() }, day_rows: 0, room: Arc::new(Room::of(ROOM)) };
            let (file, back, (data, _)) = stored_file_of(&store, &how, shape, "late-ab12-00-000000", &batch).await;
            let said = |data: &Bytes| crate::parquet_out::short_footer(&footer_of(data, "a file").unwrap()).and_then(|mut said| said.maps.remove(own));
            assert!(said(&data).is_some_and(|copy| copy.row_groups.iter().all(Option::is_some)) && back.column_by_name(&short).is_some(), "{shape:?}: the file of late rows");
            let first = file.min_ts_ns.div_euclid(DAY_NS);
            let source = MergeSource { file: LiveFile { path: file.path, rows: file.rows, size: file.size, min_ts_ns: file.min_ts_ns, max_ts_ns: file.max_ts_ns, sorted: false, day: None, index: file.index }, kept: None };
            let files = fold_files(&store, vec![source], shape, true, &how, &Metrics::default()).await.unwrap();
            assert_eq!(files.iter().map(|f| lane(&f.file.path, f.file.min_ts_ns, f.file.max_ts_ns)).collect::<Vec<_>>(), [Lane::Day(first), Lane::Day(first + 1), Lane::Day(first + 2)], "{shape:?}");
            for (file, day) in files.iter().zip(first..) {
                let data = stored(&store, &file.file.path).await;
                let copy = said(&data).unwrap_or_else(|| panic!("{shape:?}: day {day} has no copy"));
                assert!(copy.row_groups.iter().all(Option::is_some) && copy.long_keys == ["messages"], "{shape:?}: day {day}: {copy:?}");
                // The rows of the day, whole, and beside them the copy of
                // each: what the file of late rows had of them.
                let rows = read(&data);
                assert!(rows == in_order(&of_day(&back, day), shape, how.parquet.order).unwrap(), "{shape:?}: the rows of day {day} are others, or in another order");
                let (all, kept) = crate::batch::entries_of(&rows, own);
                assert!(all.iter().all(|row| row.len() == 3), "{shape:?}");
                assert_eq!(crate::batch::entries_of(&rows, &short).0, kept, "{shape:?}: day {day}");
                // And the table is told nothing of the copy.
                assert!(file.file.stats.as_ref().is_some_and(|stats| stats.sizes.iter().all(|(id, _)| *id < crate::batch::SHORT_FIELD_IDS)), "{shape:?}");
            }
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// A day of more rows than a file's is cut into several, none of them
    /// a small one at the end, and the days past those a fold gives files
    /// go together into files named for thin days.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_day_is_cut_into_files_and_the_days_past_the_most_go_together() {
        let (dir, store) = a_store();
        let how = how();
        let (sources, rows) = sources(&store, &how).await;
        let sizes = Sizes { days_most: 1, file_rows: 1000, read_rows: 512, ..Sizes::default() };
        let files = fold_as(&store, &sources, &footers_of(&store, &sources).await.unwrap(), Shape::Otel, false, &how, sizes).await.unwrap();
        let lanes: Vec<Lane> = files.iter().map(|f| lane(&f.file.path, f.file.min_ts_ns, f.file.max_ts_ns)).collect();
        let of = |lane: Lane| files.iter().zip(&lanes).filter(|(_, of)| **of == lane).map(|(f, _)| f.file.rows).collect::<Vec<u64>>();
        // The first day met has files of its own: of about a thousand rows.
        let first = of(Lane::Day(DAY0));
        assert_eq!(first.iter().sum::<u64>(), 6000);
        assert!(first.len() >= 4 && first.iter().all(|rows| (250..=2000).contains(rows)), "{first:?}");
        // The other two days go together, and say so.
        let thin = of(Lane::Thin);
        assert_eq!(thin.iter().sum::<u64>(), 4100);
        assert_eq!(first.len() + thin.len(), files.len());
        let mut found = Vec::new();
        for (file, lane) in files.iter().zip(&lanes) {
            let name = file.file.path.rsplit('/').next().unwrap();
            assert_eq!(name.starts_with("late-thin-f-"), *lane == Lane::Thin, "{name}");
            assert!(file.file.stats.is_none());
            found.extend(bodies(&read(&stored(&store, &file.file.path).await)));
        }
        let mut wanted: Vec<String> = rows.iter().flat_map(bodies).collect();
        found.sort();
        wanted.sort();
        assert_eq!(found, wanted);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A file of a fold is full at its bytes as well as at its rows: rows
    /// that are long are cut into files of fewer, and read fewer at a
    /// time, so that no file, which is one row group held whole, is the
    /// bytes of 262,144 long rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_day_is_cut_into_files_at_their_bytes_as_well() {
        let (dir, store) = a_store();
        let how = how();
        let by_rows = Sizes { days_most: 128, file_rows: 100_000, read_rows: 512, ..Sizes::default() };
        // By rows alone each day is one file: 6,000, 4,000 and 100 rows.
        let (sources_a, rows) = sources(&store, &how).await;
        let whole = fold_as(&store, &sources_a, &footers_of(&store, &sources_a).await.unwrap(), Shape::Otel, false, &how, by_rows).await.unwrap();
        let mut whole_rows: Vec<u64> = whole.iter().map(|f| f.file.rows).collect();
        whole_rows.sort();
        assert_eq!(whole_rows, [100, 4000, 6000]);
        assert_eq!((how.room.gave_back.load(Relaxed), how.room.held_twice.load(Relaxed)), (0, 0));
        how.room.most_ahead.store(0, Relaxed);
        // A file full at what 2,000 of these rows are in memory: the
        // first day is cut into three, where its rows would have made
        // one, each of 2,000 rows and what was read with the last of
        // them.
        let row_bytes = bytes_of(&rows[0]) / rows[0].num_rows();
        assert!(row_bytes > 100, "{row_bytes}");
        let by_bytes = Sizes { file_bytes: 2000 * row_bytes, ..by_rows };
        let (mut sources_b, _) = sources(&store, &how).await;
        sources_b.iter_mut().for_each(|source| source.kept = None);
        let files = fold_as(&store, &sources_b, &footers_of(&store, &sources_b).await.unwrap(), Shape::Otel, false, &how, by_bytes).await.unwrap();
        let first: Vec<u64> = files.iter().filter(|f| lane(&f.file.path, f.file.min_ts_ns, f.file.max_ts_ns) == Lane::Day(DAY0)).map(|f| f.file.rows).collect();
        assert_eq!(first.iter().sum::<u64>(), 6000);
        assert!((2..=4).contains(&first.len()) && first.iter().all(|rows| *rows <= 3000), "{first:?}");
        assert!(files.len() > whole.len());
        // Their rows are held once while each is made, and what they were held
        // in is given back twice for each that is half as much as a file may
        // be, or more: all but the third day's 100 rows and what is over of
        // the first day.
        let gave_back = how.room.gave_back.load(Relaxed);
        assert!(gave_back % 2 == 0 && (6..=2 * files.len() as u64 - 2).contains(&gave_back), "{gave_back} for {} files", files.len());
        assert_eq!(how.room.held_twice.load(Relaxed), 0);
        // And no row group is fetched before the one that is read is done
        // with, where the two are more than a file may be.
        assert_eq!(how.room.most_ahead.load(Relaxed), 1);
        // Every row is in them once.
        let mut found = Vec::new();
        for file in &files {
            found.extend(bodies(&read(&stored(&store, &file.file.path).await)));
        }
        let mut wanted: Vec<String> = rows.iter().flat_map(bodies).collect();
        found.sort();
        wanted.sort();
        assert_eq!(found, wanted);
        // A file is as many bytes as the memory has room for, and the same
        // from ten and a half gigabytes on.
        assert_eq!([3 << 30, 6 << 30, 21 << 29, 48 << 30, 0].map(|bytes| Sizes::file_bytes_for(bytes) >> 20), [146, 292, 512, 512, 512]);
        // Long rows are read fewer at a time: rows of 64 KiB unpacked a
        // thousand at a time where 32,768 short ones are read, and a row
        // longer than what is read at a time by itself.
        let sizes = Sizes::default();
        assert_eq!(sizes.read_rows_of(262_144, 262_144 * 100), 1 << 15);
        assert_eq!(sizes.read_rows_of(8192, 8192 * (64 << 10)), 1024);
        assert_eq!(sizes.read_rows_of(10, 10 * (100 << 20)), 1);
        assert_eq!(sizes.read_rows_of(0, 0), 1 << 15);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Where the process has one place for all its merges ([`crate::merger::Places::one`])
    /// a fold waits while a merge of fresh commits has it, and both are made.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fold_and_a_merge_take_turns_where_there_is_one_place() {
        let (dir, store) = a_store();
        let how = how();
        let mut table = Table::open_or_create(store.clone(), TableOptions { index: Some(how.index), ..TableOptions::default() }).await.unwrap();
        for (name, rows) in [("late-ab12-01-000000", 10_100), ("ab12-02-000000", 101), ("ab12-03-000000", 101)] {
            let (file, ..) = stored_file(&store, &how, name, &batch(0, rows)).await;
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { target_rows: 16_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 1_000_000, old_after_ns: 3_600_000_000_000, fold_late: true, max_file_bytes: 0 };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: Some(how) };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        let places = crate::merger::Places::one();
        merger.share(&places);
        merger.watched(Arc::new(crate::behind::Behind::said_after(store.url.clone(), crate::behind::By::Server(1), 10_100, crate::behind::Refusal::NEVER, std::time::Duration::ZERO, metrics.clone())));
        let place = places.taken().await;
        merger.plan_quiet(&mut table).await;
        assert_eq!((metrics.merges_in_flight.load(Relaxed), metrics.old_merges_in_flight.load(Relaxed)), (1, 1));
        // The place is a merge's: the fold is not begun.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!((metrics.old_rows_waiting.load(Relaxed), how_many(&store).await), (10_100, 3));
        // Its rows wait at the next plan as those of one not begun, and
        // whoever says how far behind the table is is told of them.
        assert!(merger.told.is_empty(), "{:?}", merger.told);
        merger.plan(&mut table).await;
        assert!(merger.told.len() == 1 && merger.told[0].contains("10100 rows wait") && metrics.tables_behind.load(Relaxed) == 1, "{:?}", merger.told);
        drop(place);
        tokio::time::timeout(std::time::Duration::from_secs(30), merger.drain_all(&mut table)).await.expect("one waits for the other");
        assert_eq!((metrics.folds.load(Relaxed), metrics.merges.load(Relaxed), metrics.merge_failures.load(Relaxed), table.total_rows()), (1, 1, 0, 10_302));
        // Nothing failed, so nothing had the table read anew.
        assert_eq!(merger.read_anew, 0);
        merger.plan(&mut table).await;
        assert!(merger.told.len() == 2 && merger.told[1].contains("have caught up: 0 rows wait") && metrics.tables_behind.load(Relaxed) == 0, "{:?}", merger.told);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// And a server has that one place where it is given little memory,
    /// started for one table as for many.
    #[test]
    fn a_small_server_of_one_table_has_a_fold_and_a_merge_take_turns() {
        #[derive(clap::Parser)]
        struct Program {
            #[command(flatten)]
            engine: crate::engine::EngineArgs,
        }
        let rt = tokio::runtime::Runtime::new().unwrap();
        for (gib, together) in [(3u64, false), (48, true)] {
            let (dir, store) = a_store();
            let (how, sink) = (how(), format!("file://{}", dir.display()));
            let args = ["siglake", "--sink", &sink, "--index", &how.index.to_string(), "--merge-jobs", "1", "--merge-target-rows", "16000", "--merge-quiet-secs", "1", "--merge-fold-day-rows", "0", "--workers", "1"];
            let args = <Program as clap::Parser>::try_parse_from(args).unwrap().engine;
            rt.block_on(async {
                let mut table = Table::open_or_create(store.clone(), args.table_options()).await.unwrap();
                table.write_as(args.writer_name().as_deref());
                for (name, rows) in [("late-ab12-01-000000", 10_100), ("ab12-02-000000", 101), ("ab12-03-000000", 101)] {
                    let (file, ..) = stored_file(&store, &how, name, &batch(0, rows)).await;
                    table.append(&[file], None).await.unwrap();
                }
            });
            let metrics = Arc::new(crate::metrics::Metrics::default());
            // As if a merge of fresh files had its place.
            (crate::metrics::MEMORY_HERE.set(gib << 30), crate::engine::PLACE_HELD.set(true));
            let engine = crate::engine::Engine::start(&args, metrics.clone());
            (crate::metrics::MEMORY_HERE.set(0), crate::engine::PLACE_HELD.set(false));
            let engine = engine.unwrap();
            let until = |what: &str, done: &dyn Fn() -> bool| {
                let began = Instant::now();
                while !done() {
                    assert!(began.elapsed().as_secs() < 30, "{what}, {gib} GiB");
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            };
            until("no fold is planned", &|| metrics.old_merges_in_flight.load(Relaxed) + metrics.folds.load(Relaxed) > 0);
            if together {
                until("the fold waits for the merge's place", &|| metrics.folds.load(Relaxed) == 1);
            } else {
                std::thread::sleep(std::time::Duration::from_millis(300));
                assert_eq!((metrics.folds.load(Relaxed), rt.block_on(how_many(&store))), (0, 3));
            }
            assert_eq!(metrics.merges.load(Relaxed), 0);
            engine.places.give_back();
            until("not both are made", &|| (metrics.folds.load(Relaxed), metrics.merges.load(Relaxed)) == (1, 1));
            engine.shutdown().unwrap();
            assert_eq!(metrics.merge_failures.load(Relaxed), 0);
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// A table's merger folds its files of late rows of several days once
    /// they are not small, puts what is small of a day together with that
    /// day's and no other's, a worker's file of one day's late rows among
    /// them, and leaves every row in the table once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_folds_its_late_rows_into_their_days_and_merges_a_day_with_itself() {
        let (dir, store) = a_store();
        let how = how();
        let mut table = Table::open_or_create(store.clone(), TableOptions { index: Some(how.index), ..TableOptions::default() }).await.unwrap();
        // What a compactor goes by is what the table says.
        assert_eq!(table.index_said(), Some(how.index));
        let mut expected: Vec<String> = Vec::new();
        // Commits of one file of late rows of three days each.
        async fn late(store: &Store, how: &Fold, table: &mut Table, expected: &mut Vec<String>, n: usize) {
            let (file, back, _) = stored_file(store, how, &format!("late-ab12-{n:02}-000000"), &batch(n * 10_100, 10_100)).await;
            expected.extend(bodies(&back));
            table.append(&[file], None).await.unwrap();
        }
        late(&store, &how, &mut table, &mut expected, 0).await;
        late(&store, &how, &mut table, &mut expected, 1).await;
        // And one of a file a worker wrote of one day's late rows.
        let (file, back, _) = stored_file(&store, &how, "late-ab12-09-000000", &of_day(&batch(90_900, 10_100), DAY0 + 3)).await;
        assert_eq!((lane(&file.path, file.min_ts_ns, file.max_ts_ns), file.rows), (Lane::Day(DAY0 + 3), 100));
        expected.extend(bodies(&back));
        table.append(&[file], None).await.unwrap();
        expected.sort();

        // Files of half 16,000 rows are not small. A file is old an hour
        // behind the table's newest row.
        let policy = Policy { target_rows: 16_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 1_000_000, old_after_ns: 3_600_000_000_000, fold_late: true, max_file_bytes: 0 };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: Some(how.clone()) };
        async fn lanes_of(table: &mut Table) -> Vec<(Lane, u64, bool)> {
            let mut files: Vec<(Lane, u64, bool)> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|f| (lane(&f.path, f.min_ts_ns, f.max_ts_ns), f.rows, crate::merge::was_merged(&f.path))).collect::<Vec<_>>()).collect();
            files.sort();
            files
        }

        // Without the means to write rows again nothing is folded.
        let mut plain = Merger::new(MergeConfig { fold: None, ..cfg.clone() }, store.clone(), Shape::Otel, false, Arc::new(crate::metrics::Metrics::default()), None);
        plain.plan(&mut table).await;
        assert!(plain.idle());
        drop(plain);
        // Nor in a table with fewer late rows a day than it is to have:
        // this one has 20,300 over four days.
        let listed = table.list_files().await.unwrap();
        let commits: Vec<crate::merge::Commit> = table.manifests().iter().cloned().zip(listed).collect();
        assert_eq!(crate::merge::late_rows_a_day(&commits), 5075);
        let mut sparse = Merger::new(MergeConfig { fold: Some(Fold { day_rows: 5076, ..how.clone() }), ..cfg.clone() }, store.clone(), Shape::Otel, false, Arc::new(crate::metrics::Metrics::default()), None);
        sparse.plan(&mut table).await;
        assert!(sparse.idle());
        drop(sparse);

        let metrics = Arc::new(crate::metrics::Metrics::default());
        let cfg = MergeConfig { fold: Some(Fold { day_rows: 5075, ..how.clone() }), ..cfg };
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        merger.plan(&mut table).await;
        assert!(!merger.idle());
        merger.drain_all(&mut table).await;
        assert_eq!((metrics.folds.load(Relaxed), metrics.fold_rows.load(Relaxed), metrics.fold_files.load(Relaxed), metrics.merge_failures.load(Relaxed)), (1, 20_200, 3, 0));
        assert_eq!((metrics.merges.load(Relaxed), metrics.old_merges.load(Relaxed)), (0, 0));
        assert_eq!(lanes_of(&mut table).await, [(Lane::Day(DAY0), 12_000, false), (Lane::Day(DAY0 + 1), 8000, false), (Lane::Day(DAY0 + 3), 100, false), (Lane::Day(DAY0 + 3), 200, false)]);
        // Each lane's files in a manifest of their own, and nothing more
        // to do while rows may come.
        assert_eq!(table.manifests().len(), 4);
        merger.plan(&mut table).await;
        assert!(merger.idle());

        // Two more such files come and are folded in their turn.
        late(&store, &how, &mut table, &mut expected, 2).await;
        late(&store, &how, &mut table, &mut expected, 3).await;
        expected.sort();
        merger.plan(&mut table).await;
        merger.drain_all(&mut table).await;
        assert_eq!((metrics.folds.load(Relaxed), metrics.fold_rows.load(Relaxed), metrics.fold_files.load(Relaxed)), (2, 40_400, 6));
        // The table at rest: the small files of the third day are put
        // together, a worker's and the folds', and the days stay apart.
        assert_eq!(merger.plan_quiet(&mut table).await, Some(true));
        merger.drain_all(&mut table).await;
        assert_eq!((metrics.merges.load(Relaxed), metrics.rows_merged.load(Relaxed), metrics.merge_failures.load(Relaxed)), (1, 500, 0));
        assert_eq!(lanes_of(&mut table).await, [(Lane::Day(DAY0), 12_000, false), (Lane::Day(DAY0), 12_000, false), (Lane::Day(DAY0 + 1), 8000, false), (Lane::Day(DAY0 + 1), 8000, false), (Lane::Day(DAY0 + 3), 500, true)]);
        assert_eq!(merger.plan_quiet(&mut table).await, Some(false));

        // Every row is in the table, once.
        assert_eq!(table.total_rows(), 40_500);
        let mut found: Vec<String> = Vec::new();
        for files in table.list_files().await.unwrap() {
            for file in files.iter() {
                let name = file.path.rsplit('/').next().unwrap();
                assert!(name.starts_with("late-") && !name.starts_with("late-thin-"), "{name}");
                assert!(crate::iceberg::is_so(&store, file, None).await.unwrap(), "{file:?}");
                found.extend(bodies(&read(&stored(&store, &file.path).await)));
            }
        }
        found.sort();
        assert_eq!(found.len(), expected.len());
        assert!(found == expected);
        std::fs::remove_dir_all(&dir).ok();
    }
}
