//! The write-ahead log: one append-only file per segment, one writer thread
//! per ingest thread.
//!
//! A server of several tables keeps a log for each table an ingest thread
//! has taken requests for, in a directory of its own, and that thread's
//! writer writes them all ([`WalThread`]): the server has as many writer
//! threads as a server of one table, however many tables it has open. Where
//! one round of requests went to several logs, their files are synced up to
//! [`SYNCS_AT_ONCE`] at a time.
//!
//! The log holds each acknowledged request body exactly as it arrived on the
//! wire, still compressed if the sender compressed it, framed as
//! `[u32 length][u32 crc32][u8 encoding][body]`. Nothing is re-encoded on the
//! way in, a compressed request costs the disk only its compressed size, and
//! a segment file is deleted once the rows it holds are committed to the
//! table ([`let_go`]). A commit may come before the writer has done with a
//! segment's file, where the disk stalls: that file is its writer's to
//! delete ([`Unfinished`]).
//!
//! The ingest thread never touches the disk. It sends the payload to its
//! writer thread and, when durability is on, waits for that thread to report
//! the sync that covers it. Every request that arrives during one sync rides
//! the next one, so the sync rate stays flat as the request rate rises.
//!
//! A server that stops reads what its log holds back in when it starts. What
//! it had committed and not yet deleted it does not read again: every commit
//! of rows says in the table which segments of the log it covers
//! ([`record`]), under the log's own name ([`log_name`]), and the files of
//! one batch go into the table in one commit, so a segment's rows are in the
//! table whole or not at all. A request the server made durable and could
//! not answer is another matter: its sender sends it again, and OTLP gives a
//! request no name to know it by. A server that remembers what it took
//! ([`crate::seen`]) knows it by its bytes: the log keeps each request's key
//! in its frame, after the body and under the frame's checksum, with a bit
//! of the encoding's byte that says so, and a server that starts remembers
//! what its log holds. The keys of the segments a commit lets go of are kept
//! beside the log first ([`crate::seen::keep`]).
//!
//! One server has a log's directory at a time ([`hold_dir`]). And a start reads
//! a segment's file through ([`through`]): the whole frames it begins with,
//! then either nothing more, or a torn end, a frame cut short, which is
//! what a server that was stopped in the middle of a write leaves and,
//! where the log is synced, was never acknowledged; or anything else that
//! is no whole frame, before a whole one or at the file's end, which is
//! damage. At damage a start keeps the file as it found it, replays what it
//! can read of it and says what it left out, unless it was told to stop
//! there ([`read_back`]).

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use tokio::sync::watch;

use crate::metrics::Metrics;
use crate::pipeline::Segment;
use crate::seen::Key;
use crate::wire::{first_member_back, inflate_back_made, Encoding, InflateError};

/// When a request may be acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalSync {
    /// After the payload is handed to the writer thread. Survives nothing by
    /// itself; the page cache write follows within microseconds.
    None,
    /// After `fdatasync` covers the payload. Survives a process or OS crash.
    Data,
}

impl std::str::FromStr for WalSync {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        Ok(match s {
            "none" => WalSync::None,
            "data" => WalSync::Data,
            other => bail!("unknown wal sync mode {other:?}: use none or data"),
        })
    }
}

/// A segment of one of a writer thread's logs: the log's number with the
/// thread, and the segment's with the log.
type SegmentId = (u64, u64);

enum Msg {
    Open { id: SegmentId, path: PathBuf },
    Append { id: SegmentId, body: Bytes, encoding: Encoding, seq: u64, key: Option<Key> },
    Close { id: SegmentId },
    /// The log is let go of: whatever segments it left open are closed.
    Gone { log: u64 },
    /// The writer does nothing until it is told to go on: a disk that
    /// stalls, for a test.
    #[cfg(test)]
    Hold(flume::Receiver<()>),
    /// The writer goes and has not failed, for a test: what its log still
    /// has to get, it never does.
    #[cfg(test)]
    Leave,
    /// Says when the writer has done all it does for the messages before
    /// this one, for a test.
    #[cfg(test)]
    Settle(flume::Sender<()>),
}

/// What the logs of one writer thread have together.
struct Thread {
    sync: WalSync,
    tx: flume::Sender<Msg>,
    durable: watch::Receiver<u64>,
    /// The number of the next append. Held while an append is numbered and
    /// queued, so that the numbers are in the order of the queue whichever
    /// thread appends: what is durable is told by the last number synced.
    next_seq: std::sync::Mutex<u64>,
    next_log: std::sync::atomic::AtomicU64,
}

/// One writer thread, for the logs of one ingest shard: the server's own
/// and, where requests name their tables, one for each table the shard has
/// taken requests for. The thread ends when the last of its logs and of
/// these handles is dropped.
#[derive(Clone)]
pub struct WalThread(Arc<Thread>);

/// One log: a directory of segment files, written by a [`WalThread`]. Owned
/// by one ingest shard, for one table.
pub struct WalWriter {
    dir: PathBuf,
    /// What its files are named by, before their numbers ([`start_of`]).
    boot: u64,
    /// The log's number with its thread.
    log: u64,
    thread: WalThread,
}

pub(crate) const FRAME_HEADER: usize = 9;
/// The bit of a frame's encoding byte that says the request's key follows
/// its body.
const KEYED: u8 = 0x80;
/// What a logged request may decompress to where it is read back as the
/// server's own writing: no bound of the start's own. A frame that
/// follows frame after frame from its file's first byte was written by a
/// server that had taken its request within the bound that server was
/// told (`--max-decompressed-mb`), which is not this start's to know and
/// may have been more than this server is told: a request that was
/// acknowledged is not left out for its size. This is only more than any
/// machine holds. A frame that was found after bytes that are none has
/// no such claim, and is held to [`Most`]; and so is a gzip body of several
/// members, of which an earlier release looked at the first and no further
/// ([`request_of`]).
///
/// What bounds the memory of reading one back is the request itself, and
/// what its bytes say of themselves is believed only as far as it can be
/// refused ([`crate::wire::inflate_back`]). A body that says how many bytes
/// it decompresses to is given that many, and fails if it holds more: a gzip
/// member says so in its last four bytes, so under 4 GiB, and no more than
/// a deflate stream of its length can hold (the first of several is given
/// room as it asks for it, to the same end); a zstd frame in its header,
/// and where no machine has what the header names the request does not
/// read back, and the start goes on. A zstd frame that does not say grows
/// as it is decompressed, to what it holds and no further, with a window
/// of 128 MiB at the most. A plain body is the frame's own bytes, which a
/// frame's length holds under 4 GiB.
const RECOVER_LIMIT: usize = usize::MAX >> 1;
/// Appends handled per sync at most, so one burst cannot delay acks without
/// bound.
const MAX_GROUP: usize = 512;
/// Files synced at once at the most, where one round of appends went to
/// the logs of several tables: the writer thread and up to three beside
/// it, which begin with the first such round and stay. A request waits
/// for every file of its round, so a shard that takes requests for
/// sixteen tables at once answers after four rounds of syncs and not
/// sixteen.
pub const SYNCS_AT_ONCE: usize = 4;

impl WalThread {
    /// The writer thread of ingest shard `shard`.
    pub fn spawn(shard: usize, sync: WalSync, metrics: Arc<Metrics>) -> Result<WalThread> {
        let (tx, rx) = flume::unbounded::<Msg>();
        let (durable_tx, durable) = watch::channel(0u64);
        std::thread::Builder::new()
            .name(format!("wal-{shard}"))
            .spawn(move || {
                if let Err(err) = writer_loop(rx, durable_tx, sync, shard, &metrics) {
                    // An acknowledged write may not be durable. There is no
                    // safe way to keep serving.
                    eprintln!("wal writer {shard} failed: {err:#}");
                    crate::commit::end();
                }
            })
            .context("spawn wal writer")?;
        Ok(WalThread(Arc::new(Thread { sync, tx, durable, next_seq: std::sync::Mutex::new(1), next_log: Default::default() })))
    }

    /// What this thread has synced, as the number of the last append its
    /// syncs cover: none where an answer waits for no sync.
    pub fn synced(&self) -> Option<watch::Receiver<u64>> {
        (self.0.sync == WalSync::Data).then(|| self.0.durable.clone())
    }

    /// A log in `dir`, which this thread writes.
    pub fn writer(&self, dir: PathBuf) -> Result<WalWriter> {
        std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        let unix_ms = crate::metrics::unix_ms();
        #[cfg(test)]
        let unix_ms = BEGUN_AT.lock().unwrap().iter().find(|(under, _)| dir.starts_with(under)).map_or(unix_ms, |(_, at)| *at);
        Ok(WalWriter { dir, boot: start_of(unix_ms), log: self.0.next_log.fetch_add(1, Relaxed), thread: self.clone() })
    }
}

/// Logs that begin at a millisecond a test chose, each by a directory it is
/// under.
#[cfg(test)]
pub(crate) static BEGUN_AT: std::sync::Mutex<Vec<(PathBuf, u64)>> = std::sync::Mutex::new(Vec::new());

/// What the files of a log begun at `unix_ms` are named by, before their
/// numbers: the millisecond, and six digits drawn by chance. Two servers on
/// copies of one log may begin it in one millisecond. Were their files named
/// alike, the record of what the one commits ([`record`]) would name the
/// other's too, and the next start of that one would delete them unread, for
/// rows that are in the table.
///
/// Up to 1.0.4 it was the millisecond alone, in thirteen digits. The files
/// are read in the order of their names ([`left`]), and names of both forms
/// stand in the order in which their logs were begun: the millisecond comes
/// first in each, and `-` before a digit. Either is a whole number to every
/// release ([`segment_name`], [`recorded`]).
fn start_of(unix_ms: u64) -> u64 {
    unix_ms * 1_000_000 + uuid::Uuid::now_v7().as_u128() as u64 % 1_000_000
}

impl WalThread {
    /// Hold the thread at this place among its messages until what is
    /// returned is dropped or sent to: a disk that stalls.
    #[cfg(test)]
    pub(crate) fn hold(&self) -> flume::Sender<()> {
        let (tx, rx) = flume::bounded(1);
        let _ = self.0.tx.send(Msg::Hold(rx));
        tx
    }
}

#[cfg(test)]
impl WalWriter {
    /// The writer thread goes at this place among its messages.
    pub(crate) fn leave(&self) {
        let _ = self.thread.0.tx.send(Msg::Leave);
    }

    /// Wait until the writer has done all it does for what was sent to it
    /// before this.
    pub(crate) fn settle(&self) {
        let (tx, rx) = flume::bounded(1);
        let _ = self.thread.0.tx.send(Msg::Settle(tx));
        let _ = rx.recv();
    }
}

impl WalWriter {
    /// A log in `dir` with a writer thread to itself.
    pub fn spawn(dir: PathBuf, shard: usize, sync: WalSync, metrics: Arc<Metrics>) -> Result<WalWriter> {
        WalThread::spawn(shard, sync, metrics)?.writer(dir)
    }

    /// Start the file for segment `id` and return its path.
    pub fn open_segment(&self, id: u64) -> PathBuf {
        let path = self.dir.join(format!("{:019}-{:08}.wal", self.boot, id));
        // Before anything can commit its rows: see [`Unfinished`].
        unfinished().lock().expect("the segments not finished").writing.insert(path.clone());
        let _ = self.thread.0.tx.send(Msg::Open { id: (self.log, id), path: path.clone() });
        path
    }

    /// Queue a request body, as it arrived, for segment `id`, with the key
    /// the request is remembered by if it is. Returns the sequence number
    /// to pass to [`WalWriter::wait_durable`].
    pub fn append(&self, id: u64, body: Bytes, encoding: Encoding, key: Option<Key>) -> u64 {
        let mut next = self.thread.0.next_seq.lock().expect("the log's numbers");
        let seq = *next;
        *next += 1;
        let _ = self.thread.0.tx.send(Msg::Append { id: (self.log, id), body, encoding, seq, key });
        seq
    }

    pub fn close_segment(&self, id: u64) {
        let _ = self.thread.0.tx.send(Msg::Close { id: (self.log, id) });
    }

    /// Resolve once the append with this sequence number is as durable as the
    /// sync mode promises.
    pub async fn wait_durable(&self, seq: u64) -> Result<()> {
        if self.thread.0.sync == WalSync::None {
            return Ok(());
        }
        let mut durable = self.thread.0.durable.clone();
        durable.wait_for(|&d| d >= seq).await.map(|_| ()).map_err(|_| anyhow::anyhow!("wal writer stopped"))
    }

    /// What a commit of the rows of the requests up to the append numbered
    /// `seq` waits for ([`Synced`]).
    pub fn synced(&self, seq: u64) -> Synced {
        Synced { written: self.thread.0.durable.clone(), seq }
    }
}

/// The last frame of a segment, as its number among those its writer was
/// sent, with what that writer says it has written of them: synced, where
/// the log syncs.
///
/// Write-ahead means ahead of the table: no commit puts a segment's rows in
/// the table before the log holds the last frame of them. A segment's rows
/// go to the workers from memory, and where the log's disk stalls they can
/// be stored before the writer has come to their frames. A server killed
/// with such rows committed would have neither the frame nor what its
/// request is remembered by (that is kept beside the log after the commit,
/// and read from the frame by a start), and would take the request a
/// second time when its sender, who was never answered, sent it again. The
/// commit waits instead ([`Synced::wait`]): where the disk is well the
/// frame is long in the log by then.
#[derive(Clone, Debug)]
pub struct Synced {
    written: watch::Receiver<u64>,
    seq: u64,
}

impl Synced {
    /// Whether the log holds the frame already.
    pub fn is(&self) -> bool {
        *self.written.borrow() >= self.seq
    }

    /// Resolve once the log holds the frame. An error when the writer has
    /// ended without it, which it does only when it has failed: the server
    /// ends with it.
    pub async fn wait(mut self) -> Result<()> {
        let seq = self.seq;
        self.written.wait_for(|&written| written >= seq).await.map(|_| ()).map_err(|_| anyhow::anyhow!("the log's writer ended before it had written a frame it was sent"))
    }
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        let _ = self.thread.0.tx.send(Msg::Gone { log: self.log });
    }
}

/// A file to sync, and where to say how that went.
type Sync = (Arc<File>, flume::Sender<std::io::Result<()>>);

/// The threads that sync beside a writer thread ([`SYNCS_AT_ONCE`]). They
/// end when the writer does.
struct Syncers {
    shard: usize,
    tx: flume::Sender<Sync>,
    rx: flume::Receiver<Sync>,
    threads: usize,
}

impl Syncers {
    fn new(shard: usize) -> Syncers {
        let (tx, rx) = flume::unbounded();
        Syncers { shard, tx, rx, threads: 0 }
    }

    /// Sync every one of `files`: one by this thread alone, more by this
    /// thread and those beside it together.
    fn sync(&mut self, files: &[Arc<File>]) -> Result<()> {
        if let [one] = files {
            return Ok(one.sync_data()?);
        }
        let (done_tx, done_rx) = flume::unbounded();
        for file in files {
            let _ = self.tx.send((file.clone(), done_tx.clone()));
        }
        drop(done_tx);
        while self.threads + 1 < files.len().min(SYNCS_AT_ONCE) {
            let rx = self.rx.clone();
            let beside = std::thread::Builder::new().name(format!("wal-sync-{}", self.shard)).spawn(move || {
                while let Ok((file, done)) = rx.recv() {
                    let _ = done.send(file.sync_data());
                }
            });
            // Without it the writer syncs what it would have.
            if beside.is_err() {
                break;
            }
            self.threads += 1;
        }
        while let Ok((file, done)) = self.rx.try_recv() {
            let _ = done.send(file.sync_data());
        }
        for _ in files {
            done_rx.recv().context("a sync of the log was not made")??;
        }
        Ok(())
    }
}

/// The segments whose writers have not finished with their files, of every
/// log of this process, by their files' names.
///
/// A segment's rows go to the table from memory, and a writer whose disk
/// stalls is held in one sync for as long as that takes: a segment may be
/// made, filled, sealed, stored and committed while its writer has yet to
/// make its file, or to write the last of it. A file let go of then would
/// not be there to let go of, or would be written to afterwards, and what
/// the writer wrote when it came to it would be left in the log with no
/// commit's record naming it any more: a start would read its rows into the
/// table a second time.
///
/// So such a file is its writer's to let go of, when it has written all it
/// will of it, which is in the order of its own messages: after the last
/// append. Until the writer has, the file's rows being in the table, every
/// commit's record goes on naming its segment ([`committed_and_held`]), and
/// a start that finds the file does not read it.
#[derive(Default)]
struct Unfinished {
    /// Made, and its writer has not finished with it.
    writing: HashSet<PathBuf>,
    /// The same, its rows committed meanwhile.
    committed: HashSet<PathBuf>,
    /// Its rows committed and its writer done with it, and its file not
    /// known to be gone: it is being let go of, or its delete failed, or the
    /// sync of its directory after it; or it is not let go of yet, because
    /// what its requests are remembered by could not be kept beside the log
    /// ([`stays_named`]). Named as the others are, by every commit: a file
    /// that stayed, or that a machine that stops may show again, with no
    /// record naming it, would be read into the table a second time.
    left: HashSet<PathBuf>,
    /// Those of them whose delete failed, or the sync after it: the next
    /// call that lets files go takes them and tries again.
    failed: HashSet<PathBuf>,
}

fn unfinished() -> &'static std::sync::Mutex<Unfinished> {
    static UNFINISHED: std::sync::OnceLock<std::sync::Mutex<Unfinished>> = std::sync::OnceLock::new();
    UNFINISHED.get_or_init(Default::default)
}

/// Of `paths`, the files of segments whose rows are committed, those to let
/// go of now: the rest are their writers' to let go of, and are noted so
/// ([`Unfinished`]).
fn not_held(paths: &[PathBuf]) -> Vec<PathBuf> {
    let mut held = unfinished().lock().expect("the segments not finished");
    let mut now = Vec::with_capacity(paths.len());
    for path in paths {
        if held.writing.remove(path) || held.committed.contains(path) {
            held.committed.insert(path.clone());
        } else {
            now.push(path.clone());
        }
    }
    now
}

/// The segments whose rows are committed and whose files their writers have
/// still to let go of, or are not known to be gone ([`Unfinished`]), in
/// the logs the segment files `of` are of: what a commit's record names
/// beside its own segments ([`record`]).
pub fn committed_and_held(of: &[PathBuf]) -> Vec<PathBuf> {
    let log = |path: &Path| path.parent().and_then(Path::parent).map(Path::to_path_buf);
    let logs: HashSet<PathBuf> = of.iter().filter_map(|path| log(path)).collect();
    let held = unfinished().lock().expect("the segments not finished");
    held.committed.iter().chain(held.left.iter()).filter(|path| log(path).is_some_and(|log| logs.contains(&log))).cloned().collect()
}

/// The writer has written all it will of the segment file at `path`, and
/// holds it open no longer. If the segment's rows were committed meanwhile
/// the file is let go of here, for good, and only once it is known to be
/// gone is it no longer named by the commits that follow.
fn finished(path: &Path, metrics: &Metrics) {
    {
        let mut held = unfinished().lock().expect("the segments not finished");
        if held.writing.remove(path) || !held.committed.contains(path) {
            return;
        }
    }
    let gone = gone_for_good(&[path.to_path_buf()]).is_empty();
    let mut held = unfinished().lock().expect("the segments not finished");
    held.committed.remove(path);
    if !gone {
        // Named still, and tried again with the next commit's files.
        held.left.insert(path.to_path_buf());
        held.failed.insert(path.to_path_buf());
        return;
    }
    // Where it had stayed for what its requests are remembered by.
    held.left.remove(path);
    drop(held);
    metrics.wal_files_let_go_late.fetch_add(1, Relaxed);
}

/// The files of segments whose rows are in the table stay where they are,
/// named by the commits that follow: what their requests are remembered by
/// could not be kept beside the log ([`crate::seen::keep`]), and their
/// frames are the one place left that a server which starts would know
/// those requests from. A start does not read their rows again, and keeps
/// what they remember itself before it deletes them ([`left`]). They are
/// let go of once a commit has kept it.
pub fn stays_named(paths: &[PathBuf]) {
    unfinished().lock().expect("the segments not finished").left.extend(paths.iter().cloned());
}

/// Let go of the files of segments whose rows are in the table, for good:
/// once this returns, a machine that stops does not show any of them as a
/// segment again. The commit after this one no longer names them, and one
/// that came back would be read into the table a second time.
///
/// A file whose writer has not finished with it is not touched here: its
/// writer lets it go when it has, and until then the commits that follow
/// name its segment ([`Unfinished`]).
///
/// A file is named from here until it is known to be gone. One that could
/// not be deleted, here or by its writer, or whose directory could not be
/// synced after it, stays named, and is tried again with every call.
pub fn let_go(paths: &[PathBuf]) {
    let trying: Vec<PathBuf> = {
        let mut trying = not_held(paths);
        let mut held = unfinished().lock().expect("the segments not finished");
        held.left.extend(trying.iter().cloned());
        // With these, those that could not be let go of before: this call
        // takes them, so that one call at a time tries each.
        trying.extend(held.failed.drain());
        trying
    };
    if trying.is_empty() {
        return;
    }
    let not_gone: HashSet<PathBuf> = gone_for_good(&trying).into_iter().collect();
    let mut held = unfinished().lock().expect("the segments not finished");
    for path in trying {
        if not_gone.contains(&path) {
            held.failed.insert(path);
        } else {
            held.left.remove(&path);
        }
    }
}

/// Delete these segment files, and sync their directories. Returns those
/// not known to be gone: a file whose delete failed (one that was not there
/// is gone), or whose directory could not be synced after it, so that a
/// machine that stops may show the file again.
fn gone_for_good(paths: &[PathBuf]) -> Vec<PathBuf> {
    let (mut gone, mut left) = (Vec::with_capacity(paths.len()), Vec::new());
    for path in paths {
        match std::fs::remove_file(path) {
            Ok(()) => gone.push(path.clone()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => gone.push(path.clone()),
            Err(err) => {
                eprintln!("remove wal segment {}: {err}", path.display());
                left.push(path.clone());
            }
        }
    }
    let unsynced = sync_dirs(&gone);
    left.extend(gone.into_iter().filter(|path| path.parent().is_some_and(|dir| unsynced.contains(dir))));
    left
}

fn writer_loop(rx: flume::Receiver<Msg>, durable: watch::Sender<u64>, sync: WalSync, shard: usize, metrics: &Metrics) -> Result<()> {
    let mut files: HashMap<SegmentId, (Arc<File>, PathBuf)> = HashMap::new();
    let mut dirty: Vec<SegmentId> = Vec::new();
    let mut closing: Vec<SegmentId> = Vec::new();
    let mut gone: Vec<u64> = Vec::new();
    #[cfg(test)]
    let mut settling: Vec<flume::Sender<()>> = Vec::new();
    let mut syncers = Syncers::new(shard);
    while let Ok(first) = rx.recv() {
        dirty.clear();
        closing.clear();
        gone.clear();
        let mut last_seq = None;
        let mut next = Some(first);
        let mut handled = 0;
        while let Some(msg) = next {
            match msg {
                Msg::Open { id, path } => {
                    let file = File::create(&path).with_context(|| format!("create {}", path.display()))?;
                    files.insert(id, (Arc::new(file), path));
                }
                Msg::Append { id, body, encoding, seq, key } => {
                    let mut file: &File = &files.get(&id).context("append to a segment that is not open")?.0;
                    let mut header = [0u8; FRAME_HEADER];
                    header[..4].copy_from_slice(&(body.len() as u32).to_le_bytes());
                    let mut crc = crc32fast::Hasher::new();
                    crc.update(&body);
                    let key = key.as_ref().map_or(&[][..], |key| &key[..]);
                    crc.update(key);
                    header[4..8].copy_from_slice(&crc.finalize().to_le_bytes());
                    header[8] = encoding.to_byte() | if key.is_empty() { 0 } else { KEYED };
                    file.write_all(&header)?;
                    file.write_all(&body)?;
                    file.write_all(key)?;
                    metrics.wal_bytes.fetch_add((FRAME_HEADER + body.len() + key.len()) as u64, Relaxed);
                    if !dirty.contains(&id) {
                        dirty.push(id);
                    }
                    last_seq = Some(seq);
                }
                Msg::Close { id } => closing.push(id),
                Msg::Gone { log } => gone.push(log),
                #[cfg(test)]
                Msg::Hold(until) => {
                    let _ = until.recv();
                }
                #[cfg(test)]
                Msg::Leave => return Ok(()),
                #[cfg(test)]
                Msg::Settle(done) => settling.push(done),
            }
            handled += 1;
            next = if handled < MAX_GROUP { rx.try_recv().ok() } else { None };
        }
        if sync == WalSync::Data && !dirty.is_empty() {
            let syncing: Vec<Arc<File>> = dirty.iter().filter_map(|id| files.get(id).map(|(file, _)| file.clone())).collect();
            syncers.sync(&syncing)?;
            metrics.wal_syncs.fetch_add(syncing.len() as u64, Relaxed);
        }
        // The answers that wait for this sync first: a file let go of
        // below is one more write that waits for the disk.
        if let Some(seq) = last_seq {
            let _ = durable.send(seq);
        }
        if !gone.is_empty() {
            closing.extend(files.keys().filter(|(log, _)| gone.contains(log)));
        }
        for id in &closing {
            if let Some((file, path)) = files.remove(id) {
                drop(file);
                finished(&path, metrics);
            }
        }
        #[cfg(test)]
        for done in settling.drain(..) {
            let _ = done.send(());
        }
    }
    Ok(())
}

/// What the disk of the log in `wal_dir` has for it, where that can be
/// told: what is free there, and what the log's directory holds already
/// (the space its files take, but for what merges put by there). What the
/// log may hold of rows not yet committed is a share of the two together,
/// so that it comes to its bound before its disk is full, whatever else is
/// on the disk.
pub fn at_start(wal_dir: &Path) -> Option<(u64, u64)> {
    fn held(dir: &Path, skip: &Path) -> u64 {
        use std::os::unix::fs::MetadataExt;
        let Ok(entries) = std::fs::read_dir(dir) else { return 0 };
        entries
            .flatten()
            .map(|entry| match entry.file_type() {
                Ok(kind) if kind.is_dir() && entry.path() != skip => held(&entry.path(), skip),
                Ok(kind) if kind.is_file() => entry.metadata().map_or(0, |meta| meta.blocks() * 512),
                _ => 0,
            })
            .sum()
    }
    let (_, free) = disk(wal_dir)?;
    Some((free, held(wal_dir, &wal_dir.join(crate::merge::SCRATCH_IN_LOG))))
}

/// The size of the disk `dir` is on, and what is free of it.
pub(crate) fn disk(dir: &Path) -> Option<(u64, u64)> {
    use std::os::unix::ffi::OsStrExt;
    // The directory may not be made yet: the disk is that of the nearest
    // one above it that is there.
    let there = dir.ancestors().find(|dir| dir.exists())?;
    let path = std::ffi::CString::new(there.as_os_str().as_bytes()).ok()?;
    // SAFETY: `path` is a C string, and `of` is a statvfs for the call to
    // fill, read only when the call says it did.
    let mut of: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(path.as_ptr(), &mut of) } != 0 {
        return None;
    }
    let bytes = |blocks: libc::fsblkcnt_t| blocks as u64 * of.f_frsize as u64;
    Some((bytes(of.f_blocks), bytes(of.f_bavail))).filter(|&(whole, _)| whole > 0)
}

/// The name a write-ahead log goes by in the table its rows are committed
/// to ([`record`]): kept in the log's directory, and made when the
/// directory is first used. Where a name is made over a file that held
/// nothing, the server says so in a line ([`name_of`]).
pub fn log_name(wal_dir: &Path) -> Result<String> {
    let (name, said) = name_of(wal_dir)?;
    if let Some(said) = said {
        eprintln!("{said}");
    }
    Ok(name)
}

/// Whether `name` is one that a log has: 32 characters of lower-case
/// hexadecimal, which is how a name has been made since logs had names.
fn is_name(name: &str) -> bool {
    name.len() == 32 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// [`log_name`], and with the name the line to say where it was made over
/// a file that held nothing.
///
/// A name is not replaced. What a commit says of the log's segments it
/// says under the name, and the requests a server remembers are
/// remembered under it ([`crate::seen::seed`]): under another one a start
/// would find no segment committed, read again those that are and whose
/// files are still in the log, and put their rows in the table a second
/// time; and a request sent again would not be known. So a name is made
/// only where there is none: the file is not there, which a link that
/// leads nowhere is not either, or it holds nothing and the log has no
/// segment, which is what a first making left that was cut short when a
/// name was still written into the file itself. A file that is there and
/// cannot be read, for whatever reason, is an error that names it. So is
/// one that reads and holds no name ([`is_name`]): nothing but zero
/// bytes, which are text to whoever reads them, a name cut short,
/// something typed wrong. Taken for the name, that would be another name
/// as much as a new one is. And so is a file that holds nothing while
/// the log has segments: the name they were written under is lost then,
/// by a making over a name that did not read, cut short, or by another
/// hand.
///
/// Requests remembered under a name that a file held before it held
/// nothing are not known under the name made over it: the line says so,
/// since nothing else would.
///
/// The name is written beside the file and put in its place by a rename,
/// once its bytes are synced: the file is not there, or holds a name
/// whole. What a stop before the rename leaves beside it is written over
/// by the next making and never read. And the name is in the directory
/// before a commit bears it: no commit bears a name that a loss of power
/// takes back.
fn name_of(wal_dir: &Path) -> Result<(String, Option<String>)> {
    let path = wal_dir.join("log-name");
    let unread = |why: String| anyhow::anyhow!("the name of the log could not be read from {}, and no new one is made in its place, under which the segments that are committed and still in the log would be read into the table a second time (the guide says how the name is found again): {why}", path.display());
    let mut over_nothing = false;
    match std::fs::read_to_string(&path) {
        Ok(kept) if !kept.trim().is_empty() => {
            if !is_name(kept.trim()) {
                return Err(unread(format!("the {} bytes it holds are no name, which is 32 characters of lower-case hexadecimal", kept.len())));
            }
            return Ok((kept.trim().to_string(), None));
        }
        Ok(_) => {
            if !segment_files(wal_dir)?.is_empty() {
                bail!("{} holds no name while segments are in the log: the name they were written under is lost, and no new one is made in its place, under which those of them that are committed would be read into the table a second time (the guide says how the name is found again)", path.display());
            }
            over_nothing = true;
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(unread(err.to_string())),
    }
    std::fs::create_dir_all(wal_dir).with_context(|| format!("create {}", wal_dir.display()))?;
    let name = uuid::Uuid::now_v7().simple().to_string();
    let new = wal_dir.join("log-name.new");
    let mut file = File::create(&new).with_context(|| format!("create {}", new.display()))?;
    file.write_all(name.as_bytes()).with_context(|| format!("write {}", new.display()))?;
    file.sync_all().with_context(|| format!("sync {}", new.display()))?;
    std::fs::rename(&new, &path).with_context(|| format!("rename {} to {}", new.display(), path.display()))?;
    // The name is in the directory before a commit bears it.
    File::open(wal_dir).and_then(|dir| dir.sync_all()).with_context(|| format!("sync {}", wal_dir.display()))?;
    let said = over_nothing.then(|| format!("{} held nothing, and the log has no segment: a name is made for the log, and what a server remembered of requests under a name that the file held before is not known under the new one", path.display()));
    Ok((name, said))
}

/// A server's hold on the directory of its log, for as long as it runs.
///
/// Two servers on one directory would each read the other's segments back
/// as an earlier run's, commit their rows a second time and delete the
/// files the other still writes. The hold is a lock of the kernel's
/// (`flock`), which goes when the process that has it ends, however it
/// ends: nothing is left to clear after a kill. It is on two things. On
/// the directory itself, where the file system gives a lock on one: that
/// is the log, whatever is done to the files in it. And on a file in the
/// directory, which says whose the hold is, and is what a file system
/// that machines share passes on to the other machines. The file's being
/// there says nothing; one that is deleted while a server runs leaves the
/// directory held where it can be, and where it cannot (the file alone was
/// the hold) leaves the next server a new file to take.
pub struct Held {
    _file: File,
    _dir: Option<File>,
}

/// The file in a log's directory that a server's hold is on, beside the
/// directory itself. It holds the number of the process that has it, for
/// the line another start prints.
const HELD_FILE: &str = "held";

/// Take the log's directory `wal_dir` for this process, before anything in
/// it is read, written or deleted. An error where another process has it.
/// `None`, with a line that says so, where the file system the directory is
/// on takes no such lock: the start goes on without the hold, as every
/// start did before there was one.
pub fn hold_dir(wal_dir: &Path) -> Result<Option<Held>> {
    std::fs::create_dir_all(wal_dir).with_context(|| format!("create {}", wal_dir.display()))?;
    let path = wal_dir.join(HELD_FILE);
    let taken = || {
        let by = std::fs::read_to_string(&path).ok().map(|said| said.trim().to_string()).filter(|said| !said.is_empty() && said.bytes().all(|b| b.is_ascii_digit()));
        anyhow::anyhow!(
            "another server holds the log in {}{}: two servers on one log would each read the other's requests back as an earlier run's and delete the files the other writes. Give each server a --wal-dir of its own",
            wal_dir.display(),
            by.map(|pid| format!(" (process {pid}, as that server counts processes)")).unwrap_or_default()
        )
    };
    // The directory first: a second server is refused by it whatever has
    // become of the file.
    let dir = File::open(wal_dir).with_context(|| format!("open {}", wal_dir.display()))?;
    let dir = match dir.try_lock() {
        Ok(()) => Some(dir),
        Err(std::fs::TryLockError::WouldBlock) => return Err(taken()),
        // No lock on a directory here: the file's is the hold.
        Err(std::fs::TryLockError::Error(_)) => None,
    };
    let mut file = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path).with_context(|| format!("open {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Err(taken()),
        Err(std::fs::TryLockError::Error(err)) if dir.is_none() => {
            eprintln!("the log's directory {} could not be held against a second server, and is used without that: {err}", wal_dir.display());
            return Ok(None);
        }
        // Held by the directory alone.
        Err(std::fs::TryLockError::Error(_)) => {}
    }
    // Not what the hold rests on: only what another start says of it.
    let _ = file.set_len(0).and_then(|()| file.write_all(format!("{}\n", std::process::id()).as_bytes()));
    Ok(Some(Held { _file: file, _dir: dir }))
}

/// A segment file's place in its log: its shard, and the start and the
/// number its name bears.
pub type SegmentName = (u32, u64, u64);

fn segment_name(path: &Path) -> Option<SegmentName> {
    let shard = path.parent()?.file_name()?.to_str()?.strip_prefix("shard-")?.parse().ok()?;
    let (boot, id) = path.file_stem()?.to_str()?.split_once('-')?;
    Some((shard, boot.parse().ok()?, id.parse().ok()?))
}

/// What a commit says of the log segments whose rows it puts in the table:
/// the time, then for each shard and start the numbers of the segments, runs
/// of them as `first-last`. A server that stops between a commit and letting
/// go of the segments behind it finds them named here when it starts, and
/// does not read their rows into the table a second time.
pub fn record(unix_ms: u64, paths: impl IntoIterator<Item = PathBuf>) -> String {
    let mut segments: Vec<SegmentName> = paths.into_iter().filter_map(|path| segment_name(&path)).collect();
    segments.sort_unstable();
    segments.dedup();
    let mut out = format!("{unix_ms}|");
    let mut group: Option<(u32, u64)> = None;
    let mut at = 0;
    while at < segments.len() {
        let (shard, boot, first) = segments[at];
        let mut last = first;
        while at + 1 < segments.len() && segments[at + 1] == (shard, boot, last + 1) {
            last += 1;
            at += 1;
        }
        at += 1;
        if group == Some((shard, boot)) {
            out.push(',');
        } else {
            if group.is_some() {
                out.push(';');
            }
            out.push_str(&format!("{shard}/{boot}:"));
            group = Some((shard, boot));
        }
        match first == last {
            true => out.push_str(&first.to_string()),
            false => out.push_str(&format!("{first}-{last}")),
        }
    }
    out
}

/// The segments a [`record`] names. What cannot be read names none: its
/// segments are then read again, which loses no row.
pub fn recorded(record: &str) -> HashSet<SegmentName> {
    let mut segments = HashSet::new();
    let groups = record.split_once('|').map_or("", |(_, groups)| groups);
    for group in groups.split(';') {
        let Some((shard, rest)) = group.split_once('/') else { continue };
        let Some((boot, runs)) = rest.split_once(':') else { continue };
        let (Ok(shard), Ok(boot)) = (shard.parse::<u32>(), boot.parse::<u64>()) else { continue };
        for run in runs.split(',') {
            let (first, last) = run.split_once('-').unwrap_or((run, run));
            let (Ok(first), Ok(last)) = (first.parse::<u64>(), last.parse::<u64>()) else { continue };
            // One commit's segments: a run is never long.
            segments.extend((first..=last.min(first.saturating_add(1 << 20))).map(|id| (shard, boot, id)));
        }
    }
    segments
}

/// Make the removal of these segment files last: their directories are
/// synced. Until then a machine that stops may show them again when it
/// starts, and by then a later commit's record no longer names them.
/// Returns the directories that could not be synced. One that is not there
/// has no file to show.
fn sync_dirs(paths: &[PathBuf]) -> HashSet<PathBuf> {
    let dirs: HashSet<&Path> = paths.iter().filter_map(|path| path.parent()).collect();
    let mut unsynced = HashSet::new();
    for dir in dirs {
        match File::open(dir).and_then(|dir| dir.sync_all()) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                eprintln!("sync {}: {err}", dir.display());
                unsynced.insert(dir.to_path_buf());
            }
        }
    }
    unsynced
}

/// One whole frame of a segment file.
struct Frame {
    encoding: Encoding,
    /// Where its body lies in the file.
    body: std::ops::Range<usize>,
    /// What its request is remembered by, if the server that wrote it
    /// remembered requests.
    key: Option<Key>,
    /// It was found by looking, after bytes of the file that are no frame,
    /// and not reached frame after frame from the file's first byte. What
    /// is reached so is the server's own writing. What is found may lie
    /// in bytes a sender chose, the body of a request that was damaged,
    /// and is held to what a server holds a sender to ([`Most`]).
    found: bool,
}

/// The most a server holds a request to, for a start that reads a log it
/// cannot follow frame after frame. A start is told less or more than the
/// run that wrote the log was; so each is the greater of what this server
/// is told and [`Most::WRITTEN_DOWN`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Most {
    /// The longest body a server logs: a request as it arrived, or as the
    /// server compressed it, which is no longer.
    pub logged: usize,
    /// The most a request decompresses to.
    pub inflated: usize,
    /// The most rows a request has. What a row takes of a server's memory
    /// is not bounded by the bytes of its request.
    pub rows: u64,
    /// The most the requests found in one file hold together,
    /// decompressed, those a start refuses with those it reads back: what
    /// a server lets the requests of a file come to before it begins
    /// another (`--segment-mb`), and one request more. Their rows
    /// together are held to those of two requests
    /// ([`Most::rows_together`]), as a server begins another file at the
    /// rows of one. What a server wrote into a file is bounded so by the
    /// server; what is found in a file, and what a start decompresses of
    /// it, is bounded by nothing but this.
    pub together: usize,
}

impl Most {
    /// 1 GiB: what the bounds of a found frame are no less than, whatever
    /// the server is told. A server takes 256 MiB decompressed at the most
    /// unless told otherwise, and bodies of 10 MiB.
    pub const WRITTEN_DOWN: usize = 1 << 30;
    /// 1,048,576 rows: what a server takes in one request unless told
    /// otherwise, and what the rows of a found frame are held to at the
    /// least.
    pub const ROWS_WRITTEN_DOWN: u64 = 1 << 20;

    /// Of a server told `body` bytes for a body as it arrives, `inflated`
    /// for one decompressed, `message` for a gRPC message, either way,
    /// `rows` rows a request, and `segment` bytes for the requests of one
    /// file.
    pub fn of(body: usize, inflated: usize, message: usize, rows: u64, segment: usize) -> Most {
        let inflated = inflated.max(body).max(message).max(Self::WRITTEN_DOWN);
        Most { logged: body.max(message).max(Self::WRITTEN_DOWN), inflated, rows: rows.max(Self::ROWS_WRITTEN_DOWN), together: inflated.saturating_add(segment) }
    }

    /// Of a server told nothing more than is written down.
    pub fn written_down() -> Most {
        Most::of(0, 0, 0, 0, 0)
    }

    /// The most rows the requests found in one file have together.
    pub fn rows_together(&self) -> u64 {
        self.rows.saturating_mul(2)
    }
}

/// What the bytes at one place in a segment's file say of a frame.
enum Said {
    /// A frame's header, and all of the frame it speaks of is in the file:
    /// whether its checksum holds is still to be seen.
    Within {
        encoding: Encoding,
        body: std::ops::Range<usize>,
        /// Where the frame ends, its key with it.
        whole: usize,
        crc: u32,
        keyed: bool,
    },
    /// A frame's header whose frame would end past the file's end, or the
    /// beginning of a header that is not all there.
    CutShort,
    /// No frame's header: a length of nothing, or a byte that names no
    /// encoding.
    Nothing,
}

/// What the bytes at `pos` say of a frame, with nothing of the frame read
/// and nothing built: a file is looked through with this at every byte
/// ([`next_whole`]). A frame of no bytes is none: a request of no rows is
/// not logged, by this release or one before it, so bytes that are all
/// nothing, as a block of a file is that was never written, are no frames.
fn said_at(data: &[u8], pos: usize) -> Said {
    let rest = data.len().saturating_sub(pos);
    // Fewer bytes than say a length: the beginning of any header.
    if rest < 4 {
        return if rest == 0 { Said::Nothing } else { Said::CutShort };
    }
    let len = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
    if len == 0 {
        return Said::Nothing;
    }
    if rest < FRAME_HEADER {
        return Said::CutShort;
    }
    let keyed = data[pos + 8] & KEYED != 0;
    let Some(encoding) = Encoding::of_byte(data[pos + 8] & !KEYED) else { return Said::Nothing };
    let (start, end) = (pos + FRAME_HEADER, pos + FRAME_HEADER + len);
    let whole = end + if keyed { std::mem::size_of::<Key>() } else { 0 };
    if whole > data.len() {
        return Said::CutShort;
    }
    Said::Within { encoding, body: start..end, whole, crc: u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap()), keyed }
}

/// The frame that begins at `pos`, and where it ends, if the bytes there
/// are a whole one. `summed` counts the bytes a checksum was made of. A
/// checksum that does not hold is taken from `work`, as those of
/// [`next_whole`] are, and `Err` says that more was summed in vain than a
/// file is given: a header that says a frame as long as the rest of the
/// file costs a pass over the rest, at every place such a header stands.
fn frame_at(data: &[u8], pos: usize, work: &mut u64, summed: &mut u64) -> Result<Option<(Frame, usize)>, ()> {
    let Said::Within { encoding, body, whole, crc, keyed } = said_at(data, pos) else { return Ok(None) };
    let cost = (whole - body.start) as u64;
    *summed += cost;
    if crc32fast::hash(&data[body.start..whole]) != crc {
        if cost > *work {
            return Err(());
        }
        *work -= cost;
        return Ok(None);
    }
    let key = keyed.then(|| data[body.end..whole].try_into().expect("a key's bytes"));
    Ok(Some((Frame { encoding, body, key, found: false }, whole)))
}

/// Whether `body` begins as a request in `encoding` does: what a compressed
/// one begins with by its format, and a plain one with its first field, the
/// one field an export request of any signal has. It is asked only where a
/// frame is looked for after bytes that are none ([`next_whole`]), to keep
/// the checksums that takes few. What it misses there: a plain request
/// whose bytes begin with a field no export request has (anything but
/// `0x0a`), and a zstd request that begins with a skippable frame and not
/// with the frame of its data. Either is read where it follows a whole
/// frame. After bytes that are none it is not found: it is then part of
/// the damage a start says and leaves out, with what lies before it, and
/// the frames after it are found as they would be.
fn begins_as(encoding: Encoding, body: &[u8]) -> bool {
    match encoding {
        Encoding::Identity => body.first() == Some(&0x0a),
        Encoding::Gzip => body.starts_with(&[0x1f, 0x8b]),
        Encoding::Zstd => body.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]),
    }
}

/// The next whole frame that begins at or after `from`, where it begins
/// and where it ends, looked for at every byte: after bytes that are no
/// frame there is nothing else to say where one begins. `Err` when `work`
/// bytes had been checked and none was found: the checksum of every place
/// that could be a frame is a pass over the frame, and a file is not
/// looked through for ever. A place that could be none costs a few
/// comparisons and builds nothing ([`said_at`]); `summed` counts the bytes
/// a checksum was made of, the frame found among them once. A place that
/// says a body longer than `logged`, the longest a server logs, is none.
/// A frame is looked for where it begins before `written`, as far as the
/// file system wrote the file, and is whole or not by all the bytes of
/// `data` it speaks of ([`through`]).
fn next_whole(data: &[u8], written: usize, from: usize, logged: usize, work: &mut u64, summed: &mut u64) -> Result<Option<(usize, Frame, usize)>, ()> {
    for at in from..written {
        let Said::Within { encoding, body, whole, crc, keyed } = said_at(data, at) else { continue };
        if body.len() > logged || !begins_as(encoding, &data[body.clone()]) {
            continue;
        }
        let cost = (whole - body.start) as u64;
        if cost > *work {
            return Err(());
        }
        *work -= cost;
        *summed += cost;
        if crc32fast::hash(&data[body.start..whole]) == crc {
            let key = keyed.then(|| data[body.end..whole].try_into().expect("a key's bytes"));
            return Ok(Some((at, Frame { encoding, body, key, found: true }, whole)));
        }
    }
    Ok(None)
}

/// What a segment's file holds, read through from its beginning.
struct Through {
    /// Its whole frames, in the order they lie in.
    frames: Vec<Frame>,
    /// Bytes that are no frame with a whole frame after them: damage.
    damaged: Vec<std::ops::Range<usize>>,
    /// The first of [`Through::damaged`] begins where, with every frame
    /// before it following on the one before, a header says a frame that
    /// would end past the file's end. Damage to a frame's length leaves
    /// that, with the frames after it; and so does a server stopped in
    /// the middle of writing a frame whose body holds what reads as a
    /// whole frame, which the body's sender can bring about.
    reaches: bool,
    /// Where a frame cut short begins that the file ends in: a torn end,
    /// which is what a server stopped in the middle of a write leaves.
    /// Where every frame before it follows on the one before, from the
    /// file's first byte, that is all that is asked. After bytes that are
    /// no frame it is a torn end if no whole frame was found after it.
    torn: Option<usize>,
    /// Where bytes begin that run to the file's end with no whole frame
    /// among them and are no frame cut short: a frame all of whose bytes
    /// are there and whose checksum does not hold, or no frame's header at
    /// all. A stopped server leaves no such end.
    amiss: Option<usize>,
    /// The file was not looked through to its end from the place
    /// [`Through::torn`] or [`Through::amiss`] names: more had been summed
    /// in vain than a file is given. Whether a whole frame lies after
    /// that place is not known.
    unsure: bool,
    /// The bytes a checksum was made of in reading it: each whole frame's
    /// once, and those of the places looked at after bytes that are none.
    summed: u64,
    /// Where the file is read as ending: where its file system wrote it
    /// to, or where a whole frame that begins before that ends.
    ends: usize,
}

/// Read `data`, a segment's file, through. `written` is how far its file
/// system wrote it ([`written_of`]), all of it where that is not known:
/// the bytes after that read as nothing and were never written.
///
/// A server appends to a file and syncs it before it acknowledges, one
/// round of appends at a time, so everything acknowledged lies before the
/// last round written. What a server that is stopped in the middle of a
/// write leaves is at the file's end and is a frame cut short: a header
/// that is not all there, or one whose frame would end past the end of
/// the file. That is a torn end, where nothing whole lies after it.
///
/// Everything else that is no whole frame is another matter. Bytes with a
/// whole frame after them: a frame is written after the one before it, so
/// the bytes between were whole once, or belong to a round whose later
/// blocks reached the disk and whose earlier ones did not, which a machine
/// that loses power can leave. And bytes at the file's end that are no
/// frame cut short: a frame that is all there and whose checksum does not
/// hold, bytes that are no header, blocks of nothing. A stop of the server
/// leaves none of them, since what it had written is in the file in the
/// order it was written; they were whole once, or the machine lost power
/// while they were written. The two cannot be told apart from the file,
/// and the first may have been acknowledged: both are damage here.
///
/// A header that says a frame ending past the file's end is looked past
/// as other bytes are that are no frame, byte by byte ([`next_whole`]).
/// One bit changed in a frame's length makes such a header of it, at any
/// frame of a file, and the frames after it were acknowledged: a start
/// that took the header for the file's torn end would leave them out and
/// say nothing. So where a whole frame lies after such a header the bytes
/// between are damage ([`Through::reaches`]), and where none does it is
/// the torn end.
///
/// Whose bytes are looked into. A frame's body is its sender's bytes: a
/// request sent plain that does not compress is logged as it was sent,
/// and one its sender compressed as the sender compressed it. So the
/// frame a server was writing when it stopped may hold what passes for a
/// frame, checksum and all, if its sender put it there, and that reads
/// here as damage does: the file does not say which it is. What bounds
/// the harm is that every frame after bytes that are none, however it was
/// reached, is one that was found ([`Frame::found`]), read back under the
/// bounds a server holds a sender to and not under the trust its own
/// writing has; and that a sender who brings it about gets a start that
/// says damage, keeps the file and, told to stop at damage, stops.
///
/// Nor is a file ended inside a frame that is whole. A frame may end in
/// bytes of nothing, and where a file was copied with its blocks of
/// nothing left out, or lies on a file system that keeps none, the frame's
/// last bytes read as never written. So a frame is whole or not by all
/// the bytes it speaks of, those after `written` too, and the file is
/// read as ending after it ([`Through::ends`]); `written` says only how
/// what follows the last whole frame is read.
///
/// What this does not find: a length changed by damage in the last frame
/// of a file, or in one after which no frame is whole, reads as the frame
/// cut short that a file ends in. And a length greater than any body a
/// server logs (`logged`) is no header of the server's, and no torn end
/// where nothing whole follows it.
fn through(data: &[u8], written: usize, logged: usize) -> Through {
    // Sixteen passes over the file and a little: a file of frames costs
    // none of it.
    through_within(data, written, logged, 16 * data.len() as u64 + (64 << 20))
}

/// [`through`], with `work` bytes at the most summed in vain: in looking
/// for a whole frame after bytes that are none, and at headers whose
/// frame's checksum does not hold.
fn through_within(data: &[u8], written: usize, logged: usize, mut work: u64) -> Through {
    let mut read = Through { frames: Vec::new(), damaged: Vec::new(), reaches: false, torn: None, amiss: None, unsure: false, summed: 0, ends: written };
    // The file as far as it was written: what follows its last whole
    // frame is read by this.
    let wrote = &data[..written];
    let mut pos = 0usize;
    loop {
        // Frame after frame. One that follows bytes that were none is found, as all after it are.
        let followed = loop {
            if pos >= written {
                break true;
            }
            match frame_at(data, pos, &mut work, &mut read.summed) {
                Ok(Some((frame, end))) => {
                    read.frames.push(Frame { found: !read.damaged.is_empty(), ..frame });
                    pos = end;
                }
                Ok(None) => break true,
                Err(()) => break false,
            }
        };
        if pos >= written {
            // At the end of what was written, or past it with a frame
            // that is whole by bytes that were not.
            read.ends = pos;
            return read;
        }
        // A header's length, where four bytes of one are there, and
        // whether it is one no server logs.
        let said = said_at(wrote, pos);
        let longer = written - pos >= 4 && u32::from_le_bytes(wrote[pos..pos + 4].try_into().unwrap()) as usize > logged;
        let cut_short = matches!(said, Said::CutShort) && !longer;
        if !followed {
            // More was summed in vain than a file is given, here.
            (read.amiss, read.unsure) = (Some(pos), true);
            return read;
        }
        match next_whole(data, written, pos + 1, logged, &mut work, &mut read.summed) {
            // Found by its checksum, which is not made a second time.
            Ok(Some((next, frame, end))) => {
                read.reaches |= cut_short && read.damaged.is_empty();
                read.damaged.push(pos..next);
                read.frames.push(frame);
                pos = end;
            }
            // No whole frame after them, as far as was looked.
            found => {
                if cut_short {
                    read.torn = Some(pos);
                } else {
                    read.amiss = Some(pos);
                }
                read.unsure = found.is_err();
                return read;
            }
        }
    }
}

/// What the requests found in one file hold together, as far as a start
/// has asked them ([`request_of`]).
#[derive(Default)]
struct Together {
    /// What was made of them, decompressed: of each that was asked,
    /// whether it read back or was refused ([`inflate_back_made`]).
    bytes: usize,
    /// The rows of those that read back.
    rows: u64,
    /// One was left out for what they hold together: so are those after it.
    full: bool,
}

/// Why a found request is left out for what the found requests of its
/// file hold together ([`Most::together`]).
const TOGETHER: &str = "with the requests found before it in this file, read back or not, it holds more than the requests of one file do";

/// How many of a kind a start says each by its own words, of one file:
/// the stretches of bytes that are no whole request, and the requests
/// that are whole and do not read back. Those after them are said in one
/// count for each thing said of them, with where they begin and their
/// bytes in the file. Their number is bounded by nothing but the file, a
/// sender's bytes can hold a million of either in one request, and all
/// that is said of a file is one line: with words for each, a start had
/// printed over a hundred MiB of a file of 10 MiB, and held three times
/// that to put the line together.
pub(crate) const SAID_EACH: usize = 8;

#[cfg(test)]
thread_local! {
    /// For the tests, of the found requests a start asks on this thread
    /// ([`request_of`]): what is done before each is decompressed, and
    /// what was made of them all, decompressed, whatever came of each.
    static FOUND_ASKED: std::cell::RefCell<(Option<Box<dyn Fn()>>, usize)> = const { std::cell::RefCell::new((None, 0)) };
}

/// Why a request that is whole does not read back, and its rows where they
/// were counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Unread {
    why: &'static str,
    rows: u64,
}

impl From<&'static str> for Unread {
    fn from(why: &'static str) -> Unread {
        Unread { why, rows: 0 }
    }
}

/// A request read back.
struct Request {
    payload: Bytes,
    rows: u64,
    /// It is the first gzip member of a body whose whole is no request, or
    /// those before one that is broken, and this is left out.
    after: Option<After>,
}

impl Request {
    /// It is the first member of a body with so many `rows` in all: nought
    /// where they could not be counted.
    fn alone(mut self, rows: u64) -> Request {
        if let Some(after) = &mut self.after {
            after.rows = rows.checked_sub(self.rows).filter(|rows| *rows > 0);
        }
        self
    }
}

/// What stands in a body after what is replayed of it: its bytes, and its
/// rows where they could be counted.
struct After {
    bytes: usize,
    rows: Option<u64>,
}

/// The rows of a request read back, as `shape` counts them; or why it is
/// not replayed. One whose rows are more than a table takes of one request
/// ([`crate::room::too_large`]) is in no log this release writes, and one an
/// earlier release took and could store is measured to be none. It is left
/// out as what cannot be read is, so that the start says so, counts it and
/// keeps the file, and every other request is replayed.
fn rows_of(payload: &[u8], shape: crate::batch::Shape) -> Result<u64, Unread> {
    let counted = shape.count(payload).map_err(|_| "its rows cannot be counted")?;
    match !crate::room::plain(shape, &counted, crate::room::ROW_BYTES) && crate::room::too_large(shape, payload, crate::room::ROW_BYTES).is_some() {
        true => Err(Unread { why: "its rows are larger than a table takes of one request", rows: counted.rows }),
        false => Ok(counted.rows),
    }
}

/// The request a whole frame of `data` holds, as a start reads it back:
/// its payload and how many rows that is ([`rows_of`]). `Err`
/// says why it does not read back. The frame is whole by its checksum, so
/// it was written whole, by a server that had counted its rows: one that
/// does not read back is no torn write.
///
/// A gzip body may be several members, of which 1.0.1 and earlier took the
/// first, and told the sender that all of it was stored. This release takes
/// all of them and logs them as one, or refuses the body: so several in a log
/// are an earlier release's. Where the whole is a request as this server
/// takes one, within `most`, every member is replayed, which is more than
/// that release would have stored of it and what its sender was told. Where
/// it is none the first member is replayed alone, as that release would have,
/// and what comes after it is counted and said ([`After`]). So is a member
/// that is broken, after the others are replayed.
///
/// A frame reached frame after frame from the file's first byte is the
/// server's own writing, and is otherwise read back with no bound of this
/// start's ([`RECOVER_LIMIT`]). One that was found after bytes that are none
/// ([`Frame::found`]) may lie in bytes a sender chose, and is held to what
/// a server holds a sender to (`most`), in its bytes decompressed and in
/// its rows: a request no server took is none to replay. And the found
/// requests of one file are held together to what a server lets one file
/// come to (`held`, [`Most::together`]): a sender's bytes can hold
/// hundreds of frames that each decompress to the most one request may,
/// and a start holds every request of a file at once. What is taken of
/// that room is what was made of each in the asking, whatever came of it
/// ([`inflate_back_made`]): one that is decompressed and then refused,
/// for its rows or as too large, takes what one that reads back takes.
/// Were it only those that read back, a file of frames that are each
/// refused had a start decompress hundreds of times what a file holds,
/// one after another, and hold none of it. One refused by what it says
/// of itself, before any of it is decompressed, takes nothing. One that
/// says what it holds, within what it may, and then breaks takes what it
/// says, whether or not that much was made of it. The first
/// that would pass the room is left out, and every found request after
/// it, read back or not: the frames of a file are to be asked in their
/// order, with one `held` for the file. So a start decompresses of the
/// found requests of one file no more than [`Most::together`], and a
/// byte where the last it asked said nothing of its size. Either way
/// what the bytes say of themselves sizes nothing that cannot be refused
/// ([`crate::wire::inflate_back`]).
fn request_of(data: &Bytes, frame: &Frame, shape: crate::batch::Shape, most: &Most, held: &mut Together) -> Result<Request, Unread> {
    let body = data.slice(frame.body.clone());
    if !frame.found {
        let read = |(payload, bytes): (Bytes, usize)| rows_of(&payload, shape).map(|rows| Request { payload, rows, after: (bytes > 0).then_some(After { bytes, rows: None }) });
        return match inflate_back_made(frame.encoding, body.clone(), most.inflated, &mut 0) {
            Ok(members) => {
                let whole = read(members);
                let rows = whole.as_ref().map_or_else(|unread| unread.rows, |whole| whole.rows);
                if whole.is_err() || rows > most.rows {
                    if let Some(first) = first_member_back(frame.encoding, &body, RECOVER_LIMIT, &mut 0) {
                        return read(first).map(|first| first.alone(rows));
                    }
                }
                // Within what this server takes, or all there is of it,
                // which one that was told more took.
                whole
            }
            Err(_) => match first_member_back(frame.encoding, &body, RECOVER_LIMIT, &mut 0) {
                Some(first) => read(first),
                None => read(inflate_back_made(frame.encoding, body, RECOVER_LIMIT, &mut 0).map_err(|_| "it does not decompress")?),
            },
        };
    }
    if held.full {
        return Err(TOGETHER.into());
    }
    #[cfg(test)]
    FOUND_ASKED.with(|asked| {
        if let Some(before) = &asked.borrow().0 {
            before()
        }
    });
    let room = most.together.saturating_sub(held.bytes);
    // What is made of this one is taken of the file's room before
    // anything else is asked of it: whatever comes of it.
    let mut made = 0;
    let asked = inflate_back_made(frame.encoding, body.clone(), most.inflated.min(room), &mut made);
    let request = |(payload, bytes): (Bytes, usize)| match rows_of(&payload, shape) {
        Ok(rows) if rows > most.rows => Err(Unread { why: "it has more rows than any request a server takes", rows }),
        Ok(rows) => Ok(Request { payload, rows, after: (bytes > 0).then_some(After { bytes, rows: None }) }),
        Err(why) => Err(why),
    };
    let whole = match asked {
        Ok(members) => request(members),
        Err(InflateError::TooLarge) if room < most.inflated => Err(TOGETHER.into()),
        Err(InflateError::TooLarge) => Err("it is larger than any request a server takes".into()),
        Err(_) => Err("it does not decompress".into()),
    };
    let read = match whole {
        // Of one that said it was no more than a request may be.
        Err(ref unread) if made > 0 => match first_member_back(frame.encoding, &body, most.inflated.min(room.saturating_sub(made)), &mut made) {
            Some(first) => request(first).map(|first| first.alone(unread.rows)),
            None => whole,
        },
        _ => whole,
    };
    // Larger than the room there is left, where that is less than one
    // request may be.
    held.full = read.as_ref().is_err_and(|unread| unread.why == TOGETHER);
    held.bytes = held.bytes.saturating_add(made);
    #[cfg(test)]
    FOUND_ASKED.with(|asked| asked.borrow_mut().1 += made);
    let read = read?;
    if held.rows.saturating_add(read.rows) > most.rows_together() {
        held.full = true;
        return Err(TOGETHER.into());
    }
    held.rows += read.rows;
    Ok(read)
}

/// The file at `path` and its bytes as they read, with how far its file
/// system wrote it or why that is not known ([`written_of`]).
fn bytes_of(path: &Path) -> std::io::Result<(File, Bytes, std::result::Result<usize, String>)> {
    let mut file = File::open(path)?;
    let mut found = Vec::new();
    std::io::Read::read_to_end(&mut file, &mut found)?;
    let written = written_of(&file, path, &found);
    Ok((file, Bytes::from(found), written))
}

/// A directory of a log that could not be listed, or something in one
/// that could not be looked at: which, and the error. That is not a
/// directory that holds nothing: rows may be left in the log there, and
/// what finds it so fails, the reading of what a log has left
/// ([`segment_files`]) as the server's look at the logs of its tables.
/// It is no table's own reason but the volume's, as far as anybody can
/// tell, and a look that comes later lists again.
#[derive(Debug)]
pub(crate) struct NotListed(pub(crate) String);

impl std::fmt::Display for NotListed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotListed {}

/// The files of the segments under `wal_dir`, the directory of one log:
/// those named `.wal` in the directories of its shards, in no order.
/// Only what is not there holds nothing: the log's directory where there
/// is none, and a shard's that was taken away since it was listed, which
/// is also what the system says of a link that leads nowhere. A
/// directory that cannot be listed, or a shard's that cannot be looked
/// at, is an error that names it ([`NotListed`]): rows may be under it,
/// and taken for nothing they would stay in the log, unread, behind a
/// server that says it has read its log.
fn segment_files(wal_dir: &Path) -> Result<Vec<PathBuf>, NotListed> {
    use std::io::ErrorKind::NotFound;
    let not_listed = |dir: &Path, err: std::io::Error| NotListed(format!("the directory {} of the log could not be listed: {err}", dir.display()));
    let mut paths: Vec<PathBuf> = Vec::new();
    let shard_dirs = match std::fs::read_dir(wal_dir) {
        Ok(shard_dirs) => shard_dirs,
        Err(err) if err.kind() == NotFound => return Ok(paths),
        Err(err) => return Err(not_listed(wal_dir, err)),
    };
    for shard_dir in shard_dirs {
        let shard_dir = shard_dir.map_err(|err| not_listed(wal_dir, err))?.path();
        // The damaged files a start kept ([`DAMAGED_DIR`]) are no shard's
        // segments, whatever they are named: they are never replayed, and
        // never deleted.
        if shard_dir.file_name().is_some_and(|name| name == DAMAGED_DIR) {
            continue;
        }
        match std::fs::metadata(&shard_dir) {
            Ok(of) if of.is_dir() => {}
            // No directory, or not there.
            Ok(_) => continue,
            Err(err) if err.kind() == NotFound => continue,
            Err(err) => return Err(NotListed(format!("{} in the log could not be looked at: {err}", shard_dir.display()))),
        }
        let entries = match std::fs::read_dir(&shard_dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == NotFound => continue,
            Err(err) => return Err(not_listed(&shard_dir, err)),
        };
        for entry in entries {
            let path = entry.map_err(|err| not_listed(&shard_dir, err))?.path();
            // A segment is a file: a directory of that name is none (the
            // log of a table named `wal`, beside the logs of the others).
            if path.extension().is_some_and(|e| e == "wal") && !path.is_dir() {
                paths.push(path);
            }
        }
    }
    Ok(paths)
}

/// The segment files left under `wal_dir` by an earlier run, oldest first
/// in each shard. A segment among `committed` is in the table already
/// ([`record`]): its file is deleted and is not among them, once the keys
/// its requests are remembered by are kept beside the log
/// ([`crate::seen::keep`]), which the server that stopped had not done or
/// the file would be gone. The keys kept are those of the requests that
/// read back as `shape`'s ([`request_of`]): one that does not was left out
/// by the start that replayed the file ([`read_back`]), its rows are not in
/// the table, and its sender, sending it again, is not to be told it was
/// taken. Returns the files to replay, each synced, and how many were let
/// go so.
pub fn left(wal_dir: &Path, shape: crate::batch::Shape, committed: &HashSet<SegmentName>, most: &Most) -> Result<(Vec<PathBuf>, usize)> {
    // Only what is not there holds nothing: a directory of the log that
    // cannot be listed fails the start, or the opening of the table, and
    // is named ([`segment_files`]).
    let mut paths = segment_files(wal_dir)?;
    paths.sort();
    let mut gone: Vec<PathBuf> = Vec::new();
    paths.retain(|path| {
        let committed = segment_name(path).is_some_and(|name| committed.contains(&name));
        if committed {
            gone.push(path.clone());
        }
        !committed
    });
    let mut keys: Vec<Key> = Vec::new();
    for path in &gone {
        // One that cannot be read is let go all the same: its rows are in the table.
        if let Ok((_, data, written)) = bytes_of(path) {
            // Read as the start that replayed it read it ([`read_back`]):
            // the same frames, in their order, under the same bounds, a
            // found one that is refused taking of the file's room here
            // what it took there.
            let mut held = Together::default();
            for frame in through(&data, written.unwrap_or(data.len()), most.logged).frames {
                // One that was followed and has no key says nothing here,
                // and is not decompressed to be asked.
                if (frame.key.is_some() || frame.found) && request_of(&data, &frame, shape, most, &mut held).is_ok() {
                    keys.extend(frame.key);
                }
            }
        }
    }
    crate::seen::keep(&gone, &keys)?;
    for path in &gone {
        std::fs::remove_file(path).with_context(|| format!("remove {}", path.display()))?;
    }
    // Deleted for good, or the start stops: nothing of this run would name
    // one that a machine that stops showed again.
    if let Some(dir) = sync_dirs(&gone).into_iter().next() {
        bail!("sync {} after the files of committed segments were deleted from it", dir.display());
    }
    // What is replayed is committed, and nothing is committed that the log
    // does not hold: a file whose writer was killed before its sync is read
    // back from memory, and is synced here, with the directory that names
    // it, before any of it is replayed. One that cannot be synced stops the
    // start, as one that cannot be read does.
    for path in &paths {
        File::open(path).and_then(|file| file.sync_data()).with_context(|| format!("sync {}", path.display()))?;
    }
    if let Some(dir) = sync_dirs(&paths).into_iter().next() {
        bail!("sync {} before its segments are replayed", dir.display());
    }
    Ok((paths, gone.len()))
}

/// Under a server's log directory: the damaged files a start replayed what
/// it could of, each kept as it was found ([`keep_damaged`]). No segment is
/// looked for there ([`left`]), and a server deletes nothing there: it is
/// for whoever runs the server to look at and to clear.
pub const DAMAGED_DIR: &str = "damaged";

/// What a start does at damage in its log ([`read_back`]).
#[derive(Clone, Debug)]
pub struct AtDamage {
    /// Stop there and say where, with nothing of that file replayed and
    /// the file left as it was found (`--wal-stop-at-damage`). Otherwise
    /// the file is kept as it was found and every request of it that can
    /// be read is replayed.
    pub stop: bool,
    /// The server's log directory (`--wal-dir`), which the logs of its
    /// tables are under: [`DAMAGED_DIR`] is in it.
    pub root: PathBuf,
    /// What a frame that was found, and not followed, is held to.
    pub most: Most,
}

/// What a start found damaged in one file of its log, left out, and went on
/// without.
#[derive(Debug)]
pub struct Damage {
    /// The file.
    pub path: PathBuf,
    /// Each stretch of bytes left out and what it is, in the words of the
    /// line a start prints.
    pub what: Vec<String>,
    /// How many bytes that is.
    pub bytes: u64,
    /// The rows of those requests among them that could be counted.
    pub rows: u64,
    /// Where the file is kept as it was found, or why it could not be.
    pub kept: Result<PathBuf, String>,
    /// The file could not be kept and held no request that reads back: it
    /// is left in the log as it is, for the next start to find again.
    pub stays: bool,
}

impl Damage {
    /// The line a start prints of it.
    pub fn said(&self, root: &Path) -> String {
        let kept = match &self.kept {
            Ok(kept) => format!(
                "The file is kept as it was found at {}, for whoever runs this server to look at and to delete: the server never deletes it",
                kept.display()
            ),
            Err(why) if self.stays => format!(
                "The file could not be kept under {} ({why}), and no request of it reads back: it is left where it is, and the next start finds it again",
                root.join(DAMAGED_DIR).display()
            ),
            Err(why) => format!(
                "The file could not be kept under {} ({why}): it is deleted, as every file of the log is, when the rows replayed from it are committed",
                root.join(DAMAGED_DIR).display()
            ),
        };
        let rows = if self.rows > 0 { format!(", with {} rows that could be counted,", self.rows) } else { String::new() };
        format!(
            "the log is damaged in {}: {}. Those {} bytes{rows} were left out and every request of the file that can be read was replayed: a request in them may have been acknowledged, and is not in the table. {kept}. (A server told --wal-stop-at-damage stops at such a file.)",
            self.path.display(),
            self.what.join("; "),
            self.bytes
        )
    }
}

/// Keep the damaged file at `path` as it is, under [`DAMAGED_DIR`] in the
/// server's log directory `root`, before anything of it is replayed.
///
/// It is the same file under a second name where the file system gives
/// one (a hard link: it takes no room, and stays when the log lets go of
/// the first name), and a copy where it does not. The name is the file's
/// path under `root` with `+` for each step, so no two files of the log,
/// of any table or thread, have the same one, and it ends in `.kept`:
/// nothing that looks for segments by their names takes it for one, in
/// this release or an earlier one. A file kept before, by a start that
/// stopped before the file's rows were committed, is left as it is.
fn keep_damaged(root: &Path, path: &Path) -> Result<PathBuf> {
    keep_damaged_as(root, path, true)
}

/// [`keep_damaged`], as a second name for the file (`link`) or as a copy.
fn keep_damaged_as(root: &Path, path: &Path, link: bool) -> Result<PathBuf> {
    use std::os::unix::fs::MetadataExt;
    let dir = root.join(DAMAGED_DIR);
    let made = !dir.exists();
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    let step = |step: &std::ffi::OsStr| step.to_string_lossy().replace('%', "%25").replace('+', "%2B");
    let steps: Vec<String> = match path.strip_prefix(root) {
        Ok(under) if under.components().count() > 0 => under.components().map(|part| step(part.as_os_str())).collect(),
        _ => path.file_name().map(step).into_iter().collect(),
    };
    let stem = steps.join("+");
    let found = std::fs::metadata(path).with_context(|| format!("read {}", path.display()))?;
    let mut n = 0u32;
    let kept = loop {
        let kept = dir.join(match n {
            0 => format!("{stem}.kept"),
            n => format!("{stem}.{n}.kept"),
        });
        match std::fs::metadata(&kept) {
            // Kept by an earlier start: the same file, or a copy of it.
            Ok(there) if (there.dev(), there.ino()) == (found.dev(), found.ino()) => return Ok(kept),
            Ok(there) if there.len() == found.len() && std::fs::read(&kept).ok() == std::fs::read(path).ok() => return Ok(kept),
            // Another file had that name: it is not written over.
            Ok(_) => n += 1,
            Err(_) => break kept,
        }
    };
    if !link || std::fs::hard_link(path, &kept).is_err() {
        // Whole and synced before it has its name.
        let copying = dir.join(format!(".{stem}.copying"));
        std::fs::copy(path, &copying)
            .and_then(|_| File::open(&copying)?.sync_all())
            .and_then(|()| std::fs::rename(&copying, &kept))
            .with_context(|| format!("copy {} to {}", path.display(), kept.display()))?;
    }
    File::open(&dir).and_then(|dir| dir.sync_all()).with_context(|| format!("sync {}", dir.display()))?;
    if made {
        File::open(root).and_then(|root| root.sync_all()).with_context(|| format!("sync {}", root.display()))?;
    }
    Ok(kept)
}

/// The bytes of the files kept under [`DAMAGED_DIR`] in the server's log
/// directory `root`: what earlier starts and this one found damaged, and
/// nobody has cleared yet. Those a start kept, by their names
/// ([`keep_damaged`]): not what somebody put beside them, and not a copy
/// that was never finished ([`clear_copies`]).
pub fn damaged_kept_bytes(root: &Path) -> u64 {
    let Ok(kept) = std::fs::read_dir(root.join(DAMAGED_DIR)) else { return 0 };
    kept.flatten()
        .filter(|file| file.file_name().to_string_lossy().ends_with(".kept"))
        .filter_map(|file| file.metadata().ok())
        .filter(|file| file.is_file())
        .map(|file| file.len())
        .sum()
}

/// Delete what a server that was stopped in the middle of copying a
/// damaged file left under [`DAMAGED_DIR`] in `root` ([`keep_damaged`]): a
/// part of a copy, under the name a copy has until it is whole. For a
/// start, which has the directory to itself ([`hold_dir`]): the file it was
/// a copy of is in the log still, and is found and kept again.
pub fn clear_copies(root: &Path) {
    let Ok(kept) = std::fs::read_dir(root.join(DAMAGED_DIR)) else { return };
    for file in kept.flatten() {
        let name = file.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') && name.ends_with(".copying") {
            if let Err(err) = std::fs::remove_file(file.path()) {
                eprintln!("remove {}, part of a copy of a damaged file that was never finished: {err}", file.path().display());
            }
        }
    }
}

/// What stops a start at a log it does not replay ([`read_back`]): damage,
/// and where. An error of a kind of its own, so that a server that reads a
/// table's log later than its start knows a log that will be no better the
/// next time it is read from one that could not be read just now.
#[derive(Debug)]
pub struct Damaged(String);

impl std::fmt::Display for Damaged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Damaged {}

/// Where the bytes a file system wrote of a file end: the offset from
/// which every byte to the file's end lies in extents it never wrote
/// (marked unwritten), or in none. The file's length, `len`, where it has
/// no such bytes. `Err` says why the file system could not be asked.
///
/// A file comes to end so by a loss of power in the middle of a write, on
/// a file system that sets blocks aside for a file, and gives the file its
/// new length, before the bytes are on the disk: the blocks are the
/// file's, marked as never written, and read as nothing. ext4 does so as
/// its defaults have it. Such bytes are no part of what the server wrote,
/// and a start reads the file as if it ended before them ([`read_back`]).
///
/// What that rests on: a sync of a file returns only once its extents are
/// marked written on the disk, with their bytes, so a request that was
/// acknowledged under a synced log (`--wal-sync data`) lies in no extent
/// marked unwritten. A server told `--wal-sync none` has no such claim, as
/// it has none of any kind: it answers a request before the request is
/// written to the log at all, and a kill or a loss of power takes what it
/// had not written by then, acknowledged or not.
///
/// The file is synced as it is asked (`FIEMAP_FLAG_SYNC`; a start has
/// synced every file it reads before this as well, [`left`]). Until a
/// file's pages are written an extent may be marked unwritten while its
/// bytes wait in memory, and those read as the bytes they are.
///
/// It is asked with `FS_IOC_FIEMAP`, which is Linux's, and which not every
/// file system answers: NFS, a FUSE mount and tmpfs do not. Where it
/// cannot be asked nothing is taken as never written, and a file is read
/// as its bytes are.
#[cfg(target_os = "linux")]
fn written_until(file: &File, len: u64) -> std::result::Result<u64, String> {
    use std::os::fd::AsRawFd;
    // As linux/fs.h and linux/fiemap.h have them.
    const FS_IOC_FIEMAP: u64 = 0xC020_660B;
    const FIEMAP_FLAG_SYNC: u32 = 0x1;
    const FIEMAP_EXTENT_LAST: u32 = 0x1;
    const FIEMAP_EXTENT_UNWRITTEN: u32 = 0x800;
    const EXTENTS: usize = 32;
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct Extent {
        logical: u64,
        physical: u64,
        length: u64,
        reserved64: [u64; 2],
        flags: u32,
        reserved: [u32; 3],
    }
    #[repr(C)]
    struct Map {
        start: u64,
        length: u64,
        flags: u32,
        mapped: u32,
        count: u32,
        reserved: u32,
        extents: [Extent; EXTENTS],
    }
    const _: () = assert!(std::mem::size_of::<Extent>() == 56 && std::mem::size_of::<Map>() == 32 + 56 * EXTENTS);
    // The end of the last extent that was written, and where to ask from.
    let (mut until, mut start) = (0u64, 0u64);
    loop {
        let mut map = Map { start, length: u64::MAX - start, flags: FIEMAP_FLAG_SYNC, mapped: 0, count: EXTENTS as u32, reserved: 0, extents: [Extent::default(); EXTENTS] };
        // SAFETY: `map` is a `struct fiemap` with room after it for the
        // `count` extents it says it has, which is what the call fills
        // and all it writes to; the descriptor is that of an open file.
        if unsafe { libc::ioctl(file.as_raw_fd(), FS_IOC_FIEMAP as _, &mut map as *mut Map) } != 0 {
            return Err(format!("FIEMAP: {}", std::io::Error::last_os_error()));
        }
        let extents = &map.extents[..(map.mapped as usize).min(EXTENTS)];
        for extent in extents {
            if extent.flags & FIEMAP_EXTENT_UNWRITTEN == 0 {
                until = until.max(extent.logical.saturating_add(extent.length));
            }
        }
        match extents.last() {
            Some(last) if last.flags & FIEMAP_EXTENT_LAST == 0 => {
                let next = last.logical.saturating_add(last.length);
                if next <= start {
                    return Err("FIEMAP: the extents it gives do not go on".to_string());
                }
                start = next;
            }
            _ => return Ok(until.min(len)),
        }
    }
}

/// [`written_until`] where there is no asking: nothing is taken as never
/// written.
#[cfg(not(target_os = "linux"))]
fn written_until(_file: &File, _len: u64) -> std::result::Result<u64, String> {
    Err("this system has no FIEMAP to ask with".to_string())
}

/// Files whose file system does not say what it wrote of them, for the
/// tests of a start on one that cannot be asked.
#[cfg(test)]
pub(crate) static NOT_SAID: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

/// Where the file at `path`, read as `found`, ends as far as its file
/// system wrote it ([`written_until`]), or why that is not known. Not on
/// the file system's word alone: bytes it never wrote read as nothing, and
/// where what it calls never written reads as anything else it is taken
/// not to have said.
fn written_of(file: &File, path: &Path, found: &[u8]) -> std::result::Result<usize, String> {
    #[cfg(test)]
    if NOT_SAID.lock().expect("the files not said of").iter().any(|file| file == path) {
        return Err("made not to say".to_string());
    }
    let _ = path;
    let ends = written_until(file, found.len() as u64)? as usize;
    if found[ends..].iter().any(|&byte| byte != 0) {
        return Err(format!("it says the {} bytes from byte {ends} were never written, and they do not read as nothing", found.len() - ends));
    }
    Ok(ends)
}

/// The size of a block of the file system `file` is on, as the file
/// system gives it, and never more than 4,096 bytes: the fragment size of
/// `statvfs`, or its block size where it gives no fragment size. Some
/// file systems give there the size they like to be read and written in
/// (NFS, a megabyte) and not that of a block; and the bytes of a file
/// reach a disk a page at a time, which is 4,096 bytes on the machines
/// this runs on. A smaller figure only narrows what
/// [`length_without_bytes`] takes for a torn end, a larger one would widen
/// it: so 4,096 at the most. `None` where the file system does not say.
fn block_of(file: &File) -> Option<usize> {
    use std::os::fd::AsRawFd;
    // SAFETY: `of` is a statvfs for the call to fill, read only when the
    // call says it did; the descriptor is that of an open file.
    let mut of: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatvfs(file.as_raw_fd(), &mut of) } != 0 {
        return None;
    }
    let size = if of.f_frsize > 0 { of.f_frsize as u64 } else { of.f_bsize as u64 };
    (size > 0).then(|| size.min(4096) as usize)
}

/// Whether the bytes of `data` from `from` to its end are a length without
/// its bytes: what a loss of power leaves where a file system had put the
/// file's new length on the disk and not yet the bytes the length was for.
/// They are that where all of this holds:
///
/// - a whole request ends at `from`, the last of `frames`, and `from` is
///   not the first byte of a block of the file system, so the block holds
///   bytes of the file that were written before;
/// - every byte from there to the end is nothing;
/// - and they lie wholly inside that one block (`block` bytes).
///
/// What a torn end looks like is the file system's doing. xfs gives a file
/// its new length only once the write is done, and leaves none of these.
/// ext4 gives it at the write itself where an append ends inside a block
/// that is allocated and written already (`ext4_da_do_write_end` and
/// `ext4_da_should_update_i_disksize` in fs/ext4/inode.c, as read at
/// Linux 6.18): the length goes to the disk with the next commit of the
/// journal, which the sync of any other file brings on, and this file's
/// page is written later. Between the two the block's tail reads as the
/// nothing it was first written with. An append that needs a new block
/// gets its length when the block is set aside, and is told by the
/// file system itself ([`written_until`]).
///
/// It is asked of every file system, since it rests on nothing of ext4's:
/// a sync of a file returns only once its pages are written, so nothing
/// acknowledged under a synced log lies in bytes that never were,
/// whichever way a file system came to give the length first. A run of
/// nothing that begins at a block's first byte is not this: a whole block
/// that was never written is told by the file system where it can be
/// asked, and where it cannot, a block of nothing stays damage. That
/// keeps a block or a sector that a disk gave back as nothing from
/// reading as a loss of power.
///
/// What it gives up: a disk that loses a write it had said was done,
/// where that write filled out a block already partly written, leaves
/// just this, and the requests in it were acknowledged. Nothing in the
/// file's end tells the two apart.
fn length_without_bytes(data: &[u8], from: usize, frames: &[Frame], block: Option<usize>) -> bool {
    let Some(block) = block else { return false };
    frames.last().is_some_and(|last| last.body.end + last.key.map_or(0, |key| key.len()) == from)
        && from % block != 0
        && data.len() <= (from / block + 1) * block
        && data[from..].iter().all(|&byte| byte == 0)
}

/// What a start read back of one segment's file.
pub struct ReadBack {
    /// The segment to replay, if the file held a whole request.
    pub segment: Option<Segment>,
    /// The bytes of a request cut short at the file's end: a torn end,
    /// what a server stopped in the middle of a write leaves. Where the log
    /// is synced they were never acknowledged.
    pub torn: u64,
    /// The bytes at the file's end that its file system never wrote
    /// ([`written_until`]): what a loss of power in the middle of a write
    /// leaves, and no part of what the server wrote.
    pub unwritten: u64,
    /// The bytes of a length without its bytes ([`length_without_bytes`]):
    /// nothing, from the file's last whole request to its end, where a
    /// loss of power came after the file's new length was on the disk and
    /// before its bytes were.
    pub lengthened: u64,
    /// What of the file is damage, was left out, and the start went on
    /// without: the file is kept as it was found ([`keep_damaged`]).
    pub damage: Option<Damage>,
    /// The file held no whole request and was deleted.
    pub deleted: bool,
}

/// Read back one segment file an earlier run left, for replaying it: one at
/// a time, so a long log is never in memory whole.
///
/// The file is read as far as its file system wrote it ([`written_until`]:
/// bytes at its end that were never written are counted and are none of
/// the file's, but where a whole frame ends in them), and read through
/// ([`through`]). A torn end is left out and
/// counted: a request cut short at the file's end, or a length without its
/// bytes ([`length_without_bytes`]). Damage is another matter:
/// bytes that are no frame with a whole frame after them, bytes at the
/// file's end that are no frame cut short, or a frame whole by its
/// checksum that does not read back as a request. No stop of the server
/// leaves any of them, but for one: a request cut short that holds what
/// reads as a whole request, which is not told from a request whose
/// length damage changed and is said as that. What they held may have
/// been acknowledged, and stopping does not bring it back, while a server
/// that does not start takes nothing: so the start goes on. The file is
/// first kept as it was found ([`keep_damaged`]), before any request
/// found after damage is read back, then every whole frame of it is
/// replayed, those after the damage too, as far as the found ones
/// together stay within what one file holds ([`Most::together`]), and
/// what was left out is
/// given back to be said and counted ([`Damage`]). A server told to stop at
/// damage (`at.stop`, `--wal-stop-at-damage`) gets an error that says
/// where, with nothing of the file replayed and the file as it was found:
/// the files a start read before it are none of this function's, and were
/// replayed, or deleted where they held no whole request, as at any
/// start. `shape` says how the
/// rows of a request are counted. A file without one whole frame holds
/// nothing that can be replayed: it is deleted, and said to be. Where what
/// it holds is damage it is kept first as any damaged file is, and is not
/// deleted where it could not be kept.
pub fn read_back(path: &Path, shape: crate::batch::Shape, at: &AtDamage) -> Result<ReadBack> {
    #[cfg(test)]
    if UNREADABLE.lock().expect("the files made unreadable").iter().any(|file| file == path) {
        bail!("read {}: made to fail", path.display());
    }
    let go_on = || {
        format!(
            "Nothing of this file was replayed, and it is as it was found, neither kept elsewhere nor deleted: the server stops here as it was told (--wal-stop-at-damage). The files of the log read before it were read back as at any start. Started without that, the server keeps the file as it is under {}, replays every request of it that can be read, and says what it left out",
            at.root.join(DAMAGED_DIR).display()
        )
    };
    let (file, found, written) = bytes_of(path).with_context(|| format!("read {}", path.display()))?;
    let (written, not_said) = match written {
        Ok(ends) => (ends, None),
        Err(why) => (found.len(), Some(why)),
    };
    let read = through(&found, written, at.most.logged);
    // The bytes at the file's end that its file system never wrote are no
    // part of it: the file is read as ending before them, and never
    // inside a request that is whole.
    let data = found.slice(..read.ends);
    let unwritten = (found.len() - data.len()) as u64;
    // Nor is a length without its bytes damage: the end no stop leaves,
    // where it is that.
    let lengthened = match read.amiss {
        Some(from) if !read.unsure && read.damaged.is_empty() && length_without_bytes(&data, from, &read.frames, block_of(&file)) => (data.len() - from) as u64,
        _ => 0,
    };
    let amiss_at = if lengthened > 0 { None } else { read.amiss };
    // The first of them where a header says a request that would end past
    // the file's end: said in words of its own.
    let reaches = |gap: &std::ops::Range<usize>| read.reaches && read.damaged.first() == Some(gap);
    let gap = |gap: &std::ops::Range<usize>| {
        if reaches(gap) {
            format!("the {} bytes from byte {} begin as a request that would end past the file's end, and a whole request lies after its beginning, at byte {}", gap.len(), gap.start, gap.end)
        } else {
            format!("the {} bytes from byte {} are no whole request, and a whole request lies after them, at byte {}", gap.len(), gap.start, gap.end)
        }
    };
    const REACHES_IS: &str = "Either damage changed the length of the request that begins there, which was acknowledged then, as were the requests after it, found here; or the server stopped in the middle of writing a request that holds what reads as a whole request, which whoever sends a request can bring about, and then nobody was acknowledged for it and what was found is no request the server took: the file does not say which, and nothing that was acknowledged is known to be lost";
    // An end that no stop of the server leaves.
    let amiss = |from: usize| {
        format!(
            "the {} bytes from byte {from} to its end are no whole request and no request cut short, which is all that a stopped server leaves at the end of a file",
            data.len() - from
        )
    };
    const AMISS_IS: &str = "Either the machine lost power while they were written, and where the log is synced nothing in them was acknowledged; or they are damage, and a request in them may have been: the file does not say which";
    // Where the file system could not be asked, an end it never wrote is
    // not told from damage: said with the damage.
    let not_asked = not_said.as_ref().map(|why| format!("the file system could not be asked which bytes of the file it wrote ({why}), so bytes it never wrote, as a loss of power leaves them at a file's end, are not told from damage here"));
    // The place from which the file was not looked through to its end.
    let unlooked = if read.unsure { read.torn.or(read.amiss) } else { None };
    if at.stop {
        if let Some(first) = read.damaged.first() {
            let which = if reaches(first) {
                format!(". {REACHES_IS}.")
            } else {
                ", which the torn end of a stopped server's log never has. A request in those bytes may have been acknowledged; or the machine lost power while they were written, and none was: the file does not say which.".to_string()
            };
            return Err(Damaged(format!("the log is damaged in {}: {}{which} {}", path.display(), gap(first), go_on())).into());
        }
        if let Some(from) = unlooked {
            return Err(Damaged(format!(
                "the log could not be read through in {}: the {} bytes from byte {} to its end are no whole request, and whether a whole one lies among them was not found out: more of the file had been summed in vain than a start gives a file, and it was not looked through to its end. {}",
                path.display(),
                data.len() - from,
                from,
                go_on()
            ))
            .into());
        }
        if let Some(from) = amiss_at {
            let not_asked = not_asked.as_ref().map(|said| format!(" And {said}.")).unwrap_or_default();
            return Err(Damaged(format!("the log is damaged in {}: {}. {AMISS_IS}.{not_asked} {}", path.display(), amiss(from), go_on())).into());
        }
    }
    let mut what: Vec<String> = read.damaged.iter().take(SAID_EACH).map(|at| if reaches(at) { format!("{} ({})", gap(at), REACHES_IS.replacen("Either", "either", 1)) } else { gap(at) }).collect();
    if let Some(more) = read.damaged.get(SAID_EACH..).filter(|more| !more.is_empty()) {
        what.push(format!(
            "{} stretches of bytes more, from byte {} on and {} bytes of the file together, are no whole request, each with a whole request after it",
            more.len(),
            more[0].start,
            more.iter().map(|gap| gap.len() as u64).sum::<u64>()
        ));
    }
    let mut left_out: u64 = read.damaged.iter().map(|gap| gap.len() as u64).sum();
    // Kept as it was found before anything found in it is read back: a
    // start that does not live through that has kept the file and said so.
    let keep = || keep_damaged(&at.root, path).map_err(|err| format!("{err:#}"));
    let mut kept = None;
    if !read.damaged.is_empty() {
        let as_found = keep();
        match &as_found {
            Ok(kept) => eprintln!("the log is damaged in {}: kept as it was found, as {}, before the requests found after its damage are read back", path.display(), kept.display()),
            Err(err) => eprintln!("the log is damaged in {}, and it could not be kept as it was found ({err}): the requests found after its damage are read back now", path.display()),
        }
        kept = Some(as_found);
    }
    let (mut payloads, mut keys) = (Vec::new(), Vec::new());
    let (mut bytes, mut records) = (0usize, 0u64);
    let mut held = Together::default();
    // Those left out for what the found requests hold together: where
    // the first begins, how many, and their bytes in the file.
    let mut over: Option<(usize, u64, u64)> = None;
    // Those that do not read back, past the first few that are each said:
    // for each thing said of them, where the first begins, how many they
    // are, and their bytes in the file.
    let mut unread_each = 0usize;
    let mut unread_more: Vec<(&'static str, usize, u64, u64)> = Vec::new();
    let mut left_out_rows = 0u64;
    for frame in &read.frames {
        let whole = request_of(&data, frame, shape, &at.most, &mut held);
        let begins = frame.body.start - FRAME_HEADER;
        let takes = (FRAME_HEADER + frame.body.len() + frame.key.map_or(0, |key| key.len())) as u64;
        let unread = |rows: u64| {
            let rows = if rows > 0 { format!(", has {rows} rows") } else { String::new() };
            format!("the request at byte {begins} is whole by its checksum{rows} and does not read back as a request")
        };
        match whole {
            Ok(Request { payload, rows, after }) => {
                if let Some(After { bytes, rows: others }) = after {
                    let others = others.map_or("whose rows could not be counted".to_string(), |rows| format!("with {rows} rows"));
                    eprintln!("the request at byte {begins} of {} is a gzip body of several members, of which 1.0.1 and earlier took the first and answered for all: all of them are no request this server takes. What it begins with is replayed, {rows} rows, and the {bytes} bytes after that, {others}, are left out", path.display());
                }
                records += rows;
                bytes += payload.len();
                payloads.push(payload);
                keys.extend(frame.key);
            }
            Err(Unread { why, rows }) if at.stop => return Err(Damaged(format!("the log is damaged in {}: {} ({why}), which no torn write leaves. {}", path.display(), unread(rows), go_on())).into()),
            Err(Unread { why, .. }) if why == TOGETHER => {
                let (first, many, of) = over.unwrap_or((begins, 0, 0));
                over = Some((first, many + 1, of + takes));
                left_out += takes;
            }
            Err(Unread { why, rows }) => {
                left_out_rows += rows;
                if unread_each < SAID_EACH {
                    unread_each += 1;
                    what.push(format!("{} ({why})", unread(rows)));
                } else if let Some(more) = unread_more.iter_mut().find(|more| more.0 == why) {
                    (more.2, more.3) = (more.2 + 1, more.3 + takes);
                } else {
                    unread_more.push((why, begins, 1, takes));
                }
                left_out += takes;
            }
        }
    }
    for (why, first, many, of) in unread_more {
        what.push(format!("{many} requests more, from byte {first} on and {of} bytes of the file together, are whole by their checksums and do not read back as requests ({why})"));
    }
    if let Some((first, many, of)) = over {
        what.push(format!(
            "{many} requests found from byte {first} on, {of} bytes of the file, were left out: with the requests found before them in this file, read back or not, they hold more than the requests of one file do ({} bytes decompressed, or {} rows), which no file a server wrote does",
            at.most.together,
            at.most.rows_together()
        ));
    }
    let torn = if unlooked.is_some() { 0 } else { read.torn.map_or(0, |at| (data.len() - at) as u64) };
    if let Some(from) = unlooked {
        // Not looked through to its end: said with the damage, which it
        // may be.
        what.push(format!(
            "the {} bytes from byte {from} to its end are no whole request, and whether a whole one lies among them was not found out: the file was not looked through to its end, and they may be damage",
            data.len() - from
        ));
        left_out += (data.len() - from) as u64;
    } else if let Some(from) = amiss_at {
        what.push(format!(
            "{} (the machine lost power while they were written, and where the log is synced nothing in them was acknowledged; or they are damage{})",
            amiss(from),
            not_asked.as_ref().map(|said| format!("; {said}")).unwrap_or_default()
        ));
        left_out += (data.len() - from) as u64;
    }
    // Kept before anything of the file is replayed: what is replayed is
    // committed, and the log lets go of the file then.
    let damage = (!what.is_empty()).then(|| {
        let kept = kept.unwrap_or_else(keep);
        Damage { path: path.to_path_buf(), what, bytes: left_out, rows: left_out_rows, stays: kept.is_err() && payloads.is_empty(), kept }
    });
    if payloads.is_empty() {
        // Nothing to replay, so no commit would let go of the file: it is
        // deleted here. Not a damaged one that could not be kept, which
        // would be gone with nobody having seen it.
        let deleted = !damage.as_ref().is_some_and(|damage| damage.stays) && std::fs::remove_file(path).is_ok();
        return Ok(ReadBack { segment: None, torn, unwritten, lengthened, damage, deleted });
    }
    let segment = Segment { payloads, from: Vec::new(), keys, bytes, records, created: Instant::now(), wal_path: Some(path.to_path_buf()), logged: found.len() as u64, permit: None, synced: None };
    Ok(ReadBack { segment: Some(segment), torn, unwritten, lengthened, damage, deleted: false })
}

/// Files whose reading back fails, for the tests of a start that cannot
/// read one: a disk that gives an error for a file's blocks gives it where
/// the file is read, after [`left`] has listed it and synced it.
#[cfg(test)]
pub(crate) static UNREADABLE: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

/// The segment [`read_back`] gives of a file, if any.
#[cfg(test)]
pub fn read_segment(path: &Path, shape: crate::batch::Shape) -> Result<Option<Segment>> {
    Ok(read_back(path, shape, &AtDamage { stop: true, root: path.parent().and_then(Path::parent).unwrap_or(path).to_path_buf(), most: Most::written_down() })?.segment)
}

/// A frame as the writer makes one of `body`.
#[cfg(test)]
pub(crate) fn frame_of(body: &[u8], encoding: Encoding, key: Option<Key>) -> Vec<u8> {
    let key = key.as_ref().map_or(&[][..], |key| &key[..]);
    let mut crc = crc32fast::Hasher::new();
    crc.update(body);
    crc.update(key);
    let mut frame = Vec::with_capacity(FRAME_HEADER + body.len() + key.len());
    frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc.finalize().to_le_bytes());
    frame.push(encoding.to_byte() | if key.is_empty() { 0 } else { KEYED });
    frame.extend_from_slice(body);
    frame.extend_from_slice(key);
    frame
}

/// Every segment an earlier run left under `wal_dir`, read at once.
#[cfg(test)]
fn recover(wal_dir: &Path, shape: crate::batch::Shape, committed: &HashSet<SegmentName>) -> Result<(Vec<Segment>, usize)> {
    let (paths, let_go) = left(wal_dir, shape, committed, &Most::written_down())?;
    let mut segments = Vec::new();
    for path in paths {
        segments.extend(read_segment(&path, shape)?);
    }
    Ok((segments, let_go))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// [`through`], where a server logs nothing longer than is written down.
    fn read_through(data: &[u8]) -> Through {
        through(data, data.len(), Most::WRITTEN_DOWN)
    }
    use crate::pb::put_bytes;

    fn request(records: usize) -> Bytes {
        // ResourceLogs { scope_logs: [ScopeLogs { log_records: [..] }] }
        let mut scope = Vec::new();
        for i in 0..records {
            put_bytes(&mut scope, 2, format!("record-{i}").as_bytes());
        }
        let mut resource = Vec::new();
        put_bytes(&mut resource, 2, &scope);
        let mut req = Vec::new();
        put_bytes(&mut req, 1, &resource);
        Bytes::from(req)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_logs_of_several_tables_are_written_by_one_thread_and_each_comes_back_whole() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-shared-{}", uuid::Uuid::now_v7().simple()));
        let metrics = Arc::new(Metrics::default());
        let thread = WalThread::spawn(0, WalSync::Data, metrics.clone()).unwrap();
        // Six tables' logs, each with a segment of the same number.
        let logs: Vec<WalWriter> = (0..6).map(|n| thread.writer(dir.join(format!("tables/t{n}/shard-00"))).unwrap()).collect();
        let paths: Vec<PathBuf> = logs.iter().map(|log| log.open_segment(0)).collect();
        let mut last = 0;
        for round in 0..3 {
            for (n, log) in logs.iter().enumerate() {
                last = log.append(0, request(n + round + 1), Encoding::Identity, None);
            }
        }
        logs[5].wait_durable(last).await.unwrap();
        // Eighteen appends in the order they were made, a sync a file a
        // round of them at the most, and no file left out of its round.
        assert_eq!(last, 18);
        let syncs = metrics.wal_syncs.load(Relaxed);
        assert!((6..=18).contains(&syncs), "{syncs}");
        for (n, path) in paths.iter().enumerate() {
            let segment = read_segment(path, crate::batch::Shape::Otel).unwrap().unwrap();
            assert_eq!(segment.payloads, (0..3).map(|round| request(n + round + 1)).collect::<Vec<_>>());
        }
        // A log that is let go of with its segment open leaves the others
        // as they were: theirs are appended to and closed as before.
        let mut logs = logs;
        drop(logs.remove(0));
        let seq = logs[0].append(0, request(9), Encoding::Identity, None);
        logs[0].wait_durable(seq).await.unwrap();
        logs[0].close_segment(0);
        let next = logs[0].open_segment(1);
        let seq = logs[0].append(1, request(4), Encoding::Identity, None);
        logs[0].wait_durable(seq).await.unwrap();
        assert_eq!(read_segment(&paths[1], crate::batch::Shape::Otel).unwrap().unwrap().payloads.len(), 4);
        assert_eq!(read_segment(&next, crate::batch::Shape::Otel).unwrap().unwrap().payloads, vec![request(4)]);
        assert_eq!(read_segment(&paths[0], crate::batch::Shape::Otel).unwrap().unwrap().payloads.len(), 3);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn appended_payloads_come_back_after_a_torn_tail() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-test-{}", uuid::Uuid::now_v7().simple()));
        let shard_dir = dir.join("shard-00");
        let wal = WalWriter::spawn(shard_dir, 0, WalSync::Data, Arc::new(Metrics::default())).unwrap();
        let path = wal.open_segment(7);
        let (a, b) = (request(3), request(2));
        // The first with the key it is remembered by, the second with none.
        wal.append(7, a.clone(), Encoding::Identity, Some([7; 16]));
        let zipped = Bytes::from(crate::bench::compress(Encoding::Zstd, &b).unwrap());
        let seq = wal.append(7, zipped, Encoding::Zstd, None);
        wal.wait_durable(seq).await.unwrap();
        wal.close_segment(7);

        // A crash mid-write leaves a partial frame at the end of the file.
        let mut file = std::fs::OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(&[200, 0, 0, 0, 1, 2, 3, 4, 0, 9, 9]).unwrap();
        drop(file);

        let (segments, let_go) = recover(&dir, crate::batch::Shape::Otel, &HashSet::new()).unwrap();
        assert_eq!((segments.len(), let_go), (1, 0));
        assert_eq!(segments[0].payloads, vec![a, b]);
        assert_eq!(segments[0].keys, vec![[7; 16]]);
        assert_eq!(segments[0].records, 5);
        assert_eq!(segments[0].wal_path.as_deref(), Some(path.as_path()));

        // A commit that names the segment: it is not read again, and its
        // file goes, once the key in it is kept beside the log.
        let committed = recorded(&record(1, [path.clone()]));
        assert_eq!(committed.len(), 1);
        let (segments, let_go) = recover(&dir, crate::batch::Shape::Otel, &committed).unwrap();
        assert_eq!((segments.len(), let_go), (0, 1));
        assert!(!path.exists());
        let kept: Vec<PathBuf> = std::fs::read_dir(dir.join("seen")).unwrap().map(|entry| entry.unwrap().path()).collect();
        assert_eq!(kept.len(), 1);
        assert_eq!(std::fs::read(&kept[0]).unwrap(), vec![7; 16]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn what_a_start_reads_back_is_synced_before_it_is_replayed() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-synced-{}", uuid::Uuid::now_v7().simple()));
        let shard = dir.join("shard-00");
        std::fs::create_dir_all(&shard).unwrap();
        // A segment's file as a server that was killed leaves it.
        std::fs::write(shard.join("0000000000002-00000001.wal"), b"a frame, or the start of one").unwrap();
        let (replay, gone) = left(&dir, crate::batch::Shape::Otel, &HashSet::new(), &Most::written_down()).unwrap();
        assert_eq!((replay.len(), gone), (1, 0));
        // Each file is synced, and one that cannot be stops the start: a
        // name that leads to what takes no sync, whoever runs this. Asked
        // on Linux, which refuses a sync of the null device: what another
        // system says to one is not known here.
        #[cfg(target_os = "linux")]
        {
            let not_synced = shard.join("0000000000002-00000002.wal");
            std::os::unix::fs::symlink("/dev/null", &not_synced).unwrap();
            let err = format!("{:#}", left(&dir, crate::batch::Shape::Otel, &HashSet::new(), &Most::written_down()).unwrap_err());
            assert!(err.contains(&format!("sync {}", not_synced.display())), "{err}");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_segment_whose_file_cannot_be_deleted_is_named_until_the_file_is_gone() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-named-{}", uuid::Uuid::now_v7().simple()));
        let shard = dir.join("shard-00");
        // What cannot be deleted as a file, whoever runs this: a directory.
        let path = shard.join("0000000000002-00000005.wal");
        std::fs::create_dir_all(&path).unwrap();
        let later = shard.join("0000000000002-00000006.wal");
        let named = || recorded(&record(1, [later.clone()].into_iter().chain(committed_and_held(&[later.clone()])))).contains(&(0, 2, 5));
        // A file that stayed is tried again by whichever call lets files
        // go next, and the other tests of this process make such calls
        // too: one of them may have this test's file in hand, and say it
        // is gone a moment after this test looked. So once the file is
        // gone this test lets go until it is seen to be.
        let named_no_longer = || {
            let began = Instant::now();
            while named() && began.elapsed() < std::time::Duration::from_secs(30) {
                let_go(&[]);
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            !named()
        };
        // The commit's own side: the rows are in the table and the delete
        // fails. The next commit's record names the segment, and so does
        // every one after it, while the delete is tried again.
        let_go(&[path.clone()]);
        assert!(path.exists() && named());
        let_go(&[]);
        assert!(path.exists() && named());
        // Once it is gone it is named no longer.
        std::fs::remove_dir(&path).unwrap();
        assert!(named_no_longer());
        // The writer's side: a file its commit overtook, which its writer
        // cannot delete when it has done with it. It is not counted as let
        // go of, and is named until a later commit finds it gone.
        std::fs::create_dir_all(&path).unwrap();
        unfinished().lock().unwrap().writing.insert(path.clone());
        let_go(&[path.clone()]);
        let metrics = Metrics::default();
        finished(&path, &metrics);
        assert!(path.exists() && named());
        assert_eq!(metrics.wal_files_let_go_late.load(Relaxed), 0);
        std::fs::remove_dir(&path).unwrap();
        assert!(named_no_longer());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_segment_committed_before_its_writer_made_its_file_is_not_left_for_a_start_to_read() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-overtaken-{}", uuid::Uuid::now_v7().simple()));
        let shard = dir.join("shard-00");
        let metrics = Arc::new(Metrics::default());
        let wal = WalWriter::spawn(shard.clone(), 0, WalSync::Data, metrics.clone()).unwrap();
        let files = || std::fs::read_dir(&shard).unwrap().count();
        let late = || metrics.wal_files_let_go_late.load(Relaxed);
        // The writer is held in one sync for longer than a segment's way
        // to its commit: the segment is made, appended to, sealed and
        // committed meanwhile, and there is no file to let go of.
        let held = wal.thread.hold();
        let path = wal.open_segment(0);
        let seq = wal.append(0, request(3), Encoding::Identity, Some([7; 16]));
        wal.close_segment(0);
        let_go(&[path.clone()]);
        assert_eq!(files(), 0);
        // Every commit of its log goes on naming it, and none of another
        // log does.
        let (later, other) = (shard.join("0000000000001-00000001.wal"), dir.join("tables/t/shard-00/0000000000001-00000001.wal"));
        assert_eq!((committed_and_held(&[later.clone()]), committed_and_held(&[other])), (vec![path.clone()], vec![]));
        assert!(recorded(&record(1, [later.clone()].into_iter().chain(committed_and_held(&[later.clone()])))).contains(&(0, wal.boot, 0)));
        // The writer comes back, makes the file, writes the segment and
        // syncs it: and lets it go, as the commit would have.
        drop(held);
        wal.wait_durable(seq).await.unwrap();
        wal.settle();
        assert_eq!((files(), late()), (0, 1));
        assert!(committed_and_held(&[later]).is_empty());

        // A segment whose rows are committed while its writer has one more
        // request of it to write: the file is not touched until the writer
        // has written that.
        let path = wal.open_segment(1);
        let seq = wal.append(1, request(3), Encoding::Identity, None);
        wal.wait_durable(seq).await.unwrap();
        let held = wal.thread.hold();
        wal.append(1, request(5), Encoding::Identity, None);
        wal.close_segment(1);
        let_go(&[path.clone()]);
        assert_eq!(read_segment(&path, crate::batch::Shape::Otel).unwrap().unwrap().payloads, vec![request(3)]);
        assert_eq!(committed_and_held(&[path.clone()]), vec![path.clone()]);
        drop(held);
        wal.settle();
        assert_eq!((files(), late()), (0, 2));

        // A log let go of with a segment it never closed: the same.
        let held = wal.thread.hold();
        let path = wal.open_segment(2);
        wal.append(2, request(2), Encoding::Identity, None);
        let_go(&[path.clone()]);
        let thread = wal.thread.clone();
        drop(wal);
        drop(held);
        let wal = thread.writer(shard.clone()).unwrap();
        wal.settle();
        assert!(committed_and_held(&[path]).is_empty());
        assert_eq!((files(), late()), (0, 3));

        // And one its writer has finished with is deleted at once, as it
        // was: a start reads nothing.
        let path = wal.open_segment(0);
        let seq = wal.append(0, request(1), Encoding::Identity, None);
        wal.wait_durable(seq).await.unwrap();
        wal.close_segment(0);
        wal.settle();
        assert_eq!(files(), 1);
        let_go(&[path]);
        assert_eq!((files(), late()), (0, 3));
        assert_eq!(recover(&dir, crate::batch::Shape::Otel, &HashSet::new()).unwrap().0.len(), 0);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The name of a file of a log is its own even where many logs begin in
    /// one millisecond, as the copies of one log may in two servers.
    #[test]
    fn logs_that_begin_in_one_millisecond_name_their_files_apart() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-begun-{}", uuid::Uuid::now_v7().simple()));
        BEGUN_AT.lock().unwrap().push((dir.clone(), 1766299990000));
        let thread = WalThread::spawn(0, WalSync::Data, Arc::new(Metrics::default())).unwrap();
        let logs: Vec<WalWriter> = (0..100).map(|n| thread.writer(dir.join(format!("copy-{n}/shard-00"))).unwrap()).collect();
        let names: HashSet<String> = logs.iter().map(|log| log.open_segment(12).file_name().unwrap().to_str().unwrap().to_string()).collect();
        // Of a hundred that draw among a million, two may draw the same.
        assert!(names.len() > 95, "{} names: {names:?}", names.len());
        assert!(names.iter().all(|name| name.len() == "1766299990000123456-00000012.wal".len() && name.starts_with("1766299990000") && name.ends_with("-00000012.wal")), "{names:?}");
        BEGUN_AT.lock().unwrap().retain(|(under, _)| *under != dir);
        logs[99].settle();
        drop((logs, thread));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The files that a release up to 1.0.4 wrote, which are named by the
    /// millisecond alone, and those of this one stand in one directory after
    /// a server went forward, and back, and forward again.
    #[test]
    fn files_named_as_before_and_as_now_are_read_in_the_order_they_were_written() {
        let before = ["1766299990000-00000000", "1766299990000-00000001", "1766299990002-00000000"];
        let both = ["1766299990000-00000000", "1766299990000-00000001", "1766299990000000000-00000000", "1766299990001999999-00000000", "1766299990001999999-00000001", "1766299990002-00000000", "1766299990003000000-00000000"];
        for names in [&before[..], &both[..]] {
            let dir = std::env::temp_dir().join(format!("siglake-wal-names-{}", uuid::Uuid::now_v7().simple()));
            let shard = dir.join("shard-00");
            std::fs::create_dir_all(&shard).unwrap();
            let paths: Vec<PathBuf> = names.iter().map(|name| shard.join(format!("{name}.wal"))).collect();
            // The last is made first, so that the directory's order is no help.
            for (n, path) in paths.iter().enumerate().rev() {
                std::fs::write(path, frame_of(&request(n + 1), Encoding::Identity, None)).unwrap();
            }
            let read = |committed: &HashSet<SegmentName>| {
                let (segments, let_go) = recover(&dir, crate::batch::Shape::Otel, committed).unwrap();
                (segments.into_iter().flat_map(|segment| segment.payloads).collect::<Vec<_>>(), let_go)
            };
            let requests: Vec<Bytes> = (1..=names.len()).map(request).collect();
            assert_eq!(read(&HashSet::new()), (requests.clone(), 0));
            // A commit's record names each of either form, and no other.
            let committed = recorded(&record(1, paths[1..].iter().cloned()));
            assert_eq!((committed.len(), read(&committed)), (names.len() - 1, (requests[..1].to_vec(), names.len() - 1)));
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    #[test]
    fn a_commits_record_names_its_segments() {
        let path = |shard: u32, boot: u64, id: u64| PathBuf::from(format!("/wal/shard-{shard:02}/{boot:013}-{id:08}.wal"));
        let paths = vec![path(1, 1765693000123, 7), path(0, 1765693000123, 3), path(0, 1765693000123, 4), path(0, 1765693000123, 5), path(0, 1765693000123, 9), path(0, 1765690000000, 44), path(1, 1765693000123, 7)];
        let text = record(1765693009999, paths.clone());
        assert_eq!(text, "1765693009999|0/1765690000000:44;0/1765693000123:3-5,9;1/1765693000123:7");
        let named = recorded(&text);
        assert_eq!(named.len(), 6);
        assert!(paths.iter().all(|p| named.contains(&segment_name(p).unwrap())));
        assert!(!named.contains(&(0, 1765693000123, 6)));
        // Nothing to name, and what is not a record.
        assert_eq!(record(5, Vec::<PathBuf>::new()), "5|");
        assert!(recorded("5|").is_empty() && recorded("").is_empty() && recorded("not a record").is_empty() && recorded("5|0/x:1;;1/2:a-b,3").len() == 1);
    }

    /// A start told to stop at damage, and one that goes on, on the log
    /// whose directory the file at `path` is two steps under.
    fn stopping(path: &Path) -> AtDamage {
        AtDamage { stop: true, root: path.parent().unwrap().parent().unwrap().to_path_buf(), most: Most::written_down() }
    }

    fn going_on(path: &Path) -> AtDamage {
        AtDamage { stop: false, ..stopping(path) }
    }

    /// The bytes a start left out of a file as damage.
    fn past(read: &ReadBack) -> u64 {
        read.damage.as_ref().map_or(0, |damage| damage.bytes)
    }

    /// A segment's file of `parts`, in a log's directory of its own.
    fn file_of(what: &str, parts: &[&[u8]]) -> (PathBuf, PathBuf) {
        let dir = std::env::temp_dir().join(format!("siglake-wal-{what}-{}", uuid::Uuid::now_v7().simple()));
        let path = dir.join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, parts.concat()).unwrap();
        (dir, path)
    }

    #[test]
    fn one_server_has_a_logs_directory_at_a_time() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-held-{}", uuid::Uuid::now_v7().simple()));
        // The directory is made for the first that asks, and is its own.
        let first = hold_dir(&dir).unwrap().expect("a file system that takes the lock");
        // A second is refused, and told which directory and whose: another
        // open of the file is to the kernel what another server's is.
        let err = format!("{:#}", hold_dir(&dir).err().expect("a second hold"));
        assert!(err.contains(&format!("another server holds the log in {}", dir.display())), "{err}");
        assert!(err.contains(&format!("(process {}, ", std::process::id())), "{err}");
        assert!(err.contains("--wal-dir of its own"), "{err}");
        // Nothing of a log is in it but the file the hold is on, which a
        // start does not take for a shard's directory or a segment.
        assert_eq!(left(&dir, crate::batch::Shape::Otel, &HashSet::new(), &Most::written_down()).unwrap(), (Vec::new(), 0));
        // It goes with whoever had it, and the file that stays says nothing.
        drop(first);
        assert!(dir.join(HELD_FILE).exists());
        let again = hold_dir(&dir).unwrap();
        assert!(again.is_some());
        // The file deleted under the server that has the directory: a
        // second is refused all the same, by the directory itself, and
        // cannot say whose the hold is.
        std::fs::remove_file(dir.join(HELD_FILE)).unwrap();
        let err = format!("{:#}", hold_dir(&dir).err().expect("a second hold, the file gone"));
        assert!(err.contains(&format!("another server holds the log in {}:", dir.display())), "{err}");
        drop(again);
        let third = hold_dir(&dir).unwrap();
        assert!(third.is_some());
        assert_eq!(std::fs::read_to_string(dir.join(HELD_FILE)).unwrap().trim(), std::process::id().to_string());
        drop(third);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_torn_end_is_left_out_and_counted_and_a_file_of_nothing_whole_is_deleted() {
        let shape = crate::batch::Shape::Otel;
        let (a, b, c) = (request(3), request(2), request(4));
        let (fa, fb, fc) = (frame_of(&a, Encoding::Identity, Some([7; 16])), frame_of(&b, Encoding::Identity, None), frame_of(&c, Encoding::Identity, None));
        // The same whether the server is told to stop at damage or not: a
        // torn end is none, and nothing is kept of it.
        for at in [stopping, going_on] {
            // Two whole requests and one cut short: what a kill in a write leaves.
            let (dir, path) = file_of("torn", &[&fa, &fb, &fc[..20]]);
            let put = |bytes: &[u8]| {
                let _ = std::fs::remove_file(&path);
                std::fs::write(&path, bytes).unwrap();
            };
            let read = read_back(&path, shape, &at(&path)).unwrap();
            assert_eq!((read.torn, past(&read), read.deleted), (20, 0, false));
            let segment = read.segment.unwrap();
            assert_eq!((segment.payloads, segment.keys, segment.records), (vec![a.clone(), b.clone()], vec![[7; 16]], 5));
            // Cut in its header, in its body, and in the key after its body.
            for cut in [1, FRAME_HEADER - 1, FRAME_HEADER, fa.len() - 17, fa.len() - 1] {
                put(&[&fb[..], &fa[..cut]].concat());
                let read = read_back(&path, shape, &at(&path)).unwrap();
                assert_eq!((read.torn, past(&read), read.deleted), (cut as u64, 0, false), "cut at {cut}");
                assert_eq!(read.segment.unwrap().payloads, vec![b.clone()]);
                // And alone in its file.
                put(&fa[..cut]);
                let read = read_back(&path, shape, &at(&path)).unwrap();
                assert_eq!((read.segment.is_none(), read.torn, past(&read), read.deleted), (true, cut as u64, 0, true), "cut at {cut}");
                assert!(!path.exists());
            }
            // Cut at every length it has, a request is a torn end: after a
            // whole one and alone.
            for frame in [&fa, &fc] {
                for cut in 1..frame.len() {
                    let read = read_through(&[&fb[..], &frame[..cut]].concat());
                    assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss, read.unsure), (1, 0, Some(fb.len()), None, false), "cut at {cut}");
                    let read = read_through(&frame[..cut]);
                    assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss, read.unsure), (0, 0, Some(0), None, false), "cut at {cut}");
                }
            }
            // A file of nothing but a request cut short holds nothing
            // acknowledged: it is deleted, and said to be.
            put(&fc[..fc.len() - 1]);
            let read = read_back(&path, shape, &at(&path)).unwrap();
            assert_eq!((read.segment.is_none(), read.torn, past(&read), read.deleted), (true, fc.len() as u64 - 1, 0, true));
            assert!(!path.exists());
            put(b"");
            let read = read_back(&path, shape, &at(&path)).unwrap();
            assert_eq!((read.segment.is_none(), read.torn, past(&read), read.deleted), (true, 0, 0, true));
            assert!(!path.exists());
            assert!(!dir.join(DAMAGED_DIR).exists());
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    #[test]
    fn an_end_that_no_stop_of_the_server_leaves_is_damage_kept_and_said_and_stops_a_start_told_to() {
        let shape = crate::batch::Shape::Otel;
        let (a, c) = (request(3), request(4));
        let (fa, fc) = (frame_of(&a, Encoding::Identity, Some([7; 16])), frame_of(&c, Encoding::Identity, None));
        let mut spoiled = fc.clone();
        spoiled[FRAME_HEADER + 3] ^= 0x40;
        let text: Vec<u8> = b"what was in these blocks before. ".iter().copied().cycle().take(700).collect();
        // After a whole request, and alone in the file: blocks never
        // written, which read as nothing; bytes that are no header; and a
        // request all of whose bytes are there and whose checksum does not
        // hold. A server that is stopped leaves a request cut short and
        // nothing else. (Nothing to the file's end inside the block the
        // request before it ends in is another matter, and has a test of
        // its own: a length without its bytes.)
        let tails: [(&str, Vec<u8>); 5] = [("nothing", vec![0u8; 5000]), ("four of nothing and a byte", vec![0, 0, 0, 0, 7]), ("ones", vec![0xff; 300]), ("text", text), ("spoiled", spoiled)];
        for (what, tail) in &tails {
            for before in [&fa[..], &[][..]] {
                let whole = [before, &tail[..]].concat();
                let read = read_through(&whole);
                assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss, read.unsure), (usize::from(!before.is_empty()), 0, None, Some(before.len()), false), "{what}");
                let (dir, path) = file_of("amiss", &[&whole]);
                let kept = dir.join(DAMAGED_DIR).join(format!("shard-00+{}.kept", path.file_name().unwrap().to_str().unwrap()));
                // Told to stop: it does, with nothing deleted and nothing kept.
                let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().unwrap_or_else(|| panic!("{what}: a start told to stop")));
                assert!(
                    err.contains(&format!("the {} bytes from byte {} to its end are no whole request and no request cut short", tail.len(), before.len()))
                        && err.contains("lost power while they were written")
                        && err.contains("--wal-stop-at-damage"),
                    "{what}: {err}"
                );
                assert_eq!(std::fs::read(&path).unwrap(), whole);
                assert!(!dir.join(DAMAGED_DIR).exists());
                // Told nothing: kept before anything else, said and
                // counted, and what is whole before it replayed.
                let read = read_back(&path, shape, &going_on(&path)).unwrap();
                let damage = read.damage.as_ref().unwrap_or_else(|| panic!("{what}: damage"));
                assert_eq!((read.torn, damage.bytes, damage.kept.as_ref().ok(), damage.stays), (0, tail.len() as u64, Some(&kept), false), "{what}");
                assert!(damage.what.len() == 1 && damage.what[0].contains("no whole request and no request cut short") && damage.what[0].contains("or they are damage"), "{:?}", damage.what);
                assert_eq!(std::fs::read(&kept).unwrap(), whole);
                match before.is_empty() {
                    false => assert_eq!((read.segment.as_ref().map(|segment| segment.payloads.clone()), read.deleted), (Some(vec![a.clone()]), false), "{what}"),
                    // With nothing whole in it the log lets go of it here,
                    // kept as it is.
                    true => assert_eq!((read.segment.is_none(), read.deleted, path.exists()), (true, true, false), "{what}"),
                }
                std::fs::remove_dir_all(&dir).ok();
            }
        }
        // One that cannot be kept is not deleted: nobody has seen it.
        let (dir, path) = file_of("amiss-unkept", &[&tails[0].1]);
        std::fs::write(dir.join(DAMAGED_DIR), b"in the way").unwrap();
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        let damage = read.damage.as_ref().unwrap();
        assert_eq!((read.segment.is_none(), read.deleted, damage.kept.is_err(), damage.stays, path.exists()), (true, false, true, true, true));
        std::fs::remove_dir_all(&dir).ok();
        // Fewer than four bytes are the beginning of any header.
        for few in 1..4 {
            let read = read_through(&[&fa[..], &[0u8; 3][..few]].concat());
            assert_eq!((read.torn, read.amiss), (Some(fa.len()), None));
        }
    }

    #[test]
    fn one_bit_changed_in_a_file_of_one_request_is_damage_but_where_it_makes_the_request_longer_than_the_file() {
        let shape = crate::batch::Shape::Otel;
        let a = request(3);
        for key in [Some([7u8; 16]), None] {
            let whole = frame_of(&a, Encoding::Identity, key);
            let (mut found, mut longer) = (0, 0);
            for bit in 0..whole.len() * 8 {
                let mut changed = whole.clone();
                changed[bit / 8] ^= 1 << (bit % 8);
                let read = read_through(&changed);
                // The one thing the file cannot say: a length with a bit
                // more, or a key said to follow where none does, is the
                // header of a request longer than the file, which is what
                // a request cut short begins with.
                // Not with one of its two highest bits more: that is a
                // length no server logs, and no header of a server's.
                let says_longer = (bit < 30 && whole[bit / 8] & (1 << (bit % 8)) == 0) || (bit == 8 * 8 + 7 && key.is_none());
                // An encoding changed for another is under no checksum:
                // the request is whole and does not read back.
                let another = bit / 8 == 8 && bit % 8 < 2;
                match (says_longer, another) {
                    (true, _) => {
                        assert_eq!((read.frames.len(), read.torn, read.amiss), (0, Some(0), None), "bit {bit}");
                        longer += 1;
                    }
                    (false, true) => assert_eq!((read.frames.len(), read.torn, read.amiss), (1, None, None), "bit {bit}"),
                    (false, false) => assert_eq!((read.frames.len(), read.torn, read.amiss), (0, None, Some(0)), "bit {bit}"),
                }
                found += usize::from(!says_longer);
            }
            // Every bit of the body, of the key and of the checksum, and
            // those of the header that do not make it longer.
            assert_eq!(found + longer, whole.len() * 8);
            assert!(longer <= 33 && found >= (whole.len() - 5) * 8, "{found} {longer}");
            // Through a file, in both ways: a bit of the length that makes
            // it shorter, of the checksum, of the encoding, of the body
            // and of the last byte.
            let shorter = (0..32).find(|bit| whole[bit / 8] & (1 << (bit % 8)) != 0).unwrap();
            for bit in [shorter, 4 * 8 + 1, 8 * 8, 8 * 8 + 5, (FRAME_HEADER + 10) * 8 + 3, whole.len() * 8 - 1] {
                let mut changed = whole.clone();
                changed[bit / 8] ^= 1 << (bit % 8);
                let (dir, path) = file_of("one-bit", &[&changed]);
                let kept = dir.join(DAMAGED_DIR).join(format!("shard-00+{}.kept", path.file_name().unwrap().to_str().unwrap()));
                let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().unwrap_or_else(|| panic!("bit {bit}: a start told to stop")));
                assert!(err.contains("the log is damaged in") && err.contains("--wal-stop-at-damage"), "bit {bit}: {err}");
                assert_eq!(std::fs::read(&path).unwrap(), changed);
                assert!(!dir.join(DAMAGED_DIR).exists());
                let read = read_back(&path, shape, &going_on(&path)).unwrap();
                let damage = read.damage.as_ref().unwrap_or_else(|| panic!("bit {bit}: damage"));
                assert_eq!((read.segment.is_none(), read.torn, damage.bytes, damage.kept.as_ref().ok(), read.deleted, path.exists()), (true, 0, changed.len() as u64, Some(&kept), true, false), "bit {bit}");
                assert_eq!(std::fs::read(&kept).unwrap(), changed);
                std::fs::remove_dir_all(&dir).ok();
            }
        }
    }

    #[test]
    fn a_file_not_looked_through_to_its_end_is_gone_on_from_as_damage_and_stops_a_start_told_to() {
        let shape = crate::batch::Shape::Otel;
        let a = request(3);
        let fa = frame_of(&a, Encoding::Identity, None);
        // After one whole request, thousands of places that could each be
        // a request as long as the rest of the file, with a checksum that
        // does not hold: more to sum than a start sums for one file.
        const PLACES: usize = 8000;
        let tail = [0x0au8; 512];
        let mut data = fa.clone();
        for place in 0..PLACES {
            let follows = (PLACES - 1 - place) * FRAME_HEADER + tail.len();
            let len = ((follows - 0x0a) & !0xff) | 0x0a;
            data.extend_from_slice(&(len as u32).to_le_bytes());
            data.extend_from_slice(&0xdead_beef_u32.to_le_bytes());
            data.push(Encoding::Identity.to_byte());
        }
        data.extend_from_slice(&tail);
        let read = read_through(&data);
        assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss, read.unsure), (1, 0, None, Some(fa.len()), true));
        let rest = data.len() - fa.len();
        let (dir, path) = file_of("unsure-file", &[&data]);
        let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().expect("a start told to stop"));
        assert!(err.contains("the log could not be read through in") && err.contains(&format!("the {rest} bytes from byte {} to its end", fa.len())) && err.contains("--wal-stop-at-damage"), "{err}");
        assert_eq!(std::fs::read(&path).unwrap(), data);
        assert!(!dir.join(DAMAGED_DIR).exists());
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        let damage = read.damage.as_ref().expect("damage");
        assert_eq!((read.torn, damage.bytes, damage.kept.is_ok()), (0, rest as u64, true));
        assert!(damage.what[0].contains("whether a whole one lies among them was not found out: the file was not looked through to its end, and they may be damage"), "{:?}", damage.what);
        assert!(!damage.what.iter().any(|said| said.contains("no whole request follows")), "{:?}", damage.what);
        assert_eq!(read.segment.unwrap().payloads, vec![a.clone()]);
        assert_eq!(std::fs::read(damage.kept.as_ref().unwrap()).unwrap(), data);
        std::fs::remove_dir_all(&dir).ok();
        // The same after the header of a request longer than the file,
        // which a stopped server leaves where it was writing one: the
        // places are in what was written of it, as a long request's bytes
        // hold them by chance, and the look runs out among them. Not a
        // torn end then, since a length that damage changed is not told
        // from it without looking: not known, said, kept, and a stop for
        // a start told to stop.
        let mut cut = frame_of(&tail, Encoding::Identity, None)[..FRAME_HEADER].to_vec();
        cut[..4].copy_from_slice(&(1u32 << 30).to_le_bytes());
        let data = [&fa[..], &cut[..], &data[fa.len()..]].concat();
        let read = read_through(&data);
        assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss, read.unsure), (1, 0, Some(fa.len()), None, true));
        let rest = data.len() - fa.len();
        let (dir, path) = file_of("unsure-cut-short", &[&data]);
        let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().expect("a start told to stop"));
        assert!(err.contains("the log could not be read through in") && err.contains(&format!("the {rest} bytes from byte {} to its end", fa.len())) && err.contains("--wal-stop-at-damage"), "{err}");
        assert_eq!(std::fs::read(&path).unwrap(), data);
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        let damage = read.damage.as_ref().expect("damage");
        assert_eq!((read.torn, damage.bytes, damage.kept.is_ok()), (0, rest as u64, true));
        assert!(damage.what[0].contains("whether a whole one lies among them was not found out: the file was not looked through to its end, and they may be damage"), "{:?}", damage.what);
        assert_eq!(read.segment.unwrap().payloads, vec![a]);
        assert_eq!(std::fs::read(damage.kept.as_ref().unwrap()).unwrap(), data);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn bytes_that_are_no_request_with_a_whole_one_after_them_are_left_out_and_said_and_stop_a_start_told_to() {
        let shape = crate::batch::Shape::Otel;
        let (a, b, c) = (request(3), request(2), request(4));
        let (fa, fb, fc) = (frame_of(&a, Encoding::Identity, Some([7; 16])), frame_of(&b, Encoding::Identity, None), frame_of(&c, Encoding::Identity, Some([9; 16])));
        let zipped = Bytes::from(crate::bench::compress(Encoding::Zstd, &request(40)).unwrap());
        let fz = frame_of(&zipped, Encoding::Zstd, None);
        // The next file of that name, as a log has one: a new file, and not
        // the one before written over, which a server never does to a file
        // it reads back.
        let put = |path: &Path, bytes: Vec<u8>| {
            std::fs::remove_file(path).ok();
            std::fs::write(path, bytes).unwrap();
        };
        // A start told to stop: it says where, deletes nothing and keeps
        // nothing, the file being where it was.
        let kept_files = |path: &Path| std::fs::read_dir(stopping(path).root.join(DAMAGED_DIR)).map_or(0, |kept| kept.count());
        let refused = |path: &Path, from: usize, len: usize| {
            let (before, kept_before) = (std::fs::read(path).unwrap(), kept_files(path));
            let err = format!("{:#}", read_back(path, shape, &stopping(path)).err().expect("a start on a damaged file"));
            assert!(err.contains(&format!("the log is damaged in {}", path.display())), "{err}");
            assert!(err.contains(&format!("the {len} bytes from byte {from} are no whole request, and a whole request lies after them, at byte {}", from + len)), "{err}");
            assert!(err.contains("Nothing of this file was replayed, and it is as it was found") && err.contains("--wal-stop-at-damage"), "{err}");
            assert_eq!((std::fs::read(path).unwrap(), kept_files(path)), (before, kept_before), "the file is as it was");
        };
        // One byte of the second request's body is another: an
        // acknowledged request that can no longer be read, with one after it.
        let mut spoiled = fb.clone();
        spoiled[FRAME_HEADER + 2] ^= 0x01;
        let (dir, path) = file_of("damaged", &[&fa, &spoiled, &fc]);
        refused(&path, fa.len(), fb.len());
        // A start not told to stop goes on: the requests before and
        // after, the bytes left out counted and said, and the file kept as
        // it was found, under a name of its own.
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!((read.torn, past(&read), read.deleted), (0, fb.len() as u64, false));
        let damage = read.damage.as_ref().unwrap();
        assert_eq!(damage.what, vec![format!("the {} bytes from byte {} are no whole request, and a whole request lies after them, at byte {}", fb.len(), fa.len(), fa.len() + fb.len())]);
        let kept = damage.kept.clone().unwrap();
        assert_eq!(kept, dir.join(DAMAGED_DIR).join("shard-00+0000000000001-00000000.wal.kept"));
        assert_eq!(std::fs::read(&kept).unwrap(), [&fa[..], &spoiled[..], &fc[..]].concat());
        let said = damage.said(&dir);
        assert!(said.starts_with(&format!("the log is damaged in {}: the {} bytes from byte {}", path.display(), fb.len(), fa.len())), "{said}");
        assert!(said.contains(&format!("Those {} bytes were left out", fb.len())) && said.contains("a request in them may have been acknowledged, and is not in the table"), "{said}");
        assert!(said.contains(&format!("kept as it was found at {}", kept.display())) && said.contains("the server never deletes it") && said.contains("--wal-stop-at-damage"), "{said}");
        let segment = read.segment.unwrap();
        assert_eq!((segment.payloads, segment.keys, segment.records), (vec![a.clone(), c.clone()], vec![[7; 16], [9; 16]], 7));
        // The first request of the file, with a compressed one after it.
        let mut first = fa.clone();
        first[0] ^= 0x10;
        put(&path, [&first[..], &fz[..]].concat());
        refused(&path, 0, fa.len());
        assert_eq!(read_back(&path, shape, &going_on(&path)).unwrap().segment.unwrap().records, 40);
        // Blocks that read as nothing between requests: the earlier blocks
        // of a round whose later ones reached the disk, or blocks lost.
        put(&path, [&fa[..], &[0u8; 4096][..], &fb[..], &fc[..]].concat());
        refused(&path, fa.len(), 4096);
        // Damage, and a torn end after the requests that follow it: the
        // damage is what is said, and read past, the end is left out.
        put(&path, [&fa[..], &spoiled[..], &fc[..], &fz[..30]].concat());
        refused(&path, fa.len(), fb.len());
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!((read.torn, past(&read), read.deleted), (30, fb.len() as u64, false));
        assert_eq!(read.segment.unwrap().payloads, vec![a.clone(), c.clone()]);
        // A request that an earlier release took and none stores, its rows
        // being more than a table takes of one: what is said is of it, and
        // the requests on both sides of it are replayed.
        let vast = frame_of(&crate::room::tests::request(shape, 140 << 10, 1 << 20, &[]), Encoding::Identity, Some([5; 16]));
        put(&path, [&fa[..], &vast[..], &fc[..]].concat());
        let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().expect("a start told to stop"));
        assert!(err.contains("its rows are larger than a table takes of one request"), "{err}");
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!((read.torn, past(&read), read.deleted), (0, vast.len() as u64, false));
        assert!(read.damage.as_ref().unwrap().what[0].contains(", has 1048576 rows and does not read back as a request (its rows are larger than a table takes of one request)"), "{:?}", read.damage.as_ref().unwrap().what);
        assert!(read.damage.as_ref().unwrap().said(&dir).contains(&format!("Those {} bytes, with 1048576 rows that could be counted, were left out", vast.len())));
        std::fs::remove_file(read.damage.as_ref().unwrap().kept.as_ref().unwrap()).unwrap();
        let segment = read.segment.unwrap();
        assert_eq!((segment.payloads, segment.keys), (vec![a.clone(), c.clone()], vec![[7; 16], [9; 16]]));
        // One that only its count says may be more is replayed.
        let large = crate::room::tests::only_counted_large(shape);
        put(&path, [&fa[..], &frame_of(&large, Encoding::Identity, Some([5; 16]))[..]].concat());
        let read = read_back(&path, shape, &stopping(&path)).unwrap();
        assert!(read.damage.is_none());
        assert_eq!(read.segment.unwrap().payloads, vec![a.clone(), large.into()]);
        // Two places, each said.
        put(&path, [&spoiled[..], &fa[..], &[0xffu8; 7][..], &fc[..]].concat());
        refused(&path, 0, fb.len());
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!((read.torn, past(&read)), (0, fb.len() as u64 + 7));
        assert_eq!(read.damage.as_ref().unwrap().what.len(), 2);
        assert!(read.damage.as_ref().unwrap().what[1].starts_with(&format!("the 7 bytes from byte {} are no whole request", fb.len() + fa.len())));
        assert_eq!(read.segment.unwrap().payloads, vec![a, c]);
        // Each file that was gone on from is kept, one beside the other
        // where they had one name: four that held different bytes.
        assert_eq!(kept_files(&path), 4);
        assert_eq!(std::fs::read(&kept).unwrap(), [&fa[..], &spoiled[..], &fc[..]].concat());
        // The keys of a committed segment are kept beside the log from
        // every whole request of it, those after damage too.
        let committed = recorded(&record(1, [path.clone()]));
        assert_eq!(left(&dir, crate::batch::Shape::Otel, &committed, &Most::written_down()).unwrap(), (Vec::new(), 1));
        let kept: Vec<PathBuf> = std::fs::read_dir(dir.join("seen")).unwrap().map(|entry| entry.unwrap().path()).collect();
        assert_eq!(std::fs::read(&kept[0]).unwrap(), [[7u8; 16], [9u8; 16]].concat());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_request_whole_by_its_checksum_that_does_not_read_back_is_left_out_and_said_and_stops_a_start_told_to() {
        let shape = crate::batch::Shape::Otel;
        let (a, c) = (request(3), request(4));
        let (fa, fc) = (frame_of(&a, Encoding::Identity, None), frame_of(&c, Encoding::Identity, None));
        // Said to be compressed, and not: no torn write has a checksum that holds.
        let not_zipped = frame_of(b"\x28\xb5\x2f\xfd and nothing a decompressor reads", Encoding::Zstd, None);
        let put = |path: &Path, bytes: Vec<u8>| {
            std::fs::remove_file(path).ok();
            std::fs::write(path, bytes).unwrap();
        };
        let (dir, path) = file_of("unread", &[&fa, &not_zipped, &fc]);
        let before = std::fs::read(&path).unwrap();
        let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().expect("a start on it"));
        assert!(err.contains(&format!("the log is damaged in {}: the request at byte {} is whole by its checksum and does not read back as a request (it does not decompress)", path.display(), fa.len())), "{err}");
        assert!(err.contains("Nothing of this file was replayed, and it is as it was found") && err.contains("--wal-stop-at-damage"), "{err}");
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert!(!dir.join(DAMAGED_DIR).exists());
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!((read.torn, past(&read), read.deleted), (0, not_zipped.len() as u64, false));
        let damage = read.damage.as_ref().unwrap();
        assert_eq!(damage.what, vec![format!("the request at byte {} is whole by its checksum and does not read back as a request (it does not decompress)", fa.len())]);
        assert_eq!(std::fs::read(damage.kept.as_ref().unwrap()).unwrap(), before);
        assert_eq!(read.segment.unwrap().payloads, vec![a.clone(), c.clone()]);
        // Plain, and no export request: a field that says it is longer than the bytes there are.
        let no_request = frame_of(&[0x0a, 0x7f, 1, 2, 3], Encoding::Identity, None);
        put(&path, [&fa[..], &no_request[..]].concat());
        let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().expect("a start on it"));
        assert!(err.contains("does not read back as a request (its rows cannot be counted)"), "{err}");
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!((read.torn, past(&read), read.deleted), (0, no_request.len() as u64, false));
        assert!(read.damage.as_ref().unwrap().what[0].ends_with("(its rows cannot be counted)"));
        assert_eq!(read.segment.unwrap().payloads, vec![a]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn what_is_kept_of_damaged_files_is_counted_by_its_name_and_a_copy_never_finished_is_cleared() {
        let (dir, path) = file_of("kept-count", &[&[0xffu8; 300][..]]);
        assert_eq!(damaged_kept_bytes(&dir), 0);
        clear_copies(&dir);
        let read = read_back(&path, crate::batch::Shape::Otel, &going_on(&path)).unwrap();
        let kept = read.damage.unwrap().kept.unwrap();
        assert_eq!(damaged_kept_bytes(&dir), 300);
        // Part of a copy that a server was stopped in the middle of, and a
        // file somebody put there: neither is a file a start kept.
        let (part, note) = (dir.join(DAMAGED_DIR).join(".shard-00+0000000000001-00000007.wal.copying"), dir.join(DAMAGED_DIR).join("looked-at.txt"));
        std::fs::write(&part, [0u8; 70]).unwrap();
        std::fs::write(&note, b"on Tuesday").unwrap();
        assert_eq!(damaged_kept_bytes(&dir), 300);
        // A start clears the first and leaves everything else.
        clear_copies(&dir);
        assert_eq!((part.exists(), note.exists(), std::fs::read(&kept).unwrap()), (false, true, vec![0xffu8; 300]));
        assert_eq!(damaged_kept_bytes(&dir), 300);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn the_key_of_a_request_that_does_not_read_back_is_not_kept_when_its_file_is_let_go() {
        let shape = crate::batch::Shape::Otel;
        let (a, c) = (request(3), request(2));
        // Three requests with their keys, the second whole by its checksum
        // and no request: it does not decompress.
        let frames = [frame_of(&a, Encoding::Identity, Some([1; 16])), frame_of(b"nothing that was compressed", Encoding::Zstd, Some([2; 16])), frame_of(&c, Encoding::Identity, Some([3; 16]))];
        let (dir, path) = file_of("unread-key", &[&frames[0], &frames[1], &frames[2]]);
        // A start that goes on replays the other two, and remembers them.
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!(past(&read), frames[1].len() as u64);
        assert_eq!(read.segment.unwrap().keys, vec![[1; 16], [3; 16]]);
        // Their rows are committed, and the server stops before it has let
        // go of the file. The start after it lets go of it, and keeps the
        // keys of the two whose rows the table has: the sender of the
        // second, sending it again, is not told that it was taken.
        let committed = recorded(&record(1, [path.clone()]));
        let (replay, gone) = left(&dir, shape, &committed, &Most::written_down()).unwrap();
        assert_eq!((replay.len(), gone, path.exists()), (0, 1, false));
        let kept: Vec<PathBuf> = std::fs::read_dir(dir.join("seen")).unwrap().map(|entry| entry.unwrap().path()).collect();
        assert_eq!(kept.len(), 1);
        assert_eq!(std::fs::read(&kept[0]).unwrap(), [[1u8; 16], [3u8; 16]].concat());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_damaged_file_is_kept_as_it_was_found_and_nothing_kept_is_replayed_or_deleted() {
        use std::os::unix::fs::MetadataExt;
        let shape = crate::batch::Shape::Otel;
        let (a, b, c) = (request(3), request(2), request(4));
        let (fa, fb, fc) = (frame_of(&a, Encoding::Identity, None), frame_of(&b, Encoding::Identity, None), frame_of(&c, Encoding::Identity, None));
        let mut spoiled = fb.clone();
        spoiled[FRAME_HEADER + 2] ^= 0x01;
        let found = [&fa[..], &spoiled[..], &fc[..]].concat();
        // The log of a table, under the server's directory.
        let root = std::env::temp_dir().join(format!("siglake-wal-kept-{}", uuid::Uuid::now_v7().simple()));
        let log = root.join("tables").join("acme.logs");
        let path = log.join("shard-03").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &found).unwrap();
        let at = AtDamage { stop: false, root: root.clone(), most: Most::written_down() };
        let read = read_back(&path, shape, &at).unwrap();
        assert_eq!(read.segment.unwrap().payloads, vec![a.clone(), c.clone()]);
        // Named by where the file was, so that no other file of any table
        // or thread has the name, and not as a segment is named.
        let kept = read.damage.unwrap().kept.unwrap();
        assert_eq!(kept, root.join(DAMAGED_DIR).join("tables+acme.logs+shard-03+0000000000001-00000000.wal.kept"));
        assert_eq!(std::fs::read(&kept).unwrap(), found);
        // The same file under a second name: it takes no room.
        let (is, was) = (std::fs::metadata(&kept).unwrap(), std::fs::metadata(&path).unwrap());
        assert_eq!((is.ino(), is.nlink()), (was.ino(), 2));
        assert_eq!(damaged_kept_bytes(&root), found.len() as u64);
        // A start that stopped before the file's rows were committed finds
        // the file again: it is kept already, and not a second time.
        let again = read_back(&path, shape, &at).unwrap().damage.unwrap().kept.unwrap();
        assert_eq!((again, std::fs::read_dir(root.join(DAMAGED_DIR)).unwrap().count()), (kept.clone(), 1));
        // Nothing kept is taken for a segment, whatever it is named: a file
        // named as a segment is one is put there to show it. Nor is the
        // file a server's hold is on, nor a directory named as a segment.
        let stray = root.join(DAMAGED_DIR).join("0000000000001-00000007.wal");
        std::fs::write(&stray, &fa).unwrap();
        std::fs::write(root.join(HELD_FILE), b"1").unwrap();
        std::fs::create_dir_all(log.join("shard-03").join("0000000000001-00000009.wal")).unwrap();
        std::fs::create_dir_all(root.join("tables").join("acme.wal")).unwrap();
        assert_eq!(left(&root, crate::batch::Shape::Otel, &HashSet::new(), &Most::written_down()).unwrap(), (Vec::new(), 0));
        assert_eq!(left(&log, crate::batch::Shape::Otel, &HashSet::new(), &Most::written_down()).unwrap(), (vec![path.clone()], 0));
        // The file's rows are committed and the log lets go of it: what
        // was kept stays, byte for byte.
        let committed = recorded(&record(1, [path.clone()]));
        assert_eq!(left(&log, crate::batch::Shape::Otel, &committed, &Most::written_down()).unwrap(), (Vec::new(), 1));
        assert!(!path.exists());
        assert_eq!((std::fs::read(&kept).unwrap(), std::fs::read(&stray).unwrap()), (found.clone(), fa.clone()));
        // Where the file system gives no second name, a copy. And a file
        // of the same name that holds something else is kept beside the
        // first, not over it.
        let other = [&spoiled[..], &fc[..]].concat();
        std::fs::write(&path, &other).unwrap();
        let copy = keep_damaged_as(&root, &path, false).unwrap();
        assert_eq!(copy, root.join(DAMAGED_DIR).join("tables+acme.logs+shard-03+0000000000001-00000000.wal.1.kept"));
        assert_ne!(std::fs::metadata(&copy).unwrap().ino(), std::fs::metadata(&path).unwrap().ino());
        assert_eq!((std::fs::read(&copy).unwrap(), std::fs::read(&kept).unwrap()), (other.clone(), found.clone()));
        // A copy is known again by what it holds.
        assert_eq!(keep_damaged_as(&root, &path, false).unwrap(), copy);
        // What a start kept is counted, by its name: not what else is there.
        assert_eq!(damaged_kept_bytes(&root), (found.len() + other.len()) as u64);
        // Where the file cannot be kept the start says so, and goes on
        // with what can be read.
        let blocked = std::env::temp_dir().join(format!("siglake-wal-not-kept-{}", uuid::Uuid::now_v7().simple()));
        let path = blocked.join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &found).unwrap();
        std::fs::write(blocked.join(DAMAGED_DIR), b"").unwrap();
        let read = read_back(&path, shape, &AtDamage { stop: false, root: blocked.clone(), most: Most::written_down() }).unwrap();
        let damage = read.damage.as_ref().unwrap();
        assert!(damage.kept.is_err() && !damage.stays, "{damage:?}");
        assert!(damage.said(&blocked).contains(&format!("could not be kept under {}", blocked.join(DAMAGED_DIR).display())) && damage.said(&blocked).contains("it is deleted, as every file of the log is, when the rows replayed from it are committed"), "{}", damage.said(&blocked));
        assert_eq!(read.segment.unwrap().payloads, vec![a, c]);
        // One with no request that reads back has nothing to replay, and a
        // file of nothing is deleted at once: not this one, which would be
        // gone unseen. It stays where it is, for the next start to find.
        let not_zipped = frame_of(b"\x28\xb5\x2f\xfd and nothing a decompressor reads", Encoding::Zstd, None);
        let alone = blocked.join("shard-00").join("0000000000001-00000001.wal");
        std::fs::write(&alone, &not_zipped).unwrap();
        for _ in 0..2 {
            let read = read_back(&alone, shape, &AtDamage { stop: false, root: blocked.clone(), most: Most::written_down() }).unwrap();
            let damage = read.damage.as_ref().unwrap();
            assert!(read.segment.is_none() && !read.deleted && damage.stays && damage.kept.is_err());
            assert!(damage.said(&blocked).contains("it is left where it is, and the next start finds it again"), "{}", damage.said(&blocked));
            assert_eq!(std::fs::read(&alone).unwrap(), not_zipped);
        }
        // Where it can be kept, it is, and the log lets go of it at once.
        std::fs::remove_file(blocked.join(DAMAGED_DIR)).unwrap();
        let read = read_back(&alone, shape, &AtDamage { stop: false, root: blocked.clone(), most: Most::written_down() }).unwrap();
        let kept = read.damage.as_ref().unwrap().kept.clone().unwrap();
        assert!(read.segment.is_none() && read.deleted && !alone.exists());
        assert_eq!(std::fs::read(&kept).unwrap(), not_zipped);
        std::fs::remove_dir_all(&root).ok();
        std::fs::remove_dir_all(&blocked).ok();
    }

    /// More than three gibibytes of memory for some seconds: run by name
    /// (`cargo test --release -- --ignored however_large`).
    #[test]
    #[ignore = "takes more than 3 GiB of memory"]
    fn a_request_is_read_back_however_large_it_decompresses() {
        fn field(number: u8, body: &[u8]) -> Vec<u8> {
            let mut out = Vec::with_capacity(body.len() + 11);
            out.push(number << 3 | 2);
            let mut n = body.len();
            while n >= 0x80 {
                out.push((n & 0x7f) as u8 | 0x80);
                n >>= 7;
            }
            out.push(n as u8);
            out.extend_from_slice(body);
            out
        }
        // One log record whose body is a little more than a gibibyte of
        // one letter: a server told it may take as much takes it, and
        // keeps it in the log as its sender compressed it.
        let mut large = vec![b'a'; (1 << 30) + (1 << 20)];
        for number in [1, 5, 2, 2, 1] {
            large = field(number, &large);
        }
        assert_eq!(crate::batch::Shape::Otel.count_rows(&large).unwrap(), 1);
        let zipped = crate::bench::compress(Encoding::Zstd, &large).unwrap();
        let bytes = large.len();
        drop(large);
        let (before, after) = (request(20), request(30));
        let (dir, path) = file_of("large", &[&frame_of(&before, Encoding::Identity, None), &frame_of(&zipped, Encoding::Zstd, Some([3; 16])), &frame_of(&after, Encoding::Identity, None)]);
        // It is read back, and so is the request after it.
        let read = read_back(&path, crate::batch::Shape::Otel, &stopping(&path)).unwrap();
        assert_eq!((read.torn, past(&read), read.deleted), (0, 0, false));
        let segment = read.segment.unwrap();
        assert_eq!((segment.payloads.len(), segment.records, segment.keys), (3, 51, vec![[3; 16]]));
        assert_eq!(segment.payloads[1].len(), bytes);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A body is what all of its gzip members or zstd frames hold, taken as
    /// read back: of a request that was logged as it arrived, the rows
    /// counted when it was answered are those that are replayed.
    #[test]
    fn a_body_of_several_members_is_read_back_as_it_was_taken() {
        let shape = crate::batch::Shape::Otel;
        for encoding in [Encoding::Gzip, Encoding::Zstd] {
            let (a, b, c) = (request(20), request(3), request(30));
            let body = [&a, &b, &c].map(|part| crate::bench::compress(encoding, part).unwrap()).concat();
            let taken = crate::wire::inflate(encoding, Bytes::from(body.clone()), 1 << 20).unwrap();
            assert_eq!(shape.count_rows(&taken).unwrap(), 53);
            let (dir, path) = file_of("members", &[&frame_of(&body, encoding, Some([1; 16])), &frame_of(&b, Encoding::Identity, None)]);
            let read = read_back(&path, shape, &stopping(&path)).unwrap();
            assert_eq!((read.torn, past(&read), read.deleted), (0, 0, false));
            let segment = read.segment.unwrap();
            assert_eq!((segment.payloads, segment.records), (vec![taken, b.clone()], 56));
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// 1.0.1 and earlier took of a gzip body its first member, counted that
    /// and answered for it, whatever came after. Its log holds such bodies:
    /// what was acknowledged is replayed.
    #[test]
    fn a_body_that_was_taken_by_its_first_member_is_replayed_for_no_less() {
        let shape = crate::batch::Shape::Otel;
        let zip = |part: &[u8]| crate::bench::compress(Encoding::Gzip, part).unwrap();
        let (a, b, after) = (request(3), request(2), request(4));
        // A mebibyte of nothing, and three of rows.
        let nothing = zip(&vec![0; 1 << 20]);
        let empties = zip(&crate::room::tests::request(shape, 10, 90_000, &[]));
        let most = Most { inflated: 8 << 20, rows: 200_000, together: 64 << 20, ..Most::written_down() };
        let both = Bytes::from([&a[..], &b[..]].concat());
        for (body, rows, replayed, others, what) in [
            (zip(&a), 3, &a, None, "one member"),
            ([zip(&a), zip(&b)].concat(), 5, &both, None, "two that are requests"),
            ([zip(&a), b"\n".to_vec()].concat(), 3, &a, None, "a new line after it"),
            ([zip(&a), b"\r\n".to_vec()].concat(), 3, &a, None, "the same of two bytes"),
            ([zip(&a), vec![0; 600]].concat(), 3, &a, None, "bytes to a block's end"),
            ([zip(&a), b"{\"resourceLogs\": []}".to_vec()].concat(), 3, &a, None, "text after it"),
            ([zip(&a), zip(&b), b"\n".to_vec()].concat(), 5, &both, None, "a new line after two"),
            ([zip(&a), zip(&b), zip(&b)[..20].to_vec()].concat(), 5, &both, Some(None), "a third that is cut short"),
            ([zip(&a), zip(b"no request at all")].concat(), 3, &a, Some(None), "a second that is no request"),
            ([zip(&a), nothing.repeat(9)].concat(), 3, &a, Some(None), "more bytes than a request may be"),
            ([zip(&a), empties.repeat(3)].concat(), 3, &a, Some(Some(270_000)), "more rows than a request may have"),
        ] {
            // Followed from the file's beginning, and found after damage.
            for damaged in [&[][..], &[0xff; 9]] {
                let (dir, path) = file_of("first-member", &[damaged, &frame_of(&body, Encoding::Gzip, Some([1; 16])), &frame_of(&after, Encoding::Identity, None)]);
                let at = AtDamage { most, ..if damaged.is_empty() { stopping(&path) } else { going_on(&path) } };
                let read = read_back(&path, shape, &at).unwrap();
                assert_eq!((read.torn, past(&read)), (0, damaged.len() as u64), "{what}");
                let segment = read.segment.unwrap();
                assert!(segment.payloads == [replayed.clone(), after.clone()], "{what}: {:?}", segment.payloads.iter().map(Bytes::len).collect::<Vec<_>>());
                assert_eq!((segment.records, segment.keys.len()), (rows + 4, 1), "{what}");
                // Where that is the first alone, what is left out is known,
                // for the start to say.
                let data = Bytes::from([damaged, &frame_of(&body, Encoding::Gzip, None)].concat());
                let read = request_of(&data, &read_through(&data).frames[0], shape, &most, &mut Together::default()).ok().unwrap();
                let kept = zip(&a).len() + if rows > 3 { zip(&b).len() } else { 0 };
                let left = others.map(|rows: Option<u64>| (body.len() - kept, rows));
                assert_eq!(read.after.map(|after| (after.bytes, after.rows)), left, "{what}");
                std::fs::remove_dir_all(&dir).ok();
            }
        }
        // One member is what was taken, however much a server was told it
        // may hold: only what was found is held to what this one is told.
        let most = Most { inflated: 1 << 10, rows: 10, ..most };
        let one = zip(&crate::room::tests::request(shape, 10, 90_000, &[]));
        let (dir, path) = file_of("one-member", &[&frame_of(&one, Encoding::Gzip, None)]);
        assert_eq!(read_back(&path, shape, &AtDamage { most, ..stopping(&path) }).unwrap().segment.unwrap().records, 90_000);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_file_is_not_looked_through_for_ever_for_a_request_after_what_is_none() {
        let a = request(3);
        let fa = frame_of(&a, Encoding::Identity, None);
        // Places that could each be a frame: a length that fits, an
        // encoding, a body that begins as a request does, and a checksum
        // that does not hold.
        let mut places = Vec::new();
        for _ in 0..200 {
            let mut place = frame_of(&[0x0a; 300], Encoding::Identity, None);
            place[5] ^= 0xff;
            places.extend_from_slice(&place);
        }
        // After one whole request, with nothing before them that says a
        // request was being written: no end a stopped server leaves.
        // Looked through whole, each place summed once: nothing whole lies
        // after them, and that is known.
        let data = [&fa[..], &places[..]].concat();
        let read = read_through(&data);
        assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss, read.unsure), (1, 0, None, Some(fa.len()), false));
        assert_eq!(read.summed, (fa.len() - FRAME_HEADER) as u64 + 200 * 300);
        // With less work allowed than its places take: not known.
        let read = through_within(&data, data.len(), Most::WRITTEN_DOWN, 1000);
        assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss, read.unsure), (1, 0, None, Some(fa.len()), true));
        assert!(read.summed <= (fa.len() - FRAME_HEADER) as u64 + 1000);
        // What a stopped server could have left: the header of a request
        // longer than the file, and what was written of it, which holds
        // the places. They are looked at as after any bytes that are no
        // request, since damage to a length leaves such a header too:
        // with a file's work an end, and that is known; with less than
        // the places take, not known.
        let mut cut = frame_of(&[0x0a; 300], Encoding::Identity, None)[..FRAME_HEADER].to_vec();
        cut[..4].copy_from_slice(&(1u32 << 30).to_le_bytes());
        let data = [&fa[..], &cut[..], &places[..]].concat();
        let read = read_through(&data);
        assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss, read.unsure), (1, 0, Some(fa.len()), None, false));
        assert_eq!(read.summed, (fa.len() - FRAME_HEADER) as u64 + 200 * 300);
        for work in [0, 1000] {
            let read = through_within(&data, data.len(), Most::WRITTEN_DOWN, work);
            assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss, read.unsure), (1, 0, Some(fa.len()), None, true), "{work}");
            assert!(read.summed <= (fa.len() - FRAME_HEADER) as u64 + work);
        }
        let (dir, path) = file_of("unsure", &[&data]);
        let read = read_back(&path, crate::batch::Shape::Otel, &stopping(&path)).unwrap();
        assert_eq!((read.segment.map(|segment| segment.records), read.torn, read.damage.is_none()), (Some(3), (cut.len() + places.len()) as u64, true));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The system's allocator, which the tests of this crate run on, with
    /// what the thread that asks has asked of it counted: for the test
    /// below, of what looking a file through builds.
    struct Counting;

    thread_local! {
        /// Nothing to initialise and nothing to drop: read from within the
        /// allocator.
        static ASKED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
        /// The most bytes asked for at one time.
        static LARGEST: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// The most bytes this thread asks the allocator for at one time in
    /// `call`, with what that gives back.
    pub(crate) fn largest<T>(call: impl FnOnce() -> T) -> (T, usize) {
        LARGEST.with(|largest| largest.set(0));
        let out = call();
        (out, LARGEST.with(|largest| largest.get()))
    }

    /// How often this thread has asked the allocator for memory.
    fn asked() -> u64 {
        ASKED.with(|asked| asked.get())
    }

    // SAFETY: every call is the system allocator's own, with what it was
    // given; beside it only a counter of this thread's is added to.
    unsafe impl std::alloc::GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
            let _ = ASKED.try_with(|asked| asked.set(asked.get() + 1));
            let _ = LARGEST.try_with(|largest| largest.set(largest.get().max(layout.size())));
            unsafe { std::alloc::System.alloc(layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: std::alloc::Layout) -> *mut u8 {
            let _ = ASKED.try_with(|asked| asked.set(asked.get() + 1));
            let _ = LARGEST.try_with(|largest| largest.set(largest.get().max(layout.size())));
            unsafe { std::alloc::System.alloc_zeroed(layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: std::alloc::Layout, new_size: usize) -> *mut u8 {
            let _ = ASKED.try_with(|asked| asked.set(asked.get() + 1));
            let _ = LARGEST.try_with(|largest| largest.set(largest.get().max(new_size)));
            unsafe { std::alloc::System.realloc(ptr, layout, new_size) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
            unsafe { std::alloc::System.dealloc(ptr, layout) }
        }
    }

    #[global_allocator]
    static COUNTING: Counting = Counting;

    /// `len` bytes that come out the same each time and look like none.
    fn scrambled(len: usize) -> Vec<u8> {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut out = Vec::with_capacity(len + 8);
        while out.len() < len {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            out.extend_from_slice(&state.to_le_bytes());
        }
        out.truncate(len);
        out
    }

    #[test]
    fn a_file_is_looked_through_with_nothing_built_a_byte_and_each_request_summed_once() {
        let (a, b) = (request(3), request(2));
        let (fa, fb) = (frame_of(&a, Encoding::Identity, Some([1; 16])), frame_of(&b, Encoding::Identity, None));
        let frames = (fa.len() + fb.len() - 2 * FRAME_HEADER) as u64;
        const LEN: usize = 1 << 20;
        let text: Vec<u8> = b"what a sender wrote in a body, over and over. ".iter().copied().cycle().take(LEN).collect();
        // A megabyte that is no request, of four kinds, between two that
        // are. The first three hold no place that could be a frame: bytes
        // that name no encoding, lengths of nothing, letters.
        for (what, junk, places) in [("ones", vec![0xffu8; LEN], false), ("nothing", vec![0u8; LEN], false), ("text", text, false), ("scrambled", scrambled(LEN), true)] {
            let data = [&fa[..], &junk[..], &fb[..]].concat();
            let before = asked();
            let read = read_through(&data);
            let built = asked() - before;
            assert_eq!((read.frames.len(), read.damaged.clone(), read.torn, read.unsure), (2, vec![fa.len()..fa.len() + LEN], None, false), "{what}");
            // The two lists it gives back, and nothing for any byte of the
            // megabyte: an error built for each that is no frame was a
            // million of them here.
            assert!(built <= 8, "{what}: {built} allocations");
            // Each request's bytes once: the one found after the megabyte
            // is not summed again where the reading goes on from it.
            match places {
                false => assert_eq!(read.summed, frames, "{what}"),
                true => assert!(read.summed >= frames && read.summed <= frames + 16 * data.len() as u64 + (64 << 20), "{what}: {}", read.summed),
            }
            // And with nothing whole after it.
            let data = [&fa[..], &junk[..]].concat();
            let before = asked();
            let read = read_through(&data);
            let built = asked() - before;
            assert_eq!((read.frames.len(), read.damaged.len(), read.torn.or(read.amiss), read.unsure), (1, 0, Some(fa.len()), false), "{what}");
            assert!(built <= 8, "{what}: {built} allocations");
            if !places {
                assert_eq!(read.summed, (fa.len() - FRAME_HEADER) as u64, "{what}");
            }
        }
    }

    /// Not a test of anything: says how long 64 MiB that hold no whole
    /// request take to look through, as a start does after a kill that
    /// tore a large request. `cargo test --release --lib -- --ignored
    /// --nocapture how_long`, with and without `RUST_BACKTRACE=1`.
    #[test]
    #[ignore = "a measurement: 64 MiB looked through three times"]
    fn how_long_64_mib_that_hold_no_whole_request_take_to_look_through() {
        const LEN: usize = 64 << 20;
        let (random, zeros) = (scrambled(LEN), vec![0u8; LEN]);
        // One plain request of 64 MiB, its frame without its last block.
        let one = request(1000);
        let mut body = Vec::with_capacity(LEN + one.len());
        while body.len() < LEN {
            body.extend_from_slice(&one);
        }
        let mut cut = frame_of(&body, Encoding::Identity, Some([7; 16]));
        cut.truncate(cut.len() - 4096);
        // Requests of 4 KiB, each followed by a header that says a request
        // as long as the rest of the file, with a checksum that does not
        // hold.
        let few = request(10);
        let mut body = Vec::with_capacity(4096 + few.len());
        while body.len() < 4096 {
            body.extend_from_slice(&few);
        }
        let whole = frame_of(&body, Encoding::Identity, None);
        let mut claims = Vec::with_capacity(LEN);
        while claims.len() + 2 * (whole.len() + FRAME_HEADER) < LEN {
            claims.extend_from_slice(&whole);
            let rest = LEN - claims.len() - FRAME_HEADER;
            claims.extend_from_slice(&[&(rest as u32).to_le_bytes()[..], &0xdead_beefu32.to_le_bytes()[..], &[0u8][..]].concat());
        }
        claims.resize(LEN, 0x0a);
        for (what, data) in [
            ("random bytes", &random),
            ("zeros", &zeros),
            ("one request cut short at its end", &cut),
            ("requests of 4 KiB, each followed by a header that says the rest of the file", &claims),
        ] {
            let began = Instant::now();
            let read = read_through(data);
            eprintln!(
                "{what}: {} bytes looked through in {:.3} s ({} whole requests, {} stretches of damage, an end at {:?}, not looked through: {})",
                data.len(),
                began.elapsed().as_secs_f64(),
                read.frames.len(),
                read.damaged.len(),
                read.torn.or(read.amiss),
                read.unsure
            );
        }
    }

    /// Not a test of anything: says what it costs to look through a
    /// request cut short whose bytes are as good as random, as those of
    /// a compressed request are, by how much of it was written: the
    /// bytes summed for checksums that do not hold, beside what a file
    /// of that length is given and what is reckoned (`R^3 / (3 * 2^48)`),
    /// and whether the look ran out. Three stretches of bytes for each
    /// length. `cargo test --release --lib -- --ignored --nocapture
    /// how_long_a_request_cut_short`.
    #[test]
    #[ignore = "a measurement: requests cut short of 16, 64 and 128 MiB looked through"]
    fn how_long_a_request_cut_short_of_bytes_as_good_as_random_takes_to_look_through() {
        let random = scrambled(3 * (128 << 20));
        for mib in [10usize, 16, 64, 128] {
            let len = mib << 20;
            for stretch in 0..3 {
                // The header of a compressed request a block longer than
                // what follows it, and that much of its body.
                let mut data = Vec::with_capacity(FRAME_HEADER + len);
                data.extend_from_slice(&((len + 4096) as u32).to_le_bytes());
                data.extend_from_slice(&0x5eed_5eedu32.to_le_bytes());
                data.push(Encoding::Zstd.to_byte());
                data.extend_from_slice(&random[stretch * len..(stretch + 1) * len]);
                let began = Instant::now();
                let read = read_through(&data);
                eprintln!(
                    "a request cut short after {mib} MiB, stretch {stretch}: looked through in {:.3} s, {} bytes summed in vain ({} reckoned), of {} a file of its length is given; whole requests {}, an end at {:?}, not looked through: {}",
                    began.elapsed().as_secs_f64(),
                    read.summed,
                    (len as u128).pow(3) / (3 << 48),
                    16 * data.len() as u64 + (64 << 20),
                    read.frames.len(),
                    read.torn.or(read.amiss),
                    read.unsure
                );
            }
        }
    }

    /// A request sent plain whose bytes hold what passes for a frame, right
    /// checksum and all: `inner` as a frame, in the middle of a body that
    /// begins as a request does.
    fn holding(inner: &[u8]) -> Vec<u8> {
        [&b"\x0a\x05plain"[..], &scrambled(400)[..], inner, &scrambled(300)[..]].concat()
    }

    /// A frame whose body is a zstd frame's header that says it holds
    /// `size` bytes, and no more: what a sender can put in a request for
    /// a start to find.
    fn says_it_holds(size: u64) -> Vec<u8> {
        frame_of(&[&[0x28, 0xb5, 0x2f, 0xfd, 0xe0][..], &size.to_le_bytes()[..], &[0u8; 24][..]].concat(), Encoding::Zstd, None)
    }

    #[test]
    fn a_request_cut_short_that_holds_a_whole_request_is_said_as_damage_which_its_sender_can_bring_about() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-senders-{}", uuid::Uuid::now_v7().simple()));
        let shard = dir.join("shard-00");
        std::fs::create_dir_all(&shard).unwrap();
        let path = shard.join("0000000000001-00000000.wal");
        let shape = crate::batch::Shape::Otel;
        let (fa, forged) = (frame_of(&request(3), Encoding::Identity, None), frame_of(&request(5), Encoding::Identity, Some([7; 16])));
        // The request a sender sent plain, with a whole frame in its bytes,
        // and a kill while the server wrote it: its header and, of its
        // body, as much as holds the forged frame and some more. A length
        // that damage changed reads the same, with acknowledged requests
        // after it, so it is not passed over as a torn end.
        let theirs = frame_of(&holding(&forged), Encoding::Identity, None);
        let within = FRAME_HEADER + 7 + 400;
        for keep in [within + forged.len() + 13, theirs.len() - 1] {
            let data = [&fa[..], &theirs[..keep]].concat();
            // The frame before it, the one found, and the bytes between as
            // damage that begins at a header reaching past the file's end.
            let read = read_through(&data);
            assert_eq!((read.frames.len(), read.damaged.clone(), read.reaches, read.unsure), (2, vec![fa.len()..fa.len() + within], true, false), "{keep}");
            assert!(!read.frames[0].found && read.frames[1].found);
            // A server told to stop at damage stops, and says both things
            // it can be; the file is as it was.
            std::fs::write(&path, &data).unwrap();
            let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().expect("a start told to stop"));
            assert!(
                err.contains(&format!("the {within} bytes from byte {} begin as a request that would end past the file's end, and a whole request lies after its beginning, at byte {}", fa.len(), fa.len() + within)),
                "{keep}: {err}"
            );
            assert!(err.contains("which whoever sends a request can bring about") && err.contains("nothing that was acknowledged is known to be lost") && err.contains("--wal-stop-at-damage"), "{keep}: {err}");
            assert!(!err.contains("never has"), "{keep}: {err}");
            assert_eq!(std::fs::read(&path).unwrap(), data);
            assert!(!dir.join(DAMAGED_DIR).exists());
            // One that goes on keeps the file, says the same, and replays
            // what was found as it replays any found request.
            let read = read_back(&path, shape, &going_on(&path)).unwrap();
            let damage = read.damage.as_ref().expect("damage");
            assert!(damage.what[0].contains("begin as a request that would end past the file's end") && damage.what[0].contains("which whoever sends a request can bring about"), "{keep}: {:?}", damage.what);
            // What follows the found one is left out too, as the end it
            // is or as bytes that are none, whichever they read as.
            assert_eq!((read.torn + damage.bytes, std::fs::read(damage.kept.as_ref().unwrap()).unwrap()), ((keep - forged.len()) as u64, data), "{keep}");
            let segment = read.segment.unwrap();
            assert_eq!((segment.records, segment.keys), (3 + 5, vec![[7; 16]]), "{keep}");
            std::fs::remove_dir_all(dir.join(DAMAGED_DIR)).unwrap();
        }
        // Without what it holds it is the torn end it always was, for
        // both starts: a request cut short with nothing whole in it.
        let data = [&fa[..], &theirs[..within + 20]].concat();
        for at in [stopping(&path), going_on(&path)] {
            std::fs::write(&path, &data).unwrap();
            let read = read_back(&path, shape, &at).unwrap();
            assert_eq!((read.segment.as_ref().map(|segment| segment.records), read.torn, read.damage.is_none()), (Some(3), within as u64 + 20, true));
            assert!(!dir.join(DAMAGED_DIR).exists());
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn one_bit_changed_in_the_length_of_a_request_in_the_middle_does_not_hide_the_requests_after_it() {
        let shape = crate::batch::Shape::Otel;
        let (a, c) = (request(3), request(7));
        let (fa, fb, fc) = (frame_of(&a, Encoding::Identity, None), frame_of(&request(5), Encoding::Identity, Some([7; 16])), frame_of(&c, Encoding::Identity, Some([9; 16])));
        let whole = [&fa[..], &fb[..], &fc[..]].concat();
        let between = fa.len()..fa.len() + fb.len();
        // Any bit of the second request's length: the third is read all
        // the same, and the second's bytes are what is left out.
        for bit in 0..32 {
            let mut data = whole.clone();
            data[fa.len() + bit / 8] ^= 1 << (bit % 8);
            let read = read_through(&data);
            assert_eq!((read.frames.len(), read.damaged.clone(), read.torn, read.amiss, read.unsure), (2, vec![between.clone()], None, None, false), "bit {bit}");
            // A length that reaches past the file's end, and is one a
            // server logs: said as that.
            let said = u32::from_le_bytes(data[fa.len()..fa.len() + 4].try_into().unwrap()) as usize;
            assert_eq!(read.reaches, fa.len() + FRAME_HEADER + said + 16 > data.len() && said <= Most::WRITTEN_DOWN, "bit {bit}");
        }
        // The sixteen megabytes more that one bit says: the header of a
        // request that would end past the file's end, which is what a
        // request cut short begins with. It is damage, said and kept, and
        // the request after it is replayed.
        let mut data = whole.clone();
        data[fa.len() + 3] ^= 1;
        assert!(read_through(&data).reaches);
        let (dir, path) = file_of("length-in-the-middle", &[&data]);
        let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().expect("a start told to stop"));
        assert!(
            err.contains(&format!("the log is damaged in {}: the {} bytes from byte {} begin as a request that would end past the file's end, and a whole request lies after its beginning, at byte {}", path.display(), fb.len(), between.start, between.end)),
            "{err}"
        );
        assert!(err.contains("Either damage changed the length of the request that begins there, which was acknowledged then, as were the requests after it, found here") && err.contains("--wal-stop-at-damage"), "{err}");
        assert_eq!(std::fs::read(&path).unwrap(), data);
        assert!(!dir.join(DAMAGED_DIR).exists());
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        let damage = read.damage.as_ref().expect("damage");
        assert_eq!((read.torn, damage.bytes, damage.what.len(), std::fs::read(damage.kept.as_ref().unwrap()).unwrap()), (0, fb.len() as u64, 1, data));
        let segment = read.segment.unwrap();
        assert_eq!((segment.payloads, segment.keys, segment.records), (vec![a, c], vec![[9; 16]], 10));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_requests_found_in_one_file_are_held_together_to_what_one_file_holds() {
        let shape = crate::batch::Shape::Otel;
        let (a, b, forty) = (request(3), request(5), request(40));
        let (fa, fb) = (frame_of(&a, Encoding::Identity, None), frame_of(&b, Encoding::Identity, Some([5; 16])));
        // What a sender can put into one request: frames that each
        // decompress to much more than they take, one after another.
        const FORGED: usize = 5;
        let zipped = crate::bench::compress(Encoding::Zstd, &forty).unwrap();
        let forged: Vec<Vec<u8>> = (0..FORGED).map(|n| frame_of(&zipped, Encoding::Zstd, Some([n as u8 + 1; 16]))).collect();
        let body = [&b"\x0a\x05plain"[..], &scrambled(400)[..], &forged.concat()[..], &scrambled(300)[..]].concat();
        // The request that held them, damaged, and an honest one after it.
        let mut theirs = frame_of(&body, Encoding::Identity, None);
        theirs[5] ^= 0xff;
        let data = [&fa[..], &theirs[..], &fb[..]].concat();
        let first = fa.len() + FRAME_HEADER + 7 + 400;
        let (dir, path) = file_of("found-together", &[&data]);
        let read = read_through(&data);
        assert_eq!((read.frames.len(), read.frames.iter().filter(|frame| frame.found).count(), read.damaged.len()), (1 + FORGED + 1, FORGED + 1, 2));
        // A start that holds a file's found requests to two of them and a
        // half: two are replayed, and the three after them are left out
        // with the honest one, said in one line, the file kept.
        let at = AtDamage { most: Most { together: forty.len() * 5 / 2, ..Most::written_down() }, ..going_on(&path) };
        let read = read_back(&path, shape, &at).unwrap();
        let damage = read.damage.as_ref().expect("damage");
        let left_out = (FORGED - 2) * forged[0].len() + fb.len();
        assert!(
            damage.what.iter().any(|said| said.starts_with(&format!("{} requests found from byte {} on, {left_out} bytes of the file, were left out: with the requests found before them in this file, read back or not, they hold more than the requests of one file do ({} bytes decompressed", FORGED - 1, first + 2 * forged[0].len(), forty.len() * 5 / 2))),
            "{:?}",
            damage.what
        );
        assert_eq!(damage.what.len(), 3, "{:?}", damage.what);
        assert_eq!((damage.bytes, std::fs::read(damage.kept.as_ref().unwrap()).unwrap()), ((FRAME_HEADER + 7 + 400 + 300 + left_out) as u64, data.clone()));
        let segment = read.segment.unwrap();
        assert_eq!((segment.records, segment.keys, segment.bytes), (3 + 2 * 40, vec![[1; 16], [2; 16]], a.len() + 2 * forty.len()));
        std::fs::remove_dir_all(dir.join(DAMAGED_DIR)).unwrap();
        // Held to the rows of two requests: five of forty rows are that
        // where a request has a hundred, and the honest one is one more.
        std::fs::write(&path, &data).unwrap();
        let at = AtDamage { most: Most { rows: 100, ..Most::written_down() }, ..going_on(&path) };
        let read = read_back(&path, shape, &at).unwrap();
        let damage = read.damage.as_ref().expect("damage");
        assert!(damage.what.iter().any(|said| said.starts_with(&format!("1 requests found from byte {} on, {} bytes of the file, were left out", data.len() - fb.len(), fb.len())) && said.contains("or 200 rows")), "{:?}", damage.what);
        assert_eq!(read.segment.unwrap().records, 3 + 5 * 40);
        std::fs::remove_dir_all(dir.join(DAMAGED_DIR)).unwrap();
        // With room for them all, all are replayed, as before.
        std::fs::write(&path, &data).unwrap();
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!((read.segment.unwrap().records, read.damage.unwrap().what.len()), (3 + 5 * 40 + 5, 2));
        // And the keys of a file that was committed are those of the
        // requests a start replayed of it, under the same bound.
        let mut held = Together::default();
        let most = Most { together: forty.len() * 5 / 2, ..Most::written_down() };
        let data = Bytes::from(data);
        let read_as: Vec<bool> = read_through(&data).frames.iter().map(|frame| request_of(&data, frame, shape, &most, &mut held).is_ok()).collect();
        assert_eq!(read_as, [true, true, true, false, false, false, false]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn what_a_start_decompresses_of_the_found_requests_of_one_file_is_bounded_whatever_comes_of_each() {
        use std::io::Write;
        let shape = crate::batch::Shape::Otel;
        let (a, b, forty) = (request(3), request(5), request(40));
        let (fa, fb) = (frame_of(&a, Encoding::Identity, None), frame_of(&b, Encoding::Identity, Some([5; 16])));
        // The most a request may hold here, decompressed, and the room of
        // one file: three such requests and a half.
        let size = forty.len();
        let most = || Most { inflated: size, rows: 10, together: size * 7 / 2, ..Most::written_down() };
        let zipped = |raw: &[u8]| crate::bench::compress(Encoding::Zstd, raw).unwrap();
        let streamed = |raw: &[u8]| {
            let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
            // The smallest window: a frame is refused unread where its
            // window is more than what it may decompress to.
            encoder.set_parameter(zstd::zstd_safe::CParameter::WindowLog(10)).unwrap();
            encoder.write_all(raw).unwrap();
            encoder.finish().unwrap()
        };
        // Each way a found request is refused once a start has
        // decompressed it, or in decompressing it, each holding the most
        // a request may: forty rows where a request has ten; bytes that
        // are no rows, a field that says it is longer than they are; a
        // frame that says nothing of its size and holds a byte more than
        // a request may; and one that says its size and breaks off at
        // its end.
        let no_rows = [&[0x0a, 0xff, 0xff, 0xff, 0x7f][..], &vec![0u8; size - 5][..]].concat();
        let cut = zipped(&forty);
        let ways: [(&str, Vec<u8>); 4] = [
            ("it has more rows than any request a server takes", zipped(&forty)),
            ("its rows cannot be counted", zipped(&no_rows)),
            ("it is larger than any request a server takes", streamed(&vec![0u8; size + 1])),
            ("it does not decompress", cut[..cut.len() - 4].to_vec()),
        ];
        // What a sender can put into one request: eight such frames, one
        // after another. The request that held them, damaged, and an
        // honest one after it.
        const FORGED: usize = 8;
        for (why, body) in ways {
            let forged: Vec<Vec<u8>> = (0..FORGED).map(|n| frame_of(&body, Encoding::Zstd, Some([n as u8 + 1; 16]))).collect();
            let mut theirs = frame_of(&holding(&forged.concat()), Encoding::Identity, None);
            theirs[5] ^= 0xff;
            let data = [&fa[..], &theirs[..], &fb[..]].concat();
            let first = fa.len() + FRAME_HEADER + 7 + 400;
            let (dir, path) = file_of("found-refused", &[&data]);
            let read = read_through(&data);
            assert_eq!((read.frames.len(), read.frames.iter().filter(|frame| frame.found).count()), (1 + FORGED + 1, FORGED + 1), "{why}");
            // Three are decompressed and refused, each said for what it
            // is. They took the room of the file: the fourth finds half a
            // request's, and it and the four after it are left out with
            // the honest one, none of them decompressed, said in one
            // line, the file kept.
            FOUND_ASKED.with(|asked| asked.borrow_mut().1 = 0);
            let read = read_back(&path, shape, &AtDamage { most: most(), ..going_on(&path) }).unwrap();
            let decompressed = FOUND_ASKED.with(|asked| asked.borrow().1);
            let damage = read.damage.as_ref().expect("damage");
            assert_eq!(damage.what.iter().filter(|said| said.ends_with(&format!("does not read back as a request ({why})"))).count(), 3, "{why}: {:?}", damage.what);
            let left_out = (FORGED - 3) * forged[0].len() + fb.len();
            assert!(
                damage.what.iter().any(|said| said.starts_with(&format!("{} requests found from byte {} on, {left_out} bytes of the file, were left out: with the requests found before them in this file, read back or not, they hold more", FORGED - 3 + 1, first + 3 * forged[0].len()))),
                "{why}: {:?}",
                damage.what
            );
            assert_eq!((damage.what.len(), std::fs::read(damage.kept.as_ref().unwrap()).unwrap()), (2 + 3 + 1, data.clone()), "{why}: {:?}", damage.what);
            assert_eq!(read.segment.unwrap().records, 3, "{why}");
            // What was decompressed in all of that: three times the most
            // a request may, and of the fourth no more than the room that
            // was left and the byte that shows it to hold more. Not eight
            // times.
            assert!((3 * size..=most().together + 1).contains(&decompressed), "{why}: {decompressed} of {}", most().together);
            // And the keys of the file, once it is committed, are asked
            // under the same bound in the same way.
            let (mut held, data) = (Together::default(), Bytes::from(data));
            FOUND_ASKED.with(|asked| asked.borrow_mut().1 = 0);
            let read_as: Vec<bool> = read_through(&data).frames.iter().map(|frame| request_of(&data, frame, shape, &most(), &mut held).is_ok()).collect();
            assert_eq!(read_as, [&[true][..], &[false; FORGED + 1][..]].concat(), "{why}");
            assert_eq!((held.bytes, held.full), (FOUND_ASKED.with(|asked| asked.borrow().1), true), "{why}");
            assert!(held.bytes <= most().together + 1, "{why}: {}", held.bytes);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn what_a_start_says_of_one_file_is_held_to_a_size_however_many_frames_a_sender_put_there() {
        let shape = crate::batch::Shape::Otel;
        let fa = frame_of(&request(3), Encoding::Identity, None);
        // What a sender can put into one request: frames of ten bytes,
        // each whole by its checksum and none a request (one byte, a
        // field without its length). A kill inside the write of that
        // request leaves it cut short, with the frames in it.
        let tiny = frame_of(&[0x0a], Encoding::Identity, None);
        assert_eq!(tiny.len(), 10);
        const MANY: usize = 20_000;
        let header = [&((MANY * 10 + 1000) as u32).to_le_bytes()[..], &[0u8; 4][..], &[fa[8]][..]].concat();
        let data = [&fa[..], &header[..], &tiny.repeat(MANY)[..]].concat();
        let read = read_through(&data);
        assert_eq!((read.frames.len(), read.damaged.len(), read.reaches), (1 + MANY, 1, true));
        let (dir, path) = file_of("said-to-a-size", &[&data]);
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        let damage = read.damage.as_ref().expect("damage");
        // The first eight are said each by its own words, and the others
        // in one count: where they begin, how many, their bytes.
        let each = |what: &[String]| what.iter().filter(|said| said.starts_with("the request at byte ") && said.ends_with("does not read back as a request (its rows cannot be counted)")).count();
        assert_eq!(each(&damage.what), 8, "{:?}", &damage.what[..damage.what.len().min(12)]);
        let more = format!(
            "{} requests more, from byte {} on and {} bytes of the file together, are whole by their checksums and do not read back as requests (its rows cannot be counted)",
            MANY - 8,
            fa.len() + header.len() + 8 * 10,
            (MANY - 8) * 10
        );
        assert!(damage.what.contains(&more), "{:?}", &damage.what[..damage.what.len().min(12)]);
        assert_eq!((damage.what.len(), damage.bytes, read.segment.as_ref().unwrap().records), (1 + 8 + 1, (header.len() + MANY * 10) as u64, 3));
        // All of it in a line of a few KiB, where it was 115 bytes a frame.
        let said = damage.said(&dir).len();
        assert!(said < 8 << 10, "{said}");
        std::fs::remove_dir_all(&dir).unwrap();
        // And the stretches that are no request, of which bytes made for
        // it hold as many: a byte that is none before each such frame.
        let data = [&fa[..], &[&[0xff][..], &tiny[..]].concat().repeat(MANY)[..]].concat();
        let read = read_through(&data);
        assert_eq!((read.frames.len(), read.damaged.len(), read.reaches), (1 + MANY, MANY, false));
        let (dir, path) = file_of("said-to-a-size", &[&data]);
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        let damage = read.damage.as_ref().expect("damage");
        assert_eq!(damage.what.iter().filter(|said| said.starts_with("the 1 bytes from byte ") && said.contains("are no whole request, and a whole request lies after them")).count(), 8);
        let more = format!("{} stretches of bytes more, from byte {} on and {} bytes of the file together, are no whole request, each with a whole request after it", MANY - 8, fa.len() + 8 * 11, MANY - 8);
        assert!(damage.what.contains(&more), "{:?}", &damage.what[..damage.what.len().min(12)]);
        assert_eq!((each(&damage.what), damage.what.len(), damage.bytes), (8, 8 + 1 + 8 + 1, (MANY * 11) as u64));
        let said = damage.said(&dir).len();
        assert!(said < 8 << 10, "{said}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_file_is_kept_as_it_was_found_before_any_request_found_in_it_is_decompressed() {
        let shape = crate::batch::Shape::Otel;
        let frames = [frame_of(&request(3), Encoding::Identity, None), frame_of(&request(7), Encoding::Identity, None), frame_of(&request(5), Encoding::Identity, None)];
        // A byte changed in the second of three requests: the third is found.
        let mut data = frames.concat();
        data[frames[0].len() + FRAME_HEADER + 4] ^= 0x20;
        let (dir, path) = file_of("kept-first", &[&data]);
        let asked = std::rc::Rc::new(std::cell::Cell::new(0usize));
        let (kept_under, count) = (dir.join(DAMAGED_DIR), asked.clone());
        FOUND_ASKED.with(|hook| {
            hook.borrow_mut().0 = Some(Box::new(move || {
                // Under `damaged` already, as the found request is about
                // to be asked: a start that does not live through what
                // it finds has kept the file, and has said so.
                assert_eq!(std::fs::read_dir(&kept_under).map(|kept| kept.count()).unwrap_or(0), 1, "not kept before a found request is decompressed");
                count.set(count.get() + 1);
            }))
        });
        let read = read_back(&path, shape, &going_on(&path));
        FOUND_ASKED.with(|hook| hook.borrow_mut().0 = None);
        let read = read.unwrap();
        assert_eq!((asked.get(), read.segment.unwrap().records), (1, 3 + 5));
        assert_eq!(std::fs::read(read.damage.unwrap().kept.unwrap()).unwrap(), data);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn bytes_made_for_it_use_up_what_a_file_is_looked_through_with_in_a_request_of_tens_of_kib() {
        let fa = frame_of(&request(3), Encoding::Identity, None);
        let plain = fa[8];
        // A request cut short, as a kill in the middle of its write
        // leaves one, of `len` bytes that are units of ten: a header that
        // says a plain request of half of them all, and the byte a plain
        // request begins with. Every tenth byte of its first half passes
        // for the beginning of a request that long and costs a checksum
        // over it: `len` squared over forty, summed in vain, where bytes
        // as good as random cost next to nothing.
        let cut_short = |len: usize| {
            let unit = [&((len / 2) as u32).to_le_bytes()[..], &[0xa5; 4][..], &[plain, 0x0a][..]].concat();
            // Its own header says more bytes than the file has left.
            let header = [&((len + 1000) as u32).to_le_bytes()[..], &[0u8; 4][..], &[plain][..]].concat();
            [&fa[..], &header[..], &unit.repeat(len / 10)[..]].concat()
        };
        // 32 KiB of them are looked through: a torn end, and no more.
        let data = cut_short(32 << 10);
        let read = read_through(&data);
        assert_eq!((read.torn, read.unsure, read.damaged.len(), read.frames.len()), (Some(fa.len()), false, 0, 1));
        assert!(read.summed > 16 << 20, "{}", read.summed);
        // 64 KiB use up what the file is given: sixteen times its length
        // and 64 MiB. It is not looked through to its end, and is said so.
        let data = cut_short(64 << 10);
        let read = read_through(&data);
        assert_eq!((read.torn, read.unsure, read.damaged.len(), read.frames.len()), (Some(fa.len()), true, 0, 1));
        assert!(read.summed <= 16 * data.len() as u64 + (64 << 20) + fa.len() as u64, "{}", read.summed);
    }

    #[test]
    fn a_frame_that_was_found_is_held_to_what_a_server_takes_and_one_that_says_more_does_not_read_back() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-found-{}", uuid::Uuid::now_v7().simple()));
        let shard = dir.join("shard-00");
        std::fs::create_dir_all(&shard).unwrap();
        let path = shard.join("0000000000001-00000000.wal");
        let shape = crate::batch::Shape::Otel;
        let (fa, fb, forged) = (frame_of(&request(3), Encoding::Identity, None), frame_of(&request(5), Encoding::Identity, None), says_it_holds(1 << 62));
        // The server's own writing, followed from the file's first byte,
        // is held to no bound of the start's; what is found is.
        let read = read_through(&[&fa[..], &fb[..]].concat());
        assert!(read.frames.iter().all(|frame| !frame.found));
        // Two ways a start comes to find a frame: in a request of a sender's
        // whose own frame was damaged (one byte of its body), and after
        // bytes of nothing in the middle of a file.
        let mut theirs = frame_of(&holding(&forged), Encoding::Identity, None);
        theirs[FRAME_HEADER + 3] ^= 0x10;
        let after_nothing = [&[0u8; 700][..], &forged[..]].concat();
        for (what, between) in [("a damaged request of a sender's", &theirs), ("bytes of nothing", &after_nothing)] {
            let data = [&fa[..], &between[..], &fb[..]].concat();
            let read = read_through(&data);
            // The forged frame is found, and so is the server's own after it: both are held to the bounds.
            assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss), (3, 2 - usize::from(what == "bytes of nothing"), None, None), "{what}");
            assert_eq!(read.frames.iter().map(|frame| frame.found).collect::<Vec<_>>(), [false, true, true], "{what}");
            // The start comes up: the frame that says 2^62 bytes does not
            // read back, is said, and the file is kept; what can be read
            // is replayed.
            std::fs::write(&path, &data).unwrap();
            let read = read_back(&path, shape, &going_on(&path)).unwrap();
            let damage = read.damage.expect("damage");
            assert_eq!(read.segment.map(|segment| segment.records), Some(8), "{what}");
            assert!(damage.what.iter().any(|said| said.contains("is whole by its checksum and does not read back as a request (it is larger than any request a server takes)")), "{what}: {:?}", damage.what);
            assert_eq!(std::fs::read(damage.kept.as_ref().unwrap()).unwrap(), data, "{what}");
            // Told to stop, it stops and says the file, as at any damage.
            std::fs::write(&path, &data).unwrap();
            let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().expect("damage"));
            assert!(err.contains(&format!("the log is damaged in {}", path.display())), "{what}: {err}");
            std::fs::remove_dir_all(dir.join(DAMAGED_DIR)).unwrap();
        }
        // The bound is what a server takes and not what the machine has: a
        // found frame that says 2 GiB, which a machine may well give, is
        // not asked of it.
        let data = [&fa[..], &[0u8; 700][..], &says_it_holds(2 << 30)[..], &fb[..]].concat();
        std::fs::write(&path, &data).unwrap();
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!(read.segment.map(|segment| segment.records), Some(8));
        let said = read.damage.expect("damage").what;
        assert!(said.iter().any(|said| said.contains("(it is larger than any request a server takes)")), "{said:?}");
        std::fs::remove_dir_all(dir.join(DAMAGED_DIR)).unwrap();
        // Where every frame before it follows on, the same frame is the
        // server's own writing and held to no bound of the start's: it
        // does not decompress, and that is what is said.
        let data = [&fa[..], &says_it_holds(2 << 30)[..], &fb[..]].concat();
        std::fs::write(&path, &data).unwrap();
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!(read.segment.map(|segment| segment.records), Some(8));
        let said = read.damage.expect("damage").what;
        assert!(said.iter().any(|said| said.contains("(it does not decompress)")), "{said:?}");
        std::fs::remove_dir_all(dir.join(DAMAGED_DIR)).unwrap();
        // And its rows are held to what a server takes in one request:
        // five rows found by a start that takes four are not replayed,
        // where the same five that follow on are.
        for (between, rows, said) in [(&[0u8; 700][..], 3, Some("(it has more rows than any request a server takes)")), (&[][..], 8, None)] {
            let data = [&fa[..], between, &fb[..]].concat();
            std::fs::write(&path, &data).unwrap();
            let at = AtDamage { most: Most { rows: 4, ..Most::written_down() }, ..going_on(&path) };
            let read = read_back(&path, shape, &at).unwrap();
            assert_eq!(read.segment.map(|segment| segment.records), Some(rows));
            match said {
                Some(said) => assert!(read.damage.expect("damage").what.iter().any(|what| what.contains(said))),
                None => assert!(read.damage.is_none()),
            }
            std::fs::remove_dir_all(dir.join(DAMAGED_DIR)).ok();
        }
        // A found frame within the bounds reads back; one that is longer
        // than any body a server logs is not taken for a frame at all.
        let data = [&fa[..], &[0u8; 50][..], &fb[..]].concat();
        assert_eq!(through(&data, data.len(), fb.len() - FRAME_HEADER).frames.len(), 2);
        assert_eq!(through(&data, data.len(), fb.len() - FRAME_HEADER - 1).frames.len(), 1);
        // And a header that says a request longer than any a server logs is
        // no request cut short: it is looked past, as other damage is.
        let long = [&fa[..], &(u32::MAX - 7).to_le_bytes()[..], &[1, 2, 3, 4, 0][..], &scrambled(60)[..], &fb[..]].concat();
        let read = read_through(&long);
        assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss), (2, 1, None, None));
        let read = read_through(&long[..long.len() - fb.len()]);
        assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.amiss), (1, 0, None, Some(fa.len())));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn headers_that_say_the_rest_of_the_file_cost_a_start_no_more_than_the_file_is_given() {
        // Small whole frames, each followed by a header that says a frame
        // as long as the rest of the file, with a checksum that does not
        // hold: a pass over the rest at each, were they not counted.
        let small = frame_of(&request(1), Encoding::Identity, None);
        let made = |len: usize| {
            let (mut data, mut pairs): (Vec<u8>, usize) = (Vec::with_capacity(len), 0);
            while data.len() + 2 * (small.len() + FRAME_HEADER) < len {
                data.extend_from_slice(&small);
                let rest = len - data.len() - FRAME_HEADER;
                data.extend_from_slice(&[&(rest as u32).to_le_bytes()[..], &0xdead_beefu32.to_le_bytes()[..], &[0u8][..]].concat());
                pairs += 1;
            }
            data.resize(len, 0x0a);
            (data, pairs)
        };
        const LEN: usize = 1 << 20;
        let (data, pairs) = made(LEN);
        assert!(pairs > 10_000, "{pairs}");
        let read = read_through(&data);
        // What was summed follows the file's length, not its square: the
        // sixteen passes and a little that a file is given, and the one
        // header that went past it.
        let given = 16 * LEN as u64 + (64 << 20);
        assert!(read.summed <= given + 2 * LEN as u64, "{} bytes summed for a file of {LEN}", read.summed);
        assert!(read.unsure && read.amiss.is_some() && read.torn.is_none());
        assert!(read.frames.len() < 200, "{}", read.frames.len());
        // A file of forty such is given more than it asks: every frame of it is found.
        let (short, pairs) = made(42 * (small.len() + FRAME_HEADER));
        let read = read_through(&short);
        assert_eq!((pairs, read.frames.len(), read.unsure), (40, 40, false));
    }

    /// A frame of exactly `len` bytes that reads back as a request of
    /// three rows: the request, and a field no reader knows to fill it out.
    fn filling(len: usize) -> Vec<u8> {
        let mut body = request(3).to_vec();
        // The field's tag, its length in one byte or in two, and its bytes.
        let room = len - FRAME_HEADER - body.len();
        put_bytes(&mut body, 15, &vec![0u8; if room - 2 < 128 { room - 2 } else { room - 3 }]);
        let frame = frame_of(&body, Encoding::Identity, None);
        assert_eq!(frame.len(), len);
        frame
    }

    /// The name of the file system `dir` is on, as far as this knows names.
    #[cfg(target_os = "linux")]
    fn file_system_of(dir: &Path) -> String {
        use std::os::unix::ffi::OsStrExt;
        let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).unwrap();
        // SAFETY: `path` is a C string, and `of` is a statfs for the call
        // to fill, read only when the call says it did.
        let mut of: libc::statfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statfs(path.as_ptr(), &mut of) } != 0 {
            return "a file system that does not say what it is".to_string();
        }
        match of.f_type as u64 & 0xffff_ffff {
            0xef53 => "ext4, or ext2 or ext3".to_string(),
            0x5846_5342 => "xfs".to_string(),
            0x0102_1994 => "tmpfs".to_string(),
            0x9123_683e => "btrfs".to_string(),
            0x794c_7630 => "overlayfs".to_string(),
            0x6969 => "nfs".to_string(),
            other => format!("a file system of type {other:#x}"),
        }
    }

    /// A directory whose file system sets blocks aside for a file without
    /// writing them, and says which it never wrote: the one named in
    /// `SIGLAKE_TEST_EXTENTS_DIR`, the directory for temporary files, the
    /// one this program is in, or the one it was started in, whichever is
    /// first on such a file system. What the test ran on is written out,
    /// past what the test harness keeps of a test that passes.
    ///
    /// None of them being so is a failure where the tests are run to
    /// decide whether a change is taken (the environment says `CI`): a
    /// rule that reads a file's end is not to go untested there. Elsewhere
    /// it is `None`, with a line that says the test was not run and why:
    /// what file system a checkout lies on is not the fault of whoever
    /// runs the tests in it.
    #[cfg(target_os = "linux")]
    fn where_extents_are_said(test: &str) -> Option<PathBuf> {
        let named = std::env::var_os("SIGLAKE_TEST_EXTENTS_DIR").map(PathBuf::from);
        let beside = std::env::current_exe().ok().and_then(|program| program.parent().map(Path::to_path_buf));
        let mut tried = Vec::new();
        for dir in [named, Some(std::env::temp_dir()), beside, std::env::current_dir().ok()].into_iter().flatten() {
            let probe = dir.join(format!("siglake-wal-extents-{}", uuid::Uuid::now_v7().simple()));
            let says = std::fs::write(&probe, b"").is_ok() && set_aside(&probe, 8192).is_ok() && File::open(&probe).is_ok_and(|file| written_until(&file, 8192) == Ok(0));
            std::fs::remove_file(&probe).ok();
            let on = format!("{} ({})", dir.display(), file_system_of(&dir));
            if says {
                writeln!(std::io::stderr(), "{test}: tested in {on}").ok();
                return Some(dir);
            }
            tried.push(on);
        }
        let none = format!("no directory here is on a file system that sets blocks aside unwritten and says so: tried {}. Name one in SIGLAKE_TEST_EXTENTS_DIR", tried.join(", "));
        if std::env::var_os("CI").is_some_and(|set| !set.is_empty() && set != "false" && set != "0") {
            panic!("{test}: {none}");
        }
        writeln!(std::io::stderr(), "{test}: NOT RUN, and passed over: {none}").ok();
        None
    }

    /// Give the file at `path` `more` bytes at its end that its file
    /// system sets aside and does not write.
    #[cfg(target_os = "linux")]
    fn set_aside(path: &Path, more: u64) -> std::io::Result<()> {
        use std::os::fd::AsRawFd;
        let file = std::fs::OpenOptions::new().write(true).open(path)?;
        let len = file.metadata()?.len();
        // SAFETY: the descriptor is that of an open file.
        if unsafe { libc::fallocate(file.as_raw_fd(), 0, len as libc::off_t, more as libc::off_t) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        file.sync_all()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn bytes_a_file_system_never_wrote_at_a_files_end_are_no_part_of_the_file() {
        let shape = crate::batch::Shape::Otel;
        let Some(dir) = where_extents_are_said("bytes a file system never wrote at a file's end are no part of the file") else { return };
        let root = dir.join(format!("siglake-wal-unwritten-{}", uuid::Uuid::now_v7().simple()));
        let path = root.join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let fa = frame_of(&request(3), Encoding::Identity, Some([7; 16]));
        let fb = frame_of(&request(5), Encoding::Identity, None);
        // A request of more than two blocks: its header says so.
        let long = frame_of(&[0x0a; 9000], Encoding::Identity, None);
        let put = |bytes: &[u8], more: u64| {
            std::fs::remove_file(&path).ok();
            std::fs::write(&path, bytes).unwrap();
            set_aside(&path, more).unwrap();
            std::fs::metadata(&path).unwrap().len()
        };
        let rows = |read: &ReadBack| read.segment.as_ref().map(|segment| segment.records);
        for at in [stopping(&path), going_on(&path)] {
            // A whole file of it, as a file is whose first write a loss of
            // power caught: nothing of the server's, and the file goes.
            put(b"", 494);
            let read = read_back(&path, shape, &at).unwrap();
            assert_eq!((rows(&read), read.unwritten, read.lengthened, read.torn, read.damage.is_none(), read.deleted), (None, 494, 0, 0, true, true));
            // After a whole request and the beginning of one whose length
            // the file has: read as ending where the written bytes end, it
            // is a request cut short.
            let len = put(&[&fa[..], &long[..3000]].concat(), long.len() as u64 - 3000 + 100);
            assert!(len > (fa.len() + long.len()) as u64);
            let read = read_back(&path, shape, &at).unwrap();
            assert_eq!((rows(&read), read.unwritten, read.lengthened, read.torn, read.damage.is_none()), (Some(3), len - 4096, 0, 4096 - fa.len() as u64, true));
            // After whole requests that end with a block.
            put(&[&fa[..], &filling(4096 - fa.len())[..]].concat(), 5000);
            let read = read_back(&path, shape, &at).unwrap();
            assert_eq!((rows(&read), read.unwritten, read.lengthened, read.torn, read.damage.is_none()), (Some(6), 5000, 0, 0, true));
            // After whole requests that end inside a block, whose tail was
            // written with nothing in it: a length without its bytes to the
            // block's end, and from there what was never written.
            let len = put(&[&fa[..], &fb[..]].concat(), 8192);
            let read = read_back(&path, shape, &at).unwrap();
            assert_eq!((rows(&read), read.unwritten, read.lengthened, read.torn, read.damage.is_none()), (Some(8), len - 4096, (4096 - fa.len() - fb.len()) as u64, 0, true));
            assert!(!root.join(DAMAGED_DIR).exists());
        }
        // Where the file system does not say, the same bytes are what they
        // read as: an end no stop leaves, and the start says it could not ask.
        put(&[&fa[..], &filling(4096 - fa.len())[..]].concat(), 5000);
        NOT_SAID.lock().unwrap().push(path.clone());
        let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().expect("a start told to stop"));
        assert!(err.contains("the log is damaged in") && err.contains("And the file system could not be asked which bytes of the file it wrote (made not to say)"), "{err}");
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        let damage = read.damage.as_ref().expect("damage");
        assert_eq!((rows(&read), read.unwritten, damage.bytes), (Some(6), 0, 5000));
        assert!(damage.what[0].contains("; the file system could not be asked which bytes of the file it wrote (made not to say)"), "{:?}", damage.what);
        NOT_SAID.lock().unwrap().retain(|file| file != &path);
        std::fs::remove_dir_all(root.join(DAMAGED_DIR)).unwrap();
        // And a block of nothing that was written is damage, whoever is asked.
        std::fs::remove_file(&path).ok();
        std::fs::write(&path, [&fa[..], &filling(4096 - fa.len())[..], &[0u8; 4096][..]].concat()).unwrap();
        let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().expect("a start told to stop"));
        assert!(err.contains("the log is damaged in") && !err.contains("could not be asked"), "{err}");
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!((rows(&read), read.unwritten, read.lengthened, read.damage.as_ref().map(|damage| damage.bytes)), (Some(6), 0, 0, Some(4096)));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_file_is_not_ended_inside_a_whole_request_by_bytes_its_file_system_never_wrote() {
        let shape = crate::batch::Shape::Otel;
        let Some(dir) = where_extents_are_said("a file is not ended inside a whole request by bytes its file system never wrote") else { return };
        let root = dir.join(format!("siglake-wal-hole-{}", uuid::Uuid::now_v7().simple()));
        let path = root.join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let fa = frame_of(&request(3), Encoding::Identity, Some([7; 16]));
        // A file whose last bytes are nothing and lie in a block its file
        // system keeps none of: a copy made with the blocks of nothing
        // left out. All of `bytes` but the last `hole`, and the length.
        let put = |bytes: &[u8], hole: usize| {
            std::fs::remove_file(&path).ok();
            std::fs::write(&path, &bytes[..bytes.len() - hole]).unwrap();
            let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.set_len(bytes.len() as u64).unwrap();
            file.sync_all().unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            assert_eq!(written_until(&File::open(&path).unwrap(), bytes.len() as u64), Ok(4096));
        };
        let rows = |read: &ReadBack| read.segment.as_ref().map(|segment| segment.records);
        // A request that ends in bytes of nothing, one of them past its
        // file's first block, and the same after another request. And one
        // whose key ends so: four bytes of it.
        let keyed = frame_of(&filling(4100 - 16 - fa.len())[FRAME_HEADER..], Encoding::Identity, Some([9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 0, 0, 0, 0]));
        let files: [(Vec<u8>, usize, u64, usize); 3] =
            [(filling(4097), 1, 3, 0), ([&fa[..], &filling(4097 - fa.len())[..]].concat(), 1, 6, 1), ([&fa[..], &keyed[..]].concat(), 4, 6, 2)];
        for (bytes, hole, records, keys) in &files {
            for at in [stopping(&path), going_on(&path)] {
                put(bytes, *hole);
                let read = read_back(&path, shape, &at).unwrap();
                assert_eq!((rows(&read), read.unwritten, read.lengthened, read.torn, read.damage.is_none(), read.deleted), (Some(*records), 0, 0, 0, true, false), "{}", bytes.len());
                assert_eq!(read.segment.unwrap().keys.len(), *keys);
            }
            let read = through(bytes, 4096, Most::WRITTEN_DOWN);
            assert_eq!((read.ends, read.torn, read.amiss, read.damaged.len()), (bytes.len(), None, None, 0));
        }
        // Bytes set aside after it are still none of the file's: all of them
        // where the file system sets blocks aside without writing them, as
        // ext4 and xfs do, and where it writes the block the file's end lies
        // in and sets aside the blocks after it, as btrfs and an overlay on
        // it do, those of the blocks after it. Both are asked of it.
        put(&files[0].0, 1);
        set_aside(&path, 5000).unwrap();
        let written = written_until(&File::open(&path).unwrap(), 4097 + 5000).unwrap();
        if ["ext4", "xfs"].iter().any(|kind| file_system_of(&dir).starts_with(kind)) {
            assert_eq!(written, 4096);
        }
        assert!(written == 4096 || (4097..4097 + 5000).contains(&written), "written until {written}");
        let read = read_back(&path, shape, &stopping(&path)).unwrap();
        assert_eq!((rows(&read), read.unwritten, read.torn, read.damage.is_none()), (Some(3), 4097 + 5000 - written.max(4097), 0, true));
        // One found after bytes that are none is whole in the same way.
        let after = [&fa[..], &scrambled(40)[..], &filling(4097 - fa.len() - 40)[..]].concat();
        put(&after, 1);
        let read = read_back(&path, shape, &going_on(&path)).unwrap();
        assert_eq!((rows(&read), read.unwritten, read.torn, read.damage.as_ref().map(|damage| damage.bytes)), (Some(6), 0, 0, Some(40)));
        std::fs::remove_dir_all(root.join(DAMAGED_DIR)).unwrap();
        // And a request that is not whole with them is the request cut
        // short it was: its last written byte changed.
        let mut cut = filling(4097);
        cut[4095] ^= 1;
        put(&cut, 1);
        let read = read_back(&path, shape, &stopping(&path)).unwrap();
        assert_eq!((rows(&read), read.unwritten, read.torn, read.damage.is_none(), read.deleted), (None, 1, 4096, true, true));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_length_without_its_bytes_is_a_torn_end_and_no_other_end_of_nothing_is() {
        let shape = crate::batch::Shape::Otel;
        let fa = frame_of(&request(3), Encoding::Identity, Some([7; 16]));
        let fb = frame_of(&request(5), Encoding::Identity, None);
        let whole = [&fa[..], &fb[..]].concat();
        // Nothing from the last whole request to the file's end, inside the
        // block the request ends in: nine bytes of it, and as many as the
        // block has left.
        for nothing in [9, 4096 - whole.len()] {
            let (dir, path) = file_of("lengthened", &[&whole, &vec![0u8; nothing]]);
            for at in [stopping(&path), going_on(&path)] {
                let read = read_back(&path, shape, &at).unwrap();
                assert_eq!((read.segment.map(|segment| segment.records), read.lengthened, read.torn, read.damage.is_none()), (Some(8), nothing as u64, 0, true), "{nothing}");
            }
            assert!(!dir.join(DAMAGED_DIR).exists());
            std::fs::remove_dir_all(&dir).unwrap();
        }
        // What is not that, and is damage as any end no stop leaves.
        let ends: [(&str, Vec<u8>); 5] = [
            ("nothing from a block's first byte", [&filling(4096)[..], &[0u8; 100][..]].concat()),
            ("nothing that runs into the next block", [&whole[..], &vec![0u8; 4096 - whole.len() + 1][..]].concat()),
            ("nothing, and a byte that is something before the end", [&whole[..], &[0u8; 100][..], &[1u8][..], &[0u8; 10][..]].concat()),
            ("the beginning of a request, and nothing where the rest of it would be", [&whole[..], &fb[..FRAME_HEADER + 20], &vec![0u8; fb.len() - FRAME_HEADER - 20 + 30][..]].concat()),
            ("nothing, with no request before it", vec![0u8; 100]),
        ];
        for (what, data) in ends {
            let (dir, path) = file_of("not-lengthened", &[&data]);
            let err = format!("{:#}", read_back(&path, shape, &stopping(&path)).err().unwrap_or_else(|| panic!("{what}: a start told to stop")));
            assert!(err.contains("the log is damaged in"), "{what}: {err}");
            let read = read_back(&path, shape, &going_on(&path)).unwrap();
            assert_eq!((read.lengthened, read.damage.is_some()), (0, true), "{what}");
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn a_log_keeps_its_name() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-test-{}", uuid::Uuid::now_v7().simple()));
        let name = log_name(&dir).unwrap();
        assert_eq!(name.len(), 32);
        assert_eq!(log_name(&dir).unwrap(), name);
        // It is in its file whole, and nothing of its making is left
        // beside it.
        assert_eq!(std::fs::read_to_string(dir.join("log-name")).unwrap(), name);
        assert!(!dir.join("log-name.new").exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn a_name_that_cannot_be_read_is_not_made_anew() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("siglake-wal-name-{}", uuid::Uuid::now_v7().simple()));
        let file = dir.join("log-name");
        let name = log_name(&dir).unwrap();
        let unread = |file: &Path| format!("the name of the log could not be read from {}", file.display());
        // Bytes that are no text, as a block that went bad reads: the
        // file is there, and whoever runs this may write it.
        std::fs::write(&file, [0xff, 0xfe, 0xfd]).unwrap();
        let err = format!("{:#}", log_name(&dir).unwrap_err());
        assert!(err.contains(&unread(&file)), "{err}");
        assert_eq!(std::fs::read(&file).unwrap(), [0xff, 0xfe, 0xfd]);
        // A directory where the file is to be.
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir(&file).unwrap();
        let err = format!("{:#}", log_name(&dir).unwrap_err());
        assert!(err.contains(&unread(&file)), "{err}");
        std::fs::remove_dir(&file).unwrap();
        // What reads and is no name is not taken for one: zero bytes
        // where the name was, which are text to whoever reads them; a
        // name cut short; one in capitals; one with a letter past `f`;
        // one a character too long. The error says how long the file
        // is, and nothing of what it holds.
        for no_name in [vec![0u8; 32], name.as_bytes()[..20].to_vec(), b"0123456789ABCDEF0123456789ABCDEF".to_vec(), b"0123456789abcdef0123456789abcdeg".to_vec(), format!("{name}0").into_bytes()] {
            std::fs::write(&file, &no_name).unwrap();
            let err = format!("{:#}", log_name(&dir).unwrap_err());
            assert!(err.contains(&unread(&file)) && err.ends_with(&format!("the {} bytes it holds are no name, which is 32 characters of lower-case hexadecimal", no_name.len())), "{err:?}");
            assert_eq!(std::fs::read(&file).unwrap(), no_name);
        }
        // A name with the end of a line after it is that name.
        std::fs::write(&file, format!("{name}\n")).unwrap();
        assert_eq!(name_of(&dir).unwrap(), (name.clone(), None));
        std::fs::remove_file(&file).unwrap();
        // A link that leads nowhere is not there: a name is made, in a
        // file of the log's own and not where the link led.
        std::os::unix::fs::symlink(dir.join("nowhere"), &file).unwrap();
        let made = log_name(&dir).unwrap();
        assert!(made.len() == 32 && made != name);
        assert!(!file.is_symlink() && !dir.join("nowhere").exists());
        assert_eq!(log_name(&dir).unwrap(), made);
        // A file that holds nothing, in a log without a segment: what a
        // first making left that was cut short. A name is made.
        std::fs::write(&file, b" \n").unwrap();
        let (again, said) = name_of(&dir).unwrap();
        assert!(again.len() == 32 && again != made);
        // The server says so, in a line: what was remembered of
        // requests under a name the file held before is not known under
        // this one. Of a name that it reads it says nothing.
        assert!(said.is_some_and(|said| said.starts_with(&format!("{} held nothing", file.display()))));
        assert_eq!(name_of(&dir).unwrap(), (again.clone(), None));
        assert_eq!(std::fs::read_to_string(&file).unwrap(), again);
        // The same in a log that has a segment: the name it was written
        // under is lost, which is said, and nothing is written.
        let segment = dir.join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(segment.parent().unwrap()).unwrap();
        std::fs::write(&segment, b"a frame, or the start of one").unwrap();
        std::fs::write(&file, b"").unwrap();
        let err = format!("{:#}", log_name(&dir).unwrap_err());
        assert!(err.contains(&format!("{} holds no name while segments are in the log", file.display())), "{err}");
        assert!(std::fs::read(&file).unwrap().is_empty());
        // Taken away, it is not there, segments or none: a name is made.
        std::fs::remove_file(&file).unwrap();
        let (anew, said) = name_of(&dir).unwrap();
        assert!(is_name(&anew) && said.is_none());
        // What a stop between the writing of a name and its rename leaves
        // beside the file is written over by the next making, and never
        // read.
        std::fs::remove_file(&file).unwrap();
        std::fs::write(dir.join("log-name.new"), b"what a making cut short left").unwrap();
        let after = log_name(&dir).unwrap();
        assert!(is_name(&after) && after != anew && !dir.join("log-name.new").exists());
        // The name is put in its place by a rename and not written into
        // the file: so a file that holds nothing and may not be written
        // has a name all the same. Whoever may write every file, as root
        // may, cannot be shown it.
        std::fs::remove_file(&segment).unwrap();
        std::fs::write(&file, b"").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o444)).unwrap();
        if std::fs::OpenOptions::new().write(true).open(&file).is_err() {
            let renamed = log_name(&dir).unwrap();
            assert_eq!(std::fs::read_to_string(&file).unwrap(), renamed);
        } else {
            eprintln!("skipped: whoever runs this may write every file, so a name written into its file is not told from one put there by a rename");
        }
        assert!(!dir.join("log-name.new").exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn what_a_log_has_left_is_not_read_past_a_directory_that_cannot_be_listed() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("siglake-wal-not-listed-{}", uuid::Uuid::now_v7().simple()));
        let shard = dir.join("shard-00");
        std::fs::create_dir_all(&shard).unwrap();
        std::fs::write(shard.join("0000000000002-00000001.wal"), b"a frame, or the start of one").unwrap();
        let left_in = |dir: &Path| left(dir, crate::batch::Shape::Otel, &HashSet::new(), &Most::written_down());
        // The failure is one of a directory not listed, which is no
        // table's own ([`NotListed`]).
        let not_listed = |err: anyhow::Error| {
            assert!(err.downcast_ref::<NotListed>().is_some(), "{err:#}");
            format!("{err:#}")
        };
        // What is not there holds nothing: no directory of the log, and
        // among the shards a link that leads nowhere.
        assert_eq!(left_in(&dir.join("not-there")).unwrap(), (Vec::new(), 0));
        let nowhere = dir.join("shard-01");
        std::os::unix::fs::symlink(dir.join("nowhere"), &nowhere).unwrap();
        assert_eq!(left_in(&dir).unwrap().0.len(), 1);
        std::fs::remove_file(&nowhere).unwrap();
        // A file where the log's directory is to be cannot be listed, and
        // is no log that holds nothing.
        let no_directory = dir.join("no-directory");
        std::fs::write(&no_directory, b"no directory").unwrap();
        let err = not_listed(left_in(&no_directory).unwrap_err());
        assert!(err.contains(&format!("the directory {} of the log could not be listed", no_directory.display())), "{err}");
        std::fs::remove_file(&no_directory).unwrap();
        // Among the shards a link that leads back to itself cannot be
        // looked at, whoever runs this: it is not passed over.
        let looped = dir.join("shard-02");
        std::os::unix::fs::symlink(&looped, &looped).unwrap();
        let err = not_listed(left_in(&dir).unwrap_err());
        assert!(err.contains(&format!("{} in the log could not be looked at", looped.display())), "{err}");
        std::fs::remove_file(&looped).unwrap();
        // And a directory nobody is let into: the log's, which cannot be
        // listed, and then one that can be listed and not gone through,
        // so that its shard cannot be looked at. Whoever may list
        // everything, as root may, cannot be shown these.
        for (mode, what) in [(0o000, format!("the directory {} of the log could not be listed", dir.display())), (0o400, format!("{} in the log could not be looked at", shard.display()))] {
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode)).unwrap();
            let found = std::fs::metadata(&shard).is_err().then(|| left_in(&dir));
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
            match found {
                Some(found) => {
                    let err = not_listed(found.unwrap_err());
                    assert!(err.contains(&what), "{err}");
                }
                None => eprintln!("skipped: whoever runs this may list every directory, so the log's directory at mode {mode:o} is none that cannot be listed"),
            }
        }
        assert_eq!(left_in(&dir).unwrap().0.len(), 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// What the log's disk has for it at the start is what is free there
    /// and what its directory holds, its segments and its other files, but
    /// not what merges put by in it: not the disk's size.
    #[test]
    fn what_the_logs_disk_has_for_it_is_what_is_free_and_its_own() {
        use std::os::unix::fs::MetadataExt;
        let dir = std::env::temp_dir().join(format!("siglake-at-start-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(dir.join("shard-0")).unwrap();
        std::fs::create_dir_all(dir.join(crate::merge::SCRATCH_IN_LOG)).unwrap();
        std::fs::write(dir.join("shard-0").join("00000001.wal"), vec![7u8; 3 << 20]).unwrap();
        std::fs::write(dir.join("name"), b"a log").unwrap();
        std::fs::write(dir.join(crate::merge::SCRATCH_IN_LOG).join("part"), vec![7u8; 1 << 20]).unwrap();
        let own: u64 = [dir.join("shard-0").join("00000001.wal"), dir.join("name")].iter().map(|file| std::fs::metadata(file).unwrap().blocks() * 512).sum();
        assert!(own >= 3 << 20, "{own}");
        let (free, held) = at_start(&dir).unwrap();
        assert_eq!(held, own);
        // What is free is less than the disk by at least what is on it,
        // and other tests may write meanwhile.
        let (size, _) = disk(&dir).unwrap();
        assert!(free + own <= size, "{free} free and {own} held of {size}");
        let (_, now) = disk(&dir).unwrap();
        assert!(free.abs_diff(now) < 256 << 20, "{free} then {now}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
