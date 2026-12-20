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
//! then either nothing more, or a torn end, which is what a server that was
//! stopped in the middle of a write leaves and was never acknowledged, or
//! bytes that are no frame with whole frames after them, which is damage:
//! the start stops there, deletes nothing and says where ([`read_back`]).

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
use crate::wire::{inflate, Encoding};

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
    boot: u64,
    /// The log's number with its thread.
    log: u64,
    thread: WalThread,
}

pub(crate) const FRAME_HEADER: usize = 9;
/// The bit of a frame's encoding byte that says the request's key follows
/// its body.
const KEYED: u8 = 0x80;
/// What a logged request may decompress to where it is read back: no bound
/// of the start's own. A frame whole by its checksum was taken by a server
/// within the bound that server was told (`--max-decompressed-mb`), which
/// is not this start's to know and may have been more than this server is
/// told: a request that was acknowledged is not left out for its size. This
/// is only more than any machine holds.
///
/// What bounds the memory of reading one back is the request itself
/// ([`inflate`]). A body that says how many bytes it decompresses to is
/// given exactly that many, and fails if it holds more: a gzip member says
/// so in its last four bytes, so under 4 GiB, and a zstd frame in its
/// header. That figure is what the server that took the request held to
/// its bound before it logged it. A zstd frame that does not say grows as
/// it is decompressed, to what that server decompressed it to and no
/// further, with a window of 128 MiB at the most. A plain body is the
/// frame's own bytes, which a frame's length holds under 4 GiB.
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
                    std::process::abort();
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
        Ok(WalWriter { dir, boot: crate::metrics::unix_ms(), log: self.0.next_log.fetch_add(1, Relaxed), thread: self.clone() })
    }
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
        let path = self.dir.join(format!("{:013}-{:08}.wal", self.boot, id));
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

/// The size of the disk the log in `wal_dir` is on, where it can be told:
/// what the log may hold of rows not yet committed is a share of it.
pub fn disk_bytes(wal_dir: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    // The directory may not be made yet: the disk is that of the nearest
    // one above it that is there.
    let there = wal_dir.ancestors().find(|dir| dir.exists())?;
    let path = std::ffi::CString::new(there.as_os_str().as_bytes()).ok()?;
    // SAFETY: `path` is a C string, and `of` is a statvfs for the call to
    // fill, read only when the call says it did.
    let mut of: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(path.as_ptr(), &mut of) } != 0 {
        return None;
    }
    Some(of.f_blocks as u64 * of.f_frsize as u64).filter(|&bytes| bytes > 0)
}

/// The name a write-ahead log goes by in the table its rows are committed
/// to ([`record`]): kept in the log's directory, and made when the
/// directory is first used.
pub fn log_name(wal_dir: &Path) -> Result<String> {
    let path = wal_dir.join("log-name");
    if let Ok(name) = std::fs::read_to_string(&path) {
        if !name.trim().is_empty() {
            return Ok(name.trim().to_string());
        }
    }
    std::fs::create_dir_all(wal_dir).with_context(|| format!("create {}", wal_dir.display()))?;
    let name = uuid::Uuid::now_v7().simple().to_string();
    let mut file = File::create(&path).with_context(|| format!("create {}", path.display()))?;
    file.write_all(name.as_bytes())?;
    file.sync_all()?;
    // The name is in the directory before a commit bears it.
    File::open(wal_dir).and_then(|dir| dir.sync_all()).with_context(|| format!("sync {}", wal_dir.display()))?;
    Ok(name)
}

/// A server's hold on the directory of its log, for as long as it runs.
///
/// Two servers on one directory would each read the other's segments back
/// as an earlier run's, commit their rows a second time and delete the
/// files the other still writes. The hold is a lock of the kernel's on a
/// file in the directory (`flock`), which goes when the process that has it
/// ends, however it ends: nothing is left to clear after a kill, and the
/// file's being there says nothing.
pub struct Held {
    _file: File,
}

/// The file in a log's directory that a server's hold is on. It holds the
/// number of the process that has it, for the line another start prints.
const HELD_FILE: &str = "held";

/// Take the log's directory `wal_dir` for this process, before anything in
/// it is read, written or deleted. An error where another process has it.
/// `None`, with a line that says so, where the file system the directory is
/// on takes no such lock: the start goes on without the hold, as every
/// start did before there was one.
pub fn hold_dir(wal_dir: &Path) -> Result<Option<Held>> {
    std::fs::create_dir_all(wal_dir).with_context(|| format!("create {}", wal_dir.display()))?;
    let path = wal_dir.join(HELD_FILE);
    let mut file = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path).with_context(|| format!("open {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            let by = std::fs::read_to_string(&path).ok().map(|said| said.trim().to_string()).filter(|said| !said.is_empty() && said.bytes().all(|b| b.is_ascii_digit()));
            bail!(
                "another server holds the log in {}{}: two servers on one log would each read the other's requests back as an earlier run's and delete the files the other writes. Give each server a --wal-dir of its own",
                wal_dir.display(),
                by.map(|pid| format!(" (process {pid}, as that server counts processes)")).unwrap_or_default()
            );
        }
        Err(std::fs::TryLockError::Error(err)) => {
            eprintln!("the log's directory {} could not be held against a second server, and is used without that: {err}", wal_dir.display());
            return Ok(None);
        }
    }
    // Not what the hold rests on: only what another start says of it.
    let _ = file.set_len(0).and_then(|()| file.write_all(format!("{}\n", std::process::id()).as_bytes()));
    Ok(Some(Held { _file: file }))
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
}

/// The frame that begins at `pos`, and where it ends, if the bytes there
/// are a whole one. A frame of no bytes is none: a request of no rows is
/// not logged, by this release or one before it, so bytes that are all
/// nothing, as a block of a file is that was never written, are no frames.
fn frame_at(data: &[u8], pos: usize) -> Option<(Frame, usize)> {
    if pos + FRAME_HEADER > data.len() {
        return None;
    }
    let len = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap());
    let keyed = data[pos + 8] & KEYED != 0;
    let encoding = Encoding::from_byte(data[pos + 8] & !KEYED).ok()?;
    let (start, end) = (pos + FRAME_HEADER, pos + FRAME_HEADER + len);
    let whole = end + if keyed { std::mem::size_of::<Key>() } else { 0 };
    if len == 0 || whole > data.len() || crc32fast::hash(&data[start..whole]) != crc {
        return None;
    }
    Some((Frame { encoding, body: start..end, key: keyed.then(|| data[end..whole].try_into().expect("a key's bytes")) }, whole))
}

/// Whether `body` begins as a request in `encoding` does: what a compressed
/// one begins with by its format, and a plain one with its first field, the
/// one field an export request of any signal has. It is asked only where a
/// frame is looked for after bytes that are none ([`next_whole`]), to keep
/// the checksums that takes few: a plain request whose bytes begin with a
/// field no export request has is read where it follows a frame, and is
/// not found there.
fn begins_as(encoding: Encoding, body: &[u8]) -> bool {
    match encoding {
        Encoding::Identity => body.first() == Some(&0x0a),
        Encoding::Gzip => body.starts_with(&[0x1f, 0x8b]),
        Encoding::Zstd => body.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]),
    }
}

/// Where the next whole frame begins at or after `from`, looked for at
/// every byte: after bytes that are no frame there is nothing else to say
/// where one begins. `Err` when `work` bytes had been checked and none was
/// found: the checksum of every place that could be a frame is a pass over
/// the frame, and a file is not looked through for ever.
fn next_whole(data: &[u8], from: usize, work: &mut u64) -> Result<Option<usize>, ()> {
    let mut at = from;
    while at + FRAME_HEADER < data.len() {
        let said = data[at + 8];
        if let Ok(encoding) = Encoding::from_byte(said & !KEYED) {
            let len = u32::from_le_bytes(data[at..at + 4].try_into().unwrap()) as usize;
            let (start, end) = (at + FRAME_HEADER, at + FRAME_HEADER + len);
            let whole = end + if said & KEYED != 0 { std::mem::size_of::<Key>() } else { 0 };
            if len > 0 && whole <= data.len() && begins_as(encoding, &data[start..end]) {
                let cost = (whole - start) as u64;
                if cost > *work {
                    return Err(());
                }
                *work -= cost;
                if crc32fast::hash(&data[start..whole]) == u32::from_le_bytes(data[at + 4..at + 8].try_into().unwrap()) {
                    return Ok(Some(at));
                }
            }
        }
        at += 1;
    }
    Ok(None)
}

/// What a segment's file holds, read through from its beginning.
struct Through {
    /// Its whole frames, in the order they lie in.
    frames: Vec<Frame>,
    /// Bytes that are no frame with a whole frame after them: damage.
    damaged: Vec<std::ops::Range<usize>>,
    /// Where the bytes after the last whole frame begin, if any are there:
    /// a torn end.
    torn: Option<usize>,
    /// The file was not looked through to its end for a frame after those
    /// bytes ([`next_whole`]): whether they are an end or damage is not
    /// known.
    unsure: bool,
}

/// Read `data`, a segment's file, through.
///
/// A server appends to a file and syncs it before it acknowledges, one
/// round of appends at a time, so everything acknowledged lies before the
/// last round written, and what a stop in the middle of that round leaves
/// is at the file's end: a frame cut short, or bytes of a frame that never
/// reached the disk. That is a torn end, and nothing whole lies after it.
/// Bytes that are no frame with a whole frame after them are another
/// matter: a frame is written after the one before it, so the bytes between
/// were whole once, or belong to a round whose later blocks reached the
/// disk and whose earlier ones did not, which a machine that loses power
/// can leave. The two cannot be told apart from the file, and the first
/// may have been acknowledged: both are damage here.
fn through(data: &[u8]) -> Through {
    // Sixteen passes over the file and a little: a file of frames costs
    // none of it, and a torn end the length of what is torn.
    through_within(data, 16 * data.len() as u64 + (64 << 20))
}

/// [`through`], with `work` bytes at the most checked in looking for a
/// whole frame after bytes that are none.
fn through_within(data: &[u8], mut work: u64) -> Through {
    let mut read = Through { frames: Vec::new(), damaged: Vec::new(), torn: None, unsure: false };
    let mut pos = 0usize;
    loop {
        while let Some((frame, end)) = frame_at(data, pos) {
            read.frames.push(frame);
            pos = end;
        }
        if pos == data.len() {
            return read;
        }
        match next_whole(data, pos + 1, &mut work) {
            Ok(Some(next)) => {
                read.damaged.push(pos..next);
                pos = next;
            }
            found => {
                read.torn = Some(pos);
                read.unsure = found.is_err();
                return read;
            }
        }
    }
}

/// The segment files left under `wal_dir` by an earlier run, oldest first
/// in each shard. A segment among `committed` is in the table already
/// ([`record`]): its file is deleted and is not among them, once the keys
/// its requests are remembered by are kept beside the log
/// ([`crate::seen::keep`]), which the server that stopped had not done or
/// the file would be gone. Returns the files to replay ([`read_back`]),
/// each synced, and how many were let go so.
pub fn left(wal_dir: &Path, committed: &HashSet<SegmentName>) -> Result<(Vec<PathBuf>, usize)> {
    let mut paths: Vec<PathBuf> = Vec::new();
    if !wal_dir.exists() {
        return Ok((Vec::new(), 0));
    }
    for shard_dir in std::fs::read_dir(wal_dir)? {
        let shard_dir = shard_dir?.path();
        if !shard_dir.is_dir() {
            continue;
        }
        for entry in std::fs::read_dir(&shard_dir)? {
            let path = entry?.path();
            if path.extension().is_some_and(|e| e == "wal") {
                paths.push(path);
            }
        }
    }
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
        if let Ok(data) = std::fs::read(path) {
            keys.extend(through(&data).frames.into_iter().filter_map(|frame| frame.key));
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

/// What a start read back of one segment's file.
pub struct ReadBack {
    /// The segment to replay, if the file held a whole request.
    pub segment: Option<Segment>,
    /// The bytes at the file's end that are no whole frame: a torn end,
    /// what a stop in the middle of a write leaves, never acknowledged.
    pub torn: u64,
    /// The bytes read past as damage, where the server was told to
    /// (`--wal-past-damage`).
    pub past: u64,
    /// The file held no whole request and was deleted.
    pub deleted: bool,
}

/// Read back one segment file an earlier run left, for replaying it: one at
/// a time, so a long log is never in memory whole.
///
/// The file is read through ([`through`]). A torn end is left out and
/// counted. Damage stops the start with an error that says where, and
/// nothing is deleted: bytes that are no frame with a whole frame after
/// them, or a frame whole by its checksum that does not read back as a
/// request, which no torn write leaves. With `past_damage`, which a server
/// is told for one start (`--wal-past-damage`), every whole frame is
/// replayed, those after the damage too, and the bytes left out are
/// counted: what they held, which may have been acknowledged, is given up.
/// `shape` says how the rows of a request are counted. A file without one
/// whole frame holds nothing acknowledged: it is deleted, and said to be.
pub fn read_back(path: &Path, shape: crate::batch::Shape, past_damage: bool) -> Result<ReadBack> {
    const GO_ON: &str = "Nothing was deleted. To start with every request that can be read and without those bytes, start once with --wal-past-damage";
    let data = Bytes::from(std::fs::read(path).with_context(|| format!("read {}", path.display()))?);
    let read = through(&data);
    if !past_damage {
        if let Some(gap) = read.damaged.first() {
            return Err(Damaged(format!(
                "the log is damaged in {}: the {} bytes from byte {} are no whole request, and a whole request lies after them, at byte {}, which the torn end of a stopped server's log never has. A request in those bytes may have been acknowledged; or the machine lost power while they were written, and none was: the file does not say which. {GO_ON}",
                path.display(),
                gap.len(),
                gap.start,
                gap.end
            ))
            .into());
        }
        if let (true, Some(at)) = (read.unsure, read.torn) {
            return Err(Damaged(format!(
                "the log could not be read through in {}: the {} bytes from byte {} to its end are no whole request, and whether a whole one lies among them, which would make them damage and not a torn end, was not found out. {GO_ON}",
                path.display(),
                data.len() - at,
                at
            ))
            .into());
        }
    }
    let mut past: u64 = read.damaged.iter().map(|gap| gap.len() as u64).sum();
    let (mut payloads, mut keys) = (Vec::new(), Vec::new());
    let (mut bytes, mut records) = (0usize, 0u64);
    for frame in read.frames {
        // Whole by its checksum, so written whole, by a server that had
        // counted its rows: one that does not read back is no torn write.
        let whole = match inflate(frame.encoding, data.slice(frame.body.clone()), RECOVER_LIMIT) {
            Ok(payload) => shape.count_rows(&payload).map(|n| (payload, n)).map_err(|_| "its rows cannot be counted"),
            Err(_) => Err("it does not decompress"),
        };
        match whole {
            Ok((payload, n)) => {
                records += n;
                bytes += payload.len();
                payloads.push(payload);
                keys.extend(frame.key);
            }
            Err(_) if past_damage => past += (FRAME_HEADER + frame.body.len() + frame.key.map_or(0, |key| key.len())) as u64,
            Err(why) => {
                return Err(Damaged(format!(
                    "the log is damaged in {}: the request at byte {} is whole by its checksum and does not read back as a request ({why}), which no torn write leaves. {GO_ON}",
                    path.display(),
                    frame.body.start - FRAME_HEADER
                ))
                .into())
            }
        }
    }
    let torn = read.torn.map_or(0, |at| (data.len() - at) as u64);
    if payloads.is_empty() {
        let deleted = std::fs::remove_file(path).is_ok();
        return Ok(ReadBack { segment: None, torn, past, deleted });
    }
    let segment = Segment { payloads, from: Vec::new(), keys, bytes, records, created: Instant::now(), wal_path: Some(path.to_path_buf()), logged: data.len() as u64, permit: None, synced: None };
    Ok(ReadBack { segment: Some(segment), torn, past, deleted: false })
}

/// The segment [`read_back`] gives of a file, if any.
#[cfg(test)]
pub fn read_segment(path: &Path, shape: crate::batch::Shape) -> Result<Option<Segment>> {
    Ok(read_back(path, shape, false)?.segment)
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
    let (paths, let_go) = left(wal_dir, committed)?;
    let mut segments = Vec::new();
    for path in paths {
        segments.extend(read_segment(&path, shape)?);
    }
    Ok((segments, let_go))
}

#[cfg(test)]
mod tests {
    use super::*;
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
        let (replay, gone) = left(&dir, &HashSet::new()).unwrap();
        assert_eq!((replay.len(), gone), (1, 0));
        // Each file is synced, and one that cannot be stops the start: a
        // name that leads to what takes no sync, whoever runs this. Asked
        // on Linux, which refuses a sync of the null device: what another
        // system says to one is not known here.
        #[cfg(target_os = "linux")]
        {
            let not_synced = shard.join("0000000000002-00000002.wal");
            std::os::unix::fs::symlink("/dev/null", &not_synced).unwrap();
            let err = format!("{:#}", left(&dir, &HashSet::new()).unwrap_err());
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
        assert_eq!(left(&dir, &HashSet::new()).unwrap(), (Vec::new(), 0));
        // It goes with whoever had it, and the file that stays says nothing.
        drop(first);
        assert!(dir.join(HELD_FILE).exists());
        let again = hold_dir(&dir).unwrap();
        assert!(again.is_some());
        drop(again);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_torn_end_is_left_out_and_counted_and_a_file_of_nothing_whole_is_deleted() {
        let shape = crate::batch::Shape::Otel;
        let (a, b, c) = (request(3), request(2), request(4));
        let (fa, fb, fc) = (frame_of(&a, Encoding::Identity, Some([7; 16])), frame_of(&b, Encoding::Identity, None), frame_of(&c, Encoding::Identity, None));
        // Two whole requests and one cut short: what a kill in a write leaves.
        let (dir, path) = file_of("torn", &[&fa, &fb, &fc[..20]]);
        let read = read_back(&path, shape, false).unwrap();
        assert_eq!((read.torn, read.past, read.deleted), (20, 0, false));
        let segment = read.segment.unwrap();
        assert_eq!((segment.payloads, segment.keys, segment.records), (vec![a.clone(), b.clone()], vec![[7; 16]], 5));
        // The same whether the server is told to read past damage or not.
        assert_eq!(read_back(&path, shape, true).unwrap().torn, 20);
        // Cut in its header, in its body, and in the key after its body.
        for cut in [1, FRAME_HEADER - 1, FRAME_HEADER, fa.len() - 17, fa.len() - 1] {
            std::fs::write(&path, [&fb[..], &fa[..cut]].concat()).unwrap();
            let read = read_back(&path, shape, false).unwrap();
            assert_eq!((read.torn, read.past, read.deleted), (cut as u64, 0, false), "cut at {cut}");
            assert_eq!(read.segment.unwrap().payloads, vec![b.clone()]);
        }
        // Blocks of the file that were never written, which read as
        // nothing: no frames, and an end like any other.
        std::fs::write(&path, [&fa[..], &[0u8; 5000][..]].concat()).unwrap();
        let read = read_back(&path, shape, false).unwrap();
        assert_eq!((read.torn, read.past, read.deleted), (5000, 0, false));
        assert_eq!(read.segment.unwrap().payloads, vec![a.clone()]);
        // A checksum that fails with nothing whole after it is an end too:
        // the last round of appends did not all reach the disk.
        let mut spoiled = fc.clone();
        spoiled[FRAME_HEADER + 3] ^= 0x40;
        std::fs::write(&path, [&fa[..], &spoiled[..]].concat()).unwrap();
        let read = read_back(&path, shape, false).unwrap();
        assert_eq!((read.torn, read.past, read.deleted), (fc.len() as u64, 0, false));
        // A file of nothing whole holds nothing acknowledged: it is
        // deleted, and said to be.
        std::fs::write(&path, &fc[..fc.len() - 1]).unwrap();
        let read = read_back(&path, shape, false).unwrap();
        assert_eq!((read.segment.is_none(), read.torn, read.past, read.deleted), (true, fc.len() as u64 - 1, 0, true));
        assert!(!path.exists());
        std::fs::write(&path, b"").unwrap();
        let read = read_back(&path, shape, false).unwrap();
        assert_eq!((read.segment.is_none(), read.torn, read.past, read.deleted), (true, 0, 0, true));
        assert!(!path.exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn bytes_that_are_no_request_with_a_whole_one_after_them_stop_the_start_and_nothing_is_deleted() {
        let shape = crate::batch::Shape::Otel;
        let (a, b, c) = (request(3), request(2), request(4));
        let (fa, fb, fc) = (frame_of(&a, Encoding::Identity, Some([7; 16])), frame_of(&b, Encoding::Identity, None), frame_of(&c, Encoding::Identity, Some([9; 16])));
        let zipped = Bytes::from(crate::bench::compress(Encoding::Zstd, &request(40)).unwrap());
        let fz = frame_of(&zipped, Encoding::Zstd, None);
        let refused = |path: &Path, from: usize, len: usize| {
            let before = std::fs::read(path).unwrap();
            let err = format!("{:#}", read_back(path, shape, false).err().expect("a start on a damaged file"));
            assert!(err.contains(&format!("the log is damaged in {}", path.display())), "{err}");
            assert!(err.contains(&format!("the {len} bytes from byte {from} are no whole request, and a whole request lies after them, at byte {}", from + len)), "{err}");
            assert!(err.contains("Nothing was deleted") && err.contains("--wal-past-damage"), "{err}");
            assert_eq!(std::fs::read(path).unwrap(), before, "the file is as it was");
        };
        // One byte of the second request's body is another: an
        // acknowledged request that can no longer be read, with one after it.
        let mut spoiled = fb.clone();
        spoiled[FRAME_HEADER + 2] ^= 0x01;
        let (dir, path) = file_of("damaged", &[&fa, &spoiled, &fc]);
        refused(&path, fa.len(), fb.len());
        // Told to read past it: the requests before and after, and the
        // bytes left out counted.
        let read = read_back(&path, shape, true).unwrap();
        assert_eq!((read.torn, read.past, read.deleted), (0, fb.len() as u64, false));
        let segment = read.segment.unwrap();
        assert_eq!((segment.payloads, segment.keys, segment.records), (vec![a.clone(), c.clone()], vec![[7; 16], [9; 16]], 7));
        // The first request of the file, with a compressed one after it.
        let mut first = fa.clone();
        first[0] ^= 0x10;
        std::fs::write(&path, [&first[..], &fz[..]].concat()).unwrap();
        refused(&path, 0, fa.len());
        assert_eq!(read_back(&path, shape, true).unwrap().segment.unwrap().records, 40);
        // Blocks that read as nothing between requests: the earlier blocks
        // of a round whose later ones reached the disk, or blocks lost.
        std::fs::write(&path, [&fa[..], &[0u8; 4096][..], &fb[..], &fc[..]].concat()).unwrap();
        refused(&path, fa.len(), 4096);
        // Damage, and a torn end after the requests that follow it: the
        // damage is what is said, and read past, the end is left out.
        std::fs::write(&path, [&fa[..], &spoiled[..], &fc[..], &fz[..30]].concat()).unwrap();
        refused(&path, fa.len(), fb.len());
        let read = read_back(&path, shape, true).unwrap();
        assert_eq!((read.torn, read.past, read.deleted), (30, fb.len() as u64, false));
        assert_eq!(read.segment.unwrap().payloads, vec![a.clone(), c.clone()]);
        // Two places.
        std::fs::write(&path, [&spoiled[..], &fa[..], &[0xffu8; 7][..], &fc[..]].concat()).unwrap();
        refused(&path, 0, fb.len());
        let read = read_back(&path, shape, true).unwrap();
        assert_eq!((read.torn, read.past), (0, fb.len() as u64 + 7));
        assert_eq!(read.segment.unwrap().payloads, vec![a, c]);
        // The keys of a committed segment are kept beside the log from
        // every whole request of it, those after damage too.
        let committed = recorded(&record(1, [path.clone()]));
        assert_eq!(left(&dir, &committed).unwrap(), (Vec::new(), 1));
        let kept: Vec<PathBuf> = std::fs::read_dir(dir.join("seen")).unwrap().map(|entry| entry.unwrap().path()).collect();
        assert_eq!(std::fs::read(&kept[0]).unwrap(), [[7u8; 16], [9u8; 16]].concat());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_request_whole_by_its_checksum_that_does_not_read_back_stops_the_start() {
        let shape = crate::batch::Shape::Otel;
        let (a, c) = (request(3), request(4));
        let (fa, fc) = (frame_of(&a, Encoding::Identity, None), frame_of(&c, Encoding::Identity, None));
        // Said to be compressed, and not: no torn write has a checksum that holds.
        let not_zipped = frame_of(b"\x28\xb5\x2f\xfd and nothing a decompressor reads", Encoding::Zstd, None);
        let (dir, path) = file_of("unread", &[&fa, &not_zipped, &fc]);
        let before = std::fs::read(&path).unwrap();
        let err = format!("{:#}", read_back(&path, shape, false).err().expect("a start on it"));
        assert!(err.contains(&format!("the log is damaged in {}: the request at byte {} is whole by its checksum and does not read back as a request (it does not decompress)", path.display(), fa.len())), "{err}");
        assert!(err.contains("Nothing was deleted") && err.contains("--wal-past-damage"), "{err}");
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let read = read_back(&path, shape, true).unwrap();
        assert_eq!((read.torn, read.past, read.deleted), (0, not_zipped.len() as u64, false));
        assert_eq!(read.segment.unwrap().payloads, vec![a.clone(), c.clone()]);
        // Plain, and no export request: a field that says it is longer than the bytes there are.
        let no_request = frame_of(&[0x0a, 0x7f, 1, 2, 3], Encoding::Identity, None);
        std::fs::write(&path, [&fa[..], &no_request[..]].concat()).unwrap();
        let err = format!("{:#}", read_back(&path, shape, false).err().expect("a start on it"));
        assert!(err.contains("does not read back as a request (its rows cannot be counted)"), "{err}");
        let read = read_back(&path, shape, true).unwrap();
        assert_eq!((read.torn, read.past, read.deleted), (0, no_request.len() as u64, false));
        assert_eq!(read.segment.unwrap().payloads, vec![a]);
        std::fs::remove_dir_all(&dir).ok();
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
        let read = read_back(&path, crate::batch::Shape::Otel, false).unwrap();
        assert_eq!((read.torn, read.past, read.deleted), (0, 0, false));
        let segment = read.segment.unwrap();
        assert_eq!((segment.payloads.len(), segment.records, segment.keys), (3, 51, vec![[3; 16]]));
        assert_eq!(segment.payloads[1].len(), bytes);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_file_is_not_looked_through_for_ever_for_a_request_after_what_is_none() {
        let a = request(3);
        let fa = frame_of(&a, Encoding::Identity, None);
        // After one whole request, places that could each be a frame: a
        // length that fits, an encoding, a body that begins as a request
        // does, and a checksum that does not hold.
        let mut data = fa.clone();
        for _ in 0..200 {
            let mut place = frame_of(&[0x0a; 300], Encoding::Identity, None);
            place[5] ^= 0xff;
            data.extend_from_slice(&place);
        }
        // Looked through whole: nothing whole lies after, so an end.
        let read = through(&data);
        assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.unsure), (1, 0, Some(fa.len()), false));
        // With less work allowed than its places take: not known.
        let read = through_within(&data, 1000);
        assert_eq!((read.frames.len(), read.damaged.len(), read.torn, read.unsure), (1, 0, Some(fa.len()), true));
        let (dir, path) = file_of("unsure", &[&data]);
        assert!(read_back(&path, crate::batch::Shape::Otel, false).unwrap().segment.is_some());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_log_keeps_its_name() {
        let dir = std::env::temp_dir().join(format!("siglake-wal-test-{}", uuid::Uuid::now_v7().simple()));
        let name = log_name(&dir).unwrap();
        assert_eq!(name.len(), 32);
        assert_eq!(log_name(&dir).unwrap(), name);
        std::fs::remove_dir_all(&dir).ok();
    }
}
