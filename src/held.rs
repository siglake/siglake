//! What the ingest side of a server holds in memory, counted in one place.
//!
//! Each part of it has a bound of its own: the requests that wait for a
//! batch (`--max-segments`), a worker's batch (`--batch-mb`), the files on
//! their way to the store (`--max-uploads-mb`), those kept for their merges
//! (`--merge-keep-mb`), the merges. Each is right for a server of which it
//! is the only part at work, and together they are more than a small server
//! has: a table's first batch is held back by none, so a server of three
//! tables has three batches whatever its workers, and one of twenty has
//! twenty.
//!
//! So the batches of a server's tables are held to what the other parts
//! leave of an allowance for all of them ([`Held`]). Each is counted as what
//! it takes while it is written, which is several times its rows. While there
//! is room a batch ends where it always did, and as many workers build one
//! as may. Where there is little a worker that would join for a backlog
//! begins none that would leave the batches there are too small a share; a
//! batch that has its share ends sooner, and its file is smaller; and one
//! waits to be written until there is room for that. A batch of few rows
//! waits for none of it, a table's first worker always begins, and one batch
//! is written whatever the others hold: a server that has too little for its
//! load is slow, has its senders wait, and goes on. So that the others have
//! room to begin while that one is written, no batch comes to more than half
//! of it where there are others, or were just now.
//!
//! A count is of what is known to be held, and the process holds more: what
//! its workers keep to write their next batch in, what the allocator keeps
//! of what was freed. So the process is looked at too ([`Held::watched`]).
//! When it holds all of the allowance the allocator gives back what it
//! keeps, and where it still does after that the allocator gives back at once
//! what is freed, and what the process holds beyond the batches is counted
//! for the other parts, until a quarter of the allowance is free.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use crate::metrics::Metrics;

/// What a batch takes while it is written beside the rows it has: those in
/// their order, their index and their file, each about as large as the rows.
const WRITTEN: u64 = 3;

/// What a row takes in the columns that say a number of each: its times, its
/// ids, the ends of its texts and its lists.
const EACH_ROW: u64 = 160;

/// A batch under this is small: it is no sharer of the room, and is written
/// at once, whatever is held. Twenty quiet tables have twenty of them.
const SMALL: u64 = if cfg!(test) { 8 << 10 } else { 8 << 20 };

/// The least part of the allowance that is the batches', whatever the other
/// parts hold: those have bounds of their own, and with less than this each
/// batch would be a file of a few rows, which a merge pays for later.
const LEAST: u64 = 6;

/// How often the process is looked at: seldom while it holds under half of
/// the allowance, which it does not fill in so short a time.
const LOOK: Duration = Duration::from_millis(5);
const LOOK_SELDOM: Duration = Duration::from_millis(50);

/// The least share of the room that a worker begins a batch for beside its
/// table's first: what one of 48 MiB takes to write. With less each a server
/// of many processors would build as many batches, each a small file.
const SHARE: u64 = (1 + WRITTEN) * if cfg!(test) { 48 << 10 } else { 48 << 20 };

/// How long a worker whose batch has been written is still one of those that
/// share the room: it has the next one soon, if its table has any rows.
const LATELY: Duration = Duration::from_millis(if cfg!(test) { 300 } else { 10_000 });

/// What may be held where nobody said, of the `memory` that the process may
/// use: three quarters of it, less what each of its workers keeps that is in
/// no count, which with sixteen in 3 GiB was as much as the quarter that is
/// left. Half of the memory at the least.
pub fn allowance(memory: u64, workers: usize) -> u64 {
    (memory / 4 * 3).saturating_sub((workers as u64) << 24).max(memory / 2)
}

/// What a batch with so many bytes of requests in it, and so many in its
/// columns, holds.
pub fn of_rows(raw: usize, columns: usize, rows: usize) -> u64 {
    raw.max(columns) as u64 + rows as u64 * EACH_ROW
}

/// The memory that the ingest side of a server may hold, and what it does.
pub struct Held {
    /// The allowance. Zero for none.
    most: u64,
    /// What the engines' other parts hold now, and what the requests do that
    /// are in no batch yet ([`Held::requests`]).
    beside: Box<dyn Fn() -> u64 + Send + Sync>,
    requests: OnceLock<Box<dyn Fn() -> u64 + Send + Sync>>,
    metrics: Arc<Metrics>,
    now: Mutex<Now>,
    /// Told when a batch has been written.
    wake: Condvar,
    /// What all the batches hold, and what they come to when each is
    /// written; read without the lock.
    all: AtomicU64,
    written: AtomicU64,
    /// What the process was seen to hold, while that is most of the
    /// allowance; zero otherwise.
    seen: AtomicU64,
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} bytes of {} for all of ingest", self.all.load(Relaxed), self.most)
    }
}

#[derive(Default)]
struct Now {
    /// The workers there have been.
    workers: u64,
    /// The batches that are no small ones, or are to be none.
    sharers: u64,
    /// The workers that had one until lately and have none now, and since
    /// when.
    left: Vec<(u64, Instant)>,
    /// Those that are being written.
    writing: u64,
    /// The turns given to those that wait to be, and the next to go.
    given: u64,
    next: u64,
    /// Those that were, and wait to go on ([`Writing::back`]): before any
    /// that has not begun.
    returning: u64,
}

impl Held {
    /// `most` bytes for all of it, zero for no bound, of which its other
    /// parts hold what `beside` says.
    pub fn new(most: u64, metrics: Arc<Metrics>, beside: impl Fn() -> u64 + Send + Sync + 'static) -> Arc<Held> {
        Arc::new(Held { most, beside: Box::new(beside), requests: OnceLock::new(), metrics, now: Mutex::default(), wake: Condvar::new(), all: AtomicU64::new(0), written: AtomicU64::new(0), seen: AtomicU64::new(0) })
    }

    /// The count of a pipeline that is held to nothing.
    pub fn none(metrics: Arc<Metrics>) -> Arc<Held> {
        Held::new(0, metrics, || 0)
    }

    /// Says what the requests hold that are in no batch yet. Once, before
    /// the server takes any.
    pub fn requests(&self, what: impl Fn() -> u64 + Send + Sync + 'static) {
        let _ = self.requests.set(Box::new(what));
    }

    /// The allowance in MiB, zero where there is none.
    pub fn most_mib(&self) -> u64 {
        self.most >> 20
    }

    fn now(&self) -> MutexGuard<'_, Now> {
        self.now.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// What the batches may hold together now, those being written with all
    /// they take for it. As good as no bound without an allowance.
    fn room(&self) -> u64 {
        match self.most {
            0 => u64::MAX,
            most => most.saturating_sub(self.others()).max(most / LEAST),
        }
    }

    /// What is held beside the batches: what the other parts say, or what
    /// the process was seen to hold where that is more.
    fn others(&self) -> u64 {
        let said = (self.beside)() + self.requests.get().map_or(0, |requests| requests());
        said.max(self.seen.load(Relaxed).saturating_sub(self.all.load(Relaxed)))
    }

    /// Whether what is held is within the allowance, what a part has just
    /// said that it is about to take among it: a merge begins then.
    pub fn is_room(&self) -> bool {
        self.most == 0 || self.others() + self.all.load(Relaxed) <= self.most
    }

    /// What the parts beside the batches say that they hold, for a test.
    #[cfg(test)]
    pub(crate) fn said_for_tests(&self) -> u64 {
        (self.beside)() + self.requests.get().map_or(0, |requests| requests())
    }

    /// As the process is seen to hold `resident`, for a test.
    #[cfg(test)]
    pub(crate) fn seen_for_tests(&self, resident: u64) {
        self.sees(resident);
    }

    /// The process holds so much. Says whether that is short of memory: from
    /// when it holds the allowance until it holds three quarters of it.
    fn sees(&self, resident: u64) -> bool {
        let short = resident >= if self.seen.load(Relaxed) > 0 { self.most / 4 * 3 } else { self.most };
        self.seen.store(if short { resident } else { 0 }, Relaxed);
        short
    }

    /// The same, with a thread that looks at what the process holds for as
    /// long as this is there. One in a process: what it sees and has the
    /// allocator do is the process's.
    pub fn watched(self: Arc<Held>) -> Arc<Held> {
        if self.most > 0 {
            let watched = Arc::downgrade(&self);
            let looks = move || {
                let mut short = false;
                while let Some(held) = watched.upgrade() {
                    // What merges put by in a place that is in memory is
                    // as much the process's, and in none of its pages.
                    let mut resident = resident_bytes() + crate::index::put_by_in_memory();
                    if resident >= held.most && !short {
                        // What the allocator keeps goes first, all at one
                        // time and by this thread, which costs the others
                        // next to nothing.
                        held.metrics.memory_given_back.fetch_add(1, Relaxed);
                        crate::heap::collect(crate::heap::Give::All);
                        resident = resident_bytes() + crate::index::put_by_in_memory();
                    }
                    if held.sees(resident) != short {
                        short = !short;
                        held.metrics.memory_short.store(u64::from(short), Relaxed);
                        crate::heap::give_back_at_once(short);
                    }
                    let soon = resident >= held.most / 2;
                    drop(held);
                    std::thread::sleep(if soon { LOOK } else { LOOK_SELDOM });
                }
                crate::heap::give_back_at_once(false);
            };
            if let Err(err) = std::thread::Builder::new().name("held".into()).spawn(looks) {
                eprintln!("what the process holds is not looked at, only what its parts say they hold (--ingest-memory-mb): no thread for it: {err}");
            }
        }
        self
    }

    /// Waits for as long as others go before it, or a batch is written and
    /// there is no room for `more` beside it.
    fn waits<'a>(&'a self, mut now: MutexGuard<'a, Now>, more: u64, others: impl Fn(&Now) -> bool) -> MutexGuard<'a, Now> {
        let began = Instant::now();
        let mut waited = false;
        while others(&now) || (now.writing > 0 && self.all.load(Relaxed).saturating_add(more) > self.room()) {
            if !std::mem::replace(&mut waited, true) {
                self.metrics.batches_waiting.fetch_add(1, Relaxed);
            }
            // What the other parts hold says nothing when it is less.
            now = self.wake.wait_timeout(now, Duration::from_millis(20)).unwrap_or_else(|poisoned| poisoned.into_inner()).0;
        }
        if waited {
            self.metrics.batches_waiting.fetch_sub(1, Relaxed);
            self.metrics.batches_waited_ns.fetch_add(began.elapsed().as_nanos() as u64, Relaxed);
        }
        now
    }

    /// A worker's batch, with nothing in it yet.
    pub fn batch(self: &Arc<Held>) -> Batch {
        let mut now = self.now();
        now.workers += 1;
        Batch { held: self.clone(), worker: now.workers, rows: 0, more: 0, joined: false, written: 0 }
    }
}

/// What the process holds of the machine's memory but the pages of files,
/// which the system takes back by itself: of `/proc/self/statm`, in pages,
/// the second number less the third. Zero where there is none.
fn resident_bytes() -> u64 {
    let mut said = [0u8; 128];
    let Ok(n) = std::fs::File::open("/proc/self/statm").and_then(|mut file| std::io::Read::read(&mut file, &mut said)) else { return 0 };
    let pages: Vec<u64> = std::str::from_utf8(&said[..n]).unwrap_or("").split(' ').filter_map(|pages| pages.parse().ok()).collect();
    let [_, resident, files, ..] = pages[..] else { return 0 };
    resident.saturating_sub(files) * unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(0) as u64
}

/// What one worker's batch holds, taken from the server's count when the
/// worker ends.
pub struct Batch {
    held: Arc<Held>,
    worker: u64,
    /// Its rows, and what writing them takes beside while they are written.
    rows: u64,
    more: u64,
    /// Whether its worker joined for a backlog ([`Batch::joins`]).
    joined: bool,
    /// What it is counted as when it is written.
    written: u64,
}

impl Batch {
    fn is(&mut self, rows: u64, more: u64, joined: bool) {
        let held = &self.held;
        let sharers = i64::from(joined || rows >= SMALL) - i64::from(self.joined || self.rows >= SMALL);
        if sharers != 0 {
            let mut now = held.now();
            now.sharers = now.sharers.saturating_add_signed(sharers);
            now.left.retain(|(worker, since)| *worker != self.worker && since.elapsed() < LATELY);
            if sharers < 0 {
                now.left.push((self.worker, Instant::now()));
            }
        }
        let written = match rows {
            0..SMALL if !joined => rows,
            _ => rows.saturating_mul(1 + WRITTEN).max(if joined { SHARE } else { 0 }),
        };
        // Wrapping: what is taken off is what was put on.
        held.written.fetch_add(written.wrapping_sub(self.written), Relaxed);
        let change = (rows + more).wrapping_sub(self.rows + self.more);
        held.all.fetch_add(change, Relaxed);
        held.metrics.batches_held_bytes.fetch_add(change, Relaxed);
        (self.rows, self.more, self.joined, self.written) = (rows, more, joined, written);
    }

    /// A worker other than its table's first is to begin the batch. Says
    /// whether it may: the room is as many shares as it takes.
    pub fn joins(&mut self) -> bool {
        let held = self.held.clone();
        if held.most > 0 {
            let room = held.room();
            let mut now = held.now();
            if now.sharers > 0 && room / (now.sharers + 1) < SHARE {
                return false;
            }
            // Counted under the lock, so that of several that ask at once no
            // more are told they may.
            now.sharers += 1;
            now.left.retain(|(worker, _)| *worker != self.worker);
            drop(now);
            self.joined = true;
            held.written.fetch_add(SHARE, Relaxed);
            self.written = SHARE;
        }
        true
    }

    /// There was nothing for it to begin with, or it has been written.
    pub fn ended(&mut self) {
        self.is(0, 0, false);
    }

    /// The batch holds so much now ([`of_rows`]). Says whether it is to end
    /// here, where its worker would have taken more rows: there is no room
    /// to write it beside the others, and it has its share of what there is,
    /// or more; or it has more than half of it, and others have batches too.
    pub fn holds(&mut self, rows: u64) -> bool {
        self.is(rows, 0, self.joined);
        let held = &self.held;
        if held.most == 0 || rows < SMALL {
            return false;
        }
        let room = held.room();
        let now = held.now();
        let others = now.sharers > 1 || now.left.iter().any(|(_, since)| since.elapsed() < LATELY);
        held.written.load(Relaxed) > room && self.written >= room / now.sharers.max(1) || others && self.written > room / 2
    }

    /// Before its worker takes more rows: waits while the process holds an
    /// eighth more than the allowance and another batch is being written,
    /// which gives back several times what this one would take. Not a batch
    /// of few rows.
    pub fn rests(&self) {
        let held = &self.held;
        if self.rows < SMALL {
            return;
        }
        let far = || held.seen.load(Relaxed) > held.most + held.most / 8;
        if !far() {
            return;
        }
        let mut now = held.now();
        while now.writing > 0 && far() {
            now = held.wake.wait_timeout(now, LOOK).unwrap_or_else(|poisoned| poisoned.into_inner()).0;
        }
    }

    /// Waits until there is room to write the batch, or nothing is written
    /// and it is its turn, and counts what that takes until
    /// [`Writing::ends`].
    pub fn writes(&mut self) -> Writing<'_> {
        let (rows, more) = (self.rows, self.rows.saturating_mul(WRITTEN));
        let held = self.held.clone();
        if rows < SMALL {
            return Writing { batch: self, counted: false };
        }
        let mut now = held.now();
        let turn = now.given;
        now.given += 1;
        let mut now = held.waits(now, more, |now| now.next != turn || now.returning > 0);
        now.next += 1;
        now.writing += 1;
        // Before the next looks whether there is room beside it.
        self.is(rows, more, self.joined);
        drop(now);
        held.wake.notify_all();
        Writing { batch: self, counted: true }
    }
}

impl Drop for Batch {
    fn drop(&mut self) {
        self.ended();
    }
}

/// A batch that is being written.
pub struct Writing<'a> {
    batch: &'a mut Batch,
    /// Whether it is one of those that others wait for.
    counted: bool,
}

impl Writing<'_> {
    /// Its worker waits for something else than the writing, the room for a
    /// file on its way or for a commit: that may be for long, and no other
    /// batch is to wait for it. What it has made of its rows by then is
    /// counted where it waits.
    pub fn aside(&mut self) {
        if std::mem::take(&mut self.counted) {
            self.batch.is(self.batch.rows, 0, self.batch.joined);
            self.batch.held.now().writing -= 1;
            self.batch.held.wake.notify_all();
        }
    }

    /// Its files are made, and nothing is held of its rows.
    pub fn done(&mut self) {
        self.aside();
        self.batch.ended();
    }

    /// Its worker goes on with it, once there is room for that again or none
    /// is written: another may have begun meanwhile, and the two were more
    /// than there was room for. It goes before those that have not begun.
    pub fn back(&mut self) {
        let (rows, more) = (self.batch.rows, self.batch.rows.saturating_mul(WRITTEN));
        if !self.counted && rows >= SMALL {
            let held = self.batch.held.clone();
            let mut now = held.now();
            now.returning += 1;
            let mut now = held.waits(now, more, |_| false);
            now.returning -= 1;
            now.writing += 1;
            self.batch.is(rows, more, self.batch.joined);
            drop(now);
            held.wake.notify_all();
            self.counted = true;
        }
    }
}

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        self.done();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIB: u64 = 1 << 10;

    /// The count of a server that may hold 1,000 KiB, and what its other
    /// parts hold, which a test sets.
    fn thousand() -> (Arc<Held>, Arc<AtomicU64>, Arc<Metrics>) {
        let (others, metrics) = (Arc::new(AtomicU64::new(0)), Arc::new(Metrics::default()));
        let beside = others.clone();
        (Held::new(1000 * KIB, metrics.clone(), move || beside.load(Relaxed)), others, metrics)
    }

    #[test]
    fn a_batch_ends_where_there_is_no_room_to_write_it_and_it_has_its_share() {
        let (held, others, metrics) = thousand();
        let (mut one, mut two, mut quiet) = (held.batch(), held.batch(), held.batch());
        // Two of 125 are 1,000 when they are written: there is room.
        assert!(!quiet.holds(0) && !one.holds(125 * KIB) && !two.holds(125 * KIB));
        assert_eq!(metrics.batches_held_bytes.load(Relaxed), 250 * KIB);
        // More of one is more than its share, and the other has it as well.
        assert!(one.holds(126 * KIB) && two.holds(125 * KIB));
        // One that has less goes on where the other has more, and none has
        // more than half where another has any.
        assert!(!two.holds(100 * KIB) && !one.holds(125 * KIB) && one.holds(126 * KIB));
        // The other parts take room, and it is a share of what they leave.
        others.store(600 * KIB, Relaxed);
        assert!(!two.holds(49 * KIB) && two.holds(50 * KIB));
        // However much they take, a sixth of all is the batches'; and a
        // quiet table's batch never ends for it, nor counts as one of them.
        others.store(9000 * KIB, Relaxed);
        assert!(!two.holds(20 * KIB) && two.holds(21 * KIB) && !quiet.holds(7 * KIB) && !two.holds(20 * KIB));
        // The requests that are in no batch yet are counted with them.
        others.store(0, Relaxed);
        assert!(!one.holds(100 * KIB) && !two.holds(100 * KIB));
        held.requests(|| 600 * KIB);
        assert!(one.holds(100 * KIB));
        drop((one, two, quiet));
        assert_eq!((metrics.batches_held_bytes.load(Relaxed), held.all.load(Relaxed), held.written.load(Relaxed), held.now().sharers), (0, 0, 0, 0));
        // Held to nothing, none ends and all may begin.
        let mut free = Held::none(metrics).batch();
        assert!(free.joins() && !free.holds(u64::MAX / 8));
    }

    /// A batch may have all of the room while no other is built, and leaves
    /// half of it to those whose workers had one until just now.
    #[test]
    fn a_batch_leaves_room_for_those_that_were_there_just_now() {
        let (held, _, _) = thousand();
        let (mut one, mut two) = (held.batch(), held.batch());
        assert!(!one.holds(250 * KIB) && one.holds(251 * KIB));
        // What it has written itself is no other's, nor is a quiet table's.
        one.ended();
        two.holds(KIB);
        two.ended();
        assert!(!one.holds(250 * KIB));
        two.holds(10 * KIB);
        two.ended();
        assert!(!one.holds(125 * KIB) && one.holds(126 * KIB));
        std::thread::sleep(LATELY);
        assert!(!one.holds(250 * KIB));
        // One that joins is counted once.
        two.ended();
        one.ended();
        assert!(one.joins() && held.now().left.is_empty() && held.now().sharers == 1);
    }

    #[test]
    fn three_quarters_of_the_memory_less_a_little_for_each_worker_may_be_held() {
        const GIB: u64 = 1 << 30;
        assert_eq!([(3, 1), (3, 16), (8, 4), (64, 16), (1, 16), (0, 16)].map(|(gib, workers)| allowance(gib * GIB, workers) >> 20), [2288, 2048, 6080, 48896, 512, 0]);
    }

    #[test]
    fn what_the_process_is_seen_to_hold_counts_while_memory_is_short() {
        let (held, others, _) = thousand();
        others.store(200 * KIB, Relaxed);
        let mut one = held.batch();
        assert!(!one.holds(200 * KIB) && held.is_room());
        // Under the allowance the parts are believed.
        assert!(!held.sees(999 * KIB) && !one.holds(200 * KIB) && held.is_room());
        // At it, all that is held beyond the batches is the other parts'.
        assert!(held.sees(1000 * KIB) && one.holds(200 * KIB) && held.is_room());
        assert_eq!(held.room(), 200 * KIB);
        assert!(held.sees(1100 * KIB) && !held.is_room());
        // Until a quarter of it is free again.
        assert!(held.sees(750 * KIB) && one.holds(200 * KIB) && !one.holds(80 * KIB));
        assert!(!held.sees(749 * KIB) && !one.holds(200 * KIB) && held.is_room());
        assert!(!held.sees(999 * KIB));
        // A part that says it is about to take more than there is waits.
        others.store(801 * KIB, Relaxed);
        assert!(!held.is_room() && Held::none(Arc::default()).is_room());
        assert!((1 << 20..1 << 45).contains(&resident_bytes()), "{}", resident_bytes());
    }

    #[test]
    fn a_worker_takes_no_more_rows_while_far_too_much_is_held_and_another_batch_is_written() {
        let (held, _, _) = thousand();
        let (mut writes, mut takes, mut quiet) = (held.batch(), held.batch(), held.batch());
        (writes.holds(100 * KIB), takes.holds(100 * KIB), quiet.holds(KIB));
        // With nobody who gives anything back, and with an eighth more than
        // may be held but no more, it goes on.
        held.sees(1200 * KIB);
        takes.rests();
        let mut writing = Some(writes.writes());
        held.sees(1125 * KIB);
        takes.rests();
        held.sees(1126 * KIB);
        quiet.rests();
        // Until less is held, or the other has been written.
        for written in [false, true] {
            held.sees(1126 * KIB);
            let went_on = std::thread::scope(|scope| {
                let waits = scope.spawn(|| takes.rests());
                std::thread::sleep(LOOK * 10);
                let went_on = waits.is_finished();
                match written {
                    true => writing = None,
                    false => assert!(held.sees(1125 * KIB)),
                }
                went_on
            });
            assert!(!went_on, "it takes more rows while far too much is held");
        }
        held.sees(1126 * KIB);
        takes.rests();
    }

    #[test]
    fn a_worker_joins_where_the_room_is_a_share_more() {
        let (held, others, _) = thousand();
        // Shares of 192 KiB: five of them.
        let mut batches: Vec<Batch> = (0..6).map(|_| held.batch()).collect();
        let joined: Vec<bool> = batches.iter_mut().map(|batch| batch.joins()).collect();
        assert_eq!(joined, [true, true, true, true, true, false]);
        // A table's first worker asks nobody, and is one that shares: when
        // two of the others have written theirs one may begin.
        assert!(!batches[5].holds(40 * KIB));
        batches[0].ended();
        assert!(!batches[0].joins());
        batches[1].ended();
        assert!(batches[0].joins() && !batches[1].joins());
        // The batch counts as its share until it is more.
        assert_eq!(held.written.load(Relaxed), 5 * SHARE - SHARE + 160 * KIB);
        batches[0].holds(50 * KIB);
        assert_eq!(held.written.load(Relaxed), 3 * SHARE + 360 * KIB);
        // Where the other parts have the room none joins, but where nobody
        // builds a batch at all.
        others.store(9000 * KIB, Relaxed);
        batches.iter_mut().for_each(Batch::ended);
        assert!(batches[0].joins() && !batches[1].joins());
        batches.clear();
        assert_eq!((held.written.load(Relaxed), held.now().sharers), (0, 0));
    }

    /// A batch that had to wait for something else goes on when the one that
    /// began meanwhile is written, and not beside it; and before the next.
    #[test]
    fn a_batch_that_goes_on_waits_for_the_one_that_began_meanwhile() {
        let (held, others, metrics) = thousand();
        others.store(9000 * KIB, Relaxed);
        let (mut one, mut two) = (held.batch(), held.batch());
        (one.holds(200 * KIB), two.holds(100 * KIB));
        let mut writing = one.writes();
        writing.aside();
        let begun = two.writes();
        // What each saw of the others is looked at when all have ended: one
        // that fails before would leave them waiting.
        let (order, seen) = (Mutex::new(Vec::new()), Mutex::new(Vec::new()));
        let sees = |who| {
            let gone = order.lock().unwrap().len();
            seen.lock().unwrap().push((who, gone, held.now().writing, metrics.batches_waiting.load(Relaxed)));
        };
        std::thread::scope(|scope| {
            let waits = |waiting: u64| {
                let began = Instant::now();
                while metrics.batches_waiting.load(Relaxed) != waiting && began.elapsed() < Duration::from_secs(10) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                std::thread::sleep(Duration::from_millis(100));
            };
            scope.spawn(|| {
                let mut three = held.batch();
                three.holds(100 * KIB);
                let _writing = three.writes();
                order.lock().unwrap().push("the next");
            });
            waits(1);
            scope.spawn(|| {
                writing.back();
                order.lock().unwrap().push("goes on");
                std::thread::sleep(Duration::from_millis(100));
                sees("goes on");
                writing.done();
            });
            waits(2);
            sees("begun");
            drop(begun);
        });
        // The one that is written alone, and the two others wait; and then
        // the one that goes on alone, and the next waits.
        assert_eq!(seen.into_inner().unwrap(), [("begun", 0, 1, 2), ("goes on", 1, 1, 1)]);
        assert_eq!(order.into_inner().unwrap(), ["goes on", "the next"]);
        let now = held.now();
        assert_eq!((metrics.batches_held_bytes.load(Relaxed), now.writing, now.returning), (0, 0, 0));
    }

    #[test]
    fn no_more_batches_are_written_at_once_than_there_is_room_for_and_one_always_is() {
        let (held, others, metrics) = thousand();
        others.store(9000 * KIB, Relaxed);
        let mut one = held.batch();
        one.holds(200 * KIB);
        // There is room for none, and one is written.
        let mut writing = one.writes();
        assert_eq!(metrics.batches_held_bytes.load(Relaxed), 800 * KIB);
        // Another waits for it, and a quiet table's does not.
        let of = held.clone();
        let two = std::thread::spawn(move || {
            let mut two = of.batch();
            two.holds(100 * KIB);
            drop(two.writes());
        });
        let mut quiet = held.batch();
        quiet.holds(KIB);
        drop(quiet.writes());
        let waits = |waiting: u64| {
            let began = Instant::now();
            while metrics.batches_waiting.load(Relaxed) != waiting {
                assert!(began.elapsed() < Duration::from_secs(30), "{waiting} do not wait");
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        waits(1);
        std::thread::sleep(Duration::from_millis(100));
        assert!(!two.is_finished());
        // It goes when the first waits for something else, which may be for
        // long, and the first goes on after it.
        writing.aside();
        two.join().unwrap();
        writing.back();
        assert_eq!((metrics.batches_waiting.load(Relaxed), held.now().writing), (0, 1));
        assert!(metrics.batches_waited_ns.load(Relaxed) >= 100_000_000);
        // And it goes when there is room, though the first is still written.
        let of = held.clone();
        let two = std::thread::spawn(move || {
            let mut two = of.batch();
            two.holds(40 * KIB);
            drop(two.writes());
        });
        waits(1);
        others.store(0, Relaxed);
        two.join().unwrap();
        drop(writing);
        assert_eq!((metrics.batches_held_bytes.load(Relaxed), held.now().writing), (0, 0));
    }

    /// Two that are written at one time are together no more than there
    /// is room for, however they come; a race, so many turns.
    #[test]
    fn two_written_at_once_have_room_for_both() {
        let (held, _, _) = thousand();
        let wrote = Mutex::new((0u64, 0u64));
        let (both, over) = (AtomicU64::new(0), AtomicU64::new(0));
        std::thread::scope(|scope| {
            for who in 0..3u64 {
                let (held, wrote, both, over) = (&held, &wrote, &both, &over);
                scope.spawn(move || {
                    let mut batch = held.batch();
                    for turn in 0..400_000u64 {
                        let rows = (60 + 30 * ((who * 3 + turn * 7) % 4)) * KIB;
                        batch.holds(rows);
                        let mut writing = batch.writes();
                        for goes_on in [false, true] {
                            {
                                let mut now = wrote.lock().unwrap();
                                *now = (now.0 + 4 * rows, now.1 + 1);
                                if now.1 > 1 {
                                    both.fetch_add(1, Relaxed);
                                    over.fetch_add(u64::from(now.0 > 1000 * KIB), Relaxed);
                                }
                            }
                            (0..turn % 64).for_each(|_| std::hint::spin_loop());
                            {
                                let mut now = wrote.lock().unwrap();
                                *now = (now.0 - 4 * rows, now.1 - 1);
                            }
                            if goes_on || turn % 3 > 0 {
                                break;
                            }
                            writing.aside();
                            writing.back();
                        }
                        drop(writing);
                    }
                });
            }
        });
        let now = held.now();
        assert_eq!((over.load(Relaxed), held.all.load(Relaxed), held.written.load(Relaxed), now.writing, now.returning, now.sharers, now.given - now.next), (0, 0, 0, 0, 0, 0, 0));
        assert!(both.load(Relaxed) > 100);
    }

    /// Whatever workers do and in whatever order, none waits for ever
    /// and all that was counted is given back.
    #[test]
    fn counts_come_back_to_nought_and_none_waits_for_ever() {
        let (held, others, metrics) = thousand();
        let (turns, over) = (AtomicU64::new(0), std::sync::atomic::AtomicBool::new(false));
        std::thread::scope(|scope| {
            let (held, others, turns, over) = (&held, &others, &turns, &over);
            let workers: Vec<_> = (0..12u64)
                .map(|who| {
                    scope.spawn(move || {
                        let mut state = 0x9e37_79b9_7f4a_7c15u64.wrapping_mul(who + 1);
                        let mut next = move |most: u64| {
                            state ^= state << 13;
                            state ^= state >> 7;
                            state ^= state << 17;
                            state % most
                        };
                        let mut batch = held.batch();
                        for _ in 0..20_000 {
                            turns.fetch_add(1, Relaxed);
                            if who > 3 && !batch.joins() {
                                batch.ended();
                                std::thread::yield_now();
                                continue;
                            }
                            let mut rows = 0;
                            for _ in 0..next(6) {
                                rows += next(90) * KIB;
                                if batch.holds(rows) {
                                    break;
                                }
                                batch.rests();
                            }
                            if next(10) == 0 {
                                batch.ended();
                                continue;
                            }
                            let mut writing = batch.writes();
                            for _ in 0..next(4) {
                                if next(2) == 0 {
                                    writing.aside();
                                }
                                if next(2) == 0 {
                                    writing.back();
                                }
                            }
                            if next(2) == 0 {
                                writing.done();
                                writing.aside();
                            }
                        }
                    })
                })
                .collect();
            scope.spawn(move || {
                let mut at = 0u64;
                while !over.load(Relaxed) {
                    at += 1;
                    others.store([0, 500, 9000, 100][at as usize % 4] * KIB, Relaxed);
                    held.sees([0, 1200, 900, 1300, 100][at as usize % 5] * KIB);
                    std::thread::sleep(Duration::from_micros(200));
                }
                held.sees(0);
            });
            let mut before = (turns.load(Relaxed), Instant::now());
            while workers.iter().any(|worker| !worker.is_finished()) {
                std::thread::sleep(Duration::from_millis(50));
                let now = turns.load(Relaxed);
                if now != before.0 {
                    before = (now, Instant::now());
                }
                if before.1.elapsed() > Duration::from_secs(20) {
                    let now = held.now();
                    eprintln!("nobody has gone on for 20 s: writing {}, returning {}, given {}, next {}, sharers {}, all {}, room {}", now.writing, now.returning, now.given, now.next, now.sharers, held.all.load(Relaxed), held.room());
                    std::process::abort();
                }
            }
            over.store(true, Relaxed);
        });
        let now = held.now();
        assert_eq!((held.all.load(Relaxed), held.written.load(Relaxed), now.writing, now.returning, now.sharers, now.given - now.next), (0, 0, 0, 0, 0, 0));
        assert_eq!((metrics.batches_held_bytes.load(Relaxed), metrics.batches_waiting.load(Relaxed)), (0, 0));
    }
}
