//! What a reader lets go of when a question has ended.
//!
//! A question may take more of the files' metadata than the reader keeps
//! between questions (`--metadata-cache-mb`): a trace asked for by its id
//! reads the footer of every file that holds a span of it, a thousand of
//! them. Letting go of what is past the allowance is taking it out of the
//! tables' caches and freeing it, and the freeing is the long part: a
//! quarter of a second for those footers.
//!
//! It was done at the beginning of the next question, whoever asked it and
//! of whatever table, and that asker waited for it. It is done when the
//! question that took it ends, however it ends ([`Ended`]), on a thread
//! that answers nobody where there is one to be had, and a question that
//! begins meanwhile neither does it nor waits for it.
//!
//! A reader told to keep nothing from one question to the next
//! (`--keep-no-data`, `--metadata-cache-mb 0`) promises more: a question
//! that begins after another has ended finds nothing of what that one
//! held. There a question lets go of everything itself as it begins, as it
//! always did, within its time, and waits for a settling that is under
//! way; and a settling asked for by a question's end does nothing while
//! another question is under way, which let go of everything as it began
//! and is not to lose what it has read since.

use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::giving::{Giving, Why};
use crate::kept::Registry;
use crate::parted::Parted;

/// No settling is under way or asked for.
const IDLE: u8 = 0;
/// One is under way, or is about to be.
const UNDER_WAY: u8 = 1;
/// And a question has ended since it began: it is done once more.
const OWED: u8 = 2;

/// What a reader keeps from one question to the next, and the letting go
/// of the rest.
pub(crate) struct Settling {
    /// The tables whose caches are settled.
    registry: Arc<Registry>,
    /// Whether anything read of the contents of a table's files outlives a
    /// question.
    keep_data: bool,
    /// The bytes of index directories and footers that do.
    pub(crate) metadata_cache_bytes: u64,
    /// What has the allocator hand back to the system what a question
    /// freed and what was let go of for it, on a thread of its own.
    pub(crate) giving: Giving,
    /// Held by a settling while it takes out of the caches what goes, and
    /// by the beginning of a question in a reader that keeps nothing.
    one: Mutex<()>,
    /// The questions under way.
    under_way: AtomicUsize,
    /// [`IDLE`], [`UNDER_WAY`] or [`OWED`]: one settling at a time, and
    /// none left out.
    asked: AtomicU8,
    /// For tests: where a settling waits while a test holds it there
    /// ([`Latch`]), before it begins and with [`Settling::one`] held once
    /// it has taken out what goes; where it has counted what is held and
    /// taken nothing out yet; where what was taken out is freed, by
    /// a settling or by the beginning of a question that lets go itself;
    /// the thread the last settling was done on; how many questions have
    /// come to their beginning, how many settlings have been done, and
    /// how many were under way at once at the most.
    #[cfg(test)]
    pub(crate) before: Arc<Latch>,
    #[cfg(test)]
    pub(crate) within: Arc<Latch>,
    #[cfg(test)]
    pub(crate) counted: Arc<Latch>,
    #[cfg(test)]
    pub(crate) freeing: Arc<Latch>,
    #[cfg(test)]
    pub(crate) by: Mutex<Option<std::thread::ThreadId>>,
    #[cfg(test)]
    pub(crate) begun: AtomicUsize,
    #[cfg(test)]
    pub(crate) done: AtomicUsize,
    #[cfg(test)]
    at_once: (AtomicUsize, AtomicUsize),
}

/// For tests: a place in the code where whoever comes to it waits for as
/// long as a test holds it closed. The test is told how many have come,
/// so it need not go by the clock to know that one is there. A test that
/// fails with a latch closed is to end all the same, and its runtime does
/// not end while a thread of its own waits: the latch opens when the test
/// lets go of its hold on it ([`Closed`]), as it does when it fails, and
/// whoever waits there goes on after [`Latch::LONGEST`] whatever the test
/// does.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Latch {
    /// Whether it is closed, and how many have come to it.
    state: Mutex<(bool, usize)>,
    opened: std::sync::Condvar,
}

#[cfg(test)]
impl Latch {
    /// Twice what a test waits for anything: the test has failed by then.
    const LONGEST: std::time::Duration = std::time::Duration::from_secs(120);

    fn state(&self) -> MutexGuard<'_, (bool, usize)> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Closed from now, until it is opened or what is returned is let go
    /// of.
    pub(crate) fn closed(self: &Arc<Self>) -> Closed {
        self.state().0 = true;
        Closed(self.clone())
    }

    pub(crate) fn open(&self) {
        self.state().0 = false;
        self.opened.notify_all();
    }

    /// How many have come to it, waiting there still or gone on.
    pub(crate) fn came(&self) -> usize {
        self.state().1
    }

    fn pass(&self) {
        let mut state = self.state();
        state.1 += 1;
        drop(self.opened.wait_timeout_while(state, Self::LONGEST, |state| state.0));
    }
}

/// For tests: a test's hold on a latch it closed.
#[cfg(test)]
pub(crate) struct Closed(Arc<Latch>);

#[cfg(test)]
impl Drop for Closed {
    fn drop(&mut self) {
        self.0.open();
    }
}

/// For tests: taken out of the caches with the rest, it comes to
/// [`Settling::freeing`] where the rest is freed.
#[cfg(test)]
struct Freeing(Arc<Latch>);

#[cfg(test)]
impl Drop for Freeing {
    fn drop(&mut self) {
        self.0.pass();
    }
}

impl Settling {
    pub(crate) fn of(registry: Arc<Registry>, keep_data: bool, metadata_cache_bytes: u64, giving: Giving) -> Arc<Settling> {
        Arc::new(Settling {
            registry,
            keep_data,
            metadata_cache_bytes,
            giving,
            one: Mutex::new(()),
            under_way: AtomicUsize::new(0),
            asked: AtomicU8::new(IDLE),
            #[cfg(test)]
            before: Default::default(),
            #[cfg(test)]
            within: Default::default(),
            #[cfg(test)]
            counted: Default::default(),
            #[cfg(test)]
            freeing: Default::default(),
            #[cfg(test)]
            by: Default::default(),
            #[cfg(test)]
            begun: Default::default(),
            #[cfg(test)]
            done: Default::default(),
            #[cfg(test)]
            at_once: Default::default(),
        })
    }

    /// Whether the reader is told to keep nothing of some kind from one
    /// question to the next: what a question of such a reader finds held
    /// is exactly what it would find of a reader that had answered nothing
    /// yet, and what was measured of it is measured again.
    fn keeps_nothing(&self) -> bool {
        !self.keep_data || self.metadata_cache_bytes == 0
    }

    fn one(&self) -> MutexGuard<'_, ()> {
        // It guards nothing that a panic could leave half done.
        self.one.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A question begins. What is returned is the question's to keep until
    /// it has ended, however that comes about: see [`Ended`].
    ///
    /// By default nothing is let go of here and nothing waited for. In a
    /// reader that keeps nothing, everything that is not kept is let go of
    /// here, by the question and within its time, after a settling that is
    /// under way.
    pub(crate) fn begin(self: &Arc<Self>) -> Ended {
        #[cfg(test)]
        self.begun.fetch_add(1, SeqCst);
        if self.keeps_nothing() {
            let one = self.one();
            self.under_way.fetch_add(1, SeqCst);
            let gone = self.let_go();
            // Freed after the next question to begin can.
            drop(one);
            drop(gone);
        } else {
            self.under_way.fetch_add(1, SeqCst);
        }
        Ended(self.clone())
    }

    /// Take out of the tables' caches all that the reader does not keep
    /// between questions. What is returned is freed where it is dropped.
    fn let_go(&self) -> Parted {
        let mut gone = Parted::default();
        #[cfg(test)]
        gone.add(Parted::of(Freeing(self.freeing.clone())));
        // Only a table that a question has named since this was last done
        // may hold more than it did then: there may be thousands of others,
        // and none of them is looked at.
        let touched = self.registry.touched();
        if self.keeps_nothing() {
            for kept in &touched {
                let table = &kept.table;
                if !self.keep_data {
                    gone.add(table.packs.forget());
                }
                if self.metadata_cache_bytes == 0 {
                    gone.add(table.indexes.retain(|_| false));
                    gone.add(table.footers.retain(|_| false));
                }
            }
        }
        self.registry.measure(&touched);
        // The tables past those that are kept, whole, and then what is
        // held of the files' metadata past what is kept of that.
        gone.add(Parted::of(self.registry.let_go()));
        gone.add(self.trim());
        gone
    }

    /// Let go of what is held of index files and footers until it is within
    /// the bytes allowed, what was asked for longest ago first, and of each
    /// kind what costs a question least to be without:
    ///
    /// 1. the entries of an index directory's blocks, which are then held
    ///    as runs: a question reads the entries it needs beside the blocks,
    ///    in the same round, and the directory is held in a quarter less;
    /// 2. the directories' lists of terms, without which a term is found in
    ///    its block, a round before its rows, and footers as a scan reads
    ///    them, which are then held packed and made again when asked for,
    ///    with no request: both by when they were asked for. A footer
    ///    that goes so and was not yet packed when it was counted has
    ///    nothing to be held in, and goes altogether;
    /// 3. what is left of the directories, a fortieth of what they were, and
    ///    of the footers, a ninth: without it a file's data is read a round
    ///    later.
    ///
    /// What is let go of is taken out of the tables' caches here and
    /// returned, to be freed where the caller drops it: under none of the
    /// caches' locks ([`Parted`]).
    ///
    /// It is come to with every letting go ([`Settling::let_go`]): in a
    /// settling, which is done on a thread that answers nobody or, on a
    /// runtime of one thread or none, where the question ended; and where
    /// a question begins in a reader that keeps nothing. A reader told to
    /// keep none of the files' metadata has taken all of it out before
    /// this counts, and this finds what has landed since, if anything.
    ///
    /// Every table is gone through for it, so it is done once more than is
    /// allowed is held, and then until a sixteenth less is: a question that
    /// reads a file's metadata into a reader that is full does not have it
    /// done again for each file.
    fn trim(&self) -> Parted {
        if self.registry.metadata_bytes() <= self.metadata_cache_bytes {
            return Parted::default();
        }
        let allowed = self.metadata_cache_bytes - self.metadata_cache_bytes / 16;
        type Paths = std::collections::HashSet<object_store::path::Path>;
        // (when asked for, table, whether an index, path, bytes, of them entries of blocks, of them lists)
        // A footer's bytes are of both its forms, and in the place of the
        // lists are those of the form a scan reads.
        let mut held: Vec<(u64, usize, bool, object_store::path::Path, usize, usize, usize)> = Vec::new();
        let tables = self.registry.all();
        for (n, table) in tables.iter().map(|kept| &kept.table).enumerate() {
            held.extend(table.indexes.asked().into_iter().map(|(asked, path, bytes, blocks, lists)| (asked, n, true, path, bytes, blocks, lists)));
            held.extend(table.footers.asked().into_iter().map(|(asked, path, whole, packed)| (asked, n, false, path, whole + packed, 0, whole)));
        }
        let mut bytes: u64 = held.iter().map(|h| h.4 as u64).sum();
        let mut parted = Parted::default();
        if bytes <= allowed {
            self.registry.measure(&tables);
            return parted;
        }
        held.sort_unstable_by_key(|h| h.0);
        // What goes of each table: blocks' entries, lists, footers as a scan
        // reads them, directories, footers.
        let mut gone: Vec<[Paths; 5]> = tables.iter().map(|_| Default::default()).collect();
        for step in 0..3 {
            for (_, table, index, path, size, blocks, lists) in &held {
                if bytes <= allowed {
                    break;
                }
                let (goes, what) = match (step, *index) {
                    (0, true) => (*blocks, 0),
                    (1, true) => (*lists, 1),
                    (1, false) => (*lists, 2),
                    // What the steps before left of it.
                    (2, true) => (size - blocks - lists, 3),
                    (2, false) => (size - lists, 4),
                    _ => (0, 0),
                };
                if goes > 0 {
                    bytes -= goes as u64;
                    gone[*table][what].insert(path.clone());
                    // With no packed form when it was counted, it goes
                    // altogether: a footer is packed on a thread of its
                    // own, and a packed form that lands before the footer
                    // is taken out was not counted, and would be kept past
                    // the allowance.
                    if what == 2 && size == lists {
                        gone[*table][4].insert(path.clone());
                    }
                }
            }
        }
        #[cfg(test)]
        self.counted.pass();
        for (table, [runs, lists, whole, indexes, footers]) in tables.iter().map(|kept| &kept.table).zip(&gone) {
            parted.add(table.indexes.retain(|path| !indexes.contains(path)));
            parted.add(table.indexes.hold_less(|path| runs.contains(path), |path| lists.contains(path)));
            parted.add(table.footers.hold_packed(|path| whole.contains(path)));
            parted.add(table.footers.retain(|path| !footers.contains(path)));
        }
        self.registry.measure(&tables);
        parted
    }

    /// A question has ended: settle, or have the settling under way do it
    /// once more when it is done. One at a time: a second would find what
    /// the first is taking out and take it for held.
    ///
    /// On a thread that answers nobody where the runtime has them to give.
    /// Where it has not, a runtime of one thread or none at all, as the
    /// command line and tests may have it, here and now: whoever ended the
    /// question waits for it, after the answer has been made, and nobody
    /// else does.
    fn ended(self: &Arc<Self>) {
        self.under_way.fetch_sub(1, SeqCst);
        loop {
            match self.asked.compare_exchange(IDLE, UNDER_WAY, SeqCst, SeqCst) {
                Ok(_) => break,
                Err(UNDER_WAY) if self.asked.compare_exchange(UNDER_WAY, OWED, SeqCst, SeqCst).is_ok() => return,
                Err(UNDER_WAY) => continue,
                Err(_) => return,
            }
        }
        let run = Run { settling: self.clone(), done: false };
        match tokio::runtime::Handle::try_current() {
            // A runtime that is shutting down drops what it is given here
            // and does not run it: see [`Run`].
            Ok(runtime) if runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => drop(runtime.spawn_blocking(move || run.through())),
            _ => run.through(),
        }
    }

    /// One settling: what the reader does not keep is taken out of the
    /// caches with [`Settling::one`] held, and freed after it.
    fn settle(&self) {
        // Counted from before the lock: a second one under way beside
        // this would wait for it there, and is to be seen.
        #[cfg(test)]
        {
            let at_once = self.at_once.0.fetch_add(1, SeqCst) + 1;
            self.at_once.1.fetch_max(at_once, SeqCst);
            *self.by.lock().unwrap_or_else(PoisonError::into_inner) = Some(std::thread::current().id());
            self.before.pass();
        }
        let one = self.one();
        // In a reader that keeps nothing, a question under way let go of
        // everything as it began, and what is held now it has read since,
        // or a question beside it has: it finds that again while it runs,
        // as it would have before, and the last of them to end settles.
        let gone = if self.keeps_nothing() && self.under_way.load(SeqCst) > 0 { Parted::default() } else { self.let_go() };
        #[cfg(test)]
        self.within.pass();
        drop(one);
        drop(gone);
        // What the question held is freed by now, and what was let go of
        // for it: the allocator hands it back to the system a second from
        // here, and is given the occasion by a thread that answers nobody,
        // not by the next question's ([`crate::giving`]).
        //
        // Not so all that an answer sent whole holds: its rows are freed
        // when they have been written out and the bytes of its reply when
        // they have been sent, and neither is a question's end. Where
        // that is more than two seconds from here they come due when the
        // thread rests, and whichever thread next gives the occasion
        // hands them back: the next question's, in a reader left alone.
        self.giving.ask(Why::Ended);
        #[cfg(test)]
        {
            self.at_once.0.fetch_sub(1, SeqCst);
            self.done.fetch_add(1, SeqCst);
        }
    }

    /// Whether no settling is under way or asked for.
    #[cfg(test)]
    pub(crate) fn idle(&self) -> bool {
        self.asked.load(SeqCst) == IDLE
    }

    /// The most settlings that were under way at once, each from before
    /// it waited for [`Settling::one`] until it had freed what it took.
    #[cfg(test)]
    pub(crate) fn most_at_once(&self) -> usize {
        self.at_once.1.load(SeqCst)
    }
}

/// A question's hold on its end: when it is dropped the question has
/// ended, and the reader settles ([`Settling::ended`]). It is dropped with
/// what is known of the question ([`crate::Begun`]), which is when an
/// answer has been made of it, when it has failed, when whoever asked has
/// gone and its work is let go of, and when its rows, given a batch at a
/// time, are let go of read to the end or not. No end of a question is
/// without it, and none has to remember it.
pub(crate) struct Ended(Arc<Settling>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.ended();
    }
}

/// A settling that has been asked for, and those owed after it.
///
/// A runtime that is shutting down does not run what it is given for its
/// blocking threads. A settling that is dropped so, or that panics, leaves
/// none under way: the next question to end asks for one again. Only the
/// freeing is lost with a settling that is cut off, and a process that
/// ends frees everything.
struct Run {
    settling: Arc<Settling>,
    done: bool,
}

impl Run {
    fn through(mut self) {
        loop {
            self.settling.settle();
            if self.settling.asked.compare_exchange(UNDER_WAY, IDLE, SeqCst, SeqCst).is_ok() {
                break;
            }
            // A question ended while this was under way: once more, for
            // what it took.
            self.settling.asked.store(UNDER_WAY, SeqCst);
        }
        self.done = true;
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        if !self.done {
            self.settling.asked.store(IDLE, SeqCst);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::Ordering::{Relaxed, SeqCst};
    use std::sync::Arc;
    use std::time::Duration;

    use siglake::batch::Shape;
    use siglake::parquet_out::ParquetOptions;

    use crate::short::tests::{made, put_as, records};
    use crate::{Engine, Options, Unanswered, Within};

    use super::Latch;

    /// Reads every file's rows, and so its footer.
    pub(crate) const ALL: &str = "select max(length(body)) from logs";
    /// Reads nothing of any file.
    const COUNT: &str = "select count(*) from logs";
    pub(crate) const FILES: u64 = 4;
    /// Longer than anything here takes on a machine that does it at all:
    /// what waits this long has failed, and no test goes by it otherwise.
    pub(crate) const LONG: Duration = Duration::from_secs(60);

    /// A reader of a table of four files of a hundred rows, new under a
    /// directory named for `what`, that has read the table's version.
    ///
    /// Two things a reader does beside its questions are left out of it,
    /// because these tests count what an end leaves and neither waits for
    /// an end. It asks for no footer ahead: one asked for so is read by a
    /// task that is not its question's to wait for or to end, and which a
    /// machine with much else to do may give its turn when the question
    /// has ended and a settling has been done; the footer is then held
    /// until the next end, or read once more than a test counts. And it
    /// keeps footers whole, none packed: a footer is packed on a thread of
    /// its own, and when its packed form lands is that thread's to say. The
    /// test that wants one to land while a settling takes footers out
    /// lands it itself.
    pub(crate) async fn reader(what: &str, options: Options) -> Engine {
        let dir = crate::kept::tests::scratch(what);
        let (location, store, mut table) = made(&dir, "logs").await;
        for file in 0..FILES as usize {
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 100, 100, "prompt"), Shape::Otel, false, &ParquetOptions { row_group_rows: 1000, ..ParquetOptions::default() }).await;
        }
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options { footers_ahead: false, whole_footers: true, ..options }, None).unwrap();
        engine.run(COUNT).await.unwrap();
        settled(&engine).await;
        engine
    }

    /// A reader that keeps a byte of the files' metadata between
    /// questions: whatever a question read of it is past the allowance.
    pub(crate) fn a_byte() -> Options {
        Options { metadata_cache_bytes: 1, ..Options::default() }
    }

    /// A reader that keeps nothing from one question to the next.
    fn nothing() -> Options {
        Options { metadata_cache_bytes: 0, keep_data: false, ..Options::default() }
    }

    /// The footers held, and those read from the store so far.
    pub(crate) fn held(engine: &Engine) -> usize {
        engine.tables().iter().map(|(_, table)| table.footers.asked().len()).sum()
    }

    fn read(engine: &Engine) -> u64 {
        engine.tables().iter().map(|(_, table)| table.footers.read.load(Relaxed)).sum()
    }

    pub(crate) fn done(engine: &Engine) -> usize {
        engine.settling.done.load(SeqCst)
    }

    /// The questions that have come to their beginning so far.
    pub(crate) fn begun(engine: &Engine) -> usize {
        engine.settling.begun.load(SeqCst)
    }

    /// Until no settling is under way or asked for.
    pub(crate) async fn settled(engine: &Engine) {
        let waited = std::time::Instant::now();
        while !engine.settling.idle() {
            assert!(waited.elapsed() < LONG, "a settling did not end");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// The tasks there are on this runtime.
    fn tasks() -> usize {
        tokio::runtime::Handle::current().metrics().num_alive_tasks()
    }

    /// Until there are no more tasks on this runtime than `before`: those
    /// of a question let go of end after it, each at the end of its turn
    /// on a thread.
    async fn ended(before: usize) {
        let waited = std::time::Instant::now();
        while tasks() > before {
            assert!(waited.elapsed() < LONG, "the tasks of a question let go of did not end");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Until more have come to `latch` than the `before` that had.
    async fn came(latch: &Latch, before: usize) {
        let waited = std::time::Instant::now();
        while latch.came() <= before {
            assert!(waited.elapsed() < LONG, "nothing came to where a test held it");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Every footer held, past the allowance of a reader that keeps a
    /// byte, as a question leaves them whose end did not settle: so that
    /// an end which reads nothing itself is seen to let go of something.
    pub(crate) async fn holding(engine: &Engine) {
        engine.settling.asked.store(super::UNDER_WAY, SeqCst);
        engine.run(ALL).await.unwrap();
        engine.settling.asked.store(super::IDLE, SeqCst);
        assert_eq!(held(engine), FILES as usize);
    }

    /// What a question took past the allowance is let go of when the
    /// question ends, by the end itself and not by the question after it.
    /// These are on a runtime of one thread, where the settling is done
    /// where the question ends, so that each end is seen to do one. First:
    /// when its answer is made.
    #[tokio::test]
    async fn what_a_question_took_past_the_allowance_is_let_go_of_when_its_answer_is_made() {
        let engine = reader("ends-answered", a_byte()).await;
        let (before, asked) = (done(&engine), engine.settling.giving.asked());
        engine.run(ALL).await.unwrap();
        assert_eq!((done(&engine) - before, held(&engine), read(&engine)), (1, 0, FILES));
        // And the allocator is to be given its occasion for what was freed, by a thread of the reader's own.
        assert_eq!(engine.settling.giving.asked() - asked, 1);
        assert_eq!(engine.settling.most_at_once(), 1);
    }

    /// The allocator's thread is asked in the settling itself, on the
    /// line before the settling is counted done: so every end whose test
    /// counts its settling done has asked the thread, and the answered
    /// end above stands for them. One more is held all the same, the end
    /// with the least in common with it: rows let go of half read, where
    /// nothing is asked until they are let go of.
    #[tokio::test]
    async fn rows_let_go_of_half_read_have_the_allocator_given_its_occasion() {
        let engine = reader("ends-half-read-gives", a_byte()).await;
        let (before, asked) = (done(&engine), engine.settling.giving.asked());
        let mut rows = engine.rows_within("select body from logs", Within::default()).await.unwrap_or_else(|why| panic!("{why}"));
        assert!(rows.next().await.is_some_and(|rows| rows.is_ok()));
        assert_eq!((done(&engine) - before, engine.settling.giving.asked() - asked), (0, 0));
        drop(rows);
        assert_eq!((done(&engine) - before, engine.settling.giving.asked() - asked), (1, 1));
    }

    /// When it fails, after it has read the footers.
    #[tokio::test]
    async fn what_a_question_took_past_the_allowance_is_let_go_of_when_it_fails() {
        let engine = reader("ends-failed", a_byte()).await;
        let before = done(&engine);
        let failed = engine.run("select max(cast(body as bigint)) from logs").await;
        assert!(failed.is_err() && read(&engine) > 0, "it was to fail after it had read a footer");
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }

    /// When it is out of time: its beginning takes longer than it may take
    /// in all, so it has read nothing itself, and what is let go of was
    /// held before it.
    #[tokio::test]
    async fn a_question_out_of_time_is_an_end_that_settles() {
        let engine = reader("ends-late", a_byte()).await;
        holding(&engine).await;
        let before = done(&engine);
        *engine.slow_to_begin.lock().unwrap() = Some(Duration::from_millis(50));
        let late = engine.run_within(ALL, Within { time: Some(Duration::from_millis(10)), ..Within::default() }).await;
        assert!(matches!(late, Err(Unanswered::Time(_))));
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }

    /// When whoever asked lets go of it part way, as a client that goes
    /// away does: with every footer held before it, whatever it had come
    /// to read itself.
    #[tokio::test]
    async fn a_question_let_go_of_by_its_asker_is_an_end_that_settles() {
        let engine = reader("ends-let-go", a_byte()).await;
        holding(&engine).await;
        let before = done(&engine);
        {
            let asking = engine.run(ALL);
            tokio::pin!(asking);
            assert!(futures::poll!(asking.as_mut()).is_pending());
            assert_eq!((done(&engine), held(&engine)), (before, FILES as usize), "under way");
        }
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }

    /// A plan asked for and not run is a question to what the reader
    /// holds: making it reads the footers, and they are let go of when it
    /// has been made.
    #[tokio::test]
    async fn a_plan_asked_for_is_an_end_that_settles() {
        let engine = reader("ends-planned", a_byte()).await;
        let (before, asked) = (done(&engine), engine.settling.giving.asked());
        engine.explained(ALL, None).await.unwrap_or_else(|why| panic!("{why}"));
        assert_eq!((done(&engine) - before, held(&engine), read(&engine)), (1, 0, FILES));
        // And the allocator is to be given its occasion then, as at a question's end.
        assert_eq!(engine.settling.giving.asked() - asked, 1);
    }

    /// And it is under way while it is made: in a reader that keeps
    /// nothing, a question that ends meanwhile leaves it what is held.
    #[tokio::test]
    async fn a_plan_being_made_is_under_way_in_a_reader_that_keeps_nothing() {
        let engine = reader("planned-under-way", nothing()).await;
        let before = done(&engine);
        {
            let planning = engine.explained(ALL, None);
            tokio::pin!(planning);
            assert!(futures::poll!(planning.as_mut()).is_pending());
            engine.run(ALL).await.unwrap();
            assert_eq!((done(&engine) - before, held(&engine)), (1, FILES as usize), "let go of under a plan being made");
        }
        assert_eq!((done(&engine) - before, held(&engine)), (2, 0));
    }

    /// When its rows, given a batch at a time, are let go of half read:
    /// held while they are read, whatever the allowance.
    #[tokio::test]
    async fn what_a_question_took_past_the_allowance_is_let_go_of_when_its_rows_are_let_go_of_half_read() {
        let engine = reader("ends-half-read", a_byte()).await;
        let before = done(&engine);
        let mut rows = engine.rows_within("select body from logs", Within::default()).await.unwrap_or_else(|why| panic!("{why}"));
        assert!(rows.next().await.is_some_and(|rows| rows.is_ok()));
        assert!(held(&engine) > 0 && done(&engine) == before, "under way");
        drop(rows);
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }

    /// And when they are let go of read to the end, not before.
    #[tokio::test]
    async fn what_a_question_took_past_the_allowance_is_let_go_of_when_its_rows_are_let_go_of_read_to_the_end() {
        let engine = reader("ends-read", a_byte()).await;
        let before = done(&engine);
        let mut rows = engine.rows_within("select body from logs", Within::default()).await.unwrap_or_else(|why| panic!("{why}"));
        while rows.next().await.is_some() {}
        assert_eq!(done(&engine), before, "the rows are held still");
        drop(rows);
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }

    /// And on a runtime of several threads, as the server's is, where
    /// the settling is done on a thread that answers nobody: rows let go
    /// of half read.
    #[tokio::test(flavor = "multi_thread")]
    async fn rows_let_go_of_half_read_are_an_end_that_settles_on_a_runtime_of_several_threads() {
        let engine = reader("ends-half-read-threads", a_byte()).await;
        let _closed = engine.settling.before.closed();
        let (before, there) = (done(&engine), tasks());
        let mut rows = engine.rows_within("select body from logs", Within::default()).await.unwrap_or_else(|why| panic!("{why}"));
        assert!(rows.next().await.is_some_and(|rows| rows.is_ok()));
        assert!(held(&engine) > 0 && engine.settling.idle(), "under way");
        drop(rows);
        // Asked for by the end and not done by it: it waits where this holds it, on a thread of its own.
        assert!(!engine.settling.idle() && done(&engine) == before && held(&engine) > 0);
        // A task that read for the question and is in its turn on a thread may land a footer yet, one it was reading: what the
        // settling leaves is counted when they have ended.
        ended(there).await;
        engine.settling.before.open();
        settled(&engine).await;
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }

    /// A settling that was asked for and is never run, as one given to a
    /// runtime that is shutting down is not, leaves none under way: the
    /// next question to end asks for one again.
    #[tokio::test]
    async fn a_settling_that_is_never_run_leaves_none_under_way() {
        let engine = reader("never-run", a_byte()).await;
        engine.settling.asked.store(super::UNDER_WAY, SeqCst);
        drop(super::Run { settling: engine.settling.clone(), done: false });
        assert!(engine.settling.idle());
        let before = done(&engine);
        engine.run(ALL).await.unwrap();
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }

    /// `sql` asked on a thread of its own, and its answer's `stats`: so
    /// that a question which waits where it is not to is seen to, by the
    /// test that goes on beside it.
    fn asking(engine: &Arc<Engine>, sql: &'static str) -> tokio::task::JoinHandle<serde_json::Value> {
        let engine = engine.clone();
        tokio::spawn(async move { engine.run(sql).await.unwrap().stats })
    }

    /// By default a question lets go of nothing as it begins: what the
    /// one before it took past the allowance is held still when it has
    /// been answered, the settling that one's end asked for not having
    /// begun, and it read none of it again.
    #[tokio::test(flavor = "multi_thread")]
    async fn by_default_a_question_lets_go_of_nothing_as_it_begins() {
        let engine = reader("begins-with-all", a_byte()).await;
        let _closed = engine.settling.before.closed();
        let before = done(&engine);
        engine.run(ALL).await.unwrap();
        engine.run(ALL).await.unwrap();
        assert_eq!((done(&engine), read(&engine), held(&engine)), (before, FILES, FILES as usize), "a question let go of what was held as it began");
        engine.settling.before.open();
        settled(&engine).await;
        assert_eq!((done(&engine) - before, held(&engine)), (2, 0));
    }

    /// And it waits for no settling: one that begins while a settling is
    /// under way and holds its lock is answered with the settling there
    /// still, for as long as this holds it.
    #[tokio::test(flavor = "multi_thread")]
    async fn by_default_a_question_neither_settles_as_it_begins_nor_waits_for_a_settling() {
        let engine = Arc::new(reader("waits-for-none", a_byte()).await);
        let _closed = engine.settling.within.closed();
        let (before, there) = (done(&engine), engine.settling.within.came());
        engine.run(ALL).await.unwrap();
        came(&engine.settling.within, there).await;
        let answered = tokio::time::timeout(LONG, asking(&engine, ALL)).await;
        let under_way = !engine.settling.idle() && done(&engine) == before;
        engine.settling.within.open();
        answered.expect("a question waited for a settling").unwrap();
        assert!(under_way, "the settling was to be under way still");
        settled(&engine).await;
        // One settling at a time, and one more for the question that ended meanwhile.
        assert_eq!((done(&engine) - before, engine.settling.most_at_once(), held(&engine)), (2, 1, 0));
    }

    /// One settling at a time, and no end is left out: questions that end
    /// while a settling is under way have one more done after it, one for
    /// all of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_that_ends_while_a_settling_is_under_way_has_one_done_after_it() {
        let engine = reader("owed", a_byte()).await;
        let _closed = engine.settling.within.closed();
        let (before, there) = (done(&engine), engine.settling.within.came());
        engine.run(ALL).await.unwrap();
        came(&engine.settling.within, there).await;
        for _ in 0..3 {
            engine.run(ALL).await.unwrap();
        }
        assert!(held(&engine) > 0 && done(&engine) == before, "the settling was to be under way still");
        engine.settling.within.open();
        settled(&engine).await;
        assert_eq!((done(&engine) - before, engine.settling.most_at_once(), held(&engine)), (2, 1, 0));
    }

    /// A footer with no packed form when a settling counts what is held
    /// goes altogether. Its packed form is made on a thread of its own,
    /// and one that lands when the settling has counted and before it
    /// takes the footer out was not counted: kept, it would be held past
    /// the allowance until the next question ended.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_packed_form_that_lands_while_a_settling_takes_footers_out_is_not_kept() {
        let engine = reader("packed-meanwhile", a_byte()).await;
        let _closed = engine.settling.counted.closed();
        let (before, there) = (done(&engine), engine.settling.counted.came());
        engine.run(ALL).await.unwrap();
        came(&engine.settling.counted, there).await;
        let tables = engine.tables();
        let footers = &tables[0].1.footers;
        let counted = footers.asked();
        assert!(counted.len() == FILES as usize && counted.iter().all(|(_, _, whole, packed)| *whole > 0 && *packed == 0), "{counted:?}");
        footers.pack_lands(&counted[0].1);
        engine.settling.counted.open();
        settled(&engine).await;
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }

    /// What a settling took out of the caches is freed when it has let go
    /// of its lock: while it frees, the lock is there to be had.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_settling_took_out_is_freed_after_its_lock_is_let_go_of() {
        let engine = reader("freed-after", a_byte()).await;
        let _closed = engine.settling.freeing.closed();
        let there = engine.settling.freeing.came();
        engine.run(ALL).await.unwrap();
        came(&engine.settling.freeing, there).await;
        let (free, held) = (engine.settling.one.try_lock().is_ok(), held(&engine));
        engine.settling.freeing.open();
        assert!(free, "freed with the settling's lock held");
        assert_eq!(held, 0, "freed, and held still");
        settled(&engine).await;
    }

    /// And so is what the beginning of a question took out in a reader
    /// that keeps nothing, which the next question to begin waits for the
    /// same lock of. The question is held on a thread of the runtime, so
    /// the runtime has two whatever the machine: the other keeps the time
    /// this waits by.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_a_beginning_took_out_is_freed_after_its_lock_is_let_go_of_in_a_reader_that_keeps_nothing() {
        let engine = Arc::new(reader("freed-after-begun", nothing()).await);
        let _closed = engine.settling.freeing.closed();
        let (there, before) = (engine.settling.freeing.came(), done(&engine));
        let answer = asking(&engine, ALL);
        came(&engine.settling.freeing, there).await;
        // The question's own beginning, no settling: none has been asked for since.
        let free = engine.settling.one.try_lock().is_ok();
        let beginning = engine.settling.idle() && done(&engine) == before;
        engine.settling.freeing.open();
        assert!(free, "freed with the lock held that the next question to begin waits for");
        assert!(beginning, "it was a settling that freed");
        answer.await.unwrap();
        settled(&engine).await;
    }

    /// A reader that keeps nothing lets go of everything as a question
    /// begins, itself and within the question's time: the question finds
    /// nothing of what the one before it held, though the settling that
    /// one's end asked for has not begun.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_that_keeps_nothing_lets_go_of_everything_as_a_question_begins() {
        let engine = reader("keeps-nothing", nothing()).await;
        let _closed = engine.settling.before.closed();
        let before = done(&engine);
        engine.run(ALL).await.unwrap();
        assert_eq!((read(&engine), held(&engine), done(&engine)), (FILES, FILES as usize, before), "the settling was not to have begun");
        engine.run(ALL).await.unwrap();
        assert_eq!((read(&engine), done(&engine)), (2 * FILES, before), "a question found what the one before it held");
        engine.settling.before.open();
        settled(&engine).await;
        assert_eq!(held(&engine), 0);
    }

    /// And it waits for a settling that is under way, within its time, and
    /// says so: it is not answered while this holds the settling with its
    /// lock, `begin_ms` holds that wait, and the question's time holds
    /// `begin_ms`. The fifty milliseconds are a floor that a reader which
    /// waits always meets, and nothing is asked to be done within a time.
    /// The question waits on a thread of the runtime, which has two
    /// whatever the machine: the other keeps the time this waits by.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reader_that_keeps_nothing_waits_as_a_question_begins_for_a_settling_under_way() {
        let engine = Arc::new(reader("keeps-nothing-waits", nothing()).await);
        let _closed = engine.settling.within.closed();
        let there = engine.settling.within.came();
        engine.run(ALL).await.unwrap();
        came(&engine.settling.within, there).await;
        let before = begun(&engine);
        let answer = asking(&engine, ALL);
        // Its clock runs from before it comes to its beginning: held there for this long at the least.
        let waited = std::time::Instant::now();
        while begun(&engine) == before {
            assert!(waited.elapsed() < LONG, "the question did not begin");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let answered = answer.is_finished();
        engine.settling.within.open();
        assert!(!answered, "a question began while a settling held its lock");
        let stats = answer.await.unwrap();
        let (begin, elapsed) = (stats["begin_ms"].as_f64().unwrap(), stats["elapsed_ms"].as_f64().unwrap());
        assert!(begin >= 50.0 && elapsed >= begin, "{stats}");
        assert_eq!(read(&engine), 2 * FILES);
        settled(&engine).await;
    }

    /// In a reader that keeps nothing, a settling asked for by a question's
    /// end does nothing while another question is under way: that one let
    /// go of everything as it began, and what it has read since it is to
    /// find again. The last of them to end settles.
    #[tokio::test]
    async fn a_settling_leaves_a_question_under_way_what_it_has_read_in_a_reader_that_keeps_nothing() {
        let engine = reader("under-way", nothing()).await;
        let mut rows = engine.rows_within("select body from logs", Within::default()).await.unwrap_or_else(|why| panic!("{why}"));
        assert!(rows.next().await.is_some_and(|rows| rows.is_ok()));
        let before = done(&engine);
        // Another begins, which lets go of everything, reads the footers, and ends.
        engine.run(ALL).await.unwrap();
        assert_eq!(done(&engine) - before, 1);
        assert_eq!(held(&engine), FILES as usize, "let go of under a question under way");
        drop(rows);
        assert_eq!((done(&engine) - before, held(&engine)), (2, 0));
    }

    /// A question that begins the instant the one before it is answered
    /// finds nothing of what that one held, in a reader that keeps
    /// nothing, and loses nothing of what it reads itself to the settling
    /// that one's end asked for: each of six hundred questions asked on
    /// each other's heels reads every footer from the store, once.
    #[tokio::test(flavor = "multi_thread")]
    async fn each_question_on_the_heels_of_another_finds_nothing_held_in_a_reader_that_keeps_nothing() {
        let engine = reader("heels", nothing()).await;
        for turn in 1..=600 {
            engine.run(ALL).await.unwrap();
            assert_eq!(read(&engine), turn * FILES, "question {turn}");
        }
        settled(&engine).await;
        assert_eq!(held(&engine), 0);
    }

    /// Where the runtime has no thread to give a settling, one thread
    /// answering everything, it is done where the question ends: it has
    /// been done when the question's answer is handed over, and by the
    /// thread that answered.
    #[tokio::test]
    async fn on_a_runtime_of_one_thread_a_settling_is_done_where_the_question_ends() {
        let engine = reader("one-thread", a_byte()).await;
        let before = done(&engine);
        *engine.settling.by.lock().unwrap() = None;
        engine.run(ALL).await.unwrap();
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
        assert_eq!(*engine.settling.by.lock().unwrap(), Some(std::thread::current().id()), "done on another thread");
    }

    /// And so where a question ends outside any runtime: by the thread
    /// that let go of its rows, and done when it has.
    ///
    /// The rows are read to the end here, and the question's tasks have
    /// ended, before the rows are let go of. On a runtime of several
    /// threads a task that reads for a question let go of half read may be
    /// in its turn on a thread, and land a footer it was reading when the
    /// settling has counted what is held; and this settling cannot be held
    /// until such a task has ended, as the one of rows let go of half read
    /// on such a runtime is, because the thread that would let it go on
    /// is the one it is done on.
    #[test]
    fn outside_a_runtime_a_settling_is_done_where_the_question_ends() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let (engine, rows, before) = runtime.block_on(async {
            let engine = reader("no-runtime", a_byte()).await;
            let (before, there) = (done(&engine), tasks());
            let mut rows = engine.rows_within("select body from logs", Within::default()).await.unwrap_or_else(|why| panic!("{why}"));
            while let Some(read) = rows.next().await {
                assert!(read.is_ok());
            }
            ended(there).await;
            (engine, rows, before)
        });
        assert!(held(&engine) > 0 && done(&engine) == before);
        *engine.settling.by.lock().unwrap() = None;
        drop(rows);
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
        assert_eq!(*engine.settling.by.lock().unwrap(), Some(std::thread::current().id()), "done on another thread");
    }
}
