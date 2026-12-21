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
    /// Held by a settling while it takes out of the caches what goes, and
    /// by the beginning of a question in a reader that keeps nothing.
    one: Mutex<()>,
    /// The questions under way.
    under_way: AtomicUsize,
    /// [`IDLE`], [`UNDER_WAY`] or [`OWED`]: one settling at a time, and
    /// none left out.
    asked: AtomicU8,
    /// For tests: a settling waits this long before it begins, or this
    /// long with [`Settling::one`] held once it is done; and how many
    /// have been done, and how many were under way at once at the most.
    #[cfg(test)]
    pub(crate) slow: Mutex<(Option<std::time::Duration>, Option<std::time::Duration>)>,
    #[cfg(test)]
    pub(crate) done: AtomicUsize,
    #[cfg(test)]
    at_once: (AtomicUsize, AtomicUsize),
}

impl Settling {
    pub(crate) fn of(registry: Arc<Registry>, keep_data: bool, metadata_cache_bytes: u64) -> Arc<Settling> {
        Arc::new(Settling {
            registry,
            keep_data,
            metadata_cache_bytes,
            one: Mutex::new(()),
            under_way: AtomicUsize::new(0),
            asked: AtomicU8::new(IDLE),
            #[cfg(test)]
            slow: Default::default(),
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
        for (_, table) in &self.registry.all() {
            if !self.keep_data {
                gone.add(table.packs.forget());
            }
            if self.metadata_cache_bytes == 0 {
                gone.add(table.indexes.retain(|_| false));
                gone.add(table.footers.retain(|_| false));
            }
        }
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
    ///    with no request: both by when they were asked for;
    /// 3. what is left of the directories, a fortieth of what they were, and
    ///    of the footers, a ninth: without it a file's data is read a round
    ///    later.
    ///
    /// What is let go of is taken out of the tables' caches here and
    /// returned, to be freed where the caller drops it: under none of the
    /// caches' locks ([`Parted`]).
    fn trim(&self) -> Parted {
        type Paths = std::collections::HashSet<object_store::path::Path>;
        // (when asked for, table, whether an index, path, bytes, of them entries of blocks, of them lists)
        // A footer's bytes are of both its forms, and in the place of the
        // lists are those of the form a scan reads.
        let mut held: Vec<(u64, usize, bool, object_store::path::Path, usize, usize, usize)> = Vec::new();
        let tables = self.registry.all();
        for (n, (_, table)) in tables.iter().enumerate() {
            held.extend(table.indexes.asked().into_iter().map(|(asked, path, bytes, blocks, lists)| (asked, n, true, path, bytes, blocks, lists)));
            held.extend(table.footers.asked().into_iter().map(|(asked, path, whole, packed)| (asked, n, false, path, whole + packed, 0, whole)));
        }
        let mut bytes: u64 = held.iter().map(|h| h.4 as u64).sum();
        let mut parted = Parted::default();
        if bytes <= self.metadata_cache_bytes {
            return parted;
        }
        held.sort_unstable_by_key(|h| h.0);
        // What goes of each table: blocks' entries, lists, footers as a scan
        // reads them, directories, footers.
        let mut gone: Vec<[Paths; 5]> = tables.iter().map(|_| Default::default()).collect();
        for step in 0..3 {
            for (_, table, index, path, size, blocks, lists) in &held {
                if bytes <= self.metadata_cache_bytes {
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
                }
            }
        }
        for ((_, table), [runs, lists, whole, indexes, footers]) in tables.iter().zip(&gone) {
            parted.add(table.indexes.retain(|path| !indexes.contains(path)));
            parted.add(table.indexes.hold_less(|path| runs.contains(path), |path| lists.contains(path)));
            parted.add(table.footers.hold_packed(|path| whole.contains(path)));
            parted.add(table.footers.retain(|path| !footers.contains(path)));
        }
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
        #[cfg(test)]
        let slow = *self.slow.lock().expect("a test's wait");
        #[cfg(test)]
        if let Some(first) = slow.0 {
            std::thread::sleep(first);
        }
        let one = self.one();
        #[cfg(test)]
        {
            let at_once = self.at_once.0.fetch_add(1, SeqCst) + 1;
            self.at_once.1.fetch_max(at_once, SeqCst);
        }
        // In a reader that keeps nothing, a question under way let go of
        // everything as it began, and what is held now it has read since,
        // or a question beside it has: it finds that again while it runs,
        // as it would have before, and the last of them to end settles.
        let gone = if self.keeps_nothing() && self.under_way.load(SeqCst) > 0 { Parted::default() } else { self.let_go() };
        #[cfg(test)]
        {
            if let Some(held) = slow.1 {
                std::thread::sleep(held);
            }
            self.at_once.0.fetch_sub(1, SeqCst);
        }
        drop(one);
        drop(gone);
        #[cfg(test)]
        self.done.fetch_add(1, SeqCst);
    }

    /// Whether no settling is under way or asked for.
    #[cfg(test)]
    pub(crate) fn idle(&self) -> bool {
        self.asked.load(SeqCst) == IDLE
    }

    /// The most settlings that were under way at once.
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
mod tests {
    use std::sync::atomic::Ordering::{Relaxed, SeqCst};
    use std::time::Duration;

    use siglake::batch::Shape;
    use siglake::parquet_out::ParquetOptions;

    use crate::short::tests::{made, put_as, records};
    use crate::{Engine, Options, Unanswered, Within};

    /// Reads every file's rows, and so its footer.
    const ALL: &str = "select max(length(body)) from logs";
    /// Reads nothing of any file.
    const COUNT: &str = "select count(*) from logs";
    const FILES: u64 = 4;

    /// A reader of a table of four files of a hundred rows, new under a
    /// directory named for `what`, that has read the table's version.
    async fn reader(what: &str, options: Options) -> Engine {
        let dir = crate::kept::tests::scratch(what);
        let (location, store, mut table) = made(&dir, "logs").await;
        for file in 0..FILES as usize {
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 100, 100, "prompt"), Shape::Otel, false, &ParquetOptions { row_group_rows: 1000, ..ParquetOptions::default() }).await;
        }
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &options, None).unwrap();
        engine.run(COUNT).await.unwrap();
        settled(&engine).await;
        engine
    }

    /// A reader that keeps a byte of the files' metadata between
    /// questions: whatever a question read of it is past the allowance.
    fn a_byte() -> Options {
        Options { metadata_cache_bytes: 1, ..Options::default() }
    }

    /// A reader that keeps nothing from one question to the next.
    fn nothing() -> Options {
        Options { metadata_cache_bytes: 0, keep_data: false, ..Options::default() }
    }

    /// The footers held, and those read from the store so far.
    fn held(engine: &Engine) -> usize {
        engine.tables().iter().map(|(_, table)| table.footers.asked().len()).sum()
    }

    fn read(engine: &Engine) -> u64 {
        engine.tables().iter().map(|(_, table)| table.footers.read.load(Relaxed)).sum()
    }

    fn done(engine: &Engine) -> usize {
        engine.settling.done.load(SeqCst)
    }

    /// Until no settling is under way or asked for.
    async fn settled(engine: &Engine) {
        let waited = std::time::Instant::now();
        while !engine.settling.idle() {
            assert!(waited.elapsed() < Duration::from_secs(30), "a settling did not end");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Until a settling holds the lock it takes things out under.
    async fn settling(engine: &Engine) {
        let waited = std::time::Instant::now();
        while engine.settling.at_once.0.load(SeqCst) == 0 {
            assert!(waited.elapsed() < Duration::from_secs(30), "no settling began");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// What a question took past the allowance is let go of when the
    /// question ends, by the end itself and not by the question after it.
    /// These are on a runtime of one thread, where the settling is done
    /// where the question ends, so that each end is seen to do one. First:
    /// when its answer is made.
    #[tokio::test]
    async fn what_a_question_took_past_the_allowance_is_let_go_of_when_its_answer_is_made() {
        let engine = reader("ends-answered", a_byte()).await;
        let before = done(&engine);
        engine.run(ALL).await.unwrap();
        assert_eq!((done(&engine) - before, held(&engine), read(&engine)), (1, 0, FILES));
        assert_eq!(engine.settling.most_at_once(), 1);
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
    /// in all.
    #[tokio::test]
    async fn a_question_out_of_time_is_an_end_that_settles() {
        let engine = reader("ends-late", a_byte()).await;
        let before = done(&engine);
        *engine.slow_to_begin.lock().unwrap() = Some(Duration::from_millis(50));
        let late = engine.run_within(ALL, Within { time: Some(Duration::from_millis(10)), ..Within::default() }).await;
        assert!(matches!(late, Err(Unanswered::Time(_))));
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }

    /// When whoever asked lets go of it part way, as a client that goes
    /// away does.
    #[tokio::test]
    async fn a_question_let_go_of_by_its_asker_is_an_end_that_settles() {
        let engine = reader("ends-let-go", a_byte()).await;
        let before = done(&engine);
        {
            let asking = engine.run(ALL);
            tokio::pin!(asking);
            assert!(futures::poll!(asking.as_mut()).is_pending());
            assert_eq!(done(&engine), before, "under way");
        }
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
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

    /// By default a question lets go of nothing as it begins and waits for
    /// no settling: one that begins while a settling is under way, and
    /// holds its lock for two seconds, has begun and is answered long
    /// before the settling has ended.
    #[tokio::test(flavor = "multi_thread")]
    async fn by_default_a_question_neither_settles_as_it_begins_nor_waits_for_a_settling() {
        let engine = reader("waits-for-none", a_byte()).await;
        *engine.settling.slow.lock().unwrap() = (None, Some(Duration::from_secs(2)));
        let before = done(&engine);
        engine.run(ALL).await.unwrap();
        settling(&engine).await;
        let asked = std::time::Instant::now();
        let stats = engine.run(ALL).await.unwrap().stats;
        let waited = asked.elapsed();
        assert!(!engine.settling.idle() && done(&engine) == before, "the settling was to be under way still");
        assert!(stats["begin_ms"].as_f64().unwrap() < 1000.0 && waited < Duration::from_secs(1), "waited {waited:?}: {stats}");
        *engine.settling.slow.lock().unwrap() = (None, None);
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
        *engine.settling.slow.lock().unwrap() = (None, Some(Duration::from_secs(1)));
        let before = done(&engine);
        engine.run(ALL).await.unwrap();
        settling(&engine).await;
        for _ in 0..3 {
            engine.run(ALL).await.unwrap();
        }
        assert!(held(&engine) > 0 && done(&engine) == before, "the settling was to be under way still");
        settled(&engine).await;
        assert_eq!((done(&engine) - before, engine.settling.most_at_once(), held(&engine)), (2, 1, 0));
    }

    /// A reader that keeps nothing lets go of everything as a question
    /// begins, itself and within the question's time: the question finds
    /// nothing of what the one before it held, though the settling that
    /// one's end asked for has not begun.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_that_keeps_nothing_lets_go_of_everything_as_a_question_begins() {
        let engine = reader("keeps-nothing", nothing()).await;
        *engine.settling.slow.lock().unwrap() = (Some(Duration::from_millis(500)), None);
        engine.run(ALL).await.unwrap();
        assert_eq!((read(&engine), held(&engine)), (FILES, FILES as usize), "the settling was not to have begun");
        engine.run(ALL).await.unwrap();
        assert_eq!(read(&engine), 2 * FILES, "a question found what the one before it held");
        settled(&engine).await;
        assert_eq!(held(&engine), 0);
    }

    /// And it waits for a settling that is under way, within its time, and
    /// says so: `begin_ms` holds the wait, and the question's time holds
    /// `begin_ms`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_that_keeps_nothing_waits_as_a_question_begins_for_a_settling_under_way() {
        let engine = reader("keeps-nothing-waits", nothing()).await;
        *engine.settling.slow.lock().unwrap() = (None, Some(Duration::from_millis(500)));
        engine.run(ALL).await.unwrap();
        settling(&engine).await;
        let stats = engine.run(ALL).await.unwrap().stats;
        let (begin, elapsed) = (stats["begin_ms"].as_f64().unwrap(), stats["elapsed_ms"].as_f64().unwrap());
        assert!(begin >= 300.0 && elapsed >= begin, "{stats}");
        assert_eq!(read(&engine), 2 * FILES);
        *engine.settling.slow.lock().unwrap() = (None, None);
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
    /// been done when the question's answer is handed over.
    #[tokio::test]
    async fn on_a_runtime_of_one_thread_a_settling_is_done_where_the_question_ends() {
        let engine = reader("one-thread", a_byte()).await;
        *engine.settling.slow.lock().unwrap() = (Some(Duration::from_millis(100)), None);
        let before = done(&engine);
        engine.run(ALL).await.unwrap();
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }

    /// And so where a question ends outside any runtime.
    #[test]
    fn outside_a_runtime_a_settling_is_done_where_the_question_ends() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let (engine, rows, before) = runtime.block_on(async {
            let engine = reader("no-runtime", a_byte()).await;
            *engine.settling.slow.lock().unwrap() = (Some(Duration::from_millis(100)), None);
            let before = done(&engine);
            let mut rows = engine.rows_within("select body from logs", Within::default()).await.unwrap_or_else(|why| panic!("{why}"));
            assert!(rows.next().await.is_some_and(|rows| rows.is_ok()));
            (engine, rows, before)
        });
        assert!(held(&engine) > 0 && done(&engine) == before);
        drop(rows);
        assert_eq!((done(&engine) - before, held(&engine)), (1, 0));
    }
}
