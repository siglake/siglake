//! Threads that work does not give back.
//!
//! Questions are answered by tasks on a runtime of so many threads, and a
//! task gives its thread back only where it waits: at the end of a turn. Most
//! turns take a few milliseconds. The making of a plan is one turn, however
//! long it takes, and what a scan does before its first row can be one. A
//! question whose asker is gone is ended at the end of the turn it is in and
//! not before, so one whose plan has no end keeps its thread for good; and
//! sixteen of them were every thread of a reader on 16 processors, which
//! answered nobody from then on and said that it was ready.
//!
//! A question whose asker is gone and that is still in a turn is counted
//! ([`AtWork::left`]), from the threads that take requests, on which no
//! question runs. It gives up its place among those answered at once, and is
//! told of in the log, without its text. Each takes a processor's time until
//! it ends: from so many on the reader says at `/healthz` that it is not
//! well, for whatever can start it again, and at `/readyz`, for whatever
//! hands it questions.
//!
//! A reader may be given spare threads besides, to go on answering meanwhile;
//! told nothing it has none. Its threads are then looked at
//! ([`AtWork::look_at_the_threads`]). Where some have been in long turns
//! for [`LONG`], and work waits for a thread or none is left for what comes,
//! as many spare ones are let in: threads of the same runtime that sleep in
//! a task of ours until then ([`Lot`]), and go back to that when the long
//! turns end. They take nothing meanwhile. Nothing is ended for this, and
//! what is long goes on, with a share of the processors as any thread has.
//!
//! The runtime has a way of its own to give a thread's place to another,
//! `block_in_place`, but only the turn itself can ask for it, before anyone
//! knows that it will be long. Asked for about the making of every plan it
//! made short questions up to a sixth slower, and 16 askers of the latest
//! rows got a fifth fewer answers. And a scan's turns are DataFusion's.
//!
//! Why a reader has none untold: what a plan holds while it is made is
//! counted to no question, and the threads are the bound on how many are made
//! at once. With 64 to spare 64 askers of a costly question ended a reader of
//! 8 GiB that lived without. And with them, though none was let in, the middle
//! answer to 64 askers of short questions took up to a tenth longer.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use tokio::runtime::Handle;

/// How often the threads are looked at.
const LOOK: Duration = Duration::from_millis(100);

/// How long a thread is in long turns before another is let in for it. The
/// runtime says how long each has worked when it looks up from its turns,
/// once in 61 of them: so this is one long turn, or 61 of 8 ms.
const LONG: Duration = Duration::from_millis(500);

/// The looks for which fewer are at work than were let in before one goes back.
const LOOKS: u32 = 5;

/// The log is told no more often than this of a question left at work.
const SAID_EVERY: Duration = Duration::from_secs(60);

/// How many threads a reader has beside those it answers with, and with how
/// many questions left at work it says it is not well.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Threads {
    pub spare: usize,
    /// 0: it never says so.
    pub unwell: usize,
}

impl Threads {
    /// Of a reader that answers with `threads`: told nothing, it has none to
    /// spare, and is not well where those left at work are more than three
    /// quarters of its threads.
    pub fn of(threads: usize, spare: Option<usize>, unwell: Option<usize>) -> Threads {
        Threads { spare: spare.unwrap_or(0), unwell: unwell.unwrap_or(threads * 3 / 4 + 1) }
    }
}

/// Where the spare threads sleep.
#[derive(Default)]
struct Lot {
    state: Mutex<Sleeping>,
    wake: Condvar,
    /// For tests: so many of the next to come here find that another thread has
    /// come for what they run ([`AtWork::sleeps_on`]).
    #[cfg(test)]
    late: AtomicUsize,
}

#[derive(Default)]
struct Sleeping {
    /// The runtime's own numbers of those that sleep here.
    threads: Vec<usize>,
    /// How many of them are to wake.
    to_wake: usize,
    over: bool,
}

impl Lot {
    fn state(&self) -> std::sync::MutexGuard<'_, Sleeping> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The thread this is called on sleeps until it is let in.
    fn sleep(&self) {
        let mut state = self.state();
        let Some(thread) = tokio::runtime::worker_index().filter(|_| !state.over) else { return };
        state.threads.push(thread);
        while state.to_wake == 0 && !state.over {
            state = self.wake.wait(state).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        state.to_wake = state.to_wake.saturating_sub(1);
        state.threads.retain(|other| *other != thread);
    }

    fn let_in(&self, more: usize) {
        self.state().to_wake += more;
        self.wake.notify_all();
    }

    fn over(&self) {
        self.state().over = true;
        self.wake.notify_all();
    }

    /// Where a test has this thread late: until another runs its worker, and with it
    /// what is begun here, on a runtime of one worker.
    #[cfg(test)]
    fn is_late(&self) {
        if self.late.try_update(SeqCst, SeqCst, |late| late.checked_sub(1)).is_ok() {
            let (ran, runs) = std::sync::mpsc::channel();
            tokio::spawn(async move { ran.send(()) });
            runs.recv_timeout(Duration::from_secs(10)).expect("no other thread runs the worker");
        }
    }
}

/// Whether this thread, which is in a turn of a task, has its worker still, and no
/// other thread runs it. The runtime does not say. But what gives way it keeps with
/// the worker, to be woken when that has nothing else to do; and where the thread
/// has none, it wakes it at once.
///
/// That is how tokio 1.54.1 is made inside, and none of its documents promises it:
/// `yield_now` gives its waker to `Context::defer` (`scheduler/multi_thread/worker.rs`),
/// which wakes it there and then if the thread's `core` is gone, and puts it by if it
/// is there. A later one that put it by in both cases would have a thread sleep in the
/// place of another; one that woke it in both would have none sleep at all. The test
/// `a_thread_that_another_has_come_for_the_worker_of_does_not_sleep_in_its_place`
/// fails either way, and where `block_in_place` no longer hands the worker on.
fn has_its_worker() -> bool {
    struct Woken(AtomicBool);
    impl std::task::Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, SeqCst);
        }
    }
    let woken = Arc::new(Woken(AtomicBool::new(false)));
    let mut gives_way = std::pin::pin!(tokio::task::yield_now());
    let _ = std::future::Future::poll(gives_way.as_mut(), &mut std::task::Context::from_waker(&woken.clone().into()));
    !woken.0.load(SeqCst)
}

/// A question as this knows it: what is told of it if it is left at work.
pub(super) struct Asked {
    text: String,
    at: SystemTime,
    /// A thread is in a turn of it.
    turn: AtomicBool,
    /// Its asker is gone.
    gone: AtomicBool,
    /// Takes it out of the questions under way ([`super::Question::stands_aside`]).
    aside: Option<Arc<dyn Fn(bool) + Send + Sync>>,
}

impl Asked {
    pub(super) fn of(text: String, aside: Option<Arc<dyn Fn(bool) + Send + Sync>>) -> Arc<Asked> {
        Arc::new(Asked { text, at: SystemTime::now(), turn: AtomicBool::new(false), gone: AtomicBool::new(false), aside })
    }

    /// `work`, each turn of it known here.
    pub(super) async fn known<T>(self: Arc<Self>, work: impl std::future::Future<Output = T>) -> T {
        struct Turn<'a>(&'a AtomicBool);
        impl Drop for Turn<'_> {
            fn drop(&mut self) {
                self.0.store(false, SeqCst);
            }
        }
        let mut work = std::pin::pin!(work);
        std::future::poll_fn(|cx| {
            self.turn.store(true, SeqCst);
            let _turn = Turn(&self.turn);
            work.as_mut().poll(cx)
        })
        .await
    }

    /// What the log is told: nothing of its text but its length and the first
    /// twelve digits of its SHA-256, which whoever asked it can reckon.
    fn said(&self) -> String {
        let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, self.text.as_bytes());
        let digest: String = digest.as_ref().iter().take(6).map(|byte| format!("{byte:02x}")).collect();
        let at = self.at.duration_since(std::time::UNIX_EPOCH).ok().and_then(|since| arrow::temporal_conversions::timestamp_s_to_datetime(since.as_secs() as i64));
        format!("asked at {} UTC, {} bytes, sha256 {digest}", at.map(|at| at.to_string()).unwrap_or_default(), self.text.len())
    }
}

/// A question whose asker is gone and whose task has not ended.
struct Gone {
    asked: Arc<Asked>,
    task: tokio::task::AbortHandle,
    since: Instant,
    told: bool,
}

/// What was seen of a thread: how often it slept, how long it was at work, and
/// since when neither changed.
#[derive(Clone)]
struct Seen {
    slept: u64,
    worked: Duration,
    since: Instant,
}

/// The threads questions are answered on, and the questions left at work.
#[derive(Default)]
pub(super) struct AtWork {
    threads: OnceLock<Threads>,
    lot: Lot,
    gone: Mutex<Vec<Gone>>,
    left: AtomicUsize,
    let_in: AtomicUsize,
}

impl AtWork {
    /// Told before the endpoint is served.
    pub(super) fn told(&self, threads: Threads) {
        let _ = self.threads.set(threads);
    }

    /// The asker of the question of `task` is gone.
    pub(super) fn gone(&self, asked: Arc<Asked>, task: tokio::task::AbortHandle) {
        if !task.is_finished() && !asked.gone.swap(true, SeqCst) {
            self.gone.lock().expect("the questions left").push(Gone { asked, task, since: Instant::now(), told: false });
        }
    }

    /// Questions whose askers are gone and that a thread is still in a turn of.
    pub(super) fn left(&self) -> usize {
        self.left.load(Relaxed)
    }

    /// Why the reader is not well, if it is not.
    pub(super) fn unwell(&self) -> Option<String> {
        let (left, most) = (self.left(), self.threads.get().map_or(0, |threads| threads.unwell));
        (most > 0 && left >= most).then(|| format!("{left} questions whose askers are gone are still at work, each with a thread, and may never end: {most} are as many as this reader is well with, and it is to be started again\n"))
    }

    /// The lines for `/metrics`.
    pub(super) fn counted(&self) -> String {
        let threads = self.threads.get();
        format!(
            "siglake_query_questions_left_at_work {}\nsiglake_query_unwell_at {}\nsiglake_query_spare_threads {}\nsiglake_query_spare_threads_let_in {}\n",
            self.left(),
            threads.map_or(0, |threads| threads.unwell),
            threads.map_or(0, |threads| threads.spare),
            self.let_in.load(Relaxed),
        )
    }

    /// Put the spare threads of `questions` to sleep, one after another: each
    /// task that does it is begun when the one before has its thread, so that
    /// none waits behind another. Then look at the threads for as long as what
    /// is returned is held, on the threads of `taking`.
    pub(super) fn begin(self: &Arc<Self>, questions: Handle, taking: &Handle, workspaces: impl Fn(&str) -> Vec<String> + Send + 'static) -> Looked {
        let workers = questions.metrics().num_workers();
        let spare = self.threads.get_or_init(|| Threads::of(workers, Some(0), None)).spare.min(workers - 1);
        let began = Instant::now();
        for nth in 1..=spare {
            self.sleeps_on(&questions);
            while self.lot.state().threads.len() < nth && began.elapsed() < Duration::from_secs(1) {
                std::thread::sleep(Duration::from_micros(20));
            }
        }
        let this = self.clone();
        let looking = taking.spawn(async move {
            let mut look = Look { questions, spare, seen: Vec::new(), fewer: 0, said: None, waited: false, was_well: true };
            loop {
                tokio::time::sleep(LOOK).await;
                this.look(&mut look, &workspaces);
            }
        });
        Looked { at_work: self.clone(), looking }
    }

    /// One thread of `questions` more sleeps, whichever comes to it.
    ///
    /// The runtime keeps some tasks for the thread they are on, where no other
    /// finds them: what was woken last on it, and those that gave way there,
    /// which are woken once it has nothing else to do. A question's steps give
    /// way often, and a question of which one was kept by a thread that went to
    /// sleep stood still for as long as that slept. So what the thread keeps is
    /// handed on first, as `block_in_place` does for whoever is to block, and
    /// another is woken to come for it.
    ///
    /// That hands on the runtime's worker whole, and a thread begun for it comes to
    /// run it: mostly this one is back before that has begun, and has it again.
    /// Where it is late, the other runs the worker from then on, and this thread is
    /// none of the runtime's any more. It is not to sleep then: one more would be
    /// awake than is told, with the number of a worker that is at work, which a
    /// second might sleep with as well; and the first of the two to wake took both
    /// off the list. So the task waits a moment, and tries it where it is run next.
    fn sleeps_on(self: &Arc<Self>, questions: &Handle) {
        let this = self.clone();
        questions.spawn(async move {
            loop {
                tokio::task::block_in_place(|| {
                    #[cfg(test)]
                    this.lot.is_late();
                });
                if has_its_worker() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // The second has the first go where the others look, which wakes one.
            tokio::spawn(async {});
            tokio::spawn(async {});
            this.lot.sleep()
        });
    }

    fn look(self: &Arc<Self>, look: &mut Look, workspaces: &impl Fn(&str) -> Vec<String>) {
        let now = Instant::now();
        if look.spare > 0 {
            self.look_at_the_threads(look, now);
        }
        self.look_at_the_gone(look, now, workspaces);
    }

    fn look_at_the_threads(self: &Arc<Self>, look: &mut Look, now: Instant) {
        let metrics = look.questions.metrics();
        look.seen.resize(metrics.num_workers(), Seen { slept: 0, worked: Duration::ZERO, since: now });
        let asleep = self.lot.state().threads.clone();
        let mut long = 0;
        for (thread, seen) in look.seen.iter_mut().enumerate() {
            let (slept, worked) = (metrics.worker_park_unpark_count(thread), metrics.worker_total_busy_duration(thread));
            // Odd while the runtime has nothing for it.
            if (slept, worked) != (seen.slept, seen.worked) || slept % 2 == 1 || asleep.contains(&thread) {
                *seen = Seen { slept, worked, since: now };
            } else if now - seen.since >= LONG {
                long += 1;
            }
        }
        // Work that waits for a thread now and did a look ago.
        let waits = metrics.global_queue_depth() > 0;
        let let_in = self.let_in.load(Relaxed);
        let none_left = long + asleep.len() >= look.seen.len();
        let wanted = if let_in > 0 || none_left || (waits && look.waited) { long.min(look.spare) } else { 0 };
        look.waited = waits;
        look.fewer = if wanted < let_in { look.fewer + 1 } else { 0 };
        if wanted > let_in {
            self.lot.let_in(wanted - let_in);
            self.let_in.store(wanted, Relaxed);
        } else if look.fewer >= LOOKS {
            look.fewer = 0;
            for _ in wanted..let_in {
                self.sleeps_on(&look.questions);
            }
            self.let_in.store(wanted, Relaxed);
        }
        if let_in > 0 {
            // A thread that sleeps or is in a long turn may have taken more
            // from the queue than it runs. Another comes for that when it
            // looks for work, as it does after anything it is given.
            look.questions.spawn(async {});
        }
    }

    fn look_at_the_gone(&self, look: &mut Look, now: Instant, workspaces: &impl Fn(&str) -> Vec<String>) {
        let (mut left, mut told) = (0, None);
        {
            let mut gone = self.gone.lock().expect("the questions left");
            gone.retain(|gone| !gone.task.is_finished());
            for gone in gone.iter_mut().filter(|gone| now - gone.since >= LONG) {
                // Not one that has ended its turn and waits for a thread to be ended on.
                if gone.asked.turn.load(SeqCst) {
                    left += 1;
                    if !std::mem::replace(&mut gone.told, true) {
                        if let Some(aside) = &gone.asked.aside {
                            aside(true);
                        }
                        told = told.or(Some(gone.asked.clone()));
                    }
                }
            }
        }
        self.left.store(left, Relaxed);
        if let Some(asked) = told.filter(|_| look.said.is_none_or(|said| now - said >= SAID_EVERY)) {
            look.said = Some(now);
            let mut of = workspaces(&asked.text);
            of.truncate(8);
            eprintln!("a question whose asker is gone is still at work and has a thread until its turn there ends: {}, of the workspaces {of:?}; {left} are now (siglake_query_questions_left_at_work)", asked.said());
        }
        let unwell = self.unwell();
        if unwell.is_none() != look.was_well {
            look.was_well = unwell.is_none();
            eprintln!("{}", unwell.map_or("the reader is well again: of the questions whose askers are gone enough have ended".to_string(), |why| format!("the reader is not well: {}", why.trim_end())));
        }
    }
}

/// What one look keeps for the next.
struct Look {
    questions: Handle,
    spare: usize,
    seen: Vec<Seen>,
    fewer: u32,
    said: Option<Instant>,
    waited: bool,
    was_well: bool,
}

/// The looking at the threads, which ends with this, and the sleep of the
/// spare ones with it: a runtime that is let go of waits for its threads.
pub(super) struct Looked {
    at_work: Arc<AtWork>,
    looking: tokio::task::JoinHandle<()>,
}

impl Drop for Looked {
    fn drop(&mut self) {
        self.looking.abort();
        self.at_work.lot.over();
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{get, over_the_wire, post, served};
    use super::*;
    use crate::server::Limits;

    #[test]
    fn told_nothing_a_reader_has_no_spare_threads_and_says_before_its_last_is_gone_that_it_is_not_well() {
        assert_eq!(Threads::of(16, None, None), Threads { spare: 0, unwell: 13 });
        assert_eq!(Threads::of(1, None, None), Threads { spare: 0, unwell: 1 });
        assert_eq!(Threads::of(16, Some(64), Some(0)), Threads { spare: 64, unwell: 0 });
        assert!((1..=256).all(|threads| (1..=threads).contains(&Threads::of(threads, None, None).unwell)));
    }

    #[test]
    fn the_log_is_told_what_an_asker_can_find_its_question_by() {
        // As `printf %s 'select 1' | sha256sum` has it.
        let said = Asked { at: SystemTime::UNIX_EPOCH + Duration::from_secs(86_400), ..Arc::into_inner(Asked::of("select 1".to_string(), None)).unwrap() }.said();
        assert_eq!(said, "asked at 1970-01-02 00:00:00 UTC, 8 bytes, sha256 822ae07d4783");
    }

    /// Lets go of the threads that the work of a test keeps, however it ends.
    struct Kept(Arc<AtomicBool>);

    impl Drop for Kept {
        fn drop(&mut self) {
            self.0.store(false, SeqCst);
        }
    }

    #[test]
    fn questions_left_at_work_keep_no_other_from_its_answer() {
        // Three places and two threads, and three questions, each in a turn
        // that does not end while the test has it so.
        let endpoint = super::super::tests::endpoint(Limits { at_once: Some(3), ..Limits::default() });
        endpoint.threads(Threads { spare: 4, unwell: 3 });
        let (at, questions) = served(endpoint.clone(), 2 + 4);
        let within = |what: &str, holds: &dyn Fn() -> bool| {
            let began = Instant::now();
            while !holds() {
                assert!(began.elapsed() < Duration::from_secs(10), "{what}");
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        let says = |line: &str| over_the_wire(at, get("/metrics")).contains(&format!("{line}\n"));
        assert!(says("siglake_query_questions_left_at_work 0") && says("siglake_query_spare_threads_let_in 0"));
        let (kept, begun) = (Kept(Arc::new(AtomicBool::new(true))), Arc::new(AtomicUsize::new(0)));
        let mut asked = Vec::new();
        for _ in 0..3 {
            let question = endpoint.served.begin(endpoint.limits.at_once).unwrap();
            let (kept, begun) = (kept.0.clone(), begun.clone());
            asked.push(endpoint.begin_asked("select 1".to_string(), Some(question.stands_aside()), false, async move {
                let _question = question;
                begun.fetch_add(1, SeqCst);
                while kept.load(SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }));
        }
        // The third has a thread as well, while all their askers wait. The
        // reader is well for as long as they do.
        within("the third question has no thread", &|| begun.load(SeqCst) == 3);
        assert!(over_the_wire(at, get("/healthz")).starts_with("HTTP/1.1 200"));
        let seven = || over_the_wire(at, post("application/json", r#"{"query": "select 7 as seven"}"#));
        assert!(seven().starts_with("HTTP/1.1 503"));
        drop(asked);
        within("a question is not answered", &|| seven().contains(r#""seven":7"#));
        within("they are not counted", &|| says("siglake_query_questions_left_at_work 3"));
        assert!(says("siglake_query_questions_under_way 0"));
        let unwell = over_the_wire(at, get("/healthz"));
        assert!(unwell.starts_with("HTTP/1.1 503") && unwell.contains("3 questions whose askers are gone"), "{unwell}");
        assert!(over_the_wire(at, get("/readyz")).starts_with("HTTP/1.1 503"));
        // They end, and all is as it was.
        drop(kept);
        within("they are counted still", &|| says("siglake_query_questions_left_at_work 0"));
        within("the spare threads are still in", &|| says("siglake_query_spare_threads_let_in 0"));
        assert!(over_the_wire(at, get("/healthz")).starts_with("HTTP/1.1 200"));
        within("the spare threads do not sleep", &|| endpoint.at_work.lot.state().threads.len() == 4);
        assert!(seven().contains(r#""seven":7"#));
        crate::joined::end(questions, Duration::from_secs(2));
    }

    #[test]
    fn with_no_thread_to_spare_a_reader_says_that_it_is_to_be_started_again_while_it_answers_nobody() {
        let endpoint = super::super::tests::endpoint(Limits::default());
        endpoint.threads(Threads::of(2, None, None));
        let (at, questions) = served(endpoint.clone(), 2);
        let (kept, begun) = (Kept(Arc::new(AtomicBool::new(true))), Arc::new(AtomicUsize::new(0)));
        let asked: Vec<_> = (0..2)
            .map(|_| {
                let (kept, begun) = (kept.0.clone(), begun.clone());
                endpoint.begin_asked("select 1".to_string(), None, false, async move {
                    begun.fetch_add(1, SeqCst);
                    while kept.load(SeqCst) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                })
            })
            .collect();
        let healthz = |well: bool| {
            let began = Instant::now();
            while over_the_wire(at, get("/healthz")).starts_with("HTTP/1.1 200") != well {
                assert!(began.elapsed() < Duration::from_secs(10), "/healthz does not say {well}");
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        let began = Instant::now();
        while begun.load(SeqCst) < 2 {
            assert!(began.elapsed() < Duration::from_secs(10), "they have no threads");
            std::thread::sleep(Duration::from_millis(1));
        }
        // Not for as long as their askers wait, however long that is.
        std::thread::sleep(2 * LONG);
        healthz(true);
        drop(asked);
        healthz(false);
        // It is given no more questions meanwhile.
        assert!(over_the_wire(at, get("/readyz")).starts_with("HTTP/1.1 503"));
        let seven = r#"{"query": "select 7 as seven", "timeout_ms": 300}"#;
        assert!(over_the_wire(at, post("application/json", seven)).starts_with("HTTP/1.1 504"));
        // They end after all, and it is well again.
        drop(kept);
        healthz(true);
        assert!(over_the_wire(at, get("/readyz")).starts_with("HTTP/1.1 200"));
        assert!(over_the_wire(at, post("application/json", seven)).contains(r#""seven":7"#));
        crate::joined::end(questions, Duration::from_secs(2));
    }

    #[test]
    fn what_waits_behind_a_long_turn_is_run_by_a_thread_let_in_for_it() {
        // One thread and one to spare, and a turn that begins four others
        // and does not end: they are in the queue of its thread, where
        // nothing tells another of them. The last begun is the next that
        // this thread is to run, and the runtime lets no other have it.
        let endpoint = super::super::tests::endpoint(Limits::default());
        endpoint.threads(Threads { spare: 1, unwell: 0 });
        let (_, questions) = served(endpoint.clone(), 1 + 1);
        let (kept, ran) = (Kept(Arc::new(AtomicBool::new(true))), Arc::new(AtomicUsize::new(0)));
        let (long, counted) = (kept.0.clone(), ran.clone());
        questions.spawn(async move {
            for _ in 0..4 {
                let ran = counted.clone();
                tokio::spawn(async move { ran.fetch_add(1, SeqCst) });
            }
            while long.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        let began = Instant::now();
        while ran.load(SeqCst) < 3 {
            assert!(began.elapsed() < Duration::from_secs(10), "{} of them ran", ran.load(SeqCst));
            std::thread::sleep(Duration::from_millis(10));
        }
        drop(kept);
        crate::joined::end(questions, Duration::from_secs(2));
    }

    #[test]
    fn a_task_that_gave_way_on_a_thread_goes_on_while_the_thread_sleeps() {
        // Tasks that give way over and over, as those of a question do, and are
        // then the thread's own until it has nothing else to do; and a thread
        // that goes to sleep and is let in, over and over. With one of them the
        // other threads sleep as the runtime has them, and one is to be woken.
        for tasks in [1, 6] {
            let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
            let (at_work, kept) = (Arc::new(AtWork::default()), Arc::new(AtomicBool::new(true)));
            let turns: Vec<Arc<AtomicUsize>> = (0..tasks).map(|_| Arc::default()).collect();
            for turns in &turns {
                let (turns, kept) = (turns.clone(), kept.clone());
                runtime.spawn(async move {
                    while kept.load(SeqCst) {
                        tokio::task::yield_now().await;
                        turns.fetch_add(1, SeqCst);
                    }
                });
            }
            let within = |still: &dyn Fn() -> bool| {
                let began = Instant::now();
                while still() && began.elapsed() < Duration::from_secs(5) {
                    std::thread::yield_now();
                }
                !still()
            };
            let stands = (0..600).find(|_| {
                at_work.sleeps_on(runtime.handle());
                let slept = within(&|| at_work.lot.state().threads.is_empty());
                let before: Vec<usize> = turns.iter().map(|turns| turns.load(SeqCst)).collect();
                let went_on = within(&|| turns.iter().zip(&before).any(|(turns, before)| turns.load(SeqCst) < before + 2));
                at_work.lot.let_in(1);
                !(slept && went_on && within(&|| !at_work.lot.state().threads.is_empty()))
            });
            // Before anything is told, or a thread that sleeps holds the end of the runtime.
            kept.store(false, SeqCst);
            at_work.lot.over();
            crate::joined::end(runtime, Duration::from_secs(2));
            assert_eq!(stands, None, "one of {tasks} stood still while a thread slept, in that round");
        }
    }

    /// A thread that is to sleep, and for whose worker another came as it handed on
    /// what that keeps, is not taken for one that sleeps: the worker goes on.
    #[test]
    fn a_thread_that_another_has_come_for_the_worker_of_does_not_sleep_in_its_place() {
        // However this ends: a thread that sleeps holds the end of the runtime.
        struct Over(Arc<AtWork>);
        impl Drop for Over {
            fn drop(&mut self) {
                self.0.lot.over();
            }
        }
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let at_work = Arc::new(AtWork::default());
        let over = Over(at_work.clone());
        let within = |what: &str, holds: &dyn Fn() -> bool| {
            let began = Instant::now();
            while !holds() {
                assert!(began.elapsed() < Duration::from_secs(10), "{what}");
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        let asleep = || at_work.lot.state().threads.clone();
        for late in [0, 1, 3] {
            at_work.lot.late.store(late, SeqCst);
            at_work.sleeps_on(runtime.handle());
            within("no thread sleeps", &|| asleep() == [0]);
            // It is the only worker there is, so nothing runs while it sleeps.
            let ran = Arc::new(AtomicBool::new(false));
            let runs = ran.clone();
            runtime.spawn(async move { runs.store(true, SeqCst) });
            std::thread::sleep(Duration::from_millis(200));
            assert!(!ran.load(SeqCst), "the worker whose thread sleeps is at work, with {late} late");
            at_work.lot.let_in(1);
            within("what waited is not run", &|| ran.load(SeqCst) && asleep().is_empty());
        }
        drop(over);
        crate::joined::end(runtime, Duration::from_secs(2));
    }

    #[test]
    fn a_question_asked_beside_long_turns_has_a_thread_whoever_waits_for_them() {
        let endpoint = super::super::tests::endpoint(Limits::default());
        endpoint.threads(Threads { spare: 2, unwell: 0 });
        let (at, questions) = served(endpoint.clone(), 2 + 2);
        let taken = super::super::tests::every_thread_taken(&questions, 2);
        let seven = over_the_wire(at, post("application/json", r#"{"query": "select 7 as seven", "timeout_ms": 5000}"#));
        assert!(seven.contains(r#""seven":7"#), "{seven}");
        // No question is left: this is one the reader is at work for.
        assert_eq!((endpoint.at_work.left(), endpoint.at_work.unwell()), (0, None));
        drop(taken);
        crate::joined::end(questions, Duration::from_secs(2));
    }
}
